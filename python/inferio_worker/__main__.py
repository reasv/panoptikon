"""Entry point: `python -m inferio_worker`.

Implements the worker side of docs/inferio-worker-protocol.md (v2).
Everything the worker needs arrives in the handshake frame; there are no
command-line arguments. Only stdlib may be imported at module level — the
stdout-hygiene dance must happen before anything beyond the stdlib (msgpack,
impl deps) gets a chance to touch fd 1.

State machine (protocol v2):

    handshaken --prewarm*--> handshaken   (optional prepare(), idempotent)
    handshaken --configure--> configured  (instantiates impl_class(**config))
    configured --load--> loaded
    any state  --unload--> ok + exit 0

- `handshake` carries worker *identity* only (impl_class + impl_dirs); the
  class is located but NOT instantiated, so a prewarmed worker can later be
  claimed for any model of its impl family.
- `prewarm` is valid only between handshake and configure; it calls the
  impl's optional `prepare()` classmethod (absent = no-op → ok). Errors are
  per-request and non-fatal: a failed prepare just means load pays the
  imports.
- `configure` instantiates exactly once (before load); a second configure,
  or load/predict before configure, is a per-request error and the worker
  survives.
- A failed handshake is the one error the worker does not survive (exit
  non-zero).
- With the handshake's `batch_memory_frames` flag, a granted `predict` writes
  a `memory` frame (with the request id) between batches.
- If both peers opt into `request_receipts`, one small receipt precedes each
  post-handshake request body. Granted windows can also announce batch starts
  through the memory frames. Neither is a response to the request.
"""

from __future__ import annotations

import logging
import os
import re
import sys
import time
import traceback
from typing import Any, BinaryIO, Callable

EXIT_OK = 0
EXIT_HANDSHAKE_FAILED = 1
EXIT_PROTOCOL_ERROR = 2
EXIT_INTERNAL_ERROR = 3
EXIT_OUT_OF_MEMORY = 4

# How long a CUDA or ROCm worker keeps the C heap a predict freed while no
# request arrives (`memory.defers_heap_trim`). Under load the next window
# follows within about 0.1 s.
IDLE_HEAP_TRIM_SECONDS = 1.0

logger = logging.getLogger("inferio_worker")

# ROCm torch < 2.6 fails at its first GPU use (an IndexError seeding the
# devices) while ROCR_VISIBLE_DEVICES is set without HIP_VISIBLE_DEVICES or
# CUDA_VISIBLE_DEVICES (pytorch#140318, fixed in 2.6).
ROCR_TORCH_MIN = (2, 6)


def rocr_torch_problem() -> str | None:
    """Why this interpreter's torch would fail at its first GPU use under the
    inherited `ROCR_VISIBLE_DEVICES`, or None. An empty `HIP_VISIBLE_DEVICES`
    or `CUDA_VISIBLE_DEVICES` is set. A replica on the CPU device
    (`INFERIO_DEVICE=cpu`) never uses the GPU. Read from the package
    metadata, before the model's first GPU use during load."""
    if os.environ.get("INFERIO_DEVICE") == "cpu":
        return None
    if not os.environ.get("ROCR_VISIBLE_DEVICES"):
        return None
    if {"HIP_VISIBLE_DEVICES", "CUDA_VISIBLE_DEVICES"} & os.environ.keys():
        return None
    from importlib import metadata

    try:
        version = metadata.version("torch")
    except metadata.PackageNotFoundError:
        return None
    release = re.match(r"(\d+)\.(\d+)", version)
    if "+rocm" not in version or release is None:
        return None
    if tuple(map(int, release.groups())) >= ROCR_TORCH_MIN:
        return None
    return (
        f"torch {version} fails at its first GPU use while "
        "ROCR_VISIBLE_DEVICES is set without HIP_VISIBLE_DEVICES or "
        "CUDA_VISIBLE_DEVICES (pytorch#140318, fixed in 2.6): install torch "
        "2.6 or newer in the inference_local python interpreter, or start "
        "the gateway without ROCR_VISIBLE_DEVICES"
    )


def permission_owner_hint(error: BaseException) -> str:
    """For a `PermissionError` naming a path, anywhere in the chain, who owns
    that path (or its nearest existing parent) when it is not the effective
    user: a cache volume left by another uid. Empty where there is no uid
    (Windows), for root, or when the user owns it (the mode is at fault).
    """
    if not hasattr(os, "geteuid") or os.geteuid() == 0:
        return ""
    seen: set[int] = set()
    try:
        while error is not None and id(error) not in seen:
            seen.add(id(error))
            if isinstance(error, PermissionError) and error.filename:
                path = os.path.abspath(os.fsdecode(error.filename))
                while True:
                    try:
                        owner = os.stat(path).st_uid
                        break
                    except OSError:
                        if os.path.dirname(path) == path:
                            return ""
                        path = os.path.dirname(path)
                uid = os.geteuid()
                if owner == uid:
                    return ""
                return (
                    f" ('{path}' is owned by uid {owner}, not the current "
                    f"user (uid {uid}))"
                )
            error = error.__cause__ or error.__context__
    except Exception:
        # Never let the hint replace the load error it explains.
        return ""
    return ""


def _setup_stdio() -> tuple[BinaryIO, BinaryIO]:
    """Perform the stdout-hygiene dance from the protocol doc.

    1. dup fd 1 -> the protocol channel;
    2. dup2 stderr over fd 1 so stray native/library writes to stdout become
       log lines instead of frame corruption;
    3. rebind sys.stdout to sys.stderr for the same reason at Python level;
    4. binary, unbuffered modes on the protocol fds (O_BINARY on Windows).
    """
    protocol_out_fd = os.dup(1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    protocol_in_fd = os.dup(0)
    if sys.platform == "win32":
        import msvcrt

        msvcrt.setmode(protocol_out_fd, os.O_BINARY)
        msvcrt.setmode(protocol_in_fd, os.O_BINARY)
    proto_in = os.fdopen(protocol_in_fd, "rb", buffering=0)
    proto_out = os.fdopen(protocol_out_fd, "wb", buffering=0)
    return proto_in, proto_out


def _send_ok(proto_out: BinaryIO, req_id: int, **payload: Any) -> None:
    from inferio_worker import protocol

    protocol.write_frame(
        proto_out, {"type": "ok", "id": req_id, **payload}
    )


def _send_error(
    proto_out: BinaryIO, req_id: int, message: str, tb: str = "", **extra: Any
) -> None:
    """Send an `error` frame; `extra` carries the optional memory-sensing
    fields a failed `predict` can still report."""
    from inferio_worker import protocol

    protocol.write_frame(
        proto_out,
        {
            "type": "error",
            "id": req_id,
            "message": message,
            "traceback": tb,
            **extra,
        },
    )


def _memory_frame_emitter(
    proto_out: BinaryIO, req_id: int, wanted: bool
) -> Callable[[dict[str, Any]], None] | None:
    """The per-batch `memory` frame writer for one in-flight `predict`, or None
    when not wanted. Only valid until that request's reply is sent.
    """
    if not wanted:
        return None

    from inferio_worker import protocol

    def emit(sample: dict[str, Any]) -> None:
        protocol.write_frame(
            proto_out, {"type": "memory", "id": req_id, "memory": sample}
        )

    return emit


def _request_poller(stream: BinaryIO) -> Any | None:
    """A poll object for the next request on the protocol pipe, or None where
    its readiness is not the stream's: no `select.poll` (Windows), a stream
    with a Python-side buffer or none of its own descriptor, or a descriptor
    that is not a pipe or socket (a regular file always reads ready)."""
    import io
    import select
    import stat

    if not hasattr(select, "poll") or not isinstance(stream, io.FileIO):
        return None
    try:
        fd = stream.fileno()
        mode = os.fstat(fd).st_mode
    except (OSError, ValueError):
        return None
    if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)):
        return None
    poller = select.poll()
    # Hang-up and errors are reported without being asked for.
    poller.register(fd, select.POLLIN)
    return poller


def _request_before(poller: Any, deadline: float) -> bool:
    """Whether the pipe turns readable (a request, end of file or an error,
    all of which the next read handles) before `deadline` on the monotonic
    clock. A failed poll counts as no request, so the caller trims."""
    timeout_ms = max(0, int((deadline - time.monotonic()) * 1000) + 1)
    try:
        return bool(poller.poll(timeout_ms))
    except (OSError, ValueError):
        return False


def _use_worker_temp_dir(path: Any) -> None:
    """Keep disposable files under the supervisor's private directory."""
    if not isinstance(path, str) or not os.path.isabs(path) or not os.path.isdir(path):
        return

    import getpass
    import tempfile

    # TorchInductor otherwise roots its shared, per-user compiler cache at
    # tempfile.gettempdir(). Keep that default outside disposable scratch.
    if "TORCHINDUCTOR_CACHE_DIR" not in os.environ:
        try:
            username = re.sub(r'[\\/:*?"<>|]', "_", getpass.getuser())
            os.environ["TORCHINDUCTOR_CACHE_DIR"] = os.path.join(
                tempfile.gettempdir(), "torchinductor_" + username
            )
        except (OSError, KeyError, ImportError):
            # A minimal container may have no account database.
            pass
    for name in ("TMPDIR", "TEMP", "TMP"):
        os.environ[name] = path
    tempfile.tempdir = path


def _handshake(
    proto_in: BinaryIO, proto_out: BinaryIO
) -> tuple[type | None, bool, bool]:
    """Return (impl class, per-batch memory frames, request receipts).
    A failed handshake returns no class and enables no optional frames.

    v2: the handshake carries identity only (impl_class + impl_dirs). The
    class is located but not instantiated — `configure` does that later.
    Per the protocol doc, any handshake failure sends an `error` frame and
    the worker exits non-zero (the caller handles the exit).
    """
    from inferio_worker import protocol

    msg = protocol.read_frame(proto_in)
    if msg is None:
        logger.error("EOF before handshake; exiting.")
        return None, False, False
    req_id = msg.get("id", 0)
    if msg.get("type") != "handshake":
        _send_error(
            proto_out,
            req_id,
            f"Expected handshake as first frame, got {msg.get('type')!r}",
        )
        return None, False, False
    version = msg.get("protocol_version")
    if version != protocol.PROTOCOL_VERSION:
        _send_error(
            proto_out,
            req_id,
            f"Unsupported protocol version {version!r}; this worker speaks "
            f"{protocol.PROTOCOL_VERSION}",
        )
        return None, False, False
    batch_memory_frames = msg.get("batch_memory_frames") is True
    request_receipts = msg.get("request_receipts") is True
    _use_worker_temp_dir(msg.get("worker_temp_dir"))

    # cuDNN path setup before any impl module import; failure is only a
    # warning.
    try:
        from inferio_worker.cudnn import cudnn_setup

        cudnn_setup()
    except Exception as e:
        logger.warning("cuDNN setup failed: %s", e, exc_info=True)

    try:
        impl_class_name = msg["impl_class"]
        impl_dirs = msg.get("impl_dirs") or []
        from inferio_worker.discovery import find_impl_class

        impl_cls = find_impl_class(impl_class_name, impl_dirs, logger)
    except Exception as e:
        logger.error("handshake failed: %s", e, exc_info=True)
        _send_error(proto_out, req_id, str(e), traceback.format_exc())
        return None, False, False

    logger.info("Handshake ok for impl class %s", impl_class_name)
    # On Windows the direct child can be a venv launcher. A host RAM
    # probe needs the process that actually owns the model's buffers.
    _send_ok(
        proto_out,
        req_id,
        protocol_version=protocol.PROTOCOL_VERSION,
        process_id=os.getpid(),
        **({"request_receipts": True} if request_receipts else {}),
    )
    return impl_cls, batch_memory_frames, request_receipts


def _serve(proto_in: BinaryIO, proto_out: BinaryIO) -> int:
    from inferio_worker import memory, packing, protocol
    from inferio_worker.inputs import prediction_input_from_frame

    impl_cls, batch_memory_frames, request_receipts = _handshake(proto_in, proto_out)
    if impl_cls is None:
        return EXIT_HANDSHAKE_FAILED

    instance: Any | None = None
    inference_id = "<unconfigured>"
    prewarmed = False
    loaded = False
    batching_off_logged = False
    poller = _request_poller(proto_in)
    # When the C heap a predict freed is trimmed if no request comes first.
    heap_trim_at: float | None = None

    def receipt(length: int) -> None:
        # The id lives inside the body. There is only one outstanding frame,
        # so the bounded payload length is the only confirmation needed here.
        protocol.write_frame(proto_out, {"type": "receipt", "length": length})

    while True:
        if heap_trim_at is not None and not _request_before(
            poller, heap_trim_at
        ):
            memory.trim_kept_heap()
            heap_trim_at = None
        msg = protocol.read_frame(proto_in, on_header=receipt if request_receipts else None)
        if msg is None:
            # Parent closed our stdin (orchestrator gone); exit quietly.
            logger.info("stdin EOF; exiting.")
            return EXIT_OK
        if request_receipts:
            request_id = msg.get("id")
            if type(request_id) is not int or not 0 <= request_id < 2**64:
                raise protocol.ProtocolError("Expected an unsigned request id")
        req_id = msg.get("id", 0)
        mtype = msg.get("type")

        if mtype == "prewarm":
            # Valid only between handshake and configure; idempotent.
            if instance is not None:
                _send_error(
                    proto_out,
                    req_id,
                    "prewarm after configure is not allowed",
                )
                continue
            if prewarmed:
                _send_ok(proto_out, req_id)
                continue
            prepare = getattr(impl_cls, "prepare", None)
            if prepare is None:
                # No prepare() classmethod: prewarm is a no-op -> plain ok.
                prewarmed = True
                _send_ok(proto_out, req_id)
                continue
            try:
                prepare()
                prewarmed = True
                _send_ok(proto_out, req_id)
            except Exception as e:
                # Per-request and NON-fatal: the worker stays usable — a
                # failed prepare just means the later load pays the imports.
                logger.error("prewarm failed: %s", e, exc_info=True)
                _send_error(proto_out, req_id, str(e), traceback.format_exc())

        elif mtype == "configure":
            if instance is not None:
                _send_error(
                    proto_out,
                    req_id,
                    f"already configured (as {inference_id}); configure is "
                    "allowed exactly once per worker",
                )
                continue
            requested_id = msg.get("inference_id", "<unknown>")
            config = msg.get("config") or {}
            try:
                instance = impl_cls(**config)
            except Exception as e:
                # Per-request: a failed instantiation leaves the worker
                # un-configured but alive (configure may be retried).
                instance = None
                logger.error(
                    "%s - configure failed: %s", requested_id, e, exc_info=True
                )
                _send_error(proto_out, req_id, str(e), traceback.format_exc())
                continue
            inference_id = requested_id
            logger.info("Configured as %s", inference_id)
            _send_ok(proto_out, req_id)

        elif mtype == "load":
            if instance is None:
                _send_error(
                    proto_out,
                    req_id,
                    "load before configure",
                )
                continue
            # A handshake failure would make an eager prewarm slot respawn
            # every sweep. A load failure reaches the model's cooldown.
            problem = rocr_torch_problem()
            if problem is not None:
                _send_error(proto_out, req_id, problem)
                continue
            before: dict = {}
            try:
                # Bracket the load for the footprint the orchestrator charges.
                before = memory.begin_load()
                # Idempotency lives in the impl's own load() guard
                # (InferenceModel implementations early-return when loaded).
                instance.load()
                # Raises on a pin that named nothing (a silent CPU fallback);
                # then prices the load and runs the GQA check.
                report, _ = memory.after_load(
                    lambda: memory.finish_load(before, instance)
                )
                loaded = True
                # Canvas and token window from the downloaded model config.
                canvas_pixels = packing.impl_canvas_pixels(instance)
                if canvas_pixels is not None:
                    report["canvas_pixels"] = canvas_pixels
                max_tokens = packing.impl_max_tokens(instance)
                if max_tokens is not None:
                    report["max_tokens"] = max_tokens
                _send_ok(proto_out, req_id, **report)
            except Exception as e:
                # Stops the context probe `begin_load` started.
                memory.abort_load(before)
                message = str(e) + permission_owner_hint(e)
                logger.error(
                    "%s - load failed: %s", inference_id, message, exc_info=True
                )
                _send_error(proto_out, req_id, message, traceback.format_exc())

        elif mtype == "predict":
            if instance is None:
                _send_error(
                    proto_out,
                    req_id,
                    "predict before configure",
                )
                continue
            if not loaded:
                _send_error(
                    proto_out,
                    req_id,
                    "predict before a successful load",
                )
                continue
            grant = msg.get("grant")
            if not isinstance(grant, dict):
                grant = None
            failed = False
            trimmed_mb = memory.take_trimmed_heap_mb()
            try:
                inputs = [
                    prediction_input_from_frame(entry)
                    for entry in msg.get("inputs") or []
                ]
                if grant is None:
                    # The whole window in one GPU batch.
                    _send_ok(
                        proto_out,
                        req_id,
                        **packing.run_grantless_window(instance, inputs),
                    )
                elif packing.batching_disabled(instance):
                    if not batching_off_logged:
                        batching_off_logged = True
                        logger.info(
                            "%s - batching disabled, running eligible inputs in "
                            "one predict call (no calibration units reported)",
                            inference_id,
                        )
                    _send_ok(
                        proto_out,
                        req_id,
                        **packing.run_unbatched_window(instance, inputs, grant),
                    )
                else:
                    grant["batch_starts"] = request_receipts and batch_memory_frames
                    # The grant may count the heap trimmed since the last
                    # reply as held (`memory.trim_kept_heap`).
                    grant["heap_trimmed_mb"] = trimmed_mb
                    _send_ok(
                        proto_out,
                        req_id,
                        **packing.run_window(
                            instance,
                            inputs,
                            grant,
                            _memory_frame_emitter(
                                proto_out, req_id, batch_memory_frames
                            ),
                        ),
                    )
            except Exception as e:
                # Includes serialization failures from write_frame (bad
                # output type, oversized response): packing happens before
                # any byte hits the stream, so we can still reply with a
                # clean error frame and keep serving.
                failed = True
                logger.error(
                    "%s - predict failed: %s", inference_id, e, exc_info=True
                )
                extra: dict[str, Any] = {}
                measurements = getattr(e, "measurements", None)
                if measurements:
                    # A partial window still measured what ran.
                    extra["measurements"] = measurements
                    sample = memory.device_memory_sample()
                    if sample is not None:
                        extra["memory"] = sample
                _send_error(
                    proto_out, req_id, str(e), traceback.format_exc(), **extra
                )
            # The window's inputs are not held while waiting for the next
            # request, and what they occupied goes back to the OS: at once,
            # or, on a worker that keeps its heap for the next window, once
            # none has come for `IDLE_HEAP_TRIM_SECONDS`. A later request
            # other than `predict` does not extend that.
            msg = inputs = None
            if not memory.defers_heap_trim():
                memory.return_freed_memory()
                heap_trim_at = None
            elif failed or poller is None:
                # The reply's last `rss_after_mb` was read before this trim.
                memory.trim_kept_heap()
                heap_trim_at = None
            else:
                heap_trim_at = time.monotonic() + IDLE_HEAP_TRIM_SECONDS
            memory.count_paging_from_last_reading(False)

        elif mtype == "unload":
            # Valid in every state: a parked prewarmed worker with no
            # instance is dismissed the same way (ok + exit 0).
            try:
                if loaded and instance is not None:
                    instance.unload()
            except Exception as e:
                # Stay alive per the error semantics; the orchestrator's
                # terminate/kill ladder handles a worker that cannot unload.
                logger.error(
                    "%s - unload failed: %s", inference_id, e, exc_info=True
                )
                _send_error(proto_out, req_id, str(e), traceback.format_exc())
                continue
            _send_ok(proto_out, req_id)
            proto_out.flush()
            logger.info("Unloaded; exiting.")
            return EXIT_OK

        elif mtype == "trim":
            # Release the allocator's unused pool; never an error.
            released = memory.empty_cache(memory.TRIM_RELEASE)
            if heap_trim_at is not None:
                # And the C heap kept for the next window.
                memory.trim_kept_heap()
                heap_trim_at = None
            trim_payload: dict[str, Any] = {}
            if released:
                packing.note_trimmed()
                released_mb, release_ms = memory.last_release()
                if released_mb is not None:
                    trim_payload["released_mb"] = released_mb
                if release_ms is not None:
                    trim_payload["release_ms"] = release_ms
                logger.info(
                    "%s - released the allocator pool on request: handed back "
                    "%s MiB",
                    inference_id,
                    "?" if released_mb is None else released_mb,
                )
            sample = memory.device_memory_sample()
            if sample is not None:
                # After the release, so `reserved_mb` is what to charge now.
                trim_payload["memory"] = sample
            _send_ok(proto_out, req_id, **trim_payload)

        elif mtype == "ping":
            _send_ok(proto_out, req_id)

        else:
            _send_error(
                proto_out, req_id, f"unsupported request type: {mtype!r}"
            )


# Set by the gateway on Linux, where every worker leads its own process group.
GROUP_GUARD_ENV = "PANOPTIKON_WORKER_GROUP_GUARD"

# Run as `python -I -S -B -c GROUP_GUARD_PROGRAM <pidfd> <pgid>`: waits on a
# pidfd for the worker itself, then SIGKILLs its own process group. Leaves on
# anything else (a moved group, an invalid fd, an interrupt) without a kill.
GROUP_GUARD_PROGRAM = """\
# panoptikon worker group guard: kills this process group once its leader exits
import os, select, sys
fd, group = int(sys.argv[1]), int(sys.argv[2])
if os.getpgrp() != group:
    raise SystemExit
poll = select.poll()
poll.register(fd, select.POLLIN)
while True:
    events = 0
    for _, mask in poll.poll():
        events |= mask
    if events & (select.POLLNVAL | select.POLLERR):
        raise SystemExit
    if events & (select.POLLIN | select.POLLHUP):
        break
if os.getpgrp() == group:
    os.kill(0, 9)
"""

# The running guard. Held for the worker's life, so it is never collected
# (and reaped) while it guards.
_group_guard: Any = None


def _pidfd_open(pid: int) -> int:
    """`os.pidfd_open`, or the C library's `pidfd_open` (glibc 2.36+) for a
    Python built without it: portable builds made against old kernel headers
    omit it. The descriptor is close-on-exec either way. Raises `OSError`
    when neither exists or the kernel refuses (older than 5.3, seccomp)."""
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    import errno

    try:
        import ctypes

        call = ctypes.CDLL(None, use_errno=True).pidfd_open
    except (ImportError, AttributeError, OSError):
        raise OSError(
            errno.ENOSYS, "neither os.pidfd_open nor libc pidfd_open exists"
        ) from None
    call.argtypes = (ctypes.c_int, ctypes.c_uint)
    call.restype = ctypes.c_int
    fd = call(pid, 0)
    if fd < 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    return fd


def _arm_group_guard() -> None:
    """Make helpers this worker starts (ffmpeg, DataLoader workers) die with it.

    When the gateway dies without cleanup, the kernel kills the worker alone
    (`PR_SET_PDEATHSIG`), and nothing signals a process group whose leader
    exits. A small guard process in this group therefore waits on a pidfd
    for exactly this process. Once the worker has exited, however that
    happened, the guard SIGKILLs its own group with `kill(0)`. No stored pid
    or pgid is ever signalled, and descendants that left the group (`setsid`)
    are not followed.

    The guard is armed only on the gateway's request (`GROUP_GUARD_ENV`,
    consumed here so impl children never see it) and only when this process
    leads its own group, never under a PID 1 parent. Without pidfds, or if
    the spawn fails, the worker runs without it, as before.
    """
    global _group_guard
    if os.environ.pop(GROUP_GUARD_ENV, None) != "1":
        return
    if sys.platform != "linux":
        return
    if not sys.executable:
        return
    if os.getppid() == 1:
        # A PID 1 gateway (a container without an init; it does not ask) or
        # one already gone: nothing would reap the guard.
        return
    pid = os.getpid()
    if os.getpgrp() != pid:
        logger.warning(
            "not arming the worker group guard: this worker does not lead its "
            "own process group"
        )
        return
    import subprocess

    try:
        fd = _pidfd_open(pid)
    except OSError as e:
        logger.warning(
            "worker group guard unavailable (pidfd_open: %s); helper processes "
            "this worker starts can outlive it",
            e,
        )
        return
    try:
        _group_guard = subprocess.Popen(
            [
                sys.executable,
                *("-I", "-S", "-B", "-c", GROUP_GUARD_PROGRAM),
                *(str(fd), str(pid)),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            pass_fds=(fd,),
            close_fds=True,
            cwd="/",
        )
    except (OSError, ValueError, subprocess.SubprocessError) as e:
        logger.warning(
            "worker group guard could not start (%s); helper processes this "
            "worker starts can outlive it",
            e,
        )
    finally:
        os.close(fd)


def main() -> int:
    proto_in, proto_out = _setup_stdio()
    logging.basicConfig(
        stream=sys.stderr,
        level=os.getenv("INFERIO_WORKER_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    # Before any model import or subprocess work, so no helper predates it.
    _arm_group_guard()
    try:
        return _serve(proto_in, proto_out)
    except MemoryError:
        logger.error("Fatal worker error: host RAM exhausted")
        return EXIT_OUT_OF_MEMORY
    except Exception as e:
        # ProtocolError (oversized/garbled frames, EOF mid-frame) and any
        # other unrecoverable failure: log and exit non-zero; the
        # orchestrator surfaces the stderr tail.
        from inferio_worker.protocol import ProtocolError

        if isinstance(e, ProtocolError):
            logger.error("Fatal protocol error: %s", e)
            return EXIT_PROTOCOL_ERROR
        logger.error("Fatal worker error: %s", e, exc_info=True)
        return EXIT_INTERNAL_ERROR


if __name__ == "__main__":
    sys.exit(main())
