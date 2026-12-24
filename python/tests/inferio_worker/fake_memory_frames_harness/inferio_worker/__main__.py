"""A fake inferio worker that writes whatever the mid-request stream test
under examination needs, and nothing else.

The real harness only emits allocator samples when it has an accelerator
to measure, so it cannot drive all reader paths on a test host. This fake speaks the framing directly and writes the exact
sequence named by INFERIO_FAKE_FRAMES before each `predict` reply:

    memory   N `memory` frames for the request in flight, each carrying a
             sample whose `reserved_mb` is the frame's 1-based index * 100
             (default N=2)
    foreign  one `memory` frame for a *different* id — a desynchronized
             stream, which must stay fatal
    unknown  one frame of an unrecognized type for the request in flight —
             likewise fatal, exactly as before the reader loop existed
    silent   nothing at all, whatever the handshake asked for: an
             orchestrator's-eye view of a worker predating the capability
    require  as `memory`, but the handshake FAILS unless the orchestrator
             announced `batch_memory_frames: true` — so a spawn that
             succeeds is the assertion that it did
    receipt-*  opt in to header receipts, then violate that contract on
             predict. Other modes exercise peers predating the extension.
    mps-*    report one measurement per predict so the dispatcher test
             can account for each attempted frame, including retries.

INFERIO_FAKE_REPLY_MEMORY=0 drops the response-level sample from the reply,
which is how a test reads what the frames alone left behind.
See panoptikon/src/inferio/worker.rs's per-batch memory frame tests.
"""

import os
import struct
import sys

import msgpack

FREE_MB = 4096
TOTAL_MB = 8192


def _read_exact(stream, size: int) -> bytes:
    buf = bytearray()
    while len(buf) < size:
        chunk = stream.read(size - len(buf))
        if not chunk:
            raise SystemExit(0)
        buf += chunk
    return bytes(buf)


def _read_frame(stream) -> tuple[int, dict]:
    (length,) = struct.unpack("<I", _read_exact(stream, 4))
    return length, msgpack.unpackb(_read_exact(stream, length), raw=False)


def _write_frame(stream, message: dict) -> None:
    payload = msgpack.packb(message, use_bin_type=True)
    stream.write(struct.pack("<I", len(payload)) + payload)
    stream.flush()


def _sample(reserved_mb: int) -> dict:
    return {
        "free_mb": FREE_MB - reserved_mb,
        "total_mb": TOTAL_MB,
        "free_source": "nvml",
        "reserved_mb": reserved_mb,
        "allocated_mb": reserved_mb,
    }


def _mid_request_frames(out, req_id: int, mode: str, count: int) -> None:
    if mode == "silent":
        return
    if mode == "require":
        mode = "memory"
    if mode == "foreign":
        _write_frame(out, {"type": "memory", "id": req_id + 1000,
                           "memory": _sample(100)})
        return
    if mode == "unknown":
        _write_frame(out, {"type": "progress", "id": req_id, "done": 1})
        return
    for index in range(1, count + 1):
        _write_frame(out, {"type": "memory", "id": req_id,
                           "memory": _sample(100 * index)})


def _metal_reply(req_id: int, inputs: list[dict], fallback: bool) -> dict:
    data = [item["data"] for item in inputs]
    batch: dict = {"items": len(data), "units": len(data)}
    reply = {"id": req_id, "measurements": [batch]}
    if fallback and len(data) > 1:
        return {**reply, "type": "error", "message": "retry requests separately"}
    if 1 not in data:
        return {**reply, "type": "ok", "outputs": data}
    batch.update(
        oom=True, reserved_after_mb=1732,
        oom_class={
            "device": "mps", "source": "marker", "host_ram": False,
            "exception": "inferio.impl.utils.InferenceOOMError", "free_mb_at_failure": 0,
        },
    )
    message = "INFERENCE_OOM_BATCH_SIZE_1: MPS backend out of memory (private)"
    if len(data) > 1:
        message = f"INFERENCE_OOM_WINDOW: packed inputs: {message}"
    return {
        **reply, "type": "error", "message": message,
        "memory": {"free_source": "mps", "free_mb": 100_000,
                   "reserved_mb": 1732, "allocated_mb": 360},
    }


def main() -> None:
    mode = os.getenv("INFERIO_FAKE_FRAMES", "memory")
    count = int(os.getenv("INFERIO_FAKE_FRAME_COUNT", "2"))
    out_fd = os.dup(1)
    os.dup2(2, 1)
    in_fd = os.dup(0)
    if sys.platform == "win32":
        import msvcrt

        msvcrt.setmode(out_fd, os.O_BINARY)
        msvcrt.setmode(in_fd, os.O_BINARY)
    proto_in = os.fdopen(in_fd, "rb", buffering=0)
    proto_out = os.fdopen(out_fd, "wb", buffering=0)

    while True:
        length, msg = _read_frame(proto_in)
        req_id = msg.get("id", 0)
        mtype = msg.get("type")
        receipts = mode.startswith("receipt-")
        if receipts and mtype != "handshake":
            receipt = {"type": "receipt", "length": length}
            if mtype == "predict":
                if mode == "receipt-stall":
                    continue
                if mode == "receipt-long":
                    proto_out.write(struct.pack("<I", 65))
                    continue
                if mode == "receipt-wrong-size":
                    receipt["length"] += 1
                if mode == "receipt-absent":
                    _write_frame(proto_out, {"type": "ok", "id": req_id})
                    continue
            _write_frame(proto_out, receipt)
            if mtype == "predict":
                reply = {"type": "ok"}
                if mode != "receipt-no-id":
                    reply["id"] = req_id + 1
                _write_frame(proto_out, reply)
                continue
        if mtype == "handshake":
            if mode == "require" and msg.get("batch_memory_frames") is not True:
                _write_frame(
                    proto_out,
                    {
                        "type": "error",
                        "id": req_id,
                        "message": "handshake did not announce "
                        "batch_memory_frames",
                        "traceback": "",
                    },
                )
                raise SystemExit(1)
            _write_frame(
                proto_out,
                {
                    "type": "ok",
                    "id": req_id,
                    "protocol_version": 2,
                    **({"request_receipts": True} if receipts else {}),
                },
            )
        elif mtype == "load" and mode.startswith("mps-"):
            _write_frame(proto_out, {"type": "ok", "id": req_id,
                                     "device_kind": "mps", "reserved_at_load_mb": 1384})
        elif mtype == "predict" and mode.startswith("mps-"):
            _write_frame(proto_out, _metal_reply(req_id, msg["inputs"], mode == "mps-fallback"))
        elif mtype == "predict":
            _mid_request_frames(proto_out, req_id, mode, count)
            inputs = msg.get("inputs") or []
            reply = {
                "type": "ok",
                "id": req_id,
                "outputs": [{"echo": index} for index in range(len(inputs))],
            }
            if os.getenv("INFERIO_FAKE_REPLY_MEMORY") != "0":
                reply["memory"] = _sample(100 * (count + 1))
            _write_frame(proto_out, reply)
        elif mtype == "unload":
            _write_frame(proto_out, {"type": "ok", "id": req_id})
            return
        else:
            _write_frame(proto_out, {"type": "ok", "id": req_id})


if __name__ == "__main__":
    main()
