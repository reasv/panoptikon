"""The worker's process-group guard (Linux), driven through the real
`python -m inferio_worker` entry point.

The gateway asks for the guard with `PANOPTIKON_WORKER_GROUP_GUARD=1` and
starts each worker as the leader of its own process group. When the gateway
dies without cleanup, the kernel SIGKILLs the worker alone. A SIGKILL of
the worker pid here reproduces exactly that last step. A helper the worker
started (ffmpeg, a DataLoader worker) stands in as a `sleep` that joins the
worker's group.

Every process here is this test's own child and is stopped through its
handle. The only group that is ever signalled is the worker's, and only by
the guard, from inside that group.
"""

from __future__ import annotations

import os
import select
import signal
import struct
import subprocess
import sys
import time
from pathlib import Path

import msgpack
import pytest

from inferio_worker import __main__ as entry


def _pidfds_work() -> bool:
    try:
        os.close(entry._pidfd_open(os.getpid()))
    except OSError:
        return False
    return True


pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or not _pidfds_work(),
    reason="the group guard needs Linux pidfds",
)

REPO_ROOT = Path(__file__).resolve().parents[3]
SRC_DIR = REPO_ROOT / "python"
FIXTURE_DIR = Path(__file__).resolve().parent / "fixture_impls"
GROUP_GUARD_ENV = "PANOPTIKON_WORKER_GROUP_GUARD"
GUARD_TAG = b"panoptikon worker group guard"
# The real entry module, run as `python -m` does, by an interpreter whose `os`
# lacks `pidfd_open`: what a portable build made against old headers is.
WITHOUT_OS_PIDFD = (
    "import os, runpy; vars(os).pop('pidfd_open', None); "
    "runpy.run_module('inferio_worker', run_name='__main__', alter_sys=True)"
)


@pytest.fixture()
def children():
    """Every process a test starts, stopped and reaped by handle afterwards."""
    started: list[subprocess.Popen] = []
    yield started
    for proc in reversed(started):
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)


def spawn_worker(
    children: list[subprocess.Popen],
    tmp_path: Path,
    *,
    guard: bool,
    process_group: int = 0,
    pidfd_from: str = "os",
) -> subprocess.Popen:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(SRC_DIR) + os.pathsep + env.get("PYTHONPATH", "")
    env["NO_CUDNN"] = "true"
    env["INFERIO_WORKER"] = "1"
    env.pop(GROUP_GUARD_ENV, None)
    if guard:
        env[GROUP_GUARD_ENV] = "1"
    stderr = open(tmp_path / "worker.stderr", "wb")
    try:
        entry_args = {
            "os": ["-m", "inferio_worker"],
            "libc": ["-c", WITHOUT_OS_PIDFD],
        }[pidfd_from]
        worker = subprocess.Popen(
            [sys.executable, *entry_args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
            env=env,
            cwd=str(REPO_ROOT),
            process_group=process_group,
        )
    finally:
        stderr.close()
    children.append(worker)
    return worker


def handshake(worker: subprocess.Popen) -> None:
    """One handshake round trip: the worker has passed its startup, guard
    included, once it answers."""
    payload = msgpack.packb(
        {
            "type": "handshake",
            "id": 1,
            "protocol_version": 2,
            "impl_class": "echo_test",
            "impl_dirs": [str(FIXTURE_DIR)],
        },
        use_bin_type=True,
    )
    worker.stdin.write(struct.pack("<I", len(payload)) + payload)
    worker.stdin.flush()
    (length,) = struct.unpack("<I", worker.stdout.read(4))
    reply = msgpack.unpackb(worker.stdout.read(length), raw=False)
    assert reply["type"] == "ok", reply


def unload(worker: subprocess.Popen) -> None:
    payload = msgpack.packb({"type": "unload", "id": 2}, use_bin_type=True)
    worker.stdin.write(struct.pack("<I", len(payload)) + payload)
    worker.stdin.flush()
    (length,) = struct.unpack("<I", worker.stdout.read(4))
    assert msgpack.unpackb(worker.stdout.read(length))["type"] == "ok"


def sleeper(children: list[subprocess.Popen], pgid: int) -> subprocess.Popen:
    """A long-running `sleep` in group `pgid` (0: a new group it leads)."""
    proc = subprocess.Popen(
        ["sleep", "300"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        process_group=pgid,
    )
    children.append(proc)
    assert os.getpgid(proc.pid) == (pgid or proc.pid)
    return proc


def join_group(children: list[subprocess.Popen], pgid: int) -> subprocess.Popen:
    """A helper in the worker's group, as an impl's own child is."""
    return sleeper(children, pgid)


def guards_of(worker: subprocess.Popen) -> list[int]:
    """The worker's own children running the guard program."""
    path = f"/proc/{worker.pid}/task/{worker.pid}/children"
    found = []
    for pid in Path(path).read_text().split():
        try:
            cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
        except OSError:
            continue
        if GUARD_TAG in cmdline:
            found.append(int(pid))
    return found


def running_in_group(pid: int, pgid: int) -> bool:
    """Whether `pid` is still a live (not zombie) member of `pgid`."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    state, _ppid, group = stat.rsplit(")", 1)[1].split()[:3]
    return state not in ("Z", "X") and int(group) == pgid


def wait_until(predicate, within: float) -> bool:
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


@pytest.mark.parametrize("pidfd_from", ["os", "libc"])
def test_a_killed_worker_takes_the_helpers_in_its_group_with_it(
    children, tmp_path, pidfd_from
) -> None:
    if pidfd_from == "libc" and not _libc_has_pidfd_open():
        pytest.skip("this C library has no pidfd_open")
    worker = spawn_worker(children, tmp_path, guard=True, pidfd_from=pidfd_from)
    handshake(worker)
    guards = guards_of(worker)
    assert len(guards) == 1, (worker.pid, guards)
    (guard,) = guards
    assert os.getpgid(guard) == worker.pid, "in the worker's group"
    environ = Path(f"/proc/{guard}/environ").read_bytes().split(b"\0")
    assert not any(
        e.startswith(GROUP_GUARD_ENV.encode() + b"=") for e in environ
    ), "the worker consumes the marker before it starts anything"
    helper = join_group(children, worker.pid)
    time.sleep(0.5)
    assert helper.poll() is None, "the guard leaves a live worker's group alone"

    # What the kernel does to the worker when the gateway dies.
    worker.kill()
    assert worker.wait(timeout=10) == -signal.SIGKILL

    assert helper.wait(timeout=10) == -signal.SIGKILL, "the helper outlived it"
    assert wait_until(
        lambda: not running_in_group(guard, worker.pid), 10
    ), "the guard went with the group"


def test_without_the_guard_a_helper_outlives_its_worker(
    children, tmp_path
) -> None:
    """The negative control: the orphaned helper this guard exists to stop."""
    worker = spawn_worker(children, tmp_path, guard=False)
    handshake(worker)
    assert guards_of(worker) == []
    helper = join_group(children, worker.pid)

    worker.kill()
    assert worker.wait(timeout=10) == -signal.SIGKILL
    time.sleep(1.0)
    assert helper.poll() is None, "without the guard the helper survives"


def test_a_graceful_exit_keeps_its_status_and_still_stops_its_helpers(
    children, tmp_path
) -> None:
    worker = spawn_worker(children, tmp_path, guard=True)
    handshake(worker)
    helper = join_group(children, worker.pid)
    unload(worker)
    assert worker.wait(timeout=30) == 0
    assert helper.wait(timeout=10) == -signal.SIGKILL


def test_the_guard_is_not_armed_in_a_group_the_worker_does_not_lead(
    children, tmp_path
) -> None:
    """A guard there would kill a group that is not the worker's own."""
    leader = sleeper(children, 0)
    worker = spawn_worker(
        children, tmp_path, guard=True, process_group=leader.pid
    )
    handshake(worker)
    assert guards_of(worker) == []
    worker.kill()
    assert worker.wait(timeout=10) == -signal.SIGKILL
    time.sleep(1.0)
    assert leader.poll() is None, "nothing signalled the foreign group"
    stderr = (tmp_path / "worker.stderr").read_text(errors="replace")
    assert "does not lead its own process group" in stderr, stderr


def _libc_has_pidfd_open() -> bool:
    try:
        import ctypes
    except ImportError:
        return False
    return hasattr(ctypes.CDLL(None), "pidfd_open")


def test_pidfd_open_falls_back_to_the_c_library(children, monkeypatch) -> None:
    if not _libc_has_pidfd_open():
        pytest.skip("this C library has no pidfd_open")
    monkeypatch.delattr(os, "pidfd_open", raising=False)
    child = sleeper(children, 0)
    fd = entry._pidfd_open(child.pid)
    try:
        poll = select.poll()
        poll.register(fd, select.POLLIN)
        assert poll.poll(0) == [], "not readable while the process runs"
        child.kill()
        child.wait(timeout=10)
        events = poll.poll(1000)
        assert [ready for ready, _ in events] == [fd], events
        assert events[0][1] & select.POLLIN, events
    finally:
        os.close(fd)


@pytest.fixture()
def no_spawn(monkeypatch):
    """`_arm_group_guard` in this process, with every way to arm a guard here
    (in pytest's own group) failing the test instead."""

    def refuse(*_args, **_kwargs):
        raise AssertionError("must not start a guard")

    monkeypatch.setattr(subprocess, "Popen", refuse)
    monkeypatch.setattr(os, "getpgrp", os.getpid)
    monkeypatch.setenv(GROUP_GUARD_ENV, "1")
    monkeypatch.setattr(entry, "_group_guard", None)
    yield monkeypatch
    assert entry._group_guard is None
    assert GROUP_GUARD_ENV not in os.environ, "the marker is always consumed"


def test_without_any_pidfd_the_worker_runs_unguarded(no_spawn, caplog) -> None:
    import ctypes

    # A container's PID 1 shell can be pytest's parent and bypass pidfd lookup.
    no_spawn.setattr(os, "getppid", lambda: 2)
    no_spawn.delattr(os, "pidfd_open", raising=False)
    no_spawn.setattr(ctypes, "CDLL", lambda *_args, **_kwargs: object())
    entry._arm_group_guard()
    assert "worker group guard unavailable" in caplog.text


def test_a_pid_1_parent_gets_no_guard(no_spawn) -> None:
    def refuse(_pid):
        raise AssertionError("must not open a pidfd")

    no_spawn.setattr(os, "getppid", lambda: 1)
    no_spawn.setattr(entry, "_pidfd_open", refuse)
    entry._arm_group_guard()
