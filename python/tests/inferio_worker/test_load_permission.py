"""A model load that fails with `PermissionError` names who owns the path
(C-E9): a cache volume left by another uid otherwise reads as a bare
"Permission denied". The original message and traceback stay as they were.
"""

from __future__ import annotations

import errno
import os
import struct
import subprocess
import sys
import uuid
from pathlib import Path

import msgpack
import pytest

from inferio_worker.__main__ import permission_owner_hint

SRC_DIR = Path(__file__).resolve().parents[2]

posix_only = pytest.mark.skipif(
    not hasattr(os, "geteuid"), reason="no POSIX uids on this platform"
)


def denied(path) -> PermissionError:
    return PermissionError(errno.EACCES, "Permission denied", path)


@pytest.fixture()
def foreign_uid(monkeypatch):
    """Run the hint as a uid that does not own tmp_path."""
    if not hasattr(os, "geteuid") or os.geteuid() == 0:
        pytest.skip("needs a non-root POSIX user")
    me = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: me + 1)
    return me


@posix_only
def test_names_the_owner_of_the_nearest_existing_folder(tmp_path, foreign_uid):
    missing = tmp_path / "hub" / "models--x" / ".lock"
    hint = permission_owner_hint(denied(str(missing)))
    assert hint == (
        f" ('{tmp_path}' is owned by uid {foreign_uid}, not the current user "
        f"(uid {foreign_uid + 1}))"
    )
    # An existing file is named itself, also as bytes.
    f = tmp_path / "weights.bin"
    f.write_bytes(b"")
    assert f"'{f}' is owned" in permission_owner_hint(denied(os.fsencode(f)))


@posix_only
def test_finds_the_permission_error_anywhere_in_the_chain(
    tmp_path, foreign_uid
):
    try:
        try:
            raise denied(str(tmp_path / "x"))
        except PermissionError as inner:
            raise OSError("Can't load the model") from inner
    except OSError as outer:
        assert f"'{tmp_path}' is owned" in permission_owner_hint(outer)
    try:
        try:
            raise denied(str(tmp_path / "x"))
        except PermissionError:
            raise RuntimeError("while loading")
    except RuntimeError as outer:
        assert f"'{tmp_path}' is owned" in permission_owner_hint(outer)


@posix_only
def test_says_nothing_it_cannot_back(tmp_path, monkeypatch):
    if os.geteuid() == 0:
        pytest.skip("needs a non-root POSIX user")
    # The user's own folder: the mode is at fault, not the owner.
    assert permission_owner_hint(denied(str(tmp_path / "x"))) == ""
    # No path, another error type, a path that is not a path.
    assert permission_owner_hint(PermissionError("denied")) == ""
    assert permission_owner_hint(FileNotFoundError(2, "gone", "/x")) == ""
    assert permission_owner_hint(denied(3)) == ""
    # A cycle in the chain ends.
    a, b = RuntimeError("a"), RuntimeError("b")
    a.__context__, b.__context__ = b, a
    assert permission_owner_hint(a) == ""
    # Root, and a platform without uids.
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    assert permission_owner_hint(denied("/root/x")) == ""
    monkeypatch.delattr(os, "geteuid")
    assert permission_owner_hint(denied("/root/x")) == ""


IMPL = '''
import os


class DeniedLoad:
    def __init__(self, path):
        self.path = path

    @classmethod
    def name(cls):
        return "denied_load_test"

    def load(self):
        os.mkdir(self.path)

    def predict(self, inputs):
        return []

    def unload(self):
        pass


IMPL_CLASS = DeniedLoad
'''


def frame(message: dict) -> bytes:
    payload = msgpack.packb(message, use_bin_type=True)
    return struct.pack("<I", len(payload)) + payload


def frames(data: bytes) -> list[dict]:
    out = []
    while data:
        (length,) = struct.unpack("<I", data[:4])
        out.append(msgpack.unpackb(data[4 : 4 + length], raw=False))
        data = data[4 + length :]
    return out


@posix_only
def test_a_load_into_a_foreign_folder_names_its_owner(tmp_path):
    """The real worker, a real mkdir under '/' (root-owned on every POSIX
    host). Skipped where that is not a PermissionError for this user."""
    target = f"/inferio-permission-test-{uuid.uuid4().hex}"
    try:
        os.mkdir(target)
    except PermissionError:
        pass
    except OSError as e:
        pytest.skip(f"mkdir under / fails differently here: {e}")
    else:
        os.rmdir(target)
        pytest.skip("this user can write /")
    owner = os.stat("/").st_uid
    if owner == os.geteuid():
        pytest.skip("this user owns /")

    (tmp_path / "denied_load_impl.py").write_text(IMPL)
    requests = [
        {
            "type": "handshake",
            "id": 1,
            "protocol_version": 2,
            "impl_class": "denied_load_test",
            "impl_dirs": [str(tmp_path)],
        },
        {
            "type": "configure",
            "id": 2,
            "inference_id": "test/denied",
            "config": {"path": target},
        },
        {"type": "load", "id": 3},
        {"type": "unload", "id": 4},
    ]
    env = dict(os.environ, PYTHONPATH=str(SRC_DIR), NO_CUDNN="true")
    env["INFERIO_WORKER"] = "1"
    proc = subprocess.run(
        [sys.executable, "-m", "inferio_worker"],
        input=b"".join(frame(r) for r in requests),
        capture_output=True,
        env=env,
        cwd=str(SRC_DIR),
        timeout=120,
    )
    stderr = proc.stderr.decode(errors="replace")
    assert proc.returncode == 0, stderr
    replies = frames(proc.stdout)
    assert [r["type"] for r in replies] == ["ok", "ok", "error", "ok"], stderr
    load = replies[2]
    original = f"[Errno 13] Permission denied: '{target}'"
    assert load["message"] == (
        f"{original} ('/' is owned by uid {owner}, not the current user "
        f"(uid {os.geteuid()}))"
    )
    # The traceback keeps the original exception untouched.
    assert load["traceback"].rstrip().endswith(f"PermissionError: {original}")
    assert f"load failed: {load['message']}" in stderr
