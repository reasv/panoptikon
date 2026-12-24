"""What `loadgen.py` counts, hints and draws, against a local stand-in server.

The stand-in answers predict the way `http.rs` does: a JSON envelope whose
error slots read `{"__error__": ...}`, a binary body for all-binary outputs,
and plain HTTP errors. Fault-injection legs fail every request on purpose,
so the driver still exits 0 there and the summary carries the failures.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from calibration_test_support import load_script

HERE = Path(__file__).resolve().parents[1]
loadgen = load_script("_calib_loadgen_accounting", HERE / "loadgen.py")


def _corpus(root: Path, count: int) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    items = []
    for index in range(count):
        path = root / f"t{index:03d}.txt"
        path.write_text(f"item {index}")
        items.append({"id": f"t{index:03d}", "kind": "text",
                      "path": path.name, "abspath": str(path)})
    manifest = root / "manifest.json"
    manifest.write_text(json.dumps({"root": str(root), "items": items}))
    return manifest


class _Server:
    """Answers each predict with the next scripted reply, recording queries."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.queries = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # noqa: D401 - silence
                pass

            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                inputs = body.count(b'"text"')
                with outer.lock:
                    outer.queries.append(parse_qs(urlparse(self.path).query))
                    reply = (outer.replies.pop(0) if len(outer.replies) > 1
                             else outer.replies[0])
                status, kind = reply
                if kind == "binary":
                    payload, content = b"\x00" * 8, "application/octet-stream"
                elif kind == "error_slot":
                    outputs = [{"ok": True}] * inputs
                    outputs[0] = {"__error__": {"class": "input",
                                                "message": "unreadable"}}
                    payload = json.dumps({"outputs": outputs}).encode()
                    content = "application/json"
                elif kind == "json":
                    payload = json.dumps(
                        {"outputs": [{"ok": True}] * inputs}).encode()
                    content = "application/json"
                else:
                    payload = json.dumps({"detail": "boom"}).encode()
                    content = "application/json"
                self.send_response(status)
                self.send_header("Content-Type", content)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        self.thread = threading.Thread(target=self.httpd.serve_forever,
                                       daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()


def _rows(path: Path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def _run(base, out, spec, *extra):
    loadgen._stop.clear()
    return loadgen.main(["--base", base, "--out", str(out), "--quiet",
                         "--model", spec, *extra])


def test_the_summary_counts_failed_and_errored_items(tmp_path):
    manifest = _corpus(tmp_path / "c", 8)
    out = tmp_path / "load.jsonl"
    replies = [(200, "json"), (200, "error_slot"), (500, "detail"),
               (200, "binary")]
    with _Server(replies) as server:
        rc = _run(server.base, out,
                  f"id=g/m,items=2,requests=4,mode=text,corpus={manifest}")
    # The driver ran: a fault-injection leg that fails requests still exits 0.
    assert rc == 0
    rows = _rows(out)
    requests = [row for row in rows if row["kind"] == "request"]
    assert [(r["status"], r["ok"], r["ok_items"], r["failed_items"])
            for r in sorted(requests, key=lambda r: r["seq"])] == [
        (200, True, 2, 0), (200, True, 1, 1), (500, False, 0, 2),
        (200, True, 2, 0)]
    summary = rows[-1]["models"]["g/m"]
    assert (summary["requests"], summary["ok"], summary["failed"]) == (4, 3, 1)
    assert summary["items"] == 8
    assert (summary["ok_items"], summary["failed_items"]) == (5, 3)
    assert (summary["output_errors"],
            summary["requests_with_output_errors"]) == (1, 1)
    assert summary["ok_items_per_s"] <= summary["items_per_s"]


def test_a_run_whose_every_request_fails_reports_no_ok_items(tmp_path):
    # The negative control a dying fixture produces: every request fails.
    manifest = _corpus(tmp_path / "c", 4)
    out = tmp_path / "load.jsonl"
    with _Server([(500, "detail")]) as server:
        rc = _run(server.base, out,
                  f"id=g/m,items=2,requests=3,mode=text,corpus={manifest}")
    assert rc == 0
    summary = _rows(out)[-1]["models"]["g/m"]
    assert (summary["failed"], summary["ok_items"], summary["failed_items"],
            summary["ok_items_per_s"]) == (3, 0, 6, 0.0)


def test_a_2xx_without_outputs_is_not_counted_as_ok_items():
    record = {"ok": True, "items": 3, "outputs": None, "error": None}
    assert loadgen.ok_items(record) == 0
    assert loadgen.ok_items({**record, "binary": True}) == 3
    assert loadgen.ok_items({**record, "error": "json decode: x"}) == 0
    # A short envelope: the missing slots did not come back.
    assert loadgen.ok_items({**record, "outputs": 2, "output_errors": 1}) == 1


def test_remaining_items_counts_down_the_declared_job(tmp_path):
    manifest = _corpus(tmp_path / "c", 4)
    out = tmp_path / "load.jsonl"
    with _Server([(200, "json")]) as server:
        rc = _run(server.base, out,
                  f"id=g/m,items=2,requests=4,remaining=6,mode=text,"
                  f"corpus={manifest}")
        queries = server.queries
    assert rc == 0
    # Unfinished items including this request's, as extraction sends them;
    # nothing once the declared job is used up (the server takes only > 0).
    assert [q.get("remaining_items") for q in queries] == [
        ["6"], ["4"], ["2"], None]
    requests = [r for r in _rows(out) if r["kind"] == "request"]
    assert [r["remaining_items"] for r in requests] == [6, 4, 2, None]


def test_no_remaining_items_without_the_spec_key(tmp_path):
    manifest = _corpus(tmp_path / "c", 4)
    with _Server([(200, "json")]) as server:
        _run(server.base, tmp_path / "load.jsonl",
             f"id=g/m,items=2,requests=2,mode=text,corpus={manifest}")
        assert all("remaining_items" not in q for q in server.queries)
    with pytest.raises(SystemExit):
        loadgen.ModelSpec(f"id=g/m,remaining=0,corpus={manifest}",
                          loadgen.argparse.Namespace(
                              corpus=None, requests=None, prewarm_only=False))


def _random_ids(base, manifest, out, hash_seed):
    env = dict(os.environ, PYTHONHASHSEED=str(hash_seed))
    subprocess.run(
        [sys.executable, str(HERE / "loadgen.py"), "--base", base, "--out",
         str(out), "--quiet", "--seed", "5", "--model",
         f"id=g/m,items=4,requests=3,order=random,mode=text,corpus={manifest}"],
        check=True, env=env, timeout=60)
    return [r["item_ids"] for r in sorted(
        (r for r in _rows(out) if r["kind"] == "request"),
        key=lambda r: r["seq"])]


def test_random_order_repeats_across_processes(tmp_path):
    manifest = _corpus(tmp_path / "c", 64)
    with _Server([(200, "json")]) as server:
        first = _random_ids(server.base, manifest, tmp_path / "a.jsonl", 1)
        second = _random_ids(server.base, manifest, tmp_path / "b.jsonl", 2)
    assert first == second
    assert len(first) == 3 and all(len(ids) == 4 for ids in first)


def test_a_server_that_is_down_is_not_hammered(tmp_path):
    manifest = _corpus(tmp_path / "c", 2)
    out = tmp_path / "load.jsonl"
    # A port nothing listens on: every request is refused at once.
    with _Server([(200, "json")]) as server:
        dead = server.base
    rc = _run(dead, out, f"id=g/m,items=1,mode=text,corpus={manifest}",
              "--duration", "1.5")
    assert rc == 0
    summary = _rows(out)[-1]["models"]["g/m"]
    assert 1 <= summary["requests"] <= 3
    assert summary["statuses"] == {"None": summary["requests"]}
