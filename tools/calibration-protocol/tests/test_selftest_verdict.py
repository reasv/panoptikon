"""`selftest.py`'s verdict on a run that measured nothing, a CPU-priced host,
and the unified ladder's RAM floor.

A failed batch must not read as a clean platform, a CPU-priced host has no
device allocator to miss, and the unified ladder stops on the RAM this
process could get (cgroup and commit limit included), not on the host's.
"""

from __future__ import annotations

import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from calibration_test_support import load_script

HERE = Path(__file__).resolve().parents[1]
REPO = HERE.parents[1]
selftest = load_script("_calib_selftest_verdict", HERE / "selftest.py")

FAILED_BATCH = {"items": 8, "ok": False, "exception_type": "OutOfMemoryError",
                "message_head": "CUDA out of memory", "peak_allocated_mb": 0}
GPU_DOC = {"platform": {"backend": "cuda", "ram_currency": False},
           "free": {"free_source": "nvml", "tiers": []},
           "base": {"base_method": "nvml", "tiers": []},
           "release": {"empty_cache": True}, "oom": {"requested": False}}


def test_a_failed_batch_is_a_failed_verdict():
    line, degraded = selftest.verdict_line({**GPU_DOC, "batch": FAILED_BATCH})
    assert line.startswith("VERDICT: failed - batch of 8 raised "
                           "OutOfMemoryError: CUDA out of memory")
    assert degraded == []
    assert selftest.failures({**GPU_DOC, "batch": FAILED_BATCH})
    ok = {**FAILED_BATCH, "ok": True, "peak_allocated_mb": 900}
    assert selftest.verdict_line({**GPU_DOC, "batch": ok})[0] == (
        "VERDICT: no degraded tiers")
    assert selftest.failures({**GPU_DOC, "batch": ok}) == []


def test_a_failed_batch_keeps_the_degraded_tiers_on_the_line():
    document = {**GPU_DOC, "batch": FAILED_BATCH,
                "free": {"free_source": "torch", "tiers": []}}
    line, degraded = selftest.verdict_line(document)
    assert line.startswith("VERDICT: failed - batch")
    assert "; degraded - free:torch" in line
    assert degraded[0].startswith("free:torch")


def test_the_allocator_row_is_for_a_device_allocator_only():
    batch = {"items": 8, "ok": True, "peak_allocated_mb": 0}
    cpu = {**GPU_DOC, "batch": batch,
           "platform": {"backend": "cpu", "ram_currency": True},
           "free": {"free_source": "ram", "tiers": []},
           "base": {"base_method": "rss", "tiers": []}}
    assert selftest.verdict_line(cpu) == ("VERDICT: no degraded tiers", [])
    gpu = {**GPU_DOC, "batch": batch}
    assert [d.split(" ")[0] for d in selftest.verdict_line(gpu)[1]] == [
        "allocator:torch"]


class _Torch(types.SimpleNamespace):
    """Enough of torch for the filler ladder: allocations always succeed."""

    def __init__(self):
        super().__init__(uint8="uint8")
        self.cuda = types.SimpleNamespace(is_available=lambda: True,
                                          synchronize=lambda: None)
        self.backends = types.SimpleNamespace(
            mps=types.SimpleNamespace(is_available=lambda: False))
        self.chunks = 0

    def empty(self, *args, **kwargs):
        self.chunks += 1
        return types.SimpleNamespace(fill_=lambda value: None)


def _memory(unified):
    return types.SimpleNamespace(_ram_currency=lambda: False,
                                 unified_gpu=lambda: unified,
                                 empty_cache=lambda: True)


def _packing():
    return types.SimpleNamespace(COLLAPSE_RATIO=0.4,
                                 classify_oom=lambda exc, absorbed: None)


def test_the_unified_ladder_stops_on_this_process_s_ram(monkeypatch):
    torch = _Torch()
    monkeypatch.setitem(sys.modules, "torch", torch)
    monkeypatch.setattr(selftest.sys, "platform", "linux")
    # The host has plenty; the cgroup this process runs in does not.
    room = selftest.UNIFIED_RAM_FLOOR_MB + selftest.FILLER_CHUNK_MB // 2
    monkeypatch.setattr(selftest.rocm_sysfs, "ram_available_mb",
                        lambda roots: room)
    batches = []
    result = selftest.induce_oom(
        _memory(unified=True), _packing(), batches.append, 8, 100.0,
        total_mb=64 * 1024, quiet=True)
    assert (result["kind"], result["chunks"], result["ram_available_mb"]) == (
        "ram_floor", 0, room)
    assert torch.chunks == 0 and batches == []


def test_the_ram_floor_falls_back_to_psutil(monkeypatch):
    monkeypatch.setattr(selftest.sys, "platform", "linux")
    monkeypatch.setattr(selftest.rocm_sysfs, "ram_available_mb",
                        lambda roots: None)
    psutil = types.SimpleNamespace(virtual_memory=lambda: types.SimpleNamespace(
        available=3000 * selftest.MIB))
    monkeypatch.setitem(sys.modules, "psutil", psutil)
    assert selftest._ram_available_mb() == 3000
    monkeypatch.setattr(selftest.sys, "platform", "darwin")
    monkeypatch.setattr(selftest.rocm_sysfs, "ram_available_mb",
                        lambda roots: pytest.fail("Linux-only reading"))
    assert selftest._ram_available_mb() == 3000


def test_a_stressed_batch_that_raised_is_not_judged_by_its_rate(monkeypatch):
    monkeypatch.setitem(sys.modules, "torch", _Torch())
    stressed = {"ok": False, "exception_type": "RuntimeError",
                "message_head": "HIP error: out of resources",
                "oom_class": None, "units_per_s": None}
    result = selftest.induce_oom(
        _memory(unified=False), _packing(), lambda count: stressed, 8, 100.0,
        total_mb=1024, quiet=True)
    assert (result["kind"], result["exception_type"]) == (
        "exception", "RuntimeError")
    line, degraded = selftest.verdict_line(
        {**GPU_DOC, "batch": {"ok": True, "peak_allocated_mb": 1},
         "oom": result})
    assert [d.split(" ")[0] for d in degraded] == ["oom:the"]
    assert "did not recognise" in degraded[0]
    # The expected negative control still reads the same: a recognised OOM.
    classified = {**stressed, "oom_class": {"source": "message_pattern"}}
    result = selftest.induce_oom(
        _memory(unified=False), _packing(), lambda count: classified, 8,
        100.0, total_mb=1024, quiet=True)
    assert result["kind"] == "exception" and result["oom_class"]
    assert selftest.verdict_line(
        {**GPU_DOC, "batch": {"ok": True, "peak_allocated_mb": 1},
         "oom": {**result, "requested": True}})[1] == []


def _selftest(tmp_path, batch):
    """The real tool on the torch-free merged-batch fixture, CPU-priced."""
    env = dict(os.environ, CUDA_VISIBLE_DEVICES="", INFERIO_DEVICE="cpu")
    env.pop("HIP_VISIBLE_DEVICES", None)
    return subprocess.run(
        [sys.executable, str(HERE / "selftest.py"),
         "--model", "calibfixture/failbatch_cpu",
         "--registry", str(HERE / "fixtures/registry/calibration-fixtures.toml"),
         "--impl-dir", str(REPO / "python/tests/inferio_worker/fixture_impls"),
         "--batch", str(batch), "--image-px", "16", "--device", "99",
         "--scratch", str(tmp_path / "img"), "--quiet"],
        capture_output=True, text=True, env=env, timeout=240)


def test_the_tool_exits_1_on_a_batch_that_raised(tmp_path):
    pytest.importorskip("torch")
    failed = _selftest(tmp_path, 2)
    assert failed.returncode == 1, failed.stderr[-2000:]
    assert ("VERDICT: failed - batch of 2 raised ValueError: refusing merged "
            "batch of 2") in failed.stdout
    single = _selftest(tmp_path, 1)
    assert single.returncode == 0, single.stderr[-2000:]
    verdict = next(line for line in single.stdout.splitlines()
                   if line.startswith("VERDICT:"))
    assert "failed" not in verdict and "allocator:" not in verdict
