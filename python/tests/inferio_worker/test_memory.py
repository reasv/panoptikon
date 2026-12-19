"""Unit tests for the worker's memory sensing (`inferio_worker.memory`).

These run everywhere: the module only ever uses torch if it is *already* in
`sys.modules`, so a fake torch injected there drives every code path
(including the tiers that cannot be reached on this machine's real
hardware). NVML stays unavailable throughout unless a test injects it, which
is the tier-2/3 world.
"""

from __future__ import annotations

import inspect
import logging
import os
import platform
import re
import struct
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

# psutil picks its platform module at import, so it must be imported before
# any test fakes `sys.platform`.
import psutil
import pytest

from inferio_worker import memory, packing, sdpa

MIB = 1024 * 1024


class FakeDtype:
    """Stand-in for the `torch.dtype` type object and its instances."""

    def __init__(self, name: str) -> None:
        self.name = name

    def __str__(self) -> str:
        return self.name


class FakeModule:
    """Stand-in for a `torch.nn.Module` holding weights of a given dtype.

    Only what the parameter walk touches: `parameters()` and `buffers()`
    yielding objects with a `.dtype`. Real modules recurse into their
    children through `parameters()`, which is exactly why the walk does not
    have to.
    """

    def __init__(self, params: tuple = (), buffers: tuple = ()) -> None:
        self._params = [SimpleNamespace(dtype=FakeDtype(n)) for n in params]
        self._buffers = [SimpleNamespace(dtype=FakeDtype(n)) for n in buffers]

    def parameters(self):
        return iter(self._params)

    def buffers(self):
        return iter(self._buffers)


def with_fake_nn() -> None:
    """Give the injected fake torch an `nn.Module` type to match against."""
    sys.modules["torch"].nn = SimpleNamespace(Module=FakeModule)


class FakeCuda:
    """Just enough of `torch.cuda` for the memory helpers."""

    def __init__(self, free_mb=8000, total_mb=8192, initialized=True, device_count=1):
        # `device_count=0` is the shape a pin naming a GPU ROCm does not
        # enumerate produces — the silent CPU fallback the tripwire catches.
        self.devices = device_count
        self.free = free_mb * MIB
        self.total = total_mb * MIB
        self.reserved = 0
        self.allocated = 0
        self.peak_reserved = 0
        self.peak_allocated = 0
        self.reset_calls = 0
        self.empty_cache_calls = 0
        # Free pool bytes sitting inside a segment a live block split: counted
        # by `reserved - allocated`, never returned by `empty_cache()`.
        self.inactive_split = 0
        # `num_alloc_retries`, or None for a build whose stats map has no such
        # key — which is how every non-CUDA arm looks from here.
        self.alloc_retries = None
        self.initialized = initialized
        self.uuid = "1a2b3c4d-0000-0000-0000-000000000000"
        self.name = "Fake GPU 5090"
        # torch exposes the PCI fields from 2.8; `None` stands for the older
        # builds that do not, which includes the 2.7.1 the CUDA extras pin.
        self.pci = (0, 0x03, 0x00)
        # The architecture halves: compute capability on CUDA, the gfx target
        # (feature suffixes and all, as amdgpu renders it) on ROCm.
        self.capability = (12, 0)
        self.gcn_arch = "gfx1100:sramecc+:xnack-"
        self.integrated = 0

    def is_available(self):
        return True

    def device_count(self):
        return self.devices

    def is_initialized(self):
        return self.initialized

    def mem_get_info(self):
        return (self.free, self.total)

    def memory_reserved(self):
        return self.reserved

    def memory_allocated(self):
        return self.allocated

    def max_memory_reserved(self):
        return self.peak_reserved

    def max_memory_allocated(self):
        return self.peak_allocated

    def get_device_properties(self, index):
        assert index == 0, "a pinned worker only ever has device 0"
        props = SimpleNamespace(
            uuid=self.uuid, name=self.name, total_memory=self.total,
            is_integrated=self.integrated,
        )
        if self.pci is not None:
            keys = ("pci_domain_id", "pci_bus_id", "pci_device_id")
            props.__dict__.update(dict(zip(keys, self.pci)))
        if self.gcn_arch is not None:
            props.gcnArchName = self.gcn_arch
        return props

    def get_device_capability(self, index=0):
        if self.capability is None:
            raise RuntimeError("this build reports no compute capability")
        return self.capability

    def reset_peak_memory_stats(self):
        self.reset_calls += 1
        self.peak_reserved = self.reserved
        self.peak_allocated = self.allocated

    def memory_stats(self):
        stats = {"inactive_split_bytes.all.current": self.inactive_split}
        if self.alloc_retries is not None:
            stats["num_alloc_retries"] = self.alloc_retries
        return stats

    def empty_cache(self):
        """Return the pool blocks no live tensor is using and no live block
        splits, as torch does: a split segment is never handed back whole."""
        self.empty_cache_calls += 1
        returned = self.reserved - self.allocated - self.inactive_split
        self.free += returned
        self.reserved -= returned
        self.peak_reserved = max(self.peak_reserved, self.reserved)

    # Test helper: pretend a load or a batch allocated `mb`.
    def allocate(self, mb, reserved_mb=None):
        self.allocated += mb * MIB
        self.reserved += (reserved_mb if reserved_mb is not None else mb) * MIB
        self.free -= (reserved_mb if reserved_mb is not None else mb) * MIB
        self.peak_allocated = max(self.peak_allocated, self.allocated)
        self.peak_reserved = max(self.peak_reserved, self.reserved)


def _gpu_load_report(
    cuda: FakeCuda, allocated_mb: int, *, reserved_mb: int | None = None
) -> dict:
    before = memory.begin_load()
    cuda.allocate(allocated_mb, reserved_mb=reserved_mb)
    return memory.finish_load(before, object())


def fake_torch_module(cuda: object, hip: str | None = None) -> SimpleNamespace:
    """A torch stand-in carrying the attributes the module reads.

    `hip` makes it a ROCm build: `torch.version.hip` is the one positive
    signal for that, and the hipified `torch.cuda.*` namespace is otherwise
    indistinguishable from the real thing (which is the point of hipifying).
    """
    version = SimpleNamespace(hip=hip, cuda=None if hip else "12.8")
    return SimpleNamespace(
        cuda=cuda,
        dtype=FakeDtype,
        version=version,
        __version__="2.11.0+rocm7.2" if hip else "2.7.1+cu128",
    )


@contextmanager
def isolated(torch_module=None):
    """Control every input the module reads from the process: `sys.modules`,
    the NVML state, the memoized GPU address, the measured context, the
    one-shot log flags and the two environment variables that would otherwise
    switch a tier off or re-denominate every reading. Each is resolved once per
    *process*, so leaving one would leak between cases."""
    with (
        mock.patch.dict(sys.modules, {}, clear=False),
        mock.patch.dict(os.environ, {}, clear=False),
    ):
        sys.modules.pop("inferio.impl.utils", None)
        os.environ.pop("HIP_VISIBLE_DEVICES", None)
        os.environ.pop("INFERIO_DEVICE", None)
        os.environ.pop(memory.MPS_WATERMARK_ENV_VAR, None)
        if torch_module is None:
            sys.modules.pop("torch", None)
        else:
            sys.modules["torch"] = torch_module
        with (
            mock.patch.dict(
                memory._nvml_state,
                {"module_tried": True, "module": None, "handle": None},
                clear=False,
            ),
            mock.patch.dict(memory._bdf_state, {"bdf": None}, clear=False),
            mock.patch.dict(
                memory._context_state,
                {
                    "measured_mb": None,
                    "logged": False,
                    "probe": None,
                    "unmeasured": None,
                },
                clear=False,
            ),
            mock.patch.dict(memory._logged, {}, clear=False),
            mock.patch.dict(memory._heap_state, {"first_batch": False, "trimmed_mb": 0}),
            mock.patch.object(memory, "_allocated_at_load_mb", None),
            mock.patch.object(memory, "_external_device_kind", None),
        ):
            for key in memory._logged:
                memory._logged[key] = False
            yield


@pytest.fixture()
def fake_torch():
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda)):
        yield cuda


@pytest.fixture()
def no_torch():
    with isolated():
        yield


def fake_pynvml_for(fake_torch, procs) -> SimpleNamespace:
    """NVML stand-in whose memory info tracks the fake torch device."""
    return SimpleNamespace(
        nvmlDeviceGetComputeRunningProcesses=lambda handle: list(procs),
        nvmlDeviceGetMemoryInfo=lambda handle: SimpleNamespace(
            free=fake_torch.free, total=fake_torch.total
        ),
    )


@contextmanager
def with_nvml(fake_pynvml, handle: object = None):
    """Present NVML as importable, initialized and already resolved."""
    with mock.patch.dict(
        memory._nvml_state,
        {"module_tried": True, "module": fake_pynvml, "handle": handle or object()},
        clear=False,
    ):
        yield


def test_sample_reports_allocator_and_driver_state(fake_torch) -> None:
    fake_torch.allocate(100)
    assert memory.device_memory_sample() == {
        "free_mb": 7900,
        "total_mb": 8192,
        "free_source": "torch",
        "reserved_mb": 100,
        "allocated_mb": 100,
    }


def test_a_worker_without_torch_measures_and_reports_nothing(no_torch) -> None:
    # A CPU or remote-API worker has no measurable device footprint.
    assert memory.device_memory_sample() is None
    assert memory.finish_load(memory.begin_load(), object()) == {}


def test_sensing_never_initializes_cuda() -> None:
    # reset_peak_memory_stats, mem_get_info and get_device_properties all
    # CREATE a CUDA context when none exists.
    def boom(self, *args):
        raise AssertionError("this call would initialize CUDA")

    class Tripwire(FakeCuda):
        def __init__(self):
            super().__init__(initialized=False)

        mem_get_info = reset_peak_memory_stats = boom
        memory_reserved = memory_allocated = get_device_properties = boom

    with isolated(fake_torch_module(Tripwire())):
        assert memory.device_memory_sample() is None
        assert memory.device_identity() == (None, None)
        # The version needs no device and is still reported; nothing else is.
        report = memory.finish_load(memory.begin_load(), object())
        assert report == {"torch_version": "2.7.1+cu128"}
        batch = memory.finish_batch(memory.begin_batch(), items=2)["measurements"][0]
        assert (batch["items"], batch["peak_reserved_mb"]) == (2, None)


def test_load_that_initializes_cuda_is_still_measured() -> None:
    # The common case is that `load()` itself creates the CUDA context, so
    # before-values do not exist and a missing "before" is a baseline of 0.
    cuda = FakeCuda(initialized=False)
    with isolated(fake_torch_module(cuda)):
        before = memory.begin_load()
        assert before["free_mb"] is None, "no NVML and no context: nothing to read"
        cuda.initialized = True
        cuda.allocate(1024, reserved_mb=1200)
        report = memory.finish_load(before, object())
        # What a batch leaves allocated is held over that level, which a
        # second load report does not move.
        assert memory.held_since_load_mb() == 0
        cuda.allocate(32)
        assert memory.held_since_load_mb() == 32
        memory.finish_load(memory.begin_load(), object())
        assert memory.held_since_load_mb() == 32
    assert report["base_mb"] == 1024 + memory.CONTEXT_ESTIMATE_MB
    assert report["base_method"] == "alloc_delta"
    assert report["reserved_at_load_mb"] == 1200
    assert report["allocated_at_load_mb"] == 1024, "the basis the host's fit prices over"
    assert report["gpu_uuid"] == f"GPU-{cuda.uuid}"


def test_no_base_when_the_process_never_allocated(fake_torch) -> None:
    # Torch present and CUDA live, but this load put nothing in the allocator
    # (a CPU-fallback impl or a remote API).
    before = memory.begin_load()
    fake_torch.free -= 2048 * MIB  # another process, not us
    report = memory.finish_load(before, object())
    assert "base_mb" not in report and "base_method" not in report, report
    assert report["reserved_at_load_mb"] == 0
    assert report["torch_version"] == "2.7.1+cu128"


def test_an_external_cuda_allocator_needs_an_own_process_measurement(fake_torch) -> None:
    engine = SimpleNamespace(_inferio_external_device_kind="cuda")
    remote = SimpleNamespace()
    unknown = SimpleNamespace(_inferio_external_device_kind=None)
    for instance, pid, measured, expected in (
        (engine, os.getpid(), 3072, 3072),
        (engine, os.getpid() + 1, 3072, None),
        (engine, os.getpid(), 0, None),
        (unknown, os.getpid(), 3072, None),
        (remote, os.getpid(), 3072, None),
    ):
        procs = [SimpleNamespace(pid=pid, usedGpuMemory=measured * MIB)]
        with with_nvml(fake_pynvml_for(fake_torch, procs)):
            before = memory.begin_load()
            fake_torch.free -= 100 * MIB  # unrelated change in free memory
            report = memory.finish_load(before, instance)
        assert report.get("base_mb") == expected
        assert report.get("base_method") == ("nvml_process" if expected else None)
        assert report["reserved_at_load_mb"] == 0
    before = memory.begin_load()
    fake_torch.free -= 2048 * MIB
    assert "base_mb" not in memory.finish_load(before, engine)


def test_an_external_cuda_engine_can_leave_torch_uninitialized() -> None:
    cuda = FakeCuda(initialized=False)
    engine = SimpleNamespace(_inferio_external_device_kind="cuda")
    procs = [SimpleNamespace(pid=os.getpid(), usedGpuMemory=2048 * MIB)]
    nvml = fake_pynvml_for(cuda, procs)
    nvml.nvmlDeviceGetUUID = lambda _: b"GPU-engine"
    with isolated(fake_torch_module(cuda)), with_nvml(nvml):
        report = memory.finish_load(memory.begin_load(), engine)
        assert report["gpu_uuid"] == "GPU-engine"
        assert report["device_kind"] == "cuda"
        assert report["base_mb"] == 2048
        assert not cuda.initialized
        assert "rss_at_load_mb" in report


@pytest.mark.parametrize("with_torch", [False, True])
def test_external_cuda_tracks_host_ram_without_torch_or_nvml(with_torch: bool) -> None:
    """No known VRAM pool is needed to measure the engine's live host RAM."""
    engine = SimpleNamespace(_inferio_external_device_kind="cuda")
    torch = fake_torch_module(FakeCuda(initialized=False)) if with_torch else None
    with cpu_host(torch_module=torch, pinned=False) as ram:
        before = memory.begin_load()
        ram.grow(700)
        report = memory.finish_load(before, engine)
        assert report["device_kind"] == "cuda"
        assert "base_mb" not in report and "base_method" not in report
        assert report["rss_at_load_mb"] == 900
        state = memory.begin_batch()
        ram.grow(400)
        state["rss_sampler"].observe()
        ram.release(200)
        measurement = memory.measure_batch(state, items=1)
        assert measurement["rss_before_mb"] == 900
        assert measurement["peak_rss_mb"] == 1_300
        assert measurement["rss_after_mb"] == 1_100
        assert measurement["peak_allocated_mb"] is None


def test_external_cpu_fallback_uses_rss_despite_a_live_hip_device() -> None:
    """The actual engine is on the CPU. The preceding GPU allocation and
    cached PCI address must stay out of its load and batch measurements."""
    cuda = FakeCuda()
    cuda.allocate(40)
    engine = SimpleNamespace(_inferio_external_device_kind="cpu")
    with cpu_host(torch_module=fake_torch_module(cuda, hip="7.2.0"), pinned=False) as ram:
        assert memory.device_kind() == "rocm"
        assert memory._identity_bdf() is not None
        before = memory.begin_load()
        ram.grow(500)
        report = memory.finish_load(before, engine)
        assert report["device_kind"] == "cpu"
        assert report["base_method"] == "rss" and report["base_mb"] == 500
        assert report["gpu_arch"] == "cpu" and "gpu_bdf" not in report
        assert "gpu_uuid" not in report and "rss_at_load_mb" not in report
        assert report["memory"]["free_source"] == "ram"
        state = memory.begin_batch()
        ram.grow(30)
        measurement = memory.measure_batch(state, items=1)
        assert measurement["allocated_before_mb"] == 700
        assert measurement["peak_allocated_mb"] == 730
        assert measurement["rss_after_mb"] == 730
        assert "peak_rss_mb" not in measurement


def test_the_base_tier_and_the_provenance_it_reports() -> None:
    # One decision, not a ladder.
    cases = (
        ("the driver's own delta", 1024, 1536, 0, "free_delta", 1536),
        ("a pool overshoot is not implausible", 1024, 4096, 0, "free_delta", 4096),
        ("implausible: a neighbour took 6 GB", 1024, 1024, -6144, "alloc_delta", None),
        ("unusable: a neighbour released 1 GB", 800, 800, +1024, "alloc_delta", None),
        ("below the allocator floor", 2048, 2048, +1024, "alloc_delta", None),
    )
    for label, allocated, reserved, adjust, method, base in cases:
        cuda = FakeCuda()
        with isolated(fake_torch_module(cuda)):
            before = memory.begin_load()
            cuda.allocate(allocated, reserved_mb=reserved)
            cuda.free += adjust * MIB
            report = memory.finish_load(before, object())
        expected = base if base is not None else allocated + memory.CONTEXT_ESTIMATE_MB
        assert (report["base_method"], report["base_mb"]) == (method, expected), label
        assert report["reserved_at_load_mb"] == reserved, label
        assert report["memory"]["reserved_mb"] == reserved, label


# --- Measured accelerator context ---


class ProbeWorld:
    """A torch whose CUDA comes up when the test says so, over a driver free
    reading the test controls."""

    def __init__(self, free_at_init=8000, reserved_at_init=0):
        self.initialized = False
        self.free_at_init = free_at_init
        self.reserved_at_init = reserved_at_init
        self.free_reads = 0
        self.torch = SimpleNamespace(
            cuda=SimpleNamespace(is_initialized=lambda: self.initialized)
        )

    def probe(self, free_before=8700):
        return memory._ContextProbe(
            free_before,
            "nvml",
            torch_reader=lambda: self.torch,
            free_reader=self._read_free,
            reserved_reader=lambda: self.reserved_at_init,
        )

    def _read_free(self):
        self.free_reads += 1
        return self.free_at_init


def test_the_context_probe_measures_across_the_first_cuda_init() -> None:
    # The probe watches for the moment CUDA becomes live and differences the
    # driver's free memory across it.
    for free_at_init, reserved, expected in ((8000, 0, 700), (7800, 100, 800)):
        world = ProbeWorld(free_at_init=free_at_init, reserved_at_init=reserved)
        probe = world.probe(free_before=8700)
        assert probe.poll() is False, "CUDA is not up yet, nothing to read"
        assert world.free_reads == 0, "and nothing is read"
        world.initialized = True
        assert probe.poll() is True
        assert probe.poll() is True, "idempotent once it has its answer"
        assert world.free_reads == 1, "exactly one reading, ever"
        assert probe.result() == expected, (free_at_init, reserved)


def _waiting_probe(free_before, readings, live):
    """A probe over a clock-free world: `readings` are handed out in order and
    `live` says whether CUDA has come up."""
    return memory._ContextProbe(
        free_before,
        "nvml",
        torch_reader=lambda: SimpleNamespace(
            cuda=SimpleNamespace(is_initialized=lambda: live["on"])
        ),
        free_reader=lambda: readings.pop(0),
        reserved_reader=lambda: 0,
    )


def test_the_flip_reads_the_pool_before_the_free_memory() -> None:
    # Order, not just subtraction: an allocation that lands *between* the two
    # reads is missing from the pool figure, which over-states the context.
    order: list[str] = []
    probe = _waiting_probe(8700, [], {"on": True})
    probe._read_free = lambda: (order.append("free"), 8000)[1]
    probe._read_reserved = lambda: (order.append("reserved"), 0)[1]
    probe.poll()
    assert order == ["reserved", "free"]
    assert probe.result() == 700


def test_the_baseline_is_refreshed_while_the_probe_waits() -> None:
    # `begin_load`'s reading can be minutes old by the time an impl initialises
    # CUDA, and a neighbour releasing memory there would under-state the base.
    live = {"on": False}
    probe = _waiting_probe(9500, [9000, 8700, 8000], live)
    for _ in range(20):
        assert probe.poll() is False
    assert probe._free_before == 9500, "no refresh inside one interval"
    for expected in (9000, 8700):
        probe._baseline_at -= memory._CONTEXT_BASELINE_SECONDS
        assert probe.poll() is False
        assert probe._free_before == expected
    live["on"] = True
    assert probe.poll() is True
    assert probe.result() == 700, "measured against the freshest baseline, not 9500"


def test_a_baseline_read_that_races_the_initialisation_is_discarded() -> None:
    # A reading taken while CUDA was coming up already contains the context:
    # using it as the baseline would measure a context of nothing.
    live = {"on": False}
    readings = [8000, 8000]
    probe = _waiting_probe(8700, readings, live)

    def racing_read():
        live["on"] = True
        return readings.pop(0)

    probe._read_free = racing_read
    probe._baseline_at -= memory._CONTEXT_BASELINE_SECONDS
    assert probe.poll() is False
    assert probe._free_before == 8700, "the racing reading is not a baseline"
    assert probe.poll() is True
    assert probe.result() == 700


def test_an_implausible_context_measurement_is_discarded() -> None:
    # A window a few milliseconds wide can still catch another process starting
    # or stopping; outside the band it is not a context.
    for free_before, expected in (
        (8000 + memory.CONTEXT_MIN_MB - 1, None),
        (8000 + memory.CONTEXT_MAX_MB + 1, None),
        (8000 + memory.CONTEXT_MAX_MB, memory.CONTEXT_MAX_MB),
        (7000, None),  # the driver reported *more* free memory afterwards
    ):
        world = ProbeWorld(free_at_init=8000)
        probe = world.probe(free_before=free_before)
        world.initialized = True
        probe.poll()
        assert probe.result() == expected, free_before


def test_a_process_that_never_initialises_cuda_measures_nothing() -> None:
    # The CPU-fallback impl, the remote API, the CTranslate2 engine.
    world = ProbeWorld()
    probe = world.probe()
    probe.start()
    assert probe.result() is None
    assert world.free_reads == 0


def test_the_probe_is_only_started_when_a_measurement_is_possible(
    fake_torch, monkeypatch
) -> None:
    # Each gate states an impossibility, not a preference.
    with isolated():
        assert memory._start_context_probe(None, "nvml") is None, "no baseline"
        assert memory._start_context_probe(8000, "torch") is None, "not a driver"
        monkeypatch.setenv("INFERIO_DEVICE", "cpu")
        assert memory._start_context_probe(8000, "nvml") is None, "RAM-priced"
        monkeypatch.delenv("INFERIO_DEVICE")
        memory._context_state["measured_mb"] = 700
        assert memory._start_context_probe(8000, "nvml") is None, "already measured"
        memory._context_state["measured_mb"] = None
        # A probe left over from an earlier load is collected first, so two
        # loads in one process cannot leave two watchers polling.
        stale = ProbeWorld().probe()
        stale.start()
        memory._context_state["probe"] = stale
        started = memory._start_context_probe(8000, "nvml")
        assert stale._stop.is_set(), "the previous watcher was stopped"
        assert started is not None and started is not stale
        assert memory._context_state["probe"] is started

    with isolated(fake_torch_module(FakeCuda(initialized=True))):
        assert memory._start_context_probe(8000, "nvml") is None, (
            "a context that predates this window cannot be measured"
        )


def test_a_failed_load_collects_its_probe_and_keeps_what_it_measured() -> None:
    # `finish_load` is never reached when `instance.load()` raises, so a
    # retried load would otherwise accumulate one watcher per attempt.
    with isolated():
        probe = ProbeWorld().probe()
        probe.start()
        memory._context_state["probe"] = probe
        memory.abort_load({"context_probe": probe})
        assert probe._stop.is_set(), "the watcher was told to stop"
        assert memory._context_state["probe"] is None
        assert memory._context_state["logged"] is False, (
            "a failed load must not burn the one-shot line: the next load in "
            "this process may still measure a context"
        )
        # `begin_load` returns {} when it could measure nothing at all, and the
        # cleanup path must report the load's own error, never one of its own.
        memory.abort_load({})
        memory.abort_load(None)  # type: ignore[arg-type]
    with isolated():
        world = ProbeWorld(free_at_init=8000)
        measured = world.probe(free_before=8700)
        world.initialized = True
        measured.poll()
        memory.abort_load({"context_probe": measured})
        assert memory.context_allowance_mb() == (700, "measured")


def test_the_measured_context_replaces_the_estimate_in_the_base() -> None:
    # End to end: a degraded load whose free delta is unusable falls to the
    # allocator tier, which charges the measured context and says so.
    cuda = FakeCuda(initialized=False)
    with isolated(fake_torch_module(cuda)):
        with mock.patch.object(memory, "_nvml_memory", return_value=(8700, 24_576)):
            before = memory.begin_load()
            assert before["free_source"] == "nvml"
            world = ProbeWorld(free_at_init=8000)
            world.initialized = True
            before["context_probe"] = world.probe(free_before=8700)
            before["context_probe"].poll()
            cuda.initialized = True
            cuda.allocate(1024, reserved_mb=1024)
            report = memory.finish_load(before, object())
            assert memory.context_allowance_mb() == (700, "measured")
    assert report["base_method"] == "alloc_delta_measured"
    assert report["base_mb"] == 1024 + 700


def test_the_fixed_estimate_is_the_last_resort_and_names_itself(fake_torch) -> None:
    # No driver reading to measure against: the constant stands, and
    # `base_method` keeps its own spelling.
    assert memory.context_allowance_mb() == (memory.CONTEXT_ESTIMATE_MB, "estimate")
    before = memory.begin_load()
    assert before["context_probe"] is None
    fake_torch.allocate(800, reserved_mb=800)
    fake_torch.free += 512 * MIB
    report = memory.finish_load(before, object())
    assert report["base_method"] == "alloc_delta"
    assert report["base_mb"] == 800 + memory.CONTEXT_ESTIMATE_MB


def test_an_unmeasured_context_costs_the_same_on_every_backend(fake_torch) -> None:
    # A ROCm first load has no pre-load driver reading (the address comes
    # from HIP itself), so its context is never measured and the estimate
    # prices it whenever neither KFD nor fdinfo answers. It must cover the
    # largest context measured or extrapolated anywhere: CUDA 668 MiB, about
    # 690 MiB on a 304-CU MI300X. HIP used to get 300.
    largest_known_context_mb = 690
    for torch_module in (
        fake_torch_module(FakeCuda()),
        fake_torch_module(FakeCuda(), hip="7.2.0"),
    ):
        with isolated(torch_module):
            mb, source = memory.context_allowance_mb()
            assert source == "estimate"
            assert mb == memory.CONTEXT_ESTIMATE_MB >= largest_known_context_mb


def test_an_unmeasured_context_is_logged_once_with_its_reason(
    tmp_path, monkeypatch, caplog
) -> None:
    # A base priced with the context estimate logs one INFO line per worker
    # naming the estimate and why the context went unmeasured. A base from a
    # per-process figure or a plausible free delta logs none.
    band = "outside the band"
    fixed = (
        memory.CONTEXT_NO_DRIVER_READING,
        memory.CONTEXT_INITIALISED_BEFORE,
        memory.CONTEXT_INIT_UNSEEN,
    )
    cuda_estimate = hip_estimate = memory.CONTEXT_ESTIMATE_MB
    ours = [fdinfo("0000:03:00.0", 1, "1536 MiB")]
    # The probe polls only when the test says, so whether it saw the GPU come
    # up is not a race.
    monkeypatch.setattr(memory._ContextProbe, "start", lambda self: None)
    # `returned` is the MiB the allocation gives back to the free reading.
    for (
        hip, fdinfo_texts, initialized, polled, nvml, returned, method, expected
    ) in (
        (False, None, True, True, (8700, 24_576), 600, "alloc_delta",
         (memory.CONTEXT_INITIALISED_BEFORE, cuda_estimate)),
        (False, None, True, True, (None, None), 600, "alloc_delta",
         (memory.CONTEXT_NO_DRIVER_READING, cuda_estimate)),
        (False, None, False, False, (8700, 24_576), 600, "alloc_delta",
         (memory.CONTEXT_INIT_UNSEEN, cuda_estimate)),
        (False, None, False, True, (8700, 24_576), 600, "alloc_delta",
         (band, cuda_estimate)),
        (True, None, True, True, (None, None), 600, "alloc_delta",
         (memory.CONTEXT_NO_DRIVER_READING, hip_estimate)),
        (True, ours, True, True, (None, None), 600, "fdinfo", None),
        (False, None, True, True, (None, None), 0, "free_delta", None),
    ):
        cuda = FakeCuda(initialized=initialized)
        host = (
            rocm_host(
                tmp_path, monkeypatch, fdinfo_texts=fdinfo_texts, cuda=cuda
            )
            if hip
            else isolated(fake_torch_module(cuda))
        )
        with (
            host,
            mock.patch.object(memory, "_nvml_memory", return_value=nvml),
            caplog.at_level(logging.INFO, logger="inferio_worker.memory"),
        ):
            caplog.clear()
            for _ in range(2):
                before = memory.begin_load()
                cuda.initialized = True
                if polled and before["context_probe"] is not None:
                    before["context_probe"].poll()
                cuda.allocate(512, reserved_mb=600)
                cuda.free += returned * MIB
                report = memory.finish_load(before, object())
                assert report["base_method"] == method
        records = [(r.levelno, r.args) for r in caplog.records]
        if expected is None:
            assert records == [], method
        elif expected[0] == band:
            [(level, (reason, estimate))] = records
            assert (level, estimate) == (logging.INFO, expected[1])
            assert reason not in fixed, "the reading's own figure"
        else:
            assert records == [(logging.INFO, expected)], expected


def test_a_measured_context_sharpens_the_plausibility_ceiling() -> None:
    # The ceiling is `reserved_delta + context + slack`, and it is not
    # circular. The free delta is 100 MiB over the estimate's ceiling.
    estimate = memory.CONTEXT_ESTIMATE_MB
    after = 8700 - (100 + estimate + memory.IMPLAUSIBLE_SLACK_MB + 100)
    for measured, method in (
        (estimate + 200, "free_delta"),
        (None, "alloc_delta"),
    ):
        cuda = FakeCuda(initialized=True)
        with isolated(fake_torch_module(cuda)):
            memory._context_state["measured_mb"] = measured
            answers = [(8700, 24_576), (after, 24_576)]
            with mock.patch.object(
                memory,
                "_nvml_memory",
                side_effect=lambda: (
                    answers.pop(0) if answers else (after, 24_576)
                ),
            ):
                report = _gpu_load_report(cuda, 100, reserved_mb=100)
        assert report["base_method"] == method, measured


def test_the_load_window_pins_its_free_source(
    fake_torch, tmp_path, monkeypatch
) -> None:
    # NVML free and torch's `mem_get_info` disagree by GBs on the same GPU (3.4
    # GB apart on the dev box).
    monkeypatch.setattr(memory, "PCI_DEVICES_ROOT", empty_dir(tmp_path, "no-pci"))
    for nvml_free, pool, after_mb in ((20000, 1024, None), (9000, 100, 6976)):
        cuda = FakeCuda()
        with isolated(fake_torch_module(cuda)):
            answers = [(nvml_free, 24_576), (None, None)]
            with mock.patch.object(
                memory,
                "_nvml_memory",
                side_effect=lambda: answers.pop(0) if answers else (None, None),
            ):
                before = memory.begin_load()
                assert before["free_source"] == "nvml", "NVML is preferred"
                cuda.allocate(pool, reserved_mb=pool)
                if after_mb is not None:
                    # An unpinned re-read would have found a live, readable
                    # reading 2024 MiB from the "before" one — below the
                    # ceiling, and entirely the two sources' disagreement.
                    cuda.free = after_mb * MIB
                report = memory.finish_load(before, object())
        assert report["base_method"] == "alloc_delta", report
        assert report["base_mb"] == pool + memory.CONTEXT_ESTIMATE_MB, report


def test_nvml_per_process_wins_and_missing_pid_is_logged(fake_torch, caplog) -> None:
    # Tier 1: NVML's own-pid figure is absolute and pollution-free.
    proc = SimpleNamespace(pid=os.getpid(), usedGpuMemory=3000 * MIB)
    with with_nvml(fake_pynvml_for(fake_torch, [proc])):
        report = _gpu_load_report(fake_torch, 1024)
        assert (report["base_mb"], report["base_method"]) == (3000, "nvml")

        proc.pid = proc.pid + 1
        memory._logged["nvml_pid_missing"] = False
        with caplog.at_level("INFO", logger="inferio_worker.memory"):
            report = _gpu_load_report(fake_torch, 512)
            memory.finish_load(memory.begin_load(), object())  # no repeat line
        assert report["base_method"] != "nvml", report
        assert len(_pid_lines(caplog)) == 1, caplog.records


def _pid_lines(caplog) -> list[str]:
    return [r.message for r in caplog.records if "NVML lists no process" in r.message]


def test_the_per_process_figure_is_declined_without_the_namespace_line(
    fake_torch, caplog
) -> None:
    # Two ordinary declines that are not the container degradation, so the
    # "NVML lists no process" line must stay silent.
    for used, label in ((None, "WDDM"), (fake_torch.total, "a whole-GPU sentinel")):
        proc = SimpleNamespace(pid=os.getpid(), usedGpuMemory=used)
        cuda = FakeCuda()
        with isolated(fake_torch_module(cuda)):
            with with_nvml(fake_pynvml_for(cuda, [proc])):
                with caplog.at_level("INFO", logger="inferio_worker.memory"):
                    before = memory.begin_load()
                    assert before["free_source"] == "nvml", label
                    cuda.allocate(1024, reserved_mb=1536)
                    report = memory.finish_load(before, object())
        assert (report["base_method"], report["base_mb"]) == ("free_delta", 1536), label
        assert _pid_lines(caplog) == [], label


def test_nvml_handle_resolution_is_retried_after_cuda_comes_up(fake_torch) -> None:
    # The FIRST NVML call of a worker's life happens in `begin_load`, before
    # the impl initialized CUDA, so on a host whose pin is not a UUID there is
    # no identity to resolve the GPU with yet; caching that failure would
    # disable NVML for the process forever.
    gpus = {f"GPU-{fake_torch.uuid}": "handle-a", "GPU-other": "handle-b"}
    lookups: list[str] = []

    def by_uuid(raw: bytes):
        lookups.append(raw.decode())
        if lookups[-1] not in gpus:
            raise RuntimeError("Not Found")
        return gpus[lookups[-1]]

    fake_pynvml = SimpleNamespace(
        nvmlDeviceGetHandleByUUID=by_uuid,
        nvmlDeviceGetCount=lambda: len(gpus),
        nvmlDeviceGetHandleByIndex=lambda index: list(gpus.values())[index],
        nvmlDeviceGetUUID=lambda handle: b"unrelated",
    )
    fake_torch.initialized = False
    with mock.patch.dict(
        memory._nvml_state,
        {"module_tried": True, "module": fake_pynvml, "handle": None},
        clear=False,
    ):
        with mock.patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": "1"}, clear=False):
            assert memory._nvml() is None, "no CUDA context yet: GPU unknown"
            assert lookups == [], "nothing to look up before torch has a device"
            fake_torch.initialized = True
            nvml = memory._nvml()
        assert nvml is not None and nvml[1] == "handle-a"
        assert lookups == [f"GPU-{fake_torch.uuid}"]


def test_abbreviated_uuid_pins_are_resolved_by_prefix(fake_torch) -> None:
    # `resolve_pin` passes an operator's abbreviated `GPU-1a2b` through
    # verbatim because CUDA accepts prefixes, but NVML wants the full string.
    handles = {"h0": "GPU-1a2b0000-0000-0000-0000-000000000000", "h1": "GPU-9999"}
    order = list(handles)

    def unknown_uuid(raw: bytes):
        raise RuntimeError("Not Found")

    fake_pynvml = SimpleNamespace(
        nvmlDeviceGetHandleByUUID=unknown_uuid,
        nvmlDeviceGetCount=lambda: len(order),
        nvmlDeviceGetHandleByIndex=lambda index: order[index],
        nvmlDeviceGetUUID=lambda handle: handles[handle].encode(),
    )
    for pin, expected in (("gpu-1A2B", "h0"), ("GPU-", None)):  # CUDA folds case
        with mock.patch.dict(
            os.environ, {"CUDA_VISIBLE_DEVICES": pin}, clear=False
        ):
            assert memory._nvml_handle(fake_pynvml) == expected, pin


def test_a_uuid_pin_never_resolves_to_a_different_device(fake_torch) -> None:
    # `nvmlDeviceGetCount` counts boards, so a MIG slice matches neither the
    # exact lookup (older NVML) nor the prefix scan; the single-board last
    # resort would then hand back the PARENT, whose free/total is the whole
    # card's and admits batches a 10 GiB slice cannot hold.
    board = "GPU-1a2b0000-0000-0000-0000-000000000000"

    def unknown_uuid(raw: bytes):
        raise RuntimeError("Not Found")

    fake_pynvml = SimpleNamespace(
        nvmlDeviceGetHandleByUUID=unknown_uuid,
        nvmlDeviceGetCount=lambda: 1,
        nvmlDeviceGetHandleByIndex=lambda index: "parent",
        nvmlDeviceGetUUID=lambda handle: board.encode(),
    )
    for pin in ("MIG-9f8e7d6c-0000-0000-0000-000000000000", "GPU-deadbeef"):
        with mock.patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": pin}, clear=False):
            assert memory._nvml_handle(fake_pynvml) is None, pin
    # The last resort still answers where no UUID named the device.
    with mock.patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": "0"}, clear=False):
        with mock.patch.object(memory, "device_identity", return_value=(None, None)):
            assert memory._nvml_handle(fake_pynvml) == "parent"


def test_an_index_pin_still_reaches_the_only_board(fake_torch) -> None:
    # Restricted containers and vGPU refuse every NVML uuid read, so a
    # torch-derived uuid resolves to nothing. That says nothing about which
    # board this is: with one board and an index pin, it is that board. Only a
    # uuid in the *pin* forbids the fallback, since it can name a MIG slice.
    def refused(*_args):
        raise RuntimeError("Insufficient Permissions")

    fake_pynvml = SimpleNamespace(
        nvmlDeviceGetHandleByUUID=refused,
        nvmlDeviceGetCount=lambda: 1,
        nvmlDeviceGetHandleByIndex=lambda index: "the-one-board",
        nvmlDeviceGetUUID=refused,
    )
    known = ("GPU-1a2b0000-0000-0000-0000-000000000000", "GPU")
    with mock.patch.object(memory, "device_identity", return_value=known):
        with mock.patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": "0"}, clear=False):
            assert memory._nvml_handle(fake_pynvml) == "the-one-board"
        for pin in ("MIG-9f8e7d6c-0000-0000-0000-000000000000", "GPU-deadbeef"):
            with mock.patch.dict(
                os.environ, {"CUDA_VISIBLE_DEVICES": pin}, clear=False
            ):
                assert memory._nvml_handle(fake_pynvml) is None, pin


def test_dtype_prefers_the_negotiated_value_over_config_strings(fake_torch) -> None:
    # Three stated sources in order of authority, and `dtype`/`_dtype` count
    # only when they hold a real torch.dtype.
    for instance, expected, label in (
        (object(), None, "nothing stated"),
        (SimpleNamespace(resolved_dtype="torch.bfloat16"), "bf16", "the convention"),
        (SimpleNamespace(dtype="torch.float16"), None, "a config string"),
        (SimpleNamespace(dtype=FakeDtype("torch.float16")), "fp16", "a real dtype"),
        (SimpleNamespace(_dtype=FakeDtype("int8")), None, "an unmapped dtype"),
    ):
        assert memory.resolved_dtype_name(instance) == expected, label

    # select_dtype's recorded decision outranks a config string, and is read
    # without importing the inferio package.
    fake_utils = SimpleNamespace(last_selected_dtype=lambda: "torch.bfloat16")
    with mock.patch.dict(sys.modules, {"inferio.impl.utils": fake_utils}, clear=False):
        assert memory.resolved_dtype_name(object()) == "bf16"
        assert (
            memory.resolved_dtype_name(SimpleNamespace(dtype="fp32")) == "bf16"
        ), "a requested-precision string must not beat the negotiated dtype"
        assert (
            memory.resolved_dtype_name(SimpleNamespace(resolved_dtype="fp32")) == "fp32"
        ), "an explicit resolved_dtype is still the most authoritative"


def test_dtype_is_inferred_from_the_loaded_weights(fake_torch) -> None:
    # An impl that states nothing (which is all of them but four) is not
    # unkeyable.
    with_fake_nn()
    weights = FakeModule(params=("torch.float16",))
    inferred = "inferred"
    for instance, expected, label in (
        (SimpleNamespace(model=FakeModule(params=("torch.float16",))),
         ("fp16", inferred), "`self.model` is the module (wd tagger, CLIP)"),
        (SimpleNamespace(model=SimpleNamespace(
            detector=None, recognizer=FakeModule(params=("torch.float32",)))),
         ("fp32", inferred), "one level in, for wrappers (easyocr, HF)"),
        (SimpleNamespace(head=FakeModule(params=("torch.float32",)),
                         parts=[FakeModule(params=("torch.bfloat16",))],
                         model=FakeModule(params=("torch.float16",))),
         ("fp16", inferred), "a container is a level, and the model wins"),
        (SimpleNamespace(model=FakeModule(params=("torch.int8", "torch.uint8"),
                                          buffers=("torch.float16",))),
         ("fp16", inferred), "non-float tensors are skipped, buffers answer"),
        (SimpleNamespace(resolved_dtype="torch.bfloat16", model=weights),
         ("bf16", "selected"), "the weights never outrank a stated dtype"),
        (SimpleNamespace(_dtype=FakeDtype("torch.float32"), model=weights),
         ("fp32", "attribute"), "nor a real torch.dtype attribute"),
        (SimpleNamespace(model=SimpleNamespace(compute_type="float16")),
         ("unstated", "unstated"), "nothing in the instance is a module"),
    ):
        assert memory.resolved_dtype(instance) == expected, label
    engine = SimpleNamespace(model=SimpleNamespace(compute_type="float16"))
    assert memory.resolved_dtype_name(engine) is None, (
        "the stated-precision helper still answers None; only the reported "
        "value falls back"
    )
    # A torch build with no `nn` is the same answer by a different route.
    del sys.modules["torch"].nn
    assert memory.resolved_dtype(SimpleNamespace(model=object())) == (
        "unstated",
        "unstated",
    )


def test_the_dtype_walk_survives_a_hostile_object_graph(fake_torch) -> None:
    # The walk runs on the load path of every model, over an object graph this
    # module does not own: a module that refuses to enumerate its weights, a
    # cycle and a container of a thousand things must not hang, recurse or
    # raise, and a property is never read (an impl's can load or move a model).
    with_fake_nn()
    touched: list[str] = []

    class Impl:
        def __init__(self) -> None:
            self.model = FakeModule(params=("torch.float16",))

        @property
        def expensive(self):  # pragma: no cover - must never run
            touched.append("expensive")
            raise AssertionError("the walk read a property")

    class Angry(FakeModule):
        # `parameters()` raises: a meta-device or offloaded module.
        def parameters(self):
            raise RuntimeError("weights live on another device")

    class Mute(Angry):
        # Neither accessor answers.
        def buffers(self):
            raise RuntimeError("nor here")

    loop = SimpleNamespace()
    loop.me = loop
    loop.peer = SimpleNamespace(back=loop)
    loop.weights = FakeModule(params=("torch.float32",))
    crowd = SimpleNamespace(**{f"a{i:04d}": object() for i in range(1000)})
    crowd.zz_weights = FakeModule(params=("torch.float16",))
    fp16, unstated = ("fp16", "inferred"), ("unstated", "unstated")
    for instance, expected, label in (
        (Impl(), fp16, "a property is never read"),
        (SimpleNamespace(model=Angry(buffers=("torch.bfloat16",))),
         ("bf16", "inferred"), "the buffers still answer"),
        (SimpleNamespace(model=Mute(), spare=FakeModule(params=("torch.float16",))),
         fp16, "a module that answers nothing does not end the search"),
        (loop, ("fp32", "inferred"), "a cycle is visited once"),
        (SimpleNamespace(bag={f"m{i}": FakeModule(params=("torch.float16",))
                              for i in range(1000)}),
         fp16, "only the first few of a container are unwrapped"),
        (crowd, unstated, "a module past the visit budget is not found"),
    ):
        assert memory.resolved_dtype(instance) == expected, label
    assert touched == []
    crowd.model = FakeModule(params=("torch.float16",))
    assert memory.resolved_dtype(crowd) == fp16, "unless it is under a walked name"


def test_the_load_report_carries_the_dtype_and_how_it_was_obtained(
    fake_torch,
) -> None:
    with_fake_nn()
    impl = SimpleNamespace(model=FakeModule(params=("torch.float16",)))
    before = memory.begin_load()
    fake_torch.allocate(1024, reserved_mb=1536)
    report = memory.finish_load(before, impl)
    assert (report["dtype"], report["dtype_method"]) == ("fp16", "inferred")

    # A process with no footprint to key reports neither.
    unmeasured = memory.finish_load(memory.begin_load(), object())
    assert not {"base_mb", "dtype", "dtype_method"} & set(unmeasured), unmeasured


def test_batch_measurement_is_per_call(fake_torch) -> None:
    fake_torch.allocate(500)  # weights, before any batch
    state = memory.begin_batch()
    assert fake_torch.reset_calls >= 1, "peaks are reset before the batch"
    fake_torch.allocate(200, reserved_mb=300)
    payload = memory.finish_batch(state, items=8)
    m = payload["measurements"][0]
    assert m["items"] == 8
    assert (m["reserved_before_mb"], m["peak_reserved_mb"]) == (500, 800)
    assert (m["allocated_before_mb"], m["peak_allocated_mb"]) == (500, 700)
    assert m["duration_ms"] >= 0.0
    assert payload["memory"]["reserved_mb"] == 800

    # A second batch that stays inside the existing pool measures its own
    # transient, not the accumulated peak from the first one.
    fake_torch.allocated -= 200 * MIB
    state = memory.begin_batch()
    fake_torch.allocated += 50 * MIB
    fake_torch.peak_allocated = fake_torch.allocated
    measurement = memory.finish_batch(state, items=1)["measurements"][0]
    assert measurement["allocated_before_mb"] == 500
    assert measurement["peak_allocated_mb"] == 550
    assert measurement["peak_reserved_mb"] == 800

    # A pool emptied inside the batch and regrown smaller has no peak of its
    # own: torch's is still the pool before the batch.
    state = memory.begin_batch()
    fake_torch.reserved = fake_torch.allocated
    fake_torch.allocate(100)
    emptied = memory.finish_batch(state, items=1)["measurements"][0]
    assert (emptied["reserved_before_mb"], emptied["reserved_after_mb"]) == (
        800, 650
    )
    assert emptied["peak_reserved_mb"] is None

    # Emptied and regrown past the pool before the batch: that peak is its own.
    fake_torch.reserved = 800 * MIB
    state = memory.begin_batch()
    fake_torch.reserved = fake_torch.allocated
    fake_torch.allocate(250)
    fake_torch.allocated -= 250 * MIB
    fake_torch.reserved = fake_torch.allocated
    regrown = memory.finish_batch(state, items=1)["measurements"][0]
    assert (
        regrown["reserved_before_mb"],
        regrown["peak_reserved_mb"],
        regrown["reserved_after_mb"],
    ) == (800, 900, 650)

    # A sampled MPS peak is this batch's own, even where the pool fell.
    with mps_host(available_mb=110 * 1024) as mps:
        mps.allocate(800)
        state = memory.begin_batch()
        state["mps_sampler"].observe()
        mps.free(500)
        mps.empty_cache()
        sampled = memory.measure_batch(state, items=1)
    assert (
        sampled["reserved_before_mb"],
        sampled["peak_reserved_mb"],
        sampled["reserved_after_mb"],
    ) == (800, 800, 300)


def test_alloc_retries_is_a_per_batch_delta(fake_torch) -> None:
    # A build with no counter reports nothing rather than a zero.
    assert memory.alloc_retries() is None
    assert "alloc_retries" not in memory.measure_batch(memory.begin_batch(), items=1)

    fake_torch.alloc_retries = 7
    assert memory.alloc_retries() == 7
    state = memory.begin_batch()
    fake_torch.alloc_retries = 11
    assert memory.measure_batch(state, items=4)["alloc_retries"] == 4, (
        "the batch's own retries, not the process total"
    )
    # A quiet batch reports the zero: "this window retried nothing" is the
    # reading the starvation trigger is built on.
    assert memory.measure_batch(memory.begin_batch(), items=4)["alloc_retries"] == 0


def test_a_release_is_sized_and_the_next_batch_reports_its_regrow(
    fake_torch, caplog
) -> None:
    fake_torch.allocate(500)  # weights
    fake_torch.allocate(300, reserved_mb=1500)  # a batch's pool
    fake_torch.allocated -= 300 * MIB  # its transients freed, pool retained
    with caplog.at_level(logging.DEBUG, logger="inferio_worker.memory"):
        assert memory.empty_cache() is True
        assert "handed back 1500 MiB" in caplog.text

        # The first batch after it reports what it put back and which release
        # it followed; the second does neither.
        state = memory.begin_batch()
        fake_torch.allocate(400, reserved_mb=900)
        measurement = memory.measure_batch(state, items=8)
        assert measurement["regrow_mb"] == 900
        assert measurement["regrow_after"] == memory.TRIM_RELEASE
        assert "re-grew the pool by 900 MiB" in caplog.text
        assert "regrow_mb" not in memory.measure_batch(memory.begin_batch(), items=8)


def test_the_release_the_trim_reply_carries_is_the_one_that_just_ran(
    fake_torch,
) -> None:
    """`last_release` is what the `trim` reply reports, so the host counts MiB
    handed back rather than replies received."""
    fake_torch.allocate(500)
    fake_torch.allocate(300, reserved_mb=1500)
    fake_torch.allocated -= 300 * MIB
    assert memory.empty_cache(memory.TRIM_RELEASE) is True
    released_mb, release_ms = memory.last_release()
    assert released_mb == 1500
    assert release_ms is not None and release_ms >= 0.0

    # A second release with every segment still live hands back nothing, and
    # says so rather than being invisible.
    assert memory.empty_cache(memory.TRIM_RELEASE) is True
    assert memory.last_release()[0] == 0


def test_a_reactive_shrinks_regrow_is_labelled_as_its_own(fake_torch) -> None:
    fake_torch.allocate(500)
    fake_torch.allocate(300, reserved_mb=1500)
    fake_torch.allocated -= 300 * MIB
    assert memory.empty_cache(memory.SHRINK_RELEASE) is True
    state = memory.begin_batch()
    fake_torch.allocate(400, reserved_mb=900)
    assert memory.measure_batch(state, items=8)["regrow_after"] == memory.SHRINK_RELEASE


def test_an_unreadable_allocator_keeps_what_the_caller_already_knew(
    fake_torch, monkeypatch
) -> None:
    # Only the *peaks* come from the allocator.
    def exploding():
        raise RuntimeError("the allocator query failed")

    monkeypatch.setattr(memory, "_allocator_stats", exploding)
    monkeypatch.setattr(memory, "_rss_bytes", lambda: 3_000 * MIB)
    measurement = memory.measure_batch(
        memory.begin_batch(),
        items=4,
        oom=True,
        oom_class={"source": "typed_exception", "exception": "OutOfMemoryError"},
        free_mb=1234,
        free_source="nvml",
        clamped={"from_units": 8, "to_units": 3, "free_mb": 1234},
    )
    assert isinstance(measurement.pop("duration_ms"), float)
    assert measurement == {
        "items": 4,
        "reserved_before_mb": None,
        "reserved_after_mb": None,
        "peak_reserved_mb": None,
        "allocated_before_mb": None,
        "peak_allocated_mb": None,
        "oom": True,
        "oom_class": {"source": "typed_exception", "exception": "OutOfMemoryError"},
        "free_mb": 1234,
        "free_source": "nvml",
        "clamped": {"from_units": 8, "to_units": 3, "free_mb": 1234},
        "peak_rss_mb": 3_000,
        "rss_before_mb": 3_000,
        "rss_after_mb": 3_000,
    }, "the peaks are what failed; nothing the caller knew is dropped"


def test_empty_cache_releases_the_pool_only_when_cuda_is_live(fake_torch) -> None:
    """The only way our process gives VRAM back to the GPU short of exiting:
    freeing tensors leaves the caching allocator holding the blocks."""
    fake_torch.allocate(400, reserved_mb=1000)
    fake_torch.allocated = 0  # the batch's tensors are gone; the pool is not
    assert memory.empty_cache() is True
    assert fake_torch.empty_cache_calls == 1
    assert fake_torch.reserved == 0, "the pool went back to the driver"

    # An uninitialized CUDA device is the case this gate exists for.
    fake_torch.initialized = False
    assert memory.empty_cache() is False
    assert fake_torch.empty_cache_calls == 1, "not even attempted"
    with isolated():
        assert memory.empty_cache() is False, "and a worker with no torch at all"

# ---------------------------------------------------------------------------
# GPU identity: PCI address, total memory, HIP UUID suppression (docs/rocm-
# batch-calibration-parity.md, D3)
# ---------------------------------------------------------------------------


def test_the_identity_fields_the_load_report_carries(fake_torch) -> None:
    # The PCI address is the one identity vocabulary the kernel, amdgpu and HIP
    # all speak, so it is the ROCm ledger join.
    assert memory.device_bdf() == "0000:03:00.0"
    assert memory.gpu_total_mb() == 8192
    fake_torch.pci = (1, 0xC1, 0x1F)
    fake_torch.total = 24_560 * MIB
    assert memory.device_bdf() == "0001:c1:1f.0"
    assert memory.gpu_total_mb() == 24_560
    fake_torch.pci = (0, 0x100, 0)  # out of range is not an address
    assert memory.device_bdf() is None

    # An older torch carries no PCI fields and no total at all.
    fake_torch.pci = None
    fake_torch.total = None
    report = _gpu_load_report(fake_torch, 512)
    assert "gpu_bdf" not in report and "gpu_total_mb" not in report, report
    assert report["gpu_uuid"] == f"GPU-{fake_torch.uuid}"


def test_hip_suppresses_the_uuid_but_keeps_the_address() -> None:
    # Torch >= 2.5 renders a UUID on ROCm too, but it is a THIRD vocabulary
    # that repeats across cards of a model, so those replicas key on the BDF.
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda, hip="7.2.0")):
        assert memory.device_identity() == (None, "Fake GPU 5090"), "name kept"
        report = _gpu_load_report(cuda, 1024)
        cuda.integrated = 1
        assert memory.gpu_integrated() is True
        os.environ["INFERIO_DEVICE"] = "cpu"
        assert memory.gpu_integrated() is None, "a CPU-device worker"
    assert "gpu_uuid" not in report, report
    assert (report["gpu_bdf"], report["gpu_total_mb"]) == ("0000:03:00.0", 8192)
    assert report["torch_version"] == "2.11.0+rocm7.2"
    assert report["gpu_integrated"] is False, "HIP's integrated, for the host to check"
    # The same GPU on a CUDA build reports the UUID, and the address rides
    # along additively (registration keys on the UUID first there).
    with isolated(fake_torch_module(FakeCuda())):
        assert memory.device_identity()[0] == "GPU-1a2b3c4d-0000-0000-0000-000000000000"
        assert memory.gpu_integrated() is None, "ROCm only"


def test_a_raising_props_getter_degrades_one_field_not_the_whole_report() -> None:
    # The fields of `get_device_properties` are pybind getters, not plain
    # attributes, and one that raises must not take down the load report.
    class Hostile:
        name = "Fake GPU 5090"
        total_memory = 8192 * MIB
        pci_domain_id, pci_bus_id, pci_device_id = 0, 0x03, 0x00

        @property
        def uuid(self):
            raise RuntimeError("the pybind getter blew up")

    class HostileProps(FakeCuda):
        def get_device_properties(self, index):
            return Hostile()

    cuda = HostileProps()
    with isolated(fake_torch_module(cuda)):
        assert memory.device_bdf() == "0000:03:00.0", "the other fields still read"
        report = _gpu_load_report(cuda, 1024)
    assert "gpu_uuid" not in report, report
    assert report["gpu_name"] == "Fake GPU 5090"
    assert report["base_mb"] is not None, "the measurement survived intact"


def fdinfo(pdev: str, client: int, vram: str | None, key: str = "drm-resident-vram") -> str:
    lines = ["pos:\t0", "drm-driver:\tamdgpu",
             f"drm-pdev:\t{pdev}", f"drm-client-id:\t{client}"]
    if vram is not None:
        lines.append(f"{key}:\t{vram}")
    return "\n".join(lines) + "\n"


# A render node's fdinfo from amdgpu DKMS 6.8.5 on kernel 5.15: no
# `drm-client-id`, so `pasid` is the client identity.
NO_CLIENT_ID_FDINFO = (
    "pos:\t0\nflags:\t02100002\n"
    "mnt_id:\t528\nino:\t13\n"
    "drm-driver:\tamdgpu\ndrm-pdev:\t0000:01:00.0\n"
    "pasid:\t32769\ndrm-memory-vram:\t1048640 KiB\n"
    "drm-memory-gtt: \t6180 KiB\ndrm-memory-cpu: \t4108 KiB\n"
    "amd-memory-visible-vram:\t1048640 KiB\namd-evicted-vram:\t0 KiB\n"
    "amd-evicted-visible-vram:\t0 KiB\namd-requested-vram:\t1048640 KiB\n"
    "amd-requested-visible-vram:\t64 KiB\namd-requested-gtt:\t6184 KiB\n"
    "drm-shared-vram:\t0 KiB\ndrm-shared-gtt:\t0 KiB\n"
    "drm-shared-cpu:\t0 KiB\n"
)


def test_the_fdinfo_parser_reads_only_what_the_format_defines() -> None:
    # The documented grammar is `<uint> [KiB|MiB]`, and `drm-memory-<region>`
    # is the kernel docs' deprecated alias for `drm-resident-<region>`.
    gtt = "drm-resident-gtt:\t2048 MiB\n"
    legacy_gtt = "drm-memory-gtt:\t2048 MiB\n"
    for text, regions, expected, label in (
        (fdinfo("0000:03:00.0", 7, "1024 KiB"), None, 1024 * 1024, "KiB"),
        (fdinfo("0000:03:00.0", 7, "2 MiB", key="drm-memory-vram"), None,
         2 * 1024 * 1024, "the deprecated alias"),
        (fdinfo("0000:03:00.0", 7, "4096"), None, 4096, "bare means bytes"),
        (fdinfo("0000:03:00.0", 7, "8 GiB"), None, None, "GiB is not in the grammar"),
        (fdinfo("0000:03:00.0", 7, "8 MiB") + "drm-memory-vram:\t1 KiB\n", None,
         8 * 1024 * 1024, "both spellings present: the modern one wins"),
        (fdinfo("0000:03:00.0", 7, "256 MiB") + gtt, None, 256 * MIB,
         "GTT is not summed unless it is asked for"),
        (fdinfo("0000:03:00.0", 7, "256 MiB") + gtt, ("vram", "gtt"), 2304 * MIB,
         "and is when it is"),
        (fdinfo("0000:03:00.0", 7, "256 MiB") + "drm-resident-gtt:\t2 GiB\n",
         ("vram", "gtt"), None, "an unreadable GTT line invalidates the record"),
        (fdinfo("0000:03:00.0", 7, "256 MiB") + legacy_gtt, ("vram", "gtt"), 256 * MIB,
         "a legacy line is ignored where a resident line exists"),
        (fdinfo("0000:03:00.0", 7, "256 MiB", key="drm-memory-vram") + legacy_gtt,
         ("vram", "gtt"), 2304 * MIB, "the all-legacy record is read in full"),
    ):
        record = memory.parse_drm_fdinfo(*(text, regions) if regions else (text,))
        assert (record[2] if record else None) == expected, label
    assert memory.parse_drm_fdinfo(NO_CLIENT_ID_FDINFO) == (
        "0000:01:00.0", ("pasid", 32769), 1048640 * 1024
    )
    assert memory.parse_drm_fdinfo(NO_CLIENT_ID_FDINFO, ("vram", "gtt"))[2] == (
        (1048640 + 6180) * 1024
    )
    # Upper-case addresses compare against ours, which are lower-case.
    assert memory.parse_drm_fdinfo(fdinfo("0000:0C:00.0", 1, "1 KiB"))[0] == (
        "0000:0c:00.0"
    )


def test_fdinfo_records_that_are_not_readings() -> None:
    # Absent and UNREADABLE are different answers: a client with no memory line
    # holds no VRAM — a record the dominance rule needs to see — while a line
    # that does not parse invalidates the whole record, since reading it as 0
    # would hand dominance to a different GPU.
    assert memory.parse_drm_fdinfo(fdinfo("0000:03:00.0", 7, None)) == (
        "0000:03:00.0",
        ("drm-client-id", 7),
        0,
    )
    for text, label in (
        ("pos:\t0\nflags:\t02\nmnt_id:\t24\n", "a non-DRM fd"),
        ("drm-pdev:\t0000:03:00.0\n", "neither a client id nor a pasid"),
        ("drm-pdev:\t0000:03:00.0\npasid:\tnone\n", "a pasid that is not one"),
        ("drm-client-id:\t7\n", "no address"),
        ("not a fdinfo at all", "junk"),
        (fdinfo("0000:03:00.0", "seven", "1 KiB"), "a client id that is not one"),
    ):
        assert memory.parse_drm_fdinfo(text) is None, label
    for unreadable in ("lots", "-4 KiB", "1 2 KiB", "KiB"):
        assert (
            memory.parse_drm_fdinfo(fdinfo("0000:03:00.0", 7, unreadable)) is None
        ), unreadable
    # Several fds of one DRM client (dup(), fork) are ONE client, summing them
    # would double the process's VRAM, and an invalidated record contributes
    # nothing at all rather than a zero.
    assert memory.fdinfo_vram_by_pdev(
        [
            fdinfo("0000:03:00.0", 1, "1024 KiB"),
            fdinfo("0000:03:00.0", 1, "1024 KiB"),  # the same client, dup()ed
            fdinfo("0000:03:00.0", 2, "512 KiB"),
            fdinfo("0000:0c:00.0", 3, "8 MiB", key="drm-memory-vram"),
            fdinfo("0000:0c:00.0", 4, "lots"),
            "not a drm fd at all\n",
        ]
    ) == {"0000:03:00.0": (1024 + 512) * 1024, "0000:0c:00.0": 8 * 1024 * 1024}
    # Without `drm-client-id` the PASID dedupes, and a PASID never matches a
    # client id of the same number. KFD puts one PASID on every GPU, so the
    # same PASID on another GPU is another client.
    assert memory.fdinfo_vram_by_pdev(
        [
            NO_CLIENT_ID_FDINFO,
            NO_CLIENT_ID_FDINFO,  # the same DRM file, dup()ed
            fdinfo("0000:01:00.0", 32769, "1 MiB"),
            NO_CLIENT_ID_FDINFO.replace("0000:01:00.0", "0000:0c:00.0"),
        ]
    ) == {"0000:01:00.0": (1048640 + 1024) * 1024, "0000:0c:00.0": 1048640 * 1024}
    assert memory.fdinfo_vram_by_pdev([]) == {}


def test_dominant_vram_pdev_needs_a_strict_winner(tmp_path) -> None:
    # The identity fallback for an older ROCm torch with no PCI fields.
    a, b = "0000:03:00.0", "0000:0c:00.0"
    for entries, expected, label in (
        ([fdinfo(a, 1, "4 KiB"), fdinfo(b, 2, "8192 MiB")], b, "a strict maximum"),
        ([fdinfo(a, 1, "8 MiB"), fdinfo(b, 2, "8 MiB")], None, "a tie"),
        ([fdinfo(a, 1, None), fdinfo(b, 2, "0")], None, "nothing allocated yet"),
        ([fdinfo(a, 1, "0")], None, "one GPU open, holding nothing"),
        ([fdinfo(a, 1, "512 MiB")], a, "a lone allocator"),
    ):
        root = fdinfo_root(tmp_path, entries)
        assert memory.dominant_vram_pdev(root) == expected, label
    # No /proc at all (every platform but Linux) is simply unknown.
    assert memory.dominant_vram_pdev(str(tmp_path / "missing")) is None


def test_the_fdinfo_fallback_is_hip_only(fake_torch, monkeypatch) -> None:
    # The fdinfo scan exists for ROCm torch too old to expose the PCI fields.
    scans: list[str] = []

    def scan(root=memory.FDINFO_ROOT):
        scans.append(root)
        return "0000:0c:00.0"

    monkeypatch.setattr(memory, "dominant_vram_pdev", scan)
    fake_torch.pci = None
    assert memory.device_bdf() is None
    assert scans == [], "no fdinfo scan on a CUDA build"

    cuda = FakeCuda()
    cuda.pci = None
    with isolated(fake_torch_module(cuda, hip="7.2.0")):
        assert memory.device_bdf() == "0000:0c:00.0"
    assert len(scans) == 1

    with isolated(fake_torch_module(FakeCuda(), hip="7.2.0")):
        assert memory.device_bdf() == "0000:03:00.0", "the PCI fields win"
    assert len(scans) == 1, "the fallback was not consulted"


def test_an_fdinfo_derived_address_must_look_like_a_pci_address(
    tmp_path, monkeypatch
) -> None:
    # Unlike the torch-derived BDF, which this module formats itself out of
    # three integers, this one is a string lifted out of a `drm-pdev` line.
    cuda = FakeCuda()
    cuda.pci = None  # the older-ROCm-torch chain, i.e. the fdinfo fallback
    hostile = [
        "drm-pdev:\t../../../etc\ndrm-client-id:\t1\ndrm-resident-vram:\t512 MiB\n",
    ]
    with rocm_host(tmp_path, monkeypatch, fdinfo_texts=hostile, cuda=cuda):
        assert memory.dominant_vram_pdev() == "../../../etc", "the parse is neutral"
        assert memory.device_bdf() is None, "the identity is not"
        assert memory._identity_bdf() is None
        assert memory.fdinfo_own_vram_mb() is None
        assert memory.amdgpu_free_total_mb() == (None, None)
    # The well-formed spelling still resolves, so this is a shape check and not
    # an accidental ban on the fallback.
    good = [fdinfo("0000:0c:00.0", 1, "512 MiB")]
    with rocm_host(tmp_path, monkeypatch, fdinfo_texts=good, cuda=cuda):
        assert memory.device_bdf() == "0000:0c:00.0"


def test_identity_helpers_never_raise_and_never_initialize_cuda() -> None:
    # The forbidden call is *recorded* as well as raised, so a helper that
    # reached it would fail here rather than silently create a context; and a
    # torch that raises on every attribute must degrade, not propagate.
    calls: list[str] = []

    class Tripwire(FakeCuda):
        def __init__(self):
            super().__init__(initialized=False)

        def get_device_properties(self, index):
            calls.append("get_device_properties")
            raise AssertionError("this would initialize CUDA")

    class Exploding:
        def __getattr__(self, name):
            raise RuntimeError("boom")

    with isolated(fake_torch_module(Tripwire(), hip="7.2.0")):
        assert memory.device_bdf() is None
        assert memory.gpu_total_mb() is None
        assert memory.device_identity() == (None, None)
    assert calls == [], calls
    with isolated(SimpleNamespace(cuda=Exploding())):
        assert memory.device_bdf() is None
        assert memory.gpu_total_mb() is None
        assert memory.device_memory_sample() is None
        assert memory.empty_cache() is False
        assert memory.finish_load(memory.begin_load(), object()) == {}
        assert memory.finish_batch(memory.begin_batch(), items=3)["measurements"]


def write_gpu(root: str, bdf: str, total=None, used=None) -> str:
    """One GPU's amdgpu VRAM counters under a fake `/sys/bus/pci/devices`. The
    directory name goes through `_pci_device_dir`, which swaps the BDF's colons
    for dashes on Windows, where a colon cannot appear in a path component."""
    device = Path(memory._pci_device_dir(root, bdf))
    device.mkdir(parents=True, exist_ok=True)
    if total is not None:
        (device / "mem_info_vram_total").write_text(f"{total}\n", encoding="utf-8")
    if used is not None:
        (device / "mem_info_vram_used").write_text(f"{used}\n", encoding="utf-8")
    return root


def write_gtt(root: str, bdf: str, total=None, used=None) -> str:
    """The GTT counters beside them, which a unified-memory device is also
    budgeted against. amdgpu publishes these for discrete GPUs too; they are
    read only under the DP-5 flag."""
    device = Path(memory._pci_device_dir(root, bdf))
    device.mkdir(parents=True, exist_ok=True)
    if total is not None:
        (device / "mem_info_gtt_total").write_text(f"{total}\n", encoding="utf-8")
    if used is not None:
        (device / "mem_info_gtt_used").write_text(f"{used}\n", encoding="utf-8")
    return root


def _fresh(tmp_path, prefix: str) -> Path:
    """A directory no earlier call in this test has written to: both trees are
    read by *listing* them, so a stale file is indistinguishable from a real
    one."""
    root = tmp_path / f"{prefix}-{len(list(tmp_path.iterdir()))}"
    root.mkdir()
    return root


def pci_root(tmp_path, gpus: dict) -> str:
    """A fake PCI device tree: `{bdf: (total_bytes, used_bytes)}`."""
    root = _fresh(tmp_path, "pci")
    for bdf, (total, used) in gpus.items():
        write_gpu(str(root), bdf, total, used)
    return str(root)


def fdinfo_root(tmp_path, texts) -> str:
    """A fake `/proc/self/fdinfo` holding one file per open fd."""
    root = _fresh(tmp_path, "fdinfo")
    for index, text in enumerate(texts):
        (root / str(index)).write_text(text, encoding="utf-8")
    return str(root)


def empty_dir(tmp_path, name: str) -> str:
    """A root that exists and answers nothing — how a test switches a tier off
    without depending on the machine it runs on."""
    root = tmp_path / name
    root.mkdir(exist_ok=True)
    return str(root)


@contextmanager
def rocm_host(
    tmp_path, monkeypatch, pci=None, fdinfo_texts=None, cuda=None, kfd=None,
    proc=None,
):
    """A ROCm worker whose sysfs and procfs roots point at fixture trees. All
    roots are always redirected: the tiers read `/sys` and `/proc`, and what
    this machine has there is not this suite's business."""
    cuda = cuda if cuda is not None else FakeCuda()
    with isolated(fake_torch_module(cuda, hip="7.2.0")):
        monkeypatch.setattr(
            memory,
            "PCI_DEVICES_ROOT",
            pci if pci is not None else empty_dir(tmp_path, "no-pci"),
        )
        for name, root in (("KFD_ROOT", kfd), ("PROC_ROOT", proc)):
            root = root or empty_dir(tmp_path, name)
            monkeypatch.setattr(memory, name, root)
        monkeypatch.setattr(
            memory,
            "FDINFO_ROOT",
            fdinfo_root(tmp_path, fdinfo_texts)
            if fdinfo_texts is not None
            else empty_dir(tmp_path, "no-fdinfo"),
        )
        yield cuda


def test_amdgpu_sysfs_free_is_total_minus_used(tmp_path) -> None:
    # The driver publishes a total and a used figure, not a free one, and this
    # is the SAME pair of files the orchestrator's refresh reads.
    with isolated(fake_torch_module(FakeCuda(), hip="7.2.0")):
        root = pci_root(tmp_path, {"0000:03:00.0": (24_576 * MIB, 1024 * MIB)})
        assert memory.amdgpu_free_total_mb(root) == (23_552, 24_576)
        for total, used, expected, label in (
            (8 * MIB + 700_000, 0, (8, 8), "floored to whole MiB"),
            (8 * MIB, 9 * MIB, (0, 8), "the counters update independently"),
            (8 * MIB, None, (None, None), "both files are required"),
        ):
            fresh = str(_fresh(tmp_path, "sysfs"))
            write_gpu(fresh, "0000:03:00.0", total=total, used=used)
            assert memory.amdgpu_free_total_mb(fresh) == expected, label
        # This worker's GPU is not in the tree at all (a container with a
        # subset of `/sys`, a fabricated SR-IOV address).
        assert memory.amdgpu_free_total_mb(str(tmp_path / "missing")) == (None, None)
    # And with no identity there is nothing to read *about*.
    with isolated():
        assert memory.amdgpu_free_total_mb(
            pci_root(tmp_path, {"0000:03:00.0": (8 * MIB, 0)})
        ) == (None, None)


def test_the_tier_chain_falls_through_by_availability_not_by_platform(
    tmp_path, monkeypatch
) -> None:
    # One chain on every host — NVML, then amdgpu sysfs, then torch — because
    # each tier's own availability is already the platform test. `mem_get_info`
    # on HIP was historically process-local (ROCm/hip#348), so the sysfs tier
    # outranks it there; on CUDA the address may resolve (torch >= 2.8) and the
    # tier is *reached*, answering nothing by absence of the files.
    gpu = {"0000:03:00.0": (24_576 * MIB, 1024 * MIB)}
    with rocm_host(tmp_path, monkeypatch, pci=pci_root(tmp_path, gpu)):
        assert memory.free_total_mb() == (23_552, 24_576, "amdgpu-sysfs")
        sample = memory.device_memory_sample()
        assert sample["free_source"] == "amdgpu-sysfs"
        assert (sample["free_mb"], sample["total_mb"]) == (23_552, 24_576)
    with rocm_host(tmp_path, monkeypatch):
        assert memory.free_total_mb() == (8000, 8192, "torch"), "no sysfs files"
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda)):
        monkeypatch.setattr(memory, "PCI_DEVICES_ROOT", pci_root(tmp_path, gpu))
        monkeypatch.setattr(memory, "FDINFO_ROOT", empty_dir(tmp_path, "cuda-fdinfo"))
        with with_nvml(fake_pynvml_for(cuda, [])):
            assert memory.free_total_mb() == (
                8000,
                8192,
                "nvml",
            ), "NVML answers first and the sysfs files are never consulted"
    root = _fresh(tmp_path, "cuda-pci")
    write_gpu(str(root), "0000:03:00.0")  # the directory, none of the files
    with isolated(fake_torch_module(FakeCuda())):
        monkeypatch.setattr(memory, "PCI_DEVICES_ROOT", str(root))
        monkeypatch.setattr(memory, "FDINFO_ROOT", empty_dir(tmp_path, "cuda-fd2"))
        assert memory._identity_bdf() == "0000:03:00.0", "the address resolves"
        assert memory.amdgpu_free_total_mb() == (None, None), "and answers nothing"


def test_the_free_source_is_pinned_across_a_rocm_load_window(
    tmp_path, monkeypatch
) -> None:
    # A base measured as a free-memory delta is only meaningful between two
    # readings of the SAME source, and an unhonourable pin must yield nothing
    # rather than the next tier's answer — in either direction.
    gpu = {"0000:03:00.0": (24_576 * MIB, 1024 * MIB)}
    root = pci_root(tmp_path, gpu)
    with rocm_host(tmp_path, monkeypatch, pci=root) as cuda:
        before = memory.begin_load()
        assert before["free_source"] == "amdgpu-sysfs"
        # 1.5 GB left the GPU device-wide while our allocator grew by 1 GB.
        write_gpu(root, "0000:03:00.0", total=24_576 * MIB, used=(1024 + 1536) * MIB)
        cuda.allocate(1024, reserved_mb=1024)
        report = memory.finish_load(before, object())
    assert (report["base_method"], report["base_mb"]) == ("free_delta", 1536), report
    with rocm_host(tmp_path, monkeypatch, pci=pci_root(tmp_path, gpu)):
        # A window that began on torch ends on torch, and a label no tier
        # answers to is not a fallback instruction.
        assert memory._free_total_mb("torch") == (8000, 8192, "torch")
        assert memory._free_total_mb("nvidia-smi") == (None, None, None)
    # Upwards on a CUDA build: NVML is the unpinned preference, a pin to the
    # tier below it is honoured, and when that tier goes away the tier sitting
    # ready above it is precisely what must not be substituted.
    for pci, pinned in (
        (pci_root(tmp_path, gpu), (23_552, 24_576, "amdgpu-sysfs")),
        (empty_dir(tmp_path, "gone-up"), (None, None, None)),
    ):
        cuda = FakeCuda()
        with isolated(fake_torch_module(cuda)):
            monkeypatch.setattr(memory, "PCI_DEVICES_ROOT", pci)
            monkeypatch.setattr(memory, "FDINFO_ROOT", empty_dir(tmp_path, "cuda-up"))
            with with_nvml(fake_pynvml_for(cuda, [])):
                assert memory._free_total_mb() == (8000, 8192, "nvml")
                assert memory._free_total_mb("amdgpu-sysfs") == pinned


def test_fdinfo_is_the_rocm_per_process_base_tier(tmp_path, monkeypatch) -> None:
    # Tier 1's ROCm twin: an absolute whole-process footprint, read about OUR
    # process, deduplicated by client id and filtered to this worker's own GPU.
    texts = [
        fdinfo("0000:03:00.0", 1, "1024 MiB"),
        fdinfo("0000:03:00.0", 1, "1024 MiB"),  # the same client, dup()ed
        fdinfo("0000:03:00.0", 2, "512 MiB", key="drm-memory-vram"),
        fdinfo("0000:0c:00.0", 3, "8192 MiB"),  # a GPU we merely have open
        "not a drm fd at all\n",
    ]
    with rocm_host(tmp_path, monkeypatch, fdinfo_texts=texts) as cuda:
        assert memory.fdinfo_own_vram_mb() == 1536
        report = _gpu_load_report(cuda, 1024, reserved_mb=1200)
    assert (report["base_method"], report["base_mb"]) == ("fdinfo", 1536), report
    # A GPU with no clients of ours, and a GPU holding nothing, are both "no
    # reading" rather than a zero footprint.
    other, idle = fdinfo("0000:0c:00.0", 3, "8 MiB"), fdinfo("0000:03:00.0", 1, None)
    for absent in ([other], [idle]):
        with rocm_host(tmp_path, monkeypatch, fdinfo_texts=absent):
            assert memory.fdinfo_own_vram_mb() is None
    # HIP-gated, unlike the sysfs tier: nvidia-drm publishes the same keys for
    # a different quantity, so the reader stays neutral but the tier does not
    # answer on a CUDA build.
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda)):
        one = fdinfo_root(tmp_path, [fdinfo("0000:03:00.0", 1, "8 MiB")])
        monkeypatch.setattr(memory, "FDINFO_ROOT", one)
        monkeypatch.setattr(memory, "PCI_DEVICES_ROOT", empty_dir(tmp_path, "no-pci"))
        assert memory.fdinfo_own_vram_mb() == 8, "the reader itself is neutral"
        report = _gpu_load_report(cuda, 200, reserved_mb=200)
    assert (report["base_method"], report["base_mb"]) == ("free_delta", 200), report


def test_the_fdinfo_tier_works_off_the_dominant_client_identity(
    tmp_path, monkeypatch
) -> None:
    # The older-ROCm-torch chain end to end: `get_device_properties` carries no
    # PCI fields, so the identity is the dominant DRM client.
    cuda = FakeCuda()
    cuda.pci = None
    texts = [fdinfo("0000:0c:00.0", 1, "1536 MiB"), fdinfo("0000:03:00.0", 2, "4 MiB")]
    with rocm_host(tmp_path, monkeypatch, fdinfo_texts=texts, cuda=cuda):
        assert memory._identity_bdf() == "0000:0c:00.0"
        report = _gpu_load_report(cuda, 1024, reserved_mb=1200)
        assert (report["base_mb"], report["base_method"]) == (1536, "fdinfo"), report
        assert report["gpu_bdf"] == "0000:0c:00.0"

        Path(memory.FDINFO_ROOT, "dominance-moved").write_text(
            fdinfo("0000:03:00.0", 3, "8000 MiB"), encoding="utf-8"
        )
        assert memory.dominant_vram_pdev() == "0000:03:00.0", "the scan moves"
        again = _gpu_load_report(cuda, 64, reserved_mb=64)
    assert again["gpu_bdf"] == "0000:0c:00.0", "the wire field is the memoized identity"


KFD_GPU_ID = 4242
OTHER_GPU_ID = 4343
OUR_PASID = 32770


def kfd_tree(tmp_path, pci: tuple, procs: dict) -> str:
    """A KFD tree with one GPU node at `pci`, another GPU and the CPU node as
    a real host has them. `pci` is `(domain, bus, device)` as in
    `FakeCuda.pci`, and `procs` is `{entry name: (pasid, vram MiB)}`."""
    root = _fresh(tmp_path, "kfd")
    domain, bus, device = pci
    nodes = {
        "0": (0, 0, 0),
        "1": (domain, bus << 8 | device << 3, KFD_GPU_ID),
        "2": (domain, (bus + 1) << 8 | device << 3, OTHER_GPU_ID),
    }
    for name, (d, loc, gpu_id) in nodes.items():
        node = root / "topology/nodes" / name
        node.mkdir(parents=True)
        (node / "properties").write_text(f"domain {d}\nlocation_id {loc}\n")
        (node / "gpu_id").write_text(f"{gpu_id}\n")
    for name, (pasid, vram_mb) in procs.items():
        entry = root / "proc" / str(name)
        entry.mkdir(parents=True)
        (entry / "pasid").write_text(f"{pasid}\n")
        (entry / f"vram_{KFD_GPU_ID}").write_text(f"{vram_mb * MIB}\n")
        (entry / f"vram_{OTHER_GPU_ID}").write_text(f"{4000 * MIB}\n")
    return str(root)


def proc_tree(tmp_path, initial_ns: bool, others: dict) -> str:
    """A `/proc` whose PID namespace is the initial one or not, holding
    `others` as `{pid: [fdinfo text]}`."""
    root = _fresh(tmp_path, "proc")
    (root / "self/ns").mkdir(parents=True)
    try:
        os.symlink(
            memory.INIT_PID_NS if initial_ns else "pid:[4026532001]",
            root / "self/ns/pid",
        )
    except OSError:
        pytest.skip("this filesystem cannot hold a symlink")
    for pid, texts in others.items():
        (root / str(pid) / "fdinfo").mkdir(parents=True)
        for fd, text in enumerate(texts):
            (root / str(pid) / "fdinfo" / str(fd)).write_text(text)
    return str(root)


def test_kfd_is_the_discrete_base_where_it_exceeds_fdinfo(
    tmp_path, monkeypatch
) -> None:
    # fdinfo can miss part of a process's compute memory that KFD's own
    # per-process counter holds. The KFD entry is ours by PID only in the
    # initial PID namespace; elsewhere by the PASID KFD gives our DRM
    # clients, unless another process holds it too (a fork).
    def ours(vram: str | None = "1536 MiB") -> str:
        return fdinfo("0001:03:01.0", 1, vram) + f"pasid:\t{OUR_PASID}\n"

    pid, host_pid = os.getpid(), 999_999
    # Outside the initial namespace `/proc` also holds our own process, under
    # its PID and as `self`.
    me = {pid: [ours()], "self": [ours()]}
    fork = {pid: [ours()], "self": [ours()], pid + 1: [ours()]}
    under_pool = "free_delta", 1200
    for initial_ns, procs, others, vram, expected, label in (
        (True, {pid: (OUR_PASID, 1600)}, {}, "1536 MiB", ("kfd", 1600),
         "by PID"),
        (True, {pid: (OUR_PASID, 1536)}, {}, "1536 MiB", ("fdinfo", 1536),
         "not above"),
        (True, {host_pid: (OUR_PASID, 1600)}, {}, "1536 MiB", ("fdinfo", 1536),
         "no entry by PID: a PASID join would find a forked parent"),
        (True, {pid: (OUR_PASID, 1600)}, {}, None, ("kfd", 1600),
         "no fdinfo VRAM reading"),
        (True, {pid: (OUR_PASID, 8192)}, {}, "1536 MiB", ("fdinfo", 1536),
         "KFD at the GPU's total"),
        (True, {pid: (OUR_PASID, 900)}, {}, "800 MiB", under_pool,
         "both below the pool"),
        (True, {pid: (OUR_PASID, 1600)}, {}, "800 MiB", ("kfd", 1600),
         "fdinfo under the pool"),
        (False, {host_pid: (OUR_PASID, 1600)}, me, "1536 MiB", ("kfd", 1600),
         "by PASID"),
        (False, {pid: (1, 1600)}, me, "1536 MiB", ("fdinfo", 1536),
         "a PID-named entry outside the initial namespace"),
        (False, {host_pid: (OUR_PASID, 1600)}, fork, "1536 MiB",
         ("fdinfo", 1536), "a PASID a fork holds too"),
        (False, {host_pid: (OUR_PASID, 1600), host_pid + 1: (OUR_PASID, 1600)},
         me, "1536 MiB", ("fdinfo", 1536), "two entries with our PASID"),
        (False, {}, me, "1536 MiB", ("fdinfo", 1536), "no KFD entry"),
    ):
        cuda = FakeCuda()
        cuda.pci = (1, 0x03, 0x01)
        with rocm_host(
            tmp_path, monkeypatch, fdinfo_texts=[ours(vram)], cuda=cuda,
            kfd=kfd_tree(tmp_path, cuda.pci, procs),
            proc=proc_tree(tmp_path, initial_ns, others),
        ):
            report = _gpu_load_report(cuda, 1024, reserved_mb=1200)
        assert (report["base_method"], report["base_mb"]) == expected, label


# --- Unified GPUs: AMD APUs (docs/unified-memory-admission.md, backend B). ---

# A BC-250/Strix-Halo-shaped GPU.
APU_CARVEOUT_MIB = 512
APU_GTT_MIB = 64 * 1024


@contextmanager
def unified(ram_available_mb: int | None = 8 * 1024, bdf: str = "0000:03:00.0"):
    """The DP-5 signal set to a GPU address, with the RAM reading stubbed, for
    the duration of the block and not a line longer (several cases assert its
    absence right after asserting its presence). `0000:03:00.0` is what
    `FakeCuda`'s PCI fields render to. psutil is stubbed rather than read: a
    test whose expected numbers came from the machine it runs on asserts
    nothing."""
    real = memory._ram_bounds_bytes
    memory._ram_bounds_bytes = lambda root=None: (
        real(root)[0],
        None if ram_available_mb is None else ram_available_mb * MIB,
    )
    os.environ["PANOPTIKON_UNIFIED_GPU"] = bdf
    try:
        yield
    finally:
        del os.environ["PANOPTIKON_UNIFIED_GPU"]
        memory._ram_bounds_bytes = real


def test_the_amdgpu_tier_is_gtt_inclusive_on_a_unified_device(
    tmp_path, monkeypatch
) -> None:
    # An APU is budgeted against carve-out + GTT, clamped by the RAM the OS
    # says it could deliver, because that is where its allocations land once
    # the carve-out fills. The label still names the driver, not the formula.
    root = pci_root(tmp_path, {"0000:03:00.0": (APU_CARVEOUT_MIB * MIB, 256 * MIB)})
    write_gtt(root, "0000:03:00.0", APU_GTT_MIB * MIB, 4096 * MIB)
    total = APU_CARVEOUT_MIB + APU_GTT_MIB
    no_gtt = pci_root(tmp_path, {"0000:03:00.0": (APU_CARVEOUT_MIB * MIB, 0)})
    with isolated(fake_torch_module(FakeCuda(), hip="7.2.0")):
        for pci, ram_mb, expected, label in (
            (root, None, (256, 512), "no flag: today's VRAM-only arithmetic"),
            (root, 8 * 1024, (256 + 8 * 1024, total), "the RAM term binds"),
            (root, 100 * 1024, (256 + 60 * 1024, total), "the driver's GTT free"),
            (root, "none", (None, None), "every term is required"),
            (no_gtt, 8 * 1024, (None, None), "including the GTT counters"),
            (no_gtt, None, (512, 512), "and a dGPU acquires no such dependency"),
        ):
            if ram_mb is None:
                assert memory.amdgpu_free_total_mb(pci) == expected, label
                continue
            with unified(ram_available_mb=None if ram_mb == "none" else ram_mb):
                assert memory.amdgpu_free_total_mb(pci) == expected, label
    with rocm_host(tmp_path, monkeypatch, pci=root):
        with unified():
            sample = memory.device_memory_sample()
    assert sample["free_source"] == "amdgpu-sysfs", "the driver, not the formula"
    assert (sample["free_mb"], sample["total_mb"]) == (256 + 8 * 1024, total)
    assert (sample["gtt_free_mb"], sample["ram_available_mb"]) == (
        60 * 1024,
        8 * 1024,
    ), "and both terms of its GTT clamp"


def test_the_fdinfo_tier_counts_gtt_on_a_unified_device(tmp_path, monkeypatch) -> None:
    # On an APU our own allocations are VRAM + GTT, and a VRAM-only figure
    # would report a multi-gigabyte model as holding a few hundred MB. KFD's
    # counter is such a figure, so it is not read there.
    texts = [
        fdinfo("0000:03:00.0", 1, "256 MiB") + "drm-resident-gtt:\t2048 MiB\n",
        fdinfo("0000:03:00.0", 1, "256 MiB") + "drm-resident-gtt:\t2048 MiB\n",
        fdinfo("0000:03:00.0", 2, "128 MiB", key="drm-memory-vram")
        + "drm-memory-gtt:\t512 MiB\n",
        # A GPU we merely hold open: not ours to charge, either region.
        fdinfo("0000:0c:00.0", 3, "8192 MiB") + "drm-resident-gtt:\t8192 MiB\n",
    ]
    gpu = pci_root(tmp_path, {"0000:03:00.0": (APU_CARVEOUT_MIB * MIB, 256 * MIB)})
    write_gtt(gpu, "0000:03:00.0", APU_GTT_MIB * MIB, 4096 * MIB)
    carveout = FakeCuda(total_mb=APU_CARVEOUT_MIB)
    kfd = kfd_tree(tmp_path, carveout.pci, {os.getpid(): (OUR_PASID, 4096)})
    with rocm_host(
        tmp_path, monkeypatch, pci=gpu, fdinfo_texts=texts, cuda=carveout,
        kfd=kfd, proc=proc_tree(tmp_path, True, {}),
    ):
        assert memory.fdinfo_own_vram_mb() == 384, "VRAM alone without the flag"
        assert memory.kfd_own_vram_mb() == 4096
        with unified():
            assert memory.fdinfo_own_vram_mb() == 384 + 2560
            report = _gpu_load_report(carveout, 2048, reserved_mb=2400)
    assert (report["base_method"], report["base_mb"]) == ("fdinfo", 384 + 2560), report


def test_the_fdinfo_upper_bound_follows_the_unified_total(tmp_path, monkeypatch) -> None:
    # The bound is kept on a unified-memory device with the right comparand:
    # HIP may report an APU's `total_memory` as the carve-out alone, which any
    # GTT-inclusive footprint worth measuring exceeds. It must not depend on
    # psutil either, or a missing dependency would over-report a footprint.
    small_gtt_mib = 2048
    gpu = pci_root(tmp_path, {"0000:03:00.0": (APU_CARVEOUT_MIB * MIB, 0)})
    write_gtt(gpu, "0000:03:00.0", small_gtt_mib * MIB, 0)
    over = [fdinfo("0000:03:00.0", 1, "1024 MiB") + "drm-resident-gtt:\t3072 MiB\n"]
    under = [fdinfo("0000:03:00.0", 1, "1024 MiB") + "drm-resident-gtt:\t1024 MiB\n"]

    def base(texts, ram_available_mb=8 * 1024):
        cuda = FakeCuda(total_mb=APU_CARVEOUT_MIB)
        with rocm_host(tmp_path, monkeypatch, pci=gpu, fdinfo_texts=texts, cuda=cuda):
            with unified(ram_available_mb=ram_available_mb):
                report = _gpu_load_report(cuda, 1024, reserved_mb=1200)
                total = memory.amdgpu_device_total_mb()
        return (report["base_method"], report.get("base_mb"), total)

    assert base(over)[0] != "fdinfo", "4 GiB on a 512 MiB + 2 GiB GPU"
    assert base(over, ram_available_mb=None)[0] != "fdinfo", "and without psutil"
    assert base(under) == ("fdinfo", 2048, APU_CARVEOUT_MIB + small_gtt_mib)


# --- The pinned-but-invisible tripwire (docs/rocm-batch-calibration-parity.md). ---


def test_the_pin_tripwire_fires_only_on_our_own_placement(monkeypatch) -> None:
    # Pinned + zero enumerated devices = a load failure with an actionable
    # message, because the alternative is a silent CPU fallback priced against
    # a GPU. Everything it cannot positively call wrong answers None.
    with isolated(fake_torch_module(FakeCuda(device_count=0), hip="7.2.0")):
        monkeypatch.setenv("PANOPTIKON_DEVICE_PIN", "1")
        problem = memory.pinned_device_missing()
    assert problem is not None
    assert "'1'" in problem, "it names the pin the orchestrator wrote"
    assert "HSA_OVERRIDE_GFX_VERSION" in problem and "CPU" in problem
    with isolated(fake_torch_module(FakeCuda(), hip="7.2.0")):
        monkeypatch.setenv("PANOPTIKON_DEVICE_PIN", "0")
        assert memory.pinned_device_missing() is None, "the device is there"
    with isolated(fake_torch_module(FakeCuda(device_count=0), hip="7.2.0")):
        monkeypatch.delenv("PANOPTIKON_DEVICE_PIN", raising=False)
        assert memory.pinned_device_missing() is None, "nothing was pinned"
        monkeypatch.setenv("PANOPTIKON_DEVICE_PIN", " ")
        assert memory.pinned_device_missing() is None, "blank is not a pin"
        # An operator hiding every device is NOT our placement, and the
        # visibility variables alone cannot tell the two apart.
        monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "-1")
        monkeypatch.setenv("HIP_VISIBLE_DEVICES", "2")
        assert memory.pinned_device_missing() is None, "ambient, not ours"
        monkeypatch.setenv("PANOPTIKON_DEVICE_PIN", "2")
        assert memory.pinned_device_missing() is not None, "ours"
    # No torch at all, and a CPU-only wheel that never enumerated a device to
    # lose, are silent; the same build reporting a CUDA version is the fault.
    cpu_build = fake_torch_module(FakeCuda(device_count=0))
    cpu_build.version = SimpleNamespace(cuda=None, hip=None)
    for module, fires in (
        (None, False),
        (cpu_build, False),
        (fake_torch_module(FakeCuda(device_count=0)), True),
    ):
        with isolated(module):
            monkeypatch.setenv("PANOPTIKON_DEVICE_PIN", "GPU-1a2b")
            assert (memory.pinned_device_missing() is not None) is fires


@pytest.mark.parametrize("problem", [None, "pinned to a device torch lacks"])
def test_after_load_checks_the_pin_then_prices_then_checks_gqa(
    monkeypatch, problem
) -> None:
    # The worker's and the ceiling probe's step after `load()`: a pin problem
    # raises before the load is priced, and the GQA check's test call comes
    # after the pricing.
    events: list[str] = []
    monkeypatch.setattr(
        memory, "pinned_device_missing", lambda: events.append("pin") or problem
    )
    monkeypatch.setattr(
        sdpa,
        "expand_kv_heads_without_fused_gqa",
        lambda: events.append("gqa") or {"float32": sdpa.EXPANDED},
    )

    def price() -> dict:
        events.append("price")
        return {"base_mb": 512}

    if problem is None:
        record = {"float32": sdpa.EXPANDED}
        assert memory.after_load(price) == ({"base_mb": 512}, record)
        assert events == ["pin", "price", "gqa"]
    else:
        with pytest.raises(RuntimeError):
            memory.after_load(price)
        assert events == ["pin"]


def test_the_unified_signal_is_an_address_the_worker_verifies(
    tmp_path, monkeypatch
) -> None:
    # The orchestrator names the *GPU* it believes this replica is pinned to,
    # and the worker counts GTT only when that address is the one it resolved
    # for itself: a wrong belief prices one GPU's memory as another's.
    with rocm_host(tmp_path, monkeypatch):  # FakeCuda sits at 0000:03:00.0
        assert memory._identity_bdf() == "0000:03:00.0"
        for value, expected in (
            ("0000:03:00.0", True),
            ("0000:03:00.0 ".upper(), True),  # case and spacing must not matter
            ("0000:0c:00.0", False),  # the replica landed elsewhere
            ("1", False),  # a bare flag is not an address
            ("", False),
            ("0000:03:00", False),  # not a whole address
        ):
            with mock.patch.dict(
                os.environ, {"PANOPTIKON_UNIFIED_GPU": value}, clear=False
            ):
                assert memory.unified_gpu() is expected, value
                regions = ("vram", "gtt") if expected else ("vram",)
                assert memory._memory_regions() == regions, value
        assert memory.unified_gpu() is False, "absent is the default everywhere"
    # With no identity yet — the pre-load reading — the answer is discrete.
    with isolated():
        with mock.patch.dict(
            os.environ, {"PANOPTIKON_UNIFIED_GPU": "0000:03:00.0"}, clear=False
        ):
            assert memory.unified_gpu() is False
    # And a worker that landed on another GPU keeps the discrete currency.
    root = pci_root(tmp_path, {"0000:03:00.0": (APU_CARVEOUT_MIB * MIB, 256 * MIB)})
    write_gtt(root, "0000:03:00.0", APU_GTT_MIB * MIB, 4096 * MIB)
    with isolated(fake_torch_module(FakeCuda(), hip="7.2.0")):
        with unified(bdf="0000:0c:00.0"):
            assert memory.amdgpu_free_total_mb(root) == (256, 512)


def test_nvml_is_refused_outright_on_a_rocm_worker(tmp_path, monkeypatch) -> None:
    # NVML is not merely *unavailable* on a ROCm worker, it is refused.
    gpu = {"0000:03:00.0": (24_576 * MIB, 1024 * MIB)}
    texts = [fdinfo("0000:03:00.0", 1, "1536 MiB")]
    with rocm_host(
        tmp_path, monkeypatch, pci=pci_root(tmp_path, gpu), fdinfo_texts=texts
    ) as cuda:
        proc = SimpleNamespace(pid=os.getpid(), usedGpuMemory=3000 * MIB)
        with with_nvml(fake_pynvml_for(cuda, [proc])):
            assert memory._nvml() is None, "torch.version.hip is set"
            assert memory._nvml_own_process_mb() is None
            assert memory.free_total_mb() == (23_552, 24_576, "amdgpu-sysfs")
            report = _gpu_load_report(cuda, 1024, reserved_mb=1200)
    assert (report["base_method"], report["base_mb"]) == ("fdinfo", 1536), report

    # The pre-torch-import half of the gate, which is what answers for the
    # FIRST reading of a worker's life.
    with isolated():
        with with_nvml(fake_pynvml_for(FakeCuda(), [])):
            assert memory._nvml() is not None, "no signal either way yet"
            for value, refused in (("1", True), (" , ", False)):
                with mock.patch.dict(
                    os.environ, {"HIP_VISIBLE_DEVICES": value}, clear=False
                ):
                    assert (memory._nvml() is None) is refused, value


def test_the_fdinfo_reading_is_bounded_below_and_above(
    tmp_path, monkeypatch, caplog
) -> None:
    # fdinfo's KFD/compute figures are VM-walk-based and need a recent kernel,
    # so a reading materially below our own allocator pool is an under-report,
    # not a measurement — phantom headroom is the error the ledger cannot
    # absorb. A reading at or above the GPU's capacity is the mirror case.
    slack = memory.FDINFO_UNDERREPORT_SLACK_MB
    total = 8192  # `FakeCuda`'s GPU, i.e. what `gpu_total_mb` reports

    def base_method(vram_mb: int, pool: int = 4096, loads: int = 1) -> str:
        texts = [fdinfo("0000:03:00.0", 1, f"{vram_mb} MiB")]
        with rocm_host(tmp_path, monkeypatch, fdinfo_texts=texts) as cuda:
            for _ in range(loads):
                report = _gpu_load_report(cuda, pool, reserved_mb=pool)
        return report["base_method"]

    for vram, pool, loads, expected, label in (
        (4096 - slack, 4096, 1, "fdinfo", "exactly at the floor"),
        (4096 - slack - 1, 4096, 1, "free_delta", "one MiB below it"),
        (4096 + 500, 4096, 1, "fdinfo", "above the pool is the ordinary case"),
        (total, 1024, 1, "free_delta", "exactly the GPU's capacity"),
        (total - 1, 1024, 1, "fdinfo", "one MiB under it is a real reading"),
        # The comparand is the ABSOLUTE post-load pool, not the window delta:
        # a windowed one would pass an under-report on every reload.
        (4000, 3000, 2, "free_delta",
         "an under-report against the pool by then"),
    ):
        assert base_method(vram, pool, loads) == expected, label
    # Each rejection is an INFO line, once per worker, naming the source.
    with caplog.at_level(logging.INFO, logger="inferio_worker.memory"):
        base_method(900, 3000, 2)
        base_method(total, 1024, 2)
    rejections = (("fdinfo", 900), ("fdinfo", total))
    rejected = [r for r in caplog.records if r.args[:2] in rejections]
    assert [r.levelno for r in rejected] == [logging.INFO, logging.INFO]


def test_the_amdgpu_tiers_never_initialize_cuda_and_never_raise(
    tmp_path, monkeypatch
) -> None:
    # Both tiers need this worker's GPU address, which comes from
    # `get_device_properties` — a call that would create the context.
    calls: list[str] = []

    class Tripwire(FakeCuda):
        def __init__(self):
            super().__init__(initialized=False)

        def get_device_properties(self, index):
            calls.append("get_device_properties")
            raise AssertionError("this would initialize CUDA")

        mem_get_info = get_device_properties

    pci = pci_root(tmp_path, {"0000:03:00.0": (24_576 * MIB, 1024 * MIB)})
    texts = [fdinfo("0000:03:00.0", 1, "1536 MiB")]
    hostile = tmp_path / "hostile"  # a GPU "directory" that is really a file
    hostile.mkdir()
    Path(memory._pci_device_dir(str(hostile), "0000:03:00.0")).write_text("x")
    with rocm_host(tmp_path, monkeypatch, pci=pci, fdinfo_texts=texts, cuda=Tripwire()):
        assert memory.amdgpu_free_total_mb() == (None, None)
        assert memory.fdinfo_own_vram_mb() is None
        assert memory.free_total_mb() == (None, None, None)
        assert memory.device_memory_sample() is None
    assert calls == [], calls
    with rocm_host(tmp_path, monkeypatch, pci=str(hostile)):
        assert memory.amdgpu_free_total_mb() == (None, None)


def test_the_gpu_address_is_re_resolved_until_it_is_known(
    tmp_path, monkeypatch
) -> None:
    # The FIRST reading of a worker's life is taken in `begin_load`, before the
    # impl has touched torch.
    pci = pci_root(tmp_path, {"0000:03:00.0": (24_576 * MIB, 1024 * MIB)})
    cuda = FakeCuda(initialized=False)
    with rocm_host(tmp_path, monkeypatch, pci=pci, cuda=cuda):
        assert memory.amdgpu_free_total_mb() == (None, None)
        assert memory._bdf_state["bdf"] is None, "a failure is not remembered"
        cuda.initialized = True
        assert memory.amdgpu_free_total_mb() == (23_552, 24_576)
        assert memory._bdf_state["bdf"] == "0000:03:00.0", "a success is"
    # The colon-to-dash swap is a Windows FIXTURE affordance only (a colon in a
    # path component opens an NTFS alternate data stream).
    monkeypatch.setattr(os, "name", "posix")
    assert memory._pci_device_dir("/sys", "0000:03:00.0").endswith("0000:03:00.0")
    monkeypatch.setattr(os, "name", "nt")
    assert memory._pci_device_dir("C:/f", "0000:03:00.0").endswith("0000-03-00.0")


# --- MPS (Apple Silicon): a unified-memory device ---


class FakeMpsAllocator:
    """Just enough of `torch.mps`, deliberately *without* peak/reset APIs
    because torch.mps has none."""

    def __init__(self, recommended_mb: int = 96 * 1024) -> None:
        self.recommended = recommended_mb * MIB
        self.driver = 0
        self.allocated = 0
        self.empty_cache_calls = 0

    def recommended_max_memory(self) -> int:
        return self.recommended

    def driver_allocated_memory(self) -> int:
        return self.driver

    def current_allocated_memory(self) -> int:
        return self.allocated

    def empty_cache(self) -> None:
        self.empty_cache_calls += 1
        self.driver = self.allocated

    # Test helper: pretend a load or a batch allocated `mb`.
    def allocate(self, mb: int, driver_mb: int | None = None) -> None:
        self.allocated += mb * MIB
        self.driver += (driver_mb if driver_mb is not None else mb) * MIB

    # Test helper: a batch's transients released. The pool keeps them, which is
    # what a caching allocator is for.
    def free(self, mb: int) -> None:
        self.allocated -= mb * MIB


def fake_mps_torch_module(mps: object | None, available: bool = True) -> SimpleNamespace:
    """A torch stand-in for an Apple Silicon host: a Metal backend, and no
    `torch.cuda` at all (reading it raises `AttributeError`, which every
    guarded reader here has to survive)."""
    module = SimpleNamespace(
        backends=SimpleNamespace(mps=SimpleNamespace(is_available=lambda: available)),
        dtype=FakeDtype,
        version=SimpleNamespace(hip=None, cuda=None),
        __version__="2.7.1",
    )
    if mps is not None:
        module.mps = mps
    return module


@contextmanager
def mps_host(
    available_mb: int,
    mps: FakeMpsAllocator | None = None,
    ram_mb: int = 128 * 1024,
    pressure: int = 1,
    paging: bool = False,
):
    """An MPS worker whose kernel counters leave `available_mb` of RAM: the
    machine holds the rest as anonymous pages. psutil is mocked too, and to a
    *different* figure, because nothing on this path may read it."""
    mps = mps if mps is not None else FakeMpsAllocator()
    counters = (
        ram_mb * MIB,
        0,
        0,
        max(0, ram_mb - available_mb) * MIB,
        pressure,
        0,
        0,
    )
    memory_info = SimpleNamespace(total=ram_mb * MIB, available=7 * MIB)
    with isolated(fake_mps_torch_module(mps)), mac_counters(counters, paging):
        with mock.patch("psutil.virtual_memory", return_value=memory_info):
            yield mps


@contextmanager
def mac_counters(counters: tuple[int, ...], paging: bool = False):
    """macOS kernel counters, and whether the kernel counts as paging."""
    with mock.patch.object(memory, "_mac_memory_counters", return_value=counters):
        with mock.patch.object(memory, "_mac_paging", return_value=paging):
            yield


def test_the_mps_sample_reports_the_pool_and_ram_clamped_free() -> None:
    # The unified reading: the pool from Metal, the free figure from the OS's
    # RAM statistics clamped by the recommended-max, and the RAM domain that
    # clamp was applied in beside it.
    with mps_host(available_mb=40 * 1024) as mps:
        mps.allocate(1024, driver_mb=1200)
        assert memory.device_memory_sample() == {
            "free_mb": 40 * 1024,
            "total_mb": 96 * 1024,
            "free_source": "mps",
            "reserved_mb": 1200,
            "allocated_mb": 1024,
            "ram_total_mb": 128 * 1024,
            "ram_available_mb": 40 * 1024,
        }
    for available, free in ((120 * 1024, 96 * 1024), (3 * 1024, 3 * 1024)):
        with mps_host(available_mb=available):
            assert memory.free_total_mb() == (free, 96 * 1024, "mps")


def test_the_mps_sample_states_the_ram_domain_its_free_reading_is_clipped_from(
) -> None:
    """`total_mb` is `recommended_max_memory()` while `free_mb` is `available`
    out of `hw.memsize`, clipped to that total. An orchestrator differencing
    the two loses `memsize - total` — 32 GiB here, about 20 GiB on an M3 Max —
    so the unclipped pair travels with it.
    """
    with mps_host(available_mb=120 * 1024):
        sample = memory.device_memory_sample()
        assert (sample["free_mb"], sample["total_mb"]) == (96 * 1024, 96 * 1024)
        assert memory.mps_ram_basis_mb() == (128 * 1024, 120 * 1024)
        # 8 GiB of the machine is taken, and only the RAM pair can say so:
        # `total - free` is 0.
        assert sample["ram_total_mb"] - sample["ram_available_mb"] == 8 * 1024
        # And every per-batch frame states the same pair, from its own single
        # counter read: without it the host prices a per-batch reading down the
        # no-basis fallback, `memsize - recommended_max` away from this one.
        batch = memory.measure_batch(
            memory.begin_batch(),
            items=1,
            free_mb=96 * 1024,
            free_source="mps",
            ram_mb=memory.mps_ram_basis_mb(),
        )
        assert (batch["ram_total_mb"], batch["ram_available_mb"]) == (
            128 * 1024,
            120 * 1024,
        )


def test_the_mps_clamp_credits_the_pool_the_batch_would_reuse() -> None:
    """On MPS the free reading is RAM available, which excludes the pool
    `driver_allocated_memory()` holds — tens of GiB on an M3 Max, where an
    uncredited clamp shrinks nearly every batch, scatters the fit and leaves
    the plateau knee unlearnable.
    """
    with mps_host(available_mb=12_000) as mps:
        mps.allocate(2560)  # the weights
        mps.allocate(0, driver_mb=30_000)  # the pool earlier windows grew
        assert memory.releasable_pool_mb() == 30_000
        assert memory.free_total_mb()[0] == 12_000
        live = packing.clamp_to_live_memory(64, 40_000)
        assert (live.units, live.clamped) == (64, None), "12 000 free + 30 000"
        past = packing.clamp_to_live_memory(64, 84_000)
        assert past.units == 32, "42 000 of 84 000, not 12 000"
        assert past.clamped == {"from_units": 64, "to_units": 32, "free_mb": 12_000}


def test_mps_base_is_the_driver_allocation_at_load_end() -> None:
    # `driver_allocated_memory()` is per-process by construction (each process
    # owns its Metal heap), and it is also the only pool a trim can release.
    with mps_host(available_mb=40 * 1024) as mps:
        before = memory.begin_load()
        mps.allocate(2048, driver_mb=2560)
        report = memory.finish_load(before, object())
        assert memory.empty_cache() is True
        assert mps.empty_cache_calls == 1
        assert memory.pool_stats_mb() == (2048, 2048), "only the slack went back"
    assert (report["base_mb"], report["base_method"]) == (2560, "mps")
    assert report["reserved_at_load_mb"] == 2560
    assert report["allocated_at_load_mb"] == 2048, "the weights, not the pool"
    assert report["gpu_total_mb"] == 96 * 1024, "the authoritative total"
    assert report["memory"]["free_source"] == "mps"
    assert "gpu_uuid" not in report, "Apple Silicon has one device and no UUID"
    assert "gpu_bdf" not in report, "and no PCI address"


def test_an_mps_batch_reports_the_pool_and_the_allocated_peak_apart() -> None:
    # Two counters, two figures: the pool is what the process holds, the
    # allocated peak is what this batch held, and the fit is on the second.
    with mps_host(available_mb=40 * 1024) as mps:
        mps.allocate(1000, driver_mb=1000)
        state = memory.begin_batch()
        mps.allocate(500, driver_mb=800)
        payload = memory.finish_batch(state, items=4)
    batch = payload["measurements"][0]
    assert batch["reserved_before_mb"] == 1000
    assert batch["peak_reserved_mb"] == 1800
    assert batch["allocated_before_mb"] == 1000
    assert batch["peak_allocated_mb"] == 1500, "the fit basis is the allocation"


def available_mb(
    ram_mb: int,
    wired_mb: int,
    compressed_mb: int,
    anonymous_mb: int,
    pressure: int = 1,
    paging: bool = False,
    file_backed_mb: int = 0,
) -> int:
    """`mac_available_bytes` over one set of counters, in MiB."""
    counters = (
        *(value * MIB for value in (ram_mb, wired_mb, compressed_mb, anonymous_mb)),
        pressure,
        0,
        file_backed_mb * MIB,
    )
    with mac_counters(counters, paging):
        available = memory.mac_available_bytes()
    assert available is not None
    return available // MIB


def test_the_mac_reading_ignores_the_queue_a_held_page_ages_onto() -> None:
    """Recorded on an M3 Max: a hog held 61 440 MiB for 167.5 s and released
    nothing, while psutil's `available` (≈ free + inactive) rose 11 888 MiB —
    4.2 GiB a minute of memory that was never freed. Free stayed flat at
    47 000 MiB and speculative at 1 252, the rise all on the inactive queue;
    the counters this formula reads did not move."""
    recorded = [73_909, 75_072, 76_334, 76_832, 79_072, 81_464, 82_038, 83_560, 85_797]
    free_mb, speculative_mb = 47_000, 1_252
    assert recorded[0] - free_mb - speculative_mb == 25_657, "first inactive figure"
    old = [sample - speculative_mb for sample in recorded]  # free + inactive
    assert old[-1] - old[0] == 11_888, "what the old reading handed back"
    # Ageing moves pages between the active and inactive queues; the hog's
    # 61 440 MiB are anonymous on both, so the anonymous term is flat.
    new = [available_mb(131_072, 3_000, 2_325, 71_500) for _ in recorded]
    assert new == [54_247] * len(recorded), "nothing was released, nothing freed"


def test_the_mac_reading_falls_with_this_processs_own_allocation() -> None:
    """Recorded on an M3 Max: one process allocating 4 → 24 GiB on MPS.
    Metal's buffers are wired, so this formula follows the process's own
    allocation down within 5 % — while psutil's
    `available`, which the worker used to report, froze at one figure."""
    # (GiB allocated, wired_mb, compressor_mb, psutil's available_mb)
    recorded = [
        (0, 2_997, 372, 115_482),
        (4, 7_276, 372, 111_195),
        (8, 11_377, 372, 111_196),
        (12, 15_477, 372, 111_196),
        (16, 19_577, 372, 111_196),
        (20, 23_677, 372, 111_196),
        (24, 27_777, 372, 111_196),
    ]
    # Not recorded per row, and it did not move: `inactive` is identical on all
    # seven rows and `free` falls one-for-one with `wired`.
    anonymous_mb = 17_000
    baseline = available_mb(131_072, recorded[0][1], recorded[0][2], anonymous_mb)
    for allocated_gib, wired_mb, compressor_mb, psutil_mb in recorded:
        taken = baseline - available_mb(131_072, wired_mb, compressor_mb, anonymous_mb)
        allocated_mb = allocated_gib * 1024
        assert allocated_mb <= taken <= allocated_mb + allocated_mb // 20, taken
        if allocated_gib >= 8:
            assert psutil_mb == 111_196, "the reading that stopped moving"


def test_nothing_is_available_while_the_mac_pages_under_pressure() -> None:
    """Nothing at critical (4), or at warning (2) while it is paging. Warning
    without paging takes the ~9 GiB of file cache macOS kept out of the
    formula's 9 963 MiB."""
    for level, paging, expected in [
        (1, False, 9_963),
        (1, True, 9_963),
        (2, False, 963),
        (2, True, 0),
        (3, False, 963),
        (3, True, 0),
        (4, False, 0),
        (4, True, 0),
    ]:
        available = available_mb(
            131_072, 5_189, 55_599, 60_321, level, paging, file_backed_mb=9_000
        )
        assert available == expected, (level, paging)


NO_SWAPOUTS_SEEN = dict.fromkeys(("count", "read_at", "rose_after", "since"))


def paging_at(seconds: float, swapouts: int) -> bool:
    """`_mac_paging` read `seconds` into a fake clock."""
    return memory._mac_paging(swapouts, 1000.0 + seconds)


def test_paging_is_a_rise_within_the_window_or_after_a_batch_started() -> None:
    """A rise is dated by the earlier reading of the pair that saw it. Paging
    is a rise within `MAC_PAGING_SECONDS` before now, or one after the
    reading the window's previous batch started from, however long that
    batch ran. Mirrors `mps.rs`."""
    with mock.patch.dict(memory._swapouts, NO_SWAPOUTS_SEEN):
        # Two 90 s batches while the counter rises through both.
        assert not paging_at(0, 500), "one reading cannot tell"
        memory.count_paging_from_last_reading(True)
        assert paging_at(90, 900), "rose after batch 1 started"
        memory.count_paging_from_last_reading(False)
        assert not paging_at(90, 900), "without it the rise is dated 90 s ago"
        memory.count_paging_from_last_reading(True)
        assert paging_at(180, 1300), "rose after batch 2 started"
        memory.count_paging_from_last_reading(True)
        paging_at(181, 100)
        assert not paging_at(200, 100), "a counter that fell did not rise"
    with mock.patch.dict(memory._swapouts, NO_SWAPOUTS_SEEN):
        # A burst 20-24 s into a 45 s batch.
        paging_at(0, 500)
        memory.count_paging_from_last_reading(True)
        assert paging_at(45, 504), "rose after the batch started"
        memory.count_paging_from_last_reading(False)
        assert not paging_at(45, 504), "without it the rise is dated 45 s ago"
        assert paging_at(55, 505), "a rise dated exactly 10 s ago is paging"


def test_a_windows_first_reading_counts_only_a_recent_rise() -> None:
    """No batch of the window comes before its first reading, so a rise
    counts there only within `MAC_PAGING_SECONDS`. One at the end of a 120 s
    idle wait is dated at the reading before the wait. A rise 50 s before a
    job is never paging for it."""
    with mock.patch.dict(memory._swapouts, NO_SWAPOUTS_SEEN):
        paging_at(0, 500)
        assert not paging_at(120, 600), "dated at the reading 120 s before"
    with mock.patch.dict(memory._swapouts, NO_SWAPOUTS_SEEN):
        paging_at(0, 500)
        assert not paging_at(55, 600), "dated 55 s before, outside the window"
        memory.count_paging_from_last_reading(True)
        assert not paging_at(65, 600), "the rise came before batch 1 started"


def test_the_swap_out_counter_is_followed_at_every_pressure_level() -> None:
    """A reading at normal is the one the next is compared with, so paging
    that starts as the level turns to warning is seen at once."""
    def available(seconds: int, level: int, swapouts: int) -> int | None:
        counters = (128 * 1024 * MIB, 0, 0, 88 * 1024 * MIB, level, swapouts, 0)
        with mock.patch.object(memory, "_mac_memory_counters", return_value=counters):
            with mock.patch("time.monotonic", return_value=1000.0 + seconds):
                return memory.mac_available_bytes()

    with mock.patch.dict(memory._swapouts, NO_SWAPOUTS_SEEN):
        assert available(0, 1, 500) == 40 * 1024 * MIB
        assert available(5, 2, 700) == 0


def test_the_vm_statistics_fields_are_read_at_their_positions() -> None:
    # wire_count, compressor_page_count, internal_page_count, swapouts and
    # external_page_count: each value is its own 1-based position in
    # `vm_statistics64_data_t` (<mach/vm_statistics.h>).
    raw = struct.pack("@4I9Q2I4Q4IQ", *range(1, 25))
    assert memory._vm_statistics(raw) == (4, 20, 23, 19, 22)


@pytest.mark.skipif(sys.platform != "darwin", reason="vm_stat is macOS's")
def test_the_mac_counters_match_vm_stat() -> None:
    def vm_stat() -> tuple[int, int, int, int, int]:
        """Swap-outs since boot, then the wired, compressed and anonymous
        memory and the file cache in bytes."""
        out = subprocess.run(
            ["vm_stat"], capture_output=True, text=True, check=True
        ).stdout

        def count(label: str) -> int:
            return int(re.search(label + r"\s+(\d+)", out).group(1))

        page = count("page size of")
        return (
            count("Swapouts:"),
            count("Pages wired down:") * page,
            count("Pages occupied by compressor:") * page,
            count("Anonymous pages:") * page,
            count("File-backed pages:") * page,
        )

    before, wired, compressed, anonymous, file_cache = vm_stat()
    counters = memory._mac_memory_counters()
    after, *_ = vm_stat()
    assert counters is not None
    # Each figure moves between the two reads; the compressor may hold
    # little or nothing.
    assert wired / 2 <= counters[1] <= wired * 2
    assert compressed / 2 - 64 * MIB <= counters[2]
    assert counters[2] <= compressed * 2 + 64 * MIB
    assert anonymous / 2 <= counters[3] <= anonymous * 2
    assert file_cache / 2 <= counters[6] <= file_cache * 2
    if before == 0:
        pytest.skip("no swap-outs since boot to compare")
    assert before <= counters[5] <= after


def test_an_unreadable_pressure_level_counts_as_normal() -> None:
    for read, level in [(None, 1), (0, 1), (1, 1), (2, 2), (4, 4)]:
        with mock.patch.object(memory, "_sysctl_u32", return_value=read):
            assert memory._mac_pressure_level() == level


def test_while_the_mac_pages_an_mps_batch_fits_the_pool_it_holds() -> None:
    """Nothing is free beyond this process's own pool, so the live clamp cuts
    a batch to what that pool can hold. At warning without paging the reading
    stands, as the fake host has no file cache, and the batch keeps its
    size."""
    with mps_host(available_mb=40 * 1024, pressure=2, paging=True) as mps:
        mps.allocate(1000, driver_mb=3000)
        reading = memory.free_total_reading()
        assert (reading.free_mb, reading.ram_available_mb) == (0, 0)
        live = packing.clamp_to_live_memory(64, 4000)
        assert live.units == 32, "2000 MiB of pool buys half a 4000 MiB grant"
    with mps_host(available_mb=40 * 1024, pressure=2) as mps:
        mps.allocate(1000, driver_mb=3000)
        assert memory.free_total_reading().free_mb == 40 * 1024
        assert packing.clamp_to_live_memory(64, 4000).units == 64


def test_while_the_mac_pages_a_cpu_worker_on_it_has_nothing_free() -> None:
    """A CPU replica draws from the same RAM as Metal, so the same reading."""
    counters = (128 * 1024 * MIB, 0, 0, 88 * 1024 * MIB, 4, 0, 0)
    memory_info = SimpleNamespace(total=128 * 1024 * MIB, available=40 * 1024 * MIB)
    with mac_counters(counters):
        with mock.patch("psutil.virtual_memory", return_value=memory_info):
            assert memory.ram_free_total_mb()[0] == 0


def test_the_mps_oom_figure_is_what_the_allocator_had_left() -> None:
    """The ceiling refused the batch, so the ceiling is the comparand.
    The recorded failure was a 5.38 GiB ceiling on a device whose total is
    110 100 MiB, and it reported 103 918 MiB free — which contradicts any
    grant the host could have made."""
    allocator = FakeMpsAllocator(recommended_mb=110_100)
    allocator.allocate(4_454, driver_mb=4_911)  # "MPS allocated" plus "other"
    with mps_host(available_mb=103_918, mps=allocator):
        assert memory.free_total_mb()[0] == 103_918, "the device is not short of RAM"
        with mock.patch.dict(os.environ, {memory.MPS_WATERMARK_ENV_VAR: "0.05"}):
            assert memory.mps_headroom_mb() == 594, "5 505 MiB of ceiling, 4 911 used"
            assert memory.free_at_failure_mb() == 594
        # The watermark the spawner pins, and the ratio torch reads as "no
        # ceiling at all", which leaves the host nothing to weigh.
        assert memory.free_at_failure_mb() == 110_100 - 4_911
        with mock.patch.dict(os.environ, {memory.MPS_WATERMARK_ENV_VAR: "0.0"}):
            assert memory.mps_headroom_mb() is None
            assert memory.free_at_failure_mb() == 103_918


def test_both_mps_peaks_are_sampled_while_the_batch_runs() -> None:
    """MPS has no peak counter, and both readings taken afterwards
    under-state the batch — the pool because the allocator collects near its
    ceiling, the allocation because the transients are gone by then."""
    with mps_host(available_mb=40 * 1024) as mps:
        mps.allocate(1000, driver_mb=1000)
        state = memory.begin_batch()
        mps.allocate(2000, driver_mb=19_064)  # the batch, at its widest
        sampler = state["mps_sampler"]
        assert sampler is not None
        sampler.observe()  # what the 20 ms thread does, without waiting for it
        mps.free(2000)  # the batch's transients, released before it replies
        mps.empty_cache()  # the allocator collecting near its ceiling
        payload = memory.finish_batch(state, items=4)
    batch = payload["measurements"][0]
    assert batch["peak_reserved_mb"] == 20_064, "the in-batch pool maximum"
    assert batch["peak_allocated_mb"] == 3000, "the live tensors at their widest"
    assert state.get("mps_sampler") is None, "the thread is stopped, once"


def test_a_warm_mps_batch_reports_the_pool_it_left_not_the_peak_it_touched() -> None:
    """The in-batch maximum is above the post-batch reading by construction, so
    comparing it against `reserved_before_mb` marks **every** MPS batch
    pool-growing, and the host's knee ring fills with them.
    `reserved_after_mb` is the reading that answers "did this
    batch grow the pool", and it is the same figure on CUDA.
    """
    with mps_host(available_mb=40 * 1024) as mps:
        mps.allocate(1000, driver_mb=1000)  # the pool this batch runs inside
        state = memory.begin_batch()
        mps.allocate(2000, driver_mb=19_064)  # the batch, at its widest
        state["mps_sampler"].observe()
        mps.free(2000)
        mps.empty_cache()  # the allocator collecting near its ceiling
        batch = memory.measure_batch(state, items=4, units=4)
    assert batch["peak_reserved_mb"] == 20_064, "still the fit's own reading"
    assert (batch["reserved_before_mb"], batch["reserved_after_mb"]) == (1000, 1000)


def test_a_deep_mps_window_does_not_ratchet_the_next_batchs_fit_sample() -> None:
    """`driver_allocated_memory()` never falls, so a fit
    sampled from the pool measures the pool once a window has been deep. The
    252-unit window below left a pool of 50 331 MiB, and the 64-unit batch
    after it reported `sample_delta_mb` **47 771** — the pool, not itself.
    """
    at_load, deep_units, shallow_units = 2560, 252, 64
    with mps_host(available_mb=110 * 1024) as mps:
        mps.allocate(at_load)
        report = memory.finish_load(memory.begin_load(), object())
        deep_state = memory.begin_batch()
        mps.allocate(47_771, driver_mb=47_771)  # 252 units of live tensors
        deep_state["mps_sampler"].observe()
        mps.free(47_771)  # released; the pool keeps every page
        deep = memory.measure_batch(deep_state, items=252, units=deep_units)
        shallow_state = memory.begin_batch()
        mps.allocate(12_132, driver_mb=0)  # 64 units, entirely out of the pool
        shallow_state["mps_sampler"].observe()
        mps.free(12_132)
        shallow = memory.measure_batch(shallow_state, items=64, units=shallow_units)
    base = report["allocated_at_load_mb"]
    assert base == at_load
    assert deep["peak_reserved_mb"] == shallow["peak_reserved_mb"] == 50_331
    deep_delta = deep["peak_allocated_mb"] - base
    shallow_delta = shallow["peak_allocated_mb"] - base
    assert (deep_delta, shallow_delta) == (47_771, 12_132)
    priced = shallow_delta / deep_delta * deep_units
    assert round(priced) == shallow_units, "the second sample is its own 64 units"


def test_the_mps_tier_survives_a_torch_without_it() -> None:
    # Every reader is getattr-guarded.
    for module in (
        fake_mps_torch_module(None),  # backends.mps says yes, torch.mps absent
        fake_mps_torch_module(FakeMpsAllocator(), available=False),
        SimpleNamespace(__version__="2.7.1"),  # no backends at all
    ):
        with isolated(module):
            assert memory.device_memory_sample() is None
            assert memory.free_total_mb() == (None, None, None)
            assert memory.pool_stats_mb() == (None, None)
            assert memory.empty_cache() is False
            assert memory.gpu_total_mb() is None
            assert memory.finish_load(memory.begin_load(), object()) == {
                "torch_version": "2.7.1"
            }


# --- CPU-only hosts: host RAM as the memory currency ---


class FakeRam:
    """The machine's RAM and this process's share of it. `peak` is monotone
    and has no reset, which is what the OS high-water mark is."""

    def __init__(
        self,
        total_mb: int = 64 * 1024,
        available_mb: int = 40 * 1024,
        rss_mb: int = 200,
    ) -> None:
        self.total_mb = total_mb
        self.available_mb = available_mb
        self.rss_mb = rss_mb
        self.peak_mb = rss_mb

    def grow(self, mb: int) -> None:
        self.rss_mb += mb
        self.peak_mb = max(self.peak_mb, self.rss_mb)
        self.available_mb -= mb

    def release(self, mb: int) -> None:
        """Free tensors: the resident set drops, the high-water does not."""
        self.rss_mb -= mb
        self.available_mb += mb


@contextmanager
def cpu_host(
    ram: FakeRam | None = None,
    torch_module=None,
    pinned: bool = True,
    cgroup: str | None = None,
    meminfo: str | None = None,
):
    """A worker priced against system RAM. `pinned` writes the spawner's
    `INFERIO_DEVICE=cpu`, which is the whole of the signal. `cgroup` points at
    a fake cgroup root and `meminfo` at a fake `/proc/meminfo`; absent, at
    nothing, so the host running the suite cannot lend its own limit or slab
    to a test that says nothing about one. The macOS and Windows readings are
    stubbed out for the same reason: psutil is the RAM on every host."""
    ram = ram if ram is not None else FakeRam()
    with isolated(torch_module):
        os.environ.pop("PANOPTIKON_DEVICE_PIN", None)
        os.environ.pop("INFERIO_DEVICE", None)
        if pinned:
            os.environ["INFERIO_DEVICE"] = "cpu"
        with (
            mock.patch(
                "psutil.virtual_memory",
                side_effect=lambda: SimpleNamespace(
                    total=ram.total_mb * MIB, available=ram.available_mb * MIB
                ),
            ),
            mock.patch.object(memory, "_rss_bytes", lambda: ram.rss_mb * MIB),
            mock.patch.object(memory, "_peak_rss_bytes", lambda: ram.peak_mb * MIB),
            mock.patch.object(
                memory, "CGROUP_ROOT", cgroup or "/nonexistent/cgroup-root"
            ),
            mock.patch.object(
                memory, "PROC_MEMINFO", meminfo or "/nonexistent/meminfo"
            ),
            mock.patch.object(memory, "_mac_memory_counters", return_value=None),
            mock.patch.object(
                memory, "_windows_memory_status", return_value=None
            ),
        ):
            yield ram


def test_the_cpu_sample_reports_ram_and_the_process_high_water() -> None:
    # The degenerate unified reading.
    with cpu_host() as ram:
        ram.grow(1300)
        ram.release(300)
        assert memory.device_memory_sample() == {
            "free_mb": 40 * 1024 - 1000,
            "total_mb": 64 * 1024,
            "free_source": "ram",
            "reserved_mb": 1500,
            "allocated_mb": 1200,
        }


def test_the_cpu_tier_is_the_orchestrators_statement_not_a_guess() -> None:
    # A worker with no accelerator facts is *not* enough.
    with cpu_host(pinned=False):
        assert memory._ram_currency() is False
        assert memory.free_total_mb() == (None, None, None)
        assert memory.device_memory_sample() is None
        assert memory.finish_load(memory.begin_load(), object()) == {}


def test_the_cpu_tier_is_gated_off_on_every_accelerator_host(fake_torch) -> None:
    # A CUDA worker's readings must be byte-identical to what they were before
    # this tier existed.
    assert memory._ram_currency() is False
    assert memory.free_total_mb() == (8000, 8192, "torch")

    # An MPS worker is on Metal, not on RAM, even though its free reading is
    # also derived from RAM statistics.
    with mps_host(available_mb=40 * 1024):
        assert memory._ram_currency() is False
        assert memory.free_total_mb()[2] == "mps"


def test_a_cpu_batch_is_priced_on_its_own_rss_not_the_high_water() -> None:
    """The OS high-water never resets, so a batch that stays under the
    load's own transient reported a delta of 0 MiB and the first batch over it
    masked every later one — a model then fits no cost model at all on the CPU
    device, and every grant charges it the whole share. The sampled in-batch
    maximum is the batch's own peak.
    """
    ram = FakeRam(rss_mb=2048)  # a 2 GiB load transient, already the high-water
    with cpu_host(ram):
        ram.release(1048)  # the transient handed back; the high-water keeps it
        state = memory.begin_batch()
        ram.grow(300)
        state["rss_sampler"].observe()
        ram.release(300)  # and gone again before the batch replies
        g = memory.finish_batch(state, items=4)["measurements"][0]
    assert g["peak_reserved_mb"] == 2048, "the high-water, unmoved here"
    assert g["peak_allocated_mb"] - g["allocated_before_mb"] == 300, "the batch"


@pytest.mark.parametrize(
    ("host", "sampler"),
    [
        (lambda: mps_host(40 * 1024), "mps_sampler"),
        (lambda: isolated(fake_torch_module(FakeCuda())), "rss_sampler"),
        (lambda: cpu_host(), "rss_sampler"),
        (
            lambda: cpu_host(torch_module=fake_mps_torch_module(FakeMpsAllocator())),
            "rss_sampler",
        ),
    ],
    ids=["mps", "cuda", "cpu", "cpu-on-mps-torch"],
)
def test_each_host_runs_one_peak_sampler_and_the_bracket_stops_it(
    host, sampler
) -> None:
    # MPS memory is RAM and samples its own pool. CUDA has real peak counters,
    # so only its host RAM is sampled. A CPU-priced host samples its RSS, even
    # on a Mac whose torch has MPS.
    other = {"mps_sampler": "rss_sampler", "rss_sampler": "mps_sampler"}[sampler]
    with host():
        state = memory.begin_batch()
        assert state[other] is None
        running = state[sampler]
        assert running is not None
        memory.abandon_batch(state)
        assert state.get(sampler) is None, "the thread is stopped, once"
        assert not running._thread.is_alive()


@pytest.mark.parametrize("hip", [None, "7.2.0"], ids=["cuda", "rocm"])
def test_a_gpu_worker_reports_its_host_ram_beside_the_device_figures(
    hip, monkeypatch
) -> None:
    # The orchestrator books a CUDA or ROCm worker's resident set on the CPU
    # device: the baseline at load, the in-batch peak and the level after.
    # The device figures stay the allocator's.
    ram = FakeRam(rss_mb=3_000)
    monkeypatch.setattr(memory, "_rss_bytes", lambda: ram.rss_mb * MIB)
    # The load's transient left the OS high-water far above the live level.
    monkeypatch.setattr(memory, "_peak_rss_bytes", lambda: 9_000 * MIB)
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda, hip=hip)):
        report = memory.finish_load(memory.begin_load(), object())
        assert report["device_kind"] == ("rocm" if hip else "cuda")
        assert report["rss_at_load_mb"] == 3_000, "the live level, not the peak"
        state = memory.begin_batch()
        cuda.allocate(400, reserved_mb=900)
        ram.grow(700)
        state["rss_sampler"].observe()
        ram.release(500)
        measurement = memory.measure_batch(state, items=8, units=8)
    assert measurement["peak_rss_mb"] == 3_700
    assert measurement["rss_before_mb"] == 3_000
    assert measurement["rss_after_mb"] == 3_200
    assert measurement["peak_allocated_mb"] == 400, "the allocator's figure"


def test_only_a_gpu_worker_reports_host_ram() -> None:
    # A CPU worker's RSS is its device memory, and MPS memory is RAM: neither
    # is booked twice.
    for host in (cpu_host(), mps_host(40 * 1024)):
        with host:
            report = memory.finish_load(memory.begin_load(), object())
            state = memory.begin_batch()
            measurement = memory.measure_batch(state, items=1, units=1)
            assert "rss_at_load_mb" not in report
            assert "peak_rss_mb" not in measurement
            assert ("rss_after_mb" in measurement) == memory._ram_currency()


def test_a_cpu_worker_reports_the_resident_set_a_batch_left() -> None:
    # Its `reserved` figures are the lifetime peak, which never falls; the
    # orchestrator takes its footprint from the level after the batch.
    with cpu_host() as ram:
        memory.finish_load(memory.begin_load(), object())
        state = memory.begin_batch()
        ram.grow(5_000)
        state["rss_sampler"].observe()
        ram.release(4_600)
        measurement = memory.measure_batch(state, items=8, units=8)
    assert measurement["reserved_after_mb"] == 5_200, "the peak"
    assert measurement["peak_allocated_mb"] == 5_200
    assert measurement["rss_after_mb"] == 600, "what it still holds"


@pytest.mark.parametrize("gpu", [True, False], ids=["cuda", "cpu"])
def test_a_batch_without_its_rss_sampler_still_reports_both_levels(
    gpu, monkeypatch
) -> None:
    # The sampler gives only the in-batch peak; the levels at the batch's
    # two ends are read without it.
    monkeypatch.setattr(
        memory, "_RssPeakSampler", mock.Mock(side_effect=RuntimeError("no thread"))
    )
    ram = FakeRam(rss_mb=3_000)
    if gpu:
        monkeypatch.setattr(memory, "_rss_bytes", lambda: ram.rss_mb * MIB)
        host = isolated(fake_torch_module(FakeCuda()))
    else:
        host = cpu_host(ram)
    with host:
        state = memory.begin_batch()
        assert state["rss_sampler"] is None
        ram.grow(700)
        ram.release(500)
        measurement = memory.measure_batch(state, items=8, units=8)
    assert "peak_rss_mb" not in measurement
    assert (measurement["rss_before_mb"], measurement["rss_after_mb"]) == (3_000, 3_200)


@pytest.mark.parametrize("reset", [True, False], ids=["reset", "refused"])
@pytest.mark.parametrize("gpu", [True, False], ids=["cuda", "cpu"])
def test_linux_takes_the_batch_peak_from_a_reset_high_water(
    gpu, reset, tmp_path, monkeypatch
) -> None:
    # A peak shorter than the sampler's 20 ms interval reaches only the OS
    # high-water. Reset at batch start, it is this batch's; where the reset is
    # refused, the sampler's peak stands. The lifetime peak is kept either way.
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(memory, "_high_water_before_resets", 0)
    status, clear_refs = tmp_path / "status", tmp_path / "clear_refs"
    if not reset:
        clear_refs = tmp_path / "missing" / "clear_refs"

    def high_water(mb: int) -> None:
        status.write_text(f"VmRSS:\t1 kB\nVmHWM:\t{mb * 1024} kB\n")

    high_water(9_000)  # the load's transient
    monkeypatch.setattr(memory, "PROC_STATUS", str(status))
    monkeypatch.setattr(memory, "PROC_CLEAR_REFS", str(clear_refs))
    ram = FakeRam(rss_mb=3_000)
    if gpu:
        monkeypatch.setattr(memory, "_rss_bytes", lambda: ram.rss_mb * MIB)
        host = isolated(fake_torch_module(FakeCuda()))
    else:
        host = cpu_host(ram)
    with host:
        state = memory.begin_batch()
        assert state["high_water_reset"] is reset
        if reset:
            assert clear_refs.read_text() == "5"
            high_water(3_000)  # what the kernel's reset leaves
        high_water(3_900 if reset else 9_000)  # 900 MiB the sampler never saw
        measurement = memory.measure_batch(state, items=8, units=8)
    peak = measurement["peak_rss_mb"] if gpu else measurement["peak_allocated_mb"]
    assert peak == (3_900 if reset else 3_000)
    if gpu:
        assert memory._peak_rss_bytes() == 9_000 * MIB, "the lifetime peak"


def test_strict_overcommit_bounds_free_ram_by_the_commit_left(
    tmp_path, monkeypatch
) -> None:
    # Under `vm.overcommit_memory = 2` an allocation fails past CommitLimit
    # with RAM still free. Same cases as `cpu.rs`.
    monkeypatch.setattr(sys, "platform", "linux")
    meminfo = tmp_path / "meminfo"
    mode = tmp_path / "sys" / "vm" / "overcommit_memory"
    mode.parent.mkdir(parents=True)
    ram = FakeRam(total_mb=64 * 1024, available_mb=10 * 1024)
    with cpu_host(ram, meminfo=str(meminfo)):
        meminfo.write_text("CommitLimit: 12582912 kB\nCommitted_AS: 10485760 kB\n")
        assert memory.ram_free_total_mb()[0] == 10 * 1024, "no mode file"
        for value in ("0", "1", "unknown"):
            mode.write_text(value)
            assert memory.ram_free_total_mb()[0] == 10 * 1024, value
        mode.write_text("2\n")
        assert memory.ram_free_total_mb() == (2 * 1024, 64 * 1024)
        meminfo.write_text("CommitLimit: 12582912 kB\nCommitted_AS: 14680064 kB\n")
        assert memory.ram_free_total_mb()[0] == 0, "over-committed already"
        meminfo.write_text("CommitLimit: 12582912 kB\nCommitted_AS: 1024 kB\n")
        assert memory.ram_free_total_mb()[0] == 10 * 1024, "RAM is the bound"
        meminfo.write_text("CommitLimit: 12582912 kB\n")
        assert memory.ram_free_total_mb()[0] == 10 * 1024, "a missing row"


def test_linux_free_ram_leaves_out_reclaimable_slab(
    tmp_path, monkeypatch
) -> None:
    # `MemAvailable` (psutil's `available`) counts slab the kernel may not
    # free in time; `cpu.rs` subtracts the same row.
    monkeypatch.setattr(sys, "platform", "linux")
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(
        "MemTotal:       131737460 kB\nMemAvailable:   31339520 kB\n"
        "Slab:            9000000 kB\nSReclaimable:    6144000 kB\n"
    )
    machine = FakeRam(total_mb=128 * 1024, available_mb=30_605)
    with cpu_host(machine, meminfo=str(meminfo)):
        assert memory._reclaimable_slab_bytes() == 6_000 * MIB
        assert memory.ram_free_total_mb() == (24_605, 128 * 1024)
        with mock.patch.object(sys, "platform", "win32"):
            assert memory._reclaimable_slab_bytes() == 0
        # A unified ROCm GPU clamps its GTT by the same figure.
        assert memory._ram_bounds_bytes()[1] == 24_605 * MIB
    # More slab than is available, a row in another unit, no row, no file.
    for text, free_mb in (
        ("SReclaimable:   99999999 kB\n", 0),
        ("SReclaimable:    6144000 MB\n", 30_605),
        ("SReclaimable:    garbage\n", 30_605),
        ("MemAvailable:   31339520 kB\n", 30_605),
        (None, 30_605),
    ):
        if text is not None:
            meminfo.write_text(text)
        path = str(meminfo) if text is not None else None
        with cpu_host(FakeRam(128 * 1024, 30_605), meminfo=path):
            assert memory.ram_free_total_mb()[0] == free_mb, text
    # The cgroup limit still bounds what is left.
    group = tmp_path / "group"
    group.mkdir()
    (group / "memory.max").write_text("17179869184\n")
    (group / "memory.current").write_text("6442450944\n")
    meminfo.write_text("SReclaimable:    6144000 kB\n")
    with cpu_host(FakeRam(128 * 1024, 30_605), cgroup=str(group), meminfo=str(meminfo)):
        assert memory.ram_free_total_mb() == (10 * 1024, 16 * 1024)


def test_windows_free_ram_is_bounded_by_available_commit() -> None:
    with cpu_host(FakeRam(total_mb=64 * 1024, available_mb=8 * 1024)):
        for phys_mb, commit_mb, free_mb in (
            (12_288, 3_072, 3_072),
            (12_288, 40_960, 12_288),
        ):
            status = memory._MemoryStatusEx(
                ullAvailPhys=phys_mb * MIB, ullAvailPageFile=commit_mb * MIB
            )
            with mock.patch.object(
                memory, "_windows_memory_status", return_value=status
            ):
                assert memory.ram_free_total_mb() == (free_mb, 64 * 1024)


@pytest.mark.skipif(sys.platform != "win32", reason="a Windows API")
def test_the_windows_memory_status_is_read() -> None:
    status = memory._windows_memory_status()
    assert status is not None
    assert 0 < status.ullAvailPhys <= status.ullTotalPhys
    assert 0 < status.ullAvailPageFile <= status.ullTotalPageFile
    assert status.ullTotalPhys == psutil.virtual_memory().total


def test_freed_host_memory_is_returned_before_the_resident_readings(
    monkeypatch,
) -> None:
    # The C heap keeps what the load and each batch freed until it is
    # trimmed; the baseline at load and the level after a batch are read
    # after the trim, so they hold live memory only.
    ram = FakeRam(rss_mb=3_000)
    retained = {"mb": 0}

    def trim(_pad: int) -> None:
        ram.release(retained["mb"])
        retained["mb"] = 0

    monkeypatch.setattr(memory, "_rss_bytes", lambda: ram.rss_mb * MIB)
    monkeypatch.setattr(memory, "_malloc_trim", lambda: trim)
    with isolated(fake_torch_module(FakeCuda())):
        before = memory.begin_load()
        retained["mb"] = 1_000  # freed by the load, still resident
        report = memory.finish_load(before, object())
        assert report["rss_at_load_mb"] == 2_000
        state = memory.begin_batch()
        ram.grow(700)
        state["rss_sampler"].observe()
        retained["mb"] = 500  # the batch's transients, freed
        measurement = memory.measure_batch(state, items=8, units=8)
    assert measurement["peak_rss_mb"] == 2_700
    assert measurement["rss_after_mb"] == 2_200


def test_a_gpu_worker_keeps_what_a_later_batch_freed_for_the_next_one(
    monkeypatch,
) -> None:
    # Each batch peaks at 2 700 MiB and frees 500 MiB the C heap keeps. A
    # CUDA worker trims only after the first batch since load (its level is
    # start-up); later batches, an OOM or a host-RAM clamp included, reuse
    # the kept pages the grant counted as held. The peak is the same.
    ram = FakeRam(rss_mb=2_000)
    retained = {"mb": 0}
    trims: list[int] = []

    def trim(_pad: int) -> None:
        trims.append(retained["mb"])
        ram.release(retained["mb"])
        retained["mb"] = 0

    def batch(**kwargs) -> dict:
        state = memory.begin_batch()
        ram.grow(max(0, 2_700 - ram.rss_mb))
        state["rss_sampler"].observe()
        retained["mb"] = ram.rss_mb - 2_200
        return memory.measure_batch(state, items=8, units=8, **kwargs)

    device_clamp = {"from_units": 8, "to_units": 4, "free_mb": 9}
    host_clamp = {**device_clamp, "reason": "host_ram"}
    monkeypatch.setattr(memory, "_rss_bytes", lambda: ram.rss_mb * MIB)
    monkeypatch.setattr(memory, "_malloc_trim", lambda: trim)
    with isolated(fake_torch_module(FakeCuda())):
        assert memory.defers_heap_trim()
        memory.finish_load(memory.begin_load(), object())
        runs = [
            batch(),
            batch(),
            batch(),
            batch(oom=True),
            batch(clamped=host_clamp),
            batch(clamped=device_clamp),
        ]
        # A second load starts over.
        memory.finish_load(memory.begin_load(), object())
        runs.append(batch())
    assert trims == [0, 500, 500, 500], trims
    assert [m["peak_rss_mb"] for m in runs] == [2_700] * 7
    before = [m["rss_before_mb"] for m in runs]
    assert before == [2_000, 2_200] + [2_700] * 4 + [2_200]
    after = [m["rss_after_mb"] for m in runs]
    assert after == [2_200] + [2_700] * 5 + [2_200]


def test_only_a_gpu_worker_with_glibc_keeps_its_heap() -> None:
    trim = lambda _pad: None  # noqa: E731
    with isolated(fake_torch_module(FakeCuda(), hip="7.2")), mock.patch.object(
        memory, "_malloc_trim", lambda: trim
    ):
        assert memory.defers_heap_trim()
    with isolated(fake_torch_module(FakeCuda())), mock.patch.object(
        memory, "_malloc_trim", lambda: None
    ):
        assert not memory.defers_heap_trim()
    with cpu_host(), mock.patch.object(memory, "_malloc_trim", lambda: trim):
        assert not memory.defers_heap_trim()
    with isolated(fake_mps_torch_module(FakeMpsAllocator())), mock.patch.object(
        memory, "_malloc_trim", lambda: trim
    ):
        assert not memory.defers_heap_trim()
    # An APU's host buffers are not booked as this replica's held memory.
    with isolated(fake_torch_module(FakeCuda(), hip="7.2")), mock.patch.object(
        memory, "_malloc_trim", lambda: trim
    ), mock.patch.object(memory, "unified_gpu", lambda: True):
        assert not memory.defers_heap_trim()


def test_a_trim_between_windows_reports_what_it_returned(monkeypatch) -> None:
    ram = FakeRam(rss_mb=2_700)
    monkeypatch.setattr(memory, "_rss_bytes", lambda: ram.rss_mb * MIB)
    monkeypatch.setattr(memory, "_malloc_trim", lambda: lambda _pad: ram.release(500))
    with isolated(fake_torch_module(FakeCuda())):
        memory.trim_kept_heap()
        memory.trim_kept_heap()
        assert memory.take_trimmed_heap_mb() == 1_000
        assert memory.take_trimmed_heap_mb() == 0
        memory.trim_kept_heap()
        memory.finish_load(memory.begin_load(), object())
        assert memory.take_trimmed_heap_mb() == 0


def test_a_cpu_worker_still_trims_after_every_batch() -> None:
    trims: list[int] = []
    with cpu_host(), mock.patch.object(
        memory, "_malloc_trim", lambda: lambda _pad: trims.append(1)
    ):
        memory.finish_load(memory.begin_load(), object())
        for _ in range(3):
            memory.measure_batch(memory.begin_batch(), items=1, units=1)
    assert len(trims) == 4, trims


def test_a_cpu_workers_resident_figures_are_read_after_the_trim() -> None:
    # On the CPU device the RSS is the allocated figure itself: the load's
    # `allocated_at_load_mb` and the batch's `allocated_before_mb` exclude what
    # the load and the batch freed.
    retained = {"mb": 0}
    with cpu_host() as ram, mock.patch.object(
        memory, "_malloc_trim", lambda: lambda _pad: ram.release(retained.pop("mb", 0))
    ):
        before = memory.begin_load()
        ram.grow(2048)
        retained["mb"] = 1_000  # freed by the load, still resident
        report = memory.finish_load(before, object())
        assert report["allocated_at_load_mb"] == 200 + 1_048
        state = memory.begin_batch()
        ram.grow(700)
        state["rss_sampler"].observe()
        retained["mb"] = 500
        memory.measure_batch(state, items=8, units=8)
        assert memory.device_memory_sample()["allocated_mb"] == 200 + 1_048 + 200


def test_the_trim_is_not_timed_as_part_of_the_batch(monkeypatch) -> None:
    # `duration_ms` feeds the throughput fit; a trim of a large heap takes
    # tens to hundreds of milliseconds and must not count as batch time.
    monkeypatch.setattr(memory, "_malloc_trim", lambda: lambda _pad: time.sleep(0.3))
    with cpu_host():
        state = memory.begin_batch()
        measurement = memory.measure_batch(state, items=1, units=1)
    assert measurement["duration_ms"] < 300, measurement["duration_ms"]


@pytest.mark.skipif(
    not sys.platform.startswith("linux") or platform.libc_ver()[0] != "glibc",
    reason="malloc_trim is glibc's",
)
def test_return_freed_memory_releases_blocks_freed_between_live_ones() -> None:
    # 100 KiB blocks come from the heap; freeing every other one leaves holes
    # that glibc cannot return through the top of the heap by itself.
    blocks = [b"\x01" * (100 * 1024) for _ in range(512)]
    kept = blocks[1::2]
    del blocks
    resident = memory._rss_bytes()
    memory.return_freed_memory()
    returned = resident - memory._rss_bytes()
    assert returned > 12 * MIB, f"{returned / MIB:.1f} of 25 MiB returned"
    del kept


def test_the_cpu_base_is_the_load_windows_rss_growth() -> None:
    # `base_method: "rss"`, a window delta and not growth since process start,
    # so a second load is charged only its own window even when an unload
    # really did hand pages back — while the pool baseline, the monotone
    # high-water, still carries them.
    with cpu_host() as ram:
        first = memory.begin_load()
        ram.grow(2048)
        report = memory.finish_load(first, object())
        assert (report["base_mb"], report["base_method"]) == (2048, "rss")
        assert report["reserved_at_load_mb"] == 2248, "the high-water at load end"
        assert report["allocated_at_load_mb"] == 2248, "the RSS, level here"
        assert report["gpu_total_mb"] == 64 * 1024, "physical RAM, the cross-check"
        assert report["gpu_name"] == "CPU (64 GB)"
        assert report["memory"]["free_source"] == "ram"
        assert "gpu_uuid" not in report and "gpu_bdf" not in report, report
        ram.release(1024)  # an unload that genuinely gave pages back
        second = memory.begin_load()
        ram.grow(512)
        report = memory.finish_load(second, object())
        assert report["base_mb"] == 512, "this load's own growth, and only it"
        assert report["reserved_at_load_mb"] == 2248, "the high-water has no reset"
        assert report["allocated_at_load_mb"] == 1736, "the RSS, which fell"
        # Never invent a footprint: a wrapper holding nothing reports nothing.
        idle = memory.finish_load(memory.begin_load(), object())
        assert "base_mb" not in idle and "base_method" not in idle, idle


def test_a_cpu_batch_measurement_reports_the_high_water_as_its_pool() -> None:
    # The high-water is a *real* peak (the kernel records it as it happens),
    # and a smaller repeat sets no new one.
    with cpu_host() as ram:
        ram.grow(1000)
        state = memory.begin_batch()
        ram.grow(500)
        state["rss_sampler"].observe()  # what the 20 ms thread does
        ram.release(300)
        g = memory.finish_batch(state, items=4)["measurements"][0]
        assert (g["reserved_before_mb"], g["peak_reserved_mb"]) == (1200, 1700)
        # The allocated peak is this batch's own sampled maximum.
        assert (g["allocated_before_mb"], g["peak_allocated_mb"]) == (1200, 1700)
        assert memory.empty_cache() is False, "no allocator pool to hand back"
        assert memory.pool_stats_mb() == (1700, 1400)
        # And nothing for the clamp to credit: the 300 MiB released is already
        # back in the free reading, so `1700 - 1400` is not a reusable pool.
        assert memory.releasable_pool_mb() is None
    with cpu_host() as ram:
        ram.grow(1000)  # a big batch already reached 1200 MiB…
        ram.release(500)
        state = memory.begin_batch()
        ram.grow(200)  # …so this smaller one sets no new high-water
        ram.release(200)
        warm = memory.finish_batch(state, items=4)["measurements"][0]
    assert warm["peak_reserved_mb"] == warm["reserved_before_mb"] == 1200
    assert warm["allocated_before_mb"] == 700, "the live residency did move"


def test_the_cpu_device_is_bounded_by_the_cgroup_limit(tmp_path) -> None:
    # `psutil.virtual_memory()` is not namespaced: in a container under
    # `--memory 16g` it answers for the machine, while `cpu.rs` priced the
    # device at the limit — and the ledger's registration cross-check then
    # refuses the worker's total and never admits it.
    def machine() -> FakeRam:
        return FakeRam(total_mb=128 * 1024, available_mb=100 * 1024)

    v2 = tmp_path / "v2"
    v2.mkdir()
    (v2 / "memory.max").write_text("17179869184\n")
    (v2 / "memory.current").write_text("9663676416\n")
    # `inactive_file 0 / active_file 543 MB` is what a live container measured:
    # the cache the kernel drops under pressure is on the *active* list too, so
    # subtracting only the inactive one prices reclaimable pages as spent.
    (v2 / "memory.stat").write_text(
        "anon 4096\ninactive_file 0\nactive_file 3221225472\n"
    )
    with cpu_host(machine(), cgroup=str(v2)):
        assert memory.cgroup_limit_used_bytes(str(v2)) == (
            16 * 1024 * MIB,
            6 * 1024 * MIB,
        )
        assert memory.ram_free_total_mb() == (10 * 1024, 16 * 1024)
        assert memory.ram_gpu_name() == "CPU (16 GB)", "what /health must show"

    # An APU clamps its unclaimed GTT (60 GiB) by the same bounded RAM.
    pci = pci_root(tmp_path, {"0000:03:00.0": (APU_CARVEOUT_MIB * MIB, 256 * MIB)})
    write_gtt(pci, "0000:03:00.0", APU_GTT_MIB * MIB, 4096 * MIB)
    hip = fake_torch_module(FakeCuda(), hip="7.2.0")
    with cpu_host(machine(), hip, pinned=False, cgroup=str(v2)):
        os.environ["PANOPTIKON_UNIFIED_GPU"] = "0000:03:00.0"
        assert memory.amdgpu_free_total_mb(pci) == (
            256 + 10 * 1024,
            APU_CARVEOUT_MIB + APU_GTT_MIB,
        )

    # cgroup v1, the same facts under the controller's own names.
    v1 = tmp_path / "v1" / "memory"
    v1.mkdir(parents=True)
    (v1 / "memory.limit_in_bytes").write_text("17179869184\n")
    (v1 / "memory.usage_in_bytes").write_text("9663676416\n")
    (v1 / "memory.stat").write_text(
        "total_active_file 2147483648\ntotal_inactive_file 1073741824\n"
    )
    with cpu_host(machine(), cgroup=str(tmp_path / "v1")):
        assert memory.ram_free_total_mb() == (10 * 1024, 16 * 1024)

    # Unlimited (v2 spells it `max`) and no cgroup at all leave RAM alone.
    unlimited = tmp_path / "unlimited"
    unlimited.mkdir()
    (unlimited / "memory.max").write_text("max\n")
    for root in (str(unlimited), str(tmp_path / "absent")):
        assert memory.cgroup_limit_used_bytes(root) == (None, 0)
        with cpu_host(machine(), cgroup=root):
            assert memory.ram_free_total_mb() == (100 * 1024, 128 * 1024)
            assert memory.ram_gpu_name() == "CPU (128 GB)"


def test_nested_cgroups_bound_capacity_and_room_independently(tmp_path) -> None:
    root = tmp_path / "cgroup"
    parent = root / "parent"
    app = parent / "app"
    app.mkdir(parents=True)
    (parent / "memory.max").write_text(str(8 << 30))
    (parent / "memory.current").write_text(str(7 << 30))
    (parent / "memory.stat").write_text(f"active_file {1 << 30}")
    (app / "memory.max").write_text(str(6 << 30))
    (app / "memory.current").write_text(str(1 << 30))
    membership = tmp_path / "self" / "cgroup"
    membership.parent.mkdir()
    membership.write_text("0::/parent/app\n")
    ram = FakeRam(total_mb=64 * 1024, available_mb=40 * 1024)
    with cpu_host(ram, cgroup=str(root), meminfo=str(tmp_path / "meminfo")):
        assert memory.ram_free_total_mb() == (2 * 1024, 6 * 1024)
        membership.write_text("0::/../cgroup/parent\n")
        assert memory.ram_free_total_mb() == (40 * 1024, 64 * 1024)


def test_the_diagnostic_gpu_names_match_the_orchestrator_probes() -> None:
    # Both are byte-identical to the probe's own name for the same host: RAM
    # rounded *up* to a 4 GiB grid, and the Mac's chip plus `hw.memsize`.
    for total_mb, expected in (
        (64 * 1024 - 700, "CPU (64 GB)"),
        (65 * 1024, "CPU (68 GB)"),
        (1, "CPU (4 GB)"),
    ):
        with cpu_host(FakeRam(total_mb=total_mb, available_mb=1)):
            assert memory.ram_gpu_name() == expected
    with isolated():
        with mock.patch.object(memory, "_virtual_memory", return_value=None):
            assert memory.ram_gpu_name() is None
            assert memory.ram_free_total_mb() == (None, None)
    with mock.patch.object(memory, "_sysctl_string", return_value="Apple M3 Max"):
        with mock.patch.object(memory, "_sysctl_u64", return_value=128 * 1024 * MIB):
            assert memory.mps_gpu_name() == "Apple M3 Max (128 GB)"
        with mock.patch.object(memory, "_sysctl_u64", return_value=0):
            assert memory.mps_gpu_name() is None
    if sys.platform != "darwin":
        assert memory.mps_gpu_name() is None, "the sysctls answer nowhere else"


def test_the_architecture_key_per_backend() -> None:
    # Memory per unit follows which kernels run, and kernel choice follows the
    # architecture, not the SKU: this is the profile key, so each backend's
    # spelling is pinned.
    cuda = FakeCuda()
    for capability, expected in (((12, 0), "sm_120"), ((8, 6), "sm_86"), (None, None)):
        cuda.capability = capability
        with isolated(fake_torch_module(cuda)):
            assert memory.device_arch() == expected

    # ROCm: the gfx target, stripped of the per-host feature suffixes amdgpu
    # appends — `xnack` and `sramecc` are settings, not architectures.
    for gcn_arch, expected in (
        ("gfx1100:sramecc+:xnack-", "gfx1100"),
        ("gfx90a", "gfx90a"),
        ("", None),
        (None, None),
    ):
        cuda = FakeCuda()
        cuda.gcn_arch = gcn_arch
        with isolated(fake_torch_module(cuda, hip="7.2.0")):
            assert memory.device_arch() == expected

    # MPS: the chip family, the variant suffix dropped — an M3 and an M3 Max
    # pick the same kernels and differ only in how many run at once.
    with isolated(fake_mps_torch_module(FakeMpsAllocator())):
        for chip, expected in (
            ("Apple M3 Max", "apple-m3"),
            ("Apple M1", "apple-m1"),
            ("Apple M4 Pro", "apple-m4"),
            ("Intel(R) Core(TM) i9-9880H CPU", None),
            (None, None),
        ):
            with mock.patch.object(memory, "_sysctl_string", return_value=chip):
                assert memory.device_arch() == expected

    # A RAM-priced host answers before torch is consulted, exactly as the
    # identity does; a host with no accelerator facts at all answers nothing.
    with cpu_host(FakeRam(total_mb=64 * 1024, available_mb=1)):
        assert memory.device_arch() == "cpu"
    with isolated():
        assert memory.device_arch() is None


def cpu_torch_module() -> SimpleNamespace:
    """A CPU wheel: `torch.cuda` is there and answers False, and there is no
    Metal backend — the shape of the `+cpu` venv a user points a host with an
    NVIDIA driver at."""
    cuda = FakeCuda()
    cuda.is_available = lambda: False
    module = fake_torch_module(cuda)
    module.backends = SimpleNamespace(mps=SimpleNamespace(is_available=lambda: False))
    module.__version__ = "2.7.1+cpu"
    return module


def test_the_device_kind_is_torchs_own_answer_not_the_hosts_guess() -> None:
    with isolated(fake_torch_module(FakeCuda())):
        assert memory.device_kind() == "cuda"
    with isolated(fake_torch_module(FakeCuda(), hip="7.2.0")):
        assert memory.device_kind() == "rocm"
    with isolated(fake_mps_torch_module(FakeMpsAllocator())):
        assert memory.device_kind() == "mps"
    # The defect this field exists for: a CPU interpreter on a host that
    # resolved `cuda` for itself. Nothing in the environment says so — torch
    # does, and the replica is priced against RAM.
    with isolated(cpu_torch_module()):
        assert memory.device_kind() == "cpu"
    # A build that *can* reach a GPU but has not touched one: unknown, not the
    # CPU. Naming the CPU here would price a GPU model against RAM.
    with isolated(fake_torch_module(FakeCuda(initialized=False))):
        assert memory.device_kind() is None
    # No torch at all: the remote-API impl, the one worker that names nothing.
    with isolated():
        assert memory.device_kind() is None
    with cpu_host():
        assert memory.device_kind() == "cpu"


def test_the_ram_currency_follows_torch_not_only_the_marker() -> None:
    """The currency is [`device_kind`], not `INFERIO_DEVICE` alone: a CPU
    wheel on a box with an NVIDIA driver is on RAM with nothing in its
    environment saying so, and the two shapes that also lack accelerator
    facts — a CUDA build, and a remote-API impl with no torch — are not."""
    with isolated(cpu_torch_module()):
        assert memory._ram_currency() is True
        assert memory.free_total_mb()[2] == "ram"
    with isolated(fake_torch_module(FakeCuda())):
        assert memory._ram_currency() is False
    with isolated():
        assert memory._ram_currency() is False


def test_the_load_report_names_the_device_it_ran_on() -> None:
    with isolated(cpu_torch_module()):
        report = memory.finish_load(memory.begin_load(), object())
    assert report["device_kind"] == "cpu"
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda)):
        report = _gpu_load_report(cuda, 512)
    assert report["device_kind"] == "cuda"


def test_the_architecture_key_falls_back_to_nvml_without_a_cuda_context() -> None:
    """faster-whisper/CTranslate2 allocates outside torch, so no CUDA context
    ever exists and the torch capability call would create the one thing this
    module must not create. NVML answers for the same board, spelled the same.
    """
    for capability in ((12, 0), (8, 6)):
        live = FakeCuda()
        live.capability = capability
        with isolated(fake_torch_module(live)):
            from_torch = memory.device_arch()
        cold = fake_torch_module(FakeCuda(initialized=False))
        pynvml = SimpleNamespace(
            nvmlDeviceGetCudaComputeCapability=lambda handle: capability
        )
        with isolated(cold):
            with with_nvml(pynvml):
                assert memory.device_arch() == from_torch
            # NVML absent (`isolated`'s default): nothing to key an entry on.
            assert memory.device_arch() is None


def test_the_nvml_architecture_key_follows_a_uuid_pin_not_an_index() -> None:
    """A multi-GPU host, where the key must come from the board this worker is
    pinned to. `_nvml_handle` resolves a UUID pin and refuses an index one —
    NVML's ordering is not CUDA's — so an index pin yields no key at all
    rather than another board's."""
    caps = {"h0": (8, 6), "h1": (12, 0)}
    uuids = {"h0": "GPU-aaaa0000-0000-0000-0000-000000000000", "h1": "GPU-bbbb"}
    order = list(caps)

    def by_uuid(raw: bytes):
        for handle, uuid in uuids.items():
            if uuid == raw.decode():
                return handle
        raise RuntimeError("Not Found")

    pynvml = SimpleNamespace(
        nvmlDeviceGetHandleByUUID=by_uuid,
        nvmlDeviceGetCount=lambda: len(order),
        nvmlDeviceGetHandleByIndex=lambda index: order[index],
        nvmlDeviceGetUUID=lambda handle: uuids[handle].encode(),
        nvmlDeviceGetCudaComputeCapability=lambda handle: caps[handle],
    )
    for pin, expected in ((uuids["h1"], "sm_120"), ("1", None)):
        with isolated(fake_torch_module(FakeCuda(initialized=False))):
            with mock.patch.dict(
                memory._nvml_state,
                {"module_tried": True, "module": pynvml, "handle": None},
                clear=False,
            ):
                with mock.patch.dict(
                    os.environ, {"CUDA_VISIBLE_DEVICES": pin}, clear=False
                ):
                    assert memory.device_arch() == expected, pin


def test_a_rocm_worker_never_keys_an_sm_architecture() -> None:
    """NVML initializes wherever an NVIDIA driver is loaded, so on a hybrid
    box the torch-free fallback must stay refused for a ROCm worker: the gfx
    target with a live HIP context, and nothing at all without one."""
    pynvml = SimpleNamespace(
        nvmlDeviceGetCudaComputeCapability=lambda handle: (12, 0)
    )
    for cuda, expected in (
        (FakeCuda(), "gfx1100"),
        (FakeCuda(initialized=False), None),
    ):
        with isolated(fake_torch_module(cuda, hip="7.2.0")):
            with with_nvml(pynvml):
                assert memory.device_arch() == expected


def test_the_load_report_carries_the_architecture_beside_the_name() -> None:
    cuda = FakeCuda()
    with isolated(fake_torch_module(cuda)):
        report = _gpu_load_report(cuda, 512)
    assert (report["gpu_arch"], report["gpu_name"]) == ("sm_120", "Fake GPU 5090")

    # Absent, never guessed, when the build cannot say.
    cuda = FakeCuda()
    cuda.capability = None
    with isolated(fake_torch_module(cuda)):
        report = _gpu_load_report(cuda, 512)
    assert "gpu_arch" not in report, report


def test_the_process_high_water_is_read_in_the_right_unit() -> None:
    # Two readers, two units, and getting either wrong is a factor of 1024.
    assert memory.parse_vm_high_water("VmRSS:\t 100 kB\nVmHWM:\t   2048 kB\n") == (
        2048 * 1024
    )
    assert memory.parse_vm_high_water("VmHWM:\t 2048 MB\n") is None, (
        "an undocumented unit is not a reading"
    )

    # `resource` does not exist on Windows, so the module is injected rather
    # than patched.
    with fake_resource(ru_maxrss=4096):
        with mock.patch.object(sys, "platform", "darwin"):
            assert memory._rusage_peak_bytes() == 4096, "macOS reports bytes"
        with mock.patch.object(sys, "platform", "linux"):
            assert memory._rusage_peak_bytes() == 4096 * 1024, "elsewhere, KiB"


@contextmanager
def fake_resource(ru_maxrss: int | None):
    """A stand-in `resource` module; `None` makes `getrusage` fail."""

    def getrusage(_who):
        if ru_maxrss is None:
            raise OSError("no rusage here")
        return SimpleNamespace(ru_maxrss=ru_maxrss)

    module = SimpleNamespace(RUSAGE_SELF=0, getrusage=getrusage)
    with mock.patch.dict(sys.modules, {"resource": module}, clear=False):
        yield


def test_the_high_water_is_never_below_the_live_residency() -> None:
    # The two come from different interfaces; a "peak" under the live reading
    # would be a reading of nothing.
    with isolated():
        with (
            mock.patch.object(memory, "_rss_bytes", lambda: 900 * MIB),
            mock.patch.object(sys, "platform", "sunos5"),
        ):
            with fake_resource(ru_maxrss=None):
                assert memory._peak_rss_bytes() == 900 * MIB, "no peak reader"
            with fake_resource(ru_maxrss=100 * 1024):
                assert memory._peak_rss_bytes() == 900 * MIB, "a peak under it"
            with fake_resource(ru_maxrss=2000 * 1024):
                assert memory._peak_rss_bytes() == 2000 * MIB


def test_the_cpu_load_report_prices_the_fit_over_the_live_rss() -> None:
    """The other end of the fit's subtraction (`peak_allocated −
    allocated_at_load`): the baseline is the resident set at load end, so a
    load whose transient outran what the model keeps does not charge the
    difference to every batch after it.
    """
    with cpu_host() as ram:
        before = memory.begin_load()
        ram.grow(2048)
        ram.release(1024)  # the load's own transient, handed back
        report = memory.finish_load(before, object())
    assert report["reserved_at_load_mb"] == 2248, "the high-water is the pool"
    assert report["allocated_at_load_mb"] == 1224, "the live RSS at load end"


def test_a_cpu_priced_host_reports_one_currency_even_with_a_live_gpu() -> None:
    # The currency-salad guard: a process holding a live CUDA context must not
    # put allocator statistics or a GPU identity on a RAM-priced report.
    cuda = FakeCuda()
    cuda.reserved, cuda.allocated = 4096 * MIB, 3000 * MIB
    # The card's allocator has been retrying; a RAM-priced report must not
    # carry that either.
    cuda.alloc_retries = 11
    with cpu_host(torch_module=fake_torch_module(cuda)) as ram:
        assert memory._ram_currency() is True
        before = memory.begin_load()
        ram.grow(2048)
        report = memory.finish_load(before, object())
        assert memory.empty_cache() is False
        assert memory.alloc_retries() is None, (
            "the retry counter is gated on the currency, like empty_cache"
        )
    assert (report["base_method"], report["base_mb"]) == ("rss", 2048)
    assert report["gpu_total_mb"] == 64 * 1024, "RAM, not the card's VRAM"
    assert report["gpu_name"] == "CPU (64 GB)"
    assert "gpu_uuid" not in report and "gpu_bdf" not in report, report
    assert report["memory"] == {
        "free_mb": 40 * 1024 - 2048,
        "total_mb": 64 * 1024,
        "free_source": "ram",
        "reserved_mb": 2248,
        "allocated_mb": 2248,
    }, "no allocator statistics from a device this host is not priced against"
    assert cuda.empty_cache_calls == 0


def test_a_cpu_priced_mac_reports_ram_and_not_metal() -> None:
    # DP-3's one unaccelerated path.
    ram = FakeRam(total_mb=128 * 1024, available_mb=90 * 1024)
    with cpu_host(ram, torch_module=fake_mps_torch_module(FakeMpsAllocator())):
        assert memory._ram_currency() is True
        assert memory.free_total_mb() == (90 * 1024, 128 * 1024, "ram")
        assert memory.device_identity() == (None, "CPU (128 GB)")
        assert memory.gpu_total_mb() == 128 * 1024, "RAM, not recommended-max"
        ram.grow(1500)
        assert memory.pool_stats_mb() == (1700, 1700)


def test_a_cpu_priced_mac_weighs_an_oom_against_ram_not_metal() -> None:
    # A host-RAM out-of-memory on a CPU-priced Mac: answering it with Metal's
    # headroom hands the ledger a free figure above any grant, which vetoes
    # the report and leaves the batch retrying at the same size forever.
    ram = FakeRam(total_mb=128 * 1024, available_mb=2 * 1024)
    with cpu_host(ram, torch_module=fake_mps_torch_module(FakeMpsAllocator())):
        assert memory.mps_headroom_mb() == 96 * 1024, "Metal is idle, and irrelevant"
        assert memory.free_at_failure_mb() == 2 * 1024


def test_a_sampler_the_batch_never_finished_is_stopped_by_its_bracket() -> None:
    """`__main__`'s grantless path calls `begin_batch()` and then
    `instance.predict(...)`. Without the `finally`, a raised predict left
    `finish_batch` unreached and the daemon thread polling both counters every
    20 ms for `MPS_SAMPLE_MAX_SECONDS` — 45 000 polls per failed window, one
    leaked thread each. `abandon_batch` closes it, and is a no-op after a
    measurement took the sampler out of the state.
    """
    import time as _time

    with mps_host(available_mb=40 * 1024):
        state = memory.begin_batch()
        sampler = state["mps_sampler"]
        assert sampler is not None
        assert memory.MPS_SAMPLE_MAX_SECONDS == 900
        try:
            raise RuntimeError("the impl failed, as __main__ lets it")
        except RuntimeError:
            memory.abandon_batch(state)
        _time.sleep(0.1)
        assert not sampler._thread.is_alive(), "the finally stopped it"
        assert state.get("mps_sampler") is None

        # And after a measurement, which took the sampler itself.
        state = memory.begin_batch()
        sampler = state["mps_sampler"]
        memory.measure_batch(state, items=1)
        memory.abandon_batch(state)
        assert not sampler._thread.is_alive()


class _IndexPredictor:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error

    def predict(self, inputs):
        if self.error is not None:
            raise self.error
        return list(range(len(inputs)))


def _sampler_count(name: str) -> int:
    return sum(t.name == name for t in threading.enumerate())


def test_the_grantless_window_stops_its_sampler_after_prediction() -> None:
    with mps_host(available_mb=40 * 1024):
        assert _sampler_count("inferio-mps-peak") == 0
        payload = packing.run_grantless_window(_IndexPredictor(), [1, 2, 3])
        assert payload["outputs"] == [0, 1, 2]
        assert len(payload["measurements"]) == 1
        assert _sampler_count("inferio-mps-peak") == 0


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(RuntimeError("predict failed"), id="prediction-error"),
        pytest.param(KeyboardInterrupt(), id="keyboard-interrupt"),
        pytest.param(SystemExit(2), id="system-exit"),
    ],
)
def test_the_grantless_window_stops_its_sampler_when_predict_raises(error) -> None:
    # A failed prediction used to leave a sampler running for 900 seconds.
    with mps_host(available_mb=40 * 1024):
        assert memory.MPS_SAMPLE_MAX_SECONDS == 900
        with pytest.raises(type(error)):
            packing.run_grantless_window(_IndexPredictor(error), [1, 2, 3])
        assert _sampler_count("inferio-mps-peak") == 0


def test_the_grantless_window_stops_its_sampler_when_measurement_fails() -> None:
    with mps_host(available_mb=40 * 1024):
        with (
            mock.patch.object(memory, "finish_batch", side_effect=RuntimeError("boom")),
            pytest.raises(RuntimeError, match="boom"),
        ):
            packing.run_grantless_window(_IndexPredictor(), [1, 2, 3])
        assert _sampler_count("inferio-mps-peak") == 0


def test_only_an_mps_reading_carries_the_ram_basis() -> None:
    """The basis is sent when `free_source == "mps"` and never otherwise, so a
    CUDA or CPU-priced worker sends no key the host could take the RAM branch
    on. The host double-gates on `metal_allocator` as well.
    """
    with mps_host(available_mb=40 * 1024):
        sample = memory.device_memory_sample()
        assert sample is not None
        assert sample["free_source"] == "mps"
        assert sample["ram_total_mb"] == 128 * 1024
        assert sample["ram_available_mb"] == 40 * 1024
    with cpu_host():
        sample = memory.device_memory_sample()
        assert sample is not None
        assert sample["free_source"] == "ram"
        assert "ram_total_mb" not in sample
    with isolated(fake_torch_module(FakeCuda())):
        sample = memory.device_memory_sample()
        assert sample is not None
        assert "ram_total_mb" not in sample


def test_the_ram_basis_pair_is_the_unclipped_reading() -> None:
    """`mps_ram_basis_mb` reports `hw.memsize` and the same counters'
    `available`; `free_mb` is that available clipped to
    `recommended_max_memory()`. One reading answers both, so the pair and the
    figure it was clipped from describe one instant.
    """
    with mps_host(available_mb=120 * 1024, mps=FakeMpsAllocator(recommended_mb=110_100)):
        reading = memory.free_total_reading()
    assert (reading.free_mb, reading.total_mb, reading.source) == (
        110_100,
        110_100,
        "mps",
    )
    assert (reading.ram_total_mb, reading.ram_available_mb) == (131_072, 122_880)
    assert reading.ram_total_mb - reading.total_mb == 20_972, "the RAM gap"


def test_the_pool_credit_and_empty_cache_are_symmetric_on_cuda(fake_torch) -> None:
    """The phase-2 CUDA change: `clamp_to_live_memory` now spends
    `free + (reserved - allocated)`. The claim is that an `empty_cache` moves
    the same MiB from the credit into `free`, so the clamp's verdict does not
    depend on when the pool was released. It holds in aggregate — and only in
    aggregate: the credit counts cached blocks whatever their shapes, so a
    fragmented pool is spent as if it were one contiguous block.
    """
    fake_torch.free = 250 * MIB
    fake_torch.reserved = 800 * MIB
    fake_torch.allocated = 50 * MIB
    before = packing.clamp_to_live_memory(64, 1000)
    # `empty_cache` returns the 750 MiB the credit was counting.
    fake_torch.free = (250 + 750) * MIB
    fake_torch.reserved = 50 * MIB
    after = packing.clamp_to_live_memory(64, 1000)
    assert memory.releasable_pool_mb() == 0
    assert (before.units, after.units) == (64, 64), "same verdict either side"
    assert (before.free_mb, after.free_mb) == (250, 1000), "different reading"


def test_a_per_batch_frame_carries_the_pool_everywhere_and_the_ram_pair_on_mps(
) -> None:
    """The wire half. `reserved_after_mb` is written on **every**
    backend's frame; only `ram_total_mb`/`ram_available_mb` are Metal-scoped,
    and they come from the same counter read `free_mb` came from.
    """
    with mps_host(available_mb=40 * 1024):
        live = packing.clamp_to_live_memory(8, 1_000_000)
        assert live.free_source == "mps"
        assert live.ram_mb == (128 * 1024, 40 * 1024)
        frame = memory.measure_batch(
            memory.begin_batch(), items=8, units=8,
            free_mb=live.free_mb, free_source=live.free_source, ram_mb=live.ram_mb,
        )
        assert frame["ram_total_mb"] == 128 * 1024
        assert frame["ram_available_mb"] == 40 * 1024
        assert "reserved_after_mb" in frame

    cuda = FakeCuda()
    cuda.reserved, cuda.allocated = 4096 * MIB, 3000 * MIB
    with isolated(fake_torch_module(cuda)):
        live = packing.clamp_to_live_memory(8, 1_000_000)
        assert live.free_source == "torch"
        assert live.ram_mb is None, "no RAM basis off a unified device"
        frame = memory.measure_batch(
            memory.begin_batch(), items=8, units=8,
            free_mb=live.free_mb, free_source=live.free_source, ram_mb=live.ram_mb,
        )
        assert "ram_total_mb" not in frame and "ram_available_mb" not in frame
        assert frame["reserved_after_mb"] == 4096, "the post-batch pool, not a peak"


def test_the_mps_release_decision_has_no_split_term_to_net(fake_torch) -> None:
    """The MPS half, as a known limit rather than a fix. The CUDA
    release decision nets `inactive_split_bytes.all.current`; torch.mps
    publishes no fragmentation counter at all, so `unreturnable_split_mb()` is
    `None` there and the MPS reading keeps the over-read: a release can claim
    slack that returns nothing (`maybe_shrink` then waits for it to grow).
    """
    mps = FakeMpsAllocator()
    with mps_host(available_mb=40 * 1024, mps=mps):
        mps.allocate(3000, driver_mb=5000)
        assert memory.releasable_pool_mb() == 2000, "the claim"
        assert memory.pool_stats_mb() == (5000, 3000)
        assert memory.unreturnable_split_mb() is None, "no counter to net"
        assert not hasattr(mps, "memory_stats"), "and none to add to the fake"
    # The CUDA contrast, on the same shapes: the term exists and is read.
    fake_torch.reserved, fake_torch.allocated = 5000 * MIB, 3000 * MIB
    fake_torch.inactive_split = 1500 * MIB
    assert memory.unreturnable_split_mb() == 1500


def test_the_rss_read_reuses_one_psutil_handle_per_process() -> None:
    """Constructing `psutil.Process()` is most of the read (67.4 µs against
    21.3 µs reused) and the sampler reads every `MPS_SAMPLE_SECONDS`. Keyed by
    pid, so a fork does not inherit the parent's handle."""
    memory._psutil_process.cache_clear()
    first = memory._psutil_process(os.getpid())
    assert memory._psutil_process(os.getpid()) is first
    assert first.pid == os.getpid()
    # One entry, keyed by pid: a fork builds its own rather than reading the
    # parent's resident set through an inherited handle.
    assert memory._psutil_process.cache_info().maxsize == 1
    memory._psutil_process.cache_clear()
    assert isinstance(memory._rss_bytes(), int)


def test_the_granted_bracket_survives_a_raise_before_the_measurement() -> None:
    """The granted path's half of the same bracket, on the RSS sampler.
    `_oom_retry_record` runs after `begin_batch` and before `predict`, so a
    raise there left one 50 Hz poller per window running to its 900 s
    deadline — `run_grantless_window` had the `finally`, `run_window` did not.
    """

    window = {"unit": "item", "aggregation": "count", "unit_budget": 3}
    with cpu_host():
        assert _sampler_count("inferio-rss-peak") == 0
        payload = packing.run_window(_IndexPredictor(), [1, 2, 3], dict(window))
        assert payload["outputs"] == [0, 1, 2]
        assert _sampler_count("inferio-rss-peak") == 0
        with mock.patch.object(
            packing, "_oom_retry_record", side_effect=RuntimeError("boom")
        ):
            with pytest.raises(RuntimeError):
                packing.run_window(_IndexPredictor(), [1, 2, 3], dict(window))
        assert _sampler_count("inferio-rss-peak") == 0


def test_the_ram_basis_read_is_one_call_and_outside_the_batchs_timing() -> None:
    """`_mps_free_with_basis` reads the kernel counters **once** for both the
    free figure and its basis, and `run_window` takes it before
    `begin_batch()`, so it is not inside the batch's `duration_ms`.
    """
    with mps_host(available_mb=40 * 1024):
        with mock.patch.object(
            memory, "_mac_memory_counters",
            side_effect=[(128 * 1024 * MIB, 0, 0, 88 * 1024 * MIB, 1, 0, 0)],
        ) as counters:
            reading = memory.free_total_reading()
        assert counters.call_count == 1, "one read, not one per term"
        assert (reading.free_mb, reading.ram_total_mb, reading.ram_available_mb) == (
            40 * 1024, 128 * 1024, 40 * 1024,
        )
    source = inspect.getsource(packing.run_window)
    clamp = source.index("live = clamp_to_live_memory(")
    begin = source.index("state = memory.begin_batch()")
    assert clamp < begin, "the counter read is outside the timed section"
