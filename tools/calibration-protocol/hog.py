#!/usr/bin/env python3
"""hog.py - controllable external memory pressure (GPU via torch, RAM via numpy).

It takes memory the gateway does not own, on a schedule, and gives it back so
the driver sees the release (`torch.cuda.empty_cache()` after every shrink).
Every byte it claims is *touched*, so NVML and `MemAvailable` see real pages.

`--target mps` is the Apple Silicon arm: torch tensors on the `mps` device,
released with `torch.mps.empty_cache()`. Its `free_mb` is the same unified
reading `inferio_worker.memory`'s mps tier takes -- `min(
recommended_max_memory(), RAM available)` -- so the pressure the hog applies
and the pressure the worker sees are one number. There is no context to
subtract (`context_mb` is null) and `own_mb` is
`torch.mps.driver_allocated_memory()`, which is per-process by construction
and the only GPU-side self-report the platform has. On a unified device
`--target ram` is pressure on the *same* memory by another route: the RAM term
in that formula is what makes an external numpy hog visible to a GPU budget at
all, which is why a macOS pass runs both.

Usage
-----
    hog.py [common options] <schedule> [schedule args]
    hog.py hold 10240                       # take 10 GiB and keep it
    hog.py step 4096,60 16384,60 0,30       # (MiB, seconds) pairs, then stop
    hog.py ramp 0 40960 600                 # 0 -> 40 GiB over 10 minutes
    hog.py spike 90000 --every 30 --for 10  # spike to 90 GiB for 10 s every 30 s
    hog.py oscillate 0 40960 --period 20    # square wave, 20 s per half-cycle
    hog.py leave-free 12288                 # hold whatever leaves 12 GiB free
    hog.py idle                             # allocate nothing; drive it over HTTP

Common options are in `--help`; `--port N` adds an HTTP control endpoint on
127.0.0.1 (`GET /state`, `POST /set?mb=N|leave_free=N[&pin=1]`, `/resume`,
`/stop`; `pin=1` solves a leave-free level once, then holds).

Output schema (JSONL)
---------------------
Header: {"schema": "hog/1", "kind": "header", "target": "gpu"|"ram"|"mps",
         "device", "gpu_uuid", "gpu_name", "schedule", "argv", "pid",
         "t_wall", "iso", "chunk_mb", "torch", "context_mb",
         "touch": {"period_s", "method", "page_bytes", "why"}}

Samples: {"schema": "hog/1", "kind": "state", "seq", "t_mono", "t_wall",
          "iso", "pid", "chunks", "total_mb", "last_error", "phase",
          "override": "mb"|"leave_free"|null,
          "target_mb" (asked for), "held_mb" (allocated and touched),
          "free_mb" (GPU, or MemAvailable less SReclaimable),
          "own_mb" (NVML own-PID, or RSS),
          on ROCm free from amdgpu sysfs and own from KFD or DRM fdinfo,
          "oom" (cumulative failed allocation attempts),
          and with `--touch-period` set: "touched_mb_total", "touch_sweeps"}

**macOS stops counting what this holds, and re-touching does not fix it.**
Allocating and touching once is enough to occupy memory everywhere except
Apple Silicon, where a page that then goes idle is aged onto the inactive
queue and counted as available by every free reading here -- ours,
the worker's `min(recommended_max, RAM available)` and the gateway's
`external_mb`. Measured: `Pages inactive` grew **+4.3 GiB/min while a hog held
a constant 61 440 MiB and released nothing**, so the ledger
priced 37-51 GiB of an 89 600 MiB hog and saw the pressure disappear 42 s
before it was released. `--touch-period S` sweeps every held chunk once per S
seconds and the header's `touch` block records what was done -- but it is
**off by default everywhere**, because on the M3 Max it measured no better on
`--target ram` and *worse* on `--target mps`: see `default_touch_period` for
both A/B legs.

`held_mb` is the payload only; on a GPU the process also holds a CUDA context
(reported once as `context_mb` in the header), so GPU `used` rises by
`held_mb + context_mb` from nothing. Compare *deltas of `held_mb`* against
deltas of GPU `used` and of the hog PID's NVML usage (`oracle_calibrate.py`).
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rocm_sysfs  # noqa: E402

MIB = 1024 * 1024

# The one platform where holding memory is not enough to keep it held.
IS_DARWIN = sys.platform == "darwin"

# For the page-strided re-touch: 16 KiB on Apple Silicon, 4 KiB elsewhere.
try:
    PAGE_BYTES = int(os.sysconf("SC_PAGE_SIZE"))
except (AttributeError, ValueError, OSError):
    PAGE_BYTES = 4096

# `--touch-period`'s suggested value where a run wants to try it. It is not a
# default: see `default_touch_period` for what was measured. A sweep, not a
# full re-fill every tick -- the ageing window is minutes and the same machine
# is running the job under test.
SUGGESTED_TOUCH_PERIOD_S = 20.0

_stop = threading.Event()


def _handle_signal(signum, _frame):  # noqa: ANN001
    _stop.set()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# --- Backends --------------------------------------------------------------


class Backend:
    """Common interface: allocate/free touched chunks, report free memory."""

    name = "?"

    def chunk_bytes(self) -> int:
        raise NotImplementedError

    def alloc(self) -> Any:
        """Allocate and touch one chunk. Raises on failure."""
        raise NotImplementedError

    def release(self, chunks: List[Any]) -> None:
        raise NotImplementedError

    def reclaim(self) -> None:
        """Make an already-dropped allocation visible to the OS/driver."""
        return None

    def touch(self, chunks: List[Any]) -> int:
        """Re-touch these chunks so the OS counts them as in use. MiB touched.

        A no-op wherever holding is enough (Linux, Windows): a page that is
        allocated and never read again still counts against `MemAvailable`
        and against every NVML figure. **macOS is the exception** -- see
        `Hog.touch`.
        """
        return 0

    def free_total_mb(self) -> Tuple[Optional[int], Optional[int]]:
        raise NotImplementedError

    def own_mb(self) -> Optional[int]:
        return None

    def describe(self) -> Dict[str, Any]:
        return {}


class GpuBackend(Backend):
    name = "gpu"

    def __init__(self, device: int, chunk_mb: int,
                 roots: rocm_sysfs.Roots = rocm_sysfs.Roots()) -> None:
        import torch  # noqa: PLC0415 - deliberately lazy

        self.torch = torch
        if not torch.cuda.is_available():
            raise SystemExit("hog: --target gpu but torch reports no CUDA device")
        if device >= torch.cuda.device_count():
            raise SystemExit(
                f"hog: CUDA device {device} out of range "
                f"({torch.cuda.device_count()} visible)"
            )
        self.device = torch.device(f"cuda:{device}")
        self.index = device
        self._chunk_bytes = chunk_mb * MIB
        # On HIP the GPU is read from amdgpu sysfs, found by the PCI address
        # torch reports: `mem_get_info` is not authoritative there.
        self.roots = roots
        self.hip = bool(getattr(torch.version, "hip", None))
        self.amdgpu = self._amdgpu_gpu() if self.hip else None
        if self.hip and self.amdgpu is None:
            print(f"hog: HIP device {device}'s PCI address matches no amdgpu "
                  "sysfs GPU; free/total fall back to torch.cuda.mem_get_info "
                  "and own_mb is null", file=sys.stderr)
        # Realise the context before the first measurement, so `context_mb`
        # separates the cost of being a CUDA process from the payload.
        before_free, _ = self.free_total_mb()
        torch.zeros(1, dtype=torch.uint8, device=self.device).fill_(1)
        torch.cuda.synchronize(self.device)
        after_free, _ = self.free_total_mb()
        self.context_mb = (
            None if before_free is None or after_free is None
            else max(0, before_free - after_free)
        )

    # -- NVML: GPU-level truth; mem_get_info is process-scoped for "own" ---
    def _nvml(self):  # noqa: ANN202
        if getattr(self, "_nvml_handle", "unset") == "unset":
            self._nvml_handle = None
            self._pynvml = None
            try:
                import pynvml  # type: ignore

                pynvml.nvmlInit()
                uuid = self.torch.cuda.get_device_properties(self.index).uuid
                target = f"GPU-{uuid}"
                for idx in range(pynvml.nvmlDeviceGetCount()):
                    handle = pynvml.nvmlDeviceGetHandleByIndex(idx)
                    got = pynvml.nvmlDeviceGetUUID(handle)
                    got = got.decode() if isinstance(got, bytes) else str(got)
                    if got == target:
                        self._nvml_handle = handle
                        break
                self._pynvml = pynvml
            except Exception:
                self._nvml_handle = None
        return self._pynvml, self._nvml_handle

    def _nvml_free_total(self) -> Tuple[Optional[int], Optional[int]]:
        pynvml, handle = self._nvml()
        if pynvml is not None and handle is not None:
            try:
                info = pynvml.nvmlDeviceGetMemoryInfo(handle)
                return int(info.free // MIB), int(info.total // MIB)
            except Exception:
                pass
        try:
            free, total = self.torch.cuda.mem_get_info(self.index)
            return int(free // MIB), int(total // MIB)
        except Exception:
            return None, None

    def chunk_bytes(self) -> int:
        return self._chunk_bytes

    def alloc(self) -> Any:
        tensor = self.torch.empty(
            self._chunk_bytes, dtype=self.torch.uint8, device=self.device
        )
        tensor.fill_(1)  # touch: make the pages real
        self.torch.cuda.synchronize(self.device)
        return tensor

    def release(self, chunks: List[Any]) -> None:
        chunks.clear()
        self.reclaim()

    def reclaim(self) -> None:
        # Hand the pages back to the driver, not just to torch's caching
        # allocator, or nothing outside this process sees the release.
        try:
            self.torch.cuda.empty_cache()
            self.torch.cuda.synchronize(self.device)
        except Exception:
            pass

    def _amdgpu_gpu(self) -> Optional[rocm_sysfs.Gpu]:
        """This device's amdgpu row, matched by torch's PCI fields."""
        props = self.torch.cuda.get_device_properties(self.index)
        try:
            bdf = (f"{props.pci_domain_id:04x}:{props.pci_bus_id:02x}:"
                   f"{props.pci_device_id:02x}.0")
        except (AttributeError, TypeError, ValueError):
            return None
        return next((gpu for gpu in rocm_sysfs.inventory(self.roots)
                     if gpu.bdf == bdf), None)

    def free_total_mb(self) -> Tuple[Optional[int], Optional[int]]:
        if self.amdgpu is not None:
            memory = rocm_sysfs.memory_mb(self.roots, self.amdgpu)
            return (None, None) if memory is None else (memory[1], memory[0])
        return self._nvml_free_total()

    def own_mb(self) -> Optional[int]:
        if self.amdgpu is not None:
            pid = os.getpid()
            reading = rocm_sysfs.process_vram_mb(
                self.roots, [self.amdgpu], [pid])[self.amdgpu.key]
            return reading.held.get(pid)
        pynvml, handle = self._nvml()
        if pynvml is None or handle is None:
            return None
        pid = os.getpid()
        for getter in (
            "nvmlDeviceGetComputeRunningProcesses_v3",
            "nvmlDeviceGetComputeRunningProcesses_v2",
            "nvmlDeviceGetComputeRunningProcesses",
        ):
            fn = getattr(pynvml, getter, None)
            if fn is None:
                continue
            try:
                for entry in fn(handle):
                    if int(entry.pid) == pid:
                        used = getattr(entry, "usedGpuMemory", None)
                        if used is None or used >= 2**63:
                            return None
                        return int(used // MIB)
            except Exception:
                continue
            return None
        return None

    def describe(self) -> Dict[str, Any]:
        props = self.torch.cuda.get_device_properties(self.index)
        described = {
            "device": self.index,
            "gpu_uuid": f"GPU-{props.uuid}",
            "gpu_name": props.name,
            "torch": self.torch.__version__,
            "context_mb": self.context_mb,
        }
        if self.hip:
            described["free_source"] = ("amdgpu-sysfs" if self.amdgpu
                                        else "torch mem_get_info")
        if self.amdgpu is not None:
            # The ledger's key, so `hog_tracking` joins `/health`.
            described.update(gpu_uuid=self.amdgpu.key, gpu_bdf=self.amdgpu.bdf)
        return described


class MpsBackend(Backend):
    """The unified-memory arm: touched tensors on Apple Silicon's `mps`.

    Deliberately not a mode of `GpuBackend`: nothing NVML-shaped exists here,
    the release path is `torch.mps.empty_cache()`, and the free reading is the
    unified formula rather than a driver figure. Sharing the class would have
    meant a CUDA branch in every method.
    """

    name = "mps"

    def __init__(self, chunk_mb: int) -> None:
        import torch  # noqa: PLC0415 - deliberately lazy

        self.torch = torch
        backends = getattr(torch, "backends", None)
        mps = getattr(backends, "mps", None)
        if mps is None or not mps.is_available():
            raise SystemExit("hog: --target mps but torch reports no MPS device")
        self.device = torch.device("mps")
        self._chunk_bytes = chunk_mb * MIB
        # No context to realise: MPS has no per-process device context whose
        # cost has to be separated from the payload.
        self.context_mb = None

    def chunk_bytes(self) -> int:
        return self._chunk_bytes

    def alloc(self) -> Any:
        tensor = self.torch.empty(
            self._chunk_bytes, dtype=self.torch.uint8, device=self.device
        )
        tensor.fill_(1)  # touch: make the pages real
        self.torch.mps.synchronize()
        return tensor

    def release(self, chunks: List[Any]) -> None:
        chunks.clear()
        self.reclaim()

    def touch(self, chunks: List[Any]) -> int:
        """Write over each chunk again: one `fill_` per tensor, one sync."""
        touched = 0
        for tensor in chunks:
            tensor.fill_(1)
            touched += self._chunk_bytes
        if touched:
            self.torch.mps.synchronize()
        return int(touched // MIB)

    def reclaim(self) -> None:
        # The one place the MPS pool is ever handed back to the driver.
        try:
            self.torch.mps.empty_cache()
            self.torch.mps.synchronize()
        except Exception:
            pass

    def free_total_mb(self) -> Tuple[Optional[int], Optional[int]]:
        """`(min(recommended_max, RAM available), recommended_max)`.

        Byte-identical to `inferio_worker.memory.mps_free_total_mb`, so the
        hog's `free_mb` and the worker's are the same reading of the same
        device rather than two definitions that drift.
        """
        try:
            total = int(self.torch.mps.recommended_max_memory())
        except Exception:
            return None, None
        if not total:
            return None, None
        available = _meminfo().get("MemAvailable")
        if available is None:
            return None, int(total // MIB)
        return max(0, min(int(total // MIB), available)), int(total // MIB)

    def own_mb(self) -> Optional[int]:
        try:
            return int(self.torch.mps.driver_allocated_memory() // MIB)
        except Exception:
            return None

    def describe(self) -> Dict[str, Any]:
        _, total_mb = self.free_total_mb()
        return {
            "device": None,
            "gpu_uuid": "GPU-MPS",       # `mps.rs::DEVICE_KEY`
            "gpu_name": _mps_gpu_name(),
            "torch": self.torch.__version__,
            "context_mb": self.context_mb,
            "recommended_max_mb": total_mb,
            # The watermark ratios decide where an allocation *fails* here,
            # so a recording without them cannot be read.
            "watermark": {
                name: os.environ.get(name)
                for name in ("PYTORCH_MPS_HIGH_WATERMARK_RATIO",
                             "PYTORCH_MPS_LOW_WATERMARK_RATIO")
            },
        }


def _mps_gpu_name() -> Optional[str]:
    """`Apple M3 Max (128 GB)`, as the worker and `vramrec.py` both spell it."""
    try:
        chip = subprocess.run(["/usr/sbin/sysctl", "-n",
                               "machdep.cpu.brand_string"],
                              capture_output=True, text=True, timeout=5.0)
        size = subprocess.run(["/usr/sbin/sysctl", "-n", "hw.memsize"],
                              capture_output=True, text=True, timeout=5.0)
        gib = int(size.stdout.strip()) / (1024 ** 3)
        return f"{chip.stdout.strip()} ({max(int(gib + 0.5), 1)} GB)"
    except Exception:
        return None


class RamBackend(Backend):
    name = "ram"

    def __init__(self, chunk_mb: int) -> None:
        import numpy  # noqa: PLC0415

        self.numpy = numpy
        self._chunk_bytes = chunk_mb * MIB

    def chunk_bytes(self) -> int:
        return self._chunk_bytes

    def alloc(self) -> Any:
        block = self.numpy.empty(self._chunk_bytes, dtype=self.numpy.uint8)
        block[:] = 1  # touch every page
        return block

    def release(self, chunks: List[Any]) -> None:
        chunks.clear()

    def touch(self, chunks: List[Any]) -> int:
        """One byte written per page, not per byte.

        Marking the page referenced is the whole job, and a page-strided
        write costs a `PAGE_BYTES`-th of the memory traffic of a full pass --
        which matters when the thing being held is tens of GiB and the
        machine under test is also running the job being measured.
        """
        touched = 0
        for block in chunks:
            block[::PAGE_BYTES] = 1
            touched += block.nbytes
        return int(touched // MIB)

    roots = rocm_sysfs.Roots()

    def free_total_mb(self) -> Tuple[Optional[int], Optional[int]]:
        # The free RAM the product's CPU device reads: MemAvailable less
        # SReclaimable, within the commit and cgroup room on Linux.
        available = rocm_sysfs.ram_available_mb(self.roots)
        if available is not None:
            return available, rocm_sysfs.ram_total_mb(self.roots)
        info = _meminfo()
        available = info.get("MemAvailable")
        return (None if available is None
                else max(0, available - info.get("SReclaimable", 0)),
                info.get("MemTotal"))

    def own_mb(self) -> Optional[int]:
        try:
            with open(f"/proc/{os.getpid()}/status", encoding="utf-8") as handle:
                for line in handle:
                    if line.startswith("VmRSS:"):
                        return int(int(line.split()[1]) / 1024)
        except OSError:
            # No /proc: macOS and Windows answer the same question through
            # psutil, and a hog that cannot price itself is still a hog.
            try:
                import psutil  # type: ignore

                return int(psutil.Process(os.getpid()).memory_info().rss // MIB)
            except Exception:
                return None
        return None

    def describe(self) -> Dict[str, Any]:
        return {"device": None, "numpy": self.numpy.__version__}


def _meminfo() -> Dict[str, int]:
    out: Dict[str, int] = {}
    try:
        with open("/proc/meminfo", encoding="utf-8") as handle:
            for line in handle:
                name, _, rest = line.partition(":")
                parts = rest.split()
                if parts:
                    try:
                        out[name] = int(int(parts[0]) / 1024)
                    except ValueError:
                        continue
    except OSError:
        # macOS first: psutil's `available` there is the reading `leave-free`
        # must not price against (see `_vm_stat_mb`).
        out.update(_vm_stat_mb())
        if out:
            return out
        try:
            import psutil  # type: ignore

            virt = psutil.virtual_memory()
            out["MemTotal"] = int(virt.total // MIB)
            out["MemAvailable"] = int(virt.available // MIB)
        except Exception:
            pass
    return out


def _vm_stat_mb() -> Dict[str, int]:
    """macOS RAM in MiB, from `vm_stat` + two `sysctl`s.

    "Available" is `hw.memsize - wired - compressor - anonymous pageable`, the
    memory Activity Monitor calls used and the same formula the server and the
    worker read from `host_statistics64`. It is **not** `free + speculative +
    inactive`, which is what psutil reports on macOS: that counts another
    process's held pages once ageing moves them onto the inactive queue, so a
    `leave-free 20480` leg priced against it left ~11 800 MiB free instead of
    20 480.
    """
    if sys.platform != "darwin":
        return {}
    try:
        stat = subprocess.run(["/usr/bin/vm_stat"], capture_output=True,
                              text=True, timeout=5.0).stdout
        size = subprocess.run(["/usr/sbin/sysctl", "-n", "hw.memsize"],
                              capture_output=True, text=True, timeout=5.0)
        # The counter `host_statistics64` fills `internal_page_count` from:
        # every process's anonymous pages on the pageable queues, wired ones
        # excluded, so nothing below is counted twice.
        internal = subprocess.run(
            ["/usr/sbin/sysctl", "-n", "vm.page_pageable_internal_count"],
            capture_output=True, text=True, timeout=5.0)
    except Exception:
        return {}
    try:
        total_bytes = int(size.stdout.strip())
        anonymous_pages = int(internal.stdout.strip())
    except ValueError:
        return {}
    return _mac_available_mb(stat, total_bytes, anonymous_pages)


def _mac_available_mb(stat: str, total_bytes: int,
                      anonymous_pages: int) -> Dict[str, int]:
    """The arithmetic of [`_vm_stat_mb`], over readings already taken."""
    page = 4096
    pages: Dict[str, int] = {}
    for line in stat.splitlines():
        if "page size of" in line:
            for token in line.replace(".", " ").split():
                if token.isdigit():
                    page = int(token)
                    break
            continue
        name, _, rest = line.partition(":")
        digits = rest.strip().rstrip(".")
        if digits.isdigit():
            pages[name.strip().lower()] = int(digits)
    if not pages:
        return {}
    taken = (pages.get("pages wired down", 0)
             + pages.get("pages occupied by compressor", 0)
             + anonymous_pages)
    total_mb = int(total_bytes // MIB)
    return {"MemTotal": total_mb,
            "MemAvailable": max(0, total_mb - int(taken * page // MIB))}


# --- Schedules: elapsed s -> (target MiB, or None for leave-free; phase) --


class Schedule:
    kind = "?"
    finite = False

    def target(self, elapsed: float) -> Tuple[Optional[int], Optional[int], str]:
        """(absolute_mb, leave_free_mb, phase): one of the first two is set,
        or both are None, meaning "release everything"."""
        raise NotImplementedError

    def describe(self) -> Dict[str, Any]:
        return {"kind": self.kind}

    def done(self, elapsed: float) -> bool:
        return False


class Hold(Schedule):
    kind = "hold"

    def __init__(self, mb: int) -> None:
        self.mb = mb

    def target(self, elapsed: float):
        return self.mb, None, "hold"

    def describe(self):
        return {"kind": self.kind, "mb": self.mb}


class Idle(Schedule):
    kind = "idle"

    def target(self, elapsed: float):
        return 0, None, "idle"


class LeaveFree(Schedule):
    kind = "leave-free"

    def __init__(self, mb: int) -> None:
        self.mb = mb

    def target(self, elapsed: float):
        return None, self.mb, "leave-free"

    def describe(self):
        return {"kind": self.kind, "leave_free_mb": self.mb}


class Step(Schedule):
    kind = "step"
    finite = True

    def __init__(self, steps: List[Tuple[int, float]]) -> None:
        self.steps = steps
        self.total = sum(seconds for _, seconds in steps)

    def target(self, elapsed: float):
        acc = 0.0
        for index, (mb, seconds) in enumerate(self.steps):
            acc += seconds
            if elapsed < acc:
                return mb, None, f"step[{index}]={mb}MiB"
        mb = self.steps[-1][0] if self.steps else 0
        return mb, None, "step[end]"

    def done(self, elapsed: float) -> bool:
        return elapsed >= self.total

    def describe(self):
        return {"kind": self.kind, "steps": self.steps}


class Ramp(Schedule):
    kind = "ramp"
    finite = True

    def __init__(self, start: int, end: int, seconds: float) -> None:
        self.start, self.end, self.seconds = start, end, max(0.001, seconds)

    def target(self, elapsed: float):
        frac = min(1.0, elapsed / self.seconds)
        return int(round(self.start + (self.end - self.start) * frac)), None, "ramp"

    def done(self, elapsed: float) -> bool:
        return elapsed >= self.seconds

    def describe(self):
        return {"kind": self.kind, "from_mb": self.start,
                "to_mb": self.end, "seconds": self.seconds}


class Spike(Schedule):
    kind = "spike"

    def __init__(self, mb: int, every: float, hold: float, base_mb: int) -> None:
        self.mb, self.every, self.hold, self.base = mb, max(0.001, every), hold, base_mb

    def target(self, elapsed: float):
        phase = elapsed % self.every
        if phase < self.hold:
            return self.mb, None, "spike"
        return self.base, None, "base"

    def describe(self):
        return {"kind": self.kind, "mb": self.mb, "every_s": self.every,
                "for_s": self.hold, "base_mb": self.base}


class Oscillate(Schedule):
    kind = "oscillate"

    def __init__(self, lo: int, hi: int, period: float) -> None:
        self.lo, self.hi, self.period = lo, hi, max(0.001, period)

    def target(self, elapsed: float):
        high = int(elapsed // self.period) % 2 == 1
        return (self.hi if high else self.lo), None, "hi" if high else "lo"

    def describe(self):
        return {"kind": self.kind, "lo_mb": self.lo, "hi_mb": self.hi,
                "half_period_s": self.period}


# --- Hog -------------------------------------------------------------------


class Hog:
    def __init__(self, backend: Backend, schedule: Schedule, args: argparse.Namespace) -> None:
        self.backend = backend
        self.schedule = schedule
        self.args = args
        self.chunks: List[Any] = []
        self.lock = threading.RLock()
        self.override: Optional[str] = None
        self.override_mb: int = 0
        self.oom = 0
        self.last_error: Optional[str] = None
        self.seq = 0
        self.started = time.monotonic()
        self.phase = "init"
        self.target_mb = 0
        self._last_free_eval = -1e9
        self._leave_free_target: Optional[int] = None
        #: the free level a leave-free target was solved for, else None
        self.leave_mb: Optional[int] = None
        #: a `/set` with `pin=1`: its leave-free target is solved once
        self.pinned = False
        # Re-touch bookkeeping (see `touch`).
        self.touch_period = float(getattr(args, "touch_period", 0.0) or 0.0)
        self._touch_cursor = 0
        self.touched_mb_total = 0
        self.touch_sweeps = 0

    # -- state ------------------------------------------------------------
    @property
    def held_mb(self) -> int:
        return int(len(self.chunks) * self.backend.chunk_bytes() // MIB)

    def state(self) -> Dict[str, Any]:
        free_mb, total_mb = self.backend.free_total_mb()
        state = {
            "schema": "hog/1",
            "kind": "state",
            "seq": self.seq,
            "t_mono": round(time.monotonic() - self.started, 6),
            "t_wall": round(time.time(), 6),
            "iso": _now_iso(),
            "pid": os.getpid(),
            "backend": self.backend.name,
            "target_mb": self.target_mb,
            "held_mb": self.held_mb,
            "chunks": len(self.chunks),
            "free_mb": free_mb,
            "total_mb": total_mb,
            "own_mb": self.backend.own_mb(),
            "override": self.override,
            "phase": self.phase,
            "oom": self.oom,
            "last_error": self.last_error,
        }
        if self.touch_period > 0:
            state["touched_mb_total"] = self.touched_mb_total
            state["touch_sweeps"] = self.touch_sweeps
        return state

    # -- allocation -------------------------------------------------------
    def apply(self, want_mb: int, emit=None) -> None:  # noqa: ANN001
        """Move the held amount towards `want_mb`.

        `emit`, when given, gets a `"progress"` state record every
        `--progress-every` seconds while an allocation is still in flight, so
        a slow ramp-up is recorded rather than being a gap.
        """
        chunk_mb = max(1, self.backend.chunk_bytes() // MIB)
        want_chunks = max(0, int(round(want_mb / chunk_mb)))
        last_emit = time.monotonic()
        with self.lock:
            if want_chunks < len(self.chunks):
                # Drop the excess, then hand the pages back so the driver
                # sees the release.
                del self.chunks[want_chunks:]
                self.backend.reclaim()
                return
            # Where allocating past physical memory succeeds (WSL, WDDM's
            # system-memory fallback) no failure ends the fill; free reaching
            # the level does, and what is held then is the target. The level
            # is the leave-free level or `--min-free-mb`, whichever is higher.
            # Free is re-read once `read_every` MiB has been taken since the
            # last read, so after a reading above the level the hog takes
            # less than `read_every` plus one chunk; what others allocate
            # meanwhile adds to that.
            level = max(self.leave_mb or 0, self.args.min_free_mb)
            read_every = min(1024, max(chunk_mb, level // 4))
            unread_mb = read_every  # the first chunk reads free
            while len(self.chunks) < want_chunks:
                if _stop.is_set():
                    return
                if ((self.leave_mb is not None or level)
                        and unread_mb >= read_every):
                    unread_mb = 0
                    free_mb, _ = self.backend.free_total_mb()
                    if free_mb is not None and free_mb <= level:
                        self._leave_free_target = self.target_mb = self.held_mb
                        return
                try:
                    self.chunks.append(self.backend.alloc())
                except Exception as exc:  # OOM or any allocator failure
                    self.oom += 1
                    self.last_error = f"{type(exc).__name__}: {exc}"
                    # Back off: hold what we got and stop trying this tick.
                    self.backend.reclaim()
                    return
                unread_mb += chunk_mb
                if emit is not None and (
                    time.monotonic() - last_emit >= self.args.progress_every
                ):
                    record = self.state()
                    record["kind"] = "progress"
                    emit(record)
                    last_emit = time.monotonic()

    def touch(self, tick_s: float) -> int:
        """Re-touch a slice of the held chunks. MiB touched this tick.

        Holding memory is not the same as keeping it *counted* on macOS: an
        allocation touched once and then left alone ages onto the inactive
        queue, which every free reading here -- ours, the worker's and the
        gateway's -- counts as available. The fix is to keep
        using it, and the useful rate is "every held chunk once per
        `--touch-period`", not "every chunk every tick": the ageing window is
        minutes and the same machine is running the job being measured, so a
        full re-fill of tens of GiB twice a second would be measuring the
        hog's bandwidth rather than the ledger's behaviour.

        The cursor persists across ticks, so the sweep is round-robin and a
        chunk allocated late is reached in the same period as the first one.
        """
        if self.touch_period <= 0:
            return 0
        with self.lock:
            count = len(self.chunks)
            if count == 0:
                return 0
            share = max(1, int(round(count * tick_s / self.touch_period)))
            share = min(share, count)
            start = self._touch_cursor % count
            end = start + share
            slice_ = (self.chunks[start:end] if end <= count
                      else self.chunks[start:] + self.chunks[:end - count])
            if end >= count:
                self.touch_sweeps += 1
            self._touch_cursor = end % count
            try:
                touched = self.backend.touch(slice_)
            except Exception as exc:  # a dead device must not kill the hog
                self.last_error = f"touch: {type(exc).__name__}: {exc}"
                return 0
        self.touched_mb_total += touched
        return touched

    def release_all(self) -> None:
        with self.lock:
            self.backend.release(self.chunks)

    # -- schedule ---------------------------------------------------------
    def resolve_target(self, elapsed: float) -> int:
        self.leave_mb = None
        if self.override == "mb":
            self.phase = "override:mb"
            return self.override_mb
        if self.override == "leave_free":
            self.phase = "override:leave-free"
            self.leave_mb = self.override_mb
            return self._leave_free(self.override_mb)
        absolute, leave_free, phase = self.schedule.target(elapsed)
        self.phase = phase
        if leave_free is not None:
            self.leave_mb = leave_free
            return self._leave_free(leave_free)
        return int(absolute or 0)

    def _leave_free(self, leave_mb: int) -> int:
        now = time.monotonic()
        if self._leave_free_target is not None and (
            self.pinned or now - self._last_free_eval < self.args.reeval
        ):
            return self._leave_free_target
        free_mb, _ = self.backend.free_total_mb()
        self._last_free_eval = now
        if free_mb is None:
            self._leave_free_target = self.held_mb
            return self._leave_free_target
        # Re-solve from where we actually are: hold what we hold, plus
        # whatever free memory exceeds the amount we were told to leave.
        self._leave_free_target = max(0, self.held_mb + (free_mb - leave_mb))
        return self._leave_free_target


# --- HTTP control ----------------------------------------------------------


def make_handler(hog: Hog):  # noqa: ANN201
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):  # silence the default stderr spam
            return

        def _reply(self, code: int, payload: Dict[str, Any]) -> None:
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # noqa: N802
            path = urlparse(self.path).path
            if path in ("/state", "/"):
                self._reply(200, hog.state())
            else:
                self._reply(404, {"error": "unknown path", "path": path})

        def do_POST(self):  # noqa: N802
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            path = parsed.path
            if path == "/set":
                if "mb" in query:
                    hog.override, hog.override_mb = "mb", int(float(query["mb"][0]))
                    hog._leave_free_target = None
                    hog._last_free_eval = -1e9
                elif "leave_free" in query:
                    hog.override, hog.override_mb = "leave_free", int(float(query["leave_free"][0]))
                    hog._leave_free_target = None
                    hog._last_free_eval = -1e9
                else:
                    self._reply(400, {"error": "need ?mb= or ?leave_free="})
                    return
                hog.pinned = "pin" in query
                self._reply(200, hog.state())
            elif path == "/resume":
                hog.override, hog.pinned = None, False
                hog._leave_free_target = None
                hog._last_free_eval = -1e9
                self._reply(200, hog.state())
            elif path == "/stop":
                self._reply(200, {"stopping": True, **hog.state()})
                _stop.set()
            else:
                self._reply(404, {"error": "unknown path", "path": path})

    return Handler


# --- CLI -------------------------------------------------------------------


def parse_steps(values: List[str]) -> List[Tuple[int, float]]:
    steps: List[Tuple[int, float]] = []
    for value in values:
        mb_str, _, sec_str = value.partition(",")
        if not sec_str:
            raise SystemExit(f"hog: step {value!r} must be MB,SECONDS")
        steps.append((int(float(mb_str)), float(sec_str)))
    return steps


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="External memory pressure generator (GPU, MPS or RAM).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog="Schedules: hold, step, ramp, spike, oscillate, leave-free, idle.",
    )
    parser.add_argument("--target", choices=("gpu", "ram", "mps"),
                        default="gpu",
                        help="gpu: CUDA/HIP tensors; mps: Apple Silicon "
                             "tensors on the unified device; ram: numpy")
    parser.add_argument("--device", type=int, default=0,
                        help="CUDA device index (--target gpu)")
    parser.add_argument("--chunk-mb", type=int, default=128,
                        help="allocation granularity in MiB")
    parser.add_argument("--tick", type=float, default=0.5,
                        help="seconds between schedule evaluations")
    parser.add_argument("--touch-period", type=float, default=None,
                        help="seconds in which every held chunk is re-touched "
                             f"once ({SUGGESTED_TOUCH_PERIOD_S:g} is a "
                             "reasonable value to try); 0, the default "
                             "everywhere, disables it. macOS ages idle pages "
                             "onto the inactive queue and reads them as free, "
                             "but re-touching measured no better there and "
                             "worse on --target mps -- see default_touch_period")
    parser.add_argument("--reeval", type=float, default=2.0,
                        help="seconds between leave-free re-evaluations")
    parser.add_argument("--min-free-mb", type=int, default=0,
                        help="take no more once free is at or below this, "
                             "whatever the schedule asks")
    parser.add_argument("--progress-every", type=float, default=2.0,
                        help="seconds between `progress` records while a large "
                             "allocation is still in flight")
    parser.add_argument("--duration", type=float, default=None,
                        help="exit after this many seconds")
    parser.add_argument("--port", type=int, default=None,
                        help="HTTP control port on 127.0.0.1")
    parser.add_argument("--out", default=None, help="JSONL log path (default: stdout)")
    parser.add_argument("--hold-at-end", action="store_true",
                        help="keep holding after a finite schedule finishes")
    parser.add_argument("--quiet", action="store_true")

    subs = parser.add_subparsers(dest="schedule", required=True)

    sub = subs.add_parser("hold", help="hold a fixed amount")
    sub.add_argument("mb", type=int)

    sub = subs.add_parser("step", help="a list of MB,SECONDS steps")
    sub.add_argument("steps", nargs="+", metavar="MB,SECONDS")

    sub = subs.add_parser("ramp", help="linear ramp between two levels")
    sub.add_argument("from_mb", type=int)
    sub.add_argument("to_mb", type=int)
    sub.add_argument("seconds", type=float)

    sub = subs.add_parser("spike", help="periodic spike above a base level")
    sub.add_argument("mb", type=int)
    sub.add_argument("--every", type=float, required=True, help="period in seconds")
    sub.add_argument("--for", dest="hold_s", type=float, required=True,
                     help="spike duration in seconds")
    sub.add_argument("--base-mb", type=int, default=0)

    sub = subs.add_parser("oscillate", help="square wave between two levels")
    sub.add_argument("lo_mb", type=int)
    sub.add_argument("hi_mb", type=int)
    sub.add_argument("--period", type=float, required=True,
                     help="seconds per half-cycle")

    sub = subs.add_parser("leave-free", help="hold so that exactly N MiB stays free")
    sub.add_argument("mb", type=int)

    subs.add_parser("idle", help="allocate nothing; drive it over HTTP")
    return parser


def default_touch_period(target: str, darwin: bool = IS_DARWIN) -> float:
    """Off everywhere, because re-touching was measured and does not help.

    The problem is real: macOS ages a process's touched-then-idle pages onto
    the inactive queue, and `free + inactive` is what psutil's `available` --
    and so the worker's `min(recommended_max, ram_available)` and the
    gateway's `external_mb` -- call free, so a hog that releases nothing reads
    as if it were releasing steadily. Re-touching is the
    obvious fix and it was tried, on an M3 Max, two 150 s legs back to back
    with `vm_stat` sampled from outside:

    * `--target mps hold 24576`, chunk 512 MiB. Without the sweep the hog's
      own `free_mb` rose **+1.45 GiB/min** with `held_mb` and
      `driver_allocated` both flat; **with** a 20 s sweep re-filling every
      chunk it rose **+3.4 GiB/min** and `Pages inactive` grew 8 709 MiB
      against 2 629. A `fill_` is a GPU-side write into a Metal buffer, whose
      pages are not the process's own anonymous pages, so it never puts them
      back on the active queue -- and it costs something that makes the
      reading worse.
    * `--target ram hold 12288`, whose touch is a real CPU write of one byte
      per page: **+569 MiB/min** without against **+518 MiB/min** with, i.e.
      unchanged inside the drift of a laptop that is not idle. The RAM hog
      decays far more slowly than the MPS one to begin with, which is why
      the pass's S4a `--target ram` leg held its pressure for a whole job
      while the `--target mps` legs did not.

    So `--touch-period` exists, records what it did, and is **opt-in**: a
    default that costs bandwidth and buys nothing does not belong in a
    measurement tool. The MPS decay needs a fix somewhere other than the hog.
    """
    del target, darwin  # the decision is platform-independent, for now
    return 0.0


def build_schedule(args: argparse.Namespace) -> Schedule:
    name = args.schedule
    if name == "hold":
        return Hold(args.mb)
    if name == "step":
        return Step(parse_steps(args.steps))
    if name == "ramp":
        return Ramp(args.from_mb, args.to_mb, args.seconds)
    if name == "spike":
        return Spike(args.mb, args.every, args.hold_s, args.base_mb)
    if name == "oscillate":
        return Oscillate(args.lo_mb, args.hi_mb, args.period)
    if name == "leave-free":
        return LeaveFree(args.mb)
    return Idle()


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    if hasattr(signal, "SIGBREAK"):
        # Windows has no SIGTERM a parent can send: `legs.py` stops a recorder
        # with CTRL_BREAK, which arrives here. Without this the process is
        # killed instead and the last buffered samples are lost.
        signal.signal(signal.SIGBREAK, _handle_signal)  # type: ignore[attr-defined]

    backend: Backend
    if args.target == "gpu":
        backend = GpuBackend(args.device, args.chunk_mb)
    elif args.target == "mps":
        backend = MpsBackend(args.chunk_mb)
    else:
        backend = RamBackend(args.chunk_mb)
    schedule = build_schedule(args)
    if args.touch_period is None:
        args.touch_period = default_touch_period(args.target)
    hog = Hog(backend, schedule, args)

    sink = open(args.out, "a", encoding="utf-8") if args.out else sys.stdout
    header = {
        "schema": "hog/1",
        "kind": "header",
        "t_wall": round(time.time(), 6),
        "iso": _now_iso(),
        "pid": os.getpid(),
        "argv": sys.argv,
        "target": backend.name,
        "chunk_mb": args.chunk_mb,
        "schedule": schedule.describe(),
        # What is being done to keep the pressure real, and why. A reader of
        # `hog.jsonl` has to be able to tell a run that re-touched from one
        # that did not: on macOS they measure different things.
        "touch": {
            "period_s": args.touch_period,
            "page_bytes": (PAGE_BYTES if args.touch_period > 0
                           and backend.name == "ram" else None),
            "method": (None if args.touch_period <= 0 else
                       "fill_ per chunk" if backend.name == "mps" else
                       "one byte per page"),
            "why": (None if args.touch_period <= 0 else
                    "macOS ages touched-then-idle anonymous pages onto the "
                    "inactive queue, which every free reading counts as "
                    "available (+4.3 GiB/min against a hog holding a "
                    "constant 61 440 MiB)"),
        },
        **backend.describe(),
    }
    sink.write(json.dumps(header) + "\n")
    sink.flush()

    server = None
    if args.port:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(hog))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        if not args.quiet:
            print(f"hog: control on http://127.0.0.1:{args.port}/state", file=sys.stderr)

    if not args.quiet:
        print(
            f"hog: {backend.name} schedule={schedule.kind} pid={os.getpid()} "
            f"chunk={args.chunk_mb}MiB",
            file=sys.stderr,
        )

    deadline = None if args.duration is None else hog.started + args.duration
    try:
        while not _stop.is_set():
            tick_started = time.monotonic()
            elapsed = tick_started - hog.started
            hog.target_mb = hog.resolve_target(elapsed)

            def _emit(record):  # noqa: ANN001, ANN202
                sink.write(json.dumps(record) + "\n")
                sink.flush()

            hog.apply(hog.target_mb, _emit)
            # After `apply`, so a chunk allocated this tick is already in the
            # rotation, and before the state record, so `touched_mb_total`
            # accounts for the sweep the record is reporting.
            hog.touch(args.tick)
            sink.write(json.dumps(hog.state()) + "\n")
            sink.flush()
            hog.seq += 1
            if deadline is not None and time.monotonic() >= deadline:
                break
            if (
                schedule.finite
                and hog.override is None
                and schedule.done(elapsed)
                and not args.hold_at_end
            ):
                break
            sleep_for = args.tick - (time.monotonic() - tick_started)
            if sleep_for > 0:
                _stop.wait(sleep_for)
    finally:
        hog.release_all()
        final = hog.state()
        final["kind"] = "final"
        sink.write(json.dumps(final) + "\n")
        sink.flush()
        if sink is not sys.stdout:
            sink.close()
        if server is not None:
            server.shutdown()
    if not args.quiet:
        print(f"hog: released; {hog.oom} failed allocation(s)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
