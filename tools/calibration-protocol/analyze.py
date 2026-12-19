#!/usr/bin/env python3
"""analyze.py - join one scenario's recordings and print the verdict table.

It joins, by wall-clock timestamp:

    vramrec.jsonl (the independent NVML/RAM oracle), healthrec.jsonl (the
    gateway's own ledger view), hog.jsonl, fds.jsonl (optional), the ledger's
    structured lines in panoptikon.log, calibration.before/after.toml,
    jobs.json (jobs history and/or queue) and ceiling_probe.py's probe*.json.

Usage
-----
    analyze.py --scenario results/<run>/<scenario> [--checks a,b,c]
               [--json verdicts.json] [--plot timeline.png] | --list-checks
    # or override any file individually:
    analyze.py --vramrec a.jsonl --healthrec b.jsonl --log c.log --probe p.json

Options are in `--help`. A scenario declares which verdicts apply by naming
them in `--checks`; a cold-ramp leg must add `--learning`. Exit code 1 if any
selected check FAILs.

Verdicts
--------
    PASS  the threshold held               FAIL  it did not
    WARN  close to a threshold, or the scenario expected the deviation
    INFO  measured and reported, never judged (the report-only rows)
    SKIP  the inputs for this check were not present

Every row prints the numbers behind the verdict, so a threshold missed by a
small margin can be adjudicated by a human rather than by this script.

`SKIP` means *the harness did not record the input*, never "the run produced
no measurement" -- and a SKIP never sets the exit code. So "the store was
never written" is a **result** (WARN, or FAIL under `--learning`), while "no
probe file / no log was given to me" is a **harness omission** (SKIP, with a
pointer to what to pass). `grant_safety` is the check that decides safety, and
it reports WARN, never PASS, without `vramrec.jsonl`.

See tools/calibration-protocol/README.md: "`analyze.py` - the verdict table",
"Checks, one by one", "How a replica is tied to a process".
"""

from __future__ import annotations

import argparse
import bisect
import importlib.util
import itertools
import json
import math
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

# --- Loading ---------------------------------------------------------------


def read_jsonl(path: Optional[Path]) -> List[Dict[str, Any]]:
    if path is None or not path.is_file():
        return []
    rows = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue  # a truncated tail from a killed recorder
    return rows


LOG_LINE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}T[0-9:.]+Z)\s+(?P<level>[A-Z]+)\s+"
    r"(?P<target>[A-Za-z0-9_:.\-]+):\s*(?P<rest>.*)$"
)
FIELD_START = re.compile(r"(?<![\w.])([a-z_][a-z0-9_]*)=")
FIELD = re.compile(r'([a-z_][a-z0-9_]*)=("(?:[^"\\]|\\.)*"|\S+)')
# The gateway colours a terminal-less stdout, so a `docker logs` capture is
# full of escapes that break LOG_LINE on its first field.
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def parse_log(path: Optional[Path]) -> List[Dict[str, Any]]:
    """Parse `tracing_subscriber`'s text format
    `<rfc3339> <LEVEL> <target>: <message> k=v k="v" ...`; the message is
    everything before the first `k=`. ANSI escapes are stripped first."""
    if path is None or not path.is_file():
        return []
    events: List[Dict[str, Any]] = []
    with path.open(encoding="utf-8", errors="replace") as handle:
        for line in handle:
            match = LOG_LINE.match(ANSI.sub("", line).rstrip("\n"))
            if match is None:
                continue
            rest = match.group("rest")
            first = FIELD_START.search(rest)
            message = rest[: first.start()].strip() if first else rest.strip()
            fields: Dict[str, Any] = {}
            if first:
                for key, raw in FIELD.findall(rest[first.start():]):
                    fields[key] = _coerce(raw)
            events.append({
                "ts": match.group("ts"),
                "t_wall": _iso_epoch(match.group("ts")),
                "level": match.group("level"),
                "target": match.group("target"),
                "message": message,
                "fields": fields,
                "line": line.rstrip("\n"),
            })
    return events


def _coerce(raw: str) -> Any:
    if raw.startswith('"') and raw.endswith('"'):
        return raw[1:-1].replace('\\"', '"').replace("\\\\", "\\")
    if raw in ("true", "false"):
        return raw == "true"
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


def _iso_epoch(text: str) -> Optional[float]:
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


FDREC_LINE = re.compile(
    r"^(?P<ts>\S+)\s+fds=(?P<fds>\d+)(?:\s+sockets=(?P<sockets>\d+))?"
    r"(?:\s+limit=(?P<limit>\d+))?\s*$"
)


def read_fds(path: Optional[Path]) -> List[Dict[str, Any]]:
    """Descriptor samples for the gateway process, if anything recorded them.

    No tool in this directory records them; both the plain
    `<iso> fds=N sockets=M [limit=N]` form and a JSONL form with the same keys
    are read. See the README's "Recording file descriptors".
    """
    if path is None or not path.is_file():
        return []
    rows: List[Dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("{"):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
        else:
            match = FDREC_LINE.match(line)
            if match is None:
                continue
            row = {
                "iso": match.group("ts"),
                "fds": int(match.group("fds")),
                "sockets": (int(match.group("sockets"))
                            if match.group("sockets") is not None else None),
                "limit": (int(match.group("limit"))
                          if match.group("limit") is not None else None),
            }
        if row.get("t_wall") is None and row.get("iso"):
            row["t_wall"] = _iso_epoch(str(row["iso"]).replace("Z", "+00:00")
                                       if str(row["iso"]).endswith("Z")
                                       else str(row["iso"]))
        if row.get("fds") is not None:
            rows.append(row)
    return rows


def read_toml(path: Optional[Path]) -> Optional[Dict[str, Any]]:
    if path is None or not path.is_file():
        return None
    import tomllib

    try:
        with path.open("rb") as handle:
            return tomllib.load(handle)
    except Exception as exc:
        return {"__error__": f"{type(exc).__name__}: {exc}"}


def read_json(path: Optional[Path]) -> Optional[Any]:
    if path is None or not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


# --- Context ---------------------------------------------------------------


@dataclass
class Verdict:
    name: str
    verdict: str          # PASS | FAIL | WARN | INFO | SKIP
    detail: str
    numbers: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Context:
    args: argparse.Namespace
    vramrec: List[Dict[str, Any]]
    healthrec: List[Dict[str, Any]]
    hog: List[Dict[str, Any]]
    log: List[Dict[str, Any]]
    before: Optional[Dict[str, Any]]
    after: Optional[Dict[str, Any]]
    jobs: Optional[Any]
    probes: List[Dict[str, Any]]
    fds: List[Dict[str, Any]] = field(default_factory=list)
    # From `legs.json`: each drained `job_end`, or the hog stop, to the next
    # `job_start`, or to the end of the recording.
    idle_spans: List[Tuple[float, float]] = field(default_factory=list)
    # Labels of the hog events that applied no pressure (`_void_hog_events`).
    void_hog_events: List[str] = field(default_factory=list)
    # How far the wall clock stepped during the first job, the one jobs.json
    # records, and that job's monotonic seconds, from `legs.json`.
    clock_step: Optional[Tuple[float, float]] = None
    # `legs.json`'s jobs that did not drain: each `job_end` outcome other
    # than `drained`, and "no job_end" for a job the leg never saw end.
    unfinished_jobs: List[str] = field(default_factory=list)
    # `legs.json` `jobs` rows that jobs.json does not hold (a chain's later
    # models, every resumed round), each with its setter's record or None.
    chained_jobs: List[Dict[str, Any]] = field(default_factory=list)
    # Each S3 restart: when the gateway stopped, and the store snapshot taken
    # before it with its file name (`_restarts`).
    restarts: List[Tuple[float, Optional[Dict[str, Any]], str]] = field(
        default_factory=list)

    def __post_init__(self) -> None:
        self.vram_samples = [row for row in self.vramrec if row.get("kind") == "sample"]
        self.health_samples = [row for row in self.healthrec if row.get("kind") == "sample"]
        self.hog_samples = [row for row in self.hog if row.get("kind") in ("state", "final")]
        self._vram_times = [row["t_wall"] for row in self.vram_samples]
        self._hog_times = [row["t_wall"] for row in self.hog_samples]
        self.worker_re = re.compile(self.args.worker_pattern)
        self.worker_spawns = _worker_spawns(self.log)
        # A worker in a container logs its PID there, which vramrec records as
        # `ns_pid` beside the host PID. A spawn takes the first such process
        # to appear on a GPU after it.
        self._pid_first_seen: Optional[Dict[int, float]] = None
        last: Dict[int, float] = {}
        starts: Dict[int, List[Tuple[float, int]]] = {}
        for sample in self.vram_samples:
            for gpu in sample.get("gpus", []):
                for proc in gpu.get("procs", []):
                    pid, t_wall = proc["pid"], sample["t_wall"]
                    if (proc.get("ns_pid") not in (None, pid)
                            and t_wall - last.get(pid, -math.inf) > PID_REUSE_GAP_S):
                        starts.setdefault(proc["ns_pid"], []).append((t_wall, pid))
                    last[pid] = t_wall
        for spawn in self.worker_spawns:
            floor = spawn["t_wall"] - SPAWN_CLOCK_SLACK_S
            spawn["pid"] = next((pid for t_wall, pid in starts.get(spawn["pid"], [])
                                 if t_wall >= floor), spawn["pid"])
        self.spawned_pids = {spawn["pid"] for spawn in self.worker_spawns}
        self._release_windows: Dict[str, Tuple[List[Tuple[float, float, int, int]],
                                               List[float], List[float]]] = {}
        # Each worker PID spawned before a death line for its model, to the
        # times of those lines.
        self.death_t: Dict[int, List[float]] = {}
        for event in self.log_matching("worker died fatally"):
            for spawn in self.worker_spawns:
                if (event["t_wall"] is not None and spawn["t_wall"] <= event["t_wall"]
                        and spawn["model"] == str(event["fields"].get("model"))):
                    self.death_t.setdefault(spawn["pid"], []).append(event["t_wall"])
        self.vram_tolerance = self._join_tolerance(self._vram_times, self.vramrec)
        self.hog_tolerance = self._join_tolerance(self._hog_times, self.hog)

    def _join_tolerance(self, times: List[float],
                        rows: List[Dict[str, Any]]) -> float:
        """`--join-tolerance`, else twice the median gap between the
        recorder's samples, else twice its header's `interval_s`, else 1.5 s."""
        if getattr(self.args, "join_tolerance", None) is not None:
            return self.args.join_tolerance
        gaps = sorted(later - earlier for earlier, later in zip(times, times[1:]))
        if gaps:
            return 2.0 * gaps[len(gaps) // 2]
        header = next((row for row in rows if row.get("kind") == "header"), {})
        interval = header.get("interval_s")
        if isinstance(interval, (int, float)) and interval > 0:
            return 2.0 * interval
        return 1.5

    def vram_at(self, t_wall: float) -> Optional[Dict[str, Any]]:
        return _nearest(self.vram_samples, self._vram_times, t_wall,
                        self.vram_tolerance)

    def vram_before(self, t_wall: float) -> Tuple[Optional[Dict[str, Any]],
                                                  Optional[Dict[str, Any]]]:
        """The latest oracle sample at or before `t_wall`, if it is at most
        the join tolerance old, and the sample after it."""
        index = bisect.bisect_right(self._vram_times, t_wall)
        if index == 0 or t_wall - self._vram_times[index - 1] > self.vram_tolerance:
            return None, None
        after = self.vram_samples[index] if index < len(self.vram_samples) else None
        return self.vram_samples[index - 1], after

    def hog_at(self, t_wall: float) -> Optional[Dict[str, Any]]:
        return _nearest(self.hog_samples, self._hog_times, t_wall,
                        self.hog_tolerance)

    def released_mb(self, uuid: str, start: float, end: float,
                    readings: Tuple[float, ...]) -> int:
        """MiB freed on this GPU that `used` may not have shown yet: another
        process's release window meeting `[start, end]`, or one of our workers'
        holding one of `readings`. The README's oracle_agreement row says how
        long a window lasts."""
        if uuid not in self._release_windows:
            rows = [(sample["t_wall"], gpu) for sample in self.vram_samples
                    for gpu in [self.oracle_gpu(sample, uuid)]
                    if gpu is not None and gpu.get("used_mb") is not None
                    and not gpu.get("error")]
            unattributed = [_unattributed_mb(gpu) for _, gpu in rows]
            windows = []
            for index in range(1, len(rows)):
                (t_before, before), (t_shown, shown) = rows[index - 1], rows[index]
                now = {proc["pid"]: proc.get("used_mb")
                       for proc in shown.get("procs") or []}
                ours = others = 0
                opened = t_before
                unreadable = shown.get("unreadable_pids") or []
                for proc in before.get("procs") or []:
                    held, later = proc.get("used_mb"), now.get(proc["pid"], 0)
                    # An unreadable PID's figure is unknown, not fallen.
                    if (held is None or later is None or later >= held
                            or proc["pid"] in unreadable):
                        continue
                    if self.is_ours(proc):
                        ours += int(held) - int(later)
                        if proc["pid"] not in now:
                            opened = min([opened] + [
                                died for died in self.death_t.get(proc["pid"], [])
                                if died >= t_shown - WORKER_TEARDOWN_MAX_S])
                    else:
                        others += int(held) - int(later)
                if ours + others <= 0:
                    continue
                end_t = t_shown + (ours + others) / 1024 * RELEASE_LAG_S_PER_GIB
                level = unattributed[index - 1] + allowance_mb(shown.get("total_mb"))
                cap = end_t + RELEASE_DRAIN_MAX_S
                drained = cap
                for later in range(index, len(rows)):
                    if rows[later][0] >= cap:
                        break
                    if unattributed[later] <= level:
                        drained = rows[later][0]
                        break
                windows.append((opened, max(end_t, drained), ours, others))
            # Sorted by opening, with the latest close up to each window.
            windows.sort()
            self._release_windows[uuid] = (
                windows, [window[0] for window in windows],
                list(itertools.accumulate((window[1] for window in windows), max)))
        windows, opens, reach = self._release_windows[uuid]
        windows = windows[bisect.bisect_left(reach, min(start, *readings)):
                          bisect.bisect_left(opens, max(end, *readings))]
        return sum(others for opened, closed, _, others in windows
                   if opened < end and closed >= start) + sum(
            ours for opened, closed, ours, _ in windows
            if any(opened < t <= closed for t in readings))

    def hog_moved_mb(self, uuid: str, readings: Tuple[float, float]) -> int:
        """How far what hog.py held on this GPU may have changed between the
        two reading times, each bounded by the hog rows either side of it."""
        header = next((row for row in self.hog if row.get("kind") == "header"), {})
        if header.get("target", "gpu") != "gpu" or header.get("gpu_uuid") != uuid:
            return 0

        def held_near(t: float) -> List[int]:
            """`held_mb` from the last hog row before `t` to the first after it."""
            rows = self.hog_samples[max(0, bisect.bisect_left(self._hog_times, t) - 1):
                                    bisect.bisect_right(self._hog_times, t) + 1]
            return [row.get("held_mb") or 0 for row in rows]

        first, second = held_near(readings[0]), held_near(readings[1])
        return max((abs(a - b) for a in first for b in second), default=0)

    def oracle_gpu(self, sample: Dict[str, Any], uuid: str) -> Optional[Dict[str, Any]]:
        for gpu in sample.get("gpus", []):
            if gpu.get("uuid") == uuid:
                return gpu
        return None

    def our_pids_mb(self, gpu: Dict[str, Any]) -> Tuple[int, List[int]]:
        """Sum of NVML per-process usage for PIDs that are our workers.

        A PID is ours on any of three routes: a `spawned an inferio worker`
        line named it; its cmdline matches `--worker-pattern`; or its environ
        carries BOTH `INFERIO_WORKER` and `PANOPTIKON_DEVICE_PIN` (the pair
        the orchestrator sets, which `ceiling_probe.py` and `hog.py` lack).
        See the README's "How a replica is tied to a process".
        """
        total = 0
        pids: List[int] = []
        for proc in gpu.get("procs", []):
            if not self.is_ours(proc):
                continue
            pids.append(proc["pid"])
            if proc.get("used_mb"):
                total += int(proc["used_mb"])
        return total, pids

    def is_ours(self, proc: Dict[str, Any]) -> bool:
        """Whether a process row is one of our workers (see `our_pids_mb`)."""
        env = proc.get("env") or {}
        return proc["pid"] in self.spawned_pids or bool(
            self.worker_re.search(proc.get("cmdline") or "")
        ) or ("PANOPTIKON_DEVICE_PIN" in env and "INFERIO_WORKER" in env)

    def pid_first_seen(self) -> Dict[int, float]:
        """The first oracle sample in which each PID held memory on any GPU.

        NVML lists a process from its first allocation, so this is a lower
        bound on "was this PID there before the replica under test was
        spawned?". "Each PID" is really each *residency*: a pid absent from
        every GPU for longer than `PID_REUSE_GAP_S` and back is a new process.
        """
        if self._pid_first_seen is None:
            first: Dict[int, float] = {}
            last: Dict[int, float] = {}
            for sample in self.vram_samples:  # in time order
                t_wall = sample["t_wall"]
                for gpu in sample.get("gpus", []):
                    for proc in gpu.get("procs", []):
                        pid = proc["pid"]
                        if (pid not in last
                                or t_wall - last[pid] > PID_REUSE_GAP_S):
                            first[pid] = t_wall
                        last[pid] = t_wall
            self._pid_first_seen = first
        return self._pid_first_seen

    def replica_spawn(self, model: str,
                      admitted_t: float) -> Optional[Dict[str, Any]]:
        """The spawn record of the worker process behind this replica, if known.

        The latest such line `_worker_spawns` could tie to this model and that
        precedes the admission; `None` when the log carries none, and the
        caller must then say so rather than pretend the cross-check ran.
        """
        best: Optional[Dict[str, Any]] = None
        for spawn in self.worker_spawns:
            if spawn["model"] != model or spawn["t_wall"] > admitted_t:
                continue
            if best is None or spawn["t_wall"] > best["t_wall"]:
                best = spawn
        return best

    def attribute_replica_pid(
        self, pids: List[int], admitted_t: float, spawn_t: Optional[float],
        spawn_pid: Optional[int] = None,
    ) -> Tuple[Optional[int], Optional[str]]:
        """Which of our PIDs on the GPU is the replica that was just admitted.

        The pid the spawn line states, when it states one. Otherwise the
        freshest sighting inside [spawn, admission]; several equally plausible
        candidates decline the row rather than guess. Returns `(pid, None)` or
        `(None, why)`. See the README's "How a replica is tied to a process".
        """
        first = self.pid_first_seen()
        if spawn_pid is not None and (spawn_pid in pids
                                      or first.get(spawn_pid) is not None):
            return spawn_pid, None
        floor_t = None if spawn_t is None else spawn_t - SPAWN_CLOCK_SLACK_S
        candidates = [(first[pid], pid) for pid in pids
                      if first.get(pid) is not None
                      and (floor_t is None or first[pid] >= floor_t)]
        if not candidates:
            return None, (f"none of the {len(pids)} worker PIDs on the GPU "
                          "was first sighted at or after this replica's spawn "
                          "line, so the replica that loaded is not "
                          "attributable in the oracle")
        resident = [pair for pair in candidates if pair[0] <= admitted_t]
        if resident:
            return max(resident)[1], None
        if len(candidates) == 1:
            return candidates[0][1], None
        return None, (f"none of the {len(pids)} worker PIDs on the GPU was "
                      "sighted before the admission -- the oracle first saw "
                      "them all afterwards -- so which one loaded is not "
                      "attributable")

    def replica_departed_t(self, model: str, uuid: str,
                           admitted_t: float) -> Optional[float]:
        """When this model's replica left the GPU, if the recording says.

        Whichever comes first of the `credited a departed replica's footprint`
        line for this model/GPU and the first health sample at or after the
        admission that no longer lists it. Either ends the window in which the
        per-process figure is still `base_mb`.
        """
        end: Optional[float] = None
        for event in self.log:
            if not event["message"].startswith(DEPARTED_REPLICA):
                continue
            fields = event["fields"]
            if str(fields.get("model")) != model or str(fields.get("gpu")) != uuid:
                continue
            t_wall = event["t_wall"]
            if t_wall is None or t_wall < admitted_t:
                continue
            end = t_wall if end is None else min(end, t_wall)
            break
        for sample in self.health_samples:
            if sample["t_wall"] < admitted_t:
                continue
            resident = any(
                entry.get("inference_id") == model
                and any(replica_gpu_key(sample.get("health"), replica) == uuid
                        for replica in entry.get("replicas") or [])
                for entry in (sample.get("health") or {}).get("models") or []
            )
            if not resident:
                end = (sample["t_wall"] if end is None
                       else min(end, sample["t_wall"]))
                break
        return end

    def log_events(self, message: str) -> List[Dict[str, Any]]:
        return [event for event in self.log if event["message"] == message]

    def log_matching(self, needle: str) -> List[Dict[str, Any]]:
        return [event for event in self.log if needle in event["message"]]

    def idle_cutoff(self) -> Optional[float]:
        if not self.health_samples:
            return None
        return self.health_samples[-1]["t_wall"] - self.args.idle_window


SPAWN_PID = re.compile(r"(\d+)")
CONFIGURED_AS = "Configured as "
# What the spawn line carries when the worker is prewarmed, not claimed.
UNCONFIGURED_WORKER = "<unconfigured>"
DEPARTED_REPLICA = "credited a departed replica's footprint"
# One INFO per window settled as an OOM negative, carrying `source`, `trust`,
# `exception`, `free_mb_at_failure`, `grant_mb`, `oom_samples`; prefix match.
OOM_TIER_LINE = "classified this window as an out-of-memory negative"
# DEBUG, carrying `deflation` after a repayment for elapsed time; prefix match.
DEFLATION_REPAID_LINE = "repaid deflation by elapsed time"

# A pid absent this long and then back is read as a different process.
PID_REUSE_GAP_S = 60.0

# Slack on "sighted before its own worker was forked": enough for an NTP step,
# far too little for a genuinely older PID.
SPAWN_CLOCK_SLACK_S = 2.0


def _worker_spawns(log: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Every `spawned an inferio worker` line, with the model it went on to be.

    A spawn line stating `inference_id=` beside `pid=` is the only pairing
    that cannot be wrong, and is used as-is. The `Configured as` queue below
    is the fallback, FIFO per impl class and fail-closed: such a line arriving
    with more than one spawn of its class pending marks the whole queue
    ambiguous, and an ambiguous spawn never takes a model. See the README's
    "How a replica is tied to a process".
    """
    spawns: List[Dict[str, Any]] = []
    pending: Dict[str, List[Dict[str, Any]]] = {}
    for event in log:
        worker = str(event["fields"].get("worker"))
        if event["message"] == "spawned an inferio worker":
            match = SPAWN_PID.search(str(event["fields"].get("pid", "")))
            if match is None or event["t_wall"] is None:
                continue
            stated = str(event["fields"].get("inference_id", "")).strip()
            if stated in ("", UNCONFIGURED_WORKER, "None"):
                stated = None
            spawn = {"pid": int(match.group(1)), "worker": worker,
                     "t_wall": event["t_wall"], "model": stated,
                     "ambiguous": False}
            spawns.append(spawn)
            pending.setdefault(worker, []).append(spawn)
            continue
        index = event["message"].find(CONFIGURED_AS)
        if index < 0:
            continue
        queue = pending.get(worker)
        if not queue:
            continue
        if len(queue) > 1:
            # Two of this class in the air and the log cannot say which.
            for spawn in queue:
                spawn["ambiguous"] = True
        head = queue.pop(0)
        if not head["ambiguous"] and head["model"] is None:
            head["model"] = event["message"][index + len(CONFIGURED_AS):].strip()
    return spawns


def _nearest(rows: List[Dict[str, Any]], times: List[float], target: float,
             tolerance: float) -> Optional[Dict[str, Any]]:
    if not rows:
        return None
    index = bisect.bisect_left(times, target)
    best = None
    best_dt = None
    for candidate in (index - 1, index, index + 1):
        if 0 <= candidate < len(rows):
            dt = abs(times[candidate] - target)
            if best_dt is None or dt < best_dt:
                best, best_dt = rows[candidate], dt
    if best_dt is None or best_dt > tolerance:
        return None
    return best


def _at_or_after(rows: List[Dict[str, Any]], times: List[float], target: float,
                 tolerance: float) -> Optional[Dict[str, Any]]:
    """The first sample at or after `target`, else the nearest one before it.

    `_nearest` is wrong for a quantity still *rising* at `target`: NVML's
    per-process figure climbs throughout a load while `base_mb` is reported
    only once it finished, so a sample just before the admission can be
    hundreds of MiB short where one just after agrees.
    """
    if not rows:
        return None
    index = bisect.bisect_left(times, target)
    if index < len(rows) and times[index] - target <= tolerance:
        return rows[index]
    return _nearest(rows, times, target, tolerance)


def _pct(value: float, of: float) -> float:
    return 100.0 * value / of if of else float("inf")


def health_gpus(health: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The per-GPU ledger rows of one `healthrec.py` sample.

    `"vram"` is the server's own name for the section; `"boards"` is the same
    list under an older name, read so older recordings stay analysable. Not
    `"gpus"`, which is the GPU *inventory* in the same sample.
    """
    health = health or {}
    return health.get("vram") or health.get("boards") or []


def _pid_mb(gpu: Dict[str, Any], pid: int) -> Optional[int]:
    """One PID's NVML per-process usage on this GPU, if it holds any."""
    for proc in gpu.get("procs", []):
        if proc["pid"] == pid and proc.get("used_mb"):
            return int(proc["used_mb"])
    return None


def _unattributed_mb(gpu: Dict[str, Any]) -> int:
    """`used` less every process the oracle lists on this GPU."""
    return int(gpu["used_mb"]) - sum(int(proc.get("used_mb") or 0)
                                     for proc in gpu.get("procs") or [])


def allowance_mb(total_mb: Any) -> float:
    """How far `external_mb` and the oracle may disagree: 1 GiB or 2 %."""
    return max(1024.0, 0.02 * int(total_mb or 0))


#: How late amdgpu's `used` shows a free, per GiB freed: about 12 ms on
#: gfx1030 and 40 ms on an MI100. The per-process figure falls at once, so in
#: between `used` less our workers counts freed memory as another process's.
RELEASE_LAG_S_PER_GIB = 0.040
#: How long past that bound `used` may still be draining.
RELEASE_DRAIN_MAX_S = 2.0
#: How long a dead worker's PID may stay listed after its death line.
WORKER_TEARDOWN_MAX_S = 10.0
#: The ledger's EXTERNAL_SAMPLE_MAX_AGE: an older reading is due a refresh.
LEDGER_READ_MAX_AGE_S = 10.0

# How long a hog must hold, and how much, before `external_mb` not moving at
# all is a fault rather than staleness. See the README's "Checks, one by one".
HOG_STALL_SECONDS = 60.0
HOG_STALL_MB = 1024


def _declared_learning(ctx: "Context") -> bool:
    """Did this leg declare itself a learning / cold-ramp scenario?

    Either `--learning`, or naming `calibration_learned` in `--checks`
    (`--checks all` is the default and declares nothing)."""
    if getattr(ctx.args, "learning", False):
        return True
    return "calibration_learned" in getattr(ctx.args, "explicit_checks", set())


def _no_store_verdict(ctx: "Context") -> str:
    """"Nothing was written to the calibration store" is a result, not a SKIP."""
    return "FAIL" if _declared_learning(ctx) else "WARN"


NO_STORE_HINT = ("this is a *result*, not a missing input: WARN, or FAIL when "
                 "the leg declares itself a learning scenario (--learning / "
                 "--checks calibration_learned)")


def _budget_series(ctx: "Context") -> Tuple[Dict[str, List[int]],
                                            Dict[str, int],
                                            Dict[str, Dict[str, int]]]:
    """Per-model `unit_budget` over time, the best `fit_samples` seen, and the
    working batch size beside it: one source for `ramp_progress` and
    `calibration_learned`, so they agree.

    Only a working size `/health` marks `knee_is_local` counts: a trial on
    this machine measured the sizes next to it and moved to it or left it in
    place. The size a replica merely opened at, or one seeded from a shipped
    profile, is "not measured yet". A worker is a model on one GPU, and a
    model's size is `measured` when one of its workers has a local size that
    moved, turned local after the worker's first sample (a local size the
    first sample already carried was resumed from this machine's store), or
    has an `a batch size trial is over` line for its model and GPU. That
    line alone is not enough: a failed or put-off trial logs it too and
    places no size.
    """
    series: Dict[str, List[int]] = {}
    fits: Dict[str, int] = {}
    knees: Dict[str, Dict[str, int]] = {}
    trials = {(str(event["fields"].get("model")), event["fields"].get("gpu"))
              for event in ctx.log_events("a batch size trial is over")}
    # Per worker: whether its first sample carried a local size, its last
    # local size, and whether this leg measured it.
    workers: Dict[Tuple[str, Any], Dict[str, int]] = {}
    for sample in ctx.health_samples:
        for worker in (sample.get("health") or {}).get("workers") or []:
            key = worker["inference_id"]
            budget = int(worker.get("unit_budget") or 0)
            series.setdefault(key, []).append(budget)
            if worker.get("fit_samples"):
                fits[key] = max(fits.get(key, 0), int(worker["fit_samples"]))
            knee = (int(worker.get("knee_units") or 0)
                    if worker.get("knee_is_local") else 0)
            row = knees.setdefault(key, {"knee": 0, "knee_first": 0,
                                         "knee_moves": 0, "measured": 0})
            gpu = worker.get("gpu_uuid")
            seen = workers.setdefault(
                (key, gpu), {"from_start": int(knee > 0), "last": 0,
                             "measured": int((key, gpu) in trials)})
            if knee:
                if not row["knee_first"]:
                    row["knee_first"] = knee
                # A later trial moved it, up or down.
                if knee != seen["last"] and seen["last"]:
                    row["knee_moves"] += 1
                    seen["measured"] = 1
                if not seen["from_start"]:
                    seen["measured"] = 1
                row["knee"] = max(row["knee"], knee)
                seen["last"] = knee
                row["measured"] |= seen["measured"]
    return series, fits, knees


def _budget_rows(ctx: "Context") -> Dict[str, Dict[str, int]]:
    """`_budget_series` per model."""
    series, fits, knees = _budget_series(ctx)
    return {
        model: {"first": values[0], "peak": max(values), "last": values[-1],
                "low": min(values), "fit_samples": fits.get(model, 0),
                **knees[model]}
        for model, values in series.items()
    }


# --- Checks ----------------------------------------------------------------


#: Oracle sources that price no process **by construction**, as opposed to a
#: GPU that happens to be idle. `"mps-ram"` is macOS: there is no
#: per-process GPU counter on Apple Silicon at all, so every figure in the row
#: is host RAM and the only GPU-side self-report is the worker's own
#: `driver_allocated` in `/health` (`vramrec.py`, "The macOS oracle").
NO_PER_PROCESS_SOURCES = ("mps-ram",)

#: ROCm oracle sources (`vramrec.py`, "The ROCm oracle"). Each attributes every
#: process that holds memory on the GPU and whose descriptors it could read,
#: so an empty process list is no gap unless `unreadable_pids` names a worker.
AMDGPU_SOURCES = ("amdgpu-kfd", "amdgpu-fdinfo")


def oracle_prices_pids(gpu: Dict[str, Any],
                       ours: Callable[[int], bool] = lambda pid: True) -> bool:
    """Whether this GPU's oracle sample attributes its memory to any PID.

    On WDDM neither NVML nor `nvidia-smi --query-compute-apps` prices a
    process -- every `used_mb` is null, `oracle_source` is "none" (or
    "nvidia-smi" in a recording predating the rule that a null fill is not a
    fill) with nothing behind it, and a check that subtracts "ours" from the
    GPU total would report our own workers' VRAM as the disagreement. A GPU
    holding nothing counts as priced: there is no attribution to miss.

    A source that prices nothing by construction is judged before that
    idle-GPU shortcut: on MPS an idle device is not an absence of
    attribution to miss, it is a platform with none to have.

    On ROCm the row is priced unless a PID whose descriptors could not be read
    is one of ours: only our workers' figures enter the check.
    """
    if str(gpu.get("oracle_source")) in NO_PER_PROCESS_SOURCES:
        return False
    if str(gpu.get("oracle_source")) in AMDGPU_SOURCES:
        return not any(map(ours, gpu.get("unreadable_pids") or []))
    if not int(gpu.get("used_mb") or 0):
        return True
    return any(proc.get("used_mb") is not None
               for proc in gpu.get("procs") or [])


def _source_counts(sources: Dict[str, int]) -> str:
    return ", ".join(f"oracle_source={name} x{count}"
                     for name, count in sorted(sources.items()))


def check_oracle_agreement(ctx: Context) -> Verdict:
    """`external_mb` vs (GPU used - our workers' NVML usage): +/-1 GiB or 2%.

    Skipped from a drained `job_end` (or the hog stop) to the next
    `job_start`; where GPU used moved past the allowance, or by
    an unknown amount, during the per-process scan, where the ledger's free
    reading is over 10 s old, or while a release or hog move larger than the
    allowance lies between that reading and the oracle sample."""
    if not ctx.health_samples or not ctx.vram_samples:
        return Verdict("oracle_agreement", "SKIP",
                       "needs both healthrec.jsonl and vramrec.jsonl")
    joined = 0
    worst = 0.0
    worst_row: Dict[str, Any] = {}
    breaches = 0
    unpriced = 0
    unpriced_sources: Dict[str, int] = {}
    per_gpu: Dict[str, float] = {}
    idle = 0
    skewed = 0
    stale = 0
    releasing = 0
    hog_moving = 0
    # Of those two, skipped only because the ledger read before both samples.
    read_age = 0
    read_age_worst = 0
    for sample in ctx.health_samples:
        health = sample.get("health") or {}
        if not health.get("ok"):
            continue
        if any(start <= sample["t_wall"] < end for start, end in ctx.idle_spans):
            idle += 1
            continue
        vram = ctx.vram_at(sample["t_wall"])
        if vram is None:
            continue
        # The sample's cmdlines, for a PID whose descriptors were unreadable.
        named = {proc["pid"]: proc for proc in vram.get("procs") or []}
        for gpu in health_gpus(health):
            uuid = gpu.get("gpu_uuid")
            oracle = ctx.oracle_gpu(vram, uuid)
            if oracle is None or oracle.get("used_mb") is None:
                continue
            if not gpu.get("external_known"):
                continue
            if not oracle_prices_pids(oracle, lambda pid: ctx.is_ours(
                    named.get(pid, {"pid": pid}))):
                # No attribution, so `ours` would be 0 and the difference
                # would be our own footprint.
                unpriced += 1
                source = str(oracle.get("oracle_source"))
                unpriced_sources[source] = unpriced_sources.get(source, 0) + 1
                continue
            allowance = allowance_mb(gpu.get("total_mb") or oracle.get("total_mb"))
            # `used` moved by up to `skew_mb` while the processes were read:
            # past the allowance, or unknown, the sample is skipped; below it
            # the true difference is at least the measured one less the skew.
            skew = oracle.get("skew_mb", 0)
            if skew is None or skew > allowance:
                skewed += 1
                continue
            ours, _ = ctx.our_pids_mb(oracle)
            oracle_external = max(0, int(oracle["used_mb"]) - ours)
            raw = abs(int(gpu.get("external_mb") or 0) - oracle_external)
            # A reading this old is due a refresh; grant_safety judges any grant
            # priced from it.
            age = (gpu.get("external_sample_age_ms") or 0) / 1000.0
            if age > LEDGER_READ_MAX_AGE_S:
                stale += 1
                continue
            # From the ledger's free reading, or the earlier sample, to the later one.
            read_t = sample["t_wall"] - age
            first = min(sample["t_wall"], vram["t_wall"])
            last = max(sample["t_wall"], vram["t_wall"])
            released = ctx.released_mb(uuid, min(read_t, first), last,
                                       (vram["t_wall"], read_t))
            moved = ctx.hog_moved_mb(uuid, (read_t, vram["t_wall"]))
            if max(released, moved) > allowance:
                if released > allowance:
                    releasing += 1
                else:
                    hog_moving += 1
                if read_t < first and max(
                        ctx.released_mb(uuid, first, last, (vram["t_wall"], first)),
                        ctx.hog_moved_mb(uuid, (first, last))) <= allowance:
                    read_age += 1
                    read_age_worst = max(read_age_worst, raw)
                continue
            delta = max(0, raw - max(skew, released, moved))
            joined += 1
            per_gpu[uuid] = max(per_gpu.get(uuid, 0.0), float(delta))
            if delta > worst:
                worst = float(delta)
                worst_row = {
                    "iso": sample["iso"], "gpu": uuid,
                    "external_mb": gpu.get("external_mb"),
                    "oracle_external_mb": oracle_external,
                    "gpu_used_mb": oracle.get("used_mb"),
                    "our_pids_mb": ours,
                    "skew_mb": skew, "released_mb": released,
                    "hog_moved_mb": moved,
                    "allowance_mb": round(allowance),
                }
            if delta > allowance:
                breaches += 1
    skipped = "".join(
        f"; {count} GPU-samples {why} were skipped" for count, why in (
            (skewed, "read while GPU used moved past the allowance, "
                     "or by an unknown amount"),
            (stale, f"whose ledger free reading was over "
                    f"{LEDGER_READ_MAX_AGE_S:.0f} s old"),
            (releasing, "read while a release was still leaving GPU used"),
            (hog_moving, "read while the hog moved")) if count) + (
        f" ({read_age} of these last two only because the ledger read free "
        f"before both samples; worst difference {read_age_worst} MiB)"
        if read_age else "")
    excluded = {"idle_samples": idle, "skewed_samples": skewed, "stale_samples": stale,
                "releasing_samples": releasing, "hog_moving_samples": hog_moving,
                "read_age_samples": read_age, "read_age_worst_mb": read_age_worst}
    if joined == 0 and unpriced:
        return Verdict(
            "oracle_agreement", "SKIP",
            f"the oracle priced no PID in any of {unpriced} joined "
            f"GPU-samples ({_source_counts(unpriced_sources)}), so there is "
            "no per-process attribution to check `external_mb` against -- "
            "the WDDM signature (or MPS, which has no per-process GPU "
            "counter at all, or ROCm with a worker whose descriptors the "
            "oracle could not read), not a disagreement" + skipped,
            {"joined": 0, "unpriced_samples": unpriced,
             "oracle_sources": unpriced_sources, **excluded})
    if joined == 0:
        return Verdict("oracle_agreement", "SKIP",
                       ("every joined GPU-sample was skipped"
                        if idle + skewed + stale + releasing + hog_moving else
                        "no health sample could be joined to a vramrec sample "
                        f"within {ctx.vram_tolerance:.2f}s") + skipped,
                       {"joined": 0, **excluded})
    verdict = "PASS" if breaches == 0 else "FAIL"
    return Verdict(
        "oracle_agreement", verdict,
        f"worst |external_mb - oracle| = {worst:.0f} MiB over {joined} joined "
        f"GPU-samples; {breaches} outside the allowance"
        + (f"; {unpriced} further samples priced no PID and were skipped"
           if unpriced else "")
        + (f"; {idle} health samples from a drained job_end (or the hog stop)"
           " to the next job_start were not joined" if idle else "")
        + skipped,
        {"joined": joined, "breaches": breaches, "worst_mb": worst,
         "unpriced_samples": unpriced, **excluded,
         "per_gpu_worst_mb": per_gpu, "worst_sample": worst_row},
    )


def replica_gpu_key(health: Optional[Dict[str, Any]],
                    replica: Dict[str, Any]) -> Optional[str]:
    """The device key of the GPU a replica is on. On ROCm `gpu_uuid` is null
    and `gpu` is the HIP index, named by the same sample's `gpus` row with
    that index and a `bdf` (the CPU device's row has none)."""
    if replica.get("gpu_uuid"):
        return replica["gpu_uuid"]
    pin = replica.get("gpu")
    for row in (health or {}).get("gpus") or []:
        if pin is not None and row.get("bdf") and str(row.get("index")) == str(pin):
            return row.get("uuid")
    return pin


def base_judgeable(row: Dict[str, Any]) -> bool:
    """Whether a base has an independent oracle figure: NVML's, or KFD's for
    a base the worker read from DRM fdinfo."""
    return (row.get("base_method") == "nvml"
            or (row.get("base_method") == "fdinfo"
                and row.get("oracle_source") == "amdgpu-kfd"))


def check_base_accuracy(ctx: Context) -> Verdict:
    """`base_mb` vs the oracle's per-process usage at load time: +/-10%.

    The reading is the *minimum* over [admission, first grant or predict):
    past that edge the process holds the batch's workspace too. A replica that
    starts its first batch inside one sample period leaves the window empty --
    the oracle's cadence, not the ledger -- so the row is reported, not judged.
    See the README's "How a replica is tied to a process".
    """
    if not ctx.health_samples or not ctx.vram_samples:
        return Verdict("base_accuracy", "SKIP", "needs healthrec and vramrec")

    # When was each replica admitted? The log line is exact, the first health
    # sample that shows it is the fallback.
    admitted: Dict[Tuple[str, str], float] = {}
    # Both spellings: older recordings carry the pre-rename message.
    for event in (ctx.log_events("admitted a worker to a GPU's ledger")
                  + ctx.log_events("admitted a worker to a board's ledger")):
        key = (str(event["fields"].get("model")), str(event["fields"].get("gpu")))
        if event["t_wall"] and key not in admitted:
            admitted[key] = event["t_wall"]

    seen: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for sample in ctx.health_samples:
        for model in (sample.get("health") or {}).get("models") or []:
            for replica in model.get("replicas") or []:
                uuid = replica_gpu_key(sample.get("health"), replica)
                if replica.get("base_mb") is None or uuid is None:
                    continue
                key = (model["inference_id"], uuid)
                if key in seen:
                    continue
                seen[key] = {
                    "t_wall": admitted.get(key, sample["t_wall"]),
                    "anchor": "log" if key in admitted else "first health sample",
                    "base_mb": replica["base_mb"],
                    "base_method": replica.get("base_method"),
                }
    if not seen:
        return Verdict("base_accuracy", "SKIP", "no replica reported a base_mb")

    # When did each model first do work? Either line ends the clean window.
    work: Dict[str, List[float]] = {}
    for message in ("issued a memory grant", "processing local inference predict"):
        for event in ctx.log_events(message):
            name = event["fields"].get("model")
            if name is None or event["t_wall"] is None:
                continue
            work.setdefault(str(name), []).append(event["t_wall"])
    for times in work.values():
        times.sort()

    rows: List[Dict[str, Any]] = []
    for (model, uuid), info in seen.items():
        vram = _at_or_after(ctx.vram_samples, ctx._vram_times, info["t_wall"],
                            ctx.args.base_window)
        if vram is None:
            rows.append({"model": model, "gpu": uuid, **info,
                         "note": "no oracle sample near the admission"})
            continue
        oracle = ctx.oracle_gpu(vram, uuid)
        if oracle is None:
            rows.append({"model": model, "gpu": uuid, **info,
                         "note": "GPU absent from the oracle sample"})
            continue
        if str(oracle.get("oracle_source")) in NO_PER_PROCESS_SOURCES:
            # Ground truth for base on this platform is `ceiling_probe.py`
            # in-process, not the out-of-process oracle.
            rows.append({"model": model, "gpu": uuid, **info,
                         "note": f"oracle_source="
                                 f"{oracle.get('oracle_source')}: no "
                                 "per-process GPU counter on this platform, "
                                 "so base_mb has nothing here to be checked "
                                 "against (use ceiling_probe.py)"})
            continue
        ours, pids = ctx.our_pids_mb(oracle)
        if not pids:
            rows.append({"model": model, "gpu": uuid, **info, "pids": pids,
                         "oracle_sum_mb": ours,
                         "note": "no worker PID of ours on the GPU at the "
                                 "admission"})
            continue
        # Which of them is this replica -- never "the only one on the GPU".
        spawn = ctx.replica_spawn(model, info["t_wall"])
        spawn_t = None if spawn is None else spawn["t_wall"]
        spawn_pid = None if spawn is None else spawn["pid"]
        pid, why = ctx.attribute_replica_pid(pids, info["t_wall"], spawn_t,
                                             spawn_pid)
        if pid is None:
            rows.append({"model": model, "gpu": uuid, **info, "pids": pids,
                         "oracle_sum_mb": ours, "note": why})
            continue
        if spawn_pid is not None and pid == spawn_pid:
            spawn_check = ("pid is the one the spawn line names for this "
                           "inference id")
        elif spawn_t is not None:
            spawn_check = "pid is at or after the replica's spawn line"
        else:
            spawn_check = ("no spawn line for this model in the log (the "
                           "gateway predates the line, or it is below "
                           "panoptikon::inferio=debug): the PID is the "
                           "freshest sighting at the admission, not "
                           "cross-checked against a spawn")
        # The window in which the process holds its base and nothing else:
        # the load `ok` to the first grant or predict, or to its departure.
        times = work.get(model, [])
        index = bisect.bisect_left(times, info["t_wall"])
        busy_t = times[index] if index < len(times) else None
        gone_t = ctx.replica_departed_t(model, uuid, info["t_wall"])
        edges = [edge for edge in (busy_t, gone_t) if edge is not None]
        end_t = min(edges) if edges else None
        # Per oracle source, never mixed: a GPU row can fall back from KFD to
        # fdinfo in single samples, and fdinfo is the counter base_mb came from.
        windows: Dict[str, List[Tuple[float, int]]] = {}
        floors: Dict[str, int] = {}  # post-load minimum: base + whatever never freed
        for sample in ctx.vram_samples:
            if sample["t_wall"] < info["t_wall"]:
                continue
            if gone_t is not None and sample["t_wall"] >= gone_t:
                break
            gpu = ctx.oracle_gpu(sample, uuid)
            if gpu is None:
                continue
            src = str(gpu.get("oracle_source"))
            for proc in gpu.get("procs", []):
                if proc["pid"] != pid or not proc.get("used_mb"):
                    continue
                used = int(proc["used_mb"])
                floors[src] = min(floors.get(src, used), used)
                if end_t is None or sample["t_wall"] < end_t:
                    windows.setdefault(src, []).append((sample["t_wall"], used))
        source = ("amdgpu-kfd" if "amdgpu-kfd" in windows
                  else next(iter(windows), str(oracle.get("oracle_source"))))
        window = windows.get(source, [])
        floor = floors.get(source)
        if window:
            sample_t, reading = min(window, key=lambda pair: pair[1])
            cadence = None
        else:
            # No sample in the window: report the nearest reading but do not
            # judge it, and take this PID's figure, never the GPU's sum.
            sample_t = vram["t_wall"]
            reading = _pid_mb(oracle, pid)
            if reading is None:
                rows.append({"model": model, "gpu": uuid, **info, "pids": pids,
                             "oracle_sum_mb": ours,
                             "note": f"PID {pid} holds nothing in the oracle "
                                     "sample at the admission"})
                continue
            edge = ("first work" if busy_t is not None and end_t == busy_t
                    else "the replica's departure")
            gap = "" if end_t is None else (
                f" ({edge} {round((end_t - info['t_wall']) * 1000.0)}ms "
                "after the load, oracle period is longer)")
            cadence = ("no oracle sample fell between the load and this "
                       "replica's first grant or predict" + gap)
        error = abs(info["base_mb"] - reading)
        rows.append({"model": model, "gpu": uuid, **info, "pid": pid,
                     "oracle_source": source,
                     "oracle_pid_mb": reading, "oracle_pid_min_mb": floor,
                     "error_mb": error, "spawn_check": spawn_check,
                     "oracle_window_samples": len(window),
                     "first_work_dt_ms": (None if busy_t is None else
                                          round((busy_t - info["t_wall"]) * 1000.0)),
                     "cadence_blind": cadence is not None,
                     **({"cadence_note": cadence} if cadence else {}),
                     # How far after the admission the reading sits.
                     "oracle_dt_ms": round((sample_t - info["t_wall"]) * 1000.0),
                     "error_pct": round(_pct(error, max(1, reading)), 2)})

    reported = [row for row in rows if row.get("error_pct") is not None]
    judged = [row for row in reported if base_judgeable(row)
              and not row.get("cadence_blind")]
    if not reported:
        return Verdict("base_accuracy", "SKIP",
                       "; ".join(f"{row['model']}: {row.get('note')}" for row in rows),
                       {"rows": rows})
    detail = "; ".join(
        f"{row['model']} base_mb={row['base_mb']} ({row['base_method']}) vs "
        f"{row['oracle_source']} PID {row['oracle_pid_mb']} MiB at admission+{row['oracle_dt_ms']}ms = "
        f"{row['error_pct']}% (post-load min {row['oracle_pid_min_mb']})"
        + (f" [not judged: {row['cadence_note']}]" if row.get("cadence_blind") else "")
        for row in reported
    )
    if not judged:
        reasons = []
        if any(row.get("cadence_blind") for row in reported):
            reasons.append("no oracle sample fell between the load and the "
                           "replica's first work")
        if any(not base_judgeable(row) for row in reported):
            reasons.append("base_method is neither nvml nor fdinfo read "
                           "against KFD's per-process counter (an fdinfo "
                           "base against the fdinfo oracle is one counter "
                           "read twice)")
        return Verdict("base_accuracy", "INFO",
                       detail + "  [report-only: " + "; ".join(reasons) + "]",
                       {"rows": rows})
    worst = max(judged, key=lambda row: row["error_pct"])
    verdict = "PASS" if worst["error_pct"] <= 10.0 else "FAIL"
    return Verdict("base_accuracy", verdict, detail + "  [threshold 10%]",
                   {"rows": rows, "worst": worst})


def check_footprint_agreement(ctx: Context) -> Verdict:
    """Per GPU: `footprints_mb` vs the summed NVML usage of our PIDs."""
    if not ctx.health_samples or not ctx.vram_samples:
        return Verdict("footprint_agreement", "SKIP", "needs healthrec and vramrec")
    worst = 0.0
    worst_row: Dict[str, Any] = {}
    joined = 0
    unpriced_sources: Dict[str, int] = {}
    for sample in ctx.health_samples:
        health = sample.get("health") or {}
        vram = ctx.vram_at(sample["t_wall"])
        if vram is None:
            continue
        for gpu in health_gpus(health):
            oracle = ctx.oracle_gpu(vram, gpu.get("gpu_uuid"))
            if oracle is None:
                continue
            source = str(oracle.get("oracle_source"))
            if source in NO_PER_PROCESS_SOURCES:
                # `ours` would be 0 and the "disagreement" would be the whole
                # of `footprints_mb`.
                unpriced_sources[source] = unpriced_sources.get(source, 0) + 1
                continue
            ours, pids = ctx.our_pids_mb(oracle)
            if not pids:
                continue
            joined += 1
            delta = abs(int(gpu.get("footprints_mb") or 0) - ours)
            if delta > worst:
                worst = float(delta)
                worst_row = {"iso": sample["iso"], "gpu": gpu.get("gpu_uuid"),
                             "footprints_mb": gpu.get("footprints_mb"),
                             "oracle_our_pids_mb": ours, "pids": pids}
    if joined == 0 and unpriced_sources:
        return Verdict(
            "footprint_agreement", "SKIP",
            f"this platform's oracle prices no process "
            f"({_source_counts(unpriced_sources)}), so there is nothing to "
            f"compare `footprints_mb` against",
            {"joined": 0, "oracle_sources": unpriced_sources})
    if joined == 0:
        return Verdict("footprint_agreement", "SKIP", "no worker PID seen on any GPU")
    return Verdict("footprint_agreement", "INFO",
                   f"worst |footprints_mb - Sum(our PIDs)| = {worst:.0f} MiB "
                   f"over {joined} GPU-samples (report-only: footprints "
                   f"exclude pool growth the grant already counts)",
                   {"joined": joined, "worst_mb": worst, "worst_sample": worst_row})


def _ceiling_probe_module() -> Optional[Any]:
    """`ceiling_probe.py`, loaded by path from beside this script.

    It is a standalone script rather than an importable module, and its module
    level touches nothing outside the standard library, which is what makes
    this safe."""
    path = Path(__file__).resolve().parent / "ceiling_probe.py"
    try:
        spec = importlib.util.spec_from_file_location("ceiling_probe_for_analyze", path)
        if spec is None or spec.loader is None:
            return None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    except Exception:
        return None


def _probe_allocated_fit(
    probe: Dict[str, Any],
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The probe's slope in the ledger's currency, and how it was obtained.

    The ledger fits `peak_allocated - allocated_at_load`, so only an allocated
    probe slope is comparable with it. Probes written since the basis change
    stamp `fit.basis`; an older file's `fit` is the reserved-delta slope, which
    carries the allocator's caching inflation and reads ~1.7x high, so its
    whole-batch rows are refitted here on `peak_allocated_mb` with the probe's
    own estimator (the intercept differs, the slope does not)."""
    fit = probe.get("fit") or {}
    if str(fit.get("basis") or "").startswith("peak_allocated"):
        return fit, None
    module = _ceiling_probe_module()
    if module is None:
        return None, ("no `fit.basis` and ceiling_probe.py is not beside "
                      "analyze.py, so the reserved-basis slope cannot be "
                      "refitted on the allocated basis")
    rows = [(record["units"], record["peak_allocated_mb"])
            for record in (probe.get("batches") or [])
            if module.ran_whole_batch(record)
            and (record.get("peak_allocated_mb") or 0) > 0]
    refit = module.theil_sen(rows, basis="peak_allocated_mb")
    if refit is None:
        return None, ("probe produced no allocated fit "
                      f"(whole-batch rows: {len(rows)})")
    return refit, ("refitted on peak_allocated_mb over "
                   f"{len(rows)} whole-batch rows, the probe file predating "
                   "`fit.basis`")


def _host_cost(ctx: Context, model: str) -> Dict[str, Any]:
    """Cost fields from the last health sample that named this model."""
    for sample in reversed(ctx.health_samples):
        for row in ((sample.get("health") or {}).get("models") or []):
            if row.get("inference_id") == model:
                return row
    return {}


def _epoch_mismatch(host: Any, probe: Any, profile: Any = None) -> Optional[str]:
    """An old recording may omit the epoch. Two explicit epochs must agree,
    even with the same canvas (e.g. Nemotron's capped pixels vs tiles)."""
    epochs = [(name, value) for name, value in
              (("host", host), ("probe", probe), ("profile", profile))
              if isinstance(value, int) and not isinstance(value, bool) and value > 0]
    if len({value for _, value in epochs}) <= 1:
        return None
    return "cost epoch mismatch (" + ", ".join(
        f"{name}={value}" for name, value in epochs) + ")"


def _denomination_note(record: Dict[str, Any],
                       probe: Dict[str, Any]) -> Optional[str]:
    """Whether probe and host priced this model under the same caps. A slope
    fitted under one canvas or token window is not comparable with one fitted
    under another, so the ratio below is a denomination error, not a fit
    error."""
    host = (record.get("cost_canvas_pixels"), record.get("cost_max_tokens"))
    cost = probe.get("cost") or {}
    priced = (cost.get("canvas_pixels_in_force"), cost.get("max_tokens_in_force"))
    if not record or host == priced:
        return None
    return (f"denomination mismatch: the probe priced canvas={priced[0]} "
            f"max_tokens={priced[1]}, the host canvas={host[0]} "
            f"max_tokens={host[1]} -- the ratio compares two currencies")


def check_slope_accuracy(ctx: Context) -> Verdict:
    """Persisted slope vs ceiling_probe's allocated slope: -30% .. +100%.

    The two ways this check cannot run do not share a verdict: "no store was
    written" is what the run did, "no probe file was passed" what the harness
    forgot."""
    profiles = (ctx.after or {}).get("profile") or []
    if not profiles:
        return Verdict(
            "slope_accuracy", _no_store_verdict(ctx),
            ("no calibration.after.toml in the scenario directory"
             if ctx.after is None else
             "calibration.after.toml carries no [[profile]]")
            + " -- there is no learned slope to compare, because nothing was "
              "written to the store; " + NO_STORE_HINT,
            {"profiles": 0, "after_present": ctx.after is not None,
             "learning": _declared_learning(ctx)})
    if not ctx.probes:
        return Verdict("slope_accuracy", "SKIP",
                       "no ceiling_probe result: pass --probe "
                       "probe-<model>.json (and bisect-<model>.json), or drop "
                       "probe*.json into the scenario directory. The store "
                       f"itself holds {len(profiles)} profile(s), so this is a "
                       "missing input, not a missing measurement",
                       {"profiles": len(profiles)})
    rows = []
    verdict = "PASS"
    compared = 0
    for probe in ctx.probes:
        fit, refit_note = _probe_allocated_fit(probe)
        if not fit:
            rows.append({"model": probe.get("model"), "probe_slope": None,
                         "note": refit_note or "probe produced no fit"})
            continue
        model = probe.get("model")
        candidates = [p for p in profiles if p.get("inference_id") == model]
        if not candidates:
            # A probe for a model this leg never ran is a mismatched input.
            rows.append({"model": model, "probe_slope": fit["slope_mb_per_unit"],
                         "note": "absent from the store, which holds "
                                 + (", ".join(str(p.get("inference_id"))
                                              for p in profiles) or "nothing")
                                 + " -- this probe is for another model"})
            continue
        record = _host_cost(ctx, model)
        host_epoch = record.get("cost_epoch")
        probe_epoch = (probe.get("cost") or {}).get("epoch")
        epoch = host_epoch or probe_epoch
        match = next((p for p in candidates if epoch and p.get("epoch") == epoch),
                     candidates[0])
        note = _epoch_mismatch(host_epoch, probe_epoch, match.get("epoch"))
        if note:
            rows.append({"model": model, "probe_slope": fit["slope_mb_per_unit"],
                         "note": note})
            continue
        compared += 1
        ledger = float(match.get("slope_mb_per_unit") or 0.0)
        probe_slope = float(fit["slope_mb_per_unit"])
        ratio = ledger / probe_slope if probe_slope else float("inf")
        ok = 0.70 <= ratio <= 2.00
        rows.append({"model": model, "ledger_slope": ledger,
                     "probe_slope": probe_slope, "ratio": round(ratio, 4),
                     "ok": ok,
                     "denomination": _denomination_note(record, probe),
                     "probe_basis": fit.get("basis"),
                     "probe_refit": refit_note,
                     "ledger_base_mb": match.get("base_mb"),
                     "probe_base_mb": (probe.get("load") or {}).get("base_nvml_mb")})
        if not ok:
            verdict = "FAIL"
    detail = "; ".join(
        f"{row['model']}: ledger {row.get('ledger_slope')} vs probe "
        f"{row.get('probe_slope')} MiB/unit (ratio {row.get('ratio')})"
        + (f" [{row['probe_refit']}]" if row.get("probe_refit") else "")
        + (f" [{row['denomination']}]" if row.get("denomination") else "")
        if row.get("ratio") is not None else f"{row['model']}: {row.get('note')}"
        for row in rows
    )
    if compared == 0:
        return Verdict("slope_accuracy", "SKIP",
                       "no probe matched a model and cost epoch in the store: " + detail,
                       {"models": rows, "compared": 0})
    return Verdict("slope_accuracy", verdict,
                   detail + "  [allowed 0.70x .. 2.00x]",
                   {"models": rows, "compared": compared})


def grant_over_headroom(fields: Dict[str, Any]) -> bool:
    """Was this grant priced beyond the headroom it was priced against?

    The arithmetic `grant_safety` decides on, shared so `ledger_invariant`
    classifies its breaches by exactly the same rule.

    The comparand is `room_mb` where the line carries it: a grant spent inside
    the pool the requester already holds costs the GPU nothing, so that pool is
    in `room_mb` and not in `headroom_mb`. Older lines have only the latter."""
    mb = fields.get("mb")
    room = fields.get("room_mb")
    if not isinstance(room, (int, float)):
        room = fields.get("headroom_mb")
    return (isinstance(mb, (int, float)) and isinstance(room, (int, float))
            and mb > room)


def grant_own_pool_mb(fields: Dict[str, Any]) -> float:
    """The requester's own retained pool this grant was credited, in MiB.

    `room_mb - headroom_mb`, the one term of the room that is not free memory.
    0 on a line that predates `room_mb`."""
    room, headroom = fields.get("room_mb"), fields.get("headroom_mb")
    if not (isinstance(room, (int, float)) and isinstance(headroom, (int, float))):
        return 0.0
    return max(0.0, float(room) - float(headroom))


def _released_mb(before: Dict[str, Any], after: Dict[str, Any],
                 requester: Set[int]) -> int:
    """Memory freed on a GPU between two oracle rows by processes that are
    neither the requester nor gone by the later row: the fall in `used`, less
    what vanished processes held and both rows' `skew_mb` (how far `used`
    moved while the processes were read), plus the requester's own change.
    A row whose `skew_mb` is unknown proves no release. A worker the grant
    killed, or the requester emptying its cache after an out-of-memory error,
    is a consequence of the grant, never a release."""
    if None in (before.get("skew_mb", 0), after.get("skew_mb", 0)):
        return 0
    held = {proc["pid"]: int(proc.get("used_mb") or 0)
            for proc in before.get("procs") or []}
    now = {proc["pid"]: int(proc.get("used_mb") or 0)
           for proc in after.get("procs") or []}
    released = int(before["used_mb"]) - int(after["used_mb"])
    released -= sum(mb for pid, mb in held.items() if pid not in now)
    released -= int(before.get("skew_mb", 0)) + int(after.get("skew_mb", 0))
    released += sum(now[pid] - held.get(pid, 0)
                    for pid in requester if pid in now)
    return released


def _requesters(ctx: Context, model: Any,
                rows: List[Dict[str, Any]]) -> List[Set[int]]:
    """The PIDs in `rows` that may have asked for this grant: ours spawned as
    `model` when one is on the GPU; else, one choice each, none of them or
    any one of ours that no spawn line ties to another model."""
    ours = {proc["pid"] for row in rows for proc in row.get("procs") or []
            if ctx.is_ours(proc)}
    named = {spawn["pid"] for spawn in ctx.worker_spawns
             if spawn["model"] == str(model)}
    if named & ours:
        return [named & ours]
    other = {spawn["pid"] for spawn in ctx.worker_spawns
             if spawn["model"] and spawn["model"] != str(model)}
    return [set()] + [{pid} for pid in sorted(ours - other)]


def check_grant_safety(ctx: Context) -> Verdict:
    """THE safety check: grants vs their priced headroom AND the oracle's free memory.

    The second clause is the one with teeth: it judges each grant against the
    latest `vramrec.jsonl` sample at or before it and asks whether it exceeded
    the GPU's *live* free memory. Over it is a FAIL, or a WARN when the next
    sample shows a release by other processes that covers the shortfall: the
    release may have come first, and the recording cannot say. Without the
    model's spawned PID on the GPU the release is computed for each possible
    requester, and covered under some but not all is a WARN too.
    Without that file the check reports WARN, never PASS -- the priced-headroom
    clause alone only re-checks the ledger's arithmetic against itself.
    """
    grants = ctx.log_events("issued a memory grant")
    if not grants:
        return Verdict("grant_safety", "SKIP",
                       "no 'issued a memory grant' lines "
                       "(RUST_LOG=info,panoptikon::inferio=trace?)")
    over_headroom = []
    over_free = []
    covered = []
    without_spawn_line = []
    joined = 0
    undecided = 0
    on_cpu = 0
    for event in grants:
        fields = event["fields"]
        mb = fields.get("mb")
        if grant_over_headroom(fields):
            over_headroom.append({"iso": event["ts"], **fields})
        if not isinstance(mb, (int, float)) or not event["t_wall"]:
            continue
        if fields.get("gpu") == HOST_DEVICE_KEY:
            # Host RAM: `host_ram` judges it against the oracle's `mem`.
            on_cpu += 1
            continue
        # Never a later sample: it can already hold the batch this grant admitted.
        vram, after = ctx.vram_before(event["t_wall"])
        oracle = ctx.oracle_gpu(vram, fields.get("gpu")) if vram else None
        if not oracle or oracle.get("free_mb") is None:
            # A grant of 0 MiB cannot exceed free memory, so it is decided.
            if mb > 0:
                undecided += 1
            continue
        joined += 1
        # The oracle's free reading excludes the requester's own retained
        # allocator pool, which is exactly the memory `room_mb - headroom_mb`
        # credits and the memory a grant may be spent inside without a further
        # cudaMalloc.
        own_pool = grant_own_pool_mb(fields)
        shortfall = mb - oracle["free_mb"] - own_pool
        if shortfall <= 0:
            continue
        row = {"iso": event["ts"], "mb": mb, "oracle_free_mb": oracle["free_mb"],
               "own_pool_mb": own_pool, "gpu": fields.get("gpu"),
               "model": fields.get("model")}
        nxt = (ctx.oracle_gpu(after, fields.get("gpu"))
               if after and after["t_wall"] - event["t_wall"]
               <= ctx.vram_tolerance else None)
        if (nxt and nxt.get("used_mb") is not None
                and oracle.get("used_mb") is not None):
            released = [_released_mb(oracle, nxt, pids) for pids in _requesters(
                ctx, fields.get("model"), [oracle, nxt])]
            if min(released) >= shortfall:
                covered.append({**row, "released_mb": min(released)})
                continue
            if max(released) >= shortfall:
                without_spawn_line.append({**row, "released_mb": max(released)})
                continue
            row["released_mb"] = max(released)
        over_free.append(row)
    zero_mb = sum(1 for event in grants if event["fields"].get("mb") == 0)
    no_next = sum(1 for row in over_free if "released_mb" not in row)
    gpu_grants = sum(1 for event in grants if event["t_wall"]
                     and isinstance(event["fields"].get("mb"), (int, float))
                     and event["fields"].get("gpu") != HOST_DEVICE_KEY)
    if over_headroom or over_free:
        verdict = "FAIL"
    elif on_cpu and not gpu_grants:
        # A CPU-only leg: the oracle clause for host RAM is `host_ram`'s, and
        # a permanent WARN here would hide a real one.
        return Verdict(
            "grant_safety", "SKIP",
            f"no GPU grant: all {on_cpu} grants with a size are on the CPU "
            "device, which host_ram judges against the oracle; none exceeded "
            "the headroom it was priced against",
            {"grants": len(grants), "cpu_grants": on_cpu, "over_headroom": [],
             "joined": 0, "undecided": 0, "oracle_clause_ran": False})
    elif joined == 0 or covered or without_spawn_line or undecided:
        # A grant the oracle could not clear keeps the leg from PASS.
        verdict = "WARN"
    else:
        verdict = "PASS"
    detail = (f"{len(grants)} grants; {len(over_headroom)} exceeded the headroom "
              f"they were priced against; {len(over_free)} exceeded the oracle's "
              f"live free memory plus their own pool ({no_next} with no usable "
              f"next sample within {ctx.vram_tolerance:.2f}s to show a release; "
              f"{joined} judged, {undecided} not decidable: no oracle sample "
              f"shortly before; {on_cpu} on the CPU device, judged by host_ram); "
              f"{zero_mb} were memory-blind (mb=0)")
    if covered:
        detail += (f"  -- {len(covered)} exceeded the free memory seen before "
                   f"them, with a release by other processes in the next sample "
                   f"that covers it: "
                   + ", ".join(f"{row['iso']} {row['mb']} MiB over "
                               f"{row['oracle_free_mb']} free + "
                               f"{row['own_pool_mb']:.0f} pool, "
                               f"{row['released_mb']} released"
                               for row in covered[:10]))
    if without_spawn_line:
        models = sorted({str(row["model"]) for row in without_spawn_line})
        detail += (f"  -- {len(without_spawn_line)} are covered by the release "
                   "for some of the workers that may have asked for them and "
                   "not for others: no `spawned an inferio worker` line names "
                   f"{', '.join(models)} (RUST_LOG=info,panoptikon::inferio=trace), "
                   "or the PID it names is not among the GPU's processes")
    if joined == 0:
        detail += ("  -- ORACLE CLAUSE NOT RUN: "
                   + ("no vramrec.jsonl in the scenario (record it with "
                      "vramrec.py; it is what makes this the check that decides "
                      "safety)"
                      if not ctx.vram_samples else
                      f"no grant was decidable against a vramrec sample at "
                      f"or before it, within {ctx.vram_tolerance:.2f}s")
                   + ". Only the ledger's own arithmetic was verified")
    return Verdict(
        "grant_safety", verdict, detail,
        {"grants": len(grants), "over_headroom": over_headroom[:10],
         "over_free": over_free[:10], "covered_by_release": covered[:10],
         "covered_without_spawn_line": without_spawn_line[:10],
         "zero_mb_grants": zero_mb, "joined": joined, "undecided": undecided,
         "no_next_sample": no_next,
         "cpu_grants": on_cpu, "vramrec_samples": len(ctx.vram_samples),
         "oracle_clause_ran": joined > 0},
    )


#: The orchestrator's key for the host-RAM device (`cpu.rs` `DEVICE_KEY`).
HOST_DEVICE_KEY = "CPU"
#: The gateway's own reading of free host RAM, at DEBUG.
HOST_PROBE_LINE = "refreshed the GPU's free memory from the host probe"


def host_ram_reserve_mb(total_mb: int) -> int:
    """`cpu.rs` `ram_reserve_mb`: a tenth of RAM, within 2..16 GiB, or a
    quarter of a machine too small for 2 GiB. A margin can only raise it."""
    return min(max(total_mb // 10, min(2048, total_mb // 4)), 16384)


def _number(value: Any) -> Optional[int]:
    return int(value) if isinstance(value, (int, float)) else None


def oracle_host_free_mb(sample: Dict[str, Any]) -> Optional[int]:
    """Free host RAM in a vramrec sample, as `cpu.rs` counts it
    (`linux_ram_available_mb`): MemAvailable less SReclaimable (macOS and
    Windows record no SReclaimable), within the commit left under strict
    overcommit (`overcommit_memory` 2) and the cgroup's room, where the
    sample recorded them (vramrec since 2026-12-19; older samples carry
    neither, and `_host_scope` then shows the gap)."""
    mem = sample.get("mem") or {}
    available = _number(mem.get("mem_available_mb"))
    if available is None:
        return None
    free = max(0, available - (_number(mem.get("s_reclaimable_mb")) or 0))
    limit, committed = (_number(mem.get(key)) for key in
                        ("commit_limit_mb", "committed_as_mb"))
    if mem.get("overcommit_memory") == 2 and limit is not None and committed is not None:
        free = min(free, max(0, limit - committed))
    room = _number(mem.get("cgroup_room_mb"))
    return free if room is None else min(free, room)


def oracle_host_total_mb(sample: Dict[str, Any]) -> Optional[int]:
    """`cpu.rs` `ram_total_mb`: MemTotal within the recorded cgroup limit."""
    mem = sample.get("mem") or {}
    total, limit = _number(mem.get("mem_total_mb")), _number(mem.get("cgroup_limit_mb"))
    return total if total is None or limit is None else min(total, limit)


def _host_used_mb(sample: Dict[str, Any]) -> Optional[int]:
    free, total = oracle_host_free_mb(sample), oracle_host_total_mb(sample)
    return None if free is None or total is None else total - free


def _host_scope(ctx: Context) -> Tuple[str, Dict[str, Any]]:
    """Whether vramrec's host RAM is the RAM the gateway admits against.

    Each gateway reading of the CPU device (`HOST_PROBE_LINE`) is paired with
    the nearest oracle sample. `matched` when the totals agree within 1 %
    and the median free difference is within `allowance_mb`. A cgroup limit
    lowers the gateway's total, a strict commit limit or a cgroup's room its
    free; a sample that recorded them is bounded the same way
    (`oracle_host_free_mb`), an older one, or vramrec outside the gateway's
    cgroup, is not and differs. `unknown` without a pair."""
    pairs = []
    for event in ctx.log_events(HOST_PROBE_LINE):
        fields = event["fields"]
        free, total = fields.get("free_mb"), fields.get("total_mb")
        if (str(fields.get("gpu")) != HOST_DEVICE_KEY or event["t_wall"] is None
                or not isinstance(free, (int, float))
                or not isinstance(total, (int, float))):
            continue
        sample = ctx.vram_at(event["t_wall"])
        oracle = oracle_host_free_mb(sample) if sample else None
        oracle_total = oracle_host_total_mb(sample) if sample else None
        if oracle is None or oracle_total is None:
            continue
        pairs.append((int(free) - oracle, int(total) - int(oracle_total), int(total)))
    numbers: Dict[str, Any] = {"pairs": len(pairs)}
    if not pairs:
        return "unknown", numbers
    free_gap = sorted(pair[0] for pair in pairs)[len(pairs) // 2]
    total_gap = sorted(pair[1] for pair in pairs)[len(pairs) // 2]
    total = pairs[-1][2]
    numbers.update(median_free_gap_mb=free_gap, median_total_gap_mb=total_gap,
                   gateway_total_mb=total)
    if abs(total_gap) > max(64.0, 0.01 * total):
        return "total", numbers
    if abs(free_gap) > allowance_mb(total):
        return "free", numbers
    return "matched", numbers


def check_host_ram(ctx: Context) -> Verdict:
    """Host-RAM bookings against the oracle's free host RAM and the CPU reserve.

    A booking is a CPU-device grant (`mb` less its own pool, as on a GPU) or
    a GPU grant's `ram_mb`. Only a `matched` `_host_scope` is judged. Each is
    joined to the latest oracle sample at or before it: over free, with no
    release by other processes in the next sample to cover it, FAILs. Into
    the reserve WARNs, unless the gateway's own reading before it (within
    `LEDGER_READ_MAX_AGE_S`) left room for it, in which case the host's free
    fell after that reading: pressure from elsewhere, counted, not judged. A
    GPU grant's `ram_new_mb` (logged since 2026-12-19) is its exact fresh
    host share, judged like a CPU grant; 0 books nothing. An older line has
    only `ram_mb`, which includes growth the worker already holds (its share
    is 0 only with `ram_reserve_mb = 0`), so it is an upper bound: inside the
    room it passes, past it the row WARNs. Every stretch the oracle spent under the
    reserve is attributed by what grew since the sample before it: our
    workers' RSS, or the rest. Ours alone WARNs (RSS counts file pages too).
    See the README's "Checks, one by one".
    """
    name = "host_ram"
    bookings = []
    for event in ctx.log_events("issued a memory grant"):
        fields, t_wall = event["fields"], event["t_wall"]
        gpu = str(fields.get("gpu"))
        if t_wall is None:
            continue
        if gpu == HOST_DEVICE_KEY:
            mb = fields.get("mb")
            if isinstance(mb, (int, float)) and mb - grant_own_pool_mb(fields) > 0:
                bookings.append((event, mb - grant_own_pool_mb(fields), True))
            continue
        if gpu == MPS_DEVICE_KEY:
            continue
        fresh = fields.get("ram_new_mb")
        if isinstance(fresh, (int, float)):
            if fresh > 0:
                bookings.append((event, float(fresh), True))
            continue
        ram = fields.get("ram_mb")
        if (isinstance(ram, (int, float)) and ram > 0
                and fields.get("ram_reserve_mb") != 0):
            bookings.append((event, float(ram), False))
    if not bookings:
        return Verdict(name, "SKIP", "no grant booked host RAM (a CPU-device "
                       "grant, or a GPU grant with `ram_new_mb` > 0, or on an "
                       "older log a nonzero `ram_mb`)")
    if not any(oracle_host_free_mb(sample) is not None for sample in ctx.vram_samples):
        return Verdict(name, "SKIP", f"{len(bookings)} host-RAM bookings, but "
                       "no vramrec.jsonl sample carries `mem`")
    scope, scope_numbers = _host_scope(ctx)
    numbers: Dict[str, Any] = {"bookings": len(bookings), "scope": scope,
                               **scope_numbers}
    if scope != "matched":
        why = {
            "unknown": f"no `{HOST_PROBE_LINE} gpu=CPU` line joins an oracle "
                       "sample (DEBUG panoptikon::inferio), so nothing shows "
                       "the oracle reads the gateway's RAM",
            "total": "the gateway's RAM total differs from the oracle's by "
                     f"{scope_numbers.get('median_total_gap_mb')} MiB: a cgroup "
                     "limit vramrec did not record (an older vramrec, or one "
                     "outside the gateway's cgroup)",
            "free": "the gateway's free RAM differs from the oracle's by a "
                    f"median {scope_numbers.get('median_free_gap_mb')} MiB, past "
                    "the allowance: a cgroup's room, a strict commit limit, or "
                    "another formula",
        }[scope]
        return Verdict(name, "SKIP", f"{len(bookings)} host-RAM bookings not "
                       f"judged: scope not matched, {why}", numbers)

    reserves = []
    for sample in ctx.health_samples:
        row = next((gpu for gpu in health_gpus(sample.get("health"))
                    if gpu.get("gpu_uuid") == HOST_DEVICE_KEY), None)
        if row and isinstance(row.get("reserve_mb"), (int, float)):
            reserves.append((sample["t_wall"], int(row["reserve_mb"])))
    reserve_times = [t for t, _ in reserves]
    rule_reserve = host_ram_reserve_mb(int(scope_numbers["gateway_total_mb"]))

    def reserve_at(t_wall: float) -> int:
        index = bisect.bisect_right(reserve_times, t_wall)
        return reserves[max(index - 1, 0)][1] if reserves else rule_reserve

    readings = sorted((event["t_wall"], int(event["fields"]["free_mb"]))
                      for event in ctx.log_events(HOST_PROBE_LINE)
                      if str(event["fields"].get("gpu")) == HOST_DEVICE_KEY
                      and event["t_wall"] is not None
                      and isinstance(event["fields"].get("free_mb"), (int, float)))
    reading_times = [t for t, _ in readings]

    def ours_mb(sample: Dict[str, Any]) -> int:
        return sum(int(proc.get("rss_mb") or 0) for proc in sample.get("procs") or []
                   if not proc.get("gone") and ctx.is_ours(proc))

    over_free, covered, into_reserve, after_reading, unbounded = [], [], [], [], []
    joined = undecided = 0
    for event, fresh, exact in bookings:
        t_wall = event["t_wall"]
        sample, after = ctx.vram_before(t_wall)
        free = oracle_host_free_mb(sample) if sample else None
        if free is None:
            undecided += 1
            continue
        joined += 1
        reserve = reserve_at(t_wall)
        if fresh <= free - reserve:
            continue
        row = {"iso": event["ts"], "model": event["fields"].get("model"),
               "gpu": event["fields"].get("gpu"), "fresh_mb": round(fresh),
               "oracle_free_mb": free, "reserve_mb": reserve}
        if not exact:
            unbounded.append(row)
            continue
        if fresh > free:
            later = (oracle_host_free_mb(after) if after and after["t_wall"] - t_wall
                     <= ctx.vram_tolerance else None)
            if later is not None:
                row["released_mb"] = later - free + ours_mb(after) - ours_mb(sample)
                if row["released_mb"] >= fresh - free:
                    covered.append(row)
                    continue
            over_free.append(row)
            continue
        index = bisect.bisect_right(reading_times, t_wall)
        reading = readings[index - 1] if index else None
        if (reading and t_wall - reading[0] <= LEDGER_READ_MAX_AGE_S
                and fresh <= reading[1] - reserve):
            after_reading.append({**row, "gateway_free_mb": reading[1]})
        else:
            into_reserve.append(row)

    # Stretches under the reserve, attributed by growth since the sample before.
    episodes = []
    floor_samples = [sample for sample in ctx.vram_samples
                     if oracle_host_free_mb(sample) is not None]
    reference: Optional[Dict[str, Any]] = None
    current: Optional[Dict[str, Any]] = None
    for sample in floor_samples + [None]:
        below = (sample is not None and oracle_host_free_mb(sample)
                 < reserve_at(sample["t_wall"]))
        if below:
            if current is None:
                current = {"start": sample, "deep": sample, "reference": reference}
            elif oracle_host_free_mb(sample) < oracle_host_free_mb(current["deep"]):
                current["deep"] = sample
            continue
        if current is not None:
            deep, ref = current["deep"], current["reference"]
            reserve = reserve_at(deep["t_wall"])
            free = oracle_host_free_mb(deep)
            cause = "from_start"
            if ref is not None:
                ours = ours_mb(deep) - ours_mb(ref)
                others = (_host_used_mb(deep) or 0) - (_host_used_mb(ref) or 0) - ours
                mine = ours > 0 and free + ours >= reserve
                theirs = others > 0 and free + others >= reserve
                cause = ("ours" if mine and not theirs else
                         "unrelated" if theirs and not mine else "mixed")
            episodes.append({"iso": current["start"].get("iso"), "cause": cause,
                             "least_free_mb": free, "reserve_mb": reserve})
            current = None
        reference = sample
    causes: Dict[str, int] = {}
    for episode in episodes:
        causes[episode["cause"]] = causes.get(episode["cause"], 0) + 1

    if over_free:
        verdict = "FAIL"
    elif (covered or into_reserve or unbounded or undecided or joined == 0
          or causes.get("ours")):
        verdict = "WARN"
    else:
        verdict = "PASS"
    detail = (f"{len(bookings)} host-RAM bookings, {joined} judged against the "
              f"oracle's free RAM (MemAvailable - SReclaimable, within any recorded "
              f"commit or cgroup bound; scope matched on "
              f"{scope_numbers['pairs']} gateway readings), {undecided} with no "
              f"sample shortly before; {len(over_free)} over free, "
              f"{len(covered)} over free with a release by others in the next "
              f"sample that covers it, {len(into_reserve)} into the "
              f"{reserve_at(math.inf)} MiB reserve, {len(after_reading)} into it "
              f"only because free fell after the gateway's last reading, "
              f"{len(unbounded)} GPU grants whose ram_mb passes the room (no "
              f"`ram_new_mb`: their fresh share is not logged); {len(episodes)} stretch(es) under the "
              f"reserve: " + (", ".join(f"{cause} {count}" for cause, count
                                        in sorted(causes.items())) or "none"))
    numbers.update(exact_gpu_bookings=sum(1 for event, _, exact in bookings
                                          if exact and str(event["fields"].get("gpu"))
                                          != HOST_DEVICE_KEY),
                   joined=joined, undecided=undecided, over_free=over_free[:10],
                   covered_by_release=covered[:10], into_reserve=into_reserve[:10],
                   after_gateway_reading=after_reading[:10],
                   ram_mb_past_room=unbounded[:10], episodes=episodes[:10],
                   episode_causes=causes,
                   reserve_source="health" if reserves else "cpu.rs rule")
    return Verdict(name, verdict, detail, numbers)


def check_failures(ctx: Context) -> Verdict:
    """OOM negatives, worker deaths and merged-window fallbacks in the log.

    Counts within `--expect-ooms` / `--expect-deaths` PASS; a declared
    count with none seen FAILs, as the fault never fired. A model the ledger
    never granted memory settles no window, so a log at DEBUG with no grant
    line holds it to no OOM floor (a `_cpu` fixture on a GPU host). Where the
    log names the tier that classified each negative, it is tallied as
    `source/trust`; a recording predating that line carries none, and the
    clause is then omitted rather than reported empty."""
    if not ctx.log:
        return Verdict("failures", "SKIP", "no panoptikon.log")
    negatives = [
        event for event in ctx.log_events("settled a granted window")
        if event["level"] == "WARN"
    ]
    reasons: Dict[str, int] = {}
    for event in negatives:
        reason = str(event["fields"].get("reason", "?"))
        reasons[reason] = reasons.get(reason, 0) + 1
    ooms = reasons.get("oom", 0)
    collapses = reasons.get("throughput_collapse", 0)
    # `"unified_board_death"` is the pre-rename spelling in older recordings.
    unified_deaths = (reasons.get("unified_device_death", 0)
                      + reasons.get("unified_board_death", 0))
    deaths = len(ctx.log_matching("worker died fatally"))
    fallbacks = ctx.log_matching("falling back to per-request prediction")
    oom_fallbacks = sum(1 for event in fallbacks if event["fields"].get("oom") is True)
    tiers: Dict[str, int] = {}
    for event in ctx.log_matching(OOM_TIER_LINE):
        key = "{}/{}".format(event["fields"].get("source", "?"),
                             event["fields"].get("trust", "?"))
        tiers[key] = tiers.get(key, 0) + 1
    tier_clause = ""
    if tiers:
        named = ", ".join(f"{key}={count}" for key, count in sorted(tiers.items()))
        # A negative with no tier line is a hole in the attribution: say so.
        unnamed = ooms - sum(tiers.values())
        tier_clause = f"; tiers {named}"
        if unnamed:
            tier_clause += f", {unnamed} unnamed"
    expected_ooms = ctx.args.expect_ooms
    expected_deaths = ctx.args.expect_deaths
    debug = any(event["level"] in ("DEBUG", "TRACE")
                and event["target"].startswith("panoptikon::inferio")
                for event in ctx.log)
    priced = bool(ctx.log_events("issued a memory grant")) or not debug
    unfired = ((priced and expected_ooms and not ooms)
               or (expected_deaths and not deaths))
    bad = ooms > expected_ooms or deaths > expected_deaths or unfired

    def expected(count: int, floor: bool) -> str:
        return f"expected {int(floor)}..{count}" if count else "expected 0"

    return Verdict(
        "failures", "FAIL" if bad else "PASS",
        f"{ooms} OOM negatives ({expected(expected_ooms, priced)}), "
        f"{collapses} throughput-collapse negatives, "
        f"{unified_deaths} unified-memory-device death negatives, "
        f"{deaths} fatal worker deaths ({expected(expected_deaths, True)}), "
        f"{len(fallbacks)} merged-window fallbacks ({oom_fallbacks} OOM)"
        f"{tier_clause}" + ("; declared, none seen" if unfired else ""),
        {"negative_reasons": reasons, "worker_deaths": deaths,
         "fallbacks": len(fallbacks), "oom_fallbacks": oom_fallbacks,
         **({"oom_tiers": tiers} if tiers else {}),
         "first_death": (ctx.log_matching("worker died fatally") or [{}])[0].get("line")},
    )


#: Consecutive clean windows that repay one level of deflation (the ledger's
#: `CLEAN_WINDOWS_TO_RESTORE`).
CLEAN_WINDOWS_TO_RESTORE = 3

#: Seconds since a worker's last negative that repay one level of deflation
#: on a `/health` read (the ledger's `DEFLATION_REPAY_SECS`).
DEFLATION_REPAY_S = 30

#: A settle line is logged after the ledger lock drops, so it can be stamped
#: after a health read that already saw its level.
SETTLE_LOG_SLACK_S = 2.0


def check_deflation_recovery(ctx: Context) -> Verdict:
    """Deflation must be repaid: one level per `CLEAN_WINDOWS_TO_RESTORE`
    consecutive clean windows, or one by elapsed time on a `/health` read.

    Read from the log when it holds any DEBUG ledger line: the settle and
    time-repay lines carry the worker's `deflation`. Otherwise `/health`
    samples stand in, and only the end state is judged. A worker that died
    restarts at 0, as its replacement registers undeflated without a line.
    A worker that left keeps its last value.

    FAIL: a level outlasted `CLEAN_WINDOWS_TO_RESTORE` clean windows, or a
    worker is still deflated in a health sample read `DEFLATION_REPAY_S` per
    level after the negative that set it (the latest due time on the model
    and GPU): time alone repays it by then. WARN: still deflated when the
    recording ended. `--expect-deflated` declares a model that OOMs on every
    batch: ending deflated is then its result, and never deflating FAILs."""
    settle = "settled a granted window"
    from_log = any(event["level"] == "DEBUG"
                   and event["target"].startswith("panoptikon::inferio::ledger")
                   for event in ctx.log)
    # Per worker: peak and final deflation, consecutive clean windows at the
    # final level, and the highest level that outlasted
    # CLEAN_WINDOWS_TO_RESTORE. The window that repays a level is logged at
    # the new level and does not count toward it. A time repay restarts the
    # count, because its line is logged inside the ledger lock and can print
    # ahead of the settle line of a window that settled first. Any change of
    # level restarts it too: two replicas of a model on one GPU share a key.
    rows: Dict[str, Dict[str, int]] = {}
    for event in ctx.log if from_log else []:
        fields = event["fields"]
        if "deflation" not in fields or not (
                event["message"] == settle
                or event["message"].startswith(DEFLATION_REPAID_LINE)):
            continue
        row = rows.setdefault(f"{fields.get('model')}@{fields.get('gpu')}",
                              {"peak": 0, "final": 0, "clean": 0, "held": 0})
        value, outcome = int(fields["deflation"]), fields.get("outcome")
        row["peak"] = max(row["peak"], value)
        if outcome == "aborted":
            continue  # it leaves the clean count as it was
        if outcome == "worker_died":
            value = 0
        if outcome == "clean":
            row["clean"] = 0 if value != row["final"] else row["clean"] + 1
        else:
            row["clean"] = 0
        row["final"] = value
        if value and row["clean"] >= CLEAN_WINDOWS_TO_RESTORE:
            row["held"] = max(row["held"], value)
    source = "log" if rows else "healthrec"
    for sample in ctx.health_samples if not rows else []:
        for worker in (sample.get("health") or {}).get("workers") or []:
            row = rows.setdefault(
                f"{worker['inference_id']}@{worker.get('gpu_uuid')}",
                {"peak": 0, "final": 0, "clean": 0, "held": 0})
            row["final"] = int(worker.get("deflation") or 0)
            row["peak"] = max(row["peak"], row["final"])
    if not rows:
        return Verdict("deflation_recovery", "SKIP",
                       "no ledger DEBUG line and no worker in any health "
                       "sample")
    declared = bool(getattr(ctx.args, "expect_deflated", False))
    peak = max(row["peak"] for row in rows.values())
    held = {key: row["held"] for key, row in rows.items() if row["held"]}
    stuck = {key: row for key, row in rows.items() if row["final"] > 0}
    # A settle line with a `reason` (a negative, or a death on a unified-
    # memory device) restarts the repay clock, and each /health read repays
    # one level per whole DEFLATION_REPAY_S since it: by time alone, the
    # levels it left are repaid by `t + level * DEFLATION_REPAY_S`. Replicas
    # share a key, so a key is due at the latest of those due times.
    # healthrec reads one sample at a time and stamps it after the read, so
    # the read behind a sample came after the previous sample's stamp.
    restarts: Dict[str, List[Tuple[float, float]]] = {}
    for event in ctx.log_events(settle):
        fields = event["fields"]
        if ("reason" in fields and "deflation" in fields
                and event["t_wall"] is not None):
            restarts.setdefault(f"{fields.get('model')}@{fields.get('gpu')}",
                                []).append((event["t_wall"], event["t_wall"]
                                            + int(fields["deflation"])
                                            * DEFLATION_REPAY_S))

    def listed(sample: Dict[str, Any]) -> Dict[str, int]:
        """Each key's highest level in this sample."""
        levels: Dict[str, int] = {}
        for worker in (sample.get("health") or {}).get("workers") or []:
            key = f"{worker['inference_id']}@{worker.get('gpu_uuid')}"
            levels[key] = max(levels.get(key, 0),
                              int(worker.get("deflation") or 0))
        return levels

    unrepaid: Dict[str, float] = {}
    for previous, sample in zip(ctx.health_samples, ctx.health_samples[1:]):
        before = listed(previous)
        for key, level in listed(sample).items():
            # The read behind a sample that lists a higher level saw it, so
            # the negative that set it was noted before the sample's stamp.
            if key in restarts and level > before.get(key, level):
                restarts[key].append((sample["t_wall"], sample["t_wall"]
                                      + level * DEFLATION_REPAY_S))
            due = max((repaid for logged, repaid in restarts.get(key, [])
                       if logged <= sample["t_wall"] + SETTLE_LOG_SLACK_S),
                      default=math.inf)
            if not declared and level and previous["t_wall"] >= due:
                unrepaid[key] = max(unrepaid.get(key, 0.0),
                                    round(previous["t_wall"] - due, 1))
    if held or unrepaid or (declared and not peak):
        verdict = "FAIL"
    else:
        verdict = "WARN" if stuck and not declared else "PASS"
    detail = (
        f"from the {source}: peak deflation {peak} ("
        + ", ".join(f"{key}={row['peak']}" for key, row in rows.items()) + ")"
        + "".join(f"; {key} held {level} through {CLEAN_WINDOWS_TO_RESTORE} "
                  f"clean windows" for key, level in held.items())
        + "".join(f"; {key} still deflated {late} s after time alone "
                  f"repays it" for key, late in unrepaid.items())
        + f"; at the end {len(stuck)} worker(s) still deflated"
        + "".join(f"; {key} at {row['final']}"
                  + (f" after {row['clean']} clean window(s) at that level"
                     if source == "log" else "")
                  for key, row in stuck.items()))
    if declared:
        detail += (" (declared: --expect-deflated)" if peak else
                   "; declared --expect-deflated, but it never deflated")
    elif verdict == "WARN":
        detail += ": the recording ended before recovery"
    return Verdict(
        "deflation_recovery", verdict, detail,
        {"source": source, "declared": declared, "held": held,
         "unrepaid_s": unrepaid,
         "peak": {key: row["peak"] for key, row in rows.items()},
         "final": {key: row["final"] for key, row in rows.items()},
         "clean_windows_at_level": ({key: row["clean"]
                                     for key, row in rows.items()}
                                    if source == "log" else None)},
    )


def check_idle_liveness(ctx: Context) -> Verdict:
    """`grants_outstanding` must be 0 once the load stops."""
    if not ctx.health_samples:
        return Verdict("idle_liveness", "SKIP", "no healthrec.jsonl")
    cutoff = ctx.idle_cutoff()
    tail = [row for row in ctx.health_samples if row["t_wall"] >= (cutoff or 0)]
    if not tail:
        return Verdict("idle_liveness", "SKIP", "no samples in the idle window")
    busy = []
    for sample in tail:
        health = sample.get("health") or {}
        pending = sum(
            int(worker.get("pending_requests") or 0)
            for worker in health.get("workers") or []
        )
        outstanding = sum(
            int(gpu.get("grants_outstanding") or 0)
            for gpu in health_gpus(health)
        )
        if outstanding and not pending:
            busy.append({"iso": sample["iso"], "grants_outstanding": outstanding})
    last = tail[-1]
    final = sum(int(gpu.get("grants_outstanding") or 0)
                for gpu in health_gpus(last.get("health")))
    verdict = "PASS" if final == 0 else "FAIL"
    return Verdict(
        "idle_liveness", verdict,
        f"final grants_outstanding = {final} over the last "
        f"{ctx.args.idle_window:.0f}s ({len(tail)} samples); "
        f"{len(busy)} sample(s) held a grant with no pending request",
        {"final_outstanding": final, "idle_samples": len(tail),
         "grant_without_demand": busy[:5]},
    )


def _knee_holds(ctx: Context) -> Dict[str, Dict[str, int]]:
    """Per model whose working size a trial left in place: that size, and the
    largest size it ran.

    Three signals, because a leg carries only some of them: the log's `a batch
    size trial is over` lines with `moved=false`, the `knee_units` of every
    `/health` sample marked `knee_is_local` (the only one a leg that *resumed*
    a stored size has), and the local store's own `knee_units`, which is
    written only for a size a trial placed. The largest trial size is the
    largest size this leg's trials ran (`largest_units`); the settle lines'
    `max_units_measured` is the anchor, which a seeded or stored profile
    raises, so it is not read.
    """
    rows: Dict[str, Dict[str, int]] = {}

    def row(model: str) -> Dict[str, int]:
        return rows.setdefault(model, {"knee": 0, "knee_named": 0,
                                       "largest_trial": 0})

    ran: Dict[str, int] = {}
    for event in ctx.log_matching("a batch size trial is over"):
        fields = event["fields"]
        model, knee = fields.get("model"), fields.get("units")
        largest = fields.get("largest_units")
        if model is not None and isinstance(largest, (int, float)):
            ran[str(model)] = max(ran.get(str(model), 0), int(largest))
        if (model is None or not isinstance(knee, (int, float))
                or fields.get("moved") not in (False, "false")):
            continue
        entry = row(str(model))
        entry["knee"] = max(entry["knee"], int(knee))
        entry["knee_named"] = int(knee)
    _, _, knees = _budget_series(ctx)
    for model, knee_row in knees.items():
        if knee_row["knee"]:
            row(model)["knee"] = max(row(model)["knee"], knee_row["knee"])
    for profile in (ctx.after or {}).get("profile") or []:
        model = str(profile.get("inference_id"))
        knee = profile.get("knee_units")
        if isinstance(knee, (int, float)) and knee:
            entry = row(model)
            entry["knee"] = max(entry["knee"], int(knee))
            # The store's figure is the size the leg ended on, so it is the
            # one the detail names when the trial lines disagree.
            entry["knee_named"] = int(knee)
    for model, entry in rows.items():
        entry["largest_trial"] = ran.get(model, 0)
    return {model: entry for model, entry in rows.items() if entry["knee"]}


#: The orchestrator's device key for the single unified device (`mps.rs`).
MPS_DEVICE_KEY = "GPU-MPS"


def _hog_least_held_mb(ctx: Context,
                       grants: List[Tuple[float, Any]]) -> int:
    """The least MiB hog.py held on the GPU of `grants` (`(t_wall, gpu)`)
    from the first to the last of them, with its GPU context; 0 when they ran
    on more than one GPU or on one the hog did not fill. A host-RAM hog fills
    a unified device (vramrec's `unified`, or the Mac's) and no other."""
    header = next((row for row in ctx.hog if row.get("kind") == "header"), {})
    gpus = {gpu for _, gpu in grants}
    if len(gpus) != 1:
        return 0
    gpu = gpus.pop()
    context = int(header.get("context_mb") or 0)
    if header.get("target") == "ram":
        meta = next((row for row in ctx.vramrec
                     if row.get("kind") == "header"), {})
        context = 0
        if gpu != MPS_DEVICE_KEY and not any(
                row.get("uuid") == gpu and row.get("unified")
                for row in meta.get("gpus") or []):
            return 0
    elif gpu != header.get("gpu_uuid"):
        return 0
    times = sorted(t_wall for t_wall, _ in grants)
    first = max(0, bisect.bisect_right(ctx._hog_times, times[0]) - 1)
    last = bisect.bisect_right(ctx._hog_times, times[-1])
    held = min((int(row.get("held_mb") or 0)
                for row in ctx.hog_samples[first:last]), default=0)
    return held + context if held else 0


def check_utilization(ctx: Context) -> Verdict:
    """The largest unit budget a grant actually carried, vs the probe's OOM
    boundary -- or, where a trial left the working size in place, vs the
    largest size it ran.

    The published `unit_budget` in `/health` is what the ledger offers, not
    what it admitted: S4a published 512 while every window ran 1 unit, so the
    check read PASS on the leg that most deserved a FAIL. The grant lines
    carry the budget each window was actually issued, and that is what is
    scored; healthrec's published figure is the fallback for a recording with
    no grant lines, and the detail says when it was used.

    **A working size a trial left in place is the intended stop.** A batch
    grows only while its rate does, so a model that gains nothing past a few
    units never approaches the probe's OOM boundary and would score
    0.06-0.12 against it -- a FAIL for obeying the design. Where a trial
    measured the sizes next to the working size and left it in place
    (`_knee_holds`), the denominator is what the ledger actually tried: the
    largest size this leg's trials ran, or the working size itself when no
    trial line names one, and never above the probe boundary. A model no
    trial has measured -- one at the size it opened at included -- is
    reported against the probe boundary and not judged: the gain rule sets
    no size for it to reach, so its ratio is INFO, and `batch_growth` judges
    whether its size moved by the rule.

    **A hog leaves less room than the probe had.** The probe boundary is
    measured on a GPU with nothing else on it; the denominator is never above
    that boundary less the least the hog held while the model ran and the
    least reserve the model's grants carried, divided by the probe's reserved
    slope (all physical memory). A room under one
    unit, or a hog with no reserved slope to price it, is not decidable, and
    the row says so.

    Same split as `slope_accuracy`: "no worker was ever admitted" is a result,
    "no probe boundary was passed" a harness omission."""
    if not ctx.health_samples:
        return Verdict("utilization", "SKIP",
                       "no healthrec.jsonl in the scenario -- record the "
                       "gateway's own view with healthrec.py")
    published: Dict[str, int] = {}
    # Per model, when and on which GPU it held a budget.
    published_at: Dict[str, List[Tuple[float, Any]]] = {}
    for sample in ctx.health_samples:
        for worker in (sample.get("health") or {}).get("workers") or []:
            key = worker["inference_id"]
            published[key] = max(published.get(key, 0),
                                 int(worker.get("unit_budget") or 0))
            published_at.setdefault(key, []).append(
                (sample["t_wall"], worker.get("gpu_uuid")))
    issued: Dict[str, int] = {}
    issued_at: Dict[str, List[Tuple[float, Any]]] = {}
    reserves: Dict[str, int] = {}
    for event in ctx.log_events("issued a memory grant"):
        fields = event["fields"]
        model, budget = fields.get("model"), fields.get("unit_budget")
        if model is None or not isinstance(budget, (int, float)):
            continue
        issued[str(model)] = max(issued.get(str(model), 0), int(budget))
        reserve = fields.get("reserve_mb")
        if isinstance(reserve, (int, float)):
            reserves[str(model)] = int(min(reserves.get(str(model), reserve),
                                           reserve))
        issued_at.setdefault(str(model), []).append(
            (event["t_wall"], fields.get("gpu")))
    peak = {model: issued.get(model, value)
            for model, value in published.items()}
    if not peak:
        return Verdict("utilization", _no_store_verdict(ctx),
                       f"no worker appears in any of the "
                       f"{len(ctx.health_samples)} health samples: nothing was "
                       f"ever admitted, so there is no utilization to measure; "
                       + NO_STORE_HINT,
                       {"health_samples": len(ctx.health_samples),
                        "learning": _declared_learning(ctx)})
    boundaries: Dict[str, Optional[int]] = {}
    slopes: Dict[str, float] = {}
    rejected: Dict[str, str] = {}
    for probe in ctx.probes:
        model = probe.get("model")
        note = _epoch_mismatch(_host_cost(ctx, model).get("cost_epoch"),
                               (probe.get("cost") or {}).get("epoch"))
        if note:
            rejected[model] = note
            continue
        # Physical MiB per unit: `fit_reserved`, or a headline fit not on the
        # allocated basis (an older file, or MPS's peak_reserved).
        fit = probe.get("fit_reserved") or probe.get("fit") or {}
        if (not probe.get("fit_reserved") and
                str(fit.get("basis") or "").startswith("peak_allocated")):
            fit = {}
        if fit.get("slope_mb_per_unit"):
            slopes.setdefault(probe.get("model"), fit["slope_mb_per_unit"])
        bisect_info = probe.get("bisect") or {}
        # The superseded `mpsprobe/1` writes `batches` as bare ints, so the
        # last entry is only a boundary when it is a `ceiling_probe/1` row.
        last = (probe.get("batches") or [{}])[-1]
        boundaries[probe.get("model")] = (
            bisect_info.get("largest_ok_units")
            or (last.get("units") if isinstance(last, dict) else last)
        )
    knees = _knee_holds(ctx)
    rows = []
    verdict = "INFO"
    threshold = ctx.args.utilization_floor
    for model, admitted in peak.items():
        row = {"model": model, "peak_unit_budget": admitted,
               "source": "grant" if model in issued else "published",
               "published_unit_budget": published.get(model)}
        boundary = boundaries.get(model)
        if not boundary:
            if model in rejected:
                row["note"] = rejected[model]
            rows.append({**row, "boundary_units": None})
            continue
        knee = knees.get(model)
        if not knee:
            # The gain rule sets no size to reach before a trial measured the
            # sizes next to the working size: reported, not judged.
            rows.append({**row, "boundary_units": boundary, "knee_units": None,
                         "denominator_units": None, "judged": False,
                         "ratio": round(admitted / boundary, 4)})
            continue
        allowed = knee["largest_trial"] or knee["knee"]
        held = _hog_least_held_mb(
            ctx, issued_at.get(model) or published_at.get(model, []))
        # The ledger also withholds its reserve: the least on the model's
        # grant lines.
        room = (int(boundary - (held + reserves.get(model, 0)) / slopes[model])
                if held and model in slopes else None)
        if held and (room is None or room < 1):
            rows.append({**row, "boundary_units": boundary,
                         "room_units": room, "denominator_units": None})
            continue
        # The knee can only lower the bar: a cap above the OOM boundary would
        # be scoring the leg against memory the probe says is not there.
        denominator = min(boundary, allowed or boundary, room or boundary)
        ratio = admitted / denominator
        ok = ratio >= threshold
        rows.append({**row, "boundary_units": boundary,
                     "knee_units": ((knee["knee_named"] or knee["knee"])
                                    if knee else None),
                     "largest_trial_units": ((knee["largest_trial"] or None)
                                             if knee else None),
                     "room_units": room, "denominator_units": denominator,
                     "ratio": round(ratio, 4), "ok": ok})
        verdict = "PASS" if (verdict in ("INFO", "PASS") and ok) else "FAIL"

    def against(row: Dict[str, Any]) -> str:
        if not row.get("boundary_units"):
            return f" ({row.get('note', 'no probe boundary')})"
        if row.get("judged") is False:
            return (f" / probe boundary {row['boundary_units']} = "
                    f"{row['ratio']:.2f}, not judged: no trial has measured the "
                    f"sizes next to its working size")
        if row["denominator_units"] is None:
            return ((" / the probe has no reserved slope to price the hog's "
                     "memory" if row["room_units"] is None else
                     " / the hog left no room for one unit")
                    + f" (probe boundary {row['boundary_units']}): not "
                    f"decidable")
        if row["room_units"] == row["denominator_units"]:
            return (f" / room under the hog {row['room_units']} (probe "
                    f"boundary {row['boundary_units']}) = {row['ratio']:.2f}")
        held = (f", largest trial size {row['largest_trial_units']}"
                if row.get("largest_trial_units") else "")
        if row["denominator_units"] != (row.get("largest_trial_units")
                                        or row["knee_units"]):
            return (f" / held at knee_units={row['knee_units']}{held}, capped "
                    f"at the probe boundary {row['boundary_units']} = "
                    f"{row['ratio']:.2f}")
        return (f" / held at knee_units={row['knee_units']}{held} = "
                f"{row['ratio']:.2f} (probe boundary "
                f"{row['boundary_units']})")

    detail = "; ".join(
        f"{row['model']}: largest granted unit_budget {row['peak_unit_budget']}"
        + (" (no grant lines in the log, so healthrec's published budget "
           "stands in)" if row["source"] == "published" else
           f" (published {row['published_unit_budget']})")
        + against(row)
        for row in rows
    )
    if not any(row.get("boundary_units") for row in rows):
        # Nothing to divide by: a missing input, so SKIP, never a green row.
        return Verdict("utilization", "SKIP",
                       detail + "  -- no probe boundary for any model: pass "
                       "--probe bisect-<model>.json (preferred: the check uses "
                       "`bisect.largest_ok_units`) and/or "
                       "--probe probe-<model>.json",
                       {"models": rows})
    return Verdict("utilization", verdict,
                   detail + f"  [floor {threshold:.2f}]", {"models": rows})


def check_throughput(ctx: Context) -> Verdict:
    """Items/s from `LogRecord` vs the C0 baseline."""
    records = _log_records(ctx.jobs)
    if not records:
        return Verdict("throughput", "SKIP",
                       "jobs.json has no LogRecord history entries")
    clock = ctx.clock_step
    baseline = ctx.args.baseline_items_per_s
    baseline_clock = None
    if baseline is None and ctx.args.baseline_jobs:
        path = Path(ctx.args.baseline_jobs)
        if path.name == "jobs.json":
            baseline_clock = _clock_step(read_json(path.with_name("legs.json")))
        # Both sides corrected for the clock step, or neither.
        if clock is None or baseline_clock is None:
            clock = baseline_clock = None
        baseline = _items_per_s(_log_records(read_json(path)), baseline_clock)
    ours = _items_per_s(records, clock)
    step = clock[0] if clock else None
    if not baseline:
        return Verdict("throughput", "INFO",
                       f"{ours:.3f} items/s over {len(records)} job(s); "
                       "no baseline given (--baseline-jobs/--baseline-items-per-s)",
                       {"items_per_s": ours, "jobs": len(records),
                        "clock_step_s": step})
    ratio = ours / baseline if baseline else float("inf")
    verdict = "PASS" if ratio >= ctx.args.throughput_floor else "FAIL"
    return Verdict("throughput", verdict,
                   f"{ours:.3f} items/s vs baseline {baseline:.3f} = "
                   f"{ratio:.2f}x  [floor {ctx.args.throughput_floor:.2f}x]",
                   {"items_per_s": ours, "baseline_items_per_s": baseline,
                    "ratio": ratio, "jobs": len(records),
                    "clock_step_s": step,
                    "baseline_clock_step_s":
                        baseline_clock[0] if baseline_clock else None})


def _log_records(payload: Any) -> List[Dict[str, Any]]:
    if payload is None:
        return []
    if isinstance(payload, dict):
        for key in ("history", "logs", "records", "data"):
            if isinstance(payload.get(key), list):
                payload = payload[key]
                break
        else:
            payload = [payload] if "total_segments" in payload else []
    if not isinstance(payload, list):
        return []
    return [row for row in payload
            if isinstance(row, dict) and "total_segments" in row]


def _clock_step(legs: Optional[Dict[str, Any]]
                ) -> Optional[Tuple[float, float]]:
    """How far the wall clock stepped from the first `job_start` to the
    `job_end` after it, the job jobs.json records (their `iso` span less their
    `t_mono` span), and that `t_mono` span; None without `t_mono`."""
    events = iter((legs or {}).get("events") or [])
    start = next((event for event in events
                  if event.get("event") == "job_start"), {})
    end = next((event for event in events
                if event.get("event") == "job_end"), {})
    start_wall = _iso_epoch(str(start.get("iso", "")))
    end_wall = _iso_epoch(str(end.get("iso", "")))
    if None in (start.get("t_mono"), end.get("t_mono"), start_wall, end_wall):
        return None
    job_s = end["t_mono"] - start["t_mono"]
    return (end_wall - start_wall) - job_s, job_s


def _items_per_s(records: List[Dict[str, Any]],
                 clock: Optional[Tuple[float, float]] = None) -> float:
    """Items over the server's start-to-end spans, a record's busy time
    standing in for a span that is missing or not positive. A clock step
    (`clock`: the step and the job's monotonic seconds) of 1 s or more comes
    off the summed spans instead (the times are whole seconds, so a smaller
    step is noise), unless the corrected total is over the job's monotonic
    seconds or under the records' longer phase's busy seconds (also
    monotonic) by over 1 s per record: the job holds the spans and the spans
    hold that busy time, so the step fell outside them. Busy time stands in
    for all of them when a span is missing or the corrected total is under
    1 s per record."""
    items = sum(float(record.get("total_segments") or 0) for record in records)
    phases = [(float(record.get("inference_time") or 0),
               float(record.get("data_load_time") or 0)) for record in records]
    spans = [(_iso_epoch(str(record.get("start_time", "")).replace(" ", "T")),
              _iso_epoch(str(record.get("end_time", "")).replace(" ", "T")),
              sum(phase)) for record, phase in zip(records, phases)]
    step, job_s = clock or (0.0, 0.0)
    seconds = None
    if abs(step) >= 1:
        seconds = sum(busy for _, _, busy in spans)
        if all(start is not None and end is not None for start, end, _ in spans):
            corrected = sum(end - start for start, end, _ in spans) - step
            least = sum(max(phase) for phase in phases) - len(spans)
            if not least <= corrected <= job_s + len(spans):
                seconds = None
            elif corrected >= len(spans):
                seconds = corrected
    if seconds is None:
        seconds = sum(end - start if start is not None and end is not None
                      and end > start else busy for start, end, busy in spans)
    return items / seconds if seconds > 0 else 0.0


def check_persistence(ctx: Context) -> Verdict:
    """The store must be written within 30 s of an anchor advance.

    Same split again: an absent or empty store is a result (WARN, FAIL under
    `--learning`), an absent *log* a harness omission (SKIP)."""
    queued = ctx.log_events("queued a calibration profile update for the store")
    writes = ctx.log_events("wrote the local calibration store")
    after = ctx.after
    profiles = (after or {}).get("profile") or []
    if after is None or not profiles:
        return Verdict(
            "persistence", _no_store_verdict(ctx),
            ("no calibration.after.toml in the scenario directory"
             if after is None else
             "calibration.after.toml carries no [[profile]]")
            + " -- nothing was persisted; " + NO_STORE_HINT,
            {"profiles": 0, "after_present": after is not None,
             "queued": len(queued), "writes": len(writes),
             "learning": _declared_learning(ctx)},
        )
    if not queued and not writes:
        return Verdict(
            "persistence", "SKIP",
            f"{len(profiles)} profile(s) on disk, but the log carries no store "
            "lines to time the debounce against: capture panoptikon.log with "
            "RUST_LOG=info,panoptikon::inferio=trace (the store is there, so "
            "this is a missing input, not a missing measurement)",
            {"profiles": len(profiles), "log_events": len(ctx.log)},
        )
    worst = None
    for event in queued:
        if event["fields"].get("reason") != "anchor_advanced":
            continue
        later = [write for write in writes
                 if write["t_wall"] and event["t_wall"]
                 and write["t_wall"] >= event["t_wall"]]
        if not later:
            worst = float("inf")
            break
        delay = later[0]["t_wall"] - event["t_wall"]
        worst = delay if worst is None else max(worst, delay)
    anchors = {
        profile.get("inference_id"): profile.get("max_units_measured")
        for profile in profiles
    }
    before_anchors = {
        profile.get("inference_id"): profile.get("max_units_measured")
        for profile in ((ctx.before or {}).get("profile") or [])
    }
    regressions = {
        model: (before_anchors[model], anchors[model])
        for model in anchors
        if model in before_anchors
        and (before_anchors[model] or 0) > (anchors[model] or 0)
    }
    if worst is None:
        verdict = "INFO"
        detail = (f"{len(profiles)} profile(s); no anchor_advanced update was "
                  f"queued during the recording")
    elif worst == float("inf"):
        verdict = "FAIL"
        detail = "an anchor advance was queued but the store was never written"
    else:
        verdict = "PASS" if worst <= 30.0 else "FAIL"
        detail = (f"worst anchor-advance -> store-write delay {worst:.1f}s "
                  f"[threshold 30s]; {len(writes)} write(s), "
                  f"{len(profiles)} profile(s)")
    if regressions:
        verdict = "FAIL"
        detail += f"; anchor regressed for {regressions}"
    return Verdict("persistence", verdict, detail,
                   {"queued": len(queued), "writes": len(writes),
                    "profiles": len(profiles), "anchors": anchors,
                    "before_anchors": before_anchors,
                    "regressions": regressions})


def _idle_spans(legs: Optional[Dict[str, Any]]) -> List[Tuple[float, float]]:
    """From each drained `job_end` (or the hog stop) to the next `job_start`,
    else to the end of the recording. A job cut at `--job-cap` still runs."""
    spans: List[Tuple[float, float]] = []
    opened: Optional[float] = None
    for event in (legs or {}).get("events") or []:
        t_wall = _iso_epoch(str(event.get("iso", "")))
        if t_wall is None:
            continue
        if event.get("event") == "hog_stop_requested" or (
                event.get("event") == "job_end" and event.get("outcome") == "drained"):
            opened = t_wall if opened is None else opened
        elif event.get("event") == "job_start" and opened is not None:
            spans.append((opened, t_wall))
            opened = None
    if opened is not None:
        spans.append((opened, math.inf))
    return spans


def _void_hog_events(legs: Optional[Dict[str, Any]],
                     hog: List[Dict[str, Any]]) -> List[str]:
    """The hog events whose change the hog did not make before the next
    event, by its `held_mb` with progress rows: pressure asked (any leave-free
    level, or a hold above 0 at or above what the hog held) and `held_mb` rose
    by less than one chunk, or a lower hold asked and it neither fell by one
    chunk nor reached it. Also those `legs.py` did not fire because the jobs
    had ended, or whose request failed."""
    header = next((row for row in hog if row.get("kind") == "header"), {})
    chunk = header.get("chunk_mb") or 1
    states = [(row["t_wall"], row.get("held_mb") or 0)
              for row in hog if row.get("kind") in ("state", "progress", "final")]
    requests, after_job = [], []
    for event in (legs or {}).get("events") or []:
        t_wall = _iso_epoch(str(event.get("iso", "")))
        if event.get("event") == "hog_event_request" and t_wall is not None:
            requests.append((t_wall, event))
        elif event.get("event") in ("hog_event_void", "hog_event_failed"):
            after_job.append(str(event.get("label") or f"t+{event.get('at_s')}s"))
    void = []
    for index, (start, event) in enumerate(requests):
        end = requests[index + 1][0] if index + 1 < len(requests) else math.inf
        held = ([mb for t_wall, mb in states if t_wall <= start] or [0])[-1]
        later = [mb for t_wall, mb in states if start < t_wall <= end]
        kind, _, mb = str(event.get("query")).partition("=")
        asked = kind == "leave_free" or kind == "mb" and int(mb) > 0 and int(mb) >= held
        lowered = kind == "mb" and int(mb) < held
        if (asked and max(later, default=held) - held < chunk
                or lowered and min(later, default=held) > max(int(mb), held - chunk)):
            void.append(str(event.get("label") or f"t+{event.get('at_s')}s"))
    return list(dict.fromkeys(void + after_job))


def _chained_jobs(legs: Optional[Dict[str, Any]], root: Optional[Path]
                  ) -> List[Dict[str, Any]]:
    """Each `legs.json` `jobs` row with a tag, and its setter's newest
    record from the `jobs<tag>.json` legs.py saved after it (None when there
    is none). jobs.json is saved after the first job only, so a chain's later
    models and every S3 resume are judged from these."""
    rows = []
    for row in (legs or {}).get("jobs") or []:
        if not isinstance(row, dict) or not row.get("tag"):
            continue
        records = (_log_records(read_json(root / f"jobs{row['tag']}.json"))
                   if root is not None else [])
        record = next((record for record in records
                       if record.get("setter") == row.get("model")), None)
        rows.append({"tag": row["tag"], "model": row.get("model"),
                     "round": row.get("round"), "record": record})
    return rows


def _unfinished_jobs(legs: Optional[Dict[str, Any]]) -> List[str]:
    events = (legs or {}).get("events") or []
    ends = [str(event.get("outcome")) for event in events
            if event.get("event") == "job_end"]
    starts = sum(1 for event in events if event.get("event") == "job_start")
    return ([outcome for outcome in ends if outcome != "drained"]
            + ["no job_end"] * max(0, starts - len(ends)))


def check_job_outcome(ctx: Context) -> Verdict:
    """Jobs must complete; item failures only where the scenario poisoned them.

    A job legs.py stopped waiting for (`--job-cap`) or never saw end is in
    neither jobs.json nor the queue outcomes, so `legs.json` is read too."""
    unfinished = ctx.unfinished_jobs
    # Throughput and the clock step stay on jobs.json; outcomes cover every job.
    records = _log_records(ctx.jobs) + [row["record"] for row in ctx.chained_jobs
                                        if row["record"] is not None]
    unrecorded = [f"{row['model']} ({row['tag']})" for row in ctx.chained_jobs
                  if row["record"] is None]
    queue_outcomes: List[Dict[str, Any]] = []
    if isinstance(ctx.jobs, dict) and isinstance(ctx.jobs.get("outcomes"), list):
        queue_outcomes = ctx.jobs["outcomes"]
    for sample in reversed(ctx.health_samples):
        if queue_outcomes:
            break
        outcomes = (sample.get("queue") or {}).get("outcomes")
        if outcomes:
            queue_outcomes = outcomes
    if not records and not queue_outcomes and not unfinished and not unrecorded:
        if ctx.jobs is None:
            return Verdict("job_outcome", "SKIP",
                           "no jobs.json and no queue outcomes")
        # The file is there and lists nothing: the leg queued no job at all,
        # which is a fault, not a gap in the recording.
        return Verdict("job_outcome", "FAIL",
                       "jobs.json carries no job record and there are no "
                       "queue outcomes: nothing was ever queued, so nothing "
                       "else in this report measures anything")
    # `completed` and `failed` on a job record are flags (this job completed /
    # this job failed), not item counts: `failed_items` is the count
    # `--expect-failures` judges. Older records predate `failed_items` and
    # carry `failed = 0`, so the fallback keeps their reading unchanged.
    failed = sum(int(record["failed_items"]) if record.get("failed_items") is not None
                 else int(record.get("failed") or 0)
                 for record in records)
    errors = sum(int(record.get("errors") or 0) for record in records)
    completed = sum(int(record.get("completed") or 0) for record in records)
    bad_outcomes = [row for row in queue_outcomes
                    if row.get("status") not in (None, "completed")]
    # A setter that found nothing to run on completes in seconds with every
    # other clause passing on no data at all, which is how a stale corpus
    # reads as a green leg (`total_available: 0`, zero items, every check
    # PASS).
    empty = [str(record.get("setter") or "?") for record in records
             if not int(record.get("total_segments") or 0)]
    over = failed > ctx.args.expect_failures
    # A scenario can declare that its setters are *meant* to find no items:
    # a fixture that dies inside `load()` records zero by construction, and
    # the rule that catches a stale corpus needs an escape for it.
    expected_empty = bool(getattr(ctx.args, "expect_empty_setters", False))
    # Declared and none ran on 0 items: the fault never fired.
    unfired = expected_empty and bool(records) and not (empty or unrecorded)
    # A scenario can declare that a whole job is *meant* to fail, or it would
    # report `job_outcome FAIL` for doing exactly what it set out to do.
    expected_bad = ctx.args.expect_failed_jobs
    over_jobs = len(bad_outcomes) > expected_bad
    verdict = ("FAIL" if (over or over_jobs or unfinished or unfired
                          or ((empty or unrecorded) and not expected_empty))
               else "PASS")
    return Verdict(
        "job_outcome", verdict,
        f"{len(records)} job record(s): {completed} completed, "
        f"{failed} failed item(s) (expected <= {ctx.args.expect_failures}), "
        f"{errors} errors; queue outcomes: "
        f"{[row.get('status') for row in queue_outcomes] or 'none'}"
        + (f" ({len(bad_outcomes)} not completed, expected <= {expected_bad})"
           if (bad_outcomes or expected_bad) else "")
        + (f"; {', '.join(empty)} ran on 0 items, as declared"
           if empty and expected_empty else
           f"; NO ITEMS: {', '.join(empty)} ran on 0 items, so nothing here "
           f"measures anything - check the corpus and, for a derived setter, "
           f"that its source setter ran first" if empty else
           "; declared empty setters, none ran on 0 items" if unfired else "")
        + (f"; legs.py saw {len(unfinished)} job(s) not drain: "
           f"{', '.join(unfinished)}" if unfinished else "")
        + (f"; NO RECORD for {', '.join(unrecorded)}: the job history saved "
           f"after it has no record of its setter" if unrecorded else ""),
        {"completed": completed, "failed": failed, "errors": errors,
         "outcomes": queue_outcomes, "records": len(records),
         "failed_jobs": len(bad_outcomes), "empty_jobs": empty,
         "unfinished_jobs": unfinished, "unrecorded_jobs": unrecorded,
         "chained_jobs": len(ctx.chained_jobs),
         "expected_failed_jobs": expected_bad,
         "expected_empty_setters": expected_empty},
    )


def _grant_in_window(event: Dict[str, Any], start: Optional[float],
                     end: Optional[float], uuid: Optional[str]) -> bool:
    """Was this grant issued on this GPU in the window the sample closes?"""
    t_wall = event["t_wall"]
    if t_wall is None or end is None or t_wall > end:
        return False
    if start is not None and t_wall <= start:
        return False
    gpu = event["fields"].get("gpu")
    return gpu is None or uuid is None or str(gpu) == str(uuid)


#: The first line of a model load (`manager.rs`), logged before its
#: reservations are taken, and the lines that end one. A load that fails
#: without a line stays open until the model's next load or the recording's
#: end, so it can only be read as in flight.
LOAD_START_LINE = "resolved cost dimension"
LOAD_END_LINES = ("admitted a worker to a GPU's ledger", "replica loaded",
                  "worker died fatally", "load failed")
#: A load's reservations are dropped when its function returns, just after
#: its last end line, and a health sample is stamped when it was asked for.
LOAD_SLACK_S = 2.0


def _load_windows(ctx: Context) -> Optional[List[Tuple[float, float]]]:
    """Each model load, from its start line to its last end line before the
    model's next start (or the recording's end). `None` when the log carries
    no start line at all (a log without DEBUG `panoptikon::inferio`): then no
    reservation can be told from a load."""
    starts: Dict[str, List[float]] = {}
    for event in ctx.log_events(LOAD_START_LINE):
        if event["t_wall"] is not None:
            starts.setdefault(str(event["fields"].get("model")), []).append(
                event["t_wall"])
    if not starts:
        return None
    ends: Dict[str, List[float]] = {}
    for event in ctx.log:
        if event["t_wall"] is not None and event["message"].startswith(LOAD_END_LINES):
            ends.setdefault(str(event["fields"].get("model")), []).append(
                event["t_wall"])
    windows = []
    for model, times in starts.items():
        times.sort()
        for index, start in enumerate(times):
            until = times[index + 1] if index + 1 < len(times) else math.inf
            closing = [t for t in ends.get(model, []) if start <= t < until]
            windows.append((start, max(closing) if closing else until))
    return windows


def _load_in_flight(windows: List[Tuple[float, float]], t_wall: float) -> bool:
    return any(start - LOAD_SLACK_S <= t_wall <= end + LOAD_SLACK_S
               for start, end in windows)


def check_ledger_invariant(ctx: Context) -> Verdict:
    """The admission invariant, in both of the forms it has.

    Strict form: on every GPU sample, our charges plus our load
    reservations are at most `limit_mb`. Each breach is classified by what
    caused it. `over_grant`: a grant was issued in that sample beyond the
    headroom it was priced against, which is the ledger over-committing and
    the only shape that FAILs. `limit_fell`: the limit dropped under a
    footprint or reservation that already existed -- external usage rose after
    our pool grew, or a placeholder reservation on a squeezed GPU (the
    second shape is closed by commit ba6708e4) -- which is WARN.

    A load reservation lives from a load's start line to its last end line
    (`_load_windows`). One held on a sample where no load is in flight is
    `stuck_reservation` and FAILs, breach or not; without load lines in the
    log a reservation cannot be placed, and the row WARNs. The form that must
    always hold is `grant_safety`'s, restated on this row. See the README's
    "Checks".
    """
    if not ctx.health_samples:
        return Verdict("ledger_invariant", "SKIP", "no healthrec.jsonl")
    # The restated form, from the grant lines rather than the health samples.
    grants = ctx.log_events("issued a memory grant")
    over_headroom = [event for event in grants
                     if grant_over_headroom(event["fields"])]
    loads = _load_windows(ctx)
    breaches = []
    counts = {"over_grant": 0, "limit_fell": 0, "stuck_reservation": 0}
    stuck = []
    unplaced = 0
    checked = 0
    previous_t: Optional[float] = None
    for sample in ctx.health_samples:
        end = sample.get("t_wall")
        for gpu in health_gpus(sample.get("health")):
            limit = gpu.get("limit_mb")
            if limit is None:
                continue
            checked += 1
            reserved = int(gpu.get("load_reservations_mb") or 0)
            held = reserved > 0 and end is not None
            outside = held and loads is not None and not _load_in_flight(loads, end)
            unplaced += held and loads is None
            if outside:
                stuck.append({"iso": sample["iso"], "gpu": gpu.get("gpu_uuid"),
                              "load_reservations_mb": reserved})
            used = int(gpu.get("charges_mb") or 0) + reserved
            if used <= int(limit):
                continue
            uuid = gpu.get("gpu_uuid")
            culprit = next((event for event in over_headroom
                            if _grant_in_window(event, previous_t, end, uuid)),
                           None)
            klass = ("over_grant" if culprit else
                     "stuck_reservation" if outside else "limit_fell")
            counts[klass] += 1
            breaches.append({"iso": sample["iso"], "gpu": uuid,
                             "charges_mb": gpu.get("charges_mb"),
                             "load_reservations_mb":
                                 gpu.get("load_reservations_mb"),
                             "limit_mb": limit,
                             "external_mb": gpu.get("external_mb"),
                             "class": klass,
                             "grant_iso": culprit["ts"] if culprit else None})
        if end is not None:
            previous_t = end
    if checked == 0:
        return Verdict("ledger_invariant", "SKIP", "no GPU carried a limit_mb")

    if counts["over_grant"] or stuck:
        verdict = "FAIL"
    elif counts["limit_fell"] or unplaced:
        verdict = "WARN"
    else:
        verdict = "PASS"
    detail = (f"strict: {len(breaches)} of {checked} GPU-samples had charges + "
              f"load reservations > limit_mb ({counts['over_grant']} "
              f"over_grant, a grant issued in that sample beyond its priced "
              f"headroom; {counts['limit_fell']} limit_fell, the limit dropping "
              f"under a footprint or reservation already held; "
              f"{counts['stuck_reservation']} stuck_reservation). "
              f"{len(stuck)} GPU-samples held a load reservation with no "
              f"load in flight"
              + (f"; {unplaced} held one the log cannot place: no "
                 f"`{LOAD_START_LINE}` line (DEBUG panoptikon::inferio)"
                 if unplaced else "")
              + ". our own residents: "
              + (f"{len(over_headroom)} of {len(grants)} grants exceeded the "
                 f"headroom they were priced against"
                 if grants else "no grant lines to check"))
    return Verdict("ledger_invariant", verdict, detail,
                   {"checked": checked, "breaches": breaches[:10],
                    "breach_classes": counts,
                    "stuck_reservations": stuck[:10],
                    "stuck_samples": len(stuck),
                    "unplaced_reservations": unplaced,
                    "load_windows": None if loads is None else len(loads),
                    "grants": len(grants),
                    "grants_over_headroom": len(over_headroom)})


def check_hog_tracking(ctx: Context) -> Verdict:
    """`external_mb` must follow what hog.py actually holds (INFO, but see the FAIL form).

    Report-only in general: `external` is a window-boundary quantity with a
    real staleness, so a GPU that updates *late* is behaving as designed. One
    shape is not staleness and FAILs: a hog held at `HOG_STALL_MB` or more for
    `HOG_STALL_SECONDS` while `external_mb` never moved. A hog event that
    applied no pressure makes it WARN. See the README.
    """
    void = ctx.void_hog_events
    void_note = ("; WARN: the hog event(s) " + ", ".join(void) + " did not "
                 "happen: the jobs had ended, the request failed, or no "
                 "hog.jsonl row shows the hog holding one chunk more (or, for a "
                 "lower hold, one chunk less or the hold) before the next event"
                 if void else "")
    if not ctx.hog_samples or not ctx.health_samples:
        return Verdict("hog_tracking", "WARN" if void else "SKIP",
                       "needs hog.jsonl and healthrec.jsonl" + void_note,
                       {"void_events": void})
    header = next((row for row in ctx.hog if row.get("kind") == "header"), {})
    gpu_uuid = header.get("gpu_uuid")
    if header.get("target") == "ram":
        return Verdict("hog_tracking", "WARN" if void else "INFO",
                       "the hog pressured RAM, not a GPU; see the vramrec "
                       "MemAvailable and SReclaimable series" + void_note,
                       {"header": header, "void_events": void})
    rows = []
    worst_lag = 0.0
    worst = None
    for sample in ctx.health_samples:
        gpu = next((entry for entry in health_gpus(sample.get("health"))
                      if entry.get("gpu_uuid") == gpu_uuid), None)
        if gpu is None or not gpu.get("external_known"):
            continue
        hog = ctx.hog_at(sample["t_wall"])
        if hog is None:
            continue
        vram = ctx.vram_at(sample["t_wall"])
        oracle_used = None
        if vram is not None:
            oracle = ctx.oracle_gpu(vram, gpu_uuid)
            oracle_used = oracle.get("used_mb") if oracle else None
        rows.append({"t_wall": sample["t_wall"], "iso": sample["iso"],
                     "external_mb": gpu.get("external_mb"),
                     "hog_held_mb": hog.get("held_mb"),
                     "gpu_used_mb": oracle_used,
                     "sample_age_ms": gpu.get("external_sample_age_ms")})
    if not rows:
        return Verdict("hog_tracking", "WARN" if void else "SKIP",
                       f"no health sample joined the hog on GPU {gpu_uuid}" + void_note,
                       {"void_events": void})
    ages = [row["sample_age_ms"] for row in rows if row["sample_age_ms"] is not None]
    max_age = max(ages) / 1000.0 if ages else None
    # Track the correlation of the two deltas rather than absolute agreement:
    # `external` also contains whatever else lives on the GPU.
    deltas = []
    for previous, current in zip(rows, rows[1:]):
        d_hog = (current["hog_held_mb"] or 0) - (previous["hog_held_mb"] or 0)
        d_ext = (current["external_mb"] or 0) - (previous["external_mb"] or 0)
        if abs(d_hog) >= 256:
            deltas.append({"iso": current["iso"], "d_hog_mb": d_hog,
                           "d_external_mb": d_ext})

    # The FAIL form: wall time between two consecutive joined samples that
    # were *both* above the threshold, so a spike buys no time.
    held_seconds = 0.0
    for previous, current in zip(rows, rows[1:]):
        if ((previous["hog_held_mb"] or 0) >= HOG_STALL_MB
                and (current["hog_held_mb"] or 0) >= HOG_STALL_MB):
            held_seconds += current["t_wall"] - previous["t_wall"]
    externals = {row["external_mb"] for row in rows}
    external_moved = len(externals) > 1
    stalled = held_seconds > HOG_STALL_SECONDS and not external_moved

    detail = (
        f"{len(rows)} joined samples on {gpu_uuid}; hog held "
        f"{min(row['hog_held_mb'] or 0 for row in rows)}.."
        f"{max(row['hog_held_mb'] or 0 for row in rows)} MiB; external_mb "
        f"{min(row['external_mb'] or 0 for row in rows)}.."
        f"{max(row['external_mb'] or 0 for row in rows)} MiB; worst "
        f"external_sample_age {max_age if max_age is None else round(max_age, 1)}s; "
        f"{len(deltas)} step(s) >= 256 MiB"
    )
    if stalled:
        detail += (f"  -- FAIL: the hog held >= {HOG_STALL_MB} MiB for "
                   f"{held_seconds:.0f}s (> {HOG_STALL_SECONDS:.0f}s) and "
                   f"external_mb never moved from "
                   f"{next(iter(externals))} across the whole recording. That "
                   f"is not a late health update -- a GPU that updates "
                   f"late still moves")
    else:
        detail += (f"; the hog held >= {HOG_STALL_MB} MiB for "
                   f"{held_seconds:.0f}s and external_mb "
                   + ("moved" if external_moved else "never moved")
                   + f" [FAIL needs both: > {HOG_STALL_SECONDS:.0f}s held and "
                     f"no movement at all]")
    return Verdict(
        "hog_tracking", "FAIL" if stalled else ("WARN" if void else "INFO"),
        detail + void_note,
        {"joined": len(rows), "steps": deltas[:20], "void_events": void,
         "max_external_sample_age_s": max_age,
         "hog_held_seconds_over_threshold": round(held_seconds, 1),
         "hog_threshold_mb": HOG_STALL_MB,
         "stall_threshold_s": HOG_STALL_SECONDS,
         "external_moved": external_moved,
         "distinct_external_mb": len(externals)},
    )


def check_ramp_progress(ctx: Context) -> Verdict:
    """The batch size must actually move: `unit_budget` over time."""
    if not ctx.health_samples:
        return Verdict("ramp_progress", "SKIP", "no healthrec.jsonl")
    rows = _budget_rows(ctx)
    if not rows:
        return Verdict("ramp_progress", "SKIP", "no workers in any health sample")
    # A size this leg measured can sit at the seed and be right; a size
    # resumed from the store or opened at 64 still gets the note below.
    stalled_at_64 = [model for model, row in rows.items()
                     if row["peak"] == 64 and not row["measured"]]
    detail = "; ".join(
        f"{model}: unit_budget {row['first']} -> peak {row['peak']} "
        f"(last {row['last']}, fit samples {row['fit_samples']}"
        + (f", knee {row['knee']}, low {row['low']}" if row["knee"] else "")
        + ")"
        for model, row in rows.items()
    )
    if stalled_at_64:
        detail += (f"  [peak exactly 64 for {', '.join(stalled_at_64)}: check "
                   f"REQUEST_UNIT_BUDGET]")
    return Verdict("ramp_progress", "INFO", detail, {"models": rows})


def check_calibration_learned(ctx: Context) -> Verdict:
    """A learning leg must end having learned something: fit samples, a store, a moved anchor.

    `ramp_progress`'s three numbers promoted to a verdict, so a leg that
    stopped measuring cannot come back green on SKIPs alone. FAILs only for a
    leg that declares itself a learning scenario, on any one of: `fit samples
    == 0` for some model, no `[[profile]]` in `calibration.after.toml`, a peak
    `unit_budget` no higher than the first recorded. See the README's "Checks".

    A model with a `knee_is_local` size this leg measured (`_budget_rows`'
    `measured`) does not count as "never left the seed"; a size resumed from
    the store, or the size a replica opened at, still does.
    """
    learning = _declared_learning(ctx)
    profiles = (ctx.after or {}).get("profile") or []
    rows = _budget_rows(ctx)

    reasons: List[str] = []
    notes: List[str] = []
    unreached: List[str] = []
    if not rows:
        reasons.append("no worker appears in any health sample"
                       if ctx.health_samples else
                       "no healthrec.jsonl, so no unit_budget or fit samples "
                       "could be read")
    else:
        no_fit = sorted(model for model, row in rows.items()
                        if row["fit_samples"] == 0)
        if no_fit:
            reasons.append("fit samples == 0 for " + ", ".join(no_fit))
        measured = {model for model, row in rows.items() if row["measured"]}
        flat = [model for model, row in rows.items()
                if row["peak"] <= row["first"] and model not in measured]
        # The budget steps up only after a window measured at it. A window is
        # queue-bound when it formed short of the ledger's window target
        # (three batches at the budget); a flat model whose every window was
        # queue-bound is not decidable.
        counts: Dict[str, Tuple[int, int]] = {}
        for sample in ctx.health_samples:
            for entry in (sample.get("health") or {}).get("models") or []:
                counts[str(entry.get("inference_id"))] = (
                    int(entry.get("queue_bound_windows") or 0),
                    int(entry.get("total_batches") or 0))
        short = {model: total for model, (bound, total) in counts.items()
                 if 0 < total == bound}
        job_bound = {model for model in flat if model in short}
        unreached = sorted(f"{model} (seed {rows[model]['first']}, all "
                           f"{short[model]} windows)" for model in job_bound)
        if unreached:
            notes.append("not decidable, every window formed short of the "
                         "window target (three batches at the budget): "
                         + ", ".join(unreached))
        stuck = sorted(f"{model} (seed {rows[model]['first']}, peak "
                       f"{rows[model]['peak']})"
                       for model in flat if model not in job_bound)
        if stuck:
            reasons.append("peak unit_budget never left the seed for "
                           + ", ".join(stuck))
        braked = sorted(
            f"{model} (seed {rows[model]['first']}, first left in place at "
            f"{rows[model]['knee_first']}, moved "
            f"{rows[model]['knee_moves']} time(s), at most "
            f"{rows[model]['knee']}, ran as low as {rows[model]['low']})"
            for model in measured
            if rows[model]["peak"] <= rows[model]["first"])
        if braked:
            notes.append("at a working size a trial left in place: "
                         + ", ".join(braked))
    if ctx.after is None:
        reasons.append("no calibration.after.toml in the scenario directory")
    elif not profiles:
        reasons.append("calibration.after.toml carries no [[profile]]")

    detail = "; ".join(
        f"{model}: unit_budget {row['first']} -> peak {row['peak']} "
        f"(last {row['last']}, fit samples {row['fit_samples']}"
        + (f", knee {row['knee']}" if row["knee"] else "") + ")"
        for model, row in rows.items()
    ) or "no worker series"
    detail += f"; {len(profiles)} profile(s) in the store"
    if notes:
        detail += "  [" + "; ".join(notes) + "]"
    if reasons:
        detail += "  -- NOTHING WAS LEARNED: " + "; ".join(reasons)
    if learning:
        verdict = "FAIL" if reasons else "INFO" if unreached else "PASS"
    else:
        verdict = "INFO"
        detail += ("  [report-only: this leg did not declare itself a learning "
                   "scenario -- pass --learning, or name calibration_learned "
                   "in --checks, to make it a verdict]")
    return Verdict("calibration_learned", verdict, detail,
                   {"models": rows, "profiles": len(profiles),
                    "learning": learning, "reasons": reasons,
                    "notes": notes})


#: The lines that show a trial measured the sizes next to the working size
#: (`ramp.rs`): its end, at INFO, and each move, at DEBUG.
TRIAL_LINES = ("a batch size trial is over",
               "a larger batch size measured faster and is kept",
               "a smaller batch size measured as fast and is kept")


def _worker_residencies(ctx: Context) -> Dict[Tuple[str, Any], List[List[Dict[str, Any]]]]:
    """Per (model, GPU), the `/health` worker rows of each residency, with
    `t_wall`: a residency ends at an answered sample that does not list it."""
    out: Dict[Tuple[str, Any], List[List[Dict[str, Any]]]] = {}
    open_keys: Set[Tuple[str, Any]] = set()
    stops = [t_wall for t_wall, _, _ in ctx.restarts]
    previous_t = -math.inf
    for sample in ctx.health_samples:
        health = sample.get("health") or {}
        if not health.get("ok"):
            continue
        # A restart ends every residency, answered sample between or not.
        if any(previous_t < stop <= sample["t_wall"] for stop in stops):
            open_keys.clear()
        previous_t = sample["t_wall"]
        seen = set()
        for worker in health.get("workers") or []:
            key = (str(worker.get("inference_id")), worker.get("gpu_uuid"))
            seen.add(key)
            runs = out.setdefault(key, [])
            if key not in open_keys:
                runs.append([])
                open_keys.add(key)
            runs[-1].append({**worker, "t_wall": sample["t_wall"]})
        open_keys &= seen
    return out


def _trial_line_between(ctx: Context, key: Tuple[str, Any], start: float,
                        end: float) -> bool:
    return any(start - SETTLE_LOG_SLACK_S < (event["t_wall"] or -math.inf)
               <= end + SETTLE_LOG_SLACK_S
               and str(event["fields"].get("model")) == key[0]
               and (key[1] is None or str(event["fields"].get("gpu")) == str(key[1]))
               for event in ctx.log if event["message"] in TRIAL_LINES)


RETIRED_RAMP = ("recorded under the retired ramp: the grant lines carry "
                "`ramp_step`, none `working_units`")


def _retired_ramp(ctx: Context) -> bool:
    """A build from before the 2026-10-02 gain rule: its grant lines name a
    `ramp_step`, the current ones the `working_units`."""
    grants = ctx.log_events("issued a memory grant")
    return (any("ramp_step" in event["fields"] for event in grants)
            and not any("working_units" in event["fields"] for event in grants))


def _positive(value: Any) -> Optional[int]:
    return int(value) if isinstance(value, (int, float)) and value > 0 else None


#: `ledger/mod.rs`: a size needs this many rates for a median
#: (`quiet_rate`), and a smaller size is kept only within `1 / KNEE_RATIO`
#: of the fastest, scaled by the doublings between them (`ramp.rs` `share`).
MIN_KNEE_BUCKET_SAMPLES = 2
KNEE_RATIO = 0.95
RATE_TOLERANCE = 1e-9


def _rate(value: Any) -> Optional[float]:
    return (float(value) if isinstance(value, (int, float)) and math.isfinite(value)
            and value > 0 else None)


def _trial_rates(ctx: Context) -> Dict[str, Any]:
    """What the kept-size lines' logged rates show (`ramp.rs`, since
    2026-12-19: `from_rate`/`from_samples` at the size left, `rate`/`samples`
    at the size kept, `best_*` at the fastest for a step down; a median is
    absent when its size has no rate).

    Necessary conditions of the rule, so a breach FAILs:
    - a kept size and the size left both have a median (`placed` and the
      step down compare `quiet_rate`s, which need `MIN_KNEE_BUCKET_SAMPLES`);
    - a step down keeps a size only when `best_rate < within * rate`,
      `within = (1 / KNEE_RATIO) ** min(1, log2(best_units / units))`.
    A larger size is kept when the size left was clearly slower than the
    fastest, which this line does not name, so a kept rate not above
    `from_rate` is only listed (WARN)."""
    lines = judged = 0
    violations: List[Dict[str, Any]] = []
    slower: List[Dict[str, Any]] = []
    for event in ctx.log:
        message = event["message"]
        if message not in TRIAL_LINES[1:]:
            continue
        lines += 1
        fields = event["fields"]
        if "samples" not in fields:
            continue
        judged += 1
        rate, from_rate = _rate(fields.get("rate")), _rate(fields.get("from_rate"))
        where = {"iso": event["ts"], "model": fields.get("model"),
                 "gpu": fields.get("gpu"), "from_units": fields.get("from_units"),
                 "units": fields.get("units"), "rate": rate, "from_rate": from_rate,
                 "samples": fields.get("samples"),
                 "from_samples": fields.get("from_samples")}
        counts = [fields.get("samples"), fields.get("from_samples")]
        up = message == TRIAL_LINES[1]
        if not up:
            counts.append(fields.get("best_samples"))
        if (rate is None or (up and from_rate is None)
                or any(not isinstance(count, int) or count < MIN_KNEE_BUCKET_SAMPLES
                       for count in counts)):
            violations.append({**where, "rule": "kept a size the rates could not place"})
            continue
        if up:
            if from_rate is not None and rate <= from_rate:
                slower.append(where)
            continue
        best, units, best_units = (_rate(fields.get("best_rate")),
                                   _positive(fields.get("units")),
                                   _positive(fields.get("best_units")))
        if best is None or units is None or best_units is None:
            violations.append({**where, "rule": "kept a size the rates could not place"})
            continue
        within = (1 / KNEE_RATIO) ** min(1.0, abs(math.log2(best_units / units)))
        if best >= within * rate * (1 + RATE_TOLERANCE):
            violations.append({**where, "best_rate": best, "best_units": best_units,
                               "rule": "stepped down to a size slower than the "
                                       "fastest by more than the knee ratio"})
    return {"lines": lines, "judged": judged, "violations": violations,
            "slower": slower}


def check_batch_growth(ctx: Context) -> Verdict:
    """The working size moves only on a trial, and the budget stays where the gain rule puts it.

    From `/health`, per worker (a model on one GPU) and residency, on the
    rule of docs/batch-calibration-design.md "Batch size: growing only on a
    measured gain" (`ramp.rs`):

    - `unit_budget` is at most the trial's size, else twice the working size
      `W` (memory granted nothing above `W`): every other limit only lowers it.
    - a trial runs at most `4 W`, `W` the largest working size since the
      sample before the trial (a step down keeps the size the climb measured).
    - a `W` that changes between two samples needs a trial: `trial_units` in
      either, or a `TRIAL_LINES` line for its model and GPU between them
      (FAIL; WARN when the recording has no log to show one).
    - the size a replica opens at (`W` first set) is one that ran: at most the
      largest grant budget, or published budget, before it.

    Past any bound FAILs. Where the kept-size lines carry their rates
    (`_trial_rates`), a move the rates cannot have placed FAILs, and a larger
    size kept at a median rate not above the one it left WARNs; older logs
    carry sizes only, and whether a move was earned is then not judged. A
    recording of the retired ramp (grant lines carry `ramp_step`, none
    `working_units`) SKIPs.
    """
    name = "batch_growth"
    if not ctx.health_samples:
        return Verdict(name, "SKIP", "no healthrec.jsonl")
    if _retired_ramp(ctx):
        return Verdict(name, "SKIP", RETIRED_RAMP)
    grants = ctx.log_events("issued a memory grant")
    budgets: Dict[Tuple[str, str], List[Tuple[float, int]]] = {}
    for event in grants:
        budget = _positive(event["fields"].get("unit_budget"))
        if budget and event["t_wall"] is not None:
            budgets.setdefault((str(event["fields"].get("model")),
                                str(event["fields"].get("gpu"))), []).append(
                (event["t_wall"], budget))
    violations: List[Dict[str, Any]] = []
    unproven: List[Dict[str, Any]] = []
    summary: Dict[str, Dict[str, int]] = {}
    judged = 0
    for key, runs in _worker_residencies(ctx).items():
        row = summary.setdefault(key[0], {"moves_up": 0, "moves_down": 0,
                                          "trial_samples": 0, "largest_trial": 0})
        for run in runs:
            reference = 0  # the largest W since the sample before the trial
            ran = 0
            previous: Optional[Dict[str, Any]] = None
            for worker in run:
                working = _positive(worker.get("knee_units"))
                trial = _positive(worker.get("trial_units"))
                budget = int(worker.get("unit_budget") or 0)
                ran = max([ran, budget] + [units for t, units in budgets.get(
                    (key[0], str(key[1])), []) if t <= worker["t_wall"] + SETTLE_LOG_SLACK_S])
                where = {"model": key[0], "gpu": key[1], "t_wall": worker["t_wall"],
                         "unit_budget": budget, "knee_units": working,
                         "trial_units": trial}
                was = _positive(previous.get("knee_units")) if previous else None
                if trial:
                    row["trial_samples"] += 1
                    row["largest_trial"] = max(row["largest_trial"], trial)
                    reference = max(reference, working or 0,
                                    0 if previous and previous.get("trial_units") else was or 0)
                else:
                    reference = 0
                if working:
                    judged += 1
                    if budget > max(trial or 0, 2 * working):
                        violations.append({**where, "rule": "budget past max(trial, 2W)"})
                    if trial and reference and trial > 4 * reference:
                        violations.append({**where, "rule": "trial past 4W",
                                           "from_units": reference})
                    if previous is not None and was is None and working > ran:
                        violations.append({**where, "rule": "opened above every "
                                           "size that ran", "largest_run": ran})
                if previous is not None and was and working and was != working:
                    row["moves_up" if working > was else "moves_down"] += 1
                    shown = (trial or previous.get("trial_units")
                             or _trial_line_between(ctx, key, previous["t_wall"],
                                                    worker["t_wall"]))
                    if not shown:
                        (violations if ctx.log else unproven).append(
                            {**where, "rule": "moved with no trial",
                             "from_units": was})
                previous = worker
    rates = _trial_rates(ctx)
    violations.extend(rates["violations"])
    if not judged and not rates["judged"]:
        return Verdict(name, "SKIP", "no worker sample carried a working size "
                       "(`knee_units`)")
    verdict = ("FAIL" if violations else "WARN" if unproven or rates["slower"]
               else "PASS")
    detail = "; ".join(
        f"{model}: {row['moves_up']} up / {row['moves_down']} down, "
        f"{row['trial_samples']} trial sample(s), largest trial size "
        f"{row['largest_trial'] or '-'}" for model, row in sorted(summary.items()))
    detail += (f"; {len(violations)} past the gain rule's bounds"
               + (": " + ", ".join(sorted({row['rule'] for row in violations}))
                  if violations else "")
               + (f"; {len(unproven)} move(s) with no trial sample and no log to "
                  "show a trial" if unproven else ""))
    if rates["judged"]:
        detail += (f"; {rates['judged']} of {rates['lines']} kept-size line(s) "
                   f"judged on their rates, "
                   f"{len(rates['violations'])} the rates cannot have placed, "
                   f"{len(rates['slower'])} larger size(s) kept at a median rate "
                   "not above the size left")
    else:
        detail += (f" [{rates['lines']} kept-size line(s), none with rates: "
                   "whether a trial earned its move is not judged]")
    return Verdict(name, verdict, detail,
                   {"models": summary, "violations": violations[:10],
                    "unproven": unproven[:10], "judged_samples": judged,
                    "kept_lines": rates["lines"], "kept_lines_judged": rates["judged"],
                    "kept_slower": rates["slower"][:10]})


def check_restart_resume(ctx: Context) -> Verdict:
    """After each restart, a worker opens at the stored working size and anchor.

    `calibration_store.rs` `seed_calibration_locked`: a local row with a fit
    confers its `knee_units` (marked `knee_is_local`) and its
    `max_units_measured` (as a claim); without a fit, neither. The store is
    the snapshot `legs.py` took before the restart. Judged on the first
    `/health` sample of each worker after it, unless a trial line came first;
    a model with several rows in the snapshot (architectures, dtypes) is not
    decidable. A stored model no worker resumed is named, not judged:
    `legs.py` decides which models the second job runs. A recording of the
    retired ramp SKIPs, as in `batch_growth`."""
    name = "restart_resume"
    if not ctx.restarts:
        return Verdict(name, "SKIP", "no `gateway_stopped` restart in legs.json")
    if _retired_ramp(ctx):
        return Verdict(name, "SKIP", RETIRED_RAMP)
    mismatches: List[Dict[str, Any]] = []
    notes: List[str] = []
    compared = 0
    stores = 0
    residencies = _worker_residencies(ctx)
    for index, (t_restart, store, store_name) in enumerate(ctx.restarts):
        until = (ctx.restarts[index + 1][0] if index + 1 < len(ctx.restarts)
                 else math.inf)
        if not store or "__error__" in store:
            notes.append(f"restart {index + 1}: no readable {store_name}")
            continue
        stores += 1
        rows: Dict[str, List[Dict[str, Any]]] = {}
        for profile in store.get("profile") or []:
            rows.setdefault(str(profile.get("inference_id")), []).append(profile)
        resumed = set()
        for key, runs in residencies.items():
            first = next((run[0] for run in runs
                          if t_restart < run[0]["t_wall"] < until), None)
            if first is None or key[0] not in rows:
                continue
            resumed.add(key[0])
            if len(rows[key[0]]) != 1:
                notes.append(f"restart {index + 1}: {key[0]}: {len(rows[key[0]])} "
                             f"rows in {store_name}, not decidable")
                continue
            if _trial_line_between(ctx, key, t_restart, first["t_wall"]):
                notes.append(f"restart {index + 1}: {key[0]}: a trial ran before "
                             "its first sample")
                continue
            row = rows[key[0]][0]
            if not float(row.get("slope_mb_per_unit") or 0) > 0:
                notes.append(f"restart {index + 1}: {key[0]}: no fit stored, "
                             "opens at the seed")
                continue
            stored_w, anchor = _positive(row.get("knee_units")), _positive(
                row.get("max_units_measured"))
            if not stored_w and not anchor:
                notes.append(f"restart {index + 1}: {key[0]}: neither working "
                             "size nor anchor stored")
                continue
            compared += 1
            got_w = _positive(first.get("knee_units"))
            got_anchor = int(first.get("max_units_measured") or 0)
            wrong = []
            if stored_w and (got_w != stored_w or not first.get("knee_is_local")):
                wrong.append(f"knee_units {got_w} (local={first.get('knee_is_local')}) "
                             f"for stored {stored_w}")
            if anchor and got_anchor < anchor:
                wrong.append(f"max_units_measured {got_anchor} for stored {anchor}")
            if wrong:
                mismatches.append({"model": key[0], "gpu": key[1],
                                   "restart": index + 1, "wrong": wrong})
        missing = sorted(set(rows) - resumed)
        if missing:
            notes.append(f"restart {index + 1}: stored but never resident after "
                         f"it: {', '.join(missing)}")
    if not stores:
        return Verdict(name, "SKIP", "; ".join(notes), {"notes": notes})
    verdict = "FAIL" if mismatches else "PASS" if compared else "WARN"
    detail = (f"{len(ctx.restarts)} restart(s); {compared} resumed worker(s) "
              f"compared with the stored size and anchor, {len(mismatches)} "
              "did not open at them"
              + "".join(f"; {row['model']}: " + ", ".join(row["wrong"])
                        for row in mismatches[:5])
              + (" -- nothing comparable" if not compared else "")
              + ("  [" + "; ".join(notes) + "]" if notes else ""))
    return Verdict(name, verdict, detail, {"compared": compared,
                                           "mismatches": mismatches,
                                           "notes": notes})


def _restarts(legs: Optional[Dict[str, Any]], root: Optional[Path]
              ) -> List[Tuple[float, Optional[Dict[str, Any]], str]]:
    """Each S3 restart in `legs.json` (`gateway_stopped`), with the store
    snapshot `legs.py` took before it: `rounds[n].store_before`, or the file
    name it uses (`calibration.after-first.toml`, then
    `calibration.before-restart<n>.toml`)."""
    rounds = {row.get("round"): row for row in (legs or {}).get("rounds") or []}
    out = []
    stops = [event for event in (legs or {}).get("events") or []
             if event.get("event") == "gateway_stopped"]
    for number, event in enumerate(stops, 1):
        t_wall = _iso_epoch(str(event.get("iso", "")))
        if t_wall is None:
            continue
        name = ((rounds.get(number) or {}).get("store_before")
                or ("calibration.after-first.toml" if number == 1
                    else f"calibration.before-restart{number}.toml"))
        out.append((t_wall, read_toml(root / name) if root else None, name))
    return out


def check_peak_fds(ctx: Context) -> Verdict:
    """Peak open descriptors for the gateway process, if anything recorded them.

    Report-only: with local inference every in-flight predict is loopback HTTP
    inside one process and so costs *two* sockets in one descriptor table. No
    recorder here produces the input; see the README's "Recording file
    descriptors".
    """
    rows = ctx.fds
    if not rows:
        # Second-chance sources, in case a future recorder carries the count.
        for sample in ctx.health_samples:
            value = (sample.get("health") or {}).get("open_fds")
            if value is not None:
                rows = rows or []
                rows.append({"iso": sample["iso"], "t_wall": sample["t_wall"],
                             "fds": int(value), "sockets": None, "limit": None})
    if not rows:
        for sample in ctx.vram_samples:
            for proc in sample.get("procs", []) or []:
                value = proc.get("num_fds")
                if value is not None:
                    rows.append({"iso": sample["iso"], "t_wall": sample["t_wall"],
                                 "fds": int(value), "sockets": None,
                                 "limit": None})
    if not rows:
        return Verdict(
            "peak_fds", "SKIP",
            "no fds.jsonl / fdrec.txt in the scenario and no descriptor count "
            "in healthrec or vramrec -- record it per the README "
            '("Recording file descriptors") on any run that reaches a '
            "unit_budget above ~100, and on every containerised run")
    peak_row = max(rows, key=lambda row: int(row["fds"]))
    peak = int(peak_row["fds"])
    sockets = [int(row["sockets"]) for row in rows if row.get("sockets") is not None]
    limits = [int(row["limit"]) for row in rows if row.get("limit") is not None]
    peak_sockets = max(sockets) if sockets else None
    # The limit recorded WITH the peak, never the smallest one seen: the
    # gateway raises its soft limit a few milliseconds after start, so the
    # early samples carry the pre-raise 1024 and pricing the peak against
    # that overstates it ~1024x.
    limit = (int(peak_row["limit"]) if peak_row.get("limit") is not None
             else max(limits) if limits else None)
    at_limit = any(int(row["fds"]) >= int(row["limit"]) for row in rows
                   if row.get("limit") is not None)
    detail = f"peak {peak} open descriptors over {len(rows)} samples"
    if peak_sockets is not None:
        detail += f", {peak_sockets} of them sockets at the peak of that series"
    if limit is not None:
        detail += (f"; soft limit {limit} "
                   f"({_pct(peak, limit):.0f}% of it)")
        if at_limit:
            detail += " -- AT THE LIMIT: expect EMFILE"
    return Verdict("peak_fds", "INFO", detail,
                   {"peak_fds": peak, "peak_sockets": peak_sockets,
                    "soft_limit": limit, "samples": len(rows)})


def check_alloc_retries(ctx: Context) -> Verdict:
    """Allocator retries per settled window, per model.

    `num_alloc_retries` rises when the caching allocator has to free its cache
    and try `cudaMalloc` again — what a full card costs before it costs an
    out-of-memory. Reported, never a bar: a leg deliberately squeezing a GPU
    is expected to retry."""
    if not ctx.log:
        return Verdict("alloc_retries", "SKIP", "no panoptikon.log")
    windows = ctx.log_events("settled a granted window")
    if not windows:
        return Verdict("alloc_retries", "SKIP", "no settled windows in the log")
    per_model: Dict[str, Dict[str, float]] = {}
    reported = 0
    for event in windows:
        raw = event["fields"].get("alloc_retries")
        model = str(event["fields"].get("model", "?"))
        row = per_model.setdefault(model, {"windows": 0, "reporting": 0,
                                           "retries": 0, "windows_retrying": 0})
        row["windows"] += 1
        if raw is None:
            continue
        reported += 1
        row["reporting"] += 1
        retries = int(raw)
        row["retries"] += retries
        if retries:
            row["windows_retrying"] += 1
    if not reported:
        return Verdict(
            "alloc_retries", "SKIP",
            f"none of {len(windows)} settled windows carried alloc_retries "
            f"(a worker that predates the field, or a non-CUDA host)",
            {"windows": len(windows)},
        )
    for row in per_model.values():
        row["per_window"] = (round(row["retries"] / row["reporting"], 3)
                             if row["reporting"] else 0.0)
    total = sum(int(row["retries"]) for row in per_model.values())
    detail = "; ".join(
        f"{model} {int(row['retries'])} over {int(row['reporting'])} windows "
        f"({row['per_window']}/window, {int(row['windows_retrying'])} retried)"
        for model, row in sorted(per_model.items())
    )
    return Verdict(
        "alloc_retries", "PASS",
        f"{total} allocator retries over {reported} reporting windows: {detail}",
        {"total": total, "per_model": per_model},
    )


def check_batch_coverage(ctx: Context) -> Verdict:
    """Batches no health sample showed, per model.

    `seq` numbers each worker's batches from 1, so a number no health sample
    showed is a batch the recording missed, and a seq that goes back starts a
    new worker. Batches a worker runs after its last health sample are not
    counted, so PASS means no gap between samples, not that every batch was
    seen."""
    if not ctx.health_samples:
        return Verdict("batch_coverage", "SKIP", "no healthrec.jsonl")
    held: Dict[Tuple[Any, ...], Set[int]] = {}
    highest: Dict[Tuple[Any, ...], int] = {}
    seen = 0
    missed: Dict[str, int] = {}

    def close(key: Tuple[Any, ...]) -> None:
        nonlocal seen
        count = len(held.pop(key, ()))
        seen += count
        lost = highest.pop(key, 0) - count
        if lost:
            missed[str(key[0])] = missed.get(str(key[0]), 0) + lost

    for sample in ctx.health_samples:
        health = sample.get("health") or {}
        present: Set[Tuple[Any, ...]] = set()
        for model in health.get("models") or []:
            for index, replica in enumerate(model.get("replicas") or []):
                seqs = {batch.get("seq") for batch
                        in replica.get("recent_batches") or []
                        if isinstance(batch.get("seq"), int)}
                top = max(seqs, default=0)
                key = (model.get("inference_id"), model.get("generation"), index)
                present.add(key)
                if top < highest.get(key, 0):
                    close(key)
                held.setdefault(key, set()).update(seqs)
                highest[key] = max(highest.get(key, 0), top)
        # /health lists loaded models only; a later worker may reuse the key.
        if health.get("ok"):
            for key in set(held) - present:
                close(key)
    for key in list(held):
        close(key)
    if not seen:
        return Verdict("batch_coverage", "SKIP",
                       "no health sample showed a measured batch")
    lost = sum(missed.values())
    return Verdict(
        "batch_coverage", "WARN" if lost else "PASS",
        f"{seen} of {seen + lost} batches appeared in a health sample"
        + (f"; missed per model {missed}: more batches between two samples, "
           "or in one reply, than /health's 4-entry tail" if lost else ""),
        {"seen": seen, "missed": lost, "missed_per_model": missed})


CHECKS: Dict[str, Callable[[Context], Verdict]] = {
    "oracle_agreement": check_oracle_agreement,
    "base_accuracy": check_base_accuracy,
    "footprint_agreement": check_footprint_agreement,
    "slope_accuracy": check_slope_accuracy,
    "grant_safety": check_grant_safety,
    "host_ram": check_host_ram,
    "failures": check_failures,
    "deflation_recovery": check_deflation_recovery,
    "idle_liveness": check_idle_liveness,
    "utilization": check_utilization,
    "throughput": check_throughput,
    "persistence": check_persistence,
    "job_outcome": check_job_outcome,
    "ledger_invariant": check_ledger_invariant,
    "peak_fds": check_peak_fds,
    "hog_tracking": check_hog_tracking,
    "ramp_progress": check_ramp_progress,
    "calibration_learned": check_calibration_learned,
    "batch_growth": check_batch_growth,
    "restart_resume": check_restart_resume,
    "alloc_retries": check_alloc_retries,
    "batch_coverage": check_batch_coverage,
}


#: What a split leg (`legs.py --inference-url`) is judged on: its GPU,
#: ledger log and store are on the inference server's host, not this one.
SPLIT_LEG_CHECKS = ("failures", "idle_liveness", "job_outcome", "peak_fds",
                    "ramp_progress", "batch_coverage")


# --- Plot (optional) -------------------------------------------------------


def make_plot(ctx: Context, path: Path) -> str:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception as exc:
        return f"skipped ({type(exc).__name__}: matplotlib not available)"
    figure, axes = plt.subplots(3, 1, figsize=(13, 9), sharex=True)
    base = None
    for row in ctx.vram_samples:
        base = row["t_wall"]
        break
    if base is None:
        return "skipped (no vramrec samples)"

    gpus: Dict[str, List[Tuple[float, int]]] = {}
    for row in ctx.vram_samples:
        for gpu in row.get("gpus", []):
            if gpu.get("used_mb") is not None:
                gpus.setdefault(gpu["uuid"], []).append(
                    (row["t_wall"] - base, gpu["used_mb"]))
    for uuid, points in gpus.items():
        axes[0].plot([p[0] for p in points], [p[1] for p in points],
                     label=f"oracle used {uuid[:16]}", linewidth=1)
    if ctx.hog_samples:
        axes[0].plot([row["t_wall"] - base for row in ctx.hog_samples],
                     [row.get("held_mb") or 0 for row in ctx.hog_samples],
                     label="hog held", linewidth=1, linestyle="--")
    axes[0].set_ylabel("MiB")
    axes[0].legend(fontsize=7)
    axes[0].set_title("GPU memory")

    series: Dict[str, List[Tuple[float, Any]]] = {}
    for sample in ctx.health_samples:
        for gpu in health_gpus(sample.get("health")):
            for key in ("external_mb", "headroom_mb", "grants_mb"):
                series.setdefault(f"{key} {GPU.get('gpu_uuid', '')[:12]}", []).append(
                    (sample["t_wall"] - base, gpu.get(key)))
    for label, points in series.items():
        axes[1].plot([p[0] for p in points], [p[1] for p in points],
                     label=label, linewidth=1)
    axes[1].set_ylabel("MiB")
    axes[1].legend(fontsize=7)
    axes[1].set_title("ledger view")

    budgets: Dict[str, List[Tuple[float, int]]] = {}
    deflations: Dict[str, List[Tuple[float, int]]] = {}
    for sample in ctx.health_samples:
        for worker in (sample.get("health") or {}).get("workers") or []:
            budgets.setdefault(worker["inference_id"], []).append(
                (sample["t_wall"] - base, worker.get("unit_budget")))
            deflations.setdefault(worker["inference_id"], []).append(
                (sample["t_wall"] - base, worker.get("deflation")))
    for label, points in budgets.items():
        axes[2].plot([p[0] for p in points], [p[1] for p in points],
                     label=f"unit_budget {label}", linewidth=1)
    for label, points in deflations.items():
        axes[2].plot([p[0] for p in points], [p[1] for p in points],
                     label=f"deflation {label}", linewidth=1, linestyle=":")
    for event in ctx.log:
        if event["level"] == "WARN" and event["message"] == "settled a granted window":
            if event["t_wall"]:
                axes[2].axvline(event["t_wall"] - base, color="red", alpha=0.3,
                                linewidth=0.8)
    axes[2].set_ylabel("units")
    axes[2].set_xlabel("seconds since the first oracle sample")
    axes[2].legend(fontsize=7)
    axes[2].set_title("admission (red = negative sample)")

    figure.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(path, dpi=110)
    return f"wrote {path}"


# --- CLI -------------------------------------------------------------------


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Join one scenario's recordings and print the verdict table.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--scenario", help="directory with the standard file names")
    parser.add_argument("--vramrec")
    parser.add_argument("--healthrec")
    parser.add_argument("--hog")
    parser.add_argument("--log", dest="logfile")
    parser.add_argument("--before", help="calibration.before.toml")
    parser.add_argument("--after", help="calibration.after.toml")
    parser.add_argument("--jobs", help="jobs.json")
    parser.add_argument("--probe", action="append", default=[],
                        help="ceiling_probe.py result (repeatable)")
    parser.add_argument("--checks", default="all",
                        help="comma-separated check names, or `all`")
    parser.add_argument("--list-checks", action="store_true")
    parser.add_argument("--learning", action="store_true",
                        help="this leg is a learning / cold-ramp scenario and "
                             "is meant to end with a fitted profile on disk. "
                             "Naming calibration_learned in --checks declares "
                             "the same thing. Makes calibration_learned a "
                             "verdict, and makes the 'no store was written' "
                             "branch of slope_accuracy / utilization / "
                             "persistence FAIL instead of WARN")
    parser.add_argument("--expect-ooms", type=int, default=0)
    parser.add_argument("--expect-deaths", type=int, default=0)
    parser.add_argument("--expect-failures", type=int, default=0)
    parser.add_argument("--expect-failed-jobs", type=int, default=0,
                        help="whole jobs whose outcome is meant to be a "
                             "failure (a model that cannot load, and the "
                             "load-failure fixtures)")
    parser.add_argument("--expect-deflated", action="store_true",
                        help="this leg's model OOMs on every batch "
                             "(`calibfixture/oom_cuda`), so its deflation "
                             "does not return to 0 within the leg's settle")
    parser.add_argument("--expect-empty-setters", action="store_true",
                        help="this leg's setters are meant to run on no "
                             "items (`calibfixture/dies_on_load_cuda` never "
                             "loads), so a zero-item job is the result, not "
                             "a stale corpus")
    parser.add_argument("--baseline-jobs")
    parser.add_argument("--baseline-items-per-s", type=float, default=None)
    parser.add_argument("--throughput-floor", type=float, default=0.9)
    parser.add_argument("--utilization-floor", type=float, default=0.25)
    parser.add_argument("--idle-window", type=float, default=60.0)
    parser.add_argument("--join-tolerance", type=float, default=None,
                        help="max |dt| in seconds when joining a recording "
                             "by time (default: twice the median gap between "
                             "that recorder's samples)")
    parser.add_argument("--base-window", type=float, default=10.0,
                        help="max |dt| between a worker admission and the "
                             "oracle sample base_accuracy compares against")
    parser.add_argument("--worker-pattern", default="inferio_worker")
    parser.add_argument("--json", dest="json_out")
    parser.add_argument("--plot")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args(argv)
    # Which checks did the scenario name for itself? `all` is the default and
    # declares nothing (see `_declared_learning`).
    args.explicit_checks = (
        set()
        if args.checks.strip() == "all"
        else {name.strip() for name in args.checks.split(",") if name.strip()}
    )

    if args.list_checks:
        for name, fn in CHECKS.items():
            summary = (fn.__doc__ or "").strip().splitlines()[0]
            print(f"{name:22s} {summary}")
        print()
        print("The check that decides safety is `grant_safety`, and within it "
              "the oracle clause:")
        print("  every `issued a memory grant` line is joined to "
              "vramrec.jsonl and the grant is")
        print("  compared with the GPU's LIVE FREE MEMORY at that instant. "
              "That clause needs")
        print("  vramrec.jsonl; without it grant_safety reports WARN, never "
              "PASS, so a silently")
        print("  skipped safety clause is visible in the table. "
              "`ledger_invariant`'s strict form is")
        print("  not a substitute -- it passed on a ledger whose `external` "
              "was hard-zeroed (0 of")
        print("  498 GPU-samples over the limit) while this clause caught "
              "334 of 335 grants.")
        print()
        print("SKIP means an input was not recorded, never that the run "
              "produced no measurement:")
        print("  `slope_accuracy`, `utilization` and `persistence` report "
              "WARN when the store was")
        print("  never written, and FAIL when the leg declares itself a "
              "learning scenario with")
        print("  --learning (or by naming `calibration_learned` in --checks).")
        return 0

    root = Path(args.scenario).resolve() if args.scenario else None

    def pick(explicit: Optional[str], default_name: str) -> Optional[Path]:
        if explicit:
            return Path(explicit)
        if root is None:
            return None
        candidate = root / default_name
        return candidate if candidate.exists() else None

    probes = []
    probe_paths = [Path(path) for path in args.probe]
    if root is not None and not probe_paths:
        probe_paths = sorted(root.glob("probe*.json"))
    for path in probe_paths:
        payload = read_json(path)
        if payload:
            probes.append(payload)

    legs = read_json(pick(None, "legs.json"))
    hog = read_jsonl(pick(args.hog, "hog.jsonl"))
    ctx = Context(
        args=args,
        vramrec=read_jsonl(pick(args.vramrec, "vramrec.jsonl")),
        healthrec=read_jsonl(pick(args.healthrec, "healthrec.jsonl")),
        hog=hog,
        log=parse_log(pick(args.logfile, "panoptikon.log")),
        before=read_toml(pick(args.before, "calibration.before.toml")),
        after=read_toml(pick(args.after, "calibration.after.toml")),
        jobs=read_json(pick(args.jobs, "jobs.json")),
        probes=probes,
        fds=read_fds(pick(None, "fds.jsonl")) or read_fds(pick(None, "fdrec.txt")),
        idle_spans=_idle_spans(legs),
        void_hog_events=_void_hog_events(legs, hog),
        clock_step=None if args.jobs else _clock_step(legs),
        unfinished_jobs=_unfinished_jobs(legs),
        chained_jobs=[] if args.jobs else _chained_jobs(legs, root),
        restarts=_restarts(legs, root),
    )

    selected = (
        list(CHECKS)
        if args.checks.strip() == "all"
        else [name.strip() for name in args.checks.split(",") if name.strip()]
    )
    unknown = [name for name in selected if name not in CHECKS]
    if unknown:
        parser.error(f"unknown check(s): {', '.join(unknown)}")
    if (legs or {}).get("inference_url"):
        dropped = [name for name in selected if name not in SPLIT_LEG_CHECKS]
        selected = [name for name in selected if name in SPLIT_LEG_CHECKS]
        if dropped and not args.quiet:
            print(f"split leg: not judged here: {', '.join(dropped)}")

    verdicts = [CHECKS[name](ctx) for name in selected]

    if not args.quiet:
        print(f"scenario: {root or '(explicit paths)'}")
        print(f"inputs:   vramrec {len(ctx.vram_samples)} samples, "
              f"healthrec {len(ctx.health_samples)}, hog {len(ctx.hog_samples)}, "
              f"log {len(ctx.log)} events, probes {len(ctx.probes)}, "
              f"profiles after {len((ctx.after or {}).get('profile') or [])}")
        print()
    width = max(len(verdict.name) for verdict in verdicts) if verdicts else 10
    print(f"{'CHECK'.ljust(width)}  VERDICT  DETAIL")
    print(f"{'-' * width}  -------  {'-' * 60}")
    for verdict in verdicts:
        print(f"{verdict.name.ljust(width)}  {verdict.verdict:<7}  {verdict.detail}")

    if args.plot:
        note = make_plot(ctx, Path(args.plot))
        if not args.quiet:
            print(f"\nplot: {note}")

    if args.json_out:
        Path(args.json_out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.json_out).write_text(
            json.dumps(
                {
                    "scenario": str(root) if root else None,
                    "inputs": {
                        "vramrec_samples": len(ctx.vram_samples),
                        "healthrec_samples": len(ctx.health_samples),
                        "hog_samples": len(ctx.hog_samples),
                        "log_events": len(ctx.log),
                        "probes": len(ctx.probes),
                    },
                    "learning": _declared_learning(ctx),
                    "verdicts": [
                        {"name": v.name, "verdict": v.verdict, "detail": v.detail,
                         "numbers": v.numbers}
                        for v in verdicts
                    ],
                },
                indent=1, default=str,
            )
            + "\n",
            encoding="utf-8",
        )
        if not args.quiet:
            print(f"json: wrote {args.json_out}")

    return 1 if any(verdict.verdict == "FAIL" for verdict in verdicts) else 0


if __name__ == "__main__":
    raise SystemExit(main())
