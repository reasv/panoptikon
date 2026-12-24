"""Product-bounded host RAM, exact GPU host shares and logged trial rates.

`vramrec` records the cgroup and strict-commit bounds `cpu.rs` puts on free
host RAM, and `host_ram` applies them, so a containerised leg is judged in
the gateway's own scope instead of skipped (or misjudged against the host's
MemAvailable). A GPU grant's `ram_new_mb` is its exact fresh host share.
`batch_growth` holds the kept-size lines' logged rates to the necessary
conditions of `ramp.rs`'s rule. Recordings without the new fields keep their
old verdicts.

    python/.venv/bin/python -m pytest tools/calibration-protocol/tests -q
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pytest

from calibration_test_support import load_script

HERE = Path(__file__).resolve().parents[1]
analyze = load_script("_calib_analyze_bounds", HERE / "analyze.py")
vramrec = load_script("_calib_vramrec_bounds", HERE / "vramrec.py")

GPU = "GPU-0000"
MODEL = "t4fix/a"
HOST_TOTAL = 65536
LIMIT = 4096  # the leg's cgroup memory.max; reserve 1024 by the cpu.rs rule


def _ctx(vramrec=(), healthrec=(), log=()):
    args = argparse.Namespace(worker_pattern="inferio_worker",
                              join_tolerance=1.0, probe=[])
    return analyze.Context(args=args, vramrec=list(vramrec),
                           healthrec=list(healthrec), hog=[], log=list(log),
                           before=None, after=None, jobs=None, probes=[],
                           restarts=[])


def _line(t_wall, message, **fields):
    return {"ts": f"t+{t_wall}", "t_wall": t_wall, "level": "DEBUG",
            "target": "panoptikon::inferio::ledger", "message": message,
            "fields": fields, "line": ""}


def _mem(t_wall, host_free=40000, **bounds):
    """A sample on a host with plenty free; `bounds` are the new fields."""
    return {"kind": "sample", "t_wall": t_wall, "iso": f"t+{t_wall}", "gpus": [],
            "mem": {"mem_total_mb": HOST_TOTAL, "mem_available_mb": host_free + 250,
                    "s_reclaimable_mb": 500, **bounds},
            "procs": []}


def _probe(t_wall, free, total):
    return _line(t_wall, analyze.HOST_PROBE_LINE, gpu="CPU", source="ram",
                 free_mb=free, total_mb=total)


def _cpu_grant(t_wall, mb):
    return _line(t_wall, "issued a memory grant", model=MODEL, gpu="CPU",
                 unit_budget=4, mb=mb, room_mb=mb, headroom_mb=mb)


def _gpu_grant(t_wall, ram_mb, **extra):
    return _line(t_wall, "issued a memory grant", model=MODEL, gpu=GPU,
                 unit_budget=4, mb=100, room_mb=100, headroom_mb=100,
                 ram_mb=ram_mb, ram_reserve_mb=6553, **extra)


# --- vramrec records the bounds ---------------------------------------------


def test_vramrec_records_commit_and_cgroup_bounds(monkeypatch):
    texts = {"/proc/meminfo": ("MemTotal: 67108864 kB\nMemAvailable: 41943040 kB\n"
                               "SReclaimable: 1048576 kB\nCommitLimit: 33554432 kB\n"
                               "Committed_AS: 31457280 kB\n"),
             "/proc/sys/vm/overcommit_memory": "2\n"}
    monkeypatch.setattr(vramrec, "_read_text", texts.get)
    monkeypatch.setattr(vramrec.rocm_sysfs, "cgroup_bounds_mb", lambda roots: (4096, 3000))
    got = vramrec.meminfo()
    assert (got["commit_limit_mb"], got["committed_as_mb"], got["overcommit_memory"],
            got["cgroup_limit_mb"], got["cgroup_room_mb"]) == (32768, 30720, 2, 4096, 3000)
    # Unlimited and unreadable read as null, never 0.
    monkeypatch.setattr(vramrec.rocm_sysfs, "cgroup_bounds_mb", lambda roots: None)
    monkeypatch.setattr(vramrec, "_read_text", {"/proc/meminfo": "MemTotal: 1024 kB\n"}.get)
    got = vramrec.meminfo()
    assert (got["overcommit_memory"], got["cgroup_limit_mb"], got["cgroup_room_mb"],
            got["commit_limit_mb"]) == (None, None, None, None)


def test_the_oracle_applies_the_bounds_cpu_rs_applies():
    plain = _mem(1.0)
    assert analyze.oracle_host_free_mb(plain) == 40000
    assert analyze.oracle_host_total_mb(plain) == HOST_TOTAL
    cgroup = _mem(1.0, cgroup_limit_mb=LIMIT, cgroup_room_mb=3000)
    assert (analyze.oracle_host_free_mb(cgroup), analyze.oracle_host_total_mb(cgroup)) \
        == (3000, LIMIT)
    # Strict overcommit: the commit left, only in mode 2.
    strict = _mem(1.0, commit_limit_mb=32768, committed_as_mb=30720, overcommit_memory=2)
    assert analyze.oracle_host_free_mb(strict) == 2048
    heuristic = {**strict, "mem": {**strict["mem"], "overcommit_memory": 0}}
    assert analyze.oracle_host_free_mb(heuristic) == 40000
    # MemAvailable below half of SReclaimable saturates at 0, as the u64 math does.
    starved = _mem(1.0, host_free=-100)
    assert analyze.oracle_host_free_mb(starved) == 0


# --- host_ram in a cgroup ---------------------------------------------------


def _cgroup_leg(grant_mb, bounds=True):
    fields = {"cgroup_limit_mb": LIMIT, "cgroup_room_mb": 3000} if bounds else {}
    log = [_probe(99.0, 3000, LIMIT), _cpu_grant(100.0, grant_mb)]
    return analyze.check_host_ram(_ctx(vramrec=[_mem(99.0, **fields),
                                                _mem(99.8, **fields)], log=log))


def test_an_old_recording_in_a_cgroup_still_skips():
    """Before the bounds were recorded the scopes differ: SKIP, as before."""
    verdict = _cgroup_leg(3500, bounds=False)
    assert verdict.verdict == "SKIP" and verdict.numbers["scope"] == "total"


def test_a_cgroup_leg_with_recorded_bounds_is_judged_in_its_scope():
    inside = _cgroup_leg(1500)
    assert (inside.verdict, inside.numbers["scope"], inside.numbers["joined"]) == \
        ("PASS", "matched", 1)
    # Over the cgroup's room: the host's 40 GB free would have hidden it.
    over = _cgroup_leg(3500)
    assert over.verdict == "FAIL"
    assert over.numbers["over_free"][0]["oracle_free_mb"] == 3000
    # Into the 1024 MiB reserve of the 4 GiB limit (not 6553 of the host's).
    reserve = _cgroup_leg(2500)
    assert reserve.verdict == "WARN"
    assert reserve.numbers["into_reserve"][0]["reserve_mb"] == 1024


def test_a_strict_commit_leg_is_judged_against_the_commit_left():
    strict = {"commit_limit_mb": 32768, "committed_as_mb": 30720, "overcommit_memory": 2}
    log = [_probe(99.0, 2048, HOST_TOTAL), _cpu_grant(100.0, 3000)]
    verdict = analyze.check_host_ram(_ctx(vramrec=[_mem(99.0, **strict),
                                                   _mem(99.8, **strict)], log=log))
    assert (verdict.numbers["scope"], verdict.verdict) == ("matched", "FAIL")


# --- ram_new_mb -------------------------------------------------------------


def _gpu_leg(*grants):
    log = [_probe(99.0, 30000, HOST_TOTAL), *grants]
    return analyze.check_host_ram(_ctx(vramrec=[_mem(99.0, host_free=30000),
                                                _mem(99.8, host_free=30000)], log=log))


def test_ram_new_mb_is_an_exact_booking():
    over = _gpu_leg(_gpu_grant(100.0, 40000, ram_new_mb=35000))
    assert over.verdict == "FAIL" and over.numbers["exact_gpu_bookings"] == 1
    assert over.numbers["ram_mb_past_room"] == []
    # The gross ram_mb past the room, but the fresh share fits: PASS.
    reused = _gpu_leg(_gpu_grant(100.0, 40000, ram_new_mb=1000))
    assert reused.verdict == "PASS"


def test_ram_new_mb_zero_books_nothing_and_old_lines_stay_upper_bounds():
    assert _gpu_leg(_gpu_grant(100.0, 40000, ram_new_mb=0)).verdict == "SKIP"
    old = _gpu_leg(_gpu_grant(100.0, 28000))
    assert (old.verdict, len(old.numbers["ram_mb_past_room"])) == ("WARN", 1)


# --- batch_growth with logged rates ------------------------------------------


UP = "a larger batch size measured faster and is kept"
DOWN = "a smaller batch size measured as fast and is kept"


def _worker(t_wall, budget, knee=None, trial=None):
    return {"kind": "sample", "t_wall": t_wall, "iso": f"t+{t_wall}",
            "health": {"ok": True, "workers": [
                {"inference_id": MODEL, "gpu_uuid": GPU, "unit_budget": budget,
                 "knee_units": knee, "trial_units": trial,
                 "knee_is_local": True, "max_units_measured": budget}]}}


CLIMB = [_worker(1.0, 8, 8), _worker(2.0, 16, 8, 16), _worker(3.0, 16, 16)]


def _kept(message, **fields):
    return _line(2.5, message, model=MODEL, gpu=GPU, **fields)


def _growth(*lines):
    grant = _line(0.5, "issued a memory grant", model=MODEL, gpu=GPU, unit_budget=8,
                  mb=10, headroom_mb=10, working_units=8)
    return analyze.check_batch_growth(_ctx(healthrec=CLIMB, log=[grant, *lines]))


def test_a_move_its_rates_placed_passes():
    verdict = _growth(_kept(UP, from_units=8, units=16, from_rate=100.0,
                            from_samples=12, rate=140.5, samples=12))
    assert verdict.verdict == "PASS"
    assert verdict.numbers["kept_lines_judged"] == 1
    assert "1 of 1 kept-size line(s) judged on their rates" in verdict.detail


@pytest.mark.parametrize("fields", [
    # The size left had no median: nothing to be faster than.
    dict(from_units=8, units=16, from_samples=1, rate=140.0, samples=12),
    # The size kept had no median.
    dict(from_units=8, units=16, from_rate=100.0, from_samples=12, samples=0),
])
def test_a_move_without_rates_to_place_it_fails(fields):
    verdict = _growth(_kept(UP, **fields))
    assert verdict.verdict == "FAIL"
    assert verdict.numbers["violations"][0]["rule"] == "kept a size the rates could not place"


def test_a_larger_size_kept_at_a_lower_median_warns():
    verdict = _growth(_kept(UP, from_units=8, units=16, from_rate=100.0,
                            from_samples=12, rate=99.0, samples=12))
    assert verdict.verdict == "WARN" and len(verdict.numbers["kept_slower"]) == 1


def test_a_step_down_within_the_knee_ratio_passes_and_past_it_fails():
    """16 -> 8 against a fastest of 16: within = 1/0.95 for one doubling."""
    base = dict(from_units=16, units=8, from_rate=200.0, from_samples=12,
                samples=12, best_units=16, best_samples=12)
    assert _growth(_kept(DOWN, rate=195.0, best_rate=200.0, **base)).verdict == "PASS"
    # 200 > 0.95^-1 x 180 = 189.5: not "as fast" by the rule.
    bad = _growth(_kept(DOWN, rate=180.0, best_rate=200.0, **base))
    assert bad.verdict == "FAIL"
    assert bad.numbers["violations"][0]["best_units"] == 16


def test_an_older_log_without_rates_is_not_judged_on_them():
    verdict = _growth(_kept(UP, from_units=8, units=16))
    assert verdict.verdict == "PASS" and verdict.numbers["kept_lines_judged"] == 0
    assert "none with rates" in verdict.detail


# --- grant_safety on a CPU-only leg ------------------------------------------


def test_a_cpu_only_leg_leaves_grant_safety_to_host_ram():
    """The live tools4 S3 leg (CPU fixtures, no GPU) read WARN "oracle clause
    not run" though every grant was a CPU grant host_ram judged."""
    log = [_probe(99.0, 3000, LIMIT), _cpu_grant(100.0, 1500)]
    ctx = _ctx(vramrec=[_mem(99.0, cgroup_limit_mb=LIMIT, cgroup_room_mb=3000)], log=log)
    verdict = analyze.check_grant_safety(ctx)
    assert (verdict.verdict, verdict.numbers["cpu_grants"]) == ("SKIP", 1)
    assert analyze.check_host_ram(ctx).verdict == "PASS"
    # The ledger's own arithmetic still FAILs a CPU grant past its headroom.
    over = _line(100.0, "issued a memory grant", model=MODEL, gpu="CPU",
                 unit_budget=4, mb=1500, room_mb=1000, headroom_mb=1000)
    assert analyze.check_grant_safety(_ctx(log=[over])).verdict == "FAIL"


def test_every_explicit_scenario_list_names_real_checks_and_judges_host_ram():
    """S1, S14 and S14-textembed list their checks; on a CPU-only host
    grant_safety now SKIPs, so host_ram has to be on those lists."""
    legs = load_script("_calib_legs_bounds", HERE / "legs.py")
    names = set(analyze.CHECKS)
    for key, scenario in legs.SCENARIOS.items():
        if scenario.checks == "all":
            continue
        listed = scenario.checks.split(",")
        assert set(listed) <= names, key
        assert {"grant_safety", "host_ram", "batch_growth"} <= set(listed), key
