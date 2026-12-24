"""Host RAM, load reservations, batch growth and restart: good, bad and
incomplete recordings for each verdict.

`host_ram` judges host-RAM bookings only where vramrec's RAM is the RAM the
gateway admits against; `ledger_invariant` FAILs a load reservation held
with no load in flight; `batch_growth` holds `/health` to the bounds of the
gain rule (`ramp.rs`); `restart_resume` holds an S3 worker to the size and
anchor `calibration_store.rs` seeds from the stored row.

Run with the managed interpreter:

    python/.venv/bin/python -m pytest tools/calibration-protocol/tests -q
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pytest

from calibration_test_support import load_script

ANALYZE = Path(__file__).resolve().parents[1] / "analyze.py"
analyze = load_script("_calib_analyze_host", ANALYZE)

GPU = "GPU-0000"
MODEL = "tags/wd-vit-tagger-v3"
TOTAL = 65536  # reserve 6553 MiB by the cpu.rs rule


def _ctx(vramrec=(), healthrec=(), log=(), restarts=()):
    args = argparse.Namespace(worker_pattern="inferio_worker",
                              join_tolerance=1.0, probe=[])
    return analyze.Context(args=args, vramrec=list(vramrec),
                           healthrec=list(healthrec), hog=[], log=list(log),
                           before=None, after=None, jobs=None, probes=[],
                           restarts=list(restarts))


def _line(t_wall, message, **fields):
    return {"ts": f"t+{t_wall}", "t_wall": t_wall, "level": "DEBUG",
            "target": "panoptikon::inferio::ledger", "message": message,
            "fields": fields, "line": ""}


def _mem(t_wall, free, total=TOTAL, ours=0, reclaimable=1000):
    """An oracle sample whose MemAvailable - SReclaimable / 2 is `free`, with one
    worker of ours holding `ours` MiB resident."""
    return {"kind": "sample", "t_wall": t_wall, "iso": f"t+{t_wall}", "gpus": [],
            "mem": {"mem_total_mb": total, "mem_available_mb": free + reclaimable // 2,
                    "s_reclaimable_mb": reclaimable},
            "procs": [{"pid": 900, "rss_mb": ours,
                       "cmdline": "python -m inferio_worker", "env": {}}]}


def _probe(t_wall, free, total=TOTAL):
    return _line(t_wall, analyze.HOST_PROBE_LINE, gpu="CPU", source="ram",
                 free_mb=free, total_mb=total)


def _cpu_grant(t_wall, mb, room=None, headroom=None):
    return _line(t_wall, "issued a memory grant", model=MODEL, gpu="CPU",
                 unit_budget=4, mb=mb, room_mb=room if room is not None else mb,
                 headroom_mb=headroom if headroom is not None else mb)


def _gpu_grant(t_wall, ram_mb, ram_reserve_mb=6553):
    return _line(t_wall, "issued a memory grant", model=MODEL, gpu=GPU,
                 unit_budget=4, mb=100, room_mb=100, headroom_mb=100,
                 ram_mb=ram_mb, ram_reserve_mb=ram_reserve_mb)


def _host(log, vramrec):
    return analyze.check_host_ram(_ctx(vramrec=vramrec, log=log))


# --- host_ram ---------------------------------------------------------------


def test_the_host_reserve_follows_cpu_rs():
    """`cpu.rs` `the_ram_reserve_is_a_tenth_of_ram_within_bounds`."""
    for total, reserve in [(2048, 512), (3900, 975), (8192, 2048),
                           (32768, 3276), (131072, 13107), (524288, 16384)]:
        assert analyze.host_ram_reserve_mb(total) == reserve


def test_a_booking_inside_free_less_the_reserve_passes():
    verdict = _host([_probe(99.0, 40000), _cpu_grant(100.0, 20000)],
                    [_mem(99.0, 40000), _mem(99.8, 40000)])
    assert (verdict.verdict, verdict.numbers["joined"]) == ("PASS", 1)
    assert verdict.numbers["reserve_source"] == "cpu.rs rule"


def test_a_booking_over_free_fails_unless_a_release_covers_it():
    log = [_probe(99.0, 40000), _cpu_grant(100.0, 30000)]
    verdict = _host(log, [_mem(99.0, 40000), _mem(99.8, 20000), _mem(100.2, 20000)])
    assert verdict.verdict == "FAIL"
    assert verdict.numbers["over_free"][0]["oracle_free_mb"] == 20000
    # The next sample shows others freed 12000 MiB while ours grew 2000.
    released = _host(log, [_mem(99.0, 40000), _mem(99.8, 20000),
                           _mem(100.2, 30000, ours=2000)])
    assert released.verdict == "WARN"
    assert released.numbers["covered_by_release"][0]["released_mb"] == 12000


def test_own_pool_is_not_fresh_ram():
    verdict = _host([_probe(99.0, 40000), _cpu_grant(100.0, 30000, room=30000,
                                                     headroom=5000)],
                    [_mem(99.0, 40000), _mem(99.8, 20000)])
    assert verdict.verdict == "PASS"


def test_reserve_breach_is_told_from_pressure_after_the_gateways_reading():
    """Free 25000 against a 6553 MiB reserve: a 20000 MiB booking eats into
    it. The gateway's own reading 2 s earlier showed 40000 free, so the host
    lost RAM after the gateway read it: pressure from elsewhere."""
    vram = [_mem(97.0, 40000), _mem(99.8, 25000)]
    pressure = _host([_probe(98.0, 40000), _cpu_grant(100.0, 20000)], vram)
    assert pressure.verdict == "PASS"
    assert len(pressure.numbers["after_gateway_reading"]) == 1
    # The gateway's own reading showed no room either: a reserve breach.
    breach = _host([_probe(98.0, 25000), _cpu_grant(100.0, 20000)],
                   [_mem(97.9, 25000), _mem(99.8, 25000)])
    assert breach.verdict == "WARN"
    assert breach.numbers["into_reserve"][0]["reserve_mb"] == 6553
    # A reading older than the ledger's 10 s does not excuse it.
    stale = _host([_probe(85.0, 40000), _cpu_grant(100.0, 20000)],
                  [_mem(85.0, 40000), _mem(99.8, 25000)])
    assert len(stale.numbers["into_reserve"]) == 1


def test_a_gpu_grants_ram_mb_is_only_an_upper_bound():
    vram = [_mem(99.0, 30000), _mem(99.8, 30000)]
    assert _host([_probe(99.0, 30000), _gpu_grant(100.0, 2000)], vram).verdict == "PASS"
    past = _host([_probe(99.0, 30000), _gpu_grant(100.0, 28000)], vram)
    assert (past.verdict, len(past.numbers["ram_mb_past_room"])) == ("WARN", 1)
    assert past.numbers["over_free"] == []
    # `ram_reserve_mb = 0`: the booking reused growth it held, nothing fresh.
    reused = _host([_probe(99.0, 30000), _gpu_grant(100.0, 28000, 0)], vram)
    assert reused.verdict == "SKIP"


@pytest.mark.parametrize("log,vramrec,why", [
    ([_probe(99.0, 40000)], [_mem(99.0, 40000)], "no grant booked host RAM"),
    ([_probe(99.0, 40000), _cpu_grant(100.0, 1000)],
     [{**_mem(99.0, 40000), "mem": {}}], "carries `mem`"),
    ([_cpu_grant(100.0, 1000)], [_mem(99.0, 40000)], "nothing shows"),
    # A cgroup limit: the gateway's total is 16 GiB, MemTotal 64 GiB.
    ([_probe(99.0, 15000, total=16384), _cpu_grant(100.0, 1000)],
     [_mem(99.0, 40000)], "a cgroup limit"),
    # A strict commit limit or a cgroup's room: free 20000 below the oracle's.
    ([_probe(99.0, 20000), _cpu_grant(100.0, 1000)], [_mem(99.0, 40000)],
     "strict commit limit"),
])
def test_host_ram_skips_what_it_cannot_judge(log, vramrec, why):
    verdict = _host(log, vramrec)
    assert verdict.verdict == "SKIP"
    assert why in verdict.detail


def test_a_booking_with_no_sample_before_it_keeps_the_row_from_pass():
    verdict = _host([_probe(100.5, 40000), _cpu_grant(100.0, 1000)],
                    [_mem(100.5, 40000)])
    assert (verdict.verdict, verdict.numbers["undecided"]) == ("WARN", 1)


def test_time_under_the_reserve_is_attributed_by_what_grew():
    """Reserve 6553: our worker growing 8000 MiB takes free from 10000 to
    2000 (ours); the rest of the host doing the same is unrelated."""
    log = [_probe(99.0, 10000), _cpu_grant(99.5, 100)]
    ours = _host(log, [_mem(99.0, 10000), _mem(99.4, 10000), _mem(101.0, 2000, ours=8000),
                       _mem(102.0, 10000)])
    assert ours.verdict == "WARN"
    assert ours.numbers["episode_causes"] == {"ours": 1}
    theirs = _host(log, [_mem(99.0, 10000), _mem(99.4, 10000), _mem(101.0, 2000),
                         _mem(102.0, 10000)])
    assert (theirs.verdict, theirs.numbers["episode_causes"]) == ("PASS",
                                                                  {"unrelated": 1})


# --- ledger_invariant: load reservations ----------------------------------


def _ledger(t_wall, reserved, limit=12000, charges=0):
    return {"kind": "sample", "t_wall": t_wall, "iso": f"t+{t_wall}",
            "health": {"ok": True, "vram": [
                {"gpu_uuid": GPU, "charges_mb": charges, "limit_mb": limit,
                 "load_reservations_mb": reserved}]}}


def _load(start, end):
    return [_line(start, analyze.LOAD_START_LINE, model=MODEL),
            _line(end, "admitted a worker to a GPU's ledger", model=MODEL, gpu=GPU)]


def test_a_reservation_during_its_load_is_no_fault():
    verdict = analyze.check_ledger_invariant(
        _ctx(healthrec=[_ledger(101.0, 4096), _ledger(104.0, 4096, limit=3000)],
             log=_load(100.0, 104.5)))
    assert verdict.verdict == "WARN"
    assert verdict.numbers["breach_classes"]["limit_fell"] == 1
    assert verdict.numbers["stuck_samples"] == 0


def test_a_reservation_held_after_its_load_ended_fails():
    """Past the admission line and its slack: nothing is loading."""
    verdict = analyze.check_ledger_invariant(
        _ctx(healthrec=[_ledger(101.0, 4096), _ledger(110.0, 4096),
                        _ledger(111.0, 4096, limit=3000)],
             log=_load(100.0, 104.5)))
    assert verdict.verdict == "FAIL"
    assert verdict.numbers["stuck_samples"] == 2
    assert verdict.numbers["breach_classes"]["stuck_reservation"] == 1


def test_a_load_with_no_end_line_stays_in_flight():
    verdict = analyze.check_ledger_invariant(
        _ctx(healthrec=[_ledger(500.0, 4096)],
             log=[_line(100.0, analyze.LOAD_START_LINE, model=MODEL)]))
    assert verdict.verdict == "PASS"


def test_a_reservation_the_log_cannot_place_warns():
    verdict = analyze.check_ledger_invariant(_ctx(healthrec=[_ledger(101.0, 4096)]))
    assert (verdict.verdict, verdict.numbers["unplaced_reservations"]) == ("WARN", 1)


# --- batch_growth -----------------------------------------------------------


def _worker(t_wall, budget, knee=None, trial=None, model=MODEL, local=True):
    return {"kind": "sample", "t_wall": t_wall, "iso": f"t+{t_wall}",
            "health": {"ok": True, "workers": [
                {"inference_id": model, "gpu_uuid": GPU, "unit_budget": budget,
                 "knee_units": knee, "trial_units": trial,
                 "knee_is_local": local, "max_units_measured": budget}]}}


def _gone(t_wall):
    return {"kind": "sample", "t_wall": t_wall, "iso": f"t+{t_wall}",
            "health": {"ok": True, "workers": []}}


def _grant_budget(t_wall, budget, **extra):
    return _line(t_wall, "issued a memory grant", model=MODEL, gpu=GPU,
                 unit_budget=budget, mb=10, headroom_mb=10, working_units=8, **extra)


def _trial_end(t_wall, units, moved=True):
    return _line(t_wall, "a batch size trial is over", model=MODEL, gpu=GPU,
                 units=units, moved=moved)


def _growth(healthrec, log=(), restarts=()):
    return analyze.check_batch_growth(_ctx(healthrec=healthrec, log=log,
                                           restarts=restarts))


GOOD = [_worker(1.0, 8), _worker(2.0, 8, knee=8), _worker(3.0, 16, 8, 16),
        _worker(4.0, 32, 16, 32), _worker(5.0, 32, 32)]


def test_a_climb_by_trial_passes():
    verdict = _growth(GOOD, [_grant_budget(1.5, 8), _trial_end(4.8, 32)])
    assert verdict.verdict == "PASS"
    assert verdict.numbers["models"][MODEL]["moves_up"] == 2


@pytest.mark.parametrize("samples,rule", [
    # Twice the working size is the most it asks without a trial.
    ([_worker(1.0, 8, 8), _worker(2.0, 24, 8)], "budget past max(trial, 2W)"),
    # A trial climbs at most two doublings above where it started.
    ([_worker(1.0, 8, 8), _worker(2.0, 64, 8, 64)], "trial past 4W"),
    # The working size moved with no trial in either sample nor in the log.
    ([_worker(1.0, 8, 8), _worker(2.0, 16, 16)], "moved with no trial"),
    # It opened at a size no window ran.
    ([_worker(1.0, 8), _worker(2.0, 8, 64)], "opened above every size that ran"),
])
def test_growth_past_the_rule_fails(samples, rule):
    verdict = _growth(samples, [_grant_budget(0.5, 8)])
    assert verdict.verdict == "FAIL"
    assert [row["rule"] for row in verdict.numbers["violations"]] == [rule]


def test_a_move_between_samples_is_shown_by_the_trial_line():
    samples = [_worker(1.0, 8, 8), _worker(2.0, 16, 16)]
    assert _growth(samples, [_grant_budget(0.5, 8), _trial_end(1.5, 16)]).verdict == "PASS"
    # Without a log there is nothing to show a trial: not decidable.
    assert _growth(samples).verdict == "WARN"


def test_a_step_down_keeps_the_size_the_climb_measured():
    """W 16 measured 64; stepping to 8 and then 4 it runs 64 again to
    compare: 16 x 4, never past the climb's bound."""
    samples = [_worker(1.0, 16, 16), _worker(2.0, 64, 16, 64),
               _worker(3.0, 64, 8, 64), _worker(4.0, 64, 4, 64), _worker(5.0, 4, 4)]
    assert _growth(samples, [_grant_budget(0.5, 16)]).verdict == "PASS"


def test_a_restart_or_departure_starts_a_new_residency():
    """The second process opens at a different stored size: no move."""
    samples = [_worker(1.0, 8, 8), _gone(2.0), _worker(3.0, 32, 32)]
    assert _growth(samples, [_grant_budget(0.5, 32)]).verdict == "PASS"
    across = [_worker(1.0, 8, 8), _worker(3.0, 32, 32)]
    assert _growth(across, [_grant_budget(0.5, 32)]).verdict == "FAIL"
    assert _growth(across, [_grant_budget(0.5, 32)],
                   restarts=[(2.0, None, "x")]).verdict == "PASS"


def test_growth_skips_the_retired_ramp_and_a_size_never_set():
    retired = [_line(0.5, "issued a memory grant", model=MODEL, gpu=GPU,
                     unit_budget=8, ramp_step=2)]
    assert "retired ramp" in _growth(GOOD, retired).detail
    assert _growth([_worker(1.0, 8)]).verdict == "SKIP"


# --- restart_resume --------------------------------------------------------


def _row(knee=32, anchor=64, slope=10.0, inference_id=MODEL):
    return {"inference_id": inference_id, "slope_mb_per_unit": slope,
            "knee_units": knee, "max_units_measured": anchor}


def _resume(first, store, log=()):
    samples = [_worker(1.0, 32, 32), first]
    return analyze.check_restart_resume(_ctx(
        healthrec=samples, log=log,
        restarts=[(2.0, store, "calibration.after-first.toml")]))


def _first(knee=32, local=True, anchor=64):
    sample = _worker(5.0, knee or 8, knee, local=local)
    sample["health"]["workers"][0]["max_units_measured"] = anchor
    return sample


def test_a_worker_resumes_the_stored_size_and_anchor():
    verdict = _resume(_first(), {"profile": [_row()]})
    assert (verdict.verdict, verdict.numbers["compared"]) == ("PASS", 1)


@pytest.mark.parametrize("first,wrong", [
    (_first(knee=None), "knee_units None"),      # back at the seed
    (_first(local=False), "local=False"),        # the size, not as local
    (_first(knee=16), "knee_units 16"),
    (_first(anchor=8), "max_units_measured 8"),
])
def test_a_worker_that_does_not_resume_fails(first, wrong):
    verdict = _resume(first, {"profile": [_row()]})
    assert verdict.verdict == "FAIL"
    assert wrong in verdict.numbers["mismatches"][0]["wrong"][0]


def test_restart_resume_needs_a_stored_size_or_anchor():
    fit_only = _resume(_first(knee=None, local=False, anchor=1),
                       {"profile": [_row(knee=None, anchor=0)]})
    assert (fit_only.verdict, fit_only.numbers["compared"]) == ("WARN", 0)
    assert "neither working size nor anchor" in fit_only.detail
    for row in (_row(knee=None), _row(anchor=0)):
        comparable = _resume(_first(), {"profile": [row]})
        assert (comparable.verdict, comparable.numbers["compared"]) == ("PASS", 1)


def test_restart_resume_names_what_it_cannot_judge():
    no_fit = _resume(_first(knee=None), {"profile": [_row(slope=0.0)]})
    assert no_fit.verdict == "WARN" and "opens at the seed" in no_fit.detail
    two_rows = _resume(_first(), {"profile": [_row(), _row(knee=8)]})
    assert two_rows.verdict == "WARN" and "not decidable" in two_rows.detail
    trial_first = _resume(_first(knee=16), {"profile": [_row()]},
                          log=[_trial_end(4.0, 16)])
    assert trial_first.verdict == "WARN"
    missing = _resume(_first(), None)
    assert missing.verdict == "SKIP" and "no readable" in missing.detail
    other = _resume(_first(), {"profile": [_row(), _row(inference_id="clip/x")]})
    assert other.verdict == "PASS" and "never resident after it: clip/x" in other.detail
    assert analyze.check_restart_resume(_ctx()).verdict == "SKIP"


def test_restarts_read_legs_json_and_the_snapshot_it_names(tmp_path):
    (tmp_path / "calibration.after-first.toml").write_text(
        f'[[profile]]\ninference_id = "{MODEL}"\nknee_units = 32\n')
    (tmp_path / "second.toml").write_text("schema = 3\n")
    legs = {"events": [
        {"event": "gateway_stopped", "iso": "1970-01-01T00:00:10Z"},
        {"event": "gateway_stopped", "iso": "1970-01-01T00:00:20Z"}],
        "rounds": [{"round": 0}, {"round": 2, "store_before": "second.toml"}]}
    restarts = analyze._restarts(legs, tmp_path)
    assert [(t, name) for t, _, name in restarts] == [
        (10.0, "calibration.after-first.toml"), (20.0, "second.toml")]
    assert restarts[0][1]["profile"][0]["knee_units"] == 32
    assert analyze._restarts({"events": []}, tmp_path) == []


def test_the_new_checks_run_from_the_command_line(tmp_path):
    """`--checks all` names them, and each answers on an empty scenario."""
    (tmp_path / "legs.json").write_text(json.dumps({"events": []}))
    out = tmp_path / "verdicts.json"
    analyze.main(["--scenario", str(tmp_path), "--json", str(out), "--quiet",
                  "--checks", "host_ram,batch_growth,restart_resume"])
    verdicts = {row["name"]: row["verdict"]
                for row in json.loads(out.read_text())["verdicts"]}
    assert verdicts == {"host_ram": "SKIP", "batch_growth": "SKIP",
                        "restart_resume": "SKIP"}
