"""S3 resumes every model of its chain after each restart, and says so.

The restart used to re-run only the chain's first model, and its outcome
replaced the first round's, so a chain whose first round failed read as a
drained leg. These run `legs.main` end to end against a fake gateway: no
process is started and nothing listens.

Run with the managed interpreter:

    python/.venv/bin/python -m pytest tools/calibration-protocol/tests -q
"""

from __future__ import annotations

import json
import subprocess
import urllib.parse
from pathlib import Path

import pytest

from calibration_test_support import load_script

HERE = Path(__file__).resolve().parents[1]
legs = load_script("_calib_legs_restart_models", HERE / "legs.py")
analyze = load_script("_calib_analyze_store_snapshot", HERE / "analyze.py")

CHAIN = ["tags/wd-vit-tagger-v3", "clip/apple_MobileCLIP-S1",
         "textembed/all-MiniLM-L6-v2"]


class _Popen:
    def __init__(self, pid):
        self.pid = pid
        self.returncode = None

    def poll(self):
        return self.returncode

    def send_signal(self, _signal):
        self.returncode = 0


class _Fds:
    reader = None

    def __init__(self, *_args):
        pass

    def start(self):
        pass

    def stop(self):
        pass


class Gateway:
    """The HTTP surface one leg touches, with a per-database job history.

    `items` maps (round, model) to the item count the setter's record
    carries; absent means 30, None means the setter has no record at all.
    `refuse` is a set of (round, model) whose extraction POST answers 400.
    """

    def __init__(self, root: Path, items=None, refuse=()):
        self.root = root
        self.items = dict(items or {})
        self.refuse = set(refuse)
        self.starts = 0
        self.posts = []  # (gateway start, index_db, model)
        self.history = {}  # index_db -> [rows]
        self.pending = 0

    def round(self):
        return self.starts - 1

    def request(self, url, method="GET", body=None, content_type=None,
                timeout=30.0):
        parts = urllib.parse.urlsplit(url)
        query = dict(urllib.parse.parse_qsl(parts.query))
        path = parts.path
        db = query.get("index_db")
        if path == "/api/jobs/queue":
            queue = [{"id": 1}] if self.pending else []
            self.pending = max(0, self.pending - 1)
            return 200, json.dumps({"queue": queue}).encode()
        if path == "/api/jobs/folders/rescan":
            self.pending = 1
            return 200, b"{}"
        if path == "/api/jobs/folders/history":
            return 200, json.dumps({"history": [{"total_available": 30}]}).encode()
        if path == "/api/jobs/config":
            return 200, b"{}"
        if path == "/api/jobs/data/extraction":
            model = query["inference_ids"]
            key = (self.round(), model)
            self.posts.append((self.starts, db, model))
            if key in self.refuse:
                return 400, b'{"detail": "unknown inference id"}'
            self.pending = 1
            items = self.items.get(key, 30)
            if items is not None:
                self.history.setdefault(db, []).insert(
                    0, {"setter": model, "total_segments": items})
            store = self.root / "data" / "inferio" / "calibration.toml"
            store.parent.mkdir(parents=True, exist_ok=True)
            store.write_text(f"# after {len(self.posts)} jobs\n",
                             encoding="utf-8")
            return 200, b"{}"
        if path == "/api/jobs/data/history":
            return 200, json.dumps({"history": self.history.get(db, [])}).encode()
        return 200, b"{}"


@pytest.fixture
def run_leg(monkeypatch, tmp_path):
    """`run_leg(gateway_kwargs, *argv) -> (rc, legs.json, gateway, dir)`."""
    directory = tmp_path / "run" / "S3"
    directory.mkdir(parents=True)
    corpus = tmp_path / "corpus"
    corpus.mkdir()
    (corpus / "manifest.json").write_text(json.dumps({
        "tier": "ramp", "generator": legs.CORPUS_GENERATOR, "scale": 1,
        "items": [{"rendered_lines": 3}]}), encoding="utf-8")
    config = tmp_path / "server-X.toml"
    config.write_text("[server]\nport = 16342\n", encoding="utf-8")
    binary = tmp_path / "panoptikon"
    binary.write_text("", encoding="utf-8")

    def run(gateway_kwargs=None, *argv):
        gateway = Gateway(directory / "root", **(gateway_kwargs or {}))
        pids = iter(range(100, 10 ** 6))

        def start(self, name, argv, **_kw):
            if name.startswith("gateway"):
                gateway.starts += 1
            child = legs.Child(name, _Popen(next(pids)), None)
            self.children.append(child)
            return child

        monkeypatch.setattr(legs.Supervisor, "start", start)
        monkeypatch.setattr(legs, "request", gateway.request)
        monkeypatch.setattr(legs, "FdRecorder", _Fds)
        monkeypatch.setattr(legs.Leg, "wait_for_recorders",
                            lambda self, health: None)
        monkeypatch.setattr(legs.Leg, "wait_for_gateway", lambda self: True)
        monkeypatch.setattr(legs, "stop_on_signals", lambda: None)
        monkeypatch.setattr(legs, "ignore_stop_signals", lambda: None)
        monkeypatch.setattr(legs, "nvml_total_mb", lambda device: None)
        monkeypatch.setattr(legs.rocm_sysfs, "inventory", lambda *roots: [])
        monkeypatch.setattr(legs.time, "sleep", lambda seconds: None)
        monkeypatch.setattr(legs.subprocess, "run", lambda cmd, **kw: (
            subprocess.CompletedProcess(cmd, 0, stdout=f"{directory}\n",
                                        stderr="")))
        rc = legs.main(["--scenario", "S3", "--bin", str(binary),
                        "--config", str(config), "--no-dotenv",
                        "--corpus", str(corpus), "--settle", "0",
                        "--results", str(tmp_path / "run"), *argv])
        plan = json.loads((directory / "legs.json").read_text(encoding="utf-8"))
        return rc, plan, gateway, directory

    return run


def _jobs(plan):
    return [(row["round"], row["index_db"], row["model"], row["outcome"],
             row["items"]) for row in plan["jobs"]]


def test_every_model_of_the_chain_resumes_after_the_restart(run_leg):
    rc, plan, gateway, directory = run_leg(None, "--models", ",".join(CHAIN))
    assert rc == 0 and plan["outcome"] == "drained"
    # Every model ran on the second gateway, in order, on the fresh database.
    assert gateway.posts == ([(1, "cal", model) for model in CHAIN]
                             + [(2, "cal2", model) for model in CHAIN])
    assert _jobs(plan) == ([(0, "cal", model, "drained", 30) for model in CHAIN]
                           + [(1, "cal2", model, "drained", 30)
                              for model in CHAIN])
    assert [row["tag"] for row in plan["jobs"]] == [
        "", "-2", "-3", "-resume", "-resume-2", "-resume-3"]
    for tag in ("-resume", "-resume-2", "-resume-3"):
        assert (directory / f"jobs{tag}.json").is_file()
    assert plan["restarts"] == 1
    # The store each round started from: none was seeded, and the restart's
    # is the file the gateway left on disk after shutdown.
    assert plan["rounds"] == [
        {"round": 0, "index_db": "cal", "store_before": None},
        {"round": 1, "index_db": "cal2",
         "store_before": "calibration.after-first.toml"}]
    assert (directory / "calibration.after-first.toml").is_file()
    starts = [event for event in plan["events"]
              if event["event"] == "job_start"]
    assert [event["round"] for event in starts] == [0, 0, 0, 1, 1, 1]


def test_each_restart_runs_the_chain_again_on_its_own_database(run_leg):
    rc, plan, gateway, directory = run_leg(None, "--models",
                                           ",".join(CHAIN[:2]),
                                           "--restarts", "3")
    assert rc == 0 and plan["restarts"] == 3
    assert [(start, db) for start, db, _ in gateway.posts] == [
        (1, "cal"), (1, "cal"), (2, "cal2"), (2, "cal2"),
        (3, "cal3"), (3, "cal3"), (4, "cal4"), (4, "cal4")]
    assert [row["store_before"] for row in plan["rounds"]] == [
        None, "calibration.after-first.toml",
        "calibration.before-restart2.toml", "calibration.before-restart3.toml"]
    for name in ("health-before-restart.json", "health-before-restart2.json",
                 "health-before-restart3.json", "metadata-after-restart3.json",
                 "jobs-resume3-2.json"):
        assert (directory / name).is_file(), name
    gateways = [event["child"] for event in plan["events"]
                if event["event"] == "gateway_started"]
    assert gateways == ["gateway", "gateway-2", "gateway-3", "gateway-4"]


def test_a_single_model_leg_keeps_its_resume_file_names(run_leg):
    rc, plan, gateway, directory = run_leg()
    assert rc == 0
    assert [row["tag"] for row in plan["jobs"]] == ["", "-resume"]
    assert (directory / "jobs-resume.json").is_file()
    assert (directory / "extraction-resume.json").is_file()


def test_a_resumed_model_without_items_fails_the_leg(run_leg):
    """The resume's second model found nothing: the leg is not drained."""
    rc, plan, _, _ = run_leg({"items": {(1, CHAIN[1]): 0}},
                             "--models", ",".join(CHAIN))
    assert rc == 1 and plan["outcome"] == "no_items"
    assert (1, "cal2", CHAIN[1], "no_items", 0) in _jobs(plan)
    # The chain still ran to the end.
    assert _jobs(plan)[-1] == (1, "cal2", CHAIN[2], "drained", 30)


def test_a_resumed_model_with_no_record_is_not_a_pass(run_leg):
    """No job record at all for a resumed setter: absent is not drained."""
    rc, plan, _, _ = run_leg({"items": {(1, CHAIN[2]): None}},
                             "--models", ",".join(CHAIN))
    assert rc == 1 and plan["outcome"] == "no_items"
    assert (1, "cal2", CHAIN[2], "no_items", None) in _jobs(plan)
    events = [event for event in plan["events"]
              if event["event"] == "job_no_items"]
    assert [(event["model"], event["record"]) for event in events] == [
        (CHAIN[2], "none")]


def test_a_drained_resume_does_not_hide_a_failed_first_round(run_leg):
    rc, plan, _, _ = run_leg({"items": {(0, CHAIN[0]): 0}},
                             "--models", ",".join(CHAIN))
    assert rc == 1 and plan["outcome"] == "no_items"
    assert all(row["outcome"] == "drained" for row in plan["jobs"]
               if row["round"] == 1)


def test_a_refused_post_is_not_a_drain(run_leg):
    rc, plan, _, directory = run_leg({"refuse": {(1, CHAIN[1])}},
                                     "--models", ",".join(CHAIN))
    assert rc == 1 and plan["outcome"] == "post_failed"
    row = next(row for row in plan["jobs"]
               if (row["round"], row["model"]) == (1, CHAIN[1]))
    assert (row["http_status"], row["outcome"]) == (400, "post_failed")
    ends = [event["outcome"] for event in plan["events"]
            if event["event"] == "job_end"]
    assert ends.count("post_failed") == 1
    assert "unknown inference id" in (
        directory / "extraction-resume-2.json").read_text(encoding="utf-8")


@pytest.mark.parametrize("argv", [["--scenario", "S2", "--restarts", "2"],
                                  ["--scenario", "S3", "--restarts", "0"]])
def test_restarts_is_refused_where_it_means_nothing(argv, tmp_path):
    config = tmp_path / "server-X.toml"
    config.write_text("[server]\nport = 16342\n", encoding="utf-8")
    with pytest.raises(SystemExit) as raised:
        legs.main([*argv, "--config", str(config), "--no-dotenv",
                   "--dry-run"])
    assert raised.value.code == 2


@pytest.mark.parametrize("scenario, restarts", [("S3", 1), ("S2", 0)])
def test_the_plan_states_how_many_restarts(scenario, restarts, tmp_path,
                                           capsys):
    config = tmp_path / "server-X.toml"
    config.write_text("[server]\nport = 16342\n", encoding="utf-8")
    assert legs.main(["--scenario", scenario, "--config", str(config),
                      "--no-dotenv", "--dry-run"]) == 0
    assert json.loads(capsys.readouterr().out)["restarts"] == restarts


@pytest.fixture
def shutdown_writes(monkeypatch, tmp_path):
    """Each gateway stop writes `knee_units = <its number>` to the store."""
    store = tmp_path / "run" / "S3" / "root" / "data" / "inferio" / "calibration.toml"
    stop = legs.Supervisor.stop
    count = []

    def stopping(self, child, grace=None):
        if child.name.startswith("gateway") and child.popen.poll() is None:
            count.append(child.name)
            store.write_text(f"[[profile]]\nknee_units = {len(count)}\n",
                             encoding="utf-8")
        return stop(self, child, grace)

    monkeypatch.setattr(legs.Supervisor, "stop", stopping)
    return count


def _knee(directory, name):
    return analyze.read_toml(directory / name)["profile"][0]["knee_units"]


def test_snapshots_hold_the_shutdown_write(run_leg, shutdown_writes):
    rc, plan, _, directory = run_leg(None, "--restarts", "2")
    assert rc == 0 and len(shutdown_writes) == 3
    assert _knee(directory, "calibration.after-first.toml") == 1
    assert _knee(directory, "calibration.before-restart2.toml") == 2
    assert _knee(directory, "calibration.after.toml") == 3
    # Check the snapshots through the restart analyzer as well.
    assert [store["profile"][0]["knee_units"]
            for _, store, _ in analyze._restarts(plan, directory)] == [1, 2]


@pytest.mark.parametrize("fault", [SystemExit("tail failed"),
                                   KeyboardInterrupt()])
def test_a_leg_stopped_before_its_tail_has_no_after_toml(
        run_leg, shutdown_writes, monkeypatch, fault):
    save = legs.save

    def failing(url, path, *args, **kwargs):
        if path.name == "health-end.json":
            raise fault
        return save(url, path, *args, **kwargs)

    monkeypatch.setattr(legs, "save", failing)
    rc, plan, _, directory = run_leg()
    assert rc == 1 and plan["outcome"] != "drained"
    assert _knee(directory, "calibration.after-first.toml") == 1
    assert not (directory / "calibration.after.toml").exists()


def test_final_store_copy_failure_preserves_run_record(run_leg, monkeypatch):
    snapshot = legs.Leg.snapshot_calibration

    def failing(self, name):
        if name == "calibration.after.toml":
            raise OSError("failed to copy the final store")
        return snapshot(self, name)

    monkeypatch.setattr(legs.Leg, "snapshot_calibration", failing)
    rc, plan, _, directory = run_leg()
    assert rc == 1 and "failed to copy the final store" in plan["outcome"]
    assert any(e["event"] == "processes_stopped" for e in plan["events"])
    assert not (directory / "calibration.after.toml").exists()
