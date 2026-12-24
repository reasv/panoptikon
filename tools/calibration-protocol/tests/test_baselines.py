"""The shipped-baseline generator: what it copies, and what it refuses.

`baselines.py` turns a Linux measurement into the file that ships in
`python/inferio/config/calibration/`. The rules it must not lose: only
linux/cuda and linux/rocm rows are measurements, a copy happens only of a cuda
row and only for an id the registry allowlists, a copy says where its base
came from, local authority never ships, and a second run over the first run's
output changes nothing.

Run with the managed interpreter:

    python/.venv/bin/python -m pytest tools/calibration-protocol/tests -q
"""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

from calibration_test_support import load_script

BASELINES = Path(__file__).resolve().parents[1] / "baselines.py"
baselines = load_script("_calib_baselines", BASELINES)

REGISTRY = """
[group.tags]
config.impl_class = "wd_tagger"
[group.tags.inference_ids.wd-vit-tagger-v3]
metadata.cost.platform_copies = ["windows"]
[group.tags.inference_ids.wd-convnext-tagger-v3]
metadata.description = "not allowlisted"
"""


def _store(tmp_path: Path, *, schema: int = 3, extra: str = "",
           platform: str = "linux", inference_id: str = "tags/wd-vit-tagger-v3",
           slope: float = 29.859099744349997, backend: str = "cuda",
           arch: str = "sm_120") -> Path:
    arch = f'arch = "{arch}"\n' if schema == 3 else ""
    gpu, torch = (("AMD Radeon RX 6900 XT", "2.8.0+rocm6.4") if backend == "rocm"
                  else ("NVIDIA RTX PRO 6000 Blackwell Workstation Edition",
                        "2.7.1+cu128"))
    path = tmp_path / "calibration.toml"
    path.write_text(f"""schema = {schema}

[[profile]]
inference_id = "{inference_id}"
epoch = 1
{arch}gpu = "{gpu}"
platform = "{platform}"
backend = "{backend}"
torch = "{torch}"
dtype = "fp32"
unit = "item"
aggregation = "count"
base_mb = 964
base_method = "nvml"
slope_mb_per_unit = {slope}
samples = 12
residual_mb = 0.6653657224753715
measured_at = "2026-09-06T03:46:06.472031929Z"
generator = "panoptikon 0.1.8"
max_units_measured = 768
local_samples = 26
sample_units = [1, 2]
sample_delta_mb = [38, 68]
{extra}""")
    return path


def _registry(tmp_path: Path, body: str = REGISTRY) -> Path:
    path = tmp_path / "inference.toml"
    path.write_text(body)
    return path


def test_an_allowlisted_id_gets_a_windows_row_carrying_the_linux_base(tmp_path):
    rows = baselines.generate(
        baselines.read_store(_store(tmp_path), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    assert [row["platform"] for row in rows] == ["linux", "windows"]
    linux, windows = rows
    assert "base_platform" not in linux
    assert linux["generator"] == "panoptikon 0.1.8", "measured rows pass through"
    assert windows["base_platform"] == "linux"
    assert windows["base_mb"] == linux["base_mb"] == 964
    assert windows["slope_mb_per_unit"] == linux["slope_mb_per_unit"]
    assert windows["measured_at"] == linux["measured_at"]
    assert windows["generator"] == baselines.GENERATOR


def test_an_id_the_registry_does_not_allowlist_is_not_copied(tmp_path):
    rows = baselines.generate(
        baselines.read_store(
            _store(tmp_path, inference_id="tags/wd-convnext-tagger-v3"), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    assert [row["platform"] for row in rows] == ["linux"]


def test_local_authority_never_reaches_the_baseline(tmp_path):
    rows = baselines.generate(
        baselines.read_store(_store(tmp_path), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    for row in rows:
        for field in baselines.LOCAL_ONLY:
            assert field not in row, field
    assert "local_samples" not in baselines.render(rows)


def _store_fields():
    """The store struct's fields (`calibration.rs`), split where the product
    marks the local-store-only ones, and the fields `strip_local_authority`
    clears."""
    source = (BASELINES.parents[2] / "panoptikon/src/inferio/calibration.rs"
              ).read_text(encoding="utf-8")
    body = source.split("pub struct CalibrationProfile {", 1)[1].split("\n}\n", 1)[0]
    shipped, local = (
        {line.split(":")[0].split()[-1] for line in part.splitlines()
         if line.strip().startswith("pub ")}
        for part in body.split("// --- Local-store-only fields", 1))
    strip = source.split("fn strip_local_authority(&mut self) {", 1)[1].split("\n    }\n", 1)[0]
    stripped = {line.strip().split("self.", 1)[1].split()[0].split(".")[0]
                for line in strip.splitlines() if "self." in line}
    return shipped, local, stripped


def test_every_store_field_is_shipped_or_dropped_as_the_product_strips_it():
    """Each store field is in the tool's key and value fields or in
    `LOCAL_ONLY`, on the same side as the product, and `LOCAL_ONLY` is
    exactly what the product strips on import. Nothing else is carried."""
    shipped, local, stripped = _store_fields()
    tool = set(baselines.KEY_FIELDS + baselines.VALUE_FIELDS)
    assert (tool, set(baselines.LOCAL_ONLY)) == (shipped, local)
    assert set(baselines.LOCAL_ONLY) == stripped


def test_a_field_the_store_no_longer_has_never_ships(tmp_path):
    """`knee_clean_windows` was the retired ramp's; the product ignores it on
    read, and so does a baseline. `intercept_mb` and a per-device margin
    table are read as the product writes them: the first ships, the second
    is one machine's evidence."""
    rows = baselines.generate(
        baselines.read_store(_store(tmp_path, extra=(
            "knee_clean_windows = 3\nintercept_mb = 385.0\n"
            '[profile.device_margins."GPU-1"]\nfailed_units = 64\n')), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    for row in rows:
        assert "knee_clean_windows" not in row and "device_margins" not in row
        assert row["intercept_mb"] == 385.0
    body = baselines.render(rows)
    assert "knee_clean_windows" not in body and "device_margins" not in body
    assert [row["intercept_mb"] for row in tomllib.loads(body)["profile"]] == [
        385.0, 385.0]


def test_the_ratchet_anchor_travels_onto_every_shipped_row(tmp_path):
    """The anchor is not local authority: it is conferred by any matching
    profile, as a seeded claim the reading host's OOM backstop can undo. The
    Windows copy carries the Linux figure like the rest of the measurement."""
    rows = baselines.generate(
        baselines.read_store(_store(tmp_path), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    assert [row["max_units_measured"] for row in rows] == [768, 768]
    doc = tomllib.loads(baselines.render(rows))
    assert [row["max_units_measured"] for row in doc["profile"]] == [768, 768]


@pytest.mark.parametrize("platform,backend", [("windows", "cuda"), ("linux", "cpu")])
def test_a_row_measured_anywhere_but_linux_cuda_or_rocm_is_refused(
        tmp_path, platform, backend):
    store = baselines.read_store(
        _store(tmp_path, platform=platform, backend=backend), None)
    with pytest.raises(baselines.BaselineError, match=f"{platform}/{backend}"):
        baselines.generate(store, baselines.read_allowlist(_registry(tmp_path)))


def test_a_rocm_row_is_a_measurement_and_is_never_copied(tmp_path):
    """wd-vit allowlists a Windows copy of its cuda row; its rocm row ships as
    measured and alone, since no other platform has the rocm extra."""
    rocm = baselines.read_store(
        _store(tmp_path, backend="rocm", arch="gfx1030"), None)
    rows = baselines.generate(
        rocm + baselines.read_store(_store(tmp_path), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    assert sorted((row["platform"], row["backend"]) for row in rows) == [
        ("linux", "cuda"), ("linux", "rocm"), ("windows", "cuda")]


def test_a_row_with_no_fit_is_refused_anchor_and_all(tmp_path):
    """What `pending_update_locked` writes before MIN_FIT_SAMPLES: an anchor and
    no slope. It prices nothing, and with no slope the anchor cannot be turned
    into MB either, so it is not a baseline."""
    store = baselines.read_store(_store(tmp_path, slope=0.0), None)
    with pytest.raises(baselines.BaselineError, match="slope_mb_per_unit"):
        baselines.generate(store, baselines.read_allowlist(_registry(tmp_path)))


def test_rerunning_over_its_own_output_changes_nothing(tmp_path):
    allowlist = baselines.read_allowlist(_registry(tmp_path))
    once = baselines.render(
        baselines.generate(baselines.read_store(_store(tmp_path), None), allowlist))
    again = tmp_path / "baseline.toml"
    again.write_text(once)
    twice = baselines.render(
        baselines.generate(baselines.read_store(again, None), allowlist))
    assert twice == once


def test_a_schema_2_store_converts_only_with_a_stated_architecture(tmp_path):
    store = _store(tmp_path, schema=2)
    with pytest.raises(baselines.BaselineError, match="--arch"):
        baselines.read_store(store, None)
    rows = baselines.read_store(store, "sm_120")
    assert rows[0]["arch"] == "sm_120"
    # An architecture of the other backend's family would key the row wrong.
    for backend, arch in (("rocm", "sm_120"), ("cuda", "gfx1030")):
        with pytest.raises(baselines.BaselineError, match=f"--arch {arch}"):
            baselines.read_store(_store(tmp_path, schema=2, backend=backend), arch)
    assert baselines.read_store(_store(tmp_path, schema=2, backend="rocm"),
                                "gfx1030")[0]["arch"] == "gfx1030"
    # Schema 3 already states one, so the flag would be overriding evidence.
    with pytest.raises(baselines.BaselineError, match="schema-2"):
        baselines.read_store(_store(tmp_path), "sm_120")


def test_the_allowlist_refuses_a_platform_a_cuda_row_cannot_answer(tmp_path):
    registry = _registry(tmp_path, """
[group.tags]
[group.tags.inference_ids.wd-vit-tagger-v3]
metadata.cost.platform_copies = ["macos"]
""")
    with pytest.raises(baselines.BaselineError, match="macos"):
        baselines.read_allowlist(registry)


def test_the_rendered_file_is_readable_toml_with_the_schema_stamp(tmp_path):
    """A store's intercept ships on the measured row and its copy."""
    rows = baselines.generate(
        baselines.read_store(_store(tmp_path, extra="intercept_mb = 385.0\n"),
                             None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    doc = tomllib.loads(baselines.render(rows))
    assert doc["schema"] == baselines.SCHEMA
    assert len(doc["profile"]) == 2
    assert doc["profile"][1]["slope_mb_per_unit"] == 29.859099744349997
    assert [row["intercept_mb"] for row in doc["profile"]] == [385.0, 385.0]


@pytest.mark.parametrize("extra", ["", "intercept_mb = 0.0\n",
                                   "intercept_mb = -12.5\n", "intercept_mb = nan\n",
                                   "intercept_mb = inf\n"])
def test_no_intercept_ships_where_the_store_measured_none(tmp_path, extra):
    """The store omits an unmeasured intercept and reads a negative or
    non-finite one as 0 (`CalibrationProfile::sanitize`): a baseline ships
    none for it, and none is made up for the copy."""
    rows = baselines.generate(
        baselines.read_store(_store(tmp_path, extra=extra), None),
        baselines.read_allowlist(_registry(tmp_path)),
    )
    body = baselines.render(rows)
    assert len(rows) == 2 and "intercept_mb" not in body


def test_the_shipped_registry_allowlist_names_only_ids_that_exist(tmp_path):
    root = Path(__file__).resolve().parents[3]
    registry_path = root / "python/inferio/config/inference.toml"
    allowed = baselines.read_allowlist(registry_path)
    with registry_path.open("rb") as handle:
        doc = tomllib.load(handle)
    ids = {
        f"{group_name}/{id_name}"
        for group_name, group in doc["group"].items()
        for id_name in (group.get("inference_ids") or {})
    }
    assert allowed, "the shipped registry allowlists at least one id"
    assert set(allowed) <= ids
    # The models whose kernels differ per platform must never be listed.
    assert not any(name.startswith("whisper/") for name in allowed)
    assert "doctr/dots_ocr" not in allowed


def test_no_token_priced_id_is_allowlisted_for_a_windows_copy():
    """A token slope did not travel to Windows (13–49 % high, and unstable
    within Windows), so no `token` id may carry `platform_copies`."""
    root = Path(__file__).resolve().parents[3]
    registry_path = root / "python/inferio/config/inference.toml"
    allowed = baselines.read_allowlist(registry_path)
    with registry_path.open("rb") as handle:
        doc = tomllib.load(handle)
    token_priced = set()
    for group_name, group in doc["group"].items():
        group_unit = (group.get("metadata", {}).get("cost") or {}).get("unit")
        for id_name, entry in (group.get("inference_ids") or {}).items():
            cost = (entry or {}).get("metadata", {}).get("cost") or {}
            if cost.get("unit", group_unit) == "token":
                token_priced.add(f"{group_name}/{id_name}")
    assert token_priced, "the shipped registry prices some ids per token"
    assert token_priced.isdisjoint(allowed)
