"""The calibration protocol's ceiling probe, where it shares the worker's rules.

`tools/calibration-protocol/ceiling_probe.py` exists to produce a ground truth
the ledger's own fit can be compared against, which only works while both
sides price a batch in the same quantity. That includes the
per-item pixel canvas, so the probe resolves one and prices with it. These
tests pin the two halves of that: the registry rules it applies to the
declaration (`_canvas_pixels`, the tool's copy of `cost.rs:
canvas_from_tables`), and that the pricer it hands the measurement loop
actually carries the resolved figure into `packing.price_inputs`.

The tool is a standalone script rather than a package module, so it is loaded
by path. Its module level imports nothing outside the standard library, which
is what makes that safe here.
"""

from __future__ import annotations

import importlib.util
import io
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from inferio_worker import memory, packing, sdpa
from inferio_worker.inputs import PredictionInput

PROBE = (
    Path(__file__).resolve().parents[3]
    / "tools"
    / "calibration-protocol"
    / "ceiling_probe.py"
)


@pytest.fixture(scope="module")
def probe():
    spec = importlib.util.spec_from_file_location("ceiling_probe_under_test", PROBE)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def png_bytes(width: int, height: int) -> bytes:
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (width, height)).save(buffer, format="PNG")
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# The declaration: the orchestrator's two registry rules
# ---------------------------------------------------------------------------


def test_the_ids_own_canvas_wins_and_a_group_of_the_same_unit_is_inherited(probe):
    assert probe._canvas_pixels({"canvas_pixels": 1_843_200}, {}, "pixel") == 1_843_200
    assert (
        probe._canvas_pixels(
            {}, {"unit": "pixel", "canvas_pixels": 6_553_600}, "pixel"
        )
        == 6_553_600
    )


def test_a_group_canvas_is_never_inherited_across_a_unit_change(probe):
    """`[group.clip]` is item-priced; its VLM ids are not. Inheriting the CLIP
    tower's canvas into one would cap a tiled VLM at 378^2 and under-price
    every item — the one direction the ledger cannot absorb."""
    assert (
        probe._canvas_pixels({}, {"unit": "item", "canvas_pixels": 142_884}, "pixel")
        is None
    )


def test_a_canvas_is_read_for_pixel_pricing_only(probe):
    assert probe._canvas_pixels({"canvas_pixels": 1_843_200}, {}, "token") is None
    assert probe._canvas_pixels({"canvas_pixels": 1_843_200}, {}, "item") is None


@pytest.mark.parametrize("value", [0, -1, "1843200", 1843200.0, True, None])
def test_an_unusable_declaration_is_uncapped(probe, value):
    assert probe._canvas_pixels({"canvas_pixels": value}, {}, "pixel") is None


# ---------------------------------------------------------------------------
# The pricer: the resolved canvas has to reach `price_inputs`
# ---------------------------------------------------------------------------


def test_the_probe_prices_nemotron_in_the_registrys_tile_units(probe):
    registry = probe.load_registries([PROBE.parents[2] / "python/inferio/config/inference.toml"])
    cost = probe.resolve_model(registry, "clip/nemotron-embed-vl-1b-v2")["cost"]
    assert cost["epoch"] == 3
    assert cost["tile_grid"] == {"size": 512, "max_tiles": 6, "thumbnail": True}
    price, canvas, _ = probe.batch_pricer(packing, cost, SimpleNamespace())
    assert canvas == 7 * 512**2
    inputs = [PredictionInput(file=png_bytes(w, h)) for w, h in [(256, 256), (640, 480)]]
    assert price(inputs) == 8 * 512**2


def test_the_probe_prices_a_pixel_batch_at_the_declared_canvas(probe):
    """The declaration stands in for the grant, and the batch is priced at
    `min(raw, canvas)` — the quantity the ledger's fit is denominated in."""
    price, canvas, _ = probe.batch_pricer(
        packing,
        {"unit": "pixel", "aggregation": "sum", "canvas_pixels": 1_835_008},
        SimpleNamespace(max_pixels=11_289_600),
    )
    assert canvas == 1_835_008, "a declaration outranks the impl's own attribute"
    inputs = [PredictionInput(file=png_bytes(8000, 6000)) for _ in range(3)]
    assert price(inputs) == 3 * 1_835_008


def test_the_probe_falls_back_to_the_impls_own_canvas(probe):
    """dots.ocr's ceiling lives in a processor downloaded with the weights, so
    the registry declares nothing and the loaded object is the only source."""
    price, canvas, _ = probe.batch_pricer(
        packing,
        {"unit": "pixel", "aggregation": "sum", "canvas_pixels": None},
        SimpleNamespace(model=SimpleNamespace(processor=SimpleNamespace(max_pixels=1_843_200))),
    )
    assert canvas == 1_843_200
    assert price([PredictionInput(file=png_bytes(8000, 6000))]) == 1_843_200


def test_an_uncapped_model_prices_raw_pixels(probe):
    price, canvas, _ = probe.batch_pricer(
        packing,
        {"unit": "pixel", "aggregation": "sum", "canvas_pixels": None},
        SimpleNamespace(),
    )
    assert canvas is None
    assert price([PredictionInput(file=png_bytes(8000, 6000))]) == 48_000_000


def test_a_small_item_is_untouched_by_the_canvas(probe):
    price, _, _ = probe.batch_pricer(
        packing,
        {"unit": "pixel", "aggregation": "max-times-count", "canvas_pixels": 1_835_008},
        SimpleNamespace(),
    )
    inputs = [PredictionInput(file=png_bytes(40, 30)), PredictionInput(file=png_bytes(40, 30))]
    assert price(inputs) == 2 * 40 * 30, "a cap, not a price"


def test_the_probe_prices_a_token_batch_at_the_models_window(probe):
    """The probe is the reference the ledger's slope is checked against, so it
    has to price a token batch in the same denomination: `min(raw, window)`,
    resolved by declaration then by the loaded impl's `max_seq_length`."""
    declared, canvas, window = probe.batch_pricer(
        packing,
        {"unit": "token", "aggregation": "max-times-count", "max_tokens": 8192},
        SimpleNamespace(model=SimpleNamespace(max_seq_length=256)),
    )
    assert canvas is None, "the pixel canvas is not what a token model resolved"
    assert window == 8192, "and the window in force is what the probe records"
    assert declared([PredictionInput(data="x" * 65536)] * 2) == 2 * 8192

    priced, _, _ = probe.batch_pricer(
        packing,
        {"unit": "token", "aggregation": "max-times-count", "max_tokens": None},
        SimpleNamespace(model=SimpleNamespace(max_seq_length=256)),
    )
    inputs = [PredictionInput(data="x" * 8192)] * 3
    assert priced(inputs) == 3 * 256, "the impl's own window is the fallback"

    uncapped, _, _ = probe.batch_pricer(
        packing,
        {"unit": "token", "aggregation": "max-times-count", "max_tokens": None},
        SimpleNamespace(),
    )
    assert uncapped(inputs) == 3 * 2048


def test_a_token_window_is_read_for_token_pricing_only(probe):
    assert probe._max_tokens({"max_tokens": 256}, {}, "pixel") is None
    assert probe._max_tokens({"max_tokens": 256}, {}, "item") is None
    assert probe._max_tokens({"max_tokens": 256}, {}, "token") == 256
    assert (
        probe._max_tokens({}, {"unit": "token", "max_tokens": 512}, "token") == 512
    )
    assert probe._max_tokens({}, {"unit": "item", "max_tokens": 77}, "token") is None
    for value in (0, -1, "256", 256.0, True, None):
        assert probe._max_tokens({"max_tokens": value}, {}, "token") is None, value


def test_a_non_pixel_model_is_priced_by_its_own_aggregation(probe):
    price, canvas, _ = probe.batch_pricer(
        packing,
        {"unit": "item", "aggregation": "count", "canvas_pixels": None},
        SimpleNamespace(max_pixels=1_835_008),
    )
    assert canvas is None, "an area prices nothing outside pixel pricing"
    assert price([PredictionInput(file=png_bytes(8000, 6000))] * 4) == 4


# ---------------------------------------------------------------------------
# The load: the worker's order and the worker's facts
# ---------------------------------------------------------------------------


def test_the_probe_records_the_workers_dtype_and_the_transformers_version(
    probe, monkeypatch
):
    """The probe loads in the worker's order (load, pin check, priced load,
    GQA check). The dtype is the worker's own, here from a module two levels
    inside the impl; the GQA check's decision and the imported transformers
    module's version are recorded beside it."""
    torch = pytest.importorskip("torch")
    events: list[str] = []

    class Impl:
        def __init__(self):
            self.pipeline = SimpleNamespace(model=torch.nn.Linear(2, 2).half())

        def load(self):
            events.append("load")

    def readings():
        events.append("readings")
        return {"base_nvml_mb": 512}

    monkeypatch.setattr(
        memory, "pinned_device_missing", lambda: events.append("pin")
    )
    monkeypatch.setattr(
        sdpa,
        "expand_kv_heads_without_fused_gqa",
        lambda: events.append("gqa") or {"float32": sdpa.EXPANDED},
    )
    monkeypatch.setitem(
        sys.modules, "transformers", SimpleNamespace(__version__="4.99.0")
    )
    monkeypatch.delitem(sys.modules, "inferio.impl.utils", raising=False)
    _, load, facts = probe.load_instance(
        Impl, {}, lambda: events.append("synchronize"), readings
    )
    assert events == ["load", "pin", "synchronize", "readings", "gqa"]
    assert load["base_nvml_mb"] == 512
    assert facts == {
        "dtype": "fp16",
        "dtype_method": "inferred",
        "gqa_check": {"float32": "expanded"},
        "transformers": "4.99.0",
    }
