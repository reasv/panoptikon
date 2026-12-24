"""Unit tests for the worker's packing harness (`inferio_worker.packing`).

These run everywhere. The harness only touches torch through
`inferio_worker.memory`, which uses torch strictly if it is *already* in
`sys.modules`, so a fake torch injected there drives the defensive clamp and
the measurement paths without any GPU. PIL is real (it is an inferio
dependency), so the pixel pricer is exercised against genuine image headers.
"""

from __future__ import annotations

import importlib
import io
import logging
import re
import sys
from contextlib import contextmanager, nullcontext
from types import SimpleNamespace
from unittest import mock

import pytest

from inferio.impl import utils as impl_utils
from inferio_worker import memory, packing
from inferio_worker.inputs import PredictionInput
from test_memory import (
    NO_SWAPOUTS_SEEN,
    FakeCuda as MemoryCuda,
    FakeMpsAllocator,
    FakeRam,
    cpu_host,
    fake_mps_torch_module,
    isolated,
    mps_host,
    pci_root,
    rocm_host,
    unified,
    write_gtt,
)

MIB = 1024 * 1024


# --- Fakes ---


class FakeCuda(MemoryCuda):
    """Use the memory suite's allocator with free memory set by each test.

    Pool growth and release leave the scripted free-memory reading alone."""

    # Exercise classification without a UUID or other device metadata.
    get_device_properties = None

    def empty_cache(self):
        """Release the pool blocks no live tensor is using **and** no live
        block splits: the real allocator can only return a whole segment, so
        `inactive_split` bytes stay in the pool."""
        self.empty_cache_calls += 1
        self.reserved = self.allocated + self.inactive_split
        self.peak_reserved = max(self.peak_reserved, self.reserved)

    def grow_pool(self, mb):
        """Pretend a batch grew the caching-allocator pool by `mb`."""
        self.reserved += mb * MIB
        self.peak_reserved = max(self.peak_reserved, self.reserved)
        self.allocated += mb * MIB
        self.peak_allocated = max(self.peak_allocated, self.allocated)


@pytest.fixture(autouse=True)
def clean_state():
    """Every test starts with no accumulated reactive-shrink hysteresis and no
    pool-release record: on a spill-capable host a failed batch leaves one."""
    packing.reset_shrink_state()
    unset = dict.fromkeys(("largest_units", "grantless_size"))
    with mock.patch.dict(memory._release_state, unset):
        yield
    packing.reset_shrink_state()


class FakeOomRetryUtils:
    """Stand-in for `inferio.impl.utils` as the harness observes it through
    `sys.modules`. `record()` plays a `run_with_oom_retry` call completing: it
    bumps the generation, which is how the harness tells a fresh reading from
    a stale one."""

    def __init__(self):
        self.generation = 0
        self.slot = None
        self.total = 0
        self.host_ram_total = 0
        self.index_limits = 0

    def record(self, largest, halvings=0, host_ram=False):
        self.generation += 1
        self.slot = (self.generation, largest, halvings)
        self.total += halvings
        self.host_ram_total += halvings if host_ram else 0

    def last_oom_retry(self):
        return self.slot

    def total_oom_halvings(self):
        """The only reading that survives an impl calling the helper twice in
        one `predict`; the per-call record keeps the last call only."""
        return self.total

    def total_host_ram_halvings(self):
        return self.host_ram_total

    def note_index_limit(self):
        """A batch the impl could not execute at the size it was formed at for
        a reason that is **not** memory. A separate total on purpose."""
        self.index_limits += 1

    def total_index_limit_events(self):
        return self.index_limits

    looks_like_index_limit = staticmethod(impl_utils.looks_like_index_limit)


@pytest.fixture(autouse=True)
def no_ambient_accelerator():
    """Every test in this module describes the harness, not this machine.

    `memory._free_total_mb` memoizes NVML for the life of the process and
    `_torch_cuda` answers off whatever `torch` is in `sys.modules`, so an
    earlier test module that imported torch would otherwise leave the clamp
    and `free_mb` assertions measuring the developer's real GPU — a failure
    that depends on nothing but collection order.
    """
    with (
        mock.patch.dict(sys.modules),
        mock.patch.dict(
            memory._nvml_state,
            {"module_tried": True, "module": None, "handle": None},
            clear=False,
        ),
    ):
        sys.modules.pop("torch", None)
        yield


@pytest.fixture
def fake_oom_retry():
    utils = FakeOomRetryUtils()
    with mock.patch.dict(sys.modules, {"inferio.impl.utils": utils}):
        yield utils


@pytest.fixture
def fake_torch():
    """Inject a fake torch so the memory helpers report something."""
    cuda = FakeCuda()
    torch = SimpleNamespace(cuda=cuda, __version__="9.9.9+fake", dtype=type)
    with mock.patch.dict(sys.modules, {"torch": torch}):
        yield cuda


@pytest.fixture
def fake_rocm_torch():
    """The same fake allocator behind a ROCm-shaped torch: `version.hip` set,
    which is the worker's one positive HIP signal (`memory._is_hip`)."""
    cuda = FakeCuda()
    torch = SimpleNamespace(
        cuda=cuda,
        version=SimpleNamespace(hip="7.2.0", cuda=None),
        __version__="2.11.0+rocm7.2",
        dtype=type,
    )
    with mock.patch.dict(sys.modules, {"torch": torch}):
        yield cuda


def png_bytes(width: int, height: int) -> bytes:
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (width, height)).save(buffer, format="PNG")
    return buffer.getvalue()


class Recorder:
    """Impl stand-in that records the batches it was handed."""

    def __init__(
        self, fail_on=None, oom=False, wrong_count=False, on_batch=None, raises=None
    ):
        self.batches: list[list] = []
        self.fail_on = fail_on
        self.oom = oom
        self.wrong_count = wrong_count
        self.on_batch = on_batch
        self.raises = raises

    def predict(self, inputs):
        self.batches.append(list(inputs))
        if self.on_batch is not None:
            self.on_batch(len(inputs))
        if self.raises is not None:
            raise self.raises
        if self.fail_on is not None and len(self.batches) == self.fail_on:
            if self.oom:
                raise RuntimeError("CUDA out of memory. Tried to allocate 2 GiB")
            raise ValueError("fixture failure")
        if self.wrong_count:
            return []
        return [getattr(entry, "data", None) for entry in inputs]


def grant(**overrides):
    base = {
        "unit_budget": 4,
        "mb": 1000,
        "unit": "item",
        "aggregation": "count",
        "user_cap_items": None,
    }
    base.update(overrides)
    return base


def items(count: int):
    return [PredictionInput(data=index) for index in range(count)]


def run_items(model, count, *, unit_budget=None, **options):
    """Run a count-priced window. By default the full window fits in one batch."""
    budget = count if unit_budget is None else unit_budget
    return packing.run_window(model, items(count), grant(unit_budget=budget, **options))


def failed_window(model, count, *, unit_budget=None):
    with pytest.raises(packing.WindowFailure) as caught:
        run_items(model, count, unit_budget=unit_budget)
    return caught.value


# --- Pricing ---


def test_pixel_pricing_reads_headers_without_decoding(tmp_path):
    """Bytes or a path, priced from the header. One corrupt file must not fail
    the window and must not be free either — a zero-unit item would pack
    without limit — so it is charged the largest input seen so far, or the flat
    fallback when there is none."""
    inputs = [
        PredictionInput(file=png_bytes(40, 30)),
        PredictionInput(file=png_bytes(100, 100)),
    ]
    assert packing.price_inputs(inputs, "pixel") == [1200, 10_000]
    path = tmp_path / "a.png"
    path.write_bytes(png_bytes(10, 20))
    assert packing.price_inputs([PredictionInput(file=str(path))], "pixel") == [200]

    unreadable = [
        PredictionInput(file=b"not an image"),
        PredictionInput(file=png_bytes(50, 40)),
    ]
    assert packing.price_inputs(unreadable, "pixel") == [2000, 2000]
    for entry in (PredictionInput(file=b"junk"), PredictionInput()):
        assert packing.price_inputs([entry], "pixel") == [
            packing.UNREADABLE_PIXEL_UNITS
        ]


# --- Per-item pixel canvas ---


def test_the_canvas_caps_the_price_and_lets_large_images_pack():
    """A model tiling at (6 + thumbnail) x 512^2 costs 1.84 MP for a 48 MP
    scan, not 26x that, and four 12 MP images then share batches instead of
    each exhausting the budget alone. The unreadable-input fallback is the same
    quantity by another route, so the same cap applies — otherwise one corrupt
    file re-creates the batch of one the cap exists to prevent. Absent or
    non-positive is uncapped, and a cap prices nothing outside `pixel`."""
    big = [PredictionInput(file=png_bytes(8000, 6000))]
    for canvas in (None, 0):
        assert packing.price_inputs(big, "pixel", canvas) == [48_000_000]
    assert packing.price_inputs(big, "pixel") == [48_000_000]
    assert packing.price_inputs(
        big + [PredictionInput(file=png_bytes(1024, 1024))], "pixel", 1_835_008
    ) == [1_835_008, 1_048_576]

    four = image_items(4, 4000, 3000)
    uncapped = packing.price_inputs(four, "pixel")
    capped = packing.price_inputs(four, "pixel", 1_835_008)
    assert packing.plan_batches(uncapped, "sum", 4_000_000) == [[0], [1], [2], [3]]
    assert packing.plan_batches(capped, "sum", 4_000_000) == [[0, 1], [2, 3]]

    unreadable = big + [PredictionInput(file=b"not an image")]
    assert packing.price_inputs(unreadable, "pixel", 1_835_008) == [1_835_008] * 2
    assert packing.price_inputs([PredictionInput()], "pixel", 1_000_000) == [1_000_000]
    text = [PredictionInput(data="x" * 400)]
    assert packing.price_inputs(text, "token", 1_835_008) == [100]
    assert packing.price_inputs(items(3), "item", 1_835_008) == [1, 1, 1]


def test_the_granted_canvas_wins_over_the_impls_own():
    """The grant is authoritative — the registry's declaration, else what this
    worker reported at load — which is what makes the host's window and this
    worker's batches one denomination by construction."""
    impl = SimpleNamespace(max_pixels=999_999)
    assert (
        packing.resolve_canvas_pixels({"canvas_pixels": 1_835_008}, impl, "pixel")
        == 1_835_008
    )


def test_the_impls_own_resolution_is_the_documented_fallback():
    """Tier 2, for a model whose canvas lives in a processor downloaded with
    the weights rather than in the registry: one level reaches
    `instance.embedder.max_pixels`, two `instance.model.processor.*`. Too
    *small* a cap under-prices an item, which over-admits — the one error
    direction the ledger cannot absorb — so a suspiciously small attribute is
    treated as a misidentified one, and the walk never raises."""
    one_level = SimpleNamespace(embedder=SimpleNamespace(max_pixels=1_843_200))
    assert packing.resolve_canvas_pixels({}, one_level, "pixel") == 1_843_200
    two_levels = SimpleNamespace(
        model=SimpleNamespace(processor=SimpleNamespace(max_pixels=11_289_600))
    )
    assert packing.resolve_canvas_pixels({}, two_levels, "pixel") == 11_289_600
    assert packing.resolve_canvas_pixels({}, SimpleNamespace(), "pixel") is None
    assert packing.resolve_canvas_pixels({}, one_level, "item") is None

    floor = packing.CANVAS_FLOOR_PIXELS
    for value in (4, 1024, floor - 1, 0, -1, True, "1843200"):
        impl = SimpleNamespace(max_pixels=value)
        assert packing.resolve_canvas_pixels({}, impl, "pixel") is None, value
    at_floor = SimpleNamespace(max_pixels=floor)
    assert packing.resolve_canvas_pixels({}, at_floor, "pixel") == floor

    class Hostile:
        @property
        def max_pixels(self):
            raise RuntimeError("no")

        @property
        def processor(self):
            raise RuntimeError("no")

    assert packing.resolve_canvas_pixels({}, Hostile(), "pixel") is None


def test_the_token_window_resolves_like_the_canvas():
    """The `token` twin of the two tests above. A transformer truncates or
    window-splits a long input at `max_seq_length` and only ever holds
    `count x window` tokens at once, so an uncapped bytes-per-token price
    fits a slope that is a function of the corpus, which over-admits."""
    impl = SimpleNamespace(model=SimpleNamespace(max_seq_length=256))
    assert packing.resolve_max_tokens({"max_tokens": 8192}, impl, "token") == 8192
    assert packing.resolve_max_tokens({}, impl, "token") == 256
    assert packing.resolve_max_tokens({}, SimpleNamespace(), "token") is None
    assert packing.resolve_max_tokens({}, impl, "item") is None
    assert packing.resolve_max_tokens({}, impl, "pixel") is None

    floor = packing.TOKEN_WINDOW_FLOOR
    for value in (1, floor - 1, 0, -1, True, "256"):
        small = SimpleNamespace(model=SimpleNamespace(max_seq_length=value))
        assert packing.resolve_max_tokens({}, small, "token") is None, value
    at_floor = SimpleNamespace(model=SimpleNamespace(max_seq_length=floor))
    assert packing.resolve_max_tokens({}, at_floor, "token") == floor

    # HF tokenizers spell "no limit" as int(1e30): a sentinel, not a window.
    sentinel = SimpleNamespace(model=SimpleNamespace(model_max_length=int(1e30)))
    assert packing.resolve_max_tokens({}, sentinel, "token") is None
    at_max = SimpleNamespace(model=SimpleNamespace(max_seq_length=packing.TOKEN_WINDOW_MAX))
    assert packing.resolve_max_tokens({}, at_max, "token") == packing.TOKEN_WINDOW_MAX

    class Hostile:
        @property
        def max_seq_length(self):
            raise RuntimeError("no")

        @property
        def model(self):
            raise RuntimeError("no")

    assert packing.resolve_max_tokens({}, Hostile(), "token") is None


def test_a_text_price_counts_utf8_bytes_like_the_host():
    """The host charges a non-string `data` the bytes of its compact JSON
    (`dispatch::text_bytes`), so the worker counts the same serialisation:
    counting characters priced a CJK item at 0.38x the host's figure."""
    text = "\u6f22" * 324 + "a" * 52
    assert (len(text), len(text.encode("utf-8"))) == (376, 1024)
    # `{"text":"<1024 bytes>"}`: 1035 bytes on both sides, 258 tokens.
    assert packing._text_bytes({"text": text}) == 1035
    wrapped = [PredictionInput(data={"text": text})]
    assert packing.price_inputs(wrapped, "token") == [258]
    assert packing.price_inputs(wrapped, "token", None, 256) == [256]
    assert packing.price_inputs([PredictionInput(data=text)], "token") == [256]


def test_a_token_price_is_capped_at_the_window():
    """The cap is what makes `max-times-count` describe the peak: a window of
    long texts is priced `count x window`, which is exactly what the impl puts
    on the GPU at once, instead of `count x raw length`."""
    long_text = [PredictionInput(data="x" * 8192)]
    short = [PredictionInput(data="x" * 400)]
    assert packing.price_inputs(long_text, "token") == [2048]
    assert packing.price_inputs(long_text, "token", None, 256) == [256]
    assert packing.price_inputs(short, "token", None, 256) == [100]
    assert packing.price_inputs([PredictionInput()], "token", None, 256) == [1]
    # An area caps no token, and a token count caps no area.
    assert packing.price_inputs(long_text, "token", 1_835_008) == [2048]
    assert packing.price_inputs(items(3), "item", None, 256) == [1, 1, 1]

    # The uncapped price survives as the bucketing tiebreak, so texts that
    # price alike still batch longest-first.
    mixed = [
        PredictionInput(data="x" * 8192),
        PredictionInput(data="x" * 4096),
        PredictionInput(data="x" * 40),
    ]
    priced = packing.price_window(mixed, "token", None, 256)
    assert priced.units == [256, 256, 10]
    assert priced.raw == [2048, 1024, 10]
    assert priced.shapes is None
    # 512 units buys two capped texts; uncapped it buys the longest alone.
    assert packing.plan_batches(priced.units, "max-times-count", 512) == [[0, 1], [2]]
    assert packing.plan_batches(priced.raw, "max-times-count", 512) == [[0], [1], [2]]


def test_pixel_prices_follow_the_processors_dynamic_grid(monkeypatch):
    cases = [
        (256, 256, 1),
        (512, 512, 1),
        (640, 480, 7),
        (300, 150, 3),
        (150, 300, 3),
        (128, 384, 4),
        (1024, 1024, 5),
        (6000, 500, 7),
    ]
    grid = {"size": 512, "max_tiles": 6, "thumbnail": True}
    shapes = [(w, h) for w, h, _ in cases] + [None]
    monkeypatch.setattr(packing, "_shape_readings", lambda _: shapes)
    window = packing.price_window([], "pixel", tile_grid=grid)
    assert window.units == [n * 512**2 for _, _, n in cases] + [7 * 512**2]
    assert window.raw[:-1] == [w * h for w, h, _ in cases]
    no_thumbnail = {**grid, "thumbnail": False}
    assert packing.price_inputs([], "pixel", tile_grid=no_thumbnail)[:3] == [
        512**2, 512**2, 6 * 512**2
    ]


def test_a_malformed_tile_grid_keeps_ordinary_pixel_pricing():
    grid = {"size": 512, "max_tiles": 6, "thumbnail": True}
    inputs = [PredictionInput(file=png_bytes(40, 30))]
    for bad in [
        None, [], {}, {**grid, "max_tiles": 65}, {**grid, "size": 0},
        {**grid, "size": 65535}, {**grid, "thumbnail": 1}, {**grid, "size": True},
    ]:
        assert packing.price_inputs(inputs, "pixel", tile_grid=bad) == [1200]
    assert packing.price_inputs(inputs, "pixel", canvas_pixels=100, tile_grid=grid) == [100]


def test_nemotron_tiles_reach_the_window(fake_torch):
    """Two 640×480 images need two sets of six tiles plus a thumbnail."""
    model = Recorder()
    canvas = 7 * 512**2
    inputs = image_items(2, 640, 480)
    window = grant(
        unit_budget=canvas, unit="pixel", aggregation="sum", canvas_pixels=canvas,
        tile_grid={"size": 512, "max_tiles": 6, "thumbnail": True},
    )
    payload = packing.run_window(model, inputs, window)
    assert [len(batch) for batch in model.batches] == [1, 1]
    assert [m["units"] for m in payload["measurements"]] == [canvas, canvas]


def test_a_granted_canvas_reaches_the_window(fake_torch):
    """End to end: the grant's canvas is what the batches are packed by."""
    model = Recorder()
    payload = packing.run_window(
        model,
        image_items(4, 4000, 3000),
        grant(unit_budget=4_000_000, unit="pixel", aggregation="sum",
              canvas_pixels=1_835_008),
    )
    assert [len(batch) for batch in model.batches] == [2, 2]
    assert payload["measurements"][0]["units"] == 2 * 1_835_008


# --- Size homogeneity under the canvas ---
# The cap prices every item at or above the canvas alike, removing the size
# information the `max-times-count` bucketing sorts on. Two halves: the raw
# price survives as a *tiebreaker*, and an impl that pads to its largest member
# while stating no canvas of its own is named in the log once.
#
# One canvas, one pair of sizes, both above it, raw areas 2.78x apart.
PAD_CANVAS = 1_000_000
BIG = (2000, 1500)  # 3 000 000 raw pixels
SMALL = (1200, 900)  # 1 080 000 raw pixels


def mixed_window():
    """Big/small/big/small, interleaved so input order cannot pass by luck."""
    return [PredictionInput(file=png_bytes(*shape)) for shape in (BIG, SMALL) * 2]


def test_price_window_keeps_the_uncapped_price_beside_the_capped_one():
    """And where nothing is capped there is no second reading at all: `units
    is raw`, so no caller can drift them apart."""
    raw = [3_000_000, 1_080_000, 3_000_000, 1_080_000]
    priced = packing.price_window(mixed_window(), "pixel", PAD_CANVAS)
    assert priced.units == [PAD_CANVAS] * 4, "the price is the capped one"
    assert priced.raw == raw
    for unit, canvas in (("pixel", None), ("pixel", 0), ("item", PAD_CANVAS)):
        uncapped = packing.price_window(mixed_window(), unit, canvas)
        assert uncapped.units is uncapped.raw, (unit, canvas)
    assert packing.price_window(mixed_window(), "pixel").units == raw


def test_equally_priced_items_are_ordered_by_raw_size():
    """Four items priced alike bucket by raw area, so the two 3 MP sheets share
    a batch; without it input order interleaves. Secondary means secondary,
    though: a cheaper item never overtakes a dearer one however large it is
    raw, and a mis-sized tiebreaker or an aggregation that does not sort leaves
    the primary key's plan untouched."""
    units = [PAD_CANVAS] * 4
    raw = [3_000_000, 1_080_000, 3_000_000, 1_080_000]
    budget = 2 * PAD_CANVAS
    assert packing.plan_batches(units, "max-times-count", budget) == [[0, 1], [2, 3]]
    assert packing.plan_batches(
        units, "max-times-count", budget, tiebreak=raw
    ) == [[0, 2], [1, 3]]

    plan = packing.plan_batches(
        [10, 100, 10], "max-times-count", 1000, tiebreak=[999_999, 1, 999_999]
    )
    assert plan[0][0] == 1, "the 100-unit item still leads"

    flat = [5, 5, 5, 5]
    assert packing.plan_batches(
        flat, "max-times-count", 10, tiebreak=[9, 9]
    ) == packing.plan_batches(flat, "max-times-count", 10)
    for aggregation, budget in (("sum", 10), ("count", 2)):
        assert packing.plan_batches(
            flat, aggregation, budget, tiebreak=[4, 3, 2, 1]
        ) == [[0, 1], [2, 3]], aggregation


def test_the_tiebreak_only_ever_changes_the_order():
    """The property the tiebreaker has to have, checked by exhaustion rather
    than by example: over randomised windows it never changes how many
    batches there are, what each one costs, or which prices each one holds —
    only *which* of the equally-priced items land together. And it never
    reorders across a price: the plan is still descending by units end to
    end, which is what the budget arithmetic depends on."""
    random = __import__("random").Random(7)
    for _ in range(2000):
        count = random.randint(1, 12)
        units = [random.choice([10, 10, 10, 25, 25, 40]) for _ in range(count)]
        tiebreak = [random.randint(1, 1000) for _ in range(count)]
        budget = random.randint(10, 200)
        cap = random.choice([None, 2, 3, 5])
        plain = packing.plan_batches(units, "max-times-count", budget, cap)
        broken = packing.plan_batches(
            units, "max-times-count", budget, cap, tiebreak=tiebreak
        )
        assert [len(batch) for batch in plain] == [
            len(batch) for batch in broken
        ]
        for before, after in zip(plain, broken):
            assert packing.batch_units(
                before, units, "max-times-count"
            ) == packing.batch_units(after, units, "max-times-count")
            assert sorted(units[i] for i in before) == sorted(
                units[i] for i in after
            )
        flat = [units[i] for batch in broken for i in batch]
        assert flat == sorted(flat, reverse=True)


def test_a_capped_window_buckets_size_homogeneously(fake_torch):
    """End to end through `run_window`: the batches an impl that pads to a
    common size is handed hold one raw size each, so its tensor is the size
    the batch was priced at."""
    model = Recorder()
    packing.run_window(
        model,
        mixed_window(),
        grant(
            unit_budget=2 * PAD_CANVAS,
            unit="pixel",
            aggregation="max-times-count",
            canvas_pixels=PAD_CANVAS,
        ),
    )
    assert len(model.batches) == 2
    for batch in model.batches:
        assert len({len(entry.file) for entry in batch}) == 1, "one raw size"


class Padding:
    """An impl that pads a batch to its largest member. `canvas` is what it
    tells the worker about its own ceiling — `None` is the impl that makes no
    statement, which is the one the guard is for."""

    def __init__(self, canvas=None):
        self.pads_to_common_size = True
        self.batches: list[list] = []
        if canvas is not None:
            self.canvas_pixels = canvas

    def predict(self, inputs):
        self.batches.append(list(inputs))
        return [None] * len(inputs)


@pytest.fixture
def unlogged_guard():
    """The guard logs once per process; each test needs it unfired."""
    packing._mixed_batch_logged = False
    yield
    packing._mixed_batch_logged = False


def run_padding_window(model, inputs, canvas=PAD_CANVAS):
    return packing.run_window(
        model,
        inputs,
        grant(
            unit_budget=4 * PAD_CANVAS,
            unit="pixel",
            aggregation="max-times-count",
            canvas_pixels=canvas,
        ),
    )


def padding_warnings(caplog):
    return [
        record
        for record in caplog.records
        if "pads a batch to its largest member" in record.getMessage()
    ]


def test_an_impl_that_pads_and_states_no_canvas_is_named_once(
    fake_torch, unlogged_guard, caplog
):
    """The whole batch fits one budget here, so the plan *has* to mix sizes —
    the shape the log line describes."""
    with caplog.at_level(logging.WARNING, logger="inferio_worker.packing"):
        run_padding_window(Padding(), mixed_window())
        run_padding_window(Padding(), mixed_window())
    warnings = padding_warnings(caplog)
    assert len(warnings) == 1, "once per process, not once per batch"
    message = warnings[0].getMessage()
    assert "1080000 to 3000000 pixels" in message
    assert "2.8x" in message


def test_a_canvas_found_inside_someone_elses_object_does_not_exempt(
    fake_torch, unlogged_guard, caplog
):
    """The exemption is the impl's own statement, not anything the pricing
    walk can reach. `impl_canvas_pixels` deliberately descends into a
    processor to *price* a model whose ceiling lives in a downloaded config —
    but that ceiling is a fact about the processor, and an impl that pads a
    batch to a common size has made no promise by holding one."""
    model = Padding()
    model.processor = SimpleNamespace(max_pixels=PAD_CANVAS)
    assert packing.impl_canvas_pixels(model) == PAD_CANVAS
    assert packing._pads_without_a_canvas(model) is True
    with caplog.at_level(logging.WARNING, logger="inferio_worker.packing"):
        run_padding_window(model, mixed_window())
    assert padding_warnings(caplog)


def test_the_guard_is_silent_where_nothing_is_under_priced(
    fake_torch, unlogged_guard, caplog
):
    """Three ways to be uninteresting: an impl that states a canvas of its own
    — which is a promise to bound every input by it before the tensor exists,
    and is what exempts `inferio.impl.eocr` — no canvas in
    force at all, and a batch whose raw sizes are within the 2x ratio."""
    with caplog.at_level(logging.WARNING, logger="inferio_worker.packing"):
        run_padding_window(Padding(canvas=PAD_CANVAS), mixed_window())
        run_padding_window(Padding(), mixed_window(), canvas=None)
        run_padding_window(
            Padding(),
            image_items(4, *BIG),
        )
    assert not padding_warnings(caplog)


def test_token_and_item_and_audio_pricing():
    """An unknown unit from a newer orchestrator degrades to per-item packing,
    and `batch_units` follows the declared aggregation."""
    assert packing.price_inputs([PredictionInput(data="x" * 400)], "token") == [100]
    assert packing.price_inputs([PredictionInput()], "token") == [1], "never zero"
    assert packing.price_inputs(items(3), "item") == [1, 1, 1]
    assert packing.price_inputs(items(2), "audio-second") == [
        packing.AUDIO_FALLBACK_SECONDS
    ] * 2
    assert packing.price_inputs(items(2), "furlong") == [1, 1]

    units = [10, 4, 6]
    for aggregation, expected in (("count", 3), ("sum", 20), ("max-times-count", 30)):
        assert packing.batch_units([0, 1, 2], units, aggregation) == expected
    assert packing.batch_units([], units, "sum") == 0


# --- Packing ---


def test_each_aggregation_packs_the_way_it_says():
    """`count` is an item count, `sum` a greedy FIFO running total, and
    `max-times-count` buckets largest-first so one big scan goes through in a
    small batch instead of taxing the thumbnails. A batch is never smaller than
    one item, whatever the budget."""
    assert packing.plan_batches([1] * 7, "count", 3) == [[0, 1, 2], [3, 4, 5], [6]]
    # 3+4 = 7 fits, +2 would be 9 -> new batch; 2+1 = 3 fits.
    assert packing.plan_batches([3, 4, 2, 1], "sum", 8) == [[0, 1], [2, 3]]

    units = [100, 10, 10, 10, 10]
    plan = packing.plan_batches(units, "max-times-count", 100)
    assert plan == [[0], [1, 2, 3, 4]], "100 alone, then the four 10s"
    for batch in plan:
        assert packing.batch_units(batch, units, "max-times-count") <= 100

    over = packing.plan_batches([500, 1, 1], "sum", 10)
    assert over[0] == [0]
    assert packing.batch_units(over[0], [500, 1, 1], "sum") > 10

    spread = [7, 3, 9, 1, 5, 5]
    for aggregation in ("count", "sum", "max-times-count"):
        flat = [
            index
            for batch in packing.plan_batches(spread, aggregation, 10)
            for index in batch
        ]
        assert sorted(flat) == list(range(6)), aggregation


def test_the_user_cap_bounds_items_on_top_of_the_unit_budget():
    """Both bounds hold at once, and the cap is applied to the *bucketed* order
    rather than the input order, so the batches stay similarly-sized
    neighbours. A non-positive cap is not an opinion."""
    assert packing.plan_batches([1] * 6, "sum", 1000, cap_items=2) == [
        [0, 1], [2, 3], [4, 5]
    ]
    assert packing.plan_batches([1] * 3, "sum", 1000, cap_items=1) == [[0], [1], [2]]
    assert packing.plan_batches([1] * 3, "count", 3, cap_items=0) == [[0, 1, 2]]

    units = [100, 100, 10, 10, 10, 10]
    plan = packing.plan_batches(units, "max-times-count", 1000, cap_items=2)
    assert plan == [[0, 1], [2, 3], [4, 5]], "the 100s pair up, then the 10s"
    for batch in plan:
        assert len(batch) <= 2
        assert packing.batch_units(batch, units, "max-times-count") <= 1000
    tight = packing.plan_batches(units, "max-times-count", 100, cap_items=4)
    assert tight[0] == [0], "100 * 2 would exceed the budget"
    assert sorted(index for batch in tight for index in batch) == list(range(6))


# --- Defensive clamp ---


@pytest.mark.parametrize(
    "budget, grant_mb, free_mb, pool_mb, expected",
    [
        pytest.param(64, 1000, 250, 0, 16, id="quarter"),
        pytest.param(2, 1_000_000, 250, 0, 1, id="tiny-share"),
        pytest.param(64, 100_000, 4, 0, 1, id="large-budget-floor"),
        pytest.param(64, 1000, 400, 100, 32, id="half-with-pool"),
        pytest.param(64, 1000, 8000, 0, 64, id="ample-free"),
        pytest.param(64, None, 8000, 0, 64, id="missing-grant"),
        pytest.param(64, 0, 8000, 0, 64, id="zero-grant"),
        pytest.param(64, None, 4321, 0, 64, id="missing-grant-reading"),
        pytest.param(64, 0, 4321, 0, 64, id="zero-grant-reading"),
        pytest.param(2, 1000, 999, 0, 2, id="tiny-gap"),
        pytest.param(2, 1000, 800, 0, 2, id="round-up"),
        pytest.param(2, 1000, 700, 0, 1, id="round-down"),
        pytest.param(1, 23_355, 23_473, 0, 1, id="fresh-worker"),
        pytest.param(2, 23_557, 23_473, 202, 2, id="pre-fit-with-pool"),
        pytest.param(2, 23_557, 23_473, 0, 2, id="pre-fit-rounding-only"),
    ],
)
def test_live_clamp_reports_raw_free_memory(
    fake_torch, budget, grant_mb, free_mb, pool_mb, expected
):
    """The budget includes our reusable pool. The reported device reading
    excludes it, even when a memory-blind grant needs no clamp."""
    fake_torch.free = free_mb * MIB
    fake_torch.reserved = pool_mb * MIB
    live = packing.clamp_to_live_memory(budget, grant_mb)
    assert live.units == expected
    assert (live.free_mb, live.free_source) == (free_mb, "torch")
    if expected == budget:
        assert live.clamped is None
    else:
        assert live.clamped == {
            "from_units": budget,
            "to_units": expected,
            "free_mb": free_mb,
        }


def test_the_clamp_credits_the_pool_this_batch_would_reuse(fake_torch):
    """The free reading excludes the pool this process holds,
    and a batch spends that pool without asking the device for a page. Not
    the host's own credit (`reserved_now - reserved_at_load - grants`), but the
    bytes this batch can spend in place.
    """
    fake_torch.free = 250 * MIB
    fake_torch.reserved = 800 * MIB
    fake_torch.allocated = 50 * MIB
    assert memory.releasable_pool_mb() == 750
    live = packing.clamp_to_live_memory(64, 1000)
    assert (live.units, live.clamped) == (64, None), "250 free + 750 of our own"
    assert live.free_mb == 250, "the reading reported is still the device's"

    past = packing.clamp_to_live_memory(64, 2000)
    assert past.units == 32, "1000 of 2000, not 250"
    assert past.clamped == {"from_units": 64, "to_units": 32, "free_mb": 250}

    fake_torch.allocated = fake_torch.reserved
    assert memory.releasable_pool_mb() == 0, "a fully-used pool releases nothing"
    assert packing.clamp_to_live_memory(64, 1000).units == 16


def test_pre_fit_rounding_boundary(fake_torch):
    """Flooring 2 units on a 24 GiB GPU used to stall the ramp at one.
    Round-half-up keeps both until an uncredited gap exceeds a quarter."""
    grant_mb = 23_557
    assert int(2 * 23_473 / grant_mb) == 1
    assert int(2 * 23_473 / grant_mb + 0.5) == 2
    assert grant_mb - 17_668 == 5_889
    fake_torch.free = 17_668 * MIB
    assert packing.clamp_to_live_memory(2, grant_mb).units == 2
    fake_torch.free = 17_667 * MIB
    assert packing.clamp_to_live_memory(2, grant_mb).units == 1


def test_a_part_of_the_headroom_pre_fit_grant_clamps_only_below_itself(fake_torch):
    """With a neighbour on the GPU a pre-fit grant is a part of the headroom:
    7 666 of 15 333 MiB, the neighbour holding 3 833 of the rest. The
    neighbour spending its own reservation leaves 11 500 free, above this
    grant, so the batch keeps its budget; the clamp shrinks it once the device
    cannot supply the grant itself.
    """
    fake_torch.reserved = 0
    fake_torch.allocated = 0
    fake_torch.free = 15_333 * MIB
    assert packing.clamp_to_live_memory(8, 7_666).clamped is None
    fake_torch.free = (15_333 - 3_833) * MIB
    assert packing.clamp_to_live_memory(8, 7_666).clamped is None
    fake_torch.free = 3_833 * MIB
    assert packing.clamp_to_live_memory(8, 7_666).units == 4

    # An 8 GiB card, 3 817 MiB of headroom: the second model is granted the
    # 1 257 left for 3 units. The first one spending its 2 560 does not clamp
    # it. Its next grant is the same 1 257 with a 960 MiB pool inside it, so
    # neither the clamp nor the pool release fires.
    fake_torch.free = (3_817 - 2_560) * MIB
    assert packing.clamp_to_live_memory(3, 1_257).clamped is None
    fake_torch.free = (3_817 - 2_560 - 960) * MIB
    fake_torch.reserved = 960 * MIB
    assert packing.clamp_to_live_memory(3, 1_257).clamped is None
    for _ in range(packing.SHRINK_WINDOWS + 1):
        assert packing.maybe_shrink(1_257) is False
    assert fake_torch.empty_cache_calls == 0


def test_a_cpu_priced_worker_credits_nothing(monkeypatch):
    """The credit is device pool, and a RAM-priced worker has none: its "pool"
    is `(VmHWM, VmRSS)`, whose difference is memory already back in the free
    reading. Credited, 16 GiB of lifetime high-water would suppress the clamp
    entirely; uncredited, 4 000 MiB of free RAM against an 8 000 MiB grant
    halves the budget, which is the honest answer.
    """
    ram = FakeRam(total_mb=64_000, available_mb=4_000, rss_mb=20_000)
    with cpu_host(ram):
        ram.release(16_000)
        assert (ram.peak_mb, ram.rss_mb) == (20_000, 4_000)
        assert memory.free_total_mb()[0] == 20_000, "the released pages are back"
        assert memory.releasable_pool_mb() is None, "no second currency here"

        ram.available_mb = 4_000
        live = packing.clamp_to_live_memory(8, 8_000)
        assert live.units == 4, "4000/8000 of 8, with nothing to credit"
        assert live.free_source == "ram"


def test_a_cpu_priced_worker_keeps_the_ram_reserve_free(tmp_path, monkeypatch):
    """Free RAM counts only above the reserve the grant carries, so a batch
    cannot take the memory the orchestrator left for the rest of the machine.
    A 128 GiB Linux host with 27 605 MiB available, 6 000 of it reclaimable
    slab (half counts), and a 12 864 MiB reserve has 11 741 MiB to spend.
    """
    monkeypatch.setattr(sys, "platform", "linux")
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("SReclaimable:    6144000 kB\n")
    ram = FakeRam(total_mb=128_649, available_mb=27_605, rss_mb=1_200)
    with cpu_host(ram, meminfo=str(meminfo)):
        live = packing.clamp_to_live_memory(265, 12_607, ram_reserve_mb=12_864)
        assert live.units == 247, "11 741 / 12 607 of 265"
        assert live.clamped == {"from_units": 265, "to_units": 247, "free_mb": 24_605}
        assert (live.free_mb, live.free_source) == (24_605, "ram")
        # A grant sized without the reserve, against all that reads available.
        assert packing.clamp_to_live_memory(768, 36_538, 12_864).units == 247
        assert packing.clamp_to_live_memory(768, 36_538).units == 517, "no reserve"

        ram.available_mb = 3_000 + 12_864 + 12_607
        assert packing.clamp_to_live_memory(265, 12_607, 12_864).clamped is None
        ram.available_mb = 3_000 + 12_000
        floor = packing.clamp_to_live_memory(265, 12_607, 12_864)
        assert floor.units == 1, "nothing above the reserve: one unit"


def test_a_window_runs_under_the_reserve_its_grant_carries():
    """The grant's `ram_reserve_mb` reaches every batch's clamp, and the batch
    reports the resident set it left."""
    ram = FakeRam(total_mb=64_000, available_mb=6_000, rss_mb=1_000)
    with cpu_host(ram):
        model = Recorder()
        payload = run_items(model, 8, mb=8_000, ram_reserve_mb=2_000)
    assert [len(batch) for batch in model.batches] == [4, 4], "4 000 / 8 000 of 8"
    for measurement in payload["measurements"]:
        assert measurement["clamped"]["to_units"] == 4
        assert measurement["rss_after_mb"] == 1_000


@pytest.mark.parametrize(
    "kept_mb, still_held_mb, expected",
    [
        (2_000, 2_000, 8),  # Reused by the next batch: 6 000 + 2 000 of 8 000.
        (4_000, 4_000, 6),  # Only the 3 000 fixed part: (4 000 + 3 000 - 3 000) / 5 000.
        (2_000, 0, 8),  # Released again: the free reading has it back.
        (0, 0, 8),
    ],
)
def test_a_cpu_window_reuses_the_fixed_part_its_first_batch_kept(
    kept_mb, still_held_mb, expected
):
    """The grant prices the 3 000 MiB fixed part once. RAM a batch keeps
    resident leaves the free reading, and the next batch of this window
    reuses it up to that part instead of allocating it again, as a GPU
    worker's held allocation does."""
    ram = FakeRam(total_mb=64_000, available_mb=10_000, rss_mb=1_000)

    def keep(_):
        if len(model.batches) == 1:
            ram.grow(kept_mb)
            ram.release(kept_mb - still_held_mb)

    model = Recorder(on_batch=keep)
    with cpu_host(ram):
        payload = run_items(
            model, 16, unit_budget=8, mb=8_000, fixed_mb=3_000, ram_reserve_mb=2_000
        )
    assert [len(batch) for batch in model.batches[:2]] == [8, expected]
    assert ("clamped" in payload["measurements"][1]) is (expected < 8)


@pytest.mark.parametrize(
    "commit_mb, expected",
    [(6_000, 8), (5_624, 4), (5_500, 4), (5_000, 1), (2_000, 1)],
)
def test_windows_commit_drop_leaves_room_for_fixed_host_cost(
    fake_torch, monkeypatch, commit_mb, expected
):
    """The first batch needs 3,000 MiB before its 125 MiB per item."""
    fake_torch.free = 8_000 * MIB
    status = memory._MemoryStatusEx(
        ullAvailPhys=12_000 * MIB, ullAvailPageFile=commit_mb * MIB
    )
    ram = SimpleNamespace(total=64_000 * MIB, available=12_000 * MIB)
    monkeypatch.setattr(memory, "_virtual_memory", lambda: ram)
    monkeypatch.setattr(memory, "_windows_memory_status", lambda: status)
    monkeypatch.setattr(memory, "mac_available_bytes", lambda: None)
    monkeypatch.setattr(memory, "_reclaimable_slab_bytes", lambda: 0)
    monkeypatch.setattr(memory, "cgroup_limit_used_bytes", lambda root: (None, None))
    monkeypatch.setattr(memory, "ram_pool_mb", lambda: (None, 1_000))
    model = Recorder()
    payload = run_items(
        model, 8, unit_budget=8, ram_mb=4_000, ram_fixed_mb=3_000, ram_reserve_mb=2_000
    )
    assert [len(batch) for batch in model.batches] == [expected] * (8 // expected)
    if expected < 8:
        assert payload["measurements"][0]["clamped"] == {
            "from_units": 8,
            "to_units": expected,
            "free_mb": commit_mb,
            "reason": "host_ram",
        }


@pytest.mark.parametrize(
    "free_mb, expected",
    [(8_000, 8), (2_400, 4), (2_000, 2), (1_600, 2), (800, 1), (0, 1)],
)
def test_a_gpu_worker_uses_an_eighth_of_free_ram_at_the_reserve(
    fake_torch, monkeypatch, free_mb, expected
):
    """A 100 MiB item on a host with a 2 000 MiB reserve: the budget falls
    with free RAM instead of dropping to one item at the reserve."""
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (free_mb, 64_000))
    live = packing.clamp_to_live_memory(
        8, None, ram_reserve_mb=2_000, ram_grant_mb=800
    )
    assert live.units == expected


def test_a_gpu_worker_keeps_the_ram_reserve_free(fake_torch):
    """A GPU worker's grant books host RAM too. Its batch is scaled by free
    RAM above the reserve against that booking, and runs at the smaller of
    this and the device's own budget. The reserve is not taken from the
    device's free reading.
    """
    fake_torch.free = 8_000 * MIB
    host = {"free_mb": 20_000}
    with mock.patch.object(
        memory, "ram_free_total_mb", side_effect=lambda: (host["free_mb"], 64_000)
    ):
        roomy = packing.clamp_to_live_memory(64, 1_000, 6_000, 14_000)
        assert (roomy.units, roomy.clamped) == (64, None), "14 000 above the reserve"

        host["free_mb"] = 13_000
        live = packing.clamp_to_live_memory(64, 1_000, 6_000, 14_000)
        assert live.units == 32, "7 000 / 14 000 of 64"
        assert live.clamped == {
            "from_units": 64,
            "to_units": 32,
            "free_mb": 13_000,
            "reason": "host_ram",
        }
        assert (live.free_mb, live.free_source) == (8_000, "torch")

        # The device is the tighter of the two: its own clamp is reported.
        fake_torch.free = 250 * MIB
        device = packing.clamp_to_live_memory(64, 1_000, 6_000, 14_000)
        assert device.clamped == {"from_units": 64, "to_units": 16, "free_mb": 250}
        # No booking, no host reading; an unreadable host changes nothing.
        fake_torch.free = 8_000 * MIB
        host["free_mb"] = 0
        assert packing.clamp_to_live_memory(64, 1_000, 6_000).units == 64
        host["free_mb"] = None
        assert packing.clamp_to_live_memory(64, 1_000, 6_000, 14_000).units == 64

        host["free_mb"] = 13_000
        model = Recorder()
        packing.run_window(
            model,
            items(8),
            grant(unit_budget=8, ram_mb=14_000, ram_reserve_mb=6_000),
        )
        assert [len(batch) for batch in model.batches] == [4, 4]


@pytest.mark.parametrize(
    "after_mb, current_mb, free_mb, expected",
    [
        (5_000, 5_000, 6_000, 8),  # Only our 4,000 MiB growth took free RAM.
        (5_000, 5_000, 4_000, 6),  # Another process took 2,000 MiB too.
        (5_000, 3_000, 4_000, 4),  # Only 2,000 MiB of that growth remains.
        (3_000, 5_000, 4_000, 4),  # Ignore growth between batches.
        (5_000, None, 4_000, 2),  # No fresh RSS, no credit.
        (1_000, 1_000, 4_000, 2),  # Entire drop is external.
        (5_000, 5_000, 2_000, 1),  # Reserve takes priority.
        (5_000, 5_000, 1_000, 1),
    ],
)
def test_gpu_host_clamp_credits_only_retained_window_growth(
    fake_torch, monkeypatch, after_mb, current_mb, free_mb, expected
):
    """The booking already excluded earlier resident growth. As in the
    ledger, reuse of this window's growth is estimated. This model returns
    small outputs; RSS alone cannot distinguish large live outputs from
    reusable buffers.
    """
    host = {"free": 10_000, "rss": 1_000}
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (host["free"], 64_000))
    monkeypatch.setattr(memory, "_rss_bytes", lambda: host["rss"] * MIB)
    monkeypatch.setattr(
        memory,
        "ram_pool_mb",
        lambda: (None, 1_000 if host["free"] == 10_000 else current_mb),
    )

    def retain(_):
        host.update(free=free_mb, rss=after_mb)

    model = Recorder(on_batch=retain)
    payload = run_items(model, 16, unit_budget=8, ram_mb=8_000, ram_reserve_mb=2_000)
    assert [len(batch) for batch in model.batches[:2]] == [8, expected]
    second = payload["measurements"][1]
    if expected == 8:
        assert "clamped" not in second
    else:
        assert second["clamped"] == {
            "from_units": 8,
            "to_units": expected,
            "free_mb": free_mb,
            "reason": "host_ram",
        }


@pytest.mark.parametrize(
    "held_mb, shortfall_mb, expected",
    [
        (0, 0, 8),  # 4 000 free above the reserve against 4 000 booked.
        (0, 1_000, 6),  # Returned since the grant's reading: found free again.
        (1_000, 1_000, 8),  # Regrown in this window and held again.
    ],
)
def test_the_host_clamp_charges_heap_returned_after_the_grant_was_priced(
    fake_torch, monkeypatch, held_mb, shortfall_mb, expected
):
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (6_000, 64_000))
    live = packing.clamp_to_live_memory(
        8, None, ram_reserve_mb=2_000, ram_grant_mb=4_000,
        ram_held_mb=held_mb, ram_shortfall_mb=shortfall_mb,
    )
    assert live.units == expected


@pytest.mark.parametrize(
    "free_mb, held_mb, shortfall_mb, expected",
    [
        (6_000, 0, 1_000, 8),  # 4 000 above the reserve covers the 1 000.
        (2_500, 0, 1_000, 1),  # 500: the returned heap is not free again.
        (2_500, 1_000, 1_000, 8),  # Regrown in this window: repaid.
        (2_500, 600, 1_000, 8),  # 500 free plus 600 regrown.
        (2_200, 600, 1_000, 1),  # 200 free plus 600 regrown.
        (2_000, 1_000, 1_000, 1),  # At the reserve, regrowth earns nothing.
    ],
)
def test_held_growth_that_covers_the_booking_still_owes_the_heap_returned(
    fake_torch, monkeypatch, free_mb, held_mb, shortfall_mb, expected
):
    """Held growth can cover a whole booking (`ram_mb` 0, reserve sent).
    Heap returned after the grant's reading must still be found free above
    the reserve; the booking says nothing per unit, so a batch that cannot
    find it runs at one."""
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (free_mb, 64_000))
    live = packing.clamp_to_live_memory(
        8, None, ram_reserve_mb=2_000, ram_grant_mb=0,
        ram_held_mb=held_mb, ram_shortfall_mb=shortfall_mb,
    )
    assert live.units == expected
    if expected < 8:
        assert live.clamped["reason"] == packing.HOST_RAM_REASON


def test_a_covered_booking_with_nothing_returned_reads_no_host_ram(
    fake_torch, monkeypatch
):
    """With nothing returned, the held growth covers the batch: no host
    reading is taken, as for a grant with no booking."""
    reads = []
    monkeypatch.setattr(
        memory, "ram_free_total_mb", lambda: reads.append(1) or (0, 64_000)
    )
    live = packing.clamp_to_live_memory(8, None, 2_000, 0, ram_shortfall_mb=0)
    assert (live.units, live.clamped, reads) == (8, None, [])


@pytest.mark.parametrize(
    "free_mb, held_mb, expected",
    [
        # 500 above the reserve, 3 000 regrown of the 2 000 booked plus the
        # 1 000 returned: all repaid. Capping the credit at the booking left
        # 500 + 2 000 - 1 000 = 1 500 of 2 000, six units.
        (2_500, 3_000, 8),
        # Regrowth past booking plus returned heap earns nothing more.
        (2_500, 4_000, 8),
        # Part repaid: 275 (an eighth of free RAM) + 2 000 of 3 000.
        (2_200, 2_000, 5),
    ],
)
def test_regrowth_repays_returned_heap_beside_the_booking(
    fake_torch, monkeypatch, free_mb, held_mb, expected
):
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (free_mb, 64_000))
    live = packing.clamp_to_live_memory(
        8, None, ram_reserve_mb=2_000, ram_grant_mb=2_000,
        ram_held_mb=held_mb, ram_shortfall_mb=1_000,
    )
    assert live.units == expected


@pytest.mark.parametrize(
    "options, expected",
    [
        # Held growth covers the booking; 1 000 MiB returned since, 500 free
        # above the reserve.
        ({"ram_reserve_mb": 2_000, "heap_trimmed_mb": 1_000}, [1] * 8),
        # Nothing returned: the held growth covers the window.
        ({"ram_reserve_mb": 2_000, "heap_trimmed_mb": 0}, [8]),
        # No booking (unpriced, or an orchestrator that sends no reserve
        # when held growth covers it): the returned heap is not counted.
        ({"heap_trimmed_mb": 1_000}, [8]),
    ],
)
def test_a_window_owes_returned_heap_even_when_held_growth_covers_its_booking(
    fake_torch, monkeypatch, options, expected
):
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (2_500, 64_000))
    monkeypatch.setattr(memory, "ram_pool_mb", lambda: (None, 1_000))
    model = Recorder()
    payload = run_items(model, 8, ram_mb=0, **options)
    assert [len(batch) for batch in model.batches] == expected
    first = payload["measurements"][0]
    if expected[0] < 8:
        assert first["clamped"]["reason"] == "host_ram"
    else:
        assert "clamped" not in first


def test_a_window_regrowing_returned_heap_is_credited_beyond_its_booking(
    fake_torch, monkeypatch
):
    """2 000 MiB booked and 1 000 returned since the grant's reading: the
    first batch of four finds 3 500 above the reserve and regrows 3 000 of
    it. The second is credited all 3 000, not only the 2 000 booked."""
    host = {"free": 5_500, "rss": 1_000}
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (host["free"], 64_000))
    monkeypatch.setattr(memory, "_rss_bytes", lambda: host["rss"] * MIB)
    monkeypatch.setattr(memory, "ram_pool_mb", lambda: (None, host["rss"]))

    def regrow(_):
        host.update(free=2_500, rss=4_000)

    model = Recorder(on_batch=regrow)
    payload = run_items(
        model, 8, unit_budget=4, ram_mb=2_000, ram_reserve_mb=2_000,
        heap_trimmed_mb=1_000,
    )
    assert [len(batch) for batch in model.batches] == [4, 4]
    assert all("clamped" not in m for m in payload["measurements"])


def test_an_apu_keeps_the_ram_reserve_in_its_ram_term(tmp_path, monkeypatch):
    """An APU's reading is free VRAM plus the smaller of unclaimed GTT and
    free RAM. The grant's RAM reserve comes off the RAM term only: it bites
    when RAM is short, withholds nothing when GTT is, and never takes free
    VRAM."""
    bdf = "0000:03:00.0"
    root = pci_root(tmp_path, {bdf: (512 * MIB, 256 * MIB)})
    with rocm_host(tmp_path, monkeypatch, pci=root):
        write_gtt(root, bdf, 64 * 1024 * MIB, 4 * 1024 * MIB)
        with unified(ram_available_mb=8_000):
            ram_short = packing.clamp_to_live_memory(64, 4_000, 6_000)
        with unified(ram_available_mb=4_000):
            below_reserve = packing.clamp_to_live_memory(64, 4_000, 6_000)
        write_gtt(root, bdf, 64 * 1024 * MIB, 62 * 1024 * MIB)
        with unified(ram_available_mb=100 * 1024):
            gtt_short = packing.clamp_to_live_memory(64, 4_000, 6_000)
            window = run_items(Recorder(), 1)
    assert ram_short.clamped == {
        "from_units": 64,
        "to_units": 36,
        "free_mb": 256 + 8_000,
    }, "256 + 2 000 above the reserve, of 4 000"
    assert below_reserve.units == 4, "the 256 of free VRAM, of 4 000"
    assert gtt_short.clamped == {
        "from_units": 64,
        "to_units": 37,
        "free_mb": 256 + 2 * 1024,
    }, "all of it, of 4 000"
    assert gtt_short.gtt_mb == (2 * 1024, 100 * 1024)
    batch = window["measurements"][0]
    assert (batch["gtt_free_mb"], batch["ram_available_mb"]) == gtt_short.gtt_mb


def test_an_mps_worker_credits_the_metal_pool():
    """The Metal arm of the same credit: `driver_allocated -
    current_allocated`, 200 MiB of a 1 200 MiB driver pool."""
    with mps_host(available_mb=8_000) as mps:
        mps.allocate(1_000, driver_mb=1_200)
        assert memory.releasable_pool_mb() == 200
        free_mb, _, source = memory.free_total_mb()
        assert (free_mb, source) == (8_000, "mps")
        assert packing.clamp_to_live_memory(4, 8_100).units == 4, "8200 spendable"
        assert packing.clamp_to_live_memory(4, 20_000).units == 2, "8200/20000"


def test_an_mps_worker_keeps_the_ram_reserve_free():
    """On unified memory the reserve is kept in RAM: an MPS reading spends
    Metal's ceiling or the RAM above the reserve, whichever is less."""
    with mps_host(available_mb=8_000) as mps:
        mps.allocate(1_000, driver_mb=1_200)
        live = packing.clamp_to_live_memory(4, 8_100, ram_reserve_mb=2_000)
        assert live.units == 3, "6 000 above the reserve plus 200 of pool"
    with mps_host(available_mb=120 * 1024):
        live = packing.clamp_to_live_memory(8, 128 * 1024, ram_reserve_mb=13_107)
        assert live.units == 6, "the 96 GiB ceiling binds, not the reserve"
    with mps_host(available_mb=1_000) as mps:
        mps.allocate(1_000, driver_mb=5_000)
        live = packing.clamp_to_live_memory(8, 8_000, ram_reserve_mb=2_000)
        assert live.units == 3, "4 000 of pool less the 1 000 below the reserve"
        live = packing.clamp_to_live_memory(
            8, 8_000, ram_reserve_mb=2_000, keep_pool=True
        )
        assert live.units == 4, "kept: the 4 000 of pool"


def test_an_mps_clamp_keeps_the_pool_only_where_the_grant_did():
    """The grants the ledger issues with no RAM available and 13 287 MiB of
    pool, 180 above the 13 107 MiB reserve
    (`only_at_warning_a_grant_below_the_reserve_keeps_the_pool`): at warning
    64 units on 740 MiB, which keep the pool, and the clamp keeps it whole;
    at normal pressure and while paging 8 units on 180 MiB, and the clamp
    takes the deficit off the pool as well, leaving the 180 MiB."""
    with mps_host(available_mb=0) as mps:
        mps.allocate(0, driver_mb=13_107 + 180)
        for (units, mb, keep_pool), expected in [
            ((64, 740, True), 64),
            ((8, 180, False), 8),
            # The warning grant if the pool were not kept: the deficit cuts it.
            ((64, 740, False), 8),
        ]:
            live = packing.clamp_to_live_memory(
                units, mb, ram_reserve_mb=13_107, fixed_mb=100, keep_pool=keep_pool
            )
            assert live.units == expected, (units, mb, keep_pool)
    # The grant's own `keep_pool` reaches the clamp; absent reads as false.
    # The pool, far above these grants, is not released between the windows.
    for keep_pool, first in [(True, 64), (None, 8)]:
        wire = grant(unit_budget=64, mb=740, fixed_mb=100, ram_reserve_mb=13_107)
        if keep_pool is not None:
            wire["keep_pool"] = keep_pool
        with mps_host(available_mb=0) as mps, mock.patch.object(
            packing, "maybe_shrink", return_value=False
        ):
            mps.allocate(0, driver_mb=13_107 + 180)
            model = Recorder()
            packing.run_window(model, items(64), wire)
        assert len(model.batches[0]) == first, keep_pool


@contextmanager
def paging_mps(allocated_mb, driver_mb, used_gib):
    """Swap out 5 s into a 90 s batch and again during the idle gap at 300 s."""
    clock = [0.0]

    def counters():
        swapouts = 500 + 100 * (clock[0] >= 5) + 100 * (clock[0] >= 300)
        ram, used = 128 * 1024 * MIB, used_gib * 1024 * MIB
        return (ram, 0, 0, used, memory.MAC_PRESSURE_WARNING, swapouts, 0)

    def advance(_):
        clock[0] += 90

    mps = FakeMpsAllocator()
    mps.allocate(allocated_mb, driver_mb=driver_mb)
    with (
        isolated(fake_mps_torch_module(mps)),
        mock.patch.object(memory, "_mac_memory_counters", side_effect=counters),
        mock.patch("time.monotonic", side_effect=lambda: 1000.0 + clock[0]),
        mock.patch.dict(memory._swapouts, NO_SWAPOUTS_SEEN),
    ):
        yield Recorder(on_batch=advance), clock


def test_a_kept_pool_is_kept_only_until_macos_pages():
    """Swap-outs cut the second batch to the 180 MiB above the reserve.
    No further paging occurs during that batch, so the third keeps the pool."""
    with (
        paging_mps(0, 13_107 + 180, used_gib=128) as (model, _),
        mock.patch.object(packing, "maybe_shrink", return_value=False),
    ):
        payload = run_items(
            model, 128, unit_budget=64, mb=740, fixed_mb=100,
            ram_reserve_mb=13_107, keep_pool=True,
        )
        memory.count_paging_from_last_reading(False)
    first, cut, after = payload["measurements"]
    assert (first["items"], cut["items"], after["items"]) == (64, 8, 56)
    assert cut["clamped"] == {"from_units": 64, "to_units": 8, "free_mb": 0}


def test_the_mps_clamp_log_says_how_far_ram_is_below_the_reserve(caplog):
    """With RAM 1 000 MiB below a 2 000 MiB reserve and 200 MiB of pool,
    nothing is left to spend: the log states the shortfall and a remainder
    of 0, never a negative figure."""
    with mps_host(available_mb=1_000) as mps:
        mps.allocate(1_000, driver_mb=1_200)
        with caplog.at_level(logging.INFO, logger="inferio_worker.packing"):
            live = packing.clamp_to_live_memory(8, 8_000, ram_reserve_mb=2_000)
    assert live.units == 1
    (message,) = [
        record.getMessage()
        for record in caplog.records
        if record.name == "inferio_worker.packing"
    ]
    # (shortfall, reserve, pool, left, grant, from, to)
    figures = [int(figure) for figure in re.findall(r"-?\d+", message)]
    assert figures == [1_000, 2_000, 200, 0, 8_000, 8, 1], message


def test_paging_during_a_long_batch_cuts_the_next_one():
    """Only paging since the previous sizing decision counts. Ignore swap-outs
    in the idle gap once the worker clears the reading after the reply."""
    with paging_mps(1000, 3000, used_gib=88) as (model, clock):
        payload = run_items(model, 16, unit_budget=8, mb=4000)
        memory.count_paging_from_last_reading(False)
        clock[0] = 400
        next_window = run_items(model, 8, mb=4000)
    first, cut, after = payload["measurements"]
    assert (first["items"], cut["items"], after["items"]) == (8, 4, 4)
    assert cut["free_mb"] == 0
    assert cut["clamped"] == {"from_units": 8, "to_units": 4, "free_mb": 0}
    assert after["free_mb"] == 40 * 1024 and "clamped" not in after
    assert next_window["measurements"][0]["free_mb"] == 40 * 1024


def test_a_rocm_worker_uses_the_cuda_arm_of_the_credit(fake_rocm_torch):
    """HIP is `torch.cuda` under another name, so ROCm needs no arm of its own
    — the same `reserved - allocated` answers."""
    fake_rocm_torch.free = 400 * MIB
    fake_rocm_torch.reserved = 100 * MIB
    fake_rocm_torch.allocated = 0
    assert memory.releasable_pool_mb() == 100
    assert packing.clamp_to_live_memory(64, 1_000).units == 32


def test_a_worker_with_no_device_credits_nothing():
    """No torch at all: no pool to read, and the clamp treats that as 0."""
    with isolated(None):
        assert memory.releasable_pool_mb() is None


def test_the_worker_credit_is_not_the_pool_the_ledger_credited(fake_torch):
    """The two credits are different numbers and the docstring must not claim
    otherwise. `free_pool_mb` is `reserved_now - reserved_at_load - grants`;
    the worker credits `reserved_now - allocated_now`, the bytes it can spend
    in place. They agree only when `allocated_now == reserved_at_load` with no
    grant outstanding.
    """
    reserved_now, reserved_at_load, allocated_now, grants = 2_000, 1_800, 1_500, 0
    fake_torch.reserved = reserved_now * MIB
    fake_torch.allocated = allocated_now * MIB
    ledger_credit = reserved_now - reserved_at_load - grants
    assert (memory.releasable_pool_mb(), ledger_credit) == (500, 200)

    # The other direction: live allocation grew past the load frame, so the
    # worker credits *less* than the grant carries and a gap survives.
    reserved_now, reserved_at_load, allocated_now = 2_000, 500, 1_900
    fake_torch.reserved = reserved_now * MIB
    fake_torch.allocated = allocated_now * MIB
    assert memory.releasable_pool_mb() == 100
    assert reserved_now - reserved_at_load - grants == 1_500


def test_rounding_to_nearest_overspends_under_half_a_unit(fake_torch):
    """The bound: the shrunk budget never exceeds the proportional share by
    half a unit, so the over-spend is under `0.5 x slope` MiB — 4.1 MiB for
    docTR's 8.155, 191 MiB for florence2's 382.5, the largest shipped profile.
    The one-unit floor already on this function over-spends by up to a whole
    unit.
    """
    fake_torch.reserved = 0
    fake_torch.allocated = 0
    grant_mb = 1_000
    worst = 0.0
    for budget in (1, 2, 3, 4, 8, 16, 64, 128):
        for free_mb in range(0, grant_mb + 1, 7):
            fake_torch.free = free_mb * MIB
            units = packing.clamp_to_live_memory(budget, grant_mb).units
            proportional = budget * free_mb / grant_mb
            assert units <= budget, "shrink-only"
            if units > 1:
                assert units - proportional <= 0.5, (budget, free_mb, units)
                worst = max(worst, units - proportional)
            else:
                assert units - proportional <= 1.0, "the floor's own over-spend"
    assert worst == 0.5, "reached exactly, at the half-unit tie"
    assert round(0.5 * 382.5) == 191, "florence2 MiB/unit, the worst class"


@pytest.mark.parametrize("free_mb", [1, 100, 600, 999])
def test_one_unit_grant_never_clamps(fake_torch, free_mb):
    fake_torch.free = free_mb * MIB
    live = packing.clamp_to_live_memory(1, 1_000)
    assert (live.units, live.clamped, live.free_mb) == (1, None, free_mb)


def test_the_one_unit_floor_binds_below_half_a_unit_and_lets_go(fake_torch):
    """With nearest rounding the floor binds only under `0.5 / budget` of the
    grant — a quarter of it at 2 units, 0.8 % at 64. It latches nothing: the
    next call with the memory back is unclamped.
    """
    fake_torch.reserved = 0
    fake_torch.allocated = 0
    fake_torch.free = 240 * MIB
    floored = packing.clamp_to_live_memory(2, 1_000)
    assert (floored.units, floored.clamped["to_units"]) == (1, 1)
    fake_torch.free = 7 * MIB
    assert packing.clamp_to_live_memory(64, 1_000).units == 1, "0.7 % of the grant"
    fake_torch.free = 8 * MIB
    assert packing.clamp_to_live_memory(64, 1_000).units == 1, "0.8 %, still 1"

    fake_torch.free = 1_000 * MIB
    assert packing.clamp_to_live_memory(64, 1_000).clamped is None


def test_the_pool_is_credited_exactly_once(fake_torch, caplog):
    """One credit, not two: 400 free with a 100 MiB pool is 32 of 64 units,
    while crediting the same pool twice says 38, and the log line names 100 of
    pool rather than 200.
    """
    fake_torch.free = 400 * MIB
    fake_torch.reserved = 100 * MIB
    fake_torch.allocated = 0
    with caplog.at_level(logging.INFO):
        live = packing.clamp_to_live_memory(64, 1_000)
    assert live.units == 32, "one credit; two would be 38"
    assert "(400 free plus 100 of releasable pool)" in caplog.text
    assert live.free_mb == 400, "the reported reading stays the raw one"


def test_the_clamp_scales_only_the_part_of_the_grant_that_is_per_unit(fake_torch):
    """A 2112 MiB grant for 16 units of which 800 is fixed is 82 MiB a unit.
    With 1500 spendable, 8 units fit (800 + 8 x 82 = 1456); the plain ratio
    1500/2112 of 16 is 11, which needs 1702.
    """
    fake_torch.reserved = 0
    fake_torch.allocated = 0
    fake_torch.free = 1_500 * MIB
    assert packing.clamp_to_live_memory(16, 2_112).units == 11
    live = packing.clamp_to_live_memory(16, 2_112, fixed_mb=800)
    assert (live.units, live.clamped["to_units"]) == (9, 9), "700/1312 of 16, rounded"
    fake_torch.free = 700 * MIB
    assert packing.clamp_to_live_memory(16, 2_112, fixed_mb=800).units == 1
    assert packing.clamp_to_live_memory(16, 800, fixed_mb=800).units == 1
    fake_torch.free = 2_112 * MIB
    assert packing.clamp_to_live_memory(16, 2_112, fixed_mb=800).clamped is None

    fake_torch.free = 1_500 * MIB
    model = Recorder()
    run_items(model, 16, mb=2_112, fixed_mb=800)
    assert [len(batch) for batch in model.batches] == [9, 7]


def test_the_fixed_part_the_worker_already_holds_is_not_needed_again(
    fake_torch, monkeypatch
):
    """The first batch left 800 MiB allocated over the 300 at load, so a 2112
    MiB grant with 800 fixed needs 1312 more. The pool is 2000 with 1100
    allocated: 900 releasable, and 412 free makes the 1312.
    """
    monkeypatch.setattr(memory, "_allocated_at_load_mb", 300)
    fake_torch.reserved = 2_000 * MIB
    fake_torch.allocated = 1_100 * MIB
    fake_torch.free = 412 * MIB
    assert memory.held_since_load_mb() == 800
    assert packing.clamp_to_live_memory(16, 2_112, fixed_mb=800).clamped is None
    # No more than the fixed part counts as held: 1312 of 2900.
    assert packing.clamp_to_live_memory(16, 3_000, fixed_mb=100).units == 7
    fake_torch.free = 0
    live = packing.clamp_to_live_memory(16, 2_112, fixed_mb=800)
    assert live.units == 11, "900 of the 1312 the units need"
    monkeypatch.setattr(memory, "_allocated_at_load_mb", None)
    assert memory.held_since_load_mb() == 0

    # A RAM-priced worker's resident growth is already out of its fixed part.
    with cpu_host(FakeRam(total_mb=64_000, available_mb=6_000, rss_mb=1_100)):
        monkeypatch.setattr(memory, "_allocated_at_load_mb", 300)
        assert memory.pool_stats_mb()[1] == 1_100
        assert memory.held_since_load_mb() == 0


def test_the_clamp_is_a_no_op_without_torch():
    """No CUDA, no NVML: nothing readable, so the budget stands and the OOM
    backstop covers the case."""
    live = packing.clamp_to_live_memory(64, 1000)
    assert live.units == 64
    assert (live.free_mb, live.free_source, live.clamped) == (None, None, None)


def test_every_measurement_carries_the_pre_batch_free_reading(fake_torch):
    """The wire half: the clamp's reading rides every measurement, so
    `external_mb` refreshes at response cadence."""
    fake_torch.free = 7000 * MIB
    payload = run_items(Recorder(), 6, unit_budget=2)
    assert len(payload["measurements"]) == 3
    for measurement in payload["measurements"]:
        assert measurement["free_mb"] == 7000
        assert measurement["free_source"] == "torch"
        assert "clamped" not in measurement

    fake_torch.free = 100 * MIB
    first = run_items(Recorder(), 4, unit_budget=8, mb=1000)["measurements"][0]
    assert first["clamped"] == {"from_units": 8, "to_units": 1, "free_mb": 100}
    assert first["free_mb"] == 100

    # The failure paths carry it too: a batch that died is exactly when the
    # orchestrator wants to know what the GPU looked like going in.
    fake_torch.free = 512 * MIB
    for model in (Recorder(raises=ValueError("boom")), Recorder(wrong_count=True)):
        assert failed_window(model, 2).measurements[0]["free_mb"] == 512


def test_the_clamp_shrinks_the_batches_actually_run(fake_torch):
    """And the grantless path takes no clamp reading at all — there is no
    grant to clamp against — so it reports none rather than a post-batch
    reading under a pre-batch name."""
    fake_torch.free = 100 * MIB
    model = Recorder()
    payload = run_items(model, 8, mb=1000)
    assert [len(batch) for batch in model.batches] == [1] * 8
    assert payload["outputs"] == list(range(8))

    grantless = memory.finish_batch(memory.begin_batch(), items=3)
    assert "free_mb" not in grantless["measurements"][0]
    assert grantless["memory"]["free_mb"] is not None, "the sample carries one"


# --- Running a window ---


@pytest.mark.parametrize("device", ["cuda", "mps"])
def test_an_input_over_the_budget_runs_alone(request, device):
    """Its price is an estimate. Nothing refuses it before the model runs."""
    if device == "cuda":
        request.getfixturevalue("fake_torch")
    host = mps_host(available_mb=8_000) if device == "mps" else nullcontext()
    model = Recorder()
    inputs = [PredictionInput(data=label, file=png_bytes(n, n))
              for label, n in [("a", 10), ("b", 20), ("c", 10)]]
    with host:
        payload = packing.run_window(
            model, inputs, grant(unit_budget=200, unit="pixel", aggregation="sum")
        )
    assert payload["outputs"] == ["a", "b", "c"]
    assert model.batches == [[entry] for entry in inputs]


def test_a_window_is_split_into_batches_and_order_is_restored(fake_torch):
    """`max-times-count` reorders items and the dispatcher splits outputs by
    position, so the reply is in input order regardless, and `units` are
    priced in the declared dimension."""
    model = Recorder()
    payload = run_items(model, 5, unit_budget=2)
    assert [len(batch) for batch in model.batches] == [2, 2, 1]
    assert payload["outputs"] == [0, 1, 2, 3, 4]
    assert [m["items"] for m in payload["measurements"]] == [2, 2, 1]
    assert [m["units"] for m in payload["measurements"]] == [2, 2, 1]

    bucketed = Recorder()
    payload = packing.run_window(
        bucketed,
        [
            PredictionInput(data="small-a", file=png_bytes(10, 10)),
            PredictionInput(data="huge", file=png_bytes(400, 400)),
            PredictionInput(data="small-b", file=png_bytes(10, 10)),
        ],
        grant(unit_budget=400, unit="pixel", aggregation="max-times-count"),
    )
    assert payload["outputs"] == ["small-a", "huge", "small-b"]
    assert any(
        len(batch) == 1 and batch[0].data == "huge" for batch in bucketed.batches
    ), "the huge item really did travel in its own batch"

    payload = packing.run_window(
        Recorder(),
        image_items(3, 20, 10),
        grant(unit_budget=400, unit="pixel", aggregation="sum"),
    )
    assert [m["units"] for m in payload["measurements"]] == [400, 200]
    assert [m["items"] for m in payload["measurements"]] == [2, 1]


def next_over_budget(payload):
    return [m.get("next_over_budget", False) for m in payload["measurements"]]


@pytest.mark.parametrize(
    "shapes, budget, canvas, units, flags",
    [
        pytest.param(
            [(1024, 1025)] * 3, 2_000_000, None, [1_049_600] * 3, [True, True, False],
            id="one-image-fits",
        ),
        pytest.param(
            [(1024, 1025)] * 3, 2_000_000, 900_000, [1_800_000, 900_000], [True, False],
            id="two-fit-at-canvas",
        ),
        pytest.param(
            [(25, 10), (20, 10), (10, 10)], 400, None, [250, 300], [True, False],
            id="next-item-in-order",
        ),
        pytest.param(
            [(19, 10), (40, 20)], 400, None, [190, 800], [False, False],
            id="below-half-before-huge",
        ),
        pytest.param(
            [(20, 10), (40, 20)], 400, None, [200, 800], [True, False],
            id="exactly-half-before-huge",
        ),
    ],
)
def test_next_image_over_budget(fake_torch, shapes, budget, canvas, units, flags):
    """Flag only batches at least half full whose next item cannot fit."""
    images = [PredictionInput(file=png_bytes(*shape)) for shape in shapes]
    pixels = grant(unit_budget=budget, unit="pixel", aggregation="sum")
    if canvas is not None:
        pixels["canvas_pixels"] = canvas
    payload = packing.run_window(Recorder(), images, pixels)
    assert [m["units"] for m in payload["measurements"]] == units
    assert next_over_budget(payload) == flags


@pytest.mark.parametrize(
    "tail, units, flags",
    [
        pytest.param([100], [16_384, 100], [True, False], id="padded-short-text"),
        pytest.param([], [16_384], [False], id="empty-queue"),
    ],
)
def test_next_text_costs_as_much_as_the_longest(fake_torch, tail, units, flags):
    lengths = [8192, 8192] + tail
    inputs = [PredictionInput(data="x" * n * packing.BYTES_PER_TOKEN) for n in lengths]
    texts = grant(unit_budget=21_000, unit="token", aggregation="max-times-count")
    payload = packing.run_window(Recorder(), inputs, texts)
    assert [m["units"] for m in payload["measurements"]] == units
    assert next_over_budget(payload) == flags


def test_a_batch_cut_short_by_anything_but_the_budget_is_not_flagged(
    fake_torch,
):
    """The shape ceiling, the memory clamp and the user cap each stop a batch
    while the next item would still have fit the grant."""
    # 300 px would not fit after three 100s, but the ceiling cut at two.
    small, large = png_bytes(10, 10), png_bytes(30, 10)
    shaped = [PredictionInput(file=f) for f in (small, small, small, large)]
    model = Ceiling(2)
    payload = packing.run_window(
        model, shaped, grant(unit_budget=400, unit="pixel", aggregation="sum")
    )
    assert [len(batch) for batch in model.batches] == [2, 2]
    assert next_over_budget(payload) == [False, False]

    # Half the grant's memory is free: batches of 4 against a budget of 8.
    fake_torch.free = 500 * MIB
    payload = run_items(Recorder(), 8, mb=1000)
    assert [m["units"] for m in payload["measurements"]] == [4, 4]
    assert next_over_budget(payload) == [False, False]

    # Clamped to 200 px, 150 px has no room for the 350 px item, but it is
    # under half the grant's 400, whatever the clamp left.
    clamped = [PredictionInput(file=png_bytes(w, 10)) for w in (10, 5, 35)]
    payload = packing.run_window(
        Recorder(),
        clamped,
        grant(unit_budget=400, mb=1000, unit="pixel", aggregation="sum"),
    )
    assert [m["units"] for m in payload["measurements"]] == [150, 350]
    assert next_over_budget(payload) == [False, False]

    # The cap closes at two; the next item lands exactly on the budget.
    fake_torch.free = 8000 * MIB
    capped = grant(unit_budget=3, aggregation="count", user_cap_items=2)
    payload = packing.run_window(Recorder(), items(4), capped)
    assert [m["units"] for m in payload["measurements"]] == [2, 2]
    assert next_over_budget(payload) == [False, False]


def test_a_failing_batch_reports_the_oom_flag_and_the_window_prefix(fake_torch):
    failure = failed_window(Recorder(fail_on=2, oom=True), 6, unit_budget=2)
    assert packing.OOM_WINDOW_PREFIX in str(failure)
    assert len(failure.measurements) == 2, "one completed batch and one failure"
    assert failure.measurements[0].get("oom") is None
    assert failure.measurements[1]["oom"] is True

    # A single-item error from the retry helper already has its prefix.
    single = Recorder(raises=RuntimeError("INFERENCE_OOM_BATCH_SIZE_1: single input OOM"))
    failure = failed_window(single, 1)
    assert str(failure).startswith("INFERENCE_OOM_BATCH_SIZE_1:")
    assert packing.OOM_WINDOW_PREFIX not in str(failure)
    assert failure.measurements[0]["oom"] is True


MPS_OOM = "MPS backend out of memory (MPS allocated: 18.09 GB, max allowed: 18.13 GB)."
CPU_OOM = "DefaultCPUAllocator: can't allocate memory"


@pytest.mark.parametrize(
    "error, count, host_ram",
    [
        pytest.param(RuntimeError(MPS_OOM), 2, False, id="mps"),
        pytest.param(RuntimeError(MPS_OOM), 1, False, id="mps-one-item"),
        pytest.param(
            RuntimeError(
                f"[enforce fail at alloc_cpu.cpp:117] . {CPU_OOM}: "
                "you tried to allocate 12884901888 bytes."
            ),
            2, True, id="cpu-allocator",
        ),
        pytest.param(
            RuntimeError(f"{CPU_OOM}: you tried to allocate 8 bytes"),
            2, True, id="cpu-allocator-bare",
        ),
        pytest.param(MemoryError(), 2, True, id="memory-error"),
        pytest.param(
            MemoryError("Unable to allocate 8.00 GiB"), 1, True, id="memory-error-one-item"
        ),
    ],
)
def test_non_cuda_oom_prefix_and_class(fake_torch, error, count, host_ram):
    failure = failed_window(Recorder(raises=error), count)
    measurement = failure.measurements[0]
    assert measurement["oom"] is True
    assert measurement["oom_class"]["host_ram"] is host_ram
    assert (packing.OOM_HOST_RAM_PREFIX in str(failure)) is host_ram
    if host_ram:
        assert str(failure).startswith(packing.OOM_HOST_RAM_PREFIX)
    elif count > 1:
        assert str(failure).startswith(packing.OOM_WINDOW_PREFIX)


def test_device_oom_outranks_host_ram(fake_torch):
    both = packing.classify_oom(RuntimeError(f"{CPU_OOM}\nCUDA out of memory"))
    assert both["host_ram"] is False
    chained = RuntimeError(CPU_OOM)
    chained.__cause__ = RuntimeError("CUDA out of memory")
    assert packing.classify_oom(chained)["host_ram"] is False
    wrapped = packing.classify_oom(
        RuntimeError(
            f"{packing.OOM_WINDOW_PREFIX} out of GPU memory: "
            f"{packing.OOM_HOST_RAM_PREFIX} out of host RAM"
        )
    )
    assert wrapped["host_ram"] is False
    prefixed = packing.classify_oom(RuntimeError("INFERENCE_OOM_HOST_RAM: x"))
    assert prefixed["host_ram"] is True


@pytest.mark.parametrize(
    "options, message",
    [
        pytest.param({"fail_on": 1}, "fixture failure", id="value-error"),
        pytest.param(
            {"raises": RuntimeError("shape mismatch in forward()")},
            "shape mismatch", id="shape-error",
        ),
    ],
)
def test_non_memory_failure_has_no_oom_prefix(fake_torch, options, message):
    failure = failed_window(Recorder(**options), 2)
    assert message in str(failure)
    assert failure.measurements[0].get("oom") is None
    assert packing.OOM_WINDOW_PREFIX not in str(failure)


# --- Device error messages ---


@pytest.mark.parametrize(
    "text",
    [
        "CUDA out of memory. Tried to allocate 2.00 GiB",
        "CUDA error: out of memory",
        "HIP out of memory. Tried to allocate 512.00 MiB",
        "HIP error: out of memory",
        "cublas runtime error: CUBLAS_STATUS_ALLOC_FAILED",
        "cuDNN error: CUDNN_STATUS_ALLOC_FAILED",
        "cudaErrorMemoryAllocation",
        "CUDA driver error: out of memory",  # cuMemCreate
        "cuda runtime error (2) : out of memory",  # torch before 2.0
        "CUDA failed with error out of memory",  # CTranslate2
        "HIP failed with error out of memory",
        "hipErrorOutOfMemory",
        "ROCm: hipMalloc returned out of memory",
    ],
)
def test_device_oom_wording(fake_torch, text):
    classified = packing.classify_oom(RuntimeError(text))
    assert classified is not None
    assert classified["source"] == packing.OOM_SOURCE_PATTERN


# --- Structural out-of-memory classification ---


class FakeTorchOom(RuntimeError):
    """A stand-in for `torch.OutOfMemoryError`: a `RuntimeError` subclass, and
    the same class object on a CUDA build and a HIP one, which is why the
    classifier needs no ROCm entry of its own."""

    __module__ = "torch"


@pytest.fixture
def fake_torch_with_oom_type(fake_torch):
    """`fake_torch` whose module also exports the typed OOM class."""
    sys.modules["torch"].OutOfMemoryError = FakeTorchOom
    sys.modules["torch"].cuda.OutOfMemoryError = FakeTorchOom
    yield fake_torch


def test_a_typed_allocator_exception_classifies_structurally(fake_torch_with_oom_type):
    """The tier that needs no text at all: the exception *is* the answer.
    `MemoryError` is a builtin no library could hand us, so it is a type test
    too, even though the CPU allocator's other form is a message one."""
    fake_torch_with_oom_type.free = 137 * MIB
    classified = packing.classify_oom(FakeTorchOom("anything at all"))
    assert classified["source"] == packing.OOM_SOURCE_TYPED
    assert classified["exception"] == "torch.FakeTorchOom"
    assert classified["free_mb_at_failure"] == 137, "the live reading at failure"
    assert classified["device"] == "cuda"
    assert classified["host_ram"] is False

    host = packing.classify_oom(MemoryError())
    assert host["source"] == packing.OOM_SOURCE_TYPED
    assert host["exception"] == "MemoryError"
    assert host["host_ram"] is True

    mixed = MemoryError()
    mixed.__cause__ = FakeTorchOom("CUDA out of memory")
    assert packing.classify_oom(mixed)["host_ram"] is False


def test_the_typed_tier_holds_on_a_hip_build(fake_rocm_torch):
    """ROCm raises the same class, so one entry covers both backends."""
    sys.modules["torch"].OutOfMemoryError = FakeTorchOom
    classified = packing.classify_oom(FakeTorchOom("HIP out of memory"))
    assert classified["source"] == packing.OOM_SOURCE_TYPED
    assert classified["device"] == "rocm"


def test_our_own_markers_classify_as_markers(fake_torch):
    """`INFERENCE_OOM_*` is our code restating a classification it made one
    frame lower, so it is structural rather than prose — and a batch that
    *succeeded* while the impl halved internally has nothing to name, so the
    witness is named instead of an exception being invented."""

    class InferenceOOMError(RuntimeError):
        __module__ = "inferio.impl.utils"

    by_type = packing.classify_oom(InferenceOOMError("reworded by an impl"))
    assert by_type["source"] == packing.OOM_SOURCE_MARKER
    assert by_type["exception"] == "inferio.impl.utils.InferenceOOMError"

    by_text = packing.classify_oom(
        RuntimeError(f"{packing.OOM_WINDOW_PREFIX} out of GPU memory on 8 inputs")
    )
    assert by_text["source"] == packing.OOM_SOURCE_MARKER

    absorbed = packing.classify_oom(None, absorbed=2)
    assert absorbed["source"] == packing.OOM_SOURCE_MARKER
    assert absorbed["exception"] == packing.OOM_HALVING_WITNESS
    assert packing.classify_oom(None, absorbed=0) is None


def test_a_marker_raised_from_a_typed_exception_reports_the_type(
    fake_torch_with_oom_type,
):
    """Strength order, not chain order: `run_with_oom_retry` raises its marker
    `from` the driver's own exception, and the driver's exception is the
    stronger statement of the two."""

    class InferenceOOMError(RuntimeError):
        pass

    try:
        try:
            raise FakeTorchOom("CUDA out of memory")
        except FakeTorchOom as driver:
            raise InferenceOOMError("INFERENCE_OOM_BATCH_SIZE_1: …") from driver
    except InferenceOOMError as marker:
        classified = packing.classify_oom(marker)
    assert classified["source"] == packing.OOM_SOURCE_TYPED


def test_a_twice_wrapped_allocator_exception_is_still_an_oom(
    fake_torch_with_oom_type,
):
    """One re-raise is not the limit: transformers, sentence-transformers,
    easyocr and doctr all wrap what they catch, so a driver OOM can arrive two
    or more links down and an unflagged one deflates nothing and halves
    nothing. The walk is bounded and survives a chain that loops."""
    try:
        try:
            try:
                raise FakeTorchOom("CUDA out of memory")
            except FakeTorchOom as driver:
                raise ValueError("could not run the model") from driver
        except ValueError as wrapped:
            raise RuntimeError("batch failed") from wrapped
    except RuntimeError as outer:
        classified = packing.classify_oom(outer)
    assert classified is not None, "three links down, and still an allocator OOM"
    assert classified["source"] == packing.OOM_SOURCE_TYPED
    assert classified["exception"] == "torch.FakeTorchOom"

    looping = RuntimeError("batch failed")
    looping.__cause__ = FakeTorchOom("CUDA out of memory")
    looping.__cause__.__context__ = looping
    assert packing.classify_oom(looping)["source"] == packing.OOM_SOURCE_TYPED


def test_a_device_token_must_be_a_whole_word(fake_torch):
    """A bare "out of memory" naming no device is not one: this exact wording
    would deflate a healthy model on a GPU with 96 GB free.
    The scope has to be a real token, so an English word that merely *contains*
    one ("chip", "relationship") is not a device either."""
    assert packing.classify_oom(
        ValueError("refusing merged batch of 8: the caption cache is out of "
                   "memory slots")
    ) is None
    for word in ("chip", "ship", "relationship", "hipster"):
        healthy = ValueError(
            f"refusing merged batch: the {word} cache is out of memory slots"
        )
        assert packing.classify_oom(healthy) is None, word


def test_a_failed_batch_carries_its_class_on_the_measurement(fake_torch_with_oom_type):
    fake_torch_with_oom_type.free = 64 * MIB
    failure = failed_window(Recorder(raises=FakeTorchOom("CUDA out of memory")), 2)
    measurement = failure.measurements[0]
    assert measurement["oom"] is True
    assert measurement["oom_class"]["source"] == packing.OOM_SOURCE_TYPED
    assert measurement["oom_class"]["free_mb_at_failure"] == 64

    healthy = Recorder(raises=ValueError("the caption cache is out of memory slots"))
    failure = failed_window(healthy, 2)
    measurement = failure.measurements[0]
    assert measurement.get("oom") is None
    assert "oom_class" not in measurement
    assert packing.OOM_WINDOW_PREFIX not in str(failure)


def test_an_internally_absorbed_oom_carries_the_marker_class(
    fake_torch, fake_oom_retry
):
    def halve_on_device(count):
        fake_oom_retry.record(largest=count, halvings=1)

    def halve_on_host(count):
        fake_oom_retry.record(largest=count, halvings=1, host_ram=True)

    def halve_on_both(count):
        halve_on_device(count)
        halve_on_host(count)

    for halve, host_ram in [(halve_on_device, False), (halve_on_host, True)]:
        measurement = run_items(Recorder(on_batch=halve), 2)["measurements"][0]
        assert measurement["oom"] is True
        assert measurement["oom_class"]["source"] == packing.OOM_SOURCE_MARKER
        assert measurement["oom_class"]["exception"] == packing.OOM_HALVING_WITNESS
        assert measurement["oom_class"]["host_ram"] is host_ram

    # A GPU halving outranks a subsequent host halving or failure, even at one item.
    payload = run_items(Recorder(on_batch=halve_on_both), 2)
    assert payload["measurements"][0]["oom_class"]["host_ram"] is False
    single = RuntimeError(f"{packing.OOM_HOST_RAM_PREFIX} single input")
    for error, count, prefix in [
        (MemoryError(), 2, packing.OOM_WINDOW_PREFIX),
        (single, 1, "INFERENCE_OOM_BATCH_SIZE_1:"),
    ]:
        failure = failed_window(Recorder(on_batch=halve_on_both, raises=error), count)
        assert failure.measurements[0]["oom_class"]["host_ram"] is False
        assert str(failure).startswith(prefix)


def test_the_classifier_never_raises(fake_torch):
    """A classifier that threw would turn a failed batch into a dead worker."""

    class Hostile(RuntimeError):
        def __str__(self):
            raise RuntimeError("no string for you")

    assert packing.classify_oom(Hostile()) is None


def test_a_failed_batch_is_never_priced(fake_torch):
    """A mid-batch failure would otherwise enter the fit as a clean high-water
    sample whose peak stops wherever the call gave up, dragging the fitted
    slope low. No failure path prices its batch — an output-count mismatch
    included — but the peaks are still reported."""
    failure = failed_window(Recorder(wrong_count=True), 2)
    assert "returned 0 outputs" in str(failure)
    assert "units" not in failure.measurements[0]

    measurements = failed_window(Recorder(fail_on=2), 4, unit_budget=2).measurements
    assert len(measurements) == 2
    assert measurements[0]["units"] == 2, "the batch that completed is priced"
    assert "units" not in measurements[1], "the batch that failed is not"
    assert measurements[1].get("oom") is None, "and it was not an OOM"
    assert measurements[1]["items"] == 2


# --- Impl-internal sub-batching (unpriceable batches) ---


@pytest.mark.parametrize(
    "count, calls, priced, oom",
    [
        pytest.param(4, [(1, 0)], False, None, id="one-at-a-time"),
        pytest.param(3, [(3, 0)], True, None, id="whole-chunk"),
        pytest.param(4, [(2, 2)], False, True, id="halved"),
        pytest.param(3, [(0, 0)], False, None, id="nothing-executed"),
        pytest.param(4, [(4, 2), (4, 0)], True, True, id="first-pass-halved"),
    ],
)
def test_retry_measurements(fake_torch, fake_oom_retry, count, calls, priced, oom):
    """Only whole batches have meaningful units. Halvings survive a later
    clean helper call because the harness also checks the cumulative total."""

    def record(_):
        fake_torch.grow_pool(20)
        for largest, halvings in calls:
            fake_oom_retry.record(largest=largest, halvings=halvings)

    payload = run_items(Recorder(on_batch=record), count)
    measurement = payload["measurements"][0]
    assert measurement["items"] == count
    assert measurement.get("oom") is oom
    if priced:
        assert measurement["units"] == count
    else:
        assert "units" not in measurement


@pytest.mark.parametrize("failure", [MemoryError, RuntimeError])
def test_absorbed_oom_limits_only_the_rest_of_this_window(fake_torch, failure):
    class Model:
        room = 2

        def chunk(self, inputs):
            if len(inputs) > self.room:
                raise failure("allocation failed")
            return [item.data for item in inputs]

        def predict(self, inputs):
            return impl_utils.run_with_oom_retry(
                self.chunk, inputs, oom_exceptions=RuntimeError
            )

    model = Model()
    payload = run_items(model, 15, unit_budget=12, user_cap_items=8)
    assert payload["outputs"] == list(range(15))
    first, *rest = payload["measurements"]
    assert first["items"] == 8 and "units" not in first
    assert first["oom_class"]["host_ram"] is (failure is MemoryError)
    assert all("oom" not in m and "clamped" not in m for m in rest)
    assert [m["units"] for m in rest] == [2, 2, 2, 1]

    model.room = 12
    recovered = run_items(model, 12, unit_budget=12, user_cap_items=8)
    assert [m["units"] for m in recovered["measurements"]] == [8, 4]


@pytest.mark.parametrize(
    "max_padding, small_batches", [(2.0, [8, 8]), (None, [2] * 8)]
)
def test_an_absorbed_oom_of_large_images_does_not_cap_the_count_of_small_ones(
    fake_torch, max_padding, small_batches
):
    """Room for 4,000 px. The four 2,000 px images run first and halve to
    two. The 500 px ones are then bound by the proven 4,000 px, not by two."""

    class Model:
        def chunk(self, inputs):
            if sum(area[item.data] for item in inputs) > 4_000:
                raise RuntimeError("allocation failed")
            return [item.data for item in inputs]

        def predict(self, inputs):
            return impl_utils.run_with_oom_retry(
                self.chunk, inputs, oom_exceptions=RuntimeError
            )

    area = [2_000] * 4 + [500] * 16
    inputs = [
        PredictionInput(data=i, file=png_bytes(n // 10, 10))
        for i, n in enumerate(area)
    ]
    model = Model()
    model.max_padding = max_padding
    payload = packing.run_window(
        model, inputs, grant(unit_budget=8_000, unit="pixel", aggregation="sum")
    )
    first, *rest = payload["measurements"]
    assert (first["items"], first["oom"]) == (4, True)
    assert [m["items"] for m in rest] == small_batches
    assert payload["outputs"] == list(range(20))


def test_a_stale_retry_record_does_not_unprice_the_next_batch(
    fake_torch, fake_oom_retry
):
    """The generation counter is what makes the reading unambiguous: an impl
    that consults the retry helper on one batch and not the next must not have
    the first batch's record applied to the second."""

    def record_first(_):
        fake_torch.grow_pool(5)
        if len(model.batches) == 1:
            fake_oom_retry.record(largest=1)

    model = Recorder(on_batch=record_first)
    payload = run_items(model, 4, unit_budget=2)
    assert [m.get("units") for m in payload["measurements"]] == [None, 2]


def test_an_impl_that_never_uses_the_retry_helper_is_priced(fake_torch):
    """No `inferio.impl.utils` in sys.modules at all: nothing is known, which
    is 'no information', not 'ran a smaller batch'."""
    payload = run_items(Recorder(), 2)
    assert payload["measurements"][0]["units"] == 2


# --- The batching-disabled gate ---


def test_batching_disabled_detects_the_registry_knobs():
    assert packing.batching_disabled(SimpleNamespace(enable_batching=False))
    assert packing.batching_disabled(SimpleNamespace(enable_batch=False))
    assert packing.batching_disabled(SimpleNamespace(enable_batching=0))
    assert not packing.batching_disabled(SimpleNamespace(enable_batching=True))
    assert not packing.batching_disabled(SimpleNamespace()), (
        "an impl that never heard of the knob is batched normally"
    )


def test_a_growing_batch_carries_its_allocator_deltas(fake_torch):
    growing = Recorder(on_batch=lambda _: fake_torch.grow_pool(64))
    primed = run_items(growing, 2)
    measurement = primed["measurements"][0]
    assert measurement["reserved_before_mb"] == 0
    assert measurement["peak_reserved_mb"] == 64
    assert measurement["duration_ms"] is not None
    assert primed["memory"]["reserved_mb"] == 64


def test_a_window_with_no_grant_never_reaches_the_harness():
    """The compatibility path lives in `__main__`: `finish_batch` reports one
    measurement for the whole call and no `units`, there being no declared
    cost dimension to price in."""
    payload = memory.finish_batch(memory.begin_batch(), items=7)
    assert payload["measurements"][0]["items"] == 7
    assert "units" not in payload["measurements"][0]


# --- Reactive shrink (step 2) ---


def idle_impl():
    """An impl that runs a batch without growing the allocator pool."""
    return SimpleNamespace(predict=lambda inputs: [None] * len(inputs))


def test_reactive_shrink_needs_two_consecutive_under_grant_windows(fake_torch):
    """A grant well below the pool means we are holding memory the ledger has
    already taken away, and freeing tensors gives none of it back, so
    `empty_cache()` is the only lever. The two-window hysteresis keeps a
    momentary dip from costing a full pool teardown, and recovery is immediate
    — the point is reacting to a world that moved, and it can move back."""
    fake_torch.reserved = 1000 * MIB
    fake_torch.allocated = 0
    impl = idle_impl()
    squeezed = grant(unit_budget=1, mb=100)  # 100 < 0.8 * 1000

    first = packing.run_window(impl, items(1), squeezed)
    assert fake_torch.empty_cache_calls == 0, "one window is not evidence"
    assert "trimmed" not in first["measurements"][0]

    second = packing.run_window(impl, items(2), squeezed)
    assert fake_torch.empty_cache_calls == 1
    assert fake_torch.reserved == 0, "the pool went back to the driver"
    assert second["measurements"][0]["trimmed"] is True
    assert "trimmed" not in second["measurements"][1], (
        "the flag rides the window's FIRST measurement only — it describes an "
        "event that happened once, before the window's first batch"
    )
    assert packing._under_grant_windows == 0, "the count starts over after a release"

    fake_torch.reserved = 1000 * MIB
    fake_torch.allocated = 0
    packing.run_window(impl, items(1), squeezed)
    assert packing._under_grant_windows == 1
    run_items(impl, 1, mb=900)
    assert packing._under_grant_windows == 0, "800 <= 900: no squeeze"
    packing.run_window(impl, items(1), squeezed)
    assert fake_torch.empty_cache_calls == 1, "the count restarted from zero"


def test_an_impl_clearing_the_cache_goes_through_the_accounted_path(fake_torch):
    from inferio.impl.utils import clear_cache

    run_items(Recorder(on_batch=lambda _: fake_torch.grow_pool(500)), 1)
    fake_torch.allocated = 0
    with mock.patch.dict(memory._release_state, {"released_mb": None}, clear=False):
        clear_cache()
        assert memory.last_release()[0] == 500, "the memory module sized it"


def test_an_impl_release_stamps_no_regrow_on_the_next_batch(fake_torch):
    """The impls' release runs *inside* `predict`, so the batch that released
    pays the re-grow within its own wall time. Arming would stamp `regrow_mb`
    on the batch after it, which re-grew nothing."""
    from inferio.impl.utils import clear_cache

    def release(_):
        fake_torch.grow_pool(500)
        clear_cache()

    payload = run_items(Recorder(on_batch=release), 2, unit_budget=1)
    assert fake_torch.empty_cache_calls == 2, "both batches released"
    assert all("regrow_mb" not in m for m in payload["measurements"])
    assert all("regrow_after" not in m for m in payload["measurements"])


def test_the_impls_release_still_works_without_the_harness(fake_torch):
    """`inferio` runs standalone too, and on MPS the harness may never have
    been imported: with no `inferio_worker.packing` in `sys.modules` the
    direct release must still run."""
    from inferio.impl.utils import clear_cache

    fake_torch.reserved = 500 * MIB  # a pool with nothing live in it
    with mock.patch.dict(sys.modules, {}, clear=False):
        del sys.modules["inferio_worker.packing"]
        clear_cache()
    assert fake_torch.empty_cache_calls == 1, "the torch cache was emptied"


@pytest.mark.parametrize(
    "reserved, allocated, split, mb, windows",
    [
        pytest.param(1000, 0, 0, None, 4, id="missing-mb"),
        pytest.param(0, 0, 0, 100, 4, id="empty-pool"),
        pytest.param(packing.MIN_RELEASE_MB - 1, 0, 0, 0, 6, id="blind-small-pool"),
        pytest.param(3000, 2400, 0, 600, 6, id="grant-covers-slack"),
        pytest.param(1024, 32, 992, 1, 6, id="all-free-blocks-split"),
    ],
)
def test_no_shrink_without_returnable_surplus(
    fake_torch, reserved, allocated, split, mb, windows
):
    """Live weights and the free part of a split segment cannot be returned."""
    fake_torch.reserved = reserved * MIB
    fake_torch.allocated = allocated * MIB
    fake_torch.inactive_split = split * MIB
    impl = idle_impl()
    wire = grant(unit_budget=1, mb=mb)
    if mb is None:
        del wire["mb"]
    for _ in range(windows):
        packing.run_window(impl, items(1), wire)
    assert fake_torch.empty_cache_calls == 0
    assert packing._under_grant_windows == 0
    assert fake_torch.reserved == reserved * MIB


@pytest.mark.parametrize(
    "reserved, allocated, mb",
    [
        pytest.param(22_000, 400, 0, id="blind-pinned-gpu"),
        pytest.param(3000, 2400, 100, id="grant-below-slack"),
        pytest.param(1024, 32, 1, id="all-free-blocks-whole"),
    ],
)
def test_two_squeezed_windows_release_only_slack(fake_torch, reserved, allocated, mb):
    """Even a zero-MiB grant can signal that our own pool filled the card."""
    fake_torch.reserved = reserved * MIB
    fake_torch.allocated = allocated * MIB
    impl = idle_impl()
    squeezed = grant(unit_budget=1, mb=mb)
    first = packing.run_window(impl, items(1), squeezed)
    assert fake_torch.empty_cache_calls == 0
    assert packing._under_grant_windows == 1
    assert "trimmed" not in first["measurements"][0]

    second = packing.run_window(impl, items(1), squeezed)
    assert fake_torch.empty_cache_calls == 1
    assert second["measurements"][0]["trimmed"] is True
    assert fake_torch.reserved == allocated * MIB, "live tensors stayed"

    for _ in range(2):
        packing.run_window(impl, items(1), squeezed)
    assert fake_torch.empty_cache_calls == 1, "no slack left"
    assert packing._under_grant_windows == 0


def test_a_blind_release_happens_once_until_a_grant_carries_memory(fake_torch):
    """A pre-fit blind window still runs a few units, so
    on a card somebody else owns the pool regrows its slack and, without a
    latch, the blind rule would release every other window for the whole job.
    After a blind release, blind windows stop counting until a grant with
    memory arrives — which is exactly what distinguishes a pool that freed
    the card (the next grant carries MiB) from one that never will."""
    impl = idle_impl()
    blind = grant(unit_budget=2, mb=0)
    fake_torch.reserved = 22_000 * MIB
    fake_torch.allocated = 400 * MIB
    packing.run_window(impl, items(1), blind)
    packing.run_window(impl, items(1), blind)
    assert fake_torch.empty_cache_calls == 1

    for _ in range(6):
        fake_torch.reserved = 22_000 * MIB  # the slack regrew under the latch
        packing.run_window(impl, items(1), blind)
    assert fake_torch.empty_cache_calls == 1, "no second blind release"

    fake_torch.reserved = 22_000 * MIB
    run_items(impl, 1, unit_budget=2, mb=113)
    packing.run_window(impl, items(1), blind)
    packing.run_window(impl, items(1), blind)
    assert fake_torch.empty_cache_calls == 2, "a grant with memory re-armed it"


def test_an_impl_release_does_not_re_arm_the_blind_rule(fake_torch):
    """An impl-initiated release is not the harness releasing a pool the
    reactive rule was counting towards: it must leave the latch above alone,
    or the blind rule releases every other window again."""
    from inferio.impl.utils import clear_cache

    impl = idle_impl()
    blind = grant(unit_budget=2, mb=0)
    releases = 0
    for window in range(1, 8):
        fake_torch.reserved = 22_000 * MIB  # the slack regrows every window
        fake_torch.allocated = 400 * MIB
        payload = packing.run_window(impl, items(1), blind)
        releases += bool(payload["measurements"][0].get("trimmed"))
        if window == 3:
            clear_cache()
    assert releases == 1, "the blind rule released once and stayed latched"


def test_a_worker_without_torch_never_shrinks():
    """No live CUDA, no pool of ours, nothing to release — and crucially no
    attempt to create a context in order to find that out."""
    assert packing.maybe_shrink(1) is False
    assert packing._under_grant_windows == 0


def test_after_a_release_that_returned_nothing_the_slack_must_grow_first():
    """Metal keeps part of the pool through `empty_cache()` and publishes no
    counter for it, so slack can be claimed that a release does not return.
    After a release that left at least 256 MiB of its slack in the pool, or
    more than it returned, the rule waits up to 30 s for the slack to grow
    256 MiB past what it left, instead of releasing it again every other
    window."""

    class FragmentedMps(FakeMpsAllocator):
        kept = 0

        def empty_cache(self):
            self.empty_cache_calls += 1
            self.driver = min(self.driver, self.allocated + self.kept)

    mps = FragmentedMps()

    def windows(count, grant_mb=100, grow_mb=0):
        for _ in range(count):
            mps.driver += grow_mb * MIB
            packing.maybe_shrink(grant_mb)
        return mps.empty_cache_calls

    with mps_host(available_mb=40 * 1024, mps=mps):
        mps.allocate(3000, driver_mb=5000)
        mps.kept = 1000 * MIB
        assert windows(6) == 1, "the release left 1000 MiB of 2000"
        assert windows(6, grow_mb=1) == 1, "the slack grew 6 MiB"
        mps.driver += 250 * MIB
        assert windows(2) == 2, "the slack grew 256 MiB past what was left"
        assert windows(4, grant_mb=0) == 2, "memory-blind windows wait as well"
        assert windows(1, grow_mb=300) == 2
        assert windows(1, grow_mb=-100) == 3, "growing past it once is enough"
        mps.driver += 256 * MIB
        assert windows(2, grant_mb=0) == 4, "a memory-blind release"
        assert windows(1) == 4
        mps.driver += 256 * MIB
        assert windows(2, grant_mb=0) == 5, "a grant with memory re-armed it"
        packing.reset_shrink_state()
        mps.kept = 0
        assert windows(2) == 6, "a trim forgets what a release left"
        mps.driver += 200 * MIB
        assert windows(2) == 7, (
            "a release that returned all its slack left none"
        )
        mps.kept = 255 * MIB
        mps.driver += 1000 * MIB
        assert windows(2) == 8
        assert windows(2) == 9, "a release that left 255 MiB is not waited on"
        mps.kept = 256 * MIB
        mps.driver += 1000 * MIB
        assert windows(2) == 10
        assert windows(2) == 10, "a release that left 256 MiB is waited on"
        packing.release_pool()
        assert windows(2) == 12, "another release forgets what was left"
        packing.reset_shrink_state()
        mps.driver = mps.allocated + 200 * MIB
        mps.kept = 200 * MIB
        assert windows(2) == 13
        before = packing.time.monotonic()
        assert windows(4) == 13, "a release that returned less than it left"
        with mock.patch.object(packing.time, "monotonic") as now:
            now.return_value = before + 29
            assert windows(2) == 13
            now.return_value = before + 30
            windows(1)
            assert packing.maybe_shrink(100) is False
            assert mps.empty_cache_calls == 14, "the wait ends after 30 s"
    assert not memory._release_state["armed"]


def test_the_clamp_credits_a_split_pool_the_release_decision_refuses(fake_torch):
    """The two readings ask different questions and only one takes the split
    term. A batch can allocate into the hole inside a split segment, so the
    defensive clamp keeps the gross `reserved - allocated` credit — the same
    1 024/32/992 pool the release decision above prices at zero."""
    fake_torch.free = 250 * MIB
    fake_torch.reserved = 1024 * MIB
    fake_torch.allocated = 32 * MIB
    fake_torch.inactive_split = 992 * MIB
    assert memory.releasable_pool_mb() == 992, "the clamp's credit is gross"
    assert memory.unreturnable_split_mb() == 992, "and the release's is zero"
    live = packing.clamp_to_live_memory(64, 1200)
    assert (live.units, live.clamped) == (64, None), "250 free + 992 of our own"


# --- The impl's shape ceiling ---
#
# A second, non-memory bound: a kernel whose 32-bit element index cannot
# address the tensor the batch builds refuses it with the whole GPU free. Left
# unreported it is a slower success, so the ledger widens `unit_budget` past a
# batch the impl cannot execute.


class Ceiling(Recorder):
    """Impl stand-in that states a shape ceiling for any batch."""

    def __init__(self, ceiling, **kwargs):
        super().__init__(**kwargs)
        self.ceiling = ceiling
        self.asked: list[list] = []

    def max_batch_for(self, shapes):
        self.asked.append(list(shapes))
        return self.ceiling


def image_items(count: int, width: int = 40, height: int = 30):
    return [PredictionInput(file=png_bytes(width, height)) for _ in range(count)]


def test_failed_shape_window_restores_each_host_limit(fake_torch, monkeypatch):
    """A later single-item index error must undo every shape override,
    preserving the distinct live host RAM cut on each earlier batch.
    """
    readings = iter([6_000, 5_000, 4_000])
    monkeypatch.setattr(memory, "ram_free_total_mb", lambda: (next(readings), 64_000))
    monkeypatch.setattr(memory, "ram_pool_mb", lambda: (None, 1_000))
    model = Ceiling(2)

    def fail_single(count):
        if count == 1:
            raise RuntimeError(
                "[MPSNDArray initWithDevice:descriptor:] Error: total bytes of NDArray > 2**32"
            )

    model.on_batch = fail_single
    with pytest.raises(packing.WindowFailure) as caught:
        packing.run_window(
            model, image_items(5), grant(unit_budget=5, ram_mb=5_000, ram_reserve_mb=2_000)
        )
    assert [len(batch) for batch in model.batches] == [2, 2, 1]
    assert [m.get("clamped") for m in caught.value.measurements] == [
        {"from_units": 5, "to_units": size, "free_mb": free, "reason": "host_ram"}
        for size, free in [(4, 6_000), (3, 5_000), (2, 4_000)]
    ]


def test_a_shape_ceiling_trims_the_batch_and_says_why(fake_torch):
    """The designed path: asked before the batch runs, so the batch that runs
    is whole — a clean *priced* sample — and `clamped.reason` says why it was
    not the full budget."""
    model = Ceiling(2)
    payload = packing.run_window(
        model, image_items(6), grant(unit_budget=6, unit="item", aggregation="count")
    )
    assert [len(batch) for batch in model.batches] == [2, 2, 2], (
        "the trimmed items were not dropped; they went to the next batch"
    )
    assert payload["outputs"] == [None] * 6
    first, second, third = payload["measurements"]
    assert first["clamped"] == {
        "from_units": 6,
        "to_units": 2,
        "reason": "index_limit",
        "free_mb": 8000,
    }
    assert second["clamped"]["from_units"] == 4
    assert "clamped" not in third, "a batch that fit was never clamped"
    for measurement in payload["measurements"]:
        assert "oom" not in measurement and "oom_class" not in measurement
        assert measurement["units"] == 2, "a whole batch is still priceable"


def test_the_ceiling_is_asked_with_the_headers_the_pricer_already_read():
    """One header read per window, whatever wants it: the shapes handed to the
    hook are the pricer's own readings, in PIL's `(width, height)`. A
    `count`-priced model reads no headers at all, so an impl that exposes the
    hook has them read once, before the timed section."""
    model = Ceiling(1)
    inputs = [PredictionInput(file=png_bytes(40, 30)), PredictionInput(file=b"junk")]
    packing.run_window(model, inputs, grant(unit_budget=99, unit="pixel"))
    assert model.asked[0] == [(40, 30), None], "unreadable is None, not a guess"

    counted = Ceiling(2)
    packing.run_window(counted, image_items(4), grant(unit_budget=4, unit="item"))
    assert [len(batch) for batch in counted.batches] == [2, 2]
    assert counted.asked[0] == [(40, 30)] * 4

    plain = Recorder()
    run_items(plain, 4)
    assert [len(batch) for batch in plain.batches] == [4], "no hook, no ceiling"


def test_a_memory_clamp_and_a_shape_ceiling_merge_into_one_report(fake_torch):
    """A measurement carries one `clamped`, so when both bound, the single
    statement spans them: `from_units` is what the grant started at,
    `to_units` what ran, and `reason` names the constraint that set it."""
    fake_torch.free = 500 * MIB
    model = Ceiling(2)
    payload = packing.run_window(
        model,
        image_items(4),
        grant(unit_budget=8, mb=1000, unit="item", aggregation="count"),
    )
    first = payload["measurements"][0]
    assert first["clamped"] == {
        "from_units": 8,
        "to_units": 2,
        "reason": "index_limit",
        "free_mb": 500,
    }
    assert [len(batch) for batch in model.batches] == [2, 2]

    # `reason` is additive on the wire: its absence means the memory clamp,
    # which is what every older worker emitted.
    fake_torch.free = 100 * MIB
    alone = run_items(Recorder(), 4, unit_budget=8, mb=1000)
    assert alone["measurements"][0]["clamped"] == {
        "from_units": 8,
        "to_units": 1,
        "free_mb": 100,
    }


@pytest.mark.parametrize(
    "count, largest, expected",
    [
        pytest.param(5, 2, 2, id="self-capped"),
        pytest.param(4, 0, 0, id="per-image-fallback"),
        pytest.param(4, None, 4, id="missing-retry-record"),
    ],
)
def test_internal_shape_ceiling(fake_torch, fake_oom_retry, count, largest, expected):
    """Zero means the helper ran nothing. Without a fresh record the harness
    only knows the size it handed to the impl."""

    if largest is None:
        fake_oom_retry.record(0)  # A previous call's zero must not count.
        fake_oom_retry.note_index_limit()

    def hit_limit(size):
        if largest is not None:
            fake_oom_retry.record(min(size, largest))
            if size <= largest:
                return
        fake_oom_retry.note_index_limit()

    measurement = run_items(Recorder(on_batch=hit_limit), count)["measurements"][0]
    assert measurement["clamped"] == {
        "from_units": count,
        "to_units": expected,
        "reason": "index_limit",
        "free_mb": 8000,
    }
    assert "oom" not in measurement and "oom_class" not in measurement
    if largest is not None:
        assert "units" not in measurement


def test_halving_does_not_report_a_ceiling(fake_torch, fake_oom_retry):
    impl = Recorder(on_batch=lambda _: fake_oom_retry.record(2, halvings=1))
    halved = run_items(impl, 5)["measurements"][0]
    assert halved["oom"] is True
    assert halved["oom_class"]["exception"] == packing.OOM_HALVING_WITNESS
    assert "clamped" not in halved


def test_failure_after_an_internal_ceiling_still_reports_it(fake_torch, fake_oom_retry):
    def hit_limit(_):
        fake_oom_retry.record(1)
        fake_oom_retry.note_index_limit()

    impl = Recorder(on_batch=hit_limit, raises=RuntimeError("unsupported input"))
    failed = failed_window(impl, 4).measurements[0]
    assert failed["clamped"]["reason"] == "index_limit"
    assert failed["clamped"]["to_units"] == 1
    assert "oom" not in failed


def test_harness_splits_after_a_raised_index_limit(fake_torch, fake_oom_retry):
    # A ceiling the impl raises without cutting the batch itself (an MPS array
    # over 2^32 bytes before macOS 15): the harness halves the batch and the
    # window's other items run. The clamp is carried by the first batch that
    # ran whole after a split, below the smallest batch that failed; a window
    # that fails on the error reports none.
    class Raising:
        def __init__(self, fails):
            self.fails = fails
            self.batches = []

        def predict(self, inputs):
            self.batches.append(len(inputs))
            if self.fails(inputs):
                raise RuntimeError(
                    "[MPSNDArray initWithDevice:descriptor:] Error: total "
                    "bytes of NDArray > 2**32"
                )
            return [item.data for item in inputs]

    def clamps(measurements):
        return [
            (index, (m["clamped"]["from_units"], m["clamped"]["to_units"]))
            for index, m in enumerate(measurements)
            if "clamped" in m
        ]

    impl = Raising(lambda inputs: len(inputs) > 2)
    payload = run_items(impl, 5)
    assert payload["outputs"] == [0, 1, 2, 3, 4]
    assert impl.batches == [5, 2, 2, 1]
    failed, halved = payload["measurements"][:2]
    assert not {"units", "oom", "clamped"} & failed.keys()
    assert halved["clamped"] == {
        "from_units": 5,
        "to_units": 2,
        "reason": "index_limit",
        "free_mb": 8000,
    }
    assert clamps(payload["measurements"]) == [(1, (5, 2))]

    impl = Raising(lambda inputs: len(inputs) > 1)
    payload = run_items(impl, 5)
    assert impl.batches == [5, 2, 1, 1, 1, 1, 1]
    assert clamps(payload["measurements"]) == [(2, (2, 1))]

    # The memory clamp lowered the window to 7, but did not cut the
    # batches of 3 that ran after the split. Report both constraints.
    fake_torch.free = 900 * MIB
    impl = Raising(lambda inputs: len(inputs) > 4)
    payload = run_items(impl, 8, mb=1000)
    assert impl.batches == [7, 3, 3, 2]
    assert clamps(payload["measurements"]) == [
        (0, (8, 7)), (1, (7, 3)), (2, (8, 7)), (3, (8, 7))
    ]
    assert payload["measurements"][1]["clamped"]["reason"] == "index_limit"

    # A batch cut to the live memory limit cannot establish a shape ceiling.
    def fails_and_stays_low(inputs):
        fake_torch.free = 250 * MIB
        return len(inputs) > 4

    fake_torch.free = 8000 * MIB
    impl = Raising(fails_and_stays_low)
    payload = run_items(impl, 8)
    assert impl.batches == [8, 2, 2, 2, 2]
    assert clamps(payload["measurements"]) == [(n, (8, 2)) for n in (1, 2, 3, 4)]
    assert all("reason" not in m["clamped"] for m in payload["measurements"][1:])

    def fails_and_frees(inputs):
        fake_torch.free = (250 if len(inputs) > 4 else 8000) * MIB
        return len(inputs) > 4

    fake_torch.free = 8000 * MIB
    impl = Raising(fails_and_frees)
    payload = run_items(impl, 8)
    assert impl.batches == [8, 2, 4, 2]
    assert clamps(payload["measurements"]) == [(1, (8, 2)), (2, (8, 4))]
    assert "reason" not in payload["measurements"][1]["clamped"]

    # Items of different sizes: the one clamp runs from the smallest batch
    # that failed to the largest that ran below it, here not the last.
    def pixel_window(widths, fails, budget):
        impl = Raising(fails)
        mixed = [
            PredictionInput(data=100 * width, file=png_bytes(width, 100))
            for width in widths
        ]
        payload = packing.run_window(
            impl,
            mixed,
            grant(unit_budget=budget, unit="pixel", aggregation="sum"),
        )
        return impl.batches, clamps(payload["measurements"])

    def over(limit):
        return lambda inputs: sum(item.data for item in inputs) > limit

    assert pixel_window([120] * 4 + [1] * 4, over(30000), 48400) == (
        [8, 4, 2, 2, 2, 2],
        [(2, (48000, 24000))],
    )
    # A batch below the halved item count counts as well.
    assert pixel_window([1] * 6 + [290], over(29000), 40000) == (
        [7, 3, 3, 1],
        [(1, (29600, 29000))],
    )
    # A padded batch fails on items times its largest item, so one that ran
    # can price above one that failed; it does not count.
    def padded(inputs):
        return len(inputs) * max(item.data for item in inputs) > 30000

    assert pixel_window([1, 1, 1, 120, 120, 120], padded, 24000) == (
        [4, 2, 2, 2],
        [(1, (12300, 12100))],
    )
    # A batch that ran whole before the first failure counts.
    widths = [150, 150, 150, 100, 100, 50, 50]
    assert pixel_window(widths, over(30000), 40000) == (
        [2, 4, 2, 2, 1],
        [(2, (40000, 30000))],
    )

    # A batch that ran whole below a later, smaller failure still counts.
    def holds_150(inputs):
        return len(inputs) > 4 or (
            len(inputs) > 1 and any(item.data == 15000 for item in inputs)
        )

    widths = [100] * 3 + [300] * 3 + [150, 100, 100] + [100] * 3
    assert pixel_window(widths, holds_150, 185000) == (
        [12, 6, 3, 3, 3] + [1] * 6,
        [(2, (35000, 30000))],
    )

    # A batch that ran at a size that later failed is not below it.
    impl = Raising(
        lambda inputs: len(inputs) > 4
        or (len(inputs) > 2 and any(item.data >= 4 for item in inputs))
    )
    payload = run_items(impl, 8)
    assert impl.batches == [8, 4, 4, 2, 2]
    assert clamps(payload["measurements"]) == [(1, (4, 2))]

    # A batch the impl's own OOM halving touched did not run at the size.
    def fails_then_halves(inputs):
        if len(impl.batches) == 2:
            fake_oom_retry.record(4, halvings=1)
        return len(inputs) > 4

    impl = Raising(fails_then_halves)
    payload = run_items(impl, 8)
    halved = payload["measurements"][1]
    assert halved["oom"] is True and "clamped" not in halved
    assert clamps(payload["measurements"]) == [(2, (8, 4))]

    def absorbs_200(inputs):
        if [item.data for item in inputs] == [20000]:
            fake_oom_retry.record(1, halvings=1)
        return len(inputs) > 1

    assert pixel_window([150, 200, 50], absorbs_200, 30000) == (
        [1, 2, 1, 1],
        [(3, (25000, 15000))],
    )

    # A batch the live memory clamp cut still ran whole at its size.
    def fails_then_clamps(inputs):
        low = len(inputs) < 4 and any(item.data == 20000 for item in inputs)
        fake_torch.free = (250 if low else 8000) * MIB
        return sum(item.data for item in inputs) > 20000

    batches, found = pixel_window([1, 150, 200, 200], fails_then_clamps, 55100)
    assert batches == [4, 2, 2, 1, 1]
    assert found[0] == (1, (40000, 20000))
    fake_torch.free = 8000 * MIB

    def fails_on_item_5(inputs):
        return any(item.data == 5 for item in inputs)

    # When a later item fails, restore the original memory limit on
    # the batch that would have carried the shape ceiling.
    fake_torch.free = 900 * MIB
    impl = Raising(fails_on_item_5)
    with pytest.raises(packing.WindowFailure) as caught:
        run_items(impl, 8, mb=1000)
    assert impl.batches[:2] == [7, 3]
    restored = caught.value.measurements[1]["clamped"]
    assert (restored["from_units"], restored["to_units"]) == (8, 7)
    assert "reason" not in restored
    fake_torch.free = 8000 * MIB

    def frees_then_fails_on_item_5(inputs):
        fake_torch.free = (250 if len(inputs) > 4 else 8000) * MIB
        return fails_on_item_5(inputs)

    impl = Raising(frees_then_fails_on_item_5)
    with pytest.raises(packing.WindowFailure) as caught:
        run_items(impl, 8)
    assert impl.batches == [8, 2, 4, 2, 2, 1, 1]
    memory_clamp = caught.value.measurements[1]["clamped"]
    assert clamps(caught.value.measurements) == [(1, (8, 2))]
    assert "reason" not in memory_clamp

    # The same item through an impl that halves on its own: the harness does
    # not split again.
    class Retrying(Raising):
        def predict(self, inputs):
            return impl_utils.run_with_oom_retry(
                super().predict, inputs, oom_exceptions=MemoryError
            )

    impl = Retrying(fails_on_item_5)
    with mock.patch.dict(sys.modules, {"inferio.impl.utils": impl_utils}):
        with pytest.raises(packing.WindowFailure) as caught:
            run_items(impl, 8)
    assert impl.batches == [8, 4, 4, 2, 1, 1]
    assert len(caught.value.measurements) == 1
    assert clamps(caught.value.measurements) == []


def test_a_ceiling_that_cannot_be_trusted_is_no_ceiling_at_all():
    """Passive and total. A ceiling is a count of items: a bool is not one, a
    float is not one, and neither is an exception. Nor is the hook asked about
    a batch of one, where there is nothing to trim."""

    class Hostile:
        def __init__(self, answer):
            self.answer = answer

        def max_batch_for(self, shapes):
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer

    for answer in (None, True, False, 0, -3, 2.5, "4", RuntimeError("no")):
        assert packing.impl_max_batch(Hostile(answer), [(1, 1)]) is None, answer
    assert packing.impl_max_batch(Hostile(3), [(1, 1)]) == 3
    assert packing.impl_max_batch(SimpleNamespace(), [(1, 1)]) is None
    assert packing.impl_max_batch(SimpleNamespace(max_batch_for=7), [(1, 1)]) is None

    model = Ceiling(1)
    packing.run_window(model, image_items(3), grant(unit_budget=1, unit="item"))
    assert model.asked == []
    assert [len(batch) for batch in model.batches] == [1, 1, 1]


# --- Per-batch memory frames ---


def test_a_granted_window_reports_its_pool_after_every_batch_but_the_last(
    fake_torch,
):
    """The frame the ledger needs mid-window: one sample per batch boundary,
    carrying the pool *as it grew* and a free reading taken beside it.

    The last batch is deliberately silent — the `ok` reply that follows it
    microseconds later carries the same sample, so a frame there would buy
    nothing and cost one more driver query."""
    emitted: list[dict] = []
    model = Recorder(on_batch=lambda count: fake_torch.grow_pool(100 * count))
    payload = packing.run_window(
        model, items(6), grant(unit_budget=2), emitted.append
    )

    assert [len(batch) for batch in model.batches] == [2, 2, 2]
    assert len(emitted) == 2, "three batches, two batch boundaries"
    # The pool the orchestrator would otherwise not hear about until the reply.
    assert [sample["reserved_mb"] for sample in emitted] == [200, 400]
    assert payload["memory"]["reserved_mb"] == 600, "the reply is still last"
    # The free reading is the frame's own, taken with the pool reading and not
    # borrowed from the clamp's pre-batch one: pairing a pre-batch free with a
    # post-batch pool understates external usage.
    for sample in emitted:
        assert sample["free_source"] == "torch"
        assert sample["free_mb"] is not None
        assert sample["total_mb"] is not None


def test_batch_starts_share_one_frame_with_the_previous_pool_sample(fake_torch):
    emitted = []
    calls = []

    def ran(count):
        assert len(emitted) == len(calls) + 1, "announce before running, once"
        calls.append(count)
        fake_torch.grow_pool(100 * count)

    packing.run_window(
        Recorder(on_batch=ran),
        items(24),
        {**grant(unit_budget=16), "batch_starts": True},
        emitted.append,
    )
    assert calls == [16, 8]
    assert [sample["next_batch_items"] for sample in emitted] == calls
    assert [sample["next_batch_units"] for sample in emitted] == calls
    assert "reserved_mb" not in emitted[0]
    assert emitted[1]["reserved_mb"] == 1600


def test_a_window_runs_identically_with_and_without_the_emitter(fake_torch):
    """The old-orchestrator direction of the skew: no emitter, no frames, and
    a payload that is the same object graph either way."""
    without = run_items(Recorder(), 5, unit_budget=2)
    emitted: list[dict] = []
    with_frames = packing.run_window(
        Recorder(), items(5), grant(unit_budget=2), emitted.append
    )
    assert len(emitted) == 2
    for payload in (without, with_frames):
        payload["measurements"] = [
            {key: value for key, value in measurement.items()
             if key != "duration_ms"}
            for measurement in payload["measurements"]
        ]
    assert without == with_frames


def test_a_worker_that_can_measure_nothing_emits_nothing():
    """No torch, no sample, no frame — the same silence a worker with no GPU
    answers every other memory-sensing field with."""
    emitted: list[dict] = []
    packing.run_window(Recorder(), items(6), grant(unit_budget=2), emitted.append)
    assert emitted == []


def test_the_emitter_is_bound_to_the_request_in_flight():
    """`_memory_frame_emitter` is the whole desynchronization argument: it
    writes the id it was built with, and it does not exist at all unless the
    orchestrator asked for the frames in its handshake."""
    from inferio_worker import __main__ as worker_main
    from inferio_worker import protocol

    assert worker_main._memory_frame_emitter(io.BytesIO(), 7, False) is None

    stream = io.BytesIO()
    emit = worker_main._memory_frame_emitter(stream, 7, True)
    emit({"free_mb": 10, "reserved_mb": 3})
    stream.seek(0)
    frame = protocol.read_frame(stream)
    assert frame == {
        "type": "memory",
        "id": 7,
        "memory": {"free_mb": 10, "reserved_mb": 3},
    }
    assert protocol.read_frame(stream) is None, "exactly one frame"


# --- Spill-capable hosts (Windows display driver) ---


def caching_impl(cuda, mb_per_item):
    """An impl whose batch needs `mb_per_item` per input: the pool grows to
    fit it and stays cached, while the batch's tensors are freed."""

    def predict(inputs):
        need = mb_per_item[0] * len(inputs) * MIB
        cuda.reserved = max(cuda.reserved, need)
        cuda.peak_reserved = max(cuda.peak_reserved, cuda.reserved)
        cuda.peak_allocated = max(cuda.peak_allocated, need)
        cuda.allocated = 0
        return [entry.data for entry in inputs]

    return SimpleNamespace(predict=predict)


def nvml_card(cuda, monkeypatch, total_mb=8192, others_mb=1000):
    """NVML for an 8 GiB card with `others_mb` used by other processes. Our
    pool is on the card only up to what they leave; the rest is in RAM."""

    def reading():
        ours = min(cuda.reserved // MIB, total_mb - others_mb)
        return (total_mb - others_mb - ours, total_mb)

    monkeypatch.setattr(memory, "_nvml_memory", reading)
    monkeypatch.setitem(memory._release_state, "armed", False)
    monkeypatch.setitem(memory._release_state, "largest_units", None)
    monkeypatch.setitem(memory._release_state, "grantless_size", None)


@pytest.fixture
def spill_host(fake_torch, monkeypatch):
    monkeypatch.setattr(memory, "spill_capable", lambda: True)
    monkeypatch.setattr(packing, "_spill_persists", False)
    monkeypatch.setattr(packing, "_most_room_mb", None)
    nvml_card(fake_torch, monkeypatch)
    return fake_torch


def test_only_cuda_under_the_windows_display_driver_can_spill(
    fake_torch, monkeypatch, tmp_path
):
    dxg = tmp_path / "dxg"
    monkeypatch.setattr(memory, "DXG_DEVICE", str(dxg))
    monkeypatch.setattr(memory.sys, "platform", "linux")
    monkeypatch.delenv(memory.SPILL_VERDICT_ENV, raising=False)
    assert not memory.spill_capable(), "Linux"
    dxg.touch()
    assert memory.spill_capable(), "WSL2 or Docker Desktop"
    cuda_torch = SimpleNamespace(cuda=FakeCuda(), dtype=type)
    with cpu_host(torch_module=cuda_torch):
        assert not memory.spill_capable(), "the CPU device"
    with mps_host(available_mb=8_000):
        assert not memory.spill_capable(), "MPS"
    dxg.unlink()
    monkeypatch.setattr(memory.sys, "platform", "win32")
    assert memory.spill_capable(), "native Windows"
    # The orchestrator's per-GPU verdict wins over the platform.
    monkeypatch.setenv(memory.SPILL_VERDICT_ENV, "0")
    assert not memory.spill_capable(), "a TCC card on native Windows"
    monkeypatch.setattr(memory.sys, "platform", "linux")
    monkeypatch.setenv(memory.SPILL_VERDICT_ENV, "1")
    assert memory.spill_capable()


def run_growing_windows(cuda, **options):
    """Windows of 2, 2, then 4 + 1, then 4 items at 100 MiB per item."""
    impl = caching_impl(cuda, [100])
    return [
        run_items(impl, count, unit_budget=budget, **options)
        for count, budget in ((2, 2), (2, 2), (5, 4), (4, 4))
    ]


def test_a_spill_host_releases_the_pool_before_a_growing_batch_only(spill_host):
    """Only the batch of 4 is larger than every batch since the last release;
    the first batch has no earlier one, and the tail of 1 and the later 4 fit
    the pool already held."""
    payloads = run_growing_windows(spill_host)
    assert spill_host.empty_cache_calls == 1
    growing = payloads[2]["measurements"][0]
    assert growing["items"] == 4
    assert growing["reserved_before_mb"] == 0, "released just before it"
    assert growing["regrow_after"] == memory.GROWTH_RELEASE
    assert growing["free_mb"] == 8192 - 1000, "free is read after the release"
    others = [m for p in payloads for m in p["measurements"] if m is not growing]
    assert all("regrow_after" not in m for m in others)


def test_no_release_or_spill_flag_off_a_spill_capable_host(
    fake_torch, monkeypatch, tmp_path
):
    """Linux CUDA: the growing windows release nothing, and a pool 1000 MiB
    larger than the card is not flagged."""
    monkeypatch.setattr(memory, "DXG_DEVICE", str(tmp_path / "dxg"))
    monkeypatch.setattr(memory.sys, "platform", "linux")
    monkeypatch.setattr(memory, "_malloc_trim", lambda: None)
    nvml_card(fake_torch, monkeypatch)
    payloads = run_growing_windows(fake_torch)
    impl = caching_impl(fake_torch, [8192 + 1000])
    payloads.append(run_items(impl, 1))
    payloads.append(packing.run_grantless_window(impl, items(2)))
    assert [m["items"] for m in payloads[2]["measurements"]] == [4, 1]
    assert fake_torch.reserved == 2 * (8192 + 1000) * MIB
    assert fake_torch.empty_cache_calls == 0
    assert not any(m.get("spilled") for p in payloads for m in p["measurements"])


@pytest.fixture
def linux_cuda(fake_torch, monkeypatch, tmp_path):
    """CUDA on Linux, where a full card fails the allocation."""
    monkeypatch.setattr(memory, "DXG_DEVICE", str(tmp_path / "dxg"))
    monkeypatch.setattr(memory.sys, "platform", "linux")
    monkeypatch.delenv(memory.SPILL_VERDICT_ENV, raising=False)
    monkeypatch.setattr(memory, "_malloc_trim", lambda: None)
    return fake_torch


# Every window granted 600 MiB, with 1024 MiB kept free for other programs.
TIGHT = {"mb": 600, "device_reserve_mb": 1024}


@pytest.mark.parametrize(
    "others_mb, releases", [(6_369, True), (6_368, False), (6_000, False)]
)
def test_linux_cuda_releases_before_a_growing_batch_when_free_cannot_hold_it(
    linux_cuda, monkeypatch, others_mb, releases
):
    """Before the batch of 4 the pool holds 200 MiB from batches of 2, and
    free memory is 8192 - others - 200: 1623 leaves 599 above the reserve,
    one short of the batch's 600 MiB price, so the pool is released first;
    1624 leaves exactly the price, and more is ample. The clamp shrinks
    nothing (the pool counts as spendable). Only the growing batch can
    release."""
    nvml_card(linux_cuda, monkeypatch, others_mb=others_mb)
    payloads = run_growing_windows(linux_cuda, **TIGHT)
    growing = payloads[2]["measurements"][0]
    assert [m["items"] for m in payloads[2]["measurements"]] == [4, 1]
    assert linux_cuda.empty_cache_calls == int(releases)
    if releases:
        assert growing["reserved_before_mb"] == 0, "released just before it"
        assert growing["regrow_after"] == memory.GROWTH_RELEASE
        assert growing["free_mb"] == 8192 - others_mb, "read after the release"
    else:
        assert growing["reserved_before_mb"] == 200
        assert growing["free_mb"] == 8192 - others_mb - 200
    others = [m for p in payloads for m in p["measurements"] if m is not growing]
    assert all("regrow_after" not in m for m in others)
    assert linux_cuda.reserved == 400 * MIB


def test_linux_cuda_releases_before_a_growing_batch_without_a_free_reading(
    linux_cuda, monkeypatch
):
    """Neither NVML nor torch can read free memory: the batch is treated as
    one free memory may not hold."""

    def unreadable():
        raise RuntimeError("no device query")

    monkeypatch.setattr(memory, "_nvml_memory", lambda: (None, None))
    monkeypatch.setattr(linux_cuda, "mem_get_info", unreadable)
    monkeypatch.setitem(memory._release_state, "armed", False)
    monkeypatch.setitem(memory._release_state, "largest_units", None)
    payloads = run_growing_windows(linux_cuda, **TIGHT)
    assert linux_cuda.empty_cache_calls == 1
    growing = payloads[2]["measurements"][0]
    assert growing["regrow_after"] == memory.GROWTH_RELEASE
    assert "free_mb" not in growing


@pytest.mark.parametrize("case", ["memory-blind", "rocm", "release fails"])
def test_no_growth_release_without_a_price_off_cuda_or_when_it_fails(
    linux_cuda, monkeypatch, case
):
    """The tight card above (599 MiB above the reserve before the batch of 4).
    A memory-blind grant has no price to compare; ROCm is not covered; a
    release that raises is attempted once and the window runs on the pool
    it has, as before."""
    nvml_card(linux_cuda, monkeypatch, others_mb=6_369)
    options = dict(TIGHT)
    if case == "memory-blind":
        options["mb"] = 0
    elif case == "rocm":
        monkeypatch.setattr(memory, "device_kind", lambda: "rocm")
    else:

        def fails():
            linux_cuda.empty_cache_calls += 1
            raise RuntimeError("driver busy")

        monkeypatch.setattr(linux_cuda, "empty_cache", fails)
    payloads = run_growing_windows(linux_cuda, **options)
    assert [len(p["outputs"]) for p in payloads] == [2, 2, 5, 4]
    assert all("regrow_after" not in m for p in payloads for m in p["measurements"])
    assert payloads[2]["measurements"][0]["reserved_before_mb"] == 200
    assert linux_cuda.empty_cache_calls == (case == "release fails")


@pytest.mark.parametrize("announce", [True, False])
def test_a_release_before_a_batch_reaches_the_host_before_the_batch(
    linux_cuda, monkeypatch, announce
):
    """The host nets its own free readings against our pool figure. After
    the release before the growing batch it gets a sample taken after the
    release, both halves together; before, the release reached it only with
    the reply. With batch announcements the sample rides in the announcement;
    without, it is a frame of its own."""
    nvml_card(linux_cuda, monkeypatch, others_mb=6_369)
    impl = caching_impl(linux_cuda, [100])
    run_items(impl, 2, **TIGHT)
    frames = []
    packing.run_window(
        impl,
        items(4),
        grant(unit_budget=4, batch_starts=announce, **TIGHT),
        emit_memory=frames.append,
    )
    assert linux_cuda.empty_cache_calls == 1
    assert len(frames) == 1
    assert frames[0]["reserved_mb"] == 0
    assert frames[0]["free_mb"] == 8192 - 6_369
    assert ("next_batch_units" in frames[0]) is announce


def test_the_backstop_needs_nvml(fake_torch, monkeypatch):
    """Without NVML the free reading is torch's own, and no spill is judged."""
    monkeypatch.setattr(memory, "spill_capable", lambda: True)
    monkeypatch.setitem(memory._release_state, "largest_units", None)
    impl = caching_impl(fake_torch, [8192 + 1000])
    payload = run_items(impl, 1)
    assert payload["memory"]["free_source"] == "torch"
    assert "spilled" not in payload["measurements"][0]
    assert fake_torch.empty_cache_calls == 0


def test_a_grantless_window_releases_the_pool_before_a_larger_input_only(
    spill_host, caplog
):
    """An impl that runs one input at a time: the pool is released before a
    window whose largest input has more pixels than any since the last
    release. The third window's largest input is in the middle and has less
    width than the first, the second and fourth have more pixels only in sum,
    and a trim restarts the record; the three-item pools are 308 MiB more
    than was free, within the tolerance."""
    assert len(png_bytes(30, 45)) == len(png_bytes(40, 30)), "same PNG bytes"
    impl = caching_impl(spill_host, [2500])
    impl.enable_batching = False

    def run(window):
        inputs = [PredictionInput(data=0, file=png_bytes(w, h)) for w, h in window]
        return packing.run_grantless_window(impl, inputs)

    with caplog.at_level(logging.DEBUG, logger="inferio_worker.packing"):
        payloads = [
            run(window)
            for window in (
                [(40, 30)],
                [(30, 40), (20, 20)],
                [(40, 30), (30, 45), (20, 20)],
                [(40, 30), (40, 30), (40, 30)],
            )
        ]
        memory.empty_cache(memory.TRIM_RELEASE)
        payloads.append(run([(50, 30)]))
    assert spill_host.empty_cache_calls == 2, "the third window and the trim"
    assert [p["measurements"][0].get("regrow_after") for p in payloads] == [
        None, None, memory.GROWTH_RELEASE, None, memory.TRIM_RELEASE
    ]
    assert not any(p["measurements"][0].get("spilled") for p in payloads)
    assert not [r for r in caplog.records if r.levelno == logging.WARNING]


def test_a_batching_grantless_window_is_sized_by_its_input_count(spill_host):
    """One batch pads to its largest input, so three images outgrow one."""
    impl = caching_impl(spill_host, [100])
    image = PredictionInput(data=0, file=png_bytes(40, 30))
    packing.run_grantless_window(impl, [image])
    payload = packing.run_grantless_window(impl, [image] * 3)
    assert payload["measurements"][0]["regrow_after"] == memory.GROWTH_RELEASE


def test_a_grantless_window_that_spills_is_flagged_and_releases_the_pool(
    spill_host, caplog
):
    mb_per_item = [8192 + 1000]
    impl = caching_impl(spill_host, mb_per_item)
    with caplog.at_level(logging.DEBUG, logger="inferio_worker.packing"):
        spilled = packing.run_grantless_window(impl, items(1))
        mb_per_item[0] = 100
        after = packing.run_grantless_window(impl, items(1))
    assert spilled["measurements"][0]["spilled"] is True
    assert spilled["memory"]["reserved_mb"] == 0, "the released pool"
    assert spill_host.empty_cache_calls == 1
    assert after["measurements"][0].get("spilled") is None
    assert after["measurements"][0]["regrow_after"] == memory.SPILL_RELEASE
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


@pytest.mark.parametrize("grantless", [False, True])
def test_a_spilled_batch_keeps_its_outputs_when_the_card_is_then_unreadable(
    spill_host, monkeypatch, grantless
):
    monkeypatch.setattr(memory, "device_memory_sample", lambda: None)
    impl = caching_impl(spill_host, [8192])
    if grantless:
        payload = packing.run_grantless_window(impl, items(1))
    else:
        payload = run_items(impl, 1)
    assert payload["measurements"][0]["spilled"] is True
    assert payload["outputs"] == [0]


def test_any_release_restarts_the_largest_batch_record(spill_host):
    """After a trim, the next batch regrows from the released pool, so it needs
    no release of its own however large it is."""
    impl = caching_impl(spill_host, [100])
    run_items(impl, 2)
    memory.empty_cache(memory.TRIM_RELEASE)
    run_items(impl, 4)
    assert spill_host.empty_cache_calls == 1, "the trim only"


@pytest.mark.parametrize("over_mb, spilled", [(0, False), (1, True)])
def test_a_batch_of_several_items_may_not_spill_at_all(spill_host, over_mb, spilled):
    """On an RTX 5090 a tagger's jobs ran at under half speed after a batch
    that needed 34 MiB too much."""
    impl = caching_impl(spill_host, [(8192 - 1000 + over_mb) / 2])
    payload = run_items(impl, 2)
    assert payload["measurements"][0].get("spilled", False) is spilled


@pytest.mark.parametrize("over_mb, spilled", [(512, False), (513, True)])
def test_one_item_and_a_grantless_window_may_spill_a_little(
    spill_host, over_mb, spilled
):
    """Nothing can make them smaller. The 1000 MiB another program holds keep the pool below NVML's used memory."""
    impl = caching_impl(spill_host, [8192 - 1000 + over_mb])
    payload = run_items(impl, 1)
    grantless = packing.run_grantless_window(impl, items(1))
    assert grantless["measurements"][0].get("spilled", False) is spilled
    assert payload["measurements"][0].get("spilled", False) is spilled
    assert payload["outputs"] == [0], "the batch's outputs stand"


@pytest.mark.parametrize(
    "freed_mb, spilled",
    # 1308 MiB do not fit. A freed 1820 leaves 512 free, 1821 leaves 513.
    [(0, True), (1_820, True), (1_821, False), (6_000, False)],
)
def test_memory_another_program_frees_during_a_batch_is_not_a_spill(
    spill_host, monkeypatch, freed_mb, spilled
):
    """1192 MiB are free and the pool grows by 2500. The rest fits the card
    only when the other program frees memory while the batch runs. A spill
    leaves up to a few hundred MiB free, so that much proves nothing."""
    nvml_card(spill_host, monkeypatch, others_mb=7_000)
    grow = caching_impl(spill_host, [2_500])

    def predict(inputs):
        if freed_mb:
            nvml_card(spill_host, monkeypatch, others_mb=7_000 - freed_mb)
        return grow.predict(inputs)

    impl = SimpleNamespace(predict=predict)
    payload = run_items(impl, 1)
    assert payload["measurements"][0].get("spilled", False) is spilled
    nvml_card(spill_host, monkeypatch, others_mb=7_000)
    memory.empty_cache()
    payload = packing.run_grantless_window(impl, items(1))
    assert payload["measurements"][0].get("spilled", False) is spilled


@pytest.mark.parametrize("grantless", [False, True])
def test_the_batch_after_a_failed_one_releases_the_pool_first(spill_host, grantless):
    """A batch that fails after growing the pool past the card is not flagged,
    and the next one would reuse that pool without any growth to show."""
    impl = caching_impl(spill_host, [1_000])
    run = (
        (lambda n: packing.run_grantless_window(impl, items(n)))
        if grantless
        else (lambda n: run_items(impl, n))
    )
    predict = impl.predict

    def fail(inputs):
        predict(inputs)
        raise ValueError("bad input")

    impl.predict = fail
    with pytest.raises(Exception):
        run(8)
    impl.predict = predict
    after = run(1)["measurements"][0]
    assert after["reserved_before_mb"] == 0
    assert after["regrow_after"] == memory.GROWTH_RELEASE


def test_a_spill_mid_window_releases_and_halves_the_rest_of_it(spill_host):
    """A batch of 8 at 1100 MiB each overshoots the room by 1608 MiB. The pool
    is released and the other 8 items run as two batches of 4."""
    emitted: list[dict] = []
    impl = caching_impl(spill_host, [1100])
    payload = packing.run_window(
        impl, items(16), grant(unit_budget=8), emitted.append
    )
    measurements = payload["measurements"]
    assert [m["items"] for m in measurements] == [8, 4, 4]
    assert [m.get("spilled", False) for m in measurements] == [True, False, False]
    assert measurements[1]["reserved_before_mb"] == 0
    assert emitted[0]["reserved_mb"] == 0, "the frame after the release"
    assert payload["outputs"] == list(range(16))
    assert spill_host.empty_cache_calls == 1


def test_the_flag_after_a_spill_is_judged_against_the_grant(spill_host):
    """A spill halves the budget for the rest of the window; the flag still
    compares against the grant, both for the next item and for half of it."""
    impl = caching_impl(spill_host, [1100])
    payload = run_items(impl, 16, unit_budget=8)
    assert [m["units"] for m in payload["measurements"]] == [8, 4, 4]
    assert next_over_budget(payload) == [True, False, False], (
        "a fifth item fits the grant of 8, whatever the halved budget says"
    )


def test_half_the_budget_after_a_spill_is_half_the_grant(spill_host):
    """100 tokens spill and halve the budget to 50; 30 tokens then have no
    room for 90 within the grant, but are under half of it."""
    impl = caching_impl(spill_host, [4500])
    texts = [PredictionInput(data="x" * 4 * n) for n in (60, 40, 30, 90)]
    payload = packing.run_window(
        impl, texts, grant(unit="token", aggregation="sum", unit_budget=100)
    )
    measurements = payload["measurements"]
    assert [m["units"] for m in measurements] == [100, 30, 90]
    assert measurements[0]["spilled"] is True
    assert next_over_budget(payload) == [True, False, False]


def test_halving_after_a_spill_never_exceeds_the_grant(spill_host):
    """A 400-token item alone overruns a 100-token grant; the batches after
    its spill still stay within the grant."""
    impl = caching_impl(spill_host, [9000])
    texts = [PredictionInput(data="x" * 1600)] + [
        PredictionInput(data="x" * 160) for _ in range(5)
    ]
    payload = packing.run_window(
        impl, texts, grant(unit="token", aggregation="sum", unit_budget=100)
    )
    measurements = payload["measurements"]
    assert measurements[0]["units"] == 400
    assert all(m["spilled"] for m in measurements)
    assert all(m["units"] <= 100 for m in measurements[1:])


def test_a_spill_that_outlives_its_release_releases_nothing_until_one_fits(
    spill_host, caplog
):
    """Live memory past the card: the first release gives nothing back, so
    later spills release nothing and log at debug, still halving, until a
    batch that fits re-arms the release and the warning."""
    live_mb = [8192 + 1000]

    def predict(inputs):
        spill_host.reserved = spill_host.allocated = live_mb[0] * MIB
        spill_host.peak_reserved = spill_host.reserved
        return [None] * len(inputs)

    impl = SimpleNamespace(predict=predict)
    with caplog.at_level(logging.DEBUG, logger="inferio_worker.packing"):
        memory.note_batch_units(3, "grantless_size")
        first = run_items(impl, 8, unit_budget=4, mb=0)
        state = memory._release_state
        assert (state["largest_units"], state["grantless_size"]) == (4, 3), (
            "a release that returned nothing keeps the batch sizes"
        )
        second = run_items(impl, 2, unit_budget=1, mb=0)
        packing.run_grantless_window(impl, items(1))
        live_mb[0] = 100
        packing.run_grantless_window(impl, items(1))
        live_mb[0] = 8192 + 1000
        run_items(impl, 1, mb=0)
    measurements = first["measurements"] + second["measurements"]
    assert [m["items"] for m in measurements] == [4, 2, 1, 1, 1, 1]
    assert all(m["spilled"] for m in measurements)
    assert [m.get("regrow_after") for m in measurements] == [None] * 6, (
        "a release that returned nothing arms no re-grow report"
    )
    assert spill_host.empty_cache_calls == 2, "the first spill, and the last"
    spills = [r for r in caplog.records if "system memory" in r.getMessage()]
    assert [r.levelno for r in spills] == (
        [logging.WARNING] + [logging.DEBUG] * 6 + [logging.WARNING]
    )


def full_card_window(cuda, monkeypatch, others_mb, *, count=8, budget=4, **wire):
    """Batches of 100 MiB an item on an 8 GiB card, where `others_mb(done)` is
    what other programs hold after `done` batches."""
    seen = []
    monkeypatch.setattr(
        memory,
        "_nvml_memory",
        lambda: (max(0, 8192 - others_mb(len(seen)) - cuda.reserved // MIB), 8192),
    )
    inner = caching_impl(cuda, [100])

    def predict(inputs):
        seen.append(len(inputs))
        return inner.predict(inputs)

    impl = SimpleNamespace(predict=predict)
    wire = {"mb": 100 * budget, "device_reserve_mb": 1_024, **wire}
    payload = run_items(impl, count, unit_budget=budget, **wire)
    return seen, payload


def test_a_card_another_program_fills_releases_the_pool_and_sizes_again(
    spill_host, monkeypatch
):
    """After the first batch of 4 another program leaves 92 MiB free beside our
    400 MiB pool. The release makes that 492: under the 1024 reserve, so the
    next batch is one item. The rest fits beside it: no second release."""
    seen, payload = full_card_window(
        spill_host, monkeypatch, lambda done: 7_700 if done else 1_000
    )
    assert seen[:2] == [4, 1]
    assert spill_host.empty_cache_calls == 1
    second = payload["measurements"][1]
    assert second["regrow_after"] == memory.SHRINK_RELEASE
    assert second["free_mb"] == 492, "read after the release"
    assert second["clamped"]["to_units"] == 1


def test_a_full_card_releases_the_pool_at_a_windows_start(spill_host, monkeypatch):
    others = [1_000]
    full_card_window(spill_host, monkeypatch, lambda done: others[0], count=4)
    others[0] = 7_700
    seen, _ = full_card_window(spill_host, monkeypatch, lambda done: others[0], count=4)
    assert (seen[0], spill_host.empty_cache_calls) == (1, 1)
    others[0] = 1_000
    seen, _ = full_card_window(spill_host, monkeypatch, lambda done: others[0], count=4)
    assert seen == [4], "full size once the memory is back"


def test_each_time_another_program_fills_the_card_the_pool_is_released(
    spill_host, monkeypatch
):
    """Taken, given back and taken again, once per window of one batch."""
    others = [1_000]
    first = []
    for held in (1_000, 7_700, 1_000, 7_700, 7_700):
        others[0] = held
        seen, payload = full_card_window(
            spill_host, monkeypatch, lambda done: others[0], count=4
        )
        first.append((seen[0], payload["measurements"][0].get("regrow_after")))
    taken = (1, memory.SHRINK_RELEASE)
    assert first == [(4, None), taken, (4, memory.GROWTH_RELEASE), taken, (1, None)]


@pytest.mark.parametrize(
    "case, before, others_mb, mb",
    [
        ("released", 1_000, 7_700, 400),
        ("512 MiB free", 1_000, 7_280, 400),
        ("no price", 1_000, 7_700, 0),
        ("a spill persists", 1_000, 7_700, 400),
        ("our own pool filled it", 7_700, 7_700, 400),
        ("Linux", 1_000, 7_700, 400),
    ],
)
def test_the_full_card_release_needs_a_card_filled_by_another_program(
    spill_host, monkeypatch, case, before, others_mb, mb
):
    """400 MiB of pool; `before` is what others held at the first reading."""
    monkeypatch.setattr(memory, "spill_capable", lambda: case != "Linux")
    others = [before]
    full_card_window(
        spill_host, monkeypatch, lambda done: others[0], count=4, budget=4, mb=400
    )
    spill_host.reserved = 400 * MIB
    monkeypatch.setattr(packing, "_spill_persists", case == "a spill persists")
    released = spill_host.empty_cache_calls
    others[0] = others_mb
    full_card_window(
        spill_host, monkeypatch, lambda done: others[0], count=1, budget=4, mb=mb
    )
    assert spill_host.empty_cache_calls - released == (case == "released")


def test_a_spill_restarts_the_record_of_free_memory(spill_host, monkeypatch):
    """A pool of 800 with 600 on the card reads 200 more than there is. Counted
    as memory another program took, that and a drift of 60 would release."""
    monkeypatch.setattr(packing, "_most_room_mb", 800)
    monkeypatch.setattr(memory, "releasable_pool_mb", lambda: 400)
    assert packing._spilled(200, divisible=True)
    spill_host.reserved = 400 * MIB
    for free_mb in (200, 140):
        live = packing.LiveBudget(4, free_mb, "nvml", None, None)
        assert not packing.release_full_card(live, 400)


def test_a_small_spill_that_outlives_its_release_warns_once(spill_host, caplog):
    """Live memory 100 MiB past the card, in batches of two."""

    def predict(inputs):
        spill_host.reserved = spill_host.allocated = (8192 + 100) * MIB
        spill_host.peak_reserved = spill_host.reserved
        return [None] * len(inputs)

    impl = SimpleNamespace(predict=predict)
    with caplog.at_level(logging.DEBUG, logger="inferio_worker.packing"):
        payloads = [run_items(impl, 2, unit_budget=2, mb=0) for _ in range(3)]
    assert all(m["spilled"] for p in payloads for m in p["measurements"])
    assert spill_host.empty_cache_calls == 1
    spills = [r for r in caplog.records if "system memory" in r.getMessage()]
    assert [r.levelno for r in spills] == [logging.WARNING] + [logging.DEBUG] * 2


def test_metal_packs_dense_text_at_the_padded_length():
    class Counted(Recorder):
        def processed_tokens(self, inputs):
            return [180, 400, 180]

    model = Counted()
    inputs = [PredictionInput(data={"text": c * 400}) for c in "abc"]
    with mps_host(available_mb=8_000):
        payload = packing.run_window(
            model, inputs,
            grant(unit_budget=500, unit="token", aggregation="max-times-count"),
        )
    # Each input fits. Padding a neighbour to the longest one would cost 800.
    assert model.batches == [[inputs[1]], [inputs[0], inputs[2]]]
    assert [m["units"] for m in payload["measurements"]] == [400, 360]


@pytest.mark.parametrize(
    "max_padding, batches",
    [
        (None, [[384] * 20 + [1024] + [384] * 20 + [1024]]),
        (2.0, [[1024, 1024, 384, 384], [384] * 38]),
        (1.2, [[1024, 1024], [384] * 40]),
    ],
)
def test_an_impl_that_pads_its_text_side_bounds_the_mix_of_image_sizes(
    fake_torch, max_padding, batches
):
    """Two 1024 px images among forty of 384 px pad every image to 1,024
    tokens: 5.5 times the summed pixels the batch is priced at."""
    side = [384] * 20 + [1024] + [384] * 20 + [1024]
    inputs = [PredictionInput(data=i, file=png_bytes(n, n)) for i, n in enumerate(side)]
    model = Recorder()
    if max_padding is not None:
        model.max_padding = max_padding
    payload = packing.run_window(
        model, inputs,
        grant(unit_budget=20_000_000, unit="pixel", aggregation="sum"),
    )
    ran = [[side[entry.data] for entry in batch] for batch in model.batches]
    assert ran == batches
    assert payload["outputs"] == list(range(42))
    assert [m["units"] for m in payload["measurements"]] == [
        sum(n * n for n in batch) for batch in batches
    ]


@pytest.mark.parametrize(
    "module, impl, limit", [
        ("qwen3_vl", "Qwen3VLEmbeddingModel", 2.0),
        ("nemotron_embed_vl", "NemotronEmbedVLModel", 1.2),
    ],
)
def test_the_impls_measured_to_overrun_their_price_bound_padding(module, impl, limit):
    """Nemotron's peak follows the padded length: at 2.0 it was 1.9 times the
    price."""
    cls = getattr(importlib.import_module(f"inferio.impl.{module}"), impl)
    assert getattr(cls, packing.MAX_PADDING_ATTR) == limit


def test_a_cuda_worker_packs_dense_text_at_the_processed_length(fake_torch):
    """Digits tokenize at about one token per byte, so a byte price of 103
    can run as 400 tokens. Priced by bytes, all three share one batch padded
    to 1,200 tokens against a budget of 500."""

    class Counted(Recorder):
        def processed_tokens(self, inputs):
            return [180, 400, 180]

    model = Counted()
    inputs = [PredictionInput(data={"text": c * 400}) for c in "abc"]
    payload = packing.run_window(
        model, inputs,
        grant(unit_budget=500, unit="token", aggregation="max-times-count"),
    )
    assert model.batches == [[inputs[1]], [inputs[0], inputs[2]]]
    assert [m["units"] for m in payload["measurements"]] == [400, 360]


@pytest.mark.parametrize(
    "counter",
    [None, RuntimeError("private input"), [400]],
    ids=["absent", "raises", "short"],
)
def test_without_a_usable_count_a_cuda_worker_keeps_the_byte_price(
    fake_torch, monkeypatch, caplog, counter
):
    """An impl with no counter is priced by bytes. A counter that fails is
    warned about once per process."""
    monkeypatch.setattr(packing, "_token_count_warned", False)

    class Model(Recorder):
        pass

    if counter is not None:
        def processed_tokens(self, inputs):
            if isinstance(counter, Exception):
                raise counter
            return counter

        Model.processed_tokens = processed_tokens

    inputs = [PredictionInput(data={"text": "x" * 400}) for _ in range(2)]
    with caplog.at_level(logging.WARNING, logger=packing.logger.name):
        for _ in range(2):
            model = Model()
            payload = packing.run_window(
                model, inputs,
                grant(unit_budget=500, unit="token", aggregation="max-times-count"),
            )
            assert model.batches == [inputs]
            assert [m["units"] for m in payload["measurements"]] == [204]
    warned = [r for r in caplog.records if "token count" in r.getMessage()]
    assert len(warned) == (0 if counter is None else 1)
    assert "private input" not in caplog.text


# --- Grant fields `fixed_allocated_mb` and `device_reserve_mb` ---


@pytest.mark.parametrize(
    "fixed_allocated_mb, held_mb, units",
    [
        (800, 800, 10),
        (800, 400, 6),
        (None, 800, 8),
        (0, 800, 8),
        (1_200, 800, 8),
        (True, 800, 8),
        (-800, 800, 8),
    ],
)
def test_a_gpu_worker_credits_its_held_fixed_part_at_the_grants_margin(
    fake_torch, monkeypatch, fixed_allocated_mb, held_mb, units
):
    """WP2-6f. The grant prices an 800 MiB fixed part at 1000 driver MiB
    (margin 1.25). Holding all 800 since load, with no pool slack and exactly
    the 1250 MiB the ten units add free, the batch is not cut. Holding 400
    covers 500: 1750 spendable, 6 units. Without a usable
    `fixed_allocated_mb` (an older orchestrator, 0, above `fixed_mb`,
    malformed) the held MiB count one for one, as before: 1050 of 1250, 8.
    """
    monkeypatch.setattr(memory, "_allocated_at_load_mb", 300)
    fake_torch.allocated = fake_torch.reserved = (300 + held_mb) * MIB
    fake_torch.free = 1_250 * MIB
    wire = grant(unit_budget=10, mb=2_250, fixed_mb=1_000)
    if fixed_allocated_mb is not None:
        wire["fixed_allocated_mb"] = fixed_allocated_mb
    model = Recorder()
    payload = packing.run_window(model, items(10), wire)
    assert len(model.batches[0]) == units
    assert ("clamped" in payload["measurements"][0]) is (units < 10)


@pytest.mark.parametrize(
    "source, gtt_free_mb, converts",
    [
        ("nvml", None, True),
        ("torch", None, True),
        ("amdgpu-sysfs", None, True),
        ("amdgpu-sysfs", 4_000, False),
        ("mps", None, False),
        ("ram", None, False),
    ],
)
def test_only_a_discrete_gpu_reading_converts_the_held_fixed_part(
    monkeypatch, source, gtt_free_mb, converts
):
    """An APU (GTT backed by RAM), a Mac and a RAM-priced worker keep the one
    for one credit (CPU keeps its window-RSS credit): the field changes
    nothing there."""
    unified = source == "mps" or gtt_free_mb is not None
    reading = memory.FreeReading(
        1_250, 24_000, source,
        ram_total_mb=64_000 if source == "mps" else None,
        ram_available_mb=64_000 if unified else None,
        gtt_free_mb=gtt_free_mb,
    )
    monkeypatch.setattr(memory, "free_total_reading", lambda: reading)
    monkeypatch.setattr(memory, "releasable_pool_mb", lambda: 0)
    monkeypatch.setattr(memory, "held_since_load_mb", lambda: 800)
    monkeypatch.setattr(memory, "mac_pages_at_last_reading", lambda: False)
    without = packing.clamp_to_live_memory(10, 2_250, fixed_mb=1_000)
    with_field = packing.clamp_to_live_memory(
        10, 2_250, fixed_mb=1_000, fixed_allocated_mb=800
    )
    assert with_field.units == (10 if converts else without.units)
    assert without.units < 10


def pressure_window(fake_torch, monkeypatch, *, count, take_mb, free_mb=6_000, **wire):
    """A worker holding a 12000 MiB pool around a 2000 MiB model (10000 of
    slack), 6000 MiB free, 2000 MiB per item. After the first batch another
    program takes `take_mb`. A batch reuses slack before growing the pool,
    and what `empty_cache` returns shows up as free memory."""
    fake_torch.allocated = 2_000 * MIB
    fake_torch.reserved = fake_torch.peak_reserved = 12_000 * MIB
    fake_torch.free = free_mb * MIB
    release = fake_torch.empty_cache

    def empty_cache():
        before = fake_torch.reserved
        release()
        fake_torch.free += before - fake_torch.reserved

    monkeypatch.setattr(fake_torch, "empty_cache", empty_cache)
    seen = []

    def batch(n):
        grow = max(0, 2_000 * n * MIB - (fake_torch.reserved - fake_torch.allocated))
        fake_torch.reserved += grow
        fake_torch.peak_reserved = max(fake_torch.peak_reserved, fake_torch.reserved)
        fake_torch.free -= grow
        if not seen:
            fake_torch.free -= take_mb * MIB
        seen.append(n)

    model = Recorder(on_batch=batch)
    payload = run_items(model, count, **wire)
    return model, payload


@pytest.mark.parametrize("reserve_mb, free_mb, take_mb", [(2_000, 6_000, 5_000), (8_000, 9_000, 8_000)])
def test_a_window_returns_its_idle_pool_when_another_program_takes_the_reserve(
    fake_torch, monkeypatch, reserve_mb, free_mb, take_mb
):
    """WP2-7c. Another program takes memory after the first batch: free
    crosses from at or above the reserve to 1000, below it. Before the second
    batch the pool holds 6000 more than that batch's 4000, so it is released;
    the batch regrows 4000 and free ends at 7000 instead of 1000. Batch sizes
    are unchanged, and the third batch, with no excess left in the pool,
    releases nothing, even while free (7000) is still below an 8000 reserve:
    the 4000 the pool keeps covers it."""
    model, payload = pressure_window(
        fake_torch, monkeypatch, count=6, take_mb=take_mb, free_mb=free_mb,
        unit_budget=2, mb=4_000, device_reserve_mb=reserve_mb,
    )
    assert [len(batch) for batch in model.batches] == [2, 2, 2]
    assert fake_torch.empty_cache_calls == 1
    first, second, third = payload["measurements"]
    assert second["regrow_after"] == "shrink" and second["regrow_mb"] == 4_000
    assert second["free_mb"] == 11_000, "the reading includes what was released"
    assert "regrow_after" not in third
    assert all("clamped" not in m for m in payload["measurements"])
    assert fake_torch.free == 7_000 * MIB


@pytest.mark.parametrize(
    "case",
    ["no field", "zero", "at the reserve", "below from the start", "one batch",
     "small excess", "blind"],
)
def test_the_pressure_release_needs_a_crossing_an_excess_and_a_second_batch(
    linux_cuda, monkeypatch, case
):
    """Without the field (an older orchestrator) or with 0, nothing changes.
    Free at the reserve is no pressure. Free already below it when the window
    started (and the first batch of any window) is the ledger's, which
    debounces its own trims. A pool only 100 MiB over the next batch's need,
    or a memory-blind grant, keeps it."""
    wire = {"unit_budget": 2, "mb": 4_000, "device_reserve_mb": 2_000}
    count, take_mb, free_mb = 6, 5_000, 6_000
    if case == "no field":
        del wire["device_reserve_mb"]
    elif case == "zero":
        wire["device_reserve_mb"] = 0
    elif case == "at the reserve":
        take_mb = 4_000
    elif case == "below from the start":
        take_mb, free_mb = 0, 1_000
    elif case == "one batch":
        count, free_mb = 2, 0
    elif case == "small excess":
        wire["mb"] = 9_900
    elif case == "blind":
        wire["mb"] = 0
    model, payload = pressure_window(
        linux_cuda, monkeypatch, count=count, take_mb=take_mb, free_mb=free_mb,
        **wire,
    )
    assert linux_cuda.empty_cache_calls == 0
    assert all("regrow_after" not in m for m in payload["measurements"])


def test_a_window_releases_for_another_program_once(linux_cuda, monkeypatch):
    """Free crosses below the reserve, the pool is released; free recovers,
    the pool grows 4000 past the next batch's need, and free crosses below
    again, 500 MiB deeper than the first time (past the cross-window hold):
    the window does not release twice."""
    linux_cuda.allocated = 2_000 * MIB
    linux_cuda.reserved = 12_000 * MIB
    linux_cuda.free = 6_000 * MIB
    steps = iter([1_000, 9_000, 500, 500])

    def batch(n):
        linux_cuda.reserved = max(linux_cuda.reserved, linux_cuda.allocated + 2_000 * MIB)
        free = next(steps)
        if free == 500:
            linux_cuda.reserved = linux_cuda.allocated + 6_000 * MIB
        linux_cuda.free = free * MIB

    run_items(Recorder(on_batch=batch), 4, unit_budget=1, mb=2_000, device_reserve_mb=2_000)
    assert linux_cuda.empty_cache_calls == 1


@pytest.mark.parametrize("second_source, releases", [("nvml", True), ("torch", False)])
def test_a_crossing_is_read_within_one_free_source(
    fake_torch, monkeypatch, second_source, releases
):
    """9000 MiB free by NVML, then 1000: a crossing below the 2000 reserve.
    The same 1000 from `mem_get_info` after NVML stopped answering compares
    two sources, which is no crossing."""
    fake_torch.allocated = 2_000 * MIB
    fake_torch.reserved = 12_000 * MIB
    readings = iter([
        memory.FreeReading(9_000, 24_000, "nvml"),
        memory.FreeReading(1_000, 24_000, second_source),
        memory.FreeReading(11_000, 24_000, second_source),
    ])
    monkeypatch.setattr(memory, "free_total_reading", lambda: next(readings))
    run_items(Recorder(), 4, unit_budget=2, mb=4_000, device_reserve_mb=2_000)
    assert fake_torch.empty_cache_calls == (1 if releases else 0)


def test_a_discrete_gpu_counts_free_memory_above_the_device_reserve(fake_torch):
    """3000 MiB free against a 2000 MiB reserve leaves 1000 for a 2000 MiB
    grant of 4 units: 2. The reported free is the reading itself. Without the
    field the budget stands, as before."""
    fake_torch.free = 3_000 * MIB
    live = packing.clamp_to_live_memory(4, 2_000, device_reserve_mb=2_000)
    assert live.units == 2
    assert live.free_mb == 3_000 and live.clamped["free_mb"] == 3_000
    assert packing.clamp_to_live_memory(4, 2_000).units == 4
    payload = run_items(Recorder(), 4, mb=2_000, device_reserve_mb=2_000)
    assert payload["measurements"][0]["free_mb"] == 3_000
    assert payload["measurements"][0]["clamped"]["to_units"] == 2


@pytest.mark.parametrize("source, gtt", [("mps", None), ("ram", None), ("amdgpu-sysfs", 4_000)])
def test_the_device_reserve_is_a_discrete_gpus_only(monkeypatch, source, gtt):
    """A Mac, a RAM-priced worker and an APU keep their own reserve rules:
    `device_reserve_mb` leaves their clamp as it was."""
    reading = memory.FreeReading(
        3_000, 24_000, source,
        ram_total_mb=64_000 if source == "mps" else None,
        ram_available_mb=64_000 if source == "mps" or gtt else None,
        gtt_free_mb=gtt,
    )
    monkeypatch.setattr(memory, "free_total_reading", lambda: reading)
    monkeypatch.setattr(memory, "releasable_pool_mb", lambda: 0)
    monkeypatch.setattr(memory, "held_since_load_mb", lambda: 0)
    monkeypatch.setattr(memory, "mac_pages_at_last_reading", lambda: False)
    assert packing.clamp_to_live_memory(4, 2_000, device_reserve_mb=2_000).units == 4


def test_free_memory_below_the_device_reserve_does_not_come_off_the_pool(monkeypatch):
    """1000 MiB free under a 2000 MiB device reserve counts as no free
    memory, not as 1000 owed: the 3000 MiB releasable pool still buys 3 of
    4 units of a 4000 MiB grant (2 if the shortfall came off the pool)."""
    reading = memory.FreeReading(1_000, 24_000, "nvml")
    monkeypatch.setattr(memory, "free_total_reading", lambda: reading)
    monkeypatch.setattr(memory, "releasable_pool_mb", lambda: 3_000)
    monkeypatch.setattr(memory, "held_since_load_mb", lambda: 0)
    assert packing.clamp_to_live_memory(4, 4_000, device_reserve_mb=2_000).units == 3


def test_a_pressure_release_is_not_repeated_until_the_pressure_deepens(
    fake_torch, monkeypatch
):
    """After a release made at 1000 MiB free, a later window starts at 9000,
    above an 8000 reserve, and crosses below it after its first batch. Its
    one-item second batch (1700 of a 3400 MiB grant for two) finds 2300 MiB
    of excess in a 6000 MiB pool. For 30 s that is not released unless free
    falls 256 below 1000 (745 is not enough, 744 is); after 30 s it is. The
    grant stays above 80 % of the slack, so the window-start shrink never
    runs."""
    pressure_window(
        fake_torch, monkeypatch, count=6, take_mb=8_000, free_mb=9_000,
        unit_budget=2, mb=4_000, device_reserve_mb=8_000,
    )
    assert fake_torch.empty_cache_calls == 1
    assert packing._pressure_release[0] == 1_000

    def window(drop_mb):
        fake_torch.reserved = 6_000 * MIB
        fake_torch.free = 9_000 * MIB
        # The pool has run batches of two: its first batch is no growth.
        monkeypatch.setitem(memory._release_state, "largest_units", 2)

        def batch(n):
            fake_torch.free = drop_mb * MIB

        run_items(
            Recorder(on_batch=batch), 3, unit_budget=2, mb=3_400,
            device_reserve_mb=8_000,
        )
        return fake_torch.empty_cache_calls

    assert window(7_000) == 1, "held: the same pressure"
    assert window(745) == 1, "held: 255 deeper"
    assert window(744) == 2, "free fell 256 below the last release"
    assert packing._pressure_release[0] == 744
    assert window(4_000) == 2
    floor, stamp = packing._pressure_release
    packing._pressure_release = (floor, stamp - packing.SHRINK_RESIDUAL_HOLD_S)
    assert window(4_000) == 3, "the hold expired"


@pytest.mark.parametrize("held_mb, releases", [(1_000, True), (0, False)])
def test_the_pressure_release_prices_the_next_batch_less_its_held_fixed_part(
    monkeypatch, held_mb, releases
):
    """A 3000 MiB grant for two units with 1000 fixed. Holding that fixed
    part, the next two-unit batch needs 2000 of a 2300 MiB pool: 300 to spare,
    released. Holding nothing, it needs all 3000 and the pool stays."""
    monkeypatch.setattr(memory, "releasable_pool_mb", lambda: 2_300)
    monkeypatch.setattr(memory, "unreturnable_split_mb", lambda: 0)
    monkeypatch.setattr(memory, "empty_cache", lambda trigger: True)
    live = packing.LiveBudget(2, 500, "nvml", None, None, None, held_mb)
    assert packing.release_under_pressure(
        live, 2_000, 2_000, 3_000, 1_000, 2, 2
    ) is releases


@pytest.mark.parametrize("source, gtt", [("mps", None), ("ram", None), ("amdgpu-sysfs", (4_000, 64_000))])
def test_the_pressure_release_is_a_discrete_gpus_only(monkeypatch, source, gtt):
    """A Mac, a RAM-priced worker and an APU keep their own reserve rules."""
    monkeypatch.setattr(memory, "releasable_pool_mb", lambda: 10_000)
    monkeypatch.setattr(memory, "unreturnable_split_mb", lambda: 0)
    calls = []
    monkeypatch.setattr(memory, "empty_cache", lambda trigger: calls.append(trigger) or True)
    live = packing.LiveBudget(2, 1_000, source, None, None, gtt)
    assert not packing.release_under_pressure(live, 6_000, 2_000, 4_000, 0, 2, 2)
    discrete = live._replace(free_source="nvml", gtt_mb=None)
    assert packing.release_under_pressure(discrete, 6_000, 2_000, 4_000, 0, 2, 2)
    assert calls == [memory.SHRINK_RELEASE]


def test_a_sum_window_after_a_partial_oom_runs_no_costlier_set(fake_torch):
    """L1. Room for 500 units. The first batch (100+100+400+400) loses 1000
    and 800 to OOM and runs in pairs and singles, so some pair ran: none
    costs less than 200. Bounding the rest of the window at 200 runs each 400
    alone. Counting items only, the next pair (400+400) fails again."""

    class Model:
        def chunk(self, inputs):
            if sum(entry.data for entry in inputs) > 500:
                raise RuntimeError("allocation failed")
            return [entry.data for entry in inputs]

        def predict(self, inputs):
            return impl_utils.run_with_oom_retry(
                self.chunk, inputs, oom_exceptions=RuntimeError
            )

    sides = [10, 10, 20, 20, 20, 20, 10, 10]
    inputs = [PredictionInput(data=n * n, file=png_bytes(n, n)) for n in sides]
    payload = packing.run_window(
        Model(), inputs,
        grant(unit_budget=1_000, unit="pixel", aggregation="sum"),
    )
    assert payload["outputs"] == [n * n for n in sides]
    first, *rest = payload["measurements"]
    assert first["oom"] and first["items"] == 4
    assert [m["items"] for m in rest] == [1, 1, 2]
    assert all("oom" not in m for m in rest)
