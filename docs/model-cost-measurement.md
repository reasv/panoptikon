# Measuring a model's cost dimension

How to fill in a new (or re-priced) model's `metadata.cost` block in
`python/inferio/config/inference.toml`. Runnable end to end by an agent on any
machine with a GPU; nothing here is specific to one host. What the keys mean:
`docs/batch-calibration-design.md`, "Model metadata additions".

## 1. Prerequisites

1. The dev venv: `python/.venv` (`uv sync` in `python/`), used below as `$V`.
2. The model's weights downloaded and the impl importable — probe once at
   `--batches 1` and fix load errors before measuring anything.
3. A corpus with a manifest, generated deterministically:

   ```bash
   V=python/.venv/bin/python; T=tools/calibration-protocol
   $V $T/corpus.py --tier ramp --scale 8 --out $T/results/corpus/ramp8
   ```

   Pick the tier whose items are the shape the model really receives, and probe
   **one group** of it (`--group`): a `pixel` slope is only comparable to
   another fit over the same group. `ramp`/`ramp8` (1024² JPEG) for image
   models, `text --group txt-1k` for text, `ocr --group scan-1240x1754` for
   OCR, `pixmix --group img-1mp` for tiled VLMs, `audio --group wav-30s` with
   `--mode audio-npy` for `whisper`/`clap` — and for `clap` also
   `--audio-sample-rate 48000`, matching that group's declared
   `input_spec.opts.sample_rate`: the flag defaults to the handler's 16 000,
   and nothing in the `.npy` carries a rate, so a mismatch is not raised
   anywhere — it just prices and embeds the wrong audio. `--list-tiers` has
   the rest.
4. A GPU with nothing else on it. Stop whatever else holds VRAM, confirm the
   GPU reads idle, and run one probe process per GPU — never two.

## 2. Probe

```bash
$V $T/ceiling_probe.py --model <group>/<inference_id> \
   --corpus $T/results/corpus/<tier>/manifest.json [--group <corpus group>] \
   --device 0 --batches 1,2,4,8,16,32,64,128,256,512 \
   --repeats 2 --warmup 1 --empty-cache-between-sizes \
   --out /tmp/<inference_id>.json
```

`--repeats 2` so one slow first batch cannot set the slope, `--warmup 1` to pay
lazy init outside the measurement, `--empty-cache-between-sizes` so each size
starts from a released allocator rather than the previous size's cached blocks
— without it `peak_reserved_mb` measures the pool, not the batch. Shorten the
ladder where a larger batch is meaningless; extend it past 512 in a second run
when nothing in the ladder failed and you need the real ceiling.

## 3. Read the result

Fields: `tools/calibration-protocol/README.md`, "The probe's output". Only rows
with `ran_whole_batch: true` count; where you read a ladder by hand — the bend,
the ceiling — take the **worst** of a size's two repeats.

- **Slope.** `fit.slope_mb_per_unit` (`fit.basis` reads `peak_allocated_mb`):
  Theil–Sen over `(units, peak_allocated_mb)` for every whole row, the
  estimator and the currency the ledger itself fits. Read it as measured. Do
  **not** seed from `fit_reserved`, the same fit over `delta_mb`: reserved is a
  caching high-water mark, 1.0–1.5× steeper per model and size, and a repeated
  sweep reproduced `peak_allocated_mb` across runs to within 3 MiB and
  `delta_mb` not at all.
- **Linear or not.** `max |residual| / measured` over the ladder, under 5 % =
  linear. If it is not, say where it bends and take the stable marginal (the
  slope over the flat part) for the seed; an early step still seeds safely
  because the seed is small.
- **Ceiling.** The first batch that did not run whole, and *why*: `oom` with an
  `oom_class`, `absorbed_halvings > 0` (the impl swallowed an OOM), or
  `index_limit_events > 0` (a kernel's 32-bit element index, not memory — it
  can land with the whole GPU free). Record both.

## 4. Choose `seed_units`

The seed sets the initial price per unit and the default batch target on
unknown hardware. Derive it from a fixed growth budget of B = 2048 MiB
(`SEED_BUDGET_MB` in `panoptikon/src/inferio/cost.rs`).

```
seed_units = max(1, floor(B / slope))
```

rounded **down** to a round figure in the unit — `item`: the nearest lower of
1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 96, 128, 192, 256; `pixel`/`token`:
two significant digits — then capped at the largest whole batch **stated in the
id's own unit**: the `units` field of that batch record, never its item count.
Never above that cap, whatever the arithmetic says.

One worked example per unit, from a measured sweep:

- `item`/`count` — `doctr/db_resnet50_parseq`, slope 8.0 MiB/item:
  `floor(2048 / 8.0)` = 256 → figure 256. Largest whole batch 128 items = **128
  units**, so the seed is capped to 128.
- `pixel`/`sum` — `clip/qwen3-vl-embedding-2b` at bf16 (epoch 3), slope 0.000190369 MiB/px:
  `floor(2048 / 0.0001903693)` = 10 758 037 → 10 000 000 px. Its largest whole
  batch is 64 images of 1 048 576 px, and `sum` prices it Σ px = **67 108 864
  units**, not 64, so the cap does not bind.
- `token`/`max-times-count` — `textembed/all-MiniLM-L6-v2`, slope 0.0158922
  MiB/token: `floor(2048 / 0.0158922)` = 128 868 → 120 000 tokens. Largest
  whole batch 512 texts whose longest is 259 tokens, and `max-times-count`
  prices it max × count = 259 × 512 = **132 608 units**, so 120 000 fits under
  it. (A `pixel` id priced `max-times-count` reads the same way: max px ×
  count.)

If the derived value equals the id's group `seed_units`, write nothing: the
group default already says it. A `unit = "none"` model takes no seed.

### Optional `metadata.cost.opening_units`

Set this positive integer to give a discrete GPU a different initial batch
target in the same units. A local or shipped working size takes precedence.
A cost estimate alone leaves the target in force. CPU and unified-memory
devices always use the seed when they lack a working size.

For example, Florence 2 targets 16 items on a discrete GPU and keeps a seed
of 4. The design price remains 2048 / 4 = 512 MiB per item. With no measured
batch or usable fit, the first grant stays at or below 4 items. Each clean
measurement then allows up to twice the largest measured batch as the
replica works toward 16. Memory limits and cold-start item caps still apply.

## 5. Choose the per-item cap: `canvas_pixels` (`pixel`) or `max_tokens` (`token`)

The canvas of a `pixel`-priced model is the maximum number of pixels one
input can cost it after preprocessing. Read it off the impl or its processor
(including any thumbnail tile, a `max_pixels` or a detector's `canvas_size²`) and record in
a comment where it comes from. Omit it when the canvas travels with the
weights: the worker reads the loaded impl's own attribute and reports it, which
stays version-correct where a guess here would override it.

For `pixel`/`sum` models using Nemotron VL's dynamic grid selection, declare
`tile_grid = { size = 512, max_tiles = 6, thumbnail = true }` with the actual
processor values. The host, worker and ceiling probe compute the area of
the selected tiles from the input dimensions. `size` is the positive tile
edge in pixels and `max_tiles` is 1–64 before the optional thumbnail. The
derived canvas must fit in a positive 32-bit unsigned integer. If you also
declare `canvas_pixels`, it must match that canvas. The shipped Nemotron
model can use six tiles plus a thumbnail, so its canvas is 1,835,008.
It moved to epoch 3 because a small image can also need all seven tiles.
When changing processor settings, update the grid and the epoch together.
Check both small and large inputs with `pixmix` before shipping new fits.

An `item`/`count` model declares none even when its preprocess resizes to a
fixed canvas: `canvas_pixels` is read only for a `pixel` model and ignored
elsewhere, and would cap nothing anyway, since every input already costs one
unit. If such an id is reclassified to `pixel`, its canvas is the fixed square
its preprocess resizes to: for the openclip ids from 224² = 50 176 px to
448² = 200 704 px; 448² for the WD v3 taggers, 768² = 589 824 px for
Florence-2, 1024² = 1 048 576 px for docTR detection (`db_resnet50`).

A `token`-priced model's twin is `max_tokens`, the most tokens of one input
that ever reach the GPU at once (a sequence window, a processor's own
`MAX_LENGTH`), read and omitted under exactly the same rules — MiniLM's 256
ships in its downloaded config, so the load report is what states it.

**A declared cap obliges the impl** to bound its own batch tensor to that area
or that window per item before it pads — check that before declaring one.
Declaring or changing either re-denominates what one unit *is*, so bump
`metadata.cost.epoch` in the same commit. Changes to `seed_units` or
`opening_units` alone preserve the unit and need no epoch bump.

## 6. Where each key goes

`unit`, `aggregation`, `epoch`, `seed_units`, `opening_units`, `canvas_pixels`, `tile_grid` and `max_tokens`
all live under `[group.G.metadata.cost]`, overlaid key by key by a
`metadata.cost.<key>` line on the id. Put a figure on the **group** when it is
true of the whole group, on the **id** when it deviates. `seed_units`,
`opening_units`, `canvas_pixels`, `tile_grid` and `max_tokens` depend on the unit. An id
that changes `unit` inherits none of these figures.

## 7. Record it, then test

In the PR, one table row per measured id — id, unit, slope (MiB/unit),
`B / slope`, seed chosen, group default, largest whole batch — plus the probe
JSON's path, the corpus group it was measured on, and the linear/nonlinear
verdict. A slope with no corpus group named cannot be checked later.

```bash
cargo test -p panoptikon --bin panoptikon inferio::cost
cargo test -p panoptikon --bin panoptikon resources
$V -m pytest tests -q            # from python/
```

`inferio::cost::shipped_registry_is_fully_classified` is the one that fails if
a new id has no valid cost declaration.

## 8. Producing a shipped baseline

A measured slope also belongs in a **shipped baseline** — a profile in
`python/inferio/config/calibration/`, which prices a model's first window on a
machine that has measured nothing yet. That directory's README is the file
format; this is how the rows in it are produced.

**Baselines are measured on Linux, with CUDA or ROCm.** The slope travels between
platforms wherever the same kernels run — a Windows host fitted
`tags/wd-vit-tagger-v3` at 29.8594 MiB/item against this host's 29.8587, a
difference of 0.7 KiB per item — while the base does not: the same model's
base read `free_delta` 845 MiB on Windows against NVML's 964 here. So the
Windows rows are **generated from the Linux/CUDA measurement**, and say so.
A ROCm row is never copied: the rocm extra is Linux-only, and a CUDA slope
never prices a ROCm lookup (`backend` is in the key).

1. **Measure.** Run the S2 leg for the id (`tools/calibration-protocol/`,
   `legs.py`): a leg drives real windows, so its
   `calibration.after.toml` carries `base_mb`, `base_method`, the fitted
   slope, `residual_mb` and `samples` — everything a row needs. Section 2's
   `ceiling_probe.py` gives the slope alone, on a stated corpus group, and is
   the ground-truth cross-check on it, not a source of rows.
2. **Allowlist the ids whose kernels are the same on Windows**, in the
   registry, on the id:

   ```toml
   metadata.cost.platform_copies = ["windows"]
   ```

   Per **id**, never per group — the copy is a claim about one impl, and a
   group can mix them (`tags` holds both `wd_tagger` and `moondream_tagger`).
   Absent means do not copy, which is the default for everything. `windows` is
   the only accepted value: a cuda-keyed row can never answer an mps lookup.
   The key is free-form registry metadata, so the server ignores it and only
   `baselines.py` reads it.
3. **Generate**:

   ```bash
   V=python/.venv/bin/python; T=tools/calibration-protocol
   $V $T/baselines.py --store <leg>/calibration.after.toml \
      --out python/inferio/config/calibration/<name>.toml
   ```

   It refuses any row not measured on linux/cuda or linux/rocm, drops the
   local-authority fields, and for each allowlisted id's cuda row emits a
   second row with `platform = "windows"`, the Linux `base_mb`,
   `base_platform = "linux"`, the original `measured_at` and itself as
   `generator`. Rerunning it over its own output
   reproduces the file, so a baseline can be regenerated after a re-measure.

### What must not be copied

An id goes on the allowlist only when its impl runs the same kernels on both
platforms **and** its unit travels. Today these do not:

| Id | Why |
|---|---|
| `whisper/*` | `faster_whisper` is CTranslate2, not torch: it picks its compute type from `ctranslate2.get_supported_compute_types` per device, and finds cuDNN through `os.add_dll_directory` on Windows against `LD_LIBRARY_PATH` on Linux. It is `unit = "none"` and never priced anyway, so no row exists to copy |
| `doctr/dots_ocr` | loads with `attn_implementation = "flash_attention_2"` unconditionally. flash-attn is not a shipped dependency on any platform, so whether it is installed — and which build — is a per-host fact the key does not carry |
| any `token`-priced id (`tclip/qwen3-vl-embedding-*`, `textembed/*`) | the kernels travel but the unit does not: a token slope prices the batch's padding, and it fitted 13–49 % high on Windows and 1.28× apart between two legs of one host |

`base_platform` is the escape valve for the half that does not travel. It is
provenance — ignored by matching, absent on a measured row — and it is
reported on `GET /api/inference/metadata` beside `base_mb`, so a caller asking
"can this GPU load this model?" can tell a copied base from a measured one.
