# Shipped calibration baselines

This directory holds **shipped VRAM cost profiles** for the batch-calibration
system (`docs/batch-calibration-design.md`, "Calibration store"). It is read
by the Rust orchestrator (`panoptikon/src/inferio/calibration.rs`), never by
Python — it lives here because a baseline is the same kind of thing as the
model registry beside it: shipped, read-only, mtime-reloaded knowledge about
models. The registry loader only globs `*.toml` directly inside
`python/inferio/config/`, so this subdirectory is invisible to it.

Like the rest of `python/inferio/config/`, this is **not a user-owned
surface**: it ships with the binary and is replaced on upgrade. Locally
generated calibration lives in `<data_folder>/inferio/calibration.toml` and
overlays whatever is here.

How maintainers produce what goes here — measure on Linux/CUDA, generate the
Windows rows — is `docs/model-cost-measurement.md`, "Producing a shipped
baseline"; the tool is `tools/calibration-protocol/baselines.py`.

## What a profile is

Calibration learns a per-model memory cost model

```
memory ≈ base + slope × units
```

where *unit* is the model's declared cost dimension (`metadata.cost` in the
registry). A profile is one such fit for one model on one **GPU
architecture** in one software environment. It is a property of the kernels
that run and the software around them, not of a particular card or SKU, so a
5070 and a 5090 share one profile and differ only in budget.

A profile is a **prior, never ground truth**: the driver version is
deliberately not part of the key and `base` is driver-currency, so any profile
this machine did not generate is used with a widened safety margin until a few
local measurements confirm it, and it never grants growth beyond what this
machine has measured itself.

## File format

Any number of `*.toml` files, read in file-name order; later files win on an
identical key, as does a later baseline *directory* (a user registry dir's
`calibration/` subdirectory overrides the built-in one). `schema = 3`; a file
whose stamp is not exactly that — newer, older, or absent — is ignored whole.
Schema 3 keys the GPU by architecture rather than SKU name, and schema 2
denominated `slope_mb_per_unit` in **allocated** memory rather than
allocator-pool growth, so neither older schema is convertible. A single malformed `[[profile]]` costs only itself — it is
skipped with a warning naming its position in the file, and the rest of the
file still loads. Every `*_mb` quantity is **MiB** (1024², what `nvidia-smi
--format=nounits` and torch's memory statistics both speak).

```toml
schema = 3

[[profile]]
inference_id = "clip/ViT-H-14-378-quickgelu_dfn5b"
epoch        = 1                       # from metadata.cost.epoch; stale-epoch entries are ignored
arch         = "sm_120"                # GPU ARCHITECTURE — the key (see below)
gpu          = "NVIDIA GeForce RTX 5090"   # the SKU this was FIRST measured on.
                                       # Provenance: ignored by matching, and
                                       # kept from the first card when another
                                       # of the same architecture re-measures
platform     = "windows"               # windows | linux | macos
backend      = "cuda"                  # accelerator extra: cuda | rocm | mps | cpu
torch        = "2.7.1+cu128"           # full torch.__version__
dtype        = "fp16"                  # load precision actually in use; "unstated"
                                       # when the impl negotiates none and its
                                       # weights could not be read (a key value,
                                       # not an omission — see
                                       # docs/inferio-worker-protocol.md).
                                       # Rows with the older spelling "unknown"
                                       # no longer match and are re-measured
dtype_method = "inferred"              # selected | attribute | inferred | unstated:
                                       # how that precision was arrived at.
                                       # Diagnostic only — the key is `dtype`
unit         = "item"                  # denormalized from metadata, for readability
aggregation  = "count"

base_mb           = 4321               # load footprint, process-level
base_method       = "nvml"             # nvml | kfd | fdinfo | mps | rss |
                                       # free_delta | alloc_delta_measured |
                                       # alloc_delta.
                                       # The two alloc_delta spellings are two
                                       # formulas: the measured one charges the
                                       # context this process measured across
                                       # its first CUDA init, the other the
                                       # backend's fixed estimate
base_platform     = "linux"            # optional: the platform base_mb was
                                       # measured on, when that is not this
                                       # row's own `platform`. Present only on
                                       # a generated cross-platform copy;
                                       # ignored by matching, and reported on
                                       # `GET /api/inference/metadata` so a
                                       # reader of base_mb knows the figure was
                                       # measured elsewhere (see below)
slope_mb_per_unit = 0.79               # marginal cost per unit, MiB of
                                       # *allocated* memory (schema 2)
knee_units        = 512                # optional: the working batch size, the
                                       # smallest whose rate measured within
                                       # 10 % of the best. A run opens here
                                       # and measures the sizes next to it
                                       # from time to time; without it a run
                                       # opens at the model's seed
samples           = 38
residual_mb       = 96                 # fit scatter → confidence
measured_at       = "2026-07-30T00:00:00Z"
generator         = "panoptikon 0.1.7"
```

Lookup key: `(inference_id, epoch, arch, unit, aggregation, platform,
backend)`, plus `torch` and `dtype`. The torch string falls back one tier: an
exact match wins, otherwise the same `major.minor` matches (the local version
tag and the patch level are ignored; `backend` already encodes the CUDA/ROCm
family). `epoch` is the deliberate invalidation lever — bumped in the model's
registry metadata when an impl's memory behaviour changes without moving any
other key component. Stale entries are ignored, never deleted.

## The architecture key

`arch` is the GPU half of the key because memory per unit follows which
kernels run, and kernel choice follows compute capability rather than the SKU.
Four spellings, one per host family, and the host and the loaded worker derive
them the same way by construction:

| `arch` | Where it comes from |
|---|---|
| `sm_120` | CUDA: `sm_<major><minor>` from the compute capability — `nvidia-smi --query-gpu=compute_cap` on the host, `torch.cuda.get_device_capability` in the worker |
| `gfx1100` | ROCm: the ISA name — decoded from KFD's packed `gfx_target_version` on the host, `gcnArchName` with everything after `:` stripped in the worker |
| `apple-m3` | MPS: the chip family from the CPU brand string (`Apple M3 Max` → `apple-m3`) |
| `cpu` | A RAM-priced host |

On CUDA, ROCm and recognized Apple chips, the inventory can name the
architecture before the first load. The CPU and unknown devices rely on
the first worker report.

Qwen3-VL image epoch 4 and text epoch 5 enable sliced SDPA on Metal.
The bundled CUDA rows carry forward unchanged measurements because that
backend still runs the original attention code.

The M3 weight footprints in `apple-m3-macos-mps.toml` come from the
October 3, 2026 M3 Max image and text runs at `74276dc7` with Qwen3-VL
Embedding 2B and 8B in fp32. Those runs predated slicing. Do not copy
their slopes. A short-text fit underpriced one 8,192-token request by
a factor of eleven.

The 2B text row comes from the December 17 M3 Max run with sliced
attention at text epoch 5. The gateway measured ten distinct sizes
from 152 to 8,192 units. The largest allocated peak above load was
898 MiB. The profile includes the measured anchor and allocated-memory
fit so the first long request can be checked against room. It omits
the local sample ring and working size.

The same day, the gateway measured 13 distinct text sizes up to
8,192 tokens on the 8B model and seven image sizes from 65,536 to
1,841,449 pixels on each model. These runs used the M3 Max, fp32,
torch 2.7.1 and sliced attention. The largest sampled tensor growth
was 1,675 MiB for 8B text, 806 MiB for 2B images and 962 MiB for
8B images. The rows retain the fitted slope, residual and measured
reach. The worker pads text-only inputs on Metal in 64-token steps.

`gpu` is the SKU name, kept as **provenance** and ignored by matching. It is
the display name too, so `GET /api/inference/health` prints it. On ROCm it is
not read off any tool: the orchestrator derives it from kernel sysfs facts —
the GPU's KFD `gfx_target_version` and its VRAM total rounded to the nearest
GiB, giving `AMD gfx1100 (24 GB)` — so it is byte-identical on every host
carrying that silicon, where an amd-smi marketing name would have been
environment-dependent. A ROCm row otherwise differs only in the obvious
places: `platform = "linux"` (the rocm extra is Linux-only), `backend =
"rocm"`, `torch = "2.11.0+rocm7.2"`. `backend` keeps the two families apart on
its own: a cuda-keyed profile never answers a rocm lookup, whatever else
matches.

Nothing ROCm-keyed ships yet. `baselines.py` accepts linux/rocm rows as
measurements and never copies them to another platform; volunteers' local
stores, as below, are the other source.

## The platform rule

`platform` stays in the key: the base figure is platform-flavoured — on
Windows wd-vit's base read as `free_delta` 845 MiB where Linux read 964 from
NVML — and Windows takes different code paths in places, whisper's cuDNN
DLL branch, CTranslate2's device choice, flash-attention builds that are not
shipped there.

What does travel is the slope, wherever the kernels are the same: wd-vit
fitted **29.8594** MiB/item on Windows against Linux's **29.8587**. So
shipped Windows rows are **generated from the Linux measurement**, not
measured on Windows, for the ids the registry allowlists with
`metadata.cost.platform_copies`. A generated row carries the Linux `base_mb`
and states `base_platform = "linux"`, which is how a reader of `base_mb` —
"can this GPU load this model?" — knows the figure was measured elsewhere. An
id whose kernels differ per platform is never allowlisted, and neither is a
**token-priced** one: on Windows the `item`- and `pixel`-priced ids of `wd_tagger`, `openclip`, `doctr`, `clap`, `florence2` and the pixel side
of `qwen3-vl-embedding` / `nemotron-embed-vl` measured within 0.3 % of Linux,
while every `token` slope — which prices the batch's *padding* — came out
13–49 % high there and 1.28× apart between two measurements on one host. The process, the tool and the
current allowlist: `docs/model-cost-measurement.md`, "Producing a shipped
baseline".

## Contributing a baseline

Baselines accrete from maintainers' and volunteers' local stores. To
contribute one, copy entries out of your
`<data_folder>/inferio/calibration.toml` into a file here.

The local store carries fields of *local evidence* — `local_samples`,
`sample_units`, `sample_delta_mb`: how much local evidence stands behind the
fit, and the raw samples it was fitted from — and of local state,
`knee_trials_failed` and `knee_retest_after`: when this machine next re-tests
its `knee_units`, and `knee_rate_units` and `knee_rates`: what a trial of it
had measured when its run ended. They are **stripped on import**,
so you may leave them in the copied file; they will be ignored. Nothing else
needs editing.

`max_units_measured` and `knee_units` are *not* stripped. The anchor travels:
any matching profile — shipped or local — that also carries a
`slope_mb_per_unit` caps growth at `RATCHET_FACTOR ×` the batch it recorded.
Where a run opens is `knee_units`, so a fresh host starts at a working size
instead of measuring its way there from the seed. Neither confers anything with no slope
beside it, there being no way to price it in MB. The card name is not a gate (a 12 GB and a 32 GB card of one
architecture share the row; the importer's own headroom bounds every grant).
The backstop is the out-of-memory window — its own error frame, a batch's, or
one that kills the worker: it halves an anchor no clean batch on the reading
card has reached, where one that has stands, and such an anchor is
never written back to the local store as this machine's own. What *is* written
back is the largest clean batch this card ran itself, even where its headroom
stopped that short of the anchor it was given.

There is one cap the store deliberately cannot express, and it is worth
knowing about when a model's `/health` reports a `unit_budget` far below its
`max_units_measured`: the **shape ceiling**. Some impls have a hard,
size-dependent kernel limit that is not a memory condition at all — easyOCR's
detector hits a 32-bit index limit in CRAFT's first pooling kernel at 28 items
of a 1824×2560 padded tensor, whatever the GPU has free — and the worker
reports the trim as `clamped.reason = "index_limit"`. The orchestrator caps the
budget at the reported size and shows it as `shape_ceiling_units`.

It is **runtime-only** and appears in no profile, here or in a local store, and
that is deliberate rather than an omission: it depends on *your corpus's*
padded dimensions and on the pixel canvas the clamped window was priced under,
so the same physical kernel limit is a different number for a library of A4
scans and one of thumbnails, and a different number again after a canvas or
`epoch` change. A restart re-learns it from the first clamped window, which
costs one window. Contributing one would hand every importer a cap measured
against a corpus they will never see. Do not add the field, and do not
hand-write one.

A `knee_units` you contribute is where every machine that imports it opens,
and each re-tests it: a trial there measures twice the size and half the
size, and moves to the smallest size whose rate is within 10 % of the best it
measured. So one that is too low for the importer's GPU is climbed out of a
window per doubling, one that is too high is stepped down from, and one that
is right costs a few trial windows now and then. The local store writes it
only once a trial has left it in place.

Two things make a baseline worth shipping: it was measured under real load
(not a single window), and `residual_mb` is small relative to `base_mb` — a
scattered fit widens every consumer's margin, which is safe but slow.
