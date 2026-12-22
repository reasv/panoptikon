# Inferio Worker Protocol v2

v2.1 (2026-08-01), additive, no version bump: `predict` output slots may
carry a typed per-item error instead of a payload (see "Per-item error
slots"). Absence of error slots is bit-for-bit the v2 behavior, so old
workers and the current orchestrator interoperate unchanged.

Terminology: measurements quoted below from before 2026-10-02 call the
orchestrator's growth by batch-size trials "the ramp" and its working batch
size "the knee" (still the `knee_units` field). The sizing rule itself is in
`docs/batch-calibration-design.md`, "Batch size: growing only on a measured
gain"; nothing on the wire depends on it.

v2 (2026-07-05): handshake carries worker *identity* only (impl class); the
new `configure` message binds a concrete model's config and instantiates.
This is what makes prewarm pools keyable by impl class — a warm worker can
be claimed for any model of its family. `prewarm` is no longer reserved: it
runs the impl's optional `prepare()` classmethod (heavy dependency imports,
no weights). Version bumped so a stale harness fails loudly at handshake.

2026-07-30: optional memory-sensing fields on the `load` and `predict`
responses (see "Memory sensing" below), and the optional `grant`/`fit` fields
on the `predict` *request* that drive the worker's packing harness (see
"Memory grants" below). Strictly additive in both directions — an older
worker ignores the request fields and omits the response ones, an older
orchestrator sends neither and ignores whatever comes back — so the version
stays 2.

2026-09-05: the `batch_memory_frames` handshake capability and the
mid-request `memory` frame it enables (see "Per-batch memory frames" below).
Additive in both directions — an orchestrator predating it never sets the
key and so never receives a frame, a worker predating it ignores the key like
any other unknown one — so the version stays 2 here too.

2026-08-01: MPS (Apple Silicon) reports memory like every other backend —
`free_source: "mps"`, `base_method: "mps"`, an authoritative `gpu_total_mb`,
and spawn-env lines for the allocator watermarks
(docs/unified-memory-admission.md, backend A). Additive values in existing
fields only, so the version stays 2.

2026-08-01 (backend C): a host with **no accelerator** reports memory too —
`free_source: "ram"`, `base_method: "rss"`, `gpu_total_mb` = physical RAM —
and the spawner tells such a worker which device to run on
(`INFERIO_DEVICE=cpu`, see "Environment"). Additive values in existing fields
plus one new env line, so the version stays 2.

2026-07-30 (step 2): the `trim` request type (see "Trim" below) and the
optional `trimmed` flag on a measurement. Also additive: an older worker
answers an unknown `type` with a per-request `error` and stays alive, which
is exactly how a trim to a worker that cannot do one should behave, so the
version still stays 2.

2026-09-04 (batch calibration): **six** additive keys, plus two changes
inside the value vocabulary of keys that already existed, all of them
consequences of admission faults measured on real hardware. Exactly these six
keys are new, and the two vocabulary changes below are the only other change
on the wire:

| key | where | what |
|---|---|---|
| `canvas_pixels` | `predict` request, inside `grant` | the per-item pixel cap the orchestrator resolved for this model |
| `canvas_pixels` | `load` `ok` response | **the second, separate key of that name, and the newer of the two**: the canvas the *worker* resolved by introspecting the impl it just loaded, which is how the orchestrator learns a ceiling that lives in a processor config downloaded with the weights (`doctr/dots_ocr`). One name, two directions, one quantity |
| `free_mb` | a measurement map | the pre-batch free reading the defensive clamp already takes |
| `free_source` | a measurement map | which driver produced that reading |
| `clamped` | a measurement map | `{from_units, to_units, free_mb}`, present only when the clamp shrank this batch |
| `clamped.reason` | a measurement map | `"index_limit"` when what shrank the batch was an impl's **shape ceiling** rather than the memory clamp. Additive: **absent means the memory clamp**, so an older orchestrator reads every `clamped` exactly as before |
| `oom_class` | a measurement map | `{source, exception, free_mb_at_failure, device, host_ram?}`, present only beside `oom: true` |

The two value changes, on keys that are not new:

| key | change |
|---|---|
| `dtype`, `dtype_method` | the sentinel `"unknown"` is renamed `"unstated"`, in both |
| `base_method` | gains the value `"alloc_delta_measured"` beside the existing `"alloc_delta"`: the same tier with a *measured* accelerator context instead of an assumed one, which is a different formula and so a different name |

Additive in both directions: an older worker sends none of the response keys
and ignores the `canvas_pixels` on a grant, an older orchestrator sends no
`canvas_pixels` and ignores the response keys, so the version stays 2. Each
side's fallback for the other's silence is the behaviour it had before —
a worker with no granted canvas introspects its own impl, and an orchestrator
with no reported canvas prices whatever the registry declares, or nothing. `base_method`'s new
value is additive too — it names a tier that already existed, and a reader
that does not know the spelling learns only that this base was not measured
the way it expects. The one **non**-additive line is the sentinel rename,
which moves the calibration profile key for every model that states no
precision; see `dtype` below for why that is deliberate and what it costs.

2026-09-06: **two** additive keys, the `token`-unit twins of the pair above
and for the same defect measured on the other unit. The version stays 2 for
the same reason as on 2026-09-04 — each side's fallback for the
other's silence is its pre-existing behaviour.

| key | where | item |
|---|---|---|
| `max_tokens` | `predict` request, inside `grant` | the per-item token window the orchestrator resolved for this model |
| `max_tokens` | `load` `ok` response | the window the *worker* read off the impl it just loaded (`max_seq_length`), which ships in the sentence-transformer config downloaded with the weights |

2026-09-07 (MPS memory): **three** additive keys on a *measurement
map*, and they are not all MPS-scoped. The version stays 2 on the same
argument: an orchestrator that does not know a key ignores it, and a worker
too old to send one leaves the reader on its previous fallback.

| key | where | present on |
|---|---|---|
| `reserved_after_mb` | a measurement map | **every backend**, CUDA and ROCm included. It is not a Metal-only field and it is not inert off MPS: on CUDA it differs from `peak_reserved_mb` whenever the allocator released cached blocks mid-batch to retry an allocation, and such a batch changes from pool-growing to **warm**, so it now enters the orchestrator's knee ring. Measured on an idle 5090: a wd-vit cold ramp's largest granted budget fell 718 → 48 and its published one 1 024 → 64, at 1.119× the items/s; a GPU-bound MiniLM job moved 1.011× with its ring already full |
| `ram_total_mb` / `ram_available_mb` | a measurement map | **`free_source: "mps"` only** — double-gated on the source and on the orchestrator's Metal-allocator flag, so a CUDA frame carries neither and prices exactly as it did before |
| `gtt_free_mb` / `ram_available_mb` | a measurement map | a GTT-inclusive `"amdgpu-sysfs"` reading only (an APU) |

2026-12-19: optional request receipts, batch-start announcements, a
private temporary directory, two grant keys, one measurement key and one
`base_method` value. The version stays 2
on the same rule: each side keeps its previous behaviour when the other is
silent.

| key | where | what |
|---|---|---|
| `request_receipts` | `handshake` request, echoed in its `ok` | opt-in to one `receipt` frame per later request ("Request receipts") |
| `process_id` | `handshake` `ok` | the worker's own process ID, a positive u32 |
| `worker_temp_dir` | `handshake` request | a private directory for the worker's temporary files ("Lifecycle and timeouts") |
| `receipt` | a frame from the worker | `{type: "receipt", length}`, written before the worker reads a request body |
| `next_batch_units` / `next_batch_items` | a `memory` frame's sample | the batch the packer is about to attempt ("Per-batch memory frames") |
| `fixed_allocated_mb` | `predict` request, inside `grant` | the grant's fixed part before the pool margin |
| `device_reserve_mb` | `predict` request, inside `grant` | the free VRAM a discrete GPU's grant keeps for other programs |
| `rss_before_mb` | a measurement map | the resident set at batch start |
| `"nvml_process"` | `load` `ok`, a `base_method` value | a CTranslate2 engine's verified own-process CUDA footprint |

These behaviour changes ride with them. `max_input_units` is also sent to
a GPU worker that books host RAM. A worker whose impl has batching off still
applies it. A worker that runs out of host RAM outside a request handler
exits with status 4. The ROCm `torch < 2.6` mask check moved from the
handshake to `load` ("Environment"). On a CUDA GPU that fails a full
allocation, `regrow_after = "growth"` can now appear. With per-batch memory
frames, a granted `predict` sends a sample taken after any release before a
batch ("Per-batch memory frames"). A discrete CUDA or ROCm worker keeps the C heap
it freed between the batches of a window ("Freed host memory goes back to
the OS").

Contract between the Rust orchestrator (parent) and a Python inference worker
(child process). Companion to `inferio-rust-orchestrator-design.md` §4.
Both implementations MUST follow this document exactly; change the document
first if the protocol needs to change.

## Transport

- The worker is spawned as a direct child; frames flow over the worker's
  **stdin** (orchestrator → worker) and **stdout** (worker → orchestrator).
- **stderr** is free-form UTF-8 logs; the orchestrator forwards each line to
  its own logging with a per-worker prefix. Tracebacks belong on stderr (and
  in `error` frames), never on stdout.
- **Frame** = 4-byte **little-endian u32** payload length, then exactly that
  many bytes of a single msgpack-encoded map. Max frame size 2 GiB
  (`0x8000_0000`); either side treats a larger declared *length* as a fatal
  protocol error (kill/exit). The worker also rejects a zero length, and the
  orchestrator rejects bytes left over after the map. The orchestrator refuses to *send* an
  over-limit frame before any byte hits the stream — that refusal is a
  per-request failure (the worker stays alive), not a protocol error, and
  the dispatcher's byte-aware batch admission exists to make it unreachable
  in practice.
- One request at a time: the orchestrator MUST NOT send a new request before
  receiving the response to the previous one (`ping` included). The worker
  processes frames strictly sequentially. Request ids exist for sanity
  checking only.

### Request receipts

Optional, negotiated in the handshake. The orchestrator sends
`request_receipts: true`. A worker that supports receipts echoes
`request_receipts: true` in its handshake `ok`. Without that echo the stream
is unchanged.

When both sides opt in:

- For each request after the handshake, the worker writes one frame
  `{"type": "receipt", "length": N}` as soon as it has read a valid 4-byte
  header, before it reads the body. `N` is the declared length. A zero or
  over-limit length is still a protocol error and earns no receipt.
- The receipt has no `id`. Only one request is ever outstanding, so the
  length identifies it. The body's `id` stays mandatory as an unsigned
  64-bit integer, and the terminal reply still echoes it.
- The orchestrator reads the receipt while it writes the body, so neither
  side blocks on a full pipe. A receipt frame may be at most 64 bytes. It
  must arrive within the handshake timeout, or an earlier operation
  deadline. That deadline never bounds inference.
- A missing, late, oversized or mismatched receipt is fatal for the
  worker, as is a reply with the wrong `id`. Neither is memory evidence.
- A receipt confirms only that the header arrived. It is not a reply.

An exit before the receipt settles the window as aborted. Once the header
was acknowledged, an unexpected exit can count toward the repeated-crash
guard. Memory accounting also checks the actual cause of death. A receipt
alone proves neither that the worker read the body nor that it ran a model.
A missing receipt cannot authorize a second dispatch of that request. The
job's bounded retry of an idempotent prediction is a separate decision.
The current worker's receipt adds at most 30 bytes including the prefix.

### stdout hygiene (critical)

Python libraries print. Before importing anything beyond the stdlib, the
harness MUST:

1. `real_stdout = os.fdopen(os.dup(1), "wb")` — grab the protocol channel;
2. `os.dup2(2, 1)` — redirect fd 1 to stderr so any stray native/library
   write to stdout becomes a log line instead of frame corruption;
3. rebind `sys.stdout = sys.stderr` for the same reason at the Python level;
4. put `real_stdout` (and stdin) into binary, unbuffered mode; on Windows,
   `msvcrt.setmode(fd, os.O_BINARY)` on both.

## Messages

Every frame is a msgpack map with at least:

- `"type"`: string (message type)
- `"id"`: unsigned integer — request id, chosen by the orchestrator,
  strictly increasing per worker. Responses echo the request's `id`.

The one exception is the optional `receipt` frame, which carries no `id`
("Request receipts").

Unknown map keys MUST be ignored (forward compatibility). Unknown request
`type` → worker replies `error` with `"unsupported"` in the message and
continues (does not exit).

### Orchestrator → worker (requests)

| type | fields | semantics |
|---|---|---|
| `handshake` | `protocol_version` (int, =2), `impl_class` (str — value matched against impl `name()`), `impl_dirs` (array of str — absolute paths searched for impl modules, in order), `batch_memory_frames` (bool, optional — see "Per-batch memory frames"), `request_receipts` (bool, optional — see "Request receipts"), `worker_temp_dir` (str, optional — an absolute path; see "Lifecycle and timeouts") | First frame after spawn. Worker locates the impl class and replies `ok`. Does NOT instantiate and does NOT load weights — the worker's identity is the impl class, so a prewarmed worker can later be claimed for any model of that family. |
| `prewarm` | — | Calls the impl's optional `prepare()` classmethod (imports heavy deps, must not load weights or touch the GPU allocator; default absent = no-op → plain `ok`). Allowed only between `handshake` and `configure`; idempotent. Errors are per-request (`error` reply, worker stays alive and still usable — a failed prepare just means the later `load` pays the imports). |
| `configure` | `inference_id` (str, "group/name", for logs), `config` (map — resolved kwargs for the impl `__init__`) | Instantiates `impl_class(**config)`. Exactly once per worker, before `load`; a second `configure`, or `load`/`predict` before it, is a per-request `error`. |
| `load` | — | Calls `instance.load()`. Requires prior `configure`. Idempotent (repeat → `ok` without reloading, matching today's `InferenceModel.load()` guard semantics). |
| `predict` | `inputs`: array of maps `{ "data": <any msgpack value or nil>, "file": <bin or nil> }`, plus the optional `grant`/`fit` maps below | Calls `instance.predict(...)` with the inputs converted to `PredictionInput(data, file)` equivalents, in order. Requires a prior successful `load`; without one, reply `error` (the orchestrator always loads first — this is a sanity check, not a feature). **Without a `grant`** the whole `inputs` array goes to one `instance.predict` call, which is the pre-1b behaviour and the permanent compatibility path. **With a `grant`** the worker's packing harness splits `inputs` into several GPU batches within the granted budget and reports one measurement per batch. |
| `trim` | — | Release the caching allocator's **unused pool** (`torch.cuda.empty_cache()`, or `torch.mps.empty_cache()` on Apple Silicon), keeping weights, live tensors and the CUDA context. Valid in every state; a worker with no live CUDA does nothing and still replies `ok`. Reply carries a fresh memory sample (below) and, **new**, `released_mb` / `release_ms`: MiB the release actually handed back and the `empty_cache()` call's own wall time. Both **absent unless the release ran and could be measured**, which is what tells a release that gave the card memory from one that gave it nothing — the reply is `ok` either way, so a reply is not evidence of a release. Never an error path: a trim that could not measure anything is still an `ok`. A discrete CUDA or ROCm worker also returns the C heap it kept for its next batch (glibc `malloc_trim`, see "Freed host memory goes back to the OS"). |
| `unload` | — | Calls `instance.unload()` if an instance was configured+loaded, replies `ok`, flushes, then exits 0. Valid in every state (a parked prewarmed worker is dismissed the same way). |
| `ping` | — | Liveness. Reply `ok`. |

Normal spawn flow: `handshake` → `configure` → `load`. Pooled flow:
`handshake` → `prewarm` → (parked, possibly for hours) → `configure` →
`load`. The orchestrator SHOULD `ping` a parked worker before claiming it
(it may have died while parked) and fall back to a fresh spawn.

### Worker → orchestrator (responses)

| type | fields | semantics |
|---|---|---|
| `ok` | request-specific payload (below) | Success for the echoed `id`. |
| `error` | `message` (str), `traceback` (str, may be empty) | Failure for the echoed `id`. The worker stays alive and serviceable after an `error` (a failed predict/load must not require a respawn) — except a failed `handshake`, after which it exits non-zero. |
| `memory` | `memory` (a memory sample map) | **Not a response.** Telemetry for the request whose `id` it echoes, written *before* that request's `ok`/`error` — the only frame that may precede a terminal reply. Sent only from inside a granted `predict`, and only when the orchestrator set `batch_memory_frames` in the handshake. Host tolerance is wider than worker behaviour: the reference orchestrator accepts such a frame for the id in flight on **any** request type, not only `predict`, so an impl that emits one elsewhere is absorbed rather than killed — but the frame is still specified as `predict`-only and nothing in tree sends one otherwise. See "Per-batch memory frames". |
| `receipt` | `length` (int) | **Not a response.** Sent only after a negotiated `request_receipts` handshake, once per request, before the worker reads the body. See "Request receipts". |

### Memory grants (optional `predict` request fields)

Added for batch calibration step 1b. The orchestrator is the budget arbiter
(it is the only component that sees every claimant on a GPU), so it decides
how much memory a window may use and the worker only *mechanises* that
decision. Both fields are optional; a worker that does not understand them
ignores them per the unknown-key rule and behaves exactly as before.

`grant` — the window's memory reservation, **dual-denominated**:

| key | meaning |
|---|---|
| `max_input_units` | optional upper limit for one input, in the same units as `unit_budget`. Sent on Metal for a fitted pixel or token model, and to a GPU worker that books host RAM once its host cost per unit is measured (not for `item` models); the smaller applies. Absent or nil disables the check. Zero means no input fits. |
| `unit_budget` | how many cost-dimension units one GPU batch may contain. The packing currency; the worker prices its decoded inputs in the declared `unit` and packs greedily up to this number |
| `mb` | the MB the orchestrator has reserved out of the GPU's headroom for this window. The worker never spends against this directly — it is the reference for the **defensive clamp**: if live free memory *plus the worker's own releasable pool* has fallen below it, the batch is shrunk in proportion (of the part above `fixed_mb`) and rounded to nearest (shrink-only; the grant is never exceeded) |
| `unit` | `"item"` \| `"pixel"` \| `"token"` \| `"audio-second"` — the model's declared cost dimension |
| `aggregation` | `"count"` \| `"sum"` \| `"max-times-count"` — how per-item units combine into batch units |
| `user_cap_items` | optional per-request cap on **item count** per batch (the user-facing "max batch size"). Enforced at pack time. Also bounds the reservation for count-priced models. One item can require many pixels or tokens, so those unit budgets stay separate |
| `fixed_mb` | the part of `mb` a batch costs whatever its size: the fitted intercept, or the allocated growth the replica still holds since load when that is larger, times the pool margin; 0 before the cost is fitted, and absent from an older orchestrator, which means 0. The clamp scales only the rest: `unit_budget × (spendable − fixed_mb) / (mb − fixed_mb)`. What the worker still holds allocated since its load, up to `fixed_mb`, counts as spendable, because the batch does not allocate it again. On a discrete GPU's reading with `fixed_allocated_mb`, held MiB count at `fixed_mb / fixed_allocated_mb`. On a `"ram"` worker the held part is the resident growth earlier batches of the same window left, while free RAM is above the reserve |
| `fixed_allocated_mb` | the same fixed part in allocated MiB, before the pool margin; 0 before a fit and on the CPU device, absent from an older orchestrator. A discrete GPU worker (an `"nvml"`, `"amdgpu-sysfs"` or `"torch"` reading without GTT) credits held memory as `min(fixed_mb, held × fixed_mb // fixed_allocated_mb)` when `0 < fixed_allocated_mb ≤ fixed_mb`. Otherwise, and on Metal and APUs, held MiB count one for one |
| `device_reserve_mb` | the free VRAM the ledger keeps for other programs on a discrete GPU; 0 on the CPU device, an APU and a Mac, which use `ram_reserve_mb`; absent from an older orchestrator. The clamp counts a discrete reading's free memory only above it, and `free_mb` is still reported as read. Between batches it can trigger a pressure release ("Reactive shrink and trim") |
| `ram_reserve_mb` | free host RAM the orchestrator keeps for the rest of the machine: the reserve of the grant's device when that device is host RAM (the CPU device, an APU, or the Mac GPU against `hw.memsize`), otherwise the CPU device's reserve for any host RAM booking, including one fully covered by resident growth (`ram_mb` is zero). The clamp counts free RAM only above it. 0 on a grant neither priced nor booked in host RAM |
| `keep_pool` | `true` only at macOS warning: free RAM below `ram_reserve_mb` then comes out of new memory only, and the pool the replica holds is kept, in the grant and in an MPS worker's clamp until its reading shows macOS paging. When `false` or absent (an older orchestrator) that deficit comes off the pool |
| `ram_mb` | host RAM a CUDA or ROCm worker's window may add to its resident set: its booking on the CPU device less the growth it already holds. 0 when nothing is booked. The batch runs at the smaller of the device and host budgets |
| `ram_fixed_mb` | size-independent part of `ram_mb`, including first-window startup, rounded up to MiB. Resident growth already credited against the booking reduces this part first. Defaults to 0 for older grants. If spendable host RAM falls below the booking, subtract this fixed part from both amounts before scaling the unit budget. Round down with a one-unit minimum. If the fixed part alone uses the booking, shrink to one unit on a shortfall |
| `max_tokens` | **new (2026-09-06)**: the model's *sequence window* — the most tokens of one input that ever occupy the GPU at once, whatever the input's length. Integer tokens; nil when there is none; meaningful only for a `token`-priced model. When present the worker prices every input at `min(raw_tokens, max_tokens)` before packing. Resolved and denominated exactly as `canvas_pixels` is, and on the same both-sides rule |
| `canvas_pixels` | The largest number of pixels one input can cost the model, or nil if unknown. The orchestrator uses the registry declaration or the worker's `load` report. Ordinary pixel pricing charges `min(raw_pixels, canvas_pixels)`. With a tile grid this is the maximum area of the output tiles. |
| `tile_grid` | Optional map with integer `size`, integer `max_tiles` and boolean `thumbnail`. Sent only for a `pixel`/`sum` model with dynamic tiling. The host, worker and measurement probe price each image by its output tiles. |

**The per-item pixel cap (`canvas_pixels`), and why it is a *pricing* field.**
Every `pixel`-class model shipped resizes or tiles its input onto a fixed
canvas before the first convolution — a tile grid, a `max_pixels` bound, a
detector's `canvas_size` — so its real cost stops rising at that canvas while
the worker's raw header-derived price keeps rising with whatever the user
submitted. Both halves of what that costs were measured: a *fitted slope* that
is a function of the corpus rather than of the
model (nemotron fitted 4.33x the probe's), 58 of 110 batches holding a single
item, and grants of 23-94 GB issued against a real footprint three orders of
magnitude smaller. A canvas keeps a large image from consuming the budget
for pixels the model will discard.

Some processors also enlarge small inputs. With `tile_grid`, the worker
scores each rectangular grid of up to `max_tiles` square tiles using
Nemotron VL's `dynamic_preprocess` rule. For grid aspect ratio `g`, input
aspect ratio `a` and output area `p` before the thumbnail, the score is
`min(p / input_area, 0.6) × min(g / a, a / g)`. The highest score wins.
Ties prefer fewer tiles. If `thumbnail` is true, add one tile whenever the
grid has more than one. Charge the total tile count times `size²`.
An unreadable header costs the full canvas. For example, a 640×480 image
can require seven 512×512 tiles, or 1,835,008 pixels. The same charge
applies when checking `max_input_units` with batching disabled.

The cap is denominated in **decoded pixels**, always, whatever the model's
declared `unit` — it describes the model's input geometry, not its pricing
scale. Two consequences the registry side enforces
(`panoptikon/src/inferio/cost.rs`): it is read only for a `pixel`-unit model
(capping a token count or an item count by an area is meaningless), and it is
never inherited from a group whose `unit` differs from the id's, the same
scale-bound rule `seed_units` already has — `[group.clip]` is `item`-priced
and its `qwen3-vl` / `nemotron` ids are not. A cap on a `count`-aggregated
model would in any case be inert by construction: every item already prices at
exactly one unit and `min(1, cap)` is 1.

Resolution order in the worker, and the documented fallback:

1. `grant.canvas_pixels`, when the orchestrator sent one. Authoritative,
   whichever tier produced it there: taking it rather than re-deriving one is
   what makes the units the orchestrator sized this window in and the units
   this batch is packed in the same number by construction, instead of two
   independent resolutions that happen to agree.
2. otherwise, for `pixel` inputs only, the loaded impl's own known input
   resolution, if it exposes one: a positive integer `canvas_pixels`,
   `max_pixels` or `image_max_pixels` attribute on the instance, or on
   something reached from it through at most two processor-shaped attributes
   (`processor`, `image_processor`, `embedder`, `model`) — one level reaches
   `instance.embedder.max_pixels`, two reach `instance.model.processor.*`,
   which are the two shapes the shipped impls actually have. Read passively —
   the worker never constructs anything and never imports anything to ask —
   and floored at 512x512 pixels, below which a reading is treated as a
   misidentified attribute rather than a canvas. Too *small* a cap is the one
   direction that hurts (it under-prices an item, which over-admits), so the
   floor is the guard, and the resolved source is logged once per process.
   This tier is what covers a model whose canvas the registry cannot state
   statically because it lives in the downloaded processor's config
   (`doctr/dots_ocr`).
3. otherwise uncapped, exactly as before this field existed.

**The per-item token cap (`max_tokens`).** The same field, the same three-tier
resolution order and the same both-sides rule, for the `token` unit. Every
shipped `token`-class model has a sequence window: a transformer either
truncates a long input at its `max_seq_length` or splits it into windows of
that length and runs them a batch at a time, so its footprint stops rising at
`count × window` while a bytes-per-token price keeps rising with whatever the
user submitted. Measured, that costs this:
`textembed/all-MiniLM-L6-v2` fitted **0.264×** its probe's slope over a corpus
whose 4 KiB and 8 KiB texts price 4× and 8× the 256 tokens the model ever
holds — the same over-pricing shape measured for pixels, on the
over-admitting side. Tier 2 reads a positive integer `max_seq_length`,
`max_seq_len` or `model_max_length` attribute on the instance or on something
reached from it through at most two of `model`, `embedder`, `tokenizer`, and
is believed between 16 and 1 000 000 tokens: below the floor is a
misidentified attribute (too *small* a cap under-prices an item, which
over-admits), and above the ceiling is a tokenizer's `int(1e30)` "no limit"
sentinel. Being a **count**, it is read
only for a `token`-unit model, and it is scale-bound in the registry the way
`canvas_pixels` and `seed_units` are. Declaring one changes what a unit of
that model means, so it bumps `metadata.cost.epoch`.

**An impl that declares a canvas must bound its own batch tensor by it.**
The cap is a *statement about the model* — that no input costs it more than
this area — and the price is only true if the impl makes it true. Where a
model resizes or tiles each input on the way in, that is automatic (nemotron's
`dynamic_preprocess` cuts 512² tiles, the qwen3-vl embedder's
`process_vision_info` smart-resizes to `max_pixels`, and both then flatten to
patch sequences, so no per-item raw dimension survives into the tensor). Where
an impl instead **pads a batch to a common size**, it must do the resize
*itself*, before it pads: padding is priced by the batch's largest member, and
under the cap every item at or above the canvas prices identically, so the
bucketing has nothing left to separate an 8.7 MP scan from a 48 MP sheet and
they can share a batch whose tensor is several times the area the batch was
charged for. That was measured on `inferio.impl.eocr`, whose
`pad_images_to_same_size` padded to the largest member's raw dimensions while
easyOCR's detector would have resized onto its 2560px canvas a step later.
It now calls `fit_to_canvas` (the detector's own `resize_aspect_ratio`
arithmetic) on every input first, so the padded tensor is bounded by the
canvas the registry declares — and a small image in a mixed batch is no longer
shrunk into the corner of a huge frame and downscaled a second time by the
detector, which is what it used to be.

**The obligation is over the tensor, not over every array the impl holds.**
It says the *batched work* stays inside the canvas; it does not say the impl
must throw away resolution the batch tensor never sees. Two consequences,
both live in `inferio.impl.eocr`:

- The raw decoded image is resident either way. `decode_image_inputs` decodes
  every payload at full size before any impl code runs, so the canvas price
  was never a claim about the decode buffer — only about what is allocated
  *per batch* on top of it.
- Work whose cost does not scale with the input's area must not be bounded
  just because it is easy to bound. easyOCR's recogniser resizes every crop to
  a fixed `imgH × imgW` before it becomes a tensor (`utils.get_image_list`
  then `recognition.AlignCollate`/`NormalizePAD`), so its device memory is
  `batch_size × 1 × imgH × imgW` whatever the page's resolution was. Cropping
  from a canvas-bounded array would hand it a 0.32× crop on an 8000px sheet
  and save nothing measurable — so the impl detects on the bounded, padded
  batch, maps the boxes back to the submitted image's coordinates, and
  recognises from the **raw** array (`Reader.detect` + `Reader.recognize`,
  which is what `readtext_batched` is made of). `min_size` is applied by the
  impl after that mapping, so it keeps meaning pixels of the submitted image.

An impl in this position states its canvas because the tensor obeys it; the
right test for a new impl is *"does this allocation grow with the input's
area?"*, not *"is this array large?"*.

Two mechanisms in the worker make this visible rather than tacit:

- **The packing tiebreaker.** For `max-times-count`, `plan_batches` orders
  equally-priced items by their **raw** pixel count, descending, so a bucket
  stays as size-homogeneous as the corpus allows even when the cap has priced
  its members alike. It is a secondary key only: it never changes a batch's
  price, never lets a cheaper item overtake a dearer one, and never changes
  what is safe — padding cost is a function of the raw dimensions *within* the
  canvas, so raw pixels are what it orders by.
- **The mixed-batch warning.** An impl may expose `pads_to_common_size = True`
  to say it builds one tensor at its largest member's dimensions. When such an
  impl states no canvas of its own (tier 2 above finds nothing) and a batch
  under a cap mixes raw sizes by more than 2× in area, the worker logs one
  line per process naming the ratio. Exposing a canvas is what exempts an
  impl, because exposing it *is* the promise above; the warning is for the
  future impl that pads raw and says nothing.

**The shape ceiling: `max_batch_for(shapes)`**

A canvas bounds how much *area* one item costs. It does not bound how many
items one call can execute, and those are different ceilings with different
causes. An impl may expose

```python
def max_batch_for(self, shapes: Sequence[tuple[int, int] | None]) -> int | None
```

to answer the second. `shapes` are the window's image-header readings for the
batch the harness has just planned, as `(width, height)` in PIL's order, with
`None` where a header could not be read; the return is a positive item count,
or `None` for "no ceiling from me". It is asked once per batch, after
planning and before anything runs, and never for a batch of one.

**It is a shape statement, never a memory opinion.** Memory is the grant's
business. What this exists for is the class of failure the grant cannot
model: a kernel whose 32-bit element index cannot address the tensor a batch
builds refuses it with the whole GPU free. `inferio.impl.eocr` is the
shipped case — CRAFT's first pooling kernel (`vgg16_bn.features[6]`, a
`MaxPool2d(2, 2)` over the 64-channel block) launches over
`B × 64 × H//2 × W//2` output elements downcast to a signed 32-bit int, so a
batch of canvas-bounded A4 pages stops at 28 items and a batch of square ones
at 20, whatever the GPU has free. `ceiling_probe.py` measured exactly that
boundary with 3 GiB of 96 still available.

**A ceiling is a statement about a device, and an impl must answer for the
one it will run on.** The easyOCR figures above are CUDA's: the downcast is
`safe_downcast<int, int64_t>(output.numel())` in
`ATen/native/cuda/DilatedMaxPool2d.cu`, and torch's CPU pooling kernel
(`ATen/native/cpu/MaxPoolKernel.cpp`) indexes in 64 bits and has no such
limit at all. So the impl returns `None` from `max_batch_for`, and skips its
own internal cap, whenever the model is configured for the CPU or has already
resolved to a non-CUDA device — a `reason: "index_limit"` naming a limit that
host does not have would be a false statement about a permanent property of
the model. Where the device is not yet known (the harness may ask before the
first `load`), an impl configured for the GPU should charge the ceiling: a
missing cap costs a failed batch, a needless one costs a smaller batch.
`run_with_oom_retry`'s halving on such a failure stays unconditional, because
it needs no formula and so claims nothing about which kernel ran.

When the ceiling trims a batch, the harness reports it as
`clamped = {from_units, to_units, free_mb, reason: "index_limit"}` on that
batch's measurement, and the trimmed items go to the next batch of the same
window. The batch that runs is whole, so it is still a **priced** sample —
which is the point of asking before rather than discovering after.

An impl that also (or instead) enforces the ceiling inside `predict` reports
it through `inferio.impl.utils.total_index_limit_events()`, a process total
the harness diffs across the `predict` call exactly as it diffs
`total_oom_halvings()`. `run_with_oom_retry` bumps it when it halves on such
a failure, which it does because the failure is size-dependent — but it does
**not** bump the halving counter, so the batch never acquires the `oom` flag.
That separation is the whole fix: before it, easyOCR turned the failure into
a slower success, the ledger saw no negative and no clamp, and `unit_budget`
widened past a batch the impl cannot execute, for a measured 3.2× throughput
loss with no other symptom.

A batch of several items whose `predict` raises such a failure without the
impl having cut it (`looks_like_index_limit`, which also matches an MPS array
over 2^32 bytes before macOS 15) does not fail the window: the harness
reports it unpriced and without `oom`, and runs the rest of the window at
half its items. The first batch that ran whole after a split, below the
smallest batch that failed, with no absorbed OOM and no clamp that cut it,
carries the split's `clamped` map. A batch strictly below a reduced memory
budget can carry it. Its `to_units` is the largest batch in this
window that ran whole below the smallest batch that failed, 0 when none did;
its `from_units` is that smallest failed batch. A window that fails on such
an error drops every shape clamp, including preflight and impl cuts. Each
affected measurement retains its own original device or host RAM clamp, if any.

**The easyOCR ceiling in full**, since it is the worked example a second impl
would copy. The canvas comes first: `easyocr.imgproc.resize_aspect_ratio`
bounds an input's longer side at `canvas_size` (2560 by default, never
upscaling at `mag_ratio = 1`) and pads each side up to the next multiple of
32, so `2560² = 6 553 600` is the supremum of the area one input can cost the
detector, and is what a `pixel`-priced easyOCR entry declares as
`metadata.cost.canvas_pixels` — the C7 registry, and any entry that turns
`enable_batching` back on; the shipped ids are `none`, having the flag off.
A batch's detector tensor is then each
input bounded by that canvas, padded to the element-wise maximum of the
batch's bounded shapes (the height and the width may come from two different
members), and rounded up to the multiple of 32. With `H`, `W` those padded
dimensions:

```
per_item_elements = 64 * (H // 2) * (W // 2)
max_batch         = (2**31 - 1) // per_item_elements
```

A 300 dpi A4 scan fitted to the canvas is 1809×2560, padded to 1824×2560, so
each item costs 64·912·1280 = 74 711 040 elements and the batch stops at 28; a
square 2560×2560 page stops at 20 and a 1240×1754 page (below the canvas,
padded to 1248×1760) at 61. Smaller pages really do allow more, which is why
the cap is computed per batch from that batch's own padded dimensions and
never fixed at a constant. The *first* pool binds because every later one
halves the resolution again while only doubling the channels, so each is at
most half the size of this one, and convolutions do not share the ceiling at
all — cuDNN indexes them in 64 bits or splits the launch.

Two enforcement points, and both are needed. The harness's `max_batch_for`
pre-cap runs the same arithmetic from image headers, early enough to keep the
batch a priced sample; the impl's own cap runs it over the arrays that exist,
so it is exact and catches what the harness cannot see (a per-request
`canvas_size` or `mag_ratio`, an unreadable header, an older orchestrator that
never asked). The impl's cap reports itself through `note_index_limit_event`,
which is what puts `reason: "index_limit"` on the measurement.

Tier 2 runs at **load** as well as at predict time, and its answer is what
the `load` `ok` response's own `canvas_pixels` reports (see "Memory sensing"):
the orchestrator has no way to see inside a downloaded processor config, so a
worker that can read one tells it, and the orchestrator folds that figure into
the model's cost dimension behind any registry declaration — which stays
authoritative, being the one statement a maintainer can review and correct.
That fold lets the host apply the same canvas or tile price when it prices a
window. With `enable_batching = false`, the worker uses that price to check
any granted `max_input_units`, then sends the eligible items through one
predict call. The shipped `doctr/easyocr_*` ids have a flat memory cost in
this mode and declare `none`.

The registry declaration the orchestrator reads it from:

```toml
[group.clip.inference_ids.nemotron-embed-vl-1b-v2]
metadata.cost.unit          = "pixel"
metadata.cost.aggregation   = "sum"
metadata.cost.seed_units    = 12000000
metadata.cost.epoch         = 3
metadata.cost.tile_grid     = { size = 512, max_tiles = 6, thumbnail = true }
metadata.cost.canvas_pixels = 1835008   # (6 tiles + thumbnail) x 512^2
```

An older sender omits `tile_grid`. An older worker ignores it and uses the
ordinary canvas price. Use a matching worker with the server when recording
tile measurements. Epoch 3 excludes the earlier capped source-pixel samples.

`fit` — a snapshot of the orchestrator's fitted cost model, sent only when it
changed since the last frame this worker is known to have **received** (it is
pricing information, not per-window state). A window that failed or was aborted
may never have delivered its frame at all — and its per-request retries carry no
snapshot — so the orchestrator re-attaches the current snapshot to that worker's
next window. Re-sending an unchanged snapshot is harmless by construction: it is
advisory, and applying it twice is applying it once:

| key | meaning |
|---|---|
| `slope_mb_per_unit` | allocated MB per unit, fitted on `peak_allocated − allocated_at_load`; a grant prices one unit at this × the pool margin |
| `intercept_mb` | free intercept of the fit: allocated MB a batch costs whatever its size. A grant prices it, when positive, times the pool margin (`grant.fixed_mb`) |
| `residual_mb` | fit scatter (confidence) |
| `samples` | how many fit samples the fit is built on (clean priced batches, at most one per distinct `units`) |

**The clamp credits the worker's own releasable pool.** What it compares
against `grant.mb` is the live free reading *plus* `reserved − allocated` on
CUDA (`driver_allocated − current_allocated` on MPS): pool this process holds
and the batch spends without asking the device for a page, which the free
reading by construction excludes. Memory the worker has kept allocated since
its load counts the same way, up to `grant.fixed_mb`: the grant prices the
fixed part of a batch over the level at load, and a batch does not allocate
again what an earlier one left in place. It is not the ledger's own credit
(`reserved_now − reserved_at_load − grants`, `share_locked`), but it is why a
grant can sit above the free reading at all — a pre-fit grant is `headroom +
the requester's free pool`, or a part of the headroom plus that pool when
other replicas share the device — so both ends cut the batch from the same
arithmetic. No pool is credited on a `"ram"` host, where the "pool" is the
OS high-water and a freed page is already in the free reading; there the free
reading counts only above `grant.ram_reserve_mb`, so a batch cannot take the
RAM the ledger left free. While free RAM is above that reserve, the resident
growth that earlier batches of the same window left counts as held, up to
`fixed_mb` (`spendable = free − reserve + held`): the grant priced it in the
fixed part. On a Mac the `"mps"` reading likewise counts RAM only above
the reserve, and RAM below it comes off the pool
(`spendable = max(min(free, RAM available − reserve) + pool + held, 0)`), as
the ledger's grant does; when the grant keeps the pool (`grant.keep_pool`, at
macOS warning) it is kept
(`spendable = min(free, max(RAM available − reserve, 0)) + pool + held`) until
the worker's own reading shows macOS paging, from which batch on it is not. On an APU the reserve comes off the RAM term of its
reading only (`spendable = VRAM free + min(GTT free, max(RAM − reserve, 0)) +
pool`), so where GTT is short it withholds nothing. A discrete GPU worker's
free reading counts only above `grant.device_reserve_mb`
(`spendable = max(free − device reserve, 0) + pool + held`); a grant without
the field takes no reserve from it. Its host RAM is checked separately
against `grant.ram_mb`, and a batch that check shrank
reports `clamped.reason = "host_ram"`. Above the reserve, this check credits
growth since the start of this window still resident both after a successful
batch and immediately before the next batch. Credit is bounded by the booking
plus the heap returned between windows. It requires both RSS measurements.
Reuse is an estimate because live outputs
can also contribute to RSS. At or below the reserve there is no credit.

Uncredited, the
clamp shrank 120 of 123 batches per job on an M3 Max holding 20–47 GiB of
pool, scattered the cost fit and cost 5.5–7.3 % of throughput; on a 24 GiB
card an 84 MiB gap on a 23 557 MiB pre-fit grant floored a 2-unit budget to 1
and the ramp never advanced again (measured on a 3090).

**`fit` is advisory in v1.** The worker's defensive clamp compares that figure
against `grant.mb` and scales the unit budget by the ratio (both taken above
`grant.fixed_mb`), rounded to nearest; it does
**not** consume `slope_mb_per_unit` to convert MB into units. So a worker may
log the snapshot, expose it for diagnostics, or ignore it entirely — nothing on
the worker side changes behaviour based on it, and a worker that drops it is
still fully conformant. The field exists because the orchestrator already knows
the numbers and the channel is free; a slope-driven clamp is a later option,
not a current contract.

**Impls that sub-batch internally are not packed.** If the instance carries a
falsy `enable_batching` (or `enable_batch`) attribute, the worker does not
pack a granted window: the whole window goes to one `instance.predict` call
and no `units` are reported, as on the grantless path. Such an impl decides
its own GPU batch shape inside `predict`, so a granted batch's size would not
describe the allocator peaks that were measured — it is `none`-class for
calibration purposes until batching is re-enabled. The per-input limit still
applies: an input above `grant.max_input_units` gets its `transient` slot and
is left out of the call (below). The shipped batching-off impls are
`none`-class and receive no limit, so only a custom registry that prices one
reaches this.

A worker with a `grant` **must** still return exactly one output per input,
in the original input order: bucketed packing reorders items internally
(`max-times-count` models pack similarly-sized neighbours together), and the
orchestrator splits outputs back per request by position.

A single input above `unit_budget` normally runs alone. The server
reserves for the largest estimated input within the available device
and host limits. `max_input_units` gives the size one input could take
in the entire room: on Metal the device room, for a token or pixel model
with a fit, and for a GPU worker that books host RAM the host room, once
its host cost is measured. The worker checks each price after applying
the sequence or canvas cap. An input above this limit receives a
`transient` error in its output slot, naming Mac memory on a Mac and host
RAM elsewhere. It never runs and contributes no measurement. A refusal of every
input returns the aligned errors and an empty measurement list. Older
workers ignore the field. The estimate can still miss a peak.

The server reserves extra room for a single dense text input
when the registry specifies a token cap. On every device the worker
refines the byte estimate of a `token` input with an implementation's
`processed_tokens(inputs)` method, where it has one. Each returned
count includes the prompt, truncation and padding. A missing count
leaves the estimate unchanged; a method that raises or returns the
wrong number of counts leaves every estimate unchanged and logs one
warning per process. The larger value governs the single-input check,
padded batch size and measurements, including measurements before a fit
exists. The price never falls below the byte estimate, so a batch
priced before the change costs at least as many units now (see the
design note on epochs).
Qwen3-VL counts text-only inputs this way. On Metal it pads them on
the right in steps of 64 when the context size permits it; elsewhere
the count is the unpadded length and the batch pads to its longest
member, as `max-times-count` prices it. The padding mask keeps padded
positions out of the embedding. Mixed image and text inputs keep the
original price. `sentence_transformers` counts each text up to the
model's window and reuses the counts in `predict`, so pricing adds no
tokenizer pass. Implementations without the method keep the byte
estimate.

The server sizes the window by bytes. For the largest single input
it allows one token per byte plus 32 tokens for the prompt and rounding,
rounded up to a multiple of 64 and limited by the model's token cap.
That allowance increases the reservation without increasing the packing
target. The worker runs an input that exceeds the target alone.

Qwen3-VL embedding halves a call that runs out of memory through
`inferio.impl.utils.run_with_oom_retry` on CUDA, ROCm and CPU. The
worker reports the absorbed failure as a negative sample and caps the
rest of the window at the chunk that ran. One input that still fails
raises `INFERENCE_OOM_BATCH_SIZE_1:`. On Metal a failed call still
fails the window.

`ok` payloads:

- `handshake` → `protocol_version` (int): the version the worker speaks.
  v2 workers echo 2; the orchestrator kills workers that answer anything else.
  Optionally `process_id` (int): the worker's own process ID. On Windows the
  direct child can be a venv launcher, so this is the process that holds the
  model's memory. The orchestrator samples its resident set (`VmRSS` on
  Linux, the working set on Windows) and never signals or reaps by it; a
  missing, zero or out-of-range value disables that sampling. And
  `request_receipts: true` when the request asked for receipts and the
  worker supports them.
- `configure`, `prewarm`, `unload`, `ping` → no extra fields.
- `trim` → optional `memory`: a memory sample taken **after** the
  `empty_cache()`, so its `reserved_mb` is the pool size the orchestrator
  should charge from now on. Absent when the worker could measure nothing
  (no torch, no live CUDA) — which is also when the trim itself was a no-op.
- `load` → no required fields, plus the optional memory-sensing fields below.
- `predict` → `outputs`: array, one entry per input, in order. Each entry is
  either msgpack `bin` (bytes output, e.g. serialized numpy), an **error
  slot** (below), or any other msgpack value (JSON-like output). This mirrors
  what impl `predict()` returns today: `bytes` stay bytes, everything else is
  data. Plus the optional memory-sensing fields below.

### Per-item error slots (predict)

An output slot may report that *its own input* failed instead of carrying a
payload. This exists so one undecodable file can no longer take its healthy
batch-mates down with it, and so the component that actually decodes the media
(PIL in the worker, with `LOAD_TRUNCATED_IMAGES` on) is the one that calls it
bad — the gateway never pre-judges media on a worker's behalf
(`docs/failed-media-retry-design.md`).

Wire shape — a map with the reserved key `__error__`:

```
{"__error__": {"class": "input" | "transient", "message": <str>}}
```

- `class` `"input"`: the worker's own decoder rejected **this input's
  payload**. This is the only class a consumer may treat as a verdict on the
  media. An OOM, a model error or a missing dependency still fails the
  whole worker `predict` with an `error` frame.
- `class` `"transient"`: this slot failed for a reason that says nothing about
  the payload. The worker uses it for an input above `grant.max_input_units`;
  the orchestrator can also generate a transient slot for each input if
  the window still lacks memory after a bounded wait. For example, the
  dispatcher can refuse a window that cannot fit a single input in host
  RAM. This sends no worker frame and supplies no batch measurement.
  A separate case follows an **attempted** prediction on Metal. If a
  granted window fails even at one input, the gateway checks the retry
  helper's OOM marker and exception type alongside the error frame's
  measurements. With zero allocator headroom, positive system free
  memory and a retained pool above the load footprint, the gateway
  records the measured OOM and returns a transient slot for
  every affected input. Already delivered replies stand. The gateway
  retires the exhausted worker without replaying the attempted requests
  or marking them unattempted. Only untouched queued work can go back
  for automatic resubmission. The next load inherits a reduced batch cap
  when possible. Consecutive retirements trigger a temporary cooldown.
  A single `transient` slot leaves the entire item eligible for retry,
  even when other slots succeeded. It may appear in the job audit but
  never suppresses future work. An `input` slot among survivors is a
  verdict on that unit, so the item proceeds without it.
- `message` provides human-readable detail for logs and the appropriate
  audit or failure record.

Rules:

- **The count still has to match.** An error slot occupies its input's
  position; `outputs.len() == inputs.len()` remains a hard invariant, so slot
  alignment (and the dispatcher's batch splitting) is unchanged.
- **Absence is today's protocol.** A worker that never emits error slots
  behaves exactly as before, and a gateway that receives none takes exactly
  the old code paths. Workers and orchestrator ship from one repo, so a
  worker emitting slots always meets an orchestrator that understands them;
  the protocol version is not bumped for this additive shape.
- **Malformed is fatal.** A map carrying `__error__` whose body is not an
  object, whose `class` is missing or unknown, or whose `message` is missing
  or not a string, is a protocol violation and is treated like a count
  mismatch (the worker is killed). Guessing would let a broken worker
  fabricate an "undecodable media" verdict, which the gateway persists.
- Ordinary outputs are never inspected for this key beyond the top level: a
  payload map without `__error__` is a payload, and nested occurrences are
  ignored.

The gateway's HTTP predict surface mirrors the same shape additively: a batch
containing an error slot is always encoded as the JSON `{"outputs": [...]}`
envelope (the raw/multipart binary encodings have nowhere to put a typed
failure), where surviving binary outputs keep their
`{"__type__": "base64", "content": ...}` wrapper and failed slots are the
`{"__error__": {...}}` object above. Batches without error slots keep the
byte-identical legacy encoding.

### Desired in-flight items (HTTP predict response header)

`POST /api/inference/predict/{group}/{id}` answers with an additive, optional
response header:

```
x-panoptikon-desired-in-flight-items: <positive integer>
```

It is the number of **items** the orchestrator would like the caller to keep
inside its in-flight predict requests for that model — items and PDF pages,
never pixels, tokens or seconds. It exists because the two sides own
different halves of batch sizing (`docs/batch-calibration-design.md`, "Batch
size UX", split #2): the orchestrator owns the VRAM picture (the ramp, the
anchor, the knee, the GPU's headroom) and the caller sizes its requests "by
keeping the server fed" without ever learning about VRAM. This header is the
whole of what crosses that boundary.

It is a header, not a body field, because a predict answers in three
encodings — `application/octet-stream`, `multipart/mixed` and the JSON
`{"outputs": [...]}` envelope — and only one of them has anywhere to put a
scalar. Every existing client ignores it, and the header is a *response*
header, so the gateway's inbound `x-panoptikon-*` strip does not apply.

How the orchestrator derives it, per model (`inferio/dispatch.rs`,
`desired_in_flight_items`):

- **Priced models** (a known GPU and a cost dimension that scales): the
  dispatcher's current window target in units — the ledger's admitted unit
  budget times `WINDOW_DEPTH_MULTIPLIER` — converted into items through the
  most recently formed window's items-per-unit ratio, or, before any window
  has been formed, through the unit class's seed estimate (1 for
  `item`-priced and for every `count`-aggregated model, ~2 MP for `pixel`,
  ~512 tokens for `token`, 30 s for `audio-second`). Multiplied by a slack of
  2 so that consecutive windows can merge, then bounded by the same
  payload-byte wall the dispatcher applies to a window (`MAX_WINDOW_BYTES`)
  converted through that window's bytes-per-item — past the byte wall a window
  cannot merge another request anyway, so more work in flight buys nothing.
- **A squeezed window publishes the budget it was granted**, not the target it
  asked for. When the GPU cannot afford the admitted unit budget the ledger
  issues a smaller one and flags the grant *squeezed*; the figure is then
  derived from that granted budget (times the same window depth and slack)
  rather than from the anchor-derived target. Publishing the target under
  pressure would keep the caller queueing work for memory the GPU does not
  have, and the resulting window then runs for as long as it takes to chew
  through it at the squeezed batch size, with no re-pricing in between — the
  more squeezed the grant, the longer the server runs on a stale picture. The
  figure still never falls below several of the batches the worker was
  actually given, and an unsqueezed grant restores the target on the very next
  window (the figure is derived from the anchor target and *this* window's own
  grant, never from the already-clamped bound the window was formed under, so
  one unsqueezed grant is enough and an alternating squeeze still publishes
  the target on its unsqueezed windows). The same clamp bounds the *window*
  the dispatcher forms next, since the header can only shorten a caller's
  pipelining and cannot shorten a window that is already formed (nor oblige a
  caller to honour it at all) — and that window bound has no floor, whereas
  the published figure meets core's own floor of 64 items
  (`MIN_IN_FLIGHT_UNITS`). Under a hard squeeze — below ~11 granted units at
  one unit per item, which is where `budget x 3 x 2` falls under 64 — the
  header stops being what shortens the blind window and the window clamp is
  the whole of it.
- **Unpriced paths** have no unit target or grant-based worker packing.
  A positive `max_batch` bounds each frame, even when it exceeds the
  registry default. Without a cap, the bound is `default_batch_size` or
  `default_max_batch`. The in-flight hint always uses the fallback size
  times the slack of 2. A batch maximum does not change how much work
  the caller can keep in flight.

The header is **absent** when the orchestrator has no opinion: a Python-era
inference server, a model that has not dispatched a window yet, or a model
unloaded between the predict and the response encoding. Absent means **no
change from the last figure the caller was given** — never an error, and
never a figure of zero. A caller's *initial* value is its own floor, so a
server that never sends the header leaves the caller at that floor for the
whole run, which is the pre-feature behaviour; a server that sends the header
and then misses one response does not lose the figure it already published.
A caller must never require the header.

What the caller does with it is the caller's business. The gateway's own
extraction jobs (`jobs/extraction.rs`) resize a per-job unit semaphore toward
the figure on every response, clamped between a floor of one request's worth
(64 units, which is also the value the semaphore starts at) and a ceiling
derived from the job's intermediate byte budget, loader slots and descriptor
budget (4096 units at the shipped defaults). Growth adds permits; a shrink is
withheld from permits as they come back rather than taken from work already in
flight.

The same figure also moves the **client's own transport gate**
(`inferio_client.rs`) on the multiplexed path, between a floor of 256
concurrent requests and a ceiling of 4096. That is not a duplicate of the
work budget: a work budget that admits more requests than the transport will
carry produces exactly the failure measured on a wd-vit cold ramp, where the
surplus waits invisibly inside HTTP/2 and the server's own ramp never sees it.
On the
HTTP/1.1 path the gate stays fixed at 256, because there an admitted request
is a socket and a model's batching advice must never move a process's
descriptor usage.

**A caller must bound the figure by its own file-descriptor budget.** The
figure is sized by the *server's* memory picture and the server cannot see the
client's `RLIMIT_NOFILE`, so honouring it literally is how a caller runs out
of sockets: each in-flight predict costs one client socket, and when the
inference server is the same process (the gateway's `inference_local`) it
costs a second for the accepted end, so N items in flight cost up to 2N
descriptors in one descriptor table on top of databases, listeners and worker
pipes. The gateway therefore raises its own soft limit to the hard limit at
startup and caps the ceiling above at
`(soft_nofile - 256) / 2` (`jobs/extraction.rs`, `FD_RESERVE` and
`FDS_PER_IN_FLIGHT_ITEM`). Ignoring a published figure — downward, never
upward — is always allowed.

**A server that publishes a figure must be able to carry it, and the
transport is part of that promise.** Over HTTP/2 every in-flight predict is a
stream, and a server advertises how many streams one connection may carry in
`SETTINGS_MAX_CONCURRENT_STREAMS`. If that number is below the figure the
same server publishes, the surplus requests sit in the client's HTTP/2 layer
where neither side can see them: the dispatcher never merges them into a
window, the ramp never measures a bigger batch, and the published figure rises
forever against a ceiling nothing names. A wd-vit cold ramp measured exactly
that failure — a published figure of 1 632 items against `hyper`'s silent server
default of 200 streams, which froze the calibration anchor at 136 units for
the whole job while `/health` and the logs reported nothing unusual.

This implementation therefore states the number rather than inheriting it:
every listener advertises `MAX_CONCURRENT_STREAMS` (`main.rs`, 512 per
connection, logged once at startup), and the client spreads its concurrency
over independent connections, offering any one of them at most
`H2_STREAMS_PER_CONNECTION` (64) streams. A **third-party peer** — or a
reverse proxy in front of one, which is ordinary in the NAS-gateway /
GPU-server split this protocol exists for — may still advertise less, and a
proxy's own limit is what applies rather than the origin's. A caller cannot
read the peer's setting through `reqwest`, so the honest guidance is the
symmetric pair: a server must advertise at least as many streams as the
largest figure it publishes divided by the items it expects per request, and
a client must not treat a published figure as evidence that the transport
will carry it.

**A published figure is published to *each* caller.** It is a per-model
statement about what the server would like in flight, and every gateway that
holds a client for that endpoint applies it to its own transport gate — so
`N` gateways against one inference server can deliver up to `N` times it. That
is not a starvation risk (the surplus queues in the server's dispatcher, and
the window the ledger grants is what actually reaches the GPU) but it is a
memory one, which is why the bound below exists and is aggregate.

**A stream limit is not a memory limit, and this implementation does not
pretend otherwise.** The predict handler buffers each request body before
parsing it, so an admitted stream holds bytes; but the number of connections
a peer may open is unbounded, so "streams per connection x bytes per body"
bounds nothing. Memory is bounded where it is actually consumed: this
implementation charges every predict body against a process-wide budget
(`inferio::http::PREDICT_INFLIGHT_BODY_BYTES`, 4 GiB — four gateways' worth
of the default `intermediate_data_budget_mb`, and twice the largest single
body it will accept) **before** it reads the bytes, and answers `503` with a
`Retry-After` and `detail.kind = "body_budget_exhausted"` when it is out.
That kind is one of the three that mean *the batch was never parsed and was
never attempted*, so a caller re-submits it exactly as it re-submits a
`worker_died` or a `request_incomplete` request rather than recording a
failure against the media. `/health` reports the budget, what is reserved
right now, and how many requests have ever been refused.

**A fourth classification of the same fact never appears on this wire.** A
caller's own transport can fail before an answer is read, or read to its end
— a connection error, a reset, a `REFUSED_STREAM` past its retries, a read
that times out before the response head, a `GOAWAY` mid-body — and no server
can report that its answer failed to arrive, so the client types it itself
(`InferenceFailure`, `kind = "transport"`, carrying the phase the request
stopped in). It is written down here only so that the three kinds above are
not read as exhaustive: they are exhaustive *on the wire*, and a caller that
re-submits on those alone still loses items to its own transport. Nothing
about the protocol changes for it — no version, no field, no status — and a
server that answered `{"kind": "transport"}` would carry no phase and buy
nothing with it, because the phase is an observation this side made and not a
claim a peer can send.

### Memory sensing (optional response fields)

Added for batch calibration (`docs/batch-calibration-design.md`): the worker
is the only side that has torch, the allocator statistics and the decoded
input, so it reports what it measured and the orchestrator does all the
sizing. Every field here is **optional and additive** — a worker with no
torch, no GPU runtime, or no NVML/amdgpu-sysfs source omits what it cannot measure, and the
orchestrator treats every absent field as "unknown" (never an error). The
protocol version is therefore unchanged (unknown map keys are ignored by
both sides).

Sensing is strictly **passive**: the worker never imports torch and never
initializes a CUDA context in order to answer. If the impl did not import
torch, or imported it without ever initializing CUDA, there is nothing of
ours on the device to measure and the fields are simply absent — a sensing
harness that created a context would itself allocate the 300–600 MB it is
supposed to be measuring, on hosts that were never going to use the GPU.

All memory values are **whole MiB** (`1024 * 1024` bytes), non-negative,
sent as msgpack integers. Durations are milliseconds as a float.

A **memory sample** map (used by several fields below) carries the device's
state at one instant, each key present but possibly nil:

| key | meaning |
|---|---|
| `free_mb` | driver-reported free memory on the worker's GPU |
| `total_mb` | driver-reported total memory on the worker's GPU |
| `free_source` | which driver told us: `"nvml"`, `"amdgpu-sysfs"` (amdgpu's `mem_info_vram_total - mem_info_vram_used` for the worker's own GPU), `"mps"` (Metal's `recommended_max_memory` bounded by the OS's available-RAM figure — see below), `"ram"` (the machine's own RAM statistics on a host with no accelerator — see below) or `"torch"` (`mem_get_info`). Absent/nil when none could answer |
| `reserved_mb` | torch caching-allocator pool size (`memory_reserved`); on a `"ram"` host, this process's OS high-water resident set |
| `allocated_mb` | live tensor bytes (`memory_allocated`); on a `"ram"` host, the live RSS |
| `ram_total_mb` | **new**: `hw.memsize`, the host RAM an `"mps"` free reading is really measured out of. Present exactly when `free_source` is `"mps"`, absent from every other source and from a worker too old to report it |
| `ram_available_mb` | **new**: the same instant's `available`, **before** `free_mb` clips it to `total_mb`. Paired with `ram_total_mb` — one counter read, so the pair is coherent. On a GTT-inclusive `"amdgpu-sysfs"` reading (an APU) it is the deliverable RAM of the GTT clamp, beside `gtt_free_mb` |
| `gtt_free_mb` | an APU's unclaimed GTT (`mem_info_gtt_total − mem_info_gtt_used`): its `free_mb` is free VRAM plus the smaller of this and `ram_available_mb`. Present exactly when an `"amdgpu-sysfs"` reading is GTT-inclusive |

`free_mb`/`total_mb` always come from **one** source, named by `free_source`.
The two do not agree — NVML sees the whole GPU, `mem_get_info` the calling
context's view (measured 3.4 GB apart on the dev box) — so a consumer that
differences two samples, or subtracts our own footprint from `free_mb` to
estimate what other processes hold, must only compare readings whose
`free_source` matches. The worker tries `nvml`, then `amdgpu-sysfs`, then
`torch`, on every host — each tier's own availability is already the platform
test (`nvmlInit` fails permanently on a ROCm host; `mem_info_vram_*` exists
under no other driver's PCI directory), so the effective order is
`nvml → torch` on CUDA and `amdgpu-sysfs → torch` on ROCm. The two
driver-level sources see the whole GPU and answer *before* this process has
a context, which `mem_get_info` cannot do without creating one; `torch` is
last-resort on both backends, and on HIP doubly so — its "free" was
historically process-local (ROCm/hip#348). Consumers treat `"nvml"` and
`"amdgpu-sysfs"` as authoritative whole-GPU readings and `"torch"` as not.
`"amdgpu-sysfs"` names the *driver*, not the filesystem, so a future generic
sysfs-derived reporter cannot inherit that authority by string collision — and
it is the same pair of files the orchestrator's own refresh reads, so both
sides of the ledger speak one vocabulary by construction.

**`"amdgpu-sysfs"` is GTT-inclusive on a verified unified-memory device**
(`PANOPTIKON_UNIFIED_GPU` naming the address the worker itself resolved)
(docs/unified-memory-admission.md, backend B). On an AMD APU the label and the
files are the same, but the arithmetic covers the whole GPU an APU actually
has: `total = mem_info_vram_total + mem_info_gtt_total` (the BIOS UMA
carve-out plus the GTT window its allocations spill into as soon as the
carve-out fills), and `free = (vram_total - vram_used) + min(gtt_total -
gtt_used, ram_available)`, with `ram_available` the RAM the CPU device reads
as deliverable (within the cgroup limit), and both terms of the `min` sent
beside it. The clamp is the load-bearing part:
unclaimed GTT is address space, and the pages behind it come out of the same
RAM every other process is using, so without it a machine under real memory
pressure would read as idle. Every term is required — a GPU whose GTT
counters or whose RAM figure cannot be read reports *no* sample rather than a
VRAM-only one under a label that now means something else. The orchestrator's
refresh applies the identical formula to the identical files for the GPUs
its own probe flagged unified, so the one-vocabulary rule holds here too; the
env var exists because the worker has no inventory and cannot tell the two
kinds of GPU apart (see "Environment" below). With the variable absent every
reading is byte-identical to a discrete GPU's, which is what keeps every
dGPU worker's numbers where they were.

**`"mps"` is the unified-memory reading** (docs/unified-memory-admission.md,
backend A). `total_mb` is Metal's `recommendedMaxWorkingSetSize`
(`torch.mps.recommended_max_memory()`) — the policy budget for accelerator use
of the machine's RAM, which is what allocations are actually judged against and
is *not* a constant: raising the GPU wired limit moves it. `free_mb` is
`max(0, min(total, ram_available))`, where `ram_available` is the RAM that
exists minus the RAM the kernel says is held: `hw.memsize − wired −
compressor − anonymous pageable`, from `host_statistics64`'s `wire_count`,
`compressor_page_count` and `internal_page_count` (the last being
`vm.page_pageable_internal_count`, which excludes wired pages). That is what
Activity Monitor calls used. The file-backed cache (`external_page_count`) is
left counted as available at normal pressure — the kernel drops clean file
pages on demand — but taken at warning, where macOS makes room by compressing
and swapping other memory; purgeable pages are counted as taken, the
conservative side. The RAM term is the load-bearing
part: the memory is the whole machine's, so external pressure has to be read
from the OS — there is no accelerator-level free counter on that GPU at all —
and a browser eating 40 GB then shows up exactly the way a game eating VRAM
does on a dGPU. The orchestrator computes the same formula over the same
counters (`mps.rs::available_bytes`), which is the only way the two readings
mean one thing.

`total_mb` and `free_mb` are therefore in **two currencies**: the total is a
policy budget over the machine's RAM (110 100 MiB on an M3 Max) while the free
figure is measured out of `hw.memsize` (131 072) and clipped to it. Anything
differencing them loses the 20 972 MiB in between, which is why the sample also
carries `ram_total_mb`/`ram_available_mb` — the unclipped pair, from one counter
read — and why the orchestrator sums external usage in that domain instead
(docs/unified-memory-admission.md, backend A).

**Neither side may use `free + inactive`, and the worker may not use psutil
here** (both measured on an M3 Max). macOS ages a process's
touched-then-idle anonymous pages onto the inactive queue, so under a hog
pinned at 61 440 MiB the free + inactive reading rose 11 888 MiB in 167.5 s —
4.2 GiB a minute of memory nothing had released — and the ledger priced only
37–51 GiB of an 89 600 MiB hog. Worse, inside a process allocating on MPS
`psutil.virtual_memory().available` froze: an identical 111 196 MiB across
4 → 24 GiB of that process's own allocation, so the worker's live free sample
sat at the device total and its clamp could never bite. The kernel counters
above move correctly in both cases: Metal's buffers are wired, so the reading
falls with the process's own allocation.

**`"ram"` is the CPU-priced host's reading** (docs/unified-memory-admission.md,
backend C), and it is the degenerate case of the unified model: there is no
accelerator pool to intersect with, so `total_mb` is physical RAM and
`free_mb` is the per-platform available RAM, bounded by it: on Linux
`MemAvailable` less `SReclaimable` (`/proc/meminfo`), because `MemAvailable`
counts reclaimable slab that the kernel may not free before it kills a
process, and under strict overcommit (`vm.overcommit_memory = 2`) at most
`CommitLimit − Committed_AS`, at least 0, since a private allocation fails
there while RAM is still free; on Windows the smaller of `ullAvailPhys` and `ullAvailPageFile`
(`GlobalMemoryStatusEx`); on macOS the kernel-counter formula above, since
psutil's `available` is disqualified there for the reasons just given. It is
authoritative (whole-machine by construction, and the only reading such a
host has), and the orchestrator's own refresh reads the same figures under
the same label.

**The tier is gated on the spawner's `INFERIO_DEVICE=cpu`, not on the absence
of an accelerator**, and is checked *before* every other tier rather than
after. Both halves matter. A worker with no torch, no NVML and no HIP pin is
also what a remote-API impl or a `none`-class model looks like on a CUDA host;
reporting host RAM there — under a label consumers treat as authoritative,
against a GPU whose total is a card's VRAM — is precisely the
different-currency error the ledger's own total check exists to catch. How a
host was priced is a fact only the orchestrator has, so it states it. And on a
host it *has* stated, no accelerator tier may answer either: such a machine can
have an NVIDIA card in it whose NVML would happily describe a GPU nothing is
running on.

`load` `ok` may additionally carry:

| field | meaning |
|---|---|
| `base_mb` | the worker's whole-**process** device footprint after load (CUDA context + workspaces + weights), not just its allocator footprint; on a `"ram"` host, the growth of the process's resident set across the load window. Absent — never zero — when the process demonstrably put nothing on the device it is priced against (no torch, a remote API, or a torch-importing engine like CTranslate2 whose VRAM the allocator never sees, unless that engine's own footprint was verified: `"nvml_process"` below) |
| `base_method` | how `base_mb` was obtained: `"nvml"` (own-PID `usedGpuMemory`), `"fdinfo"` (this process's own VRAM on its own GPU per DRM fdinfo — NVML's ROCm twin, same rank, HIP-only), `"kfd"` (the same quantity from KFD's per-process counter `/sys/class/kfd/kfd/proc/<pid>/vram_<gpu_id>`, used on a discrete GPU where it exceeds fdinfo, which misses part of a process's compute memory on some kernels; the entry is found by PID in the initial PID namespace and by the DRM clients' PASID elsewhere, and is not used when another process holds that PASID too, as a fork does), `"mps"` (`torch.mps.driver_allocated_memory()` at load end — per-process *by construction*, since each process owns its Metal heap, so it is the same rank as the other two and needs neither a PID lookup nor a plausibility floor), `"rss"` (the growth of this process's resident set across the load window, on a `"ram"` host — see below), `"free_delta"` (driver free-memory delta across the load), `"alloc_delta_measured"` (**new 2026-09-04**: allocator peak delta plus the accelerator context this process *measured* itself, as the GPU free-memory delta across the first CUDA initialisation, taken before the impl allocated anything) or `"alloc_delta"` (allocator peak delta plus the fixed context allowance — the same formula with an assumed context instead of a measured one, and the last resort when no free reading was available to measure with). One more value, `"nvml_process"`, is reported only by an engine with its own CUDA allocator (CTranslate2 in `faster_whisper`) whose resolved device is `"cuda"`: NVML's own-process figure, positive, on a host not priced in RAM. Its `device_kind` is then `"cuda"` and its `gpu_uuid` is NVML's. Such an engine never reports a free delta, which could be another program's memory. The orchestrator registers that `none`-class replica as a resident only: its footprint is charged on that GPU, and it gets no grant. Always names the term that actually produced the reported number, and the two `alloc_delta*` spellings are two different formulas precisely so a stored profile cannot claim a measured context it never had |
| `reserved_at_load_mb` | allocator pool size right after load; the orchestrator's footprint and occupancy accounting prices later pool growth against this |
| `allocated_at_load_mb` | live-tensor bytes right after load; the baseline the **cost fit** prices batches over (`peak_allocated − allocated_at_load`). On the `"mps"` and `"ram"` currencies it is that currency's live figure at load end — `current_allocated_memory()` and the resident set — since neither platform records an allocated peak of its own; see below. A worker too old to send it yields no fit samples at all, exactly as a missing `reserved_at_load_mb` does |
| `rss_at_load_mb` | Resident host memory at the end of a CUDA or ROCm load. This is the baseline for the worker's host RAM cost. It also applies to a CTranslate2 CUDA engine even if torch never initialized CUDA. Omitted on CPU or MPS and when RSS is unavailable. |
| `dtype` | the load precision in use, one of `"fp16"`, `"bf16"`, `"fp32"`, or `"unstated"` (part of the calibration profile key). **`"unstated"` is a value, not a failure**: the key needs every component or the entry can never be read back, and only four shipped impls negotiate a precision through `select_dtype`, so an omission here silently costs every other model its whole stored profile. It is stable for a given impl, so an entry written under it is found again by the next run; the day that impl does negotiate one, the key moves and the old row is ignored exactly as a dtype *change* is. Absent only when the report carries no `base_mb` either — nothing to key, nothing to persist, and a worker that measured nothing answers exactly as it did before any of this existed. **Renamed 2026-09-04: the sentinel used to be spelled `"unknown"`.** It says the impl stated no precision, which is not the same fact as the worker having failed to look, and a key component that reads as a failure invites a consumer to treat it as one. The rename moves the profile key, so every profile stored under the old spelling stops matching and is ignored exactly as a stale epoch is — deliberate, and cheap, because nothing had been released under the old sentinel |
| `dtype_method` | how `dtype` was arrived at: `"selected"` (the impl negotiated it — `inferio.impl.utils.select_dtype`, or an instance `resolved_dtype`), `"attribute"` (a real `torch.dtype` held on the instance), `"inferred"` (read off the loaded weights: the first floating-point parameter, else buffer, of the first `torch.nn.Module` found on the instance or one level inside it) or `"unstated"` (nothing answered — a CTranslate2/ONNX engine, a remote API). Additive and **diagnostic only**: nothing keys on it, and the profile is keyed on `dtype` whichever method produced it. Reported whenever `dtype` is. **Renamed with the `dtype` sentinel above, from `"unknown"`**: one vocabulary, one rename — a `dtype` of `"unstated"` and a `dtype_method` of `"unstated"` are the same fact stated twice, and leaving the method spelled the old way would have made them look like different ones |
| `gpu_uuid` | the GPU the worker's CUDA device 0 actually resolved to, in nvidia-smi/NVML form (`"GPU-<uuid>"`). This — not the device-visibility variable the orchestrator spawned it with (`CUDA_VISIBLE_DEVICES`, or a bare device index in `HIP_VISIBLE_DEVICES` on ROCm) — is the authoritative GPU identity for the calibration ledger. It is also what makes an *operator's* ambient index-form mask survivable: nvidia-smi ignores that variable, so the host cannot map the indices to its own rows, and the ledger admits the row this field names instead. Absent when the worker has no initialized CUDA device, **and always absent on a ROCm (HIP) build** — see below |
| `gpu_name` | that GPU's marketing name as torch reports it (e.g. `"NVIDIA GeForce RTX 5090"`), informational. The calibration profile records the orchestrator's own inventory name for the GPU, not this, and as provenance rather than as key — the key is `gpu_arch` below. On MPS torch has no GPU struct to ask, so the worker derives `"Apple M3 Max (128 GB)"` from the same two sysctls (`machdep.cpu.brand_string`, `hw.memsize`) and the same rounding the orchestrator's probe uses. On a `"ram"` host it is `"CPU (64 GB)"`, derived the same way from physical RAM and the same round-up-to-4-GiB rule |
| `gpu_arch` | that GPU's **architecture**, and the GPU half of the calibration profile key: `"sm_<major><minor>"` from `torch.cuda.get_device_capability()` on CUDA (`"sm_120"`), the `gcnArchName` of `get_device_properties(0)` on ROCm with the per-host feature suffixes after `:` stripped (`"gfx1100:sramecc+:xnack-"` → `"gfx1100"` — xnack and sramecc are settings, not architectures), the chip family from the Mac's `machdep.cpu.brand_string` on MPS (`"Apple M3 Max"` → `"apple-m3"`: the variant suffix only scales core counts, so an M3 and an M3 Max run the same kernels), and `"cpu"` on a `"ram"` host. Keyed on the architecture rather than the SKU because memory per unit follows which kernels run and kernel choice follows compute capability — a 5070 and a 5090 pick the same attention path; what differs between them is throughput and total memory, neither of which the profile stores. Absent, never guessed, when nothing answers. The orchestrator derives the same string itself from `compute_cap` (CUDA) and `gfx_target_version` (ROCm), so this field is the authority only on MPS and CPU, and the cross-check everywhere else |
| `gpu_bdf` | the GPU's PCI address as the worker read it from `get_device_properties(0)`'s `pci_domain_id`/`pci_bus_id`/`pci_device_id`, rendered `"dddd:bb:dd.0"` in lower-case hex. The function digit is always `.0`: the GPU function of an amdgpu device is 0 (the HDMI/DP audio controller is `.1` of the *same device*), which is how the orchestrator's own probe renders it too, so the two sides join. Reported on CUDA hosts as well — additive, and harmless where the UUID already identifies the GPU. Absent on a torch build that exposes no PCI fields, unless the fdinfo fallback below answered — which today means absent on the shipped CUDA build, whose venv pins torch 2.7.1 (`_CudaDeviceProperties` grew the PCI fields in 2.8, and the fdinfo fallback is HIP-only): this field goes live on CUDA when that pin moves to >= 2.8, and until then the identity chain it feeds is load-bearing on ROCm alone (the `rocm` extra pins torch 2.11) |
| `gpu_total_mb` | that GPU's total VRAM per torch (`get_device_properties(0).total_memory`), in MiB. Deliberately a *second* source for a number the orchestrator can also read from the driver: it is what a non-UUID GPU match is cross-checked against. **On MPS it is `recommended_max_memory()` and it is not a cross-check but the authoritative figure**: the orchestrator seeds that GPU's total at ≈75 % of RAM (Metal's default) and adopts the reported number on the first load report, sanity-bounded by physical RAM alone — a raised GPU wired limit legitimately puts the real figure 20 % away from the seed (docs/unified-memory-admission.md, DP-4). **On a `"ram"` host it is physical RAM**, reported but not cross-checked: `device_kind = "cpu"` alone places such a worker on the CPU device, and no other report ever reaches that device. It is not adopted — the orchestrator read that number itself at probe time |
| `gpu_integrated` | ROCm only: HIP's `integrated` for that GPU (`get_device_properties(0).is_integrated`), true on an APU. The orchestrator compares it with its own verdict (amdgpu's APU flag) at admission and logs one WARN per GPU when they disagree; it never changes placement or pricing |
| `max_tokens` | **new 2026-09-06**: the per-item **token window** the worker resolved for the loaded impl by introspecting it (its `max_seq_length`) — tier 2 of the token resolution order in "Memory grants" above, and the same job `canvas_pixels` below does for a `pixel` model. Reported whatever the model's cost unit is, for the same reason: the worker has no unit at load time. Absent when nothing could be read or the reading fell outside the 16..1 000 000-token band |
| `canvas_pixels` | **new 2026-09-04**: the per-item **pixel canvas** the worker resolved for the loaded impl by introspecting it — tier 2 of the resolution order in "Memory grants" above, run once the impl's own objects exist. This is the orchestrator's only way to learn a ceiling that lives in an `AutoProcessor` config downloaded with the weights (`doctr/dots_ocr`), and it is what the orchestrator prices that model's windows at when the registry declares nothing; a registry declaration always wins. Reported whatever the model's cost unit is — the worker has no unit at load time, since the cost dimension only reaches it on a grant, so the pixel-only rule is applied orchestrator-side. Absent when nothing could be read or the reading fell below the 512x512 floor: absent means "no canvas", never zero and never a guess |
| `torch_version` | `torch.__version__` (e.g. `"2.7.1+cu128"`), part of the calibration profile key. Only the worker knows which torch its venv holds. Absent when the impl never imported torch |
| `device_kind` | Actual placement reported by the engine or detected through torch. Values are `"cpu"`, `"cuda"`, `"rocm"` and `"mps"`. Omitted for an unknown device, including a remote API with no local engine. |
| `memory` | a memory sample taken right after load |

An explicit CPU pin applies before load. A CPU report places the replica
against host RAM even when a GPU is installed. CTranslate2 can report
CUDA and its own process footprint via `nvml_process` without initializing
torch CUDA. The PyPI CTranslate2 wheel has no ROCm backend, so Whisper
uses the CPU with a ROCm torch build. In that case the worker discards
pre-load GPU readings and measures the load against host RAM.

**GPU identity across backends.** On CUDA the identity is `gpu_uuid`, which
is byte-identical to what the orchestrator's inventory holds, so registration
is an exact match and nothing else is consulted. On ROCm there is no such
string: torch >= 2.5 renders a UUID from the ASIC serial, but it is a *third*
vocabulary — matching neither KFD's `GPU-<16 hex>` nor amd-smi's 8-4-4-4-12
form — and on consumer GPUs without a fused serial it is identical for every
card of a model. The worker therefore reports **no `gpu_uuid` at all** when
`torch.version.hip` is set, and the orchestrator keys those replicas on
`gpu_bdf`, cross-checking `gpu_total_mb` against the GPU's own total before
admitting them (±5% or ±512 MB). A match it cannot cross-check is refused, and
a refused replica simply dispatches unpriced — the pre-calibration behaviour
(`docs/rocm-batch-calibration-parity.md`, D3).

On a **unified** ROCm GPU (an APU) that cross-check accepts **either** of
two figures, each within the same tolerance: the GPU's admission total
(carve-out + GTT) or the BIOS carve-out alone. Which of them HIP reports as
`total_memory` there is genuinely unknown until the BC-250 field pass, and
refusing on the unknown would leave every APU host unpriced — the state
backend B exists to end. The either-of rule widens the check by exactly one
candidate; a figure that is neither is still refused
(docs/unified-memory-admission.md, backend B).

`gpu_bdf` has one fallback source, used only on a ROCm build whose torch is
too old to expose the PCI fields: the DRM client holding the most VRAM in
`/proc/self/fdinfo` (`drm-pdev` + `drm-client-id`, or amdgpu's `pasid` on
drivers without it, with `drm-resident-vram` or its deprecated amdgpu alias
`drm-memory-vram`, deduplicated by that client identity). It
answers nothing unless one GPU strictly dominates, because a HIP-pinned
process still holds render nodes for every ROCr-visible GPU — the pinned one
is merely the one it allocated on.

The same fdinfo parse, filtered by that identity address instead of ranked by
it, is what `base_method: "fdinfo"` reads: an absolute whole-process footprint
on the worker's own GPU, which is what `base_mb` is defined as, obtained
without root, without amdsmi and without NVML's PID-namespace caveat (the
worker reads *itself*). It is HIP-only and it is floored: fdinfo's memory stats
for compute allocations are VM-walk-based and need a recent kernel, so a
reading materially below the worker's own allocator pool is rejected as an
under-report and the coarser tiers answer instead — an under-measured base is
headroom the ledger would hand out twice. The comparand is the **absolute**
post-load pool (`reserved_at_load_mb`), not the load window's growth: fdinfo
reports absolute whole-process VRAM, so the two only coincide on a process's
*first* load, and a windowed comparand would wave an under-report through on
every reload into an already-loaded worker. The windowed delta is the fallback
for the one case that leaves the absolute figure unknown — the allocator could
not be read after the load at all.

On a verified unified-memory device that footprint is VRAM **+ GTT**, for the same
reason the sample above is, and the tier's *upper* sanity bound (a reading at
or above the GPU's own capacity is a parse or accounting artefact, not a
footprint) is measured against **carve-out + GTT** there rather than against
what HIP reports as `total_memory` — which may be the BIOS carve-out alone,
512 MB being a common default, a figure any GTT-inclusive footprint worth
measuring exceeds. The bound is kept, with the comparand the sysfs tier
already reads; the under-report floor is unchanged and is still the one that
matters most, because too small is the direction the ledger cannot absorb.

#### The accelerator context probe

`base_method: "alloc_delta_measured"` reports a context this process measured
for itself rather than the fixed per-backend estimate `"alloc_delta"` assumes
(700 MiB on every backend: at least the largest context measured or
extrapolated on either, since too small is the unsafe direction). How it is
measured matters, because the
sensing module may not create a CUDA context of its own:

- **A watcher, not a call.** The context is created lazily by whatever the impl
  does first inside `load()`. A daemon thread started by `begin_load` polls
  `torch.cuda.is_initialized()` — a module flag; it initialises nothing — every
  5 ms and takes one free-memory reading the moment it flips. A process that
  never initialises CUDA costs one sleeping thread and reports nothing.
- **The allocator pool is subtracted, and read first.** The flag flips at the
  end of torch's `_lazy_init`, before the weights are copied, but a small
  allocation can land in the milliseconds after it; whatever landed is visible
  in `memory_reserved()` at the same instant, so subtracting it makes the figure
  "everything we took from the driver that is not in the allocator". The pool is
  read *before* the free memory so that an allocation landing between the two
  reads over-states the context — which over-states the base, the safe
  direction. The other order would under-state it.
- **The baseline is refreshed while it waits**, every 250 ms. `begin_load`'s
  reading can be minutes old by the time an impl initialises CUDA (weights are
  downloaded and deserialized first), and an external process *releasing* memory
  in that window would make the measured context too small — an under-stated
  base over-admits. A refresh that races the flip is discarded, since a reading
  taken after the flip already contains the context.
- **Every reading comes from the same driver source** as `begin_load`'s, and the
  probe runs only when that source is a driver-level one (`nvml` or
  `amdgpu-sysfs`): a delta between two sources is not a delta, and no other
  source can answer before CUDA is live.
- **Plausibility band 64–2048 MiB.** The probe's window is milliseconds wide, so
  another process starting or stopping inside it lands in the same delta. A
  measurement outside the band is discarded and the estimate is used. The
  ceiling is generous rather than tight — over-stating the context under-admits,
  the safe direction.
- The probe's deadline is 600 s, the orchestrator's `load_secs` default, so it
  cannot meaningfully outlive the load it belongs to. It is collected from the
  load-failure path as well as on success, and whatever it measured is kept: a
  context is a fact about the process, not about the load that created it.
- A worker that measured its context, or whose base the estimate priced, logs
  one INFO line naming the figure and, for the estimate, why the context went
  unmeasured: no driver reading before the load, the GPU already initialised,
  or no usable reading.

Two plausibility bounds elsewhere in the base measurement are built from the
same allowance, one pointing each way:

- The **free-delta ceiling**. A free-memory delta above
  `reserved_delta + context + 2048 MiB` is judged contaminated by another
  process rather than ours, and the allocator-delta tier answers instead. The
  2048 MiB covers memory this process legitimately holds outside the caching
  allocator — cuDNN/cuBLAS workspaces, NCCL buffers, driver bookkeeping. The
  test is not circular: the context was measured across the initialisation
  window alone, independently of the whole-load delta it bounds.
- The **fdinfo under-report floor**, its mirror: a per-process VRAM reading more
  than 256 MiB below our own allocator pool is rejected as an under-report. The
  reading is expected to be *larger* than that pool (the HIP context and every
  non-torch allocation ride on top of it), so only a shortfall is suspicious,
  and the two innocent shortfalls fit inside 256 MiB with room to spare: MiB
  truncation on both sides, and pages the driver has evicted since we committed
  them, since `drm-resident-vram` counts *resident* pages rather than reserved
  ones. A reading that missed a HIP context under 256 MiB still passes as
  jitter (199 MiB was measured on gfx1030).


`predict` `ok` may additionally carry:

| field | meaning |
|---|---|
| `memory` | a memory sample taken right after the call |
| `measurements` | array of per-batch measurement maps, in execution order |

A measurement map describes one GPU batch the worker actually ran:

| key | meaning |
|---|---|
| `items` | number of inputs in the batch — a plain count |
| `units` | the batch's size in the model's declared cost dimension, as the packing harness priced it (`sum` of per-item units, `max × count`, or the item count). **Reported only when the batch ran to completion and the executed GPU batch matches the planned batch** — see below |
| `reserved_before_mb` / `peak_reserved_mb` | allocator pool size before the batch and its high-water mark during it; the mark is null when the pool ended below its pre-batch size without passing it, since torch's mark then still holds the pre-batch pool |
| `reserved_after_mb` | **new 2026-09-07**: the allocator pool **after** the batch. This, against `reserved_before_mb`, is what answers "did this batch grow the pool" — the question the orchestrator's warm/high-water split turns on. `peak_reserved_mb` cannot answer it on MPS, where it is a 20 ms sampler's in-batch maximum and so exceeds the post-batch reading by construction: every MPS batch read as pool-growing, the knee ring took 0 samples against the control's 914, and the ramp lost its only brake. Absent from a worker too old to report it, where the orchestrator falls back to the peak |
| `allocated_before_mb` / `peak_allocated_mb` | live-tensor bytes before the batch and their high-water mark during it. `peak_allocated_mb` is the orchestrator's **cost fit** basis, taken over `allocated_at_load_mb`; it has no caching hysteresis, so every clean priced batch is a fit sample whether or not the pool grew |
| `peak_rss_mb` / `rss_after_mb` | a CUDA or ROCm worker's resident set: its in-batch maximum (the 20 ms RSS sampler; on Linux the larger of it and `VmHWM`, reset at batch start through `/proc/self/clear_refs`, which can catch a peak shorter than the sampler's interval) and its level after the batch. The orchestrator books host RAM on the CPU device from them. `peak_rss_mb` is absent wherever `rss_at_load_mb` is. A `"ram"` worker sends `rss_after_mb` too: the orchestrator takes its footprint from that level, not from `reserved_after_mb`, which there is a peak that never falls |
| `rss_before_mb` | the same resident set read at batch start, immediately before `predict`; sent wherever `rss_after_mb` is, absent from an older worker. The orchestrator uses it as the batch's baseline when the resident set fell between batches, and otherwise falls back to the previous `rss_after_mb` |
| `duration_ms` | wall time of `instance.predict(batch)` |
| `alloc_retries` | **new**: `torch.cuda.memory_stats()["num_alloc_retries"]` measured across this batch — how many times the caching allocator had to release its cached blocks and retry a `cudaMalloc`. A **per-batch delta**, not the process total, and reported only when both ends of the delta could be read. It is what a full card costs before it costs an out-of-memory: a window that stretched with `alloc_retries = 0` was slow for some other reason. CUDA only, and gated on the *currency* rather than on what torch can see — MPS and a RAM-priced host keep no such counter and omit the key, and so does a RAM-priced host with a CUDA device visible to torch |
| `oom` | `true` when this batch raised an out-of-memory condition the harness **classified** as one (see `oom_class`), **or** when the impl's own halving loop absorbed one *anywhere* inside the `predict` call (an impl that calls `run_with_oom_retry` more than once per `predict` — a text tower and an image tower, say — has its halvings counted across all of those calls, not just the last). A negative sample for the orchestrator's deflation path; absent/false normally. **Changed 2026-09-04:** a failure the classifier does not recognise now leaves this absent, where before any error text containing the words "out of memory" set it — measured: 15 spurious negatives on a GPU with 96 GB free from one impl's wording |
| `throughput_collapse` | `true` when this *pool-growing* batch was an upward-or-equal step in `units` against the previous pool-growing batch **and** its units/sec fell below the collapse ratio times that batch's. On Windows' WDDM the driver's sysmem fallback turns over-admission into a silent throughput collapse rather than an OOM, so this is the synthetic negative sample that stands in for the missing exception. A smaller (e.g. tail) batch or a non-growing one is not comparable and is never flagged; a flagged batch does not become the new comparator, so a persistent spill cannot normalise itself. **A candidate, not a negative**: the host deflates on it only where the same batch's pool grew past the device's free reading (design doc, "The worker's verdict is a candidate") |
| `spilled` | `true` when, after this batch, the worker's pool exceeded NVML's used memory on the GPU by more than 512 MiB, both from one sample: part of the pool is in system memory. Only on CUDA under the Windows display driver (native Windows, WSL2, Docker Desktop). A negative sample the host deflates on without further corroboration; the batch's outputs are valid. The worker then releases the pool and runs the rest of the window at half this batch's size, never above the grant; once a spill outlives its release, it releases nothing until a batch does not spill, and still halves. On the grantless path it halves nothing, since the window is one call (design doc, "Windows display driver: the pool outgrows the card") |
| `next_over_budget` | `true` when the next item in packing order would have pushed this batch past the grant's `unit_budget`, as the harness priced it, and the batch carries at least half of that budget: it is as full as whole items allow. Never on a window's last batch, nor on a batch the shape ceiling, the memory clamp or `user_cap_items` stopped while the next item still fit. The orchestrator counts such a batch as having run at its budget even below `FULL_BATCH_RATIO` of it. Absent/false otherwise |
| `regrow_mb` | **new**: pool MiB the **first** batch after a release grew back, `peak_reserved_mb − reserved_before_mb`. Absent on every other batch, and after a release that returned nothing. The `cudaMalloc`s happen inside `predict`, so this batch's `duration_ms` *contains* the re-grow and is not a measurement of it |
| `regrow_after` | **new**: which release the re-grow followed — `"trim"` (the orchestrator asked), `"shrink"` (this worker's own reactive rule, including a mid-window pressure release), `"growth"` (released before a batch larger than every batch since the last release, always on a host whose driver spills to system memory, and on a CUDA GPU that fails a full allocation only when free memory above the grant's `device_reserve_mb` is below the grant's price for that batch or unread), or on a spilling host `"spill"` (released after a `spilled` batch). Present with `regrow_mb`. Each is a different population with a different remedy; the orchestrator reports only `"trim"` |
| `trimmed` | `true` on the **first** measurement of a window the worker's reactive shrink released the allocator pool before (see "Reactive shrink and trim"). Advisory: it explains why this batch grew the pool from (near) nothing and why its throughput is not comparable to the previous window's. Absent/false normally |
| `oom_class` | **new 2026-09-04**: present exactly when `oom` is `true`, as `{source, exception, free_mb_at_failure, device, host_ram?}` — *why* the harness called this an out-of-memory condition, so the orchestrator can trust a structural signal and corroborate a textual one instead of guessing from a message it never sees. Absent when `oom` is absent, and **absent means the worker saw no out-of-memory condition**, including on a batch that failed for some other reason: the orchestrator must not deflate on such a failure |
| `free_mb` | **new 2026-09-04**: driver-reported free memory on the worker's GPU, read immediately **before** this batch ran — the very sample the defensive clamp compares against `grant.mb`, reported rather than discarded. Absent when nothing could be read, and absent on the grantless compatibility path, which takes no pre-batch reading |
| `free_source` | **new 2026-09-04**: which driver produced `free_mb`, from the same vocabulary a memory sample's `free_source` uses (`"nvml"`, `"amdgpu-sysfs"`, `"mps"`, `"ram"`, `"torch"`). Present exactly when `free_mb` is |
| `gtt_free_mb` / `ram_available_mb` | the two terms of an APU's GTT clamp, exactly as a memory sample carries them and from the same read as `free_mb`. Present exactly when that reading is GTT-inclusive |
| `ram_total_mb` / `ram_available_mb` | **new 2026-09-07**: the RAM domain `free_mb` was clipped from, exactly as a memory sample carries it and from the **same counter read** as `free_mb` itself. Present exactly when `free_source` is `"mps"`. Without it a per-batch reading was priced down the orchestrator's no-basis fallback while the response-level sample beside it took the RAM branch — the same instant, two prices, `hw.memsize - recommended_max_memory()` apart (8 192 MiB on the M3 Max) |
| `clamped` | **new 2026-09-04**: present only when this batch actually ran **smaller** than its granted budget, as `{from_units, to_units, free_mb}` — the granted per-batch unit budget, what it was shrunk to, and the free reading taken before the batch. Absent on every batch that ran at its granted budget. **Extended** with an optional fourth key, `reason`: `"index_limit"` when what shrank the batch was an impl's shape ceiling (`max_batch_for`, or the impl's own equivalent inside `predict` — see "Memory grants") rather than the defensive memory clamp, and `"host_ram"` when a GPU worker's batch was shrunk by free host RAM against `grant.ram_mb`, which the orchestrator treats as the memory clamp. `reason` is **additive and absent by default**, and absent means the memory clamp, so nothing an older orchestrator reads changes. When both bound the same batch, one map spans them: `from_units` is the granted budget, `to_units` is what ran, and `reason` names the constraint that set `to_units`. `free_mb` is **optional**: the memory clamp always has the reading that decided it, but a shape ceiling is decided by the batch's shapes and carries one only when the worker happened to have taken it |

The fields of `oom_class` are listed below.

| key | meaning |
|---|---|
| `host_ram` | Optional boolean, false when absent. True for a host allocation failure (Python `MemoryError`, CPU allocator wording or the host marker) only when all OOM evidence, including absorbed retries, points to host RAM. Device failures take priority. |
| `source` | `"typed_exception"` — the failure *was* an allocator exception the worker could name by type (`torch.OutOfMemoryError`, which is the same class on CUDA and on HIP builds, or the interpreter's own `MemoryError` for host RAM). Structural: no text was consulted, and the orchestrator can act on it alone. `"marker"` — an `INFERENCE_OOM_*` marker raised by the impl helper (`inferio.impl.utils.run_with_oom_retry` gives up at a single item), or that helper's halving counter moving inside the call. Also structural: the marker is our own code stating a classification it made from a typed exception one frame lower. `"message_pattern"` — none of the above matched and the text was **driver-shaped**, by one of three rules, all matched case-insensitively: a listed allocator/driver string that never says "out of memory" in the first place (`mps backend out of memory`, `enforce fail at alloc_cpu.cpp`, `cublas_status_alloc_failed`, `cudnn_status_alloc_failed`, `cusolver_status_alloc_failed`, `cusparse_status_alloc_failed`, `cufft_alloc_failed`, `cudaerrormemoryallocation`, `hiperroroutofmemory`, `hiperrormemoryallocation`); the pair `defaultcpuallocator` + `allocate memory`; or the words **`out of memory` together with a device-API token as a whole word** (`cuda`, `hip`, `rocm`, `nvml`, `xpu`, `sycl`), which is the one open rule and covers the many spellings that exist in the wild (`CUDA out of memory. Tried to allocate …`, `CUDA error: out of memory`, `CUDA driver error: out of memory` from the expandable-segments path, older torch's `cuda runtime error (2) : out of memory`, CTranslate2's `CUDA failed with error out of memory`, and each of those with HIP in place of CUDA). A bare `out of memory` substring with **no** device named is deliberately not a match: it is the one match measured firing on a healthy model. MPS is the reason the tier exists at all — an MPS allocation failure is a plain `RuntimeError` whose message is its only signal, and there is no other form of it |
| `exception` | the failing exception's type name, qualified when the type is not a builtin (`"torch.OutOfMemoryError"`, `"RuntimeError"`, `"MemoryError"`). The literal string `"run_with_oom_retry"` when the classification came from the halving counter rather than from an exception — a batch that *succeeded* after the impl absorbed an out-of-memory condition internally has no exception to name |
| `free_mb_at_failure` | what the **allocator** had left at the moment of the failure, read then. `null` when nothing could be read. This is the corroboration a `message_pattern` classification needs before the orchestrator deflates on it: an out-of-memory claim made while the allocator had tens of GB to give is a wording, not a condition. On CUDA, ROCm and CPU it is the device's free memory. On **MPS** it is the allocator's own headroom — `recommended_max_memory()` scaled by `PYTORCH_MPS_HIGH_WATERMARK_RATIO`, minus `driver_allocated_memory()` — because what refuses an MPS allocation is that ceiling and not RAM: a 5.38 GiB ceiling failing on a Mac with 103 918 MiB of its 110 100 free reported "free" as 103 918 and had every MPS out-of-memory report contradicted |
| `device` | which device the two memory figures describe, as `"<backend>"` or `"<backend>:<gpu uuid>"` (`"cuda:GPU-1234…"`, `"rocm"`, `"mps"`, `"cpu"`, `"unknown"`). It exists so a reading can never be attributed to the wrong GPU on a multi-GPU host |

**What the orchestrator does with the three batch measurement fields**
(`panoptikon/src/inferio/ledger/`; the worker's side of each is above and
none of this changes what it sends):

- **`free_mb` / `free_source`** are folded into the GPU's freshest free
  reading exactly as a memory sample's are, and under exactly the same rules:
  a source that is not the GPU's own authoritative one is dropped (NVML and
  `mem_get_info` disagree by gigabytes, and alternating them swings the
  external term for no physical reason), a reading captured before a resident
  left the GPU is refused rather than allowed to undo that departure's
  credit, and the response's own `total_mb` is the currency check on all of
  them together. Within one response the readings are applied in measurement
  order and the response-level `memory` sample last, because that is the
  order the worker took them: each `free_mb` is a *pre*-batch reading and
  `memory` is taken after the final batch. The effect is that `external_mb`
  and every grant priced against it now follow the world at response cadence
  rather than at the window boundary (measured ageing to 166.9 s before). A
  window that ended in an OOM contributes its readings too — the
  reading describes the GPU, not the batch's outcome.
- **`clamped`** excludes that batch from the **throughput-knee** series and
  from nothing else. A clamped batch ran at a size that was not the model's
  choice — live free memory allowed less, or the impl's shape ceiling did —
  so its rate is not evidence about where this model's throughput curve
  bends; its allocator peaks are still honest and still feed the cost fit.
  The *decision* reads only the **presence** of the map.
  The map is read from `from_units`/`to_units`: they are the pair that says
  what was clamped from what, and a map carrying neither is not a clamp.
  `free_mb` is provenance and is **optional on the wire** — a shape ceiling
  is decided by the batch's shapes and carries a free reading only when the
  worker happened to have one — so an orchestrator that requires it drops
  exactly the clamp that will bind again on every similar batch.
  **`clamped.reason` reaches the settle log and nothing else.** The ledger
  puts `clamped_samples` and `clamped=<reason>` (`none` | `memory` |
  the reason the worker named | `a+b`) on the `settled a granted window`
  line, so a window whose batches were shortened says so and says by what.
  A `reason: "index_limit"` clamp also sets the replica's **shape
  ceiling**: the ledger caps `unit_budget` at the reported size, keeps the
  clipped batches out of the throughput series, and does not read the
  smaller batch's rate as a throughput collapse. It is reported on `/health`
  as `shape_ceiling_units` (design doc, "shape ceiling").
- **`oom_class`** rides alongside the `oom` flag the deflation path already
  keys on. Its absence beside a failure means the worker saw no out-of-memory
  condition, and the orchestrator does not deflate on such a failure. Where
  it *is* present, a true `host_ram` bypasses the device free-memory veto.
  On a discrete GPU the orchestrator backs off in items and keeps the GPU
  fit intact. On CPU and unified devices this is a memory negative against
  the shared budget. Otherwise the orchestrator reads `source` in three tiers
  (`ledger::oom_verdict`): `typed_exception` and `marker` are structural and
  deflate on their own, while `message_pattern` is a reading of prose and is
  **vetoed** by `free_mb_at_failure` — if the worker's own live reading at the
  instant of the failure showed at least the whole MB envelope the grant had
  priced that window at, no batch size the orchestrator could have chosen was
  the problem, and the window does not deflate (one `warn!` names the figures).
  The reading has to be of whatever refused the allocation, which on MPS is the
  allocator's watermark ceiling rather than the RAM beside it (see the field's
  row above): reported as free RAM, an MPS failure at a 5.38 GiB ceiling on a
  Mac with 103 918 MiB free was contradicted every time.
  The veto only ever *refuses* a deflation: a `null` `free_mb_at_failure`, or a
  memory-blind grant (`mb = 0`), leaves the classification standing, because a
  missed out-of-memory condition leaves the ledger over-admitting against a
  model that has just proved it cannot take the size. A measurement carrying
  no `oom_class` at all is an older worker and its bare `oom` is trusted as
  before.
- **The error-frame path** — a `predict` that failed with no measurement to
  classify — is the one path the worker's classifier cannot reach, so the
  orchestrator mirrors it there (`ledger::message_reports_oom`): the outermost
  `INFERENCE_OOM_*` marker, then the same closed allocator list, the same
  `defaultcpuallocator` pair, and the same "`out of memory` **plus** a
  device-API token as a whole word" rule, each matched **per line** of the
  failure's message and traceback (never its stderr tail). Per line matters
  more here than on the worker: a Python traceback names
  `torch/cuda/__init__.py` in its frames, and `/` is a word boundary.

**`units` is reported only when the batch ran to completion and the executed
GPU batch matches the planned batch.** The number exists so the orchestrator can
regress allocator peaks against batch size, which requires the peaks and the size
to describe the same work. Several shipped impls sub-batch *inside* `predict` —
`run_with_oom_retry` with an `initial_chunk_size`, a per-image loop when the
impl's own batching is off, a hard-coded chunk of 1 — so the harness cannot
assume the batch it handed over is the batch the allocator saw. When the harness
can tell that the impl executed something smaller (it observes
`run_with_oom_retry`'s record of the largest chunk it actually ran), it **omits
`units` entirely**: the batch is unpriceable, and an unpriceable batch must never
reach the fit, because a `units` figure larger than the work behind the peaks
biases the fitted slope low and biases admission high. Two shapes of that record
are both unpriceable: a largest chunk *smaller* than the planned batch, and a
record that moved for this batch while reporting that **nothing** ran through the
helper (the impl consulted it, executed zero items there, and did the work by
another route — easyOCR's `readtext` fallback). A record that did not move at all
is different: the impl never consulted the helper for this batch, which is no
information, and the batch stays priceable. When the record shows the loop halved
at least once, the measurement additionally carries `oom: true` — the impl
absorbed an out-of-memory condition the orchestrator would otherwise never hear
about.

**A batch that failed is never priced.** Whatever the failure was — an
out-of-memory error, an assertion inside the impl, a processor that rejected an
input, an output-count mismatch — the allocator peaks describe however far the
call got before it gave up, which *understates* the cost of the batch that was
packed. So a measurement for a failed batch carries `items` and its peaks but no
`units`, on every failure path: an under-stated peak entering the fit as a clean
high-water sample would drag the fitted slope low, i.e. produce over-admission
out of a failure. The `oom` flag still rides the measurement and still drives
deflation, which is the part of a failed batch that *is* information.

Absent `units` is also the normal case for a request that carried no `grant`:
without a declared cost dimension the worker has nothing to price in.

`items` is deliberately *not* cost-dimension units: decoded pixels, tokens
and audio-seconds are known only where the inputs are decoded. `items` is
exact for the `item`/`count` class and nothing else; `units` is the priced
figure and is what the cost fit regresses against.

`duration_ms` covers the `instance.predict(batch)` call only — the harness's
own per-item unit pricing (image-header reads, byte counts) happens **before**
the timed section, deliberately, so the throughput-collapse comparator sees
GPU throughput rather than CPU decode noise. Decode *inside* the impl is
still inside the timing; nothing outside the impl can separate it.

**On MPS both peaks are sampled, because there is no counter for either.**
torch.mps exposes no peak counters and no reset, so the 20 ms daemon thread
reads **both** counters while `predict` runs: `peak_reserved_mb` is the largest
`driver_allocated_memory()` it saw and `peak_allocated_mb` the largest
`current_allocated_memory()`, each never less than the reading taken after the
batch. That last property is why **neither peak decides whether the pool
grew**: an in-batch maximum is above the post-batch reading by construction, so
compared against `reserved_before_mb` it marks every batch pool-growing.
`reserved_after_mb` is the reading that answers it, on every backend. The caching pool is *usually* monotone between `empty_cache()`
calls — the same property the CUDA pool has — so the post-batch figure is
normally already the batch's high-water reserved size; the orchestrator's own
reactive shrink runs strictly between windows and so never releases the pool
mid-batch. **The exception is the ceiling itself**: the MPS allocator
garbage-collects cached buffers when an allocation would cross the low
watermark, and that is not a corner — measured on the M3 Max, a batch of 128
on wd-vit read back **16 460 MiB against a true peak of 20 064, −18.0 %**, and
a batch of 64 held at 80 % of the ceiling learnt 8 866 instead of 9 454 MiB
(−6.2 %). Under-stating cost exactly where cost matters most is
what the sampler removes; the collapse detector and the death-as-negative
signal (DP-2) still carry the near-ceiling regime. The sampler runs on MPS and
on a CPU-priced host, never on CUDA, which has real peak counters, and costs
~0.2 ms of thread setup plus one read per `MPS_SAMPLE_SECONDS` (20 ms). The
read is 1.2 µs on the MPS counters — under 0.1 % of a 250 ms batch — but
**67.4 µs** on the RAM currency, where it is a `psutil` resident-set query:
~1.15 ms across a 250 ms batch, **0.46 %**. Most of that was rebuilding
`psutil.Process()` per call, which `_rss_bytes` no longer does; with the
handle reused the read is 21.3 µs.

**The fit is on the allocated basis here, as it is on CUDA**, and it has to
be: `driver_allocated_memory()` is the pool and never falls, so a fit sampled
from it measures the pool as soon as one window has been deep — after a
252-unit window on the M3 Max, the next 64-unit batch reported
`sample_delta_mb` **47 771**, the whole pool. The sampled
`current_allocated_memory()` maximum is this device's allocated peak, and
`allocated_at_load_mb` is the same counter at load end, so
`peak_allocated − allocated_at_load` prices the batch and nothing else. The
pool figures stay where they were: `reserved_at_load_mb` and
`peak_reserved_mb` carry the driver allocation, which is what a trim releases
and what the pool margin is measured from.

**On a `"ram"` host the pool *is* the OS high-water mark**, and that mapping —
rather than "RSS is the pool and the high-water is the peak" — is the decision
(docs/unified-memory-admission.md, backend C). The high-water is a genuine
peak, recorded by the kernel as it happens rather than sampled afterwards, so
unlike MPS nothing is lost between two readings. As reported it is never
reset: on Linux the worker resets `VmHWM` before each batch (below), but it
folds every peak a reset removed back into what it reports as `reserved`, so
that figure is monotone for the process's whole life — which is exactly the
shape of the CUDA caching allocator's pool, and reporting it as `reserved_mb` / `peak_reserved_mb` is
what keeps `peak > before` meaning "this batch grew the envelope" here as
everywhere else. The knee's warm/high-water split and the WDDM throughput
comparator keep their meanings unchanged. The ledger does not charge it as
the replica's footprint, though: memory a batch gave back would stay counted
as ours and as room for the next grant. A CPU replica's footprint is the
resident set it holds (`rss_after_mb` per batch, `allocated_mb` in a sample,
`allocated_at_load_mb` at load). The cost fit subtracts the resident set
at load end from `peak_allocated_mb`. The worker samples live RSS every
20 ms (`_RssPeakSampler`). On Linux, if it reset `VmHWM` at batch start,
it takes the higher of the sampled peak and that high-water mark.

Retained pages can raise the next batch's price. In the original test with
glibc's dynamic mmap threshold, a batch after a larger one cost 1.88× as
much as on the ascent. Fixed 128 KiB thresholds reproduced each size to
within 4 MiB in that test. CPU workers now default to
`MALLOC_MMAP_THRESHOLD_=16777216` and `MALLOC_TRIM_THRESHOLD_=16777216`
(16 MiB), preserving each operator override independently. The larger
fixed thresholds reduced page faults at the cost of higher peak RSS in
Linux CPU tests. Other allocators may ignore these variables. See
[CPU measurement and tradeoffs](batch-calibration-design.md).

`allocated_mb` in a memory *sample* stays the live RSS, read after the batch
freed its transients.

The high-water *was* the fit basis, and what that costs was measured. Being
monotone for the process's whole life, it charges the load's own
transient to the fit: a batch whose peak stays under that mark sets no new
high-water and reports a delta of **0**. `clip/ViT-B-32_openai` on the CPU
device rang `sample_units = [4, 8, 16, 32, 64, 128, 1, 2]` against
`sample_delta_mb = [0, 0, 0, 0, 0, 423, 0, 0]`; the Theil–Sen median slope came
out 0, so no cost model ever fitted and all 15 grants stayed `pre_fit`,
charging the whole ~72 GB share and leaving no room to admit the query embedder
beside it for the length of the job. The live resident set has no such memory.
What the sampler costs is one polling thread per batch on a CPU worker, and
what it can miss is a spike shorter than its 20 ms interval. On Linux
`begin_batch` resets `VmHWM` (`clear_refs` 5) and the batch takes the larger
of the two. Elsewhere, and where the reset is refused, the pool figures and
the free reading still bound a missed spike, exactly as on MPS.

The sources are per-platform and **their units differ**: `VmHWM` in
`/proc/self/status` on Linux (kibibytes, despite the `kB` spelling),
`psutil`'s `memory_info().peak_wset` on Windows (bytes), and
`resource.getrusage(RUSAGE_SELF).ru_maxrss` elsewhere — **bytes on macOS,
kibibytes on every other Unix**, a factor of 1024 either way. A high-water
below the live RSS is never reported: the two come from different interfaces,
and a "peak" under the current reading is a reading of nothing.

**Trim releases nothing on a `"ram"` host.** It still answers `ok` with a
fresh `"ram"` sample, like any successful trim, and the sample is unchanged
because nothing was freed: there is no allocator pool to hand back.

**Freed host memory goes back to the OS.** Workers call glibc's
`malloc_trim(0)` after load. CPU, MPS, APU and unidentified devices
also trim after each timed batch and each `predict` reply. On systems
without the glibc function these calls have no effect.

Discrete CUDA and ROCm workers default to `MALLOC_ARENA_MAX=4`.
They trim after the first batch to measure start-up memory, then reuse
host buffers across batches. They trim after a failed prediction, on
a `trim` request, or when `IDLE_HEAP_TRIM_SECONDS` (1 s) elapses after a
`predict` reply. Another prediction restarts the timer. A ping does not.
If the worker cannot poll an unbuffered protocol pipe or socket, it
trims immediately after the reply.

A busy worker's `rss_after_mb` can stay close to `peak_rss_mb`. The
orchestrator subtracts resident growth from the next host RAM booking.
A trim can occur after the orchestrator reads RSS. The worker adds
the measured drop to the next window's fixed host cost. This applies
even when the grant expects no fresh allocation (`ram_mb` is zero).
Memory the window regrows counts towards that cost. If the orchestrator
already saw the trim, this conservative check can shrink the first batch
when RAM is tight. The worker keeps this amount locally.

The worker resets torch's peak counters before each measured batch, so peaks
are per-batch rather than cumulative. A worker that packs one request frame
into several GPU batches reports one entry per batch; a request with no
`grant` reports a single entry covering the whole `predict` call, which is why
the field is an array in both cases.

### Per-batch memory frames

Added 2026-09-05. Every field above reaches the orchestrator on a *response*,
which is exactly when a replica spending a large grant cannot send one: it is
inside a window, and its next reply is minutes away. Meanwhile `free_mb` is
device-wide and refreshes from any *other* replica's batch or reply, so the
orchestrator ends up netting a current free reading against this replica's
pool figure from before the window and booking the difference — up to the
whole grant — as another process's memory. Measured on a 4 h soak: on a
GPU with two residents, 29 % of samples breached the external-usage oracle,
median shortfall 52 GB, `headroom` pinned at 0 for 23.8 % of busy samples.

So a granted `predict` may write, on the same stream and **before** its
terminal reply, frames of the form:

```
{"type": "memory", "id": <the request now in flight>, "memory": <a memory sample>}
```

The payload is the same memory sample map as everywhere else in this section —
no new vocabulary, and no sequence number, since ordering is stream order and
every consumer rule is by capture instant. The rules:

- **Opt-in, one-way.** The frame is written only when the handshake request
  carried `batch_memory_frames: true`. An orchestrator that predates the
  capability never sets the key and so receives nothing; a worker that
  predates it ignores the key like any other unknown one and sends nothing.
  Neither side needs the other's answer, which is why the version stays 2 —
  it is exact-equality on both sides, and bumping it would break every stale
  environment over an additive key.
- **The id is the request in flight**, never a fresh one. A `memory` frame
  carrying any other id is a desynchronized stream and is fatal, exactly as an
  unexpected frame type is. An orchestrator that asked for the frames reads
  them in a loop until a frame that is *not* one arrives, and judges that
  frame exactly as it would have without the capability.
- **Only from inside the window.** A frame written after a request's terminal
  reply desynchronizes the stream permanently, so a worker emits them only
  from the packing harness, bound to the id it was entered with. The
  grantless `predict` path emits none (it has no batch boundaries).
- **The sample is taken whole, at the frame.** Both halves — the pool figure
  and the free reading — come from one instant. Reusing the defensive clamp's
  *pre-batch* free reading beside a post-batch pool figure would understate
  external usage, which is the one direction it is not safe to be wrong in, so
  the frame pays its own driver query — the same query the clamp already pays
  once per batch.
- **Telemetry, never a measurement.** The frame states where the pool is, not
  what a batch cost. It contributes nothing to the cost fit and moves no
  measurement watermark.
- Frames are skipped after the window's **last** batch: the reply that follows
  carries the same sample.
- **After a release before a batch** (a growth, spill-host or pressure
  release), the next frame carries a sample taken after the release. With
  announcements on, it rides in that batch's announcement. Otherwise it is
  sent as a frame of its own, the first batch included. Without it, the
  orchestrator's own free reading would count the released memory as both
  free and our pool until the reply, and overstate the headroom.
- **Batch-start announcements**, only when `request_receipts` was negotiated
  as well. The worker then writes one frame per packed batch attempt,
  immediately before `predict`, the first batch and retries included. Its
  sample adds `next_batch_units` and `next_batch_items`: the positive priced
  units and item count of that attempt. The sample taken after the previous
  batch rides in the same frame; on the first batch, after a failure or with
  no sample, the two keys come alone. No extra allocator query, no
  acknowledgment. The orchestrator keeps the last announcement of a predict
  that failed. It is the size a memory failure or a possible memory kill is
  charged to, never a measurement.
- **The reference orchestrator applies the frame on arrival.** Its free reading
  moves the GPU's external-usage figure — and the limit the next grant is
  priced against — before the window settles, and is read ahead of the
  staleness clock that decides whether to spend a host driver query. Its pool
  figure rides in beside it, freshness-guarded. Nothing else does: the batch's
  cost, the throughput sample and the ratchet anchor come from the reply, so a
  frame moves no measurement watermark. Consequences for a worker: a frame with
  no `free_mb`, or one whose `total_mb` disagrees with the GPU the orchestrator
  admitted the worker under, is dropped rather than trusted — the currency
  check every memory sample obeys.

A worker with nothing to measure (no torch, no CUDA context, no driver source)
sends no frames at all, whatever the handshake asked for — the same silence it
answers every other memory-sensing field with.

Timeouts are unchanged and cover the whole exchange rather than one frame, so
a worker that streams frames instead of replying runs out of time exactly when
a silent one would. On the deadline-less `predict` it can hang the request,
which is what a hung `predict` already does.

### Memory sensing on `error` frames

An `error` reply to `predict` may carry the same optional `memory` and
`measurements` fields. A window that failed part-way through still measured
whatever ran before the failure, and an out-of-memory batch is precisely the
sample the orchestrator most needs. The error semantics are unchanged (the
request failed, the worker stays alive); the fields are advisory telemetry.

When the implementation recovers from an allocation failure and reports a
smaller largest successful chunk, the worker caps the remaining batches in
that window at that many items. In a `sum` window it also bounds the rest
of the window's unit budget by the cheapest that-many items of the failed
batch: some set of that size ran, and none costs less. It reports the
original failure as an `oom` measurement. This temporary cap expires at the next grant and does
not generate an `index_limit` clamp.

A whole-batch out-of-memory condition the harness could not recover from is
additionally recognisable from the error *message*, which the orchestrator
classifies without parsing anything structured:

- `INFERENCE_OOM_HOST_RAM:` — a host allocation failed on one or more inputs.
- `INFERENCE_OOM_BATCH_SIZE_1:` — a single input could not run (the
  pre-existing `InferenceOOMError` from `inferio.impl.utils`);
- `INFERENCE_OOM_WINDOW:` — a packed batch of more than one item raised an
  out-of-memory error that escaped the impl's own halving loop.

### Reactive shrink and trim

Releasing tensors does not give memory back: torch's caching allocator keeps
the pool. So when the GPU gets tight, *something* has to call
`empty_cache()`. There are two triggers, and they differ only in who notices
(docs/batch-calibration-design.md, "Reactive shrink" and "Trim for idle
residents"):

- **Reactive shrink** is the worker's own, and needs no protocol at all. Before
  a granted window's first batch the worker compares `grant.mb` against its
  live **releasable slack** — `memory_reserved() - memory_allocated() -
  inactive_split_bytes.all.current`, the blocks the caching allocator holds
  that no live tensor sits in, less the free remainder of the segments a live
  block splits, which is exactly and only what an `empty_cache()` can give
  back. The split term is the release decision's alone; the defensive clamp
  above keeps the gross credit, because a batch can allocate into the hole
  inside a split segment even though no release will return it. When the grant has
  fallen materially below that slack for two consecutive windows it calls
  `empty_cache()` there — between batches, never inside one — and flags the
  window's first measurement `trimmed`. The comparison is deliberately *not*
  against `memory_reserved()`: the grant is an incremental activation
  reservation while the pool includes the weights, so that comparison is true
  nearly always and would tear down healthy pools every other window. Against
  slack the rule is also self-limiting — after a release there is no slack, so
  the next window cannot re-trigger. MPS has no split counter, so there a
  release can leave its slack in the pool; after a release that left at
  least 256 MiB of its slack in the pool, or more than it returned, the rule
  does not count again for 30 s (the orchestrator's trim interval) unless the
  slack grows 256 MiB past what it left. A trim or the OOM-retry loop's
  release ends that wait. A shrink or trim release that returned less than
  256 MiB is too small to make the next batch's rate incomparable: it keeps
  the throughput comparator, and a shrink's does not flag `trimmed`. A
  **memory-blind** window (`grant.mb` is `0`: the GPU had nothing left to
  price it against) is the strongest squeeze there is and counts as one of
  the two, provided the slack is worth returning (256 MiB) — without that
  clause a pool that has itself consumed the card's headroom pins the card
  behind the zero-MB grants its own size produced, and no later window is
  ever priced again. This only ever fires in a worker that is *receiving*
  windows.
- **Pressure release** is the worker's too, on a discrete GPU whose grant
  carries `device_reserve_mb`. Between two batches of one window, when free
  memory crosses from at or above the reserve to below it, read from the
  same source, and the releasable slack exceeds the next batch's own price
  (its fixed part less what is held, plus the per-unit rest) by at least
  256 MiB, the worker calls `empty_cache()` before that batch
  (`regrow_after = "shrink"`). At most once a window, and for 30 s after it
  not again unless free falls 256 MiB below the reading before it. The unit
  budget does not change. Pressure already present when a window starts is
  the orchestrator's (trim and debounce).
- **Trim** is the orchestrator's, for a resident that is receiving none. An
  idle worker's retained pool squeezes its neighbours indefinitely and it will
  never notice, so the orchestrator sends it a `trim` request. It is a message
  on the existing request/response channel, in the same direction as `load`;
  the rejected proposal was a *worker*-initiated query channel, which this is
  not.

Trim is not unload. It releases only pool slack — weights, live tensors and
the CUDA context stay, so the model remains resident at a cost of milliseconds
plus re-`cudaMalloc` as the pool regrows. Unload frees `base` too, at full
reload cost.

Both events are **calibration opportunities**, not just hygiene: the batches
that regrow the pool afterwards are high-water batches, which are the only
ones the cost fit accepts. Both therefore also reset the worker's
throughput-collapse comparator, unless the release returned under 256 MiB
(above) — a post-`empty_cache()` batch is legitimately slower than one on a
warm pool, and comparing across the event would manufacture a spurious
`throughput_collapse`.

The orchestrator sends `trim` only to a replica it believes is **idle** — no
window in flight, no demand behind it, and none for the last few seconds — with
one exception: the replica whose *own* memory-blind window on a headroom-less
GPU proved that its pool is what filled the card is asked too, since the
idleness test can never describe a requester. A busy replica has its own shrink
path and ignores or defers the request; one window is in flight per worker
either way, so a trim never races a batch.

## Lifecycle and timeouts (orchestrator side)

- Spawn → send `handshake` → response deadline (config, default 30 s).
  Timeout/exit/garbage → kill, surface stderr tail in the load error.
- **Worker temporary files.** Before the handshake
  the orchestrator creates a `pan-` directory (mode 0700 on Unix) under
  the worker's own temporary root: `TMPDIR`, `TEMP` or `TMP` as the spawn
  environment sets them, else the system default. It sends the absolute
  path as `worker_temp_dir`. A worker given an existing absolute directory
  points `TMPDIR`, `TEMP`, `TMP` and Python's `tempfile` at it, so files
  created after the handshake land there, including those of child
  processes it starts later. TorchInductor's compiler cache stays at its
  usual shared location unless `TORCHINDUCTOR_CACHE_DIR` is set. Files
  written before the handshake and paths an engine picks for itself are not
  covered. The orchestrator removes the directory only after the worker
  has exited and been reaped, on a graceful or a forced stop. If the exit
  cannot be confirmed, the directory is left in place. Unusable temporary
  roots are skipped, including non-UTF-8 paths and Windows paths too long
  to leave room for file names. If none works, the field is omitted and
  the worker uses its normal temporary directory. Restricted permissions
  can prevent cleanup. An abrupt gateway exit can leave the directory
  behind. Later starts do not sweep old directories.
- **Every worker is forked from one permanent thread.** The spawn arms
  `PR_SET_PDEATHSIG` (SIGKILL) so that a gateway death which runs no
  destructors still reaps the worker — but on Linux the kernel delivers that
  signal when the forking **thread** exits, not when the process does. Tokio
  retires threads routinely (its multi-thread workers are blocking-pool
  threads, and a `block_in_place` demotes one into that pool, which reaps it
  after a 10 s idle keep-alive), so a worker forked by "whichever thread got
  here" is killed by the kernel seconds later, mid-inference, with no
  traceback (measured: 8/8 deaths, 1–3 ms after the forking thread's
  `exit`). `process_tree::spawn_supervised_tokio` therefore funnels every
  armed spawn through a single dedicated thread that never exits; the child
  is created inside the caller runtime's `Handle::enter()`, so tokio's
  SIGCHLD/reaping machinery still belongs to the runtime that will `wait()`
  on it. On Linux the parent-death signal applies to the worker itself.
  A Linux worker can also start a small `python -I -S -B` guard in its
  process group. The guard waits on a pidfd for that worker. After the
  worker exits, the guard checks it still belongs to the original group
  and sends SIGKILL to its own group with `kill(0, SIGKILL)`. This can
  clean up helpers even when no gateway code runs on exit. A helper
  that starts a separate group or session escapes the guard. On macOS,
  neither this guard nor the parent-death signal is available.
- **Linux gives the worker a high OOM kill priority.** At spawn,
  `process_tree::first_oom_victim` tries to write `1000` to the child's
  `/proc/self/oom_score_adj`. Its descendants inherit the score. The kernel
  still chooses the victim. A possible memory kill is an external SIGKILL,
  Windows' `STATUS_NO_MEMORY` or `STATUS_COMMITMENT_LIMIT`, or exit status
  4 (a `MemoryError` outside the worker's request handlers). A gateway kill
  and a protocol desync are not. After a possible memory kill the next batch
  budget on that model and device is capped at half the announced attempt
  ("Per-batch memory frames"), or of the lost window's budget when nothing
  was announced, down to one unit. A single-item attempt caps at its own
  units instead, since one input can cost many units. After 12 clean
  windows filling the cap, sizing can retry at twice the cap. Two full clean
  windows there release the cap. A repeated kill doubles the wait up to 384
  windows. Only on a unified-memory device is the death also a memory
  negative. Three consecutive fatal windows pause loads for five minutes.
- **Repeated crashes of a worker without a grant pause its reloads.** A
  grantless engine, or a worker without a reliable device identity, never
  settles a grant, so the ledger cannot count its deaths. The manager
  counts deaths during its predicts instead, per model and device. A replica
  set lost together counts once per device. Aborts, idle exits and trims
  count nothing. At three in a row, reloads of that model pause for the
  load-failure cooldown ceiling (`load_failure_cooldown_max_secs`,
  default 300 s), with an error naming the count. A completed window
  without an OOM on that device clears the count; a successful load does
  not. A ceiling of 0 disables the guard.
- **A request is not sent to a process that has already exited.** Before a
  frame is written the handle checks the child's exit status, and on Linux
  whether its leader is already a zombie (a `/proc` read that fails for any
  reason but "not found" says nothing); a worker that died idle fails the
  request as any death does (the job re-queues it), but the window settles
  as aborted, not as a death while running it. With receipts negotiated, an
  exit before the request's receipt is treated the same way.
- `load` deadline is long (weights + dep imports; config, default 600 s).
- **A load blocks nothing but itself.** The orchestrator holds one load
  lock *per model*, not per host: a predict to a model that is already
  resident takes no load-path lock at all, so it is never delayed by another
  model's load. It used to be — a single manager-wide lock was taken at the
  top of every predict, and an 11.865 s load was measured stalling every
  in-flight predict on the host for 11.885–11.894 s, 100.2 % of the load and
  28× the p50, with the 600 s deadline above as the worst case. What is still
  serialized, and why: two callers must not spawn the
  same model twice (that model's own lock), and only
  `[inference_local] max_concurrent_loads` models — default **1** — may be
  streaming weights into *one GPU* at a time, which is what keeps the
  ledger's load reservation for that GPU covering a single incoming
  footprint. A replica set spanning several GPUs takes one permit per GPU
  in sorted key order; a replica whose GPU cannot be resolved counts as
  landing on every GPU — it takes a shared "unresolved" bucket *and* one
  permit per GPU in the inventory, because the pin it could not place is
  still handed to the backend and still lands somewhere. A host with no GPU
  inventory therefore keeps a single host-wide load at a time exactly as
  before.
- **A model that fails to load is not retried immediately.** Each
  consecutive failed load of one model arms a cooldown of
  `load_failure_cooldown_secs × 2^(n−1)`, capped at
  `load_failure_cooldown_max_secs` — 2, 4, 8 … 300 s at the shipped defaults,
  nine failures to reach the cap. While it is armed, `POST /predict` and
  `PUT /load` for that model answer **503** with a `Retry-After` header and
  `{"detail": {"kind": "load_cooldown", "model", "last_error", "retry_at",
  "failures"}}` instead of spawning another worker, and `GET /health` carries
  the same state under `load_cooldowns[]`. A successful load clears it; a
  history nobody has retried for longer than the cap is forgotten, so the
  ladder starts over. This bounds the respawn loop after a death-on-load as
  well: 93 loads in 182 s were measured for a model that raised in `load()`,
  with no counter, backoff or cap on the predict path.
  Failures the orchestrator resolves *before* any process exists — an unknown
  inference id, an external input the environment does not provide,
  unparseable registry TOML — are deliberately excluded: they cost nothing,
  they are deterministic, and the fix is a config edit the user expects to be
  able to retry at once. Three details of the refusal: `last_error` is a
  traceback plus a stderr tail, so the copy repeated on every refused request
  and every `/health` poll is clamped to 2000 bytes (the full text is in the
  log); `Retry-After` is rounded up and never below 1, because
  `Retry-After: 0` invites the hammering the cooldown exists to stop; and the
  refusal leaves no cache entry behind — the LRU entry the request had just
  renewed is removed again, or a cooling-down model would accumulate
  cache-key references it can never serve. The configured seconds are clamped
  to a year, because a window becomes an `Instant + Duration` deadline under
  the manager's state mutex and that panics rather than saturating.
- **Shutdown waits for the loads that are still spawning.** A load past its
  fast path holds a read guard on the manager's shutdown barrier for its whole
  slow phase, and `shutdown` write-locks that barrier after flipping the
  shutting-down flag. So a load in flight finishes its spawn, sees the flag,
  and parks a task that runs the graceful stop ladder on the workers it just
  created; the second drain — taken after the write lock — awaits that task
  instead of abandoning a worker mid-stop. A load that has not reached its
  slow phase queues behind the write lock and then bails without spawning.
- **The load path cannot deadlock.** The manager's four locks are numbered:
  1 the shutdown barrier, 2 the model's load lock, 3 the per-GPU load
  permits, 4 the bookkeeping mutex (never held across an await). There are
  three acquisition sites. A load takes 4 on its fast path and releases it;
  its slow path then takes 1, 2, and 4 briefly, then 3 inside the spawn
  (released when the spawn ends), then 4 again. `shutdown` takes 4, releases
  it, then takes 1 and then 4. Every other method takes 4 alone. No site
  waits for a lower-numbered lock while holding a higher one, so no cycle can
  form; within 3, a replica set's permits are taken in sorted GPU-key order,
  so two sets overlapping on two GPUs never each hold one the other needs.
  The lock tables' own mutexes and the prewarm, ledger and registry mutexes
  are leaves: `spawn_model` takes the registry mutex while holding 1-3, but
  nothing is taken while one of them is held. Every lock is an RAII guard, so
  a cancelled load strands nothing.
- `predict` has no fixed deadline in v1 (arbitrary models); cancellation =
  kill the worker (it is the model — there is nothing softer to cancel).
- `trim` has a fixed 60 s deadline, and timing out is fatal. The operation is a
  `cudaFree` over every block in the allocator pool, which on a multi-gigabyte
  pool under a busy driver is not the milliseconds an idle `empty_cache()`
  costs — so the budget has to be well clear of a slow-but-healthy release
  while still bounding a best-effort hygiene message. It is deliberately not
  lowered by a smaller configured handshake deadline: that one is about spawn
  liveness, not about freeing a big pool.
- Graceful stop: `unload` → wait (config, default 10 s) for `ok` + process
  exit; on timeout the worker is hard-terminated immediately, reaped within
  the terminate grace (config, default 5 s), and killed again as a last
  resort if the reap times out. There is no separate soft-terminate
  (SIGTERM) step between the unload grace and the hard kill: tokio offers no
  cross-platform soft terminate and Windows (the primary platform) has no
  SIGTERM equivalent — the `unload` exchange *is* the soft step. The whole
  tree is additionally under a kill-on-close Job Object on Windows.
- On gateway shutdown, `ModelManager::begin_shutdown` immediately refuses
  new predictions and signals the dispatchers. A queued request or a
  window waiting for a grant can still be refused before the first
  worker send. Only this deliberate refusal on unload or shutdown earns
  a `model_unloaded` HTTP 503 with `Retry-After: 1`. A running window
  gets up to the unload grace to finish. Its real answer or error wins.
  The gateway gives cancellation and writer flush up to 10 seconds, then
  waits for worker shutdown until 18 seconds from the first signal. These
  process deadlines can cut a worker's own grace short. A second signal
  or the 20-second hard deadline forces exit.
- An unexpected exit fails the requests running on that worker. Other
  workers may finish within the unload grace unless the exit suggests an OS
  memory kill. Queued work returns to the manager after teardown, with at
  most three internal reloads per request. This is internal to the gateway.
  It adds no worker frames.
- Every fatal path — whichever request was on the wire — reaps the child and
  records one **death report** before the error is returned: the worker
  label, the pid latched at spawn, the exit status, the terminating signal
  and core-dumped flag on Unix, what the orchestrator was doing, whether the
  gateway itself did the killing, and the stderr tail. It is logged at WARN
  by the supervisor itself, so a death that answers no request still leaves
  a line.
- **Who sent the signal.** The fatal path SIGKILLs the process group on
  every route into it, so a deadline timeout, a desynchronized stream or an
  unacknowledged unload reaches a *live* worker and reaps it as `signal: 9`
  — the same shape a kernel OOM kill takes. The report therefore carries an
  **attribution**, sampled immediately before the signal, with three states:
  - `still_running` — the child was alive and its stdout still open: the
    signal in the status is the gateway's own and says nothing about why.
  - `reaped_before_signal` — `try_wait` already had the exit status: the
    status is how the worker really died.
  - `dying` — the child was on its way down but not yet reapable. This one
    exists because `waitpid(WNOHANG)` does **not** report a thread-group
    leader while any thread of the group is alive, and a CUDA worker's
    driver threads take hundreds of milliseconds (475 ms measured) to unwind
    a SIGKILL. Reached from two facts the gateway can check without waiting:
    the worker's stdout is already at EOF (a live worker never closes it),
    or on Linux `/proc/<pid>/stat` shows the leader as a zombie. Before this
    state existed, the boolean it replaces reported exactly these deaths as
    the gateway's own doing.

  Both outside states mean a `signal: 9` came from elsewhere — the kernel's
  OOM killer, the driver, an operator. The WARN line carries the state as
  `attribution=…` and keeps a derived `killed_by_gateway=` boolean, which is
  true only for `still_running`.
  Deliberate kills that leave *no* death report — the `unload`/terminate/
  kill ladder, a failed handshake or configure, the whole-set teardown
  after one replica dies, a dropped in-flight window — announce themselves
  at INFO before signalling instead, so no gateway SIGKILL is anonymous.
- **Idle replicas are swept for liveness.** A worker's death is normally
  discovered by a request hitting EOF on its stdout, which never happens for
  a model nobody predicts against — so the manager's sweeper ticks each
  dispatcher, which `try_wait`s every replica in its free pool. A replica
  found already exited gets the same treatment as one that died mid-request
  (whole model down, dropped from every cache, next request reloads),
  except that it settles no window: it had none in flight, so it is a
  liveness fact and never a memory negative on a unified-memory device. Busy
  replicas are deliberately not swept — their window discovers the death
  sooner and with the request context attached.
- **Four deliberate deviations from the legacy Python manager**, each a bug
  there rather than a semantic worth porting:
  - A failed load leaves no phantom id in `/cache`. Python's `_unload_model`
    deletes the `_cache_key_map` entry only when the model actually loaded, so
    a failed load leaves `id -> []` in `list_loaded_models()` forever; the
    Rust manager keeps its refs tidy instead.
  - `lru_size <= 0` refuses the load with an error. Python evicts the
    just-inserted entry and then loads the model anyway, leaking a process
    with no reference left to unload it.
  - An explicit unload gives an in-flight predict up to the unload grace
    to finish. Predictions still queued are refused immediately. Python
    terminates the process mid-predict and fails the request.
  - The post-predict TTL restore only updates the expiration. Python's
    `finally: load_model(...)` also re-runs move-to-end/resize and would even
    *respawn* a model that had been unloaded mid-predict, which is an
    accidental side effect of reusing the load path.

## Environment (spawn contract)

The orchestrator sets for every worker:

- One device-visibility variable, when device pinning is active (absent =
  default). Which one, and in what vocabulary, is decided by the resolved
  accelerator (docs/rocm-batch-calibration-parity.md, D2):
  - `CUDA_VISIBLE_DEVICES` — CUDA hosts. Normally a `GPU-…` GPU UUID; an
    unresolvable registry pin passes through as written.
  - `HIP_VISIBLE_DEVICES` — ROCm hosts, always **a device index or a comma
    list of indices** (HIP reads nothing else). A device key resolves to its
    row index; a numeric pin, or an all-numeric list, passes through
    **canonicalised** (`"00"` → `"0"`, `" 1 , 2 "` → `"1,2"`) even when it
    names no GPU this host enumerated, because HIP can act on it and the
    operator's intent survives. Only a **non-numeric** pin that matches no
    device key is *dropped* — in a HIP visibility variable it would match no
    device, hide every GPU and silently run the worker on the CPU — and
    then the variable is simply not written and the worker inherits the
    environment. `CUDA_VISIBLE_DEVICES` is deliberately *not* also set there:
    it is a HIP alias, and setting both is documented unintended-behaviour
    territory. `ROCR_VISIBLE_DEVICES` is never set: torch < 2.6 fails at its
    first GPU use when it is set without `HIP_VISIBLE_DEVICES` or
    `CUDA_VISIBLE_DEVICES` (pytorch#140318). A worker that inherits that
    combination, and is not on the CPU device, refuses its `load` with the
    torch version and the remedy. The model's load cooldown then applies. A
    handshake refusal would have made a prewarm slot respawn every sweep.

  Exactly one is written, and only when a pin resolved; a worker is never
  handed both. **MPS and CPU hosts get neither**, in any vocabulary: there is
  one Metal device and no variable that names it, and on a CPU host no device
  at all, so anything written could only *hide* something. Their ledger GPU
  keys still resolve, so budgets and load reservations work as on a pinned
  host.
- `PYTORCH_MPS_HIGH_WATERMARK_RATIO=1.0` and
  `PYTORCH_MPS_LOW_WATERMARK_RATIO=1.0` — MPS hosts only. The high one pins
  torch's MPS allocator ceiling to Metal's `recommendedMaxWorkingSetSize`,
  which is the figure the ledger budgets that GPU against, so the hard error
  fires at the boundary admission assumes instead of wherever the build's
  default sits (it has drifted across torch versions and can sit *above* 1.0,
  i.e. inside macOS's compression/swap regime, where nothing raises at all).
  The resulting error is a `RuntimeError` the OOM classifier recognises by
  text. The low one is pinned **with** it because torch asserts `high >= low`
  when the allocator initializes: an ambient user-set low above 1.0 would turn
  the high pin into a hard startup failure. It is also the watermark the
  allocator garbage-collects cached buffers at, which is why the peak
  approximation above is biased near the ceiling.
- `PANOPTIKON_DEVICE_PIN=<the same resolved pin>` — written beside the
  visibility variable whenever one is written, and only then. It says *the
  orchestrator placed this replica, on this device*, which the visibility
  variable cannot: an operator's ambient `CUDA_VISIBLE_DEVICES` is
  indistinguishable from ours in the child's environment and means the
  opposite. The worker uses it for one check — a replica we pinned whose
  runtime enumerates **no devices** has silently fallen back to the CPU, so
  it fails its load with an actionable error instead of serving results
  twenty times slower while being priced against a GPU. A host whose
  operator hid every device (`CUDA_VISIBLE_DEVICES=-1`, a scheduler's
  ambient restriction) carries no marker and is untouched.
- `PANOPTIKON_UNIFIED_GPU=<pci address>` — replicas pinned to a
  **unified-memory** GPU, which today means an AMD APU on ROCm
  (docs/unified-memory-admission.md, DP-5). The value is that GPU's PCI
  address in the same `dddd:bb:dd.f` lower-case form as `gpu_bdf`, and the
  worker counts GTT **only when it matches the GPU it independently
  resolved** for itself: the `"amdgpu-sysfs"` sample above, and the
  `"fdinfo"` per-process base (`drm-resident-gtt` / the deprecated
  `drm-memory-gtt` alias, alongside the VRAM pair). The address rather than a
  flag, because a pin is a *belief* about where a replica lands and the ROCm
  design's one load-bearing unverifiable is exactly that belief; a bare flag
  on a mis-enumerated host would make a worker that came up on a dGPU report
  GTT-inflated free memory under an authoritative label. Set **per replica**,
  not per host — on a dGPU+APU machine one model's replicas can sit on both
  kinds of GPU — and absent, never `0`, on a discrete GPU. A mismatch, an
  unparseable value or a GPU the worker cannot yet identify all read as
  absent, which is the discrete arithmetic and is conservative in both
  directions. MPS workers do not get it: there is one kind of device on a Mac
  and their tiers are unified by construction.
- `PANOPTIKON_SPILLS_TO_RAM=1|0` — replicas on an NVIDIA GPU the host
  inventoried: whether a full allocation on that GPU moves memory to system RAM
  (the Windows display driver model, and MCDM until measured) or fails (Linux,
  and TCC cards on native Windows). The worker's growth release and spill
  backstop follow it; without it the worker decides from its platform alone.
- `INFERIO_DEVICE=cpu` — replicas priced against **system RAM**: every worker
  of a host whose resolved accelerator is `cpu`, and — on a host with GPUs —
  every replica of a model whose registry `devices` entry names the CPU device
  (docs/unified-memory-admission.md, backend C; that replica is also spawned
  with an empty visibility variable, so torch sees no GPU either).
  It does two jobs off one statement. `inferio.impl.utils.get_device()` honours
  it before probing, which is what makes pricing and execution agree: that probe
  asks the *machine* (cuda → mps → cpu), while the orchestrator prices what the
  installed wheels and the configuration say, and on a host where those diverge
  — an `accelerator = "cpu"` Mac, a box with an NVIDIA card whose venv holds the
  CPU wheels — the model would otherwise run somewhere nothing budgeted a batch
  against. And `inferio_worker.memory` reads it as the signal that this
  replica's memory currency is host RAM (`"ram"`/`"rss"` above), which cannot be
  inferred from the absence of an accelerator without mispricing every
  remote-API worker on a GPU host. `cpu` is the only value defined; a worker
  that does not recognise the value warns and probes, so a future one cannot
  brick an older worker. Written even on a CPU host whose RAM statistics could
  not be read and which therefore has no ledger GPU at all: coherence does
  not depend on pricing having succeeded.
- `LD_LIBRARY_PATH` — Linux, **prepended** to whatever the host process
  already had, never replaced. It has to be set here rather than by the
  worker on itself: `ld.so` reads the variable once, when the process
  starts, so a `os.environ` assignment inside a running worker changes
  nothing about where a later `dlopen` looks. What is prepended follows the
  resolved accelerator.
  - CUDA: the spawn interpreter's own NVIDIA wheel directories,
    `<prefix>/lib*/python*/site-packages/nvidia/*/lib`, canonicalized and
    de-duplicated, and only those holding a shared object. Most impls never
    needed them — torch finds these same files through the RPATH of its own
    extension modules — but CTranslate2 (`faster_whisper`) does not, and
    without them it aborts the worker on load: *"Unable to load any of
    {libcudnn_ops.so.9.1.0, …}"*, then `SIGABRT`. An interpreter that ships
    no such wheels (a system CUDA install, a conda environment, a CPU venv)
    contributes nothing and the variable is not written.
  - ROCm: the host's HIP library directories (`$ROCM_PATH/lib`,
    `$HIP_PATH/lib`, `/opt/rocm/lib`, and the NixOS driver trees), alongside
    `ROCM_PATH`, `HIP_PATH` and the MIOpen `MIOPEN_FIND_MODE=FAST` /
    `MIOPEN_LOG_LEVEL=3` (errors only) / cache-path defaults — each of those
    written only when unset, so an operator who chose a value keeps it.

  MPS and CPU hosts get none of this. `inferio_worker.cudnn` still registers
  Windows DLL directories (`os.add_dll_directory`, which *does* work
  in-process) and prepends `PATH` for the worker's own children on both
  platforms; on Linux it additionally logs one warning per process naming
  any NVIDIA wheel directory missing from the inherited value, which is
  exactly the state the CTranslate2 abort comes from.
- `INFERIO_WORKER=1` — marker for impl code that wants to know.
- `PANOPTIKON_WORKER_GROUP_GUARD=1` requests the Linux guard. A gateway
  running as PID 1 removes the marker because it cannot reap an orphaned
  guard. A model can also drop it through `env_remove`. The worker consumes
  the marker and arms the guard only if it leads its group and its
  parent is not PID 1. It tries `os.pidfd_open` or the C library's
  `pidfd_open` if Python lacks it. Failure to arm logs a warning and
  leaves the worker running. Containers with a wrapper that does not
  reap orphaned children should use an init process.
- `PYTHONIOENCODING=utf-8` — keeps worker stderr valid UTF-8 (defense in
  depth; the orchestrator's stderr forwarder tolerates arbitrary bytes from
  native code regardless).
- Inherited: `DATA_FOLDER`, proxy vars, PATH. Nothing else is promised.

A model's own `env`/`env_remove` configuration is applied **last** and so
outranks everything above. Three collisions matter, and the orchestrator logs
one WARN per spawn naming each variable it finds. An entry for the variable the
pin was written to replaces the pin outright, or deletes it. An entry for a
*different* visibility variable overwrites nothing, but the runtime resolves the
pair by its own precedence (`HIP_VISIBLE_DEVICES` over its
`CUDA_VISIBLE_DEVICES` alias, both indexing into whatever `ROCR_VISIBLE_DEVICES`
already filtered), so the GPU the worker lands on is not necessarily the one the
pin named. And an entry for `INFERIO_DEVICE` moves the coherence marker itself,
which is what `get_device()` honours and what the worker measures its memory
currency from — on a CPU-priced host, the exact hole the marker exists to close.
None of these is an error; an operator may mean it. The warning exists because
the symptom (a model on the wrong GPU, or silently on the CPU) points nowhere
near the cause. The visibility variables are matched against the *merged* spawn
environment, since the orchestrator writes none of them; `INFERIO_DEVICE` is
matched against the model spec alone, because the orchestrator writes that one
itself on every CPU-priced replica and matching the merged view there would
blame the operator for the orchestrator's own entry on every spawn.

The worker runs `python -m inferio_worker` with no arguments; everything it
needs arrives in the handshake.
