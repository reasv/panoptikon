# Batch calibration and VRAM budgets — design

Package 2 of the GPU compatibility work: the concrete design for items 5–8
of `gpu-compatibility-design.md` (self-calibrating batch size, pixel-budget
admission, footprint recording, VRAM-aware behaviour). Decided 2026-07-30;
revised the same day after design review (grant ledger, dispatcher window
rule, profile-key fallback, tiered base measurement); second review pass the
same day (envelope fit, pool-aware ledger + idle-resident trim, grant dual
denomination, reset and residual questions settled); third review pass the
same day (extrapolation ratchet,
non-local-profile margins, dispatcher pricing declared estimate-only);
fourth review pass the same day (single-currency driver-MB ledger,
load-phase reservations, universal worker→GPU pinning, free-intercept
fit); fifth review pass the same day (persisted ratchet state, local-store
write policy, dtype-unknown load reservations,
concrete per-DB migration mechanics); sixth review pass the same day, on
the implemented steps 4 and 5 (knee-fit mechanics settled and its downward
ratchet closed, cost dimension made part of the profile key). Supersedes
the one-line itemization in that document.

**Status**: rollout steps 1a (worker-side memory sensing on the `load` and
`predict` responses), 1b (the per-GPU ledger, grants and fit snapshots on
request frames, load reservations, the worker's packing harness and defensive
clamp, universal worker→GPU pinning, removal of the dispatcher's cap rule) and
1c (the calibration store: the local TOML round trip for the ratchet anchor,
the sample ring and the fit, shipped-baseline lookup with the torch fallback
hierarchy, non-local-profile margin widening, and the `/api/inference/metadata`
calibration overlay) are implemented. Step 2 (budget configuration with per-GPU-UUID
overrides, the worker's reactive `empty_cache()` shrink with hysteresis, and
the orchestrator-initiated idle-resident `trim` message) is implemented.
Step 5 (the taxonomy table's impl-time verifications) is done — see the
table's status column and the registry's `metadata.cost` comments, both of
which now cite the code. Step 3 (auto everywhere with the number as a cap,
plus the stamped one-time config migration, made selective on 2026-12-19:
only numbers equal to their row's pre-upgrade default are removed) is
implemented. Step 4 is implemented: the batch size moves only on rates
measured orchestrator-side in units/sec, each size a trial placed is
persisted through the existing store write path — see "Batch size: growing
only on a measured gain" below — and shipped baselines exist in
`python/inferio/config/calibration/` for Linux CUDA `sm_86` and `sm_120` and
for Apple M3 under MPS. The easyOCR acceptance test of step 1 was not run:
easyOCR ships per-image (`enable_batching = false`, cost unit `none`), which
is the decision recorded under "easyOCR stays per-image" below.

**Older wording below.** Sections written before the 2026-10-02 rule call
growth by trials "the ramp" and the working size "the knee", as the
`knee_units` field and the `knee_max_bucket_dispersion` key still do. Where
such a passage describes a ramp gate, a hold, a knee fitted over the whole
curve or a knee that expires, the rule in the next section replaces it.

**Vocabulary.** A *device* is the memory pool a model is admitted to; on a
CUDA or ROCm host that is one GPU, on an APU or Apple Silicon host it is the
unified memory, and `CPU` is host RAM. This document and the code say "GPU"
wherever the thing really is a discrete card, and "device" only where the CPU
and unified-memory pools are covered too — the admission key (`device_key`,
`inferio/gpu.rs::resolve_device_key`) is the clearest example.

### Batch size: growing only on a measured gain

The rule (2026-10-02): do not waste memory, but use as much of the hardware
as makes a batch faster. **The working batch size grows only to a size
measured to be faster by the gain its mode asks for, and shrinks while half
of it is as good.** It moves only on measurements: never because a larger
size was merely no slower, and never because a timer ran out.

`batch_sizing` in `[inference_local.vram]` picks the mode, per device if
needed (approved 2026-10-03):

| | `balanced` (default) | `throughput` |
|---|---|---|
| gain per doubling, a GPU with its own memory | `1 / KNEE_RATIO`, 5 % | `THROUGHPUT_GAIN`, 2 % |
| gain per doubling, shared RAM (CPU, Mac, APU) | `SHARED_RAM_GAIN`, 15 % | 2 % |
| a smaller size is as good within | `EVEN_GAIN`, 2.5 % | 2 % |
| the largest size a trial runs | `2 W` | `4 W` |

Balanced is for a machine that does other things: a trial uses only memory
the size it tests could keep. Throughput is for a server that does nothing
else.

Both modes and the rule before them (5 % over the whole step on a GPU, 15 % per
doubling in RAM, trials up to `4 W`), simulated on 18 measured speed curves with
5 % noise, jobs of 60,000 inputs opening at 64 (Florence-2 at 4):

| | before | `balanced` | `throughput` |
|---|---|---|---|
| speed, share of the curve's best, 13 on a GPU | 94.8 % | 96.1 % | 95.9 % |
| speed, 5 in shared RAM | 96.9 % | 98.0 % | 97.2 % |
| largest batch, GPU / RAM | 532 / 256 | 177 / 128 | 571 / 256 |

Against balanced, throughput was up to 8 % faster on ten curves and up to 4 %
slower on seven, the cost of its larger tests. On the last it was 17 % slower:
its look-ahead crossed a dip to a worse size. With `EVEN_GAIN` at 5 %, balanced
reached only 95.8 % and 96.2 %: where the rate rises a few percent per
doubling, `W` walked down to one unit.

The earlier machinery (a ramp that doubled until a
gate stopped it, a hold, a knee fitted over the whole curve, and a knee that
expired, widened and was withdrawn) grew by default whenever evidence was
missing: a model running 6.5 items/s at every batch size was held at 7 units
for eleven minutes and then walked to 400, 90 GiB of pool for nothing.

Per (model, device) the ledger keeps a **working size** `W`, stored and
published as `knee_units`, and at times a **trial** of the sizes next to it.
The unit budget is `W`, or the size the trial runs next; the memory rules
then cut it as before (room, reserve, pre-fit cut, host-RAM ceiling and item
cap, the ratchet at `RATCHET_FACTOR ×` the anchor, shape ceiling, death and
pressure caps, deflation).

```text
rate(s)   = median of the comparable observations of size s, each a batch's
            units per second of its window, from grant to settle
            (unknown with fewer than 2, or a relative MAD over the device's band)
d(a, b)   = the doublings between two sizes, 1 at most

faster(lo, hi, f): is rate(hi) > f × rate(lo)?
    CONFIRM_SAMPLES (12) observations on both sides  -> the medians decide
    fewer                                            -> only a difference of more than
                                                        CLEAR_ERRORS (4) standard errors
    undecided -> the next window runs the side with fewer observations;
                 at TRIAL_SAMPLES (48) a side, or after TRIAL_WINDOWS (24)
                 windows, it counts as not shown
clear(lo, hi, f, n): the same question, decided only by a difference of more
    than n standard errors, whatever the count

opening:  W = the stored knee_units (a row with a fit), with the wait stored
          beside it; otherwise the first window that ran at its budget with
          memory to spare, or its largest batch if one input was larger.
          A discrete GPU can have a separate opening
          target (`metadata.cost.opening_units`). Memory pricing still uses
          the seed. While growing toward the target, item-capped windows
          and smaller steps under the ratchet do not establish W.
          If a shape ceiling or death cap holds the opening below its
          target, the first full window at that limit can establish W.
          A stored W that is the largest size this machine has measured is
          asked past (2W) once W has run, as while memory grants nothing above

after `wait` full windows at W and enough work for a trial:
  estimate requests in the first trial window by scaling this window's
          request count from the size asked for to 2W
  require 16 such windows in remaining source items or, if unknown,
          in requests served since the queue ran dry
  apply the same check before asking past a previously constrained W
  pause a running trial when demand falls below 16 current windows
  reset the fallback request count at a dry queue even during a trial
  up:    g = the mode's gain per doubling, D(a, b) = the doublings between a, b
         balanced:
           T = 2W; faster(W, T, g ^ D) and memory granted T in full
                -> place W; if W is now T, T = 2T, else the climb is over
         throughput:
           G = W, the last size that gained; T = 2G, never above 4W
           faster(G, T, TRIAL_STEP ^ D) and memory granted T in full
                -> place W; G = T, T = 2T
           shown not faster, for the first time since a gain, T granted in full
                -> T = 2T: one doubling of look-ahead. It goes on only if
                   clear(G, T, TRIAL_STEP ^ D, HOLD_ERRORS) at twelve
                   observations a side. A look-ahead memory cannot grant in
                   full is not run
         otherwise the climb is over; a size memory cut is the size it granted
         W is placed after each gain and at the end:
           best = the fastest size from W to T, each rate divided by g per
                doubling
           W stays unless clear(W, best, g ^ D, CLEAR_ERRORS)
                on twelve observations a side, or fewer in the opening climb
           after the opening climb also require W, best, W, best, W
                with each visit to best beating both adjacent visits to W
                by the same factor, within the current trial's window limit
           else W = the smallest size above it for which best is not worth
                it: not clear(s, best, g ^ D, CLEAR_ERRORS)
  down:  (when the up half moved nothing)  D = W / 2
         if one item is larger than D in two windows asking for D,
                end the trial
         D is clearly as good as best [clear(D, best, min(g, EVEN_GAIN) ^ d,
         HOLD_ERRORS (1) at twelve a side, CLEAR_ERRORS under) is false]
                -> W = D, again
  over:  W moved  -> wait = RETEST_WINDOWS (12), failed = 0
         W stayed -> wait = 12 << failed (384 at most); failed += 1
         the observations of the other sizes are dropped, and a pool larger
         than W needs is released when the replica's window returns

the queue runs dry inside a trial (the run ended, or its caller fell behind):
         the pool the trial grew is released, what it measured is stored, and
         the trial goes on when work returns, in this run or the next
```

- **The rate is end to end.** A batch's observation is its units over its
  share of the window's time, from the ledger issuing the grant to settling
  it: `units × 1000 / (duration_ms × wall_ms / Σ duration_ms)`. The time
  outside the batches (pricing, the round trip, the clamp, the frames
  between batches) is paid per window and per batch, so it weighs most on
  small batches. A model whose batches are no faster at any size therefore
  stops stepping down where that time is inside the band: at 6.5 ms a window
  and 1 ms a batch, 4 units at 22 items/s, 16 at 100, 32 at 300, and 1 unit
  only for a model as slow as 6.5 items/s.
- **A trial uses no more memory than the size it tests could keep.** Balanced,
  the climb goes past `2 W` only once `2 W` is the working size, so a trial
  holds at most twice the batch memory of `W`. Until 2026-12-24 it always
  went on to `4 W`: a tagging job on an RTX 3090 held 15.3 GB for half a
  minute to settle at 3.4 GB. The cost: a curve that is flat for one doubling
  and rises beyond it is not followed. Throughput keeps that look-ahead.
- **Throughput follows a soft bend.** A trial there doubles on while the last
  doubling gained `TRIAL_STEP` (1.5 %), to where the curve flattens, before
  `W` is placed.
- **A step memory cuts short is held to its share of the gain:** 128 → 191
  units is 0.58 of a doubling and must be 1.03× faster to be kept. A size less than 1.11× the one below it
  is the same size (`SAME_SIZE_RATIO`), and a step the ratchet, not memory,
  trimmed to a full batch of the size asked ran that size.
- **Balanced asks for more where memory is shared.** On the CPU device, a Mac
  and an APU a batch takes RAM the rest of the machine could use, so each
  doubling has to be 15 % faster. +20 % then +5 % ends at `2 W`, +10 % per
  doubling stays at `W`. The step down takes 2.5 %, so a size between
  the two rules is neither left nor returned to.
- **One doubling of look-ahead (throughput).** Some curves dip or stay flat
  for one doubling and rise beyond it. A doubling shown to gain nothing is
  passed once; the size beyond it has to be clearly faster than the last size
  that gained, by the step for both doublings. Two in a row end the climb, and
  so does a doubling that could not be measured in its windows.
- **Down as well as up.** A model that opens larger than it needs (a full
  queue at the seed, a stored size, a shipped one) steps down while half the
  size is as good as the fastest size the trial measured; that size
  is kept through the steps, so the size cannot walk down pair by pair.
- **A verdict needs evidence that survives noise.** Two sizes are compared on
  twelve observations each, or on fewer when their difference is more than
  four standard errors of both sides' scatter, so a model 1.44× faster per
  doubling still takes one window per doubling and a noisy flat one waits.
- **`W` is left only on a clear difference.** Up, the best size must be
  faster than the band by four standard errors, and a size is passed over on
  the way only when it is that much slower than the best; down, at twelve a
  side, half the size must be inside the band by one. A size at the band's
  edge is therefore not left and returned to as the observations scatter.
  Moving up is the harder of the two because a move up that noise made costs
  memory until a later trial undoes it.
- **The opening climb can move on a clear gain.** A size no local trial
  has placed can move on fewer than twelve observations a side. So can a
  constrained size when room returns before the replica has a comparable
  observation at that size. The shortcut ends when a comparison with
  twelve observations a side finds no gain. A clear rise from the start
  can still take one window per doubling.
- **A gain over an established size must repeat.** A long slow stretch at
  `W` followed by a fast one at a larger size can fool even a comparison
  with twelve observations a side. Before moving up, the ledger checks
  the fastest size twice, returning to `W` after each visit. Each visit's
  median must beat the faster of its two neighbouring medians at `W` by
  the gain asked for that step. This also applies when the new working
  size would lie between `W` and the fastest size (throughput).
  Consecutive windows at the same size count as one visit. Only comparable
  batches from live windows at the granted budget count. A change of size
  requires a grant issued after the preceding visit settled. A cut to a
  requested recheck ends the trial. The checks use the same 24-window
  limit for that comparison. An unconfirmed gain leaves `W` in place.
- **A throughput trial stays within two doublings of `W`.** The climb goes
  further only once `W` has moved. A doubling passes the 1.5 % step by chance
  often enough that a climb which the working size did not follow reached the
  room on a model no faster there.
- **No evidence is not a move.** A comparison that is still undecided with
  `TRIAL_SAMPLES` observations a side, or after `TRIAL_WINDOWS` windows,
  counts as not shown, and `W` stays.
- **Nothing is permanent.** A trial that left `W` in place is repeated after
  12, 24, 48 … 384 full windows at `W`; one that moved it after 12. The wait
  is never longer than `W` has already been left in place, plus twelve. A
  change of `W`'s own rate starts no trial: it says nothing about the sizes
  next to `W`, and on a shared host it happens every few windows.
- **The pool follows the size.** A trial that ran a larger size than the one
  it leaves marks all replicas of that model on the same device for a
  `trim` at a window boundary. A queue that runs dry inside a trial marks
  its own replica. On a discrete GPU, if claims exceed the device limit
  after the reserve, the dispatcher asks a free replica to return cached
  blocks before taking work off the queue. It prices the window after the
  reply so a grant cannot rely on blocks that were just released. Repeated
  pressure requests to that replica have their own `TRIM_DEBOUNCE` clock,
  including when the worker declines. An earlier trial release cannot
  delay the first response to a deficit. Pools under `TRIM_SLACK_MB` stay.
- **Memory decides what a trial may run.** When memory grants nothing above
  `W`, the up half is skipped. With enough work left the replica asks
  for `2 W` again. Once `W` has run, a speculative request at this
  limit asks idle neighbours to trim only if their pools could fund the
  doubling. The first grant above `W` starts a trial. A window that runs
  out of memory, spills, or loses its worker ends the trial and the
  requests to grow. A window under memory pressure puts the trial
  off for 12 windows. Either way `W` keeps what the trial had measured below
  that window's size.
- **The trial log records the comparison.** The line `a batch size trial is
  over` gives the median rates and observation counts for the working
  size and the fastest size. The debug log records the same comparison
  when a trial moves up or down.
- **The store holds every size a trial placed.** `knee_units` is written as
  soon as a trial moves `W`, up or down, during the climb as well, and when
  a trial leaves an opening size in place; the wait is stored beside it
  (`knee_trials_failed`, `knee_retest_after` in whole twelves, rounded
  down). When a shape ceiling holds the trial to its smaller size, the
  wait increases for this run only. The ceiling and that increase both
  expire on restart. A restart resumes the stored wait and any unfinished observations only
  for a local profile with the same nonempty generator and exact torch
  version. A compatible build can still open at the stored working size
  and measure its own rates immediately. A run that ended inside a trial
  left no wait and what the trial had measured (`knee_rate_units`,
  `knee_rates`, the ring's comparable observations, 128 at most), so the
  next can reuse them once `W` has a rate in the new run and that rate has
  not clearly moved. Otherwise the stored observations are dropped. A
  slowdown confined to one trial size can survive this check. Stored rates
  can affect the search, but only fresh grants can confirm an upward move
  from an established size. The trial drops its saved rates when it ends.
  External work that repeatedly coincides with one size can still bias a
  comparison. A later trial can revisit it when enough work arrives.
  `max_units_measured` is still the ratchet's anchor (the largest clean
  batch run). When it is no larger than the stored `W`, nothing above `W`
  was measured here: memory, or the end of the run, cut the climb, and the
  room may differ now. The replica then runs `W` once and asks for `2 W`,
  as it does within a process, so a larger room is found in its second
  window. A row with an anchor and no `knee_units` opens at the seed.
- **Rising rates.** One window more than before at the opening size (it must
  be measured before the next can be compared with it), then one window per
  doubling, and one window at half the size twelve windows later. A caller
  that keeps a batch and a half in flight takes three per size. From a size
  a trial had placed, a rate that starts to rise is followed one doubling at
  a time (two for throughput), each on twelve observations of the larger size.
- `/health`: `knee_units` is `W`; `knee_is_local` says a trial on this machine
  moved to it or left it in place (in this run or the one that stored it);
  `trial_units` is the size a trial runs next; `retest_after_windows` the
  wait.

What the rule cannot see: the dispatcher's time between a settle and the
next grant is not in the rate; a rate that is flat for a doubling (two for
throughput) and rises beyond is not followed, nor one that gains a little
less than asked at every doubling; a rate scattered past the device's band has no value,
and the size stays where it is. What it costs under heavy noise: a gain of
5 to 15 % a doubling cannot be told from scatter of 15–20 % on the
observations of one trial, so `W` stays and only the trial windows run the
faster size.

Other processes can change the rates during a trial. If a competing build
or GPU job slows only the larger batches, the comparison can favor a
smaller size even when the larger size would win on an idle host. After a
restart, the check at `W` cannot detect a slowdown confined to another
size. A matching local profile can therefore carry those observations into
the next run. A later trial can revise that choice. Its timing depends on
how many comparable windows the workload supplies.

### Batch size: what counts as a measurement

The ring holds the last `KNEE_RING` (128) throughput observations per (model,
device), in units per second of the window. What may enter it, and what is
compared with what:

- **Full batches.** A batch must carry `FULL_BATCH_RATIO` (80 %) of its
  window's granted budget, or be one the next item would have pushed past it
  (`next_over_budget`). If that next item would not fit and the batch
  used more than half the budget, the rate comparison counts it at
  least at the 80 % threshold. A batch using half or less keeps its own
  size. Rates and memory costs always use the actual work. Window tails
  and user-capped batches can be small for lack of work. A full batch
  on a reduced grant counts against the reduced budget.
- **A window that could not be measured is excluded**: a memory-blind one
  (the grant's `mb` is 0), one run under memory pressure, and any batch the
  worker's defensive clamp or a shape limit shrank (per batch). All still
  feed the cost fit and the ratchet.
- **Like is compared with like.** Every observation carries the conditions
  it was taken in: whether another replica held a window on the device while
  its own was out, and whether the batch grew the allocator pool (one that
  left it as it was and one that reported no pool count alike). A batch that
  grows the pool pays `cudaMalloc`
  for the size it is reaching; one beside a neighbour shares the device. The
  reading is the pool **after** the batch (`reserved_after_mb`) against the
  pool before it, never a peak: MPS has no peak counter, and
  `max_memory_reserved()` on CUDA exceeds the post-batch pool whenever the
  allocator released cached blocks to retry. A rate is read from the
  observations taken in the conditions of most of the last six, so a replica
  that always runs beside another, whose pool grows with every batch, or
  whose windows are one batch deep after a release is still measured, against
  itself.
- **Short batches on Metal are not compared.** A working size whose batches
  take under 100 ms (`SHORT_BATCH_MS`) doubles after each full window, as
  far as memory allows, and no trial goes below such a size. If the first
  window at a doubled size runs out of memory or pages, the size before is
  kept and from then on only trials move it. Metal compiles
  a graph at a replica's first batch of a shape: 33 ms against 8 ms for four
  texts of MiniLM on an M3 Max. Larger sizes are all new shapes, so they
  looked slow beside warm batches and text jobs stayed at a few texts a
  batch, at half the speed. At 100 ms MiniLM is within 10 % of its fastest.
- **No rate out of scattered evidence.** A size's rate is known only from at
  least two observations whose relative MAD (`MAD / median`) is within
  `KNEE_MAX_BUCKET_DISPERSION`, 0.20: four times the 5 % band, and between the
  0.003–0.05 quiet GPUs measure and the 0.9 of three models contending for
  one. The CPU device ships 0.35 (a quiet CPU host measures 0.13–0.20); both
  are overridden by `knee_max_bucket_dispersion` in `[inference_local.vram]`.
- **Warm-up decides nothing**: a replica's first settled window (cuDNN
  autotune, first-of-shape kernels, lazy init), and the batches up to
  `KNEE_WARMUP_BATCHES` after a first window of one small batch (ONNX
  Runtime on the CPU device still warming its thread pool).

### Shape ceiling: the third brake

The working size and the extrapolation ratchet are both statements the
*ledger* makes about a model. An easyOCR job found a third constraint that the ledger
cannot derive at all, because it is a property of the impl's kernels: CRAFT's
first `MaxPool2d` (`vgg16_bn.features[6]`) launches over its output element
count as a signed `int32`, so `64 × ⌊H/2⌋ × ⌊W/2⌋ × B` may not exceed
`2^31 − 1` — 28 items at the 1824×2560 padded tensor the shipped 2560 canvas
produces — whatever the GPU has free. The worker reports the trim as
`clamped: {from_units, to_units, free_mb?, reason: "index_limit"}`, and
`to_units` is denominated in the canvas, the token window and the cost epoch
the window was priced under.

The ledger keeps that as a per-(model, GPU) **shape ceiling** and does five
things with it:

1. **`admitted_units` is min'd with it** — a pure `min` beside the ratchet.
   Every unit admitted above it is admission the model cannot spend: the
   worker plans a bigger batch, trims it back to the same size, and the grant
   reserved memory for a batch that never existed. That over-admission was
   measured, and was invisible while the trim was silent.
2. **No size is earned past it.** A trial of the next size is cut to the
   ceiling like any other budget, so no window runs above the working size,
   the trial has nothing to judge and no larger size is kept. Nothing is
   banked against the wall for the moment the ceiling clears.
3. **A clipped run is no measurement.** A clamped batch is out of the
   throughput ring, so a run of clipped windows neither starts a trial nor
   moves the working size.
4. **It never deflates anything.** An `index_limit` clamp carries no `oom` —
   the impl said "not this shape", not "not this much memory". A genuine
   allocator failure on the same measurement is read as usual.
5. **It is reported** on `/health` per replica as `shape_ceiling_units`, and
   logged at INFO once per (model, GPU) when it is set, lowered or cleared.

**Runtime-only, deliberately.** Two of its three inputs are not properties of
the machine: the padded dims come from *this corpus*, and the units figure is
denominated in the per-item pixel canvas and cost epoch the clamped window was
priced under. It appears in no `ProfileUpdate` and no `ProfileSeed`; a restart
re-learns it from the first clamped window. It is stamped with the canvas and
epoch it was observed under, applied only to a replica whose own canvas and
epoch match, and cleared outright when they move.

**How it moves.** The smallest report wins — the binding padded frame is the
element-wise max over a batch, so a report from a batch of smaller pages fits
more of them under the same element limit and does not describe the frame that
bound. A batch *larger* than the ceiling that the impl did **not** cut retires
it: the dims moved. It is cleared rather than raised to the size just
demonstrated, and that is the only non-deadlocking choice — a ceiling caps
admission, so raising it to the largest batch seen would pin the budget at
exactly that size and make the next, larger demonstration impossible.

**Known limitation, stated rather than hidden.** Within one process the
ceiling only ever ratchets *downward*: while it caps admission no batch above
it can be granted, so the contradiction rule is reachable only from a window
granted before the ceiling existed, or from a canvas/epoch change. A
pessimistic report — a mixed batch whose one oversized page sets the padded
frame for the rest — therefore holds until the model is reloaded. The cost is
throughput, never a failure, and for a `sum` model it is small: the ceiling in
*units* is close to shape-invariant (`B × 16·H·W ≤ 2^31` means
`units ≈ B·H·W ≤ 2^31/16`), which is exactly why it is denominated in units
rather than in items. Letting a model climb back out would need a probe of
its own — one deliberately over-wide window every N, which the impl trims,
prices and reports harmlessly. That is not implemented.

## Core decision: learn a cost model, not a max batch size

Calibration does **not** learn "the batch size that fits". It learns a
per-model **memory cost model**

```
memory ≈ base + slope × units
```

where `base` is the load footprint (weights + fixed overhead), `slope` is
the marginal cost per unit of input, and *unit* is a model-specific cost
dimension declared in the model's metadata. Every batch is then sized
against the **currently available budget**: read live free memory, account
for every claimant, divide the remainder by `slope`, pack inputs up to that
many units.

Why this and not a learned max batch:

- A max batch bakes in the free memory at learning time. On desktops other
  processes' VRAM usage changes constantly, including mid-job; a cost model
  is re-evaluated against *live* free memory before every batch.
- A max batch bakes in the input composition it was tried with. For models
  whose memory scales with input size, one large image moves the number
  wildly; a cost model prices the actual batch being assembled.
- A max batch is per-card-capacity. A cost model is shared by every card of
  the same GPU model: a 12 GB and a 6 GB variant have identical slopes and
  different budgets. This is what makes profiles shippable.
- Learning a max batch means probing until OOM. On a desktop with a GUI on
  the GPU that is exactly the experience we must not create. The cost model
  is fitted from *measurements of our own usage at safe sizes* and
  extrapolated — the OOM boundary is predicted, never sought. The Package-1
  OOM halving loop remains as a backstop for prediction error and
  external-usage races, not as the mechanism.

OOM is not a reliable signal (anything can be using the GPU); our own
measured usage is. All calibration derives from the latter.

"Ideal" is bounded by a second observation: some models stop gaining (or
lose) throughput past a certain batch size. Calibration therefore also
records units/sec per tried size (rollout item 4: heterogeneous batches
make *items*/sec noisy for `sum` models) and keeps a larger size only when
it measures faster, even when memory would allow more.

## Cost dimension taxonomy

A model's cost dimension is `(unit, aggregation)`:

- `unit`: `item` | `pixel` | `token` | `audio-second`
- `aggregation`: how per-input units combine into batch units:
  - `count` — batch units = number of items (unit is fixed-size per item)
  - `sum` — batch units = Σ per-item units (e.g. total decoded pixels)
  - `max-times-count` — batch units = (largest item's units) × item count
    (padded/uniform batches: every slot pays for the largest member)
- `none` — no meaningful GPU batch scaling (remote APIs, sequential
  engines). No admission; at most a `base` footprint is recorded.

Declared in `inference.toml` metadata per group, overridable per inference
ID (same layering as every other metadata key). Missing declaration
degrades to `(item, count)` with a conservative slope — worse packing,
never a crash.

### Classification of the shipped registry

| impl_class (group) | dimension | basis | status |
|---|---|---|---|
| `wd_tagger` (tags) | `item` / `count` | model's own preprocess transform resizes to a fixed square (448px class) | verified in code |
| `moondream_tagger`, `moondream_captioner` (tags, vlm) | `none` | sequential engine: `predict` loops one image at a time (moondream's `encode_image` takes a single image), so batch size prices nothing — a packed batch's peak is the largest single item's. The tiling cap is real but moot: `max_crops = 12` + the global crop at 378px ≈ 1.9 MP ceiling per item. Both impls now declare `enable_batching = False`, so the worker takes the grantless path | verified in code (step 5; was `pixel`/`sum`) |
| `danbooru_tagger` (tagmatch) | `none` | network lookups, `num_gpus = 0` | verified in config |
| `dotsocr` (doctr) | `pixel` / `sum` | variable-resolution VLM; image-token count (and the KV cache behind `max_new_tokens = 128`) scales with decoded pixels | verified in code (dtype/FA2 sites) |
| `easyocr` (doctr) | `none` (`pixel` / `max-times-count` when batched) | the batched CRAFT path requires uniform dims and pays max-size × batch — the known OOM trap ([easyocr-batch-oom]) — so the three ids ship `enable_batching = false`, under which `predict` loops `readtext` page by page and memory is flat in the batch (measured: 2 172 MiB at 1 page, 2 174 at 48). They are therefore `none` in the shipped registry; flipping the flag restores `pixel`/`max-times-count` and the canvas with it, as `tools/calibration-protocol/config/registry-C7/` does | verified in code; measured |
| `doctr` (doctr) | `item` / `count` | detection resizes to the arch's fixed canvas (`db_resnet50` = 1024²) and recognition to fixed 32×128 crops; docTR re-batches internally on its own constants (det 2, reco 128), so what scales with *our* batch is the preprocessed tensors it moves to the device in one go — ~6.3 MB per page (fixed) against ~24 kB per detected word crop, so text density is a margin-sized term at this group's 1536px slice, not an order of magnitude | verified in code (step 5) |
| `florence2` | `item` / `count` | processor resizes to fixed 768×768; generation budget fixed per task prompt | verified in code |
| `sentence_transformers` (textembed) | `token` / `max-times-count` | inputs pre-split at `max_seq_length`, then padded per batch to the longest member | verified in code |
| `jina-clip-api` (textembed, clip, tclip) | `none` | remote API | verified in config |
| `faster_whisper` (whisper) | `none` | CT2 processes 30 s windows sequentially; VRAM ≈ constant per model, no torch allocator to measure. Excluded from calibration v1 (as it is from `run_with_oom_retry`) | verified in code |
| `openclip` (clip, tclip) | `item` / `count` | fixed preprocess resolution per model (224/378/384px) | verified in code |
| `qwen3-vl-embedding` (clip) | `pixel` / `sum` | qwen-vl-utils variable-resolution path, capped at `MAX_PIXELS = 1800 × 32² = 1.84 MP` per image (≤1800 merged vision tokens); the vision tower packs variable-length patches rather than padding them, which is what makes `sum` right. The text side pads, so `max_padding` bounds how far a batch mixes sizes | verified in code (step 5) |
| `qwen3-vl-embedding` (tclip) | `token` / `max-times-count` | the *text* tower: the processor truncates at `MAX_LENGTH = 8192` and pads each batch to its longest member (`padding=True`, `padding_side='right'`), exactly like `sentence_transformers` | verified in code (step 5; was `item`/`count`) |
| `nemotron-embed-vl` (clip) | `pixel` / `sum` | epoch 3 charges the selected 512×512 tiles, up to six plus a thumbnail (~1.84 MP per input). Batches run through `run_with_oom_retry`, and `max_padding` bounds how far one mixes lengths. | verified against processor grid selection. Epoch 2 measurements are ineligible |
| `clap` | `item` / `count` | ClapProcessor truncates/pads every clip to a fixed 10 s window at 48 kHz (480 000 samples → one 1000×64 mel tensor), in every shipped checkpoint's `preprocessor_config.json` | verified in code (step 5) |

Notes:

- `max-times-count` models benefit most from **bucketing**: packing sorts
  the pending window by per-item units and builds batches from
  similarly-sized neighbours, so one 8000×6000 scan doesn't tax 63
  thumbnails. This is what would retire easyOCR's
  `enable_batching = false` ("easyOCR stays per-image"). Safety never
  depends on bucketing —
  max×count pricing admits a mixed batch conservatively (one big scan →
  batch of 1–2) — it is purely the throughput win, and its depth comes
  from window sizing (below). An easyOCR acceptance test must run under
  realistic core pipelining, or it measures a depth that never occurs in
  production.
- For `pixel` units, "units" means decoded pixels *as submitted* (after
  input-spec slicing/downscale) — the same quantity
  `slice_settings.mode = "pixels"` already reasons about upstream.
- **Pixel pricing saturates on capped VLMs** (**fixed** by the per-item
  canvas below). Every `pixel`-class model shipped has an internal ceiling —
  qwen3-vl 1.84 MP (`MAX_PIXELS = 1800 x 32^2`), nemotron 1.84 MP (6 tiles +
  thumbnail at 512px), easyOCR's CRAFT detector 6.55 MP (a 2560px longer
  side), dots_ocr its own downloaded processor cap — while the worker priced
  the raw submitted pixel count, which keeps rising past it. Above the ceiling
  a batch was *over*-priced (safe, smaller batches); the costs were that a fit
  learned mostly from above-ceiling items carries a slope that
  *under*-predicts a batch of small ones by up to the saturation factor, and
  that a single large item exhausts a whole window's budget on its own. Both
  were measured: nemotron fitted **4.33x** the probe's slope, 58 of 110
  batches held one item, and easyOCR granted 23-94 GB against as little as
  1 986 MiB of real free memory.

  The fix is the per-item cap this section previously deferred, now spelled
  **`metadata.cost.canvas_pixels`** (an area, so the name says what it is —
  the placeholder name `unit_cap_per_item` said only what it did to a price).
  The registry declares it per model; `panoptikon/src/inferio/cost.rs`
  resolves it into the model's `CostDimension`, reading it only for a `pixel`
  unit and never inheriting it across a unit change, the same scale-bound rule
  `seed_units` has. **Both sides then price the same quantity**.
  The dispatcher and worker normally charge
  `min(raw_pixels, canvas_pixels)` from the image header. With `tile_grid`,
  both charge the area of the tiles that the processor will produce,
  including a thumbnail for a split image when enabled. Nemotron epoch 3
  uses this rule because a 640×480 input can fill the entire 1.84 MP grid.
  The grant carries the same grid to the worker for packing. A mismatch
  would put the window bound and the batches inside it in different units.
  The three shipped `easyocr_*` ids run with `enable_batching = false`, have
  a flat memory cost in this mode and declare `none`. The C7 registry keeps
  the `pixel` declaration for the batched acceptance test.
  A model whose canvas lives in a processor downloaded with the weights
  rather than in the registry is covered by a documented fallback — the
  worker reads the loaded impl's own `max_pixels`/`canvas_pixels` attribute,
  floored at 512^2 so a misidentified attribute cannot *under*-price an item —
  and **reports what it resolved on its `load` response**, so the orchestrator
  can price that model's windows by it too. A registry declaration always
  wins: it is the statement a maintainer wrote, reviewed and can correct,
  where the reading is an attribute off an object graph nobody here controls.
  Absent everywhere = uncapped, exactly as before. Declaring a canvas changes
  what one *unit* of that model means, so it bumps `metadata.cost.epoch` like
  any other change to memory behaviour that moves no key component: a slope
  fitted against raw pixels would otherwise be applied to capped ones and
  under-predict, which over-admits. Wire and worker details:
  `docs/inferio-worker-protocol.md`, "Memory grants" and "Memory sensing".

  **A declared canvas obliges the impl.** The cap is a statement
  that the model's *batch tensor* never exceeds that area per item, and the
  price is only honest if the impl enforces it before it forms that tensor.
  Most `pixel` impls do so by construction — they resize or tile each input
  and flatten it to a patch sequence, so no raw per-item dimension survives —
  but an impl that **pads a batch to a common size** does not, and easyOCR's
  did not: `pad_images_to_same_size` padded to the largest member's *raw*
  dimensions while the price said 2560². The cap makes this worse before it
  makes it better, because it is the cap that flattens an 8.7 MP scan and a
  48 MP sheet to one price and so lets them share a bucket. Two changes close
  it: `inferio.impl.eocr` resizes every input onto the detector's own canvas
  before it pads, and `plan_batches` keeps **raw** pixels as a descending
  secondary key among equally-priced items, so a bucket stays as
  size-homogeneous as the corpus allows. A worker-side warning names any
  future impl that pads to a common size while declaring no canvas of its own
  and is handed a batch mixing raw sizes by more than 2×.

  The obligation stops at the tensor. easyOCR's recogniser crops boxes out of
  the page, but each crop is resized to a fixed `imgH × imgW` before it
  becomes a tensor, so its device memory does not scale with the page's
  resolution — and the impl therefore detects on the canvas-bounded batch,
  maps the boxes back, and recognises from the **raw** image, which is what
  keeps transcription quality on large scans identical to the unbatched path.
  The test for a new impl is whether an allocation grows with the input's
  area, not whether an array is large: bounding work that is already
  area-independent costs output quality and saves nothing the ledger prices.
- Backends without a free-memory query (MPS, CPU) degrade to no
  admission: seed-sized fixed batches plus the Package-1 backstop, the
  same class as `none`.
- A resident `none`-class worker with no torch allocator (faster_whisper /
  CT2) reports ~0 `memory_reserved`, so its real VRAM lands in the
  ledger's `external` term — margin-inflated but safe. A CT2 worker whose
  own NVML process figure was verified at load is charged that footprint as
  a resident instead ("The unpriced path"). One that resolved to the CPU,
  as on a ROCm build, is placed on the CPU device.

## Where each piece runs

The inference server (inferio) is independent of core, can be remote, and
can serve several cores; one host can run several workers (models ×
replicas) on one GPU. VRAM is therefore a shared resource with exactly one
component that sees all claimants — the Rust orchestrator — and sizing
must be centralized there, not computed independently per worker:

- **The orchestrator is the budget arbiter.** Per GPU (by GPU UUID) it
  keeps a ledger: the configured limits, each resident worker's recorded
  `base`, each in-flight window's outstanding **grant**, and the freshest
  external-usage sample. All sizing intelligence lives here: it fits the
  cost model from reported samples, owns persistence (atomic TOML rewrite
  of the local store, shipped-baseline loading), sizes dispatcher windows,
  attaches a memory grant to every window, and exposes state read-only
  over the API for UI/labels (`/api/inference/metadata` overlay, like
  `unavailable` today).
- **The worker is mechanism and sensor.** It is the only place that has
  torch, the allocator statistics, `mem_get_info`, and per-item unit
  counts after decode. A harness around `predict()` (sibling to
  `run_with_oom_retry`) packs the window into GPU batches within the
  grant (bucketed for `max-times-count`), applies the defensive clamp,
  measures every batch, and reports measurements plus a fresh device
  memory sample on the response frame.
- **Core keeps its opaque-ID worldview** — it learns nothing about VRAM,
  GPUs, or profiles. It forwards the user cap per request and sizes its
  *requests* by its own concerns (payload memory in flight, pipelining),
  not by guessing GPU batches. The orchestrator/worker re-slices whatever
  arrives.

Transport: **no new channels**. The worker protocol is strictly
request/response with one window in flight per worker, so grants (and
cost-fit snapshots, when they change) ride on request frames,
measurements and memory samples ride on response frames, and the load
response carries the base measurement. A worker-initiated query channel
("ask the scheduler for the current budget mid-window") was considered
and rejected: it complicates the protocol for a grow-direction freshness
win the grant model already bounds (see the staleness note below). One
addition ships in v1 and is compatible with that rejection: an
**orchestrator-initiated trim message** (see Reactive shrink below) — a
new message type on the existing request/response channel, same direction
as `load`; only worker-initiated queries were rejected.

Two keyspaces, deliberately different:

- **Cost profiles** are keyed by GPU *model* (`name` string) + environment
  tuple — a property of the silicon and software, shareable.
- **Budgets and budget settings** are keyed by GPU *instance* (GPU UUID,
  `GPU-…` from NVML/nvidia-smi/torch device properties; on ROCm the same
  `GPU-` prefix over a KFD `unique_id` or the GPU's PCI address). Two identical
  cards on one host share profiles but can carry different budget settings
  (e.g. the one driving the monitors gets a bigger margin). CUDA device
  index is **never** an identity — it is not stable across reboots or
  `CUDA_VISIBLE_DEVICES` changes.

**Every worker is pinned to exactly one GPU.** The spawn machinery
already supports pins (`config.replicas`/`config.devices` →
`CUDA_VISIBLE_DEVICES` per replica), but the default today is a single
*unpinned* replica that sees every device — impls then run on
`devices[0]`, so on a multi-GPU host attribution is ambiguous and card 0
silently gets everything. Under the ledger, ambiguity is unacceptable:
the orchestrator resolves an explicit pin for every worker at spawn,
written in the UUID form CUDA accepts directly
(`CUDA_VISIBLE_DEVICES=GPU-…`), so the pin shares the budget keyspace's
identity and device-index instability never enters. (ROCm shipped the
index form instead — `HIP_VISIBLE_DEVICES=<row index>`, where the row order
is the openable KFD nodes' order, i.e. what ROCr enumerates; HIP accepts no
UUIDs, so no index→UUID mapping exists or is needed, and the row order is
cross-checked at registration.
See `docs/rocm-batch-calibration-parity.md` D2.) Default placement on CUDA is
**CUDA's own first device**, the card an unpinned worker got before. If all
visible cards are the same model, that is the lowest index. A UUID list in
`CUDA_VISIBLE_DEVICES` names it: the first entry. How CUDA orders different
cards is known only to CUDA (`FASTEST_FIRST` is an unpublished heuristic, and
`CUDA_DEVICE_ORDER` can change it), so there the pin is `0`, and the ledger
learns the card from the first load report, as under an index mask (below).
On ROCm it is the GPU with the most VRAM, then the lowest index. Headroom-based
placement across cards is a natural later upgrade once ledgers exist, not
v1. The impl-side multi-device path
(`get_device()` returning several devices) drops out of the supported
envelope: a worker sees exactly one GPU, and every report (base,
reserved, memory samples) lands on exactly one ledger.

**An operator's ambient device mask is not a pin, and never an off-switch.**
nvidia-smi ignores `CUDA_VISIBLE_DEVICES`, so the ambient value is applied to
its rows by hand. A UUID-form mask resolves statically and narrows the
inventory. An index-form one (or a mixed list) cannot: ambient indices are in
CUDA's order, which is not nvidia-smi's. The inventory is then **unknown** —
no pin is written, and workers inherit the mask as-is — but the rows nvidia-smi
did report are kept as *adoptable*, and the ledger admits the one a worker's
load report names by `gpu_uuid`, which is the index→GPU mapping only the
worker can make. A mask that *resolved* adopts nothing — including a UUID mask
that matched no row at all, where the operator excluded every card. The mapping
is the same move the ledger already makes for a unified-memory host's total.
So an index mask costs admission until the first load report on each card, not for the life of the process.
Different cards without a mask take the same path. A number in a registry
`devices` entry is then CUDA's too, and passes through as written. A worker whose GPU
is in no row at all — a MIG instance, another driver's card — is still
dispatched unpriced, and says so once per reported GPU at WARN with the
remedy.

For an index-masked instance already in production, admission therefore turns
**on** at the next load of each card: that card's row enters the ledger with
nvidia-smi's total, takes the default reserve — `capped_default` or
`gpu_floor`, or `flat_default` on a spill host, since the operator wrote no `margin` for a
UUID they could not see — and the next grant is the first one bounded by a budget. Nothing is
retroactive: no window already dispatched is re-priced and no profile is
back-filled, and the UUID an operator needs to write a per-GPU override comes
from `nvidia-smi -L` (or from the adoption's own INFO line).

### Device kinds on one host, and the CPU device

**There is no such thing as a CUDA-only host.** Which accelerator the host
resolved for itself (`[inference_local.python_env] accelerator`, or the
sentinel a managed venv sync wrote) decides which *wheels* are installed and
how the GPUs are enumerated. It does not decide where a given model runs: a
worker may run on the CPU on any host — a CPU interpreter configured on a box
with an NVIDIA driver, an impl with no torch at all, a model pinned to `cpu` —
and on a Mac the Metal device and the CPU exist side by side. So the device
model is per replica, not per host:

- **Every inventory carries the CPU device** (`cpu.rs`: key `CPU`, total =
  physical RAM bounded by the cgroup limit in force, a reserve of at least
  a tenth of RAM; see "Host RAM on the CPU device"), appended after whatever
  accelerators the probe found. A host with no accelerator at all is the
  degenerate case of that, not a separate world.
- **The memory backend is per device.** The accelerators keep the host's
  backend exactly as before — NVML/nvidia-smi, amdgpu sysfs, Metal — and the
  CPU device reads the machine's RAM statistics wherever it lives. One
  `/health` therefore holds rows of more than one kind, each with its own
  `device_kind`, its own `external_source` and its own budget regime.
- **Placement follows the worker's own report, not the host's guess.** The
  load report carries `device_kind` (`cpu` / `cuda` / `rocm` / `mps`),
  derived from torch rather than from the orchestrator's `INFERIO_DEVICE`
  marker, and a `cpu` report is admitted against the CPU device whatever the
  host resolved for itself. It needs no total cross-check: the kind *is* the
  identification, there being exactly one such device, and under a cgroup
  limit the two sides read RAM in different namespaces anyway. A report that
  names a GPU is matched as before (UUID, then PCI address, then this host's
  only accelerator). Only a worker that names **no** device at all — a
  remote-API impl, or one older than this field — is unplaceable, and says so
  once at WARN.

**An empty visibility variable means no GPUs, not "unset".**
`CUDA_VISIBLE_DEVICES=` (and `HIP_VISIBLE_DEVICES=` / `ROCR_VISIBLE_DEVICES=`)
is the standard way to tell a runtime to expose no GPU at all, and every
worker we spawn inherits it, so such a host's inventory is **known empty**:
the CPU device alone, no pin written in any form, no capability filtering, and
every model priced against RAM. Only an *unset* variable still means "all
GPUs", and the index/UUID forms are unchanged.

**Pinning a model to the CPU.** A registry `devices` entry of `cpu` (any
case) names the CPU device: that replica is admitted and priced against RAM,
spawned with every GPU hidden (an empty `CUDA_VISIBLE_DEVICES` /
`HIP_VISIBLE_DEVICES`) and with `INFERIO_DEVICE=cpu`, which is what
`inferio.impl.utils.get_device()` honours — so the model runs where it is
priced. It is the per-model form of the host-wide `accelerator = "cpu"`, and
it is the supported way to keep one heavy model off the GPUs without a second
inferio instance. On a host that has no accelerator the entry is a no-op: the
replica was going there anyway. An operator's ambient `HIP_VISIBLE_DEVICES`
restriction does not veto it — hiding every GPU cannot hand a worker one the
operator hid.

**On Apple Silicon the pin cannot say `cpu`.** There is no visibility
variable to write, so a `cpu` replica resolves to the same empty pin as the
default placement. A parked prewarm worker therefore records whether it was
spawned for the CPU device, and a claim must match that as well as the pin:
`INFERIO_DEVICE=cpu` can only be set at spawn, so a worker spawned for Metal
cannot be turned into a CPU one when it is claimed. Matching the pin alone ran
a `devices = ["cpu"]` model on Metal while the ledger priced it against RAM.

**A unified-memory host's two devices share one room.** On Apple Silicon the
Metal device and the CPU device are two views of the same physical RAM, and
each computes its room out of `hw.memsize`, so left independent they hand out
the same bytes twice — measured on an M3 Max: Σ `limit_mb`
199 915 MiB against 130 663 of RAM, and Σ headroom 1.83× of what was actually
free. What is shared is **our own memory**, which the ledger knows in process
at grant time and needs no frame for: each device's `external_mb` nets the
*pair's* footprints out of its free reading rather than only its own, and the
other device's charges and load reservations come off the shared room before
the device's own ceiling applies: `limit_mb = min(room − external − reserve −
the other's charges, ceiling)`, the ceiling being that allocator's own,
`recommended_max_memory()` on Metal and RAM on the CPU device, under
the configured partition less its own reserve where one is set. `headroom_mb` subtracts the device's own charges, so on either device
`headroom + Σ charges` stays inside `memsize − external`, and a cap bounds
only its own device's memory. The ledger lock serialises grant issuance,
which is what makes "the other device's headroom drops immediately" true
rather than eventually. An AMD APU shares only RAM with the CPU device and
with other APUs: its carve-out is not RAM the OS manages, and its GTT is a
bound of its own. Its memory counts on the others only beyond the carve-out
it can still use, its footprint plus the VRAM its reading has free. The APU
itself is priced on two sides, each under the device total and
`cap_fraction`, and the smaller headroom binds: its VRAM and GTT (VRAM and
GTT free, its own memory only, under the GPU's reserve), and the RAM behind
it (carve-out plus host RAM, over VRAM free plus deliverable RAM, with the
others' memory netted and their charges taken off the room as above, under
the RAM floor, of which it withholds at most the deliverable RAM). Its free
reading carries the GTT and RAM terms for this (`gtt_free_mb`,
`ram_available_mb`). A load on it is refused against the smaller of its total
and its carve-out plus host RAM less the floor: with GTT raised close to all
of RAM, the total alone would admit a model that only fits inside the floor.
A discrete GPU's VRAM is its own.

**What still relies on frames: other processes' memory.** `external_mb` is only
as fresh as the last free reading *that device* received, and the two devices
get their own — the Metal row from a worker's `mps` frames, the CPU row from
`ram` ones — so a device with no resident sending frames keeps a stale view of
the rest of the machine until `EXTERNAL_SAMPLE_MAX_AGE` triggers a re-read.
That was the shape of the observed defect (the Metal row's `external_mb` froze
while a CPU replica grew to 11.7 GiB). The cross-charge removes our grants
from that gap, not a neighbouring process's memory, and not growth a peer
kept after its grant settled, which reads as external only once this device
reads again. So a grant on a device that shares RAM with another (the CPU
device, MPS, an APU) reads that RAM first: RAM statistics and amdgpu's
counters are a cheap read. Between readings the worker's live clamp is the backstop.

**Known transient: a load reservation can sit on the wrong device.** The
reservation is charged before any worker exists, so it is keyed by the device
the *pin* resolves to; placement is then decided by the load report. Where the
two disagree — a CPU-only interpreter on a host that enumerated GPUs, with no
`devices = ["cpu"]` entry — the reservation is held against a GPU for the
length of the load and released when the guard drops. It over-reserves one
device and under-reserves the other for a few seconds, never leaks, and is left
as is: sizing a reservation from a report that does not exist yet would mean
not reserving at all.

### Host RAM on the CPU device

Running out of RAM is not an error a worker can catch: the kernel kills a
process, and on a host without swap it does so at once. The CPU device
therefore differs from a GPU in six ways.

- **Reserve.** `reserve = max(floor, ceil(external × margin))` with
  `floor = clamp(total / 10, min(2 GiB, total / 4), 16 GiB)`, with the margin
  unset or configured: a margin can raise the reserve, never lower it.
  `/health` reports `reserve_rule = "ram_floor"` when the floor is what
  applies. It is 1 GiB on a 4 GiB host, 2 GiB from 8 to 20, 3.2 GiB at 32,
  12.8 GiB at 128 and 16 GiB from 160 up. Under 8 GiB it is a quarter of RAM,
  because 2 GiB would leave a 4 GB host no priced batch at all.
  It scales with the machine because what it covers does: the kernel's
  watermarks, slab, and other processes' short-lived growth. So on this
  device `margin = 0` and `cap_fraction = 1.0` do not mean "all of RAM": the
  floor is still kept. No `cap_fraction` is set by default: the reserve, the
  live free reading and the worker's per-batch clamp already bound what a
  batch takes, and a fixed share of RAM would only idle memory on a machine
  nothing else uses. With a cap configured, the limit is the smaller of the
  cap and what is left after the reserve. A load is refused against all of
  RAM less the floor (at most the cap), not against the free reading. A
  window whose room cannot pay for one unit runs one input anyway: its price
  can be wrong, and nothing else would ever run it. Only while another
  replica's window holds host RAM does it wait first, in its dispatcher task,
  outside the ledger lock. It is re-priced after 10, 25, 50, 100 and 200 ms,
  the last time with the one-input floor. A caller that goes away releases the
  pending demand.
- **The worker keeps the same reserve.** The grant carries it
  (`ram_reserve_mb`) and the worker's per-batch clamp spends
  `free − reserve + pool`. Without it the clamp would size the batch to all
  the free RAM whenever the reading moved between grant and batch.
- **Free RAM on Linux is `MemAvailable − SReclaimable / 2`**, in `cpu.rs` and
  in the worker's `memory.py` alike, still bounded by the cgroup limit.
  `MemAvailable` counts reclaimable slab, which the kernel may not free in
  time under a fast allocation: a worker was killed with 6.0 GiB available,
  nearly all of it slab on ZFS. Elsewhere the kernel can usually free most
  of it (not measured here), and leaving out all of it held machines with a
  large file cache at one input a batch. Shared memory is in neither figure. Under strict overcommit
  (`vm.overcommit_memory = 2`) both sides also bound it by
  `CommitLimit − Committed_AS`, at least 0: a private allocation fails
  there while RAM is still free. Any other mode, or an unreadable row,
  leaves the physical and cgroup bound. Windows reads
  `min(ullAvailPhys, ullAvailPageFile)`: free physical memory bounded by the
  commit left at the pagefile's current size, beyond which Windows refuses
  the allocation or grows the pagefile. macOS reads
  `mps.rs::available_bytes`.
- **A replica's footprint is the memory it holds now.** A CPU worker reports
  its lifetime peak resident set as `reserved` (the knee's warm/high-water
  split needs it), and its heap is trimmed after every batch, so the peak is
  mostly memory already back in the free reading. The ledger takes the
  footprint from the live resident set instead (`allocated_at_load_mb`,
  `rss_after_mb`, a sample's `allocated_mb`). None of it counts as room for
  the replica's next grant, and a grant in flight is charged in full:
  `charge = footprint + Σ grants`, `room = headroom`. So what one replica
  gave back, or was granted, cannot be granted again.
- **Possible memory kills.** Linux workers request `oom_score_adj = 1000`
  to make them preferred OOM victims. An external SIGKILL is consistent with
  memory pressure but can also be a manual kill. Windows reports
  `STATUS_NO_MEMORY` or `STATUS_COMMITMENT_LIMIT`, and a worker that hits
  a `MemoryError` outside a request handler exits with status 4. Native
  code that runs out of memory often just crashes, so an abort, a bus error
  or an access violation counts too: otherwise every full batch would crash
  and reload the model again. A gateway
  kill or a protocol desync gives no such evidence. A possible memory kill
  caps the unit limit on any device, even on a short queue: at half the
  batch the worker announced it was attempting (protocol doc, "Per-batch
  memory frames"), or half the grant when nothing was announced (an older
  worker, or a kill while inputs were decoding). A single-item attempt caps
  at its own units, since one input can cost many units. The minimum is one
  unit. The unified device also halves its anchor; private VRAM is never
  deflated by a host kill. A unified device, and a discrete GPU replica with
  host RAM booked, also store the reduced limit locally (`ram_retry_units`),
  so a new process that has no host RAM samples yet starts there and retests
  it.
  Twelve full clean windows at the limit allow one retry under normal memory
  checks. It runs twice the limit, or the working size where that is lower: a
  new process opens at a stored working size and would never fill more. A
  partial grant stays at or below the old limit. Two full clean windows at
  the retry's size release the limit. Further kills double the wait up to 384
  windows.
  The shape ceiling and Mac pressure cap remain independent bounds.
- **Crash loops.** Any other exit changes no memory estimate. Neither does a
  native crash (SIGSEGV, SIGABRT, SIGBUS or the Windows equivalent) on one
  item of a model that has answered since the server started: the item is the
  likelier cause. Three fatal windows on a model and device without a clean
  response trigger a five-minute refusal, even across reloads or different
  batch sizes. A model that has answered gets ten, unless the OS killed it: a
  few bad files may be neighbours. Requests are told the seconds left, as in
  any load cooldown, and one it refuses is no failed load. A
  possible memory kill at no more than half the last killed batch does not
  count: the halving is still working. A
  death counts for five minutes after the one before it, so an input that
  kills the worker in every daily run never adds up to a crash loop.
  Aborted windows leave the count unchanged. A clean window clears it.
  Refusal after a crash carries no claim about the model's memory needs.

The reserve and the free reading apply to every replica whose host RAM is
booked on the CPU device, GPU replicas included (next section), and to the
CPU device on Windows and macOS. On a Mac the MPS device keeps the same
reserve of `hw.memsize`, whatever the margin, and the grant carries it to
the worker's clamp: both devices spend the same RAM, and unified memory is
held to the RAM rule, not to the GPU's 1 GiB cap.

Known limits:
- A Linux unified-memory GPU (an APU) clamps its unclaimed GTT by the same
  free RAM reading, and keeps the same floor, of the RAM the OS manages
  (`MemTotal`, the carve-out excluded) within the cgroup limit. The floor
  comes off the RAM term only (`VRAM free + min(GTT free, max(RAM − floor,
  0))`, in the ledger's two sides and the worker's clamp), so where GTT
  binds it withholds none of it. Not measured: that an APU's GTT pages count
  in its container's `memory.current`, which the RAM term assumes, and that
  amdgpu places an APU's memory in the carve-out while it has room there,
  which the share counted on the CPU device assumes. Memory an APU placed in
  GTT while other processes filled the carve-out is under-counted on the CPU
  device until a reading shows it; the CPU worker's live clamp is the
  backstop.
- On macOS and Windows only the exit status tells that an idle worker is
  gone. A request that arrives while a killed worker is still being torn
  down (0.4 to 2 s for a process of several GiB) still reads as a death in
  the middle of its window. On Linux the leader's zombie state shows it
  within a millisecond.
- On Windows prices are working set, so a batch that commits more than it
  touches is covered only by the reserve.

### RAM ceiling for GPU models

A model on a GPU with its own memory also uses host RAM per unit: decoded
inputs, preprocessing buffers, outputs. Priced in GPU memory alone, a model
whose host cost dwarfs its GPU cost grows its batch until the host runs out
(doctr: about 8 MiB of VRAM and 50 MiB of RAM per page, so batches of 1 024
pages held 57–67 GB). RAM is therefore a ceiling on such a replica's batch,
booked centrally on the CPU device. It is never a throughput signal.

- **Loads.** A load on a discrete GPU reserves host RAM on the CPU device
  in the same critical section as the GPU reservation: the expected GPU base
  plus 1536 MiB, or 3072 MiB without a positive base, or the highest load
  RSS this process saw for that model and GPU when that is larger. Another
  load or a concurrent window sees the reduced room. These figures never
  refuse a load. The booking is capped at the RAM left above the reserve, and
  a shortage is only logged: the flat 3072 MiB exceeds what the smallest
  models use, and weights read from a mapped file need not stay in RAM. A
  failed or cancelled load leaves no reservation. A numeric
  CUDA mask hides which GPU the load lands on. Host RAM is shared, so such a
  load reserves the largest estimate across the masked GPUs (profiles per
  architecture, remembered bases, observed load RSS) without assigning VRAM
  to any of them. None of these figures bounds an arbitrary loader.
- **Measurement.** A CUDA or ROCm worker reports its resident set at load
  (`rss_at_load_mb`) and, per batch, its in-batch maximum and the level after
  (`peak_rss_mb`, `rss_after_mb`), and the level at batch start
  (`rss_before_mb`). The ledger keeps the samples
  `(units, peak_rss − baseline)` in the same ring as a GPU fit's; the
  baseline is the resident set at load, lowered to any lower level a batch
  starts or ends at, whether load-time memory was released for good or only
  for now (pages reclaimed under pressure that come back with the next
  batch). A worker without `rss_before_mb` uses the previous batch's
  `rss_after_mb`, which reads high when the worker released memory between
  batches.
  No sample is taken from a batch that peaked no higher than the resident
  set before it: that batch ran in memory an earlier one kept (a discrete CUDA or
  ROCm worker keeps the C heap it freed while requests keep arriving, and
  partly used pages stay even after a trim), so its
  own cost is unknown. What a replica's first batch after load keeps is
  start-up (libraries, kernels, allocator set-up): it is added to the load
  level and gives no sample, since priced per unit it would hold a small
  host at one unit.
  A batch books a fixed part plus MiB per unit. The fixed part is the
  Theil–Sen intercept once two sizes ran: the growth that does not scale
  with units. Per unit it books an upper estimate,
  since the host cost varies with the input (doctr's per page by about 3×
  with page resolution): the largest cost above the fixed part among the
  batches within `RATCHET_FACTOR` of the largest, or the slope if higher.
  The first batch's kept memory may still be partly its own per-unit memory
  (a worker that keeps what it freed, as where the heap trim does nothing),
  which would make later samples read low by that much. So batches no larger
  than a first batch are left out, and with one size measured, per unit is
  the lower of the batch's growth plus what the first batch kept, over its
  units, and its growth over the units beyond the first batch's (the fixed
  part priced per unit either way). Both bound the cost only when every
  input costs the same: a costly first input kept in the level makes cheaper
  later ones read near zero. So a one-size cost prices only item-capped
  windows (below) and at most twice the size it was measured at, or twice
  the largest batch run since: later batches can reuse the memory of the
  first and never give a second size (MiniLM stayed at 248 tokens for a
  whole job); from two
  sizes the slope does not depend on what the first batch kept. With the
  baseline following the resident set down, every kept sample shows a
  positive cost; a per-unit cost of 0 would still count as unknown (the
  seed), not as free. The ring keeps the costlier of
  two batches at one size, but only one per size for its last 64 sizes, and
  only sizes within `RATCHET_FACTOR` of the largest count: the booking is as
  high as the costliest inputs measured there, and a window of costlier
  inputs can exceed it until its batches are measured. An expensive peak is
  kept until 64 clean, cheaper measurements contradict it, at that size or
  at a smaller one whose whole growth extended to that size is still
  cheaper. A measurement that is not cheaper resets that count, and no
  replacement is invented for a size that cannot be reached again. The local
  store then retires only that exact peak, so a larger one another card of
  the same architecture recorded meanwhile survives. A fit from small
  batches can also read part of the per-unit cost as fixed (two and four
  items gave 223 MiB + 40 per unit where 192 items cost 50 per unit). So
  the fitted figures price at most `RATCHET_FACTOR` × the largest batch
  measured; a larger batch books `fixed + units × whole`, where `whole` is
  the largest growth per unit, with no fixed part taken out, among the same
  batches. A local profile can carry paired `ram_units` and `ram_delta_mb`
  samples plus `ram_startup_mb` and `ram_first_units`. Restore them only on
  a discrete GPU for the same calibration key, exact torch version and
  matching nonempty generator. Recompute the price from the bounded ring
  of positive peaks. Ignore mismatched arrays. A single measured size
  retains the cold-start item cap. Shipped profiles provide no RAM evidence.
  A suspected kill during a booked window saves the reduced limit separately
  as `ram_retry_units` under the same local-only rules. Matching restarts
  count clean windows from zero. The first doubled window cannot raise the
  saved limit. The second confirmation clears it. An unrelated fit update on
  a card sharing the architecture preserves the smaller outstanding limit.
- **Booking.** Each grant books `fixed + units × MiB per unit` on the CPU
  device, held until the grant settles. There the replica's resident set
  counts as our footprint, not as external usage, and its charge is
  `max(resident, resident at load) + max(0, bookings − resident growth since
  load)`: the GPU pool formula, with memory below the load level still
  charged because it may come back (over-charging by what was released for
  good, at most the resident set at load, for the replica's life). The CPU
  device's cap fraction, reserve and other processes' usage therefore
  apply, and two GPU replicas or a CPU replica cannot claim the same RAM.
  The load level in that charge falls only when a lower resident set
  persisted between two completed batches and through the second; a single
  dip can come back in the next batch. A GPU worker sends no host free
  reading. When its handshake reported a `process_id`, the host reads that
  process's resident set (`VmRSS` on Linux, the working set on Windows)
  together with each host free reading, so both halves come from one
  instant. Otherwise, when its resident set changes after the CPU device's
  last reading (its load, memory it kept after a window), that reading is
  carried forward by the change, once per window, as it is credited when a
  replica departs; without either the kept memory would read as free until
  the next probe and be booked twice. The sampled figure is the resident
  set, as the worker reports it, so a fall is not proof that the memory was
  freed for good.
- **Grant.** The GPU side is sized as before, then capped at
  `floor((room − fixed) / MiB per unit)`, where room is the CPU device's
  headroom, or an eighth of its unclaimed free RAM if that is more
  (`LOW_RAM_SHARE`), plus the replica's own resident growth no booking claims.
  So a batch shrinks with free RAM below the reserve instead of dropping to
  one input at it, and a cold start can still measure the cost there. When
  even one unit does not fit, one input still runs, as on the CPU device
  (above). Replicas with pending work and no grant split new host RAM. Each
  keeps one unit where possible, and the rest is
  shared in proportion to the extra MiB each needs to reach its working
  size. When not every unit fits, the first caller that can run one is
  funded and the others wait. Resident memory stays with the replica that
  holds it. A replica that holds retained growth advances at
  most to its seed or twice its largest measured or run batch, whichever is
  larger, so a stored GPU working size cannot jump on a few cheap pages.
  An input too large for the room still runs, alone. Past `RATCHET_FACTOR` ×
  the largest batch measured the cap is `floor((room − fixed) / whole)` if
  that is larger, so with RAM to spare
  the batch size is unchanged and under tight RAM it can still double each
  window. The grant also tells the worker the CPU device's reserve and the
  RAM the booking needs beyond what the replica holds (`ram_reserve_mb`,
  `ram_mb`). The fixed part left after crediting resident growth is
  `ram_fixed_mb`. On a shortfall before a batch the worker subtracts that
  part from both the booking and spendable host RAM, then scales the
  budget by the remaining fraction, rounding down to at least one unit.
  Spendable is what is free above the reserve, or an eighth of all that is
  free if that is more.
  If the worker trimmed its heap between windows, its live check includes
  the drop in resident memory as a fixed cost. Even a fully covered host
  booking (`ram_mb` zero) carries the reserve for this check.
  The ledger recomputes the ceiling at every grant from the host's free
  RAM read at that moment (a cheap read, unlike a GPU driver query; skipped
  while a probe is in flight or backing off after a failure), so RAM another
  process takes shrinks the very next grant.
- **Cold start.** While the cost is unknown for this (model, GPU), a
  replica's first window after load is a single item, measured before any
  larger batch runs: the dispatcher puts one request in the window, the grant
  caps each batch at one item whatever the cost unit, and nothing is booked.
  The item cap only limits the batch. To the GPU side an item-capped window
  is a window of that size, as a queue-sized one is: it feeds the fit, the
  throughput ring (the first window is warm-up, as always) and the anchor.
  A fit borrowed from a profile is kept while all of fewer than five local
  sizes lie below the profile's anchor, so the startup cost of one-item
  windows is not extrapolated across a wide GPU opening.
  So a cold load without a profile grows from the single item, each size at
  most twice the largest run and each kept only while it measures faster
  (1, 2, 2, 4, 8, …), which is where a model whose rate stops rising early
  stops: a tagger bound by CPU preprocessing stays at 4 units, where
  starting at its seed of 64 it doubled to the edge of a 16 GB card.
  And beside another process that leaves 2 GB of a card, the sizes run
  give the fit before a batch could pass the room. The single-item window
  is one batch deep; any other capped window holds at most
  `WINDOW_DEPTH_MULTIPLIER` batches of the cap, whatever the unit budget
  (under a stored working size it would otherwise run hundreds of two-item
  batches).
  What that item keeps is start-up and gives no RAM sample, so the cost stays
  unknown, and further windows stay item-capped with the cap doubling after
  each window whose batch filled it: 2, 4, …; a short window leaves it.
  They book nothing until a
  batch larger than the first grows RAM, then book at that one-size estimate
  until a second size gives the slope, when capping ends. So a one-size
  estimate that is wrong for costlier inputs costs at most one capped batch.
  A reload with a known cost books from it at once, including after a
  restart with matching local measurements. The first grant also books
  start-up memory. For that window, the fitted variable cost must fit
  with 15% extra room above the reserve, subject to the one-unit floor.
  This limits the batch size without inflating the recorded cost or the
  actual booking. Another worker can still use the extra room.
  Of what that batch keeps, up to
  the start-up measured before joins its load level. The cap never ends by
  count; it ends once a filled doubling would hold a `seed_units` batch (in
  items, from the largest units per item run so far), where the unit budget
  bounds the batch as for any replica. A model only ever sent single items
  stays capped, which changes nothing: its windows are one-item windows.
  No window runs unbooked beyond twice the largest batch
  already run, and never beyond one seed batch before a seed batch has
  run. Text batches can use no measurable host RAM (seen as 0 to 12 KiB a
  batch), so a price may never come: the batch then keeps growing on the
  gain rule, a doubling at a time, and nothing is booked. A request
  of several items still runs whole in its window, at the cap per batch; for
  a count-priced model the cap is the unit budget too.
- **What a capped window changes.** The grant reads `squeezed` for the
  dispatcher and `/health` reports `ram_ceiling_binding`. The window feeds
  no throughput sample, counts toward neither `max_units_measured_here` nor
  a trial of a larger size, and records no negative. Its
  batches still feed the GPU fit and the anchor, since they ran clean. Below
  the ceiling nothing differs; at it, growth stops as at the edge of a full
  card and resumes from the same working size when RAM frees up. The item
  cap of a cold start is not this ceiling: `ram_ceiling_binding` is set only
  when the RAM ceiling itself is below the batch the GPU side asked for.
- **Not covered.** CPU-device replicas (RSS is their device memory);
  unified devices (MPS, APUs), whose GPU memory is RAM priced on their own
  row but whose host-side buffers (decode, preprocessing) this ceiling does
  not bound; and workers that report no resident set (no torch, or older
  than the fields). A discrete GPU worker keeps freed host buffers for its next
  batch while requests keep arriving. It returns that memory (glibc
  `malloc_trim`, with the arena count capped at 4) after its first batch
  since load, so the start-up added to the load level excludes freed pages.
  After that it trims only between windows, meaning after a failed predict,
  on a `trim` request, or after 1 s without a request. It does not trim
  inside a window, because the grant already counted that memory as held by
  the worker. Between busy windows its resident set can stay near the batch
  peak. That reads as resident growth, which the replica reuses for its next
  batch and no one else may book, and the next grant books only the RAM
  beyond it. A trim can race that reading, so the worker subtracts the drop
  in resident memory from available RAM when checking the next window.
  This can reduce the batch if the orchestrator already saw the trim.
  The worker keeps glibc's dynamic mmap threshold, so a batch after a larger one can peak
  higher than it would alone: its RAM samples over-read on a shrinking ramp.

## Dispatcher windows and the batch cap

The dispatcher's current effective-cap rule (max over the explicit
`max_batch` values in the window; else registry `default_batch_size`;
else server default) existed to reconcile "inferio doesn't know what is
safe" with heterogeneously-capped requests. Grant-based admission removes
that job, so the rule is **deleted, not adapted** — its OOM-recovery
rationale is obsolete once safety lives in the ledger.

Under auto:

- **Window size comes from the orchestrator's fitted model**, like the
  grant: a few GPU batches' worth of units (≈2–4× the current admitted
  batch estimate; seed-derived before calibration), additionally bounded
  by payload bytes (the transport frame limit — `MAX_FRAME_BYTES`, 2 GiB —
  is the hard wall). Windows
  deep enough to hold several batches are what give bucketing material
  and amortize the request/response round trip; the *bound* is what keeps
  work divisible across replicas (an unbounded drain would hand the whole
  queue to the first free replica) and keeps the failure blast radius
  small (a window is the unit of fallback and of fatal-error loss). There
  is no time bound anywhere: `predict` keeps its no-deadline semantics.
  A window the byte wall closes short of the admitted size is **full, not
  starved**: it still records `max_units_measured_here`, which the
  calibration store receives — otherwise a model whose items exceed the byte
  budget on their own (whole audio tracks, RAW scans) would persist nothing
  — while it is no window at its budget for the gain rule, because the wall
  bounds the next window just as hard.
- **Window estimates include the largest input.** At enqueue the dispatcher
  reads image headers, estimates tokens from bytes and uses a fixed allowance
  for audio. The worker can raise a token estimate to the impl's processed
  length (`processed_tokens`), never lower it. The dispatcher sums the
  estimates to size the window, including for `max-times-count` where
  the worker has yet to form batches. The worker packs up to its unit
  budget but runs an oversized input by itself. Price the reservation at
  the larger of that budget and the largest input, within the device share
  and the host RAM ceiling. With a token cap, allow one token per byte
  plus prompt and rounding for that single input, up to the cap. This
  protects peers without changing the packing target for smaller inputs. A single input can still exceed
  the available memory or cost more than estimated.
- **The user cap travels per request.** Windows are partitioned by cap
  value — capped jobs are the exception under auto, so mixed-cap queues
  are rare and the partition costs nothing — and the worker enforces the
  cap at pack time as an **item-count constraint**, never converted to
  units. A capped window is *also* bounded in items, at the same batch
  depth the unit budget uses: the cap makes the worker's batches small
  regardless of the budget, so an unbounded capped window would become
  thousands of one-item batches — one measurement and one driver query
  each, overflowing the telemetry ring and deferring the grant's
  re-evaluation for minutes.

### The unpriced path

`none`-class models and workers for which the orchestrator cannot identify
a device budget receive no grant. The dispatcher limits each frame to the
effective positive user maximum, when present. Without a maximum, it uses
the model's `default_batch_size` or the server's `default_max_batch`.
This applies to both merged windows and oversized individual requests.
For example, after a stock scheduled limit of 64 is cleared, the first
unattended run can inherit a group maximum of 128 and send more than 64
items even on an unpriced host. The worker does no grant-based packing.
The implementation's own retry logic can still halve batches after an
allocation failure.

One `none`-class engine is visible to the ledger all the same. A CTranslate2
worker (faster-whisper) that reports a verified own-process CUDA footprint
(`base_method = "nvml_process"`) is registered as a resident only: its
footprint is charged on that GPU, so neighbours' grants see it, and it still
gets no grant and no batch size.

A worker without a grant settles no window, so deflation cannot stop it
from crashing on every item. The manager counts its deaths during predicts
per model and device instead. At three in a row it pauses that model's
reloads for the load-failure cooldown ceiling. A completed window without
an OOM on that device clears the count (protocol doc, "Lifecycle and
timeouts").

### The window settle

The dispatcher forms a window out of whatever is queued at the instant a
replica frees — and a replica frees when the replies go out, *before* a
closed-loop caller has released its permits and re-submitted. A caller of
depth `C` therefore leaves `C - W_k` queued behind window `W_k`, so
`W_{k+1} = C - W_k`: an involution, every value on a period-2 orbit and none
of them attracting. The largest window the system can form is `C - W_min`
rather than `C`, the mean is `C/2`, and half of all windows are the small
phase — which also halves the rate at which the ramp advances.

The fix is to wait, briefly and conditionally, for the refills the window
that just completed will provoke. The wait ends on the first of: the queue
reaching the unit budget, a quiet gap of 2 ms with no arrival, or 20 ms past
the moment the last window finished. A refill is a caller task already parked
on its unit semaphore with its bytes loaded, so its latency is a wake, a
multipart build and a send — sub-millisecond on a loopback self-call, one RTT
more from a gateway elsewhere; 2 ms covers that with margin. The 20 ms bound
is under 1 % of the seconds-long windows this applies to, and it bounds the
case a quiet gap alone does not: a caller trickling arrivals every 1 ms
forever.

This is not the batching timer the dispatcher section forbids. It never
applies to an idle model (it is armed only by a window that just completed),
never applies on the unpriced path (there is no unit budget to fall short
of), never applies when the queue already fills the window, and it ends as
soon as arrivals stop.

### The in-flight items figure

Core must not learn about VRAM, so the one number that crosses the boundary
is an item count: the window's unit target projected through the most recent
window's items-per-unit ratio (a seed ratio before the first window), times a
slack of 2, and bounded by the payload-byte wall converted through the same
window's bytes-per-item. The slack of 2 is the smallest value that lets the
next window be formed out of requests queued while the current one runs: at
exactly one window's worth in flight the queue is empty the instant a window
forms, so consecutive windows can never merge. The byte bound is applied
without the slack, because past the byte wall no amount of extra in-flight
work can make a window bigger.

When the ledger squeezes a grant, the figure and the next window's unit bound
both follow the **granted** budget's own window depth rather than the
anchor-derived target: publishing the target anyway asks the caller to keep
feeding windows sized for memory the GPU does not have, and the window then
runs for as long as it takes to chew through them at the squeezed batch size,
with no grant, no high-water sample and no re-pricing in between. Both
callers are needed: core clamps what it is told to a floor of 64 items, so
under a hard squeeze the window bound — which has no floor — is the only
thing keeping a window from running blind. The clamp is always applied to the
anchor-derived target and the grant in hand, never to a bound that already
carries an earlier window's clamp, so an unsqueezed grant restores the figure
on the very next window.

Both the clamp and the figure are **per replica**: replicas sit on different
GPUs, so the grant one of them was squeezed to says nothing about another's
headroom, and each replica's next window is bounded by the grant that replica
itself last took. The published figure is the **sum** of the replicas' own
figures — every replica can hold a window, and a caller keeping only one
window's worth in flight would leave the rest idle.

`queue_bound_windows` on `/health` counts the priced windows formed short of
the unit budget the ledger allowed. It is what separates "this model is
memory-bound" from "this model is starved": a ramp that is not advancing
while this counter climbs will not move for any amount of freed VRAM.

### Replicas, deaths and the OOM fallback

The dispatcher owns the model's replicas and serves them from one shared
queue; free replicas sit in a pool and each in-flight window is a task that
returns its replica when it completes. Completion order across replicas may
differ, which is harmless because every request replies through its own oneshot.

The queue is in order of arrival, with one exception: a request without
`remaining_items`, which only jobs send, is a person waiting, usually for a
search. It passes the waiting requests of a job and runs in a window without
them. After such a window the job gets the next one, so it always moves on.

A search still has to wait for the window in progress. When the batches of a
model are slow, a window therefore holds fewer than three of them: as many as
run within about two seconds at the pace of the last window, but at least one.
For five minutes after a search it runs for about one second, with less than a
batch if need be, and such a job tries no larger batch.
A window cut this way with a request left waiting counts as a full one
(`WindowUnits::next`), though whole requests seldom fill its batch exactly.

A fatal failure retires the replica set. The dispatcher lets healthy
windows finish within `unload_grace` and keeps their results. When the
initial failure suggests an OS memory kill it releases the other workers
immediately. It reports the deaths under the generation guard and hands
back inputs left in the queue or still awaiting individual fallback.
The manager retries those requests on a fresh set, subject to cooldowns
and a limit of three internal reloads. Dropped callers are skipped.
Explicit unload and shutdown leave queued requests unattempted.

The dispatcher distinguishes an ordinary exit (`WorkerCrashed`) from
a possible memory kill or native crash (`WorkerDied`). An idle worker found dead by
the sweep has no window to settle. Cancellation and a torn-down stream
without a pending worker request settle as `Aborted`.

When a merged window fails with a per-request error the requests are retried
individually inside the same reservation, but if the failure was an
out-of-memory condition the retries carry a **halved** unit budget: the same
grant would let the worker's packer rebuild the batch size that just failed.
The MB reservation is untouched, since this window's reservation covers the
retries either way. Classifying that out-of-memory reads only the failure's
own message and traceback, never the worker's stderr tail: the tail is a ring
of whatever the worker logged over its recent life, including an
out-of-memory it caught, halved and recovered from requests ago, and letting
a stale line flip an unrelated failure into a negative sample would deflate
the model and halve its grants over a batch that never failed.

## Grant sizing and packing

Orchestrator, per GPU, when dispatching a window:

```
growth(w)    = max(0, reserved(w) − reserved_at_load(w))
footprint(w) = base(w) + growth(w)      # driver currency, ≥ base
charge(w)    = footprint(w) + max(0, Σ grants(w) − growth(w))
external  = max(0, total − free − Σ footprint(our workers))
limit     = min(partition − reserve(partition), # explicit cap only
                total − external − reserve(total))
headroom  = limit − Σ charge(residents) − Σ load_reservations  # may go negative
room(w)   = headroom + max(0, growth(w) − Σ grants(w))  # w's own pool is free
price(u)  = pool margin × (max(0, intercept) + slope × u)
grant     = min(min(headroom share of w + own pool of w, room(w)),
                price(batch size),
                price(shape_ceiling_units),
                priced content of the window itself)
```

The batch size is the working size, or the size a trial runs next ("Batch
size: growing only on a measured gain"), under the ratchet. Its term is
written on the MB side here and enforced on the **unit** side in the
implementation (`admitted_units`): post-fit the two are the same constraint,
since a grant's MB figure is `price(units)`, and the unit-side form needs no
fit to be in force. The `shape_ceiling_units` term is the same shape and is
enforced in the same place ("Shape ceiling: the third brake"): the size the
impl's own kernels have said they cannot execute at this corpus's shapes.

- **The ledger runs in one currency: driver MB.** A worker's charge is
  its `footprint` — process-level `base` (context + workspaces +
  weights) plus allocator pool growth since load. Charging allocator
  `reserved` alone would misclassify each resident's ~0.5 GB context and
  workspaces as *external* (margin-inflated) while `base` counts them
  again — a systematic double-count worth 1.5–2 GB across a few
  residents; charging `base` alone would hand a resident's retained pool
  out again to neighbours — releasing a grant returns nothing physically
  until `empty_cache()` — who then hit the defensive clamp forever.
  `footprint ≥ base` by construction: residency changes who has already
  paid the base, not whether it counts. Where NVML per-process works the
  orchestrator may substitute the exact per-PID figure (the same tier
  machinery as base measurement); `base + pool growth` is the WDDM-safe
  approximation.
- **A grant is dual-denominated**: an MB reservation (the ledger
  currency) and a unit budget (the packing currency). Post-fit the unit
  budget derives from the MB side via the price (the largest batch whose
  `price` the share covers); pre-fit there is no
  slope, so the unit budget is the ramp value (`seed_units × 2^k`) and
  the MB side starts at the contention share. A known size can reserve less
  even before a fit exists ("A pre-fit reservation beside other replicas",
  below).
  Without this the ramp is unit-shaped, the ledger is MB-shaped, and the
  conversion is undefined exactly when it is needed most.
- **A grant and the pool it grows are the same memory, charged once.** Post-fit
  a grant's MB figure is the envelope over `reserved_at_load` the window may
  reach — exactly what the footprint's growth term already counts once the pool
  has grown into it. Summing footprints and grants GPU-wide would double-charge
  every busy resident's working set: on a 6 GB card a model with a 2.4 GB working
  set would be charged 4.8 GB over its base, which declares the GPU full,
  collapses that model's own next share to the contention floor, and never
  recovers. One window is in flight per replica, so the honest charge is per
  replica: `footprint + max(0, Σ grants − pool growth)`.
- **A requester's share is credited its own pool.** The same netting read from
  the requester's side: a grant it can spend inside the pool it already holds
  adds nothing to its charge, so the room it has is `limit − Σ charge(others) −
  its own base and grants` — its headroom taken **before** the floor at zero,
  plus its own free pool. Without the credit a sole resident whose footprint had
  passed the limit priced every later window at `mb = 0` against memory it was
  itself holding (measured on an Ampere card under a hog: footprint 22 298
  against limit 22 126, 2 613 of 2 615 grants blind). A neighbour's pool is
  never credited — it is not this
  requester's to spend — and in a split the credit is added after the division,
  so no neighbour's slice is sized out of it. When even the base no longer fits,
  the room is zero and the grant is blind — and a blind grant admits **one
  item**, never the seed batch the ramp would hand out unpriced, which is where
  the post-fit side already lands at that share. That is the external squeeze
  the idle-resident trim and the worker's release rule exist for; a **one-item
  window given less room than one item costs** — the pricing slope, or pre-fit
  `max(256 MiB, base / 8)` — that runs out of memory `CLEAN_WINDOWS_TO_RESTORE`
  windows running is no longer a squeeze to wait out, and the replica is failed
  with its base and the card's room in the reason rather than handed the next
  item (measured on Windows: 1 124 failed items, 0 completed, 5 018
  out-of-memory lines). The comparand is the room, never a price of zero: once
  the model is resident its footprint is *ours*, `external` falls, and the card
  reports a nominal few hundred MiB of share — 292 MiB against a base of 31 150
  on the 5090, where all 8 002 out-of-memory lines were priced windows. A
  one-item out-of-memory with room to spare stays the backstop's ordinary
  business. When a neighbour's reservation or retained pool may be what was
  missing (other windows ran beside the failed one, or its room plus its
  peers' charges would hold one item), the count runs to twice that before
  the replica is failed. When the worker announced a
  single-item attempt, that item's own price is the one-item cost. Where the
  driver spills instead of failing (WDDM's sysmem fallback), a one-unit
  window whose batch spilled ran, slowly, and counts as no failure. Unpriced
  (`none`) models have no admission, are outside this rule and still run,
  with the grantless path's release and spill
  handling ("Windows display driver: the pool outgrows the card").

  **The pre-fit price of one item.** With no slope there is no measured
  price for one item, and both obvious stand-ins fail. The whole base
  is too high: the test becomes `room < base`, which condemns a replica with
  tens of GB free. The flat `SEED_BATCH_FLOOR_MB` (256 MiB) alone is
  too low for a large model: in the 5090 case above, one-item windows with a
  few hundred MiB of room, above 256 MiB, against a base of about 31 GB all
  ran out of memory, and none of them counted toward condemnation. The
  price is therefore the larger of 256 MiB and an eighth of the base
  (`PRE_FIT_ONE_UNIT_BASE_DIVISOR = 8`).
- **Grants are reservations, not estimates.** Two replicas cannot claim
  the same headroom, so the concurrent-ramp race is structurally
  impossible rather than probabilistically mitigated. A grant is released
  when its response frame lands; a dying worker's grants are released
  with its aborted windows under the existing generation guard. A *hung*
  worker (stuck CUDA call) holds its grant indefinitely — deliberate:
  `predict` has no deadline by standing policy, the memory genuinely is
  unavailable, and the contention floors keep neighbours running at
  seed-batch throughput until the operator intervenes (drain + restart,
  the existing stuck-CUDA recovery).
- **A load in progress is a reservation too.** Loads are serialized by
  the manager's load lock, but dispatch is concurrent with loading:
  without a charge, windows granted during a multi-second load collide
  with the incoming weights. From load-start the ledger holds a
  `load_reservation` at the *expected* base (local profile → shipped
  profile → conservative constant, clamped to the GPU's current headroom
  so a reservation cannot push the ledger past its limit), released when
  the load response lands and the measured base is charged. This is
  also item 8's trigger arriving early: expected base exceeding headroom
  is the evict-before-load signal. That signal needs a *measured* GPU, so
  the load path first probes the host for the GPU's free memory when its
  reading is missing or stale — the staleness refresh only runs from a
  grant request, which needs a resident worker, and a GPU that has never
  had one would otherwise be priced as empty however full it is.
  On a discrete GPU a load larger than the free room is attempted: other
  programs may give memory back, and a load that fails arms the load-failure
  cooldown. Where the device's memory is host RAM (CPU, Mac, APU) such a load
  could take the machine down, so a **known** base over the machine's
  capacity is refused before a worker starts, with the same cooldown: this
  run's measurement, else an unambiguous profile row, never the conservative
  constant.
  A replica the ledger itself failed (three one-item failures or deaths, see
  above) is not loaded on that card again for the load cooldown's ceiling,
  five minutes by default. After a device out-of-memory the refusal is only
  2 s, as other programs may give the memory back soon. Each further one is
  twice as long, until five minutes pass without any. A job waits out pauses
  of up to 30 s, three for one input. The refusal always expires:
  other programs may have caused the failures, and no batch can run to prove
  otherwise while loads are refused. The model's load cooldown is set to the
  same time.
  One wrinkle: `dtype` is in the profile key, but dtype negotiation
  (Package 1) resolves *during* the load — on the first-ever load of a
  model on a GPU the orchestrator cannot know which dtype's profile to
  consult, and guessing fp16 when negotiation lands on fp32
  under-reserves ~2× for exactly the seconds the reservation exists to
  protect. When the negotiated dtype is unknown, reserve at the most
  conservative plausible dtype's base (fp32 profile if present, else the
  constant); the load response reports the actual dtype, and the
  orchestrator remembers the negotiated outcome per (model, GPU) for
  subsequent loads. Two distinct states share the word: "dtype not yet
  known" is the absent query (`None`, matches every profile, takes the
  conservative maximum), while the literal key value `"unstated"` is a
  worker's report that it neither selected a dtype nor could infer one
  from its weights; it matches only itself. (Once spelled `"unknown"`: a
  key component that reads as a failure invites a consumer to treat it as
  one, and the two states above are exactly what must not be confused. The
  rename moves the key, so rows written under the old spelling stop
  matching and are re-measured — deliberate, and cheap, because nothing had
  been released under the old sentinel.)
- **External usage is derived, not margin-guessed, for our own
  processes.** Every worker reports `memory_reserved` per response (and
  `reserved_at_load` once, on the load response), so the orchestrator
  computes footprints and the margin multiplier applies only to
  genuinely external usage — sibling workers, contexts and workspaces
  included, are never margin-inflated. **The subtrahend is the pool, on
  every allocator.** A `cudaMalloc`'d pool is device memory NVML's free
  reading has already lost, and a Metal pool is wired host pages a
  unified device's free reading has already lost: measured on an M3 Max
  (2026-09-07), 24 GiB of MPS tensors moved `hw.memsize − available` by
  24 791 MiB, and freeing them into the pool moved it back by **nothing**
  — `available` held at 94 891 MiB while `current_allocated` fell
  24 576 → 12 288 → 0. Netting live bytes instead is what booked our own
  cache to the hog: a cold ramp over-read `external_mb` by 4 940 MiB,
  exactly its own pool. A measured collapse under a hog (40 544 →
  25 598 → 8 412 → 0 under a flat 89 600 MiB hog, then a 108 586 MiB
  grant that OOM'd) was a **stale high-water** `reserved_mb`, not the
  currency: the pool charged has to be the pool the worker holds now
  (`reserved_after_mb`, below). `external` is clamped at ≥ 0:
  `free` and the per-worker samples come from different moments, and
  sampling skew must never manufacture phantom headroom. Where a full GPU
  spills to system RAM, the part of our pool off the card is in Σ footprint
  but not in `total − free`, so `external` reads too low (0 once the spill
  exceeds other processes' use). The driver spills only when the card is
  full, so on a spilling GPU, while free reads below `DEFAULT_RESERVE_CAP_MB`
  (1 GiB) or after a departure credit, `external` is at least its value at
  the last pool refresh that was neither. When a replica leaves the GPU its
  footprint is credited back to the freshest free
  reading as it drops out of the sum — nothing samples a GPU *because*
  a worker left, so without the credit the departed replica's whole
  footprint would be reattributed to `external` and margin-inflated
  against the next model to load — and the adjusted reading is flagged
  for a live re-read on the next grant. Samples arrive
  only while a worker is answering, so after a long idle gap the first
  window prices `external` from a stale sample; the shrink clamp makes that
  safe, and the orchestrator refreshes via NVML (the Package-1 probe
  machinery) when the freshest sample exceeds an age threshold — a
  single coherent snapshot (total/free/per-process in one read),
  preferred over stitched per-frame samples whenever it is fresh. In
  scope for v1, since the probe machinery already exists; an accuracy
  measure, not a safety requirement.
- **Free memory is reported per batch, not per window.** Samples arriving
  only on response frames made `external` a window-boundary quantity:
  measured, 0 host probes in 2.5 h, a freshest
  reading ageing to 166.9 s, a +30 GB external step taking 31.5 s to reach
  `/health`, and a 53 GB ten-second spike moving it by 2 MiB. The worker's
  defensive clamp already reads live free memory before **every** batch, so it
  reports that reading on the measurement (`free_mb`/`free_source`), and the
  orchestrator folds each one into the GPU under the same source-precedence,
  departed-worker-credit and currency rules a memory sample obeys. Within one
  response the readings apply in measurement order and the response-level
  sample last, matching the order the worker took them. `external_mb` then
  refreshes at response cadence rather than at the staleness timer, and a
  window that OOMed contributes its readings too — the reading describes the
  GPU, not the outcome.
- **Our own pool is reported per batch too, for the same reason.** The
  change above gave `free` — the device-wide half of
  `external = total − free − Σ footprint(w)`
  — a per-batch cadence, and left the per-worker half at its old one: a
  resident's pool figure moves only at load, at its own window settle and on
  trim. Netting the two is then a category error whenever a replica is
  *inside* a window: it is spending its grant while a neighbour's replies keep
  `free` current, so its growth is subtracted from `free` but not added to
  `Σ footprint`, and lands in `external` as another process's memory. `limit`
  collapses, `headroom` pins at 0, admission stalls, and the same MB is
  charged twice — once as external, once as the replica's own charge — which
  is what breaches the ledger invariant. A 4 h soak measured it as the
  cause of 90.9 % of the external-usage breaches (median shortfall 52 GB,
  `headroom` at 0 for 23.8 % of busy samples, 0 breaches whenever no grant was
  outstanding); no grant was ever unsafe, the fault is under-admission and a
  wrong `/health` figure. So the worker now emits a memory sample after each
  GPU batch on a mid-request `memory` frame (docs/inferio-worker-protocol.md,
  "Per-batch memory frames") and the ledger folds every resident's freshest
  sample in before it computes `external`, freshness-guarded exactly as the
  trim path is. Every in-flight resident's pool is then at most one batch old.
  Within a single response the same rule applies without any frame: each
  batch's `peak_reserved_mb` advances that replica's pool figure beside its
  own `free_mb`, so a reply that carried measurements but no response-level
  sample is coherent too. Two cases remain out of reach by construction — the
  first batch of a window, which has reported nothing yet, and an ungranted
  `predict`, which has no batch boundaries — and both are bounded by a single
  batch's growth rather than by a whole grant. Measured on a 45-minute soak
  segment against its own comparand: the external-usage breaches fall 6.5×
  (15.78 % → 2.41 %) and the invariant breaches 3.0× (6.87 % → 2.26 %), the p95
  footprint shortfall 160× (39 568 → 248 MiB), and `external_mb` is inside the
  allowance for 95.2 % of grant-in-flight samples against 66.3 % before, with
  grant sizes, throughput and wall times unchanged. The residual is the
  predicted one: the median time from the most recent grant to a remaining
  breach is 2.4 s in both legs — the start of a window, before its first
  frame.
- **A frame is applied when it arrives, not when the window settles.** The
  frame's **free reading** moves the GPU's `external` figure — and so the limit
  and headroom the next grant is priced against — at every point the ledger
  takes its lock to price or report memory, ahead of the staleness clock that
  decides whether to spend a host driver query on a number a resident already
  reported. Its **pool figure** (`reserved_mb`) rides in beside it,
  freshness-guarded, since netting a new free reading against an old pool
  figure is the defect above. What stays at the settle is everything the *fit*
  consumes: a batch's `units`, its `peak_reserved`/`peak_allocated` deltas, the
  throughput ring, the ratchet anchor and the clamp and out-of-memory verdicts.
  The fit needs a settled window's peak and a frame states neither — it moves
  no measurement watermark and contributes no sample. Without frames the step
  latency of an external change was measured bounded by the whole window in
  flight; it is now bounded by one batch of it.
- **Contention policy** when several models are hungry at once: demand
  first (queue depth; an idle model consumes no new grants, though it
  holds its pool until trimmed — see Reactive shrink), then split by
  calibrated appetite `price(knee_units)` — implemented as `price(min(ratchet
  anchor, knee, the units the limit affords))`, the same unit-side equivalence
  as the grant term above, so neither a knee-capped worker nor one holding a
  bigger card's seeded anchor can claim a share of the GPU sized for a batch
  it will never be admitted for — falling back to `base`
  weighting before calibration, with a floor of one seed batch per worker
  so nothing starves to zero. When even the floors oversubscribe
  headroom they shrink pro-rata — grants are reservations and the ledger
  invariant is never violated — bottoming out at the one-item minimum at
  pack time.

  **A pre-fit reservation beside other replicas.** The split above only
  sees replicas that are asking at the same instant. Post-fit that is enough:
  a lone requester reserves `price(units)` and leaves the rest. Before we
  priced repeated sizes, a lone requester reserved the whole headroom
  and the next replica to ask — idle a moment earlier, in a window, or still
  loading — got `mb = 0` and one unit until that window settled (measured on
  a 16 GiB card: the first model's 5.3 s first window held all 15 333 MiB
  and the second ran three one-unit windows beside it; on the CPU device a
  pre-fit grant booked 161 769 MiB of RAM). So pre-fit, with `n > 1`:

  ```text
  price(u) = pool margin × max(δ(U) + (u − U) × per_unit, δ(s) for measured s ≤ u)   # u ≥ U
           = pool margin × max(the same, δ(U) × u / U)                              # u < U
             # U: the largest batch measured on this device; nothing measured: U = 0, δ = 0
  per_unit = SEED_BUDGET_MB / seed_units                 # none or one size measured
           = max(0, (δ(U) − δ(U')) / (U − U'))           # U': the next largest size
  share = min(headroom, max(floor, price(units) − held, min(split, headroom / n)))
  grant = min(room, share + pool)
  if share + held < price(units) and another replica holds a reservation on the device:
      units = the largest u with price(u) ≤ share + held, at least 1
  ```

  After all size cuts, cap the reservation at the measured price for an
  exact repeat of the largest size, or for a smaller size once two sizes
  establish a rise. Subtract resident growth already in use on the CPU.
  This applies to lone replicas as well. Larger unmeasured steps keep the
  full share. On Metal, a fast batch can finish between allocator samples.
  The driver pool still counts against room. A sampled peak at or below
  the load baseline contributes no cost point or confirmation. Ignore old
  fits containing those zero samples and keep the positive observations.

  `split` is the share of the paragraph above (the whole headroom when nobody
  else is asking), `pool` the requester's own free pool, `held` that pool or,
  on the CPU device, the growth of its resident set (memory it keeps and is
  already charged for; a grant there is new memory only), `units` the ramp
  value, under any cap memory pressure or a death left, or the window's
  content if that is less, `δ(s)` the allocated memory
  a batch of `s` units measured on this device, and `n` counts every replica
  whose memory comes out of this device's room, the requester included: its
  residents, the loads in flight on it, on the CPU device the GPU replicas
  that book host RAM there, and on a Mac the residents and loads of the
  device that shares its RAM. The ledger cannot know who is about to ask, so
  a loaded replica counts whether it is idle or in a window. `n = 1` is the
  old rule, unchanged.

  - *At most an equal part.* The first to ask leaves room for the others.
    The parts are equal because pre-fit nothing is known about a batch's
    cost and the base is no measure of it. They are cut from the headroom
    each requester sees, so they are not complementary (of two replicas the
    first reserves a half, the second a quarter); what is left unreserved is
    what a fitted neighbour grows into.
  - *At least the batch's price.* With the neighbours no longer held at one
    unit, `n` unpriced batches run at once, and a fit needs three batch
    sizes, so a cold replica runs at least three pre-fit windows: seed, 2×,
    4×. The first has no measurement, so it is priced at what the seed was
    sized for: `SEED_BUDGET_MB` (2048 MiB) of allocated memory per seed
    batch (docs/model-cost-measurement.md, "Choose `seed_units`"), times the
    pool margin. That is a design budget, exact only for an id whose
    `seed_units` was measured. Once a batch has measured growth, the price
    starts from the largest batch measured and adds, for each unit more,
    the design cost of a unit while one size is measured, and the rise
    between the two largest sizes once two are. It does not scale the whole
    batch: memory a first batch takes once (weights it materialises,
    libraries it loads, a workspace it keeps) would then be charged again
    for every unit — a replica whose first item kept 8900 MiB priced a
    second item at 11 238 MiB, and one item was all it ever ran beside a
    busy neighbour. When the rise is zero or negative, a batch larger than
    the largest measured one adds the design cost per unit instead, since
    a flat pair says nothing about growth. The ramp admits at most twice
    the largest batch run, which bounds how far that reaches. A batch smaller than the largest measured
    one is priced at least at its proportion of that batch, so it is never
    free; a batch is never priced under a batch of at most its size that
    was measured; a batch that measured no growth is no price; and a batch
    that a smaller, later one undercut per unit is dropped from the
    growth estimate. The larger batch may have paid a one-time startup
    cost. A CPU batch repeating that exact size can still reserve its
    measured high-water mark with the usual margin and resident credit,
    leaving the rest of the RAM available to other workers. If that later
    batch was only unusually cheap, the next larger
    batch is under-priced for one window, by the pool margin times what the
    cheap batch undershot its usual cost by, plus, for a model over its
    design cost, the margin times the units added times that excess; its
    own measurement then corrects it. The grant is raised to the price,
    counting what the
    replica already holds, since the batch reuses its pool and the memory it
    kept is charged to it already.
  - *The batch is cut to what the grant covers* when the headroom cannot
    supply the price on Metal, when another replica holds a reservation
    on the same device or shared RAM, or when two sizes have measured
    the price here. A GPU replica's host RAM booking counts as a
    reservation. An unpriced one-unit window does not.
    Metal applies the cut from the first batch because the driver pool
    competes directly with applications for system RAM. Elsewhere, with
    fewer than two sizes measured and no competing reservation, a replica
    can still try its full target. Otherwise an overly cautious design
    price could hold it at one unit indefinitely. A cut window is squeezed
    and the dispatcher sizes it to the cut budget. One unit remains the
    floor even on a zero-byte grant.
  - *A cut batch varies its size until three are measured.* A cut size
    depends only on the headroom and the pools, which do not move while the
    replicas stay busy, so the same size would run in every window and the
    fit would never get its three. While fewer are measured, a batch cut to
    a size already measured runs the largest smaller size not measured yet
    (8, then 7, then 6). Where every size up to the cut is measured it
    stays as it is: no batch runs outside its reservation. So a replica
    that has measured a single unit, whose first item kept gigabytes, and
    whose neighbour fills the device, stays at one unit until that
    neighbour goes idle or leaves it the design price of a second unit.

  At the design price throughout, two cold models on an 8 GiB card (3817
  MiB of headroom) ran 8 and 3 units in every window, never fitted, and —
  when they cost a tenth of the design, the usual case for an id on its
  group's default seed — used about 350 MiB of the card for good. Priced at
  what they measured they run 8/3, 15/6, 30/12 and both fit at the fourth
  window (the second window's increase is still at the design cost, hence 15
  and not 16). A pair that does cost what its seed was sized for fills that
  card at 8 and 3 units, runs 7/2 and 6/1 for two windows, and is fitted at
  the fourth. On the 16 GiB card of the measured case (seeds 8 and 64) the
  windows are 8 and 64 units, 16 and 128, then 30 and 135 instead of 32 and
  256, and both fit at the fourth.

  One unit can still run when no bytes are left. Once a competing window
  holds a reservation, limit a cold replica's growth to leave idle peers
  on that device room for one seed-priced unit apiece, up to their equal
  share, allowing for their reusable pools. In the 16 GB CPU simulation
  four cold replicas with 6500 MiB of headroom run 8, 8, 3 and 1 units.
  The first round leaves 100 MiB free. It previously ran 8, 8, 4 and 1,
  which exceeded the available room by 220 MiB.

  Actual batches can exceed their initial estimates. The first batch on
  Metal starts at the allocator's margin ceiling. In the 16 GB Mac
  simulation the CPU and GPU jobs stay within room in either launch
  order at a 3.67 pool ratio. That ratio came from an M3 Max running
  WD-ViT at 24 items, with 4,196 MiB of driver pool growth for a
  sampled tensor peak 1,144 MiB above load. The earlier initial margin
  let the pair exceed the reserve by 736 MiB in the first two windows.
  Small tensors can still grow the pool by more than four times their size.

  **Metal growth.** A repeat can reuse the pool it holds. Beyond the
  largest batch with a qualifying pool measurement, allow for new heaps.
  During a WD-ViT restart, 12 items grew the pool by 1,144 MiB but the
  sampler saw anywhere from 193 to 600 MiB of tensor growth. In another
  run adding just one item at 17 grew the pool by another 2,040 MiB.

  For those larger sizes the grant must cover both the usual price and
  a second estimate. Keep the existing pool charged and allow the larger
  of four times the estimated tensor cost per unit and twice the held
  pool per unit of the largest qualifying pool measurement. For tensor
  cost use at least the peak per unit at the largest sampled size.
  This applies before and after the fit. These allowances are estimates.
  The one-item floor and unexpected allocator steps can exceed them.

  After the fit a grant prices the intercept too ("The price covers the
  intercept", below), which holds memory a first batch kept once every
  sample carries it.

  `room` — what the one-item out-of-memory rule and the ramp's
  ample-headroom test read — is not cut. The worker's clamp needs no change:
  it compares live spendable memory with `grant.mb`, and a neighbour spending
  its own reservation (issued out of the headroom left after this one) cannot
  bring free memory below this grant.

  **When a grant counts as squeezed.** Post-fit, a grant is squeezed when its
  share affords fewer units than the window wanted. Pre-fit there is no slope
  to turn MB into units, so the only squeeze the ledger can see is the
  contention floor (`SEED_BATCH_FLOOR_MB`). Being at the floor is not enough:
  an appetite-weighted split on a GPU with plenty of room routinely lifts a
  small claimant's share up to its floor. A pre-fit share is squeezed only
  when it sits at its floor *and* the headroom is smaller than the sum of all
  hungry workers' floors, which is when the floor binds because the GPU is
  full. A one-unit window that cannot pay for its unit, beside a neighbour
  that has reserved more than its pool yet holds, waits in its dispatcher
  task for that neighbour to settle (the same five re-pricings as host RAM)
  and then takes the ordinary one-unit floor: only the worker can tell
  whether that item fits.
- **Fit confidence widens margins automatically**: `residual_mb` (and
  non-local-profile status — any shipped or fallback-matched entry not
  yet locally confirmed, see Lookup) inflate that model's effective
  margin, clamped to a maximum. Both inflations are **additive
  increments** on the configured margin and it is their sum that is
  clamped, never the total: the user's own number survives whatever they
  set it to (including 0.9), and a configured margin of 0 — a headless
  box — still gets the unconfirmed-profile widening rather than
  multiplying it away. Safety never depends on a human reading a
  Desktop label; the future tab's "verified" badge is presentation on
  top of the same number.
- **Growth**: the batch size starts at the seed and grows by doublings
  that each have to measure faster than the size below ("Batch size:
  growing only on a measured gain"), instead of jumping to the predicted
  ceiling. A too-low seed costs a logarithmic number of windows when the
  rate rises, which is why seeds don't need per-GPU tuning. On a device
  large enough (110 GiB unified) memory stops nothing: CLIP was once granted
  2 557 units and 83 111 MiB for throughput that had been flat since 16.
- **Extrapolation ratchet**: growth never ends by handing control to
  extrapolation. Even after the fit converges, a grant's unit budget
  never exceeds ~2× the largest *locally measured* clean high-water
  batch; the measured range extends itself geometrically under real
  load. The fitted model's job is pricing mixed compositions and
  re-evaluating against live free memory — never predicting far beyond
  evidence, which is exactly where nonlinear effects (allocator
  behaviour, attention memory, workspace growth) break linearity, and
  where WDDM gives no clean failure (see Backstop). The ratchet counts
  only local samples. The ratchet anchor **persists**: the local store
  records the largest locally measured clean batch (see Calibration store).
  It is memory evidence only: where a run opens is the stored working size
  (`knee_units`), and a row without one opens at the seed. A persisted
  anchor still enters every window through the defensive clamp against live
  free memory, and deflation state remains runtime-only.
- **Shape ceiling**: a batch size the impl's own kernels have said
  they cannot execute at this corpus's shapes, learned from a
  `clamped.reason = "index_limit"` report. A pure `min` on the unit budget,
  under which no larger size is earned: a window trimmed back to the ceiling
  is no evidence about a bigger batch and never can be. It is not a memory
  condition and never deflates anything, and
  it is runtime-only: it depends on this corpus's padded dims and on the canvas
  the window was priced under, so it travels in no profile and a restart
  re-learns it. See "Shape ceiling: the third brake".

Worker, per batch within its window:

- Pack up to the grant's unit budget (bucketed for `max-times-count`);
  a single item above the packing target runs alone. A token or pixel
  model with a Metal fit also has a per-input limit based on the full
  device room, independent of the packing target and fair share. Reject
  an input above that limit with a transient slot before inference.
  Preserve its neighbours and learn only from executed batches.
  Bucketed packing reorders items; the worker restores input order
  before replying, since the dispatcher splits outputs back per request
  by position.
- **Defensive clamp, shrink-only**: before each batch, check live
  `mem_get_info` and pack smaller if the world moved; never exceed the
  grant. Freshness is therefore per-batch in the shrink direction and
  per-window in the grow direction — staleness can only *under*-size
  (memory freed mid-window is not seen until the next window's grant), a
  throughput nibble bounded by window depth, never a safety issue.
  **The rule**: the clamp scales the budget by what the batch can
  actually spend — live free memory *plus* the pool this worker already
  holds and would reuse without asking the driver
  (`memory.releasable_pool_mb`: `reserved − allocated` on CUDA,
  `driver_allocated − current_allocated` on MPS, and nothing on the RAM
  currency, where a freed page is already in the free reading) — against
  the grant, rounded to nearest so a shortfall under half a unit costs
  no unit. The worker's credit is not the host's: the ledger credits
  `reserved_now − reserved_at_load − grants` (`free_pool_mb`,
  "Contention split" below), the worker credits the pool it holds *now*,
  because those are the bytes this batch can spend in place. It is still
  why the gap exists — a pre-fit grant alone on its device is `headroom +
  the requester's free pool`, so it *exceeds* the device free reading by
  that pool less the reserve whenever the pool is the larger: on a 24 GiB
  card an
  unnetted ratio read an 84 MiB gap on a 23 557 MiB grant as a
  shortfall, and rounding down turned the ramp's 2-unit budget into 1
  for 0.36 %. The budget then never carried more than one unit, the
  ratchet anchor never advanced, and the model stayed trapped at one
  unit for the rest of the job — docTR ran 14.8 items/s against
  25.8–27.9 driven, and twelve ids fitted nothing (measured on a 3090,
  sm_86). Rounding to nearest is the only floor added: a real shortfall
  still shrinks in proportion, down to the one unit a batch can never go
  below.
- **Measurement**: the fit runs orchestrator-side in **allocated**
  currency, regressing `peak_allocated − allocated_at_load` against
  batch units with a **free intercept**: `base` is process-level driver
  currency the allocator never saw, so forcing the fit through it (or
  through zero) would bias the slope low. Admission prices the whole line
  ("The price covers the intercept", below).
  Reserved was the original basis and is
  wrong three ways: the caching allocator
  never returns blocks, so only pool-growing batches carried information
  and a warm steady state fed the fit nothing; the reserved/allocated
  ratio at the largest whole batch runs 1.011 … 1.695 across the 30-model
  sweep, so it multiplied the *slope* by a per-model, per-size factor
  (easyOCR's came out 1.48× too steep); and it depends on allocation
  history, reproducing on none of four re-measured models where
  `peak_allocated` reproduced on 39/39 shared points to ≤ 3 MiB.
  On the **RAM currency** the worker samples live RSS every 20 ms
  (`_RssPeakSampler`). On Linux, when the worker can reset `VmHWM` at
  batch start, it also takes the higher of the sampled peak and that
  batch's high-water mark. The fit subtracts RSS at load end. The
  original lifetime high-water counter included the load transient.
  On CPU, `clip/ViT-B-32_openai` then reported `sample_delta_mb = 0`
  at seven of eight rungs, fitted nothing and left every grant `pre_fit`
  charging the whole device. That measurement change needed no store
  bump because no released build had written `base_method = "rss"` rows.

  RSS includes pages retained from earlier calls. In the original CPU
  test with glibc's dynamic mmap threshold, 16 units immediately after
  32 measured 545 MiB against 289 MiB on the way up (1.88×). Fixing
  both thresholds at 128 KiB held the floor at 678 MiB and reproduced
  every size to within 4 MiB in that test.
  There is a time cost to repeatedly faulting in new pages. In one Linux
  CPU experiment with three threads and six mixed-size docTR pages,
  three calls of two pages at 128 KiB took 21.1 seconds and peaked at
  1,578 MiB RSS. A single call of six with glibc defaults took 16.0
  seconds and peaked at 2,161 MiB. Both used the same weights and input
  with transparent huge pages disabled. Interleaving 48 blocks across
  call sizes, allocator settings and worker instrumentation implicated
  the allocation thresholds in most of the slowdown.

  **CPU worker default on glibc.** `accelerator_env.rs` defaults
  `MALLOC_MMAP_THRESHOLD_` and `MALLOC_TRIM_THRESHOLD_` to 16 MiB
  (16777216 bytes). It preserves each operator override independently.
  Two Linux CPU comparisons held call sizes fixed between settings and
  disabled transparent huge pages. Timings cover prediction and worker
  memory hooks, excluding model load and server scheduling.

  - With three calls of two pages each, docTR took 18.33 s per six pages
    at 16 MiB versus 20.55 s at 128 KiB (10.8% less time). Across three
    fresh processes per setting, the average six-page peak rose by 78 MiB
    and mean RSS between calls rose by 27 MiB.
  - Two fresh OpenCLIP ViT-B-32 processes per setting each ran two
    sweeps from 1 image up to 32 and back to 1, doubling then halving
    batch size. At 16 MiB the 376 measured images took 25.65 s versus
    29.93 s (14.3% less time). Maximum prediction RSS rose by 33 MiB
    and mean RSS between calls by 1.4 MiB. The 16-image price after
    32 differed by at most 2 MiB from the ascent at either setting.
    At 1–4 images the first descent cost up to 19 MiB more than the
    ascent at 16 MiB and up to 17 MiB more at 128 KiB. On the second
    sweep all paired differences were within 1 MiB. The larger setting
    still raised the 32-image peak above load from 109–110 to 142 MiB.

  The ledger charges higher peaks and retained pages to the replica,
  reducing room for other replicas. For a smaller footprint set both
  variables to `131072` before starting the server. Allocator settings
  are absent from the calibration key, so compare settings using separate
  local stores. Other allocators may ignore these variables. In the
  original unmitigated test the fit's free intercept and `residual_mb`
  absorbed much of the over-read, with at most 7% slope error.

  `max_memory_allocated` has no caching hysteresis, so **every** clean
  priced batch is a fit sample, warm pool or not, and the ratchet anchor
  advances on every one — priced in units the per-item ceilings
  (`canvas_pixels`, `max_tokens`) have already clamped, so the sample's
  `units` names what the impl actually put on the GPU and not what the
  caller submitted. The fit is **Theil–Sen** (`robust_fit`), once
  `MIN_FIT_SAMPLES` (3) samples are held: the slope is the median of the
  slopes between every pair of samples with different `units`. From five
  samples on, one bad sample's n − 1 pairs are a minority of the
  n(n − 1)/2, so the median stays among the good slopes however wrong that
  sample is; a least-squares slope would move in proportion to the error.
  At three or four samples one bad sample can still carry the median.
  So on a discrete GPU, until five local sizes are held, a batch beyond the
  largest size is also priced on the rise between the two largest sizes,
  no faster than the larger size's whole cost per unit, whenever that is
  dearer than the fit. Metal keeps its own heap-step line for the same
  range. A stale local fit can also leave a new process unable to measure
  a second size: when the room holds one unit and repeated clean one-unit
  batches measure under a quarter of the stored intercept and of every
  stored sample, the ledger drops that local ring and relearns from one
  unit.
  The intercept is the median of `delta − slope × units`, and `residual_mb`
  is the median absolute residual about that line. The residual and the
  sample count are kept as confidence; the residual is what widens the
  effective margin ("Fit confidence widens margins automatically", above).
- **The price covers the intercept.** The intercept is allocated memory a
  batch costs whatever its size: buffers the first batch creates and keeps,
  or a stage that runs once per batch. It was first left out of the price
  when the fit was still made on the pool (`peak_reserved −
  reserved_at_load`), where the intercept was mostly allocator rounding,
  and the rule was carried over unchanged when the fit moved to allocated
  memory, where it is real: 8–10 MiB for most shipped models, 33 MiB for
  wd-vit on a 16 GB AMD card, 380–390 MiB for the docTR pipelines (8 MiB
  per item). Priced by slope alone, a grant cut to the room was short by
  the intercept times the pool margin, and on a card with no other tenant
  nothing else covers that: the 33 MiB put a 181-unit batch 4 MiB over the
  card. A model with 800 MiB fixed and 82 MiB per unit was granted 26 units
  in a room that holds 16.
  - A negative intercept prices as 0, so a grant is never below
    `slope × units`.
  - The intercept is measured over the level at load, so it counts memory
    the replica keeps after its first batch. On a GPU that memory is in the
    pool the grant is netted against. On the CPU device nothing is netted,
    so there the fixed part is priced only beyond the resident growth the
    replica already holds (taken off before the pool margin).
  - The store holds the intercept as an optional `intercept_mb`, written
    from the fit and absent from older rows. At seeding a local profile's
    sample ring wins over it. A profile with neither, which today includes
    every shipped file, prices by slope alone until this device has fitted
    (three sizes).
  - The fixed part is never below the allocated growth the replica still
    holds live since load, so a profile without an intercept cannot spend
    that memory twice.
  - The worker's clamp gets the fixed part with the grant (`fixed_mb`, and
    before the pool margin `fixed_allocated_mb`, protocol doc "Memory
    grants") and scales only the per-unit part. A discrete GPU grant also
    carries the device reserve (`device_reserve_mb`), which the clamp keeps
    out of the free reading.
- **The pool margin bridges the two currencies.** A grant is denominated
  in what the driver sees, so its MB figure is
  `ceil((max(0, intercept) + slope × units) × margin)`.
  The margin is the reserved/allocated
  ratio **this process** has observed for this (model, GPU), taken from
  the pool-growing batch with the most units in the ring and clamped to
  [1.0, 2.0] on CUDA and ROCm and to [1.0, **4.0**] on MPS — the ceiling
  bounds a figure learned from one batch and so is the allocator's, and
  the initial margin is 4.0 on Metal and 1.25 elsewhere until a
  pool-growing batch allocates at least 64 MiB. That ring holds one entry per distinct
  `units`, like the fit ring and for a sharper reason: small batches read
  a lower ratio, so a steady state regrowing the pool at one small size
  would otherwise evict the largest sample and under-price every later
  grant. The observed ratio is **runtime-only and never
  persisted**, because it is exactly the quantity measured not to
  reproduce across runs — clamped, it is a bounded safety multiplier,
  not a property of the model. One correction to it is kept (below).
  `/health` reports it as `pool_margin`.
  **An out-of-memory window at the room's limit can raise it, and so can one
  that spilled** ("Windows display driver: the pool outgrows the card").
  The ratio is
  one observation, and the same batch needs more pool when the pool was
  last shaped by another batch size (wd-vit: 1.056 in an emptied pool,
  1.067–1.085 in a reused one). So when a window whose batch the fitted
  price cut to the device's room runs out of memory, the margin of that
  (model, device) is multiplied by 1.1 (`OOM_MARGIN_STEP`), at most three
  times (`OOM_MARGIN_MAX_STEPS`, ×1.331) and still inside the allocator's
  ceiling. A full step reduces what the same room buys by about 9%.
  Once the ceiling is reached, the margin stays there and the ramp can
  still reduce the next batch. The allocator can reserve more than this
  estimate. Earlier MI100 recordings include reserved/allocated ratios
  above 2.0 without a corresponding allocation failure.
  - A raise applies to every replica of the model on that device. This
    reduces the risk of repeating the same failure on the next job.
    On a discrete GPU with private memory
    it also survives a restart. The local store keeps it per physical GPU
    (`device_margins`) for 24 hours, for the same generator and exact
    torch build, when the failed batch had more than one unit. A new
    process starts from that floor instead of compounding it with a fresh
    ratio. A clean batch at or above the failed size on that GPU clears
    it, and the clearance is stored too, so a late write cannot restore
    the penalty. Macs, APUs and the CPU device keep the raise for the run.
    Deflation, which halves the ramp value and is repaid after three clean
    windows, would otherwise return to the same size (the room, not the
    ramp, had set it). It is never repaid: a clean window at the smaller
    size says nothing about the larger one.
  - Nothing is raised by a failure the price did not size: a pre-fit
    window; one the queue, the ramp, host RAM or an item cap sized; a share
    of the room beside another replica that is asking; a one-unit window;
    a window while macOS is paging (the pressure cap holds the batch
    there); an aborted window; a worker death; a
    failure where, read again at settle, a new external allocation or a
    neighbour's overrun had taken the room the grant booked.
    Deflation alone answers those. A Mac at warning with nothing paged out
    does raise it: nothing else there stops the same failure returning
    every time deflation is repaid.
  - Three steps cover the measured spread of the ratio (3–5 % at large
    batches) several times over; a fourth failure has another cause.
  - **A stored price that fails is dropped** (`price_is_stored`). A stored
    ring that is too low outvotes the one or two sizes a short job measures,
    so every restart would run out of memory again. On a discrete GPU, when
    a batch of more than one unit runs out of memory with its booked room
    still free, the model goes on with the samples this process measured.
    For a window the room sized, the first failure only raises the margin
    and the second drops the price. A spill drops it only after two raises,
    since batches of mixed image sizes can cost 1.2 times their price. The ratchet restarts at the largest
    size this process ran, or at most at half the failed one, and the next
    store write replaces the stored ring, fit and anchor instead of merging.
  - **So is one that a batch that ran disproves**, on every device. Windows
    and macOS page instead of failing, and another program's memory can hide
    a spill. A batch of several items that spilled, or allocated more than
    its room, drops the stored price if it allocated over 1.25 times that
    price (`LOW_PRICE_RATIO`) and over 512 MiB more (`LOW_PRICE_MIN_MB`).
    Until there is a fit again, its own cost per unit is the price, and
    windows that memory cuts take sizes not measured yet, as a fixed cost
    would keep one size over the room. A batch
    that cost more than its price but fitted its room drops nothing: on
    Metal the cost of one size varies by more than twice.
  - Known limits. Another process's usage that jumps during a room-sized
    window and is gone again by settle still raises the margin. A stored
    correction applies only to the same GPU identity, generator and torch
    build. Any other start can see the failure once more.
  The pool is not released per window to make the margin smaller: that
  release measured as a fixed 1–35 ms per window (20–60 % of a fast
  window, 4–9 % at the largest batches) for a 5–17 % lower peak pool, so
  the reactive shrink and the idle trim remain the only releases.
- **A batch is only priceable when the impl ran the batch it was given.**
  Several shipped impls sub-batch inside `predict` — `run_with_oom_retry`
  with an `initial_chunk_size`, florence2's chunk of 1, easyOCR's per-image
  loop while `enable_batching = false` — so the peaks the harness measures
  can describe a fraction of the units it packed. Reporting the packed
  figure anyway biases the fitted slope low by exactly that fraction, and a
  low slope is over-admission, the failure this whole design exists to
  prevent. So the harness reports `units` only when the executed GPU batch
  matches the planned one, omits it otherwise (an unpriced measurement never
  reaches the fit), and treats an absorbed halving inside the impl as a
  negative sample. An impl whose own batching is switched off is not packed:
  it is `none`-class for calibration until re-enabled ("easyOCR stays
  per-image", below).
- **Reactive shrink**: grants shrink as external usage rises, but freeing
  our tensors is not enough to give memory *back* — the allocator pool
  holds it — so when the grant falls materially below the pool's
  **releasable slack** (`memory_reserved() − memory_allocated() −
  inactive_split_bytes.all.current`: the blocks no live tensor sits in, less
  the free remainder of the segments a live block splits, which the allocator
  can only return whole), call `empty_cache()` between batches. The gross
  `reserved − allocated` figure is an upper bound, not the return: measured
  on an idle 5090 over five fragmentation patterns, the
  netted formula predicted what `empty_cache()` gave back in 5 of 5, while the
  gross one over-read by the whole 992 MiB of a pool split out of one big
  allocation and by 337 MiB (+25.6 %) at the CUDA leg's one audit point. Hysteresis: e.g. the
  grant below 80% of that slack for 2 consecutive windows. Slack, not
  `memory_reserved()`: the grant is an *incremental* activation
  reservation while the pool includes the weights, so comparing the two
  compares different quantities and is true on any calibrated model
  essentially always — the trigger would fire every other window and tear
  down pools with nothing spare in them. Against slack the rule is
  self-limiting too, since a release leaves none. Exact thresholds:
  implementation detail, tune empirically. A **knee trips this rule as a side
  effect**: it holds the grant far below the pool the pre-knee ramp built, so
  part of the footprint a knee saves is `empty_cache()` rather than smaller
  batches (a wd-vit job at its knee released the pool 9 times, its comparand 0).
  Between two batches of one window, a discrete GPU worker whose free
  reading falls below the grant's device reserve also releases, once, when
  its slack exceeds the next batch's need by 256 MiB (protocol doc,
  "Reactive shrink and trim").
  Windows needs more: when another program takes memory on a full card, the
  driver moves part of a pool to system RAM, and batches that only reuse the
  pool are slow without exceeding the free memory. On an RTX 5090 a tagger ran
  at 20–50 ms an image instead of 12, for up to six batches. So when
  others have taken memory and left under 512 MiB free, the worker releases
  its pool before any batch and sizes the batch from the new reading.
- **Trim for idle residents**: the reactive-shrink path only runs in
  workers that are receiving windows — an idle resident gets no frames,
  so its retained pool would squeeze its neighbours indefinitely. When
  the ledger sees a hungry worker constrained by an idle resident's
  pool slack (`reserved − reserved_at_load`, the growth term of its
  footprint), the orchestrator sends that resident a trim
  request; the worker calls `empty_cache()` and replies with a fresh
  memory sample. **Idle means "has held no grant for a few seconds"**, not
  "holds none at this instant": one window is in flight per replica, so a
  replica draining a queue is grantless between every pair of windows, and
  trimming it there would cost it a re-`cudaMalloc` of a working set it is
  about to need again — thousands of times a minute. The **one exception** is a
  neighbour priced at `mb = 0` on a GPU with no headroom left: the memory it
  came up short of is the resident's retained pool, the credit above means the
  resident no longer self-trims, and the largest free pool on the card is asked
  for it whether or not it is idle (the trim debounce still bounds it). Trim is
  not unload:
  it releases only pool slack —
  weights, live tensors, and the CUDA context stay, so the model remains
  resident at a cost of milliseconds plus re-`cudaMalloc` as the pool
  regrows — whereas unload (item-8 eviction) frees `base` too at full
  reload cost. Trim when budgets are tight; evict when even the bases
  don't fit.
- **Idle pool release** (`IDLE_POOL_RELEASE`, 30 s): a replica that has
  *stopped* — no grant, nothing queued, its last window settled 30 s ago —
  gives its pool back on the sweep tick, with nobody squeezed and nobody
  asking. The rule above waits for a neighbour to come up short, and by then
  the squeeze has already been paid for in latency: three models contending
  for one GPU measured the active one's throughput monotone in what the two idle
  neighbours were still holding
  (5 424 MiB → 36.0 items/s, 6 244 → 9.7, 7 020 → 9.1), and neither of them was
  running anything. The debounce, the `TRIM_SLACK_MB` floor and
  `MAX_PENDING_TRIMS` are shared with the squeeze path, so a replica that stays
  stopped is asked at most once per `TRIM_DEBOUNCE` and pays one re-grow per
  cycle. The timeout is a constant, not a setting: it describes the machinery.
  On a Mac at critical memory pressure the wait is `IDLE_BEFORE_TRIM` (5 s)
  instead (docs/unified-memory-admission.md, "Memory pressure").
  Two bounds the squeeze path does not need. A release that **handed nothing back** latches
  the idle trigger off for that replica until it settles another window
  (`WorkerEntry::idle_release_gave_nothing`): the reply is `ok` either way, so
  without the latch a stopped replica whose every segment is live is asked once
  per `TRIM_DEBOUNCE` forever — measured at five asks, four of them for nothing,
  before the latch and two after it, the second being the one that sets it. And
  one sweep queues at most `MAX_IDLE_TRIMS_PER_SWEEP = 8` idle flags, split
  between the cards that have candidates, so a host full of stopped replicas
  cannot spend the shared `MAX_PENDING_TRIMS` budget a squeeze needs.
- **Starvation release** (`num_alloc_retries`): a settled window whose worker
  reported allocator retries could not allocate without the caching allocator
  freeing its cache and trying a `cudaMalloc` again — what a full card costs
  before it costs an out-of-memory. When that happens *and* the card's own free
  reading is under `TRIM_SLACK_MB`, the GPU's idle residents are flagged at
  once rather than at the 30 s idle release. Same path, same debounce, same
  slack floor, and no exemption for the requester: `settle_locked` stamps its
  `last_grant_settled_at` before calling this, so `idle_for` already excludes
  it. Measured inert on the Blackwell box: three contending models counted
  **0 retries over 1 821 settled windows**, the phase under a hard external
  squeeze included, because the worker's defensive clamp keeps every batch
  inside the granted MB and the allocator is never asked for memory the card
  does not have. It fires where an impl allocates outside the clamp; the idle
  release is what reaches the measured case.
- **What `/health` says about a release, one thing per field.** Under
  `vram[].workers[]`: `pool_releases` counts trim replies that handed memory
  **back** (`released_mb > 0`) — `trim` answers `ok` from a CPU-priced host and
  from a pool whose every segment is live, so counting replies would count
  those too; `last_release_mb` / `last_release_ms` are what the most recent
  release measured, from `memory._note_release`; `last_regrow_mb` and
  `last_regrow_batch_ms` are the MiB the first batch after a **host-asked**
  release grew the pool back by and *that batch's whole duration*, which
  contains the `cudaMalloc`s and is not a measurement of them (measured:
  542.963 ms against steady 64-item batches of 626–650 ms — the
  re-growing batch was the faster one). The worker's own reactive shrink also
  re-grows and is deliberately **excluded**, since `pool_releases` never
  counted it; the discriminator is the measurement's `regrow_after`
  (`"trim"` / `"shrink"`). `alloc_retries_last_window` is the last window that
  *reported* the counter, and it, `alloc_retries_total` and `pool_releases` are
  all **absent off CUDA** rather than zero: an MPS or CPU replica keeps no such
  counter and releases nothing, and 0 there would be indistinguishable from a
  CUDA card that was never short of memory.
- **Backstop**: `run_with_oom_retry` unchanged. An OOM despite admission
  is recorded as a negative sample (prediction was wrong or the world
  moved) and deflates that worker's grants; N consecutive clean windows
  restore them — deflation must be recoverable, or one external spike
  degrades a worker until respawn. Deflation is runtime state,
  deliberately not persisted across restarts. When the room, not the ramp,
  had sized the failed window, halving the ramp value changes nothing, so
  that failure also raises the pool margin ("The pool margin bridges the
  two currencies", above). It may shrink a worker below its
  seed, down to a single unit: the seed is where the ramp *starts*, not a promise
  to a worker that just OOMed; the real floor is at pack time (a batch is never
  smaller than one item).
- **A size that fails again right after it was restored waits longer.** N is 3,
  and doubles with each such relapse up to 48. Without that, a limit admission
  cannot see (measured with a capped allocator on Windows) made Florence-2 fail
  once in every four windows for a whole job. N clean windows at the restored
  size set it back to 3.
- **Deflation is bounded and repaid by time as well as by windows.** The
  counter was measured as an uncapped debt register: 108 levels on a shipped
  model in one phase, **8 074 levels in
  148 s** in another, repaying at 7.04 levels/s and so charging 15.6 minutes at
  0.43× throughput for a two-minute fault. Two rules fix it, and a third was
  already true:
  - **Cap** at `ceil(log2(max(anchor, seed))) + 1`. That many halvings already
    take the budget to a single unit, so every level past it changes nothing
    about admission while still having to be repaid before the budget can
    move. The one spare level preserves the difference between "as deflated as
    it can be" and "one more negative just arrived".
  - **Repay one level per 30 s of wall time with no window granted**, in
    addition to the three-clean-windows rule. A window's own time repays
    nothing, or a failing window of 30 s or longer could never deepen it.
    Clean windows can only repay while windows are flowing, and the expensive
    case is the one where they are not: the fault storm deflates the replica,
    the queue drains, and nothing is left to earn the halvings back. 30 s is the
    idle-resident trim's debounce — the interval at which the machinery that
    *relieves* a tight GPU can act — so a level survives one full relief cycle
    before it is handed back. Against the cap the worst case is bounded: an
    11-level replica is whole again in five and a half minutes.
  - **Cleared on respawn**, which holds by construction: the counter lives on
    the ledger's per-replica entry and the manager builds a fresh one. The
    (model, GPU) ratchet anchor, which is not per replica, survives.
- **Host allocation failures on a discrete GPU.** The worker identifies
  these with `oom_class.host_ram` or `INFERENCE_OOM_HOST_RAM:`. Skip the
  failed sample and cap the model on this device at half the smallest failed
  item count, rounded down with a floor of one. Without a count start at one. Twelve clean windows that
  fill this cap allow another trial under the normal budgets. The cap lives
  in memory only. Three failures at one item stop the model for five minutes.
  Independent GPU negatives in the same window still count. On CPU and
  unified devices the ordinary device backoff applies directly.
- **What counts as an out-of-memory condition at all** (host half). The host
  once deflated on any error text containing the words "out of memory", and
  that was measured firing 15 times
  on a GPU with 96 GB free, from a shipped impl that worded an unrelated
  failure as "the caption cache is out of memory slots". Two paths reach the
  deflation gate and each has its own rule:
  - **With a measurement**, the worker states *how* it classified the failure
    (`oom_class`, protocol doc "Memory sensing"), and an out-of-memory
    report is believed. The log line names its source, its exception and the
    memory that was free at the failure.
  - **Without one** (the error frame: a `predict` that failed with nothing
    measured), the host mirrors the worker's classifier exactly: the
    `INFERENCE_OOM_*` markers, the closed list of allocator and driver
    spellings that never say "out of memory", the `defaultcpuallocator` pair,
    and the words `out of memory` **plus a device-API token as a whole word**
    (`cuda`, `hip`, `rocm`, `nvml`, `xpu`, `sycl`). The bare substring is
    gone; the scoped rule is what keeps `CUDA driver error: out of memory` and
    CTranslate2's `CUDA failed with error out of memory` from being lost to a
    closed list. Every rule is matched per **line** of the failure's own
    message and traceback — never its stderr tail — because a traceback names
    `torch/cuda/__init__.py` in its frames and `/` is a word boundary.
- **A negative sample deflates and is then discarded.** It never enters the fit
  and never advances the ratchet anchor. Its `peak_reserved` is whatever the
  allocator managed before it gave up — an *under*-statement of the batch's real
  cost — so fitting it drags the slope down, which is over-admission produced by
  the very signal meant to prevent it; and anchoring on it would enshrine the
  failing batch size as the measured-clean floor the ramp resumes at, so
  deflation could never take hold.
- **Spills under the Windows display driver.** There an over-budget
  allocation usually succeeds by moving memory to system RAM, so no
  exception is raised. The worker flags such a batch `spilled` and it feeds
  the same deflation path ("Windows display driver: the pool outgrows the
  card", below). A single item too large for the card runs slowly, once.
  The driver's "Prefer No Sysmem Fallback" setting (NVIDIA control panel,
  driver ≥ 546; not settable programmatically) makes the allocation fail
  instead.

The only timing assumption left: external usage doesn't swing by more
than the margin within one window. The backstop covers the exceptions.

### Windows display driver: the pool outgrows the card

Applies only to CUDA GPUs under the Windows display driver model (WDDM): on
native Windows per GPU, as nvidia-smi's `driver_model.current` reports it
(TCC cards fail the allocation and are excluded; MCDM, unmeasured, counts as
WDDM), and every GPU on WSL2 or Docker Desktop, where the GPU is `/dev/dxg`.
The host decides per GPU and tells each worker (`PANOPTIKON_SPILLS_TO_RAM`,
read by `memory.spill_capable()`). MPS and the CPU device are unchanged.
A CUDA GPU that fails the allocation gets a narrower release ("Linux CUDA and growing batches"). ROCm under WSL2 is
not covered: WSL exposes no amdgpu sysfs, so
such a GPU runs unpriced and without spill handling, and the host warns at
startup.

- **Mechanism.** There `cudaMalloc` never fails. The driver moves memory to
  system RAM instead. On Linux, a full card makes the caching allocator free
  its cached blocks and retry, and nothing shows. Under this driver that retry
  never runs. When a grant steps a little above the pool already held
  (509→518, 512→614, 376→513 and 406→512 units of a tagger on a 32 GB card),
  the allocator keeps its cached blocks, which are too small for the new
  batch, and allocates fresh ones beside them.
  - Allocated memory landed within 10 MiB of the price.
  - The pool overran the price by 3.6–9.1 GB (13–35 %).
  - Those batches ran at 0.27–0.61× the smaller size's rate, for 44–267 s,
    until the window settled.
  - Steps of ×1.9 or more overran by a median of 32 MiB.
- **Release before a growing batch.** Before a batch larger than every batch
  run since the pool was last released, the worker releases the pool
  (`empty_cache`, `regrow_after = "growth"`). It then re-reads free memory, so
  the batch's `free_mb` and `reserved_before_mb` are both from after the
  release. The release is skipped for a batch that fits the pool already
  held: that batch reuses the pool with no new allocation, and releasing
  would make it pay the regrowth every time.
- **Backstop: the batch needed more than the card had.** The worker checks
  two figures after each batch:
  - The pool's growth during the batch, minus the memory free before it. The
    excess moved to system RAM: ours, or another program's. It does not
    count when more than 512 MiB are free after the batch. Real spills on an
    RTX 5090 left 40 to 282 MiB free. More means that another program freed
    memory while the batch ran.
  - Our pool P (`memory_reserved`) minus NVML's used memory U (total − free),
    from one sample after the batch. This also sees a pool that no longer
    grows, but memory used by other programs hides it.
  - If either is above zero, the batch's measurement carries `spilled`. The
    size of the excess does not tell how slow it is: on an RTX 5090 a tagger's
    jobs took 25 to 35 ms an image instead of 12 to 14 after batches 34 to
    592 MiB over, for several jobs in a row, while six batches 163 to 391 MiB
    over ran at normal speed. With a correct price about 1 GiB stayed free.
  - A batch of one item, or a grantless window, cannot be made smaller. It
    counts above 512 MiB (`SPILL_TOLERANCE_MB`): on a card another program
    fills, it would otherwise release and regrow the pool every time.
  - The host counts it as a negative for that size (settle reason `spill`)
    and deflates. For a window the room sized it also raises the pool margin
    or drops the stored price, as after running out of memory. Deflation is
    repaid, so it alone would let the same size spill again. The flag
    needs no other corroboration: U includes all of our
    pool that is on the card, and a batch that evicted another program also
    took more than was free. The batch's outputs are kept.
  - The worker also releases the pool and runs the rest of the window at
    half that batch's size (never above the grant), instead of more spilled
    batches until settle.
    A spill that the release does not clear (for example weights larger than the
    card) is warned of once, then logged at debug, and still flagged each batch.
    Its later spills release nothing, since the next batch would only regrow the
    pool, but still halve the rest of the window, until a batch that does not
    spill re-arms the release and the warning.
  - P and U must come from the same sample. A remembered P paired with a
    later NVML reading was wrong by up to 58 GB around a release.
  - **Tolerance.** The largest P − U seen without a spill was −533 MiB under
    WSL2, −717 MiB on Linux and −5986 MiB on a native-Windows display GPU.
    The spills read +2.9 to +5.4 GB on their first spilled batch.
- **Grantless windows.** A window that runs in one `predict` call (a model
  with no admission, or an impl with batching off, which runs one input at a
  time) gets the same release, before a window whose size (its largest
  input, an image's pixels else its bytes, times its input count when the
  impl batches) is larger than any since the last release, and the same
  backstop flag, release and warning. Nothing is halved: the window is one
  call.
- **Why growth is checked too.** U also counts our CUDA context and other
  processes' resident memory. With 3.5 GB held by another program, a batch
  spilled 4.3 GB, ran at 0.14× the normal rate and read P − U = −352 MiB; the
  next job did the same. Its pool had grown 4,368 MiB past the free memory.
- **After a batch that failed**, the next batch releases the pool first. The
  failed one can have grown it past the card, and a later batch that reuses
  the pool shows no growth.
- **Blind spot.** Not flagged when P − U does not show it: spills up to
  512 MiB of a batch of one item, weights that spilled while loading, and
  a spill caused
  by another program or replica that takes memory during the batch.

### Linux CUDA and growing batches

A larger batch can need new allocations even when the allocator has
enough cached bytes. Its blocks may be too small for the new tensors.
In a WD-ViT test with another program on the card, free memory fell to
120–197 MiB for about one to two seconds against a 1 GiB reserve.
Smaller dips lasted up to 18.5 seconds. The allocator retried twice.

On Linux CUDA and Windows TCC, the worker checks a priced batch larger
than any since the last cache release. If free memory above the reserve
would cover the batch without reuse, it keeps the warm pool. If memory
is tighter or the free reading is missing, it calls `empty_cache` and
rereads free memory. This uses the same price as a pressure release.
The worker records `regrow_after = "growth"` on regrowth. The release
and regrowth can repeat as batches grow.

The worker sends a fresh memory sample after a successful release when
per-batch reporting is enabled. Otherwise the orchestrator can briefly
count the same bytes as free and cached. During regrowth it may count
the new allocation as both external usage and part of the grant until
the next sample. That can reduce another replica's grant.

This check cannot account for competing loads or grants the worker
cannot see. A failed release leaves the existing pool in place. Unpriced
windows retain the existing shrink rule. The growth check leaves the
spill-host, ROCm, Metal, APU, CPU and grantless paths unchanged.

## Base measurement

`base` is the worker's whole-**process** device footprint, not its
allocator footprint: the CUDA context (~300–600 MB) and cuDNN/cuBLAS
workspaces reduce free memory but never appear in allocator statistics,
and the ledger (and item-8 eviction) count residents in driver currency.
Undercounting each resident by half a GB, times several residents, is
phantom headroom. Measurement is tiered:

1. **NVML per-process** (`nvmlDeviceGetComputeRunningProcesses`, own
   PID's `usedGpuMemory`) — exact and pollution-free; reliable on Linux
   including the CUDA Docker image under the nvidia runtime
   (`nvidia-ml-py`, pure-Python dependency). NVML reports *host* PIDs, so a
   container without `--pid=host` never finds itself in the list and
   degrades to tier 2 (logged once).
2. Where NVML reports N/A — **Windows WDDM** — or where our PID is not in
   its list, fall back to the free-memory delta around load, used only when
   it is ≥ the allocated-delta. Below that the allocated-delta wins, and
   what gets reported is then the allocated-delta **plus a fixed context
   estimate** — the same formula as the implausible-reading fallback below,
   since one `base_method` value cannot name two different quantities. It
   is a one-shot sample: a reading implausibly
   larger than the *reserved* delta plus a context/workspace allowance
   means another process moved during the load window → fall back to
   allocated + a fixed context estimate. (Pool overshoot inside the load
   itself is legitimate, which is why the plausibility test is against
   reserved rather than allocated.) The free reading must come from the
   same source (NVML or `mem_get_info`) on both sides of the window — the
   two disagree by GBs on Windows — and the tier applies only to a process
   that demonstrably allocated on the device; one that never did reports
   no base at all rather than a base of 0.
3. The `max_memory_allocated` delta around load is always recorded as the
   floor.

On ROCm the first tier is DRM fdinfo rather than NVML — the process's own
`drm-resident-vram` for the GPU it is pinned to, `base_method = "fdinfo"`,
with the same shape of plausibility floor underneath it — and the free/total
reading behind tiers 2/3 comes from amdgpu sysfs
(`free_source = "amdgpu-sysfs"`, authoritative like NVML's). Details and the
tier order in `docs/rocm-batch-calibration-parity.md` D4.

`base_method` is recorded in the profile as provenance. Cross-platform
contamination is impossible by construction: `platform` is in the profile
key, so Linux bases (exact, with Linux-sized contexts) never overlay
Windows entries, whose WDDM contexts are genuinely different sizes.

## Budget configuration

Per-server defaults with per-GPU-instance overrides, in the inferio side of
the server config. Two composable limits; when both are set the admission
budget is the `min`:

```toml
[inference_local.vram]
# margin over other processes' usage; the desktop lever, default on.
# usable = total − other_used × (1 + margin)
# margin = 0.10

# admission share of device capacity, default off.
# cap_fraction = 0.90

[inference_local.vram.gpu."GPU-1a2b3c4d-....."]   # gpu UUID, per instance
# margin = 0.25          # e.g. the card driving the monitors
```

Defaults live in serde defaults per the config-authoring rules; the TOML
ships commented examples only. `margin` defaults on (0.10) everywhere —
on a quiet server the default floor can still bind. Operators sharing
VRAM among services can set `cap_fraction` and leave `margin` alone.

The cap constrains ledger admission. An underestimated batch or growth
of the allocator pool can put measured usage over the share. A change in
external use can also lower the limit after a grant. For example, on a
24,576 MiB CUDA device a 45% share leaves 10,728 MiB after the default
331 MiB reserve on a quiet card. In a dual-GPU soak, a measured footprint of
13,716 MiB left signed headroom of −2,988 MiB. With an assumed
12,502 MiB of pool growth, at most 9,514 MiB could count toward
another grant, with no additional charge. The allocator can still need fresh blocks when cached ones do
not fit. Idle pool release is asynchronous and leaves live tensors in place.

### The reserve, and why an unset margin is not the same as `margin = 0.10`

As a pure fraction of external usage the margin inverts its own intent on a
busy GPU: `limit = total − external × (1 + margin)` reaches 0 once external
passes `total / (1 + margin)`, and a measurement read `limit_mb` of 2 813 at
10 GB free and **0** at 4 GB free on a 97 GB
card. The last ~9.8 GB of every GPU was unusable, and below that grants went
memory-blind (`mb = 0`), which is the state that admits batches priced against
nothing. The margin exists so a desktop user's own variable VRAM use does not
spill into ours; withholding ten gigabytes is not that.

So the config's `margin` is an **option**, and absence is a distinct state:

```
reserve = ceil(external × margin)                          # margin configured
reserve = min(ceil(external × margin), 1024 MiB)           # margin unset
reserve = max(reserve, min(1024 MiB, 3 % of total))        # unset, any GPU but Apple's
reserve = 1024 MiB                                         # unset, CUDA GPU that spills
reserve = max(reserve, clamp(total / 10, min(2 GiB, total / 4), 16 GiB))  # CPU device and Mac GPU, of RAM (hw.memsize on a Mac), always
physical_limit = total − external − reserve
physical_limit = min(hw.memsize − external − reserve, total)  # Mac GPU
partition = floor(total × cap_fraction)                       # if configured
limit = min(physical_limit, partition − reserve(partition))   # at least zero
```

The partition pays its own reserve. Compute percentage floors on the
partition and retain the independent check over physical memory. External
usage determines the margin on both sides and only comes directly out of
physical memory. The tighter limit supplies the reserve shown in health.
The worker still checks available host RAM against the physical RAM floor.

- A margin the user wrote down is honoured **verbatim**, exactly as before —
  `total − external − ceil(external × margin)` is
  `total − ceil(external × (1 + margin))` to the MiB, for integer `external`.
  It is a statement about their machine and the ledger has no standing to
  overrule it. The one bound is 1.0, "withhold as much again as other
  processes are using": a larger value is a `margin = 10` "10 %" typo, which
  would floor the limit at 0 on every GPU, and is clamped to 1.0 at config
  load with a warning rather than rejected — a value that loaded yesterday
  must not stop the server starting after an upgrade.
- An **unset** margin takes the default fraction *and* a 1 GiB ceiling on what
  it may withhold. 1 GiB is the size of the thing being protected against — a
  browser tab compositing, a game loading a shader cache, a second CUDA
  process's context — and the worker's own per-batch defensive clamp, which
  re-reads live free memory before every batch, is what actually catches a
  bigger move.

- On a GPU other than Apple's the unset reserve is **at least 3 % of the
  card, at most 1 GiB** (`reserve_rule = gpu_floor`). A tenth of other usage
  is nothing on a card nobody else uses (17 MiB beside a 165 MiB desktop),
  and a model with no throughput knee below the card's size is then granted
  the card to the last MiB. What a batch needs there varies by a few percent
  with the allocator pool's history ("The pool margin bridges the two
  currencies"), and the device itself takes memory outside the allocator
  after the first batches (144–244 MiB measured on HIP), which is only
  booked once a later free reading shows it.
  - It costs a model that the room cuts at most 3 % of its batch (245 MiB of
    an 8 GB card, 491 of 16 GB, 737 of 24 GB, 1024 from 34 GB up), and a
    model held by its knee nothing.
  - Once other processes hold 30 % of the card, a tenth of their usage is the
    larger figure and nothing changes. A flat 1 GiB would take 15–47 % of the
    room left on an 8 GB card shared with a 2–6 GB tenant.
  - Not on the CPU device or Apple Silicon, whose memory is RAM: both keep
    the RAM floor instead ("Host RAM on the CPU device").
  - A GPU carved out of host RAM on Linux (an APU) has the floor like a
    discrete card. That is by reasoning, not measurement: with RAM to
    spare its other usage reads small and a batch is granted to the last
    MiB of what the driver will deliver, where the allocation fails.
  - A margin written in the config is applied as written, 0 included.
- On a CUDA GPU that spills to system RAM instead of failing a full
  allocation (the Windows display driver model, see "Windows display driver:
  the pool outgrows the card"), the unset reserve is the 1 GiB cap itself.
  Exact pricing lets a trial reach the physical edge of the card, and there a
  co-tenant's transient growth spills us without any error, at a fraction of
  the speed. The reserve is protection against that growth, not a statement
  that the last gigabyte is never faster: it costs an 8 GiB card 1 GiB of
  admission (12.5 %), which only a model whose working size would reach the
  card's edge pays. The host probe decides this once per GPU
  (`GpuInventory::spilling_gpus`, `spill_verdict`), and the worker's own
  growth release follows the same verdict. The CPU device is not a CUDA GPU
  and takes its own floor ("Host RAM on the CPU device").

Keeping the two distinguishable is also what makes the default *changeable*
later without overriding somebody's deliberate `margin = 0.10`, per the
config-authoring rules.

Two consequences worth stating. The confidence widening (unconfirmed profile,
fit scatter) multiplies `external` the same way the base margin does, so under
the default rule it is capped along with it: on a GPU with tens of GB of
external usage an unconfirmed profile buys no *extra* reserve. That is the
user's stated rule ("at most 1 GB is ever withheld") and the widening was
never the main protection — the ramp and the extrapolation ratchet both count
local samples only, and neither is affected. And `/health` reports the reserve
actually applied (`reserve_mb`) and which rule produced it (`reserve_rule`:
`user_margin` | `capped_default` | `gpu_floor` | `flat_default` | `ram_floor`), as does
every `issued a memory grant` log line, so which arithmetic a GPU is under is never a guess.

## Calibration store

### File format

Human-readable TOML, one array-of-tables; the same file format for shipped
baselines and locally generated data. Every `*_mb` quantity in the store (and
on the worker wire) is **MiB** — mebibytes, 1024², the unit `nvidia-smi
--format=nounits` and torch's memory statistics both speak — never decimal
megabytes.

```toml
schema = 3

[[profile]]
inference_id = "clip/ViT-H-14-378-quickgelu_dfn5b"
epoch        = 1                       # from model metadata; stale-epoch entries are ignored
arch         = "sm_120"                # GPU ARCHITECTURE, the key: sm_<major><minor>
                                       # on CUDA, the gfx target on ROCm
                                       # (`gfx1100`, feature suffixes stripped),
                                       # `apple-m<n>` on MPS, `cpu` on a
                                       # RAM-priced host
gpu          = "NVIDIA GeForce RTX 5090"
                                       # the SKU this was FIRST MEASURED ON.
                                       # Provenance only: ignored by matching,
                                       # so two SKUs of one architecture share
                                       # the entry (schema 2 keyed by it).
                                       # The first card's name is kept when
                                       # another card of the same architecture
                                       # re-measures the row, so it names the
                                       # row's origin, not necessarily the card
                                       # behind its current numbers
platform     = "windows"               # windows | linux | macos
backend      = "cuda"                  # accelerator extra (cuda | rocm | mps | cpu)
torch        = "2.7.1+cu128"
dtype        = "fp16"                  # load precision actually in use;
                                       # "unstated" when the impl negotiates
                                       # none and its weights could not be
                                       # read (a value, not an omission:
                                       # an absent key component makes the
                                       # whole entry unkeyable). Once
                                       # spelled "unknown"
dtype_method = "inferred"              # selected | attribute | inferred |
                                       # unstated: how that precision was
                                       # arrived at. Additive and
                                       # ignored by matching — the key is
                                       # `dtype` whichever method produced it
unit         = "item"                  # cost dimension in force when measured;
aggregation  = "count"                 # part of the key (see below)

base_mb           = 4321               # load footprint (process-level, see Base measurement)
base_method       = "nvml"             # nvml | fdinfo | free_delta | alloc_delta
                                       # (fdinfo = NVML tier 1's ROCm twin,
                                       # docs/rocm-batch-calibration-parity.md D4)
slope_mb_per_unit = 0.79               # marginal cost in MiB per unit, fitted
                                       # on allocated deltas (peak_allocated −
                                       # allocated_at_load; see Measurement)
intercept_mb      = 8                  # optional: the fit's fixed part in
                                       # allocated MiB (absent: 0)
knee_units        = 512                # optional: the working batch size a
                                       # trial placed; a run opens here
samples           = 38
residual_mb       = 96                 # fit scatter → confidence / safety margin
measured_at       = "2026-07-30T00:00:00Z"
generator         = "panoptikon 0.1.8" # provenance

max_units_measured = 1024              # ratchet anchor: the largest clean
                                       # high-water batch its author measured.
                                       # Read from a shipped baseline too

# Local-store-only fields (ignored when read from a shipped baseline —
# they carry local authority a foreign measurement cannot):
local_samples      = 12                # local clean samples; also the
                                       # non-local-profile confirmation gate
knee_trials_failed = 3                 # optional: trials in a row that left
knee_retest_after  = 84                # knee_units in place, and the windows
                                       # to wait before the next (absent: 0)
                                       # excludes shape-limited trials
knee_rate_units    = [64, 128, 128]    # optional: what a trial had measured
knee_rates         = [29.7, 30.1, 31.4] # when its run ended, as units and
                                       # units a second, for the next start
ram_units          = [2, 4]            # optional discrete GPU host RAM history
ram_delta_mb       = [120, 160]        # paired peaks above the load level
ram_startup_mb     = 700               # first-batch retained growth
ram_first_units    = 1                 # largest cold first batch
ram_retry_units    = 8                 # optional, unified devices too: the
                                       # limit left by a possible host memory
                                       # kill
device_margins     = { "GPU-…" = { changed_us = 1766102400000000, failed_units = 96, margin_ppm = 1100000 } }
                                       # optional: a recent room-sized OOM's
                                       # pool margin floor per physical GPU,
                                       # or its clearance (0 units); 24 h
```

Key tuple for lookup: `(inference_id, epoch, arch, unit, aggregation,
platform, backend, torch, dtype)`.

**The GPU half of the key is the architecture, not the SKU.** Memory per unit
follows which kernels run, and kernel choice follows compute capability: a 5070
and a 5090 pick the same attention path and the same cuDNN algorithms. What
differs between two SKUs of one architecture is throughput and total memory,
and the store holds neither — totals are read from the driver at runtime, and
a stored working size is where the run opens, re-tested by this process.

**Any matching profile with a fit confers its anchor, as a seeded claim.**
`max_units_measured`, times `RATCHET_FACTOR`, is the ceiling on
extrapolation, and it travels on a shipped baseline exactly as it does on a
local entry. It does not say where a run opens: that is `knee_units`, adopted
under the same "no fit, nothing conferred" rule, and without one the seed. The card name is not a gate on
it: any card becomes "the same architecture with less memory" the moment
another process is on it, so gating on the SKU would protect nothing the live
figures do not already protect — the budget is re-derived from this card's own
headroom and slope, and the worker's pre-batch clamp is under that. Three rules
bound what a conferred number can do:

- **No anchor without a fit.** A row whose `slope_mb_per_unit` is zero or
  absent confers nothing: with no slope there is nothing to convert the anchor
  into MB with, so this card's headroom could not bound it and the batch size
  would *be* the unit budget. The loader says so once, at DEBUG, and
  `baselines.py` refuses to emit such a row.
- **Seeded until this card runs it.** Every adopted anchor starts seeded,
  whichever file it came from: the store is keyed by the *architecture*, so
  even the machine's own store may hold a number its 96 GB card measured and
  its 12 GB card is now reading. Only a clean priced batch **this GPU ran**,
  in a window that did not fail, makes it measured here.
- **The appetite is clamped by the card.** The contention weight is
  `price(min(anchor, knee, the units the limit affords))`: a share sized
  for a batch this card cannot
  run is not an appetite, and taking it would come out of the neighbour's
  slice.

What is under the anchor itself is the **OOM backstop**: deflation halves the
grants of the replica that OOMed, and a window that ran out of memory *halves a
seeded anchor*. A device allocation failure can reach the ledger in the
window's error frame or in a batch report. On a discrete card a host allocation
failure or a possible host memory kill leaves this GPU estimate alone. On a
unified-memory device a memory kill halves the anchor once. A crash or
cancellation provides no evidence about the batch's memory needs. An anchor a clean
batch on this GPU has reached is a batch size it has actually run and no OOM
unmeasures it, but a seeded one is a claim about another card and
an OOM is the evidence against it. Both corrections are runtime-only, unless
the OOM also drops the stored price ("The pool margin bridges the two
currencies", below); a seeded
anchor never travels into the local store under our own generator stamp,
exactly as a seeded working size and a seeded fit do not. The local store's
other fields — the ring, `local_samples` — still confer nothing from a
baseline: a file dropped into the *local* store is by definition this
machine's own evidence, and copying into it asserts that. The SKU name stays in
the file as `gpu`, a provenance field nothing matches on.

The host derives the architecture itself where it can — the compute capability
`nvidia-smi --query-gpu=compute_cap` already reports on CUDA, KFD's packed
`gfx_target_version` on ROCm and the Apple chip family on MPS. A stored
profile can therefore price the first load of a run. On CPU and when the
architecture is unknown the ledger learns it from `gpu_arch` in the first
load report. The initial reservation then uses the conservative constant.

`unit`/`aggregation` are in the key rather than being decoration:
`slope_mb_per_unit`, `knee_units`, `max_units_measured` and the sample ring
are all counts of *that* unit combined *that* way, so an entry measured
under another dimension prices a different quantity by a factor nobody can
compute. `epoch` remains the deliberate lever a maintainer bumps when a
model is reclassified; matching on the dimension is the backstop for when
they forget. A mismatched row is ignored, never deleted — the same
treatment a stale epoch gets — and the merge rule agrees with the match
rule, so two rows that cannot answer the same query never fold into one.

**Lookup is a fallback hierarchy, not an exact match** on the full tuple:
exact torch string → same torch `major.minor` ignoring the local version
tag (`backend` already encodes the CUDA/ROCm family) → no match. The full
string stays in the file as provenance; `epoch` remains the deliberate
invalidation lever. Without the hierarchy, every torch patch bump would
orphan the entire shipped-baseline set, and volunteers on different
patch versions would produce disjoint, never-matching entries.

**Any profile not generated locally — shipped baselines included, even
on an exact tuple match — is used with a widened effective margin until
a few local clean samples confirm it.** Driver version is deliberately
not in the key, and `base` is driver-currency, so a foreign measurement
is a good prior, never ground truth; fallback-matching is just the
least-confident case of this one rule. The cost is a conservative first
few windows on a fresh install (confirmation is a sample-count gate,
and local samples accrue on every ramp step), largely masked by the
ramp, which governs growth regardless (see the extrapolation ratchet).

### Layering and lifecycle

- **Shipped baselines**: `python/inferio/config/calibration/*.toml`,
  beside the model registry, mtime-reloaded the same way, **not**
  user-seeded (per the CLIP-FP16 lesson: `python/inferio/config/` is not a
  user-owned surface). Populated over time from maintainers' and
  volunteers' generated files.
- **Local store**: one generated TOML in inferio's data directory, written
  by the orchestrator, overlays shipped entries (local wins on identical
  key). Ordinary updates wait up to 30 s for one write. A corrected price or
  a new limit after a memory kill is written at once, so a crash of the
  server does not repeat the failure. Deleting an entry (by hand or from a future Desktop surface)
  triggers recalibration — passively, on the next run. A store whose
  `schema` is not the supported one is ignored wholesale and overwritten by
  the next write, so a schema bump costs the user their own measurements,
  not just a baseline they can re-download; the WARN at load ("calibration
  file does not declare the supported schema; ignoring it") names the file,
  which is the only chance to copy it aside. Schema 3 replaced two formats
  that are deliberately not migrated, since no baseline shipped under either:
  schema 1 stored slopes in reserved currency, which priced batches about
  1.2× too steep on average, and schema 2 keyed profiles by GPU model name
  rather than architecture.
- **Write policy**: the orchestrator updates a local entry (via the
  atomic rewrite) whenever the ratchet anchor advances or the fit
  meaningfully changes — not per batch. This is what makes the ratchet
  and the confirmation gate survive restarts; runtime-only state
  (deflation, ramp position within a step, outstanding grants) is
  deliberately never persisted. Because a shipped baseline's `samples`
  are the *generator's*, local confirmation always reads
  `local_samples` — a shipped entry confirms only by accruing a local
  overlay entry.
- **Calibration is never frozen**: the fit keeps ingesting qualifying
  samples for as long as the model runs — every clean priced batch feeds
  the fit, and throughput samples feed the knee. To make continuous
  refitting survive restarts, the local entry also persists a **bounded
  ring of fit samples**, at most one per distinct `units` value so a
  steady state at one size cannot evict the ramp's diverse points.
  Retain the highest cost at each size. A new replica can revise its own
  initial peak only if it started with an empty ring, has no fit and its
  second clean window repeats that size at less than a quarter of the
  peak at least twice with the original pool still available. A smaller
  size only displaces a pre-fit estimate when the per-unit reduction
  exceeds both 5% and 1 MiB. Confirmation requires at least five local
  samples and two sizes. The local sample ring
  (`(units, delta_mb)` pairs; local-only like the ratchet fields,
  stripped on baseline import) allows refitting after a restart. Inserting a
  new size into a full ring evicts the least recently visited size.
- **Seeding runs once per (model, GPU) while the cost identity holds.** The runtime
  calibration outlives its replica, so after an idle (TTL) unload the reload
  looks the profile up again, and the local store now holds samples that are
  still in memory. The seeded flag is therefore set on the first **attempt**,
  not the first match; setting it on a match would re-import those samples
  and duplicate the ring. An attempt that finds nothing, including one that
  could not look anything up because the GPU's architecture was not yet
  known, still uses up the pair's one seed, so whatever this process
  measures stays the only evidence for it. If a registry edit changes
  `epoch`, `unit` or `aggregation`, the next load starts a new calibration
  and looks up the matching profile. A draining replica releases its
  outstanding grant without adding the old measurements to the new
  history. Changes to `seed_units` or `opening_units` alone preserve it.
- **Merge, never replace**: every card of one architecture in a host shares a
  single profile key (the keyspace is the GPU *architecture*) but carries
  separate runtime state, so a write from one must not overwrite the other's wholesale
  — they would ratchet each other's persisted anchor back and forth on every
  window. An update is merged into the entry it lands on: the two monotone
  quantities (`max_units_measured`, `local_samples`) take the maximum, the
  incoming fit is kept only when it carries one, and an absent knee leaves
  the stored one alone unless the explicit withdrawal signal is set. Finer
  per-GPU provenance inside one entry buys nothing while sharing between
  hosts is a file copy.
- **A winner with no fit borrows one**: the write policy deliberately stores a
  local entry with no fit fields while the fit in force came from a shipped
  baseline, and that entry outranks the baseline (it holds this machine's
  anchor, ring and confirmation count). A lookup therefore takes the fit from
  the highest-ranked candidate that has one and everything else from the
  winner. A borrowed fit cannot supply a working size or trial history.
  Only a fit measured locally on the exact torch build can be written
  back under that build. A compatible fit from another build can still
  price a window.
- **A read failure is not an answer**: the local store is rewritten wholesale,
  so a write from a half that could not be read would truncate it to whatever
  the process happens to hold. A transient failure (a sharing violation while
  a scanner holds the file, a bad sector) therefore leaves the half unread and
  retried, and a pending write that still cannot read it stays pending rather
  than either dropping the update or overwriting the file. A missing or
  corrupt file is a real answer of "nothing" and is overwritten normally.
- **Sharing**: shipped baselines accrete from maintainers' and
  volunteers' local stores by copying the file (it is one
  human-readable TOML; the local-only fields are stripped or ignored on
  import). No mechanism beyond that in v1; an "export calibration"
  affordance belongs on the future Desktop tab's list.
- **Invalidation**: `epoch` is declared in model metadata
  (`metadata.cost.epoch`, default 1) and bumped when an impl's memory
  behaviour changes *without moving any key component* — a new attention
  backend, a preprocessing change, swapped weights under the same
  inference ID. It is per-model (per-ID override) and reaches every user
  through the shipped registry on upgrade. Changes that *do* move a key
  component need no bump: a default-dtype flip (the CLIP FP32→FP16 case)
  re-keys lookups the moment negotiation lands on the new dtype, so all
  old-dtype entries — local and shipped — stop matching automatically;
  torch upgrades likewise via the `torch` key. Stale entries are ignored,
  not deleted.

### Model metadata additions

```toml
[group.clip.metadata.cost]
unit        = "item"
aggregation = "count"
epoch       = 1
seed_units  = 8        # first-touch batch on unknown hardware
```

`seed_units` takes over the *safety* role of `default_batch_size` (the
target role disappears — auto is the target). Per-ID override where an ID
deviates from its group (`dots_ocr`, `easyocr_*`, `qwen3-vl-embedding-*`
all deviate from their groups' dimensions and need per-ID `cost` blocks).

The optional key `canvas_pixels` gives a `pixel`-priced model's per-item
ceiling. A `pixel`/`sum` model with Nemotron-style dynamic preprocessing
can also declare a `tile_grid`. The selection rule is in “Memory grants”
in `docs/inferio-worker-protocol.md`.

```toml
[group.clip.inference_ids.nemotron-embed-vl-1b-v2.metadata.cost]
unit          = "pixel"
aggregation   = "sum"
seed_units    = 12000000
epoch         = 3
tile_grid     = { size = 512, max_tiles = 6, thumbnail = true }
canvas_pixels = 1835008   # (6 tiles + thumbnail) x 512^2
```

Its `token` twin is `max_tokens` — the model's sequence
window, the most tokens of one input that ever occupy the GPU at once, used
only by `token`-priced models. Where the window ships in the weights (every
sentence-transformer's `max_seq_length`) the worker reports it on its load
response and nothing need be declared; a declaration is for a window the
registry knows and the object graph does not, like the qwen3-vl embedder's
processor `MAX_LENGTH`:

```toml
[group.tclip.inference_ids.qwen3-vl-embedding-8b.metadata.cost]
unit        = "token"
aggregation = "max-times-count"
seed_units  = 4000
max_tokens  = 8192
```

Why every shipped `token` model has one, and what pricing it uncapped cost:
`docs/inferio-worker-protocol.md`, "Memory grants".

On Metal, the full sequence length also controls a quadratic temporary
allocation. Qwen3-VL embedding on MPS with SDPA splits the query rows
when the score matrix would exceed 2²⁵ elements (128 MiB at fp32).
Every row keeps all its keys. Text preserves its absolute causal position
and any padding mask. Images use the same slicing without a causal mask.
This limits the scores for one call. The rest of the model, intermediate
buffers and allocator caches still count toward the observed peak. Image
epoch 4 and text epoch 5 invalidate older fits. The shipped CUDA rows
retain their measurements because that path is unchanged.

The worker prices Qwen3-VL text at the larger of its processed token
count and the byte estimate on every device, not only on Metal. Before
this, a CUDA batch of short English texts beside one text of digits
priced near the 21,000-unit seed could pad to about 65,000 tokens and
fail. Stored and shipped fits keep epoch 5. An individual input never costs
fewer units than before. The shipped CUDA rows were fitted on the
calibration corpus's word lists. Long words can use more than four
bytes per token, so a fit learned on them can still underestimate the
memory needed for dense text. Off Metal, Qwen3-VL retries a failed
allocation with a smaller batch down to a single input. Changing the
epoch would discard the Metal fits already made at these prices.
`sentence_transformers` is priced by its token counts for the same
reason, and keeps its epoch on the same argument.

An ID that changes its group's `unit` stops inheriting `seed_units`,
`opening_units`, `canvas_pixels`, `tile_grid` and `max_tokens`. A changed
grid replaces the whole group grid. Other cost keys inherit individually.

## Batch size UX: auto everywhere, the number becomes a cap

Auto is the only mode; what varies is whether a **cap** is present.
The current single number splits three ways:

1. **User cap** (`Option`, default `None` = no cap) — renamed
   "max batch size" in every UI surface. Request-scoped: core forwards it
   on each inference request; the dispatcher partitions windows by cap
   value and the worker enforces it at pack time as an item-count
   constraint (see the dispatcher section). Inferio stores nothing per
   user/core, so one server serves differently-capped jobs from several
   cores concurrently. Capping only lowers; there is no override above
   the calibrated batch size.
2. **Core in-flight sizing** — no longer user-facing. Core sizes requests
   by request-level concerns (payload bytes in flight — the existing
   byte-budget pipelining — and keeping the server fed), not by the cap
   and not by guessing GPU batches.
3. **Calibration seed** — inferio-side, and *not* a single resolution
   order, because the seed and the profile answer different questions.
   The seed batch size is `metadata.cost.seed_units`, falling back to the
   global conservative constant; a profile never supplies it. What a
   profile supplies is where the run *opens*: its `knee_units`, the working
   batch size, whether the row is local or shipped. A row
   without one prices the window (slope, `base`) and bounds growth (the
   ratchet anchor), and the run opens at the seed.

Schema/plumbing (verified): `CronJob.batch_size`, model-config
`default_batch_size`, and job-request `batch_size` are already
`Option<i64>` — `None` = auto with no schema migration.

Migration and surface changes:

- One-time migration removes each stored number — the last-used defaults
  (`default_batch_size` in group and per-model system config) and cron
  rows' `batch_size` — that equals the default its row had before the
  upgrade, so the row becomes auto, and keeps every other positive number as
  a cap at the same scope. Zero and negative values are cleared. Before the
  migration, a nonpositive schedule value fell through to the model or group
  setting, but a nonpositive model or group setting could yield a batch of
  one. A maximum of 1 keeps that behavior.

  The setup wizard populated the registry default on selection and saved
  it to cron. A threshold-only edit in Scan saved the group default alongside
  the threshold. Scheduling from Scan copied the group's current number
  into the cron row. Stored rows carry no origin flag. The migration defines
  an override by its difference from the legacy default. This enables Auto
  on untouched installations and preserves smaller limits on unpriced hosts.

  - **Baseline.** `db::batch_auto::LEGACY_GROUPS`, frozen from the built-in
    registry at every release tag v0.1.0–v0.1.10 (which agree): 4 for
    florence2, vlm and whisper, 5 for tagmatch, 64 for tags, doctr,
    textembed, clip, tclip and clap, and no per-id `default_batch_size` in
    any release. Never the live registry or current defaults, which may
    change later, and never the user's other rows.
  - **Scope resolution.** A group row uses its group; a per-id row and a
    cron row use the part of `inference_id` before the first slash, so an
    id may contain slashes. A custom group, an id no release shipped, or a
    per-id row whose prefix is not its own group has no known default and
    keeps its number, visible as a cap the user can clear. A custom registry
    that redefined a stock id cannot be detected; its row is compared with
    the stock default.
  - **Inheritance.** Clearing removes only that row's cap. The job's cap is
    then the first positive of request (cron) → per-id → group
    (`jobs::extraction::resolve_job_defaults`), so a cleared cron row
    inherits a retained model or group cap, which can be higher than its old
    number: tags group 128, model 64, cron 64 clears the model and cron rows
    and the scheduled job's cap rises from 64 to 128; group 8, model 64,
    cron 64 lets it inherit 8. A retained cron number stays a snapshot even
    when it equals a retained group cap.
  - **After the stamp.** A cap entered after the upgrade survives restart
    even when it equals an old default: the migration never runs again on a
    stamped database. A database migrated by a build that cleared every
    number cannot get the numbers back from the migration; only a backup or
    re-entry restores them.

  Mechanics (both values live in the same per-index-DB `config.toml` —
  `job_settings[].default_batch_size` and `cron_jobs[].batch_size` are
  `SystemConfig` fields — so this is one file rewrite per index DB):

  - **Hook**: a Rust post-migration step for index databases, running
    wherever SQL migrations already run — the startup sweep
    (`migrate_all_databases_on_disk`, which enumerates every index-DB
    directory including ones the user never opens) *and* the per-DB
    open/create path (`migrate_databases_on_disk`). Covering both paths
    is what makes the guard airtight for databases created at runtime
    *after* the upgrade: they get stamped at creation, so a cap the user
    enters later can never be wiped by a delayed first sweep. The rewrite
    runs there too rather than being skipped as a presumed no-op —
    `config.toml` has its own lifetime, and a restored or left-behind one
    beside a re-created index database holds pre-upgrade numbers.
  - **Stamp**: a named-row table in the index schema (the
    `maintenance_state` pattern), created empty by a normal sqlx
    migration. The Rust step checks it and inserts the row after attempting
    the TOML rewrite, including when that attempt fails. A crash between
    the rewrite and the stamp can repeat the cleanup at next startup,
    before the user has had a chance to enter a new cap.
  - **Rewrite**: parse the file → remove the numbers equal to their row's
    legacy default → save (only when something was removed),
    which goes through the comment-preserving `TomlDocument`
    patch path and the atomic write. A DB directory with no
    `config.toml` is skipped, not seeded (nothing to remove). What was
    removed and what was kept are logged at INFO. One
    verification for implementation: `patch_serialized` must *remove*
    a key whose value went `Some → None` — TOML has no null.
  - **Failure handling**. The migration leaves a symlinked settings file
    intact. A linked parent directory works as usual. If the file itself
    is a link or cannot be read, parsed or written, the index is stamped
    anyway, with a warning naming the file, saying that every
    stored number, old defaults included, now acts as a cap, and what to
    do. The
    alternative — leaving the database unstamped — retries on every boot,
    and a retry that lands after the user has entered a new cap would
    delete it. Nothing about the config file may abort startup; only the
    stamp's own DB read/write can. In read-only mode the whole hook returns
    early without consuming the one-shot, since stamping without rewriting
    would record a migration that did not happen.
  - **Cosmetic consequence**: the rewrite goes through `toml_edit`, where a
    comment sitting directly above a removed key is that key's decor and is
    removed with it. Comments elsewhere, including on surviving keys, are
    preserved.
- Cron model config must accept and persist "auto" (`None`) — it already
  can; the UI must offer it.
- The Desktop "new database" wizard drops its batch-size control entirely.
- Scan page: "Auto" default, cap as an advanced field whose tooltip fits
  one sentence ("never more than N items at once").

### Core's in-flight unit budget

Core's own request sizing (split #2 above) is a resizable semaphore over *work
units* — video frames, PDF pages, audio chunks — held for the duration of each
predict. It is independent of the user's cap: the cap bounds the GPU batches
inferio forms, this bounds how much work core keeps in flight.
Implementation: `UnitBudget` and `in_flight_unit_ceiling` in
`jobs/extraction.rs`.

- **Request size.** `REQUEST_UNIT_BUDGET = 64` units is the largest single
  request core builds, so a 4000-page PDF becomes several sequential requests
  rather than one. A capped job chunks at `min(cap, 64)`, which is not a batch
  *alignment* guarantee and does not need to be — the worker's packer applies
  the cap to every batch it forms, including merged ones.
- **Floor.** The budget starts at, and never drops below,
  `MIN_IN_FLIGHT_UNITS = REQUEST_UNIT_BUDGET`. Anything smaller and a single
  request could not acquire its permits, so the job would deadlock. It is also
  where a server that publishes no figure leaves the job, which is exactly the
  pre-feedback behaviour (before the feedback loop the capacity was this
  constant, which capped the orchestrator's ramp at 64 items no matter how much
  headroom a GPU had).
- **Ceiling.** The larger of two quantities, then capped by descriptors: the
  intermediate byte budget (`[jobs] intermediate_data_budget_mb`, default
  1024 MB) divided by a deliberately small nominal 256 KiB per unit — an
  over-estimate of what the byte budget can hold, since the byte budget itself
  is the real bound — and `loader_concurrency × REQUEST_UNIT_BUDGET` (512 at
  the defaults), which is work core can keep in flight even when the byte
  budget is configured tiny.
- **The descriptor term is a function of the transport.** Over HTTP/1.1 one
  concurrent request is one connection, and with local inference both ends of
  that loopback socket are in this process's descriptor table: 2 per in-flight
  unit, out of `soft_nofile` minus a fixed `FD_RESERVE = 256` for everything
  else the process has open. (The gateway was measured at 177
  descriptors during a 2000-item Docker job with a 64-item window, i.e. roughly
  50 that were not window sockets; 256 is that with margin for more databases,
  listeners, worker replicas and decode subprocesses.) Over h2c a request is a
  stream on a pooled connection, so the window's width stops driving the socket
  count altogether; what bounds descriptors there is
  `INFERENCE_CONNECTION_LANES` — hyper-util hands every caller the same pooled
  connection regardless of the peer's advertised stream limit, so the cost is
  `2 × lanes` and never more. A measurement forced that correction: the
  earlier claim was that hyper opens further connections once the peer's
  stream limit is below the offered concurrency, which is why the old pool of
  4 was one socket and why predicts queued invisibly behind the peer's limit.
  The ceiling
  is computed once, before the item loop, so an endpoint that flips to HTTP/1.1
  mid-job keeps a window sized for multiplexing; the fixed HTTP/1.1 request
  gate (`INFERENCE_MAX_CONCURRENT_REQUESTS`, 256) is what stops that window
  from becoming sockets.

The same published figure also moves the *client's* transport gate, per
endpoint — the endpoint that published it is the endpoint it is about, and a
second endpoint serving a different model has its own opinion and its own gate.
Both have to move together, or the work budget asks for concurrency the
transport will not carry (measured: 1 632 items asked for, 200 delivered).

**Deficit accounting: a shrink always lands.** The invariant is
`permits in existence == target + pending_shrink`. `Semaphore::forget_permits`
removes only what is *available*, which on a saturated job is nothing — a
released permit goes straight to one of the hundreds of waiting item tasks. So
each returning permit is retired against the outstanding deficit at the moment
it comes back, instead of being handed back to the semaphore. Growth first
cancels an unlanded shrink before minting permits, or the invariant would
overshoot. A response carrying no desired figure is **no opinion**, not zero:
the target stays where it was and only the deficit is drained.

Without the deficit half, shrinking a saturated budget never applied at all. In
a wd-vit cold ramp the published figure fell to core's floor of 64,
`pending_shrink` reached 136, and the job's in-flight count stayed at 200 for
the whole post-knee phase — exactly the case the feature exists for, reducing
pressure on a squeezed GPU.

## Rollout order

1. Cost-dimension metadata + the ledger/grant loop: universal
   worker→GPU pinning at spawn, grants and fit snapshots on request
   frames, measurements and memory samples on response frames, tiered
   base on the load response, load reservations (the
   expected-base-vs-headroom *check* rides along; the eviction response
   waits for item 8), packing + defensive clamp in the worker,
   dispatcher cap-rule removal, local store round-trip through the
   orchestrator. easyOCR re-batching (bucketed `max-times-count`)
   **under realistic core pipelining** is the acceptance test.
2. Budget config (margin + cap, per-UUID overrides) and the reactive
   shrink path with `empty_cache()` hysteresis, plus the idle-resident
   trim message.
3. Core/UI: auto/cap rename, wizard removal, the stamped one-time
   migration (last-used defaults and cron rows equal to their pre-upgrade
   default → auto, other numbers kept as caps), cron "auto" in the UI.
4. Throughput-knee capture — fitted in units/sec (heterogeneous batches
   make items/sec noisy for `sum` models) with a minimum-sample gate
   before the knee may cap grants; shipped-baseline directory wiring
   (format exists from step 1). **Done**, with the throughput half replaced
   by the measured-gain rule of 2026-10-02 and baselines shipped for Linux
   CUDA `sm_86`/`sm_120` and Apple M3.
5. Impl-time verifications flagged in the taxonomy table (moondream
   bounds, doctr recognition variance, qwen3 pixel cap, CLAP window).
   **Done**: every flag resolved against the impls, the table rows and the
   registry's `metadata.cost` comments now carry the code evidence.
   Reclassifications: moondream → `none` (+ `enable_batching = False` on
   both impls), tclip's qwen3 ids → `token`/`max-times-count`. Both carry
   `epoch = 2`, and the cost dimension is now part of the profile key, so
   any profile measured under the old classification is ignored by two
   independent mechanisms.

### easyOCR stays per-image

Step 5 deliberately did **not** flip `enable_batching`: window depth under
real core pipelining is what decides whether bucketing holds, and no unit
test can assert it. The acceptance test that would have decided it was not
run, and easyOCR ships per-image: the three `easyocr_*` ids keep
`config.enable_batching = false` with `metadata.cost.unit = "none"`, so they
are unpriced and their memory is flat in the batch. Batching them is a
separate change, which would need, on real hardware:

1. Remove `config.enable_batching = false` from the three ids in
   `python/inferio/config/inference.toml` and restore their `pixel` /
   `max-times-count` / `seed_units` / `canvas_pixels = 6553600` / `epoch = 2`
   block (`tools/calibration-protocol/config/registry-C7/registry-C7.toml`
   holds it).
2. Run a full OCR job (easyOCR *and* docTR) over a realistically mixed
   corpus — thumbnails through 8000×6000 scans — with core pipelining as
   users get it, not a hand-fed window.
3. Confirm the worker's bucketed `max-times-count` packing keeps batches
   size-homogeneous (batch logs), that no OOM or spill
   is recorded, and that throughput beats the per-image path.

Item 8 of the parent doc (evict residents pre-load using recorded `base`)
falls out of step 1's footprint data plus the existing generation-guarded
unload machinery; its *trigger* (a load reservation exceeding headroom)
already ships in step 1 — the eviction response slots in after step 2. Item 9 (self-test) pre-warms
profiles using the same harness on synthetic inputs — after step 1 it is a
script, not a subsystem.

## Open questions

- Desktop margin default: 0.10 pending real-world feel; revisit after
  dogfooding on the two-5090 host (asymmetric monitor load is the test).
- Tuning constants bundled as "implementation detail, tune empirically":
  `empty_cache()` hysteresis (deflate ratio, consecutive-window count),
  the clean-window count N that restores a deflated grant, the window
  depth multiplier (2–4×), the widened-margin factor for
  non-local profiles, the `residual_mb` margin-widening clamp, the
  squeeze threshold that triggers an idle-resident trim, the
  the non-local-profile confirmation sample count, and the
  extrapolation-ratchet factor (default 2×).
- Placement policy on multi-GPU hosts: v1 pins every worker but keeps
  today's placement (CUDA's first device, or the registry's explicit
  `devices` pins). Headroom-based placement — put the next load on the
  card whose ledger has the most room — is the natural follow-up once
  ledgers exist.
- ROCm: **resolved** — see `docs/rocm-batch-calibration-parity.md`
  (designed and implemented 2026-07-31). Parity is sysfs-first rather than
  SMI-based: KFD topology + amdgpu counters replace the nvidia-smi probe
  and the external-usage refresh, GPU identity is the PCI BDF (with a
  `GPU-<unique_id>`/`GPU-BDF-…` key), pins are HIP device indices, and the
  one unverifiable assumption — enumeration order — is cross-checked at
  worker registration, which degrades to unpriced dispatch rather than
  mis-pricing. An earlier revision ran on rented hosts with two RX 6900 XT
  (`gfx1030`) and one MI100 (`gfx908`); the current code is verified on AMD
  only in software (the ROCm image without a GPU, and replays of failures
  recorded on those cards). Enumeration order on unequal GPUs and APUs
  remain unverified on hardware; that document's field-pass list is what is
  still owed.

  **It was not free on CUDA**, and the full accounting is in that document's
  "What this changed on CUDA hosts". The one an operator can *observe*: the
  registration single-GPU fallback is a **new admission path live on CUDA today**,
  admitting the shipped torch-2.7.1 worker that reports a total but no
  address, gated by the total-VRAM check. The rest are fixes (load
  reservations no longer miss on abbreviated-UUID pins; a resolved pin is
  canonicalised so the prewarm pool and the ledger agree about GPU
  equality), additive wire fields, and new log lines.
- ~~Per-item unit ceilings for `pixel`-class VLMs~~ — **done**, as
  `metadata.cost.canvas_pixels` clamped into the worker's `price_inputs`
  (see the taxonomy notes); and for `token`-class models, as
  `metadata.cost.max_tokens` on the same three tiers.
- Whisper stays out of v1 batching. Its CT2 footprint is recorded only
  through NVML's own-process figure (`nvml_process`), so where NVML has no
  per-process figure it is still absent.
