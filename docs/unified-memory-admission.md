# Unified-memory admission: MPS, AMD APUs, CPU

**Status: IMPLEMENTED 2026-08-01, all three backends.** Step 1 (backend A:
MPS) — the accelerator identity and resolution, the synthetic unified-memory device
and its refresh, the worker's MPS memory tiers, DP-2, DP-3, DP-4, the
spawner's watermark, the widened OOM classifier and the trim extension.
Step 2 (backend B: AMD APUs) — the probe's APU
decline replaced by a priced unified-memory device, the GTT-inclusive total/free
readings on both sides, DP-5's spawner signal (an address the worker
verifies, not a flag it trusts), DP-6's name and the either-of registration
cross-check (see "As implemented" under backend B for the decisions this doc
did not pin down). Step 3 (backend C: CPU) — the constant-keyed RAM GPU and
its per-platform readers, DP-7, DP-8's default ceiling, the worker's
`"ram"`/`"rss"` tiers, and the `INFERIO_DEVICE` device-coherence marker (see
"As implemented" under backend C, above all for *when* the CPU device exists).
The README support-matrix table under "What stays unpriced" now exists too,
in `panoptikon/README.md` beside the VRAM-budget reference.
MPS was built against fixtures and has since run on an M3 Mac: memory
pressure and paging onset and recovery, the Metal pool allowance, cold
loads, and the shipped M3 profiles were measured there. Apple Silicon
other than the M3, and Macs under CPU and MPS contention together, are
untested. Every APU claim is still covered by fixtures only: no AMD APU has
run it, so the APU half of the field-pass list at the end stands in full.
The CPU backend is the one that *is* exercised on real hardware, on every
platform CI runs, since every developer box qualifies as a CPU host the moment
its configured accelerator resolves to `cpu`.
Extends
`docs/batch-calibration-design.md` (the ledger/grant/calibration
machinery) and `docs/rocm-batch-calibration-parity.md` (the sysfs-first
ROCm probe). Decision points are marked **DP-n** inline; the table at the
end records each decision. Two were amended in review: DP-3 (Apple
Silicon always resolves to the accelerator unless the user explicitly
configures CPU) and DP-4 (the worker-reported MPS total is authoritative
— real machines run raised GPU wired limits, so no fixed window around
the seed can be allowed to reject the true figure).

## Why this exists

Batch calibration *replaces* manual batch sizes: the stamped migration
resets stored `default_batch_size`/`batch_size` values to auto, the wizard
no longer offers the setting, and what remains of the knob is a max-cap.
That is only coherent if auto actually works on every platform we ship to.
Today three shipped platform shapes get no admission at all and fall to the
unpriced path (fixed registry-default batches, `default_max_batch` = 32 as
the last resort):

- **Apple Silicon (MPS)** — a first-class Desktop target since v0.1.5.
  The worker runs and silently reports no memory facts; profiles would key
  as backend `cpu` (`http.rs::accelerator_backend` documents the collision).
- **AMD APUs on ROCm** — declined by the probe as a v1 safety measure
  (`rocm.rs`: a KFD node with both SIMDs and CPU cores makes the whole
  probe unknown). Correct against the 512 MB-carve-out failure mode, but it
  unprices real deployment hardware: a BC-250 (gfx1013, 16 GB unified
  GDDR6) is an APU by this test, and Strix Halo machines (gfx1151, up to
  128 GB unified) are close to the ideal Panoptikon desktop. Worse, the
  backstop is mushy exactly there: when the carve-out fills, amdgpu spills
  into GTT, so over-admission often manifests as the silent-slowdown
  regime rather than a crisp `hipMalloc` failure — WDDM's failure mode, on
  Linux.
- **CPU-only hosts** — fixed GPU-curated registry defaults, and the OOM
  backstop does not fire at all: `run_with_oom_retry` catches
  `torch.cuda.OutOfMemoryError` only, so a too-big batch is a
  `MemoryError` or an OOM-killed worker, not a halved retry.

Because the migration is platform-blind, this is an active regression on
these hosts, not just missing polish: a user's tuned-down batch size gets
replaced with a registry default no calibration protects.

These three are one problem. In each case the accelerator's memory is a
**pool shared with the whole OS**: "total" is a policy number rather than a
device fact, external pressure is system-wide and observable through RAM
statistics, the hard OOM signal exists but is weaker than a dGPU's, and
over-admission tends to degrade into slowdown (compression, swap, GTT
spill) before it fails. The design below defines one "unified-memory device" model
for the ledger and instantiates it three times. Every downstream mechanism
— grants, footprint ledger, ratchet, knee, margin widening, deflation,
calibration store — is reused unchanged; only how *total*, *free*, and
*identity* are read differs per backend.

## Non-goals

- Windows APUs / DirectML, Intel XPU, Jetson (CUDA-on-unified-memory), and
  Intel Macs (releases build macOS aarch64 only). All stay on the unpriced
  path and are named in the README support matrix.
- Partitioned MI300-class GPUs, ambient `ROCR_VISIBLE_DEVICES`-style
  restrictions, and Slurm-managed hosts: still unpriced by design, per the
  ROCm parity doc.
- Multi-device MPS (there is none) and mixed MPS+eGPU shapes (Apple
  Silicon has no eGPU support).
- Improving MPS *performance* (fp16 negotiation on MPS, currently forced
  fp32 by `_select_dtype` for non-CUDA devices) — worth doing, keyed
  safely by the existing `dtype` field, but a separate change.

## The unified-memory device model

A unified-memory device is a ledger device whose memory the OS and every other
process also uses. Three readings define it:

| Reading | Meaning | dGPU analogue |
|---|---|---|
| `total` | The policy budget for accelerator use of the pool | GPU VRAM |
| `pool_free` | What the accelerator stack says is unclaimed | `nvidia-smi` free / `mem_info_vram_*` |
| `ram_available` | What the OS says could actually be delivered right now | (no analogue — VRAM is private) |

The **effective free** reading handed to the ledger is:

```
free = max(0, min(total, pool_free, ram_available))
```

`ram_available` is the load-bearing addition. The ledger already infers
external usage as `total − free − (our known footprints)` and inflates it
by `margin`; feeding it a RAM-clamped free means a browser eating 40 GB
shows up as external pressure exactly like a game eating VRAM does on a
dGPU. No ledger changes are needed for this — it is a property of the
free reading, produced where the reading is produced (worker samples and
the orchestrator's staleness refresh).

`ram_available` sources: worker-side, the same per-platform figure as the
orchestrator (docs/inferio-worker-protocol.md, "`"ram"` is the CPU-priced
host's reading"); orchestrator-side `host_statistics64` via `libc` on
macOS, `sysinfo`-free reads of `/proc/meminfo` (`MemAvailable`) on Linux,
`GlobalMemoryStatusEx` via `windows-sys` on Windows. On Linux the CPU
device subtracts `SReclaimable` on both sides, and under strict overcommit
(`vm.overcommit_memory = 2`) both sides bound the figure by
`CommitLimit − Committed_AS`, at least 0. Any other mode, or a missing
row, leaves the physical and cgroup bound alone. No new crates. The two
producers must sum the **same terms**: on macOS `mps.rs::available_bytes`
(the worker's `_mac_available` matches it), on Windows the smaller of
`ullAvailPhys` and `ullAvailPageFile`; counting anything more on the
orchestrator side (counting purgeable pages as available) would make its
refresh the looser of the two and systematically understate external
pressure, the one error direction the ledger cannot absorb.

Everything else is inherited:

- **Budget**: `usable = total − external × (1 + margin)`, `cap_fraction`
  limits admission as a fraction of device capacity. Physical usage can
  exceed that share. The choice of `total` for external usage depends on
  the backend (see "The limit has two
  terms" below).
- **Ratchet / knee / deflation**: unchanged. The ×2 extrapolation ratchet
  and the throughput knee are what keep a 60 GB budget from ever being
  *used* by a model whose curve flattens at 2 GB.
- **Collapse detector**: already platform-neutral (`packing.py`), and it is
  load-bearing on every unified backend, because all three degrade into
  slowdown regimes (MPS compression/swap, GTT spill, CPU swap) where the
  hard error fires late or never.
- **Margins**: defaults unchanged (`margin = 0.10`, unconfirmed-bonus
  +0.15 until 5 local samples). **DP-1 (decided)**: no unified-specific
  default margin — the RAM-clamped free already prices external pressure
  in, and the WDDM/dogfood revisit clause in the base design covers
  retuning.

### Negative signals, widened once for all three

`run_with_oom_retry` currently catches `torch.cuda.OutOfMemoryError` only.
It widens to:

- `torch.cuda.OutOfMemoryError` (unchanged),
- `MemoryError` (CPU),
- any exception whose text matches the existing `OOM_MESSAGE_PATTERNS`
  substrings — which already cover `"out of memory"`, and MPS raises
  `RuntimeError("MPS backend out of memory (…)")`, CPU torch raises
  `RuntimeError("… DefaultCPUAllocator: can't allocate memory …")`. The
  classifier gains the `DefaultCPUAllocator` form.

This widening also fixes the pre-existing CPU dead-worker problem in
passing, and it is deliberately conservative: a generic `RuntimeError` is
only treated as OOM when the classifier agrees.

**DP-2 (decided) — worker death as a negative sample.** A SIGKILL (macOS
jetsam, Linux OOM-killer) cannot be caught in-process. When a replica
dies while a granted window is in flight on a **unified** GPU, the
ledger records one synthetic negative (grant halving, never fed to the
fit) before the death-cleanup path runs, tagged distinctly in the log.
Scoped to unified-memory devices only — on dGPUs a mid-window death has too many
non-memory causes to blame the batch size, but on a unified-memory device a death
mid-batch is overwhelmingly the memory killer. A separate, expiring batch cap
follows any possible memory kill on every device: it bounds the next batches
and is never a negative (docs/batch-calibration-design.md, "Host RAM on the
CPU device").

### Trim

- MPS: `torch.mps.empty_cache()` joins the trim path (today the worker's
  trim is CUDA-only; `inferio/impl/utils.clear_cache` already knows MPS
  but the worker path does not use it).
- **What the MPS release reading cannot see, and the limit that leaves.**
  The CUDA release decision nets `inactive_split_bytes.all.current` out of
  `reserved − allocated`, because the allocator returns a segment only whole.
  torch.mps publishes no fragmentation counter, so on MPS the claim stays the
  gross `driver_allocated − current_allocated` and over-reads by whatever the
  Metal allocator is holding in split segments. Measured on an M3 Max:
  **548 releases claimed 995 314 MiB of slack while the ledger's pool
  figure fell 60 450**, and **453 of the 548** saw no fall at all (a
  control build without these changes behaves the same, so this is the
  reading itself, not the change,
  and the 0.5 s ledger cadence cannot separate "returned nothing" from
  "returned and regrew"). This is stated, not fixed: there is no second
  counter on the platform to net, and the release itself is cheap.
- CPU: no-op. There is no pool, and the worker already returns freed host
  memory after every batch (glibc `malloc_trim`).
- APU: existing HIP `empty_cache` path, unchanged.

## Backend A: MPS (Apple Silicon)

### Accelerator identity and resolution

- New config value `accelerator = "mps"` (`Accelerator::Mps`). Setup on
  macOS/aarch64 resolves `auto` → `Mps` and writes **`extra=mps`** to the
  sentinel. The extra maps to the same default-PyPI wheel set `cpu` maps
  to on macOS (the source markers already route every extra there), so
  this is a label change, not a dependency change; `extra_accelerator`
  learns the new line.
- **DP-3 (decided) — Apple Silicon always resolves to the accelerator.**
  The one and only way an Apple Silicon host runs unaccelerated is an
  explicit `accelerator = "cpu"` in config. Everything else — `auto`, an
  old sentinel reading `extra=cpu` ("cpu doubles as the macOS/MPS
  selection", `setup.rs::accelerator_extra`), a missing sentinel, even an
  explicit `cuda` (which setup already coerces to the default wheels with
  a warning) — resolves to `Mps`. No forced re-setup for existing Macs.
  Explicit CPU means CPU for real, including the worker's device (see
  the device-coherence item under Backend C).
- `accelerator_backend()` gains `Mps → "mps"` — the calibration keyspace
  split the `http.rs` comment already reserves.

### Inventory (orchestrator probe)

Single synthetic device:

- **Device key**: the constant `GPU-MPS`. There is exactly one device per
  host, budgets/config overrides are per-host files, and a constant key is
  what a user can actually type into
  `[inference_local.vram.gpu."GPU-MPS"]`. No hardware UUID needed.
- **Name (calibration key)**: `Apple M3 Max (128 GB)` — chip name from
  `sysctl machdep.cpu.brand_string`, RAM from `hw.memsize` rounded to
  whole GB. Same convention as the ROCm derived names: deterministic from
  kernel facts, identical on every host with that silicon, and includes
  the capacity fact that changes admission behaviour.
- **Total**: Metal's `recommendedMaxWorkingSetSize` — the same figure
  torch exposes as `torch.mps.recommended_max_memory()`. Defaults to
  ≈75 % of RAM on Apple Silicon, **but is not a constant**: raising the
  GPU wired limit (`sysctl iogpu.wired_limit_mb`, a standard tweak on
  Macs used for local ML — the reference M3 Max runs at 90 %) moves it,
  and the moved figure is precisely the one admission must budget
  against. **DP-4 (decided, amended in review) — how the orchestrator
  reads it.** Seed `total = hw.memsize × 0.75` at probe time, then
  **adopt the exact figure from the first worker's load report**
  (`gpu_total_mb` from `recommended_max_memory`) as *authoritative*.
  The adoption is sanity-bounded only — accepted when
  `0 < reported ≤ hw.memsize` — and logged; there is **no proximity
  window around the seed**, because a raised wired limit legitimately
  puts the real figure 20 %+ away from it, and rejecting exactly the
  tuned machines would be backwards. The seed exists only so budgets are
  defined between startup and the first load. **The adoption is not
  one-shot**: the wired limit is a live sysctl, so a later report that is
  still inside the sanity bound but outside the registration cross-check's
  tolerance *re-adopts* rather than being refused — otherwise raising the
  limit under a running gateway would leave the host unpriced until a
  restart. Reports inside the tolerance change nothing (the two sources
  round the same pool differently, and a total that drifted on every load
  would re-price every outstanding grant). (The rejected alternative:
  reading Metal directly from Rust via `objc2-metal` / hand-rolled objc
  externs — a new dependency to learn a number the worker already knows,
  and the worker's torch-reported figure is the one allocations are
  actually judged against.)
- **Memory refresh** (`MemoryQuery::Mps`): `free = max(0, min(total,
  ram_available))` from `host_statistics64`. No subprocess, no Metal call.
  `ram_available = hw.memsize − wired − compressor − anonymous pageable`
  (`wire_count`, `compressor_page_count`, `internal_page_count`): the memory
  Activity Monitor calls used. **Not `free + inactive`** — measured on the
  M3 Max, that rose 4.2 GiB a minute under a hog that released nothing, macOS
  ageing its still-held pages onto the inactive queue. The
  file-backed cache stays counted as available (the kernel drops clean file
  pages on demand); purgeable pages stay counted as taken, the conservative
  side. The refresh is **triggered by a grant request**, so an idle host
  publishes its seeded inventory on `/health` with `external_mb: 0` and
  `external_known: false` until the first window dispatches.
- **Memory pressure: shrink while the Mac pages, hold otherwise.** The same
  call site reads `kern.memorystatus_vm_pressure_level` (1 normal, 2 warning,
  4 critical). Warning means a large share of memory is held compressed; it
  does not mean anything is being paged out now (an idle neighbour that was
  compressed minutes ago keeps the level at warning with GiBs free). So the
  reading asks a second question, **is the kernel paging**, of the
  `swapouts` counter of the same `vm_statistics64` (one remembered counter
  per process). A rise is dated by the earlier reading of the pair
  that saw it, since it happened after that reading. Paging is a rise within
  the 10 s before now (`PAGING_WINDOW` / `MAC_PAGING_SECONDS`) or after a
  given instant. The gateway settles a window with the instant its grant
  began, before the grant's own reading; a rise after it read at warning
  or above settles the window as paging whatever the level at settle. A
  worker reads before each batch with the reading its window's previous
  batch started from, so a batch longer than 10 s still counts paging that
  began during it and a window's first batch does not count swap-outs from
  the idle time before it. The gateway also reads the counter and the
  level on a background thread every 2 s (`SWAPOUT_TICK`), so its first
  grant after an idle time dates a rise just before it within one tick.
  While the gateway reads paging, a grant or a load re-reads the device
  from the host instead of pricing from the worker's last report, which
  may predate the paging; when the re-read is skipped (a probe of the
  device in flight or backing off), it records the device's free as 0 at
  that time instead. Every free reading it records, a worker's included, is
  0. The ledger marks that zero and rechecks it before a load when a probe
  is available. Until a fresh reading replaces it, an admitted load reserves
  its whole expected base. A measured zero still limits the reservation.
  `MemoryPressure` is the two facts together: `Normal`, `Warning`, `Paging`
  (warning while paging), `Critical`.
  - **Paging or critical: `ram_available` is 0.** macOS keeps file-backed
    pages while it swaps — about 9 GiB on the M3 Max while it swapped
    20–38 GiB — so the formula still offered 8–10 GiB that did not exist.
    With 0 available, `external` is everything but our own residents and
    `limit` is what they hold less the reserve: a grant is cut to the
    replica's own free pool less the reserve (the squeeze path; before the
    fit, to the batch that pool covers at the pre-fit price), and the
    worker's live clamp, which reads the same 0, cuts each batch to the pool
    it holds (`releasable_pool_mb`) less the same reserve; a replica with no
    pool above the reserve runs one unit. A squeezed grant asks idle
    residents for their pools (the trim path).
  - **Warning: the file cache is taken too** (`external_page_count`). At
    warning macOS makes room by compressing and swapping other processes'
    memory, not only by dropping clean file pages, so a grant priced on the
    file cache swaps someone else out. That price applies to new memory
    only: a deficit against the reserve does not come out of the pool a
    replica holds, as it does while paging and at normal pressure. The grant
    says when the pool is kept (`keep_pool`), and the worker's live clamp
    follows it until its own reading shows macOS paging.
  - **Any window above normal** (the ledger reads `MemoryPressure` itself at
    grant and at settle and keeps the higher) earns no ramp step, feeds no
    knee, does not count as the size the ramp reached or toward a knee's
    expiry, and its throughput-collapse flags are ignored. A grant above
    normal asks for at most the working size: no trial size and no doubling.
    So at warning no batch runs above the working size; its grant can still
    be smaller while free memory is short. Below the working size a
    deflation is still repaid and the cap below still grows back. A squeeze
    there (a neighbour, a dip in the reading) lasts only as long as its
    cause.
  - **A paging episode leaves a cap** (`PressureCap`, per model and device, so
    a replica loaded afterwards runs what one that lived through it runs).
    Each paging window that memory or the ramp sized caps the batch at its
    unit budget, at most the bound; one the queue sized does so only when
    memory cut the batch below the queue. A window granted before a later
    paging window cut the cap does not raise it. The bound is how far the cap
    may grow back while the level is above normal: the largest size the
    paging windows' grants asked.
    A window lowers that bound to at most half its unit budget (at least
    one) when it began paging. It must have been granted before paging,
    filled its budget and reached at least the smaller of the bound and the
    size asked at grant time. With allocator measurements, the pool must
    also have grown during the window. Regrowing a released pool counts.
    On CPU or without pool figures, the grant must instead follow the last
    reduction. Once reduced, the bound changes only on another qualifying
    window. A batch whose throughput collapse pressure suppressed still
    counts here.
  - **Growing back.** Each clean window that filled a budget of at least
    the cap doubles the cap: above normal up to that bound, at normal until
    it reaches what the ramp admits, where the cap lifts and the bound is
    forgotten. A window squeezed below the cap proves only its own size, so
    one-unit successes under lasting pressure leave the cap where it is.
    Above normal the bound also caps the batch when the cap has grown past
    it, so a warning that returns before the cap lifts runs at most the
    bound.
  - **How long it lasts.** The cap belongs to the model and device, so a
    sibling replica still on that device keeps it. It clears when the last
    replica there shuts down because it was asked to. A crash, a failed
    shutdown or a reload after a death keeps it. When a death cap and the
    paging cap both apply, the smaller batch wins.
  - **Out-of-memory failures in a paging window** still deflate, but do not
    count toward `OOM_WINDOWS_AT_FLOOR` and do not clear it: while paging
    every window is one unit with no room, and three failures there would
    refuse the model for the rest of the run. At warning the room is real and
    they count.
  - Under **critical** pressure the sweep releases any resident idle for
    `IDLE_BEFORE_TRIM` without waiting out `IDLE_POOL_RELEASE`.

  The CPU device on a Mac reads the same RAM (`cpu.rs` delegates to `mps.rs`,
  the worker's `ram` source to `mac_available_bytes`), so CPU replicas follow
  the same rule; their batches have no pool to reuse and run at one unit
  while the Mac pages. Linux and Windows readings are unchanged. A
  unified device checks a condemned working set against capacity. The Mac
  also checks known Metal weights against current RAM headroom before load.
  A load that starts above normal logs one WARN per model and
  device per episode (until a reading at normal), naming the level and what
  it does. A zero from paging suppresses the VRAM-headroom WARN until
  replaced. A grant that paging cuts logs its own WARN once
  per model, device and episode, naming the size it was cut to, so a model
  already running when the paging begins is named too.
- **External usage is summed in the RAM domain.** `free` above is
  clipped to a `total` that is `recommended_max_memory()`, so the shipped
  `external = total − free − Σ ours` is arithmetic in two currencies and loses
  `hw.memsize − total` — **20 972 MiB** on the M3 Max — whenever the machine is
  loaded: 89 600 MiB of hog read 63 810 before any worker had loaded, and
  other measurements read 89–95 % of the hold. On a Metal allocator it is
  `external = memsize − available − Σ our pool` — the same subtrahend CUDA
  uses, because the host wires a Metal pool's cached blocks — over the
  **unclipped** pair the sample now carries
  (`ram_total_mb`/`ram_available_mb`, protocol doc "Memory sensing"); the
  orchestrator's own probe already answers in that domain and says so, as does
  every per-batch frame — one counter read per frame, so a per-batch
  reading is never priced `hw.memsize − total` away from the response-level one.
  Only a worker too old to state the pair falls back to the old arithmetic, and
  CUDA's external arithmetic is untouched — the RAM pair alone. The third
  per-batch field added with it, `reserved_after_mb`, is on **every**
  platform's frame and does change what CUDA calls a warm batch (protocol
  doc, the 2026-09-07 changelog entry).
- **The limit has two terms, and they answer different questions**:
  `limit = min(recommended_max, memsize − external − reserve)`. The **room** is
  in the domain `external` was measured in, host RAM; `recommended_max` is the
  allocator's own ceiling over that room. Spending `external` out of
  `recommended_max` carves the OS's share out twice — the M3 Max published
  8 320 MiB where the machine had 16 512, and a 36 GiB Mac with 8 GiB of RAM
  free admitted **nothing**. `external` is no longer clipped to the device
  total, so what bounds `limit` at 0 is the RAM domain running out. The same
  clip is why an unadopted seed total (`hw.memsize × 0.75`) published
  `limit_mb: 0` for the first three seconds of a run under a hog; a load was
  never refused there — `reserve_load` clamps its reservation to the headroom
  and warns.
- **Pinning**: none. One device; no visibility env var exists or is
  needed. The pin-resolution path treats an MPS inventory like the
  "no pin" default everywhere.
- **Capability view**: unknown, like ROCm — the floors are CUDA-specific.

### Worker (`inferio_worker/memory.py`)

New tier alongside the CUDA/HIP ones, gated on
`torch.backends.mps.is_available()` (and not `_torch_cuda()`):

- **Sample** (`free_source: "mps"`): `total` from
  `torch.mps.recommended_max_memory()`, `free` per the unified formula, over
  the **same kernel counters the orchestrator reads** (`host_statistics64`
  through `ctypes`). Not `psutil.virtual_memory().available`: inside a process
  allocating on MPS it froze at one figure across 20 GiB of that process's own
  allocation, pinning the worker's live sample at the device total.
- **Pool/allocator stats**: `driver_allocated_memory()` as the
  reserved-pool analogue, `current_allocated_memory()` as allocated.
  torch.mps has **no peak/reset APIs**; the pool is monotone absent
  `empty_cache`, so post-batch `driver_allocated` ≈ peak reserved — the
  same property the CUDA pool has. The documented exception turned out to
  matter: the MPS allocator garbage-collects cached buffers when an allocation
  crosses the *low* watermark, and on the M3 Max a batch of 128 read back
  16 460 MiB against a true peak of 20 064 (**−18.0 %**). The peak
  is therefore **sampled during the batch** — a 20 ms daemon thread reads the
  pool while `predict` runs, and the measurement takes the maximum of that and
  the post-batch reading. MPS only: CUDA has peak counters and a CPU-priced
  host has the OS high-water. Cost ≈ 0.2 ms of thread setup plus 1.2 µs a
  read, under 0.1 % of a 250 ms batch.
  The thread reads `current_allocated_memory()` on the same tick, and **that
  maximum is the cost fit's basis**, as `max_memory_allocated` is on CUDA. The
  pool cannot be that basis: it never falls, so after one 252-unit window on
  the M3 Max the next 64-unit batch priced itself at the pool, 47 771 MiB.
  The pool figures stay the footprint and the trim's target, which is what
  they were always for.
- **Out-of-memory reporting**: `oom_class.free_mb_at_failure` is the
  **allocator's** headroom on MPS — `recommended_max_memory()` scaled by
  `PYTORCH_MPS_HIGH_WATERMARK_RATIO`, less `driver_allocated_memory()` — and
  not free RAM, because the watermark ceiling is what refuses the allocation.
  As free RAM the host's veto contradicted every MPS out-of-memory report on a
  machine with memory to spare.
- **Base** (`base_method: "mps"`): `driver_allocated_memory()` at load
  end. Per-process *by construction* (each process owns its Metal heap),
  so this is tier-1 quality — no free-delta fallback needed on the happy
  path, though the delta tiers remain beneath it by availability, as
  always.
- **Identity**: no UUID, no BDF. The worker reports `gpu_name` (from
  `sysctl` via `platform`) and `gpu_total_mb` (recommended-max). The
  ledger join on an MPS host is **the only device**: backend `mps` +
  single-GPU inventory + a `gpu_total_mb` cross-check with the ROCm
  tolerance (`max(total/20, 512 MB)`). A report with no MPS facts (no
  torch, remote impl) stays unregistered, exactly as today.
- **Watermarks**: the spawner sets `PYTORCH_MPS_HIGH_WATERMARK_RATIO=1.0`
  on MPS workers so torch's hard error fires at the recommended-max
  boundary instead of whatever the build's default permits (the default
  has drifted across torch versions and can sit above 1.0, i.e. inside
  the swap regime), and pins `PYTORCH_MPS_LOW_WATERMARK_RATIO=1.0` with
  it — torch asserts `high >= low` at allocator init, so an ambient
  user-set low above 1.0 would turn the high pin into a startup failure.
  **Verify the exact env semantics on real hardware before shipping** —
  this is the MPS analogue of the ROCm doc's "first number to measure"
  items. The error is a `RuntimeError` the widened classifier already
  catches. The low watermark is also where the allocator garbage-collects
  cached buffers, which is what biases the peak approximation above
  downward near the ceiling.

## Backend B: AMD APUs (ROCm)

### Un-declining the APU

The APU decline (`rocm.rs`: `cpu_cores_count > 0` fails the whole probe)
is replaced by classification: such a node becomes a **priced GPU
flagged `unified`** instead of a poison pill. This also un-sinks
dGPU+APU hosts — both GPUs become rows, index integrity is preserved
(the reason the decline had to be all-or-nothing disappears), and the
existing VRAM tie-break decides default placement between them.

**What counts as an APU (2026-10-04).** The probe uses HIP's own test for
`hipDeviceProp_t.integrated`: CLR sets it from ROCr's
`HSA_AMD_MEMORY_PROPERTY_AGENT_IS_APU` or a full-profile agent; ROCr sets the
first from libhsakmt's `Integrated`, which is amdgpu's
`AMDGPU_IDS_FLAGS_FUSION` (`AMD_IS_APU`) read with the `AMDGPU_INFO_DEV_INFO`
query on the render node, and the second when the GPU's KFD node has CPU
cores. So: APU flag, or CPU cores on the GPU node. CPU cores alone are not
enough: amdkfd builds every GPU node from a virtual CRAT
(`kfd_topology_add_device` → `kfd_create_vcrat_image_gpu`, which sets only
`CRAT_CU_FLAGS_GPU_PRESENT`), the only path since the ACPI CRAT reader was
removed with IOMMUv2 support (c99a2e7ae291, Linux 6.7), so a current APU's GPU
node reports `cpu_cores_count 0` beside a separate CPU node. The fixture is
built from that source, not from a hardware dump. If the query fails the
inventory is left unknown. The worker reports torch's `is_integrated`, and the
ledger logs one WARN per GPU when it disagrees.

### Readings

- **Total**: `mem_info_vram_total + mem_info_gtt_total`. The GTT files
  sit in the same sysfs directory the probe already reads; GTT is where
  ROCm allocations actually land on APUs once the carve-out fills, and on
  Strix Halo-class machines it is most of the usable memory.
- **Free**: `mem_info_vram_free-equivalent (total−used) +
  min(gtt_total − gtt_used, ram_available)` — GTT pages must come from
  RAM that actually exists right now, which is the unified clamp again.
- **Refresh**: `MemoryQuery::RocmSysfs` reads the two extra files for
  GPUs flagged unified. dGPU rows keep today's exact behaviour.
- **Worker per-process tier**: DRM fdinfo already carries
  `drm-memory-gtt` / `drm-resident-gtt` next to the VRAM counters the
  parser handles; on a unified-memory device the worker's own usage is
  vram + gtt. **DP-5 (decided) — how the worker knows the GPU is
  unified.** The worker has no inventory; the spawner (which already
  writes the pin env) sets `PANOPTIKON_UNIFIED_GPU` for replicas
  pinned to a unified-memory device. **As implemented**, the variable carries that
  GPU's **PCI address** rather than a bare `1`, and the worker acts on it
  only when it matches the address it resolved for itself: the pin is a
  belief about where the replica lands, and a wrong belief here would put two
  memory currencies under one authoritative label (see "As implemented"
  below). dGPU workers keep the vram-only arithmetic
  so their numbers do not shift.
- **Worker sample tier** (`free_source: "amdgpu-sysfs"`): same file pair
  extension under the same signal.

### Identity and keying

- Device keys: unchanged machinery. APUs are PCI devices; `unique_id` when
  the kernel fills it, `GPU-BDF-…` otherwise (a BC-250 will almost
  certainly key by BDF). Registration join by BDF works as on dGPUs.
- **Name (calibration key)**: must not embed the BIOS-configurable
  carve-out. `AMD gfx1151 APU (128 GB)` — gfx target + the word `APU` +
  **physical RAM** rounded to whole GB (`MemTotal`), which is the stable
  hardware fact. **DP-6 (decided)**: RAM stays in the name — capacity
  changes admission behaviour and the ROCm/MPS names both carry it; two
  Strix Halos with 32 vs 128 GB should not share ratchet anchors.
- **Registration cross-check**: HIP's `total_memory` on an APU may report
  the carve-out, the carve+GTT sum, or something else again — unverified.
  The cross-check accepts a worker total matching **either** the
  carve-out or the unified total, within the existing tolerance.
  Verifying which one HIP actually reports is a BC-250 field-pass item;
  the either-of check ships first so the mismatch cannot refuse
  admission while we find out.

### Failure modes

- The GTT spill regime is priced now (grants budget against carve+GTT and
  external RAM pressure), and the collapse detector covers what pricing
  misses. HSA/HIP OOM strings on APUs may differ from dGPU ones — a
  field-pass item; the substring classifier is data, easy to extend.
- The `HSA_OVERRIDE_GFX_VERSION` overrides BC-250-class hardware needs
  are user-managed env and pass through the worker env untouched — they
  affect kernel selection, not the sysfs facts this design reads.

### As implemented (2026-08-01)

Things this section left open, decided during implementation and hardened in
the review that followed:

- **DP-5's signal is the GPU's PCI address, not a flag.** The spawner knows
  which GPU a pin *named*; whether the replica came up on it is exactly the
  assumption the ROCm design cannot verify (KFD row order = HIP device
  order). A bare flag would therefore be a belief, and a wrong belief is
  expensive in both directions: a flagged worker that landed on a **dGPU**
  would add GTT to its free reading and report the sum under the
  authoritative `"amdgpu-sysfs"` label — phantom headroom, the one error the
  ledger cannot absorb — while an unflagged worker on the **APU** prices a
  64 GB GPU at its 512 MB carve-out and collapses to batch-1. So
  `PANOPTIKON_UNIFIED_GPU=<pci address>`, and the worker counts GTT only when
  that address is the one it resolved for itself. Mismatch, unparseable, or
  not yet identified → the discrete arithmetic, which is conservative both
  ways.
- **And the ledger checks the currency independently.** A free sample whose
  *own* `total_mb` disagrees with the GPU it was admitted under is
  discarded (once-per-replica WARN), because `external = total − free − ours`
  would otherwise turn the difference into headroom. It is a no-op for every
  well-behaved worker — NVML's total is the GPU's, MPS's *is* the adopted
  total (adoption runs first, in the same registration), a verified APU
  worker's is carve+GTT — and it does not depend on the worker cooperating,
  which the env-var check does.
- **Which total the placement tie-break compares.** An APU's admission total
  (carve+GTT) is not a like-for-like quantity against a dGPU's VRAM: the GTT
  half is borrowed from the RAM the OS and every other process are using, and
  ranking by it would hand default placement to the slower GPU on
  essentially every dGPU+APU host, since a Strix Halo's nominal budget dwarfs
  any consumer card's VRAM. `GpuInfo::placement_total_mb` therefore ranks a
  unified-memory device by its carve-out, the memory the operator gave the
  iGPU outright, so a 128 GB machine left at the 512 MB BIOS default ranks
  below any larger discrete card. This is placement only: the APU is fully
  priced against carve+GTT either way, and a `devices` pin still selects it.
- **The name's RAM figure is `MemTotal` + the carve-out, rounded up to 4 GiB.**
  Firmware reserves the UMA carve-out before the kernel counts memory, so it
  is *missing* from `MemTotal` — and taking `MemTotal` raw would embed the
  BIOS setting negatively, splitting a machine's profiles the moment someone
  changed it, which is the one thing DP-6 exists to prevent. Adding it back
  cancels that knob; the 4 GiB grid cancels the *other* reservations
  (firmware/ACPI maps, `crashkernel=`, kernel text — 1.5–2 GiB in practice and
  not constant across kernels or boot parameters), which would otherwise name
  a 128 GiB machine `(126 GB)` today and `(127 GB)` after an update. Budgets
  are untouched: this is the calibration key and nothing else.
- **DP-4's total adoption is scoped out of this backend.** Adoption is for a
  GPU whose real total nothing but the worker can read; an APU's comes from
  amdgpu's own counters, while HIP may well report its carve-out — a figure
  inside the sanity bound that would replace a 64 GB budget with 512 MB. The
  ledger's adoption path therefore requires the single GPU to carry **no PCI
  address**, which is true of the MPS device and never of an APU. The either-of
  cross-check is what handles the same uncertainty here instead.
- **The either-of window is bounded at both ends.** It is the *only* place the
  unknown HIP total is tolerated — it identifies the GPU, it never re-prices
  it — and a figure matching neither candidate is refused exactly as on a
  dGPU. Two hardenings: a reported `0` is refused outright on every GPU (it
  is the shape of a driver that answered without knowing), and the tolerance
  is `max(5%, min(512 MB, figure/4))` so a 512 MB carve-out admits ±128 MB
  rather than the ±100% the flat 512 MB floor would have allowed. Nothing
  moves at dGPU scale.
- **A tripwire for the hosts this newly puts on the pinned path.** Un-declining
  the APU turns previously-unpinned dGPU+iGPU desktops into two-row hosts with
  `HIP_VISIBLE_DEVICES=<row>` pins, and if ROCm does not enumerate the iGPU
  that index names nothing and the impl silently runs on the CPU. A worker
  the orchestrator placed (`PANOPTIKON_DEVICE_PIN` — distinct from the
  visibility variable, which an operator may also have set to mean the
  opposite) that finds torch enumerating **no devices** now fails its load
  with an actionable error naming the pin, which the orchestrator surfaces as
  an ordinary model-load failure (fail-fast) rather than serving
  twenty-times-slower results.

## Backend C: CPU

**DP-7 (decided) — CPU is priced**, last in the rollout. By the time MPS
and APU land, a CPU device is almost free: it is the unified model with
`pool_free` undefined (free = `ram_available` alone) and RSS as the
footprint currency. The rejected alternative — fixed registry defaults
plus the widened OOM backstop — would leave "auto works everywhere"
carrying a footnote forever, and the footnote is the whole complaint.

- **Device**: constant key `CPU`, one per host. Name for calibration:
  `CPU (64 GB)` (physical RAM rounded; the ISA/AVX level is captured
  indirectly by `platform` + `torch` in the key already). Backend key
  stays `"cpu"`.
- **Total**: physical RAM. **DP-8 (decided) — no default ceiling.** A RAM
  OOM is a process kill, not a catchable exception, so the CPU device keeps
  a reserve of a tenth of RAM (at most 16 GiB; at least 2 GiB, or a quarter
  of RAM under 8 GiB) that no setting lowers. `cap_fraction` is off by
  default, as on every device; the reserve, the live free reading and the
  worker's per-batch clamp already bound what a batch takes. The worker's
  clamp keeps the same reserve, and on Linux workers are the kernel's first
  out-of-memory victim (docs/batch-calibration-design.md, "Host RAM on the
  CPU device").
- **Worker readings**: `free_source: "ram"` (`psutil.virtual_memory()`);
  base = RSS at load end minus RSS at spawn (`base_method: "rss"`); batch
  peaks from the OS high-water mark (`VmHWM` on Linux, `peak_wset` via
  psutil on Windows, `ru_maxrss` on macOS) — real peaks, unlike MPS.
  RSS is pool-like (allocators rarely return pages), which is the
  property the fit machinery expects.
- **Device coherence**: an orchestrator pricing a host as CPU must
  guarantee workers *run* on CPU. Today `utils.get_device()` probes
  cuda → mps → cpu regardless of what the orchestrator thinks (an
  `accelerator = "cpu"` Mac would run on MPS while being priced as CPU).
  The spawner sets `INFERIO_DEVICE=cpu` on workers of a CPU-priced host
  and `get_device()` honours it first. This closes the same hole for
  "CPU host that happens to have an NVIDIA card".

### As implemented (2026-08-01)

- **When the CPU device exists: exactly when the resolved accelerator is
  `cpu`.** This is the decision the section above leaves open, and it is
  stronger than it looks because of what `http.rs` resolves that accelerator
  *from* — the setup sentinel's `extra=` line, i.e. which torch wheels are
  actually installed, falling back to config resolution only for a
  user-managed interpreter. So `Cpu` at the probe means either the user asked
  for CPU and got the CPU wheels, or `auto` found no NVIDIA and no ROCm
  evidence at all (`setup::decide_accelerator`) — and in both cases torch has
  no accelerator to use. Nothing else produces the GPU: an
  `Accelerator::Cuda` host whose nvidia-smi is missing, wedged or unparseable
  keeps today's *unknown-inventory* behaviour (unpriced, plus the startup
  WARN) rather than becoming CPU-priced, because a CUDA torch is what is
  installed there and its workers do run on the GPU. Pricing them against RAM
  would budget the wrong memory entirely, which is worse than not budgeting.
- **Superseded (2026-09-17) — the CPU device exists on every host.** A worker
  may run on the CPU on any host (a CPU interpreter on a box with an NVIDIA
  driver, an impl with no torch, a model pinned to `cpu`), so the device is
  now seeded beside whatever accelerators the probe found, with its own
  backend and its own `cap_fraction` regime, and a replica is placed on it by
  the `device_kind` its **load report** names rather than by the accelerator
  the host resolved for itself. The resolved accelerator still decides
  everything else this section says: which wheels are installed, which backend
  the *accelerators* are priced through, and — through `worker_env` — whether
  every worker gets `INFERIO_DEVICE=cpu`. See
  docs/batch-calibration-design.md "Device kinds on one host, and the CPU
  device".
- **…which supersedes "an explicit `cpu` host with an NVIDIA card keeps
  nvidia-smi's capability filtering"** (the rule `gpu.rs::probe` carried since
  Package 1). Such a host now takes the CPU device *and* has its workers pinned
  to the CPU device, so the overlay it loses was gating models on a GPU its
  CPU-only torch cannot address; the capability view degrades to the same
  "unknown" every other non-CUDA host already has, where the Python impls'
  load-time guard is the backstop. The test that encoded the old rule
  (`the_probe_dispatches_on_the_resolved_accelerator`) was updated and now
  states the new one.
- **The worker's signal is the marker, never the absence of an accelerator.**
  `INFERIO_DEVICE=cpu` does both jobs — `get_device()` honours it, and
  `memory.py` reads it as "this replica's currency is RAM" — and the tempting
  second condition ("no CUDA, no HIP, no MPS facts") was rejected. That shape
  also describes a remote-API impl, a `none`-class model and any pre-load
  reading on a *CUDA* host, all of which would then report host RAM under a
  label consumers treat as authoritative against a GPU whose total is a
  card's VRAM. How a host was priced is a fact only the orchestrator has. The
  corollary is that the `"ram"` tier is tried **first** rather than last: on a
  host the orchestrator has priced as CPU, an NVML that happens to work must
  not answer for a GPU nothing is running on.
- **Base is the load *window*'s RSS growth, not growth since spawn.** The
  section above says "RSS at load end minus RSS at spawn". There is no spawn
  baseline: `memory.py` may not import psutil at module import (its
  stdlib-only rule), and more importantly a spawn baseline would charge a
  worker's *second* load the first model's residency — the absolute-versus-
  windowed confusion the fdinfo tier already documents. `begin_load` is where
  every other tier's "before" is taken, so this measures the same window. Both
  ends of that delta are the **live** resident set, not the high-water (the
  worker's "peak allocated" slot is the live figure on this backend, as it is
  on MPS), so a resident set that *fell* between loads — an unload that really
  did return pages — lowers both ends equally and cannot leak into the next
  load's base. The lifetime high-water is the *pool* baseline
  (`reserved_at_load_mb`), which is the reading a returned page does make
  stale; what that costs is analysed in the peak-as-pool bullet below, and it
  is a property of the fit rather than of the base.
- **The OS high-water is reported as the *pool*, not as a per-batch peak.**
  `VmHWM` / `peak_wset` / `ru_maxrss` are real peaks — the kernel records them
  as they happen, so unlike MPS nothing is lost between samples — but no
  platform offers a reset, so they are monotone for the process's whole life.
  That is exactly the CUDA caching allocator pool's shape, so mapping them
  onto `reserved`/`peak_reserved` (with live RSS as `allocated`) keeps
  `peak > before` meaning "this batch grew the envelope", and with it the
  knee's warm/high-water split and the WDDM comparator. The cost fit
  regresses `peak_allocated − allocated_at_load`, which is *not* the pool
  delta: both of its terms are live resident-set readings, the peak sampled
  every 20 ms while the batch runs (see the bullet below). The alternative — RSS as the pool, high-water as the peak — would have made
  every batch look pool-growing (a high-water is never below a live reading)
  and starved the knee of samples entirely. Units
  differ per platform and are normalised at the reader (`ru_maxrss` is bytes
  on macOS, KiB elsewhere).

  **The fit is on sampled live RSS, not on the pool (2026-09-16).** Pricing
  the fit on the high-water was tried and measured: because it includes the
  load's own transient and never resets, a batch that stays under it reports a
  delta of **0**, and on the CPU device `clip/ViT-B-32_openai` reported 0 at
  seven of its eight rungs, fitted a zero slope, and left all 15 grants
  `pre_fit` charging the whole ~72 GB share, so nothing else could be admitted
  for the job's length — the exact failure this section had
  predicted for the *other* mapping. So `peak_allocated` is now the in-batch
  maximum of the live resident set, polled every `MPS_SAMPLE_SECONDS` (20 ms)
  by the MPS sampler's sibling (`_RssPeakSampler` in `memory.py`), and
  `allocated_at_load` is the live RSS at load end rather than the high-water. The pool figures are
  unchanged and keep their two jobs, the warm/high-water split and the pool
  margin. They are no longer the ledger's footprint for a CPU replica: with
  the heap trimmed after every batch the high-water is mostly memory already
  back in the free reading, so charging it counted that memory twice, once
  as ours and once as room for the next grant. The footprint is the live
  resident set (docs/batch-calibration-design.md, "Host RAM on the CPU
  device"). The cost is one polling thread per batch on a CPU worker, and the
  risk is a spike shorter than the interval — the same trade MPS already
  makes, bounded there and here by the pool figures and the free reading.
  On Linux the worker also resets `VmHWM` at batch start and takes the larger
  of it and the sampler, which narrows that gap there; the lifetime peak it
  reports as `reserved` keeps the peaks the resets removed.

  **What the RSS basis does *not* price cleanly: glibc hysteresis.** The
  resident set is not a per-batch counter, so a batch following a larger one
  can read back the larger one's footprint: glibc raises its dynamic mmap
  threshold each time a large mmap'd block is freed and then retains those
  pages in the arena, and the effect was measured at **1.88×** on this
  currency (16 units after 32 reported a delta of 545 MiB against 289 on the
  way up, with live RSS unmoved). In that test, fixing both glibc
  thresholds at 128 KiB held the floor at 678 MiB and reproduced every
  size to within 4 MiB. Without fixed thresholds the fit's free intercept
  and `residual_mb` absorbed much of the over-read, with at most 7% slope
  error in the original measurements.

  The CPU arm of `accelerator_env.rs` now defaults to
  `MALLOC_MMAP_THRESHOLD_=16777216` and `MALLOC_TRIM_THRESHOLD_=16777216`
  (16 MiB), preserving each operator override independently. In a later
  OpenCLIP ViT-B-32 CPU test, the price at 16 images immediately after
  32 stayed within 2 MiB of the ascent at both fixed settings. The
  16 MiB setting reduced prediction time but increased peak RSS.
  Setting both variables to `131072` restores the smaller thresholds.
  These settings apply to glibc. See the
  [CPU measurements](batch-calibration-design.md).
- **DP-4 adoption is scoped by the backend, not only by the absent address.**
  A CPU device matches every structural condition the adoption path had — one
  GPU, unified, no PCI address, and a worker reporting neither UUID nor
  address — so the ledger now carries `adopts_worker_total`, set from
  `GpuInventory::adopts_worker_total()` and true on MPS alone. A CPU device's
  total is physical RAM, read from the kernel at probe time; the worker's
  psutil figure is a second reading of a settled fact, and letting it adopt
  would log a re-adoption every time the two rounded differently.
- **DP-8: a configured ceiling applies, none is shipped.** Both
  `[inference_local.vram] cap_fraction` and
  `[inference_local.vram.gpu."CPU"] cap_fraction` cap the CPU device (on a
  CPU host they are the same statement, the CPU device being the only one).
- **`windows-sys` gained one feature, and no new crate.**
  `Win32_System_SystemInformation` for `GlobalMemoryStatusEx`; the crate was
  already a direct Windows dependency for job objects and `LockFileEx`.
- **The device is bounded by the cgroup limit, on both sides of the wire.**
  Neither `/proc/meminfo` nor `psutil.virtual_memory()` is namespaced, so a
  container under `--memory 16g` read the machine and priced itself at 5.89x
  what the kernel would let it have. `cpu.rs` and `memory.py` now take the
  same two readings from the same files — v2's `memory.max`/`memory.current`,
  v1's `memory.limit_in_bytes`/`memory.usage_in_bytes` — with `used` less the
  reclaimable page cache (`active_file + inactive_file`, the reclaim
  algorithm's own file LRU lists and the two counters `MemAvailable` credits
  on the host side; `inactive_file` alone missed a measured `active_file
  543 MB`). They must agree: the ledger's registration cross-check compares
  the worker's total against the device's, and a divergent worker is
  dispatched with no admission at all — no grants, no ramp, no store.
  On cgroup v2, both readers follow
  `/proc/self/cgroup` from the process’s own group to the visible mount root.
  Each finite `memory.max` bounds capacity. The smallest remaining room
  across those groups bounds free RAM. For example, a 6 GiB scope with
  1 GiB in use has only 2 GiB available if its 8 GiB parent slice has a
  6 GiB working set. Limits above the visible mount still cannot be read.
  An unreadable or out-of-namespace membership falls back to the mount
  root, as does cgroup v1. Device capacity stays fixed at probe time.
  A live change to the limit updates the free reading, and a restart
  refreshes capacity.
- **The GPU name rounds up to a 4 GiB grid**, reusing `rocm.rs`'s
  `capacity_gb_up_4` rather than the nearest-GiB rule MPS uses. What every OS
  calls "total RAM" is what it could count after firmware reservations —
  1.5–2 GiB on a real machine, and not constant across a kernel update or a
  `crashkernel=` change — so a finer grid would rename a 64 GiB box `(63 GB)`
  today and `(64 GB)` tomorrow and orphan its profiles. Budgets are untouched;
  this is the calibration key only. (MPS keeps nearest-GiB because `hw.memsize`
  is the hardware figure, not a post-reservation count.)

## Calibration keying summary

| Host | `platform` | `backend` | `arch` (profile key) | `gpu` (provenance) | Device key (budgets) |
|---|---|---|---|---|---|
| Linux/Windows + NVIDIA | os | `cuda` | `sm_120` | nvidia-smi name | `GPU-<uuid>` |
| Linux + AMD dGPU | `linux` | `rocm` | `gfx1100` | `AMD gfx1100 (24 GB)` | `GPU-<unique_id>` / `GPU-BDF-…` |
| Linux + AMD APU | `linux` | `rocm` | `gfx1151` | `AMD gfx1151 APU (128 GB)` | `GPU-<unique_id>` / `GPU-BDF-…` |
| Apple Silicon | `macos` | `mps` *(new)* | `apple-m3` | `Apple M3 Max (128 GB)` | `GPU-MPS` *(constant)* |
| CPU-only | os | `cpu` | `cpu` | `CPU (64 GB)` | `CPU` *(constant)* |

The profile key is the **architecture**, not the card: kernel choice follows
compute capability, so every SKU of one architecture shares an entry, and the
name it was first measured on rides along as provenance (see
docs/batch-calibration-design.md, "File format"). The host derives the
architecture itself on CUDA, ROCm and recognized Apple chips. On CPU
and unrecognized hardware the first load report supplies `gpu_arch`.

No existing key changes meaning; `mps` splits out of `cpu` before any Mac
ever persisted a profile (nothing registers on MPS today, so nothing was
written — the collision the `http.rs` comment tracks never materialised).

## Wire protocol additions

Documented in `docs/inferio-worker-protocol.md` when implemented:

- `free_source`: new values `"mps"`, `"ram"`; `"amdgpu-sysfs"` unchanged
  but GTT-inclusive on a worker-verified unified-memory device
  (`PANOPTIKON_UNIFIED_GPU` naming that GPU's PCI address).
- `base_method`: new values `"mps"`, `"rss"`.
- Later additions that touch these backends (the strict-overcommit bound on
  `"ram"`, `rss_before_mb`, the per-batch `VmHWM` reset) are in the protocol
  doc's "Memory sensing" tables.
- `gpu_total_mb`: on MPS = recommended-max; on APUs = whatever HIP
  reports (cross-checked either-of, see above).
- No new message types, no schema break: every field is additive and
  optional, per the protocol's existing rule.

## What stays unpriced (and is now said out loud)

Ambient visibility restrictions, partitioned MI300s, unknown inventories,
remote-API impls, `none`-class models, Intel Macs, Jetson, DirectML.
The README gains a short support-matrix table — *calibrated* /
*backstopped only* / *out of scope* — so the coherence claim is explicit
and its boundary is a documented decision instead of an emergent one.

**As implemented (2026-08-01)**: the table lives in `panoptikon/README.md`
under "Where automatic batch sizing applies", immediately after the
`[inference_local.vram]` reference it qualifies, rather than in the root
README — that is where the budgets, the device keys and the ROCm caveats
already are, and the table has to be read against them. Adding it also
retired the ROCm section's now-false "APUs and iGPUs are not priced at all"
bullet, which backend B superseded without updating the prose.

## Testing and validation

- **Unit/fixture** (runs everywhere, no hardware): a fake `torch.mps`
  namespace drives the MPS tiers exactly as the fake `torch.cuda` does
  today; APU fixtures extend the existing sysfs trees with
  `mem_info_gtt_*` files and fdinfo GTT lines; RAM readings are
  monkeypatched. Rust: probe fixtures for the APU row (flagged, not
  declined), dGPU+APU index integrity, MPS refresh clamps, total
  adoption (seed → authoritative report, sanity bounds, a report above
  `hw.memsize` kept out), CPU device construction.
- **CI**: prerequisite is the 3-OS test workflow (separate task, already
  agreed). Once it exists, the macOS arm64 runners have working MPS —
  add one *real-silicon* smoke: install torch, allocate, verify the
  worker reports `free_source: "mps"` with sane magnitudes and that
  `empty_cache` moves `driver_allocated`. This is coverage ROCm never
  had; use it.
- **Field passes** (the two machines that motivated this doc):
  - *M3 Max 128 GB*: watermark env semantics and default value on the
    shipped torch — **both** ratios, since the spawner now pins the low
    one alongside the high one (torch asserts `high >= low` at allocator
    init, so an ambient user-set low above 1.0 would hard-fail every
    worker; confirm the assertion's form and that 1.0/1.0 is accepted);
    how much the near-ceiling **GC bias** costs — the MPS allocator
    releases cached buffers when an allocation crosses the low watermark,
    so `driver_allocated_memory()` read after a batch that ran close to
    the budget can sit below the true peak, which is the one place the
    monotone-pool approximation understates cost (measure a deliberate
    near-budget batch against a small one); recommended-max adoption on a
    machine with a raised wired limit (this one runs ≈90 %, so the seed is
    ~15 points low and the adoption path is exercised for real), plus
    *re-adoption*: raise `iogpu.wired_limit_mb` with the gateway running
    and confirm the next load re-adopts instead of being refused. Note what
    the window between the two looks like, and that it is accepted: a
    wired-limit change re-prices the GPU at the next model **(re)load**,
    and until one happens the running replicas' samples now disagree with the
    GPU's total and are dropped by the currency check, so the GPU prices
    off the orchestrator's own refresh (which reads RAM statistics and is
    unaffected) plus a one-off WARN per replica. Safe — the stale total is
    the *lower* one after a raise — and self-correcting at the next load;
    end-to-end
    grants/ratchet/knee on CLIP + mpnet; jetsam behaviour
    under deliberate over-budget (does DP-2's death-negative fire);
    compression-regime collapse detection (over-allocate, watch for the
    flag).
  - *BC-250*: KFD topology shape (`unique_id` present? `cpu_cores_count`
    value?); what HIP reports as `total_memory`; GTT spill behaviour
    (crisp error vs slowdown, OOM string forms); fdinfo GTT counter
    names on its kernel; end-to-end grants with the unified total. Plus
    one the naming rule turns up: **a GPU whose memory the driver carves
    out rather than the BIOS** (the BC-250's 16 GB of GDDR6 is the GPU's
    own, not system RAM taken from the OS) does not fit the
    `MemTotal + carve-out = physical RAM` identity — the sum would count
    that memory twice, overstating the name's capacity, and it can move
    with the driver's memory mode. The name is deterministic per machine
    either way, so nothing mis-prices; what a field pass has to say is
    whether such a GPU names itself something an operator would find
    absurd, in which case the capacity term needs a per-shape rule rather
    than one arithmetic.
- **Honest limits.** Three of these were measured on an M3 Max (128 GB,
  macOS 26.6.1, torch 2.7.1) on 2026-09-06 and are no longer open:
  - *Was `ram_available` optimistic under pressure?* **Yes, and badly.**
    `free + inactive` — what both sides read — rose **11 888 MiB in 167.5 s
    (4.2 GiB/min)** while a hog held a constant 61 440 MiB and released
    nothing, because macOS ages still-held anonymous pages onto the inactive
    queue; the ledger priced 37–51 GiB of an 89 600 MiB hog and let the
    external term reach 0 with the hog still up. The containment named here
    (margin lever, collapse detector) never fired, because nothing was
    compressed or swapped — the machine was not under pressure, the reading
    was wrong. Fixed by the counter formula above, on both sides.
  - *Peak approximation quality.* **−18.0 % worst case** (16 460 read back
    against 20 064 sampled at 20 ms, wd-vit batch 128; −6.2 % on a batch held
    at 80 % of the ceiling; −0.05 % on a small one). Fixed by sampling.
  - *Watermark default drift.* The M3 Max accepted the pinned 1.0/1.0 with no
    allocator-init assertion, and torch's ambient default was unset. What the
    pin does **not** do is make the ceiling equal free RAM: the allocator
    refuses against `recommended_max × ratio` minus its own pool, which is
    why the out-of-memory comparand above is that figure.
  - Still open: HIP totals on APUs, and the wired-limit re-adoption path
    (needs `sudo` on someone's Mac).
- **Honest limit added by backend C: Windows `peak_wset`.** The peak *working
  set* is not the peak commit. Windows trims a process's working set under
  system memory pressure, and the high-water is of the trimmed series, so on a
  loaded machine the figure can sit below what the process actually held —
  under-stating cost, which is the direction that matters. `max(peak, rss)`
  bounds it from below and no further. `psutil.memory_full_info()`'s
  `peak_pagefile` (peak commit charge) is the alternative and would not have
  that failure mode, at the cost of a heavier call per batch and a second
  quantity to reconcile with Linux's `VmHWM`. **Field-pass item**: on a
  Windows box, run a large batch while another process forces working-set
  trimming and compare `peak_wset` against `peak_pagefile` across the batch.
  If they diverge materially, switch the Windows reader — the mapping in
  `ram_pool_mb` is the only thing that changes.

## Rollout

1. ✅ **MPS** — smallest surface (one synthetic device, no pinning, no
   multi-device), best verification story (CI silicon + the M3 Max), and
   the largest unpriced user base. Ships with the OOM-classifier
   widening (which incidentally hardens CPU) and the trim extension.
2. ✅ **APU** — extends existing ROCm machinery (probe row flag, two extra
   sysfs files, fdinfo GTT, spawner flag); validation on the BC-250 is still
   outstanding, and every claim about what HIP reports there remains a
   fixture-level claim.
3. ✅ **CPU** — the degenerate instantiation, plus `INFERIO_DEVICE`
   coherence; by now it is mostly configuration of existing parts. It is also
   the only one of the three that runs on hardware anyone has: every dev box
   and every CI runner is a CPU host the moment its accelerator resolves to
   `cpu`.

Each step is independently shippable; no config or DB migration is
needed at any step (new backends only add keys and enum variants; absent
config keys track serde defaults per the config-authoring rules).

## Decisions

All decided 2026-08-01. DP-3 and DP-4 differ from the draft's
recommendation (amended in review).

| DP | Question | Decision |
|---|---|---|
| 1 | Unified-specific default margin? | No — shipped defaults + RAM-clamped free |
| 2 | Worker death mid-window = negative sample? | Yes, unified-memory devices only |
| 3 | When does Apple Silicon run on CPU? | **Only** on explicit `accelerator = "cpu"`; everything else (auto, `extra=cpu` sentinel, missing sentinel, explicit `cuda`) resolves to MPS |
| 4 | Orchestrator source for MPS total | Seed `hw.memsize × 0.75`; worker's `recommended_max_memory` figure is **authoritative** on first report, sanity-bounded by `(0, hw.memsize]` only — no proximity window (raised wired limits are legitimate and common). A later sane figure outside the cross-check tolerance re-adopts rather than refusing the replica |
| 5 | Worker's unified-memory-device signal | Spawner env `PANOPTIKON_UNIFIED_GPU`; **as implemented** it carries the GPU's PCI address and the worker acts on it only when that is the GPU it resolved for itself |
| 6 | RAM capacity in APU calibration name | Yes — `AMD gfx1151 APU (128 GB)` |
| 7 | Price CPU at all | Yes, last |
| 8 | CPU default ceiling | None; the RAM reserve is kept whatever the settings |
