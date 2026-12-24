//! Per-device memory ledger: the orchestrator's budget arbiter. A device is
//! one GPU, the unified memory of an APU or Apple Silicon host, or host RAM
//! (the `CPU` device). Per device it tracks each resident's footprint, every
//! outstanding grant and load reservation, and the freshest free reading, and
//! hands out grants: reservations, not estimates, so two replicas never claim
//! the same headroom. All figures are MiB in the driver's currency. See
//! docs/batch-calibration-design.md, "Where each piece runs" and "Grant sizing
//! and packing".
//!
//! ```text
//! growth(w)    = max(0, reserved(w) − reserved_at_load(w))
//! footprint(w) = base(w) + growth(w)
//! charge(w)    = footprint(w) + max(0, Σ grants(w) − growth(w))
//! external     = max(0, total − free − Σ footprint(our workers))
//! limit        = min(partition − reserve(partition), # explicit cap only
//!                   total − external − reserve(total))
//! headroom     = limit − Σ charge(w) − Σ load_reservations  # may go negative
//! room(w)      = headroom + max(0, growth(w) − Σ grants(w))
//! price(u)     = pool margin × (max(0, intercept) + slope × u)
//! grant        = min(room(w) share, batch size, priced window content)
//! ```
//!
//! On the CPU device `reserved` is the live resident set and no growth is
//! reusable: `charge(w) = footprint(w) + Σ grants(w)` and `room(w) = headroom`.
//! Its reserve is never below [`cpu::ram_reserve_mb`], nor is an APU's or, on
//! a Mac, the MPS device's. A likely memory kill there or with host RAM
//! booked temporarily halves the unit budget for this model and device
//! ([`VramLedger::note_death_locked`]).
//!
//! A worker with no reported base contributes only growth; the rest of its
//! memory reads as `external`. The batch size moves only on measured rates
//! ([`VramLedger::note_gain_locked`]), and a unit budget never exceeds
//! [`RATCHET_FACTOR`] × the anchor (the largest clean batch run here, or
//! claimed by a profile). A matched profile seeds the fit, base and working
//! size and, if it carries a fit, the anchor as a seeded claim; only a local
//! one seeds the sample ring and the wait for the next trial. Deflation, a
//! trial in progress and grants are never persisted.
//! A replica on a GPU with its own memory also books its host RAM on the CPU
//! device, which caps its grant ([`VramLedger::ram_ceiling_locked`]).
//!
//! Locking: one `StdMutex` around all state, never held across an await.
//! Store writes and the registration, grant and settle log lines happen after
//! it is dropped; other paths log under it. Driver refreshes run on
//! `spawn_blocking`.
//!
//! Submodules: `registration` (placing workers), `grants` (issue and settle),
//! `headroom` (budget arithmetic), `external_memory` (free readings),
//! `load_reservations`, `measurements` (ingest), `ramp` (batch size), `oom`,
//! `trims`, `calibration_store`, `health`.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::config::BatchSizing;

use super::calibration::{
    CalibrationProfiles, DeviceMargin, ProfileQuery, ProfileSeed, ProfileUpdate, TrialCadence,
};
use super::cost::{CostAggregation, CostDimension, CostUnit, SEED_BUDGET_MB};
use super::gpu::{GpuInventory, GpuMemory, GttBasis, MemoryQuery as GpuMemoryQuery};
use super::worker::{
    BatchMeasurement, LoadReport, MemorySample, OomClass, TelemetryHandle, TrimReply,
};
use super::{cpu, gpu, mps, worker};

mod calibration_store;
mod external_memory;
mod grants;
mod headroom;
mod health;
mod load_reservations;
mod measurements;
mod oom;
mod ramp;
mod registration;
#[cfg(test)]
mod test_hooks;
mod trims;

#[cfg(test)]
use calibration_store::persistable_anchor;
pub use grants::{Grant, GrantToken, WindowUnits};
pub use health::GpuBudgetHealth;
pub(crate) use health::publish_adopted_totals;
pub use load_reservations::{LoadReservation, OversizedLoad};
use measurements::ShapeCeilingEvent;
pub(super) use measurements::push_fit_sample;
use oom::DeathNegative;
#[cfg(test)]
pub use oom::message_reports_oom;
pub use oom::{ErrorFrameOom, UnrunnableReplica, message_oom_tier};
use ramp::{admitted_units, deflation_cap, median};
pub use registration::Admission;
use registration::GpuLog;
pub use trims::TrimRequest;

/// Default margin over other processes' usage (the desktop lever):
/// `limit = total − external × (1 + margin)`.
pub const DEFAULT_MARGIN: f64 = 0.10;

/// Cap on the reserve when the user set no margin, and the whole reserve on a
/// CUDA GPU that spills to system RAM; a user margin is uncapped. See
/// docs/batch-calibration-design.md, "The reserve, and why an unset margin is
/// not the same as `margin = 0.10`".
pub const DEFAULT_RESERVE_CAP_MB: u64 = 1024;

/// The least an unset margin reserves on a GPU other than Apple's, as a
/// fraction of the card, itself at most [`DEFAULT_RESERVE_CAP_MB`]. On a
/// card with little other usage the default fraction reserves almost
/// nothing, and a batch priced to the room then runs at the card's physical
/// limit.
pub const DEFAULT_RESERVE_FLOOR_FRACTION: f64 = 0.03;

/// Base reserved for a load no measurement or profile knows. Erring high only
/// shrinks concurrent grants while the load runs.
pub const CONSERVATIVE_BASE_MB: u64 = 4096;

/// Floor of [`total_tolerance_mb`]: two drivers never report a device's total
/// identically.
const TOTAL_MEMORY_TOLERANCE_MB: u64 = 512;

/// Tolerance between two readings of a device's total: 5 %, floored at
/// [`TOTAL_MEMORY_TOLERANCE_MB`] but at most a quarter of `mb`.
fn total_tolerance_mb(mb: u64) -> u64 {
    (mb / 20).max(TOTAL_MEMORY_TOLERANCE_MB.min(mb / 4))
}

/// Whether `reported` describes `figure` within [`total_tolerance_mb`].
fn totals_agree(figure: u64, reported: u64) -> bool {
    reported.abs_diff(figure) <= total_tolerance_mb(figure)
}

/// Pre-fit contention floor per hungry worker: with no slope, one seed batch
/// cannot be priced.
pub const SEED_BATCH_FLOOR_MB: u64 = 256;

/// Pre-fit, one unit is priced at `max(SEED_BATCH_FLOOR_MB, base / this)`:
/// the flat floor alone under-prices a large model, the whole base condemns
/// replicas that have room.
const PRE_FIT_ONE_UNIT_BASE_DIVISOR: u64 = 8;

/// Age at which a free reading is refreshed by a live driver query.
pub const EXTERNAL_SAMPLE_MAX_AGE: Duration = Duration::from_secs(10);

/// Consecutive clean windows that repay one level of deflation. The wait
/// doubles each time the size it gives back fails again.
pub const CLEAN_WINDOWS_TO_RESTORE: u32 = 3;

/// Doublings of [`CLEAN_WINDOWS_TO_RESTORE`]: at most 48 windows.
const RESTORE_MAX_DOUBLINGS: u32 = 4;

/// Consecutive one-item windows that ran out of memory with less room than
/// one item, after which a replica is declared unable to run on this GPU.
pub const OOM_WINDOWS_AT_FLOOR: u32 = CLEAN_WINDOWS_TO_RESTORE;

/// The same limit for crashes of a model that has already answered, unless
/// the OS killed it: a few inputs in a row may each crash it.
pub const CRASHES_AFTER_WORK: u32 = 10;

/// How long failures count toward a verdict against a model
/// ([`OOM_WINDOWS_AT_FLOOR`]). Also the default ceiling of the load-failure
/// cooldown, which is how long the verdict refuses its loads.
pub const DEATH_VERDICT_LAPSE: Duration = Duration::from_secs(300);

/// The refusal after a GPU ran out of memory at one item: another program or
/// an idle model may give the memory back within seconds. Each further one
/// is twice as long, until [`DEATH_VERDICT_LAPSE`] passes without any.
pub const OOM_REFUSAL: Duration = Duration::from_secs(2);

/// Wall time with no window granted that repays one level of deflation, for
/// a replica too idle to earn clean windows.
pub const DEFLATION_REPAY_SECS: Duration = TRIM_DEBOUNCE;

/// Extrapolation ratchet: a unit budget never exceeds this times the anchor
/// ([`ModelCalibration::max_units_measured`]).
pub const RATCHET_FACTOR: u64 = 2;

/// Minimum fit samples before a fit is attempted at all.
pub const MIN_FIT_SAMPLES: usize = 3;

/// A batch size whose rate is at least this fraction of the best rate measured
/// is as good as the best: the working size grows only for more, per doubling.
pub const KNEE_RATIO: f64 = 0.95;

/// How much faster each doubling must be for a larger working size on a
/// device whose memory is host RAM (the CPU, a Mac, an AMD APU), which other
/// programs need too.
pub const SHARED_RAM_GAIN: f64 = 1.15;

/// The same with [`BatchSizing::Throughput`], on every device. A smaller size
/// then has to be this close to the best as well.
pub const THROUGHPUT_GAIN: f64 = 1.02;

/// The working size shrinks to half while the best size measured, at most
/// twice the working size, is no faster than this. It is less than the gain
/// for growing, so that a rate that rises a few percent per doubling does not
/// walk down to one unit.
pub const EVEN_GAIN: f64 = 1.025;

/// A batch counts as one of a batch size when that size is at least this
/// fraction of it: up to 1.11x larger is the same size.
pub const SAME_SIZE_RATIO: f64 = 0.9;

/// Observations of one batch size the gain rule needs to read its rate: the
/// fewest a dispersion can be computed from.
pub const MIN_KNEE_BUCKET_SAMPLES: usize = 2;

/// Largest relative MAD (`MAD / median` of units/sec) the observations of
/// one batch size may have for their median to decide anything. The
/// accelerator default and floor; the CPU device ships
/// [`super::cpu::DEFAULT_KNEE_MAX_BUCKET_DISPERSION`]. See
/// docs/batch-calibration-design.md, "Batch size: what counts as a
/// measurement".
pub const KNEE_MAX_BUCKET_DISPERSION: f64 = 0.20;

/// Batches a replica must have run before its throughput stops counting as
/// warm-up, besides its first settled window. Covers a first window of one
/// small batch (ONNX Runtime on the CPU device warms up over several).
pub const KNEE_WARMUP_BATCHES: u64 = WINDOW_DEPTH_MULTIPLIER;

/// Observations of each of two batch sizes with which their median rates
/// are compared as they stand. With fewer, only a difference of more than
/// [`CLEAR_ERRORS`] standard errors decides. Also the observations a side
/// with which a working size a trial here placed is left for a larger one.
pub const CONFIRM_SAMPLES: usize = 12;

/// Standard errors of the difference between two sizes' rates that decide a
/// comparison on fewer than [`CONFIRM_SAMPLES`] observations a side.
pub const CLEAR_ERRORS: f64 = 4.0;

/// Standard errors by which a smaller size must be inside the band, on
/// [`CONFIRM_SAMPLES`] observations a side, for the working size to move
/// down to it. A move up takes [`CLEAR_ERRORS`], so a size at the band's
/// edge is not left and returned to as the observations scatter. Also the
/// gain that carries a trial on past a doubling without one.
pub const HOLD_ERRORS: f64 = 1.0;

/// The gain of one doubling for which a [`BatchSizing::Throughput`] trial goes
/// on to the next: below it the rate has stopped rising.
pub const TRIAL_STEP: f64 = 1.015;

/// Observations of each of two batch sizes with which a comparison that is
/// still undecided counts as not shown. They may come from more than one
/// run: a run that ends inside a trial stores them.
pub const TRIAL_SAMPLES: usize = 4 * CONFIRM_SAMPLES;

/// Windows a trial may run without a verdict before the comparison counts as
/// not shown: one observation a window on each side reaches
/// [`CONFIRM_SAMPLES`].
pub const TRIAL_WINDOWS: u32 = 2 * CONFIRM_SAMPLES as u32;

/// Minimum remaining work for starting a trial, in dispatch windows.
pub const PROBE_PAYBACK_WINDOWS: u64 = 16;

/// Windows at the working size after a trial that left it in place before
/// the next one, doubled by each further such trial [`RETEST_MAX_DOUBLINGS`]
/// times at most: 12, 24, … 384.
pub const RETEST_WINDOWS: u32 = 12;
pub const RETEST_MAX_DOUBLINGS: u32 = 5;

/// Fraction of its window's granted unit budget a batch must carry to count
/// as an observation of that size; below 1.0 because batches pack whole items. A
/// batch the next item would have pushed past the budget counts as well.
pub const FULL_BATCH_RATIO: f64 = 0.8;

/// Throughput observations kept per (model, GPU). Runtime-only.
const KNEE_RING: usize = 128;

/// On Metal a working size whose batches take fewer milliseconds than this
/// doubles without a trial, and no trial goes below it. Starting a batch and
/// compiling a graph for a new input shape (about 25 ms) make up most of such
/// a batch, and which shapes are new decides its rate, not its size.
const SHORT_BATCH_MS: f64 = 100.0;

/// Local clean fit samples that confirm a fit; below this the model's margin
/// is widened by [`UNCONFIRMED_MARGIN_BONUS`].
pub const LOCAL_CONFIRMATION_SAMPLES: u32 = 5;

/// Margin increment for an unconfirmed fit; additive, so it applies at
/// `margin = 0`.
pub const UNCONFIRMED_MARGIN_BONUS: f64 = 0.15;

/// Ceiling on the fit residual's (relative to base) margin increment.
pub const MAX_RESIDUAL_MARGIN: f64 = 0.25;

/// Clamp on the total margin increment; the configured margin is never
/// clamped.
pub const MAX_MARGIN_INCREMENT: f64 = 0.4;

/// A window is this many admitted batches deep, which also bounds a fatal
/// error's blast radius to one window.
pub const WINDOW_DEPTH_MULTIPLIER: u64 = 3;

/// Pool slack (`reserved − reserved_at_load`) an idle resident must hold to
/// be asked to trim. See docs/batch-calibration-design.md, "Trim for idle
/// residents".
pub const TRIM_SLACK_MB: u64 = 256;

/// Cooldown for repeated trim requests to the same replica.
pub const TRIM_DEBOUNCE: Duration = Duration::from_secs(30);

/// How long a resident must have held no grant to count as idle for a trim.
pub const IDLE_BEFORE_TRIM: Duration = Duration::from_secs(5);

/// Idle time (no grant, nothing queued) after which a replica's allocator
/// pool is released even if no neighbour is short. The weights stay.
pub const IDLE_POOL_RELEASE: Duration = Duration::from_secs(30);

/// Cap on undelivered trim requests.
const MAX_PENDING_TRIMS: usize = 32;

/// Idle releases one sweep may queue across all GPUs, so they cannot take
/// every [`MAX_PENDING_TRIMS`] slot from a squeeze.
const MAX_IDLE_TRIMS_PER_SWEEP: usize = 8;

/// Which rule asked for a trim, as a [`TrimRequest`] and its log line name it.
const TRIM_TRIGGER_SQUEEZED: &str = "squeezed";
const TRIM_TRIGGER_IDLE: &str = "idle";
const TRIM_TRIGGER_ALLOC_RETRIES: &str = "alloc_retries";
pub(in crate::inferio) const TRIM_TRIGGER_PRESSURE: &str = "memory_pressure";
pub(in crate::inferio) const TRIM_TRIGGER_TRIAL: &str = "trial_over";

/// A measurement's `regrow_after` for a release the host asked for (the
/// worker's own is `shrink`); only these reach `/health`.
const HOST_ASKED_RELEASE: &str = "trim";

/// Fit samples kept, one per distinct `units`, so Theil-Sen always has
/// distinct x values. Eviction ages them.
const FIT_RING: usize = 64;

/// Initial reserved / allocated ratio outside Metal, from large CUDA batches.
pub const POOL_MARGIN_DEFAULT: f64 = 1.25;

/// Floor on the pool margin: a grant never prices below what a batch
/// allocates.
pub const POOL_MARGIN_MIN: f64 = 1.0;

/// Ceiling on a learned pool margin, per allocator: where honest ratios end.
/// CUDA and HIP typically run at 1.2–1.4. Metal has measured up to 3.67.
pub const POOL_MARGIN_MAX_CUDA: f64 = 2.0;
pub const POOL_MARGIN_MAX_MPS: f64 = 4.0;

/// What a window at the limit of a device's room that ran out of memory or
/// spilled to system RAM raises the pool margin by ([`VramLedger::correct_low_price_locked`]): the next grant
/// in the same room is a tenth smaller.
pub const OOM_MARGIN_STEP: f64 = 1.1;

/// Maximum raises per (model, device) in one process. In one WD-ViT run
/// on an RX 6900 XT the pool ratio at 128 units ranged from 1.07 to 1.37.
/// Three 10% raises compound to 33.1%, subject to the allocator ceiling.
/// A later failure can still reflect an underestimated pool ratio.
pub const OOM_MARGIN_MAX_STEPS: u32 = 3;

/// A batch that spilled or outgrew its room shows that the stored price is too
/// low when it allocated this many MiB more, and this many times as much.
pub const LOW_PRICE_MIN_MB: f64 = 512.0;
pub const LOW_PRICE_RATIO: f64 = 1.25;

/// Allocated delta below which a batch's pool ratio is allocator granularity,
/// not a margin.
pub const POOL_MARGIN_MIN_DELTA_MB: u64 = 64;

/// The admission limits for one GPU, from `[inference_local.vram]`. Any value
/// must behave sensibly, not just the defaults.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct VramBudget {
    /// Margin over external usage. `None` (unset) is not [`DEFAULT_MARGIN`]:
    /// its reserve is also capped at [`DEFAULT_RESERVE_CAP_MB`] and, on a
    /// GPU other than Apple's, at least [`DEFAULT_RESERVE_FLOOR_FRACTION`]
    /// of the card.
    pub margin: Option<f64>,
    /// Optional admission limit as a fraction of total device capacity.
    pub cap_fraction: Option<f64>,
    /// Knee bucket-variance band; `None` takes the device kind's shipped one.
    pub knee_max_bucket_dispersion: Option<f64>,
    pub batch_sizing: BatchSizing,
}

impl VramBudget {
    /// The margin applied: the configured one, else [`DEFAULT_MARGIN`]; an
    /// invalid value becomes 0.0.
    pub fn margin_in_force(&self) -> f64 {
        match self.margin {
            Some(margin) if margin.is_finite() && margin >= 0.0 => margin,
            Some(_) => 0.0,
            None => DEFAULT_MARGIN,
        }
    }

    /// Reserve capped at [`DEFAULT_RESERVE_CAP_MB`]: the user set no margin.
    fn reserve_is_capped(&self) -> bool {
        self.margin.is_none()
    }

    /// The knee band applied; an invalid value becomes the accelerator default.
    pub fn knee_dispersion_in_force(&self) -> f64 {
        match self.knee_max_bucket_dispersion {
            Some(band) if band.is_finite() && band > 0.0 => band,
            _ => KNEE_MAX_BUCKET_DISPERSION,
        }
    }
}

/// The rule that produced a GPU's reserve, as `/health` and the grant log
/// name it.
pub const RESERVE_RULE_USER_MARGIN: &str = "user_margin";
pub const RESERVE_RULE_CAPPED_DEFAULT: &str = "capped_default";
pub const RESERVE_RULE_FLAT_DEFAULT: &str = "flat_default";
pub const RESERVE_RULE_GPU_FLOOR: &str = "gpu_floor";
pub const RESERVE_RULE_RAM_FLOOR: &str = "ram_floor";

/// Budget settings: a default plus per-GPU overrides keyed by UUID. Profiles
/// describe an architecture; a budget describes this host's use of one GPU.
#[derive(Debug, Clone, Default)]
pub struct VramBudgets {
    pub default: VramBudget,
    per_gpu: HashMap<String, VramBudget>,
    /// The GPUs (by UUID) that spill to system RAM instead of failing a full
    /// allocation: an unset margin reserves [`DEFAULT_RESERVE_CAP_MB`] flat
    /// on each.
    pub spilling: HashSet<String>,
}

impl VramBudgets {
    /// One budget for every GPU.
    pub fn uniform(budget: VramBudget) -> Self {
        Self {
            default: budget,
            per_gpu: HashMap::new(),
            spilling: HashSet::new(),
        }
    }

    /// Add (or replace) one GPU's override.
    pub fn with_gpu(mut self, uuid: impl Into<String>, budget: VramBudget) -> Self {
        self.per_gpu.insert(uuid.into(), budget);
        self
    }

    /// Whether a full allocation on this GPU spills to system RAM.
    pub fn spills_to_ram(&self, uuid: &str) -> bool {
        self.spilling.contains(uuid)
    }

    /// The budget in force for one GPU.
    pub fn for_gpu(&self, uuid: &str) -> VramBudget {
        if let Some(budget) = self.per_gpu.get(uuid) {
            return *budget;
        }
        self.per_gpu
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(uuid))
            .map(|(_, budget)| *budget)
            .unwrap_or(self.default)
    }
}

impl From<VramBudget> for VramBudgets {
    fn from(budget: VramBudget) -> Self {
        Self::uniform(budget)
    }
}

/// Fill the CPU device's unset knee band with its wider shipped default.
/// GPUs are untouched.
fn with_shipped_gpu_defaults(inventory: &GpuInventory, mut budgets: VramBudgets) -> VramBudgets {
    for gpu in inventory.gpus().unwrap_or(&[]) {
        if gpu.uuid != super::cpu::DEVICE_KEY {
            continue;
        }
        let configured = budgets.for_gpu(&gpu.uuid);
        if configured.knee_max_bucket_dispersion.is_some() {
            continue;
        }
        budgets = budgets.with_gpu(
            gpu.uuid.clone(),
            VramBudget {
                knee_max_bucket_dispersion: Some(super::cpu::DEFAULT_KNEE_MAX_BUCKET_DISPERSION),
                ..configured
            },
        );
    }
    budgets
}

/// One fit sample: batch units against allocated memory above
/// `allocated_at_load`. The local store persists a bounded ring of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FitSample {
    pub units: u64,
    pub delta_mb: u64,
}

/// A live measurement's grant and the last ID issued before it settled.
/// A later grant with an ID above both cannot have overlapped this one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RateWindow {
    grant: u64,
    through: u64,
    budget: u64,
}

/// One throughput observation: a batch's units per second of its window's
/// time from grant to settle, the time outside the batches shared out by
/// batch time (units, not items). Runtime-only.
#[derive(Debug, Clone, Copy, PartialEq)]
struct ThroughputSample {
    units: u64,
    units_per_sec: f64,
    /// Only a live window that ran at its budget can confirm a gain.
    window: Option<RateWindow>,
    /// Other replicas with an overlapping window.
    occupants: u32,
    /// The batch grew the allocator pool; `None` without pool figures.
    grew_pool: Option<bool>,
    /// Taken in the replica's first settled window, or within the first
    /// [`KNEE_WARMUP_BATCHES`] it ran.
    warmup: bool,
}

impl ThroughputSample {
    /// Whether this observation may decide a batch size.
    fn decides(&self) -> bool {
        !self.warmup && self.units_per_sec.is_finite() && self.units_per_sec > 0.0
    }

    /// What its rate depends on besides the batch size: whether another
    /// replica ran beside it, and whether the batch grew the pool. Only
    /// observations with the same conditions are compared.
    fn conditions(&self) -> (bool, bool) {
        (self.occupants > 0, self.grew_pool == Some(true))
    }
}

/// A trial of the batch sizes next to the working size
/// ([`VramLedger::note_gain_locked`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Trial {
    /// The larger size being measured, or `None` once the trial has turned
    /// to the smaller one.
    up: Option<u64>,
    /// The size the next window is asked to run.
    run: u64,
    /// What the last window that asked for `up` was granted; until one has,
    /// the size counts as granted in full.
    granted: u64,
    /// Windows since the last verdict.
    windows: u32,
    /// The trial moved the working size.
    moved: bool,
    /// The largest size it was granted, for the trim that follows.
    largest: u64,
    /// The doubling below `up` showed no gain: `up` has to gain on the size
    /// two doublings below it, or the climb is over.
    looks_ahead: bool,
    /// The fastest size measured and the size below it, once the trial has
    /// turned to the smaller size.
    best: (u64, u64),
    /// No trial here had placed the size, or room returned before the
    /// replica measured it. A clear difference moves it on any count.
    opening: bool,
    /// The next window rechecks an apparent gain at the requested size.
    confirming: bool,
}

impl Trial {
    /// A trial of twice `working`.
    fn start(working: u64, opening: bool) -> Self {
        Self {
            up: Some(working.saturating_mul(2)),
            run: working.saturating_mul(2),
            granted: u64::MAX,
            windows: 0,
            moved: false,
            largest: working,
            looks_ahead: false,
            best: (working, working / 2),
            opening,
            confirming: false,
        }
    }
}

/// The fitted cost model for one (model, GPU) pair.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FitSnapshot {
    /// MiB of allocated memory per unit; a grant multiplies it by the pool
    /// margin.
    pub slope_mb_per_unit: f64,
    /// Free intercept: the allocated MiB a batch costs whatever its size. A
    /// grant prices it too, times the pool margin; a negative one as 0.
    pub intercept_mb: f64,
    pub residual_mb: f64,
    pub samples: usize,
    /// Bumped on every refit; sent to the worker only when it changes.
    pub version: u64,
}

/// Outcome of one dispatched window, as the ledger needs to see it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowOutcome {
    /// A response frame landed; `oom` is the tier that read an out-of-memory in
    /// the error frame, if any.
    Responded { oom: Option<ErrorFrameOom> },
    /// Aborted before a response: nothing is learned.
    Aborted,
    /// Process exit without evidence of memory exhaustion.
    WorkerCrashed,
    /// External SIGKILL or a Windows memory exhaustion status.
    WorkerDied,
    /// A native crash: out of memory, or a bug an input set off.
    WorkerFaulted,
}

/// Opaque worker identity inside the ledger.
type WorkerId = u64;

/// One outstanding grant's charge on the GPU, and what its settle needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GrantCharge {
    mb: u64,
    /// The room this window's share was cut from ([`Share::room`]).
    room: u64,
    /// Requests in this window, retired from `pending_requests` at settle.
    requests: usize,
    /// The admitted per-batch unit budget; the batch size may move before
    /// settle.
    unit_budget: u64,
    /// The batch size the gain rule asked for this window
    /// ([`VramLedger::size_locked`]), before anything cut it.
    size_asked: u64,
    /// `size_asked` in units under the ratchet, batch ceiling and deflation
    /// at grant ([`admitted_units`]), before the [`PressureCap`].
    units_asked: u64,
    /// When the grant began, before its pressure reading: a throughput
    /// sample is charged its share of the time from here to the settle, and
    /// settle counts paging from here on.
    granted_at: Instant,
    /// Memory held this window back ([`Grant::squeezed`]).
    squeezed: bool,
    /// Memory or host RAM cut the unit budget below the batch size and the
    /// window's content: the size is memory's, not the queue's.
    memory_cut: bool,
    /// The fitted price cut the batch to the device's room, or a full
    /// step landed close enough for one margin raise to have cut it.
    /// Excludes a smaller sharing or host RAM limit.
    room_bound: bool,
    /// The contention tag: the most other replicas holding a window on this GPU
    /// at once while this one was out; 0 is sole occupancy. See
    /// docs/batch-calibration-design.md, "Batch size: what counts as a
    /// measurement".
    peak_occupants: u32,
    /// Less work in hand than the budget admitted.
    queue_bound: bool,
    /// [`WindowUnits::next`].
    next_units: u64,
    /// The user's item count, rather than a device budget, set this size.
    user_bound: bool,
    /// `dispatch::MAX_WINDOW_BYTES` closed this window: its batches count, but
    /// it did not run at its budget.
    byte_bound: bool,
    /// Host RAM booked on the CPU device for this window (a GPU replica).
    ram_mb: u64,
    /// Host RAM, not the GPU, set this window's unit budget: it did not run
    /// at its budget and feeds no throughput sample.
    ram_bound: bool,
    /// macOS's memory pressure while this window was out, the higher of its
    /// grant and its settle. Above normal the window did not run at its
    /// budget and feeds no throughput sample. While paging it also sets the
    /// [`PressureCap`] and its out-of-memory failures do not count toward
    /// [`OOM_WINDOWS_AT_FLOOR`].
    pressure: mps::MemoryPressure,
    /// Items per batch during host allocation backoff or until the replica
    /// has measured RAM cost at two sizes ([`VramLedger::item_cap_locked`]). It only limits the
    /// batch: to the GPU side the window is a window of that size.
    item_cap: Option<u32>,
}

/// One requester's slice of a GPU's headroom, and the contention floor it was
/// measured against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Share {
    mb: u64,
    /// The requester's room: headroom plus its own free pool.
    room: u64,
    floor: u64,
    /// Σ every hungry worker's floor; a share at its floor is squeezed only
    /// when these do not all fit.
    floor_sum: u64,
}

/// A GPU replica's host RAM ceiling ([`VramLedger::ram_ceiling_locked`]).
#[derive(Debug, Clone, PartialEq)]
struct RamCeiling {
    /// Room for an indivisible input. Zero means even one unit would
    /// spend the reserve.
    units: u64,
    /// The batch target after demand sharing and startup uncertainty.
    target: u64,
    /// `None` until measured.
    cost: Option<RamCost>,
    /// Largest batch this worker ran.
    ran_units: u64,
}

impl RamCeiling {
    /// One observed size can price an item-capped batch up to twice that
    /// size, or twice what ran since: later batches can reuse that memory
    /// and never give a second size. Keep the full room for an indivisible
    /// input.
    fn packing_limit(&self) -> u64 {
        match &self.cost {
            Some(cost) if !cost.fitted => {
                let known = cost.measured_units.max(self.ran_units);
                self.target.min(known.saturating_mul(RATCHET_FACTOR))
            }
            _ => self.target,
        }
    }
}

/// Host RAM for one batch. The fixed cost and upper per-unit price are
/// fitted from growth over the post-startup baseline. A fresh worker also
/// has to fund that startup once.
#[derive(Debug, Clone, PartialEq)]
struct RamCost {
    fixed_mb: f64,
    mb_per_unit: f64,
    startup_mb: u64,
    /// Rising high-water marks by batch size. A larger batch must at least
    /// cover the most expensive smaller batch we observed.
    lower_bound: Arc<[FitSample]>,
    /// Slope before the upper per-unit adjustment. Used to extrapolate
    /// downwards when the ring contains only larger batches.
    slope_mb_per_unit: f64,
    /// Per-unit growth beyond the largest sample, including the part the
    /// first batch may have supplied from its retained memory.
    growth_mb_per_unit: f64,
    /// Growth over the baseline of the largest batch itself.
    largest_mb: u64,
    /// From two sizes or more. From one size it prices item-capped windows,
    /// up to [`RamCeiling::packing_limit`].
    fitted: bool,
    measured_units: u64,
}

impl RamCost {
    fn fixed_cost_mb(&self) -> f64 {
        self.startup_mb as f64 + self.fixed_mb
    }

    fn booking_mb(&self, units: u64) -> u64 {
        let n = self
            .lower_bound
            .partition_point(|sample| sample.units <= units);
        let point = self.lower_bound[n.saturating_sub(1)];
        let mut mb = point.delta_mb as f64;
        if self.fitted {
            mb -= point.units.saturating_sub(units) as f64 * self.slope_mb_per_unit;
            mb = mb.max(self.fixed_mb + units as f64 * self.mb_per_unit);
        }
        // A fit can mistake per-unit cost for a fixed expense. Extend the
        // latest measured size at its whole rate. Extending an earlier,
        // smaller size instead can charge its fixed cost many times over.
        if units > self.measured_units {
            let more = (units - self.measured_units) as f64;
            mb = mb.max(self.largest_mb as f64 + more * self.growth_mb_per_unit);
        }
        self.startup_mb.saturating_add(mb.ceil() as u64)
    }

    /// The booking is monotone, including the steps at measured sizes.
    /// Search that same rounded amount to keep the last MiB and the
    /// one-unit floor identical in admission and accounting.
    fn units_within(&self, room_mb: f64) -> u64 {
        let mut low = 1;
        let mut high = u64::MAX;
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            if self.booking_mb(mid) as f64 <= room_mb {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        low
    }
}

/// Everything the ledger knows about one resident replica.
struct WorkerEntry {
    inference_id: String,
    /// Device key this replica is charged to.
    gpu: String,
    /// The GPU's model name, recorded as profile provenance.
    gpu_name: String,
    /// The GPU's architecture, the calibration profile key; `None` makes this
    /// replica unpersistable.
    gpu_arch: Option<String>,
    /// When the load report was captured; a free reading older than this never
    /// counted this replica's memory.
    loaded_at: Instant,
    /// Shared telemetry, read by watermark and never drained.
    telemetry: TelemetryHandle,
    unit: CostUnit,
    aggregation: CostAggregation,
    /// `metadata.cost.epoch`: part of the profile key, bumped to invalidate.
    epoch: u32,
    /// A replacement loaded a different cost dimension while this replica
    /// was draining. Its outstanding memory still counts until settlement.
    calibration_retired: bool,
    /// Missing or invalid cost dimension, priced as `(item, count)`; never
    /// counts as confirmed.
    degraded: bool,
    /// The per-item pixel canvas inputs are priced against; `None` = uncapped.
    canvas_pixels: Option<u32>,
    /// The per-item token window; `None` = uncapped.
    max_tokens: Option<u32>,
    /// The rest of the profile key; `None` in either means never persisted.
    torch: Option<String>,
    dtype: Option<String>,
    /// How the worker chose `dtype`; recorded, never matched on.
    dtype_method: Option<String>,
    /// How `base_mb` was measured, carried into the profile.
    base_method: Option<String>,
    seed_units: u64,
    /// Target before a working size is known. Pricing still uses the seed.
    opening_units: u64,
    /// Recorded once per registration: a repeat `load` must not re-charge it.
    base_mb: Option<u64>,
    base_recorded: bool,
    reserved_at_load_mb: Option<u64>,
    /// Allocated memory at load, the fit's baseline; `None` yields no samples.
    allocated_at_load_mb: Option<u64>,
    /// Growth still allocated before the most recent GPU batch. A
    /// profile with no intercept must not spend that pool twice.
    live_device_growth_mb: u64,
    /// Freshest allocator pool size, from the last response's memory sample.
    reserved_mb: Option<u64>,
    /// When [`Self::reserved_mb`]'s sample was captured; the trim and
    /// per-batch paths skip samples no newer than it.
    reserved_seen_at: Option<Instant>,
    /// Replica-local. Another process does not inherit these allocations.
    cpu_burst: Option<CpuBurst>,
    /// Outstanding grants: id → its charge.
    grants: HashMap<u64, GrantCharge>,
    /// Demand: requests in hand at the last grant request or settle.
    pending_requests: usize,
    /// Unfinished source items, including this request, when the caller knows.
    remaining_items: Option<u64>,
    /// Fallback for callers without a count. A request may carry several
    /// model inputs, so use requests rather than input bytes or cost units.
    requests_since_dry: u64,
    /// Consecutive one-item windows that ran out of memory or died; see
    /// [`OOM_WINDOWS_AT_FLOOR`].
    oom_at_floor: u32,
    /// Halvings applied by deflation. Runtime-only, reset on respawn.
    deflation: u32,
    /// When deflation was last applied or repaid by time; `None` at 0.
    deflation_repaid_at: Option<Instant>,
    /// Consecutive clean windows since the last negative sample.
    clean_windows: u32,
    /// Clean windows gave a larger size back, not yet proven by as many more.
    restored: bool,
    /// Times in a row that a size given back failed again.
    relapses: u32,
    /// Windows settled; the first one's batches are warm-up.
    settled_windows: u64,
    /// Batches run, counted against [`KNEE_WARMUP_BATCHES`].
    ran_batches: u64,
    /// Highest measurement `seq` ingested.
    fit_watermark: u64,
    /// Fit version last forwarded to this worker on a request frame.
    fit_version_sent: u64,
    /// When this replica last answered a trim (released or declined): the
    /// debounce clock.
    last_trim_at: Option<Instant>,
    /// A trial release must not delay the response to a new device deficit.
    last_pressure_trim_at: Option<Instant>,
    /// When its last grant settled; `None` if never. The idle clock.
    last_grant_settled_at: Option<Instant>,
    /// Allocator retries of the last window reporting them; `None` off CUDA.
    alloc_retries_last_window: Option<u64>,
    /// Lifetime total; `None` (no counter, off CUDA) is not 0.
    alloc_retries_total: Option<u64>,
    /// The last release freed nothing: idle trims are off until another window
    /// settles.
    idle_release_gave_nothing: bool,
    /// A batch size trial left the pool larger than the working size needs:
    /// the dispatcher releases it when this replica's window returns
    /// ([`Admission::take_trial_trim`]).
    trial_trim_due: bool,
    /// A squeeze needs a busy replica's pool. Its dispatcher can release
    /// that pool at the window boundary even with work queued.
    squeezed_trim_due: bool,
    /// Trim replies that freed memory (`released_mb > 0`); `None` until a reply
    /// carried the figure.
    pool_releases: Option<u64>,
    /// The last release's freed MiB and `empty_cache()` wall time.
    last_release_mb: Option<u64>,
    last_release_ms: Option<f64>,
    /// The first batch after a host-asked release: MiB the pool regrew, and
    /// that batch's whole duration.
    last_regrow_mb: Option<u64>,
    last_regrow_batch_ms: Option<f64>,
    /// Resident set at load of a replica on a private-memory GPU, which its
    /// own resident growth is measured over; `Some` means its host RAM is
    /// booked on the CPU device ([`Self::has_ram_side`]).
    ram_at_load_mb: Option<u64>,
    /// The baseline its RAM samples are measured over: the resident set at
    /// load, lowered to any lower level a batch left it at.
    ram_base_mb: Option<u64>,
    /// Its resident set after the last batch. This is the fallback
    /// baseline for a worker that did not report pre-batch RSS.
    ram_mb: Option<u64>,
    /// PID reported by the running harness, which may be a child of a
    /// launcher on Windows. Older workers do not supply one.
    ram_pid: Option<u32>,
    /// A host probe's resident reading, if newer than the last batch.
    ram_live_mb: Option<u64>,
    /// Capture time of the last batch RSS or paired host probe.
    ram_seen_at: Instant,
    /// Host RAM capped its last grant ([`GrantCharge::ram_bound`]).
    ram_bound: bool,
    /// Its first batch ran; what that batch kept is in its load level.
    ram_started: bool,
    /// Largest clean batch run by this replica, including batches
    /// covered entirely by previously retained host memory.
    ram_ran_units: u64,
    /// Items per batch until its host RAM cost is measured at two sizes
    /// ([`VramLedger::item_cap_locked`]). One at load with a RAM side,
    /// doubled after an item-capped window whose batch filled it.
    item_cap: Option<u32>,
}

/// A CPU batch's resident set after the call and the transient growth
/// above both endpoints. A model's first batch can leave libraries or
/// weights resident before the next batch has measured their reuse.
#[derive(Clone, Copy)]
struct CpuBurst {
    resident_mb: u64,
    per_unit_mb: f64,
    already_resident: bool,
}

impl WorkerEntry {
    fn can_repay_trial(&self, requests: usize) -> bool {
        let left = self.remaining_items.unwrap_or(self.requests_since_dry);
        left >= PROBE_PAYBACK_WINDOWS.saturating_mul(requests.max(1) as u64)
    }

    /// Pool growth since load.
    fn pool_growth_mb(&self) -> u64 {
        match (self.reserved_mb, self.reserved_at_load_mb) {
            (Some(now), Some(at_load)) => now.saturating_sub(at_load),
            _ => 0,
        }
    }

    /// Footprint: base plus pool growth.
    fn footprint_mb(&self) -> u64 {
        self.base_mb
            .unwrap_or(0)
            .saturating_add(self.pool_growth_mb())
    }

    fn grants_mb(&self) -> u64 {
        self.grants.values().map(|charge| charge.mb).sum()
    }

    /// Pool growth a later batch reuses without new device memory. None on
    /// the CPU device: what a batch freed is already in the free reading, and
    /// what stays resident is in use.
    fn reusable_pool_mb(&self) -> u64 {
        if self.gpu == cpu::DEVICE_KEY || self.unit == CostUnit::None {
            0
        } else {
            self.pool_growth_mb()
        }
    }

    /// Growth since load that is in use, not [`Self::reusable_pool_mb`]: on
    /// the CPU device, what stays resident.
    fn growth_in_use_mb(&self) -> u64 {
        self.pool_growth_mb()
            .saturating_sub(self.reusable_pool_mb())
    }

    /// Footprint plus the part of outstanding grants beyond the reusable pool
    /// (a grant and the pool it grows are the same memory).
    fn charge_mb(&self) -> u64 {
        self.footprint_mb()
            .saturating_add(self.grants_mb().saturating_sub(self.reusable_pool_mb()))
    }

    /// A replica on a private-memory GPU whose host RAM is booked on the CPU
    /// device beside its GPU memory.
    fn has_ram_side(&self) -> bool {
        self.ram_at_load_mb.is_some()
    }

    /// Host RAM held now (the resident set); 0 without a RAM side.
    fn ram_resident_mb(&self) -> u64 {
        self.ram_live_mb
            .or(self.ram_mb)
            .or(self.ram_at_load_mb)
            .unwrap_or(0)
    }

    /// Resident growth since load: the RAM twin of [`Self::pool_growth_mb`].
    fn ram_growth_mb(&self) -> u64 {
        self.ram_resident_mb()
            .saturating_sub(self.ram_at_load_mb.unwrap_or(0))
    }

    fn ram_booked_mb(&self) -> u64 {
        self.grants.values().map(|charge| charge.ram_mb).sum()
    }

    /// Footprint on `device`: its own device's, and on the CPU device a GPU
    /// replica's resident set.
    fn footprint_on(&self, device: &str) -> u64 {
        if self.gpu == device {
            self.footprint_mb()
        } else if device == cpu::DEVICE_KEY {
            self.ram_resident_mb()
        } else {
            0
        }
    }

    /// Charge on `device`, as [`Self::charge_mb`]: on the CPU device a GPU
    /// replica's resident set, at least its load level (memory below it may
    /// come back), plus the bookings beyond its growth.
    fn charge_on(&self, device: &str) -> u64 {
        if self.gpu == device {
            self.charge_mb()
        } else if device == cpu::DEVICE_KEY {
            self.ram_resident_mb()
                .max(self.ram_at_load_mb.unwrap_or(0))
                .saturating_add(self.ram_booked_mb().saturating_sub(self.ram_growth_mb()))
        } else {
            0
        }
    }

    /// Outstanding grants on `device`; on the CPU device a GPU replica's RAM
    /// bookings.
    fn grants_on(&self, device: &str) -> u64 {
        if self.gpu == device {
            self.grants_mb()
        } else if device == cpu::DEVICE_KEY {
            self.ram_booked_mb()
        } else {
            0
        }
    }

    /// Stopped rather than between windows: no grant, nothing queued, and the
    /// last settle at least `quiet` ago.
    fn idle_for(&self, quiet: Duration) -> bool {
        self.grants.is_empty()
            && self.pending_requests == 0
            && self
                .last_grant_settled_at
                .is_none_or(|at| at.elapsed() >= quiet)
    }

    /// Reusable pool no outstanding grant claims: room a further grant can
    /// use at no cost to the GPU.
    fn free_pool_mb(&self) -> u64 {
        self.reusable_pool_mb().saturating_sub(self.grants_mb())
    }

    /// Account a clean window: [`CLEAN_WINDOWS_TO_RESTORE`] of them, doubled
    /// per relapse, repay one level of deflation.
    fn note_clean_window(&mut self) {
        self.clean_windows = self.clean_windows.saturating_add(1);
        if self.clean_windows < CLEAN_WINDOWS_TO_RESTORE << self.relapses {
            return;
        }
        if self.deflation > 0 {
            self.deflation -= 1;
            self.clean_windows = 0;
            self.restored = true;
        } else if self.restored {
            self.restored = false;
            self.relapses = 0;
        }
    }

    /// An OOM or spill: one more halving, capped at [`deflation_cap`].
    fn note_negative_sample(&mut self, anchor: u64) {
        if std::mem::take(&mut self.restored) {
            self.relapses = (self.relapses + 1).min(RESTORE_MAX_DOUBLINGS);
        }
        self.deflation = self
            .deflation
            .saturating_add(1)
            .min(deflation_cap(anchor, self.opening_units));
        self.clean_windows = 0;
        self.deflation_repaid_at = Some(Instant::now());
    }

    /// Repay whole levels for elapsed time ([`DEFLATION_REPAY_SECS`]),
    /// returning how many. The stamp advances by the intervals used, keeping
    /// the remainder.
    fn repay_deflation_by_time(&mut self, now: Instant) -> u32 {
        if self.deflation == 0 {
            self.deflation_repaid_at = None;
            return 0;
        }
        let Some(since) = self.deflation_repaid_at else {
            // First sight of a deflated replica: start the clock.
            self.deflation_repaid_at = Some(now);
            return 0;
        };
        let elapsed = now.saturating_duration_since(since);
        let levels = (elapsed.as_secs() / DEFLATION_REPAY_SECS.as_secs().max(1))
            .min(u64::from(u32::MAX)) as u32;
        if levels == 0 {
            return 0;
        }
        let repaid = levels.min(self.deflation);
        self.deflation -= repaid;
        if self.deflation == 0 {
            self.deflation_repaid_at = None;
        } else {
            self.deflation_repaid_at = Some(since + DEFLATION_REPAY_SECS * levels);
        }
        repaid
    }
}

/// What settling a window produced, handled after the ledger lock is dropped.
#[derive(Default)]
struct Settled {
    update: Option<ProfileUpdate>,
    death: Option<DeathNegative>,
    /// The window's log line.
    window: Option<WindowSettled>,
    /// The tier that classified this window's out-of-memory, if it was one.
    oom: Option<OomNegative>,
    /// The shape ceiling was set, lowered or cleared.
    shape_ceiling: Option<ShapeCeilingEvent>,
    /// This replica hit [`OOM_WINDOWS_AT_FLOOR`].
    unrunnable: Option<UnrunnableReplica>,
}

/// Which tier classified a window as an out-of-memory negative, and on what
/// evidence, for the log.
#[derive(Debug, Clone, PartialEq, Eq)]
struct OomNegative {
    inference_id: String,
    gpu: String,
    /// The tier: the worker's `oom_class.source`, `error_frame` when the host
    /// classified the error frame, or `unclassified`.
    source: String,
    /// The exception type the worker named, or `unknown`.
    exception: String,
    /// The worker's free reading at the failure, or -1 if it carried none.
    free_mb_at_failure: i64,
    /// The window's grant; 0 is memory-blind.
    grant_mb: u64,
    /// Measurements that reported an OOM; 0 when the error frame decided.
    oom_samples: usize,
}

impl OomNegative {
    fn emit(self) {
        tracing::info!(
            model = %self.inference_id,
            gpu = %self.gpu,
            source = %self.source,
            exception = %self.exception,
            free_mb_at_failure = self.free_mb_at_failure,
            grant_mb = self.grant_mb,
            oom_samples = self.oom_samples,
            "classified this window as an out-of-memory negative"
        );
    }
}

/// One settled window as the log line describes it.
struct WindowSettled {
    inference_id: String,
    gpu: String,
    outcome: &'static str,
    /// `Some` for a memory negative, logged at WARN.
    negative_reason: Option<&'static str>,
    fit_samples: usize,
    throughput_samples: usize,
    /// The working batch size; 0 until one is set.
    working_units: u64,
    deflation: u32,
    clean_windows: u32,
    max_units_measured: u64,
    /// Measurements that ran under their granted budget, and why
    /// ([`grants::clamp_log_field`]); these are excluded from the throughput
    /// ring.
    clamped_samples: usize,
    clamped_reason: String,
    /// Allocator retries in this window; `None` off CUDA.
    alloc_retries: Option<u64>,
}

impl WindowSettled {
    fn emit(self) {
        match self.negative_reason {
            Some(reason) => tracing::warn!(
                model = %self.inference_id,
                gpu = %self.gpu,
                outcome = self.outcome,
                reason,
                fit_samples = self.fit_samples,
                throughput_samples = self.throughput_samples,
                clamped_samples = self.clamped_samples,
                clamped = %self.clamped_reason,
                working_units = self.working_units,
                deflation = self.deflation,
                clean_windows = self.clean_windows,
                max_units_measured = self.max_units_measured,
                alloc_retries = self.alloc_retries,
                "settled a granted window"
            ),
            None => tracing::debug!(
                model = %self.inference_id,
                gpu = %self.gpu,
                outcome = self.outcome,
                fit_samples = self.fit_samples,
                throughput_samples = self.throughput_samples,
                clamped_samples = self.clamped_samples,
                clamped = %self.clamped_reason,
                working_units = self.working_units,
                deflation = self.deflation,
                clean_windows = self.clean_windows,
                max_units_measured = self.max_units_measured,
                alloc_retries = self.alloc_retries,
                "settled a granted window"
            ),
        }
    }
}

/// What one telemetry ingest found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Ingested {
    /// Smallest failed host allocation on a discrete GPU, in items. Zero
    /// means the worker omitted the batch size.
    host_oom_items: Option<u64>,
    filled_item_cap: bool,
    /// At least one measurement reported an OOM or a spill.
    negative: bool,
    /// Samples that entered the cost fit.
    fit_samples: usize,
    /// The largest batch that disproved the stored price ([`LOW_PRICE_RATIO`]).
    disproved_by: Option<FitSample>,
    /// The window ran at its budget: enough work in hand, no memory
    /// pressure, and a batch reached [`FULL_BATCH_RATIO`] of it or had no
    /// room for the next item. Only such a window counts for the gain rule.
    at_budget: bool,
    /// Units of the largest clean priced batch; 0 without one.
    largest_batch: u64,
    /// The same whatever the memory pressure, unless host RAM set the
    /// budget: the [`PressureCap`] grows on these.
    filled: bool,
    /// A batch grew the allocator pool; `None` without pool figures.
    grew_pool: Option<bool>,
    /// Samples that entered the throughput ring.
    throughput_samples: usize,
    /// Which kind of negative, for the log; all fold into `negative`.
    oom: bool,
    /// Units of the largest batch of several items that spilled.
    spilled_units: Option<u64>,
    /// The first OOM's classification, and how many measurements reported one.
    oom_class: Option<OomClass>,
    oom_samples: usize,
    /// Each clamped measurement's reason; `None` is the memory clamp.
    clamps: Vec<Option<String>>,
    /// This window moved the [`ShapeCeiling`].
    shape_ceiling: Option<ShapeCeilingEvent>,
    /// Allocator retries summed over the window's batches; `None` if none
    /// reported.
    alloc_retries: Option<u64>,
}

/// What a paging episode left of a (model, device)'s batch size
/// ([`VramLedger::note_pressure_size_locked`]). An episode is a run of
/// windows during which macOS was swapping pages out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PressureCap {
    /// Caps the unit budget: the smallest size the paging windows ran at,
    /// doubled by each clean full window since; at most `regrow_to` while
    /// the level is above normal.
    units: u64,
    /// How far `units` may grow back while the level is above normal: the
    /// largest size a paging window's grant asked, at most half the unit
    /// budget of each paging window our batch began. Kept until the cap
    /// lifts.
    regrow_to: u64,
    /// When the window that last halved `regrow_to` settled.
    halved_at: Option<Instant>,
}

/// What the local store holds of a (model, GPU), as far as the write policy
/// compares it ([`VramLedger::pending_update_locked`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Persisted {
    anchor: u64,
    fit_version: u64,
    /// The working size last written or read, if any.
    knee: Option<u64>,
    /// `(failed_trials, retest_after)` as [`calibration_store`] rounds them.
    cadence: (u32, u32),
    ram_retry_units: Option<u64>,
    device_margin: Option<DeviceMargin>,
}

/// Per-(model, GPU) calibration state: the fit, its samples, the anchor and
/// the working batch size.
#[derive(Default)]
struct ModelCalibration {
    /// Largest host RSS reported at load on this discrete GPU in this process.
    load_rss_mb: u64,
    /// Only this replica may revise a peak that came solely from its
    /// first window. Never restored from a profile.
    startup_worker: Option<WorkerId>,
    /// Host allocation backoff shared across replicas. Kept out of the
    /// persisted GPU profile. (item limit, full clean windows until retry)
    host_backoff: Option<(u32, u32)>,
    /// At most one sample per distinct `units`; see [`FIT_RING`].
    samples: VecDeque<FitSample>,
    /// Those of `samples` measured by this process, not read from the store.
    samples_here: VecDeque<FitSample>,
    /// A stored profile set the price, and nothing here has disproved it.
    price_is_stored: bool,
    /// The next store update replaces the stored measurements.
    replace_stored: bool,
    /// `(units, reserved/allocated)` for pool-growing batches over
    /// [`POOL_MARGIN_MIN_DELTA_MB`]. Runtime-only: the ratio does not reproduce
    /// across processes.
    margin_ring: VecDeque<(u64, f64)>,
    /// Out-of-memory or spilled windows at the limit of the device's room,
    /// each raising the pool margin by [`OOM_MARGIN_STEP`], at most
    /// [`OOM_MARGIN_MAX_STEPS`]. Kept for the life of this process; a
    /// reloaded replica inherits it.
    oom_margin_steps: u32,
    /// Recent room-edge failure or clearance on this exact device.
    device_margin: Option<DeviceMargin>,
    fit: Option<FitSnapshot>,
    /// The fit is this machine's own (computed here, or a local profile on the
    /// exact torch version); only such a fit is written back.
    fit_is_local: bool,
    /// The ratchet anchor: largest clean priced batch, run here or conferred.
    max_units_measured: u64,
    /// A clean batch this GPU ran reached the anchor, so no OOM lowers it.
    /// False for every adopted anchor.
    anchor_measured_here: bool,
    /// The largest clean priced batch this GPU ran; what the local store
    /// receives.
    max_units_measured_here: u64,
    /// The store was consulted; a second replica must not re-seed.
    seeded: bool,
    /// Local clean fit samples: the confirmation gate. Persisted.
    local_samples: u32,
    /// Throughput observations; [`KNEE_RING`]-bounded, runtime-only.
    throughput: VecDeque<ThroughputSample>,
    /// The working batch size a trial placed
    /// ([`VramLedger::note_gain_locked`]), or one a profile seeded (a
    /// working size can only shrink a grant).
    /// `None` until a window ran at its budget.
    knee_units: Option<u64>,
    /// A trial on this machine moved to it or left it in place; only then
    /// is it persisted.
    knee_is_local: bool,
    /// The size a short one was doubled from ([`SHORT_BATCH_MS`]), until the
    /// larger one ran.
    doubled_from: Option<u64>,
    /// Such a doubling ran out of memory or paged: only trials move the size.
    doubling_failed: bool,
    /// The trial in progress. Runtime-only.
    trial: Option<Trial>,
    /// Windows at the working size still to run before the next trial.
    /// Persisted with `failed_trials`, so a restart continues the wait.
    retest_after: u32,
    /// Trials in a row that left the working size in place.
    failed_trials: u32,
    /// Those of `failed_trials` the shape ceiling held to the smaller size;
    /// not stored ([`calibration_store`]), as the ceiling is not.
    shape_held_trials: u32,
    /// What a trial the queue ran dry in had measured, as `(units,
    /// units/sec)`: what the store holds for a restart to go on with.
    unfinished: Vec<(u64, f64)>,
    /// `unfinished` changed since the store was last told.
    store_due: bool,
    /// Host RAM cost changed even if the device fit did not.
    ram_store_due: bool,
    /// Memory granted the last trial nothing above the working size: the
    /// replica keeps asking for twice that size, and the first window
    /// granted a larger one starts a trial. Seeded for a stored working
    /// size that is the largest size this machine has measured.
    room_cut: bool,
    /// What the store was last told; a change triggers a write.
    persisted: Option<Persisted>,
    /// See [`ShapeCeiling`]. Runtime-only.
    shape_ceiling: Option<ShapeCeiling>,
    /// Temporary upper bound after a possible OS memory kill.
    death_cap_units: Option<u64>,
    /// Full clean windows before a retry. Repeated kills lengthen the wait.
    death_retest_after: u32,
    death_retests: u32,
    /// Full windows still needed at the raised limit before removing it.
    death_confirmations: u8,
    /// The limit before it was raised, while confirmations are pending.
    death_proven_units: u64,
    /// [`WorkerEntry::oom_at_floor`] after a worker death or host failure at the floor. The
    /// next replica starts from it, a clean window clears it.
    floor_strikes: u32,
    /// Refusals of [`OOM_REFUSAL`] so far.
    oom_refusals: u32,
    /// Fatal windows of any size since the last clean one, each within
    /// [`DEATH_VERDICT_LAPSE`] of the one before.
    consecutive_deaths: u32,
    /// It has answered a window since the server started.
    has_worked: bool,
    /// Units of the last batch a memory kill ended, since the last clean one.
    last_death_units: Option<u64>,
    /// The last death or single-item host failure. Both counts above start
    /// over once it is [`DEATH_VERDICT_LAPSE`] old: one input that crashes
    /// the worker in every daily run is not a crash loop.
    last_strike: Option<Instant>,
    /// See [`PressureCap`]. Runtime-only; a reloaded replica inherits it.
    pressure_cap: Option<PressureCap>,
    /// A GPU replica's host RAM samples: batch units against the resident
    /// peak above `ram_at_load`. A matching local profile can restore
    /// the peaks. The replica always supplies its own load baseline.
    ram_samples: VecDeque<FitSample>,
    /// Evidence of a sustained drop in cost, keyed by the old batch size.
    /// A restart begins a new observation period at the stored peak.
    ram_cheaper: HashMap<u64, CheaperBatches>,
    /// Exact old peaks to retire on the next local store update.
    retired_ram_peaks: VecDeque<FitSample>,
    /// What its batches book ([`measurements::ram_cost`]); `None` until a
    /// batch reported one.
    ram_cost: Option<RamCost>,
    /// The most a replica's first batch kept (start-up memory), booked in the
    /// first window of a replica loaded after the cost is known.
    ram_startup_mb: u64,
    /// The largest first batch, in units ([`measurements::ram_cost`]).
    ram_first_units: u64,
}

#[derive(Default)]
struct CheaperBatches {
    count: usize,
    /// The costliest actual observation at this size during the period.
    at_size_mb: u64,
}

/// A batch size the impl itself reported it cannot run at this corpus's
/// shapes (an `index_limit` clamp): a brake beside the gain rule and the
/// ratchet. Runtime-only. See docs/batch-calibration-design.md, "Shape
/// ceiling: the third brake".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShapeCeiling {
    /// The smallest `to_units` of an `index_limit` clamp while this stood.
    units: u64,
    /// The canvas it was observed under; a replica on another ignores it.
    canvas_pixels: Option<u32>,
    /// The token window it was observed under.
    max_tokens: Option<u32>,
    /// The cost epoch it was observed under.
    epoch: u32,
    /// When it was recorded, for the line that lowers or clears it.
    observed_at: Instant,
}

/// What [`measurements::update_shape_ceiling`] did, logged after the lock is
/// dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShapeCeilingChange {
    /// `set`, `lowered` or `cleared`.
    action: &'static str,
    cause: &'static str,
    /// The ceiling now in force; `None` on `cleared`.
    units: Option<u64>,
    /// The figure this change displaced, when there was one.
    previous_units: Option<u64>,
    previous_age_secs: Option<u64>,
}

/// This replica's (model, GPU) calibration; the one place that key is built.
fn cal_locked<'a>(state: &'a LedgerState, entry: &WorkerEntry) -> Option<&'a ModelCalibration> {
    if entry.calibration_retired {
        return None;
    }
    state
        .calibration
        .get(&(entry.inference_id.clone(), entry.gpu.clone()))
}

/// The recorded shape ceiling, if its canvas, token window and epoch match
/// this replica's.
fn shape_ceiling_for(cal: Option<&ModelCalibration>, entry: &WorkerEntry) -> Option<u64> {
    cal.and_then(|cal| cal.shape_ceiling)
        .filter(|ceiling| {
            ceiling.canvas_pixels == entry.canvas_pixels
                && ceiling.max_tokens == entry.max_tokens
                && ceiling.epoch == entry.epoch
        })
        .map(|ceiling| ceiling.units)
        .filter(|units| *units > 0)
}

/// The largest batch this replica may run whatever memory allows: the
/// smaller of its shape ceiling ([`shape_ceiling_for`]) and the cap a death
/// left ([`ModelCalibration::death_cap_units`]), if either stands.
fn batch_ceiling_for(cal: Option<&ModelCalibration>, entry: &WorkerEntry) -> Option<u64> {
    let death = cal.and_then(|cal| cal.death_cap_units);
    match (shape_ceiling_for(cal, entry), death) {
        (Some(shape), Some(death)) => Some(shape.min(death)),
        (shape, death) => shape.or(death),
    }
}

/// A memory sample's pool figure for a replica on `device`. On the CPU device
/// it is the live resident set: `reserved` there is the lifetime peak, which
/// still counts memory the replica has given back.
fn sample_pool_mb(device: &str, sample: &MemorySample) -> Option<u64> {
    if device == cpu::DEVICE_KEY {
        sample.allocated_mb
    } else {
        sample.reserved_mb
    }
}

/// [`sample_pool_mb`] for the load report's pool.
fn pool_at_load_mb(device: &str, report: &LoadReport) -> Option<u64> {
    if device == cpu::DEVICE_KEY {
        report.allocated_at_load_mb
    } else {
        report.reserved_at_load_mb
    }
}

/// The RAM domain of a unified device's free reading: `hw.memsize` and
/// `available`, before clipping to the device total. On Metal the total
/// (`recommended_max_memory()`) is below RAM, so `total − free` under-reads
/// other processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RamBasis {
    total_mb: u64,
    available_mb: u64,
}

impl RamBasis {
    /// From a memory sample: both halves, or `None`.
    fn of(sample: &MemorySample) -> Option<Self> {
        Self::pair(sample.ram_total_mb, sample.ram_available_mb)
    }

    /// The same, from a per-batch measurement's own pair.
    fn of_batch(measurement: &BatchMeasurement) -> Option<Self> {
        Self::pair(measurement.ram_total_mb, measurement.ram_available_mb)
    }

    fn pair(total_mb: Option<u64>, available_mb: Option<u64>) -> Option<Self> {
        match (total_mb, available_mb) {
            (Some(total_mb), Some(available_mb)) => Some(Self {
                total_mb,
                available_mb,
            }),
            _ => None,
        }
    }
}

/// The freshest free-memory reading for a GPU, and where it came from.
struct FreeSample {
    free_mb: u64,
    /// macOS paging forced this reading to zero. Recheck before a load.
    paged: bool,
    source: String,
    at: Instant,
    /// The reading's [`RamBasis`], on unified devices.
    ram: Option<RamBasis>,
    /// The reading's [`GttBasis`], on an APU.
    gtt: Option<GttBasis>,
}

impl FreeSample {
    /// An APU's free VRAM: what `free_mb` holds beyond the smaller GTT term,
    /// so a shift of `free_mb` moves it. `None` without a [`GttBasis`].
    fn vram_free_mb(&self) -> Option<u64> {
        let gtt = self.gtt?;
        Some(
            self.free_mb
                .saturating_sub(gtt.gtt_free_mb.min(gtt.ram_available_mb)),
        )
    }

    /// An APU's free memory on its GTT side and in the RAM behind it:
    /// `(VRAM + GTT free, VRAM free + deliverable RAM)`. `None` without a
    /// [`GttBasis`].
    fn apu_free_mb(&self) -> Option<(u64, u64)> {
        let (vram_free, gtt) = (self.vram_free_mb()?, self.gtt?);
        Some((
            vram_free.saturating_add(gtt.gtt_free_mb),
            vram_free.saturating_add(gtt.ram_available_mb),
        ))
    }
}

/// The architecture every synthetic GPU is seeded with, as [`VramLedger::new`]
/// seeds one from a CUDA or ROCm inventory. An MPS or CPU fixture clears it and
/// learns it from its load report instead.
#[cfg(test)]
const TEST_ARCH: &str = "sm_120";

#[derive(Default)]
struct GpuLedger {
    name: String,
    /// Profile key from [`super::gpu::GpuInfo::arch`] or the first load
    /// report if the host probe cannot determine it. First answer wins.
    arch: Option<String>,
    total_mb: u64,
    /// Host RAM a unified device is carved from; `None` for private VRAM.
    unified_ram_mb: Option<u64>,
    /// A unified ROCm GPU's carve-out, the other total a worker may report.
    vram_carveout_mb: Option<u64>,
    /// `total_mb` was adopted from a worker report.
    total_adopted: bool,
    /// PCI address, lower-cased (ROCm only): the fallback registration join.
    bdf: Option<String>,
    free: Option<FreeSample>,
    /// An authoritative free reading was seen; torch readings no longer
    /// overwrite `free`.
    seen_authoritative_free: bool,
    /// In-flight loads: reservation id → expected base.
    load_reservations: HashMap<u64, u64>,
    /// A driver refresh for this GPU is in flight.
    refreshing: bool,
    /// When the last refresh failed: backoff before the next.
    last_refresh_failed_at: Option<Instant>,
    /// When `free` was credited for a departed resident. Forces a refresh;
    /// readings captured before it are refused.
    free_adjusted_at: Option<Instant>,
    /// `external` at the last pool refresh that read at least
    /// [`DEFAULT_RESERVE_CAP_MB`] free and was not credited for a departure;
    /// held on a spilling GPU while it reads full or is credited for a
    /// departure.
    external_before_full_mb: Option<u64>,
}

#[derive(Default)]
struct LedgerState {
    /// A worker's total may replace the host's (MPS only).
    adopts_worker_total: bool,
    /// The device allocator is Metal's: sets the pool-margin ceiling and the
    /// domain external usage is read in.
    metal_allocator: bool,
    gpus: HashMap<String, GpuLedger>,
    /// GPUs hidden by an unmappable ambient mask, by UUID; moved into `gpus`
    /// when a load report names one.
    adoptable: HashMap<String, GpuLedger>,
    /// The inventory, kept in step with adoptions for the device resolver and
    /// `/health`.
    inventory: GpuInventory,
    workers: HashMap<WorkerId, WorkerEntry>,
    calibration: HashMap<(String, String), ModelCalibration>,
    /// Current unit of the in-memory history. A registry edit can change
    /// this between loads, even before the first measurement comes back.
    calibration_costs: HashMap<(String, String), (u32, CostUnit, CostAggregation)>,
    /// Bases loads reported this run per (model, GPU); `None` = no memory of
    /// its own. The first tier of load-reservation sizing.
    remembered_bases: HashMap<(String, String), Option<u64>>,
    /// Negotiated dtype per (model, GPU), for the next load's profile key.
    remembered_dtypes: HashMap<(String, String), String>,
    /// End and strike count of a temporary refusal after repeated deaths,
    /// host allocation failures or device contention. A clean window ends it.
    death_verdicts: HashMap<(String, String), (Instant, u32)>,
    /// Trims waiting for the manager to route to dispatchers.
    pending_trims: Vec<TrimRequest>,
    /// Once-per-(model, GPU) guard on the free-sample total mismatch WARN.
    free_total_mismatch_logged: HashSet<(String, String)>,
    /// Once-per-card guard on the architecture mismatch WARN.
    arch_mismatch_logged: HashSet<String>,
    /// Once-per-card guard on the integrated-GPU mismatch WARN.
    integrated_mismatch_logged: HashSet<String>,
    /// Once-per-card guard on the unpriced-dispatch WARN.
    unpriced_warned: HashSet<String>,
    /// (model, device) pairs whose load logged the memory pressure WARN in
    /// this pressure episode; a reading at normal ends the episode.
    pressure_warned: HashSet<(String, String)>,
    /// (model, device) pairs whose grant logged the paging cut WARN in this
    /// pressure episode.
    paging_cut_warned: HashSet<(String, String)>,
    /// Once-per-reason guard on the calibration-store skip DEBUG lines.
    profile_skip_logged: HashSet<(String, String, &'static str)>,
    next_id: u64,
    next_fit_version: u64,
    /// Test seam for the host probe. Production always shells out through
    /// [`VramLedger::memory_query`]; the tests install a fixed answer and count
    /// the calls, so the load-path probe runs without a driver.
    #[cfg(test)]
    probe_stub: Option<ProbeStub>,
    /// Synthetic rate ladders run with no time between their batches.
    /// Only rate accounting uses this clock. Paging still uses grant timestamps.
    #[cfg(test)]
    batch_time_only: bool,
    /// Test seam for [`VramLedger::memory_pressure`].
    #[cfg(test)]
    pressure_stub: mps::MemoryPressure,
    /// When [`VramLedger::memory_pressure`] was last called.
    #[cfg(test)]
    pressure_read_at: Option<Instant>,
    /// The swap-out rise [`VramLedger::memory_pressure_since`] answers from.
    #[cfg(test)]
    paging_rose_at: Option<Instant>,
}

/// The fake host probe a test installs (see [`LedgerState::probe_stub`]).
#[cfg(test)]
struct ProbeStub {
    /// What the probe answers; `None` is a probe that answered nothing.
    gpus: Option<Vec<GpuMemory>>,
    /// How many times it has been asked.
    calls: u32,
    /// A probe that unwinds instead of answering — a panicking driver query,
    /// or a blocking task the runtime tore down mid-flight.
    panics: bool,
}

impl LedgerState {
    /// Every device except the CPU device.
    fn accelerators(&self) -> impl Iterator<Item = (&String, &GpuLedger)> {
        self.gpus
            .iter()
            .filter(|(key, _)| key.as_str() != super::cpu::DEVICE_KEY)
    }

    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}

/// Where a load report was placed and what to log, resolved under the lock
/// and logged after it is dropped.
struct GpuResolution {
    /// `(device key, GPU name)`, or `None` for unpriced dispatch.
    admit: Option<(String, String)>,
    log: Option<GpuLog>,
}

impl GpuResolution {
    fn refused(log: GpuLog) -> Self {
        Self {
            admit: None,
            log: Some(log),
        }
    }
}

/// A per-GPU VRAM ledger over the probed GPU inventory.
pub struct VramLedger {
    /// Refuse reloads after repeated fatal windows for the load cooldown ceiling.
    /// Also the longest [`OOM_REFUSAL`].
    death_verdict_lapse: Duration,
    budgets: VramBudgets,
    /// The calibration store; `None` when none is configured.
    profiles: Option<Arc<dyn CalibrationProfiles>>,
    state: StdMutex<LedgerState>,
    /// Live-memory query for accelerators, resolved at construction.
    memory_query: GpuMemoryQuery,
    /// The same for the CPU device.
    cpu_query: GpuMemoryQuery,
    /// Whether a stale reading triggers a driver refresh; off in unit tests.
    probe_external: bool,
}

impl VramLedger {
    /// Build a ledger over the probed inventory; an unknown inventory admits
    /// nothing.
    #[cfg(test)]
    pub fn new(
        inventory: &GpuInventory,
        budgets: VramBudgets,
        profiles: Option<Arc<dyn CalibrationProfiles>>,
    ) -> Arc<Self> {
        Self::with_cooldown(inventory, budgets, profiles, DEATH_VERDICT_LAPSE)
    }

    pub fn with_cooldown(
        inventory: &GpuInventory,
        budgets: VramBudgets,
        profiles: Option<Arc<dyn CalibrationProfiles>>,
        death_verdict_lapse: Duration,
    ) -> Arc<Self> {
        let budgets = with_shipped_gpu_defaults(inventory, budgets);
        let rows = |gpus: &[super::gpu::GpuInfo]| -> HashMap<String, GpuLedger> {
            gpus.iter()
                .map(|gpu| {
                    (
                        gpu.uuid.clone(),
                        GpuLedger {
                            name: gpu.name.clone(),
                            arch: gpu.arch(),
                            total_mb: gpu.total_mb,
                            unified_ram_mb: gpu.unified_ram_mb,
                            vram_carveout_mb: gpu.vram_carveout_mb,
                            bdf: gpu.bdf.as_deref().map(str::to_ascii_lowercase),
                            ..GpuLedger::default()
                        },
                    )
                })
                .collect()
        };
        Arc::new(Self {
            budgets,
            profiles,
            death_verdict_lapse,
            state: StdMutex::new(LedgerState {
                adopts_worker_total: inventory.adopts_worker_total(),
                metal_allocator: inventory.metal_allocator(),
                gpus: rows(inventory.gpus().unwrap_or(&[])),
                adoptable: rows(inventory.adoptable()),
                inventory: inventory.clone(),
                ..LedgerState::default()
            }),
            memory_query: inventory.memory_query(),
            cpu_query: inventory.cpu_memory_query(),
            // A synthetic CPU-only inventory in a unit test must never
            // replace its simulated reading with this machine's real RAM.
            // Explicit probe stubs and injected procfs roots still work.
            probe_external: !cfg!(test)
                || !matches!(inventory.gpus(), Some([gpu]) if gpu.uuid == cpu::DEVICE_KEY)
                || !matches!(inventory.cpu_memory_query(), GpuMemoryQuery::Cpu { roots, .. }
                    if roots == cpu::MemRoots::default()),
        })
    }

    fn lock(&self) -> MutexGuard<'_, LedgerState> {
        // A poisoned lock is recovered: the state is advisory accounting.
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// One GPU's architecture, once known.
    pub fn gpu_arch(&self, gpu: &str) -> Option<String> {
        self.lock().gpus.get(gpu).and_then(|gpu| gpu.arch.clone())
    }
}

#[cfg(test)]
mod tests;
