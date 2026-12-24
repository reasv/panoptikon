//! Dispatch-time batching for one loaded model.
//!
//! Each loaded model has one dispatcher task and one FIFO queue served by all
//! its replicas. A free replica takes a FIFO prefix of the queue as a
//! **window**, sent as one merged `predict`; outputs are split back per
//! request in order.
//!
//! On the **priced** path the ledger sizes the window in units (also bounded
//! by [`MAX_WINDOW_BYTES`] and a user cap) and grants it GPU headroom; the
//! worker packs batches inside the grant. On the **unpriced** path the frame
//! is the GPU batch, bounded in items. Windows never mix user cap values.
//! Unit counts here are estimates; the worker reprices after decode.
//!
//! A merged window failing with a [`WorkerError`] is retried per request
//! unless a granted prediction exhausted the process's Metal allocator.
//! In that case the dispatcher retires it and returns transient slots.
//! A fatal error fails the requests the dead worker held and takes the whole
//! model down; the requests still queued go back to their callers
//! ([`Unsent`]) for the reloaded model. Every exit settles the window's grant.
//! See docs/batch-calibration-design.md, "Dispatcher windows and the batch
//! cap" onwards.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::Result;
use futures_util::future::join_all;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::cost::{CostAggregation, CostDimension, CostUnit};
use super::ledger::{
    Admission, ErrorFrameOom, FitSnapshot, Grant, GrantToken, TRIM_TRIGGER_PRESSURE,
    TRIM_TRIGGER_TRIAL, WINDOW_DEPTH_MULTIPLIER, WindowOutcome, WindowUnits, message_oom_tier,
};
use super::manager::ModelManager;
use super::slot_error::Unattempted;
use super::worker::{
    MAX_FRAME_BYTES, Worker, WorkerError, WorkerInput, WorkerOutput, estimate_input_bytes,
};

/// Payload-byte ceiling for one window, leaving room under [`MAX_FRAME_BYTES`].
pub(crate) const MAX_WINDOW_BYTES: usize = MAX_FRAME_BYTES / 2;

/// Share one host limit between the sender, the dispatcher and its estimate
/// of the queue depth. Four such windows fit the process-wide body budget.
pub(crate) fn max_window_bytes() -> usize {
    static LIMIT: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        window_bytes_for(super::cpu::probe(&super::cpu::MemRoots::default()))
    });
    *LIMIT
}

fn window_bytes_for(total_mb: Option<u64>) -> usize {
    const MIB: usize = 1024 * 1024;
    total_mb.map_or(MAX_WINDOW_BYTES, |mb| {
        (mb / 32).clamp(1, (MAX_WINDOW_BYTES / MIB) as u64) as usize * MIB
    })
}

const _: () = assert!(
    MAX_WINDOW_BYTES < MAX_FRAME_BYTES,
    "the window bound must stay under the hard frame limit"
);

/// Estimated units for an unreadable image header: ~2 MP, the pixel seed.
const PIXEL_FALLBACK_UNITS: u64 = 2_000_000;

/// Bytes per token for the `token` estimate (no tokenizer here).
pub(super) const BYTES_PER_TOKEN: u64 = 4;

/// Estimated seconds per clip for `audio-second` pricing (no decoder here).
const AUDIO_FALLBACK_SECONDS: u64 = 30;

/// Per-model dispatcher statistics for `GET /health`: written by the
/// dispatcher, read Relaxed by `health()`.
#[derive(Debug, Default)]
pub(crate) struct ModelStats {
    /// Manager-side stop request. Besides waking the dispatcher, stop a
    /// spawned window still waiting for its grant from starting a predict.
    pub stopping: std::sync::atomic::AtomicBool,
    pub queue_len: AtomicUsize,
    /// Windows currently running on replicas.
    pub in_flight_windows: AtomicUsize,
    pub replicas_total: AtomicUsize,
    /// Replicas currently idle in the free pool.
    pub replicas_free: AtomicUsize,
    /// Unit budget last sent to a worker, or 0 for an unpriced window or no dispatch.
    pub last_grant_units: AtomicU64,
    /// Inputs in the last dispatched window, or 0 if no window has run.
    pub last_window_items: AtomicU32,
    /// [`desired_in_flight_items`]; 0 = not computed yet.
    pub desired_in_flight_items: AtomicU64,
    /// Predict requests ever queued on this dispatcher.
    pub total_predict_requests: AtomicU64,
    /// Windows dispatched (not `predict` frames).
    pub total_batches: AtomicU64,
    /// Priced windows formed short of their unit budget (starved by the caller).
    pub queue_bound_windows: AtomicU64,
}

pub(crate) struct DispatchRequest {
    pub inputs: Vec<WorkerInput>,
    /// The user's max batch size: bounds items, never units.
    pub max_batch: Option<u32>,
    /// Unfinished items in the caller's job, including this request's items;
    /// 0 if the job does not know. `None` is a request of no job, which passes
    /// those of a job.
    pub remaining_items: Option<u64>,
    pub reply: oneshot::Sender<Result<Vec<WorkerOutput>>>,
}

/// The reply to a request a worker death left unsent: its inputs go back to
/// the caller, which queues them again on the reloaded model.
pub(crate) struct Unsent(pub Vec<WorkerInput>);

impl std::fmt::Display for Unsent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the model's worker died before this request was sent")
    }
}

/// Without the inputs, which can be large.
impl std::fmt::Debug for Unsent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::error::Error for Unsent {}

/// A queued request with its estimates, computed once on enqueue.
struct Queued {
    request: DispatchRequest,
    shape: WindowItem,
    largest: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct WindowItem {
    pub units: u64,
    pub bytes: usize,
    pub items: usize,
    /// Normalised by [`effective_cap`].
    pub cap: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct WindowBounds {
    /// `u64::MAX` on the unpriced path.
    pub units: u64,
    /// `usize::MAX` on the priced path without a user cap.
    pub items: usize,
    pub bytes: usize,
}

/// How long a window of several batches may run: a search for the same model
/// waits for the window in progress.
const WINDOW_TIME: Duration = Duration::from_secs(2);

/// For this long after a search the next one is likely. Windows run half as
/// long, and a job whose windows are cut for time tries no larger batch.
const SEARCHES_EXPECTED: Duration = Duration::from_secs(300);

impl WindowBounds {
    /// Fewer batches when a full window would take longer than [`WINDOW_TIME`]
    /// at the pace of the last one: at least one, or a part of one when
    /// `searches` are expected.
    fn within_time(self, last: Option<(WindowShape, Duration)>, searches: bool) -> Self {
        let Some((shape, took)) = last else {
            return self;
        };
        let size =
            (self.units as f64 / shape.units as f64).min(self.items as f64 / shape.items as f64);
        let depth = WINDOW_DEPTH_MULTIPLIER;
        let time = WINDOW_TIME / if searches { 2 } else { 1 };
        let fits = time.as_secs_f64() / (took.as_secs_f64() * size) * depth as f64;
        if fits >= depth as f64 {
            return self;
        }
        let batches = if searches && fits < 1.0 {
            fits
        } else {
            fits.trunc().max(1.0)
        };
        let part = |full: u64| (((full / depth).max(1) as f64 * batches) as u64).clamp(1, full);
        Self {
            units: part(self.units),
            items: part(self.items as u64) as usize,
            ..self
        }
    }
}

/// Messages accepted by a model's dispatcher task.
pub(crate) enum DispatchMsg {
    Predict(DispatchRequest),
    /// The ledger asks this replica to release its allocator pool;
    /// best-effort, only if it is idle ([`try_trim`]).
    Trim {
        worker: u64,
        trigger: &'static str,
    },
    /// Liveness check of the idle replicas, from the manager's sweeper.
    ReapIdle,
    /// Graceful unload: fail anything still queued, then run the worker's
    /// unload -> terminate -> kill ladder and exit the task.
    Shutdown,
}

/// A worker plus its ledger admission (`None` when unpriced); dropping the
/// admission un-charges the replica.
pub(crate) struct Replica {
    pub worker: Worker,
    pub admission: Option<Admission>,
    /// A grantless engine can still own a measured resident footprint.
    residency: Option<Admission>,
    /// This replica's last grant: the squeeze clamp for its next window.
    last_grant: Option<Grant>,
    /// The last window of a job and the time it took.
    last_window: Option<(WindowShape, Duration)>,
    /// This replica's share of the published in-flight figure.
    in_flight_share: u64,
    /// Ledger key of the spawn card; the death path's fallback when unadmitted.
    device_key: Option<String>,
}

impl Replica {
    /// The card it was admitted to, else the one it was spawned on.
    fn gpu(&self) -> Option<String> {
        self.admission
            .as_ref()
            .or(self.residency.as_ref())
            .and_then(Admission::gpu)
            .or_else(|| self.device_key.clone())
    }

    pub(crate) fn new(
        worker: Worker,
        mut admission: Option<Admission>,
        device_key: Option<String>,
    ) -> Self {
        let residency = admission.take_if(|entry| entry.resident_only);
        Self {
            worker,
            admission,
            residency,
            last_grant: None,
            last_window: None,
            in_flight_share: 0,
            device_key,
        }
    }
}

pub(crate) struct DispatcherContext {
    pub inference_id: String,
    /// Load generation; guards the death cleanup against a respawn race.
    pub generation: u64,
    pub cost: CostDimension,
    /// Item bound for the unpriced path.
    pub unpriced_window_items: u32,
    /// Back-reference for fatal-death cleanup. Weak: the manager owns the
    /// dispatcher task, not the other way around.
    pub manager: Weak<ModelManager>,
    /// Shared health counters; the manager keeps the other Arc and reads
    /// them in `health()` without touching this task.
    pub stats: Arc<ModelStats>,
    /// Bound on draining in-flight windows at unload; predicts have no deadline.
    pub unload_grace: Duration,
}

/// Estimated units for one input: pixels from the image header, tokens from
/// byte length, audio from a flat allowance. The per-item caps apply, as in
/// the worker's `packing.price_inputs`.
pub(crate) fn estimate_input_units(input: &WorkerInput, cost: &CostDimension) -> u64 {
    match cost.unit {
        CostUnit::None | CostUnit::Item => 1,
        CostUnit::Pixel => {
            let shape = input.file.as_deref().and_then(image_shape);
            if let Some(CostAggregation::TiledSum(grid)) = cost.aggregation {
                return shape.map_or_else(
                    || cost.canvas_pixels.map_or(PIXEL_FALLBACK_UNITS, u64::from),
                    |(width, height)| grid.pixels(width, height),
                );
            }
            shape
                .map(|(width, height)| u64::from(width) * u64::from(height))
                .unwrap_or(PIXEL_FALLBACK_UNITS)
                .min(cost.canvas_pixels.map_or(u64::MAX, u64::from))
        }
        CostUnit::Token => {
            let bytes = input.file.as_ref().map_or(0, |bytes| bytes.len()) + text_bytes(input);
            (bytes as u64 / BYTES_PER_TOKEN)
                .max(1)
                .min(cost.max_tokens.map_or(u64::MAX, u64::from))
        }
        CostUnit::AudioSecond => AUDIO_FALLBACK_SECONDS,
    }
}

/// Image dimensions from the header (no decode), `None` when unreadable.
fn image_shape(bytes: &[u8]) -> Option<(u32, u32)> {
    let (width, height) = image::ImageReader::new(std::io::Cursor::new(bytes))
        .with_guessed_format()
        .ok()?
        .into_dimensions()
        .ok()?;
    (width > 0 && height > 0).then_some((width, height))
}

/// Bytes of text in an input's `data`; non-strings count serialized length.
fn text_bytes(input: &WorkerInput) -> usize {
    match input.data.as_ref() {
        None => 0,
        Some(serde_json::Value::String(text)) => text.len(),
        Some(other) => other.to_string().len(),
    }
}

/// The request's priced units; `max-times-count` is approximated by the sum.
fn request_units(inputs: &[WorkerInput], cost: &CostDimension) -> WindowUnits {
    let per_item = inputs.iter().map(|input| estimate_input_units(input, cost));
    match cost.aggregation {
        Some(CostAggregation::Count) | None => WindowUnits {
            total: inputs.len() as u64,
            largest: u64::from(!inputs.is_empty()),
            next: 0,
        },
        Some(
            CostAggregation::Sum | CostAggregation::TiledSum(_) | CostAggregation::MaxTimesCount,
        ) => per_item.fold(WindowUnits::default(), |acc, units| WindowUnits {
            total: acc.total.saturating_add(units),
            largest: acc.largest.max(units),
            next: 0,
        }),
    }
}

fn request_bytes(inputs: &[WorkerInput]) -> usize {
    inputs
        .iter()
        .map(estimate_input_bytes)
        .fold(0usize, usize::saturating_add)
}

/// How many requests of the FIFO prefix form one window: in order while every
/// bound holds and the user cap matches. The first is always taken.
pub(crate) fn window_take_count(queued: &[WindowItem], bounds: WindowBounds) -> usize {
    let Some(first) = queued.first() else {
        return 0;
    };
    let mut taken = 0usize;
    let mut units = 0u64;
    let mut items = 0usize;
    let mut bytes = 0usize;
    for candidate in queued {
        if taken > 0 {
            if candidate.cap != first.cap {
                break;
            }
            let next_units = units.saturating_add(candidate.units);
            let next_items = items.saturating_add(candidate.items);
            let next_bytes = bytes.saturating_add(candidate.bytes);
            if next_units > bounds.units || next_items > bounds.items || next_bytes > bounds.bytes {
                break;
            }
        }
        units = units.saturating_add(candidate.units);
        items = items.saturating_add(candidate.items);
        bytes = bytes.saturating_add(candidate.bytes);
        taken += 1;
    }
    taken
}

/// Whether [`MAX_WINDOW_BYTES`], not an empty queue, ended this window; such a
/// window is not queue-bound.
fn closed_on_bytes(
    queued: &[WindowItem],
    taken: usize,
    bytes: usize,
    bounds: WindowBounds,
) -> bool {
    queued
        .get(taken)
        .is_some_and(|next| bytes.saturating_add(next.bytes) > bounds.bytes)
}

/// `0` means no cap on the wire.
fn effective_cap(max_batch: Option<u32>) -> Option<u32> {
    max_batch.filter(|cap| *cap > 0)
}

/// Item bound for the unpriced path: the user cap, else the fixed size; >= 1.
fn unpriced_item_bound(cap: Option<u32>, fixed: u32) -> usize {
    let bound = effective_cap(cap).unwrap_or(fixed).max(1);
    bound as usize
}

/// Item bound for the priced path: unbounded, or [`WINDOW_DEPTH_MULTIPLIER`]
/// batches of the user cap. A cap of one is one item, so an input that
/// crashes the worker takes no other with it.
fn priced_item_bound(cap: Option<u32>) -> usize {
    match effective_cap(cap) {
        Some(1) => 1,
        Some(cap) => usize::try_from(u64::from(cap).saturating_mul(WINDOW_DEPTH_MULTIPLIER))
            .unwrap_or(usize::MAX),
        None => usize::MAX,
    }
}

// ----------------------------------------------------------------------
// The desired in-flight figure and the window settle.
// See docs/batch-calibration-design.md, "The window settle" and "The
// in-flight items figure".
// ----------------------------------------------------------------------

/// Quiet gap that ends a settle (waiting for the caller's refills).
const WINDOW_SETTLE_QUIET: Duration = Duration::from_millis(2);

/// Absolute bound on one settle, from when the last window finished.
const WINDOW_SETTLE_MAX: Duration = Duration::from_millis(20);

/// Windows' worth of items a caller is asked to keep in flight.
pub(crate) const IN_FLIGHT_SLACK: u64 = 2;

/// Estimated units per item before the first window; 1 for `count` models.
fn seed_units_per_item(cost: &CostDimension) -> u64 {
    match cost.aggregation {
        Some(CostAggregation::Count) | None => 1,
        Some(CostAggregation::TiledSum(_)) => {
            cost.canvas_pixels.map_or(PIXEL_FALLBACK_UNITS, u64::from)
        }
        Some(CostAggregation::Sum | CostAggregation::MaxTimesCount) => match cost.unit {
            CostUnit::None | CostUnit::Item => 1,
            CostUnit::Pixel => {
                PIXEL_FALLBACK_UNITS.min(cost.canvas_pixels.map_or(u64::MAX, u64::from))
            }
            CostUnit::Token => TOKEN_SEED_UNITS.min(cost.max_tokens.map_or(u64::MAX, u64::from)),
            CostUnit::AudioSecond => AUDIO_FALLBACK_SECONDS,
        },
    }
}

/// Per-item token seed (~2 KiB of text); converts targets, never prices.
const TOKEN_SEED_UNITS: u64 = 512;

/// The last window's shape, to convert a unit target into items.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct WindowShape {
    pub items: u64,
    pub units: u64,
    pub bytes: u64,
}

/// Items the caller should keep in flight: `target_units` converted through
/// the last window's ratio, times [`IN_FLIGHT_SLACK`], capped by
/// [`MAX_WINDOW_BYTES`] worth of items. At least 1.
pub(crate) fn desired_in_flight_items(
    target_units: u64,
    last: WindowShape,
    seed_units_per_item: u64,
) -> u64 {
    let (items, units) = if last.items > 0 && last.units > 0 {
        (u128::from(last.items), u128::from(last.units))
    } else {
        (1u128, u128::from(seed_units_per_item.max(1)))
    };
    let want = u128::from(target_units)
        .saturating_mul(items)
        .saturating_mul(u128::from(IN_FLIGHT_SLACK))
        / units;
    let want = u64::try_from(want.max(1)).unwrap_or(u64::MAX);
    let byte_bound = if last.items > 0 && last.bytes > 0 {
        let fits =
            u128::from(max_window_bytes() as u64).saturating_mul(items) / u128::from(last.bytes);
        u64::try_from(fits.max(1)).unwrap_or(u64::MAX)
    } else {
        u64::MAX
    };
    want.min(byte_bound).max(1)
}

/// `target`, lowered to the granted window depth when the ledger squeezed it.
pub(crate) fn in_flight_target_units(target: u64, grant: Option<&Grant>) -> u64 {
    match grant {
        Some(grant) if grant.squeezed => grant
            .unit_budget
            .saturating_mul(WINDOW_DEPTH_MULTIPLIER)
            .clamp(1, target.max(1)),
        _ => target,
    }
}

/// A fatal worker death: the message for the manager's death handler, the
/// dead replica's GPU if known, and the requests it left unsent.
pub(super) struct Death {
    pub(super) message: String,
    pub(super) gpu: Option<String>,
    /// An accepted predict died without any grant to settle. The manager
    /// must bound reloads even if the device could not be priced.
    pub(super) unpriced_predict: bool,
    unsent: Vec<DispatchRequest>,
    os_memory_kill: bool,
    /// An unpriced predict ended in a crash that is no kill by the OS.
    pub(super) crashed: bool,
}

impl From<String> for Death {
    fn from(message: String) -> Self {
        Self {
            message,
            gpu: None,
            unsent: Vec::new(),
            os_memory_kill: false,
            unpriced_predict: false,
            crashed: false,
        }
    }
}

/// Why the dispatcher loop ended.
enum End {
    Graceful,
    /// A worker died fatally (message kept for the death handler).
    Fatal(Death),
}

/// Outcome of dispatching one window.
enum BatchOutcome {
    Continue,
    /// A trim finished; no window ran.
    Trimmed,
    Fatal(Death),
}

struct WindowPlan {
    items: u32,
    grant: Option<GrantToken>,
    fit: Option<FitSnapshot>,
    /// Item bound per frame on the unpriced path; `None` when priced.
    item_bound: Option<usize>,
    /// The shape the dispatch converted its figure through, for the settle's.
    shape: WindowShape,
    /// A window of searches; `shape` is the job's.
    search: bool,
}

/// Set `replica`'s share of the published in-flight figure to `share`.
/// Every change is a delta by the replica's owner, so the total stays the
/// sum of the shares whether the dispatcher or a window task writes it.
fn publish_share(stats: &ModelStats, replica: &mut Replica, share: u64) {
    let old = std::mem::replace(&mut replica.in_flight_share, share);
    stats
        .desired_in_flight_items
        .update(Relaxed, Relaxed, |total| {
            total.saturating_sub(old).saturating_add(share)
        });
}

enum SettleOutcome {
    Continue,
    /// The caller hands its replica back first.
    End(End),
}

enum MsgEffect {
    /// `Some(units)` when it queued a request.
    Applied(Option<u64>),
    End(End),
}

/// How many requests stand before the first one of a job.
fn ahead_of_jobs(queue: &VecDeque<Queued>) -> usize {
    queue
        .iter()
        .take_while(|queued| queued.request.remaining_items.is_none())
        .count()
}

/// The part of the queue the next window is taken from. A search does not
/// share a window with a waiting job, whose batch it would have to sit
/// through. After a window for searches the job gets one, so it never stops.
fn next_part(queue: &VecDeque<Queued>, after_search: bool) -> std::ops::Range<usize> {
    let searches = ahead_of_jobs(queue);
    if searches == 0 || searches == queue.len() {
        0..queue.len()
    } else if after_search {
        searches..queue.len()
    } else {
        0..searches
    }
}

/// Applies one dispatch message, for all three loops that receive them.
/// `None` is a closed channel, handled as [`DispatchMsg::Shutdown`].
async fn apply_dispatch_msg(
    msg: Option<DispatchMsg>,
    ctx: &DispatcherContext,
    queue: &mut VecDeque<Queued>,
    free: &mut Vec<Replica>,
    in_flight: &mut JoinSet<(Replica, BatchOutcome)>,
) -> MsgEffect {
    match msg {
        None | Some(DispatchMsg::Shutdown) => MsgEffect::End(End::Graceful),
        Some(DispatchMsg::Predict(request)) => {
            let queued = enqueue(request, &ctx.cost);
            let units = queued.shape.units;
            // Only jobs send `remaining_items`. Anything else is a person waiting.
            let at = match queued.request.remaining_items {
                Some(_) => queue.len(),
                None => ahead_of_jobs(queue),
            };
            queue.insert(at, queued);
            ctx.stats.queue_len.store(queue.len(), Relaxed);
            ctx.stats.total_predict_requests.fetch_add(1, Relaxed);
            MsgEffect::Applied(Some(units))
        }
        Some(DispatchMsg::Trim { worker, trigger }) => {
            try_trim(ctx, free, in_flight, worker, trigger, queue.len());
            MsgEffect::Applied(None)
        }
        Some(DispatchMsg::ReapIdle) => match reap_idle_replicas(ctx, free).await {
            Some(death) => MsgEffect::End(End::Fatal(death)),
            None => MsgEffect::Applied(None),
        },
    }
}

/// Wait briefly for the refills the last window provoked: until the queue
/// reaches `bounds.units`, [`WINDOW_SETTLE_QUIET`] passes without an arrival,
/// or `deadline`.
async fn settle_refills(
    ctx: &DispatcherContext,
    queue: &mut VecDeque<Queued>,
    rx: &mut mpsc::UnboundedReceiver<DispatchMsg>,
    free: &mut Vec<Replica>,
    in_flight: &mut JoinSet<(Replica, BatchOutcome)>,
    bounds: WindowBounds,
    deadline: tokio::time::Instant,
) -> SettleOutcome {
    let mut queued_units: u64 = queue
        .iter()
        .map(|queued| queued.shape.units)
        .fold(0u64, u64::saturating_add);
    if queued_units >= bounds.units {
        return SettleOutcome::Continue;
    }
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return SettleOutcome::Continue;
        }
        let quiet_until = (now + WINDOW_SETTLE_QUIET).min(deadline);
        tokio::select! {
            _ = tokio::time::sleep_until(quiet_until) => return SettleOutcome::Continue,
            msg = rx.recv() => match apply_dispatch_msg(msg, ctx, queue, free, in_flight).await {
                MsgEffect::End(end) => return SettleOutcome::End(end),
                MsgEffect::Applied(Some(units)) => {
                    queued_units = queued_units.saturating_add(units);
                    if queued_units >= bounds.units {
                        return SettleOutcome::Continue;
                    }
                }
                MsgEffect::Applied(None) => {}
            },
        }
    }
}

/// Per-model dispatcher task. Owns every replica; exits after graceful
/// shutdown or a fatal worker death. All queue access happens here: in order
/// of arrival, except that a search passes the requests of a job.
pub(crate) async fn run_dispatcher(
    ctx: DispatcherContext,
    replicas: Vec<Replica>,
    mut rx: mpsc::UnboundedReceiver<DispatchMsg>,
) {
    let ctx = Arc::new(ctx);
    let mut queue: VecDeque<Queued> = VecDeque::new();
    let mut free: Vec<Replica> = replicas;
    let mut in_flight: JoinSet<(Replica, BatchOutcome)> = JoinSet::new();
    let mut last_shape = WindowShape::default();
    let seed_ratio = seed_units_per_item(&ctx.cost);
    // When the last window's refills stop being expected.
    let mut refill_deadline: Option<tokio::time::Instant> = None;
    // Whether the last window was one of searches that passed a waiting job.
    let mut after_search = false;
    let mut last_search: Option<tokio::time::Instant> = None;

    let end = 'main: loop {
        while !queue.is_empty() && !free.is_empty() {
            let mut replica = free.pop().expect("checked non-empty");
            let cap = queue[next_part(&queue, after_search).start].shape.cap;
            let window_target = replica
                .admission
                .as_ref()
                .map(Admission::window_target_units);
            let full = match &replica.admission {
                Some(admission) => WindowBounds {
                    units: in_flight_target_units(
                        window_target.expect("the priced arm has an admission"),
                        replica.last_grant.as_ref(),
                    ),
                    items: priced_item_bound(cap).min(admission.window_item_bound()),
                    bytes: max_window_bytes(),
                },
                None => WindowBounds {
                    units: u64::MAX,
                    items: unpriced_item_bound(cap, ctx.unpriced_window_items),
                    bytes: max_window_bytes(),
                },
            };
            let searches = last_search.is_some_and(|at| at.elapsed() < SEARCHES_EXPECTED);
            let bounds = match &replica.admission {
                Some(_) => full.within_time(replica.last_window, searches),
                None => full,
            };
            // Settle only after a window completed, on the priced path, while
            // the queue is short.
            if let Some(deadline) = refill_deadline.take()
                && replica.admission.is_some()
            {
                match settle_refills(
                    &ctx,
                    &mut queue,
                    &mut rx,
                    &mut free,
                    &mut in_flight,
                    bounds,
                    deadline,
                )
                .await
                {
                    SettleOutcome::Continue => {}
                    SettleOutcome::End(end) => {
                        free.push(replica);
                        break 'main end;
                    }
                }
            }
            // Resuming from idle: a stale free reading would hide memory
            // another program took meanwhile from the pressure check below.
            // Only with nothing in flight here, so a hot window never waits.
            if in_flight.is_empty()
                && let Some(admission) = &replica.admission
            {
                admission.refresh_before_idle_resume().await;
            }
            // A request whose caller has gone is never sent. Recompute the
            // bounds if the front request changed.
            queue.retain(|queued| !queued.request.reply.is_closed());
            ctx.stats.queue_len.store(queue.len(), Relaxed);
            let part = next_part(&queue, after_search);
            if queue
                .get(part.start)
                .is_none_or(|front| front.shape.cap != cap)
            {
                free.push(replica);
                continue;
            }
            // A grant can assume the worker will reuse its pool. Release
            // first and leave the queue intact until we can price it again.
            if replica
                .admission
                .as_ref()
                .is_some_and(Admission::take_pressure_trim)
            {
                ctx.stats.replicas_free.store(free.len(), Relaxed);
                let inference_id = ctx.inference_id.clone();
                in_flight.spawn(async move {
                    run_trim(&inference_id, TRIM_TRIGGER_PRESSURE, replica).await
                });
                continue;
            }
            after_search = part.end < queue.len();
            if after_search {
                last_search = Some(tokio::time::Instant::now());
            }
            let shapes: Vec<WindowItem> = (queue.range(part.clone()))
                .map(|queued| queued.shape)
                .collect();
            let take = window_take_count(&shapes, bounds);
            let window: Vec<Queued> = queue.drain(part.start..part.start + take).collect();
            let (mut window_units, mut window_items, mut window_bytes) = (0u64, 0usize, 0usize);
            let mut largest = 0;
            for queued in &window {
                largest = largest.max(queued.largest);
                window_units = window_units.saturating_add(queued.shape.units);
                window_items = window_items.saturating_add(queued.shape.items);
                window_bytes = window_bytes.saturating_add(queued.shape.bytes);
            }
            let shape = WindowShape {
                items: window_items as u64,
                units: window_units,
                bytes: window_bytes as u64,
            };
            // A search says nothing about the size or the pace of the job's work.
            if shape.items > 0 && shape.units > 0 && !after_search {
                last_shape = shape;
            }
            let byte_closed = closed_on_bytes(&shapes, take, window_bytes, bounds);
            let next = (shapes.get(take))
                .filter(|next| bounds != full && next.cap == cap)
                .map_or(0, |next| next.units);
            let items = u32::try_from(window_items).unwrap_or(u32::MAX);
            // Granted before hand-off, so no headroom is promised twice.
            let plan = match &replica.admission {
                Some(admission) => {
                    let no_trials = bounds != full && searches;
                    let left = (window.iter().chain(&queue))
                        .filter_map(|queued| queued.request.remaining_items)
                        .filter(|left| *left > 0)
                        .max();
                    admission.note_remaining_items(if no_trials { Some(0) } else { left });
                    let grant = admission.request_grant_byte_bound(
                        WindowUnits {
                            total: window_units,
                            largest,
                            next,
                        },
                        cap,
                        window.len(),
                        queue.len(),
                        byte_closed,
                    );
                    if grant.is_none() {
                        // The ledger forgot this replica: use the unpriced
                        // item bound rather than go out unbounded.
                        tracing::debug!(
                            model = %ctx.inference_id,
                            "the ledger refused a grant; dispatching this window \
                             on the unpriced path"
                        );
                    }
                    let item_bound = grant
                        .is_none()
                        .then(|| unpriced_item_bound(cap, ctx.unpriced_window_items));
                    WindowPlan {
                        items,
                        fit: grant.as_ref().and_then(|_| admission.fit_to_send()),
                        grant,
                        item_bound,
                        shape: last_shape,
                        search: after_search,
                    }
                }
                None => WindowPlan {
                    items,
                    grant: None,
                    fit: None,
                    item_bound: Some(bounds.items),
                    shape: last_shape,
                    search: after_search,
                },
            };
            let planned = plan.grant.as_ref().map(GrantToken::grant);
            let share = match window_target {
                // Clamp the target, not `bounds.units`, which already carries
                // the previous clamp and would never unsqueeze.
                Some(target) => desired_in_flight_items(
                    in_flight_target_units(target, planned),
                    last_shape,
                    seed_ratio,
                ),
                // Unpriced: the user cap bounds batches, not in-flight items.
                None => u64::from(ctx.unpriced_window_items.max(1)).saturating_mul(IN_FLIGHT_SLACK),
            };
            publish_share(&ctx.stats, &mut replica, share);
            ctx.stats.queue_len.store(queue.len(), Relaxed);
            ctx.stats.replicas_free.store(free.len(), Relaxed);
            ctx.stats.total_batches.fetch_add(1, Relaxed);
            // Queue-bound: smaller than the ledger allowed and not byte-closed.
            if window_target.is_some()
                && window_units < bounds.units
                && !byte_closed
                && next == 0
                && !after_search
            {
                ctx.stats.queue_bound_windows.fetch_add(1, Relaxed);
            }
            ctx.stats.in_flight_windows.fetch_add(1, Relaxed);
            let context = Arc::clone(&ctx);
            in_flight.spawn(async move { run_batch(&context, replica, window, plan).await });
        }
        // An idle model stops counting as hungry to its neighbours, and a
        // batch size trial does not keep its pool through an empty queue.
        let mut index = 0;
        while index < free.len() {
            let trim = free[index].admission.as_ref().is_some_and(|admission| {
                admission.note_demand(queue.len());
                admission.take_trial_trim()
            });
            if trim {
                let replica = free.swap_remove(index);
                ctx.stats.replicas_free.store(free.len(), Relaxed);
                let inference_id = ctx.inference_id.clone();
                in_flight.spawn(async move {
                    run_trim(&inference_id, TRIM_TRIGGER_TRIAL, replica).await
                });
            } else {
                index += 1;
            }
        }

        tokio::select! {
            msg = rx.recv() => {
                match apply_dispatch_msg(msg, &ctx, &mut queue, &mut free, &mut in_flight).await {
                    MsgEffect::End(end) => break end,
                    MsgEffect::Applied(_) => {}
                }
            },
            Some(finished) = in_flight.join_next(), if !in_flight.is_empty() => {
                match finished {
                    Ok((replica, BatchOutcome::Continue)) => {
                        ctx.stats.in_flight_windows.fetch_sub(1, Relaxed);
                        refill_deadline = Some(tokio::time::Instant::now() + WINDOW_SETTLE_MAX);
                        // Release a trial's excess pool or return memory
                        // a squeezed neighbour needs, even when queued.
                        if let Some(trigger) = replica
                            .admission
                            .as_ref()
                            .and_then(Admission::take_boundary_trim)
                        {
                            let inference_id = ctx.inference_id.clone();
                            in_flight.spawn(async move {
                                run_trim(&inference_id, trigger, replica).await
                            });
                        } else {
                            free.push(replica);
                            ctx.stats.replicas_free.store(free.len(), Relaxed);
                        }
                    }
                    Ok((replica, BatchOutcome::Trimmed)) => {
                        free.push(replica);
                        ctx.stats.replicas_free.store(free.len(), Relaxed);
                    }
                    Ok((replica, BatchOutcome::Fatal(mut death))) => {
                        // Before the kill: the admission goes with the Replica.
                        death.gpu = death.gpu.or_else(|| replica.gpu());
                        death.os_memory_kill = replica.worker.last_death()
                            .is_some_and(|exit| exit.os_memory_kill());
                        replica.worker.kill().await;
                        break End::Fatal(death);
                    }
                    Err(join_err) => break End::Fatal(
                        format!(
                            "a dispatch window task for model {} panicked: {join_err}",
                            ctx.inference_id
                        )
                        .into(),
                    ),
                }
            }
        }
        loop {
            let Ok(msg) = rx.try_recv() else { break };
            match apply_dispatch_msg(Some(msg), &ctx, &mut queue, &mut free, &mut in_flight).await {
                MsgEffect::End(end) => break 'main end,
                MsgEffect::Applied(_) => {}
            }
        }
    };

    match end {
        End::Graceful => {
            let failed = refuse_unloaded(
                take_queued(&mut queue, &mut rx).await.into_iter(),
                &ctx.inference_id,
            );
            if failed > 0 {
                tracing::info!(
                    model = %ctx.inference_id,
                    requests = failed,
                    "failed the queued predicts of an unloaded model"
                );
            }
            let deaths = drain_in_flight(&ctx, &mut in_flight, &mut free, false).await;
            let voluntary = deaths.is_empty();
            let unsent = settle_deaths(&ctx, deaths);
            // Keep the reservation until each worker actually exits. An
            // automatic reload after a death must retain the paging cap.
            let results = join_all(free.into_iter().map(|replica| async move {
                let result = replica.worker.shutdown().await;
                if voluntary
                    && result.as_ref().is_ok_and(|status| status.success())
                    && let Some(admission) = replica.admission.or(replica.residency)
                {
                    admission.finish_unload();
                }
                result
            }))
            .await;
            for result in results {
                if let Err(err) = result {
                    tracing::warn!(
                        model = %ctx.inference_id,
                        "worker did not shut down gracefully: {err:#}"
                    );
                }
            }
            // After the ladder, so their callers reload with these replicas freed.
            unsent.into_iter().for_each(hand_back);
        }
        End::Fatal(death) => {
            // Return memory promptly on a possible OS kill. Ordinary crashes
            // allow other replicas to finish within the unload grace.
            let drained =
                drain_in_flight(&ctx, &mut in_flight, &mut free, death.os_memory_kill).await;
            join_all(free.into_iter().map(|replica| replica.worker.kill())).await;
            ctx.stats.queue_len.store(0, Relaxed);
            ctx.stats.in_flight_windows.store(0, Relaxed);
            ctx.stats.replicas_free.store(0, Relaxed);
            // Settled before the requests go back, so their callers load a new set.
            settle_deaths(&ctx, std::iter::once(death).chain(drained).collect())
                .into_iter()
                .chain(take_queued(&mut queue, &mut rx).await)
                .for_each(hand_back);
        }
    }
}

/// Report `deaths` to the manager and return the requests they left unsent,
/// in order. No death, no report.
fn settle_deaths(ctx: &DispatcherContext, deaths: Vec<Death>) -> Vec<DispatchRequest> {
    if !deaths.is_empty()
        && let Some(manager) = ctx.manager.upgrade()
    {
        manager.handle_worker_death(&ctx.inference_id, ctx.generation, &deaths);
    }
    deaths.into_iter().flat_map(|death| death.unsent).collect()
}

/// Close the channel and take every request still queued or in it.
async fn take_queued(
    queue: &mut VecDeque<Queued>,
    rx: &mut mpsc::UnboundedReceiver<DispatchMsg>,
) -> Vec<DispatchRequest> {
    rx.close();
    let mut requests: Vec<DispatchRequest> = queue.drain(..).map(|queued| queued.request).collect();
    // A concurrent sender may have reserved a slot before close without
    // publishing its request yet. Wait for those sends before dropping rx.
    while let Some(msg) = rx.recv().await {
        if let DispatchMsg::Predict(request) = msg {
            requests.push(request);
        }
    }
    requests
}

/// Allow up to one unload grace for healthy siblings, unless the OS may
/// already be killing workers under memory pressure. Even then, collect
/// completed tasks: JoinSet::shutdown would discard a second death and the
/// unsent requests it owns along with the tasks it actually cancelled.
async fn drain_in_flight(
    ctx: &DispatcherContext,
    in_flight: &mut JoinSet<(Replica, BatchOutcome)>,
    free: &mut Vec<Replica>,
    mut abort: bool,
) -> Vec<Death> {
    let mut deaths = Vec::new();
    let start = tokio::time::Instant::now();
    let remaining = || ctx.unload_grace.saturating_sub(start.elapsed());
    if abort {
        in_flight.abort_all();
    }
    loop {
        let finished = if abort {
            in_flight.join_next().await
        } else {
            match timeout(remaining(), in_flight.join_next()).await {
                Ok(finished) => finished,
                Err(_) => {
                    tracing::warn!(
                        model = %ctx.inference_id,
                        grace_secs = ctx.unload_grace.as_secs(),
                        stuck_windows = in_flight.len(),
                        "in-flight predicts did not finish within the unload grace; killing their workers"
                    );
                    in_flight.abort_all();
                    abort = true;
                    continue;
                }
            }
        };
        match finished {
            None => break,
            Some(Ok((replica, BatchOutcome::Continue | BatchOutcome::Trimmed))) => {
                free.push(replica)
            }
            Some(Ok((replica, BatchOutcome::Fatal(mut death)))) => {
                tracing::warn!(
                    model = %ctx.inference_id,
                    "replica died while draining: {}",
                    death.message
                );
                if !abort
                    && replica
                        .worker
                        .last_death()
                        .is_some_and(|exit| exit.os_memory_kill())
                {
                    in_flight.abort_all();
                    abort = true;
                }
                death.gpu = death.gpu.or_else(|| replica.gpu());
                deaths.push(death);
                // Dropping a Worker after abort or timeout still terminates
                // its process group, just as dropping its window task does.
                if !abort {
                    let _ = timeout(remaining(), replica.worker.kill()).await;
                }
            }
            Some(Err(join_err)) if join_err.is_cancelled() => {}
            Some(Err(join_err)) => tracing::error!(
                model = %ctx.inference_id,
                "dispatch window task panicked while draining: {join_err}"
            ),
        }
    }
    deaths
}

/// Act on a [`DispatchMsg::ReapIdle`]: return the first idle replica's death,
/// for the normal death path.
async fn reap_idle_replicas(ctx: &DispatcherContext, free: &mut [Replica]) -> Option<Death> {
    for replica in free.iter_mut() {
        let Some(death) = replica.worker.reap_if_exited().await else {
            continue;
        };
        tracing::warn!(
            model = %ctx.inference_id,
            pid = ?death.pid,
            "an idle replica's worker process was found dead by the liveness sweep; \
             taking the model down so the next request reloads it"
        );
        return Some(Death {
            message: format!(
                "inferio worker for model {} exited while idle: {death}",
                ctx.inference_id
            ),
            gpu: replica.gpu(),
            unsent: Vec::new(),
            os_memory_kill: death.os_memory_kill(),
            unpriced_predict: false,
            crashed: false,
        });
    }
    None
}

/// Act on a [`DispatchMsg::Trim`], or decline silently when the replica is
/// busy or gone or work is queued; the ledger asks again later.
fn try_trim(
    ctx: &DispatcherContext,
    free: &mut Vec<Replica>,
    in_flight: &mut JoinSet<(Replica, BatchOutcome)>,
    worker_id: u64,
    trigger: &'static str,
    queue_len: usize,
) {
    if queue_len > 0 {
        return;
    }
    let Some(position) = free.iter().position(|replica| {
        replica
            .admission
            .as_ref()
            .is_some_and(|admission| admission.worker_id() == worker_id)
    }) else {
        return;
    };
    let replica = free.remove(position);
    ctx.stats.replicas_free.store(free.len(), Relaxed);
    let inference_id = ctx.inference_id.clone();
    in_flight.spawn(async move { run_trim(&inference_id, trigger, replica).await });
}

/// Trim one idle replica and report the result to the ledger. A worker
/// `error` is a decline; a fatal error is handled like a fatal predict.
async fn run_trim(
    inference_id: &str,
    trigger: &'static str,
    mut replica: Replica,
) -> (Replica, BatchOutcome) {
    match replica.worker.trim().await {
        Ok(reply) => {
            if let Some(admission) = &replica.admission {
                admission.finish_trim(reply).await;
            }
            (replica, BatchOutcome::Trimmed)
        }
        Err(err) if err.downcast_ref::<WorkerError>().is_some() => {
            if let Some(admission) = &replica.admission {
                admission.note_trim_declined();
            }
            tracing::debug!(
                model = %inference_id,
                trigger,
                "this replica declined to release its allocator pool: {err:#}"
            );
            (replica, BatchOutcome::Trimmed)
        }
        Err(err) => (replica, BatchOutcome::Fatal(format!("{err:#}").into())),
    }
}

fn enqueue(request: DispatchRequest, cost: &CostDimension) -> Queued {
    let units = request_units(&request.inputs, cost);
    let shape = WindowItem {
        units: units.total,
        bytes: request_bytes(&request.inputs),
        items: request.inputs.len(),
        cap: effective_cap(request.max_batch),
    };
    Queued {
        request,
        shape,
        largest: units.largest,
    }
}

/// Dispatch one window to one replica, reply on every path, and settle the
/// window's grant exactly once.
async fn run_batch(
    ctx: &DispatcherContext,
    mut replica: Replica,
    window: Vec<Queued>,
    plan: WindowPlan,
) -> (Replica, BatchOutcome) {
    let WindowPlan {
        items,
        grant,
        fit,
        item_bound,
        shape,
        search,
    } = plan;
    let grant = if let Some(token) = grant {
        // Wait inside this window's task so the dispatcher can keep
        // settling other windows, including our own model's replicas.
        let cancelled = || {
            ctx.stats
                .stopping
                .load(std::sync::atomic::Ordering::Acquire)
                || window.iter().all(|queued| queued.request.reply.is_closed())
        };
        match token.wait_for_room(cancelled).await {
            Some(token) => Some(token),
            // Cancelled, stopping, or the replica is already retired.
            None => {
                refuse_unloaded(window.into_iter().map(|q| q.request), &ctx.inference_id);
                return (replica, BatchOutcome::Continue);
            }
        }
    } else {
        None
    };
    // This is the dispatch boundary. After it, even a shutdown must
    // preserve the worker's real answer or an ambiguous delivery failure.
    if ctx
        .stats
        .stopping
        .load(std::sync::atomic::Ordering::Acquire)
    {
        refuse_unloaded(window.into_iter().map(|q| q.request), &ctx.inference_id);
        return (replica, BatchOutcome::Continue);
    }
    let attached = grant.as_ref().map(|token| *token.grant());
    // A wait can resize the grant or refuse the window entirely. Keep
    // the previous dispatch visible until this replica has work to send.
    replica.last_grant = attached;
    ctx.stats.last_grant_units.store(
        attached.as_ref().map_or(0, |grant| grant.unit_budget),
        Relaxed,
    );
    ctx.stats.last_window_items.store(items, Relaxed);
    let sent = tokio::time::Instant::now();
    let (mut outcome, ledger, held) = run_window(
        &ctx.inference_id,
        &mut replica.worker,
        window,
        attached.as_ref(),
        fit.as_ref(),
        item_bound,
    )
    .await;
    if !search && shape.units > 0 {
        replica.last_window = Some((shape, sent.elapsed()));
    }
    if replica.admission.is_none() {
        match (&mut outcome, ledger) {
            (
                BatchOutcome::Fatal(death),
                WindowOutcome::WorkerCrashed
                | WindowOutcome::WorkerFaulted
                | WindowOutcome::WorkerDied,
            ) => {
                death.unpriced_predict = true;
                death.crashed = !matches!(ledger, WindowOutcome::WorkerDied);
            }
            (BatchOutcome::Continue, WindowOutcome::Responded { oom: None }) => {
                if let Some(manager) = ctx.manager.upgrade() {
                    manager.clear_unpriced_deaths(&ctx.inference_id, ctx.generation, replica.gpu());
                }
            }
            _ => {}
        }
    }
    let verdict = grant.and_then(|token| token.finish(ledger));
    // The settle can start or end a trial. Publish the figure it leaves
    // before the replies, which is when the caller reads it; otherwise the
    // caller sizes the next window's refills for the old size.
    let settled_share = (replica.admission.as_ref())
        .filter(|_| attached.is_some())
        .map(|admission| {
            desired_in_flight_items(
                in_flight_target_units(admission.window_target_units(), attached.as_ref()),
                shape,
                seed_units_per_item(&ctx.cost),
            )
        });
    if let Some(share) = settled_share {
        publish_share(&ctx.stats, &mut replica, share);
    }
    held.send();
    // A replica that cannot run one item ends the model; the queue goes back
    // to its callers and meets the load cooldown.
    let outcome = match verdict {
        Some(verdict) if !matches!(outcome, BatchOutcome::Fatal(_)) => BatchOutcome::Fatal(Death {
            message: verdict.to_string(),
            gpu: Some(verdict.gpu),
            unsent: Vec::new(),
            os_memory_kill: false,
            unpriced_predict: false,
            crashed: false,
        }),
        _ => outcome,
    };
    (replica, outcome)
}

type HeldReply = (
    oneshot::Sender<Result<Vec<WorkerOutput>>>,
    Vec<WorkerOutput>,
);

/// The replies of a window that ran, held until its grant has settled
/// ([`run_batch`]). A failed or partly failed window answers as it goes.
#[must_use]
struct HeldReplies(Vec<HeldReply>);

impl HeldReplies {
    fn none() -> Self {
        Self(Vec::new())
    }

    fn send(self) {
        for (reply, outputs) in self.0 {
            let _ = reply.send(Ok(outputs));
        }
    }
}

/// [`run_window`], replying at once.
#[cfg(test)]
async fn run_batch_inner(
    inference_id: &str,
    worker: &mut Worker,
    window: Vec<Queued>,
    grant: Option<&Grant>,
    fit: Option<&FitSnapshot>,
    item_bound: Option<usize>,
) -> (BatchOutcome, WindowOutcome) {
    let (batch, outcome, held) =
        run_window(inference_id, worker, window, grant, fit, item_bound).await;
    held.send();
    (batch, outcome)
}

fn exhausted_mps(err: &anyhow::Error, grant: Option<&Grant>) -> bool {
    // Only a booked window has the restart cap and consecutive-failure guard.
    grant.is_some()
        && err
            .downcast_ref::<WorkerError>()
            .is_some_and(|e| e.exhausted_mps)
}

/// The worker attempted this window. Never return it as unsent, retry it on
/// the stalled allocator, or report a verdict on any input's contents.
fn retire_mps(
    requests: impl IntoIterator<Item = (DispatchRequest, usize)>,
) -> (BatchOutcome, WindowOutcome, HeldReplies) {
    use super::slot_error::{SlotError, SlotErrorClass};

    let message = "Prediction ran out of Metal memory even at one input. The worker retained its pool with no allocator room and will be stopped. Free memory or check the GPU-MPS limit before retrying.";
    let error = WorkerOutput::Error(SlotError {
        class: SlotErrorClass::Transient,
        message: message.to_owned(),
    });
    let replies = requests
        .into_iter()
        .map(|(request, count)| (request.reply, vec![error.clone(); count]))
        .collect();
    (
        BatchOutcome::Fatal(message.to_owned().into()),
        WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::ExhaustedMps),
        },
        HeldReplies(replies),
    )
}

async fn run_window(
    inference_id: &str,
    worker: &mut Worker,
    mut window: Vec<Queued>,
    grant: Option<&Grant>,
    fit: Option<&FitSnapshot>,
    item_bound: Option<usize>,
) -> (BatchOutcome, WindowOutcome, HeldReplies) {
    if window.len() == 1 {
        let request = window.pop().expect("window has one request").request;
        return run_single_held(inference_id, worker, request, grant, fit, item_bound).await;
    }

    let counts: Vec<usize> = window
        .iter()
        .map(|queued| queued.request.inputs.len())
        .collect();
    let mut combined: Vec<WorkerInput> = Vec::with_capacity(counts.iter().sum());
    for queued in &mut window {
        combined.append(&mut queued.request.inputs);
    }
    let mut window: Vec<DispatchRequest> =
        window.into_iter().map(|queued| queued.request).collect();

    match predict_chunked(inference_id, worker, &combined, grant, fit, item_bound).await {
        Ok(outputs) => {
            let held = window
                .into_iter()
                .zip(split_window_outputs(outputs, &counts))
                .map(|(request, slice)| (request.reply, slice))
                .collect();
            (
                BatchOutcome::Continue,
                WindowOutcome::Responded { oom: None },
                HeldReplies(held),
            )
        }
        Err(err) if exhausted_mps(&err, grant) => retire_mps(window.into_iter().zip(counts)),
        Err(err) if err.downcast_ref::<WorkerError>().is_some() => {
            // The worker is alive: retry each request alone.
            let mut oom = error_reports_oom(&err);
            tracing::warn!(
                model = %inference_id,
                oom = oom.is_some(),
                "merged batch of {} requests failed, falling back to per-request prediction: {err:#}",
                window.len()
            );
            let retry_grant = if oom.is_some() {
                halved_for_retry(grant)
            } else {
                grant.copied()
            };
            let retry_grant = retry_grant.as_ref();
            let mut remaining = window.drain(..).zip(counts);
            while let Some((request, count)) = remaining.next() {
                let inputs = combined.drain(..count).collect::<Vec<_>>();
                if request.reply.is_closed() {
                    continue;
                }
                match predict_chunked(inference_id, worker, &inputs, retry_grant, None, item_bound)
                    .await
                {
                    Ok(outputs) => {
                        let _ = request.reply.send(Ok(outputs));
                    }
                    Err(individual_err) if exhausted_mps(&individual_err, retry_grant) => {
                        // All remaining requests were part of the attempted
                        // merged window. Already delivered replies stand.
                        return retire_mps(std::iter::once((request, count)).chain(remaining));
                    }
                    Err(individual_err) => {
                        let fatal = individual_err.downcast_ref::<WorkerError>().is_none();
                        let settle = fatal_settlement(worker);
                        // A device failure still needs device backoff if a
                        // previous attempt failed on the host.
                        if oom.is_none() || oom == Some(ErrorFrameOom::HostRam) {
                            oom = error_reports_oom(&individual_err).or(oom);
                        }
                        let message = format!("{individual_err:#}");
                        let _ = request.reply.send(Err(individual_err));
                        if fatal {
                            let unsent = remaining
                                .map(|(mut request, count)| {
                                    request.inputs = combined.drain(..count).collect();
                                    request
                                })
                                .collect();
                            let death = Death {
                                unsent,
                                ..Death::from(message)
                            };
                            return (BatchOutcome::Fatal(death), settle, HeldReplies::none());
                        }
                    }
                }
            }
            (
                BatchOutcome::Continue,
                WindowOutcome::Responded { oom },
                HeldReplies::none(),
            )
        }
        Err(err) => {
            let settle = fatal_settlement(worker);
            let message = format!("{err:#}");
            fail_requests(window.into_iter(), &message);
            (
                BatchOutcome::Fatal(message.into()),
                settle,
                HeldReplies::none(),
            )
        }
    }
}

/// Whether a dispatch error reports an out-of-memory condition, and which
/// tier said so. Reads only the message and traceback, not the stderr tail.
fn error_reports_oom(err: &anyhow::Error) -> Option<ErrorFrameOom> {
    match err.downcast_ref::<WorkerError>() {
        Some(worker) => {
            message_oom_tier(&worker.message).or_else(|| message_oom_tier(&worker.traceback))
        }
        None => message_oom_tier(&format!("{err:#}")),
    }
}

/// How a fatal dispatch failure settles with the ledger:
/// [`WindowOutcome::WorkerDied`] only for a worker that really died, claimed
/// once ([`Worker::take_death`]).
fn fatal_settlement(worker: &mut Worker) -> WindowOutcome {
    if !worker.take_death() {
        WindowOutcome::Aborted
    } else if worker
        .last_death()
        .is_some_and(|death| death.native_fault())
    {
        WindowOutcome::WorkerFaulted
    } else if worker
        .last_death()
        .is_some_and(|death| death.possible_memory_kill())
    {
        WindowOutcome::WorkerDied
    } else {
        WindowOutcome::WorkerCrashed
    }
}

/// [`run_single_held`], replying at once.
#[cfg(test)]
async fn run_single(
    inference_id: &str,
    worker: &mut Worker,
    request: DispatchRequest,
    grant: Option<&Grant>,
    fit: Option<&FitSnapshot>,
    item_bound: Option<usize>,
) -> (BatchOutcome, WindowOutcome) {
    let (batch, outcome, held) =
        run_single_held(inference_id, worker, request, grant, fit, item_bound).await;
    held.send();
    (batch, outcome)
}

/// Dispatch a lone request, split into frames by [`frame_chunks`]. A
/// [`WorkerError`] on any frame fails the whole request.
async fn run_single_held(
    inference_id: &str,
    worker: &mut Worker,
    request: DispatchRequest,
    grant: Option<&Grant>,
    fit: Option<&FitSnapshot>,
    item_bound: Option<usize>,
) -> (BatchOutcome, WindowOutcome, HeldReplies) {
    match predict_chunked(
        inference_id,
        worker,
        &request.inputs,
        grant,
        fit,
        item_bound,
    )
    .await
    {
        Ok(outputs) => {
            let held = HeldReplies(vec![(request.reply, outputs)]);
            (
                BatchOutcome::Continue,
                WindowOutcome::Responded { oom: None },
                held,
            )
        }
        Err(err) if exhausted_mps(&err, grant) => {
            let count = request.inputs.len();
            retire_mps([(request, count)])
        }
        Err(err) => {
            let fatal = err.downcast_ref::<WorkerError>().is_none();
            let settle = fatal_settlement(worker);
            let oom = error_reports_oom(&err);
            let message = format!("{err:#}");
            let _ = request.reply.send(Err(err));
            if fatal {
                (
                    BatchOutcome::Fatal(message.into()),
                    settle,
                    HeldReplies::none(),
                )
            } else {
                (
                    BatchOutcome::Continue,
                    WindowOutcome::Responded { oom },
                    HeldReplies::none(),
                )
            }
        }
    }
}

/// Frame boundaries within a slice: at `item_bound` when set, and always at
/// `byte_bound` (a lone request can exceed a window's byte bound).
fn frame_chunks(
    inputs: &[WorkerInput],
    item_bound: Option<usize>,
    byte_bound: usize,
) -> Vec<usize> {
    let items = item_bound.unwrap_or(usize::MAX).max(1);
    let mut chunks: Vec<usize> = Vec::new();
    let mut current = 0usize;
    let mut bytes = 0usize;
    for input in inputs {
        let cost = estimate_input_bytes(input);
        let would_overflow =
            current > 0 && (current >= items || bytes.saturating_add(cost) > byte_bound);
        if would_overflow {
            chunks.push(current);
            current = 0;
            bytes = 0;
        }
        current += 1;
        bytes = bytes.saturating_add(cost);
    }
    if current > 0 {
        chunks.push(current);
    }
    chunks
}

/// Send `inputs` in as many frames as the bounds require; outputs in order.
/// `fit` rides only the first frame.
async fn predict_chunked(
    inference_id: &str,
    worker: &mut Worker,
    inputs: &[WorkerInput],
    grant: Option<&Grant>,
    fit: Option<&FitSnapshot>,
    item_bound: Option<usize>,
) -> Result<Vec<WorkerOutput>> {
    let chunks = frame_chunks(inputs, item_bound, max_window_bytes());
    if chunks.len() <= 1 {
        return worker.predict(inputs, grant, fit).await;
    }
    tracing::debug!(
        model = %inference_id,
        chunks = chunks.len(),
        "splitting {} inputs across several predict frames",
        inputs.len()
    );
    let mut outputs = Vec::with_capacity(inputs.len());
    let mut offset = 0usize;
    for (index, count) in chunks.into_iter().enumerate() {
        let chunk = &inputs[offset..offset + count];
        let fit = if index == 0 { fit } else { None };
        let mut produced = worker.predict(chunk, grant, fit).await?;
        outputs.append(&mut produced);
        offset += count;
    }
    Ok(outputs)
}

/// The grant for per-request retries after an out-of-memory: half the units,
/// so the packer cannot rebuild the batch that failed.
fn halved_for_retry(grant: Option<&Grant>) -> Option<Grant> {
    grant.map(|grant| Grant {
        unit_budget: (grant.unit_budget / 2).max(1),
        ..*grant
    })
}

/// Cut a merged window's outputs back into one slice per request, by
/// position (error slots included).
fn split_window_outputs(
    mut outputs: Vec<WorkerOutput>,
    counts: &[usize],
) -> Vec<Vec<WorkerOutput>> {
    let mut slices = Vec::with_capacity(counts.len());
    for &count in counts {
        let rest = outputs.split_off(count);
        slices.push(outputs);
        outputs = rest;
    }
    slices
}

/// Only for work still waiting to start when the manager unloaded a model.
fn refuse_unloaded(requests: impl Iterator<Item = DispatchRequest>, model: &str) -> usize {
    let message = format!("model {model} was unloaded");
    requests
        .map(|request| {
            request
                .reply
                .send(Err(Unattempted::unloaded(&message)))
                .is_ok()
        })
        .filter(|&waiting| waiting)
        .count()
}

/// Fail every request with a copy of the same message; returns how many
/// callers were still waiting.
fn fail_requests(requests: impl Iterator<Item = DispatchRequest>, message: &str) -> usize {
    // Every caller fails requests that never reached a model.
    requests
        .map(|request| request.reply.send(Err(Unattempted::error(message))).is_ok())
        .filter(|&waiting| waiting)
        .count()
}

/// Return a request a death left unsent to its caller, as [`Unsent`].
fn hand_back(request: DispatchRequest) {
    let DispatchRequest { inputs, reply, .. } = request;
    let _ = reply.send(Err(anyhow::Error::new(Unsent(inputs))));
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use serde_json::json;

    fn shape(units: u64, items: usize, cap: Option<u32>) -> WindowItem {
        WindowItem {
            units,
            bytes: 0,
            items,
            cap,
        }
    }

    #[tokio::test]
    async fn exhausted_metal_windows_settle_each_request_without_replay() {
        use super::super::worker::testing::frame_harness;

        for mode in ["mps-single", "mps-merged", "mps-fallback"] {
            let mut worker = frame_harness(mode, vec![]).await.unwrap();
            let requests = if mode == "mps-single" {
                vec![vec![1]]
            } else {
                vec![vec![0], vec![1], vec![2, 3]]
            };
            let mut replies = Vec::new();
            let mut window = Vec::new();
            for data in requests {
                let (mut request, answer) = lone_request();
                replies.push((answer, data.len()));
                request.inputs = data.into_iter().map(|n| json_input(json!(n))).collect();
                window.push(enqueue(request, &item_cost(4)));
            }
            let grant = test_grant(4, false);
            let (batch, outcome) =
                run_batch_inner("test/frames", &mut worker, window, Some(&grant), None, None).await;
            assert!(matches!(batch, BatchOutcome::Fatal(death) if death.unsent.is_empty()));
            assert_eq!(
                outcome,
                WindowOutcome::Responded {
                    oom: Some(ErrorFrameOom::ExhaustedMps)
                }
            );
            for (index, (mut answer, count)) in replies.into_iter().enumerate() {
                let slots = answer.try_recv().unwrap().unwrap();
                if mode == "mps-fallback" && index == 0 {
                    assert_eq!(slots, vec![WorkerOutput::Json(json!(0))]);
                    continue;
                }
                assert_eq!(slots.len(), count);
                for slot in slots {
                    let WorkerOutput::Error(err) = slot else {
                        panic!("unexpected success")
                    };
                    assert_eq!(err.class.as_str(), "transient");
                    assert!(
                        err.message.contains("Metal memory") && !err.message.contains("private")
                    );
                }
            }
            // One measurement per predict, including the failing attempt.
            // No fallback follows allocator exhaustion. In fallback mode
            // the first request completed before the second hit the limit.
            let calls: Vec<_> = worker
                .telemetry()
                .lock()
                .unwrap()
                .measurements()
                .map(|s| (s.measurement.items.unwrap(), s.measurement.oom))
                .collect();
            match mode {
                "mps-single" => assert_eq!(calls, [(1, true)]),
                "mps-merged" => assert_eq!(calls, [(4, true)]),
                _ => assert_eq!(calls, [(4, false), (1, false), (1, true)]),
            }
            worker.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn exhausted_metal_without_a_grant_keeps_the_request_error() {
        use super::super::worker::testing::frame_harness;

        let mut worker = frame_harness("mps-single", vec![]).await.unwrap();
        let (request, answer) = lone_request();
        let (batch, outcome) =
            run_single("test/frames", &mut worker, request, None, None, None).await;
        assert!(matches!(batch, BatchOutcome::Continue));
        assert_eq!(
            outcome,
            WindowOutcome::Responded {
                oom: Some(ErrorFrameOom::Marker)
            }
        );
        let error = answer.await.unwrap().unwrap_err();
        assert!(error.downcast_ref::<WorkerError>().unwrap().exhausted_mps);
        worker.shutdown().await.unwrap();
    }

    fn bounds(units: u64, items: usize, bytes: usize) -> WindowBounds {
        WindowBounds {
            units,
            items,
            bytes,
        }
    }

    fn cost(unit: CostUnit, aggregation: Option<CostAggregation>) -> CostDimension {
        CostDimension {
            unit,
            aggregation,
            epoch: 1,
            seed_units: Some(8),
            opening_units: None,
            degraded: false,
            canvas_pixels: None,
            max_tokens: None,
        }
    }

    fn test_grant(unit_budget: u64, squeezed: bool) -> Grant {
        Grant {
            unit_budget,
            mb: 512,
            unit: CostUnit::Item,
            aggregation: CostAggregation::Count,
            user_cap_items: None,
            canvas_pixels: None,
            max_tokens: None,
            squeezed,
            fixed_mb: 0,
            fixed_allocated_mb: 0,
            device_reserve_mb: 0,
            ram_mb: 0,
            ram_fixed_mb: 0,
            ram_reserve_mb: 0,
            keep_pool: false,
        }
    }

    #[test]
    fn host_size_bounds_encoded_windows_without_excluding_a_large_singleton() {
        let mib = 1024 * 1024;
        assert_eq!(window_bytes_for(None), MAX_WINDOW_BYTES);
        assert_eq!(window_bytes_for(Some(8_192)), 256 * mib);
        assert_eq!(window_bytes_for(Some(32_768)), MAX_WINDOW_BYTES);
        assert_eq!(window_bytes_for(Some(u64::MAX)), MAX_WINDOW_BYTES);
        let budget = window_bytes_for(Some(32));
        let inputs = [sized(budget + 1), sized(64)];
        assert_eq!(frame_chunks(&inputs, Some(32), budget), [1, 1]);
    }

    fn file_input(bytes: Vec<u8>) -> WorkerInput {
        WorkerInput {
            data: None,
            file: Some(bytes.into()),
            ..WorkerInput::default()
        }
    }

    fn json_input(data: serde_json::Value) -> WorkerInput {
        WorkerInput {
            data: Some(data),
            ..WorkerInput::default()
        }
    }

    fn sized(bytes: usize) -> WorkerInput {
        file_input(vec![0u8; bytes])
    }

    fn png_rgb(width: u32, height: u32) -> Vec<u8> {
        let image = image::RgbImage::new(width, height);
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::DynamicImage::ImageRgb8(image)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .expect("encodes");
        bytes.into_inner()
    }

    fn window(items: u64, units: u64, bytes: u64) -> WindowShape {
        WindowShape {
            items,
            units,
            bytes,
        }
    }

    /// The unit target becomes an item count through the last window's
    /// measured items-per-unit ratio, a seed before the first window, and the
    /// payload-byte wall. The seed itself mirrors [`request_units`]: 1 for a
    /// count-aggregated model whatever its unit.
    #[test]
    fn the_desired_figure_converts_the_unit_target_into_items() {
        let none = WindowShape::default();
        let m = window(10, 20_000_000, 0);
        let px = PIXEL_FALLBACK_UNITS;
        let wall = max_window_bytes() as u64;
        for (target, last, seed, want, label) in [
            (192, none, 1, 384, "the seed ratio, x2 merge slack"),
            (3 * px, none, px, 6, "the pixel seed ratio"),
            (100_000_000, m, 1, 100, "2 MP/item measured, 50 items x2"),
            (100_000_000, window(20, 20_000_000, 0), 1, 200, "halved"),
            (100_000_000, m, px * 1000, 100, "measured wins"),
            (1, m, 1, 1, "never zero"),
            (1_000, window(4, 4, wall), 1, 4, "a window at the byte wall"),
            (2, window(4, 4, wall / 2), 1, 4, "the unit target binds"),
            (1_000, window(4, 4, wall / 2), 1, 8, "the byte bound binds"),
            (1_000, window(4, 4, 0), 1, 2_000, "no bytes, no byte bound"),
        ] {
            assert_eq!(desired_in_flight_items(target, last, seed), want, "{label}");
        }
        let (count, sum) = (Some(CostAggregation::Count), Some(CostAggregation::Sum));
        const AUDIO_SEED: u64 = AUDIO_FALLBACK_SECONDS;
        let mtc = Some(CostAggregation::MaxTimesCount);
        for (dimension, want, label) in [
            (cost(CostUnit::Item, None), 1, "no aggregation"),
            (cost(CostUnit::Pixel, count), 1, "count prices by items"),
            (cost(CostUnit::Pixel, sum), px, "pixel/sum"),
            (cost(CostUnit::AudioSecond, mtc), AUDIO_SEED, "audio"),
        ] {
            assert_eq!(seed_units_per_item(&dimension), want, "{label}");
        }
    }

    /// A squeezed grant is published and bounded as the budget the GPU could
    /// afford; an unsqueezed grant, or none at all, keeps the target.
    #[test]
    fn a_squeezed_grant_lowers_the_published_target() {
        let target = 1_024 * WINDOW_DEPTH_MULTIPLIER;
        let depth = WINDOW_DEPTH_MULTIPLIER;
        let published = |target, held: Option<Grant>| in_flight_target_units(target, held.as_ref());
        for (held, want, label) in [
            (Some(test_grant(11, true)), 11 * depth, "the granted depth"),
            (Some(test_grant(11, false)), target, "unsqueezed"),
            (None, target, "no grant at all"),
        ] {
            assert_eq!(published(target, held), want, "{label}");
        }
        let clamp = Some(test_grant(64, true));
        assert_eq!(published(8, clamp), 8, "never above the target it clamps");
        assert_eq!(published(0, Some(test_grant(0, true))), 1, "never zero");

        // End to end through the conversion at one unit per item.
        let last = window(1_936, 1_936, 0);
        for (held, want) in [
            (test_grant(11, false), target * IN_FLIGHT_SLACK),
            (test_grant(11, true), 11 * depth * IN_FLIGHT_SLACK),
        ] {
            let clamped = in_flight_target_units(target, Some(&held));
            assert_eq!(desired_in_flight_items(clamped, last, 1), want);
        }

        // The clamp can bound a window below one request's own size. The
        // at-least-one rule is what keeps that a cap rather than a stall, and
        // the window it forms lifts the clamp for the window after.
        let queued = [shape(64, 64, None), shape(64, 64, None)];
        for budget in [0, 1] {
            let clamped = published(target, Some(test_grant(budget, true)));
            assert!(clamped < 64, "{clamped} units is under one request");
            let limit = bounds(clamped, usize::MAX, usize::MAX);
            assert_eq!(window_take_count(&queued, limit), 1, "the first is taken");
        }
    }

    /// Window formation takes a FIFO prefix while every bound holds — never
    /// reordering to pack tighter — and always takes the first request.
    #[test]
    fn window_formation_takes_a_bounded_fifo_prefix() {
        let plain = |units| shape(units, 1, None);
        let fifo = [plain(3), plain(4), plain(2), plain(1)];
        let exact = [plain(2), plain(3), plain(3)];
        let fat = |bytes| WindowItem {
            units: 1,
            bytes,
            items: 1,
            cap: None,
        };
        let heavy = [fat(300), fat(300), fat(300)];
        let over = [shape(100, 100, None), plain(1)];
        let capped: Vec<WindowItem> = (0..6).map(|_| shape(1, 1, Some(2))).collect();
        let units = bounds(8, usize::MAX, usize::MAX);
        let tiny = bounds(8, 8, 8);
        let byte_bound = bounds(u64::MAX, usize::MAX, 700);
        let item_bound = bounds(u64::MAX, 2, usize::MAX);
        for (queued, limit, want, label) in [
            (&fifo[..], units, 2, "3+4 fit; the 1 never jumps the 2"),
            (&exact[..], units, 3, "all fit exactly"),
            (&heavy[..], byte_bound, 2, "the payload-byte bound"),
            (&over[..], tiny, 1, "an oversized first goes alone"),
            (&over[..1], tiny, 1, "and so it does in a queue of one"),
            (&[][..], tiny, 0, "an empty queue must not loop"),
            (&capped[..], item_bound, 2, "the unpriced item bound"),
        ] {
            assert_eq!(window_take_count(queued, limit), want, "{label}");
        }

        // `/health`'s starvation signal must not fire for a window the byte
        // wall closed: two fat requests are a *full* window, not a short one.
        assert!(
            closed_on_bytes(&heavy, 2, 600, byte_bound),
            "the third request was in hand and did not fit"
        );
        assert!(
            !closed_on_bytes(&heavy, 3, 900, bounds(u64::MAX, usize::MAX, 1_000)),
            "nothing left to take is the queue running dry, not the byte wall"
        );
        assert!(
            !closed_on_bytes(&fifo, 2, 7, units),
            "a unit-closed window still counts as queue-bound when it is short"
        );
    }

    /// Windows are partitioned by user cap value: the deleted max-over-caps
    /// rule let a cap-less request re-inflate a capped one. `0` is no opinion
    /// and is normalised away once, at enqueue.
    #[test]
    fn windows_never_mix_user_caps() {
        let free = bounds(u64::MAX, usize::MAX, usize::MAX);
        let two = shape(1, 1, Some(2));
        let mixed = [two, two, shape(1, 1, None), two];
        let after = [shape(1, 1, None), shape(1, 1, Some(4))];
        let same = [shape(1, 1, Some(8)), shape(1, 1, Some(8))];
        let chunk = shape(7, 7, Some(8));
        let isolated = shape(1, 1, Some(1));
        for (queued, want, label) in [
            (&mixed[..], 2, "the cap-less request ends the capped window"),
            (&after[..], 1, "nor does a cap-less prefix absorb one"),
            (&same[..], 2, "the same cap value merges normally"),
            (&[chunk, isolated][..], 1, "an isolation retry"),
            (&[isolated, chunk][..], 1, "on either side of the chunk"),
        ] {
            assert_eq!(window_take_count(queued, free), want, "{label}");
        }
        for (raw, want) in [(None, None), (Some(0), None), (Some(3), Some(3))] {
            assert_eq!(effective_cap(raw), want);
        }
        let (reply, _rx) = oneshot::channel();
        let queued = enqueue(
            DispatchRequest {
                inputs: Vec::new(),
                max_batch: Some(0),
                remaining_items: None,
                reply,
            },
            &item_cost(8),
        );
        assert_eq!(queued.shape.cap, None, "normalised once, at enqueue");
        assert_eq!(
            window_take_count(&[shape(1, 1, queued.shape.cap), shape(1, 1, None)], free),
            2,
            "so a zero-capped request shares a window with a cap-less one"
        );
    }

    /// Item bounds by path: the unpriced path bounds every frame itself; the
    /// priced path has no item bound unless a cap is pinned, and then only to
    /// the depth the unit budget uses, or to one item under a cap of 1.
    #[test]
    fn item_bounds_differ_by_path() {
        for (cap, fixed, want, label) in [
            (Some(2), 32, 2, "the user cap wins"),
            (Some(128), 64, 128, "the user can raise the fixed fallback"),
            (None, 32, 32, "else the model's fixed batch size"),
            (Some(0), 32, 32, "0 is not an opinion"),
            (None, 0, 1, "always at least one"),
        ] {
            assert_eq!(unpriced_item_bound(cap, fixed), want, "{label}");
        }
        let depth = WINDOW_DEPTH_MULTIPLIER as usize;
        let max = u64::from(u32::MAX) as usize * depth;
        for (cap, want, label) in [
            (None, usize::MAX, "no cap, no item bound"),
            (Some(0), usize::MAX, "0 is not an opinion"),
            (Some(1), 1, "a cap of 1 runs every item alone"),
            (Some(2), 2 * depth, "a larger cap keeps a few batches"),
            (Some(8), 8 * depth, "the cap scaled by the window depth"),
            (Some(u32::MAX), max, "no overflow at the extreme"),
        ] {
            assert_eq!(priced_item_bound(cap), want, "{label}");
        }
        // 500 requests capped at 2 under a unit bound that would swallow them
        // all: the item bound is what ends the window.
        let queued: Vec<WindowItem> = (0..500).map(|_| shape(1, 1, Some(2))).collect();
        let limit = bounds(100_000, priced_item_bound(Some(2)), usize::MAX);
        assert_eq!(window_take_count(&queued, limit), 2 * depth);
    }

    /// Per-input unit estimates by cost unit, how they aggregate into a
    /// request's priced content, and the byte accounting beside them (the
    /// worker's own estimator, summed, so the window bound agrees with
    /// extraction's frame-budget check).
    #[test]
    fn unit_estimates_and_their_aggregation() {
        let img = file_input(png_rgb(40, 30));
        let garbage = file_input(vec![0u8; 16]);
        let text = json_input(json!("x".repeat(400)));
        let empty = WorkerInput::default();
        let summed = |unit| cost(unit, Some(CostAggregation::Sum));
        let (px, audio) = (PIXEL_FALLBACK_UNITS, AUDIO_FALLBACK_SECONDS);
        for (input, unit, want, label) in [
            (&img, CostUnit::Item, 1, "one unit per item"),
            (&img, CostUnit::Pixel, 40 * 30, "the header, no decode"),
            (&garbage, CostUnit::Pixel, px, "unreadable, never zero"),
            (&text, CostUnit::Token, 100, "400 bytes / 4 per token"),
            (&empty, CostUnit::Token, 1, "never zero units"),
            (&empty, CostUnit::AudioSecond, audio, "a flat allowance"),
        ] {
            assert_eq!(estimate_input_units(input, &summed(unit)), want, "{label}");
        }
        let inputs: Vec<WorkerInput> = (0..3).map(|_| json_input(json!("x".repeat(400)))).collect();
        let token = |aggregation| CostDimension {
            unit: CostUnit::Token,
            aggregation,
            epoch: 1,
            seed_units: Some(4),
            opening_units: None,
            degraded: false,
            canvas_pixels: None,
            max_tokens: None,
        };
        for (aggregation, want, label) in [
            (Some(CostAggregation::Count), 3, "one unit per item"),
            (Some(CostAggregation::Sum), 300, "summed"),
            (Some(CostAggregation::MaxTimesCount), 300, "sum for depth"),
        ] {
            assert_eq!(
                request_units(&inputs, &token(aggregation)).total,
                want,
                "{label}"
            );
        }
        let mixed = [
            json_input(json!("x".repeat(400))),
            json_input(json!("abcd")),
        ];
        assert_eq!(
            request_units(&mixed, &token(Some(CostAggregation::MaxTimesCount))),
            WindowUnits {
                total: 101,
                largest: 100,
                next: 0
            }
        );
        let bytes = vec![sized(1000), json_input(json!("abcd"))];
        let expected: usize = bytes.iter().map(estimate_input_bytes).sum();
        assert_eq!(request_bytes(&bytes), expected);
        assert!(
            expected > 1000 + 4,
            "the allowance is charged on top of the payload"
        );
    }

    #[test]
    fn a_tiled_window_books_the_processors_output_pixels() {
        let grid = super::super::cost::TileGrid {
            size: 512,
            max_tiles: 6,
            thumbnail: true,
        };
        let tiled = CostDimension {
            canvas_pixels: Some(7 * 512 * 512),
            ..cost(CostUnit::Pixel, Some(CostAggregation::TiledSum(grid)))
        };
        let inputs = [file_input(png_rgb(256, 256)), file_input(png_rgb(640, 480))];
        let units = request_units(&inputs, &tiled);
        assert_eq!(units.total, 8 * 512 * 512);
        assert_eq!(units.largest, 7 * 512 * 512);
        assert_eq!(
            estimate_input_units(&file_input(vec![0; 8]), &tiled),
            units.largest
        );
        assert_eq!(seed_units_per_item(&tiled), units.largest);
    }

    /// The host prices an ordinary pixel item at `min(raw, canvas)`, the same `min` the
    /// worker applies in `price_inputs`. Without it the window bound and the
    /// grant would be denominated in raw submitted pixels while the batch
    /// inside them is denominated in capped ones.
    #[test]
    fn a_pixel_item_is_priced_at_the_models_canvas() {
        use image::ImageEncoder;
        // 8000x6000 = 48 MP, a phone panorama. Grey and fast-filtered: this
        // is a header test, and a 48 MP RGB round trip costs 20 seconds.
        let png = {
            let image = image::GrayImage::new(8000, 6000);
            let mut bytes = std::io::Cursor::new(Vec::new());
            image::codecs::png::PngEncoder::new_with_quality(
                &mut bytes,
                image::codecs::png::CompressionType::Fast,
                image::codecs::png::FilterType::NoFilter,
            )
            .write_image(
                image.as_raw(),
                image.width(),
                image.height(),
                image::ExtendedColorType::L8,
            )
            .expect("encodes");
            bytes.into_inner()
        };
        let big = file_input(png);
        let small = file_input(png_rgb(40, 30));
        let garbage = file_input(vec![0u8; 16]);
        let uncapped = cost(CostUnit::Pixel, Some(CostAggregation::Sum));
        let capped = CostDimension {
            canvas_pixels: Some(1_835_008),
            ..uncapped
        };
        let tight = CostDimension {
            canvas_pixels: Some(262_144),
            ..uncapped
        };
        let tokens = CostDimension {
            unit: CostUnit::Token,
            ..capped
        };
        for (input, dimension, want, label) in [
            (&big, &uncapped, 48_000_000, "no canvas, no cap"),
            (&big, &capped, 1_835_008, "48 MP capped"),
            (&small, &capped, 40 * 30, "a cap, not a price"),
            (&garbage, &tight, 262_144, "the fallback is capped too"),
            (&garbage, &tokens, 4, "an area caps only pixels"),
        ] {
            assert_eq!(estimate_input_units(input, dimension), want, "{label}");
        }
        // The window the ledger is asked to fund is priced at the canvas too.
        let inputs = vec![big.clone(), big.clone(), big];
        assert_eq!(request_units(&inputs, &capped).total, 3 * 1_835_008);
        assert_eq!(request_units(&inputs, &uncapped).total, 3 * 48_000_000);
        assert_eq!(
            seed_units_per_item(&tight),
            262_144,
            "and so is the pre-fit seed the same fallback feeds"
        );
    }

    /// The token heuristic counts **UTF-8 bytes of the compact JSON**, which
    /// is what `packing._text_bytes` counts worker-side: a CJK item is 2.7x
    /// its character count, so counting characters would under-admit a CJK
    /// corpus by that factor.
    #[test]
    fn a_text_item_is_priced_in_utf8_bytes() {
        let text = "\u{6f22}".repeat(324) + &"a".repeat(52);
        assert_eq!((text.chars().count(), text.len()), (376, 1024));
        let summed = cost(CostUnit::Token, Some(CostAggregation::Sum));
        for (input, want, label) in [
            (json_input(json!(text)), 256, "a bare string, as it stands"),
            // `{"text":"<1024 bytes>"}` is 1035 bytes, 258 tokens.
            (
                json_input(json!({ "text": text })),
                258,
                "an object, serialized",
            ),
        ] {
            assert_eq!(estimate_input_units(&input, &summed), want, "{label}");
        }
    }

    /// The host prices a text item at `min(raw, max_tokens)`, the same `min`
    /// the worker applies. Uncapped, a corpus of long texts fits a slope that
    /// under-predicts a batch of short ones.
    #[test]
    fn a_text_item_is_priced_at_the_models_token_window() {
        let long = json_input(json!("x".repeat(8192)));
        let short = json_input(json!("x".repeat(400)));
        let empty = WorkerInput::default();
        let uncapped = cost(CostUnit::Token, Some(CostAggregation::MaxTimesCount));
        let capped = CostDimension {
            max_tokens: Some(256),
            ..uncapped
        };
        let pixels = CostDimension {
            unit: CostUnit::Pixel,
            ..capped
        };
        let garbage = file_input(vec![0u8; 16]);
        for (input, dimension, want, label) in [
            (&long, &uncapped, 2048, "no window, no cap"),
            (&long, &capped, 256, "8 KiB of text capped at the window"),
            (&short, &capped, 100, "a cap, not a price"),
            (&empty, &capped, 1, "still never zero"),
            (
                &garbage,
                &pixels,
                PIXEL_FALLBACK_UNITS,
                "a count caps only tokens",
            ),
        ] {
            assert_eq!(estimate_input_units(input, dimension), want, "{label}");
        }
        let inputs = vec![long.clone(), long.clone(), long];
        assert_eq!(request_units(&inputs, &capped).total, 3 * 256);
        assert_eq!(request_units(&inputs, &uncapped).total, 3 * 2048);
        assert_eq!(
            seed_units_per_item(&capped),
            256,
            "and so is the pre-fit seed, which would otherwise ask for 512"
        );
    }

    /// Splitting a merged window's outputs is a positional cut, so a typed
    /// per-item error slot stays with the request whose input produced it —
    /// misaligning one would persist an item's verdict against another item.
    #[test]
    fn split_keeps_error_slots_with_their_own_request() {
        use super::super::slot_error::{SlotError, SlotErrorClass};

        let error = |message: &str| {
            WorkerOutput::Error(SlotError {
                class: SlotErrorClass::Input,
                message: message.to_owned(),
            })
        };
        let payload = |tag: u8| WorkerOutput::Bytes(vec![tag]);
        let json_out = |tag: u8| WorkerOutput::Json(json!(tag));

        // Requests sized 1, 3, 2, with global positions 0 and 4 error slots.
        let split = split_window_outputs(
            vec![
                error("zero"),
                payload(1),
                payload(2),
                payload(3),
                error("four"),
                payload(5),
            ],
            &[1, 3, 2],
        );
        assert_eq!(split.len(), 3);
        assert_eq!(split[0], vec![error("zero")]);
        assert_eq!(split[1], vec![payload(1), payload(2), payload(3)]);
        assert_eq!(split[2], vec![error("four"), payload(5)]);

        // The plain and degenerate shapes are the same cut.
        assert_eq!(
            split_window_outputs(vec![json_out(0), json_out(1), json_out(2)], &[2, 1]),
            vec![vec![json_out(0), json_out(1)], vec![json_out(2)]]
        );
        assert_eq!(
            split_window_outputs(vec![json_out(0)], &[0, 1]),
            vec![vec![], vec![json_out(0)]],
            "a zero-unit request gets an empty slice and shifts nothing"
        );
        assert!(split_window_outputs(Vec::new(), &[]).is_empty());
    }

    /// Frames are bounded in items *and* in payload bytes on every path: the
    /// byte bound exists because window formation always takes the first
    /// request whether or not it fits, and the transport refuses an oversized
    /// frame outright.
    #[test]
    fn frames_are_chunked_by_items_and_by_bytes() {
        let small: Vec<WorkerInput> = (0..7).map(|_| sized(10)).collect();
        // 4 KiB stands in for the production byte bound: the arithmetic is the
        // same without gigabytes of fixture.
        let bound = 4096;
        let huge: Vec<WorkerInput> = (0..3).map(|_| sized(bound / 2 + 64)).collect();
        let colossal = [sized(bound + 1)];
        let whole = max_window_bytes();
        for (inputs, items, bytes, want, label) in [
            (&small[..], Some(3), whole, vec![3, 3, 1], "item-chunked"),
            (&small[..], None, whole, vec![7], "one frame, no bound hit"),
            (&[][..], Some(3), whole, vec![], "nothing to chunk"),
            (&small[..], Some(0), whole, vec![1; 7], "0 is at least 1"),
            (&huge[..], None, bound, vec![1, 1, 1], "byte-chunked"),
            (&colossal[..], None, bound, vec![1], "one huge input"),
        ] {
            assert_eq!(frame_chunks(inputs, items, bytes), want, "{label}");
        }
    }

    /// OOM retries do not re-offer the budget that just failed.
    #[test]
    fn the_retry_grant_is_halved() {
        let grant = Grant {
            unit_budget: 9,
            user_cap_items: Some(4),
            mb: 1024,
            ..test_grant(9, false)
        };
        let halved = halved_for_retry(Some(&grant)).expect("some");
        assert_eq!(halved.unit_budget, 4, "9 / 2");
        assert_eq!(halved.mb, 1024, "the reservation is still held either way");
        assert_eq!(halved.user_cap_items, Some(4), "the user cap is untouched");
        let floor = halved_for_retry(Some(&Grant {
            unit_budget: 1,
            ..grant
        }));
        assert_eq!(floor.expect("some").unit_budget, 1, "never below one unit");
        assert!(halved_for_retry(None).is_none());
    }

    /// The error-frame classifier is the one the worker's own cannot reach: a
    /// `predict` that failed with no measurement. It reads only the fields
    /// describing *this* failure, never the stderr tail — a ring of everything
    /// the worker logged recently, including an out-of-memory it caught and
    /// recovered from requests ago — and it does not treat prose that merely
    /// contains "out of memory" as a device condition.
    #[test]
    fn a_failure_that_merely_says_out_of_memory_is_not_a_negative() {
        let worker_error = |message: &str, traceback: &str, stderr_tail: &str| {
            anyhow::Error::new(WorkerError {
                exhausted_mps: false,
                message: message.to_owned(),
                traceback: traceback.to_owned(),
                stderr_tail: stderr_tail.to_owned(),
            })
        };
        let trace = "Traceback (most recent call last):\n  File \"impl.py\", line 12";
        let stale = worker_error(
            "ValueError: expected an image, got None",
            trace,
            "WARNING GPU OOM on a chunk of 32 inputs; retrying at 16.\n\
             RuntimeError: CUDA out of memory. Tried to allocate 2.00 GiB\n\
             INFO recovered, continuing",
        );
        assert!(
            format!("{stale:#}").contains("out of memory"),
            "the whole rendering does say it — which is exactly the trap"
        );
        let cache = worker_error(
            "RuntimeError: refusing merged batch of 32: the caption cache is \
             out of memory slots",
            trace,
            "",
        );
        let mps = worker_error("RuntimeError", "MPS backend out of memory", "");
        let marker = worker_error("INFERENCE_OOM_WINDOW: batch of 32 failed", "", "");
        let driver = worker_error("RuntimeError: CUDA driver error: out of memory", "", "");
        let supervision = anyhow!("predict failed: CUDA out of memory");
        let unrelated = anyhow!("no response within 30s");
        for (err, want, label) in [
            (stale, None, "a stale tail is not this failure"),
            (cache, None, "names no device, nor a batch size"),
            (marker, Some(ErrorFrameOom::Marker), "our own sentinel"),
            (mps, Some(ErrorFrameOom::Prose), "the traceback"),
            (driver, Some(ErrorFrameOom::Prose), "driver-shaped"),
            (supervision, Some(ErrorFrameOom::Prose), "no envelope"),
            (unrelated, None, "and a supervision error with no OOM"),
        ] {
            assert_eq!(error_reports_oom(&err), want, "{label}");
        }
    }

    // ------------------------------------------------------------------
    // Integration: the dispatcher, a live ledger, and a real worker
    // ------------------------------------------------------------------

    use super::super::ledger::{SEED_BATCH_FLOOR_MB, VramBudget, VramLedger};
    use super::super::worker::{LoadReport, Timestamped, Worker};

    const TEST_GPU: &str = "GPU-dispatch-test";

    fn item_cost(seed: u32) -> CostDimension {
        CostDimension {
            unit: CostUnit::Item,
            aggregation: Some(CostAggregation::Count),
            epoch: 1,
            seed_units: Some(seed),
            opening_units: None,
            degraded: false,
            canvas_pixels: None,
            max_tokens: None,
        }
    }

    fn dispatcher_ctx(cost: CostDimension, stats: Arc<ModelStats>) -> DispatcherContext {
        DispatcherContext {
            inference_id: "test/batch".to_owned(),
            generation: 1,
            cost,
            unpriced_window_items: 64,
            manager: Weak::new(),
            stats,
            unload_grace: Duration::from_secs(5),
        }
    }

    /// A real worker subprocess plus a real [`Admission`] over a synthetic
    /// GPU. The fixture impls never import torch, so the ledger would refuse
    /// them admission; stamping a load report into the worker's telemetry
    /// before registering is what puts the dispatcher on the *priced* path.
    async fn priced_replica(
        ledger: &Arc<VramLedger>,
        gpu: &str,
        impl_class: &str,
        cost: CostDimension,
        refuses_trim: bool,
    ) -> Replica {
        let mut cfg = super::super::worker::testing::test_spawn_config();
        if refuses_trim {
            cfg.pythonpath.insert(
                0,
                super::super::worker::testing::workspace_root()
                    .join("python/tests/inferio_worker/fake_trim_error_harness"),
            );
        }
        let mut worker = Worker::spawn_configured(
            &cfg,
            "test/batch",
            &super::super::worker::testing::spec(impl_class),
            None,
        )
        .await
        .expect("spawn + handshake");
        worker.load().await.expect("load ok");
        let telemetry = worker.telemetry();
        {
            let mut guard = telemetry.lock().unwrap();
            guard.load = Some(Timestamped::now(LoadReport {
                base_mb: Some(512),
                reserved_at_load_mb: Some(0),
                gpu_uuid: Some(gpu.to_owned()),
                // Booked only on a ledger with a CPU device.
                rss_at_load_mb: Some(1_000),
                ..LoadReport::default()
            }));
        }
        // No expected GPU: this fixture spawns a worker directly, without the
        // manager's pin -> GPU-key pairing that supplies one.
        let admission = ledger.register_worker("test/batch", cost, &telemetry, None);
        assert!(
            admission.is_some(),
            "the fixture must be on the priced path for this test to mean anything"
        );
        Replica::new(worker, admission, None)
    }

    /// One dispatcher task over one priced replica on a synthetic GPU of
    /// `total_mb`.
    struct Harness {
        tx: mpsc::UnboundedSender<DispatchMsg>,
        dispatcher: tokio::task::JoinHandle<()>,
        stats: Arc<ModelStats>,
        ledger: Arc<VramLedger>,
        worker_id: u64,
    }

    async fn one_replica(total_mb: u64, impl_class: &str, cost: CostDimension) -> Harness {
        one_replica_with(total_mb, impl_class, cost, false).await
    }

    async fn one_replica_with(
        total_mb: u64,
        impl_class: &str,
        cost: CostDimension,
        refuses_trim: bool,
    ) -> Harness {
        let ledger = VramLedger::for_test(
            &[(TEST_GPU, "TEST 9000", total_mb)],
            VramBudget {
                margin: Some(0.0),
                cap_fraction: None,
                knee_max_bucket_dispersion: None,
            },
        );
        let replica = priced_replica(&ledger, TEST_GPU, impl_class, cost, refuses_trim).await;
        let worker_id = replica.admission.as_ref().expect("priced").worker_id();
        let stats = Arc::new(ModelStats::default());
        let (tx, rx) = mpsc::unbounded_channel();
        let dispatcher = tokio::spawn(run_dispatcher(
            dispatcher_ctx(cost, Arc::clone(&stats)),
            vec![replica],
            rx,
        ));
        Harness {
            tx,
            dispatcher,
            stats,
            ledger,
            worker_id,
        }
    }

    impl Harness {
        fn queue(
            &self,
            inputs: Vec<WorkerInput>,
            max_batch: Option<u32>,
        ) -> oneshot::Receiver<Result<Vec<WorkerOutput>>> {
            self.queue_with_remaining(inputs, max_batch, None)
        }

        fn queue_with_remaining(
            &self,
            inputs: Vec<WorkerInput>,
            max_batch: Option<u32>,
            remaining_items: Option<u64>,
        ) -> oneshot::Receiver<Result<Vec<WorkerOutput>>> {
            let (reply, answer) = oneshot::channel();
            self.tx
                .send(DispatchMsg::Predict(DispatchRequest {
                    inputs,
                    max_batch,
                    remaining_items,
                    reply,
                }))
                .expect("queued");
            answer
        }

        async fn predict(
            &self,
            inputs: Vec<WorkerInput>,
            max_batch: Option<u32>,
        ) -> Result<Vec<WorkerOutput>> {
            let answer = self.queue(inputs, max_batch);
            answer.await.expect("the dispatcher replied")
        }

        /// A dispatcher a death ended has closed its channel already.
        async fn shutdown(self) {
            let _ = self.tx.send(DispatchMsg::Shutdown);
            self.dispatcher.await.expect("dispatcher exits");
        }
    }

    fn json_inputs(count: u64) -> Vec<WorkerInput> {
        (0..count).map(|index| json_input(json!(index))).collect()
    }

    /// The batchsize fixture reports the GPU batch size it was handed.
    fn batch_sizes(outputs: &[WorkerOutput]) -> Vec<u64> {
        let size = |output: &WorkerOutput| match output {
            WorkerOutput::Json(value) => value["batch"].as_u64().expect("batch"),
            other => panic!("unexpected output {other:?}"),
        };
        outputs.iter().map(size).collect()
    }

    /// `settle_refills` waits only in the situation that produces the
    /// 2-cycle, and returns immediately in every other. Asserted on the
    /// function under a paused clock, so the timings are exact.
    #[tokio::test(start_paused = true)]
    async fn the_settle_waits_only_for_a_window_that_is_short_of_its_budget() {
        let cost = item_cost(8);
        let ctx = dispatcher_ctx(cost, Arc::new(ModelStats::default()));
        let bounds = WindowBounds {
            units: 16,
            items: usize::MAX,
            bytes: max_window_bytes(),
        };
        let queued = |units: u64| -> VecDeque<Queued> {
            json_inputs(units)
                .into_iter()
                .map(|input| {
                    let (reply, _answer) = oneshot::channel();
                    let request = DispatchRequest {
                        inputs: vec![input],
                        max_batch: None,
                        remaining_items: None,
                        reply,
                    };
                    enqueue(request, &cost)
                })
                .collect()
        };
        let run = async |mut queue: VecDeque<Queued>, deadline| {
            let (_tx, mut rx) = mpsc::unbounded_channel();
            let mut free = Vec::new();
            let mut in_flight = JoinSet::new();
            let started = tokio::time::Instant::now();
            let outcome = settle_refills(
                &ctx,
                &mut queue,
                &mut rx,
                &mut free,
                &mut in_flight,
                bounds,
                deadline,
            )
            .await;
            assert!(matches!(outcome, SettleOutcome::Continue));
            started.elapsed()
        };

        let now = tokio::time::Instant::now;
        let full = run(queued(16), now() + WINDOW_SETTLE_MAX).await;
        assert_eq!(
            full,
            Duration::ZERO,
            "a queue that already fills the window must not wait"
        );
        // A deadline in the past is a model nothing has answered recently:
        // a lone request arriving at a quiet model pays nothing at all.
        let idle = run(queued(1), now()).await;
        assert_eq!(idle, Duration::ZERO, "an idle model must not wait");
        let short = run(queued(1), now() + WINDOW_SETTLE_MAX).await;
        assert_eq!(
            short, WINDOW_SETTLE_QUIET,
            "a short window right after a reply waits one quiet gap, not the deadline"
        );
    }

    /// A closed-loop caller of depth C must yield windows of C, not C/2: a
    /// replica frees before the caller has re-submitted, so forming a window
    /// out of whatever is queued right then is the involution `W -> C - W`.
    /// The measurable consequence is the mean window size.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_closed_loop_caller_gets_windows_of_its_full_depth() {
        // Deep enough that C/2 and C are unmistakably different, small enough
        // that the ramp's window target never binds instead.
        const DEPTH: usize = 16;
        const REQUESTS: usize = 320;

        let harness = one_replica(32_768, "batchsize_test", item_cost(8)).await;
        let sent = Arc::new(AtomicUsize::new(0));
        let mut callers = JoinSet::new();
        for _ in 0..DEPTH {
            let tx = harness.tx.clone();
            let sent = Arc::clone(&sent);
            callers.spawn(async move {
                while sent.fetch_add(1, Relaxed) < REQUESTS {
                    let (reply, answer) = oneshot::channel();
                    if tx
                        .send(DispatchMsg::Predict(DispatchRequest {
                            inputs: vec![WorkerInput {
                                data: Some(json!(1)),
                                ..WorkerInput::default()
                            }],
                            max_batch: None,
                            remaining_items: None,
                            reply,
                        }))
                        .is_err()
                    {
                        return;
                    }
                    answer.await.expect("replied").expect("succeeded");
                }
            });
        }
        while callers.join_next().await.is_some() {}

        let requests = harness.stats.total_predict_requests.load(Relaxed);
        let batches = harness.stats.total_batches.load(Relaxed);
        let mean = requests as f64 / batches as f64;
        // The `/health` diagnostic on the case it exists for: a caller of
        // depth 16 against a larger window target is starved, not squeezed.
        // One window may be cut for time: the first may have held one request,
        // which says too little about the pace.
        assert!(
            harness.stats.queue_bound_windows.load(Relaxed) + 1 >= batches,
            "every other window here is short of the budget the ledger allowed"
        );
        assert!(
            mean >= 0.8 * DEPTH as f64,
            "mean window of {mean:.1} requests over {batches} windows for a \
             caller of depth {DEPTH}: windows are still being formed before \
             the previous one's refills land (the 2-cycle puts this at DEPTH/2)"
        );
        harness.shutdown().await;
    }

    /// A search runs after the window in progress, in a batch of its own. The
    /// job's next window comes before a second search.
    #[tokio::test]
    async fn a_search_passes_the_waiting_requests_of_a_job() {
        let harness = one_replica(32_768, "batchsize_test", item_cost(8)).await;
        let mut job: Vec<_> = (0..90)
            .map(|_| harness.queue_with_remaining(json_inputs(1), None, Some(90)))
            .collect();
        let mut newly_done = || -> usize {
            (job.iter_mut())
                .map(|item| usize::from(item.try_recv().is_ok()))
                .sum()
        };
        // Far inside the fixture's 300 ms predict.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let search = harness.queue(json_inputs(1), None);
        // Another limit, so the two cannot share a window.
        let second = harness.queue(json_inputs(1), Some(5));
        let found = search.await.expect("replied").expect("succeeded");
        assert_eq!(batch_sizes(&found), vec![1]);
        let before = newly_done();
        assert!(before < 60, "{before} of 90 items ran before the search");
        second.await.expect("replied").expect("succeeded");
        let between = newly_done();
        assert!(0 < between && before + between < 90, "{before}, {between}");
        harness.shutdown().await;
    }

    /// The ledger tries a larger batch only while enough items are left.
    #[tokio::test]
    async fn a_slow_job_tries_no_larger_batch_after_a_search() {
        let harness = one_replica(32_768, "slow_test", item_cost(8)).await;
        let job = || harness.queue_with_remaining(json_inputs(1), None, Some(900));
        let left = || harness.ledger.remaining_items_for_test(harness.worker_id);
        let first = job();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(left(), Some(900));
        let second = job();
        harness.predict(json_inputs(1), None).await.expect("found");
        for answer in [first, second] {
            answer.await.expect("replied").expect("succeeded");
        }
        assert_eq!(left(), Some(0));
        harness.shutdown().await;
    }

    #[test]
    fn a_window_of_slow_batches_holds_fewer_of_them() {
        let full = WindowBounds {
            units: 192,
            items: usize::MAX,
            bytes: usize::MAX,
        };
        let after = |items: u64, secs: f64| {
            let shape = WindowShape {
                items,
                units: items,
                bytes: 0,
            };
            Some((shape, Duration::from_secs_f64(secs)))
        };
        assert_eq!(full.within_time(None, true), full);
        assert_eq!(full.within_time(after(192, 1.9), false), full);
        assert_eq!(full.within_time(after(192, 2.9), false).units, 128);
        assert_eq!(full.within_time(after(64, 20.0), false).units, 64);
        // Searches are expected: about one second, also inside a batch.
        assert_eq!(full.within_time(after(192, 0.9), true), full);
        assert_eq!(full.within_time(after(192, 1.4), true).units, 128);
        assert_eq!(full.within_time(after(64, 4.0), true).units, 16);
        assert_eq!(full.within_time(after(16, 1.0), true).units, 16);
        assert_eq!(full.within_time(after(64, 200.0), true).units, 1);
        let single = WindowBounds { items: 1, ..full };
        assert_eq!(single.within_time(after(1, 1.5), true).items, 1);
    }

    /// Two replicas on two GPUs: the squeeze clamp is per replica, since the
    /// headroom that produced it is. The tight replica takes the first window
    /// and is squeezed; the roomy one takes the second while the first still
    /// runs, and its window target must be untouched by its neighbour's grant.
    /// The published figure is the sum over replicas — each can hold a window,
    /// so the caller has to keep them all fed.
    #[tokio::test]
    async fn a_squeezed_replica_does_not_clamp_a_neighbour_on_another_gpu() {
        const TIGHT_GPU: &str = "GPU-dispatch-tight";
        let ledger = VramLedger::for_test(
            &[
                (TEST_GPU, "TEST 9000", 32_768),
                (TIGHT_GPU, "TEST 100", 600),
            ],
            VramBudget {
                margin: Some(0.0),
                cap_fraction: None,
                knee_max_bucket_dispersion: None,
            },
        );
        let cost = item_cost(8);
        let roomy = priced_replica(&ledger, TEST_GPU, "batchsize_test", cost, false).await;
        let tight = priced_replica(&ledger, TIGHT_GPU, "batchsize_test", cost, false).await;
        let stats = Arc::new(ModelStats::default());
        let (tx, rx) = mpsc::unbounded_channel();
        // `free.pop()` is LIFO: the tight replica takes the first window, and
        // the roomy one the second while that window is still running.
        let dispatcher = tokio::spawn(run_dispatcher(
            dispatcher_ctx(cost, Arc::clone(&stats)),
            vec![roomy, tight],
            rx,
        ));
        let send = |inputs: Vec<WorkerInput>| {
            let (reply, answer) = oneshot::channel();
            tx.send(DispatchMsg::Predict(DispatchRequest {
                inputs,
                max_batch: None,
                remaining_items: None,
                reply,
            }))
            .expect("queued");
            answer
        };
        let squeezed_window = send(json_inputs(1));
        // Far inside the fixture's 300 ms predict: the rest has to arrive
        // while the first window is still running, or the loop's drain merges
        // everything into one window on one replica.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let roomy_window: Vec<_> = (0..8).map(|_| send(json_inputs(1))).collect();
        squeezed_window.await.expect("replied").expect("succeeded");
        let mut ran = Vec::new();
        for answer in roomy_window {
            ran.extend(batch_sizes(
                &answer.await.expect("replied").expect("succeeded"),
            ));
        }

        // The roomy replica's window is bounded by its own target of 24 units,
        // so it takes all eight: clamped by its neighbour's squeezed grant of
        // one unit it would have taken three.
        assert_eq!(ran, vec![8; 8], "one GPU batch of eight on the idle GPU");
        // One unit of work in the first window, eight in the second, through a
        // measured 1 unit/item: the tight replica's share follows its squeezed
        // grant, the roomy one's its seed-sized target, and the figure is the
        // sum — both replicas can hold a window.
        let tight_share = WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK;
        let roomy_share = 8 * WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK;
        assert_eq!(
            stats.desired_in_flight_items.load(Relaxed),
            tight_share + roomy_share,
        );
        tx.send(DispatchMsg::Shutdown).expect("shutdown");
        dispatcher.await.expect("dispatcher exits");
    }

    /// The figure the caller reads off the response follows the memory the
    /// GPU actually had. Two identical windows over two GPUs: the grant is
    /// four units either way, so this is about the `squeezed` flag.
    #[tokio::test]
    async fn a_squeezed_grant_lowers_the_published_in_flight_figure() {
        async fn one_window(total_mb: u64) -> (u64, u64, bool) {
            let harness = one_replica(total_mb, "batchsize_test", item_cost(8)).await;
            harness
                .predict(json_inputs(4), None)
                .await
                .expect("succeeded");
            let squeezed = harness.ledger.health()[0].headroom_mb < SEED_BATCH_FLOOR_MB;
            let figures = (
                harness.stats.desired_in_flight_items.load(Relaxed),
                harness.stats.last_grant_units.load(Relaxed),
                squeezed,
            );
            harness.shutdown().await;
            figures
        }

        // Roomy: a 512 MiB resident on a 32 GiB GPU. The window's own four
        // units bound the grant, so the target stands.
        assert_eq!(
            one_window(32_768).await,
            (8 * WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK, 4, false),
            "seed 8 x window depth x slack, through a measured 1 unit/item"
        );
        // Tight: the same resident on a 600 MiB GPU leaves 88 MiB of headroom,
        // below the seed-batch contention floor, so the grant is squeezed and
        // the figure follows the granted four units.
        assert_eq!(
            one_window(600).await,
            (4 * WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK, 4, true),
            "the same grant, published against the GPU's own memory"
        );
    }

    /// The response to the window whose settle moved the batch size carries
    /// the figure for the new size, since the caller reads it there and sizes
    /// its refills by it. Published only at the next dispatch, it reached the
    /// caller one window late, and the two windows after each trial doubling
    /// formed half full (WP1-7e). The working size moves while the window
    /// runs, as a trial its settle starts would.
    #[tokio::test]
    async fn the_response_carries_the_figure_its_own_settle_left() {
        let harness = one_replica(32_768, "batchsize_test", item_cost(8)).await;
        let answer = harness.queue(json_inputs(4), None);
        while harness.stats.in_flight_windows.load(Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        let at_dispatch = harness.stats.desired_in_flight_items.load(Relaxed);
        // Well inside the fixture's 300 ms predict, so before the settle.
        harness.ledger.set_knee_for_test("test/batch", TEST_GPU, 32);
        answer.await.expect("replied").expect("succeeded");
        let at_response = harness.stats.desired_in_flight_items.load(Relaxed);
        // Four items over four units: one unit per item.
        assert_eq!(
            at_dispatch,
            8 * WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK,
            "dispatched at the seed's target"
        );
        assert_eq!(
            at_response,
            32 * WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK,
            "the response already asks for the working size its settle left"
        );
        harness.shutdown().await;
    }

    /// Before each grant the ledger is told the largest count of items left
    /// that a request in the window or the queue carries, and `None` once no
    /// request carries one.
    #[tokio::test]
    async fn the_largest_count_of_items_left_reaches_the_ledger() {
        let harness = one_replica(32_768, "batchsize_test", item_cost(8)).await;
        let send = |left| harness.queue_with_remaining(json_inputs(1), None, left);
        let answers: Vec<_> = [Some(5), Some(900), Some(7)]
            .into_iter()
            .map(send)
            .collect();
        for answer in answers {
            answer.await.expect("replied").expect("succeeded");
        }
        let left = || harness.ledger.remaining_items_for_test(harness.worker_id);
        assert_eq!(left(), Some(900));
        send(None).await.expect("replied").expect("succeeded");
        assert_eq!(left(), None);
        harness.shutdown().await;
    }

    /// End to end on the priced path: `max_batch` becomes the grant's
    /// `user_cap_items` and the worker's packer enforces it as an item count,
    /// while a cap-less request is packed by the grant alone. Both assertions
    /// are on what the *worker* ran, not on what was intended.
    #[tokio::test]
    async fn the_grant_and_the_user_cap_pack_the_workers_batches() {
        let harness = one_replica(32_768, "batchsize_test", item_cost(8)).await;
        let outputs = harness
            .predict(json_inputs(4), Some(1))
            .await
            .expect("predict succeeded");
        assert_eq!(outputs.len(), 4, "one output per input, in order");
        assert_eq!(
            batch_sizes(&outputs),
            vec![1, 1, 1, 1],
            "max_batch=1 -> Grant.user_cap_items=1 -> the worker packed one \
             item per GPU batch"
        );
        assert_eq!(
            harness.stats.last_grant_units.load(Relaxed),
            1,
            "a count-priced model reserves one item per batch under max_batch=1"
        );
        assert_eq!(harness.stats.last_window_items.load(Relaxed), 4);
        assert_eq!(
            harness.stats.desired_in_flight_items.load(Relaxed),
            8 * WINDOW_DEPTH_MULTIPLIER * IN_FLIGHT_SLACK,
            "the window target through this window's measured ratio, times \
             the slack — not bounded by the cap"
        );
        let ledger = Arc::clone(&harness.ledger);
        harness.shutdown().await;
        assert!(
            ledger.health()[0].workers.is_empty(),
            "nothing is left charged once the model is gone"
        );

        // Without a cap the grant alone packs the window, which is what makes
        // the assertion above about the cap rather than the ramp step.
        let uncapped = one_replica(32_768, "batchsize_test", item_cost(2)).await;
        let outputs = uncapped
            .predict(json_inputs(5), None)
            .await
            .expect("succeeded");
        assert_eq!(
            batch_sizes(&outputs),
            vec![2, 2, 2, 2, 1],
            "seed_units=2 -> batches of 2, 2, 1"
        );
        assert_eq!(uncapped.stats.last_grant_units.load(Relaxed), 2);
        uncapped.shutdown().await;
    }

    /// End to end: a replica that books host RAM runs its first window as one
    /// item in one batch, though three requests were queued. The fixture
    /// reports no host RAM, so the next window holds two items in one batch.
    #[tokio::test]
    async fn the_first_window_after_load_runs_one_item() {
        let cost = item_cost(8);
        let ledger = VramLedger::for_test(
            &[
                (TEST_GPU, "TEST 9000", 32_768),
                (super::super::cpu::DEVICE_KEY, "CPU", 65_536),
            ],
            VramBudget {
                margin: Some(0.0),
                cap_fraction: None,
                knee_max_bucket_dispersion: None,
            },
        );
        let replica = priced_replica(&ledger, TEST_GPU, "batchsize_test", cost, false).await;
        let (tx, rx) = mpsc::unbounded_channel();
        let stats = Arc::new(ModelStats::default());
        let dispatcher = tokio::spawn(run_dispatcher(
            dispatcher_ctx(cost, Arc::clone(&stats)),
            vec![replica],
            rx,
        ));
        // Queued before the dispatcher task first runs.
        let answers: Vec<_> = (0..3)
            .map(|_| {
                let (reply, answer) = oneshot::channel();
                tx.send(DispatchMsg::Predict(DispatchRequest {
                    inputs: json_inputs(1),
                    max_batch: None,
                    remaining_items: None,
                    reply,
                }))
                .expect("queued");
                answer
            })
            .collect();
        let mut sizes = Vec::new();
        for answer in answers {
            let outputs = answer.await.expect("replied").expect("succeeded");
            sizes.extend(batch_sizes(&outputs));
        }
        assert_eq!(sizes, [1, 2, 2]);
        let last_dispatch = || {
            (
                stats.last_grant_units.load(Relaxed),
                stats.last_window_items.load(Relaxed),
            )
        };
        assert_eq!(last_dispatch(), (2, 2));
        ledger.record_free_for_test(super::super::cpu::DEVICE_KEY, 0);
        let (request, answer) = lone_request();
        tx.send(DispatchMsg::Predict(request)).expect("queued");
        let outputs = answer.await.expect("replied").expect("succeeded");
        assert_eq!(batch_sizes(&outputs), [1], "it runs with no RAM to spare");
        assert_eq!(last_dispatch(), (1, 1));
        tx.send(DispatchMsg::Shutdown).expect("shutdown");
        dispatcher.await.expect("dispatcher exits");
    }

    /// A request whose caller has gone is never sent: not one that would kill
    /// the worker, not a queue of them, and not a front request whose user cap
    /// the window's bounds were computed for. One window serves the rest.
    #[tokio::test]
    async fn a_request_whose_caller_has_gone_is_never_sent() {
        // (fixture, queued (data, max_batch, caller waits), one more request
        // once the dispatcher has run, the waiting callers' replies)
        let rows = [
            (
                "dieflag_test",
                vec![
                    (json!(0), None, true),
                    (json!({"die": true}), None, false),
                    (json!(2), None, true),
                ],
                false,
                vec![json!({"echo": 0}), json!({"echo": 2})],
            ),
            (
                "batchsize_test",
                vec![(json!(0), None, false); 3],
                true,
                vec![json!({"batch": 1})],
            ),
            (
                "batchsize_test",
                vec![
                    (json!(0), Some(8), false),
                    (json!(1), Some(2), true),
                    (json!(2), Some(2), true),
                ],
                false,
                vec![json!({"batch": 2}); 2],
            ),
        ];
        for (fixture, queued, late, replies) in rows {
            let harness = one_replica(32_768, fixture, item_cost(8)).await;
            // Queued before the dispatcher task first runs.
            let mut answers = Vec::new();
            for (data, max_batch, waits) in queued {
                let answer = harness.queue(vec![json_input(data)], max_batch);
                if waits {
                    answers.push(answer);
                }
            }
            if late {
                tokio::time::sleep(Duration::from_millis(100)).await;
                answers.push(harness.queue(json_inputs(1), None));
            }
            let mut outputs = Vec::new();
            for answer in answers {
                outputs.extend(answer.await.expect("replied").expect("the worker lives"));
            }
            let replies: Vec<_> = replies.into_iter().map(WorkerOutput::Json).collect();
            assert_eq!(outputs, replies, "{fixture}");
            assert_eq!(harness.stats.total_batches.load(Relaxed), 1, "{fixture}");
            harness.shutdown().await;
        }
    }

    #[tokio::test]
    async fn dispatch_holds_body_permits_until_a_cancelled_or_dying_window_finishes() {
        for (fixture, data, cancel) in [
            ("slow_test", json!("ok"), true),
            ("dieflag_test", json!({"die": true}), false),
        ] {
            let harness = one_replica(32_768, fixture, item_cost(8)).await;
            let budget = Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
            let mut input = json_input(data);
            input._body_permit = Some(Arc::new(budget.try_acquire().unwrap()));
            let answer = harness.queue(vec![input], Some(1));
            timeout(Duration::from_secs(10), async {
                while harness.stats.in_flight_windows.load(Relaxed) == 0 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(budget.available_permits(), 0);
                if cancel {
                    drop(answer);
                    assert_eq!(budget.available_permits(), 0);
                } else {
                    answer.await.unwrap().expect_err("worker died");
                }
                // A lone request must make progress with the budget fully
                // occupied, even when no further request is going to arrive.
                let _released = budget.acquire().await.unwrap();
                harness.shutdown().await;
            })
            .await
            .expect("a full budget cannot deadlock the dispatcher or cancellation");
        }
    }

    #[tokio::test]
    async fn aborting_siblings_preserves_an_already_completed_deaths_unsent_requests() {
        let cost = item_cost(8);
        let ledger =
            VramLedger::for_test(&[(TEST_GPU, "TEST 9000", 32_768)], VramBudget::default());
        let replica = priced_replica(&ledger, TEST_GPU, "echo_test", cost, false).await;
        let ctx = dispatcher_ctx(cost, Arc::new(ModelStats::default()));
        let mut in_flight = JoinSet::new();
        // One task will actually be aborted. Another death is already
        // complete but has not yet been joined when the first is observed.
        in_flight.spawn(std::future::pending());
        let (reply, result) = oneshot::channel();
        let finished = in_flight.spawn(async move {
            let mut death = Death::from("a second fatal worker error".to_owned());
            death.unsent.push(DispatchRequest {
                inputs: json_inputs(1),
                max_batch: None,
                remaining_items: None,
                reply,
            });
            (replica, BatchOutcome::Fatal(death))
        });
        while !finished.is_finished() {
            tokio::task::yield_now().await;
        }
        let deaths = timeout(
            Duration::from_secs(2),
            drain_in_flight(&ctx, &mut in_flight, &mut Vec::new(), true),
        )
        .await
        .expect("possible OS kill cancels the hanging sibling immediately");
        assert!(in_flight.is_empty());
        assert_eq!(deaths.len(), 1);
        assert_eq!(deaths[0].gpu.as_deref(), Some(TEST_GPU));
        settle_deaths(&ctx, deaths).into_iter().for_each(hand_back);
        let err = result.await.expect("handed back").unwrap_err();
        let Unsent(inputs) = err.downcast::<Unsent>().unwrap();
        assert_eq!(inputs[0].data, Some(json!(0)));
    }

    /// When a merged window fails and a request retried alone kills the
    /// worker, the requests not yet retried go back unsent with their own
    /// inputs. A retried request whose caller has gone is skipped.
    #[tokio::test]
    async fn the_per_request_retry_hands_back_what_a_death_left_unsent() {
        for middle_waits in [true, false] {
            let harness = one_replica(32_768, "dieflag_test", item_cost(8)).await;
            // Queued before the dispatcher task first runs: one merged window.
            let first = harness.queue(vec![json_input(json!(0))], None);
            let middle = harness.queue(vec![json_input(json!({"die_alone": true}))], None);
            let last = [vec![2, 3], vec![4]].map(|data: Vec<i32>| {
                let answer =
                    harness.queue(data.iter().map(|&i| json_input(json!(i))).collect(), None);
                (data, answer)
            });
            let middle = if middle_waits {
                Some(middle)
            } else {
                // Gone while the merged call runs.
                tokio::time::sleep(Duration::from_millis(300)).await;
                drop(middle);
                None
            };
            let first = first.await.expect("replied").expect("retried alone");
            assert_eq!(first, vec![WorkerOutput::Json(json!({"echo": 0}))]);
            if let Some(middle) = middle {
                let err = middle.await.expect("replied").expect_err("the worker died");
                assert!(
                    err.downcast_ref::<Unsent>().is_none(),
                    "it was sent: {err:#}"
                );
            }
            for (data, answer) in last {
                let reply = answer.await.expect("replied");
                if middle_waits {
                    let err = reply.expect_err("handed back");
                    let Unsent(inputs) = err.downcast::<Unsent>().expect("unsent");
                    let inputs: Vec<_> = inputs.into_iter().map(|input| input.data).collect();
                    let own: Vec<_> = data.iter().map(|&i| Some(json!(i))).collect();
                    assert_eq!(inputs, own);
                } else {
                    let echoes: Vec<_> = data
                        .iter()
                        .map(|&i| WorkerOutput::Json(json!({"echo": i})))
                        .collect();
                    assert_eq!(reply.expect("the worker lives"), echoes);
                }
            }
            harness.shutdown().await;
        }
    }

    /// A [`DispatchMsg::Trim`] naming a free replica is delivered to it and
    /// the replica keeps serving — whether the worker obliges or answers with
    /// a per-request `error`, which is how an older harness replies to an
    /// unknown request type. Had the reply frame not been consumed the stream
    /// would be desynchronized and the predict below would fail fatally. A
    /// trim id nobody owns is a silent no-op: ledger ids outlive respawns.
    #[tokio::test]
    async fn a_trim_leaves_a_free_replica_serving() {
        for refuses_trim in [false, true] {
            let harness = one_replica_with(32_768, "echo_test", item_cost(4), refuses_trim).await;
            harness
                .tx
                .send(DispatchMsg::Trim {
                    worker: harness.worker_id,
                    trigger: "idle",
                })
                .expect("queued");
            harness
                .tx
                .send(DispatchMsg::Trim {
                    worker: harness.worker_id.wrapping_add(9999),
                    trigger: "idle",
                })
                .expect("queued");
            let outputs = harness
                .predict(
                    vec![WorkerInput {
                        data: Some(json!("after the trim")),
                        ..WorkerInput::default()
                    }],
                    None,
                )
                .await
                .expect("a trim must not fail the model");
            assert_eq!(
                outputs[0],
                WorkerOutput::Json(json!({"echo": "after the trim"})),
                "the replica returned to the pool with its stream in sync \
                 (refuses_trim = {refuses_trim})"
            );
            assert_eq!(
                harness.stats.in_flight_windows.load(Relaxed),
                0,
                "a trim is not a window and must not move the window counters"
            );
            assert_eq!(
                harness.stats.total_batches.load(Relaxed),
                1,
                "one window, not two: the trim did not count as a dispatch"
            );
            harness.shutdown().await;
        }
    }

    #[tokio::test]
    async fn a_device_deficit_trims_before_dispatch_even_if_the_worker_declines() {
        for declines in [false, true] {
            let harness = one_replica_with(4_096, "slow_test", item_cost(4), declines).await;
            // The retained pool plus the 512 MiB load exceeds device room.
            harness.ledger.strand_pools_for_test("test/batch", 3_900);
            let answer = harness.queue(
                vec![WorkerInput {
                    data: Some(json!("slow")),
                    ..WorkerInput::default()
                }],
                None,
            );
            timeout(Duration::from_secs(5), async {
                while harness.stats.total_batches.load(Relaxed) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("a declined trim must not block dispatch");
            assert!(
                harness
                    .ledger
                    .last_trim_for_test(harness.worker_id)
                    .is_some()
            );
            answer.await.expect("reply").expect("served");
            assert_eq!(harness.stats.total_batches.load(Relaxed), 1);
            harness.shutdown().await;
        }
    }

    /// A release a batch size trial left pending runs when the replica's
    /// window returns, and the replica keeps serving.
    #[tokio::test]
    async fn a_trial_trim_runs_when_the_window_returns() {
        let harness = one_replica(32_768, "echo_test", item_cost(4)).await;
        harness
            .ledger
            .trial_trim_for_test(harness.worker_id, Some(true));
        for text in ["before", "after"] {
            let outputs = harness
                .predict(
                    vec![WorkerInput {
                        data: Some(json!(text)),
                        ..WorkerInput::default()
                    }],
                    None,
                )
                .await
                .expect("served");
            assert_eq!(outputs[0], WorkerOutput::Json(json!({"echo": text})));
        }
        assert!(
            !harness.ledger.trial_trim_for_test(harness.worker_id, None),
            "taken at the first window's return"
        );
        assert_eq!(harness.stats.total_batches.load(Relaxed), 2);
        harness.shutdown().await;
    }

    /// A release that comes due with the queue empty, a run that ended
    /// inside a batch size trial, runs on the free replica, which keeps
    /// serving.
    #[tokio::test]
    async fn a_trial_trim_due_on_an_empty_queue_runs_on_the_free_replica() {
        let harness = one_replica(32_768, "echo_test", item_cost(4)).await;
        harness
            .ledger
            .trial_trim_for_test(harness.worker_id, Some(true));
        // Any message wakes the dispatcher; this one is for no replica.
        harness
            .tx
            .send(DispatchMsg::Trim {
                worker: harness.worker_id.wrapping_add(9999),
                trigger: "idle",
            })
            .expect("queued");
        let trimmed = async {
            while harness
                .ledger
                .last_trim_for_test(harness.worker_id)
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(Duration::from_secs(30), trimmed)
            .await
            .expect("the free replica was trimmed");
        let input = WorkerInput {
            data: Some(json!("after")),
            ..WorkerInput::default()
        };
        let outputs = harness.predict(vec![input], None).await.expect("served");
        assert_eq!(outputs[0], WorkerOutput::Json(json!({"echo": "after"})));
        assert_eq!(harness.stats.total_batches.load(Relaxed), 1);
        harness.shutdown().await;
    }

    /// With work queued behind the window the release runs all the same,
    /// before the next window: the second request is served by a replica
    /// that has answered the trim.
    #[tokio::test]
    async fn a_trial_trim_runs_before_the_next_queued_window() {
        let harness = one_replica(32_768, "slow_test", item_cost(4)).await;
        harness
            .ledger
            .trial_trim_for_test(harness.worker_id, Some(true));
        let send = || {
            let (reply, answer) = oneshot::channel();
            harness
                .tx
                .send(DispatchMsg::Predict(DispatchRequest {
                    inputs: vec![WorkerInput {
                        data: Some(json!("slow")),
                        ..WorkerInput::default()
                    }],
                    max_batch: None,
                    remaining_items: None,
                    reply,
                }))
                .expect("queued");
            answer
        };
        let first = send();
        // The second arrives while the first holds the only replica.
        while harness.stats.in_flight_windows.load(Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let second = send();
        for answer in [first, second] {
            answer
                .await
                .expect("the dispatcher replied")
                .expect("served");
        }
        let served = std::time::Instant::now();
        let trimmed = harness
            .ledger
            .last_trim_for_test(harness.worker_id)
            .expect("trimmed");
        assert!(trimmed < served);
        assert_eq!(harness.stats.total_batches.load(Relaxed), 2);
        harness.shutdown().await;
    }

    /// A *busy* replica is not trimmed: the one-request-at-a-time protocol has
    /// no room for a trim between the frames of an in-flight window, and
    /// attempting one would desynchronize the stream and kill the model.
    /// Message order makes this deterministic — by the time the `Trim` is
    /// read, the predict ahead of it holds the only replica.
    #[tokio::test]
    async fn a_trim_for_a_busy_replica_is_declined() {
        let harness = one_replica(32_768, "slow_test", item_cost(4)).await;
        let (reply, answer) = oneshot::channel();
        harness
            .tx
            .send(DispatchMsg::Predict(DispatchRequest {
                inputs: vec![WorkerInput {
                    data: Some(json!("slow")),
                    ..WorkerInput::default()
                }],
                max_batch: None,
                remaining_items: None,
                reply,
            }))
            .expect("queued");
        harness
            .tx
            .send(DispatchMsg::Trim {
                worker: harness.worker_id,
                trigger: "idle",
            })
            .expect("queued");
        answer
            .await
            .expect("the dispatcher replied")
            .expect("the in-flight window was undisturbed by the trim");
        harness.shutdown().await;
    }

    async fn echo_worker() -> Worker {
        let cfg = super::super::worker::testing::test_spawn_config();
        let mut worker = Worker::spawn_configured(
            &cfg,
            "test/echo",
            &super::super::worker::testing::spec("echo_test"),
            None,
        )
        .await
        .expect("spawn + handshake");
        worker.load().await.expect("load ok");
        worker
    }

    fn lone_request() -> (
        DispatchRequest,
        oneshot::Receiver<Result<Vec<WorkerOutput>>>,
    ) {
        let (reply, answer) = oneshot::channel();
        (
            DispatchRequest {
                inputs: vec![WorkerInput {
                    data: Some(json!(1)),
                    ..WorkerInput::default()
                }],
                max_batch: None,
                remaining_items: None,
                reply,
            },
            answer,
        )
    }

    #[tokio::test]
    async fn a_window_spawned_before_shutdown_cannot_start_a_predict_afterwards() {
        let cost = item_cost(8);
        let ctx = dispatcher_ctx(cost, Arc::default());
        let replica = Replica::new(echo_worker().await, None, None);
        let (request, answer) = lone_request();
        let window = vec![enqueue(request, &cost)];
        let plan = WindowPlan {
            items: 1,
            grant: None,
            fit: None,
            item_bound: Some(1),
            shape: WindowShape::default(),
            search: false,
        };
        ctx.stats
            .stopping
            .store(true, std::sync::atomic::Ordering::Release);
        let (replica, outcome) = run_batch(&ctx, replica, window, plan).await;
        assert!(matches!(outcome, BatchOutcome::Continue));
        let err = answer.await.unwrap().expect_err("no dispatch after stop");
        assert!(err.downcast_ref::<Unattempted>().unwrap().unloaded);
        assert_eq!(ctx.stats.last_window_items.load(Relaxed), 0);
        replica.worker.shutdown().await.unwrap();
    }

    /// With no RAM above the reserve the window still runs, its inputs one
    /// at a time, and every request gets its outputs.
    #[tokio::test]
    async fn a_window_without_host_ram_runs_one_input_at_a_time() {
        use super::super::{cpu, gpu::GpuInventory};

        let worker = echo_worker().await;
        let telemetry = worker.telemetry();
        telemetry.lock().unwrap().load = Some(Timestamped::now(LoadReport {
            base_mb: Some(1_000),
            reserved_at_load_mb: Some(0),
            device_kind: Some("cpu".to_owned()),
            gpu_arch: Some("cpu".to_owned()),
            gpu_total_mb: Some(1_024),
            ..LoadReport::default()
        }));
        let cost = item_cost(8);
        let ledger = VramLedger::new(
            &GpuInventory::known_cpu(1_024),
            VramBudget::default().into(),
            None,
        );
        let admission = ledger
            .register_worker("test/echo", cost, &telemetry, Some(cpu::DEVICE_KEY))
            .expect("admitted");
        let grant = admission.request_grant(3, None, 2, 0).unwrap();
        assert_eq!((grant.grant().unit_budget, grant.grant().mb), (1, 0));
        let replica = Replica::new(worker, Some(admission), None);
        let (mut first, first_answer) = lone_request();
        first.inputs.push(json_input(json!(2)));
        let (second, second_answer) = lone_request();
        let window = vec![enqueue(first, &cost), enqueue(second, &cost)];
        let plan = WindowPlan {
            items: 3,
            grant: Some(grant),
            fit: None,
            item_bound: None,
            shape: WindowShape::default(),
            search: false,
        };
        let ctx = dispatcher_ctx(cost, Arc::default());
        let (_replica, outcome) = run_batch(&ctx, replica, window, plan).await;
        assert!(matches!(outcome, BatchOutcome::Continue));
        for (answer, count) in [(first_answer, 2), (second_answer, 1)] {
            let outputs = answer.await.unwrap().unwrap();
            assert_eq!(outputs.len(), count);
            assert!(
                outputs
                    .iter()
                    .all(|slot| matches!(slot, WorkerOutput::Json(_)))
            );
        }
    }

    /// A request future dropped mid-flight desynchronizes the stream and the
    /// next request kills the worker for it. That kill is our own doing (the
    /// user-cancel path) and the process was answering right up to it, so the
    /// window settles as an abort. On a unified-memory device `WorkerDied` is
    /// a synthetic negative sample, so blaming a cancel would halve the anchor.
    #[tokio::test]
    async fn a_desync_after_a_dropped_future_settles_as_an_abort() {
        let mut worker = echo_worker().await;
        worker.strand_in_flight_for_test();
        let (request, answer) = lone_request();

        let (batch, window) = run_single("test/echo", &mut worker, request, None, None, None).await;
        assert!(
            matches!(batch, BatchOutcome::Fatal(_)),
            "the model still goes down: the stream cannot be resynchronized"
        );
        assert_eq!(
            window,
            WindowOutcome::Aborted,
            "but nothing was learned about memory"
        );
        assert!(
            answer.await.expect("the caller was answered").is_err(),
            "the request itself still fails"
        );
    }

    /// A replica that had already exited when its window was handed to it
    /// (killed while idle, before the liveness sweep found it) did not die
    /// running that window: the model goes down and the request fails as for
    /// any death, but the window settles as an abort.
    #[tokio::test]
    async fn a_worker_that_died_idle_settles_its_next_window_as_an_abort() {
        let mut worker = echo_worker().await;
        worker.kill_child_externally_for_test().await;
        let (request, answer) = lone_request();

        let (batch, window) = run_single("test/echo", &mut worker, request, None, None, None).await;
        assert!(matches!(batch, BatchOutcome::Fatal(_)));
        assert_eq!(window, WindowOutcome::Aborted);
        let err = answer
            .await
            .expect("the caller was answered")
            .expect_err("the request fails");
        assert!(
            err.downcast_ref::<Unattempted>().is_some(),
            "and is re-queued like any other the worker never ran: {err:#}"
        );
    }

    #[tokio::test]
    async fn an_idle_exit_hidden_from_the_os_is_never_charged_as_a_window_death() {
        let mut worker = echo_worker().await;
        worker.kill_child_externally_for_test().await;
        worker.hide_exit_for_test();
        let (request, answer) = lone_request();
        let (batch, window) = run_single("test/echo", &mut worker, request, None, None, None).await;
        assert!(matches!(batch, BatchOutcome::Fatal(_)));
        assert_eq!(window, WindowOutcome::Aborted);
        let err = answer
            .await
            .expect("answered")
            .expect_err("worker was dead");
        assert!(err.downcast_ref::<Unattempted>().is_some());
        assert!(
            format!("{err:#}").contains("before acknowledging"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn a_host_memory_exit_after_receipt_records_the_accepted_batch() {
        let cfg = super::super::worker::testing::test_spawn_config();
        let spec = super::super::worker::testing::spec("dying_test");
        let mut worker = Worker::spawn_configured(&cfg, "test/dying", &spec, None)
            .await
            .unwrap();
        worker.load().await.unwrap();
        let (mut request, answer) = lone_request();
        request.inputs = (0..16)
            .map(|_| json_input(json!({"host_memory": true})))
            .collect();
        let (batch, window) = run_single(
            "test/dying",
            &mut worker,
            request,
            Some(&test_grant(64, false)),
            None,
            None,
        )
        .await;
        assert!(matches!(batch, BatchOutcome::Fatal(_)));
        assert_eq!(window, WindowOutcome::WorkerDied);
        let err = answer
            .await
            .unwrap()
            .expect_err("worker ran out of host memory");
        assert!(format!("{err:#}").contains("host RAM exhausted"), "{err:#}");
        let attempt = worker.telemetry().lock().unwrap().failed_batch.unwrap();
        assert_eq!((attempt.units, attempt.items), (16, 16));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_closed_protocol_pipe_does_not_turn_the_gateways_kill_into_an_oom() {
        let cfg = super::super::worker::testing::test_spawn_config();
        let spec = super::super::worker::testing::spec("dying_test");
        let mut worker = Worker::spawn_configured(&cfg, "test/dying", &spec, None)
            .await
            .unwrap();
        worker.load().await.unwrap();
        let (mut request, answer) = lone_request();
        request.inputs = vec![json_input(json!({"lose_protocol": true}))];
        let (batch, window) = timeout(
            Duration::from_secs(20),
            run_single("test/dying", &mut worker, request, None, None, None),
        )
        .await
        .expect("broken protocol exits within the reap grace");
        assert!(matches!(batch, BatchOutcome::Fatal(_)));
        assert!(answer.await.unwrap().is_err());
        assert_eq!(window, WindowOutcome::Aborted);
        let death = worker.last_death().unwrap();
        assert!(death.attribution.killed_by_gateway());
        assert!(!death.possible_memory_kill());
    }

    /// The other half: a replica that dies with the window in flight — a
    /// plain process exit in this fixture — settles as a crash exactly once.
    #[tokio::test]
    async fn a_worker_that_stopped_answering_settles_as_a_death() {
        let cfg = super::super::worker::testing::test_spawn_config();
        let spec = super::super::worker::testing::spec("dying_test");
        let mut worker = Worker::spawn_configured(&cfg, "test/dying", &spec, None)
            .await
            .expect("spawn + handshake");
        worker.load().await.expect("load ok");
        let (request, answer) = lone_request();

        let (batch, window) =
            run_single("test/dying", &mut worker, request, None, None, None).await;
        assert!(matches!(batch, BatchOutcome::Fatal(_)));
        assert_eq!(window, WindowOutcome::WorkerCrashed);
        assert!(answer.await.expect("the caller was answered").is_err());

        // The death is claimed, so a second window routed to the same corpse
        // — unreachable today, but nothing in the types says so — cannot
        // halve the ratchet anchor a second time for it.
        let (request, answer) = lone_request();
        let (_, window) = run_single("test/dying", &mut worker, request, None, None, None).await;
        assert_eq!(window, WindowOutcome::Aborted);
        assert!(answer.await.expect("the caller was answered").is_err());
    }
}
