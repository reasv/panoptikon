use std::path::Path;
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Context as _;

use base64::{Engine as _, engine::general_purpose};
use sea_query::{SqliteQueryBuilder, Value as SeaValue, Values};
use serde_json::Value;
use sqlx::{
    Row,
    sqlite::{SqliteArguments, SqliteRow},
};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

use crate::api_error::{ApiError, Blocker};
use crate::db::extraction_errors::{
    ExtractionErrorRecord, list_distinct_blockers, list_error_sha256s_for_setter,
};
use crate::db::extraction_write::{
    ActiveExtraction, DataLogUpdate, OUTCOME_RUNNING, get_setter_data_types,
};
use crate::db::index_writer::{IndexDbWriterMessage, call_index_db_writer};
use crate::db::items::get_existing_file_for_item_id;
use crate::db::job_failures::{
    JobItemFailureRecord, OUTCOME_COMPLETED, OUTCOME_FAILED, OUTCOME_PARTIAL, STAGE_OUTPUT,
};
use crate::db::pql::run_compiled_count;
use crate::db::system_config::{SystemConfig, SystemConfigStore};
use crate::db::{open_index_db_read, open_index_db_read_no_user_data};
use crate::inferio::slot_error::{ProtocolViolation, SlotErrorClass};
use crate::inferio_client::{
    FD_RESERVE, FDS_PER_IN_FLIGHT_ITEM, INFERENCE_CONNECTION_LANES, InferenceFile, InferenceInput,
    PredictOutput, PredictResponse, PredictSlotError, inference_failure,
};
use crate::jobs::continuous_scan;
use crate::jobs::files::{FileScanService, is_resync_needed};
use crate::jobs::inference_pool::{InferencePool, job_inference_context};
use crate::jobs::queue::ChangeSummary;
use crate::jobs::timing::PhaseTimer;
use crate::log_throttle::LogThrottle;
use crate::pql::builder::filters::OneOrMany;
use crate::pql::model::{
    AndOperator, Column, EntityType, FailedFor, Match, MatchOps, MatchValues, Matches, NotOperator,
    PqlQuery, ProcessedBy, QueryElement,
};
use crate::pql::{build_query_preprocessed, preprocess_query_async};

type ApiResult<T> = std::result::Result<T, ApiError>;

mod input_handlers;
mod output_handlers;

/// The inferio cache key every batch job loads under. Shared with the queue's
/// boundary unload, which must target the same key.
pub(crate) const CACHE_KEY: &str = "batch";

const CACHE_LRU_SIZE: i64 = 1;
const CACHE_TTL_SECS: i64 = 60;

/// Largest inference request core builds, in work units (not the GPU batch
/// cap). See docs/batch-calibration-design.md "Core's in-flight unit budget".
const REQUEST_UNIT_BUDGET: usize = 64;

// A byte-closed chunk and a dispatcher window share the same limit on
// this host. Leave at least half the request for the multipart envelope.
const _: () = assert!(
    2 * crate::inferio::dispatch::MAX_WINDOW_BYTES <= crate::inferio::http::PREDICT_BODY_LIMIT
);

/// Units per chunked request: the user's cap (when set) bounded by
/// [`REQUEST_UNIT_BUDGET`]. Never zero; a stored `0` means "unset".
fn request_unit_capacity(batch_cap: Option<i64>) -> usize {
    match batch_cap {
        Some(cap) if cap > 0 => (cap as usize).min(REQUEST_UNIT_BUDGET),
        _ => REQUEST_UNIT_BUDGET,
    }
}

/// Floor and starting point of the in-flight unit budget. Any smaller and one
/// chunked request could not acquire its permits.
const MIN_IN_FLIGHT_UNITS: usize = REQUEST_UNIT_BUDGET;

/// Nominal KiB one in-flight unit occupies, for [`in_flight_unit_ceiling`].
/// Deliberately small; the byte budget is what bounds memory.
const NOMINAL_UNIT_KIB: u32 = 256;

/// Descriptors per pooled connection over HTTP/2 cleartext.
const FDS_PER_POOLED_CONNECTION: usize = 2;

/// How the job's inference requests reach the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InFlightTransport {
    /// HTTP/2 cleartext: requests share a bounded connection pool.
    Multiplexed,
    /// HTTP/1.1: one connection per concurrent request.
    PerRequest,
}

impl InFlightTransport {
    fn from_multiplexed(multiplexed: bool) -> Self {
        if multiplexed {
            Self::Multiplexed
        } else {
            Self::PerRequest
        }
    }
}

/// Per-item lines an inference outage repeats for every item in flight, keyed
/// by their error so a distinct one is still logged.
static TRANSIENT_ITEM_FAILURES: LazyLock<LogThrottle> =
    LazyLock::new(|| LogThrottle::new("transient extraction item failures", tracing::Level::ERROR));
static REQUEUES: LazyLock<LogThrottle> =
    LazyLock::new(|| LogThrottle::new("re-queued predicts", tracing::Level::WARN));

/// Upper bound on the server's desired in-flight figure: the larger of what
/// the byte budget holds and `loader_concurrency × REQUEST_UNIT_BUDGET`,
/// capped over HTTP/1.1 by descriptors. Never below [`MIN_IN_FLIGHT_UNITS`].
fn in_flight_unit_ceiling(
    intermediate_budget_kib: u32,
    loader_concurrency: usize,
    soft_nofile: u64,
    transport: InFlightTransport,
) -> usize {
    let by_budget = (intermediate_budget_kib / NOMINAL_UNIT_KIB.max(1)) as usize;
    let by_loaders = loader_concurrency
        .max(1)
        .saturating_mul(REQUEST_UNIT_BUDGET);
    let wanted = by_budget.max(by_loaders).max(MIN_IN_FLIGHT_UNITS);
    let budget = usize::try_from(soft_nofile).unwrap_or(usize::MAX);
    match transport {
        InFlightTransport::Multiplexed => {
            // Worst case: every connection lane open at once.
            let needed =
                FD_RESERVE.saturating_add(FDS_PER_POOLED_CONNECTION * INFERENCE_CONNECTION_LANES);
            if budget < needed {
                tracing::warn!(
                    soft_nofile,
                    reserve = FD_RESERVE,
                    connection_lanes = INFERENCE_CONNECTION_LANES,
                    fds_per_connection = FDS_PER_POOLED_CONNECTION,
                    needed,
                    "the open file descriptor limit is below what the inference \
                     connection lanes and the process's other files need in the \
                     worst case; raise the hard limit (ulimit -Hn, or the \
                     container runtime's nofile setting)"
                );
            }
            wanted
        }
        InFlightTransport::PerRequest => {
            let by_fds = crate::inferio_client::http1_request_capacity(soft_nofile);
            if by_fds < MIN_IN_FLIGHT_UNITS {
                tracing::warn!(
                    soft_nofile,
                    reserve = FD_RESERVE,
                    fds_per_item = FDS_PER_IN_FLIGHT_ITEM,
                    floor = MIN_IN_FLIGHT_UNITS,
                    "the open file descriptor limit is below what one job's minimum \
                     in-flight window needs; the job runs at the floor anyway and may \
                     hit 'Too many open files' — raise the hard limit (ulimit -Hn, \
                     or the container runtime's nofile setting)"
                );
            }
            wanted.min(by_fds.max(MIN_IN_FLIGHT_UNITS))
        }
    }
}

/// The job's in-flight unit budget: a resizable semaphore that follows the
/// server's desired in-flight figure, clamped to [`MIN_IN_FLIGHT_UNITS`] and
/// [`in_flight_unit_ceiling`].
/// Invariant: `permits in existence == target + pending_shrink`.
struct UnitBudget {
    slots: Arc<Semaphore>,
    ceiling: usize,
    state: std::sync::Mutex<UnitBudgetState>,
}

#[derive(Debug)]
struct UnitBudgetState {
    /// Permits this budget wants to exist.
    target: usize,
    /// Permits still to withdraw as they come back.
    pending_shrink: usize,
}

impl UnitBudget {
    fn new(ceiling: usize) -> Self {
        let ceiling = ceiling.max(MIN_IN_FLIGHT_UNITS);
        Self {
            slots: Arc::new(Semaphore::new(MIN_IN_FLIGHT_UNITS)),
            ceiling,
            state: std::sync::Mutex::new(UnitBudgetState {
                target: MIN_IN_FLIGHT_UNITS,
                pending_shrink: 0,
            }),
        }
    }

    /// One request's permits, held for the duration of the predict call.
    async fn acquire(&self, units: u32) -> anyhow::Result<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.slots)
            .acquire_many_owned(units)
            .await
            .map_err(|_| anyhow::anyhow!("inference unit semaphore closed"))
    }

    /// Return one request's permits, retiring as many as a pending shrink owes.
    /// This is how a shrink lands on a saturated budget.
    fn release(&self, permit: tokio::sync::OwnedSemaphorePermit) {
        let held = permit.num_permits();
        let mut state = self.state.lock().expect("unit budget mutex poisoned");
        let retired = state.pending_shrink.min(held);
        state.pending_shrink -= retired;
        permit.forget();
        if held > retired {
            self.slots.add_permits(held - retired);
        }
        Self::drain_shrink(&self.slots, &mut state);
    }

    /// Apply one response's desired in-flight figure. `None` means no opinion
    /// (older server, or no window dispatched yet) and keeps the target.
    fn observe(&self, desired: Option<u64>) {
        let Some(items) = desired else {
            self.settle();
            return;
        };
        let wanted = usize::try_from(items)
            .unwrap_or(usize::MAX)
            .clamp(MIN_IN_FLIGHT_UNITS, self.ceiling);
        let mut state = self.state.lock().expect("unit budget mutex poisoned");
        match wanted.cmp(&state.target) {
            std::cmp::Ordering::Greater => {
                let grow = wanted - state.target;
                // Cancel an unlanded shrink first: those permits still exist.
                let cancelled = state.pending_shrink.min(grow);
                state.pending_shrink -= cancelled;
                if grow > cancelled {
                    self.slots.add_permits(grow - cancelled);
                }
                state.target = wanted;
            }
            std::cmp::Ordering::Less => {
                state.pending_shrink += state.target - wanted;
                state.target = wanted;
            }
            std::cmp::Ordering::Equal => {}
        }
        Self::drain_shrink(&self.slots, &mut state);
    }

    /// Retry a pending shrink out of the permits free now.
    fn settle(&self) {
        let mut state = self.state.lock().expect("unit budget mutex poisoned");
        Self::drain_shrink(&self.slots, &mut state);
    }

    fn drain_shrink(slots: &Semaphore, state: &mut UnitBudgetState) {
        if state.pending_shrink == 0 {
            return;
        }
        let removed = slots.forget_permits(state.pending_shrink);
        state.pending_shrink -= removed;
    }
}

/// The cap as the inference API takes it: a GPU batch ceiling, `None` = auto.
/// Not clamped to the request budget, which bounds a different thing.
fn gpu_batch_cap(batch_cap: Option<i64>) -> Option<u32> {
    batch_cap
        .filter(|cap| *cap > 0)
        .map(|cap| u32::try_from(cap).unwrap_or(u32::MAX))
}

/// The cap as `data_log.batch_size` (NOT NULL) stores it: auto logs as 0.
fn logged_batch_size(batch_cap: Option<i64>) -> i64 {
    batch_cap.unwrap_or(0)
}

/// Rows fetched per work-query chunk. Short-lived keyset chunks, because a
/// job-long cursor's read snapshot would block WAL checkpoints
/// (docs/sqlite-wal-growth.md).
const WORK_CHUNK_ROWS: usize = 1024;

/// Serializes batch-model loads against the queue boundary's unloads. Held
/// only around the load itself (and around an unload's decision + call), never
/// for the duration of a job.
static BATCH_SLOT: Mutex<()> = Mutex::const_new(());
/// Bumped by every batch load. An unload captures it before it is spawned and
/// aborts if it changed: without this a fire-and-forget unload can land after
/// the next job has loaded the same setter.
static BATCH_LOAD_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Reads the current batch-load generation. Cheap and non-blocking: the queue
/// actor captures it before spawning an unload.
pub(crate) fn batch_load_generation() -> u64 {
    BATCH_LOAD_GENERATION.load(std::sync::atomic::Ordering::Acquire)
}

/// Locks the batch slot. Loads take it around `load_model_all`, boundary
/// unloads around the generation check plus `unload_model_all`.
pub(crate) async fn lock_batch_slot() -> tokio::sync::MutexGuard<'static, ()> {
    BATCH_SLOT.lock().await
}

/// Invalidates every unload captured so far. Must be called with the slot held
/// and immediately before the load, so that an unload waiting on the slot sees
/// the new generation and aborts instead of unloading what was just loaded.
pub(crate) fn begin_batch_load() {
    BATCH_LOAD_GENERATION.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
}

/// Whether an unload that captured `generation` may still proceed. Call with
/// the batch slot held.
pub(crate) fn batch_unload_is_current(generation: u64) -> bool {
    batch_load_generation() == generation
}

#[derive(Debug, Clone)]
pub(crate) struct ModelMetadata {
    pub group: String,
    // Mirrors the inference server's model metadata (Python parity); kept for
    // Debug logging even though nothing reads it directly.
    #[allow(dead_code)]
    pub inference_id: String,
    pub setter_name: String,
    pub input_handler: String,
    pub input_handler_opts: serde_json::Map<String, Value>,
    pub target_entities: Vec<String>,
    pub output_type: String,
    /// Mirrored from the registry; not used by core.
    #[allow(dead_code)]
    pub default_batch_size: i64,
    pub default_threshold: Option<f64>,
    pub input_mime_types: Vec<String>,
    pub skip_processed_items: bool,
    /// Set when the serving inference host marked the model unavailable
    /// (e.g. the GPU misses the model's `min_compute_capability` floor);
    /// jobs bail before loading instead of failing with a CUDA error.
    pub unavailable_reason: Option<String>,
    // Informational metadata mirrored from the inference server's config.
    #[allow(dead_code)]
    pub name: Option<String>,
    #[allow(dead_code)]
    pub description: Option<String>,
    #[allow(dead_code)]
    pub link: Option<String>,
}

#[derive(Debug, Clone)]
struct JobInputData {
    file_id: i64,
    item_id: i64,
    path: String,
    sha256: String,
    md5: String,
    last_modified: String,
    item_type: String,
    duration: Option<f64>,
    /// Where the item's real content ends, when the scan's outro detector
    /// found a boundary; `None` clamps nothing. Gated by `detect_outros`.
    content_end_ms: Option<i64>,
    // Loaded from the item row for parity with Python's job input record;
    // available to input handlers even though none read them yet.
    #[allow(dead_code)]
    audio_tracks: Option<i64>,
    video_tracks: Option<i64>,
    #[allow(dead_code)]
    subtitle_tracks: Option<i64>,
    width: Option<i64>,
    height: Option<i64>,
    data_id: Option<i64>,
    text: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct JobDefaults {
    /// The user's cap on GPU batch size, `None` = auto. Never a target.
    pub batch_size: Option<i64>,
    pub threshold: Option<f64>,
}

#[derive(Debug, Clone)]
struct PreparedItem {
    item: JobInputData,
    inputs: Vec<InferenceInput>,
}

#[derive(Default)]
struct JobCounters {
    /// Items the job set out to process.
    total: i64,
    processed: i64,
    image_files: i64,
    video_files: i64,
    other_files: i64,
    total_segments: i64,
    errors: i64,
    /// The subset of `errors` caused by the item's own media (ledger row).
    input_errors: i64,
    /// The subset of `input_errors` blocked on missing dependencies.
    blocked_errors: i64,
    blocked: std::collections::BTreeSet<Blocker>,
    /// Items the worker died on in this job, each noted once however many
    /// rows of it were running.
    worker_deaths: std::collections::HashSet<i64>,
    /// Items whose inference was re-submitted once. Informational.
    requeued_items: i64,
    /// Audit rows for attempted items with no verdict, written once at job end.
    failures: Vec<JobItemFailureRecord>,
    /// Failures past [`MAX_RECORDED_JOB_FAILURES`], counted but not listed.
    failures_dropped: i64,
    data_load_time: PhaseTimer,
    inference_time: PhaseTimer,
    /// Last per-item progress write; see [`PROGRESS_UPDATE_INTERVAL`].
    last_progress_write: Option<Instant>,
}

/// Minimum interval between per-item progress writes. The row is a UI figure,
/// not a durability point; both job endings write the final counts.
const PROGRESS_UPDATE_INTERVAL: Duration = Duration::from_secs(1);

impl JobCounters {
    /// Whether this item may write a progress row (the first item always may).
    fn progress_write_due(&mut self, now: Instant) -> bool {
        let due = self
            .last_progress_write
            .is_none_or(|last| now.duration_since(last) >= PROGRESS_UPDATE_INTERVAL);
        if due {
            self.last_progress_write = Some(now);
        }
        due
    }

    /// The `data_log` row these counters make; every writer goes through here.
    fn data_log_update(
        &self,
        total_remaining: i64,
        finished: bool,
        outcome: &'static str,
        failure_reason: Option<String>,
    ) -> DataLogUpdate {
        DataLogUpdate {
            image_files: self.image_files,
            video_files: self.video_files,
            other_files: self.other_files,
            total_segments: self.total_segments,
            errors: self.errors,
            input_errors: self.input_errors,
            total_remaining,
            data_load_time: self.data_load_time.busy_secs(),
            inference_time: self.inference_time.busy_secs(),
            finished,
            outcome,
            failure_reason,
        }
    }
}

/// Cap on the work rows a job keeps back for its end; more run in their turn.
const MAX_HELD_BACK_ROWS: usize = 10_000;

/// Cap on individually recorded unexplained failures per job. The `data_log`
/// count stays exact; this bounds only the listing.
const MAX_RECORDED_JOB_FAILURES: usize = 10_000;

/// Notes one item the job could not process, for the failures endpoint. Not the
/// retry ledger: this row must never suppress the item.
async fn note_job_failure(
    counters: &Arc<Mutex<JobCounters>>,
    setter_name: &str,
    stage: &str,
    sha256: &str,
    requeued: bool,
    error: String,
) {
    let mut guard = counters.lock().await;
    if guard.failures.len() >= MAX_RECORDED_JOB_FAILURES {
        guard.failures_dropped += 1;
        return;
    }
    guard.failures.push(JobItemFailureRecord {
        item_sha256: sha256.to_string(),
        setter_name: setter_name.to_string(),
        stage: stage.to_string(),
        error,
        requeued,
        // The buffer is only flushed at job end.
        occurred_at: crate::db::extraction_write::current_iso_timestamp(),
    });
}

/// What an item task concluded, for the counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ItemOutcome {
    /// Processed successfully; counted under its media type.
    Processed,
    /// Failed transiently or systemically: counted, still selectable next run.
    Failed,
    /// Failed on the item's own media, with a ledger row recording why.
    /// Carries the dependency when the verdict was `blocked`, so the job can
    /// name what has to be installed instead of completing quietly.
    InputFailed { blocker: Option<Blocker> },
}

/// The three ways an extraction job can end once every item has been
/// attempted. Pure, so the decision is unit-testable rather than inferred
/// from counters at the one call site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobFailure {
    /// Something succeeded (or nothing was attempted): normal completion.
    None,
    /// Every attempted item failed, and every failure was the item's own
    /// media: the job completes with a warning, having done all it could.
    InputMediaOnly,
    /// Every attempted item failed and at least one failure was not
    /// input-side: a systemic cause (inference server down, model broken).
    Systemic,
}

// A transient slot can be a memory refusal from a healthy worker.
// The recorded item errors explain what happened without guessing a cause.
const JOB_ERROR_HINT: &str = "See Failed Files → Job Errors for details.";

fn systemic_failure_reason(counters: &JobCounters) -> String {
    let mut reason = format!("All {} attempted items failed.", counters.errors);
    if let Some(first) = counters.failures.first() {
        let detail: String = first.error.chars().take(320).collect();
        reason.push_str(&format!(" First failure at {}: {detail}", first.stage));
    }
    format!("{reason} {JOB_ERROR_HINT}")
}

/// Attempted items with no result and no media verdict; any make it partial.
fn unsettled_failures(errors: i64, input_errors: i64) -> i64 {
    errors.saturating_sub(input_errors).max(0)
}

/// `errors`/`input_errors` are the job's own counters, so `input_errors >
/// errors` cannot happen; if it ever does, the run is treated as systemic
/// rather than soft-completed on a count nobody can explain.
fn classify_extraction_job_failure(processed: i64, errors: i64, input_errors: i64) -> JobFailure {
    if processed <= 0 || errors < processed {
        return JobFailure::None;
    }
    if input_errors == errors {
        JobFailure::InputMediaOnly
    } else {
        JobFailure::Systemic
    }
}

/// What an extraction job reports back to the queue: whether it changed the
/// index, which batch-cache model it left loaded, and whether it was partial.
pub(crate) struct ExtractionOutcome {
    pub summary: ChangeSummary,
    pub loaded_model: Option<String>,
    /// `Some(reason)` when some attempted items have no verdict (partial).
    pub partial_reason: Option<String>,
}

/// Stop preparing items when every endpoint is frozen or the model is
/// unavailable. Preserve completed outputs on a partial transport outage.
#[derive(Default)]
struct JobAbort(OnceLock<StopReason>);

enum StopReason {
    Cooldown(String),
    Frozen,
}

impl JobAbort {
    fn set(&self, reason: String) {
        let _ = self.0.set(StopReason::Cooldown(reason));
    }

    fn freeze(&self) {
        let _ = self.0.set(StopReason::Frozen);
    }

    fn reason(&self) -> Option<&str> {
        self.0.get().map(|reason| match reason {
            StopReason::Cooldown(message) => message.as_str(),
            StopReason::Frozen => "No inference endpoint answered its health checks. Check the inference server and ensure any proxy reserves capacity for health checks, then rerun the job.",
        })
    }

    fn is_set(&self) -> bool {
        self.0.get().is_some()
    }
}

fn job_ending(
    counters: &JobCounters,
    failure: JobFailure,
    abort: &JobAbort,
    remaining: i64,
) -> DataLogUpdate {
    let unsettled = unsettled_failures(counters.errors, counters.input_errors);
    let (outcome, reason) = if let Some(reason) = abort.reason() {
        // A failed job's outputs are deleted in atomic mode; keep any success.
        if counters.processed > counters.errors {
            (
                OUTCOME_PARTIAL,
                Some(format!(
                    "{reason} {remaining} items remain eligible for retry."
                )),
            )
        } else {
            (OUTCOME_FAILED, Some(reason.to_owned()))
        }
    } else if failure == JobFailure::Systemic {
        (OUTCOME_FAILED, Some(systemic_failure_reason(counters)))
    } else if unsettled > 0 {
        let mut reason = format!(
            "{unsettled} of {} attempted items could not be processed and remain eligible for retry",
            counters.processed
        );
        if counters.requeued_items > 0 {
            reason.push_str(&format!(
                " ({} items were re-queued across the job)",
                counters.requeued_items
            ));
        }
        (OUTCOME_PARTIAL, Some(format!("{reason}. {JOB_ERROR_HINT}")))
    } else {
        (OUTCOME_COMPLETED, None)
    };
    counters.data_log_update(remaining, outcome != OUTCOME_FAILED, outcome, reason)
}

pub(super) async fn run_extraction_job(
    job: crate::jobs::queue::Job,
    cleanup: ExtractionCleanup,
) -> Result<ExtractionOutcome, String> {
    let inference_id = job
        .metadata
        .clone()
        .ok_or_else(|| "Inference ID required".to_string())?;

    let guard = continuous_scan::pause_for_job_guarded(&job.index_db)
        .await
        .map_err(|err| format!("{err:?}"))?;
    let result = run_extraction_job_inner(&job, &inference_id, &cleanup).await;
    guard.resume().await;
    if result.is_err() {
        cleanup_incomplete_jobs(&job.index_db).await;
    }
    result.map_err(|err| err.detail().to_owned())
}

/// The runner owns cancellation cleanup. A delayed sweep in a detached drop
/// task could mark the *next* job cancelled or delete its outputs in atomic
/// mode. The runner waits for this sweep before handing the queue back.
#[derive(Clone, Default)]
pub(super) struct ExtractionCleanup(Arc<OnceLock<PendingExtraction>>);

struct PendingExtraction {
    index_db: String,
    // Retain the handles if the runner aborts the dispatch future.
    items: Mutex<ItemTasks>,
    marker: OnceLock<tempfile::TempPath>,
    // Cancellation may race AddDataLog before we have its id.
    row: OnceLock<(i64, Arc<Mutex<JobCounters>>)>,
}

impl PendingExtraction {
    async fn stop_items(&self) {
        // Aborting a Tokio task is asynchronous. Join every submitter before
        // draining the detached flush, or a late write can miss the recount.
        self.items.lock().await.tasks.shutdown().await;
        crate::db::output_batch::drain_batcher(&self.index_db).await;
    }
}

impl ExtractionCleanup {
    fn arm(&self, index_db: &str) -> &PendingExtraction {
        self.0.get_or_init(|| PendingExtraction {
            index_db: index_db.to_owned(),
            items: Mutex::default(),
            marker: OnceLock::new(),
            row: OnceLock::new(),
        })
    }

    pub(super) async fn interrupted(self) {
        let Some(pending) = self.0.get() else {
            return;
        };
        pending.stop_items().await;
        let index_db = &pending.index_db;
        if let Some((job_id, counters)) = pending.row.get() {
            let update = {
                let guard = counters.lock().await;
                guard.data_log_update(
                    guard.total.saturating_sub(guard.processed),
                    false,
                    OUTCOME_RUNNING,
                    None,
                )
            };
            // A last guarded progress update preserves errors and timings
            // since the debounce. It cannot replace a finished job's outcome.
            if let Err(err) = write_final_job_log(index_db, *job_id, counters, &update).await {
                tracing::warn!(job_id, error = ?err, "failed to record cancelled job progress");
            }
        }
        // The sweep recounts committed outputs only while outcome is unset.
        // Stamp the true cancellation time *after* that recount.
        cleanup_incomplete_jobs(index_db).await;
        if let Some((job_id, _)) = pending.row.get() {
            let result = call_index_db_writer(index_db, |reply| {
                IndexDbWriterMessage::FinalizeCancelledJob {
                    job_id: *job_id,
                    reply,
                }
            })
            .await;
            if let Err(err) = result {
                tracing::warn!(job_id, error = ?err, "failed to stamp a cancelled extraction job");
            }
        }
    }
}

/// Writes a job's item-failure audit rows and reports a truncated listing once.
async fn write_job_failures(
    index_db: &str,
    job_id: i64,
    records: Vec<JobItemFailureRecord>,
    dropped: i64,
) {
    if dropped > 0 {
        tracing::info!(
            job_id,
            recorded = records.len(),
            dropped,
            cap = MAX_RECORDED_JOB_FAILURES,
            "more items failed than the per-job failure audit lists individually; \
             the job's counts are still exact"
        );
    }
    if records.is_empty() {
        return;
    }
    let result = call_index_db_writer(index_db, |reply| IndexDbWriterMessage::RecordJobFailures {
        job_id,
        records: records.clone(),
        reply,
    })
    .await;
    if let Err(err) = result {
        // Advisory: losing this record must never fail the job.
        tracing::warn!(job_id, error = ?err, "failed to record this job's item failures");
    }
}

/// Writes the last record for a job, item failures first.
async fn write_final_job_log(
    index_db: &str,
    job_id: i64,
    counters: &Arc<Mutex<JobCounters>>,
    update: &DataLogUpdate,
) -> ApiResult<()> {
    let (failures, dropped) = {
        let mut guard = counters.lock().await;
        (
            std::mem::take(&mut guard.failures),
            std::mem::take(&mut guard.failures_dropped),
        )
    };
    write_job_failures(index_db, job_id, failures, dropped).await;
    call_index_db_writer(index_db, |reply| IndexDbWriterMessage::UpdateDataLog {
        job_id,
        update: update.clone(),
        reply,
    })
    .await
}

/// Keep only in-flight items, even for jobs with millions of rows. A task
/// panic or cancellation bypasses the counters. Remember the first one while
/// draining healthy siblings so their writes and counts are preserved.
#[derive(Default)]
struct ItemTasks {
    tasks: tokio::task::JoinSet<()>,
    failure: Option<ApiError>,
}

impl ItemTasks {
    fn spawn(&mut self, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.spawn(task);
        while let Some(result) = self.tasks.try_join_next() {
            self.note_result(result);
        }
    }

    fn note_result(&mut self, result: Result<(), tokio::task::JoinError>) {
        if let Err(err) = result
            && self.failure.is_none()
        {
            let cause = if err.is_panic() {
                "panicked"
            } else {
                "was cancelled"
            };
            self.failure = Some(ApiError::internal(format!(
                "An extraction item task {cause}. Check the server logs and rerun the job."
            )));
        }
    }

    async fn finish(&mut self) -> ApiResult<()> {
        while let Some(result) = self.tasks.join_next().await {
            self.note_result(result);
        }
        self.failure.take().map_or(Ok(()), Err)
    }
}

/// Writes the record of a job that stopped early, with the `failed` outcome.
async fn finalize_unfinished_job(
    index_db: &str,
    job_id: i64,
    counters: &Arc<Mutex<JobCounters>>,
    total_remaining: i64,
    reason: &str,
) {
    let update = {
        let guard = counters.lock().await;
        // Stopped before re-running its work query: the rest was never reached.
        guard.data_log_update(
            total_remaining.saturating_sub(guard.processed),
            false,
            OUTCOME_FAILED,
            Some(reason.to_string()),
        )
    };
    if let Err(err) = write_final_job_log(index_db, job_id, counters, &update).await {
        tracing::error!(job_id, error = ?err, "failed to record failed extraction job");
    }
}

async fn cleanup_incomplete_jobs(index_db: &str) {
    let result = call_index_db_writer(index_db, |reply| {
        IndexDbWriterMessage::RemoveIncompleteJobs { reply }
    })
    .await;
    if let Err(err) = result {
        tracing::error!(error = ?err, index_db, "failed to clean up incomplete extraction jobs");
    }
}
async fn run_extraction_job_inner(
    job: &crate::jobs::queue::Job,
    inference_id: &str,
    cleanup: &ExtractionCleanup,
) -> ApiResult<ExtractionOutcome> {
    let config_store = SystemConfigStore::from_env();
    let config = config_store.load(&job.index_db)?;
    // Only frame sampling reads `items.content_end_ms`, only with detection on.
    let detect_outros = config.scan_video && config.detect_outros;

    // The embedded resync no longer runs maintenance of its own, so its
    // changes are folded into this job's report.
    let mut summary = ChangeSummary::default();
    if is_resync_needed(&job.index_db, &job.user_data_db, &config).await? {
        let service = FileScanService::from_env(job.index_db.clone(), job.user_data_db.clone());
        let resync = service.run_folder_update().await?.summary;
        // Reported now: the resync's deletions must survive this job failing.
        crate::jobs::queue::record_owed_now(&job.index_db, resync);
        summary.or_with(resync);
    }

    let model = load_model_metadata(inference_id).await?;
    // Fail with a clear message instead of a CUDA error mid-load.
    if let Some(reason) = &model.unavailable_reason {
        return Err(ApiError::bad_request(format!(
            "Model {inference_id} is not available on this system: {reason}"
        )));
    }
    let defaults = resolve_job_defaults(&config, &model, job.batch_size, job.threshold);

    let context = job_inference_context();
    if context.pool.is_empty().await {
        return Err(ApiError::internal(
            "No inference endpoints enabled for batch jobs",
        ));
    }

    // Before the work query: a dependency that has appeared since the rows
    // were written must make its items selectable in *this* run.
    if let Err(err) = heal_blocked_errors(&job.index_db).await {
        tracing::warn!(error = ?err, "failed to re-probe blocked extraction failures");
    }
    // One read, once per job: the exact set of items that owe this setter a
    // ledger row, so a successful item pays a writer round-trip (and a
    // search-cache epoch bump) only when it is one of them. Read after the heal
    // above, so cleared `blocked` rows are already gone.
    let ledger_shas = {
        let mut conn = open_index_db_read_no_user_data(&job.index_db).await?;
        Arc::new(list_error_sha256s_for_setter(&mut conn, &model.setter_name).await?)
    };

    let mut query = build_job_pql(&config, &model)?;
    if let Some(root) = query.query.take() {
        let preprocessed = preprocess_query_async(
            root,
            &context.primary,
            context.embedding_cache_size,
            Some(&job.index_db),
        )
        .await?;
        query.query = preprocessed;
    }

    let compiled = compile_pql_select(query.clone())?;
    let compiled_count = compile_pql_count(query.clone())?;

    // Clean up incomplete jobs before counting: with ATOMIC_EXTRACTION_JOBS
    // the cleanup deletes their item_data, which frees items for
    // reprocessing and must be reflected in the count (mirrors Python).
    call_index_db_writer(&job.index_db, |reply| {
        IndexDbWriterMessage::RemoveIncompleteJobs { reply }
    })
    .await?;

    let mut count_conn = open_index_db_read(&job.index_db, &job.user_data_db).await?;
    let total_remaining =
        run_compiled_count(&mut count_conn, &compiled_count.sql, &compiled_count.params).await?;
    if total_remaining < 1 {
        tracing::info!(inference_id, "no items to process");
        // Nothing loaded, nothing written: the common cron no-op reports only
        // whatever the resync above changed.
        return Ok(ExtractionOutcome {
            summary,
            loaded_model: None,
            partial_reason: None,
        });
    }

    let db_uuid = crate::db::identity::current_index_db_uuid(&mut count_conn).await;
    drop(count_conn);
    // Same format as the writer's end_time updates, so the two compare.
    let scan_time = crate::db::extraction_write::current_iso_timestamp();
    let pending = cleanup.arm(&job.index_db);
    let job_id = call_index_db_writer(&job.index_db, |reply| IndexDbWriterMessage::AddDataLog {
        scan_time: scan_time.clone(),
        threshold: defaults.threshold,
        types: vec![model.output_type.clone()],
        setter: model.setter_name.clone(),
        batch_size: logged_batch_size(defaults.batch_size),
        reply,
    })
    .await?;

    if let Some(db_uuid) = db_uuid {
        let active = ActiveExtraction {
            index_db: job.index_db.clone(),
            db_uuid,
            job_id,
            start_time: scan_time,
        };
        if let Some(marker) = active.record() {
            let _ = pending.marker.set(marker);
        }
    }

    let counters = Arc::new(Mutex::new(JobCounters {
        total: total_remaining,
        ..JobCounters::default()
    }));
    let abort = Arc::new(JobAbort::default());
    // On abort the runner can now flush the item's buffered audit and stamp
    // this specific row, even though the job task itself has been dropped.
    let _ = pending.row.set((job_id, Arc::clone(&counters)));
    let items_result: ApiResult<i64> = async {
        // The setter row must exist before any output references it. Written
        // inside the block so a failure here is finalized like any other.
        let _ = call_index_db_writer(&job.index_db, |reply| IndexDbWriterMessage::UpsertSetter {
            setter_name: model.setter_name.clone(),
            reply,
        })
        .await?;
        let mut tries = [0; 2];
        let load_result = loop {
            let result = {
                // Bump the generation under the batch slot; older unloads abort.
                let _slot = lock_batch_slot().await;
                begin_batch_load();
                context
                    .pool
                    .load_model_all(
                        &model.setter_name,
                        CACHE_KEY,
                        CACHE_LRU_SIZE,
                        CACHE_TTL_SECS,
                        // No lazy prewarming: it would keep a worker warm.
                        Some(false),
                    )
                    .await
            };
            let Some(wait) =
                (result.as_ref().err()).and_then(|err| retry_wait(err, &mut tries, false))
            else {
                break result;
            };
            tracing::warn!(
                model = %model.setter_name,
                wait_secs = wait.as_secs(),
                "the model could not be loaded; trying again"
            );
            tokio::time::sleep(wait).await;
        };
        if let Err(err) = load_result {
            return Err(ApiError::internal(load_failure_reason(
                &err,
                context.primary.base_url(),
            )));
        }

        // Still images reserve bytes before reading. Other loaders can park
        // with their prepared data while waiting for the same byte budget.
        let loader_slots = Arc::new(Semaphore::new(context.loader_concurrency.max(1)));
        // Bounds unfinished loaded data of in-flight items (KiB permits). An
        // item larger than the whole budget clamps to capacity and runs alone.
        let budget_capacity = context.intermediate_budget_kib.max(1);
        let budget_slots = Arc::new(Semaphore::new(budget_capacity as usize));
        // Bounds work units in flight. Read after the model load, which
        // resolves each endpoint's transport; unknown reads as not multiplexed.
        let transport =
            InFlightTransport::from_multiplexed(context.pool.requests_are_multiplexed().await);
        let unit_slots = Arc::new(UnitBudget::new(in_flight_unit_ceiling(
            context.intermediate_budget_kib,
            context.loader_concurrency,
            crate::rlimit::soft_nofile_limit(),
            transport,
        )));
        let unit_capacity = request_unit_capacity(defaults.batch_size);
        let batch_cap = gpu_batch_cap(defaults.batch_size);
        // Only the dispatcher uses these handles while it is running.
        // On interruption the runner takes over after the future drops.
        let mut tasks = pending.items.lock().await;

        let (cursor_column, partition_column) = work_query_keys(&model);
        let chunk_sql = chunked_work_query_sql(&compiled.sql, cursor_column, WORK_CHUNK_ROWS);
        let mut cursor = i64::MIN;
        // Partition keys already dispatched. A GROUP BY representative row can
        // differ between chunks and some models never drop processed rows, so
        // this set keeps each work unit to one dispatch per job.
        let mut dispatched: std::collections::HashSet<i64> = std::collections::HashSet::new();
        let start_item = async |item: JobInputData| {
            let loader_permit = loader_slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| ApiError::internal("Extraction job semaphore closed"))?;
            let model = model.clone();
            let pool = context.pool.clone();
            let counters = Arc::clone(&counters);
            let index_db = job.index_db.clone();
            let threshold = defaults.threshold;
            let unit_slots = Arc::clone(&unit_slots);
            let budget_slots = Arc::clone(&budget_slots);
            let ledger_shas = Arc::clone(&ledger_shas);
            let abort = Arc::clone(&abort);
            Ok::<_, ApiError>(async move {
                // process_item records and logs its own failures by stage.
                let _ = process_item(
                    &index_db,
                    &model,
                    job_id,
                    item,
                    threshold,
                    &pool,
                    loader_permit,
                    &budget_slots,
                    budget_capacity,
                    &unit_slots,
                    unit_capacity,
                    batch_cap,
                    counters,
                    total_remaining,
                    &ledger_shas,
                    detect_outros,
                    &abort,
                )
                .await;
            })
        };
        // Items the worker died on in an earlier job run after all others.
        let deaths = {
            let mut conn = open_index_db_read_no_user_data(&job.index_db).await?;
            crate::db::worker_deaths::for_setter(&mut conn, &model.setter_name).await?
        };
        let mut held_back: Vec<(i64, JobInputData)> = Vec::new();
        loop {
            if abort.is_set() {
                break;
            }
            // One connection per fetch: no read snapshot blocks checkpoints.
            let rows = {
                let mut conn = open_index_db_read(&job.index_db, &job.user_data_db).await?;
                let mut query = sqlx::query(sqlx::AssertSqlSafe(chunk_sql.as_str()));
                query = bind_params(query, &compiled.params)?;
                query
                    .bind(cursor)
                    .fetch_all(&mut conn)
                    .await
                    .map_err(|err| {
                        tracing::error!(error = %err, "failed to fetch extraction rows");
                        ApiError::internal("Failed to execute extraction query")
                    })?
            };
            let fetched = rows.len();
            for row in &rows {
                if abort.is_set() {
                    break;
                }
                // Each row advances the cursor, skipped or unmappable ones too.
                cursor = row.try_get(cursor_column).map_err(map_row_err)?;
                let partition_key: i64 = row.try_get(partition_column).map_err(map_row_err)?;
                if !dispatched.insert(partition_key) {
                    continue;
                }
                let Some(item) = map_job_input(&job.index_db, &job.user_data_db, row).await? else {
                    continue;
                };
                if let Some(count) = deaths.get(&item.item_id)
                    && held_back.len() < MAX_HELD_BACK_ROWS
                {
                    held_back.push((*count, item));
                    continue;
                }
                let task = start_item(item).await?;
                tasks.spawn(task);
            }
            if fetched < WORK_CHUNK_ROWS {
                break;
            }
        }
        drop(dispatched);

        if !held_back.is_empty() && !abort.is_set() {
            tasks.finish().await?;
            tracing::info!(
                setter = %model.setter_name,
                rows = held_back.len(),
                "running the items an inference worker died on in an earlier job"
            );
            // Fewest deaths first. An item it happened to twice runs with no
            // other, so a healthy one gets its turn however many crash.
            held_back.sort_by_key(|(count, _)| *count);
            let mut survived: std::collections::HashSet<i64> =
                held_back.iter().map(|(_, i)| i.item_id).collect();
            for (count, item) in held_back {
                if count > 1 {
                    tasks.finish().await?;
                }
                if abort.is_set() {
                    break;
                }
                let task = start_item(item).await?;
                tasks.spawn(task);
            }
            tasks.finish().await?;
            if !abort.is_set() {
                let died = std::mem::take(&mut counters.lock().await.worker_deaths);
                survived.retain(|item_id| !died.contains(item_id));
                forget_worker_deaths(&job.index_db, &model, survived.into_iter().collect()).await;
            }
        }
        tasks.finish().await?;
        drop(tasks);

        let mut count_conn = open_index_db_read(&job.index_db, &job.user_data_db).await?;
        run_compiled_count(&mut count_conn, &compiled_count.sql, &compiled_count.params).await
    }
    .await;

    let remaining_after = match items_result {
        Ok(remaining) => remaining,
        Err(err) => {
            pending.stop_items().await;
            finalize_unfinished_job(
                &job.index_db,
                job_id,
                &counters,
                total_remaining,
                err.detail(),
            )
            .await;
            return Err(err);
        }
    };

    let (final_update, processed_data, partial_reason) = {
        let guard = counters.lock().await;
        let failure =
            classify_extraction_job_failure(guard.processed, guard.errors, guard.input_errors);
        let blocked: Vec<&'static str> = guard.blocked.iter().map(|b| b.as_str()).collect();
        if failure == JobFailure::InputMediaOnly {
            // No blocked-count clause here: the warn below already names the
            // blockers with their count, on both completion paths.
            tracing::warn!(
                items = guard.errors,
                setter = %model.setter_name,
                "{} items failed on input media; not an inference outage",
                guard.errors
            );
        }
        if !blocked.is_empty() {
            tracing::warn!(
                items = guard.blocked_errors,
                setter = %model.setter_name,
                blockers = ?blocked,
                "{} items are blocked on missing dependencies: {} — install them \
                 and restart the gateway",
                guard.blocked_errors,
                blocked.join(", ")
            );
        }
        let update = job_ending(&guard, failure, &abort, remaining_after);
        let partial_reason = if update.outcome == OUTCOME_PARTIAL {
            update.failure_reason.clone()
        } else {
            None
        };
        if let Some(reason) = &partial_reason {
            tracing::warn!(
                unsettled = unsettled_failures(guard.errors, guard.input_errors),
                attempted = guard.processed,
                requeued = guard.requeued_items,
                setter = %model.setter_name,
                "extraction job is partial: {reason}"
            );
        } else if guard.requeued_items > 0 {
            // Also reached by failed or aborted jobs: state the actual outcome.
            let summary = requeue_summary(
                guard.requeued_items,
                guard.errors,
                guard.processed,
                abort.reason(),
                failure,
            );
            if abort.is_set() || failure == JobFailure::Systemic {
                tracing::warn!(
                    requeued = guard.requeued_items,
                    failed = guard.errors,
                    attempted = guard.processed,
                    setter = %model.setter_name,
                    "{summary}"
                );
            } else {
                tracing::info!(
                    requeued = guard.requeued_items,
                    attempted = guard.processed,
                    setter = %model.setter_name,
                    "{summary}"
                );
            }
        }
        // The stored times are phase wall-clock (busy); aggregate worker time
        // only goes to the log, where work / busy reads as average parallelism.
        tracing::info!(
            data_load_busy_secs = guard.data_load_time.busy_secs(),
            data_load_work_secs = guard.data_load_time.work_secs(),
            inference_busy_secs = guard.inference_time.busy_secs(),
            inference_work_secs = guard.inference_time.work_secs(),
            "extraction job phase timing"
        );
        (update, guard.processed - guard.errors > 0, partial_reason)
    };
    if let Err(err) = write_final_job_log(&job.index_db, job_id, &counters, &final_update).await {
        finalize_unfinished_job(
            &job.index_db,
            job_id,
            &counters,
            total_remaining,
            err.detail(),
        )
        .await;
        return Err(err);
    }

    // No unload here: the job reports the model it loaded and the queue's
    // boundary decides, so a following job for the same setter reuses it
    // instead of reloading (design §B). Every path that loses the boundary's
    // unload still falls back to the inferio TTL sweep, as it always did.

    if final_update.outcome == OUTCOME_FAILED {
        return Err(ApiError::internal(
            final_update
                .failure_reason
                .unwrap_or_else(|| "Extraction failed".to_owned()),
        ));
    }
    summary.or_with(ChangeSummary {
        wrote_data: processed_data,
        deleted_data: false,
        // Only tag output touches `tags_items`; saves the boundary a read.
        tags_changed: processed_data && model.output_type == "tags",
    });
    Ok(ExtractionOutcome {
        summary,
        loaded_model: Some(model.setter_name.clone()),
        partial_reason,
    })
}

/// Blocked auto-heal (docs/failed-media-retry-design.md req 10): the ledger's
/// items waiting on a dependency become selectable again as soon as it
/// appears. Costs one indexed query on the normal path, where nothing is
/// blocked and nothing is probed.
async fn heal_blocked_errors(index_db: &str) -> ApiResult<()> {
    let waiting = {
        let mut conn = open_index_db_read_no_user_data(index_db).await?;
        list_distinct_blockers(&mut conn).await?
    };
    if waiting.is_empty() {
        return Ok(());
    }
    // Binding pdfium and spawning ffmpeg both block; the probes run off the
    // async runtime.
    let present = crate::heap::spawn_blocking(move || {
        waiting
            .into_iter()
            .filter(|blocker| crate::jobs::files::probe_blocker(*blocker))
            .collect::<Vec<_>>()
    })
    .await
    .map_err(|_| ApiError::internal("Blocker probe task failed"))?;
    heal_blocked(index_db, present).await.map(|_| ())
}

/// The write half, with the probe results handed in: probing real binaries is
/// what makes this untestable, and the clearing is what has to be right.
async fn heal_blocked(index_db: &str, present: Vec<Blocker>) -> ApiResult<u64> {
    if present.is_empty() {
        return Ok(0);
    }
    let cleared =
        call_index_db_writer(index_db, |reply| IndexDbWriterMessage::ClearBlockedErrors {
            blockers: present.clone(),
            reply,
        })
        .await?;
    tracing::info!(
        cleared,
        blockers = ?present.iter().map(|blocker| blocker.as_str()).collect::<Vec<_>>(),
        "dependencies are available again; cleared their blocked extraction failures"
    );
    Ok(cleared)
}

pub(crate) async fn run_data_deletion_job(
    job: crate::jobs::queue::Job,
) -> Result<ChangeSummary, String> {
    let inference_id = job
        .metadata
        .clone()
        .ok_or_else(|| "Inference ID required".to_string())?;
    let guard = continuous_scan::pause_for_job_guarded(&job.index_db)
        .await
        .map_err(|err| format!("{err:?}"))?;
    let result = run_data_deletion_job_inner(&job, &inference_id).await;
    guard.resume().await;
    result.map_err(|err| format!("{err:?}"))
}

async fn run_data_deletion_job_inner(
    job: &crate::jobs::queue::Job,
    inference_id: &str,
) -> ApiResult<ChangeSummary> {
    let mut conn = open_index_db_read(&job.index_db, &job.user_data_db).await?;
    let data_types = get_setter_data_types(&mut conn, inference_id).await?;
    drop(conn);

    let include_orphan_tags = data_types.iter().any(|entry| entry == "tags");
    let (deleted, orphan_tags_deleted) = call_index_db_writer(&job.index_db, |reply| {
        IndexDbWriterMessage::DeleteSetterData {
            setter_name: inference_id.to_string(),
            include_orphan_tags,
            reply,
        }
    })
    .await?;

    // Reported, not run: the queue's boundary hook owns maintenance now, and
    // its VACUUM is additionally gated on the actual free-page count.
    let deleted_data = deleted > 0 || orphan_tags_deleted > 0;
    Ok(ChangeSummary {
        wrote_data: false,
        deleted_data,
        // Deleting a tagger's data removes its `tags_items` rows outright, and
        // `include_orphan_tags` deletes the tags left with none.
        tags_changed: deleted_data,
    })
}

#[allow(clippy::too_many_arguments)]
async fn process_item(
    index_db: &str,
    model: &ModelMetadata,
    job_id: i64,
    item: JobInputData,
    threshold: Option<f64>,
    pool: &InferencePool,
    loader_permit: tokio::sync::OwnedSemaphorePermit,
    budget_slots: &Arc<Semaphore>,
    budget_capacity: u32,
    unit_slots: &Arc<UnitBudget>,
    unit_capacity: usize,
    batch_cap: Option<u32>,
    counters: Arc<Mutex<JobCounters>>,
    total_remaining: i64,
    ledger_shas: &std::collections::HashSet<String>,
    detect_outros: bool,
    abort: &JobAbort,
) -> ApiResult<()> {
    // A loader may have queued up just before the stop and obtained its
    // permit afterwards. Do not start expensive preparation in that case.
    if abort.is_set() {
        return Ok(());
    }
    let item_type = item.item_type.clone();
    let sha256 = item.sha256.clone();
    let path = item.path.clone();
    // A verdict on the item's own media: ledger row, log line, finalisation,
    // and the error only if recording failed. A recorded verdict returns `Ok`.
    let record_verdict = async |stage: &str,
                                sha256: &str,
                                path: &str,
                                item_type: &str,
                                segments: i64,
                                err: ApiError| {
        let (outcome, returned) =
            record_item_failure(index_db, model, job_id, stage, sha256, path, &counters, err).await;
        finalize_item(
            index_db,
            job_id,
            item_type,
            segments,
            outcome,
            counters.clone(),
            total_remaining,
        )
        .await;
        match returned {
            Some(err) => Err(err),
            // Logged and recorded: the item is done and the job continues.
            None => Ok(()),
        }
    };
    let mut budget = ItemBudget::new(budget_slots, budget_capacity, abort);
    let load_span = counters.lock().await.data_load_time.start();
    let prepare_result =
        input_handlers::prepare_item(index_db, model, item, detect_outros, &mut budget).await;
    drop(load_span);
    let prepared = match prepare_result {
        Ok(prepared) => prepared,
        Err(err) => {
            drop(budget);
            return record_verdict(
                crate::db::extraction_errors::STAGE_PREPARE,
                &sha256,
                &path,
                &item_type,
                0,
                err,
            )
            .await;
        }
    };

    if prepared.inputs.is_empty() {
        drop(budget);
        // Admission can finish after the job stopped. An interrupted read
        // must never turn into a successful empty result.
        if abort.is_set() {
            return Ok(());
        }
        let result =
            output_handlers::write_placeholder(index_db, model, job_id, &prepared.item).await;
        if result.is_ok() {
            clear_ledger_row(index_db, model, &prepared.item.sha256, ledger_shas).await;
        } else if let Err(err) = &result {
            if TRANSIENT_ITEM_FAILURES.admit_for(&format!("{STAGE_OUTPUT}: {}", err.detail())) {
                tracing::error!(path = %prepared.item.path, stage = STAGE_OUTPUT, error = %err.detail(), "extraction item failed");
            }
            note_job_failure(
                &counters,
                &model.setter_name,
                STAGE_OUTPUT,
                &prepared.item.sha256,
                false,
                err.detail().to_string(),
            )
            .await;
        }
        finalize_item(
            index_db,
            job_id,
            &prepared.item.item_type,
            0,
            if result.is_ok() {
                ItemOutcome::Processed
            } else {
                ItemOutcome::Failed
            },
            counters,
            total_remaining,
        )
        .await;
        return result.map(|_| ());
    }

    let mut inference_inputs = input_handlers::apply_threshold(prepared.inputs, threshold);
    // Keep the loader slot until the inputs are booked. Never acquire a
    // second charge for a still that already holds its reservation.
    let _budget_permits = budget.finish(&mut inference_inputs).await?;
    drop(loader_permit);

    let input_count = inference_inputs.len();
    let segments = input_count as i64;
    // The model is unavailable for a stated window; nothing was attempted.
    if abort.is_set() {
        return Ok(());
    }
    let mut requeued = false;
    let mut worker_died = false;
    let inference_result = run_item_inference(
        &model.setter_name,
        pool,
        unit_slots,
        unit_capacity,
        batch_cap,
        &inference_inputs,
        &counters,
        abort,
        &mut requeued,
        &mut worker_died,
    )
    .await;
    if worker_died
        && !matches!(inference_result, Ok(Some(_)))
        && (counters.lock().await.worker_deaths).insert(prepared.item.item_id)
    {
        note_worker_death(index_db, model, prepared.item.item_id).await;
    }
    // The last retry is over. Still-image permits follow any remaining
    // transport clones, independently of the database writer.
    drop(inference_inputs);

    // A transient failure: no ledger row, the item stays selectable next run.
    let note_transient = async |stage: &str, error: String, detail: String| {
        if TRANSIENT_ITEM_FAILURES.admit_for(&format!("{stage}: {error}")) {
            tracing::error!(
                path = %prepared.item.path,
                sha256 = %prepared.item.sha256,
                stage,
                error_class = "transient",
                error = %error,
                "extraction item failed"
            );
        }
        note_job_failure(
            &counters,
            &model.setter_name,
            stage,
            &prepared.item.sha256,
            requeued,
            detail,
        )
        .await;
    };
    // Only a typed worker verdict may call a payload bad; the rest is retried.
    let fail_inference = async |error: String, detail: String| -> ApiError {
        note_transient(
            crate::db::extraction_errors::STAGE_INFERENCE,
            error.clone(),
            detail,
        )
        .await;
        finalize_item(
            index_db,
            job_id,
            &prepared.item.item_type,
            segments,
            ItemOutcome::Failed,
            counters.clone(),
            total_remaining,
        )
        .await;
        ApiError::internal(format!("Inference failed: {error}"))
    };

    let inference = match inference_result {
        Ok(Some(inference)) => inference,
        // The job stopped before this item was tried: nothing counted.
        Ok(None) => return Ok(()),
        Err(err) => {
            // Too large to send even alone: a `resource` limit of this host.
            if let Some(verdict) = oversize_input_verdict(&err) {
                return record_verdict(
                    crate::db::extraction_errors::STAGE_INFERENCE,
                    &prepared.item.sha256,
                    &prepared.item.path,
                    &prepared.item.item_type,
                    segments,
                    verdict,
                )
                .await;
            }
            let detail = inference_job_error(&err);
            return Err(fail_inference(detail.clone(), detail).await);
        }
    };

    let survivors = surviving_input_indices(input_count, &inference.slot_errors);

    let outputs = match classify_slot_errors(
        input_count,
        &inference.slot_errors,
        targets_text_entity(model),
    ) {
        SlotVerdict::Proceed => {
            for error in &inference.slot_errors {
                // Partial: this log line is the dropped unit's only record.
                tracing::warn!(
                    path = %prepared.item.path,
                    sha256 = %prepared.item.sha256,
                    stage = crate::db::extraction_errors::STAGE_INFERENCE,
                    error_class = error.class.as_str(),
                    input = error.index,
                    inputs_total = input_count,
                    error = %error.message,
                    "inference rejected one of the item's inputs; keeping the rest"
                );
            }
            inference.outputs
        }
        SlotVerdict::Transient(detail) => {
            return Err(fail_inference(detail, "The inference worker could not process this item. Check the worker logs and rerun the job.".to_owned()).await);
        }
        SlotVerdict::InputMedia(detail) => {
            // The worker — the component that actually decoded the bytes —
            // rejected every one of this item's inputs. That is a verdict on
            // the media, recorded at the inference stage with the confirmed
            // threshold (a decode of bytes the worker already had in hand).
            return record_verdict(
                crate::db::extraction_errors::STAGE_INFERENCE,
                &prepared.item.sha256,
                &prepared.item.path,
                &prepared.item.item_type,
                segments,
                ApiError::input(detail),
            )
            .await;
        }
    };

    let result = output_handlers::handle_outputs(
        index_db,
        model,
        job_id,
        prepared.item.clone(),
        outputs,
        survivors.as_deref(),
    )
    .await;
    if let Err(err) = &result {
        // Storing the output is the gateway's own DB work: never a verdict on
        // the media, so it is counted and retried like any other transient.
        note_transient(
            STAGE_OUTPUT,
            err.detail().to_string(),
            err.detail().to_string(),
        )
        .await;
    }
    if result.is_ok() {
        clear_ledger_row(index_db, model, &prepared.item.sha256, ledger_shas).await;
    }
    finalize_item(
        index_db,
        job_id,
        &prepared.item.item_type,
        segments,
        if result.is_ok() {
            ItemOutcome::Processed
        } else {
            ItemOutcome::Failed
        },
        counters,
        total_remaining,
    )
    .await;
    result.map(|_| ())
}

/// The verdict on an item whose inference produced typed per-slot errors.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SlotVerdict {
    /// No errors, or some inputs succeeded: use the outputs that came back.
    Proceed,
    /// Every input failed, but not all of them on the class that settles a
    /// verdict about the media: counted, retried, never persisted.
    Transient(String),
    /// Every input failed with the worker's `input` class: a verdict on the
    /// item's media, which owes a ledger row.
    InputMedia(String),
}

/// Maps an item's typed slot errors onto the ledger taxonomy. Class before
/// arity: any non-`input` slot makes the item transient, all-`input` partials
/// proceed, and a text-entity model never persists a worker verdict.
fn classify_slot_errors(
    total_inputs: usize,
    errors: &[PredictSlotError],
    text_entity: bool,
) -> SlotVerdict {
    if errors.is_empty() {
        return SlotVerdict::Proceed;
    }
    let detail = summarize_slot_errors(total_inputs, errors);
    if !errors
        .iter()
        .all(|error| error.class == SlotErrorClass::Input)
    {
        return SlotVerdict::Transient(detail);
    }
    if errors.len() < total_inputs {
        return SlotVerdict::Proceed;
    }
    if text_entity {
        return SlotVerdict::Transient(format!(
            "{detail} (text-entity model: a per-segment verdict is not \
             recorded against the item)"
        ));
    }
    SlotVerdict::InputMedia(detail)
}

/// The original input positions of the outputs a partial response carries, in
/// output order. The wire protocol drops erroring slots, and `item_data.idx`
/// stores the input's position, so outputs must be mapped through this.
/// `None` = no slots errored (the identity map).
fn surviving_input_indices(total_inputs: usize, errors: &[PredictSlotError]) -> Option<Vec<usize>> {
    if errors.is_empty() {
        return None;
    }
    let failed: std::collections::HashSet<usize> = errors.iter().map(|error| error.index).collect();
    Some(
        (0..total_inputs)
            .filter(|index| !failed.contains(index))
            .collect(),
    )
}

/// A one-line rendering of an item's slot errors for the log and the ledger's
/// audit text: one message plus a count. With mixed classes the non-`input`
/// one leads, since it decided the verdict.
fn summarize_slot_errors(total_inputs: usize, errors: &[PredictSlotError]) -> String {
    let Some(first) = errors.first() else {
        return "inference reported no outputs".to_string();
    };
    let lead = errors
        .iter()
        .find(|error| error.class != SlotErrorClass::Input)
        .unwrap_or(first);
    let scope = if errors.len() == 1 && total_inputs <= 1 {
        "the input".to_string()
    } else if errors.len() >= total_inputs {
        format!("all {} inputs", errors.len())
    } else {
        format!("{} of {} inputs", errors.len(), total_inputs)
    };
    format!(
        "worker rejected {scope} ({}): {}",
        lead.class.as_str(),
        lead.message
    )
}

/// Whether the model's work unit is an extracted text segment rather than the
/// item's own media — the same `target_entities` discriminator `build_job_pql`
/// turns into [`EntityType::Text`].
fn targets_text_entity(model: &ModelMetadata) -> bool {
    matches!(model.target_entities.as_slice(), [entity] if entity == "text")
}

/// Logs an item failure and, when its class is one the ledger stores, records
/// it against `stage`. Returns the outcome to count and the error the item
/// task should return, if any. A failed ledger write counts as systemic, so a
/// DB outage never soft-completes a job as "all corrupt media".
#[allow(clippy::too_many_arguments)]
async fn record_item_failure(
    index_db: &str,
    model: &ModelMetadata,
    job_id: i64,
    stage: &str,
    sha256: &str,
    path: &str,
    counters: &Arc<Mutex<JobCounters>>,
    err: ApiError,
) -> (ItemOutcome, Option<ApiError>) {
    let class = err.persisted_class();
    tracing::error!(
        path,
        sha256,
        stage,
        error_class = class.unwrap_or("transient"),
        blocker = err.blocker().map(Blocker::as_str).unwrap_or("none"),
        skip_after = err.skip_after(),
        error = %err.detail(),
        "extraction item failed"
    );
    if class.is_none() {
        // Transient: no ledger row, only the per-job audit.
        note_job_failure(
            counters,
            &model.setter_name,
            stage,
            sha256,
            false,
            err.detail().to_string(),
        )
        .await;
        return (ItemOutcome::Failed, Some(err));
    }

    let record = failure_record(model, job_id, stage, sha256, &err);
    match call_index_db_writer(index_db, |reply| {
        IndexDbWriterMessage::UpsertExtractionError {
            record: record.clone(),
            reply,
        }
    })
    .await
    {
        Ok(()) => (
            ItemOutcome::InputFailed {
                blocker: err.blocker(),
            },
            None,
        ),
        Err(write_err) => {
            tracing::error!(
                path,
                sha256,
                error = ?write_err,
                "failed to record an extraction failure; counting it as systemic"
            );
            note_job_failure(
                counters,
                &model.setter_name,
                stage,
                sha256,
                false,
                write_err.detail().to_string(),
            )
            .await;
            (ItemOutcome::Failed, Some(write_err))
        }
    }
}

/// The ledger row a classified failure owes. Split out so the job path and
/// its tests build the same record.
fn failure_record(
    model: &ModelMetadata,
    job_id: i64,
    stage: &str,
    sha256: &str,
    err: &ApiError,
) -> ExtractionErrorRecord {
    ExtractionErrorRecord {
        item_sha256: sha256.to_string(),
        setter_name: model.setter_name.clone(),
        stage: stage.to_string(),
        kind: err.kind(),
        error: err.detail().to_string(),
        skip_after: err.skip_after(),
        // Always the real job: `attempts` dedups on it, and a job-less write
        // would stop counting across consecutive runs.
        job_id: Some(job_id),
    }
}

/// Success path: an item this setter can now process owes no ledger row —
/// any row, not just an active one. Active rows never reach here, so this
/// clears sub-threshold rows a transient blip left, which a second blip would
/// otherwise confirm. Only items in the set read at job start pay for it.
async fn clear_ledger_row(
    index_db: &str,
    model: &ModelMetadata,
    sha256: &str,
    ledger_shas: &std::collections::HashSet<String>,
) {
    if !ledger_shas.contains(sha256) {
        return;
    }
    let result = call_index_db_writer(index_db, |reply| {
        IndexDbWriterMessage::DeleteExtractionError {
            item_sha256: sha256.to_string(),
            setter_name: model.setter_name.clone(),
            reply,
        }
    })
    .await;
    if let Err(err) = result {
        tracing::warn!(
            sha256,
            setter = %model.setter_name,
            error = ?err,
            "failed to clear an extraction failure after a successful item"
        );
    }
}

/// Sends the item to the end of the next job for this model. Losing the note
/// costs only that order.
async fn note_worker_death(index_db: &str, model: &ModelMetadata, item_id: i64) {
    let result = call_index_db_writer(index_db, |reply| IndexDbWriterMessage::NoteWorkerDeath {
        item_id,
        setter_name: model.setter_name.clone(),
        reply,
    })
    .await;
    if let Err(err) = result {
        tracing::warn!(
            item_id,
            setter = %model.setter_name,
            error = ?err,
            "failed to record that the inference worker died on an item"
        );
    }
}

async fn forget_worker_deaths(index_db: &str, model: &ModelMetadata, item_ids: Vec<i64>) {
    if item_ids.is_empty() {
        return;
    }
    let result = call_index_db_writer(index_db, |reply| IndexDbWriterMessage::ForgetWorkerDeaths {
        item_ids: item_ids.clone(),
        setter_name: model.setter_name.clone(),
        reply,
    })
    .await;
    if let Err(err) = result {
        tracing::warn!(
            setter = %model.setter_name,
            error = ?err,
            "failed to forget the items the inference worker has survived"
        );
    }
}

/// One item's claim on the job's byte budget. All loaders take a loader
/// slot first, and no loader can wait for more bytes while holding a claim.
struct ItemBudget<'a> {
    slots: &'a Arc<Semaphore>,
    capacity: u32,
    abort: &'a JobAbort,
    still: Option<OwnedSemaphorePermit>,
}

impl<'a> ItemBudget<'a> {
    fn new(slots: &'a Arc<Semaphore>, capacity: u32, abort: &'a JobAbort) -> Self {
        Self {
            slots,
            capacity,
            abort,
            still: None,
        }
    }

    async fn acquire(&self, kib: u32) -> ApiResult<OwnedSemaphorePermit> {
        Arc::clone(self.slots)
            .acquire_many_owned(kib.min(self.capacity))
            .await
            .map_err(|_| ApiError::internal("Extraction budget semaphore closed"))
    }

    async fn finish(
        mut self,
        inputs: &mut [InferenceInput],
    ) -> ApiResult<Option<OwnedSemaphorePermit>> {
        let wanted = input_memory_kib(inputs).min(self.capacity);
        if wanted == 0 {
            return Ok(None);
        }
        let Some(mut permit) = self.still.take() else {
            return self.acquire(wanted).await.map(Some);
        };
        // Slicing owned the entire budget. Give any excess back now that
        // the source, raster and encoding scratch have gone.
        let excess = permit
            .num_permits()
            .checked_sub(wanted as usize)
            .ok_or_else(|| ApiError::internal("Still image exceeded its reservation"))?;
        if excess > 0 {
            drop(permit.split(excess));
        }
        // A cancelled predict can leave a body chunk in the transport.
        // Share one charge across all slices, retries and body clones.
        let permit = Arc::new(permit);
        for input in inputs {
            if let Some(InferenceFile::Bytes(bytes)) = &mut input.file {
                *bytes = axum::body::Bytes::from_owner(ChargedImage {
                    bytes: std::mem::take(bytes),
                    _permit: Arc::clone(&permit),
                });
            }
        }
        Ok(None)
    }
}

struct ChargedImage {
    bytes: axum::body::Bytes,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for ChargedImage {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// In-memory footprint of an item's prepared inputs, in KiB (rounded up).
/// Only counts buffers actually held in memory: path-based inputs are read
/// transiently at request time, which the work-unit cap already bounds.
fn input_memory_kib(inputs: &[InferenceInput]) -> u32 {
    let bytes: usize = inputs
        .iter()
        .map(|input| match &input.file {
            Some(InferenceFile::Bytes(buffer)) => buffer.len(),
            _ => 0,
        })
        .sum();
    u32::try_from(bytes.div_ceil(1024)).unwrap_or(u32::MAX)
}

/// What one item's inference produced: the outputs of the work units that
/// succeeded, plus the worker's typed verdicts on the ones that did not (in
/// input order, indices relative to the item's full input list).
struct ItemInference {
    outputs: PredictOutput,
    slot_errors: Vec<PredictSlotError>,
}

/// One item's inference. Failures that are not about the item are handled
/// first: a failed load and a silent server are waited out ([`retry_wait`]),
/// work left undone (per `InferenceFailure::warrants_resubmission`) is
/// re-submitted once, one input per batch if a worker died holding it, and a
/// longer cooldown aborts the job. An item the worker died holding then
/// fails with that death; any other was not tried (`Ok(None)`).
/// See docs/failed-media-retry-design.md, "The other half: failures with no
/// verdict".
#[allow(clippy::too_many_arguments)]
async fn run_item_inference(
    setter_name: &str,
    pool: &InferencePool,
    unit_slots: &Arc<UnitBudget>,
    unit_capacity: usize,
    batch_cap: Option<u32>,
    inputs: &[InferenceInput],
    counters: &Arc<Mutex<JobCounters>>,
    abort: &JobAbort,
    // Set when the item was re-submitted, for the failure audit.
    requeued_out: &mut bool,
    // Set when the worker died holding the item.
    worker_died_out: &mut bool,
) -> anyhow::Result<Option<ItemInference>> {
    let mut batch_cap = batch_cap;
    let mut requeued = false;
    let mut death: Option<anyhow::Error> = None;
    let mut tries = [0; 2];
    loop {
        if abort.is_set() {
            return death.map_or(Ok(None), Err);
        }
        let err = match run_chunked_inference(
            setter_name,
            pool,
            unit_slots,
            unit_capacity,
            batch_cap,
            inputs,
            counters,
            abort,
        )
        .await
        {
            Ok(inference) => return Ok(Some(inference)),
            Err(err) if err.is::<StoppedBeforeSend>() => {
                return death.map_or(Ok(None), Err);
            }
            Err(err) => err,
        };
        if let Some(wait) = retry_wait(&err, &mut tries, true) {
            tokio::time::sleep(wait).await;
            continue;
        }
        if err.is::<crate::inferio_client::PeerFrozen>() {
            abort.freeze();
            return Err(err);
        }
        let died = inference_failure(&err).is_some_and(|failure| failure.is_worker_death());
        *worker_died_out |= died;
        match classify_item_failure(&err, requeued) {
            InferenceRecovery::Fail => return Err(err),
            InferenceRecovery::Abort(reason) => {
                abort.set(reason);
                return death.map_or(Ok(None), Err);
            }
            InferenceRecovery::Requeue if abort.is_set() => return Err(err),
            InferenceRecovery::Requeue => {
                requeued = true;
                *requeued_out = true;
                counters.lock().await.requeued_items += 1;
                let failure = inference_failure(&err);
                if died {
                    // One input of the batch may have caused it. Batched
                    // together again they would all fail with it.
                    batch_cap = Some(ISOLATION_MAX_BATCH);
                }
                let kind = failure
                    .and_then(|failure| failure.kind.as_deref())
                    .unwrap_or("?");
                let phase = failure
                    .and_then(|failure| failure.transport_phase())
                    .map_or("", |phase| phase.as_str());
                if REQUEUES.admit_for(&format!("{setter_name} {kind}/{phase}")) {
                    tracing::warn!(
                        setter = setter_name,
                        units = inputs.len(),
                        kind,
                        phase,
                        error = %err,
                        "this item's predict left its work undone — the worker died \
                         holding it, its body never arrived, the server had no room \
                         to read it, or its transport failed before the answer \
                         reached this end; re-queueing its work once instead of \
                         recording it as an error"
                    );
                }
                if died {
                    death = Some(err);
                }
            }
        }
    }
}

/// How often an item, or the job's first load, is sent when the model does
/// not load, and the longest pause in seconds that is waited out in between.
/// Longer ones follow repeated crashes.
const LOAD_TRIES: (u32, u64) = (4, 30);

/// The same when a model that loaded for this job finds no memory any more:
/// about two and a half minutes for another program to give it back.
const MEMORY_TRIES: (u32, u64) = (7, 64);

/// How often it is sent while the server is silent, 10 s apart.
const SILENT_TRIES: u32 = 10;

/// A second of a pause; tests do not wait that long.
const PAUSE_SECOND: Duration = Duration::from_millis(if cfg!(test) { 20 } else { 1000 });

/// How long to wait before the next try: after a failed load the pause the
/// server asks for, and longer each time. `None` for every other failure.
/// `tries` counts the times without an answer and the failed loads so far,
/// `loaded` says that the model has loaded for this job.
fn retry_wait(err: &anyhow::Error, tries: &mut [u32; 2], loaded: bool) -> Option<Duration> {
    let [silent, loads] = tries;
    if err.is::<crate::inferio_client::PeerFrozen>() {
        *silent += 1;
        return (*silent < SILENT_TRIES).then(|| PAUSE_SECOND * 10);
    }
    let failure = inference_failure(err)?;
    let pause = if failure.is_load_cooldown() {
        failure.retry_after_secs?
    } else if failure.is_failed_load() {
        0
    } else {
        return None;
    };
    let no_memory = loaded && failure.message.contains("out of memory");
    let (most, longest) = if no_memory { MEMORY_TRIES } else { LOAD_TRIES };
    *loads += 1;
    (*loads < most && pause <= longest).then(|| PAUSE_SECOND * (pause.max(1 << *loads) as u32 + 1))
}

/// What a failed predict means for the item and the job.
#[derive(Debug, Clone, PartialEq, Eq)]
enum InferenceRecovery {
    /// Re-submit this item's work, once.
    Requeue,
    /// Stop the whole job with this reason (load-failure cooldown).
    Abort(String),
    /// The item failed; the caller classifies it.
    Fail,
}

/// One whole-item re-submission per job. Each attempt can span multiple
/// chunks and transport retries. Untyped failures earn nothing.
fn classify_item_failure(err: &anyhow::Error, already_requeued: bool) -> InferenceRecovery {
    let Some(failure) = inference_failure(err) else {
        return InferenceRecovery::Fail;
    };
    if failure.is_load_cooldown() {
        return InferenceRecovery::Abort(cooldown_reason(failure));
    }
    if failure.warrants_resubmission() && !already_requeued {
        return InferenceRecovery::Requeue;
    }
    InferenceRecovery::Fail
}

/// The one-line summary of a job that re-queued items, matching its outcome.
fn requeue_summary(
    requeued: i64,
    errors: i64,
    processed: i64,
    abort_reason: Option<&str>,
    failure: JobFailure,
) -> String {
    let head =
        format!("{requeued} items were re-queued after a prediction failed to return a result");
    match (abort_reason, failure) {
        (Some(reason), _) => format!("{head}; the job was then aborted: {reason}"),
        (None, JobFailure::Systemic) => format!(
            "{head}; every one of the {processed} attempted items failed anyway \
             ({errors} failures)"
        ),
        (None, _) => format!("{head} and then completed"),
    }
}

/// A failed model load's `failure_reason`: the cooldown text, the upstream
/// failure's message, or `{err:#}`.
fn load_failure_reason(err: &anyhow::Error, base_url: &str) -> String {
    if let Some(failure) = inference_failure(err)
        && failure.is_load_cooldown()
    {
        return cooldown_reason(failure);
    }
    if let Some(message) = crate::inference_errors::upstream_message(err, base_url) {
        return format!("Failed to load model: {message}");
    }
    format!("Failed to load model: {err:#}")
}

/// The abort reason for a load-failure cooldown: model, retry time and cause.
fn cooldown_reason(failure: &crate::inferio_client::InferenceFailure) -> String {
    let model = failure.model.as_deref().unwrap_or("the model");
    let mut reason = format!("Inference is unavailable: {model} is in a load-failure cooldown");
    if let Some(failures) = failure.failures {
        reason.push_str(&format!(" after {failures} consecutive failures"));
    }
    if let Some(retry_at) = &failure.retry_at {
        reason.push_str(&format!("; retry at {retry_at}"));
    } else if let Some(secs) = failure.retry_after_secs {
        reason.push_str(&format!("; retry in {secs}s"));
    }
    if let Some(last_error) = &failure.last_error {
        reason.push_str(&format!("; last error: {last_error}"));
    }
    reason
}

/// Runs inference over one item's work units in chunks of at most
/// `unit_capacity`, holding one unit permit per work unit for the duration of
/// each request and concatenating the outputs in order. `batch_cap` is the
/// user's cap, forwarded untouched (`None` = auto).
///
/// Extraction never puts two items in one predict. A failed multi-unit chunk
/// re-submits its units one at a time, once, each with [`ISOLATION_MAX_BATCH`];
/// a unit that fails alone fails the whole item transiently. See
/// docs/failed-media-retry-design.md, "Batch isolation and the worker
/// protocol (parity, req 1)".
#[allow(clippy::too_many_arguments)]
async fn run_chunked_inference(
    setter_name: &str,
    pool: &InferencePool,
    unit_slots: &Arc<UnitBudget>,
    unit_capacity: usize,
    batch_cap: Option<u32>,
    inputs: &[InferenceInput],
    counters: &Arc<Mutex<JobCounters>>,
    abort: &JobAbort,
) -> anyhow::Result<ItemInference> {
    let mut merged: Option<PredictOutput> = None;
    let mut slot_errors: Vec<PredictSlotError> = Vec::new();
    let mut base = 0usize;
    // A chunk refused as too large is replaced in place by its two halves.
    let mut pending: std::collections::VecDeque<&[InferenceInput]> = chunk_inputs(
        inputs,
        unit_capacity.max(1),
        crate::inferio::dispatch::max_window_bytes(),
    )
    .into();
    while let Some(chunk) = pending.pop_front() {
        let response = match predict_units(
            setter_name,
            pool,
            unit_slots,
            batch_cap,
            counters,
            chunk,
            abort,
        )
        .await
        {
            Ok(response) => response,
            Err(err) if is_protocol_violation(&err) || err.is::<StoppedBeforeSend>() => {
                return Err(err);
            }
            // Refused as too large: halve and resend.
            Err(err) if is_request_too_large(&err) => {
                if chunk.len() == 1 {
                    let reason = oversize_reason(&err, &chunk[0]);
                    return Err(err.context(OversizeInput(reason)));
                }
                let (left, right) = chunk.split_at(chunk.len() / 2);
                tracing::warn!(
                    setter = setter_name,
                    inputs = chunk.len(),
                    bytes = chunk.iter().map(input_wire_bytes).sum::<usize>(),
                    "inference request refused as too large; splitting this chunk in two"
                );
                pending.push_front(right);
                pending.push_front(left);
                continue;
            }
            // Not about any single unit; handled in `run_item_inference`.
            Err(err) if is_unit_agnostic_failure(&err) => return Err(err),
            Err(err) if chunk.len() > 1 => {
                tracing::warn!(
                    setter = setter_name,
                    inputs = chunk.len(),
                    "inference batch failed; retrying this item's inputs one at a time: {err:#}"
                );
                // One isolation pass only: the retry itself is never isolated
                // again, so the worst case is 2x the requests for this chunk.
                isolate_inputs(chunk, |single, max_batch| async move {
                    predict_units(
                        setter_name,
                        pool,
                        unit_slots,
                        Some(max_batch),
                        counters,
                        &single,
                        abort,
                    )
                    .await
                })
                .await
                .with_context(|| {
                    format!("batch failed and isolation did not recover it: {err:#}")
                })?
            }
            Err(err) => return Err(err),
        };
        for mut error in response.errors {
            error.index += base;
            slot_errors.push(error);
        }
        let outputs = response.outputs;
        // A chunk whose every slot errored contributes no outputs at all;
        // merging it would be a spurious Json/Binary type clash.
        if !outputs.is_empty() {
            merged = Some(match merged {
                None => outputs,
                Some(previous) => merge_outputs(previous, outputs)?,
            });
        }
        base += chunk.len();
    }
    let outputs = match merged {
        Some(outputs) => outputs,
        // Every unit errored: the outputs are empty by construction, and the
        // caller classifies the slot errors instead of writing anything.
        None if !slot_errors.is_empty() => PredictOutput::Json(Vec::new()),
        None => return Err(anyhow::anyhow!("no inference outputs produced")),
    };
    Ok(ItemInference {
        outputs,
        slot_errors,
    })
}

#[derive(Debug)]
struct StoppedBeforeSend;

impl std::fmt::Display for StoppedBeforeSend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The job stopped before sending this request")
    }
}

impl std::error::Error for StoppedBeforeSend {}

/// One predict request for a slice of an item's work units, holding one unit
/// permit per unit for its duration and timing it into the job's inference
/// phase. `max_batch` is the user's cap (`None` = auto), or
/// [`ISOLATION_MAX_BATCH`] on the isolation retry.
async fn predict_units(
    setter_name: &str,
    pool: &InferencePool,
    unit_slots: &Arc<UnitBudget>,
    max_batch: Option<u32>,
    counters: &Arc<Mutex<JobCounters>>,
    inputs: &[InferenceInput],
    abort: &JobAbort,
) -> anyhow::Result<PredictResponse> {
    let permits = unit_slots.acquire(inputs.len() as u32).await?;
    if abort.is_set() {
        unit_slots.release(permits);
        return Err(StoppedBeforeSend.into());
    }
    let (inference_span, remaining) = {
        let counters = counters.lock().await;
        // Include this item. Once the live query outgrows the initial count,
        // the job no longer knows how many items remain: 0. It is never left
        // out, or the request would pass for a search.
        let remaining = (counters.total - counters.processed).max(0) as u64;
        (counters.inference_time.start(), Some(remaining))
    };
    let response = pool
        .predict(
            setter_name,
            CACHE_KEY,
            CACHE_LRU_SIZE,
            CACHE_TTL_SECS,
            max_batch,
            // Batch jobs opt out of lazy prewarming (design doc §8).
            Some(false),
            remaining,
            inputs,
        )
        .await;
    drop(inference_span);
    // Release before resizing, so a pending shrink can retire these permits.
    unit_slots.release(permits);
    match &response {
        Ok(response) => unit_slots.observe(response.desired_in_flight_items),
        Err(_) => unit_slots.settle(),
    }
    response
}

/// Wire size of one input: file bytes plus JSON. Path inputs count 0 here;
/// the frame-budget check sizes them before the request.
fn input_wire_bytes(input: &InferenceInput) -> usize {
    let file = match &input.file {
        Some(InferenceFile::Bytes(bytes)) => bytes.len(),
        _ => 0,
    };
    file.saturating_add(input.data.to_string().len())
}

/// Cut `inputs` into requests of at most `unit_capacity` units and
/// `byte_budget` bytes. An input over the byte budget alone goes alone.
fn chunk_inputs(
    inputs: &[InferenceInput],
    unit_capacity: usize,
    byte_budget: usize,
) -> Vec<&[InferenceInput]> {
    let mut chunks = Vec::new();
    let mut start = 0usize;
    let mut bytes = 0usize;
    for (index, input) in inputs.iter().enumerate() {
        let cost = input_wire_bytes(input);
        let full = index - start == unit_capacity
            || (index > start && bytes.saturating_add(cost) > byte_budget);
        if full {
            chunks.push(&inputs[start..index]);
            start = index;
            bytes = 0;
        }
        bytes = bytes.saturating_add(cost);
    }
    if start < inputs.len() {
        chunks.push(&inputs[start..]);
    }
    chunks
}

/// Whether the request was refused as too large: the server's typed limit, or
/// any other 413, such as a reverse proxy's body limit in front of it.
fn is_request_too_large(err: &anyhow::Error) -> bool {
    inference_failure(err)
        .is_some_and(|failure| failure.status == reqwest::StatusCode::PAYLOAD_TOO_LARGE.as_u16())
}

/// Why one input was refused alone, naming whose limit refused it.
fn oversize_reason(err: &anyhow::Error, input: &InferenceInput) -> String {
    let mib = input_wire_bytes(input) as f64 / (1024.0 * 1024.0);
    if inference_failure(err).is_some_and(|failure| failure.is_request_too_large()) {
        format!(
            "a single inference input (~{mib:.1} MiB) is larger than the inference \
             server's per-request body limit"
        )
    } else {
        format!(
            "a single inference input (~{mib:.1} MiB) was refused as too large (413) \
             before reaching the inference server, most likely by a reverse proxy's \
             request body limit (nginx: client_max_body_size, 1 MiB by default); \
             raise that limit above the input's size"
        )
    }
}

/// An input the transport cannot carry even alone.
#[derive(Debug)]
struct OversizeInput(String);

impl std::fmt::Display for OversizeInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for OversizeInput {}

/// Only the server's typed hard limit is a resource verdict. A proxy can
/// change its limit without any local configuration change or retry directive.
fn oversize_input_verdict(err: &anyhow::Error) -> Option<ApiError> {
    if !inference_failure(err).is_some_and(|failure| failure.is_request_too_large()) {
        return None;
    }
    err.downcast_ref::<OversizeInput>()
        .map(|oversize| ApiError::resource(oversize.to_string()))
}

/// Never store arbitrary upstream bodies, request URLs or transport source
/// chains in the per-item audit. These diagnostics are local explanations.
fn inference_job_error(err: &anyhow::Error) -> String {
    if let Some(oversize) = err.downcast_ref::<OversizeInput>() {
        return oversize.to_string();
    }
    if err.is::<crate::inferio_client::PeerFrozen>() {
        return "The inference server did not answer its health checks. Check the server and whether a proxy queued the checks behind predictions.".to_owned();
    }
    let Some(failure) = inference_failure(err) else {
        return "The inference result could not be processed. Check the server logs.".to_owned();
    };
    if matches!(failure.status, 403 | 429) || failure.is_gateway_timeout() {
        // These are mapped to fixed local messages by InferenceFailure::parse.
        return format!(
            "Inference refused ({}). {}",
            failure.status, failure.message
        );
    }
    if let Some(transport) = failure.transport {
        return format!(
            "Inference transport failed during {} ({}). Check the connection and any proxy's request size limit.",
            transport.phase.as_str(),
            transport.class
        );
    }
    if failure.is_worker_death() {
        return "The inference worker died before returning a result. Check the worker logs and available memory.".to_owned();
    }
    if failure.is_body_budget_exhausted() {
        return "The inference server had no room for the request body. Retry with less work in flight.".to_owned();
    }
    if failure.is_request_incomplete() {
        return "The inference server could not read the full request. Check the connection and any proxy's request size limit.".to_owned();
    }
    if failure.status == 503
        && failure.kind.as_deref() == Some(crate::inferio::http::MODEL_UNLOADED_KIND)
    {
        return "The model was unloaded before prediction began (HTTP 503). Rerun the job when the inference server is ready.".to_owned();
    }
    if matches!(failure.status, 502 | 503) && !failure.is_load_cooldown() {
        return format!(
            "Inference request failed (HTTP {}). Check the inference server and any proxy's upstream connection limit or queue timeout.",
            failure.status
        );
    }
    format!(
        "Inference request failed (HTTP {}). Check the inference server logs.",
        failure.status
    )
}

/// A failure eligible for whole-item requeue or a load cooldown says
/// nothing about any single input. After a gateway timeout the server may still be processing
/// the original request, so splitting it would duplicate that work.
fn is_unit_agnostic_failure(err: &anyhow::Error) -> bool {
    inference_failure(err).is_some_and(|failure| {
        failure.warrants_resubmission()
            || failure.is_load_cooldown()
            || failure.is_gateway_timeout()
            || matches!(failure.status, 401 | 403 | 429 | 502 | 503)
    })
}

/// Whether a failure is the peer answering in a shape the protocol does not
/// define. Deterministic, so isolation must not retry it.
fn is_protocol_violation(err: &anyhow::Error) -> bool {
    err.downcast_ref::<ProtocolViolation>().is_some()
}

/// The `max_batch` an isolation retry sends; dispatch windows never mix caps.
const ISOLATION_MAX_BATCH: u32 = 1;

/// Isolation retry: re-submit `inputs` one at a time, sequentially, and
/// assemble the result as if it had been one request. The first input that
/// still fails alone aborts the pass with its own error, never promoted to an
/// `input` verdict. `predict_one` gets the slice and [`ISOLATION_MAX_BATCH`].
async fn isolate_inputs<F, Fut>(
    inputs: &[InferenceInput],
    mut predict_one: F,
) -> anyhow::Result<PredictResponse>
where
    F: FnMut(Vec<InferenceInput>, u32) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<PredictResponse>>,
{
    let mut merged: Option<PredictOutput> = None;
    let mut errors: Vec<PredictSlotError> = Vec::new();
    // Keep the last published figure across the pass.
    let mut desired_in_flight_items: Option<u64> = None;
    for (index, input) in inputs.iter().enumerate() {
        let response = predict_one(vec![input.clone()], ISOLATION_MAX_BATCH)
            .await
            .inspect_err(|_| {
                // The pass writes nothing; succeeded units rerun next time.
                tracing::warn!(
                    recovered_units = index,
                    total_units = inputs.len(),
                    "isolation pass aborted; discarding the units that had \
                     already succeeded"
                );
            })
            .map_err(|err| {
                if is_request_too_large(&err) {
                    let reason = oversize_reason(&err, input);
                    err.context(OversizeInput(reason))
                } else {
                    err
                }
            })
            .with_context(|| format!("input {index} failed on its own too"))?;
        desired_in_flight_items = response.desired_in_flight_items.or(desired_in_flight_items);
        for mut error in response.errors {
            error.index += index;
            errors.push(error);
        }
        if !response.outputs.is_empty() {
            merged = Some(match merged {
                None => response.outputs,
                Some(previous) => merge_outputs(previous, response.outputs)?,
            });
        }
    }
    Ok(PredictResponse {
        outputs: merged.unwrap_or(PredictOutput::Json(Vec::new())),
        errors,
        desired_in_flight_items,
    })
}

fn merge_outputs(first: PredictOutput, second: PredictOutput) -> anyhow::Result<PredictOutput> {
    match (first, second) {
        (PredictOutput::Json(mut a), PredictOutput::Json(b)) => {
            a.extend(b);
            Ok(PredictOutput::Json(a))
        }
        (PredictOutput::Binary(mut a), PredictOutput::Binary(b)) => {
            a.extend(b);
            Ok(PredictOutput::Binary(a))
        }
        _ => Err(anyhow::anyhow!(
            "inference chunks returned mixed output types"
        )),
    }
}

async fn finalize_item(
    index_db: &str,
    job_id: i64,
    item_type: &str,
    segments: i64,
    outcome: ItemOutcome,
    counters: Arc<Mutex<JobCounters>>,
    total_remaining: i64,
) {
    let update = {
        let mut guard = counters.lock().await;
        guard.processed += 1;
        guard.total_segments += segments;

        match outcome {
            ItemOutcome::Processed => {
                if item_type.starts_with("video") {
                    guard.video_files += 1;
                } else if item_type.starts_with("image") {
                    guard.image_files += 1;
                } else {
                    guard.other_files += 1;
                }
            }
            ItemOutcome::Failed => guard.errors += 1,
            ItemOutcome::InputFailed { blocker } => {
                guard.errors += 1;
                guard.input_errors += 1;
                if let Some(blocker) = blocker {
                    guard.blocked_errors += 1;
                    guard.blocked.insert(blocker);
                }
            }
        }

        if !guard.progress_write_due(Instant::now()) {
            return;
        }
        guard.data_log_update(
            total_remaining.saturating_sub(guard.processed),
            false,
            OUTCOME_RUNNING,
            None,
        )
    };
    let _ = call_index_db_writer(index_db, |reply| IndexDbWriterMessage::UpdateDataLog {
        job_id,
        update: update.clone(),
        reply,
    })
    .await;
}

async fn map_job_input(
    index_db: &str,
    user_data_db: &str,
    row: &SqliteRow,
) -> ApiResult<Option<JobInputData>> {
    let file_id: i64 = row.try_get("file_id").map_err(map_row_err)?;
    let item_id: i64 = row.try_get("item_id").map_err(map_row_err)?;
    let sha256: String = row.try_get("sha256").map_err(map_row_err)?;
    let md5: String = row.try_get("md5").map_err(map_row_err)?;
    let path: String = row.try_get("path").map_err(map_row_err)?;
    let last_modified: String = row.try_get("last_modified").map_err(map_row_err)?;
    let item_type: String = row.try_get("type").map_err(map_row_err)?;
    let duration: Option<f64> = row.try_get("duration").unwrap_or(None);
    let content_end_ms: Option<i64> = row.try_get("content_end_ms").unwrap_or(None);
    let audio_tracks: Option<i64> = row.try_get("audio_tracks").unwrap_or(None);
    let video_tracks: Option<i64> = row.try_get("video_tracks").unwrap_or(None);
    let subtitle_tracks: Option<i64> = row.try_get("subtitle_tracks").unwrap_or(None);
    let width: Option<i64> = row.try_get("width").unwrap_or(None);
    let height: Option<i64> = row.try_get("height").unwrap_or(None);
    let data_id: Option<i64> = row.try_get("data_id").unwrap_or(None);
    let text: Option<String> = row.try_get("text").unwrap_or(None);

    let mut input = JobInputData {
        file_id,
        item_id,
        path,
        sha256,
        md5,
        last_modified,
        item_type,
        duration,
        content_end_ms,
        audio_tracks,
        video_tracks,
        subtitle_tracks,
        width,
        height,
        data_id,
        text,
    };

    if !Path::new(&input.path).exists() {
        let mut conn = open_index_db_read(index_db, user_data_db).await?;
        if let Some(file) = get_existing_file_for_item_id(&mut conn, input.item_id).await? {
            input.path = file.path;
            input.file_id = file.id;
            input.last_modified = file.last_modified;
        } else {
            return Ok(None);
        }
    }

    Ok(Some(input))
}

fn map_row_err(err: sqlx::Error) -> ApiError {
    tracing::error!(error = %err, "failed to read query row");
    ApiError::internal("Failed to read job input")
}
fn build_job_pql(config: &SystemConfig, model: &ModelMetadata) -> ApiResult<PqlQuery> {
    let mut filters = Vec::new();
    if !model.input_mime_types.is_empty() {
        filters.push(QueryElement::Match(Box::new(Match {
            match_: Matches::Ops(MatchOps {
                startswith: Some(MatchValues {
                    r#type: Some(OneOrMany::Many(model.input_mime_types.clone())),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        })));
    }

    if model.skip_processed_items {
        filters.push(QueryElement::Not(NotOperator {
            not_: Box::new(QueryElement::ProcessedBy(ProcessedBy {
                processed_by: model.setter_name.clone(),
            })),
        }));
    }

    // Items this setter has already rejected (and whose verdict is confirmed)
    // are wasted work every run. Unconditional: a model that reprocesses
    // everything still has nothing to gain from an item it cannot decode.
    filters.push(QueryElement::Not(NotOperator {
        not_: Box::new(QueryElement::FailedFor(FailedFor {
            failed_for: model.setter_name.clone(),
        })),
    }));

    let mut user_filters = Vec::new();
    for filter in &config.job_filters {
        if filter
            .setter_names
            .iter()
            .any(|name| name == "*" || name == &model.setter_name)
        {
            match &filter.pql_query {
                QueryElement::And(and) => user_filters.extend(and.and_.clone()),
                other => user_filters.push(other.clone()),
            }
        }
    }
    filters.extend(user_filters);

    let query = if filters.is_empty() {
        None
    } else if filters.len() == 1 {
        Some(filters.remove(0))
    } else {
        Some(QueryElement::And(AndOperator { and_: filters }))
    };

    let mut pql = PqlQuery {
        query,
        page_size: 0,
        check_path: false,
        ..Default::default()
    };

    match model.target_entities.as_slice() {
        [value] if value == "items" => {
            pql.entity = EntityType::File;
            pql.partition_by = Some(vec![Column::ItemId]);
            pql.select = vec![
                Column::Sha256,
                Column::Path,
                Column::LastModified,
                Column::Type,
                Column::Md5,
                Column::Width,
                Column::Height,
                Column::Duration,
                Column::ContentEndMs,
                Column::AudioTracks,
                Column::VideoTracks,
                Column::SubtitleTracks,
            ];
        }
        [value] if value == "files" => {
            pql.entity = EntityType::File;
            pql.partition_by = None;
            pql.select = vec![
                Column::Sha256,
                Column::Path,
                Column::LastModified,
                Column::Type,
                Column::Md5,
                Column::Width,
                Column::Height,
                Column::Duration,
                Column::ContentEndMs,
                Column::AudioTracks,
                Column::VideoTracks,
                Column::SubtitleTracks,
            ];
        }
        [value] if value == "text" => {
            pql.entity = EntityType::Text;
            pql.partition_by = Some(vec![Column::DataId]);
            pql.select = vec![
                Column::Sha256,
                Column::Path,
                Column::LastModified,
                Column::Type,
                Column::Md5,
                Column::Width,
                Column::Height,
                Column::DataId,
                Column::Text,
            ];
        }
        _ => {
            return Err(ApiError::bad_request(
                "Only items, files, and text target entities are supported",
            ));
        }
    }

    Ok(pql)
}

/// Keyset (cursor) and dedup (partition) columns for the compiled work query.
/// Must match `build_job_pql`: the cursor column is unique per row, the
/// partition column is the unit of work dispatched at most once.
fn work_query_keys(model: &ModelMetadata) -> (&'static str, &'static str) {
    match model.target_entities.as_slice() {
        [value] if value == "text" => ("data_id", "data_id"),
        [value] if value == "files" => ("file_id", "file_id"),
        _ => ("file_id", "item_id"),
    }
}

/// Wraps the compiled work query in a keyset-pagination envelope. The inner
/// SQL is emitted by our PQL compiler (possibly starting with a WITH clause,
/// which SQLite accepts inside a FROM subquery); the wrapper's cursor
/// placeholder binds after the inner query's own params.
fn chunked_work_query_sql(inner_sql: &str, cursor_column: &str, chunk_rows: usize) -> String {
    format!(
        "SELECT * FROM ({inner_sql}) AS work \
         WHERE work.\"{cursor_column}\" > ? \
         ORDER BY work.\"{cursor_column}\" ASC \
         LIMIT {chunk_rows}"
    )
}

/// Resolves the job's cap (`None` = auto) and threshold. The cap chain is user
/// intent only: request value, per-ID stored default, then group default.
pub(crate) fn resolve_job_defaults(
    config: &SystemConfig,
    model: &ModelMetadata,
    batch_size: Option<i64>,
    threshold: Option<f64>,
) -> JobDefaults {
    let mut chosen_batch: Option<i64> = None;
    let mut chosen_threshold = model.default_threshold;

    for setting in &config.job_settings {
        if setting.group_name == model.group && setting.inference_id.is_none() {
            if let Some(default_batch) = setting.default_batch_size.filter(|value| *value > 0) {
                chosen_batch = Some(default_batch);
            }
            if model.default_threshold.is_some()
                && let Some(default_threshold) = setting.default_threshold
            {
                chosen_threshold = Some(default_threshold);
            }
        }
    }
    for setting in &config.job_settings {
        if setting.group_name == model.group
            && setting.inference_id.as_deref() == Some(&model.setter_name)
        {
            if let Some(default_batch) = setting.default_batch_size.filter(|value| *value > 0) {
                chosen_batch = Some(default_batch);
            }
            if model.default_threshold.is_some()
                && let Some(default_threshold) = setting.default_threshold
            {
                chosen_threshold = Some(default_threshold);
            }
        }
    }

    if let Some(batch) = batch_size
        && batch > 0
    {
        chosen_batch = Some(batch);
    }
    if threshold.is_some() {
        chosen_threshold = threshold;
    }

    // Mirror Python: a zero threshold anywhere along the chain means "unset"
    // and falls back to the model default; a still-zero final value is omitted
    // so the inference side applies its own fallback (mcut for taggers).
    let resolved = match chosen_threshold {
        Some(value) if value != 0.0 => Some(value),
        _ => model.default_threshold,
    };
    let threshold = resolved.filter(|value| *value != 0.0);

    JobDefaults {
        batch_size: chosen_batch,
        threshold,
    }
}

pub(crate) async fn load_model_metadata(inference_id: &str) -> ApiResult<ModelMetadata> {
    let context = job_inference_context();
    let metadata = fetch_inference_metadata(&context.primary).await?;
    resolve_model_metadata(&metadata, inference_id)
}

/// The server's `/metadata`.
async fn fetch_inference_metadata(
    client: &crate::inferio_client::InferenceApiClient,
) -> ApiResult<Value> {
    client.get_metadata().await.map_err(|err| {
        tracing::error!(error = %format_args!("{err:#}"), "failed to load inference metadata");
        crate::inference_errors::upstream_api_error(&err, client.base_url(), || {
            ApiError::internal("Failed to load inference metadata")
        })
    })
}

/// Resolves a single model's metadata from an already-fetched `/metadata`
/// payload. Errors mean the model is unknown to the inference server.
pub(crate) fn resolve_model_metadata(
    metadata: &Value,
    inference_id: &str,
) -> ApiResult<ModelMetadata> {
    let (group, short_id) = inference_id
        .split_once('/')
        .ok_or_else(|| ApiError::bad_request("Inference ID must be in group/id format"))?;

    let group_meta = metadata
        .get(group)
        .and_then(Value::as_object)
        .ok_or_else(|| ApiError::bad_request("Inference group not found"))?;

    let group_metadata = group_meta
        .get("group_metadata")
        .cloned()
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
    let inference_metadata = group_meta
        .get("inference_ids")
        .and_then(Value::as_object)
        .and_then(|map| map.get(short_id).cloned())
        .ok_or_else(|| ApiError::bad_request("Inference ID not found"))?;

    let merged = merge_metadata(group_metadata, inference_metadata);
    let input_spec = merged
        .get("input_spec")
        .and_then(Value::as_object)
        .ok_or_else(|| ApiError::bad_request("input_spec missing from metadata"))?;
    let handler = input_spec
        .get("handler")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::bad_request("input_spec.handler missing"))?;
    let opts = input_spec
        .get("opts")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let target_entities = merged
        .get("target_entities")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|value| value.as_str().map(|s| s.to_string()))
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| vec!["items".to_string()]);

    let output_type = merged
        .get("output_type")
        .and_then(Value::as_str)
        .unwrap_or("text")
        .to_string();

    let default_batch_size = merged
        .get("default_batch_size")
        .and_then(Value::as_i64)
        .unwrap_or(64);

    let default_threshold = merged.get("default_threshold").and_then(Value::as_f64);

    let input_mime_types = merged
        .get("input_mime_types")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|value| value.as_str().map(|s| s.to_string()))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let skip_processed_items = merged
        .get("skip_processed_items")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    let unavailable_reason = if merged
        .get("unavailable")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        Some(
            merged
                .get("unavailable_reason")
                .and_then(Value::as_str)
                .unwrap_or("marked unavailable by the inference server")
                .to_string(),
        )
    } else {
        None
    };

    let name = merged
        .get("name")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let description = merged
        .get("description")
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let link = merged
        .get("link")
        .and_then(Value::as_str)
        .map(|s| s.to_string());

    Ok(ModelMetadata {
        group: group.to_string(),
        inference_id: short_id.to_string(),
        setter_name: inference_id.to_string(),
        input_handler: handler.to_string(),
        input_handler_opts: opts,
        target_entities,
        output_type,
        default_batch_size,
        default_threshold,
        input_mime_types,
        skip_processed_items,
        unavailable_reason,
        name,
        description,
        link,
    })
}

fn merge_metadata(
    group_metadata: Value,
    inference_metadata: Value,
) -> serde_json::Map<String, Value> {
    let mut merged = match group_metadata {
        Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    if let Value::Object(inf_map) = inference_metadata {
        for (key, value) in inf_map {
            if key == "input_spec" {
                let mut base = merged
                    .get("input_spec")
                    .cloned()
                    .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
                deep_merge(&mut base, &value);
                merged.insert("input_spec".to_string(), base);
            } else {
                merged.insert(key, value);
            }
        }
    }
    merged
}

fn deep_merge(base: &mut Value, overlay: &Value) {
    match (base, overlay) {
        (Value::Object(base_map), Value::Object(overlay_map)) => {
            for (key, value) in overlay_map {
                match base_map.get_mut(key) {
                    Some(base_value) => deep_merge(base_value, value),
                    None => {
                        base_map.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        (base_val, overlay_val) => {
            *base_val = overlay_val.clone();
        }
    }
}

#[derive(Clone)]
struct CompiledQuery {
    sql: String,
    params: Vec<Value>,
}

fn compile_pql_select(query: PqlQuery) -> ApiResult<CompiledQuery> {
    let built =
        build_query_preprocessed(query, false).map_err(|err| ApiError::bad_request(err.message))?;
    compile_select(built)
}

fn compile_pql_count(query: PqlQuery) -> ApiResult<CompiledQuery> {
    let built =
        build_query_preprocessed(query, true).map_err(|err| ApiError::bad_request(err.message))?;
    compile_select(built)
}

fn compile_select(built: crate::pql::PqlBuilderResult) -> ApiResult<CompiledQuery> {
    let paginated = built.paginated_query();
    let (sql, values) = match built.with_clause {
        Some(with_clause) => paginated.with(with_clause).build(SqliteQueryBuilder),
        None => paginated.build(SqliteQueryBuilder),
    };
    let params = encode_values(values)?;
    Ok(CompiledQuery { sql, params })
}

fn encode_values(values: Values) -> ApiResult<Vec<Value>> {
    let mut encoded = Vec::with_capacity(values.iter().count());
    for value in values.into_iter() {
        encoded.push(encode_value(value)?);
    }
    Ok(encoded)
}

fn encode_value(value: SeaValue) -> ApiResult<Value> {
    match value {
        SeaValue::Bool(value) => Ok(value.map(Value::Bool).unwrap_or(Value::Null)),
        SeaValue::TinyInt(value) => Ok(value.map(|v| Value::from(v as i64)).unwrap_or(Value::Null)),
        SeaValue::SmallInt(value) => {
            Ok(value.map(|v| Value::from(v as i64)).unwrap_or(Value::Null))
        }
        SeaValue::Int(value) => Ok(value.map(Value::from).unwrap_or(Value::Null)),
        SeaValue::BigInt(value) => Ok(value.map(Value::from).unwrap_or(Value::Null)),
        SeaValue::TinyUnsigned(value) => {
            Ok(value.map(|v| Value::from(v as u64)).unwrap_or(Value::Null))
        }
        SeaValue::SmallUnsigned(value) => {
            Ok(value.map(|v| Value::from(v as u64)).unwrap_or(Value::Null))
        }
        SeaValue::Unsigned(value) => {
            Ok(value.map(|v| Value::from(v as u64)).unwrap_or(Value::Null))
        }
        SeaValue::BigUnsigned(value) => Ok(value.map(Value::from).unwrap_or(Value::Null)),
        SeaValue::Float(value) => Ok(match value {
            Some(v) => serde_json::Number::from_f64(v as f64)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            None => Value::Null,
        }),
        SeaValue::Double(value) => Ok(match value {
            Some(v) => serde_json::Number::from_f64(v)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            None => Value::Null,
        }),
        SeaValue::String(value) => Ok(value.map(Value::String).unwrap_or(Value::Null)),
        SeaValue::Char(value) => Ok(value
            .map(|v| Value::String(v.to_string()))
            .unwrap_or(Value::Null)),
        SeaValue::Bytes(value) => match value {
            Some(bytes) => {
                let mut map = serde_json::Map::new();
                map.insert(
                    "__bytes__".to_string(),
                    Value::String(general_purpose::STANDARD.encode(bytes)),
                );
                Ok(Value::Object(map))
            }
            None => Ok(Value::Null),
        },
        SeaValue::Json(value) => Ok(value.map(|v| *v).unwrap_or(Value::Null)),
        _ => Err(ApiError::bad_request("Unsupported PQL parameter type")),
    }
}

fn bind_params<'q>(
    mut query: sqlx::query::Query<'q, sqlx::Sqlite, SqliteArguments>,
    params: &[Value],
) -> ApiResult<sqlx::query::Query<'q, sqlx::Sqlite, SqliteArguments>> {
    for param in params {
        query = bind_param(query, param)?;
    }
    Ok(query)
}

fn bind_param<'q>(
    query: sqlx::query::Query<'q, sqlx::Sqlite, SqliteArguments>,
    param: &Value,
) -> ApiResult<sqlx::query::Query<'q, sqlx::Sqlite, SqliteArguments>> {
    match param {
        Value::Null => Ok(query.bind(Option::<i64>::None)),
        Value::Bool(value) => Ok(query.bind(*value)),
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Ok(query.bind(value))
            } else if let Some(value) = value.as_u64() {
                if value <= i64::MAX as u64 {
                    Ok(query.bind(value as i64))
                } else {
                    Ok(query.bind(value as f64))
                }
            } else if let Some(value) = value.as_f64() {
                Ok(query.bind(value))
            } else {
                Ok(query.bind(value.to_string()))
            }
        }
        Value::String(value) => Ok(query.bind(value.clone())),
        Value::Object(map) => {
            if let Some(Value::String(encoded)) = map.get("__bytes__") {
                let decoded = general_purpose::STANDARD
                    .decode(encoded.as_bytes())
                    .map_err(|err| {
                        tracing::error!(error = %err, "failed to decode pql bytes param");
                        ApiError::bad_request("Invalid PQL parameters")
                    })?;
                return Ok(query.bind(decoded));
            }
            let encoded = serde_json::to_string(param).map_err(|err| {
                tracing::error!(error = %err, "failed to encode pql param");
                ApiError::bad_request("Invalid PQL parameters")
            })?;
            Ok(query.bind(encoded))
        }
        Value::Array(_) => {
            let encoded = serde_json::to_string(param).map_err(|err| {
                tracing::error!(error = %err, "failed to encode pql param");
                ApiError::bad_request("Invalid PQL parameters")
            })?;
            Ok(query.bind(encoded))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api_error::{ApiErrorKind, SKIP_AFTER_AMBIGUOUS, SKIP_AFTER_CONFIRMED};
    use crate::db::extraction_errors::{STAGE_PREPARE, upsert_extraction_error};
    use crate::db::system_config::JobSettings;
    use crate::test_utils::test_data_dir;

    /// The two walls on a chunk. Units alone bound no bytes: 64 legitimate
    /// collages are a multi-GiB request the server refuses only after the
    /// whole upload has arrived. A chunk closes at whichever wall comes
    /// first, and an input over the byte budget alone still goes alone.
    #[test]
    fn a_chunk_closes_at_whichever_wall_comes_first() {
        let input = |bytes: usize| {
            InferenceInput::new(
                serde_json::json!({}),
                Some(InferenceFile::Bytes(vec![0u8; bytes].into())),
            )
        };
        let sizes = |chunks: Vec<&[InferenceInput]>| -> Vec<usize> {
            chunks.iter().map(|chunk| chunk.len()).collect()
        };

        // `{}` is two bytes on top of every file.
        assert_eq!(input_wire_bytes(&input(10)), 12);

        let small: Vec<_> = (0..6).map(|_| input(10)).collect();
        assert_eq!(
            sizes(chunk_inputs(&small, 4, 1_000)),
            vec![4, 2],
            "well under the byte budget, the unit cap is the only wall"
        );

        let large: Vec<_> = (0..6).map(|_| input(300)).collect();
        assert_eq!(
            sizes(chunk_inputs(&large, 4, 1_000)),
            vec![3, 3],
            "three inputs of 302 bytes fit 1000 and a fourth does not"
        );

        let mixed = [input(10), input(2_000), input(10)];
        assert_eq!(
            sizes(chunk_inputs(&mixed, 4, 1_000)),
            vec![1, 1, 1],
            "an input over the budget goes alone, and takes nothing with it"
        );
        assert_eq!(sizes(chunk_inputs(&[], 4, 1_000)), Vec::<usize>::new());
    }

    /// A 413 is an answer about the *request*, not about the media in it:
    /// nothing was parsed. The chunk is halved and both halves are sent, so
    /// no item is charged for a body this end built too big — and an input
    /// still refused alone fails once, with the limit named. The same holds
    /// for an untyped 413, which is a reverse proxy's body limit. Each half
    /// carries the job's count unless the job has outgrown its initial count.
    #[tokio::test]
    async fn a_413_splits_the_chunk_and_an_oversize_input_fails_alone() {
        use crate::config::InferenceEndpointConfig;
        use axum::Router;
        use axum::extract::RawQuery;
        use axum::routing::post;
        use std::sync::Mutex as StdMutex;

        // Every input's `data` is `{"i":n}`, and the `data` form field
        // carries them in request order, so the body names exactly which
        // inputs this request holds.
        fn ids_in(body: &[u8]) -> Vec<u64> {
            let text = String::from_utf8_lossy(body).into_owned();
            text.match_indices("\"i\":")
                .map(|(at, tag)| {
                    text[at + tag.len()..]
                        .chars()
                        .take_while(char::is_ascii_digit)
                        .collect::<String>()
                        .parse()
                        .expect("an id follows the key")
                })
                .collect()
        }

        // A server that refuses any request carrying more than `accepts`
        // inputs, exactly as the real body limit does: unread, typed, 413.
        // Untyped, it is nginx's own page instead.
        async fn spawn(accepts: usize, typed: bool) -> (String, Arc<StdMutex<Vec<usize>>>) {
            let seen = Arc::new(StdMutex::new(Vec::new()));
            let handler_seen = Arc::clone(&seen);
            let app = Router::new().route(
                "/api/inference/predict/{group}/{model}",
                post(move |RawQuery(query): RawQuery, body: axum::body::Bytes| {
                    let seen = Arc::clone(&handler_seen);
                    async move {
                        let ids = ids_in(&body);
                        let query = query.unwrap_or_default();
                        let remaining = query
                            .split('&')
                            .find_map(|p| p.strip_prefix("remaining_items="));
                        assert_eq!(remaining, Some(if typed { "8" } else { "0" }));
                        seen.lock().unwrap().push(ids.len());
                        let json = [(axum::http::header::CONTENT_TYPE, "application/json")];
                        // A generic batch rejection takes the isolation path.
                        if accepts == 0 && ids.len() > 1 {
                            return (axum::http::StatusCode::BAD_REQUEST, json, "{}".to_owned());
                        }
                        if ids.len() > accepts && !typed {
                            return (
                                axum::http::StatusCode::PAYLOAD_TOO_LARGE,
                                [(axum::http::header::CONTENT_TYPE, "text/html")],
                                "<html><head><title>413 Request Entity Too Large</title>\
                                 </head></html>"
                                    .to_owned(),
                            );
                        }
                        if ids.len() > accepts {
                            return (
                                axum::http::StatusCode::PAYLOAD_TOO_LARGE,
                                json,
                                serde_json::json!({"detail": {
                                    "kind": "request_too_large",
                                    "message": "predict request body exceeds the 2048 MiB limit",
                                }})
                                .to_string(),
                            );
                        }
                        // One distinguishable output per input, so the merge
                        // is checked for order and not only for length.
                        let outputs: Vec<_> = ids
                            .iter()
                            .map(|id| serde_json::json!({ "answered": id }))
                            .collect();
                        (
                            axum::http::StatusCode::OK,
                            json,
                            serde_json::json!({ "outputs": outputs }).to_string(),
                        )
                    }
                }),
            );
            let listener = crate::inferio_client::tests::loopback_listener().await;
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                crate::serve_with_stream_limit(listener, app, std::future::pending()).await
            });
            (format!("http://{addr}"), seen)
        }
        let pool = |base_url: String| {
            InferencePool::new(vec![InferenceEndpointConfig {
                base_url,
                weight: 1.0,
                use_for_jobs: true,
            }])
            .expect("pool builds")
        };
        let input = |id: u64, bytes: usize| {
            InferenceInput::new(
                serde_json::json!({ "i": id }),
                Some(InferenceFile::Bytes(vec![0u8; bytes].into())),
            )
        };
        let budget = Arc::new(UnitBudget::new(1_000));
        let counters = Arc::new(Mutex::new(JobCounters {
            total: 10,
            ..Default::default()
        }));

        for typed in [true, false] {
            counters.lock().await.processed = if typed { 2 } else { 12 };
            // Eight inputs, one chunk, a server that takes two: 8 -> 4,4 -> 2,2.
            let (base_url, seen) = spawn(2, typed).await;
            let inputs: Vec<_> = (0..8).map(|id| input(id, 16)).collect();
            let inference = run_chunked_inference(
                "group/model",
                &pool(base_url),
                &budget,
                8,
                None,
                &inputs,
                &counters,
                &JobAbort::default(),
            )
            .await
            .expect("the halves are accepted, so no item is charged");
            assert!(inference.slot_errors.is_empty());
            assert_eq!(
                *seen.lock().unwrap(),
                vec![8, 4, 2, 2, 4, 2, 2],
                "{typed}: each half halved again before the next one is sent, in input order"
            );
            let answered = match &inference.outputs {
                PredictOutput::Json(values) => values.clone(),
                other => panic!("a JSON batch answers in JSON, not {other:?}"),
            };
            assert_eq!(
                answered,
                (0..8)
                    .map(|id| serde_json::json!({ "answered": id }))
                    .collect::<Vec<_>>(),
                "the halves' outputs merge back in input order, not in answer order"
            );

            // One input, refused alone: this machine's limit, named and clearable.
            let (base_url, seen) = spawn(0, typed).await;
            let err = run_chunked_inference(
                "group/model",
                &pool(base_url),
                &budget,
                8,
                None,
                &[input(0, 16)],
                &counters,
                &JobAbort::default(),
            )
            .await
            .err()
            .expect("there is nothing left to split");
            assert_eq!(
                *seen.lock().unwrap(),
                vec![1],
                "{typed}: asked once, not retried"
            );
            let reason = format!("{err:#}");
            let limit = if typed {
                "the inference server's per-request body limit"
            } else {
                "a reverse proxy's request body limit (nginx: client_max_body_size"
            };
            assert!(
                reason.contains("a single inference input (~0.0 MiB)") && reason.contains(limit),
                "the reason must name what cannot be sent and whose limit refused it: {reason}"
            );
            assert_eq!(
                classify_item_failure(&err, false),
                InferenceRecovery::Fail,
                "re-submitting the same bytes is not a recovery"
            );
            // The same input refused during isolation gets the same verdict.
            let (base_url, seen) = spawn(0, typed).await;
            let isolated = run_chunked_inference(
                "group/model",
                &pool(base_url),
                &budget,
                8,
                None,
                &inputs[..2],
                &counters,
                &JobAbort::default(),
            )
            .await
            .err()
            .expect("the first isolated input is too large");
            assert_eq!(*seen.lock().unwrap(), vec![2, 1]);
            assert_eq!(inference_job_error(&isolated), inference_job_error(&err));
            assert!(inference_job_error(&err).contains(limit));
            for refusal in [&err, &isolated] {
                if typed {
                    let verdict = oversize_input_verdict(refusal).expect("a hard server limit");
                    assert_eq!(verdict.persisted_class(), Some("resource"));
                    assert_eq!(verdict.skip_after(), crate::api_error::SKIP_AFTER_CONFIRMED);
                } else {
                    assert!(
                        oversize_input_verdict(refusal).is_none(),
                        "a proxy limit can change outside the gateway"
                    );
                }
            }
        }
    }

    // The progress row is debounced, so a burst of finishing items costs one
    // transaction per interval instead of one each. The gate is all of it:
    // both endings write the final counts unconditionally.
    #[test]
    fn the_progress_row_is_written_once_per_interval() {
        let mut counters = JobCounters::default();
        let start = Instant::now();

        assert!(
            counters.progress_write_due(start),
            "the first finished item must move the row at once"
        );
        assert!(!counters.progress_write_due(start));
        assert!(!counters.progress_write_due(start + PROGRESS_UPDATE_INTERVAL / 2));
        assert!(counters.progress_write_due(start + PROGRESS_UPDATE_INTERVAL));
        assert!(
            !counters.progress_write_due(start + PROGRESS_UPDATE_INTERVAL),
            "the interval restarts from the write that just happened"
        );
    }

    #[tokio::test]
    async fn completed_items_are_reaped_during_dispatch_without_losing_panics() {
        let mut tasks = ItemTasks::default();
        for index in 0..1024 {
            tasks.spawn(async move {
                assert_ne!(index, 0, "private item details");
            });
            // A single-thread runtime with one ready item per dispatch.
            tokio::task::yield_now().await;
            assert!(tasks.tasks.len() <= 2, "completed tasks accumulated");
        }
        assert!(tasks.failure.is_some(), "early panic got lost");
        let err = tasks.finish().await.expect_err("an item was lost");
        assert!(err.detail().contains("panicked"));
        assert!(!err.detail().contains("private item details"));
    }

    #[tokio::test]
    async fn a_panicked_item_fails_the_job_after_healthy_items_finish() {
        let mut tasks = ItemTasks::default();
        let (sent, received) = tokio::sync::oneshot::channel();
        tasks.spawn(async { panic!("private item details") });
        tasks.spawn(async move {
            tokio::task::yield_now().await;
            sent.send(()).unwrap();
        });
        let err = tasks.finish().await.expect_err("an item was lost");
        received.await.expect("the sibling finished");
        assert!(err.detail().contains("panicked"));
        assert!(!err.detail().contains("private item details"));
    }

    // The debounce is only safe because an ending writes the counters
    // whatever the gate says. This is the early ending: the gate has just
    // fired, so a per-item write would be suppressed here.
    #[tokio::test]
    async fn an_unfinished_job_writes_its_final_counts_past_the_debounce() {
        let _test_env = test_data_dir();
        let files = [(1, "sha_one", "C:/data/1.png")];
        let index_db = ledger_test_db("extraction_final_counts", &files).await;
        let model = image_model();
        let job_id = data_log_job(index_db, &model).await;

        let counters = Arc::new(Mutex::new(JobCounters::default()));
        {
            let mut guard = counters.lock().await;
            guard.processed = 7;
            guard.image_files = 7;
            guard.total_segments = 7;
            assert!(
                guard.progress_write_due(Instant::now()),
                "arm the debounce so a per-item write would be refused now"
            );
        }
        finalize_unfinished_job(index_db, job_id, &counters, 20, "the process stopped").await;

        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        let (images, outcome): (i64, String) =
            sqlx::query_as("SELECT image_files, outcome FROM data_log WHERE id = ?")
                .bind(job_id)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(
            images, 7,
            "the ending writes the count the gate would refuse"
        );
        assert_eq!(outcome, OUTCOME_FAILED);
    }

    // The other ending, on the same gate: a job that ran to its end writes the
    // counters and stamps the row finished, and hands over its failure records
    // on the way. Without this write the row keeps the last debounced figure.
    #[tokio::test]
    async fn a_finished_job_writes_its_final_counts_past_the_debounce() {
        let _test_env = test_data_dir();
        let files = [(1, "sha_one", "C:/data/1.png")];
        let index_db = ledger_test_db("extraction_finished_counts", &files).await;
        let model = image_model();
        let job_id = data_log_job(index_db, &model).await;

        let counters = Arc::new(Mutex::new(JobCounters::default()));
        let update = {
            let mut guard = counters.lock().await;
            guard.processed = 9;
            guard.image_files = 9;
            guard.total_segments = 9;
            guard.failures.push(JobItemFailureRecord {
                item_sha256: "sha_one".to_string(),
                setter_name: model.setter_name.clone(),
                stage: "inference".to_string(),
                error: "the worker died".to_string(),
                requeued: false,
                occurred_at: "2026-01-02T00:00:00".to_string(),
            });
            assert!(
                guard.progress_write_due(Instant::now()),
                "arm the debounce so a per-item write would be refused now"
            );
            guard.data_log_update(0, true, OUTCOME_COMPLETED, None)
        };
        write_final_job_log(index_db, job_id, &counters, &update)
            .await
            .unwrap();

        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        let (images, completed, outcome): (i64, i64, String) =
            sqlx::query_as("SELECT image_files, completed, outcome FROM data_log WHERE id = ?")
                .bind(job_id)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(
            images, 9,
            "the ending writes the count the gate would refuse"
        );
        assert_eq!(completed, 1);
        assert_eq!(outcome, OUTCOME_COMPLETED);
        let recorded: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM data_job_failures")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(recorded, 1, "the ending hands over the failure records too");
    }

    fn clip_model() -> ModelMetadata {
        let mut model = test_model("items", true);
        model.group = "clip".to_string();
        model.inference_id = "ViT-H-14".to_string();
        model.setter_name = "clip/ViT-H-14".to_string();
        model.output_type = "clip".to_string();
        model.default_batch_size = 64;
        model
    }

    fn config_with(settings: Vec<JobSettings>) -> SystemConfig {
        SystemConfig {
            job_settings: settings,
            ..SystemConfig::default()
        }
    }

    // The cap chain is user intent only, most specific first, and auto is the
    // default: a stored zero reads as "unset", never as a cap of zero, and the
    // registry's number never leaks into it.
    #[test]
    fn the_cap_chain_prefers_the_request_then_the_model_then_the_group() {
        let model = clip_model();
        let group = |batch| JobSettings {
            group_name: "clip".to_string(),
            inference_id: None,
            default_batch_size: batch,
            default_threshold: None,
        };
        let per_id = |batch| JobSettings {
            inference_id: Some("clip/ViT-H-14".to_string()),
            ..group(batch)
        };
        // (stored settings, requested cap, resolved cap, label)
        let cases = [
            (vec![], None, None, "nothing stored, nothing requested"),
            (vec![], Some(0), None, "a requested zero is unset"),
            (vec![group(Some(0))], None, None, "a stored zero is unset"),
            (vec![group(Some(8))], None, Some(8), "the group default"),
            (
                vec![group(Some(8)), per_id(Some(4))],
                None,
                Some(4),
                "the per-id default outranks the group's",
            ),
            (
                vec![group(Some(8)), per_id(Some(4))],
                Some(2),
                Some(2),
                "the request outranks both",
            ),
        ];
        for (settings, requested, expected, label) in cases {
            let config = config_with(settings);
            assert_eq!(
                resolve_job_defaults(&config, &model, requested, None).batch_size,
                expected,
                "{label}"
            );
        }
    }

    // The split the design turns on: core-side request sizing never involves
    // the user's cap, while the cap reaches the inference side untouched.
    #[test]
    fn the_request_budget_is_independent_of_the_users_cap() {
        // Auto and every cap at or above the budget chunk at the budget.
        assert_eq!(request_unit_capacity(None), REQUEST_UNIT_BUDGET);
        assert_eq!(
            request_unit_capacity(Some(REQUEST_UNIT_BUDGET as i64)),
            REQUEST_UNIT_BUDGET
        );
        assert_eq!(request_unit_capacity(Some(4096)), REQUEST_UNIT_BUDGET);
        // A smaller cap also bounds the chunk, so no request outruns what the
        // far side may process at once.
        assert_eq!(request_unit_capacity(Some(8)), 8);
        // Zero is "unset" everywhere in the cap chain, never a capacity of 0.
        assert_eq!(request_unit_capacity(Some(0)), REQUEST_UNIT_BUDGET);
        assert_eq!(request_unit_capacity(Some(-1)), REQUEST_UNIT_BUDGET);

        // The cap itself is forwarded verbatim: not clamped to the budget,
        // not turned into a number when it is absent.
        assert_eq!(gpu_batch_cap(None), None);
        assert_eq!(gpu_batch_cap(Some(0)), None);
        assert_eq!(gpu_batch_cap(Some(8)), Some(8));
        assert_eq!(gpu_batch_cap(Some(4096)), Some(4096));
        assert_eq!(gpu_batch_cap(Some(i64::MAX)), Some(u32::MAX));

        // And auto reaches the NOT NULL log column as its 0 sentinel.
        assert_eq!(logged_batch_size(None), 0);
        assert_eq!(logged_batch_size(Some(8)), 8);
    }

    // ------------------------------------------------------------------
    // The in-flight unit budget follows the server's figure
    // ------------------------------------------------------------------

    /// Core's own bound on the server's figure: the larger of the byte-budget
    /// and loader-slot terms, capped by descriptors over HTTP/1.1 only, and
    /// never below the deadlock floor.
    #[test]
    fn the_in_flight_ceiling_picks_the_binding_term() {
        use InFlightTransport::{Multiplexed as H2, PerRequest as H1};
        const MB: u32 = 1024 * 1024;
        const AMPLE: u64 = 524_288;
        const UNKNOWN: u64 = crate::rlimit::NOFILE_LIMIT_UNKNOWN;
        let need = (MIN_IN_FLIGHT_UNITS * FDS_PER_IN_FLIGHT_ITEM + FD_RESERVE) as u64;
        let fds = (1024 - FD_RESERVE) / FDS_PER_IN_FLIGHT_ITEM;
        let bytes = MB as usize / 256;
        let loaders = 8 * REQUEST_UNIT_BUDGET;
        let floor = MIN_IN_FLIGHT_UNITS;
        let want = |kib, slots, nofile, transport, expected, term: &str| {
            assert_eq!(
                in_flight_unit_ceiling(kib, slots, nofile, transport),
                expected,
                "{term} must bind at kib={kib} slots={slots} \
                 nofile={nofile} {transport:?}"
            );
        };
        want(MB, 8, AMPLE, H1, bytes, "the byte budget");
        want(MB, 8, AMPLE, H2, bytes, "the byte budget");
        want(1024, 8, AMPLE, H1, loaders, "the loader slots");
        want(1024, 8, AMPLE, H2, loaders, "the loader slots");
        want(0, 0, AMPLE, H1, floor, "the floor");
        want(0, 0, AMPLE, H2, floor, "the floor");
        // 1024 descriptors is the shipped container's soft limit: the byte
        // budget alone offers 4096 units, i.e. ~8192 sockets.
        want(MB, 8, 1024, H1, fds, "the descriptor budget");
        want(MB, 8, 64, H2, bytes, "the byte budget, h2c ignoring fds");
        want(0, 0, 64, H2, floor, "the floor, h2c");
        // The no-limit sentinel must never read as a *small* budget.
        want(MB, 8, UNKNOWN, H1, bytes, "the byte budget");
        // Below what the floor's own sockets need, the floor still wins: less
        // than one request's worth would deadlock the job outright.
        want(MB, 8, 256, H1, floor, "the floor");
        want(MB, 8, need - 1, H1, floor, "the floor");
        want(MB, 8, need, H1, floor, "the floor at the boundary");
        want(MB, 8, 0, H1, floor, "the floor at zero");
        assert!(
            fds * FDS_PER_IN_FLIGHT_ITEM + FD_RESERVE <= 1024,
            "the window's sockets plus the reserve must fit under the limit"
        );
    }

    /// Once requests are multiplexed the socket cost stops scaling with the
    /// window, so the descriptor budget stops being a term of it: at the
    /// shipped container's 1024, the HTTP/1.1 window is clamped to 384 units
    /// and the multiplexed one keeps the byte budget's 4096 on 8 sockets.
    #[test]
    fn multiplexing_takes_the_descriptor_budget_out_of_the_window() {
        const H2: InFlightTransport = InFlightTransport::Multiplexed;
        const H1: InFlightTransport = InFlightTransport::PerRequest;
        let multiplexed = in_flight_unit_ceiling(1024 * 1024, 8, 1024, H2);
        let per_request = in_flight_unit_ceiling(1024 * 1024, 8, 1024, H1);
        assert_eq!(multiplexed, 1024 * 1024 / 256, "the byte budget's figure");
        assert!(
            multiplexed > per_request,
            "multiplexing must not be the more conservative of the two"
        );
        // A lane is one h2 connection whatever the peer's stream limit is, so
        // every lane at once is the worst case, not a best case.
        let worst_case = FDS_PER_POOLED_CONNECTION * INFERENCE_CONNECTION_LANES;
        assert_eq!(worst_case, 128);
        assert!(
            worst_case + FD_RESERVE <= 1024,
            "every connection lane plus the reserve must fit the limit that \
             could not hold the window"
        );
    }

    /// The clamp's invariant, swept rather than sampled: the window's sockets
    /// plus the reserve fit under every limit that can hold the floor, and
    /// more descriptors never buy a smaller window. Odd limits are the
    /// interesting ones, since the term floors a division.
    #[test]
    fn the_descriptor_clamp_always_fits_and_never_regresses() {
        let need = MIN_IN_FLIGHT_UNITS * FDS_PER_IN_FLIGHT_ITEM + FD_RESERVE;
        let mut previous = 0usize;
        for soft in (need..need + 512).chain([4096usize, 8447, 65_536, 524_288]) {
            let ceiling =
                in_flight_unit_ceiling(1024 * 1024, 8, soft as u64, InFlightTransport::PerRequest);
            assert!(
                ceiling * FDS_PER_IN_FLIGHT_ITEM + FD_RESERVE <= soft,
                "a window of {ceiling} units does not fit under {soft} descriptors"
            );
            assert!(
                ceiling >= MIN_IN_FLIGHT_UNITS,
                "the deadlock floor was breached at {soft} descriptors"
            );
            assert!(
                ceiling >= previous,
                "raising the limit to {soft} shrank the window to {ceiling}"
            );
            previous = ceiling;
        }
    }

    /// The budget tracks the server's figure in both directions, bounded by
    /// core's ceiling above and the deadlock floor below.
    #[tokio::test]
    async fn the_unit_budget_tracks_the_servers_figure() {
        let budget = UnitBudget::new(1_000);
        assert_eq!(budget.slots.available_permits(), MIN_IN_FLIGHT_UNITS);
        for (figure, expected, label) in [
            (512u64, 512usize, "grows toward the figure"),
            (512, 512, "the same figure again mints nothing"),
            (
                1_000_000,
                1_000,
                "bounded by core's ceiling, not by the server",
            ),
            (128, 128, "shrinks toward the figure"),
            (1, MIN_IN_FLIGHT_UNITS, "never under one request's worth"),
        ] {
            budget.observe(Some(figure));
            assert_eq!(budget.slots.available_permits(), expected, "{label}");
        }
    }

    /// Shrinking while permits are outstanding never steals them: the
    /// withdrawal is remembered and applied as they come back.
    #[tokio::test]
    async fn a_shrink_holds_back_permits_instead_of_stealing_them() {
        let budget = UnitBudget::new(1_000);
        budget.observe(Some(256));
        // Two requests hold 192 of the 256 permits.
        let first = budget.acquire(128).await.expect("permits");
        let second = budget.acquire(64).await.expect("permits");
        assert_eq!(budget.slots.available_permits(), 64);

        budget.observe(Some(96));
        // Only the 64 free permits could be withdrawn; the 192 outstanding
        // ones are untouched and the rest of the shrink is still owed.
        assert_eq!(budget.slots.available_permits(), 0);
        assert_eq!(
            budget.state.lock().unwrap().pending_shrink,
            96,
            "256 -> 96 owes 160; 64 were available, so 96 are still owed"
        );

        // As permits come back they are absorbed rather than re-issued.
        drop(first);
        budget.settle();
        assert_eq!(budget.slots.available_permits(), 32);
        assert_eq!(budget.state.lock().unwrap().pending_shrink, 0);
        drop(second);
        budget.settle();
        assert_eq!(
            budget.slots.available_permits(),
            96,
            "the target, reached once the outstanding permits returned"
        );
        assert_eq!(budget.state.lock().unwrap().target, 96);
    }

    /// A shrink must land even while the budget is saturated and hundreds of
    /// item tasks are queued for permits — the case `forget_permits` cannot
    /// reach, since a released permit goes to a waiter before any resize sees
    /// it. See docs/batch-calibration-design.md "Core's in-flight unit
    /// budget".
    #[tokio::test]
    async fn a_shrink_lands_through_releases_even_with_waiters_queued() {
        const SATURATED: usize = 200;
        const TARGET: usize = 64;
        /// Each release retires one permit until the deficit is repaid.
        const DEFICIT: usize = SATURATED - TARGET;

        let budget = Arc::new(UnitBudget::new(1_000));
        budget.observe(Some(SATURATED as u64));
        // Saturated: every permit is held by an in-flight request.
        let mut held = Vec::new();
        for _ in 0..SATURATED {
            held.push(budget.acquire(1).await.expect("permits"));
        }
        assert_eq!(budget.slots.available_permits(), 0);

        // And a queue of item tasks waiting for one, as a real job has.
        let admitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut waiters = tokio::task::JoinSet::new();
        for _ in 0..SATURATED {
            let budget = Arc::clone(&budget);
            let admitted = Arc::clone(&admitted);
            waiters.spawn(async move {
                let permit = budget.acquire(1).await.expect("permits");
                admitted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Held, so an admitted waiter stays counted as in flight.
                std::mem::forget(permit);
            });
        }
        tokio::task::yield_now().await;

        budget.observe(Some(TARGET as u64));
        assert_eq!(
            budget.state.lock().unwrap().pending_shrink,
            DEFICIT,
            "nothing is free, so the whole shrink is owed"
        );

        // Each release repays the deficit before it re-issues anything.
        for _ in 0..DEFICIT {
            budget.release(held.pop().expect("held"));
        }
        // Let every woken waiter run, if any were woken.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        assert_eq!(
            admitted.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "not one of the {DEFICIT} released permits may reach a waiter \
             while the shrink is owed"
        );
        assert_eq!(
            budget.state.lock().unwrap().pending_shrink,
            0,
            "and the deficit is exactly repaid by {DEFICIT} releases"
        );
        assert_eq!(
            held.len(),
            TARGET,
            "in-flight is the new target after {DEFICIT} releases"
        );
        assert_eq!(budget.slots.available_permits(), 0);

        // Past the deficit the budget behaves normally again: releases go to
        // the waiters, and never more than the target at once.
        for _ in 0..TARGET {
            budget.release(held.pop().expect("held"));
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(
            admitted.load(std::sync::atomic::Ordering::SeqCst),
            TARGET,
            "the budget still admits exactly its target"
        );
        waiters.abort_all();
    }

    /// A shrink that never landed is cancelled by a later growth rather than
    /// double-counted: its permits are still in existence, so minting the whole
    /// growth on top would leave the budget permanently above its own target.
    #[tokio::test]
    async fn a_growth_cancels_a_shrink_that_never_landed() {
        let budget = UnitBudget::new(4_096);
        budget.observe(Some(256));
        let held = budget.acquire(256).await.expect("permits");
        assert_eq!(budget.slots.available_permits(), 0);

        budget.observe(Some(128));
        assert_eq!(budget.state.lock().unwrap().pending_shrink, 128);
        budget.observe(Some(256));
        assert_eq!(
            budget.state.lock().unwrap().pending_shrink,
            0,
            "the growth cancelled the owed withdrawal"
        );

        // All the way to the floor with nothing free to withdraw, then
        // straight back up past where it started.
        budget.observe(Some(1));
        {
            let state = budget.state.lock().unwrap();
            assert_eq!(state.target, MIN_IN_FLIGHT_UNITS);
            assert_eq!(state.pending_shrink, 256 - MIN_IN_FLIGHT_UNITS);
        }
        budget.observe(Some(4_096));
        {
            let state = budget.state.lock().unwrap();
            assert_eq!(state.target, 4_096);
            assert_eq!(state.pending_shrink, 0, "cancelled, not double-counted");
        }
        assert_eq!(
            budget.slots.available_permits(),
            4_096 - 256,
            "4096 permits in existence, 256 of them still out"
        );
        drop(held);
        budget.settle();
        assert_eq!(budget.slots.available_permits(), 4_096);
    }

    /// An absent figure is "no opinion", not a figure of zero: it leaves the
    /// target where it is — at the floor for a server that never publishes one,
    /// which is the pre-feedback constant — while still draining a shrink whose
    /// permits have come back since.
    #[tokio::test]
    async fn a_missing_figure_holds_the_target_and_still_settles_a_shrink() {
        let budget = UnitBudget::new(1_000);
        assert_eq!(MIN_IN_FLIGHT_UNITS, REQUEST_UNIT_BUDGET);

        budget.observe(None);
        budget.observe(None);
        assert_eq!(budget.slots.available_permits(), MIN_IN_FLIGHT_UNITS);

        budget.observe(Some(512));
        budget.observe(None);
        assert_eq!(budget.slots.available_permits(), 512);
        assert_eq!(budget.state.lock().unwrap().target, 512);

        let held = budget.acquire(512).await.expect("permits");
        budget.observe(Some(128));
        assert_eq!(budget.state.lock().unwrap().pending_shrink, 384);
        drop(held);
        budget.observe(None);
        assert_eq!(budget.state.lock().unwrap().pending_shrink, 0);
        assert_eq!(budget.slots.available_permits(), 128);
    }

    /// Many in-flight requests observing conflicting figures at once — a
    /// `u64::MAX`, a zero, and figures on both sides of the target — while
    /// permits are taken and returned underneath them. Whatever the order, the
    /// budget ends consistent, inside its bounds, and able to serve one
    /// chunked request.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_conflicting_figures_leave_the_budget_consistent() {
        const CEILING: usize = 4_096;
        let budget = Arc::new(UnitBudget::new(CEILING));
        budget.observe(Some(2_048));

        let figures = [u64::MAX, 0, 1, 64, 512, 2_048, 4_096, 100_000];
        let mut tasks = tokio::task::JoinSet::new();
        for round in 0..64usize {
            let budget = Arc::clone(&budget);
            let figure = figures[round % figures.len()];
            tasks.spawn(async move {
                // One request's worth: the largest single acquisition the job
                // ever makes, and the one the floor exists to guarantee.
                let permits = budget
                    .acquire(REQUEST_UNIT_BUDGET as u32)
                    .await
                    .expect("permits");
                tokio::task::yield_now().await;
                drop(permits);
                budget.observe(Some(figure));
            });
        }
        while tasks.join_next().await.is_some() {}

        // Nothing is outstanding now, so every withheld permit is
        // withdrawable and the invariant collapses to `available == target`.
        budget.settle();
        let (target, pending) = {
            let state = budget.state.lock().unwrap();
            (state.target, state.pending_shrink)
        };
        assert_eq!(
            pending, 0,
            "every owed shrink landed once the permits came back"
        );
        assert_eq!(budget.slots.available_permits(), target);
        assert!(
            (MIN_IN_FLIGHT_UNITS..=CEILING).contains(&target),
            "target {target} escaped [{MIN_IN_FLIGHT_UNITS}, {CEILING}] — a \
             u64::MAX or a zero got through the clamp"
        );
        // The deadlock bound survived all of it.
        let last = budget
            .acquire(REQUEST_UNIT_BUDGET as u32)
            .await
            .expect("one chunked request's worth is always servable");
        drop(last);
    }

    // A load bumps the generation under the slot, and an unload holding an
    // older generation must refuse to run. Serial by construction: the only
    // test that touches the batch slot.
    #[tokio::test]
    async fn a_newer_batch_load_invalidates_a_pending_unload() {
        // What the queue actor captures when it spawns the unload.
        let captured = batch_load_generation();
        {
            let slot = lock_batch_slot().await;
            assert!(
                batch_unload_is_current(captured),
                "nothing has loaded yet, so the unload is still valid"
            );
            drop(slot);
        }

        // A new extraction job loads its model first.
        {
            let _slot = lock_batch_slot().await;
            begin_batch_load();
        }

        let _slot = lock_batch_slot().await;
        assert!(
            !batch_unload_is_current(captured),
            "the unload is stale and must abort instead of unloading the \
             model the new job just loaded"
        );
        assert!(
            batch_unload_is_current(batch_load_generation()),
            "an unload captured after that load is valid again"
        );
    }

    // The /metadata availability overlay must reach the job layer.
    #[test]
    fn resolve_model_metadata_picks_up_unavailable_reason() {
        let metadata = serde_json::json!({
            "doctr": {
                "group_metadata": {
                    "input_spec": {"handler": "image_frames", "opts": {}}
                },
                "inference_ids": {
                    "dots_ocr": {
                        "unavailable": true,
                        "unavailable_reason": "Requires an NVIDIA GPU with \
                         compute capability >= 8.0 (detected: 6.1)"
                    },
                    "bare_flag": {"unavailable": true},
                    "open_model": {"description": "fine"}
                }
            }
        });
        let gated = resolve_model_metadata(&metadata, "doctr/dots_ocr").unwrap();
        assert!(
            gated
                .unavailable_reason
                .as_deref()
                .unwrap()
                .contains(">= 8.0")
        );
        let bare = resolve_model_metadata(&metadata, "doctr/bare_flag").unwrap();
        assert_eq!(
            bare.unavailable_reason.as_deref(),
            Some("marked unavailable by the inference server")
        );
        let open = resolve_model_metadata(&metadata, "doctr/open_model").unwrap();
        assert_eq!(open.unavailable_reason, None);
    }

    fn test_model(target: &str, skip_processed: bool) -> ModelMetadata {
        ModelMetadata {
            group: "test".to_string(),
            inference_id: "test/tagger".to_string(),
            setter_name: "test/tagger".to_string(),
            input_handler: "image_frames".to_string(),
            input_handler_opts: serde_json::Map::new(),
            target_entities: vec![target.to_string()],
            output_type: "tags".to_string(),
            default_batch_size: 4,
            default_threshold: None,
            input_mime_types: vec!["image/".to_string()],
            skip_processed_items: skip_processed,
            unavailable_reason: None,
            name: None,
            description: None,
            link: None,
        }
    }

    #[test]
    fn work_query_keys_match_the_partitioning_build_job_pql_emits() {
        assert_eq!(
            work_query_keys(&test_model("items", true)),
            ("file_id", "item_id")
        );
        assert_eq!(
            work_query_keys(&test_model("files", true)),
            ("file_id", "file_id")
        );
        assert_eq!(
            work_query_keys(&test_model("text", true)),
            ("data_id", "data_id")
        );
    }

    // The WAL-growth regression (docs/sqlite-wal-growth.md): the keyset driver
    // must cover every work unit exactly once, across chunk boundaries and
    // for a GROUP BY whose representative row may move between chunks.
    // schema, so it also proves the wrapper SQL is valid SQLite.
    #[tokio::test]
    async fn chunked_work_query_fetches_each_item_exactly_once() {
        let mut dbs = crate::db::migrations::setup_test_databases().await;
        sqlx::query("INSERT INTO file_scans (id, start_time, path) VALUES (1, '2024-01-01T00:00:00', 'C:/data')")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        // Five image items (one with two files, so the GROUP BY partition
        // has a choice), against a chunk size of 2.
        sqlx::query(
            r#"
            INSERT INTO items (id, sha256, md5, type, time_added)
            VALUES
                (1, 'sha_1', 'md5_1', 'image/png',  '2024-01-01T00:00:00'),
                (2, 'sha_2', 'md5_2', 'image/png',  '2024-01-01T00:00:00'),
                (3, 'sha_3', 'md5_3', 'image/jpeg', '2024-01-01T00:00:00'),
                (4, 'sha_4', 'md5_4', 'image/png',  '2024-01-01T00:00:00'),
                (5, 'sha_5', 'md5_5', 'image/png',  '2024-01-01T00:00:00'),
                (6, 'sha_6', 'md5_6', 'video/mp4',  '2024-01-01T00:00:00')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query(
            r#"
            INSERT INTO files (id, sha256, item_id, path, filename, last_modified, scan_id, available)
            VALUES
                (10, 'sha_1', 1, 'C:/data/1.png',  '1.png',  '2024-01-01T00:00:00', 1, 1),
                (11, 'sha_1', 1, 'C:/data/1b.png', '1b.png', '2024-01-01T00:00:00', 1, 1),
                (12, 'sha_2', 2, 'C:/data/2.png',  '2.png',  '2024-01-01T00:00:00', 1, 1),
                (13, 'sha_3', 3, 'C:/data/3.jpg',  '3.jpg',  '2024-01-01T00:00:00', 1, 1),
                (14, 'sha_4', 4, 'C:/data/4.png',  '4.png',  '2024-01-01T00:00:00', 1, 1),
                (15, 'sha_5', 5, 'C:/data/5.png',  '5.png',  '2024-01-01T00:00:00', 1, 1),
                (16, 'sha_6', 6, 'C:/data/6.mp4',  '6.mp4',  '2024-01-01T00:00:00', 1, 1)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();

        let model = test_model("items", false);
        let config = SystemConfig::default();
        let pql = build_job_pql(&config, &model).unwrap();
        let compiled = compile_pql_select(pql).unwrap();
        let (cursor_column, partition_column) = work_query_keys(&model);
        // Chunk size 2 with 5 matching items forces multiple chunk queries.
        let chunk_sql = chunked_work_query_sql(&compiled.sql, cursor_column, 2);

        let mut cursor = i64::MIN;
        let mut dispatched = std::collections::HashSet::new();
        let mut chunk_queries = 0;
        loop {
            chunk_queries += 1;
            assert!(
                chunk_queries <= 10,
                "chunked drain failed to terminate: the cursor is not advancing"
            );
            let mut query = sqlx::query(sqlx::AssertSqlSafe(chunk_sql.as_str()));
            query = bind_params(query, &compiled.params).unwrap();
            let rows = query
                .bind(cursor)
                .fetch_all(&mut dbs.index_conn)
                .await
                .expect("wrapped work query must be valid SQLite");
            let fetched = rows.len();
            for row in &rows {
                let key: i64 = row.try_get(cursor_column).unwrap();
                assert!(key > cursor, "chunk rows must be ordered by the cursor key");
                cursor = key;
                let partition_key: i64 = row.try_get(partition_column).unwrap();
                assert!(
                    dispatched.insert(partition_key),
                    "item {partition_key} was dispatched twice — the regression \
                     this drain exists to prevent"
                );
            }
            if fetched < 2 {
                break;
            }
        }

        assert_eq!(
            {
                let mut seen: Vec<i64> = dispatched.into_iter().collect();
                seen.sort_unstable();
                seen
            },
            vec![1, 2, 3, 4, 5],
            "every matching item exactly once; the video item filtered out"
        );
    }

    // The completion decision, exhaustively: it separates a real outage from
    // a job that quietly reports success.
    #[test]
    fn job_failure_classifier_covers_every_combination() {
        use JobFailure::*;
        // (processed, errors, input_errors, expected)
        let cases = [
            // Nothing attempted: never a failure, whatever the counters say.
            (0, 0, 0, None),
            (0, 3, 3, None),
            // Something succeeded.
            (5, 0, 0, None),
            (5, 2, 2, None),
            (5, 4, 0, None),
            // Everything failed, every failure the item's own media.
            (1, 1, 1, InputMediaOnly),
            (5, 5, 5, InputMediaOnly),
            // Everything failed, at least one failure not input-side: the
            // ledger-write failure path lands here on purpose.
            (5, 5, 4, Systemic),
            (5, 5, 0, Systemic),
            (1, 1, 0, Systemic),
            // Impossible counts (input_errors is a subset of errors) are
            // treated as systemic rather than soft-completed.
            (5, 5, 6, Systemic),
        ];
        for (processed, errors, input_errors, expected) in cases {
            assert_eq!(
                classify_extraction_job_failure(processed, errors, input_errors),
                expected,
                "processed={processed} errors={errors} input_errors={input_errors}"
            );
        }
    }

    /// The 400 an upstream without this surface's typed detail answers with:
    /// a status and prose, and no machine-readable opinion at all.
    fn untyped_bad_request() -> anyhow::Error {
        anyhow::Error::new(crate::inferio_client::InferenceFailure {
            status: 400,
            kind: None,
            message: "invalid multipart body".to_string(),
            model: None,
            last_error: None,
            retry_at: None,
            failures: None,
            retry_after_secs: None,
            transport: None,
        })
    }

    /// A failure the client typed. Built by hand rather than through a real
    /// server: the policy under test is about the `kind` field alone.
    fn typed_failure(kind: Option<&str>) -> anyhow::Error {
        anyhow::Error::new(crate::inferio_client::InferenceFailure {
            status: match kind {
                Some(crate::inferio_client::LOAD_COOLDOWN_KIND) => 503,
                // The status this kind actually rides on, so the test proves
                // the retry is bought by the kind and not by a 5xx.
                Some(crate::inferio_client::REQUEST_INCOMPLETE_KIND) => 400,
                _ => 500,
            },
            kind: kind.map(str::to_owned),
            message: "Prediction failed".to_string(),
            model: Some("group/model-a".to_string()),
            last_error: Some("inferio worker group/model-a failed fatally: EOF".to_string()),
            retry_at: kind
                .filter(|kind| *kind == crate::inferio_client::LOAD_COOLDOWN_KIND)
                .map(|_| "2026-09-04T12:00:00Z".to_string()),
            failures: kind
                .filter(|kind| *kind == crate::inferio_client::LOAD_COOLDOWN_KIND)
                .map(|_| 3),
            retry_after_secs: None,
            transport: None,
        })
    }

    /// A client-side transport failure, shaped exactly as
    /// `InferenceApiClient::from_transport` builds one: no status, because
    /// there was no response, and a phase that only this process can have
    /// written (`inferio_client::a_peer_cannot_claim_the_clients_own_transport_classification`
    /// pins that half).
    fn transport_failure(phase: crate::inferio_client::TransportPhase) -> anyhow::Error {
        anyhow::Error::new(crate::inferio_client::InferenceFailure {
            status: 0,
            kind: Some(crate::inferio_client::TRANSPORT_KIND.to_string()),
            message: "error sending request for url (http://inference/predict/group/model-a)"
                .to_string(),
            model: None,
            last_error: Some(
                "error sending request <- connection closed before message completed".to_string(),
            ),
            retry_at: None,
            failures: None,
            retry_after_secs: None,
            transport: Some(crate::inferio_client::TransportFailure {
                phase,
                class: "request",
            }),
        })
    }

    #[test]
    fn proxy_capacity_errors_keep_local_guidance_without_an_upstream_page() {
        for status in [
            reqwest::StatusCode::BAD_GATEWAY,
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
        ] {
            let failure = crate::inferio_client::InferenceFailure::parse(
                status,
                None,
                r#"{"detail":{"message":"<html>PRIVATE</html>"}}"#,
            );
            let detail = inference_job_error(&anyhow::Error::new(failure));
            assert!(detail.contains(&status.as_u16().to_string()));
            assert!(detail.contains("proxy") && detail.contains("connection limit"));
            assert!(!detail.contains("PRIVATE"));
        }
        let unloaded = crate::inferio_client::InferenceFailure::parse(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            Some(1),
            r#"{"detail":{"kind":"model_unloaded","message":"PRIVATE"}}"#,
        );
        let detail = inference_job_error(&anyhow::Error::new(unloaded));
        assert!(detail.contains("unloaded") && !detail.contains("PRIVATE"));
        let frozen = anyhow::Error::new(crate::inferio_client::PeerFrozen);
        assert!(inference_job_error(&frozen).contains("proxy"));
        let abort = JobAbort::default();
        abort.freeze();
        assert!(abort.reason().unwrap().contains("proxy"));
    }

    /// Atomic mode deletes the outputs of a failed job, so a job stopped
    /// after some items succeeded is partial, whatever stopped it.
    #[test]
    fn a_job_stopped_after_a_success_keeps_its_outputs() {
        let stops: [fn(&JobAbort); 2] = [|abort| abort.set("cooldown".into()), JobAbort::freeze];
        for stop in stops {
            for (errors, outcome) in [(1, OUTCOME_PARTIAL), (100, OUTCOME_FAILED)] {
                let abort = JobAbort::default();
                stop(&abort);
                let counters = JobCounters {
                    total: 101,
                    processed: 100,
                    errors,
                    ..Default::default()
                };
                let failure = classify_extraction_job_failure(100, errors, 0);
                let update = job_ending(&counters, failure, &abort, 1);
                assert_eq!(update.outcome, outcome);
                assert!(update.failure_reason.is_some());
            }
        }
    }

    #[test]
    fn a_rate_limit_is_actionable_without_echoing_a_proxys_response() {
        for body in [
            "<html>PRIVATE</html>",
            r#"{"detail":{"message":"PRIVATE","kind":"worker_died"}}"#,
        ] {
            let err = anyhow::Error::new(crate::inferio_client::InferenceFailure::parse(
                reqwest::StatusCode::TOO_MANY_REQUESTS,
                Some(10),
                body,
            ));
            let detail = inference_job_error(&err);
            assert!(
                detail.contains("429") && detail.contains("rate limit"),
                "{detail}"
            );
            assert!(!detail.contains("PRIVATE"));
            assert!(is_unit_agnostic_failure(&err));
            assert_eq!(classify_item_failure(&err, false), InferenceRecovery::Fail);
        }
    }

    /// A job aborted by a load cooldown says which model, for how long and
    /// why, on the `load_model_all` path too; any other failure keeps its
    /// whole cause chain.
    #[test]
    fn a_load_failure_reason_carries_the_cooldown_or_the_whole_chain() {
        use crate::inferio_client::LOAD_COOLDOWN_KIND;

        // A cooldown survives the context the pool wraps it in.
        let wrapped = typed_failure(Some(LOAD_COOLDOWN_KIND))
            .context("model group/model-a failed to load on all 1 inference endpoints");
        let reason = load_failure_reason(&wrapped, "http://gpu:7777");
        assert!(reason.contains("group/model-a"), "the model: {reason}");
        assert!(
            reason.contains("after 3 consecutive failures"),
            "the failure count: {reason}"
        );
        assert!(
            reason.contains("retry at 2026-09-04T12:00:00Z"),
            "the retry instant: {reason}"
        );
        assert!(
            reason.contains("failed fatally: EOF"),
            "the error that armed the window: {reason}"
        );

        // Anything else keeps the whole chain instead of the outermost
        // sentence.
        let plain = anyhow::anyhow!("inference request failed (500): CUDA out of memory")
            .context("model group/model-a failed to load on all 1 inference endpoints");
        let reason = load_failure_reason(&plain, "http://gpu:7777");
        assert!(
            reason.contains("failed to load on all 1 inference endpoints"),
            "the outer context is still there: {reason}"
        );
        assert!(
            reason.contains("CUDA out of memory"),
            "and so is the cause it used to swallow: {reason}"
        );

        // A policy refusal names the endpoint the pool tagged it with.
        let refused = anyhow::Error::new(crate::inferio_client::InferenceFailure::parse(
            reqwest::StatusCode::FORBIDDEN,
            None,
            "",
        ))
        .context(crate::inference_errors::InferenceEndpoint(
            "http://gpu-b:7777".into(),
        ))
        .context("model group/model-a failed to load on all 1 inference endpoints");
        let reason = load_failure_reason(&refused, "http://gpu:7777");
        assert!(
            reason.starts_with(
                "Failed to load model: The inference server at http://gpu-b:7777 refused \
                 the request (403)"
            ),
            "{reason}"
        );
    }

    /// Model metadata from a server that refuses the gateway is a 502 naming
    /// that server, not the old 500.
    #[tokio::test]
    async fn refused_model_metadata_is_a_502_naming_the_server() {
        use axum::response::IntoResponse;
        let app = axum::Router::new().fallback(|| async { axum::http::StatusCode::FORBIDDEN });
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client =
            crate::inferio_client::InferenceApiClient::new_with_metadata_cache(&url, false)
                .unwrap();
        let error = fetch_inference_metadata(&client).await.unwrap_err();
        assert!(
            error.detail().starts_with(&format!(
                "The inference server at {url} refused the request (403)"
            )),
            "{}",
            error.detail()
        );
        assert_eq!(
            error.into_response().status(),
            axum::http::StatusCode::BAD_GATEWAY
        );
    }

    /// The re-queue summary must state the outcome it is summarising: the
    /// branch that produces it is reached whenever there is no *partial*
    /// reason, which includes a systemic failure and an abort.
    #[test]
    fn the_requeue_summary_never_claims_a_failed_job_completed() {
        let completed = requeue_summary(12, 0, 2_000, None, JobFailure::None);
        assert_eq!(
            completed,
            "12 items were re-queued after a prediction failed to return a result \
             and then completed"
        );

        let systemic = requeue_summary(2_000, 2_000, 2_000, None, JobFailure::Systemic);
        assert!(
            !systemic.contains("then completed"),
            "a job that failed everything did not complete anything: {systemic}"
        );
        assert!(
            systemic.contains("every one of the 2000 attempted items failed anyway"),
            "and it says so, with the counts: {systemic}"
        );

        let aborted = requeue_summary(
            7,
            7,
            2_000,
            Some("Inference is unavailable: group/model-a is in a load-failure cooldown"),
            JobFailure::None,
        );
        assert!(
            !aborted.contains("then completed"),
            "an aborted job did not complete either: {aborted}"
        );
        assert!(
            aborted.contains("the job was then aborted: Inference is unavailable"),
            "and it carries the abort reason: {aborted}"
        );
    }

    /// A worker that dies during the isolation pass, after a valid neighbour
    /// already succeeded, still buys the item its one re-queue: both context
    /// layers the pass adds keep the typed failure reachable.
    #[tokio::test]
    async fn a_death_during_isolation_requeues_the_whole_item() {
        let inputs = [text_input("a"), text_input("b")];
        let err = isolate_inputs(&inputs, |single, _| async move {
            match single[0].data["text"].as_str() {
                Some("a") => Ok(json_response(vec![serde_json::json!("a")], Vec::new())),
                _ => Err(typed_failure(Some(crate::inferio_client::WORKER_DIED_KIND))),
            }
        })
        .await
        .context("batch failed and isolation did not recover it")
        .expect_err("the dead unit aborts the pass");
        assert_eq!(
            classify_item_failure(&err, false),
            InferenceRecovery::Requeue
        );
        assert_eq!(classify_item_failure(&err, true), InferenceRecovery::Fail);
    }

    /// The whole re-submission policy on the one function that decides it: a
    /// request whose work was left undone buys exactly one re-submission per
    /// item, and everything else — a second one on the retry included — is a
    /// plain failure of that item.
    #[test]
    fn only_a_first_worker_death_buys_an_item_a_second_attempt() {
        use crate::inferio_client::{
            BODY_BUDGET_KIND, LOAD_COOLDOWN_KIND, REQUEST_INCOMPLETE_KIND, TransportPhase,
            WORKER_DIED_KIND,
        };

        // The four ways an item's work is left undone. The typed kinds ride
        // different statuses on purpose (one is a 400), so the retry is
        // visibly bought by the kind and not by a 5xx; the transport phases are
        // the client's own, and `Body` earns the retry on a predict's
        // idempotence rather than on a claim that nothing ran.
        let undone: Vec<(String, anyhow::Error)> =
            [WORKER_DIED_KIND, REQUEST_INCOMPLETE_KIND, BODY_BUDGET_KIND]
                .into_iter()
                .map(|kind| (kind.to_string(), typed_failure(Some(kind))))
                .chain(
                    [
                        TransportPhase::Connect,
                        TransportPhase::Send,
                        TransportPhase::Headers,
                        TransportPhase::Body,
                    ]
                    .into_iter()
                    .map(|phase| (format!("transport {phase:?}"), transport_failure(phase))),
                )
                .collect();
        for (label, err) in &undone {
            assert!(is_unit_agnostic_failure(err), "{label} must skip isolation");
            assert_eq!(
                classify_item_failure(err, false),
                InferenceRecovery::Requeue,
                "{label} left the item's work undone"
            );
            assert_eq!(
                classify_item_failure(err, true),
                InferenceRecovery::Fail,
                "{label}: the one-shot budget is per item"
            );
        }
        assert!(
            !inference_failure(&transport_failure(TransportPhase::Body))
                .expect("typed")
                .is_unattempted(),
            "the body phase re-queues without ever claiming nothing ran"
        );

        // Everything else is a plain failure, and the retry is bought by the
        // kind and never by the status: an untyped 4xx is not evidence that
        // the request went unattempted.
        for (label, err) in [
            ("a typed failure with no kind", typed_failure(None)),
            ("an untyped error", anyhow::anyhow!("connection reset")),
            ("an untyped 400", untyped_bad_request()),
        ] {
            assert_eq!(
                classify_item_failure(&err, false),
                InferenceRecovery::Fail,
                "{label}"
            );
        }

        // The cooldown aborts whether or not the item has already been
        // re-queued: it is a statement about the model, not about this item.
        for already in [false, true] {
            match classify_item_failure(&typed_failure(Some(LOAD_COOLDOWN_KIND)), already) {
                InferenceRecovery::Abort(reason) => {
                    for expected in [
                        "group/model-a",
                        "2026-09-04T12:00:00Z",
                        "3 consecutive failures",
                        "failed fatally",
                    ] {
                        assert!(reason.contains(expected), "{expected} missing: {reason}");
                    }
                }
                other => panic!("a cooldown must abort the job, got {other:?}"),
            }
        }
    }

    /// A transport failure is never isolated unit by unit: a socket knows
    /// nothing about any work unit, so isolation could only repeat it once per
    /// unit, each carrying the client's own three transport retries.
    #[test]
    fn a_transport_failure_is_never_isolated_unit_by_unit() {
        for phase in [
            crate::inferio_client::TransportPhase::Connect,
            crate::inferio_client::TransportPhase::Send,
            crate::inferio_client::TransportPhase::Headers,
            crate::inferio_client::TransportPhase::Body,
        ] {
            assert!(
                is_unit_agnostic_failure(&transport_failure(phase)),
                "{phase:?} says nothing about any single unit"
            );
        }
        let timeout = anyhow::Error::new(crate::inferio_client::InferenceFailure::parse(
            reqwest::StatusCode::GATEWAY_TIMEOUT,
            None,
            "upstream timed out",
        ))
        .context("inference endpoint failed");
        assert!(is_unit_agnostic_failure(&timeout));
        assert_eq!(
            classify_item_failure(&timeout, false),
            InferenceRecovery::Fail
        );
        assert!(
            !is_unit_agnostic_failure(&untyped_bad_request()),
            "an untyped 400 may well be about the inputs, so isolation still earns its pass"
        );
    }

    /// The typed failure has to survive the context the job path wraps it in,
    /// or the policy above degrades to "everything is a failure".
    #[test]
    fn the_typed_failure_survives_the_context_chain() {
        let err = typed_failure(Some(crate::inferio_client::WORKER_DIED_KIND))
            .context("batch failed and isolation did not recover it")
            .context("inference predict request failed");
        assert_eq!(
            classify_item_failure(&err, false),
            InferenceRecovery::Requeue
        );
    }

    /// The counter that decides `partial`: only failures with no verdict. A
    /// recorded media verdict is a conclusion, not undone work.
    #[test]
    fn unsettled_failures_counts_only_the_failures_nothing_explains() {
        assert_eq!(unsettled_failures(0, 0), 0);
        assert_eq!(unsettled_failures(4, 4), 0, "all media verdicts");
        assert_eq!(unsettled_failures(4, 1), 3);
        assert_eq!(unsettled_failures(4, 0), 4);
        // Impossible counts must not invent a partial job.
        assert_eq!(unsettled_failures(2, 5), 0);
    }

    /// A job the abort stopped is *failed*, not partial: the reason is the
    /// cooldown, and the items it never reached were never attempted.
    #[test]
    fn a_job_abort_records_the_first_reason_only() {
        let abort = JobAbort::default();
        assert!(!abort.is_set());
        abort.set("first".to_string());
        abort.set("second".to_string());
        assert_eq!(abort.reason(), Some("first"));
        assert!(abort.is_set());
    }

    #[tokio::test]
    async fn cancelling_a_job_still_hands_over_its_failure_records() {
        let _test_env = test_data_dir();
        let db = ledger_test_db(
            "extraction_cancel_counts",
            &[(1, "sha_one", "C:/data/1.png")],
        )
        .await;
        let model = image_model();
        let job_id = data_log_job(db, &model).await;
        let counters = Arc::new(Mutex::new(JobCounters {
            total: 3,
            errors: 1,
            processed: 1,
            ..JobCounters::default()
        }));
        note_job_failure(
            &counters,
            "test/clip",
            crate::db::extraction_errors::STAGE_INFERENCE,
            "sha_one",
            true,
            "the worker died".to_string(),
        )
        .await;
        let cleanup = ExtractionCleanup::default();
        let pending = cleanup.arm(db);
        assert!(pending.row.set((job_id, counters)).is_ok());
        let (waiting, mut dropped) = tokio::sync::oneshot::channel::<()>();
        pending.items.lock().await.spawn(async move {
            let _waiting = waiting;
            std::future::pending::<()>().await;
        });
        tokio::time::timeout(Duration::from_secs(5), cleanup.interrupted())
            .await
            .expect("cleanup cancels even a pending item");
        assert!(
            matches!(
                dropped.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)
            ),
            "no submitter can outlive cleanup"
        );
        // The next job may start immediately after this call returns.
        let next = data_log_job(db, &model).await;
        let mut conn = crate::db::open_index_db_read_no_user_data(db)
            .await
            .unwrap();
        let row: (String, i64, i64, i64) = sqlx::query_as(
            "SELECT outcome, errors, total_remaining, (SELECT count(*) FROM data_job_failures) FROM data_log WHERE job_id = ?"
        ).bind(job_id).fetch_one(&mut conn).await.unwrap();
        assert_eq!(
            row,
            (
                crate::db::job_failures::OUTCOME_CANCELLED.to_owned(),
                1,
                2,
                1
            )
        );
        let next_outcome: String =
            sqlx::query_scalar("SELECT outcome FROM data_log WHERE job_id = ?")
                .bind(next)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(next_outcome, OUTCOME_RUNNING);
    }

    #[tokio::test]
    async fn a_truncated_job_audit_is_reported_once_and_only_at_info() {
        let _test_env = test_data_dir();
        let db = ledger_test_db("extraction_audit_cap", &[(1, "sha_one", "C:/data/1.png")]).await;
        let job_id = data_log_job(db, &image_model()).await;
        let owed = MAX_RECORDED_JOB_FAILURES as i64 + 1;
        let counters = Arc::new(Mutex::new(JobCounters {
            total: owed,
            processed: owed,
            errors: owed,
            ..JobCounters::default()
        }));
        for _ in 0..owed {
            note_job_failure(
                &counters,
                "test/clip",
                crate::db::extraction_errors::STAGE_INFERENCE,
                "sha_one",
                true,
                "No response".to_owned(),
            )
            .await;
        }
        let snapshot = {
            let guard = counters.lock().await;
            assert_eq!(guard.failures.len(), MAX_RECORDED_JOB_FAILURES);
            assert_eq!(guard.failures_dropped, 1);
            guard.data_log_update(owed, false, OUTCOME_RUNNING, None)
        };
        let ((), log) = crate::inferio_client::tests::logs_during(async {
            // Cancellation can arrive while a final update is being written.
            // Retaking the counters must not report truncation a second time.
            for _ in 0..2 {
                write_final_job_log(db, job_id, &counters, &snapshot)
                    .await
                    .unwrap();
            }
        })
        .await;
        let reports: Vec<_> = log
            .lines()
            .filter(|line| line.contains("more items failed than the per-job failure audit"))
            .collect();
        assert_eq!(reports.len(), 1, "{log}");
        assert!(
            reports[0].contains("INFO") && reports[0].contains("dropped=1"),
            "{log}"
        );
    }

    #[tokio::test]
    async fn a_failed_terminal_write_cannot_report_a_completed_job() {
        let _test_env = test_data_dir();
        let db = ledger_test_db(
            "extraction_terminal_error",
            &[(1, "sha_one", "C:/data/1.png")],
        )
        .await;
        let model = image_model();
        let job_id = data_log_job(db, &model).await;
        {
            let mut conn = crate::db::open_index_db_write_no_user_data(db)
                .await
                .unwrap();
            sqlx::query("CREATE TRIGGER reject_completion BEFORE UPDATE ON data_log WHEN NEW.completed = 1 BEGIN SELECT RAISE(FAIL, 'reject completion'); END")
                .execute(&mut conn).await.unwrap();
        }
        let counters = Arc::new(Mutex::new(JobCounters::default()));
        let update = counters
            .lock()
            .await
            .data_log_update(0, true, OUTCOME_COMPLETED, None);
        let err = write_final_job_log(db, job_id, &counters, &update)
            .await
            .unwrap_err();
        finalize_unfinished_job(db, job_id, &counters, 1, err.detail()).await;
        let mut conn = crate::db::open_index_db_read_no_user_data(db)
            .await
            .unwrap();
        let outcome: String = sqlx::query_scalar("SELECT outcome FROM data_log WHERE job_id = ?")
            .bind(job_id)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(outcome, OUTCOME_FAILED);
    }

    fn image_model() -> ModelMetadata {
        let mut model = test_model("items", true);
        model.setter_name = "test/clip".to_string();
        model
    }

    async fn seed_ledger_fixture(conn: &mut sqlx::SqliteConnection, files: &[(i64, &str, &str)]) {
        sqlx::query(
            "INSERT INTO file_scans (id, start_time, path) \
             VALUES (1, '2026-01-01T00:00:00', 'C:/data')",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        for (id, sha256, path) in files {
            sqlx::query(
                "INSERT INTO items (id, sha256, md5, type, time_added) \
                 VALUES (?, ?, ?, 'image/png', '2026-01-01T00:00:00')",
            )
            .bind(id)
            .bind(sha256)
            .bind(format!("md5_{sha256}"))
            .execute(&mut *conn)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO files (id, sha256, item_id, path, filename, last_modified, \
                 scan_id, available) VALUES (?, ?, ?, ?, 'f.png', '2026-01-01T00:00:00', 1, 1)",
            )
            .bind(id)
            .bind(sha256)
            .bind(id)
            .bind(path)
            .execute(&mut *conn)
            .await
            .unwrap();
        }
        sqlx::query("INSERT INTO setters (id, name) VALUES (1, 'test/clip')")
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    /// The item ids the model's work query currently selects.
    async fn work_query_items(
        conn: &mut sqlx::SqliteConnection,
        model: &ModelMetadata,
    ) -> Vec<i64> {
        work_query_column(conn, model, "item_id").await
    }

    /// One key column of everything the model's work query currently selects.
    async fn work_query_column(
        conn: &mut sqlx::SqliteConnection,
        model: &ModelMetadata,
        column: &str,
    ) -> Vec<i64> {
        let pql = build_job_pql(&SystemConfig::default(), model).unwrap();
        let compiled = compile_pql_select(pql).unwrap();
        let mut query = sqlx::query(sqlx::AssertSqlSafe(compiled.sql.as_str()));
        query = bind_params(query, &compiled.params).unwrap();
        let rows = query
            .fetch_all(&mut *conn)
            .await
            .expect("the work query must be valid SQLite");
        let mut ids: Vec<i64> = rows
            .iter()
            .map(|row| row.try_get::<i64, _>(column).unwrap())
            .collect();
        ids.sort_unstable();
        ids
    }

    /// A migrated on-disk index database seeded with `files`, which is what the
    /// writer actor (and so every ledger write path) needs.
    async fn ledger_test_db(name: &'static str, files: &[(i64, &str, &str)]) -> &'static str {
        let user_db = format!("{name}_user");
        crate::db::migrations::migrate_databases_on_disk(Some(name), Some(&user_db))
            .await
            .expect("migrate test databases");
        let mut conn = crate::db::open_index_db_write_no_user_data(name)
            .await
            .unwrap();
        seed_ledger_fixture(&mut conn, files).await;
        name
    }

    fn image_item(item_id: i64, sha256: &str, path: &str) -> JobInputData {
        JobInputData {
            file_id: item_id,
            item_id,
            path: path.to_string(),
            sha256: sha256.to_string(),
            md5: format!("md5_{sha256}"),
            last_modified: "2026-01-01T00:00:00".to_string(),
            item_type: "image/png".to_string(),
            duration: None,
            content_end_ms: None,
            audio_tracks: None,
            video_tracks: None,
            subtitle_tracks: None,
            width: None,
            height: None,
            data_id: None,
            text: None,
        }
    }

    async fn prepare_for_verdict(
        index_db: &str,
        model: &ModelMetadata,
        item: JobInputData,
    ) -> ApiResult<PreparedItem> {
        let slots = Arc::new(Semaphore::new(1));
        let abort = JobAbort::default();
        let mut budget = ItemBudget::new(&slots, 1, &abort);
        input_handlers::prepare_item(index_db, model, item, true, &mut budget).await
    }

    #[tokio::test]
    async fn still_image_whole_and_md5_share_space_until_the_last_body_clone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("small.png");
        image::DynamicImage::new_rgb8(8, 8).save(&path).unwrap();
        let original = std::fs::read(&path).unwrap();
        assert!(original.len() < 1024);
        let item = image_item(1, "one", path.to_str().unwrap());
        let slots = Arc::new(Semaphore::new(2));
        let abort = JobAbort::default();
        let mut bodies = Vec::new();
        for handler in ["image_frames", "md5_image"] {
            let mut model = image_model();
            model.input_handler = handler.into();
            let mut budget = ItemBudget::new(&slots, 2, &abort);
            let mut prepared =
                input_handlers::prepare_item("unused", &model, item.clone(), true, &mut budget)
                    .await
                    .unwrap();
            if handler == "md5_image" {
                assert_eq!(prepared.inputs[0].data["md5"], "md5_one");
            }
            let Some(InferenceFile::Bytes(raw)) = &prepared.inputs[0].file else {
                panic!()
            };
            let ptr = raw.as_ptr() as usize;
            assert!(budget.finish(&mut prepared.inputs).await.unwrap().is_none());
            let Some(InferenceFile::Bytes(bytes)) = &prepared.inputs[0].file else {
                panic!()
            };
            assert_eq!(ptr, bytes.as_ptr() as usize);
            assert_eq!(bytes.as_ref(), original.as_slice());
            bodies.push(bytes.slice(..1));
        }
        assert_eq!(slots.available_permits(), 0);
        let retry = bodies[0].clone();
        drop(bodies);
        assert_eq!(slots.available_permits(), 1);
        drop(retry);
        assert_eq!(slots.available_permits(), 2);
    }

    #[tokio::test]
    async fn still_image_slices_share_one_reduced_charge_even_with_identical_pixels() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wide.png");
        image::DynamicImage::new_rgba8(100, 10).save(&path).unwrap();
        let mut item = image_item(1, "wide", path.to_str().unwrap());
        // The stale index would have sent this whole.
        item.width = Some(64);
        item.height = Some(64);
        let mut model = image_model();
        model.input_handler_opts.insert(
            "slice_settings".into(),
            serde_json::json!({"minimum_size": 32}),
        );
        let slots = Arc::new(Semaphore::new(8));
        let abort = JobAbort::default();
        let mut budget = ItemBudget::new(&slots, 8, &abort);
        let mut prepared = input_handlers::prepare_item("unused", &model, item, true, &mut budget)
            .await
            .unwrap();
        assert_eq!(prepared.inputs.len(), 4);
        assert_eq!(slots.available_permits(), 0);
        let retained = input_memory_kib(&prepared.inputs) as usize;
        assert!(retained < 8);
        assert!(budget.finish(&mut prepared.inputs).await.unwrap().is_none());
        let retry = prepared.inputs[3].clone();
        drop(prepared);
        assert_eq!(slots.available_permits(), 8 - retained);
        drop(retry);
        assert_eq!(slots.available_permits(), 8);
    }

    #[tokio::test]
    async fn still_image_stopped_while_waiting_does_not_read_a_bad_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invalid.png");
        std::fs::write(&path, b"invalid").unwrap();
        let item = image_item(1, "bad", path.to_str().unwrap());
        let slots = Arc::new(Semaphore::new(1));
        let abort = JobAbort::default();
        // A different input handler booked its data after loading.
        let mut other = [InferenceInput::new(
            Value::Null,
            Some(InferenceFile::Bytes(vec![1].into())),
        )];
        let held = ItemBudget::new(&slots, 1, &abort)
            .finish(&mut other)
            .await
            .unwrap();
        let mut budget = ItemBudget::new(&slots, 1, &abort);
        let model = image_model();
        let mut waiting = Box::pin(input_handlers::prepare_item(
            "unused",
            &model,
            item,
            true,
            &mut budget,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut waiting)
                .await
                .is_err()
        );
        abort.freeze();
        drop(held);
        assert!(waiting.await.unwrap().inputs.is_empty());
        assert_eq!(slots.available_permits(), 1);
    }

    /// Real multipart requests, job accounting and SQLite output. A proxy
    /// change or a recovered endpoint must make the next run sufficient.
    #[tokio::test]
    async fn a_partial_outage_leaves_only_unwritten_items_for_the_next_run() {
        use axum::{
            Router,
            http::StatusCode,
            routing::{get, post},
        };
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

        let _test_env = test_data_dir();
        let files = [
            (1, "survivor", "C:/data/1.png"),
            (2, "oversize", "C:/data/2.png"),
            (3, "timeout", "C:/data/3.png"),
            (4, "crashes", "C:/data/4.png"),
            (5, "freeze", "C:/data/5.png"),
            (6, "pending", "C:/data/6.png"),
        ];
        let db = ledger_test_db("extraction_partial_outage", &files).await;
        let mut model = image_model();
        model.input_handler = "md5".into();
        model.output_type = "clip".into();
        let recovered = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let health = Arc::clone(&recovered);
        let ready = Arc::clone(&recovered);
        let seen = Arc::clone(&calls);
        let one_by_one = Arc::new(AtomicUsize::new(0));
        let single = Arc::clone(&one_by_one);
        let app = Router::new()
            .route(
                "/api/inference/health",
                get(move || {
                    let ready = health.load(SeqCst);
                    async move {
                        if ready {
                            StatusCode::OK
                        } else {
                            StatusCode::BAD_GATEWAY
                        }
                    }
                }),
            )
            .route(
                "/api/inference/predict/test/clip",
                post(move |uri: axum::http::Uri, body: axum::body::Bytes| {
                    let attempt = seen.fetch_add(1, SeqCst);
                    if uri
                        .query()
                        .is_some_and(|query| query.contains("max_batch=1"))
                    {
                        single.fetch_add(1, SeqCst);
                    }
                    let ready = ready.load(SeqCst);
                    async move {
                        let text = String::from_utf8_lossy(&body);
                        let json = [(axum::http::header::CONTENT_TYPE, "application/json")];
                        if !ready {
                            if attempt == 0 || text.contains("md5_crashes") {
                                return (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    json,
                                    r#"{"detail":{"kind":"worker_died","message":"PRIVATE"}}"#,
                                );
                            }
                            if text.contains("md5_oversize") {
                                return (
                                    StatusCode::PAYLOAD_TOO_LARGE,
                                    json,
                                    "<html>PRIVATE</html>",
                                );
                            }
                            if text.contains("md5_timeout") {
                                return (StatusCode::GATEWAY_TIMEOUT, json, "<html>PRIVATE</html>");
                            }
                            if text.contains("md5_freeze") {
                                return std::future::pending().await;
                            }
                        }
                        (StatusCode::OK, json, r#"{"outputs":[[1.0]]}"#)
                    }
                }),
            );
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = crate::inferio_client::tests::health_checked_client(
            &url,
            crate::inferio_client::Transport::Http11,
        )
        .await;
        let pool = InferencePool::new(vec![crate::config::InferenceEndpointConfig {
            base_url: url,
            weight: 1.0,
            use_for_jobs: true,
        }])
        .unwrap();
        let mut remaining = vec![1, 2, 3, 4, 5, 6];
        for rerun in [false, true] {
            if rerun {
                recovered.store(true, SeqCst);
                tokio::time::timeout(Duration::from_secs(5), async {
                    while client.frozen_after_recheck().await.is_some() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
            }
            let job_id = data_log_job(db, &model).await;
            let total = remaining.len() as i64;
            let counters = Arc::new(Mutex::new(JobCounters {
                total,
                ..Default::default()
            }));
            let abort = JobAbort::default();
            for id in remaining {
                let (_, sha, path) = files[id as usize - 1];
                let mut selected = model.clone();
                if !rerun && id == 6 {
                    // A loader that got its permit after the frozen verdict
                    // must not even call prepare_item on this unknown handler.
                    assert!(abort.is_set());
                    selected.input_handler = "must-not-prepare".into();
                }
                let result = tokio::time::timeout(
                    Duration::from_secs(6),
                    process_item(
                        db,
                        &selected,
                        job_id,
                        image_item(id, sha, path),
                        None,
                        &pool,
                        Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap(),
                        &Arc::new(Semaphore::new(1024)),
                        1024,
                        &Arc::new(UnitBudget::new(64)),
                        64,
                        None,
                        Arc::clone(&counters),
                        total,
                        &Default::default(),
                        false,
                        &abort,
                    ),
                )
                .await
                .expect("bounded recovery");
                assert_eq!(
                    result.is_err(),
                    !rerun && (2..=5).contains(&id),
                    "item {id}: {result:?}"
                );
            }
            let mut conn = crate::db::open_index_db_read_no_user_data(db)
                .await
                .unwrap();
            remaining = work_query_items(&mut conn, &model).await;
            let update = {
                let guard = counters.lock().await;
                let failure = classify_extraction_job_failure(
                    guard.processed,
                    guard.errors,
                    guard.input_errors,
                );
                if rerun {
                    assert!(remaining.is_empty());
                    assert_eq!(
                        (guard.processed, guard.errors, guard.requeued_items),
                        (5, 0, 0)
                    );
                    assert_eq!(calls.load(SeqCst), 12, "one request per remaining item");
                } else {
                    assert_eq!(remaining, [2, 3, 4, 5, 6]);
                    assert_eq!(
                        (guard.processed, guard.errors, guard.requeued_items),
                        (5, 4, 2)
                    );
                    assert_eq!(calls.load(SeqCst), 7, "only worker deaths are requeued");
                    assert_eq!(one_by_one.load(SeqCst), 2, "each one input at a time");
                    assert_eq!(guard.failures.len(), 4);
                    assert!(
                        guard
                            .failures
                            .iter()
                            .all(|row| !row.error.contains("PRIVATE"))
                    );
                    assert!(guard.failures[0].error.contains("413"));
                    assert!(guard.failures[1].error.contains("504"));
                    assert!(guard.failures[2].requeued);
                    assert!(systemic_failure_reason(&guard).contains("413"));
                }
                job_ending(&guard, failure, &abort, remaining.len() as i64)
            };
            assert_eq!(
                update.outcome,
                if rerun {
                    OUTCOME_COMPLETED
                } else {
                    OUTCOME_PARTIAL
                }
            );
            write_final_job_log(db, job_id, &counters, &update)
                .await
                .unwrap();
            let stored: (String, i64, i64) = sqlx::query_as(
                "SELECT outcome, errors, total_remaining FROM data_log WHERE job_id = ?",
            )
            .bind(job_id)
            .fetch_one(&mut conn)
            .await
            .unwrap();
            assert_eq!(
                stored,
                (
                    update.outcome.to_owned(),
                    update.errors,
                    update.total_remaining
                )
            );
        }
        for (id, _, _) in files {
            assert_eq!(
                stored_indices(db, "clip", id).await,
                [0],
                "no duplicate output for {id}"
            );
        }
    }

    /// One bad moment of the model costs no item: a load that fails and the
    /// pause after it are waited out. A long pause is not, nor a fifth try.
    #[tokio::test]
    async fn a_failed_load_is_tried_again() {
        use axum::{Router, http::StatusCode, http::header, routing::post};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

        const FAILED: &str = r#"{"detail":"Failed to load model: no memory"}"#;
        const PAUSED: &str = r#"{"detail":{"kind":"load_cooldown","message":"wait"}}"#;
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let app = Router::new().route(
            "/api/inference/predict/test/clip",
            post(move || {
                let (status, pause, body) = match seen.fetch_add(1, SeqCst) {
                    0 => (StatusCode::INTERNAL_SERVER_ERROR, "", FAILED),
                    1 => (StatusCode::SERVICE_UNAVAILABLE, "1", PAUSED),
                    2 => (StatusCode::OK, "", r#"{"outputs":[[1.0]]}"#),
                    _ => (StatusCode::SERVICE_UNAVAILABLE, "300", PAUSED),
                };
                let json = (header::CONTENT_TYPE, "application/json");
                async move { (status, [json, (header::RETRY_AFTER, pause)], body) }
            }),
        );
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let pool = InferencePool::new(vec![crate::config::InferenceEndpointConfig {
            base_url,
            weight: 1.0,
            use_for_jobs: true,
        }])
        .unwrap();
        let abort = JobAbort::default();
        let item = async || {
            run_item_inference(
                "test/clip",
                &pool,
                &Arc::new(UnitBudget::new(64)),
                64,
                None,
                &[InferenceInput::new(serde_json::json!({}), None)],
                &Arc::new(Mutex::new(JobCounters::default())),
                &abort,
                &mut false,
                &mut false,
            )
            .await
        };
        assert!(item().await.unwrap().is_some());
        assert_eq!(calls.load(SeqCst), 3);
        assert!(!abort.is_set());
        let started = std::time::Instant::now();
        assert!(item().await.unwrap().is_none());
        assert!(abort.is_set() && started.elapsed() < Duration::from_secs(2));

        let failed = crate::inferio_client::InferenceFailure::parse(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            None,
            FAILED,
        );
        let failed = anyhow::Error::new(failed).context("on all endpoints");
        let secs = |n| Some(PAUSE_SECOND * n);
        let silent = anyhow::Error::new(crate::inferio_client::PeerFrozen);
        let mut tries = [0; 2];
        for wait in std::iter::repeat_n(secs(10), 9).chain([None]) {
            assert_eq!(retry_wait(&silent, &mut tries, true), wait);
        }
        for wait in [secs(3), secs(5), secs(9), None] {
            assert_eq!(retry_wait(&failed, &mut tries, true), wait);
        }
        assert_eq!(retry_wait(&typed_failure(None), &mut [0; 2], true), None);
        // A card that filled up during the job may be free again in a minute.
        // A model too large for it fails as fast as any other at the start.
        let full = r#"{"detail":"Failed to load model: CUDA out of memory"}"#;
        let status = StatusCode::INTERNAL_SERVER_ERROR;
        let full = crate::inferio_client::InferenceFailure::parse(status, None, full);
        let full = anyhow::Error::new(full);
        let mut tries = [0; 2];
        for wait in [3, 5, 9, 17, 33, 65].map(secs).into_iter().chain([None]) {
            assert_eq!(retry_wait(&full, &mut tries, true), wait);
        }
        assert_eq!(retry_wait(&full, &mut [0, 3], false), None);
    }

    /// The cooldown that repeated crashes start stops the job. An item the
    /// worker died on is listed, and noted once for the next job's order, even
    /// with two rows of it (the second here). One that
    /// was not tried is neither, nor is one that succeeded on its second try.
    #[tokio::test]
    async fn items_the_worker_died_on_are_noted_even_when_the_job_stops() {
        use axum::{Router, http::StatusCode, routing::post};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

        const DIED: &str = r#"{"detail":{"kind":"worker_died","message":"gone"}}"#;
        const COOLDOWN: &str = r#"{"detail":{"kind":"load_cooldown","message":"wait"}}"#;
        let _test_env = test_data_dir();
        let rows = [
            (1, "recovers", "C:/data/1.png"),
            (2, "crashes", "C:/data/2.png"),
            (2, "crashes", "C:/data/2.png"),
            (3, "crashed_last", "C:/data/3.png"),
            (4, "untried", "C:/data/4.png"),
        ];
        let files = [rows[0], rows[1], rows[3], rows[4]];
        let db = ledger_test_db("extraction_worker_deaths", &files).await;
        let mut model = image_model();
        model.input_handler = "md5".into();
        model.output_type = "clip".into();
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/api/inference/predict/test/clip",
            post(move || {
                let (status, body) = match calls.fetch_add(1, SeqCst) {
                    0 | 2..=6 => (StatusCode::INTERNAL_SERVER_ERROR, DIED),
                    1 => (StatusCode::OK, r#"{"outputs":[[1.0]]}"#),
                    _ => (StatusCode::SERVICE_UNAVAILABLE, COOLDOWN),
                };
                let json = [(axum::http::header::CONTENT_TYPE, "application/json")];
                async move { (status, json, body) }
            }),
        );
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let pool = InferencePool::new(vec![crate::config::InferenceEndpointConfig {
            base_url: url,
            weight: 1.0,
            use_for_jobs: true,
        }])
        .unwrap();
        for run in 1..=2 {
            let job_id = data_log_job(db, &model).await;
            let counters = Arc::new(Mutex::new(JobCounters::default()));
            let abort = JobAbort::default();
            // The second job meets only the cooldown: nothing was tried.
            for (id, sha, path) in rows {
                let _ = process_item(
                    db,
                    &model,
                    job_id,
                    image_item(id, sha, path),
                    None,
                    &pool,
                    Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap(),
                    &Arc::new(Semaphore::new(1024)),
                    1024,
                    &Arc::new(UnitBudget::new(64)),
                    64,
                    None,
                    Arc::clone(&counters),
                    4,
                    &Default::default(),
                    false,
                    &abort,
                )
                .await;
            }
            assert!(abort.is_set());
            let listed: Vec<String> = counters
                .lock()
                .await
                .failures
                .iter()
                .map(|failure| failure.item_sha256.clone())
                .collect();
            let expected: &[&str] = if run == 1 {
                &["crashes", "crashes", "crashed_last"]
            } else {
                &[]
            };
            assert_eq!(listed, expected, "run {run}");
            let mut conn = crate::db::open_index_db_read_no_user_data(db)
                .await
                .unwrap();
            let noted = crate::db::worker_deaths::for_setter(&mut conn, &model.setter_name)
                .await
                .unwrap();
            assert_eq!(noted, [(2, 1), (3, 1)].into());
        }
        note_worker_death(db, &model, 3).await;
        let mut conn = crate::db::open_index_db_read_no_user_data(db)
            .await
            .unwrap();
        let noted = crate::db::worker_deaths::for_setter(&mut conn, &model.setter_name)
            .await
            .unwrap();
        assert_eq!(noted, [(2, 1), (3, 2)].into());
        forget_worker_deaths(db, &model, vec![1, 3]).await;
        let noted = crate::db::worker_deaths::for_setter(&mut conn, &model.setter_name)
            .await
            .unwrap();
        assert_eq!(noted, [(2, 1)].into());
    }

    // End to end for a confirmed verdict: an unparseable header is `input`,
    // the record lands with the item's mime type, and the work query stops
    // offering the item.
    #[tokio::test]
    async fn a_corrupt_image_lands_in_the_ledger_and_leaves_the_work_query() {
        let dir = tempfile::TempDir::new().unwrap();
        let corrupt = dir.path().join("corrupt.png");
        std::fs::write(&corrupt, b"this is definitely not a PNG").unwrap();
        let healthy = dir.path().join("healthy.png");
        std::fs::write(&healthy, b"also not a PNG, but never attempted").unwrap();

        let mut dbs = crate::db::migrations::setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed_ledger_fixture(
            conn,
            &[
                (1, "sha_corrupt", corrupt.to_string_lossy().as_ref()),
                (2, "sha_other", healthy.to_string_lossy().as_ref()),
            ],
        )
        .await;

        let model = image_model();
        assert_eq!(
            work_query_items(conn, &model).await,
            vec![1, 2],
            "both items are work before anything failed"
        );

        let err = prepare_for_verdict(
            "unused",
            &model,
            image_item(1, "sha_corrupt", corrupt.to_string_lossy().as_ref()),
        )
        .await
        .expect_err("an unparseable header must fail the item");
        assert_eq!(err.kind(), ApiErrorKind::Input);
        assert_eq!(err.skip_after(), SKIP_AFTER_CONFIRMED);

        let record = failure_record(&model, 7, STAGE_PREPARE, "sha_corrupt", &err);
        upsert_extraction_error(conn, &record).await.unwrap();

        let (stage, class, attempts, mime, job): (String, String, i64, String, Option<i64>) =
            sqlx::query_as(
                "SELECT stage, error_class, attempts, mime_type, last_job_id \
                 FROM item_extraction_errors",
            )
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            (stage.as_str(), class.as_str(), attempts, mime.as_str(), job),
            (STAGE_PREPARE, "input", 1, "image/png", Some(7))
        );

        assert_eq!(
            work_query_items(conn, &model).await,
            vec![2],
            "a confirmed verdict takes the item out of the work query"
        );
    }

    // What the work query's anti-join does with a ledger row: the ambiguous
    // threshold costs one confirmation re-attempt in a *later* run, a verdict
    // belongs to one (item, setter) pair, and — since the ledger keys on the
    // item while a file-target query yields file rows — it takes every file of
    // that item out. Each phase gets its own database.
    #[tokio::test]
    async fn the_work_query_anti_join_matches_the_ledger() {
        // The confirmation ladder. The upsert dedups on `last_job_id`, so a
        // second failure inside the same job cannot confirm the verdict.
        let mut dbs = crate::db::migrations::setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed_ledger_fixture(conn, &[(1, "sha_one", "C:/data/1.png")]).await;
        let model = image_model();
        let err = ApiError::input_unconfirmed("ffmpeg exited 1");
        assert_eq!(err.skip_after(), SKIP_AFTER_AMBIGUOUS);
        let mut record = failure_record(&model, 1, STAGE_PREPARE, "sha_one", &err);
        for (job, expected, label) in [
            (None, vec![1], "one failure does not settle it"),
            (
                Some(1),
                vec![1],
                "the same job cannot confirm its own verdict",
            ),
            (Some(2), vec![], "the second run confirms it"),
        ] {
            if let Some(job) = job {
                record.job_id = Some(job);
            }
            upsert_extraction_error(conn, &record).await.unwrap();
            assert_eq!(work_query_items(conn, &model).await, expected, "{label}");
        }

        // A verdict belongs to one (item, setter) pair.
        let mut dbs = crate::db::migrations::setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed_ledger_fixture(conn, &[(1, "sha_one", "C:/data/1.png")]).await;
        sqlx::query("INSERT INTO setters (id, name) VALUES (2, 'test/tagger')")
            .execute(&mut *conn)
            .await
            .unwrap();
        let mut tagger = image_model();
        tagger.setter_name = "test/tagger".to_string();
        let record = failure_record(
            &tagger,
            1,
            STAGE_PREPARE,
            "sha_one",
            &ApiError::input("bad"),
        );
        upsert_extraction_error(conn, &record).await.unwrap();
        assert!(
            work_query_items(conn, &tagger).await.is_empty(),
            "the setter that recorded the verdict does stop seeing the item"
        );
        assert_eq!(
            work_query_items(conn, &image_model()).await,
            vec![1],
            "another setter's verdict says nothing about this one's work"
        );

        // One item-keyed verdict removes every file row of that item.
        let mut dbs = crate::db::migrations::setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        let files = [
            (1, "sha_one", "C:/data/1.png"),
            (2, "sha_two", "C:/data/2.png"),
        ];
        seed_ledger_fixture(conn, &files).await;
        // A second path for the same item (a hardlink or a copy).
        sqlx::query(
            "INSERT INTO files (id, sha256, item_id, path, filename, last_modified, \
             scan_id, available) \
             VALUES (3, 'sha_one', 1, 'C:/data/1-copy.png', 'f.png', '2026-01-01T00:00:00', 1, 1)",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        let mut model = image_model();
        model.target_entities = vec!["files".to_string()];
        assert_eq!(
            work_query_column(conn, &model, "file_id").await,
            vec![1, 2, 3],
            "every file row is work before anything failed"
        );
        let record = failure_record(&model, 1, STAGE_PREPARE, "sha_one", &ApiError::input("bad"));
        upsert_extraction_error(conn, &record).await.unwrap();
        assert_eq!(
            work_query_column(conn, &model, "file_id").await,
            vec![2],
            "both of that item's file rows go, and only that item's"
        );
    }

    // Prepare-stage classification against the real toolchain. The gateway's
    // own I/O failing says nothing about the media, so nothing is recorded and
    // the item stays selectable; a tool that did its own file I/O produces an
    // *unconfirmed* payload verdict, never `blocked` — the distinction that
    // keeps a missing codec from reading as a missing install.
    #[tokio::test]
    async fn prepare_classifies_io_as_transient_and_a_bad_payload_as_unconfirmed() {
        let dir = tempfile::TempDir::new().unwrap();
        let model = image_model();

        for mime in ["image/png", "image/gif"] {
            let missing = dir.path().join(format!("gone.{}", &mime[6..]));
            let mut item = image_item(1, "sha_one", missing.to_string_lossy().as_ref());
            item.item_type = mime.to_string();
            let err = prepare_for_verdict("unused", &model, item)
                .await
                .expect_err("a missing file must fail the item");
            assert_eq!(
                err.persisted_class(),
                Option::None,
                "{mime}: a read failure is transient and must never be recorded"
            );
        }

        if !crate::media_tools::ffmpeg_available() {
            return; // No toolchain here: the ffmpeg half is unobservable.
        }
        let _test_env = test_data_dir();
        let index_db = ledger_test_db("extraction_ffmpeg_classify", &[]).await;
        let fake_video = dir.path().join("garbage.mp4");
        std::fs::write(&fake_video, b"nothing here is a container").unwrap();
        let mut item = image_item(1, "sha_vid", fake_video.to_string_lossy().as_ref());
        item.item_type = "video/mp4".to_string();
        item.duration = Some(10.0);
        item.video_tracks = Some(1);

        let err = prepare_for_verdict(index_db, &model, item)
            .await
            .expect_err("ffmpeg must reject a file that is not a container");
        assert_eq!(err.kind(), ApiErrorKind::Input);
        assert_eq!(
            err.skip_after(),
            SKIP_AFTER_AMBIGUOUS,
            "a tool that did its own file I/O never settles a verdict alone"
        );
    }

    // The success-path delete gate, which is why it lists all rows rather
    // than the active ones: an item with an active row is not in the work
    // query, so the only row a success can clear is a sub-threshold one. The
    // gate is per-sha256, so an item that owes nothing pays nothing.
    #[tokio::test]
    async fn a_successful_item_clears_its_unconfirmed_row() {
        let _test_env = test_data_dir();
        let files = [(1, "sha_one", "C:/data/1.png")];
        let index_db = ledger_test_db("extraction_clear_unconfirmed", &files).await;
        {
            let mut conn = crate::db::open_index_db_write_no_user_data(index_db)
                .await
                .unwrap();
            // One ambiguous failure: attempts = 1, skip_after = 2.
            let record = failure_record(
                &image_model(),
                1,
                STAGE_PREPARE,
                "sha_one",
                &ApiError::input_unconfirmed("an SMB blip looks like this"),
            );
            upsert_extraction_error(&mut conn, &record).await.unwrap();
        }

        let model = image_model();
        // Computed exactly as the job start does it.
        let ledger_shas = {
            let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
                .await
                .unwrap();
            assert_eq!(
                work_query_items(&mut conn, &model).await,
                vec![1],
                "an unconfirmed verdict leaves the item selectable, which is \
                 how it can succeed at all"
            );
            list_error_sha256s_for_setter(&mut conn, &model.setter_name)
                .await
                .unwrap()
        };
        assert!(
            ledger_shas.contains("sha_one"),
            "the gate must see the sub-threshold row; an active-only query \
             would return nothing here and skip the delete forever"
        );

        // An item outside the set never reaches the writer at all.
        clear_ledger_row(index_db, &model, "sha_absent", &ledger_shas).await;
        clear_ledger_row(index_db, &model, "sha_one", &ledger_shas).await;

        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        assert!(
            list_error_sha256s_for_setter(&mut conn, &model.setter_name)
                .await
                .unwrap()
                .is_empty(),
            "a success wipes the item's slate"
        );
    }

    // A ledger write that fails is a database problem, never a verdict: it
    // must count systemic, or a DB outage soft-completes the job.
    #[tokio::test]
    async fn a_ledger_write_failure_is_systemic() {
        let _test_env = test_data_dir();
        let files = [(1, "sha_one", "C:/data/1.png")];
        let index_db = ledger_test_db("extraction_ledger_write_fails", &files).await;

        // No `setters` row for this name, so the upsert matches nothing.
        let mut model = image_model();
        model.setter_name = "test/never-registered".to_string();
        let (outcome, returned) = record_item_failure(
            index_db,
            &model,
            1,
            STAGE_PREPARE,
            "sha_one",
            "C:/data/1.png",
            &Arc::new(Mutex::new(JobCounters::default())),
            ApiError::input("corrupt"),
        )
        .await;
        assert_eq!(
            outcome,
            ItemOutcome::Failed,
            "an unrecorded failure is not an input verdict"
        );
        assert!(
            returned.is_some(),
            "the item task must propagate the write failure"
        );
    }

    // A missing dependency is input-side, but it is also the one input-side
    // class the user can fix, so the blocker survives into the counters.
    #[tokio::test]
    async fn a_blocked_prepare_failure_counts_input_side() {
        let _test_env = test_data_dir();
        let files = [(1, "sha_one", "C:/data/1.pdf")];
        let index_db = ledger_test_db("extraction_blocked_counts", &files).await;
        let model = image_model();
        let job_id = data_log_job(index_db, &model).await;

        let (outcome, returned) = record_item_failure(
            index_db,
            &model,
            job_id,
            STAGE_PREPARE,
            "sha_one",
            "C:/data/1.pdf",
            &Arc::new(Mutex::new(JobCounters::default())),
            ApiError::blocked(Blocker::Pdfium, "pdfium is not available"),
        )
        .await;
        assert_eq!(
            outcome,
            ItemOutcome::InputFailed {
                blocker: Some(Blocker::Pdfium)
            },
            "a blocked verdict is input-side and carries its dependency"
        );
        assert!(returned.is_none(), "the job continues past a blocked item");

        let counters = Arc::new(Mutex::new(JobCounters::default()));
        finalize_item(
            index_db,
            job_id,
            "application/pdf",
            0,
            outcome,
            Arc::clone(&counters),
            1,
        )
        .await;

        {
            let guard = counters.lock().await;
            assert_eq!((guard.errors, guard.input_errors), (1, 1));
            assert_eq!(guard.blocked_errors, 1);
            assert_eq!(
                guard.blocked.iter().copied().collect::<Vec<_>>(),
                vec![Blocker::Pdfium],
                "the job must be able to name what has to be installed"
            );
        }

        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        let (errors, input_errors): (i64, i64) =
            sqlx::query_as("SELECT errors, input_errors FROM data_log WHERE id = ?")
                .bind(job_id)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(
            (errors, input_errors),
            (1, 1),
            "job history shows the split without a join"
        );
    }

    // The anti-join shape the work query depends on: the failure CTE is LEFT
    // JOINed, required to be NULL, and selects only already-active verdicts.
    #[test]
    fn the_work_query_anti_joins_the_active_ledger_rows() {
        let model = image_model();
        let pql = build_job_pql(&SystemConfig::default(), &model).unwrap();
        let sql = compile_pql_select(pql).unwrap().sql;
        assert!(sql.contains("item_extraction_errors"), "{sql}");
        assert!(
            sql.contains(r#""attempts" >= "item_extraction_errors"."skip_after""#),
            "the threshold must be part of the filter: {sql}"
        );
        assert!(sql.contains("_FailedFor"), "{sql}");
        assert!(
            sql.contains("LEFT JOIN") && sql.contains("IS NULL"),
            "the filter must be composed as an anti-join: {sql}"
        );
    }

    // Auto-heal, minus the probe (a real binding/spawn, which is why the
    // clearing takes its results as an argument).
    #[tokio::test]
    async fn healing_clears_only_the_dependencies_that_came_back() {
        let _test_env = test_data_dir();
        let files = [
            (1, "sha_pdf", "C:/data/1.pdf"),
            (2, "sha_vid", "C:/data/2.mp4"),
        ];
        let index_db = ledger_test_db("extraction_heal_blocked", &files).await;
        {
            let mut conn = crate::db::open_index_db_write_no_user_data(index_db)
                .await
                .unwrap();
            for (sha256, blocker) in [("sha_pdf", Blocker::Pdfium), ("sha_vid", Blocker::Ffmpeg)] {
                let err = ApiError::blocked(blocker, "dependency missing");
                let record = failure_record(&image_model(), 1, STAGE_PREPARE, sha256, &err);
                upsert_extraction_error(&mut conn, &record).await.unwrap();
            }
        }

        assert_eq!(
            heal_blocked(index_db, Vec::new()).await.unwrap(),
            0,
            "nothing probed present means no write at all"
        );
        assert_eq!(
            heal_blocked(index_db, vec![Blocker::Pdfium]).await.unwrap(),
            1
        );

        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        assert_eq!(
            list_distinct_blockers(&mut conn).await.unwrap(),
            vec![Blocker::Ffmpeg],
            "the dependency that is still missing keeps its rows"
        );
    }

    // ------------------------------------------------------------------
    // Worker-reported per-item errors (docs/failed-media-retry-design.md,
    // "Batch isolation and the worker protocol").
    // ------------------------------------------------------------------

    fn slot(index: usize, class: SlotErrorClass) -> PredictSlotError {
        PredictSlotError {
            index,
            class,
            message: "Unreadable image: truncated".to_string(),
        }
    }

    // The verdict rules, in one place. Class is decided *before* arity:
    // proceeding past a transient slot would mark the item processed and
    // delete the retry the worker asked for. And for a text-entity model one
    // input is one segment while the ledger keys on the item, so the same
    // all-input verdict stays transient there.
    #[test]
    fn slot_error_classification_covers_the_whole_grid() {
        use SlotErrorClass::{Input, Transient};
        let want =
            |total, errors: &[(usize, SlotErrorClass)], text_entity, expected, case: &str| {
                let errors: Vec<_> = errors.iter().map(|(i, c)| slot(*i, *c)).collect();
                let got = classify_slot_errors(total, &errors, text_entity);
                let seen = match &got {
                    SlotVerdict::Proceed => "proceed",
                    SlotVerdict::Transient(_) => "transient",
                    SlotVerdict::InputMedia(_) => "input-media",
                };
                assert_eq!(seen, expected, "{case}: got {got:?}");
            };
        want(4, &[], false, "proceed", "no errors");
        want(
            4,
            &[(1, Input)],
            false,
            "proceed",
            "a partial input failure",
        );
        want(
            2,
            &[(0, Input), (1, Input)],
            false,
            "input-media",
            "all input",
        );
        want(
            1,
            &[(0, Input)],
            false,
            "input-media",
            "one input, same rule",
        );
        want(1, &[(0, Input)], true, "transient", "a text-entity model");
        want(1, &[(0, Transient)], false, "transient", "a lone transient");
        want(
            2,
            &[(0, Transient)],
            false,
            "transient",
            "class before arity",
        );
        want(
            4,
            &[(1, Transient)],
            false,
            "transient",
            "a partial transient",
        );
        want(
            2,
            &[(0, Input), (1, Transient)],
            false,
            "transient",
            "mixed",
        );
        want(
            4,
            &[(1, Input), (2, Transient)],
            false,
            "transient",
            "part mixed",
        );

        // The summary names the scope, the deciding class and the worker's own
        // text, since it is the ledger's audit line.
        let SlotVerdict::InputMedia(detail) =
            classify_slot_errors(2, &[slot(0, Input), slot(1, Input)], false)
        else {
            panic!("expected an input-media verdict");
        };
        assert!(detail.contains("all 2 inputs"), "{detail}");
        assert!(
            detail.contains("truncated"),
            "the worker's own text: {detail}"
        );
        let SlotVerdict::Transient(detail) =
            classify_slot_errors(4, &[slot(1, Input), slot(2, Transient)], false)
        else {
            panic!("a partial mix with a transient slot must stay transient");
        };
        assert!(
            detail.contains("2 of 4 inputs") && detail.contains("transient"),
            "the scope and the class that decided it: {detail}"
        );
        let SlotVerdict::Transient(detail) = classify_slot_errors(1, &[slot(0, Input)], true)
        else {
            panic!("a text-entity verdict must not be persisted");
        };
        assert!(detail.contains("text-entity"), "{detail}");

        // And the text-entity discriminator is the work query's own.
        assert!(targets_text_entity(&test_model("text", true)));
        assert!(!targets_text_entity(&test_model("items", true)));
        assert!(!targets_text_entity(&test_model("files", true)));
    }

    // The inference-stage half of the ledger: a worker verdict lands as
    // `stage = 'inference'`, class `input`, confirmed at one attempt, counts
    // input-side, and takes the item out of the work query.
    #[tokio::test]
    async fn a_worker_input_verdict_lands_in_the_ledger_at_the_inference_stage() {
        let _test_env = test_data_dir();
        let files = [(1, "sha_one", "C:/data/1.png")];
        let index_db = ledger_test_db("extraction_worker_verdict", &files).await;
        let model = image_model();
        let job_id = data_log_job(index_db, &model).await;

        let SlotVerdict::InputMedia(detail) = classify_slot_errors(
            1,
            &[slot(0, SlotErrorClass::Input)],
            targets_text_entity(&model),
        ) else {
            panic!("expected an input-media verdict");
        };
        let (outcome, returned) = record_item_failure(
            index_db,
            &model,
            job_id,
            crate::db::extraction_errors::STAGE_INFERENCE,
            "sha_one",
            "C:/data/1.png",
            &Arc::new(Mutex::new(JobCounters::default())),
            ApiError::input(detail),
        )
        .await;
        assert_eq!(outcome, ItemOutcome::InputFailed { blocker: None });
        assert!(returned.is_none(), "the job continues past bad media");

        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        let (stage, class, skip_after, attempts, error): (String, String, i64, i64, String) =
            sqlx::query_as(
                "SELECT stage, error_class, skip_after, attempts, error \
                 FROM item_extraction_errors",
            )
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            (stage.as_str(), class.as_str(), skip_after, attempts),
            (
                crate::db::extraction_errors::STAGE_INFERENCE,
                "input",
                SKIP_AFTER_CONFIRMED,
                1
            )
        );
        assert!(
            error.contains("truncated"),
            "the worker's text is audit: {error}"
        );
        assert!(
            work_query_items(&mut conn, &model).await.is_empty(),
            "the item leaves the work query"
        );

        let counters = Arc::new(Mutex::new(JobCounters::default()));
        finalize_item(
            index_db,
            job_id,
            "image/png",
            1,
            outcome,
            Arc::clone(&counters),
            1,
        )
        .await;
        let guard = counters.lock().await;
        assert_eq!((guard.errors, guard.input_errors), (1, 1));
        assert_eq!(
            guard.blocked_errors, 0,
            "a worker verdict blocks on nothing"
        );
    }

    fn json_response(values: Vec<Value>, errors: Vec<PredictSlotError>) -> PredictResponse {
        PredictResponse {
            outputs: PredictOutput::Json(values),
            errors,
            desired_in_flight_items: None,
        }
    }

    fn text_input(text: &str) -> InferenceInput {
        InferenceInput::new(serde_json::json!({ "text": text }), None)
    }

    // Layer 2 of the isolation design at the boundary that exists in this
    // process (one item's multi-unit chunk): every unit re-submitted alone, in
    // order, once, reassembling as if it had been one request. A unit that
    // still fails alone aborts the pass with its own error and is never
    // promoted to an `input` verdict by pattern-matching its text; a typed
    // slot survives with its index rebased onto the item's input list.
    #[tokio::test]
    async fn isolation_resubmits_each_input_alone_and_reassembles_the_result() {
        let inputs = [text_input("a"), text_input("b"), text_input("c")];
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = Arc::clone(&calls);
        let response = isolate_inputs(&inputs, move |single, max_batch| {
            let seen = Arc::clone(&seen);
            async move {
                assert_eq!(single.len(), 1, "isolation submits one input at a time");
                assert_eq!(
                    max_batch, ISOLATION_MAX_BATCH,
                    "and says so on the wire, or the dispatcher merges the \
                     retry straight back into a window with other requests"
                );
                let text = single[0].data["text"].as_str().unwrap().to_string();
                seen.lock().unwrap().push(text.clone());
                // The middle input comes back as a typed slot with no output.
                if text == "b" {
                    return Ok(json_response(
                        Vec::new(),
                        vec![slot(0, SlotErrorClass::Input)],
                    ));
                }
                Ok(json_response(vec![serde_json::json!(text)], Vec::new()))
            }
        })
        .await
        .expect("a typed slot is still a successful roundtrip");

        assert_eq!(*calls.lock().unwrap(), vec!["a", "b", "c"]);
        assert_eq!(response.errors.len(), 1);
        assert_eq!(
            response.errors[0].index, 1,
            "the slot index is the item's input index, not the sub-request's"
        );
        match response.outputs {
            PredictOutput::Json(values) => {
                assert_eq!(values, vec![serde_json::json!("a"), serde_json::json!("c")])
            }
            other => panic!("expected the survivors' outputs, got {other:?}"),
        }

        // A unit that fails outright aborts the pass at that unit, with its
        // own error text and no invented verdict.
        let inputs = [text_input("a"), text_input("b")];
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&attempts);
        let err = isolate_inputs(&inputs, move |_single, _max_batch| {
            let counted = Arc::clone(&counted);
            async move {
                let index = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if index == 1 {
                    anyhow::bail!("corrupt file: cannot identify image");
                }
                Ok(json_response(vec![serde_json::json!("ok")], Vec::new()))
            }
        })
        .await
        .expect_err("the second input fails alone too");
        let text = format!("{err:#}");
        assert!(text.contains("input 1 failed on its own too"), "{text}");
        assert!(
            !text.contains("__error__"),
            "an exception text is never turned into a typed verdict: {text}"
        );
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the pass stops at the first input that fails alone"
        );
    }

    // A protocol violation is deterministic, so isolating it would burn a
    // whole extra pass to learn nothing. The marker has to survive the context
    // layers the client and the pool wrap around it.
    #[test]
    fn a_protocol_violation_is_recognisable_through_the_context_chain() {
        let raw = anyhow::Error::new(ProtocolViolation::new(
            "predict output 2 is a malformed error slot: unknown class",
        ));
        assert!(is_protocol_violation(&raw));
        let wrapped = raw
            .context("inference endpoint failed")
            .context("batch failed");
        assert!(
            is_protocol_violation(&wrapped),
            "the marker must survive the context the client and pool add"
        );

        // Everything else is retryable and must still reach isolation.
        assert!(!is_protocol_violation(&anyhow::anyhow!(
            "CUDA out of memory"
        )));
    }

    // The survivor map: `PredictResponse` drops erroring slots, so the n-th
    // output is not the n-th input. No map means the identity.
    #[test]
    fn surviving_input_indices_maps_outputs_back_onto_inputs() {
        let err = |index| slot(index, SlotErrorClass::Input);
        assert_eq!(surviving_input_indices(4, &[]), None);
        assert_eq!(surviving_input_indices(4, &[err(1)]), Some(vec![0, 2, 3]));
        assert_eq!(surviving_input_indices(3, &[err(0), err(2)]), Some(vec![1]));
        assert_eq!(surviving_input_indices(1, &[err(0)]), Some(Vec::new()));
    }

    /// `item_data.idx` is documented as the page/frame number, so a rejected
    /// input must leave a *gap* rather than renumber its successors — stored
    /// 0,1,2 for frames 0,2,3 would silently mis-file every later frame of the
    /// item. With no slot errored the map is the identity and nothing changes.
    #[tokio::test]
    async fn the_original_input_numbers_survive_a_partial_item() {
        let _test_env = test_data_dir();
        let files = [
            (1, "sha_clip", "C:/data/clip.mp4"),
            (2, "sha_text", "C:/data/doc.pdf"),
            (3, "sha_full", "C:/data/full.mp4"),
        ];
        let index_db = ledger_test_db("extraction_partial_idx", &files).await;
        let errors = vec![slot(1, SlotErrorClass::Input)];
        let survivors = surviving_input_indices(4, &errors).expect("a slot errored");

        // Four frames, the second of which the worker rejected.
        write_item_outputs(
            index_db,
            "clip",
            (1, "sha_clip", "C:/data/clip.mp4"),
            PredictOutput::Json(vec![
                serde_json::json!([0.0, 1.0]),
                serde_json::json!([2.0, 3.0]),
                serde_json::json!([4.0, 5.0]),
            ]),
            Some(&survivors),
        )
        .await;
        assert_eq!(
            stored_indices(index_db, "clip", 1).await,
            vec![0, 2, 3],
            "the rejected frame leaves a gap instead of shifting the rest"
        );

        // The same for text, where the index is the reading order of the page
        // the text came from — and the text must stay with its own page.
        write_item_outputs(
            index_db,
            "text",
            (2, "sha_text", "C:/data/doc.pdf"),
            PredictOutput::Json(vec![
                serde_json::json!({"transcription": "page zero", "confidence": 0.9}),
                serde_json::json!({"transcription": "page two", "confidence": 0.8}),
                serde_json::json!({"transcription": "page three", "confidence": 0.7}),
            ]),
            Some(&survivors),
        )
        .await;
        assert_eq!(stored_indices(index_db, "text", 2).await, vec![0, 2, 3]);
        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT item_data.idx, extracted_text.text FROM item_data \
             JOIN extracted_text ON extracted_text.id = item_data.id \
             ORDER BY item_data.idx",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                (0, "page zero".to_string()),
                (2, "page two".to_string()),
                (3, "page three".to_string()),
            ]
        );
        drop(conn);

        // No slot errored: the identity map, stored exactly as before.
        assert_eq!(surviving_input_indices(3, &[]), None);
        write_item_outputs(
            index_db,
            "clip",
            (3, "sha_full", "C:/data/full.mp4"),
            PredictOutput::Json(vec![
                serde_json::json!([0.0]),
                serde_json::json!([1.0]),
                serde_json::json!([2.0]),
            ]),
            None,
        )
        .await;
        assert_eq!(stored_indices(index_db, "clip", 3).await, vec![0, 1, 2]);
    }

    /// Writes one item's outputs through the real handler, as a job would.
    async fn write_item_outputs(
        index_db: &str,
        output_type: &str,
        item: (i64, &str, &str),
        outputs: PredictOutput,
        survivors: Option<&[usize]>,
    ) {
        let mut model = image_model();
        model.output_type = output_type.to_string();
        let job_id = data_log_job(index_db, &model).await;
        output_handlers::handle_outputs(
            index_db,
            &model,
            job_id,
            image_item(item.0, item.1, item.2),
            outputs,
            survivors,
        )
        .await
        .expect("the surviving outputs are written");
    }

    /// A data_log row to hang the written output off, as a real job would.
    async fn data_log_job(index_db: &str, model: &ModelMetadata) -> i64 {
        call_index_db_writer(index_db, |reply| IndexDbWriterMessage::AddDataLog {
            scan_time: crate::db::extraction_write::current_iso_timestamp(),
            threshold: None,
            types: vec![model.output_type.clone()],
            setter: model.setter_name.clone(),
            batch_size: 4,
            reply,
        })
        .await
        .unwrap()
    }

    /// The `idx` values actually stored for one item's data type.
    async fn stored_indices(index_db: &str, data_type: &str, item_id: i64) -> Vec<i64> {
        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        sqlx::query_scalar(
            "SELECT idx FROM item_data WHERE data_type = ? AND item_id = ? ORDER BY idx",
        )
        .bind(data_type)
        .bind(item_id)
        .fetch_all(&mut conn)
        .await
        .unwrap()
    }
}
