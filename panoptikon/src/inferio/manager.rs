//! Model manager: the LRU/TTL model cache, the load path and worker
//! supervision on top of the per-model dispatcher (`dispatch.rs`). Ports
//! `inferio/manager.py` (design doc §5, §6).
//!
//! `lru_caches[cache_key]` maps `inference_id -> expiration` in insertion
//! order, `lru_size` enforced oldest-first; `cache_refs[inference_id]` holds
//! the keys referencing a model, which unloads when the last one goes. A
//! negative `ttl_seconds` never expires, and pinned models are never swept.
//!
//! # Lock order
//!
//! 1. `load_barrier` (async `RwLock`): read by the slow path of
//!    [`ModelManager::ensure_loaded`], written once by [`ModelManager::shutdown`].
//! 2. `load_locks[inference_id]` (async `Mutex`): one spawn per model at a time.
//! 3. `load_admission[gpu]` (`Semaphore`, `max_concurrent_loads` per GPU),
//!    taken inside [`ModelManager::spawn_model`] in sorted GPU-key order.
//! 4. `state` (std `Mutex`, never held across an await): all bookkeeping.
//!
//! No site waits for a lower-numbered lock while holding a higher one
//! (`shutdown` releases 4 before taking 1). The `load_locks` and
//! `load_admission` table mutexes and the `prewarm`, `ledger` and `registry`
//! mutexes are leaves.
//!
//! A model whose loads keep failing gets a doubling cooldown ([`LoadCooldowns`])
//! and a 503 until it expires. Deviations from the Python manager are listed in
//! docs/inferio-worker-protocol.md "Lifecycle and timeouts (orchestrator side)".

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Local, Timelike};
use hashlink::LinkedHashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::{
    Mutex as TokioMutex, OwnedMutexGuard, OwnedSemaphorePermit, RwLock as TokioRwLock, Semaphore,
    mpsc, oneshot,
};
use tokio::task::JoinHandle;

use super::calibration::CalibrationProfiles;
use super::cost::{CostDimension, CostUnit};
use super::dispatch::{
    Death, DispatchMsg, DispatchRequest, DispatcherContext, ModelStats, Replica, Unsent,
    run_dispatcher,
};
use super::gpu::{GpuInfo, GpuInventory};
use super::ledger::{
    Admission, GpuBudgetHealth, LoadReservation, OversizedLoad, VramBudgets, VramLedger,
};
use super::prewarm::{PrewarmConfig, PrewarmHealth, PrewarmPool};
use super::registry::{Registry, RegistryCache, SpawnSpec};
use super::slot_error::Unattempted;
use super::worker::{
    LoadReport, MemorySample, TelemetryHandle, Worker, WorkerError, WorkerInput, WorkerOutput,
    WorkerSpawnConfig,
};
use crate::db::ledger::truncate_error;

/// Manager configuration.
pub struct ManagerConfig {
    /// How worker processes are spawned (python, impl dirs, env, deadlines).
    pub spawn: WorkerSpawnConfig,
    /// Window size for unpriced models the registry gives no batch size.
    pub default_max_batch: u32,
    /// TTL sweeper period.
    pub sweep_interval: Duration,
    pub loads: LoadPolicy,
    /// Prewarm pool policy (design §8; `[inference_local.prewarm]`).
    pub prewarm: PrewarmConfig,
    /// Visible GPUs, probed once at startup; pins and the ledger resolve here.
    pub gpus: GpuInventory,
    /// VRAM admission limits: the server default plus per-GPU overrides.
    pub vram: VramBudgets,
    /// Calibration profiles; `None` leaves the ledger unprimed.
    pub calibration: Option<Arc<dyn CalibrationProfiles>>,
}

/// Load-path policy (`[inference_local]`).
#[derive(Debug, Clone, Copy)]
pub struct LoadPolicy {
    /// Models that may load into one GPU at once (lock 3); 0 reads as 1,
    /// clamped to [`MAX_CONCURRENT_LOADS`].
    pub max_concurrent_loads: usize,
    /// First cooldown window, doubled per consecutive failure; zero disables.
    pub cooldown_base: Duration,
    pub cooldown_max: Duration,
}

/// Ceiling on cooldown seconds: `Instant + Duration` panics on overflow.
const MAX_COOLDOWN_SECS: u64 = 366 * 24 * 60 * 60;

/// Ceiling on concurrent loads per GPU: `Semaphore::new` asserts on huge counts.
const MAX_CONCURRENT_LOADS: usize = 64;

impl Default for LoadPolicy {
    fn default() -> Self {
        Self {
            max_concurrent_loads: 1,
            cooldown_base: Duration::from_secs(2),
            cooldown_max: Duration::from_secs(300),
        }
    }
}

impl From<&crate::config::InferenceLocalConfig> for LoadPolicy {
    fn from(local: &crate::config::InferenceLocalConfig) -> Self {
        Self {
            max_concurrent_loads: local.max_concurrent_loads.clamp(1, MAX_CONCURRENT_LOADS),
            cooldown_base: Duration::from_secs(
                local.load_failure_cooldown_secs.min(MAX_COOLDOWN_SECS),
            ),
            cooldown_max: Duration::from_secs(
                local.load_failure_cooldown_max_secs.min(MAX_COOLDOWN_SECS),
            ),
        }
    }
}

/// Wire `kind` of the load-failure cooldown error; `http.rs` answers 503.
pub(crate) const LOAD_COOLDOWN_KIND: &str = "load_cooldown";

/// The error a cooldown-refused load returns.
#[derive(Debug, Clone)]
pub(crate) struct LoadCooldownError {
    pub model: String,
    pub failures: u32,
    /// The failure that (re)armed the cooldown, clamped.
    pub last_error: String,
    /// Rendered from the monotonic deadline, so a clock step cannot move it.
    pub retry_at: DateTime<Local>,
    /// Whole seconds for `Retry-After`; at least 1.
    pub retry_after_secs: u64,
}

impl std::fmt::Display for LoadCooldownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "model {} is unavailable for another {} s: {} consecutive failures \
             put it in a cooldown until {}. Last failure: {}",
            self.model,
            self.retry_after_secs,
            self.failures,
            self.retry_at.to_rfc3339(),
            self.last_error
        )
    }
}

impl std::error::Error for LoadCooldownError {}

/// Why a `spawn_model` failed.
struct LoadFailure {
    error: anyhow::Error,
    /// A worker was spawned before the failure; config errors do not arm the
    /// cooldown.
    costed_worker: bool,
}

struct CooldownEntry {
    failures: u32,
    last_error: String,
    /// Monotonic; the wall clock is only rendered from it.
    until: Instant,
    window: Duration,
}

/// Per-model load-failure cooldowns: `base × 2^(failures−1)` capped at `max`.
/// A pure state machine over an injected clock.
#[derive(Default)]
struct LoadCooldowns {
    entries: HashMap<String, CooldownEntry>,
}

impl LoadCooldowns {
    /// Record a failed load; `None` when cooldowns are disabled.
    fn note_failure(
        &mut self,
        inference_id: &str,
        error: &str,
        policy: &LoadPolicy,
        now: Instant,
    ) -> Option<Duration> {
        if policy.cooldown_base.is_zero() {
            return None;
        }
        let entry = self
            .entries
            .entry(inference_id.to_owned())
            .or_insert(CooldownEntry {
                failures: 0,
                last_error: String::new(),
                until: now,
                window: Duration::ZERO,
            });
        entry.failures = entry.failures.saturating_add(1);
        entry.last_error = truncate_error(error).into_owned();
        // `1u32 << 32` would overflow.
        let doublings = (entry.failures - 1).min(31);
        let window = policy
            .cooldown_base
            .checked_mul(1u32 << doublings)
            .unwrap_or(policy.cooldown_max)
            .min(policy.cooldown_max)
            .min(Duration::from_secs(MAX_COOLDOWN_SECS));
        entry.window = window;
        entry.until = now + window;
        Some(window)
    }

    /// Refuse loads for `window` after repeated worker deaths.
    fn pause(&mut self, inference_id: &str, failures: u32, error: &str, window: Duration) {
        self.entries.insert(
            inference_id.to_owned(),
            CooldownEntry {
                failures,
                last_error: truncate_error(error).into_owned(),
                until: Instant::now() + window,
                window,
            },
        );
    }

    /// A successful load clears the history.
    fn clear(&mut self, inference_id: &str) {
        self.entries.remove(inference_id);
    }

    fn active(&self, inference_id: &str, now: Instant) -> Option<&CooldownEntry> {
        self.entries
            .get(inference_id)
            .filter(|entry| entry.until > now)
    }

    /// Forget cooldowns that expired longer ago than the ceiling.
    fn prune(&mut self, policy: &LoadPolicy, now: Instant) {
        self.entries.retain(|_, entry| {
            entry
                .until
                .checked_add(policy.cooldown_max)
                .is_none_or(|forget_at| forget_at > now)
        });
    }
}

/// `GET /health` response (design §7).
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct HealthReport {
    /// `"ok"` normally, `"shutting_down"` once shutdown has begun.
    pub status: String,
    /// Same signal as `status`, machine-friendly.
    pub shutting_down: bool,
    /// Whether the inference registry currently loads (see `health()`).
    pub registry_ok: bool,
    /// Number of loaded models (== `models.len()`).
    pub model_count: usize,
    /// Per loaded model liveness/queue snapshot, sorted by inference_id.
    pub models: Vec<ModelHealth>,
    /// Prewarm snapshot: the switches plus one entry per impl class held.
    pub prewarm: PrewarmHealth,
    /// Visible GPUs by UUID; empty when the host has no inventory.
    pub gpus: Vec<GpuInfo>,
    /// Per-GPU VRAM ledger state; empty with no GPU inventory.
    pub vram: Vec<GpuBudgetHealth>,
    /// Models whose loads are failing, sorted by inference_id.
    pub load_cooldowns: Vec<LoadCooldownHealth>,
    /// Inference client transports by base URL on the process answering this
    /// request. A gateway reports its own clients here.
    pub inference_clients: Vec<crate::inferio_client::InferenceTransportHealth>,
    /// On forwarded reports, one client list per upstream process, nearest
    /// gateway first and the inference server last. Absent on direct reports.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_inference_clients:
        Option<Vec<Vec<crate::inferio_client::InferenceTransportHealth>>>,
    /// How much of the predict-body budget is spoken for, and refusals so far.
    pub predict_body_budget: crate::inferio::http::PredictBodyBudgetHealth,
}

/// One model's load-failure cooldown; such a model is never in `models[]`.
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct LoadCooldownHealth {
    pub inference_id: String,
    /// Consecutive failed loads or fatal worker exits during prediction.
    pub failures: u32,
    /// The failure that armed the current window (clamped to 2000 bytes).
    pub last_error: String,
    /// RFC 3339 instant the model may be retried at.
    pub retry_at: String,
    /// Whole seconds until then; 0 once the window has passed.
    pub retry_after_secs: u64,
    /// The window this failure count earned, in seconds.
    pub window_secs: u64,
}

/// One loaded model in the [`HealthReport`].
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ModelHealth {
    pub inference_id: String,
    /// Monotonic load generation (bumps on every respawn).
    pub generation: u64,
    /// Cache keys currently referencing the model, sorted.
    pub cache_keys: Vec<String>,
    /// WorkerSet occupancy: `free < total` means replicas are running windows.
    pub replicas: ReplicaHealth,
    /// Requests waiting in the model's FIFO queue.
    pub queue_depth: usize,
    /// Windows currently executing on replicas.
    pub in_flight_windows: usize,
    /// Last dispatched unit budget. An unpriced window sets this to
    /// `null`, and a window refused before dispatch leaves it unchanged.
    pub last_grant_units: Option<u64>,
    /// Inputs in the most recently dispatched window; `null` until the first.
    pub last_window_items: Option<u32>,
    /// The `x-panoptikon-desired-in-flight-items` figure; `null` before a window.
    pub desired_in_flight_items: Option<u64>,
    /// Predict requests ever queued on this model's dispatcher.
    pub total_predict_requests: u64,
    /// Windows ever dispatched to a replica.
    pub total_batches: u64,
    /// Of those, the ones the queue rather than the GPU decided the size of.
    pub queue_bound_windows: u64,
    /// Cost dimension resolved from registry metadata at load time.
    pub cost: CostHealth,
    /// Per replica: its GPU and the freshest memory sensing it reported.
    pub replicas_detail: Vec<ReplicaTelemetryHealth>,
}

/// Replica occupancy of one model's WorkerSet.
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ReplicaHealth {
    pub total: usize,
    pub free: usize,
}

/// A model's cost dimension, as resolved from `metadata.cost`.
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct CostHealth {
    /// `item` | `pixel` | `token` | `audio-second` | `none`.
    pub unit: String,
    /// `count` | `sum` | `max-times-count`; absent for the `none` class.
    pub aggregation: Option<String>,
    pub epoch: u32,
    /// First-touch batch before calibration; absent for the `none` class.
    pub seed_units: Option<u32>,
    /// The registry declared nothing usable; `(item, count)` is in force.
    pub degraded: bool,
    /// Pixel cap per item (registry or load report); `null` if uncapped.
    pub canvas_pixels: Option<u32>,
    /// Per-item token cap inputs are priced at; `null` for uncapped.
    pub max_tokens: Option<u32>,
}

impl From<CostDimension> for CostHealth {
    fn from(cost: CostDimension) -> Self {
        Self {
            unit: cost.unit.as_str().to_owned(),
            aggregation: cost.aggregation.map(|value| value.as_str().to_owned()),
            epoch: cost.epoch,
            seed_units: cost.seed_units,
            degraded: cost.degraded,
            canvas_pixels: cost.canvas_pixels,
            max_tokens: cost.max_tokens,
        }
    }
}

/// Per-replica placement and memory (`null` until reported; RAM or Metal figures on CPU/MPS).
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ReplicaTelemetryHealth {
    /// Device pin the worker was spawned with (UUID on CUDA, index on ROCm).
    pub gpu: Option<String>,
    /// The GPU the worker reports being on; `null` on ROCm.
    pub gpu_uuid: Option<String>,
    pub gpu_name: Option<String>,
    /// The worker venv's torch, part of the calibration profile key.
    pub torch_version: Option<String>,
    /// Process-level load footprint and how it was measured.
    pub base_mb: Option<u64>,
    pub base_method: Option<String>,
    pub reserved_at_load_mb: Option<u64>,
    /// Live tensor bytes at load: the baseline the cost fit prices over.
    pub allocated_at_load_mb: Option<u64>,
    /// Negotiated load precision, part of the calibration profile key.
    pub dtype: Option<String>,
    /// Freshest device sample, and how long ago it was recorded.
    pub free_mb: Option<u64>,
    pub total_mb: Option<u64>,
    /// Driver behind `free_mb`/`total_mb`; they disagree by gigabytes.
    pub free_source: Option<String>,
    pub reserved_mb: Option<u64>,
    pub allocated_mb: Option<u64>,
    pub memory_age_ms: Option<u64>,
    /// Measurements reported since load, including ones the ring evicted.
    pub measurements_recorded: u64,
    /// The tail of the measurement ring, oldest first — a sample, not all.
    pub recent_batches: Vec<BatchHealth>,
}

/// One measured GPU batch in [`ReplicaTelemetryHealth`].
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BatchHealth {
    /// Per-worker sequence number; a gap means the ring evicted samples.
    pub seq: u64,
    pub age_ms: u64,
    /// Inputs in the batch, not cost-dimension units.
    pub items: Option<u64>,
    /// Size in cost-dimension units; `None` without a grant or when the batch
    /// was unpriced.
    pub units: Option<u64>,
    pub reserved_before_mb: Option<u64>,
    pub peak_reserved_mb: Option<u64>,
    pub allocated_before_mb: Option<u64>,
    pub peak_allocated_mb: Option<u64>,
    pub duration_ms: Option<f64>,
    /// Allocator retries this batch caused; `None` off CUDA.
    pub alloc_retries: Option<u64>,
    /// The pool exceeded NVML's used memory on the GPU by more than 512 MiB
    /// after this batch: part of it was in system RAM.
    pub spilled: bool,
    /// The pool release this batch re-grew from (`"trim"`, `"shrink"`,
    /// `"growth"` or `"spill"`), on the first batch after it only.
    pub regrow_after: Option<String>,
    /// Worker resident set in MiB before, during and after the batch.
    pub rss_before_mb: Option<u64>,
    pub peak_rss_mb: Option<u64>,
    pub rss_after_mb: Option<u64>,
    /// Free device memory read before the batch.
    pub free_mb: Option<u64>,
}

impl ReplicaTelemetryHealth {
    /// How many ring entries `/health` shows per replica.
    const RECENT_BATCHES: usize = 4;

    fn snapshot(handle: &TelemetryHandle) -> Self {
        let mut telemetry = match handle.lock() {
            Ok(telemetry) => telemetry.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        let now = Instant::now();
        let age_ms =
            |captured_at: Instant| now.saturating_duration_since(captured_at).as_millis() as u64;
        let load = telemetry
            .load
            .take()
            .map_or_else(LoadReport::default, |stamped| stamped.value);
        let (memory, memory_age_ms) = match telemetry.memory.take() {
            Some(stamped) => (stamped.value, Some(age_ms(stamped.captured_at))),
            None => (MemorySample::default(), None),
        };
        let measurements_recorded = telemetry.recorded_measurements();
        let gpu = telemetry.gpu.take();
        // Read the ring without draining: the ledger consumes by watermark.
        let mut recent: Vec<BatchHealth> = telemetry
            .measurements()
            .rev()
            .take(Self::RECENT_BATCHES)
            .map(|sample| BatchHealth {
                seq: sample.seq,
                age_ms: age_ms(sample.captured_at),
                items: sample.measurement.items,
                units: sample.measurement.units,
                reserved_before_mb: sample.measurement.reserved_before_mb,
                peak_reserved_mb: sample.measurement.peak_reserved_mb,
                allocated_before_mb: sample.measurement.allocated_before_mb,
                peak_allocated_mb: sample.measurement.peak_allocated_mb,
                duration_ms: sample.measurement.duration_ms,
                alloc_retries: sample.measurement.alloc_retries,
                spilled: sample.measurement.spilled,
                regrow_after: sample.measurement.regrow_after.clone(),
                rss_before_mb: sample.measurement.rss_before_mb,
                peak_rss_mb: sample.measurement.peak_rss_mb,
                rss_after_mb: sample.measurement.rss_after_mb,
                free_mb: sample.measurement.free_mb,
            })
            .collect();
        recent.reverse();
        Self {
            gpu,
            gpu_uuid: load.gpu_uuid,
            gpu_name: load.gpu_name,
            torch_version: load.torch_version,
            base_mb: load.base_mb,
            base_method: load.base_method,
            reserved_at_load_mb: load.reserved_at_load_mb,
            allocated_at_load_mb: load.allocated_at_load_mb,
            dtype: load.dtype,
            free_mb: memory.free_mb,
            total_mb: memory.total_mb,
            free_source: memory.free_source,
            reserved_mb: memory.reserved_mb,
            allocated_mb: memory.allocated_mb,
            memory_age_ms,
            measurements_recorded,
            recent_batches: recent,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expiration {
    Never,
    At(DateTime<Local>),
}

impl Expiration {
    /// `ttl_seconds >= 0` -> now + ttl, saturating; negative -> never.
    fn new(ttl_seconds: i64, now: DateTime<Local>) -> Self {
        if ttl_seconds < 0 {
            return Expiration::Never;
        }
        match chrono::Duration::try_seconds(ttl_seconds).and_then(|ttl| now.checked_add_signed(ttl))
        {
            Some(at) => Expiration::At(at),
            None => Expiration::Never,
        }
    }

    /// For `GET /cache/{key}`; `None` is never.
    fn render(&self) -> Option<String> {
        match self {
            Expiration::Never => None,
            Expiration::At(at) => Some(isoformat(at)),
        }
    }
}

/// The wire's `datetime.isoformat()`: seconds precision, or six fractional
/// digits when there are microseconds; never a UTC offset.
fn isoformat(at: &DateTime<Local>) -> String {
    let micros = (at.nanosecond() % 1_000_000_000) / 1_000;
    if micros == 0 {
        at.format("%Y-%m-%dT%H:%M:%S").to_string()
    } else {
        at.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
    }
}

/// Result of removing one (cache_key, inference_id) entry.
struct RemoveOutcome {
    was_present: bool,
    /// The model to unload when this was its last reference.
    unload: Option<String>,
}

/// Pure LRU/TTL/refcount state machine. Methods return the ids whose last
/// reference went; the caller unloads them.
#[derive(Default)]
struct CacheState {
    /// Per cache key, insertion-ordered id -> expiry.
    lru_caches: HashMap<String, LinkedHashMap<String, Expiration>>,
    /// id -> the cache keys referencing it.
    cache_refs: HashMap<String, HashSet<String>>,
    /// Predict/load pin refcounts: a pinned model never expires.
    pins: HashMap<String, u32>,
    /// Cache keys a pinned model keeps over their size, with that size.
    over_size: HashMap<String, i64>,
}

impl CacheState {
    /// Add the reference, renew the entry as most recent, enforce `lru_size`.
    fn touch_load(
        &mut self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        now: DateTime<Local>,
    ) -> Vec<String> {
        self.cache_refs
            .entry(inference_id.to_owned())
            .or_default()
            .insert(cache_key.to_owned());
        let lru = self.lru_caches.entry(cache_key.to_owned()).or_default();
        lru.remove(inference_id);
        lru.insert(inference_id.to_owned(), Expiration::new(ttl_seconds, now));
        self.resize(cache_key, lru_size)
    }

    /// Evict oldest while over size; `lru_size <= 0` evicts the new entry too.
    /// Otherwise a model that is loading or answering stays, over size, until
    /// a later call or the sweep finds it free. Two callers of one slot would
    /// else throw away each other's load again and again.
    fn resize(&mut self, cache_key: &str, lru_size: i64) -> Vec<String> {
        let mut unloads = Vec::new();
        let Some(lru) = self.lru_caches.get_mut(cache_key) else {
            return unloads;
        };
        self.over_size.remove(cache_key);
        while lru.len() as i64 > lru_size {
            let evictable = if lru_size > 0 {
                lru.len() - 1
            } else {
                lru.len()
            };
            let Some(evicted) = lru
                .keys()
                .take(evictable)
                .find(|id| lru_size <= 0 || !self.pins.contains_key(*id))
                .cloned()
            else {
                self.over_size.insert(cache_key.to_owned(), lru_size);
                break;
            };
            lru.remove(&evicted);
            if let Some(refs) = self.cache_refs.get_mut(&evicted) {
                refs.remove(cache_key);
                if refs.is_empty() {
                    self.cache_refs.remove(&evicted);
                    unloads.push(evicted);
                }
            }
        }
        unloads
    }

    /// Drop one entry and its reference; report the model when it was the last.
    fn remove(&mut self, cache_key: &str, inference_id: &str) -> RemoveOutcome {
        let was_present = self
            .lru_caches
            .get_mut(cache_key)
            .is_some_and(|lru| lru.remove(inference_id).is_some());
        if !was_present {
            return RemoveOutcome {
                was_present: false,
                unload: None,
            };
        }
        let mut unload = None;
        if let Some(refs) = self.cache_refs.get_mut(inference_id) {
            refs.remove(cache_key);
            if refs.is_empty() {
                self.cache_refs.remove(inference_id);
                unload = Some(inference_id.to_owned());
            }
        }
        RemoveOutcome {
            was_present: true,
            unload,
        }
    }

    /// Drop a whole cache key. Returns (entries removed, models to unload).
    fn clear(&mut self, cache_key: &str) -> (usize, Vec<String>) {
        let Some(lru) = self.lru_caches.remove(cache_key) else {
            return (0, Vec::new());
        };
        let count = lru.len();
        let mut unloads = Vec::new();
        for (inference_id, _) in lru {
            if let Some(refs) = self.cache_refs.get_mut(&inference_id) {
                refs.remove(cache_key);
                if refs.is_empty() {
                    self.cache_refs.remove(&inference_id);
                    unloads.push(inference_id);
                }
            }
        }
        (count, unloads)
    }

    /// Strict `now > expiration`; a pinned model cannot expire mid-inference.
    fn expire(&mut self, now: DateTime<Local>) -> Vec<String> {
        let mut expired: Vec<(String, String)> = Vec::new();
        for (cache_key, lru) in &self.lru_caches {
            for (inference_id, expiration) in lru {
                if self.pins.get(inference_id).copied().unwrap_or(0) > 0 {
                    continue;
                }
                if let Expiration::At(at) = expiration
                    && now > *at
                {
                    expired.push((cache_key.clone(), inference_id.clone()));
                }
            }
        }
        let mut unloads = Vec::new();
        for (cache_key, inference_id) in expired {
            tracing::debug!(model = %inference_id, cache_key = %cache_key, "TTL expired");
            if let Some(id) = self.remove(&cache_key, &inference_id).unload {
                unloads.push(id);
            }
        }
        for (cache_key, lru_size) in std::mem::take(&mut self.over_size) {
            unloads.extend(self.resize(&cache_key, lru_size));
        }
        unloads
    }

    fn pin(&mut self, inference_id: &str) {
        *self.pins.entry(inference_id.to_owned()).or_insert(0) += 1;
    }

    /// Drop one pin without touching expirations (the load-phase pin).
    fn unpin(&mut self, inference_id: &str) {
        if let Some(count) = self.pins.get_mut(inference_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.pins.remove(inference_id);
            }
        }
    }

    /// Post-predict unpin + TTL restore on the predict's cache-key entry.
    fn unpin_restore(
        &mut self,
        inference_id: &str,
        cache_key: &str,
        ttl_seconds: i64,
        now: DateTime<Local>,
    ) {
        self.unpin(inference_id);
        if let Some(lru) = self.lru_caches.get_mut(cache_key)
            && let Some(expiration) = lru.get_mut(inference_id)
        {
            *expiration = Expiration::new(ttl_seconds, now);
        }
    }

    /// Drop the model from every LRU and the ref map (fatal worker death).
    fn remove_everywhere(&mut self, inference_id: &str) {
        for lru in self.lru_caches.values_mut() {
            lru.remove(inference_id);
        }
        self.cache_refs.remove(inference_id);
    }

    fn refs_non_empty(&self, inference_id: &str) -> bool {
        self.cache_refs
            .get(inference_id)
            .is_some_and(|refs| !refs.is_empty())
    }

    fn cached_models(&self) -> BTreeMap<String, Vec<String>> {
        self.cache_refs
            .iter()
            .map(|(inference_id, refs)| {
                let mut keys: Vec<String> = refs.iter().cloned().collect();
                keys.sort();
                (inference_id.clone(), keys)
            })
            .collect()
    }

    fn cache_keys(&self, inference_id: &str) -> Vec<String> {
        let mut keys: Vec<String> = self
            .cache_refs
            .get(inference_id)
            .map(|refs| refs.iter().cloned().collect())
            .unwrap_or_default();
        keys.sort();
        keys
    }

    fn expirations(&self, cache_key: &str) -> BTreeMap<String, Option<String>> {
        self.lru_caches
            .get(cache_key)
            .map(|lru| {
                lru.iter()
                    .map(|(inference_id, expiration)| (inference_id.clone(), expiration.render()))
                    .collect()
            })
            .unwrap_or_default()
    }
}

struct SpawnedModel {
    workers: Vec<Worker>,
    /// One per worker; `Some` when the ledger prices the replica.
    admissions: Vec<Option<Admission>>,
    /// One per worker: the ledger key of its card, kept even when unpriced.
    device_keys: Vec<Option<String>>,
    registry_default_batch: Option<u32>,
    impl_class: String,
    claim_eligible: bool,
    cost: CostDimension,
}

/// A loaded model: the dispatcher queue plus the task owning its WorkerSet.
struct ModelHandle {
    tx: mpsc::UnboundedSender<DispatchMsg>,
    task: JoinHandle<()>,
    /// Monotonic load generation, for death-cleanup races.
    generation: u64,
    stats: Arc<ModelStats>,
    /// Resolved at load; fixed for the model's lifetime.
    cost: CostDimension,
    telemetry: Vec<TelemetryHandle>,
}

impl ModelHandle {
    fn stop(self) -> JoinHandle<()> {
        // A window may have left the queue but still be waiting on RAM.
        // Close dispatch before posting the shutdown message.
        self.stats
            .stopping
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.tx.send(DispatchMsg::Shutdown);
        self.task
    }
}

#[derive(Default)]
struct ManagerState {
    cache: CacheState,
    models: HashMap<String, ModelHandle>,
    /// Dispatcher tasks still draining after an unload; awaited on shutdown.
    draining: Vec<JoinHandle<()>>,
    next_generation: u64,
    shutting_down: bool,
    cooldowns: LoadCooldowns,
    /// Consecutive deaths during accepted predicts, for workers without
    /// ledger grants. Only failing models need an entry. An unknown device
    /// gets one streak, regardless of replica count.
    unpriced_deaths: HashMap<String, HashMap<Option<String>, u32>>,
    /// Models that answered an accepted predict without a ledger grant.
    unpriced_worked: HashSet<String>,
}

/// RAII handle for a pin refcount in [`CacheState`], so cancellation still
/// releases it (a leaked pin exempts the model from TTL expiry forever).
struct PinGuard {
    /// Weak so a guard alive past manager teardown is a no-op.
    manager: Weak<ModelManager>,
    inference_id: String,
    /// `Some((cache_key, ttl))` for predict pins, restored on release.
    restore: Option<(String, i64)>,
}

impl PinGuard {
    /// Wrap a pin the caller already took under the state lock. Does not lock.
    fn adopt(manager: &ModelManager, inference_id: &str, restore: Option<(String, i64)>) -> Self {
        Self {
            manager: manager
                .weak
                .get()
                .cloned()
                .expect("weak self is set in new()"),
            inference_id: inference_id.to_owned(),
            restore,
        }
    }

    /// Release under a lock the caller holds (Drop re-locks) and defuse.
    fn release_locked(mut self, cache: &mut CacheState) {
        Self::release(&mut self.restore, &self.inference_id, cache);
        // Defused: Drop upgrades an empty Weak and does nothing.
        self.manager = Weak::new();
    }

    fn release(restore: &mut Option<(String, i64)>, inference_id: &str, cache: &mut CacheState) {
        match restore.take() {
            Some((cache_key, ttl_seconds)) => {
                cache.unpin_restore(inference_id, &cache_key, ttl_seconds, Local::now());
            }
            None => cache.unpin(inference_id),
        }
    }
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        let Some(manager) = self.manager.upgrade() else {
            return;
        };
        // Ignore a poisoned mutex: panicking inside Drop would abort.
        if let Ok(mut state) = manager.state.lock() {
            Self::release(&mut self.restore, &self.inference_id, &mut state.cache);
        }
    }
}

/// Admission bucket for an unresolved device key, taken as well as every
/// GPU's permit; sorts before every uuid.
const UNRESOLVED_DEVICE_ADMISSION_KEY: &str = "";

enum TouchOutcome {
    /// Loaded and the caller is done: `Some` carries the dispatcher sender and
    /// the predict pin, `None` is a plain `PUT /load`.
    Ready(Option<(mpsc::UnboundedSender<DispatchMsg>, PinGuard)>),
    /// Not loaded; `Some` is the spawn-phase pin (second pass only).
    NeedsSpawn(Option<PinGuard>),
}

/// RAII handle for one model's load lock (lock 2): on drop it releases the
/// mutex and removes the table entry when nobody else holds or waits on it.
struct ModelLoadGuard<'a> {
    manager: &'a ModelManager,
    inference_id: &'a str,
    lock: Arc<TokioMutex<()>>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl Drop for ModelLoadGuard<'_> {
    fn drop(&mut self) {
        // First: the owned guard holds its own reference to the Arc.
        drop(self.guard.take());
        let mut locks = match self.manager.load_locks.lock() {
            Ok(locks) => locks,
            Err(poisoned) => poisoned.into_inner(),
        };
        // The table's and this handle's: nobody else holds or waits.
        if Arc::strong_count(&self.lock) == 2 {
            locks.remove(self.inference_id);
        }
    }
}

/// The model manager. [`ModelManager::new`] needs a running tokio runtime.
pub struct ModelManager {
    cfg: ManagerConfig,
    registry: Arc<StdMutex<RegistryCache>>,
    state: StdMutex<ManagerState>,
    prewarm: Arc<PrewarmPool>,
    ledger: Arc<VramLedger>,
    /// Lock 2, created on demand and removed by [`ModelLoadGuard`].
    load_locks: StdMutex<HashMap<String, Arc<TokioMutex<()>>>>,
    /// Lock 3, per device key.
    load_admission: StdMutex<HashMap<String, Arc<Semaphore>>>,
    /// Lock 1.
    load_barrier: TokioRwLock<()>,
    /// Self-reference handed to dispatcher tasks for death cleanup.
    weak: OnceLock<Weak<ModelManager>>,
    sweeper: StdMutex<Option<JoinHandle<()>>>,
}

impl ModelManager {
    pub fn new(cfg: ManagerConfig, registry: Arc<StdMutex<RegistryCache>>) -> Arc<Self> {
        let sweep_interval = cfg.sweep_interval;
        let prewarm = PrewarmPool::new(cfg.spawn.clone(), cfg.prewarm.clone(), cfg.gpus.clone());
        let ledger = VramLedger::with_cooldown(
            &cfg.gpus,
            cfg.vram.clone(),
            cfg.calibration.clone(),
            cfg.loads.cooldown_max,
        );
        let manager = Arc::new(Self {
            cfg,
            registry,
            state: StdMutex::new(ManagerState::default()),
            prewarm,
            ledger,
            load_locks: StdMutex::new(HashMap::new()),
            load_admission: StdMutex::new(HashMap::new()),
            load_barrier: TokioRwLock::new(()),
            weak: OnceLock::new(),
            sweeper: StdMutex::new(None),
        });
        manager.prewarm.warm_always();
        manager
            .weak
            .set(Arc::downgrade(&manager))
            .expect("weak self is set exactly once");
        // A Weak, so dropping the last Arc ends the task.
        let weak = Arc::downgrade(&manager);
        let sweeper = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(sweep_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let Some(manager) = weak.upgrade() else { break };
                manager.sweep();
            }
        });
        *manager.sweeper.lock().unwrap() = Some(sweeper);
        manager
    }

    /// `PUT /load/{group}/{id}`: idempotent load that always renews TTL and LRU
    /// position. `prewarm_hint = Some(false)` skips the lazy warm.
    pub async fn load_model(
        &self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        prewarm_hint: Option<bool>,
    ) -> Result<()> {
        self.ensure_loaded(
            inference_id,
            cache_key,
            lru_size,
            ttl_seconds,
            false,
            prewarm_hint.unwrap_or(true),
        )
        .await
        .map(|_| ())
    }

    /// `POST /predict/{group}/{id}`: auto-loads, pins the model, queues the
    /// request, and restores the requested TTL whether it succeeded or not.
    /// A request a dispatcher hands back unsent goes to the next load.
    #[allow(clippy::too_many_arguments)]
    pub async fn predict(
        &self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        max_batch: Option<u32>,
        prewarm_hint: Option<bool>,
        remaining_items: Option<u64>,
        mut inputs: Vec<WorkerInput>,
    ) -> Result<Vec<WorkerOutput>> {
        // A closed channel the model still maps to cannot take the request.
        let mut closed: Option<mpsc::UnboundedSender<DispatchMsg>> = None;
        // Bound hand-backs even for models without a ledger or a cooldown.
        // The request did not run in any of them, so it is not to blame.
        const MAX_UNSENT_RELOADS: usize = 100;
        for _ in 0..=MAX_UNSENT_RELOADS {
            let (tx, pin) = self
                .ensure_loaded(
                    inference_id,
                    cache_key,
                    lru_size,
                    ttl_seconds,
                    true,
                    prewarm_hint.unwrap_or(true),
                )
                .await?
                .expect("ensure_loaded returns a sender when pinning");
            let (reply_tx, reply_rx) = oneshot::channel();
            let request = DispatchRequest {
                inputs,
                max_batch,
                remaining_items,
                reply: reply_tx,
            };
            // Both failure arms are [`Unattempted`]: the request never ran.
            let result = match tx.send(DispatchMsg::Predict(request)) {
                Ok(()) => match reply_rx.await {
                    Ok(result) => result,
                    Err(_) => Err(Unattempted::error(format!(
                        "the dispatcher for model {inference_id} dropped the request"
                    ))),
                },
                Err(mpsc::error::SendError(DispatchMsg::Predict(request)))
                    if !closed.as_ref().is_some_and(|old| old.same_channel(&tx)) =>
                {
                    closed = Some(tx);
                    inputs = request.inputs;
                    continue;
                }
                Err(_) => {
                    // Still mapped to this channel: its dispatcher ended on its
                    // own. Dropped here so the next predict reloads it.
                    let mut state = self.state.lock().unwrap();
                    let stale = state
                        .models
                        .get(inference_id)
                        .is_some_and(|handle| handle.tx.same_channel(&tx));
                    if stale {
                        tracing::error!(
                            model = %inference_id,
                            "the model's dispatcher ended while it was loaded; dropping the model"
                        );
                        Self::forget_model(&mut state, inference_id);
                    }
                    Err(Unattempted::error(format!(
                        "model {inference_id} was unloaded before the request could be queued"
                    )))
                }
            };
            drop(pin);
            self.deliver_pending_trims();
            match result.map_err(|err| err.downcast::<Unsent>()) {
                Ok(outputs) => return Ok(outputs),
                Err(Ok(Unsent(returned))) => inputs = returned,
                Err(Err(err)) => return Err(err),
            }
        }
        Err(Unattempted::error(format!(
            "model {inference_id} repeatedly stopped before the request could run"
        )))
    }

    /// Items a caller should keep in flight, for the predict response header;
    /// `None` is no opinion.
    pub fn desired_in_flight_items(&self, inference_id: &str) -> Option<u64> {
        let state = self.state.lock().unwrap();
        let handle = state.models.get(inference_id)?;
        match handle.stats.desired_in_flight_items.load(Relaxed) {
            0 => None,
            value => Some(value),
        }
    }

    /// `DELETE /cache/{key}/{group}/{id}`; returns whether the entry existed.
    pub async fn unload_model(&self, cache_key: &str, inference_id: &str) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        tracing::debug!(model = %inference_id, cache_key = %cache_key, "unload requested");
        let outcome = state.cache.remove(cache_key, inference_id);
        if let Some(id) = outcome.unload {
            Self::begin_unload(&mut state, &id);
        }
        Ok(outcome.was_present)
    }

    /// `DELETE /cache/{key}`.
    pub async fn clear_cache(&self, cache_key: &str) -> Result<usize> {
        let mut state = self.state.lock().unwrap();
        tracing::debug!(cache_key = %cache_key, "clearing cache");
        let (count, unloads) = state.cache.clear(cache_key);
        for id in &unloads {
            Self::begin_unload(&mut state, id);
        }
        Ok(count)
    }

    /// `GET /cache`: inference_id -> cache keys referencing it.
    pub fn cached_models(&self) -> BTreeMap<String, Vec<String>> {
        self.state.lock().unwrap().cache.cached_models()
    }

    /// `GET /cache/{key}`.
    pub fn cache_expirations(&self, cache_key: &str) -> BTreeMap<String, Option<String>> {
        self.state.lock().unwrap().cache.expirations(cache_key)
    }

    /// Architecture of the default GPU, the `/metadata` calibration overlay's
    /// keyspace; `None` until a load report on that card names one.
    pub fn default_gpu_arch(&self) -> Option<String> {
        let key = self.cfg.gpus.resolve_device_key(None)?;
        self.ledger.gpu_arch(&key)
    }

    /// Model name of the default GPU, the other half of that key.
    pub fn default_gpu_name(&self) -> Option<String> {
        self.cfg.gpus.default_gpu_name()
    }

    /// `GET /health` (design §7), read from shared atomics without disturbing
    /// any dispatcher.
    pub fn health(&self) -> HealthReport {
        let registry_ok = self.registry.lock().unwrap().get().is_ok();
        // Never held with the state lock.
        let prewarm = self.prewarm.health();
        let vram = self.ledger.health();
        let state = self.state.lock().unwrap();
        let mut models: Vec<ModelHealth> = state
            .models
            .iter()
            .map(|(inference_id, handle)| {
                let stats = &handle.stats;
                ModelHealth {
                    inference_id: inference_id.clone(),
                    generation: handle.generation,
                    cache_keys: state.cache.cache_keys(inference_id),
                    replicas: ReplicaHealth {
                        total: stats.replicas_total.load(Relaxed),
                        free: stats.replicas_free.load(Relaxed),
                    },
                    queue_depth: stats.queue_len.load(Relaxed),
                    in_flight_windows: stats.in_flight_windows.load(Relaxed),
                    last_grant_units: match stats.last_grant_units.load(Relaxed) {
                        // 0 = no grant yet (real budgets are >= 1).
                        0 => None,
                        units => Some(units),
                    },
                    last_window_items: match stats.last_window_items.load(Relaxed) {
                        0 => None,
                        items => Some(items),
                    },
                    desired_in_flight_items: match stats.desired_in_flight_items.load(Relaxed) {
                        // 0 = not computed yet (nothing dispatched).
                        0 => None,
                        items => Some(items),
                    },
                    total_predict_requests: stats.total_predict_requests.load(Relaxed),
                    total_batches: stats.total_batches.load(Relaxed),
                    queue_bound_windows: stats.queue_bound_windows.load(Relaxed),
                    cost: handle.cost.into(),
                    replicas_detail: handle
                        .telemetry
                        .iter()
                        .map(ReplicaTelemetryHealth::snapshot)
                        .collect(),
                }
            })
            .collect();
        models.sort_by(|a, b| a.inference_id.cmp(&b.inference_id));
        // On a unified-memory host the ledger's total (the first worker's
        // report) replaces the inventory's seed.
        let mut gpus = self.cfg.gpus.priced_gpus().unwrap_or_default();
        super::ledger::publish_adopted_totals(&mut gpus, &vram);
        let now = Instant::now();
        let wall_now = Local::now();
        let mut load_cooldowns: Vec<LoadCooldownHealth> = state
            .cooldowns
            .entries
            .iter()
            .map(|(inference_id, entry)| {
                let remaining = entry.until.saturating_duration_since(now);
                LoadCooldownHealth {
                    inference_id: inference_id.clone(),
                    failures: entry.failures,
                    last_error: entry.last_error.clone(),
                    retry_at: (wall_now
                        + chrono::Duration::from_std(remaining)
                            .unwrap_or_else(|_| chrono::Duration::zero()))
                    .to_rfc3339(),
                    retry_after_secs: remaining.as_secs(),
                    window_secs: entry.window.as_secs(),
                }
            })
            .collect();
        load_cooldowns.sort_by(|a, b| a.inference_id.cmp(&b.inference_id));
        HealthReport {
            status: if state.shutting_down {
                "shutting_down"
            } else {
                "ok"
            }
            .to_owned(),
            shutting_down: state.shutting_down,
            registry_ok,
            model_count: models.len(),
            models,
            prewarm,
            gpus,
            vram,
            load_cooldowns,
            inference_clients: crate::inferio_client::endpoint_health(),
            upstream_inference_clients: None,
            predict_body_budget: crate::inferio::http::predict_body_budget_health(),
        }
    }

    /// The prewarm pool (design §8), for the eager task and tests.
    pub(crate) fn prewarm_pool(&self) -> &Arc<PrewarmPool> {
        &self.prewarm
    }

    pub(crate) fn registry_cache(&self) -> &Arc<StdMutex<RegistryCache>> {
        &self.registry
    }

    /// Refuse new work and wake queued callers as soon as shutdown starts.
    /// Never wait for workers here. Job cancellation and the writer flush have
    /// priority over waiting for the graceful worker drain.
    pub(crate) fn begin_shutdown(&self) {
        if let Some(handle) = self.sweeper.lock().unwrap().take() {
            handle.abort();
        }
        let mut state = self.state.lock().unwrap();
        state.shutting_down = true;
        for (_, handle) in std::mem::take(&mut state.models) {
            state.draining.push(handle.stop());
        }
        state.cache = CacheState::default();
    }

    /// Join the graceful drain, starting it here for standalone callers.
    /// Write-locking `load_barrier` waits for in-flight loads to park their
    /// discarded workers in `draining`, so the second drain awaits them too.
    pub async fn shutdown(&self) {
        self.begin_shutdown();
        // Dropping a Tokio JoinHandle detaches the task. If the gateway's
        // shutdown deadline expires, cancel outstanding dispatchers so their
        // workers and process-group guards are dropped while still supervised.
        struct Drain(Vec<JoinHandle<()>>);
        impl Drop for Drain {
            fn drop(&mut self) {
                for task in &self.0 {
                    task.abort();
                }
            }
        }
        let mut handles = Drain(std::mem::take(&mut self.state.lock().unwrap().draining));
        let drain = async {
            {
                let _drain_guard = self.load_barrier.write().await;
                let mut state = self.state.lock().unwrap();
                handles.0.append(&mut state.draining);
            }
            for handle in &mut handles.0 {
                if let Err(err) = handle.await
                    && err.is_panic()
                {
                    tracing::error!("inferio dispatcher task panicked during shutdown: {err}");
                }
            }
        };
        tokio::join!(drain, self.prewarm.shutdown());
        // Last: flush calibration still behind the store's write debounce.
        if let Some(calibration) = self.cfg.calibration.clone() {
            let _ = tokio::task::spawn_blocking(move || calibration.flush()).await;
        }
    }

    /// A successful load proves only that the weights fit. A completed
    /// window clears the streak for that device, just as on the priced path.
    pub(super) fn clear_unpriced_deaths(
        &self,
        inference_id: &str,
        generation: u64,
        gpu: Option<String>,
    ) {
        let mut state = self.state.lock().unwrap();
        if state
            .models
            .get(inference_id)
            .is_none_or(|handle| handle.generation != generation)
        {
            return;
        }
        if !state.unpriced_worked.contains(inference_id) {
            state.unpriced_worked.insert(inference_id.to_owned());
        }
        if let Some(devices) = state.unpriced_deaths.get_mut(inference_id) {
            devices.remove(&gpu);
            if devices.is_empty() {
                state.unpriced_deaths.remove(inference_id);
            }
        }
    }

    /// After a fatal worker death: drop the model from all bookkeeping so the
    /// next predict reloads it. The generation guards against a respawn race.
    ///
    /// `deaths` holds each death's GPU and message. The first death on a GPU
    /// the ledger now refuses the model on (it did not fit the card) sets the
    /// load-failure cooldown to the rest of that refusal, with its message;
    /// also when the model was unloaded meanwhile.
    pub(super) fn handle_worker_death(
        &self,
        inference_id: &str,
        generation: u64,
        deaths: &[Death],
    ) {
        let mut state = self.state.lock().unwrap();
        let mut window = deaths.iter().find_map(|death| {
            let (left, failures) = self
                .ledger
                .refusal_left(inference_id, death.gpu.as_deref()?)?;
            state
                .cooldowns
                .pause(inference_id, failures, &death.message, left);
            Some(left)
        });
        let matches = state
            .models
            .get(inference_id)
            .is_some_and(|handle| handle.generation == generation);
        if !matches {
            return;
        }
        // A grantless engine, or a worker with no reliable device identity,
        // never settles a grant. Bound repeated crashes here, without
        // attributing a memory cost. A replica set lost together costs at
        // most one strike per device. Aborts, idle exits and trims cost none.
        let mut counted = HashSet::new();
        let limit = self
            .cfg
            .loads
            .cooldown_max
            .min(Duration::from_secs(MAX_COOLDOWN_SECS));
        for death in deaths
            .iter()
            .filter(|death| death.unpriced_predict && !limit.is_zero())
        {
            if !counted.insert(death.gpu.as_deref()) {
                continue;
            }
            let strikes = state
                .unpriced_deaths
                .entry(inference_id.to_owned())
                .or_default()
                .entry(death.gpu.clone())
                .or_default();
            *strikes = strikes.saturating_add(1);
            let failures = *strikes;
            let allowed = if death.crashed && state.unpriced_worked.contains(inference_id) {
                super::ledger::CRASHES_AFTER_WORK
            } else {
                super::ledger::OOM_WINDOWS_AT_FLOOR
            };
            if failures >= allowed {
                let last_error = format!(
                    "Worker exited during {failures} consecutive predictions. Check the worker logs and available memory. Reloads are paused for {} s.",
                    limit.as_secs()
                );
                state
                    .cooldowns
                    .pause(inference_id, failures, &last_error, limit);
                window = Some(limit);
            }
        }
        tracing::warn!(
            model = %inference_id,
            cooldown_secs = window.map(|window| window.as_secs_f64()),
            "worker died fatally; dropping model from all caches"
        );
        Self::forget_model(&mut state, inference_id);
    }

    /// Drop a model whose dispatcher is ending from all bookkeeping, keeping
    /// its task for shutdown to await.
    fn forget_model(state: &mut ManagerState, inference_id: &str) {
        if let Some(handle) = state.models.remove(inference_id) {
            state.draining.push(handle.task);
            state.cache.remove_everywhere(inference_id);
        }
    }

    /// Sweeper tick: expire TTLs, reap drain tasks, have each dispatcher check
    /// its idle replicas are alive, and flag idle residents' allocator pools.
    fn sweep(&self) {
        let mut state = self.state.lock().unwrap();
        if state.shutting_down {
            return;
        }
        state.draining.retain(|handle| !handle.is_finished());
        let policy = self.cfg.loads;
        state.cooldowns.prune(&policy, Instant::now());
        let unloads = state.cache.expire(Local::now());
        for id in unloads {
            Self::begin_unload(&mut state, &id);
        }
        for handle in state.models.values() {
            let _ = handle.tx.send(DispatchMsg::ReapIdle);
        }
        drop(state);
        // Before the delivery below, so the release goes out on this tick.
        self.ledger.flag_idle_pool_releases();
        self.deliver_pending_trims();
    }

    /// Route the ledger's idle-resident trim requests to the dispatchers that
    /// own those replicas. A model no longer in `state.models` gets nothing.
    fn deliver_pending_trims(&self) {
        let trims = self.ledger.take_pending_trims();
        if trims.is_empty() {
            return;
        }
        let state = self.state.lock().unwrap();
        for trim in trims {
            if let Some(handle) = state.models.get(&trim.inference_id) {
                let _ = handle.tx.send(DispatchMsg::Trim {
                    worker: trim.worker,
                    trigger: trim.trigger,
                });
            }
        }
    }

    /// Send the dispatcher a Shutdown and keep its task for shutdown to await.
    fn begin_unload(state: &mut ManagerState, inference_id: &str) {
        if let Some(handle) = state.models.remove(inference_id) {
            tracing::debug!(model = %inference_id, "unloading model");
            state.draining.push(handle.stop());
        }
    }

    /// One pass of the load bookkeeping under the state mutex: renew the LRU
    /// entry, evict, and decide whether this caller is done. Called on the fast
    /// path and again under the model's load lock (double-checked load); only
    /// the second call sets `take_spawn_pin`.
    fn touch_and_check(
        &self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        pin_for_predict: bool,
        take_spawn_pin: bool,
    ) -> Result<TouchOutcome> {
        let mut state = self.state.lock().unwrap();
        if state.shutting_down {
            return Err(Unattempted::unloaded("the model manager is shutting down"));
        }
        let unloads =
            state
                .cache
                .touch_load(inference_id, cache_key, lru_size, ttl_seconds, Local::now());
        for id in &unloads {
            Self::begin_unload(&mut state, id);
        }
        if !state.cache.refs_non_empty(inference_id) {
            bail!(
                "lru_size {lru_size} evicted {inference_id} from cache '{cache_key}' immediately; refusing to load"
            );
        }
        if let Some(handle) = state.models.get(inference_id) {
            if pin_for_predict {
                let tx = handle.tx.clone();
                state.cache.pin(inference_id);
                let guard = PinGuard::adopt(
                    self,
                    inference_id,
                    Some((cache_key.to_owned(), ttl_seconds)),
                );
                return Ok(TouchOutcome::Ready(Some((tx, guard))));
            }
            return Ok(TouchOutcome::Ready(None));
        }
        let spawn_pin = take_spawn_pin.then(|| {
            state.cache.pin(inference_id);
            PinGuard::adopt(self, inference_id, None)
        });
        Ok(TouchOutcome::NeedsSpawn(spawn_pin))
    }

    /// Refuse the load while the model is cooling down (not for loaded models).
    fn check_load_cooldown(&self, inference_id: &str) -> Result<()> {
        let now = Instant::now();
        let state = self.state.lock().unwrap();
        let Some(entry) = state.cooldowns.active(inference_id, now) else {
            return Ok(());
        };
        let remaining = entry.until.saturating_duration_since(now);
        let error = LoadCooldownError {
            model: inference_id.to_owned(),
            failures: entry.failures,
            last_error: entry.last_error.clone(),
            retry_at: Local::now()
                + chrono::Duration::from_std(remaining)
                    .unwrap_or_else(|_| chrono::Duration::zero()),
            retry_after_secs: remaining.as_secs_f64().ceil().max(1.0) as u64,
        };
        drop(state);
        tracing::debug!(
            model = %inference_id,
            failures = error.failures,
            retry_after_secs = error.retry_after_secs,
            "refusing a load: the model is in its load-failure cooldown"
        );
        Err(anyhow::Error::new(error))
    }

    /// Undo the bookkeeping of a load refused before it ran.
    fn forget_refused_load(&self, inference_id: &str, cache_key: &str, pin: Option<PinGuard>) {
        let mut state = self.state.lock().unwrap();
        if let Some(pin) = pin {
            pin.release_locked(&mut state.cache);
        }
        let outcome = state.cache.remove(cache_key, inference_id);
        if let Some(id) = outcome.unload {
            Self::begin_unload(&mut state, &id);
        }
    }

    /// Lock 2. The guard exists before the wait, so a cancelled caller tidies.
    async fn lock_model_load<'a>(&'a self, inference_id: &'a str) -> ModelLoadGuard<'a> {
        let lock = {
            let mut locks = self.load_locks.lock().unwrap();
            Arc::clone(
                locks
                    .entry(inference_id.to_owned())
                    .or_insert_with(|| Arc::new(TokioMutex::new(()))),
            )
        };
        let mut handle = ModelLoadGuard {
            manager: self,
            inference_id,
            lock,
            guard: None,
        };
        handle.guard = Some(Arc::clone(&handle.lock).lock_owned().await);
        handle
    }

    /// One permit (lock 3) per distinct GPU the replica set lands on, in
    /// sorted key order. An unresolved device key takes every GPU's permit
    /// plus the unresolved bucket.
    async fn acquire_load_admission(
        &self,
        inference_id: &str,
        device_keys: &[Option<String>],
    ) -> Vec<OwnedSemaphorePermit> {
        let mut wanted: Vec<&str> = device_keys.iter().flatten().map(String::as_str).collect();
        if device_keys.iter().any(Option::is_none) {
            wanted.push(UNRESOLVED_DEVICE_ADMISSION_KEY);
            wanted.extend(
                self.cfg
                    .gpus
                    .gpus()
                    .unwrap_or_default()
                    .iter()
                    .map(|gpu| gpu.uuid.as_str()),
            );
        }
        wanted.sort_unstable();
        wanted.dedup();
        let permits = self.cfg.loads.max_concurrent_loads.max(1);
        let mut held = Vec::with_capacity(wanted.len());
        for gpu in wanted {
            let gate = {
                let mut gates = self.load_admission.lock().unwrap();
                Arc::clone(
                    gates
                        .entry(gpu.to_owned())
                        .or_insert_with(|| Arc::new(Semaphore::new(permits))),
                )
            };
            if gate.available_permits() == 0 {
                tracing::debug!(
                    model = %inference_id,
                    gpu = %gpu,
                    max_concurrent_loads = permits,
                    "waiting for the GPU's load-admission gate"
                );
            }
            held.push(
                gate.acquire_owned()
                    .await
                    .expect("the load admission semaphores are never closed"),
            );
        }
        held
    }

    /// The shared load path. Fast path: one `state` critical section serves a
    /// resident model without awaiting any lock. Slow path: barrier, model
    /// lock, the bookkeeping again, then the spawn under the admission gate.
    ///
    /// With `pin_for_predict` the pin is taken atomically with the loaded-check
    /// and returned as a [`PinGuard`].
    async fn ensure_loaded(
        &self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        pin_for_predict: bool,
        prewarm_hint: bool,
    ) -> Result<Option<(mpsc::UnboundedSender<DispatchMsg>, PinGuard)>> {
        if let TouchOutcome::Ready(sender) = self.touch_and_check(
            inference_id,
            cache_key,
            lru_size,
            ttl_seconds,
            pin_for_predict,
            false,
        )? {
            return Ok(sender);
        }
        if let Err(cooldown) = self.check_load_cooldown(inference_id) {
            self.forget_refused_load(inference_id, cache_key, None);
            return Err(cooldown);
        }

        let _drain_guard = self.load_barrier.read().await;
        let _model_guard = self.lock_model_load(inference_id).await;

        let spawn_pin = match self.touch_and_check(
            inference_id,
            cache_key,
            lru_size,
            ttl_seconds,
            pin_for_predict,
            true,
        )? {
            TouchOutcome::Ready(sender) => return Ok(sender),
            TouchOutcome::NeedsSpawn(pin) => pin.expect("the second pass takes the spawn pin"),
        };
        // Again: the load we queued behind may have just failed.
        if let Err(cooldown) = self.check_load_cooldown(inference_id) {
            self.forget_refused_load(inference_id, cache_key, Some(spawn_pin));
            return Err(cooldown);
        }

        let spawn_result = self.spawn_model(inference_id).await;
        let mut state = self.state.lock().unwrap();
        // Under the same lock as the bookkeeping below, so no sweep interleaves.
        spawn_pin.release_locked(&mut state.cache);
        let SpawnedModel {
            workers,
            admissions,
            device_keys,
            registry_default_batch,
            impl_class,
            claim_eligible,
            cost,
        } = match spawn_result {
            Ok(spawned) => spawned,
            Err(LoadFailure {
                error,
                costed_worker,
            }) => {
                let outcome = state.cache.remove(cache_key, inference_id);
                if let Some(id) = outcome.unload {
                    Self::begin_unload(&mut state, &id);
                }
                let chain = format!("{error:#}");
                // Refused after repeated deaths: no further failed load, but
                // the answer the pause itself gives.
                if let Some(refusal) = error.downcast_ref::<OversizedLoad>()
                    && let Some(left) = refusal.refusal_duration
                {
                    state
                        .cooldowns
                        .pause(inference_id, refusal.failures, &chain, left);
                    drop(state);
                    return self.check_load_cooldown(inference_id).and(Err(error));
                }
                let window = costed_worker
                    .then(|| {
                        state.cooldowns.note_failure(
                            inference_id,
                            &chain,
                            &self.cfg.loads,
                            Instant::now(),
                        )
                    })
                    .flatten();
                let failures = state
                    .cooldowns
                    .entries
                    .get(inference_id)
                    .map_or(0, |entry| entry.failures);
                drop(state);
                if let Some(window) = window {
                    tracing::warn!(
                        model = %inference_id,
                        failures,
                        cooldown_secs = window.as_secs_f64(),
                        "load failed; refusing further loads of this model until the \
                         cooldown expires"
                    );
                }
                return Err(error.context(format!("failed to load model {inference_id}")));
            }
        };
        if state.shutting_down || !state.cache.refs_non_empty(inference_id) {
            // Unloaded or shut down mid-spawn: discard the whole set.
            drop(admissions);
            let discard = tokio::spawn(async move {
                futures_util::future::join_all(workers.into_iter().map(Worker::shutdown)).await;
            });
            state.draining.push(discard);
            drop(state);
            return Err(Unattempted::unloaded(format!(
                "model {inference_id} was unloaded while it was loading"
            )));
        }
        let generation = state.next_generation;
        state.next_generation += 1;
        let (tx, rx) = mpsc::unbounded_channel();
        let stats = Arc::new(ModelStats::default());
        stats.replicas_total.store(workers.len(), Relaxed);
        stats.replicas_free.store(workers.len(), Relaxed);
        let telemetry: Vec<TelemetryHandle> = workers.iter().map(Worker::telemetry).collect();
        let context = DispatcherContext {
            inference_id: inference_id.to_owned(),
            generation,
            cost,
            unpriced_window_items: registry_default_batch.unwrap_or(self.cfg.default_max_batch),
            manager: self.weak.get().cloned().expect("weak self is set in new()"),
            stats: Arc::clone(&stats),
            unload_grace: self.cfg.spawn.deadlines.unload_grace,
        };
        // Every replica serves one FIFO queue, sized against its own GPU.
        let replicas: Vec<Replica> = workers
            .into_iter()
            .zip(admissions)
            .zip(device_keys)
            .map(|((worker, admission), device_key)| Replica::new(worker, admission, device_key))
            .collect();
        let task = tokio::spawn(run_dispatcher(context, replicas, rx));
        let sender = if pin_for_predict {
            state.cache.pin(inference_id);
            let guard = PinGuard::adopt(
                self,
                inference_id,
                Some((cache_key.to_owned(), ttl_seconds)),
            );
            Some((tx.clone(), guard))
        } else {
            None
        };
        state.models.insert(
            inference_id.to_owned(),
            ModelHandle {
                tx,
                task,
                generation,
                stats,
                cost,
                telemetry,
            },
        );
        state.cooldowns.clear(inference_id);
        drop(state);
        // Lazy warm, unless the request said prewarm=false or no replica could
        // ever claim the warm worker.
        if prewarm_hint && claim_eligible {
            self.prewarm.lazy_warm(&impl_class);
        }
        Ok(sender)
    }

    /// Spawn + handshake + configure + load the model's whole WorkerSet
    /// (design §8): one pinned worker per `device_pins` entry, loaded
    /// concurrently; any failure kills the others, so the load yields the whole
    /// set or nothing. At most one replica comes from the prewarm pool.
    async fn spawn_model(&self, inference_id: &str) -> Result<SpawnedModel, LoadFailure> {
        // Failures here are config errors and do not arm the cooldown.
        let (spec, registry_default_batch, cost) = {
            let mut registry = self.registry.lock().unwrap();
            let resolved = registry
                .get()
                .context("failed to load the inference registry")
                .and_then(|snapshot| {
                    let mut spec = snapshot.spawn_spec(inference_id)?;
                    // A CPU-capable model may not support this accelerator.
                    // Resolve its default here, before choosing a warm
                    // worker or charging a device. Explicit pins still win.
                    if spec.device_pins == [None]
                        && self.cfg.gpus.resolve_device_key(None).as_deref()
                            != Some(super::cpu::DEVICE_KEY)
                        && super::capability::prefers_cpu(
                            &snapshot,
                            inference_id,
                            self.cfg.gpus.accelerator_kind(),
                        )
                    {
                        spec.device_pins[0] = Some(super::cpu::DEVICE_KEY.to_owned());
                    }
                    Ok((
                        spec,
                        registry_default_batch(&snapshot, inference_id),
                        CostDimension::resolve(&snapshot, inference_id),
                    ))
                });
            match resolved {
                Ok(resolved) => resolved,
                Err(error) => {
                    return Err(LoadFailure {
                        error,
                        costed_worker: false,
                    });
                }
            }
        };
        tracing::debug!(
            model = %inference_id,
            unit = cost.unit.as_str(),
            aggregation = cost.aggregation.map(|value| value.as_str()),
            epoch = cost.epoch,
            seed_units = cost.seed_units,
            priced = cost.scales(),
            degraded = cost.degraded,
            "resolved cost dimension"
        );
        let replica_count = spec.device_pins.len();
        let device_pins: Vec<Option<String>> = spec
            .device_pins
            .iter()
            .map(|pin| self.cfg.gpus.resolve_pin(pin.as_deref()))
            .collect();
        // The same entries as ledger keys.
        let device_keys: Vec<Option<String>> = spec
            .device_pins
            .iter()
            .map(|pin| {
                // A failed host RAM probe leaves no CPU ledger row, but
                // the worker still needs its CPU placement marker.
                if super::gpu::is_cpu_request(pin.as_deref()) {
                    Some(super::cpu::DEVICE_KEY.to_owned())
                } else {
                    self.cfg.gpus.resolve_device_key(pin.as_deref())
                }
            })
            .collect();
        // Lock 3, held through the `load`.
        let _admission = self
            .acquire_load_admission(inference_id, &device_keys)
            .await;
        // A pooled worker needs the same pin and the same CPU placement.
        let pool_pin = self.cfg.gpus.default_pin();
        let pool_on_cpu =
            self.cfg.gpus.resolve_device_key(None).as_deref() == Some(super::cpu::DEVICE_KEY);
        let claim_replica = (spec.env.is_empty() && spec.env_remove.is_empty())
            .then(|| {
                (0..replica_count).find(|&replica| {
                    device_pins[replica] == pool_pin
                        && (device_keys[replica].as_deref() == Some(super::cpu::DEVICE_KEY))
                            == pool_on_cpu
                })
            })
            .flatten();
        let mut claimed = match claim_replica {
            Some(_) => {
                self.prewarm
                    .claim(&spec.impl_class, pool_pin.as_deref(), pool_on_cpu)
                    .await
            }
            None => None,
        };
        // Keep one slot per replica, including unpriced loads. Each
        // registration exchanges its estimate for the actual resident.
        // Failed and cancelled loads release their guards on drop.
        let mut load_reservations: Vec<Option<LoadReservation>> = Vec::with_capacity(replica_count);
        for key in &device_keys {
            let reservation = match key {
                Some(gpu) => {
                    self.ledger
                        .reserve_load(inference_id, cost, gpu, None)
                        .await
                }
                None => Ok(self.ledger.reserve_masked_load(inference_id, cost)),
            };
            match reservation {
                Ok(reservation) => load_reservations.push(reservation),
                // Arms the cooldown although no worker was spawned.
                Err(oversized) => {
                    return Err(LoadFailure {
                        error: anyhow::Error::new(oversized),
                        costed_worker: true,
                    });
                }
            }
        }
        let spawns: Vec<_> = device_pins
            .iter()
            .enumerate()
            .map(|(replica, device)| {
                let claimed = if Some(replica) == claim_replica {
                    claimed.take()
                } else {
                    None
                };
                let spec = &spec;
                let device = device.clone();
                let spawn =
                    (self.cfg.gpus).spawn_config(&self.cfg.spawn, device_keys[replica].as_deref());
                async move {
                    let mut worker = match claimed {
                        Some(worker) => {
                            match self
                                .configure_claimed(
                                    worker,
                                    inference_id,
                                    spec,
                                    device.clone(),
                                    &spawn,
                                )
                                .await
                            {
                                Ok(worker) => worker,
                                Err(err) => return Err(err),
                            }
                        }
                        None => {
                            Worker::spawn_configured(&spawn, inference_id, spec, device).await?
                        }
                    };
                    if let Err(err) = worker.load().await {
                        worker.kill().await;
                        return Err(err);
                    }
                    anyhow::Ok((replica, worker))
                }
            })
            .collect();
        let mut workers: Vec<Worker> = Vec::with_capacity(replica_count);
        let mut admissions: Vec<Option<Admission>> = Vec::with_capacity(replica_count);
        let mut first_error: Option<anyhow::Error> = None;
        let results = futures_util::future::join_all(spawns).await;
        // Scoped: a `&Worker` is not `Send` on Windows and must not live
        // across the kill below.
        let (reported_canvas, reported_tokens) = {
            let reported = |read: fn(&LoadReport) -> Option<u32>| {
                results
                    .iter()
                    .filter_map(|result| result.as_ref().ok())
                    .find_map(|(_, worker)| {
                        let handle = worker.telemetry();
                        let telemetry = match handle.lock() {
                            Ok(telemetry) => telemetry,
                            Err(poisoned) => poisoned.into_inner(),
                        };
                        telemetry
                            .load
                            .as_ref()
                            .and_then(|stamped| read(&stamped.value))
                    })
            };
            (
                reported(|report| report.canvas_pixels),
                reported(|report| report.max_tokens),
            )
        };
        let cost = per_item_caps_in_force(inference_id, cost, reported_canvas, reported_tokens);
        for result in results {
            match result {
                Ok((replica, worker)) => {
                    tracing::debug!(
                        model = %inference_id,
                        replica,
                        device = device_pins[replica].as_deref().unwrap_or("<unpinned>"),
                        "replica loaded"
                    );
                    // The GPU the worker reports is authoritative; `None` is
                    // the unpriced path.
                    admissions.push(self.ledger.register_loaded_worker(
                        inference_id,
                        cost,
                        &worker.telemetry(),
                        device_keys[replica].as_deref(),
                        load_reservations[replica].as_mut(),
                    ));
                    workers.push(worker);
                }
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_error {
            drop(admissions);
            futures_util::future::join_all(workers.into_iter().map(Worker::kill)).await;
            return Err(LoadFailure {
                error: err,
                costed_worker: true,
            });
        }
        Ok(SpawnedModel {
            workers,
            admissions,
            device_keys,
            registry_default_batch,
            impl_class: spec.impl_class,
            claim_eligible: claim_replica.is_some(),
            cost,
        })
    }

    /// Bind a claimed prewarmed worker to the model. A fatal error falls back
    /// to one fresh spawn; a [`WorkerError`] is returned as is.
    async fn configure_claimed(
        &self,
        mut worker: Worker,
        inference_id: &str,
        spec: &SpawnSpec,
        device: Option<String>,
        spawn: &WorkerSpawnConfig,
    ) -> Result<Worker> {
        match worker.configure(inference_id, &spec.config_kwargs).await {
            Ok(()) => Ok(worker),
            Err(err) if err.downcast_ref::<WorkerError>().is_some() => {
                worker.kill().await;
                Err(err)
            }
            Err(err) => {
                tracing::warn!(
                    model = %inference_id,
                    "claimed prewarmed worker died before configure; falling back to a fresh spawn: {err:#}"
                );
                // The fatal path already killed and reaped the child.
                Worker::spawn_configured(spawn, inference_id, spec, device).await
            }
        }
    }

    /// Test hook: a loaded model's generation, for asserting reuse vs respawn.
    #[cfg(test)]
    pub(crate) fn loaded_generation(&self, inference_id: &str) -> Option<u64> {
        self.state
            .lock()
            .unwrap()
            .models
            .get(inference_id)
            .map(|handle| handle.generation)
    }

    /// Test hook: `inference_id` loaded, with the returned mailbox standing in
    /// for its dispatcher.
    #[cfg(test)]
    pub(crate) fn install_dispatcher_for_test(
        &self,
        inference_id: &str,
        cost: CostDimension,
        telemetry: Vec<TelemetryHandle>,
    ) -> mpsc::UnboundedReceiver<DispatchMsg> {
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = ModelHandle {
            tx,
            task: tokio::spawn(async {}),
            generation: 1,
            stats: Arc::new(ModelStats::default()),
            cost,
            telemetry,
        };
        self.state
            .lock()
            .unwrap()
            .models
            .insert(inference_id.to_owned(), handle);
        rx
    }
}

/// The per-item caps (`pixel` canvas, `token` window) folded into the cost
/// dimension. The registry's figure wins; the load report fills in a cap only
/// the loaded model can see (a downloaded processor or tokenizer config).
fn per_item_caps_in_force(
    inference_id: &str,
    cost: CostDimension,
    reported_canvas: Option<u32>,
    reported_tokens: Option<u32>,
) -> CostDimension {
    let resolve = |declared: Option<u32>, reported: Option<u32>| match (declared, reported) {
        (Some(declared), _) => (Some(declared), "the registry"),
        (None, Some(measured)) => (Some(measured), "the loaded impl, via its load report"),
        (None, None) => (None, "nothing"),
    };
    let canvas_pixels = if let Some(super::cost::CostAggregation::TiledSum(grid)) = cost.aggregation
    {
        tracing::debug!(
            model = %inference_id,
            ?grid,
            "pricing each input by its processor's tile grid"
        );
        cost.canvas_pixels
    } else if cost.unit == CostUnit::Pixel {
        let (canvas_pixels, source) = resolve(cost.canvas_pixels, reported_canvas);
        match canvas_pixels {
            Some(pixels) => tracing::debug!(
                model = %inference_id,
                canvas_pixels = pixels,
                "pricing each input at min(raw pixels, {pixels}), the canvas {source} states"
            ),
            None => tracing::debug!(
                model = %inference_id,
                "no per-item pixel canvas declared or reported; pricing raw \
                 submitted pixels, uncapped"
            ),
        }
        canvas_pixels
    } else {
        None
    };
    let max_tokens = if cost.unit == CostUnit::Token {
        let (max_tokens, source) = resolve(cost.max_tokens, reported_tokens);
        match max_tokens {
            Some(tokens) => tracing::debug!(
                model = %inference_id,
                max_tokens = tokens,
                "pricing each input at min(raw tokens, {tokens}), the sequence \
                 window {source} states"
            ),
            None => tracing::debug!(
                model = %inference_id,
                "no per-item token window declared or reported; pricing raw \
                 submitted tokens"
            ),
        }
        max_tokens
    } else {
        None
    };
    CostDimension {
        canvas_pixels,
        max_tokens,
        ..cost
    }
}

/// `default_batch_size` from registry metadata (id over group); `<= 0` is absent.
fn registry_default_batch(registry: &Registry, full_inference_id: &str) -> Option<u32> {
    let (group_name, inference_id) = full_inference_id.split_once('/')?;
    let group = registry.groups.get(group_name)?;
    let entry = group.inference_ids.get(inference_id)?;
    let value = entry
        .metadata
        .get("default_batch_size")
        .or_else(|| group.group_metadata.get("default_batch_size"))?;
    let value = value.as_i64()?;
    u32::try_from(value).ok().filter(|value| *value > 0)
}

#[cfg(test)]
mod tests {
    use super::super::calibration::{ProfileQuery, ProfileSeed, ProfileUpdate};
    use super::super::cost::CostAggregation;
    use super::super::ledger::{IDLE_POOL_RELEASE, WindowOutcome};
    use super::super::registry::RegistryConfig;
    use super::super::worker::WorkerDeadlines;
    use super::super::worker::testing::test_spawn_config;
    use super::super::worker::{BatchMeasurement, Timestamped, WorkerTelemetry};
    use super::*;
    use crate::db::ledger::MAX_ERROR_BYTES;
    use serde_json::json;
    use std::fs;

    // Pure state-machine tests (no workers, injected clock).

    fn at(now: DateTime<Local>, seconds: i64) -> DateTime<Local> {
        now + chrono::Duration::seconds(seconds)
    }

    /// Eviction is oldest-first, a repeated load renews the position, and the
    /// evicted model is reported for unload.
    #[test]
    fn lru_evicts_oldest_first() {
        let now = Local::now();
        let mut cache = CacheState::default();
        assert!(cache.touch_load("g/a", "k", 2, -1, now).is_empty());
        assert!(cache.touch_load("g/b", "k", 2, -1, now).is_empty());
        let unloads = cache.touch_load("g/c", "k", 2, -1, now);
        assert_eq!(unloads, vec!["g/a".to_string()], "oldest evicted");
        assert!(!cache.refs_non_empty("g/a"));
        assert!(cache.refs_non_empty("g/b") && cache.refs_non_empty("g/c"));

        // Renewing `b` makes `c` the oldest, so the next insert evicts it.
        cache.touch_load("g/b", "k", 2, -1, now);
        let unloads = cache.touch_load("g/d", "k", 2, -1, now);
        assert_eq!(unloads, vec!["g/c".to_string()], "renewal reorders");
    }

    /// A second model of a full slot does not evict one that is loading or
    /// answering. The slot is back to size at the first call or sweep that
    /// finds it free.
    #[test]
    fn a_pinned_model_is_not_evicted_by_another_of_its_slot() {
        let now = Local::now();
        let mut cache = CacheState::default();
        cache.touch_load("g/a", "k", 1, -1, now);
        cache.pin("g/a");
        assert!(cache.touch_load("g/b", "k", 1, -1, now).is_empty());
        assert!(cache.refs_non_empty("g/a") && cache.refs_non_empty("g/b"));
        assert_eq!(cache.touch_load("g/c", "k", 1, -1, now), ["g/b"]);
        cache.unpin("g/a");
        assert_eq!(cache.touch_load("g/c", "k", 1, -1, now), ["g/a"]);
        cache.pin("g/c");
        assert!(cache.touch_load("g/d", "k", 1, -1, now).is_empty());
        assert!(cache.expire(now).is_empty());
        cache.unpin("g/c");
        assert_eq!(cache.expire(now), ["g/c"]);
        assert!(cache.expire(now).is_empty() && cache.refs_non_empty("g/d"));
        // A caller that keeps nothing still keeps nothing.
        cache.pin("g/d");
        assert_eq!(cache.touch_load("g/d", "k", 0, -1, now), ["g/d"]);
    }

    /// A model unloads only when its last cache-key reference goes, whether
    /// that happens through `remove` or through `clear` of a whole key.
    #[test]
    fn model_unloads_only_when_last_ref_removed() {
        let now = Local::now();
        let mut cache = CacheState::default();
        cache.touch_load("g/a", "k1", 10, -1, now);
        cache.touch_load("g/a", "k2", 10, -1, now);

        let outcome = cache.remove("k1", "g/a");
        assert!(outcome.was_present);
        assert_eq!(outcome.unload, None, "still referenced by k2");
        let outcome = cache.remove("k2", "g/a");
        assert_eq!(outcome.unload, Some("g/a".to_string()), "last ref gone");
        assert!(!cache.refs_non_empty("g/a"));
        // Removing a non-existent entry reports absence.
        assert!(!cache.remove("k2", "g/a").was_present);

        cache.touch_load("g/only", "k1", 10, -1, now);
        cache.touch_load("g/shared", "k1", 10, -1, now);
        cache.touch_load("g/shared", "k2", 10, -1, now);
        let (count, unloads) = cache.clear("k1");
        assert_eq!((count, unloads), (2, vec!["g/only".to_string()]));
        assert!(cache.refs_non_empty("g/shared"), "k2 still references it");
        let (count, unloads) = cache.clear("nope");
        assert_eq!((count, unloads.len()), (0, 0), "unknown key clears nothing");
    }

    /// Expiry removes past finite entries, skips ttl -1, and skips pinned ones.
    #[test]
    fn expire_honors_never_and_pins() {
        let now = Local::now();
        let mut cache = CacheState::default();
        cache.touch_load("g/expired", "k", 10, 1, now);
        cache.touch_load("g/never", "k", 10, -1, now);
        cache.touch_load("g/pinned", "k", 10, 1, now);
        cache.pin("g/pinned");

        let unloads = cache.expire(at(now, 5));
        assert_eq!(unloads, vec!["g/expired".to_string()]);
        assert!(cache.refs_non_empty("g/never"), "ttl -1 never expires");
        assert!(
            cache.refs_non_empty("g/pinned"),
            "pinned skipped while expired"
        );

        // Unpinning with a fresh TTL restores the window.
        cache.unpin_restore("g/pinned", "k", 10, at(now, 5));
        assert!(cache.expire(at(now, 6)).is_empty());
        let unloads = cache.expire(at(now, 16));
        assert_eq!(unloads, vec!["g/pinned".to_string()]);
    }

    /// The pin is a refcount: the first of two unpins must not expose the model.
    #[test]
    fn overlapping_pins_do_not_unpin_each_other() {
        let now = Local::now();
        let mut cache = CacheState::default();
        cache.touch_load("g/a", "k", 10, 1, now);
        cache.pin("g/a");
        cache.pin("g/a");

        cache.unpin_restore("g/a", "k", 1, now);
        assert!(
            cache.expire(at(now, 60)).is_empty(),
            "still pinned by the second predict"
        );
        cache.unpin_restore("g/a", "k", 1, at(now, 60));
        assert!(
            cache.expire(at(now, 61)).is_empty(),
            "restored ttl not past"
        );
        assert_eq!(cache.expire(at(now, 62)), vec!["g/a".to_string()]);
    }

    /// Rendering matches the wire's isoformat, `None` is never, and a ttl chrono
    /// cannot represent saturates to Never instead of panicking.
    #[test]
    fn expiration_renders_like_python_isoformat() {
        use chrono::TimeZone;
        let base = Local.with_ymd_and_hms(2026, 7, 5, 12, 34, 56).unwrap();
        assert_eq!(isoformat(&base), "2026-07-05T12:34:56");
        let with_micros = base + chrono::Duration::microseconds(123456);
        assert_eq!(isoformat(&with_micros), "2026-07-05T12:34:56.123456");
        assert_eq!(Expiration::Never.render(), None);

        let now = Local::now();
        assert_eq!(Expiration::new(i64::MAX, now), Expiration::Never);
        assert_eq!(Expiration::new(9_000_000_000_000, now), Expiration::Never);
        assert!(matches!(Expiration::new(60, now), Expiration::At(_)));
        assert_eq!(Expiration::new(-1, now), Expiration::Never);
    }

    /// default_batch_size: group metadata overlaid by id, non-positive absent.
    #[test]
    fn registry_default_batch_merges_group_and_id_metadata() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("a.toml"),
            r#"
[group.g]
config.impl_class = "cls"
[group.g.metadata]
default_batch_size = 8
[group.g.inference_ids.plain]
[group.g.inference_ids.override]
metadata.default_batch_size = 4
[group.g.inference_ids.zero]
metadata.default_batch_size = 0

[group.bare]
config.impl_class = "cls"
[group.bare.inference_ids.x]
"#,
        )
        .unwrap();
        let registry = Registry::load(&RegistryConfig {
            config_dirs: vec![dir.path().to_path_buf()],
        })
        .unwrap();

        assert_eq!(registry_default_batch(&registry, "g/plain"), Some(8));
        assert_eq!(registry_default_batch(&registry, "g/override"), Some(4));
        assert_eq!(
            registry_default_batch(&registry, "g/zero"),
            None,
            "non-positive treated as absent"
        );
        assert_eq!(registry_default_batch(&registry, "bare/x"), None);
        assert_eq!(registry_default_batch(&registry, "missing/x"), None);
    }

    // Integration tests with real worker subprocesses.

    /// Synthetic registry covering every fixture impl.
    const TEST_REGISTRY_TOML: &str = r#"
[external_inputs.manager_test_value]
label = "Manager test value"
required = true
[external_inputs.manager_test_value.source]
type = "environment"
variable = "INFERIO_MANAGER_EXTERNAL_INPUT_XYZ"

[group.echo]
config.impl_class = "echo_test"
[group.echo.inference_ids.test]
[group.echo.inference_ids.second]

[group.slow]
config.impl_class = "slow_test"
[group.slow.inference_ids.test]

# Slow *load*: two ids so a test can load two models concurrently.
[group.slowload]
config.impl_class = "slow_load_test"
config.load_seconds = 3.0
[group.slowload.inference_ids.test]
[group.slowload.inference_ids.second]

[group.hang]
config.impl_class = "hang_test"
[group.hang.inference_ids.test]

[group.batch]
config.impl_class = "batchsize_test"
[group.batch.inference_ids.test]

[group.failbatch]
config.impl_class = "failbatch_test"
[group.failbatch.inference_ids.test]

[group.dying]
config.impl_class = "dying_test"
[group.dying.inference_ids.test]

# Dies while idle, a second after load: the liveness-sweep fixture.
[group.idledeath]
config.impl_class = "idle_death_test"
config.die_after_seconds = 1.0
[group.idledeath.inference_ids.test]

[group.nan]
config.impl_class = "nan_test"
[group.nan.inference_ids.test]

[group.externalenv]
config.impl_class = "external_env_test"
[group.externalenv.inference_ids.test.external_inputs.manager_test_value]

[group.missing]
config.impl_class = "does_not_exist"
[group.missing.inference_ids.test]

# Multi-replica WorkerSets; the device pins are env strings the fixture echoes.
[group.device]
config.impl_class = "device_test"
config.devices = ["3", "7"]
metadata.cost.unit = "pixel"
metadata.cost.aggregation = "sum"
metadata.cost.epoch = 4
metadata.cost.seed_units = 1000000
[group.device.inference_ids.test]

# Same fixture with no devices pin: the universal-pinning path.
[group.devplain]
config.impl_class = "device_test"
[group.devplain.inference_ids.test]

[group.speech]
config.impl_class = "prepare_test"
metadata.accelerators = ["cuda", "cpu"]
metadata.cost.unit = "none"
[group.speech.inference_ids.default]
[group.speech.inference_ids.custom]
metadata.accelerators = ["rocm"]
[group.speech.inference_ids.pinned]
config.devices = ["3"]

[group.slowpair]
config.impl_class = "slow_test"
config.replicas = 2
[group.slowpair.inference_ids.test]

[group.dieflag]
config.impl_class = "dieflag_test"
config.replicas = 2
[group.dieflag.inference_ids.test]

# The same fixture, priced: only a model the ledger admitted can be condemned
# by it, and the condemnation is keyed on the card it was admitted to.
[group.dieledger]
config.impl_class = "dieflag_test"
config.devices = ["0"]
metadata.cost.unit = "pixel"
metadata.cost.aggregation = "sum"
metadata.cost.epoch = 4
metadata.cost.seed_units = 1000000
[group.dieledger.inference_ids.test]

# An explicit CPU pin makes this torch-free fixture report the device
# it used, so its fatal windows are charged to the ledger.
[group.diecpu]
config.impl_class = "dieflag_test"
config.devices = ["cpu"]
metadata.cost.unit = "pixel"
metadata.cost.aggregation = "sum"
metadata.cost.epoch = 4
metadata.cost.seed_units = 1000000
[group.diecpu.inference_ids.test]

# Two replicas; the dispatcher takes the GPU-3333 one first.
[group.dieledgerpair]
config.impl_class = "dieflag_test"
config.devices = ["0", "3"]
metadata.cost.unit = "pixel"
metadata.cost.aggregation = "sum"
metadata.cost.epoch = 4
metadata.cost.seed_units = 1000000
[group.dieledgerpair.inference_ids.test]
"#;

    struct TestSetup {
        manager: Arc<ModelManager>,
        _registry_dir: tempfile::TempDir,
    }

    /// Overrides for [`test_manager_with`]. The defaults are the shipped
    /// policies with an unknown GPU inventory, i.e. no pinning.
    struct ManagerOpts {
        sweep_interval: Duration,
        default_max_batch: u32,
        deadlines: WorkerDeadlines,
        gpus: GpuInventory,
        calibration: Option<Arc<dyn CalibrationProfiles>>,
        loads: LoadPolicy,
    }

    impl Default for ManagerOpts {
        fn default() -> Self {
            Self {
                sweep_interval: Duration::from_secs(60),
                default_max_batch: 32,
                deadlines: WorkerDeadlines::default(),
                gpus: GpuInventory::unknown(),
                calibration: None,
                loads: LoadPolicy::default(),
            }
        }
    }

    fn test_manager(sweep_interval: Duration, default_max_batch: u32) -> TestSetup {
        test_manager_with(ManagerOpts {
            sweep_interval,
            default_max_batch,
            ..Default::default()
        })
    }

    fn test_manager_with(opts: ManagerOpts) -> TestSetup {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("registry.toml"), TEST_REGISTRY_TOML).unwrap();
        let registry = Arc::new(StdMutex::new(RegistryCache::new(RegistryConfig {
            config_dirs: vec![dir.path().to_path_buf()],
        })));
        let cfg = ManagerConfig {
            spawn: WorkerSpawnConfig {
                deadlines: opts.deadlines,
                pin_env_var: if opts.gpus.accelerator_kind() == "rocm" {
                    crate::inferio::gpu::HIP_PIN_ENV_VAR
                } else {
                    crate::inferio::gpu::CUDA_PIN_ENV_VAR
                },
                ..test_spawn_config()
            },
            default_max_batch: opts.default_max_batch,
            sweep_interval: opts.sweep_interval,
            loads: opts.loads,
            // Pool disabled: prewarm.rs has its own suite.
            prewarm: PrewarmConfig {
                enabled: false,
                lazy: false,
                always_warm: Vec::new(),
            },
            gpus: opts.gpus,
            vram: VramBudgets::default(),
            // Usually no store: it would write a profile file.
            calibration: opts.calibration,
        };
        TestSetup {
            manager: ModelManager::new(cfg, registry),
            _registry_dir: dir,
        }
    }

    fn data_input(value: serde_json::Value) -> WorkerInput {
        WorkerInput {
            data: Some(value),
            ..WorkerInput::default()
        }
    }

    /// `load_model` with lru_size 10 and no prewarm hint.
    async fn load(
        manager: &ModelManager,
        inference_id: &str,
        cache_key: &str,
        ttl_seconds: i64,
    ) -> Result<()> {
        manager
            .load_model(inference_id, cache_key, 10, ttl_seconds, None)
            .await
    }

    /// A load onto `keys` must not get a permit within 250 ms.
    async fn admission_blocks(manager: &ModelManager, keys: &[Option<String>], label: &str) {
        assert!(
            tokio::time::timeout(
                Duration::from_millis(250),
                manager.acquire_load_admission("m/blocked", keys),
            )
            .await
            .is_err(),
            "{label}"
        );
    }

    /// `predict` with the arguments these tests never vary: lru_size 10, no
    /// prewarm hint, one data input.
    async fn predict_one(
        manager: &ModelManager,
        inference_id: &str,
        cache_key: &str,
        ttl_seconds: i64,
        max_batch: Option<u32>,
        value: serde_json::Value,
    ) -> Result<Vec<WorkerOutput>> {
        manager
            .predict(
                inference_id,
                cache_key,
                10,
                ttl_seconds,
                max_batch,
                None,
                None,
                vec![data_input(value)],
            )
            .await
    }

    /// Waits up to 10 s until `ready` holds for the stats of `inference_id`'s
    /// set `generation`, which must stay loaded meanwhile.
    async fn wait_for_stats(
        manager: &ModelManager,
        inference_id: &str,
        generation: u64,
        ready: impl Fn(&ModelStats) -> bool,
    ) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let stats = manager
                .state
                .lock()
                .unwrap()
                .models
                .get(inference_id)
                .filter(|handle| handle.generation == generation)
                .map(|handle| Arc::clone(&handle.stats))
                .expect("the set is still loaded");
            if ready(&stats) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "never ready: {stats:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Batch size reported by a batchsize_test output.
    fn reported_batch(output: &WorkerOutput) -> u64 {
        match output {
            WorkerOutput::Json(value) => value["batch"].as_u64().expect("batch field"),
            other => panic!("unexpected output {other:?}"),
        }
    }

    #[tokio::test]
    async fn declared_external_input_is_resolved_and_passed_at_worker_spawn() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;
        assert!(
            load(manager, "externalenv/test", "key", 60).await.is_err(),
            "missing required input prevents worker creation"
        );

        unsafe { std::env::set_var("INFERIO_MANAGER_EXTERNAL_INPUT_XYZ", "latest-value") };
        let output = predict_one(manager, "externalenv/test", "key", 60, None, json!(null)).await;
        unsafe { std::env::remove_var("INFERIO_MANAGER_EXTERNAL_INPUT_XYZ") };
        assert_eq!(
            output.expect("worker receives current input"),
            vec![WorkerOutput::Json(
                json!({"external_input": "latest-value"})
            )]
        );
        manager.shutdown().await;
    }

    /// predict auto-loads the model; losing one of two cache keys keeps that
    /// worker, and losing the last unloads it.
    #[tokio::test]
    async fn cache_key_refcount_governs_unload() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;

        load(manager, "echo/test", "a", -1)
            .await
            .expect("load via a");
        load(manager, "echo/test", "b", -1)
            .await
            .expect("load via b");
        let generation = manager.loaded_generation("echo/test").expect("loaded");

        assert!(manager.unload_model("a", "echo/test").await.unwrap());
        assert_eq!(
            manager.cached_models(),
            BTreeMap::from([("echo/test".to_string(), vec!["b".to_string()])]),
            "still referenced by b"
        );
        let outputs = predict_one(manager, "echo/test", "b", -1, None, json!("x"))
            .await
            .expect("still serves");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"echo": "x"}))]);
        assert_eq!(manager.loaded_generation("echo/test"), Some(generation));

        assert!(manager.unload_model("b", "echo/test").await.unwrap());
        assert!(
            manager.cached_models().is_empty(),
            "last ref gone -> unloaded"
        );
        assert_eq!(manager.loaded_generation("echo/test"), None);
        // Removing again reports "not cached".
        assert!(!manager.unload_model("b", "echo/test").await.unwrap());

        let outputs = predict_one(manager, "echo/test", "b", -1, None, json!(1))
            .await
            .expect("respawns after unload");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"echo": 1}))]);
        assert!(
            manager
                .loaded_generation("echo/test")
                .expect("loaded again")
                > generation,
            "a fresh worker was spawned"
        );

        manager.shutdown().await;
    }

    /// End to end over the whole cache lifecycle on the echo fixture:
    /// `lru_size = 1` evicts and unloads the previous model under the same key,
    /// and a ttl=1s model is swept away while a ttl=-1 one loaded alongside it
    /// survives.
    #[tokio::test]
    async fn ttl_expiry_unloads_but_never_survives() {
        let setup = test_manager(Duration::from_millis(200), 32);
        let manager = &setup.manager;

        manager
            .load_model("echo/test", "k", 1, -1, None)
            .await
            .expect("load first");
        manager
            .load_model("echo/second", "k", 1, -1, None)
            .await
            .expect("load second");
        assert_eq!(
            manager.cached_models(),
            BTreeMap::from([("echo/second".to_string(), vec!["k".to_string()])]),
            "lru_size 1: the first model was evicted and unloaded"
        );
        assert_eq!(manager.loaded_generation("echo/test"), None);
        assert!(manager.loaded_generation("echo/second").is_some());

        load(manager, "echo/second", "k", -1)
            .await
            .expect("load never");
        load(manager, "echo/test", "k", 1)
            .await
            .expect("load short ttl");
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let cached = manager.cached_models();
        assert!(
            !cached.contains_key("echo/test"),
            "ttl 1s model expired and unloaded: {cached:?}"
        );
        assert!(
            cached.contains_key("echo/second"),
            "ttl -1 model survives: {cached:?}"
        );
        assert_eq!(manager.loaded_generation("echo/test"), None);

        manager.shutdown().await;
    }

    /// A predict outlives its own TTL, then expires on the restored one.
    #[tokio::test]
    async fn predict_pins_model_against_expiry() {
        let setup = test_manager(Duration::from_millis(100), 32);
        let manager = &setup.manager;

        let outputs = predict_one(manager, "slow/test", "k", 1, None, json!(null))
            .await
            .expect("predict outlives its ttl thanks to the pin");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"slow": true}))]);

        // Still cached, with a restored *finite* expiration.
        let expirations = manager.cache_expirations("k");
        assert!(
            expirations
                .get("slow/test")
                .is_some_and(|exp| exp.is_some()),
            "entry present with restored finite ttl: {expirations:?}"
        );

        // ... and expires normally afterwards.
        tokio::time::sleep(Duration::from_millis(2000)).await;
        assert!(
            manager.cached_models().is_empty(),
            "restored ttl expired after the predict"
        );

        manager.shutdown().await;
    }

    /// Requests queued behind a busy worker merge into one window, under the cap.
    #[tokio::test]
    async fn concurrent_predicts_merge_into_batches() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();

        load(&manager, "batch/test", "k", -1).await.expect("load");

        let first = {
            let manager = manager.clone();
            tokio::spawn(async move {
                predict_one(&manager, "batch/test", "k", -1, None, json!(0)).await
            })
        };
        // Let the first request dispatch alone (worker sleeps 300ms).
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut rest = Vec::new();
        for i in 0..5 {
            let manager = manager.clone();
            rest.push(tokio::spawn(async move {
                predict_one(&manager, "batch/test", "k", -1, None, json!(i)).await
            }));
        }

        let first_batch = reported_batch(&first.await.unwrap().expect("first predict")[0]);
        assert_eq!(first_batch, 1, "idle model dispatches immediately, alone");

        let mut merged_batches = Vec::new();
        for task in rest {
            let outputs = task.await.unwrap().expect("queued predict");
            merged_batches.push(reported_batch(&outputs[0]));
        }
        assert!(
            merged_batches.iter().any(|&batch| batch > 1),
            "queued requests merged into a batch: {merged_batches:?}"
        );
        assert!(
            merged_batches.iter().all(|&batch| batch <= 32),
            "never above the server default cap: {merged_batches:?}"
        );

        manager.shutdown().await;
    }

    /// A window a worker rejects falls back to per-request prediction.
    #[tokio::test]
    async fn merged_batch_failure_falls_back_to_per_request() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();

        load(&manager, "failbatch/test", "k", -1)
            .await
            .expect("load");

        let first = {
            let manager = manager.clone();
            tokio::spawn(async move {
                predict_one(&manager, "failbatch/test", "k", -1, None, json!(0)).await
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut rest = Vec::new();
        for i in 0..3 {
            let manager = manager.clone();
            rest.push(tokio::spawn(async move {
                predict_one(&manager, "failbatch/test", "k", -1, None, json!(i)).await
            }));
        }

        let outputs = first.await.unwrap().expect("solo predict succeeds");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"ok": true}))]);
        for task in rest {
            let outputs = task.await.unwrap().expect("fallback saves merged requests");
            assert_eq!(outputs, vec![WorkerOutput::Json(json!({"ok": true}))]);
        }

        manager.shutdown().await;
    }

    /// A replica that dies while **idle** is found by the sweeper's `ReapIdle`
    /// tick — nothing reads an idle worker's pipe, so no request ever sees the
    /// EOF — and then takes the normal death route.
    #[tokio::test]
    async fn an_idle_replica_that_dies_is_found_by_the_liveness_sweep() {
        let setup = test_manager(Duration::from_millis(100), 32);
        let manager = &setup.manager;

        // Resident at ttl -1, so a disappearance is the sweep and not expiry.
        let outputs = predict_one(manager, "idledeath/test", "k", -1, None, json!(1))
            .await
            .expect("the fixture serves normally before it dies");
        assert_eq!(outputs.len(), 1);
        let health = manager.health();
        assert_eq!(health.model_count, 1, "the model is resident");
        assert_eq!(
            health.models[0].replicas.total, 1,
            "its replica is advertised"
        );

        // Poll: without the reap tick this never happens, so the test fails on
        // the bound rather than flaking on timing.
        let mut found = false;
        for _ in 0..200 {
            if manager.health().model_count == 0 {
                found = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            found,
            "the sweep never noticed the dead idle replica; /health still says {:?}",
            manager.health().models
        );
        assert!(
            manager.cached_models().is_empty(),
            "the dead model is dropped from every cache, not just from /health"
        );
        assert_eq!(manager.loaded_generation("idledeath/test"), None);
        assert!(
            manager.state.lock().unwrap().unpriced_deaths.is_empty(),
            "idle death cannot cost a prediction strike"
        );

        manager.shutdown().await;
    }

    /// The sweep tick is what routes an idle release: it flags the residents
    /// that have stopped and then delivers the flags to their dispatchers.
    /// Nothing else calls [`VramLedger::flag_idle_pool_releases`], so without
    /// it on the tick a stopped resident holds its pool until somebody is
    /// squeezed into asking.
    #[tokio::test]
    async fn the_sweep_tick_routes_a_stopped_residents_pool_release() {
        let setup = test_manager_with(ManagerOpts {
            // Long enough that this test drives the tick itself.
            sweep_interval: Duration::from_secs(600),
            gpus: GpuInventory::known(vec![GpuInfo {
                index: 0,
                uuid: "GPU-0000".into(),
                name: "Test GPU 0".into(),
                total_mb: 8192,
                compute_cap: Some("12.0".into()),
                bdf: None,
                gfx_target_version: None,
                unified_ram_mb: None,
                vram_carveout_mb: None,
            }]),
            ..Default::default()
        });
        let manager = &setup.manager;

        // A resident on that card, with a real dispatcher's mailbox standing in
        // for the dispatcher: what the tick has to reach is the `Trim` message.
        let mut telemetry = WorkerTelemetry::default();
        telemetry.load = Some(Timestamped::now(LoadReport {
            base_mb: Some(1000),
            base_method: Some("nvml".to_owned()),
            reserved_at_load_mb: Some(0),
            allocated_at_load_mb: Some(0),
            gpu_uuid: Some("GPU-0000".to_owned()),
            gpu_arch: Some("test-arch".to_owned()),
            ..LoadReport::default()
        }));
        let handle = Arc::new(StdMutex::new(telemetry));
        let cost = CostDimension {
            unit: CostUnit::Item,
            aggregation: Some(CostAggregation::Count),
            epoch: 1,
            seed_units: Some(4),
            opening_units: None,
            degraded: false,
            canvas_pixels: None,
            max_tokens: None,
        };
        let admission = manager
            .ledger
            .register_worker("echo/test", cost, &handle, Some("GPU-0000"))
            .expect("the card is in the inventory");
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted")
            .finish(WindowOutcome::Responded { oom: None });
        let stranded = manager.ledger.strand_pools_for_test("echo/test", 4096);
        assert_eq!(stranded, vec![admission.worker_id()]);
        manager.ledger.age_trim_clocks_for_test(
            admission.worker_id(),
            IDLE_POOL_RELEASE + Duration::from_secs(1),
        );

        let mut rx = manager.install_dispatcher_for_test("echo/test", cost, vec![handle]);

        manager.sweep();

        // The tick sends this dispatcher its liveness sweep too; the trim is
        // what this test is about.
        let mut asked = None;
        while let Ok(msg) = rx.try_recv() {
            if let DispatchMsg::Trim { worker, trigger } = msg {
                asked = Some((worker, trigger));
            }
        }
        assert_eq!(
            asked,
            Some((admission.worker_id(), "idle")),
            "the tick never asked the stopped resident for its 4096 MiB"
        );
    }

    /// A worker that dies mid-predict drops the model everywhere and respawns.
    #[tokio::test]
    async fn worker_death_cleans_up_and_next_predict_respawns() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;

        let err = predict_one(manager, "dying/test", "k", -1, None, json!(1))
            .await
            .expect_err("worker exits mid-predict");
        assert!(
            format!("{err:#}").contains("predict"),
            "error surfaces the failed predict: {err:#}"
        );

        // Death cleanup runs in the dispatcher right after the reply.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            manager.cached_models().is_empty(),
            "dead model dropped from all caches"
        );
        assert_eq!(manager.loaded_generation("dying/test"), None);

        // The next predict spawns a fresh worker, which also dies — but a
        // *predict* failure proves a new process served it.
        let err = predict_one(manager, "dying/test", "k", -1, None, json!(2))
            .await
            .expect_err("fresh worker also dies");
        assert!(
            format!("{err:#}").contains("predict request failed"),
            "a fresh worker was spawned and failed the same way: {err:#}"
        );

        manager.shutdown().await;
    }

    /// Shutdown flushes a calibration update still inside the write debounce.
    #[tokio::test]
    async fn shutdown_flushes_the_calibration_store() {
        use super::super::calibration::{CalibrationStore, ProfileUpdate, StoreEnv, StorePaths};
        use super::super::ledger::FitSample;

        let data = tempfile::tempdir().unwrap();
        let path = data.path().join("inferio/calibration.toml");
        let store = CalibrationStore::with_debounce(
            StorePaths {
                shipped_dirs: Vec::new(),
                local_path: path.clone(),
            },
            StoreEnv {
                platform: "linux".to_owned(),
                backend: "cuda".to_owned(),
                generator: "panoptikon test".to_owned(),
            },
            Duration::from_secs(3600),
        );
        let setup = test_manager_with(ManagerOpts {
            calibration: Some(Arc::clone(&store) as Arc<dyn CalibrationProfiles>),
            ..Default::default()
        });
        let update = |slope: f64| ProfileUpdate {
            inference_id: "echo/test".to_owned(),
            epoch: 1,
            arch: "sm_120".to_owned(),
            gpu_name: "TEST 9000".to_owned(),
            torch: "2.7.1+cu128".to_owned(),
            dtype: "fp16".to_owned(),
            unit: "item",
            aggregation: "count",
            base_mb: 1000,
            base_method: Some("nvml".to_owned()),
            dtype_method: Some("selected".to_owned()),
            slope_mb_per_unit: slope,
            residual_mb: 0.0,
            samples: 3,
            knee_units: None,
            knee_trials: Default::default(),
            knee_rates: Vec::new(),
            ram: Default::default(),
            recovered_ram_limit: None,
            intercept_mb: 0.0,
            device_margin: None,
            retired_ram_peaks: Default::default(),
            max_units_measured: 16,
            replace_stored: false,
            local_samples: 3,
            ring: vec![FitSample {
                units: 16,
                delta_mb: 160,
            }],
        };

        // The first update lands on its own and primes the debounce.
        store.record(update(0.25));
        let mut waited = Duration::ZERO;
        while !path.exists() && waited < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            waited += Duration::from_millis(20);
        }
        assert!(path.exists(), "the first update reaches disk");
        let slope_on_disk = || {
            let file: toml::Value = toml::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
            file["profile"][0]["slope_mb_per_unit"].as_float()
        };

        // The second is an hour behind the debounce — only a flush saves it.
        store.record(update(0.75));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            slope_on_disk(),
            Some(0.25),
            "still waiting out the debounce"
        );
        setup.manager.shutdown().await;
        assert_eq!(
            slope_on_disk(),
            Some(0.75),
            "the quit flushed what the debounce was holding"
        );
    }

    /// A direct report keeps its wire shape. A gateway can add a list for
    /// each upstream hop, including hops that hold no clients.
    #[tokio::test]
    async fn only_forwarded_health_reports_include_upstream_clients() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let mut report = serde_json::to_value(setup.manager.health()).unwrap();
        assert!(report["inference_clients"].is_array());
        assert!(report.get("upstream_inference_clients").is_none());
        let direct: HealthReport = serde_json::from_value(report.clone()).unwrap();
        assert!(direct.upstream_inference_clients.is_none());
        report["upstream_inference_clients"] = json!([[], []]);
        let forwarded: HealthReport = serde_json::from_value(report).unwrap();
        assert_eq!(forwarded.upstream_inference_clients.unwrap().len(), 2);
        setup.manager.shutdown().await;
    }

    /// A fresh manager reports "ok" and no models; shutdown unloads gracefully,
    /// empties the cache, flips both status fields and refuses new work.
    #[tokio::test]
    async fn shutdown_unloads_workers_and_refuses_new_requests() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;

        let health = manager.health();
        assert_eq!(health.status, "ok");
        assert!(!health.shutting_down);
        assert!(health.registry_ok, "the temp registry TOML parses");
        assert_eq!(health.model_count, 0);
        assert!(health.models.is_empty());

        load(manager, "echo/test", "k", -1).await.expect("load");
        manager.shutdown().await;

        assert!(manager.cached_models().is_empty());
        let err = load(manager, "echo/test", "k", -1)
            .await
            .expect_err("loads refused after shutdown");
        assert!(format!("{err:#}").contains("shutting down"));
        let err = predict_one(manager, "echo/test", "k", -1, None, json!(1))
            .await
            .expect_err("predicts refused after shutdown");
        assert!(format!("{err:#}").contains("shutting down"));
    }

    /// An unconvertible output is a per-request error, not a fatal one.
    #[tokio::test]
    async fn unconvertible_output_fails_one_request_but_worker_survives() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;

        let outputs = predict_one(manager, "nan/test", "k", -1, None, json!("ok"))
            .await
            .expect("normal predict");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"ok": true}))]);
        let generation = manager.loaded_generation("nan/test").expect("loaded");

        let err = predict_one(manager, "nan/test", "k", -1, None, json!("nan"))
            .await
            .expect_err("NaN output has no JSON form");
        assert!(
            format!("{err:#}").contains("not representable as JSON"),
            "error names the unconvertible output: {err:#}"
        );

        // A beat to prove death cleanup does *not* run.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            manager.loaded_generation("nan/test"),
            Some(generation),
            "same worker: the conversion failure must not kill it"
        );

        let outputs = predict_one(manager, "nan/test", "k", -1, None, json!("ok"))
            .await
            .expect("worker still serves after the failed request");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"ok": true}))]);

        manager.shutdown().await;
    }

    /// The worker can still be busy after HTTP disconnects. TTL protects
    /// the waiting caller, not an abandoned window on that worker.
    #[tokio::test]
    async fn ttl_sweep_distinguishes_a_waiting_predict_from_a_disconnected_one() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;
        let id = "echo/test";
        let mut dispatcher =
            manager.install_dispatcher_for_test(id, CostDimension::fallback(), vec![]);
        let mut predict = Box::pin(predict_one(manager, id, "k", 60, None, json!(1)));
        assert!(futures_util::poll!(&mut predict).is_pending());
        let DispatchMsg::Predict(request) = dispatcher.try_recv().unwrap() else {
            panic!("the predict never reached the dispatcher")
        };

        // Hold the worker reply open and move only the cache clock.
        let sweep_past_ttl = || {
            let mut state = manager.state.lock().unwrap();
            let entry = state
                .cache
                .lru_caches
                .get_mut("k")
                .unwrap()
                .get_mut(id)
                .unwrap();
            *entry = Expiration::At(at(Local::now(), -1));
            drop(state);
            manager.sweep();
        };
        sweep_past_ttl();
        assert!(!request.reply.is_closed());
        assert_eq!(manager.loaded_generation(id), Some(1));
        assert!(matches!(dispatcher.try_recv(), Ok(DispatchMsg::ReapIdle)));

        drop(predict);
        assert!(request.reply.is_closed());
        // Dropping the caller renews the TTL once. Only a later sweep
        // can expire the model while that abandoned window drains.
        manager.sweep();
        assert_eq!(manager.loaded_generation(id), Some(1));
        assert!(matches!(dispatcher.try_recv(), Ok(DispatchMsg::ReapIdle)));
        sweep_past_ttl();
        assert_eq!(manager.loaded_generation(id), None);
        assert!(matches!(dispatcher.try_recv(), Ok(DispatchMsg::Shutdown)));
        manager.shutdown().await;
    }

    /// A predict dropped mid-flight releases its pin through [`PinGuard`]'s
    /// Drop, so the model still expires; with a leaked pin it never would.
    #[tokio::test]
    async fn aborted_predict_releases_pin_and_model_still_expires() {
        let setup = test_manager(Duration::from_millis(100), 32);
        let manager = setup.manager.clone();

        // Load first so the abort lands mid-predict, not mid-spawn.
        load(&manager, "slow/test", "k", 1).await.expect("load");

        let task = {
            let manager = manager.clone();
            tokio::spawn(async move {
                predict_one(&manager, "slow/test", "k", 1, None, json!(null)).await
            })
        };
        // Let the predict enqueue and pin, then drop it mid-flight.
        tokio::time::sleep(Duration::from_millis(400)).await;
        task.abort();
        let _ = task.await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if manager.cached_models().is_empty() {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!(
                    "model never expired after the predict was aborted (leaked pin): {:?}",
                    manager.cached_models()
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn cancelling_shutdown_cannot_detach_a_draining_worker() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;
        let worker = tokio::spawn(std::future::pending::<()>());
        let observer = worker.abort_handle();
        manager.state.lock().unwrap().draining.push(worker);
        let _load = manager.load_barrier.read().await;
        let mut stopping = Box::pin(manager.shutdown());
        assert!(futures_util::poll!(&mut stopping).is_pending());
        assert!(manager.state.lock().unwrap().shutting_down);
        drop(stopping);
        tokio::time::timeout(Duration::from_secs(5), async {
            while !observer.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a cancelled shutdown must not strand a worker");
    }

    /// A worker wedged in predict never needs a manual kill: predict has no
    /// deadline, so the bound sits on the unload drain — shutdown gives the
    /// in-flight window `unload_grace` and then kills it.
    #[tokio::test]
    async fn shutdown_kills_worker_wedged_in_predict() {
        let deadlines = WorkerDeadlines {
            unload_grace: Duration::from_secs(1),
            ..WorkerDeadlines::default()
        };
        let setup = test_manager_with(ManagerOpts {
            deadlines,
            ..Default::default()
        });
        let manager = setup.manager.clone();

        // Load first so shutdown lands mid-predict, not mid-spawn.
        load(&manager, "hang/test", "k", 60).await.expect("load");

        let task = {
            let manager = manager.clone();
            tokio::spawn(async move {
                predict_one(&manager, "hang/test", "k", 60, None, json!(null)).await
            })
        };
        // Let the window dispatch to the worker before shutting down.
        tokio::time::sleep(Duration::from_millis(400)).await;

        let started = std::time::Instant::now();
        manager.shutdown().await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(10),
            "shutdown must converge on a wedged predict via the bounded drain, took {elapsed:?}"
        );
        let result = task.await.expect("predict task must not panic");
        assert!(
            result.is_err(),
            "the wedged predict must observe an error, got {result:?}"
        );
    }

    /// Device string reported by a device_test output.
    fn reported_device(output: &WorkerOutput) -> String {
        match output {
            WorkerOutput::Json(value) => value["device"]
                .as_str()
                .expect("device field is a string")
                .to_owned(),
            other => panic!("unexpected output {other:?}"),
        }
    }

    /// Two GPUs (indices 0 and 3) of equal capability, so index 0 is default.
    fn test_gpus() -> GpuInventory {
        GpuInventory::known(vec![
            GpuInfo {
                index: 0,
                uuid: "GPU-0000".into(),
                name: "Test GPU 0".into(),
                total_mb: 8192,
                compute_cap: Some("12.0".into()),
                bdf: None,
                gfx_target_version: None,
                unified_ram_mb: None,
                vram_carveout_mb: None,
            },
            GpuInfo {
                index: 3,
                uuid: "GPU-3333".into(),
                name: "Test GPU 3".into(),
                total_mb: 8192,
                compute_cap: Some("12.0".into()),
                bdf: None,
                gfx_target_version: None,
                unified_ram_mb: None,
                vram_carveout_mb: None,
            },
        ])
    }

    /// The model's allowlist affects the actual worker spawn. The CPU
    /// marker is present even when no host RAM ledger row could be probed.
    #[tokio::test]
    async fn cpu_fallback_places_the_worker_and_preserves_explicit_pins() {
        let amd = rocm_test_gpus();
        for (gpus, id, cpu) in [
            (amd.clone(), "speech/default", true),
            (
                amd.clone().with_cpu(16 * 1024, Default::default()),
                "speech/default",
                true,
            ),
            (GpuInventory::known_mps(16 * 1024), "speech/default", true),
            (GpuInventory::known_cpu(16 * 1024), "speech/default", true),
            (test_gpus(), "speech/default", false),
            (amd.clone(), "speech/custom", false),
            (amd, "speech/pinned", false),
        ] {
            let setup = test_manager_with(ManagerOpts {
                gpus,
                ..Default::default()
            });
            let manager = &setup.manager;
            let predict = || predict_one(manager, id, "k", -1, None, json!(1));
            let (first, second) = tokio::join!(predict(), predict());
            for result in [first, second] {
                let outputs = result.unwrap();
                let WorkerOutput::Json(output) = &outputs[0] else {
                    panic!("expected JSON")
                };
                assert_eq!(output["device"].as_str(), cpu.then_some("cpu"), "{id}");
            }
            let health = manager.health();
            assert_eq!(health.model_count, 1);
            let model = &health.models[0];
            assert_eq!(model.replicas.total, 1);
            assert_eq!(model.total_predict_requests, 2);
            assert_eq!(model.last_grant_units, None);
            if cpu {
                assert!(
                    model.replicas_detail[0]
                        .gpu
                        .as_deref()
                        .is_none_or(str::is_empty)
                );
            } else if id == "speech/pinned" {
                assert_eq!(model.replicas_detail[0].gpu.as_deref(), Some("3"));
            }
            manager.shutdown().await;
        }
    }

    /// The two replicas of `device/test` serve one shared FIFO queue and both
    /// answer, and each one's `CUDA_VISIBLE_DEVICES` says how its registry pin
    /// resolved: with no inventory the raw index strings reach the child
    /// unchanged, and with one, index 3 becomes its GPU's UUID while the
    /// invisible index 7 passes through rather than being guessed at. A replica
    /// the registry left unpinned lands on the default GPU, also by UUID.
    #[tokio::test]
    async fn index_device_pins_map_to_gpu_uuids() {
        for (label, gpus, expected) in [
            ("no inventory", GpuInventory::unknown(), ["3", "7"]),
            ("known inventory", test_gpus(), ["GPU-3333", "7"]),
        ] {
            let setup = test_manager_with(ManagerOpts {
                gpus,
                ..Default::default()
            });
            let manager = setup.manager.clone();
            load(&manager, "device/test", "k", -1)
                .await
                .expect("load spawns both replicas");

            // 4 singles against 0.5s predicts: two occupy both replicas, two
            // queue and go to whichever frees first.
            let mut tasks = Vec::new();
            for i in 0..4 {
                let manager = manager.clone();
                tasks.push(tokio::spawn(async move {
                    predict_one(&manager, "device/test", "k", -1, Some(1), json!(i)).await
                }));
            }
            let mut devices = std::collections::BTreeSet::new();
            for task in tasks {
                let outputs = task.await.unwrap().expect("predict on a pinned replica");
                devices.insert(reported_device(&outputs[0]));
            }
            assert_eq!(
                devices,
                expected.map(str::to_owned).into_iter().collect(),
                "{label}: both pins served, and no third replica exists"
            );
            manager.shutdown().await;
        }

        let setup = test_manager_with(ManagerOpts {
            gpus: test_gpus(),
            ..Default::default()
        });
        let manager = &setup.manager;
        let outputs = predict_one(manager, "devplain/test", "k", -1, None, json!(1))
            .await
            .expect("predict on the unpinned replica");
        assert_eq!(
            reported_device(&outputs[0]),
            "GPU-0000",
            "an unpinned replica resolves to the default GPU's UUID"
        );
        manager.shutdown().await;
    }

    /// A store that knows nothing and records which *GPU* each question was
    /// keyed by — by its architecture, the profile keyspace. `expected_base_mb`
    /// is reached only once `reserve_load` has found the GPU in its map, so a
    /// recorded architecture proves the reservation resolved.
    #[derive(Default)]
    struct RecordingProfiles {
        reservation_gpus: StdMutex<Vec<String>>,
    }

    impl CalibrationProfiles for RecordingProfiles {
        fn expected_base_mb(&self, query: &ProfileQuery<'_>) -> Option<u64> {
            self.reservation_gpus
                .lock()
                .unwrap()
                .push(query.arch.to_owned());
            None
        }

        /// Unrecorded: the refusal asks with the same key.
        fn refusable_base_mb(&self, _query: &ProfileQuery<'_>) -> Option<u64> {
            None
        }

        fn lookup(&self, _query: &ProfileQuery<'_>) -> Option<ProfileSeed> {
            None
        }

        fn record(&self, _update: ProfileUpdate) {}
    }

    /// Canvas precedence: the registry's declaration beats the worker's report,
    /// the report fills in when the registry states nothing, and neither means
    /// uncapped.
    #[test]
    fn the_registry_canvas_beats_the_one_a_worker_reported() {
        let pixels = |canvas_pixels| CostDimension {
            unit: CostUnit::Pixel,
            aggregation: Some(super::super::cost::CostAggregation::Sum),
            epoch: 1,
            seed_units: Some(2_000_000),
            opening_units: None,
            degraded: false,
            canvas_pixels,
            max_tokens: None,
        };
        let canvas =
            |id, cost, reported| per_item_caps_in_force(id, cost, reported, None).canvas_pixels;
        assert_eq!(
            canvas("clip/nemotron", pixels(Some(1_835_008)), Some(11_289_600)),
            Some(1_835_008),
            "a declaration is reviewed; an attribute read off an object graph \
             is not, and a reading that overrode config could not be fixed \
             from config"
        );
        assert_eq!(
            canvas("doctr/dots_ocr", pixels(None), Some(11_289_600)),
            Some(11_289_600),
            "the tier that covers a canvas only a loaded process can know"
        );
        assert_eq!(canvas("clip/vit", pixels(None), None), None);
        // An area prices nothing outside pixel pricing.
        let tokens = CostDimension {
            unit: CostUnit::Token,
            ..pixels(Some(1_835_008))
        };
        assert_eq!(canvas("clip/tokens", tokens, Some(11_289_600)), None);
    }

    /// The token window resolves by the same precedence, and — being a count,
    /// not an area — never crosses into a model priced any other way.
    #[test]
    fn the_registry_token_window_beats_the_one_a_worker_reported() {
        let tokens = |max_tokens| CostDimension {
            unit: CostUnit::Token,
            aggregation: Some(super::super::cost::CostAggregation::MaxTimesCount),
            epoch: 2,
            seed_units: Some(120_000),
            opening_units: None,
            degraded: false,
            canvas_pixels: None,
            max_tokens,
        };
        let window =
            |id, cost, reported| per_item_caps_in_force(id, cost, None, reported).max_tokens;
        assert_eq!(
            window("textembed/declared", tokens(Some(512)), Some(256)),
            Some(512),
            "the registry wins, as it does for the canvas"
        );
        assert_eq!(
            window("textembed/all-MiniLM-L6-v2", tokens(None), Some(256)),
            Some(256),
            "the tier that covers a max_seq_length shipped with the weights"
        );
        assert_eq!(window("textembed/uncapped", tokens(None), None), None);
        let pixels = CostDimension {
            unit: CostUnit::Pixel,
            ..tokens(Some(512))
        };
        assert_eq!(window("clip/pixels", pixels, Some(256)), None);
    }

    /// A ROCm-shaped inventory whose row indices are the registry's own pins,
    /// so the pin and ledger-key vocabularies are guaranteed to differ. The two
    /// cards carry **different architectures**, which is what lets the probe
    /// below tell one reservation from the other.
    fn rocm_test_gpus() -> GpuInventory {
        let gpu = |index: u32, bdf: &str, target: u32| GpuInfo {
            index,
            uuid: format!("GPU-BDF-{bdf}"),
            name: format!("AMD gfx #{index}"),
            total_mb: 24_576,
            compute_cap: None,
            bdf: Some(bdf.to_owned()),
            gfx_target_version: Some(target),
            unified_ram_mb: None,
            vram_carveout_mb: None,
        };
        GpuInventory::known_rocm(vec![
            gpu(3, "0000:03:00.0", 110_000),
            gpu(7, "0000:0c:00.0", 90_010),
        ])
    }

    /// The load reservation is keyed by the device key, never by the resolved
    /// pin: on ROCm the two are different strings, and keying by the pin misses
    /// the ledger's GPU map entirely. The recording store is the probe.
    #[tokio::test]
    async fn load_reservations_are_keyed_by_gpu_not_by_the_hip_pin() {
        let profiles = Arc::new(RecordingProfiles::default());
        let setup = test_manager_with(ManagerOpts {
            gpus: rocm_test_gpus(),
            calibration: Some(Arc::clone(&profiles) as Arc<dyn CalibrationProfiles>),
            ..Default::default()
        });
        let manager = &setup.manager;

        load(manager, "device/test", "k", -1)
            .await
            .expect("load spawns both pinned replicas");

        let mut gpus = profiles.reservation_gpus.lock().unwrap().clone();
        gpus.sort();
        assert_eq!(
            gpus,
            vec!["gfx1100".to_string(), "gfx90a".to_string()],
            "both replicas reserved against the GPU their index pin names; \
             keying by the pin string (\"3\", \"7\") would have found no GPU \
             at all and reserved nothing"
        );

        manager.shutdown().await;
    }

    /// Host RAM for one cold replica by the estimate, but not for the second:
    /// both load, and no claim outlives the loads.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn low_host_ram_does_not_stop_a_second_replica_from_loading() {
        let dir = tempfile::tempdir().unwrap();
        let roots = crate::inferio::cpu::MemRoots {
            meminfo: dir.path().join("meminfo"),
            cgroup: dir.path().join("cgroup"),
        };
        // 6 GiB available on a 16 GiB host, with 2 GiB reserved for the OS.
        fs::write(&roots.meminfo, "MemAvailable: 6291456 kB\n").unwrap();
        // A numeric CUDA mask leaves the cards unknown until the load reply.
        let masked = GpuInventory::masked(test_gpus().gpus().unwrap().to_vec());
        for gpus in [rocm_test_gpus(), masked] {
            let setup = test_manager_with(ManagerOpts {
                gpus: gpus.with_cpu(16 * 1024, roots.clone()),
                calibration: Some(Arc::new(RecordingProfiles::default())),
                ..Default::default()
            });
            let manager = &setup.manager;
            load(manager, "device/test", "k", -1)
                .await
                .expect("both replicas load");
            let health = manager.health();
            assert_eq!(health.model_count, 1);
            assert!(health.vram.iter().all(|gpu| gpu.load_reservations_mb == 0));
            manager.shutdown().await;
        }
    }

    /// `/health` carries the resolved cost dimension per model, the GPU
    /// inventory, and one telemetry row per replica with its pin. The memory
    /// fields stay null: the fixtures have no torch, which the wire tolerates.
    #[tokio::test]
    async fn health_reports_cost_dimension_gpus_and_replica_pins() {
        let setup = test_manager_with(ManagerOpts {
            gpus: test_gpus(),
            ..Default::default()
        });
        let manager = &setup.manager;

        load(manager, "device/test", "k", -1).await.expect("load");
        load(manager, "echo/test", "k", -1).await.expect("load");

        let health = manager.health();
        assert_eq!(
            health
                .gpus
                .iter()
                .map(|gpu| gpu.uuid.as_str())
                .collect::<Vec<_>>(),
            vec!["GPU-0000", "GPU-3333"],
            "the inventory is reported by GPU UUID"
        );

        let device = health
            .models
            .iter()
            .find(|model| model.inference_id == "device/test")
            .expect("device model in health");
        assert_eq!(device.cost.unit, "pixel");
        assert_eq!(device.cost.aggregation.as_deref(), Some("sum"));
        assert_eq!(device.cost.epoch, 4);
        assert_eq!(device.cost.seed_units, Some(1_000_000));
        assert!(!device.cost.degraded);
        let mut pins: Vec<Option<&str>> = device
            .replicas_detail
            .iter()
            .map(|replica| replica.gpu.as_deref())
            .collect();
        pins.sort();
        assert_eq!(
            pins,
            vec![Some("7"), Some("GPU-3333")],
            "every replica records the GPU it sits on"
        );
        assert!(
            device
                .replicas_detail
                .iter()
                .all(|replica| replica.base_mb.is_none()
                    && replica.dtype.is_none()
                    && replica.reserved_mb.is_none()
                    // Absent too: only a worker with a live CUDA device can
                    // name its GPU, and the spawn pin is not copied into it.
                    && replica.gpu_uuid.is_none()
                    && replica.torch_version.is_none()),
            "a torch-less worker reports no memory, and that is not an error: {:?}",
            device.replicas_detail
        );

        let echo = health
            .models
            .iter()
            .find(|model| model.inference_id == "echo/test")
            .expect("echo model in health");
        assert_eq!(echo.cost.unit, "item", "undeclared degrades to item/count");
        assert_eq!(echo.cost.aggregation.as_deref(), Some("count"));
        assert!(echo.cost.degraded);

        manager.shutdown().await;
    }

    /// Every batch lands in the telemetry ring even with no torch: the harness
    /// times the call and counts its inputs. Two predicts, two retained samples
    /// — the cost fit needs the set, not the last one.
    #[tokio::test]
    async fn predict_records_batch_measurements_without_torch() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;

        manager
            .predict(
                "echo/test",
                "k",
                10,
                -1,
                None,
                None,
                None,
                vec![data_input(json!(1)), data_input(json!(2))],
            )
            .await
            .expect("predict");
        predict_one(manager, "echo/test", "k", -1, None, json!(3))
            .await
            .expect("second predict");

        let health = manager.health();
        let replica = &health
            .models
            .iter()
            .find(|model| model.inference_id == "echo/test")
            .expect("echo model in health")
            .replicas_detail[0];
        assert_eq!(
            replica.measurements_recorded, 2,
            "both predicts were retained, not overwritten: {replica:?}"
        );
        assert_eq!(
            replica
                .recent_batches
                .iter()
                .map(|batch| (batch.seq, batch.items))
                .collect::<Vec<_>>(),
            vec![(1, Some(2)), (2, Some(1))],
            "oldest first, with the input counts the worker reported: {replica:?}"
        );
        assert!(
            replica
                .recent_batches
                .iter()
                .all(|batch| batch.duration_ms.is_some_and(|ms| ms >= 0.0)),
            "every batch was timed: {replica:?}"
        );
        assert!(
            replica
                .recent_batches
                .iter()
                .all(|batch| batch.peak_reserved_mb.is_none())
                && replica.free_mb.is_none()
                && replica.gpu.is_none(),
            "no torch and no GPU inventory means no memory numbers: {replica:?}"
        );

        manager.shutdown().await;
    }

    /// A recent batch in `/health` carries its size in units, whether it
    /// spilled, the release it re-grew from and the free reading before it.
    #[test]
    fn recent_batches_show_what_each_batch_measured() {
        let mut telemetry = WorkerTelemetry::default();
        telemetry.record_measurements(vec![BatchMeasurement {
            units: Some(64),
            spilled: true,
            regrow_after: Some("growth".to_owned()),
            free_mb: Some(1_234),
            rss_before_mb: Some(3000),
            peak_rss_mb: Some(3400),
            rss_after_mb: Some(3100),
            ..BatchMeasurement::default()
        }]);
        let health = ReplicaTelemetryHealth::snapshot(&Arc::new(StdMutex::new(telemetry)));
        let batch = &health.recent_batches[0];
        assert_eq!(
            (batch.rss_before_mb, batch.peak_rss_mb, batch.rss_after_mb),
            (Some(3000), Some(3400), Some(3100))
        );
        assert_eq!(
            (
                batch.units,
                batch.spilled,
                batch.regrow_after.as_deref(),
                batch.free_mb
            ),
            (Some(64), true, Some("growth"), Some(1_234))
        );
    }

    /// Replicas run windows concurrently: 4 uncapped-merge predicts of 1.5 s on
    /// 2 replicas are two rounds (~3 s), where a serialized set would need ~6 s.
    #[tokio::test]
    async fn multi_replica_predicts_run_concurrently() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();

        load(&manager, "slowpair/test", "k", -1)
            .await
            .expect("load");

        let started = std::time::Instant::now();
        let mut tasks = Vec::new();
        for i in 0..4 {
            let manager = manager.clone();
            tasks.push(tokio::spawn(async move {
                predict_one(&manager, "slowpair/test", "k", -1, Some(1), json!(i)).await
            }));
        }
        for task in tasks {
            let outputs = task.await.unwrap().expect("predict");
            assert_eq!(outputs, vec![WorkerOutput::Json(json!({"slow": true}))]);
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "4 x 1.5s singles across 2 replicas must take ~2 rounds, got {elapsed:?}"
        );

        manager.shutdown().await;
    }

    /// The dispatcher runs on this thread. Worker and calibration cleanup
    /// can also log from Tokio's blocking pool, which does not inherit the
    /// tracing subscriber. Scope the same capture to this test's threads.
    fn with_manager_logs<F: Future<Output = ()>>(
        case: impl FnOnce(crate::test_utils::LogCounts) -> F,
    ) {
        thread_local! {
            static CAPTURE: std::cell::RefCell<Option<tracing::subscriber::DefaultGuard>> =
                const { std::cell::RefCell::new(None) };
        }
        let (logs, _capture) = crate::test_utils::LogCounts::capture();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .on_thread_start(move || {
                CAPTURE.with(|slot| {
                    *slot.borrow_mut() = Some(tracing::dispatcher::set_default(&dispatch));
                });
            })
            .on_thread_stop(|| CAPTURE.with(|slot| drop(slot.take())))
            .build()
            .unwrap()
            .block_on(case(logs));
    }

    #[test]
    fn manager_log_capture_includes_blocking_cleanup() {
        with_manager_logs(|logs| async move {
            tokio::task::spawn_blocking(|| {
                tracing::error!(target: "manager_capture_control", "blocking test event");
            })
            .await
            .unwrap();
            assert_eq!(logs.at(tracing::Level::ERROR, "manager_capture_control"), 1);
        });
    }

    /// ANY replica dying fatally takes the whole model down, and only the
    /// request the dead worker held fails: the other replica's window keeps
    /// its outputs and the queued requests run on a reloaded set, after a
    /// fault in native code too. No ERROR.
    #[test]
    fn replica_death_fails_only_the_dead_workers_request() {
        with_manager_logs(|logs| check_replica_death(logs, json!(true)));
        with_manager_logs(|logs| check_replica_death(logs, json!("abort")));
    }

    async fn check_replica_death(logs: crate::test_utils::LogCounts, die: serde_json::Value) {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();

        load(&manager, "dieflag/test", "k", -1)
            .await
            .expect("load spawns both replicas");
        let generation = manager.loaded_generation("dieflag/test").expect("loaded");

        // The poison request dispatches first and holds replica A for 200 ms;
        // the first normal one runs on replica B, the others queue.
        let die = {
            let manager = manager.clone();
            tokio::spawn(async move {
                predict_one(
                    &manager,
                    "dieflag/test",
                    "k",
                    -1,
                    Some(1),
                    json!({"die": die}),
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut normals = Vec::new();
        for i in 0..3 {
            let manager = manager.clone();
            normals.push(tokio::spawn(async move {
                predict_one(&manager, "dieflag/test", "k", -1, Some(1), json!(i)).await
            }));
        }
        // Normal #0 runs on replica B before the death.
        wait_for_stats(&manager, "dieflag/test", generation, |stats| {
            stats.in_flight_windows.load(Relaxed) == 2
        })
        .await;

        die.await
            .unwrap()
            .expect_err("the poison request fails with the fatal death");
        for (i, task) in normals.into_iter().enumerate() {
            let outputs = task.await.unwrap().expect("no other request is lost");
            assert_eq!(outputs, vec![WorkerOutput::Json(json!({"echo": i}))]);
        }
        assert!(
            manager.loaded_generation("dieflag/test").expect("reloaded") > generation,
            "the queued requests ran on a new set"
        );
        manager.shutdown().await;
        assert_eq!(
            logs.at(tracing::Level::WARN, "panoptikon::inferio::manager"),
            1
        );
        assert_eq!(logs.at(tracing::Level::ERROR, "panoptikon"), 0);
        assert!(
            logs.at(tracing::Level::WARN, "panoptikon") <= 2,
            "the death and one summary"
        );
    }

    #[tokio::test]
    async fn two_simultaneous_replica_deaths_recover_the_queued_request_on_one_reload() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;
        let id = "dieflag/test";
        load(manager, id, "k", -1).await.unwrap();
        let generation = manager.loaded_generation(id).unwrap();

        // Poll the three sends in order. With cap one the two poisoned
        // requests get separate replicas, and the third has to wait.
        let send = |value| predict_one(manager, id, "k", -1, Some(1), value);
        let (first, second, queued) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                biased;
                send(json!({"die": true})),
                send(json!({"die": true})),
                send(json!(42)),
            )
        })
        .await
        .expect("settling two deaths cannot strand any reply");
        for poison in [first, second] {
            let err = poison.expect_err("the poisoned worker exited");
            assert!(err.downcast_ref::<Unattempted>().is_some(), "{err:#}");
            assert!(format!("{err:#}").contains("failed fatally"), "{err:#}");
        }
        assert_eq!(
            queued.expect("the unsent request is retried once"),
            vec![WorkerOutput::Json(json!({"echo": 42}))]
        );
        assert_eq!(manager.loaded_generation(id), Some(generation + 1));
        manager.shutdown().await;
    }

    /// An unload or a shutdown lets the window in flight finish and fails the
    /// queued requests as never run, without a reload: no ERROR or WARN, at
    /// most one INFO.
    #[test]
    fn an_unload_fails_the_queued_requests_as_never_run() {
        for shutdown in [false, true] {
            with_manager_logs(|logs| check_queued_unload(logs, shutdown));
        }
    }

    async fn check_queued_unload(logs: crate::test_utils::LogCounts, shutdown: bool) {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();
        load(&manager, "slow/test", "k", -1).await.expect("load");
        let generation = manager.loaded_generation("slow/test").expect("loaded");
        let predict = |value| {
            let manager = manager.clone();
            tokio::spawn(
                async move { predict_one(&manager, "slow/test", "k", -1, None, value).await },
            )
        };
        let running = predict(json!(0));
        wait_for_stats(&manager, "slow/test", generation, |stats| {
            stats.in_flight_windows.load(Relaxed) == 1
        })
        .await;
        let queued: Vec<_> = (1..4).map(|i| predict(json!(i))).collect();
        wait_for_stats(&manager, "slow/test", generation, |stats| {
            stats.queue_len.load(Relaxed) == 3
        })
        .await;
        let count = |level| logs.at(level, "panoptikon::inferio");
        let warnings = count(tracing::Level::WARN);
        let errors = count(tracing::Level::ERROR);
        let infos = || {
            count(tracing::Level::INFO)
                - logs.at(tracing::Level::INFO, "panoptikon::inferio::worker")
        };
        let before = infos();
        if shutdown {
            manager.begin_shutdown();
            assert!(manager.health().shutting_down);
            let refused = predict_one(&manager, "slow/test", "k", -1, None, json!(4))
                .await
                .expect_err("new predicts stop before the drain is joined");
            assert!(refused.downcast_ref::<Unattempted>().unwrap().unloaded);
        } else {
            manager
                .unload_model("k", "slow/test")
                .await
                .expect("unloaded");
        }
        let outputs = running
            .await
            .unwrap()
            .expect("the window in flight finishes");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"slow": true}))]);
        for task in queued {
            let err = task.await.unwrap().expect_err("never ran");
            assert!(
                err.downcast_ref::<Unattempted>().unwrap().unloaded,
                "{err:#}"
            );
        }
        assert_eq!(manager.loaded_generation("slow/test"), None);
        manager.shutdown().await;
        assert_eq!(count(tracing::Level::ERROR), errors);
        assert_eq!(count(tracing::Level::WARN), warnings);
        assert_eq!(
            logs.at(tracing::Level::INFO, "panoptikon::inferio::dispatch"),
            1
        );
        // The worker's own stderr is relayed at INFO under `::worker`.
        assert_eq!(infos() - before, 1, "one summary for all queued requests");
    }

    /// A model whose dispatcher ended without removing it fails a predict as
    /// never run instead of retrying on the same closed channel, and the next
    /// predict reloads it.
    #[tokio::test]
    async fn a_closed_channel_the_model_still_maps_to_fails_the_predict() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();
        load(&manager, "echo/test", "k", -1).await.expect("load");
        let (closed, _) = mpsc::unbounded_channel();
        manager
            .state
            .lock()
            .unwrap()
            .models
            .get_mut("echo/test")
            .expect("loaded")
            .tx = closed;
        let predict = predict_one(&manager, "echo/test", "k", -1, None, json!(1));
        let err = tokio::time::timeout(Duration::from_secs(5), predict)
            .await
            .expect("no retry loop")
            .expect_err("the channel is closed");
        assert!(err.downcast_ref::<Unattempted>().is_some(), "{err:#}");
        let outputs = predict_one(&manager, "echo/test", "k", -1, None, json!(2))
            .await
            .expect("reloaded");
        assert_eq!(outputs, vec![WorkerOutput::Json(json!({"echo": 2}))]);
        manager.shutdown().await;
    }

    /// A death the *ledger* called arms the cooldown with the verdict's
    /// sentence and its whole wait, so the reload waits rather than being
    /// respawned by the next item. Also when the condemned replica dies
    /// while an unload drains it, and when it dies while the dispatcher
    /// drains after a death on the other card: the cooldown then names its
    /// death, and a request its window left unsent goes to the cooldown.
    /// Every other fatal death still respawns at once
    /// (`worker_death_cleans_up_and_next_predict_respawns`).
    #[tokio::test]
    async fn a_condemned_models_death_arms_the_cooldown() {
        for (id, unloaded_first) in [
            ("dieledger/test", false),
            ("dieledger/test", true),
            ("dieledgerpair/test", false),
        ] {
            let setup = test_manager_with(ManagerOpts {
                gpus: test_gpus(),
                ..Default::default()
            });
            let manager = setup.manager.clone();

            load(&manager, id, "k", -1)
                .await
                .expect("replicas pinned to their cards");
            let generation = manager.loaded_generation(id).expect("loaded");
            manager.ledger.condemn_for_test(id, "GPU-0000");

            let die = || {
                let manager = manager.clone();
                async move {
                    predict_one(&manager, id, "k", -1, Some(1), json!({"die": true}))
                        .await
                        .expect_err("the poison request fails with the fatal death")
                }
            };
            let mut condemned_death = None;
            if unloaded_first {
                let dying = tokio::spawn(die());
                wait_for_stats(&manager, id, generation, |stats| {
                    stats.in_flight_windows.load(Relaxed) == 1
                })
                .await;
                manager.unload_model("k", id).await.expect("unloaded");
                dying.await.unwrap();
            } else if id == "dieledgerpair/test" {
                // The first death is on GPU-3333; GPU-0000's comes during the
                // drain, in the retry of a merged window that leaves `5` unsent.
                let first = tokio::spawn(die());
                tokio::time::sleep(Duration::from_millis(100)).await;
                let spawn_predict = |value| {
                    let manager = manager.clone();
                    tokio::spawn(
                        async move { predict_one(&manager, id, "k", -1, None, value).await },
                    )
                };
                let alone = spawn_predict(json!({"die_alone": true}));
                let kept = spawn_predict(json!(5));
                let err = alone.await.unwrap().expect_err("dies alone");
                condemned_death = Some(format!("{err:#}"));
                first.await.unwrap();
                let err = kept
                    .await
                    .unwrap()
                    .expect_err("handed back into the cooldown");
                assert!(format!("{err:#}").contains("cooldown"), "{err:#}");
            } else {
                die().await;
            }

            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while manager.health().load_cooldowns.is_empty() {
                if tokio::time::Instant::now() > deadline {
                    panic!("the condemned model's death never armed the cooldown");
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let cooldown = manager
                .health()
                .load_cooldowns
                .into_iter()
                .find(|entry| entry.inference_id == id)
                .expect("armed");
            assert_eq!(cooldown.failures, 1);
            assert!(
                cooldown.last_error.contains("failed fatally"),
                "the sentence that killed it is what /health says: {}",
                cooldown.last_error
            );
            if let Some(death) = condemned_death {
                assert_eq!(
                    cooldown.last_error,
                    truncate_error(&death),
                    "the condemned replica's death, not the first one"
                );
            }
            let err = predict_one(&manager, id, "k", -1, Some(1), json!("ok"))
                .await
                .expect_err("the reload waits for the cooldown");
            // For as long as the ledger refuses it, not a first failure's 2 s.
            let refused = err
                .downcast_ref::<LoadCooldownError>()
                .expect("typed refusal");
            assert!((290..=300).contains(&refused.retry_after_secs), "{refused}");
            // The same from the ledger itself, once another load cleared it.
            manager.state.lock().unwrap().cooldowns.clear(id);
            let err = load(&manager, id, "k", -1).await.expect_err("refused");
            let again = err
                .downcast_ref::<LoadCooldownError>()
                .expect("typed refusal");
            assert!((290..=300).contains(&again.retry_after_secs), "{again}");
            assert_eq!(again.failures, refused.failures);

            manager.shutdown().await;
        }
    }

    /// A model that never answered is refused after three crashes in a row.
    /// One that has is refused after ten: a few bad inputs may be neighbours.
    /// A request queued behind them runs, however often it is handed back.
    #[tokio::test]
    async fn repeated_crashes_refuse_the_next_load_for_the_configured_ceiling() {
        use crate::inferio::ledger::{CRASHES_AFTER_WORK, OOM_WINDOWS_AT_FLOOR};
        use crate::inferio::{cpu, gpu::MemoryQuery};

        let cases = [
            ("diecpu/test", false),
            ("diecpu/test", true),
            ("dieledger/test", false),
            ("dieledger/test", true),
        ];
        let run = async |(id, works): (&str, bool)| {
            // Keep host reservations for GPU loads, but do not let a live RAM
            // probe refuse a load before the crash fixture can run.
            let mut devices = test_gpus().gpus().unwrap().to_vec();
            devices.push(cpu::gpu(16 * 1024));
            let gpus = GpuInventory::known(devices);
            assert!(matches!(gpus.cpu_memory_query(), MemoryQuery::Unavailable));
            let setup = test_manager_with(ManagerOpts {
                gpus,
                loads: LoadPolicy {
                    // Leave the separate exponential load cooldown out of the way.
                    cooldown_base: Duration::ZERO,
                    cooldown_max: Duration::from_secs(60),
                    ..Default::default()
                },
                ..Default::default()
            });
            let manager = &setup.manager;
            manager
                .ledger
                .record_free_for_test(cpu::DEVICE_KEY, 12 * 1024);
            let good = |text| predict_one(manager, id, "k", -1, Some(1), json!(text));
            let bad = || predict_one(manager, id, "k", -1, Some(1), json!({"die": true}));
            let crashes = if works {
                good("first").await.expect("a working model");
                let (crashed, neighbour) = tokio::join!(
                    futures_util::future::join_all((0..OOM_WINDOWS_AT_FLOOR + 3).map(|_| bad())),
                    good("neighbour")
                );
                assert!(crashed.iter().all(Result::is_err));
                assert_eq!(
                    neighbour.expect("it never ran beside a crash"),
                    vec![WorkerOutput::Json(json!({"echo": "neighbour"}))]
                );
                good("again").await.expect("the count starts again");
                CRASHES_AFTER_WORK
            } else {
                OOM_WINDOWS_AT_FLOOR
            };
            for attempt in 1..=crashes {
                let err = bad().await.expect_err("the fixture exits with status 7");
                assert!(
                    format!("{err:#}").contains("failed fatally"),
                    "{id}, attempt {attempt}: {err:#}"
                );
                tokio::time::timeout(Duration::from_secs(10), async {
                    while manager.loaded_generation(id).is_some() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("death cleanup");
            }
            let err = load(manager, id, "k", -1).await.expect_err("refused");
            let refused = err
                .downcast_ref::<LoadCooldownError>()
                .expect("typed refusal");
            assert_eq!(refused.failures, crashes);
            assert!((50..=60).contains(&refused.retry_after_secs), "{refused}");
            if id != "diecpu/test" {
                // A synthetic GPU pin alone cannot price this torch-free
                // worker. The manager bounds reloads without a ledger grant.
                let text = format!("{crashes} consecutive predictions");
                assert!(refused.last_error.contains(&text));
            }
            manager.shutdown().await;
        };
        futures_util::future::join_all(cases.map(run)).await;
    }

    /// The sentence belongs to the card that passed it. A condemnation
    /// recorded on some other GPU is not evidence about this death, so the
    /// death respawns on the next predict like every uncosted one.
    #[tokio::test]
    async fn a_condemnation_elsewhere_leaves_an_unrelated_death_uncosted() {
        let setup = test_manager_with(ManagerOpts {
            gpus: test_gpus(),
            ..Default::default()
        });
        let manager = setup.manager.clone();

        load(&manager, "dieledger/test", "k", -1)
            .await
            .expect("one replica, pinned to GPU-0000");
        // A different card entirely.
        manager
            .ledger
            .condemn_for_test("dieledger/test", "GPU-3333");

        predict_one(
            &manager,
            "dieledger/test",
            "k",
            -1,
            Some(1),
            json!({"die": true}),
        )
        .await
        .expect_err("the poison request fails with the fatal death");

        // The death cleanup is the same task the arming test waits on; give it
        // the same room to have run, then read the ladder.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while manager.loaded_generation("dieledger/test").is_some() {
            if tokio::time::Instant::now() > deadline {
                panic!("the death never dropped the model");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            manager.health().load_cooldowns.is_empty(),
            "a death on GPU-0000 does not serve GPU-3333's sentence"
        );
        predict_one(&manager, "dieledger/test", "k", -1, Some(1), json!("ok"))
            .await
            .expect("and the next predict respawns it at once");

        manager.shutdown().await;
    }

    /// Unloading a multi-replica model removes it as one unit and gracefully
    /// stops both replicas; a re-load spawns a fresh set.
    #[tokio::test]
    async fn unload_tears_down_whole_replica_set() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = &setup.manager;

        load(manager, "device/test", "k", -1)
            .await
            .expect("load spawns both replicas");
        let generation = manager.loaded_generation("device/test").expect("loaded");

        assert!(manager.unload_model("k", "device/test").await.unwrap());
        assert!(
            manager.cached_models().is_empty(),
            "the set unloads as one unit"
        );
        assert_eq!(manager.loaded_generation("device/test"), None);

        load(manager, "device/test", "k", -1)
            .await
            .expect("re-load spawns a fresh set");
        assert!(
            manager.loaded_generation("device/test").expect("loaded") > generation,
            "fresh generation: no worker from the unloaded set survived"
        );

        // shutdown() awaits the drained task too: no hang is the assertion.
        manager.shutdown().await;
    }

    // GET /health snapshots.

    /// One slow predict, watched from both sides. While it is outstanding health
    /// shows it as an in-flight window, a busy replica or a queued request — any
    /// of the three, since the sample can land before dispatch. Once it
    /// completes, the same snapshot shows the loaded model with its cache key, a
    /// fully free single-replica set, an empty queue and the counters the one
    /// request produced. The replica returns to the free pool only when the
    /// dispatcher reaps the window, so both phases are polled.
    #[tokio::test]
    async fn health_reports_loaded_model_after_predict() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();

        // Load first: the observation window is the predict, not the spawn.
        load(&manager, "slow/test", "key", -1).await.expect("load");
        let task = {
            let manager = manager.clone();
            tokio::spawn(async move {
                predict_one(&manager, "slow/test", "key", -1, None, json!(null)).await
            })
        };

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let health = manager.health();
            let busy = health.models.iter().any(|model| {
                model.inference_id == "slow/test"
                    && (model.in_flight_windows >= 1
                        || model.replicas.free < model.replicas.total
                        || model.queue_depth > 0)
            });
            if busy {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the outstanding predict never became visible in health: {health:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        task.await
            .unwrap()
            .expect("the slow predict still completes normally");

        let model = loop {
            let health = manager.health();
            assert_eq!(health.status, "ok");
            assert_eq!(health.model_count, 1);
            let model = health.models.into_iter().next().expect("one model");
            assert_eq!(model.inference_id, "slow/test");
            if model.replicas.free == model.replicas.total && model.in_flight_windows == 0 {
                break model;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "replica never returned to the free pool: {model:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert_eq!(model.cache_keys, vec!["key".to_string()]);
        assert_eq!(model.replicas.total, 1, "a single-replica set");
        assert_eq!(model.queue_depth, 0, "nothing left queued");
        assert_eq!(
            model.last_window_items,
            Some(1),
            "one single-input request formed the window"
        );
        assert_eq!(
            model.last_grant_units, None,
            "an unknown GPU inventory means the unpriced path: no grant"
        );
        assert_eq!(model.total_predict_requests, 1);
        assert_eq!(model.total_batches, 1);

        manager.shutdown().await;
    }

    /// The user cap bounds every window and is observable in `/health`: with
    /// every request at max_batch=2 no worker saw a larger batch and no window
    /// held more than 2 inputs, and six singles need at least three windows.
    #[tokio::test]
    async fn health_reports_the_capped_window_size() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = setup.manager.clone();

        load(&manager, "batch/test", "k", -1).await.expect("load");

        let mut tasks = Vec::new();
        for i in 0..6 {
            let manager = manager.clone();
            tasks.push(tokio::spawn(async move {
                predict_one(&manager, "batch/test", "k", -1, Some(2), json!(i)).await
            }));
        }
        for task in tasks {
            let outputs = task.await.unwrap().expect("capped predict");
            let batch = reported_batch(&outputs[0]);
            assert!(batch <= 2, "batch {batch} exceeds the explicit cap of 2");
        }

        let health = manager.health();
        let model = health
            .models
            .iter()
            .find(|model| model.inference_id == "batch/test")
            .expect("model loaded");
        assert!(
            model.last_window_items.expect("a window dispatched") <= 2,
            "the user cap still bounds windows through the new path"
        );
        assert_eq!(model.total_predict_requests, 6);
        assert!(
            model.total_batches >= 3,
            "6 single-unit requests capped at 2 need >= 3 windows, got {}",
            model.total_batches
        );

        manager.shutdown().await;
    }

    // Per-model load locks and the device-admission gate.

    /// A load of one model must not delay a predict to a *different*, already
    /// resident one. Two assertions: the wall-clock bound, and that the slow
    /// load was still in flight when the predict came back — a fast machine
    /// cannot satisfy the second.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_load_does_not_delay_predicts_to_a_resident_model() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = Arc::clone(&setup.manager);
        predict_one(&manager, "echo/test", "k", -1, None, json!(1))
            .await
            .expect("the resident model loads");

        let loader = {
            let manager = Arc::clone(&manager);
            tokio::spawn(async move { load(&manager, "slowload/test", "k2", -1).await })
        };
        // Past the bookkeeping and into the fixture's 3 s `load()`.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !loader.is_finished(),
            "the slow-load fixture sleeps 3 s in load(); it cannot be done yet"
        );

        let started = Instant::now();
        predict_one(&manager, "echo/test", "k", -1, None, json!(2))
            .await
            .expect("predict to the resident model");
        let elapsed = started.elapsed();
        assert!(
            !loader.is_finished(),
            "the predict must return while the other model is still loading"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "a predict to a resident model waited {elapsed:?} on another model's load"
        );

        loader
            .await
            .expect("load task")
            .expect("the slow load lands");
        manager.shutdown().await;
    }

    /// The gate is keyed by **GPU** and is `max_concurrent_loads` permits wide,
    /// and a replica whose device key did not resolve takes the shared bucket
    /// *and* every GPU's permit: the pin still reaches the visibility variable,
    /// so the worker lands on some GPU the ledger cannot name, and letting it
    /// stream its weights beside an unpinned load onto that GPU is exactly the
    /// collision the retired host-wide lock did prevent.
    ///
    /// Asserted on the gate itself rather than through two real loads: the
    /// alternative is a wall-clock race whose failure mode is a flaky test.
    #[tokio::test]
    async fn the_load_admission_gate_is_per_gpu() {
        let gpu_a = [Some("GPU-0000".to_owned())];
        let gpu_b = [Some("GPU-3333".to_owned())];
        let unresolved = [None];
        let one_load = LoadPolicy {
            max_concurrent_loads: 1,
            ..LoadPolicy::default()
        };
        // One GPU's permit blocks only that GPU.
        let setup = test_manager_with(ManagerOpts {
            loads: one_load,
            ..Default::default()
        });
        let manager = Arc::clone(&setup.manager);
        let held = manager.acquire_load_admission("m/a", &gpu_a).await;
        assert_eq!(held.len(), 1, "one distinct GPU, one permit");
        let other = tokio::time::timeout(
            Duration::from_millis(250),
            manager.acquire_load_admission("m/b", &gpu_b),
        )
        .await
        .expect("a load onto another GPU must not wait for this one");
        let none_gpu = tokio::time::timeout(
            Duration::from_millis(250),
            manager.acquire_load_admission("m/c", &unresolved),
        )
        .await
        .expect("the unresolved bucket is its own gate");
        admission_blocks(&manager, &gpu_a, "a second load onto GPU A must wait").await;
        drop((held, other, none_gpu));

        // A multi-GPU set takes one permit per distinct GPU, deduped, and
        // `max_concurrent_loads = 2` admits a second load onto both.
        let setup = test_manager_with(ManagerOpts {
            loads: LoadPolicy {
                max_concurrent_loads: 2,
                ..LoadPolicy::default()
            },
            ..Default::default()
        });
        let manager = Arc::clone(&setup.manager);
        let spread = [
            Some("GPU-3333".to_owned()),
            Some("GPU-0000".to_owned()),
            Some("GPU-0000".to_owned()),
        ];
        let held = manager.acquire_load_admission("m/e", &spread).await;
        assert_eq!(held.len(), 2, "two distinct GPUs out of three replicas");
        tokio::time::timeout(
            Duration::from_millis(250),
            manager.acquire_load_admission("m/f", &spread),
        )
        .await
        .expect("two permits per GPU admit a second load onto both");

        // With an inventory, an unresolved key blocks every GPU and vice versa.
        let setup = test_manager_with(ManagerOpts {
            gpus: test_gpus(),
            loads: one_load,
            ..Default::default()
        });
        let manager = Arc::clone(&setup.manager);
        let held = manager.acquire_load_admission("m/a", &unresolved).await;
        assert_eq!(held.len(), 3, "the shared bucket plus both GPUs");
        admission_blocks(&manager, &gpu_a, "an unresolved load must block GPU A").await;
        admission_blocks(&manager, &gpu_b, "an unresolved load must block GPU B").await;
        drop(held);
        let held = manager.acquire_load_admission("m/c", &gpu_a).await;
        assert_eq!(held.len(), 1);
        admission_blocks(
            &manager,
            &unresolved,
            "a known GPU must block an unresolved load",
        )
        .await;
        drop(held);

        // With no inventory the shared bucket alone is the serialization.
        let setup = test_manager_with(ManagerOpts {
            loads: one_load,
            ..Default::default()
        });
        let manager = Arc::clone(&setup.manager);
        let held = manager.acquire_load_admission("m/e", &unresolved).await;
        assert_eq!(held.len(), 1, "no inventory: just the shared bucket");
        admission_blocks(
            &manager,
            &unresolved,
            "a GPU-less host still serializes every load",
        )
        .await;
        drop(held);
    }

    /// Racing callers produce one worker set, not two, and the lock table is
    /// empty again afterwards.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_predicts_load_one_model_once() {
        let setup = test_manager(Duration::from_secs(60), 32);
        let manager = Arc::clone(&setup.manager);
        let started = Instant::now();
        let mut tasks = Vec::new();
        for i in 0..3 {
            let manager = Arc::clone(&manager);
            tasks.push(tokio::spawn(async move {
                predict_one(&manager, "slowload/test", "k", -1, None, json!(i)).await
            }));
        }
        for task in tasks {
            task.await.unwrap().expect("predict");
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(6),
            "three racing predicts paid {elapsed:?}, i.e. more than one 3 s load"
        );
        assert_eq!(
            manager.loaded_generation("slowload/test"),
            Some(0),
            "exactly one load generation was ever created"
        );
        assert!(
            manager.load_locks.lock().unwrap().is_empty(),
            "the per-model load lock table is emptied when the last holder lets go"
        );

        manager.shutdown().await;
    }

    // Per-model load-failure cooldown.

    /// The ladder on the injected clock, in one pass over the rules it obeys:
    /// `base × 2^(n−1)` capped at `max`; the cap is a floor once reached (an
    /// overflowing `1u32 << 32` would drop the 33rd consecutive failure back
    /// to the base window); a configured
    /// value too large to represent is clamped rather than overflowing the
    /// `Instant + Duration` deadlines, which run under the state mutex where a
    /// panic would poison the manager; a successful load clears the history and
    /// a zero base disables the cooldown outright; and a history nobody has
    /// retried within window + cap is forgotten, so the table cannot grow
    /// unbounded on ids that come off the URL.
    #[test]
    fn cooldown_windows_double_and_cap() {
        let policy = LoadPolicy::default();
        let mut cooldowns = LoadCooldowns::default();
        let now = Instant::now();

        // The shipped ladder: nine failures and 8.5 minutes to the cap, and
        // well past both the cap and the 32-bit shift width it never falls off.
        let mut windows = Vec::new();
        for failure in 1..=64u32 {
            let window = cooldowns
                .note_failure("g/a", "boom", &policy, now)
                .expect("cooldowns are enabled");
            if failure <= 12 {
                windows.push(window.as_secs());
            }
            assert!(
                window >= policy.cooldown_base && window <= policy.cooldown_max,
                "failure {failure} armed a {window:?} window, outside [base, max]"
            );
            if failure >= 9 {
                assert_eq!(
                    window, policy.cooldown_max,
                    "failure {failure} must still be at the cap"
                );
            }
        }
        assert_eq!(
            windows,
            vec![2, 4, 8, 16, 32, 64, 128, 256, 300, 300, 300, 300]
        );
        assert_eq!(cooldowns.entries["g/a"].failures, 64);
        assert_eq!(cooldowns.entries["g/a"].last_error, "boom");
        // The deadline is monotonic and the window is what set it.
        assert!(
            cooldowns
                .active("g/a", now + Duration::from_secs(299))
                .is_some()
        );
        assert!(
            cooldowns
                .active("g/a", now + Duration::from_secs(301))
                .is_none()
        );
        assert!(
            cooldowns.active("g/b", now).is_none(),
            "other models untouched"
        );

        // A successful load clears the ladder; the next failure starts over.
        cooldowns.clear("g/a");
        assert!(cooldowns.active("g/a", now).is_none());
        assert_eq!(
            cooldowns.note_failure("g/a", "boom", &policy, now),
            Some(Duration::from_secs(2))
        );

        // The history survives window + cap, and is forgotten past it.
        cooldowns.prune(&policy, now + Duration::from_secs(120));
        assert_eq!(cooldowns.entries.len(), 1, "still inside window + cap");
        cooldowns.prune(&policy, now + Duration::from_secs(303));
        assert!(cooldowns.entries.is_empty(), "the ladder resets");

        // A zero base records nothing at all.
        let off = LoadPolicy {
            cooldown_base: Duration::ZERO,
            ..LoadPolicy::default()
        };
        let mut cooldowns = LoadCooldowns::default();
        assert_eq!(cooldowns.note_failure("g/a", "boom", &off, now), None);
        assert!(cooldowns.active("g/a", now).is_none());

        // An absurd configured value is clamped, and nothing overflows.
        let local = crate::config::InferenceLocalConfig {
            load_failure_cooldown_secs: u64::MAX,
            load_failure_cooldown_max_secs: u64::MAX,
            // `Semaphore::new` asserts `permits <= usize::MAX >> 3`, so an
            // unclamped value panics on the first load instead of failing
            // as configuration.
            max_concurrent_loads: usize::MAX,
            ..Default::default()
        };
        let policy = LoadPolicy::from(&local);
        assert_eq!(policy.cooldown_base.as_secs(), MAX_COOLDOWN_SECS);
        assert_eq!(policy.cooldown_max.as_secs(), MAX_COOLDOWN_SECS);
        assert_eq!(policy.max_concurrent_loads, MAX_CONCURRENT_LOADS);
        assert_eq!(
            LoadPolicy::from(&crate::config::InferenceLocalConfig {
                max_concurrent_loads: 0,
                ..Default::default()
            })
            .max_concurrent_loads,
            1,
            "0 is still read as 1"
        );
        let mut cooldowns = LoadCooldowns::default();
        let window = cooldowns
            .note_failure("g/a", "boom", &policy, now)
            .expect("cooldowns are enabled");
        assert_eq!(window.as_secs(), MAX_COOLDOWN_SECS);
        assert!(cooldowns.active("g/a", now).is_some());
        cooldowns.prune(&policy, now);
        assert_eq!(cooldowns.entries.len(), 1, "nowhere near forgettable yet");
    }

    /// End to end on a model that cannot load: the first request pays a real
    /// spawn, the second is refused without one, `/health` says so, and the
    /// ladder escalates once the window passes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_load_puts_the_model_in_a_cooldown() {
        let setup = test_manager_with(ManagerOpts {
            loads: LoadPolicy {
                max_concurrent_loads: 1,
                // Short enough to watch, long enough that the refusal is not a
                // race.
                cooldown_base: Duration::from_millis(600),
                cooldown_max: Duration::from_secs(300),
            },
            ..Default::default()
        });
        let manager = Arc::clone(&setup.manager);
        let predict = |manager: Arc<ModelManager>| async move {
            predict_one(&manager, "missing/test", "k", -1, None, json!(1))
                .await
                .expect_err("this model has no impl class")
        };

        let attempt_started = Instant::now();
        let first = predict(Arc::clone(&manager)).await;
        let spawn_attempt = attempt_started.elapsed();
        assert!(
            format!("{first:#}").contains("failed to load model")
                && format!("{first:#}").contains("does_not_exist"),
            "the first request pays a real load attempt, and the worker's own \
             message survives: {first:#}"
        );
        assert!(
            manager.cached_models().is_empty() && manager.cache_expirations("k").is_empty(),
            "a failed load leaves neither a cache entry nor an LRU entry"
        );
        assert!(
            first
                .chain()
                .all(|source| source.downcast_ref::<LoadCooldownError>().is_none()),
            "the failure that *arms* the cooldown is still reported as itself"
        );

        let refused_started = Instant::now();
        let second = predict(Arc::clone(&manager)).await;
        let refusal = refused_started.elapsed();
        let cooldown = second
            .chain()
            .find_map(|source| source.downcast_ref::<LoadCooldownError>())
            .expect("the second request is refused by the cooldown");
        assert_eq!(cooldown.failures, 1);
        assert_eq!(cooldown.model, "missing/test");
        assert_eq!(
            cooldown.retry_after_secs, 1,
            "Retry-After rounds up and never reports 0"
        );
        assert!(
            refusal < Duration::from_millis(200) && refusal < spawn_attempt,
            "the refusal ({refusal:?}) must be far cheaper than the load attempt \
             it replaces ({spawn_attempt:?})"
        );
        assert_eq!(
            manager.cached_models().get("missing/test"),
            None,
            "a refused load leaves no cache entry either"
        );

        let health = manager.health();
        assert_eq!(health.load_cooldowns.len(), 1);
        let reported = &health.load_cooldowns[0];
        assert_eq!(reported.inference_id, "missing/test");
        assert_eq!(reported.failures, 1);
        assert!(
            !reported.last_error.is_empty(),
            "health carries the failure that armed it"
        );
        assert!(
            DateTime::parse_from_rfc3339(&reported.retry_at).is_ok(),
            "retry_at is RFC 3339: {}",
            reported.retry_at
        );

        // Past the window one attempt gets through, and doubles the wait.
        tokio::time::sleep(Duration::from_millis(700)).await;
        let third = predict(Arc::clone(&manager)).await;
        assert!(
            format!("{third:#}").contains("failed to load model"),
            "the expired cooldown lets exactly one attempt through: {third:#}"
        );
        let fourth = predict(Arc::clone(&manager)).await;
        let cooldown = fourth
            .chain()
            .find_map(|source| source.downcast_ref::<LoadCooldownError>())
            .expect("refused again");
        assert_eq!(cooldown.failures, 2, "consecutive failures escalate");

        manager.shutdown().await;
    }

    /// The wire contract the job side matches on: the kind token, an RFC 3339
    /// `retry_at`, and a `Retry-After` that is never 0.
    #[test]
    fn the_cooldown_error_carries_the_pinned_wire_fields() {
        assert_eq!(LOAD_COOLDOWN_KIND, "load_cooldown");
        let error = LoadCooldownError {
            model: "g/a".to_owned(),
            failures: 3,
            last_error: "ImportError: no such impl".to_owned(),
            retry_at: Local::now() + chrono::Duration::seconds(8),
            retry_after_secs: 8,
        };
        assert!(DateTime::parse_from_rfc3339(&error.retry_at.to_rfc3339()).is_ok());
        let rendered = error.to_string();
        assert!(
            rendered.contains("g/a") && rendered.contains("ImportError: no such impl"),
            "the human message names the model and the failure: {rendered}"
        );
        assert!(
            !rendered.contains("failed to load model"),
            "must not collide with the load-failure detail string http.rs matches"
        );
        // The stored text is clamped so /health and every refusal stay small.
        let long = "x".repeat(MAX_ERROR_BYTES * 2);
        let clamped = truncate_error(&long);
        assert_eq!(clamped.chars().count(), MAX_ERROR_BYTES + 1);
        assert!(clamped.ends_with('…'));
        assert_eq!(truncate_error("short"), "short");
    }
}
