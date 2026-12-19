//! The ledger's `GET /health` snapshot and its response shapes.

use super::*;

impl VramLedger {
    /// Read-only ledger snapshot for `GET /health`.
    pub fn health(&self) -> Vec<GpuBudgetHealth> {
        let pressure = self.memory_pressure();
        let mut state = self.lock();
        // Refresh pools first, so `external_mb` is not computed from pool
        // readings older than the free reading.
        Self::refresh_pools_locked(&mut state);
        // Settle time-based deflation repayment before reporting it.
        let workers: Vec<WorkerId> = state.workers.keys().copied().collect();
        for worker in workers {
            Self::repay_deflation_locked(&mut state, worker);
        }
        let state = &*state;
        let mut gpus: Vec<GpuBudgetHealth> = state
            .gpus
            .iter()
            .map(|(uuid, gpu)| {
                let side =
                    self.side_locked(state, uuid, self.budgets.for_gpu(uuid).margin_in_force());
                let mut workers: Vec<LedgerWorkerHealth> = state
                    .workers
                    .values()
                    .filter(|entry| &entry.gpu == uuid)
                    .map(|entry| {
                        let cal = cal_locked(state, entry);
                        let anchor = cal.map(|cal| cal.max_units_measured).unwrap_or(0);
                        let knee = cal.and_then(|cal| cal.knee_units).filter(|knee| *knee > 0);
                        let shape_ceiling = shape_ceiling_for(cal, entry);
                        let pressure_cap = cal.and_then(|cal| cal.pressure_cap);
                        let budget = Self::budget_locked(state, entry, pressure);
                        let unit_budget = self
                            .ram_ceiling_locked(state, entry)
                            .map_or(budget, |ram| budget.min(ram.packing_limit()));
                        LedgerWorkerHealth {
                            inference_id: entry.inference_id.clone(),
                            footprint_mb: entry.footprint_mb(),
                            charge_mb: entry.charge_mb(),
                            base_mb: entry.base_mb,
                            reserved_at_load_mb: entry.reserved_at_load_mb,
                            reserved_mb: entry.reserved_mb,
                            alloc_retries_last_window: entry.alloc_retries_last_window,
                            alloc_retries_total: entry.alloc_retries_total,
                            pool_releases: entry.pool_releases,
                            last_release_mb: entry.last_release_mb,
                            last_release_ms: entry.last_release_ms,
                            last_regrow_mb: entry.last_regrow_mb,
                            last_regrow_batch_ms: entry.last_regrow_batch_ms,
                            grants_outstanding: entry.grants.len(),
                            grants_mb: entry.grants_mb(),
                            pending_requests: entry.pending_requests,
                            seed_units: if entry.unit == CostUnit::None {
                                0
                            } else {
                                entry.seed_units
                            },
                            deflation: entry.deflation,
                            clean_windows: entry.clean_windows,
                            unit_budget: if entry.unit == CostUnit::None {
                                0
                            } else {
                                unit_budget
                            },
                            max_units_measured: anchor,
                            knee_units: knee,
                            shape_ceiling_units: shape_ceiling,
                            death_cap_units: cal.and_then(|cal| cal.death_cap_units),
                            pressure_cap_units: pressure_cap.map(|cap| cap.units),
                            pressure_regrow_to_units: pressure_cap.map(|cap| cap.regrow_to),
                            knee_is_local: cal.is_some_and(|cal| cal.knee_is_local),
                            trial_units: cal.and_then(|cal| cal.trial).map(|trial| trial.run),
                            retest_after_windows: cal.map_or(0, |cal| cal.retest_after),
                            throughput_samples: cal.map(|cal| cal.throughput.len()).unwrap_or(0),
                            local_samples: cal.map(|cal| cal.local_samples).unwrap_or(0),
                            effective_margin: self.effective_margin_locked(state, entry),
                            ram_resident_mb: entry.has_ram_side().then(|| entry.ram_resident_mb()),
                            ram_mb_per_unit: cal
                                .and_then(|cal| cal.ram_cost.as_ref())
                                .map(|cost| cost.mb_per_unit),
                            ram_booked_mb: entry.ram_booked_mb(),
                            ram_ceiling_binding: entry.ram_bound,
                            fit: cal.and_then(|cal| cal.fit).map(|fit| FitHealth {
                                slope_mb_per_unit: fit.slope_mb_per_unit,
                                intercept_mb: fit.intercept_mb,
                                residual_mb: fit.residual_mb,
                                samples: fit.samples,
                                pool_margin: Self::pool_margin_locked(state, entry),
                            }),
                        }
                    })
                    .collect();
                workers.sort_by(|a, b| a.inference_id.cmp(&b.inference_id));
                GpuBudgetHealth {
                    gpu_uuid: uuid.clone(),
                    gpu_name: gpu.name.clone(),
                    device_kind: state.inventory.device_kind(uuid).to_owned(),
                    gpu_arch: gpu.arch.clone(),
                    total_mb: gpu.total_mb,
                    external_mb: side.external.unwrap_or(0),
                    external_known: side.external.is_some(),
                    external_source: gpu.free.as_ref().map(|sample| sample.source.clone()),
                    external_sample_age_ms: gpu
                        .free
                        .as_ref()
                        .map(|sample| sample.at.elapsed().as_millis() as u64),
                    limit_mb: side.limit,
                    reserve_mb: side.reserve,
                    reserve_rule: side.rule.to_owned(),
                    headroom_mb: side.overdraft().max(0) as u64,
                    charges_mb: Self::charges_locked(state, uuid),
                    footprints_mb: Self::footprints_locked(state, uuid),
                    load_reservations_mb: gpu.load_reservations.values().copied().sum(),
                    grants_mb: Self::grants_locked(state, uuid),
                    grants_outstanding: workers
                        .iter()
                        .map(|worker| worker.grants_outstanding)
                        .sum(),
                    margin: self.budgets.for_gpu(uuid).margin_in_force(),
                    cap_fraction: self.budgets.for_gpu(uuid).cap_fraction,
                    workers,
                }
            })
            .collect();
        gpus.sort_by(|a, b| a.gpu_uuid.cmp(&b.gpu_uuid));
        gpus
    }
}

/// Admission accounting for a single device in `GET /health`.
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct GpuBudgetHealth {
    /// Ledger key used for device placement and per-device budget settings.
    pub gpu_uuid: String,
    /// Device name from the host inventory or an admitted worker.
    pub gpu_name: String,
    /// Backend for this device (`cuda`, `rocm`, `mps` or `cpu`).
    pub device_kind: String,
    /// Calibration architecture such as `sm_120` or `gfx1100`, absent until known.
    pub gpu_arch: Option<String>,
    /// Device capacity used by admission, in MiB, including any adopted worker total.
    pub total_mb: u64,
    /// Estimated MiB used outside our workers, zero before the first reading.
    /// Unified devices account for peers using the same RAM. An APU reports
    /// the more restrictive of device and host memory. A full device that
    /// can spill to RAM retains a floor from the last reading before it filled.
    pub external_mb: u64,
    /// Whether a free-memory reading was available to estimate external usage.
    pub external_known: bool,
    /// Source of the current reading, e.g. `nvml`, `torch`, `amdgpu-sysfs`,
    /// `mps` or `ram`. Absent until the first reading.
    pub external_source: Option<String>,
    /// Milliseconds since the reading or its latest adjustment for a worker's
    /// footprint change. Absent before the first reading.
    pub external_sample_age_ms: Option<u64>,
    /// Admission budget in MiB after the configured cap, reserve, external
    /// usage and claims from peers sharing host RAM.
    pub limit_mb: u64,
    /// Reserve for whichever limit binds, in MiB.
    pub reserve_mb: u64,
    /// Rule that set the reserve. `user_margin` is configured, `capped_default`
    /// and `flat_default` are device defaults, and `gpu_floor` and `ram_floor`
    /// are minimum reserves for the corresponding kind of memory.
    pub reserve_rule: String,
    /// Remaining MiB after worker charges and in-flight loads, floored at zero.
    pub headroom_mb: u64,
    /// Worker charges in MiB, including outstanding reservations beyond
    /// reusable memory. The CPU device also accounts for GPU workers' host RAM.
    pub charges_mb: u64,
    /// MiB currently held by workers. On the CPU device this includes the
    /// observed resident sets of GPU workers that book host RAM.
    pub footprints_mb: u64,
    /// MiB reserved for loads in progress, including host staging on the CPU device.
    pub load_reservations_mb: u64,
    /// MiB reserved for outstanding windows, including GPU workers' host
    /// bookings on the CPU device. Reusable memory can overlap this figure.
    pub grants_mb: u64,
    /// Number of outstanding windows belonging to workers on this device.
    pub grants_outstanding: usize,
    /// Device reserve fraction before any model-specific widening or minimum.
    pub margin: f64,
    /// Configured fraction of capacity available to admission, absent if uncapped.
    pub cap_fraction: Option<f64>,
    /// Resident workers assigned to this device, ordered by model ID.
    pub workers: Vec<LedgerWorkerHealth>,
}

/// Overwrite the inventory's totals with the ledger's, which may have adopted
/// a worker's figure on a unified-memory host, so `/health` shows one total.
pub(crate) fn publish_adopted_totals(gpus: &mut [super::gpu::GpuInfo], vram: &[GpuBudgetHealth]) {
    for gpu in gpus {
        if let Some(budget) = vram.iter().find(|budget| budget.gpu_uuid == gpu.uuid) {
            gpu.total_mb = budget.total_mb;
        }
    }
}

/// One resident replica's ledger state.
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct LedgerWorkerHealth {
    /// Model ID of this replica, including its registry group.
    pub inference_id: String,
    /// Current footprint in MiB, including pool growth above its load level.
    pub footprint_mb: u64,
    /// MiB charged to the device for this replica, including the portion of
    /// grants beyond its reusable pool. CPU grants reserve new memory.
    pub charge_mb: u64,
    /// Device memory in MiB attributed to this load, absent if unmeasured.
    pub base_mb: Option<u64>,
    /// Allocator pool at load in MiB, or CPU resident set. Absent if unknown.
    pub reserved_at_load_mb: Option<u64>,
    /// Latest allocator pool in MiB, or CPU resident set. Absent if unknown.
    pub reserved_mb: Option<u64>,
    /// Allocation retries in the last window reporting a count. Absent without telemetry.
    pub alloc_retries_last_window: Option<u64>,
    /// Total reported allocation retries for this replica. Absent without telemetry.
    pub alloc_retries_total: Option<u64>,
    /// Trims that released memory. Absent until a worker reports a release amount.
    pub pool_releases: Option<u64>,
    /// MiB released by the latest measured trim, absent before one was measured.
    pub last_release_mb: Option<u64>,
    /// Milliseconds spent releasing the pool, absent if no timing was reported.
    pub last_release_ms: Option<f64>,
    /// MiB regained by the pool on the first batch after a requested trim,
    /// absent until measured.
    pub last_regrow_mb: Option<u64>,
    /// Whole duration of that batch in milliseconds, absent if unreported.
    pub last_regrow_batch_ms: Option<f64>,
    /// Number of windows holding a grant for this replica.
    pub grants_outstanding: usize,
    /// MiB reserved on this device by this replica's outstanding windows.
    pub grants_mb: u64,
    /// Latest count of requests awaiting or receiving service, used to share room.
    pub pending_requests: usize,
    /// Initial batch size before calibration, zero for a resident-only model.
    pub seed_units: u64,
    /// Halvings currently applied by OOM / throughput-collapse deflation.
    pub deflation: u32,
    /// Clean windows since the last negative sample or deflation repayment.
    pub clean_windows: u32,
    /// Batch target under the ratchet, memory pressure and host RAM ceiling
    /// at this snapshot. Zero for a resident-only model. Queue contents
    /// and device sharing can lower the target.
    pub unit_budget: u64,
    /// Largest clean batch in model cost units, possibly seeded from a
    /// matching profile. Zero before any size is known.
    pub max_units_measured: u64,
    /// Working batch size in model cost units, seeded or learned. Absent
    /// until a working size is chosen.
    pub knee_units: Option<u64>,
    /// A trial on this machine measured the sizes next to `knee_units` and
    /// moved to it or left it in place, in this run or the one that stored
    /// it. `false` for a size seeded from a shipped profile and one this
    /// replica opened at.
    pub knee_is_local: bool,
    /// The batch size the trial in progress runs next; absent between trials.
    pub trial_units: Option<u64>,
    /// Full windows at `knee_units` still to run before the next trial.
    pub retest_after_windows: u32,
    /// Shape ceiling from `index_limit` clamps: caps `unit_budget`; runtime-only.
    pub shape_ceiling_units: Option<u64>,
    /// Temporary limit in model units after a likely memory kill. A lost
    /// multi-item batch halves the attempted size, or the grant if unknown.
    /// Two full clean windows at the retry size lift the limit.
    pub death_cap_units: Option<u64>,
    /// The batch a macOS paging episode left: caps `unit_budget` until clean
    /// full windows double it back to the batch size admitted at normal
    /// pressure; runtime-only.
    pub pressure_cap_units: Option<u64>,
    /// How far `pressure_cap_units` may grow back while macOS reports
    /// memory pressure without paging; caps `unit_budget` while the level is
    /// above normal.
    pub pressure_regrow_to_units: Option<u64>,
    /// Throughput observations held (all occupancies); runtime-only.
    pub throughput_samples: usize,
    /// Local fit samples, including restored ones; the margin widens below
    /// `LOCAL_CONFIRMATION_SAMPLES`.
    pub local_samples: u32,
    /// The GPU's margin, widened while the fit is unconfirmed or scattered.
    pub effective_margin: f64,
    /// Latest worker or host reading of the replica's resident set in MiB.
    /// Absent when there is no separate host RAM booking.
    pub ram_resident_mb: Option<u64>,
    /// Estimated host MiB per model cost unit, from this run or a matching
    /// local profile. Absent until measured. Fixed costs and conservative
    /// extrapolation can increase a booking beyond this rate.
    pub ram_mb_per_unit: Option<f64>,
    /// Host MiB booked by outstanding windows, including reusable resident growth.
    pub ram_booked_mb: u64,
    /// Whether host RAM or a host allocation failure constrained the last grant.
    pub ram_ceiling_binding: bool,
    /// Device cost fit, measured or seeded from a profile. Absent until available.
    pub fit: Option<FitHealth>,
}

/// The fitted cost model in `GET /health`.
#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct FitHealth {
    /// Estimated additional device MiB per model cost unit.
    pub slope_mb_per_unit: f64,
    /// Fitted fixed cost in MiB. A live allocation can raise this floor.
    pub intercept_mb: f64,
    /// Median absolute fit error in MiB.
    pub residual_mb: f64,
    /// Number of measured batch sizes behind this fit, including a seeded fit.
    pub samples: usize,
    /// Current multiplier from allocated to reserved memory. A room-sized
    /// allocation failure may raise it by ten percent, up to three steps
    /// per run. A recent local failure on this card can set a temporary
    /// floor across restarts.
    pub pool_margin: f64,
}
