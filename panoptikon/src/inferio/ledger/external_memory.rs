//! Free-memory readings: recording worker samples, and refreshing a stale
//! reading from the host probe.

use super::*;

/// Whether a probe of this GPU may start: none is in flight, and none failed
/// within [`EXTERNAL_SAMPLE_MAX_AGE`].
fn may_probe(gpu: &GpuLedger) -> bool {
    !gpu.refreshing
        && gpu
            .last_refresh_failed_at
            .is_none_or(|at| at.elapsed() > EXTERNAL_SAMPLE_MAX_AGE)
}

/// Whether this GPU's free reading is due a live driver query: only when
/// [`may_probe`], and the reading is stale, missing, or adjusted for a
/// departed resident.
pub(super) fn refresh_due(gpu: &GpuLedger) -> bool {
    refresh_due_after(gpu, EXTERNAL_SAMPLE_MAX_AGE)
}

fn refresh_due_after(gpu: &GpuLedger, max_age: Duration) -> bool {
    may_probe(gpu)
        && (gpu.free_adjusted_at.is_some()
            || gpu
                .free
                .as_ref()
                .is_none_or(|sample| sample.at.elapsed() > max_age))
}

/// Clears a GPU's `refreshing` flag and stamps the failure backoff if a
/// probe unwinds; a probe that never ran is settled by
/// [`VramLedger::settle_abandoned_probe`] instead. Without it a panic would
/// leave the GPU unrefreshable for the life of the process.
struct ProbeGuard<'a> {
    ledger: &'a VramLedger,
    gpu: &'a str,
    settled: bool,
}

impl<'a> ProbeGuard<'a> {
    fn new(ledger: &'a VramLedger, gpu: &'a str) -> Self {
        Self {
            ledger,
            gpu,
            settled: false,
        }
    }

    /// The probe recorded its answer, which settled the flag already.
    fn settled(mut self) {
        self.settled = true;
    }
}

impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let at = Instant::now();
        let was_failing = {
            let mut state = self.ledger.lock();
            let Some(gpu) = state.gpus.get_mut(self.gpu) else {
                return;
            };
            // `Some` continues a warned streak.
            let was_failing = gpu.last_refresh_failed_at.is_some();
            gpu.refreshing = false;
            gpu.last_refresh_failed_at = Some(at);
            was_failing
        };
        if was_failing {
            tracing::debug!(
                gpu = %self.gpu,
                "the host memory probe unwound again without an answer; \
                 in-flight flag cleared and still on the previous free sample"
            );
        } else {
            tracing::warn!(
                gpu = %self.gpu,
                backoff_secs = EXTERNAL_SAMPLE_MAX_AGE.as_secs(),
                "the host memory probe unwound without an answer; in-flight \
                 flag cleared so the GPU stays refreshable, keeping the \
                 previous free sample and backing off before the next attempt"
            );
        }
    }
}

/// Whether a free-memory source sees the whole device rather than one CUDA
/// context (torch's `mem_get_info`). Once a GPU has one authoritative
/// reading, other sources stop overwriting it, or `external` would swing by
/// gigabytes on source alone. `amdgpu-sysfs` is ROCm's, `mps` and `ram` the
/// unified-memory and CPU devices'.
pub(super) fn free_source_is_authoritative(source: &str) -> bool {
    matches!(
        source,
        "nvml" | "nvidia-smi" | "amdgpu-sysfs" | "mps" | "ram"
    )
}

impl VramLedger {
    /// macOS's memory pressure level now; `Normal` on every other OS. On a
    /// Mac every device's memory is its RAM, so the level applies to all of
    /// them. Read without the ledger lock held. A reading at normal ends the
    /// pressure episode ([`LedgerState::pressure_warned`],
    /// [`LedgerState::paging_cut_warned`]).
    pub(super) fn memory_pressure(&self) -> mps::MemoryPressure {
        #[cfg(test)]
        let pressure = {
            let mut state = self.lock();
            state.pressure_read_at = Some(Instant::now());
            state.pressure_stub
        };
        #[cfg(not(test))]
        let pressure = mps::memory_pressure();
        // Only macOS reports pressure: elsewhere no episode is ever open.
        if cfg!(any(test, target_os = "macos")) && pressure == mps::MemoryPressure::Normal {
            let mut state = self.lock();
            state.pressure_warned.clear();
            state.paging_cut_warned.clear();
        }
        pressure
    }

    /// [`Self::memory_pressure`], and at least paging when the swap-out
    /// counter rose after `since` at warning or above
    /// ([`mps::memory_pressure_since`]); in tests, the stub, at least paging
    /// when the test's rise is at or after `since`.
    pub(super) fn memory_pressure_since(&self, since: Instant) -> mps::MemoryPressure {
        #[cfg(test)]
        {
            let state = self.lock();
            if state.paging_rose_at.is_some_and(|at| at >= since) {
                state.pressure_stub.max(mps::MemoryPressure::Paging)
            } else {
                state.pressure_stub
            }
        }
        #[cfg(not(test))]
        {
            mps::memory_pressure_since(since)
        }
    }

    /// Whether macOS pages now, read under the ledger lock; the stub in
    /// tests.
    fn paging_locked(state: &LedgerState) -> bool {
        #[cfg(test)]
        {
            state.pressure_stub.paging()
        }
        #[cfg(not(test))]
        {
            let _ = state;
            mps::memory_pressure().paging()
        }
    }

    /// Carry `device`'s free reading forward to `at` across a change in our
    /// own memory made after it was taken (`before_mb` → `after_mb`), so
    /// `external` stays put until a later reading arrives; older readings are
    /// then refused and a refresh is due, as for a departed resident.
    pub(super) fn shift_free_locked(
        state: &mut LedgerState,
        device: &str,
        before_mb: u64,
        after_mb: u64,
        at: Instant,
    ) {
        if before_mb == after_mb {
            return;
        }
        let Some(gpu) = state.gpus.get_mut(device) else {
            return;
        };
        let total_mb = gpu.total_mb;
        let Some(sample) = gpu.free.as_mut().filter(|sample| sample.at < at) else {
            return;
        };
        sample.free_mb = sample
            .free_mb
            .saturating_add(before_mb)
            .saturating_sub(after_mb)
            .min(total_mb);
        sample.at = at;
        gpu.free_adjusted_at = Some(gpu.free_adjusted_at.map_or(at, |adjusted| adjusted.max(at)));
    }

    /// Record a free-memory reading, honouring
    /// [`free_source_is_authoritative`] and never going back in time.
    /// `reported_total_mb` is the same sample's total: an authoritative
    /// reading whose total does not match the GPU's is discarded as describing
    /// another device. `model` is for the log only. `ram` and `gtt` are the
    /// same instant's [`RamBasis`] and [`GttBasis`], stored with the reading.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_free_locked(
        state: &mut LedgerState,
        gpu: &str,
        free_mb: u64,
        source: String,
        at: Instant,
        reported_total_mb: Option<u64>,
        model: Option<&str>,
        ram: Option<RamBasis>,
        gtt: Option<GttBasis>,
    ) {
        // Every device of a Mac is its RAM, and while macOS pages none is
        // available, whatever a formula reading counts as file cache.
        let paged = Self::paging_locked(state);
        let (free_mb, ram) = if paged {
            let ram = ram.map(|ram| RamBasis {
                available_mb: 0,
                ..ram
            });
            (0, ram)
        } else {
            (free_mb, ram)
        };
        let Some(gpu_ledger) = state.gpus.get_mut(gpu) else {
            return;
        };
        let authoritative = free_source_is_authoritative(&source);
        if let Some(total) = reported_total_mb.filter(|_| authoritative) {
            let key = || (model.unwrap_or("<unknown>").to_owned(), gpu.to_owned());
            if totals_agree(gpu_ledger.total_mb, total) {
                // Agreement re-arms the once-per-replica warning.
                if !state.free_total_mismatch_logged.is_empty() {
                    state.free_total_mismatch_logged.remove(&key());
                }
            } else {
                if state.free_total_mismatch_logged.insert(key()) {
                    // Under the lock: once per (model, GPU), fault path only.
                    tracing::warn!(
                        model = model.unwrap_or("<unknown>"),
                        gpu = gpu,
                        source = %source,
                        gpu_total_mb = gpu_ledger.total_mb,
                        reported_total_mb = total,
                        tolerance_mb = total_tolerance_mb(gpu_ledger.total_mb),
                        mismatch = "free-sample total",
                        "discarding this worker's free-memory samples for the \
                         GPU it was admitted under: the sample's own total \
                         does not describe that GPU, so its free figure is \
                         in a different currency and the external-usage term \
                         derived from it would be fiction. On ROCm this is \
                         what a replica that came up on a GPU other than \
                         the one its pin named looks like, or a unified-memory device \
                         whose worker-side GTT accounting did not engage"
                    );
                }
                return;
            }
        }
        if !authoritative && gpu_ledger.seen_authoritative_free {
            return;
        }
        let fresher = gpu_ledger
            .free
            .as_ref()
            .is_none_or(|existing| existing.at <= at);
        if !fresher {
            return;
        }
        // A reading from before a resident departed still counts its memory
        // as in use, which would now read as external usage.
        if gpu_ledger
            .free_adjusted_at
            .is_some_and(|adjusted_at| at < adjusted_at)
        {
            return;
        }
        if authoritative {
            gpu_ledger.seen_authoritative_free = true;
        }
        gpu_ledger.free_adjusted_at = None;
        gpu_ledger.free = Some(FreeSample {
            free_mb,
            paged,
            source,
            at,
            ram,
            gtt,
        });
    }

    /// Fold every resident's freshest memory sample (the per-batch memory
    /// frames) into its pool figure and the GPU's free reading, so `external`
    /// never nets a current free reading against stale pool figures. An older
    /// sample never overwrites a newer one. Not an ingest: the fit is
    /// untouched. See docs/batch-calibration-design.md, "Our own pool is
    /// reported per batch too".
    pub(super) fn refresh_pools_locked(state: &mut LedgerState) {
        let residents: Vec<(WorkerId, String, String, TelemetryHandle, Option<Instant>)> = state
            .workers
            .iter()
            .map(|(id, entry)| {
                (
                    *id,
                    entry.inference_id.clone(),
                    entry.gpu.clone(),
                    Arc::clone(&entry.telemetry),
                    entry.reserved_seen_at,
                )
            })
            .collect();
        for (worker, model, gpu, telemetry, seen_at) in residents {
            let memory = {
                let telemetry = match telemetry.lock() {
                    Ok(telemetry) => telemetry,
                    Err(poisoned) => poisoned.into_inner(),
                };
                telemetry.memory.clone()
            };
            let Some(stamped) = memory else {
                continue;
            };
            if seen_at.is_some_and(|at| stamped.captured_at <= at) {
                continue;
            }
            if let Some(reserved) = sample_pool_mb(&gpu, &stamped.value)
                && let Some(entry) = state.workers.get_mut(&worker)
            {
                entry.reserved_mb = Some(reserved);
                entry.reserved_seen_at = Some(stamped.captured_at);
            }
            if let (Some(free), Some(source)) =
                (stamped.value.free_mb, stamped.value.free_source.clone())
            {
                Self::record_free_locked(
                    state,
                    &gpu,
                    free,
                    source,
                    stamped.captured_at,
                    stamped.value.total_mb,
                    Some(&model),
                    RamBasis::of(&stamped.value),
                    GttBasis::pair(stamped.value.gtt_free_mb, stamped.value.ram_available_mb),
                );
            }
        }
        // With every pool figure in: the value `external_locked` holds while
        // a spilling GPU reads full.
        let before_full: Vec<(String, Option<u64>)> = state
            .gpus
            .iter()
            .filter(|(_, gpu)| {
                gpu.free_adjusted_at.is_none()
                    && gpu
                        .free
                        .as_ref()
                        .is_some_and(|sample| sample.free_mb >= DEFAULT_RESERVE_CAP_MB)
            })
            .map(|(uuid, _)| (uuid.clone(), Self::measured_external_locked(state, uuid)))
            .collect();
        for (uuid, external) in before_full {
            if let Some(gpu) = state.gpus.get_mut(&uuid) {
                gpu.external_before_full_mb = external;
            }
        }
    }

    /// Start a live driver query when [`refresh_due`]. Never blocks dispatch:
    /// the query runs on a blocking thread and the caller uses the stale
    /// value, which the worker's per-batch shrink clamp makes safe. Callers
    /// fold the per-batch frames in first ([`Self::refresh_pools_locked`]).
    pub(super) fn maybe_refresh_external(self: &Arc<Self>, worker: WorkerId) {
        if !self.probe_external {
            return;
        }
        let gpu = {
            let mut state = self.lock();
            let Some(entry) = state.workers.get(&worker) else {
                return;
            };
            let gpu = entry.gpu.clone();
            let Some(gpu_ledger) = state.gpus.get_mut(&gpu) else {
                return;
            };
            if !refresh_due(gpu_ledger) {
                return;
            }
            gpu_ledger.refreshing = true;
            gpu
        };
        if tokio::runtime::Handle::try_current().is_err() {
            // No runtime: skip the refresh, keep the stale reading.
            if let Some(gpu_ledger) = self.lock().gpus.get_mut(&gpu) {
                gpu_ledger.refreshing = false;
            }
            return;
        }
        let ledger = Arc::clone(self);
        let probed = gpu.clone();
        let handle = tokio::task::spawn_blocking(move || {
            ledger.probe_now(&probed);
        });
        // A task that never ran runs no guard, so the join is watched.
        let ledger = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(err) = handle.await {
                ledger.settle_abandoned_probe(&gpu, &err);
            }
        });
    }

    /// Read `device`'s free memory now, for a grant that cannot be priced
    /// from an older reading: host RAM another process or a RAM-domain peer
    /// may have taken since the last grant, or any device of a Mac while it
    /// pages. Synchronous: RAM statistics and amdgpu's sysfs counters are a
    /// cheap read, unlike a GPU driver query. Only when [`may_probe`];
    /// otherwise [`Self::record_paging_free_locked`].
    pub(super) fn refresh_host_ram_now(&self, device: &str) {
        let can_probe = self.probes_the_host();
        let mut state = self.lock();
        if !can_probe || !state.gpus.get(device).is_some_and(may_probe) {
            Self::record_paging_free_locked(&mut state, device);
            return;
        }
        state.gpus.get_mut(device).expect("present").refreshing = true;
        drop(state);
        self.probe_now(device);
    }

    /// While a Mac pages, record `device`'s stored reading again at the
    /// current time, which [`Self::record_free_locked`] records as 0 free:
    /// a grant or load whose re-read was skipped (a probe of the device is
    /// in flight or backing off) never prices from a reading taken before
    /// the paging.
    fn record_paging_free_locked(state: &mut LedgerState, device: &str) {
        if !Self::paging_locked(state) {
            return;
        }
        let Some((source, ram, gtt)) = state
            .gpus
            .get(device)
            .and_then(|gpu| gpu.free.as_ref())
            .map(|sample| (sample.source.clone(), sample.ram, sample.gtt))
        else {
            return;
        };
        Self::record_free_locked(
            state,
            device,
            0,
            source,
            Instant::now(),
            None,
            None,
            ram,
            gtt,
        );
    }

    /// Settle a probe whose blocking task never ran, which would otherwise
    /// leave `refreshing` latched. Only the first failure of a streak warns.
    fn settle_abandoned_probe(&self, gpu: &str, err: &tokio::task::JoinError) {
        let at = Instant::now();
        let outcome = {
            let mut state = self.lock();
            state.gpus.get_mut(gpu).map(|gpu| {
                let stranded = gpu.refreshing;
                let was_failing = gpu.last_refresh_failed_at.is_some();
                if stranded {
                    gpu.refreshing = false;
                    gpu.last_refresh_failed_at = Some(at);
                }
                (stranded, was_failing)
            })
        };
        let Some((stranded, was_failing)) = outcome else {
            return;
        };
        if stranded && !was_failing {
            tracing::warn!(
                gpu = %gpu,
                error = %err,
                backoff_secs = EXTERNAL_SAMPLE_MAX_AGE.as_secs(),
                "the host memory probe task did not finish; in-flight flag \
                 cleared so the GPU stays refreshable, keeping the previous \
                 free sample and backing off before the next attempt"
            );
        } else {
            tracing::debug!(
                gpu = %gpu,
                error = %err,
                stranded,
                "the host memory probe task did not finish"
            );
        }
    }

    /// Probe the host for this GPU's free memory before a load is priced,
    /// when [`refresh_due`] (a GPU with no resident has no other trigger) or
    /// while a Mac pages or still has a zero from paging. A grant can
    /// conservatively use that zero until the next sample arrives.
    /// Awaited, since the load needs the answer. Runs on the blocking pool,
    /// not `block_in_place`: the pool retires a blocking thread after 10 s,
    /// and any worker forked from it would die with it.
    pub(super) async fn refresh_external_for_load(self: &Arc<Self>, model: &str, gpu: &str) {
        if !self.probes_the_host() {
            return;
        }
        let paging = self.memory_pressure().paging();
        let (reason, age_ms) = {
            let mut state = self.lock();
            Self::refresh_pools_locked(&mut state);
            let Some(gpu_ledger) = state.gpus.get_mut(gpu) else {
                return;
            };
            let due = refresh_due(gpu_ledger);
            let paged = gpu_ledger.free.as_ref().is_some_and(|sample| sample.paged);
            if !due && !((paging || paged) && may_probe(gpu_ledger)) {
                Self::record_paging_free_locked(&mut state, gpu);
                return;
            }
            let reason = if paged {
                "the last reading was zeroed while macOS was paging"
            } else if !due {
                "macOS is paging: the last reading may count RAM that is gone"
            } else if gpu_ledger.free.is_none() {
                "no free sample: this GPU has never had a resident"
            } else if gpu_ledger.free_adjusted_at.is_some() {
                "the reading was adjusted for a departed resident"
            } else {
                "the free sample is older than the staleness clock"
            };
            let age_ms = gpu_ledger
                .free
                .as_ref()
                .map(|sample| sample.at.elapsed().as_millis() as u64);
            gpu_ledger.refreshing = true;
            (reason, age_ms)
        };
        tracing::debug!(
            model,
            gpu,
            reason,
            sample_age_ms = ?age_ms,
            "probing the host for this GPU's free memory before pricing a \
             load against it"
        );
        self.await_probe(gpu).await;
    }

    /// Recheck a stale reading before an idle replica resumes. A retained
    /// pool warrants the earlier trim threshold because a desktop app can
    /// claim several GiB before the normal 10 s probe interval elapses.
    pub(super) async fn refresh_external_for_idle_resume(self: &Arc<Self>, worker: WorkerId) {
        if !self.probes_the_host() {
            return;
        }
        let (gpu, age_ms) = {
            let mut state = self.lock();
            if state.metal_allocator {
                return;
            }
            Self::refresh_pools_locked(&mut state);
            let Some(entry) = state.workers.get(&worker) else {
                return;
            };
            if !entry.grants.is_empty() || entry.gpu == cpu::DEVICE_KEY {
                return;
            }
            let max_age = if entry.reusable_pool_mb() >= TRIM_SLACK_MB {
                IDLE_BEFORE_TRIM
            } else {
                EXTERNAL_SAMPLE_MAX_AGE
            };
            let gpu = entry.gpu.clone();
            let Some(gpu_ledger) = state.gpus.get_mut(&gpu) else {
                return;
            };
            if gpu_ledger.unified_ram_mb.is_some() || !refresh_due_after(gpu_ledger, max_age) {
                return;
            }
            let age_ms = gpu_ledger
                .free
                .as_ref()
                .map(|sample| sample.at.elapsed().as_millis() as u64);
            gpu_ledger.refreshing = true;
            (gpu, age_ms)
        };
        tracing::debug!(
            worker,
            gpu = %gpu,
            sample_age_ms = ?age_ms,
            "probing the host for this GPU's free memory before an idle replica resumes"
        );
        self.await_probe(&gpu).await;
    }

    /// A material release missing from a private card's free counter
    /// could be driver lag or a new external tenant. Never infer that
    /// those bytes are free. Consult the driver once, subject to backoff.
    pub(super) async fn refresh_after_trim(self: &Arc<Self>, worker: WorkerId) {
        if !self.probes_the_host() {
            return;
        }
        let gpu = {
            let mut state = self.lock();
            let Some(entry) = state.workers.get(&worker) else {
                return;
            };
            if entry.gpu == cpu::DEVICE_KEY || state.metal_allocator {
                return;
            }
            let gpu = entry.gpu.clone();
            let Some(device) = state.gpus.get_mut(&gpu) else {
                return;
            };
            if device.unified_ram_mb.is_some() || !may_probe(device) {
                return;
            }
            device.refreshing = true;
            gpu
        };
        self.await_probe(&gpu).await;
    }

    /// Run the host probe for `gpu`, whose `refreshing` flag the caller set,
    /// and wait for its answer.
    async fn await_probe(self: &Arc<Self>, gpu: &str) {
        let ledger = Arc::clone(self);
        let probed = gpu.to_owned();
        let probe = move || {
            ledger.probe_now(&probed);
        };
        if tokio::runtime::Handle::try_current().is_err() {
            // No runtime (a synchronous test): probe inline.
            probe();
            return;
        }
        match tokio::task::spawn_blocking(probe).await {
            Ok(()) => {}
            // A panicking query propagates to the load path's caller.
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            // The task never ran, so no guard settled the flag.
            Err(err) => self.settle_abandoned_probe(gpu, &err),
        }
    }

    /// Whether this ledger consults the host probe: always in production, in
    /// tests only with a stub installed.
    fn probes_the_host(&self) -> bool {
        #[cfg(test)]
        {
            if self.lock().probe_stub.is_some() {
                return true;
            }
        }
        self.probe_external
    }

    /// The live-memory interface for one device: RAM statistics for the CPU
    /// device, the accelerator backend for every other.
    fn memory_query_for(&self, device: &str) -> &GpuMemoryQuery {
        if device == super::cpu::DEVICE_KEY {
            return &self.cpu_query;
        }
        &self.memory_query
    }

    /// One coherent snapshot of the free memory on `device`'s backend.
    fn run_memory_query(&self, device: &str) -> Option<Vec<GpuMemory>> {
        #[cfg(test)]
        {
            let mut state = self.lock();
            if let Some(stub) = state.probe_stub.as_mut() {
                stub.calls += 1;
                let panics = stub.panics;
                let gpus = stub.gpus.clone();
                // The real query holds no ledger lock; neither does the stub.
                drop(state);
                if panics {
                    panic!("the host memory probe panicked (probe stub)");
                }
                return gpus;
            }
        }
        self.memory_query_for(device).run()
    }

    /// Sample RAM-side residents with host free memory. A live reading
    /// can include a sibling's in-flight growth or release, so netting it
    /// against that worker's previous batch would count the change twice.
    /// Stamp *before* reading. A batch that settles while the probe runs
    /// must win over the older observation even if this lock is taken last.
    fn probe_now(&self, gpu: &str) {
        let guard = ProbeGuard::new(self, gpu);
        let at = Instant::now();
        let mut live = Vec::new();
        if gpu == cpu::DEVICE_KEY {
            let workers: Vec<_> = self
                .lock()
                .workers
                .iter()
                .filter(|(_, entry)| entry.has_ram_side())
                .filter_map(|(&id, entry)| Some((id, entry.ram_pid?)))
                .collect();
            for (id, pid) in workers {
                if let Some(rss) = cpu::process_rss_mb(pid) {
                    live.push((id, rss));
                }
            }
        }
        let gpus = self.run_memory_query(gpu);
        let source = self.memory_query_for(gpu).free_source();
        self.record_external_probe(gpu, gpus, source, at, &live);
        guard.settled();
    }

    /// Record a host probe's answer for every GPU it enumerated, and settle
    /// the in-flight flag and failure backoff of `gpu`, the one it ran for.
    pub(super) fn record_external_probe(
        &self,
        gpu: &str,
        gpus: Option<Vec<GpuMemory>>,
        source: &str,
        at: Instant,
        live: &[(WorkerId, u64)],
    ) {
        let mut state = self.lock();
        let mut answered = false;
        let mut refreshed = Vec::new();
        let uuids: Vec<String> = state.gpus.keys().cloned().collect();
        for uuid in uuids {
            let found = gpus
                .as_ref()
                .and_then(|gpus| gpus.iter().find(|entry| entry.uuid == uuid))
                .map(|entry| (entry.free_mb, entry.total_mb, entry.gtt));
            if let Some((free_mb, probe_total_mb, gtt)) = found {
                if uuid == gpu {
                    answered = true;
                }
                // A report may have completed while we were reading. Even
                // an unchanged RSS can leave an older free observation
                // stale. Keep the two sides of the snapshot together.
                if uuid == cpu::DEVICE_KEY
                    && state
                        .workers
                        .values()
                        .any(|entry| entry.has_ram_side() && entry.ram_seen_at >= at)
                {
                    continue;
                }
                let previous_age_ms = state
                    .gpus
                    .get(&uuid)
                    .and_then(|gpu| gpu.free.as_ref())
                    .map(|sample| at.saturating_duration_since(sample.at).as_millis() as u64);
                // No total check: this is the host's own reading, not a
                // worker's claim, and the MPS query reports RAM as its total.
                Self::record_free_locked(
                    &mut state,
                    &uuid,
                    free_mb,
                    source.to_owned(),
                    at,
                    None,
                    None,
                    // The MPS query already answers in the RAM domain.
                    (source == "mps").then_some(RamBasis {
                        total_mb: probe_total_mb,
                        available_mb: free_mb,
                    }),
                    gtt,
                );
                // Only apply paired readings when their free sample won.
                let recorded = state
                    .gpus
                    .get(&uuid)
                    .and_then(|gpu| gpu.free.as_ref())
                    .is_some_and(|sample| sample.at == at);
                if recorded && uuid == cpu::DEVICE_KEY {
                    for &(id, rss) in live {
                        if let Some(entry) = state.workers.get_mut(&id)
                            && entry.ram_seen_at < at
                        {
                            entry.ram_seen_at = at;
                            entry.ram_live_mb = Some(rss);
                        }
                    }
                }
                let total_mb = state.gpus.get(&uuid).map_or(0, |gpu| gpu.total_mb);
                let external_mb = self.external_locked(&state, &uuid).unwrap_or(0);
                refreshed.push((
                    uuid,
                    free_mb,
                    total_mb,
                    external_mb,
                    previous_age_ms,
                    recorded,
                ));
            }
        }
        // `Some` means this attempt continues a failure streak.
        let was_failing = state
            .gpus
            .get(gpu)
            .is_some_and(|gpu| gpu.last_refresh_failed_at.is_some());
        // Only the GPU this probe ran for: others may have their own in flight.
        if let Some(gpu_ledger) = state.gpus.get_mut(gpu) {
            gpu_ledger.refreshing = false;
            gpu_ledger.last_refresh_failed_at = if answered { None } else { Some(at) };
        }
        drop(state);
        for (uuid, free_mb, total_mb, external_mb, previous_age_ms, recorded) in refreshed {
            tracing::debug!(
                gpu = %uuid,
                source,
                free_mb,
                total_mb,
                external_mb,
                previous_age_ms = ?previous_age_ms,
                recorded,
                "refreshed the GPU's free memory from the host probe"
            );
        }
        // Only the first failure of a streak warns: a GPU the probe never
        // enumerates would otherwise warn every `EXTERNAL_SAMPLE_MAX_AGE`.
        if !answered {
            if was_failing {
                tracing::debug!(
                    gpu = %gpu,
                    source,
                    backoff_secs = EXTERNAL_SAMPLE_MAX_AGE.as_secs(),
                    "the host memory probe still answers nothing for this \
                     GPU; still on the previous free sample"
                );
            } else {
                tracing::warn!(
                    gpu = %gpu,
                    source,
                    backoff_secs = EXTERNAL_SAMPLE_MAX_AGE.as_secs(),
                    "the host memory probe answered nothing for this GPU; \
                     keeping the previous free sample and backing off before \
                     the next attempt"
                );
            }
        }
    }
}
