//! Load reservations and refusing loads that cannot fit.

use super::*;

/// End-of-load RSS can miss temporary copies of the weights. Allow for
/// imports and runtime overhead (up to 1389 MiB above the device base in
/// sampled ROCm loads), plus one device-sized copy. Without a positive
/// base use a total estimate covering the observed peaks up to 2956 MiB.
/// Neither figure is a bound for arbitrary loaders.
fn host_load_mb(device_base_mb: Option<u64>, load_rss_mb: u64) -> u64 {
    let estimate = match device_base_mb {
        Some(base) if base > 0 => base.saturating_add(1536),
        _ => 3072,
    };
    estimate.max(load_rss_mb)
}

/// The worker's exact torch build is not known before the load responds.
fn load_query<'a>(
    inference_id: &'a str,
    cost: CostDimension,
    arch: &'a str,
    dtype: Option<&'a str>,
) -> ProfileQuery<'a> {
    ProfileQuery {
        inference_id,
        epoch: cost.epoch,
        arch,
        unit: cost.unit.as_str(),
        aggregation: cost.aggregation.map(CostAggregation::as_str).unwrap_or(""),
        torch: None,
        dtype,
    }
}

impl VramLedger {
    /// Charge a load's expected base against the GPU from load-start, so
    /// windows granted during the load do not collide with the weights.
    /// On a discrete GPU also reserve estimated load RAM on the CPU device.
    /// Both claims are made together or neither is made.
    ///
    /// The expected base is the larger of this run's measurement and the
    /// store's, else [`CONSERVATIVE_BASE_MB`]; the charge is clamped to the
    /// headroom, except during paging or until its zero is replaced. `None`
    /// for an unknown GPU, a `none`-class model, or a model known to put
    /// nothing on the device and needing no host claim. A known base or
    /// condemned working set above [`Self::refusal_room_locked`], or a host
    /// estimate above live room, refuses the load ([`OversizedLoad`]).
    pub async fn reserve_load(
        self: &Arc<Self>,
        inference_id: &str,
        cost: CostDimension,
        gpu: &str,
        dtype: Option<&str>,
    ) -> Result<Option<LoadReservation>, OversizedLoad> {
        Ok(self
            .reserve_load_signalling(inference_id, cost, gpu, dtype)
            .await?
            .map(|(reservation, _)| reservation))
    }

    /// [`Self::reserve_load_signalling`], panicking on the refusal a test did
    /// not set up.
    #[cfg(test)]
    pub(super) async fn reserve_load_signalling_for_test(
        self: &Arc<Self>,
        inference_id: &str,
        cost: CostDimension,
        gpu: &str,
        dtype: Option<&str>,
    ) -> Option<(LoadReservation, bool)> {
        self.reserve_load_signalling(inference_id, cost, gpu, dtype)
            .await
            .expect("the expected base fits this GPU")
    }

    /// [`Self::reserve_load`], panicking on the refusal a test did not set up.
    #[cfg(test)]
    pub(super) async fn reserve_load_for_test(
        self: &Arc<Self>,
        inference_id: &str,
        cost: CostDimension,
        gpu: &str,
        dtype: Option<&str>,
    ) -> Option<LoadReservation> {
        self.reserve_load(inference_id, cost, gpu, dtype)
            .await
            .expect("the expected base fits this GPU")
    }

    /// [`Self::reserve_load`], also returning whether the expected base
    /// exceeded the headroom (the evict-before-load signal).
    pub(super) async fn reserve_load_signalling(
        self: &Arc<Self>,
        inference_id: &str,
        cost: CostDimension,
        gpu: &str,
        dtype: Option<&str>,
    ) -> Result<Option<(LoadReservation, bool)>, OversizedLoad> {
        if !cost.scales() {
            return Ok(None);
        }
        let key = (inference_id.to_owned(), gpu.to_owned());
        let no_footprint = || {
            tracing::debug!(
                model = %inference_id,
                gpu = %gpu,
                "a previous load of this model on this GPU reported no \
                 device footprint and needs no separate host reservation"
            );
            Ok(None)
        };
        // Snapshot under a short lock: the store query below does file I/O.
        let (gpu_arch, dtype, book_host) = {
            let state = self.lock();
            let Some(gpu_ledger) = state.gpus.get(gpu) else {
                return Ok(None);
            };
            let gpu_arch = gpu_ledger.arch.clone();
            let dtype = dtype
                .map(str::to_owned)
                .or_else(|| state.remembered_dtypes.get(&key).cloned());
            let remembered = state.remembered_bases.get(&key).copied();
            let book_host =
                gpu_ledger.unified_ram_mb.is_none() && state.gpus.contains_key(cpu::DEVICE_KEY);
            // Zero footprint skips the reservation, never a crash cooldown.
            if matches!(remembered, Some(None))
                && !book_host
                && !state.death_verdicts.contains_key(&key)
            {
                return no_footprint();
            }
            (gpu_arch, dtype, book_host)
        };
        // No architecture, no profile query.
        let (from_profile, refusable_from_profile) =
            match self.profiles.as_ref().zip(gpu_arch.as_deref()) {
                Some((profiles, arch)) => {
                    let query = load_query(inference_id, cost, arch, dtype.as_deref());
                    // The reservation takes the largest dtype row; the
                    // refusal only an unambiguous one.
                    (
                        profiles.expected_base_mb(&query),
                        profiles.refusable_base_mb(&query),
                    )
                }
                None => (None, None),
            };
        // Measure the GPU first: one with no resident has no reading yet.
        self.refresh_external_for_load(inference_id, gpu).await;
        if book_host {
            self.refresh_host_ram_now(cpu::DEVICE_KEY);
        }
        let pressure = self.memory_pressure();
        let (id, expected, reserved, headroom, pressure_warning, paging) = {
            let mut state = self.lock();
            Self::refresh_pools_locked(&mut state);
            // Re-read: a load may have finished while the lock was dropped.
            let remembered = state.remembered_bases.get(&key).copied();
            let host_only = matches!(remembered, Some(None));
            if !state.gpus.contains_key(gpu) {
                return Ok(None);
            }
            let measured = remembered.flatten().into_iter().chain(from_profile).max();
            // A death verdict lapses; the strike count is kept.
            if let Some((died_at, failures)) = state.death_verdicts.get(&key).copied() {
                if died_at.elapsed() < self.death_verdict_lapse {
                    return Err(OversizedLoad {
                        inference_id: inference_id.to_owned(),
                        gpu: gpu.to_owned(),
                        needs_mb: 0,
                        room_mb: self.refusal_room_locked(&state, gpu),
                        refusal_duration: Some(self.death_verdict_lapse),
                        failures,
                        host_ram: false,
                    });
                }
                state.death_verdicts.remove(&key);
            }
            if host_only && !book_host {
                return no_footprint();
            }
            // Refusal uses only known figures: a condemned working set, else
            // this run's base, else the profile's.
            let needs = state
                .remembered_working_sets
                .get(&key)
                .copied()
                .or_else(|| remembered.flatten().or(refusable_from_profile));
            if let Some(needs_mb) = needs {
                let room_mb = self.refusal_room_locked(&state, gpu);
                if needs_mb > room_mb {
                    return Err(OversizedLoad {
                        inference_id: inference_id.to_owned(),
                        gpu: gpu.to_owned(),
                        needs_mb,
                        room_mb,
                        refusal_duration: None,
                        failures: 0,
                        host_ram: false,
                    });
                }
            }
            let expected = if host_only {
                0
            } else {
                measured.unwrap_or(CONSERVATIVE_BASE_MB)
            };
            let headroom = self.headroom_locked(&state, gpu);
            // Metal weights occupy system RAM. A profile can fit the Mac
            // in principle but loading it now could force other apps to
            // swap. A prior local load takes precedence over a store row.
            if gpu == mps::DEVICE_KEY
                && let Some(base) = remembered.flatten().or(refusable_from_profile)
                && base > headroom
            {
                return Err(OversizedLoad {
                    inference_id: inference_id.to_owned(),
                    gpu: gpu.to_owned(),
                    needs_mb: base,
                    room_mb: headroom,
                    refusal_duration: None,
                    failures: 0,
                    host_ram: true,
                });
            }
            // Paging can stop between the probe and booking. Until a real
            // reading replaces its zero, keep the full charge for an admitted
            // load, even if a concurrent probe or backoff prevented a refresh.
            let paging = pressure.paging()
                || state.gpus[gpu]
                    .free
                    .as_ref()
                    .is_some_and(|sample| sample.paged);
            let reserved = if paging {
                expected
            } else {
                expected.min(headroom)
            };
            let id = state.next_id();
            if book_host {
                // Use the measured/profiled base, never the generic device
                // fallback. Read RSS under the same lock as both bookings.
                let rss = state.calibration.get(&key).map_or(0, |cal| cal.load_rss_mb);
                let host_mb = host_load_mb(measured, rss);
                self.book_host_load(&mut state, id, inference_id, gpu, host_mb)?;
            }
            if !host_only {
                state
                    .gpus
                    .get_mut(gpu)
                    .expect("presence checked above")
                    .load_reservations
                    .insert(id, reserved);
            }
            let pressure_warning = pressure != mps::MemoryPressure::Normal
                && state.pressure_warned.insert(key.clone());
            (id, expected, reserved, headroom, pressure_warning, paging)
        };
        if pressure_warning {
            let message = if pressure.paging() {
                "loading while macOS has no memory to spare: this model runs \
                 smaller batches until the pressure eases"
            } else {
                "loading while macOS reports memory pressure: this model \
                 runs no batch above its working size until the pressure is \
                 back to normal"
            };
            tracing::warn!(
                model = %inference_id,
                gpu = %gpu,
                memory_pressure = ?pressure,
                "{message}"
            );
        }
        if reserved < expected {
            tracing::debug!(
                model = %inference_id,
                gpu = %gpu,
                expected_base_mb = expected,
                headroom_mb = headroom,
                reserved_mb = reserved,
                "the expected base exceeds the GPU's headroom; the load \
                 reservation was clamped to it"
            );
        }
        let exceeds_headroom = expected > headroom;
        // A zero from paging cannot establish a VRAM shortage.
        if exceeds_headroom && !paging {
            tracing::warn!(
                model = %inference_id,
                gpu = %gpu,
                expected_base_mb = expected,
                headroom_mb = headroom,
                "loading this model is expected to need more VRAM than the \
                 GPU's remaining headroom; concurrent windows will be \
                 squeezed to their contention floor"
            );
        }
        Ok(Some((
            LoadReservation {
                ledger: Arc::downgrade(self),
                gpu: Some(gpu.to_owned()),
                id,
            },
            exceeds_headroom,
        )))
    }

    /// A numeric CUDA mask hides the device key until the worker reports
    /// its UUID. Host RAM is shared, so the largest estimate across possible
    /// destinations can be reserved without guessing a VRAM placement.
    pub fn reserve_masked_load(
        self: &Arc<Self>,
        inference_id: &str,
        cost: CostDimension,
    ) -> Result<Option<LoadReservation>, OversizedLoad> {
        if !cost.scales() {
            return Ok(None);
        }
        let inventory = {
            let state = self.lock();
            if state.inventory.adoptable().is_empty() || !state.gpus.contains_key(cpu::DEVICE_KEY) {
                return Ok(None);
            }
            state.inventory.clone()
        };
        // Query each architecture once, outside the ledger lock. There is
        // no confirmed dtype on a masked destination.
        let mut measured = self.profiles.as_ref().and_then(|profiles| {
            inventory
                .adoptable()
                .iter()
                .filter_map(|row| row.arch())
                .collect::<HashSet<_>>()
                .iter()
                .filter_map(|arch| {
                    profiles.expected_base_mb(&load_query(inference_id, cost, arch, None))
                })
                .max()
        });
        self.refresh_host_ram_now(cpu::DEVICE_KEY);
        let mut state = self.lock();
        Self::refresh_pools_locked(&mut state);
        // The inventory retains every masked row after adoption. Re-read
        // measurements under the booking lock, including concurrent loads.
        let mut rss = 0;
        for row in inventory.adoptable() {
            let key = (inference_id.to_owned(), row.uuid.clone());
            measured = measured.max(state.remembered_bases.get(&key).copied().flatten());
            if let Some(cal) = state.calibration.get(&key) {
                rss = rss.max(cal.load_rss_mb);
            }
        }
        let id = state.next_id();
        self.book_host_load(
            &mut state,
            id,
            inference_id,
            "a masked CUDA device",
            host_load_mb(measured, rss).max(host_load_mb(None, 0)),
        )?;
        Ok(Some(LoadReservation {
            ledger: Arc::downgrade(self),
            gpu: None,
            id,
        }))
    }

    fn book_host_load(
        &self,
        state: &mut LedgerState,
        id: u64,
        inference_id: &str,
        gpu: &str,
        needs_mb: u64,
    ) -> Result<(), OversizedLoad> {
        let room_mb = self.headroom_locked(state, cpu::DEVICE_KEY);
        if needs_mb > room_mb {
            return Err(OversizedLoad {
                inference_id: inference_id.to_owned(),
                gpu: gpu.to_owned(),
                needs_mb,
                room_mb,
                refusal_duration: None,
                failures: 0,
                host_ram: true,
            });
        }
        state
            .gpus
            .get_mut(cpu::DEVICE_KEY)
            .expect("host booking requires CPU ledger")
            .load_reservations
            .insert(id, needs_mb);
        Ok(())
    }

    /// Mark this pair condemned, for tests.
    #[cfg(test)]
    pub(crate) fn condemn_for_test(&self, inference_id: &str, gpu: &str, needs_mb: u64) {
        self.lock()
            .remembered_working_sets
            .insert((inference_id.to_owned(), gpu.to_owned()), needs_mb);
    }

    /// Whether a replica of this model was condemned on this GPU and not
    /// cleared since. On a fatal death the manager then applies the load
    /// failure cooldown.
    pub fn was_condemned(&self, inference_id: &str, gpu: &str) -> bool {
        let key = (inference_id.to_owned(), gpu.to_owned());
        let state = self.lock();
        state.remembered_working_sets.contains_key(&key) || state.death_verdicts.contains_key(&key)
    }
}

/// A load refused before spawn for device capacity, host RAM or a death
/// cooldown. The manager treats it as a load failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OversizedLoad {
    /// The GPU's host-side reservation or Metal weights exceed live room.
    pub(crate) host_ram: bool,
    pub inference_id: String,
    pub gpu: String,
    /// The base, or the working set ([`UnrunnableReplica::needs_mb`]) once a
    /// replica here was condemned.
    pub needs_mb: u64,
    /// Capacity before our own residents, or live headroom for a RAM refusal.
    pub room_mb: u64,
    /// Number of failures that triggered a temporary refusal.
    pub(crate) failures: u32,
    /// Duration after repeated deaths, host failures or device contention
    /// ([`UnrunnableReplica::refusal_duration`]). In that case `needs_mb` is 0.
    pub refusal_duration: Option<Duration>,
}

impl std::fmt::Display for OversizedLoad {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.host_ram && self.gpu == mps::DEVICE_KEY {
            return write!(
                f,
                "loading model {} needs about {} MiB of unified memory. Only {} MiB is available within the current GPU-MPS budget. Close other apps or check the memory limit and retry",
                self.inference_id, self.needs_mb, self.room_mb
            );
        }
        if self.host_ram {
            return write!(
                f,
                "loading model {} on {} needs about {} MiB of host RAM, but only {} MiB is available after reservations. Free system memory and retry",
                self.inference_id, self.gpu, self.needs_mb, self.room_mb
            );
        }
        if let Some(duration) = self.refusal_duration {
            return write!(
                f,
                "the worker of model {} failed {} times in a row \
                 on device {}; not loading it there again until {} s \
                 after the last of those failures",
                self.inference_id,
                self.failures,
                self.gpu,
                duration.as_secs()
            );
        }
        write!(
            f,
            "{} needs about {} MiB on {}, which has room for {} MiB. Check the memory budget or choose a smaller model",
            self.inference_id, self.needs_mb, self.gpu, self.room_mb
        )
    }
}

impl std::error::Error for OversizedLoad {}

/// Charge held for an in-flight load; released on drop.
pub struct LoadReservation {
    ledger: Weak<VramLedger>,
    gpu: Option<String>,
    id: u64,
}

impl LoadReservation {
    /// A single guard owns the device claim and any additional host
    /// claim. Release both together, either on registration or on drop.
    pub(super) fn release_locked(&mut self, ledger: &Arc<VramLedger>, state: &mut LedgerState) {
        if !std::ptr::eq(self.ledger.as_ptr(), Arc::as_ptr(ledger)) {
            return;
        }
        for device in self.gpu.as_deref().into_iter().chain([cpu::DEVICE_KEY]) {
            if let Some(row) = state.gpus.get_mut(device) {
                row.load_reservations.remove(&self.id);
            }
        }
        self.ledger = Weak::new();
    }
}

impl Drop for LoadReservation {
    fn drop(&mut self) {
        if let Some(ledger) = self.ledger.upgrade() {
            self.release_locked(&ledger, &mut ledger.lock());
        }
    }
}
