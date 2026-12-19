//! Ingesting batch telemetry: the cost fit, the throughput ring, the shape
//! ceiling.

use super::*;

/// Whether a window's batches may feed the throughput ring: not when it ran
/// unpriced (`mb == 0`), user-limited or under memory pressure. A window the room or host
/// RAM cut is admitted; its budget is what the device ran. Excluded windows
/// still feed the cost fit.
pub(super) fn ring_admits_window(charge: &GrantCharge) -> bool {
    charge.mb > 0 && !charge.user_bound && charge.pressure == mps::MemoryPressure::Normal
}

/// Keep the largest observed cost per size. A cheaper input shouldn't
/// erase a peak, but revisiting that size still refreshes its place in the ring.
/// Return whether this added or raised a positive measurement.
pub(in crate::inferio) fn push_fit_sample(
    ring: &mut VecDeque<FitSample>,
    mut sample: FitSample,
) -> bool {
    let previous = ring
        .iter()
        .position(|held| held.units == sample.units)
        .and_then(|pos| ring.remove(pos))
        .map_or(0, |held| held.delta_mb);
    sample.delta_mb = sample.delta_mb.max(previous);
    ring.push_back(sample);
    while ring.len() > FIT_RING {
        ring.pop_front();
    }
    sample.delta_mb > previous
}

/// Price each additional unit after the observed batch. The first
/// batch can account for at most its retained bytes, and at most its own
/// units at the new price. Only observations larger than it qualify.
fn ram_growth(sample: FitSample, first_units: u64, first_kept_mb: u64) -> f64 {
    let delta = sample.delta_mb as f64;
    ((delta + first_kept_mb as f64) / sample.units as f64)
        .min(delta / (sample.units - first_units) as f64)
}

/// Retain an expensive batch until a full ring's worth of clean, cheaper
/// measurements contradict it. A peak can itself prevent another batch
/// of that size fitting. A smaller batch counts only if even extending
/// its whole growth to the old size would be cheaper. Never invent a
/// replacement sample for a size that could not be reached.
fn record_ram_peak(cal: &mut ModelCalibration, sample: FitSample, age: bool) -> bool {
    if sample.units <= cal.ram_first_units || sample.delta_mb == 0 {
        return false;
    }
    let mut changed = false;
    if age {
        let rate = ram_growth(sample, cal.ram_first_units, cal.ram_startup_mb);
        cal.ram_samples.retain_mut(|held| {
            if held.units < sample.units {
                return true;
            }
            let more = (held.units - sample.units) as f64;
            let projected = sample.delta_mb as f64 + more * rate;
            if projected.ceil() >= held.delta_mb as f64 {
                cal.ram_cheaper.remove(&held.units);
                return true;
            }
            let cheaper = cal.ram_cheaper.entry(held.units).or_default();
            cheaper.count += 1;
            if held.units == sample.units {
                cheaper.at_size_mb = cheaper.at_size_mb.max(sample.delta_mb);
            }
            if cheaper.count < FIT_RING {
                return true;
            }
            changed = true;
            cal.retired_ram_peaks.push_back(*held);
            if cal.retired_ram_peaks.len() > FIT_RING {
                cal.retired_ram_peaks.pop_front();
            }
            held.delta_mb = cheaper.at_size_mb;
            cal.ram_cheaper.remove(&held.units);
            held.delta_mb > 0
        });
    }
    let oldest = cal.ram_samples.front().map(|sample| sample.units);
    changed |= push_fit_sample(&mut cal.ram_samples, sample);
    if let Some(size) = oldest
        && !cal.ram_samples.iter().any(|sample| sample.units == size)
    {
        cal.ram_cheaper.remove(&size);
    }
    changed
}

/// Host RAM measured above the first batch's retained startup. That batch
/// may have kept its own inputs as well. A later batch cannot show the
/// whole cost until it exceeds the first batch's size.
///
/// Keep the Theil–Sen fixed part and the highest price above it near the
/// largest batch (within [`RATCHET_FACTOR`]). For extrapolation also price
/// the entire growth at the largest size, allowing for first-batch reuse.
/// Fitting a positive slope takes two sizes. Until then an item cap limits
/// how many new inputs the provisional price can admit.
pub(super) fn ram_cost(
    samples: &[FitSample],
    first_units: u64,
    first_kept_mb: u64,
) -> Option<RamCost> {
    let mut samples: Vec<FitSample> = samples
        .iter()
        .copied()
        .filter(|sample| sample.units > first_units)
        .collect();
    samples.sort_unstable_by_key(|sample| sample.units);
    let largest = *samples.last()?;
    let fit = theil_sen(&samples);
    let fixed_mb = fit.map_or(0.0, |fit| fit.intercept_mb.max(0.0));
    let mb_per_unit = samples
        .iter()
        .filter(|sample| sample.units.saturating_mul(RATCHET_FACTOR) >= largest.units)
        .map(|sample| {
            if fit.is_some() {
                (sample.delta_mb as f64 - fixed_mb) / sample.units as f64
            } else {
                ram_growth(*sample, first_units, first_kept_mb)
            }
        })
        .fold(fit.map_or(0.0, |fit| fit.slope_mb_per_unit), f64::max);
    if mb_per_unit <= 0.0 {
        return None;
    }
    let mut maximum = 0;
    samples.retain(|sample| {
        let higher = sample.delta_mb > maximum;
        maximum = maximum.max(sample.delta_mb);
        higher
    });
    Some(RamCost {
        fixed_mb,
        mb_per_unit,
        startup_mb: 0,
        lower_bound: samples.into(),
        slope_mb_per_unit: fit.map_or(0.0, |fit| fit.slope_mb_per_unit),
        growth_mb_per_unit: ram_growth(largest, first_units, first_kept_mb),
        largest_mb: largest.delta_mb,
        fitted: fit.is_some(),
        measured_units: largest.units,
    })
}

/// The clamp reason for a non-memory kernel limit; it feeds the per-(model,
/// GPU) [`ShapeCeiling`]. Any other reason is treated like the memory clamp.
pub(super) const CLAMP_REASON_INDEX_LIMIT: &str = "index_limit";

/// Whether this measurement was cut by a clamp naming `reason`. A clamp with
/// no reason is the memory clamp and matches no named reason.
fn clamp_reason_is(measurement: &BatchMeasurement, reason: &str) -> bool {
    measurement
        .clamped
        .as_ref()
        .and_then(|clamp| clamp.reason.as_deref())
        .is_some_and(|named| named == reason)
}

/// How many measurements the telemetry ring dropped before the ledger read
/// them: 0 when the retained history is continuous with the watermark.
pub(super) fn watermark_gap(oldest_retained: Option<u64>, watermark: u64) -> u64 {
    oldest_retained
        .unwrap_or(0)
        .saturating_sub(watermark)
        .saturating_sub(1)
}

/// What one settle did to a (model, GPU)'s [`ShapeCeiling`]; logged at INFO
/// once per change, never per window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ShapeCeilingEvent {
    inference_id: String,
    gpu: String,
    /// `set`, `lowered` or `cleared`.
    action: &'static str,
    /// The ceiling now in force; `None` on `cleared`.
    units: Option<u64>,
    /// The ceiling that stood before this change; `None` on `set`.
    previous_units: Option<u64>,
    /// One of the `CEILING_CAUSE_*` constants.
    cause: &'static str,
    canvas_pixels: Option<u32>,
    max_tokens: Option<u32>,
    epoch: u32,
    /// Age of the ceiling being replaced, in seconds. `None` on `set`.
    previous_age_secs: Option<u64>,
}

impl ShapeCeilingEvent {
    pub(super) fn emit(self) {
        tracing::info!(
            model = %self.inference_id,
            gpu = %self.gpu,
            action = self.action,
            shape_ceiling_units = self.units.map_or(-1i64, |units| units as i64),
            previous_units = self.previous_units.map_or(-1i64, |units| units as i64),
            cause = self.cause,
            canvas_pixels = self.canvas_pixels.map_or(-1i64, i64::from),
            max_tokens = self.max_tokens.map_or(-1i64, i64::from),
            epoch = self.epoch,
            previous_age_secs = self.previous_age_secs.map_or(-1i64, |secs| secs as i64),
            "this model's own kernels named a batch size they cannot execute \
             at this corpus's shapes; the unit budget will not widen past it \
             and no larger size is tried beyond it. A shape ceiling is not a \
             memory condition and never deflates anything — it is runtime-only \
             state, re-learned after a restart and dropped the moment the \
             canvas, the cost epoch or the corpus moves"
        );
    }
}

/// The `cause` of a [`ShapeCeilingEvent`]: the worker reported the clamp.
pub(super) const CEILING_CAUSE_REPORTED: &str = "index_limit_clamp";
/// The replica's canvas, token window or cost epoch changed since the ceiling
/// was observed.
pub(super) const CEILING_CAUSE_PROFILE: &str = "canvas_or_epoch_changed";
/// A batch larger than the ceiling ran without the impl cutting it.
pub(super) const CEILING_CAUSE_RAN_WIDER: &str = "ran_wider_uncut";

/// Fold this window's `index_limit` evidence into a (model, GPU)'s shape
/// ceiling, returning what changed. Rules, in order: clear on a canvas, token
/// window or epoch change; clear when a larger batch ran uncut; record or
/// lower on a clamp; never raise in place. See docs/batch-calibration-design.md,
/// "Shape ceiling: the third brake".
pub(super) fn update_shape_ceiling(
    cal: &mut ModelCalibration,
    canvas_pixels: Option<u32>,
    max_tokens: Option<u32>,
    epoch: u32,
    reported: Option<u64>,
    ran_wider_uncut: u64,
    now: Instant,
) -> Option<ShapeCeilingChange> {
    // `(cause, previous units, previous age in seconds)` of a cleared ceiling.
    let cleared = match &cal.shape_ceiling {
        Some(current)
            if current.canvas_pixels != canvas_pixels
                || current.max_tokens != max_tokens
                || current.epoch != epoch =>
        {
            Some((
                CEILING_CAUSE_PROFILE,
                current.units,
                now.saturating_duration_since(current.observed_at).as_secs(),
            ))
        }
        Some(current) if ran_wider_uncut > current.units => Some((
            CEILING_CAUSE_RAN_WIDER,
            current.units,
            now.saturating_duration_since(current.observed_at).as_secs(),
        )),
        _ => None,
    };
    if cleared.is_some() {
        cal.shape_ceiling = None;
    }
    let reported = reported.filter(|units| *units > 0);
    let standing = cal.shape_ceiling;
    match (reported, standing) {
        // A clamp with nothing standing is a `set`; one below the standing
        // ceiling is a `lowered`.
        (Some(units), current) if current.is_none_or(|standing| units < standing.units) => {
            cal.shape_ceiling = Some(ShapeCeiling {
                units,
                canvas_pixels,
                max_tokens,
                epoch,
                observed_at: now,
            });
            let displaced = current
                .map(|standing| {
                    (
                        standing.units,
                        now.saturating_duration_since(standing.observed_at)
                            .as_secs(),
                    )
                })
                .or_else(|| cleared.map(|(_, units, age)| (units, age)));
            Some(ShapeCeilingChange {
                action: if current.is_some() { "lowered" } else { "set" },
                cause: CEILING_CAUSE_REPORTED,
                units: Some(units),
                previous_units: displaced.map(|(units, _)| units),
                previous_age_secs: displaced.map(|(_, age)| age),
            })
        }
        // A clamp at or above the standing ceiling changes nothing.
        (Some(_), _) => None,
        (None, _) => cleared.map(|(cause, units, age)| ShapeCeilingChange {
            action: "cleared",
            cause,
            units: None,
            previous_units: Some(units),
            previous_age_secs: Some(age),
        }),
    }
}

impl VramLedger {
    /// Drain this worker's new telemetry into the ledger by watermark.
    /// `grant` identifies the settling window. It gates the throughput ring,
    /// `max_units_measured_here` and the contention tag (no window counts as
    /// busy). The cost fit and the anchor take every clean priced batch.
    pub(super) fn ingest_locked(
        state: &mut LedgerState,
        worker: WorkerId,
        grant: Option<(u64, GrantCharge)>,
        window_failed: bool,
    ) -> Ingested {
        let window = grant.map(|(_, charge)| charge);
        let Some(entry) = state.workers.get(&worker) else {
            return Ingested::default();
        };
        let watermark = entry.fit_watermark;
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let gpu = entry.gpu.clone();
        let telemetry = Arc::clone(&entry.telemetry);
        let base_recorded = entry.base_recorded;
        let mut reserved_at_load = entry.reserved_at_load_mb;
        let mut allocated_at_load = entry.allocated_at_load_mb;
        let mut ram_at_load = entry.ram_at_load_mb;
        let mut ram_started = entry.ram_started;
        let known_startup = cal_locked(state, entry).map_or(0, |cal| cal.ram_startup_mb);
        // What the replica's first batch kept: start-up memory.
        let mut startup_mb: Option<u64> = None;
        let mut first_units = 0u64;
        // A live probe can land in the middle of this very batch.
        // Only a completed batch can supply a prior RSS for the fit.
        let mut ram_before = entry.ram_mb.or(ram_at_load).unwrap_or(0);
        let mut ram_base = entry.ram_base_mb;

        let (load, memory, samples, oldest_retained) = {
            let telemetry = match telemetry.lock() {
                Ok(telemetry) => telemetry,
                Err(poisoned) => poisoned.into_inner(),
            };
            let samples: Vec<_> = telemetry
                .measurements()
                .filter(|sample| sample.seq > watermark)
                .cloned()
                .collect();
            let oldest = telemetry.measurements().next().map(|sample| sample.seq);
            (
                telemetry.load.as_ref().map(|stamped| stamped.value.clone()),
                telemetry.memory.clone(),
                samples,
                oldest,
            )
        };
        // An oldest retained sequence past the watermark means the ring
        // evicted measurements before this read.
        let gap = watermark_gap(oldest_retained, watermark);
        if gap > 0 {
            tracing::warn!(
                model = %key.0,
                gpu = %gpu,
                gap,
                watermark,
                ring = super::worker::WorkerTelemetry::RING,
                "batch measurements were evicted from this replica's telemetry \
                 ring before the ledger read them; the cost fit is missing that \
                 many samples"
            );
        }

        // A base that arrives after registration is recorded once.
        if !base_recorded && let Some(base) = load.as_ref().and_then(|report| report.base_mb) {
            if let Some(entry) = state.workers.get_mut(&worker) {
                entry.base_mb = Some(base);
                entry.base_recorded = true;
            }
            state.remembered_bases.insert(key.clone(), Some(base));
        }
        if reserved_at_load.is_none() {
            reserved_at_load = load
                .as_ref()
                .and_then(|report| pool_at_load_mb(&gpu, report));
            if let Some(entry) = state.workers.get_mut(&worker) {
                entry.reserved_at_load_mb = reserved_at_load;
            }
        }
        if allocated_at_load.is_none() {
            allocated_at_load = load.as_ref().and_then(|report| report.allocated_at_load_mb);
            if let Some(entry) = state.workers.get_mut(&worker) {
                entry.allocated_at_load_mb = allocated_at_load;
            }
        }

        // The response's GPU total also validates the per-batch free readings.
        let reported_total_mb = memory.as_ref().and_then(|stamped| stamped.value.total_mb);
        let model = state
            .workers
            .get(&worker)
            .map(|entry| entry.inference_id.clone());
        // The canvas, token window and epoch this replica's clamps are
        // measured in, fixed for its life. A forgotten replica sets no ceiling.
        let profile = state
            .workers
            .get(&worker)
            .map(|entry| (entry.canvas_pixels, entry.max_tokens, entry.epoch));

        let mut negative = false;
        let mut saw_oom = false;
        let mut host_oom_items: Option<u64> = None;
        let private_gpu = state
            .gpus
            .get(&gpu)
            .is_some_and(|device| device.unified_ram_mb.is_none());
        let mut saw_collapse = false;
        let mut saw_spill = false;
        let mut new_watermark = watermark;
        let mut fit_samples: Vec<FitSample> = Vec::new();
        let mut ram_samples: Vec<FitSample> = Vec::new();
        let mut ram_after: Option<(u64, Instant)> = None;
        let mut margin_samples: Vec<(u64, f64)> = Vec::new();
        let mut throughput: Vec<ThroughputSample> = Vec::new();
        let mut anchor = 0u64;
        // "Ran at its budget", for the gain rule and the throughput ring:
        // [`FULL_BATCH_RATIO`] of the admitted (post-squeeze) unit budget, or
        // a batch the next item would have pushed past it.
        let budget_floor = window
            .map(|charge| ((charge.unit_budget as f64 * FULL_BATCH_RATIO).ceil() as u64).max(1));
        let full_batch =
            budget_floor.filter(|_| window.is_some_and(|charge| ring_admits_window(&charge)));
        // A clean priced batch of this window ran at its budget.
        let mut ran_full = false;
        // A window the queue sized did not run at its budget; its batches
        // still feed the throughput ring.
        let queue_bound = window.is_none_or(|charge| charge.queue_bound);
        // A window the byte wall closed still counts toward
        // `max_units_measured_here`, but is no window at its budget.
        let byte_bound = window.is_some_and(|charge| charge.byte_bound);
        // A window host RAM sized counts toward neither; nor does one run
        // under memory pressure, which also feeds no throughput sample.
        let ram_bound = window.is_some_and(|charge| charge.ram_bound);
        let pressure = window.is_some_and(|charge| charge.pressure != mps::MemoryPressure::Normal);
        let paging = window.is_some_and(|charge| charge.pressure.paging());
        let item_capped = window.is_some_and(|charge| charge.item_cap.is_some());
        let mut filled_cap = false;
        // Contention tag for the throughput samples and the collapse verdict. No
        // window counts as contended.
        let occupants = window
            .map(|charge| charge.peak_occupants)
            .unwrap_or(u32::MAX);
        let sole_occupancy = occupants == 0;
        // The replica's first settled window is warm-up.
        let settled_windows = state
            .workers
            .get(&worker)
            .map_or(0, |entry| entry.settled_windows);
        let warmup_window = settled_windows == 0;
        // Batches run before this window, for [`KNEE_WARMUP_BATCHES`].
        let mut ran_batches = state
            .workers
            .get(&worker)
            .map_or(0, |entry| entry.ran_batches);
        let mut suppressed_collapses = 0usize;
        let mut pressure_collapses = 0usize;
        // `(free at failure, granted envelope)` per contradicted OOM.
        let mut contradicted_ooms: Vec<(u64, u64)> = Vec::new();
        // Trusted OOMs, for the negative's log line: the first and the count.
        let mut trusted_oom: Option<OomEvidence> = None;
        let mut trusted_ooms = 0usize;
        // Every clamp reason this window reported, for the settle line.
        let mut clamps: Vec<Option<String>> = Vec::new();
        // Shape-ceiling evidence: the smallest `index_limit` `to_units`, and
        // the largest batch that ran uncut.
        let mut index_limit_to: Option<u64> = None;
        let mut ran_wider_uncut = 0u64;
        // Whether a batch grew the pool, and the largest pool a batch left;
        // `None` while none had pool figures.
        let mut window_grew_pool: Option<bool> = None;
        let mut window_pool: Option<u64> = None;
        // Summed over the window, `None` while no batch reported the counter.
        let mut alloc_retries: Option<u64> = None;
        // `(MiB the pool grew back, that batch's wall time)` after a release
        // the host asked for.
        let mut regrow: Option<(u64, Option<f64>)> = None;
        // Collapse verdicts dropped: batch cut by the shape ceiling, or not
        // corroborated by its memory figures.
        let mut clipped_collapses = 0usize;
        let mut uncorroborated_collapses = 0usize;
        // The window's time from grant to settle over the time its batches
        // ran, at least 1: each batch is charged its share of the rest.
        let batch_ms: f64 = samples
            .iter()
            .filter_map(|sample| sample.measurement.duration_ms)
            .sum();
        let wall_ratio = window
            .map(|charge| {
                let wall_ms = charge.granted_at.elapsed().as_secs_f64() * 1000.0;
                #[cfg(test)]
                let wall_ms = if state.batch_time_only {
                    batch_ms
                } else {
                    wall_ms
                };
                wall_ms / batch_ms
            })
            .filter(|ratio| ratio.is_finite())
            .map_or(1.0, |ratio| ratio.max(1.0));
        for sample in samples {
            new_watermark = new_watermark.max(sample.seq);
            let measurement = &sample.measurement;
            if gpu == cpu::DEVICE_KEY
                && let Some(entry) = state.workers.get_mut(&worker)
            {
                // A failed or unmeasured batch cannot establish reuse.
                entry.cpu_burst = None;
            }
            if let Some(retries) = measurement.alloc_retries {
                alloc_retries = Some(alloc_retries.unwrap_or(0).saturating_add(retries));
            }
            // A reactive shrink's re-grow is not counted.
            if let Some(mb) = measurement.regrow_mb
                && measurement.regrow_after.as_deref() == Some(HOST_ASKED_RELEASE)
            {
                regrow = Some((mb, measurement.duration_ms));
            }
            // Per-batch free reading, taken before the batch. Recorded before
            // the negative check: an OOM window needs the freshest reading.
            if let (Some(free), Some(source)) =
                (measurement.free_mb, measurement.free_source.clone())
            {
                Self::record_free_locked(
                    state,
                    &gpu,
                    free,
                    source,
                    sample.captured_at,
                    reported_total_mb,
                    model.as_deref(),
                    // The RAM domain the reading was clipped from, if stated.
                    RamBasis::of_batch(measurement),
                    GttBasis::pair(measurement.gtt_free_mb, measurement.ram_available_mb),
                );
            }
            // This replica's pool as the batch left it, never its peak: a peak
            // never falls back, so `external` would decay under a real hog.
            // On the CPU device that is the resident set after the batch.
            let pool = if gpu == cpu::DEVICE_KEY {
                measurement.rss_after_mb
            } else {
                measurement
                    .reserved_after_mb
                    .or(measurement.peak_reserved_mb)
            };
            if let Some(pool) = pool
                && let Some(entry) = state.workers.get_mut(&worker)
                && entry
                    .reserved_seen_at
                    .is_none_or(|at| sample.captured_at > at)
            {
                entry.reserved_mb = Some(pool);
                entry.reserved_seen_at = Some(sample.captured_at);
            }
            // A worker can release buffers between batches. Its previous
            // final RSS can then be above the entire new peak. Only a
            // reading from *before* this batch can lower its own baseline.
            let previous_after = ram_before;
            if let Some(before) = measurement.rss_before_mb.filter(|_| ram_at_load.is_some()) {
                ram_before = before;
                ram_base = ram_base.map(|base| base.min(before));
            }
            let (batch_ram_before, batch_ram_base) = (ram_before, ram_base);
            let mut first_batch = false;
            if let Some(rss) = measurement.rss_after_mb.filter(|_| ram_at_load.is_some()) {
                ram_after = Some((rss, sample.captured_at));
                // What the first batch after load keeps is start-up (libraries,
                // kernels, allocator set-up): it joins the load level and
                // gives no sample. Once the cost is known, only up to the
                // start-up measured before counts as such.
                if !ram_started {
                    ram_started = true;
                    first_batch = true;
                    let kept = rss.saturating_sub(ram_before);
                    let startup = if item_capped {
                        startup_mb = Some(kept);
                        first_units = measurement.units.unwrap_or(0);
                        kept
                    } else {
                        kept.min(known_startup)
                    };
                    let level = ram_before + startup;
                    ram_at_load = ram_at_load.map(|at_load| at_load.max(level));
                    ram_base = Some(level);
                }
                // A single dip can rebound in the very next batch.
                // Lower the charge only for a release that persisted
                // between two completed batches and through the second.
                // Keep using the actual RSS for pricing each sample.
                if !first_batch && !window_failed && !measurement.oom {
                    let confirmed = previous_after.max(ram_before).max(rss);
                    ram_at_load = ram_at_load.map(|level| level.min(confirmed));
                }
                ram_before = rss;
                ram_base = ram_base.map(|base| base.min(rss));
            }
            // A collapse verdict counts only from a window with the GPU to
            // itself and a batch the shape ceiling did not cut. A suppressed
            // or uncorroborated collapse drops the sample without deflating.
            let clipped = clamp_reason_is(measurement, CLAMP_REASON_INDEX_LIMIT);
            // Before the negative branch: the clamp states what executed.
            if clipped && let Some(clamp) = &measurement.clamped {
                let to_units = clamp.to_units;
                if to_units > 0 {
                    index_limit_to =
                        Some(index_limit_to.map_or(to_units, |seen: u64| seen.min(to_units)));
                }
            }
            let collapse_suppressed =
                measurement.throughput_collapse && (!sole_occupancy || clipped || pressure);
            if collapse_suppressed {
                if clipped {
                    clipped_collapses += 1;
                } else if pressure {
                    pressure_collapses += 1;
                } else {
                    suppressed_collapses += 1;
                }
            }
            // Corroboration: the pool grew past the free reading taken before
            // the batch ([`pool_grew_past_free`]).
            let uncorroborated = measurement.throughput_collapse
                && !collapse_suppressed
                && !pool_grew_past_free(measurement, Self::free_before_locked(state, &gpu));
            if uncorroborated {
                uncorroborated_collapses += 1;
            }
            let collapse =
                measurement.throughput_collapse && !collapse_suppressed && !uncorroborated;
            // A message-only OOM the free reading contradicts is not a
            // negative ([`oom_verdict`]).
            let host_failure = private_gpu
                && measurement.oom
                && measurement
                    .oom_class
                    .as_ref()
                    .is_some_and(|class| class.host_ram);
            if host_failure {
                let items = measurement.items.unwrap_or(0);
                host_oom_items = Some(host_oom_items.map_or(items, |prior| prior.min(items)));
                // A failed batch has no usable cost. Independent spill or
                // collapse evidence still counts against the GPU.
                if !collapse && !measurement.spilled {
                    continue;
                }
            }
            let oom = !host_failure
                && match oom_verdict(measurement, window.as_ref()) {
                    OomVerdict::None => false,
                    OomVerdict::Trusted(trust) => {
                        trusted_ooms += 1;
                        trusted_oom.get_or_insert_with(|| oom_evidence(measurement, trust));
                        true
                    }
                    OomVerdict::Contradicted { free_mb, grant_mb } => {
                        contradicted_ooms.push((free_mb, grant_mb));
                        false
                    }
                };
            if oom || collapse || measurement.spilled {
                // A negative (trusted OOM, corroborated collapse or spill)
                // deflates and is discarded: its peak under-states the cost,
                // and the anchor must not advance on a failing size.
                negative = true;
                saw_oom |= oom;
                saw_collapse |= collapse;
                saw_spill |= measurement.spilled;
                continue;
            }
            // Pool growth compares the post-batch pool (the peak only from an
            // older worker) with the pool before; `None` when either is absent,
            // which is not "warm". On every platform, CUDA included: a mid-batch
            // peak would mark every MPS batch, and every CUDA batch that
            // retried an allocation, as pool-growing. See
            // docs/batch-calibration-design.md, "Batch size: what counts as
            // a measurement".
            let pool_after = measurement
                .reserved_after_mb
                .or(measurement.peak_reserved_mb);
            let grew_pool = match (pool_after, measurement.reserved_before_mb) {
                (Some(after), Some(before)) => Some(after > before),
                _ => None,
            };
            let full = budget_floor.is_some_and(|floor| {
                measurement.units.is_some_and(|units| units >= floor)
                    || measurement.next_over_budget
            });
            // While paging, a batch whose collapse the pressure suppressed
            // still ran: its pool growth and its size count for the
            // [`PressureCap`].
            if measurement.throughput_collapse && paging {
                window_grew_pool = window_grew_pool.max(grew_pool);
                window_pool = window_pool.max(pool_after);
                ran_full |= full;
            }
            if collapse_suppressed || uncorroborated {
                continue;
            }
            let units = measurement.units.filter(|units| *units > 0);
            // The batch's envelope in host RAM, over the baseline. A batch
            // that peaked no higher than the resident set before it ran in
            // memory kept from an earlier one: its own cost is unknown.
            if let (Some(units), Some(peak), Some(base)) =
                (units, measurement.peak_rss_mb, batch_ram_base)
                && peak > batch_ram_before
                && !first_batch
            {
                ram_samples.push(FitSample {
                    units,
                    delta_mb: peak.saturating_sub(base),
                });
            }
            if item_capped {
                filled_cap |= window
                    .and_then(|charge| charge.item_cap)
                    .is_some_and(|cap| measurement.items.unwrap_or(0) >= u64::from(cap));
            }
            // A memory-clamped batch still counts as uncut.
            if !clipped {
                ran_wider_uncut = ran_wider_uncut.max(units.unwrap_or(0));
            }
            let high_water = grew_pool == Some(true);
            window_grew_pool = window_grew_pool.max(grew_pool);
            window_pool = window_pool.max(pool_after);
            // Every batch that ran counts toward the warm-up, except negatives
            // and dropped collapses (skipped above).
            ran_batches = ran_batches.saturating_add(1);
            // Throughput samples (units/sec) exclude negatives, unpriced
            // batches, batches below the full-batch floor, and clamped
            // batches. All still feed the fit.
            if let Some(clamp) = &measurement.clamped {
                clamps.push(clamp.reason.clone());
            }
            if measurement.clamped.is_none()
                && let (Some(units), Some(duration_ms), Some(full_batch)) =
                    (units, measurement.duration_ms, full_batch)
                && duration_ms > 0.0
                && (units >= full_batch || measurement.next_over_budget)
            {
                // A batch the next item would have pushed past the budget is,
                // for the gain rule's sizes, a batch of that budget: with
                // coarse items nothing nearer it can run, and `is_size`
                // needs FULL_BATCH_RATIO of a size. Only one over half the
                // budget counts so: a smaller one stays at its own size.
                // The rate keeps the units that ran.
                let at_budget = measurement.next_over_budget
                    && window.is_some_and(|charge| units.saturating_mul(2) > charge.unit_budget);
                throughput.push(ThroughputSample {
                    units: if at_budget {
                        units.max(full_batch)
                    } else {
                        units
                    },
                    units_per_sec: units as f64 * 1000.0 / (duration_ms * wall_ratio),
                    window: None,
                    occupants,
                    grew_pool,
                    warmup: warmup_window || ran_batches <= KNEE_WARMUP_BATCHES,
                });
            }
            // Every clean priced batch is a fit sample of the envelope
            // `peak_allocated − allocated_at_load`, which is what a grant reserves.
            if let (Some(units), Some(peak), Some(at_load)) =
                (units, measurement.peak_allocated_mb, allocated_at_load)
            {
                let delta_mb = peak.saturating_sub(at_load);
                // A flat sampler reading is not evidence that the whole
                // pool was live. A measured transient above the baseline is.
                if gpu != cpu::DEVICE_KEY
                    && let Some(before) = measurement.allocated_before_mb
                    && peak > before
                    && let Some(entry) = state.workers.get_mut(&worker)
                {
                    entry.live_device_growth_mb = before.saturating_sub(at_load);
                }
                if gpu == cpu::DEVICE_KEY
                    && let (Some(before), Some(after)) =
                        (measurement.allocated_before_mb, measurement.rss_after_mb)
                    && peak > before.max(after)
                    && units > 0
                    && let Some(entry) = state.workers.get_mut(&worker)
                {
                    entry.cpu_burst = Some(CpuBurst {
                        resident_mb: after,
                        per_unit_mb: (peak - before.max(after)) as f64 / units as f64,
                        already_resident: after <= before,
                    });
                }
                // Metal samples live allocations. A fast batch can finish
                // between ticks even when it grew the driver pool.
                if delta_mb > 0 || !state.metal_allocator || gpu == cpu::DEVICE_KEY {
                    fit_samples.push(FitSample { units, delta_mb });
                }
                anchor = anchor.max(units);
                ran_full |= full;
            }
            // Pool-over-allocated ratio, only where the pool grew and the delta
            // reaches [`POOL_MARGIN_MIN_DELTA_MB`].
            if high_water
                && let (
                    Some(units),
                    Some(peak_reserved),
                    Some(reserved_base),
                    Some(peak_allocated),
                    Some(allocated_base),
                ) = (
                    units,
                    measurement.peak_reserved_mb,
                    reserved_at_load,
                    measurement.peak_allocated_mb,
                    allocated_at_load,
                )
            {
                let allocated = peak_allocated.saturating_sub(allocated_base);
                if allocated >= POOL_MARGIN_MIN_DELTA_MB {
                    // A release can return inactive blocks the load left
                    // behind. Their regrowth is part of this batch's cost.
                    // Never move the baseline up to include a warm pool.
                    let baseline = if gpu == cpu::DEVICE_KEY {
                        reserved_base
                    } else {
                        measurement
                            .reserved_before_mb
                            .map_or(reserved_base, |before| before.min(reserved_base))
                    };
                    let reserved = peak_reserved.saturating_sub(baseline);
                    margin_samples.push((units, reserved as f64 / allocated as f64));
                }
            }
        }
        // One shift for the window, so batches stamped alike cannot skip one.
        if let Some((rss, at)) = ram_after
            && let Some(entry) = state.workers.get_mut(&worker)
        {
            let before = entry.ram_resident_mb();
            entry.ram_mb = Some(rss);
            entry.ram_base_mb = ram_base;
            entry.ram_at_load_mb = ram_at_load;
            entry.ram_started = ram_started;
            if at >= entry.ram_seen_at {
                entry.ram_live_mb = None;
                entry.ram_seen_at = at;
                Self::shift_free_locked(state, cpu::DEVICE_KEY, before, rss, at);
            }
        }
        // The response-level reading last: it is taken after the final batch.
        if let Some(stamped) = memory {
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
                    model.as_deref(),
                    RamBasis::of(&stamped.value),
                    GttBasis::pair(stamped.value.gtt_free_mb, stamped.value.ram_available_mb),
                );
            }
        }
        if let Some((free_mb, grant_mb)) = contradicted_ooms.first().copied() {
            tracing::warn!(
                model = %key.0,
                gpu = %gpu,
                contradicted = contradicted_ooms.len(),
                free_mb_at_failure = free_mb,
                grant_mb,
                "not deflating on this window's out-of-memory report: the \
                 worker classified it from the failure's *wording* alone, and \
                 its own live reading at that instant had at least the whole \
                 envelope this window was priced at still free. A batch this \
                 size was not what the GPU ran out of, so halving the budget \
                 would cost throughput and fix nothing"
            );
        }
        if suppressed_collapses > 0 {
            tracing::debug!(
                model = %key.0,
                gpu = %gpu,
                suppressed_collapses,
                occupants,
                "ignored this window's throughput-collapse flags: another \
                 replica held a window on the same GPU while it ran, so the \
                 rate drop the worker compared against has a neighbour to \
                 explain it and is not evidence about the batch size"
            );
        }
        if pressure_collapses > 0 {
            tracing::debug!(
                model = %key.0,
                gpu = %gpu,
                pressure_collapses,
                "ignored this window's throughput-collapse flags: macOS reported \
                 memory pressure while it ran, so the rate drop is not evidence \
                 about the batch size"
            );
        }
        if uncorroborated_collapses > 0 {
            tracing::debug!(
                model = %key.0,
                gpu = %gpu,
                uncorroborated_collapses,
                "ignored this window's throughput-collapse flags: the pool grew \
                 by less than the device had free, so no batch this window ran \
                 spilled to host memory and the rate drop is the impl's own \
                 decode cost. Discarded rather than counted clean"
            );
        }
        if clipped_collapses > 0 {
            tracing::debug!(
                model = %key.0,
                gpu = %gpu,
                clipped_collapses,
                "ignored this window's throughput-collapse flags: the impl's \
                 own shape ceiling cut these batches (clamped.reason = \
                 index_limit), so the rate the worker compared against was \
                 taken over a fraction of the work and the drop is arithmetic \
                 rather than a spill. A shape ceiling carries no out-of-memory \
                 and never deflates anything"
            );
        }
        if let Some(entry) = state.workers.get_mut(&worker) {
            entry.fit_watermark = new_watermark;
            entry.settled_windows = entry.settled_windows.saturating_add(1);
            entry.ran_batches = ran_batches;
            // Reaching the seed says nothing about the cost. The next
            // grant still needs an item cap until there is a measured
            // price, even when the previous inputs used no extra RAM.
            if filled_cap {
                entry.item_cap = entry.item_cap.map(|cap| cap.saturating_mul(2));
            }
            // A RAM-bound batch can show that a larger batch fits in
            // retained memory without setting a GPU throughput anchor.
            if ram_started && !window_failed && !negative && host_oom_items.is_none() {
                entry.ram_ran_units = entry.ram_ran_units.max(ran_wider_uncut);
            }
            // A window reporting zero retries is kept: the starvation trigger
            // tells it apart from no report.
            if let Some(retries) = alloc_retries {
                entry.alloc_retries_last_window = Some(retries);
                entry.alloc_retries_total = Some(
                    entry
                        .alloc_retries_total
                        .unwrap_or(0)
                        .saturating_add(retries),
                );
            }
            if let Some((mb, batch_ms)) = regrow {
                entry.last_regrow_mb = Some(mb);
                entry.last_regrow_batch_ms = batch_ms;
            }
        }
        let fit_sample_count = fit_samples.len();
        let throughput_samples = throughput.len();
        let ceiling_identity = key.clone();
        let cal = state.calibration.entry(key).or_default();
        // The shape ceiling first.
        let shape_ceiling = profile.and_then(|(canvas_pixels, max_tokens, epoch)| {
            update_shape_ceiling(
                cal,
                canvas_pixels,
                max_tokens,
                epoch,
                index_limit_to,
                ran_wider_uncut,
                Instant::now(),
            )
            .map(|change| ShapeCeilingEvent {
                inference_id: ceiling_identity.0.clone(),
                gpu: ceiling_identity.1.clone(),
                action: change.action,
                units: change.units,
                previous_units: change.previous_units,
                cause: change.cause,
                canvas_pixels,
                max_tokens,
                epoch,
                previous_age_secs: change.previous_age_secs,
            })
        });
        // A stale local intercept can leave a new process unable to
        // measure a second size. The high-water ring can never correct
        // itself then. Relearn only on a device-priced floor, before any
        // wider measurement here, when repeated positive measurements
        // contradict the entire stored ring by at least fourfold.
        if gpu != cpu::DEVICE_KEY
            && !pressure
            && !negative
            && !window_failed
            && !saw_oom
            && host_oom_items.is_none()
            && !item_capped
            && !ram_bound
            && !queue_bound
            && window.is_some_and(|grant| {
                grant.unit_budget == 1 && grant.room_bound && grant.squeezed && grant.room > 0
            })
            && !cal.anchor_measured_here
            && cal.max_units_measured_here <= 1
            && cal.persisted.is_some()
            && cal.fit_is_local
            && cal.samples.len() >= MIN_FIT_SAMPLES
            && fit_samples.len() >= 2
            && fit_samples
                .iter()
                .all(|sample| sample.units == 1 && sample.delta_mb > 0)
            && let Some(peak) = fit_samples.iter().map(|sample| sample.delta_mb).max()
            && cal
                .fit
                .is_some_and(|fit| fit.intercept_mb > 4.0 * peak as f64)
            && cal
                .samples
                .iter()
                .all(|sample| sample.delta_mb > peak.saturating_mul(4))
        {
            cal.samples.clear();
            cal.fit = None;
            cal.fit_is_local = false;
            cal.local_samples = 0;
            // The ordinary ratchet now limits growth to 1 -> 2 -> 4.
            cal.max_units_measured = 1;
            tracing::debug!(
                model = %ceiling_identity.0,
                gpu = %ceiling_identity.1,
                "relearning a stored fixed price contradicted at the one-unit floor"
            );
        }
        // A one-off startup allocation can pin the very first size forever.
        // Only reprice it on the next clean window, with repeated same-size
        // evidence, a retained pool covering the peak and no existing fit.
        let first_here = warmup_window && cal.samples.is_empty() && !fit_samples.is_empty();
        if cal.startup_worker == Some(worker)
            && settled_windows == 1
            && !window_failed
            && !negative
            && host_oom_items.is_none()
            && cal.fit.is_none()
            && cal.samples.len() == 1
            && fit_samples.len() >= 2
            && let Some(first) = cal.samples.front()
            && window_grew_pool == Some(false)
            && window_pool
                .unwrap_or(0)
                .saturating_sub(reserved_at_load.unwrap_or(0))
                >= first.delta_mb
            && fit_samples.iter().all(|sample| {
                sample.units == first.units
                    && sample.delta_mb > 0
                    && sample.delta_mb.saturating_mul(4) < first.delta_mb
            })
        {
            cal.samples.clear();
        }
        cal.startup_worker = first_here.then_some(worker);
        for sample in fit_samples {
            push_fit_sample(&mut cal.samples, sample);
        }
        if let Some(startup) = startup_mb {
            cal.ram_store_due |= startup > cal.ram_startup_mb || first_units > cal.ram_first_units;
            cal.ram_startup_mb = cal.ram_startup_mb.max(startup);
            cal.ram_first_units = cal.ram_first_units.max(first_units);
        }
        // A sibling's first batch can change the baseline or exclude
        // sizes that used to count even if it supplies no new peak.
        let age_ram = !window_failed
            && !negative
            && !saw_oom
            && host_oom_items.is_none()
            && cal.host_backoff.is_none()
            && cal.death_cap_units.is_none();
        if !age_ram {
            cal.ram_cheaper.clear();
        }
        if startup_mb.is_some() || !ram_samples.is_empty() {
            for sample in ram_samples {
                let changed = record_ram_peak(cal, sample, age_ram);
                cal.ram_store_due |= changed;
            }
            cal.ram_cost = ram_cost(
                cal.ram_samples.make_contiguous(),
                cal.ram_first_units,
                cal.ram_startup_mb,
            );
        }
        for sample in margin_samples {
            // Same rule: `pool_margin_locked` reads the largest-`units` entry.
            if let Some(pos) = cal.margin_ring.iter().position(|held| held.0 == sample.0) {
                cal.margin_ring.remove(pos);
            }
            cal.margin_ring.push_back(sample);
            while cal.margin_ring.len() > FIT_RING {
                cal.margin_ring.pop_front();
            }
        }
        // The ratchet counts local clean priced batches.
        let clean_window = !window_failed && !saw_oom && host_oom_items.is_none();
        // More room or a cheaper fit can safely admit the failed size
        // again. Only an actual clean batch, never merely a larger grant,
        // discharges the correction on this device.
        if clean_window
            && !negative
            && !pressure
            && window.is_some()
            && let Some(event) = cal.device_margin
            && event.failed_units > 1
            && anchor >= event.failed_units
        {
            cal.oom_margin_steps = 0;
            cal.device_margin = Some(DeviceMargin::changed(Some(event), 0, 0.0));
            tracing::debug!(
                model = %ceiling_identity.0,
                gpu = %ceiling_identity.1,
                measured_units = anchor,
                failed_at_units = event.failed_units,
                "cleared the GPU pool correction after a clean batch at the failed size"
            );
        }
        let reached_anchor = anchor > 0 && anchor >= cal.max_units_measured;
        if reached_anchor {
            cal.max_units_measured = anchor;
            // Local evidence reached the seeded anchor in a clean window.
            if clean_window {
                cal.anchor_measured_here = true;
            }
        }
        // The largest size this GPU ran, from a clean window at its budget
        // (or closed by the byte wall), whether or not the seeded anchor was
        // reached.
        if clean_window
            && anchor > cal.max_units_measured_here
            && (!queue_bound || byte_bound)
            && !ram_bound
            && !pressure
            && (reached_anchor || ran_full)
        {
            cal.max_units_measured_here = anchor;
        }
        let measured = grant
            .filter(|_| {
                clean_window && !negative && ran_full && !queue_bound && !byte_bound && !ram_bound
            })
            .map(|(grant, charge)| RateWindow {
                grant,
                through: state.next_id,
                budget: charge.unit_budget,
            });
        for mut sample in throughput {
            sample.window = measured;
            cal.throughput.push_back(sample);
            while cal.throughput.len() > KNEE_RING {
                cal.throughput.pop_front();
            }
        }
        // Local samples ingested, not ring entries, for the confirmation gate.
        cal.local_samples = cal
            .local_samples
            .saturating_add(fit_sample_count.min(u32::MAX as usize) as u32);
        Ingested {
            host_oom_items,
            filled_item_cap: filled_cap,
            negative,
            fit_samples: fit_sample_count,
            at_budget: !queue_bound && !pressure && ran_full,
            filled: !queue_bound && !ram_bound && ran_full,
            grew_pool: window_grew_pool,
            throughput_samples,
            oom: saw_oom,
            throughput_collapse: saw_collapse,
            spill: saw_spill,
            oom_evidence: trusted_oom,
            oom_samples: trusted_ooms,
            clamps,
            shape_ceiling,
            alloc_retries,
        }
    }

    pub(super) fn refit_locked(state: &mut LedgerState, worker: WorkerId, uncapped: bool) {
        let Some(entry) = state.workers.get(&worker) else {
            return;
        };
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let Some(cal) = state.calibration.get(&key) else {
            return;
        };
        let samples: Vec<FitSample> = cal.samples.iter().copied().collect();
        let previous = cal.fit;
        // The host RAM guard opens at one item and doubles. A fit of
        // just those tiny windows can extrapolate their startup cost
        // across a much wider GPU opening. Keep the borrowed fit for
        // that opening, then include its local measurement as usual.
        if !uncapped
            && previous.is_some()
            && !cal.fit_is_local
            && samples.len() < 5
            && samples
                .iter()
                .all(|sample| sample.units < cal.max_units_measured)
        {
            return;
        }
        let Some(mut fit) = robust_fit(&samples) else {
            return;
        };
        // Compare the whole snapshot: intercept and residual are sent too.
        let unchanged = previous.is_some_and(|old| {
            (old.slope_mb_per_unit - fit.slope_mb_per_unit).abs() < f64::EPSILON
                && (old.intercept_mb - fit.intercept_mb).abs() < f64::EPSILON
                && (old.residual_mb - fit.residual_mb).abs() < f64::EPSILON
                && old.samples == fit.samples
        });
        if unchanged {
            return;
        }
        state.next_fit_version += 1;
        fit.version = state.next_fit_version;
        if let Some(cal) = state.calibration.get_mut(&key) {
            cal.fit = Some(fit);
            // From this machine's own ring, so it may be persisted as local.
            cal.fit_is_local = true;
        }
        tracing::debug!(
            model = %key.0,
            gpu = %key.1,
            slope_mb_per_unit = fit.slope_mb_per_unit,
            intercept_mb = fit.intercept_mb,
            residual_mb = fit.residual_mb,
            samples = fit.samples,
            version = fit.version,
            "refitted the memory cost model"
        );
    }

    /// The fit snapshot to attach to the next request frame, or `None` when this
    /// worker already has the current one. Snapshots ride request frames, so
    /// "changed since last send" is tracked per worker.
    pub(super) fn fit_to_send(&self, worker: WorkerId) -> Option<FitSnapshot> {
        let mut state = self.lock();
        let entry = state.workers.get(&worker)?;
        let sent = entry.fit_version_sent;
        let fit = Self::fit_locked(&state, entry)?;
        if fit.version <= sent {
            return None;
        }
        if let Some(entry) = state.workers.get_mut(&worker) {
            entry.fit_version_sent = fit.version;
        }
        Some(fit)
    }
}

/// Theil–Sen fit of `delta_mb ≈ intercept + slope × units`: slope is the
/// median pairwise slope, intercept the median of `y − slope·x`, residual the
/// median absolute deviation. `None` with fewer than [`MIN_FIT_SAMPLES`]
/// samples, no two distinct unit counts, or a non-positive slope.
pub(super) fn robust_fit(samples: &[FitSample]) -> Option<FitSnapshot> {
    if samples.len() < MIN_FIT_SAMPLES {
        return None;
    }
    theil_sen(samples)
}

/// The intercept of the line of `slope` through `samples`: the median of
/// `delta − slope × units`. `None` without samples.
pub(super) fn intercept_at(samples: &[FitSample], slope: f64) -> Option<f64> {
    let mut intercepts: Vec<f64> = samples
        .iter()
        .map(|sample| sample.delta_mb as f64 - slope * sample.units as f64)
        .collect();
    median(&mut intercepts)
}

/// [`robust_fit`] from any two distinct unit counts on.
fn theil_sen(samples: &[FitSample]) -> Option<FitSnapshot> {
    let mut slopes: Vec<f64> = Vec::new();
    for (index, left) in samples.iter().enumerate() {
        for right in &samples[index + 1..] {
            let dx = right.units as f64 - left.units as f64;
            if dx == 0.0 {
                continue;
            }
            slopes.push((right.delta_mb as f64 - left.delta_mb as f64) / dx);
        }
    }
    let slope = median(&mut slopes)?;
    if !slope.is_finite() || slope <= 0.0 {
        return None;
    }
    let intercept = intercept_at(samples, slope)?;
    let mut residuals: Vec<f64> = samples
        .iter()
        .map(|sample| (sample.delta_mb as f64 - (intercept + slope * sample.units as f64)).abs())
        .collect();
    let residual = median(&mut residuals).unwrap_or(0.0);
    Some(FitSnapshot {
        slope_mb_per_unit: slope,
        intercept_mb: intercept,
        residual_mb: residual,
        samples: samples.len(),
        // Assigned by the caller, which owns the monotonic counter.
        version: 0,
    })
}
