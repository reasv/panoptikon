//! Seeding calibration from the store and the write policy back to it. See
//! docs/batch-calibration-design.md, "Calibration store".

use super::*;
use crate::inferio::calibration::RamEvidence;

/// The anchor this entry may write into the local store: what a clean batch
/// on this GPU ran, never a seeded anchor. Zero means nothing to write.
pub(super) fn persistable_anchor(cal: &ModelCalibration) -> u64 {
    cal.max_units_measured_here
}

/// The trial cadence as it is stored: the trials in a row that left the
/// working size in place, and the wait for the next rounded down to whole
/// [`RETEST_WINDOWS`], so a wait is written once per that many windows.
/// Trials the shape ceiling held to the smaller size are left out, and the
/// wait is at most what the rest would have set.
fn stored_cadence(cal: &ModelCalibration) -> (u32, u32) {
    let failed = cal.failed_trials.saturating_sub(cal.shape_held_trials);
    let wait = match cal.shape_held_trials {
        0 => cal.retest_after,
        _ => cal
            .retest_after
            .min(RETEST_WINDOWS << failed.saturating_sub(1).min(RETEST_MAX_DOUBLINGS)),
    };
    (failed, wait / RETEST_WINDOWS * RETEST_WINDOWS)
}

impl VramLedger {
    /// Prime a (model, GPU)'s calibration from a matched profile. A profile
    /// with a positive slope confers its fit when none is held, its anchor (as
    /// a seeded claim) and, unless a trial here placed one, its working size.
    /// The sample ring comes only from a local profile; `local_samples` only
    /// from a local one with the exact torch string, which on a device with
    /// private memory also confers the RAM price and, on a discrete GPU, the
    /// device margin. Runs once per (model, GPU) while the cost identity
    /// holds. The first attempt sets the flag even without a match, so a
    /// reload cannot duplicate the ring.
    pub(super) fn seed_calibration_locked(
        state: &mut LedgerState,
        key: &(String, String),
        attempted: bool,
        seed: Option<ProfileSeed>,
        inference_id: &str,
        gpu: &str,
    ) {
        if !attempted || state.calibration.get(key).is_some_and(|cal| cal.seeded) {
            return;
        }
        let Some(mut seed) = seed else {
            state.calibration.entry(key.clone()).or_default().seeded = true;
            return;
        };
        // Old Metal profiles can contain missed sampler ticks fitted as
        // zero-cost batches. Rebuild that fit from positive evidence only.
        if state.metal_allocator
            && gpu != cpu::DEVICE_KEY
            && seed.ring.iter().any(|point| point.delta_mb == 0)
        {
            seed.ring.retain(|point| point.delta_mb > 0);
            seed.local_samples = seed.ring.len() as u32;
            seed.slope_mb_per_unit = 0.0;
        }
        let confirms = seed.local && seed.exact_torch;
        let private_gpu = state
            .gpus
            .get(gpu)
            .is_some_and(|device| device.unified_ram_mb.is_none());
        let adopt_fit = state
            .calibration
            .get(key)
            .is_none_or(|cal| cal.fit.is_none())
            && seed.slope_mb_per_unit > 0.0;
        // Only an adopted fit spends a version number.
        let version = if adopt_fit {
            state.next_fit_version += 1;
            state.next_fit_version
        } else {
            0
        };
        let cal = state.calibration.entry(key.clone()).or_default();
        cal.seeded = true;
        // Never overwrite a working size this machine measured. Like the
        // anchor, a stored one is ignored without a fit: it is the size the
        // run opens at, and nothing could price it. A local one was left in
        // place by a trial here, and the wait for the next trial carries on.
        if !cal.knee_is_local {
            cal.knee_units = seed.knee_units.filter(|_| seed.slope_mb_per_unit > 0.0);
            if let Some(knee) = cal.knee_units.filter(|_| seed.local) {
                cal.knee_is_local = true;
                cal.failed_trials = seed.knee_trials.failed;
                cal.retest_after = seed.knee_trials.retest_after;
                // No larger size was ever measured here: memory, or the end
                // of the run, cut the climb at this one.
                cal.room_cut = seed.max_units_measured as f64 * SAME_SIZE_RATIO <= knee as f64;
            }
        }
        // Recompute the price using the live estimator. One size still
        // requires item caps. The new worker supplies its own RSS baseline.
        if confirms && private_gpu && gpu != cpu::DEVICE_KEY {
            cal.device_margin = seed.device_margins.get(gpu).copied().filter(|event| {
                event
                    .floor()
                    .is_some_and(|floor| floor <= POOL_MARGIN_MAX_CUDA)
            });
        }
        if confirms
            && cal.ram_samples.is_empty()
            && let Some(limit) = seed.ram.retry_units
        {
            cal.death_cap_units = Some(limit);
            cal.death_retest_after = RETEST_WINDOWS;
            cal.death_retests = 1;
        }
        if confirms && private_gpu && cal.ram_samples.is_empty() {
            cal.ram_samples = seed.ram.ring;
            cal.ram_first_units = cal.ram_first_units.max(seed.ram.first_units);
            cal.ram_startup_mb = cal.ram_startup_mb.max(seed.ram.startup_mb);
            cal.ram_cost = measurements::ram_cost(
                cal.ram_samples.make_contiguous(),
                cal.ram_first_units,
                cal.ram_startup_mb,
            );
        }
        if adopt_fit {
            cal.fit = Some(FitSnapshot {
                slope_mb_per_unit: seed.slope_mb_per_unit,
                // The measured local ring outranks the portable estimate.
                intercept_mb: measurements::intercept_at(&seed.ring, seed.slope_mb_per_unit)
                    .unwrap_or(seed.intercept_mb),
                residual_mb: seed.residual_mb,
                samples: seed.samples,
                version,
            });
            // Only a fit measured here, under the exact torch, is written back.
            cal.fit_is_local = seed.fit_is_local && seed.exact_torch;
            cal.price_is_stored = true;
        }
        // Any matching profile with a fit confers its anchor, always as a
        // seeded claim until a clean batch here reaches it.
        if seed.max_units_measured > cal.max_units_measured && seed.slope_mb_per_unit > 0.0 {
            cal.max_units_measured = seed.max_units_measured;
            cal.anchor_measured_here = false;
        }
        if seed.local {
            cal.unfinished = seed.knee_rates;
            for sample in seed.ring {
                cal.samples.push_back(sample);
                while cal.samples.len() > FIT_RING {
                    cal.samples.pop_front();
                }
            }
            if confirms {
                cal.local_samples = cal.local_samples.max(seed.local_samples);
            }
            // Mark as persisted so the write policy does not write it back.
            cal.persisted = Some(Persisted {
                anchor: persistable_anchor(cal),
                fit_version: cal.fit.map(|fit| fit.version).unwrap_or(0),
                knee: cal.knee_units.filter(|_| cal.knee_is_local),
                cadence: stored_cadence(cal),
                ram_retry_units: cal.death_cap_units,
                device_margin: cal.device_margin,
            });
        }
        tracing::debug!(
            model = %inference_id,
            gpu = %gpu,
            local = seed.local,
            fit_is_local = seed.fit_is_local,
            exact_torch = seed.exact_torch,
            confirms,
            slope_mb_per_unit = seed.slope_mb_per_unit,
            samples = seed.samples,
            local_samples = seed.local_samples,
            max_units_measured = seed.max_units_measured,
            "seeded calibration from a stored profile"
        );
    }

    /// The write policy, once per settled window and when the queue runs dry:
    /// an update when the anchor advanced, or the fit, the working size, the
    /// trial cadence, unfinished trial observations or host RAM peaks changed.
    /// Requires known `arch`, `torch`, `dtype` and `base_mb`, and
    /// `local_samples > 0`. The fit fields are empty until a local fit exists.
    pub(super) fn pending_update_locked(
        state: &mut LedgerState,
        worker: WorkerId,
    ) -> Option<ProfileUpdate> {
        let entry = state.workers.get(&worker)?;
        if entry.calibration_retired {
            return None;
        }
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let identity = (
            entry.inference_id.clone(),
            entry.epoch,
            entry.gpu_name.clone(),
            entry.unit.as_str(),
            entry.aggregation.as_str(),
            entry.base_method.clone(),
            entry.dtype_method.clone(),
        );
        let (arch, torch, dtype, base) = (
            entry.gpu_arch.clone(),
            entry.torch.clone(),
            entry.dtype.clone(),
            entry.base_mb,
        );
        let (arch, torch, dtype, base_mb) = match (arch, torch, dtype, base) {
            (Some(arch), Some(torch), Some(dtype), Some(base_mb)) => (arch, torch, dtype, base_mb),
            (arch, torch, dtype, _) => {
                let reason = if arch.is_none() {
                    "no_arch"
                } else if torch.is_none() {
                    "no_torch"
                } else if dtype.is_none() {
                    "no_dtype"
                } else {
                    "no_base"
                };
                Self::note_unpersistable_locked(&mut state.profile_skip_logged, &key, reason);
                return None;
            }
        };
        // A memory kill on a unified device caps the next start too.
        let unified = state
            .gpus
            .get(&key.1)
            .is_some_and(|device| device.unified_ram_mb.is_some());
        let Some(cal) = state.calibration.get_mut(&key) else {
            Self::note_unpersistable_locked(&mut state.profile_skip_logged, &key, "no_calibration");
            return None;
        };
        // A dropped price is cleared in the store even with nothing measured to
        // replace it.
        if cal.local_samples == 0 && !cal.replace_stored {
            Self::note_unpersistable_locked(
                &mut state.profile_skip_logged,
                &key,
                "no_local_samples",
            );
            return None;
        }
        let before = cal.persisted;
        // A tentative doubling has yet to earn its place. Until confirmed,
        // restart at the last reduced limit even if the fit changed meanwhile.
        let ram_retry_units = cal
            .death_cap_units
            .filter(|_| entry.has_ram_side() || unified)
            .map(|limit| {
                if cal.death_confirmations > 0 {
                    cal.death_proven_units
                } else {
                    limit
                }
            });
        // A stale local price may be under remeasurement. Until the
        // replacement is fitted, keep its old slope and ring together
        // on disk even when an independent RAM update has to be written.
        let fit_version = cal
            .fit
            .map(|fit| fit.version)
            .or_else(|| before.map(|previous| previous.fit_version))
            .unwrap_or(0);
        // Only a working size a trial here measured is written; `None` leaves
        // the stored one as it is.
        let knee = cal.knee_units.filter(|_| cal.knee_is_local);
        let cadence = stored_cadence(cal);
        let anchor = persistable_anchor(cal);
        let unfinished = std::mem::take(&mut cal.store_due);
        let ram_changed = std::mem::take(&mut cal.ram_store_due);
        if before.is_some_and(|before| {
            before.fit_version == fit_version
                && before.anchor >= anchor
                && (knee.is_none() || before.knee == knee)
                && before.ram_retry_units == ram_retry_units
                && before.device_margin == cal.device_margin
                && before.cadence == cadence
        }) && !unfinished
            && !ram_changed
        {
            return None;
        }
        // The persisted anchor only moves forward; halvings stay runtime-only.
        let max_units_measured = before.map_or(anchor, |before| before.anchor.max(anchor));
        cal.persisted = Some(Persisted {
            anchor: max_units_measured,
            fit_version,
            knee,
            cadence,
            ram_retry_units,
            device_margin: cal.device_margin,
        });
        let fit = cal.fit.filter(|_| cal.fit_is_local);
        let reason = match before {
            Some(before) if before.fit_version != fit_version => "fit_changed",
            Some(before) if knee.is_some() && before.knee != knee => "knee_changed",
            Some(before) if before.cadence != cadence => "trial_cadence",
            Some(before) if before.device_margin != cal.device_margin => "device_margin",
            Some(_) if ram_changed => "host_ram",
            Some(before) if before.anchor >= anchor => "trial_unfinished",
            Some(_) => "anchor_advanced",
            None if fit_version > 0 => "fit_changed",
            None => "anchor_advanced",
        };
        tracing::debug!(
            model = %key.0,
            gpu = %key.1,
            reason,
            max_units_measured,
            fit_version,
            "queued a calibration profile update for the store"
        );
        Some(ProfileUpdate {
            inference_id: identity.0,
            epoch: identity.1,
            arch,
            gpu_name: identity.2,
            torch,
            dtype,
            unit: identity.3,
            aggregation: identity.4,
            base_mb,
            base_method: identity.5,
            dtype_method: identity.6,
            slope_mb_per_unit: fit.map(|fit| fit.slope_mb_per_unit).unwrap_or(0.0),
            intercept_mb: fit.map_or(0.0, |fit| fit.intercept_mb.max(0.0)),
            residual_mb: fit.map(|fit| fit.residual_mb).unwrap_or(0.0),
            samples: fit.map(|fit| fit.samples).unwrap_or(0),
            knee_units: knee,
            knee_trials: TrialCadence {
                failed: cadence.0,
                retest_after: cadence.1,
            },
            knee_rates: cal.unfinished.clone(),
            device_margin: cal
                .device_margin
                .filter(|event| before.and_then(|p| p.device_margin) != Some(*event))
                .map(|event| (key.1.clone(), event)),
            ram: RamEvidence {
                ring: cal.ram_samples.clone(),
                startup_mb: cal.ram_startup_mb,
                first_units: cal.ram_first_units,
                retry_units: ram_retry_units,
            },
            retired_ram_peaks: std::mem::take(&mut cal.retired_ram_peaks),
            recovered_ram_limit: before
                .and_then(|old| old.ram_retry_units)
                .filter(|_| ram_retry_units.is_none()),
            max_units_measured,
            replace_stored: std::mem::take(&mut cal.replace_stored),
            local_samples: cal.local_samples,
            ring: if cal.fit.is_none() && fit_version > 0 {
                Vec::new()
            } else {
                cal.samples.iter().copied().collect()
            },
        })
    }

    /// Log once per `(model, gpu, reason)` why a settled window wrote nothing
    /// to the store. The unchanged no-op is not logged.
    fn note_unpersistable_locked(
        logged: &mut HashSet<(String, String, &'static str)>,
        key: &(String, String),
        reason: &'static str,
    ) {
        if !logged.insert((key.0.clone(), key.1.clone(), reason)) {
            return;
        }
        let because = match reason {
            "no_torch" => "the worker reported no torch version",
            "no_dtype" => "the worker reported no dtype",
            "no_base" => "the worker reported no load footprint",
            "no_calibration" => "this replica has no calibration state on the GPU yet",
            "no_local_samples" => "nothing has been measured locally yet",
            "no_arch" => {
                "the worker reported no GPU architecture and the host could not derive one"
            }
            other => other,
        };
        tracing::debug!(
            model = %key.0,
            gpu = %key.1,
            reason,
            "skipped the calibration store update: {because}"
        );
    }
}
