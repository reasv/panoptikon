//! Out-of-memory evidence: classification, the seeded-anchor backstop and
//! condemning a replica that cannot run one item.

use super::*;
use crate::inferio::worker::BatchAttempt;

/// How the host read an out-of-memory condition from an error frame (which
/// carries no `oom_class`). Host failures are priced separately on discrete GPUs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorFrameOom {
    /// A confirmed singleton Metal OOM left this process without allocator room.
    ExhaustedMps,
    /// The worker's own `INFERENCE_OOM_*` sentinel. Logged as `marker`.
    Marker,
    /// The message matched [`message_oom_tier`]'s patterns. Logged as
    /// `error_frame`.
    Prose,
    /// The host allocator ran out of system RAM.
    HostRam,
}

impl ErrorFrameOom {
    /// The tier's name in the log.
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::ExhaustedMps => "mps_allocator",
            Self::Marker => "marker",
            Self::Prose => "error_frame",
            Self::HostRam => "host_ram",
        }
    }
}

/// A replica died mid-window on a unified-memory device and its anchor was
/// halved. Logged after the lock drops.
pub(super) struct DeathNegative {
    inference_id: String,
    gpu: String,
    ram_mb: u64,
    anchor_before: u64,
    anchor_after: u64,
}

impl DeathNegative {
    pub(super) fn emit(self) {
        tracing::warn!(
            model = %self.inference_id,
            gpu = %self.gpu,
            unified_ram_mb = self.ram_mb,
            anchor_units_before = self.anchor_before,
            anchor_units_after = self.anchor_after,
            negative_sample = "unified-memory-device worker death",
            "this replica died while running a granted window on a GPU whose \
             memory is the machine's own; recording it as a memory negative \
             (an out-of-memory kill there is a signal from the OS, which no \
             in-process handler can catch) and halving the batch size the next \
             replica of this model is admitted for"
        );
    }
}

pub(super) enum FloorEvent {
    ExhaustedMps,
    Clean,
    Death,
    Crash,
    HostSingle,
    Device,
    Other,
}

impl VramLedger {
    /// Count consecutive failed windows that carried one item into less
    /// room than one item costs ([`Self::one_unit_appetite_mb_locked`]); at
    /// [`OOM_WINDOWS_AT_FLOOR`] the replica is unrunnable. A clean window
    /// clears the count; an aborted one neither counts nor clears, nor does
    /// one that failed while macOS was paging, which leaves every window that
    /// little room.
    ///
    /// A memory kill while running one item counts whatever room the ledger
    /// saw, even when paging. A separate count of consecutive fatal exits
    /// bounds restart loops at any size, [`CRASHES_AFTER_WORK`] of them for
    /// `crashed` exits of a model that has worked. Both survive a reload.
    ///
    /// Confirmed host failures at one item also count regardless of VRAM.
    /// The refusal is always temporary: other programs may have caused it.
    /// After a device out-of-memory it starts short ([`OOM_REFUSAL`]).
    pub(super) fn note_floor_oom_locked(
        &self,
        state: &mut LedgerState,
        worker: WorkerId,
        charge: Option<GrantCharge>,
        attempted: Option<BatchAttempt>,
        crashed: bool,
        event: FloorEvent,
    ) -> Option<UnrunnableReplica> {
        let entry = state.workers.get(&worker)?;
        let one_unit = attempted
            .filter(|batch| batch.items == 1)
            .and_then(|batch| Self::grant_price_locked(state, entry).map(|p| p.cost(batch.units)))
            .unwrap_or_else(|| self.one_unit_appetite_mb_locked(state, entry));
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        // Confirmed single-item host failures cannot be solved by freeing
        // VRAM. Use the same expiring refusal as a possible host OOM kill.
        let fatal = matches!(
            event,
            FloorEvent::Death | FloorEvent::Crash | FloorEvent::ExhaustedMps
        );
        let temporary = fatal || matches!(event, FloorEvent::HostSingle);
        let at_floor = matches!(event, FloorEvent::HostSingle)
            || charge.is_some_and(|charge| {
                super::grants::ran_one_item(&charge, attempted)
                    && (matches!(event, FloorEvent::Death)
                        || (matches!(event, FloorEvent::Device)
                            && !charge.pressure.paging()
                            && (charge.room as f64) < one_unit))
            });
        // A neighbour's reservation or retained pool may be exactly
        // what was missing. Allow one further run of floor strikes for a
        // requested release to land.
        let contended = at_floor
            && matches!(event, FloorEvent::Device)
            && charge.is_some_and(|charge| {
                let peers = state
                    .workers
                    .iter()
                    .filter(|(id, _)| **id != worker)
                    .map(|(_, peer)| peer.charge_on(&entry.gpu))
                    .fold(0_u64, u64::saturating_add);
                charge.peak_occupants > 0 || charge.room.saturating_add(peers) as f64 >= one_unit
            });
        let entry = state.workers.get_mut(&worker)?;
        if matches!(event, FloorEvent::Clean) {
            entry.oom_at_floor = 0;
            state.death_verdicts.remove(&key);
            let cal = state.calibration.entry(key).or_default();
            cal.has_worked = true;
            cal.floor_strikes = 0;
            cal.consecutive_deaths = 0;
            cal.last_death_units = None;
            return None;
        }
        if temporary || at_floor {
            let cal = state.calibration.entry(key.clone()).or_default();
            if cal
                .last_strike
                .replace(Instant::now())
                .is_some_and(|last| last.elapsed() >= DEATH_VERDICT_LAPSE)
            {
                cal.oom_refusals = 0;
                cal.consecutive_deaths = 0;
                cal.last_death_units = None;
                entry.oom_at_floor = 0;
            }
        }
        let mut strikes = 0;
        let has_worked = state
            .calibration
            .get(&key)
            .is_some_and(|cal| cal.has_worked);
        if fatal {
            let cal = state.calibration.entry(key.clone()).or_default();
            // A kill at no more than half the last killed batch is the halving
            // still working, not a restart loop.
            let mut halving = false;
            if matches!(event, FloorEvent::Death) {
                let units = attempted
                    .map(|batch| batch.units)
                    .or(charge.map(|charge| charge.unit_budget));
                halving = units
                    .zip(cal.last_death_units)
                    .is_some_and(|(units, last)| units.saturating_mul(2) <= last);
                cal.last_death_units = units;
            }
            if !halving {
                cal.consecutive_deaths = cal.consecutive_deaths.saturating_add(1);
            }
            strikes = cal.consecutive_deaths;
        }
        if at_floor {
            entry.oom_at_floor = entry.oom_at_floor.saturating_add(1);
            strikes = strikes.max(entry.oom_at_floor);
            if temporary {
                let cal = state.calibration.entry(key.clone()).or_default();
                cal.floor_strikes = entry.oom_at_floor;
            }
        }
        let threshold = if contended {
            2 * OOM_WINDOWS_AT_FLOOR
        } else if crashed && has_worked {
            CRASHES_AFTER_WORK
        } else {
            OOM_WINDOWS_AT_FLOOR
        };
        if strikes < threshold {
            return None;
        }
        let inference_id = entry.inference_id.clone();
        let gpu = entry.gpu.clone();
        let base_mb = entry.base_mb.unwrap_or(0);
        let now = Instant::now();
        let refusal = if temporary {
            self.death_verdict_lapse
        } else {
            let cal = state.calibration.entry(key.clone()).or_default();
            let doubled = 2_u32.saturating_pow(cal.oom_refusals);
            cal.oom_refusals = cal.oom_refusals.saturating_add(1);
            let refusal = (OOM_REFUSAL * doubled).min(self.death_verdict_lapse);
            cal.last_strike = Some(now + refusal);
            refusal
        };
        // A longer refusal that is still running stays.
        let running = state.death_verdicts.get(&key).map(|(until, _)| *until);
        let until = running.map_or(now + refusal, |until| until.max(now + refusal));
        state.death_verdicts.insert(key, (until, strikes));
        Some(UnrunnableReplica {
            windows: strikes,
            inference_id,
            room_mb: self.limit_locked(state, &gpu),
            gpu,
            base_mb,
            out_of_memory: !matches!(event, FloorEvent::Death | FloorEvent::Crash),
            refusal_duration: until - now,
        })
    }

    /// An out-of-memory window halves a **seeded** anchor; one this GPU
    /// reached in a clean window is kept. Runtime only:
    /// [`super::calibration_store::persistable_anchor`] never writes a seeded
    /// anchor.
    pub(super) fn lower_seeded_anchor_locked(state: &mut LedgerState, worker: WorkerId) {
        let Some(entry) = state.workers.get(&worker) else {
            return;
        };
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let Some(cal) = state.calibration.get_mut(&key) else {
            return;
        };
        if cal.anchor_measured_here || cal.max_units_measured == 0 {
            return;
        }
        let before = cal.max_units_measured;
        // Floored at 1: zero turns the ratchet ceiling off.
        cal.max_units_measured = (before / 2).max(1);
        tracing::debug!(
            model = %key.0,
            gpu = %key.1,
            anchor_before = before,
            anchor_after = cal.max_units_measured,
            "halved a seeded ratchet anchor after an out-of-memory window"
        );
    }

    /// A window of more than one unit ran out of memory, or one the room sized
    /// spilled to system RAM. If the room its price
    /// counted on is still there, the batch needed more than its price. On a
    /// discrete GPU a stored price is then dropped
    /// ([`Self::drop_stored_price_locked`]), but for a window the device's
    /// room sized ([`GrantCharge::room_bound`]) only after `steps` raises of
    /// the margin, as it may be a few percent short. After a window the room
    /// sized, the (model, device)'s pool margin is raised by
    /// [`OOM_MARGIN_STEP`], at most [`OOM_MARGIN_MAX_STEPS`] times, so the
    /// same room buys a smaller batch from now on, for every replica of the
    /// model here. Not while macOS is paging, which leaves any batch too
    /// little room.
    pub(super) fn correct_low_price_locked(
        &self,
        state: &mut LedgerState,
        worker: WorkerId,
        charge: GrantCharge,
        steps: u32,
    ) {
        if charge.unit_budget <= 1 || charge.pressure.paging() {
            return;
        }
        // The failed grant has already been removed. Add back this
        // worker's own pool just as admission did. If a new external
        // allocation or a neighbour's overrun has consumed the booked
        // room, the failure does not establish that our price was low.
        Self::refresh_pools_locked(state);
        let Some(entry) = state.workers.get(&worker) else {
            return;
        };
        if entry.gpu != cpu::DEVICE_KEY {
            let margin = self.effective_margin_locked(state, entry);
            let room = self.overdraft_with_margin_locked(state, &entry.gpu, margin)
                + i128::from(entry.free_pool_mb());
            if room < i128::from(charge.mb) {
                tracing::debug!(
                    model = %entry.inference_id,
                    gpu = %entry.gpu,
                    booked_mb = charge.mb,
                    room_now_mb = %room,
                    "keeping the pool margin after a competing allocation"
                );
                return;
            }
        }
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let before = Self::pool_margin_locked(state, entry);
        let maximum = headroom::pool_margins(state, &entry.gpu).1;
        let private_gpu = entry.gpu != cpu::DEVICE_KEY
            && !state.metal_allocator
            && Self::host_ram_mb_locked(state, &entry.gpu).is_none();
        if private_gpu
            && let Some(cal) = state.calibration.get_mut(&key)
            && cal.price_is_stored
            && (!charge.room_bound || cal.oom_margin_steps >= steps || before >= maximum)
        {
            Self::drop_stored_price_locked(cal, &key, charge);
            return;
        }
        if !charge.room_bound || before >= maximum {
            return;
        }
        let cal = state.calibration.entry(key.clone()).or_default();
        if cal.oom_margin_steps >= OOM_MARGIN_MAX_STEPS {
            return;
        }
        cal.oom_margin_steps += 1;
        if private_gpu {
            cal.device_margin = Some(DeviceMargin::changed(
                cal.device_margin,
                charge.unit_budget,
                (before * OOM_MARGIN_STEP).min(maximum),
            ));
        }
        let after = state
            .workers
            .get(&worker)
            .map_or(before, |entry| Self::pool_margin_locked(state, entry));
        tracing::info!(
            model = %key.0,
            gpu = %key.1,
            failed_at_units = charge.unit_budget,
            room_mb = charge.room,
            pool_margin_before = before,
            pool_margin = after,
            "a window sized by this device's room did not fit it; raised \
             this model's pool margin on this device"
        );
    }

    /// Drop a stored price that `sample`, a batch that ran, showed to be too
    /// low, and price by that batch alone until there is a fit: without a
    /// price the next window could be twice the one that did not fit.
    pub(super) fn drop_disproved_price_locked(
        state: &mut LedgerState,
        worker: WorkerId,
        charge: GrantCharge,
        sample: FitSample,
    ) {
        let Some(entry) = state.workers.get(&worker) else {
            return;
        };
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        if let Some(cal) = state.calibration.get_mut(&key)
            && cal.price_is_stored
        {
            Self::drop_stored_price_locked(cal, &key, charge);
            state.next_fit_version += 1;
            cal.fit = Some(FitSnapshot {
                slope_mb_per_unit: sample.delta_mb as f64 / sample.units.max(1) as f64,
                intercept_mb: 0.0,
                residual_mb: 0.0,
                samples: 1,
                version: state.next_fit_version,
            });
            // Stored too, so that a restart does not begin without a price.
            cal.fit_is_local = true;
        }
    }

    /// Go on from this process's own measurements, and have the store do the
    /// same. Otherwise a stored ring that is too low outvotes the few sizes a
    /// short job measures, and every restart runs out of memory again.
    fn drop_stored_price_locked(
        cal: &mut ModelCalibration,
        key: &(String, String),
        charge: GrantCharge,
    ) {
        cal.price_is_stored = false;
        cal.samples = cal.samples_here.clone();
        cal.local_samples = cal.samples.len() as u32;
        // The caller refits.
        cal.fit = None;
        cal.fit_is_local = false;
        cal.anchor_measured_here = cal.max_units_measured_here > 0;
        cal.max_units_measured = if cal.anchor_measured_here {
            cal.max_units_measured_here
        } else {
            // Zero stays zero: no profile conferred an anchor.
            cal.max_units_measured.min((charge.unit_budget / 2).max(1))
        };
        if let Some(persisted) = &mut cal.persisted {
            persisted.anchor = 0;
            persisted.fit_version = 0;
        }
        cal.replace_stored = true;
        cal.store_due = true;
        tracing::info!(
            model = %key.0,
            gpu = %key.1,
            unit_budget = charge.unit_budget,
            booked_mb = charge.mb,
            samples_kept = cal.samples.len(),
            "a batch needed more memory than its stored measurements said: \
             dropped them"
        );
    }

    /// Carry a conservative cap across an allocator retirement or memory kill.
    pub(super) fn cap_restart_locked(
        state: &mut LedgerState,
        worker: WorkerId,
        charge: Option<GrantCharge>,
        attempted: Option<BatchAttempt>,
        exhausted_mps: bool,
    ) {
        let (Some(charge), Some(entry)) = (charge, state.workers.get(&worker)) else {
            return;
        };
        let units = attempted.map_or(charge.unit_budget, |batch| batch.units);
        // One input always runs whole, however small the budget was.
        let cap = if attempted.is_some_and(|batch| batch.items == 1) {
            units.max(1)
        } else {
            (units / 2).max(1)
        };
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let cal = state.calibration.entry(key.clone()).or_default();
        let cap = cal.death_cap_units.map_or(cap, |held| held.min(cap));
        cal.death_cap_units = Some(cap);
        cal.death_confirmations = 0;
        cal.death_retest_after = RETEST_WINDOWS << cal.death_retests;
        cal.death_retests = (cal.death_retests + 1).min(RETEST_MAX_DOUBLINGS);
        if exhausted_mps {
            tracing::warn!(model = %key.0, gpu = %key.1, failed_units = units,
                batch_cap_units = cap, retest_after = cal.death_retest_after,
                "Metal allocator retained a full pool after singleton OOM, retiring worker and limiting the next load");
        } else {
            tracing::warn!(
                model = %key.0,
                gpu = %key.1,
                died_at_units = units,
                batch_cap_units = cap,
                retest_after = cal.death_retest_after,
                "possible memory kill, limiting batches until full windows run cleanly"
            );
        }
    }

    /// A replica whose process died holding a granted window (`charge`).
    ///
    /// Halve the batch the packer actually started. For a kill during
    /// decoding only the grant is known. A host allocation can
    /// fail even before its first RAM estimate was booked. Full clean windows
    /// earn a retry under the normal live memory limits.
    ///
    /// On a unified-memory device the death is also a negative: the replica
    /// is deflated and its (model, GPU) anchor halved, for this run only.
    /// `None` on a discrete GPU, without a grant, or for a forgotten replica.
    pub(super) fn note_death_locked(
        state: &mut LedgerState,
        worker: WorkerId,
        charge: Option<GrantCharge>,
        attempted: Option<BatchAttempt>,
    ) -> Option<DeathNegative> {
        let charge = charge?;
        Self::cap_restart_locked(state, worker, Some(charge), attempted, false);
        let entry = state.workers.get(&worker)?;
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let unified_ram_mb = state.gpus.get(&key.1)?.unified_ram_mb;
        let ram_mb = unified_ram_mb?;
        let anchor_before = Self::anchor_locked(state, entry);
        if let Some(entry) = state.workers.get_mut(&worker) {
            entry.note_negative_sample(anchor_before);
        }
        // Floored at 1, since zero means "never measured" and turns the ratchet
        // ceiling off; an anchor that was already zero stays zero.
        let anchor_after = if anchor_before > 0 {
            (anchor_before / 2).max(1)
        } else {
            0
        };
        if let Some(cal) = state.calibration.get_mut(&key) {
            cal.max_units_measured = anchor_after;
        }
        Some(DeathNegative {
            inference_id: key.0,
            gpu: key.1,
            ram_mb,
            anchor_before,
            anchor_after,
        })
    }
}

/// Repeated deaths or one-item allocation failures. Contention doubles the
/// usual [`OOM_WINDOWS_AT_FLOOR`] threshold. [`GrantToken::finish`] hands
/// this verdict to the dispatcher, which fails the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnrunnableReplica {
    pub(super) windows: u32,
    pub inference_id: String,
    pub gpu: String,
    /// The measured base; `0` when the load reported none.
    pub base_mb: u64,
    /// The GPU's limit with the reserve deducted, which a window is priced
    /// against.
    pub room_mb: u64,
    /// The last failure was a reported out-of-memory, not a death.
    pub(super) out_of_memory: bool,
    /// How long the next load of the model here is refused.
    pub refusal_duration: Duration,
}

impl std::fmt::Display for UnrunnableReplica {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the worker of model {} {} {} times in a row on device {}; \
             it is not loaded there again for {} s",
            self.inference_id,
            if self.out_of_memory {
                "ran out of memory on a single item"
            } else {
                "failed"
            },
            self.windows,
            self.gpu,
            self.refusal_duration.as_secs()
        )
    }
}

/// Allocator and driver failures worded without "out of memory". Mirrors the
/// worker's `packing.OOM_MESSAGE_PATTERNS`, lower-cased.
const OOM_MESSAGE_PATTERNS: [&str; 9] = [
    "mps backend out of memory",
    "cublas_status_alloc_failed",
    "cudnn_status_alloc_failed",
    "cusolver_status_alloc_failed",
    "cusparse_status_alloc_failed",
    "cufft_alloc_failed",
    "cudaerrormemoryallocation",
    "hiperroroutofmemory",
    "hiperrormemoryallocation",
];

/// The device-scoped form of "out of memory": the words **plus** a device-API
/// token as a whole word in the same line (`packing.OOM_DEVICE_TOKENS`).
const OOM_DEVICE_PHRASE: &str = "out of memory";
const OOM_DEVICE_TOKENS: [&str; 6] = ["cuda", "hip", "rocm", "nvml", "xpu", "sycl"];

/// Whether `token` occurs in `line` as a whole word (`\b…\b`), so "chip"
/// does not match "hip".
fn contains_word(line: &str, token: &str) -> bool {
    fn is_word(character: char) -> bool {
        character.is_alphanumeric() || character == '_'
    }
    line.match_indices(token).any(|(start, _)| {
        let end = start + token.len();
        line[..start]
            .chars()
            .next_back()
            .is_none_or(|c| !is_word(c))
            && line[end..].chars().next().is_none_or(|c| !is_word(c))
    })
}

/// Mirror the worker's classification. An outer sentinel owns the error.
/// Otherwise device evidence wins, and paired fragments must share a line.
pub fn message_oom_tier(message: &str) -> Option<ErrorFrameOom> {
    let markers = [
        ("INFERENCE_OOM_HOST_RAM:", ErrorFrameOom::HostRam),
        ("INFERENCE_OOM_BATCH_SIZE_1:", ErrorFrameOom::Marker),
        ("INFERENCE_OOM_WINDOW:", ErrorFrameOom::Marker),
    ];
    if let Some((_, tier)) = markers
        .into_iter()
        .filter_map(|(marker, tier)| message.find(marker).map(|pos| (pos, tier)))
        .min_by_key(|(pos, _)| *pos)
    {
        return Some(tier);
    }
    let mut host = false;
    for line in message.lines() {
        let lowered = line.to_ascii_lowercase();
        if OOM_MESSAGE_PATTERNS
            .iter()
            .any(|pattern| lowered.contains(pattern))
            || (lowered.contains(OOM_DEVICE_PHRASE)
                && OOM_DEVICE_TOKENS
                    .iter()
                    .any(|token| contains_word(&lowered, token)))
        {
            return Some(ErrorFrameOom::Prose);
        }
        host |= lowered.contains("enforce fail at alloc_cpu.cpp")
            || (lowered.contains("defaultcpuallocator") && lowered.contains("allocate memory"));
    }
    host.then_some(ErrorFrameOom::HostRam)
}

/// [`message_oom_tier`] as a predicate, for the parity tests.
#[cfg(test)]
pub fn message_reports_oom(message: &str) -> bool {
    message_oom_tier(message).is_some()
}
