//! The batch size: the working size, the trial of the sizes next to it, and
//! the deflation cap. See docs/batch-calibration-design.md, "Batch size: growing
//! only on a measured gain".

use super::*;

/// The most deflation levels worth holding: `ceil(log2(budget)) + 1`, where
/// `budget` is the larger of the anchor and opening size. Deeper levels
/// change nothing but would still have to be repaid; the `+ 1` tells "fully
/// deflated" apart from "one more negative just arrived".
pub(super) fn deflation_cap(anchor: u64, opening_units: u64) -> u32 {
    let budget = anchor.max(opening_units).max(1);
    // `ceil(log2(budget))`.
    let levels = budget.ilog2() + u32::from(!budget.is_power_of_two());
    levels + 1
}

/// The unit budget this replica is admitted for, before the headroom share
/// and the window's content narrow it: `size` ([`VramLedger::size_locked`]),
/// at most [`RATCHET_FACTOR`] × `anchor` (the largest clean priced batch
/// measured; 0 disables it) and `ceiling` ([`ShapeCeiling`]), halved once per
/// deflation level, down to one unit.
pub(super) fn admitted_units(
    entry: &WorkerEntry,
    size: u64,
    anchor: u64,
    ceiling: Option<u64>,
) -> u64 {
    let bounded = if anchor > 0 {
        size.min(anchor.saturating_mul(RATCHET_FACTOR))
    } else {
        size
    };
    let bounded = match ceiling {
        Some(ceiling) if ceiling > 0 => bounded.min(ceiling),
        _ => bounded,
    };
    (bounded >> entry.deflation.min(63)).max(1)
}

/// The ring's observations under the prevailing conditions, warm-up left out.
fn matching(samples: &VecDeque<ThroughputSample>) -> impl Iterator<Item = &ThroughputSample> {
    // The conditions of most of the last two windows' batches; the newest
    // of them on a tie.
    let recent: Vec<_> = samples
        .iter()
        .rev()
        .filter(|sample| sample.decides())
        .take(2 * WINDOW_DEPTH_MULTIPLIER as usize)
        .map(ThroughputSample::conditions)
        .collect();
    let count = |conditions| recent.iter().filter(|other| **other == conditions).count();
    let conditions = recent.iter().copied().rev().max_by_key(|c| count(*c));
    samples
        .iter()
        .filter(move |sample| sample.decides() && Some(sample.conditions()) == conditions)
}

/// Comparable observations as `(units, units/sec)` in ring order.
pub(super) fn comparable(samples: &VecDeque<ThroughputSample>) -> Vec<(u64, f64)> {
    matching(samples)
        .map(|sample| (sample.units, sample.units_per_sec))
        .collect()
}

/// Whether a batch of `units` counts as one of batch size `size`: a full
/// batch of it ([`FULL_BATCH_RATIO`]), or one a little larger
/// ([`SAME_SIZE_RATIO`]). `below` is the next size down, whose own batches
/// are left out.
fn is_size(units: u64, size: u64, below: u64) -> bool {
    let units = units as f64;
    units >= size as f64 * FULL_BATCH_RATIO
        && units * SAME_SIZE_RATIO <= size as f64
        && units * SAME_SIZE_RATIO > below as f64
}

/// The rates observed at batch size `size`, in ring order.
pub(super) fn rates_at(samples: &[(u64, f64)], size: u64, below: u64) -> Vec<f64> {
    samples
        .iter()
        .filter(|(units, _)| is_size(*units, size, below))
        .map(|(_, rate)| *rate)
        .collect()
}

/// The sizes observed from `working` upward, each with its rates: `working`
/// itself, then each doubling up to `limit` that was observed. A doubling
/// memory cut short is the largest size observed in it, and the last.
fn ladder(samples: &[(u64, f64)], working: u64, limit: u64) -> Vec<(u64, Vec<f64>)> {
    let mut sizes = vec![(working, rates_at(samples, working, working / 2))];
    let largest = samples.iter().map(|(units, _)| *units).max().unwrap_or(0);
    let mut below = working;
    while below < limit && below < largest {
        let asked = below.saturating_mul(2);
        let observed = samples
            .iter()
            .map(|(units, _)| *units)
            .filter(|units| *units <= asked && *units as f64 * SAME_SIZE_RATIO > below as f64)
            .max();
        if let Some(observed) = observed {
            let cut = (observed as f64) < asked as f64 * FULL_BATCH_RATIO;
            let size = if cut { observed } else { asked };
            sizes.push((size, rates_at(samples, size, below)));
            if cut {
                break;
            }
        }
        below = asked;
    }
    sizes
}

/// [`ladder`] up to the size `trial` is measuring. A step memory cuts is the
/// size it grants now, not a larger one it granted before.
fn observed(samples: &[(u64, f64)], working: u64, trial: &Trial) -> Vec<(u64, Vec<f64>)> {
    let asked = trial.up.unwrap_or(working);
    let below = asked / 2;
    let mut sizes = ladder(samples, working, asked);
    if trial.granted < asked && trial.granted as f64 * SAME_SIZE_RATIO > below as f64 {
        sizes.retain(|(size, _)| *size <= below);
        sizes.push((trial.granted, rates_at(samples, trial.granted, below)));
    }
    sizes
}

/// Whether a batch of `units` at the median of `rates` takes less than
/// [`SHORT_BATCH_MS`]; false without rates.
fn is_short(rates: &[f64], units: u64) -> bool {
    median(&mut rates.to_vec()).is_some_and(|rate| units as f64 * 1000.0 < rate * SHORT_BATCH_MS)
}

/// The median of `rates`. `None` with fewer than
/// [`MIN_KNEE_BUCKET_SAMPLES`] of them, or when their relative MAD exceeds
/// `band`: something outside the ledger was moving the rate.
pub(super) fn quiet_rate(rates: &[f64], band: f64) -> Option<f64> {
    let mut rates = rates.to_vec();
    if rates.len() < MIN_KNEE_BUCKET_SAMPLES || relative_mad(&mut rates)? > band {
        return None;
    }
    median(&mut rates)
}

/// `MAD / median`; `None` for an empty set or a non-positive median.
pub(super) fn relative_mad(values: &mut [f64]) -> Option<f64> {
    let centre = median(values)?;
    if !centre.is_finite() || centre <= 0.0 {
        return None;
    }
    let mut deviations: Vec<f64> = values.iter().map(|value| (value - centre).abs()).collect();
    let mad = median(&mut deviations)?;
    Some(mad / centre)
}

/// The median of `rates` and their count, for the trial lines.
fn summary(rates: &[f64]) -> (Option<f64>, usize) {
    (median(&mut rates.to_vec()), rates.len())
}

pub(super) fn median(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = values.len() / 2;
    Some(if values.len().is_multiple_of(2) {
        (values[mid - 1] + values[mid]) / 2.0
    } else {
        values[mid]
    })
}

/// Whether the median of `hi` is above `factor` × the median of `lo` by more
/// than `errors` standard errors of that difference, the error taken from
/// both sides' pooled variance. `None` when it is not that clear either way,
/// or a side has no rate ([`quiet_rate`]).
fn clearly_faster(lo: &[f64], hi: &[f64], factor: f64, band: f64, errors: f64) -> Option<bool> {
    let difference = quiet_rate(hi, band)? - factor * quiet_rate(lo, band)?;
    let squares = |rates: &[f64], scale: f64| {
        let mean = rates.iter().sum::<f64>() / rates.len() as f64;
        rates
            .iter()
            .map(|rate| (scale * (rate - mean)).powi(2))
            .sum::<f64>()
    };
    let (n_lo, n_hi) = (lo.len() as f64, hi.len() as f64);
    let variance = (squares(lo, factor) + squares(hi, 1.0)) / (n_lo + n_hi - 2.0);
    let error = (variance * (1.0 / n_lo + 1.0 / n_hi)).sqrt();
    (difference.abs() > errors * error).then_some(difference > 0.0)
}

/// Whether the rate of `hi` is above `factor` × the rate of `lo`, when the
/// observations can tell: with [`CONFIRM_SAMPLES`] on both sides the medians
/// decide, with fewer only a clear difference ([`clearly_faster`]).
pub(super) fn faster(lo: &[f64], hi: &[f64], factor: f64, band: f64) -> Option<bool> {
    if lo.len() >= CONFIRM_SAMPLES && hi.len() >= CONFIRM_SAMPLES {
        return Some(quiet_rate(hi, band)? > factor * quiet_rate(lo, band)?);
    }
    clearly_faster(lo, hi, factor, band, CLEAR_ERRORS)
}

/// `base` to the power of the doublings between two batch sizes, one at
/// most: a step memory cut short is held to its share of a threshold.
fn share(base: f64, from: u64, to: u64) -> f64 {
    let doublings = (to.max(1) as f64 / from.max(1) as f64).log2().abs();
    base.powf(doublings.min(1.0))
}

/// How much faster than batch size `from` the larger `to` must be to become
/// the working size: `gain` per doubling.
fn worth(gain: f64, from: u64, to: u64) -> f64 {
    let doublings = (to.max(1) as f64 / from.max(1) as f64).log2();
    gain.powf(doublings)
}

/// How much faster another size may be and still count as equal:
/// [`KNEE_RATIO`], or `gain` if that is less.
fn even(gain: f64) -> f64 {
    gain.min(1.0 / KNEE_RATIO)
}

/// A sustained change of speed can make many consecutive batches at the
/// next size look faster. Before leaving a settled size, check two separate
/// visits to the fastest size, each bracketed by the working size. Both
/// visits must beat their adjacent controls by what `best` is [`worth`].
/// `Err` asks for the missing side. Stored rates have no live grant.
pub(super) fn repeated_gain(
    samples: &VecDeque<ThroughputSample>,
    working: u64,
    best: u64,
    gain: f64,
) -> Result<bool, u64> {
    let mut visits: Vec<(u64, Vec<f64>)> = Vec::new();
    let mut after = 0;
    let mut through = 0;
    for sample in matching(samples) {
        let Some(window) = sample.window else {
            continue;
        };
        let size = window.budget;
        let below = if size == working {
            working / 2
        } else if size == best && !visits.is_empty() {
            working
        } else {
            continue;
        };
        if window.grant <= after || !is_size(sample.units, size, below) {
            continue;
        }
        // A partial batch cannot change sides within one grant. When
        // replicas overlap, wait for a grant issued after the other side
        // settled. Count a contiguous stretch at one size as one visit.
        if visits.last().is_none_or(|(last, _)| *last != size) {
            if window.grant <= through {
                continue;
            }
            if visits.len() == 5 {
                break;
            }
            after = through;
            visits.push((size, Vec::new()));
        }
        through = through.max(window.through);
        if let Some((_, rates)) = visits.last_mut() {
            rates.push(sample.units_per_sec);
        }
    }
    if visits.len() < 5 {
        return Err(if visits.len().is_multiple_of(2) {
            working
        } else {
            best
        });
    }
    let rates: Vec<_> = visits
        .iter_mut()
        .filter_map(|(_, rates)| median(rates))
        .collect();
    let [a, b, c, d, e] = rates.as_slice() else {
        return Ok(false);
    };
    let factor = worth(gain, working, best);
    Ok(*b > factor * a.max(*c) && *d > factor * c.max(*e))
}

/// What a settled trial window leaves to do.
enum Step {
    /// Run this size next.
    Run(u64),
    /// The trial is over.
    Over,
}

/// Why a trial is over.
#[derive(PartialEq)]
enum Over {
    /// Its comparisons were decided, or ran out of windows.
    Judged,
    /// A window ran out of memory, spilled, or its worker died.
    Failed,
    /// A window ran under memory pressure.
    PutOff,
}

/// The index in `sizes` of the size with the highest rate, each rate taken
/// down by `gain` per doubling (1.0: the plain rate).
fn fastest(sizes: &[(u64, Vec<f64>)], band: f64, gain: f64) -> Option<usize> {
    let due = |size: u64| gain.powf((size.max(1) as f64).log2());
    sizes
        .iter()
        .enumerate()
        .filter_map(|(index, (size, rates))| Some((index, quiet_rate(rates, band)? / due(*size))))
        .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(index, _)| index)
}

/// Where the sizes a trial measured put the working size: the smallest size,
/// from `working` up to the fastest of `sizes`, for which the fastest is not
/// clearly [`worth`] leaving it ([`clearly_faster`]); `working` itself is
/// left only on `confirm` observations a side. The fastest is the size that
/// keeps the most after paying `gain` per doubling. `Err` is the size to
/// observe next, while a comparison is undecided on fewer than `enough`
/// observations a side.
pub(super) fn placed(
    sizes: &[(u64, Vec<f64>)],
    working: u64,
    band: f64,
    enough: usize,
    confirm: usize,
    gain: f64,
) -> Result<u64, u64> {
    let Some((best, best_rates)) = fastest(sizes, band, gain).map(|index| &sizes[index]) else {
        return Ok(working);
    };
    let best = *best;
    for (size, rates) in sizes.iter().filter(|(size, _)| *size < best) {
        let within = worth(gain, *size, best);
        let observed = rates.len().min(best_rates.len());
        let slower = clearly_faster(rates, best_rates, within, band, CLEAR_ERRORS)
            .filter(|slower| !slower || *size != working || observed >= confirm);
        match slower {
            Some(true) => {}
            // A size with no rate cannot become the working size.
            None if *size != working && quiet_rate(rates, band).is_none() => {}
            None if observed < enough => {
                return Err(if rates.len() < best_rates.len() {
                    *size
                } else {
                    best
                });
            }
            _ => return Ok(*size),
        }
    }
    Ok(best)
}

impl VramLedger {
    /// The batch size the gain rule asks for: the working size (the opening
    /// until one is set), or the size a trial runs next. Twice the working
    /// size while memory has granted nothing above it
    /// ([`ModelCalibration::room_cut`]), once the working size has run in
    /// this process. At most the working size under memory `pressure` above
    /// normal: nothing grows then.
    pub(super) fn size_locked(
        state: &LedgerState,
        entry: &WorkerEntry,
        pressure: mps::MemoryPressure,
    ) -> u64 {
        let working = Self::knee_locked(state, entry).unwrap_or(entry.opening_units);
        let Some(cal) = cal_locked(state, entry) else {
            return working;
        };
        let ran = |sample: &ThroughputSample| is_size(sample.units, working, working / 2);
        let size = match cal.trial {
            Some(trial) => trial.run,
            None if cal.room_cut && cal.throughput.iter().any(ran) => working.saturating_mul(2),
            None => working,
        };
        if pressure == mps::MemoryPressure::Normal {
            size
        } else {
            size.min(working)
        }
    }

    /// The working size, while a trial asks for its look-ahead: the doubling
    /// past one that showed no gain. Memory that cannot grant it in full
    /// grants the working size instead, and the look-ahead is not measured.
    pub(super) fn look_ahead_from_locked(state: &LedgerState, entry: &WorkerEntry) -> Option<u64> {
        let cal = cal_locked(state, entry)?;
        let ahead = |trial: &Trial| trial.looks_ahead && trial.up == Some(trial.run);
        cal.trial.filter(ahead).and(cal.knee_units)
    }

    /// [`admitted_units`] for [`Self::size_locked`] under the batch ceiling
    /// ([`Self::batch_ceiling_locked`]), capped at the size a paging episode
    /// left ([`PressureCap`]).
    pub(super) fn budget_locked(
        state: &LedgerState,
        entry: &WorkerEntry,
        pressure: mps::MemoryPressure,
    ) -> u64 {
        let anchor = Self::anchor_locked(state, entry);
        let mut size = Self::size_locked(state, entry, pressure);
        // Even without RSS telemetry, take the first unpriced measurement
        // at most at the seed. The ratchet then bounds growth to the target.
        if size > entry.seed_units
            && anchor == 0
            && Self::knee_locked(state, entry).is_none()
            && Self::pricing_fit_locked(state, entry).is_none()
        {
            size = entry.seed_units;
        }
        let admitted = admitted_units(
            entry,
            size,
            anchor,
            Self::batch_ceiling_locked(state, entry),
        );
        let cap = cal_locked(state, entry).and_then(|cal| cal.pressure_cap);
        match cap {
            None => admitted,
            Some(cap) if pressure == mps::MemoryPressure::Normal => admitted.min(cap.units),
            Some(cap) => admitted.min(cap.units).min(cap.regrow_to),
        }
    }

    /// Maintain the [`PressureCap`] with one settled window.
    ///
    /// A paging window that memory or the batch size set (not the queue)
    /// caps the batch at its unit budget, and sets the bound, how far the cap
    /// may grow back above normal pressure: the largest size the paging
    /// windows' grants asked. A window whose batch began the paging lowers
    /// the bound to at most half its unit budget (at least 1); after that
    /// only such a window moves it. A batch began the paging when its window
    /// was granted before it, ran a batch at its budget (`ran_full`), had a
    /// unit budget of at least the smaller of the bound and the size asked,
    /// and, given pool figures, grew our pool; on the CPU device, or without
    /// pool figures, when instead it was granted after the last such window.
    /// So paging another program began while our batches ran inside the pool
    /// they held, or below the bound, leaves the bound.
    ///
    /// A clean full window at the cap doubles it. At warning, once
    /// paging stops, recovery ends at the earlier bound. At normal it
    /// continues up to the admitted size and the cap lifts. A return to
    /// warning before that point still respects the earlier bound.
    pub(super) fn note_pressure_size_locked(
        state: &mut LedgerState,
        worker: WorkerId,
        charge: GrantCharge,
        ingested: &Ingested,
        negative: bool,
        paged_at_grant: bool,
    ) {
        let Some(entry) = state.workers.get(&worker) else {
            return;
        };
        let ran_full = ingested.filled;
        // A CPU replica's pool figure is its peak resident set since start,
        // which a regrowth never passes.
        let grew_pool = ingested.grew_pool.filter(|_| entry.gpu != cpu::DEVICE_KEY);
        let anchor = Self::anchor_locked(state, entry);
        let ceiling = Self::batch_ceiling_locked(state, entry);
        let size = Self::size_locked(state, entry, mps::MemoryPressure::Normal);
        let admitted = admitted_units(entry, size, anchor, ceiling);
        let asked = charge.units_asked;
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let Some(cal) = state.calibration.get_mut(&key) else {
            return;
        };
        let cap = cal.pressure_cap;
        cal.pressure_cap = if charge.pressure.paging() {
            if charge.queue_bound && !charge.memory_cut {
                return;
            }
            let halved_at = cap.and_then(|cap| cap.halved_at);
            let bound = match cap {
                None => asked,
                Some(cap) if halved_at.is_some() => cap.regrow_to,
                Some(cap) => cap.regrow_to.max(asked),
            };
            let at_bound = charge.unit_budget >= bound.min(asked);
            let ours = match grew_pool {
                Some(grew) => grew && at_bound,
                None => at_bound && halved_at.is_none_or(|at| charge.granted_at >= at),
            };
            let halves = ran_full && !paged_at_grant && ours;
            let regrow_to = if halves {
                bound.min(charge.unit_budget / 2).max(1)
            } else {
                bound
            };
            // A window granted before a later paging window cut the cap
            // does not raise it.
            let units = cap.map_or(charge.unit_budget, |cap| cap.units.min(charge.unit_budget));
            Some(PressureCap {
                units: units.min(regrow_to),
                regrow_to,
                halved_at: halves.then(Instant::now).or(halved_at),
            })
        } else if let Some(cap) = cap {
            // Filling a smaller grant only proves that smaller size.
            let grown = if ran_full && !negative && charge.unit_budget >= cap.units {
                cap.units.saturating_mul(2)
            } else {
                cap.units
            };
            if charge.pressure != mps::MemoryPressure::Normal {
                Some(PressureCap {
                    units: grown.min(cap.regrow_to),
                    ..cap
                })
            } else {
                (grown < admitted).then_some(PressureCap {
                    units: grown,
                    ..cap
                })
            }
        } else {
            None
        };
    }

    /// The gain rule, once per settled window that responded or died. See
    /// docs/batch-calibration-design.md, "Batch size: growing only on a
    /// measured gain".
    ///
    /// The working size is set by the first window that ran at its budget
    /// with memory to spare, once past a cold start. After `retest_after`
    /// windows at it a trial measures the sizes next to it
    /// ([`Self::trial_step`]). It moves up for the gain [`BatchSizing`] asks
    /// for, and down while the rate stays within [`KNEE_RATIO`] of the best
    /// measured, or within that gain if it is less. A trial that leaves it
    /// in place doubles the wait; one that moves it resets the wait. Either
    /// way the size is then the stored size. A window that `failed` ends a
    /// trial; one under memory pressure puts it off.
    pub(super) fn note_gain_locked(
        &self,
        state: &mut LedgerState,
        worker: WorkerId,
        charge: Option<GrantCharge>,
        at_budget: bool,
        largest_batch: u64,
        failed: bool,
    ) {
        let (Some(entry), Some(charge)) = (state.workers.get(&worker), charge) else {
            return;
        };
        let pays = entry.can_repay_trial(charge.requests);
        // A trial asks for twice the working size first, in windows as many
        // requests deeper: the work left must repay those, or the trial
        // could not run one and would sit in every later job that short.
        let deeper = |working: u64| {
            let requests = u128::from(working.saturating_mul(2)) * charge.requests as u128
                / u128::from(charge.size_asked.max(1));
            entry.can_repay_trial(usize::try_from(requests).unwrap_or(usize::MAX))
        };
        let budget = self.budgets.for_gpu(&entry.gpu);
        let band = budget.knee_dispersion_in_force();
        let throughput = budget.batch_sizing == BatchSizing::Throughput;
        let metal = state.metal_allocator && entry.gpu != cpu::DEVICE_KEY;
        let shares_ram = state
            .gpus
            .get(&entry.gpu)
            .is_some_and(|gpu| gpu.unified_ram_mb.is_some());
        let gain = match throughput {
            true => THROUGHPUT_GAIN,
            false if shares_ram => SHARED_RAM_GAIN,
            false => 1.0 / KNEE_RATIO,
        };
        let deflated = entry.deflation > 0;
        // Neither a cut by the cold item cap nor a step toward a larger
        // opening target establishes a working size. A shape ceiling or death cap
        // below that target holds the replica, and the size it holds it at
        // is its working size; not a larger one, run before this window
        // set the ceiling.
        let held = Self::batch_ceiling_locked(state, entry)
            .map_or(charge.size_asked, |ceiling| charge.size_asked.min(ceiling));
        let working_up = (entry.has_ram_side() || entry.opening_units > entry.seed_units)
            && charge.unit_budget != held;
        // Unlike the trial cadence, the shape ceiling is not stored.
        let shape_held = shape_ceiling_for(cal_locked(state, entry), entry);
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let Some(cal) = state.calibration.get_mut(&key) else {
            return;
        };
        // A stored working size can be far above the batch that died.
        // Reopen at most one doubling, and prove that size twice before
        // removing the ceiling. A new kill has already reset the wait.
        if failed && cal.death_confirmations > 0 {
            cal.death_cap_units = Some(cal.death_proven_units);
            cal.death_confirmations = 0;
            cal.death_retest_after = RETEST_WINDOWS << cal.death_retests;
        } else if !failed
            && at_budget
            && !charge.squeezed
            && !charge.ram_bound
            && charge.pressure == mps::MemoryPressure::Normal
            && cal.death_cap_units == Some(charge.unit_budget)
        {
            if cal.death_confirmations > 0 {
                cal.death_confirmations -= 1;
                if cal.death_confirmations == 0 {
                    cal.death_cap_units = None;
                }
            } else {
                cal.death_retest_after = cal.death_retest_after.saturating_sub(1);
                if cal.death_retest_after == 0 {
                    // Try a size the model asks for and is allowed: only a
                    // grant of exactly this size lifts the cap.
                    let mut retry = charge
                        .unit_budget
                        .min(cal.max_units_measured)
                        .saturating_mul(RATCHET_FACTOR);
                    if charge.size_asked > charge.unit_budget {
                        retry = retry.min(charge.size_asked);
                    }
                    cal.death_proven_units = charge.unit_budget;
                    cal.death_cap_units = Some(retry);
                    cal.death_confirmations = 2;
                }
            }
        }
        let Some(working) = cal.knee_units.filter(|units| *units > 0) else {
            // The size this replica opens at: not one memory cut, nor one
            // on the way up from a cold start. One input larger than the
            // budget runs whole, and no smaller size could be measured.
            if at_budget && !failed && !charge.squeezed && !charge.ram_bound && !working_up {
                cal.knee_units = Some(charge.unit_budget.max(largest_batch));
            }
            return;
        };
        // The first window at a doubled size ran out of memory or paged.
        if let Some(before) = cal
            .doubled_from
            .filter(|_| charge.unit_budget > working / 2)
        {
            if failed || charge.pressure.paging() {
                cal.knee_units = Some(before);
                cal.doubling_failed = true;
            }
            cal.doubled_from = None;
        }
        if failed || charge.pressure != mps::MemoryPressure::Normal {
            // The trial is over, or put off under memory pressure, where
            // nothing is measured. The working size keeps what the climb
            // had placed.
            if failed {
                cal.room_cut = false;
            }
            let over = if failed { Over::Failed } else { Over::PutOff };
            if Self::end_trial(cal, &key, over) {
                Self::flag_trial_trims_locked(state, &key);
            }
            return;
        }
        // A short job can inherit a pending trial. Keep its progress
        // until there is enough work to resume the probe.
        if !at_budget || (cal.trial.is_some() && !pays) {
            return;
        }
        let mut samples = comparable(&cal.throughput);
        let short_grow = metal && !cal.doubling_failed;
        if short_grow
            && cal.trial.is_none()
            && !deflated
            && !charge.squeezed
            && !charge.ram_bound
            && is_short(&rates_at(&samples, working, working / 2), working)
        {
            // The next trial opens like one from a size nothing measured yet.
            cal.knee_units = Some(working.saturating_mul(2));
            cal.knee_is_local = false;
            cal.doubled_from = Some(working);
            cal.failed_trials = 0;
            cal.shape_held_trials = 0;
            cal.retest_after = 0;
            tracing::debug!(
                model = %key.0,
                gpu = %key.1,
                from_units = working,
                "doubled the size of batches too short to compare"
            );
            return;
        }
        let starts = cal.trial.is_none();
        let mut trial = match cal.trial {
            Some(trial) => Trial {
                windows: trial.windows + 1,
                ..trial
            },
            None if deflated => return,
            // Memory had granted nothing above the working size, and now has.
            None if cal.room_cut
                && pays
                && charge.unit_budget as f64 * SAME_SIZE_RATIO > working as f64 =>
            {
                cal.room_cut = false;
                cal.failed_trials = 0;
                cal.shape_held_trials = 0;
                cal.retest_after = 0;
                // A restart may still be warming its first window. A
                // measured incumbent needs a recheck when room returns.
                let opening =
                    !cal.knee_is_local || rates_at(&samples, working, working / 2).is_empty();
                Trial::start(working, opening)
            }
            None => {
                let own = rates_at(&samples, working, working / 2);
                if quiet_rate(&own, band).is_none() {
                    return;
                }
                cal.retest_after = cal.retest_after.saturating_sub(1);
                if cal.retest_after > 0 || !deeper(working) {
                    return;
                }
                Trial::start(working, !cal.knee_is_local)
            }
        };
        if starts && Self::resume(cal, &samples, working, band, gain) {
            samples = comparable(&cal.throughput);
        }
        trial.largest = trial.largest.max(charge.unit_budget);
        // This window asked for the size the trial is measuring.
        let asked_up = trial.up == Some(charge.size_asked);
        if asked_up {
            // Trimmed by the ratchet, not by memory, to a full batch of the
            // size asked: it ran that size.
            let trimmed = !charge.squeezed
                && !charge.ram_bound
                && charge.unit_budget as f64 >= charge.size_asked as f64 * FULL_BATCH_RATIO;
            trial.granted = match trimmed {
                true => charge.size_asked,
                false => charge.unit_budget,
            };
        }
        let checking = std::mem::take(&mut trial.confirming);
        let step = if checking && charge.size_asked == trial.run && charge.unit_budget != trial.run
        {
            // Room or a ceiling took away a side of the comparison.
            Step::Over
        } else {
            Self::trial_step(
                cal, &key, &mut trial, &samples, asked_up, band, short_grow, gain, throughput,
            )
        };
        cal.trial = Some(trial);
        match step {
            Step::Run(size) => {
                if let Some(trial) = cal.trial.as_mut() {
                    trial.run = size.max(1);
                }
            }
            Step::Over => {
                // The shape ceiling held the working size, so only the
                // smaller size could be measured: the trial lengthens this
                // run's wait, not the stored one.
                let smaller_only = shape_held
                    .is_some_and(|ceiling| ceiling as f64 * SAME_SIZE_RATIO <= working as f64)
                    && cal.trial.is_some_and(|trial| !trial.moved);
                let trim = Self::end_trial(cal, &key, Over::Judged);
                if smaller_only {
                    cal.shape_held_trials = cal.shape_held_trials.saturating_add(1);
                }
                if trim {
                    Self::flag_trial_trims_locked(state, &key);
                }
            }
        }
    }

    /// The queue ran dry with `worker` free: its run ended, or its caller fell
    /// behind. A trial that is on goes on when work returns; what it has
    /// measured is kept for the store, so that a restart goes on with it,
    /// and the pool it grew is released, [`TRIM_DEBOUNCE`] apart at most.
    /// Returns whether a trial is on.
    pub(super) fn note_queue_dry_locked(state: &mut LedgerState, worker: WorkerId) -> bool {
        let Some(entry) = state.workers.get_mut(&worker) else {
            return false;
        };
        entry.requests_since_dry = 0;
        let debounced = entry
            .last_trim_at
            .is_none_or(|at| at.elapsed() >= TRIM_DEBOUNCE);
        let key = (entry.inference_id.clone(), entry.gpu.clone());
        let Some((cal, trial)) = state
            .calibration
            .get_mut(&key)
            .and_then(|cal| cal.trial.map(|trial| (cal, trial)))
        else {
            return false;
        };
        let samples = comparable(&cal.throughput);
        if cal.unfinished != samples {
            cal.unfinished = samples;
            cal.store_due = true;
        }
        let working = cal.knee_units.unwrap_or(0);
        if debounced && trial.largest as f64 * SAME_SIZE_RATIO > working as f64 {
            Self::flag_trial_trim_locked(state, worker);
        }
        true
    }

    /// Take a starting trial up where the last run's was when its queue ran
    /// dry: put what that one had measured before `samples`, this run's.
    /// Only if the working size has a rate again and that has not moved
    /// since, the same inputs; otherwise the stored observations are
    /// dropped. Returns whether the trial goes on from them.
    fn resume(
        cal: &mut ModelCalibration,
        samples: &[(u64, f64)],
        working: u64,
        band: f64,
        gain: f64,
    ) -> bool {
        if cal.unfinished.is_empty() {
            return false;
        }
        let then = rates_at(&cal.unfinished, working, working / 2);
        let now = rates_at(samples, working, working / 2);
        let moved =
            |from, to| clearly_faster(from, to, even(gain), band, CLEAR_ERRORS) == Some(true);
        if quiet_rate(&now, band).is_none() || moved(&then, &now) || moved(&now, &then) {
            cal.unfinished.clear();
            return false;
        }
        for (units, units_per_sec) in cal.unfinished.iter().rev() {
            cal.throughput.push_front(ThroughputSample {
                units: *units,
                units_per_sec: *units_per_sec,
                window: None,
                occupants: 0,
                grew_pool: None,
                warmup: false,
            });
        }
        let over = cal.throughput.len().saturating_sub(KNEE_RING);
        cal.throughput.drain(..over);
        true
    }

    /// Move the working size up to where the `sizes` a trial measured put it
    /// ([`placed`]). Returns the size to observe next when that is undecided.
    fn keep_earned(
        cal: &mut ModelCalibration,
        key: &(String, String),
        trial: &mut Trial,
        sizes: &[(u64, Vec<f64>)],
        band: f64,
        enough: usize,
        gain: f64,
    ) -> Option<u64> {
        let working = cal.knee_units.unwrap_or(0);
        // A size a trial here placed is left on CONFIRM_SAMPLES a side.
        let confirm = match trial.opening {
            true => MIN_KNEE_BUCKET_SAMPLES,
            false => CONFIRM_SAMPLES,
        };
        let earned = match placed(sizes, working, band, enough, confirm, gain) {
            Ok(size) => size,
            Err(next) => return Some(next),
        };
        if earned > working {
            if !trial.opening {
                // Placement may keep an intermediate size within the
                // fastest one's band. Recheck the gain that justified it.
                let best = sizes[fastest(sizes, band, gain)?].0;
                match repeated_gain(&cal.throughput, working, best, gain) {
                    Ok(true) => {}
                    Err(next) if trial.windows < TRIAL_WINDOWS => {
                        trial.confirming = true;
                        return Some(next);
                    }
                    _ => return None,
                }
            }
            let rates_of = |units| {
                let rates = sizes.iter().find(|(size, _)| *size == units);
                summary(rates.map_or(&[][..], |(_, rates)| rates))
            };
            let ((from_rate, from_samples), (rate, samples)) =
                (rates_of(working), rates_of(earned));
            tracing::debug!(
                model = %key.0,
                gpu = %key.1,
                from_units = working,
                units = earned,
                from_rate,
                from_samples,
                rate,
                samples,
                "a larger batch size measured faster and is kept"
            );
            cal.knee_units = Some(earned);
            cal.knee_is_local = true;
            trial.moved = true;
        }
        None
    }

    /// One step of a trial, from what the ring holds after its last window;
    /// `asked_up` when that window asked for the larger size being measured.
    ///
    /// Upward, the trial runs twice the working size, and goes on to the next
    /// doubling only once that has become the working size: it uses no memory
    /// the size it is testing could not keep. For `throughput` it doubles the
    /// size while the last doubling was [`TRIAL_STEP`] faster and memory
    /// granted it in full, and once past a doubling that was not: the next
    /// has to be clearly faster, by that step a doubling, than the last size
    /// that gained; memory that cuts that one ends the climb. It stays within
    /// two doublings of the working size.
    /// After each gain, and when the climb is over, the working size
    /// moves to the smallest size, from itself up to the fastest measured,
    /// that the fastest does not clearly beat by `gain` per doubling
    /// ([`placed`]).
    /// If it has not moved, the trial turns to half the working size, and
    /// moves there while that is clearly [`even`] with the fastest
    /// ([`HOLD_ERRORS`]).
    ///
    /// With `short_grow`, no size is tried whose batches are too short
    /// ([`SHORT_BATCH_MS`]).
    ///
    /// A comparison the observations cannot decide sends the next window to
    /// the side with fewer of them; on [`TRIAL_SAMPLES`] a side, or after
    /// [`TRIAL_WINDOWS`] windows without a verdict, it counts as not shown.
    #[allow(clippy::too_many_arguments)]
    fn trial_step(
        cal: &mut ModelCalibration,
        key: &(String, String),
        trial: &mut Trial,
        samples: &[(u64, f64)],
        mut asked_up: bool,
        band: f64,
        short_grow: bool,
        gain: f64,
        throughput: bool,
    ) -> Step {
        let Some(mut working) = cal.knee_units else {
            return Step::Over;
        };
        // The observations a side from which an undecided comparison counts
        // as not shown: any, once its windows are out.
        let mut enough = match trial.windows >= TRIAL_WINDOWS {
            true => 0,
            false => TRIAL_SAMPLES,
        };
        while let Some(asked) = trial.up {
            let under = asked / 2;
            // The size `asked` has to gain on: the last that gained.
            let gained = if trial.looks_ahead { under / 2 } else { under };
            // Memory granted nothing above `under`.
            let mut blocked = false;
            let sizes = observed(samples, working, trial);
            let (top, top_rates) = sizes.last().expect("the working size");
            let gains = if trial.looks_ahead && trial.granted < asked {
                // Memory cut the look-ahead: the climb is over.
                Some(false)
            } else if (*top as f64) * SAME_SIZE_RATIO <= under as f64 {
                // Nothing observed above `under` yet.
                let cut = asked_up && trial.granted as f64 * SAME_SIZE_RATIO <= under as f64;
                if !cut && enough > 0 {
                    return Step::Run(asked);
                }
                blocked = cut;
                None
            } else {
                let lower_rates = rates_at(samples, gained, gained / 2);
                // The step, for each doubling between the two sizes.
                let step = if throughput { TRIAL_STEP } else { gain };
                let step = worth(step, gained, *top);
                // Past a doubling without a gain, only a clear gain carries
                // the climb on.
                let confirmed = lower_rates.len().min(top_rates.len()) >= CONFIRM_SAMPLES;
                let verdict = if trial.looks_ahead && confirmed {
                    let clear = clearly_faster(&lower_rates, top_rates, step, band, HOLD_ERRORS);
                    Some(clear == Some(true))
                } else {
                    faster(&lower_rates, top_rates, step, band)
                };
                // A full comparison without a gain ends the opening's
                // fast climb. A later gain, even on this trial's look-ahead,
                // needs the same check as leaving a settled size.
                if confirmed && verdict == Some(false) {
                    trial.opening = false;
                }
                match verdict {
                    None if lower_rates.len().min(top_rates.len()) < enough => {
                        return Step::Run(if lower_rates.len() < top_rates.len() {
                            gained
                        } else {
                            asked
                        });
                    }
                    verdict => verdict,
                }
            };
            if gains == Some(true) {
                // What is measured so far may place the working size higher
                // already.
                if let Some(size) = Self::keep_earned(cal, key, trial, &sizes, band, 0, gain) {
                    return Step::Run(size);
                }
                working = cal.knee_units.unwrap_or(working);
            }
            // The next doubling: from a size that was kept. For throughput,
            // after a gain, and once past a doubling that was shown to have
            // none; never past two doublings above the working size.
            let from = if throughput { asked / 2 } else { asked };
            if let Some(gains) = gains
                && trial.granted >= asked
                && (gains || throughput && !trial.looks_ahead)
                && from <= working
            {
                trial.looks_ahead = !gains;
                trial.up = Some(asked.saturating_mul(2));
                trial.granted = u64::MAX;
                asked_up = false;
                trial.windows = 0;
                enough = TRIAL_SAMPLES;
                continue;
            }
            // The climb is over: place the working size.
            if let Some(size) = Self::keep_earned(cal, key, trial, &sizes, band, enough, gain) {
                return Step::Run(size);
            }
            cal.room_cut = blocked && cal.knee_units == Some(under);
            if trial.moved {
                return Step::Over;
            }
            trial.best = match fastest(&sizes, band, 1.0) {
                Some(index) if index > 0 => (sizes[index].0, sizes[index - 1].0),
                _ => (working, working / 2),
            };
            trial.up = None;
            trial.windows = 0;
            enough = TRIAL_SAMPLES;
        }
        loop {
            let smaller = working / 2;
            if smaller == 0 {
                return Step::Over;
            }
            if short_grow && is_short(&rates_at(samples, working, smaller), smaller) {
                return Step::Over;
            }
            let smaller_rates = rates_at(samples, smaller, smaller / 2);
            // No batch of an item larger than `smaller` is one of that
            // size: two windows asked for it ran none, so it cannot be run.
            if smaller_rates.is_empty() && trial.windows >= 2 {
                return Step::Over;
            }
            // The fastest size the trial measured, the working size included.
            let own = rates_at(samples, working, smaller);
            let best = rates_at(samples, trial.best.0, trial.best.1);
            let best_rates = if quiet_rate(&own, band) > quiet_rate(&best, band) {
                trial.best = (working, smaller);
                &own
            } else {
                &best
            };
            let within = share(even(gain), smaller, trial.best.0);
            // The working size is left only on a clear difference.
            let confirmed = smaller_rates.len().min(best_rates.len()) >= CONFIRM_SAMPLES;
            let errors = if confirmed { HOLD_ERRORS } else { CLEAR_ERRORS };
            match clearly_faster(&smaller_rates, best_rates, within, band, errors) {
                Some(false) => {
                    let (from_rate, from_samples) = summary(&own);
                    let (rate, smaller_samples) = summary(&smaller_rates);
                    let (best_rate, best_samples) = summary(best_rates);
                    tracing::debug!(
                        model = %key.0,
                        gpu = %key.1,
                        from_units = working,
                        units = smaller,
                        from_rate,
                        from_samples,
                        rate,
                        samples = smaller_samples,
                        best_units = trial.best.0,
                        best_rate,
                        best_samples,
                        "a smaller batch size measured as fast and is kept"
                    );
                    working = smaller;
                    cal.knee_units = Some(smaller);
                    cal.knee_is_local = true;
                    // Memory granted the size it steps down from.
                    cal.room_cut = false;
                    trial.moved = true;
                    trial.windows = 0;
                    enough = TRIAL_SAMPLES;
                }
                None if smaller_rates.len().min(best_rates.len()) < enough => {
                    return Step::Run(if smaller_rates.len() <= best_rates.len() {
                        smaller
                    } else {
                        trial.best.0
                    });
                }
                _ => return Step::Over,
            }
        }
    }

    /// End the trial, if one is on, and drop the observations of every size
    /// but the working size. A trial that moved the working size, or was put
    /// off, is followed by the next after [`RETEST_WINDOWS`] windows. One
    /// that left it in place, or failed, doubles that wait; left in place by
    /// its measurements, an opening size becomes the stored size. Returns
    /// whether the pool is now larger than the working size needs.
    fn end_trial(cal: &mut ModelCalibration, key: &(String, String), over: Over) -> bool {
        let Some(trial) = cal.trial.take() else {
            return false;
        };
        let working = cal.knee_units.unwrap_or(0);
        // What the trial measured at the working size and at its fastest
        // size, before the other sizes are dropped.
        let samples = comparable(&cal.throughput);
        let measured = ladder(&samples, working.max(1), trial.largest);
        let (rate, rate_samples) = summary(&measured[0].1);
        let (best_units, (best_rate, best_samples)) = measured
            .iter()
            .map(|(size, rates)| (*size, summary(rates)))
            .filter(|(_, (rate, _))| rate.is_some())
            .max_by(|a, b| {
                a.1.0
                    .partial_cmp(&b.1.0)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .unwrap_or((working, (rate, rate_samples)));
        if over == Over::PutOff {
            cal.retest_after = RETEST_WINDOWS;
        } else if over == Over::Judged && trial.moved {
            cal.failed_trials = 0;
            cal.shape_held_trials = 0;
            cal.retest_after = RETEST_WINDOWS;
        } else {
            cal.retest_after = RETEST_WINDOWS << cal.failed_trials.min(RETEST_MAX_DOUBLINGS);
            cal.failed_trials = cal.failed_trials.saturating_add(1);
            cal.knee_is_local |= over == Over::Judged;
        }
        // The next trial measures the sizes next to the working size afresh,
        // and a restart has nothing to go on with.
        cal.throughput
            .retain(|sample| is_size(sample.units, working, working / 2));
        cal.unfinished.clear();
        tracing::info!(
            model = %key.0,
            gpu = %key.1,
            units = working,
            moved = trial.moved,
            largest_units = trial.largest,
            rate,
            rate_samples,
            best_units,
            best_rate,
            best_samples,
            retest_after_windows = cal.retest_after,
            "a batch size trial is over"
        );
        trial.largest as f64 * SAME_SIZE_RATIO > working as f64
    }
}
