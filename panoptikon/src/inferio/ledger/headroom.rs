//! Budget arithmetic: external usage, limit, headroom, the effective margin
//! and the contention share. All figures are MiB.

use super::*;

/// The part of free host RAM a GPU replica's batch may use where the reserve
/// leaves less: one eighth. Must match `LOW_RAM_SHARE` in `packing.py`.
const LOW_RAM_SHARE: i128 = 8;

/// Allocated MiB one unit is designed to cost: the registry's seed budget
/// per seed batch, exact only for a model whose seed was measured.
fn design_mb_per_unit(entry: &WorkerEntry) -> f64 {
    SEED_BUDGET_MB as f64 / entry.seed_units.max(1) as f64
}

/// A second price line for growth beyond the measured range. Metal
/// may need a fresh heap there. An early fit on a discrete GPU may
/// still be biased by a one-time allocation in the smallest batch.
#[derive(Debug, Clone, Copy, PartialEq)]
struct GrowthFloor {
    measured: u64,
    fixed_mb: u64,
    mb_per_unit: f64,
}

impl GrowthFloor {
    fn cost(self, units: u64) -> f64 {
        if units > self.measured {
            self.fixed_mb as f64 + units as f64 * self.mb_per_unit
        } else {
            0.0
        }
    }
}

/// How a batch is priced before the model's cost is fitted: by what its
/// batches measured on this device, and until one measured growth, by what
/// its seed was sized for.
pub(super) struct PreFitPrice<'a> {
    growth: Option<GrowthFloor>,
    /// CPU resident growth already in the footprint. A GPU pool is
    /// credited separately, in driver MiB, when splitting headroom.
    resident_mb: u64,
    cpu_burst_per_unit: f64,
    /// Pool growth per MiB a batch allocates.
    margin: f64,
    /// `(units, allocated MiB)` of the batch sizes measured, smallest first.
    measured: Vec<(u64, f64)>,
    /// Full CPU high-water ring, including sizes excluded from the slope.
    cpu_samples: Option<&'a VecDeque<FitSample>>,
    /// The rise between the two largest sizes, or the seed's design
    /// figure with fewer than two sizes. A flat or falling pair can
    /// price smaller batches but cannot justify free growth.
    per_unit: f64,
    extra_per_unit: f64,
}

impl PreFitPrice<'_> {
    /// Two batch sizes of this model measured growth on this device, so
    /// [`Self::per_unit`] is a measured rise, not the design figure.
    pub(super) fn has_measured_rise(&self) -> bool {
        self.measured.len() >= 2
    }

    /// Only shrink a reservation within observed sizes. With one sample a
    /// shorter queue or item cap can still use the entire measured price.
    /// Keep a pressure-limited share intact until we see a second size.
    pub(super) fn measured_cost_mb(&self, units: u64, content_limited: bool) -> Option<u64> {
        let &(largest, _) = self.measured.last()?;
        if units > largest {
            // A smaller CPU batch may have undercut this size. Do not
            // project the older price onto new sizes, but its positive
            // high-water mark can still bound a repeat reservation.
            let peak = self
                .cpu_samples?
                .iter()
                .find(|sample| sample.units == units && sample.delta_mb > 0)?;
            return Some(self.charge_mb(units, peak.delta_mb as f64));
        }
        if units < largest && !self.has_measured_rise() {
            return content_limited.then(|| self.cost_mb(largest));
        }
        Some(self.cost_mb(units))
    }

    /// The price of a batch of `units`, rounded up: the largest measured
    /// batch's cost, with [`Self::per_unit`] for each unit more or fewer;
    /// for a smaller batch at least its proportion of that cost; and never
    /// under a batch of at most `units` that was measured.
    fn cost_mb(&self, units: u64) -> u64 {
        let line = match self.measured.last() {
            Some((largest, allocated)) => {
                let fewer = units.min(*largest) as f64 / *largest as f64;
                let slope = if units > *largest {
                    self.extra_per_unit
                } else {
                    self.per_unit
                };
                let line = allocated + (units as f64 - *largest as f64) * slope;
                line.max(allocated * fewer)
            }
            None => units as f64 * self.per_unit,
        };
        self.charge_mb(units, line)
    }

    fn charge_mb(&self, units: u64, line: f64) -> u64 {
        let at_or_below = self.measured.iter().filter(|(size, _)| *size <= units);
        let allocated = at_or_below.map(|(_, mb)| *mb).fold(line, f64::max);
        let growth = self.growth.map_or(0.0, |g| g.cost(units));
        let additional =
            (allocated - self.resident_mb as f64).max(self.cpu_burst_per_unit * units as f64);
        (additional * self.margin).max(growth).ceil() as u64
    }

    /// The largest batch of at most `units` that `mb` covers, or zero
    /// if even the first unit does not fit. The price never falls as the batch grows.
    pub(super) fn units(&self, mb: u64, units: u64) -> u64 {
        let (mut covered, mut over) = (0, units.max(1));
        if self.cost_mb(over) <= mb {
            return over;
        }
        while over - covered > 1 {
            let middle = covered + (over - covered) / 2;
            if self.cost_mb(middle) <= mb {
                covered = middle;
            } else {
                over = middle;
            }
        }
        covered
    }
}

/// What a fitted batch is priced at, in driver MiB: the fit's line times the
/// pool margin.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct FitPrice {
    growth: Option<GrowthFloor>,
    /// The nonnegative intercept less CPU memory already resident.
    /// May be negative internally when the resident set covers part of
    /// the slope too. Only the resulting total is floored at zero.
    fixed_mb: f64,
    pub(super) fixed_allocated_mb: u64,
    mb_per_unit: f64,
    /// Measured temporary allocation, even with the resident credit.
    cpu_burst_per_unit: f64,
}

impl FitPrice {
    pub(super) fn fixed_mb(&self) -> u64 {
        self.fixed_mb.max(0.0) as u64
    }

    pub(super) fn cost(&self, units: u64) -> f64 {
        let fitted = (self.fixed_mb + units as f64 * self.mb_per_unit)
            .max(self.cpu_burst_per_unit * units as f64);
        self.growth.map_or(fitted, |g| fitted.max(g.cost(units)))
    }

    /// [`Self::cost`], rounded up.
    pub(super) fn cost_mb(&self, units: u64) -> u64 {
        self.cost(units).ceil() as u64
    }

    /// The largest batch `mb` covers; 0 when it covers not even one unit.
    pub(super) fn units(&self, mb: u64) -> u64 {
        let fitted = ((mb as f64 - self.fixed_mb) / self.mb_per_unit)
            .floor()
            .max(0.0) as u64;
        if self.cpu_burst_per_unit > 0.0 {
            return fitted.min((mb as f64 / self.cpu_burst_per_unit).floor() as u64);
        }
        self.growth.map_or(fitted, |g| {
            let covered = (mb.saturating_sub(g.fixed_mb) as f64 / g.mb_per_unit).floor() as u64;
            fitted.min(covered.max(g.measured))
        })
    }
}

/// What a device is priced over: other processes' usage, the reserve kept on
/// top of it, the limit they leave, and what the device holds against that
/// limit.
pub(super) struct Side {
    pub(super) external: Option<u64>,
    pub(super) reserve: u64,
    pub(super) rule: &'static str,
    pub(super) limit: u64,
    claims: u64,
}

impl Side {
    /// `limit − claims`, before its floor at zero.
    pub(super) fn overdraft(&self) -> i128 {
        i128::from(self.limit) - i128::from(self.claims)
    }
}

/// Initial and maximum pool margins. Metal can reserve nearly four times
/// its sampled tensor peak. The CPU allocator on the same Mac is separate.
pub(super) fn pool_margins(state: &LedgerState, gpu: &str) -> (f64, f64) {
    if state.metal_allocator && gpu != cpu::DEVICE_KEY {
        (POOL_MARGIN_MAX_MPS, POOL_MARGIN_MAX_MPS)
    } else {
        (POOL_MARGIN_DEFAULT, POOL_MARGIN_MAX_CUDA)
    }
}

impl VramLedger {
    /// Σ footprints of our replicas on `gpu`: what [`Self::external_locked`]
    /// nets off. The pool on every allocator (Metal's included, which does not
    /// return freed pool memory to the OS either); on the CPU device also GPU
    /// replicas' resident sets.
    pub(super) fn footprints_locked(state: &LedgerState, gpu: &str) -> u64 {
        state
            .workers
            .values()
            .map(|entry| entry.footprint_on(gpu))
            .sum()
    }

    /// The other devices sharing this one's host RAM, which would otherwise
    /// grant the same bytes twice: the CPU device, the MPS device and every
    /// APU are peers of each other. None for a GPU with its own memory.
    pub(super) fn ram_domain_peers<'a>(
        state: &'a LedgerState,
        gpu: &'a str,
    ) -> impl Iterator<Item = &'a str> {
        let shares_ram = |device: &GpuLedger| device.unified_ram_mb.is_some();
        let own = state.gpus.get(gpu).is_some_and(shares_ram);
        state
            .gpus
            .iter()
            .filter(move |(key, device)| own && key.as_str() != gpu && shares_ram(device))
            .map(|(key, _)| key.as_str())
    }

    /// What of `mb` held on `peer` is in host RAM: on an APU only what is
    /// above the carve-out it can still use, its footprints plus the VRAM its
    /// reading has free (all of it without a [`GttBasis`]); on any other
    /// device all of it.
    fn in_host_ram(state: &LedgerState, peer: &str, mb: u64) -> u64 {
        let in_carveout = state.gpus.get(peer).and_then(|device| {
            let vram_free = device.free.as_ref()?.vram_free_mb()?;
            let usable = Self::footprints_locked(state, peer).saturating_add(vram_free);
            Some(device.vram_carveout_mb?.min(usable))
        });
        mb.saturating_sub(in_carveout.unwrap_or(0))
    }

    /// `of(peer)` summed over `gpu`'s RAM-domain peers, each as far as it is
    /// [in host RAM](Self::in_host_ram).
    fn peers_in_host_ram_locked(state: &LedgerState, gpu: &str, of: impl Fn(&str) -> u64) -> u64 {
        Self::ram_domain_peers(state, gpu)
            .map(|peer| Self::in_host_ram(state, peer, of(peer)))
            .fold(0, u64::saturating_add)
    }

    /// The footprints a device's free reading nets out: its own, and its
    /// RAM-domain peers' in host RAM, which are in a reading of the RAM they
    /// share and must not be margin-inflated as external.
    fn ours_locked(state: &LedgerState, gpu: &str) -> u64 {
        Self::footprints_locked(state, gpu).saturating_add(Self::peers_in_host_ram_locked(
            state,
            gpu,
            |peer| Self::footprints_locked(state, peer),
        ))
    }

    /// Everything *we* hold against a device: its residents' charges plus the
    /// loads reserved on it.
    fn claims_locked(state: &LedgerState, gpu: &str) -> u64 {
        let reservations = state
            .gpus
            .get(gpu)
            .map(|gpu| gpu.load_reservations.values().copied().sum::<u64>())
            .unwrap_or(0);
        Self::charges_locked(state, gpu).saturating_add(reservations)
    }

    pub(super) fn grants_locked(state: &LedgerState, gpu: &str) -> u64 {
        state
            .workers
            .values()
            .map(|entry| entry.grants_on(gpu))
            .sum()
    }

    /// Σ [`WorkerEntry::charge_on`]: summed per replica, so each one's
    /// pool-growth/grant overlap is netted once.
    pub(super) fn charges_locked(state: &LedgerState, gpu: &str) -> u64 {
        state
            .workers
            .values()
            .map(|entry| entry.charge_on(gpu))
            .fold(0u64, u64::saturating_add)
    }

    /// Split new RAM across waiting CPU workers and GPU workers with
    /// measured host costs. Count no worker that already holds a grant.
    /// Each worker keeps the use of its own resident memory. When only
    /// CPU workers compete, their normal device split handles it.
    fn host_share_locked(
        &self,
        state: &LedgerState,
        requesting: &WorkerEntry,
        headroom: u64,
    ) -> u64 {
        // Compare expected new MiB at the working batch size. A pre-fit
        // CPU worker uses its base as in the device split.
        let appetite = |entry: &WorkerEntry| -> Option<(u64, u64)> {
            let anchor = Self::anchor_locked(state, entry);
            let units = if anchor == 0 {
                entry.seed_units
            } else {
                anchor
            };
            let units = units
                .min(Self::knee_locked(state, entry).unwrap_or(units))
                .max(1);
            if entry.gpu == cpu::DEVICE_KEY {
                return Some(match Self::grant_price_locked(state, entry) {
                    Some(price) => (price.cost_mb(1), price.cost_mb(units)),
                    None => (
                        self.one_unit_appetite_mb_locked(state, entry).ceil() as u64,
                        self.appetite_mb_locked(state, entry).ceil() as u64,
                    ),
                });
            }
            if !entry.has_ram_side() {
                return None;
            }
            let cal = cal_locked(state, entry)?;
            let cost = cal.ram_cost.as_ref()?;
            let credit = entry.ram_growth_mb().saturating_sub(entry.ram_booked_mb());
            let startup = if entry.ram_started {
                0
            } else {
                cal.ram_startup_mb
            };
            let new_mb = |units| {
                cost.booking_mb(units)
                    .saturating_add(startup)
                    .saturating_sub(credit)
            };
            Some((new_mb(1), new_mb(units)))
        };
        let Some((floor, wanted)) = appetite(requesting) else {
            return headroom;
        };
        let extra = wanted.saturating_sub(floor).max(1);
        let mut floors = floor;
        let mut extras = u128::from(extra);
        let mut shared = requesting.has_ram_side();
        for other in state.workers.values() {
            if std::ptr::eq(other, requesting)
                || other.pending_requests == 0
                || !other.grants.is_empty()
            {
                continue;
            }
            if let Some((minimum, cost)) = appetite(other) {
                shared |= other.has_ram_side();
                floors = floors.saturating_add(minimum);
                extras += u128::from(cost.saturating_sub(minimum).max(1));
            }
        }
        if !shared || (floors == floor && extras == u128::from(extra)) {
            return headroom;
        }
        // Keep one unit each when possible. If even that will not fit,
        // fund the first caller that can run one. The rest can wait.
        let remaining = headroom.saturating_sub(floors);
        let part = (u128::from(remaining) * u128::from(extra))
            .checked_div(extras)
            .unwrap_or(0);
        floor.saturating_add(part as u64).min(headroom)
    }

    /// The largest batch, in units, a GPU replica's host RAM admits, and the
    /// MiB per unit it books at; `None` without a RAM side. The room is the
    /// CPU device's headroom (its cap, reserve and other processes' usage,
    /// net of every booking), or [`LOW_RAM_SHARE`] of its free RAM if that is
    /// more, plus this replica's own resident growth no booking claims.
    /// Zero units means the dispatcher must wait. A cold
    /// worker with positive room targets the seed, or twice its largest batch,
    /// under a separate item cap until a measurement supplies a price.
    pub(super) fn ram_ceiling_locked(
        &self,
        state: &LedgerState,
        entry: &WorkerEntry,
    ) -> Option<RamCeiling> {
        if !entry.has_ram_side() {
            return None;
        }
        let margin = self.budgets.for_gpu(cpu::DEVICE_KEY).margin_in_force();
        let side = self.side_locked(state, cpu::DEVICE_KEY, margin);
        let total = state
            .gpus
            .get(cpu::DEVICE_KEY)
            .map_or(0, |cpu| cpu.total_mb);
        let room = total
            .saturating_sub(side.external.unwrap_or(0))
            .min(self.partition_mb(state, cpu::DEVICE_KEY).unwrap_or(total));
        let free = i128::from(room) - i128::from(side.claims);
        let headroom = side.overdraft().max(free / LOW_RAM_SHARE);
        let cal = cal_locked(state, entry);
        let Some(mut cost) = cal.and_then(|cal| cal.ram_cost.clone()) else {
            // A cold worker has no evidence that its first item fits below
            // the reserve. Do not send all such workers out at once.
            let waits = headroom <= 0 || (!entry.ram_started && side.overdraft() <= 0);
            // Text batches can use no measurable host RAM, so a price may
            // never come: allow a doubling of what ran without one.
            let ran = entry.ram_ran_units.saturating_mul(RATCHET_FACTOR);
            return Some(RamCeiling {
                units: if waits { 0 } else { u64::MAX },
                target: if headroom > 0 {
                    entry.seed_units.max(ran).max(1)
                } else {
                    1
                },
                cost: None,
                ran_units: entry.ram_ran_units,
            });
        };
        // Before its first batch a replica will add start-up memory as well.
        if !entry.ram_started {
            cost.startup_mb = cal.map_or(0, |cal| cal.ram_startup_mb);
        }
        let credit = entry.ram_growth_mb().saturating_sub(entry.ram_booked_mb());
        let room = (headroom + i128::from(credit)).max(0) as f64;
        let share = self.host_share_locked(state, entry, headroom.max(0) as u64);
        let own = room.min(share.saturating_add(credit) as f64);
        // The first window reuses another worker's measurements. Let its
        // variable cost miss high without spending the host reserve. Keep
        // the booking itself at the observed price, including startup.
        let spendable = if !entry.ram_started && cost.fitted {
            cost.fixed_cost_mb()
                + (own - cost.fixed_cost_mb()).max(0.0) / (1.0 + UNCONFIRMED_MARGIN_BONUS)
        } else {
            own
        };
        let mut target = cost.units_within(spendable);
        // A stored GPU working size can jump straight from a handful of
        // cheap pages to hundreds. When a worker retains the pages, the
        // early growth samples can be only a small fraction of a page's
        // cost. Allow one seed or a doubling from what actually ran here.
        // A batch reusing held memory also counts towards that progress,
        // even though it could not supply a larger peak.
        if credit > 0 {
            let measured = cost.measured_units.max(entry.ram_ran_units);
            target = target.min(
                entry
                    .seed_units
                    .max(measured.saturating_mul(RATCHET_FACTOR)),
            );
        }
        let units = if cost.booking_mb(1) as f64 > room {
            0
        } else if entry.unit == CostUnit::Item || (spendable == room && credit == 0) {
            target
        } else {
            cost.units_within(room)
        };
        Some(RamCeiling {
            units,
            target,
            cost: Some(cost),
            ran_units: entry.ram_ran_units,
        })
    }

    /// Items per batch for a replica whose (model, GPU) RAM cost is unknown,
    /// unbooked, or measured at one size, booked at that size's estimate
    /// ([`WorkerEntry::item_cap`]): an estimate that is wrong for costlier
    /// inputs then costs at most a capped batch. After two measured sizes
    /// only a recent host allocation failure can keep the cap in force.
    pub(super) fn item_cap_locked(state: &LedgerState, entry: &WorkerEntry) -> Option<u32> {
        let cal = cal_locked(state, entry);
        let cold = entry.item_cap.filter(|_| {
            cal.and_then(|cal| cal.ram_cost.as_ref())
                .is_none_or(|cost| !cost.fitted)
        });
        let backoff = cal.and_then(|cal| cal.host_backoff).map(|(cap, _)| cap);
        cold.into_iter().chain(backoff).min()
    }

    /// `external = max(0, total − free − Σ footprints)`; the clamp keeps
    /// sampling skew from inventing headroom. `None` with no free reading.
    /// On a Metal allocator with a [`RamBasis`] the sum is taken in the RAM
    /// domain (`hw.memsize − available`) and not clipped to the device total.
    /// On a GPU that spills to system RAM, while its free reading is below
    /// [`DEFAULT_RESERVE_CAP_MB`] or credited for a departure it is at least
    /// its value at the last pool refresh that was neither, since our pool
    /// may then be partly off the card.
    pub(super) fn external_locked(&self, state: &LedgerState, gpu: &str) -> Option<u64> {
        let measured = Self::measured_external_locked(state, gpu)?;
        let gpu_ledger = state.gpus.get(gpu)?;
        let full = gpu_ledger
            .free
            .as_ref()
            .is_some_and(|sample| sample.free_mb < DEFAULT_RESERVE_CAP_MB);
        if (full || gpu_ledger.free_adjusted_at.is_some()) && self.budgets.spills_to_ram(gpu) {
            return Some(measured.max(gpu_ledger.external_before_full_mb.unwrap_or(0)));
        }
        Some(measured)
    }

    /// [`Self::external_locked`] from the current reading alone.
    pub(super) fn measured_external_locked(state: &LedgerState, gpu: &str) -> Option<u64> {
        let gpu_ledger = state.gpus.get(gpu)?;
        let sample = gpu_ledger.free.as_ref()?;
        let ours = Self::ours_locked(state, gpu);
        if state.metal_allocator
            && let Some(ram) = sample.ram
        {
            return Some(
                ram.total_mb
                    .saturating_sub(ram.available_mb)
                    .saturating_sub(ours),
            );
        }
        Some(
            gpu_ledger
                .total_mb
                .saturating_sub(sample.free_mb)
                .saturating_sub(ours),
        )
    }

    /// `hw.memsize` on a Metal allocator: from the freshest free reading's
    /// [`RamBasis`], or the inventory's when there is no reading; `None`
    /// otherwise.
    fn ram_domain_locked(state: &LedgerState, gpu_ledger: &GpuLedger) -> Option<u64> {
        state
            .metal_allocator
            .then(|| match &gpu_ledger.free {
                Some(sample) => sample.ram.map(|ram| ram.total_mb),
                None => gpu_ledger.unified_ram_mb,
            })
            .flatten()
    }

    pub(super) fn limit_locked(&self, state: &LedgerState, gpu: &str) -> u64 {
        self.limit_with_margin_locked(state, gpu, self.budgets.for_gpu(gpu).margin_in_force())
    }

    /// The side `gpu` is priced on: on an APU whose reading carries its
    /// [`GttBasis`], whichever of [`Self::gtt_side_locked`] and
    /// [`Self::shared_side_locked`] leaves less headroom; on any other device
    /// its only side.
    pub(super) fn side_locked(&self, state: &LedgerState, gpu: &str, margin: f64) -> Side {
        let mut side = self.shared_side_locked(state, gpu, margin);
        let mut gtt = self.gtt_side_locked(state, gpu, margin);
        if let Some(cap) = self.partition_mb(state, gpu) {
            // Reserve inside the partition as well as over physical memory.
            // Keep the reserve of the tighter limit for health and logging.
            let apply = |side: &mut Side, ram_floor: u64| {
                let (mut reserve, mut rule) =
                    self.gpu_reserve(state, gpu, side.external.unwrap_or(0), margin, cap);
                if ram_floor > reserve {
                    (reserve, rule) = (ram_floor, RESERVE_RULE_RAM_FLOOR);
                }
                let limit = cap.saturating_sub(reserve);
                if limit < side.limit {
                    side.limit = limit;
                    side.reserve = reserve;
                    side.rule = rule;
                }
            };
            // The APU's carve-out is usable even when no RAM is free.
            let floor = Self::host_ram_mb_locked(state, gpu).map_or(0, |ram| {
                let carveout = state.gpus[gpu].vram_carveout_mb.unwrap_or(0);
                cpu::ram_reserve_mb(ram.min(cap.saturating_sub(carveout)))
            });
            apply(&mut side, floor);
            if let Some(gtt) = &mut gtt {
                apply(gtt, 0);
            }
        }
        match gtt {
            Some(gtt) if gtt.overdraft() < side.overdraft() => gtt,
            _ => side,
        }
    }

    fn partition_mb(&self, state: &LedgerState, gpu: &str) -> Option<u64> {
        let total = state.gpus.get(gpu)?.total_mb;
        let fraction = self
            .budgets
            .for_gpu(gpu)
            .cap_fraction
            .filter(|f| f.is_finite())?;
        Some((total as f64 * fraction.clamp(0.0, 1.0)).floor() as u64)
    }

    /// An APU's VRAM and GTT: its total (carve-out plus GTT) over its VRAM
    /// and GTT free, under the GPU's reserve. Only its own memory is in it.
    /// `None` without a [`GttBasis`].
    fn gtt_side_locked(&self, state: &LedgerState, gpu: &str, margin: f64) -> Option<Side> {
        let device = state.gpus.get(gpu)?;
        let (gtt_free, _) = device.free.as_ref()?.apu_free_mb()?;
        let external = device
            .total_mb
            .saturating_sub(gtt_free)
            .saturating_sub(Self::footprints_locked(state, gpu));
        let (reserve, rule) = self.gpu_reserve(state, gpu, external, margin, device.total_mb);
        Some(Side {
            external: Some(external),
            reserve,
            rule,
            limit: self.limit_over_locked(state, gpu, None, external.saturating_add(reserve), 0),
            claims: Self::claims_locked(state, gpu),
        })
    }

    /// What `gpu` is priced over together with its RAM-domain peers: their
    /// memory in host RAM is netted from its external usage and their charges
    /// there come off its room. On an APU whose reading carries its
    /// [`GttBasis`] that room is the RAM behind it: carve-out plus
    /// [`Self::host_ram_mb_locked`], over VRAM free plus the RAM the OS could
    /// deliver, of which the reserve withholds at most that RAM. Elsewhere
    /// the device's own reading.
    pub(super) fn shared_side_locked(&self, state: &LedgerState, gpu: &str, margin: f64) -> Side {
        // An APU's (room, external usage, deliverable RAM).
        let apu = state.gpus.get(gpu).and_then(|device| {
            let room = device
                .vram_carveout_mb?
                .saturating_add(Self::host_ram_mb_locked(state, gpu)?);
            let sample = device.free.as_ref()?;
            let (_, ram_free) = sample.apu_free_mb()?;
            let external = room
                .saturating_sub(ram_free)
                .saturating_sub(Self::ours_locked(state, gpu));
            Some((room, external, sample.gtt?.ram_available_mb))
        });
        let (room, external) = match apu {
            Some((room, external, _)) => (Some(room), Some(external)),
            None => (None, self.external_locked(state, gpu)),
        };
        let (reserve, rule) = self.reserve_locked(state, gpu, external.unwrap_or(0), margin);
        let withheld = apu.map_or(reserve, |(_, _, ram)| reserve.min(ram));
        let taken = external.unwrap_or(0).saturating_add(withheld);
        let peers =
            Self::peers_in_host_ram_locked(state, gpu, |peer| Self::claims_locked(state, peer));
        Side {
            external,
            reserve,
            rule,
            limit: self.limit_over_locked(state, gpu, room, taken, peers),
            claims: Self::claims_locked(state, gpu),
        }
    }

    /// The reserve withheld on top of external usage, and its rule:
    /// [`Self::gpu_reserve`], and on a device whose memory is host RAM
    /// ([`Self::host_ram_mb_locked`]) never below [`cpu::ram_reserve_mb`] of
    /// that RAM, whatever the margin.
    pub(super) fn reserve_locked(
        &self,
        state: &LedgerState,
        gpu: &str,
        external: u64,
        margin: f64,
    ) -> (u64, &'static str) {
        let (reserve, rule) = self.gpu_reserve(
            state,
            gpu,
            external,
            margin,
            state.gpus.get(gpu).map_or(0, |device| device.total_mb),
        );
        let floor = Self::host_ram_mb_locked(state, gpu).map_or(0, cpu::ram_reserve_mb);
        if reserve < floor {
            (floor, RESERVE_RULE_RAM_FLOOR)
        } else {
            (reserve, rule)
        }
    }

    /// `ceil(external × margin)`. Only when the user set no margin for this
    /// GPU it is capped at [`DEFAULT_RESERVE_CAP_MB`], on a GPU other than
    /// Apple's at least [`DEFAULT_RESERVE_FLOOR_FRACTION`] of the card (that
    /// cap at most), and exactly the cap on a GPU that spills to system RAM.
    /// A margin of 0 reserves nothing. See docs/batch-calibration-design.md,
    /// "The reserve, and why an unset margin is not the same as
    /// `margin = 0.10`".
    fn gpu_reserve(
        &self,
        state: &LedgerState,
        gpu: &str,
        external: u64,
        margin: f64,
        total_mb: u64,
    ) -> (u64, &'static str) {
        let budget = self.budgets.for_gpu(gpu);
        let raw = ((external as f64) * margin.max(0.0)).ceil().max(0.0) as u64;
        // Any GPU but Apple's: there the limit is in RAM, with its own rules.
        let floored = gpu != cpu::DEVICE_KEY && !state.metal_allocator;
        if !budget.reserve_is_capped() {
            (raw, RESERVE_RULE_USER_MARGIN)
        } else if self.budgets.spills_to_ram(gpu) && margin > 0.0 {
            (DEFAULT_RESERVE_CAP_MB, RESERVE_RULE_FLAT_DEFAULT)
        } else {
            let capped = raw.min(DEFAULT_RESERVE_CAP_MB);
            let card_floor = if floored && margin > 0.0 {
                ((total_mb as f64 * DEFAULT_RESERVE_FLOOR_FRACTION) as u64)
                    .min(DEFAULT_RESERVE_CAP_MB)
            } else {
                0
            };
            if card_floor > capped {
                (card_floor, RESERVE_RULE_GPU_FLOOR)
            } else {
                (capped, RESERVE_RULE_CAPPED_DEFAULT)
            }
        }
    }

    /// The host RAM behind a device that allocates from it directly: the CPU
    /// device, an APU and, on a Metal allocator, the MPS device. An APU's is
    /// the RAM the OS manages (its carve-out excluded) within the CPU
    /// device's total, which the cgroup limit bounds; without a CPU device
    /// the former alone.
    pub(super) fn host_ram_mb_locked(state: &LedgerState, gpu: &str) -> Option<u64> {
        let device = state.gpus.get(gpu)?;
        if gpu == cpu::DEVICE_KEY {
            Some(device.total_mb)
        } else if let Some(carveout) = device.vram_carveout_mb {
            let os_ram = device.unified_ram_mb?.saturating_sub(carveout);
            let bound = state.gpus.get(cpu::DEVICE_KEY).map(|cpu| cpu.total_mb);
            Some(bound.map_or(os_ram, |bound| os_ram.min(bound)))
        } else if state.metal_allocator {
            device.unified_ram_mb
        } else {
            None
        }
    }

    /// `limit` under a given margin: the GPU's own, or a model's widened one
    /// ([`Self::effective_margin_locked`]).
    fn limit_with_margin_locked(&self, state: &LedgerState, gpu: &str, margin: f64) -> u64 {
        self.side_locked(state, gpu, margin).limit
    }

    /// The limit over `room` (by default the device's own) less `taken`
    /// (external usage and the reserve) and `peers` (the RAM-domain peers'
    /// charges in host RAM), at least 0. At most the device total. An explicit
    /// partition is checked separately.
    fn limit_over_locked(
        &self,
        state: &LedgerState,
        gpu: &str,
        room: Option<u64>,
        taken: u64,
        peers: u64,
    ) -> u64 {
        let Some(gpu_ledger) = state.gpus.get(gpu) else {
            return 0;
        };
        let total = gpu_ledger.total_mb;
        // The room is in `external`'s domain (`hw.memsize` on Metal); `total`
        // stays the allocator's ceiling over it.
        let room = room
            .or_else(|| Self::ram_domain_locked(state, gpu_ledger))
            .unwrap_or(total);
        room.saturating_sub(taken).saturating_sub(peers).min(total)
    }

    /// The machine's capacity for a load on a device whose memory is host RAM:
    /// its total less [`cpu::ram_reserve_mb`], whatever other processes hold.
    /// An APU's is the smaller of its total (carve-out plus GTT) and its
    /// carve-out plus that RAM less the reserve.
    pub(super) fn refusal_room_locked(&self, state: &LedgerState, gpu: &str) -> u64 {
        let device = state.gpus.get(gpu);
        let ram = Self::host_ram_mb_locked(state, gpu);
        let room = device
            .and_then(|gpu| gpu.vram_carveout_mb)
            .zip(ram)
            .map(|(carveout, ram)| carveout.saturating_add(ram));
        let reserve = ram.map_or(0, cpu::ram_reserve_mb);
        let limit = self.limit_over_locked(state, gpu, room, reserve, 0);
        self.partition_mb(state, gpu)
            .map_or(limit, |cap| limit.min(cap))
    }

    pub(super) fn headroom_locked(&self, state: &LedgerState, gpu: &str) -> u64 {
        self.headroom_with_margin_locked(state, gpu, self.budgets.for_gpu(gpu).margin_in_force())
    }

    fn headroom_with_margin_locked(&self, state: &LedgerState, gpu: &str, margin: f64) -> u64 {
        self.overdraft_with_margin_locked(state, gpu, margin).max(0) as u64
    }

    /// Headroom before its floor at zero ([`Side::overdraft`] of
    /// [`Self::side_locked`], may be negative). The limit is net of the
    /// RAM-domain peers' charges in host RAM, which is where the shared room
    /// of a Mac or an APU host is enforced.
    pub(super) fn overdraft_with_margin_locked(
        &self,
        state: &LedgerState,
        gpu: &str,
        margin: f64,
    ) -> i128 {
        self.side_locked(state, gpu, margin).overdraft()
    }

    /// The margin one model's windows are priced under: the GPU's margin plus
    /// an increment while the fit is unconfirmed ([`UNCONFIRMED_MARGIN_BONUS`];
    /// permanent for a degraded cost dimension) or scattered (residual / base,
    /// at most [`MAX_RESIDUAL_MARGIN`]). Only the increment is clamped, at
    /// [`MAX_MARGIN_INCREMENT`].
    pub(super) fn effective_margin_locked(&self, state: &LedgerState, entry: &WorkerEntry) -> f64 {
        let base = self.budgets.for_gpu(&entry.gpu).margin_in_force();
        let cal = cal_locked(state, entry);
        let confirmed = cal.is_some_and(|cal| {
            cal.local_samples >= LOCAL_CONFIRMATION_SAMPLES
                && cal
                    .samples
                    .front()
                    .is_some_and(|first| cal.samples.iter().any(|point| point.units != first.units))
        });
        let mut increment = if entry.degraded || !confirmed {
            UNCONFIRMED_MARGIN_BONUS
        } else {
            0.0
        };
        if let (Some(fit), Some(base_mb)) = (cal.and_then(|cal| cal.fit), entry.base_mb)
            && base_mb > 0
            && fit.residual_mb.is_finite()
        {
            increment += (fit.residual_mb / base_mb as f64).clamp(0.0, MAX_RESIDUAL_MARGIN);
        }
        base + increment.clamp(0.0, MAX_MARGIN_INCREMENT)
    }

    pub(super) fn anchor_locked(state: &LedgerState, entry: &WorkerEntry) -> u64 {
        cal_locked(state, entry)
            .map(|cal| cal.max_units_measured)
            .unwrap_or(0)
    }

    /// The working batch size of this (model, GPU), measured here or seeded
    /// ([`ModelCalibration::knee_units`]); `None` until one is set.
    pub(super) fn knee_locked(state: &LedgerState, entry: &WorkerEntry) -> Option<u64> {
        cal_locked(state, entry)
            .and_then(|cal| cal.knee_units)
            .filter(|knee| *knee > 0)
    }

    /// The batch ceiling in force for this replica ([`batch_ceiling_for`]).
    pub(super) fn batch_ceiling_locked(state: &LedgerState, entry: &WorkerEntry) -> Option<u64> {
        batch_ceiling_for(cal_locked(state, entry), entry)
    }

    pub(super) fn fit_locked(state: &LedgerState, entry: &WorkerEntry) -> Option<FitSnapshot> {
        cal_locked(state, entry).and_then(|cal| cal.fit)
    }

    /// The reserved/allocated ratio this process observed for this (model,
    /// GPU) at its largest pool-growing batch, raised by [`OOM_MARGIN_STEP`]
    /// for each [`ModelCalibration::oom_margin_steps`] and clamped to
    /// the allocator's bounds ([`pool_margins`]). Runtime-only: the ratio does
    /// not reproduce across processes.
    pub(super) fn pool_margin_locked(state: &LedgerState, entry: &WorkerEntry) -> f64 {
        let (initial, maximum) = pool_margins(state, &entry.gpu);
        let cal = cal_locked(state, entry);
        let observed = cal
            .and_then(|cal| {
                cal.margin_ring
                    .iter()
                    .max_by_key(|(units, _)| *units)
                    .map(|(_, ratio)| *ratio)
            })
            .filter(|ratio| ratio.is_finite())
            .unwrap_or(initial)
            .clamp(POOL_MARGIN_MIN, maximum);
        let steps = cal.map_or(0, |cal| cal.oom_margin_steps);
        // Only the correction for a proven shortfall can survive a
        // restart. Do not compound it with a new process's initial ratio.
        let floor = cal
            .and_then(|cal| cal.device_margin)
            .and_then(DeviceMargin::floor)
            .unwrap_or(POOL_MARGIN_MIN);
        (observed * OOM_MARGIN_STEP.powi(i32::try_from(steps).unwrap_or(i32::MAX)))
            .max(floor)
            .min(maximum)
    }

    fn metal_growth_locked(
        state: &LedgerState,
        entry: &WorkerEntry,
        slope: f64,
    ) -> Option<GrowthFloor> {
        if !state.metal_allocator || entry.gpu == cpu::DEVICE_KEY {
            return None;
        }
        let cal = cal_locked(state, entry)?;
        let largest = cal
            .samples
            .iter()
            .filter(|s| s.units > 0 && s.delta_mb > 0)
            .max_by_key(|s| s.units)?;
        let peak = largest.delta_mb as f64 / largest.units as f64;
        let held_mb = entry.free_pool_mb();
        let measured = cal
            .margin_ring
            .iter()
            .map(|(units, _)| *units)
            .max()
            .unwrap_or(0);
        // A 12-item WD-ViT batch held 1144 MiB while tensor samples
        // ranged from 193 to 600 MiB. Doubling needed 4196 MiB. Allow
        // up to twice the observed driver cost per unit for growth
        // even when a short-lived allocation escaped the sampler.
        let driver = if measured > 0 {
            2.0 * held_mb as f64 / measured as f64
        } else {
            0.0
        };
        Some(GrowthFloor {
            // A larger tensor may need a fresh heap. Cancel the share's
            // pool credit only beyond the measured range.
            fixed_mb: held_mb,
            measured,
            mb_per_unit: (slope.max(peak) * POOL_MARGIN_MAX_MPS).max(driver),
        })
    }

    /// One anomalous first measurement affects at least half the
    /// pairwise slopes until there are five sizes. Before then, when
    /// growing beyond the largest size, also price the rise between
    /// the two largest sizes. Never extrapolate it faster than the
    /// whole cost per unit at the larger size.
    fn fitted_growth_locked(
        state: &LedgerState,
        entry: &WorkerEntry,
        fit: FitSnapshot,
        margin: f64,
    ) -> Option<GrowthFloor> {
        if entry.gpu == cpu::DEVICE_KEY {
            return None;
        }
        if state.metal_allocator {
            return Self::metal_growth_locked(state, entry, fit.slope_mb_per_unit);
        }
        let cal = cal_locked(state, entry)?;
        if !cal.fit_is_local || !(MIN_FIT_SAMPLES..5).contains(&cal.samples.len()) {
            return None;
        }
        let samples = cal.samples.iter().filter(|s| s.units > 0 && s.delta_mb > 0);
        let largest = samples.clone().max_by_key(|s| s.units)?;
        let prior = samples
            .filter(|s| s.units < largest.units)
            .max_by_key(|s| s.units)?;
        let rise = largest.delta_mb.saturating_sub(prior.delta_mb) as f64
            / (largest.units - prior.units) as f64;
        let whole = largest.delta_mb as f64 / largest.units as f64;
        let slope = rise.min(whole);
        if slope <= fit.slope_mb_per_unit {
            return None;
        }
        Some(GrowthFloor {
            measured: largest.units,
            fixed_mb: ((largest.delta_mb as f64 - largest.units as f64 * slope) * margin).ceil()
                as u64,
            mb_per_unit: slope * margin,
        })
    }

    /// A CPU process can hold part of a previous batch's allocations
    /// above the fitted intercept. Only credit that memory after a clean
    /// batch ran with it already resident and measured its additional
    /// allocations. An RSS jump alone says nothing about reuse.
    fn cpu_burst_locked(entry: &WorkerEntry) -> Option<CpuBurst> {
        entry
            .cpu_burst
            .filter(|burst| entry.reserved_mb == Some(burst.resident_mb))
    }

    /// What a grant is priced at: the fit's intercept (at least 0) plus its
    /// allocated-memory slope per unit, both times the pool margin. The
    /// whole line is measured over the level at load, so what the replica
    /// holds in use ([`WorkerEntry::growth_in_use_mb`], on the CPU device)
    /// is in its footprint and taken off before the margin. `None`
    /// exactly when [`Self::pricing_fit_locked`] is.
    pub(super) fn grant_price_locked(state: &LedgerState, entry: &WorkerEntry) -> Option<FitPrice> {
        let margin = Self::pool_margin_locked(state, entry);
        Self::pricing_fit_locked(state, entry).map(|fit| {
            let live = entry.live_device_growth_mb.min(entry.pool_growth_mb());
            let fixed = fit.intercept_mb.max(live as f64) - entry.growth_in_use_mb() as f64;
            let burst =
                Self::cpu_burst_locked(entry).filter(|burst| fixed < 0.0 && burst.already_resident);
            FitPrice {
                growth: Self::fitted_growth_locked(state, entry, fit, margin),
                fixed_mb: if burst.is_some() {
                    fixed
                } else {
                    fixed.max(0.0)
                } * margin,
                fixed_allocated_mb: if entry.gpu == cpu::DEVICE_KEY {
                    0
                } else {
                    fixed.ceil() as u64
                },
                mb_per_unit: fit.slope_mb_per_unit * margin,
                cpu_burst_per_unit: burst.map_or(0.0, |burst| burst.per_unit_mb * margin),
            }
        })
    }

    /// [`Self::fit_locked`] with a positive slope, the only kind admission may
    /// price with; anything else is treated as pre-fit. `/health` reports the
    /// stored fit regardless.
    pub(super) fn pricing_fit_locked(
        state: &LedgerState,
        entry: &WorkerEntry,
    ) -> Option<FitSnapshot> {
        Self::fit_locked(state, entry).filter(|fit| fit.slope_mb_per_unit > 0.0)
    }

    /// The contention appetite in MiB: the price of `min(anchor, knee, what
    /// the card affords)` units, or the model's `base` pre-fit.
    pub(super) fn appetite_mb_locked(&self, state: &LedgerState, entry: &WorkerEntry) -> f64 {
        let anchor = match Self::knee_locked(state, entry) {
            Some(knee) => Self::anchor_locked(state, entry).min(knee),
            None => Self::anchor_locked(state, entry),
        };
        match Self::grant_price_locked(state, entry) {
            Some(price) if anchor > 0 => {
                let affordable = price.units(self.limit_locked(state, &entry.gpu));
                let units = anchor.min(affordable.max(1));
                price.cost(units).max(1.0)
            }
            _ => entry.base_mb.unwrap_or(SEED_BATCH_FLOOR_MB).max(1) as f64,
        }
    }

    /// What one unit of this model costs: its fitted price, or pre-fit a
    /// lower bound ([`PRE_FIT_ONE_UNIT_BASE_DIVISOR`]). A window with less
    /// room than this cannot run at all.
    pub(super) fn one_unit_appetite_mb_locked(
        &self,
        state: &LedgerState,
        entry: &WorkerEntry,
    ) -> f64 {
        match Self::grant_price_locked(state, entry) {
            Some(price) => price.cost(1).max(1.0),
            None => (entry.base_mb.unwrap_or(0) / PRE_FIT_ONE_UNIT_BASE_DIVISOR)
                .max(SEED_BATCH_FLOOR_MB) as f64,
        }
    }

    /// Replicas whose memory counts against `gpu`'s room: its residents and
    /// the loads in flight on it, on the CPU device also GPU replicas that
    /// book host RAM there, and the same for its RAM-domain peers.
    fn replicas_locked(state: &LedgerState, gpu: &str) -> u64 {
        let on = |device: &str| {
            let residents = state
                .workers
                .values()
                .filter(|entry| {
                    entry.unit != CostUnit::None
                        && (entry.gpu == device
                            || (device == cpu::DEVICE_KEY && entry.has_ram_side()))
                })
                .count();
            let loads = state
                .gpus
                .get(device)
                .map_or(0, |gpu| gpu.load_reservations.len());
            (residents + loads) as u64
        };
        on(gpu) + Self::ram_domain_peers(state, gpu).map(on).sum::<u64>()
    }

    /// [`PreFitPrice`] for this replica's (model, device). A batch that
    /// measured no growth is no measurement, and neither is one that a
    /// smaller batch has since undercut per unit. The larger one may
    /// include startup overhead. A CPU repeat can use that peak to bound
    /// its own reservation without projecting it onto larger batches.
    pub(super) fn pre_fit_price_locked<'a>(
        state: &'a LedgerState,
        entry: &WorkerEntry,
    ) -> PreFitPrice<'a> {
        let cal = cal_locked(state, entry);
        let samples: Vec<&FitSample> = cal
            .into_iter()
            .flat_map(|cal| &cal.samples)
            .filter(|sample| sample.units > 0 && sample.delta_mb > 0)
            .collect();
        // The ring holds one peak per size, oldest first. A small drop
        // per unit can be input variation or MiB rounding. Only discard
        // a larger size as startup overhead after a drop beyond both.
        let undercut = |index: usize, sample: &FitSample| {
            samples[index + 1..].iter().any(|later| {
                let prior = sample.delta_mb as f64 / sample.units as f64;
                let current = later.delta_mb as f64 / later.units as f64;
                later.units < sample.units && prior - current > (0.05 * prior).max(1.0)
            })
        };
        let mut measured: Vec<(u64, f64)> = samples
            .iter()
            .enumerate()
            .filter(|(index, sample)| !undercut(*index, sample))
            .map(|(_, sample)| (sample.units, sample.delta_mb as f64))
            .collect();
        measured.sort_by_key(|(units, _)| *units);
        let per_unit = match measured[..] {
            [.., (below, less), (largest, most)] => {
                ((most - less) / (largest - below) as f64).max(0.0)
            }
            _ => design_mb_per_unit(entry),
        };
        let burst = Self::cpu_burst_locked(entry).filter(|_| !measured.is_empty());
        let extra_per_unit = if per_unit > 0.0 {
            per_unit
        } else {
            design_mb_per_unit(entry)
        };
        PreFitPrice {
            growth: Self::metal_growth_locked(state, entry, extra_per_unit),
            resident_mb: burst.map_or(0, |_| entry.growth_in_use_mb()),
            cpu_burst_per_unit: burst.map_or(0.0, |burst| burst.per_unit_mb),
            margin: Self::pool_margin_locked(state, entry),
            measured,
            cpu_samples: cal
                .filter(|_| entry.gpu == cpu::DEVICE_KEY)
                .map(|cal| &cal.samples),
            per_unit,
            extra_per_unit,
        }
    }

    /// The size a pre-fit batch cut to `units` runs at. A batch cut to the
    /// same size in every window never gives the fit the
    /// [`MIN_FIT_SAMPLES`] sizes it needs, so while fewer are measured it is
    /// the largest size of at most `units` not measured yet; `units` if all
    /// are.
    pub(super) fn cut_size_locked(state: &LedgerState, entry: &WorkerEntry, units: u64) -> u64 {
        let measured = cal_locked(state, entry).map(|cal| &cal.samples);
        let Some(measured) = measured.filter(|samples| samples.len() < MIN_FIT_SAMPLES) else {
            return units;
        };
        let unmeasured = |size: &u64| !measured.iter().any(|sample| sample.units == *size);
        (1..=units).rev().find(unmeasured).unwrap_or(units)
    }

    /// Whether another replica holds a reservation on `worker`'s device or
    /// its RAM-domain peers.
    pub(super) fn neighbour_reserved_locked(state: &LedgerState, worker: WorkerId) -> bool {
        let Some(requesting) = state.workers.get(&worker) else {
            return false;
        };
        let peers: Vec<&str> = Self::ram_domain_peers(state, &requesting.gpu).collect();
        state.workers.iter().any(|(id, entry)| {
            *id != worker
                && (entry.grants_on(&requesting.gpu) > 0
                    || peers.iter().any(|peer| entry.grants_on(peer) > 0))
        })
    }

    /// Do not immediately reclaim the entire card from a pre-fit
    /// neighbour still running an underfunded one-unit window. With only
    /// one size measured it also needs the next unit to learn its cost.
    /// A peer's existing grant or pool already funds part of this price.
    fn joining_room_locked(state: &LedgerState, worker: WorkerId, gpu: &str, pre_fit: bool) -> u64 {
        state
            .workers
            .iter()
            .filter(|(id, peer)| {
                **id != worker
                    && peer.gpu == gpu
                    && peer.pending_requests > 0
                    && (peer.grants.is_empty()
                        || peer
                            .grants
                            .values()
                            .any(|grant| grant.squeezed && grant.unit_budget == 1))
                    && Self::pricing_fit_locked(state, peer).is_none()
            })
            .map(|(_, peer)| {
                let price = Self::pre_fit_price_locked(state, peer);
                let units = if matches!(price.measured.as_slice(), [(1, _)]) {
                    2
                } else if pre_fit {
                    // The ordinary pre-fit split already protects other
                    // cold starts. Only a stuck single size needs more.
                    return 0;
                } else {
                    1
                };
                price
                    .cost_mb(units)
                    .saturating_sub(peer.reusable_pool_mb().max(peer.grants_mb()))
            })
            .fold(0_u64, u64::saturating_add)
    }

    /// Contention split among hungry workers (pending requests, no grant
    /// held): appetite-weighted shares with a floor of one seed batch each,
    /// the floors shrunk pro-rata when they oversubscribe. The requester alone
    /// is credited its own [`WorkerEntry::free_pool_mb`] on top.
    ///
    /// Pre-fit the share is the reservation. Beside other replicas
    /// ([`Self::replicas_locked`]) it is at most an equal part of the
    /// headroom, so the first to ask leaves room for the others, and with
    /// what the replica holds at least the price of a batch of `units`
    /// ([`PreFitPrice`]).
    pub(super) fn share_locked(
        &self,
        state: &LedgerState,
        worker: WorkerId,
        signed_headroom: i128,
        units: u64,
    ) -> Share {
        let Some(requesting) = state.workers.get(&worker) else {
            return Share {
                mb: 0,
                room: 0,
                floor: 0,
                floor_sum: 0,
            };
        };
        let headroom = signed_headroom.max(0) as u64;
        let credit = requesting.free_pool_mb();
        let own_room = (signed_headroom + i128::from(credit)).clamp(0, i128::from(u64::MAX)) as u64;
        let hungry: Vec<&WorkerEntry> = state
            .workers
            .iter()
            .filter(|(id, entry)| {
                entry.gpu == requesting.gpu
                    && (**id == worker || (entry.pending_requests > 0 && entry.grants.is_empty()))
            })
            .map(|(_, entry)| entry)
            .collect();
        let appetite = |entry: &WorkerEntry| -> f64 { self.appetite_mb_locked(state, entry) };
        let floor_mb = |entry: &WorkerEntry| -> u64 {
            match Self::grant_price_locked(state, entry) {
                Some(price) => price.cost_mb(entry.seed_units).max(1),
                None => SEED_BATCH_FLOOR_MB,
            }
        };
        let replicas = Self::replicas_locked(state, &requesting.gpu).max(1);
        let fitted = Self::grant_price_locked(state, requesting);
        let pre_fit = fitted.is_none();
        // Protect one unit for the requesting worker too. A model with no
        // pending demand claims nothing from another model's grant.
        let available = if replicas > 1 && requesting.gpu != cpu::DEVICE_KEY {
            let own = fitted
                .map_or_else(
                    || Self::pre_fit_price_locked(state, requesting).cost_mb(1),
                    |price| price.cost_mb(1),
                )
                .saturating_sub(credit);
            let joining = Self::joining_room_locked(state, worker, &requesting.gpu, pre_fit);
            headroom.saturating_sub(joining.min(headroom.saturating_sub(own)))
        } else {
            headroom
        };
        let available = if requesting.gpu == cpu::DEVICE_KEY {
            available.min(self.host_share_locked(state, requesting, headroom))
        } else {
            available
        };
        // (equal part, the batch's price beyond what the replica holds).
        let bounds = (pre_fit && replicas > 1).then(|| {
            let cost = Self::pre_fit_price_locked(state, requesting).cost_mb(units);
            let part = headroom / replicas;
            let growth = cost.saturating_sub(credit);
            // Without a competing reservation an unmeasured replica runs
            // its seed regardless. Only split its price when it can shrink.
            if growth <= part || !Self::neighbour_reserved_locked(state, worker) {
                return (part, growth);
            }
            // One unit still runs on a zero-byte grant. Leave idle peers
            // room for one seed-priced unit each, up to an equal share.
            let peers = state
                .workers
                .iter()
                .filter(|(id, entry)| {
                    **id != worker
                        && entry.unit != CostUnit::None
                        && entry.gpu == requesting.gpu
                        && entry.grants.is_empty()
                })
                .map(|(_, entry)| {
                    let unit = (design_mb_per_unit(entry) * pool_margins(state, &entry.gpu).0)
                        .ceil() as u64;
                    unit.saturating_sub(entry.free_pool_mb()).min(part)
                })
                .sum::<u64>();
            (part, growth.min(headroom.saturating_sub(peers)))
        });
        let reserved = |split: u64, floor: u64| -> u64 {
            let share = match bounds {
                Some((part, cost)) => split.min(part).max(cost),
                None => split,
            };
            share.max(floor).min(available)
        };
        // Sole claimant: the whole headroom is its split, but the floor is
        // still reported for the squeeze test.
        if hungry.len() <= 1 {
            let floor = floor_mb(requesting);
            return Share {
                mb: reserved(headroom, floor)
                    .saturating_add(credit)
                    .min(own_room),
                room: own_room,
                floor,
                floor_sum: floor,
            };
        }
        let total_appetite: f64 = hungry.iter().map(|entry| appetite(entry)).sum();
        let mut share = if total_appetite > 0.0 {
            ((headroom as f64) * appetite(requesting) / total_appetite).floor() as u64
        } else {
            headroom / hungry.len() as u64
        };
        let floor_sum = hungry
            .iter()
            .map(|entry| floor_mb(entry))
            .fold(0_u64, u64::saturating_add);
        let mut floor = floor_mb(requesting);
        if floor_sum > headroom && floor_sum > 0 {
            floor = ((u128::from(floor) * u128::from(headroom)) / u128::from(floor_sum)) as u64;
        }
        share = reserved(share, floor);
        Share {
            // The credit is added after the split, never divided among others.
            mb: share.saturating_add(credit).min(own_room),
            room: own_room,
            floor,
            floor_sum,
        }
    }
}
