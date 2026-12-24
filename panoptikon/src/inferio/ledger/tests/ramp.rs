//! The batch size: growing only on a measured gain, the ratchet, deflation.
use super::*;

/// Four requests carry 64 units here. Neither the unit budget nor the
/// count of individual model inputs is the number of source requests. The
/// trial's first windows ask for twice the size, as many requests deeper,
/// and the work left must repay [`PROBE_PAYBACK_WINDOWS`] of those.
#[test]
fn payback_counts_requests_and_resets_the_fallback_at_a_dry_queue() {
    const REQUESTS: usize = 4;
    let threshold = PROBE_PAYBACK_WINDOWS * 2 * REQUESTS as u64;
    let probes = |hint, dry_every| {
        let (ledger, handle, admission) = ramping_from_seed(64);
        admission.note_remaining_items(hint);
        for window in 1..=64 {
            let token = admission
                .request_grant(u64::MAX, None, REQUESTS, 0)
                .unwrap();
            let units = token.grant().unit_budget;
            handle.lock().unwrap().record_measurements(vec![
                measurement(units, 0, units * 10 + 100),
                warm_batch(units, 100.0),
                warm_batch(units, 100.0),
            ]);
            token.finish(WindowOutcome::Responded { oom: None });
            if ledger.trial_for_test("g/a", GPU).0.is_some() {
                return true;
            }
            if window % dry_every == 0 {
                admission.note_demand(0);
            }
        }
        false
    };
    assert!(!probes(Some(0), 64));
    assert!(!probes(Some(threshold - 1), 64));
    assert!(probes(Some(threshold), 1));
    assert!(!probes(None, 2 * PROBE_PAYBACK_WINDOWS - 1));
    assert!(probes(None, 2 * PROBE_PAYBACK_WINDOWS));
}

/// With a rate that rises the batch size doubles per window, and the ratchet
/// caps it at RATCHET_FACTOR x the largest locally measured batch, so growth
/// stops when the measured range stops extending.
#[test]
fn a_size_that_earns_the_next_doubles_and_the_ratchet_bounds_it() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    // Each window measures a batch the size of its grant.
    for expected in [4, 8, 16] {
        let granted = measured_window(&handle, &admission, expected);
        assert_eq!(granted, expected);
    }
    assert_eq!(ledger.health()[0].workers[0].max_units_measured, 16);

    // A window granted 32 with only 8 units of work in hand: the measured
    // range does not extend.
    let granted = measured_window(&handle, &admission, 8);
    assert_eq!(granted, 32);
    assert_eq!(
        ledger.health()[0].workers[0].max_units_measured,
        16,
        "the anchor tracks the largest batch that ran, and 8 < 16"
    );
    // The ratchet pins the budget to 2 x 16.
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(
        token.grant().unit_budget,
        32,
        "2x the largest measured clean priced batch (16)"
    );
}

/// A larger batch size is earned on measured evidence, not on the mere
/// absence of bad news.
#[test]
fn clean_windows_without_measurements_do_not_grow_the_batch() {
    let ledger = ledger(1_000_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 900_000, 0);
    for _ in 0..40 {
        clean_window(&admission);
    }
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(
        token.grant().unit_budget,
        4,
        "40 measurement-free windows earn nothing"
    );
    assert_eq!(ledger.health()[0].workers[0].knee_units, None);
}

/// Deflation halves on a negative sample and CLEAN_WINDOWS_TO_RESTORE clean
/// windows restore one doubling; a negative sample never feeds the fit or
/// advances the ratchet.
#[test]
fn deflation_halves_and_clean_windows_restore() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    for expected in [4, 8, 16, 32] {
        assert_eq!(measured_window(&handle, &admission, expected), expected);
    }
    let anchor_before = ledger.health()[0].workers[0].max_units_measured;
    let samples_before = fit_sample_count(&ledger);
    assert_eq!(anchor_before, 32);
    assert_eq!(samples_before, 4);
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(
        token.grant().unit_budget,
        64,
        "seed 4 << 4 measured windows"
    );
    // An OOM-classified window deflates by one halving.
    token.finish(WindowOutcome::Responded {
        oom: Some(ErrorFrameOom::Prose),
    });
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 32, "halved");
    // A spill is the same signal (the WDDM case, with no OOM).
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            spilled: true,
            ..warm_batch(64, 1.0)
        }]);
    token.finish(WindowOutcome::Responded { oom: None });
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 16, "halved again by the spill");
    assert_eq!(
        ledger.health()[0].workers[0].max_units_measured,
        anchor_before,
        "a spilling batch of 64 units must not become the measured-clean \
         floor the ramp resumes at, or deflation could never take hold"
    );
    assert_eq!(
        fit_sample_count(&ledger),
        samples_before,
        "and its under-stated peak must not drag the fitted slope down: \
         that would be over-admission produced by the anti-over-admission \
         signal itself"
    );
    drop(token);
    // Clean windows buy the halvings back one at a time.
    for _ in 0..CLEAN_WINDOWS_TO_RESTORE {
        clean_window(&admission);
    }
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 32, "one doubling restored");
    drop(token);
    // Deflation bottoms out at a single unit, not at the seed.
    for _ in 0..20 {
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .unwrap()
            .finish(WindowOutcome::Responded {
                oom: Some(ErrorFrameOom::Prose),
            });
    }
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 1, "one unit, and no lower");
}

/// A size that fails again each time it is given back is tried ever less
/// often: a limit the ledger cannot see must not cost a batch in every four.
/// Once it holds, the short wait is back.
#[test]
fn a_size_that_keeps_failing_is_given_back_ever_later() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    for expected in [4, 8, 16, 32] {
        measured_window(&handle, &admission, expected);
    }
    let deflation = || ledger.health()[0].workers[0].deflation;
    let fail = || {
        let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
        token.finish(WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::Prose),
        });
    };
    let windows_until_restored = || {
        (1..)
            .find(|_| {
                clean_window(&admission);
                deflation() == 0
            })
            .unwrap()
    };
    for wait in [3, 6, 12, 24, 48, 48] {
        fail();
        assert_eq!(deflation(), 1);
        assert_eq!(windows_until_restored(), wait);
    }
    for _ in 0..48 {
        clean_window(&admission);
    }
    fail();
    assert_eq!(windows_until_restored(), 3, "the size held for as long");
}

/// The counter stops at `ceil(log2(budget)) + 1`, one level past what
/// takes the budget to a single unit.
#[test]
fn the_deflation_counter_is_capped_at_what_takes_the_budget_to_one() {
    assert_eq!(deflation_cap(1, 1), 1, "already at one unit");
    assert_eq!(deflation_cap(8, 4), 4, "3 halvings reach 1, plus the spare");
    assert_eq!(deflation_cap(1024, 8), 11);
    assert_eq!(
        deflation_cap(1000, 8),
        11,
        "ceil, not floor: 1000 needs 10 halvings to reach 1"
    );
    assert_eq!(
        deflation_cap(0, 64),
        7,
        "no anchor yet, so the seed is the budget's scale"
    );

    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    for expected in [4, 8, 16, 32] {
        assert_eq!(measured_window(&handle, &admission, expected), expected);
    }
    // Anchor 32, seed 4: five halvings reach one unit, six is the cap.
    for _ in 0..50 {
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .unwrap()
            .finish(WindowOutcome::Responded {
                oom: Some(ErrorFrameOom::Prose),
            });
    }
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(worker.deflation, deflation_cap(32, 4));
    assert_eq!(worker.deflation, 6);
    assert_eq!(worker.unit_budget, 1);

    // And that is what makes recovery finite: six clean-window trios, not fifty.
    for _ in 0..(CLEAN_WINDOWS_TO_RESTORE * 6) {
        clean_window(&admission);
    }
    assert_eq!(ledger.health()[0].workers[0].deflation, 0);
}

/// Wall time repays a level as clean windows do, for a replica whose traffic
/// stopped after a fault storm deflated it.
#[test]
fn deflation_is_also_repaid_by_elapsed_time() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    for expected in [4, 8, 16, 32] {
        assert_eq!(measured_window(&handle, &admission, expected), expected);
    }
    for _ in 0..3 {
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .unwrap()
            .finish(WindowOutcome::Responded {
                oom: Some(ErrorFrameOom::Prose),
            });
    }
    assert_eq!(ledger.health()[0].workers[0].deflation, 3);

    // Not yet: a level is repaid per whole interval, never a fraction.
    ledger.age_deflation_clock_for_test(
        admission.worker_id(),
        DEFLATION_REPAY_SECS - Duration::from_secs(1),
    );
    assert_eq!(ledger.health()[0].workers[0].deflation, 3);

    ledger.age_deflation_clock_for_test(admission.worker_id(), Duration::from_secs(1));
    assert_eq!(
        ledger.health()[0].workers[0].deflation,
        2,
        "one interval, one level, with no window in sight"
    );

    // A long idle gap repays every level it owes, not one.
    ledger.age_deflation_clock_for_test(admission.worker_id(), DEFLATION_REPAY_SECS * 5);
    assert_eq!(ledger.health()[0].workers[0].deflation, 0);
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 64, "back to the full budget");
}

/// Only time with no window granted repays: two failed windows and a clean
/// one, each taking two intervals, leave two levels.
#[test]
fn time_with_a_window_granted_repays_no_deflation() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    for expected in [4, 8, 16, 32] {
        assert_eq!(measured_window(&handle, &admission, expected), expected);
    }
    for oom in [Some(ErrorFrameOom::Prose), Some(ErrorFrameOom::Prose), None] {
        let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
        ledger.age_deflation_clock_for_test(admission.worker_id(), DEFLATION_REPAY_SECS * 2);
        token.finish(WindowOutcome::Responded { oom });
    }
    assert_eq!(ledger.health()[0].workers[0].deflation, 2);
}

/// The window **target** repays deflation before reading the counter, since
/// the grant path repays too late to size an idle replica's next window.
#[test]
fn the_window_target_repays_deflation_before_it_reads_the_counter() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    for expected in [4, 8, 16, 32] {
        assert_eq!(measured_window(&handle, &admission, expected), expected);
    }
    for _ in 0..3 {
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .unwrap()
            .finish(WindowOutcome::Responded {
                oom: Some(ErrorFrameOom::Prose),
            });
    }
    assert_eq!(
        admission.window_target_units(),
        8 * WINDOW_DEPTH_MULTIPLIER,
        "three halvings off a budget of 64"
    );

    // Five intervals of idleness.
    ledger.age_deflation_clock_for_test(admission.worker_id(), DEFLATION_REPAY_SECS * 5);
    assert_eq!(
        admission.window_target_units(),
        64 * WINDOW_DEPTH_MULTIPLIER,
        "every level owed, repaid at the first question asked"
    );
}

/// Deflation lives on the [`WorkerEntry`], so a respawn starts undeflated.
#[test]
fn a_respawned_replica_starts_undeflated() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    measured_window(&handle, &admission, 4);
    for _ in 0..3 {
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .unwrap()
            .finish(WindowOutcome::Responded {
                oom: Some(ErrorFrameOom::Prose),
            });
    }
    assert_eq!(ledger.health()[0].workers[0].deflation, 3);
    drop(admission);

    let handle = loaded(Some(1000), Some(0));
    let respawned = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    assert_eq!(
        ledger.health()[0].workers[0].deflation,
        0,
        "the deflation died with the process that earned it"
    );
    assert_eq!(
        ledger.health()[0].workers[0].max_units_measured,
        4,
        "while the (model, GPU) ratchet anchor, which is not per replica, \
         survives it"
    );
    drop(respawned);
}

/// Aborted windows teach nothing: no growth, no deflation.
#[test]
fn aborted_windows_do_not_move_the_batch_size() {
    let ledger = ledger(100_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .unwrap();
    for _ in 0..3 {
        admission
            .request_grant(u64::MAX, None, 1, 0)
            .unwrap()
            .finish(WindowOutcome::Aborted);
    }
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 4, "still at the seed");
}

/// A window whose worker absorbed an out-of-memory in its own halving loop
/// still returns 200: `max_units_measured` takes the window's clean batch,
/// `max_units_measured_here` (the only figure stored) does not, and the
/// absorbed batch contributes to neither.
#[test]
fn an_absorbed_oom_splits_the_ratchet_anchor_from_the_persisted_one() {
    let profiles = Arc::new(FakeProfiles::default());
    let ledger = ledger_with(100_000, no_margin(), &profiles);
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(8), &handle, None)
        .unwrap();
    push_memory(&handle, 90_000, 0);
    // One clean window at the seed: both anchors reach 8, and 8 is stored.
    assert_eq!(measured_window(&handle, &admission, 8), 8);
    assert_eq!(anchors(&ledger, "g/a", GPU), (8, 8));
    assert_eq!(stored_anchor(&profiles), 8);

    // A window that ran a 16-unit batch clean and absorbed an OOM in a second
    // batch. HTTP 200, `Responded { oom: None }`.
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let granted = token.grant().unit_budget;
    assert_eq!(granted, 16, "the next size");
    handle.lock().unwrap().record_measurements(vec![
        measurement(16, 0, 10 * 16 + 100),
        BatchMeasurement {
            oom: true,
            ..measurement(16, 0, 10 * 16 + 100)
        },
    ]);
    token.finish(WindowOutcome::Responded { oom: None });

    assert_eq!(
        anchors(&ledger, "g/a", GPU),
        (16, 8),
        "the ratchet anchor took the window's clean batch; the \
         persistable one did not, because `clean_window` is false"
    );
    assert_eq!(
        stored_anchor(&profiles),
        8,
        "so the store row stays at the first clean window's size"
    );
    // The same window deflated the replica.
    assert_eq!(ledger.health()[0].workers[0].deflation, 1);
    assert!(ledger.health()[0].workers[0].unit_budget < 16);
}

/// Every window with an absorbed OOM is negative, so a run made only of them
/// deflates the budget to 1 rather than carrying it away from the stored
/// anchor.
#[test]
fn a_run_of_absorbed_ooms_deflates_instead_of_ramping() {
    let profiles = Arc::new(FakeProfiles::default());
    let ledger = ledger_with(1_000_000, no_margin(), &profiles);
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(8), &handle, None)
        .unwrap();
    push_memory(&handle, 900_000, 0);
    assert_eq!(measured_window(&handle, &admission, 8), 8);
    let mut highest = 0;
    for _ in 0..40 {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let granted = token.grant().unit_budget;
        highest = highest.max(granted);
        handle.lock().unwrap().record_measurements(vec![
            measurement(granted, 0, 10 * granted + 100),
            BatchMeasurement {
                oom: true,
                ..measurement(granted, 0, 10 * granted + 100)
            },
        ]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    assert_eq!(highest, 16, "one size above the seed, and never again");
    assert_eq!(
        ledger.health()[0].workers[0].unit_budget,
        1,
        "40 negative windows halve the budget to the floor"
    );
    assert_eq!(anchors(&ledger, "g/a", GPU), (16, 8));
    assert_eq!(stored_anchor(&profiles), 8);
}

/// A fresh (model, GPU) row has no anchor, so the ratchet does not apply and
/// the whole registry seed (192) is granted; a first window the queue sized
/// at 8 stores 8 and clamps everything after to 2 x 8.
#[test]
fn a_large_seed_grants_it_all_and_stores_the_first_windows_size() {
    let profiles = Arc::new(FakeProfiles::default());
    let ledger = ledger_with(1_000_000, no_margin(), &profiles);
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(192), &handle, None)
        .unwrap();
    push_memory(&handle, 900_000, 0);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(
        token.grant().unit_budget,
        192,
        "no anchor yet, so no ratchet ceiling: the whole seed"
    );
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![measurement(8, 0, 180)]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(anchors(&ledger, "g/a", GPU), (8, 8));
    assert_eq!(stored_anchor(&profiles), 8);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(
        token.grant().unit_budget,
        16,
        "and from here the ratchet holds it at 2 x 8"
    );
}

/// An item-priced model whose items are too large for one window: the byte
/// wall closes every window short of its budget. The machine records the
/// size it reached and the store gets a row, but no working size is set.
#[test]
fn a_byte_closed_window_records_its_anchor_without_earning_a_step() {
    let byte_closed = |profiles: &Arc<FakeProfiles>, byte_bound: bool| {
        let ledger = ledger_with(100_000, no_margin(), profiles);
        let handle = loaded(Some(1000), Some(0));
        let admission = ledger
            .register_worker("g/a", item_cost(8), &handle, None)
            .unwrap();
        push_memory(&handle, 90_000, 0);
        for _ in 0..6 {
            let token = admission
                .request_grant_byte_bound(
                    WindowUnits {
                        total: 4,
                        largest: 1,
                        next: 0,
                    },
                    None,
                    1,
                    4,
                    byte_bound,
                )
                .expect("granted");
            assert_eq!(
                token.grant().unit_budget,
                4,
                "four units is all that fits, against a seed of 8"
            );
            handle
                .lock()
                .unwrap()
                .record_measurements(vec![measurement(4, 0, 140)]);
            token.finish(WindowOutcome::Responded { oom: None });
        }
        (ledger, admission)
    };
    let profiles = Arc::new(FakeProfiles::default());
    let (ledger, _admission) = byte_closed(&profiles, true);
    assert_eq!(
        anchors(&ledger, "g/a", GPU),
        (4, 4),
        "the persistable anchor is what this GPU ran"
    );
    assert_eq!(stored_anchor(&profiles), 4, "and the store holds it");
    assert_eq!(
        ledger.health()[0].workers[0].knee_units,
        None,
        "no window ran at its budget"
    );

    // The same window cut by the queue, not the wall, records nothing.
    let starved = Arc::new(FakeProfiles::default());
    let (starved_ledger, _admission) = byte_closed(&starved, false);
    assert_eq!(
        anchors(&starved_ledger, "g/a", GPU),
        (4, 0),
        "a starved window records no local anchor"
    );
}

/// One clean window of [`WINDOW_DEPTH_MULTIPLIER`] batches at the granted
/// budget, the last `warm_at(units)` of them on an already-grown pool.
/// Returns the budget it ran at.
fn window_leaving_warm(
    handle: &TelemetryHandle,
    admission: &Admission,
    warm_at: impl Fn(u64) -> usize,
    rate_at: impl Fn(u64) -> f64,
) -> u64 {
    admission.note_remaining_items(Some(u64::MAX));
    queued_window_leaving_warm(handle, admission, u64::MAX, warm_at, rate_at)
}

/// The same window with only `window_units` of work behind it.
fn queued_window_leaving_warm(
    handle: &TelemetryHandle,
    admission: &Admission,
    window_units: u64,
    warm_at: impl Fn(u64) -> usize,
    rate_at: impl Fn(u64) -> f64,
) -> u64 {
    let token = admission
        .request_grant(window_units, None, 1, 0)
        .expect("granted");
    let granted = token.grant().unit_budget;
    let depth = WINDOW_DEPTH_MULTIPLIER as usize;
    let warm = warm_at(granted).min(depth);
    let pool = 10 * granted + 100;
    let batches = (0..depth)
        .map(|index| {
            let base = if index + warm < depth {
                measurement(granted, 0, pool)
            } else {
                measurement(granted, pool, pool)
            };
            BatchMeasurement {
                duration_ms: Some(granted as f64 * 1000.0 / rate_at(granted)),
                ..base
            }
        })
        .collect();
    handle.lock().unwrap().record_measurements(batches);
    token.finish(WindowOutcome::Responded { oom: None });
    granted
}

/// The first window index at which each distinct budget was granted.
fn first_reached(budgets: &[u64]) -> Vec<(u64, usize)> {
    let mut seen: Vec<(u64, usize)> = Vec::new();
    for (index, units) in budgets.iter().enumerate() {
        if !seen.iter().any(|(size, _)| size == units) {
            seen.push((*units, index + 1));
        }
    }
    seen
}

thread_local! {
    /// This thread's captured log lines while [`logs_from`] is running.
    static CAPTURED_LOG: std::cell::RefCell<Option<Vec<u8>>> =
        const { std::cell::RefCell::new(None) };
}

/// A writer that keeps what the capturing thread logs and drops the rest.
#[derive(Clone, Copy, Default)]
struct ThreadLog;

impl std::io::Write for ThreadLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        CAPTURED_LOG.with(|slot| {
            if let Some(log) = slot.borrow_mut().as_mut() {
                log.extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ThreadLog {
    type Writer = ThreadLog;

    fn make_writer(&'a self) -> ThreadLog {
        *self
    }
}

/// Everything `body` logs at INFO on this thread, and what it returned.
fn logs_from<T>(body: impl FnOnce() -> T) -> (T, String) {
    install_ask_every_event();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(ThreadLog)
        .finish();
    CAPTURED_LOG.with(|slot| *slot.borrow_mut() = Some(Vec::new()));
    let out = tracing::subscriber::with_default(subscriber, body);
    let log = CAPTURED_LOG
        .with(|slot| slot.borrow_mut().take())
        .unwrap_or_default();
    (out, String::from_utf8_lossy(&log).into_owned())
}

/// A store holding a working size of 31 over anchor 64 sizes the first
/// window at 31; only a trial goes above it.
#[test]
fn a_resume_is_sized_by_the_stored_working_size_not_the_stored_anchor() {
    let profiles = Arc::new(FakeProfiles {
        seed: Some(ProfileSeed {
            knee_units: Some(31),
            ..seeded_anchor(64, true)
        }),
        ..FakeProfiles::default()
    });
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1_000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(4), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1_000);
    ledger.ingest_all_for_test();
    let mut budgets = Vec::new();
    for _ in 0..80 {
        budgets.push(window_leaving_warm(
            &handle,
            &admission,
            |_| 2,
            |units| ladder_rate(&CLIP_M3_MAX, units),
        ));
    }
    assert_eq!(
        budgets.first().copied(),
        Some(31),
        "the stored working size opens the resume: {:?}",
        first_reached(&budgets)
    );
    assert_eq!(
        budgets.last().copied(),
        Some(15),
        "half of it is within 2.5 % of CLIP's best rate, a quarter is not"
    );
    assert_eq!(
        budgets.iter().copied().max(),
        Some(62),
        "trials of 62 units, and nothing wider: {:?}",
        first_reached(&budgets)
    );
}

/// Items over half the budget and under [`FULL_BATCH_RATIO`] of it: no batch
/// reaches the floor, so only a batch with no room for the next item counts
/// as a window at its budget and feeds the throughput ring.
#[test]
fn a_batch_with_no_room_for_the_next_item_counts_as_full() {
    // 1 048 576-pixel images against a 2 000 000-pixel budget; the same
    // shape as 8 192-token texts, two per batch, against 21 000 tokens.
    let image = 1_048_576;
    let window = |next_over_budget: bool, window_units: u64| {
        let (ledger, handle, admission) = ramping_from_seed(2_000_000);
        let token = admission
            .request_grant(window_units, None, 1, 0)
            .expect("granted");
        assert_eq!(token.grant().unit_budget, 2_000_000.min(window_units));
        handle.lock().unwrap().record_measurements(vec![
            BatchMeasurement {
                next_over_budget,
                ..measurement(image, 0, 110)
            },
            BatchMeasurement {
                next_over_budget,
                ..warm_batch(image, 100.0)
            },
            // The window's last batch: the queue ran out, never flagged.
            warm_batch(image, 100.0),
        ]);
        token.finish(WindowOutcome::Responded { oom: None });
        let worker = &ledger.health()[0].workers[0];
        (worker.knee_units, worker.throughput_samples)
    };
    assert_eq!(
        window(false, u64::MAX),
        (None, 0),
        "1 048 576 of 2 000 000 is below the floor"
    );
    assert_eq!(window(true, u64::MAX), (Some(2_000_000), 2));
    assert_eq!(
        window(true, 1_900_000).0,
        None,
        "a window the queue sized still sets no working size"
    );
}

/// A window cut for time holds whole requests, so less than its one batch,
/// and leaves one waiting. It is a full window, not one of a short queue.
#[test]
fn a_window_cut_for_time_counts_as_full() {
    for (next, working) in [(0, None), (700_000, Some(2_000_000))] {
        let (ledger, handle, admission) = ramping_from_seed(2_000_000);
        let units = WindowUnits {
            total: 1_400_000,
            largest: 700_000,
            next,
        };
        let token = admission
            .request_grant_byte_bound(units, None, 1, 0, false)
            .expect("granted");
        let batch = measurement(1_400_000, 0, 110);
        handle.lock().unwrap().record_measurements(vec![batch]);
        token.finish(WindowOutcome::Responded { oom: None });
        assert_eq!(ledger.health()[0].workers[0].knee_units, working);
    }
}

/// Below the floor and below a ratchet anchor this GPU never reached cleanly,
/// only a batch with no room for the next item records the size it ran.
#[test]
fn a_batch_with_no_room_for_the_next_item_is_a_size_this_gpu_ran() {
    for (next_over_budget, expected) in [(false, false), (true, true)] {
        let (ledger, handle, admission) = ramping_from_seed(20);
        // 20 units ran clean beside an absorbed OOM: the size this GPU ran
        // does not move, and the ratchet anchor stays above what follows.
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        assert_eq!(token.grant().unit_budget, 20);
        handle.lock().unwrap().record_measurements(vec![
            measurement(20, 0, 300),
            BatchMeasurement {
                oom: true,
                ..measurement(20, 0, 300)
            },
        ]);
        token.finish(WindowOutcome::Responded { oom: None });
        let (ratchet, here) = anchors(&ledger, "g/a", GPU);
        assert_eq!(here, 0);

        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let units = token.grant().unit_budget * 6 / 10;
        assert!(units > 0 && units < ratchet, "{units} of {ratchet}");
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![BatchMeasurement {
                next_over_budget,
                ..measurement(units, 0, 10 * units + 100)
            }]);
        token.finish(WindowOutcome::Responded { oom: None });
        let here = if expected { units } else { 0 };
        assert_eq!(anchors(&ledger, "g/a", GPU), (ratchet, here));
    }
}

/// A queue-sized window sets no working size, but its batches ran at the
/// size they report, so they still feed the throughput ring.
#[test]
fn a_queue_sized_window_sets_no_working_size_and_still_feeds_the_ring() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    // Two units of work in a window that would have been admitted 64.
    for _ in 0..6 {
        queued_window_at_the_rate(&handle, &admission, 2, |units| {
            ladder_rate(&WDVIT_M3_MAX, units)
        });
    }
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(worker.knee_units, None, "no window ran at its budget");
    assert!(worker.throughput_samples > 0);
}
/// On an `nvidia-smi` ledger a **squeezed** window's batches enter the
/// throughput ring.
#[test]
fn a_squeezed_cuda_window_feeds_the_throughput_ring() {
    let ledger = ledger(1_200, no_margin());
    let handle = loaded(Some(1_100), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(8), &handle, None)
        .unwrap();
    push_memory(&handle, 100, 0);
    let token = admission.request_grant(8, None, 1, 0).unwrap();
    assert!(token.grant().squeezed);
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![warm_batch(8, 500.0), measurement(8, 0, 40)]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(ledger.health()[0].workers[0].throughput_samples, 2);
}

/// What a worker reports of its pool around a batch.
#[derive(Clone, Copy)]
enum Pool {
    /// Kept after the batch, as a GPU allocator does.
    Kept,
    /// Grown by each window's batch and released before the next.
    Released,
    /// No pool figures.
    Unreported,
}

/// A replica with a seed of 64 and no profile, 82 MiB per unit, on a card
/// with `room_mb` for its batches, whose windows hold `queued` units: one
/// batch at the budget and a remainder too short to count, as when the
/// caller keeps fewer items in flight than a full window. Returns each
/// window's unit budget and the working size after the last; a batch that
/// needs more than the room panics.
fn one_batch_windows(
    room_mb: u64,
    windows: usize,
    queued: impl Fn(u64) -> u64,
    rate: impl Fn(u64) -> f64,
    pool: Pool,
) -> (Vec<u64>, Option<u64>) {
    one_batch_windows_in(|_| room_mb, windows, queued, rate, pool)
}

/// The same with the room in MiB a function of the window.
fn one_batch_windows_in(
    room_at: impl Fn(usize) -> u64,
    windows: usize,
    queued: impl Fn(u64) -> u64,
    rate: impl Fn(u64) -> f64,
    pool: Pool,
) -> (Vec<u64>, Option<u64>) {
    let total = (0..windows).map(&room_at).max().unwrap_or(0);
    let mut replica = OneBatch::on_a_card_of(total);
    let budgets = (0..windows)
        .map(|window| replica.window(room_at(window), &queued, &rate, pool, None))
        .collect();
    (budgets, replica.ledger.health()[0].workers[0].knee_units)
}

/// The replica of [`one_batch_windows`], its ledger and the pool it holds.
struct OneBatch {
    ledger: Arc<VramLedger>,
    handle: TelemetryHandle,
    admission: Admission,
    held: u64,
}

impl OneBatch {
    const PER_UNIT_MB: u64 = 82;

    fn on_a_card_of(room_mb: u64) -> Self {
        Self::with(room_mb, no_margin())
    }

    fn with(room_mb: u64, budget: VramBudget) -> Self {
        let ledger = ledger(1000 + room_mb, budget);
        let handle = loaded(Some(1000), Some(0));
        let admission = ledger
            .register_worker("g/a", item_cost(64), &handle, None)
            .expect("registers");
        admission.note_remaining_items(Some(u64::MAX));
        Self {
            ledger,
            handle,
            admission,
            held: 0,
        }
    }

    /// One window with `room_mb` for its batches, clean unless it runs out
    /// of memory (`oom`). Returns its unit budget.
    fn window(
        &mut self,
        room_mb: u64,
        queued: impl Fn(u64) -> u64,
        rate: impl Fn(u64) -> f64,
        pool: Pool,
        oom: Option<ErrorFrameOom>,
    ) -> u64 {
        self.ledger
            .record_free_for_test(GPU, room_mb.saturating_sub(self.held));
        let capped = self.admission.window_target_units() / WINDOW_DEPTH_MULTIPLIER;
        let queue = queued(capped);
        let token = self
            .admission
            .request_grant(queue, None, 1, 0)
            .expect("granted");
        let units = token.grant().unit_budget;
        assert!(Self::PER_UNIT_MB * units <= room_mb, "{units} units");
        let batch = |units: u64, held: &mut u64| {
            let need = Self::PER_UNIT_MB * units;
            let before = match pool {
                Pool::Released => 0,
                _ => *held,
            };
            *held = before.max(need);
            let reserved = !matches!(pool, Pool::Unreported);
            BatchMeasurement {
                reserved_before_mb: reserved.then_some(before),
                reserved_after_mb: reserved.then_some(*held),
                peak_reserved_mb: reserved.then_some(*held),
                allocated_before_mb: Some(0),
                peak_allocated_mb: Some(need),
                duration_ms: Some(units as f64 * 1000.0 / rate(units)),
                ..measurement(units, 0, need)
            }
        };
        let full_batches = (queue / units).max(1);
        let mut batches: Vec<BatchMeasurement> = (0..full_batches)
            .map(|_| batch(units, &mut self.held))
            .collect();
        batches.push(batch(units / 2, &mut self.held));
        self.handle.lock().unwrap().record_measurements(batches);
        if matches!(pool, Pool::Released) {
            self.held = 0;
            // Report the release after the last batch. Otherwise the ledger
            // counts its pool as reusable on top of the next free reading.
            push_memory(&self.handle, room_mb, 0);
        }
        token.finish(WindowOutcome::Responded { oom });
        units
    }
}

/// A window's unit queue of one batch and a half at the budget.
fn a_batch_and_a_half(capped: u64) -> u64 {
    capped * 3 / 2
}

/// Units per second at a batch size.
type Rate = fn(u64) -> f64;

/// The windows whose budget was not `size`.
fn windows_off(budgets: &[u64], size: u64) -> Vec<usize> {
    (0..budgets.len())
        .filter(|window| budgets[*window] != size)
        .collect()
}

/// A rate that rises 1.41x a doubling up to 64 units and no further.
fn flat_from_64(units: u64) -> f64 {
    (units.min(64) as f64).sqrt()
}

/// Gaussian noise factors around 1 with relative deviation `sigma`, a fixed
/// sequence per `seed`.
fn noise(seed: u64, sigma: f64) -> impl FnMut() -> f64 {
    let mut bits = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut uniform = move || {
        // xorshift64, mapped to (0, 1).
        bits ^= bits << 13;
        bits ^= bits >> 7;
        bits ^= bits << 17;
        ((bits >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    };
    move || {
        let (u1, u2) = (uniform(), uniform());
        let normal = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
        (1.0 + sigma * normal).max(0.3)
    }
}

/// What decides a comparison of two sizes' rates: twelve observations a
/// side, or fewer when the difference is clear of both sides' scatter.
#[test]
fn a_comparison_takes_twelve_observations_a_side_or_a_clear_difference() {
    let band = KNEE_MAX_BUCKET_DISPERSION;
    let step = TRIAL_STEP;
    // Two a side, 1.44x apart and quiet.
    assert_eq!(
        faster(&[100.0, 101.0], &[144.0, 145.0], step, band),
        Some(true)
    );
    assert_eq!(
        faster(&[144.0, 145.0], &[100.0, 101.0], step, band),
        Some(false)
    );
    // The same medians, scattered by a tenth: not clear.
    let (lo, hi) = ([90.0, 111.0], [134.0, 155.0]);
    assert_eq!(faster(&lo, &hi, step, band), None);
    // 4 % apart with that scatter: twelve a side decide by their medians,
    // eleven on one side do not.
    let scattered = |centre: f64, count: usize| -> Vec<f64> {
        (0..count)
            .map(|index| centre * (0.9 + 0.2 * index as f64 / (count - 1) as f64))
            .collect()
    };
    let (lo, hi) = (scattered(100.0, 12), scattered(104.0, 12));
    assert_eq!(faster(&lo, &hi, step, band), Some(true));
    assert_eq!(faster(&lo, &hi, 1.0 / KNEE_RATIO, band), Some(false));
    assert_eq!(faster(&lo[..11], &hi, step, band), None);
    // The smaller size's scatter counts as much as the larger one's.
    let (lo, hi) = ([85.0, 100.0, 115.0], [120.0, 120.1, 120.2]);
    assert_eq!(faster(&lo, &hi, 1.0, band), None);
    assert_eq!(faster(&[99.9, 100.0, 100.1], &hi, 1.0, band), Some(true));
    // One observation is no rate; nor is a side scattered past the band.
    assert_eq!(faster(&[100.0], &[144.0, 145.0], step, band), None);
    assert_eq!(faster(&[60.0, 140.0], &[244.0, 245.0], step, band), None);
}

/// The gain per doubling a GPU's own memory costs by default.
const GPU_GAIN: f64 = 1.0 / KNEE_RATIO;

/// Where a trial's sizes put the working size: the smallest not clearly
/// slower than the fastest by the band, never one that has no rate. A size
/// a trial placed is left only on twelve observations a side.
#[test]
fn a_size_with_no_rate_is_never_the_working_size() {
    let band = KNEE_MAX_BUCKET_DISPERSION;
    let sizes = |middle: Vec<f64>| vec![(64, vec![8.0; 3]), (128, middle), (256, vec![16.0; 3])];
    for enough in [usize::MAX, 0] {
        let placed = |middle, confirm| placed(&sizes(middle), 64, band, enough, confirm, GPU_GAIN);
        assert_eq!(placed(vec![11.3], MIN_KNEE_BUCKET_SAMPLES), Ok(256));
        assert_eq!(placed(vec![4.0, 30.0], MIN_KNEE_BUCKET_SAMPLES), Ok(256));
        assert_eq!(placed(vec![15.5; 3], MIN_KNEE_BUCKET_SAMPLES), Ok(128));
    }
    let placed = |enough| {
        placed(
            &sizes(vec![15.5; 3]),
            64,
            band,
            enough,
            CONFIRM_SAMPLES,
            GPU_GAIN,
        )
    };
    assert_eq!((placed(usize::MAX), placed(0)), (Err(128), Ok(64)));
}

/// Where a model goes from 8 units on shared RAM (the CPU, a Mac, an APU), on a
/// GPU, and for throughput: each size has to earn 15 %, 5 % or 2 % per doubling
/// over every smaller one, by more than the rates scatter (1 %).
#[test]
fn each_doubling_has_to_earn_what_the_mode_asks() {
    let band = KNEE_MAX_BUCKET_DISPERSION;
    let near = |rate: f64| (0..12).map(move |n| rate * (0.99 + 0.02 * f64::from(n) / 11.0));
    for (rates, shared, own, server) in [
        ([100.0, 120.0, 126.0], 16, 16, 32),
        ([100.0, 110.0, 121.0], 8, 32, 32),
        ([100.0, 105.0, 147.0], 32, 32, 32),
        ([100.0, 116.0, 116.0], 8, 16, 16),
        ([100.0, 104.0, 108.0], 8, 8, 32),
        ([100.0, 101.0, 102.0], 8, 8, 8),
    ] {
        let sizes: Vec<(u64, Vec<f64>)> = std::iter::zip([8, 16, 32], rates)
            .map(|(size, rate)| (size, near(rate).collect()))
            .collect();
        let placed = |gain| placed(&sizes, 8, band, 0, CONFIRM_SAMPLES, gain);
        let ends = [SHARED_RAM_GAIN, GPU_GAIN, THROUGHPUT_GAIN].map(placed);
        assert_eq!(ends, [Ok(shared), Ok(own), Ok(server)], "{rates:?}");
    }
}

/// CLIP's rates on an M3 Max, taken by a card with its own memory and by the
/// CPU: 16 units are 11 % faster than 8. That is too little to go up from 8 on
/// the CPU unless it runs for throughput, and too much to come down from 16.
#[test]
fn a_cpu_replica_grows_only_for_fifteen_percent() {
    let settles = |ledger: Arc<VramLedger>, handle: TelemetryHandle, seed| {
        let admission = register_item_worker(&ledger, "g/a", seed, &handle).unwrap();
        admission.note_remaining_items(Some(u64::MAX));
        push_memory(&handle, 40_000, 1000);
        for _ in 0..80 {
            window_leaving_warm(
                &handle,
                &admission,
                |_| 2,
                |units| ladder_rate(&CLIP_M3_MAX, units),
            );
        }
        ledger.health()[0].workers[0].knee_units
    };
    for (seed, shared, own) in [(4, 8, 16), (64, 16, 16)] {
        for (budget, size) in [(no_margin(), shared), (throughput(), own)] {
            assert_eq!(
                settles(cpu_ledger(budget), loaded_cpu(None), seed),
                Some(size)
            );
        }
        assert_eq!(
            settles(
                ledger(200_000, no_margin()),
                loaded(Some(1000), Some(0)),
                seed
            ),
            Some(own)
        );
    }
}

/// A rate that stops rising at the seed's size. The first trial runs one
/// window at twice the size and one at half, and leaves the size in place;
/// the next come after 12, 24, 48 … and then every 384 windows at it.
#[test]
fn a_size_left_in_place_is_tried_ever_less_often() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let budgets: Vec<u64> = (0..2_000)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, flat_from_64))
        .collect();
    let trials = windows_off(&budgets, 64);
    assert_eq!(
        trials,
        [
            2, 3, 16, 17, 42, 43, 92, 93, 190, 191, 384, 385, 770, 771, 1156, 1157, 1542, 1543,
            1928, 1929
        ]
    );
    assert!(
        trials
            .chunks(2)
            .all(|trial| trial.iter().map(|window| budgets[*window]).eq([128, 32]))
    );
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(
        (worker.knee_units, worker.knee_is_local, worker.unit_budget),
        (Some(64), true, 64)
    );
    assert_eq!(
        (worker.trial_units, worker.retest_after_windows),
        (None, 384 - 70)
    );
    assert_eq!(worker.max_units_measured, 128, "the anchor is what ran");
}

/// The working size doubles while that is 5 % faster, and steps down while
/// half of it is within 2.5 % of the best a trial measured. On a 16 GB card,
/// 82 MiB a unit, 191 units fit; the seed is 64.
#[test]
fn the_working_size_grows_for_five_percent_and_shrinks_within_half_of_that() {
    // (rate, the first windows, the size kept)
    let cases: [(Rate, &[u64], u64); 8] = [
        // 1.41x and 1.14x a doubling: the room. The last step is 0.58 of a
        // doubling and is held to that share of the band, 1.03x.
        (|units| (units as f64).sqrt(), &[64, 64, 128, 191], 191),
        (|units| (units as f64).powf(0.19), &[64, 64, 128, 191], 191),
        // 1.05x, a little less than asked: the size stays. Half of it is
        // 1.10x slower than the best measured.
        (|units| (units as f64).powf(0.07), &[64, 64, 128, 32], 64),
        // 1.02x: half the size is 1.04x slower.
        (|units| (units as f64).powf(0.0286), &[64, 64, 128, 32], 64),
        // 1.01x: half the size is 1.02x slower, a quarter 1.03x.
        (
            |units| (units as f64).powf(0.0144),
            &[64, 64, 128, 32, 16],
            32,
        ),
        // Flat from 8 units: down to 8.
        (|units| units.min(8) as f64, &[64, 64, 128, 32, 16, 8, 4], 8),
        // Flat: down to one unit.
        (|_| 22.0, &[64, 64, 128, 32, 16, 8, 4, 2, 1], 1),
        // Rising to 128 and flat above.
        (|units| units.min(128) as f64, &[64, 64, 128, 191], 128),
    ];
    for (rate, opening, settled) in cases {
        let (budgets, kept) = one_batch_windows(15_700, 12, |capped| capped * 3, rate, Pool::Kept);
        assert_eq!(budgets[..opening.len()], *opening);
        assert_eq!(kept, Some(settled), "{budgets:?}");
        assert!(
            budgets[opening.len()..]
                .iter()
                .all(|units| *units == settled),
            "{budgets:?}"
        );
    }
}

/// A step memory cut short is held to its share of the band: from 128 units
/// to the 191 that fit is 0.58 of a doubling, so 191 has to be 1.03x faster.
#[test]
fn a_cut_step_is_held_to_its_share_of_the_band() {
    for (gain, settled) in [(1.02, 128), (1.04, 191)] {
        let rate = move |units: u64| match units > 128 {
            true => 128f64.sqrt() * gain,
            false => (units as f64).sqrt(),
        };
        let (budgets, kept) = one_batch_windows(15_700, 8, |capped| capped * 3, rate, Pool::Kept);
        assert_eq!(budgets[..4], [64, 64, 128, 191], "{gain}");
        assert_eq!(kept, Some(settled), "{gain}: {budgets:?}");
    }
    // A step cut to 230 of the 256 units asked is kept as 230.
    let rising = |units| (units as f64).sqrt();
    let (budgets, kept) = one_batch_windows(18_860, 8, |capped| capped * 3, rising, Pool::Kept);
    assert_eq!(budgets[..4], [64, 64, 128, 230]);
    assert_eq!(kept, Some(230));
    // A room for 70 units holds no larger size than 64: the trial goes on
    // to half the size, the size stays, and the replica runs what memory
    // grants of the 128 it keeps asking for.
    let (budgets, kept) = one_batch_windows(5_740, 6, |capped| capped * 3, rising, Pool::Kept);
    assert_eq!((budgets, kept), (vec![64, 64, 70, 32, 70, 70], Some(64)));
}

/// A step down is compared with the fastest size's own batches, also when
/// that size is one memory cut a little above the working size. 75 units
/// fit, and are not enough faster than 64 to be kept; 32 are not within the
/// band of the rate at 75, though they are of the rate at 64.
#[test]
fn a_cut_size_is_the_fastest_by_its_own_batches() {
    let rate = |units: u64| match units {
        0..=47 => 0.955,
        48..=69 => 1.0,
        _ => 1.01,
    };
    let (budgets, kept) = one_batch_windows(6_150, 6, |capped| capped * 3, rate, Pool::Kept);
    assert_eq!(budgets[..4], [64, 64, 75, 32]);
    assert_eq!(kept, Some(64));
}

/// A look-ahead that does not fit is not run and not asked for again: the
/// trial goes on comparing the sizes it did run. On a card for 191 units a
/// rate that is the same at every size, read through the same scatter at
/// each, shows no gain at 128 units on twelve observations a side; the 256
/// past them are asked for once and run as 64; then the trial goes on to 32.
#[test]
fn a_look_ahead_that_does_not_fit_is_not_asked_for_again() {
    let fits_191 = 191 * OneBatch::PER_UNIT_MB;
    let seen = std::cell::RefCell::new(std::collections::HashMap::<u64, u32>::new());
    let rate = |units: u64| {
        let mut seen = seen.borrow_mut();
        let count = seen.entry(units).or_insert(0);
        *count += 1;
        10.0 * (0.9 + 0.1 * f64::from(*count % 3))
    };
    let mut replica = OneBatch::with(fits_191, throughput());
    let budgets: Vec<u64> = (0..16)
        .map(|_| replica.window(fits_191, |capped| capped * 3, &rate, Pool::Kept, None))
        .collect();
    let kept = replica.ledger.health()[0].workers[0].knee_units;
    assert_eq!(budgets[..3], [64, 64, 128]);
    // The eleventh window asked for 256 units and ran 64.
    assert_eq!(budgets[9..], [128, 64, 32, 32, 32, 32, 32]);
    assert_eq!(kept, Some(64));
}

/// While memory grants nothing above the working size, the replica keeps
/// asking for twice the size, which costs nothing, and the first window
/// granted a larger size starts a trial: a rising rate in a room for 100
/// units that grows to 191 at window 24 runs 191 units in that window.
/// The working size stays at 100 until the larger size is checked again.
#[test]
fn room_that_returns_is_tried_at_once() {
    let room = |window| if window < 24 { 8_200 } else { 15_700 };
    let rising = |units| (units as f64).sqrt();
    let (budgets, kept) = one_batch_windows_in(room, 32, |capped| capped * 3, rising, Pool::Kept);
    assert_eq!(budgets[..4], [64, 64, 100, 100]);
    assert_eq!(windows_off(&budgets[..24], 100), [0, 1, 16], "{budgets:?}");
    assert_eq!(
        budgets[16], 50,
        "the trial: nothing above, and half is slower"
    );
    assert_eq!(budgets[24..28], [191; 4]);
    assert_eq!(budgets[28..], [191, 100, 191, 100]);
    assert_eq!(kept, Some(191));
}

/// When the second visit no longer fits, the trial ends without treating
/// the smaller grant as confirmation or repeatedly asking for the same size.
#[test]
fn a_gain_that_no_longer_fits_cannot_be_confirmed() {
    let mut replica = OneBatch::on_a_card_of(15_700);
    let rising = |units| (units as f64).sqrt();
    let mut run = |room| replica.window(room, |capped| capped * 3, rising, Pool::Released, None);
    for _ in 0..24 {
        run(8_200);
    }
    // All three batches count in this pool. Four windows confirm the
    // aggregate rate, then the trial returns to 100 and asks for 191.
    let visits: Vec<_> = (0..5).map(|_| run(15_700)).collect();
    assert_eq!(visits, [191, 191, 191, 191, 100]);
    assert_eq!(replica.ledger.trial_for_test("g/a", GPU).0, Some(191));
    assert_eq!(
        replica.window(8_200, |n| n * 3, rising, Pool::Released, None),
        100
    );
    assert_eq!(replica.ledger.trial_for_test("g/a", GPU).0, None);
    assert_eq!(replica.ledger.health()[0].workers[0].knee_units, Some(100));
}

/// With room, a rate that rises takes one window per doubling after the
/// one that measures the seed's size, up to what the room holds, and the
/// working size follows: each size measured faster is kept, and stored, at
/// once.
#[test]
fn a_rising_rate_takes_a_window_per_doubling() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let rising = |units| (units as f64).sqrt();
    let mut budgets = Vec::new();
    for _ in 0..10 {
        budgets.push(window_leaving_warm(&handle, &admission, |_| 2, rising));
    }
    assert_eq!(
        budgets,
        [64, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384]
    );
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(
        (worker.knee_units, worker.trial_units),
        (Some(16384), Some(32768))
    );
    for _ in 0..4 {
        budgets.push(window_leaving_warm(&handle, &admission, |_| 2, rising));
    }
    assert_eq!(budgets[10..], [19090; 4]);
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(
        (worker.knee_units, worker.knee_is_local, worker.trial_units),
        (Some(19090), true, None)
    );
}

/// A window is judged by the size it was asked to run: one granted 16
/// units that settles after the trial has moved on to 32 is not 32 cut
/// short by memory, and the trial goes on.
#[test]
fn a_window_granted_before_the_trial_moved_on_is_not_a_cut_step() {
    // A stored fit, so two windows can be out at once.
    let profiles = Arc::new(FakeProfiles {
        seed: Some(ProfileSeed {
            knee_units: None,
            ..seeded_anchor(512, true)
        }),
        ..FakeProfiles::default()
    });
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1_000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(8), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1_000);
    let rising = |units| (units as f64).sqrt();
    for _ in 0..2 {
        window_leaving_warm(&handle, &admission, |_| 2, rising);
    }
    let late = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(late.grant().unit_budget, 16);
    assert_eq!(window_leaving_warm(&handle, &admission, |_| 2, rising), 16);
    assert_eq!(ledger.trial_for_test("g/a", GPU).0, Some(32));
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![warm_batch(16, rising(16)); 2]);
    late.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(ledger.trial_for_test("g/a", GPU).0, Some(32));
    assert_eq!(window_leaving_warm(&handle, &admission, |_| 2, rising), 32);
}

/// A caller that keeps a batch and a half in flight gives one observation
/// a window: three windows at each size.
#[test]
fn shallow_windows_take_three_windows_a_size() {
    let rising = |units| (units as f64).sqrt();
    let (risen, _) = one_batch_windows(15_700, 12, a_batch_and_a_half, rising, Pool::Kept);
    assert_eq!(
        risen,
        [64, 64, 64, 64, 128, 128, 128, 191, 191, 191, 191, 191]
    );
}

/// Observations are compared with those taken in the same conditions, so a
/// worker whose every batch grows the pool, or that reports no pool, still
/// grows on a rising rate, and one that runs every window beside another
/// replica's does too.
#[test]
fn like_is_compared_with_like() {
    let rising = |units| (units as f64).sqrt();
    for pool in [Pool::Released, Pool::Unreported] {
        let (budgets, kept) = one_batch_windows(15_700, 40, a_batch_and_a_half, rising, pool);
        assert!(kept > Some(64), "{budgets:?}");
    }

    let ledger = ledger(200_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    let neighbour_handle = loaded(Some(1000), Some(0));
    let neighbour = ledger
        .register_worker("g/b", item_cost(4), &neighbour_handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1000);
    let beside = |rate: Rate| {
        let held = neighbour.request_grant(4, None, 1, 0).expect("granted");
        let units = window_leaving_warm(&handle, &admission, |_| 2, rate);
        drop(held);
        units
    };
    let budgets: Vec<u64> = (0..5).map(|_| beside(rising)).collect();
    assert_eq!(budgets, [64, 64, 128, 256, 512]);
    // Alone, the rate at 1 024 units reads three times as high: it is not
    // compared with the rate at 512 beside the neighbour, so the trial runs
    // 512 alone before it goes on. The rate stops rising at 2 048: the trial
    // runs 4 096 and ends.
    let alone = |units: u64| 3.0 * (units.min(2048) as f64).sqrt();
    let budgets: Vec<u64> = (0..7)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, alone))
        .collect();
    assert_eq!(budgets, [1024, 512, 2048, 4096, 2048, 2048, 2048]);
}

/// A flat-from-64 rate read through Gaussian noise on every batch, 12 jobs
/// of 2 000 windows each: at a deviation of 10 % no job ends above 64 units,
/// and at 20 % none ends more than one size above; the time-averaged size
/// stays under 128.
#[test]
fn a_noisy_rate_does_not_walk() {
    for (sigma, most) in [(0.10, 64), (0.20, 128)] {
        for seed in 1..=12 {
            let (ledger, handle, admission) = ramping_from_seed(64);
            let mut noise = noise(seed, sigma);
            let noise = std::cell::RefCell::new(&mut noise);
            let rate = |units: u64| flat_from_64(units) * (noise.borrow_mut())();
            let total: u64 = (0..2_000)
                .map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate))
                .sum();
            let ended = ledger.health()[0].workers[0].knee_units.expect("set");
            assert!(ended <= most, "sigma {sigma} seed {seed}: {ended}");
            assert!(total / 2_000 < 128, "sigma {sigma} seed {seed}: {total}");
        }
    }
}

/// Approximate the clustered slow batches seen in small WD-ViT and ViT-H
/// runs. A slow stretch averages 30 batches at 60% speed, a fast stretch
/// 70 batches. Draw independent 5% noise for each batch at either level.
fn two_level_noise(seed: u64) -> impl FnMut() -> f64 {
    let mut jitter = noise(seed, 0.05);
    let mut bits = seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1;
    let mut slow = false;
    move || {
        bits ^= bits << 13;
        bits ^= bits >> 7;
        bits ^= bits << 17;
        let draw = (bits >> 11) as f64 / (1u64 << 53) as f64;
        let switch = if slow { 1.0 / 30.0 } else { 1.0 / 70.0 };
        if draw < switch {
            slow = !slow;
        }
        jitter() * if slow { 0.6 } else { 1.0 }
    }
}

/// With no gain above 64 units, a temporary change of speed can favour
/// a trial size. Across 2,000 windows the mean grant should stay below
/// 128 and the final working size at most one doubling above 64.
#[test]
fn a_two_level_rate_does_not_walk() {
    let mut misses = Vec::new();
    for seed in 1..=12 {
        let (ledger, handle, admission) = ramping_from_seed(64);
        let factor = std::cell::RefCell::new(two_level_noise(seed));
        let rate = |units: u64| flat_from_64(units) * (factor.borrow_mut())();
        let mut total = 0;
        let mut tried_larger = false;
        for _ in 0..2_000 {
            let granted = window_leaving_warm(&handle, &admission, |_| 2, rate);
            tried_larger |= granted > 64;
            total += granted;
        }
        assert!(tried_larger, "seed {seed} never tried a larger size");
        let ended = ledger.health()[0].workers[0].knee_units.expect("set");
        if ended > 128 || total >= 2_000 * 128 {
            misses.push((seed, ended, total));
        }
    }
    assert!(misses.is_empty(), "(seed, final size, total): {misses:?}");
}

/// At window 44 a flat curve speeds up for exactly the first visit above
/// 64, or permanently. Neither should buy a larger working size. A gain
/// that really starts at 256 should, even with no gain at 128 (for
/// throughput). When 256 adds too little to 128, 128 earns the move instead.
#[test]
fn a_gain_must_return_with_the_size_that_showed_it() {
    for (pulse_end, middle, high, expected) in [
        (51, 1.0, 1.0, 64),
        (90, 1.0, 1.0, 64),
        (0, 1.0, 1.5, 256),
        (0, 1.05, 1.065, 128),
    ] {
        let (ledger, handle, admission) = ramping_with(throughput(), 64);
        let mut budgets = Vec::new();
        for window in 0..90 {
            let rate = |units| {
                let speed = match units {
                    _ if (44..pulse_end).contains(&window) => 1.67,
                    _ if window < 20 => 1.0,
                    256.. => high,
                    128.. => middle,
                    _ => 1.0,
                };
                flat_from_64(units) * speed
            };
            budgets.push(window_leaving_warm(&handle, &admission, |_| 2, rate));
            if expected == 64 {
                assert_eq!(ledger.health()[0].workers[0].knee_units, Some(64));
            }
        }
        if middle == 1.0 {
            // The smallest size that shows the gain is the one to return to.
            let again = if high > middle { 256 } else { 128 };
            assert_eq!(budgets[44..47], [128, 256, again]);
            assert_eq!(budgets[50..53], [again, 64, again]);
        }
        assert_eq!(ledger.health()[0].workers[0].knee_units, Some(expected));
    }
}

/// The opening trial finds no gain on twelve observations a side. When
/// it looks past that step, the speedup either follows 256 units or
/// starts at the same instant for every size. Only the former can move it.
#[test]
fn a_full_comparison_ends_the_opening_shortcut() {
    for (size_effect, expected) in [(false, 64), (true, 256)] {
        let (ledger, handle, admission) = ramping_with(throughput(), 64);
        let mut budgets = Vec::new();
        for window in 0..22 {
            let batch = std::cell::Cell::new(0);
            let rate = |units| {
                let i = batch.replace(batch.get() + 1);
                let fast = if size_effect {
                    units >= 256
                } else {
                    window >= 13
                };
                let factor = if fast { 1.67 } else { [1.0, 0.95, 1.05][i] };
                flat_from_64(units) * factor
            };
            budgets.push(window_leaving_warm(&handle, &admission, |_| 2, rate));
        }
        assert_eq!(budgets[12..14], [64, 256]);
        assert_eq!(budgets[18..], [256, 64, 256, 64]);
        assert_eq!(ledger.health()[0].workers[0].knee_units, Some(expected));
    }
}

/// One challenged window can contain many batches, including a partial
/// one. Neither that batch, an overlapping grant nor a stored rate can
/// stand in for the return. The final control must follow both visits.
#[test]
fn a_recheck_takes_separate_live_windows() {
    use super::super::ramp::repeated_gain;
    let sample = |grant, through, budget| ThroughputSample {
        window: Some(RateWindow {
            grant,
            through,
            budget,
        }),
        ..rate(budget, if budget == 64 { 8.0 } else { 12.0 }, 1)[0]
    };
    let mut ring = VecDeque::new();
    assert_eq!(repeated_gain(&ring, 64, 128, GPU_GAIN), Err(64));
    ring.push_back(sample(1, 1, 64));
    ring.extend([sample(2, 3, 128); 12]);
    ring.push_back(ThroughputSample {
        units: 64,
        ..sample(2, 3, 128)
    });
    ring.push_back(sample(3, 3, 64));
    ring.extend(rate(64, 8.0, 12));
    ring.push_back(sample(4, 4, 128));
    assert_eq!(repeated_gain(&ring, 64, 128, GPU_GAIN), Err(64));
    ring.push_back(sample(5, 5, 64));
    assert_eq!(repeated_gain(&ring, 64, 128, GPU_GAIN), Err(128));
    ring.push_back(sample(6, 6, 128));
    assert_eq!(repeated_gain(&ring, 64, 128, GPU_GAIN), Err(64));
    ring.push_back(sample(7, 7, 64));
    assert_eq!(repeated_gain(&ring, 64, 128, GPU_GAIN), Ok(true));
}

/// A working size whose own rate moves, here to half at window 200, is not
/// tried again for that: the next trial comes when its wait is over.
#[test]
fn a_rate_that_moves_at_the_working_size_leaves_the_wait_alone() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let budgets: Vec<u64> = (0..210)
        .map(|window| {
            let rate = move |units: u64| match window >= 200 {
                true => flat_from_64(units) * 0.5,
                false => flat_from_64(units),
            };
            window_leaving_warm(&handle, &admission, |_| 2, rate)
        })
        .collect();
    assert_eq!(budgets[200..], [64; 10]);
    assert_eq!(ledger.trial_for_test("g/a", GPU), (None, 192 - 18, 5));
}

/// A rate that starts to rise above the working size while the size's own
/// rate stays put is found by the next trial on the cadence: rising from
/// window 20, found by the trial at window 42. A size a trial left in place
/// is left for a larger one on twelve observations a side: 128 units run
/// until they have them. A return, a second visit and a final return
/// confirm the gain before the trial goes on.
#[test]
fn a_rate_that_starts_to_rise_later_is_found_by_the_next_trial() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let budgets: Vec<u64> = (0..125)
        .map(|window| {
            let rate = move |units: u64| match window >= 20 && units > 64 {
                true => (units as f64).sqrt(),
                false => flat_from_64(units),
            };
            let granted = window_leaving_warm(&handle, &admission, |_| 2, rate);
            if window == 42 {
                // The working size, and with it the next doubling, waits
                // for confirmation.
                assert_eq!(ledger.health()[0].workers[0].knee_units, Some(64));
                assert_eq!(ledger.trial_for_test("g/a", GPU).0, Some(128));
            }
            granted
        })
        .collect();
    assert_eq!(budgets[42..48], [128; 6]);
    assert_eq!(budgets[48..53], [64, 128, 64, 256, 256]);
    // A trial that moved the size resets the cadence: the next one that
    // leaves it in place waits 12 windows, not 48.
    assert_eq!(
        ledger.health()[0].workers[0].knee_units,
        Some(19090),
        "{budgets:?}"
    );
    assert_eq!(ledger.trial_for_test("g/a", GPU).2, 0);
}

/// A job's first window holds one item while the scanner fills, and the
/// ratchet admits twice the largest batch run: the first window at its
/// budget is 2 units, whatever the seed, and every size from there is
/// earned. A rate flat at every size ends at one unit. CLIP on an M3 Max
/// (113 items/s at 8 units, 125 at 16) ends at 16, the smallest size within
/// 2.5 % of its best rate.
#[test]
fn a_job_opens_small_after_a_queue_sized_first_window_and_earns_from_there() {
    // (seed, rate, the first windows, the size kept)
    let clip: Rate = |units| ladder_rate(&CLIP_M3_MAX, units);
    let cases: [(u32, Rate, &[u64], u64); 2] = [
        (16, |_| 6.5, &[1, 2, 2, 4, 1, 1], 1),
        (64, clip, &[1, 2, 2, 4, 8, 16, 32, 16, 16], 16),
    ];
    for (seed, rate, opening, settled) in cases {
        let (ledger, handle, admission) = ramping_from_seed(seed);
        let mut budgets = vec![queued_window_leaving_warm(
            &handle,
            &admission,
            1,
            |_| 2,
            rate,
        )];
        budgets.extend((0..380).map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate)));
        assert_eq!(budgets[..opening.len()], *opening);
        assert_eq!(
            ledger.health()[0].workers[0].knee_units,
            Some(settled),
            "seed {seed}"
        );
        assert!(budgets.iter().all(|units| *units <= 8 * settled));
    }
}

/// Texts of `90..90 + spread` tokens on an M3 Max: a batch takes 7 ms and
/// 0.4 ms a text (or `slower` times that), and 26 ms more, give or take
/// `scatter`, the first time Metal sees its shape. Beside warm batches of the
/// working size that would make every larger size look slow.
#[test]
fn compiling_new_shapes_does_not_hold_a_mac_at_a_small_size() {
    // Few shapes, some, and nearly every batch a new one; a queue that is
    // full at once, and one the scanner fills one text at a time.
    // Batches count the longest text's tokens for each, or the tokens of all:
    // then single texts repeat a shape, and larger batches hardly ever do.
    // `known` is the share of new shapes Metal had a graph for after all.
    let mut cases = Vec::new();
    for spread in [10, 40, 400] {
        for small in [1, 12] {
            for sum in [false, true] {
                for (slower, scatter, known) in [
                    (1.0, 0.0, 0.0),
                    (1.0, 0.2, 0.0),
                    (1.0, 0.2, 0.3),
                    (1.0, 0.2, 0.6),
                    (100.0, 0.2, 0.0),
                ] {
                    cases.push((spread, small, sum, slower, scatter, known));
                }
            }
        }
    }
    let mut held = Vec::new();
    for (spread, small, sum, slower, scatter, known) in cases {
        let time = |texts: u64| slower * (7.0 + 0.4 * texts as f64);
        let compile = |random: f64, again: f64| match again < known {
            true => 0.0,
            false => 26.0 * (1.0 + scatter * (2.0 * random - 1.0)),
        };
        let (budgets, size) = mac_text_windows(spread, small, sum, time, compile);
        let reached = budgets.iter().position(|units| *units >= 3_000);
        let soon = small + if slower > 1.0 { 99 } else { 8 };
        if reached.is_none_or(|window| window >= soon) || size < Some(3_000) {
            held.push(format!(
                "{spread} {small} {sum} {slower} {scatter} {known}: {size:?} {budgets:?}"
            ));
        }
    }
    assert!(held.is_empty(), "{held:#?}");
}

/// Inputs of one shape that take the same time each at any batch size. The
/// batch grows only until it takes 100 ms, and no trial makes it shorter.
#[test]
fn a_mac_batch_without_a_gain_grows_only_until_it_is_long_enough() {
    for each in [50.0, 10.0, 4.0] {
        let time = |inputs: u64| each * inputs as f64;
        let (budgets, size) = mac_text_windows(1, 1, false, time, |_, _| 0.0);
        let ms = time(size.unwrap_or(0) / 90);
        assert!((100.0..200.0).contains(&ms), "{ms} {budgets:?}");
    }
}

/// 40 ms and 5 ms an input: at 100 ms a batch is still a third slower than
/// the fastest. A size stored here before, with a long wait for the next
/// trial, is doubled, and the trial after that opens at once and is quick.
/// It ends at 32 inputs, since 64 are only 11 % faster.
#[test]
fn a_mac_batch_goes_on_growing_by_trial_after_the_short_ones() {
    let ledger = mps_ledger();
    ledger.lock().batch_time_only = true;
    let handle = loaded_mps(Some(110_100));
    let admission = register_item_worker(&ledger, "g/a", 4, &handle).unwrap();
    push_ram(&handle, 110_100, 90_000, 0, 0);
    {
        let mut state = ledger.lock();
        let key = ("g/a".to_owned(), MPS_GPU.to_owned());
        let cal = state.calibration.entry(key).or_default();
        (cal.knee_units, cal.knee_is_local) = (Some(4), true);
        (cal.failed_trials, cal.retest_after) = (6, 384);
    }
    let rate = |units: u64| units as f64 * 1000.0 / (40.0 + 5.0 * units as f64);
    let budgets: Vec<u64> = (0..12)
        .map(|_| window_at_the_rate(&handle, &admission, rate))
        .collect();
    assert_eq!(budgets[..4], [4, 4, 8, 16]);
    let size = ledger.health()[0].workers[0].knee_units;
    assert_eq!(size, Some(32), "{budgets:?}");
}

/// A short batch doubled to a size that fails: the size before is kept, and
/// not doubled again.
#[test]
fn a_mac_batch_doubled_past_the_memory_goes_back() {
    let ledger = mps_ledger();
    ledger.lock().batch_time_only = true;
    let handle = loaded_mps(Some(110_100));
    let admission = register_item_worker(&ledger, "g/a", 4, &handle).unwrap();
    push_ram(&handle, 110_100, 90_000, 0, 0);
    let size = || ledger.health()[0].workers[0].knee_units;
    for _ in 0..4 {
        window_at_the_rate(&handle, &admission, |_| 1000.0);
    }
    assert_eq!(size(), Some(32));
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 32);
    token.finish(WindowOutcome::Responded {
        oom: Some(ErrorFrameOom::Marker),
    });
    assert_eq!(size(), Some(16));
    for _ in 0..4 {
        window_at_the_rate(&handle, &admission, |_| 1000.0);
        assert!(size() <= Some(16));
    }
}

/// The unit budgets of 100 windows of texts of `90..90 + spread` tokens, of
/// one text each before window `small`, and the working size they end at.
/// `time` is what a batch of so many texts takes; `compile`, from two random
/// numbers, what the first of a shape takes more.
fn mac_text_windows(
    spread: u64,
    small: usize,
    sum: bool,
    time: impl Fn(u64) -> f64,
    compile: impl Fn(f64, f64) -> f64,
) -> (Vec<u64>, Option<u64>) {
    let ledger = mps_ledger();
    ledger.lock().batch_time_only = true;
    let handle = loaded_mps(Some(110_100));
    let admission = register_item_worker(&ledger, "g/text", 448, &handle).unwrap();
    push_ram(&handle, 110_100, 90_000, 0, 0);
    admission.note_remaining_items(Some(u64::MAX));
    let mut compiled = HashSet::new();
    let mut state = 7u64;
    let mut random = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state >> 33
    };
    let mut budgets = Vec::new();
    for window in 0..100 {
        let (work, batches) = if window < small {
            (100, 1)
        } else {
            (u64::MAX, 8)
        };
        let token = admission.request_grant(work, None, 1, 0).unwrap();
        let budget = token.grant().unit_budget;
        budgets.push(budget);
        let ran = (0..batches)
            .map(|_| {
                let first = 90 + random() % spread;
                let texts = (budget / first).max(1);
                let units = match sum {
                    true => first + (1..texts).map(|_| 90 + random() % spread).sum::<u64>(),
                    false => texts * first,
                };
                let mut unit = || random() as f64 / (1u64 << 31) as f64;
                let more = match compiled.insert((texts, units)) {
                    true => compile(unit(), unit()),
                    false => 0.0,
                };
                BatchMeasurement {
                    items: Some(texts),
                    duration_ms: Some(time(texts) + more),
                    next_over_budget: true,
                    ..measurement(units, 5_000, 5_000)
                }
            })
            .collect();
        handle.lock().unwrap().record_measurements(ran);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    (budgets, ledger.health()[0].workers[0].knee_units)
}

/// A comparison that stays undecided is bounded: here the larger size's rate
/// is scattered past the band, so it has no rate at all. The trial runs it
/// and the working size in turn for [`TRIAL_WINDOWS`] windows, then counts
/// it as not shown and goes on to the smaller size.
#[test]
fn a_trial_without_a_verdict_is_bounded() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let batches = std::cell::Cell::new(0u32);
    let rate = |units: u64| {
        batches.set(batches.get() + 1);
        match units > 64 {
            true => 8.0 * f64::from(1 + 2 * (batches.get() % 2)),
            false => flat_from_64(units),
        }
    };
    let budgets: Vec<u64> = (0..(TRIAL_WINDOWS as usize + 8))
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate))
        .collect();
    let (trial, after) = budgets[2..].split_at(TRIAL_WINDOWS as usize);
    assert!(trial.iter().all(|units| *units == 128 || *units == 64));
    assert_eq!(after, [32, 64, 64, 64, 64, 64]);
    assert_eq!(
        ledger.trial_for_test("g/a", GPU),
        (None, RETEST_WINDOWS - 5, 1)
    );
}

/// Windows the queue sized neither set the working size nor count towards
/// a trial or the wait for the next one, and a trial waits through them.
#[test]
fn queue_sized_windows_wait() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    for _ in 0..5 {
        queued_window_leaving_warm(&handle, &admission, 32, |_| 2, flat_from_64);
    }
    assert_eq!(ledger.health()[0].workers[0].knee_units, None);
    let open: Vec<u64> = (0..2)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, flat_from_64))
        .collect();
    assert_eq!(open, [64, 64]);
    assert_eq!(ledger.trial_for_test("g/a", GPU), (Some(128), 0, 0));
    for _ in 0..(2 * TRIAL_WINDOWS) {
        queued_window_leaving_warm(&handle, &admission, 8, |_| 2, flat_from_64);
    }
    assert_eq!(ledger.trial_for_test("g/a", GPU), (Some(128), 0, 0));
    // The trial leaves the size in place. 48 units of work are neither a
    // window at 64 units nor one at 32.
    for _ in 0..2 {
        window_leaving_warm(&handle, &admission, |_| 2, flat_from_64);
    }
    for _ in 0..5 {
        queued_window_leaving_warm(&handle, &admission, 48, |_| 2, flat_from_64);
    }
    assert_eq!(ledger.trial_for_test("g/a", GPU), (None, RETEST_WINDOWS, 1));
}

/// A trial ends at a window that runs out of memory or whose worker dies,
/// and keeps what it measured below that size; an aborted window changes
/// nothing. Deflation then halves the batch as after any failure, and
/// deflated windows do not count towards the next trial.
#[test]
fn a_trial_ends_at_a_window_that_fails() {
    let failures = [
        WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::Marker),
        },
        WindowOutcome::WorkerDied,
    ];
    for failure in failures {
        let (ledger, handle, admission) = ramping_from_seed(64);
        let rising = |units| (units as f64).sqrt();
        for _ in 0..3 {
            window_leaving_warm(&handle, &admission, |_| 2, rising);
        }
        let aborted = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        assert_eq!(aborted.grant().unit_budget, 256);
        handle.lock().unwrap().record_measurements(vec![
            BatchMeasurement {
                duration_ms: Some(256.0 * 1000.0 / 16.0),
                ..measurement(256, 2660, 2660)
            };
            2
        ]);
        aborted.finish(WindowOutcome::Aborted);
        assert_eq!(ledger.trial_for_test("g/a", GPU), (Some(256), 0, 0));
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        assert_eq!(token.grant().unit_budget, 256);
        // Its batches before the failure are no measurement of 256 units.
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![warm_batch(256, 16.0); 2]);
        token.finish(failure);
        assert_eq!(ledger.trial_for_test("g/a", GPU), (None, RETEST_WINDOWS, 1));
        let worker = &ledger.health()[0].workers[0];
        assert_eq!(
            (worker.knee_units, worker.knee_is_local),
            (Some(128), true),
            "128 units measured faster than 64 before 256 failed"
        );
    }

    let (ledger, handle, admission) = ramping_from_seed(64);
    for _ in 0..2 {
        window_leaving_warm(&handle, &admission, |_| 2, flat_from_64);
    }
    admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted")
        .finish(failures[0]);
    for _ in 0..2 {
        assert_eq!(
            window_leaving_warm(&handle, &admission, |_| 2, flat_from_64),
            32
        );
    }
    assert_eq!(ledger.trial_for_test("g/a", GPU), (None, RETEST_WINDOWS, 1));
    assert!(
        !ledger.health()[0].workers[0].knee_is_local,
        "no trial has measured the size the replica opened at"
    );
}

/// The working size and the cadence belong to the (model, device): a
/// replica loaded later in the same process carries on from them.
#[test]
fn a_reloaded_replica_carries_on_at_the_working_size() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    for _ in 0..5 {
        window_leaving_warm(&handle, &admission, |_| 2, flat_from_64);
    }
    let before = ledger.trial_for_test("g/a", GPU);
    assert_eq!(before, (None, RETEST_WINDOWS - 1, 1));
    assert_eq!(ledger.health()[0].workers[0].knee_units, Some(64));
    drop(admission);
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1000);
    assert_eq!(
        window_leaving_warm(&handle, &admission, |_| 2, flat_from_64),
        64
    );
    assert_eq!(
        ledger.trial_for_test("g/a", GPU),
        (None, RETEST_WINDOWS - 2, 1),
        "the ring still holds the size's rate"
    );
}

/// A trial says once, at INFO, where it left the size and when the next
/// one is due.
#[test]
fn a_trial_says_how_it_ended() {
    let (_ledger, handle, admission) = ramping_from_seed(64);
    let ((), log) = logs_from(|| {
        for _ in 0..20 {
            window_leaving_warm(&handle, &admission, |_| 2, flat_from_64);
        }
    });
    let lines: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("a batch size trial is over"))
        .collect();
    assert_eq!(lines.len(), 2, "{log}");
    let field = |line: &str, name: &str| {
        let start = line.find(&format!(" {name}="))? + name.len() + 2;
        line[start..].split(' ').next().map(str::to_owned)
    };
    assert!(
        lines[0].contains("units=64 moved=false largest_units=128"),
        "{log}"
    );
    assert_eq!(
        field(lines[0], "retest_after_windows").as_deref(),
        Some("12")
    );
    assert_eq!(
        field(lines[1], "retest_after_windows").as_deref(),
        Some("24")
    );
    // What it compared: the rate at the working size and at the fastest
    // size it measured, in units per second, and how many observations each.
    for line in &lines {
        let number = |name| field(line, name).and_then(|value| value.parse::<f64>().ok());
        let rate = number("rate").expect("rate");
        let best = number("best_rate").expect("best_rate");
        assert!(rate > 7.0 && rate <= best && best < 9.0, "{line}");
        assert!(
            number("rate_samples").expect("rate_samples") >= 2.0,
            "{line}"
        );
        assert!(
            number("best_samples").expect("best_samples") >= 2.0,
            "{line}"
        );
        let best_units = number("best_units").expect("best_units");
        assert!([64.0, 128.0].contains(&best_units), "{line}");
    }
}

/// A stored row without a working size (an earlier build's, or a shipped
/// one for a model that never had one) opens at the seed, whatever its
/// anchor: a rising rate earns its way to the anchor a window per doubling,
/// a flat one steps down from the seed.
#[test]
fn a_stored_anchor_without_a_working_size_opens_at_the_seed() {
    let cases: [(Rate, [u64; 6]); 2] = [
        (|units| (units as f64).sqrt(), [8, 8, 16, 32, 64, 128]),
        (|_| 22.0, [8, 8, 16, 4, 2, 1]),
    ];
    for (rate, expected) in cases {
        let profiles = Arc::new(FakeProfiles {
            seed: Some(ProfileSeed {
                knee_units: None,
                ..seeded_anchor(512, true)
            }),
            ..FakeProfiles::default()
        });
        let ledger = ledger_with(200_000, no_margin(), &profiles);
        let handle = loaded(Some(1_000), Some(0));
        let admission = ledger
            .register_worker("g/a", item_cost(8), &handle, None)
            .expect("registers");
        push_memory(&handle, 190_000, 1_000);
        let budgets: Vec<u64> = (0..6)
            .map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate))
            .collect();
        assert_eq!(budgets, expected);
    }
}

/// A local store, as a process start sees it.
fn local_store(root: &std::path::Path) -> Arc<CalibrationStore> {
    CalibrationStore::with_debounce(
        StorePaths {
            shipped_dirs: Vec::new(),
            local_path: root.join("inferio/calibration.toml"),
        },
        StoreEnv {
            platform: "linux".to_owned(),
            backend: "cuda".to_owned(),
            generator: "panoptikon test".to_owned(),
        },
        Duration::ZERO,
    )
}

/// One process start over `store`: `windows` windows of a replica seeded 64
/// at `rate`, and the queue running dry after them. Returns their budgets.
fn process_start(store: &Arc<CalibrationStore>, windows: usize, rate: Rate) -> Vec<u64> {
    let ledger = VramLedger::for_test_with(
        &[(GPU, "TEST 9000", 200_000)],
        no_margin(),
        Some(Arc::clone(store) as Arc<dyn CalibrationProfiles>),
    );
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1000);
    let budgets = (0..windows)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate))
        .collect();
    // The run is over: the queue is dry.
    admission.note_demand(0);
    budgets
}

/// A rate 8 % higher from 128 units up, a fifth lower under 64, each
/// observation 0.9, 1.0 or 1.1 times it in turn: 128 units are told from 64
/// by twelve observations a side, and never clearly.
fn scattered(units: u64) -> f64 {
    thread_local!(static SEEN: std::cell::Cell<u32> = const { std::cell::Cell::new(0) });
    let turn = SEEN.with(|seen| seen.replace(seen.get() + 1) % 3);
    let rate = match units {
        0..=63 => 0.8,
        64..=127 => 1.0,
        _ => 1.08,
    };
    rate * (0.9 + 0.1 * f64::from(turn))
}

/// A run that ends inside a trial: the queue runs dry. What the trial had
/// measured is stored, and the next start goes on with it: three more
/// windows at 128 units, not six. The comparison of 64 units with the
/// fastest size stays undecided until it has [`TRIAL_SAMPLES`] a side, in
/// the fifth start; then half the size runs once, the size is left in place
/// and stored with the trial that left it there.
#[test]
fn a_trial_is_carried_over_the_end_of_a_run_until_it_has_its_observations() {
    let root = tempfile::tempdir().unwrap();
    let store = local_store(root.path());
    let row = || store.lookup(&item_query("g/a")).expect("stored");
    let start = |windows| process_start(&store, windows, scattered);
    assert_eq!(start(6), [64, 64, 128, 128, 64, 128]);
    assert_eq!(row().knee_units, None);
    assert!(!row().knee_rates.is_empty());

    let budgets = start(12);
    assert_eq!(first_reached(&budgets)[1..], [(128, 3)], "{budgets:?}");
    let mut starts = 2;
    let mut budgets = Vec::new();
    while row().knee_units.is_none() {
        assert!(!row().knee_rates.is_empty());
        budgets = start(12);
        starts += 1;
    }
    assert_eq!((starts, &budgets[9..]), (5, &[128, 64, 32][..]));
    assert_eq!(
        (
            row().knee_units,
            row().knee_trials.failed,
            row().knee_rates.len()
        ),
        (Some(64), 1, 0)
    );
}

/// Process starts over one store. The first start's trial leaves 64 units
/// in place; that size, the trials that left it there and the wait for the
/// next (in whole twelves, rounded down) are stored, so the later starts
/// carry the wait on instead of starting a trial each: seven starts of ten
/// windows run three trials, as one job of seventy windows does.
#[test]
fn a_restart_carries_the_wait_on() {
    let root = tempfile::tempdir().unwrap();
    let store = local_store(root.path());
    let mut budgets = Vec::new();
    for _ in 0..7 {
        budgets.extend(process_start(&store, 10, flat_from_64));
        let row = store.lookup(&item_query("g/a")).expect("stored");
        assert_eq!((row.knee_units, row.max_units_measured), (Some(64), 128));
    }
    assert_eq!(windows_off(&budgets, 64), [2, 3, 12, 13, 32, 33]);
}

/// A stored working size that is too large corrects itself: a flat rate
/// opening at a stored 256 units steps down to one. Each size is stored as
/// it is reached, so a restart carries on from there.
#[test]
fn a_stored_size_that_is_too_large_steps_down() {
    let root = tempfile::tempdir().unwrap();
    let store = local_store(root.path());
    let stored = || {
        store
            .lookup(&item_query("g/a"))
            .and_then(|row| row.knee_units)
    };
    // A rate that rises to 256 units: the size moves there in the window
    // that measures it.
    let to_256: Rate = |units| (units.min(256) as f64).sqrt();
    assert_eq!(process_start(&store, 4, to_256), [64, 64, 128, 256]);
    assert_eq!(stored(), Some(256));

    let flat: Rate = |_| 22.0;
    assert_eq!(process_start(&store, 6, flat), [256, 512, 256, 128, 64, 32]);
    assert_eq!(stored(), Some(32), "stored while the trial goes on");
    // The start goes on from what the last had measured: 64 and 128 units
    // are not run again.
    assert_eq!(
        process_start(&store, 11, flat),
        [32, 32, 16, 8, 4, 2, 1, 1, 1, 1, 1]
    );
    assert_eq!(stored(), Some(1));
}

/// A trial that ran a larger size than the one it leaves marks the replica's
/// pool for release at its next window boundary, once; one that moved up to
/// the largest size it ran does not, nor one whose pool is under
/// [`TRIM_SLACK_MB`].
#[test]
fn a_trial_that_ran_a_larger_size_asks_the_pool_back() {
    // (rate, windows, the pool in MiB, it is asked back)
    let cases: [(Rate, usize, u64, bool); 3] = [
        (flat_from_64, 4, 1_000, true),
        (|units| units as f64, 12, 1_000, false),
        (flat_from_64, 4, TRIM_SLACK_MB - 1, false),
    ];
    for (rate, windows, pool_mb, asked) in cases {
        let (ledger, handle, admission) = ramping_from_seed(64);
        let peer = loaded(Some(1000), Some(0));
        let sibling = register_item_worker(&ledger, "g/a", 64, &peer).unwrap();
        let other = loaded(Some(1000), Some(0));
        let unrelated = register_item_worker(&ledger, "g/b", 64, &other).unwrap();
        push_memory(&handle, 190_000, pool_mb);
        push_memory(&peer, 190_000, pool_mb);
        push_memory(&other, 190_000, 1_000);
        // Busy replicas are ineligible for the independent idle trim path.
        sibling.note_demand(1);
        unrelated.note_demand(1);
        for _ in 0..windows {
            window_leaving_warm(&handle, &admission, |_| 2, rate);
        }
        assert_eq!(
            ledger.trial_for_test("g/a", GPU).0,
            None,
            "the trial is over"
        );
        assert_eq!(admission.take_trial_trim(), asked);
        assert_eq!(sibling.take_trial_trim(), asked);
        assert!(!unrelated.take_trial_trim());
        assert!(!admission.take_trial_trim());
        assert!(ledger.take_pending_trims().is_empty());
    }
}

/// A queue that runs dry inside a trial that ran a larger size asks the pool
/// back as the end of a trial does, and the trial is still on for when work
/// returns. Not within [`TRIM_DEBOUNCE`] of a release, nor while work is
/// queued.
#[test]
fn a_queue_that_runs_dry_inside_a_trial_asks_the_pool_back() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    push_memory(&handle, 190_000, 1_000);
    let budgets: Vec<u64> = (0..3)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, scattered))
        .collect();
    assert_eq!(budgets, [64, 64, 128]);
    let trial = ledger.trial_for_test("g/a", GPU);
    assert_eq!(trial.0, Some(128));
    admission.note_demand(5);
    assert!(!admission.take_trial_trim());
    admission.note_demand(0);
    assert!(admission.take_trial_trim());
    assert_eq!(ledger.trial_for_test("g/a", GPU), trial);

    admission.note_trim_declined();
    admission.note_demand(0);
    assert!(!admission.take_trial_trim(), "a release just answered");

    // A single request can contain enough inputs to fill the whole
    // pending probe. Wait for sustained work before resuming it.
    assert_eq!(
        ledger
            .lock()
            .workers
            .values()
            .next()
            .unwrap()
            .requests_since_dry,
        0
    );
    for hint in [Some(1), None] {
        admission.note_remaining_items(hint);
        let units = queued_window_leaving_warm(&handle, &admission, 128, |_| 2, scattered);
        assert_eq!(units, 64);
        assert_eq!(ledger.trial_for_test("g/a", GPU), trial);
    }
    assert_eq!(
        window_leaving_warm(&handle, &admission, |_| 2, scattered),
        128
    );

    // A trial that memory granted nothing above the working size holds no
    // more pool than that size needs.
    let mut replica = OneBatch::on_a_card_of(191 * OneBatch::PER_UNIT_MB);
    let fits_70 = 70 * OneBatch::PER_UNIT_MB;
    let budgets: Vec<u64> = (0..3)
        .map(|_| replica.window(fits_70, |capped| capped * 3, flat_from_64, Pool::Kept, None))
        .collect();
    assert_eq!(budgets, [64, 64, 70]);
    assert_eq!(replica.ledger.trial_for_test("g/a", GPU).0, Some(32));
    replica.admission.note_demand(0);
    assert!(!replica.admission.take_trial_trim());
}

/// A window of three batches at one unit a second, out for its batches'
/// time and `outside_ms` more. Returns its unit budget.
fn window_out_for(handle: &TelemetryHandle, admission: &Admission, outside_ms: f64) -> u64 {
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let granted = token.grant().unit_budget;
    let pool = 10 * granted + 100;
    let batch_ms = granted as f64 * 1000.0;
    let batches = (0..3)
        .map(|index| BatchMeasurement {
            duration_ms: Some(batch_ms),
            ..measurement(granted, if index == 0 { 0 } else { pool }, pool)
        })
        .collect();
    handle.lock().unwrap().record_measurements(batches);
    token.age_for_test(3.0 * batch_ms + outside_ms);
    token.finish(WindowOutcome::Responded { oom: None });
    granted
}

/// The rate is units per second of the window, from its grant to its
/// settle. A model whose batches run one unit a second at every size ends
/// at one unit when nothing else takes time; when each window takes a second
/// more, at 16 units, the smallest size whose windows are within 2.5 % of the
/// fastest.
#[test]
fn the_rate_counts_the_windows_time_outside_its_batches() {
    for (outside_ms, settled) in [(0.0, 1), (1000.0, 16)] {
        let (ledger, handle, admission) = ramping_from_seed(64);
        let budgets: Vec<u64> = (0..14)
            .map(|_| window_out_for(&handle, &admission, outside_ms))
            .collect();
        assert_eq!(
            ledger.health()[0].workers[0].knee_units,
            Some(settled),
            "{outside_ms} ms: {budgets:?}"
        );
    }

    // Each batch is charged the time outside the batches in proportion to
    // its own: in a window out twice as long as its batches ran, 64 units
    // in 100 ms count as 64 units in 200 ms, and in 300 ms as in 600 ms.
    let (ledger, handle, admission) = ramping_from_seed(64);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let batch = |duration_ms| BatchMeasurement {
        duration_ms: Some(duration_ms),
        ..measurement(64, 740, 740)
    };
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![batch(100.0), batch(300.0)]);
    token.age_for_test(800.0);
    token.finish(WindowOutcome::Responded { oom: None });
    let rates: Vec<f64> = ledger
        .throughput_for_test("g/a", GPU)
        .iter()
        .map(|(_, rate)| *rate)
        .collect();
    // The machine adds its own delays to the 800 ms.
    assert!((240.0..=320.0).contains(&rates[0]), "{rates:?}");
    assert!((rates[0] / rates[1] - 3.0).abs() < 1e-9, "{rates:?}");
}

/// For throughput a trial goes one doubling past a doubling that did not
/// gain, and on from there only if that size is faster than the last that
/// gained, by the step for both doublings. Balanced, it runs no size past
/// twice the working size.
#[test]
fn a_throughput_trial_looks_one_doubling_past_one_that_does_not_gain() {
    // (rate, the first windows, the size kept)
    let cases: [(Rate, &[u64], u64); 5] = [
        // No faster at 128, half as fast again from 256: found.
        (
            |units| [5.0, 10.0, 15.0][usize::from(units >= 64) + usize::from(units >= 256)],
            &[64, 64, 128, 256, 512, 1024, 256],
            256,
        ),
        // No faster at 128 or 256: 512 is not tried.
        (
            |units| [5.0, 10.0, 15.0][usize::from(units >= 64) + usize::from(units >= 512)],
            &[64, 64, 128, 256, 32, 64],
            64,
        ),
        // Slower at 128, and 256 faster than 128 but not than 64.
        (
            |units| {
                [5.0, 10.0, 8.0, 9.0][usize::from(units >= 64)
                    + usize::from(units >= 128)
                    + usize::from(units >= 256)]
            },
            &[64, 64, 128, 256, 32, 64],
            64,
        ),
        // 2 % faster two doublings up is under 1.5 % a doubling.
        (
            |units| [5.0, 10.0, 10.2][usize::from(units >= 64) + usize::from(units >= 256)],
            &[64, 64, 128, 256, 32, 64],
            64,
        ),
        // 4 % is over it, and under 2 % a doubling: the size stays, and the
        // trial within two doublings of it.
        (
            |units| [5.0, 10.0, 10.4][usize::from(units >= 64) + usize::from(units >= 256)],
            &[64, 64, 128, 256, 32, 64],
            64,
        ),
    ];
    for (rate, opening, settled) in cases {
        for (budget, opening, settled) in [
            (throughput(), opening, settled),
            (no_margin(), &[64, 64, 128, 32, 64], 64),
        ] {
            let (ledger, handle, admission) = ramping_with(budget, 64);
            let budgets: Vec<u64> = (0..opening.len())
                .map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate))
                .collect();
            assert_eq!(budgets, opening);
            assert_eq!(ledger.health()[0].workers[0].knee_units, Some(settled));
        }
    }
}

/// The working size is left only on a clear difference. Up: a larger size
/// 7 % faster on twelve scattered observations a side does not move it, nor
/// is a size the replica is not at passed over on those. Down: half the
/// size, 2 % slower on scattered observations, is inside the band by the
/// medians and the size stays; as fast, it is clearly inside and the size
/// moves.
#[test]
fn the_working_size_is_left_only_on_a_clear_difference() {
    let band = KNEE_MAX_BUCKET_DISPERSION;
    let scattered = |centre: f64| -> Vec<f64> {
        (0..12)
            .map(|index| centre * (0.9 + 0.2 * f64::from(index) / 11.0))
            .collect()
    };
    let sizes = [
        (32, vec![50.0; 12]),
        (64, scattered(100.0)),
        (128, scattered(107.0)),
    ];
    let placed =
        |sizes: &[_], from, enough| placed(sizes, from, band, enough, CONFIRM_SAMPLES, GPU_GAIN);
    assert_eq!(placed(&sizes[1..], 64, 0), Ok(64));
    assert_eq!(placed(&sizes[1..], 64, usize::MAX), Err(128));
    assert_eq!(placed(&sizes, 32, 0), Ok(64));
    let quiet = [(64, vec![100.0; 12]), (128, vec![107.0; 12])];
    assert_eq!(placed(&quiet, 64, 0), Ok(128));

    for (half, settled) in [(0.98, 64), (1.0, 32)] {
        let (ledger, handle, admission) = ramping_from_seed(64);
        let batches = std::cell::Cell::new(0u32);
        // Each window's three batches read 0.95, 1.0 and 1.05 times the rate.
        let rate = |units: u64| {
            batches.set(batches.get() + 1);
            let centre = match units {
                0..=31 => 50.0,
                32..=63 => 100.0 * half,
                64..=127 => 100.0,
                _ => 90.0,
            };
            centre * (0.95 + 0.05 * f64::from(batches.get() % 3))
        };
        for _ in 0..50 {
            window_leaving_warm(&handle, &admission, |_| 2, rate);
        }
        assert_eq!(
            ledger.health()[0].workers[0].knee_units,
            Some(settled),
            "{half}"
        );
    }
}

/// A step down is held to the fastest size the trial measured, from a size
/// that is no power of two as well. The rate rises 1.02x a doubling up to
/// 191 units: 95 units are within 2.5 % of the best and kept, 47 are within
/// 2.5 % of the rate at 95 and not of the best.
#[test]
fn a_step_down_is_held_to_the_fastest_size_measured() {
    let profiles = Arc::new(FakeProfiles {
        seed: Some(seeded_anchor(191, true)),
        ..FakeProfiles::default()
    });
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1_000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1_000);
    let rate = |units: u64| (units.min(191) as f64).powf(0.0286);
    let budgets: Vec<u64> = (0..10)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, rate))
        .collect();
    assert_eq!(budgets, [191, 382, 191, 95, 47, 95, 95, 95, 95, 95]);
    assert_eq!(ledger.health()[0].workers[0].knee_units, Some(95));
}

/// A stored working size that is the largest size this machine has measured
/// was cut by memory, or by the end of the run. Once it has run, the replica
/// asks for twice it, and the window granted that starts a trial whatever
/// wait is stored. With a larger size measured, the stored wait goes on.
#[test]
fn a_restart_asks_past_a_stored_size_nothing_larger_was_measured_above() {
    // A short job cannot repay even the first speculative doubling.
    let cases = [
        (
            64,
            u64::MAX,
            [64u64, 128, 64, 256, 512, 1024],
            Some((Some(2048), 0, 0)),
        ),
        (128, u64::MAX, [64; 6], Some((None, 384 - 5, 5))),
        (64, 6, [64; 6], None),
    ];
    for (anchor, remaining, expected, trial) in cases {
        let profiles = Arc::new(FakeProfiles {
            seed: Some(ProfileSeed {
                knee_units: Some(64),
                knee_trials: TrialCadence {
                    failed: 5,
                    retest_after: 384,
                },
                ..seeded_anchor(anchor, true)
            }),
            ..FakeProfiles::default()
        });
        let ledger = ledger_with(200_000, no_margin(), &profiles);
        let handle = loaded(Some(1_000), Some(0));
        let admission = ledger
            .register_worker("g/a", item_cost(64), &handle, None)
            .expect("registers");
        push_memory(&handle, 190_000, 1_000);
        let rising = |units| (units as f64).sqrt();
        let budgets: Vec<u64> = (0..6)
            .map(|done| {
                admission.note_remaining_items(Some(remaining - done));
                queued_window_leaving_warm(&handle, &admission, u64::MAX, |_| 2, rising)
            })
            .collect();
        assert_eq!(budgets, expected, "anchor {anchor}, remaining {remaining}");
        let state = ledger.trial_for_test("g/a", GPU);
        if let Some(trial) = trial {
            assert_eq!(state, trial, "anchor {anchor}");
        } else {
            assert_eq!(state.0, None);
        }
    }
}

/// A run that ends inside a trial has stored the size the trial had
/// reached, and the next start carries on from it.
#[test]
fn a_run_that_ends_inside_a_trial_is_carried_on_by_the_next() {
    let root = tempfile::tempdir().unwrap();
    let store = local_store(root.path());
    let rising: Rate = |units| (units as f64).sqrt();
    assert_eq!(process_start(&store, 5, rising), [64, 64, 128, 256, 512]);
    let row = store.lookup(&item_query("g/a")).expect("stored");
    assert_eq!((row.knee_units, row.max_units_measured), (Some(512), 512));
    assert_eq!(
        process_start(&store, 5, rising),
        [512, 1024, 512, 2048, 4096]
    );
}

/// What the last run's trial had measured goes before this run's
/// observations: the ring drops it first.
#[test]
fn stored_observations_are_older_than_this_runs() {
    let stored = (0..70).flat_map(|_| [(64, 8.0), (128, 8.0)]).collect();
    let profiles = Arc::new(FakeProfiles {
        seed: Some(ProfileSeed {
            knee_units: Some(64),
            knee_rates: stored,
            ..seeded_anchor(128, true)
        }),
        ..FakeProfiles::default()
    });
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1_000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1_000);
    for _ in 0..2 {
        window_leaving_warm(&handle, &admission, |_| 2, |_| 8.08);
    }
    let ring = ledger.throughput_for_test("g/a", GPU);
    assert_eq!(ring.len(), KNEE_RING);
    assert_eq!((ring[0].1, ring[KNEE_RING - 1]), (8.0, (64, 8.08)));
}

/// A trial that steps the size down counts as one that moved it: the next
/// comes after [`RETEST_WINDOWS`] windows.
#[test]
fn a_step_down_starts_the_wait_over() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let budgets: Vec<u64> = (0..9)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, |_| 22.0))
        .collect();
    assert_eq!(budgets, [64, 64, 128, 32, 16, 8, 4, 2, 1]);
    assert_eq!(ledger.trial_for_test("g/a", GPU), (None, RETEST_WINDOWS, 0));
}

/// Each doubling of a trial has [`TRIAL_WINDOWS`] windows of its own. With
/// one observation a window, scattered so that only twelve a side decide,
/// the first doubling takes 23 windows and the second, which has no rate to
/// wait for at the working size, 14. The trial, for throughput, stays within
/// two doublings of the working size and turns to comparing 256 units with it.
#[test]
fn each_doubling_has_its_own_windows_to_be_decided_in() {
    let seen = std::cell::RefCell::new(std::collections::HashMap::<u64, u32>::new());
    // 1.05x a doubling; a size's observations run through twelve values
    // spread over a fifth of the rate.
    let rate = |units: u64| {
        let mut seen = seen.borrow_mut();
        let count = seen.entry(units).or_insert(0);
        *count += 1;
        (units as f64).powf(0.0704) * (0.9 + 0.2 * f64::from(*count % 12) / 11.0)
    };
    let mut replica = OneBatch::with(60_000, throughput());
    let budgets: Vec<u64> = (0..45)
        .map(|_| replica.window(60_000, a_batch_and_a_half, &rate, Pool::Kept, None))
        .collect();
    assert_eq!(first_reached(&budgets)[1..], [(128, 5), (256, 28)]);
    assert_eq!(budgets[27..41], [256; 14]);
    assert_eq!(budgets[41], 64);
}

/// Batches of whole 3-unit items fill a budget of 64 units with 63, and the
/// ratchet then admits 126 of the 128 a trial asks for: a full batch of
/// that size, not a step memory cut short, and the trial goes on past it.
#[test]
fn a_batch_of_whole_items_just_under_its_budget_is_a_full_batch() {
    let (ledger, handle, admission) = ramping_from_seed(64);
    let budgets: Vec<u64> = (0..6)
        .map(|_| {
            let token = admission
                .request_grant(u64::MAX, None, 1, 0)
                .expect("granted");
            let granted = token.grant().unit_budget;
            let units = granted - granted % 3;
            let pool = 10 * granted + 100;
            let batches = (0..3)
                .map(|index| BatchMeasurement {
                    duration_ms: Some(1000.0 * (units as f64).sqrt()),
                    ..measurement(units, if index == 0 { 0 } else { pool }, pool)
                })
                .collect();
            handle.lock().unwrap().record_measurements(batches);
            token.finish(WindowOutcome::Responded { oom: None });
            granted
        })
        .collect();
    assert_eq!(budgets, [64, 64, 126, 252, 504, 1008]);
    assert_eq!(ledger.health()[0].workers[0].knee_units, Some(1024));
}

/// What a step memory blocked leaves behind, on a card with room for 70
/// units and a rate that stops rising at 64.
#[test]
fn a_blocked_step_is_asked_for_again_until_it_fails_or_is_granted() {
    let fits_70 = 70 * OneBatch::PER_UNIT_MB;
    let fits_191 = 191 * OneBatch::PER_UNIT_MB;
    let full = |capped: u64| capped * 3;
    let run = |replica: &mut OneBatch, room_mb: u64, windows: usize| -> Vec<u64> {
        (0..windows)
            .map(|_| replica.window(room_mb, full, flat_from_64, Pool::Kept, None))
            .collect()
    };

    // Nothing above 64 units is granted: the replica keeps asking for 128
    // and runs the 70 it gets, which is no size of its own and leaves no
    // pool to release.
    let mut replica = OneBatch::on_a_card_of(fits_191);
    assert_eq!(run(&mut replica, fits_70, 6), [64, 64, 70, 32, 70, 70]);
    assert_eq!(
        replica.ledger.trial_for_test("g/a", GPU),
        (None, RETEST_WINDOWS - 2, 1)
    );
    assert!(!replica.admission.take_trial_trim());
    // The room returns: a trial at once, and its count starts over.
    assert_eq!(run(&mut replica, fits_191, 3), [128, 32, 64]);
    assert_eq!(
        replica.ledger.trial_for_test("g/a", GPU),
        (None, RETEST_WINDOWS - 1, 1)
    );

    // A window that runs out of memory ends the asking: when the room
    // returns the replica runs its own size until the next trial is due.
    let mut replica = OneBatch::on_a_card_of(fits_191);
    run(&mut replica, fits_70, 6);
    let oom = Some(ErrorFrameOom::Marker);
    replica.window(fits_70, full, flat_from_64, Pool::Kept, oom);
    let after = run(&mut replica, fits_191, 8);
    assert!(after.iter().all(|units| *units <= 64), "{after:?}");

    // Nor is a size asked past once the replica has stepped down from it:
    // with a rate flat from 32 units the size ends at 32, and 64 ran.
    let flat_from_32 = |units: u64| (units.min(32) as f64).sqrt();
    let mut replica = OneBatch::on_a_card_of(fits_191);
    let budgets: Vec<u64> = (0..8)
        .map(|_| replica.window(fits_70, full, flat_from_32, Pool::Kept, None))
        .collect();
    assert_eq!(budgets, [64, 64, 70, 32, 16, 32, 32, 32]);
}

/// A job of `items` one-unit requests as extraction sends it: each window
/// takes what the dispatcher's target asks for, its request count is its
/// unit count, and the remaining count falls as windows finish. Returns
/// each window's unit budget and the size the trial in progress, if any,
/// asked for after it; the queue runs dry at the end.
fn job_of(
    ledger: &VramLedger,
    handle: &TelemetryHandle,
    admission: &Admission,
    items: u64,
    rate_at: impl Fn(u64) -> f64,
) -> Vec<(u64, Option<u64>)> {
    let mut left = items;
    let mut windows = Vec::new();
    while left > 0 {
        let take = admission.window_target_units().min(left);
        admission.note_remaining_items(Some(left));
        let token = admission
            .request_grant(take, None, take as usize, (left - take) as usize)
            .expect("granted");
        let granted = token.grant().unit_budget;
        let pool = 10 * granted + 100;
        let mut batches = Vec::new();
        let mut rest = take;
        while rest > 0 {
            let units = rest.min(granted);
            let before = if batches.is_empty() { 0 } else { pool };
            batches.push(BatchMeasurement {
                duration_ms: Some(units as f64 * 1000.0 / rate_at(units)),
                ..measurement(units, before, pool)
            });
            rest -= units;
        }
        handle.lock().unwrap().record_measurements(batches);
        token.finish(WindowOutcome::Responded { oom: None });
        windows.push((granted, ledger.trial_for_test("g/a", GPU).0));
        left -= take;
    }
    admission.note_demand(0);
    windows
}

/// A trial starts only when the job can repay [`PROBE_PAYBACK_WINDOWS`]
/// windows of the size it asks for first, twice the working size. A job of
/// 4 000 one-unit items can repay sixteen windows of 64 units (192 requests
/// each) but not of 128 (384 each), so a trial started there could never run
/// a window: it would sit for the rest of the job, and every later job that
/// short, asking for windows twice as deep. A long job still trials and
/// grows.
#[test]
fn a_job_that_cannot_repay_the_trials_windows_starts_none() {
    let rising: Rate = |units| (units.min(256) as f64).sqrt();
    let (ledger, handle, admission) = ramping_from_seed(64);
    for _ in 0..3 {
        let windows = job_of(&ledger, &handle, &admission, 4_000, rising);
        assert!(
            windows.iter().all(|window| *window == (64, None)),
            "{windows:?}"
        );
    }
    let windows = job_of(&ledger, &handle, &admission, 20_000, rising);
    assert!(
        windows.iter().any(|(units, _)| *units == 256),
        "{windows:?}"
    );
    assert_eq!(ledger.health()[0].workers[0].knee_units, Some(256));
}

/// A size no batch can be of (one item is larger than it) is not run for a
/// trial's windows: after two windows asked for half the working size
/// produced no batch of it, the trial is over. Items of 1 MiP against an
/// opening size of one item, with a rate that does not rise.
#[test]
fn a_size_smaller_than_one_item_ends_the_trial() {
    const ITEM: u64 = 1 << 20;
    let cost = CostDimension {
        unit: CostUnit::Pixel,
        aggregation: Some(CostAggregation::Sum),
        seed_units: Some(ITEM as u32),
        ..item_cost(1)
    };
    let ledger = ledger(200_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = ledger
        .register_worker("g/a", cost, &handle, None)
        .expect("registers");
    admission.note_remaining_items(Some(u64::MAX));
    push_memory(&handle, 190_000, 1000);
    let budgets: Vec<u64> = (0..40)
        .map(|_| {
            let token = admission
                .request_grant(u64::MAX, None, 1, 0)
                .expect("granted");
            let budget = token.grant().unit_budget;
            let items = (budget / ITEM).max(1);
            let pool = 10 * items + 100;
            let batches = (0..WINDOW_DEPTH_MULTIPLIER)
                .map(|index| BatchMeasurement {
                    items: Some(items),
                    units: Some(items * ITEM),
                    next_over_budget: true,
                    duration_ms: Some(items as f64 * 100.0),
                    ..measurement(items * ITEM, if index == 0 { 0 } else { pool }, pool)
                })
                .collect();
            handle.lock().unwrap().record_measurements(batches);
            token.finish(WindowOutcome::Responded { oom: None });
            budget
        })
        .collect();
    // Each down trial ends on its second sub-item window. After the
    // normal retest wait the same workload may legitimately try again.
    let mut trials = 0;
    for run in budgets
        .split(|&budget| budget >= ITEM)
        .filter(|run| !run.is_empty())
    {
        assert_eq!(run, [ITEM / 2, ITEM / 2], "budgets: {budgets:?}");
        trials += 1;
    }
    assert_eq!(
        trials, 2,
        "expected the initial trial and one retest: {budgets:?}"
    );
    assert_eq!(ledger.health()[0].workers[0].knee_units, Some(ITEM));
}

/// A trial that room returning started, then put off under memory
/// pressure, waits [`RETEST_WINDOWS`] windows like any other: the asking
/// for twice the working size ended when the trial started.
#[test]
fn a_trial_room_returned_and_pressure_put_off_waits_like_any_other() {
    let profiles = Arc::new(FakeProfiles {
        seed: Some(seeded_anchor(64, true)),
        ..FakeProfiles::default()
    });
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1_000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1_000);
    let flat: Rate = |_| 22.0;
    let opened: Vec<u64> = (0..2)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, flat))
        .collect();
    assert_eq!(
        opened,
        [64, 128],
        "a stored size nothing was measured above"
    );
    assert!(ledger.trial_for_test("g/a", GPU).0.is_some());

    ledger.set_memory_pressure_for_test(mps::MemoryPressure::Warning);
    window_leaving_warm(&handle, &admission, |_| 2, flat);
    assert_eq!(ledger.trial_for_test("g/a", GPU), (None, RETEST_WINDOWS, 0));
    ledger.set_memory_pressure_for_test(mps::MemoryPressure::Normal);
    let after: Vec<u64> = (0..4)
        .map(|_| window_leaving_warm(&handle, &admission, |_| 2, flat))
        .collect();
    assert_eq!(after, [64; 4]);
}

/// A trial resumes the last run's observations only while the working
/// size's rate has not moved since: one twice as fast drops them, and the
/// trial measures its sizes afresh.
#[test]
fn stored_observations_from_another_rate_are_dropped() {
    let stored: Vec<(u64, f64)> = (0..24).flat_map(|_| [(64, 8.0), (128, 8.0)]).collect();
    let profiles = Arc::new(FakeProfiles {
        seed: Some(ProfileSeed {
            knee_units: Some(64),
            knee_rates: stored,
            ..seeded_anchor(128, true)
        }),
        ..FakeProfiles::default()
    });
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1_000), Some(0));
    let admission = ledger
        .register_worker("g/a", item_cost(64), &handle, None)
        .expect("registers");
    push_memory(&handle, 190_000, 1_000);
    for _ in 0..2 {
        window_leaving_warm(&handle, &admission, |_| 2, |_| 16.0);
    }
    assert!(
        ledger.trial_for_test("g/a", GPU).0.is_some(),
        "a trial started"
    );
    let ring = ledger.throughput_for_test("g/a", GPU);
    assert!(ring.iter().all(|(_, rate)| *rate == 16.0), "{ring:?}");
}

/// Items over half the budget and under [`FULL_BATCH_RATIO`] of it: a batch
/// with no room for the next item is, for the gain rule, a batch of its
/// budget, so the working size has a rate and a trial can start. Its rate
/// keeps the units that ran. 1 048 576-pixel images against 2 000 000.
#[test]
fn a_batch_with_no_room_for_the_next_item_is_a_batch_of_its_size() {
    let image = 1_048_576;
    let (ledger, handle, admission) = ramping_from_seed(2_000_000);
    admission.note_remaining_items(Some(1_000_000));
    let started = (0..30).any(|_| {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let per = (token.grant().unit_budget / image).max(1);
        let batch = |before| BatchMeasurement {
            next_over_budget: true,
            duration_ms: Some(100.0 * (per as f64).sqrt()),
            ..measurement(per * image, before, 110)
        };
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![batch(0), batch(110), batch(110)]);
        token.finish(WindowOutcome::Responded { oom: None });
        ledger.trial_for_test("g/a", GPU).0.is_some()
    });
    assert!(started, "a trial started");
    let ring = ledger.throughput_for_test("g/a", GPU);
    let (units, rate) = ring[0];
    assert_eq!(units, 1_600_000, "counted at the budget's floor");
    assert!(
        (rate - image as f64 * 10.0).abs() < 1e-6 * rate,
        "{rate}: the units that ran"
    );
}

/// A batch with no room for the next item but at most half the budget is no
/// batch of the budget: the ring keeps the size it ran.
#[test]
fn a_small_batch_with_no_room_for_the_next_item_keeps_its_size() {
    let (ledger, handle, admission) = ramping_from_seed(2_000_000);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(token.grant().unit_budget, 2_000_000);
    let batch = |units, before| BatchMeasurement {
        next_over_budget: true,
        ..measurement(units, before, 110)
    };
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![batch(1_000_000, 0), batch(1_000_001, 110)]);
    token.finish(WindowOutcome::Responded { oom: None });
    let units: Vec<u64> = ledger
        .throughput_for_test("g/a", GPU)
        .iter()
        .map(|(units, _)| *units)
        .collect();
    assert_eq!(units, [1_000_000, 1_600_000]);
}

/// A batch the impl cut from `from_units` to `to_units` for its shapes.
fn cut_for_shapes(to_units: u64, from_units: u64) -> BatchMeasurement {
    BatchMeasurement {
        clamped: Some(ClampReport {
            from_units,
            to_units,
            free_mb: None,
            reason: Some(CLAMP_REASON_INDEX_LIMIT.to_owned()),
        }),
        ..warm_batch(to_units, 100.0)
    }
}

/// A replica that opens above its seed and is held below that opening, by a
/// shape ceiling or a death cap, places its working size where it is held,
/// as one that opens at its seed does. Its trial stays inside the limit and,
/// on a flat rate, steps the size down.
#[test]
fn a_replica_held_below_its_opening_size_places_its_working_size_there() {
    let flat = |_| 100.0;
    for died in [false, true] {
        let ledger = ledger(16_384, no_margin());
        let handle = loaded(Some(1000), Some(0));
        let cost = CostDimension {
            opening_units: Some(64),
            ..item_cost(4)
        };
        let admission = ledger.register_worker("g/a", cost, &handle, None).unwrap();
        push_memory(&handle, 15_000, 0);
        for expected in [4, 8, 16] {
            assert_eq!(window_at_the_rate(&handle, &admission, flat), expected);
        }
        // The window of 32 is cut to 16 for its shapes, or its worker dies.
        let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
        assert_eq!(token.grant().unit_budget, 32);
        if died {
            token.finish(WindowOutcome::WorkerDied);
            assert_eq!(ledger.health()[0].workers[0].death_cap_units, Some(16));
        } else {
            handle
                .lock()
                .unwrap()
                .record_measurements(vec![cut_for_shapes(16, 32)]);
            token.finish(WindowOutcome::Responded { oom: None });
            let ceiling = ledger.shape_ceiling_for_test("g/a", GPU);
            assert_eq!(ceiling.map(|(units, ..)| units), Some(16));
        }
        assert_eq!(window_at_the_rate(&handle, &admission, flat), 16);
        assert_eq!(
            ledger.health()[0].workers[0].knee_units,
            Some(16),
            "died: {died}"
        );
        // Fewer than the death cap's twelve windows before its retest.
        let budgets: Vec<u64> = (0..10)
            .map(|_| window_at_the_rate(&handle, &admission, flat))
            .collect();
        assert!(budgets.iter().all(|units| *units <= 16), "{budgets:?}");
        let working = ledger.health()[0].workers[0].knee_units;
        assert!(
            working.is_some_and(|units| units < 16),
            "died: {died}, {working:?}, {budgets:?}"
        );
    }
}

/// A shape ceiling at the working size leaves a trial only its smaller size.
/// Each such trial that keeps the size lengthens this run's wait as any
/// other does, but the store, which never holds the ceiling, is not told:
/// a restart that meets no ceiling tries the larger size on the wait the
/// other trials set.
#[test]
fn a_trial_the_shape_ceiling_held_to_its_smaller_size_is_not_stored() {
    let profiles = Arc::new(FakeProfiles::default());
    let ledger = ledger_with(200_000, no_margin(), &profiles);
    let handle = loaded(Some(1000), Some(0));
    let admission = register_item_worker(&ledger, "g/a", 4, &handle).unwrap();
    push_memory(&handle, 190_000, 1000);
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    let granted = token.grant().unit_budget;
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![cut_for_shapes(16, granted)]);
    token.finish(WindowOutcome::Responded { oom: None });
    let rising = |units: u64| units as f64;
    for _ in 0..80 {
        let granted = window_at_the_rate(&handle, &admission, rising);
        assert!(granted <= 16, "granted {granted}");
    }
    let (_, retest_after, failed) = ledger.trial_for_test("g/a", GPU);
    assert_eq!(ledger.health()[0].workers[0].knee_units, Some(16));
    assert!(
        failed >= 2,
        "this run's wait doubles: {failed}, {retest_after}"
    );
    let updates = profiles.updates.lock().unwrap();
    assert!(updates.iter().any(|update| update.knee_units == Some(16)));
    for update in updates.iter() {
        assert_eq!(update.knee_trials.failed, 0, "{:?}", update.knee_trials);
        assert!(
            update.knee_trials.retest_after <= RETEST_WINDOWS,
            "{:?}",
            update.knee_trials
        );
    }
}
