//! Trims: when an idle or squeezing resident is asked to release its pool.
use super::*;

/// An unbounded window for `admission`.
fn window(admission: &Admission) -> GrantToken {
    admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted")
}

/// Ages `admission`'s trim clocks one second past `quiet`.
fn age_past(ledger: &VramLedger, admission: &Admission, quiet: Duration) {
    ledger.age_trim_clocks_for_test(admission.worker_id(), quiet + Duration::from_secs(1));
}

/// A 1000 MiB-base resident with `pool_mb` of pool on a card with 6000 free.
fn resident(ledger: &Arc<VramLedger>, id: &str, pool_mb: u64) -> (TelemetryHandle, Admission) {
    let handle = loaded(Some(1000), Some(0));
    let admission = register_item_worker(ledger, id, 4, &handle).unwrap();
    push_memory(&handle, 6000, pool_mb);
    ledger.ingest_all_for_test();
    (handle, admission)
}

/// The squeezed 10 000 MiB card: an idle resident (4000 base + 1000 MiB of
/// retained pool) beside a hungry one (4800 base, no pool of its own).
/// footprints = (4000 + 1000) + 4800 = 9800; external = 0; headroom = 200,
/// below the 256 MiB pre-fit contention floor.
struct Squeeze {
    idle: TelemetryHandle,
    resident: Admission,
    _hungry: TelemetryHandle,
    asking: Admission,
}

fn squeeze(ledger: &Arc<VramLedger>) -> Squeeze {
    let idle = loaded(Some(4000), Some(0));
    let resident = register_item_worker(ledger, "g/idle", 4, &idle).unwrap();
    let hungry = loaded(Some(4800), Some(0));
    let asking = register_item_worker(ledger, "g/hungry", 4, &hungry).unwrap();
    push_memory(&idle, 200, 1000);
    push_memory(&hungry, 200, 0);
    ledger.ingest_all_for_test();
    Squeeze {
        idle,
        resident,
        _hungry: hungry,
        asking,
    }
}

/// Records one batch that paid `retries` allocator retries.
fn record_retries(handle: &TelemetryHandle, retries: u64) {
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            alloc_retries: Some(retries),
            ..measurement(4, 0, 10)
        }]);
}

/// An eight-sample fit with this slope and no intercept.
fn fit_with_slope(slope_mb_per_unit: f64) -> FitSnapshot {
    FitSnapshot {
        slope_mb_per_unit,
        intercept_mb: 0.0,
        residual_mb: 0.0,
        samples: 8,
        version: 1,
    }
}

#[test]
fn a_busy_replica_returns_excess_pool_when_another_program_needs_the_room() {
    let ledger = ledger(16_000, user_margin(0.1));
    let handle = loaded(Some(1_000), Some(0));
    let active = register_item_worker(&ledger, "g/a", 64, &handle).unwrap();
    push_memory(&handle, 9_000, 6_000);
    ledger.ingest_all_for_test();
    assert!(!active.take_pressure_trim());
    active.note_trim_declined(); // an unrelated request just finished
    ledger.record_free_for_test(GPU, 0);
    assert!(active.take_pressure_trim());
    active.note_trim_declined();
    assert!(!active.take_pressure_trim(), "a declined trim is debounced");
    age_past(&ledger, &active, TRIM_DEBOUNCE);
    assert!(active.take_pressure_trim());
    push_memory(&handle, 6_000, 0);
    active.note_trimmed(TrimReply {
        released_mb: Some(6_000),
        release_ms: None,
    });
    age_past(&ledger, &active, TRIM_DEBOUNCE);
    assert!(!active.take_pressure_trim());
}

/// A one-item queue still needs the full price of that item. Keeping
/// the queue moving with a single item must not hide a memory squeeze.
#[test]
fn an_underfunded_single_item_still_asks_for_a_neighbours_pool() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    ledger.install_fit_for_test("g/hungry", GPU, fit_with_slope(300.0));
    age_past(&ledger, &s.resident, IDLE_BEFORE_TRIM);
    let token = s.asking.request_grant(1, None, 1, 0).unwrap();
    let grant = token.grant();
    assert_eq!((grant.unit_budget, grant.mb), (1, 200));
    assert!(grant.squeezed);
    let requests = ledger.take_pending_trims();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].worker, s.resident.worker_id());
}

/// A squeezed window plus an **idle** resident holding pool slack on the same
/// GPU raises a trim signal for the manager.
#[test]
fn a_squeezed_window_flags_an_idle_resident_holding_pool_slack() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    assert_eq!(ledger.headroom_mb(GPU), 200);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "nothing is flagged until someone actually comes up short"
    );

    let token = window(&s.asking);
    let trims = ledger.take_pending_trims();
    assert_eq!(trims.len(), 1, "the idle resident is flagged, once");
    assert_eq!(trims[0].inference_id, "g/idle");
    assert_eq!(trims[0].worker, s.resident.worker_id());
    assert!(
        ledger.take_pending_trims().is_empty(),
        "the queue is drained, not copied"
    );
    drop(token);

    // An undelivered flag leaves the resident a candidate.
    let token = window(&s.asking);
    assert_eq!(
        ledger.take_pending_trims().len(),
        1,
        "the undelivered flag cost the replica nothing, so it costs the \
         next squeeze nothing"
    );
    drop(token);

    // Debounce: once it has answered, a squeezed window re-flags nothing.
    push_memory(&s.idle, 1200, 0);
    s.resident.note_trimmed(released(1000));
    let token = window(&s.asking);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "the same resident is not re-flagged within TRIM_DEBOUNCE"
    );
    drop(token);
}

/// The three ways an idle resident is *not* worth trimming.
#[test]
fn trims_are_not_flagged_without_a_squeeze_slack_and_idleness() {
    for (base, pool, candidate, why) in [
        (
            1000,
            1000,
            true,
            "a comfortable GPU never trims, however much pool a neighbour holds",
        ),
        (
            4800,
            TRIM_SLACK_MB - 1,
            false,
            "below TRIM_SLACK_MB the trade is not worth making",
        ),
    ] {
        let ledger = ledger(10_000, no_margin());
        let idle = loaded(Some(base), Some(0));
        let resident = register_item_worker(&ledger, "g/idle", 4, &idle).unwrap();
        let hungry = loaded(Some(base), Some(0));
        let asking = register_item_worker(&ledger, "g/hungry", 4, &hungry).unwrap();
        let free = 10_000 - 2 * base - pool;
        push_memory(&idle, free, pool);
        push_memory(&hungry, free, 0);
        ledger.ingest_all_for_test();
        assert_eq!(ledger.headroom_mb(GPU), free);
        assert_eq!(
            VramLedger::largest_free_pool_locked(&ledger.lock(), GPU, asking.worker_id()),
            candidate.then_some(resident.worker_id()),
        );
        let token = window(&asking);
        assert!(ledger.take_pending_trims().is_empty(), "{why}");
        drop(token);
    }

    // The squeezed card, with the resident's own window in flight.
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    let held = window(&s.resident);
    let token = window(&s.asking);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "a replica with a window in flight is never flagged"
    );
    drop(token);
    drop(held);
}

/// A requester priced at `mb = 0` with no headroom flags the largest free
/// pool on the GPU, idle or not: a replica running back-to-back windows is
/// never idle for [`IDLE_BEFORE_TRIM`].
#[test]
fn a_starved_neighbour_reaches_a_busy_residents_pool_through_a_trim() {
    let ledger = ledger(10_000, no_margin());
    let pinned = loaded(Some(1000), Some(0));
    let pinned_admission = register_item_worker(&ledger, "g/pinned", 4, &pinned).unwrap();
    let neighbour = loaded(Some(200), Some(0));
    let neighbour_admission = register_item_worker(&ledger, "g/neighbour", 4, &neighbour).unwrap();
    neighbour_admission.note_demand(1);
    push_memory(&pinned, 0, 8500);
    push_memory(&neighbour, 0, 0);
    ledger.ingest_all_for_test();

    // With the pool credit the resident is not squeezed, so it will not
    // self-trim, and settling leaves it not idle.
    let held = window(&pinned_admission);
    assert!(!held.grant().squeezed, "no longer its own squeeze");
    drop(held);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "the resident's own window asks nothing of anyone"
    );

    let starved = window(&neighbour_admission);
    assert_eq!(starved.grant().mb, 0);
    assert!(
        starved.grant().squeezed,
        "the neighbour is the squeezed one"
    );
    let trims = ledger.take_pending_trims();
    assert_eq!(
        trims
            .iter()
            .map(|trim| trim.inference_id.as_str())
            .collect::<Vec<_>>(),
        vec!["g/pinned"],
        "the busy resident holding the 8500 MiB is asked for it"
    );
    drop(starved);

    // Once the resident has answered, the debounce bounds it.
    pinned_admission.note_trimmed(released(0));
    let starved = window(&neighbour_admission);
    assert!(ledger.take_pending_trims().is_empty());
    drop(starved);
}

/// With the limit under this replica's *base* because of an external
/// tenant, even its own pool cannot price a window: the blind grant stands
/// and the requester is flagged for its own trim.
#[test]
fn a_memory_blind_window_flags_the_resident_whose_pool_filled_the_gpu() {
    let ledger = ledger(69_500, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = register_item_worker(&ledger, "g/pinned", 4, &handle).unwrap();
    // 1000 base + 8500 pool against a 60 000 MiB external tenant plus a 9000
    // margin bonus: limit = 500, under the base alone.
    push_memory(&handle, 0, 8500);
    ledger.ingest_all_for_test();
    assert_eq!(ledger.health()[0].headroom_mb, 0);

    let token = window(&admission);
    assert_eq!(token.grant().mb, 0, "memory-blind: priced at nothing");
    assert!(token.grant().squeezed);
    assert!(ledger.take_pending_trims().is_empty(), "busy, not idle");
    assert_eq!(admission.take_boundary_trim(), None);
    drop(token);
    assert_eq!(admission.take_boundary_trim(), Some(TRIM_TRIGGER_SQUEEZED));
    assert_eq!(admission.take_boundary_trim(), None, "once per boundary");

    // Bounded, once it has answered, by the same debounce.
    push_memory(&handle, 8500, 0);
    admission.note_trimmed(released(8500));
    let token = window(&admission);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "not re-flagged on every window within TRIM_DEBOUNCE"
    );
    drop(token);
}

/// A resident squeezed to `mb = 0` by somebody *else's* memory holds no pool
/// worth releasing, so it is not asked to trim.
#[test]
fn a_memory_blind_window_does_not_flag_a_resident_holding_no_pool() {
    let ledger = ledger(10_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let admission = register_item_worker(&ledger, "g/starved", 4, &handle).unwrap();
    // 1000 base + 100 pool; the other 8900 MiB is an external process.
    push_memory(&handle, 0, 100);
    ledger.ingest_all_for_test();
    assert_eq!(ledger.health()[0].headroom_mb, 0);

    let token = window(&admission);
    assert_eq!(token.grant().mb, 0);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "below TRIM_SLACK_MB the pool is not what filled this card"
    );
    drop(token);
}

/// After a trim lands, the released slack must stop being charged.
#[test]
fn a_trim_reply_releases_the_slack_from_the_footprint() {
    let ledger = ledger(10_000, no_margin());
    let handle = loaded(Some(4000), Some(0));
    let admission = register_item_worker(&ledger, "g/idle", 4, &handle).unwrap();
    push_memory(&handle, 5000, 1000);
    ledger.ingest_all_for_test();
    assert_eq!(
        ledger.health()[0].workers[0].footprint_mb,
        5000,
        "4000 base + 1000 pool growth"
    );

    // The worker answered `trim` and its reply's sample is in telemetry.
    push_memory(&handle, 6000, 0);
    admission.note_trimmed(released(1000));
    assert_eq!(
        ledger.health()[0].workers[0].footprint_mb,
        4000,
        "the pool is gone; only the base is still charged"
    );
    assert_eq!(
        ledger.health()[0].workers[0].reserved_mb,
        Some(0),
        "and the ledger's view of the pool matches what the worker reported"
    );
}

/// A CUDA allocator can see its release before the driver counters
/// advance. A simultaneous competing allocation looks the same and
/// must not buy the old room back on speculation.
#[tokio::test]
async fn a_trim_with_missing_free_bytes_checks_the_driver_once() {
    for (reply_free, probed_free, expected_free, probes) in [
        (5000, Some(9000), 9000, 1),
        (5000, Some(5000), 5000, 1),
        (5000, None, 5000, 1),
        (9000, None, 9000, 0),
    ] {
        let ledger = ledger(10_000, no_margin());
        let handle = loaded(Some(1000), Some(0));
        let admission = register_item_worker(&ledger, "g/idle", 8, &handle).unwrap();
        push_memory(&handle, 5000, 4000);
        ledger.ingest_all_for_test();
        let before = *window(&admission).grant();
        ledger.install_probe_stub(probed_free.map(|free_mb| {
            vec![GpuMemory {
                uuid: GPU.to_owned(),
                total_mb: 10_000,
                free_mb,
                gtt: None,
            }]
        }));
        push_memory(&handle, reply_free, 0);
        admission.finish_trim(released(4000)).await;
        assert_eq!(ledger.probe_calls(), probes);
        let device = &ledger.health()[0];
        assert_eq!(device.external_mb, 9000 - expected_free);
        assert_eq!(device.headroom_mb, expected_free);
        let after = *window(&admission).grant();
        if expected_free == 9000 {
            assert_eq!(
                (after.unit_budget, after.mb),
                (before.unit_budget, before.mb)
            );
        } else {
            assert!(after.mb <= 5000);
        }
    }
}

/// A pre-fit share landing on its contention floor is **not** a squeeze on its own.
#[test]
fn a_lopsided_pre_fit_split_on_a_wide_open_gpu_is_not_a_squeeze() {
    let ledger = ledger(200_000, no_margin());
    // The trim candidate: idle, and holding 1000 MiB of pool slack.
    let idle = loaded(Some(1000), Some(0));
    let _idle = register_item_worker(&ledger, "g/idle", 4, &idle).unwrap();
    // Two hungry pre-fit models, appetites 1 vs 4000.
    let small = loaded(Some(1), Some(0));
    let asking = register_item_worker(&ledger, "g/small", 64, &small).unwrap();
    let big = loaded(Some(4000), Some(0));
    let other = register_item_worker(&ledger, "g/big", 4, &big).unwrap();
    other.note_demand(3);
    // footprints = (1000 + 1000) + 1 + 4000 = 6001; external = 0.
    push_memory(&idle, 193_999, 1000);
    push_memory(&small, 193_999, 0);
    push_memory(&big, 193_999, 0);
    ledger.ingest_all_for_test();
    assert_eq!(
        ledger.headroom_mb(GPU),
        193_999,
        "nearly the whole 200 GB GPU is unclaimed"
    );

    // 6 units of a 64-unit seed are designed to cost 240 MiB, under the
    // floor, so the share is not raised to the batch's cost.
    let token = asking.request_grant(6, None, 1, 0).expect("granted");
    assert!(
        token.grant().mb <= SEED_BATCH_FLOOR_MB,
        "the premise: this share really did land on its floor ({} MiB)",
        token.grant().mb
    );
    assert!(
        ledger.take_pending_trims().is_empty(),
        "a floor reached by an uneven split on an empty GPU is not a squeeze"
    );
    drop(token);
}

/// Post-fit, the squeeze question is answered in units: the slice buys fewer units
/// than this window wanted.
#[test]
fn post_fit_a_squeeze_is_affordability_not_the_ramp() {
    // A GPU with room to spare: the budget is bounded by what was measured.
    let roomy = ledger(200_000, no_margin());
    let idle = loaded(Some(1000), Some(0));
    let _idle = register_item_worker(&roomy, "g/idle", 4, &idle).unwrap();
    let handle = loaded(Some(1000), Some(0));
    let admission = register_item_worker(&roomy, "g/a", 4, &handle).unwrap();
    push_memory(&idle, 190_000, 1000);
    push_memory(&handle, 190_000, 0);
    roomy.ingest_all_for_test();
    for units in [4, 8, 16] {
        measured_window(&handle, &admission, units);
    }
    let slope = roomy.health()[0]
        .workers
        .iter()
        .find(|worker| worker.inference_id == "g/a")
        .and_then(|worker| worker.fit.as_ref())
        .expect("fitted by now")
        .slope_mb_per_unit;
    assert!(slope > 0.0);
    roomy.take_pending_trims();
    let token = window(&admission);
    assert!(
        (token.grant().unit_budget as f64) * slope < roomy.headroom_mb(GPU) as f64,
        "the premise: memory was nowhere near the binding constraint"
    );
    assert!(
        roomy.take_pending_trims().is_empty(),
        "a ratchet-bounded window must not trim a neighbour: freeing pool \
         cannot buy it a single extra unit"
    );
    drop(token);

    // The same fitted model on a GPU with almost nothing left.
    let tight = ledger(10_000, no_margin());
    let idle = loaded(Some(4000), Some(0));
    let _idle = register_item_worker(&tight, "g/idle", 4, &idle).unwrap();
    let handle = loaded(Some(4980), Some(0));
    let admission = register_item_worker(&tight, "g/a", 4, &handle).unwrap();
    // footprints = (4000 + 1000) + 4980 = 9980; external = 0; headroom = 20.
    push_memory(&idle, 20, 1000);
    push_memory(&handle, 20, 0);
    tight.ingest_all_for_test();
    assert_eq!(tight.headroom_mb(GPU), 20);
    // 10 MiB/unit against a 20 MiB slice buys 2 units where the seed batch
    // wants 4.
    tight.install_fit_for_test("g/a", GPU, fit_with_slope(10.0));
    tight.take_pending_trims();
    let token = admission
        .request_grant(1_000_000, None, 1, 0)
        .expect("granted");
    let trims = tight.take_pending_trims();
    assert_eq!(trims.len(), 1, "memory is what held this window back");
    assert_eq!(trims[0].inference_id, "g/idle");
    drop(token);
}

/// A fit whose slope is not positive prices nothing, so the pre-fit rule has to
/// take over.
#[test]
fn a_degenerate_fit_falls_back_to_the_pre_fit_squeeze_rule() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    ledger.install_fit_for_test("g/hungry", GPU, fit_with_slope(0.0));

    let token = window(&s.asking);
    assert_eq!(
        ledger.take_pending_trims().len(),
        1,
        "a slope of zero is 'no slope', which is exactly the pre-fit case"
    );
    drop(token);
}

/// A CUDA pool can grow past its grant. Keep the overage in signed
/// headroom while the pool is reusable, then retire it on an idle trim.
#[test]
fn cap_fraction_counts_retained_pool_growth_before_the_next_grant() {
    let ledger = ledger(
        24_576,
        VramBudget {
            cap_fraction: Some(0.45),
            ..VramBudget::default()
        },
    );
    let handle = loaded(Some(1_214), Some(532));
    let active = register_item_worker(&ledger, "g/capped", 8, &handle).unwrap();
    let report = |reserved_mb| {
        // The driver sees 326 MiB outside the pool. The ledger uses the
        // measured base plus pool growth and the live tensors stay flat.
        handle.lock().unwrap().memory = Some(Timestamped::now(MemorySample {
            free_mb: Some(24_576 - 326 - reserved_mb),
            free_source: Some("nvml".to_owned()),
            reserved_mb: Some(reserved_mb),
            allocated_mb: Some(522),
            ..MemorySample::default()
        }));
    };
    report(532);
    ledger.ingest_all_for_test();
    // The 11,059 MiB share includes a 331 MiB reserve.
    let first = window(&active);
    assert_eq!(first.grant().mb, 9_514);
    assert_eq!(ledger.health()[0].charges_mb, 10_728);
    report(13_034);
    first.finish(WindowOutcome::Responded { oom: None });

    let gpu = &ledger.health()[0];
    assert_eq!((gpu.charges_mb, gpu.grants_mb), (13_716, 0));
    assert_eq!((gpu.limit_mb, gpu.headroom_mb), (10_728, 0));
    assert_eq!(
        ledger.overdraft_with_margin_locked(&ledger.lock(), GPU, DEFAULT_MARGIN),
        -2_988
    );

    // Dispatch asks for a release first. If declined, the next grant
    // can reuse 12,502 minus the overage, with no new charge.
    assert!(active.take_pressure_trim());
    active.note_trim_declined();
    assert!(!active.take_pressure_trim());
    let reuse = window(&active);
    assert_eq!(reuse.grant().mb, 9_514);
    let gpu = &ledger.health()[0];
    assert_eq!((gpu.grants_mb, gpu.footprints_mb), (9_514, 13_716));
    assert_eq!(gpu.charges_mb, gpu.footprints_mb);
    reuse.finish(WindowOutcome::Responded { oom: None });

    ledger.flag_idle_pool_releases();
    assert!(ledger.take_pending_trims().is_empty());
    age_past(&ledger, &active, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    let trims = ledger.take_pending_trims();
    assert_eq!(trims.len(), 1);
    assert_eq!(trims[0].worker, active.worker_id());
    report(532);
    active.note_trimmed(released(12_502));
    assert_eq!(ledger.headroom_mb(GPU), 9_514);
    let fresh = window(&active);
    assert_eq!(fresh.grant().mb, 9_514);
    let gpu = &ledger.health()[0];
    assert_eq!((gpu.footprints_mb, gpu.charges_mb), (1_214, 10_728));
}

/// A stopped replica gives its pool back on the sweep once the idle timeout
/// expires, with nobody squeezed and nobody asking, and not before.
#[test]
fn a_stopped_replica_releases_its_pool_after_the_idle_timeout() {
    let ledger = ledger(10_000, no_margin());
    let (_handle, resident) = resident(&ledger, "g/stopped", 1000);
    clean_window(&resident);

    ledger.flag_idle_pool_releases();
    assert!(
        ledger.take_pending_trims().is_empty(),
        "a window settled a moment ago is between windows, not stopped"
    );

    age_past(&ledger, &resident, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    let trims = ledger.take_pending_trims();
    assert_eq!(trims.len(), 1, "it has stopped and is holding 1000 MiB");
    assert_eq!(trims[0].inference_id, "g/stopped");
}

/// The idle release never touches a replica that is working: a grant
/// outstanding or a request queued is enough to keep the pool.
#[test]
fn a_working_replica_is_never_flagged_for_an_idle_release() {
    let ledger = ledger(10_000, no_margin());
    let (_handle, busy) = resident(&ledger, "g/busy", 1000);
    clean_window(&busy);
    age_past(&ledger, &busy, IDLE_POOL_RELEASE);

    // A window in flight: the clocks are old, the replica is not idle.
    let token = window(&busy);
    ledger.flag_idle_pool_releases();
    assert!(
        ledger.take_pending_trims().is_empty(),
        "a replica holding a grant is running, whatever its clock says"
    );
    token.finish(WindowOutcome::Responded { oom: None });

    // And a queue behind it, with no grant outstanding at this instant.
    age_past(&ledger, &busy, IDLE_POOL_RELEASE);
    busy.note_demand(3);
    ledger.flag_idle_pool_releases();
    assert!(
        ledger.take_pending_trims().is_empty(),
        "requests are queued for it; it is between windows"
    );
}

/// A pool under [`TRIM_SLACK_MB`] is not worth a `cudaMalloc` to get back,
/// and the debounce bounds how often a replica that stays stopped is asked.
#[test]
fn the_idle_release_respects_the_slack_floor_and_the_debounce() {
    let ledger = ledger(10_000, no_margin());
    let (_small, thin) = resident(&ledger, "g/thin", TRIM_SLACK_MB - 1);
    clean_window(&thin);
    age_past(&ledger, &thin, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    assert!(
        ledger.take_pending_trims().is_empty(),
        "below TRIM_SLACK_MB the re-grow costs more than the pool is worth"
    );

    let (fat, resident) = resident(&ledger, "g/fat", 1000);
    clean_window(&resident);
    age_past(&ledger, &resident, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    assert_eq!(ledger.take_pending_trims().len(), 1, "flagged once");
    // It answered, handing back 400 of the 1000 MiB.
    push_memory(&fat, 6400, 600);
    resident.note_trimmed(released(400));
    ledger.flag_idle_pool_releases();
    assert!(
        ledger.take_pending_trims().is_empty(),
        "the debounce holds: it is still stopped, and it just answered"
    );
    ledger.age_trim_clocks_for_test(resident.worker_id(), TRIM_DEBOUNCE);
    ledger.flag_idle_pool_releases();
    assert_eq!(
        ledger.take_pending_trims().len(),
        1,
        "the debounce is a delay, not a verdict"
    );
}

/// An idle neighbour holding 1000 MiB of pool, past [`IDLE_BEFORE_TRIM`],
/// beside a working replica, with `free_mb` free on the card.
fn retry_neighbours(free_mb: u64) -> (Arc<VramLedger>, TelemetryHandle, Admission, Admission) {
    let ledger = ledger(10_000, no_margin());
    let idle = loaded(Some(1000), Some(0));
    let neighbour = register_item_worker(&ledger, "g/idle", 4, &idle).unwrap();
    let working = loaded(Some(1000), Some(0));
    let worker = register_item_worker(&ledger, "g/working", 4, &working).unwrap();
    push_memory(&idle, free_mb, 1000);
    push_memory(&working, free_mb, 0);
    ledger.ingest_all_for_test();
    clean_window(&neighbour);
    age_past(&ledger, &neighbour, IDLE_BEFORE_TRIM);
    ledger.take_pending_trims();
    (ledger, working, worker, neighbour)
}

/// A window whose worker paid allocator retries on a card with nothing free
/// asks its idle neighbours for their pools at once, without waiting out
/// [`IDLE_POOL_RELEASE`].
#[test]
fn a_window_that_paid_allocator_retries_flags_its_idle_neighbours() {
    // Less free than the smallest pool worth reclaiming.
    let (ledger, working, worker, neighbour) = retry_neighbours(TRIM_SLACK_MB - 1);

    // A card this full squeezes the grant, which flags the neighbour too;
    // draining and re-arming isolates the settle path.
    let quiet = TRIM_DEBOUNCE + IDLE_BEFORE_TRIM + Duration::from_secs(1);
    let settle_with = |retries: u64| {
        record_retries(&working, retries);
        let token = window(&worker);
        ledger.take_pending_trims();
        ledger.age_trim_clocks_for_test(neighbour.worker_id(), quiet);
        token.finish(WindowOutcome::Responded { oom: None });
        ledger.take_pending_trims()
    };

    assert!(
        settle_with(0).is_empty(),
        "no retries: the allocator was never short"
    );
    let trims = settle_with(3);
    assert_eq!(trims.len(), 1, "the idle neighbour is asked at once");
    assert_eq!(trims[0].inference_id, "g/idle");
}

/// A retry on a card with room to spare is the allocator defragmenting, not
/// a neighbour holding the memory.
#[test]
fn allocator_retries_on_a_roomy_card_flag_nobody() {
    let (ledger, working, worker, _neighbour) = retry_neighbours(6000);
    record_retries(&working, 9);
    clean_window(&worker);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "6000 MiB free: nothing on this card is starved"
    );
}

/// The starvation trigger needs no exemption for the requester: the window
/// it just settled stamps `last_grant_settled_at`, so it is not idle.
#[test]
fn a_starved_requester_is_never_its_own_candidate() {
    let ledger = ledger(10_000, no_margin());
    let handle = loaded(Some(1000), Some(0));
    let working = register_item_worker(&ledger, "g/working", 4, &handle).unwrap();
    push_memory(&handle, TRIM_SLACK_MB - 1, 1000);
    ledger.ingest_all_for_test();
    ledger.take_pending_trims();

    record_retries(&handle, 3);
    let token = window(&working);
    ledger.take_pending_trims();
    age_past(&ledger, &working, TRIM_DEBOUNCE);
    token.finish(WindowOutcome::Responded { oom: None });
    assert!(
        ledger.take_pending_trims().is_empty(),
        "the replica that paid the retries holds the pool its next window \
         will use"
    );
}

/// The idle sweep spends at most [`MAX_IDLE_TRIMS_PER_SWEEP`] of the
/// [`MAX_PENDING_TRIMS`] queue and shares it between cards, so one card's
/// stopped residents cannot starve another card's squeeze.
#[test]
fn idle_flags_leave_the_shared_cap_for_another_cards_squeeze() {
    const A: &str = "GPU-aaaa";
    const B: &str = "GPU-bbbb";
    const RESIDENTS: usize = MAX_PENDING_TRIMS;
    let ledger = VramLedger::for_test(
        &[(A, "TEST 9000", 20_000), (B, "TEST 9000", 10_000)],
        no_margin(),
    );
    let handles: Vec<TelemetryHandle> = (0..RESIDENTS)
        .map(|_| loaded_on(A, Some(1), Some(0)))
        .collect();
    let residents: Vec<Admission> = handles
        .iter()
        .enumerate()
        .map(|(index, handle)| {
            register_item_worker(&ledger, &format!("a/idle{index}"), 4, handle).unwrap()
        })
        .collect();
    // Card B: full, a resident that just stopped and a neighbour about to
    // come up short.
    let on_b = loaded_on(B, Some(4000), Some(0));
    let resident_b = register_item_worker(&ledger, "b/idle", 4, &on_b).unwrap();
    let hungry = loaded_on(B, Some(4800), Some(0));
    let asking = register_item_worker(&ledger, "b/hungry", 4, &hungry).unwrap();
    for handle in &handles {
        push_memory(handle, 9000, 300);
    }
    push_memory(&on_b, 200, 1000);
    push_memory(&hungry, 200, 0);
    ledger.ingest_all_for_test();
    for resident in &residents {
        clean_window(resident);
        age_past(&ledger, resident, IDLE_POOL_RELEASE);
    }
    clean_window(&resident_b);
    age_past(&ledger, &resident_b, IDLE_BEFORE_TRIM);
    ledger.take_pending_trims();

    // The sweep flags card A's residents, then card B's squeeze arrives.
    ledger.flag_idle_pool_releases();
    let token = window(&asking);
    let trims = ledger.take_pending_trims();
    assert!(
        trims.len() <= MAX_IDLE_TRIMS_PER_SWEEP + 1,
        "the sweep spent its budget, not the whole queue: {}",
        trims.len()
    );
    assert!(
        trims.iter().any(|trim| trim.inference_id == "b/idle"),
        "card B's squeeze found a slot for the neighbour holding its pool"
    );
    drop(token);

    // With both cards holding stopped residents, the budget is split.
    age_past(&ledger, &resident_b, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    let trims = ledger.take_pending_trims();
    assert_eq!(
        trims
            .iter()
            .filter(|trim| trim.inference_id.starts_with("a/"))
            .count(),
        MAX_IDLE_TRIMS_PER_SWEEP.div_ceil(2),
        "card A took half the budget, not all of it"
    );
    assert!(trims.iter().any(|trim| trim.inference_id == "b/idle"));
}

/// An idle flag the dispatcher drops (`try_trim` returns without acting on a
/// busy replica) must not start the debounce, and is never re-queued.
#[test]
fn an_undelivered_idle_flag_does_not_burn_the_debounce_a_squeeze_needs() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    clean_window(&s.resident);
    ledger.take_pending_trims();

    age_past(&ledger, &s.resident, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    assert_eq!(ledger.take_pending_trims().len(), 1, "flagged as idle");
    // Dropped on the floor, as `try_trim` does with a busy replica.

    let token = window(&s.asking);
    let trims = ledger.take_pending_trims();
    assert_eq!(
        trims.len(),
        1,
        "the squeeze reaches the neighbour still holding its whole pool"
    );
    assert_eq!(trims[0].worker, s.resident.worker_id());
    drop(token);

    // A decline is an answer, and does start the debounce.
    s.resident.note_trim_declined();
    let token = window(&s.asking);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "it was asked and it said no; asking again now repeats the answer"
    );
    drop(token);
}

/// A flag still sitting in the queue is not raised a second time.
#[test]
fn a_flag_already_queued_is_not_queued_again() {
    let ledger = ledger(10_000, no_margin());
    let (_handle, resident) = resident(&ledger, "g/idle", 1000);
    clean_window(&resident);
    age_past(&ledger, &resident, IDLE_POOL_RELEASE);

    ledger.flag_idle_pool_releases();
    ledger.flag_idle_pool_releases();
    ledger.flag_idle_pool_releases();
    assert_eq!(
        ledger.take_pending_trims().len(),
        1,
        "three sweeps with nobody draining leave one request, not three"
    );
}

/// A release that handed nothing back stops the idle asking until the
/// replica settles a window: `empty_cache()` frees only wholly-unused
/// segments, so asking again returns nothing again.
#[test]
fn a_stopped_replica_whose_pool_returns_nothing_is_asked_once() {
    let ledger = ledger(10_000, no_margin());
    // `reserved == allocated`: `empty_cache` hands back nothing, while
    // `pool_growth_mb` reads 1000.
    let (handle, resident) = resident(&ledger, "g/pinned", 1000);
    clean_window(&resident);

    age_past(&ledger, &resident, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    assert_eq!(ledger.take_pending_trims().len(), 1, "asked once");
    // The worker replies ok with an unchanged pool.
    push_memory(&handle, 6000, 1000);
    resident.note_trimmed(released(0));

    for round in 0..3 {
        age_past(&ledger, &resident, IDLE_POOL_RELEASE);
        ledger.flag_idle_pool_releases();
        assert!(
            ledger.take_pending_trims().is_empty(),
            "round {round}: asked again although the last release returned \
             nothing"
        );
    }
    assert_eq!(
        ledger.health()[0].workers[0].pool_releases,
        Some(0),
        "measured, and none of it counted as a release"
    );

    // A settled window makes the ask worth making again.
    clean_window(&resident);
    age_past(&ledger, &resident, IDLE_POOL_RELEASE);
    ledger.flag_idle_pool_releases();
    assert_eq!(ledger.take_pending_trims().len(), 1, "asked after a window");
}

/// The latch is on the *idle* trigger alone: a neighbour that is actually
/// short still gets to ask.
#[test]
fn a_latched_resident_is_still_a_candidate_for_a_squeeze() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    clean_window(&s.resident);
    push_memory(&s.idle, 200, 1000);
    s.resident.note_trimmed(released(0));
    ledger.take_pending_trims();
    age_past(&ledger, &s.resident, TRIM_DEBOUNCE);

    let token = window(&s.asking);
    let trims = ledger.take_pending_trims();
    assert_eq!(trims.len(), 1, "the squeeze reaches it anyway");
    assert_eq!(trims[0].worker, s.resident.worker_id());
    drop(token);
}

/// `pool_releases` counts MiB handed back, not replies: `trim` answers `ok`
/// from a CPU-priced host and from a pool whose segments all hold live
/// tensors.
#[test]
fn a_release_that_handed_nothing_back_is_not_counted_as_one() {
    let ledger = ledger(10_000, no_margin());
    let (handle, resident) = resident(&ledger, "g/pinned", 1000);

    resident.note_trimmed(released(0));
    assert_eq!(
        ledger.health()[0].workers[0].pool_releases,
        Some(0),
        "the worker replied ok and handed back nothing"
    );
    assert_eq!(ledger.health()[0].workers[0].last_release_mb, Some(0));

    push_memory(&handle, 6600, 400);
    resident.note_trimmed(released(600));
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(
        worker.pool_releases,
        Some(1),
        "this one gave the card 600 MiB"
    );
    assert_eq!(worker.last_release_mb, Some(600));
    assert_eq!(worker.last_release_ms, Some(12.0));
}

/// The re-grow fields cover only the first batch after a release the
/// **host** asked for, not the worker's own reactive shrink, which
/// `pool_releases` never counted.
#[test]
fn a_reactive_shrinks_regrow_is_not_reported_as_a_trims() {
    let ledger = ledger(10_000, no_margin());
    let (handle, resident) = resident(&ledger, "g/self", 1000);
    let regrow_window = |regrow_mb: u64, after: &str, duration_ms: f64| {
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![BatchMeasurement {
                regrow_mb: Some(regrow_mb),
                regrow_after: Some(after.to_owned()),
                duration_ms: Some(duration_ms),
                ..measurement(4, 0, 900)
            }]);
        clean_window(&resident);
    };

    // Released inside `maybe_shrink`: the host was never asked.
    regrow_window(410, "shrink", 542.9);
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(worker.last_regrow_mb, None, "nobody asked for that pool");
    assert_eq!(
        worker.pool_releases, None,
        "nothing was ever asked of it, so nothing was measured"
    );

    // The batch after a trim, which is what the fields are for.
    regrow_window(866, "trim", 979.6);
    let worker = &ledger.health()[0].workers[0];
    assert_eq!(worker.last_regrow_mb, Some(866));
    assert_eq!(
        worker.last_regrow_batch_ms,
        Some(979.6),
        "that batch's whole wall time, which contains the cudaMallocs"
    );
}

/// Idleness is "has held no grant for a while", not "holds none at this instant".
#[test]
fn a_replica_between_windows_is_not_yet_idle_enough_to_trim() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);

    // The resident just finished a window: grantless, but not idle.
    clean_window(&s.resident);
    ledger.take_pending_trims();

    let token = window(&s.asking);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "a replica that settled a window a moment ago is between windows, \
         not finished with them"
    );
    drop(token);

    // Once the quiet period has passed, the same squeeze does flag it.
    age_past(&ledger, &s.resident, IDLE_BEFORE_TRIM);
    let token = window(&s.asking);
    let trims = ledger.take_pending_trims();
    assert_eq!(trims.len(), 1, "it has now genuinely stopped");
    assert_eq!(trims[0].inference_id, "g/idle");
    drop(token);
}

/// The debounce is a delay, not a verdict: a resident that goes on squeezing its
/// neighbours is asked again once [`TRIM_DEBOUNCE`] has passed.
#[test]
fn the_trim_debounce_expires_and_the_resident_is_asked_again() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);

    let token = window(&s.asking);
    assert_eq!(ledger.take_pending_trims().len(), 1, "flagged once");
    drop(token);
    s.resident.note_trimmed(released(0));
    let token = window(&s.asking);
    assert!(
        ledger.take_pending_trims().is_empty(),
        "and not again inside the debounce"
    );
    drop(token);

    age_past(&ledger, &s.resident, TRIM_DEBOUNCE);
    let token = window(&s.asking);
    assert_eq!(
        ledger.take_pending_trims().len(),
        1,
        "the squeeze is still on, so the resident is asked again"
    );
    drop(token);
}

/// The pending-trim queue is bounded.
#[test]
fn the_pending_trim_queue_is_capped_and_the_rest_are_flagged_next_time() {
    const RESIDENTS: usize = MAX_PENDING_TRIMS + 8;
    // Cheap residents: 1 MiB of base each, 300 MiB of pool slack.
    let footprints = (RESIDENTS as u64) * 301 + 1;
    let ledger = ledger(footprints + 159, no_margin());
    let handles: Vec<TelemetryHandle> = (0..RESIDENTS).map(|_| loaded(Some(1), Some(0))).collect();
    let _residents: Vec<Admission> = handles
        .iter()
        .enumerate()
        .map(|(index, handle)| {
            register_item_worker(&ledger, &format!("g/idle{index}"), 4, handle).unwrap()
        })
        .collect();
    let hungry = loaded(Some(1), Some(0));
    let asking = register_item_worker(&ledger, "g/hungry", 4, &hungry).unwrap();
    for handle in &handles {
        push_memory(handle, 159, 300);
    }
    push_memory(&hungry, 159, 0);
    ledger.ingest_all_for_test();
    assert_eq!(ledger.headroom_mb(GPU), 159, "the GPU is full");

    let token = window(&asking);
    let flagged = ledger.take_pending_trims();
    assert_eq!(
        flagged.len(),
        MAX_PENDING_TRIMS,
        "the queue is capped, not unbounded"
    );
    drop(token);
    // Each answered with nothing to give, which still starts its debounce.
    for trim in &flagged {
        let index: usize = trim.inference_id["g/idle".len()..].parse().unwrap();
        _residents[index].note_trimmed(released(0));
    }
    let token = window(&asking);
    assert_eq!(
        ledger.take_pending_trims().len(),
        RESIDENTS - MAX_PENDING_TRIMS,
        "the residents that did not fit are picked up next squeeze; the ones \
         that did are inside their debounce"
    );
    drop(token);
}

/// The trim's memory fold is freshness-guarded on **both** halves.
#[test]
fn a_stale_sample_never_re_charges_a_trimmed_pool() {
    let ledger = ledger(10_000, no_margin());
    let handle = loaded(Some(4000), Some(0));
    let admission = register_item_worker(&ledger, "g/idle", 4, &handle).unwrap();
    push_memory(&handle, 5000, 1000);
    let pre_trim = handle.lock().unwrap().memory.clone().expect("a sample");
    ledger.ingest_all_for_test();
    assert_eq!(ledger.health()[0].workers[0].footprint_mb, 5000);

    // A trim whose reply carried a fresh sample: the pool is gone.
    push_memory(&handle, 6000, 0);
    admission.note_trimmed(released(1000));
    assert_eq!(ledger.health()[0].workers[0].footprint_mb, 4000);

    // A second trim answered with no measurement: the freshest sample is
    // still the pre-trim one.
    handle.lock().unwrap().memory = Some(pre_trim);
    admission.note_trimmed(TrimReply::default());
    assert_eq!(
        ledger.health()[0].workers[0].footprint_mb,
        4000,
        "the older reading must not re-charge the released slack"
    );
    assert_eq!(ledger.health()[0].workers[0].reserved_mb, Some(0));
}

/// Under critical memory pressure a stopped replica gives its pool back once
/// it has been idle as long as the squeeze path requires, without the idle
/// timeout; at warning the timeout still applies.
#[test]
fn critical_memory_pressure_releases_a_stopped_pool_without_the_idle_timeout() {
    let ledger = ledger(10_000, no_margin());
    let (_handle, resident) = resident(&ledger, "g/stopped", 1000);
    clean_window(&resident);
    age_past(&ledger, &resident, IDLE_BEFORE_TRIM);
    use mps::MemoryPressure::{Normal, Paging, Warning};
    for pressure in [Normal, Warning, Paging] {
        ledger.set_memory_pressure_for_test(pressure);
        ledger.flag_idle_pool_releases();
        assert!(
            ledger.take_pending_trims().is_empty(),
            "{pressure:?}: stopped for less than the idle timeout"
        );
    }
    ledger.set_memory_pressure_for_test(mps::MemoryPressure::Critical);
    ledger.flag_idle_pool_releases();
    let trims = ledger.take_pending_trims();
    assert_eq!(trims.len(), 1, "it has stopped and is holding 1000 MiB");
    assert_eq!(trims[0].trigger, TRIM_TRIGGER_PRESSURE);
}

/// An idle replica holding pool on a discrete card resumes after another
/// program took the free memory while the reading went stale: the first
/// window's pressure check runs on a fresh probe, not the stale budget.
/// 16 000 MiB card; resident 1000 base + 6000 pool, 9000 free (stale);
/// the probe reads 0 free, so the pool must go back.
#[tokio::test]
async fn an_idle_resume_reprobes_a_stale_reading_before_the_pressure_check() {
    let ledger = ledger(16_000, user_margin(0.1));
    let handle = loaded(Some(1_000), Some(0));
    let admission = register_item_worker(&ledger, "g/a", 64, &handle).unwrap();
    push_memory(&handle, 9_000, 6_000);
    ledger.ingest_all_for_test();
    ledger.install_probe_stub(Some(vec![GpuMemory {
        uuid: GPU.to_owned(),
        total_mb: 16_000,
        free_mb: 0,
        gtt: None,
    }]));
    let age = |ledger: &VramLedger| {
        let mut state = ledger.lock();
        let sample = state.gpus.get_mut(GPU).unwrap().free.as_mut().unwrap();
        // The Windows reproduction resumed after 9 s, inside the ordinary
        // 10 s probe interval but already eligible for idle trims.
        sample.at = Instant::now() - Duration::from_secs(9);
    };

    // A fresh reading is not re-probed.
    admission.refresh_before_idle_resume().await;
    assert_eq!(ledger.probe_calls(), 0);
    age(&ledger);
    assert!(!admission.take_pressure_trim(), "the stale budget hides it");

    // A window out means a hot replica: no probe.
    let token = window(&admission);
    admission.refresh_before_idle_resume().await;
    assert_eq!(ledger.probe_calls(), 0);
    token.finish(WindowOutcome::Responded { oom: None });
    // The window's end refreshed the reading; it then idles past the clock.
    age(&ledger);

    admission.refresh_before_idle_resume().await;
    assert_eq!(ledger.probe_calls(), 1);
    assert!(admission.take_pressure_trim());
    admission.note_trim_declined();
    // Fresh now, and the debounce still holds.
    admission.refresh_before_idle_resume().await;
    assert_eq!(ledger.probe_calls(), 1);
    assert!(!admission.take_pressure_trim());

    // A failed probe backs off instead of retrying every window.
    age(&ledger);
    ledger.install_probe_stub(None);
    admission.refresh_before_idle_resume().await;
    admission.refresh_before_idle_resume().await;
    assert_eq!(ledger.probe_calls(), 1);
}

#[tokio::test]
async fn a_first_unpriced_grant_waits_for_a_stale_private_reading() {
    let ledger = ledger(16_000, VramBudget::default());
    let handle = loaded(Some(1000), Some(0));
    let admission = register_item_worker(&ledger, "g/a", 8, &handle).unwrap();
    push_memory(&handle, 15_000, 0);
    ledger.ingest_all_for_test();
    ledger
        .lock()
        .gpus
        .get_mut(GPU)
        .unwrap()
        .free
        .as_mut()
        .unwrap()
        .at = Instant::now() - EXTERNAL_SAMPLE_MAX_AGE - Duration::from_secs(1);
    ledger.install_probe_stub(Some(vec![GpuMemory {
        uuid: GPU.to_owned(),
        total_mb: 16_000,
        free_mb: 3000,
        gtt: None,
    }]));
    admission.refresh_before_idle_resume().await;
    let token = window(&admission);
    assert_eq!(ledger.probe_calls(), 1);
    let device = &ledger.health()[0];
    assert_eq!(device.external_mb, 12_000);
    assert_eq!(token.grant().mb, 3000 - device.reserve_mb);
}

/// Three consecutive failures caused by another worker's reclaimable
/// pool are not a permanent property of the model on this GPU.
#[test]
fn a_busy_holder_trims_at_the_next_boundary_before_a_neighbour_is_refused() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    ledger.install_fit_for_test("g/hungry", GPU, fit_with_slope(300.0));
    ledger.install_fit_for_test("g/idle", GPU, fit_with_slope(10.0));
    let held = s.resident.request_grant(4, None, 1, 5).unwrap();
    let oom = WindowOutcome::Responded {
        oom: Some(ErrorFrameOom::Marker),
    };
    for _ in 0..OOM_WINDOWS_AT_FLOOR {
        let token = s.asking.request_grant(1, None, 1, 0).unwrap();
        assert_eq!(token.grant().mb, 200);
        assert!(token.grant().squeezed);
        assert!(token.finish(oom).is_none());
    }
    assert!(
        ledger.take_pending_trims().is_empty(),
        "idle messages would be dropped"
    );
    assert!(!ledger.was_condemned("g/hungry", GPU));
    assert_eq!(s.resident.take_boundary_trim(), None);
    drop(held);
    assert_eq!(s.resident.take_boundary_trim(), Some(TRIM_TRIGGER_SQUEEZED));
    assert_eq!(s.resident.take_boundary_trim(), None);
    push_memory(&s.idle, 1200, 0);
    s.resident.note_trimmed(released(1000));
    let token = s.asking.request_grant(1, None, 1, 0).unwrap();
    assert_eq!(token.grant().mb, 375);
    assert!(!token.grant().squeezed);
    token.finish(WindowOutcome::Responded { oom: None });
    assert!(!ledger.was_condemned("g/hungry", GPU));
}

/// If the neighbour cannot release its pool, the caller still gets a
/// bounded answer. That verdict expires even without a bigger GPU.
#[tokio::test]
async fn a_neighbours_persistent_claim_can_only_cause_a_temporary_refusal() {
    let ledger = ledger(10_000, no_margin());
    let s = squeeze(&ledger);
    ledger.install_fit_for_test("g/hungry", GPU, fit_with_slope(300.0));
    let mut verdict = None;
    for _ in 0..2 * OOM_WINDOWS_AT_FLOOR {
        let token = s.asking.request_grant(1, None, 1, 0).unwrap();
        verdict = token.finish(WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::Marker),
        });
        if verdict.is_some() {
            break;
        }
    }
    let verdict = verdict.expect("bounded retries");
    assert_eq!(verdict.windows, 2 * OOM_WINDOWS_AT_FLOOR);
    assert_eq!(verdict.refusal_duration, Some(DEATH_VERDICT_LAPSE));
    assert_eq!(verdict.needs_mb, 0);
    drop(s);
    let load = || ledger.reserve_load("g/hungry", item_cost(4), GPU, None);
    let refusal = load().await.err().expect("temporarily refused");
    assert_eq!(refusal.failures, verdict.windows);
    assert!(refusal.to_string().contains("failed 6 times in a row"));
    ledger.age_death_verdicts_for_test(DEATH_VERDICT_LAPSE + Duration::from_secs(1));
    assert!(load().await.is_ok());
    assert!(!ledger.was_condemned("g/hungry", GPU));
}
