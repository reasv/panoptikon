//! Load reservations, and the refusal of loads that cannot fit.
use super::*;

/// A stored profile row with this base.
fn profiled(base_mb: u64) -> Arc<FakeProfiles> {
    Arc::new(FakeProfiles {
        base: Some(base_mb),
        ..FakeProfiles::default()
    })
}

/// The next probe of `uuid` reads `free_mb` of `total_mb` free.
fn stub_free(ledger: &VramLedger, uuid: &str, total_mb: u64, free_mb: u64) {
    ledger.install_probe_stub(Some(vec![GpuMemory {
        uuid: uuid.to_owned(),
        total_mb,
        free_mb,
        gtt: None,
    }]));
}

/// A replica of `id` with `base_mb` loaded and no pool, whose reading of
/// [`GPU`] has `free_mb` free, ingested.
fn resident(
    ledger: &Arc<VramLedger>,
    id: &str,
    base_mb: u64,
    free_mb: u64,
) -> (TelemetryHandle, Admission) {
    let handle = loaded(Some(base_mb), Some(0));
    let admission = register_item_worker(ledger, id, 4, &handle).expect("registers");
    push_memory(&handle, free_mb, 0);
    ledger.ingest_all_for_test();
    (handle, admission)
}

/// [`OOM_WINDOWS_AT_FLOOR`] windows of `units`, each checked by `check` and
/// each ending in an out-of-memory; the last one's verdict.
fn oom_at_floor(
    admission: &Admission,
    units: u64,
    check: impl Fn(&GrantToken),
) -> Option<UnrunnableReplica> {
    let mut verdict = None;
    for _ in 0..OOM_WINDOWS_AT_FLOOR {
        let token = admission.request_grant(units, None, 1, 0).expect("granted");
        check(&token);
        verdict = token.finish(WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::Prose),
        });
    }
    verdict
}

/// A manager can hold the remaining per-replica guards during the whole
/// admission loop. Replacing one estimate must not touch the others.
#[tokio::test]
async fn registration_replaces_just_its_own_load_claim_on_both_devices() {
    let ledger = VramLedger::for_test(
        &[(GPU, "TEST", 16_000), (cpu::DEVICE_KEY, "CPU", CPU_RAM_MB)],
        no_margin(),
    );
    ledger.record_free_for_test(cpu::DEVICE_KEY, 48_000);
    let mut first = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .unwrap();
    let second = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .unwrap();
    let counts = || {
        let state = ledger.lock();
        [GPU, cpu::DEVICE_KEY].map(|key| state.gpus[key].load_reservations.len())
    };
    assert_eq!(counts(), [2, 2]);
    let handle = loaded(Some(1234), Some(0));
    handle
        .lock()
        .unwrap()
        .load
        .as_mut()
        .unwrap()
        .value
        .rss_at_load_mb = Some(2500);
    let _admission = ledger
        .register_loaded_worker("g/a", item_cost(4), &handle, Some(GPU), Some(&mut first))
        .unwrap();
    assert_eq!(counts(), [1, 1]);
    assert_eq!(
        ledger.headroom_mb(GPU),
        16_000 - CONSERVATIVE_BASE_MB - 1234
    );
    drop(first);
    assert_eq!(counts(), [1, 1]);
    drop(second);
    assert_eq!(counts(), [0, 0]);
    assert_eq!(ledger.headroom_mb(GPU), 16_000 - 1234);
}

/// A load reservation is charged from load-start and released on drop, at
/// the base this run measured for the same (model, GPU) once there is one.
#[tokio::test]
async fn load_reservations_charge_and_release() {
    let ledger = ledger(10_000, no_margin());
    assert_eq!(ledger.headroom_mb(GPU), 10_000);
    let reservation = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .expect("known GPU");
    assert_eq!(
        ledger.headroom_mb(GPU),
        10_000 - CONSERVATIVE_BASE_MB,
        "an unmeasured first load reserves the conservative constant"
    );
    assert_eq!(
        ledger.health()[0].load_reservations_mb,
        CONSERVATIVE_BASE_MB
    );
    drop(reservation);
    assert_eq!(ledger.headroom_mb(GPU), 10_000, "released on drop");

    // A measured load teaches the ledger the real base for next time.
    let handle = loaded(Some(1234), Some(0));
    let _admission = register_item_worker(&ledger, "g/a", 4, &handle);
    let reservation = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .unwrap();
    assert_eq!(
        ledger.headroom_mb(GPU),
        10_000 - 1234 - 1234,
        "remembered base beats the conservative constant"
    );
    drop(reservation);
    // An unknown GPU has nothing to charge against.
    assert!(
        ledger
            .reserve_load_for_test("g/a", item_cost(4), "GPU-nope", None)
            .await
            .is_none()
    );
}

/// A discrete GPU attempts a load larger than its free room, on a stored or a
/// measured base: the claim is clamped, the neighbour still gets its windows,
/// and a failed load leaves nothing behind.
#[tokio::test]
async fn a_discrete_gpu_attempts_a_load_larger_than_its_room() {
    let profiles = profiled(31_752);
    let ledger = ledger_with(32_607, no_margin(), &profiles);
    let big = loaded(Some(31_595), Some(0));
    drop(register_item_worker(&ledger, "g/measured", 4, &big).expect("registers"));
    let (_handle, neighbour) = resident(&ledger, "g/small", 1_000, 32_607 - 6_000 - 1_000);
    for id in ["g/profiled", "g/measured"] {
        let (reservation, exceeds_headroom) = ledger
            .reserve_load_signalling_for_test(id, item_cost(4), GPU, None)
            .await
            .expect("a known GPU charges the load");
        assert!(exceeds_headroom);
        assert_eq!(ledger.health()[0].load_reservations_mb, 25_607, "{id}");
        assert_eq!(ledger.headroom_mb(GPU), 0);
        let window = neighbour.request_grant(u64::MAX, None, 1, 0);
        assert!(window.expect("granted").grant().unit_budget >= 1);
        drop(reservation);
        assert_eq!(ledger.headroom_mb(GPU), 25_607, "released");
    }
}

/// The M3 Max knows its profile key before the first worker starts.
/// Beside a busy desktop the load books what is left; macOS pages the rest.
#[tokio::test]
async fn a_mac_books_the_stored_base_within_live_ram_before_the_first_load() {
    use crate::inferio::registry::{Registry, RegistryConfig};
    let root = tempfile::tempdir().unwrap();
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../python/inferio/config");
    let profiles = CalibrationStore::new(
        StorePaths {
            shipped_dirs: vec![dir.join("calibration")],
            local_path: root.path().join("local.toml"),
        },
        StoreEnv {
            platform: "macos".into(),
            backend: "mps".into(),
            generator: "test".into(),
        },
    );
    let registry = Registry::load(&RegistryConfig {
        config_dirs: vec![dir],
    })
    .unwrap();
    let ledger = VramLedger::new(
        &GpuInventory::known_mps(MAC_RAM_MB),
        no_margin().into(),
        Some(profiles),
    );
    let model = "clip/qwen3-vl-embedding-8b";
    let cost = CostDimension::resolve(&registry, model);
    let reserve = || ledger.reserve_load(model, cost, MPS_GPU, None);
    let reading = |free_mb| {
        vec![GpuMemory {
            uuid: MPS_GPU.to_owned(),
            total_mb: MAC_RAM_MB,
            free_mb,
            gtt: None,
        }]
    };
    ledger.install_probe_stub(Some(reading(32_768)));
    let booked = || -> u64 {
        let state = ledger.lock();
        state.gpus[MPS_GPU].load_reservations.values().sum()
    };
    let busy = reserve().await.unwrap().unwrap();
    assert_eq!(booked(), 32_768 - cpu::ram_reserve_mb(MAC_RAM_MB));
    drop(busy);

    // A concurrent load must see the pending reservation even before the
    // first worker reports memory.
    ledger.install_probe_stub(Some(reading(60_000)));
    ledger.lock().gpus.get_mut(MPS_GPU).unwrap().free = None;
    let first = reserve().await.unwrap().unwrap();
    assert_eq!(booked(), 32_110);
    let second = reserve().await.unwrap().unwrap();
    assert_eq!(booked(), 60_000 - cpu::ram_reserve_mb(MAC_RAM_MB));
    drop((first, second));
}

/// A base the ledger only *guesses* refuses nothing: refusing on the
/// conservative constant would stop a first load on every small machine.
#[tokio::test]
async fn an_unmeasured_load_is_never_refused_for_size() {
    let ledger = VramLedger::for_test(
        &[(cpu::DEVICE_KEY, "CPU", CONSERVATIVE_BASE_MB / 2)],
        no_margin(),
    );
    let reservation = ledger
        .reserve_load("g/a", item_cost(4), cpu::DEVICE_KEY, None)
        .await
        .expect("not refused on a guess");
    assert!(
        reservation.is_some(),
        "it is still charged, clamped to the headroom"
    );
}

/// A profile row from a bigger machine must not refuse a model that loaded
/// and ran here.
#[tokio::test]
async fn this_runs_measurement_outranks_a_profile_row_for_the_refusal() {
    let ledger = VramLedger::for_test_with(
        &[(cpu::DEVICE_KEY, "CPU", CPU_RAM_MB)],
        no_margin(),
        Some(profiled(2 * CPU_RAM_MB)),
    );
    let load = || ledger.reserve_load("g/a", item_cost(4), cpu::DEVICE_KEY, None);
    assert!(load().await.is_err(), "refused on the profile alone");
    let handle = loaded_on_cpu(Some(CPU_RAM_MB));
    drop(ledger.register_worker("g/a", item_cost(4), &handle, Some(cpu::DEVICE_KEY)));
    assert!(load().await.is_ok());
}

/// A Mac refuses only a model larger than the machine, not one that other
/// apps leave too little room for now.
#[tokio::test]
async fn a_mac_refuses_only_a_model_larger_than_the_machine() {
    async fn after_the_ram_went(base_mb: u64) -> Result<Option<LoadReservation>, OversizedLoad> {
        let ledger = mps_ledger();
        let handle = loaded_mps(Some(MAC_RAM_MB / 10 * 9));
        handle
            .lock()
            .unwrap()
            .load
            .as_mut()
            .expect("a load report")
            .value
            .base_mb = Some(base_mb);
        let admission = register_item_worker(&ledger, "clip/big", 4, &handle).expect("registers");
        drop(admission);
        // Something else took the machine's RAM while the model was unloaded.
        stub_free(&ledger, MPS_GPU, MAC_RAM_MB, 30_000);
        ledger
            .reserve_load("clip/big", item_cost(4), MPS_GPU, None)
            .await
    }
    assert!(after_the_ram_went(40_000).await.is_ok());
    let Err(refusal) = after_the_ram_went(MAC_RAM_MB + 10_000).await else {
        panic!("a model larger than the machine is refused whatever is free");
    };
    assert_eq!(refusal.needs_mb, MAC_RAM_MB + 10_000);
    assert_eq!(
        refusal.room_mb,
        MAC_RAM_MB / 10 * 9,
        "the device's capacity, with no volatile external in it"
    );
}

/// A replica without memory for one item is reloaded after two seconds,
/// whatever the card has free: another program may have caused it. Each
/// further pause is twice as long, until five minutes pass without one.
#[tokio::test]
async fn a_replica_without_memory_for_one_item_is_refused_longer_each_time() {
    let ledger = ledger(10_000, no_margin());
    let load = || ledger.reserve_load("g/big", item_cost(4), GPU, None);
    for (clean_first, pause) in [(false, 2), (false, 4), (true, 8), (false, 2)] {
        let pause = Duration::from_secs(pause);
        let (_handle, admission) = resident(&ledger, "g/big", 9_900, 0);
        if clean_first {
            let token = admission.request_grant(1, None, 1, 0).expect("granted");
            assert!(
                token
                    .finish(WindowOutcome::Responded { oom: None })
                    .is_none()
            );
        }
        let verdict = oom_at_floor(&admission, u64::MAX, |_| {}).expect("condemned");
        assert_eq!(verdict.refusal_duration, pause);
        drop(admission);
        stub_free(&ledger, GPU, 10_000, 10_000);
        let refusal = load().await.err().expect("temporarily refused");
        assert_eq!(refusal.failures, OOM_WINDOWS_AT_FLOOR);
        ledger.age_death_verdicts_for_test(pause);
        assert!(load().await.is_ok());
        if clean_first {
            ledger.age_death_verdicts_for_test(DEATH_VERDICT_LAPSE);
        }
    }
    // It does not shorten a longer refusal that is still running.
    let (_handle, admission) = resident(&ledger, "g/big", 9_900, 0);
    ledger.condemn_for_test("g/big", GPU);
    let verdict = oom_at_floor(&admission, u64::MAX, |_| {}).expect("condemned");
    assert!(verdict.refusal_duration > DEATH_VERDICT_LAPSE / 2);
}

/// Pre-fit, one item is priced at a lower bound, not at the whole base: a
/// replica with 30 GB of room is not at the floor however large the weights.
#[test]
fn a_pre_fit_one_item_oom_with_room_under_the_base_condemns_nothing() {
    let ledger = ledger(100_000, no_margin());
    let (_handle, admission) = resident(&ledger, "g/big", 60_000, 30_000);
    for _ in 0..(4 * OOM_WINDOWS_AT_FLOOR) {
        let token = admission.request_grant(1, None, 1, 0).expect("granted");
        assert_eq!(token.grant().unit_budget, 1, "one item in hand");
        assert!(
            token.grant().mb > 20_000,
            "tens of GB of room, not a squeeze to nothing"
        );
        assert!(
            token
                .finish(WindowOutcome::Responded {
                    oom: Some(ErrorFrameOom::Prose),
                })
                .is_none(),
            "an out-of-memory with room in hand is the backstop's business"
        );
    }
}

/// A clean window clears a condemnation.
#[tokio::test]
async fn a_clean_window_clears_a_condemnation() {
    let ledger = ledger(10_000, no_margin());
    let (handle, admission) = resident(&ledger, "g/big", 9_900, 0);
    oom_at_floor(&admission, u64::MAX, |_| {}).expect("condemned");
    assert!(ledger.was_condemned("g/big", GPU));
    assert!(
        !ledger.was_condemned("g/big", "GPU-elsewhere"),
        "keyed per GPU"
    );
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert!(
        token
            .finish(WindowOutcome::Responded { oom: None })
            .is_none()
    );
    assert!(!ledger.was_condemned("g/big", GPU), "a window ran here");
    drop(admission);
    push_memory(&handle, 10_000, 0);
    ledger.ingest_all_for_test();
    assert!(
        ledger
            .reserve_load("g/big", item_cost(4), GPU, None)
            .await
            .is_ok(),
        "and the reload is no longer refused"
    );
}

/// The calibration store supplies the expected base of a first-ever load,
/// which has no dtype or torch build yet, so the store answers with its
/// most conservative figure.
#[tokio::test]
async fn profile_lookup_supplies_the_expected_base() {
    let profiles = profiled(777);
    let ledger = ledger_with(10_000, no_margin(), &profiles);
    let _reservation = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .unwrap();
    assert_eq!(ledger.headroom_mb(GPU), 10_000 - 777);
    let queries = profiles.queries.lock().unwrap();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].0, "g/a");
    assert_eq!(queries[0].1, 1, "the model's epoch is part of the key");
    assert_eq!(
        queries[0].2, ARCH,
        "the GPU's architecture, not its SKU name and not its UUID"
    );
    assert_eq!(
        queries[0].3, None,
        "no torch build before the load response"
    );
    assert_eq!(
        queries[0].4, None,
        "and no negotiated dtype on a first load"
    );
}

/// Two sources describe the same quantity — this run's measured base and the stored
/// profile's — so the reservation takes the larger.
#[tokio::test]
async fn the_load_reservation_takes_the_more_conservative_base() {
    let profiles = profiled(5000);
    let ledger = ledger_with(20_000, no_margin(), &profiles);
    let handle = loaded(Some(1234), Some(0));
    let _admission = register_item_worker(&ledger, "g/a", 4, &handle);
    let reservation = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .unwrap();
    assert_eq!(
        ledger.health()[0].load_reservations_mb,
        5000,
        "the profile's larger base wins over this run's measurement"
    );
    drop(reservation);

    let profiles = profiled(100);
    let ledger = ledger_with(20_000, no_margin(), &profiles);
    let handle = loaded(Some(1234), Some(0));
    let _admission = register_item_worker(&ledger, "g/a", 4, &handle);
    let _reservation = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .unwrap();
    assert_eq!(
        ledger.health()[0].load_reservations_mb,
        1234,
        "and this run's measurement wins over a smaller stored one"
    );
}

/// A `none`-class load reserves nothing, so it cannot squeeze the windows running
/// concurrently with it.
#[tokio::test]
async fn a_none_class_load_reserves_nothing() {
    let ledger = ledger(10_000, no_margin());
    let none_class = CostDimension {
        unit: CostUnit::None,
        aggregation: None,
        epoch: 1,
        seed_units: None,
        opening_units: None,
        degraded: false,
        canvas_pixels: None,
        max_tokens: None,
    };
    // A neighbour is resident and hungry while the none-class model loads.
    let (_handle, neighbour) = resident(&ledger, "g/a", 1000, 9000);
    let undisturbed = neighbour.request_grant(u64::MAX, None, 1, 0).unwrap();
    let baseline = undisturbed.grant().mb;
    drop(undisturbed);

    assert!(
        ledger
            .reserve_load_for_test("g/api", none_class, GPU, None)
            .await
            .is_none(),
        "the none class is never reserved for"
    );
    assert_eq!(ledger.health()[0].load_reservations_mb, 0);
    let during = neighbour.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(
        during.grant().mb,
        baseline,
        "the neighbour's window is untouched by the concurrent load"
    );
    drop(during);
    // A scaling model on the same GPU still reserves, which is what makes
    // the assertion above about the class rather than about the GPU.
    let charged = ledger
        .reserve_load_for_test("g/b", item_cost(4), GPU, None)
        .await
        .expect("charged");
    assert_eq!(
        ledger.health()[0].load_reservations_mb,
        CONSERVATIVE_BASE_MB
    );
    let squeezed = neighbour.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert!(
        squeezed.grant().mb < baseline,
        "a scaling load does squeeze: {} vs {baseline}",
        squeezed.grant().mb
    );
    drop(squeezed);
    drop(charged);
}

/// A model whose load reported no device footprint (a remote API, a
/// CPU-fallback impl) needs no reservation on reload.
#[tokio::test]
async fn a_footprintless_model_reserves_nothing_on_reload() {
    let ledger = ledger(10_000, no_margin());
    // First load: nothing is known, so the conservative constant is held.
    let first = ledger
        .reserve_load_for_test("g/a", item_cost(4), GPU, None)
        .await
        .expect("charged");
    assert_eq!(
        ledger.health()[0].load_reservations_mb,
        CONSERVATIVE_BASE_MB
    );
    drop(first);
    // The load lands and reports no base at all.
    let handle = loaded(None, Some(0));
    let _admission = register_item_worker(&ledger, "g/a", 4, &handle).expect("registers");
    assert!(
        ledger
            .reserve_load_for_test("g/a", item_cost(4), GPU, None)
            .await
            .is_none(),
        "a model with no footprint is not reserved for again"
    );
    assert_eq!(ledger.health()[0].load_reservations_mb, 0);
    // A different model on the same GPU is unaffected.
    let other = ledger
        .reserve_load_for_test("g/b", item_cost(4), GPU, None)
        .await
        .expect("charged");
    assert_eq!(
        ledger.health()[0].load_reservations_mb,
        CONSERVATIVE_BASE_MB
    );
    drop(other);
}
