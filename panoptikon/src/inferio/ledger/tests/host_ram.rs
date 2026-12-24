//! A GPU replica's host RAM, booked on the CPU device beside its GPU memory.
use super::*;
use crate::inferio::gpu::GpuInventory;
use crate::inferio::ledger::health::LedgerWorkerHealth;

/// The resident set of every GPU replica here at load, and the host RAM
/// each unit of its batches costs above it.
const RSS_AT_LOAD_MB: u64 = 2_000;
const RAM_PER_UNIT_MB: u64 = 10;

/// The CPU device's reserve on a [`CPU_RAM_MB`] host: a tenth of its RAM.
const RESERVE_MB: u64 = CPU_RAM_MB / 10;

/// A CPU free reading that leaves `mb` MiB to book beyond the reserve.
fn cpu_free_to_book(ledger: &VramLedger, mb: u64) {
    ledger.record_free_for_test(cpu::DEVICE_KEY, mb + RESERVE_MB);
}

/// Throughput that keeps rising with batch size, so the ramp never holds.
const RISING: [(u64, f64); 2] = [(1, 100.0), (1 << 20, 2_100.0)];

/// CUDA cards beside the CPU device, as `VramLedger::new` builds a GPU host.
/// With no margin, a CPU free reading of `n` MiB leaves `n − RESERVE_MB` to
/// book while every resident set is at its load baseline. The host is not
/// probed: free readings are the test's own, or a probe stub's.
fn host(cards: &[&str], profiles: Option<Arc<FakeProfiles>>) -> Arc<VramLedger> {
    host_with_ram(cards, profiles, CPU_RAM_MB)
}

fn host_with_ram(
    cards: &[&str],
    profiles: Option<Arc<FakeProfiles>>,
    ram_mb: u64,
) -> Arc<VramLedger> {
    host_with_cards(cards, 200_000, profiles, ram_mb)
}

/// [`host`] with cards of `card_mb` and `ram_mb` of host RAM.
fn host_with_cards(
    cards: &[&str],
    card_mb: u64,
    profiles: Option<Arc<impl CalibrationProfiles + 'static>>,
    ram_mb: u64,
) -> Arc<VramLedger> {
    let inventory = GpuInventory::known(
        cards
            .iter()
            .enumerate()
            .map(|(index, uuid)| nvidia(index as u32, uuid, "TEST 9000", card_mb))
            .collect(),
    )
    .with_cpu(ram_mb, crate::inferio::cpu::MemRoots::default());
    let mut ledger = VramLedger::new(
        &inventory,
        no_margin().into(),
        profiles.map(|profiles| profiles as Arc<dyn CalibrationProfiles>),
    );
    Arc::get_mut(&mut ledger)
        .expect("not shared yet")
        .probe_external = false;
    ledger
}

/// `handle`'s load report with the worker's resident set at load.
fn with_rss(handle: TelemetryHandle) -> TelemetryHandle {
    handle
        .lock()
        .unwrap()
        .load
        .as_mut()
        .expect("a load report")
        .value
        .rss_at_load_mb = Some(RSS_AT_LOAD_MB);
    handle
}

/// A GPU replica just loaded: its first window is a single-item window.
fn cold_gpu_replica(
    ledger: &Arc<VramLedger>,
    model: &str,
    gpu: &str,
    cost: CostDimension,
) -> (TelemetryHandle, Admission) {
    let handle = with_rss(loaded_on(gpu, Some(1000), Some(0)));
    let admission = ledger
        .register_worker(model, cost, &handle, Some(gpu))
        .expect("admitted on its card");
    push_memory(&handle, 190_000, 1000);
    (handle, admission)
}

/// A GPU replica whose first two windows measured [`RAM_PER_UNIT_MB`] per
/// unit ([`measure_ram_cost`]).
fn gpu_replica(
    ledger: &Arc<VramLedger>,
    model: &str,
    gpu: &str,
    seed: u32,
) -> (TelemetryHandle, Admission) {
    let (handle, admission) = cold_gpu_replica(ledger, model, gpu, item_cost(seed));
    measure_ram_cost(&handle, &admission, 0, RAM_PER_UNIT_MB);
    forget_gpu_side(ledger, model, gpu);
    (handle, admission)
}

/// Drops what a replica's windows so far taught the GPU side (fit, anchor,
/// throughput ring, ramp), so a test of host RAM starts its ramp at the seed.
fn forget_gpu_side(ledger: &Arc<VramLedger>, model: &str, gpu: &str) {
    let mut state = ledger.lock();
    let ram = state
        .calibration
        .remove(&(model.to_owned(), gpu.to_owned()))
        .expect("measured");
    state.calibration.insert(
        (model.to_owned(), gpu.to_owned()),
        ModelCalibration {
            seeded: ram.seeded,
            ram_samples: ram.ram_samples,
            ram_cost: ram.ram_cost,
            ram_startup_mb: ram.ram_startup_mb,
            ram_first_units: ram.ram_first_units,
            ..ModelCalibration::default()
        },
    );
    for entry in state.workers.values_mut() {
        if entry.inference_id == model && entry.gpu == gpu {
            entry.clean_windows = 0;
            entry.settled_windows = 0;
            entry.ran_batches = 0;
        }
    }
}

/// A cold replica's item-capped windows, one item, then two, then four (as
/// the seed allows), each batch peaking `fixed_mb + per_unit_mb` per unit
/// over load and keeping nothing. The first batch is start-up; two sizes
/// after it measure the cost exactly.
fn measure_ram_cost(
    handle: &TelemetryHandle,
    admission: &Admission,
    fixed_mb: u64,
    per_unit_mb: u64,
) {
    single_item_window(handle, admission, 1, fixed_mb + per_unit_mb);
    while item_bound(admission) != usize::MAX {
        let items = item_bound(admission) as u64;
        let token = admission.request_grant(items, None, 1, 0).expect("granted");
        assert_eq!(token.grant().user_cap_items, Some(items as u32));
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            items,
            RSS_AT_LOAD_MB + fixed_mb + items * per_unit_mb,
            RSS_AT_LOAD_MB,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
}

/// The items per batch the replica is capped at; `usize::MAX` if uncapped.
fn item_bound(admission: &Admission) -> usize {
    admission.item_cap().map_or(usize::MAX, |cap| cap as usize)
}

/// A single-item window of `units`: one batch of one item that grows the
/// resident set by `growth_mb` and hands it back after. Returns the grant.
fn single_item_window(
    handle: &TelemetryHandle,
    admission: &Admission,
    units: u64,
    growth_mb: u64,
) -> Grant {
    assert_eq!(admission.window_item_bound(), 1, "one item in the window");
    let token = admission
        .request_grant_byte_bound(
            WindowUnits {
                total: units,
                largest: units,
                next: 0,
            },
            None,
            1,
            0,
            false,
        )
        .expect("granted");
    let grant = *token.grant();
    assert_eq!(grant.user_cap_items, Some(1), "one item per batch");
    handle.lock().unwrap().record_measurements(vec![ram_batch(
        units,
        RSS_AT_LOAD_MB + growth_mb,
        RSS_AT_LOAD_MB,
    )]);
    token.finish(WindowOutcome::Responded { oom: None });
    grant
}

/// [`ramp_window`] at [`RISING`] from a worker that reports its host RAM:
/// every batch peaks [`RAM_PER_UNIT_MB`] per unit over [`RSS_AT_LOAD_MB`]
/// and hands it back after. Every size memory did not cut earns the next
/// ([`Admission::earn_next_size`]). Returns the grant.
fn ram_window(handle: &TelemetryHandle, admission: &Admission) -> Grant {
    ram_window_costing(handle, admission, 0, RAM_PER_UNIT_MB)
}

/// [`ram_window`] with batches that peak `fixed_mb + per_unit_mb` per unit.
fn ram_window_costing(
    handle: &TelemetryHandle,
    admission: &Admission,
    fixed_mb: u64,
    per_unit_mb: u64,
) -> Grant {
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let grant = *token.grant();
    let units = grant.unit_budget;
    let rate = ladder_rate(&RISING, units);
    let host_ram = |batch: BatchMeasurement| BatchMeasurement {
        peak_rss_mb: Some(RSS_AT_LOAD_MB + fixed_mb + per_unit_mb * units),
        rss_after_mb: Some(RSS_AT_LOAD_MB),
        ..batch
    };
    let mut batches = vec![host_ram(BatchMeasurement {
        duration_ms: Some(units as f64 * 1000.0 / rate),
        ..measurement(units, 0, 10 * units + 100)
    })];
    batches.extend((1..WINDOW_DEPTH_MULTIPLIER).map(|_| host_ram(warm_batch(units, rate))));
    handle.lock().unwrap().record_measurements(batches);
    token.finish(WindowOutcome::Responded { oom: None });
    if !grant.squeezed {
        admission.earn_next_size();
    }
    grant
}

/// A batch at `units` with its resident set's in-batch peak and level after.
fn ram_batch(units: u64, peak_mb: u64, after_mb: u64) -> BatchMeasurement {
    BatchMeasurement {
        peak_rss_mb: Some(peak_mb),
        rss_after_mb: Some(after_mb),
        ..measurement(units, 0, 10 * units + 100)
    }
}

/// One window whose single batch keeps all the host RAM it used; no new
/// CPU free reading is taken. Returns its unit budget.
fn kept_window(handle: &TelemetryHandle, admission: &Admission) -> u64 {
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let units = token.grant().unit_budget;
    let kept = RSS_AT_LOAD_MB + RAM_PER_UNIT_MB * units;
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            peak_rss_mb: Some(kept),
            rss_after_mb: Some(kept),
            ..measurement(units, 0, 10 * units + 100)
        }]);
    token.finish(WindowOutcome::Responded { oom: None });
    admission.earn_next_size();
    units
}

fn row(ledger: &Arc<VramLedger>, model: &str) -> LedgerWorkerHealth {
    ledger
        .health()
        .into_iter()
        .flat_map(|gpu| gpu.workers)
        .find(|worker| worker.inference_id == model)
        .expect("a resident replica")
}

fn cpu_row(ledger: &Arc<VramLedger>) -> GpuBudgetHealth {
    ledger
        .health()
        .into_iter()
        .find(|gpu| gpu.gpu_uuid == cpu::DEVICE_KEY)
        .expect("the CPU device")
}

/// The batch size state a RAM ceiling must leave alone.
fn ramp_state(row: &LedgerWorkerHealth) -> (u32, Option<u64>, Option<u64>) {
    (row.deflation, row.knee_units, row.trial_units)
}

/// The one replica's window counters: settled and clean windows, batches run.
fn window_counts(ledger: &Arc<VramLedger>) -> (u64, u32, u64) {
    let state = ledger.lock();
    let entry = state.workers.values().next().expect("one replica");
    (
        entry.settled_windows,
        entry.clean_windows,
        entry.ran_batches,
    )
}

/// With RAM to spare and its cost measured, a replica that books it is
/// granted exactly what one on a host without a CPU device is, window after
/// window, from the same GPU-side state.
#[test]
fn plentiful_host_ram_changes_no_grant() {
    let base = ledger(200_000, no_margin());
    let base_handle = loaded(Some(1000), Some(0));
    let base_admission =
        register_item_worker(&base, "g/plenty", 8, &base_handle).expect("admitted");
    push_memory(&base_handle, 190_000, 1000);
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/plenty", GPU, item_cost(8));
    cpu_free_to_book(&ledger, 45_000);
    measure_ram_cost(&handle, &admission, 0, RAM_PER_UNIT_MB);
    forget_gpu_side(&ledger, "g/plenty", GPU);

    for window in 0..10 {
        let (booked, unbooked) = (row(&ledger, "g/plenty"), row(&base, "g/plenty"));
        assert_eq!(
            ramp_state(&booked),
            ramp_state(&unbooked),
            "window {window}"
        );
        assert_eq!(booked.max_units_measured, unbooked.max_units_measured);
        assert_eq!(window_counts(&ledger), window_counts(&base));
        let expected = ram_window(&base_handle, &base_admission);
        let granted = ram_window(&handle, &admission);
        assert_eq!(granted.ram_mb, RAM_PER_UNIT_MB * granted.unit_budget);
        assert_eq!(granted.ram_reserve_mb, RESERVE_MB);
        let gpu_side = Grant {
            ram_mb: 0,
            ram_fixed_mb: 0,
            ram_reserve_mb: 0,
            keep_pool: false,
            ..granted
        };
        assert_eq!(gpu_side, expected, "window {window}");
    }
    let booked = row(&ledger, "g/plenty");
    // The next GPU target is 8 192. Snapshot the 4 500 units that
    // would fit host RAM before any more work arrives.
    assert_eq!(booked.unit_budget, 4_500);
    assert_eq!(booked.knee_units, Some(8 << 10));
    assert_eq!(booked.ram_resident_mb, Some(RSS_AT_LOAD_MB));
    assert_eq!(booked.ram_mb_per_unit, Some(RAM_PER_UNIT_MB as f64));
    assert_eq!(booked.ram_booked_mb, 0, "no grant outstanding");
    assert!(!booked.ram_ceiling_binding);
}

/// When host RAM gets tight mid-job the next grant is what it holds, like
/// the edge of a full card: the batch size keeps its place, the throughput
/// ring takes the batches at the size they ran and nothing deflates. When
/// RAM frees up the batch size resumes where it stood.
#[test]
fn host_ram_caps_a_gpu_replica_without_moving_its_ramp() {
    let ledger = host(&[GPU], None);
    // A seed of 3 puts the capped size in a larger log2 bucket than the
    // last size the ramp reached.
    let (handle, admission) = gpu_replica(&ledger, "g/capped", GPU, 3);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let ramped: Vec<u64> = (0..7)
        .map(|_| ram_window(&handle, &admission).unit_budget)
        .collect();
    assert_eq!(ramped, [3, 6, 12, 24, 48, 96, 192]);
    let before = row(&ledger, "g/capped");
    assert_eq!(before.unit_budget, 384, "the ramp's next size");

    // 3 000 MiB left to book: 300 units at 10 MiB each.
    cpu_free_to_book(&ledger, 3_000);
    assert_eq!(row(&ledger, "g/capped").unit_budget, 300);
    let logs = captured_logs(|| {
        for _ in 0..3 {
            let grant = ram_window(&handle, &admission);
            assert_eq!(grant.unit_budget, 300);
            assert_eq!(grant.mb, 3_100, "the GPU reserves only what 300 units need");
            assert!(grant.squeezed, "memory held it back");
        }
    });
    let capped_lines = logs
        .iter()
        .filter(|(level, message)| {
            *level == tracing::Level::INFO && message.contains("host RAM capped")
        })
        .count();
    assert_eq!(capped_lines, 1, "throttled per model and GPU");
    let after = row(&ledger, "g/capped");
    assert!(after.ram_ceiling_binding);
    assert_eq!(ramp_state(&after), ramp_state(&before));
    assert!(after.throughput_samples > before.throughput_samples);
    assert_eq!(after.max_units_measured, 300, "a clean batch it did run");

    // Tighter still: the next grant shrinks below the last.
    cpu_free_to_book(&ledger, 1_000);
    assert_eq!(ram_window(&handle, &admission).unit_budget, 100);

    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    assert_eq!(ram_window(&handle, &admission).unit_budget, 384);
    assert!(!row(&ledger, "g/capped").ram_ceiling_binding);
}

/// The GPU has room to double, but an eighth of free RAM books only six of
/// the eight units an active trial wants. No growth is already resident here.
#[test]
fn an_active_gpu_trial_stays_within_the_host_ram_booking() {
    let ledger = host(&[GPU], None);
    let (handle, model) = gpu_replica(&ledger, "g/trial", GPU, 4);
    cpu_free_to_book(&ledger, 8_000);
    for _ in 0..2 {
        assert_eq!(ramp_window(&handle, &model, &MINILM_M3_MAX), 4);
    }
    assert_eq!(ledger.trial_for_test("g/trial", GPU).0, Some(8));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 480);
    let trial = model.request_grant(u64::MAX, None, 1, 0).unwrap();
    let grant = trial.grant();
    assert!(grant.squeezed && row(&ledger, "g/trial").ram_ceiling_binding);
    assert_eq!((grant.unit_budget, grant.ram_mb), (6, 60));
    assert_eq!(grant.ram_reserve_mb, RESERVE_MB);
    assert_eq!(cpu_row(&ledger).grants_mb, 60);
    drop(trial);
    assert_eq!(cpu_row(&ledger).grants_mb, 0);
}

/// A window host RAM cut below the working size did not run at it: it starts
/// no trial of a larger one and leaves the working size where it is.
#[test]
fn a_ram_capped_window_starts_no_trial() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/knee", GPU, 64);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    ram_window(&handle, &admission);
    ledger.set_knee_for_test("g/knee", GPU, 125);
    cpu_free_to_book(&ledger, 1_000);
    for _ in 0..RETEST_WINDOWS {
        assert_eq!(ram_window(&handle, &admission).unit_budget, 100);
    }
    assert_eq!(ledger.trial_for_test("g/knee", GPU).0, None);
    assert_eq!(row(&ledger, "g/knee").knee_units, Some(125));
}

/// Two GPU replicas growing at once cannot both claim the same host RAM: a
/// grant's booking holds until it settles, whatever the worker reports
/// between its batches.
#[test]
fn two_gpu_replicas_cannot_book_the_same_host_ram() {
    const OTHER: &str = "GPU-bbbb";
    let ledger = host(&[GPU, OTHER], None);
    let (a_handle, a) = gpu_replica(&ledger, "g/book-a", GPU, 256);
    let (b_handle, b) = gpu_replica(&ledger, "g/book-b", OTHER, 256);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    ram_window(&a_handle, &a);
    ram_window(&b_handle, &b);

    // 3 000 MiB left to book; each replica's ramp wants 512 units (5 120 MiB).
    cpu_free_to_book(&ledger, 3_000);
    let first = a.request_grant(u64::MAX, None, 1, 0).expect("granted");
    assert_eq!(first.grant().unit_budget, 300);
    assert_eq!(row(&ledger, "g/book-a").ram_booked_mb, 3_000);
    // A batch of the first window finished and freed its RAM.
    a_handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            peak_rss_mb: Some(RSS_AT_LOAD_MB + 3_000),
            rss_after_mb: Some(RSS_AT_LOAD_MB),
            ..measurement(300, 0, 3_100)
        }]);
    let second = b.request_grant(u64::MAX, None, 1, 0).expect("granted");
    let eighth = RESERVE_MB / 8 / RAM_PER_UNIT_MB;
    assert_eq!(second.grant().unit_budget, eighth, "of the RAM left free");
    drop(second);

    first.finish(WindowOutcome::Responded { oom: None });
    let second = b.request_grant(u64::MAX, None, 1, 0).expect("granted");
    assert_eq!(second.grant().unit_budget, 300, "released at settle");
}

/// A blocked worker owns no grant in either domain. A competing
/// reservation can settle during its wait without advancing its ramp.
#[tokio::test(start_paused = true)]
async fn ram_wait_reprices_after_a_neighbour_finishes() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    let (_, a) = gpu_replica(&ledger, "g/first", GPU, 200);
    // One unit takes more than an eighth of the RAM the first leaves free.
    let (handle, b) = cold_gpu_replica(&ledger, "g/second", OTHER_CARD, item_cost(4));
    measure_ram_cost(&handle, &b, 0, 1_000);
    cpu_free_to_book(&ledger, 2_000);
    let first = a.request_grant(200, None, 1, 0).unwrap();
    let waiting = b.request_grant(2, None, 1, 0).unwrap();
    assert_eq!(row(&ledger, "g/second").grants_outstanding, 0);
    assert_eq!(cpu_row(&ledger).grants_mb, 2_000);
    let release = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(first);
    };
    let (result, ()) = tokio::join!(waiting.wait_for_room(|| false), release);
    let grant = result.unwrap();
    assert_eq!(grant.grant().unit_budget, 2);
    assert_eq!(row(&ledger, "g/second").ram_booked_mb, 2_000);
    assert_eq!(row(&ledger, "g/second").pending_requests, 1);
    drop(grant);
    assert_eq!(row(&ledger, "g/second").pending_requests, 0);
    assert_eq!(cpu_row(&ledger).grants_mb, 0);
}

/// One input takes more than an eighth of free RAM: the input still runs,
/// alone, at once when no other replica holds the RAM. Behind one that
/// does, it runs after a bounded wait. Cancelling the wait drops its demand
/// and trains nothing.
#[tokio::test(start_paused = true)]
async fn one_input_runs_when_free_ram_cannot_pay_for_it() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    let (worker, admission) = cold_gpu_replica(&ledger, "g/fixed", GPU, item_cost(64));
    measure_ram_cost(&worker, &admission, 100, RAM_PER_UNIT_MB);
    for free in [879, 0] {
        ledger.record_free_for_test(cpu::DEVICE_KEY, free);
        let token = admission.request_grant(64, None, 1, 0).unwrap();
        assert_eq!(row(&ledger, "g/fixed").grants_outstanding, 1);
        assert_eq!((token.grant().unit_budget, token.grant().ram_mb), (1, 110));
        assert!(token.grant().squeezed);
    }
    let (_, holder) = gpu_replica(&ledger, "g/holder", OTHER_CARD, 64);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 700);
    let _held = holder.request_grant(64, None, 1, 0).unwrap();
    let before = window_counts(&ledger);
    for cancel in [true, false] {
        let start = tokio::time::Instant::now();
        let pending = admission.request_grant(64, None, 2, 0).unwrap();
        assert_eq!(row(&ledger, "g/fixed").grants_outstanding, 0);
        let result = pending
            .wait_for_room(|| cancel && start.elapsed() >= Duration::from_millis(10))
            .await;
        assert_eq!(result.is_none(), cancel);
        assert_eq!(
            start.elapsed(),
            Duration::from_millis(if cancel { 10 } else { 385 })
        );
        if let Some(token) = &result {
            assert_eq!(token.grant().unit_budget, 1);
        } else {
            assert_eq!(row(&ledger, "g/fixed").pending_requests, 0);
        }
        assert_eq!(window_counts(&ledger), before);
    }
}

/// Below the RAM reserve a second cold replica waits for the first one's
/// window. Dropping a task while it waits leaks neither demand nor bytes.
#[tokio::test(start_paused = true)]
async fn cold_replicas_below_the_ram_reserve_go_one_at_a_time() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    let (_, a) = cold_gpu_replica(&ledger, "g/cold-a", GPU, item_cost(64));
    let (_, b) = cold_gpu_replica(&ledger, "g/cold-b", OTHER_CARD, item_cost(64));
    cpu_free_to_book(&ledger, 0);
    let first = a.request_grant(1, None, 1, 0).unwrap();
    assert_eq!(first.grant().user_cap_items, Some(1));
    let waiting = || {
        let token = b.request_grant(1, None, 1, 0).unwrap();
        tokio::spawn(token.wait_for_room(|| false))
    };
    let cancelled = waiting();
    tokio::task::yield_now().await;
    assert_eq!(row(&ledger, "g/cold-a").grants_outstanding, 1);
    assert_eq!(row(&ledger, "g/cold-b").grants_outstanding, 0);
    cancelled.abort();
    assert!(matches!(cancelled.await, Err(error) if error.is_cancelled()));
    assert_eq!(row(&ledger, "g/cold-b").pending_requests, 0);
    let second = waiting();
    tokio::task::yield_now().await;
    drop(first);
    let grant = second.await.unwrap().unwrap();
    assert_eq!(grant.grant().user_cap_items, Some(1));
    drop(grant);
    assert_eq!(row(&ledger, "g/cold-b").pending_requests, 0);
}

/// Free RAM below the reserve leaves a batch an eighth of it: a cold start
/// still doubles until it has measured the cost, and the batch then shrinks
/// with free RAM instead of dropping to one input at the reserve.
#[test]
fn a_batch_below_the_ram_reserve_uses_an_eighth_of_free_ram() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/low", GPU, item_cost(64));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 4_000);
    let mut ran = Vec::new();
    while let Some(cap) = admission.item_cap() {
        let token = admission
            .request_grant(u64::from(cap), None, 1, 0)
            .expect("granted");
        let units = token.grant().unit_budget;
        let peak = RSS_AT_LOAD_MB + RAM_PER_UNIT_MB * units;
        let batch = ram_batch(units, peak, RSS_AT_LOAD_MB);
        handle.lock().unwrap().record_measurements(vec![batch]);
        token.finish(WindowOutcome::Responded { oom: None });
        ran.push(units);
        assert!(ran.len() < 8, "never past one input: {ran:?}");
    }
    assert_eq!(ran, [1, 2, 4]);
    forget_gpu_side(&ledger, "g/low", GPU);
    for (free, units) in [(RESERVE_MB, 64), (4_000, 50), (800, 10), (79, 1)] {
        ledger.record_free_for_test(cpu::DEVICE_KEY, free);
        let token = admission.request_grant(64, None, 1, 0).expect("granted");
        assert_eq!(token.grant().unit_budget, units, "{free} MiB free");
    }
}

/// Split new host RAM across active workers even when their GPU devices
/// differ. Once the first holds a reservation the second can use the rest.
#[test]
fn hungry_gpu_workers_share_host_room_before_either_grant_is_held() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    let (_, a) = gpu_replica(&ledger, "g/hungry-a", GPU, 256);
    let (_, b) = gpu_replica(&ledger, "g/hungry-b", OTHER_CARD, 256);
    cpu_free_to_book(&ledger, 3_000);
    a.note_demand(1);
    b.note_demand(1);
    assert_eq!(row(&ledger, "g/hungry-a").unit_budget, 150);
    let first = a.request_grant(256, None, 1, 0).unwrap();
    let second = b.request_grant(256, None, 1, 0).unwrap();
    assert_eq!(first.grant().ram_mb, 1_500);
    assert_eq!(second.grant().ram_mb, 1_500);
    assert_eq!(cpu_row(&ledger).grants_mb, 3_000);
}

/// A kept 256-unit batch can supply two 128-unit halves. The first
/// window already holds one half. The next 256-unit window and a waiting
/// peer's 128-unit batch each need 1280 MiB of fresh RAM.
#[test]
fn sharing_host_ram_credits_only_resident_memory_still_free_to_reuse() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    let (handle, a) = gpu_replica(&ledger, "g/keeping", GPU, 256);
    let (_, b) = gpu_replica(&ledger, "g/waiting", OTHER_CARD, 128);
    cpu_free_to_book(&ledger, 30_000);
    assert_eq!(kept_window(&handle, &a), 256);
    cpu_free_to_book(&ledger, 2_560);
    let first = a.request_grant(128, None, 1, 0).unwrap();
    assert_eq!(first.grant().ram_mb, 0);
    assert_eq!(row(&ledger, "g/keeping").ram_booked_mb, 1_280);

    b.note_demand(1);
    let second = a.request_grant(256, None, 1, 0).unwrap();
    assert_eq!(second.grant().unit_budget, 256);
    assert_eq!(second.grant().ram_mb, 1_280);
    let other = b.request_grant(128, None, 1, 0).unwrap();
    assert_eq!(other.grant().ram_mb, 1_280);
}

/// With equal measured appetites, a waiting CPU worker and a discrete
/// GPU worker each get half the new host RAM whichever asks first.
#[test]
fn cpu_and_gpu_share_host_ram_in_either_order() {
    for gpu_first in [true, false] {
        let ledger = host(&[GPU], None);
        let (_, gpu) = gpu_replica(&ledger, "g/gpu", GPU, 256);
        let handle = loaded_on_cpu(Some(CPU_RAM_MB));
        let cpu = ledger
            .register_worker("g/cpu", item_cost(256), &handle, Some(cpu::DEVICE_KEY))
            .unwrap();
        ledger.install_fit_for_test(
            "g/cpu",
            cpu::DEVICE_KEY,
            FitSnapshot {
                slope_mb_per_unit: 10.0 / POOL_MARGIN_DEFAULT,
                intercept_mb: 0.0,
                residual_mb: 0.0,
                samples: 4,
                version: 1,
            },
        );
        // The CPU's initial unconfirmed margin otherwise adds a
        // separate 15% reserve against external use. Give both sides
        // the same budget as well as the same measured price.
        {
            let mut state = ledger.lock();
            let cal = state
                .calibration
                .get_mut(&("g/cpu".to_owned(), cpu::DEVICE_KEY.to_owned()))
                .unwrap();
            cal.local_samples = LOCAL_CONFIRMATION_SAMPLES;
            cal.samples = [1, 2]
                .map(|units| FitSample {
                    units,
                    delta_mb: units * 10,
                })
                .into();
        }
        cpu_free_to_book(&ledger, 3_000);
        gpu.note_demand(1);
        cpu.note_demand(1);
        let (first, second) = if gpu_first {
            (&gpu, &cpu)
        } else {
            (&cpu, &gpu)
        };
        let request = |worker: &Admission| worker.request_grant(256, None, 1, 0).unwrap();
        let first = request(first);
        let second = request(second);
        assert_eq!(first.grant().unit_budget, 150);
        assert_eq!(second.grant().unit_budget, 150);
        assert_eq!(cpu_row(&ledger).grants_mb, 3_000);
    }
}

/// A sibling can grow and release memory inside a window. A host probe
/// observes that change before the final batch report. Neither the expense
/// nor a release may be applied twice.
#[test]
fn live_resident_readings_pair_growth_and_release_with_host_free() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    let (handle, a) = gpu_replica(&ledger, "g/live", GPU, 100);
    let (_, b) = gpu_replica(&ledger, "g/peer", OTHER_CARD, 1_000);
    cpu_free_to_book(&ledger, 2_000);
    let probe = |at, growth| {
        ledger.record_external_probe(
            cpu::DEVICE_KEY,
            Some(vec![GpuMemory {
                uuid: cpu::DEVICE_KEY.to_owned(),
                total_mb: CPU_RAM_MB,
                free_mb: RESERVE_MB + 2_000 - growth,
                gtt: None,
            }]),
            "ram",
            at,
            &[(a.worker_id(), RSS_AT_LOAD_MB + growth)],
        );
    };
    for (mid, after) in [(600, 300), (100, 100)] {
        let first = a.request_grant(100, None, 1, 0).unwrap();
        assert_eq!(row(&ledger, "g/live").ram_booked_mb, 1_000);
        probe(Instant::now(), mid);
        assert_eq!(
            row(&ledger, "g/live").ram_resident_mb,
            Some(RSS_AT_LOAD_MB + mid)
        );
        let peer = b.request_grant(u64::MAX, None, 1, 0).unwrap();
        assert_eq!(peer.grant().unit_budget, 100);
        drop(peer);
        let old_probe = Instant::now();
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            100,
            RSS_AT_LOAD_MB + 1_000,
            RSS_AT_LOAD_MB + after,
        )]);
        first.finish(WindowOutcome::Responded { oom: None });
        // A delayed probe captured before the batch report must lose.
        probe(old_probe, 900);
        assert_eq!(
            row(&ledger, "g/live").ram_resident_mb,
            Some(RSS_AT_LOAD_MB + after)
        );
        assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), 2_000 - after);
    }
}

/// A CPU-only grant must take a synchronous host reading too. A recent
/// worker reading can already include room an external process has taken.
#[test]
fn cpu_grants_refresh_recent_host_room_synchronously() {
    let ledger = host(&[], None);
    let handle = loaded_on_cpu(Some(CPU_RAM_MB));
    let admission = ledger
        .register_worker("g/cpu", item_cost(64), &handle, Some(cpu::DEVICE_KEY))
        .unwrap();
    cpu_free_to_book(&ledger, 20_000);
    ledger.install_probe_stub(Some(vec![GpuMemory {
        uuid: cpu::DEVICE_KEY.to_owned(),
        total_mb: CPU_RAM_MB,
        free_mb: RESERVE_MB + 400,
        gtt: None,
    }]));
    let token = admission.request_grant(64, None, 1, 0).unwrap();
    assert_eq!(ledger.probe_calls(), 1);
    assert!(token.grant().mb <= 400);
}

/// A GPU replica that books host RAM counts as a replica on the CPU device:
/// a pre-fit CPU replica reserves half the RAM headroom, and the GPU
/// replica's batch is not capped at one unit.
#[test]
fn a_pre_fit_cpu_replica_leaves_host_ram_for_a_gpu_replicas_batch() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/on-gpu", GPU, 256);
    let cpu_handle = loaded_on_cpu(Some(CPU_RAM_MB));
    let on_cpu = ledger
        .register_worker("g/on-cpu", item_cost(4), &cpu_handle, Some(cpu::DEVICE_KEY))
        .expect("admitted on RAM");
    // Nothing else holds RAM: the resident set and the base are ours.
    ledger.record_free_for_test(cpu::DEVICE_KEY, CPU_RAM_MB - RSS_AT_LOAD_MB - 1000);
    let headroom = ledger.headroom_mb(cpu::DEVICE_KEY);

    let held = on_cpu.request_grant(u64::MAX, None, 1, 0).expect("granted");
    assert_eq!(held.grant().mb, headroom / 2);
    assert_eq!(ram_window(&handle, &admission).unit_budget, 256);
}

/// A replica alone on its card reserves the card's whole headroom, whatever
/// is on the other card: a replica that books host RAM, and a load in flight.
#[tokio::test]
async fn a_replica_alone_on_its_card_is_not_cut_for_another_cards_replicas() {
    const OTHER: &str = "GPU-bbbb";
    let ledger = host(&[GPU, OTHER], None);
    let mut admissions = Vec::new();
    for (model, card) in [("g/alone", GPU), ("g/other", OTHER)] {
        let handle = with_rss(loaded_on(card, Some(1000), Some(0)));
        let admission = ledger
            .register_worker(model, item_cost(4), &handle, Some(card))
            .expect("admitted on its card");
        push_memory(&handle, 199_000, 0);
        admissions.push(admission);
    }
    ledger.ingest_all_for_test();
    let _loading = ledger
        .reserve_load_for_test("g/loading", item_cost(4), OTHER, None)
        .await
        .expect("known GPU");

    let token = admissions[0]
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(token.grant().mb, 199_000);
}

/// A GPU replica's host RAM booking is a reservation on the CPU device: a
/// cold CPU replica asking beside it is cut to what is left, here one unit.
#[test]
fn a_gpu_replicas_ram_booking_cuts_a_cold_cpu_replicas_batch() {
    // 8080 MiB of RAM: a 6060 MiB limit, RAM less its reserve.
    const RAM_MB: u64 = 8080;
    let ledger = host_with_ram(&[GPU], None, RAM_MB);
    let (_handle, admission) = gpu_replica(&ledger, "g/on-gpu", GPU, 256);
    let cpu_handle = loaded_on_cpu(Some(RAM_MB));
    let on_cpu = ledger
        .register_worker("g/on-cpu", item_cost(4), &cpu_handle, Some(cpu::DEVICE_KEY))
        .expect("admitted on RAM");
    // Nothing else holds RAM: the resident set and the base are ours.
    ledger.record_free_for_test(cpu::DEVICE_KEY, RAM_MB - RSS_AT_LOAD_MB - 1000);
    assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), 3060);

    let booked = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(booked.grant().unit_budget, 256);
    assert_eq!(row(&ledger, "g/on-gpu").ram_booked_mb, 2560);
    assert_eq!(cpu_row(&ledger).grants_mb, 2560);
    assert!(VramLedger::neighbour_reserved_locked(
        &ledger.lock(),
        on_cpu.worker_id()
    ));
    let cut = on_cpu.request_grant(u64::MAX, None, 1, 0).expect("granted");
    assert_eq!((cut.grant().mb, cut.grant().unit_budget), (500, 1));
    assert!(cut.grant().squeezed);
}

/// Two open windows of one replica share the growth it holds: the first
/// books half of it, so the second is credited only the rest. Together they
/// book at most that growth plus the free RAM, and the CPU device is charged
/// every MiB past the growth. A replica is no neighbour of itself.
#[test]
fn a_second_open_window_is_credited_only_the_growth_the_first_left() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/twice", GPU, 256);
    cpu_free_to_book(&ledger, 30_000);
    let units = kept_window(&handle, &admission);
    assert!(units >= 2, "{units}");
    let growth = RAM_PER_UNIT_MB * units;
    cpu_free_to_book(&ledger, growth);
    let charged = cpu_row(&ledger).charges_mb;

    let first = admission
        .request_grant(units / 2, None, 1, 0)
        .expect("granted");
    let first_mb = row(&ledger, "g/twice").ram_booked_mb;
    assert!(0 < first_mb && first_mb < growth, "{first_mb} of {growth}");
    assert!(!VramLedger::neighbour_reserved_locked(
        &ledger.lock(),
        admission.worker_id()
    ));
    let second = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let booked = row(&ledger, "g/twice").ram_booked_mb;
    assert!(booked > first_mb, "the second window books RAM");
    assert!(
        booked <= 2 * growth,
        "{booked} MiB booked: {growth} held, {growth} free"
    );
    assert_eq!(cpu_row(&ledger).charges_mb - charged, booked - growth);
    // And the worker is told to take just that from free RAM.
    assert_eq!(
        first.grant().ram_mb + second.grant().ram_mb,
        booked - growth
    );
    drop(second);
    drop(first);
}

/// A window the held growth covers takes nothing from free RAM (`ram_mb` 0)
/// but still books RAM, so the worker is still told the CPU reserve: if it
/// returned that growth after the reading, its clamp must find the growth
/// free again above the reserve.
#[test]
fn a_window_its_held_growth_covers_still_gets_the_host_reserve() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/covered", GPU, 256);
    cpu_free_to_book(&ledger, 30_000);
    let units = kept_window(&handle, &admission);
    assert!(units >= 2, "{units}");
    let covered = admission
        .request_grant(units / 2, None, 1, 0)
        .expect("granted");
    let booked = row(&ledger, "g/covered").ram_booked_mb;
    assert!(0 < booked && booked < RAM_PER_UNIT_MB * units, "{booked}");
    let grant = covered.grant();
    assert_eq!((grant.ram_mb, grant.ram_fixed_mb), (0, 0));
    assert_eq!(grant.ram_reserve_mb, RESERVE_MB);
}

/// A free reading taken between two batches of a window predates what the
/// last batch kept: the window's shift still applies to it, so the kept RAM
/// is this replica's and not another program's.
#[test]
fn a_reading_between_batches_is_shifted_by_what_the_last_batch_kept() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/between", GPU, 256);
    cpu_free_to_book(&ledger, 30_000);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let units = token.grant().unit_budget;
    let kept = RSS_AT_LOAD_MB + RAM_PER_UNIT_MB * units;
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![ram_batch(units, kept, RSS_AT_LOAD_MB)]);
    cpu_free_to_book(&ledger, 20_000);
    let external = cpu_row(&ledger).external_mb;
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![ram_batch(units, kept, kept)]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(cpu_row(&ledger).external_mb, external);
}

/// A GPU replica's resident set is ours on the CPU device, counted once:
/// not external usage too, whether the free reading predates its load or the
/// memory it kept after a window. Gone, it is credited back to the reading.
#[test]
fn a_gpu_replicas_resident_set_is_ours_on_the_cpu_device() {
    const OTHERS: u64 = 50_000;
    let ledger = host(&[GPU], None);
    ledger.record_free_for_test(cpu::DEVICE_KEY, CPU_RAM_MB - OTHERS);
    let (handle, admission) = gpu_replica(&ledger, "g/resident", GPU, 256);
    let cpu = cpu_row(&ledger);
    assert_eq!(cpu.external_mb, OTHERS);
    assert_eq!(cpu.footprints_mb, RSS_AT_LOAD_MB);
    assert_eq!(cpu.charges_mb, RSS_AT_LOAD_MB);
    assert_eq!(
        cpu.headroom_mb,
        CPU_RAM_MB - OTHERS - RESERVE_MB - RSS_AT_LOAD_MB
    );

    assert_eq!(kept_window(&handle, &admission), 256);
    let cpu = cpu_row(&ledger);
    assert_eq!(cpu.external_mb, OTHERS);
    assert_eq!(cpu.footprints_mb, RSS_AT_LOAD_MB + 2_560);

    drop(admission);
    assert_eq!(cpu_row(&ledger).external_mb, OTHERS);
}

/// RAM a replica kept after its window is gone from the CPU free reading
/// before the next reading is taken: it is booked once, not again.
#[test]
fn ram_kept_after_a_window_is_not_booked_again() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/kept-once", GPU, 256);
    cpu_free_to_book(&ledger, 8_000);
    ram_window(&handle, &admission);
    assert_eq!(kept_window(&handle, &admission), 512);
    assert!(
        ledger.lock().gpus[cpu::DEVICE_KEY]
            .free_adjusted_at
            .is_some(),
        "a reading older than the change is refused, and a new one is due"
    );
    // 2 880 MiB free and the 5 120 it kept: 800 units, not the ramp's 1 024.
    let next = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(next.grant().unit_budget, 800);
}

/// A reading taken after the window's batches already counts what they
/// kept, so it is left as it is.
#[test]
fn a_reading_newer_than_the_window_is_not_moved() {
    const OTHERS: u64 = 50_000;
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/newer", GPU, 256);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let kept = RSS_AT_LOAD_MB + 2_560;
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![ram_batch(256, kept, kept)]);
    ledger.record_free_for_test(cpu::DEVICE_KEY, CPU_RAM_MB - OTHERS - kept);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(cpu_row(&ledger).external_mb, OTHERS);
}

/// Batches of one reply may carry one capture time (a coarse clock): the
/// window's change in resident set still moves the reading once, in full.
#[test]
fn batches_stamped_alike_still_move_the_reading() {
    const OTHERS: u64 = 50_000;
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/alike", GPU, 256);
    ledger.record_free_for_test(cpu::DEVICE_KEY, CPU_RAM_MB - OTHERS - RSS_AT_LOAD_MB);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let units = token.grant().unit_budget;
    handle.lock().unwrap().record_measurements_stamped_alike(
        [1_000, 3_000, 5_000]
            .map(|kept| ram_batch(units, RSS_AT_LOAD_MB + kept, RSS_AT_LOAD_MB + kept))
            .to_vec(),
    );
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(cpu_row(&ledger).external_mb, OTHERS);
    assert_eq!(
        row(&ledger, "g/alike").ram_resident_mb,
        Some(RSS_AT_LOAD_MB + 5_000)
    );
}

/// One-time host growth on the first batch (CUDA and library start-up)
/// joins the load level, so a model cheap per unit reaches the ceiling its
/// RAM allows rather than one priced as if every unit carried that growth.
#[test]
fn one_time_growth_does_not_hold_a_cheap_model_down() {
    const INIT: u64 = 1_500;
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/cheap", GPU, item_cost(64));
    cpu_free_to_book(&ledger, 3_000);
    let mut last = 0;
    for _ in 0..12 {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        last = token.grant().unit_budget;
        let resident = RSS_AT_LOAD_MB + INIT;
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            last,
            resident + last,
            resident,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
        admission.earn_next_size();
    }
    // 3 000 MiB free before start-up took 1 500: 1 500 units at 1 MiB each.
    // The possible reuse of the first batch leaves one unit of slack
    // until the final size has itself been observed.
    assert_eq!(last, 1_499);
    assert!(row(&ledger, "g/cheap").ram_ceiling_binding);
    let _token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(
        row(&ledger, "g/cheap").ram_booked_mb,
        last,
        "the start-up is resident, not booked"
    );
}

/// Two replicas together book no more new RAM than is truly free, while one
/// of them keeps what it grew.
#[test]
fn two_replicas_book_no_more_than_is_truly_free() {
    const OTHER: &str = "GPU-bbbb";
    let ledger = host(&[GPU, OTHER], None);
    let (a_handle, a) = gpu_replica(&ledger, "g/free-a", GPU, 256);
    let (b_handle, b) = gpu_replica(&ledger, "g/free-b", OTHER, 256);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    ram_window(&a_handle, &a);
    ram_window(&b_handle, &b);
    cpu_free_to_book(&ledger, 6_500);
    assert_eq!(kept_window(&a_handle, &a), 512);

    // 1 380 MiB above the reserve; A may also reuse the 5 120 it kept, and an
    // eighth of the RAM still free.
    let b_grant = b.request_grant(u64::MAX, None, 1, 0).expect("granted");
    assert_eq!(b_grant.grant().unit_budget, 138);
    let a_grant = a.request_grant(u64::MAX, None, 1, 0).expect("granted");
    let reusable = 5_120 + RESERVE_MB / 8;
    assert_eq!(a_grant.grant().unit_budget, reusable / RAM_PER_UNIT_MB);
}

/// A GPU replica that dies while its window holds a host RAM booking is
/// capped at half that batch, since host RAM may be what killed it. Its
/// anchor and ramp are left alone: on private memory a death is no negative.
#[test]
fn a_gpu_replica_that_dies_with_host_ram_booked_is_capped() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/died", GPU, 64);
    cpu_free_to_book(&ledger, 45_000);
    assert_eq!(ram_window(&handle, &admission).unit_budget, 64);
    assert_eq!(ram_window(&handle, &admission).unit_budget, 128);
    let before = row(&ledger, "g/died");

    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(token.grant().unit_budget, 256);
    assert_eq!(before.ram_booked_mb, 0);
    assert_eq!(row(&ledger, "g/died").ram_booked_mb, 2_560);
    token.finish(WindowOutcome::WorkerDied);

    let after = row(&ledger, "g/died");
    assert_eq!(after.death_cap_units, Some(128));
    assert_eq!(after.unit_budget, 128);
    assert_eq!(after.max_units_measured, before.max_units_measured);
    assert_eq!((after.deflation, after.knee_units), (0, before.knee_units));
    for _ in 0..4 {
        assert_eq!(ram_window(&handle, &admission).unit_budget, 128);
    }
}

/// An item-capped window is sized by the cap, not by the queue, even when the
/// dispatcher hands it exactly that many items: its death still caps.
#[test]
fn a_death_in_a_booked_item_capped_window_caps() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/capped", GPU, item_cost(64));
    cpu_free_to_book(&ledger, 45_000);
    single_item_window(&handle, &admission, 1, RAM_PER_UNIT_MB);
    // Two items: the first size measured, so the next window is booked.
    let token = admission.request_grant(2, None, 1, 0).expect("granted");
    handle.lock().unwrap().record_measurements(vec![ram_batch(
        2,
        RSS_AT_LOAD_MB + 2 * RAM_PER_UNIT_MB,
        RSS_AT_LOAD_MB,
    )]);
    token.finish(WindowOutcome::Responded { oom: None });
    admission.earn_next_size();

    assert_eq!(item_bound(&admission), 4);
    let token = admission.request_grant(4, None, 1, 0).expect("granted");
    assert_eq!(token.grant().user_cap_items, Some(4));
    assert!(row(&ledger, "g/capped").ram_booked_mb > 0);
    token.finish(WindowOutcome::WorkerDied);
    assert_eq!(row(&ledger, "g/capped").death_cap_units, Some(2));
}

/// A probe stub answering `free_mb` for the CPU device.
fn host_ram_free(ledger: &VramLedger, free_mb: u64) {
    ledger.install_probe_stub(Some(vec![GpuMemory {
        uuid: cpu::DEVICE_KEY.to_owned(),
        total_mb: CPU_RAM_MB,
        free_mb,
        gtt: None,
    }]));
}

/// Each grant to a replica that books host RAM reads the host's free RAM
/// first, so RAM another process took since the last grant shrinks the very
/// next one.
#[test]
fn a_grant_reads_host_ram_first() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/fresh", GPU, 256);
    host_ram_free(&ledger, 45_000);
    ram_window(&handle, &admission);
    assert_eq!(
        cpu_row(&ledger).external_mb,
        CPU_RAM_MB - 45_000 - RSS_AT_LOAD_MB
    );
    assert_eq!(ram_window(&handle, &admission).unit_budget, 512);

    // Another process takes 42 000 MiB between two grants.
    host_ram_free(&ledger, 3_000 + RESERVE_MB);
    assert_eq!(ram_window(&handle, &admission).unit_budget, 300);
}

/// Memory a GPU replica kept after its last batch is its own to reuse: it
/// counts as ours on the CPU device and as room for its own next grant.
#[test]
fn a_gpu_replica_reuses_the_ram_it_kept() {
    const KEPT: u64 = 500;
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/kept", GPU, 256);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    ram_window(&handle, &admission);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(token.grant().unit_budget, 512);
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            peak_rss_mb: Some(RSS_AT_LOAD_MB + 5_120),
            rss_after_mb: Some(RSS_AT_LOAD_MB + KEPT),
            ..measurement(512, 0, 5_220)
        }]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(
        row(&ledger, "g/kept").ram_resident_mb,
        Some(RSS_AT_LOAD_MB + KEPT)
    );

    // 1 000 MiB free beside it: 1 500 MiB to book, 150 units, of which the
    // worker's clamp is told only the 1 000 that free RAM must supply.
    cpu_free_to_book(&ledger, 1_000);
    assert_eq!(cpu_row(&ledger).footprints_mb, RSS_AT_LOAD_MB + KEPT);
    let grant = ram_window(&handle, &admission);
    assert_eq!((grant.unit_budget, grant.ram_mb), (150, 1_000));
    assert_eq!(grant.ram_reserve_mb, RESERVE_MB);
}

/// A batch books the fixed part the fit separates once two sizes ran, plus
/// per unit the largest cost above it among batches within twice the
/// largest. A cost from one size, or with no rising slope, is not fitted.
#[test]
fn the_ram_cost_is_the_fixed_part_plus_an_upper_per_unit_cost() {
    let cost = |samples: &[(u64, u64)]| {
        let ring: Vec<FitSample> = samples
            .iter()
            .map(|&(units, delta_mb)| FitSample { units, delta_mb })
            .collect();
        ram_cost(&ring, 0, 0).map(|cost| {
            (
                cost.fixed_mb,
                cost.mb_per_unit,
                cost.fitted,
                cost.measured_units,
            )
        })
    };
    assert_eq!(cost(&[]), None);
    assert_eq!(
        cost(&[(8, 280)]),
        Some((0.0, 35.0, false, 8)),
        "one size: the fixed part is priced per unit"
    );
    assert_eq!(cost(&[(16, 360), (8, 280)]), Some((200.0, 10.0, true, 16)));
    assert_eq!(
        cost(&[(16, 360), (32, 520), (48, 1_400), (64, 840)]),
        Some((200.0, 25.0, true, 64)),
        "a batch of costly inputs raises the per-unit cost"
    );
    assert_eq!(
        cost(&[(8, 1_000), (32, 520), (64, 840)]),
        Some((0.0, 16.25, false, 64)),
        "the 8-unit batch, reading memory kept from a larger one, is too small to count"
    );
    assert_eq!(cost(&[(8, 0)]), None, "0 is unknown, not free");
    assert_eq!(
        cost(&[(10, 50), (20, 150), (40, 350)]),
        Some((0.0, 10.0, true, 40)),
        "a negative fixed part is 0"
    );
}

/// A noisy small measurement can shift some of the per-unit price into
/// the fitted intercept. Extrapolating the last measured growth must still
/// cover the true 500 + 50u through and beyond twice that size.
#[test]
fn a_high_intercept_does_not_disguise_growth_after_the_largest_batch() {
    let samples =
        [(64, 4_340), (128, 6_900)].map(|(units, delta_mb)| FitSample { units, delta_mb });
    let cost = ram_cost(&samples, 0, 0).unwrap();
    assert_eq!((cost.fixed_mb, cost.mb_per_unit), (1_780.0, 40.0));
    for units in 129..=512 {
        assert!(cost.booking_mb(units) >= 500 + 50 * units, "{units}");
    }
    assert!(cost.units_within(12_500.0) <= 240);
}

/// A short batch must cover the upper rate and every observed peak at the
/// same or a smaller size. Beyond that, ceiling and reservation must agree
/// down to the last MiB, including the one-unit contention floor.
#[test]
fn ram_bookings_cover_smaller_peaks_and_round_up_at_the_boundary() {
    for points in [
        [(16, 360), (32, 520), (48, 1_400), (64, 840)],
        [(8, 1_200), (64, 1_640), (128, 2_280), (256, 3_560)],
        [(2, 800), (4, 1_200), (128, 2_080), (512, 6_080)],
    ] {
        let samples = points.map(|(units, delta_mb)| FitSample { units, delta_mb });
        let cost = ram_cost(&samples, 0, 0).unwrap();
        let mut previous = 0;
        for units in 1..=1_100 {
            let booking = cost.booking_mb(units);
            let floor = points
                .iter()
                .filter(|(u, _)| *u <= units)
                .map(|(_, d)| *d)
                .max()
                .unwrap_or(0);
            assert!(
                booking >= floor.max(previous),
                "{points:?}, {units} units booked {booking}"
            );
            if points[0].0 == 16 && (49..=64).contains(&units) {
                assert!(booking >= 200 + units * 25);
            }
            assert!(cost.units_within(booking as f64) >= units);
            assert!(units == 1 || cost.units_within((booking - 1) as f64) < units);
            previous = booking;
        }
    }
    let fractional = ram_cost(
        &[FitSample {
            units: 3,
            delta_mb: 10,
        }],
        0,
        0,
    )
    .unwrap();
    assert_eq!(fractional.booking_mb(4), 14);
    assert_eq!(fractional.units_within(0.0), 1);
    assert!(fractional.booking_mb(1) > 0);
}

/// With just one size and a retained first batch, the observed growth
/// prices that size once. A shorter batch still needs its possible fixed
/// cost, and a larger one can reuse only what the first batch kept.
#[test]
fn a_one_size_price_covers_short_batches_and_reuses_the_first_batch_once() {
    let cost = ram_cost(
        &[FitSample {
            units: 2,
            delta_mb: 50,
        }],
        1,
        1_550,
    )
    .unwrap();
    assert_eq!(cost.booking_mb(1), 50);
    assert_eq!(cost.booking_mb(2), 50);
    assert_eq!(cost.booking_mb(4), 150);
    assert_eq!(cost.units_within(50.0), 2);
    assert_eq!(cost.units_within(149.0), 3);
    let variable = ram_cost(
        &[FitSample {
            units: 8,
            delta_mb: 280,
        }],
        0,
        0,
    )
    .unwrap();
    assert_eq!(variable.booking_mb(1), 280);
}

/// Repeated sizes must not evict other measurements. Revisiting a costly
/// size keeps its higher value and refreshes its age on overflow.
#[test]
fn revisiting_a_size_renews_a_single_high_water_mark_in_the_ram_ring() {
    let mut ring = VecDeque::new();
    let push = |ring: &mut VecDeque<_>, units, delta_mb| {
        super::super::measurements::push_fit_sample(ring, FitSample { units, delta_mb });
    };
    push(&mut ring, 2, 500);
    push(&mut ring, 4, 600);
    for _ in 0..=FIT_RING {
        push(&mut ring, 2, 100);
    }
    assert_eq!(ring.len(), 2);
    assert_eq!(ring.front().unwrap().units, 4);
    for units in 5..5 + FIT_RING as u64 - 1 {
        push(&mut ring, units, 800);
    }
    assert_eq!(ring.len(), FIT_RING);
    assert_eq!(
        ring.front(),
        Some(&FitSample {
            units: 2,
            delta_mb: 500
        })
    );
}

/// A just-released allocation changes the start of this batch. The RSS
/// after it must only lower the baseline for the next measurement.
#[test]
fn the_batch_uses_its_live_start_and_the_prior_baseline() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/before", GPU, 64);
    cpu_free_to_book(&ledger, 30_000);
    let token = admission.request_grant(64, None, 1, 0).unwrap();
    let measurements = [(32, 1_500, 1_900, 1_400), (64, 1_400, 2_100, 1_000)].map(
        |(units, start, peak, after)| BatchMeasurement {
            rss_before_mb: Some(start),
            ..ram_batch(units, peak, after)
        },
    );
    handle
        .lock()
        .unwrap()
        .record_measurements(Vec::from(measurements));
    token.finish(WindowOutcome::Responded { oom: None });
    let state = ledger.lock();
    let samples = &state.calibration[&("g/before".to_owned(), GPU.to_owned())].ram_samples;
    for (units, delta_mb) in [(32, 400), (64, 700)] {
        assert!(
            samples.contains(&FitSample { units, delta_mb }),
            "{samples:?}"
        );
    }
}

/// Extrapolation starts at the largest measured size. Its whole rate
/// includes the fixed cost already, so that expense must not be added
/// again or inferred from a smaller batch's larger fixed share.
#[test]
fn extrapolating_a_small_fit_includes_its_fixed_part_once() {
    let sample = |units, delta_mb| FitSample { units, delta_mb };
    let small = [sample(2, 303), sample(4, 383)];
    let cost = ram_cost(&small, 1, 0).unwrap();
    assert_eq!((cost.fixed_mb, cost.mb_per_unit), (223.0, 40.0));
    assert_eq!(cost.growth_mb_per_unit, 95.75);
    assert_eq!(cost.booking_mb(8), 2 * 383);
    assert_eq!(cost.booking_mb(192), 48 * 383);
    assert_eq!(cost.units_within(10_000.0), 104);
    assert_eq!(cost.units_within(700.0), 7);
    assert_eq!(cost.units_within(100.0), 1);

    // Updating the largest observation replaces the costly extrapolation.
    let grown = [sample(2, 303), sample(4, 383), sample(192, 9_923)];
    let cost = ram_cost(&grown, 1, 0).unwrap();
    assert_eq!(cost.booking_mb(384), 2 * 9_923);
    assert!(cost.booking_mb(385) > 385 * 51);
}

/// Content is priced per batch even if a single request holds the
/// whole window. A pixel or token cap can cover at most that many copies
/// of the largest input. The first cold window has its own one-item cap.
#[test]
fn an_item_cap_prices_a_single_batch_of_non_count_content() {
    for (unit, aggregation) in [
        (CostUnit::Token, CostAggregation::MaxTimesCount),
        (CostUnit::Pixel, CostAggregation::Sum),
    ] {
        let ledger = host(&[GPU], None);
        let cost = CostDimension {
            unit,
            aggregation: Some(aggregation),
            ..item_cost(1_024)
        };
        let (handle, admission) = cold_gpu_replica(&ledger, "g/non-count", GPU, cost);
        cpu_free_to_book(&ledger, 45_000);
        let request = |cap| {
            admission
                .request_grant_byte_bound(
                    WindowUnits {
                        total: 480,
                        largest: 120,
                        next: 0,
                    },
                    cap,
                    1,
                    0,
                    false,
                )
                .unwrap()
        };
        let first = request(None);
        assert_eq!(first.grant().unit_budget, 120);
        let mut batch = ram_batch(120, RSS_AT_LOAD_MB + 50, RSS_AT_LOAD_MB);
        batch.items = Some(1);
        handle.lock().unwrap().record_measurements(vec![batch]);
        first.finish(WindowOutcome::Responded { oom: None });
        assert_eq!(request(None).grant().unit_budget, 240);
        assert_eq!(request(Some(1)).grant().unit_budget, 120);
    }
}

/// The largest item can overflow the packing target. Reserve its price
/// up to the room the host actually has.
#[test]
fn the_largest_input_books_its_host_cost_up_to_the_available_room() {
    let ledger = host(&[GPU], None);
    let cost = CostDimension {
        unit: CostUnit::Token,
        aggregation: Some(CostAggregation::MaxTimesCount),
        ..item_cost(4)
    };
    let (handle, admission) = cold_gpu_replica(&ledger, "g/text", GPU, cost);
    measure_ram_cost(&handle, &admission, 0, RAM_PER_UNIT_MB);
    forget_gpu_side(&ledger, "g/text", GPU);
    for room in [950, 2_000] {
        cpu_free_to_book(&ledger, room);
        let token = admission
            .request_grant_byte_bound(
                WindowUnits {
                    total: 130,
                    largest: 100,
                    next: 0,
                },
                None,
                1,
                0,
                false,
            )
            .unwrap();
        assert_eq!(token.grant().unit_budget, 4);
        assert_eq!(token.grant().ram_mb, room.min(100 * RAM_PER_UNIT_MB));
    }
}

/// Under tight host RAM the batch still grows window by window to what the
/// RAM holds: each window is priced from the largest batch measured so far,
/// and none books less than it uses.
#[test]
fn a_cost_measured_at_small_batches_does_not_stall_the_ramp() {
    const FIXED: u64 = 200;
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/far", GPU, item_cost(64));
    measure_ram_cost(&handle, &admission, FIXED, RAM_PER_UNIT_MB);
    forget_gpu_side(&ledger, "g/far", GPU);
    // 3 000 MiB to book: 280 units at 200 MiB + 10 per unit.
    cpu_free_to_book(&ledger, 3_000);
    let mut sizes = Vec::new();
    for _ in 0..6 {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let units = token.grant().unit_budget;
        let booked = row(&ledger, "g/far").ram_booked_mb;
        assert!(booked >= FIXED + RAM_PER_UNIT_MB * units, "{units} units");
        assert!(booked <= 3_000, "{units} units booked {booked}");
        drop(token);
        sizes.push(ram_window_costing(&handle, &admission, FIXED, RAM_PER_UNIT_MB).unit_budget);
    }
    // 50 at the latest whole rate, then the seed and two doublings.
    // The extrapolation converges to within one unit of the true 280.
    assert_eq!(sizes, [50, 64, 128, 256, 278, 279]);
}

/// Start-up growth and cost per unit of the retention tests' model.
const RETAINED_INIT_MB: u64 = 2_000;
const RETAINED_PER_UNIT_MB: u64 = 50;

/// A window running `run` units (at most the grant): the batch peaks at the
/// larger of what is kept and its own cost. With `retain` the worker keeps
/// all of it (glibc without trimming), otherwise only the start-up growth.
/// `kept` is the growth above load. Returns the grant.
fn retained_window(
    handle: &TelemetryHandle,
    admission: &Admission,
    run: u64,
    kept: &mut u64,
    retain: bool,
) -> Grant {
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let grant = *token.grant();
    let run = run
        .min(grant.unit_budget)
        .min(grant.user_cap_items.map_or(u64::MAX, u64::from));
    let peak = (*kept).max(RETAINED_INIT_MB + RETAINED_PER_UNIT_MB * run);
    *kept = if retain { peak } else { RETAINED_INIT_MB };
    handle.lock().unwrap().record_measurements(vec![ram_batch(
        run,
        RSS_AT_LOAD_MB + peak,
        RSS_AT_LOAD_MB + *kept,
    )]);
    token.finish(WindowOutcome::Responded { oom: None });
    admission.earn_next_size();
    grant
}

/// Batches that ran below the size already kept peak at the kept level, not
/// at their own cost; counted, they would read as a large fixed part and a
/// small per-unit cost, and the next large grant would be booked far below
/// what it needs.
#[test]
fn batches_run_in_kept_memory_say_nothing_about_the_cost() {
    let ledger = host_with_ram(&[GPU], None, 256 * 1024);
    let (handle, admission) = gpu_replica(&ledger, "g/plateau", GPU, 41);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 150_000);
    let mut kept = 0;
    for run in [41, 82, 164, 328, 656, 334, 201, 454, 82, 476, 665] {
        assert_eq!(
            retained_window(&handle, &admission, run, &mut kept, true)
                .unit_budget
                .min(run),
            run
        );
    }
    // 24 750 MiB truly free beside the 35 250 kept.
    ledger.record_free_for_test(cpu::DEVICE_KEY, 24_750);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let need = RETAINED_INIT_MB + RETAINED_PER_UNIT_MB * token.grant().unit_budget;
    let booked = row(&ledger, "g/plateau").ram_booked_mb;
    assert!(
        booked >= need && booked <= need + RETAINED_INIT_MB,
        "extrapolating the last batch can add at most one fixed cost"
    );
    assert!(
        need <= kept + 24_750,
        "{need} MiB is more than is kept and free"
    );
}

/// The same holds inside one window: a batch running in memory an earlier
/// batch of the window kept is dropped.
#[test]
fn a_batch_in_memory_its_window_kept_is_dropped() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/in-window", GPU, item_cost(64));
    measure_ram_cost(&handle, &admission, 0, 50);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let resident = RSS_AT_LOAD_MB + 3_200;
    handle.lock().unwrap().record_measurements(vec![
        ram_batch(64, resident, resident),
        ram_batch(40, resident, resident),
    ]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(row(&ledger, "g/in-window").ram_mb_per_unit, Some(50.0));
}

/// Seeded runs of short and full windows, with other processes' usage moving,
/// under a worker that keeps what it peaked at from its first batch on, or
/// only its start-up: once the cost is measured, no grant books less than
/// its batch will add to the resident set.
#[test]
fn a_retaining_worker_is_never_under_booked() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    for (seed, retain) in (1..=8u64).map(|seed| (seed, seed % 2 == 1)) {
        let model = format!("g/retain-{seed}");
        let ledger = host(&[GPU], None);
        let (handle, admission) = cold_gpu_replica(&ledger, &model, GPU, item_cost(16));
        let mut rng = StdRng::seed_from_u64(seed);
        let mut kept = 0;
        for window in 0..40 {
            let others: u64 = rng.random_range(5_000..25_000);
            ledger.record_free_for_test(
                cpu::DEVICE_KEY,
                CPU_RAM_MB.saturating_sub(others + RSS_AT_LOAD_MB + kept),
            );
            let token = admission
                .request_grant(u64::MAX, None, 1, 0)
                .expect("granted");
            let units = token.grant().unit_budget;
            let booked = row(&ledger, &model).ram_booked_mb;
            let peak = kept.max(RETAINED_INIT_MB + RETAINED_PER_UNIT_MB * units);
            let charged = cpu_row(&ledger).charges_mb;
            if booked == 0 {
                // With no price yet, every unbooked window still has an
                // item cap. The worker can add at most this capped batch.
                let cap = u64::from(token.grant().user_cap_items.expect("cold cap"));
                assert!(units <= cap);
                let startup = if window == 0 { RETAINED_INIT_MB } else { 0 };
                assert!(RSS_AT_LOAD_MB + peak <= charged + startup + cap * RETAINED_PER_UNIT_MB);
            } else {
                // Include the complete peak above the recorded load level,
                // even when a previous window kept nearly all of it.
                let state = ledger.lock();
                let entry = &state.workers[&admission.worker_id()];
                let level = entry.ram_at_load_mb.unwrap();
                assert!(
                    booked.max(entry.ram_growth_mb())
                        >= (RSS_AT_LOAD_MB + peak).saturating_sub(level),
                    "seed {seed}, retain {retain}, window {window}: {units} units booked at {booked} MiB, peak {peak}, level {level}"
                );
                assert!(charged >= RSS_AT_LOAD_MB + peak);
            }
            drop(token);
            let run = if rng.random_bool(0.4) {
                rng.random_range(1..=units)
            } else {
                units
            };
            retained_window(&handle, &admission, run, &mut kept, retain);
        }
    }
}

/// Mix short queues and windows of three batches, including a stored
/// working size far above the cold samples. The worker may keep every
/// page buffer, trim them, or lose a MiB of baseline between batches.
/// Changing inputs can outrun the estimate. That miss has to fit in the
/// reserve of the actual host, even in a later batch of the same window.
#[test]
fn varying_page_costs_stay_within_the_actual_host_reserve() {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    const STARTUP: u64 = 700;
    const FIXED: u64 = 200;
    for total in [8 * 1024, 16 * 1024, 64 * 1024] {
        let reserve = cpu::ram_reserve_mb(total);
        for anchored in [false, true] {
            for mode in ["retain", "trim", "fall"] {
                for seed in 0..40 {
                    let profiles = anchored.then(|| {
                        Arc::new(FakeProfiles {
                            seed: Some(seeded_anchor(1_024, true)),
                            ..Default::default()
                        })
                    });
                    let ledger = host_with_ram(&[GPU], profiles, total);
                    let (handle, a) = cold_gpu_replica(&ledger, "g/mixed", GPU, item_cost(32));
                    let mut rng = StdRng::seed_from_u64(seed);
                    let others = rng.random_range(1_000..3_000);
                    let mut resident = RSS_AT_LOAD_MB;
                    let mut base = RSS_AT_LOAD_MB + STARTUP;
                    let mut largest = 0;
                    for window in 0..24 {
                        ledger.record_free_for_test(cpu::DEVICE_KEY, total - others - resident);
                        let queued = if rng.random_bool(0.4) {
                            rng.random_range(1..=4)
                        } else {
                            a.window_item_bound() as u64
                        };
                        let grant = a.request_grant(queued, None, 1, 0).unwrap();
                        let room = grant.grant().unit_budget;
                        let depth = queued.div_ceil(room).min(WINDOW_DEPTH_MULTIPLIER);
                        let charged = cpu_row(&ledger).charges_mb;
                        let mut batches = Vec::new();
                        for index in 0..depth {
                            let units = (queued - room * index).min(room);
                            largest = largest.max(units);
                            let pages = (0..units).map(|_| rng.random_range(45..=130)).sum::<u64>();
                            let before = resident;
                            let peak = before.max(base + FIXED + pages);
                            let excess = peak.saturating_sub(charged);
                            assert!(
                                excess < reserve && others + peak <= total,
                                "{total} MiB {mode} anchored={anchored} seed {seed} window {window}/{index} at {units}, peak {peak}, charged {charged}, excess {excess}, others {others}"
                            );
                            if mode == "fall" {
                                base -= 1;
                            }
                            resident = if mode == "retain" { peak } else { base };
                            batches.push(BatchMeasurement {
                                rss_before_mb: Some(before),
                                duration_ms: Some(
                                    units as f64 * 1000.0 / ladder_rate(&RISING, units),
                                ),
                                ..ram_batch(units, peak, resident)
                            });
                        }
                        handle.lock().unwrap().record_measurements(batches);
                        grant.finish(WindowOutcome::Responded { oom: None });
                        a.earn_next_size();
                    }
                    assert!(largest > 1, "the cap must allow growth");
                }
            }
        }
    }
}

/// A resident set that falls below its load level (load-time memory
/// released) lowers the baseline, so later batches still read their own
/// cost and the replica leaves its seed.
#[test]
fn a_resident_set_below_its_load_level_lowers_the_baseline() {
    const RELEASED: u64 = 1_500;
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/released", GPU, 64);
    cpu_free_to_book(&ledger, 45_000);
    let mut grants = Vec::new();
    for _ in 0..7 {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let units = token.grant().unit_budget;
        let low = RSS_AT_LOAD_MB - RELEASED;
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            units,
            low + RAM_PER_UNIT_MB * units,
            low,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
        admission.earn_next_size();
        grants.push(units);
    }
    assert_eq!(grants, [64, 128, 256, 512, 1_024, 2_048, 4_096]);
    assert_eq!(
        row(&ledger, "g/released").ram_mb_per_unit,
        Some(RAM_PER_UNIT_MB as f64)
    );
}

/// A release must survive a complete second batch before it lowers the
/// charge. A mid-window rebound in the pre-batch reading interrupts the
/// evidence even when both post-batch readings are low.
#[test]
fn a_confirmed_release_lowers_the_charge_but_a_rebound_does_not() {
    let ledger = host(&[GPU], None);
    let (handle, a) = gpu_replica(&ledger, "g/release", GPU, 64);
    cpu_free_to_book(&ledger, 3_000);
    let low = RSS_AT_LOAD_MB - 1_000;
    for (before, charge) in [
        (RSS_AT_LOAD_MB, RSS_AT_LOAD_MB),
        (RSS_AT_LOAD_MB, RSS_AT_LOAD_MB),
        (low, low),
    ] {
        let grant = a.request_grant(16, None, 1, 0).unwrap();
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![BatchMeasurement {
                rss_before_mb: Some(before),
                ..ram_batch(16, before + 160, low)
            }]);
        grant.finish(WindowOutcome::Responded { oom: None });
        let cpu = cpu_row(&ledger);
        assert_eq!(cpu.footprints_mb, low);
        assert_eq!(cpu.charges_mb, charge);
        assert_eq!(cpu.headroom_mb, 3_000 + RSS_AT_LOAD_MB - charge);
    }
}

/// A resident set that dips below its load level and comes back with the
/// next batch (pages reclaimed under pressure) lowers the sample baseline but
/// not the replica's own credit: no grant needs more new RAM than is free.
#[test]
fn a_transient_dip_below_the_load_level_does_not_over_commit() {
    const INIT: u64 = 1_000;
    /// Host RAM free beyond the replica's resident set at load.
    const BEYOND_LOAD: u64 = 8_000;
    for dip in [500, 1_500] {
        let model = format!("g/dip-{dip}");
        let ledger = host(&[GPU], None);
        let (handle, admission) = gpu_replica(&ledger, &model, GPU, 64);
        let mut resident = RSS_AT_LOAD_MB;
        for window in 0..12 {
            let free = RSS_AT_LOAD_MB + BEYOND_LOAD - resident;
            ledger.record_free_for_test(cpu::DEVICE_KEY, free);
            let token = admission
                .request_grant(u64::MAX, None, 1, 0)
                .expect("granted");
            let units = token.grant().unit_budget;
            let peak = RSS_AT_LOAD_MB + INIT + RAM_PER_UNIT_MB * units;
            // From the third window on, three sizes (the setup's item
            // included) have measured the cost.
            if window >= 2 {
                assert!(
                    peak - resident <= free,
                    "dip {dip}, window {window}: {units} units need {} MiB, {free} free",
                    peak - resident
                );
            }
            let after = RSS_AT_LOAD_MB + INIT - if window == 4 { dip } else { 0 };
            handle
                .lock()
                .unwrap()
                .record_measurements(vec![ram_batch(units, peak, after)]);
            token.finish(WindowOutcome::Responded { oom: None });
            resident = after;
        }
    }
}

/// A cheaper window at a size already measured does not replace the
/// costlier one: the booking still covers the costliest input measured.
#[test]
fn the_costliest_batch_at_a_size_is_kept() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/costliest", GPU, item_cost(64));
    measure_ram_cost(&handle, &admission, 0, 55);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    for (run, per_unit) in [(64, 55), (128, 55), (64, 45), (128, 45)] {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let peak = RSS_AT_LOAD_MB + per_unit * run;
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![ram_batch(run, peak, RSS_AT_LOAD_MB)]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    assert_eq!(row(&ledger, "g/costliest").ram_mb_per_unit, Some(55.0));
}

/// A rare expensive input survives occasional cheaper batches, but it
/// must not pin the worker forever. The obsolete size may itself be
/// unreachable under the old estimate. Verify both cases across a restart.
#[test]
fn stale_ram_peaks_retire_even_if_the_old_size_cannot_be_reached() {
    const MODEL: &str = "g/stale";
    for (next_size, repeat) in [(64, false), (32, false), (64, true)] {
        let root = tempfile::tempdir().unwrap();
        let ledger = restart_host(&root);
        let (handle, a) = cold_gpu_replica(&ledger, MODEL, GPU, item_cost(64));
        measure_ram_cost(&handle, &a, 0, RAM_PER_UNIT_MB);
        let run = |sizes: &[(u64, u64)]| {
            let token = a.request_grant(u64::MAX, None, 1, 0).unwrap();
            let batches = sizes
                .iter()
                .map(|&(u, d)| ram_batch(u, RSS_AT_LOAD_MB + d, RSS_AT_LOAD_MB))
                .collect();
            handle.lock().unwrap().record_measurements(batches);
            token.finish(WindowOutcome::Responded { oom: None });
        };
        run(&[(64, 6_400)]);
        let cheap = (next_size, next_size * RAM_PER_UNIT_MB);
        run(&vec![cheap; FIT_RING - 1]);
        assert!(row(&ledger, MODEL).ram_mb_per_unit.unwrap() >= 100.0);
        if repeat {
            run(&[(64, 6_400)]);
        }
        run(&[cheap]);
        let expected = row(&ledger, MODEL).ram_mb_per_unit.unwrap();
        if repeat {
            assert!(expected >= 100.0);
        } else {
            assert_eq!(expected, RAM_PER_UNIT_MB as f64, "size {next_size}");
        }
        drop(a);
        drop(ledger);
        let restarted = restart_host(&root);
        let (_, _a) = cold_gpu_replica(&restarted, MODEL, GPU, item_cost(64));
        assert_eq!(row(&restarted, MODEL).ram_mb_per_unit, Some(expected));
    }
}

/// A cheap batch that reuses the whole resident allocation leaves no
/// larger RSS peak. It still proves that this many units can run. A
/// stored GPU anchor must neither bypass the first steps nor freeze them.
#[test]
fn retained_memory_allows_growth_after_a_batch_with_no_new_peak() {
    let profiles = Arc::new(FakeProfiles {
        seed: Some(seeded_anchor(1_024, true)),
        ..Default::default()
    });
    let ledger = host(&[GPU], Some(profiles));
    let (handle, a) = cold_gpu_replica(&ledger, "g/retained", GPU, item_cost(4));
    cpu_free_to_book(&ledger, 45_000);
    for (units, peak, after) in [
        (1, 10, 0),
        (2, 20, 0),
        (4, 40, 40),
        (8, 40, 40),
        (16, 40, 40),
    ] {
        let grant = a.request_grant(u64::MAX, None, 1, 0).unwrap();
        assert_eq!(grant.grant().unit_budget, units);
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            units,
            RSS_AT_LOAD_MB + peak,
            RSS_AT_LOAD_MB + after,
        )]);
        grant.finish(WindowOutcome::Responded { oom: None });
    }
    assert_eq!(row(&ledger, "g/retained").unit_budget, 32);
}

/// The taller RSS peak after a larger trial was real memory. Preserve
/// it for the next window, then let sustained cheaper batches reverse
/// the overestimate without waiting for a process restart.
#[test]
fn a_high_peak_after_a_larger_trial_expires_only_after_cheaper_work() {
    let ledger = host(&[GPU], None);
    let (handle, a) = gpu_replica(&ledger, "g/down", GPU, 128);
    cpu_free_to_book(&ledger, 45_000);
    let run = |units, peak, count| {
        let token = a.request_grant(units, None, 1, 0).unwrap();
        handle.lock().unwrap().record_measurements(
            (0..count)
                .map(|_| ram_batch(units, RSS_AT_LOAD_MB + peak, RSS_AT_LOAD_MB))
                .collect(),
        );
        token.finish(WindowOutcome::Responded { oom: None });
    };
    let price = || {
        let _grant = a.request_grant(64, None, 1, 0).unwrap();
        row(&ledger, "g/down").ram_booked_mb
    };
    run(64, 640, 1);
    let before = price();
    run(128, 1_280, 1);
    run(64, 1_216, 1);
    assert!(price() >= 1_216);
    run(64, 640, FIT_RING - 1);
    assert!(price() >= 1_216);
    run(64, 640, 1);
    assert_eq!(price(), before);
}

/// Cheaper observations before an allocation failure cannot retire a
/// higher peak as soon as the first successful retry arrives.
#[test]
fn a_host_allocation_failure_invalidates_pending_peak_retirement() {
    let ledger = host(&[GPU], None);
    let (handle, a) = gpu_replica(&ledger, "g/retry-age", GPU, 64);
    cpu_free_to_book(&ledger, 45_000);
    let run = |batches| {
        let token = a.request_grant(64, None, 1, 0).unwrap();
        handle.lock().unwrap().record_measurements(batches);
        token.finish(WindowOutcome::Responded { oom: None });
    };
    let cheap = || ram_batch(64, RSS_AT_LOAD_MB + 640, RSS_AT_LOAD_MB);
    run(vec![ram_batch(64, RSS_AT_LOAD_MB + 6_400, RSS_AT_LOAD_MB)]);
    run((0..FIT_RING - 1).map(|_| cheap()).collect());
    let key = ("g/retry-age".to_owned(), GPU.to_owned());
    assert_eq!(
        ledger.lock().calibration[&key].ram_cheaper[&64].count,
        FIT_RING - 1
    );
    run(vec![host_failure(64)]);
    assert!(ledger.lock().calibration[&key].ram_cheaper.is_empty());
    assert!(row(&ledger, "g/retry-age").ram_mb_per_unit.unwrap() >= 100.0);
}

/// A concurrent read is already gathering a new value for this device.
/// Starting another host query here would race its result.
#[test]
fn a_host_read_in_flight_prevents_a_second_probe() {
    let ledger = host(&[GPU], None);
    ledger.install_probe_stub(None);
    ledger
        .lock()
        .gpus
        .get_mut(cpu::DEVICE_KEY)
        .unwrap()
        .refreshing = true;
    ledger.refresh_host_ram_now(cpu::DEVICE_KEY);
    assert_eq!(ledger.probe_calls(), 0);
}

/// A failed host read is not retried at every grant: it backs off like the
/// probe.
#[test]
fn a_failed_host_read_backs_off() {
    let ledger = host(&[GPU], None);
    let (_handle, admission) = gpu_replica(&ledger, "g/unreadable", GPU, 8);
    ledger.install_probe_stub(None);
    drop(admission.request_grant(u64::MAX, None, 1, 0));
    drop(admission.request_grant(u64::MAX, None, 1, 0));
    assert_eq!(ledger.probe_calls(), 1);
}

/// While its batches grow no host RAM the cost stays unknown: each window
/// doubles the items per batch (1, 2, 4, …, the user's cap still applying),
/// books nothing and keeps the seed's unit budget, even where a profile lets
/// the GPU side start far higher. The first batch that grows RAM prices the
/// next window.
#[test]
fn the_item_cap_doubles_until_a_batch_grows_host_ram() {
    let profiles = Arc::new(FakeProfiles {
        seed: Some(seeded_anchor(1_024, true)),
        ..FakeProfiles::default()
    });
    let ledger = host(&[GPU], Some(profiles));
    let (handle, admission) = cold_gpu_replica(&ledger, "g/ungrown", GPU, item_cost(64));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let mut caps = Vec::new();
    for grows in [false, false, false, true] {
        let items = item_bound(&admission);
        let token = admission.request_grant(64, Some(3), 1, 0).expect("granted");
        let grant = *token.grant();
        assert_eq!(
            grant.unit_budget,
            u64::from(grant.user_cap_items.expect("capped")),
            "one item, one unit"
        );
        let row_now = row(&ledger, "g/ungrown");
        assert_eq!(
            (row_now.ram_booked_mb, row_now.ram_ceiling_binding),
            (0, false)
        );
        let ran = u64::from(grant.user_cap_items.expect("capped"));
        caps.push((items, ran));
        let peak = RSS_AT_LOAD_MB + if grows { RAM_PER_UNIT_MB * ran } else { 0 };
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![ram_batch(ran, peak, RSS_AT_LOAD_MB)]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    assert_eq!(caps, [(1, 1), (2, 2), (4, 3), (8, 3)]);
    // One size measured: the cap goes on, now booked and at most twice that
    // size, until a second size.
    assert_eq!(item_bound(&admission), 16);
    let capped = ram_window(&handle, &admission);
    assert_eq!((capped.unit_budget, capped.user_cap_items), (6, Some(16)));
    assert_eq!(item_bound(&admission), usize::MAX);
    let next = ram_window(&handle, &admission);
    assert_eq!((next.unit_budget, next.user_cap_items), (1_024, None));
    assert_eq!(row(&ledger, "g/ungrown").max_units_measured, 1_024);
}

/// A replica's first window after load runs one item and books nothing; what
/// it keeps is start-up memory, in the load level, not a cost. The next runs
/// two items, still unbooked, and prices the one after, which the ramp sizes
/// from the profile's anchor, not from the capped windows.
#[test]
fn the_first_window_after_load_is_a_single_item() {
    const INIT: u64 = 700;
    let profiles = Arc::new(FakeProfiles {
        seed: Some(seeded_anchor(1_024, true)),
        ..FakeProfiles::default()
    });
    let ledger = host(&[GPU], Some(profiles));
    let (handle, admission) = cold_gpu_replica(&ledger, "g/first", GPU, item_cost(8));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let before = row(&ledger, "g/first");

    assert_eq!(item_bound(&admission), 1);
    // One request of 64 items with a batch cap of 64: batches of one, its GPU
    // reservation the seed's.
    let token = admission
        .request_grant(64, Some(64), 1, 0)
        .expect("granted");
    assert_eq!(
        (token.grant().unit_budget, token.grant().user_cap_items),
        (1, Some(1)),
        "one item, one unit"
    );
    assert!(!token.grant().squeezed, "the next window is sized as usual");
    let first = row(&ledger, "g/first");
    assert_eq!((first.ram_booked_mb, first.ram_ceiling_binding), (0, false));
    // Start-up growth stays resident after the batch.
    let resident = RSS_AT_LOAD_MB + INIT;
    handle.lock().unwrap().record_measurements(vec![ram_batch(
        1,
        resident + RAM_PER_UNIT_MB,
        resident,
    )]);
    token.finish(WindowOutcome::Responded { oom: None });
    let after = row(&ledger, "g/first");
    assert_eq!(after.ram_mb_per_unit, None, "start-up is no cost");

    assert_eq!(item_bound(&admission), 2);
    assert_eq!(
        admission.window_item_bound(),
        6,
        "three batches of two, not three of the anchor's 1 024 units"
    );
    // A window that holds less than the cap is sized by what it holds.
    let short = admission.request_grant(1, None, 1, 0).expect("granted");
    assert_eq!(
        (short.grant().unit_budget, short.grant().user_cap_items),
        (1, Some(2))
    );
    drop(short);
    let token = admission.request_grant(64, None, 1, 0).expect("granted");
    assert_eq!(token.grant().user_cap_items, Some(2));
    assert_eq!(row(&ledger, "g/first").ram_booked_mb, 0);
    handle.lock().unwrap().record_measurements(vec![ram_batch(
        2,
        resident + 2 * RAM_PER_UNIT_MB,
        resident,
    )]);
    token.finish(WindowOutcome::Responded { oom: None });
    let after = row(&ledger, "g/first");
    assert_eq!(ramp_state(&after), ramp_state(&before));
    assert_eq!(after.max_units_measured, 1_024, "the profile's anchor");
    // One size: the two items' growth over the one beyond the first.
    assert_eq!(after.ram_mb_per_unit, Some(2.0 * RAM_PER_UNIT_MB as f64));

    // One size measured: the next is item-capped still, now booked.
    assert_eq!(admission.window_item_bound(), 12);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    assert_eq!(
        (token.grant().unit_budget, token.grant().user_cap_items),
        (4, Some(4))
    );
    // The measured pair already included one item's retained memory.
    // Extend its 20 MiB by another 20 for each additional item.
    assert_eq!(row(&ledger, "g/first").ram_booked_mb, 20 + 2 * 20);
    drop(token);
    let third = ram_window_kept(&handle, &admission, INIT);
    assert_eq!(third.unit_budget, 4);
    assert_eq!(admission.window_item_bound(), usize::MAX);
    let fourth = ram_window_kept(&handle, &admission, INIT);
    assert_eq!(fourth.unit_budget, 1_024, "the ramp's own size");
    assert_eq!(
        row(&ledger, "g/first").ram_mb_per_unit,
        Some(RAM_PER_UNIT_MB as f64)
    );
}

/// [`ram_window`]'s single batch over `kept_mb` of start-up growth that stays
/// resident; the booking is checked while the grant is held.
fn ram_window_kept(handle: &TelemetryHandle, admission: &Admission, kept_mb: u64) -> Grant {
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    let grant = *token.grant();
    let units = grant.unit_budget;
    let resident = RSS_AT_LOAD_MB + kept_mb;
    handle.lock().unwrap().record_measurements(vec![ram_batch(
        units,
        resident + RAM_PER_UNIT_MB * units,
        resident,
    )]);
    token.finish(WindowOutcome::Responded { oom: None });
    grant
}

/// A model whose first call loads far more than its batches use (8 900 MiB
/// of libraries and kernels, 90 MiB per unit) on a host with a few GB to
/// spare: the start-up joins the load level, so the ceiling is room / 90
/// within six windows, not held at one unit by start-up priced per unit. A
/// second one-item window (a short queue) measures nothing and does not
/// double the item cap.
#[test]
fn start_up_memory_does_not_hold_a_small_host_at_one_unit() {
    const STARTUP: u64 = 8_900;
    const PER_UNIT: u64 = 90;
    let profiles = Arc::new(FakeProfiles {
        seed: Some(seeded_anchor(1_024, true)),
        ..FakeProfiles::default()
    });
    let ledger = host_with_ram(&[GPU], Some(profiles), 24 * 1024);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/startup", GPU, item_cost(32));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 16_000);
    let level = RSS_AT_LOAD_MB + STARTUP;
    let mut grants = Vec::new();
    for window in 0..8 {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let grant = *token.grant();
        let units = grant
            .unit_budget
            .min(grant.user_cap_items.map_or(u64::MAX, u64::from))
            .min(if window == 1 { 1 } else { u64::MAX });
        let booked = row(&ledger, "g/startup").ram_booked_mb;
        if window > 3 {
            assert!(booked >= PER_UNIT * units, "window {window}: {booked} MiB");
        }
        let before = if window == 0 { RSS_AT_LOAD_MB } else { level };
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            units,
            before.max(level) + PER_UNIT * units,
            level,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
        grants.push(units);
    }
    let ceiling = ledger.headroom_mb(cpu::DEVICE_KEY) / PER_UNIT;
    assert!(ceiling > 1);
    assert_eq!(
        grants[..4],
        [1, 1, 2, 4],
        "item-capped: unbooked, then booked"
    );
    assert_eq!(grants[4], 39, "extrapolating the four-unit observation");
    assert_eq!(grants[5..], [ceiling; 3], "{grants:?}");
    let startup = row(&ledger, "g/startup");
    assert_eq!(startup.ram_mb_per_unit, Some(PER_UNIT as f64));
    assert!(startup.ram_ceiling_binding);
}

/// A stored fixed price above the card's room lets a new process run one item
/// at a time, still inside its item cap. What those items take corrects it.
#[test]
fn a_stored_price_far_too_high_is_corrected_inside_the_item_cap() {
    let sample = |units| FitSample {
        units,
        delta_mb: 30_000 + 10 * units,
    };
    let profiles = Arc::new(FakeProfiles {
        seed: Some(ProfileSeed {
            ring: [1, 2, 4].map(sample).to_vec(),
            ..seeded_anchor(128, true)
        }),
        ..FakeProfiles::default()
    });
    let ledger = host_with_cards(&[GPU], 36_000, Some(profiles), CPU_RAM_MB);
    cpu_free_to_book(&ledger, 40_000);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/stale", GPU, item_cost(64));
    push_memory(&handle, 25_000, 0);
    let budgets: Vec<u64> = (0..6)
        .map(|_| {
            let items = admission.window_item_bound().min(12);
            let token = admission
                .request_grant(items as u64, None, 1, 0)
                .expect("granted");
            let budget = token.grant().unit_budget;
            let grown = RSS_AT_LOAD_MB + RAM_PER_UNIT_MB * budget;
            let batch = ram_batch(budget, grown, RSS_AT_LOAD_MB);
            let batches = vec![batch; items / budget as usize];
            handle.lock().unwrap().record_measurements(batches);
            token.finish(WindowOutcome::Responded { oom: None });
            budget
        })
        .collect();
    assert_eq!(budgets[..2], [1, 1]);
    assert!(budgets[5] > 1, "{budgets:?}");
}

/// On a small host a short window does not double the item cap, and a run
/// of them does not end it while the cost is unknown: no window adds more
/// than the RAM left after start-up.
#[test]
fn a_short_window_does_not_double_the_item_cap() {
    const STARTUP: u64 = 8_900;
    const PER_UNIT: u64 = 650;
    for (short, expected) in [(1, &[1, 1, 2][..]), (5, &[1, 1, 1, 1, 1, 1, 2][..])] {
        let profiles = Arc::new(FakeProfiles {
            seed: Some(seeded_anchor(1_024, true)),
            ..FakeProfiles::default()
        });
        let ledger = host_with_ram(&[GPU], Some(profiles), 16 * 1024);
        let (handle, admission) = cold_gpu_replica(&ledger, "g/short", GPU, item_cost(32));
        ledger.record_free_for_test(cpu::DEVICE_KEY, 14_000);
        let level = RSS_AT_LOAD_MB + STARTUP;
        let mut grants = Vec::new();
        for window in 0..10 {
            let room = ledger.headroom_mb(cpu::DEVICE_KEY);
            let token = admission
                .request_grant(u64::MAX, None, 1, 0)
                .expect("granted");
            let grant = *token.grant();
            let units = grant
                .unit_budget
                .min(grant.user_cap_items.map_or(u64::MAX, u64::from))
                .min(if window == 0 || window > short {
                    u64::MAX
                } else {
                    1
                });
            if window > 0 {
                assert!(
                    PER_UNIT * units <= room,
                    "{short} short, window {window}: {units} units, {room} MiB"
                );
            }
            let before = if window == 0 { RSS_AT_LOAD_MB } else { level };
            handle.lock().unwrap().record_measurements(vec![ram_batch(
                units,
                before.max(level) + PER_UNIT * units,
                level,
            )]);
            token.finish(WindowOutcome::Responded { oom: None });
            grants.push(units);
        }
        assert_eq!(grants[..expected.len()], *expected, "{grants:?}");
    }
}

/// Variable input cost under a worker that keeps what it peaked at: a costly
/// first page stays in the load level, and the next window's cheaper pages
/// read almost no cost. That estimate prices only an item-capped window,
/// whose shortfall is at most its own pages; the second size gives the slope,
/// and no later window books less than its pages add, none costing more than
/// one measured.
#[test]
fn a_costly_first_input_under_retention_costs_at_most_a_capped_batch() {
    const STARTUP: u64 = 700;
    const COSTLIEST: u64 = 650;
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/pages", GPU, item_cost(16));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let mut kept = 0;
    for window in 0..8 {
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        let grant = *token.grant();
        let pages = grant
            .unit_budget
            .min(grant.user_cap_items.map_or(u64::MAX, u64::from));
        let cost: u64 = match window {
            0 => COSTLIEST,
            1 => 300 + 360,
            _ => 460 * pages,
        };
        let peak = kept.max(STARTUP + cost);
        let need = peak - kept;
        let booked = row(&ledger, "g/pages").ram_booked_mb;
        if booked > 0 {
            let allowed = if grant.user_cap_items.is_some() {
                COSTLIEST * pages
            } else {
                0
            };
            assert!(
                booked + allowed >= need,
                "window {window}: {pages} pages booked at {booked} MiB, need {need}"
            );
        }
        kept = peak;
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            pages,
            RSS_AT_LOAD_MB + peak,
            RSS_AT_LOAD_MB + kept,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
        admission.earn_next_size();
    }
    assert!(
        row(&ledger, "g/pages").unit_budget >= 64,
        "the ramp goes on"
    );
}

/// A replica loaded after the cost is known books the start-up memory the
/// first replica's first batch kept on top of the fixed part, until its own
/// first batch has run.
#[test]
fn a_reload_books_the_start_up_its_first_batch_adds() {
    const STARTUP: u64 = 700;
    const FIXED: u64 = 100;
    let ledger = host(&[GPU], None);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let level = RSS_AT_LOAD_MB + STARTUP;
    let (handle, admission) = cold_gpu_replica(&ledger, "g/restart", GPU, item_cost(8));
    for units in [1, 2, 4] {
        let token = admission.request_grant(units, None, 1, 0).expect("granted");
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            units,
            level + FIXED + RAM_PER_UNIT_MB * units,
            level,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
        admission.earn_next_size();
    }
    // Two sizes: 100 MiB fixed, 10 per unit.
    assert_eq!(item_bound(&admission), usize::MAX);
    drop(admission);

    let (handle, admission) = cold_gpu_replica(&ledger, "g/restart", GPU, item_cost(8));
    let token = admission.request_grant(8, None, 1, 0).expect("granted");
    assert_eq!(
        row(&ledger, "g/restart").ram_booked_mb,
        // The last measured four units used 140 MiB above startup.
        // Another four may grow by as much as 140 / (4 - 1) apiece.
        STARTUP + 140 + (4 * 140u64).div_ceil(3)
    );
    assert_eq!(token.grant().ram_fixed_mb, FIXED + STARTUP);
    // It keeps 80 MiB beyond the start-up: growth it may reuse, not load level.
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![ram_batch(8, level + 180, level + 80)]);
    token.finish(WindowOutcome::Responded { oom: None });
    let token = admission.request_grant(8, None, 1, 0).expect("granted");
    // The first batch paid startup. Its peak alone cannot show what
    // eight ordinary items need, so keep extrapolating from four.
    let booked = 140 + (4 * 140u64).div_ceil(3);
    assert_eq!(row(&ledger, "g/restart").ram_booked_mb, booked, "started");
    assert_eq!(token.grant().ram_fixed_mb, FIXED - 80);
    assert_eq!(token.grant().ram_mb, booked - 80);
    assert_eq!(cpu_row(&ledger).charges_mb, level + 80 + (booked - 80));
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![ram_batch(8, level + 180, level + 80)]);
    token.finish(WindowOutcome::Responded { oom: None });
    let measured = admission.request_grant(8, None, 1, 0).expect("granted");
    assert_eq!(
        row(&ledger, "g/restart").ram_booked_mb,
        FIXED + 8 * RAM_PER_UNIT_MB
    );
    assert_eq!(measured.grant().ram_mb, FIXED + 8 * RAM_PER_UNIT_MB - 80);
}

fn restart_host(root: &tempfile::TempDir) -> Arc<VramLedger> {
    let store = CalibrationStore::with_debounce(
        StorePaths {
            shipped_dirs: Vec::new(),
            local_path: root.path().join("inferio/calibration.toml"),
        },
        StoreEnv {
            platform: "linux".to_owned(),
            backend: "cuda".to_owned(),
            generator: "panoptikon test".to_owned(),
        },
        Duration::ZERO,
    );
    let ledger = host_with_cards(&[GPU], 200_000, Some(store), CPU_RAM_MB);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    ledger
}

/// A fitted working size is safe on the original inputs. When the cost
/// doubles and kills a booked worker, restarting before the retry must
/// leave enough room for the first new measurement, just like a warm retry.
#[test]
fn restart_after_a_booked_death_does_not_repeat_the_failed_batch() {
    const MODEL: &str = "g/death";
    let root = tempfile::tempdir().unwrap();
    let load = |ledger: &Arc<VramLedger>| cold_gpu_replica(ledger, MODEL, GPU, item_cost(8));
    {
        let ledger = restart_host(&root);
        let (handle, admission) = load(&ledger);
        measure_ram_cost(&handle, &admission, 0, RAM_PER_UNIT_MB);
        for _ in 0..12 {
            window_at_the_rate(&handle, &admission, |units| units.min(8) as f64);
            if row(&ledger, MODEL).knee_is_local {
                break;
            }
        }
        ledger.profiles.as_ref().unwrap().flush();
    }
    let ledger = restart_host(&root);
    let (_handle, admission) = load(&ledger);
    let working = row(&ledger, MODEL).knee_units.unwrap();
    assert_eq!(working, 8);
    let room = working * RAM_PER_UNIT_MB * 3 / 2;
    cpu_free_to_book(&ledger, room);
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, working);
    assert!(token.grant().ram_mb > 0);
    token.finish(WindowOutcome::WorkerDied);
    drop(admission);
    ledger.profiles.as_ref().unwrap().flush();
    let heavier = 2 * RAM_PER_UNIT_MB;
    for retry in [restart_host(&root), ledger] {
        let (handle, admission) = load(&retry);
        cpu_free_to_book(&retry, room);
        let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
        let units = token.grant().unit_budget;
        assert!(
            units == working / 2 && units * heavier <= room,
            "retry {units} at {heavier} MiB per unit exceeds {room} MiB (clean start {working})"
        );
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            units,
            RSS_AT_LOAD_MB + units * heavier,
            RSS_AT_LOAD_MB,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    // More room allows a full retry. Even a flush during the trial must
    // retain the smaller limit until the second confirmation.
    let restart_limit = || {
        let fresh = restart_host(&root);
        let (_handle, _admission) = load(&fresh);
        row(&fresh, MODEL).death_cap_units
    };
    let retry = restart_host(&root);
    let (handle, admission) = load(&retry);
    for _ in 0..RETEST_WINDOWS {
        assert_eq!(ram_window(&handle, &admission).unit_budget, working / 2);
    }
    assert_eq!(ram_window(&handle, &admission).unit_budget, working);
    assert_eq!(restart_limit(), Some(working / 2));
    assert_eq!(ram_window(&handle, &admission).unit_budget, working);
    assert_eq!(restart_limit(), None);
}

/// A fresh store and ledger resume the RAM cost, including a peak that
/// changed only host RAM, and charge the new replica's own resident set.
#[test]
fn a_restart_reprices_host_ram_and_books_startup_on_the_first_grant() {
    const STARTUP: u64 = 700;
    const MODEL: &str = "g/restart";
    let root = tempfile::tempdir().unwrap();
    let restart = || restart_host(&root);
    let key = (MODEL.to_owned(), GPU.to_owned());
    let before = {
        let ledger = restart();
        let (handle, admission) = cold_gpu_replica(&ledger, MODEL, GPU, item_cost(8));
        let level = RSS_AT_LOAD_MB + STARTUP;
        for (units, growth) in [(1, 110), (2, 120), (4, 140), (4, 160)] {
            let token = admission.request_grant(units, None, 1, 0).unwrap();
            let mut batch = ram_batch(units, level + growth, level);
            if growth == 160 {
                // No GPU measurement to trigger persistence on this window.
                batch.peak_allocated_mb = None;
            }
            handle.lock().unwrap().record_measurements(vec![batch]);
            token.finish(WindowOutcome::Responded { oom: None });
            admission.earn_next_size();
            if units == 2 {
                // One size can price a capped batch only. Its price depends
                // on the first batch's size and the memory it kept.
                let partial = restart();
                let (_handle, replica) = cold_gpu_replica(&partial, MODEL, GPU, item_cost(8));
                assert_eq!(item_bound(&replica), 1);
                let cost = partial.lock().calibration[&key].ram_cost.clone().unwrap();
                assert_eq!(cost.mb_per_unit, 120.0);
                assert!(!cost.fitted);
            }
        }
        let cost = ledger.lock().calibration[&key].ram_cost.clone().unwrap();
        assert_eq!((cost.fixed_mb, cost.mb_per_unit), (80.0, 20.0));
        cost
    };
    let ledger = restart();
    let (_handle, admission) = cold_gpu_replica(&ledger, MODEL, GPU, item_cost(8));
    assert_eq!(item_bound(&admission), usize::MAX);
    assert_eq!(cpu_row(&ledger).charges_mb, RSS_AT_LOAD_MB);
    {
        let state = ledger.lock();
        let cal = &state.calibration[&key];
        assert_eq!(cal.ram_cost.as_ref(), Some(&before));
        assert_eq!((cal.ram_startup_mb, cal.ram_first_units), (STARTUP, 1));
    }
    // Exactly enough for eight items at yesterday's price. Leave room
    // above the reserve for a costlier first window on the new inputs.
    cpu_free_to_book(&ledger, STARTUP + before.booking_mb(8));
    let token = admission.request_grant(8, None, 1, 0).unwrap();
    assert_eq!(token.grant().unit_budget, 7);
    assert_eq!(token.grant().ram_fixed_mb, STARTUP + 80);
    assert_eq!(
        row(&ledger, MODEL).ram_booked_mb,
        STARTUP + before.booking_mb(7)
    );
}

/// Two replicas starting cold at once each measure their first batch: the
/// largest start-up and first batch are what later samples and reloads use.
#[test]
fn the_largest_first_batch_of_two_cold_replicas_is_recorded() {
    let ledger = host(&[GPU], None);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let pixels = CostDimension {
        unit: CostUnit::Pixel,
        aggregation: Some(CostAggregation::Sum),
        epoch: 1,
        seed_units: Some(8_000_000),
        opening_units: None,
        degraded: false,
        canvas_pixels: None,
        max_tokens: None,
    };
    let (a, a_admission) = cold_gpu_replica(&ledger, "g/twin", GPU, pixels);
    let (b, b_admission) = cold_gpu_replica(&ledger, "g/twin", GPU, pixels);
    for (handle, admission, image, kept) in [
        (&a, &a_admission, 2_000_000u64, 900u64),
        (&b, &b_admission, 1_000_000, 700),
    ] {
        let token = admission.request_grant(image, None, 1, 0).expect("granted");
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![BatchMeasurement {
                items: Some(1),
                ..ram_batch(image, RSS_AT_LOAD_MB + kept, RSS_AT_LOAD_MB + kept)
            }]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    let state = ledger.lock();
    let cal = &state.calibration[&("g/twin".to_owned(), GPU.to_owned())];
    assert_eq!((cal.ram_startup_mb, cal.ram_first_units), (900, 2_000_000));
}

/// A pixel-priced replica's single-item window holds one image per batch:
/// its unit budget is the image's pixels, not one pixel.
#[test]
fn a_pixel_priced_single_item_window_is_one_image() {
    const IMAGE: u64 = 1_048_576;
    let cost = CostDimension {
        unit: CostUnit::Pixel,
        aggregation: Some(CostAggregation::Sum),
        epoch: 1,
        seed_units: Some(2_000_000),
        opening_units: None,
        degraded: false,
        canvas_pixels: Some(IMAGE as u32),
        max_tokens: None,
    };
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/pixels", GPU, cost);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let grant = single_item_window(&handle, &admission, IMAGE, 50);
    assert_eq!(grant.unit_budget, IMAGE);
    assert!(grant.mb > 0, "the GPU side reserves for the image");

    // Two such images fill the seed, but have no measured price yet.
    // Keep an item cap even if the next images are smaller.
    let (handle, admission) = cold_gpu_replica(&ledger, "g/pixels-flat", GPU, cost);
    let token = admission.request_grant(IMAGE, None, 1, 0).expect("granted");
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            items: Some(1),
            ..ram_batch(IMAGE, RSS_AT_LOAD_MB, RSS_AT_LOAD_MB)
        }]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(item_bound(&admission), 2);
}

/// A cold replica with a RAM side, alone on a card with `room_mb` for its
/// batches: wd-vit on an AMD card unless changed (base 554 MiB, seed 64,
/// 82 MiB per unit).
struct ColdRun {
    room_mb: u64,
    seed: u32,
    /// GPU MiB a batch allocates per unit; the pool is kept.
    per_unit_mb: u64,
    /// GPU MiB only the replica's first batch allocates.
    first_only_mb: u64,
    profile: Option<ProfileSeed>,
}

impl ColdRun {
    fn beside(room_mb: u64) -> Self {
        Self {
            room_mb,
            seed: 64,
            per_unit_mb: 82,
            first_only_mb: 0,
            profile: None,
        }
    }

    /// `windows` windows under a full queue, at `rate(units)` units/s. Host
    /// RAM is plentiful and handed back after each batch. The single-item
    /// window holds one batch, the others [`WINDOW_DEPTH_MULTIPLIER`]. A
    /// batch that needs more than the room is out of memory: it panics.
    fn run(self, windows: usize, rate: impl Fn(u64) -> f64) -> Ran {
        const BASE_MB: u64 = 554;
        let profiles = Arc::new(FakeProfiles {
            seed: self.profile,
            ..FakeProfiles::default()
        });
        let ledger = host_with_cards(
            &[GPU],
            BASE_MB + self.room_mb,
            Some(Arc::clone(&profiles)),
            CPU_RAM_MB,
        );
        let handle = with_rss(loaded_on(GPU, Some(BASE_MB), Some(0)));
        let admission = ledger
            .register_worker("g/cold", item_cost(self.seed), &handle, Some(GPU))
            .expect("admitted on its card");
        admission.note_remaining_items(Some(u64::MAX));
        cpu_free_to_book(&ledger, 45_000);
        let mut pool = 0;
        let mut first_only = self.first_only_mb;
        let mut ran = Vec::new();
        for window in 0..windows {
            ledger.record_free_for_test(GPU, self.room_mb - pool);
            let token = admission
                .request_grant(u64::MAX, None, 1, 0)
                .expect("granted");
            let grant = *token.grant();
            assert!(
                !row(&ledger, "g/cold").ram_ceiling_binding,
                "window {window}: host RAM is plentiful"
            );
            let units = grant
                .unit_budget
                .min(grant.user_cap_items.map_or(u64::MAX, u64::from));
            let batches = match grant.user_cap_items {
                Some(1) => 1,
                _ => WINDOW_DEPTH_MULTIPLIER,
            };
            let measurements = (0..batches)
                .map(|_| {
                    let need = self.per_unit_mb * units + std::mem::take(&mut first_only);
                    assert!(
                        need <= self.room_mb,
                        "window {window}: {units} units need {need} MiB, out of memory: {ran:?}"
                    );
                    let before = pool;
                    pool = pool.max(need);
                    BatchMeasurement {
                        reserved_before_mb: Some(before),
                        reserved_after_mb: Some(pool),
                        allocated_before_mb: Some(0),
                        peak_allocated_mb: Some(need),
                        peak_rss_mb: Some(RSS_AT_LOAD_MB + RAM_PER_UNIT_MB * units),
                        rss_after_mb: Some(RSS_AT_LOAD_MB),
                        duration_ms: Some(units as f64 * 1000.0 / rate(units)),
                        ..measurement(units, 0, pool)
                    }
                })
                .collect();
            handle.lock().unwrap().record_measurements(measurements);
            token.finish(WindowOutcome::Responded { oom: None });
            ran.push(units);
        }
        let health = row(&ledger, "g/cold");
        assert_eq!(health.deflation, 0);
        let stored = profiles.updates.lock().unwrap().last().cloned();
        Ran {
            units: ran,
            knee: health.knee_units,
            stored: stored.map(|row| (row.max_units_measured, row.knee_units)),
        }
    }
}

/// What a [`ColdRun`] did: each window's units, the knee in force at the
/// end, and the last store row's `(largest size run here, knee)`.
struct Ran {
    units: Vec<u64>,
    knee: Option<u64>,
    stored: Option<(u64, Option<u64>)>,
}

/// Items per second of a model bound by CPU preprocessing: flat from 8 units.
const CPU_BOUND: [(u64, f64); 6] = [
    (1, 8.0),
    (2, 14.0),
    (4, 21.0),
    (8, 22.5),
    (16, 22.3),
    (512, 21.0),
];

/// A cold load of a model whose rate stops rising at 8 units, on an idle
/// 16 GB card. The item cap and the ratchet take it from the single item to
/// the seed, 64 units, where it opens. 128 units measure no faster, the 256
/// past them do not fit and are not run, and the working size steps down to
/// 8, the smallest within 5 % of the best rate, on what the way up
/// measured. Later trials run 16, 32 and 4 and leave it there, far from the
/// 191 units the card holds. The store gets the largest size it ran and the
/// working size.
#[test]
fn a_cold_load_opens_at_the_seed_and_steps_down_to_where_the_rate_stops_rising() {
    let ran = ColdRun::beside(15_700).run(50, |units| ladder_rate(&CPU_BOUND, units));
    assert_eq!(
        ran.units[..11],
        [1, 2, 4, 8, 16, 32, 64, 64, 128, 64, 8],
        "{:?}",
        ran.units
    );
    let trials: Vec<usize> = (10..ran.units.len())
        .filter(|window| ran.units[*window] != 8)
        .collect();
    assert_eq!(trials, [22, 23, 24, 37, 38, 39], "{:?}", ran.units);
    assert_eq!(ran.units[22..25], [16, 32, 4]);
    assert_eq!(ran.knee, Some(8));
    assert_eq!(ran.stored, Some((128, Some(8))));
}

/// The same load with a rate that rises 1.41x per doubling grows to what
/// the card holds, and no batch runs out of memory at the fitted price. The
/// size is stored as it is reached; the next trial, a window at half of it,
/// leaves it in place.
#[test]
fn a_cold_load_whose_rate_keeps_rising_grows_to_the_room() {
    let ran = ColdRun::beside(15_700).run(26, |units| (units as f64).sqrt());
    assert_eq!(ran.units[..10], [1, 2, 4, 8, 16, 32, 64, 64, 128, 191]);
    assert_eq!(ran.units[23], 95, "{:?}", ran.units);
    assert!(
        (10..26)
            .filter(|window| *window != 23)
            .all(|window| ran.units[window] == 191)
    );
    assert_eq!(ran.stored, Some((191, Some(191))));
}

/// Beside another process that holds most of the card, no batch is larger
/// than the room covers: 26 units in 2 186 MiB where the seed's 64 need
/// 5 248, and in 295 MiB three units, cut at the price the first two sizes
/// measured, where four need 328.
#[test]
fn a_cold_load_beside_a_full_card_stays_inside_its_room() {
    let rising = |units| ladder_rate(&RISING, units);
    let ran = ColdRun::beside(2_186).run(8, rising);
    assert_eq!(ran.units, [1, 2, 4, 8, 16, 26, 26, 26]);
    let ran = ColdRun::beside(295).run(6, rising);
    assert_eq!(ran.units, [1, 2, 3, 3, 3, 3]);
}

/// One measured size prices a further unit at the registry's design figure
/// (256 MiB at a seed of 8), which is no ground to cut a batch on: a model
/// of 5 MiB per unit in a 300 MiB room grows to the 60 units that fit, not
/// held at one. A store row holding that one sample does not hold the next
/// run either.
#[test]
fn one_measured_size_does_not_hold_a_small_room_at_one_unit() {
    let rising = |units| ladder_rate(&RISING, units);
    let small = |profile| ColdRun {
        seed: 8,
        per_unit_mb: 5,
        profile,
        ..ColdRun::beside(300)
    };
    let ran = small(None).run(9, rising);
    assert_eq!(ran.units, [1, 2, 4, 8, 8, 16, 32, 60, 60]);
    let one_sample = ProfileSeed {
        slope_mb_per_unit: 0.0,
        samples: 1,
        max_units_measured: 1,
        local_samples: 1,
        ring: vec![FitSample {
            units: 1,
            delta_mb: 5,
        }],
        ..seeded_anchor(1, true)
    };
    let ran = small(Some(one_sample)).run(9, rising);
    assert_eq!(ran.units, [1, 2, 4, 8, 8, 16, 32, 60, 60]);
}

/// A run resumed from a store row that an earlier build wrote without a
/// working size (largest size 179, on the same card) opens at the seed once
/// the item cap ends, not at the anchor or the room. 128 units measure no
/// faster than 64, the 256 past them do not fit and are not run, and the
/// size steps down to 8 units, the smallest within 5 % of the best rate;
/// the row is stored with that.
#[test]
fn a_stored_anchor_without_a_working_size_opens_at_the_seed() {
    let stored = ProfileSeed {
        base_mb: 554,
        slope_mb_per_unit: 81.7,
        knee_units: None,
        ..seeded_anchor(179, true)
    };
    let resumed = ColdRun {
        profile: Some(stored),
        ..ColdRun::beside(15_700)
    };
    let ran = resumed.run(22, |units| ladder_rate(&CPU_BOUND, units));
    assert_eq!(ran.units[..10], [1, 2, 4, 64, 64, 128, 64, 32, 16, 8]);
    assert!(ran.units[10..].iter().all(|units| *units == 8));
    assert_eq!(ran.stored, Some((128, Some(8))));
}

/// A replica whose batches never grow host RAM still learns its GPU side:
/// its item-capped windows still train a fit and set the anchor. The
/// cap stays in place until the first batches that do grow host RAM
/// supply an actual price. Nothing is booked for flat measurements.
#[test]
fn a_replica_that_never_grows_host_ram_still_learns_its_gpu_side() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/flat", GPU, item_cost(8));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let mut bounds = Vec::new();
    for window_units in [64, 64, 64, 64, 4, 2] {
        bounds.push(item_bound(&admission));
        let token = admission
            .request_grant(window_units, None, 1, 0)
            .expect("granted");
        let grant = *token.grant();
        let ran = grant
            .unit_budget
            .min(grant.user_cap_items.map_or(u64::MAX, u64::from));
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            ran,
            RSS_AT_LOAD_MB,
            RSS_AT_LOAD_MB,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
        admission.earn_next_size();
    }
    assert_eq!(bounds, [1, 2, 4, 8, 16, 16]);
    let state = ledger.calibration_state("g/flat", GPU).expect("calibrated");
    assert_eq!(state.max_units_measured, 8, "the seed batch it ran");
    assert_eq!(state.samples.len(), 4, "sizes 1, 2, 4 and 8");
    assert!(state.fit.is_some());
    let flat = row(&ledger, "g/flat");
    assert_eq!((flat.ram_mb_per_unit, flat.ram_booked_mb), (None, 0));
    for items in [4, 8] {
        let token = admission.request_grant(items, None, 1, 0).unwrap();
        assert_eq!(token.grant().user_cap_items, Some(16));
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            items,
            RSS_AT_LOAD_MB + items * 10,
            RSS_AT_LOAD_MB,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    assert_eq!(item_bound(&admission), usize::MAX);
    assert_eq!(row(&ledger, "g/flat").ram_mb_per_unit, Some(10.0));

    // Sent one item at a time the cap never fills: each window is a
    // one-unit window to the GPU side.
    let (handle, admission) = cold_gpu_replica(&ledger, "g/single", GPU, item_cost(8));
    let mut bounds = Vec::new();
    for _ in 0..4 {
        bounds.push(item_bound(&admission));
        let token = admission.request_grant(1, None, 1, 0).expect("granted");
        handle.lock().unwrap().record_measurements(vec![ram_batch(
            1,
            RSS_AT_LOAD_MB,
            RSS_AT_LOAD_MB,
        )]);
        token.finish(WindowOutcome::Responded { oom: None });
    }
    assert_eq!(bounds, [1, 2, 2, 2]);
    let single = ledger
        .calibration_state("g/single", GPU)
        .expect("calibrated");
    assert_eq!((single.max_units_measured, single.samples.len()), (1, 1));
}

/// The RAM cost belongs to the (model, GPU) and outlives the replica: a
/// reload with it known books from its first window; one without it runs a
/// single-item window again.
#[test]
fn a_reload_runs_a_single_item_window_only_while_the_cost_is_unknown() {
    let ledger = host(&[GPU], None);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/reload", GPU, item_cost(8));
    measure_ram_cost(&handle, &admission, 0, RAM_PER_UNIT_MB);
    drop(admission);
    let (_handle, admission) = cold_gpu_replica(&ledger, "g/reload", GPU, item_cost(8));
    assert_eq!(item_bound(&admission), usize::MAX);
    let token = admission
        .request_grant(u64::MAX, None, 1, 0)
        .expect("granted");
    // The seed, with no item cap: no capped window is a working size.
    assert_eq!(
        (token.grant().unit_budget, token.grant().user_cap_items),
        (8, None)
    );
    assert_eq!(row(&ledger, "g/reload").ram_booked_mb, 8 * RAM_PER_UNIT_MB);
    drop(token);
    drop(admission);

    let (handle, admission) = cold_gpu_replica(&ledger, "g/unknown", GPU, item_cost(8));
    single_item_window(&handle, &admission, 1, 0);
    assert_eq!(item_bound(&admission), 2);
    drop(admission);
    let (_handle, admission) = cold_gpu_replica(&ledger, "g/unknown", GPU, item_cost(8));
    assert_eq!(item_bound(&admission), 1);
}

/// An out-of-memory in the single-item window, from a batch or from the
/// error frame alone, deflates as in any window; after a failed batch the
/// next window is again a single item.
#[test]
fn a_single_item_window_out_of_memory_deflates() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = cold_gpu_replica(&ledger, "g/oom", GPU, item_cost(8));
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    let token = admission.request_grant(1, None, 1, 0).expect("granted");
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![BatchMeasurement {
            oom: true,
            oom_class: Some(OomClass {
                host_ram: false,
                source: "typed_exception".to_owned(),
                exception: "torch.OutOfMemoryError".to_owned(),
                free_mb_at_failure: Some(0),
                device: "cuda:0".to_owned(),
            }),
            ..ram_batch(1, RSS_AT_LOAD_MB + RAM_PER_UNIT_MB, RSS_AT_LOAD_MB)
        }]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(row(&ledger, "g/oom").deflation, 1);
    assert_eq!(item_bound(&admission), 1);

    // An out-of-memory the error frame reported, its batch clean.
    let token = admission.request_grant(1, None, 1, 0).expect("granted");
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![ram_batch(1, RSS_AT_LOAD_MB, RSS_AT_LOAD_MB)]);
    token.finish(WindowOutcome::Responded {
        oom: Some(ErrorFrameOom::Prose),
    });
    assert_eq!(row(&ledger, "g/oom").deflation, 2);
}

fn host_failure(items: u64) -> BatchMeasurement {
    BatchMeasurement {
        items: Some(items),
        oom: true,
        oom_class: Some(OomClass {
            host_ram: true,
            source: "message_pattern".to_owned(),
            free_mb_at_failure: Some(90_000),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn absorbed_host_failure_caps_items_then_retries_without_deflating_the_gpu() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/host", GPU, 8);
    let token = admission.request_grant(8, None, 1, 0).unwrap();
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![host_failure(8)]);
    token.finish(WindowOutcome::Responded { oom: None });
    let worker = row(&ledger, "g/host");
    assert_eq!((worker.deflation, worker.clean_windows), (0, 0));
    for _ in 0..RETEST_WINDOWS {
        let grant = ram_window(&handle, &admission);
        assert_eq!((grant.user_cap_items, grant.unit_budget), (Some(4), 4));
    }
    assert_eq!(item_bound(&admission), usize::MAX);
}

#[test]
fn host_failure_on_cpu_still_deflates_the_shared_budget() {
    let ledger = cpu_ledger(no_margin());
    let handle = loaded_cpu(Some(CPU_RAM_MB));
    let admission = register_item_worker(&ledger, "g/cpu", 8, &handle).unwrap();
    let token = admission.request_grant(8, None, 1, 0).unwrap();
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![host_failure(8)]);
    token.finish(WindowOutcome::Responded { oom: None });
    assert_eq!(ledger.health()[0].workers[0].deflation, 1);
}

#[test]
fn host_frame_alone_falls_back_to_one_and_device_evidence_still_deflates() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/mixed", GPU, 8);
    let token = admission.request_grant(8, None, 1, 0).unwrap();
    token.finish(WindowOutcome::Responded {
        oom: Some(ErrorFrameOom::HostRam),
    });
    assert_eq!(item_bound(&admission), 1);
    assert_eq!(row(&ledger, "g/mixed").deflation, 0);
    let token = admission.request_grant(8, None, 1, 0).unwrap();
    handle
        .lock()
        .unwrap()
        .record_measurements(vec![host_failure(1)]);
    token.finish(WindowOutcome::Responded {
        oom: Some(ErrorFrameOom::Marker),
    });
    assert_eq!(row(&ledger, "g/mixed").deflation, 1);
}

#[test]
fn repeated_single_item_host_failures_refuse_temporarily_even_with_gpu_room() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/large", GPU, 8);
    for strike in 1..=OOM_WINDOWS_AT_FLOOR {
        let token = admission.request_grant(8, None, 1, 0).unwrap();
        handle
            .lock()
            .unwrap()
            .record_measurements(vec![host_failure(1)]);
        let verdict = token.finish(WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::HostRam),
        });
        assert_eq!(
            verdict.map(|v| v.windows),
            (strike == OOM_WINDOWS_AT_FLOOR).then_some(strike)
        );
    }
    assert_eq!(row(&ledger, "g/large").deflation, 0);
}

/// A sequential engine such as CTranslate2 holds weights and host
/// buffers independent of the torch allocator. A paired free reading
/// counts its live RSS once even though it never asks for batch grants.
#[test]
fn a_verified_grantless_engine_keeps_its_live_host_footprint() {
    let ledger = host(&[GPU], None);
    let handle = with_rss(loaded_on(GPU, Some(3_000), None));
    {
        let mut telemetry = handle.lock().unwrap();
        let report = &mut telemetry.load.as_mut().unwrap().value;
        report.base_method = Some("nvml_process".to_owned());
        report.device_kind = Some("cuda".to_owned());
    }
    let cost = CostDimension {
        unit: CostUnit::None,
        aggregation: None,
        seed_units: None,
        ..item_cost(1)
    };
    let engine = ledger
        .register_worker("g/sequence", cost, &handle, Some(GPU))
        .unwrap();
    assert!(engine.request_grant(4, None, 1, 0).is_none());
    assert_eq!(
        row(&ledger, "g/sequence").ram_resident_mb,
        Some(RSS_AT_LOAD_MB)
    );
    for growth in [1_000, 300] {
        let resident = RSS_AT_LOAD_MB + growth;
        ledger.record_external_probe(
            cpu::DEVICE_KEY,
            Some(vec![GpuMemory {
                uuid: cpu::DEVICE_KEY.to_owned(),
                total_mb: CPU_RAM_MB,
                free_mb: RESERVE_MB + 5_000 - growth,
                gtt: None,
            }]),
            "ram",
            Instant::now(),
            &[(engine.worker_id(), resident)],
        );
        let engine = row(&ledger, "g/sequence");
        assert_eq!(engine.ram_resident_mb, Some(resident));
        assert_eq!((engine.ram_booked_mb, engine.unit_budget), (0, 0));
        let cpu = cpu_row(&ledger);
        assert_eq!(cpu.charges_mb, resident);
        assert_eq!(cpu.headroom_mb, 5_000 - growth);
    }
}

/// Only a replica on a GPU with its own memory books host RAM: a CPU
/// replica's resident set is its device memory, an MPS replica's memory is
/// RAM already, and a host without a CPU device has nothing to book on.
#[test]
fn only_a_private_memory_gpu_replica_books_host_ram() {
    let mixed = host(&[GPU], None);
    let cpu_handle = with_rss(loaded_on_cpu(Some(CPU_RAM_MB)));
    let _cpu = mixed
        .register_worker("g/cpu", item_cost(4), &cpu_handle, Some(cpu::DEVICE_KEY))
        .expect("admitted on RAM");
    let mac = VramLedger::new(
        &GpuInventory::known_mps(MAC_RAM_MB),
        no_margin().into(),
        None,
    );
    let mps_handle = with_rss(loaded_mps(Some(MAC_RAM_MB / 4 * 3)));
    let _mps = mac
        .register_worker("g/mps", item_cost(4), &mps_handle, Some(MPS_GPU))
        .expect("admitted on Metal");
    let bare = ledger(200_000, no_margin());
    let gpu_handle = with_rss(loaded(Some(1000), Some(0)));
    let _gpu = register_item_worker(&bare, "g/bare", 4, &gpu_handle).expect("admitted");
    for (ledger, model) in [(&mixed, "g/cpu"), (&mac, "g/mps"), (&bare, "g/bare")] {
        assert_eq!(row(ledger, model).ram_resident_mb, None, "{model}");
    }
}

/// An item-capped window of a fitted model is priced with the fixed part
/// like any other: one unit at the default pool margin, 1.25 × (100 + 10).
#[test]
fn an_item_capped_window_is_priced_with_the_fixed_part() {
    let ring = [4u64, 8, 16].map(|units| FitSample {
        units,
        delta_mb: 100 + 10 * units,
    });
    let profiles = Arc::new(FakeProfiles {
        seed: Some(ProfileSeed {
            ring: ring.to_vec(),
            ..seeded_anchor(16, true)
        }),
        ..FakeProfiles::default()
    });
    let ledger = host(&[GPU], Some(profiles));
    let (_handle, admission) = cold_gpu_replica(&ledger, "g/a", GPU, item_cost(4));
    let token = admission.request_grant(u64::MAX, None, 1, 0).unwrap();
    let grant = *token.grant();
    assert_eq!(
        (grant.user_cap_items, grant.unit_budget, grant.mb),
        (Some(1), 1, 138)
    );
}

/// A window the GPU's room cut and host RAM then cut further was sized by
/// host RAM: its failure leaves the pool margin. With RAM to spare the room
/// sizes it, and its failure raises the margin.
#[test]
fn an_out_of_memory_window_host_ram_sized_leaves_the_pool_margin() {
    let ledger = host(&[GPU], None);
    let (handle, admission) = gpu_replica(&ledger, "g/a", GPU, 3);
    ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
    for _ in 0..7 {
        ram_window(&handle, &admission);
    }
    // The card has room for 150 units of the 384 asked: 100 + 150 × 10 MiB.
    push_memory(&handle, 600, 1000);
    ledger.ingest_all_for_test();
    for (ram_to_book, units, raised) in [(1_000, 100, 0), (45_000, 150, 1)] {
        cpu_free_to_book(&ledger, ram_to_book);
        let token = admission
            .request_grant(u64::MAX, None, 1, 0)
            .expect("granted");
        assert_eq!(token.grant().unit_budget, units);
        token.finish(WindowOutcome::Responded {
            oom: Some(ErrorFrameOom::Marker),
        });
        assert_eq!(margin_steps(&ledger, "g/a", GPU), raised);
    }
}

/// Host RAM a discrete-GPU load is assumed to stage beyond its device base.
const LOAD_ALLOWANCE_MB: u64 = 1_536;
/// Host RAM booked for a discrete-GPU load with no positive credible base.
const UNKNOWN_LOAD_MB: u64 = 3_072;
/// The base [`cold_gpu_replica`] reports at load.
const LOADED_BASE_MB: u64 = 1_000;
const OTHER_CARD: &str = "GPU-other";

/// The sum and count of load reservations held on `device`.
fn load_claims(ledger: &VramLedger, device: &str) -> (u64, usize) {
    let state = ledger.lock();
    let claims = &state.gpus[device].load_reservations;
    (claims.values().sum(), claims.len())
}

/// Registers and drops a replica of `model` on `gpu` whose load reported
/// `base_mb` and, if `rss`, [`RSS_AT_LOAD_MB`]: this ledger remembers both.
fn remember_load(
    ledger: &Arc<VramLedger>,
    model: &str,
    gpu: &str,
    base_mb: Option<u64>,
    rss: bool,
) {
    let handle = loaded_on(gpu, base_mb, Some(0));
    let handle = if rss { with_rss(handle) } else { handle };
    let replica = ledger
        .register_worker(model, item_cost(8), &handle, Some(gpu))
        .expect("admitted on its card");
    drop(replica);
}

/// A reload books the larger of its remembered resident set and the
/// allowance plus the remembered base (2 000 vs 2 536 MiB), once on the CPU
/// device, until its guard drops. A second card's reload of the same model
/// books only the RAM left, and a CPU replica's grant is cut to it.
#[tokio::test]
async fn gpu_reloads_reserve_host_ram_until_the_load_guard_drops() {
    const CHARGE: u64 = LOAD_ALLOWANCE_MB + LOADED_BASE_MB;
    let ledger = host(&[GPU, OTHER_CARD], None);
    for gpu in [GPU, OTHER_CARD] {
        let (_, replica) = cold_gpu_replica(&ledger, "g/reload", gpu, item_cost(8));
        drop(replica);
    }
    let handle = loaded_on_cpu(Some(CPU_RAM_MB));
    let cpu_worker = ledger
        .register_worker("g/cpu", item_cost(64), &handle, Some(cpu::DEVICE_KEY))
        .unwrap();
    cpu_free_to_book(&ledger, CHARGE + 500);
    let reserve = |gpu| ledger.reserve_load("g/reload", item_cost(8), gpu, None);
    let guard = reserve(GPU).await.unwrap().unwrap();
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (CHARGE, 1));
    assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), 500);
    let second = reserve(OTHER_CARD).await.unwrap().unwrap();
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (CHARGE + 500, 2));
    drop(second);
    let grant = cpu_worker.request_grant(u64::MAX, None, 1, 0).unwrap();
    assert!(grant.grant().mb <= 500);
    drop(grant);
    drop(guard);
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (0, 0));
    assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), CHARGE + 500);
    assert!(reserve(OTHER_CARD).await.unwrap().is_some());
}

/// A load nothing is known about books the flat host charge on the CPU
/// device beside the conservative base on its card: the two are separate
/// claims, neither added to the other.
#[tokio::test]
async fn an_unseeded_load_books_the_flat_host_charge_beside_its_card() {
    let ledger = host(&[GPU], None);
    cpu_free_to_book(&ledger, 40_000);
    let guard = ledger
        .reserve_load("g/unseeded", item_cost(8), GPU, None)
        .await
        .unwrap()
        .expect("a known GPU");
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (UNKNOWN_LOAD_MB, 1));
    assert_eq!(load_claims(&ledger, GPU), (CONSERVATIVE_BASE_MB, 1));
    assert_eq!(
        ledger.headroom_mb(cpu::DEVICE_KEY),
        40_000 - UNKNOWN_LOAD_MB
    );
    drop(guard);
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (0, 0));
    assert_eq!(load_claims(&ledger, GPU), (0, 0));
}

/// A numeric CUDA mask hides the destination UUID until the worker replies.
/// Its host load can still be priced by architecture, and then by a larger
/// observed weight or resident set on *any* of the candidate cards.
#[test]
fn masked_loads_share_host_room_and_remember_the_largest_observation() {
    const MODEL: &str = "g/masked";
    let inventory = GpuInventory::masked(vec![
        nvidia(0, GPU, "TEST 9000", 40_000),
        nvidia(1, OTHER_CARD, "TEST 9001", 40_000),
    ])
    .with_cpu(CPU_RAM_MB, cpu::MemRoots::default());
    let profiles = Arc::new(FakeProfiles {
        base: Some(5_000),
        ..FakeProfiles::default()
    });
    let mut ledger = VramLedger::new(&inventory, no_margin().into(), Some(profiles.clone()));
    Arc::get_mut(&mut ledger).unwrap().probe_external = false;
    cpu_free_to_book(&ledger, 10_000);
    let reserve = || ledger.reserve_masked_load(MODEL, item_cost(8));
    let guard = reserve().unwrap();
    let charge = LOAD_ALLOWANCE_MB + 5_000;
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (charge, 1));
    assert_eq!(
        profiles.queries.lock().unwrap().len(),
        1,
        "same architecture"
    );
    let second = reserve().unwrap();
    assert_eq!(
        load_claims(&ledger, cpu::DEVICE_KEY),
        (10_000, 2),
        "the second books what is left"
    );
    drop((guard, second));

    remember_load(&ledger, MODEL, GPU, Some(7_000), true);
    let guard = reserve().unwrap();
    assert_eq!(
        load_claims(&ledger, cpu::DEVICE_KEY),
        (LOAD_ALLOWANCE_MB + 7_000, 1)
    );
    assert_eq!(load_claims(&ledger, GPU), (0, 0), "no UUID guess");
    drop(guard);
    let handle = loaded_on(OTHER_CARD, Some(100), Some(0));
    handle
        .lock()
        .unwrap()
        .load
        .as_mut()
        .unwrap()
        .value
        .rss_at_load_mb = Some(12_000);
    drop(
        ledger
            .register_worker(MODEL, item_cost(8), &handle, None)
            .unwrap(),
    );
    cpu_free_to_book(&ledger, 20_000);
    let _guard = reserve().unwrap();
    assert_eq!(
        load_claims(&ledger, cpu::DEVICE_KEY),
        (12_000, 1),
        "the larger host RSS wins"
    );
}

/// A profile's positive base prices a first load at the allowance plus that
/// base, not the flat charge and not the generic device fallback.
#[tokio::test]
async fn a_profiled_first_load_books_the_allowance_plus_its_base() {
    let profiles = Arc::new(FakeProfiles {
        base: Some(700),
        ..FakeProfiles::default()
    });
    let ledger = host(&[GPU], Some(profiles));
    cpu_free_to_book(&ledger, 40_000);
    let _guard = ledger
        .reserve_load("g/profiled", item_cost(8), GPU, None)
        .await
        .unwrap()
        .expect("a known GPU");
    assert_eq!(
        load_claims(&ledger, cpu::DEVICE_KEY),
        (LOAD_ALLOWANCE_MB + 700, 1)
    );
    assert_eq!(load_claims(&ledger, GPU), (700, 1));
}

/// The charge is the larger of the remembered resident set and the
/// estimate, never their sum: a small base leaves the resident set (2 000
/// over 1 636 MiB), a large one the estimate.
#[tokio::test]
async fn a_reload_books_the_larger_of_its_resident_set_and_the_estimate() {
    for (base, charge) in [
        (100, RSS_AT_LOAD_MB),
        (LOADED_BASE_MB, LOAD_ALLOWANCE_MB + LOADED_BASE_MB),
    ] {
        let ledger = host(&[GPU], None);
        remember_load(&ledger, "g/max", GPU, Some(base), true);
        cpu_free_to_book(&ledger, 40_000);
        let _guard = ledger
            .reserve_load("g/max", item_cost(8), GPU, None)
            .await
            .unwrap()
            .expect("a known GPU");
        assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (charge, 1), "{base}");
        assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), 40_000 - charge);
    }
}

/// A load that reported no device footprint and no resident set is no
/// credible base: its reload still books the flat host charge, and nothing
/// on its card. With a resident set below the flat charge, the flat charge
/// still wins.
#[tokio::test]
async fn a_remembered_zero_base_still_books_the_flat_host_charge() {
    for rss in [false, true] {
        let ledger = host(&[GPU], None);
        remember_load(&ledger, "g/zero", GPU, None, rss);
        cpu_free_to_book(&ledger, 40_000);
        let guard = ledger
            .reserve_load("g/zero", item_cost(8), GPU, None)
            .await
            .unwrap()
            .expect("the host RAM is still claimed");
        assert_eq!(
            load_claims(&ledger, cpu::DEVICE_KEY),
            (UNKNOWN_LOAD_MB, 1),
            "{rss}"
        );
        assert_eq!(load_claims(&ledger, GPU), (0, 0), "{rss}");
        drop(guard);
        assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (0, 0), "{rss}");
    }
}

/// Host RAM never refuses a load, however little is free: the figure is an
/// estimate that the smallest model exceeds. Loads on two cards share the
/// room, each booking at most what is left.
#[tokio::test]
async fn low_host_ram_never_refuses_a_load() {
    let ledger = host(&[GPU, OTHER_CARD], None);
    for room in [UNKNOWN_LOAD_MB + 500, 100, 0] {
        cpu_free_to_book(&ledger, room);
        let mut guards = Vec::new();
        for (model, gpu) in [("g/first", GPU), ("g/second", OTHER_CARD)] {
            let reserved = ledger.reserve_load(model, item_cost(8), gpu, None).await;
            guards.push(reserved.expect("never refused").expect("a known GPU"));
        }
        assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (room, 2));
        drop(guards);
        for device in [cpu::DEVICE_KEY, GPU, OTHER_CARD] {
            assert_eq!(load_claims(&ledger, device), (0, 0), "{device}");
        }
    }
    let guard = ledger
        .reserve_load("g/first", item_cost(8), GPU, None)
        .await
        .unwrap();
    drop(ledger);
    drop(guard);
}

/// Repeated reloads of one model, each failing before registration or
/// replaced by a worker, leak nothing: every reload books the same charge
/// and the headroom returns to the same value, and the registered replica's
/// resident set is counted as its footprint, not beside a stale reservation.
#[tokio::test]
async fn repeated_reloads_book_the_same_charge_and_leak_nothing() {
    const CHARGE: u64 = LOAD_ALLOWANCE_MB + LOADED_BASE_MB;
    let ledger = host(&[GPU], None);
    remember_load(&ledger, "g/again", GPU, Some(LOADED_BASE_MB), true);
    cpu_free_to_book(&ledger, 40_000);
    for _ in 0..5 {
        let guard = ledger
            .reserve_load("g/again", item_cost(8), GPU, None)
            .await
            .unwrap()
            .expect("a known GPU");
        assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (CHARGE, 1));
        assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), 40_000 - CHARGE);
        drop(guard);
        assert_eq!(ledger.headroom_mb(cpu::DEVICE_KEY), 40_000);
    }
    let guard = ledger
        .reserve_load("g/again", item_cost(8), GPU, None)
        .await
        .unwrap()
        .expect("a known GPU");
    let handle = with_rss(loaded_on(GPU, Some(LOADED_BASE_MB), Some(0)));
    let _replica = ledger
        .register_worker("g/again", item_cost(8), &handle, Some(GPU))
        .expect("admitted on its card");
    drop(guard);
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (0, 0));
    assert_eq!(cpu_row(&ledger).footprints_mb, RSS_AT_LOAD_MB);
    assert_eq!(cpu_row(&ledger).load_reservations_mb, 0);
}

/// Without a CPU ledger there is no host RAM to book: a cold load claims
/// its card only.
#[tokio::test]
async fn a_host_without_a_cpu_ledger_books_no_host_ram() {
    let ledger = ledger(200_000, no_margin());
    let _guard = ledger
        .reserve_load("g/bare", item_cost(8), GPU, None)
        .await
        .unwrap()
        .expect("a known GPU");
    assert!(!ledger.lock().gpus.contains_key(cpu::DEVICE_KEY));
    assert_eq!(load_claims(&ledger, GPU), (CONSERVATIVE_BASE_MB, 1));
}

/// A restarted server has a fresh ledger: no remembered resident set or
/// base, only the stored profile. Its first load books the allowance plus
/// the stored base, and refuses when the host has less.
#[tokio::test]
async fn a_restart_books_the_allowance_plus_the_stored_base() {
    const MODEL: &str = "g/restarted";
    let root = tempfile::tempdir().unwrap();
    let store = || {
        CalibrationStore::with_debounce(
            StorePaths {
                shipped_dirs: Vec::new(),
                local_path: root.path().join("inferio/calibration.toml"),
            },
            StoreEnv {
                platform: "linux".to_owned(),
                backend: "cuda".to_owned(),
                generator: "panoptikon test".to_owned(),
            },
            Duration::ZERO,
        )
    };
    {
        let profiles = store();
        let ledger = host_with_cards(&[GPU], 200_000, Some(profiles.clone()), CPU_RAM_MB);
        ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
        let (handle, admission) = cold_gpu_replica(&ledger, MODEL, GPU, item_cost(8));
        let level = RSS_AT_LOAD_MB;
        for units in [1, 2, 4] {
            let token = admission.request_grant(units, None, 1, 0).unwrap();
            handle.lock().unwrap().record_measurements(vec![ram_batch(
                units,
                level + 10 * units,
                level,
            )]);
            token.finish(WindowOutcome::Responded { oom: None });
            admission.earn_next_size();
        }
        // A runtime queues even zero-debounce writes. Flush as at shutdown
        // before opening a new store on the same path.
        profiles.flush();
    }
    let cost = item_cost(8);
    let ledger = host_with_cards(&[GPU], 200_000, Some(store()), CPU_RAM_MB);
    let key = (MODEL.to_owned(), GPU.to_owned());
    assert!(
        ledger
            .lock()
            .calibration
            .get(&key)
            .is_none_or(|cal| cal.load_rss_mb == 0),
        "the resident set is not persisted"
    );
    let charge = LOAD_ALLOWANCE_MB + LOADED_BASE_MB;
    cpu_free_to_book(&ledger, charge);
    let guard = ledger
        .reserve_load(MODEL, cost, GPU, None)
        .await
        .unwrap()
        .expect("a known GPU");
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (charge, 1));
    drop(guard);
    assert_eq!(load_claims(&ledger, cpu::DEVICE_KEY), (0, 0));
}

/// Text batches can use no host RAM the worker can measure, so a price never
/// comes; or one early batch sets one and later batches reuse its memory. The
/// model still sets a working size and grows past its seed.
#[test]
fn a_model_without_a_host_ram_cost_still_grows() {
    const TOKENS_PER_ITEM: u64 = 50;
    let tokens = CostDimension {
        unit: CostUnit::Token,
        aggregation: Some(CostAggregation::MaxTimesCount),
        ..item_cost(400)
    };
    for (cost, units_per_item) in [(item_cost(8), 1), (tokens, TOKENS_PER_ITEM)] {
        // The growth of every batch, what stays after each tenth window, and
        // what the second window takes and keeps.
        for (growth_mb, leak_mb, kept_mb) in [(0, 0, 0), (3, 0, 0), (0, 1, 0), (0, 0, 20)] {
            let ledger = host(&[GPU], None);
            ledger.record_free_for_test(cpu::DEVICE_KEY, 45_000);
            let (handle, admission) = cold_gpu_replica(&ledger, "g/text", GPU, cost);
            let seed = u64::from(cost.seed_units.unwrap());
            let mut largest = 0;
            for window in 0..60 {
                admission.note_remaining_items(Some(u64::MAX));
                let window_units = WindowUnits {
                    total: u64::MAX,
                    largest: units_per_item,
                    next: 0,
                };
                let token = admission
                    .request_grant_byte_bound(window_units, None, 1, 0, false)
                    .unwrap();
                let budget = token.grant().unit_budget;
                let cap = token.grant().user_cap_items.map_or(u64::MAX, u64::from);
                let items = (budget / units_per_item).clamp(1, cap);
                let units = items * units_per_item;
                assert!(
                    units <= (2 * largest).max(units_per_item),
                    "{units} after {largest}"
                );
                largest = largest.max(units);
                let kept_mb = if window > 0 { kept_mb } else { 0 };
                let level = RSS_AT_LOAD_MB + leak_mb * (window / 10) + kept_mb;
                let batch = |batch: BatchMeasurement| BatchMeasurement {
                    items: Some(items),
                    peak_rss_mb: Some(level + growth_mb),
                    rss_after_mb: Some(level),
                    ..batch
                };
                let rate = ladder_rate(&RISING, units);
                let mut batches = vec![batch(BatchMeasurement {
                    duration_ms: Some(units as f64 * 1000.0 / rate),
                    ..measurement(units, 0, 10 * units + 100)
                })];
                batches
                    .extend((1..WINDOW_DEPTH_MULTIPLIER).map(|_| batch(warm_batch(units, rate))));
                handle.lock().unwrap().record_measurements(batches);
                token.finish(WindowOutcome::Responded { oom: None });
            }
            let working = row(&ledger, "g/text").knee_units;
            assert!(
                largest >= 8 * seed && working.is_some_and(|working| working >= 4 * seed),
                "growth {growth_mb} leak {leak_mb} kept {kept_mb} seed {seed}: ran {largest}, \
                 working {working:?}"
            );
        }
    }
}
