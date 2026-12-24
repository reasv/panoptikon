//! Graceful shutdown coordination.
//!
//! Port of `panoptikon.signal_handler`, adapted to the gateway's in-process
//! architecture. Python's handler exists to terminate child processes (the
//! extraction job runs in one and gets hard-killed after a 3s grace); the
//! gateway instead cancels the running job through the queue — the same path
//! as `POST /api/jobs/cancel` — stops the background actors so nothing new
//! starts, and drains the index DB writers so every already-queued write
//! commits before the process exits. Anything cut off beyond that is a single
//! SQLite transaction, which rolls back on the next open.
//!
//! A second signal exits immediately, and a hard timer forces exit even if
//! cleanup or the HTTP connection drain wedges.

use std::sync::Arc;
use std::time::Duration;

use crate::db::{index_writer, output_batch};
use crate::inferio::manager::ModelManager;
use crate::jobs::{continuous_scan, cron, queue};
use crate::media_tools::transcode;
use crate::ui::UiServerHandle;

/// Upper bound on the actor-coordination part of shutdown. Generous because a
/// writer may be mid-VACUUM on a large database; past this we exit and let
/// SQLite roll back.
const CLEANUP_GRACE: Duration = Duration::from_secs(10);
/// Hard ceiling from first signal to process exit. Covers HTTP connections
/// that never drain (e.g. a long-lived streaming proxy request) — without it
/// axum's graceful shutdown would wait on them forever.
const FORCE_EXIT_AFTER: Duration = Duration::from_secs(20);

/// Leave the final two seconds for aborting workers and draining connections.
/// The worker's own default drain already takes up to ten seconds on its own.
const WORKER_DEADLINE: Duration = Duration::from_secs(18);
const _: () = assert!(WORKER_DEADLINE.as_millis() < FORCE_EXIT_AFTER.as_millis());

/// Give queued writes their full coordination grace before joining worker
/// shutdown. Bound both together from the first signal. Even if coordination
/// stalls, inference still gets a chance to stop before the hard exit guard.
async fn finish_cleanup(coordinate: impl Future<Output = ()>, workers: impl Future<Output = ()>) {
    let deadline = tokio::time::Instant::now() + WORKER_DEADLINE;
    let coordinated = tokio::time::timeout(CLEANUP_GRACE, coordinate)
        .await
        .is_ok();
    if !coordinated {
        tracing::warn!(
            grace_secs = CLEANUP_GRACE.as_secs(),
            "background job or database cleanup did not finish in time; stopping inference workers"
        );
    }
    if tokio::time::timeout_at(deadline, workers).await.is_err() {
        tracing::warn!(
            deadline_secs = WORKER_DEADLINE.as_secs(),
            "inference workers did not finish shutdown in time; aborting remaining work"
        );
    } else if coordinated {
        tracing::info!("background work stopped cleanly");
    }
}

/// Resolves when the process receives its first termination signal
/// (SIGINT/SIGTERM on Unix; Ctrl-C/Break/Close/Shutdown on Windows). If no
/// handler can be installed, logs the error and never resolves — the process
/// then only stops by external kill, matching a failed signal(2) registration.
pub(crate) async fn wait_for_signal(desktop_managed: bool) {
    if desktop_managed {
        tokio::select! {
            _ = wait_for_os_signal() => {}
            _ = wait_for_parent_control() => {}
        }
    } else {
        wait_for_os_signal().await;
    }
}

async fn wait_for_parent_control() {
    use tokio::io::{AsyncBufReadExt as _, BufReader};
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) if line.trim().eq_ignore_ascii_case("shutdown") => {
                tracing::info!("Desktop parent requested graceful shutdown");
                return;
            }
            Ok(Some(line)) => {
                tracing::warn!(command = %line, "ignored unknown Desktop control command")
            }
            Ok(None) => {
                tracing::info!("Desktop parent control channel closed; shutting down");
                return;
            }
            Err(error) => {
                tracing::warn!(%error, "Desktop parent control channel failed; shutting down");
                return;
            }
        }
    }
}

async fn wait_for_os_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows;
        let mut ctrl_c = windows::ctrl_c().ok();
        let mut ctrl_break = windows::ctrl_break().ok();
        let mut ctrl_close = windows::ctrl_close().ok();
        let mut ctrl_shutdown = windows::ctrl_shutdown().ok();
        if ctrl_c.is_none()
            && ctrl_break.is_none()
            && ctrl_close.is_none()
            && ctrl_shutdown.is_none()
        {
            tracing::error!("failed to install any shutdown signal handler");
            std::future::pending::<()>().await;
        }
        tokio::select! {
            _ = async { ctrl_c.as_mut().unwrap().recv().await }, if ctrl_c.is_some() => {}
            _ = async { ctrl_break.as_mut().unwrap().recv().await }, if ctrl_break.is_some() => {}
            _ = async { ctrl_close.as_mut().unwrap().recv().await }, if ctrl_close.is_some() => {}
            _ = async { ctrl_shutdown.as_mut().unwrap().recv().await }, if ctrl_shutdown.is_some() => {}
        }
    }
}

/// Runs the coordinated cleanup after the first shutdown signal. Called
/// concurrently with axum's graceful HTTP shutdown; `main` joins this before
/// returning. `local_api` says whether the job/scan/cron subsystems were
/// started at all, so cleanup doesn't lazily spawn an actor just to stop it.
/// `inferio` is the local inference manager when `[inference_local]` is
/// enabled. Close admission immediately so queued predicts cannot start
/// while the job queue and writers drain. Wait for worker exits only after
/// the writer flush: the predict path writes nothing to the index DBs once the job
/// queue is stopped, and a wedged GPU batch must not starve the flush
/// inside the coordination grace (queued writes committing is the one
/// guarantee this function exists for). If a worker wedges past the hard
/// exit deadline, the kill-on-close Job Object still reaps it on process
/// exit.
pub(crate) async fn run_cleanup(
    local_api: bool,
    inferio: Option<Arc<ModelManager>>,
    ui: Option<UiServerHandle>,
) {
    tracing::info!(
        "shutdown signal received; stopping gracefully (repeat the signal to force exit)"
    );

    spawn_force_exit_guards();
    if let Some(manager) = &inferio {
        manager.begin_shutdown();
    }

    let cleanup = async {
        // The UI server is stateless, so it goes first: stop the restart
        // loop and kill the node tree outright (no graceful ladder needed).
        if let Some(ui) = ui {
            ui.shutdown().await;
            tracing::info!("UI server stopped");
        }
        if local_api {
            cron::stop_cron_scheduler();
            continuous_scan::stop_continuous_scanning().await;
        }
        if let Some(queue_id) = queue::shutdown_job_queue().await {
            tracing::info!(queue_id, "cancelled running job for shutdown");
        }
        // Transcodes run outside the job queue, so they need their own stop:
        // queued jobs settle as cancelled and running ffmpeg children are
        // killed. No-op when nothing ever asked for a transcode.
        transcode::pool::shutdown_transcode_pool().await;
        // Hand the group-commit queue to the writer before its barrier below.
        output_batch::drain_all_batchers().await;
        let flushed = index_writer::flush_all_writers().await;
        if flushed > 0 {
            tracing::info!(writers = flushed, "index DB writers drained");
        }
    };
    finish_cleanup(cleanup, async {
        if let Some(manager) = inferio {
            manager.shutdown().await;
            tracing::info!("local inference workers stopped");
        }
    })
    .await;
}

/// Cleanup for the standalone `inferio` subcommand: no jobs, cron, scans,
/// or DB writers exist — only the model manager's workers need the graceful
/// stop ladder. Same grace/force-exit envelope as the full gateway.
pub(crate) async fn run_inferio_cleanup(manager: Arc<ModelManager>) {
    tracing::info!(
        "shutdown signal received; stopping gracefully (repeat the signal to force exit)"
    );

    spawn_force_exit_guards();

    finish_cleanup(async {}, manager.shutdown()).await;
}

/// Second-signal immediate exit + hard exit deadline, shared by both
/// cleanup paths. Neither stops workers itself. On Linux the exit fires each
/// worker's PDEATHSIG, and the worker's group guard then kills the helpers
/// in that worker's group.
fn spawn_force_exit_guards() {
    tokio::spawn(async {
        wait_for_signal(false).await;
        // process::exit skips destructors, so buffered file-log output is
        // lost — acceptable on an explicitly forced exit.
        tracing::warn!("second shutdown signal received; exiting immediately");
        std::process::exit(130);
    });
    tokio::spawn(async {
        tokio::time::sleep(FORCE_EXIT_AFTER).await;
        tracing::warn!("shutdown deadline expired; forcing exit");
        std::process::exit(0);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Instant, sleep};

    #[tokio::test(start_paused = true)]
    async fn worker_shutdown_gets_its_drain_after_the_writer_flush() {
        let start = Instant::now();
        let mut stopped = false;
        finish_cleanup(sleep(Duration::from_secs(3)), async {
            assert_eq!(start.elapsed(), Duration::from_secs(3));
            sleep(Duration::from_secs(10)).await;
            stopped = true;
        })
        .await;
        assert!(stopped, "the default unload grace must fit after the flush");
        assert_eq!(start.elapsed(), Duration::from_secs(13));
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_writer_or_worker_cannot_consume_the_hard_exit_deadline() {
        let start = Instant::now();
        let mut attempted = false;
        finish_cleanup(std::future::pending(), async {
            assert_eq!(start.elapsed(), CLEANUP_GRACE);
            attempted = true;
            std::future::pending().await
        })
        .await;
        assert!(attempted);
        assert_eq!(start.elapsed(), WORKER_DEADLINE);
    }
}
