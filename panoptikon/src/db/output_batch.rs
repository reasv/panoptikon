//! Group commit for the extraction job's index writes. The writer's cost is
//! commits, not rows, so writes are coalesced: the first submitter flushes
//! immediately, and whatever arrives while that group is in the writer forms
//! the next one. No timer: a group closes when the previous commit returns.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, oneshot};

use crate::api_error::ApiError;
use crate::db::index_writer::{
    IndexDbWriterMessage, LOCKED, OutputWriteUnit, call_index_db_writer,
};

type ApiResult<T> = std::result::Result<T, ApiError>;

/// The most items one transaction takes, bounding one group's dirty pages and
/// the work one rollback throws away.
const MAX_GROUP_ITEMS: usize = 256;

/// How long finished results wait for another program to unlock the database.
const LOCK_PATIENCE: Duration = Duration::from_secs(300);

static BATCHERS: OnceLock<Mutex<HashMap<String, Arc<Batcher>>>> = OnceLock::new();

struct Batcher {
    index_db: String,
    queue: StdMutex<Queue>,
}

impl Batcher {
    /// The queue lock, poison tolerant: a panicked flush leaves the queue to
    /// [`FlushGuard`].
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|err| err.into_inner())
    }
}

#[derive(Default)]
struct Queue {
    pending: Vec<Submission>,
    /// True while a flush task is draining the queue.
    flushing: bool,
    /// Woken when the queue next goes idle (the shutdown drain).
    idle_waiters: Vec<oneshot::Sender<()>>,
}

struct Submission {
    unit: OutputWriteUnit,
    reply: oneshot::Sender<ApiResult<()>>,
}

/// Queues one completed item's index write and waits for this item's own
/// result; only losing the writer fails the whole group.
pub(crate) async fn write_output(index_db: &str, unit: OutputWriteUnit) -> ApiResult<()> {
    let rx = submit_output(index_db, unit).await;
    rx.await
        .unwrap_or_else(|_| Err(ApiError::internal("Index DB writer dropped response")))
}

/// Queues the write and hands back the channel its result will arrive on.
async fn submit_output(index_db: &str, unit: OutputWriteUnit) -> oneshot::Receiver<ApiResult<()>> {
    let batcher = batcher_for(index_db).await;
    let (reply, rx) = oneshot::channel();
    let flush = {
        let mut queue = batcher.lock();
        queue.pending.push(Submission { unit, reply });
        if queue.flushing {
            false
        } else {
            queue.flushing = true;
            true
        }
    };
    if flush {
        // Detached, so a cancelled submitter cannot strand `flushing` true.
        tokio::spawn(flush_groups(batcher));
    }
    rx
}

/// Wait for the flush that owns the pending writes, without holding the
/// registry or queue lock. A failed flush releases these waiters too.
async fn wait_for_idle(batcher: &Batcher) {
    let wait = {
        let mut queue = batcher.lock();
        if !queue.flushing && queue.pending.is_empty() {
            return;
        }
        let (tx, rx) = oneshot::channel();
        queue.idle_waiters.push(tx);
        rx
    };
    let _ = wait.await;
}

/// After joining an interrupted job's item tasks, let this index's queued
/// writes finish before recounting or removing the job's outputs.
pub(crate) async fn drain_batcher(index_db: &str) {
    let Some(batchers) = BATCHERS.get() else {
        return;
    };
    let batcher = batchers.lock().await.get(index_db).cloned();
    if let Some(batcher) = batcher {
        wait_for_idle(&batcher).await;
    }
}

/// Waits until every queued write has been handed to the index writer.
/// Shutdown calls this before the writer's own barrier.
pub(crate) async fn drain_all_batchers() {
    let Some(batchers) = BATCHERS.get() else {
        return;
    };
    let all: Vec<Arc<Batcher>> = batchers.lock().await.values().cloned().collect();
    for batcher in all {
        wait_for_idle(&batcher).await;
    }
}

async fn batcher_for(index_db: &str) -> Arc<Batcher> {
    let batchers = BATCHERS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = batchers.lock().await;
    guard
        .entry(index_db.to_string())
        .or_insert_with(|| {
            Arc::new(Batcher {
                index_db: index_db.to_string(),
                queue: StdMutex::new(Queue::default()),
            })
        })
        .clone()
}

/// Runs when the flush task ends without draining the queue (a panic): frees
/// `flushing`, fails the queued writes and releases the shutdown drain.
struct FlushGuard {
    batcher: Arc<Batcher>,
    /// Set by the normal ending, which clears `flushing` itself: the guard must
    /// not touch a queue a later submitter may already own.
    drained: bool,
}

impl Drop for FlushGuard {
    fn drop(&mut self) {
        if self.drained {
            return;
        }
        let (stranded, waiters) = {
            let mut queue = self.batcher.lock();
            queue.flushing = false;
            (
                std::mem::take(&mut queue.pending),
                std::mem::take(&mut queue.idle_waiters),
            )
        };
        tracing::error!(
            index_db = self.batcher.index_db,
            queued = stranded.len(),
            "the index write batch task ended early; failing the writes it left queued"
        );
        fail_group(
            stranded.into_iter().map(|s| s.reply).collect(),
            &ApiError::internal("Index DB write batch failed"),
        );
        for waiter in waiters {
            let _ = waiter.send(());
        }
    }
}

async fn flush_groups(batcher: Arc<Batcher>) {
    let mut guard = FlushGuard {
        batcher: batcher.clone(),
        drained: false,
    };
    let mut locked_since = None;
    let idle = loop {
        let group = {
            let mut queue = batcher.lock();
            if queue.pending.is_empty() {
                // Cleared under the lock that found the queue empty, so a new
                // write spawns its own task.
                queue.flushing = false;
                guard.drained = true;
                break std::mem::take(&mut queue.idle_waiters);
            }
            let take = queue.pending.len().min(MAX_GROUP_ITEMS);
            queue.pending.drain(..take).collect::<Vec<_>>()
        };
        write_group(&batcher.index_db, group, &mut locked_since).await;
    };
    for waiter in idle {
        let _ = waiter.send(());
    }
}

/// Test-only: the index DB whose next group's write panics, so the flush
/// task's guard can be exercised. Named, so a panic armed by one test cannot
/// land in another running beside it.
#[cfg(test)]
static PANIC_ON_DB: StdMutex<Option<String>> = StdMutex::new(None);

#[cfg(test)]
fn take_armed_panic(index_db: &str) -> bool {
    let mut armed = PANIC_ON_DB.lock().unwrap_or_else(|err| err.into_inner());
    if armed.as_deref() == Some(index_db) {
        *armed = None;
        return true;
    }
    false
}

/// `locked_since`: when the database was first found locked, `None` while it is
/// not. Other writes get their turn between two tries.
async fn write_group(index_db: &str, group: Vec<Submission>, locked_since: &mut Option<Instant>) {
    #[cfg(test)]
    if take_armed_panic(index_db) {
        // After a yield, so the test can queue writes behind the group that
        // is about to die and see what the guard does with them.
        tokio::task::yield_now().await;
        panic!("injected index write batch panic");
    }
    let mut units = Vec::with_capacity(group.len());
    let mut replies = Vec::with_capacity(group.len());
    for submission in group {
        units.push(submission.unit);
        replies.push(submission.reply);
    }
    let result = loop {
        // An interrupted job has dropped its receivers and must not wait.
        if locked_since.is_some() && replies.iter().all(oneshot::Sender::is_closed) {
            return;
        }
        let result = call_index_db_writer(index_db, |reply| IndexDbWriterMessage::WriteOutputs {
            units: units.clone(),
            reply,
        })
        .await;
        let locked = |result: &ApiResult<()>| result.as_ref().is_err_and(|e| e.detail() == LOCKED);
        if !matches!(&result, Ok(results) if results.iter().all(locked)) {
            *locked_since = None;
            break result;
        }
        if locked_since.get_or_insert_with(Instant::now).elapsed() >= LOCK_PATIENCE {
            tracing::error!(items = replies.len(), "giving up results: {LOCKED}");
            break result;
        }
    };

    match result {
        // One result per unit, in the order they were sent.
        Ok(results) if results.len() == replies.len() => {
            for (reply, result) in replies.into_iter().zip(results) {
                let _ = reply.send(result);
            }
        }
        Ok(_) => fail_group(
            replies,
            &ApiError::internal("Index DB writer returned a mismatched group"),
        ),
        // A writer error, not an item's: every submitter gets it.
        Err(err) => fail_group(replies, &err),
    }
}

fn fail_group(replies: Vec<oneshot::Sender<ApiResult<()>>>, err: &ApiError) {
    for reply in replies {
        let _ = reply.send(Err(err.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::index_writer::{extraction_test_db, tag_unit};
    use crate::test_utils::test_data_dir;

    async fn tag_links(index_db: &str) -> i64 {
        let mut conn = crate::db::open_index_db_read_no_user_data(index_db)
            .await
            .unwrap();
        sqlx::query_scalar("SELECT COUNT(*) FROM tags_items")
            .fetch_one(&mut conn)
            .await
            .unwrap()
    }

    /// Holds the index's write lock until it is rolled back or dropped.
    async fn lock(index_db: &str) -> sqlx::SqliteConnection {
        let mut blocker = crate::db::open_index_db_write_no_user_data(index_db)
            .await
            .unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut blocker)
            .await
            .unwrap();
        blocker
    }

    // Shutdown aborts the job's tasks, so writes can be sitting here with
    // nobody awaiting them. The drain has to put them in the writer before
    // the writer's own barrier runs, or that barrier proves nothing.
    #[tokio::test]
    async fn the_shutdown_drain_commits_what_is_still_queued() {
        let _test_env = test_data_dir();
        let (index_db, job_id) = extraction_test_db(3).await;

        // The write lock is held for 300 ms, long enough that a drain which
        // does not actually wait would be back before the group commits.
        let mut blocker = crate::db::open_index_db_write_no_user_data(&index_db)
            .await
            .unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut blocker)
            .await
            .unwrap();

        // Submitted and then abandoned, exactly as an aborted job leaves them.
        for sha in ["sha0", "sha1", "sha2"] {
            let _abandoned = submit_output(&index_db, tag_unit(job_id, sha, &["cat"])).await;
        }
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
        });

        drain_all_batchers().await;

        assert_eq!(
            tag_links(&index_db).await,
            3,
            "the drain returned before the queued writes had committed"
        );
    }

    #[tokio::test]
    async fn a_job_drain_waits_for_its_abandoned_outputs_only() {
        let _test_env = test_data_dir();
        let (index_db, job_id) = extraction_test_db(2).await;
        let (unrelated, _) = extraction_test_db(1).await;
        let mut blocker = crate::db::open_index_db_write_no_user_data(&index_db)
            .await
            .unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut blocker)
            .await
            .unwrap();
        for sha in ["sha0", "sha1"] {
            drop(submit_output(&index_db, tag_unit(job_id, sha, &["cat"])).await);
            tokio::task::yield_now().await;
        }
        let drain = drain_batcher(&index_db);
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        tokio::time::timeout(std::time::Duration::from_secs(5), drain_batcher(&unrelated))
            .await
            .expect("one blocked index must not block other drains");
        sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), drain)
            .await
            .expect("the writes have been released");
        assert_eq!(tag_links(&index_db).await, 2);
    }

    // The lock outlasts two busy timeouts of 5 s.
    #[tokio::test]
    async fn finished_results_wait_for_a_locked_database() {
        let _test_env = test_data_dir();
        let (index_db, job_id) = extraction_test_db(1).await;
        let mut blocker = lock(&index_db).await;
        let (written, ()) = tokio::join!(
            write_output(&index_db, tag_unit(job_id, "sha0", &["cat"])),
            async {
                tokio::time::sleep(Duration::from_secs(11)).await;
                sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
            }
        );
        assert!(written.is_ok(), "{written:?}");
        assert_eq!(tag_links(&index_db).await, 1);
    }

    #[tokio::test]
    async fn an_interrupted_job_does_not_wait_for_a_locked_database() {
        let _test_env = test_data_dir();
        let (index_db, job_id) = extraction_test_db(2).await;
        let _blocker = lock(&index_db).await;
        // Two groups: the second is queued behind the first one's try.
        for sha in ["sha0", "sha1"] {
            drop(submit_output(&index_db, tag_unit(job_id, sha, &["cat"])).await);
            tokio::task::yield_now().await;
        }
        tokio::time::timeout(Duration::from_secs(9), drain_batcher(&index_db))
            .await
            .expect("one busy timeout is enough for writes nobody waits for");
    }

    // A panic in the flush task must not wedge the queue: `flushing` goes
    // back to false, the writes it left queued are told, and the next write
    // still goes through.
    #[tokio::test]
    async fn a_panicking_flush_frees_the_queue_and_fails_its_writes() {
        let _test_env = test_data_dir();
        let (index_db, job_id) = extraction_test_db(3).await;
        *PANIC_ON_DB.lock().unwrap() = Some(index_db.clone());

        let first = submit_output(&index_db, tag_unit(job_id, "sha0", &["cat"])).await;
        // The flush task now holds the first group and is at the injection's
        // yield, so these two land in `pending` behind it.
        tokio::task::yield_now().await;
        let second = submit_output(&index_db, tag_unit(job_id, "sha1", &["hat"])).await;
        let third = submit_output(&index_db, tag_unit(job_id, "sha2", &["bat"])).await;

        let drain = drain_batcher(&index_db);
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(
            first.await.is_err(),
            "the panicking group's own submitter loses its reply channel"
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), drain)
            .await
            .expect("a failed flush must release an interrupted job");
        for rx in [second, third] {
            let answered = rx.await.expect("the guard answers the writes it strands");
            assert!(answered.is_err(), "a stranded write is failed, not lost");
        }
        assert_eq!(
            tag_links(&index_db).await,
            0,
            "the panicking group wrote nothing"
        );

        assert!(
            write_output(&index_db, tag_unit(job_id, "sha0", &["cat"]))
                .await
                .is_ok(),
            "the queue keeps working after a flush task dies"
        );
        assert_eq!(tag_links(&index_db).await, 1);
    }

    // Each submitter gets its own verdict, not the group's: the item that
    // could not be written fails, and its neighbours in the same transaction
    // still report success.
    #[tokio::test]
    async fn every_submitter_gets_its_own_result() {
        let _test_env = test_data_dir();
        let (index_db, job_id) = extraction_test_db(2).await;

        let (first, poisoned, second) = tokio::join!(
            write_output(&index_db, tag_unit(job_id, "sha0", &["cat"])),
            write_output(&index_db, tag_unit(job_id, "missing", &["ghost"])),
            write_output(&index_db, tag_unit(job_id, "sha1", &["hat"])),
        );
        assert!(first.is_ok());
        assert!(
            poisoned.is_err(),
            "the unwritable item must fail on its own"
        );
        assert!(second.is_ok());

        let mut conn = crate::db::open_index_db_read_no_user_data(&index_db)
            .await
            .unwrap();
        let written: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tags_items")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(written, 2, "both writable items landed");
    }
}
