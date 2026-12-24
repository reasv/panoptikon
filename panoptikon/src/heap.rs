//! Returning freed heap memory to the OS (glibc on Linux only).
//!
//! glibc keeps freed blocks in its arenas and hands the pages back only when
//! asked. By default it runs up to eight arenas per core, one per thread in
//! practice, and a block freed in one arena cannot serve a thread bound to
//! another, so a job's buffers, freed on some fifty runtime threads, stayed
//! resident after the job. The Windows heap and macOS malloc release freed
//! pages on their own; there both calls are no-ops.
//!
//! Try to return memory when a job ends. If other work is still in flight,
//! the periodic idle check handles it after that work completes, just as
//! for requests outside jobs.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// How often, at most, the server returns freed memory outside jobs: at the
/// first moment with nothing in flight once this much time has passed since the
/// last trim, if any work finished since. Light polling cannot starve it.
const IDLE_TRIM_PERIOD: Duration = Duration::from_secs(10);

/// The server's in-flight requests and running jobs.
pub static ACTIVITY: LazyLock<Activity> = LazyLock::new(Activity::new);

/// glibc arenas for the whole process. Few enough that freed blocks are
/// reused across threads rather than kept per thread.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const ARENA_MAX: libc::c_int = 4;

/// Cap glibc's arena count at [`ARENA_MAX`], unless the operator set
/// `MALLOC_ARENA_MAX`. Call before any thread starts. Returns whether glibc
/// accepted the cap.
pub fn limit_arenas() -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        if std::env::var_os("MALLOC_ARENA_MAX").is_some() {
            return true;
        }
        // SAFETY: `mallopt` only changes allocator parameters.
        unsafe { libc::mallopt(libc::M_ARENA_MAX, ARENA_MAX) == 1 }
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        true
    }
}

/// Hand every arena's free pages back to the OS (`malloc_trim(0)`). Takes up
/// to a few hundred milliseconds after a large job: call it off the async
/// runtime.
fn return_freed_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `malloc_trim` only releases pages no allocation uses.
    unsafe {
        libc::malloc_trim(0);
    }
}

/// The job watcher drops its activity guard before calling this off the
/// async runtime. A busy server keeps its dirty flag for the next idle check.
pub fn trim_after_job() {
    ACTIVITY.trim_if_idle(0);
}

/// A cancelled job can leave its decoding and scanning tasks running on the
/// blocking pool. Count each task until its closure actually returns.
pub fn spawn_blocking<F, R>(work: F) -> tokio::task::JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    ACTIVITY.spawn_blocking(work)
}

/// Work in progress, and whether any has finished since the last idle trim.
pub struct Activity {
    started: Instant,
    busy: AtomicUsize,
    /// Milliseconds after `started` of the last idle trim.
    last_trim_ms: AtomicU64,
    /// Work finished since the last idle trim.
    dirty: AtomicBool,
}

/// One request or job; it counts as work until dropped.
pub struct Busy<'a>(&'a Activity);

impl Activity {
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            busy: AtomicUsize::new(0),
            last_trim_ms: AtomicU64::new(0),
            dirty: AtomicBool::new(false),
        }
    }

    pub fn enter(&self) -> Busy<'_> {
        self.busy.fetch_add(1, Ordering::SeqCst);
        Busy(self)
    }

    fn spawn_blocking<F, R>(&'static self, work: F) -> tokio::task::JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let busy = self.enter();
        tokio::task::spawn_blocking(move || {
            let _busy = busy;
            work()
        })
    }

    /// Requests, jobs and their blocking tasks in flight.
    pub fn busy(&self) -> usize {
        self.busy.load(Ordering::SeqCst)
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Recheck on the blocking thread. Requests may have arrived while
    /// waiting for the thread pool.
    fn trim_if_idle(&self, period_ms: u64) {
        if self.take_trim(self.elapsed_ms(), period_ms) {
            return_freed_memory();
        }
    }

    fn trim_due(&self, now_ms: u64, period_ms: u64) -> bool {
        self.busy() == 0
            && now_ms.saturating_sub(self.last_trim_ms.load(Ordering::SeqCst)) >= period_ms
            && self.dirty.load(Ordering::SeqCst)
    }

    /// Whether to trim at `now_ms`: nothing in flight, work finished since
    /// the last trim, and at least `period_ms` since it. Records the trim.
    fn take_trim(&self, now_ms: u64, period_ms: u64) -> bool {
        let due = self.trim_due(now_ms, period_ms) && self.dirty.swap(false, Ordering::SeqCst);
        if due {
            self.last_trim_ms.store(now_ms, Ordering::SeqCst);
        }
        due
    }
}

impl Default for Activity {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.dirty.store(true, Ordering::SeqCst);
        self.0.busy.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A streamed file can outlive its handler by minutes. Mark the heap dirty
/// again when the stream finishes or disconnects. Counting open streams as
/// busy would prevent an idle trim for the lifetime of an SSE subscription.
struct BodyFinished(&'static Activity);

impl Drop for BodyFinished {
    fn drop(&mut self) {
        self.0.dirty.store(true, Ordering::SeqCst);
    }
}

fn track_body(activity: &'static Activity, body: axum::body::Body) -> axum::body::Body {
    use axum::body::HttpBody;
    use http_body_util::BodyExt;

    if body.is_end_stream() {
        return body;
    }
    // map_err holds the guard until the body drops, preserving the size
    // hint, trailers and data frames without buffering or copying them.
    let finished = BodyFinished(activity);
    axum::body::Body::new(body.map_err(move |error| {
        let _ = &finished;
        error
    }))
}

/// Middleware: every request counts as work while its handler runs.
pub async fn track_request(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let _busy = ACTIVITY.enter();
    let response = next.run(request).await;
    if cfg!(all(target_os = "linux", target_env = "gnu")) {
        response.map(|body| track_body(&ACTIVITY, body))
    } else {
        response
    }
}

/// Return freed memory outside jobs, at most every [`IDLE_TRIM_PERIOD`] and
/// only when nothing is in flight. Call once, inside the runtime. Only glibc
/// keeps freed memory, so elsewhere nothing is spawned.
pub fn spawn_idle_trim() {
    if !cfg!(all(target_os = "linux", target_env = "gnu")) {
        return;
    }
    let period_ms = u64::try_from(IDLE_TRIM_PERIOD.as_millis()).unwrap_or(u64::MAX);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if ACTIVITY.trim_due(ACTIVITY.elapsed_ms(), period_ms) {
                let _ = tokio::task::spawn_blocking(move || ACTIVITY.trim_if_idle(period_ms)).await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_idle_trim_needs_finished_work_and_nothing_in_flight() {
        let activity = Activity::new();
        assert!(!activity.take_trim(20_000, 10_000), "no work yet");
        let request = activity.enter();
        let job = activity.enter();
        drop(request);
        assert!(!activity.take_trim(20_000, 10_000), "a job is running");
        drop(job);
        assert!(activity.take_trim(20_000, 10_000));
        assert!(
            !activity.take_trim(40_000, 10_000),
            "nothing finished since"
        );
        drop(activity.enter());
        assert!(
            !activity.take_trim(25_000, 10_000),
            "too soon after the last trim"
        );
        assert!(activity.take_trim(30_000, 10_000));
    }

    /// The job-end hook ignores the periodic cooldown, but another request
    /// still defers its trim until the server goes idle.
    #[test]
    fn a_request_defers_a_job_end_trim() {
        let activity = Activity::new();
        let request = activity.enter();
        let job = activity.enter();
        drop(job);
        assert!(!activity.take_trim(5, 0));
        drop(request);
        assert!(activity.take_trim(10_000, 10_000));
        drop(activity.enter());
        assert!(activity.take_trim(10_001, 0));
        assert!(!activity.take_trim(20_001, 10_000));
    }

    /// Cancellation can detach a blocking decoder. No trim can run until
    /// its allocations are released even if the caller drops the handle.
    #[tokio::test]
    async fn a_cancelled_job_keeps_its_blocking_task_busy() {
        let activity: &'static Activity = Box::leak(Box::default());
        let job = activity.enter();
        let (ready, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let task = activity.spawn_blocking(move || {
            ready.send(()).unwrap();
            wait.recv().unwrap();
        });
        started.await.unwrap();
        task.abort();
        drop(job);
        assert!(!activity.take_trim(100, 0));
        assert_eq!(activity.busy(), 1);
        release.send(()).unwrap();
        task.await.unwrap();
        assert!(activity.take_trim(10_100, 10_000));
    }

    /// A stream dropping after the handler's idle trim schedules another,
    /// both on normal completion and on a client disconnect.
    #[tokio::test]
    async fn a_response_body_marks_the_heap_dirty_when_released() {
        use axum::body::{Body, HttpBody};

        let activity: &'static Activity = Box::leak(Box::default());
        for read in [true, false] {
            let handler = activity.enter();
            let body = track_body(activity, Body::from("hello"));
            assert_eq!(body.size_hint().exact(), Some(5));
            drop(handler);
            assert!(activity.take_trim(0, 0));
            assert!(!activity.take_trim(0, 0));
            if read {
                assert_eq!(axum::body::to_bytes(body, 5).await.unwrap(), "hello");
            } else {
                drop(body);
            }
            assert!(activity.take_trim(0, 0));
        }
    }

    /// A page polling every 2.5 s never leaves 10 s without a request; the
    /// trim still runs every period, between two polls.
    #[test]
    fn light_polling_does_not_starve_the_idle_trim() {
        let activity = Activity::new();
        let mut trims = Vec::new();
        for now in (0..60_000u64).step_by(100) {
            // Each poll is in flight for 200 ms; the check runs every second.
            let _poll = (now % 2_500 < 200).then(|| activity.enter());
            if now % 1_000 == 0 && activity.take_trim(now, 10_000) {
                trims.push(now);
            }
        }
        assert_eq!(trims, [11_000, 21_000, 31_000, 41_000, 51_000]);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn glibc_accepts_the_arena_cap() {
        assert!(limit_arenas());
    }

    /// Pages of `[start, start + len)` that are resident, whole pages only.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn resident_pages(start: usize, len: usize) -> (usize, usize) {
        // SAFETY: sysconf has no preconditions.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        let first = start.div_ceil(page) * page;
        let end = (start + len) / page * page;
        if end <= first {
            return (0, 0);
        }
        let pages = (end - first) / page;
        let mut vec = vec![0u8; pages];
        // SAFETY: the range lies inside a live heap mapping; `vec` has one
        // byte per page.
        let rc =
            unsafe { libc::mincore(first as *mut libc::c_void, end - first, vec.as_mut_ptr()) };
        assert_eq!(rc, 0, "mincore failed");
        (vec.iter().filter(|byte| **byte & 1 == 1).count(), pages)
    }

    /// Blocks freed between live ones stay resident, since glibc returns only
    /// the top of a heap by itself; the trim releases their pages.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn the_trim_releases_blocks_freed_between_live_ones() {
        std::thread::spawn(|| {
            const BLOCK: usize = 100 * 1024;
            let mut blocks: Vec<Vec<u8>> = (0..256).map(|_| vec![1u8; BLOCK]).collect();
            let freed: Vec<usize> = blocks
                .iter()
                .step_by(2)
                .map(|b| b.as_ptr() as usize)
                .collect();
            let mut index = 0;
            blocks.retain(|_| {
                index += 1;
                index % 2 == 0
            });
            let resident = || {
                freed
                    .iter()
                    .map(|start| resident_pages(*start, BLOCK))
                    .fold((0, 0), |(r, t), (dr, dt)| (r + dr, t + dt))
            };
            let (kept, total) = resident();
            return_freed_memory();
            let (left, _) = resident();
            drop(blocks);
            assert!(total > 0);
            assert!(
                kept * 4 > total * 3,
                "only {kept} of {total} freed pages stayed resident"
            );
            assert!(
                left * 4 < total,
                "{left} of {total} freed pages are still resident"
            );
        })
        .join()
        .unwrap();
    }
}
