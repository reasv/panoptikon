//! Child-process lifetime plumbing: a kill-on-close job object (Windows),
//! console detachment, the Unix counterparts ([`die_with_parent`],
//! [`kill_process_group`]) and the out-of-memory kill order
//! ([`first_oom_victim`]).
//!
//! Invariant: on Linux the parent-death signal is tied to the forking *thread*,
//! so every armed spawn goes through one permanently alive thread
//! ([`spawn_supervised`], [`spawn_supervised_tokio`]).

/// The spawn settings `std` and `tokio` `Command` expose under different names.
pub(crate) trait SpawnCommand {
    #[cfg(windows)]
    fn set_creation_flags(&mut self, flags: u32);
    #[cfg(unix)]
    fn set_process_group(&mut self, pgid: i32);
    /// # Safety
    /// Post-fork in the child: only async-signal-safe calls.
    #[cfg(target_os = "linux")]
    unsafe fn set_pre_exec(
        &mut self,
        hook: Box<dyn FnMut() -> std::io::Result<()> + Send + Sync + 'static>,
    );
}

impl SpawnCommand for std::process::Command {
    #[cfg(windows)]
    fn set_creation_flags(&mut self, flags: u32) {
        use std::os::windows::process::CommandExt;
        self.creation_flags(flags);
    }
    #[cfg(unix)]
    fn set_process_group(&mut self, pgid: i32) {
        use std::os::unix::process::CommandExt;
        self.process_group(pgid);
    }
    #[cfg(target_os = "linux")]
    unsafe fn set_pre_exec(
        &mut self,
        hook: Box<dyn FnMut() -> std::io::Result<()> + Send + Sync + 'static>,
    ) {
        use std::os::unix::process::CommandExt;
        unsafe {
            self.pre_exec(hook);
        }
    }
}

impl SpawnCommand for tokio::process::Command {
    #[cfg(windows)]
    fn set_creation_flags(&mut self, flags: u32) {
        self.creation_flags(flags);
    }
    #[cfg(unix)]
    fn set_process_group(&mut self, pgid: i32) {
        self.process_group(pgid);
    }
    #[cfg(target_os = "linux")]
    unsafe fn set_pre_exec(
        &mut self,
        hook: Box<dyn FnMut() -> std::io::Result<()> + Send + Sync + 'static>,
    ) {
        unsafe {
            self.pre_exec(hook);
        }
    }
}

/// Keep console signals for the gateway alone (`CREATE_NEW_PROCESS_GROUP` on
/// Windows, `setsid` on Unix), so a Ctrl-C does not kill children before the
/// supervisor stops them.
pub(crate) fn detach_from_console<C: SpawnCommand>(command: &mut C) {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW};
        command.set_creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
    }
    #[cfg(unix)]
    {
        command.set_process_group(0);
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = command;
    }
}

/// Make the child die when the gateway does, even when no gateway code runs
/// (`process::exit`, an external SIGKILL, an OOM kill).
///
/// The kernel sends the SIGKILL when the forking *thread* exits, not the
/// process (`man 2 prctl`), so callers must use [`spawn_supervised`] or
/// [`spawn_supervised_tokio`]. Tokio threads do not qualify: `block_in_place`
/// can move one into the blocking pool, which retires idle threads after 10 s.
/// No-op on Windows (job object) and macOS (no `prctl`).
pub(crate) fn die_with_parent<C: SpawnCommand>(command: &mut C) {
    #[cfg(target_os = "linux")]
    {
        let gateway = std::process::id() as libc::pid_t;
        // SAFETY: post-fork in the child; prctl/getppid/_exit are
        // async-signal-safe.
        unsafe {
            command.set_pre_exec(Box::new(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // The gateway may have died between fork and prctl.
                if libc::getppid() != gateway {
                    libc::_exit(127);
                }
                Ok(())
            }));
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = command;
    }
}

/// Make the child the first process the Linux kernel kills when the host runs
/// out of memory (`oom_score_adj = 1000`), so a batch that outgrows RAM costs
/// the child and not another program. Its own children inherit the value.
/// Best effort: a failed write leaves the default. No-op off Linux.
pub(crate) fn first_oom_victim<C: SpawnCommand>(command: &mut C) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: post-fork in the child; open/write/close are
        // async-signal-safe.
        unsafe {
            command.set_pre_exec(Box::new(|| {
                let fd = libc::open(c"/proc/self/oom_score_adj".as_ptr(), libc::O_WRONLY);
                if fd >= 0 {
                    libc::write(fd, c"1000".as_ptr().cast(), 4);
                    libc::close(fd);
                }
                Ok(())
            }));
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = command;
    }
}

/// Work handed to the spawner thread.
type SpawnJob = Box<dyn FnOnce() + Send + 'static>;

/// The one thread every [`die_with_parent`]-armed child is forked from. It
/// never exits, since PR_SET_PDEATHSIG ties the children to it.
static SPAWNER: std::sync::OnceLock<std::sync::Mutex<std::sync::mpsc::Sender<SpawnJob>>> =
    std::sync::OnceLock::new();

/// Hand one job to the spawner thread, starting it if this is the first.
fn submit(job: SpawnJob) -> std::io::Result<()> {
    let sender = SPAWNER.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<SpawnJob>();
        std::thread::Builder::new()
            .name("panoptikon-spawner".to_owned())
            // Also the stack the child's pre-exec hook runs on: keep small.
            .stack_size(512 * 1024)
            .spawn(move || {
                for job in rx {
                    // A panicking job must not end the thread (that would
                    // SIGKILL every child forked from it); its caller sees a
                    // spawn error.
                    if let Err(payload) =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(job))
                    {
                        let reason = payload
                            .downcast_ref::<&str>()
                            .copied()
                            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                            .unwrap_or("a non-string panic payload");
                        tracing::error!(
                            "a supervised spawn panicked ({reason}); its caller sees a failed \
                             spawn, and the spawner thread survives so that no already-forked \
                             child is killed by the kernel"
                        );
                    }
                }
            })
            .expect("the process spawner thread must start");
        std::sync::Mutex::new(tx)
    });
    let sender = sender.lock().unwrap_or_else(|err| err.into_inner());
    sender.send(job).map_err(|_| {
        std::io::Error::other("the process spawner thread is gone; cannot spawn children")
    })
}

/// Error when the spawner thread gave no answer.
const NO_ANSWER: &str =
    "the supervised spawn produced no answer (it panicked, or the spawner thread is gone)";

/// Spawn a `std` child from the spawner thread, blocking for one fork+exec.
pub(crate) fn spawn_supervised(
    command: std::process::Command,
) -> std::io::Result<std::process::Child> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    submit(Box::new(move || {
        let mut command = command;
        let _ = tx.send(command.spawn());
    }))?;
    rx.recv()
        .unwrap_or_else(|_| Err(std::io::Error::other(NO_ANSWER)))
}

/// Async counterpart of [`spawn_supervised`]. The child is spawned inside the
/// caller's runtime (`Handle::enter()`), the one that will `wait()` on it.
/// Panics outside a tokio runtime.
pub(crate) async fn spawn_supervised_tokio(
    command: tokio::process::Command,
) -> std::io::Result<tokio::process::Child> {
    let handle = tokio::runtime::Handle::current();
    let (tx, rx) = tokio::sync::oneshot::channel();
    submit(Box::new(move || {
        let mut command = command;
        // Held across the send, so an abandoned child is also dropped here.
        let _guard = handle.enter();
        if let Err(Ok(mut child)) = tx.send(command.spawn()) {
            // The caller went away before the reply, so nothing supervises this
            // child: kill it here, group first to take any helpers with it.
            kill_process_group(&child);
            let _ = child.start_kill();
        }
    }))?;
    rx.await
        .unwrap_or_else(|_| Err(std::io::Error::other(NO_ANSWER)))
}

/// SIGKILL the child's whole process group (it leads its own group, see
/// `detach_from_console`). No-op once the child is reaped. Windows: job object.
pub(crate) fn kill_process_group(child: &tokio::process::Child) {
    kill_process_group_pid(child.id());
}

/// [`kill_process_group`] by pid. A `std` child's `id()` survives reaping, so
/// only call it while the child is unreaped.
pub(crate) fn kill_process_group_pid(pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pid {
        // Errors (ESRCH: group already gone) are irrelevant by design.
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

pub(crate) struct JobGuard {
    #[cfg(windows)]
    _job: Option<windows_job::Job>,
    /// Makes the guard `!Sync` everywhere, as the Windows job handle does.
    _not_sync: std::marker::PhantomData<std::cell::Cell<()>>,
}

impl JobGuard {
    /// Close the job object, reaping grandchildren still inside it.
    pub(crate) fn release(self) {}

    pub(crate) fn assign(child: &std::process::Child) -> JobGuard {
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            Self::from_raw_handle(child.as_raw_handle())
        }
        #[cfg(not(windows))]
        {
            let _ = child;
            JobGuard {
                _not_sync: std::marker::PhantomData,
            }
        }
    }

    /// Assign a tokio child. On Windows the raw handle is only available
    /// before the child is reaped; `None` degrades to an unarmed guard.
    pub(crate) fn assign_tokio(child: &tokio::process::Child) -> JobGuard {
        #[cfg(windows)]
        {
            match child.raw_handle() {
                Some(handle) => Self::from_raw_handle(handle),
                None => {
                    tracing::warn!(
                        "child already reaped; no job object assigned to its process tree"
                    );
                    JobGuard {
                        _job: None,
                        _not_sync: std::marker::PhantomData,
                    }
                }
            }
        }
        #[cfg(not(windows))]
        {
            let _ = child;
            JobGuard {
                _not_sync: std::marker::PhantomData,
            }
        }
    }

    #[cfg(windows)]
    fn from_raw_handle(handle: std::os::windows::io::RawHandle) -> JobGuard {
        let job = windows_job::Job::assign_handle(handle);
        if job.is_none() {
            tracing::warn!(
                "failed to create job object; child process tree may outlive the gateway"
            );
        }
        JobGuard {
            _job: job,
            _not_sync: std::marker::PhantomData,
        }
    }
}

#[cfg(windows)]
mod windows_job {
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };

    pub(super) struct Job(HANDLE);

    // Used only to close the job object once, and it is thread-safe.
    unsafe impl Send for Job {}

    impl Job {
        /// Misses children spawned before this (std cannot spawn suspended).
        pub(super) fn assign_handle(process: std::os::windows::io::RawHandle) -> Option<Job> {
            unsafe {
                let handle = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if handle.is_null() {
                    return None;
                }
                // Owns the handle from here on, so early returns close it.
                let job = Job(handle);
                let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                if SetInformationJobObject(
                    handle,
                    JobObjectExtendedLimitInformation,
                    (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                ) == 0
                {
                    return None;
                }
                if AssignProcessToJobObject(handle, process as HANDLE) == 0 {
                    return None;
                }
                Some(job)
            }
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;
    use std::process::{Command, ExitStatus, Stdio};
    use std::time::{Duration, Instant};

    /// A long-lived child armed exactly the way every supervised spawn is.
    fn armed_sleeper() -> Command {
        let mut command = Command::new("sleep");
        command
            .arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        detach_from_console(&mut command);
        die_with_parent(&mut command);
        command
    }

    /// Poll for the child's exit up to `within`; `None` means still running.
    fn wait_for_exit(child: &mut std::process::Child, within: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + within;
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The negative control, and the reason the spawner exists: a child forked
    /// on a thread that then exits is SIGKILLed while its owning process is
    /// perfectly alive.
    #[test]
    fn a_child_forked_on_a_thread_that_exits_is_killed_by_the_kernel() {
        let mut child = std::thread::spawn(|| armed_sleeper().spawn().expect("spawn sleep"))
            .join()
            .expect("the forking thread finished");
        let status = wait_for_exit(&mut child, Duration::from_secs(5))
            .expect("the kernel killed it when its forking thread exited");
        assert_eq!(
            status.signal(),
            Some(libc::SIGKILL),
            "PR_SET_PDEATHSIG delivers SIGKILL: {status}"
        );
    }

    /// And the fix: through the spawner, it outlives the thread that asked.
    #[test]
    fn a_child_forked_by_the_spawner_outlives_the_requesting_thread() {
        let mut child =
            std::thread::spawn(|| spawn_supervised(armed_sleeper()).expect("spawn sleep"))
                .join()
                .expect("the requesting thread finished");
        let died = wait_for_exit(&mut child, Duration::from_millis(750));
        let alive = died.is_none();
        // Reaped either way, so a failure does not leak a `sleep`.
        let _ = child.kill();
        let _ = child.wait();
        assert!(
            alive,
            "the child must survive its requester: {died:?} (spawner thread gone?)"
        );
    }

    /// The armed child and what it spawns are the kernel's first choice when
    /// the host runs out of memory; the process that spawned them is not.
    #[test]
    fn an_armed_child_is_the_first_oom_victim() {
        let own = || std::fs::read_to_string("/proc/self/oom_score_adj").expect("readable");
        let before = own();
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg("cat /proc/$$/oom_score_adj /proc/self/oom_score_adj")
            .stdin(Stdio::null())
            .stderr(Stdio::null());
        first_oom_victim(&mut command);
        let output = command.output().expect("ran sh");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "1000\n1000\n",
            "the child, then a process it spawned"
        );
        assert_eq!(own(), before, "the spawning process is left alone");
    }

    /// One panicking job must not end the thread, because ending it is how
    /// every child forked from it dies — and the tokio flavour panics when the
    /// current runtime has no I/O driver.
    #[test]
    fn a_panicking_job_does_not_take_the_spawner_with_it() {
        // Forked before the panic; its survival is the assertion.
        let mut before = spawn_supervised(armed_sleeper()).expect("spawn sleep");

        const PANIC: &str = "a spawn job panicked";
        let (ran, unwound) = std::sync::mpsc::channel::<()>();
        crate::test_utils::quiet_panics(PANIC, || {
            submit(Box::new(move || {
                // Dropped by the unwind, which is how this test waits for it.
                let _ran = ran;
                std::panic::panic_any(PANIC);
            }))
            .expect("the job was queued");
            assert!(
                unwound.recv().is_err(),
                "the job ran and unwound without answering"
            );
        });

        // The spawner still answers, and the pre-panic child still has its
        // parent.
        let mut after = spawn_supervised(armed_sleeper()).expect("the spawner survived the panic");
        let died = wait_for_exit(&mut before, Duration::from_millis(250));
        for child in [&mut before, &mut after] {
            let _ = child.kill();
            let _ = child.wait();
        }
        assert!(
            died.is_none(),
            "the panic retired the forking thread and the kernel killed a child: {died:?}"
        );
    }

    /// A requester cancelled while awaiting its child must not leave it
    /// running: nobody supervises it, and its PDEATHSIG thread never exits.
    /// The child here would create a marker one second in.
    #[tokio::test]
    async fn a_cancelled_requester_leaves_no_child_behind() {
        let marker =
            std::env::temp_dir().join(format!("panoptikon-spawner-cancel-{}", std::process::id()));
        let _ = std::fs::remove_file(&marker);
        let mut command = tokio::process::Command::new("sh");
        command
            .arg("-c")
            .arg(format!("sleep 1; : > '{}'", marker.display()))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        detach_from_console(&mut command);
        die_with_parent(&mut command);

        // Occupy the spawner first, so the reply cannot beat the cancel.
        let (release, held) = std::sync::mpsc::channel::<()>();
        submit(Box::new(move || {
            let _ = held.recv_timeout(Duration::from_secs(5));
        }))
        .expect("the gate job was queued");

        // One poll submits the job; the timeout then drops the caller.
        let cancelled = tokio::time::timeout(Duration::ZERO, spawn_supervised_tokio(command)).await;
        assert!(
            cancelled.is_err(),
            "the requester has to be gone before its child arrives for this test to mean anything"
        );
        let _ = release.send(());

        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let stranded = marker.exists();
        let _ = std::fs::remove_file(&marker);
        assert!(
            !stranded,
            "the abandoned child ran to completion: {}",
            marker.display()
        );
    }
}
