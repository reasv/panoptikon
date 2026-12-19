use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use tempfile::{TempDir, TempPath};

pub(crate) struct TestDataGuard {
    _lock: MutexGuard<'static, ()>,
    root: &'static std::path::Path,
}

impl TestDataGuard {
    pub(crate) fn path(&self) -> &std::path::Path {
        self.root
    }
}

/// The per-process temp root every test's data folder points at. Shared by
/// [`test_data_dir`] and the `cfg(test)` default of `config::runtime()`, so
/// tests never touch a real `./data` regardless of which path initializes
/// the process-global runtime config first.
/// Removed by an `atexit` hook (a static is never dropped); a killed process
/// leaves `panoptikon-tests-*` behind.
pub(crate) fn test_data_root() -> &'static std::path::Path {
    static ROOT: OnceLock<TempDir> = OnceLock::new();
    extern "C" fn remove_root() {
        if let Some(root) = ROOT.get() {
            let _ = std::fs::remove_dir_all(root.path());
        }
    }
    ROOT.get_or_init(|| {
        let root = tempfile::Builder::new()
            .prefix("panoptikon-tests-")
            .tempdir()
            .unwrap();
        // SAFETY: `remove_root` is a plain `extern "C"` function with no
        // arguments, which is what `atexit` requires.
        unsafe { libc::atexit(remove_root) };
        root
    })
    .path()
}

/// A unique path under the system temp dir, removed on drop (panics included).
/// The file is not created.
pub(crate) fn temp_path(label: &str) -> TempPath {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!("panoptikon_{label}_{}_{unique}", std::process::id());
    TempPath::from_path(std::env::temp_dir().join(name))
}

/// How long a test waits for real work (an ffmpeg encode) before calling it
/// hung. A hang detector, not a speed bound: every wait ends as soon as the
/// work does, and a host compacting memory can make an encode 100x slower.
pub(crate) const HANG_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);

/// Runs `body` with every panic whose message is exactly `message` kept off
/// the test log, on any thread. Every other panic still reaches the hook that
/// was installed first. The filter is installed once and never swapped back,
/// so tests running at the same time cannot restore each other's hooks out
/// of order and leave every later failure without its message.
pub(crate) fn quiet_panics<T>(message: &'static str, body: impl FnOnce() -> T) -> T {
    static QUIET: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());
    static INSTALL: std::sync::Once = std::sync::Once::new();
    fn quiet() -> MutexGuard<'static, Vec<&'static str>> {
        QUIET.lock().unwrap_or_else(|err| err.into_inner())
    }
    struct Unquiet(&'static str);
    impl Drop for Unquiet {
        fn drop(&mut self) {
            let mut quiet = quiet();
            if let Some(at) = quiet.iter().position(|held| *held == self.0) {
                quiet.swap_remove(at);
            }
        }
    }
    INSTALL.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let payload = info.payload();
            let text = match payload.downcast_ref::<&str>() {
                Some(text) => Some(*text),
                None => payload.downcast_ref::<String>().map(String::as_str),
            };
            if !text.is_some_and(|text| quiet().contains(&text)) {
                previous(info);
            }
        }));
    });
    quiet().push(message);
    let _unquiet = Unquiet(message);
    body()
}

/// Serializes tests that read or mutate process-global environment variables
/// consumed by `Settings::load` (templated variables like LOGLEVEL).
/// Every test that calls `Settings::load` *or*
/// sets such variables must hold this lock, otherwise parallel tests can
/// observe each other's overrides.
pub(crate) fn env_lock() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|err| err.into_inner())
}

/// Serialized access to the shared test data folder (replaces the old
/// DATA_FOLDER env var: the process-global runtime config points at the
/// shared temp root instead).
pub(crate) fn test_data_dir() -> TestDataGuard {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let lock = LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let root = test_data_root();
    // Install (or confirm) the runtime config pointing at the test root.
    // runtime()'s cfg(test) default installs the same root if it runs
    // first, so this is idempotent either way.
    let installed = crate::config::install_runtime_for_tests(crate::config::RuntimeConfig {
        data_folder: root.to_path_buf(),
        ..crate::config::RuntimeConfig::default()
    });
    assert_eq!(
        installed.data_folder, root,
        "test runtime config must use the shared test data root"
    );
    TestDataGuard { _lock: lock, root }
}

/// A directory that does not exist, spelled as a native absolute path:
/// `C:\gone` on Windows, `/gone` elsewhere. Fixtures that need a file row the
/// handler must never stat put it below this root, so what `Path` makes of
/// the string — the file name, the stem — is the platform's own answer. A
/// Windows spelling on Unix is one long file name, backslashes included.
pub(crate) fn absent_root() -> &'static str {
    if cfg!(windows) { r"C:\gone" } else { "/gone" }
}

/// `name` placed directly under [`absent_root`], joined with the native
/// separator.
pub(crate) fn absent_path(name: &str) -> String {
    format!("{}{}{name}", absent_root(), std::path::MAIN_SEPARATOR)
}

/// Replaces `path` with a new executable file holding `contents`, written by
/// a child process. A write descriptor held by this process is inherited by
/// any child another test thread forks meanwhile, and running the file
/// before that child execs fails with ETXTBSY.
#[cfg(unix)]
pub(crate) fn write_executable(path: &std::path::Path, contents: &str) {
    let script = r#"rm -f "$2" && printf '%s' "$1" > "$2" && chmod 755 "$2""#;
    let status = std::process::Command::new("/bin/sh")
        .args(["-c", script, "sh", contents])
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success(), "could not write {}", path.display());
}

/// Writes a per-database `config.toml` carrying only `detect_outros`, at the
/// path `SystemConfigStore::from_env()` resolves for `index_db`.
///
/// The API-side outro gate reads its config through `from_env`, so a test
/// that wants the toggle off has to place the file where that store will
/// look. Every other key stays absent and therefore at its serde default.
/// Call while holding [`test_data_dir`] and use a database name no other
/// test uses.
pub(crate) fn write_detect_outros_config(index_db: &str, detect_outros: bool) {
    let path = crate::db::system_config::SystemConfigStore::from_env().config_path(index_db);
    std::fs::create_dir_all(path.parent().expect("config path has a parent")).unwrap();
    std::fs::write(&path, format!("detect_outros = {detect_outros}\n")).unwrap();
}

/// Asserts the global subscriber is `AskEveryEvent`, installing it if the
/// load-time constructor below did not.
pub(crate) fn install_ask_every_event() {
    assert!(
        try_install_ask_every_event(),
        "another global subscriber was installed first"
    );
}

/// Install, once per test process, a global subscriber that drops every event
/// but answers `sometimes` for every callsite. tracing caches a callsite's
/// interest process-wide at its first hit, and while at most one subscriber
/// is registered it asks only the hitting thread's: a thread with no capture
/// caches `never` and so drops the event for a thread capturing it, even one
/// whose capture already exists. With this one always registered, every event
/// asks the emitting thread's own subscriber. Returns whether it is ours.
fn try_install_ask_every_event() -> bool {
    use tracing_subscriber::layer::SubscriberExt;
    static INSTALLED: OnceLock<bool> = OnceLock::new();
    *INSTALLED.get_or_init(|| {
        let subscriber = tracing_subscriber::registry().with(AskEveryEvent);
        tracing::subscriber::set_global_default(subscriber).is_ok()
    })
}

// Installed at load, before the harness starts a test thread: a capture made
// with a bare `set_default`, or a callsite first hit before some test's first
// capture, is then covered too. The body only allocates and sets atomics and
// never panics; `install_ask_every_event` reports a failure in a test.
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_ask_every_event_at_load() {
        try_install_ask_every_event();
    }
}

struct AskEveryEvent;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AskEveryEvent {
    fn register_callsite(
        &self,
        _metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(
        &self,
        _metadata: &tracing::Metadata<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        false
    }
}

#[derive(Clone, Default)]
struct CapturedLogs(std::sync::Arc<Mutex<Vec<(tracing::Level, String)>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CapturedLogs {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut message = String::new();
        event.record(&mut MessageField(&mut message));
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), message));
    }
}

struct MessageField<'a>(&'a mut String);

impl tracing::field::Visit for MessageField<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            *self.0 = format!("{value:?}");
        }
    }
}

/// Run `body` with the capture installed on **this thread only**
/// (`with_default`), so tests running in parallel cannot see each other's
/// events, and return what it logged.
pub(crate) fn captured_logs(body: impl FnOnce()) -> Vec<(tracing::Level, String)> {
    use tracing_subscriber::layer::SubscriberExt;
    install_ask_every_event();
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::registry().with(logs.clone());
    tracing::subscriber::with_default(subscriber, body);
    logs.0.lock().unwrap().clone()
}

/// One entry per WARN event this thread logs while the guard lives: its
/// `reason` field, if any.
pub(crate) fn warned_reasons() -> (
    tracing::subscriber::DefaultGuard,
    std::sync::Arc<Mutex<Vec<Option<String>>>>,
) {
    use tracing_subscriber::layer::SubscriberExt;
    install_ask_every_event();
    let reasons = std::sync::Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(WarnedReasons(reasons.clone()));
    (tracing::subscriber::set_default(subscriber), reasons)
}

struct WarnedReasons(std::sync::Arc<Mutex<Vec<Option<String>>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnedReasons {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            let mut reason = Reason(None);
            event.record(&mut reason);
            self.0.lock().unwrap().push(reason.0);
        }
    }
}

struct Reason(Option<String>);

impl tracing::field::Visit for Reason {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "reason" {
            self.0 = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}

/// Counts the events logged on this thread by level and target, for tests
/// that bound how many lines something logs. Never reads message text.
#[derive(Clone, Default)]
pub(crate) struct LogCounts(std::sync::Arc<Mutex<Vec<(tracing::Level, &'static str)>>>);

impl LogCounts {
    /// Counts this thread's events until the guard drops.
    pub(crate) fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        use tracing_subscriber::layer::SubscriberExt;
        install_ask_every_event();
        let counts = Self::default();
        let subscriber = tracing_subscriber::registry().with(counts.clone());
        (counts, tracing::subscriber::set_default(subscriber))
    }

    /// Events at `level` whose target starts with `target`.
    pub(crate) fn at(&self, level: tracing::Level, target: &str) -> usize {
        let events = self.0.lock().unwrap();
        events
            .iter()
            .filter(|(at, from)| *at == level && from.starts_with(target))
            .count()
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogCounts {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let metadata = event.metadata();
        self.0
            .lock()
            .unwrap()
            .push((*metadata.level(), metadata.target()));
    }
}

/// A callsite first hit by a thread with no capture still reaches a capture
/// made with a bare dispatcher, no helper called. Fails when this test runs
/// alone unless the global subscriber is installed at load.
#[test]
fn a_capture_sees_a_callsite_another_thread_hit_first() {
    use tracing_subscriber::layer::SubscriberExt;
    fn warn() {
        tracing::warn!(target: "panoptikon::test_utils::first_hit", "first hit");
    }
    let counts = LogCounts::default();
    let capture = tracing::Dispatch::new(tracing_subscriber::registry().with(counts.clone()));
    std::thread::spawn(warn).join().unwrap();
    tracing::dispatcher::with_default(&capture, warn);
    assert_eq!(
        counts.at(tracing::Level::WARN, "panoptikon::test_utils::first_hit"),
        1,
        "the thread without a capture cached `never` for the callsite"
    );
}
