//! `panoptikon setup`: create or update the managed Python inference
//! environment (docs/architecture.md "Python environment management").
//!
//! The flow is: take the exclusive setup lock (`runtime/setup.lock` — the
//! gateway and the `inferio` subcommand may auto-trigger concurrently),
//! locate `uv` (PATH, then a previously downloaded managed copy, then
//! download the pinned standalone build — checksum-verified against
//! [`UV_ASSET_SHA256`]), pick the accelerator variant (config/CLI, `auto`
//! probes for NVIDIA/ROCm), then create the managed venv if missing and run
//! a locked `uv sync --extra <variant>` against the active Python project
//! dir's `pyproject.toml` + `uv.lock`. The project dir and venv follow
//! `resources::py_source_mode`: `python/` + `python/.venv` in the dev
//! layout, `runtime/pysrc/<version>/` + `runtime/venv` when a `bundled`
//! build runs from its extracted source set (see [`ManagedPython`]). The
//! lock is authoritative (`--locked`): syncing can never resolve versions
//! the repository does not pin, and re-running converges (idempotent). A
//! successful sync writes a completion sentinel ([`SETUP_SENTINEL`])
//! recording the extra and the uv.lock hash; the startup auto-trigger keys
//! on it. A changed lock triggers a sync. A pending or missing sentinel
//! in an existing venv triggers a locked reinstall: uv can leave package
//! metadata behind before it finishes installing the package files.
//!
//! Safety: this module refuses to operate on any venv other than the
//! active mode's managed venv — a user-configured
//! `[inference_local].python` interpreter is never created, deleted, or
//! synced (see [`guard_managed_venv`], enforced on every mutating step, and
//! `UV_PROJECT_ENVIRONMENT`, pinned on every child so ambient uv
//! configuration cannot redirect the sync).

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use futures_util::StreamExt as _;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt as _, BufReader};
use tokio::process::Command;

use crate::config::{Accelerator, Settings};
use crate::process_tree::{JobGuard, detach_from_console, die_with_parent, spawn_supervised_tokio};

/// Pinned standalone uv release (astral-sh/uv GitHub release tag) downloaded
/// when no usable `uv` is on PATH. Downloads land in
/// `runtime/uv/<version>/`, keyed by version so a pin bump re-downloads.
pub const UV_VERSION: &str = "0.11.28";

/// Official SHA-256 checksums for the [`UV_VERSION`] release assets,
/// verified after download and before extraction. To refresh when bumping
/// `UV_VERSION`: every asset on the GitHub release has a companion
/// `<asset>.sha256` file — fetch
/// `https://github.com/astral-sh/uv/releases/download/<version>/<asset>.sha256`
/// for each asset listed in [`uv_asset_name`] and copy the hex digest here.
const UV_ASSET_SHA256: &[(&str, &str)] = &[
    (
        "uv-x86_64-pc-windows-msvc.zip",
        "0a23463216d09c6a72ff80ef5dc5a795f07dc1575cb84d24596c2f124a441b7b",
    ),
    (
        "uv-x86_64-unknown-linux-gnu.tar.gz",
        "e490a6464492183c5d4534a5527fb4440f7f2bb2f228162ad7e4afe076dc0224",
    ),
    (
        "uv-aarch64-unknown-linux-gnu.tar.gz",
        "03e9fe0a81b0718d0bc84625de3885df6cc3f89a8b6af6121d6b9f6113fb6533",
    ),
    (
        "uv-aarch64-apple-darwin.tar.gz",
        "33540eb7c883ab857eff79bd5ac2aa31fe27b595abecb4a9c003a2c998447232",
    ),
    (
        "uv-x86_64-apple-darwin.tar.gz",
        "2ad79983127ffca7d77b77ce6a24278d7e4f7b817a1acf72fea5f8124b4aac5e",
    ),
];

/// Oldest PATH uv accepted — the empirically verified floor: 0.6.13 was
/// tested to read, re-resolve (`uv lock --check`), and sync the current
/// revision-3 lockfile with its `[tool.uv] conflicts` + per-extra sources.
/// Anything older falls through to the pinned download instead of failing
/// mid-sync.
const UV_MIN_VERSION: (u64, u64, u64) = (0, 6, 13);

/// Where managed uv downloads live, relative to the CWD.
const UV_RUNTIME_DIR: &str = "runtime/uv";

/// Python version for `uv venv` (uv auto-fetches a managed CPython when the
/// host has none). Must stay in sync with `requires-python` in
/// python/pyproject.toml.
const PYTHON_VERSION: &str = "3.12";

/// Download progress is logged every this many bytes.
const DOWNLOAD_LOG_STEP: u64 = 8 * 1024 * 1024;

/// stderr lines kept for error reporting when a uv child fails.
const STDERR_TAIL_LINES: usize = 20;

/// Completion sentinel written inside the managed venv after every
/// successful sync. `uv venv` creates the interpreter *before* the multi-GB
/// sync, so interpreter existence alone cannot distinguish a complete
/// environment from an interrupted first setup — the sentinel (recording
/// the synced extra and the uv.lock hash) does. Deleted along with the venv
/// by `--force`. During a sync, it holds the
/// pending form instead: no hash, the last completed `extra=` (if any) and
/// the requested `pending_extra=`.
const SETUP_SENTINEL: &str = ".panoptikon-setup-complete";

/// The legacy pre-restructure venv at the repo root. Setup NEVER touches
/// it; its existence only suppresses the fresh-install auto-trigger (dev
/// layout only — extracted bundled mode has no legacy installs).
const LEGACY_VENV: &str = ".venv";

/// The paths setup manages, resolved from the active Python source mode
/// (docs/architecture.md "Self-contained releases"): the project dir `uv`
/// runs in (pyproject.toml + uv.lock), the ONLY venv this module may touch,
/// and whether a legacy root `.venv` suppresses the auto-trigger. All
/// relative to the CWD like every other path in the config.
struct ManagedPython {
    /// `python` (dev) or `runtime/pysrc/<version>` (extracted).
    project_dir: PathBuf,
    /// `python/.venv` (dev) or `runtime/venv` (extracted — outside the
    /// version-keyed dir so version bumps keep the venv; the sentinel's
    /// lock hash triggers the re-sync instead).
    venv: PathBuf,
    /// `<project_dir>/uv.lock`: the lockfile the sentinel hash records.
    uv_lock: PathBuf,
    /// Dev layout only: pre-restructure root `.venv` installs keep working
    /// untouched. Meaningless in extracted mode.
    legacy_suppresses: bool,
}

impl ManagedPython {
    fn for_mode(mode: crate::resources::PySourceMode) -> Self {
        let project_dir = crate::resources::python_project_dir(mode);
        Self {
            venv: crate::resources::managed_venv_dir(mode),
            uv_lock: project_dir.join("uv.lock"),
            legacy_suppresses: mode == crate::resources::PySourceMode::Dev,
            project_dir,
        }
    }

    /// The paths for the active mode.
    fn active() -> Self {
        Self::for_mode(crate::resources::py_source_mode())
    }
}

/// Advisory lock file serializing concurrent setup runs (gateway and the
/// `inferio` subcommand starting together), relative to the CWD.
const SETUP_LOCK_PATH: &str = "runtime/setup.lock";

/// Explicit re-setup must bypass both sentinel reuse and convergence skipping.
/// Recheck the effective configuration after acquiring the Server root lock.
pub(crate) fn desktop_setup_options(
    local: &crate::config::InferenceLocalConfig,
    selected: Accelerator,
) -> Result<SetupOptions> {
    if !local.enabled || local.python.is_some() || !local.python_env.auto_setup {
        bail!("Desktop setup requires managed local inference with auto_setup enabled");
    }
    if selected != local.python_env.accelerator {
        bail!("accelerator changed or is overridden by the launch environment");
    }
    Ok(SetupOptions {
        accelerator: Some(selected),
        force: false,
        skip_if_converged: false,
    })
}

/// Options for one setup run (`panoptikon setup [--accelerator ...]
/// [--force]`, or the startup auto-trigger with defaults).
pub struct SetupOptions {
    /// CLI override; `None` falls back to
    /// `[inference_local.python_env] accelerator`, and that to the extra the
    /// managed venv already holds ([`requested_accelerator`]).
    pub accelerator: Option<Accelerator>,
    /// Delete the managed venv and recreate it from scratch.
    pub force: bool,
    /// Auto-trigger mode: after acquiring the setup lock, skip the run if
    /// the environment converged in the meantime (a concurrent process —
    /// gateway vs `inferio` — finished the same setup while we waited).
    /// The CLI passes false: an explicit `panoptikon setup` always runs.
    pub skip_if_converged: bool,
}

/// Run the whole setup flow. Blocking by design: callers (the CLI
/// subcommand and the startup auto-trigger) want the environment ready —
/// or a definitive error — before continuing.
pub async fn run(settings: &Settings, options: SetupOptions) -> Result<()> {
    if cfg!(target_os = "macos") && std::env::consts::ARCH == "x86_64" {
        bail!(
            "unsupported platform: macOS x86_64 (PyTorch no longer publishes \
             wheels for it, so the lock excludes it; only Apple Silicon \
             macOS is supported)"
        );
    }
    let managed = ManagedPython::active();
    let python_dir = std::path::absolute(&managed.project_dir)
        .with_context(|| format!("failed to resolve '{}'", managed.project_dir.display()))?;
    if !python_dir.join("pyproject.toml").is_file() {
        bail!(
            "'{}' has no pyproject.toml — run setup from the panoptikon root \
             (the managed environment lives at '{}'; a bundled binary \
             extracts its Python source set on startup first)",
            python_dir.display(),
            managed.venv.display()
        );
    }
    let venv = std::path::absolute(&managed.venv)
        .with_context(|| format!("failed to resolve '{}'", managed.venv.display()))?;
    guard_managed_venv(&venv)?;

    // Serialize concurrent setups (gateway + `inferio` starting together):
    // held for the whole run, released when dropped at return.
    let _setup_lock = SetupLock::acquire().await?;

    let previous = read_sentinel(&venv)?;
    let mut previous = previous.as_deref();
    let configured = settings.inference_local.python_env.accelerator;
    let installed = previous
        .and_then(sentinel_extra)
        .and_then(extra_accelerator);
    let pending = previous
        .and_then(sentinel_pending_extra)
        .and_then(extra_accelerator);
    // The Mac extras share wheels. Keep using the configuration there.
    let (installed, pending) = if cfg!(target_os = "macos") {
        (None, None)
    } else {
        (installed, pending)
    };
    let requested = requested_accelerator(options.accelerator, configured, pending.or(installed));
    let (accelerator, mut evidence) = resolve_accelerator(requested)?;
    if options.accelerator.is_none() && configured == Accelerator::Auto && requested != configured {
        evidence = if pending.is_some_and(|pending| pending == requested) {
            "the extra an interrupted setup was installing".into()
        } else {
            "the extra the managed venv was synced for".into()
        };
    }
    let extra = accelerator_extra(accelerator);
    let wheels = wheel_extra(accelerator);

    // A converged venv only counts when it also holds the right wheels: an
    // explicit `--accelerator X --if-needed` must re-sync a venv installed
    // for a different extra (the sentinel records which one). Without an
    // explicit request (the startup auto-trigger, config-driven runs) the
    // installed extra is left alone — auto-setup must never silently swap
    // the torch build a user deliberately synced.
    // Compared as wheel extras, so a Mac's `extra=cpu` satisfies `mps`.
    if options.skip_if_converged && auto_setup_needed().is_none() {
        let installed = sentinel_accelerator().map(wheel_extra);
        if options.accelerator.is_none() || installed == Some(wheels) {
            tracing::info!(
                "the environment converged while waiting for the setup lock \
                 (another panoptikon process finished setup); nothing to do"
            );
            return Ok(());
        }
        tracing::info!(
            requested = extra,
            installed = ?installed,
            "venv is complete but holds a different accelerator; re-syncing"
        );
    }

    let lock_hash = current_lock_hash(&managed.uv_lock)?;
    let had_interpreter = venv.join(python_relpath()).is_file();
    let reinstall = needs_reinstall(had_interpreter, options.force, previous, &lock_hash);
    guard_linked_venv(&venv, options.force, had_interpreter, previous)?;
    if reinstall {
        // Refuse links before uv can follow one while repairing packages.
        recovery_metadata(&venv)?;
    }

    let uv = locate_uv().await?;
    tracing::info!(uv = %uv.path.display(), version = %uv.version, "using uv");
    tracing::info!(
        requested = ?requested,
        accelerator = ?accelerator,
        extra,
        evidence,
        "accelerator selected"
    );

    if options.force && venv.exists() {
        guard_managed_venv(&venv)?;
        // A deletion that stops halfway leaves an environment to repair.
        mark_sync_pending(&venv, previous, extra)?;
        tracing::info!(venv = %venv.display(), "--force: deleting the managed venv");
        tokio::fs::remove_dir_all(&venv)
            .await
            .with_context(|| format!("failed to delete '{}'", venv.display()))?;
    }

    if !venv.join(python_relpath()).is_file() {
        tracing::info!(venv = %venv.display(), python = PYTHON_VERSION, "creating the managed venv (uv venv)");
        run_uv_logged(
            &uv.path,
            &uv_venv_args(&venv),
            &python_dir,
            &venv,
            "uv venv",
        )
        .await?;
        // A newly created venv has no earlier installation to repair.
        previous = None;
    }

    tracing::info!(
        extra,
        wheels,
        reinstall,
        "syncing the locked environment (uv sync); the first run downloads \
         several GB of packages and can take a while"
    );
    let sync_args = uv_sync_args(wheels, reinstall);
    let packages = packages_changed_at(&venv);
    mark_sync_pending(&venv, previous, extra)?;
    if let Err(err) = run_uv_logged(&uv.path, &sync_args, &python_dir, &venv, "uv sync").await {
        keep_untouched_environment(&venv, previous.filter(|_| !reinstall), extra, packages);
        return Err(err);
    }

    let interpreter = venv.join(python_relpath());
    if !interpreter.is_file() {
        bail!(
            "uv sync succeeded but the interpreter '{}' does not exist",
            interpreter.display()
        );
    }
    if reinstall {
        guard_managed_venv(&venv)?;
        finish_interrupted_uninstall(&venv, wheels, &managed.uv_lock, &lock_hash)?;
    }
    write_sentinel(&venv, extra, &managed.uv_lock, &lock_hash)?;
    prefetch_static_ffmpeg(&interpreter).await;
    crate::accelerator_env::probe_after_setup(accelerator, &interpreter).await?;
    tracing::info!(
        interpreter = %interpreter.display(),
        extra,
        "Python inference environment is ready"
    );
    Ok(())
}

/// Best-effort prefetch of static-ffmpeg's platform binaries (ffmpeg +
/// ffprobe) so the one-time download happens here, not in the middle of
/// the first video scan. Failure is non-fatal: media jobs fall back to
/// PATH ffmpeg/ffprobe at resolution time (see `media_tools`).
async fn prefetch_static_ffmpeg(interpreter: &Path) {
    tracing::info!("fetching the ffmpeg/ffprobe binaries (static-ffmpeg)");
    match tokio::process::Command::new(interpreter)
        .args(["-c", crate::media_tools::STATIC_FFMPEG_PROBE])
        // A launcher-exported PYTHONHOME (AppImage AppRun) breaks the venv
        // interpreter outright; scrub as for the uv children above.
        .env_remove("PYTHONHOME")
        .env_remove("PYTHONPATH")
        .output()
        .await
    {
        Ok(output) if output.status.success() => {
            tracing::info!("ffmpeg/ffprobe are ready");
        }
        Ok(output) => tracing::warn!(
            stderr = %crate::media_tools::stderr_tail(&output.stderr),
            "static-ffmpeg prefetch failed; video/audio jobs fall back to \
             ffmpeg from PATH"
        ),
        Err(err) => tracing::warn!(
            error = %err,
            "static-ffmpeg prefetch failed; video/audio jobs fall back to \
             ffmpeg from PATH"
        ),
    }
}

/// Write the completion sentinel after a successful sync: the synced extra
/// plus the hash of the uv.lock it was synced from. Its absence marks an
/// interrupted setup; a hash mismatch marks a changed lock — both re-arm
/// the startup auto-trigger.
fn write_sentinel(venv: &Path, extra: &str, uv_lock: &Path, expected_hash: &str) -> Result<()> {
    guard_managed_venv(venv)?;
    let hash = current_lock_hash(uv_lock).with_context(|| {
        format!(
            "failed to hash '{}' for the setup sentinel",
            uv_lock.display()
        )
    })?;
    if hash != expected_hash {
        bail!("uv.lock changed during setup; leaving the environment pending for the next run");
    }
    let path = venv.join(SETUP_SENTINEL);
    panoptikon_config::atomic_write(
        &path,
        format!("extra={extra}\nuv_lock_sha256={hash}\n").as_bytes(),
    )
    .with_context(|| format!("failed to write '{}'", path.display()))?;
    Ok(())
}

fn read_sentinel(venv: &Path) -> Result<Option<String>> {
    let path = venv.join(SETUP_SENTINEL);
    match std::fs::read_to_string(&path) {
        Ok(content) => Ok(Some(content)),
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData
            ) =>
        {
            Ok(None)
        }
        Err(err) => Err(err).with_context(|| format!("failed to read '{}'", path.display())),
    }
}

/// Atomically replace both forms, right before uv can modify the venv. An
/// interrupted sync, or a failed one that changed packages, keeps the request.
fn mark_sync_pending(venv: &Path, current: Option<&str>, extra: &str) -> Result<()> {
    guard_managed_venv(venv)?;
    let path = venv.join(SETUP_SENTINEL);
    panoptikon_config::atomic_write(&path, pending_sentinel(current, extra).as_bytes())
        .with_context(|| format!("failed to write '{}'", path.display()))
}

/// When a package was last added to or removed from the venv.
fn packages_changed_at(venv: &Path) -> Option<SystemTime> {
    let site = std::fs::metadata(venv.join(site_packages_relpath())).ok()?;
    site.modified().ok()
}

/// After a failed sync: uv that changed no package, without a network for
/// example, leaves an update of the same build as complete as it was.
fn keep_untouched_environment(
    venv: &Path,
    complete: Option<&str>,
    extra: &str,
    packages: Option<SystemTime>,
) {
    let untouched = packages.is_some() && packages == packages_changed_at(venv);
    if let Some(complete) = complete.filter(|old| untouched && sentinel_extra(old) == Some(extra)) {
        // If this fails, the next run repairs the environment.
        let _ = panoptikon_config::atomic_write(&venv.join(SETUP_SENTINEL), complete.as_bytes());
    }
}

/// Retain the last completed build for reporting. Only the pending
/// target is used to resume an interrupted request under `auto`.
fn pending_sentinel(current: Option<&str>, extra: &str) -> String {
    let mut content = String::new();
    if let Some(installed) = current.and_then(sentinel_extra) {
        content.push_str(&format!("extra={installed}\n"));
    }
    content.push_str(&format!("pending_extra={extra}\n"));
    content
}

/// Decide from the state before publishing the new request. An interpreter
/// without a completed sync can contain a partially installed wheel. A
/// fresh venv (including `--force`) has no such packages to reinstall.
fn needs_reinstall(
    had_interpreter: bool,
    force: bool,
    previous: Option<&str>,
    lock_hash: &str,
) -> bool {
    had_interpreter
        && !force
        && sentinel_status_from(previous, Some(lock_hash)) == SentinelStatus::Missing
}

/// SHA-256 (hex) of the active uv.lock, as recorded in the sentinel.
fn current_lock_hash(uv_lock: &Path) -> Result<String> {
    let bytes = std::fs::read(uv_lock)
        .with_context(|| format!("failed to read '{}'", uv_lock.display()))?;
    Ok(sha256_hex_of(&bytes))
}

fn sha256_hex_of(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    let mut hasher = sha2::Sha256::new();
    hasher.update(bytes);
    hex_string(&hasher.finalize())
}

fn hex_string(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Sentinel state relative to the current lockfile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentinelStatus {
    /// Present and recorded for the current uv.lock.
    Valid,
    /// Absent (or unreadable/malformed): setup never completed.
    Missing,
    /// Present but recorded for a different uv.lock (e.g. after a pull).
    Stale,
}

/// Classify sentinel content against the current lock hash (pure function
/// for the decision-table tests).
fn sentinel_status_from(content: Option<&str>, current_lock_hash: Option<&str>) -> SentinelStatus {
    let Some(content) = content else {
        return SentinelStatus::Missing;
    };
    if sentinel_pending_extra(content).is_some() {
        return SentinelStatus::Missing;
    }
    let recorded = content
        .lines()
        .find_map(|line| line.trim().strip_prefix("uv_lock_sha256="));
    match (recorded, current_lock_hash) {
        (None | Some(""), _) => SentinelStatus::Missing,
        (Some(recorded), Some(current)) if recorded == current => SentinelStatus::Valid,
        // Unreadable current lock also counts as stale: something is off
        // enough that a re-run (which will surface the real error) is right.
        (Some(_), _) => SentinelStatus::Stale,
    }
}

/// Whether the startup auto-trigger should fire, and why (`None` = the
/// environment needs nothing). Callers gate on config themselves
/// (`auto_setup`, explicit `python`); this only inspects the filesystem.
pub(crate) fn auto_setup_needed() -> Option<String> {
    let managed = ManagedPython::active();
    let managed_interpreter = managed.venv.join(python_relpath()).is_file();
    let legacy_interpreter =
        managed.legacy_suppresses && Path::new(LEGACY_VENV).join(python_relpath()).is_file();
    let sentinel = sentinel_status_from(
        std::fs::read_to_string(managed.venv.join(SETUP_SENTINEL))
            .ok()
            .as_deref(),
        current_lock_hash(&managed.uv_lock).ok().as_deref(),
    );
    auto_setup_decision(managed_interpreter, legacy_interpreter, sentinel)
}

/// The auto-trigger decision table. A managed interpreter is judged by its
/// sentinel (missing → interrupted setup, stale → lock changed); without
/// one, a legacy root `.venv` (pre-restructure install, dev layout only)
/// suppresses the trigger — that environment keeps working and is never
/// auto-managed.
fn auto_setup_decision(
    managed_interpreter: bool,
    legacy_interpreter: bool,
    sentinel: SentinelStatus,
) -> Option<String> {
    if managed_interpreter {
        return match sentinel {
            SentinelStatus::Valid => None,
            SentinelStatus::Missing => Some(
                "the managed venv exists but no setup ever completed for it \
                 (interrupted sync?)"
                    .into(),
            ),
            SentinelStatus::Stale => Some("uv.lock changed since setup last completed".into()),
        };
    }
    if legacy_interpreter {
        return None;
    }
    Some("no Python inference environment exists yet".into())
}

/// The interpreter path inside a venv, relative to the venv root.
fn python_relpath() -> &'static Path {
    crate::resources::venv_python_relpath()
}

/// Refuse to operate on anything but the active mode's managed venv
/// (`python/.venv` in dev, `runtime/venv` in extracted bundled mode, both
/// resolved against the CWD). Defense in depth for the "never touch a
/// user-managed environment" rule: every create/delete/sync call re-checks.
fn guard_managed_venv(venv: &Path) -> Result<()> {
    let active = ManagedPython::active().venv;
    let managed = std::path::absolute(&active)
        .with_context(|| format!("failed to resolve '{}'", active.display()))?;
    if venv != managed {
        bail!(
            "refusing to operate on venv '{}': setup only manages '{}'",
            venv.display(),
            managed.display()
        );
    }
    Ok(())
}

/// A linked venv is updated in place, but never deleted or recreated through
/// the link, nor taken over without a sentinel of ours.
fn guard_linked_venv(
    venv: &Path,
    force: bool,
    had_interpreter: bool,
    previous: Option<&str>,
) -> Result<()> {
    let empty = std::fs::read_dir(venv).is_ok_and(|mut entries| entries.next().is_none());
    if force || !empty && (!had_interpreter || previous.is_none()) {
        guard_venv_directory(venv)?;
    }
    Ok(())
}

/// Refuse a link or a file where a real directory is needed.
fn guard_venv_directory(venv: &Path) -> Result<()> {
    match std::fs::symlink_metadata(venv) {
        Ok(metadata) if metadata.is_dir() => {
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt as _;
                use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
                if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    bail!(
                        "refusing to operate on a linked directory '{}'",
                        venv.display()
                    );
                }
            }
            Ok(())
        }
        Ok(_) => bail!(
            "refusing to operate on venv '{}': the managed directory cannot be a link or file",
            venv.display()
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("failed to inspect '{}'", venv.display())),
    }
}

/// The managed interpreter's package directory, relative to the venv root.
fn site_packages_relpath() -> PathBuf {
    if cfg!(windows) {
        "Lib/site-packages".into()
    } else {
        format!("lib/python{PYTHON_VERSION}/site-packages").into()
    }
}

/// Inspect only the managed interpreter's package directory. Its layout
/// directories and each .dist-info directory must be real directories.
/// Files inside them can be uv's links into its cache.
fn recovery_site_packages(venv: &Path) -> Result<PathBuf> {
    let mut site = venv.to_path_buf();
    for component in &site_packages_relpath() {
        site.push(component);
        guard_venv_directory(&site)?;
    }
    Ok(site)
}

fn recovery_metadata(venv: &Path) -> Result<BTreeMap<String, Vec<PathBuf>>> {
    let site = recovery_site_packages(venv)?;
    let mut groups = BTreeMap::<String, Vec<PathBuf>>::new();
    if site.try_exists()? {
        for entry in std::fs::read_dir(site)? {
            let entry = entry?;
            let file = entry.file_name();
            let Some((name, _)) = file
                .to_str()
                .and_then(|s| s.strip_suffix(".dist-info"))
                .and_then(|s| s.split_once('-'))
            else {
                continue;
            };
            if matches!(name, "torch" | "torchvision" | "torchaudio") {
                guard_venv_directory(&entry.path())?;
                groups
                    .entry(name.to_owned())
                    .or_default()
                    .push(entry.path());
            }
        }
    }
    Ok(groups)
}

/// uv 0.6 can leave the *empty* old .dist-info directory behind after a
/// kill during uninstall. Python can find it first and report no version,
/// which breaks transformers even when the new wheel imports correctly.
/// Only rmdir an empty, locked wheel directory beside its completed
/// replacement. Unknown or nonempty duplicates keep setup pending.
fn finish_interrupted_uninstall(venv: &Path, wheels: &str, lock: &Path, hash: &str) -> Result<()> {
    let mut groups = recovery_metadata(venv)?;
    groups.retain(|_, dirs| dirs.len() > 1);
    if groups.is_empty() {
        return Ok(());
    }
    let source = std::fs::read_to_string(lock)?;
    if sha256_hex_of(source.as_bytes()) != hash {
        bail!("uv.lock changed during setup; leaving the environment pending for the next run");
    }
    let parsed: toml::Value = toml::from_str(&source)?;
    let packages = parsed
        .get("package")
        .and_then(toml::Value::as_array)
        .context("missing package list in uv.lock")?;
    let mut empty = Vec::new();
    for (name, dirs) in groups {
        let mut replacements = 0;
        for dir in dirs {
            let version = packages
                .iter()
                .filter(|p| p.get("name").and_then(toml::Value::as_str) == Some(name.as_str()))
                .filter_map(|p| p.get("version")?.as_str())
                .find(|version| dir.ends_with(format!("{name}-{version}.dist-info")))
                .with_context(|| {
                    format!(
                        "unrecognized duplicate metadata '{}', inspect before retrying setup",
                        dir.display()
                    )
                })?;
            let selected = match version.split_once('+') {
                Some((_, tag)) if wheels == "rocm" => tag.starts_with("rocm"),
                Some((_, tag)) => tag == wheels,
                None => cfg!(target_os = "macos") && wheels == "cpu",
            };
            let complete = || {
                ["METADATA", "RECORD"].iter().all(|file| {
                    std::fs::metadata(dir.join(file)).is_ok_and(|m| m.is_file() && m.len() > 0)
                })
            };
            if selected && complete() {
                replacements += 1;
            } else if !selected && std::fs::read_dir(&dir)?.next().is_none() {
                empty.push(dir);
            } else {
                bail!(
                    "ambiguous duplicate metadata '{}', inspect before retrying setup",
                    dir.display()
                );
            }
        }
        if replacements != 1 {
            bail!("no unique completed {name} replacement for {wheels}, leaving setup pending");
        }
    }
    for dir in empty {
        // Nonrecursive rmdir also fails if a file appeared since inspection.
        std::fs::remove_dir(&dir).with_context(|| {
            format!(
                "failed to remove empty metadata directory '{}'",
                dir.display()
            )
        })?;
        tracing::info!(path = %dir.display(), "removed empty metadata directory from interrupted uninstall");
    }
    Ok(())
}

/// `uv venv` argument construction (separated for tests). The venv path is
/// passed positionally: `UV_PROJECT_ENVIRONMENT` (pinned by the runner) is
/// honored by `uv sync` but not reliably by `uv venv`, and in extracted
/// bundled mode the managed venv (`runtime/venv`) is NOT the project-dir
/// default. Both spellings come from the same guarded absolute path, so
/// they cannot disagree.
fn uv_venv_args(venv: &Path) -> Vec<String> {
    vec![
        "venv".into(),
        venv.display().to_string(),
        "--python".into(),
        PYTHON_VERSION.into(),
    ]
}

/// `uv sync` argument construction (separated for tests): a locked sync of
/// the default groups (the inference set) plus exactly one accelerator
/// extra. `--locked` makes the committed lock authoritative — setup never
/// re-resolves, so it can never drift from the repository state.
fn uv_sync_args(extra: &str, reinstall: bool) -> Vec<String> {
    let mut args = vec![
        "sync".into(),
        "--locked".into(),
        "--extra".into(),
        extra.into(),
    ];
    // A kill can leave .dist-info in place with missing package files.
    // An ordinary sync then skips the damaged package and reports success.
    // Any dependency can be affected, including a transitive one.
    if reinstall {
        args.push("--reinstall".into());
    }
    args
}

/// The sentinel label for each resolved accelerator (`extra=`). Differs from
/// [`wheel_extra`] only for `mps`, which syncs `cpu`'s wheels.
fn accelerator_extra(accelerator: Accelerator) -> &'static str {
    match accelerator {
        Accelerator::Cpu => "cpu",
        Accelerator::Cuda => "cu128",
        Accelerator::Rocm => "rocm",
        Accelerator::Mps => "mps",
        Accelerator::Auto => unreachable!("auto is resolved before extra mapping"),
    }
}

/// The pyproject extra `uv sync` installs. On macOS every extra resolves to
/// the default PyPI wheels, which carry MPS, so `mps` syncs `cpu`.
fn wheel_extra(accelerator: Accelerator) -> &'static str {
    match accelerator {
        Accelerator::Mps => "cpu",
        other => accelerator_extra(other),
    }
}

/// What `auto` resolves to on macOS: MPS on Apple Silicon, CPU on Intel.
fn macos_default(arch: &str) -> Accelerator {
    if arch == "aarch64" {
        Accelerator::Mps
    } else {
        Accelerator::Cpu
    }
}

/// What a setup run asks for: the CLI choice, else the configured one, else
/// (both `auto`) the accelerator the venv was already synced for, if this
/// platform can install it, so a re-sync keeps a deliberate CPU install.
/// `run` passes the extra an interrupted sync was installing in place of
/// the installed one, so an automatic restart finishes that request.
fn requested_accelerator(
    cli: Option<Accelerator>,
    configured: Accelerator,
    installed: Option<Accelerator>,
) -> Accelerator {
    match cli {
        Some(explicit) => explicit,
        None if configured == Accelerator::Auto => {
            installed.filter(usable_here).unwrap_or(Accelerator::Auto)
        }
        None => configured,
    }
}

/// Whether an accelerator can be installed on this platform (a data folder
/// moved from another machine can name one that cannot).
fn usable_here(installed: &Accelerator) -> bool {
    let usable = resolve_accelerator(*installed).is_ok();
    if !usable {
        tracing::warn!(
            ?installed,
            "the managed venv was synced for an accelerator this platform \
             cannot install; re-probing the host"
        );
    }
    usable
}

/// Resolve an accelerator request into a concrete choice plus the evidence for
/// logging. Explicit choices are validated (ROCm is x86_64 Linux only, MPS is
/// Apple Silicon only); `auto` runs the platform probes.
///
/// On Apple Silicon everything but an explicit `cpu` resolves to `mps`.
pub(crate) fn resolve_accelerator(requested: Accelerator) -> Result<(Accelerator, String)> {
    match requested {
        Accelerator::Auto => Ok(decide_accelerator(&DetectionProbes::gather())),
        Accelerator::Rocm if !cfg!(target_os = "linux") || std::env::consts::ARCH != "x86_64" => {
            bail!(
                "accelerator 'rocm' is only supported on x86_64 Linux (PyTorch publishes no ROCm wheels elsewhere)"
            )
        }
        Accelerator::Mps if !cfg!(target_os = "macos") => {
            bail!("accelerator 'mps' is only supported on macOS (Apple Silicon)")
        }
        Accelerator::Mps if std::env::consts::ARCH != "aarch64" => {
            bail!("accelerator 'mps' is only supported on Apple Silicon (this Mac is x86_64)")
        }
        Accelerator::Cuda if cfg!(target_os = "macos") => {
            let resolved = macos_default(std::env::consts::ARCH);
            tracing::warn!(
                ?resolved,
                "accelerator 'cuda' requested on macOS, where no CUDA wheels \
                 exist; the default PyPI wheels will be installed"
            );
            Ok((resolved, "explicitly configured".into()))
        }
        explicit => Ok((explicit, "explicitly configured".into())),
    }
}

/// Resolved accelerator for runtime decisions (worker env, etc.).
/// On validation failure, returns `requested` unchanged.
pub(crate) fn effective_accelerator(requested: Accelerator) -> Accelerator {
    resolve_accelerator(requested)
        .map(|(resolved, _)| resolved)
        .unwrap_or(requested)
}

/// The accelerator actually installed in the managed venv, read from the
/// setup sentinel's `extra=` line — the ground truth for which torch build
/// `uv sync` put there. `None` when no completed setup is recorded (user-
/// managed interpreter, legacy venv, interrupted sync, or an unknown extra).
///
/// Runtime decisions that depend on the *installed* wheels (every
/// accelerator's worker env) must use this over [`effective_accelerator`]:
/// config `auto` re-probes the hardware, and on a host with `/opt/rocm` that
/// would inject HIP paths into workers even when the venv was deliberately
/// synced as `cpu`/`cuda`.
pub(crate) fn installed_accelerator() -> Option<Accelerator> {
    // Always `None` on macOS, where `auto` and `cpu` sync the same wheels and
    // the sentinel cannot tell them apart; the config decides there.
    if cfg!(target_os = "macos") {
        return None;
    }
    sentinel_accelerator()
}

/// The accelerator the sentinel's `extra=` line names, with no platform rule.
fn sentinel_accelerator() -> Option<Accelerator> {
    let managed = ManagedPython::active();
    let content = std::fs::read_to_string(managed.venv.join(SETUP_SENTINEL)).ok()?;
    sentinel_extra(&content).and_then(extra_accelerator)
}

fn sentinel_pending_extra(content: &str) -> Option<&str> {
    content
        .lines()
        .find_map(|line| line.trim().strip_prefix("pending_extra="))
}

/// The `extra=` line of a sentinel file, if present.
fn sentinel_extra(content: &str) -> Option<&str> {
    content
        .lines()
        .find_map(|line| line.trim().strip_prefix("extra="))
}

/// Inverse of [`accelerator_extra`]; `None` for unknown extras (a future
/// rename degrades to config-based resolution instead of misclassifying).
fn extra_accelerator(extra: &str) -> Option<Accelerator> {
    match extra {
        "cpu" => Some(Accelerator::Cpu),
        "cu128" => Some(Accelerator::Cuda),
        "rocm" => Some(Accelerator::Rocm),
        "mps" => Some(Accelerator::Mps),
        _ => None,
    }
}

/// Everything the auto-detection decision looks at, gathered up front so
/// the decision itself is a pure function (tested against the full table).
struct DetectionProbes {
    os: &'static str,
    /// `std::env::consts::ARCH`: MPS needs Apple Silicon, and the ROCm wheels
    /// are x86_64 only.
    arch: &'static str,
    /// `nvidia-smi` on PATH (any platform).
    nvidia_smi_on_path: bool,
    /// Windows: `%SystemRoot%\System32\nvidia-smi.exe` (driver installs put
    /// it there without touching PATH).
    system32_nvidia_smi: bool,
    /// Linux: `/proc/driver/nvidia` (kernel driver loaded).
    proc_driver_nvidia: bool,
    /// Linux: `/opt/rocm` exists.
    rocm_dir: bool,
    /// `rocm-smi` on PATH.
    rocm_smi_on_path: bool,
    /// Linux: the gfx target of every GPU in the KFD topology (the amdgpu
    /// kernel driver), whether or not this process can open it.
    kfd_gpus: Vec<String>,
    /// `HSA_OVERRIDE_GFX_VERSION` is set: any GPU can run the wheel's kernels.
    gfx_override: bool,
}

/// CPU selected despite a KFD GPU. Never suggest an override for a
/// supported GPU, an explicit CPU selection, or a higher-priority backend.
pub(crate) fn unsupported_rocm_gpu() -> bool {
    unsupported_kfd_target(&DetectionProbes::gather())
}

fn unsupported_kfd_target(probes: &DetectionProbes) -> bool {
    probes.os == "linux"
        && probes.arch == "x86_64"
        && !probes.kfd_gpus.is_empty()
        && decide_accelerator(probes).0 == Accelerator::Cpu
}

impl DetectionProbes {
    fn gather() -> Self {
        let system32_nvidia_smi = cfg!(windows)
            && std::env::var_os("SystemRoot")
                .map(|root| Path::new(&root).join("System32/nvidia-smi.exe").is_file())
                .unwrap_or(false);
        Self {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            nvidia_smi_on_path: on_path("nvidia-smi").is_some(),
            system32_nvidia_smi,
            proc_driver_nvidia: cfg!(target_os = "linux")
                && Path::new("/proc/driver/nvidia").exists(),
            rocm_dir: cfg!(target_os = "linux") && Path::new("/opt/rocm").is_dir(),
            rocm_smi_on_path: on_path("rocm-smi").is_some(),
            kfd_gpus: if cfg!(target_os = "linux") {
                crate::inferio::gpu::rocm_topology_gpus(false)
                    .into_iter()
                    .map(|(gfx, _)| gfx)
                    .collect()
            } else {
                Vec::new()
            },
            gfx_override: crate::inferio::gpu::gfx_override(),
        }
    }
}

/// The auto-detection decision table: macOS always takes the default PyPI
/// wheels (labelled `mps` on Apple Silicon, `cpu` on Intel), NVIDIA evidence
/// beats ROCm, ROCm is x86_64 Linux only, a GPU the kernel driver lists
/// counts only if the ROCm wheel has its gfx target or the gfx override is
/// set, `/opt/rocm` or `rocm-smi` count only when it lists none (WSL has no
/// KFD), and no evidence means CPU.
fn decide_accelerator(probes: &DetectionProbes) -> (Accelerator, String) {
    if probes.os == "macos" {
        return (
            macos_default(probes.arch),
            "macOS: default PyPI wheels (MPS on Apple Silicon); no CUDA/ROCm builds exist".into(),
        );
    }
    let nvidia = [
        (probes.nvidia_smi_on_path, "nvidia-smi on PATH"),
        (
            probes.system32_nvidia_smi,
            r"System32\nvidia-smi.exe exists",
        ),
        (probes.proc_driver_nvidia, "/proc/driver/nvidia exists"),
    ];
    if let Some((_, evidence)) = nvidia.iter().find(|(hit, _)| *hit) {
        return (Accelerator::Cuda, (*evidence).into());
    }
    if probes.os == "linux" && probes.arch == "x86_64" {
        if let Some(gfx) = probes
            .kfd_gpus
            .iter()
            .find(|gfx| crate::inferio::gpu::ROCM_WHEEL_GFX.contains(&gfx.as_str()))
        {
            return (
                Accelerator::Rocm,
                format!("the KFD topology lists a {gfx} GPU"),
            );
        }
        if probes.gfx_override
            && let Some(gfx) = probes.kfd_gpus.first()
        {
            return (
                Accelerator::Rocm,
                format!("the KFD topology lists a {gfx} GPU and HSA_OVERRIDE_GFX_VERSION is set"),
            );
        }
        if !probes.kfd_gpus.is_empty() {
            return (
                Accelerator::Cpu,
                format!(
                    "the KFD topology lists {} GPU(s), none a target of the ROCm \
                     torch build; set accelerator = \"rocm\" (with \
                     HSA_OVERRIDE_GFX_VERSION) to use one anyway",
                    probes.kfd_gpus.join(", ")
                ),
            );
        }
        let rocm = [
            (probes.rocm_dir, "/opt/rocm exists"),
            (probes.rocm_smi_on_path, "rocm-smi on PATH"),
        ];
        if let Some((_, evidence)) = rocm.iter().find(|(hit, _)| *hit) {
            return (Accelerator::Rocm, (*evidence).into());
        }
    }
    (Accelerator::Cpu, "no NVIDIA or ROCm evidence found".into())
}

/// Exclusive advisory file lock (`runtime/setup.lock`) serializing
/// concurrent setup runs — the gateway and the `inferio` subcommand can
/// start together and would otherwise race `uv venv`/`uv sync` against the
/// same environment. Closing the file (drop) releases the lock on every
/// platform.
struct SetupLock {
    _file: std::fs::File,
}

impl SetupLock {
    /// Acquire by polling `try_lock` (a blocked OS-level wait would pin a
    /// runtime thread for however long the winner's multi-GB sync takes).
    /// Logs once when it starts waiting.
    async fn acquire() -> Result<Self> {
        let path = std::path::absolute(SETUP_LOCK_PATH)
            .with_context(|| format!("failed to resolve '{SETUP_LOCK_PATH}'"))?;
        let dir = path.parent().expect("setup lock path has a parent");
        tokio::fs::create_dir_all(dir)
            .await
            .with_context(|| format!("failed to create '{}'", dir.display()))?;
        let file = std::fs::File::options()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("failed to open '{}'", path.display()))?;
        let mut waiting = false;
        loop {
            match try_lock_exclusive(&file)
                .with_context(|| format!("failed to lock '{}'", path.display()))?
            {
                true => {
                    if waiting {
                        tracing::info!("setup lock acquired; continuing");
                    }
                    return Ok(Self { _file: file });
                }
                false => {
                    if !waiting {
                        waiting = true;
                        tracing::info!(
                            lock = %path.display(),
                            "another panoptikon process is running setup; waiting..."
                        );
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
            }
        }
    }
}

/// Non-blocking exclusive lock attempt: `Ok(true)` = acquired, `Ok(false)`
/// = held by another process.
#[cfg(windows)]
fn try_lock_exclusive(file: &std::fs::File) -> std::io::Result<bool> {
    use std::os::windows::io::AsRawHandle as _;
    use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
    use windows_sys::Win32::Storage::FileSystem::{
        LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx,
    };
    let mut overlapped: windows_sys::Win32::System::IO::OVERLAPPED = unsafe { std::mem::zeroed() };
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle(),
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        return Ok(false);
    }
    Err(err)
}

/// Non-blocking exclusive lock attempt: `Ok(true)` = acquired, `Ok(false)`
/// = held by another process.
#[cfg(unix)]
fn try_lock_exclusive(file: &std::fs::File) -> std::io::Result<bool> {
    use std::os::unix::io::AsRawFd as _;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    if err.kind() == std::io::ErrorKind::WouldBlock {
        return Ok(false);
    }
    Err(err)
}

/// Locate an executable on PATH (Windows: with `.exe` appended too).
fn on_path(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
        if cfg!(windows) {
            let exe = dir.join(format!("{name}.exe"));
            if exe.is_file() {
                return Some(exe);
            }
        }
    }
    None
}

/// A validated uv binary.
struct UvBinary {
    path: PathBuf,
    version: String,
}

/// uv discovery: PATH (validated with `uv --version` and the
/// [`UV_MIN_VERSION`] floor), then a previously downloaded managed copy at
/// `runtime/uv/<UV_VERSION>/`, then a fresh download of the pinned
/// standalone build.
async fn locate_uv() -> Result<UvBinary> {
    if let Some(path) = on_path("uv") {
        match validate_uv(&path).await {
            Ok(version) if version_at_least(&version, UV_MIN_VERSION) => {
                return Ok(UvBinary { path, version });
            }
            Ok(version) => tracing::warn!(
                uv = %path.display(),
                version = %version,
                minimum = format!(
                    "{}.{}.{}",
                    UV_MIN_VERSION.0, UV_MIN_VERSION.1, UV_MIN_VERSION.2
                ),
                "uv on PATH is too old; falling back to the managed download"
            ),
            Err(err) => tracing::warn!(
                uv = %path.display(),
                error = format!("{err:#}"),
                "uv on PATH failed validation; falling back to the managed download"
            ),
        }
    }

    let managed =
        std::path::absolute(managed_uv_path()).context("failed to resolve the managed uv path")?;
    if managed.is_file() {
        match validate_uv(&managed).await {
            Ok(version) => {
                return Ok(UvBinary {
                    path: managed,
                    version,
                });
            }
            Err(err) => tracing::warn!(
                uv = %managed.display(),
                error = format!("{err:#}"),
                "previously downloaded uv failed validation; re-downloading"
            ),
        }
    }

    download_uv(&managed).await?;
    let version = validate_uv(&managed)
        .await
        .context("downloaded uv failed validation")?;
    Ok(UvBinary {
        path: managed,
        version,
    })
}

/// `runtime/uv/<UV_VERSION>/uv(.exe)`, relative to the CWD.
fn managed_uv_path() -> PathBuf {
    Path::new(UV_RUNTIME_DIR)
        .join(UV_VERSION)
        .join(if cfg!(windows) { "uv.exe" } else { "uv" })
}

/// Run `<uv> --version` and return the parsed version string (e.g.
/// "0.11.28").
async fn validate_uv(uv: &Path) -> Result<String> {
    let mut command = Command::new(uv);
    command.arg("--version").stdin(Stdio::null());
    // A uv just written can still be open for writing in a child forked while
    // it was written, until that child execs. Running it fails with ETXTBSY
    // until then, so that error is retried for up to a second.
    let mut retries = 20;
    let output = loop {
        match command.output().await {
            Err(err) if err.kind() == std::io::ErrorKind::ExecutableFileBusy && retries > 0 => {
                retries -= 1;
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            output => break output,
        }
    };
    let output = output.with_context(|| format!("failed to run '{} --version'", uv.display()))?;
    if !output.status.success() {
        bail!("'{} --version' failed with {}", uv.display(), output.status);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_uv_version(&stdout)
        .with_context(|| format!("unexpected '{} --version' output: {stdout:?}", uv.display()))
}

/// Parse "uv X.Y.Z (…)" into "X.Y.Z".
fn parse_uv_version(output: &str) -> Option<String> {
    let version = output
        .trim()
        .strip_prefix("uv ")?
        .split_whitespace()
        .next()?;
    version_triple(version).map(|_| version.to_string())
}

fn version_triple(version: &str) -> Option<(u64, u64, u64)> {
    let mut parts = version.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    // Allow suffixes like "1rc1" by taking leading digits of the patch.
    let patch_part = parts.next()?;
    let digits: String = patch_part
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    let patch = digits.parse().ok()?;
    Some((major, minor, patch))
}

fn version_at_least(version: &str, minimum: (u64, u64, u64)) -> bool {
    version_triple(version).is_some_and(|v| v >= minimum)
}

/// The standalone-build asset name for the current platform.
fn uv_asset_name() -> Result<&'static str> {
    Ok(match (std::env::consts::OS, std::env::consts::ARCH) {
        ("windows", "x86_64") => "uv-x86_64-pc-windows-msvc.zip",
        ("linux", "x86_64") => "uv-x86_64-unknown-linux-gnu.tar.gz",
        ("linux", "aarch64") => "uv-aarch64-unknown-linux-gnu.tar.gz",
        ("macos", "aarch64") => "uv-aarch64-apple-darwin.tar.gz",
        ("macos", "x86_64") => "uv-x86_64-apple-darwin.tar.gz",
        (os, arch) => bail!(
            "no pinned uv build for {os}/{arch}; install uv on PATH \
             (https://docs.astral.sh/uv/) and re-run setup"
        ),
    })
}

/// Download the pinned standalone uv release and extract it next to
/// `target` (the managed uv binary path). Progress is streamed to tracing.
async fn download_uv(target: &Path) -> Result<()> {
    let asset = uv_asset_name()?;
    let expected_sha256 = uv_asset_sha256(asset)?;
    let url = format!("https://github.com/astral-sh/uv/releases/download/{UV_VERSION}/{asset}");
    let dir = target
        .parent()
        .context("managed uv path has no parent directory")?;
    tokio::fs::create_dir_all(dir)
        .await
        .with_context(|| format!("failed to create '{}'", dir.display()))?;
    tracing::info!(url = %url, "downloading uv {UV_VERSION}");

    let response = reqwest::get(&url)
        .await
        .and_then(reqwest::Response::error_for_status)
        .with_context(|| format!("failed to download {url}"))?;
    let total = response.content_length();
    // Unique temp name (pid suffix) so a concurrent writer — another
    // process not serialized by our setup lock — can never interleave into
    // the same file; renamed into place only after the checksum verifies.
    let temp = dir.join(format!("{asset}.{}.part", std::process::id()));
    let mut file = tokio::fs::File::create(&temp)
        .await
        .with_context(|| format!("failed to create '{}'", temp.display()))?;
    let mut stream = response.bytes_stream();
    let mut hasher = {
        use sha2::Digest as _;
        sha2::Sha256::new()
    };
    let mut downloaded: u64 = 0;
    let mut next_log = DOWNLOAD_LOG_STEP;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.with_context(|| format!("download of {url} failed mid-stream"))?;
        file.write_all(&chunk)
            .await
            .with_context(|| format!("failed to write '{}'", temp.display()))?;
        {
            use sha2::Digest as _;
            hasher.update(&chunk);
        }
        downloaded += chunk.len() as u64;
        if downloaded >= next_log {
            next_log = downloaded + DOWNLOAD_LOG_STEP;
            match total {
                Some(total) => tracing::info!(
                    "downloading uv: {} / {} MiB",
                    downloaded / (1024 * 1024),
                    total / (1024 * 1024)
                ),
                None => tracing::info!("downloading uv: {} MiB", downloaded / (1024 * 1024)),
            }
        }
    }
    file.flush().await.ok();
    drop(file);

    let actual_sha256 = {
        use sha2::Digest as _;
        hex_string(&hasher.finalize())
    };
    if actual_sha256 != expected_sha256 {
        tokio::fs::remove_file(&temp).await.ok();
        bail!(
            "checksum mismatch for {url}: expected sha256 {expected_sha256}, \
             got {actual_sha256} — the download is corrupted or tampered \
             with; refusing to extract"
        );
    }
    tracing::info!(
        size_mib = downloaded / (1024 * 1024),
        sha256 = %actual_sha256,
        "download complete, checksum verified; extracting"
    );

    // Prefer the canonical archive name; if the rename loses a race with
    // another (non-locked) process, extract from our verified temp file.
    let canonical = dir.join(asset);
    let archive = match std::fs::rename(&temp, &canonical) {
        Ok(()) => canonical,
        Err(_) => temp,
    };
    let archive_for_task = archive.clone();
    let dir_for_task = dir.to_path_buf();
    tokio::task::spawn_blocking(move || extract_uv_archive(&archive_for_task, &dir_for_task))
        .await
        .context("uv extraction task panicked")?
        .with_context(|| format!("failed to extract '{}'", archive.display()))?;
    tokio::fs::remove_file(&archive).await.ok();

    if !target.is_file() {
        bail!(
            "extracted uv archive did not contain '{}'",
            target.display()
        );
    }
    tracing::info!(uv = %target.display(), "uv {UV_VERSION} installed");
    Ok(())
}

/// The pinned checksum for a release asset ([`UV_ASSET_SHA256`]).
fn uv_asset_sha256(asset: &str) -> Result<&'static str> {
    UV_ASSET_SHA256
        .iter()
        .find(|(name, _)| *name == asset)
        .map(|(_, sha)| *sha)
        .with_context(|| format!("no pinned sha256 for uv asset '{asset}' (UV_ASSET_SHA256)"))
}

/// Windows zip: uv.exe/uvx.exe/uvw.exe sit at the archive root. Only file
/// basenames are used (zip-slip guard) and every regular file is extracted
/// flat into `dest`.
#[cfg(windows)]
fn extract_uv_archive(archive: &Path, dest: &Path) -> Result<()> {
    let file = std::fs::File::open(archive)?;
    let mut zip = zip::ZipArchive::new(file)?;
    for index in 0..zip.len() {
        let mut entry = zip.by_index(index)?;
        if !entry.is_file() {
            continue;
        }
        let Some(name) = Path::new(entry.name()).file_name().map(PathBuf::from) else {
            continue;
        };
        let mut out = std::fs::File::create(dest.join(name))?;
        std::io::copy(&mut entry, &mut out)?;
    }
    Ok(())
}

/// Unix tar.gz: entries live under a `uv-<triple>/` directory. The leading
/// directory is stripped (basenames only — also the path-traversal guard)
/// and the executable bit is set.
#[cfg(unix)]
fn extract_uv_archive(archive: &Path, dest: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    let file = std::fs::File::open(archive)?;
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(file));
    for entry in tar.entries()? {
        let mut entry = entry?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let Some(name) = entry.path()?.file_name().map(PathBuf::from) else {
            continue;
        };
        let out = dest.join(name);
        entry.unpack(&out)?;
        std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o755))?;
    }
    Ok(())
}

/// Spawn a uv child in `cwd` with stdout/stderr streamed line-by-line into
/// tracing (mirrors ui.rs `run_logged`; uv writes its progress to stderr).
/// `UV_PROJECT_ENVIRONMENT` is pinned to the guarded managed venv so no
/// ambient uv configuration (env vars, user-level uv.toml) can redirect the
/// operation to another environment. On failure the error carries the exit
/// status and the last stderr lines.
async fn run_uv_logged(
    uv: &Path,
    args: &[String],
    cwd: &Path,
    venv: &Path,
    what: &'static str,
) -> Result<()> {
    guard_managed_venv(venv)?;
    let mut command = Command::new(uv);
    command
        .args(args)
        .current_dir(cwd)
        .env("UV_PROJECT_ENVIRONMENT", venv)
        // A different active venv (e.g. the repo root's) would make uv warn
        // or bail; the managed environment is explicit, so drop it.
        .env_remove("VIRTUAL_ENV")
        // AppImage-style launchers (the Desktop AppRun script among them)
        // export PYTHONHOME/PYTHONPATH pointing into their transient mount;
        // uv's build-isolation interpreter inherits them and dies before
        // main ("init_fs_encoding: ... No module named 'encodings'"). No uv
        // operation here legitimately wants either.
        .env_remove("PYTHONHOME")
        .env_remove("PYTHONPATH")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    detach_from_console(&mut command);
    die_with_parent(&mut command);
    // Armed with `die_with_parent`, so it forks from the permanent thread.
    let mut child = spawn_supervised_tokio(command)
        .await
        .with_context(|| format!("failed to spawn {what} ('{}')", uv.display()))?;
    let job_guard = JobGuard::assign_tokio(&child);
    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");
    let tail = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_TAIL_LINES)));
    let stdout_task = tokio::spawn(forward_lines(stdout, what, "stdout", None));
    let stderr_task = tokio::spawn(forward_lines(
        stderr,
        what,
        "stderr",
        Some(Arc::clone(&tail)),
    ));
    let status = child
        .wait()
        .await
        .with_context(|| format!("failed to wait for {what}"))?;
    job_guard.release();
    let _ = stdout_task.await;
    let _ = stderr_task.await;
    if !status.success() {
        let tail = tail.lock().expect("stderr tail lock");
        let tail = tail.iter().cloned().collect::<Vec<_>>().join("\n");
        bail!("{what} failed with {status}; last output:\n{tail}");
    }
    Ok(())
}

/// Forward one child stream to tracing, optionally keeping the last
/// [`STDERR_TAIL_LINES`] lines for error reporting.
async fn forward_lines(
    stream: impl AsyncRead + Unpin,
    what: &'static str,
    name: &'static str,
    tail: Option<Arc<Mutex<VecDeque<String>>>>,
) {
    let mut lines = BufReader::new(stream).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) => {
                let line = line.trim_end();
                if line.is_empty() {
                    continue;
                }
                tracing::info!(setup = what, stream = name, "{line}");
                if let Some(tail) = &tail {
                    let mut tail = tail.lock().expect("stderr tail lock");
                    if tail.len() == STDERR_TAIL_LINES {
                        tail.pop_front();
                    }
                    tail.push_back(line.to_string());
                }
            }
            Ok(None) => break,
            Err(err) => {
                tracing::debug!(setup = what, stream = name, "stream read failed: {err}");
                break;
            }
        }
    }
}

/// Startup auto-trigger (gateway and `inferio` modes): run setup before the
/// orchestrator starts when local inference is enabled, `auto_setup` is on,
/// no explicit interpreter is configured (a user-specified interpreter is
/// never auto-managed), and [`auto_setup_needed`] says the managed
/// environment is missing, incomplete (interrupted first sync — the
/// completion sentinel is absent), or stale (uv.lock changed). A legacy
/// root `.venv` without a managed venv suppresses the trigger
/// (pre-restructure installs keep working untouched). Failures are logged,
/// not fatal: the server comes up with inference unavailable rather than
/// dying.
///
/// `inference_enabled` is passed by the caller because the `inferio`
/// subcommand implies local inference regardless of the config flag.
pub async fn maybe_auto_setup(settings: &Settings, inference_enabled: bool) {
    let local = &settings.inference_local;
    if !inference_enabled || !local.python_env.auto_setup || local.python.is_some() {
        return;
    }
    // NixOS module soft-fail preStart sets this after a failed setup attempt so
    // ExecStart does not immediately re-run multi-GB setup while the unit looks
    // active but is not yet listening. Operators re-run `panoptikon setup` or
    // restart after fixing the failure; lockfile drift after a good start still
    // uses auto_setup on the next process without this flag.
    if std::env::var_os("PANOPTIKON_SKIP_IMMEDIATE_AUTO_SETUP").is_some() {
        tracing::warn!(
            "skipping automatic setup (PANOPTIKON_SKIP_IMMEDIATE_AUTO_SETUP); \
             preStart already attempted setup — run `panoptikon setup` or restart \
             after fixing the environment"
        );
        return;
    }
    let Some(reason) = auto_setup_needed() else {
        return;
    };
    tracing::info!(
        reason,
        "running setup automatically (disable with \
         [inference_local.python_env] auto_setup = false)"
    );
    match run(
        settings,
        SetupOptions {
            accelerator: None,
            force: false,
            skip_if_converged: true,
        },
    )
    .await
    {
        Ok(()) => tracing::info!("automatic Python environment setup finished"),
        Err(err) => tracing::error!(
            error = format!("{err:#}"),
            "automatic Python environment setup failed; local inference will \
             be unavailable until `panoptikon setup` succeeds"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A uv still open for writing (in the server, by a child forked while
    /// it was written) is run once it is closed.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_uv_still_open_for_writing_is_run_once_closed() {
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let uv = dir.path().join("uv");
        let mut file = std::fs::File::create(&uv).unwrap();
        file.write_all(b"#!/bin/sh\necho 'uv 0.11.28'\n").unwrap();
        std::fs::set_permissions(&uv, std::fs::Permissions::from_mode(0o755)).unwrap();
        let closed = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            drop(file);
        });
        assert_eq!(validate_uv(&uv).await.unwrap(), "0.11.28");
        closed.await.unwrap();
    }

    fn probes(os: &'static str) -> DetectionProbes {
        DetectionProbes {
            os,
            // Apple Silicon on macOS, x86_64 elsewhere; the other arm is
            // exercised explicitly where it matters.
            arch: if os == "macos" { "aarch64" } else { "x86_64" },
            nvidia_smi_on_path: false,
            system32_nvidia_smi: false,
            proc_driver_nvidia: false,
            rocm_dir: false,
            rocm_smi_on_path: false,
            kfd_gpus: Vec::new(),
            gfx_override: false,
        }
    }

    #[test]
    fn desktop_setup_is_explicit_non_destructive_and_rechecks_policy() {
        let mut local = crate::config::InferenceLocalConfig {
            enabled: true,
            ..Default::default()
        };
        let options = desktop_setup_options(&local, Accelerator::Auto).unwrap();
        assert_eq!(options.accelerator, Some(Accelerator::Auto));
        assert!(!options.skip_if_converged && !options.force);
        assert!(desktop_setup_options(&local, Accelerator::Cpu).is_err());
        local.python = Some("custom".into());
        assert!(desktop_setup_options(&local, Accelerator::Auto).is_err());
        local.python = None;
        local.python_env.auto_setup = false;
        assert!(desktop_setup_options(&local, Accelerator::Auto).is_err());
        local.python_env.auto_setup = true;
        local.enabled = false;
        assert!(desktop_setup_options(&local, Accelerator::Auto).is_err());
    }

    /// The auto-detection decision table: macOS is always the PyPI/MPS path
    /// (even with stray GPU evidence), any NVIDIA probe wins CUDA, ROCm
    /// evidence only counts on x86_64 Linux, and no evidence means CPU.
    #[test]
    fn accelerator_decision_table() {
        // macOS: always PyPI wheels, which on Apple Silicon carry Metal.
        let mut mac = probes("macos");
        mac.nvidia_smi_on_path = true;
        mac.rocm_smi_on_path = true;
        assert_eq!(decide_accelerator(&mac).0, Accelerator::Mps);
        // An Intel Mac has no Metal backend we price.
        let mut intel_mac = probes("macos");
        intel_mac.arch = "x86_64";
        assert_eq!(decide_accelerator(&intel_mac).0, Accelerator::Cpu);

        // Windows: System32 nvidia-smi or PATH nvidia-smi → CUDA.
        let mut win = probes("windows");
        assert_eq!(decide_accelerator(&win).0, Accelerator::Cpu);
        win.system32_nvidia_smi = true;
        assert_eq!(decide_accelerator(&win).0, Accelerator::Cuda);
        let mut win = probes("windows");
        win.nvidia_smi_on_path = true;
        assert_eq!(decide_accelerator(&win).0, Accelerator::Cuda);
        // ROCm evidence is ignored off Linux.
        let mut win = probes("windows");
        win.rocm_smi_on_path = true;
        win.kfd_gpus = vec!["gfx1100".into()];
        assert_eq!(decide_accelerator(&win).0, Accelerator::Cpu);

        // Linux: /proc/driver/nvidia or nvidia-smi → CUDA, which beats ROCm.
        let mut linux = probes("linux");
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Cpu);
        linux.proc_driver_nvidia = true;
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Cuda);
        linux.rocm_dir = true;
        linux.kfd_gpus = vec!["gfx1100".into()];
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Cuda);
        // ROCm without NVIDIA, where KFD lists no GPU: /opt/rocm or
        // rocm-smi → ROCm.
        let mut linux = probes("linux");
        linux.rocm_dir = true;
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Rocm);
        let mut linux = probes("linux");
        linux.rocm_smi_on_path = true;
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Rocm);
        // The kernel driver alone (the ROCm wheel bundles the user space):
        // ROCm when any listed GPU is a target of the wheel, so a supported
        // dGPU beside an unsupported iGPU counts.
        let mut linux = probes("linux");
        linux.kfd_gpus = vec!["gfx1036".into(), "gfx1100".into()];
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Rocm);
        // An iGPU the wheel has no kernels for stays on the CPU, and the
        // logged evidence names its target, with ROCm installed or not.
        linux.kfd_gpus = vec!["gfx1036".into()];
        assert!(unsupported_kfd_target(&linux));
        let (accelerator, evidence) = decide_accelerator(&linux);
        assert_eq!(accelerator, Accelerator::Cpu);
        assert!(evidence.contains("gfx1036"), "{evidence}");
        linux.rocm_dir = true;
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Cpu);
        linux.rocm_dir = false;
        linux.rocm_smi_on_path = true;
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Cpu);
        linux.rocm_smi_on_path = false;
        // Unless the gfx override makes it run the wheel's kernels.
        linux.kfd_gpus = vec!["gfx1031".into()];
        linux.gfx_override = true;
        assert!(!unsupported_kfd_target(&linux));
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Rocm);
        linux.kfd_gpus.clear();
        assert_eq!(decide_accelerator(&linux).0, Accelerator::Cpu);
        // The ROCm wheels are x86_64 only.
        let mut arm = probes("linux");
        arm.arch = "aarch64";
        arm.rocm_dir = true;
        arm.kfd_gpus = vec!["gfx1100".into()];
        assert_eq!(decide_accelerator(&arm).0, Accelerator::Cpu);
    }

    /// A re-sync of an existing venv keeps the accelerator that venv was
    /// synced for: `auto` on a box whose probes say CUDA must not replace a
    /// deliberate CPU install. An explicit choice — CLI or config, `auto`
    /// included — still wins, and a host with no completed setup still probes.
    #[test]
    fn auto_keeps_the_accelerator_the_venv_was_synced_for() {
        let mut host = probes("linux");
        host.nvidia_smi_on_path = true;
        assert_eq!(decide_accelerator(&host).0, Accelerator::Cuda);

        // `auto` alone would re-probe, and the probes above answer cuda.
        let requested = requested_accelerator(None, Accelerator::Auto, Some(Accelerator::Cpu));
        assert_eq!(requested, Accelerator::Cpu);
        assert_eq!(resolve_accelerator(requested).unwrap().0, Accelerator::Cpu);
        assert_eq!(
            requested_accelerator(None, Accelerator::Auto, None),
            Accelerator::Auto
        );
        // The user asked for something else, in either place.
        assert_eq!(
            requested_accelerator(
                Some(Accelerator::Cuda),
                Accelerator::Auto,
                Some(Accelerator::Cpu)
            ),
            Accelerator::Cuda
        );
        assert_eq!(
            requested_accelerator(None, Accelerator::Cuda, Some(Accelerator::Cpu)),
            Accelerator::Cuda
        );
        // `--accelerator auto` is the way to ask for a fresh probe.
        assert_eq!(
            requested_accelerator(
                Some(Accelerator::Auto),
                Accelerator::Auto,
                Some(Accelerator::Cpu)
            ),
            Accelerator::Auto
        );
    }

    /// A data folder carried from another machine brings its sentinel: the
    /// venv names an accelerator this platform has no wheels for. Setup
    /// re-probes instead of passing it to `resolve_accelerator`, which bails.
    #[test]
    fn an_installed_accelerator_this_platform_rejects_re_probes() {
        let foreign = if cfg!(target_os = "macos") {
            Accelerator::Rocm
        } else {
            Accelerator::Mps
        };
        assert!(resolve_accelerator(foreign).is_err(), "the wedge");
        assert_eq!(
            requested_accelerator(None, Accelerator::Auto, Some(foreign)),
            Accelerator::Auto
        );
        // An explicit request for it is still the user's to get wrong.
        assert_eq!(
            requested_accelerator(Some(foreign), Accelerator::Auto, None),
            foreign
        );
    }

    /// Accelerator → pyproject extra mapping, and command construction for
    /// both uv operations (`--locked` is what makes the lock authoritative).
    #[test]
    fn uv_command_construction() {
        assert_eq!(accelerator_extra(Accelerator::Cuda), "cu128");
        assert_eq!(accelerator_extra(Accelerator::Rocm), "rocm");
        assert_eq!(accelerator_extra(Accelerator::Cpu), "cpu");
        // MPS is a *label*: there is no `mps` extra in pyproject.toml, and
        // the wheels an Apple Silicon host installs are `cpu`'s (which on
        // macOS are the default-PyPI ones that carry Metal).
        assert_eq!(accelerator_extra(Accelerator::Mps), "mps");
        assert_eq!(wheel_extra(Accelerator::Mps), "cpu");
        for accelerator in [Accelerator::Cuda, Accelerator::Rocm, Accelerator::Cpu] {
            assert_eq!(wheel_extra(accelerator), accelerator_extra(accelerator));
        }
        assert_eq!(
            uv_sync_args("cu128", false),
            ["sync", "--locked", "--extra", "cu128"]
        );
        let venv = std::env::temp_dir().join("pan-venv");
        assert_eq!(
            uv_venv_args(&venv),
            [
                "venv".to_string(),
                venv.display().to_string(),
                "--python".into(),
                PYTHON_VERSION.into()
            ]
        );
    }

    /// The per-mode managed paths (docs/architecture.md): the dev layout is
    /// the pre-bundling one; extracted mode keys the project dir by version
    /// but keeps the venv outside it (version bumps re-extract sources, the
    /// sentinel's lock hash drives the re-sync).
    #[test]
    fn managed_python_paths_per_mode() {
        use crate::resources::PySourceMode::*;
        let dev = ManagedPython::for_mode(Dev);
        assert_eq!(dev.project_dir, PathBuf::from("python"));
        assert_eq!(dev.venv, PathBuf::from("python/.venv"));
        assert_eq!(dev.uv_lock, PathBuf::from("python/uv.lock"));
        assert!(dev.legacy_suppresses);

        let extracted = ManagedPython::for_mode(Extracted);
        assert_eq!(
            extracted.project_dir,
            Path::new("runtime/pysrc").join(crate::resources::VERSION)
        );
        assert_eq!(extracted.venv, PathBuf::from("runtime/venv"));
        assert_eq!(
            extracted.uv_lock,
            Path::new("runtime/pysrc")
                .join(crate::resources::VERSION)
                .join("uv.lock")
        );
        assert!(!extracted.legacy_suppresses);
    }

    /// The safety guard: only the CWD-resolved managed venv of the ACTIVE
    /// mode passes; the repo-root legacy venv, sibling paths, the other
    /// mode's venv, and arbitrary paths are all refused.
    #[test]
    fn venv_guard_refuses_everything_but_the_managed_venv() {
        use crate::resources::PySourceMode::*;
        let active_mode = crate::resources::py_source_mode();
        let active = ManagedPython::for_mode(active_mode).venv;
        let managed = std::path::absolute(&active).unwrap();
        guard_managed_venv(&managed).unwrap();

        let other_mode = match active_mode {
            Dev => Extracted,
            Extracted => Dev,
        };
        for bad in [
            std::path::absolute(".venv").unwrap(),
            std::path::absolute("python/.venv2").unwrap(),
            std::path::absolute("python").unwrap(),
            // The OTHER mode's managed venv is refused too: the guard is
            // strict about the active mode.
            std::path::absolute(ManagedPython::for_mode(other_mode).venv).unwrap(),
            active.clone(), // relative spelling is refused too
            std::env::temp_dir().join("some-venv"),
        ] {
            let err = guard_managed_venv(&bad).unwrap_err();
            assert!(
                err.to_string().contains("refusing to operate"),
                "path {bad:?} produced: {err}"
            );
        }
    }

    /// `runtime/` or the venv itself, moved to another disk and linked back.
    #[cfg(unix)]
    #[test]
    fn the_venv_and_the_folder_holding_it_can_be_links() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("disk/venv")).unwrap();
        let runtime = root.path().join("runtime");
        std::os::unix::fs::symlink(root.path().join("disk"), &runtime).unwrap();
        recovery_site_packages(&runtime.join("venv")).unwrap();
        std::os::unix::fs::symlink("venv", runtime.join("linked")).unwrap();
        recovery_site_packages(&runtime.join("linked")).unwrap();
    }

    /// A linked environment is updated in place. It is never deleted or
    /// recreated through the link, and somebody else's is left alone.
    #[cfg(unix)]
    #[test]
    fn a_linked_venv_is_updated_but_never_replaced() {
        let root = tempfile::tempdir().unwrap();
        let (disk, venv) = (root.path().join("disk"), root.path().join("venv"));
        std::os::unix::fs::symlink(&disk, &venv).unwrap();
        let ours = Some("extra=cpu\npending_extra=cpu\n");
        assert!(
            guard_linked_venv(&venv, false, false, None).is_err(),
            "dangling"
        );
        std::fs::create_dir(&disk).unwrap();
        guard_linked_venv(&venv, false, false, None).unwrap();
        std::fs::write(disk.join("pyvenv.cfg"), "").unwrap();
        guard_linked_venv(&venv, false, true, ours).unwrap();
        assert!(
            guard_linked_venv(&venv, true, true, ours).is_err(),
            "--force"
        );
        assert!(
            guard_linked_venv(&venv, false, false, ours).is_err(),
            "no interpreter"
        );
        assert!(
            guard_linked_venv(&venv, false, true, None).is_err(),
            "not ours"
        );
        guard_linked_venv(&disk, true, true, ours).unwrap();
    }

    /// Only a sync that touched the packages makes the next start reinstall
    /// all of them.
    #[test]
    fn a_failed_sync_that_changed_no_package_needs_no_repair() {
        let root = tempfile::tempdir().unwrap();
        let (venv, marker) = (root.path(), root.path().join(SETUP_SENTINEL));
        let site = venv.join(site_packages_relpath());
        std::fs::create_dir_all(&site).unwrap();
        let old = "extra=cpu\nuv_lock_sha256=OLD\n";
        let failed_sync = |extra: &str, complete, touch: bool| {
            let packages = packages_changed_at(venv);
            std::fs::write(&marker, pending_sentinel(complete, extra)).unwrap();
            if touch {
                // Longer than a tick of the file system's clock.
                std::thread::sleep(std::time::Duration::from_millis(50));
                std::fs::create_dir(site.join("new")).unwrap();
            }
            keep_untouched_environment(venv, complete, extra, packages);
            let left = read_sentinel(venv).unwrap();
            needs_reinstall(true, false, left.as_deref(), "NEW")
        };
        assert!(!failed_sync("cpu", Some(old), false));
        assert_eq!(read_sentinel(venv).unwrap().as_deref(), Some(old));
        assert!(failed_sync("cpu", Some(old), true), "packages changed");
        assert!(
            failed_sync("cu128", Some(old), false),
            "a switch is retried"
        );
        assert!(failed_sync("cpu", None, false), "nothing was complete");
        std::fs::remove_dir_all(&site).unwrap();
        assert!(failed_sync("cpu", Some(old), false), "unreadable");
    }

    /// `uv --version` output parsing and the PATH-uv minimum floor.
    #[test]
    fn uv_version_parsing() {
        assert_eq!(
            parse_uv_version("uv 0.11.28 (ebf0f43d7 2026-07-07)").as_deref(),
            Some("0.11.28")
        );
        assert_eq!(parse_uv_version("uv 0.6.13\n").as_deref(), Some("0.6.13"));
        assert_eq!(parse_uv_version("not uv"), None);
        assert_eq!(parse_uv_version(""), None);
        assert!(version_at_least("0.6.13", UV_MIN_VERSION));
        assert!(version_at_least("1.0.0", UV_MIN_VERSION));
        assert!(!version_at_least("0.6.12", UV_MIN_VERSION));
        assert!(!version_at_least("0.5.9", UV_MIN_VERSION));
    }

    /// Every platform asset has a pinned checksum, and the lookup rejects
    /// unknown assets.
    #[test]
    fn uv_asset_checksums_pinned() {
        for asset in [
            "uv-x86_64-pc-windows-msvc.zip",
            "uv-x86_64-unknown-linux-gnu.tar.gz",
            "uv-aarch64-unknown-linux-gnu.tar.gz",
            "uv-aarch64-apple-darwin.tar.gz",
            "uv-x86_64-apple-darwin.tar.gz",
        ] {
            let sha = uv_asset_sha256(asset).unwrap();
            assert_eq!(sha.len(), 64, "{asset}: not a sha256 hex digest");
            assert!(sha.chars().all(|c| c.is_ascii_hexdigit()));
        }
        assert!(uv_asset_sha256("uv-unknown.zip").is_err());
        // The asset for the current platform (when supported) is pinned.
        if let Ok(asset) = uv_asset_name() {
            assert!(uv_asset_sha256(asset).is_ok());
        }
    }

    /// Sentinel classification: absent/malformed = Missing (setup never
    /// completed), matching hash = Valid, anything else = Stale.
    #[test]
    fn sentinel_status_classification() {
        let current = Some("abc123");
        assert_eq!(sentinel_status_from(None, current), SentinelStatus::Missing);
        assert_eq!(
            sentinel_status_from(Some("garbage without the key"), current),
            SentinelStatus::Missing
        );
        assert_eq!(
            sentinel_status_from(Some("extra=cu128\nuv_lock_sha256=abc123\n"), current),
            SentinelStatus::Valid
        );
        assert_eq!(
            sentinel_status_from(Some("extra=cu128\nuv_lock_sha256=OLD\n"), current),
            SentinelStatus::Stale
        );
        // Unreadable current lock: present sentinel counts as stale (re-run
        // surfaces the real problem), absent stays missing.
        assert_eq!(
            sentinel_status_from(Some("uv_lock_sha256=abc123"), None),
            SentinelStatus::Stale
        );
        assert_eq!(sentinel_status_from(None, None), SentinelStatus::Missing);
    }

    /// The sentinel's `extra=` line round-trips through the accelerator
    /// mapping: what `write_sentinel` records for a resolved accelerator is
    /// exactly what `installed_accelerator` reads back. Unknown extras and
    /// sentinels without the key degrade to `None` (config-based fallback).
    #[test]
    fn sentinel_extra_round_trips_accelerators() {
        for accel in [
            Accelerator::Cpu,
            Accelerator::Cuda,
            Accelerator::Rocm,
            Accelerator::Mps,
        ] {
            let extra = accelerator_extra(accel);
            let content = format!("extra={extra}\nuv_lock_sha256=abc123\n");
            assert_eq!(
                sentinel_extra(&content).and_then(extra_accelerator),
                Some(accel),
                "extra '{extra}' must map back to {accel:?}"
            );
        }
        assert_eq!(sentinel_extra("uv_lock_sha256=abc123\n"), None);
        assert_eq!(extra_accelerator("cu999"), None);
        // The pre-`mps` sentinel every existing Mac carries. It reads back as
        // `Cpu` here — the label is genuinely all the file says — and the
        // *wheels* it names are the ones an `mps` resolution wants, which is
        // what stops the convergence check from re-syncing such a venv for a
        // label change.
        assert_eq!(extra_accelerator("cpu"), Some(Accelerator::Cpu));
        assert_eq!(
            extra_accelerator("cpu").map(wheel_extra),
            Some(wheel_extra(Accelerator::Mps))
        );
    }

    /// On Apple Silicon every request but an explicit `cpu` resolves to
    /// the accelerator, and `mps` is refused everywhere else. Only the arms
    /// that do not depend on the host platform are asserted unconditionally;
    /// the rest are `cfg`-split, because `resolve_accelerator` consults the
    /// build target (there is no probe injection on this path).
    #[test]
    fn apple_silicon_resolves_to_the_accelerator() {
        assert_eq!(macos_default("aarch64"), Accelerator::Mps);
        assert_eq!(
            macos_default("x86_64"),
            Accelerator::Cpu,
            "Intel Macs are out of scope and must not get a synthetic device"
        );
        #[cfg(target_os = "macos")]
        {
            // `auto` and an explicit `cuda` (macOS has never had CUDA wheels)
            // both land on the accelerator; explicit `cpu` is the one way out.
            let expected = macos_default(std::env::consts::ARCH);
            assert_eq!(resolve_accelerator(Accelerator::Auto).unwrap().0, expected);
            assert_eq!(resolve_accelerator(Accelerator::Cuda).unwrap().0, expected);
            assert_eq!(
                resolve_accelerator(Accelerator::Cpu).unwrap().0,
                Accelerator::Cpu
            );
        }
        #[cfg(not(target_os = "macos"))]
        {
            assert!(
                resolve_accelerator(Accelerator::Mps).is_err(),
                "MPS exists only on Apple Silicon"
            );
            assert_eq!(
                resolve_accelerator(Accelerator::Cuda).unwrap().0,
                Accelerator::Cuda,
                "the coercion is macOS-only"
            );
        }
    }

    /// The auto-trigger decision table: a managed interpreter is judged by
    /// its sentinel; without one, the legacy root .venv suppresses the
    /// trigger (pre-restructure installs untouched); fresh installs fire.
    #[test]
    fn auto_setup_decision_table() {
        use SentinelStatus::*;
        // Managed venv complete: never fires, legacy irrelevant.
        assert_eq!(auto_setup_decision(true, false, Valid), None);
        assert_eq!(auto_setup_decision(true, true, Valid), None);
        // Managed venv interrupted or stale: fires even with a legacy venv.
        assert!(auto_setup_decision(true, false, Missing).is_some());
        assert!(auto_setup_decision(true, true, Missing).is_some());
        assert!(auto_setup_decision(true, false, Stale).is_some());
        assert!(auto_setup_decision(true, true, Stale).is_some());
        // No managed venv: legacy suppresses, fresh install fires.
        assert_eq!(auto_setup_decision(false, true, Missing), None);
        assert!(auto_setup_decision(false, false, Missing).is_some());
    }

    /// A switch marks the sentinel pending before `uv sync` touches the venv.
    /// The pending form is `Missing`, so a restart after a kill re-runs setup
    /// (the old sentinel stayed `Valid` for a half-replaced venv), and `auto`
    /// resumes the requested extra instead of the one being replaced.
    #[test]
    fn an_interrupted_switch_re_arms_setup_and_resumes_its_extra() {
        let hash = Some("abc123");
        let cpu = "extra=cpu\nuv_lock_sha256=abc123\n";
        let pending = pending_sentinel(Some(cpu), "cu128");
        assert_eq!(pending, "extra=cpu\npending_extra=cu128\n");
        assert_eq!(sentinel_status_from(Some(cpu), hash), SentinelStatus::Valid);
        assert_eq!(
            sentinel_status_from(Some(pending.as_str()), hash),
            SentinelStatus::Missing
        );
        assert!(auto_setup_decision(true, false, SentinelStatus::Missing).is_some());
        // The installed build is still what `extra=` says until a sync
        // completes; the resumed request comes from `pending_extra=`.
        assert_eq!(
            sentinel_extra(&pending).and_then(extra_accelerator),
            Some(Accelerator::Cpu)
        );
        let resumed = sentinel_pending_extra(&pending).and_then(extra_accelerator);
        assert_eq!(resumed, Some(Accelerator::Cuda));
        assert_eq!(
            requested_accelerator(None, Accelerator::Auto, resumed.or(Some(Accelerator::Cpu))),
            Accelerator::Cuda
        );
        // A configured accelerator still wins over the interrupted one.
        assert_eq!(
            requested_accelerator(None, Accelerator::Cpu, resumed),
            Accelerator::Cpu
        );
        // A second interruption keeps the last completed build.
        assert_eq!(
            pending_sentinel(Some(pending.as_str()), "rocm"),
            "extra=cpu\npending_extra=rocm\n"
        );
        // First sync and a lock change are pending too.
        assert_eq!(pending_sentinel(None, "cpu"), "pending_extra=cpu\n");
        assert_eq!(
            pending_sentinel(Some("extra=cpu\nuv_lock_sha256=OLD\n"), "cpu"),
            "extra=cpu\npending_extra=cpu\n"
        );
        // Even a same-extra sync may repair a missing dependency.
        assert_eq!(
            pending_sentinel(Some(cpu), "cpu"),
            "extra=cpu\npending_extra=cpu\n"
        );
        assert_eq!(
            pending_sentinel(Some(cpu), "mps"),
            "extra=cpu\npending_extra=mps\n"
        );
    }

    /// Real uv may install torch's .dist-info before its module files.
    /// A retry must reinstall every locked package even if uv considers
    /// its version current. A failed retry keeps requiring this repair.
    #[test]
    fn interrupted_sync_reinstalls_the_full_locked_selection() {
        let old = "extra=cu128\nuv_lock_sha256=abc123\n";
        assert!(!needs_reinstall(false, false, None, "abc123"));
        assert!(!needs_reinstall(true, false, Some(old), "abc123"));
        assert!(!needs_reinstall(true, false, Some(old), "changed"));
        let interrupted = pending_sentinel(Some(old), "cpu");
        assert!(!needs_reinstall(true, true, Some(&interrupted), "abc123"));
        for state in [
            None,
            Some("pending_extra=cpu\n"),
            Some(interrupted.as_str()),
            Some("extra=cpu\npending_ex"),
            Some("extra=cpu\nuv_lock_sha256=\n"),
            Some("extra=cpu\npending_extra=cpu\nuv_lock_sha256=abc123\n"),
        ] {
            let repair = needs_reinstall(true, false, state, "abc123");
            for extra in ["cpu", "cu128", "rocm"] {
                assert_eq!(
                    uv_sync_args(extra, repair),
                    ["sync", "--locked", "--extra", extra, "--reinstall"]
                );
                let retry = pending_sentinel(state, extra);
                assert!(needs_reinstall(true, false, Some(&retry), "changed"));
                assert_eq!(sentinel_pending_extra(&retry), Some(extra));
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_link_cannot_redirect_a_managed_reinstall() {
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("user");
        let managed = dir.path().join("managed");
        std::fs::create_dir(&user).unwrap();
        guard_venv_directory(&managed).unwrap();
        guard_venv_directory(&user).unwrap();
        std::os::unix::fs::symlink(&user, &managed).unwrap();
        assert!(guard_venv_directory(&managed).is_err());
        assert!(read_sentinel(&user).unwrap().is_none());
    }

    fn interrupted_wheel(site: &Path, name: &str, tag: &str, complete: bool) -> PathBuf {
        let dir = site.join(format!("{name}-1.0+{tag}.dist-info"));
        std::fs::create_dir_all(&dir).unwrap();
        if complete {
            std::fs::write(
                dir.join("METADATA"),
                format!("Name: {name}\nVersion: 1.0+{tag}\n"),
            )
            .unwrap();
            std::fs::write(dir.join("RECORD"), format!("{name}/__init__.py,,\n")).unwrap();
        }
        dir
    }

    fn interrupted_lock(root: &Path) -> (PathBuf, String) {
        let mut source = String::new();
        for name in ["torch", "torchvision", "torchaudio"] {
            for tag in ["cpu", "cu128", "rocm7.2"] {
                source.push_str(&format!(
                    "[[package]]\nname='{name}'\nversion='1.0+{tag}'\n"
                ));
            }
        }
        let lock = root.join("uv.lock");
        std::fs::write(&lock, &source).unwrap();
        (lock, sha256_hex_of(source.as_bytes()))
    }

    #[test]
    fn recovery_removes_only_empty_locked_metadata_beside_a_complete_replacement() {
        for (old, new, wheels) in [
            ("cpu", "cu128", "cu128"),
            ("cu128", "rocm7.2", "rocm"),
            ("rocm7.2", "cpu", "cpu"),
        ] {
            let root = tempfile::tempdir().unwrap();
            let (lock, hash) = interrupted_lock(root.path());
            let venv = root.path().join("venv");
            let site = recovery_site_packages(&venv).unwrap();
            let unrelated = interrupted_wheel(&site, "other", old, false);
            let mut pairs = Vec::new();
            for name in ["torch", "torchvision", "torchaudio"] {
                let stale = interrupted_wheel(&site, name, old, false);
                let replacement = interrupted_wheel(&site, name, new, true);
                pairs.push((stale, replacement));
            }
            finish_interrupted_uninstall(&venv, wheels, &lock, &hash).unwrap();
            assert!(unrelated.is_dir());
            for (stale, replacement) in pairs {
                assert!(!stale.exists());
                assert!(replacement.join("RECORD").is_file());
            }
            // A second interruption before publishing completion is safe.
            finish_interrupted_uninstall(&venv, wheels, &lock, &hash).unwrap();
        }
    }

    #[test]
    fn recovery_preserves_ambiguous_metadata_and_rejects_lock_drift() {
        let root = tempfile::tempdir().unwrap();
        let (lock, hash) = interrupted_lock(root.path());
        let venv = root.path().join("venv");
        let site = recovery_site_packages(&venv).unwrap();
        let old = interrupted_wheel(&site, "torch", "cpu", false);
        let active = interrupted_wheel(&site, "torch", "cu128", false);
        let repair = || finish_interrupted_uninstall(&venv, "cu128", &lock, &hash);
        assert!(repair().is_err(), "empty replacement");
        assert!(old.is_dir() && active.is_dir());
        interrupted_wheel(&site, "torch", "cu128", true);
        assert!(finish_interrupted_uninstall(&venv, "cu128", &lock, "different").is_err());
        assert!(old.is_dir());
        let unknown = interrupted_wheel(&site, "torchvision", "other", false);
        interrupted_wheel(&site, "torchvision", "cu128", true);
        assert!(repair().is_err(), "unrecognized wheel");
        assert!(old.is_dir() && unknown.is_dir());
        std::fs::remove_dir(&unknown).unwrap();
        let user = old.join("keep.txt");
        std::fs::write(&user, "keep").unwrap();
        assert!(repair().is_err(), "a nonempty directory must survive");
        assert_eq!(std::fs::read_to_string(&user).unwrap(), "keep");
        assert!(active.join("METADATA").is_file());
    }

    #[cfg(unix)]
    #[test]
    fn recovery_rejects_linked_package_directories_before_and_after_sync() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let (lock, hash) = interrupted_lock(root.path());
        let venv = root.path().join("venv");
        let site = recovery_site_packages(&venv).unwrap();
        let user = root.path().join("user");
        let stale = interrupted_wheel(&user, "torch", "cpu", false);
        interrupted_wheel(&user, "torch", "cu128", true);
        std::fs::create_dir_all(site.parent().unwrap()).unwrap();
        symlink(&user, &site).unwrap();
        assert!(recovery_metadata(&venv).is_err());
        assert!(finish_interrupted_uninstall(&venv, "cu128", &lock, &hash).is_err());
        std::fs::remove_file(&site).unwrap();
        interrupted_wheel(&site, "torch", "cu128", true);
        let linked = site.join(stale.file_name().unwrap());
        symlink(&stale, &linked).unwrap();
        assert!(recovery_metadata(&venv).is_err());
        assert!(finish_interrupted_uninstall(&venv, "cu128", &lock, &hash).is_err());
        assert!(stale.is_dir() && linked.is_symlink());
    }

    /// Sentinel write/read round-trip against the real managed venv path
    /// requires the venv to exist; instead verify the writer's guard: it
    /// refuses any path but the managed venv.
    #[test]
    fn write_sentinel_is_guarded() {
        let dir = tempfile::tempdir().unwrap();
        let err =
            write_sentinel(dir.path(), "cpu", Path::new("python/uv.lock"), "hash").unwrap_err();
        assert!(err.to_string().contains("refusing to operate"), "{err}");
        let err = mark_sync_pending(dir.path(), None, "cpu").unwrap_err();
        assert!(err.to_string().contains("refusing to operate"), "{err}");
    }
}
