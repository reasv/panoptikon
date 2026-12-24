//! ffmpeg/ffprobe executable resolution for scan and extraction jobs
//! (video metadata and frames, thumbnails, audio decoding).
//!
//! Per tool: explicit `[jobs] ffmpeg`/`ffprobe` config path → the managed
//! venv's `static-ffmpeg` package → the bare name, left to PATH lookup at
//! spawn time. static-ffmpeg ships platform binaries for every release
//! target (including ffprobe, which imageio-ffmpeg lacks) but downloads
//! them on first use — `panoptikon setup` prefetches so that download does
//! not land in the middle of the first video scan.
//!
//! Resolution runs once per process, on first use, and is cached: the
//! callers are blocking job helpers, so the python probe (and a possible
//! first-use download) never blocks the async runtime. A bare-name fallback
//! that cannot start is resolved again by the blocked auto-heal
//! ([`ffmpeg_heal_probe`]), so a static-ffmpeg that arrives later (setup
//! finishing, a download that failed offline) is found without a restart.

/// The animated grid rendition
/// (docs/grid-scroll-performance-implementation.md §2, step B2): one H.264
/// loop per animated item, encoded during the visuals pass.
pub(crate) mod animated_loop;
/// Animation-length measurement for GIF/WebP/AVIF
/// (docs/animated-image-spans-design.md §3): pure structure parsing, no
/// ffmpeg, because it feeds the index rather than a rendition.
pub(crate) mod animation;
pub(crate) mod outro;
/// Driver for the outro-detector equivalence harness of design §12
/// (`tools/outro-equivalence`). `cfg(test)` so the shipped binary gains no
/// surface — and the only form with access to `outro`'s `pub(crate)` items,
/// this crate having no library target.
#[cfg(test)]
mod outro_equivalence;
pub(crate) mod transcode;

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::{PoisonError, RwLock};

/// The marker ffmpeg prints when it could not open an input **at all**, as
/// distinct from failing partway through one. It is what gates the `cache:`
/// retry below: an error of any other shape means the input was readable,
/// and a different io path cannot change the verdict.
pub(crate) const FFMPEG_INPUT_OPEN_FAILURE: &str = "Error opening input";

/// What this build can do with one animated-image container — the single
/// table behind three gates that used to each spell out their own mime list:
/// the animation measurement ([`animation::measures_animation`]), the grid
/// ladder's decodability question (`jobs::files::grid_ladder`) and the loop
/// encoder's input preparation (`animated_loop::prepare_input`).
///
/// **Matched on the exact mime essence**, which is the stricter of the two
/// disciplines the three gates had between them and the one that changes
/// nothing: the scan derives every mime from `MimeGuess::essence_str`, so
/// what the indexer can emit is always a bare `type/subtype` with no
/// parameters, and prefix and exact agree on all of it. Where they could
/// disagree — some future `image/webp; …` — exact is what the *column-writing*
/// gate already did, and a container this table declines is declined
/// consistently everywhere: nothing measures a duration for it, so nothing
/// downstream ever calls it animated either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AnimatedContainer {
    /// Not one of the three animated-image containers.
    No,
    /// GIF: every ffmpeg build demuxes it, and no bridge is ever involved.
    Direct,
    /// WebP: ffmpeg may or may not have a native decoder for the animated
    /// form, and where it does not the frame bridge covers it — so a loop is
    /// always producible, and only the *route* varies.
    Bridge,
    /// AVIF: the bridge decodes WebP only, so whether a loop can be produced
    /// at all is this ffmpeg's answer and has to be probed
    /// ([`transcode::hw::animated_avif_decodable`]).
    Probe,
}

impl AnimatedContainer {
    /// Whether this is one of the three containers at all — the mime gate in
    /// front of every animation measurement.
    pub(crate) fn is_container(self) -> bool {
        !matches!(self, Self::No)
    }

    /// Whether a loop is impossible on this build for want of a demuxer. The
    /// one capability question with a runtime answer, and deliberately the
    /// only place the probe is spent: it is a cached `OnceLock`, but the mime
    /// test in front of it means a library with no animated AVIF in it never
    /// spawns ffmpeg for this at all.
    pub(crate) fn loop_is_undecodable(self) -> bool {
        matches!(self, Self::Probe) && !transcode::hw::animated_avif_decodable()
    }
}

/// [`AnimatedContainer`] for one mime type.
pub(crate) fn animated_container_support(mime_type: &str) -> AnimatedContainer {
    match mime_type {
        "image/gif" => AnimatedContainer::Direct,
        "image/webp" => AnimatedContainer::Bridge,
        "image/avif" => AnimatedContainer::Probe,
        _ => AnimatedContainer::No,
    }
}

/// Renders the last portion of a captured stderr for error messages, keeping
/// diagnostics without dumping pages of encoder output into the log.
///
/// Lives here rather than with the scan job that first needed it: every caller
/// is reading the stderr of a tool this module resolves and spawns, and two of
/// them are inside `media_tools` itself.
pub(crate) fn stderr_tail(stderr: &[u8]) -> String {
    const MAX_LEN: usize = 500;
    let text = String::from_utf8_lossy(stderr);
    let trimmed = text.trim();
    match trimmed.char_indices().nth_back(MAX_LEN - 1) {
        Some((idx, _)) => format!("...{}", &trimmed[idx..]),
        None => trimmed.to_string(),
    }
}

/// The argument vector with every `-i` operand rewritten through ffmpeg's
/// `cache:` protocol, which interposes a lazily-populated temp-file cache
/// between the demuxer and the real file — rebuilding the whole io stack
/// underneath the same demuxer.
///
/// This exists for one empirically-mapped bug. On Windows SMB mounts, the
/// gyan.dev ffmpeg builds (7.1 and 8.0.1; static_ffmpeg ships gyan) fail to
/// open faststart mp4s — "moov atom not found" after exactly one 32 KiB read
/// with zero seeks, on files whose moov is at the *front* and whose bytes
/// read back bit-exact through the same binary's rawvideo demuxer — whenever
/// the command line also carries one of two unrelated-looking triggers: a
/// `-progress pipe:N` destination, or ANY input-side time option (`-ss`,
/// `-t`, `-itsoffset` — even the no-op `-itsoffset 0`). Local copies of the
/// same bytes are immune, moov-at-end files are immune, output-side time
/// options are immune, and fftools sets the input open up identically either
/// way, so the upstream mechanism is unknown.
///
/// Where a trigger is incidental it is simply avoided (the transcoder writes
/// `-progress` to a file). Where it is load-bearing — the trim fast seek, the
/// outro decode clamp — the trigger stays and this is the escape hatch. The
/// cost (temp-file writes of whatever ranges are read) is paid only on a
/// retry, never on a healthy path.
pub(crate) fn cache_wrapped_args<S: AsRef<OsStr>>(args: &[S]) -> Vec<OsString> {
    let mut wrapped: Vec<OsString> = Vec::with_capacity(args.len());
    let mut prefix_next = false;
    let mut format_next = false;
    let mut concat_demuxer = false;
    for arg in args {
        let arg = arg.as_ref();
        if prefix_next {
            // A concat script is never wrapped. The demuxer resolves its
            // relative entries against the script's own URL, so a `cache:`
            // prefix makes it ask for `cache:frame-00001.png` — which opens
            // nothing (verified on 7.1 and 8.0.1 both) — and the one thing
            // that hands this function a concat input, the animated-WebP
            // bridge, writes its script and frames to local temp where the
            // SMB bug cannot reach anyway.
            if concat_demuxer {
                wrapped.push(arg.to_os_string());
            } else {
                let mut prefixed = OsString::from("cache:");
                prefixed.push(arg);
                wrapped.push(prefixed);
            }
            prefix_next = false;
            concat_demuxer = false;
            format_next = false;
            continue;
        }
        wrapped.push(arg.to_os_string());
        if format_next && arg == "concat" {
            concat_demuxer = true;
        }
        format_next = arg == "-f";
        prefix_next = arg == "-i";
    }
    wrapped
}

/// Whether a `cache:` retry could possibly help: every `-i` operand has to
/// name a file that is really there. The bug is specific to file io, so an
/// input that is a filter graph (`-f lavfi -i testsrc=...`) or a url is out
/// of scope, and an input that does not exist is already answered.
///
/// This is a litter control as much as a shortcut. ffmpeg's `cache:`
/// protocol creates its backing temp file *before* it finds out the inner
/// url will not open, and on Windows it cannot unlink a file it still holds
/// open — so retrying a missing input leaves an empty `ffcache*` file in the
/// process's working directory, which for the gateway is the install
/// directory. Not retrying what cannot be helped avoids that entirely.
pub(crate) fn ffmpeg_inputs_all_exist<S: AsRef<OsStr>>(args: &[S]) -> bool {
    let mut inputs = 0usize;
    let mut is_input = false;
    for arg in args {
        let arg = arg.as_ref();
        if is_input {
            inputs += 1;
            if !Path::new(arg).is_file() {
                return false;
            }
        }
        is_input = arg == "-i";
    }
    inputs > 0
}

/// The arguments with `-vsync` for `-fps_mode`, when ffmpeg says it does not
/// know the latter. ffmpeg 5.1 introduced `-fps_mode` and 9 removed `-vsync`;
/// a system ffmpeg can be older than 5.1 (Ubuntu 22.04 has 4.4).
fn args_for_old_ffmpeg(args: &[OsString], stderr: &[u8]) -> Option<Vec<OsString>> {
    String::from_utf8_lossy(stderr)
        .contains("Unrecognized option 'fps_mode'")
        .then(|| {
            args.iter()
                .map(|arg| {
                    if arg == "-fps_mode" {
                        "-vsync".into()
                    } else {
                        arg.clone()
                    }
                })
                .collect()
        })
}

/// Runs ffmpeg to completion with its output captured, retrying once with
/// [`cache_wrapped_args`] if the first attempt could not open an input that
/// [`ffmpeg_inputs_all_exist`] says is really there.
///
/// `configure` applies whatever stdio and spawn policy the call site needs,
/// and is applied to both attempts so the retry is the same command by every
/// measure except the io path to its inputs. A file that exists but is
/// genuinely unreadable fails the retry too and keeps its verdict; that
/// doomed second spawn costs milliseconds.
pub(crate) fn ffmpeg_output_with_input_retry(
    args: &[OsString],
    configure: impl Fn(&mut std::process::Command),
) -> std::io::Result<std::process::Output> {
    let run = |args: &[OsString]| {
        let mut command = std::process::Command::new(ffmpeg());
        command.args(args);
        configure(&mut command);
        command.output()
    };
    let mut first = run(args)?;
    let old_args = args_for_old_ffmpeg(args, &first.stderr);
    if let Some(args) = &old_args {
        first = run(args)?;
    }
    let args = old_args.as_deref().unwrap_or(args);
    if first.status.success()
        || !String::from_utf8_lossy(&first.stderr).contains(FFMPEG_INPUT_OPEN_FAILURE)
        || !ffmpeg_inputs_all_exist(args)
    {
        return Ok(first);
    }
    tracing::warn!("ffmpeg could not open an input; retrying through the cache: protocol");
    run(&cache_wrapped_args(args))
}

/// Python snippet printing the ffmpeg and ffprobe paths on two lines,
/// downloading the binaries first if needed. Shared with the setup
/// prefetch so both always agree on the API used.
pub(crate) const STATIC_FFMPEG_PROBE: &str = "from static_ffmpeg import run\n\
paths = run.get_or_fetch_platform_executables_else_raise()\n\
print(paths[0])\n\
print(paths[1])\n";

/// The ffmpeg executable to spawn. Cached after the first call.
pub(crate) fn ffmpeg() -> &'static OsStr {
    resolved().0.as_os_str()
}

/// The ffprobe executable to spawn. Cached after the first call.
pub(crate) fn ffprobe() -> &'static OsStr {
    resolved().1.as_os_str()
}

/// Classifies a failure to *start* ffmpeg/ffprobe, which is never a verdict
/// on the media (docs/failed-media-retry-design.md: "Spawn errors are
/// `blocked`, never `input`"). Only `NotFound` means the toolchain is
/// missing; a permission or resource failure is this machine's problem and
/// stays transient, so the item is retried untouched.
///
/// The blocker is derived from `tool` rather than assumed: a `blocked` row
/// names the dependency the auto-heal will probe, so a third tool routed
/// through here and silently recorded as `ffmpeg` would be healed by an
/// ffmpeg that has nothing to do with it. An unknown tool falls back to
/// transient, which costs a re-attempt and never a wrong verdict.
pub(crate) fn spawn_error(tool: &str, err: &std::io::Error) -> crate::api_error::ApiError {
    if err.kind() == std::io::ErrorKind::NotFound {
        match tool {
            "ffmpeg" | "ffprobe" => {
                return crate::api_error::ApiError::blocked(
                    crate::api_error::Blocker::Ffmpeg,
                    format!("{tool} is not installed: {err}"),
                );
            }
            other => {
                debug_assert!(false, "spawn_error has no blocker for {other}");
                tracing::warn!(
                    tool = other,
                    "spawn failure for a tool with no known blocker"
                );
            }
        }
    }
    crate::api_error::ApiError::internal(format!("{tool} failed to start: {err}"))
}

/// Check the pair used by the current process before running a media test.
#[cfg(test)]
pub(crate) fn ffmpeg_available() -> bool {
    runs(resolved())
}

/// Check both tools for blocked-item recovery. The resolver can return a
/// bare name, so start each tool to check PATH lookup. When either fails,
/// try resolving from scratch in case the venv now has static-ffmpeg.
/// Both tools share the same blocker. Checking only one would repeatedly
/// clear and re-record failures of the other on every scan.
/// Runs off the async runtime, once per job or scan with blocked items.
pub(crate) fn ffmpeg_heal_probe() -> bool {
    reprobe(&RESOLVED, resolve_from_config, runs)
}

fn runs(pair: &(PathBuf, PathBuf)) -> bool {
    can_run(pair.0.as_os_str()) && can_run(pair.1.as_os_str())
}

fn can_run(exe: &OsStr) -> bool {
    std::process::Command::new(exe)
        .arg("-version")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

/// A resolved pair, and whether a tool fell back to its bare name because the
/// venv probe found nothing.
#[derive(Clone, Copy)]
struct Resolution {
    pair: &'static (PathBuf, PathBuf),
    fallback: bool,
}

impl Resolution {
    /// Pairs are leaked because callers hold the `&'static OsStr` they were
    /// handed; [`reprobe`] stores at most one more.
    fn store(((ffmpeg, ffprobe), fallback): ((PathBuf, PathBuf), bool)) -> Self {
        tracing::info!(
            ffmpeg = %ffmpeg.display(),
            ffprobe = %ffprobe.display(),
            "media tools resolved"
        );
        Self {
            pair: Box::leak(Box::new((ffmpeg, ffprobe))),
            fallback,
        }
    }
}

/// Set on first use; replaced only by [`reprobe`], when a fallback gives way
/// to tools without one.
static RESOLVED: RwLock<Option<Resolution>> = RwLock::new(None);

fn resolved() -> &'static (PathBuf, PathBuf) {
    if let Some(resolution) = *RESOLVED.read().unwrap_or_else(PoisonError::into_inner) {
        return resolution.pair;
    }
    let mut slot = RESOLVED.write().unwrap_or_else(PoisonError::into_inner);
    slot.get_or_insert_with(|| Resolution::store(resolve_from_config()))
        .pair
}

fn resolve_from_config() -> ((PathBuf, PathBuf), bool) {
    let runtime = crate::config::runtime();
    resolve(
        runtime.ffmpeg.as_deref(),
        runtime.ffprobe.as_deref(),
        &runtime.venv_python,
    )
}

/// Whether the cached tools run, resolving a fallback that does not run
/// again. Only a result without a fallback replaces the cache, so once the
/// venv's tools are found they are never probed for again.
fn reprobe(
    slot: &RwLock<Option<Resolution>>,
    resolve: impl FnOnce() -> ((PathBuf, PathBuf), bool),
    runs: impl Fn(&(PathBuf, PathBuf)) -> bool,
) -> bool {
    let cached = *slot.read().unwrap_or_else(PoisonError::into_inner);
    let Some(cached) = cached else {
        let mut slot = slot.write().unwrap_or_else(PoisonError::into_inner);
        return runs(
            slot.get_or_insert_with(|| Resolution::store(resolve()))
                .pair,
        );
    };
    if runs(cached.pair) {
        return true;
    }
    if !cached.fallback {
        return false;
    }
    let (pair, fallback) = resolve();
    if fallback {
        tracing::debug!("ffmpeg/ffprobe still unresolved; the heal waits");
        return false;
    }
    let fresh = Resolution::store((pair, fallback));
    *slot.write().unwrap_or_else(PoisonError::into_inner) = Some(fresh);
    runs(fresh.pair)
}

/// The pair, and whether a tool without an override fell back to its bare
/// name because the venv probe found nothing.
fn resolve(
    ffmpeg_override: Option<&Path>,
    ffprobe_override: Option<&Path>,
    venv_python: &Path,
) -> ((PathBuf, PathBuf), bool) {
    // Only probe the venv when a tool is not explicitly overridden.
    let needs_venv = ffmpeg_override.is_none() || ffprobe_override.is_none();
    let venv_pair = if needs_venv {
        venv_static_ffmpeg(venv_python)
    } else {
        None
    };
    let fallback = needs_venv && venv_pair.is_none();
    let ffmpeg = ffmpeg_override
        .map(Path::to_path_buf)
        .or_else(|| venv_pair.as_ref().map(|pair| pair.0.clone()))
        .unwrap_or_else(|| PathBuf::from("ffmpeg"));
    let ffprobe = ffprobe_override
        .map(Path::to_path_buf)
        .or_else(|| venv_pair.as_ref().map(|pair| pair.1.clone()))
        .unwrap_or_else(|| PathBuf::from("ffprobe"));
    ((ffmpeg, ffprobe), fallback)
}

/// Ask the venv's static-ffmpeg package for its executables. Any failure
/// (no venv, package not installed, download error) falls back to PATH;
/// the debug log says why.
fn venv_static_ffmpeg(python: &Path) -> Option<(PathBuf, PathBuf)> {
    if !python.is_file() {
        tracing::debug!(
            python = %python.display(),
            "no venv interpreter; using ffmpeg/ffprobe from PATH"
        );
        return None;
    }
    let output = match std::process::Command::new(python)
        .args(["-c", STATIC_FFMPEG_PROBE])
        .output()
    {
        Ok(output) => output,
        Err(err) => {
            tracing::debug!(
                error = %err,
                python = %python.display(),
                "static-ffmpeg probe did not run; using ffmpeg/ffprobe from PATH"
            );
            return None;
        }
    };
    if !output.status.success() {
        tracing::debug!(
            stderr = %stderr_tail(&output.stderr),
            "static-ffmpeg probe failed (package missing from the venv?); \
             using ffmpeg/ffprobe from PATH"
        );
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut lines = stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty());
    let ffmpeg = PathBuf::from(lines.next()?);
    let ffprobe = PathBuf::from(lines.next()?);
    if !ffmpeg.is_file() || !ffprobe.is_file() {
        tracing::debug!(
            ffmpeg = %ffmpeg.display(),
            ffprobe = %ffprobe.display(),
            "static-ffmpeg reported paths that do not exist; \
             using ffmpeg/ffprobe from PATH"
        );
        return None;
    }
    if !crate::host_paths::can_spawn(&ffmpeg, &["-version"])
        || !crate::host_paths::can_spawn(&ffprobe, &["-version"])
    {
        tracing::debug!(
            ffmpeg = %ffmpeg.display(),
            ffprobe = %ffprobe.display(),
            "static-ffmpeg not runnable; using ffmpeg/ffprobe from PATH"
        );
        return None;
    }
    Some((ffmpeg, ffprobe))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The message is what ffmpeg 4.4.2 prints.
    #[test]
    fn an_ffmpeg_without_fps_mode_gets_vsync() {
        let args = ["-i", "a.mp4", "-fps_mode", "vfr", "f_%04d.png"].map(OsString::from);
        let old = b"Unrecognized option 'fps_mode'.\nError splitting the argument list: Option not found\n";
        let expected = ["-i", "a.mp4", "-vsync", "vfr", "f_%04d.png"].map(OsString::from);
        assert_eq!(args_for_old_ffmpeg(&args, old), Some(expected.to_vec()));
        assert_eq!(args_for_old_ffmpeg(&args, b"Error opening input"), None);
    }

    #[test]
    fn bare_names_are_the_fallback_without_venv_or_overrides() {
        let missing = Path::new("does-not-exist/python");
        let ((ffmpeg, ffprobe), fallback) = resolve(None, None, missing);
        assert_eq!(ffmpeg, PathBuf::from("ffmpeg"));
        assert_eq!(ffprobe, PathBuf::from("ffprobe"));
        assert!(fallback);
        // With both tools overridden there is nothing to fall back from.
        let (_, fallback) = resolve(Some(Path::new("/a")), Some(Path::new("/b")), missing);
        assert!(!fallback);
    }

    fn pair(tool: &str, fallback: bool) -> ((PathBuf, PathBuf), bool) {
        ((PathBuf::from(tool), PathBuf::from(tool)), fallback)
    }

    fn resolution(tool: &str, fallback: bool) -> Resolution {
        Resolution::store(pair(tool, fallback))
    }

    /// Only the venv's tools run in these tests.
    fn venv_runs(pair: &(PathBuf, PathBuf)) -> bool {
        pair.0.starts_with("/venv")
    }

    /// WP4-7b: a fallback cached at first use, before static-ffmpeg could be
    /// fetched, is replaced once the venv has it, so blocked items heal
    /// without a restart. Caching the first answer kept the heal failing.
    #[test]
    fn the_heal_probe_resolves_a_fallback_that_does_not_run_again() {
        let slot = RwLock::new(Some(resolution("ffmpeg", true)));
        assert!(!reprobe(&slot, || pair("ffmpeg", true), venv_runs));
        assert!(
            slot.read().unwrap().unwrap().fallback,
            "a miss keeps the cache"
        );

        assert!(reprobe(&slot, || pair("/venv/ffmpeg", false), venv_runs));
        let cached = slot.read().unwrap().unwrap();
        assert_eq!(cached.pair.0, PathBuf::from("/venv/ffmpeg"));
        assert!(!cached.fallback);
    }

    #[test]
    fn the_heal_probe_resolves_nothing_that_runs_or_did_not_fall_back() {
        let never = || -> ((PathBuf, PathBuf), bool) { panic!("resolved again") };
        // Tools that run, the fallback included, are kept.
        let slot = RwLock::new(Some(resolution("/venv/ffmpeg", true)));
        assert!(reprobe(&slot, never, venv_runs));
        // A configured or venv path that stopped running is not a fallback.
        let slot = RwLock::new(Some(resolution("/opt/ffmpeg", false)));
        assert!(!reprobe(&slot, never, venv_runs));
        // An empty cache resolves once, as a first use does.
        let slot = RwLock::new(None);
        assert!(reprobe(&slot, || pair("/venv/ffmpeg", false), venv_runs));
    }

    #[test]
    fn explicit_overrides_win_per_tool() {
        let missing = Path::new("does-not-exist/python");
        let ((ffmpeg, ffprobe), _) = resolve(Some(Path::new("C:/tools/ffmpeg.exe")), None, missing);
        assert_eq!(ffmpeg, PathBuf::from("C:/tools/ffmpeg.exe"));
        assert_eq!(ffprobe, PathBuf::from("ffprobe"));

        let ((ffmpeg, ffprobe), _) = resolve(None, Some(Path::new("/opt/ffprobe")), missing);
        assert_eq!(ffmpeg, PathBuf::from("ffmpeg"));
        assert_eq!(ffprobe, PathBuf::from("/opt/ffprobe"));
    }

    /// The `cache:` rewrite touches exactly the operand after each `-i` —
    /// every input of a multi-input vector, and nothing else. An output path
    /// (which follows no `-i`) must never be wrapped: `cache:` is a
    /// read-only protocol, so wrapping one would fail the mux outright.
    #[test]
    fn cache_wrap_prefixes_every_input_and_nothing_else() {
        let args: Vec<OsString> = [
            "-nostdin",
            "-ss",
            "1.00",
            "-i",
            r"Z:\a.mp4",
            "-i",
            "b.mp4",
            "-map",
            "0:v:0",
            "-y",
            "out.tmp",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        let wrapped: Vec<String> = cache_wrapped_args(&args)
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            wrapped,
            [
                "-nostdin",
                "-ss",
                "1.00",
                "-i",
                r"cache:Z:\a.mp4",
                "-i",
                "cache:b.mp4",
                "-map",
                "0:v:0",
                "-y",
                "out.tmp",
            ]
        );

        // A vector with no inputs at all is returned unchanged.
        let args: Vec<OsString> = ["-version"].into_iter().map(OsString::from).collect();
        assert_eq!(cache_wrapped_args(&args), args);

        // A `-f concat` input — the animated-WebP bridge's script — stays
        // bare: the concat demuxer resolves its relative entries against the
        // script's URL, and a `cache:` prefix would make it open
        // `cache:frame-00001.png`, which is nothing. The wrap resumes for
        // inputs after it.
        let args: Vec<OsString> = [
            "-f",
            "concat",
            "-ss",
            "0.00",
            "-to",
            "1.00",
            "-i",
            r"C:\tmp\frames.ffconcat",
            "-ss",
            "1.00",
            "-i",
            r"Z:\b.mp4",
            "-y",
            "out.tmp",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        let wrapped: Vec<String> = cache_wrapped_args(&args)
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            wrapped,
            [
                "-f",
                "concat",
                "-ss",
                "0.00",
                "-to",
                "1.00",
                "-i",
                r"C:\tmp\frames.ffconcat",
                "-ss",
                "1.00",
                "-i",
                r"cache:Z:\b.mp4",
                "-y",
                "out.tmp",
            ]
        );
    }

    /// The retry gate matches what ffmpeg actually prints when an input
    /// cannot be opened — both the SMB "moov atom not found" shape and an
    /// ordinary missing file — and nothing that failed later in the run.
    #[test]
    fn the_retry_gate_matches_open_failures_only() {
        for opened in [
            "[in#0 @ 0x1] Error opening input: Invalid data found when processing input",
            "Error opening input files: Invalid data found when processing input",
        ] {
            assert!(opened.contains(FFMPEG_INPUT_OPEN_FAILURE), "{opened}");
        }
        for other in [
            "[vost#0:0 @ 0x1] Unknown encoder 'libsvtav1'",
            "Error opening output file out.mp4.",
            "Conversion failed!",
        ] {
            assert!(!other.contains(FFMPEG_INPUT_OPEN_FAILURE), "{other}");
        }
    }

    /// The retry only fires for inputs that are really files. A missing one
    /// is already answered, and retrying it would leave an empty `ffcache*`
    /// file in the working directory for nothing.
    #[test]
    fn only_real_files_are_worth_a_cache_retry() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("here.mp4");
        std::fs::write(&real, b"not really a video").unwrap();
        let missing = dir.path().join("gone.mp4");

        let args = |input: &Path| -> Vec<OsString> {
            vec![
                OsString::from("-ss"),
                OsString::from("1.00"),
                OsString::from("-i"),
                input.into(),
                OsString::from("out.mp4"),
            ]
        };
        assert!(ffmpeg_inputs_all_exist(&args(&real)));
        assert!(!ffmpeg_inputs_all_exist(&args(&missing)));

        // Every input must exist, not just one of them.
        let mut both = args(&real);
        both.insert(4, OsString::from("-i"));
        both.insert(5, missing.clone().into());
        assert!(!ffmpeg_inputs_all_exist(&both));

        // A directory is not an input, and a generated source is not a file
        // at all — neither is in scope for a file-io bug.
        let dir_arg: Vec<OsString> = vec![OsString::from("-i"), dir.path().into()];
        assert!(!ffmpeg_inputs_all_exist(&dir_arg));
        let lavfi: Vec<OsString> = ["-f", "lavfi", "-i", "testsrc=size=8x8:rate=1"]
            .into_iter()
            .map(OsString::from)
            .collect();
        assert!(!ffmpeg_inputs_all_exist(&lavfi));

        // And a vector with no inputs never qualifies.
        let none: Vec<OsString> = vec![OsString::from("-version")];
        assert!(!ffmpeg_inputs_all_exist(&none));
    }
}
