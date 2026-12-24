//! One ffmpeg invocation: the argument vector an artifact's identity implies,
//! and the blocking child that produces its bytes
//! (docs/video-transcoding-implementation.md §1 run.rs).
//!
//! The argument builder reads **only** [`TranscodeParams`] plus the two paths.
//! That is the cache contract made mechanical: the key hashes the params, so
//! any input to the command line that is not in the params would let one key
//! mean two different files.
//!
//! Child hygiene follows `outro.rs`: stderr drained byte-wise on its own
//! thread (a full pipe stalls the encode mid-frame, and ffmpeg copies raw
//! container metadata into its log, so a `lines()` loop would stop at the
//! first non-UTF-8 byte), kill-and-reap on drop, and — unlike the outro
//! probe, whose children last milliseconds — `process_tree` console
//! detachment plus die-with-parent, because an encode can outlive a gateway
//! crash by minutes. The one addition is a watchdog thread: an encode lasts
//! long enough for a client to change its mind, and long enough for a decoder
//! to stop producing anything at all — the watchdog is what turns either into
//! a kill the poll loop then observes as an exit.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::TranscodeParams;
use super::compose::{ComposeParams, ComposeSource, FilterPlan, StreamInfo};
use super::presets::{Channel, Container, QualityMode, ResolvedPreset};
use crate::media_tools::{cache_wrapped_args, ffmpeg_inputs_all_exist};
use crate::process_tree::{
    JobGuard, detach_from_console, die_with_parent, kill_process_group_pid, spawn_supervised,
};

/// The two software-x264 invocations, named as encoder *identities* rather
/// than encoder names: the x264 `-preset` changes the output bytes, so it is
/// part of what the cache key must cover (see [`TranscodeParams::encoder`]).
/// The identity of a stream copy. ffmpeg's own `-c:v copy` spelling, and a
/// host-independent one: a copy resolves to the same string on every machine,
/// so a `preview-trim` artifact keeps one cache key across a hardware flip
/// that re-keys every real encode.
pub(crate) const ENCODER_COPY: &str = "copy";
pub(crate) const ENCODER_X264_QUALITY: &str = "libx264-medium";
pub(crate) const ENCODER_X264_FAST: &str = "libx264-veryfast";

/// stderr lines kept for the failure message.
const STDERR_TAIL_LINES: usize = 20;

/// nvenc's `-cq` is coarser than x264's CRF at the same number; the design's
/// tuning table compensates by asking for `crf + 3`.
const NVENC_CQ_OFFSET: i64 = 3;

/// Worst (highest) value on the h264 CRF scale, for encoders whose own knob
/// runs on a different one.
const H264_CRF_MAX: i64 = 51;

/// How often the watchdog re-reads the cancel flag and the activity clock.
/// Cancelling is a human action, so a fifth of a second is invisible to the
/// client; the thread exists at all because only a kill can stop a child that
/// has stopped producing output.
const CANCEL_POLL: Duration = Duration::from_millis(200);

/// How long ffmpeg may write **nothing at all** to its progress file before
/// the watchdog kills it.
///
/// Cancellation used to be the only escape from a decoder that never
/// terminates — the `-loop 1` animated-image hang class, where the demuxer
/// produces an endless stream nothing downstream ever bounds. A job like that
/// held its pool slot until a human noticed, or forever. `-progress` prints a
/// block roughly twice a second for the whole of a healthy encode, so two
/// minutes of silence is orders of magnitude past any legitimate pause
/// (container probing, a slow first read off a network mount) while still being
/// a bound.
const STALL_DEADLINE: Duration = Duration::from_secs(120);

/// How often the progress file is polled for new bytes. Half of ffmpeg's own
/// update cadence, so no update waits long, and cheap: each poll is one open
/// and a read past the last seen offset.
const PROGRESS_POLL: Duration = Duration::from_millis(250);

/// Everything one encode needs. `params` is the artifact's identity, and the
/// only thing besides the paths that reaches the command line.
#[derive(Debug, Clone)]
pub(crate) struct EncodeJobSpec {
    pub(crate) input: PathBuf,
    /// The cache's temporary; [`super::cache::TranscodeCache::commit`] renames
    /// it into place afterwards.
    pub(crate) output: PathBuf,
    pub(crate) params: TranscodeParams,
    /// Source duration, for turning `out_time` into a fraction. `None` only
    /// costs the progress percentage — never the encode.
    pub(crate) source_duration_s: Option<f64>,
}

/// One input of a composition job, as the API layer resolved it.
#[derive(Debug, Clone)]
pub(crate) struct ComposeInput {
    pub(crate) path: PathBuf,
    /// Pre-synthesized stream info for an input that must not be probed: a
    /// materialized thumbnail, whose geometry the index database already
    /// records (docs/compose-still-video-parity-design.md §2). `None` is an
    /// ordinary file, probed in [`run_compose`] like it always was.
    pub(crate) info: Option<StreamInfo>,
}

impl ComposeInput {
    /// An ordinary file input — every item before thumbnail sources existed.
    pub(crate) fn file(path: PathBuf) -> Self {
        Self { path, info: None }
    }
}

/// The composition equivalent: N inputs and one filtergraph instead of one
/// input and a preset's filters.
///
/// The graph itself is *not* carried here. It depends on each source's real
/// stream geometry, which costs an ffprobe per input to learn — a price this
/// keeps off the request path (and off every cache hit) by paying it once, in
/// [`run_compose`], after the job has actually been dispatched.
#[derive(Debug, Clone)]
pub(crate) struct ComposeJobSpec {
    /// Source inputs, parallel to `params.doc.items`.
    pub(crate) sources: Vec<ComposeInput>,
    pub(crate) output: PathBuf,
    pub(crate) params: ComposeParams,
    /// Owns the per-job directory the API layer materialized thumbnail blobs
    /// into. Held (never read) so the files survive until the run — including
    /// its `cache:` retry — has finished, the same contract the webp bridge's
    /// TempDir carries; the `Arc` is only because job specs are cloned, and
    /// the last clone's drop is what deletes the directory.
    pub(crate) _scratch: Option<Arc<tempfile::TempDir>>,
}

/// One dispatched job, of either kind. The pool treats the two identically —
/// same queue, same cancellation, same progress channel — so the distinction
/// lives here rather than in the actor.
#[derive(Debug, Clone)]
pub(crate) enum EncodeTask {
    Single(Box<EncodeJobSpec>),
    Compose(Box<ComposeJobSpec>),
}

/// What an *injected* runner can see of a task without knowing its kind. The
/// real runner matches on the enum instead, so these exist only for the pool's
/// actor tests.
#[cfg(test)]
impl EncodeTask {
    pub(crate) fn output(&self) -> &std::path::Path {
        match self {
            EncodeTask::Single(spec) => &spec.output,
            EncodeTask::Compose(spec) => &spec.output,
        }
    }

    pub(crate) fn cache_key(&self) -> String {
        match self {
            EncodeTask::Single(spec) => spec.params.cache_key(),
            EncodeTask::Compose(spec) => spec.params.cache_key(),
        }
    }
}

/// Why an encode produced no artifact. The variants map to different
/// consequences, which is the whole reason they are distinguished: `Spawn` is
/// this machine's missing toolchain (a `Blocker`, never a verdict on the
/// file), `Failed` is ffmpeg's verdict on the input and is negative-cacheable,
/// and `Cancelled` is the client's own doing and is recorded nowhere.
#[derive(Debug)]
pub(crate) enum EncodeError {
    Spawn(std::io::Error),
    Failed(String),
    Cancelled,
}

impl std::fmt::Display for EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EncodeError::Spawn(err) => write!(f, "ffmpeg failed to start: {err}"),
            EncodeError::Failed(detail) => write!(f, "{detail}"),
            EncodeError::Cancelled => write!(f, "cancelled"),
        }
    }
}

impl std::error::Error for EncodeError {}

/// The concrete encoder a preset resolves to on this host, as an identity
/// string (see [`TranscodeParams::encoder`]).
///
/// `hw` is the validated hardware H.264 encoder, if any. It may only ever
/// serve an **h264** preset: the probe validates an h264 encoder, so handing
/// it to a VP9 or WebP profile would produce h264 bytes in a webm/webp
/// container. For those the channel is expressive of nothing this function can
/// act on, so they get their software encoder either way.
///
/// `av1` is [`hw::av1_software_encoder`](super::hw::av1_software_encoder)'s
/// answer: the `av1` codec family is
/// the one whose preferred encoder (SVT-AV1) is genuinely missing from common
/// builds, so it resolves to whatever the toolchain has. With no answer the
/// preferred name stands, and a build with no AV1 encoder at all fails the
/// encode with ffmpeg's own "Unknown encoder" rather than something invented
/// here.
pub(crate) fn resolve_encoder(
    preset: &ResolvedPreset,
    hw: Option<&str>,
    av1: Option<&str>,
) -> String {
    // Before anything else, and before either probe: a copy has no encoder to
    // pick, and asking the hardware probe would spawn ffmpeg twice to answer a
    // question the preset already settled.
    if preset.is_stream_copy() {
        return ENCODER_COPY.to_string();
    }
    if is_h264(&preset.vcodec) {
        return match preset.channel {
            Channel::Quality => ENCODER_X264_QUALITY.to_string(),
            Channel::Fast => hw
                .map(str::to_string)
                .unwrap_or_else(|| ENCODER_X264_FAST.to_string()),
        };
    }
    match preset.vcodec.to_ascii_lowercase().as_str() {
        "vp9" => "libvpx-vp9".to_string(),
        "vp8" => "libvpx".to_string(),
        "hevc" | "h265" => "libx265".to_string(),
        "av1" => av1.unwrap_or("libsvtav1").to_string(),
        // A profile naming an encoder outright (`libwebp_anim`, `libsvtav1`,
        // ...) is taken at its word: the encoder table below is a convenience
        // for codec *families*, not a whitelist.
        _ => preset.vcodec.clone(),
    }
}

/// The frame [`build_args`] hands the encoder for a source whose display
/// dimensions are `source`: `max_height` caps the height and `scale=-2` keeps
/// the aspect with an even width. `None` when the source's are unknown.
pub(crate) fn output_frame(
    preset: &ResolvedPreset,
    source: Option<(i64, i64)>,
) -> Option<(i64, i64)> {
    let (width, height) = source.filter(|(width, height)| *width > 0 && *height > 0)?;
    Some(match preset.max_height {
        Some(max_height) if height > max_height => {
            (((width * max_height) / height) & !1, max_height)
        }
        _ => (width, height),
    })
}

fn is_h264(vcodec: &str) -> bool {
    matches!(
        vcodec.to_ascii_lowercase().as_str(),
        "h264" | "avc" | "libx264"
    )
}

/// Seconds as ffmpeg wants them, from centiseconds. Never a float: printing
/// `0.1 * cs` puts binary rounding error into a cut boundary.
///
/// A negative input cannot arrive today (the API rejects negative bounds and
/// rejects `end <= start`), and is clamped rather than trusted: integer
/// division and remainder would print `-1.-23`, which ffmpeg parses as a seek
/// to somewhere else entirely instead of failing.
pub(super) fn seconds(cs: i64) -> String {
    let cs = cs.max(0);
    format!("{}.{:02}", cs / 100, cs % 100)
}

/// How long the output should be, when that is knowable: the trim window, or
/// what remains of the source after the start bound.
fn expected_output_seconds(spec: &EncodeJobSpec) -> Option<f64> {
    let start = spec.params.start_cs.unwrap_or(0);
    match spec.params.end_cs {
        Some(end) => Some(((end - start).max(0) as f64) / 100.0),
        None => spec
            .source_duration_s
            .map(|duration| (duration - (start as f64) / 100.0).max(0.0)),
    }
}

/// The full argument vector, program excluded.
pub(crate) fn build_args(spec: &EncodeJobSpec) -> Vec<OsString> {
    let preset = &spec.params.preset;
    let mut args: Vec<OsString> = Vec::new();
    macro_rules! push {
        ($($value:expr),+ $(,)?) => {{ $(args.push(OsString::from($value));)+ }};
    }

    push!("-nostdin", "-hide_banner", "-nostats", "-v", "error");

    // Input `-ss` (fast seek) rather than output `-ss`: an encode re-describes
    // every frame anyway, so the fast seek is also exact, and the decoder
    // skips the leading part of the file instead of decoding and discarding
    // it.
    //
    // For a **stream copy** the same options are inexact by nature, and
    // deliberately left that way (docs/video-hover-preview-implementation.md
    // §4): the packets cannot be re-timed, so the cut lands on the source's
    // own packet order. A source whose first keyframe is late starts late,
    // and the slice runs a frame or two past `end_cs` (MEASURED: `-t 7.94`
    // on a 30 fps B-frame source kept 241 frames, 8.03 s — packet
    // reordering, not the rest of the GOP). Both are acceptable for a hover
    // preview and neither is worth a decode to fix; the preview's own
    // element seeks back at the outro cut before those frames show
    // (docs/video-hover-preview-implementation.md §8).
    if let Some(start_cs) = spec.params.start_cs {
        push!("-ss", seconds(start_cs));
    }
    push!("-i");
    args.push(spec.input.clone().into_os_string());
    // Duration, never an absolute `-to`: an input `-ss` resets the output
    // timestamps to zero, so `-to end` would cut at `end - start`.
    if let Some(end_cs) = spec.params.end_cs {
        push!("-t", seconds(end_cs - spec.params.start_cs.unwrap_or(0)));
    }

    push!("-progress");
    args.push(progress_path(&spec.output).into_os_string());
    push!("-map", "0:v:0");
    if preset.acodec.is_some() {
        // Trailing `?`: a video with no audio stream must produce a silent
        // artifact, not an error.
        push!("-map", "0:a:0?");
    }
    push!("-sn", "-dn");

    if let Some(max_height) = preset.max_height {
        // The quotes are ffmpeg's own escaping, not a shell's: without them
        // the comma inside `min()` reads as a filter separator.
        push!("-vf", format!("scale=-2:'min(ih,{max_height})'"));
    }
    if let Some(fps_max) = preset.fps_max {
        push!("-fpsmax", format!("{fps_max}"));
    }

    for arg in video_args(&spec.params.encoder, preset.quality) {
        args.push(arg);
    }
    match &preset.acodec {
        Some(acodec) => push!("-c:a", audio_encoder(acodec)),
        None => push!("-an"),
    }

    if preset.container == Container::Mp4 {
        // Playback must not wait for the moov atom at the end of the file,
        // and a trimmed cut can start at a negative timestamp.
        push!("-movflags", "+faststart", "-avoid_negative_ts", "make_zero");
    }
    if preset.container == Container::Avif {
        // The avif *muxer's* loop count (webp's rides in its encoder branch):
        // 0 loops forever, matching the gif-substitute purpose.
        push!("-loop", "0");
    }

    // Never for a copy: the packets keep whatever pixel format they were
    // encoded in, and naming one asks a filter chain that does not exist to
    // convert them.
    if !preset.is_stream_copy() {
        args.push(OsString::from("-pix_fmt"));
        args.push(OsString::from("yuv420p"));
    }
    args.push(OsString::from("-y"));
    args.push(spec.output.clone().into_os_string());
    args
}

/// The argument vector for a composition: the plan's inputs and graph, then
/// the same encoder settings a single-file job of that preset would get.
///
/// Everything specific to *this* composition is in the plan; everything
/// specific to the preset is shared with [`build_args`], which is what keeps a
/// mosaic and a clip of the same preset from drifting apart in quality.
pub(crate) fn build_compose_args(spec: &ComposeJobSpec, plan: &FilterPlan) -> Vec<OsString> {
    let preset = &spec.params.preset;
    let mut args: Vec<OsString> = Vec::new();
    macro_rules! push {
        ($($value:expr),+ $(,)?) => {{ $(args.push(OsString::from($value));)+ }};
    }

    push!("-nostdin", "-hide_banner", "-nostats", "-v", "error");
    for input in &plan.inputs {
        for arg in &input.args {
            args.push(OsString::from(arg));
        }
        push!("-i");
        args.push(input.path.clone().into_os_string());
    }
    push!("-progress");
    args.push(progress_path(&spec.output).into_os_string());
    push!("-filter_complex", &plan.filter_complex);
    for arg in &plan.output_args {
        args.push(OsString::from(arg));
    }

    for arg in video_args(&spec.params.encoder, preset.quality) {
        args.push(arg);
    }
    // `-an` is already in the plan's output args when the graph produced no
    // audio, so an audio codec here would contradict it.
    if plan.has_audio
        && let Some(acodec) = &preset.acodec
    {
        push!("-c:a", audio_encoder(acodec));
    }
    if preset.container == Container::Mp4 {
        push!("-movflags", "+faststart", "-avoid_negative_ts", "make_zero");
    }
    if preset.container == Container::Avif {
        push!("-loop", "0");
    }
    push!("-y");
    args.push(spec.output.clone().into_os_string());
    args
}

/// Encoder selection and rate control. Every branch must map the preset's
/// quality onto *something* the encoder understands: silently dropping it
/// would make two presets that differ only by CRF produce identical bytes
/// under different cache keys.
/// The encoder a preset's audio codec NAME selects.
///
/// `-c:a <codec>` makes ffmpeg pick the codec's native encoder, and for opus
/// and vorbis the native encoder is experimental — it refuses to run without
/// `-strict -2`, killing the whole job ("Could not open encoder before EOF")
/// on every mainline build. The lib* wrappers are the production encoders, so
/// the codec name is mapped here at the argument layer: preset tables and user
/// profiles keep naming the CODEC (and cache keys hash that name), and a
/// profile that already names an encoder passes through verbatim.
fn audio_encoder(acodec: &str) -> &str {
    match acodec {
        "opus" => "libopus",
        "vorbis" => "libvorbis",
        other => other,
    }
}

fn video_args(encoder: &str, quality: Option<QualityMode>) -> Vec<OsString> {
    // A stream copy is the one vector with no rate control at all: the packets
    // are moved, not re-described, so every knob below would be a lie.
    if encoder == ENCODER_COPY {
        return vec![OsString::from("-c:v"), OsString::from("copy")];
    }
    let mut args: Vec<String> = Vec::new();
    let mut codec = |name: &str| {
        args.push("-c:v".to_string());
        args.push(name.to_string());
    };
    // Unreachable through config (only a copy preset resolves to no quality,
    // and it returned above); a preset that got here without one still names
    // its encoder rather than silently encoding at ffmpeg's default.
    let Some(quality) = quality else {
        codec(encoder);
        return args.into_iter().map(OsString::from).collect();
    };
    match encoder {
        ENCODER_X264_QUALITY => {
            codec("libx264");
            args.extend(["-preset".to_string(), "medium".to_string()]);
            args.extend(crf_or_bitrate(quality, "-crf", 0));
        }
        ENCODER_X264_FAST => {
            codec("libx264");
            args.extend(["-preset".to_string(), "veryfast".to_string()]);
            args.extend(crf_or_bitrate(quality, "-crf", 0));
        }
        "h264_nvenc" => {
            codec("h264_nvenc");
            args.extend(["-preset".to_string(), "p4".to_string()]);
            args.extend(crf_or_bitrate(quality, "-cq", NVENC_CQ_OFFSET));
        }
        "h264_amf" => {
            codec("h264_amf");
            args.extend(["-quality".to_string(), "speed".to_string()]);
            if let QualityMode::Crf(crf) = quality {
                // AMF has no CRF; constant-QP is the closest thing it offers,
                // and without it the encoder falls back to a fixed bitrate
                // that ignores the preset entirely.
                args.extend(["-rc".to_string(), "cqp".to_string()]);
                for key in ["-qp_i", "-qp_p"] {
                    args.push(key.to_string());
                    args.push(crf.to_string());
                }
            } else {
                args.extend(crf_or_bitrate(quality, "-qp_i", 0));
            }
        }
        "h264_qsv" => {
            codec("h264_qsv");
            args.extend(["-preset".to_string(), "veryfast".to_string()]);
            args.extend(crf_or_bitrate(quality, "-global_quality", 0));
        }
        "h264_mf" => {
            codec("h264_mf");
            match quality {
                // MediaFoundation's quality-targeted VBR mode. Its `-quality`
                // is a 0-100 scale on which *higher* is better, the inverse of
                // x264's 0-51 CRF, so the value is mapped linearly (crf 0 →
                // 100, crf 51 → 0). Without this the encoder runs at its own
                // default and two presets differing only by CRF would produce
                // identical bytes under different cache keys.
                QualityMode::Crf(crf) => args.extend([
                    "-rate_control".to_string(),
                    "quality".to_string(),
                    "-quality".to_string(),
                    mf_quality(crf).to_string(),
                ]),
                QualityMode::BitrateKbps(kbps) => {
                    args.extend(["-b:v".to_string(), format!("{kbps}k")])
                }
            }
        }
        "libwebp_anim" => {
            codec("libwebp_anim");
            // libwebp's knob is `-q:v` on a 0-100 quality scale, which
            // `QualityMode::Crf` carries for this container. The method
            // (`-compression_level`) stays at its default of 4: measured on
            // animation-like content, 6 was ~10x slower for <1% size.
            args.extend(crf_or_bitrate(quality, "-q:v", 0));
            args.extend(["-loop".to_string(), "0".to_string()]);
        }
        "libsvtav1" => {
            codec("libsvtav1");
            // Speed preset 6 of 13: measured on animation-like 720p content
            // it is still ~2x faster than the webp-anim encode, so the
            // quality-leaning middle of SVT's range is affordable even on
            // the fast channel.
            args.extend(["-preset".to_string(), "6".to_string()]);
            args.extend(crf_or_bitrate(quality, "-crf", 0));
        }
        "libaom-av1" => {
            codec("libaom-av1");
            // The AV1 fallback for builds without SVT-AV1 (static_ffmpeg's
            // "essentials" win32 build, notably). cpu-used 8 + row-mt is what
            // makes libaom interactive: measured at webp-anim's own encode
            // speed on the very build this branch exists for.
            args.extend([
                "-cpu-used".to_string(),
                "8".to_string(),
                "-row-mt".to_string(),
                "1".to_string(),
            ]);
            match quality {
                // Constant quality needs the explicit zero bitrate, exactly
                // as it does for libaom's libvpx ancestor below.
                QualityMode::Crf(crf) => args.extend([
                    "-crf".to_string(),
                    crf.to_string(),
                    "-b:v".to_string(),
                    "0".to_string(),
                ]),
                QualityMode::BitrateKbps(kbps) => {
                    args.extend(["-b:v".to_string(), format!("{kbps}k")])
                }
            }
        }
        "libvpx-vp9" | "libvpx" => {
            codec(encoder);
            match quality {
                // Constant quality in libvpx needs an explicit zero target
                // bitrate; without it `-crf` is only an upper bound.
                QualityMode::Crf(crf) => args.extend([
                    "-crf".to_string(),
                    crf.to_string(),
                    "-b:v".to_string(),
                    "0".to_string(),
                ]),
                QualityMode::BitrateKbps(kbps) => {
                    args.extend(["-b:v".to_string(), format!("{kbps}k")])
                }
            }
        }
        other => {
            codec(other);
            args.extend(crf_or_bitrate(quality, "-crf", 0));
        }
    }
    args.into_iter().map(OsString::from).collect()
}

/// An h264 CRF (0-51, lower is better) on MediaFoundation's `-quality` scale
/// (0-100, higher is better).
fn mf_quality(crf: i64) -> i64 {
    (H264_CRF_MAX - crf.clamp(0, H264_CRF_MAX)) * 100 / H264_CRF_MAX
}

/// `key <value>` for a CRF-style scale (offset applied and clamped to a
/// non-negative number), or `-b:v <n>k` for a bitrate target.
fn crf_or_bitrate(quality: QualityMode, crf_key: &str, offset: i64) -> Vec<String> {
    match quality {
        QualityMode::Crf(crf) => vec![crf_key.to_string(), (crf + offset).max(0).to_string()],
        QualityMode::BitrateKbps(kbps) => vec!["-b:v".to_string(), format!("{kbps}k")],
    }
}

/// Where one job's `-progress` stream goes: a sibling of its temporary
/// output, which the run deletes on every exit path and the cache's
/// `.tmp-*` age sweep catches after a crash.
///
/// A FILE, never `pipe:1`: `-progress pipe:` is one of the two known
/// triggers of the Windows/SMB input-open bug (see
/// [`cache_wrapped_args`]), and unlike the other trigger — an input-side
/// time option, which the trim seek cannot do without — it costs nothing to
/// avoid outright.
pub(crate) fn progress_path(output: &Path) -> PathBuf {
    let mut name = output.as_os_str().to_os_string();
    name.push(".progress");
    PathBuf::from(name)
}

/// One `-progress` update.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ProgressUpdate {
    pub(crate) out_time_s: f64,
    /// `None` when the output length is unknown; the job is still running.
    pub(crate) fraction: Option<f32>,
}

/// Turns `-progress` key=value lines into fractions.
///
/// ffmpeg prints the output clock three ways per block. `out_time_ms` is the
/// trap: it has carried **microseconds** since the key was introduced (it is
/// a verbatim copy of `out_time_us`), so reading it as milliseconds reports a
/// 1000x overshoot. `out_time_us` is preferred for that reason, and once one
/// has been seen the `_ms` twin is ignored outright.
#[derive(Debug)]
pub(crate) struct ProgressReader {
    duration_s: Option<f64>,
    saw_us_key: bool,
}

impl ProgressReader {
    pub(crate) fn new(duration_s: Option<f64>) -> Self {
        Self {
            duration_s: duration_s.filter(|value| value.is_finite() && *value > 0.0),
            saw_us_key: false,
        }
    }

    /// `Some` when the line moved the output clock.
    pub(crate) fn feed(&mut self, line: &str) -> Option<ProgressUpdate> {
        let (key, value) = line.trim().split_once('=')?;
        let value = value.trim();
        let out_time_s = match key.trim() {
            "out_time_us" => {
                self.saw_us_key = true;
                micros_to_seconds(value)?
            }
            "out_time_ms" if !self.saw_us_key => micros_to_seconds(value)?,
            "out_time" => parse_clock(value)?,
            _ => return None,
        };
        Some(ProgressUpdate {
            out_time_s,
            fraction: self
                .duration_s
                .map(|duration| ((out_time_s / duration) as f32).clamp(0.0, 1.0)),
        })
    }
}

fn micros_to_seconds(value: &str) -> Option<f64> {
    let micros: i64 = value.parse().ok()?;
    (micros >= 0).then(|| micros as f64 / 1_000_000.0)
}

/// `HH:MM:SS.ffffff`, ffmpeg's human-readable form. `N/A` and anything else
/// unparseable is not an update.
fn parse_clock(value: &str) -> Option<f64> {
    let mut parts = value.split(':');
    let hours: f64 = parts.next()?.trim().parse().ok()?;
    let minutes: f64 = parts.next()?.parse().ok()?;
    let seconds: f64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let total = hours * 3600.0 + minutes * 60.0 + seconds;
    (total.is_finite() && total >= 0.0).then_some(total)
}

/// Why the watchdog killed the child, when it did. Two very different
/// consequences: a cancellation is the client's own doing and is recorded
/// nowhere, while a stall is a verdict — ffmpeg was given this input and
/// produced nothing with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KillReason {
    Cancelled,
    Stalled,
}

/// The watchdog's whole decision, as a pure function of what it can see: the
/// cancel flag, and how long it has been since the reader saw a byte.
///
/// Cancellation wins a tie deliberately. A job the client already abandoned
/// must settle as `Cancelled` whatever else is true of it — recording a stall
/// verdict against a file whose encode nobody waited for would let two impatient
/// clicks suppress a rendition that was never given a chance to fail.
fn watchdog_verdict(
    cancelled: bool,
    since_activity: Duration,
    deadline: Duration,
) -> Option<KillReason> {
    if cancelled {
        return Some(KillReason::Cancelled);
    }
    (since_activity > deadline).then_some(KillReason::Stalled)
}

/// The running child, shared with the watchdog. The two threads never contend
/// for it: the reader below hands it over for the whole encode and only
/// touches it again after the watchdog has been joined.
#[derive(Clone)]
struct ChildHandle(Arc<Mutex<Child>>);

impl ChildHandle {
    fn new(child: Child) -> Self {
        Self(Arc::new(Mutex::new(child)))
    }

    fn lock(&self) -> MutexGuard<'_, Child> {
        // A poisoned lock means the other thread panicked mid-kill, which
        // makes reaping the child more necessary, not less.
        self.0.lock().unwrap_or_else(|err| err.into_inner())
    }

    /// The kill ladder, and the only one: the process group first (the spawn
    /// made the child its own group leader, so this reaps ffmpeg's own
    /// descendants), then the child, then the reap. The pid cannot have been
    /// recycled here — an exited child nobody has waited for is a zombie
    /// still holding it.
    fn kill(&self) {
        let mut child = self.lock();
        kill_process_group_pid(Some(child.id()));
        let _ = child.kill();
        let _ = child.wait();
    }

    fn wait(&self) -> std::io::Result<ExitStatus> {
        self.lock().wait()
    }

    /// Whether the child has exited, without blocking. `wait` after a positive
    /// answer still returns the status — std caches it on the `Child`.
    fn has_exited(&self) -> bool {
        matches!(self.lock().try_wait(), Ok(Some(_)))
    }
}

/// The spawned encode, so a panic or an early return cannot leave an ffmpeg
/// running against a temporary file nobody will ever claim.
struct EncodeChild {
    child: ChildHandle,
    stderr: Option<JoinHandle<String>>,
}

impl EncodeChild {
    fn stderr_tail(&mut self) -> String {
        self.stderr
            .take()
            .and_then(|handle| handle.join().ok())
            .unwrap_or_default()
    }
}

impl Drop for EncodeChild {
    fn drop(&mut self) {
        // Deliberately *not* the kill ladder: by the time this runs the child
        // may already have been reaped, and a process-group kill on a pid the
        // OS has since handed out would hit an unrelated tree. Both calls
        // below are no-ops once std has seen the child exit.
        let mut child = self.child.lock();
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// Runs one single-file encode to completion, blocking the calling thread.
pub(crate) fn run_encode(
    spec: &EncodeJobSpec,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(Option<f32>),
) -> Result<(), EncodeError> {
    run_ffmpeg(
        &build_args(spec),
        &progress_path(&spec.output),
        expected_output_seconds(spec),
        cancel,
        on_progress,
    )
}

/// One composition, end to end: bridge what ffmpeg cannot decode, probe the
/// rest, build the graph from what they all turned out to be, and run it.
///
/// The probe is where a source rectangle is clamped to the stream it crops and
/// where an item marked audible loses its audio if the file has none — both of
/// which would otherwise fail the whole graph rather than one item. It runs
/// here, on the job's own thread, so a cache hit never pays for it.
///
/// The bridge (docs/animated-webp-bridge-design.md) runs here for the same
/// reason: an animated WebP — which no mainline ffmpeg decodes, so it would
/// fail the whole graph with zero frames — is decoded in Rust and substituted
/// as an ffconcat script of PNG frames, with its `StreamInfo` synthesized
/// from the decode instead of probed.
pub(crate) fn run_compose(
    spec: &ComposeJobSpec,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(Option<f32>),
) -> Result<(), EncodeError> {
    if cancel.load(Ordering::Relaxed) {
        return Err(EncodeError::Cancelled);
    }
    // Every bridge's TempDir, held across the ffmpeg run below: the frames
    // and scripts must survive until the run — INCLUDING its `cache:` retry —
    // has finished, and dropping this vector afterwards is what deletes them.
    // (The materialized-thumbnail directory needs no equivalent here: the
    // spec itself owns it, and the spec outlives this whole function.)
    let mut bridges: Vec<super::webp_bridge::BridgedInput> = Vec::new();
    let sources = resolve_compose_sources(spec, cancel, &mut bridges);
    let plan = super::compose::build_filtergraph(&spec.params, &sources);
    let outcome = run_ffmpeg(
        &build_compose_args(spec, &plan),
        &progress_path(&spec.output),
        Some(spec.params.target_seconds()),
        cancel,
        on_progress,
    );
    // Only now are the bridged frames done with — the retry inside
    // `run_ffmpeg` reads them too.
    drop(bridges);
    outcome
}

/// Each input as the graph builder needs it: bridged, pre-synthesized, or
/// probed. Split out of [`run_compose`] so the pre-synthesized rule has a
/// test that spawns no toolchain.
fn resolve_compose_sources(
    spec: &ComposeJobSpec,
    cancel: &AtomicBool,
    bridges: &mut Vec<super::webp_bridge::BridgedInput>,
) -> Vec<ComposeSource> {
    spec.sources
        .iter()
        .enumerate()
        .map(|(index, input)| {
            // A pre-synthesized input (a materialized thumbnail) is never
            // bridged and never probed: the index database already knows the
            // stored image's geometry, exactly as the bridge knows its
            // decode's — and there is nothing else a probe could learn from
            // a JPEG this process just wrote.
            if let Some(info) = input.info {
                return ComposeSource {
                    path: input.path.clone(),
                    probe: Some(info),
                    bridged: false,
                };
            }
            let path = &input.path;
            let item = spec.params.doc.items.get(index);
            // The bridge, ahead of the probe, cheapest check first: a
            // 12-byte magic read keeps everything that is not a WebP out,
            // then the native-play bypass (a toolchain that plays animated WebP
            // itself takes the ordinary path below, skipping the sniff) —
            // and only then the full structure sniff that reads the file.
            if !cancel.load(Ordering::Relaxed)
                && let Some(item) = item
                && super::webp_bridge::has_webp_magic(path)
                && !super::hw::animated_webp_decodable()
                && let Some(bytes) = super::webp_bridge::sniff_animated_webp(path)
            {
                match super::webp_bridge::extract(&bytes, item.time, cancel) {
                    Ok(bridge) => {
                        // `probe_source` is skipped outright: the synthesized
                        // StreamInfo is strictly more reliable than ffprobe
                        // on a concat script of images.
                        let source = ComposeSource {
                            path: bridge.script.clone(),
                            probe: Some(bridge.info),
                            bridged: true,
                        };
                        bridges.push(bridge);
                        return source;
                    }
                    // Warn-and-fall-through, never a silent drop: the item
                    // keeps its place in the graph with the ORIGINAL file
                    // behind it, and ffmpeg fails fast on what it cannot
                    // decode — the pre-bridge behavior, an error rather than
                    // an invented success.
                    Err(error) => {
                        if !cancel.load(Ordering::Relaxed) {
                            tracing::warn!(
                                file = %path.display(),
                                sha = item.sha256.as_str(),
                                error,
                                "failed to bridge an animated WebP; passing the file through undecoded"
                            );
                        }
                    }
                }
            }
            // A cancellation mid-probe skips the rest: the run below refuses
            // to start anyway, and each probe is its own child process.
            let probe = if cancel.load(Ordering::Relaxed) {
                None
            } else {
                match super::compose::probe_source(path) {
                    Ok(info) => Some(info),
                    // Best-effort by design — the graph is still built — but
                    // never silent. A failed probe is why a crop was not
                    // clamped and why absent audio was not dropped, and both
                    // surface later as a failure of the *whole* graph with
                    // nothing in the log to say which input caused it.
                    Err(error) => {
                        tracing::warn!(
                            file = %path.display(),
                            sha = item.map(|item| item.sha256.as_str()).unwrap_or_default(),
                            error,
                            "failed to probe a composition source"
                        );
                        None
                    }
                }
            };
            ComposeSource {
                path: path.clone(),
                probe,
                bridged: false,
            }
        })
        .collect()
}

/// The pool's entry point: whichever kind of job was dispatched.
pub(crate) fn run_task(
    task: &EncodeTask,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(Option<f32>),
) -> Result<(), EncodeError> {
    match task {
        EncodeTask::Single(spec) => run_encode(spec, cancel, on_progress),
        EncodeTask::Compose(spec) => run_compose(spec, cancel, on_progress),
    }
}

/// One ffmpeg invocation, with one self-healing retry: when the child could
/// not open an input that is really there, the same vector runs again with
/// its inputs wrapped in the `cache:` protocol, which dodges the Windows/SMB
/// open bug documented on [`cache_wrapped_args`]. Anything else — a missing
/// file, a bad encoder, a mid-encode failure — keeps its first verdict.
fn run_ffmpeg(
    args: &[OsString],
    progress_file: &Path,
    expected_seconds: Option<f64>,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(Option<f32>),
) -> Result<(), EncodeError> {
    match run_ffmpeg_once(args, progress_file, expected_seconds, cancel, on_progress) {
        Err(EncodeError::Failed(detail))
            if detail.contains(crate::media_tools::FFMPEG_INPUT_OPEN_FAILURE)
                && !cancel.load(Ordering::Relaxed)
                && ffmpeg_inputs_all_exist(args) =>
        {
            tracing::warn!(
                error = %detail,
                "ffmpeg could not open an input; retrying through the cache: protocol"
            );
            run_ffmpeg_once(
                &cache_wrapped_args(args),
                progress_file,
                expected_seconds,
                cancel,
                on_progress,
            )
        }
        outcome => outcome,
    }
}

/// One ffmpeg child, whatever produced its argument vector, run to completion
/// on the calling thread. `expected_seconds` is the progress denominator.
///
/// `progress_file` is where the vector's `-progress` points (see
/// [`progress_path`] for why it is a file rather than stdout). The reader
/// tails it: each poll reads whatever accumulated past the last seen offset,
/// so no update is lost to the polling cadence, only delayed by it.
///
/// `on_progress` is called at ffmpeg's own update rate (roughly twice a
/// second); throttling for consumers is the caller's business.
///
/// `cancel` is honoured by a watchdog thread as well as by the poll loop's
/// own check: ffmpeg writes no `-progress` block at all until it starts
/// producing output, so a source it stalls on (or an encode that outlives the
/// client) would otherwise hold the pool slot forever. The watchdog is joined
/// on every exit path, so nothing here relies on the runtime being torn down
/// to reap a child.
///
/// The same watchdog carries the [`STALL_DEADLINE`], against an activity clock
/// the reader stamps whenever the file grows: cancellation used to be the
/// *only* escape from a child that never terminates.
fn run_ffmpeg_once(
    args: &[OsString],
    progress_file: &Path,
    expected_seconds: Option<f64>,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(Option<f32>),
) -> Result<(), EncodeError> {
    if cancel.load(Ordering::Relaxed) {
        return Err(EncodeError::Cancelled);
    }
    // A leftover from a previous attempt of this temporary would replay stale
    // updates into the offsets below; ffmpeg truncates on open, but only once
    // it gets that far.
    let _ = std::fs::remove_file(progress_file);

    let mut command = Command::new(crate::media_tools::ffmpeg());
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    detach_from_console(&mut command);
    die_with_parent(&mut command);
    // Forked from the permanent spawner thread: this runner is a
    // `spawn_blocking` thread, which the pool retires when idle.
    let mut child = spawn_supervised(command).map_err(EncodeError::Spawn)?;
    let _job = JobGuard::assign(&child);

    let stderr = child.stderr.take().expect("stderr was piped");
    let drain = std::thread::spawn(move || drain_stderr(stderr));
    let mut child = EncodeChild {
        child: ChildHandle::new(child),
        stderr: Some(drain),
    };

    let mut progress = ProgressReader::new(expected_seconds);
    // The activity clock the stall deadline is measured against: milliseconds
    // since `spawned`, stamped whenever the progress file grows. Started at
    // zero rather than at "never", so the deadline also covers the stretch
    // before ffmpeg's first `-progress` block.
    let spawned = Instant::now();
    let last_activity = AtomicU64::new(0);
    let stalled = AtomicBool::new(false);
    // Scoped so the watchdog can borrow `cancel` and the two atomics, and so
    // the scope's join is what gives the child back to this thread before it
    // is waited on.
    std::thread::scope(|scope| {
        let (stop, stopped) = channel::<()>();
        let watched = child.child.clone();
        let last_activity = &last_activity;
        let stalled = &stalled;
        scope.spawn(move || {
            let silence = || {
                Duration::from_millis(
                    (spawned.elapsed().as_millis() as u64)
                        .saturating_sub(last_activity.load(Ordering::Relaxed)),
                )
            };
            loop {
                let cancelled = cancel.load(Ordering::Relaxed);
                if let Some(reason) = watchdog_verdict(cancelled, silence(), STALL_DEADLINE) {
                    // Recorded before the kill, so the disposition below cannot
                    // read it as an ordinary non-zero exit.
                    stalled.store(reason == KillReason::Stalled, Ordering::Relaxed);
                    watched.kill();
                    return;
                }
                match stopped.recv_timeout(CANCEL_POLL) {
                    Err(RecvTimeoutError::Timeout) => continue,
                    // The reader loop is over. Usually that means the encode
                    // finished on its own and there is nothing left to kill —
                    // but the reader breaks on the cancel flag too, and when it
                    // observes the flag *first* the sender is dropped before
                    // the check above ever reads it. Returning here without
                    // re-reading the flag would leave ffmpeg running and the
                    // `wait()` below blocked until the encode completed, which
                    // is the exact stall this thread exists to prevent.
                    _ => {
                        if cancel.load(Ordering::Relaxed) {
                            watched.kill();
                        }
                        return;
                    }
                }
            }
        });

        // The tail: bytes past `seen` are new, and a partial trailing line
        // carries over until its newline arrives (ffmpeg writes blocks, not
        // lines, so a read can end mid-key).
        let mut seen: u64 = 0;
        let mut carry: Vec<u8> = Vec::new();
        loop {
            // Exit read BEFORE the drain below: everything the child wrote is
            // in the file once it has exited, so this iteration's read is the
            // final one and nothing is left behind by breaking afterwards.
            let exited = child.child.has_exited();
            if let Ok(mut file) = std::fs::File::open(progress_file)
                && file.seek(SeekFrom::Start(seen)).is_ok()
            {
                let mut fresh: Vec<u8> = Vec::new();
                if file.read_to_end(&mut fresh).is_ok() && !fresh.is_empty() {
                    seen += fresh.len() as u64;
                    // Any growth at all, not only a line the parser
                    // recognizes: a child that is writing is alive.
                    last_activity.store(spawned.elapsed().as_millis() as u64, Ordering::Relaxed);
                    carry.extend_from_slice(&fresh);
                    while let Some(end) = carry.iter().position(|&byte| byte == b'\n') {
                        let line = String::from_utf8_lossy(&carry[..end]).into_owned();
                        carry.drain(..=end);
                        if let Some(update) = progress.feed(&line) {
                            on_progress(update.fraction);
                        }
                    }
                }
            }
            if cancel.load(Ordering::Relaxed) || exited {
                break;
            }
            std::thread::sleep(PROGRESS_POLL);
        }
        // Wakes the watchdog out of its poll; the scope then joins it, which
        // is also what waits for a kill already in flight.
        drop(stop);
    });

    let status = match child.child.wait() {
        Ok(status) => status,
        Err(err) => {
            let tail = child.stderr_tail();
            let _ = std::fs::remove_file(progress_file);
            return Err(EncodeError::Failed(format!(
                "waiting for ffmpeg failed: {err}: {tail}"
            )));
        }
    };
    let tail = child.stderr_tail();
    // The child is gone either way, so its progress sidecar is trash now; a
    // crash that skips this is what the cache's aged `.tmp-*` sweep is for.
    let _ = std::fs::remove_file(progress_file);
    if cancel.load(Ordering::Relaxed) {
        return Err(EncodeError::Cancelled);
    }
    if stalled.load(Ordering::Relaxed) {
        // A verdict, not a machine problem: ffmpeg was handed this input and
        // produced nothing from it for two minutes.
        return Err(EncodeError::Failed(format!(
            "ffmpeg stalled: no output for {} s, so it was stopped: {tail}",
            STALL_DEADLINE.as_secs()
        )));
    }
    if !status.success() {
        return Err(EncodeError::Failed(format!(
            "ffmpeg exited with {status}: {tail}"
        )));
    }
    Ok(())
}

/// Byte-wise, lossy, and to EOF whatever any single line decodes to: ffmpeg
/// copies container metadata into its log, so a `lines()` loop stops at the
/// first tag holding raw bytes — leaving the pipe to fill and the encode to
/// stall.
fn drain_stderr(stderr: std::process::ChildStderr) -> String {
    let mut reader = BufReader::new(stderr);
    let mut tail: VecDeque<String> = VecDeque::with_capacity(STDERR_TAIL_LINES);
    let mut raw: Vec<u8> = Vec::new();
    loop {
        raw.clear();
        match reader.read_until(b'\n', &mut raw) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
        let line = String::from_utf8_lossy(&raw)
            .trim_end_matches(['\n', '\r'])
            .to_string();
        if line.is_empty() {
            continue;
        }
        if tail.len() == STDERR_TAIL_LINES {
            tail.pop_front();
        }
        tail.push_back(line);
    }
    tail.into_iter().collect::<Vec<_>>().join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media_tools::transcode::presets::{Surface, builtin_presets, find_preset};

    fn preset(id: &str) -> ResolvedPreset {
        find_preset(&builtin_presets(), id)
            .unwrap_or_else(|| panic!("{id} ships"))
            .clone()
    }

    fn spec_for(id: &str, start_cs: Option<i64>, end_cs: Option<i64>) -> EncodeJobSpec {
        let preset = preset(id);
        let encoder = resolve_encoder(&preset, None, None);
        EncodeJobSpec {
            input: PathBuf::from("in.mp4"),
            output: PathBuf::from("out.tmp"),
            params: TranscodeParams::new("sha", preset, encoder, start_cs, end_cs),
            source_duration_s: Some(60.0),
        }
    }

    fn args_of(spec: &EncodeJobSpec) -> Vec<String> {
        build_args(spec)
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    /// The index of `needle` in `args`, for the ordering assertions.
    fn at(args: &[String], needle: &str) -> usize {
        args.iter()
            .position(|arg| arg == needle)
            .unwrap_or_else(|| panic!("{needle} missing from {args:?}"))
    }

    /// Trim bounds: `-ss` before the input (fast seek, exact because we
    /// re-encode), a *duration* after it (an input seek zeroes the output
    /// timestamps, so an absolute `-to` would cut in the wrong place), and
    /// centiseconds formatted as fixed-point rather than through a float.
    #[test]
    fn trim_bounds_become_ss_before_input_and_t_after() {
        let args = args_of(&spec_for("clip", Some(1234), Some(5678)));
        assert_eq!(args[at(&args, "-ss") + 1], "12.34");
        assert!(at(&args, "-ss") < at(&args, "-i"), "{args:?}");
        assert_eq!(args[at(&args, "-t") + 1], "44.44");
        assert!(at(&args, "-t") > at(&args, "-i"), "{args:?}");
        assert!(!args.contains(&"-to".to_string()));

        // Whole-second and sub-second bounds keep two decimals.
        let args = args_of(&spec_for("clip", Some(500), Some(507)));
        assert_eq!(args[at(&args, "-ss") + 1], "5.00");
        assert_eq!(args[at(&args, "-t") + 1], "0.07");

        // An end bound alone measures from the start of the file.
        let args = args_of(&spec_for("clip", None, Some(250)));
        assert!(!args.contains(&"-ss".to_string()));
        assert_eq!(args[at(&args, "-t") + 1], "2.50");

        // A start bound alone runs to the end: no duration at all.
        let args = args_of(&spec_for("clip", Some(250), None));
        assert!(!args.contains(&"-t".to_string()));
    }

    /// The whole clip command line, pinned. The ordering assertions above say
    /// what each piece must satisfy; this says what ffmpeg is actually handed,
    /// so a reordering that still passes them — or a stray flag between the
    /// input and the trim duration — is visible in the diff rather than in an
    /// exported file.
    #[test]
    fn the_trimmed_clip_command_line_is_pinned() {
        assert_eq!(
            args_of(&spec_for("clip", Some(100), Some(794))),
            [
                "-nostdin",
                "-hide_banner",
                "-nostats",
                "-v",
                "error",
                "-ss",
                "1.00",
                "-i",
                "in.mp4",
                "-t",
                "6.94",
                "-progress",
                "out.tmp.progress",
                "-map",
                "0:v:0",
                "-map",
                "0:a:0?",
                "-sn",
                "-dn",
                "-c:v",
                "libx264",
                "-preset",
                "medium",
                "-crf",
                "18",
                "-c:a",
                "aac",
                "-movflags",
                "+faststart",
                "-avoid_negative_ts",
                "make_zero",
                "-pix_fmt",
                "yuv420p",
                "-y",
                "out.tmp",
            ]
        );

        // A start bound alone: the same shape with no duration in it at all.
        let open_ended = args_of(&spec_for("clip", Some(100), None));
        let mut expected = args_of(&spec_for("clip", Some(100), Some(794)));
        expected.drain(at(&expected, "-t")..at(&expected, "-t") + 2);
        assert_eq!(open_ended, expected);
    }

    /// A bound that somehow went negative is clamped, never printed: the
    /// remainder of a negative divisor would spell `-1.-23`, which ffmpeg
    /// reads as a seek to somewhere else rather than as an error.
    #[test]
    fn seconds_never_prints_a_negative_bound() {
        assert_eq!(seconds(0), "0.00");
        assert_eq!(seconds(1234), "12.34");
        assert_eq!(seconds(-1), "0.00");
    }

    /// The scale cap is inserted only for presets that carry one, and its
    /// expression is escaped for ffmpeg's parser (the comma inside `min()`
    /// would otherwise read as a filter separator).
    #[test]
    fn the_output_frame_follows_the_height_cap() {
        assert_eq!(output_frame(&preset("preview"), None), None);
        assert_eq!(output_frame(&preset("preview"), Some((0, 480))), None);
        // A 9:19.5 phone video scaled to the 480 px preview cap.
        assert_eq!(
            output_frame(&preset("preview"), Some((1080, 2340))),
            Some((220, 480))
        );
        assert_eq!(
            output_frame(&preset("preview"), Some((320, 240))),
            Some((320, 240))
        );
        assert_eq!(
            output_frame(&preset("clip-fast"), Some((100, 2000))),
            Some((100, 2000))
        );
    }

    #[test]
    fn resolution_and_frame_rate_caps_follow_the_preset() {
        let args = args_of(&spec_for("playback", None, None));
        assert_eq!(args[at(&args, "-vf") + 1], "scale=-2:'min(ih,1080)'");
        assert!(!args.contains(&"-fpsmax".to_string()));

        // `clip` is uncapped, so neither filter appears.
        let args = args_of(&spec_for("clip", None, None));
        assert!(!args.contains(&"-vf".to_string()));

        let mut spec = spec_for("clip", None, None);
        spec.params.preset.fps_max = Some(30.0);
        spec.params.preset.max_height = Some(720);
        let args = args_of(&spec);
        assert_eq!(args[at(&args, "-fpsmax") + 1], "30");
        assert!(at(&args, "-vf") < at(&args, "-fpsmax"), "{args:?}");
    }

    /// The channel decides the x264 preset, and a validated hardware encoder
    /// replaces libx264 only on the fast channel.
    #[test]
    fn channel_and_hardware_probe_select_the_encoder() {
        assert_eq!(
            resolve_encoder(&preset("clip"), None, None),
            ENCODER_X264_QUALITY
        );
        assert_eq!(
            resolve_encoder(&preset("clip"), Some("h264_nvenc"), None),
            ENCODER_X264_QUALITY,
            "the quality channel never rides on a hardware encoder"
        );
        assert_eq!(
            resolve_encoder(&preset("clip-fast"), None, None),
            ENCODER_X264_FAST
        );
        assert_eq!(
            resolve_encoder(&preset("clip-fast"), Some("h264_nvenc"), None),
            "h264_nvenc"
        );

        let quality = args_of(&spec_for("clip", None, None));
        assert_eq!(quality[at(&quality, "-c:v") + 1], "libx264");
        assert_eq!(quality[at(&quality, "-preset") + 1], "medium");
        assert_eq!(quality[at(&quality, "-crf") + 1], "18");

        let mut fast = spec_for("clip-fast", None, None);
        fast.params.encoder = resolve_encoder(&fast.params.preset, Some("h264_nvenc"), None);
        let args = args_of(&fast);
        assert_eq!(args[at(&args, "-c:v") + 1], "h264_nvenc");
        assert_eq!(args[at(&args, "-preset") + 1], "p4");
        assert_eq!(
            args[at(&args, "-cq") + 1],
            "26",
            "nvenc's scale is coarser, so the tuning table asks for crf + 3"
        );
        assert!(!args.contains(&"-crf".to_string()));
    }

    /// Every hardware branch maps the preset's quality onto something its
    /// encoder understands — the invariant that keeps two presets differing
    /// only by CRF from producing identical bytes under different keys.
    /// MediaFoundation is the awkward one: its scale is inverted and runs to
    /// 100, so the CRF is remapped rather than passed through.
    #[test]
    fn every_encoder_maps_the_presets_quality() {
        let args_for = |encoder: &str, quality: QualityMode| {
            let mut spec = spec_for("clip-fast", None, None);
            spec.params.encoder = encoder.to_string();
            spec.params.preset.quality = Some(quality);
            args_of(&spec)
        };

        // clip-fast is crf 23, so 51 - 23 = 28 of the scale's 51 steps, which
        // is 54 of MediaFoundation's 100.
        let mf = args_for("h264_mf", QualityMode::Crf(23));
        assert_eq!(mf[at(&mf, "-c:v") + 1], "h264_mf");
        assert_eq!(mf[at(&mf, "-rate_control") + 1], "quality");
        assert_eq!(mf[at(&mf, "-quality") + 1], "54");
        // The ends of the scale, and its direction.
        assert_eq!(mf_quality(0), 100);
        assert_eq!(mf_quality(51), 0);
        assert_eq!(mf_quality(-5), 100, "a bound outside the scale clamps");
        assert_eq!(mf_quality(80), 0);
        assert!(
            mf_quality(18) > mf_quality(28),
            "lower crf is higher quality"
        );

        // A bitrate profile still reaches it as a bitrate, with no quality
        // mode to contradict it.
        let mf = args_for("h264_mf", QualityMode::BitrateKbps(2500));
        assert_eq!(mf[at(&mf, "-b:v") + 1], "2500k");
        assert!(!mf.contains(&"-rate_control".to_string()));

        // The other vendor branches, for the same reason.
        let amf = args_for("h264_amf", QualityMode::Crf(23));
        assert_eq!(amf[at(&amf, "-rc") + 1], "cqp");
        assert_eq!(amf[at(&amf, "-qp_i") + 1], "23");
        let qsv = args_for("h264_qsv", QualityMode::Crf(23));
        assert_eq!(qsv[at(&qsv, "-global_quality") + 1], "23");

        // The AV1 fallback: constant quality needs the explicit zero bitrate
        // (libvpx semantics), and cpu-used 8 + row-mt is what makes libaom
        // usable interactively.
        let aom = args_for("libaom-av1", QualityMode::Crf(30));
        assert_eq!(aom[at(&aom, "-c:v") + 1], "libaom-av1");
        assert_eq!(aom[at(&aom, "-cpu-used") + 1], "8");
        assert_eq!(aom[at(&aom, "-row-mt") + 1], "1");
        assert_eq!(aom[at(&aom, "-crf") + 1], "30");
        assert_eq!(aom[at(&aom, "-b:v") + 1], "0");
        let aom_rate = args_for("libaom-av1", QualityMode::BitrateKbps(900));
        assert_eq!(aom_rate[at(&aom_rate, "-b:v") + 1], "900k");
        assert!(!aom_rate.contains(&"-crf".to_string()));
    }

    /// A hardware H.264 encoder may never serve a non-h264 preset: the probe
    /// validated an h264 session, so a webp or vp9 profile handed one would
    /// write h264 bytes into the wrong container.
    #[test]
    fn non_h264_presets_ignore_the_hardware_encoder() {
        for id in ["webp-anim", "avif-anim", "mosaic-webm"] {
            let preset = preset(id);
            let with_hw = resolve_encoder(&preset, Some("h264_nvenc"), None);
            assert_eq!(with_hw, resolve_encoder(&preset, None, None));
            assert!(!with_hw.starts_with("h264_"), "{id} resolved to {with_hw}");
        }
        assert_eq!(
            resolve_encoder(&preset("webp-anim"), None, None),
            "libwebp_anim"
        );
        assert_eq!(
            resolve_encoder(&preset("mosaic-webm"), None, None),
            "libvpx-vp9"
        );
        // The av1 family follows the probe's ladder: SVT-AV1 preferred, the
        // toolchain's actual encoder when the probe answered (static_ffmpeg's
        // "essentials" builds carry only libaom), and the preferred name when
        // it could not — that path fails the encode with ffmpeg's own message.
        assert_eq!(
            resolve_encoder(&preset("avif-anim"), None, None),
            "libsvtav1"
        );
        assert_eq!(
            resolve_encoder(&preset("avif-anim"), None, Some("libsvtav1")),
            "libsvtav1"
        );
        assert_eq!(
            resolve_encoder(&preset("avif-anim"), None, Some("libaom-av1")),
            "libaom-av1"
        );
        // The hardware slot never leaks into the av1 family either way.
        assert_eq!(
            resolve_encoder(&preset("avif-anim"), Some("h264_nvenc"), Some("libaom-av1")),
            "libaom-av1"
        );
        // Even a webp profile on the fast channel (which `webp-anim` is).
        assert_eq!(preset("webp-anim").channel, Channel::Fast);
    }

    /// The hover preview's vector, which is the one mp4 built-in that carries
    /// no audio: `-an` is emitted from the preset's absent `acodec` alone, so
    /// an audio-capable container gets the same silent treatment webp does.
    /// The audio stream must also never be *mapped* — `-map 0:a:0?` on a
    /// silent output would keep the demuxer decoding a track nothing encodes.
    #[test]
    fn the_preview_preset_is_silent_capped_and_trimmed() {
        // 16 s from the start: what a cell asks for (`end_cs = 1600`).
        let preview = args_of(&spec_for("preview", None, Some(1600)));
        assert!(
            preview.contains(&"-an".to_string()),
            "the preview carries no audio: {preview:?}"
        );
        assert!(
            !preview.contains(&"0:a:0?".to_string()),
            "and maps no audio stream: {preview:?}"
        );
        assert_eq!(preview[at(&preview, "-crf") + 1], "26");
        assert_eq!(preview[at(&preview, "-fpsmax") + 1], "30");
        assert_eq!(preview[at(&preview, "-vf") + 1], "scale=-2:'min(ih,480)'");
        assert_eq!(preview[at(&preview, "-t") + 1], "16.00");
        // An mp4 all the same: playback must not wait for a trailing moov.
        assert_eq!(preview[at(&preview, "-movflags") + 1], "+faststart");
    }

    /// The stream-copy vector: everything an encode would add must be absent,
    /// because every one of those options describes work this job does not do
    /// — and `-pix_fmt` in particular asks a filter chain that does not exist
    /// to convert packets nothing decoded.
    #[test]
    fn the_preview_trim_preset_copies_instead_of_encoding() {
        let preset = preset("preview-trim");
        // The hardware slot never reaches a copy: the probe would spawn
        // ffmpeg twice to answer a question the preset already settled.
        assert_eq!(resolve_encoder(&preset, None, None), ENCODER_COPY);
        assert_eq!(
            resolve_encoder(&preset, Some("h264_nvenc"), Some("libsvtav1")),
            ENCODER_COPY,
            concat!(
                "and a validated encoder does not change the identity, ",
                "so the key survives a hardware flip"
            )
        );

        let trim = args_of(&spec_for("preview-trim", None, Some(1600)));
        assert_eq!(trim[at(&trim, "-c:v") + 1], "copy");
        assert!(trim.contains(&"-an".to_string()), "{trim:?}");
        assert!(!trim.contains(&"0:a:0?".to_string()), "{trim:?}");
        assert_eq!(trim[at(&trim, "-t") + 1], "16.00");
        assert_eq!(trim[at(&trim, "-movflags") + 1], "+faststart");
        for absent in [
            "-crf", "-b:v", "-preset", "-vf", "-fpsmax", "-pix_fmt", "-q:v", "-cq",
        ] {
            assert!(
                !trim.contains(&absent.to_string()),
                "{absent} has no meaning for a stream copy: {trim:?}"
            );
        }
        for encoder in ["libx264", "h264_nvenc", "h264_mf", "libsvtav1"] {
            assert!(
                !trim.contains(&encoder.to_string()),
                "no encoder is named at all: {trim:?}"
            );
        }
        // A start bound still rides the input side; the inexactness that buys
        // is the documented cost of not decoding.
        let seeked = args_of(&spec_for("preview-trim", Some(500), Some(2100)));
        assert_eq!(seeked[at(&seeked, "-ss") + 1], "5.00");
        assert!(at(&seeked, "-ss") < at(&seeked, "-i"));
        assert_eq!(seeked[at(&seeked, "-t") + 1], "16.00");
    }

    /// Per-container spelling: webp's quality knob is `-q:v`, vp9 needs an
    /// explicit zero bitrate for constant quality, and faststart is an mp4
    /// container feature that must not be handed to the others.
    #[test]
    fn container_specific_arguments() {
        let webp = args_of(&spec_for("webp-anim", None, None));
        assert_eq!(webp[at(&webp, "-c:v") + 1], "libwebp_anim");
        assert_eq!(webp[at(&webp, "-q:v") + 1], "85");
        assert_eq!(webp[at(&webp, "-fpsmax") + 1], "30");
        assert_eq!(webp[at(&webp, "-loop") + 1], "0");
        assert!(!webp.contains(&"-crf".to_string()));
        assert!(!webp.contains(&"-movflags".to_string()));
        assert!(webp.contains(&"-an".to_string()), "webp carries no audio");
        assert!(
            !webp.contains(&"0:a:0?".to_string()),
            "and maps no audio stream"
        );

        let avif = args_of(&spec_for("avif-anim", None, None));
        assert_eq!(avif[at(&avif, "-c:v") + 1], "libsvtav1");
        assert_eq!(avif[at(&avif, "-preset") + 1], "6");
        assert_eq!(avif[at(&avif, "-crf") + 1], "30");
        assert_eq!(avif[at(&avif, "-fpsmax") + 1], "30");
        assert_eq!(avif[at(&avif, "-loop") + 1], "0");
        assert!(!avif.contains(&"-movflags".to_string()));
        assert!(avif.contains(&"-an".to_string()), "avif carries no audio");

        let webm = args_of(&spec_for("mosaic-webm", None, None));
        assert_eq!(webm[at(&webm, "-c:v") + 1], "libvpx-vp9");
        assert_eq!(webm[at(&webm, "-crf") + 1], "32");
        assert_eq!(webm[at(&webm, "-b:v") + 1], "0");
        assert!(!webm.contains(&"-movflags".to_string()));
        assert_eq!(
            webm[at(&webm, "-c:a") + 1],
            "libopus",
            "the codec name maps to the non-experimental encoder"
        );

        let mp4 = args_of(&spec_for("clip", None, None));
        assert_eq!(mp4[at(&mp4, "-movflags") + 1], "+faststart");
        assert_eq!(mp4[at(&mp4, "-avoid_negative_ts") + 1], "make_zero");
        assert_eq!(mp4[at(&mp4, "-c:a") + 1], "aac");
        // Optional audio mapping: a video with no audio track is a silent
        // artifact, not a failure.
        assert_eq!(mp4[at(&mp4, "-map") + 1], "0:v:0");
        assert!(mp4.contains(&"0:a:0?".to_string()));
    }

    /// The composition command line, pinned. Its inputs and graph come from
    /// the plan; everything after them is the *same* encoder settings a
    /// single-file job of that preset would get, which is what keeps a mosaic
    /// and a clip of one preset from drifting apart in quality.
    #[test]
    fn the_composition_command_line_is_pinned() {
        use crate::media_tools::transcode::compose::{FilterPlan, InputSpec};

        let preset = preset("mosaic-mp4");
        let encoder = resolve_encoder(&preset, None, None);
        let doc = crate::media_tools::transcode::compose::ResolvedCompose {
            canvas_w: 640,
            canvas_h: 480,
            background: "0x101820".to_string(),
            fps: 25,
            target_cs: 800,
            items: Vec::new(),
        };
        let spec = ComposeJobSpec {
            sources: vec![ComposeInput::file(PathBuf::from("a.mp4"))],
            output: PathBuf::from("out.tmp"),
            params: crate::media_tools::transcode::compose::ComposeParams::new(
                doc, preset, encoder,
            ),
            _scratch: None,
        };
        let plan = FilterPlan {
            inputs: vec![InputSpec {
                args: vec!["-ss".to_string(), "2.00".to_string()],
                path: PathBuf::from("a.mp4"),
            }],
            filter_complex: "[0:v:0]null[vout]".to_string(),
            output_args: vec![
                "-map".to_string(),
                "[vout]".to_string(),
                "-an".to_string(),
                "-sn".to_string(),
                "-dn".to_string(),
                "-pix_fmt".to_string(),
                "yuv420p".to_string(),
            ],
            has_audio: false,
        };
        let args: Vec<String> = build_compose_args(&spec, &plan)
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            args,
            [
                "-nostdin",
                "-hide_banner",
                "-nostats",
                "-v",
                "error",
                "-ss",
                "2.00",
                "-i",
                "a.mp4",
                "-progress",
                "out.tmp.progress",
                "-filter_complex",
                "[0:v:0]null[vout]",
                "-map",
                "[vout]",
                "-an",
                "-sn",
                "-dn",
                "-pix_fmt",
                "yuv420p",
                "-c:v",
                "libx264",
                "-preset",
                "medium",
                "-crf",
                "18",
                "-movflags",
                "+faststart",
                "-avoid_negative_ts",
                "make_zero",
                "-y",
                "out.tmp",
            ]
        );

        // A graph that produced audio gets the preset's codec; the `-an` above
        // and a `-c:a` would contradict each other, so exactly one appears.
        let plan = FilterPlan {
            output_args: vec![
                "-map".to_string(),
                "[vout]".to_string(),
                "-map".to_string(),
                "[aout]".to_string(),
            ],
            has_audio: true,
            ..plan
        };
        let args: Vec<String> = build_compose_args(&spec, &plan)
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert_eq!(args[at(&args, "-c:a") + 1], "aac");
        assert!(!args.contains(&"-an".to_string()));
    }

    /// A pre-synthesized input (a materialized thumbnail) reaches the graph
    /// builder with exactly the StreamInfo the API layer attached: never
    /// bridged, never probed. The fixture path does not exist, so a probe
    /// attempt could only answer `None` — `Some(info)` coming back is the
    /// proof no probe ran.
    #[test]
    fn a_presynthesized_input_is_neither_bridged_nor_probed() {
        use crate::media_tools::transcode::compose::{
            ComposeItem, ItemSource, ItemTime, Rect, ResolvedCompose, Transform,
        };

        let info = StreamInfo {
            width: 640,
            height: 360,
            normalize: Transform::default(),
            video_index: 0,
            has_audio: false,
            duration_s: None,
        };
        let doc = ResolvedCompose {
            canvas_w: 640,
            canvas_h: 480,
            background: "0x101820".to_string(),
            fps: 25,
            target_cs: 100,
            items: vec![ComposeItem {
                sha256: "a".repeat(64),
                source: ItemSource::Thumbnail,
                src: Rect {
                    x: 0,
                    y: 0,
                    w: 640,
                    h: 360,
                },
                transform: Transform::default(),
                dest: Rect {
                    x: 0,
                    y: 0,
                    w: 320,
                    h: 240,
                },
                time: ItemTime::Image,
                audio: false,
            }],
        };
        let preset = preset("mosaic-mp4");
        let encoder = resolve_encoder(&preset, None, None);
        let spec = ComposeJobSpec {
            sources: vec![ComposeInput {
                path: PathBuf::from("does-not-exist/thumb.jpg"),
                info: Some(info),
            }],
            output: PathBuf::from("out.tmp"),
            params: crate::media_tools::transcode::compose::ComposeParams::new(
                doc, preset, encoder,
            ),
            _scratch: None,
        };
        let mut bridges = Vec::new();
        let sources = resolve_compose_sources(&spec, &AtomicBool::new(false), &mut bridges);
        assert!(bridges.is_empty());
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].path, PathBuf::from("does-not-exist/thumb.jpg"));
        assert!(!sources[0].bridged);
        assert_eq!(sources[0].probe, Some(info));
    }

    /// A bitrate profile reaches every encoder family as a bitrate, and the
    /// invariant that makes the cache key sound: the command line is a
    /// function of the params and the two paths, nothing else.
    #[test]
    fn quality_mode_and_output_paths_reach_the_command_line() {
        let mut spec = spec_for("clip", None, None);
        spec.params.preset.quality = Some(QualityMode::BitrateKbps(2500));
        let args = args_of(&spec);
        assert_eq!(args[at(&args, "-b:v") + 1], "2500k");
        assert!(!args.contains(&"-crf".to_string()));

        let spec = spec_for("clip", None, None);
        let args = args_of(&spec);
        assert_eq!(args[at(&args, "-y") + 1], "out.tmp");
        assert_eq!(args[at(&args, "-i") + 1], "in.mp4");
        // A file sibling of the output, never `pipe:1`: the pipe protocol
        // breaks SMB input reads on Windows (see `progress_path`).
        assert_eq!(args[at(&args, "-progress") + 1], "out.tmp.progress");
        assert_eq!(args[at(&args, "-pix_fmt") + 1], "yuv420p");
        assert!(args.contains(&"-sn".to_string()) && args.contains(&"-dn".to_string()));
        assert!(preset("clip").surfaces.contains(&Surface::Clip));
    }

    /// The `-progress` parser, including the `out_time_ms` trap: ffmpeg has
    /// always written microseconds into that key, so reading it as
    /// milliseconds would report 1000x the real position.
    #[test]
    fn progress_lines_become_clamped_fractions() {
        let mut reader = ProgressReader::new(Some(10.0));
        assert_eq!(reader.feed("frame=12"), None);
        assert_eq!(reader.feed("fps=0.0"), None);

        let update = reader.feed("out_time_us=2500000").expect("an update");
        assert_eq!(update.out_time_s, 2.5);
        assert_eq!(update.fraction, Some(0.25));
        // The `_ms` twin of a key already seen as `_us` is ignored rather
        // than re-reported at a different scale.
        assert_eq!(reader.feed("out_time_ms=2500000"), None);
        assert_eq!(
            reader
                .feed("out_time=00:00:05.000000")
                .map(|u| u.out_time_s),
            Some(5.0)
        );
        // Past the expected length (a container whose duration was a
        // rounding away) clamps rather than reporting 130%.
        assert_eq!(
            reader.feed("out_time_us=13000000").and_then(|u| u.fraction),
            Some(1.0)
        );
        assert_eq!(reader.feed("out_time_us=N/A"), None);
        assert_eq!(reader.feed("progress=continue"), None);

        // A build that only prints `_ms` is read as microseconds too.
        let mut reader = ProgressReader::new(Some(10.0));
        assert_eq!(
            reader.feed("out_time_ms=5000000").map(|u| u.out_time_s),
            Some(5.0)
        );

        // No known duration: still an update, just no percentage.
        let mut reader = ProgressReader::new(None);
        let update = reader.feed("out_time_us=1000000").expect("an update");
        assert_eq!(update.fraction, None);
        // A zero or nonsensical duration is the same as an unknown one.
        assert_eq!(
            ProgressReader::new(Some(0.0))
                .feed("out_time_us=1000000")
                .and_then(|u| u.fraction),
            None
        );
    }

    /// The expected output length, which is what a progress fraction is
    /// measured against.
    #[test]
    fn expected_output_length_follows_the_trim_window() {
        assert_eq!(
            expected_output_seconds(&spec_for("clip", Some(100), Some(400))),
            Some(3.0)
        );
        assert_eq!(
            expected_output_seconds(&spec_for("clip", Some(1000), None)),
            Some(50.0)
        );
        assert_eq!(
            expected_output_seconds(&spec_for("clip", None, None)),
            Some(60.0)
        );
        let mut unknown = spec_for("clip", None, None);
        unknown.source_duration_s = None;
        assert_eq!(expected_output_seconds(&unknown), None);
    }

    /// The container's own duration, for the trim-window assertion below.
    fn probe_duration_seconds(path: &std::path::Path) -> Option<f64> {
        let output = Command::new(crate::media_tools::ffprobe())
            .args([
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "csv=p=0",
            ])
            .arg(path)
            .stdin(Stdio::null())
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        String::from_utf8_lossy(&output.stdout).trim().parse().ok()
    }

    /// End to end against the real toolchain: a lavfi fixture is trimmed to a
    /// playback rendition, progress advances monotonically to completion, and
    /// the output is exactly the requested window long — which is the only
    /// mechanical proof that the `-ss`/`-t` pair means what the argument test
    /// above asserts it spells. Skips (never fails) where there is no ffmpeg.
    #[test]
    fn encodes_a_fixture_clip_with_monotone_progress() {
        if !crate::media_tools::ffmpeg_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.mp4");
        if !crate::jobs::files::write_clip(&source, None, None) {
            return;
        }

        // A window well clear of a rounding: the fixture is 7s, so 1.0s-4.5s
        // exercises both bounds and leaves 2.5s of source unencoded.
        let (start_cs, end_cs) = (100, 450);
        let preset = preset("playback");
        let encoder = resolve_encoder(&preset, None, None);
        let output = dir.path().join("out.mp4");
        let spec = EncodeJobSpec {
            input: source,
            output: output.clone(),
            params: TranscodeParams::new("sha", preset, encoder, Some(start_cs), Some(end_cs)),
            source_duration_s: Some(7.0),
        };

        let mut seen: Vec<f32> = Vec::new();
        let cancel = AtomicBool::new(false);
        run_encode(&spec, &cancel, &mut |fraction| {
            if let Some(fraction) = fraction {
                seen.push(fraction);
            }
        })
        .expect("the fixture encodes");

        assert!(output.is_file(), "the encode produced its output file");
        assert!(
            output.metadata().unwrap().len() > 0,
            "and the file is not empty"
        );
        assert!(!seen.is_empty(), "progress was reported");
        assert!(
            seen.windows(2).all(|pair| pair[1] >= pair[0]),
            "progress is monotone: {seen:?}"
        );
        assert!(seen.iter().all(|value| (0.0..=1.0).contains(value)));

        let expected = ((end_cs - start_cs) as f64) / 100.0;
        let duration = probe_duration_seconds(&output).expect("the artifact has a duration");
        // Two frames at the fixture's 30 fps: the boundary frame may land
        // either side of the cut, and the container rounds its duration field.
        assert!(
            (duration - expected).abs() <= 2.0 / 30.0,
            "the artifact is the trim window long: {duration} vs {expected}"
        );
    }

    /// A source whose *encode* lasts minutes but whose *production* costs
    /// nothing: one small clip stream-copied end to end. Building a long source
    /// by generating one would cost the test the very seconds the assertion
    /// below is measured in.
    fn loop_clip(seed: &std::path::Path, output: &std::path::Path, times: u32) -> bool {
        let status = Command::new(crate::media_tools::ffmpeg())
            .args(["-y", "-v", "error", "-stream_loop"])
            .arg(times.to_string())
            .arg("-i")
            .arg(seed)
            .args(["-c", "copy"])
            .arg(output)
            .stdin(Stdio::null())
            .status();
        matches!(status, Ok(status) if status.success())
    }

    /// The watchdog's raced path. The progress reader breaks on the cancel flag
    /// too, and when it observes the flag *first* it drops the stop sender, so
    /// the watchdog wakes on a disconnect rather than on its own poll. It must
    /// still kill the child there: nothing else will, and the `wait()` after
    /// the scope would then block until the encode finished on its own — for
    /// this fixture, minutes.
    ///
    /// The ordering is forced rather than hoped for. The flag is set from
    /// inside the progress callback, which runs *on the reader thread*, so the
    /// reader's own check of it is nanoseconds away while the watchdog is
    /// parked in a `CANCEL_POLL` wait.
    ///
    /// A cancelled encode reports `Cancelled` whether ffmpeg was killed or ran
    /// to the end, so the verdict is the output file: a killed mp4 has no
    /// index, a finished one holds the whole source. That holds however slow
    /// the host is. `run_encode` blocks, so it runs on a thread of its own and
    /// the wait is bounded by [`HANG_DEADLINE`](crate::test_utils::HANG_DEADLINE).
    /// Skips (never fails) where there is no ffmpeg.
    #[test]
    fn a_cancel_the_reader_notices_first_still_kills_ffmpeg() {
        /// Enough copies of a 7s clip that the encode cannot finish between
        /// its first progress block and the kill.
        const LOOPS: u32 = 400;
        const BUDGET: Duration = crate::test_utils::HANG_DEADLINE;

        if !crate::media_tools::ffmpeg_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let seed = dir.path().join("seed.mp4");
        if !crate::jobs::files::write_clip(&seed, None, None) {
            return;
        }
        let source = dir.path().join("long.mp4");
        if !loop_clip(&seed, &source, LOOPS) {
            return;
        }
        let source_seconds = probe_duration_seconds(&source).expect("the looped source probes");

        let preset = preset("clip");
        let encoder = resolve_encoder(&preset, None, None);
        let output = dir.path().join("out.mp4");
        let spec = EncodeJobSpec {
            input: source,
            output: output.clone(),
            params: TranscodeParams::new("sha", preset, encoder, None, None),
            source_duration_s: None,
        };

        let (report, finished) = channel();
        std::thread::spawn(move || {
            let cancel = AtomicBool::new(false);
            let started = std::time::Instant::now();
            let outcome = run_encode(&spec, &cancel, &mut |_| {
                cancel.store(true, Ordering::Relaxed);
            });
            let _ = report.send((outcome, started.elapsed()));
        });

        let (outcome, elapsed) = finished.recv_timeout(BUDGET).unwrap_or_else(|_| {
            panic!("run_encode did not return within {BUDGET:?} of the cancellation: the watchdog left ffmpeg running")
        });
        assert!(
            matches!(outcome, Err(EncodeError::Cancelled)),
            "cancelling is the client's own doing, so it is a verdict on nothing: {outcome:?} after {elapsed:?}"
        );
        let written = probe_duration_seconds(&output);
        assert!(
            written.is_none_or(|seconds| seconds < source_seconds / 2.0),
            "ffmpeg encoded {written:?} s of the {source_seconds} s source in {elapsed:?}: the watchdog left it running"
        );
    }

    /// The watchdog's decision, which is the whole of the stall bound that can
    /// be asserted without waiting two minutes for a real one.
    ///
    /// Constructing a genuine stall would mean an input that decodes forever
    /// and writes nothing — the `-loop 1` animated-image case the deadline
    /// exists for, which the compose builder no longer emits — held for longer
    /// than [`STALL_DEADLINE`]. A test that took two minutes to prove a
    /// two-line predicate would not be worth its place in the suite, so the
    /// predicate is what is pinned; the plumbing around it (the reader's stamp,
    /// the kill, the disposition) is shared with the cancellation path the e2e
    /// above exercises for real.
    #[test]
    fn the_watchdog_kills_on_a_cancel_or_a_silent_child() {
        let deadline = Duration::from_secs(120);
        assert_eq!(STALL_DEADLINE, deadline);

        // A healthy encode: ffmpeg prints a progress block about twice a
        // second, so the silence never approaches the deadline.
        assert_eq!(
            watchdog_verdict(false, Duration::from_millis(500), deadline),
            None
        );
        assert_eq!(watchdog_verdict(false, deadline, deadline), None, "at it");
        assert_eq!(
            watchdog_verdict(false, deadline + Duration::from_millis(1), deadline),
            Some(KillReason::Stalled)
        );

        // Cancellation is immediate, whatever the clock says.
        assert_eq!(
            watchdog_verdict(true, Duration::ZERO, deadline),
            Some(KillReason::Cancelled)
        );
        // And it wins the tie: a job the client abandoned must not leave a
        // stall verdict behind, or two impatient clicks would suppress a
        // rendition that was never given a chance to fail.
        assert_eq!(
            watchdog_verdict(true, deadline * 10, deadline),
            Some(KillReason::Cancelled)
        );
    }

    /// A cancellation set before the spawn never starts ffmpeg at all, and a
    /// nonexistent input is ffmpeg's verdict (`Failed`), not a spawn failure.
    #[test]
    fn cancellation_and_input_failures_are_distinguished() {
        let dir = tempfile::tempdir().unwrap();
        let spec = EncodeJobSpec {
            input: dir.path().join("nothing.mp4"),
            output: dir.path().join("out.mp4"),
            params: TranscodeParams::new(
                "sha",
                preset("clip"),
                ENCODER_X264_FAST.to_string(),
                None,
                None,
            ),
            source_duration_s: None,
        };

        let cancelled = AtomicBool::new(true);
        assert!(matches!(
            run_encode(&spec, &cancelled, &mut |_| {}),
            Err(EncodeError::Cancelled)
        ));

        if !crate::media_tools::ffmpeg_available() {
            return;
        }
        let cancel = AtomicBool::new(false);
        match run_encode(&spec, &cancel, &mut |_| {}) {
            Err(EncodeError::Failed(detail)) => {
                assert!(detail.contains("ffmpeg exited"), "{detail}");
                assert!(
                    !detail.trim().ends_with(':'),
                    "the stderr tail is carried into the verdict: {detail}"
                );
            }
            other => panic!("expected a verdict on the input, got {other:?}"),
        }
    }

    /// A trimmed encode end to end, through the same `run_encode` the pool
    /// calls. `SMB_REPRO_INPUT` points it at a network path, which is the
    /// only place the input-open bug reproduces and so the only way to
    /// exercise the `cache:` retry for real; with no variable set it runs on
    /// a generated local source, which proves the retry gate does not fire
    /// on a healthy encode.
    #[test]
    fn a_trimmed_encode_succeeds_including_over_smb() {
        if !crate::media_tools::ffmpeg_available() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let input = match std::env::var("SMB_REPRO_INPUT") {
            Ok(path) => PathBuf::from(path),
            Err(_) => {
                let generated = dir.path().join("src.mp4");
                let made = std::process::Command::new(crate::media_tools::ffmpeg())
                    .args([
                        "-v",
                        "error",
                        "-f",
                        "lavfi",
                        "-i",
                        "testsrc=size=320x240:rate=10",
                    ])
                    .args(["-t", "3", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-y"])
                    .arg(&generated)
                    .status()
                    .map(|status| status.success())
                    .unwrap_or(false);
                if !made {
                    return;
                }
                generated
            }
        };

        let preset = preset("clip");
        let encoder = resolve_encoder(&preset, None, None);
        let output = dir.path().join("out.mp4");
        let spec = EncodeJobSpec {
            input,
            output: output.clone(),
            params: TranscodeParams::new("sha", preset, encoder, Some(50), Some(200)),
            source_duration_s: Some(3.0),
        };
        let mut fractions: Vec<Option<f32>> = Vec::new();
        run_encode(&spec, &AtomicBool::new(false), &mut |fraction| {
            fractions.push(fraction)
        })
        .expect("the trimmed encode produced an artifact");

        assert!(
            std::fs::metadata(&output)
                .map(|meta| meta.len())
                .unwrap_or(0)
                > 0,
            "the artifact has bytes"
        );
        // The sidecar is tailed on the retry path too, and removed whichever
        // attempt produced the file.
        assert!(!fractions.is_empty(), "progress was reported");
        assert!(!progress_path(&output).exists(), "the sidecar was removed");
    }
}
