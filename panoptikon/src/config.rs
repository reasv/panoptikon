use anyhow::{Context, Result};
use axum::http::Method;
use serde::Deserialize;
use serde::de::{self, SeqAccess, Visitor};
use std::sync::OnceLock;
use std::{collections::BTreeMap, env, fmt, path::PathBuf};

use crate::media_tools::transcode::presets::TranscodeProfileConfig;

pub const MAX_DB_NAME_LEN: usize = 64;
pub const MAX_USERNAME_LEN: usize = 64;
pub const CONFIG_PATH_ENV: &str = "PANOPTIKON_CONFIG_PATH";
pub const ROOT_ENV: &str = "PANOPTIKON_ROOT";

#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    pub server: ServerConfig,
    pub upstreams: UpstreamsConfig,
    /// Root folder for all persistent state (index DBs, user data DBs,
    /// thumbnails, logs). Default: `data`, relative to the working directory.
    #[serde(default = "default_data_folder")]
    pub data_folder: PathBuf,
    /// Default index DB name used when neither the request nor the policy
    /// picks one. Default: `default`.
    #[serde(default = "default_db_name")]
    pub index_db: String,
    /// Default user-data DB name used when neither the request nor the
    /// policy picks one. Default: `default`.
    #[serde(default = "default_db_name")]
    pub user_data_db: String,
    /// Read-only mode: strips write locks and skips startup migrations
    /// (Python-parity with the old READONLY env var). Default: false.
    #[serde(default)]
    pub readonly: bool,
    /// Scratch directory for extraction intermediates (video frames, rendered
    /// pages). Default: `data/tmp` — a literal, matching the old TEMP_DIR
    /// env default, deliberately NOT derived from `data_folder`.
    #[serde(default = "default_temp_dir")]
    pub temp_dir: PathBuf,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default)]
    pub open: OpenConfig,
    #[serde(default)]
    pub search: SearchConfig,
    #[serde(default)]
    pub jobs: JobsConfig,
    #[serde(default)]
    pub transcode: TranscodeConfig,
    #[serde(default)]
    pub rulesets: BTreeMap<String, RuleSetConfig>,
    #[serde(default)]
    pub policies: Vec<PolicyConfig>,
    #[serde(default)]
    pub inference_local: InferenceLocalConfig,
    /// Values load clamped rather than rejected, replayed by
    /// [`Settings::log_warnings`] once logging exists.
    #[serde(skip)]
    clamped: Vec<String>,
    /// An explicitly named config file (`--config` or
    /// `PANOPTIKON_CONFIG_PATH`) that does not exist, so the built-in
    /// defaults were loaded instead; replayed by [`Settings::log_warnings`].
    #[serde(skip)]
    missing_config: Option<PathBuf>,
}

fn default_data_folder() -> PathBuf {
    PathBuf::from("data")
}

fn default_db_name() -> String {
    "default".to_string()
}

fn default_temp_dir() -> PathBuf {
    PathBuf::from("data/tmp")
}

/// `[logging]`: console + file logging.
#[derive(Debug, Clone, Deserialize)]
pub struct LoggingConfig {
    /// Log file path. Absent: `<data_folder>/panoptikon.log`.
    /// Explicit empty string: file logging disabled (console only) — the
    /// same semantics the old `LOGS_FILE=""` had.
    #[serde(default)]
    pub file: Option<String>,
    /// Default level / tracing filter (e.g. "INFO", "DEBUG"). The RUST_LOG
    /// environment variable takes precedence when set — it is the standard
    /// tracing debug tool and supports per-module directives.
    #[serde(default = "default_log_level")]
    pub level: String,
}

fn default_log_level() -> String {
    "INFO".to_string()
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            file: None,
            level: default_log_level(),
        }
    }
}

/// `[open]`: custom commands for the local `/api/open/*` endpoints.
/// `{path}`, `{folder}`, and `{filename}` placeholders expand to the target
/// file's full path, parent directory, and file name. Absent: the
/// platform default (`start`/`open`/`xdg-open`, `explorer /select`, the
/// built-in native clipboard write, etc.).
/// An explicit empty string makes the endpoint a no-op.
///
/// The `*_program`/`*_args` forms need no quoting at all — each value becomes
/// one argv entry. In the shell (`*_command`) forms the executor supplies the
/// quoting: `file_command`/`folder_command` wrap each value in `"…"` (their
/// long-standing behaviour), and `clipboard_command` quotes each value for the
/// host shell, which means a `clipboard_command` template must not add quotes
/// of its own — the same rule Panoptikon Desktop's editor enforces for the
/// clipboard action it shares with the relay.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct OpenConfig {
    /// Executable for direct (non-shell) "open file" customization.
    #[serde(default)]
    pub file_program: Option<String>,
    /// Arguments passed directly to `file_program`.
    #[serde(default)]
    pub file_args: Vec<String>,
    /// Command template for "open file" (was the OPEN_FILE_COMMAND env var).
    #[serde(default)]
    pub file_command: Option<String>,
    /// Command template for "show in file manager" (was SHOW_IN_FM_COMMAND).
    #[serde(default)]
    pub folder_command: Option<String>,
    /// Executable for direct (non-shell) "show in folder" customization.
    #[serde(default)]
    pub folder_program: Option<String>,
    /// Arguments passed directly to `folder_program`.
    #[serde(default)]
    pub folder_args: Vec<String>,
    /// Executable for direct (non-shell) "copy file to clipboard"
    /// customization.
    #[serde(default)]
    pub clipboard_program: Option<String>,
    /// Arguments passed directly to `clipboard_program`.
    #[serde(default)]
    pub clipboard_args: Vec<String>,
    /// Command template for "copy file to clipboard". Absent: the built-in
    /// native clipboard write (`panoptikon-clipboard`).
    #[serde(default)]
    pub clipboard_command: Option<String>,
}

/// `[inference_local]`: the in-process inferio orchestrator (design doc §3).
/// When enabled the gateway serves `/api/inference/*` locally (spawning
/// Python worker processes on demand) instead of proxying to an upstream.
#[derive(Debug, Clone, Deserialize)]
pub struct InferenceLocalConfig {
    /// Serve inference locally instead of proxying. Default: false.
    #[serde(default)]
    pub enabled: bool,
    /// Python interpreter used to spawn workers. Default: auto-detect the
    /// managed venv (`python/.venv` relative to the working directory,
    /// falling back to the legacy root `.venv` of pre-restructure installs;
    /// `runtime/venv` when a `bundled` build runs from its extracted set —
    /// see `resources::py_source_mode`).
    #[serde(default)]
    pub python: Option<PathBuf>,
    /// Directories searched (in order) for impl-class modules; forwarded to
    /// workers in the spawn handshake. Empty (default) means the mode's
    /// built-in impl dir plus `inferio_custom` (dev:
    /// `["python/inferio/impl", "inferio_custom"]`).
    #[serde(default)]
    pub impl_dirs: Vec<PathBuf>,
    /// Registry TOML directories, built-in first. Empty (default) means the
    /// mode's built-in registry dir plus `config/inference` (dev:
    /// `["python/inferio/config", "config/inference"]`); this key is the
    /// only override (the old env fallbacks are gone).
    #[serde(default)]
    pub config_dirs: Vec<PathBuf>,
    /// Entries prepended to the workers' PYTHONPATH so the `inferio_worker`
    /// package resolves. Empty (default) means the mode's Python project
    /// dir (dev: `["python"]`).
    #[serde(default)]
    pub pythonpath: Vec<PathBuf>,
    /// Server-wide default batch cap when neither the request nor the
    /// registry expresses an opinion (Python's `MAX_COMBINED_BATCH`).
    #[serde(default = "default_inference_max_batch")]
    pub default_max_batch: u32,
    /// TTL sweeper period in seconds (Python: 10).
    #[serde(default = "default_inference_sweep_interval_secs")]
    pub sweep_interval_secs: u64,
    /// How many models may stream their weights into **one GPU** at a time;
    /// default 1, and 0 is read as 1. See docs/inferio-worker-protocol.md.
    #[serde(default = "default_max_concurrent_loads")]
    pub max_concurrent_loads: usize,
    /// First window of the per-model load-failure cooldown, in seconds, which
    /// doubles per consecutive failure. Default 2; **0 disables it**.
    #[serde(default = "default_load_failure_cooldown_secs")]
    pub load_failure_cooldown_secs: u64,
    /// Ceiling on that window, in seconds. Default: 300.
    #[serde(default = "default_load_failure_cooldown_max_secs")]
    pub load_failure_cooldown_max_secs: u64,
    /// Optional worker lifecycle deadline overrides (protocol doc defaults:
    /// handshake 30 s, load 600 s, unload grace 10 s, terminate grace 5 s).
    /// The unload grace also bounds how long an unload waits for in-flight
    /// predicts before killing their workers (predict itself has no
    /// deadline; this is what lets a wedged GPU worker be reclaimed).
    #[serde(default)]
    pub handshake_secs: Option<u64>,
    #[serde(default)]
    pub load_secs: Option<u64>,
    #[serde(default)]
    pub unload_grace_secs: Option<u64>,
    #[serde(default)]
    pub terminate_grace_secs: Option<u64>,
    /// Listen port override for the `inferio` subcommand only (the full
    /// gateway always serves inference on its own `server.port`). Default:
    /// `server.port`.
    #[serde(default)]
    pub port: Option<u16>,
    /// Prewarm pool policy (design §8: one parked, `prepare()`-warmed worker
    /// per impl class; no TTL by design).
    #[serde(default)]
    pub prewarm: PrewarmSettings,
    /// `[inference_local.vram]`: the per-GPU admission budget levers.
    #[serde(default)]
    pub vram: VramConfig,
    /// `[inference_local.python_env]`: managed-venv policy for
    /// `panoptikon setup` (accelerator choice, startup auto-setup).
    #[serde(default)]
    pub python_env: PythonEnvConfig,
}

/// `[inference_local.python_env]`: how the binary manages the Python
/// inference environment. Only ever applies to the managed venv
/// (`python/.venv` in the dev layout, `runtime/venv` in extracted bundled
/// mode) — a user-configured `[inference_local].python` interpreter is
/// never touched (setup refuses to operate on any other path).
#[derive(Debug, Clone, Deserialize)]
pub struct PythonEnvConfig {
    /// Accelerator for the locked sync: "auto" (default), "cuda", "rocm",
    /// "mps" or "cpu".
    #[serde(default)]
    pub accelerator: Accelerator,
    /// Run `panoptikon setup` automatically at startup (gateway and
    /// `inferio` modes) when `[inference_local]` is enabled, no explicit
    /// `python` interpreter is configured, and the managed interpreter does
    /// not exist yet. Default: true.
    #[serde(default = "default_true")]
    pub auto_setup: bool,
}

impl Default for PythonEnvConfig {
    fn default() -> Self {
        Self {
            accelerator: Accelerator::Auto,
            auto_setup: true,
        }
    }
}

/// Accelerator selection for the managed Python environment. Shared between
/// the config (`[inference_local.python_env] accelerator`) and the
/// `panoptikon setup --accelerator` CLI flag.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Accelerator {
    /// Detect at setup time: CUDA if an NVIDIA driver is present, ROCm on
    /// Linux with a ROCm install, MPS on Apple Silicon, otherwise CPU.
    #[default]
    Auto,
    Cuda,
    Rocm,
    Cpu,
    /// Apple Silicon's Metal backend (installs the same wheels as `cpu`).
    Mps,
}

/// `[inference_local.prewarm]` (design §8, policy decided 2026-07-05).
#[derive(Debug, Clone, Deserialize)]
pub struct PrewarmSettings {
    /// Master switch for the whole prewarm pool. Default: true.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Lazy warm: after a model of class C loads, keep one warm C worker for
    /// next time (respawn-on-claim), unless the request carried
    /// `prewarm=false`. Default: true.
    #[serde(default = "default_true")]
    pub lazy: bool,
    /// Impl classes warmed unconditionally at startup — the only eager
    /// mechanism available to the standalone `inferio` subcommand, which may
    /// have no index DBs. Default: empty.
    #[serde(default)]
    pub always_warm: Vec<String>,
}

/// Widest honoured `[inference_local.vram] margin` (withhold other processes'
/// usage once more). Larger values are clamped at load, not rejected, so an
/// upgrade never stops a server over a value that loaded before.
pub const MAX_VRAM_MARGIN: f64 = 1.0;

/// What a larger batch size has to gain before it is kept.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BatchSizing {
    /// 5 % per doubling on a GPU, 15 % where models share the RAM with
    /// everything else. A test runs at most twice the current size.
    #[default]
    Balanced,
    /// 2 % per doubling, on every device.
    Throughput,
}

/// `[inference_local.vram]`: how much of each GPU the orchestrator may admit
/// work into. See panoptikon/README.md "VRAM budgets".
#[derive(Debug, Clone, Default, Deserialize)]
pub struct VramConfig {
    /// Headroom over other processes' usage; default 0.10, but absent is not
    /// the same as a written `0.10` (see panoptikon/README.md).
    #[serde(default)]
    pub margin: Option<f64>,
    /// Fraction of capacity used for admission. Physical usage can exceed it.
    #[serde(default)]
    pub cap_fraction: Option<f64>,
    /// The throughput knee's bucket-dispersion band; absent takes the default
    /// for the device kind.
    #[serde(default)]
    pub knee_max_bucket_dispersion: Option<f64>,
    #[serde(default)]
    pub batch_sizing: BatchSizing,
    /// Per-GPU overrides keyed by GPU UUID; absent keys inherit. A server-wide
    /// `cap_fraction` cannot be turned off for one GPU (TOML has no `null`).
    #[serde(default)]
    pub gpu: BTreeMap<String, VramOverride>,
}

/// One GPU's overrides of `[inference_local.vram]`; absent fields inherit.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct VramOverride {
    #[serde(default)]
    pub margin: Option<f64>,
    #[serde(default)]
    pub cap_fraction: Option<f64>,
    #[serde(default)]
    pub knee_max_bucket_dispersion: Option<f64>,
    #[serde(default)]
    pub batch_sizing: Option<BatchSizing>,
}

impl VramConfig {
    /// One GPU's overrides. UUID matching ignores case but is otherwise exact.
    fn overrides(&self, uuid: &str) -> Option<&VramOverride> {
        self.gpu.get(uuid).or_else(|| {
            self.gpu
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(uuid))
                .map(|(_, value)| value)
        })
    }

    pub fn batch_sizing_for(&self, uuid: &str) -> BatchSizing {
        let own = self.overrides(uuid).and_then(|over| over.batch_sizing);
        own.unwrap_or(self.batch_sizing)
    }

    /// The `(margin, cap_fraction, knee_max_bucket_dispersion)` for one GPU.
    pub fn for_gpu(&self, uuid: &str) -> (Option<f64>, Option<f64>, Option<f64>) {
        match self.overrides(uuid) {
            Some(over) => (
                over.margin.or(self.margin),
                over.cap_fraction.or(self.cap_fraction),
                over.knee_max_bucket_dispersion
                    .or(self.knee_max_bucket_dispersion),
            ),
            None => (
                self.margin,
                self.cap_fraction,
                self.knee_max_bucket_dispersion,
            ),
        }
    }
}

fn default_true() -> bool {
    true
}

impl Default for PrewarmSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            lazy: true,
            always_warm: Vec::new(),
        }
    }
}

fn default_inference_max_batch() -> u32 {
    32
}

fn default_inference_sweep_interval_secs() -> u64 {
    10
}

fn default_max_concurrent_loads() -> usize {
    1
}

fn default_load_failure_cooldown_secs() -> u64 {
    2
}

fn default_load_failure_cooldown_max_secs() -> u64 {
    300
}

impl Default for InferenceLocalConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            python: None,
            impl_dirs: Vec::new(),
            config_dirs: Vec::new(),
            pythonpath: Vec::new(),
            default_max_batch: default_inference_max_batch(),
            sweep_interval_secs: default_inference_sweep_interval_secs(),
            max_concurrent_loads: default_max_concurrent_loads(),
            load_failure_cooldown_secs: default_load_failure_cooldown_secs(),
            load_failure_cooldown_max_secs: default_load_failure_cooldown_max_secs(),
            handshake_secs: None,
            load_secs: None,
            unload_grace_secs: None,
            terminate_grace_secs: None,
            port: None,
            prewarm: PrewarmSettings::default(),
            vram: VramConfig::default(),
            python_env: PythonEnvConfig::default(),
        }
    }
}

impl InferenceLocalConfig {
    /// The worker interpreter: configured path (explicit config always
    /// wins) or the mode's managed venv default — `python/.venv` in the dev
    /// layout (falling back to the legacy root `.venv` of pre-restructure
    /// installs), `runtime/venv` when a `bundled` build runs from its
    /// extracted source set.
    pub fn resolved_python(&self) -> PathBuf {
        self.python.clone().unwrap_or_else(|| {
            crate::resources::default_worker_python(crate::resources::py_source_mode())
        })
    }

    /// Impl-class search dirs, defaulted and absolutized (the worker
    /// handshake forwards them verbatim; workers skip missing dirs).
    ///
    /// Empty (default) means the mode's built-in impl dir plus
    /// `inferio_custom` — `[inference_local].impl_dirs` is the only way to
    /// change this. Note there is no local-mode analogue of
    /// `INFERIO_ALLOW_BUILT_IN_OVERRIDE`: dirs are searched in order
    /// (built-ins first, customs later) and the first module providing a
    /// matching `name()` wins.
    pub fn resolved_impl_dirs(&self) -> Vec<PathBuf> {
        let dirs = if self.impl_dirs.is_empty() {
            crate::resources::default_impl_dirs(crate::resources::py_source_mode())
        } else {
            self.impl_dirs.clone()
        };
        dirs.into_iter().map(absolutize).collect()
    }

    /// PYTHONPATH prepends for workers, defaulted and absolutized.
    pub fn resolved_pythonpath(&self) -> Vec<PathBuf> {
        let dirs = if self.pythonpath.is_empty() {
            crate::resources::default_pythonpath(crate::resources::py_source_mode())
        } else {
            self.pythonpath.clone()
        };
        dirs.into_iter().map(absolutize).collect()
    }
}

/// Best-effort absolutization against the current working directory (keeps
/// the path as-is if the CWD cannot be resolved).
fn absolutize(path: PathBuf) -> PathBuf {
    std::path::absolute(&path).unwrap_or(path)
}

/// Host-resource limits for extraction jobs. These describe the machine the
/// gateway runs on (unlike the per-index-DB SystemConfig, which describes
/// what to run): all index DBs share the same process memory and I/O.
#[derive(Debug, Clone, Deserialize)]
pub struct JobsConfig {
    /// Concurrent input loaders (decode processes and file reads). Bounds
    /// load-phase memory to roughly this many unmeasured items and doubles
    /// as an I/O-politeness cap for network mounts.
    #[serde(default = "default_loader_concurrency")]
    pub loader_concurrency: usize,
    /// Cap on loaded-but-unfinished intermediate input data (frames, audio,
    /// rendered pages) held in memory across in-flight items. A single item
    /// larger than the whole budget still runs, but alone.
    #[serde(default = "default_intermediate_data_budget_mb")]
    pub intermediate_data_budget_mb: u64,
    /// When true, incomplete extraction jobs found at job start are deleted
    /// (with their data, via cascade) instead of being marked failed.
    /// Python parity: the ATOMIC_EXTRACTION_JOBS env var. Default: false.
    #[serde(default)]
    pub atomic_extraction_jobs: bool,
    /// Per-image decode allocation ceiling in MiB, applied everywhere the
    /// gateway decodes an image (scan metadata/thumbnails/blurhash,
    /// extraction slicing). Image formats are detected by content sniffing
    /// with the image crate's built-in 512 MiB cap replaced by this one, so
    /// this is the only guard against decompression bombs; legitimate very
    /// large images (20k x 20k collages) must fit under it. 0 = unlimited.
    /// Default: 8192 (8 GiB).
    #[serde(default = "default_image_decode_memory_limit_mb")]
    pub image_decode_memory_limit_mb: u64,
    /// Explicit ffmpeg executable for video/audio processing. Default:
    /// the managed venv's static-ffmpeg binaries, then `ffmpeg` from PATH
    /// (see `media_tools`).
    #[serde(default)]
    pub ffmpeg: Option<PathBuf>,
    /// Explicit ffprobe executable; same default chain as `ffmpeg`.
    #[serde(default)]
    pub ffprobe: Option<PathBuf>,
    /// Explicit pdfium dynamic library path (file or containing directory)
    /// for PDF thumbnails/extraction. Default: the executable's directory,
    /// the working directory, then the system library. Empty string = unset
    /// (the shipped configs template this as `${PDFIUM_PATH:-}`).
    #[serde(default)]
    pub pdfium: Option<PathBuf>,
    /// Explicit Chromium-family browser executable for headless HTML
    /// thumbnails. Default: well-known Edge/Chrome/Chromium install paths.
    /// Empty string = unset (templated as `${HTML_RENDERER_PATH:-}`).
    #[serde(default)]
    pub html_renderer: Option<PathBuf>,
    /// Extra command-line arguments appended to the headless browser
    /// invocation for HTML thumbnails (before the target URL). Default:
    /// empty. Containers running the browser as a non-root user set this to
    /// ["--no-sandbox"], which Chromium requires when its sandbox cannot be
    /// used.
    #[serde(default)]
    pub html_renderer_args: Vec<String>,
    /// Explicit TTF/OTF font file for thumbnail text labels. Default:
    /// host discovery via fontconfig (`fc-match`), `XDG_DATA_DIRS` /
    /// profile share trees, then classic FHS paths (Segoe UI / Arial /
    /// DejaVu). Empty string = unset (templated as `${PANOPTIKON_FONT:-}`).
    #[serde(default)]
    pub thumbnail_font: Option<PathBuf>,
}

fn default_loader_concurrency() -> usize {
    8
}

fn default_intermediate_data_budget_mb() -> u64 {
    // At most two encoded windows on a small gateway. An explicit [jobs]
    // budget bypasses this default, including values above the default cap.
    (2 * crate::inferio::dispatch::max_window_bytes() as u64 / (1024 * 1024)).min(1024)
}

fn default_image_decode_memory_limit_mb() -> u64 {
    8192
}

impl Default for JobsConfig {
    fn default() -> Self {
        Self {
            loader_concurrency: default_loader_concurrency(),
            intermediate_data_budget_mb: default_intermediate_data_budget_mb(),
            atomic_extraction_jobs: false,
            image_decode_memory_limit_mb: default_image_decode_memory_limit_mb(),
            ffmpeg: None,
            ffprobe: None,
            pdfium: None,
            html_renderer: None,
            html_renderer_args: Vec::new(),
            thumbnail_font: None,
        }
    }
}

/// `[transcode]`: backend video transcoding
/// (docs/video-transcoding-design.md). Host-level like `[jobs]`: the encoders
/// and the artifact cache are properties of the machine, not of an index
/// database, so nothing here is per-DB.
#[derive(Debug, Clone, Deserialize)]
pub struct TranscodeConfig {
    /// Concurrent ffmpeg transcodes. Bounds both CPU and the hardware
    /// encoder's own session limit; transcodes run outside the (strictly
    /// serial) job queue, so this is their only bound.
    #[serde(default = "default_transcode_max_concurrent_jobs")]
    pub max_concurrent_jobs: usize,
    /// Artifact cache directory. Absent — or the empty string, which is what
    /// a `${VAR:-}` template substitutes to — means
    /// `<data_folder>/transcode-cache`.
    #[serde(default)]
    pub cache_dir: Option<PathBuf>,
    /// Byte budget for the artifact cache, in megabytes. Runtime-adjustable
    /// via `PUT /api/video/cache`; this value is what the cache starts with
    /// (and returns to) at process startup.
    #[serde(default = "default_transcode_cache_size_mb")]
    pub cache_size_mb: u64,
    /// Ceiling on the artifact cache budget, in megabytes. Bounds both
    /// `cache_size_mb` and the runtime resize endpoint.
    #[serde(default = "default_transcode_cache_size_max_mb")]
    pub cache_size_max_mb: u64,
    /// Hardware encoder policy for the fast channel: `"auto"` probes,
    /// `"off"` always uses libx264, or name one candidate encoder (either
    /// spelling, `nvenc` or `h264_nvenc`).
    #[serde(default = "default_transcode_hwaccel")]
    pub hwaccel: String,
    /// Whether grid and filmstrip hover previews may request the `preview`
    /// rendition: `"on"`, `"off"`, or `"auto"` — on only where the hardware
    /// H.264 encoder probe validated one, since a software encode of every
    /// cell the pointer crosses is a CPU bill the host did not ask for.
    ///
    /// Only the *re-encode* rung. The two cheaper rungs — playing the
    /// original, and remuxing its first seconds with `preview-trim` — need no
    /// encoder and are governed by [`Self::hover_preview_max_bytes`] instead;
    /// a policy that wants none of them sets `[policies.client] hover_preview
    /// = false`, which denies all three.
    #[serde(default = "default_transcode_hover_preview")]
    pub hover_preview: String,
    /// The byte cap that picks a hover preview's rung, published to clients on
    /// `/api/client-config`. A video at or under it is played from its own
    /// file; over it, the client asks for the first 16 s — remuxed when the
    /// estimated slice fits under the cap, re-encoded otherwise. A video of
    /// 16 s or less has no shorter slice to estimate, so over the cap it is
    /// always re-encoded.
    ///
    /// It exists because `preload="none"` does not bound what a browser
    /// fetches: Chromium answers one open-ended range and buffers as far
    /// ahead as it likes — measured at 9.9 MB of a 15.7 MB file for a single
    /// three-second hover, which over a network mount is the whole cost of
    /// the feature.
    #[serde(default = "default_hover_preview_max_bytes")]
    pub hover_preview_max_bytes: u64,
    /// Encoding profiles. Absent means the built-in presets; an explicit
    /// empty table means none at all; entries are merged by name over the
    /// built-ins (the `[vector_quants]` tri-state).
    #[serde(default)]
    pub profiles: Option<BTreeMap<String, TranscodeProfileConfig>>,
    /// Maximum items in one animated-mosaic composition.
    #[serde(default = "default_max_mosaic_inputs")]
    pub max_mosaic_inputs: usize,
    /// Admission-time ceiling on the memory a mosaic's loop buffers may need.
    #[serde(default = "default_max_mosaic_loop_mb")]
    pub max_mosaic_loop_mb: u64,
    /// Hard cap on animated-image (WebP/AVIF) output length; those decode
    /// entirely into memory in the browser.
    #[serde(default = "default_max_animated_image_seconds")]
    pub max_animated_image_seconds: u64,
    /// Hard cap on real video output length.
    #[serde(default = "default_max_output_seconds")]
    pub max_output_seconds: u64,
    /// Compositions with more inputs than this are dispatched exclusively
    /// (nothing else runs alongside them).
    #[serde(default = "default_compose_light_threshold")]
    pub compose_light_threshold: usize,
}

fn default_transcode_max_concurrent_jobs() -> usize {
    1
}

fn default_transcode_cache_size_mb() -> u64 {
    8192
}

fn default_transcode_cache_size_max_mb() -> u64 {
    262_144
}

fn default_transcode_hwaccel() -> String {
    "auto".to_string()
}

fn default_transcode_hover_preview() -> String {
    "auto".to_string()
}

/// 16 MiB: a couple of seconds of a 4K stream, a whole short clip, and far
/// less than the 9.9 MB a single hover was measured pulling off a 15.7 MB
/// file before the cap existed.
fn default_hover_preview_max_bytes() -> u64 {
    16 * 1024 * 1024
}

fn default_max_mosaic_inputs() -> usize {
    12
}

fn default_max_mosaic_loop_mb() -> u64 {
    512
}

fn default_max_animated_image_seconds() -> u64 {
    30
}

fn default_max_output_seconds() -> u64 {
    300
}

fn default_compose_light_threshold() -> usize {
    2
}

impl Default for TranscodeConfig {
    fn default() -> Self {
        Self {
            max_concurrent_jobs: default_transcode_max_concurrent_jobs(),
            cache_dir: None,
            cache_size_mb: default_transcode_cache_size_mb(),
            cache_size_max_mb: default_transcode_cache_size_max_mb(),
            hwaccel: default_transcode_hwaccel(),
            hover_preview: default_transcode_hover_preview(),
            hover_preview_max_bytes: default_hover_preview_max_bytes(),
            profiles: None,
            max_mosaic_inputs: default_max_mosaic_inputs(),
            max_mosaic_loop_mb: default_max_mosaic_loop_mb(),
            max_animated_image_seconds: default_max_animated_image_seconds(),
            max_output_seconds: default_max_output_seconds(),
            compose_light_threshold: default_compose_light_threshold(),
        }
    }
}

impl TranscodeConfig {
    /// The artifact cache directory, defaulted against the data folder.
    pub(crate) fn resolved_cache_dir(&self) -> PathBuf {
        self.cache_dir
            .clone()
            .unwrap_or_else(|| runtime().data_folder.join("transcode-cache"))
    }
}

/// Process-global copy of the config values needed deep inside code that has
/// no `Settings` handle (DB path resolution, job helpers, the open API).
/// Installed exactly once by `main` right after config load; the defaults
/// (matching the shipped config defaults) apply if nothing was installed.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub data_folder: PathBuf,
    pub index_db: String,
    pub user_data_db: String,
    pub readonly: bool,
    pub temp_dir: PathBuf,
    pub atomic_extraction_jobs: bool,
    pub image_decode_memory_limit_mb: u64,
    pub open: OpenConfig,
    pub ffmpeg: Option<PathBuf>,
    pub ffprobe: Option<PathBuf>,
    pub pdfium: Option<PathBuf>,
    pub html_renderer: Option<PathBuf>,
    pub html_renderer_args: Vec<String>,
    pub thumbnail_font: Option<PathBuf>,
    /// The venv interpreter `media_tools` probes for static-ffmpeg —
    /// the same one that runs inference workers.
    pub venv_python: PathBuf,
    /// Carried whole: the transcode worker pool and the artifact cache live
    /// far from any `Settings` handle.
    pub transcode: TranscodeConfig,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            data_folder: default_data_folder(),
            index_db: default_db_name(),
            user_data_db: default_db_name(),
            readonly: false,
            temp_dir: default_temp_dir(),
            atomic_extraction_jobs: false,
            image_decode_memory_limit_mb: default_image_decode_memory_limit_mb(),
            open: OpenConfig::default(),
            ffmpeg: None,
            ffprobe: None,
            pdfium: None,
            html_renderer: None,
            html_renderer_args: Vec::new(),
            thumbnail_font: None,
            venv_python: crate::resources::default_worker_python(crate::resources::py_source_mode()),
            transcode: TranscodeConfig::default(),
        }
    }
}

static RUNTIME: OnceLock<RuntimeConfig> = OnceLock::new();

/// Install the process-global runtime config. Called once from `main` after
/// `Settings::load`; a second call is a programming error.
pub fn install_runtime(settings: &Settings) {
    RUNTIME
        .set(settings.runtime_config())
        .expect("runtime config installed twice");
}

/// The process-global runtime config.
///
/// Outside tests this **panics** when called before [`install_runtime`]:
/// silently locking in defaults here would make a future pre-install call
/// site read the wrong config and then blow up `install_runtime` with a
/// misleading "installed twice" — fail at the actual offender instead.
pub(crate) fn runtime() -> &'static RuntimeConfig {
    #[cfg(test)]
    {
        // Tests must never touch ./data: default the data folder to the
        // shared per-process temp root instead. Tests that need the data
        // dir serialize through test_utils::test_data_dir, which installs
        // this same root explicitly.
        RUNTIME.get_or_init(|| RuntimeConfig {
            data_folder: crate::test_utils::test_data_root().to_path_buf(),
            ..RuntimeConfig::default()
        })
    }
    #[cfg(not(test))]
    {
        RUNTIME.get().expect(
            "runtime config accessed before install: call config::install_runtime \
             right after Settings::load (main does this before anything else runs)",
        )
    }
}

#[cfg(test)]
pub(crate) fn install_runtime_for_tests(config: RuntimeConfig) -> &'static RuntimeConfig {
    let _ = RUNTIME.set(config);
    runtime()
}

impl Settings {
    /// The [`RuntimeConfig`] slice of these settings.
    pub fn runtime_config(&self) -> RuntimeConfig {
        RuntimeConfig {
            data_folder: self.data_folder.clone(),
            index_db: self.index_db.clone(),
            user_data_db: self.user_data_db.clone(),
            readonly: self.readonly,
            temp_dir: self.temp_dir.clone(),
            atomic_extraction_jobs: self.jobs.atomic_extraction_jobs,
            image_decode_memory_limit_mb: self.jobs.image_decode_memory_limit_mb,
            open: self.open.clone(),
            ffmpeg: self.jobs.ffmpeg.clone(),
            ffprobe: self.jobs.ffprobe.clone(),
            pdfium: self.jobs.pdfium.clone(),
            html_renderer: self.jobs.html_renderer.clone(),
            html_renderer_args: self.jobs.html_renderer_args.clone(),
            thumbnail_font: self.jobs.thumbnail_font.clone(),
            venv_python: self.inference_local.resolved_python(),
            transcode: self.transcode.clone(),
        }
    }
}

/// Name of the primary listener endpoint (`server.host`/`server.port`).
/// Extra `[[server.endpoints]]` entries may not reuse it, and policies can
/// reference it in `match.endpoints` to target the primary listener.
pub const PRIMARY_ENDPOINT: &str = "default";

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub trust_forwarded_headers: bool,
    /// Hex-encoded 256-bit HMAC key for policy tokens (the
    /// `x-panoptikon-policy` header injected on UI-bound proxied requests —
    /// see `policy_token.rs`). Default: a fresh random key per gateway
    /// boot, which is right for every single-gateway deployment. Setting it
    /// is niche: only multi-gateway setups where one gateway's tokens must
    /// verify on another (e.g. the UI upstream is reached through a second
    /// gateway) need a shared, configured key. Env-templatable like every
    /// string value (`policy_token_key = "${POLICY_TOKEN_KEY}"`).
    #[serde(default)]
    pub policy_token_key: Option<String>,
    /// Extra named listener endpoints besides the primary `host`/`port`
    /// (which is always the endpoint named "default"). Every listener serves
    /// the identical routes; the difference is that policies can match on
    /// the endpoint a request arrived on via `[policies.match] endpoints`.
    #[serde(default)]
    pub endpoints: Vec<EndpointConfig>,
    /// Check GitHub for a newer release on startup and log a notice if one
    /// exists (best-effort, non-blocking, no telemetry — a single anonymous
    /// GET of the public release manifest). Default: true.
    #[serde(default = "default_true")]
    pub check_for_updates: bool,
}

/// `[[server.endpoints]]`: an extra named listener. Unlike host matching,
/// the endpoint identity comes from the TCP listener that accepted the
/// connection, so request headers cannot influence it.
#[derive(Debug, Clone, Deserialize)]
pub struct EndpointConfig {
    pub name: String,
    /// Bind host. Default: `server.host`.
    #[serde(default)]
    pub host: Option<String>,
    pub port: u16,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpstreamsConfig {
    pub ui: UiUpstreamConfig,
    pub api: UpstreamConfig,
    #[serde(default)]
    pub inference: Vec<InferenceEndpointConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpstreamConfig {
    pub base_url: String,
    #[serde(default)]
    pub local: bool,
}

/// `[upstreams.ui]`: where the Next.js frontend lives. With `local = true`
/// the gateway also *runs* it: npm install / `next build` when stale, then
/// a supervised `next start` bound to the host/port parsed from `base_url`
/// (single source of truth — the proxy keeps using `base_url` unchanged).
#[derive(Debug, Clone, Deserialize)]
pub struct UiUpstreamConfig {
    pub base_url: String,
    /// Spawn and supervise the production UI server. Default: false.
    #[serde(default)]
    pub local: bool,
    /// Path to the panoptikon-ui checkout (the user manages the clone).
    /// Required when `local = true`; relative paths resolve against CWD.
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Explicit node binary. Default resolution: the repo venv's
    /// nodejs-wheel node, then `node` from PATH (see `ui::resolve_node`).
    #[serde(default)]
    pub node: Option<PathBuf>,
    /// When to run `next build`. Default: auto (build-staleness check).
    #[serde(default)]
    pub build: UiBuildPolicy,
    /// Which listener the supervised UI server calls back into
    /// (`PANOPTIKON_API_URL`), by endpoint name. Default: the primary
    /// listener, which is what every single-listener deployment wants.
    ///
    /// It matters on a multi-listener deployment whose policies differ.
    /// Server-rendered pages reach the API through this URL, and the policy
    /// they act under is normally decided by the `x-panoptikon-policy` token
    /// the gateway minted for the browser request that triggered the render.
    /// A token that is absent, expired, or unverifiable is ignored and
    /// selection falls back to the listener the SSR connected on — so this
    /// endpoint's policy is the SSR fail-open, and it should name the most
    /// restricted listener. Without this key the fail-open was whichever
    /// policy the primary listener carries, and the only way to change it
    /// was to make the restricted listener primary — which collides with the
    /// synthesized loopback inference upstream, that requires the *primary*
    /// listener to permit `/api/inference/*` (see
    /// `validate_loopback_inference_policy`).
    #[serde(default)]
    pub api_endpoint: Option<String>,
}

/// `[upstreams.ui].build`: `next build` policy for local UI mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UiBuildPolicy {
    /// Build when `.next/BUILD_ID` is missing or older than the checkout's
    /// latest git commit (ported from the legacy Python searchui router).
    #[default]
    Auto,
    /// Build on every startup.
    Always,
    /// Never build; `next start` fails visibly if there is no build.
    Never,
}

impl UiUpstreamConfig {
    /// The host/port the spawned `next start` binds to, parsed from
    /// `base_url`. Local mode requires a plain loopback `http://host:port`
    /// URL: the gateway proxies to that same URL, so a path/query or a
    /// non-loopback host means the config cannot describe a server this
    /// process spawns on this machine.
    pub fn local_bind_addr(&self) -> Result<(String, u16)> {
        let parsed = url::Url::parse(&self.base_url).with_context(|| {
            format!(
                "upstreams.ui.base_url '{}' is not a valid URL",
                self.base_url
            )
        })?;
        let describe = |problem: &str| {
            format!(
                "upstreams.ui.local = true requires base_url to be a plain loopback \
                 http://host:port URL (it doubles as the spawned UI server's bind \
                 address), but '{}' {problem}",
                self.base_url
            )
        };
        if parsed.scheme() != "http" {
            anyhow::bail!(describe("does not use the http scheme"));
        }
        if !matches!(parsed.path(), "" | "/") || parsed.query().is_some() {
            anyhow::bail!(describe("has a path or query"));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            anyhow::bail!(describe("has userinfo"));
        }
        let host = match parsed.host() {
            Some(url::Host::Domain(domain)) => domain.to_string(),
            Some(url::Host::Ipv4(addr)) => addr.to_string(),
            Some(url::Host::Ipv6(addr)) => addr.to_string(),
            None => anyhow::bail!(describe("has no host")),
        };
        let loopback = host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .map(|ip| ip.is_loopback())
                .unwrap_or(false);
        if !loopback {
            anyhow::bail!(describe("has a non-loopback host"));
        }
        let port = parsed
            .port_or_known_default()
            .expect("http URLs always have a known default port");
        Ok((host, port))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct InferenceEndpointConfig {
    pub base_url: String,
    #[serde(default = "default_inference_weight")]
    pub weight: f64,
    #[serde(default = "default_inference_use_for_jobs")]
    pub use_for_jobs: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SearchConfig {
    #[serde(default = "default_embedding_cache_size")]
    pub embedding_cache_size: usize,
    /// Byte budget for the search result cache, in megabytes. `0` disables
    /// it. Runtime-adjustable via `PUT /api/search/cache`; this value is
    /// what the cache starts with (and returns to) at process startup.
    #[serde(default = "default_search_cache_size_mb")]
    pub cache_size_mb: usize,
    /// Ceiling on the search result cache budget, in megabytes. Bounds both
    /// `cache_size_mb` and the runtime resize endpoint (which is reachable
    /// by any client on any listener). Not exposed in the Desktop app.
    #[serde(default = "default_search_cache_size_max_mb")]
    pub cache_size_max_mb: usize,
}

fn default_embedding_cache_size() -> usize {
    1024
}

fn default_search_cache_size_mb() -> usize {
    128
}

fn default_search_cache_size_max_mb() -> usize {
    65_536
}

fn default_inference_weight() -> f64 {
    1.0
}

fn default_inference_use_for_jobs() -> bool {
    true
}

impl Default for SearchConfig {
    fn default() -> Self {
        Self {
            embedding_cache_size: default_embedding_cache_size(),
            cache_size_mb: default_search_cache_size_mb(),
            cache_size_max_mb: default_search_cache_size_max_mb(),
        }
    }
}
#[derive(Debug, Clone, Deserialize)]
pub struct RuleSetConfig {
    #[serde(default)]
    pub allow_all: bool,
    #[serde(default)]
    pub allow: Vec<RuleConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuleConfig {
    pub methods: MethodsSpec,
    pub path: Option<String>,
    pub path_prefix: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PolicyConfig {
    pub name: String,
    #[serde(default)]
    pub ruleset: Option<String>,
    #[serde(rename = "match")]
    pub match_rule: PolicyMatch,
    pub index_db: DbPolicy,
    pub user_data_db: DbPolicy,
    #[serde(default)]
    pub identity: Option<IdentityConfig>,
    /// Whether requests under this policy may use the search result cache.
    /// Enforced by the gateway (unlike the free-form `client` table below);
    /// dev policies set it to false to benchmark real query speed.
    #[serde(default = "default_search_cache")]
    pub search_cache: bool,
    /// `[policies.client]`: free-form table returned verbatim as the
    /// `client` object of `GET /api/client-config`. It is primarily
    /// per-policy UI configuration; `relay_enabled` is also enforced by the
    /// gateway's pairing bootstrap endpoints.
    /// Recognized-by-convention keys (documented, not enforced):
    /// `search_throttle_ms`, `disable_backend_open`, `relay_enabled`,
    /// `transcode_presets`, `hover_preview`.
    /// Default: empty object (`relay_enabled` therefore defaults true).
    #[serde(default = "default_client_table")]
    pub client: serde_json::Value,
}

pub(crate) fn default_client_table() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

pub(crate) fn default_search_cache() -> bool {
    true
}

/// `[policies.match]`: which requests a policy applies to. `hosts` matches
/// the effective Host (header-derived, spoofable by clients that can set
/// headers); `endpoints` matches the name of the listener endpoint the
/// connection arrived on (physical, header-independent). An empty list
/// means "any"; when both are non-empty, both must match. At least one of
/// the two must be non-empty. Policies are checked in order and the first
/// match wins, so endpoint-scoped policies belong before broad host ones.
#[derive(Debug, Clone, Deserialize)]
pub struct PolicyMatch {
    #[serde(default)]
    pub hosts: Vec<String>,
    #[serde(default)]
    pub endpoints: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IdentityConfig {
    pub user_header: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DbPolicy {
    pub default: String,
    pub allow: AllowList,
    #[serde(default)]
    pub tenant_default: Option<String>,
    #[serde(default)]
    pub tenant_prefix_template: Option<String>,
}

#[derive(Debug, Clone)]
pub enum AllowList {
    All,
    List(Vec<String>),
}

impl AllowList {
    pub fn is_all(&self) -> bool {
        matches!(self, AllowList::All)
    }

    pub fn allows(&self, value: &str) -> bool {
        match self {
            AllowList::All => true,
            AllowList::List(items) => items.iter().any(|item| item == value),
        }
    }
}

#[derive(Debug, Clone)]
pub enum MethodsSpec {
    All,
    List(Vec<Method>),
}

impl MethodsSpec {
    pub fn allows(&self, method: &Method) -> bool {
        match self {
            MethodsSpec::All => true,
            MethodsSpec::List(items) => items.iter().any(|item| item == method),
        }
    }
}

impl Settings {
    pub fn load(config_path: Option<PathBuf>) -> Result<Self> {
        match config_path {
            Some(path) => Self::load_file(path, true),
            None => Self::load_file(default_config_path()?, false),
        }
    }

    /// `explicit`: the path was asked for rather than defaulted, so its
    /// absence is reported once logging is up.
    fn load_file(config_path: PathBuf, explicit: bool) -> Result<Self> {
        let mut builder = config::Config::builder()
            .set_default("server.host", "127.0.0.1")?
            .set_default("server.port", 6342)?
            .set_default("server.trust_forwarded_headers", false)?
            .set_default("upstreams.ui.base_url", "http://127.0.0.1:6340")?
            .set_default("upstreams.api.base_url", "http://127.0.0.1:6342")?
            .set_default(
                "search.embedding_cache_size",
                default_embedding_cache_size() as i64,
            )?
            .set_default(
                "search.cache_size_mb",
                default_search_cache_size_mb() as i64,
            )?
            .set_default(
                "search.cache_size_max_mb",
                default_search_cache_size_max_mb() as i64,
            )?;
        // A missing config file loads the defaults only, matching the old
        // `required(false)` behavior; an explicit one also warns. There is
        // no env override layer: env vars influence configuration
        // exclusively through `${VAR}`
        // templating inside the file's string values — including
        // numeric/boolean keys, via whole-value templates like
        // `port = "${PORT:-6342}"` (the config crate coerces the
        // substituted string at deserialization; regression-tested below).
        let source = templated_file_source(&config_path)?;
        let missing = source.is_none();
        if let Some(source) = source {
            builder = builder.add_source(source);
        }

        let mut settings: Settings = builder.build()?.try_deserialize()?;
        if explicit && missing {
            settings.missing_config = Some(config_path);
        }
        settings.normalize_empty_paths();
        settings.clamp_vram_margins();
        let loopback_synthesized = settings.apply_inference_default();
        settings.validate(loopback_synthesized)?;
        Ok(settings)
    }

    pub fn listen_addr(&self) -> String {
        format!("{}:{}", self.server.host, self.server.port)
    }

    /// Every listener the gateway binds: the primary (endpoint "default")
    /// first, then the `[[server.endpoints]]` entries in config order, as
    /// (endpoint name, bind address) pairs.
    pub fn listener_addrs(&self) -> Vec<(String, String)> {
        let mut addrs = vec![(PRIMARY_ENDPOINT.to_string(), self.listen_addr())];
        for endpoint in &self.server.endpoints {
            let host = endpoint.host.as_deref().unwrap_or(&self.server.host);
            addrs.push((endpoint.name.clone(), format!("{}:{}", host, endpoint.port)));
        }
        addrs
    }

    /// The loopback URL the supervised UI server is given as
    /// `PANOPTIKON_API_URL`. `[upstreams.ui] api_endpoint` names the
    /// listener; absent (or naming the primary) means the primary listener,
    /// which is the historical behaviour and what single-listener
    /// deployments want. The name is validated at config load, so an unknown
    /// one cannot reach here — falling back to the primary rather than
    /// panicking keeps a future caller that skipped validation honest.
    pub fn ui_api_base_url(&self) -> String {
        match self.upstreams.ui.api_endpoint.as_deref() {
            None => self.primary_loopback_url(),
            Some(name) => self
                .endpoint_loopback_url(name)
                .unwrap_or_else(|| self.primary_loopback_url()),
        }
    }

    /// Loopback base URL of the primary `[server]` listener.
    pub fn primary_loopback_url(&self) -> String {
        loopback_base_url(&self.server.host, self.server.port)
    }

    /// Loopback base URL of the listener named `name` (`"default"` is the
    /// primary), or `None` when no `[[server.endpoints]]` entry carries that
    /// name. The proxy mints this into the policy token's origin claim for
    /// the listener a UI-bound request arrived on (policy_token.rs).
    pub fn endpoint_loopback_url(&self, name: &str) -> Option<String> {
        if name == PRIMARY_ENDPOINT {
            return Some(self.primary_loopback_url());
        }
        self.server
            .endpoints
            .iter()
            .find(|entry| entry.name == name)
            .map(|entry| {
                loopback_base_url(
                    entry.host.as_deref().unwrap_or(&self.server.host),
                    entry.port,
                )
            })
    }

    /// Empty-string paths mean "unset": the shipped configs template these
    /// keys as `${VAR:-}`, which substitutes to `""` when the variable is not
    /// set, and an empty path must behave exactly like an absent key (fall
    /// through to the built-in search order, or to the derived default in
    /// `transcode.cache_dir`'s case).
    fn normalize_empty_paths(&mut self) {
        for slot in [
            &mut self.jobs.ffmpeg,
            &mut self.jobs.ffprobe,
            &mut self.jobs.pdfium,
            &mut self.jobs.html_renderer,
            &mut self.jobs.thumbnail_font,
            &mut self.transcode.cache_dir,
        ] {
            if slot
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
            {
                *slot = None;
            }
        }
    }

    /// `loopback_synthesized` is true when `apply_inference_default` just
    /// synthesized a loopback self-call inference upstream, which must be
    /// checked against the policies (see
    /// [`Settings::validate_loopback_inference_policy`]).
    fn validate(&self, loopback_synthesized: bool) -> Result<()> {
        self.validate_endpoints()?;
        self.validate_rulesets()?;
        self.validate_policies()?;
        self.validate_inference_endpoints()?;
        self.validate_inference_vram()?;
        self.validate_ui()?;
        self.validate_transcode()?;
        if loopback_synthesized {
            self.validate_loopback_inference_policy()?;
        }
        Ok(())
    }

    /// Non-fatal configuration warnings. Called from `main` *after* logging
    /// is initialized (logging needs the settings, so tracing events emitted
    /// during `Settings::load` itself would be dropped).
    pub fn log_warnings(&self) {
        if let Some(path) = &self.missing_config {
            let path = std::path::absolute(path).unwrap_or_else(|_| path.clone());
            tracing::warn!(
                "config file '{}' (from --config or {CONFIG_PATH_ENV}) does not exist; \
                 running on built-in defaults: listening on {} with no access policies, \
                 so requests are refused (403 no_policy)",
                path.display(),
                self.listen_addr()
            );
        }
        for message in &self.clamped {
            tracing::warn!("{message}");
        }
        self.warn_inference_local();
    }

    /// Local inference spawns workers lazily, so a missing interpreter is a
    /// warning at load time, not an error — the first model load surfaces it.
    /// When the managed environment is missing/incomplete but the startup
    /// auto-setup is about to handle it, this logs that instead of a
    /// misleading "model loads will fail" warning.
    fn warn_inference_local(&self) {
        let local = &self.inference_local;
        if !local.enabled {
            return;
        }
        if let Some(python) = &local.python {
            // User-managed interpreter: existence is all we can check (no
            // sentinel semantics; setup never touches it).
            if !python.is_file() {
                tracing::warn!(
                    python = %python.display(),
                    "inference_local is enabled but the configured Python \
                     interpreter was not found; model loads will fail until \
                     it exists"
                );
            }
            return;
        }
        let Some(reason) = crate::setup::auto_setup_needed() else {
            // Complete managed venv or legacy root .venv fallback: still
            // sanity-check that the resolved interpreter exists (defensive;
            // the decision above should guarantee it).
            let python = local.resolved_python();
            if !python.is_file() {
                tracing::warn!(
                    python = %python.display(),
                    "inference_local is enabled but the worker Python \
                     interpreter was not found; model loads will fail until \
                     it exists"
                );
            }
            return;
        };
        if local.python_env.auto_setup {
            tracing::info!(
                reason,
                "the managed Python environment is missing or incomplete; \
                 setup will run automatically at startup"
            );
        } else {
            tracing::warn!(
                reason,
                "the managed Python environment is missing or incomplete and \
                 auto_setup is disabled; run `panoptikon setup` (model loads \
                 will fail until then)"
            );
        }
    }

    fn validate_endpoints(&self) -> Result<()> {
        let mut seen_names = std::collections::HashSet::new();
        let mut seen_addrs = std::collections::HashSet::new();
        seen_addrs.insert((self.server.host.as_str(), self.server.port));
        for endpoint in &self.server.endpoints {
            if !is_safe_identifier(&endpoint.name, MAX_DB_NAME_LEN) {
                anyhow::bail!("server.endpoints name '{}' is invalid", endpoint.name);
            }
            if endpoint.name == PRIMARY_ENDPOINT {
                anyhow::bail!(
                    "server.endpoints name '{PRIMARY_ENDPOINT}' is reserved for the primary \
                     listener (server.host/server.port)"
                );
            }
            if !seen_names.insert(endpoint.name.as_str()) {
                anyhow::bail!("server.endpoints name '{}' is duplicated", endpoint.name);
            }
            let host = endpoint.host.as_deref().unwrap_or(&self.server.host);
            if !seen_addrs.insert((host, endpoint.port)) {
                anyhow::bail!(
                    "server.endpoints '{}' binds {}:{}, which another listener already uses",
                    endpoint.name,
                    host,
                    endpoint.port
                );
            }
        }
        Ok(())
    }

    /// Clamps every `margin` above [`MAX_VRAM_MARGIN`] to it, recording one
    /// warning per key (typically a `margin = 10` meant as 10 %).
    fn clamp_vram_margins(&mut self) {
        let mut clamped = Vec::new();
        let mut clamp = |where_: &str, margin: &mut Option<f64>| {
            let Some(value) = *margin else { return };
            if !value.is_finite() || value <= MAX_VRAM_MARGIN {
                return;
            }
            clamped.push(format!(
                "{where_} margin {value} is above the maximum {MAX_VRAM_MARGIN} and was \
                 clamped to it; it is a fraction of other processes' VRAM usage, e.g. 0.10 \
                 for 10% — to reserve a share of the whole card use cap_fraction"
            ));
            *margin = Some(MAX_VRAM_MARGIN);
        };
        clamp(
            "inference_local.vram",
            &mut self.inference_local.vram.margin,
        );
        for (uuid, over) in &mut self.inference_local.vram.gpu {
            clamp(
                &format!("inference_local.vram.gpu.\"{uuid}\""),
                &mut over.margin,
            );
        }
        self.clamped = clamped;
    }

    /// `[inference_local.vram]`: a number that is not a fraction at all is
    /// rejected; a too-wide margin is clamped by [`Self::clamp_vram_margins`].
    fn validate_inference_vram(&self) -> Result<()> {
        let vram = &self.inference_local.vram;
        let check = |where_: &str,
                     margin: Option<f64>,
                     cap: Option<f64>,
                     band: Option<f64>|
         -> Result<()> {
            if let Some(margin) = margin
                && (!margin.is_finite() || margin < 0.0)
            {
                anyhow::bail!(
                    "{where_} margin must be a finite number >= 0 (got {margin}); it is a \
                     fraction of other processes' VRAM usage, e.g. 0.10 for 10%"
                );
            }
            if let Some(cap) = cap
                && (!cap.is_finite() || cap <= 0.0 || cap > 1.0)
            {
                anyhow::bail!(
                    "{where_} cap_fraction must be a finite number in (0, 1] (got {cap}); \
                         it is a fraction of the GPU's total VRAM, e.g. 0.90 for 90%"
                );
            }
            if let Some(band) = band
                && (!band.is_finite() || band <= 0.0 || band > 1.0)
            {
                anyhow::bail!(
                    "{where_} knee_max_bucket_dispersion must be a finite number in (0, 1] \
                     (got {band}); it is a relative median absolute deviation of the \
                     throughput inside one batch-size bucket, e.g. 0.20 for 20%"
                );
            }
            Ok(())
        };
        check(
            "inference_local.vram",
            vram.margin,
            vram.cap_fraction,
            vram.knee_max_bucket_dispersion,
        )?;
        // Case-duplicate keys: see `reject_case_duplicate_gpu_keys`.
        for (uuid, over) in &vram.gpu {
            if uuid.trim().is_empty() {
                anyhow::bail!(
                    "inference_local.vram.gpu keys must be device keys — the ones \
                     GET /api/inference/health lists ('GPU-…' as nvidia-smi -L prints \
                     them on CUDA; 'GPU-<16 hex>' or 'GPU-BDF-0000:03:00.0' on ROCm); \
                     one entry has an empty key"
                );
            }
            check(
                &format!("inference_local.vram.gpu.\"{uuid}\""),
                over.margin.or(vram.margin),
                over.cap_fraction.or(vram.cap_fraction),
                over.knee_max_bucket_dispersion
                    .or(vram.knee_max_bucket_dispersion),
            )?;
        }
        Ok(())
    }

    fn validate_rulesets(&self) -> Result<()> {
        for (name, ruleset) in &self.rulesets {
            for (idx, rule) in ruleset.allow.iter().enumerate() {
                let has_path = rule
                    .path
                    .as_ref()
                    .map(|value| !value.is_empty())
                    .unwrap_or(false);
                let has_prefix = rule
                    .path_prefix
                    .as_ref()
                    .map(|value| !value.is_empty())
                    .unwrap_or(false);
                if has_path == has_prefix {
                    anyhow::bail!(
                        "ruleset '{}' rule {} must specify exactly one of path or path_prefix",
                        name,
                        idx
                    );
                }
            }
        }
        Ok(())
    }

    fn validate_policies(&self) -> Result<()> {
        for policy in &self.policies {
            // Policy names travel inside the x-panoptikon-policy header
            // (policy_token.rs): restrict them to header-safe visible ASCII
            // so token minting can never hit the HeaderValue failure path
            // and silently disable SSR policy scoping for one policy.
            if !is_safe_identifier(&policy.name, MAX_DB_NAME_LEN) {
                anyhow::bail!(
                    "policy name '{}' is invalid: names must be 1-{} characters from \
                     [a-zA-Z0-9._-] (they are embedded in the x-panoptikon-policy header)",
                    policy.name,
                    MAX_DB_NAME_LEN
                );
            }
            // The x-panoptikon-* header namespace is gateway-reserved:
            // ingress hygiene strips those headers from client requests
            // before identity extraction runs, so a user header inside it
            // would never be seen — every request would silently fall back
            // to the un-tenanted defaults, defeating tenant isolation.
            if let Some(identity) = &policy.identity
                && identity
                    .user_header
                    .to_ascii_lowercase()
                    .starts_with("x-panoptikon-")
            {
                anyhow::bail!(
                    "policy '{}' identity.user_header '{}' is invalid: the \
                         x-panoptikon-* header namespace is gateway-reserved and is \
                         stripped from inbound requests at ingress, so this header \
                         would never reach identity extraction; use a different \
                         header name",
                    policy.name,
                    identity.user_header
                );
            }
            if policy.match_rule.hosts.is_empty() && policy.match_rule.endpoints.is_empty() {
                anyhow::bail!(
                    "policy '{}' must list at least one host or endpoint",
                    policy.name
                );
            }
            for endpoint in &policy.match_rule.endpoints {
                let known = endpoint == PRIMARY_ENDPOINT
                    || self
                        .server
                        .endpoints
                        .iter()
                        .any(|entry| &entry.name == endpoint);
                if !known {
                    anyhow::bail!(
                        "policy '{}' references unknown endpoint '{}' (known: '{}'{})",
                        policy.name,
                        endpoint,
                        PRIMARY_ENDPOINT,
                        self.server
                            .endpoints
                            .iter()
                            .map(|entry| format!(", '{}'", entry.name))
                            .collect::<String>()
                    );
                }
            }
            if let Some(ruleset_name) = policy.ruleset.as_deref()
                && ruleset_name != "allow_all"
                && !self.rulesets.contains_key(ruleset_name)
            {
                anyhow::bail!(
                    "policy '{}' references unknown ruleset '{}'",
                    policy.name,
                    ruleset_name
                );
            }

            validate_db_policy("index_db", &policy.index_db)?;
            validate_db_policy("user_data_db", &policy.user_data_db)?;
        }
        Ok(())
    }

    /// When a loopback inference upstream was synthesized, the gateway's
    /// own inference clients (extraction jobs, PQL embedding search, cron
    /// preload) call back into this gateway's listener — through the policy
    /// layer. Verify at config-load time that a policy matches the
    /// synthesized host and that its ruleset admits the inference routes;
    /// otherwise every self-call would 403 silently at runtime, breaking
    /// all jobs/search/preload with nothing in the config to hint why.
    fn validate_loopback_inference_policy(&self) -> Result<()> {
        let host = crate::policy::normalize_host(loopback_host(&self.server.host));
        let base_url = &self.upstreams.inference[0].base_url;
        // Self-calls dial server.host:server.port, i.e. the primary listener.
        let Some(policy) = crate::policy::select_policy(self, Some(&host), Some(PRIMARY_ENDPOINT))
        else {
            anyhow::bail!(
                "inference_local.enabled synthesized a loopback inference upstream ({base_url}) \
                 because upstreams.inference is empty, but no policy matches host '{host}' — \
                 every internal inference call (jobs, PQL search, preload) would be rejected \
                 with 403. Add a [[policies]] entry whose match.hosts includes '{host}', set \
                 [[upstreams.inference]] explicitly, or bind server.host to a policy-covered \
                 address"
            );
        };
        for (method, path, what) in [
            (
                Method::POST,
                "/api/inference/predict/group/id",
                "POST /api/inference/predict/*",
            ),
            (
                Method::PUT,
                "/api/inference/load/group/id",
                "PUT /api/inference/load/*",
            ),
            (
                Method::GET,
                "/api/inference/metadata",
                "GET /api/inference/metadata",
            ),
        ] {
            if !crate::policy::ruleset_allows(self, policy, &method, path) {
                anyhow::bail!(
                    "inference_local.enabled synthesized a loopback inference upstream \
                     ({base_url}) for host '{host}', but policy '{}' (ruleset {:?}) denies \
                     {what}, which internal inference calls (jobs, PQL search, preload) \
                     require. Allow the /api/inference routes in that ruleset, set \
                     [[upstreams.inference]] explicitly, or add a dedicated policy for \
                     '{host}'",
                    policy.name,
                    policy.ruleset,
                );
            }
        }
        Ok(())
    }

    /// Local UI mode needs a checkout to run from and a bind address it can
    /// derive from `base_url`; both are config mistakes best caught at load.
    fn validate_ui(&self) -> Result<()> {
        // Checked even when the UI is not local: a name that matches no
        // listener is a typo whatever the mode, and silently pointing the
        // SSR at the wrong policy is exactly the failure this key exists to
        // prevent.
        if let Some(name) = self.upstreams.ui.api_endpoint.as_deref() {
            let known = name == PRIMARY_ENDPOINT
                || self.server.endpoints.iter().any(|entry| entry.name == name);
            if !known {
                anyhow::bail!(
                    "upstreams.ui.api_endpoint references unknown endpoint '{}' (known: '{}'{})",
                    name,
                    PRIMARY_ENDPOINT,
                    self.server
                        .endpoints
                        .iter()
                        .map(|entry| format!(", '{}'", entry.name))
                        .collect::<String>()
                );
            }
        }
        if !self.upstreams.ui.local {
            return Ok(());
        }
        if self.upstreams.ui.dir.is_none() {
            anyhow::bail!(
                "upstreams.ui.local = true requires upstreams.ui.dir (path to the \
                 panoptikon-ui checkout)"
            );
        }
        self.upstreams.ui.local_bind_addr()?;
        Ok(())
    }

    /// `[transcode]`: the limits that would otherwise fail far from their
    /// cause — a zero worker bound stalls every job forever, an unrecognized
    /// `hwaccel` would silently mean "software" months after it was typed,
    /// and an incomplete profile only surfaces at the first request for it.
    fn validate_transcode(&self) -> Result<()> {
        use crate::media_tools::transcode::{hw, presets};

        let transcode = &self.transcode;
        if transcode.cache_size_mb > transcode.cache_size_max_mb {
            anyhow::bail!(
                "transcode.cache_size_mb ({}) exceeds transcode.cache_size_max_mb ({})",
                transcode.cache_size_mb,
                transcode.cache_size_max_mb
            );
        }
        if hw::parse_hwaccel(&transcode.hwaccel).is_none() {
            anyhow::bail!(
                "transcode.hwaccel '{}' is invalid: expected one of {}",
                transcode.hwaccel,
                hw::hwaccel_values()
            );
        }
        if hw::parse_hover_preview(&transcode.hover_preview).is_none() {
            anyhow::bail!(
                "transcode.hover_preview '{}' is invalid: expected one of {}",
                transcode.hover_preview,
                hw::hover_preview_values()
            );
        }
        for (key, value) in [
            ("cache_size_mb", transcode.cache_size_mb),
            ("hover_preview_max_bytes", transcode.hover_preview_max_bytes),
            ("max_concurrent_jobs", transcode.max_concurrent_jobs as u64),
            ("max_mosaic_inputs", transcode.max_mosaic_inputs as u64),
            ("max_mosaic_loop_mb", transcode.max_mosaic_loop_mb),
            (
                "max_animated_image_seconds",
                transcode.max_animated_image_seconds,
            ),
            ("max_output_seconds", transcode.max_output_seconds),
            (
                "compose_light_threshold",
                transcode.compose_light_threshold as u64,
            ),
        ] {
            if value == 0 {
                anyhow::bail!("transcode.{key} must be at least 1");
            }
        }
        presets::validate_profiles(transcode.profiles.as_ref())
    }

    fn validate_inference_endpoints(&self) -> Result<()> {
        if self.upstreams.inference.is_empty() {
            anyhow::bail!("upstreams.inference must include at least one endpoint");
        }
        for (idx, endpoint) in self.upstreams.inference.iter().enumerate() {
            if endpoint.base_url.trim().is_empty() {
                anyhow::bail!("upstreams.inference[{}] base_url must not be empty", idx);
            }
            if endpoint.weight.is_nan() || endpoint.weight < 0.0 {
                anyhow::bail!("upstreams.inference[{}] weight must be >= 0", idx);
            }
        }
        Ok(())
    }
}

impl Settings {
    /// Default inference upstream when `upstreams.inference` is empty.
    ///
    /// - `inference_local.enabled = true`: synthesize a loopback entry
    ///   pointing at the gateway itself, so jobs/PQL/preload (which all talk
    ///   to `upstreams.inference[0]`) work with zero config — the gateway
    ///   serves `/api/inference/*` locally anyway. When the user configured
    ///   endpoints explicitly, they are left untouched (mixing local +
    ///   remote is allowed; entry order decides who gets jobs/search).
    /// - otherwise: fall back to the API upstream, exactly as before.
    ///
    /// Returns true when a loopback self entry was synthesized, so
    /// `validate` can verify the policies actually admit the self-calls.
    fn apply_inference_default(&mut self) -> bool {
        if self.upstreams.inference.is_empty() {
            let local = self.inference_local.enabled;
            let base_url = if local {
                loopback_base_url(&self.server.host, self.server.port)
            } else {
                self.upstreams.api.base_url.clone()
            };
            self.upstreams.inference.push(InferenceEndpointConfig {
                base_url,
                weight: default_inference_weight(),
                use_for_jobs: default_inference_use_for_jobs(),
            });
            return local;
        }
        false
    }
}

/// A base URL that reaches this gateway's own listener: wildcard binds map
/// to the matching loopback address, IPv6 hosts get bracketed.
pub fn loopback_base_url(host: &str, port: u16) -> String {
    let host = loopback_host(host);
    if host.contains(':') && !host.starts_with('[') {
        format!("http://[{host}]:{port}")
    } else {
        format!("http://{host}:{port}")
    }
}

/// The concrete host a synthesized loopback URL points at. IPv6 wildcards
/// map to `::1`, not 127.0.0.1: a `::` listener is IPV6_V6ONLY by default
/// on Windows, so an IPv4 loopback address would never reach it.
fn loopback_host(host: &str) -> &str {
    match host {
        "" | "0.0.0.0" => "127.0.0.1",
        "::" | "[::]" => "::1",
        other => other,
    }
}

fn default_config_path() -> Result<PathBuf> {
    let cwd = env::current_dir().context("failed to resolve current directory")?;
    Ok(cwd.join("config").join("server").join("default.toml"))
}

/// Read the settings file, run env templating over its parsed string values
/// (see `env_template`), and hand the substituted document to the config
/// crate. Returns `None` when the file does not exist.
fn templated_file_source(
    path: &PathBuf,
) -> Result<Option<config::File<config::FileSourceString, config::FileFormat>>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read config file {}", path.display()));
        }
    };
    let mut value: toml::Value =
        toml::from_str(&text).map_err(|err| toml_parse_error(path, &text, &err))?;
    reject_case_duplicate_gpu_keys(&value, path)?;
    crate::env_template::substitute_toml_value(&mut value, path)?;
    // Re-serialize the substituted tree: the TOML serializer escapes
    // whatever the env values contained (backslashes, quotes), so this can
    // never corrupt the document the way raw-text substitution would.
    let substituted = toml::to_string(&value)
        .with_context(|| format!("failed to re-serialize config file {}", path.display()))?;
    Ok(Some(config::File::from_str(
        &substituted,
        config::FileFormat::Toml,
    )))
}

/// A TOML syntax error by position only. `toml`'s own `Display` quotes the
/// offending line, which may hold a secret such as `policy_token_key`.
fn toml_parse_error(path: &std::path::Path, text: &str, err: &toml::de::Error) -> anyhow::Error {
    let message = err.message().trim_end();
    let Some(span) = err.span() else {
        return anyhow::anyhow!("failed to parse config file {}: {message}", path.display());
    };
    let before = text.get(..span.start).unwrap_or(text);
    let line = before.matches('\n').count() + 1;
    let column = before.rsplit('\n').next().unwrap_or("").chars().count() + 1;
    anyhow::anyhow!(
        "failed to parse config file {} at line {line}, column {column}: {message}",
        path.display()
    )
}

/// Reject two `[inference_local.vram.gpu."…"]` tables naming one GPU in
/// different cases. Checked on the raw document, because the `config` crate
/// folds key case before a `Settings` exists.
fn reject_case_duplicate_gpu_keys(value: &toml::Value, path: &std::path::Path) -> Result<()> {
    // The config loader also folds the enclosing table names. Collect
    // every spelling so two overrides cannot meet only after validation.
    fn sections<'a>(
        parent: &'a toml::Value,
        name: &'static str,
    ) -> impl Iterator<Item = &'a toml::Value> {
        parent
            .as_table()
            .into_iter()
            .flatten()
            .filter_map(move |(key, child)| key.eq_ignore_ascii_case(name).then_some(child))
    }

    let keys = sections(value, "inference_local")
        .flat_map(|local| sections(local, "vram"))
        .flat_map(|vram| sections(vram, "gpu"))
        .filter_map(toml::Value::as_table)
        .flat_map(|gpu| gpu.keys());
    let mut folded: BTreeMap<String, &String> = BTreeMap::new();
    for key in keys {
        if let Some(first) = folded.insert(key.to_ascii_lowercase(), key) {
            anyhow::bail!(
                "{}: inference_local.vram.gpu has two entries for the same GPU \
                 (\"{first}\" and \"{key}\") under paths differing only in case. \
                 Table names and device keys are case-insensitive. Keep a single budget.",
                path.display()
            );
        }
    }
    Ok(())
}

fn validate_db_policy(label: &str, policy: &DbPolicy) -> Result<()> {
    if !is_safe_identifier(&policy.default, MAX_DB_NAME_LEN) {
        anyhow::bail!("{} default '{}' is invalid", label, policy.default);
    }
    match &policy.allow {
        AllowList::All => {
            if policy.tenant_default.is_some() || policy.tenant_prefix_template.is_some() {
                anyhow::bail!(
                    "{} allow='*' cannot be combined with tenant templates",
                    label
                );
            }
        }
        AllowList::List(items) => {
            for entry in items {
                if !is_safe_identifier(entry, MAX_DB_NAME_LEN) {
                    anyhow::bail!("{} allow entry '{}' is invalid", label, entry);
                }
            }
        }
    }

    if let AllowList::List(items) = &policy.allow
        && !items.iter().any(|entry| entry == &policy.default)
    {
        anyhow::bail!(
            "{} default '{}' must appear in allow list",
            label,
            policy.default
        );
    }

    if let Some(tenant_default) = &policy.tenant_default {
        if !is_safe_identifier(tenant_default, MAX_DB_NAME_LEN) {
            anyhow::bail!("{} tenant_default '{}' is invalid", label, tenant_default);
        }
        if tenant_default == &policy.default {
            anyhow::bail!("{} tenant_default must not match the global default", label);
        }
        if policy.tenant_prefix_template.is_none() {
            anyhow::bail!("{} tenant_default requires tenant_prefix_template", label);
        }
    }
    if let Some(template) = &policy.tenant_prefix_template {
        validate_prefix_template(template, label)?;
    }

    Ok(())
}

fn validate_prefix_template(template: &str, label: &str) -> Result<()> {
    if template.contains("{db}") {
        anyhow::bail!("{} prefix template must not include {{db}}", label);
    }
    let rendered = template.replace("{username}", "user");
    if !is_safe_identifier(&rendered, MAX_DB_NAME_LEN) {
        anyhow::bail!("{} prefix template '{}' is invalid", label, template);
    }
    Ok(())
}

pub fn is_safe_identifier(value: &str, max_len: usize) -> bool {
    if value.is_empty() || value.len() > max_len {
        return false;
    }
    value.bytes().all(|byte| {
        matches!(
            byte,
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'_' | b'-'
        )
    })
}

impl<'de> Deserialize<'de> for AllowList {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct AllowVisitor;

        impl<'de> Visitor<'de> for AllowVisitor {
            type Value = AllowList;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("'*' or a list of strings")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value == "*" {
                    Ok(AllowList::All)
                } else {
                    Err(E::custom("allow must be '*' or list"))
                }
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(value) = seq.next_element::<String>()? {
                    items.push(value);
                }
                Ok(AllowList::List(items))
            }
        }

        deserializer.deserialize_any(AllowVisitor)
    }
}

impl<'de> Deserialize<'de> for MethodsSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct MethodsVisitor;

        impl<'de> Visitor<'de> for MethodsVisitor {
            type Value = MethodsSpec;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("'*' or a list of HTTP methods")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value == "*" {
                    Ok(MethodsSpec::All)
                } else {
                    Err(E::custom("methods must be '*' or list"))
                }
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut methods = Vec::new();
                while let Some(value) = seq.next_element::<String>()? {
                    let method = Method::from_bytes(value.as_bytes())
                        .map_err(|_| de::Error::custom("invalid HTTP method"))?;
                    methods.push(method);
                }
                if methods.is_empty() {
                    return Err(de::Error::custom("methods list must not be empty"));
                }
                Ok(MethodsSpec::List(methods))
            }
        }

        deserializer.deserialize_any(MethodsVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// loopback_base_url maps IPv4 wildcard binds to 127.0.0.1, IPv6
    /// wildcards to [::1] (an IPv6 wildcard listener is IPV6_V6ONLY by
    /// default on Windows, so 127.0.0.1 would never reach it), and brackets
    /// bare IPv6 hosts; concrete hosts pass through unchanged. This is the
    /// URL synthesized for `upstreams.inference` when local inference is
    /// enabled with no configured endpoints.
    #[test]
    fn loopback_base_url_handles_wildcards_and_ipv6() {
        assert_eq!(loopback_base_url("0.0.0.0", 8080), "http://127.0.0.1:8080");
        assert_eq!(loopback_base_url("::", 8080), "http://[::1]:8080");
        assert_eq!(loopback_base_url("[::]", 8080), "http://[::1]:8080");
        assert_eq!(loopback_base_url("", 1234), "http://127.0.0.1:1234");
        assert_eq!(
            loopback_base_url("127.0.0.1", 6342),
            "http://127.0.0.1:6342"
        );
        assert_eq!(loopback_base_url("myhost", 80), "http://myhost:80");
        assert_eq!(loopback_base_url("::1", 8080), "http://[::1]:8080");
        assert_eq!(loopback_base_url("[::1]", 8080), "http://[::1]:8080");
    }

    /// A minimal policy block matching the given hosts with no ruleset
    /// restriction, for tests that need config load to pass the loopback
    /// self-call policy validation.
    fn allow_all_policy_toml(hosts: &str) -> String {
        format!(
            r#"
[[policies]]
name = "test"

[policies.match]
hosts = [{hosts}]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
        )
    }

    /// `[upstreams.ui] api_endpoint` picks which listener the supervised UI
    /// server calls back into, so the SSR fail-open (an ignored policy token
    /// falls back to listener matching) can be aimed at the most restricted
    /// listener without making that listener primary — which the synthesized
    /// loopback inference upstream forbids, since it requires the *primary*
    /// listener to permit `/api/inference/*`.
    #[test]
    fn ui_api_endpoint_selects_the_listener_the_ssr_calls_back_into() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let base = |api_endpoint: &str| {
            format!(
                r#"
[server]
host = "127.0.0.1"
port = 9155

[[server.endpoints]]
name = "public"
port = 9156

[upstreams.ui]
base_url = "http://127.0.0.1:6340"
{api_endpoint}

[upstreams.api]
base_url = "http://127.0.0.1:9155"
{}"#,
                allow_all_policy_toml(r#""localhost", "127.0.0.1""#)
            )
        };

        // Absent -> the primary listener, the historical behaviour.
        std::fs::write(&path, base("")).unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(settings.ui_api_base_url(), "http://127.0.0.1:9155");

        // Named extra listener -> that listener's host/port.
        std::fs::write(&path, base(r#"api_endpoint = "public""#)).unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(settings.ui_api_base_url(), "http://127.0.0.1:9156");

        // The primary may be named explicitly.
        std::fs::write(&path, base(r#"api_endpoint = "default""#)).unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(settings.ui_api_base_url(), "http://127.0.0.1:9155");

        // A name matching no listener is a hard config error: silently
        // pointing the SSR at the wrong policy is the failure this prevents.
        std::fs::write(&path, base(r#"api_endpoint = "typo""#)).unwrap();
        let err = Settings::load(Some(path.clone())).unwrap_err().to_string();
        assert!(
            err.contains("upstreams.ui.api_endpoint references unknown endpoint 'typo'"),
            "unexpected error: {err}"
        );
        assert!(
            err.contains("'default'") && err.contains("'public'"),
            "{err}"
        );
    }

    /// A wildcard bind is mapped to a loopback address for the SSR URL, the
    /// same as for the primary listener — the UI server dials it from inside
    /// this process's host, and `0.0.0.0` is not a destination.
    #[test]
    fn ui_api_endpoint_maps_wildcard_binds_to_loopback() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        std::fs::write(
            &path,
            format!(
                r#"
[server]
host = "0.0.0.0"
port = 9155

[[server.endpoints]]
name = "public"
port = 9156

[upstreams.ui]
base_url = "http://127.0.0.1:6340"
api_endpoint = "public"

[upstreams.api]
base_url = "http://127.0.0.1:9155"
{}"#,
                allow_all_policy_toml(r#""localhost", "127.0.0.1""#)
            ),
        )
        .unwrap();
        let settings = Settings::load(Some(path)).unwrap();
        assert_eq!(settings.ui_api_base_url(), "http://127.0.0.1:9156");
    }

    /// Config resolution rule for local inference (documented in AGENTS.md):
    /// `inference_local.enabled = true` with an empty `upstreams.inference`
    /// synthesizes a loopback self-entry (host/port of the gateway itself)
    /// so jobs/PQL/preload work with zero config; when endpoints are
    /// configured explicitly they are left exactly as-is; and when local
    /// inference is disabled the old default (API upstream) still applies.
    #[test]
    fn inference_local_synthesizes_loopback_upstream() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");

        // Enabled + no inference endpoints -> loopback self entry (a policy
        // covering the loopback host is required — self-calls go through
        // the policy layer and are validated at config load).
        std::fs::write(
            &path,
            format!(
                r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"

[inference_local]
enabled = true
{}"#,
                allow_all_policy_toml(r#""localhost", "127.0.0.1""#)
            ),
        )
        .unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(settings.upstreams.inference.len(), 1);
        assert_eq!(
            settings.upstreams.inference[0].base_url,
            "http://127.0.0.1:9155"
        );
        assert!(settings.upstreams.inference[0].use_for_jobs);

        // Enabled + explicit endpoints -> left untouched (mix local+remote).
        std::fs::write(
            &path,
            r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"

[inference_local]
enabled = true

[[upstreams.inference]]
base_url = "http://gpu-box:8080"
"#,
        )
        .unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(settings.upstreams.inference.len(), 1);
        assert_eq!(
            settings.upstreams.inference[0].base_url,
            "http://gpu-box:8080"
        );

        // Disabled + no endpoints -> legacy default: the API upstream.
        std::fs::write(
            &path,
            r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#,
        )
        .unwrap();
        let settings = Settings::load(Some(path)).unwrap();
        assert_eq!(
            settings.upstreams.inference[0].base_url,
            "http://127.0.0.1:6342"
        );
        assert!(!settings.inference_local.enabled);
        assert_eq!(settings.inference_local.default_max_batch, 32);
        assert_eq!(settings.inference_local.sweep_interval_secs, 10);
    }

    /// `[inference_local.python_env]` parsing: defaults are
    /// accelerator = "auto" / auto_setup = true, every accelerator name
    /// parses lowercase, and unknown names fail config load.
    #[test]
    fn python_env_config_parses() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let base = r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#;

        // Section omitted entirely -> defaults.
        std::fs::write(&path, base).unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(
            settings.inference_local.python_env.accelerator,
            Accelerator::Auto
        );
        assert!(settings.inference_local.python_env.auto_setup);

        // Explicit values.
        std::fs::write(
            &path,
            format!(
                "{base}\n[inference_local.python_env]\naccelerator = \"cuda\"\nauto_setup = false\n"
            ),
        )
        .unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(
            settings.inference_local.python_env.accelerator,
            Accelerator::Cuda
        );
        assert!(!settings.inference_local.python_env.auto_setup);

        for accelerator in ["rocm", "cpu", "auto"] {
            std::fs::write(
                &path,
                format!("{base}\n[inference_local.python_env]\naccelerator = \"{accelerator}\"\n"),
            )
            .unwrap();
            Settings::load(Some(path.clone()))
                .unwrap_or_else(|err| panic!("accelerator {accelerator} should parse: {err:#}"));
        }

        // Unknown accelerator names are a config error, not a silent default.
        std::fs::write(
            &path,
            format!("{base}\n[inference_local.python_env]\naccelerator = \"cu128\"\n"),
        )
        .unwrap();
        assert!(Settings::load(Some(path)).is_err());
    }

    /// A base config with no `[inference_local.vram]` section, for the budget
    /// tests below.
    fn vram_base() -> &'static str {
        r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#
    }

    /// `[inference_local.vram]` parsing: absent stays absent (the ledger's
    /// default fraction and its 1 GiB reserve cap then apply), live values
    /// override, and per-GPU entries inherit whatever they do not state.
    ///
    /// The distinction matters as much as the overrides here: the shipped
    /// TOMLs carry these keys as *comments only* precisely so a future change
    /// to the default reaches existing users, which only works while absence
    /// resolves to `None` rather than to a number indistinguishable from one
    /// the user wrote.
    #[test]
    fn vram_config_defaults_live_values_and_per_gpu_inheritance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let base = vram_base();

        std::fs::write(&path, base).unwrap();
        let vram = Settings::load(Some(path.clone()))
            .unwrap()
            .inference_local
            .vram;
        assert_eq!(vram.margin, None, "absent section states no opinion");
        assert_eq!(
            vram.cap_fraction, None,
            "the server lever is off by default"
        );
        assert!(vram.gpu.is_empty());
        assert_eq!(vram.for_gpu("GPU-anything"), (None, None, None));

        std::fs::write(
            &path,
            format!(
                "{base}\n[inference_local.vram]\nmargin = 0.25\ncap_fraction = 0.90\n\
                 \n[inference_local.vram.gpu.\"GPU-aaaa\"]\nmargin = 0.5\n\
                 batch_sizing = \"throughput\"\n\
                 \n[inference_local.vram.gpu.\"GPU-bbbb\"]\ncap_fraction = 0.5\n\
                 \n[inference_local.vram.gpu.\"GPU-dddd\"]\n\
                 knee_max_bucket_dispersion = 0.35\n"
            ),
        )
        .unwrap();
        let vram = Settings::load(Some(path.clone()))
            .unwrap()
            .inference_local
            .vram;
        assert_eq!(
            vram.for_gpu("GPU-cccc"),
            (Some(0.25), Some(0.90), None),
            "no override"
        );
        assert_eq!(
            vram.for_gpu("GPU-aaaa"),
            (Some(0.5), Some(0.90), None),
            "margin overridden, cap_fraction inherited"
        );
        assert_eq!(
            vram.for_gpu("GPU-bbbb"),
            (Some(0.25), Some(0.5), None),
            "cap_fraction overridden, margin inherited"
        );
        assert_eq!(
            vram.for_gpu("gpu-AAAA"),
            (Some(0.5), Some(0.90), None),
            "UUID matching is case-insensitive: NVML prints lower-case hex and a \
             user pasting an upper-case copy must not silently get the default"
        );
        assert_eq!(
            vram.for_gpu("GPU-dddd"),
            (Some(0.25), Some(0.90), Some(0.35)),
            "the knee band overrides and inherits on the same rule as the rest"
        );
        assert_eq!(vram.batch_sizing_for("gpu-AAAA"), BatchSizing::Throughput);
        assert_eq!(vram.batch_sizing_for("GPU-bbbb"), BatchSizing::Balanced);

        // margin = 0 is a legitimate setting (a headless box, or a card the
        // ledger has to itself) and must survive as 0 rather than falling back
        // to the default.
        std::fs::write(
            &path,
            format!("{base}\n[inference_local.vram]\nmargin = 0.0\n"),
        )
        .unwrap();
        assert_eq!(
            Settings::load(Some(path))
                .unwrap()
                .inference_local
                .vram
                .for_gpu("GPU-aaaa"),
            (Some(0.0), None, None),
            "and a written 0 is a written 0, not an absent margin: it takes the \
             uncapped user-margin rule, which reserves nothing at all"
        );
    }

    /// A value that is not a fraction at all is rejected at config load —
    /// including inside a per-GPU override, which is the easier place to
    /// typo. A margin that is merely too wide is clamped instead, below.
    #[test]
    fn vram_config_rejects_impossible_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let base = vram_base();
        for bad in [
            "[inference_local.vram]\nmargin = -0.1\n",
            "[inference_local.vram]\nmargin = nan\n",
            "[inference_local.vram]\ncap_fraction = 0.0\n",
            "[inference_local.vram]\ncap_fraction = 1.5\n",
            "[inference_local.vram]\ncap_fraction = -0.5\n",
            "[inference_local.vram]\ncap_fraction = inf\n",
            "[inference_local.vram.gpu.\"GPU-aaaa\"]\nmargin = -1.0\n",
            "[inference_local.vram.gpu.\"GPU-aaaa\"]\ncap_fraction = 2.0\n",
            "[inference_local.vram]\nknee_max_bucket_dispersion = 0.0\n",
            "[inference_local.vram]\nknee_max_bucket_dispersion = 1.5\n",
            "[inference_local.vram]\nknee_max_bucket_dispersion = nan\n",
            "[inference_local.vram.gpu.\"GPU-aaaa\"]\nknee_max_bucket_dispersion = -0.2\n",
        ] {
            std::fs::write(&path, format!("{base}\n{bad}")).unwrap();
            let err =
                Settings::load(Some(path.clone())).expect_err(&format!("{bad} should be rejected"));
            let message = format!("{err:#}");
            assert!(
                message.contains("inference_local.vram"),
                "the error must name the offending key: {message}"
            );
        }
        // Both boundaries are legal: "all of it", and "withhold as much again
        // as the other processes are using".
        std::fs::write(
            &path,
            format!("{base}\n[inference_local.vram]\ncap_fraction = 1.0\nmargin = 1.0\n"),
        )
        .unwrap();
        Settings::load(Some(path)).expect("the boundaries are the widest legal values");
    }

    /// "10 %" written as 10 withholds eleven times what other processes use,
    /// which floors the limit at 0 on every GPU — and escapes the default
    /// reserve cap, the key being present. It is still a value that loaded
    /// yesterday, so it is clamped with a warning naming the key and the
    /// bound, never rejected: no upgrade may stop a server starting.
    #[test]
    fn a_margin_above_the_bound_is_clamped_not_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let base = vram_base();
        std::fs::write(
            &path,
            format!(
                "{base}\n[inference_local.vram]\nmargin = 10\n\
                 [inference_local.vram.gpu.\"GPU-aaaa\"]\nmargin = 2.0\n"
            ),
        )
        .unwrap();

        let settings = Settings::load(Some(path)).expect("a wide margin must still start");

        assert_eq!(settings.inference_local.vram.margin, Some(MAX_VRAM_MARGIN));
        assert_eq!(
            settings.inference_local.vram.gpu["gpu-aaaa"].margin,
            Some(MAX_VRAM_MARGIN)
        );
        assert_eq!(settings.clamped.len(), 2, "one warning per clamped key");
        assert!(
            settings.clamped.iter().any(|warning| {
                warning.starts_with("inference_local.vram margin 10")
                    && warning.contains(&format!("maximum {MAX_VRAM_MARGIN}"))
            }),
            "the warning must name the key, the value and the bound: {:?}",
            settings.clamped
        );
        assert!(
            settings.clamped.iter().any(
                |warning| warning.starts_with("inference_local.vram.gpu.\"gpu-aaaa\" margin 2")
            ),
            "a per-GPU override is clamped and named too: {:?}",
            settings.clamped
        );
    }

    /// Two keys naming the same GPU with different cases are a config error,
    /// not a race. `for_gpu` folds case, so both entries claim the same
    /// GPU; picking one by map order would silently ignore the other and the
    /// user would have no way to tell which budget is in force.
    #[test]
    fn vram_config_rejects_case_duplicate_device_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        std::fs::write(
            &path,
            format!(
                "{}\n[inference_local.vram.gpu.\"GPU-aaaa\"]\nmargin = 0.2\n\
                 \n[inference_local.vram.gpu.\"GPU-AAAA\"]\nmargin = 0.4\n",
                vram_base()
            ),
        )
        .unwrap();
        let message = format!(
            "{:#}",
            Settings::load(Some(path.clone())).expect_err("the duplicate must be rejected")
        );
        assert!(
            message.contains("differing only in case"),
            "the error must explain the collision: {message}"
        );
        // Two genuinely different GPUs are of course fine.
        std::fs::write(
            &path,
            format!(
                "{}\n[inference_local.vram.gpu.\"GPU-aaaa\"]\nmargin = 0.2\n\
                 \n[inference_local.vram.gpu.\"GPU-bbbb\"]\nmargin = 0.4\n",
                vram_base()
            ),
        )
        .unwrap();
        Settings::load(Some(path)).expect("two distinct GPUs are not a duplicate");
    }

    /// Alternate spellings of parent tables must not hide a duplicate
    /// device. Distinct devices still merge across those tables, including
    /// a quoted ROCm PCI identifier with a dot in its name.
    #[test]
    fn vram_config_folds_enclosing_tables_when_checking_duplicates() {
        for (first, second) in [
            ("inference_local.vram.GPU", "inference_local.vram.GPU"),
            ("INFERENCE_LOCAL.vram.gpu", "inference_local.vram.gpu"),
            ("inference_local.VRAM.gpu", "inference_local.vram.gpu"),
            ("inference_local.vram.GPU", "inference_local.vram.gpu"),
        ] {
            let err = load_from(&format!(
                "[{first}.\"GPU-A\"]\nmargin = 0.1\n[{second}.\"gpu-a\"]\nmargin = 0.5\n"
            ))
            .expect_err("the two paths identify the same device");
            assert!(
                err.to_string().contains("differing only in case"),
                "{err:#}"
            );
        }
        let settings = load_from(
            "[INFERENCE_LOCAL.VRAM.GPU.\"GPU-BDF-0000:03:00.0\"]\nmargin = 0.2\n\
             [inference_local.vram.gpu.\"GPU-B\"]\ncap_fraction = 0.5\n",
        )
        .unwrap();
        let budgets = settings.inference_local.vram;
        assert_eq!(
            budgets.for_gpu("GPU-BDF-0000:03:00.0"),
            (Some(0.2), None, None)
        );
        assert_eq!(budgets.for_gpu("GPU-B"), (None, Some(0.5), None));
    }

    /// The `[inference_local.vram]` block in every shipped profile, checked two
    /// ways.
    ///
    /// **As shipped**: the table header is live and the table is empty, so
    /// every key resolves to its `#[serde(default)]` — which is the whole
    /// reason the keys are comments (a live line would freeze on the user's
    /// disk forever, per CLAUDE.md's config-authoring rules). The live *header*
    /// freezes nothing and is what stops a user's half-uncommented `margin =`
    /// from landing in whichever table happens to precede it.
    ///
    /// **With the examples uncommented**: each key lands in the section it was
    /// written under and parses to the value the comment advertises. Comment
    /// blocks drift silently; this is what makes them fail loudly instead.
    #[test]
    fn shipped_profiles_ship_a_live_empty_vram_table_with_working_examples() {
        /// The `[inference_local.vram]` sub-tree of a raw profile.
        fn vram_of(text: &str, name: &str) -> VramConfig {
            let doc: toml::Value =
                toml::from_str(text).unwrap_or_else(|err| panic!("{name}.toml is not TOML: {err}"));
            doc.get("inference_local")
                .and_then(|local| local.get("vram"))
                .unwrap_or_else(|| panic!("{name}.toml has no [inference_local.vram] table"))
                .clone()
                .try_into()
                .unwrap_or_else(|err| panic!("{name}.toml's vram table is unusable: {err}"))
        }

        for name in ["default", "desktop", "desktop-dev", "docker", "nixos"] {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("..")
                .join("config")
                .join("server")
                .join(format!("{name}.toml"));
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()));
            assert!(
                text.lines()
                    .any(|line| line.trim() == "[inference_local.vram]"),
                "{name}.toml must carry the table header as a LIVE line"
            );

            let shipped = vram_of(&text, name);
            assert_eq!(
                shipped.margin, None,
                "{name}.toml as shipped must state no margin, so the code's \
                 default fraction and its reserve cap both apply"
            );
            assert_eq!(shipped.cap_fraction, None, "{name}.toml: cap is off");
            assert_eq!(
                shipped.knee_max_bucket_dispersion, None,
                "{name}.toml states no knee band, so the shipped per-device-kind \
                 one applies and can be changed centrally"
            );
            assert!(shipped.gpu.is_empty(), "{name}.toml ships no GPU override");

            // Now uncomment exactly the example keys — what a user does — and
            // check each one lands where its comment says it does.
            let mut in_block = false;
            let uncommented: Vec<String> = text
                .lines()
                .map(|line| {
                    if line.trim() == "[inference_local.vram]" {
                        in_block = true;
                        return line.to_owned();
                    }
                    if line.starts_with('[') {
                        // Any other live table header ends the block, so a
                        // `# margin = …` belonging to some unrelated section
                        // further down the file is never touched.
                        in_block = false;
                        return line.to_owned();
                    }
                    let Some(rest) = line.strip_prefix("# ") else {
                        return line.to_owned();
                    };
                    let example = rest.starts_with("margin = ")
                        || rest.starts_with("cap_fraction = ")
                        || rest.starts_with("knee_max_bucket_dispersion = ")
                        || rest.starts_with("batch_sizing = ")
                        || rest.starts_with("[inference_local.vram.gpu.");
                    if in_block && example {
                        rest.to_owned()
                    } else {
                        line.to_owned()
                    }
                })
                .collect();
            let vram = vram_of(&uncommented.join("\n"), name);
            assert_eq!(vram.margin, Some(0.10), "{name}.toml: the margin example");
            assert_eq!(
                vram.cap_fraction,
                Some(0.90),
                "{name}.toml: the cap_fraction example"
            );
            assert_eq!(
                vram.knee_max_bucket_dispersion,
                Some(0.20),
                "{name}.toml: the knee band example"
            );
            assert_eq!(
                vram.gpu.len(),
                2,
                "{name}.toml: exactly two per-device examples, and neither \
                 leaked into the section above them"
            );
            let (uuid, over) = vram
                .gpu
                .iter()
                .find(|(key, _)| key.starts_with("GPU-"))
                .unwrap_or_else(|| panic!("{name}.toml: no GPU-UUID example key"));
            assert_eq!(
                over.margin,
                Some(0.25),
                "{name}.toml: the per-GPU example margin"
            );
            assert_eq!(
                vram.for_gpu(uuid),
                (Some(0.25), Some(0.90), Some(0.20)),
                "{name}.toml: the override inherits the section's cap_fraction"
            );
            // The CPU example is the one a CPU-only host needs: it widens that
            // device's band alone, where the section key above would have
            // narrowed it to the accelerator's 0.20.
            assert_eq!(
                vram.for_gpu("CPU"),
                (Some(0.10), Some(0.90), Some(0.35)),
                "{name}.toml: the CPU example moves the band on that device only"
            );
        }
    }

    /// A synthesized loopback inference upstream must be reachable through
    /// the policy layer: binding a LAN address while only localhost-only
    /// policies exist fails config load with the offending host named
    /// (instead of silently 403ing every job/PQL/preload self-call at
    /// runtime), and a matching policy whose ruleset denies the inference
    /// routes fails too. Explicit upstreams skip the check entirely.
    #[test]
    fn synthesized_loopback_upstream_requires_matching_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let base = r#"
[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"

[inference_local]
enabled = true
"#;

        // LAN bind + localhost-only policy -> no policy matches the
        // synthesized host: config load fails and names the host.
        std::fs::write(
            &path,
            format!(
                "[server]\nhost = \"192.168.1.5\"\nport = 9155\n{base}{}",
                allow_all_policy_toml(r#""localhost", "127.0.0.1""#)
            ),
        )
        .unwrap();
        let err = Settings::load(Some(path.clone())).expect_err("no policy for the LAN host");
        let text = format!("{err:#}");
        assert!(
            text.contains("192.168.1.5"),
            "error names the unmatched host: {text}"
        );
        assert!(
            text.contains("[[policies]]") && text.contains("upstreams.inference"),
            "error explains the remedies: {text}"
        );

        // Matching policy, but its ruleset denies the inference routes ->
        // config load fails and names the policy.
        std::fs::write(
            &path,
            format!(
                r#"[server]
host = "127.0.0.1"
port = 9155
{base}
[rulesets.search_only]
allow = [{{ methods = ["GET"], path_prefix = "/api/search/" }}]

[[policies]]
name = "locked_down"
ruleset = "search_only"

[policies.match]
hosts = ["localhost", "127.0.0.1"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
            ),
        )
        .unwrap();
        let err = Settings::load(Some(path.clone())).expect_err("ruleset denies inference routes");
        let text = format!("{err:#}");
        assert!(
            text.contains("locked_down") && text.contains("/api/inference"),
            "error names the policy and the denied surface: {text}"
        );

        // Same LAN bind + localhost-only policy, but an explicit inference
        // upstream: nothing is synthesized, so no check applies.
        std::fs::write(
            &path,
            format!(
                "[server]\nhost = \"192.168.1.5\"\nport = 9155\n{base}{}\n\
                 [[upstreams.inference]]\nbase_url = \"http://gpu-box:8080\"\n",
                allow_all_policy_toml(r#""localhost", "127.0.0.1""#)
            ),
        )
        .unwrap();
        Settings::load(Some(path)).expect("explicit upstreams skip the loopback policy check");
    }

    /// `[upstreams.ui]` local-mode keys: defaults are off/empty, the new
    /// keys parse, and `local = true` derives the spawned server's bind
    /// address from `base_url` (single source of truth).
    #[test]
    fn ui_local_config_parses() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        std::fs::write(
            &path,
            r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"
local = true
dir = "../panoptikon-ui"
node = "custom/node.exe"
build = "always"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#,
        )
        .unwrap();
        let settings = Settings::load(Some(path.clone())).unwrap();
        let ui = &settings.upstreams.ui;
        assert!(ui.local);
        assert_eq!(
            ui.dir.as_deref(),
            Some(std::path::Path::new("../panoptikon-ui"))
        );
        assert_eq!(
            ui.node.as_deref(),
            Some(std::path::Path::new("custom/node.exe"))
        );
        assert_eq!(ui.build, UiBuildPolicy::Always);
        assert_eq!(
            ui.local_bind_addr().unwrap(),
            ("127.0.0.1".to_string(), 6339)
        );

        // Defaults: local off, auto build, no dir/node.
        std::fs::write(
            &path,
            r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#,
        )
        .unwrap();
        let settings = Settings::load(Some(path)).unwrap();
        let ui = &settings.upstreams.ui;
        assert!(!ui.local);
        assert!(ui.dir.is_none() && ui.node.is_none());
        assert_eq!(ui.build, UiBuildPolicy::Auto);
    }

    /// Local UI mode fails config load without a checkout dir, and with a
    /// `base_url` that cannot serve as the spawned server's bind address
    /// (non-loopback host, path/query, non-http scheme). IPv6 loopback and
    /// `localhost` pass, and the default port is implied.
    #[test]
    fn ui_local_validation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        let write = |ui_block: &str| {
            std::fs::write(
                &path,
                format!(
                    r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
{ui_block}

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#
                ),
            )
            .unwrap();
        };

        write(
            r#"base_url = "http://127.0.0.1:6339"
local = true"#,
        );
        let err = Settings::load(Some(path.clone())).expect_err("dir is required");
        assert!(format!("{err:#}").contains("upstreams.ui.dir"), "{err:#}");

        for bad in [
            r#"base_url = "http://192.168.1.5:6339""#,
            r#"base_url = "http://127.0.0.1:6339/ui""#,
            r#"base_url = "https://127.0.0.1:6339""#,
        ] {
            write(&format!("{bad}\nlocal = true\ndir = \"ui\""));
            let err = Settings::load(Some(path.clone())).expect_err(bad);
            assert!(
                format!("{err:#}").contains("plain loopback"),
                "{bad}: {err:#}"
            );
        }

        // Same URLs are fine while local mode is off.
        write(r#"base_url = "http://192.168.1.5:6339/ui""#);
        Settings::load(Some(path.clone())).expect("proxy-only ui is unrestricted");

        write(
            r#"base_url = "http://[::1]:6339"
local = true
dir = "ui""#,
        );
        let settings = Settings::load(Some(path.clone())).unwrap();
        assert_eq!(
            settings.upstreams.ui.local_bind_addr().unwrap(),
            ("::1".to_string(), 6339)
        );

        write(
            r#"base_url = "http://localhost"
local = true
dir = "ui""#,
        );
        let settings = Settings::load(Some(path)).unwrap();
        assert_eq!(
            settings.upstreams.ui.local_bind_addr().unwrap(),
            ("localhost".to_string(), 80)
        );
    }

    /// Resolution order for the worker paths: explicit config entries
    /// replace the defaults entirely (the old INFERIO_CUSTOM_IMPL_PATH env
    /// fallback is gone); empty means the active mode's defaults (dev
    /// source tree in plain builds, the extracted set in bundled builds
    /// running outside a checkout — the per-mode table itself is tested in
    /// resources.rs).
    #[test]
    fn impl_dirs_default_and_explicit_config() {
        let mut local = InferenceLocalConfig::default();
        let mode = crate::resources::py_source_mode();

        let dirs = local.resolved_impl_dirs();
        let expected: Vec<PathBuf> = crate::resources::default_impl_dirs(mode)
            .into_iter()
            .map(absolutize)
            .collect();
        assert_eq!(dirs, expected);

        let paths = local.resolved_pythonpath();
        let expected: Vec<PathBuf> = crate::resources::default_pythonpath(mode)
            .into_iter()
            .map(absolutize)
            .collect();
        assert_eq!(paths, expected);

        // Explicit config always wins, whatever the mode.
        local.impl_dirs = vec![PathBuf::from("explicit_dir")];
        let dirs = local.resolved_impl_dirs();
        assert_eq!(dirs.len(), 1);
        assert!(dirs[0].ends_with("explicit_dir"), "got {dirs:?}");
        local.pythonpath = vec![PathBuf::from("explicit_pp")];
        let paths = local.resolved_pythonpath();
        assert_eq!(paths.len(), 1);
        assert!(paths[0].ends_with("explicit_pp"), "got {paths:?}");
        local.python = Some(PathBuf::from("explicit/python.exe"));
        assert_eq!(
            local.resolved_python(),
            PathBuf::from("explicit/python.exe")
        );
    }

    /// Minimal valid config file body for tests exercising the new keys.
    const MINIMAL: &str = r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#;

    fn load_from(body: &str) -> Result<Settings> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        std::fs::write(&path, body).unwrap();
        Settings::load(Some(path))
    }

    fn warnings(settings: &Settings) -> Vec<String> {
        crate::test_utils::captured_logs(|| settings.log_warnings())
            .into_iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, message)| message)
            .collect()
    }

    /// An explicit config path that does not exist still starts on the
    /// defaults, but warns with the path as resolved and the defaulted
    /// listener. An absent default path, or an existing file, stays silent.
    #[test]
    fn an_absent_explicit_config_warns_with_its_resolved_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.toml");
        let settings = Settings::load(Some(path.clone())).unwrap();
        let warned = warnings(&settings);
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert!(
            warned[0].starts_with(&format!("config file '{}' ", path.display()))
                && warned[0].contains("listening on 127.0.0.1:6342 with no access policies"),
            "{}",
            warned[0]
        );

        // A relative path is named as resolved under the root (cwd).
        let relative = PathBuf::from(format!("absent-{}.toml", std::process::id()));
        assert!(!relative.exists());
        let warned = warnings(&Settings::load(Some(relative.clone())).unwrap());
        let resolved = std::path::absolute(&relative).unwrap();
        assert!(
            warned[0].starts_with(&format!("config file '{}' ", resolved.display())),
            "{warned:?}"
        );

        assert!(warnings(&Settings::load_file(path.clone(), false).unwrap()).is_empty());
        std::fs::write(&path, "").unwrap();
        assert!(warnings(&Settings::load(Some(path)).unwrap()).is_empty());
    }

    /// A syntax error names the file and position, never the offending line,
    /// which may hold a secret.
    #[test]
    fn a_toml_syntax_error_does_not_quote_the_file() {
        let err = load_from("[server]\npolicy_token_key = \"hunter2-secret\" trailing\n")
            .expect_err("invalid TOML must not load");
        for shown in [format!("{err:#}"), format!("{err:?}")] {
            assert!(!shown.contains("hunter2"), "{shown}");
            assert!(
                shown.contains("failed to parse config file")
                    && shown.contains(" at line 2, column "),
                "{shown}"
            );
        }
    }

    /// A config path that exists but cannot be read as text fails as a read
    /// error, distinct from both absence and a syntax error.
    #[test]
    fn an_unreadable_config_is_a_read_error() {
        let dir = tempfile::tempdir().unwrap();
        let not_utf8 = dir.path().join("binary.toml");
        std::fs::write(&not_utf8, [0xff, 0xfe, b'\n']).unwrap();
        for path in [dir.path().to_path_buf(), not_utf8] {
            let err = Settings::load(Some(path.clone())).expect_err("unreadable config must fail");
            let shown = format!("{err:#}");
            assert!(
                shown.starts_with(&format!("failed to read config file {}: ", path.display())),
                "{shown}"
            );
        }
    }

    use crate::test_utils::env_lock;

    /// `[[server.endpoints]]` parse (host defaults to `server.host`), and
    /// `listener_addrs` lists the primary listener first under its reserved
    /// name "default". Sharing a port across different hosts is allowed.
    #[test]
    fn server_endpoints_parse_and_listener_addrs() {
        let settings = load_from(&format!(
            r#"{MINIMAL}
[[server.endpoints]]
name = "test"
port = 9156

[[server.endpoints]]
name = "lan"
host = "192.168.1.5"
port = 9155
"#
        ))
        .unwrap();
        assert_eq!(
            settings.listener_addrs(),
            vec![
                ("default".to_string(), "127.0.0.1:9155".to_string()),
                ("test".to_string(), "127.0.0.1:9156".to_string()),
                ("lan".to_string(), "192.168.1.5:9155".to_string()),
            ]
        );

        // No endpoints configured: just the primary.
        let settings = load_from(MINIMAL).unwrap();
        assert_eq!(
            settings.listener_addrs(),
            vec![("default".to_string(), "127.0.0.1:9155".to_string())]
        );
    }

    /// Endpoint misconfigurations fail at load: the reserved primary name,
    /// duplicate names, duplicate bind addresses (host defaulting counts),
    /// policies referencing unknown endpoint names, and policies matching
    /// neither hosts nor endpoints.
    #[test]
    fn endpoint_validation_errors() {
        let expect_err = |body: String, needle: &str| {
            let err = load_from(&body).expect_err(needle);
            let text = format!("{err:#}");
            assert!(text.contains(needle), "expected '{needle}' in: {text}");
        };

        expect_err(
            format!("{MINIMAL}\n[[server.endpoints]]\nname = \"default\"\nport = 9156\n"),
            "reserved",
        );
        expect_err(
            format!(
                "{MINIMAL}\n[[server.endpoints]]\nname = \"test\"\nport = 9156\n\n\
                 [[server.endpoints]]\nname = \"test\"\nport = 9157\n"
            ),
            "duplicated",
        );
        // Same port as the primary listener with the host defaulted.
        expect_err(
            format!("{MINIMAL}\n[[server.endpoints]]\nname = \"test\"\nport = 9155\n"),
            "another listener already uses",
        );
        expect_err(
            format!(
                r#"{MINIMAL}
[[policies]]
name = "typo"

[policies.match]
endpoints = ["tset"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
            ),
            "unknown endpoint 'tset'",
        );
        expect_err(
            format!(
                r#"{MINIMAL}
[[policies]]
name = "matchless"

[policies.match]
hosts = []

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
            ),
            "at least one host or endpoint",
        );
    }

    /// The synthesized loopback inference self-call arrives on the primary
    /// listener, so an endpoint-scoped policy covering endpoint "default"
    /// satisfies the load-time policy check even without any host match —
    /// and one scoped to a different endpoint does not.
    #[test]
    fn loopback_policy_check_uses_primary_endpoint() {
        let body = |endpoint: &str| {
            format!(
                r#"{MINIMAL}
[[server.endpoints]]
name = "other"
port = 9156

[inference_local]
enabled = true

[[policies]]
name = "scoped"

[policies.match]
endpoints = ["{endpoint}"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
            )
        };

        load_from(&body("default")).expect("primary-endpoint policy covers self-calls");

        let err = load_from(&body("other")).expect_err("policy misses the primary endpoint");
        assert!(
            format!("{err:#}").contains("no policy matches host"),
            "{err:#}"
        );
    }

    /// The absorbed env vars became config keys with identical defaults:
    /// data_folder "data", index/user DB "default", readonly false,
    /// temp_dir "data/tmp", logging (no file override, level INFO), no open
    /// command overrides, atomic_extraction_jobs false.
    #[test]
    fn absorbed_keys_have_env_parity_defaults() {
        let _guard = env_lock();
        let settings = load_from(MINIMAL).unwrap();
        assert_eq!(settings.data_folder, PathBuf::from("data"));
        assert_eq!(settings.index_db, "default");
        assert_eq!(settings.user_data_db, "default");
        assert!(!settings.readonly);
        assert_eq!(settings.temp_dir, PathBuf::from("data/tmp"));
        assert_eq!(settings.logging.file, None);
        assert_eq!(settings.logging.level, "INFO");
        assert_eq!(settings.open.file_command, None);
        assert_eq!(settings.open.folder_command, None);
        assert_eq!(settings.open.clipboard_command, None);
        assert_eq!(settings.open.clipboard_program, None);
        assert!(settings.open.clipboard_args.is_empty());
        assert!(!settings.jobs.atomic_extraction_jobs);
        assert_eq!(settings.jobs.image_decode_memory_limit_mb, 8192);

        // And the RuntimeConfig defaults agree with the settings defaults,
        // so code paths hit before/without install behave identically.
        let runtime = RuntimeConfig::default();
        assert_eq!(runtime.data_folder, settings.data_folder);
        assert_eq!(runtime.index_db, settings.index_db);
        assert_eq!(runtime.user_data_db, settings.user_data_db);
        assert_eq!(runtime.readonly, settings.readonly);
        assert_eq!(runtime.temp_dir, settings.temp_dir);
        assert_eq!(
            runtime.atomic_extraction_jobs,
            settings.jobs.atomic_extraction_jobs
        );
        assert_eq!(
            runtime.image_decode_memory_limit_mb,
            settings.jobs.image_decode_memory_limit_mb
        );
    }

    /// The new keys parse from TOML, including the logging/open sections and
    /// the empty-string semantics (`logging.file = ""` disables file logging,
    /// preserved from `LOGS_FILE=""`).
    #[test]
    fn absorbed_keys_parse() {
        let _guard = env_lock();
        let settings = load_from(&format!(
            r#"
data_folder = "D:/pan/data"
index_db = "main"
user_data_db = "bob"
readonly = true
temp_dir = "D:/scratch"
{MINIMAL}
[logging]
file = ""
level = "DEBUG"

[open]
file_command = "mpv {{path}}"
folder_command = "explorer {{folder}}"

[jobs]
atomic_extraction_jobs = true
intermediate_data_budget_mb = 1536
image_decode_memory_limit_mb = 2048
"#
        ))
        .unwrap();
        assert_eq!(settings.data_folder, PathBuf::from("D:/pan/data"));
        assert_eq!(settings.index_db, "main");
        assert_eq!(settings.user_data_db, "bob");
        assert!(settings.readonly);
        assert_eq!(settings.temp_dir, PathBuf::from("D:/scratch"));
        assert_eq!(settings.logging.file.as_deref(), Some(""));
        assert_eq!(settings.logging.level, "DEBUG");
        assert_eq!(settings.open.file_command.as_deref(), Some("mpv {path}"));
        assert_eq!(
            settings.open.folder_command.as_deref(),
            Some("explorer {folder}")
        );
        assert!(settings.jobs.atomic_extraction_jobs);
        assert_eq!(settings.jobs.intermediate_data_budget_mb, 1536);
        assert_eq!(settings.jobs.image_decode_memory_limit_mb, 2048);

        let runtime = settings.runtime_config();
        assert_eq!(runtime.data_folder, PathBuf::from("D:/pan/data"));
        assert!(runtime.readonly);
        assert!(runtime.atomic_extraction_jobs);
        assert_eq!(runtime.image_decode_memory_limit_mb, 2048);
        assert_eq!(runtime.open.file_command.as_deref(), Some("mpv {path}"));
    }

    /// The clipboard verb's keys parse like the other two `[open]` verbs —
    /// a direct program with its own argv, or a shell template — and reach
    /// the runtime config, which is what the endpoint reads.
    #[test]
    fn open_clipboard_keys_parse() {
        let _guard = env_lock();
        let settings = load_from(&format!(
            r#"
{MINIMAL}
[open]
clipboard_program = "my-clipboard-tool"
clipboard_args = ["--file", "{{path}}"]
clipboard_command = "my-clipboard-shell {{path}}"
"#
        ))
        .unwrap();
        assert_eq!(
            settings.open.clipboard_program.as_deref(),
            Some("my-clipboard-tool")
        );
        assert_eq!(settings.open.clipboard_args, vec!["--file", "{path}"]);
        assert_eq!(
            settings.open.clipboard_command.as_deref(),
            Some("my-clipboard-shell {path}")
        );

        let runtime = settings.runtime_config();
        assert_eq!(
            runtime.open.clipboard_program.as_deref(),
            Some("my-clipboard-tool")
        );
        assert_eq!(runtime.open.clipboard_args, vec!["--file", "{path}"]);
        assert_eq!(
            runtime.open.clipboard_command.as_deref(),
            Some("my-clipboard-shell {path}")
        );
    }

    /// There is no env override layer: PANOPTIKON__* variables (the removed
    /// mechanism) have no effect on config load whatsoever. Env vars reach
    /// the config exclusively through `${VAR}` templating in the file.
    #[test]
    fn panoptikon_env_overrides_are_gone() {
        let _guard = env_lock();
        unsafe {
            env::set_var("PANOPTIKON__DATA_FOLDER", "env_data");
            env::set_var("PANOPTIKON__READONLY", "true");
            env::set_var("PANOPTIKON__SERVER_PORT", "1");
            env::set_var("PANOPTIKON__SERVER__PORT", "2");
        }
        let settings = load_from(MINIMAL);
        unsafe {
            env::remove_var("PANOPTIKON__DATA_FOLDER");
            env::remove_var("PANOPTIKON__READONLY");
            env::remove_var("PANOPTIKON__SERVER_PORT");
            env::remove_var("PANOPTIKON__SERVER__PORT");
        }
        let settings = settings.unwrap();
        assert_eq!(settings.data_folder, PathBuf::from("data"));
        assert!(!settings.readonly);
        assert_eq!(settings.server.port, 9155, "the file's port stands");
    }

    /// Whole-value templating covers numeric/boolean/float keys: a quoted
    /// TOML string consisting entirely of a template expression (e.g.
    /// `port = "${PORT:-6342}"`) substitutes to a string that the config
    /// crate coerces to the target key's type at deserialization. String
    /// keys with numeric-looking templated values stay strings, untouched —
    /// substitution never converts types itself.
    #[test]
    fn whole_value_templates_cover_numeric_and_boolean_keys() {
        let _guard = env_lock();
        let body = r#"
readonly = "${GW_TPL_RO:-false}"
index_db = "${GW_TPL_DB:-0123}"

[server]
host = "127.0.0.1"
port = "${GW_TPL_PORT:-9155}"
trust_forwarded_headers = "${GW_TPL_TRUST:-true}"

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"

[[upstreams.inference]]
base_url = "http://127.0.0.1:6342"
weight = "${GW_TPL_WEIGHT:-1.5}"

[search]
embedding_cache_size = "${GW_TPL_CACHE:-16}"
"#;

        // Variables unset: the template defaults land as the typed values.
        let settings = load_from(body).unwrap();
        assert_eq!(settings.server.port, 9155u16);
        assert!(settings.server.trust_forwarded_headers);
        assert!(!settings.readonly);
        assert_eq!(settings.upstreams.inference[0].weight, 1.5f64);
        assert_eq!(settings.search.embedding_cache_size, 16usize);
        // Numeric-looking value on a string key: stays a string verbatim
        // (never round-tripped through a number — the leading zero lives).
        assert_eq!(settings.index_db, "0123");

        // Variables set: the env values win, coerced to the target types.
        unsafe {
            env::set_var("GW_TPL_PORT", "6355");
            env::set_var("GW_TPL_TRUST", "false");
            env::set_var("GW_TPL_RO", "true");
            env::set_var("GW_TPL_WEIGHT", "2.25");
            env::set_var("GW_TPL_CACHE", "32");
            env::set_var("GW_TPL_DB", "007");
        }
        let settings = load_from(body);
        unsafe {
            for name in [
                "GW_TPL_PORT",
                "GW_TPL_TRUST",
                "GW_TPL_RO",
                "GW_TPL_WEIGHT",
                "GW_TPL_CACHE",
                "GW_TPL_DB",
            ] {
                env::remove_var(name);
            }
        }
        let settings = settings.unwrap();
        assert_eq!(settings.server.port, 6355u16);
        assert!(!settings.server.trust_forwarded_headers);
        assert!(settings.readonly);
        assert_eq!(settings.upstreams.inference[0].weight, 2.25f64);
        assert_eq!(settings.search.embedding_cache_size, 32usize);
        assert_eq!(settings.index_db, "007");

        // A non-numeric value on a numeric key fails the load loudly
        // instead of silently defaulting.
        unsafe { env::set_var("GW_TPL_PORT", "not-a-port") };
        let result = load_from(body);
        unsafe { env::remove_var("GW_TPL_PORT") };
        assert!(result.is_err(), "garbage in a numeric key must fail");
    }

    /// Env templating applies to the gateway settings file: `${VAR}` and
    /// `${VAR:-default}` expand inside string values (nested tables and
    /// arrays included), Windows backslash values survive, and `$${` stays a
    /// literal `${`.
    #[test]
    fn settings_file_is_env_templated() {
        let _guard = env_lock();
        unsafe {
            env::set_var("GW_TEST_DATA_DIR", r"C:\pan data\root");
            env::set_var("GW_TEST_LEVEL", "warn");
        }
        let settings = load_from(&format!(
            r#"
data_folder = "${{GW_TEST_DATA_DIR}}"
index_db = "${{GW_TEST_UNSET_DB:-default}}"
{MINIMAL}
[logging]
level = "${{GW_TEST_LEVEL:-INFO}}"

[open]
file_command = "run $${{literal}} ${{GW_TEST_LEVEL}}"
"#
        ));
        unsafe {
            env::remove_var("GW_TEST_DATA_DIR");
            env::remove_var("GW_TEST_LEVEL");
        }
        let settings = settings.unwrap();
        assert_eq!(settings.data_folder, PathBuf::from(r"C:\pan data\root"));
        assert_eq!(settings.index_db, "default");
        assert_eq!(settings.logging.level, "warn");
        assert_eq!(
            settings.open.file_command.as_deref(),
            Some("run ${literal} warn")
        );
    }

    /// The shipped configs load end-to-end through templating. Their
    /// `[logging] level = "${LOGLEVEL:-INFO}"` resolves the LOGLEVEL env var
    /// (the user's .env sets it) and defaults to INFO when LOGLEVEL is unset
    /// *or* empty (a `.env` line `LOGLEVEL=` leaves it set to "") — this is
    /// what keeps the live behavior identical after the LOGLEVEL env *read*
    /// was replaced by the config key.
    #[test]
    fn shipped_configs_load_and_template_loglevel() {
        let _guard = env_lock();
        // Restore whatever LOGLEVEL was set before this test (the dev shell
        // may legitimately have one), even if an assertion panics.
        struct RestoreLoglevel(Option<String>);
        impl Drop for RestoreLoglevel {
            fn drop(&mut self) {
                unsafe {
                    match self.0.take() {
                        Some(value) => env::set_var("LOGLEVEL", value),
                        None => env::remove_var("LOGLEVEL"),
                    }
                }
            }
        }
        let _restore = RestoreLoglevel(env::var("LOGLEVEL").ok());

        let config_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("config")
            .join("server");

        {
            let file = "default.toml";
            unsafe { env::remove_var("LOGLEVEL") };
            let settings = Settings::load(Some(config_dir.join(file))).unwrap_or_else(|err| {
                panic!("shipped {file} must load: {err:#}");
            });
            assert_eq!(settings.logging.level, "INFO", "{file}: LOGLEVEL unset");
            assert_eq!(settings.server.host, "127.0.0.1");
            assert_eq!(settings.server.port, 6342);
            assert!(settings.upstreams.api.local);
            assert!(settings.upstreams.ui.local);
            assert_eq!(
                settings.upstreams.ui.dir.as_deref(),
                Some(std::path::Path::new("ui"))
            );
            assert!(settings.inference_local.enabled);

            // `.env` empty assignment (`LOGLEVEL=`): set-but-empty must also
            // fall back to INFO under the shell `:-` convention.
            unsafe { env::set_var("LOGLEVEL", "") };
            let settings = Settings::load(Some(config_dir.join(file))).unwrap();
            assert_eq!(settings.logging.level, "INFO", "{file}: LOGLEVEL empty");

            unsafe { env::set_var("LOGLEVEL", "DEBUG") };
            let settings = Settings::load(Some(config_dir.join(file))).unwrap();
            assert_eq!(settings.logging.level, "DEBUG", "{file}: LOGLEVEL=DEBUG");
        }
    }

    /// `[policies.client]` is a free-form pass-through table: absent means
    /// an empty object, arbitrary keys/types survive verbatim (numbers,
    /// bools, strings, nested tables), and env templating applies to string
    /// values inside it like everywhere else in the file.
    #[test]
    fn policy_client_table_parses_and_templates() {
        let _guard = env_lock();
        let policy_block = |client_block: &str| {
            format!(
                r#"{MINIMAL}
[[policies]]
name = "test"

[policies.match]
hosts = ["localhost"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
{client_block}"#
            )
        };

        // Absent -> empty object (not null).
        let settings = load_from(&policy_block("")).unwrap();
        assert_eq!(settings.policies[0].client, serde_json::json!({}));

        // Arbitrary keys and value types pass through verbatim, and ${VAR}
        // templating expands inside the table.
        unsafe { env::set_var("GW_TEST_CLIENT_LABEL", "demo instance") };
        let settings = load_from(&policy_block(
            r#"
[policies.client]
search_throttle_ms = 250
disable_backend_open = true
label = "${GW_TEST_CLIENT_LABEL}"
nested = { depth = 2 }
"#,
        ));
        unsafe { env::remove_var("GW_TEST_CLIENT_LABEL") };
        let settings = settings.unwrap();
        assert_eq!(
            settings.policies[0].client,
            serde_json::json!({
                "search_throttle_ms": 250,
                "disable_backend_open": true,
                "label": "demo instance",
                "nested": { "depth": 2 },
            })
        );
    }

    /// Policy names are restricted to header-safe visible ASCII
    /// ([a-zA-Z0-9._-], 1-64 chars): they are embedded in the
    /// x-panoptikon-policy header, and an unmintable name would silently
    /// disable SSR policy scoping for that policy. Dotted names stay legal
    /// (token parsing splits from the right).
    #[test]
    fn policy_names_must_be_header_safe() {
        let policy_named = |name: &str| {
            format!(
                r#"{MINIMAL}
[[policies]]
name = "{name}"

[policies.match]
hosts = ["localhost"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
            )
        };

        for good in ["localhost", "public_demo", "a.b.c", "Test-1"] {
            load_from(&policy_named(good))
                .unwrap_or_else(|err| panic!("'{good}' should be a valid name: {err:#}"));
        }
        for bad in ["with space", "caf\\u00e9", "emoji\\u2603", "tab\\there"] {
            let err = load_from(&policy_named(bad)).expect_err(bad);
            let text = format!("{err:#}");
            assert!(
                text.contains("policy name") && text.contains("x-panoptikon-policy"),
                "'{bad}': {text}"
            );
        }
    }

    /// identity.user_header may not live in the gateway-reserved
    /// x-panoptikon-* namespace (case-insensitive): ingress hygiene strips
    /// those headers before identity extraction, so such a header would
    /// silently defeat tenant isolation. This must be a hard startup error.
    #[test]
    fn identity_user_header_rejects_reserved_namespace() {
        let policy_with_header = |header: &str| {
            format!(
                r#"{MINIMAL}
[[policies]]
name = "tenants"

[policies.match]
hosts = ["localhost"]

[policies.identity]
user_header = "{header}"

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#
            )
        };

        load_from(&policy_with_header("X-Forwarded-User")).expect("normal header is fine");
        for reserved in [
            "x-panoptikon-user",
            "X-Panoptikon-User",
            "X-PANOPTIKON-POLICY",
        ] {
            let err = load_from(&policy_with_header(reserved)).expect_err(reserved);
            let text = format!("{err:#}");
            assert!(
                text.contains("gateway-reserved") && text.contains(reserved),
                "'{reserved}': {text}"
            );
        }
    }

    /// `[transcode]` defaults, the empty-string `cache_dir` convention, and
    /// the profiles tri-state as it arrives from TOML (absent / explicit
    /// empty table / entries).
    #[test]
    fn transcode_config_parses_and_defaults() {
        let _guard = env_lock();

        // Section absent: every key is the built-in default, and the runtime
        // slice carries the same values.
        let settings = load_from(MINIMAL).unwrap();
        let transcode = &settings.transcode;
        assert_eq!(transcode.max_concurrent_jobs, 1);
        assert_eq!(transcode.cache_dir, None);
        assert_eq!(transcode.cache_size_mb, 8192);
        assert_eq!(transcode.cache_size_max_mb, 262_144);
        assert_eq!(transcode.hwaccel, "auto");
        assert!(transcode.profiles.is_none(), "absent means the built-ins");
        assert_eq!(transcode.max_mosaic_inputs, 12);
        assert_eq!(transcode.max_mosaic_loop_mb, 512);
        assert_eq!(transcode.max_animated_image_seconds, 30);
        assert_eq!(transcode.max_output_seconds, 300);
        assert_eq!(transcode.compose_light_threshold, 2);
        let runtime = settings.runtime_config();
        assert_eq!(runtime.transcode.cache_size_mb, transcode.cache_size_mb);
        assert_eq!(
            RuntimeConfig::default().transcode.hwaccel,
            transcode.hwaccel
        );

        // Explicit values, including the `${VAR:-}` empty-string cache_dir
        // that must normalize back to "unset".
        let settings = load_from(&format!(
            r#"{MINIMAL}
[transcode]
max_concurrent_jobs = 3
cache_dir = ""
cache_size_mb = 512
cache_size_max_mb = 1024
hwaccel = "nvenc"
max_output_seconds = 60
"#
        ))
        .unwrap();
        assert_eq!(settings.transcode.max_concurrent_jobs, 3);
        assert_eq!(
            settings.transcode.cache_dir, None,
            "an empty cache_dir falls through to the data-folder default"
        );
        assert_eq!(settings.transcode.cache_size_mb, 512);
        assert_eq!(settings.transcode.hwaccel, "nvenc");
        assert_eq!(settings.transcode.max_output_seconds, 60);

        let settings = load_from(&format!(
            "{MINIMAL}\n[transcode]\ncache_dir = \"D:/cache/transcode\"\n"
        ))
        .unwrap();
        assert_eq!(
            settings.transcode.cache_dir,
            Some(PathBuf::from("D:/cache/transcode"))
        );

        // Tri-state, as TOML expresses it.
        let settings = load_from(&format!("{MINIMAL}\n[transcode]\nprofiles = {{}}\n")).unwrap();
        assert_eq!(
            settings.transcode.profiles.map(|profiles| profiles.len()),
            Some(0),
            "an explicit empty table is not the same as an absent one"
        );
        let settings = load_from(&format!(
            r#"{MINIMAL}
[transcode.profiles.small-share]
container = "mp4"
vcodec = "h264"
crf = 28
surfaces = ["clip"]
"#
        ))
        .unwrap();
        let profiles = settings.transcode.profiles.expect("entries parse");
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles["small-share"].crf, Some(28));
    }

    /// `[transcode]` misconfigurations fail at load rather than months later
    /// at the first transcode request.
    #[test]
    fn transcode_validation_errors() {
        let expect_err = |body: String, needle: &str| {
            let err = load_from(&body).expect_err(needle);
            let text = format!("{err:#}");
            assert!(text.contains(needle), "expected '{needle}' in: {text}");
        };

        expect_err(
            format!("{MINIMAL}\n[transcode]\nmax_concurrent_jobs = 0\n"),
            "transcode.max_concurrent_jobs must be at least 1",
        );
        expect_err(
            format!("{MINIMAL}\n[transcode]\nmax_mosaic_inputs = 0\n"),
            "transcode.max_mosaic_inputs must be at least 1",
        );
        expect_err(
            format!("{MINIMAL}\n[transcode]\ncache_size_mb = 4096\ncache_size_max_mb = 1024\n"),
            "exceeds transcode.cache_size_max_mb",
        );
        expect_err(
            format!("{MINIMAL}\n[transcode]\ncache_size_mb = 0\n"),
            "transcode.cache_size_mb must be at least 1",
        );
        expect_err(
            format!("{MINIMAL}\n[transcode]\nhwaccel = \"cuda\"\n"),
            "transcode.hwaccel 'cuda' is invalid",
        );
        // The profile completeness check runs through config load.
        expect_err(
            format!("{MINIMAL}\n[transcode.profiles.novel]\ncrf = 20\n"),
            "container is required",
        );
        expect_err(
            format!(
                "{MINIMAL}\n[transcode.profiles.novel]\ncontainer = \"avi\"\nvcodec = \"h264\"\n"
            ),
            "enum Container does not have variant constructor avi",
        );

        // Patching a built-in needs nothing else.
        load_from(&format!("{MINIMAL}\n[transcode.profiles.clip]\ncrf = 14\n"))
            .expect("a patch of a built-in is complete by inheritance");
    }

    /// `${VAR}` without a default and with the variable unset fails config
    /// load with an error naming both the file and the variable.
    #[test]
    fn settings_file_unset_var_fails_load() {
        let _guard = env_lock();
        let err = load_from(&format!(
            "data_folder = \"${{GW_TEST_DEFINITELY_UNSET_XYZ}}\"\n{MINIMAL}"
        ))
        .expect_err("unset ${VAR} must fail the load");
        let text = format!("{err:#}");
        assert!(
            text.contains("GW_TEST_DEFINITELY_UNSET_XYZ"),
            "names the variable: {text}"
        );
        assert!(text.contains("gw.toml"), "names the file: {text}");
    }
}
