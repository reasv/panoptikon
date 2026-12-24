use crate::visual_tiers::FormatPolicy;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    env, fs,
    path::{Component, Path, PathBuf},
    sync::Mutex,
};
use utoipa::ToSchema;

use crate::api_error::ApiError;
use crate::pql::model::{JobFilter, Match};

type ApiResult<T> = std::result::Result<T, ApiError>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub(crate) struct CronJob {
    pub inference_id: String,
    /// Optional cap on GPU batch size; `None` = auto (the default).
    #[serde(default)]
    pub batch_size: Option<i64>,
    #[serde(default)]
    pub threshold: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub(crate) struct JobSettings {
    pub group_name: String,
    #[serde(default)]
    pub inference_id: Option<String>,
    /// Last-selected cap on GPU batch size; `None` = auto (the default).
    #[serde(default)]
    pub default_batch_size: Option<i64>,
    #[serde(default)]
    pub default_threshold: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub(crate) struct VectorQuantProfileConfig {
    pub name: String,
    /// `int8` (global-symmetric absmax, docs/vector-int8-quant.md). `binary`
    /// is retired: the load path maps it to `int8` (which triggers a
    /// recipe-change rebuild), the config-commit path rejects it.
    pub quantizer: String,
    /// Deprecated: ignored since the int8 remap. Kept deserializable so
    /// existing `[vector_quants]` sections still parse.
    #[serde(default)]
    pub centered: bool,
}

/// Desired state for vector quantization (docs/vector-index-design.md).
/// `None` (section absent from TOML) means the built-in default profile;
/// an explicit empty `profiles` list means opted out.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub(crate) struct VectorQuantsConfig {
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub profiles: Vec<VectorQuantProfileConfig>,
}

impl VectorQuantsConfig {
    /// The day-1 desired state used when the TOML section is absent.
    pub(crate) fn builtin_default() -> Self {
        Self {
            default: Some("default".to_string()),
            profiles: vec![VectorQuantProfileConfig {
                name: "default".to_string(),
                quantizer: "int8".to_string(),
                centered: false,
            }],
        }
    }
}

/// Resolves the effective desired state: absent section = built-in default.
pub(crate) fn effective_vector_quants(config: &SystemConfig) -> VectorQuantsConfig {
    config
        .vector_quants
        .clone()
        .unwrap_or_else(VectorQuantsConfig::builtin_default)
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub(crate) struct SystemConfig {
    #[serde(default = "default_true")]
    pub remove_unavailable_files: bool,
    #[serde(default = "default_true")]
    pub scan_images: bool,
    #[serde(default = "default_true")]
    pub scan_video: bool,
    #[serde(default)]
    pub scan_audio: bool,
    #[serde(default)]
    pub scan_html: bool,
    #[serde(default)]
    pub scan_pdf: bool,
    /// Probe videos for an appended platform outro (TikTok end cards) at scan
    /// time, so thumbnails and frames stop sampling the card
    /// (docs/video-outro-detection-design.md §8). Subordinate to `scan_video`:
    /// off when video scanning is off, regardless of this. Turning it off does
    /// not revert visuals already regenerated against a trimmed range (§8.1).
    #[serde(default = "default_true")]
    pub detect_outros: bool,
    /// Accepted names: `jpeg`, `webp`; unknown names are ignored
    /// (docs/thumbnail-format-implementation.md §2, R5).
    ///
    /// Which container formats stored thumbnails may use.
    ///
    /// It *constrains* the format rules rather than deciding anything: with
    /// `webp` absent every WebP verdict becomes JPEG (alpha flattened), with
    /// `jpeg` absent every JPEG verdict becomes WebP — the
    /// storage-constrained deployment, which knowingly pays WebP's measured
    /// 2.2-2.7x decode cost in the grid. A list naming neither is treated as
    /// the default with a warning and never rejected at commit: the settings
    /// UI round-trips the whole config, so a reject would break every
    /// unrelated save.
    ///
    /// Changing it regenerates the affected renditions on the next scan; the
    /// database file only shrinks after the maintenance VACUUM.
    #[serde(default = "default_thumbnail_formats")]
    #[schema(example = json!(["jpeg", "webp"]))]
    pub thumbnail_formats: Vec<String>,
    #[serde(default)]
    pub enable_cron_job: bool,
    #[serde(default = "default_cron_schedule")]
    pub cron_schedule: String,
    #[serde(default)]
    pub cron_jobs: Vec<CronJob>,
    #[serde(default)]
    pub job_settings: Vec<JobSettings>,
    #[serde(default)]
    pub included_folders: Vec<String>,
    #[serde(default)]
    pub excluded_folders: Vec<String>,
    #[serde(default)]
    pub preload_embedding_models: bool,
    /// Whether this DB's search-usable embedding setters contribute their
    /// impl classes to the gateway's eager prewarm set (design §8). Default
    /// true. Rust-only field like `continuous_filescan`; both survive
    /// round-trips through either server — the gateway preserves unknown
    /// keys via its `extra` flatten, and Python's SystemConfig uses
    /// pydantic `extra="allow"` so its saves keep them too (before that,
    /// a Python-side save silently dropped Rust-only keys).
    #[serde(default = "default_true")]
    pub prewarm_embedding_models: bool,
    #[serde(default)]
    pub continuous_filescan: ContinuousFilescanConfig,

    /// Vector quantization desired state; absent = built-in default profile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_quants: Option<VectorQuantsConfig>,

    /// PQL job filters (parsed).
    #[serde(default)]
    pub job_filters: Vec<JobFilter>,
    /// PQL filter applied during file scans (parsed).
    #[serde(default)]
    pub filescan_filter: Option<Match>,

    /// Unknown keys are preserved to keep forward/backward compatibility.
    #[serde(flatten)]
    #[schema(value_type = std::collections::BTreeMap<String, JsonValue>)]
    pub extra: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub(crate) struct ContinuousFilescanConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub poll_interval_secs: Option<u64>,
    #[serde(default)]
    pub included_folders: Vec<String>,
}

fn default_true() -> bool {
    true
}

fn default_cron_schedule() -> String {
    "0 3 * * *".to_string()
}

impl SystemConfig {
    /// [`FormatPolicy`] for this database, folded from `thumbnail_formats`.
    ///
    /// Fold it **once** per scan — at job start, and on every config reload —
    /// and thread the result. It is a parse of a `Vec<String>`, and a list
    /// naming no usable format warns; doing it per dispatched file put that
    /// warning in the log once per file in the library.
    pub(crate) fn format_policy(&self) -> FormatPolicy {
        FormatPolicy::from_names(&self.thumbnail_formats)
    }
}

fn default_thumbnail_formats() -> Vec<String> {
    vec!["jpeg".to_string(), "webp".to_string()]
}

impl Default for SystemConfig {
    fn default() -> Self {
        Self {
            remove_unavailable_files: true,
            scan_images: true,
            scan_video: true,
            scan_audio: false,
            scan_html: false,
            scan_pdf: false,
            detect_outros: true,
            thumbnail_formats: default_thumbnail_formats(),
            enable_cron_job: false,
            cron_schedule: default_cron_schedule(),
            cron_jobs: Vec::new(),
            job_settings: Vec::new(),
            included_folders: Vec::new(),
            excluded_folders: Vec::new(),
            preload_embedding_models: false,
            prewarm_embedding_models: true,
            continuous_filescan: ContinuousFilescanConfig {
                enabled: false,
                poll_interval_secs: None,
                included_folders: Vec::new(),
            },
            vector_quants: None,
            job_filters: Vec::new(),
            filescan_filter: None,
            extra: BTreeMap::new(),
        }
    }
}

pub(crate) struct SystemConfigStore {
    data_dir: PathBuf,
    readonly: bool,
}

// Stores are short-lived. Serialize their read/patch/replace operations,
// including create-on-missing, so two requests cannot both commit from the
// same revision. Never held across validation calls or other async work.
static CONFIG_WRITES: Mutex<()> = Mutex::new(());

/// A strong validator of the exact source, including unknown keys and
/// comments. An absent file differs from an empty one.
fn config_etag(source: Option<&str>) -> String {
    let mut hash = Sha256::new();
    hash.update([u8::from(source.is_some())]);
    hash.update(source.unwrap_or_default().as_bytes());
    format!("\"{:x}\"", hash.finalize())
}

pub(crate) enum ConfigIfMatch<'a> {
    Unconditional,
    Exists,
    /// Without their quotes.
    Tags(Vec<&'a [u8]>),
}

impl ConfigIfMatch<'_> {
    fn check(&self, source: Option<&str>) -> ApiResult<()> {
        let matches = match self {
            Self::Unconditional => true,
            Self::Exists => source.is_some(),
            Self::Tags(tags) => {
                // Apache appends `-gzip` to the tag of a response it compresses.
                let etag = config_etag(source);
                let digest = etag.trim_matches('"').as_bytes();
                tags.iter().any(|tag| tag.starts_with(digest))
            }
        };
        if matches {
            Ok(())
        } else {
            Err(ApiError::new(
                axum::http::StatusCode::PRECONDITION_FAILED,
                "The settings changed since they were read. Nothing was saved. Reload the settings and try again.",
            ))
        }
    }
}

impl SystemConfigStore {
    /// A store rooted at the configured `data_folder`.
    pub(crate) fn from_env() -> Self {
        Self::new(crate::config::runtime().data_folder.clone())
    }

    pub(crate) fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            readonly: crate::db::readonly_mode(),
        }
    }

    pub(crate) fn config_path(&self, index_db: &str) -> PathBuf {
        self.data_dir
            .join("index")
            .join(index_db)
            .join("config.toml")
    }

    /// Reads the stored configuration, creating a missing file from
    /// defaults on writable servers. Read-only servers use the same
    /// defaults in memory for all callers, including cron and prewarm.
    pub(crate) fn load(&self, index_db: &str) -> ApiResult<SystemConfig> {
        let config_path = self.config_path(index_db);
        let source = self.load_source(&config_path)?;
        parse_config(&config_path, source.as_deref())
    }

    /// Read the response and its validator from one snapshot. The jobs API
    /// creates a missing file on writable servers only.
    pub(crate) fn load_with_etag(&self, index_db: &str) -> ApiResult<(SystemConfig, String)> {
        let path = self.config_path(index_db);
        let source = self.load_source(&path)?;
        let config = parse_config(&path, source.as_deref())?;
        Ok((config, config_etag(source.as_deref())))
    }

    fn load_source(&self, path: &Path) -> ApiResult<Option<String>> {
        let source = read_config_source(path)?;
        if source.is_some() || self.readonly {
            return Ok(source);
        }
        let _guard = CONFIG_WRITES.lock().unwrap_or_else(|err| err.into_inner());
        // A save may have won the race to create the file.
        if let Some(source) = read_config_source(path)? {
            return Ok(Some(source));
        }
        let document = new_config_document(&SystemConfig::default())?;
        write_config_document(path, &document)?;
        Ok(Some(document.to_string()))
    }

    /// The same read as [`load`](Self::load) with the create-on-missing side
    /// effect removed: a missing file simply reads as
    /// `SystemConfig::default()`, and nothing is written.
    ///
    /// This is what read paths must use. A plain GET has no business creating
    /// files in the data folder: a read-only server refuses exactly that kind
    /// of on-demand write (see `db::connection::ensure_migrations_allowed`),
    /// a search-only capability client has no config-write entitlement, and a
    /// GET racing a `PUT /api/jobs/config` could otherwise drop a defaults
    /// file on top of the save.
    pub(crate) fn load_readonly(&self, index_db: &str) -> ApiResult<SystemConfig> {
        self.load_for_update(index_db, &ConfigIfMatch::Unconditional)
    }

    /// Reject stale requests before validating any newly scheduled models.
    /// The save checks again after validation, under the write lock.
    pub(crate) fn load_for_update(
        &self,
        index_db: &str,
        condition: &ConfigIfMatch<'_>,
    ) -> ApiResult<SystemConfig> {
        let path = self.config_path(index_db);
        let source = read_config_source(&path)?;
        condition.check(source.as_deref())?;
        parse_config(&path, source.as_deref())
    }

    pub(crate) fn save(&self, index_db: &str, config: &SystemConfig) -> ApiResult<()> {
        self.save_if_matching(index_db, config, &[], &ConfigIfMatch::Unconditional)
    }

    pub(crate) fn ensure_writable(&self) -> ApiResult<()> {
        if self.readonly {
            return Err(ApiError::forbidden(
                "The server is in read-only mode. Choose a writable server to change these settings.",
            ));
        }
        Ok(())
    }

    /// [`save`](Self::save) for a request that removes the stored
    /// `cron_jobs` entries at `removed` (indices into the stored list) and
    /// changes no other entry. Entries with equal fields differ only in their
    /// comments and unknown keys, which the typed request cannot name, so
    /// without the indices the save keeps the first of them. The request's
    /// `cron_jobs` must equal the stored list without those entries, else
    /// the schedule changed since the client read it: 409, nothing written.
    /// Empty `removed` permits ordinary edits. A failed precondition rejects
    /// the entire save with 412, including edits to the rows being removed.
    pub(crate) fn save_if_matching(
        &self,
        index_db: &str,
        config: &SystemConfig,
        removed: &[usize],
        condition: &ConfigIfMatch<'_>,
    ) -> ApiResult<()> {
        self.ensure_writable()?;
        let config_path = self.config_path(index_db);
        let mut normalized = config.clone();
        normalize_folder_lists(&mut normalized);

        let _guard = CONFIG_WRITES.lock().unwrap_or_else(|err| err.into_inner());
        let source = read_config_source(&config_path)?;
        condition.check(source.as_deref())?;
        let document = if let Some(source) = source.as_deref() {
            let before = parse_config(&config_path, Some(source))?;
            let mut document = panoptikon_config::TomlDocument::parse(source).map_err(|err| {
                tracing::error!(error = %err, path = %config_path.display(), "failed to open editable system config");
                ApiError::internal("Failed to edit system configuration")
            })?;
            let cron_rows = (!removed.is_empty())
                .then(|| kept_cron_rows(&before.cron_jobs, &normalized.cron_jobs, removed))
                .transpose()?;
            patch_by_row(&mut document, &before, &normalized, cron_rows).map_err(|err| {
                tracing::error!(error = %err, path = %config_path.display(), "failed to patch system config");
                ApiError::internal("Failed to edit system configuration")
            })?;
            document
        } else if !removed.is_empty() {
            return Err(cron_schedule_changed());
        } else {
            new_config_document(&normalized)?
        };
        write_config_document(&config_path, &document)
    }
}

fn new_config_document(config: &SystemConfig) -> ApiResult<panoptikon_config::TomlDocument> {
    panoptikon_config::TomlDocument::from_serializable(config).map_err(|err| {
        tracing::error!(error = %err, "failed to serialize system config");
        ApiError::internal("Failed to serialize system configuration")
    })
}

fn write_config_document(path: &Path, document: &panoptikon_config::TomlDocument) -> ApiResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            tracing::error!(error = %err, path = %parent.display(), "failed to create config dir");
            ApiError::internal("Failed to prepare config directory")
        })?;
    }
    document.write_atomic(path).map_err(|err| {
        tracing::error!(error = %err, path = %path.display(), "failed to atomically write system config");
        ApiError::internal("Failed to write system configuration")
    })
}

/// Patches `document` from `before` to `after`, matching `job_settings` rows
/// by group and inference ID and `cron_jobs` rows by inference ID instead of
/// by position. The typed rows drop keys they do not know, so a positional
/// patch of reordered or removed rows would leave one row's unknown keys and
/// comments on another. Rows that keep their place use the plain patch.
/// `cron_rows`, when given, is the `cron_jobs` pairing the client named
/// (see [`kept_cron_rows`]) and replaces the matching by identity.
fn patch_by_row(
    document: &mut panoptikon_config::TomlDocument,
    before: &SystemConfig,
    after: &SystemConfig,
    cron_rows: Option<Vec<Option<usize>>>,
) -> anyhow::Result<()> {
    let after_value = toml::Value::try_from(after)?;
    let mut aligned = toml::Value::try_from(before)?;
    let job_settings = match_rows(&before.job_settings, &after.job_settings, |row| {
        (row.group_name.as_str(), row.inference_id.as_deref())
    });
    let cron_jobs = cron_rows.or_else(|| {
        match_rows(&before.cron_jobs, &after.cron_jobs, |row| {
            row.inference_id.as_str()
        })
    });
    for (key, rows) in [("job_settings", job_settings), ("cron_jobs", cron_jobs)] {
        let Some(rows) = rows else { continue };
        let after_rows = after_value[key]
            .as_array()
            .expect("a serialized Vec is an array");
        let before_rows = aligned[key]
            .as_array()
            .expect("a serialized Vec is an array");
        let arranged = rows
            .iter()
            .zip(after_rows)
            .map(|(row, new)| row.map_or_else(|| new.clone(), |index| before_rows[index].clone()))
            .collect();
        document.rearrange_root_array(key, &rows, after_rows)?;
        aligned[key] = toml::Value::Array(arranged);
    }
    document.patch_values(&aligned, &after_value)
}

/// For each `after` row, the `before` row with the same identity, or `None`
/// for a new row. Prefer unchanged rows, then pair by identity in order.
/// Equal requested rows keep their source order. Return `None` when the
/// positional patch already gives the best pairing.
fn match_rows<'a, T: PartialEq, K: PartialEq>(
    before: &'a [T],
    after: &'a [T],
    identity: impl Fn(&'a T) -> K,
) -> Option<Vec<Option<usize>>> {
    let mut taken = vec![false; before.len()];
    let mut rows = vec![None; after.len()];
    for (row, new) in rows.iter_mut().zip(after) {
        *row = before
            .iter()
            .enumerate()
            .position(|(index, old)| !taken[index] && old == new);
        if let Some(index) = *row {
            taken[index] = true;
        }
    }
    // Rescheduling [1, 8] as [8, 8] or clearing several group caps can
    // leave as many exact matches in place as a reorder. Keep all owners
    // where they are in that case, even if the request also appends rows.
    if before.len() <= after.len()
        && before
            .iter()
            .zip(after)
            .all(|(old, new)| identity(old) == identity(new))
        && before
            .iter()
            .zip(after)
            .filter(|(old, new)| old == new)
            .count()
            == taken.iter().filter(|&&matched| matched).count()
    {
        return None;
    }

    for (target, new) in after.iter().enumerate() {
        if rows[target].is_some() {
            continue;
        }
        let Some(mut index) = before
            .iter()
            .enumerate()
            .position(|(i, old)| !taken[i] && identity(old) == identity(new))
        else {
            continue;
        };
        taken[index] = true;
        // A genuine reorder or removal may accompany the same edit. Insert
        // this source among earlier matches for indistinguishable targets
        // without disturbing a swap of two distinct values.
        for (prior, value) in rows[..target].iter_mut().zip(after) {
            if let Some(previous) = prior
                && *previous > index
                && value == new
            {
                std::mem::swap(previous, &mut index);
            }
        }
        rows[target] = Some(index);
    }
    Some(rows)
}

/// The pairing of a save that removes the stored `cron_jobs` entries at
/// `removed`: every other stored entry, in order. 409 unless `after` is
/// exactly `before` without those entries.
fn kept_cron_rows(
    before: &[CronJob],
    after: &[CronJob],
    removed: &[usize],
) -> ApiResult<Vec<Option<usize>>> {
    if removed.iter().any(|&index| index >= before.len()) {
        return Err(cron_schedule_changed());
    }
    let kept: Vec<usize> = (0..before.len())
        .filter(|index| !removed.contains(index))
        .collect();
    let unchanged = kept.len() == after.len()
        && kept
            .iter()
            .zip(after)
            .all(|(&index, new)| before[index] == *new);
    if !unchanged {
        return Err(cron_schedule_changed());
    }
    Ok(kept.into_iter().map(Some).collect())
}

fn cron_schedule_changed() -> ApiError {
    ApiError::new(
        axum::http::StatusCode::CONFLICT,
        "The cron schedule changed since it was read. Nothing was removed; select the entries again.",
    )
}

fn read_config_source(config_path: &Path) -> ApiResult<Option<String>> {
    match fs::read_to_string(config_path) {
        Ok(source) => Ok(Some(source)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => {
            tracing::error!(error = %err, path = %config_path.display(), "failed to read system config");
            Err(ApiError::internal("Failed to read system configuration"))
        }
    }
}

fn parse_config(config_path: &Path, source: Option<&str>) -> ApiResult<SystemConfig> {
    let Some(raw) = source else {
        return Ok(SystemConfig::default());
    };
    let mut config: SystemConfig = toml::from_str(raw).map_err(|err| {
        tracing::error!(error = %err, path = %config_path.display(), "failed to parse system config");
        ApiError::internal("Failed to parse system configuration")
    })?;

    normalize_folder_lists(&mut config);
    Ok(config)
}

fn normalize_folder_lists(config: &mut SystemConfig) {
    if !config.included_folders.is_empty() {
        config.included_folders = normalize_folder_list(&config.included_folders);
    }
    if !config.excluded_folders.is_empty() {
        config.excluded_folders = normalize_folder_list(&config.excluded_folders);
    }
    if !config.continuous_filescan.included_folders.is_empty() {
        config.continuous_filescan.included_folders =
            normalize_folder_list(&config.continuous_filescan.included_folders);
    }
}

/// Applies the same path cleanup used when a scan configuration is saved.
pub(crate) fn normalize_folder_list(folder_list: &[String]) -> Vec<String> {
    folder_list
        .iter()
        .filter_map(|entry| {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                return None;
            }
            Some(normalize_path(trimmed))
        })
        .collect()
}

fn normalize_path(path: &str) -> String {
    let trimmed = path.trim();
    let mut buf = PathBuf::from(trimmed);
    if !buf.is_absolute()
        && let Ok(cwd) = env::current_dir()
    {
        buf = cwd.join(buf);
    }

    let mut normalized = PathBuf::new();
    for component in buf.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = normalized.pop();
            }
            Component::Prefix(_) | Component::RootDir => normalized.push(component.as_os_str()),
            Component::Normal(part) => normalized.push(part),
        }
    }

    ensure_trailing_separator(&normalized)
}

fn ensure_trailing_separator(path: &Path) -> String {
    let mut out = path.to_string_lossy().to_string();
    if !out.ends_with(['\\', '/']) {
        out.push(std::path::MAIN_SEPARATOR);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::StatusCode, response::IntoResponse};
    use tempfile::TempDir;

    // Ensures missing config files are created with defaults.
    #[test]
    fn load_creates_default_config_when_missing() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let config = store.load("default").unwrap();

        let default = SystemConfig::default();
        assert_eq!(
            config.remove_unavailable_files,
            default.remove_unavailable_files
        );
        assert_eq!(config.scan_images, default.scan_images);
        assert_eq!(config.scan_video, default.scan_video);
        assert_eq!(config.detect_outros, default.detect_outros);
        assert!(config.detect_outros, "outro detection is opt-out");
        assert!(config.job_filters.is_empty());
        assert!(config.filescan_filter.is_none());
        assert!(store.config_path("default").exists());
    }

    // Ensures job_filters and filescan_filter parse as PQL and round-trip with extra fields preserved.
    #[test]
    fn pql_fields_round_trip() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());

        let raw = r#"
scan_images = true
scan_video = false
detect_outros = false

job_filters = [
  { setter_names = ["file_scan"], pql_query = { match = { gt = { size = 10 } } } }
]

filescan_filter = { match = { or = [
  { contains = { path = "png" } },
  { eq = { type = "image/png" } }
] } }

some_future_key = { a = 1, b = [1, 2, 3] }
"#;

        let path = store.config_path("default");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, raw).unwrap();

        let loaded = store.load("default").unwrap();
        assert_eq!(loaded.job_filters.len(), 1);
        assert!(loaded.filescan_filter.is_some());
        assert!(loaded.extra.contains_key("some_future_key"));
        assert!(!loaded.detect_outros);

        store.save("default", &loaded).unwrap();

        let reloaded = store.load("default").unwrap();
        assert_eq!(reloaded.job_filters.len(), loaded.job_filters.len());
        assert!(reloaded.filescan_filter.is_some());
        assert!(reloaded.extra.contains_key("some_future_key"));
        assert!(!reloaded.detect_outros);
    }

    #[test]
    fn save_patches_only_changed_fields_and_preserves_toml_layout() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let path = store.config_path("default");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let raw = concat!(
            "# hand-written database settings\n",
            "future_key = 'leave me first'\n",
            "scan_images = true # image note\n",
            "# video note\n",
            "scan_video = true\n",
        );
        fs::write(&path, raw).unwrap();
        let mut config = store.load("default").unwrap();
        // A key the file has never carried keeps its serde default and is not
        // written back: a new setting reaches existing databases without a
        // migration and without rewriting hand-edited config (design §8).
        assert!(config.detect_outros);
        config.scan_video = false;
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            raw.replace("scan_video = true", "scan_video = false")
        );
    }

    fn write_config(store: &SystemConfigStore, raw: &str) -> PathBuf {
        let path = store.config_path("default");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, raw).unwrap();
        path
    }

    fn setting(
        group: &str,
        id: Option<&str>,
        batch: Option<i64>,
        threshold: Option<f64>,
    ) -> JobSettings {
        JobSettings {
            group_name: group.into(),
            inference_id: id.map(Into::into),
            default_batch_size: batch,
            default_threshold: threshold,
        }
    }

    fn cron(id: &str, batch: Option<i64>, threshold: Option<f64>) -> CronJob {
        CronJob {
            inference_id: id.into(),
            batch_size: batch,
            threshold,
        }
    }

    #[test]
    fn readonly_config_store_leaves_missing_and_existing_files_untouched() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore {
            data_dir: tmp.path().to_path_buf(),
            readonly: true,
        };
        let path = store.config_path("default");
        let mut config = store.load("default").unwrap();
        assert!(config.scan_images);
        config.scan_images = false;
        let error = store.ensure_writable().unwrap_err();
        assert!(error.detail().contains("read-only"));
        assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
        let error = store.save("default", &config).unwrap_err();
        assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
        assert!(!path.parent().unwrap().exists());

        let raw = "scan_images = false\ncron_jobs = [{ inference_id = 'tags/a' }]\n";
        write_config(&store, raw);
        let (mut current, tag) = store.load_with_etag("default").unwrap();
        assert!(!current.scan_images);
        current.cron_jobs.clear();
        let condition = ConfigIfMatch::Tags(vec![tag.trim_matches('"').as_bytes()]);
        let error = store
            .save_if_matching("default", &current, &[0], &condition)
            .unwrap_err();
        assert_eq!(error.into_response().status(), StatusCode::FORBIDDEN);
        assert_eq!(fs::read_to_string(path).unwrap(), raw);
    }

    #[test]
    fn config_etag_covers_the_exact_source_and_distinguishes_a_missing_file() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let path = store.config_path("default");
        let readonly = SystemConfigStore {
            data_dir: tmp.path().to_path_buf(),
            readonly: true,
        };
        assert!(readonly.load("default").unwrap().scan_images);
        let (_, absent) = readonly.load_with_etag("default").unwrap();
        assert!(!path.exists());
        assert_ne!(absent, config_etag(Some("")));
        let (_, created) = store.load_with_etag("default").unwrap();
        let raw = fs::read_to_string(&path).unwrap();
        assert_ne!(absent, created);
        assert_eq!(created, config_etag(Some(&raw)));
        assert_eq!(created.len(), 66);
        assert!(created.starts_with('"') && created.ends_with('"'));
        assert_eq!(readonly.load_with_etag("default").unwrap().1, created);
        store
            .load_for_update("default", &ConfigIfMatch::Exists)
            .unwrap();

        fs::remove_file(&path).unwrap();
        for condition in [
            ConfigIfMatch::Exists,
            ConfigIfMatch::Tags(vec![created.trim_matches('"').as_bytes()]),
        ] {
            let error = store
                .save_if_matching("default", &SystemConfig::default(), &[], &condition)
                .unwrap_err();
            assert_eq!(
                error.into_response().status(),
                StatusCode::PRECONDITION_FAILED
            );
            assert!(!path.exists());
        }
    }

    #[test]
    fn config_etag_rejects_changes_to_only_the_removed_entry_or_its_comments() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "cron_jobs = [\n",
            "  # first nightly\n",
            "  { inference_id = 'tags/a', batch_size = 1, owner = 'jobA' },\n",
            "  { inference_id = 'tags/b', owner = 'jobB' },\n",
            "]\n",
        );
        for changed in [
            raw.replace("tags/a", "tags/c"),
            raw.replace("batch_size = 1", "batch_size = 8"),
            raw.replace("jobA", "replacement"),
            raw.replace("first nightly", "new note"),
        ] {
            let path = write_config(&store, raw);
            let (mut config, etag) = store.load_with_etag("default").unwrap();
            let condition = ConfigIfMatch::Tags(vec![etag.trim_matches('"').as_bytes()]);
            config.cron_jobs.remove(0);
            store.load_for_update("default", &condition).unwrap();
            // A second editor changes only the row omitted from the PUT.
            fs::write(&path, &changed).unwrap();
            let current = store.load_readonly("default").unwrap();
            assert!(kept_cron_rows(&current.cron_jobs, &config.cron_jobs, &[0]).is_ok());
            let error = store
                .save_if_matching("default", &config, &[0], &condition)
                .unwrap_err();
            assert_eq!(
                error.into_response().status(),
                StatusCode::PRECONDITION_FAILED
            );
            let error = store.load_for_update("default", &condition).unwrap_err();
            assert_eq!(
                error.into_response().status(),
                StatusCode::PRECONDITION_FAILED
            );
            assert_eq!(fs::read_to_string(path).unwrap(), changed);
        }
    }

    #[test]
    fn config_etag_allows_only_one_concurrent_update_from_a_revision() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let (mut images, etag) = store.load_with_etag("default").unwrap();
        let mut video = images.clone();
        images.scan_images = false;
        video.scan_video = false;
        let barrier = std::sync::Barrier::new(2);
        let save = |config: &SystemConfig| {
            let condition = ConfigIfMatch::Tags(vec![etag.trim_matches('"').as_bytes()]);
            barrier.wait();
            store.save_if_matching("default", config, &[], &condition)
        };
        let (a, b) = std::thread::scope(|scope| {
            let a = scope.spawn(|| save(&images));
            let b = save(&video);
            (a.join().unwrap(), b)
        });
        assert_ne!(a.is_ok(), b.is_ok());
        let error = a.and(b).unwrap_err();
        assert_eq!(
            error.into_response().status(),
            StatusCode::PRECONDITION_FAILED
        );
        let saved = store.load("default").unwrap();
        assert_ne!(saved.scan_images, saved.scan_video);
    }

    #[test]
    fn save_rescheduling_equal_cron_jobs_keeps_owners_for_a_following_removal() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let first = concat!(
            "  # first nightly\n",
            "  { inference_id = 'tags/a', batch_size = 1, owner = 'jobA' },\n",
        );
        let second = concat!(
            "  # second nightly\n",
            "  { inference_id = 'tags/a', batch_size = 0x8, owner = 'jobB' },\n",
        );
        let raw = format!("cron_jobs = [\n{first}{second}]\n");
        let path = write_config(&store, &raw);
        let mut config = store.load("default").unwrap();
        config.cron_jobs[0].batch_size = Some(8);
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            raw.replace(" = 1,", " = 8,")
        );

        let (mut updated, tag) = store.load_with_etag("default").unwrap();
        assert_eq!(updated.cron_jobs, config.cron_jobs);
        updated.cron_jobs.remove(0);
        store
            .save_if_matching(
                "default",
                &updated,
                &[0],
                &ConfigIfMatch::Tags(vec![tag.trim_matches('"').as_bytes()]),
            )
            .unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), raw.replace(first, ""));
    }

    #[test]
    fn save_clearing_duplicate_group_caps_keeps_owners_and_thresholds() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "# first group\n[[job_settings]]\ngroup_name = 'tags'\n",
            "default_batch_size = 1\ndefault_threshold = 0.3\nowner = 'A'\n",
            "# second group\n[[job_settings]]\ngroup_name = 'tags'\n",
            "default_batch_size = 2\ndefault_threshold = 0.4\nowner = 'B'\n",
            "# third group\n[[job_settings]]\ngroup_name = 'tags'\n",
            "default_threshold = 0.3\nowner = 'C'\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        for row in &mut config.job_settings {
            row.default_batch_size = None;
        }
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            raw.replace("default_batch_size = 1\n", "")
                .replace("default_batch_size = 2\n", "")
        );
        assert_eq!(
            store.load("default").unwrap().job_settings,
            config.job_settings
        );
    }

    #[test]
    fn match_rows_keeps_equal_targets_stable_during_reorders_and_swaps() {
        let a = cron("tags/a", Some(1), None);
        let b = cron("tags/a", Some(8), None);
        let other = cron("tags/b", None, None);
        let before = [&a, &b, &other];
        let pairing =
            |after: &[&CronJob]| match_rows(&before, after, |job| job.inference_id.as_str());
        assert_eq!(
            pairing(&[&b, &b, &other, &a]),
            Some(vec![Some(1), None, Some(2), Some(0)])
        );
        assert_eq!(
            pairing(&[&b, &a, &other]),
            Some(vec![Some(1), Some(0), Some(2)])
        );
        assert_eq!(
            pairing(&[&other, &b, &b, &b]),
            Some(vec![Some(2), Some(0), Some(1), None])
        );
        assert_eq!(pairing(&[&b, &b]), Some(vec![Some(0), Some(1)]));
        assert_eq!(pairing(&[&b, &b, &other, &other]), None);
    }

    // The upgrade-review control3 save: the request lists the model row first
    // and changes the group threshold. Keys the typed rows do not know and
    // comments stay with their own row instead of their old position.
    #[test]
    fn save_keeps_job_setting_rows_whole_when_the_request_reorders_them() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "job_settings = [\n",
            "  # group row\n",
            "  { group_name = \"tags\", default_batch_size = 8, default_threshold = 0.4, custom_owner = \"group\" },\n",
            "  { group_name = \"tags\", inference_id = \"tags/stub-flaky\", default_batch_size = 0x6, custom_owner = \"model\" },\n",
            "]\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        config.job_settings = vec![
            setting("tags", Some("tags/stub-flaky"), Some(6), None),
            setting("tags", None, Some(8), Some(0.41)),
        ];
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            concat!(
                "job_settings = [\n",
                "  { group_name = \"tags\", inference_id = \"tags/stub-flaky\", default_batch_size = 0x6, custom_owner = \"model\" },\n",
                "  # group row\n",
                "  { group_name = \"tags\", default_batch_size = 8, default_threshold = 0.41, custom_owner = \"group\" },\n",
                "]\n",
            )
        );
        assert_eq!(
            store.load("default").unwrap().job_settings,
            config.job_settings
        );
    }

    // Reorder, change, remove and add in one save of array-of-tables rows:
    // each kept row keeps its header comment, unknown keys (including a
    // sub-table and dates) and number spelling; the removed row's keys go
    // with it and the new row gets none of them.
    #[test]
    fn save_matches_cron_job_tables_by_inference_id() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "enable_cron_job = true\n",
            "\n",
            "# clip nightly\n",
            "[[cron_jobs]]\n",
            "inference_id = \"clip/a\"\n",
            "batch_size = 0x8 # hex cap\n",
            "added = 2026-12-01\n",
            "\n",
            "# tags review\n",
            "[[cron_jobs]]\n",
            "inference_id = \"tags/b\"\n",
            "threshold = 0.25\n",
            "\n",
            "[cron_jobs.note]\n",
            "by = \"ops\"\n",
            "at = 2026-11-30T10:00:00Z\n",
            "\n",
            "[[cron_jobs]]\n",
            "inference_id = \"doctr/c\"\n",
            "owner = \"doctr\"\n",
            "\n",
            "[continuous_filescan]\n",
            "enabled = false\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        config.cron_jobs = vec![
            cron("tags/b", None, Some(0.3)),
            cron("clip/a", Some(8), None),
            cron("ocr/d", None, None),
        ];
        store.save("default", &config).unwrap();
        let rendered = fs::read_to_string(path).unwrap();
        assert_eq!(
            rendered,
            concat!(
                "enable_cron_job = true\n",
                "\n",
                "# tags review\n",
                "[[cron_jobs]]\n",
                "inference_id = \"tags/b\"\n",
                "threshold = 0.3\n",
                "\n",
                "[cron_jobs.note]\n",
                "by = \"ops\"\n",
                "at = 2026-11-30T10:00:00Z\n",
                "\n",
                "# clip nightly\n",
                "[[cron_jobs]]\n",
                "inference_id = \"clip/a\"\n",
                "batch_size = 0x8 # hex cap\n",
                "added = 2026-12-01\n",
                "[[cron_jobs]]\n",
                "inference_id = \"ocr/d\"\n",
                "\n",
                "[continuous_filescan]\n",
                "enabled = false\n",
            )
        );
        assert_eq!(store.load("default").unwrap().cron_jobs, config.cron_jobs);
    }

    // upgrade-review/dupes: a request that collapses two group rows into one
    // drops the second row with its own keys; the model row keeps its keys.
    #[test]
    fn save_drops_a_collapsed_duplicate_row_without_moving_its_keys() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "job_settings = [\n",
            " { group_name = \"tags\", default_batch_size = 8, custom_owner = \"groupA\" },\n",
            " { group_name = \"tags\", default_threshold = 0.4, custom_owner = \"groupB\" },\n",
            " { group_name = \"tags\", inference_id = \"tags/stub-flaky\", default_batch_size = 6, custom_owner = \"model\" },\n",
            "]\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        config.job_settings = vec![
            setting("tags", None, Some(8), Some(0.41)),
            setting("tags", Some("tags/stub-flaky"), Some(6), None),
        ];
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            concat!(
                "job_settings = [\n",
                " { group_name = \"tags\", default_batch_size = 8, custom_owner = \"groupA\" , default_threshold = 0.41},\n",
                " { group_name = \"tags\", inference_id = \"tags/stub-flaky\", default_batch_size = 6, custom_owner = \"model\" },\n",
                "]\n",
            )
        );
    }

    // upgrade-review/duplicate-schedule: rescheduling a model listed twice
    // updates the first of its rows; the other model's row keeps its keys.
    #[test]
    fn save_keeps_cron_row_keys_when_a_duplicate_schedule_collapses() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "cron_jobs = [\n",
            " { inference_id = \"tags/stub-flaky\", batch_size = 1, custom_owner = \"jobA\" },\n",
            " { inference_id = \"tags/stub-flaky\", batch_size = 1, custom_owner = \"jobB\" },\n",
            " { inference_id = \"tags/stub-loadfail\", batch_size = 6, custom_owner = \"other\" },\n",
            "]\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        config.cron_jobs = vec![
            cron("tags/stub-flaky", Some(8), None),
            cron("tags/stub-loadfail", Some(6), None),
        ];
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            concat!(
                "cron_jobs = [\n",
                " { inference_id = \"tags/stub-flaky\", batch_size = 8, custom_owner = \"jobA\" },\n",
                " { inference_id = \"tags/stub-loadfail\", batch_size = 6, custom_owner = \"other\" },\n",
                "]\n",
            )
        );
    }

    // Rows sharing an identity pair an unchanged row first, then in order:
    // dropping one duplicate keeps the other's own keys.
    #[test]
    fn save_pairs_duplicate_job_setting_rows_by_value_then_order() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "job_settings = [\n",
            "  { group_name = \"tags\", default_batch_size = 8, note = \"a\" },\n",
            "  { group_name = \"tags\", default_batch_size = 6, note = \"b\" },\n",
            "  { group_name = \"clip\", note = \"c\" },\n",
            "]\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        config.job_settings = vec![
            setting("tags", None, Some(6), None),
            setting("clip", None, None, None),
        ];
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            concat!(
                "job_settings = [\n",
                "  { group_name = \"tags\", default_batch_size = 6, note = \"b\" },\n",
                "  { group_name = \"clip\", note = \"c\" },\n",
                "]\n",
            )
        );

        // No unchanged duplicate: the first stored row of that identity is kept.
        write_config(&store, raw);
        config.job_settings = vec![
            setting("clip", None, None, Some(0.5)),
            setting("tags", None, Some(4), None),
        ];
        store.save("default", &config).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            concat!(
                "job_settings = [\n",
                "  { group_name = \"clip\", note = \"c\" , default_threshold = 0.5},\n",
                "  { group_name = \"tags\", default_batch_size = 4, note = \"a\" },\n",
                "]\n",
            )
        );
    }

    // Two schedules of one model with equal fields (the e2e duplicate_schedule
    // state after a reschedule), told apart only by their comments and
    // unknown keys. Without indices the save keeps the first (the old
    // behavior, wrong when the second was ticked); the named entry goes with
    // its own comment and keys, and the others stay whole.
    #[test]
    fn save_removing_cron_jobs_drops_the_named_entry_of_equal_ones() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "cron_jobs = [\n",
            "  # first nightly\n",
            "  { inference_id = \"tags/stub-flaky\", batch_size = 8, custom_owner = \"jobA\" },\n",
            "  # second nightly\n",
            "  { inference_id = \"tags/stub-flaky\", batch_size = 8, custom_owner = \"jobB\" },\n",
            "  { inference_id = \"tags/stub-loadfail\", batch_size = 6, custom_owner = \"other\" },\n",
            "]\n",
        );
        let first = concat!(
            "  # first nightly\n",
            "  { inference_id = \"tags/stub-flaky\", batch_size = 8, custom_owner = \"jobA\" },\n",
        );
        let second = concat!(
            "  # second nightly\n",
            "  { inference_id = \"tags/stub-flaky\", batch_size = 8, custom_owner = \"jobB\" },\n",
        );
        let path = write_config(&store, raw);
        let mut config = store.load("default").unwrap();
        config.cron_jobs.remove(0);

        store.save("default", &config).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), raw.replace(second, ""));

        write_config(&store, raw);
        store
            .save_if_matching("default", &config, &[0], &ConfigIfMatch::Unconditional)
            .unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), raw.replace(first, ""));

        write_config(&store, raw);
        store
            .save_if_matching("default", &config, &[1], &ConfigIfMatch::Unconditional)
            .unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), raw.replace(second, ""));

        // Both, with the unrelated entry left alone.
        write_config(&store, raw);
        config.cron_jobs.remove(0);
        store
            .save_if_matching("default", &config, &[1, 0], &ConfigIfMatch::Unconditional)
            .unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            raw.replace(first, "").replace(second, "")
        );
        assert_eq!(store.load("default").unwrap().cron_jobs, config.cron_jobs);
    }

    // The indices must describe the request against the stored schedule:
    // anything else means the client read another schedule (or a shifted
    // one), so nothing is written rather than the wrong entry removed.
    #[test]
    fn save_removing_cron_jobs_refuses_indices_the_stored_schedule_does_not_match() {
        let tmp = TempDir::new().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let raw = concat!(
            "cron_jobs = [\n",
            "  { inference_id = \"tags/a\", batch_size = 8, note = \"a\" },\n",
            "  { inference_id = \"tags/b\", note = \"b\" },\n",
            "]\n",
        );
        let path = write_config(&store, raw);
        let stored = store.load("default").unwrap();
        let conflict = |config: &SystemConfig, removed: &[usize]| {
            let error = store
                .save_if_matching("default", config, removed, &ConfigIfMatch::Unconditional)
                .unwrap_err();
            assert_eq!(
                axum::response::IntoResponse::into_response(error).status(),
                axum::http::StatusCode::CONFLICT
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), raw);
        };
        let mut without_a = stored.clone();
        without_a.cron_jobs.remove(0);
        // Out of range.
        conflict(&without_a, &[2]);
        // Names the other entry.
        conflict(&without_a, &[1]);
        // Also edits a kept entry.
        let mut edited = without_a.clone();
        edited.cron_jobs[0].batch_size = Some(4);
        conflict(&edited, &[0]);
        // Removes nothing that the request lacks.
        conflict(&stored, &[0]);
        // No stored file: nothing to remove from.
        let empty = SystemConfigStore::new(tmp.path().join("fresh"));
        let error = empty
            .save_if_matching("default", &without_a, &[0], &ConfigIfMatch::Unconditional)
            .unwrap_err();
        assert_eq!(
            axum::response::IntoResponse::into_response(error).status(),
            axum::http::StatusCode::CONFLICT
        );
        assert!(!empty.config_path("default").exists());
        // Unrelated keys may change in the same save; the entries stay paired.
        let mut other_keys = without_a.clone();
        other_keys.enable_cron_job = true;
        store
            .save_if_matching("default", &other_keys, &[0], &ConfigIfMatch::Unconditional)
            .unwrap();
        let rendered = fs::read_to_string(&path).unwrap();
        assert!(
            rendered.contains(concat!(
                "cron_jobs = [\n",
                "  { inference_id = \"tags/b\", note = \"b\" },\n",
                "]\n",
            )),
            "{rendered}"
        );
        let reloaded = store.load("default").unwrap();
        assert!(reloaded.enable_cron_job);
        assert_eq!(reloaded.cron_jobs, other_keys.cron_jobs);
    }
}
