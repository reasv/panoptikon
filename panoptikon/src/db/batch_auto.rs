//! The one-time "batch size becomes auto" configuration migration.
//!
//! Before the upgrade a stored batch size was the size every batch used, and
//! nothing recorded who chose it: the setup wizard and the Scan page wrote the
//! registry default into `job_settings[].default_batch_size`, and scheduling
//! from Scan copied the group's number into `cron_jobs[].batch_size`. After
//! the upgrade a stored number is a maximum and absence means auto. So, once
//! per index database, the migration removes each stored number equal to the
//! default its row had before the upgrade, and keeps every other positive
//! number as a maximum at the same scope. A nonpositive number is removed
//! too and is unset from now on. Earlier releases ignored one in a schedule
//! entry but ran a nonpositive group or per-id setting at batch size 1, so
//! removing that is logged as a possible increase.
//!
//! Each row is compared on its own against [`LEGACY_GROUPS`], frozen from the
//! released registries: never the live registry, current defaults or the
//! user's other rows. A row whose pre-upgrade default is unknown (a custom
//! group, or an inference id no release shipped) keeps its number.
//!
//! The stamp row in the index database is written even if the rewrite failed,
//! which leaves every number as a maximum; a missing `config.toml` is
//! skipped, not seeded; read-only mode does nothing. A stamped database is
//! never migrated again. See docs/batch-calibration-design.md, "Batch size
//! UX".

use std::fs;
use std::io;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};

use crate::db::system_config::{SystemConfig, SystemConfigStore};
use crate::jobs::extraction::{ModelMetadata, resolve_job_defaults};

const STAMP_PRESENT_SQL: &str = "SELECT COUNT(*) FROM batch_auto_migration WHERE id = 1";

const INSERT_STAMP_SQL: &str = "INSERT OR IGNORE INTO batch_auto_migration (id) VALUES (1)";

/// One group of the built-in registry as released before the upgrade.
struct LegacyGroup {
    name: &'static str,
    default_batch_size: i64,
    /// Every id the group shipped in any release.
    inference_ids: &'static [&'static str],
}

/// `group.<name>.metadata.default_batch_size` and the inference ids of
/// `python/inferio/config/inference.toml` at release tags v0.1.0 to v0.1.10.
/// Every release has the same defaults, and so does the Python-legacy
/// registry, whose ids are a subset. No release set a per-id
/// `default_batch_size`, so an id's default is its group's. Frozen: a later
/// registry change must not change which stored numbers count as defaults.
const LEGACY_GROUPS: &[LegacyGroup] = &[
    LegacyGroup {
        name: "tags",
        default_batch_size: 64,
        inference_ids: &[
            "moondream-2b-25-03",
            "moondream-2b-25-03-clothing",
            "wd-convnext-tagger-v3",
            "wd-eva02-large-tagger-v3",
            "wd-swinv2-tagger-v3",
            "wd-vit-large-tagger-v3",
            "wd-vit-tagger-v3",
        ],
    },
    LegacyGroup {
        name: "tagmatch",
        default_batch_size: 5,
        inference_ids: &["danbooru", "danbooru-saucenao"],
    },
    LegacyGroup {
        name: "doctr",
        default_batch_size: 64,
        inference_ids: &[
            "db_resnet50_crnn_mobilenet_v3_large",
            "db_resnet50_crnn_mobilenet_v3_small",
            "db_resnet50_crnn_vgg16_bn",
            "db_resnet50_master",
            "db_resnet50_parseq",
            "db_resnet50_vitstr_base",
            "db_resnet50_vitstr_small",
            "dots_ocr",
            "easyocr_standard_en",
            "easyocr_standard_en_ch_sim",
            "easyocr_standard_en_ja",
        ],
    },
    LegacyGroup {
        name: "florence2",
        default_batch_size: 4,
        inference_ids: &[
            "msft_large-caption",
            "msft_large-detailed",
            "msft_large-more-detailed",
            "msft_large-ocr",
        ],
    },
    LegacyGroup {
        name: "vlm",
        default_batch_size: 4,
        inference_ids: &[
            "moondream-2b-25-03-long",
            "moondream-2b-25-03-norm",
            "moondream-2b-25-03-ocr",
            "moondream-2b-25-03-short",
            "moondream-2b-25-03-tags",
        ],
    },
    LegacyGroup {
        name: "textembed",
        default_batch_size: 64,
        inference_ids: &[
            "all-MiniLM-L6-v2",
            "all-mpnet-base-v2",
            "jina-embeddings-v3-api",
            "stella_en_1.5B_v5",
            "stella_en_400M_v5",
        ],
    },
    LegacyGroup {
        name: "whisper",
        default_batch_size: 4,
        inference_ids: &[
            "base",
            "base.en",
            "distil-large-v2",
            "distil-medium.en",
            "distil-small.en",
            "distill-large-v3",
            "large",
            "large-v1",
            "large-v2",
            "large-v3",
            "medium",
            "medium.en",
            "small",
            "small.en",
            "tiny",
            "tiny.en",
        ],
    },
    LegacyGroup {
        name: "clip",
        default_batch_size: 64,
        inference_ids: &[
            "PE-Core-L-14-336_meta",
            "PE-Core-bigG-14-448_meta",
            "ViT-B-16-SigLIP2-384_webli",
            "ViT-B-32-256_datacomp_s34b_b86k",
            "ViT-B-32_datacomp_xl_s13b_b90k",
            "ViT-B-32_openai",
            "ViT-H-14-378-quickgelu_dfn5b",
            "ViT-H-14-quickgelu_dfn5b",
            "ViT-L-14_openai",
            "ViT-SO400M-14-SigLIP-384_webli",
            "ViT-SO400M-14-SigLIP_webli",
            "ViT-g-14_laion2b_s34b_b88k",
            "apple_MobileCLIP-B-LT",
            "apple_MobileCLIP-S1",
            "apple_MobileCLIP-S2",
            "coca_ViT-B-32_mscoco_finetuned_laion2b_s13b_b90k",
            "coca_ViT-L-14_mscoco_finetuned_laion2b_s13b_b90k",
            "convnext_base_laion400m_s13b_b51k",
            "convnext_base_w_320_laion_aesthetic_s13b_b82k_augreg",
            "convnext_base_w_laion2b_s13b_b82k_augreg",
            "convnext_large_d_320_laion2b_s29b_b131k_ft_soup",
            "convnext_xxlarge_laion2b_s34b_b82k_augreg_soup",
            "imageomics_bioclip",
            "jina-clip-v2-api",
            "marqo-fashionCLIP",
            "marqo-fashionSigLIP",
            "microsoft_BiomedCLIP-PubMedBERT_256-vit_base_patch16_224",
            "mrzjy_GenshinImpact-CLIP-ViT-B-16-laion2B-s34B-b88K",
            "mrzjy_GenshinImpact-ViT-SO400M-14_SigLIP-384",
            "nemotron-embed-vl-1b-v2",
            "open-clip-vit-h-nsfw-finetune",
            "qwen3-vl-embedding-2b",
            "qwen3-vl-embedding-8b",
        ],
    },
    LegacyGroup {
        name: "tclip",
        default_batch_size: 64,
        inference_ids: &[
            "PE-Core-L-14-336_meta",
            "PE-Core-bigG-14-448_meta",
            "ViT-B-16-SigLIP2-384_webli",
            "ViT-B-32-256_datacomp_s34b_b86k",
            "ViT-B-32_datacomp_xl_s13b_b90k",
            "ViT-B-32_openai",
            "ViT-H-14-378-quickgelu_dfn5b",
            "ViT-H-14-quickgelu_dfn5b",
            "ViT-L-14_openai",
            "ViT-SO400M-14-SigLIP-384_webli",
            "ViT-SO400M-14-SigLIP_webli",
            "ViT-g-14_laion2b_s34b_b88k",
            "apple_MobileCLIP-B-LT",
            "apple_MobileCLIP-S1",
            "apple_MobileCLIP-S2",
            "coca_ViT-B-32_mscoco_finetuned_laion2b_s13b_b90k",
            "coca_ViT-L-14_mscoco_finetuned_laion2b_s13b_b90k",
            "convnext_base_laion400m_s13b_b51k",
            "convnext_base_w_320_laion_aesthetic_s13b_b82k_augreg",
            "convnext_base_w_laion2b_s13b_b82k_augreg",
            "convnext_large_d_320_laion2b_s29b_b131k_ft_soup",
            "convnext_xxlarge_laion2b_s34b_b82k_augreg_soup",
            "imageomics_bioclip",
            "jina-clip-v2-api",
            "marqo-fashionCLIP",
            "marqo-fashionSigLIP",
            "microsoft_BiomedCLIP-PubMedBERT_256-vit_base_patch16_224",
            "mrzjy_GenshinImpact-CLIP-ViT-B-16-laion2B-s34B-b88K",
            "mrzjy_GenshinImpact-ViT-SO400M-14_SigLIP-384",
            "open-clip-vit-h-nsfw-finetune",
            "qwen3-vl-embedding-2b",
            "qwen3-vl-embedding-8b",
        ],
    },
    LegacyGroup {
        name: "clap",
        default_batch_size: 64,
        inference_ids: &[
            "clap-htsat-unfused",
            "larger_clap_general",
            "larger_clap_music",
            "larger_clap_music_and_speech",
        ],
    },
];

/// The default a row had before the upgrade, if a release shipped it.
/// `inference_id` is the full `group/id` of a per-id row or schedule entry;
/// the group is the part before the first slash, so an id may contain
/// slashes. A per-id row whose prefix is not its own group never matched a
/// job, before or after, and counts as unknown.
fn legacy_default(group: &str, inference_id: Option<&str>) -> Option<i64> {
    let legacy = LEGACY_GROUPS.iter().find(|legacy| legacy.name == group)?;
    if let Some(inference_id) = inference_id {
        let (prefix, id) = inference_id.split_once('/')?;
        if prefix != group || !legacy.inference_ids.contains(&id) {
            return None;
        }
    }
    Some(legacy.default_batch_size)
}

/// Whether the migration removes a stored number: nonpositive (unset from
/// now on), or equal to the row's known pre-upgrade default.
fn is_default(value: i64, legacy: Option<i64>) -> bool {
    value <= 0 || legacy == Some(value)
}

/// Runs the migration for one index database, if it has not run there yet.
/// `path` is the `index.db` file; the config it rewrites is its sibling
/// `config.toml`.
pub(crate) async fn apply_batch_auto_migration(
    conn: &mut sqlx::SqliteConnection,
    path: &Path,
) -> Result<()> {
    if crate::db::readonly_mode() {
        // Stamping without rewriting would record a migration that never happened.
        return Ok(());
    }
    if is_stamped(conn).await? {
        return Ok(());
    }

    // Also for a new database: a restored `config.toml` can hold old defaults.
    // Infallible: the stamp is written whatever happened to the file.
    migrate_stored_batch_sizes(path);

    let stamp = sqlx::query(INSERT_STAMP_SQL)
        .execute(&mut *conn)
        .await
        .with_context(|| {
            format!(
                "failed to stamp the batch-auto migration in {}",
                path.display()
            )
        })?;
    // This release also corrects the audio rate. The stamp identifies
    // the first writable upgrade, even when there was no config to edit.
    if stamp.rows_affected() == 1 {
        warn_about_clap_embeddings(conn, path).await;
    }
    Ok(())
}

/// Look up the setter first, then stop at its first actual vector. The
/// placeholder/setter/type index and embeddings primary key already exist
/// when this post-migration hook runs. No audio yields only a placeholder.
const CLAP_EMBEDDINGS_SQL: &str = "
    SELECT s.name FROM setters AS s
    WHERE s.name GLOB 'clap/*' AND EXISTS (
        SELECT 1 FROM item_data AS d CROSS JOIN embeddings AS e
        WHERE d.setter_id = s.id AND d.is_placeholder = 0 AND d.data_type = 'clip'
          AND e.id = d.id AND length(e.embedding) > 0
    )
    ORDER BY s.name";

async fn warn_about_clap_embeddings(conn: &mut sqlx::SqliteConnection, path: &Path) {
    let mut models = match sqlx::query_scalar::<_, String>(CLAP_EMBEDDINGS_SQL)
        .fetch_all(&mut *conn)
        .await
    {
        Ok(models) => models,
        Err(error) => {
            // An advisory check must never prevent an index from upgrading.
            tracing::debug!(%error, "could not check for existing CLAP audio embeddings");
            return;
        }
    };
    // Only the released models are known to have used the old decoder rate.
    models.retain(|id| legacy_default("clap", Some(id)).is_some());
    if models.is_empty() {
        return;
    }
    let index = path
        .parent()
        .and_then(Path::file_name)
        .unwrap_or(path.as_os_str());
    tracing::warn!(
        "Index '{}' has existing CLAP audio embeddings for {}. Earlier releases used 16 kHz. \
         Re-extract these models at 48 kHz. Back up this index first. On the Scan page under \
         CLAP Audio Embeddings, select only these models and choose Delete Data From Selected. \
         Select them again and choose Run Job(s) for Selected.",
        index.to_string_lossy(),
        models.join(", ")
    );
}

async fn is_stamped(conn: &mut sqlx::SqliteConnection) -> Result<bool> {
    let stamps: i64 = sqlx::query_scalar(STAMP_PRESENT_SQL)
        .fetch_one(&mut *conn)
        .await
        .context("failed to read the batch-auto migration stamp")?;
    Ok(stamps > 0)
}

/// Migrates the stored batch sizes for one index database; failures are only
/// logged.
fn migrate_stored_batch_sizes(index_db_file: &Path) {
    let Some((store, index_db)) = store_for_index_db(index_db_file) else {
        tracing::debug!(
            path = %index_db_file.display(),
            "no config location can be derived for this index database; nothing to migrate"
        );
        return;
    };
    if let Err(error) = migrate_config_batch_sizes(&store, &index_db) {
        tracing::warn!(
            error = %format!("{error:#}"),
            "pre-upgrade batch sizes in {} could not be migrated automatically; every stored \
             value, including old defaults, will now act as a max-batch cap — remove the \
             numbers from the file by hand",
            store.config_path(&index_db).display()
        );
    }
}

/// Removes the pre-upgrade defaults from `job_settings[].default_batch_size`
/// and `cron_jobs[].batch_size` in one database's `config.toml`. Reads the
/// file directly because [`SystemConfigStore::load`] would seed a missing one;
/// `save` diffs against the file, so only the removed keys change.
fn migrate_config_batch_sizes(store: &SystemConfigStore, index_db: &str) -> Result<()> {
    let config_path = store.config_path(index_db);
    let raw = match fs::read_to_string(&config_path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(error).with_context(|| format!("failed to read {}", config_path.display()));
        }
    };
    let mut config: SystemConfig = toml::from_str(&raw)
        .with_context(|| format!("failed to parse {}", config_path.display()))?;

    let outcome = remove_legacy_defaults(&mut config);
    if !outcome.removed.is_empty() {
        refuse_symlink(&config_path)?;
        // `ApiError` is not a `std::error::Error`; the store logged the cause.
        store
            .save(index_db, &config)
            .map_err(|error| anyhow!("{error:?}"))
            .with_context(|| format!("failed to write {}", config_path.display()))?;
        tracing::info!(
            index_db,
            removed = %outcome.removed.join(", "),
            "stored batch sizes equal to the pre-upgrade default, or nonpositive, were \
             removed; a job left without a maximum now sizes batches automatically"
        );
    }
    if !outcome.raised.is_empty() {
        tracing::warn!(
            index_db,
            raised = %outcome.raised.join(", "),
            "these removed numbers may let jobs, scheduled runs included, use larger batches \
             than before the upgrade, up to the kept maximum named or automatic sizing — to \
             keep a smaller size, lower the group's maximum in the Scan page or set the number \
             for that model or schedule entry in config.toml"
        );
    }
    if !outcome.kept.is_empty() {
        tracing::info!(
            index_db,
            kept = %outcome.kept.join(", "),
            "stored batch sizes that differ from the pre-upgrade default, or whose default is \
             unknown, are kept as max-batch caps — to size those jobs automatically, clear a \
             group's maximum in the Scan page, remove a schedule entry and add it again without \
             a number, or delete a per-model line from config.toml"
        );
    }
    Ok(())
}

/// What [`remove_legacy_defaults`] did, as log entries.
#[derive(Debug, Default)]
struct Outcome {
    /// `scope = number` per removed number; a removed per-id or schedule
    /// number that now inherits a kept maximum names it.
    removed: Vec<String>,
    /// The removed numbers whose job may now run larger batches than before:
    /// a positive number under a larger inherited maximum, or a nonpositive
    /// setting that ran at 1.
    raised: Vec<String>,
    /// `scope = number` per number kept as a cap.
    kept: Vec<String>,
}

/// Removes the numbers [`is_default`] picks, then resolves what each removed
/// per-id or schedule number's job now gets through the job's own resolution
/// ([`resolve_job_defaults`]), so the log can say when a kept group or model
/// maximum takes over.
fn remove_legacy_defaults(config: &mut SystemConfig) -> Outcome {
    /// A removed number, before the log entry is finished.
    struct Removed {
        entry: String,
        value: i64,
        /// A nonpositive group or per-id setting, which earlier releases
        /// clamped to 1; a schedule entry's was ignored.
        ran_at_one: bool,
        /// `(group, inference id)` of a per-id row or schedule entry.
        job: Option<(String, String)>,
    }

    let mut removals = Vec::new();
    let mut kept = Vec::new();
    for setting in &mut config.job_settings {
        let Some(value) = setting.default_batch_size else {
            continue;
        };
        let legacy = legacy_default(&setting.group_name, setting.inference_id.as_deref());
        let scope = setting
            .inference_id
            .as_deref()
            .unwrap_or(&setting.group_name);
        let entry = format!("{scope} = {value}");
        if !is_default(value, legacy) {
            kept.push(entry);
            continue;
        }
        setting.default_batch_size = None;
        removals.push(Removed {
            entry,
            value,
            ran_at_one: value <= 0,
            job: setting
                .inference_id
                .clone()
                .map(|id| (setting.group_name.clone(), id)),
        });
    }
    for job in &mut config.cron_jobs {
        let Some(value) = job.batch_size else {
            continue;
        };
        let group = job.inference_id.split_once('/').map(|(group, _)| group);
        let legacy = group.and_then(|group| legacy_default(group, Some(&job.inference_id)));
        let entry = format!("scheduled {} = {value}", job.inference_id);
        if !is_default(value, legacy) {
            kept.push(entry);
            continue;
        }
        job.batch_size = None;
        removals.push(Removed {
            entry,
            value,
            ran_at_one: false,
            job: group.map(|group| (group.to_string(), job.inference_id.clone())),
        });
    }

    let config: &SystemConfig = config;
    let mut outcome = Outcome {
        kept,
        ..Outcome::default()
    };
    for removal in removals {
        let mut entry = removal.entry;
        if removal.ran_at_one {
            entry.push_str(" (ran at batch size 1 before the upgrade)");
        }
        let cap = removal
            .job
            .and_then(|(group, inference_id)| inherited_cap(config, group, inference_id));
        if let Some(cap) = cap {
            entry.push_str(&format!(" (now under the kept maximum {cap})"));
        }
        let larger = removal.value > 0 && cap.is_some_and(|cap| cap > removal.value);
        if removal.ran_at_one || larger {
            outcome.raised.push(entry.clone());
        }
        outcome.removed.push(entry);
    }
    outcome
}

/// The cap a job for `inference_id` gets from `config` when it requests none:
/// the same chain the extraction job runs, reduced to the fields it reads.
fn inherited_cap(config: &SystemConfig, group: String, inference_id: String) -> Option<i64> {
    let short_id = inference_id
        .split_once('/')
        .map(|(_, id)| id.to_string())
        .unwrap_or_default();
    let model = ModelMetadata {
        group,
        inference_id: short_id,
        setter_name: inference_id,
        input_handler: String::new(),
        input_handler_opts: Default::default(),
        target_entities: Vec::new(),
        output_type: String::new(),
        default_batch_size: 0,
        default_threshold: None,
        input_mime_types: Vec::new(),
        skip_processed_items: true,
        unavailable_reason: None,
        name: None,
        description: None,
        link: None,
    };
    resolve_job_defaults(config, &model, None, None).batch_size
}

/// Fails when `config_path` itself is a symbolic link. The save renames a
/// sibling temp file over the path, which would turn the link into an
/// ordinary file and leave its target, the file the user manages, with the old
/// numbers. So a linked config is left as it is, like one that cannot be
/// written. A symlinked directory above it is fine: the rename happens inside
/// the directory it resolves to.
fn refuse_symlink(config_path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(config_path)
        .with_context(|| format!("failed to inspect {}", config_path.display()))?;
    if metadata.file_type().is_symlink() {
        let target = fs::read_link(config_path)
            .map(|target| target.display().to_string())
            .unwrap_or_else(|_| "its target".to_string());
        bail!(
            "{} is a symbolic link to {target}; it was left as it is, because rewriting it \
             would replace the link with an ordinary file — remove the old defaults in \
             {target} by hand",
            config_path.display()
        );
    }
    Ok(())
}

/// Recovers the `(store, index_db)` pair from
/// `<data_folder>/index/<index_db>/index.db`.
fn store_for_index_db(index_db_file: &Path) -> Option<(SystemConfigStore, String)> {
    let db_dir = index_db_file.parent()?;
    let index_db = db_dir.file_name()?.to_str()?.to_string();
    let data_dir = db_dir.parent()?.parent()?.to_path_buf();
    Some((SystemConfigStore::new(data_dir), index_db))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::migrations::{migrate_index_db_file, migrate_storage_db_file};
    use crate::db::system_config::SystemConfigStore;
    use crate::jobs::extraction::resolve_model_metadata;
    use serde_json::Value;
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
    use std::fs;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn index_db_file(data_dir: &Path, index_db: &str) -> PathBuf {
        let dir = data_dir.join("index").join(index_db);
        fs::create_dir_all(&dir).unwrap();
        dir.join("index.db")
    }

    async fn open(path: &Path) -> SqliteConnection {
        SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(path))
            .await
            .unwrap()
    }

    async fn stamped(path: &Path) -> bool {
        let mut conn = open(path).await;
        is_stamped(&mut conn).await.unwrap()
    }

    /// Removes the stamp so the next `migrate_path` behaves like the first
    /// startup after the upgrade on a database that predates it.
    async fn unstamp(path: &Path) {
        let mut conn = open(path).await;
        sqlx::query("DELETE FROM batch_auto_migration")
            .execute(&mut conn)
            .await
            .unwrap();
    }

    /// A migrated index database with its stamp removed — a database that
    /// predates the upgrade — and the path its config would live at.
    async fn pre_upgrade_db(tmp: &TempDir) -> (PathBuf, PathBuf) {
        let path = index_db_file(tmp.path(), "default");
        migrate_index_db_file(&path).await.unwrap();
        unstamp(&path).await;
        let config = SystemConfigStore::new(tmp.path().to_path_buf()).config_path("default");
        (path, config)
    }

    #[test]
    fn clap_warning_names_only_existing_builtin_vectors_once_per_index() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tmp = TempDir::new().unwrap();
        let path = index_db_file(tmp.path(), "concerts");
        let upgrade = || {
            crate::test_utils::captured_logs(|| {
                runtime.block_on(migrate_index_db_file(&path)).unwrap();
            })
            .into_iter()
            .filter_map(|(level, message)| {
                (level == tracing::Level::WARN && message.contains("CLAP")).then_some(message)
            })
            .collect::<Vec<_>>()
        };
        assert!(upgrade().is_empty(), "new index");

        runtime.block_on(async {
            unstamp(&path).await;
            let mut conn = open(&path).await;
            // A no-audio placeholder, missing or empty vectors, unrelated
            // model names and a different data type do not justify deletion.
            sqlx::raw_sql(
                "INSERT INTO items (id, sha256, md5, type, time_added)
                    VALUES (1, 'a', 'b', 'audio/ogg', '2020-01-01');
                 INSERT INTO setters (id, name) VALUES
                    (1, 'clap/clap-htsat-unfused'), (2, 'clap/larger_clap_music'),
                    (3, 'clapcustom/larger_clap_music'), (4, 'clap/custom'),
                    (5, 'clap/larger_clap_general');
                 INSERT INTO item_data (id, item_id, setter_id, data_type, idx, is_origin, is_placeholder)
                    VALUES (1, 1, 1, 'clip', 0, 1, 1), (2, 1, 1, 'clip', 1, 1, 0),
                           (3, 1, 2, 'clip', 0, 1, 0), (4, 1, 3, 'clip', 0, 1, 0),
                           (5, 1, 4, 'clip', 0, 1, 0), (6, 1, 5, 'text-embedding', 0, 1, 0);
                 INSERT INTO embeddings (id, embedding) VALUES
                    (3, X''), (4, X'01'), (5, X'02'), (6, X'03');",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        });
        assert!(upgrade().is_empty(), "no stored built-in CLAP vectors");

        runtime.block_on(async {
            unstamp(&path).await;
            let mut conn = open(&path).await;
            sqlx::raw_sql(
                "INSERT INTO embeddings (id, embedding) VALUES (2, X'04');
                 UPDATE embeddings SET embedding = X'05' WHERE id = 3;",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        });
        let snapshot = || {
            runtime.block_on(async {
                let mut conn = SqliteConnection::connect_with(
                    &SqliteConnectOptions::new().filename(&path).read_only(true),
                )
                .await
                .unwrap();
                sqlx::query_as::<_, (i64, String, i64, String)>(
                    "SELECT d.id, s.name, d.is_placeholder, hex(e.embedding)
                 FROM item_data d JOIN setters s ON s.id = d.setter_id
                 LEFT JOIN embeddings e ON e.id = d.id ORDER BY d.id",
                )
                .fetch_all(&mut conn)
                .await
                .unwrap()
            })
        };
        let before = snapshot();
        let messages = upgrade();
        assert_eq!(messages.len(), 1, "{messages:?}");
        let message = &messages[0];
        assert!(message.contains("concerts"));
        assert!(message.contains("clap/clap-htsat-unfused, clap/larger_clap_music"));
        assert!(!message.contains("custom") && !message.contains("larger_clap_general"));
        assert!(message.contains("48 kHz") && message.contains("Delete Data From Selected"));
        assert!(message.contains("Run Job(s) for Selected"));
        assert!(upgrade().is_empty(), "stamped index on the next boot");
        assert_eq!(snapshot(), before);
        assert!(runtime.block_on(stamped(&path)));
    }

    #[tokio::test]
    async fn an_unavailable_clap_probe_cannot_fail_the_upgrade() {
        let tmp = TempDir::new().unwrap();
        let (path, _) = pre_upgrade_db(&tmp).await;
        let mut conn = open(&path).await;
        // Shadow the real table on this connection only.
        sqlx::query("CREATE TEMP VIEW embeddings AS SELECT 1 AS id")
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(
            sqlx::query(CLAP_EMBEDDINGS_SQL)
                .fetch_all(&mut conn)
                .await
                .is_err()
        );
        apply_batch_auto_migration(&mut conn, &path).await.unwrap();
        assert!(is_stamped(&mut conn).await.unwrap());
    }

    /// The first startup after the upgrade on a database whose config is
    /// `config`: the rewritten file, parsed.
    async fn upgraded(config: &str) -> SystemConfig {
        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        fs::write(&config_path, config).unwrap();
        migrate_index_db_file(&path).await.unwrap();
        assert!(stamped(&path).await);
        toml::from_str(&fs::read_to_string(&config_path).unwrap()).unwrap()
    }

    fn group_cap(config: &SystemConfig, group: &str, inference_id: Option<&str>) -> Option<i64> {
        let row = config
            .job_settings
            .iter()
            .find(|row| row.group_name == group && row.inference_id.as_deref() == inference_id)
            .unwrap_or_else(|| panic!("no row for {group} {inference_id:?}"));
        row.default_batch_size
    }

    fn scheduled_cap(config: &SystemConfig, inference_id: &str) -> Option<i64> {
        config
            .cron_jobs
            .iter()
            .find(|job| job.inference_id == inference_id)
            .unwrap_or_else(|| panic!("no schedule for {inference_id}"))
            .batch_size
    }

    /// The `/metadata` dump of the shipped registry.
    fn shipped_metadata() -> Value {
        use crate::inferio::registry::{Registry, RegistryConfig};
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../python/inferio/config");
        Registry::load(&RegistryConfig {
            config_dirs: vec![dir],
        })
        .unwrap()
        .metadata_json()
    }

    /// The cap a job for `inference_id` runs with: `request` is the
    /// schedule's number for a cron job, `None` for an unscheduled one.
    fn job_cap(
        config: &SystemConfig,
        metadata: &Value,
        inference_id: &str,
        request: Option<i64>,
    ) -> Option<i64> {
        let model = resolve_model_metadata(metadata, inference_id).unwrap();
        resolve_job_defaults(config, &model, request, None).batch_size
    }

    /// The cap the scheduled job for `inference_id` runs with on its first
    /// unattended run: the cron path copies the entry's number into the request.
    fn cron_cap(config: &SystemConfig, metadata: &Value, inference_id: &str) -> Option<i64> {
        let request = scheduled_cap(config, inference_id);
        job_cap(config, metadata, inference_id, request)
    }

    /// One shipped id per group and the group's default in every release
    /// v0.1.0 to v0.1.10, written out independently of [`LEGACY_GROUPS`].
    const RELEASED: &[(&str, &str, i64)] = &[
        ("tags", "wd-vit-tagger-v3", 64),
        ("tagmatch", "danbooru", 5),
        ("doctr", "db_resnet50_parseq", 64),
        ("florence2", "msft_large-caption", 4),
        ("vlm", "moondream-2b-25-03-short", 4),
        ("textembed", "all-MiniLM-L6-v2", 64),
        ("whisper", "base.en", 4),
        ("clip", "ViT-H-14-quickgelu_dfn5b", 64),
        ("tclip", "ViT-L-14_openai", 64),
        ("clap", "larger_clap_general", 64),
    ];

    /// A group row, a per-id row and a schedule entry for every [`RELEASED`]
    /// id, each holding `batch(default)`.
    fn every_group(batch: impl Fn(i64) -> i64) -> String {
        let mut config = String::new();
        for (group, id, default) in RELEASED {
            let batch = batch(*default);
            config.push_str(&format!(
                "[[job_settings]]\ngroup_name = \"{group}\"\ndefault_batch_size = {batch}\n\n\
                 [[job_settings]]\ngroup_name = \"{group}\"\ninference_id = \"{group}/{id}\"\n\
                 default_batch_size = {batch}\n\n\
                 [[cron_jobs]]\ninference_id = \"{group}/{id}\"\nbatch_size = {batch}\n\n"
            ));
        }
        config
    }

    // An untouched wizard setup, every number its release default, migrates
    // to the state of a fresh install: no cap anywhere, so none reaches a job.
    #[tokio::test]
    async fn every_released_default_is_removed_at_every_scope() {
        let config = upgraded(&every_group(|default| default)).await;
        let metadata = shipped_metadata();
        for (group, id, _) in RELEASED {
            let inference_id = format!("{group}/{id}");
            assert_eq!(group_cap(&config, group, None), None, "{group}");
            assert_eq!(group_cap(&config, group, Some(&inference_id)), None);
            assert_eq!(scheduled_cap(&config, &inference_id), None);
            assert_eq!(cron_cap(&config, &metadata, &inference_id), None);
            assert_eq!(job_cap(&config, &metadata, &inference_id, None), None);
        }
    }

    // Any other positive number is a choice the migration cannot tell from
    // a deliberate one, so it stays a cap at its own scope: lower (a docTR 4
    // under the shipped 64) and higher (a tags 128) alike.
    #[tokio::test]
    async fn any_other_positive_number_is_kept_at_its_scope() {
        for batch in [|default: i64| default - 1, |default: i64| default * 2] {
            let config = upgraded(&every_group(batch)).await;
            for (group, id, default) in RELEASED {
                let inference_id = format!("{group}/{id}");
                let expected = Some(batch(*default));
                assert_eq!(group_cap(&config, group, None), expected, "{group}");
                assert_eq!(group_cap(&config, group, Some(&inference_id)), expected);
                assert_eq!(scheduled_cap(&config, &inference_id), expected);
            }
        }
    }

    // The upgrade table of the merge plan, through the resolution the job
    // runs: a scheduled job starts from its entry's number, an unscheduled
    // one from none.
    #[tokio::test]
    async fn the_first_unattended_run_gets_the_expected_cap() {
        let metadata = shipped_metadata();

        // Florence 4 alone: the shipped default, so auto.
        let config =
            upgraded("[[job_settings]]\ngroup_name = \"florence2\"\ndefault_batch_size = 4\n")
                .await;
        assert_eq!(group_cap(&config, "florence2", None), None);
        assert_eq!(
            job_cap(&config, &metadata, "florence2/msft_large-caption", None),
            None
        );

        // docTR 4 under the shipped 64 holds on the first cron run, whether
        // the schedule copied the 4 or holds the wizard's 64.
        let config = upgraded(concat!(
            "[[job_settings]]\ngroup_name = \"doctr\"\ndefault_batch_size = 4\n",
            "[[cron_jobs]]\ninference_id = \"doctr/db_resnet50_parseq\"\nbatch_size = 64\n",
            "[[cron_jobs]]\ninference_id = \"doctr/easyocr_standard_en\"\nbatch_size = 4\n",
        ))
        .await;
        assert_eq!(scheduled_cap(&config, "doctr/db_resnet50_parseq"), None);
        assert_eq!(scheduled_cap(&config, "doctr/easyocr_standard_en"), Some(4));
        for id in ["doctr/db_resnet50_parseq", "doctr/easyocr_standard_en"] {
            assert_eq!(cron_cap(&config, &metadata, id), Some(4), "{id}");
        }

        // tags group 8, model 64, cron 64: the defaults go, the job inherits 8.
        let config = upgraded(concat!(
            "[[job_settings]]\ngroup_name = \"tags\"\ndefault_batch_size = 8\n",
            "[[job_settings]]\ngroup_name = \"tags\"\ninference_id = \"tags/wd-vit-tagger-v3\"\n",
            "default_batch_size = 64\n",
            "[[cron_jobs]]\ninference_id = \"tags/wd-vit-tagger-v3\"\nbatch_size = 64\n",
        ))
        .await;
        assert_eq!(
            group_cap(&config, "tags", Some("tags/wd-vit-tagger-v3")),
            None
        );
        assert_eq!(scheduled_cap(&config, "tags/wd-vit-tagger-v3"), None);
        assert_eq!(
            cron_cap(&config, &metadata, "tags/wd-vit-tagger-v3"),
            Some(8)
        );

        // tags group 8, model 6, cron 3: all kept, each at its own scope. A
        // schedule equal to the retained group cap is still a snapshot.
        let config = upgraded(concat!(
            "[[job_settings]]\ngroup_name = \"tags\"\ndefault_batch_size = 8\n",
            "[[job_settings]]\ngroup_name = \"tags\"\ninference_id = \"tags/wd-vit-tagger-v3\"\n",
            "default_batch_size = 6\n",
            "[[cron_jobs]]\ninference_id = \"tags/wd-vit-tagger-v3\"\nbatch_size = 3\n",
            "[[cron_jobs]]\ninference_id = \"tags/wd-swinv2-tagger-v3\"\nbatch_size = 8\n",
        ))
        .await;
        assert_eq!(
            cron_cap(&config, &metadata, "tags/wd-vit-tagger-v3"),
            Some(3)
        );
        assert_eq!(
            job_cap(&config, &metadata, "tags/wd-vit-tagger-v3", None),
            Some(6)
        );
        assert_eq!(
            job_cap(&config, &metadata, "tags/wd-convnext-tagger-v3", None),
            Some(8)
        );
        assert_eq!(scheduled_cap(&config, "tags/wd-swinv2-tagger-v3"), Some(8));
    }

    // Rows are compared independently, so removing a narrower default can
    // raise the job's limit to a broader retained cap: a model and schedule
    // at the shipped 64 under a group 128 used 64 and now run under 128,
    // which is a ceiling auto sizes below. This pins that consequence.
    #[tokio::test]
    async fn a_removed_default_inherits_a_higher_retained_cap() {
        let metadata = shipped_metadata();
        let config = upgraded(concat!(
            "[[job_settings]]\ngroup_name = \"tags\"\ndefault_batch_size = 128\n",
            "[[job_settings]]\ngroup_name = \"tags\"\ninference_id = \"tags/wd-vit-tagger-v3\"\n",
            "default_batch_size = 64\n",
            "[[cron_jobs]]\ninference_id = \"tags/wd-vit-tagger-v3\"\nbatch_size = 64\n",
        ))
        .await;
        assert_eq!(
            group_cap(&config, "tags", Some("tags/wd-vit-tagger-v3")),
            None
        );
        assert_eq!(scheduled_cap(&config, "tags/wd-vit-tagger-v3"), None);
        assert_eq!(
            cron_cap(&config, &metadata, "tags/wd-vit-tagger-v3"),
            Some(128)
        );
        assert_eq!(
            job_cap(&config, &metadata, "tags/wd-vit-tagger-v3", None),
            Some(128)
        );
    }

    // The one-time log says which removed numbers now run under a kept
    // maximum, using the job's own resolution, and lists as possible
    // increases a positive number under a larger maximum (tags 128 over a
    // model and a schedule at 64) and a nonpositive setting, which earlier
    // releases ran at 1. A smaller inherited maximum (doctr 8 over 64) and a
    // nonpositive schedule entry, which earlier releases ignored, are not.
    #[test]
    fn the_log_names_an_inherited_maximum_and_lists_possible_increases() {
        let mut config: SystemConfig = toml::from_str(concat!(
            "[[job_settings]]\ngroup_name = \"tags\"\ndefault_batch_size = 128\n",
            "[[job_settings]]\ngroup_name = \"tags\"\ninference_id = \"tags/wd-vit-tagger-v3\"\n",
            "default_batch_size = 64\n",
            "[[job_settings]]\ngroup_name = \"doctr\"\ndefault_batch_size = 8\n",
            "[[job_settings]]\ngroup_name = \"doctr\"\ninference_id = \"doctr/dots_ocr\"\n",
            "default_batch_size = 0\n",
            "[[job_settings]]\ngroup_name = \"florence2\"\ndefault_batch_size = 4\n",
            "[[job_settings]]\ngroup_name = \"whisper\"\ndefault_batch_size = -1\n",
            "[[cron_jobs]]\ninference_id = \"tags/wd-vit-tagger-v3\"\nbatch_size = 64\n",
            "[[cron_jobs]]\ninference_id = \"doctr/db_resnet50_parseq\"\nbatch_size = 64\n",
            "[[cron_jobs]]\ninference_id = \"doctr/easyocr_standard_en\"\nbatch_size = 0\n",
            "[[cron_jobs]]\ninference_id = \"florence2/msft_large-caption\"\nbatch_size = 4\n",
        ))
        .unwrap();
        let outcome = remove_legacy_defaults(&mut config);
        let tags_model = "tags/wd-vit-tagger-v3 = 64 (now under the kept maximum 128)";
        let tags_cron = "scheduled tags/wd-vit-tagger-v3 = 64 (now under the kept maximum 128)";
        let dots = "doctr/dots_ocr = 0 (ran at batch size 1 before the upgrade) \
                    (now under the kept maximum 8)";
        let whisper = "whisper = -1 (ran at batch size 1 before the upgrade)";
        assert_eq!(
            outcome.removed,
            [
                tags_model,
                dots,
                "florence2 = 4",
                whisper,
                tags_cron,
                "scheduled doctr/db_resnet50_parseq = 64 (now under the kept maximum 8)",
                "scheduled doctr/easyocr_standard_en = 0 (now under the kept maximum 8)",
                "scheduled florence2/msft_large-caption = 4",
            ]
        );
        assert_eq!(outcome.raised, [tags_model, dots, whisper, tags_cron]);
        assert_eq!(outcome.kept, ["tags = 128", "doctr = 8"]);
    }

    const SLASHED: &str = "clip/hf-hub:laion/CLIP-ViT-bigG-14-laion2B-39B-b160k";

    // No release shipped these, so their old default is unknown and a
    // positive number stays, even one equal to the group's default: custom
    // ids in a stock group (with or without slashes, or a stock id with a
    // suffix after a slash), custom groups, an entry with no group prefix,
    // a per-id row filed under another group, a group name in another case.
    // A nonpositive number goes: it is unset from now on.
    #[tokio::test]
    async fn numbers_without_a_known_default_are_kept() {
        let config = upgraded(&format!(
            "[[job_settings]]\ngroup_name = \"clip\"\ninference_id = \"{SLASHED}\"\n\
             default_batch_size = 64\n\
             [[cron_jobs]]\ninference_id = \"{SLASHED}\"\nbatch_size = 64\n\
             [[cron_jobs]]\ninference_id = \"tags/wd-vit-tagger-v3/v2\"\nbatch_size = 64\n\
             [[job_settings]]\ngroup_name = \"tags\"\ninference_id = \"tags/my-finetune\"\n\
             default_batch_size = 64\n\
             [[job_settings]]\ngroup_name = \"tags\"\ninference_id = \"clip/ViT-L-14_openai\"\n\
             default_batch_size = 64\n\
             [[job_settings]]\ngroup_name = \"mygroup\"\ndefault_batch_size = 64\n\
             [[job_settings]]\ngroup_name = \"Tags\"\ndefault_batch_size = 64\n\
             [[cron_jobs]]\ninference_id = \"mygroup/model\"\nbatch_size = 64\n\
             [[cron_jobs]]\ninference_id = \"tags\"\nbatch_size = 64\n\
             [[job_settings]]\ngroup_name = \"florence2\"\ndefault_batch_size = 0\n\
             [[cron_jobs]]\ninference_id = \"mygroup/other\"\nbatch_size = -1\n"
        ))
        .await;
        assert_eq!(group_cap(&config, "clip", Some(SLASHED)), Some(64));
        assert_eq!(scheduled_cap(&config, SLASHED), Some(64));
        assert_eq!(scheduled_cap(&config, "tags/wd-vit-tagger-v3/v2"), Some(64));
        assert_eq!(
            group_cap(&config, "tags", Some("tags/my-finetune")),
            Some(64)
        );
        assert_eq!(
            group_cap(&config, "tags", Some("clip/ViT-L-14_openai")),
            Some(64)
        );
        assert_eq!(group_cap(&config, "mygroup", None), Some(64));
        assert_eq!(group_cap(&config, "Tags", None), Some(64));
        assert_eq!(scheduled_cap(&config, "mygroup/model"), Some(64));
        assert_eq!(scheduled_cap(&config, "tags"), Some(64));
        assert_eq!(group_cap(&config, "florence2", None), None);
        assert_eq!(scheduled_cap(&config, "mygroup/other"), None);

        // The slashed id still resolves its kept cap: group before the first
        // slash, the rest as the id.
        let metadata = serde_json::json!({"clip": {
            "group_metadata": {"input_spec": {"handler": "image_frames", "opts": {}}},
            "inference_ids": {"hf-hub:laion/CLIP-ViT-bigG-14-laion2B-39B-b160k": {}},
        }});
        assert_eq!(job_cap(&config, &metadata, SLASHED, None), Some(64));
    }

    const CONFIG_WITH_CAPS: &str = r#"# hand-written database settings
scan_images = true

[[job_settings]]
group_name = "clip"
default_batch_size = 64
default_threshold = 0.5

[[job_settings]]
group_name = "florence2"
# lowered by hand for a small card
default_batch_size = 2

[[cron_jobs]]
inference_id = "clip/ViT-H-14-quickgelu_dfn5b"
batch_size = 64
threshold = 0.2

[[cron_jobs]]
inference_id = "clip/ViT-L-14_openai"
batch_size = 4
"#;

    /// The defaults of [`CONFIG_WITH_CAPS`] are gone from the file and its
    /// two caps are still there.
    fn has_only_caps(rewritten: &str) {
        assert!(
            !rewritten.contains("batch_size = 64"),
            "the defaults must be gone from the file, not set to something: {rewritten}"
        );
        assert!(
            rewritten.contains("default_batch_size = 2") && rewritten.contains("batch_size = 4\n"),
            "the caps must survive: {rewritten}"
        );
    }

    // The load-bearing case: an existing database loses its stored defaults,
    // physically, while its caps and the rest of the file survive verbatim —
    // and once stamped, a later run must not touch a number entered
    // afterwards, even one equal to an old default.
    #[tokio::test]
    async fn existing_defaults_are_removed_caps_kept_and_the_database_is_stamped() {
        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        fs::write(&config_path, CONFIG_WITH_CAPS).unwrap();

        migrate_index_db_file(&path).await.unwrap();

        let rewritten = fs::read_to_string(&config_path).unwrap();
        has_only_caps(&rewritten);
        assert!(
            rewritten.contains("# hand-written database settings")
                && rewritten.contains("# lowered by hand for a small card")
                && rewritten.contains("inference_id = \"clip/ViT-H-14-quickgelu_dfn5b\"")
                && rewritten.contains("default_threshold = 0.5")
                && rewritten.contains("threshold = 0.2"),
            "comments, layout and every other value must survive: {rewritten}"
        );
        assert!(stamped(&path).await);

        // The user enters Florence 4 and schedules CLIP at 64 after the
        // upgrade; restarts leave both.
        let after_upgrade = rewritten
            .replace("batch_size = 4\n", "batch_size = 64\n")
            .replace("default_batch_size = 2", "default_batch_size = 4");
        fs::write(&config_path, &after_upgrade).unwrap();
        for _ in 0..2 {
            migrate_index_db_file(&path).await.unwrap();
            assert_eq!(
                fs::read_to_string(&config_path).unwrap(),
                after_upgrade,
                "a stamped database must not be migrated again"
            );
        }
    }

    // Nothing to remove still stamps, on the three shapes that produce it: a
    // database created after the upgrade, a crash between the rewrite and the
    // stamp (or a config holding only caps), and a database with no config
    // file. The file must stay as it was: absent in the two cases that have
    // none, since loading it would have seeded one, and unwritten otherwise.
    #[tokio::test]
    async fn a_database_with_nothing_to_remove_is_stamped_and_its_file_left_alone() {
        // Created after the upgrade: stamped at creation, no config written.
        let tmp = TempDir::new().unwrap();
        let path = index_db_file(tmp.path(), "fresh");
        migrate_index_db_file(&path).await.unwrap();
        assert!(stamped(&path).await);
        assert!(
            !SystemConfigStore::new(tmp.path().to_path_buf())
                .config_path("fresh")
                .exists(),
            "the migration must not create a config file"
        );

        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        let only_caps = CONFIG_WITH_CAPS
            .replace("default_batch_size = 64\n", "")
            .replace("batch_size = 64\n", "");
        assert!(!only_caps.contains("= 64") && only_caps.contains("default_threshold = 0.5"));
        fs::write(&config_path, &only_caps).unwrap();

        migrate_index_db_file(&path).await.unwrap();

        assert_eq!(fs::read_to_string(&config_path).unwrap(), only_caps);
        assert!(stamped(&path).await);

        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        fs::remove_file(&config_path).ok();

        migrate_index_db_file(&path).await.unwrap();

        assert!(stamped(&path).await);
        assert!(!config_path.exists(), "load must not have seeded a config");
    }

    // A config file outlives the index database beside it: deleting the index
    // to re-scan, or restoring a config from a backup, leaves pre-upgrade
    // numbers beside a database that has no user tables. Those would act as
    // caps, so a "fresh" database migrates them like any other.
    #[tokio::test]
    async fn a_config_beside_a_fresh_database_is_still_migrated() {
        let tmp = TempDir::new().unwrap();
        let path = index_db_file(tmp.path(), "default");
        let config_path = SystemConfigStore::new(tmp.path().to_path_buf()).config_path("default");
        fs::write(&config_path, CONFIG_WITH_CAPS).unwrap();

        migrate_index_db_file(&path).await.unwrap();

        has_only_caps(&fs::read_to_string(&config_path).unwrap());
        assert!(stamped(&path).await);
    }

    // A config that cannot be read, parsed or written back is stamped anyway
    // (with a warning) rather than retried forever: a retry landing after the
    // user entered a new cap equal to an old default would delete it. The
    // file is left exactly as it was, old defaults included, so they act as
    // caps; startup survives.
    // See docs/batch-calibration-design.md, "Batch size UX".
    #[tokio::test]
    async fn an_unwritable_config_warns_stamps_and_is_left_intact() {
        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        let store = SystemConfigStore::new(tmp.path().to_path_buf());

        // Unparseable.
        let broken = "[[job_settings]]\ngroup_name = \"clip\"\ndefault_batch_size = ";
        fs::write(&config_path, broken).unwrap();
        assert!(migrate_config_batch_sizes(&store, "default").is_err());
        migrate_index_db_file(&path)
            .await
            .expect("a broken config must not fail startup");
        assert_eq!(fs::read_to_string(&config_path).unwrap(), broken);
        assert!(stamped(&path).await);

        // Unreadable: a directory where the file should be.
        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        fs::remove_file(&config_path).ok();
        fs::create_dir(&config_path).unwrap();
        assert!(migrate_config_batch_sizes(&store, "default").is_err());
        migrate_index_db_file(&path)
            .await
            .expect("an unreadable config must not fail startup");
        assert!(config_path.is_dir());
        assert!(stamped(&path).await);

        // Readable, but not writable back.
        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        fs::write(&config_path, CONFIG_WITH_CAPS).unwrap();
        // The read creates the WAL files and the open connection keeps them
        // through the read-only window: SQLite deletes them on the last close.
        let mut held = open(&path).await;
        assert!(!is_stamped(&mut held).await.unwrap());
        let refusing = Unwritable::around(&config_path);

        assert!(migrate_config_batch_sizes(&store, "default").is_err());
        migrate_index_db_file(&path)
            .await
            .expect("an unwritable config must not fail startup");
        assert_eq!(fs::read_to_string(&config_path).unwrap(), CONFIG_WITH_CAPS);
        assert!(stamped(&path).await);
        drop(refusing);
        held.close().await.unwrap();
    }

    /// Makes the config unwritable for as long as it lives, and restores the
    /// permissions on drop so the `TempDir` can be removed.
    ///
    /// The atomic write puts a temp file *beside* the config and renames it
    /// over it, so on POSIX a read-only file is replaced happily and only a
    /// read-only **directory** refuses. Windows refuses on the file's own
    /// read-only flag instead. The index database shares that directory.
    struct Unwritable(PathBuf, fs::Permissions);

    impl Unwritable {
        fn around(config_path: &Path) -> Self {
            let target = if cfg!(unix) {
                config_path.parent().unwrap()
            } else {
                config_path
            };
            let before = fs::metadata(target).unwrap().permissions();
            let mut readonly = before.clone();
            readonly.set_readonly(true);
            fs::set_permissions(target, readonly).unwrap();
            Self(target.to_path_buf(), before)
        }
    }

    impl Drop for Unwritable {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, self.1.clone());
        }
    }

    // A symlinked config is the user's managed file elsewhere: replacing the
    // link with a rewritten copy would leave the target at the old numbers
    // and detach every later edit to it. With something to remove it fails
    // like an unwritable file (warn, stamp, link and target untouched); with
    // nothing to remove there is no write and nothing to warn about.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_config_is_left_intact_and_stamped() {
        for (contents, removable) in [
            (CONFIG_WITH_CAPS.to_string(), true),
            (
                CONFIG_WITH_CAPS
                    .replace("default_batch_size = 64\n", "")
                    .replace("batch_size = 64\n", ""),
                false,
            ),
        ] {
            let tmp = TempDir::new().unwrap();
            let (path, config_path) = pre_upgrade_db(&tmp).await;
            let store = SystemConfigStore::new(tmp.path().to_path_buf());
            let managed = tmp.path().join("managed").join("panoptikon.toml");
            fs::create_dir_all(managed.parent().unwrap()).unwrap();
            fs::write(&managed, &contents).unwrap();
            fs::remove_file(&config_path).ok();
            std::os::unix::fs::symlink(&managed, &config_path).unwrap();

            assert_eq!(
                migrate_config_batch_sizes(&store, "default").is_err(),
                removable
            );
            migrate_index_db_file(&path)
                .await
                .expect("a symlinked config must not fail startup");

            assert!(stamped(&path).await);
            assert!(
                fs::symlink_metadata(&config_path)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert_eq!(fs::read_link(&config_path).unwrap(), managed);
            assert_eq!(fs::read_to_string(&managed).unwrap(), contents);
        }
    }

    // A symlinked database directory is not a symlinked config: the rewrite
    // lands in the directory it points to, and the link stays.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_database_directory_is_migrated_in_place() {
        let tmp = TempDir::new().unwrap();
        let real = tmp.path().join("elsewhere").join("default");
        fs::create_dir_all(&real).unwrap();
        fs::create_dir_all(tmp.path().join("index")).unwrap();
        let linked = tmp.path().join("index").join("default");
        std::os::unix::fs::symlink(&real, &linked).unwrap();
        let path = linked.join("index.db");
        migrate_index_db_file(&path).await.unwrap();
        unstamp(&path).await;
        let config_path = SystemConfigStore::new(tmp.path().to_path_buf()).config_path("default");
        assert_eq!(config_path, linked.join("config.toml"));
        fs::write(&config_path, CONFIG_WITH_CAPS).unwrap();

        migrate_index_db_file(&path).await.unwrap();

        assert!(stamped(&path).await);
        assert!(
            fs::symlink_metadata(&linked)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        has_only_caps(&fs::read_to_string(real.join("config.toml")).unwrap());
    }

    // The rewrite must not reformat anything it is not there for. Folder lists
    // are the sharp case: `load`/`save` normalize them, so an un-normalized
    // stored path would be rewritten if the diff used a normalized value.
    #[tokio::test]
    async fn folder_lists_survive_the_rewrite_byte_for_byte() {
        let tmp = TempDir::new().unwrap();
        let (path, config_path) = pre_upgrade_db(&tmp).await;
        let folders = concat!(
            "included_folders = [\"/data/pictures\", \"/data/videos/\"]\n",
            "excluded_folders = [\"/data/pictures/thumbs\"]\n",
        );
        fs::write(&config_path, format!("{folders}{CONFIG_WITH_CAPS}")).unwrap();

        migrate_index_db_file(&path).await.unwrap();

        let rewritten = fs::read_to_string(&config_path).unwrap();
        assert!(
            rewritten.starts_with(folders),
            "folder lists must round-trip byte-identically: {rewritten}"
        );
        has_only_caps(&rewritten);
    }

    // A database directory whose name is not UTF-8 can never be an `index_db`
    // value, so no config the server could have written exists for it: skip
    // and stamp, rather than fail and retry on every startup.
    #[test]
    fn a_non_utf8_database_directory_is_skipped_not_retried() {
        #[cfg(windows)]
        let name: std::ffi::OsString = {
            use std::os::windows::ffi::OsStringExt;
            // A lone surrogate: valid UTF-16, not representable as UTF-8.
            std::ffi::OsString::from_wide(&[0x0064, 0xD800])
        };
        #[cfg(not(windows))]
        let name: std::ffi::OsString = {
            use std::os::unix::ffi::OsStringExt;
            std::ffi::OsString::from_vec(vec![0x64, 0x80])
        };
        let path = Path::new("data").join("index").join(name).join("index.db");
        assert!(store_for_index_db(&path).is_none());
        // The skip path: no panic, no error, nothing written.
        migrate_stored_batch_sizes(&path);
    }

    // Both production callers against a real data folder, which is what proves
    // the `<data>/index/<name>/index.db` derivation: the per-DB open path, and
    // the startup sweep — the only thing that reaches a database the user
    // never opens after upgrading.
    #[tokio::test]
    async fn both_production_callers_migrate_the_stored_numbers() {
        let test_env = crate::test_utils::test_data_dir();
        let root = test_env.path().to_path_buf();
        for (name, sweep) in [("batch-auto-named", false), ("batch-auto-swept", true)] {
            crate::db::migrations::migrate_databases_on_disk(Some(name), None)
                .await
                .expect("create the index db");
            let path = root.join("index").join(name).join("index.db");
            unstamp(&path).await;
            let config_path = SystemConfigStore::new(root.clone()).config_path(name);
            fs::write(&config_path, CONFIG_WITH_CAPS).unwrap();

            if sweep {
                crate::db::migrations::migrate_all_databases_on_disk()
                    .await
                    .expect("the startup sweep must succeed");
            } else {
                crate::db::migrations::migrate_databases_on_disk(Some(name), None)
                    .await
                    .expect("re-open the index db");
            }

            has_only_caps(&fs::read_to_string(&config_path).unwrap());
            assert!(stamped(&path).await, "{name}");
        }
    }

    // Only the index migrator carries the hook: the sibling databases in the
    // same directory neither get the table nor rewrite the shared config.
    #[tokio::test]
    async fn sibling_databases_do_not_run_the_migration() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("index").join("default");
        fs::create_dir_all(&dir).unwrap();
        let config_path = dir.join("config.toml");
        fs::write(&config_path, CONFIG_WITH_CAPS).unwrap();
        let storage = dir.join("storage.db");

        migrate_storage_db_file(&storage).await.unwrap();

        assert_eq!(fs::read_to_string(&config_path).unwrap(), CONFIG_WITH_CAPS);
        let mut conn = open(&storage).await;
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'batch_auto_migration'",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(tables, 0);
    }
}
