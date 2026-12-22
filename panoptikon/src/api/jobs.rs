use axum::{
    Json,
    http::{HeaderMap, StatusCode, header},
};
// axum's own Query (serde_urlencoded) cannot deserialize repeated params
// (?inference_ids=a&inference_ids=b) into a Vec; axum-extra's can, matching
// FastAPI's List[str] query parameter behavior.
use axum_extra::extract::Query;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use utoipa::{IntoParams, ToSchema};

use crate::api::db_params::DbQueryParams;
use crate::api_error::ApiError;
use crate::db::extraction_errors::{
    ExtractionErrorFilters, count_extraction_errors, list_extraction_errors,
};
use crate::db::extraction_log::{LogRecord, get_all_data_logs, get_setters_total_data};
use crate::db::file_scans::get_all_file_scans;
use crate::db::folders::get_folders_from_database;
use crate::db::index_writer::{IndexDbWriterMessage, call_index_db_writer};
use crate::db::job_failures::{
    JobFailureFilters, count_failed_jobs, count_job_failures, list_failed_jobs, list_job_failures,
};
use crate::db::ledger::ERROR_CLASSES;
use crate::db::scan_errors::{ScanErrorFilters, count_scan_errors, list_scan_errors};
use crate::db::system_config::{ConfigIfMatch, SystemConfig, SystemConfigStore};
use crate::db::vector_quants::{RECONCILE_JOB_TAG, VectorQuantStatus};
use crate::db::{DbConnection, ReadOnly};
use crate::jobs::continuous_scan;
use crate::jobs::cron::{self, CronRunOutcome};
use crate::jobs::files::is_resync_needed;
use crate::jobs::inference_pool::job_inference_context;
use crate::jobs::queue::{
    BatchDedup, JobModel, JobRequest, JobType, QueueStatusModel, cancel_queued_jobs,
    cancel_running_job, enqueue_db_maintenance, enqueue_job, enqueue_jobs_with_dedup,
    get_queue_status,
};

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct InferenceQuery {
    /// Inference ID List
    inference_ids: Vec<String>,
    /// Max Batch Size: optional cap on items processed at once; null = auto.
    #[param(nullable)]
    batch_size: Option<i64>,
    /// Confidence Threshold
    #[param(nullable)]
    threshold: Option<f64>,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct ConfigUpdateQuery {
    /// Indices into the stored `cron_jobs` of the entries this save removes.
    /// The body's `cron_jobs` must be the stored list without exactly these
    /// entries (409 otherwise). Names which of several entries with equal
    /// fields goes, with its own TOML comments and unknown keys; without it
    /// a save that drops one of them keeps the first.
    #[serde(default)]
    remove_cron_jobs: Vec<usize>,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct LogIdQuery {
    /// List of Log Ids to delete the generated data for
    log_ids: Vec<i64>,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct QueueCancelQuery {
    /// List of Queue IDs to cancel
    queue_ids: Vec<i64>,
    /// Run deferred DB maintenance after this cancel
    #[param(nullable, default = true)]
    run_maintenance: Option<bool>,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct CancelRunningQuery {
    /// Run deferred DB maintenance after this cancel
    #[param(nullable, default = true)]
    run_maintenance: Option<bool>,
}

/// The queue takes the inverse: the flag suppresses the maintenance job this
/// cancel's boundary would otherwise synthesize (owed work is kept either way).
fn suppress_maintenance(run_maintenance: Option<bool>) -> bool {
    !run_maintenance.unwrap_or(true)
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct HistoryQuery {
    /// Page number
    #[param(default = 1, minimum = 1)]
    page: Option<i64>,
    /// Page size
    #[param(minimum = 1)]
    page_size: Option<i64>,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct QueueCancelResponse {
    cancelled_jobs: Vec<i64>,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct CancelResponse {
    detail: String,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct FoldersResponse {
    included_folders: Vec<String>,
    excluded_folders: Vec<String>,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct SetterDataStats {
    total_counts: Vec<(String, i64)>,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct CronJobResponse {
    detail: String,
}

#[utoipa::path(
    get,
    operation_id = "queue_status",
    path = "/api/jobs/queue",
    tag = "jobs",
    summary = "Get running job and queue status",
    responses(
        (status = 200, description = "Queue status", body = QueueStatusModel)
    )
)]
pub(crate) async fn queue_status() -> Result<Json<QueueStatusModel>, ApiError> {
    let status = get_queue_status().await?;
    Ok(Json(status))
}

#[utoipa::path(
    post,
    operation_id = "enqueue_data_extraction",
    path = "/api/jobs/data/extraction",
    tag = "jobs",
    summary = "Run a data extraction job",
    params(DbQueryParams, InferenceQuery),
    responses(
        (status = 202, description = "Enqueued data extraction jobs", body = [JobModel])
    )
)]
pub(crate) async fn enqueue_data_extraction(
    Query(query): Query<InferenceQuery>,
    conn: DbConnection<ReadOnly>,
) -> Result<(StatusCode, Json<Vec<JobModel>>), ApiError> {
    // Validate the models and resolve effective batch_size/threshold at
    // enqueue time, so a bad inference ID fails this request.
    let store = SystemConfigStore::from_env();
    let config = store.load(&conn.index_db)?;
    validate_external_inputs(&job_inference_context().primary, &query.inference_ids).await?;
    let mut jobs = Vec::new();
    for inference_id in query.inference_ids {
        let model = crate::jobs::extraction::load_model_metadata(&inference_id).await?;
        let defaults = crate::jobs::extraction::resolve_job_defaults(
            &config,
            &model,
            query.batch_size,
            query.threshold,
        );
        let job = enqueue_job(JobRequest {
            job_type: JobType::DataExtraction,
            index_db: conn.index_db.clone(),
            user_data_db: conn.user_data_db.clone(),
            metadata: Some(inference_id),
            // The resolved cap, `None` = auto.
            batch_size: defaults.batch_size,
            threshold: defaults.threshold,
            log_id: None,
            tag: None,
        })
        .await?;
        jobs.push(job);
    }
    Ok((StatusCode::ACCEPTED, Json(jobs)))
}

#[utoipa::path(
    delete,
    operation_id = "enqueue_delete_extracted_data",
    path = "/api/jobs/data/extraction",
    tag = "jobs",
    summary = "Delete extracted data",
    params(DbQueryParams, InferenceQuery),
    responses(
        (status = 202, description = "Enqueued data deletion jobs", body = [JobModel])
    )
)]
pub(crate) async fn enqueue_delete_extracted_data(
    Query(query): Query<InferenceQuery>,
    conn: DbConnection<ReadOnly>,
) -> Result<(StatusCode, Json<Vec<JobModel>>), ApiError> {
    let mut jobs = Vec::new();
    for inference_id in query.inference_ids {
        let job = enqueue_job(JobRequest {
            job_type: JobType::DataDeletion,
            index_db: conn.index_db.clone(),
            user_data_db: conn.user_data_db.clone(),
            metadata: Some(inference_id),
            batch_size: None,
            threshold: None,
            log_id: None,
            tag: None,
        })
        .await?;
        jobs.push(job);
    }
    Ok((StatusCode::ACCEPTED, Json(jobs)))
}

#[utoipa::path(
    post,
    operation_id = "enqueue_folder_rescan",
    path = "/api/jobs/folders/rescan",
    tag = "jobs",
    summary = "Run a folder rescan",
    params(DbQueryParams),
    responses(
        (status = 202, description = "Enqueued folder rescan job", body = JobModel)
    )
)]
pub(crate) async fn enqueue_folder_rescan(
    conn: DbConnection<ReadOnly>,
) -> Result<(StatusCode, Json<JobModel>), ApiError> {
    let job = enqueue_job(JobRequest {
        job_type: JobType::FolderRescan,
        index_db: conn.index_db.clone(),
        user_data_db: conn.user_data_db.clone(),
        metadata: None,
        batch_size: None,
        threshold: None,
        log_id: None,
        tag: None,
    })
    .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

#[utoipa::path(
    put,
    operation_id = "enqueue_update_folders",
    path = "/api/jobs/folders",
    tag = "jobs",
    summary = "Update the database with the current folder lists in the config",
    description = "Must be run every time after the folder lists in the config are updated,\nto ensure that the database is in sync with the config.\nIf you update the config through the API, this will be done automatically if needed.\n\nThis will remove files and items from the database that are no longer in the included folders,\nand add files and items that are now in the included folders, as well as remove files and items\nfrom the database that are now in the excluded folders.",
    params(DbQueryParams),
    responses(
        (status = 202, description = "Enqueued folder update job", body = JobModel)
    )
)]
pub(crate) async fn enqueue_update_folders(
    conn: DbConnection<ReadOnly>,
) -> Result<(StatusCode, Json<JobModel>), ApiError> {
    let job = enqueue_job(JobRequest {
        job_type: JobType::FolderUpdate,
        index_db: conn.index_db.clone(),
        user_data_db: conn.user_data_db.clone(),
        metadata: None,
        batch_size: None,
        threshold: None,
        log_id: None,
        tag: None,
    })
    .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

#[utoipa::path(
    post,
    operation_id = "enqueue_db_maintenance",
    path = "/api/jobs/maintenance",
    tag = "jobs",
    summary = "Run database maintenance",
    description = "Enqueues a database maintenance job for the selected database: rebuild the tag \
        item counts, refresh query statistics, truncate the write-ahead log, and reclaim free space \
        (the space reclaim is skipped unless the database actually holds enough free pages to be \
        worth rewriting). Runs at the back of the queue, after everything already queued. \
        If a maintenance job for this database is already queued, that job is upgraded to do all \
        of the above and returned instead of adding a second one. Responds 409 only when a \
        maintenance job for this database is already running, since a pass in flight may already \
        have decided what to skip; retry once it finishes.",
    params(DbQueryParams),
    responses(
        (status = 202, description = "Enqueued (or upgraded) database maintenance job", body = JobModel),
        (status = 409, description = "A maintenance job for this database is already running", body = crate::api_error::ErrorBody)
    )
)]
pub(crate) async fn enqueue_maintenance(
    conn: DbConnection<ReadOnly>,
) -> Result<(StatusCode, Json<JobModel>), ApiError> {
    // 409 rather than a 200 body: there is no job to report. Only a running
    // pass reaches this; a queued one is upgraded and returned.
    let job = enqueue_db_maintenance(&conn.index_db, &conn.user_data_db)
        .await?
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::CONFLICT,
                "A maintenance job for this database is already running.",
            )
        })?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

#[utoipa::path(
    delete,
    operation_id = "cancel_queued",
    path = "/api/jobs/queue",
    tag = "jobs",
    summary = "Cancel queued jobs",
    params(QueueCancelQuery),
    responses(
        (status = 200, description = "Queued jobs cancelled", body = QueueCancelResponse)
    )
)]
pub(crate) async fn cancel_queued(
    Query(query): Query<QueueCancelQuery>,
) -> Result<Json<QueueCancelResponse>, ApiError> {
    let cancelled =
        cancel_queued_jobs(query.queue_ids, suppress_maintenance(query.run_maintenance)).await?;
    if cancelled.is_empty() {
        return Err(ApiError::not_found("No matching queued jobs found."));
    }
    Ok(Json(QueueCancelResponse {
        cancelled_jobs: cancelled,
    }))
}

#[utoipa::path(
    post,
    operation_id = "cancel_current_job",
    path = "/api/jobs/cancel",
    tag = "jobs",
    summary = "Cancel the currently running job",
    params(CancelRunningQuery),
    responses(
        (status = 200, description = "Running job cancelled", body = CancelResponse)
    )
)]
pub(crate) async fn cancel_current_job(
    Query(query): Query<CancelRunningQuery>,
) -> Result<Json<CancelResponse>, ApiError> {
    let cancelled = cancel_running_job(suppress_maintenance(query.run_maintenance)).await?;
    let job_id = cancelled.ok_or_else(|| ApiError::not_found("No job is currently running."))?;
    Ok(Json(CancelResponse {
        detail: format!("Job {job_id} cancelled."),
    }))
}

#[utoipa::path(
    get,
    operation_id = "get_folders",
    path = "/api/jobs/folders",
    tag = "jobs",
    summary = "Get the current folder lists",
    description = "Get the current included and excluded folders in the database.\nThese are the folders that are being scanned and not being scanned, respectively.\n\nThis list may differ from the config, if the database has not been updated.",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Current folder lists", body = FoldersResponse)
    )
)]
pub(crate) async fn get_folders(
    mut conn: DbConnection<ReadOnly>,
) -> Result<Json<FoldersResponse>, ApiError> {
    let included = get_folders_from_database(&mut conn.conn, true).await?;
    let excluded = get_folders_from_database(&mut conn.conn, false).await?;
    Ok(Json(FoldersResponse {
        included_folders: included,
        excluded_folders: excluded,
    }))
}

#[utoipa::path(
    get,
    operation_id = "get_scan_history",
    path = "/api/jobs/folders/history",
    tag = "jobs",
    summary = "Get the scan history",
    params(DbQueryParams, HistoryQuery),
    responses(
        (status = 200, description = "Scan history", body = [crate::db::file_scans::FileScanRecord])
    )
)]
pub(crate) async fn get_scan_history(
    Query(query): Query<HistoryQuery>,
    mut conn: DbConnection<ReadOnly>,
) -> Result<Json<Vec<crate::db::file_scans::FileScanRecord>>, ApiError> {
    let page = query.page.unwrap_or(1);
    let scans = get_all_file_scans(&mut conn.conn, page, query.page_size).await?;
    Ok(Json(scans))
}

#[utoipa::path(
    delete,
    operation_id = "delete_scan_data",
    path = "/api/jobs/data/history",
    tag = "jobs",
    summary = "Deletes data generated by the scans given log ids",
    params(DbQueryParams, LogIdQuery),
    responses(
        (status = 200, description = "Enqueued data deletion jobs", body = [JobModel])
    )
)]
pub(crate) async fn delete_scan_data(
    Query(query): Query<LogIdQuery>,
    conn: DbConnection<ReadOnly>,
) -> Result<Json<Vec<JobModel>>, ApiError> {
    let mut jobs = Vec::new();
    for log_id in query.log_ids {
        let job = enqueue_job(JobRequest {
            job_type: JobType::JobDataDeletion,
            index_db: conn.index_db.clone(),
            user_data_db: conn.user_data_db.clone(),
            metadata: None,
            batch_size: None,
            threshold: None,
            log_id: Some(log_id),
            tag: None,
        })
        .await?;
        jobs.push(job);
    }
    Ok(Json(jobs))
}

#[utoipa::path(
    get,
    operation_id = "get_extraction_history",
    path = "/api/jobs/data/history",
    tag = "jobs",
    summary = "Get the extraction history",
    params(DbQueryParams, HistoryQuery),
    responses(
        (status = 200, description = "Extraction history", body = [LogRecord])
    )
)]
pub(crate) async fn get_extraction_history(
    Query(query): Query<HistoryQuery>,
    mut conn: DbConnection<ReadOnly>,
) -> Result<Json<Vec<LogRecord>>, ApiError> {
    let page = query.page.unwrap_or(1);
    let logs = get_all_data_logs(&mut conn.conn, page, query.page_size).await?;
    Ok(Json(logs))
}

/// The opaque part of each tag. A comma can be part of one, and multiple field
/// lines form one list. Weak tags count: a proxy that compresses the response
/// makes the tag weak, and the tag still names the exact file.
fn config_if_match(headers: &HeaderMap) -> Result<ConfigIfMatch<'_>, ApiError> {
    let values = headers.get_all(header::IF_MATCH);
    let Some(first) = values.iter().next() else {
        return Ok(ConfigIfMatch::Unconditional);
    };
    if first.as_bytes().trim_ascii() == b"*" && values.iter().count() == 1 {
        return Ok(ConfigIfMatch::Exists);
    }

    let invalid = || ApiError::bad_request("Invalid If-Match header");
    let mut tags = Vec::new();
    for value in values {
        let mut rest = value.as_bytes().trim_ascii();
        while !rest.is_empty() {
            if let Some(tail) = rest.strip_prefix(b",") {
                rest = tail.trim_ascii_start();
                continue;
            }
            let tag = rest.strip_prefix(b"W/").unwrap_or(rest);
            let opaque = tag.strip_prefix(b"\"").ok_or_else(invalid)?;
            let end = opaque.iter().position(|&b| b == b'"').ok_or_else(invalid)?;
            if opaque[..end].iter().any(|&b| b < 0x21 || b == 0x7f) {
                return Err(invalid());
            }
            tags.push(&opaque[..end]);
            rest = opaque[end + 1..].trim_ascii_start();
            if !rest.is_empty() && !rest.starts_with(b",") {
                return Err(invalid());
            }
        }
    }
    Ok(ConfigIfMatch::Tags(tags))
}

#[utoipa::path(
    put,
    operation_id = "update_config",
    path = "/api/jobs/config",
    tag = "jobs",
    summary = "Update the system configuration",
    params(DbQueryParams, ConfigUpdateQuery,
        ("If-Match" = Option<String>, Header, description = "Strong ETag from GET /api/jobs/config. Accepts a list of tags or * for an existing file. Omit for an unconditional save.")
    ),
    request_body(content = SystemConfig, description = "The new system configuration"),
    responses(
        (status = 200, description = "Updated system configuration", body = SystemConfig),
        (status = 403, description = "Server is in read-only mode", body = crate::api_error::ErrorBody),
        (status = 409, description = "`remove_cron_jobs` does not match the stored schedule; nothing was written", body = crate::api_error::ErrorBody),
        (status = 412, description = "The stored configuration no longer matches If-Match. Nothing was written.", body = crate::api_error::ErrorBody)
    )
)]
pub(crate) async fn update_config(
    Query(query): Query<ConfigUpdateQuery>,
    conn: DbConnection<ReadOnly>,
    headers: HeaderMap,
    Json(config): Json<SystemConfig>,
) -> Result<Json<SystemConfig>, ApiError> {
    let store = SystemConfigStore::from_env();
    store.ensure_writable()?;
    // Python accepts unparseable cron strings and fails invisibly inside the
    // scheduler forever; reject them here so typos surface at save time.
    if let Err(err) = cron::validate_cron_schedule(&config.cron_schedule) {
        return Err(ApiError::bad_request(format!(
            "Invalid cron_schedule {:?}: {err}",
            config.cron_schedule
        )));
    }
    // External-input validation is scoped to the cron-job models this save
    // ADDS, so an unreachable upstream never fails an unrelated save.
    let condition = config_if_match(&headers)?;
    let before = store.load_for_update(&conn.index_db, &condition)?;
    let added = newly_scheduled_inference_ids(&before, &config);
    validate_external_inputs(&job_inference_context().primary, &added).await?;
    // Normalize retired quantizer kinds in the saved section; rejecting them
    // would 400 unrelated saves. Invalid sections are still rejected.
    let mut config = config;
    if let Some(quants) = &mut config.vector_quants {
        if crate::db::vector_quants::normalize_retired(quants) {
            tracing::info!(
                index_db = %conn.index_db,
                "normalized retired 'binary' vector quant profiles to 'int8' in the saved config"
            );
        }
        if let Err(message) = crate::db::vector_quants::resolve_desired(quants) {
            return Err(ApiError::bad_request(message));
        }
    }
    store.save_if_matching(&conn.index_db, &config, &query.remove_cron_jobs, &condition)?;
    let config = store.load(&conn.index_db)?;
    let _ = continuous_scan::notify_config_change(&conn.index_db).await;
    let _ = cron::notify_config_change(&conn.index_db).await;
    // The TOML write, the discrepancy check and its consequence are one action.
    crate::jobs::vector_quants::check_and_schedule(&conn.index_db, &conn.user_data_db).await;
    let resync_needed = is_resync_needed(&conn.index_db, &conn.user_data_db, &config).await?;
    if resync_needed {
        let _ = enqueue_job(JobRequest {
            job_type: JobType::FolderUpdate,
            index_db: conn.index_db.clone(),
            user_data_db: conn.user_data_db.clone(),
            metadata: None,
            batch_size: None,
            threshold: None,
            log_id: None,
            tag: None,
        })
        .await?;
    }
    Ok(Json(config))
}

/// Cron-job inference IDs that `after` schedules and `before` does not, in
/// `after`'s order, deduplicated.
fn newly_scheduled_inference_ids(before: &SystemConfig, after: &SystemConfig) -> Vec<String> {
    let known = before
        .cron_jobs
        .iter()
        .map(|job| job.inference_id.as_str())
        .collect::<std::collections::HashSet<_>>();
    let mut added: Vec<String> = Vec::new();
    for job in &after.cron_jobs {
        if !known.contains(job.inference_id.as_str()) && !added.contains(&job.inference_id) {
            added.push(job.inference_id.clone());
        }
    }
    added
}

/// Validate declarations when the upstream supports the additive endpoint.
/// A 404 from older remote Python servers is accepted; other discovery
/// failures surface. With nothing to validate the upstream is not contacted.
async fn validate_external_inputs(
    client: &crate::inferio_client::InferenceApiClient,
    inference_ids: &[String],
) -> Result<(), ApiError> {
    if inference_ids.is_empty() {
        return Ok(());
    }
    let status = match client.get_external_inputs_optional().await {
        Ok(Some(status)) => status,
        Ok(None) => return Ok(()),
        Err(error) => {
            tracing::error!(
                error = %format_args!("{error:#}"),
                "failed to validate inference external inputs"
            );
            return Err(crate::inference_errors::upstream_api_error(
                &error,
                client.base_url(),
                || ApiError::internal("Failed to validate inference external inputs"),
            ));
        }
    };
    for inference_id in inference_ids {
        let Some(usages) = status
            .get("models")
            .and_then(|models| models.get(inference_id))
            .and_then(JsonValue::as_array)
        else {
            continue;
        };
        for usage in usages {
            if usage.get("required").and_then(JsonValue::as_bool) != Some(true) {
                continue;
            }
            let Some(id) = usage.get("id").and_then(JsonValue::as_str) else {
                continue;
            };
            let definition = &status["definitions"][id];
            if definition.get("configured").and_then(JsonValue::as_bool) != Some(true) {
                let label = definition
                    .get("label")
                    .and_then(JsonValue::as_str)
                    .unwrap_or(id);
                return Err(ApiError::bad_request(format!(
                    "Model {inference_id} requires additional configuration: {label}"
                )));
            }
        }
    }
    Ok(())
}

#[utoipa::path(
    get,
    operation_id = "get_config",
    path = "/api/jobs/config",
    tag = "jobs",
    summary = "Get the current system configuration",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Current system configuration", body = SystemConfig,
            headers(("ETag" = String, description = "Strong validator of the stored configuration. Send unchanged as If-Match on PUT to detect concurrent edits."))
        )
    )
)]
pub(crate) async fn get_config(
    conn: DbConnection<ReadOnly>,
) -> Result<(HeaderMap, Json<SystemConfig>), ApiError> {
    let store = SystemConfigStore::from_env();
    let (config, etag) = store.load_with_etag(&conn.index_db)?;
    let mut headers = HeaderMap::new();
    headers.insert(header::ETAG, etag.parse().expect("quoted hexadecimal ETag"));
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    Ok((headers, Json(config)))
}

#[utoipa::path(
    get,
    operation_id = "get_setter_data_count",
    path = "/api/jobs/data/setters/total",
    tag = "jobs",
    summary = "Get the total count of index data entry for each setter",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Total setter data counts", body = SetterDataStats)
    )
)]
pub(crate) async fn get_setter_data_count(
    mut conn: DbConnection<ReadOnly>,
) -> Result<Json<SetterDataStats>, ApiError> {
    let totals = get_setters_total_data(&mut conn.conn).await?;
    Ok(Json(SetterDataStats {
        total_counts: totals,
    }))
}

/// Filters for the extraction failure ledger. Every field is independently
/// optional; the vocabularies are the ledger's own
/// (docs/failed-media-retry-design.md).
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct ExtractionFailuresQuery {
    /// Only failures recorded for this setter. Deliberately *not* validated
    /// against the known setters, so a typo answers "no failures".
    #[param(nullable)]
    setter: Option<String>,
    /// `input`, `blocked` or `resource`. Anything else is a 400.
    #[param(nullable)]
    error_class: Option<String>,
    /// `prepare`, `inference` or `output` (`output` only on `job_failures`).
    #[param(nullable)]
    stage: Option<String>,
    /// Prefix of the recorded mime type, e.g. `image/`.
    #[param(nullable)]
    mime_prefix: Option<String>,
    /// Page size. Defaults to 100; values outside 1..=1000 are clamped into
    /// that range rather than rejected. Deliberately unconstrained in the
    /// schema: a generated validating client must not refuse a request the
    /// server accepts.
    #[param(nullable)]
    limit: Option<i64>,
    /// Rows to skip. Values below 0 are clamped to 0 (start at the beginning),
    /// not rejected — same reason as `limit`.
    #[param(nullable)]
    offset: Option<i64>,
}

/// Filters for the filescan failure ledger. Deliberately *not* the extraction
/// query type: scan failures have no setter.
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct ScanFailuresQuery {
    /// `input`, `blocked` or `resource`. Anything else is a 400.
    #[param(nullable)]
    error_class: Option<String>,
    /// `mime`, `metadata`, `header` or `decode`.
    #[param(nullable)]
    stage: Option<String>,
    /// Prefix of the recorded mime type, e.g. `image/`. Rows whose mime guess
    /// is what failed have no mime type and match no prefix.
    #[param(nullable)]
    mime_prefix: Option<String>,
    /// Page size. Defaults to 100; values outside 1..=1000 are clamped into
    /// that range rather than rejected. Deliberately unconstrained in the
    /// schema: a generated validating client must not refuse a request the
    /// server accepts.
    #[param(nullable)]
    limit: Option<i64>,
    /// Rows to skip. Values below 0 are clamped to 0 (start at the beginning),
    /// not rejected — same reason as `limit`.
    #[param(nullable)]
    offset: Option<i64>,
}

/// One recorded extraction failure, as served to the audit surface.
#[derive(serde::Serialize, ToSchema)]
pub(crate) struct ExtractionFailure {
    /// Ledger row id, stable for as long as the row lives; the UI keys on it.
    id: i64,
    sha256: String,
    /// A representative path (an available file first); null if none remain.
    path: Option<String>,
    /// The item's mime type as recorded when the failure happened.
    mime_type: String,
    setter_name: String,
    /// `prepare` or `inference`.
    stage: String,
    /// `input`, `blocked` or `resource`.
    error_class: String,
    /// The missing dependency for a `blocked` row (`pdfium`, `html-renderer`
    /// or `ffmpeg`), null otherwise.
    blocker: Option<String>,
    /// Human-readable message, clamped when it was recorded.
    error: String,
    /// Attempts needed before the verdict suppresses the item.
    skip_after: i64,
    attempts: i64,
    /// `attempts >= skip_after`: the verdict is confirmed and the work query
    /// is skipping this item. False means it is recorded but unconfirmed.
    active: bool,
    /// The last job that saw this failure. Null only when it was recorded
    /// outside a job; not a foreign key, so the job may no longer exist.
    last_job_id: Option<i64>,
    first_seen: String,
    last_seen: String,
}

/// One recorded filescan failure, as served to the audit surface.
#[derive(serde::Serialize, ToSchema)]
pub(crate) struct ScanFailure {
    id: i64,
    /// The path is the key of this ledger: these failures happen before an
    /// item — or even a hash — exists.
    path: String,
    /// `mime`, `metadata`, `header` or `decode`.
    stage: String,
    /// `input`, `blocked` or `resource`.
    error_class: String,
    blocker: Option<String>,
    /// The extension-based guess, or null when the guess is what failed.
    mime_type: Option<String>,
    error: String,
    skip_after: i64,
    attempts: i64,
    /// `attempts >= skip_after`: the verdict is confirmed. Not the same as
    /// "this path will be skipped": the walker also requires the file to still
    /// have the `last_modified`/`file_size` the failure was recorded against. A
    /// `decode`-stage row is audit-only.
    active: bool,
    /// The last scan that saw this failure. Null only when it was recorded
    /// outside a scan; not a foreign key, so the scan may no longer exist.
    last_scan_id: Option<i64>,
    first_seen: String,
    last_seen: String,
}

/// One item a job could not process and has no verdict for. Unlike an
/// [`ExtractionFailure`] it suppresses nothing: the next run selects it again.
// See docs/failed-media-retry-design.md, "The other half: failures with no
// verdict" (a plain comment, so it stays out of the OpenAPI description).
#[derive(serde::Serialize, ToSchema)]
pub(crate) struct JobItemFailure {
    /// Row id, stable for as long as the row lives.
    id: i64,
    /// The internal `data_jobs` ID of the job that failed the item. It can
    /// differ from the History ID.
    job_id: i64,
    /// The History ID (`data_log.id`) shared with Job History and
    /// `FailedJobRecord.log_id`. This links the item to its job on any page.
    /// Null only when no history row names the job.
    log_id: Option<i64>,
    sha256: String,
    /// A representative path of the item; null if none remain.
    path: Option<String>,
    mime_type: String,
    /// The model whose job failed the item.
    setter_name: String,
    /// `prepare`, `inference` or `output`.
    stage: String,
    /// The error text, clamped when it was recorded.
    error: String,
    /// Whether the item had already been re-submitted once.
    requeued: bool,
    /// When the item failed (not when the record was written).
    occurred_at: String,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct ExtractionFailuresResponse {
    /// Recorded media verdicts matching the filters, ignoring the page window.
    total: i64,
    /// The retry ledger: media a setter has already rejected.
    failures: Vec<ExtractionFailure>,
    /// Per-job item failures matching the filters, ignoring the page window.
    job_failures_total: i64,
    /// Unexplained failures, paged like `failures`; verdict filters empty it.
    job_failures: Vec<JobItemFailure>,
    /// Jobs that ended `partial`, `failed` or `cancelled`, ignoring the page.
    failed_jobs_total: i64,
    /// The failures' jobs, newest first; not narrowed by `setter` or `stage`.
    failed_jobs: Vec<crate::db::job_failures::FailedJobRecord>,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct ScanFailuresResponse {
    /// How many failures match the filters, ignoring the page window.
    total: i64,
    failures: Vec<ScanFailure>,
}

/// A class outside the vocabulary is a typo, and silently answering "no
/// failures" to it is the one thing an audit surface must not do. Deliberately
/// *not* applied to `stage`, whose vocabularies differ between the ledgers.
fn validate_error_class(error_class: Option<String>) -> Result<Option<String>, ApiError> {
    if let Some(class) = &error_class
        && !ERROR_CLASSES.contains(&class.as_str())
    {
        return Err(ApiError::bad_request(format!(
            "Unknown error_class {class:?}; expected one of {}",
            ERROR_CLASSES.join(", ")
        )));
    }
    Ok(error_class)
}

#[utoipa::path(
    get,
    operation_id = "get_extraction_failures",
    path = "/api/jobs/data/failures",
    tag = "jobs",
    summary = "List recorded data extraction failures",
    description = "Everything a data extraction has failed on, in three lists. `failures` is \
        the extraction failure ledger: media a setter has already rejected, which the work \
        query therefore skips. Read-only by design — a row is cleared when the file's content \
        changes, when a missing dependency appears, or by a shipped retry directive, never by \
        an API call. `job_failures` is the opposite: items a job attempted and could not \
        finish, with nothing on record explaining why (the inference worker died mid-request, \
        the server was down, a write failed); those items are untouched and the next run \
        selects them again. `failed_jobs` is the jobs behind them, `partial` included — a \
        partial job ran to the end with some of its items left undone. All three are newest \
        first and share the limit/offset window, each against its own total.",
    params(DbQueryParams, ExtractionFailuresQuery),
    responses(
        (status = 200, description = "Recorded extraction failures", body = ExtractionFailuresResponse)
    )
)]
pub(crate) async fn get_extraction_failures(
    Query(query): Query<ExtractionFailuresQuery>,
    mut conn: DbConnection<ReadOnly>,
) -> Result<Json<ExtractionFailuresResponse>, ApiError> {
    let error_class = validate_error_class(query.error_class)?;
    // Verdict-only filters cannot describe unexplained failures, so the
    // job-side lists are omitted for them (documented on the schema).
    let verdict_only = error_class.is_some() || query.mime_prefix.is_some();
    let filters = ExtractionErrorFilters {
        setter: query.setter.clone(),
        error_class,
        stage: query.stage.clone(),
        mime_prefix: query.mime_prefix,
        limit: query.limit,
        offset: query.offset.unwrap_or(0),
    };
    // Count first, then the page: a row written between the two shows up as a
    // total one larger than the page explains, which is the harmless direction.
    let total = count_extraction_errors(&mut conn.conn, &filters).await?;
    let rows = list_extraction_errors(&mut conn.conn, &filters).await?;

    let (job_failures_total, job_failure_rows, failed_jobs_total, failed_jobs) = if verdict_only {
        (0, Vec::new(), 0, Vec::new())
    } else {
        let job_filters = JobFailureFilters {
            setter: query.setter,
            stage: query.stage,
            limit: query.limit,
            offset: filters.offset,
        };
        let job_failures_total = count_job_failures(&mut conn.conn, &job_filters).await?;
        let job_failure_rows = list_job_failures(&mut conn.conn, &job_filters).await?;
        // Not setter-filtered: a job record already names its setter.
        let failed_jobs_total = count_failed_jobs(&mut conn.conn).await?;
        let failed_jobs = list_failed_jobs(&mut conn.conn, query.limit, filters.offset).await?;
        (
            job_failures_total,
            job_failure_rows,
            failed_jobs_total,
            failed_jobs,
        )
    };

    Ok(Json(ExtractionFailuresResponse {
        total,
        job_failures_total,
        job_failures: job_failure_rows
            .into_iter()
            .map(|row| JobItemFailure {
                id: row.id,
                job_id: row.job_id,
                log_id: row.log_id,
                sha256: row.item_sha256,
                path: row.path,
                mime_type: row.mime_type,
                setter_name: row.setter_name,
                stage: row.stage,
                error: row.error,
                requeued: row.requeued,
                occurred_at: row.occurred_at,
            })
            .collect(),
        failed_jobs_total,
        failed_jobs,
        failures: rows
            .into_iter()
            .map(|row| ExtractionFailure {
                id: row.id,
                sha256: row.item_sha256,
                path: row.path,
                mime_type: row.mime_type,
                setter_name: row.setter_name,
                stage: row.stage,
                error_class: row.error_class,
                blocker: row.blocker,
                error: row.error,
                active: row.attempts >= row.skip_after,
                skip_after: row.skip_after,
                attempts: row.attempts,
                last_job_id: row.last_job_id,
                first_seen: row.first_seen,
                last_seen: row.last_seen,
            })
            .collect(),
    }))
}

#[utoipa::path(
    get,
    operation_id = "get_scan_failures",
    path = "/api/jobs/scan/failures",
    tag = "jobs",
    summary = "List recorded file scan failures",
    description = "The filescan failure ledger: paths the scan could not get as far as an item \
        for. A confirmed row (`active`) is skipped only while the file still has the mtime and \
        size the failure was recorded against, so a repaired or modified file is re-attempted on \
        the next scan regardless. Read-only by design — a row is cleared when the file's mtime or \
        size changes, when the path stops being walked, when a missing dependency appears, or by \
        a shipped retry directive. Newest first, paginated with limit/offset against `total`.",
    params(DbQueryParams, ScanFailuresQuery),
    responses(
        (status = 200, description = "Recorded scan failures", body = ScanFailuresResponse)
    )
)]
pub(crate) async fn get_scan_failures(
    Query(query): Query<ScanFailuresQuery>,
    mut conn: DbConnection<ReadOnly>,
) -> Result<Json<ScanFailuresResponse>, ApiError> {
    let filters = ScanErrorFilters {
        error_class: validate_error_class(query.error_class)?,
        stage: query.stage,
        mime_prefix: query.mime_prefix,
        limit: query.limit,
        offset: query.offset.unwrap_or(0),
    };
    let total = count_scan_errors(&mut conn.conn, &filters).await?;
    let rows = list_scan_errors(&mut conn.conn, &filters).await?;
    Ok(Json(ScanFailuresResponse {
        total,
        failures: rows
            .into_iter()
            .map(|row| ScanFailure {
                id: row.id,
                path: row.path,
                stage: row.stage,
                error_class: row.error_class,
                blocker: row.blocker,
                mime_type: row.mime_type,
                error: row.error,
                active: row.attempts >= row.skip_after,
                skip_after: row.skip_after,
                attempts: row.attempts,
                last_scan_id: row.last_scan_id,
                first_seen: row.first_seen,
                last_seen: row.last_seen,
            })
            .collect(),
    }))
}

#[derive(Debug, serde::Serialize, ToSchema)]
pub(crate) struct VectorQuantActionResponse {
    pub detail: String,
}

#[derive(Debug, Deserialize, ToSchema)]
pub(crate) struct VectorQuantRebuildRequest {
    /// The quant profile name to rebuild.
    pub profile: String,
    /// A setter of the embedding space to rebuild; xmodal siblings rebuild
    /// together.
    pub setter_name: String,
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct VectorQuantStatusQuery {
    /// Include per-setter vector/quantized counts. These are full index scans;
    /// pass false when only names and states are needed.
    #[serde(default = "default_true")]
    counts: bool,
}

fn default_true() -> bool {
    true
}

#[utoipa::path(
    get,
    operation_id = "get_vector_quants",
    path = "/api/jobs/quants",
    tag = "jobs",
    summary = "Get vector quantization status",
    description = "Desired (config.toml) merged with actual (DB) state of the vector quant profiles: per-profile setters coverage, build progress, size on disk and whether a reconcile is needed.",
    params(DbQueryParams, VectorQuantStatusQuery),
    responses(
        (status = 200, description = "Vector quantization status", body = VectorQuantStatus)
    )
)]
pub(crate) async fn get_vector_quants(
    mut conn: DbConnection<ReadOnly>,
    Query(params): Query<VectorQuantStatusQuery>,
) -> Result<Json<VectorQuantStatus>, ApiError> {
    // Invalid config is inert everywhere else (no reconcile action); here it
    // is worth surfacing, since the card is exactly where the user would fix
    // it. A config.toml that cannot be read or parsed fails as on
    // `GET /jobs/config`.
    let config = SystemConfigStore::from_env().load(&conn.index_db)?;
    let quants = crate::db::system_config::effective_vector_quants(&config);
    let desired = crate::db::vector_quants::resolve_desired(&quants).map_err(|reason| {
        ApiError::bad_request(format!(
            "The [vector_quants] section of this database's config.toml is invalid: {reason}. \
             Fix it to manage quant profiles."
        ))
    })?;
    // Drift alone doesn't mean the user has to do anything: every action that
    // creates drift also enqueues the reconcile that resolves it. Report the
    // in-flight job so the card can say "converging" instead of "act now".
    //
    // The two reads can't be atomic, so bracket the DB read with them; the
    // worst case is one extra poll reading "converging" after the work is done.
    let pending_before = reconcile_job_pending(&conn.index_db).await?;
    let mut status =
        crate::db::vector_quants::load_status(&mut conn.conn, desired, params.counts).await?;
    status.reconcile_scheduled = pending_before || reconcile_job_pending(&conn.index_db).await?;
    Ok(Json(status))
}

#[utoipa::path(
    post,
    operation_id = "enqueue_vector_quant_reconcile",
    path = "/api/jobs/quants/reconcile",
    tag = "jobs",
    summary = "Enqueue a vector quant reconcile job",
    description = "Enqueues a reconcile job for the selected database (deduplicated: no-op when one is already queued or running). The job is stateless and converges the DB to the configured desired state.",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Reconcile triggered", body = VectorQuantActionResponse)
    )
)]
pub(crate) async fn enqueue_vector_quant_reconcile(
    conn: DbConnection<ReadOnly>,
) -> Result<Json<VectorQuantActionResponse>, ApiError> {
    let detail = enqueue_reconcile_deduped(&conn.index_db, &conn.user_data_db).await?;
    Ok(Json(VectorQuantActionResponse { detail }))
}

#[utoipa::path(
    post,
    operation_id = "rebuild_vector_quant_pair",
    path = "/api/jobs/quants/rebuild",
    tag = "jobs",
    summary = "Rebuild a quant profile's artifact for an embedding space",
    description = "Marks the embedding space containing the given setter for rebuild under the given profile (the int8 scale is recomputed and every code rewritten at a bumped revision) and enqueues a reconcile job. The affected setters search exact until the rebuild completes. Explicit user action by design — a recomputed scale invalidates every code already stored for the space, so search results move; that is never background-silent.",
    params(DbQueryParams),
    request_body(content = VectorQuantRebuildRequest, description = "The profile and setter to rebuild"),
    responses(
        (status = 200, description = "Rebuild scheduled", body = VectorQuantActionResponse)
    )
)]
pub(crate) async fn rebuild_vector_quant_pair(
    mut conn: DbConnection<ReadOnly>,
    Json(request): Json<VectorQuantRebuildRequest>,
) -> Result<Json<VectorQuantActionResponse>, ApiError> {
    let profile_id = crate::db::vector_quants::active_profile_id(&mut conn.conn, &request.profile)
        .await?
        .ok_or_else(|| {
            ApiError::bad_request(format!("Unknown vector quant profile: {}", request.profile))
        })?;
    let setter_ids =
        crate::db::vector_quants::space_setter_ids(&mut conn.conn, &request.setter_name).await?;
    if setter_ids.is_empty() {
        return Err(ApiError::bad_request(format!(
            "Setter has no embeddings: {}",
            request.setter_name
        )));
    }
    call_index_db_writer(&conn.index_db, |reply| {
        IndexDbWriterMessage::VectorQuantMarkRebuild {
            profile_id,
            setter_ids: setter_ids.clone(),
            reply,
        }
    })
    .await?;
    let detail = enqueue_reconcile_deduped(&conn.index_db, &conn.user_data_db).await?;
    Ok(Json(VectorQuantActionResponse {
        detail: format!("Rebuild marked. {detail}"),
    }))
}

/// True when a reconcile job for this index DB is queued or running — the
/// same condition `enqueue_reconcile_deduped` dedups on.
async fn reconcile_job_pending(index_db: &str) -> Result<bool, ApiError> {
    let queue = get_queue_status().await?;
    Ok(queue
        .queue
        .iter()
        .any(|job| job.index_db == index_db && job.tag.as_deref() == Some(RECONCILE_JOB_TAG)))
}

async fn enqueue_reconcile_deduped(index_db: &str, user_data_db: &str) -> Result<String, ApiError> {
    let request = JobRequest {
        job_type: JobType::VectorQuantReconcile,
        index_db: index_db.to_string(),
        user_data_db: user_data_db.to_string(),
        metadata: None,
        batch_size: None,
        threshold: None,
        log_id: None,
        tag: Some(RECONCILE_JOB_TAG.to_string()),
    };
    let dedup = BatchDedup {
        tag: RECONCILE_JOB_TAG.to_string(),
        index_db: index_db.to_string(),
    };
    let result = enqueue_jobs_with_dedup(vec![request], vec![dedup]).await?;
    if result.was_skipped(index_db) {
        Ok("A reconcile job for this database is already queued or running.".to_string())
    } else {
        Ok("Reconcile job enqueued.".to_string())
    }
}

#[utoipa::path(
    post,
    operation_id = "manual_trigger_cronjob",
    path = "/api/jobs/cronjob/run",
    tag = "jobs",
    summary = "Manually trigger a cronjob run",
    description = "Manually trigger the configured cronjob to run on the selected database.",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Cronjob triggered", body = CronJobResponse)
    )
)]
pub(crate) async fn manual_trigger_cronjob(
    conn: DbConnection<ReadOnly>,
) -> Result<Json<CronJobResponse>, ApiError> {
    let detail = match cron::run_cronjob(&conn.index_db, &conn.user_data_db).await? {
        CronRunOutcome::Enqueued(_) => "Cronjob triggered.".to_string(),
        // Python also replies 200 here (the skip is silent); keep the status
        // code but say what happened.
        CronRunOutcome::Skipped => {
            "Cronjob skipped: a previous cronjob for this database is still queued or running."
                .to_string()
        }
    };
    Ok(Json(CronJobResponse { detail }))
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct CronScheduleResponse {
    /// Whether automatic cron runs are enabled for this database.
    enabled: bool,
    /// The configured cron schedule string.
    cron_schedule: String,
    /// Whether the configured schedule string parses.
    valid: bool,
    /// Next automatic run (RFC 3339, local time), when scheduling is active.
    next_run: Option<String>,
    /// Last automatic run fired by this process (RFC 3339, local time).
    /// Manual triggers are not included.
    last_run: Option<String>,
}

#[utoipa::path(
    get,
    operation_id = "get_cronjob_schedule",
    path = "/api/jobs/cronjob/schedule",
    tag = "jobs",
    summary = "Get the cronjob schedule status",
    description = "Get the configured cron schedule for the selected database along with the next and last automatic run times.",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Cronjob schedule status", body = CronScheduleResponse)
    )
)]
pub(crate) async fn get_cronjob_schedule(
    conn: DbConnection<ReadOnly>,
) -> Result<Json<CronScheduleResponse>, ApiError> {
    let store = SystemConfigStore::from_env();
    let config = store.load(&conn.index_db)?;
    let status = cron::get_schedule_status(&conn.index_db)
        .await
        .unwrap_or_default();
    Ok(Json(CronScheduleResponse {
        enabled: config.enable_cron_job,
        valid: cron::validate_cron_schedule(&config.cron_schedule).is_ok(),
        cron_schedule: config.cron_schedule,
        next_run: status.next_run.map(|time| time.to_rfc3339()),
        last_run: status.last_run.map(|time| time.to_rfc3339()),
    }))
}

/// Change-detection mode configured for the continuous filescan.
#[derive(serde::Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ContinuousScanMode {
    /// Native OS filesystem watcher. Only reliable on local folders.
    Watcher,
    /// Recurring directory-mtime poller. Required for network mounts
    /// (NFS/SMB), where native watchers do not receive events.
    Poller,
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct ContinuousScanStatusResponse {
    /// Whether continuous scanning is enabled in this database's config.
    enabled: bool,
    /// Whether the scanner is currently watching for changes. False when
    /// disabled, while paused for a running job, or when the configured
    /// watched folders produced no valid watch roots.
    active: bool,
    /// Whether the scanner is temporarily paused while a job runs on this
    /// database. It resumes automatically when the job finishes.
    paused_for_job: bool,
    /// Change-detection mode from the configuration. This is what was asked
    /// for, not necessarily what is running — see `watcher_fallback`.
    mode: ContinuousScanMode,
    /// True when `mode` is `watcher` but the OS watcher could not be started,
    /// so polling is standing in for it. The usual cause is the system's limit
    /// on watched paths being too low for the size of the watched tree.
    watcher_fallback: bool,
    /// Poll interval actually in effect, including when `watcher_fallback` is
    /// set. Null in watcher mode.
    poll_interval_secs: Option<u64>,
    /// The folder roots being watched for changes (the global included
    /// folders when no continuous watched folders are configured).
    watch_roots: Vec<String>,
    /// Configured watched folders that were rejected because they are not
    /// inside an included folder or fall under an excluded folder.
    invalid_includes: Vec<String>,
    /// False when every configured watched folder was rejected; continuous
    /// scanning is inactive in that case even when enabled.
    roots_valid: bool,
}

#[utoipa::path(
    get,
    operation_id = "get_continuous_scan_status",
    path = "/api/jobs/continuous/status",
    tag = "jobs",
    summary = "Get the continuous filescan status",
    description = "Report the live state of the continuous filescan for the selected database: \
        whether it is enabled and actively watching, the change-detection mode in effect, the \
        effective watch roots, and any configured watched folders that were rejected.",
    params(DbQueryParams),
    responses(
        (status = 200, description = "Continuous filescan status", body = ContinuousScanStatusResponse)
    )
)]
pub(crate) async fn get_continuous_scan_status(
    conn: DbConnection<ReadOnly>,
) -> Result<Json<ContinuousScanStatusResponse>, ApiError> {
    let store = SystemConfigStore::from_env();
    let config = store.load(&conn.index_db)?;
    let poll_interval_secs = config
        .continuous_filescan
        .poll_interval_secs
        .filter(|secs| *secs > 0);
    let mode = match poll_interval_secs {
        Some(_) => ContinuousScanMode::Poller,
        None => ContinuousScanMode::Watcher,
    };
    let snapshot = continuous_scan::get_scan_status(&conn.index_db).await?;
    let response = match snapshot {
        Some(snapshot) => ContinuousScanStatusResponse {
            enabled: config.continuous_filescan.enabled,
            // Not merely "unpaused": a watcher that failed to start leaves the
            // actor unpaused with no change detection running at all.
            active: !snapshot.paused && snapshot.watching,
            paused_for_job: snapshot.paused_for_job,
            mode,
            watcher_fallback: snapshot.watcher_fallback,
            // Prefer the interval actually running, so a fallback poller
            // reports its own interval rather than the configured null.
            poll_interval_secs: snapshot.effective_poll_interval_secs.or(poll_interval_secs),
            watch_roots: snapshot.watch_roots,
            invalid_includes: snapshot.invalid_includes,
            roots_valid: snapshot.roots_valid,
        },
        // No scanner actor: evaluate the configured roots directly so the UI
        // still gets validation feedback while scanning is disabled.
        None => {
            let outcome = continuous_scan::compute_watch_roots(&config);
            ContinuousScanStatusResponse {
                enabled: config.continuous_filescan.enabled,
                active: false,
                paused_for_job: false,
                mode,
                watcher_fallback: false,
                poll_interval_secs,
                watch_roots: outcome
                    .watch_roots
                    .iter()
                    .map(|root| root.to_string_lossy().to_string())
                    .collect(),
                invalid_includes: outcome.invalid_includes,
                roots_valid: outcome.valid,
            }
        }
    };
    Ok(Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::Uri;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// nginx and Cloudflare make the tag of a compressed response weak; Apache
    /// adds a suffix.
    #[test]
    fn a_settings_save_works_through_a_compressing_proxy() {
        let tmp = tempfile::tempdir().unwrap();
        let store = SystemConfigStore::new(tmp.path().to_path_buf());
        let save = |config: &SystemConfig, tag: String| {
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_MATCH, tag.parse().unwrap());
            store.save_if_matching("default", config, &[], &config_if_match(&headers).unwrap())
        };
        for proxied in [
            |tag: &str| tag.to_owned(),
            |tag: &str| format!("W/{tag}"),
            |tag: &str| format!("{}-gzip\"", tag.strip_suffix('"').unwrap()),
        ] {
            let (mut config, tag) = store.load_with_etag("default").unwrap();
            config.scan_html = !config.scan_html;
            save(&config, proxied(&tag)).unwrap();
            config.scan_html = !config.scan_html;
            let stale = save(&config, proxied(&tag)).unwrap_err();
            assert_eq!(
                stale.into_response().status(),
                StatusCode::PRECONDITION_FAILED
            );
        }
    }

    #[test]
    fn config_if_match_parses_lists_and_weak_tags() {
        let mut headers = HeaderMap::new();
        assert!(matches!(
            config_if_match(&headers).unwrap(),
            ConfigIfMatch::Unconditional
        ));
        headers.insert(header::IF_MATCH, "*".parse().unwrap());
        assert!(matches!(
            config_if_match(&headers).unwrap(),
            ConfigIfMatch::Exists
        ));
        headers.insert(header::IF_MATCH, r#"W/"weak", "a,b""#.parse().unwrap());
        headers.append(header::IF_MATCH, r#""current""#.parse().unwrap());
        let ConfigIfMatch::Tags(tags) = config_if_match(&headers).unwrap() else {
            panic!("expected tags")
        };
        assert_eq!(tags, [b"weak".as_slice(), b"a,b", b"current"]);
        for invalid in [
            r#"*, "a""#,
            "unquoted",
            r#""open"#,
            r#""a" "b""#,
            r#""a b""#,
        ] {
            headers.insert(header::IF_MATCH, invalid.parse().unwrap());
            assert!(config_if_match(&headers).is_err(), "{invalid}");
        }
    }

    fn config_scheduling(inference_ids: &[&str]) -> SystemConfig {
        SystemConfig {
            cron_jobs: inference_ids
                .iter()
                .map(|id| crate::db::system_config::CronJob {
                    inference_id: id.to_string(),
                    batch_size: None,
                    threshold: None,
                })
                .collect(),
            ..SystemConfig::default()
        }
    }

    /// Only the cron-job models a save introduces need external-input
    /// validation; re-saving the same schedule (or an unrelated key) adds
    /// nothing, and removed models are not the upstream's business.
    #[test]
    fn only_newly_scheduled_cron_models_need_validation() {
        let before = config_scheduling(&["tags/a", "clip/b"]);

        let same = config_scheduling(&["clip/b", "tags/a"]);
        assert!(newly_scheduled_inference_ids(&before, &same).is_empty());

        let mut unrelated = before.clone();
        unrelated.detect_outros = !before.detect_outros;
        unrelated.included_folders.push("/somewhere".into());
        assert!(newly_scheduled_inference_ids(&before, &unrelated).is_empty());

        let removed = config_scheduling(&["tags/a"]);
        assert!(newly_scheduled_inference_ids(&before, &removed).is_empty());

        let added = config_scheduling(&["tags/a", "ocr/c", "clip/b", "ocr/c", "clip/d"]);
        assert_eq!(
            newly_scheduled_inference_ids(&before, &added),
            vec!["ocr/c".to_string(), "clip/d".to_string()]
        );

        // First save on a database whose config.toml does not exist yet:
        // the "before" is the default (empty) schedule, so every model is new.
        let fresh = SystemConfig::default();
        assert_eq!(
            newly_scheduled_inference_ids(&fresh, &removed),
            vec!["tags/a".to_string()]
        );
    }

    /// The unreachable-upstream regression: a save that schedules no new
    /// model must not even contact the inference server, while a save that
    /// does still surfaces a broken upstream.
    #[tokio::test]
    async fn no_new_models_means_no_inference_request() {
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&hits);
        let app = Router::new().route(
            "/api/inference/external-inputs",
            get(move || {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    StatusCode::INTERNAL_SERVER_ERROR
                }
            }),
        );
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let broken = crate::inferio_client::InferenceApiClient::new_with_metadata_cache(
            format!("http://{addr}"),
            false,
        )
        .unwrap();

        validate_external_inputs(&broken, &[]).await.unwrap();
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "an empty set must not hit the upstream"
        );

        let error = validate_external_inputs(&broken, &["tags/new".to_string()])
            .await
            .unwrap_err();
        // The client retries 5xx responses, so only the fact of contact
        // is asserted, not the exact count.
        assert!(hits.load(Ordering::SeqCst) >= 1);
        assert_eq!(
            error.into_response().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );

        // A server that is not listening at all (the "inference server is
        // down" deployment) behaves the same way: silent for an empty set,
        // an error once there is something to validate.
        let (_held, dead_addr) = crate::inferio_client::tests::closed_port();
        let dead_url = format!("http://{dead_addr}");
        let unreachable =
            crate::inferio_client::InferenceApiClient::new_with_metadata_cache(&dead_url, false)
                .unwrap();
        validate_external_inputs(&unreachable, &[]).await.unwrap();
        let error = validate_external_inputs(&unreachable, &["tags/new".to_string()])
            .await
            .unwrap_err();
        assert!(
            error.detail().starts_with(&format!(
                "Could not reach the inference server at {dead_url}: "
            )),
            "{}",
            error.detail()
        );
        assert_eq!(error.into_response().status(), StatusCode::BAD_GATEWAY);
    }

    /// The UI sends list params FastAPI-style
    /// (?inference_ids=a&inference_ids=b). Plain axum::extract::Query
    /// (serde_urlencoded) rejects repeated keys into a Vec with a 400, so
    /// these structs must go through axum-extra's Query.
    #[test]
    fn repeated_query_params_parse_into_vecs() {
        let uri: Uri = "/api/jobs/data/extraction\
            ?inference_ids=tags/wd-swinv2-tagger-v3\
            &inference_ids=clip/ViT-H-14-378-quickgelu_dfn5b\
            &batch_size=64"
            .parse()
            .unwrap();
        let Query(q) = Query::<InferenceQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(
            q.inference_ids,
            vec![
                "tags/wd-swinv2-tagger-v3",
                "clip/ViT-H-14-378-quickgelu_dfn5b"
            ]
        );
        assert_eq!(q.batch_size, Some(64));
        assert_eq!(q.threshold, None);

        let uri: Uri = "/x?log_ids=1&log_ids=2".parse().unwrap();
        let Query(q) = Query::<LogIdQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.log_ids, vec![1, 2]);

        let uri: Uri = "/x?queue_ids=3".parse().unwrap();
        let Query(q) = Query::<QueueCancelQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.queue_ids, vec![3]);

        // Optional: an old client's PUT carries only the DB names.
        let uri: Uri = "/api/jobs/config?index_db=a".parse().unwrap();
        let Query(q) = Query::<ConfigUpdateQuery>::try_from_uri(&uri).unwrap();
        assert!(q.remove_cron_jobs.is_empty());
        let uri: Uri = "/api/jobs/config?index_db=a&remove_cron_jobs=2&remove_cron_jobs=0"
            .parse()
            .unwrap();
        let Query(q) = Query::<ConfigUpdateQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.remove_cron_jobs, vec![2, 0]);
    }

    /// Every failures filter is optional, so a bare request must parse into
    /// all-None rather than 400 — that is the request the UI opens the card
    /// with.
    #[test]
    fn failures_query_filters_are_all_optional() {
        let uri: Uri = "/api/jobs/data/failures".parse().unwrap();
        let Query(q) = Query::<ExtractionFailuresQuery>::try_from_uri(&uri).unwrap();
        assert!(q.setter.is_none() && q.error_class.is_none() && q.stage.is_none());
        assert!(q.mime_prefix.is_none() && q.limit.is_none() && q.offset.is_none());

        let uri: Uri = "/api/jobs/data/failures?setter=clip/ViT-H-14&error_class=blocked\
            &stage=prepare&mime_prefix=image/&limit=25&offset=50"
            .parse()
            .unwrap();
        let Query(q) = Query::<ExtractionFailuresQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.setter.as_deref(), Some("clip/ViT-H-14"));
        assert_eq!(q.stage.as_deref(), Some("prepare"));
        assert_eq!(q.mime_prefix.as_deref(), Some("image/"));
        assert_eq!((q.limit, q.offset), (Some(25), Some(50)));
        assert_eq!(
            validate_error_class(q.error_class).unwrap().as_deref(),
            Some("blocked")
        );

        // The scan ledger has its own query type on purpose: it predates every
        // setter, so it must not document a `setter` filter it would ignore.
        let uri: Uri = "/api/jobs/scan/failures?stage=decode&mime_prefix=video/&limit=10"
            .parse()
            .unwrap();
        let Query(q) = Query::<ScanFailuresQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.stage.as_deref(), Some("decode"));
        assert_eq!(q.mime_prefix.as_deref(), Some("video/"));
        assert_eq!((q.limit, q.offset), (Some(10), None));
    }

    /// The failures endpoint end to end, on a database holding one of each:
    /// a recorded media verdict, an item a job could not process and has no
    /// verdict for, and the partial job behind it.
    #[tokio::test]
    async fn the_failures_endpoint_lists_items_verdicts_and_the_jobs_behind_them() {
        use crate::db::migrations::setup_test_databases;

        let mut dbs = setup_test_databases().await;
        sqlx::query(
            r#"
            INSERT INTO items (id, sha256, md5, type, time_added)
            VALUES (1, 'sha_one', 'md5_one', 'image/png', '2026-09-04T00:00:00')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query("INSERT INTO setters (id, name) VALUES (1, 'clip/model-a')")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO file_scans (id, start_time, path) \
             VALUES (1, '2026-09-04T00:00:00', '/media')",
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query(
            r#"
            INSERT INTO files (
                id, sha256, item_id, path, filename, last_modified, scan_id, available
            )
            VALUES (1, 'sha_one', 1, '/media/one.png', 'one.png', '2026-09-04T00:00:00', 1, 1)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query("INSERT INTO data_jobs (id, completed) VALUES (5, 1)")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO data_log (
                id, job_id, start_time, end_time, type, setter, batch_size,
                total_segments, errors, input_errors, total_remaining,
                completed, outcome, failure_reason
            )
            VALUES (1, 5, '2026-09-04T10:00:00', '2026-09-04T10:11:00', 'clip',
                    'clip/model-a', 0, 320, 4, 1, 3, 1, 'partial',
                    '3 of 100 attempted items could not be processed and are still owed')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        // A recorded verdict about the media...
        crate::db::extraction_errors::upsert_extraction_error(
            &mut dbs.index_conn,
            &crate::db::extraction_errors::ExtractionErrorRecord {
                item_sha256: "sha_one".to_string(),
                setter_name: "clip/model-a".to_string(),
                stage: crate::db::extraction_errors::STAGE_PREPARE.to_string(),
                kind: crate::api_error::ApiErrorKind::Input,
                error: "truncated png".to_string(),
                skip_after: 1,
                job_id: Some(5),
            },
        )
        .await
        .unwrap();
        // ...and work that simply did not happen.
        crate::db::job_failures::record_job_failures(
            &mut dbs.index_conn,
            5,
            &[crate::db::job_failures::JobItemFailureRecord {
                item_sha256: "sha_one".to_string(),
                setter_name: "clip/model-a".to_string(),
                stage: crate::db::extraction_errors::STAGE_INFERENCE.to_string(),
                error: "inferio worker clip/model-a failed fatally: early eof".to_string(),
                requeued: true,
                occurred_at: "2026-09-04T11:22:33".to_string(),
            }],
        )
        .await
        .unwrap();

        let crate::db::migrations::InMemoryDatabases {
            index_conn,
            storage_conn,
            user_data_conn,
        } = dbs;
        let _attached = (storage_conn, user_data_conn);
        let db = DbConnection::<ReadOnly>::for_tests(index_conn, "test", "test");

        let uri: Uri = "/api/jobs/data/failures".parse().unwrap();
        let query = Query::<ExtractionFailuresQuery>::try_from_uri(&uri).unwrap();
        let Json(response) = get_extraction_failures(query, db).await.expect("failures");

        assert_eq!(response.total, 1, "the retry ledger's verdict");
        assert_eq!(response.failures[0].error_class, "input");

        assert_eq!(response.job_failures_total, 1);
        let failure = &response.job_failures[0];
        assert_eq!(failure.job_id, 5);
        assert_eq!(failure.sha256, "sha_one");
        assert_eq!(failure.path.as_deref(), Some("/media/one.png"));
        assert_eq!(failure.setter_name, "clip/model-a");
        assert_eq!(failure.stage, "inference");
        assert!(failure.error.contains("failed fatally"));
        assert!(failure.requeued, "the spent re-queue is visible");
        assert_eq!(
            failure.occurred_at, "2026-09-04T11:22:33",
            "the endpoint serves when the item failed, not when the batch was written"
        );

        assert_eq!(response.failed_jobs_total, 1);
        let job = &response.failed_jobs[0];
        assert_eq!(job.outcome, "partial");
        assert_eq!(job.job_id, Some(5));
        assert_eq!(job.failed_items, 3, "errors minus recorded verdicts");
        assert_eq!(job.total_segments, 320);
        assert_ne!(
            job.end_time, job.start_time,
            "a job that did not complete carries a real end_time"
        );
        assert!(
            job.failure_reason
                .as_deref()
                .unwrap_or_default()
                .contains("still owed")
        );
    }

    /// Each job failure names its job's History ID itself, so the UI does not
    /// have to find the job in `failed_jobs`, which pages separately. Here the
    /// `data_jobs` and `data_log` ids all differ, the one-row page of
    /// `failed_jobs` holds a different job, and a job with no history row
    /// still lists its failure with a null History ID.
    #[tokio::test]
    async fn a_job_failure_carries_its_history_id_across_pages() {
        use crate::db::job_failures::{JobItemFailureRecord, record_job_failures};
        use crate::db::migrations::setup_test_databases;

        let mut dbs = setup_test_databases().await;
        for sql in [
            "INSERT INTO items (id, sha256, md5, type, time_added) VALUES \
             (1, 'sha_one', 'md5_one', 'image/png', '2026-09-01T00:00:00'), \
             (2, 'sha_two', 'md5_two', 'image/png', '2026-09-01T00:00:00')",
            "INSERT INTO setters (id, name) VALUES (1, 'clip/model-a')",
            "INSERT INTO data_jobs (id, completed) VALUES (5, 1), (9, 1), (12, 1)",
            // Job 12 has no history row (a pre-history DB, or a hand edit).
            "INSERT INTO data_log (id, job_id, start_time, end_time, type, setter, \
             batch_size, errors, completed, outcome) VALUES \
             (41, 5, '2026-09-01T00:00:00', '2026-09-01T01:00:00', 'clip', \
              'clip/model-a', 0, 1, 1, 'partial'), \
             (42, 9, '2026-09-02T00:00:00', '2026-09-02T01:00:00', 'clip', \
              'clip/model-a', 0, 1, 1, 'partial')",
        ] {
            sqlx::query(sql).execute(&mut dbs.index_conn).await.unwrap();
        }
        let failure = |sha: &str, at: &str| JobItemFailureRecord {
            item_sha256: sha.to_string(),
            setter_name: "clip/model-a".to_string(),
            stage: crate::db::extraction_errors::STAGE_INFERENCE.to_string(),
            error: "worker died".to_string(),
            requeued: false,
            occurred_at: at.to_string(),
        };
        // Newest failure first: job 5's, though job 9 is the newer job.
        for (job_id, sha, at) in [
            (5, "sha_one", "2026-09-03T00:00:00"),
            (9, "sha_two", "2026-09-02T00:30:00"),
            (12, "sha_one", "2026-08-01T00:00:00"),
        ] {
            let written = record_job_failures(&mut dbs.index_conn, job_id, &[failure(sha, at)])
                .await
                .unwrap();
            assert_eq!(written, 1);
        }

        // No history row: still listed, with no History ID.
        let all = crate::db::job_failures::list_job_failures(
            &mut dbs.index_conn,
            &crate::db::job_failures::JobFailureFilters::default(),
        )
        .await
        .unwrap();
        let ids: Vec<(i64, Option<i64>)> = all.iter().map(|row| (row.job_id, row.log_id)).collect();
        assert_eq!(ids, [(5, Some(41)), (9, Some(42)), (12, None)]);

        let crate::db::migrations::InMemoryDatabases {
            index_conn,
            storage_conn,
            user_data_conn,
        } = dbs;
        let _attached = (storage_conn, user_data_conn);
        let db = DbConnection::<ReadOnly>::for_tests(index_conn, "test", "test");

        let uri: Uri = "/api/jobs/data/failures?limit=1".parse().unwrap();
        let query = Query::<ExtractionFailuresQuery>::try_from_uri(&uri).unwrap();
        let Json(page) = get_extraction_failures(query, db).await.expect("failures");
        assert_eq!(page.job_failures.len(), 1);
        let row = &page.job_failures[0];
        assert_eq!((row.job_id, row.log_id), (5, Some(41)));
        let paged_jobs: Vec<i64> = page.failed_jobs.iter().map(|job| job.log_id).collect();
        assert_eq!(
            paged_jobs,
            [42],
            "the row's job is not on this failed_jobs page"
        );
    }

    /// A filter that can only describe a recorded verdict must not be
    /// answered with unfiltered job failures. The two job-side lists are
    /// omitted instead — documented on the schema, so an empty list is never
    /// read as "there are none".
    #[tokio::test]
    async fn a_verdict_only_filter_omits_the_job_side_lists() {
        use crate::db::migrations::setup_test_databases;

        let dbs = setup_test_databases().await;
        let crate::db::migrations::InMemoryDatabases {
            index_conn,
            storage_conn,
            user_data_conn,
        } = dbs;
        let _attached = (storage_conn, user_data_conn);
        let db = DbConnection::<ReadOnly>::for_tests(index_conn, "test", "test");

        let uri: Uri = "/api/jobs/data/failures?error_class=input".parse().unwrap();
        let query = Query::<ExtractionFailuresQuery>::try_from_uri(&uri).unwrap();
        let Json(response) = get_extraction_failures(query, db).await.expect("failures");
        assert_eq!(response.job_failures_total, 0);
        assert!(response.job_failures.is_empty());
        assert_eq!(response.failed_jobs_total, 0);
        assert!(response.failed_jobs.is_empty());
    }

    /// A mistyped class must not answer "no recorded failures" — on an audit
    /// surface that reads as "nothing is wrong".
    #[test]
    fn an_unknown_error_class_is_rejected_not_silently_empty() {
        assert!(validate_error_class(None).unwrap().is_none());
        for class in ERROR_CLASSES {
            assert_eq!(
                validate_error_class(Some(class.to_string()))
                    .unwrap()
                    .as_deref(),
                Some(class)
            );
        }
        // Case-sensitive: the persisted values are data, not display strings.
        let error = validate_error_class(Some("Input".to_string())).unwrap_err();
        assert!(
            error.detail().contains("Unknown error_class"),
            "unexpected detail: {}",
            error.detail()
        );
        assert!(validate_error_class(Some(String::new())).is_err());
    }

    /// What the caller actually receives for a mistyped class. There is no
    /// handler harness here — both failure handlers take a `DbConnection`
    /// extractor — so this pins the rejection at the only layer that decides
    /// it: status 400 and the flat `{"detail": ...}` body every other endpoint
    /// returns, which is what the UI's error path reads.
    #[tokio::test]
    async fn a_rejected_error_class_is_a_400_with_a_detail_body() {
        use axum::body::to_bytes;
        use axum::response::IntoResponse;

        let response = validate_error_class(Some("Input".to_string()))
            .unwrap_err()
            .into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let parsed: JsonValue = serde_json::from_slice(&body).unwrap();
        let detail = parsed
            .get("detail")
            .and_then(JsonValue::as_str)
            .expect("the body must be {\"detail\": ...}");
        assert!(
            detail.contains("Unknown error_class") && detail.contains("\"Input\""),
            "the message must name what was rejected: {detail}"
        );
        // The vocabulary is offered back, so the caller can fix the typo.
        for class in ERROR_CLASSES {
            assert!(detail.contains(class), "{class} missing from: {detail}");
        }
    }

    /// The quants card names what is wrong with config.toml: a file that
    /// cannot be read or parsed fails as on `GET /jobs/config`, and an
    /// invalid `[vector_quants]` section says what is invalid.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_quants_status_names_why_config_toml_cannot_be_used() {
        use sqlx::Connection as _;
        let _env = crate::test_utils::test_data_dir();
        let duplicate = "[vector_quants]\ndefault = \"a\"\n\n\
                         [[vector_quants.profiles]]\nname = \"a\"\nquantizer = \"int8\"\n\n\
                         [[vector_quants.profiles]]\nname = \"a\"\nquantizer = \"int8\"\n";
        // SAFETY: geteuid has no preconditions and cannot fail.
        let root = unsafe { libc::geteuid() } == 0;
        for (index_db, contents, mode, status, detail) in [
            (
                "quants-unparsable",
                "readonly = [\n",
                0o644,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to parse system configuration",
            ),
            (
                "quants-unreadable",
                "",
                0o000,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to read system configuration",
            ),
            (
                "quants-duplicate",
                duplicate,
                0o644,
                StatusCode::BAD_REQUEST,
                "The [vector_quants] section of this database's config.toml is invalid: \
                 Duplicate vector quant profile name: a. Fix it to manage quant profiles.",
            ),
        ] {
            if root && mode == 0o000 {
                continue;
            }
            let path = SystemConfigStore::from_env().config_path(index_db);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, contents).unwrap();
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let conn = sqlx::SqliteConnection::connect("sqlite::memory:")
                .await
                .unwrap();
            let conn = DbConnection::<ReadOnly>::for_tests(conn, index_db, "test");
            let query = Query(VectorQuantStatusQuery { counts: false });
            let error = get_vector_quants(conn, query).await.err().unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(error.detail(), detail, "{index_db}");
            assert_eq!(error.into_response().status(), status, "{index_db}");
        }
    }

    /// An item whose files have all gone away still owes an audit row — the
    /// row is exactly what explains why nothing was extracted — so `path` has
    /// to serialize as an explicit JSON null rather than being skipped. A
    /// missing key would make the generated client's `string | undefined`
    /// disagree with the `string | null` the schema promises.
    #[test]
    fn a_fileless_item_serializes_an_explicit_null_path() {
        let failure = ExtractionFailure {
            id: 1,
            sha256: "sha_one".to_string(),
            path: None,
            mime_type: "image/png".to_string(),
            setter_name: "test/clip".to_string(),
            stage: "prepare".to_string(),
            error_class: "input".to_string(),
            blocker: None,
            error: "decode failed".to_string(),
            skip_after: 1,
            attempts: 1,
            active: true,
            last_job_id: None,
            first_seen: "2026-01-01T00:00:00".to_string(),
            last_seen: "2026-01-01T00:00:00".to_string(),
        };
        let json: JsonValue = serde_json::to_value(&failure).unwrap();
        assert_eq!(json.get("path"), Some(&JsonValue::Null));
        assert_eq!(json.get("blocker"), Some(&JsonValue::Null));
        assert_eq!(json.get("last_job_id"), Some(&JsonValue::Null));
        assert_eq!(json["sha256"], JsonValue::from("sha_one"));
    }
}
