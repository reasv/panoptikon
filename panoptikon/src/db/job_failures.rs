//! The per-job item-failure record and job outcomes (`data_job_failures`,
//! `data_log.outcome`, `data_log.failure_reason`). Unlike the retry ledger
//! ([`crate::db::extraction_errors`]), a row here records work that did not
//! happen and suppresses nothing. See docs/failed-media-retry-design.md,
//! "The other half: failures with no verdict".

use serde::Serialize;
use utoipa::ToSchema;

use crate::api_error::ApiError;
use crate::db::ledger::{audit_filter_sql, clamp_list_limit, read_audit_column, truncate_error};

type ApiResult<T> = std::result::Result<T, ApiError>;

/// `stage` for a failure while storing output.
pub(crate) const STAGE_OUTPUT: &str = "output";

/// The `outcome` of a job that did everything it selected.
pub(crate) const OUTCOME_COMPLETED: &str = "completed";
/// The `outcome` of a job that ran to the end with items left unexplained.
pub(crate) const OUTCOME_PARTIAL: &str = "partial";
/// The `outcome` of a job that stopped early.
pub(crate) const OUTCOME_FAILED: &str = "failed";
/// The `outcome` of a job that was cancelled, or whose process went away.
pub(crate) const OUTCOME_CANCELLED: &str = "cancelled";

/// The outcomes that put a job on the failures surface, `partial` included.
pub(crate) const UNSUCCESSFUL_OUTCOMES: [&str; 3] =
    [OUTCOME_PARTIAL, OUTCOME_FAILED, OUTCOME_CANCELLED];

/// The outcome of a row with none recorded, from `completed` alone.
/// Needs `data_jobs` left-joined on `data_log.job_id` (`completed = -1` marks a
/// cancelled job).
macro_rules! derived_outcome_sql {
    () => {
        "CASE
                WHEN data_log.completed = 1 THEN 'completed'
                WHEN data_jobs.completed = -1 THEN 'cancelled'
                WHEN data_log.job_id IS NULL THEN 'failed'
                ELSE 'running'
            END"
    };
}

/// The job's outcome: the recorded one, or derived for rows written before
/// the column existed.
const OUTCOME_SQL: &str = concat!(
    "CASE WHEN data_log.outcome <> '' THEN data_log.outcome ELSE ",
    derived_outcome_sql!(),
    " END"
);

/// Whether this index DB has `20260904120000_job_item_failures`. A read-only
/// server skips startup migrations, so until a writable start it serves DBs
/// without it: their history has no `outcome` or `failure_reason` column and
/// there is no item-failure table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JobOutcomeSchema {
    outcome_columns: bool,
    failures_table: bool,
}

impl JobOutcomeSchema {
    /// Reads the schema on every call: a process-wide answer would go stale
    /// when a writable start or another process migrates the file.
    pub(crate) async fn read(conn: &mut sqlx::SqliteConnection) -> ApiResult<Self> {
        let (outcome_columns, failures_table): (bool, bool) = sqlx::query_as(
            "SELECT \
             EXISTS (SELECT 1 FROM pragma_table_info('data_log') WHERE name = 'outcome'), \
             EXISTS (SELECT 1 FROM sqlite_master \
                     WHERE type = 'table' AND name = 'data_job_failures')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to read the job outcome schema");
            ApiError::internal("Failed to read the database schema")
        })?;
        Ok(Self {
            outcome_columns,
            failures_table,
        })
    }

    /// The outcome expression: [`OUTCOME_SQL`], or the derivation alone.
    pub(crate) fn outcome_sql(self) -> &'static str {
        if self.outcome_columns {
            OUTCOME_SQL
        } else {
            derived_outcome_sql!()
        }
    }

    /// The failure-reason expression; NULL before the column existed.
    pub(crate) fn failure_reason_sql(self) -> &'static str {
        if self.outcome_columns {
            "data_log.failure_reason"
        } else {
            "NULL"
        }
    }
}

/// One item a job could not process, as the job hands it to the writer.
#[derive(Debug, Clone)]
pub(crate) struct JobItemFailureRecord {
    pub item_sha256: String,
    pub setter_name: String,
    /// `prepare`, `inference` or [`STAGE_OUTPUT`].
    pub stage: String,
    pub error: String,
    /// Whether this item's inference was re-submitted once before failing.
    pub requeued: bool,
    /// When the item failed, stamped by the job (the writer runs at job end).
    pub occurred_at: String,
}

/// Resolves job, item and setter inside the statement, so recording a failure
/// costs one round trip and cannot write a row that points at nothing. The job
/// matters too: a cancelled job's records can arrive after the next job's
/// cleanup deleted its row, and nothing would prune them again.
const INSERT_SQL: &str = r#"
    INSERT INTO data_job_failures (
        job_id, item_id, setter_id, stage, error, requeued, occurred_at
    )
    SELECT data_jobs.id, items.id, setters.id, ?, ?, ?, ?
    FROM data_jobs
    JOIN items ON items.sha256 = ?
    JOIN setters ON setters.name = ?
    WHERE data_jobs.id = ?
    ON CONFLICT(job_id, item_id, setter_id) DO UPDATE SET
        stage = excluded.stage,
        error = excluded.error,
        requeued = excluded.requeued,
        occurred_at = excluded.occurred_at
"#;

/// The most rows the table keeps: ten jobs at their own cap.
const MAX_KEPT_ROWS: i64 = 100_000;

/// Records a job's unexplained item failures in one transaction and drops the
/// oldest jobs' rows above [`MAX_KEPT_ROWS`]. Returns the rows written; a
/// record whose job, item or setter is gone is skipped, no error.
pub(crate) async fn record_job_failures(
    conn: &mut sqlx::SqliteConnection,
    job_id: i64,
    records: &[JobItemFailureRecord],
) -> ApiResult<u64> {
    let mut written = 0u64;
    for record in records {
        let error = truncate_error(&record.error);
        let result = sqlx::query(INSERT_SQL)
            .bind(&record.stage)
            .bind(error.as_ref())
            .bind(i64::from(record.requeued))
            .bind(&record.occurred_at)
            .bind(&record.item_sha256)
            .bind(&record.setter_name)
            .bind(job_id)
            .execute(&mut *conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to record a job item failure");
                ApiError::internal("Failed to record job failures")
            })?;
        written += result.rows_affected();
    }
    if written < records.len() as u64 {
        tracing::warn!(
            job_id,
            recorded = written,
            expected = records.len(),
            "some job item failures had no job, item or setter row left to attach to"
        );
    }
    sqlx::query(
        "DELETE FROM data_job_failures WHERE job_id <= \
         (SELECT job_id FROM data_job_failures ORDER BY job_id DESC LIMIT 1 OFFSET ?)",
    )
    .bind(MAX_KEPT_ROWS)
    .execute(&mut *conn)
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to drop old job item failures");
        ApiError::internal("Failed to record job failures")
    })?;
    Ok(written)
}

/// Deletes one job's failure rows, with its `data_jobs` row.
pub(crate) async fn delete_job_failures(
    conn: &mut sqlx::SqliteConnection,
    job_id: i64,
) -> ApiResult<u64> {
    let result = sqlx::query("DELETE FROM data_job_failures WHERE job_id = ?")
        .bind(job_id)
        .execute(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to delete job failures");
            ApiError::internal("Failed to delete job failures")
        })?;
    Ok(result.rows_affected())
}

/// Drops the failure rows of jobs that no longer exist, from
/// [`crate::db::extraction_write::remove_incomplete_jobs`].
pub(crate) async fn prune_orphan_job_failures(conn: &mut sqlx::SqliteConnection) -> ApiResult<u64> {
    let result = sqlx::query(
        r#"
        DELETE FROM data_job_failures
        WHERE job_id NOT IN (SELECT id FROM data_jobs)
        "#,
    )
    .execute(&mut *conn)
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to prune orphan job failures");
        ApiError::internal("Failed to prune job failures")
    })?;
    Ok(result.rows_affected())
}

/// Audit filters for the per-job failure list.
#[derive(Debug, Clone, Default)]
pub(crate) struct JobFailureFilters {
    pub setter: Option<String>,
    pub stage: Option<String>,
    pub limit: Option<i64>,
    pub offset: i64,
}

/// One audit row: the failure joined with its item and a representative file.
#[derive(Debug, Clone)]
pub(crate) struct JobItemFailureRow {
    pub id: i64,
    pub job_id: i64,
    /// `data_log.id` of the job's history row (the History ID); `None` when no
    /// history row names the job. Differs from `job_id` in general.
    pub log_id: Option<i64>,
    pub item_sha256: String,
    /// A representative path of the item; `None` when every file is gone.
    pub path: Option<String>,
    pub mime_type: String,
    pub setter_name: String,
    pub stage: String,
    pub error: String,
    pub requeued: bool,
    pub occurred_at: String,
}

fn failure_filters(filters: &JobFailureFilters) -> (String, Vec<String>) {
    audit_filter_sql(
        &[
            ("setters.name", filters.setter.as_deref()),
            ("f.stage", filters.stage.as_deref()),
        ],
        // No mime filter: a row here is about the job, not a media class.
        "items.type",
        None,
    )
}

/// How many failures match these filters, ignoring the page window.
pub(crate) async fn count_job_failures(
    conn: &mut sqlx::SqliteConnection,
    filters: &JobFailureFilters,
) -> ApiResult<i64> {
    if !JobOutcomeSchema::read(conn).await?.failures_table {
        return Ok(0);
    }
    let (where_clause, binds) = failure_filters(filters);
    let sql = format!(
        "SELECT COUNT(*) FROM data_job_failures AS f \
         JOIN setters ON setters.id = f.setter_id {where_clause}"
    );
    let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()));
    for bind in &binds {
        query = query.bind(bind);
    }
    query.fetch_one(&mut *conn).await.map_err(|err| {
        tracing::error!(error = %err, "failed to count job item failures");
        ApiError::internal("Failed to read job failures")
    })
}

/// The list statement, paged in an inner subselect before the item, its
/// representative path and the history id are looked up: in a flat select that
/// happens once per skipped row. The history id is a subquery, not a join, so a
/// job with no (or, in a hand-edited DB, two) `data_log` rows still yields
/// exactly one row.
fn list_sql(where_clause: &str) -> String {
    format!(
        r#"
        SELECT
            paged.id AS id,
            paged.job_id AS job_id,
            (
                SELECT MIN(data_log.id) FROM data_log
                WHERE data_log.job_id = paged.job_id
            ) AS log_id,
            items.sha256 AS item_sha256,
            (
                SELECT files.path FROM files
                WHERE files.item_id = paged.item_id
                ORDER BY files.available DESC, files.path
                LIMIT 1
            ) AS path,
            items.type AS mime_type,
            paged.setter_name AS setter_name,
            paged.stage AS stage,
            paged.error AS error,
            paged.requeued AS requeued,
            paged.occurred_at AS occurred_at
        FROM (
            SELECT
                f.id AS id,
                f.job_id AS job_id,
                f.item_id AS item_id,
                setters.name AS setter_name,
                f.stage AS stage,
                f.error AS error,
                f.requeued AS requeued,
                f.occurred_at AS occurred_at
            FROM data_job_failures AS f
            JOIN setters ON setters.id = f.setter_id
            {where_clause}
            ORDER BY f.occurred_at DESC, f.id DESC
            LIMIT ? OFFSET ?
        ) AS paged
        JOIN items ON items.id = paged.item_id
        ORDER BY paged.occurred_at DESC, paged.id DESC
        "#
    )
}

/// Lists a job's unexplained item failures for the audit surface, newest first.
pub(crate) async fn list_job_failures(
    conn: &mut sqlx::SqliteConnection,
    filters: &JobFailureFilters,
) -> ApiResult<Vec<JobItemFailureRow>> {
    if !JobOutcomeSchema::read(conn).await?.failures_table {
        return Ok(Vec::new());
    }
    let (where_clause, binds) = failure_filters(filters);
    let sql = list_sql(&where_clause);
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
    for bind in &binds {
        query = query.bind(bind);
    }
    let rows = query
        .bind(clamp_list_limit(filters.limit))
        .bind(filters.offset.max(0))
        .fetch_all(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to list job item failures");
            ApiError::internal("Failed to read job failures")
        })?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let requeued: i64 = read_audit_column(&row, "requeued")?;
        results.push(JobItemFailureRow {
            id: read_audit_column(&row, "id")?,
            job_id: read_audit_column(&row, "job_id")?,
            log_id: read_audit_column(&row, "log_id")?,
            item_sha256: read_audit_column(&row, "item_sha256")?,
            path: read_audit_column(&row, "path")?,
            mime_type: read_audit_column(&row, "mime_type")?,
            setter_name: read_audit_column(&row, "setter_name")?,
            stage: read_audit_column(&row, "stage")?,
            error: read_audit_column(&row, "error")?,
            requeued: requeued != 0,
            occurred_at: read_audit_column(&row, "occurred_at")?,
        });
    }
    Ok(results)
}

/// A job that did not complete cleanly, as the failures surface serves it.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub(crate) struct FailedJobRecord {
    /// `data_log.id`, the id job history and job-data deletion use.
    pub log_id: i64,
    /// `data_jobs.id`, what a failure row carries. Null once that row is gone.
    pub job_id: Option<i64>,
    pub setter: String,
    #[serde(rename = "type")]
    pub data_type: String,
    /// `partial`, `failed` or `cancelled`.
    pub outcome: String,
    /// Why, when the job knew. Null for a job whose process went away.
    pub failure_reason: Option<String>,
    pub start_time: String,
    /// When the job stopped (one-second resolution; may equal `start_time`).
    pub end_time: String,
    /// Attempted items with no verdict; the `job_failures` list may be shorter.
    pub failed_items: i64,
    /// Every item failure the job counted, verdicts included.
    pub errors: i64,
    /// The subset of `errors` that is a recorded verdict about the media.
    pub input_errors: i64,
    pub total_segments: i64,
    /// Items still matching the job's work query when it stopped.
    pub total_remaining: i64,
}

/// The `FROM` and `WHERE` of the failures surface, on the derived outcome.
fn failed_jobs_from(schema: JobOutcomeSchema) -> String {
    format!(
        "FROM data_log
        LEFT JOIN data_jobs ON data_jobs.id = data_log.job_id
        WHERE {} IN (?, ?, ?)",
        schema.outcome_sql()
    )
}

/// How many unsuccessful jobs there are, ignoring the page window.
pub(crate) async fn count_failed_jobs(conn: &mut sqlx::SqliteConnection) -> ApiResult<i64> {
    let schema = JobOutcomeSchema::read(conn).await?;
    let sql = format!("SELECT COUNT(*) {}", failed_jobs_from(schema));
    let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()));
    for outcome in UNSUCCESSFUL_OUTCOMES {
        query = query.bind(outcome);
    }
    query.fetch_one(&mut *conn).await.map_err(|err| {
        tracing::error!(error = %err, "failed to count failed jobs");
        ApiError::internal("Failed to read job failures")
    })
}

/// Lists the unsuccessful jobs, newest first.
pub(crate) async fn list_failed_jobs(
    conn: &mut sqlx::SqliteConnection,
    limit: Option<i64>,
    offset: i64,
) -> ApiResult<Vec<FailedJobRecord>> {
    let schema = JobOutcomeSchema::read(conn).await?;
    let sql = format!(
        r#"
        SELECT
            data_log.id AS id,
            data_log.job_id AS job_id,
            setter,
            type,
            {outcome} AS outcome,
            {failure_reason} AS failure_reason,
            start_time,
            end_time,
            MAX(errors - input_errors, 0) AS failed_items,
            errors,
            input_errors,
            total_segments,
            total_remaining
        {from}
        ORDER BY start_time DESC, data_log.id DESC
        LIMIT ? OFFSET ?
        "#,
        outcome = schema.outcome_sql(),
        failure_reason = schema.failure_reason_sql(),
        from = failed_jobs_from(schema),
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
    for outcome in UNSUCCESSFUL_OUTCOMES {
        query = query.bind(outcome);
    }
    let rows = query
        .bind(clamp_list_limit(limit))
        .bind(offset.max(0))
        .fetch_all(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to list failed jobs");
            ApiError::internal("Failed to read job failures")
        })?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        results.push(FailedJobRecord {
            log_id: read_audit_column(&row, "id")?,
            job_id: read_audit_column(&row, "job_id")?,
            setter: read_audit_column(&row, "setter")?,
            data_type: read_audit_column(&row, "type")?,
            outcome: read_audit_column(&row, "outcome")?,
            failure_reason: read_audit_column(&row, "failure_reason")?,
            start_time: read_audit_column(&row, "start_time")?,
            end_time: read_audit_column(&row, "end_time")?,
            failed_items: read_audit_column(&row, "failed_items")?,
            errors: read_audit_column(&row, "errors")?,
            input_errors: read_audit_column(&row, "input_errors")?,
            total_segments: read_audit_column(&row, "total_segments")?,
            total_remaining: read_audit_column(&row, "total_remaining")?,
        });
    }
    Ok(results)
}

/// Undoes `20260904120000_job_item_failures` on a migrated test DB, leaving the
/// schema of the last release without it: what a read-only server serves until
/// a writable start migrates it.
#[cfg(test)]
pub(crate) async fn revert_job_outcome_migration(conn: &mut sqlx::SqliteConnection) {
    for sql in [
        "DROP TABLE data_job_failures",
        "ALTER TABLE data_log DROP COLUMN failure_reason",
        "ALTER TABLE data_log DROP COLUMN outcome",
        "DELETE FROM _sqlx_migrations WHERE version = 20260904120000",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::migrations::setup_test_databases;

    async fn seed(conn: &mut sqlx::SqliteConnection) {
        for sql in [
            "INSERT INTO items (id, sha256, md5, type, time_added) VALUES \
             (1, 'sha_one', 'md5_one', 'image/png', '2026-01-01T00:00:00'), \
             (2, 'sha_two', 'md5_two', 'video/mp4', '2026-01-01T00:00:00')",
            "INSERT INTO setters (id, name) VALUES (1, 'test/clip'), (2, 'test/tagger')",
            "INSERT INTO file_scans (id, start_time, path) \
             VALUES (1, '2026-01-01T00:00:00', '/media')",
            "INSERT INTO files (id, sha256, item_id, path, filename, last_modified, \
             scan_id, available) VALUES \
             (1, 'sha_one', 1, '/media/one.png', 'one.png', '2026-01-01T00:00:00', 1, 1)",
            "INSERT INTO data_jobs (id, completed) VALUES (7, 1), (8, 1)",
        ] {
            sqlx::query(sql).execute(&mut *conn).await.unwrap();
        }
    }

    /// When the job says the item failed — deliberately not "now", so the round
    /// trip proves the record's own stamp is what is stored.
    const FAILED_AT: &str = "2026-09-04T11:22:33";

    fn record(sha256: &str, stage: &str, requeued: bool) -> JobItemFailureRecord {
        JobItemFailureRecord {
            item_sha256: sha256.to_string(),
            setter_name: "test/clip".to_string(),
            stage: stage.to_string(),
            error: "inferio worker test/clip failed fatally: early eof".to_string(),
            requeued,
            occurred_at: FAILED_AT.to_string(),
        }
    }

    /// The write path, the audit read and the representative-path join, on one
    /// job. `sha_two` has no file row: the "every file has gone away" case.
    #[tokio::test]
    async fn recorded_failures_come_back_with_their_item_and_path() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;

        let written = record_job_failures(
            conn,
            7,
            &[
                record("sha_one", "inference", true),
                record("sha_two", STAGE_OUTPUT, false),
            ],
        )
        .await
        .unwrap();
        assert_eq!(written, 2);

        let filters = JobFailureFilters::default();
        assert_eq!(count_job_failures(conn, &filters).await.unwrap(), 2);
        let rows = list_job_failures(conn, &filters).await.unwrap();
        assert_eq!(rows.len(), 2);
        let one = rows
            .iter()
            .find(|row| row.item_sha256 == "sha_one")
            .expect("sha_one is listed");
        assert_eq!(one.job_id, 7);
        assert_eq!(one.path.as_deref(), Some("/media/one.png"));
        assert_eq!(one.mime_type, "image/png");
        assert_eq!(one.setter_name, "test/clip");
        assert_eq!(one.stage, "inference");
        assert!(one.requeued, "the re-queue must be visible in the audit");
        assert!(one.error.contains("failed fatally"));
        assert_eq!(
            one.occurred_at, FAILED_AT,
            "the stored time is the record's own, not the moment of the batched write"
        );

        let two = rows
            .iter()
            .find(|row| row.item_sha256 == "sha_two")
            .expect("sha_two is listed");
        assert_eq!(two.path, None, "an item with no files still lists");
        assert!(!two.requeued);

        let by_stage = JobFailureFilters {
            stage: Some("inference".to_string()),
            ..Default::default()
        };
        assert_eq!(count_job_failures(conn, &by_stage).await.unwrap(), 1);
        assert_eq!(list_job_failures(conn, &by_stage).await.unwrap().len(), 1);
        let by_setter = JobFailureFilters {
            setter: Some("test/tagger".to_string()),
            ..Default::default()
        };
        assert_eq!(count_job_failures(conn, &by_setter).await.unwrap(), 0);

        // A record whose item is gone writes nothing and is not an error.
        let missing = JobItemFailureRecord {
            item_sha256: "sha_gone".to_string(),
            ..record("sha_one", "inference", false)
        };
        assert_eq!(record_job_failures(conn, 7, &[missing]).await.unwrap(), 0);
    }

    /// A row here must never outlive the job history that explains it:
    /// deleting the job row prunes it.
    #[tokio::test]
    async fn failure_rows_are_pruned_with_their_job() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;

        record_job_failures(conn, 7, &[record("sha_one", "inference", false)])
            .await
            .unwrap();
        record_job_failures(conn, 8, &[record("sha_two", "prepare", false)])
            .await
            .unwrap();
        assert_eq!(prune_orphan_job_failures(conn).await.unwrap(), 0);

        sqlx::query("DELETE FROM data_jobs WHERE id = 8")
            .execute(&mut *conn)
            .await
            .unwrap();
        assert_eq!(prune_orphan_job_failures(conn).await.unwrap(), 1);
        let rows = list_job_failures(conn, &JobFailureFilters::default())
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].job_id, 7);
    }

    #[tokio::test]
    async fn the_oldest_jobs_rows_go_when_the_table_is_full() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;
        let newest = MAX_KEPT_ROWS / 2 + 1;
        // Two rows for each older job: exactly as many as are kept.
        for sql in [
            format!("INSERT INTO data_jobs (id, completed) VALUES ({newest}, 1)"),
            format!(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n \
                 WHERE i + 1 < {MAX_KEPT_ROWS}) \
                 INSERT INTO data_job_failures \
                 (job_id, item_id, setter_id, stage, error, occurred_at) \
                 SELECT i / 2 + 1, i % 2 + 1, 1, 'inference', '', '' FROM n"
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut *conn)
                .await
                .unwrap();
        }

        record_job_failures(conn, newest, &[record("sha_one", "inference", false)])
            .await
            .unwrap();
        let kept: (i64, i64, i64) =
            sqlx::query_as("SELECT COUNT(*), MIN(job_id), MAX(job_id) FROM data_job_failures")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        assert_eq!(
            kept,
            (MAX_KEPT_ROWS - 1, 2, newest),
            "job 1 went as a whole"
        );
    }

    /// Deleting a job's data from history deletes its failure rows in the
    /// same transaction, instead of leaving them listed until a later cleanup.
    #[tokio::test]
    async fn deleting_a_jobs_data_deletes_its_failure_rows() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;
        sqlx::query(
            "INSERT INTO data_log (id, job_id, start_time, end_time, type, setter, batch_size) \
             VALUES (70, 7, '2026-09-04T10:00:00', '2026-09-04T10:00:00', 'clip', 'test/clip', 0)",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        record_job_failures(conn, 7, &[record("sha_one", "inference", false)])
            .await
            .unwrap();
        record_job_failures(conn, 8, &[record("sha_two", "prepare", false)])
            .await
            .unwrap();

        let deleted = crate::db::extraction_log::delete_data_job_by_log_id(conn, 70)
            .await
            .unwrap();
        assert_eq!(deleted, 1);
        let rows = list_job_failures(conn, &JobFailureFilters::default())
            .await
            .unwrap();
        let jobs: Vec<i64> = rows.iter().map(|row| row.job_id).collect();
        assert_eq!(jobs, [8], "job 7's failure went with its data");
    }

    /// A cancelled job's records are written by a detached task, which can
    /// land after the next job's cleanup deleted the job row. They must not be
    /// written then: no later cleanup would remove them.
    #[tokio::test]
    async fn a_failure_for_a_job_that_is_gone_is_not_recorded() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;

        let written = record_job_failures(conn, 99, &[record("sha_one", "inference", false)])
            .await
            .unwrap();
        assert_eq!(written, 0);
        assert_eq!(
            count_job_failures(conn, &JobFailureFilters::default())
                .await
                .unwrap(),
            0
        );
    }

    /// The unsuccessful-job list and the fields it carries: a real `end_time`,
    /// the unexplained-failure count and the reason. A `completed` job must not
    /// appear at all.
    #[tokio::test]
    async fn the_failed_job_list_carries_the_counts_and_the_reason() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;
        sqlx::query(
            r#"
            INSERT INTO data_log (
                id, job_id, start_time, end_time, type, setter, batch_size,
                total_segments, errors, input_errors, total_remaining,
                completed, outcome, failure_reason
            )
            VALUES
                (1, 7, '2026-09-04T10:00:00', '2026-09-04T10:20:00', 'clip',
                 'test/clip', 0, 400, 12, 2, 12, 1, 'partial',
                 '10 of 400 attempted items could not be processed'),
                (2, 8, '2026-09-04T11:00:00', '2026-09-04T11:00:05', 'tags',
                 'test/tagger', 0, 0, 0, 0, 500, 0, 'failed',
                 'Inference is unavailable: test/tagger is in a load-failure cooldown'),
                (3, NULL, '2026-09-04T09:00:00', '2026-09-04T09:30:00', 'clip',
                 'test/clip', 0, 900, 0, 0, 0, 1, 'completed', NULL)
            "#,
        )
        .execute(&mut *conn)
        .await
        .unwrap();

        assert_eq!(count_failed_jobs(conn).await.unwrap(), 2);
        let jobs = list_failed_jobs(conn, None, 0).await.unwrap();
        assert_eq!(jobs.len(), 2);
        // Newest first.
        assert_eq!(jobs[0].log_id, 2);
        assert_eq!(jobs[0].outcome, OUTCOME_FAILED);
        let reason = jobs[0].failure_reason.as_deref().unwrap_or_default();
        assert!(reason.contains("load-failure cooldown"), "{reason}");
        assert_ne!(
            jobs[0].end_time, jobs[0].start_time,
            "a failed job must carry a real end_time"
        );

        let partial = &jobs[1];
        assert_eq!(partial.outcome, OUTCOME_PARTIAL);
        assert_eq!(partial.failed_items, 10, "errors minus recorded verdicts");
        assert_eq!(partial.errors, 12);
        assert_eq!(partial.input_errors, 2);
        assert_eq!(partial.total_segments, 400);
        assert_eq!(partial.job_id, Some(7));
    }

    /// A job cancelled by a build that had no `outcome` column: the log row is
    /// blank and the default mode's `-1` on the job row is the only record of
    /// the ending. History derives `cancelled` from it, so this surface has to
    /// list it — filtering the raw column alone never would.
    #[tokio::test]
    async fn a_legacy_cancelled_job_is_listed() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;
        sqlx::query("INSERT INTO data_jobs (id, completed) VALUES (9, -1)")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO data_log (
                id, job_id, start_time, end_time, type, setter, batch_size,
                total_segments, errors, input_errors, total_remaining,
                completed, outcome, failure_reason
            )
            VALUES
                (4, 9, '2026-09-04T12:00:00', '2026-09-04T12:05:00', 'clip',
                 'test/clip', 0, 40, 0, 0, 7, 0, '', NULL),
                (5, 7, '2026-09-04T13:00:00', '2026-09-04T13:05:00', 'clip',
                 'test/clip', 0, 40, 0, 0, 0, 0, '', NULL)
            "#,
        )
        .execute(&mut *conn)
        .await
        .unwrap();

        assert_eq!(count_failed_jobs(conn).await.unwrap(), 1);
        let jobs = list_failed_jobs(conn, None, 0).await.unwrap();
        assert_eq!(jobs.len(), 1, "log 5's job is still running");
        assert_eq!(jobs[0].log_id, 4);
        assert_eq!(jobs[0].job_id, Some(9));
        assert_eq!(jobs[0].outcome, OUTCOME_CANCELLED);
    }

    /// A DB without the outcome migration has no item failures to list, and
    /// its failed jobs are the ones derived from `completed` alone.
    #[tokio::test]
    async fn a_pre_upgrade_db_lists_derived_failed_jobs_and_no_item_failures() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        seed(conn).await;
        revert_job_outcome_migration(conn).await;
        sqlx::query("INSERT INTO data_jobs (id, completed) VALUES (9, -1)")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO data_log (
                id, job_id, start_time, end_time, type, setter, batch_size,
                total_segments, errors, input_errors, total_remaining, completed
            )
            VALUES
                (1, 7, '2026-09-04T10:00:00', '2026-09-04T10:20:00', 'clip',
                 'test/clip', 0, 400, 0, 0, 0, 1),
                (2, NULL, '2026-09-04T11:00:00', '2026-09-04T11:00:05', 'tags',
                 'test/tagger', 0, 10, 3, 1, 500, 0),
                (3, 9, '2026-09-04T12:00:00', '2026-09-04T12:05:00', 'clip',
                 'test/clip', 0, 40, 0, 0, 7, 0),
                (4, 8, '2026-09-04T13:00:00', '2026-09-04T13:05:00', 'clip',
                 'test/clip', 0, 40, 0, 0, 0, 0)
            "#,
        )
        .execute(&mut *conn)
        .await
        .unwrap();

        let filters = JobFailureFilters {
            setter: Some("test/clip".to_string()),
            ..JobFailureFilters::default()
        };
        for filters in [JobFailureFilters::default(), filters] {
            assert_eq!(count_job_failures(conn, &filters).await.unwrap(), 0);
            assert!(list_job_failures(conn, &filters).await.unwrap().is_empty());
        }

        // Log 1 completed and log 4's job is still running.
        assert_eq!(count_failed_jobs(conn).await.unwrap(), 2);
        let jobs = list_failed_jobs(conn, None, 0).await.unwrap();
        let listed: Vec<(i64, &str)> = jobs
            .iter()
            .map(|job| (job.log_id, job.outcome.as_str()))
            .collect();
        assert_eq!(listed, [(3, OUTCOME_CANCELLED), (2, OUTCOME_FAILED)]);
        assert!(jobs.iter().all(|job| job.failure_reason.is_none()));
        assert_eq!(jobs[1].failed_items, 2, "errors minus recorded verdicts");
        let second_page = list_failed_jobs(conn, Some(1), 1).await.unwrap();
        assert_eq!(second_page.len(), 1);
        assert_eq!(second_page[0].log_id, 2);
    }

    /// The fallback is for the missing migration only: a DB missing a column
    /// both schemas read still fails the request.
    #[tokio::test]
    async fn a_pre_upgrade_db_with_a_broken_data_log_is_still_an_error() {
        let mut dbs = setup_test_databases().await;
        let conn = &mut dbs.index_conn;
        revert_job_outcome_migration(conn).await;
        sqlx::query("ALTER TABLE data_log RENAME COLUMN total_remaining TO lost")
            .execute(&mut *conn)
            .await
            .unwrap();

        assert!(list_failed_jobs(conn, None, 0).await.is_err());
        assert!(
            crate::db::extraction_log::get_all_data_logs(conn, 1, None)
                .await
                .is_err()
        );
    }
}
