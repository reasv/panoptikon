use serde::Serialize;
use sqlx::Row;
use utoipa::ToSchema;

use crate::api_error::ApiError;
use crate::db::job_failures::JobOutcomeSchema;

type ApiResult<T> = std::result::Result<T, ApiError>;

pub(crate) async fn get_existing_setters(
    conn: &mut sqlx::SqliteConnection,
) -> ApiResult<Vec<(String, String)>> {
    let rows = sqlx::query(
        r#"
        SELECT DISTINCT item_data.data_type AS data_type, setters.name AS setter_name
        FROM item_data
        JOIN setters
            ON item_data.setter_id = setters.id
        -- Explicit: DISTINCT alone leaves the order to whatever plan SQLite
        -- picks, which has shifted with SQLite versions. Clients present this
        -- list to the user and index into it for defaults, so it must not
        -- reshuffle under them.
        ORDER BY data_type, setter_name
        "#,
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to read setters");
        ApiError::internal("Failed to get setters")
    })?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let data_type: String = row.try_get("data_type").map_err(|err| {
            tracing::error!(error = %err, "failed to read setter data type");
            ApiError::internal("Failed to get setters")
        })?;
        let setter_name: String = row.try_get("setter_name").map_err(|err| {
            tracing::error!(error = %err, "failed to read setter name");
            ApiError::internal("Failed to get setters")
        })?;
        results.push((data_type, setter_name));
    }

    Ok(results)
}

/// The search-usable embedding setters among `(data_type, setter)` pairs:
/// text-embedding and clip setters, excluding `tclip/` (text-CLIP setters
/// are not selectable in search). This is THE selection rule shared by the
/// cron `preload_embedding_models` loop and the prewarm eager set (design
/// §8: "the same selection logic as preload_embedding_models") — change it
/// in one place or the two features drift.
pub(crate) fn filter_search_embedding_setters(
    setters: impl IntoIterator<Item = (String, String)>,
) -> Vec<String> {
    setters
        .into_iter()
        .filter(|(data_type, setter)| {
            (data_type == "text-embedding" || data_type == "clip") && !setter.starts_with("tclip/")
        })
        .map(|(_, setter)| setter)
        .collect()
}

/// Search-usable embedding setters WITH DATA in this index DB (the
/// existing-setters query + [`filter_search_embedding_setters`]).
pub(crate) async fn get_search_embedding_setters(
    conn: &mut sqlx::SqliteConnection,
) -> ApiResult<Vec<String>> {
    Ok(filter_search_embedding_setters(
        get_existing_setters(conn).await?,
    ))
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct LogRecord {
    pub id: i64,
    pub start_time: String,
    pub end_time: String,
    pub items_in_db: i64,
    #[serde(rename = "type")]
    pub data_type: String,
    pub setter: String,
    pub threshold: Option<f64>,
    pub batch_size: i64,
    pub image_files: i64,
    pub video_files: i64,
    pub other_files: i64,
    pub total_segments: i64,
    pub errors: i64,
    /// How many of `errors` were verdicts about the media itself (the
    /// `input`/`blocked`/`resource` ledger classes) rather than systemic
    /// failures. The remainder is what decides whether a job where everything
    /// failed completes with a warning or hard-fails.
    pub input_errors: i64,
    pub total_remaining: i64,
    pub data_load_time: f64,
    pub inference_time: f64,
    /// Legacy "did not complete" flag, 0 or 1; also 1 when [`Self::outcome`] is
    /// `failed` or `cancelled`.
    pub failed: i64,
    pub completed: i64,
    pub status: Option<i64>,
    /// How the job ended: `completed`, `partial`, `failed`, `cancelled` or
    /// `running`; derived for rows from before the column, and for a DB not yet
    /// migrated to it ([`JobOutcomeSchema`]).
    pub outcome: String,
    /// Attempted items with no verdict (`errors` minus `input_errors`).
    pub failed_items: i64,
    /// Why the job ended as it did (`partial`, `failed`, `cancelled`). Always
    /// null on a DB not yet migrated to the column.
    pub failure_reason: Option<String>,
}

pub(crate) async fn get_all_data_logs(
    conn: &mut sqlx::SqliteConnection,
    page: i64,
    page_size: Option<i64>,
) -> ApiResult<Vec<LogRecord>> {
    let page = page.max(1);
    let offset = if let Some(page_size) = page_size {
        (page - 1) * page_size
    } else {
        0
    };
    let schema = JobOutcomeSchema::read(conn).await?;
    let outcome = schema.outcome_sql();
    let mut query = format!(
        r#"
        SELECT
            data_log.id,
            start_time,
            end_time,
            COALESCE(COUNT(DISTINCT item_data.id), 0) AS distinct_item_count,
            type,
            setter,
            threshold,
            batch_size,
            image_files,
            video_files,
            other_files,
            total_segments,
            errors,
            input_errors,
            total_remaining,
            data_load_time,
            inference_time,
            CASE
                WHEN {outcome} IN ('failed', 'cancelled') THEN 1
                WHEN data_log.completed = 1 THEN 0
                WHEN data_log.job_id IS NULL THEN 1
                ELSE 0
            END AS failed,
            data_log.completed,
            data_jobs.completed AS status,
            {outcome} AS outcome,
            MAX(data_log.errors - data_log.input_errors, 0) AS failed_items,
            {failure_reason} AS failure_reason
        FROM data_log
        LEFT JOIN item_data 
            ON item_data.job_id = data_log.job_id
            AND item_data.job_id IS NOT NULL
            AND item_data.is_placeholder = 0
        LEFT JOIN data_jobs
            ON data_log.job_id = data_jobs.id
        GROUP BY data_log.id
        ORDER BY start_time DESC
        "#,
        failure_reason = schema.failure_reason_sql(),
    );
    if page_size.is_some() {
        query.push_str(" LIMIT ? OFFSET ?");
    }

    let rows = if let Some(page_size) = page_size {
        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(page_size)
            .bind(offset)
            .fetch_all(&mut *conn)
            .await
    } else {
        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .fetch_all(&mut *conn)
            .await
    }
    .map_err(|err| {
        tracing::error!(error = %err, "failed to read data logs");
        ApiError::internal("Failed to get data logs")
    })?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        results.push(LogRecord {
            id: row.try_get("id").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log id");
                ApiError::internal("Failed to get data logs")
            })?,
            start_time: row.try_get("start_time").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log start time");
                ApiError::internal("Failed to get data logs")
            })?,
            end_time: row.try_get("end_time").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log end time");
                ApiError::internal("Failed to get data logs")
            })?,
            items_in_db: row.try_get("distinct_item_count").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log item count");
                ApiError::internal("Failed to get data logs")
            })?,
            data_type: row.try_get("type").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log type");
                ApiError::internal("Failed to get data logs")
            })?,
            setter: row.try_get("setter").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log setter");
                ApiError::internal("Failed to get data logs")
            })?,
            threshold: row.try_get("threshold").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log threshold");
                ApiError::internal("Failed to get data logs")
            })?,
            batch_size: row.try_get("batch_size").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log batch size");
                ApiError::internal("Failed to get data logs")
            })?,
            image_files: row.try_get("image_files").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log image files");
                ApiError::internal("Failed to get data logs")
            })?,
            video_files: row.try_get("video_files").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log video files");
                ApiError::internal("Failed to get data logs")
            })?,
            other_files: row.try_get("other_files").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log other files");
                ApiError::internal("Failed to get data logs")
            })?,
            total_segments: row.try_get("total_segments").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log segments");
                ApiError::internal("Failed to get data logs")
            })?,
            errors: row.try_get("errors").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log errors");
                ApiError::internal("Failed to get data logs")
            })?,
            input_errors: row.try_get("input_errors").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log input errors");
                ApiError::internal("Failed to get data logs")
            })?,
            total_remaining: row.try_get("total_remaining").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log remaining");
                ApiError::internal("Failed to get data logs")
            })?,
            data_load_time: row.try_get("data_load_time").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log load time");
                ApiError::internal("Failed to get data logs")
            })?,
            inference_time: row.try_get("inference_time").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log inference time");
                ApiError::internal("Failed to get data logs")
            })?,
            failed: row.try_get("failed").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log failed");
                ApiError::internal("Failed to get data logs")
            })?,
            completed: row.try_get("completed").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log completed");
                ApiError::internal("Failed to get data logs")
            })?,
            status: row.try_get("status").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log status");
                ApiError::internal("Failed to get data logs")
            })?,
            outcome: row.try_get("outcome").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log outcome");
                ApiError::internal("Failed to get data logs")
            })?,
            failed_items: row.try_get("failed_items").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log failed items");
                ApiError::internal("Failed to get data logs")
            })?,
            failure_reason: row.try_get("failure_reason").map_err(|err| {
                tracing::error!(error = %err, "failed to read data log failure reason");
                ApiError::internal("Failed to get data logs")
            })?,
        });
    }

    Ok(results)
}

/// Returns the number of rows actually deleted, so callers can skip
/// post-deletion maintenance when nothing was removed.
pub(crate) async fn delete_data_job_by_log_id(
    conn: &mut sqlx::SqliteConnection,
    data_log_id: i64,
) -> ApiResult<u64> {
    let job_id: Option<i64> = sqlx::query("SELECT job_id FROM data_log WHERE id = ?")
        .bind(data_log_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to read data log");
            ApiError::internal("Failed to delete data job")
        })?
        .and_then(|row| row.try_get("job_id").ok());

    let mut deleted = 0;
    if let Some(job_id) = job_id {
        deleted = sqlx::query("DELETE FROM data_jobs WHERE id = ?")
            .bind(job_id)
            .execute(&mut *conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to delete data job");
                ApiError::internal("Failed to delete data job")
            })?
            .rows_affected();
        // Not a foreign key (see the migration), so its audit rows go here.
        crate::db::job_failures::delete_job_failures(&mut *conn, job_id).await?;
    }

    Ok(deleted)
}

/// Served to the scan page, which polls it. `idx_item_data_placeholder_setter_type`
/// is what keeps it off the item_data heap: grouping on the bare `setter_id`
/// column (rather than on the joined `setters.id`) is what lets the index
/// supply both the count and its order — see the migration that adds it.
const SETTER_TOTALS_SQL: &str = r#"
        SELECT s.name as setter_name, t.total_count as total_count
        FROM (
            SELECT setter_id, COUNT(*) as total_count
            FROM item_data
            WHERE is_placeholder = 0
            GROUP BY setter_id
        ) t
        JOIN setters s ON s.id = t.setter_id
        "#;

pub(crate) async fn get_setters_total_data(
    conn: &mut sqlx::SqliteConnection,
) -> ApiResult<Vec<(String, i64)>> {
    let rows = sqlx::query(SETTER_TOTALS_SQL)
        .fetch_all(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to read setter totals");
            ApiError::internal("Failed to get setters")
        })?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let setter: String = row.try_get("setter_name").map_err(|err| {
            tracing::error!(error = %err, "failed to read setter name");
            ApiError::internal("Failed to get setters")
        })?;
        let total: i64 = row.try_get("total_count").map_err(|err| {
            tracing::error!(error = %err, "failed to read setter totals");
            ApiError::internal("Failed to get setters")
        })?;
        results.push((setter, total));
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::migrations::setup_test_databases;

    // Ensures distinct data_type/setter pairs are returned from the extraction log tables.
    #[tokio::test]
    async fn get_existing_setters_returns_distinct_pairs() {
        let mut dbs = setup_test_databases().await;
        sqlx::query(
            r#"
            INSERT INTO items (id, sha256, md5, type, time_added)
            VALUES
                (100, 'sha_100', 'md5_100', 'image/png', '2024-01-01T00:00:00'),
                (101, 'sha_101', 'md5_101', 'image/png', '2024-01-01T00:00:00')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query("INSERT INTO setters (id, name) VALUES (1, 'alpha'), (2, 'beta')")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO item_data (id, item_id, setter_id, data_type, idx, is_origin)
            VALUES
                (10, 100, 1, 'tags', 0, 1),
                (11, 100, 1, 'tags', 1, 1),
                (12, 101, 1, 'text', 0, 1),
                (13, 101, 2, 'text', 0, 1)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();

        let mut results = get_existing_setters(&mut dbs.index_conn).await.unwrap();
        results.sort();

        assert_eq!(
            results,
            vec![
                ("tags".to_string(), "alpha".to_string()),
                ("text".to_string(), "alpha".to_string()),
                ("text".to_string(), "beta".to_string())
            ]
        );
    }

    // The shared embedding-setter selection (cron preload + prewarm eager
    // set) against the real schema: only text-embedding and clip setters
    // with actual item_data rows are returned, tclip/-prefixed clip setters
    // are excluded, and non-embedding data types (tags) never appear — a
    // setter row without item_data has no data and is not selected.
    #[tokio::test]
    async fn search_embedding_setters_filter_against_real_schema() {
        let mut dbs = setup_test_databases().await;
        sqlx::query(
            r#"
            INSERT INTO items (id, sha256, md5, type, time_added)
            VALUES (1, 'sha_1', 'md5_1', 'image/png', '2024-01-01T00:00:00')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query(
            r#"
            INSERT INTO setters (id, name)
            VALUES
                (1, 'clip/model-a'),
                (2, 'tclip/model-b'),
                (3, 'embed/model-c'),
                (4, 'tags/model-d'),
                (5, 'clip/no-data')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query(
            r#"
            INSERT INTO item_data (id, item_id, setter_id, data_type, idx, is_origin)
            VALUES
                (10, 1, 1, 'clip', 0, 1),
                (11, 1, 2, 'clip', 0, 1),
                (12, 1, 3, 'text-embedding', 0, 1),
                (13, 1, 4, 'tags', 0, 1)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();

        let mut setters = get_search_embedding_setters(&mut dbs.index_conn)
            .await
            .unwrap();
        setters.sort();
        assert_eq!(
            setters,
            vec!["clip/model-a".to_string(), "embed/model-c".to_string()],
            "clip + text-embedding with data only; tclip/, tags, and data-less setters excluded"
        );
    }

    // Ensures data logs are loaded with counts and status fields.
    #[tokio::test]
    async fn get_all_data_logs_returns_entries() {
        let mut dbs = setup_test_databases().await;
        sqlx::query("INSERT INTO data_jobs (id, completed) VALUES (1, 1)")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO data_log
                (id, job_id, start_time, end_time, type, setter, threshold, batch_size,
                 image_files, video_files, other_files, total_segments, errors, input_errors,
                 total_remaining, data_load_time, inference_time, completed)
            VALUES
                (10, 1, '2024-01-01T00:00:00', '2024-01-01T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 2, 3, 4, 5, 4, 6, 1.5, 2.5, 1)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        let logs = get_all_data_logs(&mut dbs.index_conn, 1, None)
            .await
            .unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].id, 10);
        assert_eq!(logs[0].items_in_db, 0);
        assert_eq!(logs[0].failed, 0);
        assert_eq!(logs[0].completed, 1);
        assert_eq!(logs[0].status, Some(1));
        // The input split rides along with the error total: the job history
        // reads "errors: 5 (4 input)" off exactly these two.
        assert_eq!((logs[0].errors, logs[0].input_errors), (5, 4));
    }

    // A legacy row: completed, with a status and an end_time, and `outcome`
    // empty because the column did not exist yet.
    #[tokio::test]
    async fn get_all_data_logs_derives_outcome_for_pre_upgrade_rows() {
        let mut dbs = setup_test_databases().await;
        // Job 2 is the default mode's mark for a job the user cancelled: the
        // row stays, `completed` goes to -1.
        sqlx::query("INSERT INTO data_jobs (id, completed) VALUES (1, 1), (2, -1)")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO data_log
                (id, job_id, start_time, end_time, type, setter, threshold, batch_size,
                 image_files, video_files, other_files, total_segments, errors, input_errors,
                 total_remaining, data_load_time, inference_time, completed)
            VALUES
                (10, 1, '2024-01-01T00:00:00', '2024-01-01T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 0, 0, 1, 0, 0, 0, 1.5, 2.5, 1),
                (11, NULL, '2024-01-02T00:00:00', '2024-01-02T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 0, 0, 1, 0, 0, 0, 1.5, 2.5, 0),
                (12, 1, '2024-01-03T00:00:00', '2024-01-03T00:00:00', 'tags', 'alpha', 0.5, 32,
                 0, 0, 0, 0, 0, 0, 1, 0.0, 0.0, 0),
                (13, 2, '2024-01-04T00:00:00', '2024-01-04T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 0, 0, 1, 0, 0, 3, 1.5, 2.5, 0)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        let logs = get_all_data_logs(&mut dbs.index_conn, 1, None)
            .await
            .unwrap();
        let outcome = |id: i64| {
            logs.iter()
                .find(|log| log.id == id)
                .map(|log| (log.outcome.clone(), log.failed))
                .unwrap()
        };
        assert_eq!(outcome(10), ("completed".to_string(), 0));
        assert_eq!(outcome(11), ("failed".to_string(), 1));
        assert_eq!(outcome(12), ("running".to_string(), 0));
        assert_eq!(outcome(13), ("cancelled".to_string(), 1));
    }

    /// A read-only server skips the startup migrations, so until a writable
    /// start it serves an index DB from before the job-outcome migration,
    /// through the read-only connection every history read uses. History and
    /// the failures surface must still read it, without writing to it.
    #[tokio::test]
    async fn a_pre_upgrade_db_reads_through_a_read_only_connection() {
        use sqlx::Connection;
        use sqlx::sqlite::SqliteConnectOptions;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.db");
        crate::db::migrations::migrate_index_db_file(&path)
            .await
            .unwrap();
        let options = SqliteConnectOptions::new().filename(&path);
        let mut conn = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        crate::db::job_failures::revert_job_outcome_migration(&mut conn).await;
        for sql in [
            "INSERT INTO data_jobs (id, completed) VALUES (1, 1), (2, -1)",
            "INSERT INTO items (id, sha256, md5, type, time_added) \
             VALUES (1, 'sha_one', 'md5_one', 'image/png', '2024-01-01T00:00:00')",
            "INSERT INTO setters (id, name) VALUES (1, 'alpha')",
            "INSERT INTO item_data \
             (id, item_id, setter_id, data_type, idx, is_origin, is_placeholder, job_id) \
             VALUES (1, 1, 1, 'tags', 0, 1, 0, 1)",
            r#"INSERT INTO data_log
                (id, job_id, start_time, end_time, type, setter, threshold, batch_size,
                 image_files, video_files, other_files, total_segments, errors, input_errors,
                 total_remaining, data_load_time, inference_time, completed)
            VALUES
                (10, 1, '2024-01-01T00:00:00', '2024-01-01T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 0, 0, 1, 0, 0, 0, 1.5, 2.5, 1),
                (11, NULL, '2024-01-02T00:00:00', '2024-01-02T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 0, 0, 1, 4, 1, 0, 1.5, 2.5, 0),
                (12, 1, '2024-01-03T00:00:00', '2024-01-03T00:00:00', 'tags', 'alpha', 0.5, 32,
                 0, 0, 0, 0, 0, 0, 1, 0.0, 0.0, 0),
                (13, 2, '2024-01-04T00:00:00', '2024-01-04T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 0, 0, 1, 0, 0, 3, 1.5, 2.5, 0)"#,
        ] {
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();

        let before = std::fs::read(&path).unwrap();
        let options = SqliteConnectOptions::new().filename(&path).read_only(true);
        let mut ro = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();

        let mut logs = get_all_data_logs(&mut ro, 1, Some(3)).await.unwrap();
        logs.extend(get_all_data_logs(&mut ro, 2, Some(3)).await.unwrap());
        let read: Vec<(i64, &str, i64, i64, i64)> = logs
            .iter()
            .map(|log| {
                let outcome = log.outcome.as_str();
                (
                    log.id,
                    outcome,
                    log.failed,
                    log.failed_items,
                    log.items_in_db,
                )
            })
            .collect();
        assert_eq!(
            read,
            [
                (13, "cancelled", 1, 0, 0),
                (12, "running", 0, 0, 1),
                (11, "failed", 1, 3, 0),
                (10, "completed", 0, 0, 1),
            ]
        );
        assert!(logs.iter().all(|log| log.failure_reason.is_none()));
        assert_eq!(logs[0].status, Some(-1));

        use crate::db::job_failures::{self, JobFailureFilters};
        let filters = JobFailureFilters::default();
        assert_eq!(
            job_failures::count_job_failures(&mut ro, &filters)
                .await
                .unwrap(),
            0
        );
        assert!(
            job_failures::list_job_failures(&mut ro, &filters)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(job_failures::count_failed_jobs(&mut ro).await.unwrap(), 2);
        let jobs = job_failures::list_failed_jobs(&mut ro, None, 0)
            .await
            .unwrap();
        let ids: Vec<i64> = jobs.iter().map(|job| job.log_id).collect();
        assert_eq!(ids, [13, 11]);

        ro.close().await.unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "the read wrote nothing"
        );
    }

    // Ensures setter totals return counts per setter.
    #[tokio::test]
    async fn get_setters_total_data_returns_counts() {
        let mut dbs = setup_test_databases().await;
        sqlx::query("INSERT INTO setters (id, name) VALUES (1, 'alpha')")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO items (id, sha256, md5, type, time_added)
            VALUES
                (1, 'sha256-1', 'md5-1', 'image/jpeg', '2024-01-01T00:00:00'),
                (2, 'sha256-2', 'md5-2', 'image/jpeg', '2024-01-01T00:00:00')
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        sqlx::query(
            r#"
            INSERT INTO item_data (id, item_id, setter_id, data_type, idx, is_origin, is_placeholder)
            VALUES (10, 1, 1, 'tags', 0, 1, 0), (11, 2, 1, 'tags', 1, 1, 0)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();
        let totals = get_setters_total_data(&mut dbs.index_conn).await.unwrap();
        assert_eq!(totals, vec![("alpha".to_string(), 2)]);

        // The count is polled by the scan page, so it must never touch the
        // item_data heap: the index has to answer it outright. Column order
        // drifting out of sync with the query would not fail anything —
        // SQLite would just quietly go back to scanning every row.
        let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {SETTER_TOTALS_SQL}"
        )))
        .fetch_all(&mut dbs.index_conn)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get::<String, _>("detail"))
        .collect();
        assert!(
            plan.iter()
                .any(|step| step.contains("idx_item_data_placeholder_setter")),
            "setter totals must be answered from the covering index: {plan:?}"
        );
        assert!(
            !plan.iter().any(|step| step.contains("TEMP B-TREE")),
            "the index already yields setter order; grouping must not sort: {plan:?}"
        );
    }

    // Ensures data job deletion removes data_jobs row for a log.
    #[tokio::test]
    async fn delete_data_job_by_log_id_removes_job() {
        let mut dbs = setup_test_databases().await;
        sqlx::query("INSERT INTO data_jobs (id, completed) VALUES (5, 0)")
            .execute(&mut dbs.index_conn)
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO data_log
                (id, job_id, start_time, end_time, type, setter, threshold, batch_size,
                 image_files, video_files, other_files, total_segments, errors, total_remaining,
                 data_load_time, inference_time, completed)
            VALUES
                (20, 5, '2024-01-01T00:00:00', '2024-01-01T00:10:00', 'tags', 'alpha', 0.5, 32,
                 1, 2, 3, 4, 5, 6, 1.5, 2.5, 1)
            "#,
        )
        .execute(&mut dbs.index_conn)
        .await
        .unwrap();

        delete_data_job_by_log_id(&mut dbs.index_conn, 20)
            .await
            .unwrap();

        let remaining: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM data_jobs WHERE id = 5")
            .fetch_one(&mut dbs.index_conn)
            .await
            .unwrap();
        assert_eq!(remaining.0, 0);
    }
}
