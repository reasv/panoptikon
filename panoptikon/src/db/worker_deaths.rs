//! Items a job was processing when the inference worker died, and did not
//! finish (`worker_deaths`). The next job for the model runs them last. See
//! docs/failed-media-retry-design.md, "Files that crash the worker".

use std::collections::HashMap;

use crate::api_error::ApiError;

type ApiResult<T> = std::result::Result<T, ApiError>;

/// Counts one more job in which the worker died holding this item.
pub(crate) async fn note(
    conn: &mut sqlx::SqliteConnection,
    item_id: i64,
    setter_name: &str,
) -> ApiResult<()> {
    sqlx::query(
        "INSERT INTO worker_deaths (item_id, setter_id, deaths) \
         SELECT items.id, setters.id, 1 FROM items JOIN setters ON setters.name = ? \
         WHERE items.id = ? \
         ON CONFLICT(item_id, setter_id) DO UPDATE SET deaths = deaths + 1",
    )
    .bind(setter_name)
    .bind(item_id)
    .execute(&mut *conn)
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to record a worker death");
        ApiError::internal("Failed to record a worker death")
    })?;
    Ok(())
}

/// Forgets the deaths of items the worker has since survived.
pub(crate) async fn forget(
    conn: &mut sqlx::SqliteConnection,
    item_ids: &[i64],
    setter_name: &str,
) -> ApiResult<()> {
    for item_id in item_ids {
        sqlx::query(
            "DELETE FROM worker_deaths WHERE item_id = ? \
             AND setter_id = (SELECT id FROM setters WHERE name = ?)",
        )
        .bind(item_id)
        .bind(setter_name)
        .execute(&mut *conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to forget a worker death");
            ApiError::internal("Failed to forget a worker death")
        })?;
    }
    Ok(())
}

/// In how many jobs the worker died holding each item, by item id.
pub(crate) async fn for_setter(
    conn: &mut sqlx::SqliteConnection,
    setter_name: &str,
) -> ApiResult<HashMap<i64, i64>> {
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT item_id, deaths FROM worker_deaths \
         WHERE setter_id = (SELECT id FROM setters WHERE name = ?)",
    )
    .bind(setter_name)
    .fetch_all(&mut *conn)
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to read worker deaths");
        ApiError::internal("Failed to read worker deaths")
    })?;
    Ok(rows.into_iter().collect())
}
