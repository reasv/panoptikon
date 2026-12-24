use axum::{
    extract::{FromRequestParts, Query},
    http::request::Parts,
};
use serde::Deserialize;
use sqlx::{
    Connection, SqliteConnection, SqlitePool,
    pool::PoolConnection,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    marker::PhantomData,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use url::Url;

use crate::api_error::ApiError;
use crate::db::sql_functions::ensure_sqlite_extensions;

pub struct ReadOnly;
/// Read-only mode that skips the user_data attach for endpoints that never
/// touch bookmarks or pinboards (e.g. file/thumbnail serving).
pub struct ReadOnlyNoUserData;
pub struct UserDataWrite;

pub(crate) trait DbMode {
    const WRITE_LOCK: bool;
    const USER_DATA_WL: bool;
    const ATTACH_USER_DATA: bool;
}

impl DbMode for ReadOnly {
    const WRITE_LOCK: bool = false;
    const USER_DATA_WL: bool = false;
    const ATTACH_USER_DATA: bool = true;
}

impl DbMode for ReadOnlyNoUserData {
    const WRITE_LOCK: bool = false;
    const USER_DATA_WL: bool = false;
    const ATTACH_USER_DATA: bool = false;
}

impl DbMode for UserDataWrite {
    const WRITE_LOCK: bool = false;
    const USER_DATA_WL: bool = true;
    const ATTACH_USER_DATA: bool = true;
}

/// A request-scoped database handle: read-only requests check a connection
/// out of a shared per-(index_db, user_data_db) pool, write requests open a
/// dedicated connection. Derefs to `SqliteConnection` so handlers can pass
/// `&mut db.conn` to query helpers either way.
pub enum DbConn {
    Pooled(PoolConnection<sqlx::Sqlite>),
    Direct(SqliteConnection),
}

impl Deref for DbConn {
    type Target = SqliteConnection;

    fn deref(&self) -> &SqliteConnection {
        match self {
            DbConn::Pooled(conn) => conn,
            DbConn::Direct(conn) => conn,
        }
    }
}

impl DerefMut for DbConn {
    fn deref_mut(&mut self) -> &mut SqliteConnection {
        match self {
            DbConn::Pooled(conn) => conn,
            DbConn::Direct(conn) => conn,
        }
    }
}

pub struct DbConnection<M: DbMode> {
    pub conn: DbConn,
    pub index_db: String,
    pub user_data_db: String,
    _mode: PhantomData<M>,
}

#[cfg(test)]
impl<M: DbMode> DbConnection<M> {
    /// Wraps an already-open connection in the request-scoped shape the
    /// extractor would have produced, so handler bodies can be called
    /// directly in tests. `_mode` is private, so this is the only way to
    /// build one outside this module — and without it every handler-level
    /// invariant (which of the two database names a handler reads, for one)
    /// would only ever be tested through stand-ins.
    pub(crate) fn for_tests(conn: SqliteConnection, index_db: &str, user_data_db: &str) -> Self {
        Self {
            conn: DbConn::Direct(conn),
            index_db: index_db.to_string(),
            user_data_db: user_data_db.to_string(),
            _mode: PhantomData,
        }
    }
}

impl<M: DbMode> Drop for DbConnection<M> {
    fn drop(&mut self) {
        // Unconditional bump on release of a user-data write connection:
        // over-invalidating the search cache (e.g. on a failed write) is
        // safe; only under-invalidation would be a bug. `USER_DATA_WL` is a
        // const, so this compiles out entirely for read connections.
        if M::USER_DATA_WL {
            crate::db::epochs::bump_user_data_epoch(&self.user_data_db);
        }
    }
}

pub(crate) async fn open_index_db_read(
    index_db: &str,
    user_data_db: &str,
) -> Result<SqliteConnection, ApiError> {
    let paths = db_paths(index_db, user_data_db)?;
    connect_db(&paths, false, false, true).await
}

pub(crate) async fn open_index_db_read_no_user_data(
    index_db: &str,
) -> Result<SqliteConnection, ApiError> {
    let paths = db_paths_index_only(index_db)?;
    connect_db(&paths, false, false, false).await
}

/// Read-only open by explicit file paths, for the query-plan harness
/// (`pql::explain_plan`): it runs against a real user database, which the
/// config-driven name resolvers cannot reach from a test process.
#[cfg(test)]
pub(crate) async fn open_index_db_read_at_path(
    index_db_file: PathBuf,
    storage_db_file: PathBuf,
) -> Result<SqliteConnection, ApiError> {
    let paths = DbPaths {
        index_db_file,
        storage_db_file,
        user_db_file: PathBuf::new(),
    };
    connect_db(&paths, false, false, false).await
}

/// A short-lived user-data write connection for background best-effort
/// writes, configured exactly like the request-scoped `UserDataWrite`
/// connections (same pragmas, same sqlx busy timeout) but WITHOUT
/// `DbConnection`'s drop-time epoch bump: the pinboard activity columns can
/// never affect a search result, so counting an open must not invalidate the
/// search cache.
pub(crate) async fn open_user_data_write(
    index_db: &str,
    user_data_db: &str,
) -> Result<SqliteConnection, ApiError> {
    let paths = db_paths(index_db, user_data_db)?;
    connect_db(&paths, false, true, true).await
}

pub(crate) async fn open_index_db_write_no_user_data(
    index_db: &str,
) -> Result<SqliteConnection, ApiError> {
    let paths = db_paths_index_only(index_db)?;
    connect_db(&paths, true, false, false).await
}

#[derive(Deserialize)]
struct DbQuery {
    index_db: Option<String>,
    user_data_db: Option<String>,
}

struct DbNames {
    index_db: String,
    user_data_db: String,
}

pub(crate) struct DbPaths {
    pub(crate) index_db_file: PathBuf,
    pub(crate) user_db_file: PathBuf,
    pub(crate) storage_db_file: PathBuf,
}

pub(crate) struct IndexStoragePaths {
    pub(crate) index_db_file: PathBuf,
    pub(crate) storage_db_file: PathBuf,
}

impl<S, M> FromRequestParts<S> for DbConnection<M>
where
    S: Send + Sync,
    M: DbMode,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let query = Query::<DbQuery>::try_from_uri(&parts.uri)
            .map_err(|_| ApiError::bad_request("Invalid query parameters"))?;

        // Read-only requests share pooled connections; only writes still open
        // (and tear down) a dedicated connection per request.
        if !M::WRITE_LOCK && !M::USER_DATA_WL {
            let names = resolve_db_names_unchecked(&query.0);
            let conn = acquire_read_conn(&query.0, &names, M::ATTACH_USER_DATA).await?;
            return Ok(Self {
                conn: DbConn::Pooled(conn),
                index_db: names.index_db,
                user_data_db: names.user_data_db,
                _mode: PhantomData,
            });
        }

        let names = resolve_db_names(query.0)?;
        let paths = db_paths(&names.index_db, &names.user_data_db)?;
        let conn = connect_db(&paths, M::WRITE_LOCK, M::USER_DATA_WL, M::ATTACH_USER_DATA).await?;

        Ok(Self {
            conn: DbConn::Direct(conn),
            index_db: names.index_db,
            user_data_db: names.user_data_db,
            _mode: PhantomData,
        })
    }
}

/// Max pooled read connections per (index_db, user_data_db) pair. Sized for a
/// browser's worth of concurrent image/search requests plus SSR; SQLite read
/// connections are cheap but each holds its own page cache.
const READ_POOL_MAX_CONNECTIONS: u32 = 16;
const READ_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Key: (index_db, user_data_db-or-empty, attach_user_data).
type ReadPoolKey = (String, String, bool);

fn read_pools() -> &'static Mutex<HashMap<ReadPoolKey, SqlitePool>> {
    static POOLS: OnceLock<Mutex<HashMap<ReadPoolKey, SqlitePool>>> = OnceLock::new();
    POOLS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Closes and forgets every pooled read connection that touches `db_name`
/// (as either the index or the user-data database). MUST be called before
/// deleting, renaming, or replacing a database file: idle pooled connections
/// hold open OS file handles for up to `READ_POOL_IDLE_TIMEOUT` (which block
/// deletion/renaming outright on Windows), and connections opened against a
/// since-replaced file would keep serving its old contents until then.
/// In-flight requests finish normally — `close()` waits for checked-out
/// connections to be returned; the next request transparently builds a fresh
/// pool against whatever file is at the path.
#[allow(dead_code)] // No in-process DB delete/rename/restore flow exists yet.
pub(crate) async fn invalidate_read_pools(db_name: &str) {
    let removed: Vec<SqlitePool> = {
        let mut pools = read_pools().lock().expect("read pool registry poisoned");
        let keys: Vec<ReadPoolKey> = pools
            .keys()
            .filter(|(index_db, user_data_db, _)| index_db == db_name || user_data_db == db_name)
            .cloned()
            .collect();
        keys.into_iter()
            .filter_map(|key| pools.remove(&key))
            .collect()
    };
    for pool in removed {
        pool.close().await;
    }
}

async fn acquire_read_conn(
    query: &DbQuery,
    names: &DbNames,
    attach_user_data: bool,
) -> Result<PoolConnection<sqlx::Sqlite>, ApiError> {
    let key = (
        names.index_db.clone(),
        if attach_user_data {
            names.user_data_db.clone()
        } else {
            String::new()
        },
        attach_user_data,
    );

    let existing = {
        let pools = read_pools().lock().expect("read pool registry poisoned");
        pools.get(&key).cloned()
    };
    let pool = match existing {
        Some(pool) => pool,
        None => {
            // First use of this DB pair: validate the client-supplied names
            // (defaults are trusted, as before) and prepare directories once
            // here instead of on every request.
            check_dbs(
                query.index_db.as_deref(),
                if attach_user_data {
                    query.user_data_db.as_deref()
                } else {
                    None
                },
            )?;
            let paths = db_paths(&names.index_db, &names.user_data_db)?;
            let pool = build_read_pool(&paths, attach_user_data).await?;
            let mut pools = read_pools().lock().expect("read pool registry poisoned");
            // A concurrent request may have raced us here; keep the first pool.
            pools.entry(key.clone()).or_insert(pool).clone()
        }
    };

    match pool.acquire().await {
        Ok(conn) => Ok(conn),
        Err(err) => {
            tracing::error!(error = %err, "failed to acquire read connection");
            // A pool whose connections are all busy times out the same way;
            // only a database that cannot be opened drops it.
            let paths = db_paths_unchecked(&names.index_db, &names.user_data_db);
            if build_read_pool(&paths, attach_user_data).await.is_err() {
                let mut pools = read_pools().lock().expect("read pool registry poisoned");
                pools.remove(&key);
            }
            Err(ApiError::internal("Failed to open database"))
        }
    }
}

async fn build_read_pool(paths: &DbPaths, attach_user_data: bool) -> Result<SqlitePool, ApiError> {
    refuse_skipped(paths, attach_user_data)?;
    ensure_sqlite_extensions()?;
    let options = SqliteConnectOptions::new()
        .filename(&paths.index_db_file)
        .read_only(true);
    let storage_path = paths.storage_db_file.to_string_lossy().to_string();
    let user_data_path = attach_user_data.then(|| user_data_attach_path(&paths.user_db_file, true));

    // The pool retries a failing connection setup until its acquire timeout
    // (30 s), so a database that cannot be opened is refused here, at once.
    let opened = async {
        let mut conn = SqliteConnection::connect_with(&options).await?;
        setup_read_conn(&mut conn, storage_path.clone(), user_data_path.clone()).await
    };
    if let Err(err) = opened.await {
        tracing::error!(error = %err, "failed to open read connection");
        log_open_problem(paths, attach_user_data, false, false);
        return Err(ApiError::internal("Failed to open database"));
    }
    log_open_success(paths, attach_user_data, false, false);
    let pool = SqlitePoolOptions::new()
        .max_connections(READ_POOL_MAX_CONNECTIONS)
        .min_connections(0)
        .idle_timeout(Some(READ_POOL_IDLE_TIMEOUT))
        .test_before_acquire(false)
        .after_connect(move |conn, _meta| {
            Box::pin(setup_read_conn(
                conn,
                storage_path.clone(),
                user_data_path.clone(),
            ))
        })
        .connect_lazy_with(options);
    Ok(pool)
}

/// Attaches `storage` (and user data, when given) to a pooled read
/// connection and sets its per-connection pragmas.
async fn setup_read_conn(
    conn: &mut SqliteConnection,
    storage_path: String,
    user_data_path: Option<String>,
) -> sqlx::Result<()> {
    sqlx::query("ATTACH DATABASE ? AS storage")
        .bind(storage_path)
        .execute(&mut *conn)
        .await?;
    if let Some(user_data_path) = user_data_path {
        sqlx::query("ATTACH DATABASE ? AS user_data")
            .bind(user_data_path)
            .execute(&mut *conn)
            .await?;
    }
    sqlx::query("PRAGMA foreign_keys = ON")
        .execute(&mut *conn)
        .await?;
    sqlx::query("PRAGMA case_sensitive_like = ON")
        .execute(&mut *conn)
        .await?;
    Ok(())
}

fn resolve_db_names(query: DbQuery) -> Result<DbNames, ApiError> {
    check_dbs(query.index_db.as_deref(), query.user_data_db.as_deref())?;
    Ok(resolve_db_names_unchecked(&query))
}

fn resolve_db_names_unchecked(query: &DbQuery) -> DbNames {
    let (default_index, default_user) = db_default_names();
    DbNames {
        index_db: query.index_db.clone().unwrap_or(default_index),
        user_data_db: query.user_data_db.clone().unwrap_or(default_user),
    }
}

fn db_default_names() -> (String, String) {
    let runtime = crate::config::runtime();
    (runtime.index_db.clone(), runtime.user_data_db.clone())
}

pub(crate) fn index_storage_paths_unchecked(index_db: &str) -> IndexStoragePaths {
    let data_dir = crate::config::runtime().data_folder.clone();
    let index_db_dir = data_dir.join("index");
    let index_dir = index_db_dir.join(index_db);
    IndexStoragePaths {
        index_db_file: index_dir.join("index.db"),
        storage_db_file: index_dir.join("storage.db"),
    }
}

fn db_paths_unchecked(index_db: &str, user_data_db: &str) -> DbPaths {
    let index_paths = index_storage_paths_unchecked(index_db);
    let user_data_db_dir = crate::config::runtime().data_folder.join("user_data");
    DbPaths {
        index_db_file: index_paths.index_db_file,
        storage_db_file: index_paths.storage_db_file,
        user_db_file: user_data_db_dir.join(format!("{user_data_db}.db")),
    }
}

fn index_storage_paths(index_db: &str) -> Result<IndexStoragePaths, ApiError> {
    let index_paths = index_storage_paths_unchecked(index_db);
    let index_db_dir = index_paths
        .index_db_file
        .parent()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));

    fs::create_dir_all(&index_db_dir).map_err(|err| {
        tracing::error!(error = %err, "failed to create index dir");
        ApiError::internal("Failed to prepare database directories")
    })?;

    Ok(index_paths)
}

fn db_paths_index_only(index_db: &str) -> Result<DbPaths, ApiError> {
    let index_paths = index_storage_paths(index_db)?;
    Ok(DbPaths {
        index_db_file: index_paths.index_db_file,
        storage_db_file: index_paths.storage_db_file,
        user_db_file: PathBuf::new(),
    })
}

fn db_paths(index_db: &str, user_data_db: &str) -> Result<DbPaths, ApiError> {
    index_storage_paths(index_db)?;
    let user_data_db_dir = crate::config::runtime().data_folder.join("user_data");
    fs::create_dir_all(&user_data_db_dir).map_err(|err| {
        tracing::error!(error = %err, "failed to create user data dir");
        ApiError::internal("Failed to prepare database directories")
    })?;
    Ok(db_paths_unchecked(index_db, user_data_db))
}

fn db_lists() -> Result<(Vec<String>, Vec<String>), ApiError> {
    let data_dir = crate::config::runtime().data_folder.clone();
    let index_dir = data_dir.join("index");
    let user_data_dir = data_dir.join("user_data");

    fs::create_dir_all(&index_dir).map_err(|err| {
        tracing::error!(error = %err, "failed to create index dir");
        ApiError::internal("Failed to read database list")
    })?;
    fs::create_dir_all(&user_data_dir).map_err(|err| {
        tracing::error!(error = %err, "failed to create user data dir");
        ApiError::internal("Failed to read database list")
    })?;

    let mut index_dbs = Vec::new();
    let entries = fs::read_dir(&index_dir).map_err(|err| {
        tracing::error!(error = %err, "failed to read index dir");
        ApiError::internal("Failed to read database list")
    })?;
    for entry in entries {
        let entry = entry.map_err(|err| {
            tracing::error!(error = %err, "failed to read index dir entry");
            ApiError::internal("Failed to read database list")
        })?;
        let path = entry.path();
        if path.is_dir()
            && path.join("index.db").exists()
            && let Some(name) = path.file_name().and_then(|name| name.to_str())
        {
            index_dbs.push(name.to_string());
        }
    }

    let mut user_data_dbs = Vec::new();
    let entries = fs::read_dir(&user_data_dir).map_err(|err| {
        tracing::error!(error = %err, "failed to read user data dir");
        ApiError::internal("Failed to read database list")
    })?;
    for entry in entries {
        let entry = entry.map_err(|err| {
            tracing::error!(error = %err, "failed to read user data dir entry");
            ApiError::internal("Failed to read database list")
        })?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("db")
            && let Some(stem) = path.file_stem().and_then(|name| name.to_str())
        {
            user_data_dbs.push(stem.to_string());
        }
    }

    Ok((index_dbs, user_data_dbs))
}

fn check_dbs(index_db: Option<&str>, user_data_db: Option<&str>) -> Result<(), ApiError> {
    if index_db.is_none() && user_data_db.is_none() {
        return Ok(());
    }

    let (index_dbs, user_data_dbs) = db_lists()?;
    if let Some(index_db) = index_db
        && !index_dbs.iter().any(|entry| entry == index_db)
    {
        return Err(ApiError::not_found(format!(
            "Index database {index_db} not found"
        )));
    }

    // Python reports this as "Index database ... not found" (copy-paste bug
    // in api/routers/utils.py); deliberately diverge — the wrong label sends
    // people hunting for a missing index DB when it is the user-data DB.
    if let Some(user_data_db) = user_data_db
        && !user_data_dbs.iter().any(|entry| entry == user_data_db)
    {
        return Err(ApiError::not_found(format!(
            "User data database {user_data_db} not found"
        )));
    }

    Ok(())
}

/// True when the `readonly` config key requests read-only mode. Python
/// parity (READONLY env var there): strips write locks and skips startup
/// migrations.
pub(crate) fn readonly_mode() -> bool {
    crate::config::runtime().readonly
}

/// Rejects runtime migration entry points (POST /api/db/create, the Desktop
/// setup new-database path) in readonly mode. Startup guards its own
/// migrations in `main`, but these handlers run the same DDL on demand;
/// without this check a readonly server would still create database files
/// and alter schemas on request.
pub(crate) fn ensure_migrations_allowed() -> Result<(), ApiError> {
    #[cfg(test)]
    let readonly = readonly_mode() || readonly_test_override::forced();
    #[cfg(not(test))]
    let readonly = readonly_mode();
    if readonly {
        return Err(ApiError::forbidden(
            "Server is in read-only mode; creating or migrating databases is disabled",
        ));
    }
    Ok(())
}

/// The process-global `RuntimeConfig` is a `OnceLock` shared by every unit
/// test, so `readonly = true` can never be installed per-test. This override
/// is consulted only by [`ensure_migrations_allowed`] (not by
/// [`readonly_mode`] itself) so a test holding it can never flip concurrent
/// tests' connections to read-only. Callers must hold the
/// `test_utils::test_data_dir` lock to serialize against other handler tests.
#[cfg(test)]
pub(crate) mod readonly_test_override {
    use std::sync::atomic::{AtomicBool, Ordering};

    static FORCED: AtomicBool = AtomicBool::new(false);

    pub(crate) fn forced() -> bool {
        FORCED.load(Ordering::SeqCst)
    }

    pub(crate) struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            FORCED.store(false, Ordering::SeqCst);
        }
    }

    /// Forces the readonly guard on for the returned guard's lifetime.
    pub(crate) fn force() -> Guard {
        FORCED.store(true, Ordering::SeqCst);
        Guard
    }
}

/// `journal_size_limit` for writable schemas (64 MiB). A checkpoint that
/// resets the WAL truncates the file back to this bound instead of leaving it
/// at its high-water mark; without a limit, tens-of-GB logs from long jobs
/// persist until every connection has closed. Roomy enough (~16x the default
/// 1000-page autocheckpoint threshold) that steady-state commits never churn
/// truncate/regrow cycles. See docs/sqlite-wal-growth.md.
const WAL_SIZE_LIMIT_BYTES: u64 = 64 * 1024 * 1024;

/// Lowers one schema's `synchronous` to NORMAL only when it is really in WAL;
/// under a rollback journal NORMAL can corrupt the file on power loss.
/// `schema` is `""` for main or `"storage."`. Returns whether NORMAL was set.
async fn lower_synchronous_under_wal(
    conn: &mut SqliteConnection,
    schema: &str,
    journal_mode: &str,
    file: &Path,
) -> Result<bool, ApiError> {
    if !journal_mode.eq_ignore_ascii_case("wal") {
        log_journal_mode_once(file, journal_mode);
        return Ok(false);
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "PRAGMA {schema}synchronous = NORMAL"
    )))
    .execute(conn)
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to set synchronous mode");
        ApiError::internal("Failed to open database")
    })?;
    Ok(true)
}

/// One INFO line per database file not in WAL (its commits pay a full fsync).
fn log_journal_mode_once(file: &Path, journal_mode: &str) {
    static LOGGED: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    let logged = LOGGED.get_or_init(|| Mutex::new(HashSet::new()));
    let mut logged = logged.lock().unwrap_or_else(|err| err.into_inner());
    if logged.insert(file.to_path_buf()) {
        tracing::info!(
            db = %file.display(),
            journal_mode,
            "database is not in WAL mode; keeping synchronous = FULL"
        );
    }
}

async fn connect_db(
    paths: &DbPaths,
    write_lock: bool,
    user_data_wl: bool,
    attach_user_data: bool,
) -> Result<SqliteConnection, ApiError> {
    let readonly_mode = readonly_mode();
    let write_lock = write_lock && !readonly_mode;
    let user_data_wl = user_data_wl && attach_user_data && !readonly_mode;
    // An index write that does not write user data does not attach it.
    let attach_user_data = attach_user_data && (!write_lock || user_data_wl);
    refuse_skipped(paths, attach_user_data)?;
    let conn = open_db(paths, write_lock, user_data_wl, attach_user_data).await;
    match conn {
        Ok(_) => log_open_success(paths, attach_user_data, write_lock, user_data_wl),
        Err(_) => log_open_problem(paths, attach_user_data, write_lock, user_data_wl),
    }
    conn
}

/// Fails for a database the server started without.
fn refuse_skipped(paths: &DbPaths, attach_user_data: bool) -> Result<(), ApiError> {
    for (file, _) in opened_files(paths, attach_user_data, false, false) {
        if crate::db::migrations::is_skipped(file) {
            let name = file.strip_prefix(&crate::config::runtime().data_folder);
            return Err(ApiError::internal(format!(
                "The database '{}' could not be upgraded when the server started. The server \
                 log says why; fix that and restart the server to use it",
                name.unwrap_or(file).display()
            )));
        }
    }
    Ok(())
}

/// The database files whose open problem was logged, each with whether it
/// was opened for writing, that have not been opened the same way since.
static OPEN_PROBLEMS: Mutex<BTreeSet<(PathBuf, bool)>> = Mutex::new(BTreeSet::new());

/// The files an open of `paths` opens, each with whether it is opened for
/// writing: the user-data file only when attached.
fn opened_files(
    paths: &DbPaths,
    attach_user_data: bool,
    write_index: bool,
    write_user_data: bool,
) -> impl Iterator<Item = (&PathBuf, bool)> {
    let user_db_file = attach_user_data.then_some((&paths.user_db_file, write_user_data));
    let files = [
        Some((&paths.index_db_file, write_index)),
        Some((&paths.storage_db_file, write_index)),
        user_db_file,
    ];
    files.into_iter().flatten()
}

/// Logs why a database in `paths` cannot be written: another user owns it or
/// its filesystem is read-only, looking at the files the open writes first.
/// Logged once per database file and kind of open (read or write) of that
/// file until an open of the same kind succeeds.
fn log_open_problem(
    paths: &DbPaths,
    attach_user_data: bool,
    write_index: bool,
    write_user_data: bool,
) {
    let files = || opened_files(paths, attach_user_data, write_index, write_user_data);
    let mut files = files()
        .filter(|(_, write)| *write)
        .chain(files().filter(|(_, write)| !*write));
    let Some((key, reason)) = files.find_map(|(file, write)| {
        let name = file.file_name()?.to_str()?;
        let reason = crate::ownership::database_problem(file.parent()?, name)?;
        Some(((file.clone(), write), reason))
    }) else {
        return;
    };
    let mut logged = OPEN_PROBLEMS.lock().unwrap_or_else(|err| err.into_inner());
    if logged.insert(key) {
        tracing::warn!(reason, "cannot open a database");
    }
}

/// Starts a write transaction. When SQLite refuses it because a file it
/// writes is read-only (for example a `-shm` another user left behind),
/// logs why each file the connection writes cannot be written, once per file
/// until a later transaction on that file starts. While any file is still
/// logged, every successful call, on any database, also reads the
/// connection's database list.
pub(crate) async fn begin_immediate(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    let result = sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await;
    match &result {
        Ok(_) if READ_ONLY_WRITE_COUNT.load(Ordering::Relaxed) > 0 => {
            let files = written_files(conn).await;
            let mut logged = READ_ONLY_WRITES
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            for file in files {
                logged.remove(&file);
            }
            READ_ONLY_WRITE_COUNT.store(logged.len(), Ordering::Relaxed);
        }
        Err(err) if is_read_only(err) => log_read_only_files(conn).await,
        _ => {}
    }
    result.map(drop)
}

fn is_read_only(err: &sqlx::Error) -> bool {
    let code = err.as_database_error().and_then(|err| err.code());
    code.and_then(|code| code.parse::<i32>().ok())
        .is_some_and(is_read_only_code)
}

/// SQLITE_READONLY is 8; extended codes keep it in the low byte.
fn is_read_only_code(code: i32) -> bool {
    code & 0xff == 8
}

/// Another connection held the lock for the whole busy timeout. SQLITE_BUSY
/// is 5; extended codes keep it in the low byte.
pub(crate) fn is_busy(err: &sqlx::Error) -> bool {
    let code = err.as_database_error().and_then(|err| err.code());
    code.and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| code & 0xff == 5)
}

/// The database files whose read-only write failure was logged.
static READ_ONLY_WRITES: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());
/// The size of [`READ_ONLY_WRITES`].
static READ_ONLY_WRITE_COUNT: AtomicUsize = AtomicUsize::new(0);

/// The files of the schemas `conn` opened writable.
async fn written_files(conn: &mut SqliteConnection) -> Vec<PathBuf> {
    let Ok(schemas) = sqlx::query_as::<_, (i64, String, String)>("PRAGMA database_list")
        .fetch_all(&mut *conn)
        .await
    else {
        return Vec::new();
    };
    let Ok(mut handle) = conn.lock_handle().await else {
        return Vec::new();
    };
    let db = handle.as_raw_handle().as_ptr();
    let mut files = Vec::new();
    for (_, schema, file) in schemas {
        let Ok(schema) = std::ffi::CString::new(schema) else {
            continue;
        };
        // SAFETY: `db` is the open connection, locked by `handle`, and
        // `schema` is NUL-terminated.
        if unsafe { libsqlite3_sys::sqlite3_db_readonly(db, schema.as_ptr()) } == 0 {
            files.push(PathBuf::from(file));
        }
    }
    files
}

async fn log_read_only_files(conn: &mut SqliteConnection) {
    for file in written_files(conn).await {
        let name = file.file_name().and_then(|name| name.to_str());
        let folder_and_name = file.parent().zip(name);
        let Some(reason) = folder_and_name
            .and_then(|(folder, name)| crate::ownership::database_problem(folder, name))
        else {
            continue;
        };
        let mut logged = READ_ONLY_WRITES
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if logged.insert(file.clone()) {
            READ_ONLY_WRITE_COUNT.store(logged.len(), Ordering::Relaxed);
            tracing::warn!(reason, db = %file.display(), "cannot write a database");
        }
    }
}

/// After an open of `paths` succeeds, a problem with each of its files in an
/// open of the same kind is logged again.
fn log_open_success(
    paths: &DbPaths,
    attach_user_data: bool,
    write_index: bool,
    write_user_data: bool,
) {
    let mut logged = OPEN_PROBLEMS.lock().unwrap_or_else(|err| err.into_inner());
    for (file, write) in opened_files(paths, attach_user_data, write_index, write_user_data) {
        logged.remove(&(file.clone(), write));
    }
}

async fn open_db(
    paths: &DbPaths,
    write_lock: bool,
    user_data_wl: bool,
    attach_user_data: bool,
) -> Result<SqliteConnection, ApiError> {
    ensure_sqlite_extensions()?;
    let open_readonly = !write_lock && !user_data_wl;

    let mut conn = if open_readonly {
        let options = SqliteConnectOptions::new()
            .filename(&paths.index_db_file)
            .read_only(true);
        let mut conn = SqliteConnection::connect_with(&options)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to open index database");
                ApiError::internal("Failed to open database")
            })?;

        sqlx::query("ATTACH DATABASE ? AS storage")
            .bind(paths.storage_db_file.to_string_lossy().to_string())
            .execute(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to attach storage database");
                ApiError::internal("Failed to open database")
            })?;
        conn
    } else if !write_lock {
        // A user_data-only writer (request-scoped `UserDataWrite` and the
        // background activity writer). `BEGIN IMMEDIATE` takes a write
        // transaction on every *writable* attached schema, so the index
        // (`main`) and `storage` are opened read-only here to confine the
        // immediate lock to user_data — otherwise every pinboard/bookmark
        // save contends with the index writer's own immediate transactions.
        // A read-only *connection* cannot attach user_data read-write
        // (`mode` may only be more restrictive than the open flags), so the
        // connection stays read-write and the read-only-ness comes from
        // `mode=ro` URI filenames on the two index schemas instead.
        let options = SqliteConnectOptions::new().filename(read_only_db_uri(&paths.index_db_file));
        let mut conn = SqliteConnection::connect_with(&options)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to open index database");
                ApiError::internal("Failed to open database")
            })?;

        sqlx::query("ATTACH DATABASE ? AS storage")
            .bind(read_only_db_uri(&paths.storage_db_file))
            .execute(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to attach storage database");
                ApiError::internal("Failed to open database")
            })?;
        conn
    } else {
        let options = SqliteConnectOptions::new()
            .filename(&paths.index_db_file)
            .create_if_missing(true);
        let mut conn = SqliteConnection::connect_with(&options)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to open index database");
                ApiError::internal("Failed to open database")
            })?;

        sqlx::query("ATTACH DATABASE ? AS storage")
            .bind(paths.storage_db_file.to_string_lossy().to_string())
            .execute(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to attach storage database");
                ApiError::internal("Failed to open database")
            })?;
        // WAL needs shared memory, so the mode SQLite settles on may differ
        // (some network shares stay on a journal).
        let index_mode: String = sqlx::query_scalar("PRAGMA journal_mode=WAL")
            .fetch_one(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to enable WAL mode");
                ApiError::internal("Failed to open database")
            })?;
        lower_synchronous_under_wal(&mut conn, "", &index_mode, &paths.index_db_file).await?;
        // `storage` takes WAL from its own migration; only read the mode here.
        let storage_mode: String = sqlx::query_scalar("PRAGMA storage.journal_mode")
            .fetch_one(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to read the storage journal mode");
                ApiError::internal("Failed to open database")
            })?;
        lower_synchronous_under_wal(&mut conn, "storage.", &storage_mode, &paths.storage_db_file)
            .await?;
        // Bound the WAL high-water mark: with a limit set, any checkpoint
        // that resets the log truncates the file back to the limit instead
        // of leaving it at peak size until every connection closes. The
        // pragma is per-connection and per-schema: autocheckpoints run on
        // the committing connection, which is opened through this path,
        // and each writable schema needs its own line.
        for pragma in [
            format!("PRAGMA journal_size_limit = {WAL_SIZE_LIMIT_BYTES}"),
            format!("PRAGMA storage.journal_size_limit = {WAL_SIZE_LIMIT_BYTES}"),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(pragma))
                .execute(&mut conn)
                .await
                .map_err(|err| {
                    tracing::error!(error = %err, "failed to set WAL size limit");
                    ApiError::internal("Failed to open database")
                })?;
        }
        conn
    };

    if attach_user_data {
        let user_data_path = user_data_attach_path(&paths.user_db_file, !user_data_wl);
        sqlx::query("ATTACH DATABASE ? AS user_data")
            .bind(user_data_path)
            .execute(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to attach user data database");
                ApiError::internal("Failed to open database")
            })?;
        if user_data_wl {
            sqlx::query("PRAGMA user_data.journal_mode=WAL")
                .execute(&mut conn)
                .await
                .map_err(|err| {
                    tracing::error!(error = %err, "failed to enable WAL for user data");
                    ApiError::internal("Failed to open database")
                })?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "PRAGMA user_data.journal_size_limit = {WAL_SIZE_LIMIT_BYTES}"
            )))
            .execute(&mut conn)
            .await
            .map_err(|err| {
                tracing::error!(error = %err, "failed to set WAL size limit for user data");
                ApiError::internal("Failed to open database")
            })?;
        }
    }

    // SQLite opens a file it cannot write read-only, without an error.
    {
        let mut handle = conn.lock_handle().await.map_err(|err| {
            tracing::error!(error = %err, "failed to lock the connection");
            ApiError::internal("Failed to open database")
        })?;
        let db = handle.as_raw_handle().as_ptr();
        let schemas = [
            (c"main", &paths.index_db_file, write_lock),
            (c"storage", &paths.storage_db_file, write_lock),
            (c"user_data", &paths.user_db_file, user_data_wl),
        ];
        for (schema, file, written) in schemas {
            // SAFETY: `db` is the open connection, locked by `handle`, and
            // `schema` is NUL-terminated.
            if written && unsafe { libsqlite3_sys::sqlite3_db_readonly(db, schema.as_ptr()) } == 1 {
                tracing::error!(db = %file.display(), "database opened read-only");
                return Err(ApiError::internal("Failed to open database"));
            }
        }
    }

    sqlx::query("PRAGMA foreign_keys = ON")
        .execute(&mut conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to enable foreign keys");
            ApiError::internal("Failed to open database")
        })?;
    sqlx::query("PRAGMA case_sensitive_like = ON")
        .execute(&mut conn)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to enable case-sensitive LIKE");
            ApiError::internal("Failed to open database")
        })?;

    Ok(conn)
}

fn user_data_attach_path(path: &Path, read_only: bool) -> String {
    if !read_only {
        return path.to_string_lossy().to_string();
    }
    read_only_db_uri(path)
}

/// `file:` URI that opens `path` read-only regardless of the connection's
/// open flags (sqlx always passes `SQLITE_OPEN_URI`). `mode=ro` may be more
/// restrictive than the connection flags but never less, which is exactly
/// what mixed-mode connections need: a read-write connection with individual
/// schemas held read-only.
fn read_only_db_uri(path: &Path) -> String {
    if let Ok(mut url) = Url::from_file_path(path) {
        url.set_query(Some("mode=ro"));
        return url.to_string();
    }
    let path = path.to_string_lossy().replace('\\', "/");
    format!("file:{path}?mode=ro")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A database that did not take WAL keeps `synchronous = FULL`: under a
    /// rollback journal NORMAL is what SQLite documents as able to corrupt the
    /// file on power loss, and the pragma's *result* is the only evidence of
    /// which mode the file is in.
    #[tokio::test]
    async fn a_database_off_wal_keeps_synchronous_full() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("index.db");
        let options = SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();

        let forced: String = sqlx::query_scalar("PRAGMA journal_mode=DELETE")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(forced, "delete");
        assert!(
            !lower_synchronous_under_wal(&mut conn, "", &forced, &file)
                .await
                .unwrap(),
            "a journalled database must not be lowered to NORMAL"
        );
        let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(sync, 2, "synchronous stays at FULL");

        let wal: String = sqlx::query_scalar("PRAGMA journal_mode=WAL")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(wal, "wal");
        assert!(
            lower_synchronous_under_wal(&mut conn, "", &wal, &file)
                .await
                .unwrap(),
            "under WAL the lowering is safe and happens"
        );
        let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(sync, 1, "synchronous is NORMAL");
    }

    /// A database that cannot be opened fails a request at once, and each
    /// file another user owns is logged once per kind of open of that file
    /// until an open of the same kind succeeds, naming the folder and its
    /// owner, the files an open writes before those it only reads. A cached
    /// read pool for it is dropped.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_database_that_cannot_be_opened_fails_at_once_and_names_the_owner() {
        use crate::ownership::tests::{foreign_folder, owned_by_another_user};
        use std::os::unix::fs::symlink;
        let env = crate::test_utils::test_data_dir();
        let folder = env.path().join("index/index_only");
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("index.db"), "").unwrap();
        let query = DbQuery {
            index_db: Some("index_only".to_owned()),
            user_data_db: None,
        };
        let names = resolve_db_names_unchecked(&query);
        let started = std::time::Instant::now();
        let result = acquire_read_conn(&query, &names, false).await;
        let elapsed = started.elapsed();
        fs::remove_dir_all(&folder).unwrap();
        assert!(result.is_err());
        assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");

        let Some((foreign, owner)) = foreign_folder(false) else {
            return;
        };
        let names = |index_db: &str| {
            resolve_db_names_unchecked(&DbQuery {
                index_db: Some(index_db.to_owned()),
                user_data_db: None,
            })
        };
        let [link, read_link, pool_link] = ["foreign_owned", "foreign_read", "foreign_pool"]
            .map(|name| env.path().join("index").join(name));
        for link in [&link, &read_link, &pool_link] {
            symlink(foreign, link).unwrap();
        }
        let (_guard, reasons) = crate::test_utils::warned_reasons();
        let no_names = DbQuery {
            index_db: None,
            user_data_db: None,
        };
        let read_names = names("foreign_read");
        let read = || acquire_read_conn(&no_names, &read_names, false);
        let open = || open_index_db_write_no_user_data("foreign_owned");
        let mut failed = vec![read().await.is_err(), open().await.is_err()];
        failed.push(open().await.is_err());
        let make_openable = |link: &Path, openable: bool| {
            if openable {
                fs::remove_file(link).unwrap();
                fs::create_dir(link).unwrap();
                for db in ["index.db", "storage.db"] {
                    fs::write(link.join(db), "").unwrap();
                }
            } else {
                fs::remove_dir_all(link).unwrap();
                symlink(foreign, link).unwrap();
            }
        };
        make_openable(&link, true);
        let pooled = acquire_read_conn(&no_names, &names("foreign_owned"), false).await;
        drop(pooled.unwrap());
        assert!(
            open_index_db_read_no_user_data("foreign_owned")
                .await
                .is_ok()
        );
        make_openable(&link, false);
        failed.push(open().await.is_err());
        assert_eq!(reasons.lock().unwrap().len(), 2);
        // A user-data write logs the index it reads under its own key.
        let user_write = || open_user_data_write("foreign_owned", "foreign_user");
        failed.push(user_write().await.is_err());
        make_openable(&link, true);
        assert!(open().await.is_ok());
        make_openable(&link, false);
        failed.push(open().await.is_err());
        assert_eq!(reasons.lock().unwrap().len(), 4);
        let user_db = env.path().join("user_data/foreign_user.db");
        make_openable(&link, true);
        fs::write(&user_db, "").unwrap();
        assert!(user_write().await.is_ok());
        make_openable(&link, false);
        failed.push(open().await.is_err());
        make_openable(&link, true);
        fs::remove_file(&user_db).unwrap();
        symlink(foreign, &user_db).unwrap();
        let user_read = || open_index_db_read("foreign_owned", "foreign_user");
        failed.extend([user_read().await.is_err(), user_write().await.is_err()]);
        let owned_key = ("foreign_owned".to_owned(), String::new(), false);
        read_pools().lock().unwrap().remove(&owned_key);
        let user_names = DbNames {
            index_db: "foreign_owned".to_owned(),
            user_data_db: "foreign_user".to_owned(),
        };
        assert!(
            acquire_read_conn(&no_names, &user_names, false)
                .await
                .is_ok()
        );
        failed.extend([user_read().await.is_err(), user_write().await.is_err()]);
        // A successful user-data write re-arms its file's write key.
        fs::remove_file(&user_db).unwrap();
        fs::write(&user_db, "").unwrap();
        assert!(user_write().await.is_ok());
        fs::remove_file(&user_db).unwrap();
        symlink(foreign, &user_db).unwrap();
        failed.push(user_write().await.is_err());
        make_openable(&link, false);
        // Both the index and the user-data file are foreign: the file the
        // open writes is named, and it is already logged.
        failed.push(user_write().await.is_err());
        failed.push(read().await.is_err());
        make_openable(&read_link, true);
        drop(read().await.unwrap());
        read_pools()
            .lock()
            .unwrap()
            .remove(&("foreign_read".to_owned(), String::new(), false));
        make_openable(&read_link, false);
        failed.push(read().await.is_err());

        let key = ("foreign_pool".to_owned(), String::new(), false);
        let pool = SqlitePoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy_with(SqliteConnectOptions::new().filename(pool_link.join("index.db")));
        read_pools().lock().unwrap().insert(key.clone(), pool);
        let pooled = acquire_read_conn(&no_names, &names("foreign_pool"), false).await;
        failed.push(pooled.is_err());
        let dropped = !read_pools().lock().unwrap().contains_key(&key);
        read_pools().lock().unwrap().remove(&owned_key);
        for link in [&link, &read_link, &pool_link, &user_db] {
            fs::remove_file(link).unwrap();
        }
        assert!(failed.iter().all(|failed| *failed) && dropped, "{failed:?}");
        let [read, write, user, pool] = [&read_link, &link, &user_db, &pool_link]
            .map(|link| Some(owned_by_another_user(link, owner, foreign)));
        let expected = [
            &read, &write, &write, &write, &user, &user, &user, &read, &pool,
        ]
        .map(Clone::clone);
        assert_eq!(*reasons.lock().unwrap(), expected);
    }

    /// A write open fails when SQLite can open a file it writes only read-only.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_write_open_of_a_read_only_file_fails() {
        use std::os::unix::fs::PermissionsExt as _;
        let _env = crate::test_utils::test_data_dir();
        let name = "read_only_files";
        let paths = db_paths(name, name).unwrap();
        let index = open_index_db_write_no_user_data(name).await.unwrap();
        index.close().await.unwrap();
        fs::write(&paths.user_db_file, "").unwrap();
        let user_data = open_user_data_write(name, name).await.unwrap();
        user_data.close().await.unwrap();
        let files = [
            (&paths.index_db_file, false),
            (&paths.storage_db_file, false),
            (&paths.user_db_file, true),
        ];
        for (file, user_data) in files {
            fs::set_permissions(file, fs::Permissions::from_mode(0o444)).unwrap();
            if fs::OpenOptions::new().write(true).open(file).is_ok() {
                return;
            }
            let opened = if user_data {
                open_user_data_write(name, name).await
            } else {
                open_index_db_write_no_user_data(name).await
            };
            fs::set_permissions(file, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(opened.is_err(), "{}", file.display());
        }
    }

    /// SQLITE_READONLY and each of its extended codes count as read-only.
    #[test]
    fn the_extended_read_only_codes_are_read_only() {
        let read_only = (0..7).map(|n| 8 | (n << 8));
        assert!(read_only.clone().all(is_read_only_code));
        assert!(![0, 5, 9, 8 << 8, 777].into_iter().any(is_read_only_code));
    }

    /// A write open succeeds beside a `-shm` another user left behind, but
    /// its writes fail. The first failure names that file and its owner, and
    /// not the index the connection only reads. After a write succeeds, a new
    /// failure is named again.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_write_refused_by_another_users_shm_names_the_owner() {
        use crate::ownership::tests::{DENIED_OWNER, owned_by_another_user};
        use std::os::unix::fs::PermissionsExt as _;
        let _env = crate::test_utils::test_data_dir();
        let name = "foreign_shm";
        let paths = db_paths(name, name).unwrap();
        let index = open_index_db_write_no_user_data(name).await.unwrap();
        index.close().await.unwrap();
        fs::write(&paths.user_db_file, "").unwrap();
        let user_data = open_user_data_write(name, name).await.unwrap();
        user_data.close().await.unwrap();
        let read_only = fs::Permissions::from_mode(0o444);
        fs::set_permissions(&paths.index_db_file, read_only.clone()).unwrap();
        let mut shm = paths.user_db_file.clone().into_os_string();
        shm.push("-shm");
        let shm = PathBuf::from(shm);
        let leave_shm = || {
            // Not empty: SQLite changes an empty `-shm` to the database's
            // mode, which it cannot do to another user's file.
            fs::write(&shm, [0; 32768]).unwrap();
            fs::set_permissions(&shm, read_only.clone()).unwrap();
        };
        leave_shm();
        if fs::OpenOptions::new().write(true).open(&shm).is_ok() {
            return;
        }
        let (_guard, reasons) = crate::test_utils::warned_reasons();
        DENIED_OWNER.set(Some(0));
        let mut conn = open_user_data_write(name, name).await.unwrap();
        let mut failed = vec![
            begin_immediate(&mut conn).await.is_err(),
            begin_immediate(&mut conn).await.is_err(),
        ];
        conn.close().await.unwrap();
        fs::remove_file(&shm).unwrap();
        let mut conn = open_user_data_write(name, name).await.unwrap();
        failed.push(begin_immediate(&mut conn).await.is_err());
        conn.close().await.unwrap();
        leave_shm();
        let mut conn = open_user_data_write(name, name).await.unwrap();
        failed.push(begin_immediate(&mut conn).await.is_err());
        DENIED_OWNER.set(None);
        conn.close().await.unwrap();
        fs::remove_file(&shm).unwrap();
        fs::set_permissions(&paths.index_db_file, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(failed, [true, true, false, true]);
        let folder = paths.user_db_file.parent().unwrap();
        let expected = Some(owned_by_another_user(&shm, 0, folder));
        assert_eq!(*reasons.lock().unwrap(), [expected.clone(), expected]);
    }

    /// A read pool whose connections are all busy times out and is kept.
    #[tokio::test]
    async fn a_read_pool_that_is_busy_is_kept() {
        let env = crate::test_utils::test_data_dir();
        let folder = env.path().join("index/busy_pool");
        fs::create_dir_all(&folder).unwrap();
        for db in ["index.db", "storage.db"] {
            fs::write(folder.join(db), "").unwrap();
        }
        let query = DbQuery {
            index_db: Some("busy_pool".to_owned()),
            user_data_db: None,
        };
        let names = resolve_db_names_unchecked(&query);
        let key = ("busy_pool".to_owned(), String::new(), false);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy_with(SqliteConnectOptions::new().filename(folder.join("index.db")));
        let held = pool.acquire().await.unwrap();
        read_pools().lock().unwrap().insert(key.clone(), pool);
        let busy = acquire_read_conn(&query, &names, false).await;
        let kept = read_pools().lock().unwrap().remove(&key).is_some();
        drop(held);
        fs::remove_dir_all(&folder).unwrap();
        assert!(busy.is_err() && kept);
    }

    /// Pins the `UserDataWrite` connection shape: index (`main`) and
    /// `storage` are attached read-only, so its `BEGIN IMMEDIATE` write lock
    /// is confined to user_data and never contends with the index writer's
    /// own immediate transactions (and vice versa). A regression back to
    /// read-write index schemas fails this test twice over: the readonly
    /// INSERT probes succeed, and the overlapping BEGIN IMMEDIATE pairs
    /// deadlock into sqlx's busy timeout.
    #[tokio::test]
    async fn user_data_write_conn_does_not_lock_index_or_storage() {
        let dir = tempfile::tempdir().unwrap();
        let paths = DbPaths {
            index_db_file: dir.path().join("index.db"),
            storage_db_file: dir.path().join("storage.db"),
            user_db_file: dir.path().join("user.db"),
        };

        // Seed index + storage through the index-writer path and user_data
        // via a direct open; the user-data write path creates nothing.
        {
            let mut writer = connect_db(&paths, true, false, false).await.unwrap();
            sqlx::query("CREATE TABLE t (v INTEGER)")
                .execute(&mut writer)
                .await
                .unwrap();
            sqlx::query("CREATE TABLE storage.s (v INTEGER)")
                .execute(&mut writer)
                .await
                .unwrap();
            writer.close().await.unwrap();
        }
        {
            let options = SqliteConnectOptions::new()
                .filename(&paths.user_db_file)
                .create_if_missing(true);
            let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
            sqlx::query("CREATE TABLE u (v INTEGER)")
                .execute(&mut conn)
                .await
                .unwrap();
            conn.close().await.unwrap();
        }

        let mut index_writer = connect_db(&paths, true, false, false).await.unwrap();
        let mut user_data_writer = connect_db(&paths, false, true, true).await.unwrap();

        // The index schemas must be read-only on the user-data connection —
        // this is what keeps BEGIN IMMEDIATE from write-locking them.
        assert!(
            sqlx::query("INSERT INTO t (v) VALUES (1)")
                .execute(&mut user_data_writer)
                .await
                .is_err(),
            "index (main) must be read-only on a UserDataWrite connection"
        );
        assert!(
            sqlx::query("INSERT INTO storage.s (v) VALUES (1)")
                .execute(&mut user_data_writer)
                .await
                .is_err(),
            "storage must be read-only on a UserDataWrite connection"
        );

        // User-data transaction first, index writer second: the index
        // writer's BEGIN IMMEDIATE and COMMIT proceed while the user-data
        // transaction is still open.
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut user_data_writer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO user_data.u (v) VALUES (1)")
            .execute(&mut user_data_writer)
            .await
            .unwrap();

        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut index_writer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO t (v) VALUES (2)")
            .execute(&mut index_writer)
            .await
            .unwrap();
        sqlx::query("COMMIT")
            .execute(&mut index_writer)
            .await
            .unwrap();

        sqlx::query("COMMIT")
            .execute(&mut user_data_writer)
            .await
            .unwrap();

        // And the reverse order: with the index write transaction open, the
        // user-data save begins, writes, and commits without waiting.
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut index_writer)
            .await
            .unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut user_data_writer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO user_data.u (v) VALUES (2)")
            .execute(&mut user_data_writer)
            .await
            .unwrap();
        sqlx::query("COMMIT")
            .execute(&mut user_data_writer)
            .await
            .unwrap();
        sqlx::query("COMMIT")
            .execute(&mut index_writer)
            .await
            .unwrap();
    }
}
