//! Says why stored state cannot be written: another user owns it (a root
//! left behind by a run as root, a container started under a different uid),
//! or its filesystem is read-only.

use crate::db::migrations::FailedDatabase;
use std::path::{Path, PathBuf};

/// Fails when another user owns one of the [`database_paths`] and the current
/// user cannot write it. Whether such a server starts depends on what SQLite
/// left behind; it cannot write either way. Also fails, naming each, on the
/// current user's own files there it cannot write (a `chmod 0444`): opening
/// one gives SQLite a read-only connection that creates its missing `-wal`
/// and `-shm` with the same mode, and the migration then fails on it after
/// the databases before it migrated. Check directory access before the
/// first migration too, including discovery and creation of WAL files.
pub(crate) fn check_databases(data_folder: &Path, index_db: &str) -> anyhow::Result<()> {
    let data_folder = absolute(data_folder);
    check(&data_folder, &database_paths(&data_folder, index_db))
}

/// [`check_databases`] for one database the server can start without.
pub(crate) fn check_database(data_folder: &Path, db: &Path) -> anyhow::Result<()> {
    check(&absolute(data_folder), &paths_with_folder(db))
}

fn check(data_folder: &Path, paths: &[PathBuf]) -> anyhow::Result<()> {
    match refusal(data_folder, paths, |path| {
        reason(data_folder, std::slice::from_ref(path), false)
    })
    .or_else(|| startup_permissions(data_folder, paths))
    {
        Some(refusal) => Err(anyhow::anyhow!(refusal)),
        None => Ok(()),
    }
}

/// Additional checks needed only before the writable startup sweep.
fn startup_permissions(data_folder: &Path, paths: &[PathBuf]) -> Option<String> {
    #[cfg(unix)]
    {
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        unix::folder_problem(data_folder, paths, uid, unix::access_with)
            .or_else(|| unix::own_read_only(paths, uid, unix::access))
    }
    #[cfg(not(unix))]
    {
        let _ = (data_folder, paths);
        None
    }
}

/// The first of `paths` with a `problem`, as a message. An index folder
/// holding a database, or one the current user cannot look into, or a
/// user-data database file, can instead be moved out of the folder the
/// server scans (`index/` or `user_data/`), so it can stay on the volume: the
/// folder with an administrator's help if necessary, the file with its
/// `-wal` and `-shm`. For a symlink, move only the link.
fn refusal(
    data_folder: &Path,
    paths: &[PathBuf],
    problem: impl Fn(&PathBuf) -> Option<String>,
) -> Option<String> {
    let (path, reason) = paths
        .iter()
        .find_map(|path| problem(path).map(|reason| (path, reason)))?;
    let (index, user_data) = (data_folder.join("index"), data_folder.join("user_data"));
    let extension = path.extension().and_then(|extension| extension.to_str());
    let link = path.is_symlink();
    let what = if path.parent() == Some(index.as_path())
        && ["index.db", "storage.db"]
            .iter()
            .any(|db| is_file_or_hidden(&path.join(db)))
    {
        if !link {
            "ask an administrator to move the folder"
        } else if problem(&index).is_none() {
            "move the link"
        } else {
            "ask an administrator to move the link"
        }
    } else if path.parent() == Some(user_data.as_path())
        && extension.is_some_and(|extension| extension.eq_ignore_ascii_case("db"))
    {
        if link {
            "move the link"
        } else {
            "move it with its -wal and -shm"
        }
    } else {
        return Some(reason);
    };
    let scanned = path.parent().unwrap_or(data_folder);
    Some(format!(
        "{reason}. To keep that database as it is, {what} out of '{}'",
        scanned.display()
    ))
}

/// [`explain`] for a failed migration, over the database it failed on.
pub(crate) fn explain_migration(err: anyhow::Error, data_folder: &Path) -> anyhow::Error {
    let paths = migration_paths(&err);
    explain(err, &absolute(data_folder), &paths)
}

/// [`paths_with_folder`] of the database a migration error names; empty when
/// the error names none.
fn migration_paths(err: &anyhow::Error) -> Vec<PathBuf> {
    match err.downcast_ref() {
        Some(FailedDatabase(db)) => paths_with_folder(db),
        None => Vec::new(),
    }
}

/// A database with what [`push_database`] lists and the folder it is kept in.
fn paths_with_folder(db: &Path) -> Vec<PathBuf> {
    let db = absolute(db);
    let mut paths: Vec<_> = db.parent().map(Path::to_path_buf).into_iter().collect();
    push_database(&mut paths, db);
    paths
}

/// Adds to `err` the first of `paths` the current user cannot write because
/// another user owns it or because its filesystem is read-only; `err`
/// unchanged without one. For a path in `tree`, identify the location to
/// check, including the target of a symlink at or below `tree`.
pub(crate) fn explain(err: anyhow::Error, tree: &Path, paths: &[PathBuf]) -> anyhow::Error {
    #[cfg(unix)]
    {
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        unix::explain(err, tree, paths, uid, unix::access)
    }
    #[cfg(not(unix))]
    {
        let _ = (tree, paths);
        err
    }
}

/// Why creating databases failed, if another user owns or a read-only
/// filesystem holds what it writes: the database a migration failed on, or
/// else the folder a missing `index/<index_db>` or `user_data/` is made in.
pub(crate) fn create_databases_problem(
    err: &anyhow::Error,
    data_folder: &Path,
    index_db: &str,
) -> Option<String> {
    let data_folder = absolute(data_folder);
    let paths = create_databases_paths(err, &data_folder, index_db);
    reason(&data_folder, &paths, true)
}

fn create_databases_paths(err: &anyhow::Error, data_folder: &Path, index_db: &str) -> Vec<PathBuf> {
    let paths = migration_paths(err);
    if !paths.is_empty() {
        return paths;
    }
    let index = data_folder.join("index").join(index_db);
    [index, data_folder.join("user_data")]
        .iter()
        .filter(|folder| !folder.is_dir())
        .filter_map(|folder| folder.ancestors().find(|folder| folder.is_dir()))
        .map(Path::to_path_buf)
        .collect()
}

/// [`explain`] for a failure to create or replace `path`: what
/// [`create_problem`] says.
pub(crate) fn explain_create(err: anyhow::Error, tree: &Path, path: &Path) -> anyhow::Error {
    match create_problem(tree, path) {
        Some(reason) => err.context(reason),
        None => err,
    }
}

/// Why `path` cannot be created or replaced, if it cannot: what [`explain`]
/// would add over `path` and the folder it is created in, its nearest
/// existing ancestor.
pub(crate) fn create_problem(tree: &Path, path: &Path) -> Option<String> {
    let paths = create_paths(&absolute(path))?;
    reason(&absolute(tree), &paths, true)
}

/// An atomic replacement creates a temporary file in the same folder and
/// renames it. It does not open the existing destination for writing.
pub(crate) fn replace_problem(tree: &Path, path: &Path) -> Option<String> {
    let path = absolute(path);
    let folder = path.ancestors().skip(1).find(|folder| folder.is_dir())?;
    reason(&absolute(tree), &[folder.to_path_buf()], true)
}

fn create_paths(path: &Path) -> Option<Vec<PathBuf>> {
    let folder = path.ancestors().skip(1).find(|folder| folder.is_dir())?;
    Some(vec![path.to_path_buf(), folder.to_path_buf()])
}

/// Why a database kept in a `folder` of its own cannot be written, if it
/// cannot: what [`explain`] would add, over the folder, the database and what
/// [`push_database`] lists (the folder's parent while the folder does not
/// exist).
pub(crate) fn database_problem(folder: &Path, file_name: &str) -> Option<String> {
    let (tree, paths) = database_problem_paths(folder, file_name)?;
    reason(tree, &paths, true)
}

/// The tree and the paths [`database_problem`] checks.
fn database_problem_paths<'a>(
    folder: &'a Path,
    file_name: &str,
) -> Option<(&'a Path, Vec<PathBuf>)> {
    let mut paths = Vec::new();
    let tree = if folder.is_dir() || is_hidden(folder) {
        paths.push(folder.to_path_buf());
        push_database(&mut paths, folder.join(file_name));
        folder
    } else {
        paths.extend(folder.parent().map(Path::to_path_buf));
        folder.parent()?
    };
    Some((tree, paths))
}

/// Everything the server writes in place for the databases it cannot start
/// without: the configured two and each index folder that is not a symlink.
/// Lists each database with its `-wal` and `-shm`, and the folders it creates
/// files in, not files it replaces by rename (`config.toml`) or anything else
/// kept there. A symlink whose target the current user cannot look up counts
/// as a database. Check the names inside another index folder only if search
/// access prevents a file lookup.
fn database_paths(data_folder: &Path, index_db: &str) -> Vec<PathBuf> {
    let index = data_folder.join("index");
    let user_data = data_folder.join("user_data");
    let default = index.join(index_db);
    let mut paths = Vec::new();
    // A missing folder is created in its parent.
    if !index.is_dir() || !user_data.is_dir() {
        paths.push(data_folder.to_path_buf());
    }
    if !default.is_dir() {
        paths.push(index.clone());
    }
    let databases = |folder: &Path| [folder.join("index.db"), folder.join("storage.db")];
    let holds_database = |folder: &Path| {
        let databases = databases(folder);
        if databases.iter().any(|db| db.is_file()) {
            return true;
        }
        // Without search access a directory can still be readable.
        // Only count a real directory if it lists a database name.
        // An unrelated inaccessible lost+found must not block startup.
        databases.iter().any(|db| is_hidden(db))
            && entries(folder).any(|file| databases.contains(&file))
    };
    let others = entries(&index)
        .filter(|folder| *folder != default && !folder.is_symlink() && holds_database(folder));
    for folder in std::iter::once(default.clone()).chain(others) {
        let databases = databases(&folder);
        paths.push(folder);
        databases
            .into_iter()
            .for_each(|db| push_database(&mut paths, db));
    }
    paths.push(user_data.clone());
    let configured = user_data.join(format!("{}.db", crate::config::runtime().user_data_db));
    if configured.is_file() || configured.is_symlink() && is_hidden(&configured) {
        push_database(&mut paths, configured);
    }
    paths
}

/// Whether looking up `path` is refused: a folder on the way to it, or to a
/// symlink's target, cannot be searched by the current user.
fn is_hidden(path: &Path) -> bool {
    path.metadata()
        .is_err_and(|err| err.kind() == std::io::ErrorKind::PermissionDenied)
}

/// A file, or a path the current user cannot look up ([`is_hidden`]).
fn is_file_or_hidden(path: &Path) -> bool {
    path.metadata().map_or_else(
        |err| err.kind() == std::io::ErrorKind::PermissionDenied,
        |meta| meta.is_file(),
    )
}

fn entries(folder: &Path) -> impl Iterator<Item = PathBuf> {
    let entries = std::fs::read_dir(folder).into_iter().flatten().flatten();
    entries.map(|entry| entry.path())
}

/// A database and the two files SQLite keeps beside it. SQLite opens a
/// symlink's target, so for a symlink they are beside the target, and the
/// target's folder, where SQLite creates them, is listed too.
fn push_database(paths: &mut Vec<PathBuf>, db: PathBuf) {
    paths.push(db.clone());
    let mut beside = db;
    if beside.is_symlink()
        && let Ok(target) = std::fs::canonicalize(&beside)
    {
        paths.extend(target.parent().map(Path::to_path_buf));
        beside = target;
    }
    for suffix in ["-wal", "-shm"] {
        let mut name = beside.clone().into_os_string();
        name.push(suffix);
        paths.push(name.into());
    }
}

fn absolute(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// The first of `paths` with a problem, as a message; a read-only filesystem
/// counts only with `read_only_too`. Always `None` on non-Unix.
fn reason(tree: &Path, paths: &[PathBuf], read_only_too: bool) -> Option<String> {
    #[cfg(unix)]
    {
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        #[cfg(test)]
        if tests::READ_ONLY.get() {
            return unix::reason(tree, paths, read_only_too, uid, |_| unix::Access::ReadOnly);
        }
        #[cfg(test)]
        if let Some(owner) = tests::DENIED_OWNER.get() {
            return unix::reason(tree, paths, read_only_too, uid, |path| {
                match unix::access(path) {
                    unix::Access::Denied { .. } => unix::Access::Denied { owner },
                    access => access,
                }
            });
        }
        unix::reason(tree, paths, read_only_too, uid, unix::access)
    }
    #[cfg(not(unix))]
    {
        let _ = (tree, paths, read_only_too);
        None
    }
}

#[cfg(unix)]
mod unix {
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::fs::MetadataExt as _;
    use std::path::{Path, PathBuf};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(super) enum Access {
        Writable,
        Denied {
            owner: u32,
        },
        /// The path leads through `folder`, which the user cannot search.
        Hidden {
            folder: PathBuf,
            owner: u32,
        },
        ReadOnly,
    }

    pub(super) fn reason(
        tree: &Path,
        paths: &[PathBuf],
        read_only_too: bool,
        uid: u32,
        access: impl Fn(&Path) -> Access,
    ) -> Option<String> {
        paths.iter().find_map(|path| match access(path) {
            Access::Denied { owner } if owner != uid => {
                let fact = format!(
                    "'{}' is owned by uid {owner} and is not writable by the current user \
                     (uid {uid})",
                    path.display()
                );
                let target = diagnostic_location(tree, path);
                // A server root or link can point at a shared or system
                // directory. Never suggest switching users or taking ownership.
                if !path.starts_with(tree) || tree.parent().is_none() || target.parent().is_none() {
                    return Some(fact);
                }
                Some(format!(
                    "{fact}. Check that '{}' is the intended location and review its permissions",
                    target.display()
                ))
            }
            Access::Hidden { folder, owner } if owner != uid => Some(format!(
                "'{}' leads into '{}', which is owned by uid {owner} and cannot be searched \
                 by the current user (uid {uid})",
                path.display(),
                folder.display()
            )),
            Access::ReadOnly if read_only_too => {
                Some(format!("'{}' is on a read-only filesystem", path.display()))
            }
            _ => None,
        })
    }

    /// The sweep must list both discovery directories. It needs write and
    /// search access where it creates a database, WAL or shared memory file.
    /// In particular, `index/` itself only needs write access if the default
    /// folder is missing. A read-only filesystem keeps its separate handling.
    pub(super) fn folder_problem(
        data_folder: &Path,
        paths: &[PathBuf],
        uid: u32,
        access: impl Fn(&Path, libc::c_int) -> Access,
    ) -> Option<String> {
        let discovery = [data_folder.join("index"), data_folder.join("user_data")];
        let scan = discovery.iter().map(|path| (path, libc::R_OK, "read"));
        let write = paths
            .iter()
            .filter(|path| {
                path.metadata().map_or_else(
                    |err| err.kind() == std::io::ErrorKind::PermissionDenied,
                    |meta| meta.is_dir(),
                )
            })
            .map(|path| (path, libc::W_OK, "write"));
        scan.chain(write).find_map(|(path, mode, action)| {
            match access(path, mode | libc::X_OK) {
                Access::Denied { owner } => Some(format!(
                    "the server (uid {uid}) needs {action} and search access to the database \
                     folder '{}' (owned by uid {owner}). Check the location and its permissions",
                    path.display()
                )),
                Access::Hidden { folder, owner } => Some(format!(
                    "the server (uid {uid}) cannot search '{}' (owned by uid {owner}) to reach '{}'",
                    folder.display(), path.display()
                )),
                Access::Writable | Access::ReadOnly => None,
            }
        })
    }

    /// The files among `paths`, not folders, that `uid` owns and cannot write.
    pub(super) fn own_read_only(
        paths: &[PathBuf],
        uid: u32,
        access: impl Fn(&Path) -> Access,
    ) -> Option<String> {
        let files: Vec<_> = paths
            .iter()
            .filter(|path| {
                !path.is_dir() && access(path.as_path()) == Access::Denied { owner: uid }
            })
            .map(|path| format!("'{}'", path.display()))
            .collect();
        let (verb, object) = match files.len() {
            0 => return None,
            1 => ("is", "it"),
            _ => ("are", "them"),
        };
        Some(format!(
            "{} {verb} not writable by the current user (uid {uid}), who owns {object}; make \
             {object} writable (chmod u+w) and start again",
            files.join(", ")
        ))
    }

    /// Identify the deepest link's target so a misplaced link can be
    /// corrected. Otherwise name the configured location.
    fn diagnostic_location(tree: &Path, path: &Path) -> PathBuf {
        let mut ancestors = path.ancestors().take_while(|path| path.starts_with(tree));
        match ancestors.find(|path| path.is_symlink()) {
            Some(link) => std::fs::canonicalize(link).unwrap_or_else(|_| link.to_path_buf()),
            None => tree.to_path_buf(),
        }
    }

    pub(super) fn explain(
        err: anyhow::Error,
        tree: &Path,
        paths: &[PathBuf],
        uid: u32,
        access: impl Fn(&Path) -> Access,
    ) -> anyhow::Error {
        match reason(tree, paths, true, uid, access) {
            Some(reason) => err.context(reason),
            None => err,
        }
    }

    /// The kernel's answer for a write by the effective user, symlinks
    /// followed. A missing path, like any other answer, counts as writable.
    pub(super) fn access(path: &Path) -> Access {
        access_with(path, libc::W_OK)
    }

    pub(super) fn access_with(path: &Path, mode: libc::c_int) -> Access {
        match faccess(path, mode) {
            None => Access::Writable,
            Some(libc::EROFS) => Access::ReadOnly,
            Some(libc::EACCES) => match path.metadata() {
                Ok(meta) => Access::Denied { owner: meta.uid() },
                Err(_) => match unsearchable_folder(path) {
                    Some((folder, owner)) => Access::Hidden { folder, owner },
                    None => Access::Writable,
                },
            },
            Some(_) => Access::Writable,
        }
    }

    /// `faccessat` for the effective user: `None` when granted, else the
    /// error number (`None` too for a path with a NUL byte).
    fn faccess(path: &Path, mode: libc::c_int) -> Option<i32> {
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        // SAFETY: `c_path` is a valid NUL-terminated string for the call.
        let granted =
            unsafe { libc::faccessat(libc::AT_FDCWD, c_path.as_ptr(), mode, libc::AT_EACCESS) };
        (granted != 0).then(|| std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
    }

    /// The first folder on the way to `path`, symlinks followed, that the
    /// effective user cannot search, with its owner.
    pub(super) fn unsearchable_folder(path: &Path) -> Option<(PathBuf, u32)> {
        let mut path = std::path::absolute(path).ok()?;
        // As many links as the kernel follows before giving up (ELOOP).
        for _ in 0..40 {
            let mut walked = PathBuf::new();
            let mut components = path.components();
            let mut next = None;
            while let Some(component) = components.next() {
                walked.push(component);
                let meta = walked.symlink_metadata().ok()?;
                if meta.is_symlink() {
                    let target = std::fs::read_link(&walked).ok()?;
                    let mut resolved = walked.parent().unwrap_or(Path::new("/")).join(target);
                    resolved.extend(components);
                    next = Some(resolved);
                    break;
                }
                if meta.is_dir() && faccess(&walked, libc::X_OK) == Some(libc::EACCES) {
                    return Some((walked, meta.uid()));
                }
            }
            path = next?;
        }
        None
    }
}

#[cfg(all(test, unix))]
pub(crate) mod tests {
    use super::unix::Access;
    use super::*;
    use std::os::unix::fs::MetadataExt as _;

    thread_local! {
        /// When set, every path reports a read-only filesystem.
        pub(crate) static READ_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        /// When set, every path the current user cannot write is reported as
        /// owned by this uid, as a file another user left behind would be.
        pub(crate) static DENIED_OWNER: std::cell::Cell<Option<u32>> =
            const { std::cell::Cell::new(None) };
    }

    /// A folder another user owns, with its owner, where creating a file
    /// really succeeds (`writable`) or really fails. `None` where the host
    /// has no such folder (tests run as root, a sandbox).
    pub(crate) fn foreign_folder(writable: bool) -> Option<(&'static Path, u32)> {
        let folder = Path::new(if writable { "/tmp" } else { "/usr" });
        let owner = folder.metadata().ok()?.uid();
        // SAFETY: geteuid has no preconditions and cannot fail.
        let foreign = owner != unsafe { libc::geteuid() }
            && (writable || super::unix::access(folder) == Access::Denied { owner });
        (foreign && tempfile::tempfile_in(folder).is_ok() == writable).then_some((folder, owner))
    }

    pub(crate) fn owned_by_another_user(path: &Path, owner: u32, tree: &Path) -> String {
        // SAFETY: geteuid has no preconditions and cannot fail.
        owned_by(path, owner, unsafe { libc::geteuid() }, tree)
    }

    /// [`not_writable`] for the current user, without a location hint.
    pub(crate) fn not_writable_by_current_user(path: &Path, owner: u32) -> String {
        // SAFETY: geteuid has no preconditions and cannot fail.
        not_writable(path, owner, unsafe { libc::geteuid() })
    }

    /// The message for `path`, owned by `owner` and not writable by `uid`.
    fn not_writable(path: &Path, owner: u32, uid: u32) -> String {
        format!(
            "'{}' is owned by uid {owner} and is not writable by the current user (uid {uid})",
            path.display()
        )
    }

    /// [`not_writable`], with `tree` as the location to check.
    fn owned_by(path: &Path, owner: u32, uid: u32, tree: &Path) -> String {
        format!(
            "{}. Check that '{}' is the intended location and review its permissions",
            not_writable(path, owner, uid),
            tree.display()
        )
    }

    /// `plain`, with the advice to `what` out of the folder holding
    /// `refused` when there is one.
    fn refusal_text(plain: String, what: Option<&str>, refused: &Path) -> String {
        match what {
            Some(what) => format!(
                "{plain}. To keep that database as it is, {what} out of '{}'",
                refused.parent().unwrap().display()
            ),
            None => plain,
        }
    }

    /// Two index databases, a user-data database, and what else can sit
    /// beside them.
    fn data_folder() -> tempfile::TempDir {
        let data = tempfile::tempdir().unwrap();
        for file in [
            "index/default/index.db",
            "index/default/index.db-wal",
            "index/default/storage.db",
            "index/default/config.toml",
            "index/default/index.db.bak",
            "index/second/storage.db",
            "index/second/config.toml",
            "index/lost+found/file",
            "index/notes.txt",
            "user_data/default.db",
            "user_data/other.DB",
            "user_data/notes.txt",
            "user_data/archive.db/notes.txt",
        ] {
            let file = data.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, b"").unwrap();
        }
        data
    }

    /// The startup check's message for uid 1000 when root owns exactly the
    /// `owned` paths and they are not writable.
    fn refusal_for(data: &Path, owned: &[&Path]) -> Option<String> {
        let access = |path: &Path| {
            if owned.contains(&path) {
                Access::Denied { owner: 0 }
            } else {
                Access::Writable
            }
        };
        let paths = database_paths(data, "default");
        refusal(data, &paths, |path| {
            unix::reason(data, std::slice::from_ref(path), false, 1000, access)
        })
    }

    #[test]
    fn the_list_is_the_databases_their_wal_files_and_their_folders() {
        let data = data_folder();
        let mut listed: Vec<_> = database_paths(data.path(), "default")
            .into_iter()
            .map(|path| path.strip_prefix(data.path()).unwrap().to_owned())
            .collect();
        listed.sort();
        let expected = [
            "index/default",
            "index/default/index.db",
            "index/default/index.db-shm",
            "index/default/index.db-wal",
            "index/default/storage.db",
            "index/default/storage.db-shm",
            "index/default/storage.db-wal",
            "index/second",
            "index/second/index.db",
            "index/second/index.db-shm",
            "index/second/index.db-wal",
            "index/second/storage.db",
            "index/second/storage.db-shm",
            "index/second/storage.db-wal",
            "user_data",
            "user_data/default.db",
            "user_data/default.db-shm",
            "user_data/default.db-wal",
        ];
        assert_eq!(listed, expected.map(PathBuf::from));
    }

    /// Root's `config.toml` (replaced by rename), a backup copy, `lost+found`,
    /// a folder named like a database and `index/` itself do not stop a
    /// server that can write its databases.
    #[test]
    fn what_the_server_never_writes_in_place_does_not_refuse() {
        let data = data_folder();
        for owned in [
            "index/default/config.toml",
            "index/second/config.toml",
            "index/default/index.db.bak",
            "index/lost+found",
            "index",
            "user_data/archive.db",
        ] {
            let owned = data.path().join(owned);
            assert_eq!(
                refusal_for(data.path(), &[&owned]),
                None,
                "{}",
                owned.display()
            );
        }
        assert_eq!(
            refusal_for(data.path(), &[data.path()]),
            None,
            "the data folder"
        );
    }

    /// A user-data database can instead be moved out of the data folder with
    /// its `-wal` and `-shm`, and a real index database folder with an
    /// administrator's help, also when its contents
    /// cannot be seen; a file inside it, a `-wal` or `-shm`, and a folder the
    /// server creates databases in cannot.
    #[test]
    fn a_database_its_wal_files_or_its_folder_owned_by_root_refuses() {
        let data = data_folder();
        let (folder, with_wal) = (
            Some("ask an administrator to move the folder"),
            Some("move it with its -wal and -shm"),
        );
        for (owned, what) in [
            ("index/default", folder),
            ("index/default/index.db", None),
            ("index/default/storage.db-shm", None),
            ("index/second", folder),
            ("index/second/index.db", None),
            ("user_data", None),
            ("user_data/default.db", with_wal),
            ("user_data/default.db-wal", None),
        ] {
            let owned = data.path().join(owned);
            let plain = owned_by(&owned, 0, 1000, data.path());
            let expected = refusal_text(plain, what, &owned);
            assert_eq!(refusal_for(data.path(), &[&owned]), Some(expected));
        }
        use std::os::unix::fs::PermissionsExt as _;
        let default = data.path().join("index/default");
        std::fs::set_permissions(&default, std::fs::Permissions::from_mode(0o000)).unwrap();
        let refused = refusal_for(data.path(), &[&default]);
        std::fs::set_permissions(&default, std::fs::Permissions::from_mode(0o755)).unwrap();
        let plain = owned_by(&default, 0, 1000, data.path());
        assert_eq!(refused, Some(refusal_text(plain, folder, &default)));
    }

    /// A runtime link can lead outside the server root to a shared folder.
    /// Keep the owner and resolved target visible without recommending a
    /// privileged restart or a recursive ownership change, under any uid.
    #[test]
    fn a_link_to_a_shared_folder_never_suggests_taking_ownership() {
        let root = tempfile::tempdir().unwrap();
        let shared = tempfile::tempdir().unwrap();
        let target = shared.path().canonicalize().unwrap();
        let runtime = root.path().join("runtime");
        std::os::unix::fs::symlink(&target, &runtime).unwrap();
        let paths = create_paths(&runtime.join("pysrc/1.0.0")).unwrap();
        for owner in [0, 1001] {
            let reason = unix::reason(root.path(), &paths, true, 1000, |path| {
                if path == runtime {
                    Access::Denied { owner }
                } else {
                    Access::Writable
                }
            })
            .unwrap();
            assert!(
                reason.contains(&not_writable(&runtime, owner, 1000)),
                "{reason}"
            );
            assert!(
                reason.contains(&format!("'{}'", target.display())),
                "{reason}"
            );
            for unsafe_advice in ["run as", "change the owner", "everything in it", "chown"] {
                assert!(!reason.contains(unsafe_advice), "{reason}");
            }
        }
    }

    /// The check of a second user-data database, linked to a file another user
    /// owns, offers moving it out. It does not stop the start.
    #[test]
    fn the_startup_check_offers_moving_out_a_linked_database() {
        let Some((folder, owner)) = foreign_folder(false) else {
            return;
        };
        let Ok(target) = folder.join("bin/env").canonicalize() else {
            return;
        };
        if super::unix::access(&target) != (Access::Denied { owner }) {
            return;
        }
        let data = data_folder();
        let link = data.path().join("user_data/linked.db");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(check_databases(data.path(), "default").is_ok());
        let error = check_database(data.path(), &link).unwrap_err();
        let plain = owned_by_another_user(&link, owner, &target);
        let expected = refusal_text(plain, Some("move the link"), &link);
        assert_eq!(error.to_string(), expected);
    }

    /// An empty data folder root owns (a bind mount Docker created), then
    /// `index/` without the default database's folder, or a file in place of
    /// the default folder, then an empty default folder.
    #[test]
    fn a_folder_the_server_must_create_in_refuses() {
        let data = tempfile::tempdir().unwrap();
        let (data, index) = (data.path(), data.path().join("index"));
        let plain = owned_by(data, 0, 1000, data);
        assert_eq!(refusal_for(data, &[data]), Some(plain.clone()));
        std::fs::create_dir(&index).unwrap();
        assert_eq!(
            refusal_for(data, &[data]),
            Some(plain),
            "user_data is still to create"
        );
        std::fs::create_dir(data.join("user_data")).unwrap();
        assert_eq!(refusal_for(data, &[data]), None);
        let plain = owned_by(&index, 0, 1000, data);
        assert_eq!(refusal_for(data, &[&index]), Some(plain));
        let default = index.join("default");
        std::fs::write(&default, b"").unwrap();
        let plain = owned_by(&default, 0, 1000, data);
        let refused = refusal_for(data, &[&default]);
        assert_eq!(refused, Some(plain.clone()), "a file in its place");
        std::fs::remove_file(&default).unwrap();
        std::fs::create_dir(&default).unwrap();
        assert_eq!(refusal_for(data, &[&default]), Some(plain));
    }

    /// A user-data database or an index folder linked into a folder the
    /// current user cannot search is listed and refused, naming that folder
    /// and its owner without a permissions hint. Each link can be moved
    /// out. The same link to a missing target is not listed.
    #[test]
    fn a_database_linked_into_a_folder_that_cannot_be_searched_refuses() {
        use std::os::unix::fs::PermissionsExt as _;
        let data = data_folder();
        let data = data.path();
        let hidden = data.join("hidden");
        std::fs::create_dir(&hidden).unwrap();
        let (user, index) = (
            data.join("user_data/default.db"),
            data.join("index/default"),
        );
        std::fs::remove_file(&user).unwrap();
        std::fs::remove_dir_all(&index).unwrap();
        std::os::unix::fs::symlink(hidden.join("x/linked.db"), &user).unwrap();
        std::os::unix::fs::symlink(hidden.join("x/linked"), &index).unwrap();
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000)).unwrap();
        let searchable = user.metadata().is_ok();
        let listed = database_paths(data, "default");
        let refused = |link: &Path| {
            let access = |path: &Path| match path == link {
                true => Access::Hidden {
                    folder: hidden.clone(),
                    owner: 0,
                },
                false => Access::Writable,
            };
            refusal(data, &listed, |path| {
                unix::reason(data, std::slice::from_ref(path), false, 1000, access)
            })
        };
        let refusals = [refused(&user), refused(&index)];
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::remove_file(&user).unwrap();
        std::os::unix::fs::symlink(data.join("missing/default.db"), &user).unwrap();
        assert!(!database_paths(data, "default").contains(&user));
        if searchable {
            return;
        }
        for path in [&user, &index, &index.join("index.db")] {
            assert!(listed.contains(path), "{}: {listed:?}", path.display());
        }
        for (link, refused) in [&user, &index].into_iter().zip(refusals) {
            let plain = format!(
                "'{}' leads into '{}', which is owned by uid 0 and cannot be searched by the \
                 current user (uid 1000)",
                link.display(),
                hidden.display()
            );
            assert_eq!(
                refused,
                Some(refusal_text(plain, Some("move the link"), link))
            );
        }
    }

    /// The diagnostic names the deepest link's target and ignores a link
    /// above the data folder. A linked database
    /// folder can be moved out while `index/` is writable, and a linked
    /// database's `-wal` and `-shm` are beside its target, outside the tree.
    #[test]
    fn a_symlinked_database_folder_is_listed_and_its_target_named() {
        // <root>/alias -> real; data/index -> x; x/default -> y;
        // data/user_data/default.db -> ../../../z/user.db.
        let root = tempfile::tempdir().unwrap();
        let [real, x, y, z] = ["real", "x", "y", "z"].map(|name| root.path().join(name));
        std::fs::create_dir_all(real.join("data/user_data")).unwrap();
        std::fs::create_dir_all(x.join("second")).unwrap();
        std::fs::create_dir(&y).unwrap();
        std::fs::create_dir(&z).unwrap();
        std::fs::write(y.join("index.db"), b"").unwrap();
        std::fs::write(x.join("second/index.db"), b"").unwrap();
        std::fs::write(z.join("user.db"), b"").unwrap();
        std::os::unix::fs::symlink(&real, root.path().join("alias")).unwrap();
        let data = root.path().join("alias/data");
        std::os::unix::fs::symlink(&x, data.join("index")).unwrap();
        std::os::unix::fs::symlink(&y, x.join("default")).unwrap();
        let user_db = data.join("user_data/default.db");
        std::os::unix::fs::symlink("../../../z/user.db", user_db).unwrap();
        let listed = database_paths(&data, "default");
        for path in ["index/default", "index/default/index.db"] {
            assert!(listed.contains(&data.join(path)), "{listed:?}");
        }
        let [x, y, z] = [x, y, z].map(|folder| folder.canonicalize().unwrap());
        let link = Some("move the link");
        for (owned, target, what) in [
            ("index/default", &y, link),
            ("index/default/index.db-wal", &y, None),
            (
                "index/second",
                &x,
                Some("ask an administrator to move the folder"),
            ),
            ("user_data", &data, None),
            ("user_data/default.db", &z.join("user.db"), link),
        ] {
            let owned = data.join(owned);
            let expected = refusal_text(owned_by(&owned, 0, 1000, target), what, &owned);
            assert_eq!(refusal_for(&data, &[&owned]), Some(expected));
        }
        for owned in [z.join("user.db-wal"), z.clone()] {
            let expected = not_writable(&owned, 0, 1000);
            assert_eq!(refusal_for(&data, &[&owned]), Some(expected));
        }
        let (index, linked) = (data.join("index"), data.join("index/default"));
        let plain = owned_by(&linked, 0, 1000, &y);
        let expected = refusal_text(
            plain,
            Some("ask an administrator to move the link"),
            &linked,
        );
        assert_eq!(refusal_for(&data, &[&index, &linked]), Some(expected));
    }

    /// A failed migration is explained by the database it failed on (its
    /// folder, the file, its `-wal` and `-shm`), never by another one. The
    /// startup check lets a read-only filesystem through; only a failure
    /// names it.
    #[test]
    fn a_failed_migration_is_explained_by_its_own_database_only() {
        let data = data_folder();
        let read_only = ["index/default", "user_data/default.db-shm"];
        let access = |path: &Path| {
            if read_only.iter().any(|read_only| path.ends_with(read_only)) {
                Access::ReadOnly
            } else {
                Access::Writable
            }
        };
        let paths = database_paths(data.path(), "default");
        assert_eq!(unix::reason(data.path(), &paths, false, 1000, access), None);
        for (db, named) in [
            ("index/default/storage.db", vec!["index/default"]),
            ("index/second/index.db", vec![]),
            ("user_data/default.db", vec!["user_data/default.db-shm"]),
        ] {
            let failed = FailedDatabase(data.path().join(db));
            let err = anyhow::anyhow!("disk full").context(failed);
            let paths = migration_paths(&err);
            let explained = unix::explain(err, data.path(), &paths, 1000, access);
            let explained = format!("{explained:#}");
            let quoted: Vec<_> = read_only
                .into_iter()
                .filter(|path| {
                    explained.contains(&format!("'{}'", data.path().join(path).display()))
                })
                .collect();
            assert_eq!(quoted, named, "{explained}");
        }
        assert!(migration_paths(&anyhow::anyhow!("disk full")).is_empty());
    }

    /// A failed database create is explained by the database a migration
    /// failed on, or else by the folder a missing database folder is made in.
    #[test]
    fn a_failed_create_is_explained_by_its_database_or_the_folder_it_is_made_in() {
        let data = data_folder();
        let index = data.path().join("index");
        let access = |path: &Path| {
            if path == index || path == index.join("second") {
                Access::Denied { owner: 0 }
            } else {
                Access::Writable
            }
        };
        let explained = |err: &anyhow::Error, index_db: &str| {
            let paths = create_databases_paths(err, data.path(), index_db);
            unix::reason(data.path(), &paths, true, 1000, access)
        };
        let denied = anyhow::anyhow!("permission denied");
        let named = Some(owned_by(&index, 0, 1000, data.path()));
        assert_eq!(explained(&denied, "new"), named);
        assert_eq!(explained(&denied, "second"), None, "nothing to create");
        let failed = FailedDatabase(index.join("second/index.db"));
        let second = Some(owned_by(&index.join("second"), 0, 1000, data.path()));
        assert_eq!(explained(&denied.context(failed), "second"), second);
    }

    /// A file that cannot be created or replaced is explained by itself or
    /// by the nearest folder that exists. Outside the tree, with `/` as the
    /// tree, or through a link to `/`, only the fact is given.
    #[test]
    fn a_file_is_explained_by_itself_or_the_folder_it_is_created_in() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        std::fs::create_dir_all(root.join("conf/old")).unwrap();
        std::fs::write(root.join("conf/old/a.toml"), b"").unwrap();
        std::os::unix::fs::symlink("/", root.join("up")).unwrap();
        std::os::unix::fs::symlink(root.join("conf"), root.join("link")).unwrap();
        let new = root.join("conf/new");
        // `advice`: `None` for no reason, else whether a location is named.
        for (tree, path, owned, advice) in [
            (root, "conf/old/a.toml", "conf/old/a.toml", Some(true)),
            (root, "conf/old/b.toml", "conf/old", Some(true)),
            (root, "conf/old/b.toml", "conf", None),
            (root, "conf/old", "conf", Some(true)),
            (root, "conf/new/b.toml", "conf", Some(true)),
            (&new, "conf/new/b.toml", "conf", Some(false)),
            (Path::new("/"), "link/b.toml", "link", Some(false)),
            (root, "up/b.toml", "up/b.toml", Some(false)),
        ] {
            let owned = root.join(owned);
            let access = |path: &Path| {
                if path == owned {
                    Access::Denied { owner: 0 }
                } else {
                    Access::Writable
                }
            };
            let expected = advice.map(|advice| {
                if advice {
                    owned_by(&owned, 0, 1000, root)
                } else {
                    not_writable(&owned, 0, 1000)
                }
            });
            let paths = create_paths(&root.join(path)).unwrap();
            let reason = unix::reason(tree, &paths, true, 1000, access);
            assert_eq!(reason, expected, "{path}");
        }
    }

    /// Simulate a denied access bit under any uid. Only discovery needs a
    /// directory listing. Creating sidecars needs write and search access in
    /// the actual database folders, including the target of a linked file.
    #[test]
    fn startup_checks_only_the_directory_permissions_the_sweep_needs() {
        let data = data_folder();
        let data = data.path();
        let outside = tempfile::tempdir().unwrap();
        let target = outside.path().canonicalize().unwrap();
        std::fs::write(target.join("store.db"), b"").unwrap();
        let user_db = data.join("user_data/default.db");
        std::fs::remove_file(&user_db).unwrap();
        std::os::unix::fs::symlink(target.join("store.db"), user_db).unwrap();
        let paths = database_paths(data, "default");
        let denied = |folder: &Path, bit| {
            unix::folder_problem(data, &paths, 1000, |path, mode| {
                if path == folder && mode & bit != 0 {
                    Access::Denied { owner: 1000 }
                } else {
                    Access::Writable
                }
            })
        };
        for folder in [data.join("index"), data.join("user_data")] {
            for bit in [libc::R_OK, libc::X_OK] {
                let error = denied(&folder, bit).unwrap();
                assert!(error.contains("read and search"), "{error}");
                assert!(error.contains(&folder.display().to_string()), "{error}");
            }
        }
        for folder in [
            data.join("index/default"),
            data.join("index/second"),
            data.join("user_data"),
            target,
        ] {
            for bit in [libc::W_OK, libc::X_OK] {
                let error = denied(&folder, bit).unwrap();
                assert!(error.contains(&folder.display().to_string()), "{error}");
                assert!(error.contains("uid 1000"), "{error}");
            }
        }
        for folder in ["index", "index/lost+found", "user_data/archive.db"] {
            assert_eq!(denied(&data.join(folder), libc::W_OK), None);
        }
        assert_eq!(
            unix::folder_problem(data, &paths, 1000, |_, _| Access::ReadOnly),
            None
        );
    }

    /// Verify the actual filesystem checks as a non-root user. A secondary
    /// index is still identifiable by name when it can be listed but lacks
    /// search permission. An unrelated directory with the same mode is fine.
    #[test]
    fn startup_refuses_own_read_only_or_unsearchable_database_folders() {
        use std::os::unix::fs::PermissionsExt as _;
        // SAFETY: geteuid has no preconditions and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let data = data_folder();
        let data = data.path();
        for (folder, mode, refuse) in [
            ("index", 0o555, false),
            ("index/lost+found", 0o555, false),
            ("index/lost+found", 0o600, false),
            ("user_data/archive.db", 0o555, false),
            ("index/default", 0o555, true),
            ("index/second", 0o555, true),
            ("index/second", 0o600, true),
            ("index", 0o300, true),
            ("user_data", 0o300, true),
            ("user_data", 0o555, true),
        ] {
            let folder = data.join(folder);
            let original = folder.metadata().unwrap().permissions();
            std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(mode)).unwrap();
            let result = check_databases(data, "default");
            std::fs::set_permissions(&folder, original).unwrap();
            assert_eq!(result.is_err(), refuse, "{folder:?} {mode:o} {result:?}");
            if let Err(error) = result {
                assert!(
                    error.to_string().contains(&folder.display().to_string()),
                    "{error}"
                );
            }
        }
    }

    /// The current user's own database files it cannot write refuse the
    /// start, named together, before anything opens them: no file appears
    /// and no mode changes. Files the server replaces by rename, never writes
    /// or can do without refuse nothing.
    #[test]
    fn the_users_own_read_only_database_files_refuse_the_start() {
        use std::os::unix::fs::PermissionsExt as _;
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        if uid == 0 {
            return;
        }
        fn modes(folder: &Path, found: &mut Vec<(PathBuf, u32)>) {
            for path in entries(folder) {
                found.push((path.clone(), path.symlink_metadata().unwrap().mode()));
                if path.is_dir() {
                    modes(&path, found);
                }
            }
        }
        let data = data_folder();
        let data = data.path();
        let set_mode = |path: &Path, mode| {
            std::fs::set_permissions(data.join(path), std::fs::Permissions::from_mode(mode))
                .unwrap()
        };
        for path in [
            "index/default/config.toml",
            "index/default/index.db.bak",
            "user_data/notes.txt",
            "user_data/archive.db",
            "user_data/other.DB",
        ] {
            set_mode(Path::new(path), 0o555);
        }
        assert!(check_databases(data, "default").is_ok());
        let files = [
            "index/default/index.db-wal",
            "index/second/storage.db",
            "user_data/default.db",
        ]
        .map(PathBuf::from);
        files.iter().for_each(|file| set_mode(file, 0o444));
        let mut before = Vec::new();
        modes(data, &mut before);
        before.sort();
        let error = check_databases(data, "default").unwrap_err().to_string();
        let named = files
            .each_ref()
            .map(|file| format!("'{}'", data.join(file).display()));
        let expected = format!(
            "{} are not writable by the current user (uid {uid}), who owns them; make them \
             writable (chmod u+w) and start again",
            named.join(", ")
        );
        assert_eq!(error, expected);
        let mut after = Vec::new();
        modes(data, &mut after);
        after.sort();
        assert_eq!(after, before);
        set_mode(&files[0], 0o644);
        set_mode(&files[1], 0o644);
        let error = check_databases(data, "default").unwrap_err().to_string();
        let expected = format!(
            "{} is not writable by the current user (uid {uid}), who owns it; make it \
             writable (chmod u+w) and start again",
            named[2]
        );
        assert_eq!(error, expected);
        set_mode(Path::new("user_data/archive.db"), 0o755);
    }

    /// Every caller but the startup check names a read-only filesystem.
    #[test]
    fn a_read_only_filesystem_is_named_by_every_caller_but_the_startup_check() {
        let data = tempfile::tempdir().unwrap();
        let data = data.path();
        READ_ONLY.set(true);
        assert!(create_problem(data, &data.join("a")).is_some());
        let failed = anyhow::anyhow!("failed");
        assert!(create_databases_problem(&failed, data, "default").is_some());
        assert!(database_problem(&data.join("index/default"), "index.db").is_some());
        assert!(check_databases(data, "default").is_ok());
    }

    /// The transcode cache's shape: a folder holding one database.
    #[test]
    fn a_database_in_its_own_folder_names_the_folder_or_its_parent() {
        let own = tempfile::tempdir().unwrap();
        std::fs::write(own.path().join("cache.db"), b"").unwrap();
        assert_eq!(database_problem(own.path(), "cache.db"), None);
        assert_eq!(database_problem(&own.path().join("new"), "cache.db"), None);
        let Some((folder, owner)) = foreign_folder(false) else {
            return;
        };
        let link = own.path().join("link");
        std::os::unix::fs::symlink(folder, &link).unwrap();
        assert_eq!(
            database_problem(&link, "cache.db"),
            Some(owned_by_another_user(&link, owner, folder))
        );
        assert_eq!(
            database_problem(&folder.join("no-such-folder"), "cache.db"),
            Some(owned_by_another_user(folder, owner, folder))
        );
    }

    /// The kernel's own answers. The rows for the user's own file and folder
    /// need a non-root user, and the others a folder another user owns or
    /// cannot search; each is skipped where the host has none. The messages
    /// they lead to are covered under any uid by the `*_under_any_uid` tests.
    #[test]
    fn the_kernel_decides_what_is_writable() {
        use std::os::unix::fs::PermissionsExt as _;
        let own = tempfile::tempdir().unwrap();
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        assert_eq!(unix::access(own.path()), Access::Writable);
        assert_eq!(unix::access(&own.path().join("missing")), Access::Writable);
        if uid != 0 {
            let file = own.path().join("index.db");
            std::fs::write(&file, b"").unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o444)).unwrap();
            assert_eq!(unix::access(&file), Access::Denied { owner: uid });
            let explained = explain(anyhow::anyhow!("open failed"), own.path(), &[file]);
            assert_eq!(format!("{explained:#}"), "open failed", "own file");
        }
        if let Some((folder, _)) = foreign_folder(true) {
            assert_eq!(
                unix::access(folder),
                Access::Writable,
                "{}",
                folder.display()
            );
        }
        if let Some((folder, owner)) = foreign_folder(false) {
            assert_eq!(unix::access(folder), Access::Denied { owner });
            let link = own.path().join("link");
            std::os::unix::fs::symlink(folder, &link).unwrap();
            assert_eq!(
                unix::access(&link),
                Access::Denied { owner },
                "symlinks are followed"
            );
        }
        // A path through a folder that cannot be searched names that folder,
        // through links, also a relative one; the user's own such folder is
        // not a reason.
        let hidden = own.path().join("hidden");
        std::fs::create_dir(&hidden).unwrap();
        std::os::unix::fs::symlink("hidden/a/b.db", own.path().join("first")).unwrap();
        std::os::unix::fs::symlink(own.path().join("first"), own.path().join("second")).unwrap();
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000)).unwrap();
        let accesses = ["first", "second"].map(|link| unix::access(&own.path().join(link)));
        let reason = reason(own.path(), &[own.path().join("second")], true);
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o755)).unwrap();
        if uid != 0 {
            let folder = hidden.canonicalize().unwrap();
            let expected = Access::Hidden { folder, owner: uid };
            assert_eq!(accesses, [expected.clone(), expected]);
            assert_eq!(reason, None, "own folder");
        }
        if let Some((hidden, owner)) = unsearchable_folder_of_another_user() {
            let link = own.path().join("foreign");
            std::os::unix::fs::symlink(hidden.join("panoptikon/x.db"), &link).unwrap();
            let folder = hidden.to_path_buf();
            assert_eq!(unix::access(&link), Access::Hidden { folder, owner });
        }
    }

    /// A folder another user owns that the current user cannot search.
    fn unsearchable_folder_of_another_user() -> Option<(&'static Path, u32)> {
        let folder = Path::new("/root");
        let owner = folder.metadata().ok()?.uid();
        // SAFETY: geteuid has no preconditions and cannot fail.
        let foreign = owner != unsafe { libc::geteuid() };
        (foreign && std::fs::read_dir(folder).is_err() && folder.join("x").metadata().is_err())
            .then_some((folder, owner))
    }

    /// The check refuses a user-data database linked into a folder another
    /// user owns and the current user cannot search, naming both.
    #[test]
    fn the_startup_check_names_a_folder_a_linked_database_cannot_be_reached_through() {
        let Some((hidden, owner)) = unsearchable_folder_of_another_user() else {
            return;
        };
        let data = data_folder();
        let link = data.path().join("user_data/linked.db");
        std::os::unix::fs::symlink(hidden.join("panoptikon/linked.db"), &link).unwrap();
        let error = check_database(data.path(), &link).unwrap_err();
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        let plain = format!(
            "'{}' leads into '{}', which is owned by uid {owner} and cannot be searched by \
             the current user (uid {uid})",
            link.display(),
            hidden.display()
        );
        let expected = refusal_text(plain.clone(), Some("move the link"), &link);
        assert_eq!(error.to_string(), expected);
        let user_data = data.path().join("user_data");
        assert_eq!(database_problem(&user_data, "linked.db"), Some(plain));
    }

    /// `a_database_in_its_own_folder_names_the_folder_or_its_parent` (the
    /// transcode cache's shape) with injected access: a linked folder or a
    /// file in it another user owns names the link's target, a missing
    /// folder names its parent, a folder that cannot be searched is named,
    /// and the user's own give no reason.
    #[test]
    fn a_database_in_its_own_folder_is_explained_under_any_uid() {
        let own = tempfile::tempdir().unwrap();
        let (target, link) = (own.path().join("target"), own.path().join("link"));
        std::fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let target = target.canonicalize().unwrap();
        let explained = |folder: &Path, denied: &Path, access: Access| {
            let (tree, paths) = database_problem_paths(folder, "cache.db").unwrap();
            unix::reason(tree, &paths, true, 1000, |path| {
                if path == denied {
                    access.clone()
                } else {
                    Access::Writable
                }
            })
        };
        let foreign = Access::Denied { owner: 0 };
        let wal = link.join("cache.db-wal");
        for (folder, denied, expected) in [
            (&link, &link, owned_by(&link, 0, 1000, &target)),
            (&link, &wal, owned_by(&wal, 0, 1000, &target)),
            (
                &target.join("no-such-folder"),
                &target,
                owned_by(&target, 0, 1000, &target),
            ),
        ] {
            let reason = explained(folder, denied, foreign.clone());
            assert_eq!(reason, Some(expected), "{}", denied.display());
        }
        let hidden = Access::Hidden {
            folder: target.clone(),
            owner: 0,
        };
        let expected = format!(
            "'{}' leads into '{}', which is owned by uid 0 and cannot be searched by the \
             current user (uid 1000)",
            link.display(),
            target.display()
        );
        assert_eq!(explained(&link, &link, hidden), Some(expected));
        for own in [
            Access::Denied { owner: 1000 },
            Access::Hidden {
                folder: target.clone(),
                owner: 1000,
            },
        ] {
            assert_eq!(explained(&link, &link, own), None);
        }
    }

    /// The user's own files with injected access: the startup check names
    /// every own database file it cannot write, but no folder, no other
    /// user's file and no read-only filesystem; no other caller names them.
    #[test]
    fn only_the_startup_check_names_the_users_own_read_only_files_under_any_uid() {
        let data = data_folder();
        let data = data.path();
        let paths = database_paths(data, "default");
        let [db, wal, folder, foreign, read_only] = [
            "index/default/index.db",
            "user_data/default.db-wal",
            "index/second",
            "index/second/storage.db",
            "index/default/storage.db",
        ]
        .map(|path| data.join(path));
        let access = |path: &Path| {
            if path == db || path == wal || path == folder {
                Access::Denied { owner: 1000 }
            } else if path == foreign {
                Access::Denied { owner: 0 }
            } else if path == read_only {
                Access::ReadOnly
            } else {
                Access::Writable
            }
        };
        let expected = format!(
            "'{}', '{}' are not writable by the current user (uid 1000), who owns them; \
             make them writable (chmod u+w) and start again",
            db.display(),
            wal.display()
        );
        assert_eq!(unix::own_read_only(&paths, 1000, access), Some(expected));
        assert_eq!(
            unix::own_read_only(&paths, 1000, |_| Access::Writable),
            None
        );
        let own = |path: &Path| match path == db {
            true => Access::Denied { owner: 1000 },
            false => Access::Writable,
        };
        assert_eq!(unix::reason(data, &paths, true, 1000, own), None);
        let explained = unix::explain(anyhow::anyhow!("open failed"), data, &paths, 1000, own);
        assert_eq!(format!("{explained:#}"), "open failed");
    }

    /// `the_startup_check_names_a_folder_a_linked_database_cannot_be_reached_through`
    /// with injected access: a linked user-data database whose way leads
    /// through a folder another user owns and the current user cannot search
    /// refuses, naming that folder, with the advice to move the link out.
    #[test]
    fn a_link_into_a_folder_that_cannot_be_searched_refuses_under_any_uid() {
        let data = data_folder();
        let data = data.path();
        let hidden = data.join("elsewhere");
        std::fs::create_dir(&hidden).unwrap();
        std::fs::write(hidden.join("linked.db"), b"").unwrap();
        let link = data.join("user_data/default.db");
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(hidden.join("linked.db"), &link).unwrap();
        let paths = database_paths(data, "default");
        assert!(paths.contains(&link), "{paths:?}");
        let access = |path: &Path| match path == link {
            true => Access::Hidden {
                folder: hidden.clone(),
                owner: 0,
            },
            false => Access::Writable,
        };
        let refused = refusal(data, &paths, |path| {
            unix::reason(data, std::slice::from_ref(path), false, 1000, access)
        });
        let plain = format!(
            "'{}' leads into '{}', which is owned by uid 0 and cannot be searched by the \
             current user (uid 1000)",
            link.display(),
            hidden.display()
        );
        assert_eq!(
            refused,
            Some(refusal_text(plain, Some("move the link"), &link))
        );
    }

    /// The ownership half of `main`'s
    /// `startup_refuses_or_explains_a_database_folder_another_user_owns` with
    /// injected access: the default database's folder, linked to a folder
    /// another user owns, refuses the start and names the link's target as
    /// the location to check. A failed migration is explained by it only
    /// when it failed on a database in it.
    #[test]
    fn a_linked_default_folder_another_user_owns_refuses_under_any_uid() {
        let data = tempfile::tempdir().unwrap();
        let data = data.path();
        let target = data.join("elsewhere");
        std::fs::create_dir(&target).unwrap();
        std::fs::create_dir_all(data.join("index")).unwrap();
        std::fs::create_dir(data.join("user_data")).unwrap();
        let default = data.join("index/default");
        std::os::unix::fs::symlink(&target, &default).unwrap();
        let target = target.canonicalize().unwrap();
        let access = |path: &Path| match path == default {
            true => Access::Denied { owner: 0 },
            false => Access::Writable,
        };
        let expected = owned_by(&default, 0, 1000, &target);
        let paths = database_paths(data, "default");
        let refused = refusal(data, &paths, |path| {
            unix::reason(data, std::slice::from_ref(path), false, 1000, access)
        });
        assert_eq!(refused, Some(expected.clone()));
        for (db, explained) in [
            ("index/second/index.db", false),
            ("index/default/index.db", true),
        ] {
            let failed = FailedDatabase(data.join(db));
            let err = anyhow::anyhow!("migration failed").context(failed);
            let paths = migration_paths(&err);
            let error = unix::explain(err, data, &paths, 1000, access);
            let error = format!("{error:#}");
            assert_eq!(error.starts_with(&expected), explained, "{error}");
            assert!(error.ends_with(": migration failed"), "{error}");
        }
    }
}
