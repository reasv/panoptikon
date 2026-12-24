# Repairing an index database from a development build

This note is only for index databases that an **unreleased development
build** created or opened. Most installations are not affected and should
not run anything here.

You are **not affected** if every Panoptikon you ran on this data folder was
a tagged release (v0.1.0 to v0.1.10, including the Docker images and Desktop
installers built from them) or a later release. No release contains the
problem described here, and Panoptikon never repairs it on its own.

## What went wrong

Two development lines briefly gave a new migration a version number that a
released migration also uses. A database that recorded the development
migration under that number never runs the released one:

| Builds | Version | Recorded as | Should be | Effect |
|---|---|---|---|---|
| Automatic batch sizing branch, 30 July to 2 September 2026 | `20260730150000` | `batch auto stamp` | `embedding quants rowid` | Vector quantization storage keeps its old layout. Removing a quantization profile fails with `no such column: rowid`, quantized storage is about 2.5 times larger and quantized search is slower. |
| Pinboard and master builds of 8 August 2026, before the database identity migration was renumbered | `20260808120000` | `database identity` | `item outro` | The `items` table lacks `outro_kind` and `content_end_ms`, so reading item metadata fails with `no such column`. |

The server log is not a reliable sign. A warning about a re-recorded
checksum may or may not appear, and a database that a release opened in
between shows nothing at all. Use the check below.

## Before you start

- You need the `sqlite3` command-line tool, or Python 3 (see
  [Docker](#docker) for the container form).
- **Stop Panoptikon completely** for the whole procedure: the bare server,
  Panoptikon Desktop (**Quit Panoptikon** in the tray menu; closing the window
  is not enough), or the container (`docker compose stop`). Check that no
  `panoptikon` or inference worker process is left. Never run these commands
  against a database a running server has open.
- Set `DATA` to the folder that holds `index/` and `user_data/`: `data/` by
  default; for Desktop, the folder the tray's **Open Data Folder** opens
  (`data` inside the Server root).

  ```sh
  DATA=/path/to/panoptikon/data
  ```

## 1. Check every index database

Development builds migrated every folder under `index/` at startup, not only
the default one, so check them all. This only reads, and it skips anything
that is not an existing database file:

```sh
for db in "$DATA"/index/*/index.db; do
  [ -f "$db" ] || continue
  echo "== $db"
  sqlite3 -readonly "$db" \
    "SELECT version, description FROM _sqlx_migrations
     WHERE version IN (20260730150000, 20260808120000) ORDER BY version;"
done
```

For each database, read the lines under its name:

| Output | Meaning |
|---|---|
| `20260730150000\|embedding quants rowid` and `20260808120000\|item outro` | Correct. |
| One or both lines missing | Correct so far: that migration has not run yet, and the next start applies it. |
| `20260730150000\|batch auto stamp` or `20260808120000\|database identity` | **Affected.** Note which database and which line. |
| Anything else, an error, or no `== ...` line at all for a database you expected | **Stop.** See [When to stop](#when-to-stop). |

In zsh, `no matches found` means `DATA` holds no index database: check the
path. If no database is affected, you are done. Start Panoptikon as usual.

## 2. Back up everything

Before changing anything, make a complete copy of the data folder while
Panoptikon is still stopped: every index folder with its `index.db`,
`storage.db` and `config.toml`, any `-wal` and `-shm` files beside them,
`user_data/`, and `inferio/calibration.toml`. Copy the configuration folder
too. For example:

```sh
cp -a "$DATA" "$DATA.before-repair"
```

Check that the copy finished without errors (it needs as much free space as
the data folder uses). Keep it until the repaired database has worked
normally for a while. The README's
"Upgrading" section describes the same backup for Docker volumes and Desktop.

## 3. Remove the wrong record

Run this only on a database the check reported as affected, one at a time:

```sh
db="$DATA/index/<name>/index.db"
[ -f "$db" ] && sqlite3 "$db" \
  "DELETE FROM _sqlx_migrations
   WHERE (version = 20260730150000 AND description = 'batch auto stamp')
      OR (version = 20260808120000 AND description = 'database identity');
   SELECT changes();"
```

It removes only a record with exactly one of those two version and
description pairs, and prints how many it removed. That number must equal
the number of affected lines the check showed for this database (1, or 2 if
both were wrong). Running it again prints `0`. If it prints anything else,
or no number at all, stop.

## 4. Start once and verify

Start Panoptikon once, let it finish starting, and stop it completely again.
That start runs the migration that was skipped. The development migration
that had taken its number already ran under its new number and is written
to run again harmlessly.

Then verify each repaired database:

```sh
db="$DATA/index/<name>/index.db"
[ -f "$db" ] && sqlite3 -readonly "$db" \
  "SELECT version, description FROM _sqlx_migrations
     WHERE version IN (20260730150000, 20260808120000, 20260808150000, 20260903120000)
     ORDER BY version;
   SELECT 'items outro columns: ' || COUNT(*) FROM pragma_table_info('items')
     WHERE name IN ('outro_kind', 'content_end_ms');
   SELECT 'quant table keeps WITHOUT ROWID: ' || (sql LIKE '%WITHOUT ROWID%')
     FROM sqlite_master WHERE type = 'table' AND name = 'embedding_quants';
   PRAGMA integrity_check;"
```

A repaired database prints:

```
20260730150000|embedding quants rowid
20260808120000|item outro
20260808150000|database identity
20260903120000|batch auto stamp
items outro columns: 2
quant table keeps WITHOUT ROWID: 0
ok
```

Then start Panoptikon normally. If any line differs, stop it, and see
[When to stop](#when-to-stop).

## What to expect afterwards

- Stored int8 quantization codes are dropped and rebuilt in the background.
  Search uses exact vectors until that finishes: about 150 s for 1.45 million
  vectors on the machine it was measured on, longer with more vectors or a
  slower disk or CPU.
- A repaired pinboard-era database gains the two `items` columns at the end
  of the table rather than in the position a new database has. Nothing
  depends on column order.
- The database keeps its identity, and its items, files and scans.

## When to stop

Stop, restore the backup if you changed anything, and ask for help (with the
check's output, not your database) instead of trying further repairs if:

- the check shows a description at either version other than the ones in
  the table above, or reports an error such as `no such table`;
- the repair prints a number other than the affected lines you counted;
- the verification differs from the expected output, or `PRAGMA
  integrity_check` prints anything but `ok`;
- the server fails to start after the repair, or a database the check never
  listed shows the errors described above;
- a development build of 8 August 2026 failed to create a database at all
  with `UNIQUE constraint failed: _sqlx_migrations.version`. There is no
  database to repair: start a supported release on a new data folder.

To restore, stop Panoptikon, move the repaired data folder aside, and copy
the backup back into its place before starting any version.

## Docker

The image has no `sqlite3` tool. With the service stopped and the volumes
backed up, a one-off container can run the same steps with the image's
Python. Check:

```sh
docker compose stop panoptikon
docker compose run --rm --no-deps --entrypoint /app/runtime/venv/bin/python panoptikon -c '
import glob, pathlib, sqlite3
for db in sorted(glob.glob("/app/data/index/*/index.db")):
    c = sqlite3.connect(pathlib.Path(db).as_uri() + "?mode=ro", uri=True)
    rows = c.execute("SELECT version, description FROM _sqlx_migrations WHERE version IN (20260730150000, 20260808120000) ORDER BY version").fetchall()
    c.close()
    print(db, rows)'
```

Repair one affected database (replace `<name>`); it prints the number of
records removed, with the same rule as step 3:

```sh
docker compose run --rm --no-deps --entrypoint /app/runtime/venv/bin/python panoptikon -c '
import pathlib, sqlite3
db = "/app/data/index/<name>/index.db"
c = sqlite3.connect(pathlib.Path(db).as_uri() + "?mode=rw", uri=True)
n = c.execute("DELETE FROM _sqlx_migrations WHERE (version = 20260730150000 AND description = ?) OR (version = 20260808120000 AND description = ?)", ("batch auto stamp", "database identity")).rowcount
c.commit(); c.close()
print(db, n)'
```

`mode=rw` opens only an existing file and never creates one. Then start the
service once (`docker compose start panoptikon`), stop it again
(`docker compose stop panoptikon`), and verify; the output must match step 4:

```sh
docker compose run --rm --no-deps --entrypoint /app/runtime/venv/bin/python panoptikon -c '
import pathlib, sqlite3
db = "/app/data/index/<name>/index.db"
c = sqlite3.connect(pathlib.Path(db).as_uri() + "?mode=ro", uri=True)
for v, d in c.execute("SELECT version, description FROM _sqlx_migrations WHERE version IN (20260730150000, 20260808120000, 20260808150000, 20260903120000) ORDER BY version"):
    print(f"{v}|{d}")
print("items outro columns:", c.execute("SELECT COUNT(*) FROM pragma_table_info(?) WHERE name IN (?, ?)", ("items", "outro_kind", "content_end_ms")).fetchone()[0])
print("quant table keeps WITHOUT ROWID:", c.execute("SELECT sql LIKE ? FROM sqlite_master WHERE type = ? AND name = ?", ("%WITHOUT ROWID%", "table", "embedding_quants")).fetchone()[0])
print(c.execute("PRAGMA integrity_check").fetchone()[0])
c.close()'
```

Start the service normally once it does.
