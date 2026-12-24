Panoptikon Gateway (Rust) - Agent Notes

Purpose

- This crate is the HTTP gateway for Panoptikon.
- It is the single entrypoint for UI + API traffic and will gradually reimplement API routes locally while keeping proxy support for remote instances.

Architecture (current)

- Router: Axum routes for `/api`, `/docs`, `/redoc`, `/openapi.json`, `/api/inference/*`, and fallback to UI.
- Proxy: `panoptikon/src/proxy.rs` streams requests to upstreams with minimal rewriting (forwarded headers, URI swap).
- Policy layer: `panoptikon/src/policy.rs` enforces policy selection (by effective host and/or listener endpoint), rulesets, DB param rewriting, and `/api/db` response filtering across both proxied and local handlers.
- Listeners: the primary `server.host`/`server.port` is always the endpoint named "default"; extra `[[server.endpoints]]` entries (`name`, `port`, optional `host` defaulting to `server.host`) each get their own TCP listener serving the identical router. The endpoint name is attached per listener as a `ListenerEndpoint` request extension (an `axum::Extension` layer outside the policy layer) so policies can match on it. All listeners bind before any serves; a failed bind fails startup. The `inferio` subcommand ignores extra endpoints (single listener, tagged "default").
- Local API: `panoptikon/src/api/*.rs` implements `/api/db`, `/api/db/create`, `/api/bookmarks/ns`, `/api/bookmarks/users`, `/api/bookmarks/ns/{namespace}`, `/api/bookmarks/ns/{namespace}/{sha256}`, `/api/bookmarks/item/{sha256}`, `/api/items/item`, `/api/items/item/file`, `/api/items/item/thumbnail`, `/api/items/item/text`, `/api/items/item/tags`, `/api/items/text/any`, `/api/open/file/{sha256}`, `/api/open/folder/{sha256}`, `/api/search/pql`, `/api/search/pql/build`, `/api/search/embeddings/cache`, `/api/search/tags`, `/api/search/tags/top`, `/api/search/stats`, and `/api/jobs/*` locally when `upstreams.api.local = true`. `/openapi.json`, `/docs`, and `/redoc` are served locally when `upstreams.api.local = true`.
- Config: `panoptikon/src/config.rs` loads TOML + env and validates policies/rulesets. `config/server/default.toml` is the single canonical local configuration: primary loopback port 6342 with the API, inference, and supervised UI enabled.
- Host tool/asset discovery (`panoptikon/src/host_paths.rs`): thumbnail fonts, Chromium, and pdfium are resolved without baking `/nix/store` paths into config. Prefer explicit config, then PATH + NixOS profile bins (`/run/current-system/sw/bin`), platform browser installs (macOS application bundles; Windows Program Files/per-user installs), fontconfig (`fc-match`) / `XDG_DATA_DIRS` for fonts, managed-venv `pypdfium2_raw` for pdfium, then classic FHS fixed paths. Successful HTML-renderer discovery is cached only while the executable exists; absence is re-probed so installing a browser can heal blocked HTML files without restarting. HTML capture drives the isolated headless browser over an ephemeral loopback-only DevTools endpoint rather than Chromium's unreliable one-shot `--screenshot` handler; outbound browser traffic remains routed to the dead proxy. Managed-venv PDFium candidates are canonicalized before `dlopen` because hardened macOS processes reject relative library paths. Desktop supplies its separately pinned, bundled PDFium through the existing `PDFIUM_PATH`-templated `jobs.pdfium` setting; on macOS Tauri installs and signs the loadable copy in `Contents/Frameworks` for hardened-runtime library validation. Venv `nodejs-wheel` / `static-ffmpeg` binaries are used only when they actually spawn successfully (skips NixOS stub-ld failures so system/PATH tools win).
- Setup: `panoptikon setup` always re-syncs unless `--if-needed` (skip when the managed venv is complete, the lockfile hash matches, and — with an explicit `--accelerator` — the sentinel's installed extra matches; for idempotent service restarts). `--force` rebuilds the venv and ignores `--if-needed`.
  Under the setup lock, atomically mark every sync pending before uv can
  mutate the managed venv. Preserve the last completed `extra=` and resume
  `pending_extra=` under implicit `auto`. Only publish the completion hash
  after a successful sync against an unchanged lock. Put the old sentinel
  back when a same-build sync fails before changing a package. Existing interpreters
  with a missing or pending sentinel need a locked `--reinstall` of the full
  selection because uv can leave valid metadata beside partial packages.
  Keep recovery in the managed venv. Reject linked package directories.
  A linked venv may be updated, but never deleted or recreated.
  Inspect duplicate torch, torchvision and torchaudio metadata before
  publishing completion. Python can select an obsolete empty directory
  first. Use only nonrecursive removal of empty locked duplicates beside
  a complete requested replacement. Keep ambiguous cases pending.
- Per-index settings retain their TOML comments and unknown keys across
  reordering. Match `job_settings` by group and inference ID, `cron_jobs`
  by inference ID. Changing an identity removes a row and adds a new one.
  `PUT /api/jobs/config` accepts repeated `remove_cron_jobs` query values
  for zero-based positions in the stored schedule. Validate the remaining
  typed list before writing. A mismatch returns 409. This lets two
  otherwise identical jobs retain different TOML annotations.
  The UI echoes the fresh GET's strong `ETag` as `If-Match` on queued
  writes. On a conflict, return 412 without retrying the stale save.
  Legacy clients can still omit the precondition. Serialize file updates
  within the gateway, leaving external editors outside that lock.
  A read-only gateway must neither create a missing per-index file on
  load nor accept a save through this API.
- Config writes: `panoptikon-config` owns lossless TOML/`.env` patching and atomic replacement. Per-index `SystemConfigStore::save` diffs the typed current/requested values into the original document; unchanged comments, order, unknown keys, literal spelling, and absent defaults survive. Desktop uses the same layer for its preferences, Server TOML, file actions, and managed `.env`.
  - Keep nested headers with the correct array entry when writing policies.
    A new subtree must use positions from the destination document. Reparse
    the result in tests and check the values after enabling nearby examples.

Behavior (important)

- Policy selection: `[policies.match]` takes `hosts` (effective host: `Host`, optionally forwarded headers) and/or `endpoints` (listener endpoint names — physical, header-independent). Empty list = matches anything; both non-empty = AND; at least one must be non-empty. Policies are checked in config order, first match wins, so endpoint-scoped policies belong before broad host policies. The synthesized loopback inference self-call is validated against the primary ("default") endpoint.
- Desktop authority is policy-scoped in addition to managed-mode route mounting: every `/api/desktop/*` request requires the matched policy's `[policies.client] desktop = true`. A separate LAN endpoint can therefore use `allow_all` without inheriting secret reveal or Desktop configuration authority.
- Ruleset allowlisting applies to all API surface paths (`/api/*`, `/docs`, `/redoc`, `/openapi.json`).
- `.env` is loaded at startup for server settings. Inferio additionally reads it just in time before every worker spawn: ordinary Server/Inferio lets inherited env win, while Desktop-managed local inference lets its explicit managed `.env` win. Declared external inputs are validated and explicitly set/removed on the child, so inference changes never require a Panoptikon restart. Desktop external-input management reads the in-process local registry directly (never the possibly remote primary upstream); empty edits keep existing values and only the explicit remove operation deletes them. Remote additive endpoint compatibility ignores only a 404—other discovery failures remain errors.
- On Windows, the gateway sets the executable stack size via linker flags
  (`/STACK:8388608` for MSVC, `--stack,8388608` for GNU) to avoid startup stack
  overflows on the default main thread stack; Tokio worker threads are also
  configured with 8MB stacks.
- File descriptors (`rlimit.rs`): `main` raises the soft `RLIMIT_NOFILE` to the hard limit before the runtime exists (Unix only; failure is logged, never fatal), so every thread and spawned child inherits it, and `jobs/extraction.rs` caps its in-flight unit window at `(soft_nofile - FD_RESERVE) / FDS_PER_IN_FLIGHT_ITEM` because a local predict costs two sockets in this one process.
- `upstreams.api.local = true` means the gateway owns the databases outright: it serves the full API locally (including `/api/jobs/*` and `/api/db/create`), runs the cron scheduler, and runs startup migrations across all on-disk DBs in `data_folder` (skipped when `readonly = true`, matching Python's READONLY). Do not run the Python server's cron against the same `data_folder` in this mode — it would double-schedule extraction jobs.
- On the first SIGINT or SIGTERM, `shutdown.rs` closes local inference
  admission immediately and starts the worker drain. Stop scheduling work,
  cancel the running job, drop queued jobs, drain output batches and flush
  the index writers. Give this coordination phase up to 10 seconds. Join
  workers after the flush with an absolute deadline of 18 seconds from the
  first signal. The hard exit is at 20 seconds or on a second signal.
  Linux workers use a pidfd guard for helpers in their own process group
  when available. Skip it under a PID 1 gateway to avoid unreaped guards.
  Detached process groups and forced-exit scratch cleanup remain outside
  this coverage.
- On glibc, `accelerator_env.rs` defaults each CPU worker malloc threshold
  (`MALLOC_MMAP_THRESHOLD_` and `MALLOC_TRIM_THRESHOLD_`) to 16 MiB
  (16777216 bytes). Respect each operator override separately. Lowering
  both to 131072 bytes reduced peak RSS but slowed docTR and OpenCLIP.
  Compare rising and falling batch sizes with separate local profiles
  for each setting. The calibration key omits allocator settings.
  CUDA and ROCm workers use a separate arena limit. On discrete GPUs
  `memory.defers_heap_trim` allows host buffer reuse after the first batch.
  Trim on a failed prediction, a `trim` request or one second after the last
  prediction reply. Only a prediction restarts the timer. A grant can
  count released pages as resident if a trim races the orchestrator's RSS
  reading. Include `memory.take_trimmed_heap_mb()` in the next host check.
- Desktop supervision: the hidden `--desktop-managed` flag enables parent
  control over stdin (`shutdown` or EOF use the normal graceful path), exposes
  policy-scoped `desktop_managed` in client config (only when that policy's
  client table opts into `desktop = true`), and admits the local-only
  `GET /api/desktop/setup-status`, folder/continuous-validation, and setup-completion
  routes. Readiness evaluates only the
  policy-resolved default index database and reports it ready when a currently
  included folder has a matching `file_scans` row; no separate onboarding
  marker is stored. Folder validation normalizes staged paths without saving
  them; continuous whitelist validation also enforces the staged full-scan
  include/exclude scope. Completion saves file types, both folder lists, the
  staged continuous-scan configuration, the cron model list, and its routine
  schedule; the stored schedule must remain valid even while the routine is
  disabled. It atomically queues an initial folder update followed by the
  selected models; later cron/manual runs use a full rescan instead. Schedule
  preview parses staged cron strings without saving them. Serving processes take an
  advisory `<root>/runtime/server.lock`; lock contention is a clear startup
  error. Ordinary foreground/Server behavior is unchanged.
  Managed bundled invocation materializes missing embedded Desktop configs
  even though `--config` is explicit; files remain create-once/user-owned.
  Its captured console stream is emitted without ANSI styling.
  Desktop also supplies a per-run authenticated loopback shell bridge through
  inherited `PANOPTIKON_DESKTOP_BRIDGE_URL` and
  `PANOPTIKON_DESKTOP_BRIDGE_TOKEN`. Only policies with
  `[policies.client].desktop = true` receive `desktop_shell_available` and may
  use the narrow update status/open/snooze/dismiss routes; the browser never
  receives the bridge token or raw updater capabilities. The bridge URL is
  accepted only as a literal loopback HTTP address with an explicit port;
  bridge requests bypass system proxies and refuse redirects so the bearer
  token cannot leave the process-local channel. Browser mutations require a loopback/`localhost`
  request `Host`, an HTTP `Origin` matching that host, and
  `Sec-Fetch-Site: same-origin` when Fetch Metadata is present; the host
  restriction also blocks DNS rebinding. Snooze and dismissal both carry the
  version the tab displayed; Desktop rejects stale actions after the available
  version changes.
- The supervised production UI receives `PANOPTIKON_API_URL` at build/start
  from the effective gateway listener, so server-rendered UI routes follow
  non-default ports (including the isolated Desktop Dev profile).
- File actions and Relay: `[open]` supports direct `file_program`/
  `folder_program` plus argument arrays, while the older `*_command` shell
  templates remain supported. The Desktop control edits this configuration
  for its managed server. Desktop's loopback Relay service is enabled by
  default; an explicit `enabled = false` in its Relay settings remains an
  opt-out. Policy client key `relay_enabled` defaults true;
  false means the UI must not load or run Relay discovery at all. Pairing
  credentials and bounded operations live in
  `<data_folder>/relay-pairings.json` (owner-only mode on Unix), keyed by
  policy and stable Relay ID. Unfinished operations expire after ten minutes
  and are capped at 256 globally/64 per policy; completed pairings are capped
  at 4,096 globally/2,048 per policy. Browsers retrieve credentials and resume
  operations through one application-wide discovery query;
  `/api/relay/pairings/*` never executes a file action. Relay retains approved
  operations until browser acknowledgement and mapping-blocked actions by
  action ID so Desktop can save a new root and resume them automatically.
- Logging (`logging.rs`): console plus append-mode file, default `<data_folder>/panoptikon.log`; `[logging].file` overrides (empty string disables), `[logging].level` sets the level, `RUST_LOG` wins when set. Routine policy/proxy request-completion events are `DEBUG`; policy denials remain `WARN`, and proxy preparation/transport failures remain `ERROR`, so the default `INFO` level is operational rather than an access log. Config-file string values support env templating (`${VAR}` / `${VAR:-default}`, see `env_template.rs`); global keys reach settings-less code via `config::runtime()` (installed once in main; tests default it to a shared temp root).
- Inference upstreams are configured as an array; the first entry is the proxy + metadata target and may be marked `use_for_jobs = false` to keep it search-only. Extraction jobs only use endpoints with `use_for_jobs = true`. With `[inference_local].enabled = true` the `/api/inference/*` routes are served in-process instead of proxied (see the inferio orchestrator section), and an empty `upstreams.inference` synthesizes a loopback self entry so the gateway's own clients keep working.
- DB param enforcement:
  - Enforces `index_db` and `user_data_db` for DB-aware routes.
  - Strips DB params for `/api/inference/*`, `/api/db`, and `/api/db/create`.
  - Applies allowlists + tenant prefix rewriting via `tenant_prefix_template`.
  - Applies `tenant_default` when present; defaults must be in allowlist.
  - Sanitizes DB names + usernames; unsafe usernames are hashed.
- `/api/db` response filtering:
  - Only allowed DBs are returned.
  - Tenant-prefixed DB names are stripped before returning.
  - `current` values reflect policy defaults (tenant-aware).
- Local DB access:
  - Local handlers use a shared extractor to read `index_db`/`user_data_db` query params.
  - Read-only connections attach `storage` and `user_data` databases, mirroring Python behavior.
  - User-data write handlers open a read-write connection so bookmarks can be updated.
  - Index DB write connections (writer actors) attach `storage` only; `user_data` is not attached for write transactions.
  - SQLite extensions (sqlite-vec) are registered via the bundled Rust crate.
- Index DB writer actors:
  - All Index DB writes are serialized through a per-DB writer actor.
  - Writers open short-lived write transactions and keep a cached connection with a 5-minute idle timeout.
  - A supervisor actor spawns writers on demand and runs 5-minute health checks (index/storage file existence + index/storage read-only ping).
- Job system:
  - `/api/jobs/*` is implemented locally whenever `upstreams.api.local = true`.
  - A global `JobQueueActor` keeps an in-memory queue and running job state; a `JobRunnerActor` executes one job at a time.
  - Job completion flows through a watcher task: it observes the job task ending (return, error, panic, or abort) and sends `JobCompleted` to the runner, which clears its busy state before forwarding `RunnerFinished` to the queue. This ordering means the queue's next `RunJob` can never hit a stale busy state, and a panicking job cannot wedge the queue.
  - Cancellation aborts the job task; extraction item tasks live in a `JoinSet` owned by that task, so they are aborted with it instead of continuing to run and write. Continuous-scan pause/resume uses `JobPauseGuard` (Drop-based), so a cancelled or panicking job cannot leave a DB's continuous scan paused.
  - File scan jobs (`folder_rescan`, `folder_update`) run through `FileScanService` and the index writer actor for writes.
  - Full scans, backfills and watch jobs share `SCAN_IMAGE_BYTES`. Reserve
    two rasters for the original image, including a possible orientation copy,
    before decoding. Keep the reservation with the source pixels. The FIFO
    budget is four dispatch windows (about 1/8 of detected RAM, up to
    4 GiB), independent of prediction and extraction. An oversized image
    takes the entire budget. Keep the decoder's per-image limit in force.
    Keep the file open while queued, discard the probe decoder, then
    recheck the admitted decoder's raster size before allocation. If an
    in-place edit outgrows the permit, report a transient I/O failure.
  - Empty included folders are accepted only when the selected index DB has no indexed file rows beneath them. If rows exist, full scans and continuous-watch startup reject the empty root to protect against a temporarily unavailable drive or network share.
  - Data extraction jobs stream items concurrently and serialize all DB writes through the index writer actor. Job `batch_size` is a **user cap only** (`Option`, `None` = auto), and the two meanings the number carried before auto are decoupled (docs/batch-calibration-design.md, "Batch size UX"): core-side request sizing is the `REQUEST_UNIT_BUDGET` constant (extraction.rs) — the shared unit semaphore and the per-request chunk size, so an item with more work units than the budget (e.g. a many-page PDF) is still split into sequential requests whose outputs concatenate in order — while the cap is forwarded verbatim as `max_batch` and only bounds the GPU batches the inference side forms. A capped job chunks at `min(cap, REQUEST_UNIT_BUDGET)`, which only keeps a single request from carrying more items than the far side may process at once; it is not a batch-alignment guarantee (a merged window can still straddle the cap when the cap exceeds the budget, and the worker's packer is what enforces the cap on every batch it forms). The registry's `default_batch_size` takes no part in cap resolution (chain: explicit request value → per-ID `job_settings` → group `job_settings` → auto); its remaining role is the window size on inferio's unpriced path, when no grant can be priced (`unpriced_window_items`, then `[inference_local].default_max_batch`); the first-touch seed is `metadata.cost.seed_units`. A stored `0` is "unset" at every step, so a per-ID `0` no longer overrides a group cap. Cron rows resolve through the same chain: a row with no `batch_size` picks up the per-ID, then the group `job_settings` cap exactly as an interactive request does. `data_log.batch_size` is NOT NULL, so auto logs as 0.
  - `POST /api/jobs/data/extraction` validates models and resolves the effective cap/`threshold` at enqueue time (mirrors Python): a bad inference ID fails the request, and queue status shows the resolved values — including "no cap", which is queued as `None` rather than materialized into a number.
  - CLAP checkpoints expect 48 kHz. Earlier releases sent 16 kHz audio
    under the same setter IDs. On the first writable upgrade, warn for
    indexes with existing CLAP audio embeddings. Keep data and schedules
    intact. Rebuilding requires a queued deletion before extraction for
    each affected model and database. For `impl_class = "clap"` using
    `audio_tracks`, the registry fills in a missing decoder rate per ID
    and rejects conflicts with the model's rate, including at spawn
    when expanding templated values. Check the effective metadata across
    every endpoint before re-extraction.
  - The one-time batch-auto migration (`db::batch_auto`, stamp table from `migrations/index/20260903120000_batch_auto_stamp.sql`) is selective: in each index DB's `config.toml` it removes a `job_settings[].default_batch_size` or `cron_jobs[].batch_size` equal to the default that row had before the upgrade, and keeps every other positive number as a max-batch cap at the same scope (nonpositive numbers are removed as unset). Before the upgrade nothing recorded who chose a stored number: the setup wizard and the Scan page wrote the registry default, and scheduling from Scan copied the group's number into the cron entry. Each row is compared on its own against `LEGACY_GROUPS`, frozen from the built-in registries of v0.1.0–v0.1.10 (4 for florence2, vlm and whisper; 5 for tagmatch; 64 for tags, doctr, textembed, clip, tclip and clap; no per-id override in any release) — never the live registry, current defaults or the user's other rows. The group of a per-id row or cron entry is the part of the inference id before the first slash; a custom group, an id no release shipped, or a per-id row whose prefix is not its own group has no known default and keeps its number. Effective cap after the migration: a positive request/cron number, else the per-id setting, else the group setting, else Auto (`jobs::extraction::resolve_job_defaults`), so a removed cron default inherits any retained model or group cap, which may be higher than the job's old limit. It hooks `migrate_path` for `DbKind::Index` only, so it covers both the per-DB open/create path and the startup sweep, including a freshly created DB: one with no `config.toml` is stamped without seeding a file (the decision comes from a direct read, since `SystemConfigStore::load` would seed it), while a restored `config.toml` beside a new DB is migrated like an upgrade. It rewrites the config *before* inserting the stamp row (a crash in between re-runs harmlessly) and stamps *anyway* — after a warning naming the file and saying that every stored number, old defaults included, now acts as a cap — when the config file is itself a symlink or cannot be read, parsed or written, because a retry that lands after the user entered a new cap would delete it. Removed and kept numbers are logged at INFO. A stamped DB is never migrated again, so a cap entered after the upgrade survives even when it equals an old default. It is a no-op in read-only mode, so a read-only process cannot consume the one-shot.
  - Threshold semantics mirror Python: a zero threshold anywhere in the chain (request, job settings) means "unset" and falls back to the model default; a still-unset/zero final value is omitted from inference payloads so the server-side fallback (e.g. mcut for taggers) applies.
  - Extraction input handlers render PDFs natively via the shared pdfium binding (all pages, 2x scale) and HTML via the shared headless-browser screenshot path — the same code the scan pipeline uses for thumbnails. Render failures fail the item and never write a placeholder, but they are classified and recorded now rather than retried on every cron run forever: a missing backend is `blocked` (self-heals when the dependency appears), a document the backend itself rejected is `input` at the two-attempt threshold.
  - Image inputs get a header-level readability check before upload (mirrors Python `is_image_readable`); unreadable files fail the item instead of reaching the inference server where they could fail a coalesced batch. Deliberately only a header parse: PIL (with truncated images enabled) is the arbiter of still images, and a full decode here would make the gateway stricter than the consumer.
  - Failed media (`docs/failed-media-retry-design.md`, implemented 2026-08-01). Every failure is classified into one `ApiErrorKind`: `transient` (I/O, worker death, server down — never recorded, the item simply fails this run), `input` (the pipeline's own decoder rejected the payload), `blocked` (a missing external dependency, carrying its `blocker`), `resource` (the item exceeds this machine's limits). Persistent classes go into one of three ledgers — `item_extraction_errors` (index.db, keyed (item, setter)), `scan_errors` (index.db, keyed path, with `(last_modified, file_size)` as the retry key), `visual_attempts` (storage.db, keyed (sha256, kind)) — each carrying a `skip_after` confirmation threshold: 1 for a verdict on bytes the gateway had already read, 2 for an external tool that did its own file I/O, where a mount hiccup and a corrupt file are indistinguishable and `attempts` (incremented at most once per run) must reach the threshold before anything is skipped. Nothing expires on a timer: rows die on a content change, on a successful pass, when a missing dependency reappears, or by a shipped retry directive — an ordinary data-only migration named `*_retry_<slug>.sql` whose `WHERE` clause targets class/stage/mime/blocker/setter.
  - Extraction side: `process_item` failures upsert the ledger and count as `input_errors` in the job counters; a *failed ledger write* counts as systemic instead, so a DB outage can never soft-complete as "all corrupt media". The work query gains an internal `NOT FailedFor { setter, min_attempts_reached }` anti-join (a first-class PQL element) so active rows drop out of selection. Job completion is a pure classifier: any success completes normally, all-failed-and-all-input completes with a warning, all-failed with anything non-input hard-fails with the existing inference-server error. `data_log.input_errors` splits the per-job count. Worker responses may carry per-item typed error slots (`docs/inferio-worker-protocol.md`), which is what makes PIL the image arbiter and stops one bad file poisoning a coalesced batch; a merged multi-unit chunk that fails is re-submitted unit by unit once. Worker-reported input errors for text-entity models stay transient (the ledger keys on the item, not the data row).
  - Scan side: at the start of every root the walker preloads that root's `scan_errors` rows into a map (one full read of a table that is a handful of rows by design, scoped to the root in Rust because containment and case-fold rules cannot be expressed as an index range; empty for essentially every scan), skips a path whose row is active and whose stat still matches, keeps skipped paths out of unavailable-marking, deletes the row when the path processes successfully, and sweeps rows the walk never reached — deferring the sweep entirely when a directory could not be read. The continuous scan uses the same table through one point lookup per event plus a session cache of failed stats. The scan's two-tier policy is uniform across types except intentionally opt-in HTML: ordinary **metadata** failures mean not indexed (`mime`, `metadata`, `header` rows), ordinary **visuals** failures mean indexed without visuals (`visual_attempts` markers), but an HTML file is useful only with its rendered page, so no renderer or any failed first screenshot prevents insertion; persistent failures are promoted to metadata-stage scan failures. Existing HTML items are not removed merely because a browser later disappears. Images follow the ordinary split because the fused decode was un-fused — the metadata phase parses only the header (dimensions, and the same check extraction makes), the full decode happens in the visuals phase, and a `decode` row is therefore *audit-only*: it never suppresses a re-attempt and is not spent by its own file's success, since that file now indexes on every scan.
  - Both scan-side tables auto-heal `blocked` rows in one pass at scan start, probing only the distinct blockers actually present. HTML renderer absence is not negatively cached, so a newly installed browser can clear waiting HTML rows on the next scan without a gateway restart; other backend cache lifetimes retain their own behavior. Extraction jobs use the same blocker probes for their ledger.
  - Audit surface: `GET /api/jobs/data/failures` and `GET /api/jobs/scan/failures` (filterable by setter/class/stage/mime prefix, paginated, each response carrying the unpaginated total), surfaced as the job page's "Failed files" card. `visual_attempts` has no endpoint yet — a visuals failure is visible only through the `scan_errors` audit row images write and through the logs.
  - Sliced image inputs are re-encoded in their source format (PNG stays PNG with alpha; unknown formats fall back to PNG); JPEG slices keep the quality-85 encoder. PDF pages and HTML screenshots are sliced using their own rendered dimensions, other frames use the item's stored dimensions.
  - Extraction still images (`image_frames` and `md5_image`, excluding
    GIFs) reserve the job's intermediate bytes before reading. Keep the
    loader slot until the byte charge is final. A slice takes the whole
    budget while preparing. Never wait for more bytes while holding a
    partial charge. Release the source and reservation first, then retry
    once on the same handle. Keep the charge with the blocking task and
    then the shared upload bytes, including retries and cancelled bodies.
    Other loaders still charge after preparation. Oversized singletons
    and codec scratch can exceed the budget.
  - Tag output text entries keep Python's ordering: namespaces in first-appearance order, tags confidence-sorted within each namespace. Empty `metadata` objects produce no metadata text entry.
  - `data_log` start and end times use the same local-time format (`db::extraction_write::current_iso_timestamp`), and incomplete-job cleanup runs before the remaining count so `[jobs].atomic_extraction_jobs` cleanup is reflected in it.
  - File scan jobs honor `filescan_filter` (PQL `Match`) during stage-1/2 file filtering and apply `job_filters` entries that include `file_scan` after scans to delete files that violate the rules.
  - Queue status lists the running job first with `running=true`, followed by queued jobs, and includes a bounded process-local `outcomes` list for the 256 most recent completed, failed, or cancelled jobs. Desktop setup uses those outcomes to distinguish successful completion from failure instead of inferring it from queue disappearance.
  - Queue cancel can target queued jobs and the running job (best-effort cancellation). Both cancel routes take `run_maintenance` (default true); `false` suppresses only the deferred-maintenance job that *this* cancel's boundary would synthesize — the owed flags survive for the next boundary.
  - Per-DB maintenance (optional VACUUM, tag recount, ANALYZE, WAL checkpoint) is deferred to the job boundary instead of running inside every job. Jobs report a `ChangeSummary { wrote_data, deleted_data, tags_changed }`; the queue ORs it into `owed[index_db]` (`merge_owed` derives `tags_changed` from `deleted_data`, since deletions cascade into `tags_items`). A job that ends without reporting (cancelled, panicked, failed) is assumed pessimistically to have written, and to have deleted when its type cascades deletes (folder rescan/update, data deletion, job-data deletion); `vector_quant_reconcile` is exempt from the pessimistic rule entirely (it writes only quant tables and never owed maintenance). A long job that commits deletions before it can fail — an extraction job's embedded folder resync — reports them mid-flight with `queue::record_owed_now`, so the debt outlives a later failure or cancel. When a job leaves the running slot and no queued or running job targets its DB, the actor synthesizes a `db_maintenance` job at the *back* of the queue and clears the owed flags — visible in queue status, cancellable, and serialized like any other job. Back, not front: maintenance can run for minutes (VACUUM, and a recount that scales with `tags_items`), so at the front it would stall the GPU pipeline mid-drain and outlive the 60 s batch-model TTL; at the back it accumulates at the tail and runs after the last extraction. A drained queue starts it immediately either way. The skip-over-maintenance rule in `next_batch_setter` is kept as belt-and-braces. Cancelling it does not re-own its flags. Owed flags die with the process (the queue is not persistent); shutdown never synthesizes.
  - `db_maintenance` jobs never fail: step failures are logged, matching the contract the in-job maintenance pass always had. Their `metadata` is the owed-flag list (any of `wrote_data`, `deleted_data`, `tags_changed`), which is also what tells the job whether it may VACUUM and whether it must recount.
  - The tag recount is gated; ANALYZE and the WAL checkpoint still run whenever a maintenance job runs. It runs when the owed `tags_changed` flag is set **or** the DB's durable tags-dirty marker is set (`maintenance_state.tags_dirty`, one row, migration `20260728120000_maintenance_state.sql`, seeded dirty so an upgraded database recounts once). The marker exists because jobs are not atomic: a shutdown mid-tagging job has already committed tags that no surviving in-memory flag remembers. It is set inside the same transaction as the write that dirties the counts, by **every** writer handler that can remove rows the counts depend on: `WriteOutputs` (the first group of a writer session carrying a non-empty tag unit — latched in writer state so later groups cost nothing; a rolled-back group does not latch, and the per-item re-run marks with the first item that commits; a respawned writer pays one redundant upsert, and `write_placeholder`'s empty write never marks), `DeleteItemIfOrphan`, `DeleteItemsWithoutFiles`, `DeleteJobData`, `DeleteSetterData` and `RemoveIncompleteJobs` — each only when it actually deleted something. File-only and blob-only deletions (`DeleteFileByPath`, `DeleteUnavailableFiles`, `DeleteFilesNotAllowed`, the folder deletions, `DeleteOrphanedFrames`/`Thumbnails`) never touch `tags_items` and do not mark. On top of that the boundary casts `MarkTagsDirty` when owed `tags_changed` first flips true — a backstop for the pessimistic flags of a job that ended without reporting; it is skipped when that same boundary schedules a pass that will recount anyway, and the `Shutdown` handler writes it *awaited* (2 s timeout) instead of detached, since a task spawned as the runtime tears down is usually never polled. Only a successful `RecountTagItems` clears it, in the same transaction as the rebuild, and that also resets the writer latch. A failed marker read recounts (the pre-gate behavior).
  - `POST /api/jobs/maintenance` enqueues a `db_maintenance` job with every flag set for the selected DB (202 + `JobModel`), at the back of the queue like all maintenance, and clears that DB's owed flags exactly as synthesis does (an all-flag pass covers them; leaving them set would make its own boundary schedule a second full pass). A maintenance job already *queued* for the DB is upgraded in place to all flags and returned instead of adding a second one — a pass the boundary synthesized with only `wrote_data` would not recount, which is what the request asked for. 409 only when one is already *running*, since its flags were read when it started. It reaches the queue through a dedicated `EnqueueMaintenance` actor message, not through `JobRequest` — synthesis and its owed-flag bookkeeping remain the only other way a maintenance job can exist.
  - VACUUM is additionally gated on measured free pages: `PRAGMA freelist_count` / `page_count` on both `main` and the attached `storage` database; it runs only when either has `>=10%` free pages **and** at least 2,500 of them, or at least 250,000 free pages regardless of ratio (~1 GB at 4 KiB pages). The ratio is the primary signal — a bare absolute floor would fire on every deleting job once the database is large. A failed measurement vacuums (the pre-gate behavior). The same gate applies to the continuous scan's periodic maintenance.
  - Batch models survive between extraction jobs. Extraction jobs no longer unload at the end; they report the setter they loaded (`JobSuccess.loaded_model`, `None` on the no-data early return) and the queue tracks it as `batch_loaded` — exact, because batch loads use `lru_size = 1` under cache key `batch`, so loading one setter evicts the previous. At every boundary the queue finds the first queued `data_extraction` job, skipping over synthesized `db_maintenance` jobs **only** (any other job type ends the run — a scan can take hours and the model should not hold VRAM through it), and unloads unless that job's `metadata` matches `batch_loaded`; an empty queue always unloads. The unload is fire-and-forget (`tokio::spawn`), never blocking the actor on an HTTP call, but it is **generation-guarded**: loads run under a shared batch slot (`extraction::lock_batch_slot`) that bumps a load generation, and a spawned unload captures that generation and aborts if a newer load has taken the slot — without it a late unload could land after the next job loaded the same setter and fail everything queued on that dispatcher. An extraction job that ends without reporting (cancel, failure, panic) is assumed to have loaded its `metadata` setter (`setter_name == inference_id == metadata`), so the cancel path gains an explicit unload it never had. Shutdown unloads the cancelled job's model too, awaited with a 2 s timeout instead of detached (a task spawned as the runtime tears down is usually never polled). Every path that loses the call still falls back to the inferio TTL sweep (60 s TTL, 10 s sweeper), which has always been the real guarantee here.
  - Cron jobs are fully ported (`jobs/cron.rs`): a scheduler actor ticks every minute over all index DBs, evaluating each DB's `cron_schedule` (croner, croniter-compatible 5-field patterns, local time) with Python's semantics — config re-read every tick, a changed string recomputes the next fire from now, no catch-up for missed runs (deliberate: startup must never kick off a GPU-heavy run on its own). The scheduler starts whenever `upstreams.api.local = true`.
  - `run_cronjob` (shared by the scheduler and the manual trigger, which deliberately ignores `enable_cron_job`) enqueues a folder rescan first, then extraction jobs ordered items/files-targeting models before derived-data models; all tagged `cronjob`. The batch is enqueued atomically and skipped while a previous cronjob for that DB is queued/running (dedup lives inside the queue actor to avoid check-then-enqueue races). A model unknown to the inference server is skipped; if the metadata fetch itself fails, jobs are enqueued unordered instead of consuming the slot (deliberate improvement over Python).
  - A scheduler tick runs in two passes: every DB's schedule is ticked first, then all DBs that fired in that tick are built and enqueued as **one** merged batch (inference metadata is fetched once per tick, not once per DB). `merge_cron_batches` is a stable sort on `(phase, setter first appearance within that phase)` where phase is scan / source-model / derived-model, so same-setter jobs from different DBs come out adjacent and reuse the loaded batch model, while each DB's dependencies — which are entirely expressed by the phase — still hold. Two jobs of one DB in the same phase have no ordering requirement, so setter grouping may interleave them with another DB's. Reordering only ever happens inside a single enqueue; already-queued jobs are never touched. Staggered cron times land in different ticks and do not merge. One enqueue call covers all fired DBs, so a queue-unavailable error costs all of them the slot their schedule already consumed (both error sources are global anyway).
  - When the inference metadata fetch fails, models get a fourth phase, `Unknown`, which sorts after the scans and is ranked by (batch, position) rather than by setter: the DBs' blocks are **concatenated**, each keeping its config order, and no setter grouping happens. Without a classification the phase carries no dependency information, so grouping could otherwise run one DB's derived model before the source model that feeds it — the price is losing cross-DB model reuse in exactly the tick where it cannot be proven safe. Nothing is dropped; extraction jobs re-resolve metadata when they run.
  - Batch dedup (`EnqueueBatch.dedups`) is evaluated per index DB: a conflicting entry drops only that DB's requests and names it in `skipped_dbs`; the rest of the batch still enqueues atomically. One stale cronjob therefore cannot hold back the other DBs in a merged tick. `CronRunOutcome::Skipped` is "this DB is in `skipped_dbs`"; single-DB callers (manual trigger, desktop wizard, vector-quant reconcile) pass one dedup and read it that way.
  - `PUT /api/jobs/config` rejects unparseable `cron_schedule` strings with 400 (Python accepts them and fails silently in the ticker). `GET /api/jobs/cronjob/schedule` (additive, not in Python) reports enabled/valid/next_run/last_run.
  - Embedding-model preload (`preload_embedding_models`) runs on the same minute tick, mirroring Python: existing text-embedding/clip setters (excluding `tclip/`) are kept loaded under cache key `preload[<index_db>]` with 1h TTL and renewal ~2 minutes before expiry; disabling clears the inference cache once.
  - System config parses `job_filters` and `filescan_filter` as PQL objects; invalid PQL in config fails to load (mirrors Python).
- Desktop accelerator setup uses the bundled control window only. Its
  revision-checked save restarts the same sidecar with a one-shot
  `--desktop-setup-accelerator` argument. Recheck the effective selection
  and managed-interpreter policy under the Server root lock. Explicit Auto
  re-probes even with a complete sentinel. Never infer re-setup from a
  saved choice or synthesize an HSA override. Desktop reports the backend
  after setup. Its update status may include `accelerator_notice` and the
  same-origin POST to `/api/desktop/accelerator-setting/open` only opens
  the native control. Keep the Desktop platform choices aligned with setup.
- Accelerator report (`panoptikon/src/accelerator_report.rs`): at server and
  `inferio` startup (and via `panoptikon accelerator`) we always log the
  resolved inference **backend** (`cpu` / `cuda` / `rocm`, extensible) and any
  detected GPU names (with compute capability where nvidia-smi reports it).
  Backend priority: managed-venv sentinel → config/`auto` host probes. There
  is deliberately no separate env-var resolution path: `PANOPTIKON_ACCELERATOR`
  (Nix wrap, packagers) reaches the config value through the
  `${PANOPTIKON_ACCELERATOR:-auto}` template line in the shipped TOML, like
  every other env-bridged setting. GPU stacks
  are pluggable probes (NVIDIA + AMD/ROCm today; add Intel XPU etc. later).
  ROCm devices are the KFD topology's GPU nodes, named by ISA (`AMD
  gfx1100`). A GPU this process cannot open is marked so only on a ROCm
  backend, because opening can wake a suspended GPU. **CPU** backend is logged as using CPU (no warning).
  **MPS** is a GPU backend with no stack to probe: it names no device and,
  like CPU, never warns. A GPU backend that *has* a stack and no device name
  yields a **warning**, not a failure.
- HTTP/2 PING starts after 20 seconds of read inactivity on an active
  connection. The 30 seconds for an answer include waiting to send the
  PING. Keep JSON and file uploads in known-length chunks of at most
  16 KiB (`inferio_client::predict_part`). A peer can allow a DATA frame
  almost 16 MiB long and PING cannot interrupt it. The TCP send queue
  adds its own delay. Keep the 50-second silence bound and the separate
  endpoint health checks (30 seconds then two 10-second misses). Successful response heads
  count as progress while a proxy queues health checks. Health still needs
  reserved capacity when predictions take longer.
- Retries for HTTP 429, 502 and ordinary 503 responses use the bounded
  client backoff. Do not isolate individual inputs for these statuses.
  The per-item audit uses fixed local guidance on rate limits, proxy
  connection limits and queue timeouts. A 503 `load_cooldown` supplies a
  retry time. A job waits out up to 30 seconds, sends each item at most four
  times, then stops.
- A predict that receives HTTP 504 may still be running upstream. Keep the
  client's gateway timeout classification in sync with the endpoint pool and
  extraction. Skip failover and retries. Do not isolate individual inputs or treat
  the media as bad. Record a job failure so the next run can try again.
- Extraction skips per-input isolation for all failures eligible for a
  whole-item retry, including incomplete uploads and body-budget refusals.
  A 413 halves the chunk and resends both halves. A single input refused
  with the server's typed `request_too_large` is a `resource` verdict, on a
  direct request and during isolation alike. Any other 413 (a reverse
  proxy's body limit) is a job failure with a fixed local message naming
  the proxy limit: no ledger row, no re-queue, no resend in the same run.
  Per-item inference diagnostics omit upstream pages and request URLs.
  The Job Errors history identifier is `data_log.id` (`log_id`). Its
  `job_id` identifies the underlying `data_jobs` row and can differ.
- Read `db::job_failures::JobOutcomeSchema` for the index being queried.
  A read-only start skips migrations. Before the job-item-failures
  migration, derive outcomes from the existing log, return a null reason
  and serve empty per-item failure lists and counts of zero. Recheck the
  schema on each call so a later writable migration takes effect.
- Reap completed item tasks throughout extraction and check task errors
  before classifying the job. On cancellation the runner joins the item
  tasks, drains that index's output batcher, updates progress and sweeps
  unfinished jobs before releasing the queue. A late cancellation must
  preserve a completed result. Retire the crash marker before handing the
  queue to a successor.
- Under the exclusive root lock, writable local API startup recovers
  `runtime/active-extraction.json` after migrations. Publish it atomically
  after the initial log commit. Use only a discovered index name to open
  an existing database. Match its UUID, job id, start time, unfinished
  `data_jobs` row and unset outcome. Stamp only that record cancelled and
  recount committed files. Preserve the last progress time. The ordinary
  next-job sweep still owns atomic rollback. Never sweep all unfinished
  jobs on startup or infer ownership from the in-memory queue.
- When an implementation recovers from an allocation failure and reports
  smaller chunks, keep that item cap for the rest of the worker window.
  The ledger receives the negative sample at settlement. Do not persist
  the worker cap as a shape ceiling.
- A possible kill with host RAM booked on a discrete GPU stores the reduced
  limit alongside local RAM evidence. A matching restart begins the clean
  window count again. Keep the reduced limit through a tentative doubling
  and remove it only after confirmation. Preserve the measured anchor and
  working size. A sibling's ordinary fit update cannot clear the limit.
- Resolve `metadata.accelerators` on the model before its group. If it
  omits the host accelerator, default to the CPU only when listed. Respect
  explicit pins. Whisper runs on CUDA or CPU. A non-scaling CTranslate2
  worker may report verified CUDA residency through `nvml_process` with
  zero seed and budget. Keep it visible to other replicas without a grant.
- While a competing booking blocks even one unit, retry after 10, 25, 50,
  100 and 200 ms without holding host or device reservations, then run one
  input anyway. With no competing window, run it at once. Never fail an input
  or a load on a memory estimate. Six consecutive failures at the minimum
  under contention, three otherwise, trigger a temporary refusal.
- The temporary per-device refusal after repeated worker deaths or single-item
  host allocation failures uses the manager's bounded `cooldown_max`. Carry
  that duration into both errors. It applies independently of the exponential
  load cooldown's base. A zero maximum lets the next load try immediately.
- On CUDA and HIP, the worker probes fused grouped-query attention after
  pricing the model load. A failed probe, including an allocation failure,
  selects key/value expansion for that device and dtype. Retry inconclusive
  probes on the next load. Cache successful probes and kernel rejections.
- Accelerator env (`panoptikon/src/accelerator_env.rs`): workers get host
  HIP/HSA on `LD_LIBRARY_PATH` only when the **installed** accelerator is
  `rocm` — read from the setup sentinel's `extra=` line
  (`setup::installed_accelerator`), the ground truth for what `uv sync` put
  in the managed venv. Config-based resolution
  (`setup::effective_accelerator`) is only the fallback for user-managed
  interpreters and legacy venvs (no sentinel); explicit `cpu` never injects.
  Installed `cuda` gets its own `LD_LIBRARY_PATH` prepend instead: the spawn
  interpreter's `site-packages/nvidia/*/lib`, without which CTranslate2
  (`faster_whisper`) cannot find cuDNN 9 and `SIGABRT`s the worker on load —
  the loader reads that variable at process start, so the worker cannot set
  it for itself. Also sets MIOpen defaults when unset:
  `MIOPEN_FIND_MODE=FAST` and cache dirs under
  `$XDG_CACHE_HOME/panoptikon/miopen` (avoids EasyOCR/CRAFT stalls from
  GemmFwdRest workspace=0 solver search). `probe_after_setup` runs post-sync
  checks (ROCm torch HIP probe today; no-op otherwise).
- Inferio orchestrator (`panoptikon/src/inferio/`), the Rust port of the Python inference server: `registry.rs` parses the inference TOML registry into per-id spawn specs; `worker.rs` supervises `python -m inferio_worker` child processes speaking the framed-msgpack protocol (`docs/inferio-worker-protocol.md` v2) — handshake (worker *identity* only: `protocol_version=2` + `impl_class` + `impl_dirs`, no instantiation; a version echo != 2 is a fatal kill), optional `prewarm` (runs the impl's optional `prepare()` classmethod between handshake and configure; idempotent, errors per-request and non-fatal; uses the LOAD deadline since prepare exists to pay the slow imports early), `configure` (binds a concrete model: instantiates `impl_class(**config)`, exactly once, before load; errors are per-request and do NOT poison the worker), then load/predict/trim/ping/unload (unload valid in every state — a parked prewarmed worker exits 0 the same way; `trim` is the orchestrator-initiated `empty_cache()` for an idle resident whose retained allocator pool is squeezing a neighbour — valid in every state, never an error path on the worker side, fixed 60 s deadline **not** floored by the configured handshake deadline — freeing a multi-GB pool is a `cudaFree` per block, not the milliseconds an idle `empty_cache()` costs, while the handshake deadline is about spawn liveness — and it replies with a fresh memory sample so the ledger stops charging the released slack; a trim that dies fatally logs a `warn!` naming itself before the teardown, since nobody asked for it and the model's death would otherwise have no visible cause). `Worker::spawn` does handshake only; `Worker::spawn_configured` chains spawn+configure for the normal flow (what `manager.rs::spawn_model` uses). Lifecycle deadlines per the protocol doc (handshake deadline covers configure/ping; prewarm gets the load deadline), single outstanding request enforced via `&mut self`, stderr forwarded to tracing with a bounded tail attached to error reports, per-request `error` frames surfaced as downcastable `WorkerError` (worker survives), framing violations/timeouts/exits treated as fatal (worker killed + poisoned), and graceful stop via the unload → terminate → kill ladder. Workers sit under `kill_on_drop` plus the shared kill-on-close Job Object (`panoptikon/src/process_tree.rs`, extracted from `jobs/files.rs` and also used by the HTML-thumbnail browser path). **Every `die_with_parent`-armed spawn (worker, ffmpeg, `next start`, uv) goes through `process_tree::spawn_supervised{,_tokio}`, one dedicated thread that never exits** — Linux delivers `PR_SET_PDEATHSIG` when the *forking thread* exits, and tokio retires threads under us (multi-thread workers are blocking-pool threads; a `block_in_place` demotes one back into the pool, which reaps it after a 10 s idle keep-alive), so a worker forked on a demoted thread would be SIGKILLed by the kernel ~10 s later, mid-inference, with no traceback. The tokio flavour spawns inside the caller runtime's `Handle::enter()` so SIGCHLD reaping stays with the runtime that waits on the child. The demotion that triggered it is gone too: the ledger's load-path host probe (`refresh_external_for_load`) now `spawn_blocking`s and awaits the join instead of `block_in_place`, so **the gateway contains no `block_in_place` at all** — keep it that way, and if one is ever added, note that it retires the thread it runs on.
  - Extraction forwards a positive `remaining_items` estimate through predict
    and retries. Dispatch takes the largest estimate in the window and queue.
    Compare with 16 windows of requests before opening or resuming a trial.
    When opening, scale the current request count to the first trial size
    (twice the working size). Without a count use completed demand since
    the queue last ran dry.
    Keep the estimate out of memory accounting and Python worker frames.
  - In `ledger/ramp.rs`, keep exploration separate from changing the working
    size. A full comparison without a gain ends the opening shortcut. Before
    moving an established size up, require two visits to the fastest size,
    each bracketed by the working size, within the current comparison's
    window limit. Use comparable live grants in order. A grant issued before
    the previous side settled cannot prove a return, and stored rates cannot
    supply a visit. Keep this check on both paths through `keep_earned`.
  - Keep Linux host memory readings in cpu.rs and inferio_worker/memory.py
    aligned. Walk visible cgroup v2 ancestors from /proc/self/cgroup to the
    mount root. Take the smallest capacity and the smallest remaining room
    separately. A parent slice can have less room than a smaller scope.
    Subtract reclaimable file pages from usage at each level. Under strict
    overcommit (`vm/overcommit_memory` = 2, both values readable) also take
    `CommitLimit - Committed_AS`, saturating at zero; missing evidence keeps
    the physical/cgroup bound.
  - For scaling models on discrete cards with a CPU ledger, refresh host
    room and reserve both devices under one lock in ledger/load_reservations.rs.
    Each guard holds the larger of session load RSS and an estimate for
    staging (1536 MiB plus a positive measured or profiled GPU base, else
    3072 MiB total). A zero GPU footprint still needs a host claim. Keep
    CPU, MPS and APUs on their existing shared RAM path. End-of-load RSS
    can miss the peak. Keep the claim through spawn and release on refusal,
    cancellation or completion, including partial replica sets.
    With a numeric CUDA mask the card may only be identifiable after
    load. Reserve cold host RAM for each unresolved replica when CUDA
    devices are available for adoption: the cold floor, raised to the
    largest stored profile (base plus allowance) of any candidate card and
    to the model's observed load RSS. Leave the mask intact and defer
    the GPU claim until the worker reports its UUID.
  - Discrete GPU host RAM history is local to the exact calibration key,
    torch version and generator. Refit stored peaks with the current estimator.
    A new replica always supplies its own load RSS and live free RAM reading.
    The first window with a fitted RAM cost leaves 15% above its variable
    estimate when sizing against available RAM. Preserve the observed price
    for booking and the one-unit floor. Send the remaining fixed part
    (including startup) as `ram_fixed_mb` after applying the same resident
    credit as for `ram_mb`. The worker scales only the variable part when
    host RAM or Windows commit falls between admission and execution.
  - Keep the estimate for the largest input alongside the window total.
    Size device and host reservations for an input that must run alone,
    within their limits. Do not raise the worker's packing target for it.
  - A likely memory kill first halves the budget. A retry allows only one
    doubling until two full, clean windows succeed at that size. Keep shape,
    host and pressure limits independent. An ending trial can release sibling
    pools on the same device. On a discrete GPU below its reserve, ask a
    free replica to return cached blocks before draining the queue. Price
    the grant after its reply. When resuming with no window in flight
    and enough retained memory to trim, refresh stale discrete GPU readings
    before the pressure check. Respect probe backoff and check for cancelled
    requests after waiting. Debounce pressure requests separately so a
    recent trial release cannot delay the first response to a deficit.
  - On a CUDA GPU that fails a full allocation, a worker releases its pool
    before a batch larger than any since the last release only when free
    memory above `device_reserve_mb` is below the batch's price or unread.
    Otherwise keep the warm pool. After any release before a batch, send the
    host a sample taken after the release.
  - Qwen3-VL embedding uses sliced SDPA on MPS. Keep the keys intact and
    preserve the original causal offset and padding for each query slice.
    The limit covers attention scores only. Verify vision and mixed text
    batches when updating transformers. Pure text uses right padding in
    64-token steps to limit the number of Metal graphs retained by the
    worker. Keep the prompt, truncation and padding in `processed_tokens`
    aligned with the processor. For token windows on every device the
    worker takes the larger of that count and the byte estimate for
    admission, packing and measurements. Never let it fall below the byte
    estimate: a batch then never costs fewer units than in stored byte-unit
    fits (design doc, after "text epoch 5"). Pricing the same peak at a
    smaller number of units can make the next identical input look too
    expensive. Sentence-transformers models count the same way, once per
    window, and reuse the count in `predict`. Impls without the method keep
    the byte estimate. On the host reserve for a dense single input
    up to the configured token cap on every device. Keep the byte-based
    window target. Qwen3-VL wraps `process` in `run_with_oom_retry`
    off Metal only.
  - For discrete GPUs, `oom_class.host_ram` and `INFERENCE_OOM_HOST_RAM:`
    trigger a temporary item cap in `ledger/grants.rs`. Preserve independent
    GPU negatives. CPU, MPS and unified AMD devices price RAM directly.
    Keep worker and Rust allocator classification in sync.
  - On a granted MPS prediction, retire a worker only when a singleton
    allocator OOM leaves a retained pool above load and zero allocator
    room despite positive system free memory. Require the retry helper's
    exception and fresh frame telemetry. Settle the measured OOM, return
    transient slots for the attempted window without replay, and preserve
    the restart cap and temporary cooldown across loads. Only untouched
    queued requests go back for automatic resubmission.
  - On macOS, mark readings zeroed by paging even on CPU-only inventories.
    Reprobe before a load when possible. Keep the full estimate for admitted
    loads until the zero is replaced, and retain the known Metal weight check.
    Lower the recovery bound only for a full window at the bound (or the
    smaller size asked) that began paging. Count pool regrowth after a release.
  - On MPS derive the profile key from the Apple chip name before load.
    Refuse a known weight footprint only above the machine's capacity, never
    for what other apps hold: macOS can page those out.
    The bundled M3 Qwen rows include separate image and text fits for
    both sizes measured with sliced attention. Keep the four IDs separate.
    Extraction commits a whole item's outputs together. A transient slot
    leaves that item eligible for retry. Keep the specific reason in
    `job_failures`. The UI shows those rows under Failed Files → Job Errors,
    separately from media verdicts. A class filter omits that history.
    An item the worker died on and did not finish is counted in
    `worker_deaths`. The next job for the model runs those items last.
    Keep the model ID, required memory and available memory in the HTTP
    load error. The manager's classification context belongs in the log.
  - Before a positive cost fit exists, price repeat batches after all unit
    cuts. Keep the contention share for unknown growth. MPS peaks are
    sampled. Start the Metal pool at 4×. Beyond the largest qualifying
    pool measurement, keep that allowance on at least the greater of
    the fitted slope and the largest sampled batch's peak per unit.
    For growth also allow twice the driver pool per measured unit.
    Do not credit held Metal heaps toward unmeasured growth. Respect
    the pre-fit price even on an otherwise idle Mac.
    The CPU allocator keeps its own initial margin of 1.25.
    Zero growth above the load baseline cannot confirm a fit,
    including on import of an older profile. Keep the driver pool charged.
    ROCm sysfs snapshots use the Linux meminfo and cgroup reader even in
    fixture tests on other operating systems.
  - `manager.rs` ports the legacy Python `inferio/manager.py` (python-legacy branch) exactly (design doc §5): per-cache-key insertion-ordered LRU with `lru_size` enforced on load (oldest evicted first), cache-key refcounts (a model unloads only when its last reference disappears), TTL `>= 0` = now+ttl / negative = never, a sweeper task (config `sweep_interval`, Python: 10 s), and repeated load renewing TTL + LRU position (cron preload depends on this). Predict auto-loads, then pins the model via refcount for its duration (design §5 delta: overlapping predicts can't unpin each other) and restores the requested TTL afterwards. Deliberate deviations (documented in the module docs): failed loads never leave phantom `/cache` ids, `lru_size <= 0` refuses the load instead of leaking a process, explicit unload lets an in-flight batch finish, and the post-predict TTL restore doesn't re-run the full load path. Bookkeeping lives under a std mutex never held across await. **Loads take no host-wide lock**: a host-wide load lock would stall every in-flight predict on the host for the full duration of any load. A predict to a resident model now takes nothing but that std mutex; a load takes, in this order, a read guard on the shutdown barrier (`shutdown` write-locks it once, which is the only job the global lock did that was not serialization), that **model's own** load lock (no double load of one model, with a `state.models` re-check inside it making the whole thing a double-checked load), and one permit per distinct **GPU** from the admission gate (`max_concurrent_loads`, default 1 = what the global lock gave each GPU; permits taken in sorted key order, so a multi-GPU set cannot deadlock against another; a replica whose device key does not resolve takes the shared bucket *and* every GPU's permit, since the pin the ledger could not place is still handed to the backend). The lock ordering and its no-deadlock argument are in the `manager.rs` module docs. **Load-failure cooldown**: a load that costs a worker process and fails arms a per-model cooldown of `base x 2^(n-1)` capped at `max` (`load_failure_cooldown_secs` 2, `load_failure_cooldown_max_secs` 300 -> 2, 4, 8 ... 300), cleared by a successful load and pruned once expired for longer than the cap; while it is active, `predict` and `PUT /load` fail fast with 503 + `Retry-After` and a `{"kind": "load_cooldown"}` detail instead of spawning another worker, and the respawn-after-death loop is bounded by the same ladder. Failures resolved out of the registry before any process exists (unknown id, missing external input, broken TOML) are deliberately *not* counted, so a user who fixes the config can retry at once. Fatal worker death fails all queued requests, drops the model from all LRUs (generation-guarded), and the next predict respawns.
  - `dispatch.rs` implements dispatch-time batching (design §6) over a multi-replica WorkerSet (design §8, Phase 3): per model, a plain tokio task + mpsc queue owns N worker replicas serving ONE shared FIFO queue — free replicas sit in a pool, in-flight windows run as `JoinSet` tasks that return their replica to the pool, and whenever any replica is free the queue is drained into a window for it, merged FIFO against per-window `WindowBounds` (units, items, payload bytes) computed *per replica*, since replicas can sit on different GPUs with different headroom. On the **priced** path the unit bound is the ledger's `window_target_units` (admitted units × `WINDOW_DEPTH_MULTIPLIER`) there is normally no item bound at all — the worker's packing harness splits the window into GPU batches inside the grant, so the dispatcher does not size batches; the ledger's `Grant` (unit budget, MB, cost unit/aggregation, `user_cap_items`) rides the request frame. A request's explicit `max_batch` does add one, `cap × WINDOW_DEPTH_MULTIPLIER`, so a cap of 1 cannot turn a window sized for thousands of units into thousands of one-item batches (which would overflow the telemetry ring and run for minutes before the grant is re-evaluated). On the **unpriced** path (no GPU inventory, `none`-class cost, a ledger that refused the grant) there is no worker-side packer, so the dispatcher bounds the frame itself by item count: the request's explicit `max_batch`, else the model's registry `default_batch_size` (group overlaid by id), else the server default (`ManagerConfig::default_max_batch`, replaces `MAX_COMBINED_BATCH`). Either way a **user cap partitions rather than shrinks**: capped and cap-less requests are not merged into one window, so a cap-1 request never drags a whole window down to one item. Request *pickup* is strictly FIFO (windows are queue prefixes); completion order across replicas may differ (per-request oneshot replies). Oversized single requests are split into sequential sub-batches; a merged batch failing with a `WorkerError` falls back to per-request prediction on the same replica (port of `process_model.py::_batch_predict`).
    - WorkerSet shape comes from the registry TOML: per-id (group-inheritable like any config key) `config.devices = ["3", "7"]` → one replica per entry, pinned `CUDA_VISIBLE_DEVICES=devices[i]` at spawn (on a ROCm host the pin instead goes to `HIP_VISIBLE_DEVICES` as a HIP device index — device keys in `devices` are translated, non-numeric unresolvables are dropped; `gpu::pin_env_var`, docs/rocm-batch-calibration-parity.md "D2 (G2) — Pinning"); `config.replicas = N` alone → N replicas pinned `"0"`..`"N-1"`; neither → 1 replica, no pin. Both keys are stripped from spawn kwargs like `ray_config`; both given with mismatched lengths (or malformed values) is a registry *load* error. `spawn_model` spawns+handshakes+configures+loads all replicas concurrently — any replica failing kills the others (whole-set load atomicity, no partial sets).
    - On a fatal worker error, tear down the replica set. Give healthy windows
      up to `unload_grace` to finish unless a possible OS memory kill calls for
      immediate release. Hand queued requests back as `Unsent` after teardown
      so the manager can reload. Skip cancelled callers. Never replay a
      possibly executed window on this path. Three consecutive fatal
      predictions on one model and device trigger a temporary refusal,
      including on the unpriced path. A model that has answered gets ten
      (`CRASHES_AFTER_WORK`) unless the OS killed it. The manager counts unpriced deaths
      once per device per lost replica set. A clean prediction clears the
      count. An idle exit or a queued request supplies no strike.
    - The optional v2 `request_receipts` handshake distinguishes a worker
      exit before it received the request header from a crash while handling
      a predict. Receipt alone proves no model work. With per-batch memory
      frames, the worker announces actual attempt units and item count.
      Publish `last_grant_units` and `last_window_items` only after grant
      waits, at dispatch. The optional worker-reported `process_id` enables
      live RSS sampling through launchers. Keep the supervisor's child id
      for process control.
    - The supervisor creates one private `pan-` directory per worker and
      sends `worker_temp_dir` at handshake when available. Preserve shared
      compiler caches. Remove only that directory after verified worker exit.
      Cleanup can fail after an abrupt exit or a permissions change. Never
      sweep other workers' directories or change their permissions.
    - An **idle** replica's death is otherwise invisible (nothing reads its pipe, so no request ever sees EOF): the manager's sweeper sends `DispatchMsg::ReapIdle` to every live model each tick and the dispatcher `try_wait`s its free pool, taking the same fatal route on a replica found gone — but settling no window, so it is never a unified-memory-device memory negative. Every fatal path records a `WorkerDeath` (pid latched at spawn, exit status, Unix signal + core_dumped, cause, stderr tail, and a three-valued `DeathAttribution` sampled immediately before the fatal path's own SIGKILL, since a timeout/desync/failed-unload kills a *live* worker and would otherwise read as a kernel OOM kill) and logs it at WARN with `attribution=` plus a derived `killed_by_gateway=`. The three states are `still_running` (alive with its stdout open when we signalled — ours), `reaped_before_signal` (`try_wait` had the status — outside) and `dying` (already going down but not yet reapable — outside): `waitpid(WNOHANG)` will not report a thread-group leader whose other threads are still unwinding the same SIGKILL (475 ms measured on a CUDA worker), so a plain exited-or-alive check would blame the gateway for exactly the kernel kills it exists to identify. `dying` is inferred from stdout already being at EOF before we signalled, or on Linux from `/proc/<pid>/stat` showing the leader as a zombie. Deliberate kills that leave no death record (`Worker::kill`: the unload ladder, handshake/configure failure, whole-set teardown) announce themselves at INFO instead. Unload/shutdown runs the graceful unload → terminate → kill ladder on all replicas concurrently after in-flight windows finish.
    - Test fixtures for manager behavior live in `python/tests/inferio_worker/fixture_impls/` (`slow_test`, `batchsize_test`, `failbatch_test`, `dying_test`, `device_test` — echoes its `CUDA_VISIBLE_DEVICES`, `external_env_test` — echoes a declared just-in-time worker env value, `dieflag_test` — hard-exits on `{"die": true}` input, else sleeps 1s and echoes, `idle_death_test` — a daemon thread `os._exit(9)`s `config.die_after_seconds` after load, so the worker dies *idle* with nothing reading its pipe (the liveness-sweep fixture), `slow_load_test` — sleeps `config.load_seconds` (default 3) inside `load()`, the fixture for proving a load blocks no other model's predicts; v2 protocol fixtures: `prepare_test` — prepare() classmethod sets a module flag + stderr marker, predict reports the flag, `prepare_fail_test` — prepare() raises). `python/tests/inferio_worker/fake_v1_harness/` holds a fake stale harness (answers the handshake with protocol_version 1) used by worker.rs' version-mismatch kill test via a PYTHONPATH prepend.
  - `http.rs` is the wire-compatible HTTP surface (port of the legacy Python `inferio/router.py` + `utils.py`, design §7), gated by `[inference_local].enabled` in gateway config (default false):
    - Routes (mounted via `nest_service` under `/api/inference`, behind the same policy layer): predict/load/cache, `GET /metadata`, additive `GET /external-inputs` (reusable declarations, per-ID requiredness, presence only), and additive `GET /health`. Registry `config` templates remain raw until `spawn_spec`; external-input declarations, not template discovery, drive validation. Models with declared worker env do not claim generic prewarmed processes. See `docs/inferio-external-inputs.md`.
    - `GET /health` (design §7) returns `ModelManager::health()`'s `HealthReport`: top-level `status` ("ok"/"shutting_down"), `shutting_down`, `registry_ok` (cheapest correct check: mtime-gated `RegistryCache::get()` — a stat scan unless a config file actually changed; broken TOML shows `false` without disturbing loaded models), `model_count`, and `models[]` sorted by id with `inference_id`, `generation`, `cache_keys` (sorted), `replicas {total, free}`, `queue_depth`, `in_flight_windows`, `last_grant_units` (the unit budget of the last window's grant; 0 on the unpriced path) and `last_window_items` (how many inputs that window carried), both null until the first window dispatches, `total_predict_requests`, `total_batches`. Plus `load_cooldowns[]` (the load-failure cooldown), sorted by id: `{inference_id, failures, last_error, retry_at, retry_after_secs, window_secs}` for every model whose loads are failing — which is the only place that state is visible, since such a model is by construction not in `models[]`. Backed by per-model `ModelStats` (dispatch.rs): Relaxed atomics shared dispatcher (writer) / manager (reader) — the hot path pays one uncontended store per event, no locks; readings are advisory snapshots. Plus a `prewarm` section: `{enabled, lazy, warm: [{impl_class, state}]}` with state `"warm"` (parked), `"spawning"` (background warm-up in flight), or `"failed_prepare"` (parked but `prepare()` raised — claims still work, load pays the imports).
    - Wire formats are byte-parity with Python: predict request is multipart form (`data` = JSON string `{"inputs": [...]}`, `files` parts named by integer batch index in the filename); predict response is `application/octet-stream` for a single binary output, `multipart/mixed; boundary=multipart-boundary` with Python's literal part framing for all-binary outputs, else JSON `{"outputs": [...]}` with bytes wrapped as `{"__type__": "base64", "content": ...}`. `GET /cache/{key}` renders ttl -1 as `9999-12-31T23:59:59.999999` (Python `datetime.max`). Errors use FastAPI's `{"detail": ...}` shape with router.py's exact 500 detail strings ("Failed to load model", "Prediction failed"). The body limit is disabled on these routes (the proxy path had no cap). The round-trip test in `http.rs` drives the routes with the gateway's own `InferenceApiClient`, which is the parity oracle.
    - Config `[inference_local]`: `enabled` (default false), `python` (default auto-detect the managed venv `python/.venv/Scripts/python.exe` / `python/.venv/bin/python` relative to CWD, falling back to the legacy root `.venv`; missing interpreter is a load-time *warning* — workers spawn lazily), `impl_dirs` (default `["python/inferio/impl", "inferio_custom"]`; the config key is the only override — the old env fallbacks are gone. There is no local-mode analogue of `INFERIO_ALLOW_BUILT_IN_OVERRIDE`: dirs are searched in order, built-ins first, customs later), `config_dirs` (default `["python/inferio/config", "config/inference"]`; registry TOMLs are env-templated on every load/reload), `pythonpath` (default `["python"]`), `default_max_batch` (32), `sweep_interval_secs` (10), `max_concurrent_loads` (1; loads per **GPU** in flight at once), `load_failure_cooldown_secs` (2; 0 disables) and `load_failure_cooldown_max_secs` (300) for the load-failure cooldown ladder, optional worker deadline overrides (`handshake_secs`, `load_secs`, `unload_grace_secs`, `terminate_grace_secs`), `port` (used only by the `inferio` subcommand), the `[inference_local.prewarm]` sub-section: `enabled` (default true), `lazy` (default true), `always_warm` (impl-class list, default empty), and the `[inference_local.vram]` sub-section (batch-calibration step 2): `margin` (default 0.10, headroom over *other* processes' VRAM — our own workers are measured, never inflated), `cap_fraction` (default off, limits admission as a fraction of capacity with the reserve inside that share and over physical memory, without guaranteeing isolation), `batch_sizing` (default `balanced`; `throughput` keeps a larger batch for less gain), and `[inference_local.vram.gpu."GPU-…"]` per-GPU-**instance** overrides keyed by GPU UUID (never the CUDA index, which is not stable across reboots or `CUDA_VISIBLE_DEVICES` changes; absent override fields inherit). ROCm GPUs carry the same `GPU-` prefix but a different vocabulary — `GPU-<16 hex>` from the KFD `unique_id`, else the synthetic `GPU-BDF-<domain:bus:dev.fn>` (`inferio/rocm.rs::device_key`) — so an override written for one backend can never name a GPU on the other. Both are rejected at config load if out of range (margin finite ≥ 0, cap_fraction finite in (0,1]) rather than clamped, with one exception: a margin above 1.0 is clamped to 1.0 with a WARN naming the key, since rejecting it would stop an existing server starting after an upgrade.
    - Loopback synthesis rule: when `inference_local.enabled = true` and `upstreams.inference` is empty, a loopback self entry (`http://127.0.0.1:{server.port}`, IPv4 wildcard hosts mapped to 127.0.0.1, IPv6 wildcards to `[::1]`) is synthesized so jobs/PQL/cron-preload/UI work with zero config — they talk HTTP to the gateway itself, *through the policy layer*: config load verifies a policy matches the synthesized host and admits the inference routes (predict/load/metadata), failing fast with remedies instead of letting every self-call 403 at runtime. When `upstreams.inference` is non-empty it is left untouched (mixing local + remote endpoints is allowed; entry order still decides who serves search/metadata and jobs). When local inference is disabled the old default applies (API upstream).
    - Subcommand: `panoptikon inferio [--config ...]` starts ONLY the inference service (design §3 GPU-lender mode): `/api/inference/*` (including `/api/inference/health`) plus bare `GET /health` (same handler/shape as `/api/inference/health` — kept so existing probes of the subcommand path keep working; the old `{"status": "ok", "loaded": {...}}` body is superseded by the `HealthReport` shape), same config load and policy layer, no proxy/local API/jobs/cron/migrations. `inference_local.enabled` is implied; `[inference_local].port` overrides the listen port (default `server.port`). `--config` is a global clap arg so it works after the subcommand.
    - Prewarm pool (`prewarm.rs`, design §8, policy decided 2026-07-05): one parked worker per **impl class** (spawned, v2 identity handshake, `prewarm` sent — a failed `prepare()` parks anyway), owned by `ModelManager`, no TTL ever (its purpose is to outlive the loaded model's TTL). Claim happens in `spawn_model` for at most one replica per set (the first *unpinned* one — pooled workers spawn without `CUDA_VISIBLE_DEVICES`): pool slot removed → `ping` → alive: `configure` + `load` it; ping-dead: discard + fresh `spawn_configured` (a fatal error *between* ping and configure also falls back to a fresh spawn; a `WorkerError` from configure propagates — a fresh spawn would fail identically). Lazy rule: after any successful model load (claim or fresh), if master+lazy switches are on and the request's `prewarm` hint != false, a background warm worker of that class is (re)spawned — respawn-on-claim is this same rule. Eager set: `prewarm::run_eager_prewarm_loop` (spawned by main.rs in gateway mode only, when `inference_local.enabled && prewarm.enabled`) enumerates index DBs at startup + every 60s; per DB with `SystemConfig::prewarm_embedding_models` (default true, Rust-only field like `continuous_filescan`), selects search-usable embedding setters WITH DATA via the shared `db::extraction_log::get_search_embedding_setters` (the exact cron-preload filter: text-embedding/clip, excluding `tclip/`), maps setter → impl class via the registry, unions `always_warm`, and ensures warm workers; per-DB failures log + skip. `always_warm` warms at `ModelManager::new` in every mode — it is the only eager mechanism in the `inferio` subcommand (no DB scan there). Pool ops never run under the manager state mutex (own mutex, background spawn tasks); parked workers get the graceful unload ladder during `ModelManager::shutdown`, concurrently with dispatcher drains (in-flight warm-up tasks are aborted; their children reaped by kill_on_drop + Job Object).
    - `ModelManager::begin_shutdown` refuses new loads and signals
      dispatchers before job cleanup. A window still waiting for a grant
      checks the stop flag before worker dispatch. Only a typed
      `Unattempted::unloaded` refusal can produce HTTP 503
      `model_unloaded` with `Retry-After: 1`. Preserve the answer or failure
      of a predict already sent to a worker. During shutdown skip HTTP
      unloads to this gateway's closed listener and keep remote unloads
      bounded. `ModelManager::shutdown` joins live and parked workers after
      the writer flush. Standalone `inferio` has no writers to drain.
- Local DB migrations:
  - SQLx migrations live in `panoptikon/migrations/index`, `panoptikon/migrations/storage`, and `panoptikon/migrations/user_data`.
  - `db::migrations::migrate_databases` can create or update on-disk DBs and supports in-memory DBs for tests.
  - On Unix, check the permissions needed for startup before opening SQLite
    for writes. Report the affected files and directories. A symlink target
    may be outside the application tree, so avoid advice to take ownership
    of a directory recursively.
  - The startup sweep (`migrate_all_databases_on_disk`) follows a symlinked `index/<name>` folder, as `db_lists` and the ownership check already do; a dangling link or a file is skipped.
  - Never reuse a released migration version. Two unreleased builds did, and their databases skip a released migration silently; the operator recovery is `docs/development-index-recovery.md`. The server never rewrites `_sqlx_migrations` itself.
  - Existing Python-created DBs without `_sqlx_migrations` are baselined to the first migration so future migrations can apply. Baselining is guarded: the DB's `alembic_version` must equal the head revision the init snapshot was taken from (constants in `migrations.rs`), otherwise startup fails with an explicit error. Freshly created DBs get the alembic head stamped into `alembic_version` so Python can still manage them during the transition.
- Local PQL search:
  - `/api/search/pql` compiles queries via the Rust PQL builder and executes them locally.
  - `/api/search/pql/build` returns the compiled SQL/params without executing.
  - Extra columns use the Rust alias map, and `check_path` results are validated with fallback file lookup.
  - When `check_path` is enabled for `entity = file` and no `partition_by`, missing paths are dropped without substitution (matching Python behavior).
- Streaming:
  - All responses are streamed except `/api/db`, which is buffered so it can be filtered.

Motivations (why it is built this way)

- Keep policy enforcement in one place (layer) so local handlers can mirror upstream behavior.
- Preserve proxy compatibility even as more routes are implemented locally.
- Support multi-tenant DB selection safely and consistently across all API calls.

Tests

- Most behavior is tested in `panoptikon/src/policy.rs` under `mod tests`.
- When adding policy/DB rules, add unit tests there using `axum::http::Request` to validate query rewriting and response filtering.
- When adding local routes, add focused tests for handler outputs plus policy layer behavior if it transforms responses.
- All tests must include a descriptive comment above each test explaining expected behavior and outcomes.
- `test_utils.rs` installs the process-wide tracing subscriber at test binary
  startup so that each thread can capture its own events even if another
  thread reaches the callsite first. Use a thread-local subscriber for
  captures. Avoid `set_global_default` or `logging::init` in tests. A capture
  on the calling thread cannot rule out events from a different thread.

When you change behavior

- Update this file to document new behavior, config knobs, and any new routes or policy rules.
- Keep the "Behavior" section authoritative; if behavior changes, update it.
- If the policy layer or proxy flow changes, also update `panoptikon/README.md`.
- Keep DB connection/helpers/CRUD code inside `panoptikon/src/db/`.

PQL Rewrite (Rust, Planned)

- Goal: fully replace the Python PQL compiler with a Rust implementation that is behaviorally identical for both results and performance-critical SQL structure.
- Rollout: gated by an explicit experimental env flag; when enabled, Rust PQL is the only path (no proxy fallback, no shadow mode).
- OpenAPI: PQL types are annotated for OpenAPI generation from the start; when `upstreams.api.local = true`, `/openapi.json` is served from the Rust generator even though some endpoints are still proxied.
- Architecture:
  - Schema/AST: `serde` models mirror the Pydantic union shapes and field names (`and_`, `or_`, `not_`, filter fields).
  - Preprocess/validation: matches Python behavior exactly, including filter-specific mutations (e.g., `MatchText.filter_only`).
  - Builder: SeaQuery-based query builder replicates `QueryState`, CTE chaining, root CTE unwrapping, join ordering rules, `order_by` + `partition_by`, and extra-column handling.
  - Join tracking: filters record which base tables they already join so root CTE unwrapping does not introduce duplicate base-table joins (avoids ambiguous column errors).
  - Count queries: preserve count semantics (including partition-by counting and ignoring gt/lt cursor filters).
  - SQLite specifics: FTS5 `MATCH`, `snippet(...)`, and vector functions are emitted as raw SQL fragments where needed.
- Initial filter subset (fully working core):
  - `Match`, `MatchPath`, `MatchText`, `MatchTags`, `InBookmarks`, `ProcessedBy`, `HasUnprocessedData`.
  - Embedding filters (`SemanticTextSearch`, `SemanticImageSearch`, `SimilarTo`) are implemented and require async preprocessing with the inference API for embeddings + distance function overrides.
- Implementation status:
  - `Match` is implemented with KV joins + recursive operator handling (eq/neq/in/nin/gt/gte/lt/lte/startswith/endswith/contains, plus nested and/or/not).
  - `MatchPath` is implemented with FTS5 `MATCH`, `rank`-based `order_rank`, `row_n` windowing, and `gt`/`lt` cursor filtering.
  - `MatchText` is implemented with FTS5 `MATCH`, setter/language/confidence filters, snippet extraction, and `row_n` windowing for best snippet selection.
  - `MatchTags` is implemented with tag/name/namespace filters, setters, confidence thresholds, and exact/all-setter matching via HAVING clauses.
  - `InBookmarks` is implemented with user + namespace filtering (including sub-namespaces) and ordering by latest bookmark timestamp.
  - `ProcessedBy` is implemented with setter filtering over derived data per item/data row.
  - `HasUnprocessedData` is implemented with derived-data `NOT EXISTS` checks and placeholder filtering.
  - `SemanticTextSearch` is implemented with embeddings distance aggregation (MIN/MAX/AVG), optional source-text filters + weights, and per-entity join paths.
  - `SemanticImageSearch` is implemented with CLIP cross-modal support, source-text filters, and model distance-function overrides.
  - `SimilarTo` is implemented with an `unqemb` CTE, cross-modal constraints, and weighted distance aggregation when source-text weights are provided.
  - `preprocess_query_async` embeds queries via the inference upstream and loads model metadata for distance-function overrides; the sync preprocessor accepts base64 embeddings or prefilled `_embedding` fields.
  - Inference metadata is cached per inference base URL (5-minute TTL) to avoid repeated `/metadata` calls during preprocessing.
    - Callers that need fresh metadata can construct the client with caching disabled (`InferenceApiClient::from_settings_with_metadata_cache(..., false)`).
- Search-time embeddings are cached in-process with a global LRU keyed by `(model, kind, query)`; cache size is controlled by `search.embedding_cache_size` in gateway config and defaults to 1,024 entries.
  - `/api/search/embeddings/cache` provides cache stats and allows clearing the embedding cache.
  - Embedding decoding accepts `f16/f32/f64`, integer/boolean dtypes, and both C/Fortran order; non-float inputs are coerced to `f32` and 2-D arrays use the first row.
  - Inference predict calls (multipart uploads) bypass the retry middleware and use a raw reqwest client with manual retry logic because multipart bodies are not clonable.
  - Inference embed/metadata errors are sanitized in client responses; detailed error context is logged server-side.
  - `/api/search/pql` and `/api/search/pql/build` now use the Rust compiler; no Python PQL calls remain in the gateway.
  - Test strategy (results + performance invariants):
    - Use Python `/api/search/pql/build` as the reference compiler for fixtures during development when needed.
    - Validate result equivalence and ordering on a fixed SQLite fixture DB.
    - Per-filter unit tests build a full PQL query and execute it against in-memory test databases to ensure the generated SQL is valid for our schema.
    - Validate SQL structure without relying on byte-for-byte SQL equality:
      - Normalize SQL (whitespace/casing) and compare key structural properties (CTE ordering, join graph, selected columns).
      - Track query plans as a diagnostic signal; do not rely on plan output alone, but use it to spot regressions in join/index usage.
  - Maintain a golden fixture suite covering all implemented filters, text vs file entities, partitioning, and ordering edge cases.

Continuous File Scanning (Implemented)

- Scope: optional continuous file scanning per index DB, controlled by `[continuous_filescan].enabled = true` in the per-DB TOML SystemConfig. This feature is not part of the job queue.
- Actor topology:
  - `ContinuousScanSupervisor` (singleton actor) maintains `index_db -> ActorRef<ContinuousScanActor>`.
  - One `ContinuousScanActor` per index DB when enabled in config.
  - A ractor factory (per DB) runs per-file processing workers; DB writes still go through the index DB writer actor (serialized).
- Startup + discovery:
  - On startup, supervisor enumerates DBs in `data_folder`, loads each config, and spawns per-DB actors when enabled.
  - Supervisor watches `<data_folder>/index` for FS changes to react to DB additions/removals and config edits.
  - The config update API notifies the supervisor directly on changes (fast-path).
- Pause/resume semantics (no job queue coupling, but reactive):
  - Continuous scan runs concurrently with data extraction jobs and file scans on other DBs.
  - It pauses when a `folder_rescan`/`folder_update` starts on the same DB.
  - Job runner pauses before starting a file scan job and resumes after completion (if still enabled).
- Epoch gating (write safety guarantee):
  - Each `ContinuousScanActor` tracks `epoch: u64`, `paused: bool`, and `paused_for_job`.
  - Every worker task is dispatched with the current epoch.
  - Before any DB write, the actor checks `paused == false` and `task_epoch == current_epoch`.
  - Pause increments `epoch` and sets `paused = true`, so stale results are dropped without writing.
  - This guarantees no file/folder writes after a file scan job starts, without blocking on in-flight tasks.
- File scan rows:
  - Each continuous run creates a new `file_scans` row (path sentinel `"<continuous>"`).
  - On pause/stop/config disable, close the row (`end_time = now`) and do not reuse it.
  - On resume, create a new row with a new `scan_id`.
  - On startup, any open continuous scan row is closed before creating a new one.
- Allowed operations:
  - Continuous scan can add new files/items and delete files it created in the current continuous session after verifying they are truly missing.
  - No content-update semantics: file content change == delete old file row + create new file row (new hash -> new item).
  - Items with no files are always deleted. If an item should survive, its file should not be deleted.
  - No mark-unavailable + sweep deletes; those remain full scan responsibilities.
- Deletion policy (conservative):
  - Never delete on fs event alone; always verify on disk.
  - Safe deletes:
    - Files created in the current continuous scan (`scan_id == current_scan_id`).
    - Duplicate files for an item (other file rows exist).
  - Otherwise, avoid destructive deletes and defer to full scan.
- Move handling:
  - Rename events (old_path -> new_path) are safe to apply because they do not delete items; treat them as a path update on the file row.
  - If a move appears as delete+create (no rename event), process it directly as delete+create.
- Cross-platform file watching:
  - Use `notify` with native backends (Windows/macOS/Linux).
- Optional polling mode when `[continuous_filescan].poll_interval_secs` is set uses the hierarchical directory-mtime poller: idle passes stat directories and enumerate only changed directories, rather than rescanning or hashing every file. It detects entry changes but may miss in-place content edits until the next full scan.
- Watcher overflow logs a warning (index_db + watched roots); no automatic recovery action.
- For unreliable shares (SMB/NFS), add an explicit config opt-in to use `notify::PollWatcher` with a configurable interval (e.g., `[continuous_filescan].poll_interval_secs`); default remains native watchers.
- When `[continuous_filescan].included_folders` is non-empty, watcher roots are limited to those paths; they must be within the global `included_folders` and not under `excluded_folders`, otherwise continuous scanning is disabled for that DB until fixed.
- No continuous-scan exclude list is implemented because notify backends do not support watcher-level excludes.
