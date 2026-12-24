# Panoptikon server (Rust)

This crate is Panoptikon: a single native binary that owns the HTTP
server, the full API, PQL search, the job system and cron scheduler, file
scanning, database migrations, the inference orchestrator, and supervision
of the production web UI — with streaming request/response bodies, policy
enforcement, and structured logging.

## Where it fits

In the standard local setup (`config/server/default.toml`) the binary serves
everything itself:

- Every `/api` route is handled in-process (`upstreams.api.local = true`).
- The Next.js production UI runs as a supervised child process on an
  internal port (`upstreams.ui`, default `http://127.0.0.1:6340`); the
  gateway builds and starts it when `upstreams.ui.local = true`. It is an
  internal upstream only, never an entrypoint — users open the gateway port.
- Inference is served in-process by the Rust inferio orchestrator
  (`[inference_local].enabled = true`), which spawns Python worker processes
  on demand.

The browser only ever talks to the Rust process. For split deployments each
of these can instead point at a remote upstream: `upstreams.api.local =
false` proxies `/api/*` to another Panoptikon instance, and
`[[upstreams.inference]]` entries route inference to dedicated GPU machines.

## Routing

- `/api/*` is served in-process when `upstreams.api.local = true` (unmatched
  `/api` paths return 404); otherwise it is proxied to `upstreams.api`
- `/api/inference/*` is served in-process by the inferio orchestrator when
  `[inference_local].enabled = true` (see below); otherwise it goes to the
  first inference upstream (defaulting to the API upstream)
- `/docs`, `/redoc`, and `/openapi.json` are served in-process unless
  `upstreams.api.local = false`
- everything else goes to the Next.js frontend

Proxied paths, methods, headers, and bodies are forwarded as-is.

## Listener endpoints

The gateway can bind multiple listeners. `[server] host`/`port` is the
primary listener, always named `default`; extra named listeners are declared
as `[[server.endpoints]]` entries (`name`, `port`, and an optional `host`
defaulting to `server.host`). Every listener serves the identical routes —
the point of extra endpoints is policy routing: `[policies.match]` can match
on `endpoints = ["name", ...]`, and the endpoint a request arrived on is
determined by the TCP listener, so unlike `Host` matching it cannot be
influenced by request headers and works with plain local ports. A typical
use is a second loopback port whose policy defaults to (and is locked to) a
dedicated test DB — anything pointed at that port operates on the test DB
with no manual selection (`config/server/default.toml` ships this setup on
port 6343). All listeners are bound before serving starts; if any bind fails,
startup fails.

## Policy enforcement

Policies are selected by effective host and/or listener endpoint: in
`[policies.match]`, an empty/omitted `hosts` or `endpoints` list matches
anything, both non-empty means both must match, and at least one must be
non-empty. Policies are checked in config order and the first match wins, so
endpoint-scoped policies should be listed before broad host policies.

The **effective host** is, in precedence order: the `Forwarded` /
`X-Forwarded-Host` host when `[server] trust_forwarded_headers` is on; else
the authority of the request target; else the `Host` header. The middle
source is what makes `hosts` work over HTTP/2: an HTTP/2 request carries its
authority in the `:authority` pseudo-header and sends no `Host` header at all
(RFC 9113 §8.3.1), and the gateway serves HTTP/2 cleartext on every listener
(its own inference client speaks h2c to it). An HTTP/1.1 absolute-form request
target is the same field, which RFC 9112 §3.2.2 likewise makes override
`Host`. All of these are chosen by the client — matching on `hosts` is
convenience routing, not a trust boundary; `endpoints` is the non-spoofable
one. A request with neither an authority nor a `Host` is hostless, and only
policies that state no `hosts` (endpoint-scoped ones) can match it.

Policies then optionally restrict API routes via reusable
rulesets. DB-aware API routes always receive explicit `index_db` and
`user_data_db` query parameters, and the gateway validates or rewrites them per
policy (including optional multi-tenant prefixing).
Local user-data write endpoints open a read-write connection to allow bookmark
updates while still reading from the index database.
When local endpoints need vector search, the gateway registers the sqlite-vec
extension via the bundled Rust crate.

Special handling:

- `/api/db` is filtered so only allowed DB names are returned; tenant-prefixed
  DBs are reported without the prefix, and `current` defaults reflect the policy.
- `/api/db/create` uses `new_index_db` and `new_user_data_db` with the same
  enforcement rules as normal DB parameters.
- `/api/inference/*` never receives DB query parameters.
- When `upstreams.api.local = true`, the gateway serves `/api/db`,
  `/api/db/create`,
  `/api/bookmarks/ns`, `/api/bookmarks/users`,
  `/api/bookmarks/ns/{namespace}`, `/api/bookmarks/ns/{namespace}/{sha256}`,
  `/api/bookmarks/item/{sha256}`, `/api/items/item`, `/api/items/item/file`,
  `/api/items/item/thumbnail`, `/api/items/item/text`, `/api/items/item/tags`,
  `/api/items/text/any`, `/api/open/file/{sha256}`, `/api/open/folder/{sha256}`,
  `/api/search/pql`, `/api/search/pql/build`,
  `/api/search/embeddings/cache`,
  `/api/search/tags`,
  `/api/search/tags/top`, and `/api/search/stats`
  locally using the same policy enforcement and filtering rules, and serves
  `/openapi.json`, `/docs`, and `/redoc` from the local OpenAPI generator.
  `/api/search/pql` compiles queries via the Rust PQL builder and executes them
  locally; `/api/search/pql/build` returns the compiled SQL/params without
  executing. The Rust PQL compiler (SeaQuery) mirrors the Python
  implementation, including embedding filters and async preprocessing that can
  call the inference upstream and parse `.npy`/JSON embeddings (including
  `f16/f32/f64`, integer/bool dtypes, and Fortran-ordered arrays). It caches
  inference metadata lookups for 5 minutes to reduce repeated metadata calls
  while applying distance-function overrides. Multipart inference predict calls
  bypass the retry middleware and use a raw reqwest client with manual retry
  logic because multipart bodies are not clonable. Inference errors are sanitized
  in client responses while detailed error context is logged. Search-time embeddings are cached
  in-process with a global LRU keyed by `(model, kind, query)`
  using `search.embedding_cache_size` from the gateway config. The cache lives in the
  Panoptikon Server process, is cleared on restart, and defaults to 1,024 entries; common
  embedding vectors are only a few KiB each. It tracks joined base tables to
  avoid duplicate joins when the root CTE is unwrapped. When `check_path` is
  enabled for `entity = file` with no `partition_by`, missing paths are dropped
  instead of substituting a different file (matching Python behavior).

### Policy-scoped SSR tokens (`x-panoptikon-policy`)

The gateway injects
`x-panoptikon-policy: <policy>.<expiry_unix>.<origin_b64url>.<hmac_hex>`
into every request it proxies to the UI upstream, naming the policy the
policy layer matched for that request and the loopback base URL of the
listener it arrived on (HMAC-SHA256 over
`<policy>.<expiry>.<origin_b64url>`, 5-minute expiry). When the Next.js server renders a page it echoes the token
on its own API calls back into the gateway; at policy ingress a token that
parses, verifies (constant-time), is unexpired, and names a configured
policy selects that policy instead of listener/host matching — so SSR acts
with the authority of the browser request that triggered the render, not
with the authority of the UI server's network position.

Threat model, in short: the UI process holds no authority of its own — the
token is minted per request and expires quickly. A forged, tampered,
expired, or absent token is silently ignored (reason logged at debug:
`malformed`/`bad-hmac`/`expired`/`unknown-policy`) and selection falls back
to listener/host matching. Falling back is required, not a concession: the
token is minted only on UI-bound proxied requests, so an ordinary API client
never carries one and "absent" has to mean "select normally" — and once
absent falls back, so must invalid, since the caller chooses which of the
two it sends. Every request log line records the selection mechanism
(`selected_by = token` or `listener/host`) and the policy name.

For SSR that fallback is the one case where it is *wrong* rather than merely
conservative: a server-rendered API call is a fresh connection from the UI
server to a loopback listener, so listener matching answers "what may the UI
process do" instead of "what may this visitor do". Point it at the most
restricted listener with `[upstreams.ui] api_endpoint` (below), so a token
that ever stops verifying degrades the render instead of escalating it.

The origin claim is for the UI server, not for the gateway. A UI server the
gateway launched is told where to send its SSR API calls through
`PANOPTIKON_API_URL`; one it did not launch (`[upstreams.ui] local = false`
with a hand-run `next start`) used to have only a compiled-in default port,
which is right for exactly one gateway on the machine and silently wrong for
every other — a scratch gateway's pages once rendered another instance's
library that way. With the claim, such a server routes each SSR call to the
listener that is actually serving the page. Precedence on the UI side is env
first (`PANOPTIKON_API_URL` always wins when set), and the UI honors only a
plain-http loopback origin. The gateway never selects or routes on the claim
— a legitimate SSR call may arrive on a different listener than the one it
names (`api_endpoint`, or an explicit `PANOPTIKON_API_URL`) — it is inside
the signed message only so a token cannot be re-pointed without breaking its
HMAC.

The HMAC key is a random 256 bits generated at gateway boot. `[server]
policy_token_key` (64 hex chars, env-templatable) pins it — a niche option
needed only when tokens minted by one gateway must verify on another.

### Ingress header hygiene

At the policy-layer choke point, inbound `x-panoptikon-*` headers are
stripped from client requests so gateway-internal metadata can only ever be
set by the gateway itself. Two exceptions:

- `x-panoptikon-policy` is verified first, then consumed — it never travels
  upstream or into local handlers, valid or not.
- `x-panoptikon-hops` is **preserved** with its inbound value
  intact: it counts how many panoptikon gateways a request has passed
  through and is the self-proxy loop guard (`MAX_PROXY_HOPS` in proxy.rs,
  added after the 2026-07-07 port-exhaustion incident). Legitimate
  gateway→gateway forwarding re-enters the policy layer on the next
  gateway, so stripping it there would reset the count on every hop and
  disable loop detection. A client sending a bogus value can only lower its
  own hop budget, never bypass the guard.

The `x-panoptikon-*` namespace is therefore gateway-reserved. In
particular, `[policies.identity] user_header` may not name a header in that
namespace: the strip runs before identity extraction, so such a header
would never be seen and tenant isolation would silently fall back to the
un-tenanted defaults — config load rejects it with a hard error. Policy
names are likewise validated at config load (`[a-zA-Z0-9._-]`, max 64
chars) so every name is embeddable in the token header.

### `GET /api/client-config`

Local API endpoint (`upstreams.api.local = true` only) answering "what may
this client do, and how should it behave?". In local-API mode it is exempt
from ruleset enforcement (built-in, not configurable): a client must always
be able to ask what it may do — it is how restricted UIs learn which
controls to hide. With a proxied API the route does not exist and no
exemption applies (the path is subject to the ruleset like any other
upstream API route). Responses are policy-scoped and carry
`Cache-Control: no-store`, so an intermediary cache can never serve one
audience's capabilities to another. Response:

```json
{
  "policy": "public_demo",
  "capabilities": {
    "search": true, "items": true, "bookmarks": true,
    "scan_jobs": false, "open_files": false, "db_create": false,
    "inference": false, "pinboards": false
  },
  "client": { "search_throttle_ms": 1500, "disable_backend_open": true, "relay_enabled": false }
}
```

`[policies.client] relay_enabled` defaults to `true`. Setting it to `false`
is a hard frontend opt-out: the UI does not load its Relay module, probe
loopback, or render Relay controls. Pairing bootstrap endpoints at
`/api/relay/pairings/{relay_id}` and `/api/relay/pairing-operations/*` are
policy-scoped, return `no-store`, and also reject a policy that disables
Relay. They persist the credential needed for another browser profile and a
durable operation ID used to resume interrupted pairing; file actions
themselves never transit the Panoptikon server. Unfinished operations expire
after ten minutes, are pruned on store access, and are capped at 256 globally
and 64 per policy. Completed pairings are capped at 4,096 globally and 2,048
per policy to bound all registry state on public default-configured endpoints.

## File-opening commands

`[open]` controls actions executed on the Panoptikon server host. The default
uses the operating system association. A direct executable is the preferred
custom form:

```toml
[open]
file_program = "mpv"
file_args = ["{path}"]
folder_program = "my-file-manager"
folder_args = ["--select", "{path}"]
clipboard_program = "my-clipboard-tool"
clipboard_args = ["--file", "{path}"]
```

`clipboard_program`/`clipboard_args` (and the shell form `clipboard_command`)
are used by `POST /api/open/clipboard/{sha256}` to copy a file reference to the
host's clipboard, overriding the built-in native clipboard write; they take the
same placeholders, and an empty string is a no-op like the other verbs.

The existing `file_command`, `folder_command` and `clipboard_command` keys
remain available as explicit shell-command templates. All forms support
`{path}`, `{folder}`, and `{filename}`.

**Quoting is the executor's job in every form.** The `*_program`/`*_args`
forms pass each value to the operating system as its own argument, so quoting
does not arise. In the shell forms the placeholders are substituted already
quoted, so a template writes `mpv {path}`, never `mpv "{path}"`:

| key | substituted as |
| --- | --- |
| `file_command`, `folder_command` | wrapped in `"…"` (unchanged behaviour; on Linux/macOS a `"` or `\` inside the value is escaped so it cannot break out) |
| `clipboard_command` | quoted for the host shell — `'…'` on Linux/macOS, `"…"` on Windows |

`clipboard_command` follows the same convention as Panoptikon Desktop's
clipboard action, so one template behaves identically in both. Adding your own
quotes around a placeholder produces a broken command; the server config is
hand-edited and nothing validates it at save time, so this is the one rule to
remember. Placeholder text appearing inside a *filename* is never re-expanded,
whatever the form.

Panoptikon Desktop exposes one shared **File opening on this
computer** editor for its local Server and Relay actions, including native
application and test-file pickers, command-line-style argument entry backed by
structured direct arguments, a copyable placeholder reference, expanded
previews, test results, explicit shell warnings, and per-action reset. The
"Choose an application" mode requires an existing executable path; "Executable
from PATH" launches a named executable directly; and the advanced shell mode is
reserved for pipes, redirects, variables, and other shell features.

`capabilities` are derived, not configured: each is one representative
probe from the real route list — `search` → `POST /api/search/pql`,
`items` → `GET /api/items/item`, `bookmarks` →
`PUT /api/bookmarks/ns/{ns}/{sha256}`, `scan_jobs` →
`POST /api/jobs/folders/rescan`, `open_files` →
`POST /api/open/file/{sha256}`, `db_create` → `POST /api/db/create`,
`inference` → `POST /api/inference/predict/{group}/{id}`, `pinboards` →
`POST /api/pinboards` — evaluated against the matched policy's ruleset with
the same rule-matching code enforcement uses. Under the shipped
`restricted_demo` ruleset that yields search/items/bookmarks true and
everything host-side false.

`client` is the policy's `[policies.client]` TOML table passed through
verbatim (default: empty object). Most keys are UI conventions;
recognized keys are `search_throttle_ms`, `disable_backend_open`,
`relay_enabled`, and `home_redirect` (a string path the UI's root
page redirects to; unset = `"/search"`). Env templating
applies inside it like everywhere else in the config file.

## Database migrations

The gateway tracks three SQLite schemas (index, storage, user_data) using SQLx
migrations stored in `panoptikon/migrations/index`, `panoptikon/migrations/storage`,
and `panoptikon/migrations/user_data`. The initial migrations mirror the schema
dumps produced by the Python backend, with `BEGIN`/`COMMIT` stripped to avoid
nested transactions under SQLx.

## Index DB write actors

Index DB writes for long-running jobs are serialized through a per-index DB
writer actor, supervised by a registry actor that spawns writers on demand.
Writers keep a cached write connection with a 5-minute idle timeout, and the
supervisor runs 5-minute health checks that verify `index.db`/`storage.db`
existence plus a read-only ping against `index`/`storage` only.
Writer connections attach `index` + `storage` only; `user_data` is not attached
for write transactions.

## Job system

When `upstreams.api.local = true`, `/api/jobs/*` is implemented locally and
the cron scheduler runs in the gateway. Local mode means the gateway owns the
databases outright: do not run the Python server's cron (or the Python server
at all) against the same data folder, or extraction jobs will be scheduled
twice. A global job-queue actor holds the in-memory queue and running job
state, and a job-runner actor executes one job at a time. File scan jobs
(`folder_rescan`, `folder_update`) run through `FileScanService`, which writes
via the index DB writer actor. Queue status returns the running job first, then
queued jobs, plus a bounded process-local outcome list for the 256 most recent
completed, failed, or cancelled jobs. Queued/running jobs can be cancelled via
the jobs API.

If the server stops abruptly, start it again from the same root with a
writable local API. A private marker in `runtime/active-extraction.json`
lets it identify the interrupted extraction and show it as `cancelled` in
**Job History** and **Failed Files → Job Errors**. File counts reflect
committed outputs. The displayed end time is the last progress report
because the exact stop time is unknown. The queue is in memory. Rerun
the job to process unfinished files. This recovery leaves the configured
atomic cleanup policy in effect.

Read-only startup leaves the marker alone. An older job, a missing marker,
a changed database identity or a crash before the marker was written can
leave an unfinished entry showing as running until the next extraction.

File scan jobs honor the `filescan_filter` (PQL `Match`) during stage-1/2
filtering, and apply `job_filters` entries that include `file_scan` after
scans to delete files that violate those rules.

When opening original images, full scans, backfills and continuous scans
share an estimated memory budget across databases. It is roughly one
eighth of detected host or container RAM, up to 4 GiB. If a single
image exceeds the budget, it can run alone. The per-image limit
`jobs.image_decode_memory_limit_mb` still applies. Codec buffers and
other work can add to process memory.

Extraction jobs have a separate input budget,
`jobs.intermediate_data_budget_mb`. The gateway reserves space before
reading still images for prediction or MD5 lookup. Small files can load
together. A larger file can use the whole budget, and slicing an image
uses the whole budget during decoding and encoding. The gateway keeps
space for the resulting inputs through upload and any retries.

An individual image can exceed the budget. Its decoded pixels, crops and
encoder buffers can require several times its file size. Other inputs,
including GIFs, videos and documents, are prepared before their encoded
data is charged. Lower `jobs.loader_concurrency` to reduce overlapping
preparation of those inputs.

An empty included directory is accepted when the selected index database has
no indexed files beneath it, allowing a new database to begin with a future
watch target. If indexed rows already exist beneath an empty directory, full
and continuous scans reject that root: the apparent emptiness may be a
temporarily unavailable external drive or network share, and accepting it
could delete valid indexed entries.
The system config now parses `job_filters`/`filescan_filter` as PQL objects;
invalid PQL in config will fail to load (matching Python behavior).

Continuous file scanning is independent of the job queue and is controlled per
index DB via the system config `[continuous_filescan]` section. A supervisor
actor spawns one continuous scan actor per enabled DB. Each actor creates a
`file_scans` row with path `"<continuous>"` while active, uses notify-based
watchers to react to filesystem changes, and writes through the index DB writer
actor. Continuous scanning pauses automatically when a full rescan or folder
update job starts on the same DB and resumes afterward. If
`[continuous_filescan].included_folders` is set, watcher roots are limited to
those paths; they must be under the DB’s global `included_folders` and not under
`excluded_folders`, otherwise continuous scanning is disabled for that DB until
fixed. To force polling (e.g., for unreliable shares), set
`[continuous_filescan].poll_interval_secs` to a number of seconds (uses
the hierarchical directory-mtime poller instead of native events). An idle
poll pass stats each directory and enumerates only directories whose mtime
changed; it does not rescan or hash every file. Polling detects entry changes
but not necessarily in-place file edits, so scheduled full scans remain the
ground truth. There is no separate continuous-scan exclude list; the database's
global `excluded_folders` still apply.

Audio extraction (Whisper transcription and CLAP audio embeddings) decodes one
audio track per file by default, the main one: tracks flagged default come
first, then tracks with more channels, then file order. A model whose
registry entry sets `input_spec.opts.max_tracks` decodes up to that many
tracks in the same order; a later track that fails to decode is skipped with
a warning, and only the main track can fail the item. The track count comes
from the file scan, which records it again only when the file changes, so a
file whose scan recorded no audio track is processed with no audio input.

### Upgrading CLAP audio embeddings

Earlier releases passed 16 kHz audio to CLAP as if it were 48 kHz.
The bundled models now receive 48 kHz audio. Existing embeddings keep
their model IDs and stay searchable. A rescan or another extraction
skips files that already have embeddings, so old and corrected results
can appear together. The first writable upgrade checks each index for
stored vectors from the bundled models and logs the affected model IDs.
This check cannot determine the original sample rate. An index already
upgraded by a development build may have no warning.

Keep an offline backup before removing any data. Repeat these steps
**for each index database** containing older CLAP embeddings.

1. Open **Scan → With Existing Data** and note the CLAP models with data.
2. In **CLAP Audio Embeddings**, select only the affected models. Click
   **Delete Data From Selected**. This queues deletion of their extracted
   data in this index. It leaves the original files and other models alone.
3. In the same model tab, select the models again and click **Run Job(s)
   for Selected**. You can queue the run immediately because deletion runs
   first. A model already on the schedule can instead rebuild at its next
   scheduled run. After deletion the model disappears from **With Existing
   Data** until it has results again.
4. Check Job History and Job Errors before relying on the rebuilt index.

The equivalent API deletion is
`DELETE /api/jobs/data/extraction?index_db=<database>&inference_ids=clap/<id>`.
Check the database and model ID before submitting it.

For a custom CLAP group using the bundled checkpoints, set
`metadata.input_spec.opts.sample_rate = 48000`. The current registry fills
in a missing decoder rate from the model's `config.sample_rate` (48,000 Hz
by default) for CLAP audio tracks. If the two rates differ, it uses the
model's and logs a warning.
Older inference servers may omit the rate, causing 16 kHz decoding.
Upgrade all endpoints together and refresh the gateway's cached metadata
before rebuilding. A raw array of audio samples carries no rate, so direct
callers must supply audio at the model's expected rate.
The shipped processors can sample a random ten-second window from longer
tracks. Repeating an extraction can therefore produce a different vector.

### Server memory after jobs

On Linux the server caps glibc's allocator at four arenas and returns freed
memory to the OS when a job ends and, at most every 10 s, at a moment with no
request or job in flight, so its resident memory falls back to about its idle
level instead of keeping the buffers of finished work. CPU inference
workers and APUs trim after each batch. Discrete CUDA and ROCm workers
default to four arenas and reuse host memory while predictions keep
arriving. They trim one second after the last prediction, after a failed
request, or when the server asks the worker to release memory. During a
busy job, a GPU worker's resident memory can therefore stay near its peak
between batches.

CPU workers using glibc default to 16 MiB (16777216 bytes) for both
`MALLOC_MMAP_THRESHOLD_` and `MALLOC_TRIM_THRESHOLD_`. Compared with
128 KiB, this reduced prediction time by 10.8% for docTR and 14.3% for
OpenCLIP ViT-B-32 in two Linux CPU tests. Average peak RSS per six-page
docTR run rose by 78 MiB and the highest OpenCLIP prediction peak rose by
33 MiB. Memory left resident between calls also reduces room for other
workers. Results depend on the workload.

If memory is tight, set `MALLOC_MMAP_THRESHOLD_=131072` and
`MALLOC_TRIM_THRESHOLD_=131072` before starting the server to use
128 KiB for both. The server honors each variable independently.
These glibc settings do not apply on Windows or macOS.

## Local inference (inferio orchestrator)

With `[inference_local].enabled = true` the gateway serves `/api/inference/*`
itself: it parses the inference TOML registry, spawns Python worker processes
(`python -m inferio_worker`) on demand, manages the LRU/TTL model caches, and
batches concurrent predict requests at dispatch time. The HTTP surface is
wire-compatible with the Python inference server (multipart predict requests,
octet-stream / multipart-mixed / JSON responses, `/metadata` with mtime-gated
registry reload), so the web UI and all gateway-internal clients work
unchanged. The routes stay behind the policy layer, which strips DB query
parameters for inference paths just as it did for the proxy.

`GET /api/inference/health` (additive; no Python counterpart) reports
orchestrator observability: top-level `status` ("ok"/"shutting_down"),
`shutting_down`, `registry_ok`, `model_count`, and a `models` array with, per
loaded model, `inference_id`, `generation`, `cache_keys`, `replicas
{total, free}`, `queue_depth`, `in_flight_windows`, `last_grant_units` and
`last_window_items` (null until the first window dispatches),
`total_predict_requests`, and `total_batches`, plus a `prewarm` section
`{enabled, lazy, warm: [{impl_class, state}]}` where `state` is `"warm"`,
`"spawning"`, or `"failed_prepare"`. When local inference is disabled the path
proxies upstream (a Python upstream 404s it) with a 10 s deadline, and while
the gateway holds the upstream frozen it answers 504 at once; see
`docs/inferio-transport.md`, "Health".

For unfinished files, open **Failed Files → Job Errors**. When available,
the History ID identifies the run in **Job History**. Correct the cause
and run the job again. An entry here leaves the file eligible for retry.

- **HTTP 429** means the server or proxy is rate limiting requests. Allow
  the limit to reset or reduce the request rate.
- **HTTP 502 or 503** can mean a proxy rejected a request or its queue
  timed out. Check server availability and the proxy's upstream connection
  limit. A proxy translating HTTP/2 to HTTP/1.1 may need one upstream
  connection per active prediction. Allow extra capacity for
  `/api/inference/health`. If checks queue behind long predictions and
  nothing else answers, the gateway can declare a healthy server frozen.
- A **503** with `model_unloaded` means the model was unloaded or the server
  stopped accepting work before this prediction started. The client can
  retry it. A **503** with `load_cooldown` tells you when to try the model
  again. Check the reported cause first.
- **HTTP 504** may mean the server is still processing the upload. The
  gateway leaves that item for a later run even when another server is
  available. Check the proxy's read timeout against the longest prediction
  you expect.
- A **keep-alive timeout** during an HTTP/2 upload can indicate a congested
  uplink even if health checks succeed. The gateway sends prediction data
  in small chunks so a PING can pass between them. Bytes already queued
  on the link can still delay its answer past 30 seconds. Check available
  upload bandwidth and proxy buffering. Long predictions can continue
  while the connection and server respond.

An incomplete upload, a server too busy to read the request, a lost
connection or a worker that died gets one whole-item retry per run. A 413
splits the request in two and sends both halves. An input refused even on
its own is handled by whose limit refused it:

- **The inference server's own limit** (a typed `request_too_large`): the
  file is recorded as a `resource` failure and listed in **Failed Files**,
  and later runs skip it. After raising the limit, retry it from Failed
  Files.
- **Any other 413**, normally a reverse proxy's body limit: the file fails
  for this run only and is listed under **Failed Files → Job Errors** with
  the limit to raise. It is not skipped later: raise the limit and run the
  job again.

An input refused on its own gets no further whole-item retry in that run.
Neither limit marks the media as corrupt. Job Errors show local guidance
and omit proxy error pages and request URLs.

A `completed` extraction has accounted for every selected item. Check
**Failed Files → Extraction Failures** for recorded input or resource
failures. A `partial` run left some items unfinished. A systemic failure,
an early abort or a failed final job record can make a job `failed`. If
every inference endpoint stops answering its health checks, the job stops
preparing files and ends `partial` if some work succeeded, `failed`
otherwise. Cancellation waits for the running tasks to stop and for
pending output writes before the next job starts. If the job already
finished, a late cancellation keeps its actual outcome.

When host RAM is short, Auto runs smaller batches, down to one input at a
time, rather than failing them. While another model's batch holds the RAM,
it waits up to 0.4 s first.

If an extraction task panics, the job lets other items finish and reports
failure. Check the server logs and rerun the job for unfinished items.

One reading that can look odd: `replicas.free` may briefly dip with
`in_flight_windows` still at 0. That is a replica away answering a `trim` —
the orchestrator asking an idle model to hand back its allocator pool (see
VRAM budgets above). It is hygiene, not work, so it moves neither the window
counters nor `total_batches`.

### Prewarming

Process start and heavy library imports dominate model load latency, so the
orchestrator keeps one *prewarmed* worker per impl class: spawned,
handshaken, and with the impl's optional `prepare()` classmethod already run
(imports only — no weights, no VRAM). Loading any model of that class claims
the parked worker (skipping the slow part); the pool never expires by design
— it exists precisely for the moment after the loaded model's TTL has passed.
Three mechanisms fill the pool:

- **Eager** (gateway mode): at startup and every minute, the search-usable
  embedding models with data across your index DBs (the same selection as
  `preload_embedding_models`) are mapped to impl classes and kept warm, so
  the first embedding search after a restart is fast. Opt a DB out by
  setting `prewarm_embedding_models = false` in that DB's `config.toml`.
- **Lazy**: after any model load, one warm worker of its class is kept for
  next time. Extraction jobs opt out via the additive `prewarm=false` query
  param on load/predict (absent = true; old Python servers ignore it).
- **`always_warm`**: impl classes warmed unconditionally at startup — the
  only eager mechanism in the `inferio` subcommand, which scans no DBs.

When `upstreams.inference` is empty and local inference is enabled, the
gateway synthesizes a loopback entry pointing at itself so search, jobs, and
cron preload work with zero extra config. Explicitly configured endpoints are
left untouched — you can mix the local orchestrator with remote inference
servers; entry order still decides which endpoint serves search/metadata and
which ones take jobs.

```toml
[inference_local]
enabled = true
# All optional:
# python = "python/.venv/Scripts/python.exe"  # default: the managed venv
#                                     # (python/.venv), then the legacy root .venv
# impl_dirs = ["python/inferio/impl", "inferio_custom"]
# config_dirs = ["python/inferio/config", "config/inference"]
# pythonpath = ["python"]
# default_max_batch = 32
# sweep_interval_secs = 10
# handshake_secs = 30
# load_secs = 600
# unload_grace_secs = 10
# terminate_grace_secs = 5
# port = 7777        # `inferio` subcommand listen port (default: server.port)
# max_concurrent_loads = 1             # model loads at once per GPU
# load_failure_cooldown_secs = 2       # per-model cooldown after a failed load,
# load_failure_cooldown_max_secs = 300 #   doubling up to the max; 0 disables it

# [inference_local.prewarm]
# enabled = true          # master switch for the warm-worker pool
# lazy = true             # keep one warm worker per class after each load
# always_warm = []        # impl classes warmed unconditionally at startup

# [inference_local.vram]  # per-GPU admission budget (see below)
# margin = 0.10           # headroom over OTHER processes' VRAM usage
# cap_fraction = 0.90     # admission share of device capacity (off by default)
# batch_sizing = "balanced"           # or "throughput": what a larger batch must gain
# knee_max_bucket_dispersion = 0.20   # how noisy a batch size's rate may be and still count

# [inference_local.vram.gpu."GPU-1a2b3c4d-5e6f-7890-abcd-ef1234567890"]
# margin = 0.25           # per-gpu override; absent keys inherit

# [inference_local.python_env]  # managed venv policy (`panoptikon setup`)
# accelerator = "auto"    # "auto" | "cuda" | "rocm" | "mps" | "cpu"
# auto_setup = true       # run setup at startup when python/.venv is missing
```

#### VRAM budgets (`[inference_local.vram]`)

Batch sizes for local inference are chosen automatically: the orchestrator
keeps a per-GPU ledger of what every worker holds, fits a memory cost model
per model from its own measurements, and sizes each batch against live free
memory. When both memory settings apply, the smaller admission budget wins.

- **`margin`** (default `0.10`, on) — headroom over what *other* processes on
  the GPU are using: `usable = total − other_used × (1 + margin)`. This is
  the desktop lever: it keeps a game, a browser, or the compositor from being
  pushed out. Our own workers are never inflated by it — their footprints are
  measured, not guessed — so on a headless server, where other usage is ~0, it
  costs nothing. It is a fraction, not a percentage: anything above 1.0 is
  clamped to it at load with a warning, so `margin = 10` withholds as much
  again as other processes use rather than being read as "10 %".
- **`cap_fraction`** (default off) limits the share of device capacity
  used to admit work. Auto keeps a reserve inside that share and checks
  physical memory separately. For example, on a quiet Linux GPU with
  10,000 MiB and a 50% cap, the default 3% floor leaves 4,850 MiB for
  workers. On the `CPU` device the RAM floor applies inside the share.
  The system-wide RAM reserve still protects other applications.

  Actual usage can exceed the share. A batch can cost more than estimated,
  and the GPU allocator can keep freed blocks for reuse. If `charges_mb`
  exceeds `limit_mb`, health shows zero `headroom_mb`. The ledger deducts
  the excess before crediting reusable GPU memory toward the next grant.
  Leave room for other services. Use device isolation if they require a
  guaranteed physical partition.
- **`batch_sizing`** (default `"balanced"`) — how much faster a larger batch
  must be to be kept. `"balanced"` asks for 5 % per doubling of the batch size
  on a GPU, and for 15 % where models use the RAM other programs need (the
  `CPU` device, a Mac's GPU, an AMD APU). Its tests run at most twice the
  current batch size. `"throughput"` asks for 2 % on every device, and its
  tests run up to four times the current size. Use it on a machine that does
  nothing else: some models get a few percent faster, some slower, and the
  largest batches take two to three times the memory. Both stay within the
  limits above and shrink when memory runs short.
- **`knee_max_bucket_dispersion`** (default `0.20`, or `0.35` on the `CPU`
  device) — how far the throughput measurements of one batch size may
  disagree, as a relative median absolute deviation, before that size has no
  rate. A size without a rate cannot be compared with its neighbours, so the
  working batch size (`knee_units` on `/api/inference/health`) does not move
  on it. The default was derived from quiet GPU series at 0.003 and 0.052; a
  quiet CPU host measures 0.13–0.20 at the sizes it runs, which is why that
  device ships its own. Raise it on a host whose batch size never moves
  because its measurements scatter; lower it to require steadier evidence.

A model on a GPU is sized against host RAM as well. The RAM its batches use
for decoded inputs, preprocessing and outputs is booked against the `CPU`
device's budget, so its batch size stops growing where RAM runs out, even
when VRAM has room. On a discrete GPU, Auto can reuse local measurements of
host RAM after a restart. A new worker still measures its own memory at load.
Without enough matching measurements it starts with small batches.
When memory is tight, the first window uses a smaller batch to leave room
for inputs that cost more than the saved estimate.
Before each batch the worker checks available RAM again. On Windows,
the lower of free physical memory and available commit sets the limit. On
Linux with strict overcommit (`vm.overcommit_memory = 2`), the commit room
left (`CommitLimit` minus `Committed_AS`) also bounds it.
If memory has fallen, Auto allows for fixed costs such as startup before
calculating how many items still fit. It always tries at least one item.

If a model recovers from an allocation failure by processing smaller chunks,
Auto uses the reported smaller chunk size as a cap for the rest of that
window. The next window follows the server's updated memory budget.
The Qwen3-VL embedding models recover this way on CUDA, ROCm and CPU.

Auto allows for the largest input when reserving memory for a batch.
A long document or large image can still exceed the available memory
even if processed alone.

Token-priced text models are sized by one token per 4 bytes of text.
Digits, OCR noise and markup can use up to one token per byte, and a
batch pads every text to its longest one. On every device the worker
counts the actual tokens of each text for Qwen3-VL (including its prompt)
and for the Sentence Transformers models, and uses the larger of the two
numbers when building batches. Where the model specifies a token limit, Auto reserves extra room for a single dense text up to that
limit without increasing the batch size.

If another application needs memory on a discrete GPU, Auto can ask a
worker to return cached memory before starting the next batch. When an
idle model resumes with a large cache, Auto refreshes an old reading
first. A sudden change can still go unseen until the next reading.

On CUDA and ROCm, the worker checks whether PyTorch supports fused
grouped-query attention. If the check runs out of memory, the worker
expands key and value heads for that data type and retries the check the
next time it loads a model on that device.

Auto pauses batch-size trials near the end of a job. For clients without
a remaining item count, it waits for sustained demand before trying a
different size. The usual memory limits apply throughout.

When macOS starts paging, Auto reduces batches even in CPU-only mode.
It rechecks available memory before loading another model when it can.
As pressure eases, successful full batches let Auto increase the size
again. If returning to a larger batch triggers more paging, Auto lowers
the limit until memory pressure returns to normal.

If Metal runs out of memory even at one input and its retained pool
leaves no room despite free system memory, the server stops that worker.
The affected inputs remain eligible for retry. A fresh worker starts with
a smaller batch limit when possible. Repeated failures pause reloads.
Free memory or check the GPU-MPS limit before retrying.

On Apple Silicon, Auto leaves extra room for Metal's memory pool from
the first batch. It uses measured memory for repeats and leaves extra
room again when trying a larger batch, since the driver can reserve
memory in large steps. Before starting a worker, Auto checks a model's known
size only against the whole Mac: it refuses one that could never fit, not
one that other apps leave too little room for now. M3 Macs include measured
load
sizes for the 2B and 8B Qwen3-VL embedding models. On Metal, those models
compute large attention matrices in smaller pieces. This can take more
time on long texts but keeps the full context. For text alone, the
worker pads similar token counts to a common size. This reduces the
memory macOS retains as text lengths vary. M3 Macs include initial text and
image estimates for both sizes.

Host RAM is budgeted more carefully than VRAM, because running out of it
kills a process instead of failing an allocation. The `CPU` device, and on a
Mac the GPU, always keep a tenth of the machine's RAM free (at most 16 GiB;
at least 2 GiB, or a quarter of RAM on a machine under 8 GiB): `margin` can
raise that reserve, never lower it. So under
`[inference_local.vram.gpu."CPU"]`, `margin = 0` and `cap_fraction = 1.0` do
not hand over all of RAM: the reserve is still kept. A model on a graphics
card with its own memory needs little RAM, so when free RAM is close to the
reserve or below it, each batch may still use an eighth of what is free.
On Linux, Auto also accounts for visible cgroup v2 limits, including
systemd’s `MemoryMax`. If another service in the same slice uses RAM,
the slice can have less memory left than Panoptikon’s own limit allows.
Restart Panoptikon after changing the limit to refresh the detected capacity.

Panoptikon counts half of the reclaimable kernel slab as used on Linux and
asks the kernel to prefer inference workers if it must kill a process.
The kernel can usually reclaim most of it, but not always in time, above all
the cache of ZFS. After scanning millions of files Auto can therefore hold
back some GiB the kernel would have returned.
The kernel makes the final choice. If you run Panoptikon as your own systemd
service, set `OOMPolicy=continue`: by default systemd stops the whole service
when the kernel kills one worker. After a suspected memory kill or a native
crash during inference, Auto initially caps the affected model on that device at half
the failed batch size, or at that size if the batch was a single input. After
12 full clean windows at the cap, Auto can try twice that size. Two clean windows there
lift the cap. Repeated kills increase the wait.
On the CPU, on a Mac, and on a discrete GPU with a saved host RAM profile, the
reduced limit survives a restart on the same build and PyTorch version. Cards of the same architecture
share that profile. The clean-window count starts over after a restart.

If `CUDA_VISIBLE_DEVICES` selects cards by number, or is not set on a PC with
different NVIDIA cards, Auto may learn the card’s identity only when the worker
loads: CUDA alone knows which card it puts first. Auto still budgets host RAM for
each such load when the NVIDIA inventory is available: at least 3 GiB, or
more when a stored profile of any card CUDA could select, or an earlier
load of the same model, needs more. Use a GPU UUID
to let Auto account for that card’s VRAM before the first load.

Overrides are per **GPU instance**, keyed by GPU UUID (`nvidia-smi -L`
prints them; ROCm keys its GPUs differently — see below), not by card model
and never by CUDA device index — an index is
not stable across reboots or `CUDA_VISIBLE_DEVICES` changes. Cards of the same
architecture therefore share their calibration data but can carry different
budgets, which is the point: the one driving your monitors wants a bigger
margin than its twin. An omitted key in an override inherits the section
default.

**Calibration profiles are keyed by GPU architecture, not by card model.** A
5070 and a 5090 are both `sm_120`: they pick the same attention path and the
same cuDNN algorithms, so a model costs the same memory per image on both. What
differs is throughput and total VRAM, and a profile stores neither — the
orchestrator reads your card's real capacity from the driver every time. So a
profile measured on the bigger card *prices* windows on the smaller one, and
the same rule is what lets one measurement serve a whole GPU generation.
Profiles record the card they were first measured on as provenance.

Panoptikon ships baseline profiles for Linux CUDA on `sm_86` (for example
RTX 30-series) and `sm_120` (for example RTX 50-series), and a few for Apple
M3 under MPS (`python/inferio/config/calibration/`, replaced on upgrade). Windows, ROCm and
other architectures have none, so a first run there starts from the
registry's conservative seed and measures.

Where you put a profile someone else measured decides how far it is trusted.
Copied into the baseline directory (`config/inference/calibration/`, beside
your model registry; it overrides the shipped one on an identical key), a
profile with a fit supplies the memory price, its largest measured batch as
the growth anchor and its working batch size as the size the run opens at.
Your machine still checks all of it against live free memory, prices it with
a wider margin until local measurements confirm it, and trials neighbouring
sizes before it keeps any size of its own. Dropped into the local store
(`<data folder>/inferio/calibration.toml`, the file the orchestrator writes
itself) it is treated as this machine's own measurement: its samples, its
host-RAM measurements and its wait before the next trial carry over too, and
the wider margin does not apply. Copy shared profiles into the baseline
directory.

Two details of how these keys are read. **Leaving `margin` commented out is
not the same as writing `margin = 0.10`.** An absent key means you have
expressed no opinion, so the orchestrator applies its own default fraction
*and* caps the resulting reserve at 1 GiB, which stops the margin making the
last few gigabytes of a busy GPU unusable; a margin written in the file is
honoured verbatim and uncapped, because it is a statement about your machine.
Except on a Mac, the default reserve is also at least 3 % of the GPU (at most
1 GiB): with little else on the card a tenth of other usage is a few MiB, and
batches sized to fill the card would run at its physical limit.
Where a full NVIDIA GPU spills to system RAM instead of failing (Windows, WSL2,
Docker Desktop), the default reserve on each CUDA GPU is that 1 GiB flat:
another program's growth into the last gigabyte would spill our batches
silently and make inference several times slower. On an 8 GiB card that
reserve is an eighth of the memory, which only a model whose batches would
otherwise fill the card gives up. On Linux, before an NVIDIA GPU worker
runs a batch larger than any since it last released its cached GPU memory,
it releases that cache first when the free memory above the reserve could
not hold the batch. This makes it less likely that the batch uses memory
held in reserve. The Desktop app edits `margin` under
Server → GPU memory.
That is why the shipped configs carry these keys as comments — an uncommented
default would freeze on your disk and never track a later change. And UUID
keys are matched **case-insensitively but exactly**: copy a UUID out of a log
in any case and it will be found, but there is no prefix matching (unlike the
abbreviations CUDA itself accepts). Keep one
`[inference_local.vram.gpu."…"]` table per GPU. Startup rejects duplicate
device keys even if the case difference is in an enclosing table name,
such as `GPU` and `gpu`.

`GET /api/inference/health` reports each GPU's `margin`, `cap_fraction`,
`limit_mb` and `headroom_mb`. The `reserve_mb` and `reserve_rule` fields
show which reserve applies at the tighter limit.

Auto remembers the highest measured memory cost for each batch size in
its recent history. A cheap input can no longer erase a higher estimate.
It keeps extra headroom until it has at least five local observations at
two or more sizes. Before it can fit a curve, Auto uses measured costs
for repeat batches so a short job can leave memory for other models.
On Apple Silicon, an allocation that ended between samples can look free.
Auto excludes these zero readings from the cost estimate.

Auto can try larger batches quickly when a model starts. Once it has
established a working size, it checks that a speedup repeats before
increasing that size. You may see the worker alternate between its usual
batch size and a larger one. This helps distinguish a real gain from a
brief change in system load. Other applications can still skew timings,
so compare performance under similar load. `batch_sizing` sets how much a
larger batch must gain.

When Panoptikon can monitor system RAM, Auto reserves it for each discrete
GPU worker before loading, even on the first load after a restart. Multiple
cards share that budget. To allow for temporary copies of weights and worker
startup, Auto estimates 1,536 MiB plus the largest available GPU footprint
for that model and device, or 3,072 MiB total without a positive measurement
or profile. A higher resident memory reading from a previous load in this
session takes precedence.

These estimates only reserve memory. If less is free, Panoptikon logs a
warning and loads the model anyway.

If an inference worker crashes, queued requests can run on a fresh set of
workers. Other workers have up to the configured unload grace period to
finish their current batches. A possible system memory kill triggers
immediate teardown instead. Three consecutive fatal predictions for the
same model and device, each within five minutes of the last, pause further
loads, including for models without automatic sizing. For crashes that are
not a system memory kill the limit is ten once the model has answered a
request, since a few damaged files may each crash it. The pause lasts for
`[inference_local].load_failure_cooldown_max_secs` (five minutes by default).
Setting this maximum to zero removes that pause.

For models priced by item count, a manual batch cap also limits how many
items Panoptikon reserves memory for per batch. For models priced by pixels
or tokens, the size of each input still determines the memory budget.

If a batch runs out of system RAM on a discrete GPU, automatic sizing
temporarily reduces the number of items per batch. It leaves the GPU memory
estimate alone unless the worker also reported a GPU failure. After three
failures on single items, Panoptikon pauses retries of that model on that
device for the same configured period. Freeing system RAM may help if the
failure recurs.

#### Where automatic batch sizing applies

**Max Batch Size** limits the number of items in a batch. Auto can choose
a smaller batch. The first positive number wins, in this order: the job's
own limit (a manual run's field, or the number stored on a schedule entry),
the model's setting, the group's setting. With no limit at any level, Auto
chooses the size.

The schedule and queue show **From settings** when the job has no explicit
limit. Extraction checks the model and group settings when it starts.
When you add a model to the schedule with a numeric limit, the schedule
keeps that number even if you later change the group to Auto. Remove and
re-add the model to pick up the new setting.

Each scheduled entry runs independently, including entries for the same
model. **Remove Selected** removes only the checked entries. If the
schedule changes during removal, check the current list and select the
entries again. With a matching gateway, a save also checks the configuration
version read just before the edit. If another save wins in between, review
the latest settings before trying again. A read-only server refuses saves.

##### Batch sizes after an upgrade

Before Auto, a stored batch size was the size every batch used, and nothing
recorded whether you chose it: the setup wizard and the Scan page saved the
model's default, and scheduling from Scan copied the group's number into the
schedule. Once per index database, on its first start under this version,
Panoptikon therefore compares each stored number in that database's
`config.toml` (group settings, model settings and schedule entries, each on
its own) with the default that row had in the releases before Auto: 4 for
Florence-2, VLM and Whisper, 5 for tag matching, and 64 for tags, docTR and
EasyOCR, text embeddings, CLIP and CLAP. A number equal to that default is
removed, so the row uses Auto. Any other positive number stays as a maximum
at the same level. A custom group, or a model id no release shipped, keeps its
positive number, because its old default is unknown. If you reuse a
built-in group or model ID in a custom registry, the comparison still
uses the released default for that name. Check those settings after
upgrading. Zero and negative values are cleared. Older releases could
clamp a nonpositive group or model size to one item. If you need that
limit, set a maximum of 1.

| Stored before the upgrade | After the upgrade |
|---|---|
| Florence-2 group 4, nothing else | Auto, which can grow past 4 where that is faster |
| docTR group 4 (default 64) | Maximum 4, including on the first scheduled run |
| tags group 128 (default 64) | Maximum 128; Auto may use less |
| tags group 8, model 64, schedule 64 | Model and schedule cleared; the scheduled job inherits 8 |
| tags group 8, model 6, schedule 3 | All kept: the scheduled run uses 3, a manual run of that model 6, the group's other models 8 |

A cleared schedule entry inherits the model maximum or, if absent, the
group maximum. This takes effect on the first unattended run. For example,
a schedule that used the old default of 64 can now use up to 128 if you
set 128 for the group. That also applies when the host cannot measure the
model's memory use. A number you enter after upgrading survives restarts
even if it equals an old default. The migration runs once per database.
The server log lists what was removed and what was kept.

To return a group to Auto, clear its maximum on the Scan page. When
you schedule a model from Scan, the schedule copies its current maximum.
If you want an existing schedule to follow later settings changes, stop
the server and remove `batch_size` from that entry under `[[cron_jobs]]`
in the index database's `config.toml`. To clear a model-specific maximum,
remove `default_batch_size` from its `[[job_settings]]` entry. Restart
the server and check the effective limits on the Scan page. A group
maximum still applies where there is no more specific override.

If the migration cannot read or write the settings, or `config.toml`
itself is a symbolic link, the server logs a warning and leaves the file
alone. Old defaults that remain in a readable file still act as limits.
The server records this attempt, so check the settings after repairing
the file. Read-only mode defers migration until the next writable start.

On an older index that still needs the job history migration, the Scan
page shows **Job History** using outcomes derived from the existing log.
Failure reasons and per-item **Job Errors** are unavailable until a
writable start migrates the index. The migration cannot recover details
that earlier versions never recorded.

Keeping a non-default number matters most where Auto cannot measure memory
(the *backstopped* rows below): there a job with no maximum runs at the
registry default, 64 items for tags and docTR.

Automatic sizing replaced the manual batch-size setting, so where it does not
apply is a decision rather than an omission. *Calibrated* means a real
admission budget, per-model cost fits and stored profiles; *backstopped only*
means the unpriced path (your cap, then the registry default, then
`default_max_batch`) with the impls' OOM-retry halving underneath; *out of
scope* means we do not ship a torch build for it at all.

| Host | Status | Device key |
|---|---|---|
| NVIDIA CUDA (Linux, Windows) | calibrated | `GPU-<uuid>` |
| AMD discrete GPU, ROCm (Linux) | calibrated | `GPU-<unique_id>` / `GPU-BDF-…` |
| AMD APU / iGPU, ROCm (Linux) | calibrated (carve-out + GTT) | `GPU-<unique_id>` / `GPU-BDF-…` |
| Apple Silicon, MPS | calibrated | `GPU-MPS` |
| No accelerator (CPU) | calibrated (system RAM) | `CPU` |
| Ambient `*_VISIBLE_DEVICES` restriction, Slurm-managed hosts | backstopped only | — |
| Partitioned GPUs (MI300-class CPX/NPS) | backstopped only | — |
| Unknown inventory (no/failed `nvidia-smi`, unreadable sysfs, or a CPU host whose total RAM could not be read) | backstopped only | — |
| Remote inference upstreams, `none`-class models † | backstopped only | — |
| DirectML (incl. Windows APUs), Intel XPU, Jetson, Intel Macs | out of scope | — |

† A model whose memory never passes through an accelerator allocator is
unpriced on a GPU host by design — its real VRAM is accounted for in the
GPU's *external* term instead. On a **CPU** host there is no such gap: its
resident memory is the same memory the device is made of, so it is measured
(`base_method: "rss"`) and priced like any other model. `none`-class models
stay unpriced everywhere, since they declare that nothing about them scales
with batch size. In the shipped registry these are the Moondream tagger and
VLM models, tag matching, Whisper, the Jina API models and the three EasyOCR
models. EasyOCR reads one page at a time (`config.enable_batching = false`), so
its memory does not grow with the batch; a batch only decides how many pages
one request carries.

The three unified-memory rows — APU, Apple Silicon and CPU — are budgeted
against memory the whole machine shares, so their free reading is clamped by
what the OS says it can actually deliver and a worker killed by the OS
mid-batch is itself recorded as a negative sample
(`docs/unified-memory-admission.md`). MPS pricing has run on an M3 Mac,
including memory pressure and paging. APU pricing has been tested with
fixtures only, never on an AMD APU.

A model's `metadata.accelerators` list takes precedence over its group's
list. When the list omits the host accelerator, Panoptikon uses the CPU
only if the list includes `cpu`. Explicit device pins still apply. Whisper
uses CTranslate2 on NVIDIA CUDA or the CPU. Its batch size stays unpriced,
but on CUDA the worker can report its own device memory through NVML so
other models take it into account. The dots.ocr registry entry requires
CUDA or ROCm and a compatible FlashAttention 2 installation. Panoptikon
does not install FlashAttention 2. Florence-2 on Apple Silicon (MPS) was
observed to grow its memory with every batch. Prefer another captioning
model there.

If another worker holds the space needed for a single item, the dispatcher
can wait briefly without reserving more memory. It may still attempt that
item. After six consecutive failures at the minimum batch size under device
contention, the server stops trying that model on that device for two
seconds. Each further pause is twice as long, up to
`load_failure_cooldown_max_secs`, until five minutes pass without one. Once
the other workload finishes, that contention alone cannot leave the model
marked too large. A batch budget estimates memory use. Driver allocations
and individual inputs can still exceed it.

#### Windows note: the driver's sysmem fallback

On Windows the NVIDIA driver defaults to spilling over-committed VRAM into
system RAM instead of failing the allocation ("CUDA - Sysmem Fallback
Policy", default on since driver ~536). An over-admitted batch therefore
never raises an out-of-memory error — it silently runs several times
slower. When a batch takes more memory than the card had free (for a
single input, over 512 MB more), the worker backs off as if it had seen an OOM, but each detection costs one slow
batch. Setting the
policy to **"Prefer No Sysmem Fallback"** (NVIDIA Control Panel → Manage 3D
Settings, driver ≥ 546; globally or just for the interpreter that runs the workers: the
`python.exe` in the folder on the `home` line of the venv's `pyvenv.cfg`,
or the `[inference_local].python` interpreter, or its `home` interpreter if
it is itself a venv; the venv's own `python.exe` is only a launcher)
restores a crisp OOM signal, which the calibrator handles faster and more
precisely. Recommended on machines used primarily for inference; on a
machine that also games, the global setting trades the slowdown for hard
failures in other applications, so prefer the per-program form there.

#### AMD GPUs (ROCm)

Everything above runs on ROCm too: per-GPU budgets, admission, calibration
profiles and idle trim. The inventory comes from the kernel
rather than an SMI CLI — KFD topology
(`/sys/class/kfd/kfd/topology/nodes/`) for enumeration and identity, amdgpu's
`mem_info_vram_{total,used}` for capacity and live usage — so nothing
admission-critical depends on `amd-smi`/`rocm-smi` being installed, on PATH,
or on holding its JSON schema still. GPUs are keyed
`GPU-<16 hex>` from the fused KFD `unique_id`, or `GPU-BDF-0000:03:00.0` when
the GPU has none (the kernel fills it on GFX9+, and not even there
universally); either form works as a `[inference_local.vram.gpu."…"]`
override key, and `/api/inference/health` prints whichever the probe
resolved. **Quote the key.** The `GPU-BDF-…` form contains colons and dots,
which TOML does not accept in a bare key, so it must be written as a quoted
key — `[inference_local.vram.gpu."GPU-BDF-0000:03:00.0"]`, and likewise
`gpu."GPU-BDF-0000:03:00.0" = { margin = 0.2 }` in inline form. Unquoted, the
dots make it a nested table and the colons are a syntax error. Device keys are
matched **case-insensitively**, but two keys in one file differing only in
case are rejected. Calibration profiles key by the GPU's ISA target —
`gfx1100`, decoded from the same KFD `gfx_target_version` the GPU name is built
from — so they mean the same thing on every host with that silicon. Pins are
HIP device indices written to `HIP_VISIBLE_DEVICES` (see "Environment
variables that remain").

Deliberately not at parity:

- **No capability gating.** The shipped floors are CUDA compute-capability
  ones (sm_80 for bf16/FA2) and HIP has no analogue, so model admission
  filters nothing on ROCm and `/metadata` carries no capability overlay —
  and the impls' own capability guards do not fire either, since
  `cuda_capability()` deliberately answers `None` under HIP. Dtype
  negotiation is the one thing that still degrades: bf16 falls back to fp32
  where the GPU cannot do it, but on HIP's own answer
  (`torch.cuda.is_bf16_supported()`) rather than on a capability floor
  (`python/inferio/impl/utils.py::_select_dtype`).
- **An ambient visibility restriction leaves the host unpriced.** If any of
  `ROCR_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`, `CUDA_VISIBLE_DEVICES` or
  `GPU_DEVICE_ORDINAL` is already set (Slurm-style schedulers set the first),
  the inventory stays unknown and workers inherit the restriction as-is: HIP
  indices count into the *filtered* set, so composing the pins *we* derive on
  top of the operator's is not well defined. What happens to a pin you wrote
  in the registry depends on which layer the operator's restriction sits in.
  A HIP-layer one (the last three variables) suppresses our pinning
  entirely — our value would override theirs and hand the worker GPUs they
  deliberately hid. Under a ROCR-only restriction an index pin is still
  written, and selects *within* the operator's set, since HIP indexes into
  the ROCr-filtered set.
- **ROCm on Windows/WSL is out of scope.** The `rocm` extra carries
  `sys_platform == 'linux'` markers, so no managed install puts ROCm torch on
  Windows.
- **Partitioned GPUs (MI300-class CPX/NPS) are unpriced.** amdgpu reports
  VRAM per PCI device, not per partition, so pricing each partition against
  the whole GPU's memory would over-admit it N-fold; the probe declines
  the host instead.

Anywhere admission is unavailable, dispatch takes the unpriced path (your cap,
then the registry default, then `default_max_batch`) and the impls' OOM-retry
halving is the backstop — which is crisp on Linux dGPUs, where `hipMalloc`
never spills to host memory.

**What has been verified.** An earlier revision ran on rented hosts: one
with two Radeon RX 6900 XT cards (`gfx1030`), where pinning to either card
matched HIP's device order, and one with an Instinct MI100 (`gfx908`). Since
then, the current code has been checked on AMD only with software: the ROCm
image without a GPU attached, and replays of failures recorded on those
cards. Hosts with unequal GPUs and APUs have not run on hardware, so the
assumption that the KFD node order the inventory pins by is HIP's device
order is guarded at worker registration rather than proven in general.
Known differences from CUDA:

- Whisper runs on the CPU in float32 and registers there. The CTranslate2
  wheel has no ROCm backend.
- On the MI100, each worker process held about 140 MiB that only the
  device's own usage counter shows. Auto books it as other usage, so the
  margin is applied on top of it.

**Field reports welcome.** If something looks wrong, the gateway log lines
worth including are: `this replica was pinned to one gpu and came up on another`
(the enumeration alarm; the replica is still priced against the GPU it is
physically on, but the pin's row order is wrong), the two refusals
`does not agree with the gpu it was matched to` and `is on a PCI address no
GPU in the GPU inventory has` (that model then dispatches unpriced), the
partitioned-GPU warning (`publishes several KFD nodes`), and the info line
naming an ambient visibility restriction. If there is no ledger at all —
`/api/inference/health` lists no GPUs — the startup line
`this host is configured for ROCm but no GPU inventory could be built` names
the reason and how many KFD GPU nodes were found and openable.

### Accelerator setup in Desktop

Open **Server → Accelerator setup** in the Desktop control window, or use
**Review setup** in the accelerator notice. Save other Server changes and
finish running jobs first. **Save and run setup** restarts the local Server
and synchronizes its managed Python environment. Downloads can take several
GB. Check Server status and logs for completion; while setup runs, the
status stays **Installing** for up to an hour before Desktop gives up
waiting. Choosing **Auto** here probes the machine again even if a CPU build
is already installed. An ordinary restart keeps the existing setup policy.

If setup fails, Desktop shows **Degraded** ("The local AI environment
could not be prepared"). Press **Save and run setup** again with the same
values to retry. If a sync is interrupted by a restart, Quit or a crash, or
fails after changing packages, the next start retries the selected build and
reinstalls its locked packages. This can take as long as the initial install.
An update that fails before that, without a network for example, is only
tried again. Saving other Server changes restarts the Server, so wait for
installation to finish first.

This control requires enabled local inference, automatic setup, and no
custom Python interpreter. Desktop preserves TOML environment bindings
and edits the corresponding variable in its own `.env`. A variable inherited
from the process that launched Desktop takes precedence at Server startup.
If `.env` assigns the same variable twice, the last assignment wins, for the
Server and for Desktop.

On x86-64 Linux, **ROCm GPU override** sets `HSA_OVERRIDE_GFX_VERSION`.
Leave it blank for normal detection. Forcing a different GPU target can
crash workers or cause incorrect results. Use CPU if unsure. To remove an
override saved here, clear the field and run setup again.

### The managed Python environment (`panoptikon setup`)

```bash
panoptikon setup [--accelerator auto|cuda|rocm|mps|cpu] [--if-needed] [--force]
```

Creates or updates the managed inference venv at **`python/.venv`** (fixed
location, relative to the working directory like every other path; a
`bundled` binary running outside a source checkout manages
**`runtime/venv`** against its extracted source set instead — see
"Self-contained builds" below). The flow:

1. **uv discovery** — `uv` on PATH is used when `uv --version` works and the
   version is at least 0.6.13 (the verified floor for the current lockfile);
   otherwise a pinned standalone build (see `UV_VERSION` in `src/setup.rs`)
   is downloaded from the official astral-sh/uv GitHub release into
   `runtime/uv/<version>/` and reused on later runs. Downloads are verified
   against SHA-256 checksums pinned in the binary (from the release's
   `.sha256` companion files) before extraction.
2. **Accelerator selection** — `--accelerator` beats
   `[inference_local.python_env] accelerator` (default `"auto"`). Without a
   CLI override, `auto` resumes a pending sync, otherwise it keeps the last
   installed build. Pass `--accelerator auto` to force a fresh probe.
   A sentinel naming an accelerator this platform has no wheels
   for — a data folder carried from a Mac — is ignored and the host probed.
   Auto detection: macOS → default PyPI wheels (MPS on Apple Silicon); CUDA when
   `nvidia-smi` is on PATH, `System32\nvidia-smi.exe` exists (Windows), or
   `/proc/driver/nvidia` exists (Linux); ROCm on x86_64 Linux when the
   kernel's KFD topology lists a GPU whose gfx target the ROCm torch wheel is
   built for (any GPU when `HSA_OVERRIDE_GFX_VERSION` is set), or, when it
   lists no GPU (WSL), when `/opt/rocm` or `rocm-smi` is found; a KFD
   topology that lists only other GPUs gives CPU; otherwise CPU. The decision
   and its evidence are logged.
3. **Locked sync** — `uv venv --python 3.12` when the venv is missing (uv
   auto-fetches CPython), then `uv sync --locked --extra <variant>` in
   `python/` (`cuda` → the `cu128` extra, `rocm` → pytorch.org multi-arch
   ROCm 7.2 wheels; the committed `uv.lock` is authoritative and covers all
   variants). Child output streams to the log.

Setup operates only on the active managed venv, and leaves custom
`[inference_local].python` interpreters alone. The venv directory can be a
link to another disk: setup updates the packages in it, but refuses to
delete or recreate an environment through the link, or to change one without
its completion file. By default, `panoptikon setup` always syncs. Use `--if-needed` to
skip an already complete environment with a matching lock and any explicitly
requested wheels. `--force` deletes and rebuilds the managed venv even with
`--if-needed`.

Before syncing, setup records the requested build as pending in
`.panoptikon-setup-complete` inside the managed venv. After success it
atomically replaces that file with the installed build and `uv.lock` hash.
With `auto_setup = true` (the default) and no explicit `python` configured,
gateway and `inferio` startup run setup when the environment is absent, the
lock has changed, or the file is missing or pending. A legacy root `.venv`
without a managed venv still suppresses automatic setup in a source checkout.

An interrupted install can leave package metadata in place while module
files are missing. For an existing managed interpreter with a missing or
pending completion file, setup adds `--reinstall` to the locked sync to
restore all selected packages. Offline recovery requires the full selection
in the uv cache. An interrupted uninstall can also leave an empty package
metadata directory that hides the new version from Python. Setup removes
only empty, obsolete torch, torchvision or torchaudio metadata directories
listed in the lock, after checking the requested replacement. If recovery
reports ambiguous duplicates or a linked directory, inspect the reported
path before retrying. A failed sync stays pending, unless it was updating the
installed build and changed no package. The server waits for
automatic setup and can continue with local inference unavailable if it fails.

Concurrent runs (e.g. a gateway and an `inferio` process starting together)
are serialized by an exclusive lock on `runtime/setup.lock`: the second
process logs that it is waiting, then no-ops if the first already converged
the environment. macOS x86_64 is unsupported (PyTorch publishes no wheels
for it and the lock excludes it) — setup fails fast there.

A machine that only lends its GPU can run the standalone service:

```bash
cargo run -p panoptikon -- inferio
```

This starts only `/api/inference/*` plus `GET /health` — no proxy, local API,
jobs, cron, or migrations. Bare `/health` serves the same health report as
`/api/inference/health` (which is also available here). Point other
panoptikon instances at it with an `[[upstreams.inference]]` entry; the
server and gateway settings this needs are in "Remote inference" in the
[root README](../README.md#remote-inference).

On CUDA and HIP, the worker checks which attention kernels can run grouped
queries. If the check fails for a particular precision, the worker expands
the key and value heads for that precision so other fused kernels can run.
This reduces the risk of allocating a full attention matrix.

Local workers use private temporary directories when possible. The
supervisor removes its own directory after each worker exits. Files
created before the handshake or outside that directory, including shared
compiler caches, stay in their usual locations. A forced server exit or
permissions that prevent removal can leave temporary files behind. Later
starts do not sweep old directories. See [Logging and shutdown](#logging-and-shutdown).

To add migrations, use SQLx's CLI against the appropriate source directory:

```bash
sqlx migrate add --source panoptikon/migrations/index add_new_table
```

Programmatic creation and migration lives in `panoptikon/src/db/migrations.rs`
(`migrate_databases`) and supports both on-disk databases and shared
in-memory databases for tests.

When `upstreams.api.local = true` (and `readonly` is not enabled), the gateway
runs migrations across every on-disk DB in `data_folder` at startup, like the
Python server does. A database that cannot be migrated stops the start, with
two exceptions: a user database other than the configured one, and another
index whose folder is a link. The server logs a warning, starts without it and
refuses to open it until a later start has migrated it. If it is read-only but
needs no migration, it can be read as before.

Existing Python-created DBs are baselined: the init snapshot is recorded as
applied without executing any SQL — the only write is the `_sqlx_migrations`
bookkeeping table. Baselining requires the DB to be at the exact alembic head
the snapshot was taken from; anything older (or a non-empty DB with no
`alembic_version` at all) fails to migrate with an explicit error instead of
silently assuming the wrong schema. Freshly created DBs get the alembic head
revision stamped into `alembic_version` so they remain manageable by the
Python server during the transition.

Before a writable migration on Linux or macOS, Panoptikon checks access
to the database files, their `-wal` and `-shm` files, and the directories
needed to open or create them. A prior run as another user can leave files
the current user cannot write. The error names the affected paths. Check
where each symlink points before changing permissions. Fix access only on
the intended application data. Never take ownership of an entire shared or
system directory to fix a link.

* If the files are yours, restore write access to the named database and
  sidecar files. The directories need search access and, where SQLite
  creates files, write access too.
* If an archive belongs to another user, move the index directory or its
  link out of `index/`, or the user database and its sidecars or their link
  out of `user_data/`. Stop all writers first and keep the files together
  on durable storage. In Docker, keep the archive on a persistent volume.
  For dedicated volume ownership, see [Running as another user](../README.md#docker).
* To serve an up-to-date database without writes, use `readonly = true`.
  The access check permits a read-only filesystem. A migration that needs
  to write there will name that filesystem when it fails.

## Production UI

With `[upstreams.ui] local = true` the gateway also runs the production
Next.js UI from a panoptikon-ui checkout (the `ui/` submodule by default;
port of the legacy Python `searchui` router, minus the git clone/pull). In
normal server mode (not the `inferio` subcommand) a background task:

1. runs `npm install --include=dev` when `node_modules` is missing or
   `package.json` is newer than the last install (tracked via a
   `node_modules/.gateway-install-stamp` file written after each successful
   install, falling back to the `node_modules` mtime). npm is invoked as
   `npm-cli.js` under the resolved node binary when it can be found next to
   it, falling back to npm on PATH;
2. runs `next build` per the `build` policy. `"auto"` (default) builds when
   `.next/BUILD_ID` is missing or the checkout's HEAD differs from the commit
   recorded in `.next/.gateway-built-commit` by the last gateway-run build (a
   missing stamp counts as differing; if git fails the HEAD is unknown and
   only a missing BUILD_ID builds). `"always"` builds on every startup.
   `"never"` never builds — if no build exists, that is a fatal
   misconfiguration: an error is logged and the supervisor stops instead of
   restart-looping;
3. spawns `next start` bound to the host/port parsed from `base_url` (which
   must be a plain loopback `http://host:port` URL in this mode — the proxy
   keeps forwarding to it unchanged), restarting on unexpected exit with
   capped backoff (1s doubling to 30s, reset after 60s of stable uptime). If
   the port is already accepting connections before the spawn, a warning
   names the squatting host:port (usually a still-running Python-managed UI).

Gateway startup is not blocked: the proxy returns 502 until the UI is up, and
an info line with the final URL is logged once the port accepts connections.
Child stdout/stderr stream into the gateway log line-by-line. The children
are detached from the console signal path (new process group on Windows,
setsid on Unix), so a Ctrl-C hits only the gateway and the supervisor tears
the UI down in order; on Windows the child tree additionally sits under a
kill-on-close Job Object (like inferio workers). Graceful shutdown kills the
UI first — it is stateless.

`[upstreams.ui]` keys:

- `local` (default `false`): spawn and supervise the production UI server.
- `dir`: path to the panoptikon-ui checkout; required when `local = true`,
  relative paths resolve against the working directory.
- `node`: explicit node binary. Default resolution: the managed venv's
  nodejs-wheel node (the real binary inside the `nodejs_wheel` package under
  `python/.venv`, then the legacy root `.venv`, falling back to the venv's
  `Scripts/node.exe` / `bin/node` launcher stub), then `node` from PATH.
- `build` (default `"auto"`): `"auto"` | `"always"` | `"never"`.

`config/server/default.toml` is the canonical local production config (local
API + local inference + local UI); `start.bat` / `start.sh` run the release
binary with this automatically selected config.

In a `bundled-ui` build, a missing checkout at `dir` falls back to the
embedded UI bundle instead of failing: it is extracted to
`runtime/ui/<version>/` and supervised as `node server.js` (see
"Self-contained builds" below). A checkout that *does* exist at `dir`
always wins over the embedded bundle.

## Self-contained builds (`bundled`, `bundled-ui`)

Plain builds read the source tree exactly as documented everywhere else in
this file. Release builds enable cargo features that embed the runtime
resources into the binary (docs/architecture.md "Self-contained releases"):

- **`bundled`** embeds the default configs (`config/server/default.toml`,
  `config/inference/example.toml`) and the Python source set
  (`python/inferio_worker`, `python/inferio`, `pyproject.toml`, `uv.lock` —
  no tests, no venv, no bytecode caches) as a compressed archive.
- **`bundled-ui`** (additive) embeds a production UI bundle. The build-time
  env var `PANOPTIKON_UI_BUNDLE` must point at a **fully assembled** Next.js
  standalone output directory — `server.js` + `node_modules` at the root
  with the build's `.next/static` (and `public/`, if any) copied in;
  the build fails with a clear error when it is unset or invalid. The
  panoptikon-ui repo produces such a directory when built with
  `BUILD_STANDALONE=true next build` (the env var opts `next.config.mjs`
  into `output: 'standalone'`; it is not on by default because `next start`
  — plain and gateway-managed — refuses to run with standalone output).
  Note the standalone server bakes the config's rewrites and their env vars
  (`PANOPTIKON_API_URL`, `RESTRICTED_MODE`, ...) in at build time; behind
  the gateway they are dormant anyway, since the gateway serves `/api`,
  `/docs` and `/openapi.json` itself and only forwards the rest to the UI.

First run of a `bundled` binary materializes what is missing — loudly, in
the log:

- No `config/server/default.toml` (and no `--config`/`PANOPTIKON_CONFIG_PATH`
  pointing elsewhere): the embedded default configs are written to
  `config/`. Each file is written only if absent and **never overwritten** —
  they are user-owned from then on.
- No `python/inferio_worker` dev tree: the embedded Python source set is
  extracted to `runtime/pysrc/<version>/` (version = the binary's crate
  version). Extraction is atomic (temp dir + rename) and marker-verified
  (`.panoptikon-extracted` records the archive hash), so a corrupted or
  partial extraction is redone on the next start. `panoptikon setup` then
  manages the venv at `runtime/venv` — outside the version-keyed dir, so a
  version bump re-extracts sources but keeps the venv; the setup sentinel's
  uv.lock hash triggers the re-sync.
- UI (`bundled-ui`, `[upstreams.ui] local = true`, and the configured `dir`
  absent): the embedded bundle is extracted to `runtime/ui/<version>/` and
  run as `node server.js` with the bind address in the `PORT`/`HOSTNAME`
  env vars (the standalone server is not `next start`). npm install / build
  staleness steps are skipped — the bundle is immutable. Node comes from
  the managed venv's nodejs-wheel as usual.

Resource resolution order everywhere: **explicit config > dev source tree
(when present) > extracted embedded set**. A bundled binary dropped into a
source checkout behaves exactly like a plain build.

Housekeeping: the extracted sets are version-keyed, so
`runtime/pysrc/<version>/` and `runtime/ui/<version>/` accumulate one
directory per binary version you have run. Old version dirs are never
removed automatically (an older binary may still be running against them) —
deleting the ones for versions you no longer run is always safe. Orphaned
`.tmp-*` extraction leftovers from crashed runs are swept automatically
once they are over a day old.

### `--root`

The global `--root <dir>` flag (default: the `PANOPTIKON_ROOT` environment
variable, else the current working directory) is
the base for all relative path resolution — `data_folder`, `config/`, the
python tree, `runtime/`. It is implemented as a chdir at startup before
anything else runs, so every CWD-relative default (including the `.env`
auto-load) resolves under it — portable-app style:

```bash
panoptikon --root D:/panoptikon-home
panoptikon setup --root D:/panoptikon-home --accelerator cpu
```

### Desktop-managed mode

`--desktop-managed` is a hidden integration flag reserved for the bundled
Panoptikon Desktop supervisor. Desktop launches the sidecar with
`--root <platform-data>/server --config
<root>/config/server/desktop.toml --disable-update-check --desktop-managed`.
In this mode stdin is also a lifecycle control channel: `shutdown`, or
parent-pipe EOF, initiates the same graceful cleanup path as an OS signal. The
Server holds an exclusive advisory lock at `<root>/runtime/server.lock`; a
second process for that root fails clearly.

Desktop-managed mode adds `desktop_managed = true` to `/api/client-config`
only for a matched policy with `[policies.client] desktop = true`, and enables
narrow `/api/desktop/setup-*` lifecycle endpoints. Every `/api/desktop/*`
request requires that same policy opt-in, so a separate LAN listener never
inherits Desktop authority. Folder validation
normalizes and checks staged included/excluded paths without changing
configuration. Continuous-folder validation additionally requires each
optional watch root to be inside a staged include and outside every exclusion.
Setup completion revalidates them, optionally creates a named index database,
saves file-type, folder, continuous-scan, model-plan, and schedule settings,
then atomically queues an initial folder update followed by every selected
model. `POST /api/desktop/setup-schedule/preview` validates a staged cron string
and returns its next local-time occurrence without saving it. Setup completion
always requires a valid stored routine schedule, including when automatic runs
are disabled.
`GET /api/desktop/setup-status` evaluates the
policy-resolved default index database and reports it ready once at least one
currently included folder has a matching `file_scans` row, meaning a scan for
that folder has started at some point. It does not inspect other databases or
store a separate onboarding-completion marker. Ordinary Server processes do
not mount this Desktop-only endpoint. Bare `panoptikon`, explicit `--root`,
Docker, signals, and foreground behavior are otherwise unchanged.

Desktop additionally passes a random per-run loopback bridge address and
bearer secret directly to the managed sidecar. A matched policy with
`[policies.client].desktop = true` receives
`desktop_shell_available = true` in `/api/client-config` and may use the narrow
`/api/desktop/update-status`, `/api/desktop/update-window/open`, and update
ribbon snooze/dismiss routes. These routes proxy only to the parent Desktop
shell; they do not expose checking, downloading, installation, the bridge
secret, or general Tauri IPC to browser pages. Other policies receive no shell
capability and the routes respond as unavailable. The sidecar accepts only a
literal loopback HTTP bridge URL with an explicit port, disables environment
proxies, and refuses redirects for this authenticated hop. Mutating browser requests
must address the sidecar by a loopback or `localhost` authority and have an
HTTP `Origin` equal to it; this also blocks DNS rebinding, and contradictory
Fetch Metadata is rejected. That authority is resolved the same way the
policy layer resolves a request's host — the request target's authority (an
HTTP/2 `:authority`) if it has one, else the `Host` header — so an HTTP/2
request is judged by the same name an HTTP/1.1 one is, and no request can be
judged by two different names. The forwarded headers are the one deliberate
difference: this guard never consults them, because it is a check on what the
browser itself addressed. Snooze and dismissal include the version shown by the tab, so
Desktop returns a conflict instead of applying a stale action to a newer
release.

## Configuration

All global configuration is TOML. The gateway reads
`[cwd]/config/server/default.toml`; override the path with `--config` or the
`PANOPTIKON_CONFIG_PATH` environment variable. Environment variables are **not**
a parallel configuration mechanism: they feed TOML values through templating
(below), plus a small keep-list of bootstrap/diagnostic variables.

`config/server/desktop.toml` is the bundled loopback-only local configuration
used by Desktop. It is materialized into the Desktop-owned Server root on first
run and is then user-owned and never overwritten.

`config/server/desktop-dev.toml` is the corresponding isolated development
profile. It uses gateway/UI ports 16342/16340, while production Desktop uses
6342/6340. The supervised Next.js process receives the effective gateway URL
through `PANOPTIKON_API_URL`, so server-rendered routes use the selected profile.
In managed mode these embedded configs are materialized when missing despite
the explicit `--config` argument; existing files are never overwritten.

Panoptikon Desktop's native control window edits the supported installation-wide
subset: the private port, a separate LAN listener with database scoping, and
the principal memory/prewarm limits. It remains usable when the Server cannot
bind, preflights changed ports, and restarts the Server after a successful
save. The editor patches the existing TOML to preserve comments, ordering,
unknown keys, unchanged literal spelling and absent defaults. Adding a LAN
policy keeps its nested settings with that policy and leaves the logging
examples under `[logging]`. Advanced hand-written LAN policies are detected and left
read-only by the simplified controls. See
[Desktop configuration architecture](../docs/desktop-configuration.md).

### Env templating

String values in the settings file — and in every inference registry TOML —
may reference environment variables:

```toml
[logging]
level = "${LOGLEVEL:-INFO}"   # LOGLEVEL, or "INFO" when unset or empty

[server]
port = "${PORT:-6342}"        # numeric/boolean keys: quote the whole value;
                              # the substituted string is coerced at load

[open]
file_command = "player ${PLAYER_FLAGS:-} {path}"

# In a registry TOML: secrets reach impl constructors as config kwargs.
# [group.clip-api.inference_ids.jina-clip-v2]
# config.api_key = "${JINA_API_KEY}"
```

The forms follow the shell / docker-compose conventions:

- `${NAME}` — replaced with the variable's value; **hard error** at load
  time when unset (fail loudly for secrets), naming the file and variable.
  Set-but-empty is not an error: it yields the empty string, as in shell.
- `${NAME:-default}` — the literal default when the variable is unset **or
  set but empty** (so a `.env` line like `LOGLEVEL=` still gets the default).
- `${NAME-default}` — the default only when the variable is *unset*; a
  set-but-empty variable yields the empty string.
- `$${` — a literal `${`.
- Multiple placeholders per string are allowed; substitution is one pass
  (values are never re-expanded). `NAME` is `[A-Za-z_][A-Za-z0-9_]*`.

Substitution runs on *parsed* string values, so env values containing
backslashes or quotes (Windows paths) cannot corrupt the TOML. Numeric,
boolean and float keys in the settings file can be templated by writing the
whole value as a quoted template — `port = "${PORT:-6342}"`, `readonly =
"${RO:-false}"` — because the config crate coerces the substituted string
to the target key's type at load (garbage in a numeric key fails the load
loudly). String-typed keys always keep the substituted string verbatim, so
numeric-looking values like a DB name `"0123"` are never mangled. There is
no separate env override layer for server settings. Inference registry
`config` values remain raw in the cached registry and are substituted just
before the selected model's Python worker is spawned. Per-DB system configs
(`data/index/<name>/config.toml`) are **not** templated: the gateway writes
them back, which would destroy the templates.

The gateway auto-loads `.env` from the working directory at startup for server
settings. Inferio also reads it immediately before every worker spawn. Ordinary
Server/standalone Inferio lets the inherited launch environment win; Desktop
managed local inference treats its managed `.env` as explicit UI configuration
and lets the file win. Declared values are explicitly set or removed on the
child, so edits never require restarting Panoptikon.

Inference registries may declare reusable external inputs and reference them
from inference IDs. These declarations—not `${...}` template discovery—define
requiredness and secret presentation. `GET /api/inference/external-inputs`
reports definitions, model usages, and presence without values. Desktop-only
`GET|PUT /api/desktop/external-inputs` manages declared environment-backed
values in `<Desktop Server root>/.env`; an explicit per-variable Desktop GET is
used only when the user chooses to reveal a configured secret. Desktop always
uses the in-process local registry for these management routes, even when an
explicit remote inference upstream is primary; without local inference the
remote declarations are informational and management is disabled. Empty PUT
values preserve existing entries, while removal uses the explicit `remove`
list. See
[Inferio external inputs](../docs/inferio-external-inputs.md).

### Settings

Create `config/server/default.toml`:

```toml
# Top level (all optional):
# data_folder = "data"       # root for index DBs, user data, thumbnails, logs
# index_db = "default"       # default DB names when neither the request nor
# user_data_db = "default"   #   the matched policy picks one
# readonly = false           # strip write locks, skip startup migrations
# temp_dir = "data/tmp"      # extraction scratch space (literal default —
                             #   not derived from data_folder)

[logging]
# file = ""                  # default: <data_folder>/panoptikon.log;
                             #   explicit "" disables file logging
level = "${LOGLEVEL:-INFO}"  # RUST_LOG takes precedence when set

# [open]                     # custom /api/open commands; {path} {folder}
# file_command = "mpv {path}"          #   {filename} placeholders; "" = no-op
# folder_command = "explorer {folder}" # (was: show in file manager)
# clipboard_program = "my-clipboard-tool"   # copy a file reference to the
# clipboard_args = ["--file", "{path}"]     #   host clipboard; overrides the
# clipboard_command = "my-clipboard-shell {path}"  # built-in native write
                             # placeholders are quoted automatically in the
                             #   shell forms: do not add your own quotes

[server]
host = "127.0.0.1"
port = 6342
trust_forwarded_headers = false
# Extra named listeners (the primary above is always endpoint "default");
# policies can match on them via [policies.match] endpoints = [...]:
# [[server.endpoints]]
# name = "test"
# port = 8081
# # host = "127.0.0.1"  # default: server.host

[upstreams.ui]
base_url = "http://127.0.0.1:6340"
# Run the production UI from a checkout or the embedded release bundle:
local = true
dir = "ui"                    # the ui/ git submodule is the standard spot
# node = "C:/path/to/node.exe"  # default: repo venv's node, then PATH
# build = "auto"                # "auto" | "always" | "never"
# Which listener the UI server calls back into (PANOPTIKON_API_URL), by
# endpoint name. Default: the primary listener. Only matters when listeners
# carry different policies: it is the policy an SSR call falls back to when
# its policy token is absent or does not verify, so name the most restricted
# listener. An unknown name fails config load.
# api_endpoint = "public"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
local = true

# Inference upstreams (first entry is used for search + metadata + /api/inference proxy).
# Omit entirely when [inference_local] is enabled: a loopback self entry is
# synthesized automatically.
# [[upstreams.inference]]
# base_url = "http://gpu-host:6342"
# weight = 1.0
# use_for_jobs = true

# Serve /api/inference/* in-process instead of proxying (Rust inferio
# orchestrator; see "Local inference" above).
[inference_local]
enabled = true

[search]
embedding_cache_size = 1024

[jobs]
# loader_concurrency = 8
# intermediate_data_budget_mb = 1024  # default: RAM/16, at most 1024
# atomic_extraction_jobs = false  # delete (not fail) incomplete jobs at start
# Explicit tool paths; empty string = unset (use the built-in search order).
# The shipped configs template these from env, e.g. "${PDFIUM_PATH:-}".
# ffmpeg = ""          # video/audio processing (default: venv static-ffmpeg, PATH)
# ffprobe = ""
# pdfium = ""          # pdfium dynamic library (PDF thumbnails/extraction)
# html_renderer = ""   # Chromium-family browser (HTML thumbnails)
# thumbnail_font = ""  # TTF font for thumbnail text labels

[rulesets.allow_all]
allow_all = true

[[policies]]
name = "desktop"
ruleset = "allow_all"

[policies.match]
hosts = ["localhost", "127.0.0.1", "panoptikon.local"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
```

HTML scanning is opt-in and requires a Chromium-family browser. Panoptikon
discovers Chrome, Chromium, Brave, and Edge from PATH and their conventional
platform install locations, or uses `jobs.html_renderer` when set. A new HTML
file is indexed only after its first screenshot renders successfully; missing
or failing renderers create an auditable scan failure instead of a metadata-only
item. Installing a browser makes dependency-blocked files eligible on the next
scan without restarting Panoptikon. Existing HTML items are not removed if the
browser later becomes unavailable.

Registry/impl directory resolution for local inference is configured only by
`[inference_local].config_dirs` / `impl_dirs` (defaults:
`["python/inferio/config", "config/inference"]` and
`["python/inferio/impl", "inferio_custom"]`).

### Environment variables that remain

These are deliberately *not* TOML keys:

- `PANOPTIKON_CONFIG_PATH` — bootstrap: locates the config file, so it cannot
  live inside it. (`--config` wins over it.)
- `PANOPTIKON_ROOT` — bootstrap: the root directory, which locates everything
  else. (`--root` wins over it; empty counts as unset.)
- `RUST_LOG` — standard tracing debug tool; overrides `[logging].level` when
  set and supports per-module directives.
- Variables the gateway *sets* on child processes (internal protocol):
  `INFERIO_WORKER`, `PYTHONIOENCODING`, `PYTHONPATH` (prepended),
  `CUDA_VISIBLE_DEVICES` (per-replica device pins; on a ROCm host the pin is
  a HIP device index in `HIP_VISIBLE_DEVICES` instead, and
  `CUDA_VISIBLE_DEVICES` is left alone — a pin that cannot be resolved to an
  index there is dropped rather than written), plus plain environment
  inheritance (except `PYTHONHOME`, which is removed — launcher-exported
  values break venv interpreters). Declared Inferio external inputs are then explicitly set or
  removed from each new worker using the current just-in-time snapshot; the UI
  server retains ordinary startup inheritance.
- `PANOPTIKON_TEST_PYTHON` — test-only (points the inferio worker tests at
  an interpreter).

The former `DATA_FOLDER`, `INDEX_DB`, `USER_DATA_DB`, `READONLY`, `TEMP_DIR`,
`LOGLEVEL`, `LOGS_FILE`, `OPEN_FILE_COMMAND`, `SHOW_IN_FM_COMMAND`,
`ATOMIC_EXTRACTION_JOBS`, `INFERIO_CONFIG_DIR`, `BASE_INFERENCE_CONFIG_FOLDER`
and `INFERIO_CUSTOM_IMPL_PATH` env vars are no longer read: use the TOML keys
(templated from env if desired, e.g. `level = "${LOGLEVEL:-INFO}"`). The
same goes for `PDFIUM_PATH`, `HTML_RENDERER_PATH` and `PANOPTIKON_FONT`:
they became the `[jobs]` keys `pdfium`, `html_renderer` and
`thumbnail_font`, which the shipped configs template as `${PDFIUM_PATH:-}`
etc., so setting the variables in `.env` still works — through the
templating layer, not a direct read.

Panoptikon Desktop sets `PDFIUM_PATH` to the absolute path of its bundled,
version-pinned PDFium library before it starts the Server. On macOS that path
is the Tauri-signed copy under `Contents/Frameworks`, as required by hardened
runtime library validation. Standalone Server
installs retain the normal discovery order; managed-venv PDFium libraries are
canonicalized before loading so hardened macOS processes never receive a
relative `dlopen` path.

The config file path itself can be overridden on the CLI:

```bash
cargo run -p panoptikon -- --config config\server\userconfig.toml
```

## Logging and shutdown

Log output goes to the console and, by default, to
`<data_folder>/panoptikon.log` (append).
`[logging].file` overrides the path; setting it to an empty string
disables file logging. `[logging].level` sets the default level; `RUST_LOG`
takes precedence when set and supports per-module directives.
Routine policy and proxy request-completion events are logged at `DEBUG`, so
the default `INFO` level does not act as an access log. Policy denials are
`WARN`, while proxy preparation and transport failures are `ERROR`.

On SIGINT or SIGTERM the gateway stops accepting connections and new
local predictions. It drains HTTP requests, stops scheduled scans, drops
queued jobs and cancels the running job. Running worker batches get a
grace period to finish. The supervisor can force a wedged worker to exit.
Queued local predictions return HTTP 503 with `model_unloaded`.

The gateway allows 10 seconds for job cleanup and the index writer flush,
then waits for workers until 18 seconds from the first signal. A second
signal exits immediately. At 20 seconds the gateway forces exit. Give
the service manager at least this long for a graceful shutdown. A forced
exit can lose pending writes. SQLite rolls back incomplete transactions
on the next open. On Unix a helper that starts its own session can escape
the worker process group. On Windows a kill-on-close Job Object also
covers child processes.

On Linux, workers can start a small guard process that kills remaining
helpers in their group after a worker exits. This requires pidfd support.
The guard is disabled when the gateway itself runs as PID 1, as in the
default Docker image. Stopping that container also stops its processes.
Use `docker run --init` or Compose `init: true` to enable the guard in a
container and reap orphaned children. This is especially important if
you run the gateway under a wrapper that does not reap children.

## Running locally

From the repo root:

```bash
cargo run -p panoptikon
```

Windows note: the workspace sets the executable stack size via
`.cargo/config.toml` (MSVC: `/STACK:8388608`, GNU: `--stack,8388608`) to avoid
startup stack overflows on the default Windows main-thread stack. Tokio worker
threads are still configured with 8MB stacks in code.

Then visit:

- `http://localhost:6342` for the UI
- `http://localhost:6342/api/...` for the API

The gateway logs method, path, chosen upstream, policy, DB rewrite action, and
response status via `tracing`.
