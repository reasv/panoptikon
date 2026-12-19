# Batch-calibration tooling

Tools for measuring the batch calibration and memory admission
(`docs/batch-calibration-design.md`) on a real host: recorders, a pressure
generator, a corpus generator, a leg driver and the verdict table.

Everything here is Python 3.12 on the managed venv (`python/.venv`), stdlib
plus `nvidia-ml-py` (`pynvml`), `torch`, `numpy` and `Pillow` — all already in
`python/uv.lock`. `psutil` and `matplotlib` are used **if importable** and
never required: `/proc` is read directly on Linux, and `analyze.py --plot`
prints a skip note instead of failing. Run every tool with the managed
interpreter:

```bash
V=python/.venv/bin/python
$V tools/calibration-protocol/<tool>.py --help
```

Every tool has a module docstring stating its usage and its exact output
schema; this table is the index, not the reference.

| File | Purpose |
|---|---|
| `selftest.py` | **Start a platform pass here.** Loads one shipped model in-process and reports what each memory-sensing tier answers on this machine, with `--induce-oom` for the classifier. No server. |
| `legs.py` | One driver for the platform-pass scenarios (S1, S2, S3, S4a–d, S5, S14): server, recorders, hog, job, teardown, results directory. Windows/macOS/Linux, no shell. |
| `vramrec.py` | Out-of-process NVML recorder: per-GPU and per-PID VRAM at 250 ms, `/proc/meminfo`, per-PID RSS/VmHWM, worker attribution via `/proc/<pid>/environ`, and the `nvidia-smi` fallback where NVML has no per-process figure. JSONL. |
| `hog.py` | External-pressure generator (GPU via torch, RAM via numpy) with schedules and an HTTP control endpoint. |
| `corpus.py` | Deterministic media corpus with a per-item unit-cost manifest. |
| `healthrec.py` | Polls `/api/inference/health` and `/api/jobs/queue` at 500 ms. JSONL. |
| `loadgen.py` | Concurrent `POST /api/inference/predict/<id>` driver for contention scenarios; `--prewarm-only` loads and holds idle instead (the S2-base plateau leg). |
| `ceiling_probe.py` | Ground-truth base/slope/OOM boundary per model, outside the orchestrator. |
| `analyze.py` | Joins the recordings and prints the verdict table. |
| `oracle_calibrate.py` | The instrument calibration: does the oracle see a known allocation? One command, PASS/FAIL. |
| `newrun.py` | Creates `results/<run-id>/<scenario>/` and records `host.json`. |
| `config/` | `run-gateway.sh`, which starts a gateway under one of `legs.py`'s generated configurations (C0–C3, C7, C7nc, and R1–R3, R7 on ROCm), the user registries (`registry-C7/`, `registry-C7nc/`, `registry-R3/`, `registry-R7/`) and the `nvidia-smi` shims (`nvidia-smi-shims/`). |
| `fixtures/` | CUDA-touching fixture impls, their user registry, and `install-fixtures.sh`. |
| `tests/` | The unit tests these tools own; today, the `nvidia-smi` oracle's parser. `python/.venv/bin/python -m pytest tools/calibration-protocol/tests -q`. |
| `compose/` | Copies of any docker compose files used for pressure, and the C4/C5/C6 compose files plus their overlays (raised `nofile`, master image); never the user's own files. |

Results go under `results/<run-id>/<scenario>/` (git-ignored), corpora under
`results/corpus/<tier>/`.

## The CLIs

### `selftest.py` — what this platform's sensing can answer

```
selftest.py [--model tags/wd-vit-tagger-v3] [--device 0] [--batch 8]
            [--corpus results/corpus/ramp/manifest.json] [--group G]
            [--image-px 1024] [--induce-oom] [--json out.json]
            [--repo DIR] [--impl-dir D] [--registry F] [--quiet]
```

**The first command of a platform pass**, and the one that says how to read
everything after it. No server, no gateway, no job queue: it loads one shipped
model in-process through the real impl loader and reports, tier by tier, what
`inferio_worker.memory` returns on this machine — the resolved `free_source`
and free/total with *every* tier of that chain probed separately and the ones
that answered `None` named with a reason; then `begin_load` / `finish_load`
around the real `load()` for `base_mb`, `base_method`, `allocated_at_load_mb`
and `reserved_at_load_mb`, with the same tier table for the base chain; then
one batch of `--batch` items priced by the worker's own
`packing.price_inputs` / `batch_units` for `peak_allocated_mb`,
`peak_reserved_mb` and `duration_ms`; then what `empty_cache()` returned. It
ends with a `VERDICT:` line naming the degraded tiers and exits 0 either way
(degraded is a fact about the platform, not an error). A batch that raised
measured nothing: the line then starts `VERDICT: failed - batch …` and the
exit status is 1, as for a failed load. It prints the device's free memory
after teardown, because it must never leave the GPU allocated. On
a discrete amdgpu GPU that figure is reread until it holds for 2 s (at most
10 s).

It needs no corpus: without `--corpus` the batch's images are synthesised with
Pillow, so it runs on a machine that has never generated one. Pass `--corpus`
when the point is to compare two machines on the same inputs.

`--induce-oom` fills the device with touched filler tensors until an
allocation raises, then prints the exception type, the first 200 characters of
its message and the verdict of the worker's own `packing.classify_oom`
(`source` = `typed_exception` / `marker` / `message_pattern`, `exception`,
`free_mb_at_failure`, `device`). That last tier is a **closed list of message
fragments**, so a platform whose allocator words its failure differently
deflates on nothing at all — ROCm and MPS are where a missing wording first
bites, and this is the one-command check for it. **On
Windows/WDDM nothing raises**: over-admission there spills to host memory
through the driver's sysmem fallback and shows up only as a throughput
collapse, which is what `packing._note_throughput` and `COLLAPSE_RATIO` exist
to catch. So when the filler exhausts the GPU without an exception the tool
runs one more real batch and compares its units/sec against the clean one, and
reports `oom.kind = "throughput_collapse"` with both rates and no `oom_class`.
The ladder stops 4 096 MiB past the GPU's total, and the flag is refused
(exit 2) when no GPU total resolved — otherwise the WDDM path, the one it
exists for, would fill host RAM instead of a device. On a CPU-priced host it
reports `kind: "unavailable"` rather than filling a GPU no section is reading.
On a unified GPU (an APU, or a Mac) the ladder stops while 16 GiB of host RAM
is still available (`kind: "ram_floor"`; on Linux, RAM this process could get:
the commit left under strict overcommit and its cgroups' room, as `cpu.rs`
reads it).

Record the whole output with the platform's results: it is the reference the
other platforms are read against, and `base_method` is the first of the
per-platform checks.

### `legs.py` — one driver for the platform-pass scenarios

```
legs.py --scenario S2 --bin PATH --config C1 --results DIR
        [--run-id ID] [--gpu-total-mb 24564] [--python PATH]
        [--model ID] [--models a,b,c] [--scan-audio] [--corpus DIR]
        [--note "..."] [--port N] [--inference-url URL]
        [--legacy-port 6339] [--seed-calibration FILE] [--restarts N]
        [--job-cap S]
        [--settle S] [--hog-device N] [--hog-port N] [--min-free-mb 1024]
        [--hog-event at=S,leave_free=MIB|hold=MIB|release ...]
        [--health-full] [--repo DIR] [--no-dotenv] [--list] [--dry-run]
```

The platform-pass set is **S1, S2, S3, S4a–S4d, S5, S14**. Each of those
used to be a bash driver written for this host, built out of `curl`, `nohup`,
`%1` job control, `kill -TERM` and `/proc` — none of which exists on Windows,
which is the platform that finally exercises the degraded base tier. `legs.py`
is those drivers in Python: stdlib only, `pathlib` for every path, `urllib`
instead of `curl`, `subprocess` with an explicit termination protocol instead
of job control, and no shell anywhere.

In order: `newrun.py` for the results directory and `host.json`; `vramrec.py`;
`hog.py` filled to its target before the gateway sees the GPU; `healthrec.py`;
a wait of up to 30 s for a sample in every recording (a
`recorder_sample_timeout` event if one never comes); the binary with
`--config <toml> --root <dir>/root --disable-update-check`; `fds.jsonl` sampled
from a thread; wait for `/api/client-config`; create the
`cal` databases and point the job config at the corpus; rescan; post the
extraction job — one per `--models` id, in order, in the same database — and
fire the scenario's timed hog events (one the jobs end before is marked
`hog_event_void` and not fired); wait for the queue;
snapshot jobs / failures / metadata / health; stop everything in reverse;
copy `calibration.after.toml` and `panoptikon.log`. Then `legs.json`: every
resolved parameter, every event with its wall clock and monotonic `t_mono`,
every process and its exit code, and the `analyze.py` command line for this
scenario. SIGTERM, SIGHUP (an ssh drop; not under nohup) or SIGBREAK ends a
leg as Ctrl-C does: the same teardown, and the outcome `interrupted`.

**S14 probes every listener the config declares.** A config can name more
than the gateway port — `[[server.endpoints]]` puts the same routes on
another port under a different policy, `test` on 6343 and `legacy_ui` on 6339
in these configs — and the smoke step now reads those ports out of the config
being run and asserts each answers `/api/jobs/queue` with **200** (the 403 is
the Docker expectation: `docker.toml` alone gives the second port the public
endpoint with `restricted_demo`). A listener that answers anything else, or
does not answer at all, writes an `endpoint_assertion_failed` event and the
per-endpoint rows land in `smoke.json` under `endpoints`. `--legacy-port`
still adds a port the config does not declare.

**A split gateway.** `--inference-url URL` turns `[inference_local]` off in
the leg's copy of the config and makes `URL` its one `[[upstreams.inference]]`
server. `healthrec.jsonl` then holds the server's report as the gateway
forwards it, with the gateway's own `inference_clients`; a second healthrec
polls the server directly into `healthrec-remote.jsonl`. A 504 from the
gateway (a server it declared frozen) keeps its `inference_clients` and
`detail`. The GPU, the ledger's log and the store are on the server's host,
so a split leg refuses a hog, a restart and learning, and `analyze.py` judges
it only on `failures`, `idle_liveness`, `job_outcome`, `peak_fds`,
`ramp_progress` and `batch_coverage`. The server's memory safety is tested by
a leg run on its own host.

**S3 restarts and runs the whole chain again.** After the first round the
gateway is stopped and restarted (`--restarts N` times, default 1), and every
`--models` id runs again, in order, on a fresh database (`cal2`, `cal3` …).
Re-creating `cal` does not empty it, so the first round's extractions would
leave the resumed jobs nothing to do, and a resume has to show work starting
from the persisted store. Restart *r* writes `calibration.after-first.toml`
(r = 1) or `calibration.before-restart{r}.toml` (the store as the stopped
gateway left it, which the restarted one reads), `health-before-restart{r}.json`
and `metadata-after-restart{r}.json` (no suffix for r = 1), and its jobs are
tagged `-resume{r}`, `-resume{r}-2` … (`-resume` for r = 1). `legs.json`
records each `rounds` entry (database, the store it started from) and each
`jobs` entry (round, model, tag, HTTP status, outcome, items). The leg's
outcome is the first job that did not drain: a resumed model with no items, or
a refused POST (`post_failed`), fails the leg. With a seeded store and a small
corpus this is the daily-trickle leg: `--models <five ids> --restarts 3
--seed-calibration <trained store>`.

It deliberately does **not** run `analyze.py` — a leg's verdicts usually want
a `--probe` from `ceiling_probe.py` and a `--baseline-jobs` from a C0 run, and
those are the reader's choice. `--list` prints the scenario table with each
leg's preconditions; `--dry-run` resolves everything and prints the plan
without starting a process.

**`--gpu-total-mb` and the scaling rule.** Every hog figure in the scenario
table is a **fraction of the GPU's total**, never a number of MiB, because a
schedule written for a 97 887 MiB GPU says nothing on a 24 564 MiB one:
`leave-free 12288` is comfortable on the first and more than the model plus
its working set on the second. The rule is

```
mib = round(fraction × gpu_total_mb)
```

with `--gpu-total-mb` defaulting to the GPU total NVML reports for `--hog-device`.
A `leave-free` figure is then floored at `--min-free-mb` (default 1 024) so
the model under test still fits on a small card, and a `hold` figure is capped
at `gpu_total_mb − --min-free-mb` for the same reason. The hog is also given
the floor and takes no more once free is at it, so a hold on host RAM, which
the GPU total does not bound, stops there too. The floor is low on
purpose: at 4 096 it bound S4a, S4c and S4d alike on a 32 GB GPU and made
three legs defined at different levels apply identical pressure. Whenever it
does bind, the leg writes a `floor_bound` event into `legs.json` and prints a
`PRECONDITION:` line naming the scaled figure and the level it was moved to,
because the leg is then measuring the floor and not the fraction. Both the
fraction and the resolved MiB land in `legs.json`, and `--list`'s MiB column
is this host's reference GPU, so a cross-platform comparison can state
exactly what changed. The fractions come from this host's legs: S4a `leave-free`
12 288 / 97 887, S4b's step `hold` 30 720 / 97 887 at t+60 s, S4d
`leave-free` 8 192 / 97 887 released at t+120 s. **S4c's spike is not a
fraction**: it squeezes the GPU to about 2 GB free, so it is 2 048 MiB on
every GPU, not scaled, and raised only by a `--min-free-mb` above it, at
t+90 s and released at t+100 s. On a 32 607 MiB GPU the four resolve to S4a 4 093, S4b 10 233,
S4c 2 048 and S4d 2 729 MiB. Every event is timed **from the job's POST**,
not from the leg's start, because what the scenario describes is a change
during the job. `--hog-event` adds such an event in MiB to any scenario
(`at=60,leave_free=4096`, `at=120,release`), with any `--hog-target`; its
figures are not scaled, but bounded like every figure. Its leave-free level
is solved once, at the event, and then held, as S4a's, so the job's own pool
does not move it afterwards; a scenario's own events keep their re-solve. On
a scenario without a hog of its own, one starts holding 0.

**Descriptors.** `fds.jsonl` is written here, in the JSONL form
`analyze.py::read_fds` accepts — which closes, for the bare-host case, the gap
"Recording file descriptors" below documents. The limit comes from the
gateway's **own** `/proc/<pid>/limits`, never a shell's, and is re-read on
every sample: the gateway raises its soft limit to the hard one a few
milliseconds after it starts, so one reading taken at the recorder's start is
the pre-raise 1024 for the whole run, and a shell's limit is a number 512×
too small. `analyze.py` prices the peak
against the limit recorded *with* it. Off Linux it needs `psutil`; without it
the file is not written and `peak_fds` SKIPs as before.

**Stopping a process, portably.** POSIX: `SIGTERM` to the process, then
`SIGKILL` to its session after `--stop-grace`. Windows: `CTRL_BREAK_EVENT` to
the process group the child was created in (`CREATE_NEW_PROCESS_GROUP`), then
`TerminateProcess`. `vramrec.py`, `healthrec.py` and `hog.py` handle
`SIGBREAK` for exactly this reason, so a Windows teardown flushes its last
samples instead of losing them. The hog is asked to release over its own HTTP
endpoint first on every platform, because that is the only stop whose
completion is observable before the process exits.

`--config` takes a configuration id (`CONFIGS` in `legs.py`, described in
`config/README.md`) or a path to a TOML. An id's config is generated from the
shipped `config/server/default.toml` and comes with its own environment. Its
paths — binary, venv, inference sources — follow `--repo`, which defaults to
the checkout `legs.py` lives in; from a worktree without a venv, pass
`--repo <main checkout>` or `--python`. A path's environment is the
`env.<id>` file beside it, if any, read in Python (`KEY=value`,
`${VAR:-default}`). The repo's own `.env` is loaded first — `--root` chdirs
away from it, so without that every
`${PDFIUM_PATH:-}`-style template in the config would fall back to empty.
Neither file is ever echoed.

### `newrun.py` — results layout and host facts

```
newrun.py --scenario S2 [--run-id 20260903-c1]
          [--results DIR] [--repo DIR] [--force] [--json]
newrun.py --run-id R --host-only      # write/refresh host.json only
newrun.py --latest                    # print the newest run id
```

Prints the absolute scenario directory. `host.json` records the git commit and
branch, the `ui` gitlink, `nvidia-smi`'s driver/CUDA/GPU inventory, the
interpreter and its torch, `/proc/meminfo` total, and the calibration-relevant
environment variables.

### `vramrec.py` — the independent oracle

```
vramrec.py --out DIR/vramrec.jsonl [--interval 0.25] [--duration S]
           [--filter 'inferio|panoptikon'] [--gpu N ...] [--env-key VAR ...]
           [--no-env] [--flush-every N] [--quiet]
           [--smi auto|always|never] [--nvidia-smi PATH] [--smi-interval 1.0]
```

Per sample: every GPU's `total/used/free`, every NVML compute/graphics
process on it (`pid`, `used_mb`, cmdline, `comm`, RSS, VmHWM and the
`CUDA_VISIBLE_DEVICES` / `PANOPTIKON_DEVICE_PIN` / `INFERIO_*` /
`PANOPTIKON_*` variables from `/proc/<pid>/environ`), `/proc/meminfo`
(`MemAvailable`, `MemFree`, `Cached`, swap, `SReclaimable`, `Shmem`,
`CommitLimit`, `Committed_AS`) with the overcommit mode and vramrec's own
cgroup bound (`cgroup_limit_mb`, `cgroup_room_mb`: the least v2 `memory.max`
over the cgroup and its ancestors and the least room one leaves, else v1's;
null when unlimited), and the RSS/VmHWM of every process whose cmdline
matches `--filter`. The bounds are what `cpu.rs` applies to free host RAM, so
run vramrec in the gateway's cgroup (`legs.py` does: both are its children). Runs until
SIGINT/SIGTERM or `--duration`.
A per-process `used_mb` of `null` means NVML answered N/A (WDDM, or a container
without `--pid=host`) — it is never silently turned into 0.

**The Windows oracle, and `oracle_source`.** On WDDM the display driver owns
the allocations and NVML cannot attribute them, so *every* process on the GPU
comes back N/A — which is a recording with no attribution at all, and
`oracle_agreement`, `base_accuracy` and `footprint_agreement` all go blind.
`nvidia-smi --query-compute-apps=pid,used_memory --format=csv` is the
fallback for that platform, and a Windows host measured that **it does not
answer either**: driver 610.74
returned `[N/A]` for every PID, including a torch process holding a touched
2 GiB tensor. Keep the fallback — it is cheap, it is what an older driver or a
`--pid=host`-less container needs, and a null it returns is recorded as null —
but do not plan a Windows pass around it. `vramrec.py` runs it **only when NVML
lists processes on that GPU and prices none of them** (`--smi auto`, the
default) — the WDDM signature. An *empty* list is not that signature: it is
what an idle GPU looks like on every platform, and S2 and S3 sit on one for
minutes before the model loads, so it earns a query only on Windows or once a
query on this host has already priced a GPU NVML could not. The query is passed
`-i <uuid>`, which on driver 610.74 does **not** scope the list (the same
compute-apps table comes back for every GPU); pids are matched by number, so an
unscoped list is harmless. A reading is reused for `--smi-interval` seconds so
a subprocess per GPU per sample does not become the cadence. **NVML wins the
merge**: the fallback only fills a `used_mb` that is still null and appends a
pid NVML never listed. Each GPU row then carries:

| field | meaning |
|---|---|
| `oracle_source: "nvml"` | NVML priced *every* process it listed; `nvidia-smi` was never used |
| `oracle_source: "nvidia-smi"` | NVML priced none of them and the fallback priced at least one — a null fill is not a fill, so **on WDDM, where its answer is itself `[N/A]`, this label never appears**: that GPU reads `"none"` |
| `oracle_source: "nvml+nvidia-smi"` | some by each (a mixed GPU, or `--smi always`) |
| `oracle_source: "none"` | no complete attribution — an idle GPU, a partly-priced one the fallback was not consulted for, or one where the fallback ran and priced nothing (the WDDM shape; the `oracle_age_ms` beside it says the query ran) |
| `oracle_age_ms` | how old the reused `nvidia-smi` reading was, recorded whenever that reading was consulted; `null` when NVML answered |

**Never read a `used_mb` without the `oracle_source` beside it.** `--smi never`
disables the fallback outright; `--smi always` queries on every sample, which
is for comparing the two instruments on a host where both work, not for a
recording. The parser is unit-tested against captured output
(`tests/test_vramrec_smi.py`): a cell in any unit but MiB is refused rather
than rescaled, and `[N/A]` becomes `null`, never 0.

**Why a PID's identity is re-read rather than memoised on sight.** NVML lists a
PID as soon as it touches the driver, and a worker touches it *inside* its
fork/exec window, when `/proc/<pid>/cmdline` still reads empty and
`/proc/<pid>/environ` is not yet the child's. Reading then yields the `[comm]`
fallback (`[panoptikon-spaw]`) and an empty env, and memoising that negative
pins it for the process's whole life: a nemotron worker was lost that way on
an 8 h soak — 815 of 815 samples carried
`"cmdline": "[panoptikon-spaw]", "env": {}`,
so `analyze.py` never recognised it as ours, counted it as external, and
compared its `base_mb` against a different worker's process (a 346.7 %
`base_accuracy` FAIL that was purely a recorder artefact). `ProcCache`
therefore memoises only a *complete* identity — a real argv, plus a readable
environ when env capture is on — and re-reads anything less on the next
sample, which costs three small `/proc` reads per unresolved PID per sample
and resolves within one sample of the exec. A PID that is *permanently*
unidentifiable (a kernel thread, another user's process) settles into the
cache after `MAX_ATTEMPTS` reads **and** `MIN_RETRY_S` of wall clock. Both
bounds are needed: an attempt count alone measures the retry window in
samples, so 64 attempts is 16 s at the default 4 Hz but only 3.2 s at 20 Hz,
and raising the cadence would silently reintroduce the fault.

### `hog.py` — the external world

```
hog.py [--target gpu|ram|mps] [--device N] [--chunk-mb 128] [--tick 0.5]
       [--reeval 2] [--min-free-mb 0] [--progress-every 2] [--duration S]
       [--port N] [--touch-period S] [--out FILE] [--hold-at-end] [--quiet]
       <schedule>

  hold MB
  step MB,SECONDS [MB,SECONDS ...]
  ramp FROM_MB TO_MB SECONDS
  spike MB --every S --for S [--base-mb N]
  oscillate LO_MB HI_MB --period S
  leave-free MB
  idle
```

Control endpoint on `127.0.0.1:<port>`: `GET /state`, `POST /set?mb=N`,
`POST /set?leave_free=N` (with `&pin=1`, solved once and then held),
`POST /resume`, `POST /stop`. Every allocation is
touched; every shrink calls `torch.cuda.empty_cache()` so the driver sees the
release. An allocation failure increments `oom`, records `last_error`, holds
what it got and keeps serving. A fill stops once free is at the level: the
leave-free level or `--min-free-mb`, whichever is higher. It re-reads free
once it has taken a quarter of the level since the last read (at least one
chunk, at most 1 GiB), so after a reading above the level the hog takes less
than that plus one chunk, and what others allocate meanwhile adds to that.
That stop is what ends the fill where allocating past physical memory
succeeds (WSL, WDDM's system-memory fallback) and no failure would. On
`--target ram`, free is what the product's CPU device reads on Linux:
`MemAvailable` less `SReclaimable`, within the commit left under strict
overcommit and the least room the hog's cgroup or an ancestor leaves.

**On macOS the hog stops being counted, and `--touch-period` does not fix
it.** A page touched once and then left idle is aged onto the inactive queue
there, and `free + inactive` is what psutil's `available` — and so the
worker's `min(recommended_max, ram_available)` and the gateway's
`external_mb` — call free. Measured against a hog pinned at a constant
61 440 MiB that released nothing: reported free rose **+4.3 GiB/min**, which
is why an S4a ledger priced only 37–51 GiB of an 89 600 MiB hog and an S4d
leg saw the pressure vanish 42 s before it was released.

`--touch-period S` sweeps every held chunk once per S seconds (MPS re-fills
each chunk; the RAM backend writes one byte per page), records the period, the
method and the reason in the header's `touch` block, and adds
`touched_mb_total`/`touch_sweeps` to every state record. It is **off by
default everywhere**, because two A/B legs on the M3 Max — same hog, 150 s
each, `vm_stat` from outside — said it does not help:

| leg | the hog's own `free_mb`, with `held_mb` flat |
|---|---|
| `--target mps hold 24576`, no sweep | +1.45 GiB/min |
| `--target mps hold 24576`, 20 s sweep | **+3.4 GiB/min** (worse; `Pages inactive` +8 709 against +2 629 MiB) |
| `--target ram hold 12288`, no sweep | +569 MiB/min |
| `--target ram hold 12288`, 20 s sweep | +518 MiB/min (unchanged, inside the drift of a machine that is not idle) |

A `fill_` is a GPU-side write into a Metal buffer whose pages are not the
process's own anonymous pages, so it never puts them back on the active queue.
The RAM hog decays far more slowly to begin with — which is why an S4a
`--target ram` leg held its pressure for a whole job while the `mps` legs
did not, and why `--target ram` is the better pressure source on macOS today.
The MPS decay needs a fix somewhere other than the hog.

While a large allocation is still in flight the hog emits `kind: "progress"`
records every `--progress-every` seconds, so a slow ramp-up is still recorded
(on this host, touching fresh anonymous pages runs at 8-30 MiB/s, so an 8 GiB
RAM hog spends minutes inside one tick). `kind: "state"` is one record per
tick; `kind: "final"` is written after everything is released.

### `corpus.py` — deterministic inputs with known units

```
corpus.py --tier {smoke,ramp,text,pixmix,ocr,audio,pdf,soak,poison}
          --out DIR [--seed 20260903] [--scale 1.0] [--jobs N] [--force]
          [--manifest PATH] [--ffmpeg PATH] [--poison-side N] [--dry-run]
corpus.py --list-tiers
```

The `ocr` tier's pages and the `text` tier's carry **printed words**, not the
grey ruled bars they used to: a page that only looks like text OCRs to
nothing: a `doctr` job over such pages stored 0 text rows and every model
downstream of it found `no items to process`. Their manifest rows carry
`text_bytes`, `rendered_lines`, `rendered_font_px` and `rendered_text_head`,
so OCR output can be read against what was actually printed.

`manifest.json` gives every item a `path`, `kind`, `format`, `bytes`, and
`width/height/pixels`, `seconds` or `pages`, plus a `units` object with what
each of the four cost dimensions would charge it (`item`, `pixel`, `token` =
`bytes/4` uncapped by any model's token window, `audio-second` = the flat 30
the harness charges). Regenerating a
tier with the same seed reproduces the files byte for byte (verified: 205/205
identical sha256 for `smoke`).

Sizes on this host: `smoke` (205 items, 19.3 MiB, 5.6 s) and `ramp` (2 000
uniform 1024x1024 JPEGs, 92.3 MiB, 53 s). `soak` is not generated (`--dry-run`
estimates 12 000 items / 2.1 GiB).

### `healthrec.py` — the gateway's own view

```
healthrec.py [--base http://127.0.0.1:6342] --out DIR/healthrec.jsonl
             [--interval 0.5] [--duration S] [--timeout 4] [--no-queue]
             [--full] [--quiet]
```

Flattens `vram[]` into `vram` and `workers` (`external_mb`, `limit_mb`,
`headroom_mb`, `grants_mb`, `unit_budget`, `deflation`,
`clean_windows`, `max_units_measured`, `knee_units`, `knee_is_local`,
`trial_units`, `retest_after_windows`, `local_samples`,
`effective_margin`, `fit_*`) and `models[]` into a compact per-replica view.
`--full` also keeps the untouched payload under `health.raw`. A refused
connection is a sample with `ok: false`, never a crash. That per-GPU list was
called `boards` before the 2026-09-05 vocabulary rename (`vram`, not `gpus`,
because `gpus` is already the GPU inventory in the same sample);
`analyze.py::health_gpus` reads either name, so older recordings stay
analysable.

Size: about **3.3 kB per sample** with one GPU and one resident (6.9 kB with
`--full`), so a 12 h soak at 2 Hz produces roughly **280 MB** — fine, but
do not add `--full` to a soak. `vramrec.py` at 4 Hz costs about 1.8 kB per
sample per GPU (~1.7 MB per 250 samples measured), i.e. ~1.5 GB over a 12 h
soak: for a soak, raise `--interval` to 1 s unless a sub-second event matters.

### `loadgen.py` — concurrency the job queue cannot produce

```
loadgen.py [--base URL] --out FILE [--corpus manifest.json]
           --model 'id=<inference_id>[,concurrency=N][,items=N][,corpus=PATH]
                    [,group=G][,kind=K][,mode=auto|file|text][,requests=N]
                    [,max_batch=N][,cache_key=S][,lru_size=N][,ttl_seconds=N]
                    [,order=sequential|random][,interval=S][,remaining=N]
                    [,data={"threshold":0.1}]'
           [--model ...] [--duration S] [--requests N] [--timeout S]
           [--seed N] [--warmup-load] [--quiet]
```

`interval=S` paces the *starts* of one slot's requests S seconds apart (a
model's rate is `concurrency / interval`), which is what a soak's low-rate
background load needs; without it a slot runs flat out. `mode=text` sends
the corpus's text items only (a `kind` other than `text` is refused). Items
are read relative to the manifest's directory, so a copied corpus is read
from the copy (`ceiling_probe.py` does the same).

`remaining=N` declares a job of N items. Each request carries
`remaining_items` = N less the items whose requests have returned, and
carries none once that reaches 0, as extraction does. Without it the server
sizes trials on its own demand count (`requests_since_dry`), which a load
whose queue runs dry between requests keeps low.

Records per request: latency, status, item count, the corpus item ids, the
summed units in every dimension, the output count and any
`desired_in_flight_items` the response carries (body or `x-…` header; absence
is never an error). Records per request also carry `ok_items` /
`failed_items` (an item fails when its request failed or its output is an
`__error__` slot) and the `remaining_items` hint sent. Ends with a per-model
summary (p50/p90/p99; `items`/`items_per_s` count items sent,
`ok_items`/`ok_items_per_s` the ones that came back without an error, plus
`failed_items` and `output_errors`). The exit status says the driver ran, not
that requests succeeded: fault-injection legs fail them on purpose. A request
that got no HTTP answer is followed by a 1 s pause. `order=random` repeats for
a given `--seed`.

**`cache_key`, `lru_size` and `ttl_seconds` are required query parameters** on
`POST /api/inference/predict/{group}/{id}` (`PredictParams` in
`panoptikon/src/inferio/http.rs` has no serde defaults) — `loadgen.py` always
sends them.

### `ceiling_probe.py` — ground truth

Measuring a new model's `metadata.cost` for the shipped registry has its own
standing procedure: `docs/model-cost-measurement.md`.

```
ceiling_probe.py --model <inference_id> [--corpus manifest.json]
                 [--group G] [--kind K] [--data JSON]
                 [--mode auto|file|text|audio-npy] [--audio-sample-rate N]
                 [--device N|mps] [--batches 1,2,4,...] [--max-batch 64]
                 [--repeats N] [--warmup N] [--bisect-oom] [--bisect-max N]
                 [--sample-ms 20] [--mps-watermark R]
                 [--repo DIR] [--impl-dir DIR] [--registry FILE]
                 [--out FILE] [--keep-loaded] [--dry-run]
```

Resolves the registry entry exactly as the gateway does (group `config` merged
with the inference id's), pins the GPU with
`CUDA_VISIBLE_DEVICES=GPU-<uuid>` before torch is imported, loads the impl
through `inferio_worker.discovery.find_impl_class`, and measures each batch
with `torch.cuda.max_memory_reserved` / `max_memory_allocated` plus NVML's
per-process figure. Units are priced with the worker's own
`packing.price_inputs`/`batch_units` — including the per-item pixel canvas,
resolved from the registry declaration first and the loaded impl's own
attribute second, as a worker under a grant resolves it, and reported as
`cost.canvas_pixels_in_force` — and the slope is fitted with the same
Theil–Sen estimator as `ledger.rs: robust_fit`, so probe and ledger numbers are
directly comparable. A batch counts as an OOM by the worker's own
`packing.classify_oom` — the same three tiers the ledger acts on, imported
rather than copied — and each row carries the `oom_class` that decided it.
`--dry-run` resolves and prints the plan without touching
a GPU. `--bisect-oom` pairs with `hog.py leave-free N` to find the true OOM
boundary at N MiB free.

**`--device mps`** is the Apple Silicon path: no NVML is loaded and nothing is
pinned (the impls find the one device themselves), and every reading comes
from the worker's own MPS tiers — `driver_allocated_memory()` for the pool and
for the per-process figure, `current_allocated_memory()` for live
allocations, `min(recommended_max_memory(), RAM available)` for free.
`torch.mps` has **no peak and no reset**, so `peak_reserved_mb` is a
post-batch read — the figure the ledger learns — and the true in-batch peak is
sampled by a thread every `--sample-ms` (20 ms; `0` disables it) into
`sampled_peak_mb`, with the gap per batch as `gc_bias_mb`/`gc_bias_pct` and
fitted as `fit_sampled`. That gap is the near-ceiling GC bias and it is not
small: wd-vit at batch 128 on the M3 Max read **16 460 MiB post-batch against
20 064 MiB sampled**, −18 %. `--mps-watermark R` sets both
`PYTORCH_MPS_*_WATERMARK_RATIO` before torch is imported (the spawner pins
1.0), which is how a batch is put near the allocator's ceiling on a machine
whose device total *is* host RAM and which must therefore never actually be
filled.

**ROCm**: where NVML has no GPU `N`, `--device N` is the HIP device index in
KFD order (a single-index `HIP_VISIBLE_DEVICES` wins), pinned as the spawner
pins a ROCm worker: `HIP_VISIBLE_DEVICES`, plus `PANOPTIKON_UNIFIED_GPU=<bdf>`
on an APU. Free and total come from amdgpu sysfs and `nvml_own_mb`/`base_nvml_mb`
from KFD's per-process counter or DRM fdinfo, as `rocm_sysfs.py` reads them for
`vramrec.py`; `device.own_source` lists which were read. The torch figures
are HIP's. The probe exits unless torch is a ROCm build that sees one device
and, after the load, HIP device 0 is the pinned GPU (`memory.device_bdf()`),
and exits on a ROCm torch pinned to an NVML GPU. On an APU no batch starts
(warmup, sweep, each repeat, bisect) while free memory is below the RAM the
CPU device keeps free (a tenth of RAM, 2 to 16 GiB, or a quarter under 8 GiB),
since past host RAM the kernel kills a process. As in the product, RAM is
capped by the least cgroup limit over the probe's cgroup and its ancestors,
and free GTT by the least room they leave. A bisect stopped this way has
`stopped_early: true` and `high_items` the largest size it ran. In any bisect
`low_items` is the largest size that ran whole, `null` when none did.

`--mode audio-npy` is required for the `whisper` and `clap` groups: those
impls read their input with `deserialize_array`
(`np.load(allow_pickle=False)`), so what a probe must hand them is the mono
float32 `.npy` buffer the `audio_tracks` handler builds, not the `.wav`/`.mp3`
container from `results/corpus/audio`. The mode decodes with ffmpeg exactly as
`input_handlers/audio.rs` does, at `--audio-sample-rate` (default 16 000, the
handler's own default; `clap` declares `input_spec.opts.sample_rate = 48000`,
so a clap probe must pass `--audio-sample-rate 48000`). Passing the container
bytes instead fails at batch 1 with `ValueError: This file contains pickled
(object) data`.

It also resolves the calibration fault-injection fixtures, whether or not
`fixtures/install-fixtures.sh` has been run:

```bash
ceiling_probe.py --model calibfixture/oom_second_batch_cuda \
    --registry tools/calibration-protocol/fixtures/registry/calibration-fixtures.toml \
    --impl-dir tools/calibration-protocol/fixtures/impls --dry-run
```

(After installation the shipped scan of `config/inference/` and
`inferio_custom/` finds both on its own.)

#### The probe's output

`<out>.json` is `{"schema": "ceiling_probe/1", "model", "impl_class",
"config", "torch", "transformers", "dtype", "dtype_method", "gqa_check",
"python"}` plus these blocks. `dtype`/`dtype_method` are what the worker's load
response reports (`inferio_worker.memory.resolved_dtype`), and `gqa_check` is
the worker's post-load attention check, run at the same point: per dtype
(`float16`, `bfloat16`, `float32`) `fused`, `expanded` or `check failed`
(undecided), or else `not applicable` or `check failed`.

| block | fields |
|---|---|
| `cost` | `unit`, `aggregation`, `seed_units`, `epoch`, `canvas_pixels`, `canvas_pixels_in_force`, `max_tokens`, `max_tokens_in_force` |
| `device` | `index`, `uuid`, `name`, `total_mb`, `cuda_visible_devices`. On `--device mps`: `index` null, `uuid` the orchestrator's `GPU-MPS`, `total_mb` the recommended-max, `backend: "mps"`. On ROCm: `hip_visible_devices` instead of `cuda_visible_devices`, `uuid` the orchestrator's device key, `bdf`, `unified`, `free_mb`, `own_source` (the sources read, sorted: `fdinfo`, `kfd`), `backend: "rocm"` |
| `load` | `seconds`, `base_nvml_mb`, `base_free_delta_mb`, `reserved_at_load_mb`, `allocated_at_load_mb`, `free_before_mb`, `free_after_mb` |
| `batches[]` | `batch`, `repeat`, `units`, `items`, `ok`, `oom`, `error`, `absorbed_halvings`, `index_limit_events`, `duration_ms`, `peak_reserved_mb`, `peak_allocated_mb`, `delta_mb`, `reserved_before_mb`, `reserved_after_mb`, `nvml_own_mb` (on MPS the `driver_allocated_memory()` own figure), `gpu_free_mb`, and `oom_class` (`source`, `exception`, `device`, `free_mb_at_failure`) or `null`; on MPS with the sampler on, also `sampled_peak_mb`, `sampled_samples`, `gc_bias_mb`, `gc_bias_pct` |
| `fit` | `basis` (`peak_allocated_mb`; `peak_reserved_mb` on MPS, where there is no allocated peak to read), `slope_mb_per_unit`, `intercept_mb`, `residual_mb`, `samples` — or `null` |
| `fit_reserved` | the same fields with `basis` `delta_mb` — or `null` |
| `fit_sampled` | MPS only: the same fields with `basis` `sampled_peak_mb`, i.e. the fit over the true in-batch peak rather than the post-batch read — or `null` |
| `bisect` | `free_mb_at_start`, `reserved_at_bisect_start_mb`, `largest_ok_units`, `largest_ok_items`, `first_oom_items`, `first_index_limit_items`, `low_items`, `high_items`, `stopped_early`, `trace[]` — or `null` |
| `ram_floor` | APU only: `floor_mb`, and `stopped_before[]` (`items`, `free_mb`), each batch not started because free memory was below `floor_mb` |

`fit` is Theil-Sen over (`units`, `peak_allocated_mb`) across every row with
`ran_whole_batch: true` — the currency the ledger fits (it regresses
`peak_allocated - allocated_at_load`, so only the intercept differs), and the
one that reproduces across runs. `fit_reserved` is the same estimator over
(`units`, `delta_mb`), the reserved growth that was the original basis; it runs
1.0-1.5x steeper because reserved is a caching high-water mark, so never seed
from it. Each block carries its own `basis`, so a slope read out of a JSON is
never ambiguous.

`bisect.free_mb_at_start` is measured *after* the `--batches` sweep, whose
reservations the caching allocator still holds, so the memory a bisect probe
can actually use is `free_mb_at_start + reserved_at_bisect_start_mb`. Compare
a boundary against that sum, never against `free_mb_at_start` alone.

#### A shape ceiling is not an out-of-memory condition

A batch can be refused because a kernel's 32-bit element index cannot address
the tensor the batch builds — with the whole GPU free. The impl then falls
back to smaller work and the probe sees a *slow success*, so a bisect that
only looked at `oom` would report a boundary well above the true one: both
easyOCR bisects once reported `largest_ok_items: 37` against a true 28,
because at 29 and above CRAFT's pooling kernel overflowed its index and
easyOCR fell back to per-image processing. `ceiling_probe.py` therefore diffs
`inferio.impl.utils.total_index_limit_events()` across every call, treats such
a batch as not `ok` for both the sweep and the bisect, and records its
boundary as `first_index_limit_items` rather than `first_oom_items` — the two
are different facts about a model and the ledger acts on them differently.
The same diffing catches `total_oom_halvings()`, the OOMs an impl's own
`run_with_oom_retry` swallowed.

#### Registry and canvas resolution

Two rules the probe copies from the orchestrator rather than approximating:

* An `[group.G.inference_ids.ID]` table **replaces** an earlier definition of
  that id wholesale; only group-level `config` and `metadata` merge key by key
  (`registry.rs: load_file`). Deep-merging the id tables lets a shipped key
  survive an override that deliberately omits it —
  `config/registry-C7nc/` exists precisely to run easyOCR *without*
  `metadata.cost.canvas_pixels`, and under a deep merge the shipped `6553600`
  leaked back in and priced the uncapped control at the cap.
* `metadata.cost.canvas_pixels` is **scale-bound**: `cost.rs:
  canvas_from_tables` reads it only for a `pixel` unit and never inherits a
  group's value into an id that redeclares the unit. `[group.clip]` is
  `item`-priced while its VLM ids are not, so inheriting the CLIP tower's
  canvas there would cap a tiled VLM at 378² and under-price every item.

The canvas actually in force is resolved through the worker's own
`packing.resolve_canvas_pixels` (declaration, then the loaded impl's
attribute, then uncapped) and reported as `cost.canvas_pixels_in_force`; the
per-item token window resolves the same way through
`packing.resolve_max_tokens` and is reported as `cost.max_tokens_in_force`.
When the registry supplies `cost.tile_grid`, the probe uses the worker's
dynamic grid pricing. The canvas remains the maximum output area. Nemotron's
epoch 2 capped source pixels cannot be used to fit epoch 3 tile pixels.
Pricing raw pixels here while the ledger prices capped ones would put the two
slopes over different denominators, and two slopes in different denominations
cannot be compared at all — a spurious 4.33x disagreement on nemotron came
from exactly that, with the sides swapped.

### `oracle_calibrate.py` — the mandatory instrument calibration

```
oracle_calibrate.py [--target gpu|ram] [--device N] [--sizes 10240,40960]
                    [--hold 25] [--settle 10] [--tolerance-mb 64]
                    [--ram-tolerance-mb 512] [--chunk-mb 128]
                    [--alloc-timeout S] [--hog-port N] [--out DIR]
                    [--python PATH] [--json]
```

Starts `vramrec.py`, runs `hog.py hold <size>` for each size, and compares what
the oracle saw against what the hog says it held. Exit code 1 if any size
misses its tolerance, so it can gate a run.

- **GPU**: GPU `used` delta and the hog PID's NVML per-process delta, both
  minus the CUDA context (600–700 MiB on this driver) that `hog.py` measures
  once and reports as `context_mb`, so the comparison is payload against
  payload.
- **RAM**: the hog PID's **RSS**, and the **`MemAvailable` recovery at
  release** — the hog frees everything in microseconds, so whatever the kernel
  hands back within a second is the hog's and nothing else's. The naive
  "baseline before vs during the hold" delta is reported but not judged: a
  multi-GB RAM hog takes minutes to fill here, and everything else on the host
  moves during it (it has been off by 5 GiB).

```bash
# first thing, on an otherwise idle GPU:
python/.venv/bin/python tools/calibration-protocol/oracle_calibrate.py \
    --target gpu --device 0 --sizes 10240,40960 --hold 30 --settle 10 \
  && echo "oracle trustworthy" || echo "STOP: the oracle cannot see a known allocation"
```

### `analyze.py` — the verdict table

```
analyze.py --scenario results/<run>/<scenario>
           [--checks all|a,b,c] [--list-checks] [--learning]
           [--expect-ooms N] [--expect-deaths N] [--expect-failures N]
           [--expect-failed-jobs N] [--expect-empty-setters]
           [--expect-deflated]
           [--baseline-jobs FILE | --baseline-items-per-s F]
           [--throughput-floor 0.9] [--utilization-floor 0.25]
           [--idle-window 60] [--join-tolerance S] [--base-window 10]
           [--worker-pattern RE] [--probe FILE ...]
           [--json FILE] [--plot FILE] [--quiet]
           # or point at each file: --vramrec/--healthrec/--hog/--log/
           #                        --before/--after/--jobs
```

Checks (`--list-checks`): `oracle_agreement`, `base_accuracy`,
`footprint_agreement`, `slope_accuracy`, `grant_safety`, `host_ram`, `failures`,
`deflation_recovery`, `idle_liveness`, `utilization`, `throughput`,
`persistence`, `job_outcome`, `ledger_invariant`, `peak_fds`,
`hog_tracking`, `ramp_progress`, `calibration_learned`, `batch_growth`,
`restart_resume`. A scenario declares
which ones apply by passing `--checks`.
Verdicts are `PASS` / `FAIL` / `WARN` / `INFO` (report-only) / `SKIP` (inputs
absent); the exit code is 1 if anything FAILed. Every row prints the numbers
behind it so a near-miss can be adjudicated by a human.

**Check both the grant and the memory the worker actually uses.**
`grant_safety` compares each grant with its priced headroom and the last
`vramrec.jsonl` sample at or before the grant. That sample can still include
a pool the requester released just before the grant. A subsequent drop in
the requester's usage could also come from a failed allocation and retry
after the grant. The timestamps alone cannot distinguish the two. Keep
the failure visible and inspect the worker's log alongside the samples.

For pressure tests, also record the lowest free memory **during** each
window and compare it with the device reserve. A growing batch may need
new allocations even when the ledger credited a large cached pool.
Check the worker's footprint, allocator retries and other processes on
the same device before attributing a dip. Sampling can miss shorter peaks.

The analyzer uses free memory in the preceding sample for its decision. A grant over that free memory is a FAIL, unless the next sample,
within `--join-tolerance` of the grant (default: twice the median gap
between `vramrec.py`'s samples; with one sample, twice its header's
`interval_s`, else 1.5 s), shows a release that covers the shortfall:
the release may have come first, so the grant is listed and the check reads
**WARN**. Only processes other than the requester that are still alive count
as releasing; the requester emptying its cache after an out-of-memory error,
or a worker that died, is a consequence of the grant. When no spawn line names
the grant's model, or the PID it names is not on the GPU (another PID
namespace), the release is computed once with no requester and once with each
of our workers no spawn line ties to another model; covered under some of them
and not all is a WARN naming the model, uncovered under all a FAIL. A
grant with no sample within `--join-tolerance` before it is not decidable, and
also keeps the check at WARN, unless it is a 0 MiB grant, which cannot exceed
any free memory and so counts as decided. Grants on the CPU device are left to
`host_ram`, which judges them against the oracle's host RAM; a leg whose every
grant is on the CPU device has no GPU grant to judge and SKIPs here (a grant
over its own headroom still FAILs). That
clause needs `vramrec.jsonl`, and without it `grant_safety` reports **WARN**,
never PASS, so a silently skipped safety clause is visible in the table. Its
other clause — grant ≤ the headroom it was priced against — only re-checks the
ledger's arithmetic against itself, and `ledger_invariant`'s strict form is not
a substitute either: with `external` deliberately hard-zeroed in the binary,
`limit_mb` became `total_mb` and `ledger_invariant` passed on **0 of 498**
GPU-samples while the oracle clause caught **334 of 335** grants. Record
`vramrec.jsonl` on every leg.

`analyze.py` reconstructs the ledger's behaviour primarily from the structured
log lines added in commit `49822c8b` — it needs
`RUST_LOG=info,panoptikon::inferio=trace,panoptikon::db::batch_auto=debug` and
`INFERIO_WORKER_LOG_LEVEL=DEBUG` in the gateway's environment.

Seven things about the verdicts are worth knowing before reading a table
(three of them close holes that deliberately broken binaries exposed, and the
last one closes a hole in `base_accuracy` itself):

- **`--expect-failures` counts failed *items*, `--expect-failed-jobs` counts
  whole jobs whose outcome is not `completed`.** A scenario whose job is
  *supposed* to fail (a 2.5 GB model asked to load onto a GPU with
  1 GB free), needs the second knob or it reports `job_outcome FAIL` for
  succeeding at its own point. `--expect-empty-setters` is the same escape
  for the zero-item clause: `calibfixture/dies_on_load_cuda` never becomes
  resident, so its setter records 0 items by construction, and
  `--expect-deflated` for `deflation_recovery`: `calibfixture/oom_cuda` runs
  no clean window, so its deflation does not return to 0 within the leg's
  settle, and the model is unloaded when its job ends.
- **`ledger_invariant` has two forms and reports both.** The strict form —
  Σ charges + load reservations ≤ `limit_mb` — cannot hold on a nearly-full
  GPU, because `limit = total − external × (1 + margin)` reaches **0** while
  a model we already loaded legitimately holds gigabytes and nothing would
  unload it, and the reserve cap keeps `limit_mb` off 0
  while the same condition holds. Each breach is therefore classified: a
  sample where a grant was issued beyond its priced headroom is `over_grant`
  and **FAILs**; one where the limit merely fell under a footprint or
  reservation already held is `limit_fell` and is **WARN**, with the counts in
  the detail and the class on every `breaches[]` entry. A sample still holding
  a load reservation when no load is in flight is `stuck_reservation` and
  **FAILs**, breach or not: the reservation leaked past its load. The form that must
  always hold is the one the ledger
  actually enforces and `grant_safety` measures — a grant never exceeds the
  headroom it was priced against, nor the oracle's sampled free memory — and the
  `ledger_invariant` row now restates it inline so the two are read together.
- **`utilization` wants the bisect probe as well as the sweep**
  (`--probe probe-<m>.json --probe bisect-<m>.json`): the check prefers
  `bisect.largest_ok_units` and only falls back to the sweep's largest batch.
- **Match the cost epoch when reusing a probe.** A model can keep its pixel
  cap while changing how it charges smaller images. Nemotron epoch 3 charges
  the tiles produced by its processor. Epoch 2 charged capped source pixels.
  `slope_accuracy` selects the matching stored profile and skips comparisons
  when the recorded host, profile and probe epochs disagree. `utilization`
  ignores boundaries and reserved slopes from a different host cost epoch.
  A missing epoch in an old recording is treated as unknown. If no compatible
  measurement remains, the check reports SKIP and names the mismatch.
- **`utilization` scores the budget a grant carried, not the published one.**
  `/health`'s `unit_budget` is what the ledger offers; the `issued a memory
  grant` lines say what it admitted, and the two part company on a squeezed
  GPU — an S4a leg published 512 while every window ran 1 unit and the check
  read 0.80 PASS, where the largest budget any grant carried was 34 (0.05,
  FAIL). The published figure stands in only for a recording with no grant
  lines, and the detail says so.
- **`SKIP` never means "the run produced no measurement".** It means *this
  harness did not record the input*, and it never sets the exit code. A fault
  that destroys the measurement usually destroys the evidence with it: a
  worker deliberately halving its reported `peak_reserved_mb` came back with
  `slope_accuracy SKIP` and `persistence SKIP` and was caught by a single row
  that only existed because that leg happened to have been run with
  `--probe`. So `slope_accuracy`,
  `utilization` and `persistence` now split the two: "the store was never
  written" / "no worker was ever admitted" is **WARN** (**FAIL** under
  `--learning`), while "you gave me no probe file / no log" is **SKIP** with a
  pointer to what to pass.
- **A learning leg must declare itself, with `--learning`** (or, equivalently,
  by naming `calibration_learned` in `--checks`; `--checks all` declares
  nothing). Under that declaration `calibration_learned` FAILs on any of:
  `fit samples == 0`, no `[[profile]]` in `calibration.after.toml`, or a peak
  `unit_budget` that never rose above the first value recorded **and no local
  size this leg measured** (a budget held where a trial left it is learning,
  not a stall). A model whose every window formed short of the ledger's
  window target, three batches at the budget (`queue_bound_windows ==
  total_batches`), is not decidable and reads INFO, not FAIL. The three
  numbers are exactly the ones `ramp_progress` prints as INFO — the check only
  promotes them to a verdict, which is what closes the whole class of "the
  instrument stopped reporting" faults. Undeclared, the row is report-only.
  Pass `--learning` on every S2/S3 cold-ramp leg.
- **`hog_tracking` is INFO with one FAIL form.** `external` is a
  window-boundary quantity with a real staleness, so a GPU that
  updates *late* is behaving as designed and stays INFO. The one shape that is
  not staleness: the hog held **≥ 1 GiB for more than 60 s** and `external_mb`
  **never moved by a single MiB** across the whole recording — that is no
  update at all, and it FAILs. 60 s is the practical threshold, well above the
  ledger's 10 s staleness window plus one admission window (the worst
  `external_sample_age_ms` measured was 166.9 s, but every such GPU still
  *moved*). Across 14 legs with a hog the only FAIL was a binary with
  `external_locked` patched to return 0 (`0..0 MiB` against a hog holding
  30 720 MiB for 77 s); the nearest miss was a genuinely quiet GPU in a
  container that held 30 s with a flat `external_mb 775..775` and correctly
  stays INFO.
- **`base_accuracy` only judges a replica it can attribute and time.** Three
  rules, all of them added after an 8 h soak reported a 346.7 % FAIL that was
  entirely an instrument artefact (the recorder had memoised a `[comm]`
  cmdline and an empty env for a worker first sighted inside its fork/exec
  window, so the check compared nemotron's `base_mb` against the *MiniLM*
  worker's process). A PID is now recognised as ours by the gateway's own
  `spawned an inferio worker … pid=Some(N)` line as well as by its recorded
  cmdline/environ, so a recording already on disk re-analyses correctly. Among
  our PIDs on the GPU the row takes **the freshest sighting inside
  [spawn, admission]** — the replica is admitted the instant its own worker
  finishes loading, so the newest process is the one that just came up — and
  declines only when nothing on the GPU fits: a GPU holding several of our
  workers is resolved, not waved through and not skipped. And the reading is
  the **minimum over the samples between the load `ok` and the end of the
  replica's idle window**, which closes at its first grant or predict (from
  that instant the process holds the batch's workspace too) or at its
  departure from the GPU (from that instant it is tearing the model down,
  which reads *below* base and would win the minimum outright). Same bounds
  for `oracle_pid_min_mb`, a post-load minimum rather than a lifetime one. A
  demand-driven load starts its first batch tens of milliseconds after the load
  `ok`, so at 1–4 Hz that window is usually **empty**: the row then reports its
  numbers as **INFO** with the reason instead of FAILing on a reading that
  provably contains workspace. To get a judged row, sample faster or run a leg
  that loads without predicting — **`S2-base`** below is that leg. A load
  stall once gave the same reading by accident: a nemotron resident and idle
  for 178.5 s over 714 samples read 3 788 MiB, `base_mb` to the megabyte,
  0.0 %.

#### Checks, one by one

Each row prints the numbers behind it. Thresholds are the defaults; the flags
that move them are in `analyze.py --help`.

| check | compares | threshold | tiers |
|---|---|---|---|
| `oracle_agreement` | the ledger's `external_mb` against (GPU `used` − the NVML usage of our worker PIDs). Skipped from a drained `job_end` (or the hog stop) in `legs.json` to the next `job_start`: the idle gateway keeps its last figure. Skipped where `used` moved past the allowance, or by an unknown amount, during a ROCm per-process scan (`skew_mb`). Skipped where the ledger's free reading (`external_sample_age_ms`) is over 10 s old (`stale_samples`): such a reading is due a refresh, and grant_safety judges any grant priced from it. Skipped where a release was still leaving `used` or the hog moved past the allowance between that reading and the oracle sample. A release window runs from the oracle sample before a process's figure falls until `used` does too, at least 40 ms per GiB and at most 2 s more. A death logged at most 10 s before a worker's PID leaves opens its window. Another process's window counts when it meets that span; one of ours only when it holds either reading. A failed process read opens no window, nor does a PID the row lists as unreadable. Below the allowance, the largest of skew, release and move is subtracted. `read_age_samples` counts those skipped only because the ledger read before both samples | ±1 GiB or 2 % | PASS/FAIL, SKIP without both recordings **and SKIP where the oracle priced no PID** (WDDM: subtracting nothing would report our own footprint as the disagreement) |
| `base_accuracy` | a replica's reported `base_mb` against the oracle's per-process reading for *its* process | ±10 % (`nvml` method, or `fdinfo` against `amdgpu-kfd`; one oracle source per window, KFD preferred) | PASS/FAIL; INFO when the window is empty or the pair is neither |
| `footprint_agreement` | per GPU, `footprints_mb` against the summed NVML usage of our PIDs | ±1 GiB or 2 % | PASS/FAIL |
| `slope_accuracy` | the persisted slope against `ceiling_probe.py`'s **allocated** slope (`fit` where `fit.basis` names it, else the probe's whole-batch `peak_allocated_mb` rows refitted here) | −30 % .. +100 % | PASS/FAIL. WARN (FAIL under `--learning`) when no store was written. SKIP when no probe matches a stored model and cost epoch |
| `grant_safety` | every grant against the headroom it was priced against **and** against the oracle's sampled free memory | no grant over either | PASS/FAIL; WARN without `vramrec.jsonl`, or when a grant has no sample before it or is over free with a covering release (net of both samples' `skew_mb`; an unknown skew covers nothing); SKIP when every grant is a CPU-device grant, whose oracle clause is `host_ram`'s (one over its headroom still FAILs) |
| `failures` | OOM negatives, worker deaths and merged-window fallbacks in the log | `--expect-ooms` / `--expect-deaths` (at least one when declared; for OOMs, not when a DEBUG log has no grant line) | PASS/FAIL |
| `deflation_recovery` | each worker's deflation, from the settle and time-repay lines (`/health` samples when the log has no DEBUG ledger line); a worker that died restarts at 0, and one that left keeps its last value; the window that repays a level does not count toward the next | a level repaid within 3 clean windows; 0 at the end, unless `--expect-deflated` | FAIL on a level held through 3 clean windows, or on a worker still deflated in a health sample read 30 s per level after the negative that set it (the latest due time on the model and GPU): time alone repays it by then; WARN when the recording ended deflated; with `--expect-deflated`, FAIL when it never deflated |
| `idle_liveness` | `grants_outstanding` in the trailing `--idle-window` | must reach 0 | PASS/FAIL |
| `utilization` | the largest granted `unit_budget` against the probe's OOM boundary, capped at the largest size a trial ran (or the working size when the trial omits it). For a competing load, deduct its minimum footprint during the run, including context, plus the minimum grant `reserve_mb`, converted to units with the reserved slope. A RAM load counts only on unified devices. | `--utilization-floor` (0.25) | PASS/FAIL. INFO until a trial measures the working size. A competing load with no reserved slope, or with room for less than one unit, prevents a verdict. SKIP if no compatible probe boundary remains. |
| `throughput` | items/s from the job `LogRecord`s against a C0 baseline, their start-to-end spans less the wall-clock step `legs.json`'s marks measured (`iso` against `t_mono`, the first job's `job_start` to `job_end`; not with an explicit `--jobs`, nor a step under 1 s, since the times are whole seconds, nor when the corrected spans exceed that job's `t_mono` time, or fall short of the records' longer phase (`inference_time` or `data_load_time`, both monotonic), by over 1 s per record, a step outside them; busy time when a span is missing or the corrected spans average under 1 s); both sides corrected, or neither when one recording has no `t_mono` or the baseline file is not a `jobs.json` | `--throughput-floor` (0.9) | PASS/FAIL; INFO without a baseline |
| `persistence` | the store write against the anchor advance that queued it | within 30 s | PASS/FAIL; same split again |
| `job_outcome` | job outcomes and item failures; a job that ran on **0 items** FAILs (nothing else in the report means anything without work) unless the leg declared it, a leg that declared it FAILs when no job did, and so does a job `legs.json` shows did not drain (`job_end` outcome other than `drained`, e.g. cut at `--job-cap`, or no `job_end`); jobs.json is saved after the first job only, so each later job `legs.json` `jobs` lists (a chain's later models, every S3 resume) is judged from its setter's record in the `jobs<tag>.json` saved after it, and a job with no record there FAILs like one on 0 items | `--expect-failures` (items), `--expect-failed-jobs` (whole jobs), `--expect-empty-setters` | PASS/FAIL |
| `ledger_invariant` | Σ charges + load reservations against `limit_mb`; a held load reservation against the load windows in the log (a model's `resolved cost dimension` line to its last admission, `replica loaded`, `worker died fatally` or `load failed` line before its next load, +2 s) | see below | FAIL on an `over_grant` breach or a `stuck_reservation` (held with no load in flight); WARN on a `limit_fell` breach, or a reservation in a recording with no load lines to place it |
| `peak_fds` | peak open descriptors and sockets against the process's own limit | — | INFO; SKIP when nothing recorded them |
| `hog_tracking` | `external_mb` against what `hog.py` actually held | see below | INFO with one FAIL form; WARN when a hog event did not happen: it set a leave-free level, or a hold above 0 at or above what the hog held, and no `hog.jsonl` row (none when the file is missing) shows `held_mb` one chunk higher before the next event; or it set a lower hold and no row shows `held_mb` one chunk lower or at the hold; or the jobs ended before it fired, or `legs.py` saw its request fail; also when the check otherwise SKIPs |
| `ramp_progress` | `unit_budget` / `fit_samples` / the working size over time | — | INFO |
| `calibration_learned` | the same three numbers, as a verdict | see below | FAIL only under `--learning` |
| `batch_growth` | each worker's `/health` `unit_budget`, `knee_units` (W) and `trial_units` (T) per residency (a residency ends at a sample that does not list the worker, and at an S3 restart) against the gain rule in `ramp.rs`, and the kept-size lines' logged rates where present | see below | FAIL past a bound or on a kept size its rates cannot have placed; WARN when a move cannot be tied to a trial because there is no log, or a larger size was kept at a median rate not above the one it left; SKIP without `healthrec.jsonl`, with no working size, or under the retired ramp (grant lines with `ramp_step`, none with `working_units`) |
| `restart_resume` | after each `gateway_stopped` in `legs.json`, the first sample of each worker against the store snapshot taken after that stop, i.e. the file the restarted gateway read (`plan.rounds[].store_before`, else `calibration.after-first.toml` / `calibration.before-restart<n>.toml`) | `knee_units` = the stored size, `knee_is_local`, `max_units_measured` ≥ the stored anchor | FAIL on a mismatch; WARN when nothing was comparable (no fit, so it opens at the seed; several stored rows for one model; a trial ran before the first sample); SKIP with no restart, no readable snapshot or the retired ramp |
| `host_ram` | each host-RAM booking (a CPU-device grant's `mb` less its own pool, exactly; a GPU grant's `ram_new_mb`, its exact fresh share, where the line logs it; on an older line `ram_mb` with a non-zero `ram_reserve_mb`, as an upper bound) against the oracle's host free RAM before it (`MemAvailable − SReclaimable`, within the commit left under strict overcommit and the cgroup's room where the sample recorded them: `cpu.rs`'s Linux rule) and the reserve (`/health` CPU `reserve_mb`, else `cpu.rs`'s total/10 within [min(2 GiB, total/4), 16 GiB]) | see below | FAIL over free with no covering release; WARN for a covered one, a booking into the reserve the gateway's own reading did not allow, a GPU `ram_mb` past the room, a booking with no sample before it, or time under the reserve our workers' growth caused; SKIP with no booking, no `mem` block, or a scope mismatch |
| `batch_coverage` | the `seq` of each replica's `recent_batches` across health samples: a number no sample showed is a batch the recording missed; batches a worker runs after its last sample are not counted, so PASS means no gap between samples, not that every batch was seen | none missed | PASS/WARN; SKIP without `healthrec.jsonl` or when no sample showed a batch |

`ledger_invariant` has two forms and reports both. The strict form — Σ charges
+ load reservations ≤ `limit_mb` — cannot hold on a nearly-full GPU: `limit =
total − external × (1 + margin)` charges the margin against the neighbour's
level and reaches **0** while a model we already loaded legitimately holds
gigabytes and nothing would unload it (measured at `limit_mb = 2813` with
10 GB free and `0` with 4 GB free, our own residents holding 1.2–3.8 GB),
and on a 24 GB card the same physically unavoidable
condition arrives with `limit_mb` well above 0 (the reserve is capped, so the
old zero-limit carve-out was unreachable). Each breach is therefore classified
by cause: `over_grant` — a grant issued in that sample beyond the headroom it
was priced against, the ledger over-committing — **FAILs**; `limit_fell` — the
limit dropping under a footprint or reservation already held, external usage
rising after our pool grew or a placeholder reservation on a squeezed GPU
(closed by commit `ba6708e4`) — is **WARN**. The form that must always hold is
the one
`grant_safety` measures, restated inline on this row so the two read together.
A load reservation is taken when a load starts and released when the load
returns, so any sample holding one while no load of any model is in flight is
`stuck_reservation` and **FAILs** on its own, breach or not; a reservation in
a recording whose log has no load lines cannot be placed and reads WARN.

`batch_growth` holds the published sizes to the gain rule
(`docs/batch-calibration-design.md`, "growing only on a measured gain"): the
ledger asks for the working size W, twice W after a room cut, or the trial's
size T while a trial runs, so a `unit_budget` above max(T, 2W) FAILs; a
trial climbs at most two doublings past the working size it started from, so
T above 4W (the largest W since the sample before the trial began) FAILs, which
also bounds a step-down that reruns the climb's best size; W first set above
every budget a grant line or sample had shown FAILs (it opened at a size no
window ran; a stored size from a restart starts a new residency); and W
moving with no `trial_units` in either sample and no trial line between them
FAILs, or WARNs without a log. Where the kept-size lines (`a larger batch
size measured faster and is kept`, `a smaller batch size measured as fast and
is kept`) log their medians and counts, two necessary conditions of `ramp.rs`
are held as well: both sizes had a median (at least 2 rates, `quiet_rate`),
and a step down keeps a size only while the fastest is below `within ×` its
rate, `within = (1/0.95)^min(1, doublings)`; a breach FAILs. A larger size
kept at a median not above the one it left WARNs (the line does not name the
fastest size the rule compared against). Older logs carry sizes only, and
the detail says the move's gain was not judged.
On the archive it is tight, not vacuous: the f4rx legs reach max budget /
max(T, 2W) = 1.00 and T/W = 4.00.

`host_ram` compares only like with like. The oracle's free is bounded as
`cpu.rs` bounds it where the sample recorded the commit and cgroup figures
(vramrec since 2026-12-19); an older sample is host-wide `/proc/meminfo`
only. The check first pairs the gateway's own host probe lines (`refreshed the GPU's free memory from
the host probe gpu=CPU`) with the samples: a median total gap over max(64 MiB,
1 %) (a cgroup limit) or free gap over the allowance (a strict commit limit or
a cgroup's room) is a scope mismatch and SKIPs, naming it; no probe line is
`unknown` and SKIPs too. A booking into the reserve is told from unrelated
pressure by the gateway's latest reading within 10 s: if that reading still
allowed it, the host lost RAM after the gateway read it, which is listed and
not judged. Each stretch under the reserve is attributed from the sample
before it: our workers' RSS growth (`ours`, WARN), the rest of the host
(`unrelated`), both, or from the start of the recording. On the archive (no
bounds recorded) 91 legs booked no host RAM and 49 were in a cgroup the
oracle did not see, so they SKIP; a leg recorded with the bounds in the
gateway's cgroup is judged in that cgroup's scope. A GPU grant that logs
`ram_new_mb` is judged exactly like a CPU grant (0 books nothing); without
it, its `ram_mb` includes growth the worker already holds and is only an
upper bound.

`hog_tracking` is INFO because `external` is a window-boundary quantity with a
real staleness: `ledger.rs` refreshes it at grant time with a 10 s staleness
window and nothing polls, so the honest bound is that window plus one
admission window, which can be tens of seconds under load (measured:
`external_sample_age_ms` of 85.5 s with a resident and 166.9 s overall).
`HOG_STALL_SECONDS = 60` sits far above any staleness seen on this host and far
below any hog hold a scenario sets up, so a *late* GPU still
reports INFO. The one FAIL form is no update at all: a hog holding at least
`HOG_STALL_MB` (1 GiB — beyond any allocator jitter) for longer than that
while `external_mb` never moved a single MiB across the whole recording.

`calibration_learned` promotes `ramp_progress`'s three numbers to a verdict,
and it exists because a fault that destroys the measurement destroys the
evidence the other checks read: a worker deliberately halving its reported
`peak_reserved_mb` put the high-water below the post-load baseline,
so the `grew` test never fired — `high_water_samples = 0` on all 96 grants, no
fit, `unit_budget` never left the seed of 8, no store written — and
`slope_accuracy` and `persistence` both SKIPped. It FAILs, rather than
reporting, only for a leg that declares itself a learning scenario, on any of:
`fit samples == 0` for some model, no `[[profile]]` in
`calibration.after.toml`, or a peak `unit_budget` no higher than the first
value recorded. The third reads the first health sample as the seed — at
healthrec's default 500 ms that is within a sample of admission, and a leg
that ramps at all leaves it far behind (an S2 leg: 8 → 1024).

**A working size a trial left in place is not a stall.** The seed is a
starting guess, not a floor: a batch grows only on a measured gain, so a model
that gains nothing from larger batches stays at or *under* its seed on purpose,
trying the sizes next to it every so often. A model whose `knee_units`
`/health` marks `knee_is_local`, and which this leg measured (the size moved,
turned local after its worker's first sample, or an `a batch size trial is
over` line names its model and GPU), is therefore never counted as "never
left the seed"; the detail instead names the seed, the size a trial first
left in place, how many times it moved and how low the budget actually ran,
and `ramp_progress` withholds its `REQUEST_UNIT_BUDGET` note for the same
models.

**A size no trial has left in place is a stall.** `knee_units` alone is not
evidence: it is set the moment a replica opens, and it may come from a shipped
profile. `knee_is_local` is false for both; a leg that ends that way at its
seed has measured nothing and is
named as "never left the seed". So is a size `knee_is_local` from its worker's
first sample (a worker is a model on one GPU), never moved and with no trial
line: this machine's store resumed it, and this leg measured nothing. A trial
line with no local size is not enough either: a failed or put-off trial logs
it too. `utilization` reads the same flag, a resumed size included: a size a
trial left in place, on this leg or an earlier one, lowers its denominator
from the probe boundary to the largest size this leg's trials ran, or to the
size itself when no trial line names one. A size no trial has measured is
reported and not judged, since the gain rule sets it no size to reach.

`peak_fds` is report-only and exists because, with local
inference every in-flight predict is loopback HTTP inside one process and so
costs **two** sockets in one descriptor table. In the shipped container
(`nofile` soft 1024) a 2 000-item job reached 983 sockets, `accept` began
failing with EMFILE, SQLite could not open its files and 1 849 items went
unprocessed. The branch raises its own soft limit at startup and clamps the
in-flight ceiling by the descriptor budget; this row is how a platform pass
re-verifies that on its own deployment shape.

#### How a replica is tied to a process

`base_accuracy` and `footprint_agreement` only mean anything if the oracle's
per-process figures are matched to the right processes, and three mechanisms
do that.

**Which PIDs are ours.** Any of three routes: the gateway's own
`spawned an inferio worker … pid=Some(N)` line named it; the recorded cmdline
matches `--worker-pattern`; or the recorded environ carries **both**
`INFERIO_WORKER` and `PANOPTIKON_DEVICE_PIN`, the pair the orchestrator sets
on a spawned worker. `ceiling_probe.py` sets the pin alone and `hog.py`
neither, so neither is mistaken for a resident. The log route exists because
the other two believe the recording: a worker first sighted by NVML inside its
own fork/exec window used to be recorded with the spawning helper's `[comm]`
cmdline and an empty env for its whole life (815 of 815 samples of an 8 h
soak),
which made a resident nemotron worker holding up to 66 GiB count as
*external*. `vramrec.py` no longer memoises that negative, but the log route
is what lets a recording already on disk be re-analysed correctly. A gateway
in a container logs its workers' PIDs in the container's PID namespace;
`vramrec.py` records each process's PID there as `ns_pid`, and a spawn line's
PID is read as the first process with that `ns_pid` to appear on a GPU from
2 s before it on.

**Which of our PIDs is *this* replica.** The pid the log states, when it
states one: the spawn line carries `inference_id=` and `pid=` as two fields
of one event, so there is nothing to infer. Otherwise the freshest
sighting inside `[spawn, admission]` — a replica is admitted the instant its
own worker finishes loading, so the process the oracle sighted last is the one
that just came up, and every older PID is a resident that was already there.
A PID first sighted *before* this replica's worker was forked cannot be that
worker (`SPAWN_CLOCK_SLACK_S` absorbs only an NTP step, never a genuinely
older process). A sighting *after* the admission is unhelpful rather than
disqualifying — the oracle samples at 1–4 Hz and a worker allocates a few
hundred ms before its load returns — so with one PID on the GPU it costs
nothing and with several the row is declined rather than guessed. Both failure
modes were measured: a 346.7 % FAIL was an older worker being the only PID
the recording could see, and an S2-base leg loaded four models onto one GPU
7 s apart, where MiniLM's own worker was first sighted 5 ms *after* its
admission and the freshest resident pid was MobileCLIP's (654 MiB compared
against 732 MiB: 10.66 %, pure attribution).

**Older recordings** name only the impl class (`worker=nemotron-embed-vl`)
and the OS pid on the spawn line; the worker logs `Configured as <inference
id>` a moment later under the same `worker=` label, so the two are paired FIFO
per impl class. That pairing is fail-closed: one impl class serves many
inference ids, the `Configured as` line carries no pid, and two workers of one
class mid-configure can finish in either order — so whenever such a line
arrives with more than one spawn of its class pending, every spawn in that
queue is marked ambiguous and none takes a model. An unattributed pid costs a
cross-check; a cross-paired one would put a *wrong* spawn time on a replica.
`inference_id=<unconfigured>` is the prewarm path, which really has no model
at spawn, and is read as absent.

**The window `base_accuracy` reads** runs from the load `ok` to the replica's
first grant or predict, or to its departure from the GPU, whichever comes
first, and the reading is the *minimum* over it. Both edges matter: past the
first grant the process holds the batch's cuBLAS/cuDNN workspace as well as
its base, and past the departure it is tearing the model down, which reads
*below* base and would win the minimum outright (measured: 3 788 MiB for
178.5 s, then 550). Departure is detected from the ledger's
`credited a departed replica's footprint` line or from the first health sample
that no longer lists the replica, whichever comes first. When no oracle sample
lands in the window, the nearest reading is still reported but the row is INFO:
it provably contains the first batch's workspace. The single-sample reading is
taken with `_at_or_after` rather than "nearest", because the per-process figure
is still *rising* at the admission — measured: 812 MiB 60 ms before the
admission line against a reported 964, and 974 MiB 190 ms after it.

### Recording file descriptors

**No tool in this directory records them** — the gap is deliberate and
documented rather than filled, because the number is only interesting on a
containerised or descriptor-constrained run, and sampling it costs one shell
loop. `analyze.py`'s `peak_fds` row reads either `fds.jsonl`
(`{"iso": …, "fds": N, "sockets": M, "limit": L}` per line) or the plainer
`fdrec.txt` (`<iso> fds=N sockets=M [limit=L]`), whichever the scenario
directory holds, and SKIPs with a pointer to this section when neither is
there. Record it like this (container case; `PID` is the gateway's pid, 1
inside the container):

```bash
# The limit that matters is pid 1's, NOT `docker exec … ulimit -n`: an exec is
# a new process and gets the container's configured OCI rlimit (1024 here),
# while the gateway raises its OWN soft limit to the hard one at start-up
# (panoptikon/src/rlimit.rs). Reading the wrong one puts a number 512x too
# small in the `limit=` column, and analyze.py's `peak_fds` row reports the
# percentage against it.
LIMIT=$(docker exec <container> awk '/Max open files/{print $4}' /proc/1/limits)
while :; do
  printf '%s fds=%s sockets=%s limit=%s\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)" \
    "$(docker exec <container> sh -c 'ls /proc/1/fd | wc -l')" \
    "$(docker exec <container> sh -c 'ls -l /proc/1/fd | grep -c socket')" \
    "$LIMIT"
  sleep 0.5
done > "$DIR/fdrec.txt"
```

Bare-host equivalent: `ls /proc/$PID/fd | wc -l`, with the limit from
`awk '/Max open files/{print $4}' /proc/$PID/limits`.

**Container logs need no pre-processing.** `docker.toml` sets
`[logging] file = ""`, so `docker logs <container>` is the only sink, and the
gateway writes ANSI colour to it; `analyze.py` strips those escapes when it
reads the log, so a raw `docker logs > panoptikon.log` capture parses like a
file sink. (Before that was added, a container leg reported `log 0 events` and
silently SKIPped `grant_safety`, `failures` and `persistence`.) Record it on **every
containerised run** and on any bare run whose `unit_budget` passes ~100: with
local inference each in-flight predict is loopback HTTP inside one process and
costs **two** sockets in one descriptor table, which made the shipped
container shape a release blocker (983 sockets against a 1024 soft limit,
1 849 items unprocessed).

## Platform pass

What a new platform is asked for: **S1, S2, S3, S4a–S4d, S5, S14** plus that
platform's own field-pass items. Three commands, in this order, per scenario.

### 0. The instruments, before any scenario

On a Linux host, the binary needs OpenSSL **development headers** to build
(`openssl-sys`, reached through reqwest → hyper-tls → native-tls):
`libssl-dev` + `pkg-config` on Debian/Ubuntu, `openssl-devel` on
Fedora/RHEL, `openssl` on Arch — without them `cargo build --release` stops in
`openssl-sys` before any command below runs.

```bash
V=python/.venv/bin/python          # Windows: python\.venv\Scripts\python.exe
T=tools/calibration-protocol

$V $T/selftest.py --induce-oom --json platform-selftest.json
$V -m pytest $T/tests -q            # the nvidia-smi and vm_stat parsers
                                   # (pytest comes from `uv sync --group test
                                   #  --extra <accelerator>`; an extra alone
                                   #  does not install it)
$V $T/oracle_calibrate.py --target gpu --device 0 --sizes 10240,40960 \
     --hold 30 --settle 10 || echo "STOP: the oracle cannot see a known allocation"
```

`selftest.py`'s verdict line decides how the rest of the pass is read. Paste it
verbatim into the platform's results together with the tier tables, and
record the two cheap facts asked for everywhere: the **CUDA context size**
(`context_mb`; 666–668 MiB on the reference host) and the **`nvidia-smi` vs
torch total** disagreement (97 887 vs 97 250 MiB here, 0.7 %).

`oracle_calibrate.py` is the instrument gate and is a **CUDA/ROCm** command; on
MPS
there is no per-process GPU counter to calibrate and `selftest.py`'s `mps`
tier is the instrument instead.

### 1. One leg

```bash
$V $T/legs.py --list                 # the table, with each leg's preconditions
$V $T/legs.py --scenario S2 --bin <panoptikon binary> --config C1 \
     --results $T/results --run-id <platform>-1 --dry-run     # check the plan
$V $T/legs.py --scenario S2 --bin <panoptikon binary> --config C1 \
     --results $T/results --run-id <platform>-1
```

Corpora first — a leg refuses to start without one, and refuses one whose
`manifest.json` is missing, of another tier, or stamped with a `generator`
older than the leg table expects (regenerate it with `--force`; the message
says so, as a command `corpus.py` accepts -- a directory's trailing digits
are the `--scale` it was generated at, so `ramp8` is the `ramp` tier). A
corpus named by `--corpus` is judged by its own tier, not the scenario's: S5
over `poison` is the flag used as documented. A chain with a derived text
setter (`textembed`, `tclip`) is refused outright on a corpus with no scanned
page in its manifest, whatever its tier: `smoke`'s images are gradients, so
the OCR writes no rows and the sub-job drains on 0 items. A rescan that
indexes nothing, and a job that runs on no items, end the leg instead of
draining green (unless its fixture declares that it extracts none):

```bash
$V $T/corpus.py --tier smoke --out $T/results/corpus/smoke   # S1, S5, S14
$V $T/corpus.py --tier ramp  --out $T/results/corpus/ramp    # S2, S3, S4a
$V $T/corpus.py --tier ramp --scale 8 --out $T/results/corpus/ramp8  # S4b–S4d
$V $T/corpus.py --tier text  --out $T/results/corpus/text    # S14-textembed
                                                             # (.txt for loadgen,
                                                             #  scanned pages for
                                                             #  the OCR chain)
```

**Model coverage on the S14 leg**, which is where a platform pass finds out
whether a *category* runs there at all. `--models a,b,c` posts one extraction
job per id into the same database in the order given, which is the only way a
derived setter reaches its source (OCR or whisper first, then the setter that
consumes their text). Two categories need more than an id:

```bash
# whisper: the scan attaches no audio unless the job config says so
$V $T/legs.py --scenario S14 --bin <binary> --config C1 --results $T/results \
     --run-id <platform>-14w --scan-audio --models whisper/tiny

# textembed: it eats extracted text, so an OCR has to go first. That whole
# recipe is the `S14-textembed` scenario - the text tier and the OCR chain,
# so neither can be left off (`S14` here gets the smoke tier and a
# `job_never_queued`)
$V $T/legs.py --scenario S14-textembed --bin <binary> --config C1 \
     --results $T/results --run-id <platform>-14t
```

Without either, the job posts, finds `no items to process` and drains in
milliseconds — a leg that passes every check on no data at all. Reaching
`textembed` through `PUT /api/inference/load` instead proves the model loads
but exercises no admission.

A text model's S2 cannot run on the extraction route: MiniLM's work is the
OCR's rows, so its job is as short as the OCR's. A long text ramp uses
`loadgen.py mode=text` over the `text` tier's `.txt` files.

#### The `text` tier, and why `.txt` alone reaches nothing

`textembed` (and `tclip`) declare `target_entities = ["text"]` and
`input_spec.handler = "extracted_text"`: their work query is
`files ⋈ item_data (data_type='text') ⋈ extracted_text`, so a unit of work is
a **text row another setter wrote**, never a file. Two things follow:

* **A `.txt` file is not an input to anything.** `build_extension_set`
  (`jobs/files/mod.rs`) has extensions for images, video, audio, html and pdf
  and none for text, so the scan indexes nothing at all — `total_available`
  is **0** — and no model accepts `text/plain` anyway.
* **An OCR over blank pages is the same as no OCR.** `doctr` over 195 smoke
  images stores **0** text rows (`items_in_db: 0`), because the images have no
  text on them, so `textembed` still has nothing.

So the `text` tier ships both halves: the `.txt` files, which are for
`loadgen.py` (it posts text straight at the inference API and needs no index),
and **300 scanned pages with real words printed on them**, which are what the
extraction route needs. The pages are drawn with Pillow's own bundled font, so
they render the same on every host. Verified on this host with the CPU device
(`CUDA_VISIBLE_DEVICES= INFERIO_DEVICE=cpu`): 36 pages → `doctr` 36 text rows
→ `textembed/all-MiniLM-L6-v2` **36 segments, 36 rows, 0 errors**.

`tags/*` is the cheaper alternative on any image corpus: a tagger writes its
tag string as a text row too, so `--models tags/wd-vit-tagger-v3,textembed/…`
also gives `textembed` work — with the tag string, rather than page text, as
the token count.

Ground truth for the model under test, once per platform, before S2:

```bash
$V $T/ceiling_probe.py --model tags/wd-vit-tagger-v3 --device 0 \
     --corpus $T/results/corpus/ramp/manifest.json \
     --batches 1,2,4,8,16,32,64,128,256,512 --repeats 2 --warmup 1 \
     --empty-cache-between-sizes --out probe-wd.json
$V $T/ceiling_probe.py --model tags/wd-vit-tagger-v3 --device 0 \
     --corpus $T/results/corpus/ramp/manifest.json --bisect-oom \
     --out bisect-wd.json
```

### 2. The verdicts

`legs.py` prints the command and stores it in `legs.json` under
`analyze_command`, with the scenario's expectations already in it -- for an
S5 leg, the ones its fixture was written to produce (`legs.py::S5_FIXTURES`),
not the table's default; add the probes, and a C0 baseline where the leg
judges throughput:

```bash
$V $T/analyze.py --scenario $T/results/<run>/S2 --checks all --learning \
     --probe probe-wd.json --probe bisect-wd.json \
     --json $T/results/<run>/S2/verdicts.json
```

### Per OS

| | Linux (CUDA / ROCm) | macOS (MPS) | Windows (WDDM) |
|---|---|---|---|
| interpreter | `python/.venv/bin/python` | same | `python\.venv\Scripts\python.exe` |
| binary | `target/release/panoptikon` | same | `target\release\panoptikon.exe` |
| the oracle | NVML per-process (`oracle_source: "nvml"`). On ROCm, `mem_info_vram_*` (+`gtt` on a unified GPU, its free bounded by the RAM `vramrec.py`'s own cgroup leaves, so record in the gateway's) with the gateway's arithmetic, keyed from `/health` `gpus[]` under `--health-url` (which `legs.py` passes on ROCm), so `oracle_agreement` is a consistency check there; per process, KFD's `proc/<pid>/vram_<gpu_id>` (`"amdgpu-kfd"`, discrete GPUs only; found by PID in the host PID namespace, else by the PASID in the process's DRM fdinfo) or DRM fdinfo (`"amdgpu-fdinfo"`, the worker's own counter, so `base_accuracy` reports an `fdinfo` base against it without judging); a KFD entry two PIDs reach (a descriptor inherited across fork) is credited once. A row whose `unreadable_pids` (another user's processes, without CAP_SYS_PTRACE) names one of our workers prices no PID for `oracle_agreement` | no per-process GPU counter at all. `vramrec.py` runs its darwin branch with no NVML: one `GPU-MPS` row whose free is `min(total, RAM available)`, per-sample RAM from psutil or `vm_stat`, and our workers listed with RSS only — `oracle_source: "mps-ram"`. Its **total is the worker's recommended-max**, resolved best-first and named in `gpu_total_source`: the gateway's `/health` `vram` row under `--health-url` (which `legs.py` passes on macOS), else `torch.mps.recommended_max_memory()` in a child process, else `sysctl iogpu.wired_limit_mb`, else `hw.memsize × 0.75` — the last a seed that under-states (98 304 against the M3 Max's real 110 100) and failed `grant_safety` on seven legs of an idle machine, on which `oracle_agreement` / `base_accuracy` / `footprint_agreement` all SKIP. The GPU-side self-reports are `selftest.py`'s `mps` tier (`torch.mps.driver_allocated_memory()`, per-process by construction) and the worker's own `driver_allocated` from `/health` | **no per-process oracle at all**: NVML answers N/A for every process and `nvidia-smi --query-compute-apps` answers `[N/A]` too (measured on driver 610.74), so the oracle is GPU-level used/free from NVML plus our own worker's footprint from its `/health` figures, and `oracle_agreement` / `base_accuracy` / `footprint_agreement` all SKIP. NVML is also the only trustworthy *free* reading here: torch's `mem_get_info` over-reports free memory by the desktop's own usage (30 577 vs 25 354 MiB at the same instant, 5.2 GB), so the `torch` free tier is a last resort on WDDM, not a second opinion |
| expected `base_method` | `nvml` (CUDA), `fdinfo` (ROCm) | `mps` (`driver_allocated_memory()` after the load — tier-1, no delta fallback on the happy path) | **`free_delta`** — the degraded tier, and the reason this platform matters. Exercised on an RTX 5090 under WDDM (2026-09 legs: wd-vit-tagger-v3 base 829–898 MiB, 838–857 on most; doctr 677, clip 613, MiniLM 535, florence2 1914), never judged against a per-process oracle, which WDDM has none of |
| pressure | `hog.py --target gpu` | `hog.py --target mps` (torch tensors on the unified device, released with `torch.mps.empty_cache()`) **and** `--target ram` (numpy on the RAM term of the same budget). Prefer `--target ram`: an `mps` hold decays out of every free reading at ~1.5 GiB/min while holding, and `--touch-period` was measured and does not fix it | `hog.py --target gpu` |
| over-admission looks like | an OOM exception the classifier tiers | an OOM exception, or jetsam killing the process | **a throughput collapse, never an exception** — read `throughput_collapse` and per-batch `duration_ms`, and run S4c a second time with the driver's "Prefer No Sysmem Fallback" set |
| descriptors | `/proc/<pid>/fd`, recorded automatically | needs `psutil`; `psutil.Process.rlimit` is Linux-only, so `fds.jsonl` carries no `limit=` — record `ulimit -Hn` in the shell that starts the leg (the gateway inherits it and raises its soft limit to it), and note that macOS `nofile` defaults are low | needs `psutil`; handles, not descriptors |

Two things that are the same everywhere and are easy to get wrong: the
gateway needs `RUST_LOG=info,panoptikon::inferio=trace` and
`INFERIO_WORKER_LOG_LEVEL=DEBUG` or `analyze.py` reconstructs nothing
(`legs.py` sets both), and `vramrec.jsonl` must exist on **every** leg or
`grant_safety`'s oracle clause silently degrades to WARN.

### The MPS pass (macOS, Apple Silicon)

Setup on the Mac, from a clone of the repo (`--extra cpu` is the right extra
here: that wheel *is* the MPS build; `cu128` would pull CUDA libraries that do
not exist on this platform):

```bash
# A non-interactive `ssh mac '...'` gets neither Homebrew nor cargo on PATH.
export PATH=/opt/homebrew/bin:$HOME/.cargo/bin:$PATH
cd ~/projects/panoptikon
uv sync --locked --group test --extra cpu --directory python  # V=python/.venv/bin/python
cargo build --release                               # the gateway binary
```

Then the instruments, from the repo root, with `V` and `T` as above.
`oracle_calibrate.py` is skipped: there is no per-process GPU counter here to
calibrate (see the Per OS table).

```bash
$V -m pytest $T/tests -q
$V $T/selftest.py --json mps-selftest.json
$V $T/selftest.py --induce-oom --mps-watermark 1.0 --json mps-selftest-oom.json
```

The second `selftest.py` is the classifier test: with the 1.0/1.0 ratios the
spawner pins, torch raises `RuntimeError: MPS backend out of memory` at the
recommended-max boundary and `packing.classify_oom` must return a class with
`source: "message_pattern"`. Two bounds make that safe on a laptop — the
filler never overshoots the device total (which here *is* host RAM) and stops
while 16 GiB is still available — and `--oom-cap-mb N` lowers it further; a
run that fills 90-odd GiB before raising is the faithful one, `--oom-cap-mb
8192 --mps-watermark 0.05` is the cheap one that exercises the same wording.
Record the ambient `mps_watermark` from the *first* run: what the shipped
torch defaults to is itself a field-pass question.

Measured on the M3 Max under test (2026-09-06, torch 2.7.1, macOS 26.6.1):
`iogpu.wired_limit_mb` 0, `hw.memsize` 131 072 MiB, and
`recommended_max_memory()` **110 100 MiB** — 0.84 of RAM, not the 0.75 the
orchestrator seeds with and `vramrec.py`'s row falls back to, so the adoption
path is exercised for real by ~11 points. Both watermark ratios were unset
(torch's own default), `base_method` was `mps`, `free_source` `mps`, and the
verdict "no degraded tiers"; `--mps-watermark 0.05` raised `RuntimeError: MPS
backend out of memory ... max allowed: 5.38 GB` after 3 GiB of filler and
`classify_oom` returned `source: "message_pattern"`, which also confirms torch
accepts equal high/low ratios.

Record from the platform table: `mps_watermark`, `iogpu_wired_limit_mb`,
`hw_memsize_mb`, `device.gpu_total_mb` (the recommended-max — this is the
number every leg below wants) and `base_method` (expected `mps`). Also record
`ulimit -Hn` and `ulimit -n` in the shell the legs run in: `fds.jsonl` carries
no limit on this platform, and the soft default is 256.

Then the legs. `--gpu-total-mb` is **the recommended-max, not `hw.memsize`**:

```bash
TOTAL=$(python3 -c "import json;print(json.load(open('mps-selftest.json'))['device']['gpu_total_mb'])")
L="$V $T/legs.py --bin target/release/panoptikon --config C1 --results $T/results --gpu-total-mb $TOTAL"

$L --scenario S1  --run-id mps-1                       # inventory, GPU-MPS, total adoption
$L --scenario S2  --run-id mps-2 --model clip/apple_MobileCLIP-S1
$L --scenario S2  --run-id mps-2t --corpus $T/results/corpus/text \
     --models doctr/db_resnet50_crnn_mobilenet_v3_small,textembed/all-MiniLM-L6-v2
                                    # CLIP and a text model, per the field-pass
                                    # list. The OCR is not optional: it is what
                                    # writes the rows textembed then embeds
$L --scenario S3  --run-id mps-3                       # second job, warm
$L --scenario S4a --run-id mps-4a --hog-target mps     # constant MPS pressure
$L --scenario S4d --run-id mps-4d --hog-target mps     # pressure released mid-job
$L --scenario S4a --run-id mps-4a-ram --hog-target ram # the RAM-pressure variant
$L --scenario S14 --run-id mps-14                      # packaging / model coverage
```

S4a is run twice on purpose: on a unified device the two hogs take the *same*
memory by different routes, and only the `ram` run tests that the RAM term of
`min(recommended_max, ram_available)` moves the budget at all.

Five more items, none of which is a `legs.py` scenario:

* **Jetsam death-as-negative.** Drive a deliberate over-budget
  (a leg with `--hog-target mps` holding most of the device, or a batch above
  the ceiling `ceiling_probe.py --bisect-oom` found) until macOS kills a
  worker. There is no traceback and no exception: the check is that the
  replica's death is recorded as a **negative** observation (DP-2) and the
  ledger's budget comes down, not that anything was caught in-process.
* **Near-ceiling GC bias — measured by `ceiling_probe.py` itself.** The MPS
  allocator collects cached buffers when an allocation crosses the *low*
  watermark, so the post-batch reading the ledger learns from can sit below
  the true peak. The probe reports both figures and their difference per
  batch:

  ```bash
  $V $T/ceiling_probe.py --model tags/wd-vit-tagger-v3 --device mps \
       --corpus $T/results/corpus/ramp/manifest.json \
       --batches 64,128 --repeats 2 --sample-ms 20 \
       --empty-cache-between-sizes --out probe-wd-mps.json
  ```

  Read `gc_bias_pct` per batch and the `fit` vs `fit_sampled` slopes.
  Reproduced on the M3 Max with exactly that command: 0.03 % at batch 64 (both
  repeats) and at batch 128's first repeat, then **17.96 % on batch 128's
  second repeat — 16 460 MiB post-batch against 20 064 MiB sampled**, the
  figure quoted above, to the MiB. The slopes differ by the same margin, `fit`
  152.9 against
  `fit_sampled` 181.1 MiB/unit. Two repeats are the point: the first pass
  fills the pool, the collector runs during the second. `--mps-watermark R`
  puts a batch near the allocator's ceiling without filling the machine.
* **A host-RAM OOM on a CPU-priced Mac — `calibfixture/cpu_alloc_oom`.** The
  fixture (`python/tests/inferio_worker/fixture_impls/cpu_alloc_oom_impl.py`,
  installed by `fixtures/install-fixtures.sh`) raises torch's
  `DefaultCPUAllocator: can't allocate memory` without allocating anything.
  Conditions: Apple Silicon, the server run with `accelerator = "cpu"` so the
  replica's currency is host RAM, and a priced window (the id carries its own
  `metadata.cost`, so the ledger grants units). What it proves is that the
  free figure follows the **currency**: under `accelerator = "cpu"` the
  replica is admitted to the CPU and `oom_class.free_mb_at_failure` is the
  machine's *available RAM* (it tracks `vm_stat`), and under the negative
  control, the same fixture with `accelerator = auto`, it is admitted to
  GPU-MPS and the figure is `recommended_max_memory()` minus the pool, to the
  MiB. Read the **device and the grant** — measured on an M3 Max, CPU /
  98 304 MiB against GPU-MPS / 109 231 MiB — not the margin between the two
  free readings: `recommended_max` is ~0.84 × RAM and an idle 128 GiB Mac has
  about that much available, so they separated by 153 MiB, **0.14 %**.
  `unit_budget` halves on every grant (8 → 1 over six),
  from the `marker` tier (`INFERENCE_OOM_WINDOW`), which is trusted outright.
  `oom_verdict` itself is **`Contradicted`**, and correctly so: the fixture
  allocates nothing, so at the instant it raises there is more free than the
  window was granted and the veto fires. `Trusted(Corroborated)` needs a
  fixture that really consumes the memory it asks for (`free_mb_at_failure <
  grant.mb`); this one cannot reach it.

* **Compression-regime collapse.** Over-allocate with `--target ram` and watch
  for the `throughput_collapse` flag: macOS compresses before it swaps, so
  over-admission degrades rather than raising.
* **Wired-limit re-adoption — needs sudo, so the user runs the sysctl.** With
  the gateway running, raise the limit
  (`sudo sysctl iogpu.wired_limit_mb=<N>`), then trigger a model **(re)load**
  and confirm the GPU re-adopts the new recommended-max instead of refusing
  the replica. Expected in the window between the two: the running replicas'
  samples disagree with the GPU total and are dropped by the currency check,
  one WARN per replica, the orchestrator pricing off its own RAM-based
  refresh — safe, because the stale total is the *lower* one, and
  self-correcting at the next load. Restore the sysctl afterwards (0 is the
  driver default).

## A scenario, end to end

The base URL differs per configuration — `config/README.md` lists the ports
(C1 6342, C0 6352, C2 6362, C3 6372) and `config/run-gateway.sh` launches one.
The example below uses C1.

```bash
V=python/.venv/bin/python
T=tools/calibration-protocol
RUN=20260903-c1
DIR=$($V $T/newrun.py --scenario S2 --run-id $RUN)

cp data/inferio/calibration.toml "$DIR/calibration.before.toml" 2>/dev/null || true
$V $T/vramrec.py   --out "$DIR/vramrec.jsonl"   &
$V $T/healthrec.py --out "$DIR/healthrec.jsonl" &
$V $T/hog.py --out "$DIR/hog.jsonl" --port 6401 --target gpu --device 0 leave-free 12288 &

# ... run the scenario ...

kill %1 %2 %3
cp data/inferio/calibration.toml "$DIR/calibration.after.toml"
cp data/panoptikon.log "$DIR/panoptikon.log"
curl -s "http://127.0.0.1:6342/api/jobs/data/history?index_db=cal&page=1&page_size=50" \
    > "$DIR/jobs.json"
# --learning: S2 is a cold ramp, so a leg that learns nothing must FAIL, not SKIP
$V $T/analyze.py --scenario "$DIR" --probe "$DIR/probe-wd.json" --learning \
    --json "$DIR/verdicts.json" --plot "$DIR/timeline.png"
```

### S2-base — the leg that gives `base_accuracy` something to judge

`base_accuracy` can only judge a replica from the samples between its load and
its **first grant or predict**; past that instant the process holds the batch's
workspace as well as its base. A demand-driven load starts its first batch tens
of milliseconds after the load `ok`, so at 1–4 Hz that window is normally empty
and every row is reported unjudged (measured: 42 of 60 legs INFO). `S2-base` is
the
leg that fixes that, by loading each model under test and then doing **nothing**
for at least 60 s, which is hundreds of samples of flat plateau at oracle
cadence. No corpus, no job queue, no hog — the whole point is the absence of
work. Run it once per configuration; it takes about two minutes.

```bash
V=python/.venv/bin/python
T=tools/calibration-protocol
RUN=20260904-c1
DIR=$($V $T/newrun.py --scenario S2-base --run-id $RUN)

# The gateway must be up with the standard calibration logging
# (RUST_LOG=info,panoptikon::inferio=trace ...), and no job may be running.
$V $T/vramrec.py   --out "$DIR/vramrec.jsonl" --interval 0.25 &
$V $T/healthrec.py --out "$DIR/healthrec.jsonl" &

# `lru_size` must be at least the number of models sharing the cache key, or
# the second load evicts the first and only the last model is resident.
$V $T/loadgen.py --base http://127.0.0.1:6342 --out "$DIR/loadgen.jsonl" \
    --prewarm-only --hold 90 \
    --model 'id=tags/wd-vit-tagger-v3,lru_size=4' \
    --model 'id=clip/apple_MobileCLIP-S1,lru_size=4' \
    --model 'id=textembed/all-MiniLM-L6-v2,lru_size=4' \
    --model 'id=clip/nemotron-embed-vl-1b-v2,lru_size=4'

kill %1 %2
cp data/panoptikon.log "$DIR/panoptikon.log"
$V $T/analyze.py --scenario "$DIR" --checks base_accuracy \
    --json "$DIR/verdicts.json"
```

Expected: **`base_accuracy` PASS**, every model judged (no `[not judged: ...]`
and no `[report-only: ...]` on the verdict), each row carrying an
`oracle_window_samples` in the hundreds and an `error_pct` of a few percent or
less. Read the JSON, not just the table: a row is only evidence if
`cadence_blind` is `false`. Three things turn it back into INFO or SKIP, and
each is a mistake in the leg rather than a result —

* **something predicted.** Anything that touches a model during the hold — a
  running job, a stray `loadgen.py`, the UI — closes its window at the first
  grant. `first_work_dt_ms` in the row names the moment.
* **a model was evicted.** `lru_size` below the model count, or a
  `ttl_seconds` shorter than the hold, ends the window early; the row's
  `oracle_window_samples` collapses and the detail says the window closed at
  "the replica's departure".
* **the load failed.** `loadgen.py` exits non-zero and the `kind: "hold"`
  record lists the model under `models_failed`.

The one thing this leg cannot do is judge a `base_method` that is not `nvml`:
a worker that fell back to a torch-allocator reading is reported and never
judged, because it is not measuring the same quantity as the oracle.

## Corpora

Corpora under `results/corpus/` (all git-ignored, all regenerable from
`corpus.py` with the default seed): `smoke` (205), `ramp` (2 000),
`ramp8` (16 000 — S4b–S4d need a corpus that outlives a 10-minute profile),
`text` (2 000, for the token model via `loadgen.py`; `.txt` is not indexable,
so it cannot be driven by a job), `poison`, `poisonmix`, `pixmix`, `ocr` and
`audio`. `soak` is not generated.
