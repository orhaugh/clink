# Embedded execution

> How `clink run <file>.sql` runs the whole engine in one process with no
> daemons; the EmbeddedEngine class behind it; and libclink, the pure-C
> embedding ABI with collect-to-Arrow results.

## Overview

Embedded execution packages the full runtime - Coordinator, Worker, the SQL
frontend, and every linked connector - inside a single process. The connector
catalogue is installed through `clink::plugin::install_defaults` at the front
doors (`clink run`'s tool TU and libclink's `clink_engine_open`), whose
`CLINK_HAS_*` guards resolve in a TU that links the impls - so embedded SQL
reaches the same connectors a cluster node does (Kafka, Iceberg, Postgres, ...),
not just the built-ins. `clink run
pipeline.sql` starts an in-process Coordinator and Worker pair connected
over an ephemeral loopback port, folds the script's DDL into a session catalog,
compiles each `INSERT INTO ... SELECT` (or materialized-view statement) to a
`JobGraphSpec`, submits it straight to the in-process Coordinator, and blocks
until the jobs finish. Nothing about the job differs from cluster execution:
the same planner, the same chain materialisation on the Worker, the same
checkpointing machinery. Adding `--coordinator-host`/`--coordinator-port` to the same command
compiles the same file and submits it to a running cluster instead - one verb
from a single machine to a cluster.

Measured on a Release build (2026-07-12, 12-core Apple Silicon, 20 runs) with
`benchmarks/embedded_footprint.py`: ~155 ms median (140 min, 166 max) from
process start to the first result row on stdout for a file-source query - engine
bring-up dominates, the operator chain barely registers. A Debug build is
several times slower (~0.5 s), and an earlier "~100 ms" figure predated the full
connector registry. `benchmarks/embedded_footprint.py` also reports memory:
~48 MB peak RSS at startup (a small input), rising under load; the
`embedded_first_row_budget` ctest (Release builds only) gates the first-row
median against a budget with headroom for CI variance so the number cannot
silently regress.

## Where it lives

- `include/clink/embed/embedded_engine.hpp`, `src/embed/embedded_engine.cpp` -
  `EmbeddedEngine`: the in-process coordinator + worker pair plus the script-execution and
  await/cancel surface. The `clink::embed` CMake target.
- `include/clink/embed/clink.h`, `src/embed/clink_c.cpp` - libclink: the
  pure-C ABI over EmbeddedEngine (`clink_shared` CMake target, artifact
  `libclink.so` / `.dylib` with the engine and every built connector linked
  in statically).
- `include/clink/embed/collect_hub.hpp`, `src/embed/collect_hub.cpp` - the
  `connector='collect'` plumbing: per-engine queues of typed Arrow batches,
  the process-wide scope registry that lets process-wide sink factories find
  per-engine queues, and the `collect_sink_row` factory.
- `include/clink/sql/script_runner.hpp`, `src/sql/script_runner.cpp` -
  `run_script`: the statement-processing loop shared by `clink_submit_sql`,
  the embedded runner, and any future front door. DDL folds into the caller's
  catalog; every compiled job goes to a caller-supplied `SubmitFn` (HTTP POST
  for the tool, `Coordinator::submit_job` for the embedded engine).
- `tools/clink_run_sql.cpp` - the `clink run <file>.sql` front end: flag
  parsing, the embedded/remote fork, and Ctrl-C handling.
  `tools/clink_run_sql_stub.cpp` links in its place when the build has no SQL
  frontend (`CLINK_BUILD_SQL=OFF`) so the CLI still links and errors usefully.
- `tools/clink_submit_job.cpp` - `clink run` dispatches to the SQL front end
  on the argument shape (a positional ending `.sql`, or `-e`/`--file`); the
  compiled-job `.so` path is untouched.

## How it works

### The in-process cluster

`EmbeddedEngine`'s constructor installs the built-in and SQL operator
factories once per process, then builds the same topology the SqlRuntime
end-to-end suite proves: `Coordinator::start(0)` binds an ephemeral loopback
port, `expect_workers` + `Worker::connect_to_coordinator` + `await_registrations`
make registration deterministic (no settle sleeps). Slots default to 64 -
slots are placement bookkeeping, not threads, so a generous default keeps
deep plans deployable at no cost.

Each compiled job is submitted with a per-job `CheckpointConfig` assembled
from the engine options: `--checkpoint-dir` enables checkpointing (periodic
trigger cadence from `--checkpoint-interval-ms`, default 10 s), and
`--state-backend` carries a state-backend URI exactly as a cluster submit
would (`rocksdb:///path`, `remote-read://bucket`, ...). Control and data
planes ride loopback TCP; short-circuiting same-process edges is deliberate
future work, not a correctness gap.

The first engine in a process also configures the logging core, honouring
the `CLINK_LOG_LEVEL` env var (`trace`..`error` / `off`, default `info`)
exactly as `clink_node --log-level` does, with synchronous sinks - a library
must not spawn logging threads it cannot promise to join. A host application
that initialised `clink::logging` before opening an engine keeps its own
configuration.

`clink run <file>.sql` and pyclink's `Engine` set the level to `warn` when the
variable is unset, so a run prints its results, its warnings and its errors
and not each task's lifecycle; `CLINK_LOG_LEVEL=info` brings that back. The
C++ `EmbeddedEngine` and libclink's C ABI keep the `info` default, since their
host decides what its log carries.

### Resuming after a restart

An embedded run is one process, so a crash or a kill takes its coordinator,
its worker and every in-flight checkpoint with it. With `--checkpoint-dir`
set, running the same script again continues the job from its own
checkpoints instead of starting it from nothing. Without that, a rerun
re-read its sources from the beginning and re-published everything its
exactly-once sinks had already committed.

The submit (`CheckpointConfig::resume_existing`, set by the engine unless
`--fresh`) treats the rerun as a coordinator takeover and chooses the restore
point the way HA recovery does. For a job with a sink whose commits are not
recoverable, that is the newest CONFIRMED checkpoint, after in-doubt
resolution has had its chance to confirm the completed ones above it. For
any other job it is the newest COMPLETED checkpoint. New checkpoints number
above every id already on disk, so nothing the earlier run wrote is
overwritten.

Three rules decide which run resumes and which starts over:

| Last run in this directory | Rerun of the same script | Rerun of a different script |
|----------------------------|--------------------------|-----------------------------|
| Did not finish (killed, crashed, cancelled with Ctrl-C, or failed) and completed a checkpoint of its own | Resumes from its checkpoints | Refused |
| Did not finish, and completed no checkpoint of its own | Starts from empty state | Starts from empty state |
| Reached the end of its input cleanly | Starts from empty state | Starts from empty state |
| Any, with `--fresh` | Starts from empty state | Starts from empty state |

Each INSERT statement of a script is its own job, and every job keeps its
state under its own root in the checkpoint directory, `_state/<id>/`, beside
its markers under `_jobs/<id>/`, so the jobs of one script resume from their
own checkpoints (design record [013](../design/013-state-namespaced-by-job.md)).
A resume names the job's marker directory, and a checkpoint directory written
before state was namespaced by job, which holds the state at its top level,
resumes from there.

Job ids restart at 1 in every process, so the markers under
`_jobs/<id>/` say only that some job with that id ran there. The
`graph-fingerprint` file beside them (`job_graph_fingerprint`, a hash of the
compiled job graph without the engine-local collect scope) says whether it
was this job. A resume whose fingerprint differs is refused, and the error
names both fingerprints and the two ways out: a new checkpoint directory,
or `--fresh`. `clink run` exits 1 on the refusal.

The fingerprint leaves out one param, and only on some operators:
`columnar_output`, the typed output schema the planner writes onto a window
or join that may emit columnar batches, is left out on an operator that
feeds `row_bind_columns`, the bind in front of every SQL sink. Up to v0.10.0
the planner never wrote it there; after v0.10.0 it does when the sink behind
the bind takes a columnar batch (blackhole, native ClickHouse), so a
windowed aggregate whose SELECT is its own output gains it. It changes
neither what state the job keeps nor how its keys route, so a job of that
shape interrupted under v0.10.0 resumes rather than being refused. On every
other operator the param is part of the fingerprint, as it was in v0.10.0:
a job whose window or join already carried it, such as a join behind its
projection or a window feeding a `HAVING` filter, keeps the fingerprint it
recorded. `EmbeddedEngine.AJobInterruptedUnderTheLastReleaseResumes` pins
all three shapes against the fingerprints the v0.10.0 release recorded.

`row_layout` is left out on every operator. It is the Row sidecar layout the
coordinator admitted for one deployment, and the coordinator adds it to the
Deploy frames it sends, never to the submitted spec the fingerprint is taken
from; no released planner ever wrote it, so leaving it out changes no
recorded fingerprint. The embedded engine admits the second layout through
its own deploy (its in-process worker registers at this build's protocol
version), and
`EmbeddedEngine.AdmittingTheSecondRowLayoutLeavesTheResumeFingerprintAlone`
pins that the admitted run records the v0.10.0 fingerprint.

The codes `ts_ms` and `tstz_ms` are read back as `str` before hashing, in
every operator's `schema_columns` and `columnar_output`. They are the second
Row layout's spelling of a TIMESTAMP and a TIMESTAMPTZ column, which the
planner writes into the columnar JSON decode's schema and into the
born-columnar schemas of a join and a window, where every released planner
wrote `str`. No released planner wrote either code, so reading them back
changes no recorded fingerprint, and how a column is carried changes neither
what state the job keeps nor how its keys route: a key's fold reads the same
integer from a millisecond column as from the row. Every other code, and
every column name, is hashed as written.
`EmbeddedEngine.AJobInterruptedUnderTheLastReleaseResumes` pins a window with
TIMESTAMP aggregates feeding a `HAVING` filter and a join carrying a
TIMESTAMP and a TIMESTAMPTZ against the fingerprints v0.10.0 recorded, and
`EmbeddedEngine.JobsCarryingTimestampsKeepTheFingerprintsTheLastReleaseRecorded`
does the same for a Kafka JSON table with both column types, whose v0.10.0
fingerprint was recorded by the v0.10.0 runtime image.

The check runs in the coordinator, on a job submitted with
`CheckpointConfig::track_runs`, which only the embedded engine sets. A job
submitted to a cluster, and one an HA leader takes over, restores from the
checkpoint it is given and records no fingerprint.

A run that starts from empty state records `_jobs/<id>/run-base`, the id it
numbers its checkpoints above. Checkpoints at or below it belong to earlier
runs and are never resumed, so a run killed before its first checkpoint
completes starts over next time. Without the base it would be handed the run
before it: after a clean finish, sources at their end; after `--fresh` with a
changed script, another graph's state. For a job whose sinks need commit
confirmation, a run whose completed checkpoints never committed also starts
over, since nothing of it was published.

A clean end of input writes `_jobs/<id>/FINISHED`, and every deploy removes
it. A rerun of a finished bounded job, such as a load over new input or a
full-refresh materialized view, therefore runs it again, rather than
resuming it at its end, where it would publish nothing. A run that dies
before finishing leaves no marker, so the next run resumes it.

A resumed run's file sinks continue their output rather than truncating
it. The plain `file` sink and the partitioned sinks append on any restore,
and an overwrite sink keeps its staging file. Rows after the restore point
are written again as the sources replay them, which is those sinks'
at-least-once contract; `delivery_guarantee='exactly_once'` is the
exactly-once file path. A kill in the middle of a write can leave a partial
last line, which the resumed run appends after. Any restore, a cluster
restore from a savepoint included, appends to an existing output file rather
than replacing it. A Parquet file cannot be appended to, so the plain
`parquet` sink writes a directory of complete part files instead, one per
subtask per checkpoint interval; a resumed run keeps the parts already
written and adds its own, on the local disk and on S3, GCS, Azure and
WebHDFS alike.

### Await and cancellation

`await_all` polls every submitted job in 200 ms slices. A caller-supplied
`cancel_requested` hook (the CLI wires it to a SIGINT flag) flips the run
into cancellation: every job is cancelled, and the drain continues under a
30 s cap so a wedged cancel cannot hang the caller. A user stop is treated
as a normal outcome for an unbounded pipeline - the CLI exits 0, reporting
any teardown errors as notes. A second Ctrl-C force-quits (exit 130).

### Bare SELECT and the print sink

A bare top-level `SELECT` has no sink, so the script runner (when the
embedded front door enables `bare_select_to_print`) binds the SELECT for its
output schema, registers a synthesised `connector='print'` table carrying
that schema (Arrow types verbatim - `ColumnSpec` holds `arrow::DataType`),
and compiles the statement as `INSERT INTO` it. The print sink
(`print_sink_row`, registered with the other SQL built-ins in
`src/sql/install.cpp`) writes one JSON line per record to stdout; changelog
rows print with their kind prefixed (`-U` / `+U` / `-D`) and the
`__row_kind` marker stripped, so a retracting TOP-N reads naturally. Remote
submission rejects a bare SELECT: its print sink would write to a
Worker's stdout, not the user's terminal.

### libclink and the collect sink

libclink is one shared library plus one pure-C header (compiles as C99; the
Arrow C data/stream interface structs are reproduced verbatim so the header
stands alone). The surface is handle-based: `clink_engine_open` starts an
EmbeddedEngine, `clink_exec` runs a script, `clink_job_wait` /
`clink_await_all` / `clink_cancel_all` control the submitted jobs, and
`clink_last_error` carries diagnostics - in library mode the engine's err
stream is captured into the handle rather than written to stderr. ABI
compatibility is guarded by `clink_abi_version()` (compare it with
`CLINK_EMBED_ABI_VERSION` once, at load); `clink_version()` names the
library release for logging. Options travel in `clink_engine_options`,
initialised with `CLINK_ENGINE_OPTIONS_INIT`: its leading `struct_size` lets
the struct gain fields across 1.x releases without a version bump, because
the library reads only the fields the caller's size covers. The header
states the full growth rules; the exported symbol set is the tracked
manifest `scripts/libclink-abi-symbols.txt` (see
[protocol compatibility](protocol-compatibility.md#embedded-c-abi)).

Rows reach the host through `connector='collect'`: the sink converts each
Row batch to a typed Arrow RecordBatch with the same schema-driven batcher
the wire uses (`make_row_columnar_arrow_batcher`; declared column types,
utf8 fallback for shapes outside its set, and the batcher's prepended
engine event-time column stripped so the host sees exactly the declared
SELECT columns). Batches land in a per-table queue owned by the engine's
CollectHub, and `clink_collect_stream` exports the queue as an
`ArrowArrayStream` via `arrow::ExportRecordBatchReader` - zero-copy into
pyarrow, DuckDB, polars, or Arrow C++.

Collect stays on the V1 row layout (see
[columnar execution](columnar-execution.md#row-sidecar-layouts)): TIMESTAMP
and TIMESTAMPTZ columns reach the host as utf8 text, whatever the engine
carries between its own operators. The sink builds its batcher from the
planned `schema_columns`; the reader builds its schema from the declared
columns through the same V1 codes
(`parse_row_schema(serialize_row_schema(cols, RowLayout::V1))`), so the
reader's schema equals the schema of every batch the sink pushes, for every
SQL type.

The factory-to-engine binding works by scope stamping: sink factories are
process-wide, queues are per-engine, so each engine registers its
CollectHub under a fresh scope token and stamps that token onto every
`collect_sink_row` op at submit time; the sink resolves its hub through the
registry at open(). This is also what makes collect embedded-only: a
cluster submit carries no scope (and cluster Workers have no factory),
so it fails loudly rather than silently writing nowhere.

Stream semantics: one consumer per table; `get_next` blocks until a batch
arrives; the stream ends once every batch is read, no sink subtask is open,
and every job writing the table has ended. The sink subtasks alone cannot say
so: they open and close at different moments, all close during a restart, and
none opens when a job fails before its sink does. The engine records at submit
which jobs write each collect table, and the reader asks it whether they have
ended. A job that failed ends its stream with the failure, after every row it
delivered, so a short result never reads as complete; a job the user cancelled
ends it normally. Closing the engine wakes blocked readers with a cancelled
status, and an exported stream stays safe to drain and release after the
engine is gone (it keeps its queue alive).

Changelog semantics: a plain collect table is append-only - a retracting
(changelog) SELECT is rejected at bind so retractions are never silently
flattened into inserts. Declaring the table with `changelog='true'` opts
in: the Arrow stream then carries a leading `row_kind` utf8 column
(`insert` / `delete` / `update_before` / `update_after`) ahead of the
declared columns, populated by the sink from each row's changelog kind
(unmarked rows are inserts), and the host applies the changelog itself -
add on insert/update_after, remove on delete/update_before. The reader
prepends the identical field to its schema, so both sides stay
byte-identical; a declared column named `row_kind` is rejected as
reserved in this mode.

pyclink (`python/pyclink/`) is pure Python over this ABI: ctypes bindings,
no compiled extension, with collect streams imported straight into
`pyarrow.RecordBatchReader`.

libclink is self-contained: Arrow and Parquet link statically into the
artifact (the then-unreferenced dylib load commands are stripped), and the
dynamic symbol table exports only the clink_* C API - macOS uses an
exported-symbols list, Linux a version script - so ~20k engine and
third-party symbols no longer leak into the host process. Two consequences:
the artifact needs no Arrow install on the host, and load order against a
host Arrow (pyarrow) no longer matters. The last co-residence hazard was
allocator-level, not symbol-level: Arrow's default mimalloc pool corrupts
when a second Arrow (pyarrow's) runs its own mimalloc in the same process,
so `clink_engine_open` binds libclink's PRIVATE Arrow copy to the system
memory pool once, before any Arrow allocation, restoring the environment so
a host Arrow's allocator choice is untouched (an explicit
`ARROW_DEFAULT_MEMORY_POOL` is always respected).

### Packaging: pyclink wheels

A pyclink wheel bundles one platform `libclink` next to the package
(`pyclink/libclink.dylib` / `.so`); the loader (`_bundled_library`) finds it, so
`pip install pyclink` needs no separate build and no `CLINK_LIB`. Because pyclink
is ctypes with no CPython extension, the library carries no CPython ABI, and the
wheel is tagged `py3-none-<arch>` - one wheel serves every Python 3 on a
platform (`python/setup.py`, `platform_wheel.get_tag`). The build is lean:
`clink_shared` with `CLINK_BUILD_IMPLS=OFF` by default, so libclink carries the
SQL engine and the built-in file / collect / Parquet surfaces but no external-SDK
connectors, and `CLINK_HTTP_TLS=OFF`, so the HTTP subsystem serves and fetches
plain HTTP only. The macOS wheel is built that way. The Linux wheels add Kafka
and, from the release after v0.10.0, ClickHouse, each against static archives
(below), and stay off for the HTTP subsystem's TLS: the connectors' TLS is the static OpenSSL they link, not
httplib's. Whatever shared libraries remain, the repair step (delocate on macOS,
auditwheel on Linux) would vendor into the wheel; on both platforms there are
none beyond the system's. libclink is built once per platform outside the
wheel build and handed to `setup.py` via `CLINK_LIB`
(`scripts/build-libclink-wheel.sh`); the wheel then simply copies it. The CI
that produces the wheels and their platform scope is `.github/workflows/wheels.yml`.

On Linux the script also sets `CLINK_STATIC_ARROW`, which makes `clink_core`
itself link Arrow, Parquet and the compute kernels statically and links
`clink_shared` with `--as-needed`. Linking the static archives into
`clink_shared` alone is not enough there: GNU ld reads each archive once, so the
shared Arrow on `clink_core`'s interface resolved every symbol a later member
needed, libclink ended up loading `libarrow.so` beside its static copy, and the
Arrow libraries brought `libatomic.so.1`, which slim images do not ship. (macOS
never showed this: ld64 rescans archives and `-dead_strip_dylibs` drops the unused
dylibs.) With the option, a libclink built on `manylinux_2_28` needs only glibc,
libstdc++ and libgcc_s, and auditwheel vendors nothing. The option refuses to
configure alongside tests or examples, whose job modules would each carry their
own Arrow copy.

The Linux wheels add the Kafka connector and, from the release after v0.10.0,
the ClickHouse connector (v0.10.0 and earlier wheels have Kafka only).
`CLINK_WHEEL_KAFKA=1` links the static librdkafka `scripts/build-librdkafka.sh` builds from its pin;
that build also stages the OpenSSL it compiles under `<prefix>/openssl-static`.
`CLINK_WHEEL_CLICKHOUSE=1` links the pinned ClickHouse client, built by
`scripts/build-clickhouse-cpp.sh` in bundled-deps mode against that OpenSSL, so
the library holds one OpenSSL for both connectors; ClickHouse without Kafka is not
a shipped configuration. With either flag the impls are on and every other
`CLINK_WITH_*` is off by name. With the ClickHouse flag the script refuses to
build unless the configure step's `SSLSocketFactory` probe linked and found
OpenSSL inside `openssl-static`, so a native sink without TLS cannot ship. The
client's own lz4 and zstd archives are deleted after install, so its references
resolve against the one copy of each the rest of libclink links. The link map
shows which: today the lz4 and zstd built into the static librdkafka, which sits
ahead of Arrow's bundled dependencies on the link line and so also serves
Arrow's codecs. The gate below holds lz4 to that: frame and block functions
come from one archive, so from one version. The whole
Linux build is `scripts/build-manylinux-wheel.sh`, run inside
`quay.io/pypa/manylinux_2_28_<arch>`: Arrow from source with the object stores
off, librdkafka, the ClickHouse client, libclink (with a GNU ld link map beside
it), the wheel, auditwheel, then `scripts/check-wheel-self-contained.py`, and a
smoke test with the bundled library. The gate fails if anything was vendored, if
libclink needs more than glibc, libstdc++ and libgcc_s, if it exports a dynamic
symbol outside `clink_*`, if it carries more than one OpenSSL version string, or
if the link map shows `LZ4_` or `LZ4F_` definitions taken from more than one
archive or from a ClickHouse client archive. The wheels workflow then installs each Linux wheel on a stock
runner and runs live Kafka and ClickHouse round trips through it, the ClickHouse
one over TLS and again inside `almalinux:8` and `debian:bookworm-slim` with only
the distribution's CA bundle to trust. A tag publishes no wheel unless every
one of those runs passes.

### The Flight SQL endpoint

`clink flight-sql` (or `ClinkFlightSqlServer` from
`include/clink/embed/flight_sql_server.hpp`, built when the linked Arrow
ships Flight SQL) serves the embedded engine over Arrow Flight SQL, so any
Flight SQL / ADBC / JDBC client - DBeaver, pandas via
`adbc_driver_flightsql`, dbt adapters - speaks to clink over one wire
protocol. Statement QUERIES compile a bare SELECT through the same
synthesis the collect path uses (`ScriptRunOptions::bare_select_to_collect`
-> `EmbeddedEngine::submit_select_to_collect`) and stream the typed Arrow
batches back; a retracting plan's stream carries the leading `row_kind`
column. Statement UPDATES run DDL / INSERT scripts synchronously
(`EmbeddedEngine::execute_update` - submitted jobs complete before the call
returns; streaming pipelines belong in queries). `GetTables` serves the
engine catalog, with real per-table Arrow schemas when the client asks.
v1 has no authentication (bind loopback, the default, or front with a
proxy), no prepared statements and no transactions.

### What embedded mode does not change

The session catalog behaves exactly like `clink_submit_sql`'s
(`--catalog-dir` opts into persistence). Full-refresh materialized views run
their initial population, but scheduler re-arming across engine restarts
needs a catalog dir, same as a cluster. Parallelism above 1 fans plans out
identically to a cluster submit; everything runs on the one in-process
Worker's slots.

## Verification

`tests/test_embedded_engine.cpp`: a bounded file-to-file GROUP BY end to end,
bare-SELECT print output captured at the fd level, a retracting TOP-N
printing kind prefixes, cancel-while-running, pure-DDL scripts, the
collect reader (typed batches, end-of-stream, single-consumer, changelog
rejection), the script-runner's synthesis and rejection paths, and resume:
an unfinished job resuming without re-emitting, a finished one starting over,
a changed script refused, `fresh` numbering above the old checkpoints, and a
plain file sink keeping its earlier output. The kill itself is
`EmbeddedResumeKafka` in `tests/integration/test_embedded_resume_kafka.cpp`:
`clink run` against a real broker, SIGKILLed mid-stream and started again,
every window committed to the transactional Kafka sink exactly once. Its
protocol trace is recorded under `formal/traces/embedded-resume-after-kill`.
`tests/test_clink_c_abi.cpp` drives the C ABI end to end while linking only
the shared library (the registries live inside libclink, mirroring a real
embedding), importing the collect stream through Arrow C++ and asserting
values; `tests/test_clink_c_smoke.c` is a pure-C consumer (compiled as C)
that drains the stream through the raw callbacks. The full SQL suite
exercises the shared script runner through `clink_submit_sql`'s CLI tests.
