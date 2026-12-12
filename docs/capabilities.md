# Capability catalogue

The complete shipped feature surface, one area per section, each row linking
to the page that documents it in depth. This page is the authoritative
capability inventory: a capability appears here only when it is backed by
code and tests in the repository, and a config-gated or partial feature
carries its caveat in the row.

## Execution model

| Capability | Notes | Reference |
| --- | --- | --- |
| Typed operator DAGs | Map, filter, reduce, keyed process, branching (`fork`), union with barrier alignment | [Operator model](internals/operator-model.md) |
| Fluent API | `Pipeline` / `DataStream<T>` / `KeyedDataStream<T>` builder chain | [Operator model](internals/operator-model.md) |
| Operator parallelism | Per-subtask keyed-state isolation, hash-partitioned shuffle | [Jobs and scheduling](internals/jobs-and-scheduling.md) |
| Memory budgets | Opt-in shared accounting for local queues, covered SQL aggregate/window/join/OVER/ranking state, scalar-subquery and model-inference input buffers, memory/file backends and checkpoint buffers. Blocking exchanges and covered synchronous SQL partitions spill on pressure when configured. Global top-N and null wildcard entries can also spill; TTL indexes stay in RAM. Entry-level GROUP BY, window/session, OVER, ranking, join and scalar-buffer storage supports oversized active keys or inputs; built-in GROUP BY, fixed-window and session value collections split into individual cells. Batched model inference flushes early under pressure. Individual rows, value cells, materialised results and opaque aggregate accumulators must still fit. Partial allocation coverage, not an RSS cap; cluster limits are per local execution | [Memory budgets](internals/memory-management.md) |
| Backpressure | Bounded channels end to end, in-band flow control | [Task lifecycle](internals/task-lifecycle.md) |
| Columnar execution | Operators opt in via `process_columnar()`; Arrow sidecar batches flow through shuffles without row materialisation | [Columnar execution](internals/columnar-execution.md) |
| Async state execution | Off-thread state reads with deadline-based resume and read coalescing for deferring backends | [Async state execution](internals/async-state-execution.md) |

## Time, windows, CEP

| Capability | Notes | Reference |
| --- | --- | --- |
| Event time and watermarks | Assigner strategies: monotonic, bounded out-of-orderness | [Time and windowing](internals/time-and-windowing.md) |
| Windows | Tumbling, sliding, session and evicting tumbling windows; custom triggers (tumbling/sliding), `CountEvictor`/`TimeEvictor` on the evicting operator, `allowed_lateness`, late output tags. Evictors are not available on the aggregate window operators | [Time and windowing](internals/time-and-windowing.md) |
| Interval join | Keyed stream-stream join, all 8 join types, watermark-driven eviction, late-arrival policy | [Time and windowing](internals/time-and-windowing.md) |
| Complex event processing | NFA-based `Pattern` DSL: linear patterns, greedy quantifiers, strict/relaxed contiguity; reachable from SQL `MATCH_RECOGNIZE` | [Time and windowing](internals/time-and-windowing.md) |

## SQL

Built behind `CLINK_BUILD_SQL` (on by default, matching what CI, the release
binaries, the runtime image and the Python wheel all build). One SQL file runs
embedded or submits to a cluster, unchanged.

| Capability | Notes | Reference |
| --- | --- | --- |
| DDL and catalog | `CREATE TABLE ... WITH (connector=...)`, session or directory-persisted catalog, `SHOW`/`DROP`, `EXPLAIN` with row estimates, `ANALYZE TABLE` statistics | [SQL frontend](internals/sql-frontend.md) |
| Queries | Projection and filtering with three-valued null semantics, expressions, aggregates, `GROUP BY` (including windowed), `HAVING`, `ORDER BY` / `LIMIT`, subqueries, `DISTINCT`, top-N | [SQL frontend](internals/sql-frontend.md) |
| Parallel query semantics | Job parallelism preserves global SQL results by key-routing partitioned state and retaining a singleton stage for operators that need the whole relation. Unordered delivery, incomplete ordering ties, processing time, nondeterministic functions and floating-point low bits remain qualified | [SQL frontend](internals/sql-frontend.md) |
| Joins | Stream-stream interval joins, multi-way INNER joins with cost-based reordering (applied only when estimated cheaper), lookup joins | [SQL frontend](internals/sql-frontend.md) |
| Types | `BIGINT`/`DOUBLE`/`VARCHAR`/`BOOLEAN`/timestamps, `DECIMAL` (exact, 128-bit), `ARRAY`/`MAP`/`ROW`, `MULTISET` | [SQL frontend](internals/sql-frontend.md) |
| Pattern matching | `MATCH_RECOGNIZE` v1 on the CEP engine, in event-time order when `ORDER BY` is the event-time column | [SQL frontend](internals/sql-frontend.md) |
| Extensibility | Scalar UDFs (`LANGUAGE SQL` and native), UDAFs, the Table API producing the same `JobGraphSpec` | [SQL frontend](internals/sql-frontend.md) |
| SQL-native ML | `CREATE MODEL` / `ML_PREDICT` (HTTP, ONNX opt-in, native closures), `VECTOR_SEARCH`, full-refresh materialized tables | [SQL frontend](internals/sql-frontend.md) |

## State

| Capability | Notes | Reference |
| --- | --- | --- |
| Keyed and broadcast state | `keyed_state<K,V>` / `broadcast_state<V>` on the operator `RuntimeContext` | [State and backends](internals/state-and-backends.md) |
| Backends | In-memory, file-backed, changelog (WAL + materialisation), RocksDB (always built), ForSt (opt-in) including object-store-resident variants | [State and backends](internals/state-and-backends.md) |
| Open snapshot format | Snapshots are documented Arrow IPC; checkpoints open directly in pyarrow, DuckDB, Polars; Parquet and Iceberg export | [State snapshot format](internals/state-snapshot-format.md) |
| Checkpoint datasets | One completed checkpoint of a whole job exported under the engine's own selection and participant rules, verified, and published atomically with its provenance and whether it is complete; exact bytes in Parquet, queried offline with `state-query`, and compared with `state-diff`, which tells relocation from change, refuses to compare across a schema change unless asked to compare raw bytes, and never reports a partial or limited result as no differences. Reads the file backend, changelog over files and local RocksDB checkpoints; operators named and operator state matched by subtask from the identities each completion marker records; a digest that proves a dataset unchanged. State in an object store or a remote tier is reported unsupported | [State snapshot format](internals/state-snapshot-format.md#checkpoint-datasets) |
| Queryable state | Live keyed state served over HTTP: JSON point lookups, whole-slot scans, Arrow IPC streams; one job can `SELECT` from another job's live state | [State and backends](internals/state-and-backends.md) |
| Savepoints and state processor | Offline savepoint read and transform API | [Fault tolerance and rescale](internals/fault-tolerance-and-rescale.md) |
| Schema evolution | Migrate-at-restore with a migration registry and a pre-deploy compatibility gate | [Fault tolerance and rescale](internals/fault-tolerance-and-rescale.md) |

## Delivery guarantees

| Capability | Notes | Reference |
| --- | --- | --- |
| Checkpointing | Chandy-Lamport barrier alignment at every multi-input operator, in every alignment mode (unaligned and adaptive are accepted and align at each fan-in, so every checkpoint is a consistent cut); async snapshot workers; fsync-gated acks | [Checkpointing](internals/checkpointing.md) |
| Exactly-once sinks | Generic committer (prepare at barrier, commit on global durability, recover-and-re-commit): file, Kafka, Parquet, raw S3 multipart, Postgres `PREPARE TRANSACTION` | [Sink committer framework](internals/sink-committer-framework.md) |
| Effectively-once upserts | Changelog upsert and delete by `PRIMARY KEY`: Postgres, MySQL, Cassandra, Redis | [Sink committer framework](internals/sink-committer-framework.md) |
| Sink checkpoint ownership | A sink whose guarantee rests on its barrier hook (an at-least-once sink that writes out at the barrier, every two-phase-commit sink) declares it and must be the only sink on its chain: `Dag::add_sink` refuses another sink beside it in either order, SQL and job graphs give every sink a subtask of its own, and a CI gate keeps every shipped sink class classified | [Checkpointing](internals/checkpointing.md#guarantees-and-caveats) |
| Source replay | Source-offset recovery generalised across connectors. A Kafka source records the log its offsets belong to (topic, cluster id, topic id) and refuses them on another topic, another cluster, or the topic deleted and created again | [Checkpointing](internals/checkpointing.md), [Kafka](connectors/kafka.md#delivery-semantics) |
| Guarantees per sink | A job that asks for a guarantee its pipeline cannot give is refused at submission. Each sink is held to the guarantee its table declares, through its own sources, so one statement set can write one table exactly once and another at least once; a Kafka table read by several of a set's statements can give them one reader (`shared_reader`), so they are cut at the same checkpoint barriers | [SQL](sql.md#several-statements-as-one-job) |
| Change data capture | PostgreSQL logical replication of tables, partitioned or not, keyed by their primary keys, several sharing one slot and one source: the existing rows, then every committed change. Replay from a checkpoint is exact, a checkpoint inside a transaction included; the slot is confirmed only by completed checkpoints; a missing slot, lost WAL or a slot confirmed past the job's position is refused rather than skipped. In SQL, a changelog for upsert sinks or one row per change, versioned for stores that keep the latest row per key; with `keep_rows`, the latest row of every key kept in state, so updates carry their old rows, unchanged large values are filled in, a TRUNCATE becomes deletes, and a column added to the table is backfilled when a restore declares it | [PostgreSQL](connectors/postgres.md#capturing-a-table-cdc) |
| Schema Registry formats | Confluent Schema Registry wire format on Kafka: registry-framed Avro, Protobuf and JSON Schema values decoded to and encoded from JSON rows, schemas auto-registered from the declared columns, poison-message policy | [Schema Registry formats](connectors/schema-registry.md) |
| Machine-checked protocol | The exactly-once protocol (barrier completion, 2PC sinks, confirmation markers, in-doubt resolution, recovery) is a TLA+ specification model-checked in CI over bounded configurations, with liveness; every campaign-found defect is a mutant TLC must refute. The engine records a protocol trace on request, and every trace the CI tests leave, plus a committed set, is model-checked as a behaviour of the specification. Proves the model, and that the recorded runs are behaviours of it, not the code in general | [Exactly-once specification](internals/exactly-once-specification.md) |

## Scale and operations

| Capability | Notes | Reference |
| --- | --- | --- |
| Cluster runtime | Coordinator/Worker control plane over a length-prefixed TCP protocol; jobs deploy as compiled plugins or SQL | [Distributed runtime](internals/distributed-runtime.md) |
| Failover | Lost-worker detection, drain, redeploy from the latest completed checkpoint (fail-fast by default, config-gated restarts) | [Fault tolerance and rescale](internals/fault-tolerance-and-rescale.md) |
| Rescale | Change one operator's parallelism on a running job (`clink rescale-op`, HTTP, or the autoscaler). An operator whose edges are all keyed or parallelism-mismatched cuts over hot at one checkpoint barrier: sources do not rewind, unaffected operators keep running, key-group state repartitions onto the new subtasks. Anything ineligible, and any failed cutover, falls back to drain, replan and redeploy from the last completed checkpoint. Integer factors, declared bounds required; a SQL job declares them on its insert-only keyed stages with `--max-parallelism`. Under HA a rescale replans, and a Coordinator failover after it recovers the job at the layout its newest checkpoint has. Whole-job rescale by role is refused for multi-operator jobs | [Fault tolerance and rescale](internals/fault-tolerance-and-rescale.md) |
| High availability | Multi-coordinator leader election via etcd (opt-in); filesystem-backed job persistence; fencing epoch on every control frame so a superseded coordinator cannot deploy, cancel or commit | [Distributed runtime](internals/distributed-runtime.md) |
| Configuration checking | `clink lint` reports settings that would be accepted and then ignored, or that contradict each other, without contacting a cluster; exits non-zero on anything a submission would refuse, and shares its parsing with `clink run` so the two cannot disagree | [Distributed runtime](internals/distributed-runtime.md) |
| Security | TLS and mTLS on the cluster transport; workers verify the coordinator's certificate chain and that it names the host they connect to | [Network stack](internals/network-stack.md) |
| Kubernetes | Helm chart and a `ClinkCluster`/`ClinkJob` operator, each running HA Coordinators behind one Service with token auth and control-plane TLS from Secrets and connector secrets as environment; the operator runs SQL and compiled jobs with savepoint-on-upgrade and scale-to-zero | [Distributed runtime](internals/distributed-runtime.md) |
| HTTP API and console | JSON API, Prometheus metrics, SSE events, embedded dashboard; the full [operations console](https://github.com/orhaugh/clink-fe) is a separate project | [Distributed runtime](internals/distributed-runtime.md) |
| Efficiency | Measured 1.9x to 5.3x less CPU per event than a JVM stream processor (median 2.45x, all 17 nexmark queries, five-node cluster, correctness-gated, raw per-run data published); a separate page prices it in instances, dollars and modelled CO2e | [Benchmarks](benchmarks.md) / [Cost and environmental footprint](efficiency.md) |
| Allocator choice | jemalloc as the process allocator: on by default in the runtime image, opt-in for source builds (`CLINK_WITH_JEMALLOC=ON`, Linux). Steady state: +5% throughput on a windowed query, neutral elsewhere, no memory change. Under repeated recovery (measured across 27 whole-job restarts): a glibc worker retained 3.3 GB with the job gone; jemalloc with prompt purging plus Arrow's pool routed to it (`ARROW_DEFAULT_MEMORY_POOL=system`) cut per-restart growth from ~14 MiB to under 1 MiB and returned the memory. Allocator retention, not a leak - measured, not inferred. The allocator in use is reported by `clink_node --version` and at node startup | [Steady-state A/B](https://github.com/orhaugh/clink/blob/main/benchmarks/nexmark_compare/cloud/README.md) |

## Observability and debugging

| Capability | Notes | Reference |
| --- | --- | --- |
| Metrics | Counter and gauge registry, Prometheus exposition, per-process system gauges | [Distributed runtime](internals/distributed-runtime.md) |
| OTLP export | Metrics plus lifecycle spans (submit, checkpoint, HA recovery, rescale) to any OpenTelemetry collector over OTLP/HTTP JSON; off unless `--otlp-endpoint` is given | [Distributed runtime](internals/distributed-runtime.md) |
| Structured logging | `clink::log` facade with an in-memory ring served over HTTP and zstd-rotated files | [Distributed runtime](internals/distributed-runtime.md) |
| Data lineage | Per-job source/sink dataset graph with column-level lineage for SQL; built-in OpenLineage exporter | [Data lineage](internals/data-lineage.md) |
| Deterministic replay | Flight recorder captures per-epoch operator input; `clink replay` re-executes byte-identically offline and can freeze an incident into a regression test | [Replay determinism](internals/replay-determinism.md) |
| Incident verification | `clink incident-collect` gathers one job's checkpoint markers, snapshots, captured epochs, protocol traces and redacted job manifest into a hashed bundle, choosing the checkpoint by the takeover's restore rule and refusing when the evidence changes mid-copy; `clink incident-verify` checks it offline (integrity, restore point, state, traces, replay against itself, production and an independent expectation) with passed, failed, unavailable or unsupported per check; `clink incident-regress` freezes an epoch as a regression test. Local checkpoint directories only | [Incident verification](internals/incident-verification.md) |
| Destination reconciliation | With the flight recorder armed, each sink records its input per checkpoint interval and, before the barrier is acknowledged, what the interval came to; the ClickHouse native sink adds the destination's identity and the INSERTs it acknowledged. `clink incident-reconcile` reads the ClickHouse table, read-only and bounded, and says whether it holds exactly the rows one completed checkpoint owed it, typed value for value: missing, changed, unexpected and duplicated rows each fail, and an unstable or partial read is a partial result. With `--reference`, it audits the job's output and the destination against a reference the operator computes outside the job from the scope `clink incident-scope` exports (`python/clink-reference` reads the exact Kafka range), telling a wrong transformation from a delivery fault; `--coverage=complete-table` reads a dedicated table whole. A job of one keyed tumbling window (`COUNT`, `SUM`) is audited over its whole lineage from a start with no state, or one increment at a time from the reference's own state at an earlier checkpoint, through Worker recovery: its final windows against a reference computed from every record, its recorded watermark against the bound the source's records allow, and windows the evidence cannot decide left out by name rather than guessed. Kafka source into the native sink, record-wise SQL or that window, a plain `MergeTree` | [Incident verification](internals/incident-verification.md#destination-reconciliation), [windowed results](internals/incident-verification.md#auditing-windowed-results), [record 015](design/015-destination-reconciliation.md) |
| Repeated audits | `clink-audit` (`python/clink-audit`) runs the record-wise audit against a running Kafka to ClickHouse job, once per scheduler run or in a polling loop: every completed checkpoint in order, or the newest with each one passed over recorded, collected before the Workers purge its state, each step bounded, resumed after a crash under one stable identity per scope. Its status gives the coverage verified, every gap and discrepancy until acknowledged, the backlog and the cost. A windowed job is audited one increment at a time from the reference's own carried state (`incident-scope --since`), so its cost stays flat as history grows and a Worker's retention does not end it; a restore resumes the chain at the restore point, and a runner that fell behind says the chain is broken. Repeated bounded auditing of the selected scopes on the keys they name, not a continuous proof | [Repeated audits](internals/incident-verification.md#repeated-audits-of-a-running-job), [record 016](design/016-repeated-audits.md) |
| Upgrade validation | `clink-audit upgrade record` keeps a baseline build's savepoint of the supported compiled job (a keyed event-time tumbling window and event-time timers over a controlled local source), its input, its committed output and an independent reference as a hashed evidence set; `clink-audit upgrade check` restores the baseline and a candidate from their own copies through `clink run --restore-from-dir`, and reports evidence integrity, build identity and capabilities, the candidate's schema check, the restored state, recovery, output and final state against the baseline, and agreement with the reference separately, passing only when every required check passed, under proven loopback-only isolation and explicit time, memory and output bounds. Qualified with the prior release v0.15.0 as the baseline. For a SQL job of the user's within a published subset (record-wise projections and filters, or one keyed event-time tumbling window with `COUNT(*)` and exact `SUM`, from Kafka into the ClickHouse native sink on a plain MergeTree table, on the file state backend at unchanged parallelism), `clink-audit upgrade import` binds a savepoint that already exists to its SQL, its destination's definition and a retained log of its topic, and `check --sql` restores both builds through `clink_submit_sql --restore-from-dir`, each reading a loopback replica of the log that is held at the savepoint until the restore is proven and writing to a disposable ClickHouse server, against a reference program the caller supplies. Qualified with the prior release v0.16.3 as the baseline. Each result is evidence for that job, savepoint, input range and configuration, not a claim that every job upgrades | [Upgrade validation](internals/upgrade-validation.md) |
| Agent-facing diagnostics (MCP) | `clink-mcp`, a Python MCP server over the diagnostic surface: checkpoint and savepoint inspection, capture and replay, lineage, queryable state, lint and `EXPLAIN`, as tools for any MCP client. Read-only; `replay` writes only to caller-named paths. Not on PyPI yet | [Diagnosing a pipeline with an agent](guides/diagnosing-a-pipeline-with-an-agent.md) |

## Embedding and APIs

| Capability | Notes | Reference |
| --- | --- | --- |
| Embedded engine | `clink run pipeline.sql`: one process, no daemons; first result in ~155 ms (gated by a Release-build test); with `--checkpoint-dir`, a rerun after a crash resumes from the last checkpoint | [Embedded execution](internals/embedded.md) |
| C ABI | `libclink` embeds the engine behind a pure-C ABI with Arrow C stream results | [Embedded execution](internals/embedded.md) |
| Python | `pyclink` returns results as pyarrow tables | [Embedded execution](internals/embedded.md) |
| Arrow wire format | Every operator-to-operator data frame is an Arrow IPC stream; columnar schemas for built-in types, binary fallback for user types | [Network stack](internals/network-stack.md) |
| Testing framework | Public `clink::test` harnesses: state inspection, snapshot/restore, failure injection, `TestCluster` | [Testing framework](internals/testing-framework.md) |
| Declared types | One `CLINK_FIELDS` declaration per C++ type derives the byte codec (frozen layout, fixture-pinned), the Arrow schema and columnar batcher, registration defaults (channel name = type name), and a shape fingerprint that refuses a restore whose field list changed with no declared version bump | [Declared types](internals/derived-types.md) |
| API compatibility | Every installed header, C symbol and SQL statement carries a 1.x tier: Stable (source-compatible for the line, held by a tracked header manifest, an append-only C symbol manifest, compile-only conformance units and a frozen SQL corpus), Evolving (changes with notice), or Internal | [Compatibility](compatibility.md), [design record 011](design/011-public-api-tiers.md) |
| Extension compatibility | A compiled job/plugin binary loads on any engine build whose declared extension surface matches: the gate hashes a tracked header manifest plus the build options that surface uses, the pinned Arrow version and a toolchain identity (stdlib, sanitizers), so host-side changes do not invalidate deployed plugins. A refusal names the differing headers; an incompatible submit is refused before any plugin bytes ship; out-of-tree modules build with the packaged `clink_add_job_module()` | [Design record 010](design/010-stable-extension-model.md) |

## Connectors

Twenty-plus sources and sinks, each documented with dependencies, factory
names, options, and SQL usage in the [connector catalogue](connectors/README.md):
Kafka, Postgres (snapshot, CDC, sink), MySQL, ClickHouse, Cassandra, MongoDB (change streams, changes only; insert and replace-by-key sinks; in SQL as `connector='mongodb'`, with strict BSON-to-SQL types),
Redis, Neo4j (sink: a Cypher statement per batch, at least once; read-only lookup joins, current-state), Relate (sink: a Cypher statement per batch into a graph store embedded in the engine's process, at least once), S3 and S3 Parquet, GCS Parquet, Azure Parquet, WebHDFS Parquet,
Iceberg, Delta Lake (sink), Avro, HTTP, MQTT, NATS, Pulsar, RabbitMQ, file
and built-ins; on
Kafka, registry-framed Avro, Protobuf and JSON Schema values against a
Confluent-compatible Schema Registry.
