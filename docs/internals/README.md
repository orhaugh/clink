# Internals

How the clink engine works inside: the mechanisms behind the operator model, the
distributed runtime, time and state, checkpointing and recovery, and the columnar,
async, and SQL execution paths. These pages are for engineers reading or modifying
the engine; each one names the source files it describes so you can follow into the
code.

For source and sink connectors (Kafka, S3, Postgres, and the rest), see the
[connector reference](../connectors/README.md). For runnable API examples, see
[consumer-examples](../consumer-examples/README.md).

Start with [Architecture and component stack](architecture.md) for the big picture,
then follow the links into each subsystem.

## Engine core and runtime

| Page | What it covers |
| --- | --- |
| [Architecture and component stack](architecture.md) | How clink layers the engine core, the connector and backend impls, the cluster control plane, the SQL frontend, and the client/daemon binaries, and how a job flows from submission to running operators. |
| [The operator model and DAG](operator-model.md) | The typed operator DAG, the in-band stream element model, and how RuntimeContext hands an operator its state, timers and identity. |
| [Task lifecycle and the local runtime](task-lifecycle.md) | How LocalExecutor runs each operator as a task on its own jthread, driving the open/process/snapshot/close lifecycle while bounded channels carry data and apply backpressure. |
| [Memory budgets](memory-management.md) | Shared tracked-memory budgets, covered state/queue/checkpoint owners, blocking-exchange and SQL aggregate/window/join/OVER/ranking spilling, entry-level aggregate/window/session/OVER/ranking/join state, per-value built-in GROUP BY, fixed-window and session collection state, global top-N and wildcard-entry spilling, retained indexes, failure behaviour and allocation coverage limits. |
| [Jobs, parallelism and scheduling](jobs-and-scheduling.md) | How a logical JobGraphSpec is planned into key-group-routed parallel subtasks and placed onto Worker slots by the Coordinator. |

## Distribution and data movement

| Page | What it covers |
| --- | --- |
| [Distributed runtime and the cluster control plane](distributed-runtime.md) | How the Coordinator and Workers coordinate over a binary length-prefixed TCP protocol to deploy, run, checkpoint and recover jobs, and how jobs are shipped as dlopen'd plugin libraries. |
| [Network stack and data exchange](network-stack.md) | How records, watermarks and checkpoint barriers move between operators in one process and across Workers, over bounded channels and a length-prefixed Arrow-IPC TCP wire. |

## Time and state

| Page | What it covers |
| --- | --- |
| [Time, watermarks, windows and CEP](time-and-windowing.md) | How clink tracks event-time progress with watermarks, fires keyed tumbling/sliding/session/evicting windows via pluggable triggers and allowed-lateness, and matches patterns with the NFA-based CEP operator. |
| [Keyed state and state backends](state-and-backends.md) | How operators store per-key and per-operator state over Codec<T>, the pluggable backends (in-memory, sharded, file, changelog, RocksDB, remote-read), the Arrow IPC snapshot format vs RocksDB native SST checkpoints, queryable state, and the two-tier disaggregated RemoteReadBackend. |
| [The state snapshot format (stable contract)](state-snapshot-format.md) | The Arrow IPC state-snapshot encoding as a stable public contract: the three-column schema, key encoding, format-version and state-version metadata, the changelog variant, derived Parquet/Iceberg/query projections, and the evolution policy. |
| [Declared types: fields, derived codec, fingerprints](derived-types.md) | One CLINK_FIELDS declaration per user type: the field-descriptor trait, the derived byte codec and its frozen layout, registration defaults, and the shape fingerprint that gates restores against undeclared field-list changes. |
| [Protocol and format compatibility](protocol-compatibility.md) | The inventory of every independently versioned contract - cluster protocol, data plane, checkpoint sidecar, snapshots, job-plan JSON, connector committables, plugin ABI, embedded C ABI, capture files, capabilities manifest - each with its version, its compatible-change rule, where it is enforced, and the frozen-bytes fixtures that pin it. |
| [Runbook](runbook.md) | What to do when each of the shipped Prometheus alerts fires: what it means, what to look at first, and the likely causes in order - grounded in the failure modes this engine has actually produced. Includes the ones that look like defects and are the machine. |
| [The testing framework (clink::test)](testing-framework.md) | The public API for unit-testing user functions, operators and pipelines: one-input/keyed/two-input harnesses over production hooks, deterministic manual time, state inspection, side outputs, snapshot/restore, failure injection, test sources/sinks (incl. transactional), LocalTestEnvironment, TestCluster, assertions and property-testing support. |
| [The replay determinism contract](replay-determinism.md) | What `clink replay` guarantees (byte-identical replay-replay via `--verify`; live-replay equivalence for untruncated v2 captures), the clock-ownership model behind it, the documented approximations, and what is rejected loudly. |
| [Incident verification](incident-verification.md) | How `clink incident-collect`, `incident-verify` and `incident-regress` gather a job's checkpoints, captures and traces into a hashed bundle, check it offline with passed, failed, unavailable or unsupported per check, replay its epochs against themselves, production and an expectation, and freeze one as a regression test; and how `incident-reconcile` reads a ClickHouse destination, read-only, to say whether it holds exactly what one completed checkpoint owed it. |
| [Upgrade validation](upgrade-validation.md) | How `clink-audit upgrade` records a baseline build's savepoint of the supported compiled job as hashed evidence, or imports an existing savepoint of a SQL job with its SQL, its destination's definition and a retained log of its topic, then restores the baseline and a candidate from their own copies through the engine's restore path and reports evidence integrity, build identity, schema, restore, recovery, behaviour against the baseline and agreement with an independent reference separately, under proven loopback-only isolation and explicit limits. |

## Reliability

| Page | What it covers |
| --- | --- |
| [Checkpointing and barriers](checkpointing.md) | How clink takes a globally consistent snapshot by flowing in-band barriers through the dataflow, snapshotting state on barrier receipt off-thread, and committing two-phase-commit sinks once every subtask has acked. |
| [The exactly-once specification](exactly-once-specification.md) | The protocol those pages describe, as a TLA+ model that TLC checks in CI: what it states, the invariants it proves over bounded configurations, the fault windows it enumerates, the mutants it is shown to refute, the defects it found, and what it leaves out. |
| [The sink committer framework](sink-committer-framework.md) | How CommittingSink gives a connector exactly-once (or honest effectively-once) delivery without hand-rolling 2PC: the verbs a connector supplies, per-checkpoint committable persistence + recover-at-open, the three delivery shapes (staged artifact / external XA / idempotent upsert), and precise guarantee labelling. |
| [Fault tolerance, rescale and schema evolution](fault-tolerance-and-rescale.md) | How clink recovers a job after a lost Worker, rescales operator parallelism via key groups, and migrates keyed state across schema changes, all anchored on completed checkpoints. |

## Execution paths

| Page | What it covers |
| --- | --- |
| [Arrow-native columnar execution](columnar-execution.md) | How clink carries data as Arrow RecordBatch sidecars on Batch<T>, the ArrowBatcher<T> wire seam, the opt-in process_columnar() operator fast path, and the precise conditions under which columnar processing actually fires. |
| [Async execution and disaggregated state](async-state-execution.md) | A coroutine substrate that lets keyed operators issue non-blocking state reads and enrichment lookups, backed by a remote state tier with a bounded in-memory hot cache. |

## SQL

| Page | What it covers |
| --- | --- |
| [SQL frontend internals](sql-frontend.md) | How a SQL statement becomes an operator DAG: preparse shim, libpg_query parse, AST, binder, the optimiser (predicate/projection pushdown plus statistics-driven cost-based join reordering, observable through annotated EXPLAIN), and physical planner producing a JobGraphSpec. |
| [Embedded execution](embedded.md) | How `clink run <file>.sql` runs the whole engine in one process with no daemons: the EmbeddedEngine's in-process coordinator + worker pair, the shared SQL script runner, bare-SELECT-to-print, Ctrl-C drain semantics, the collect surface (changelog-aware), the self-contained libclink C ABI, and the Arrow Flight SQL endpoint. |

## Observability

| Page | What it covers |
| --- | --- |
| [Data lineage](data-lineage.md) | How clink derives the external datasets a job reads and writes, exposes them over HTTP and the event bus, and ships them to an external lineage system via a pluggable listener with a built-in OpenLineage exporter. |
