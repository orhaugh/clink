# Upgrade validation

> How `clink-audit upgrade` answers one question before an upgrade: can this candidate build read the state a baseline build retained, restore the job from it, and reproduce the checked results? It answers it for one compiled job the workflow defines, and for SQL jobs of yours with savepoints you already have. `record` keeps the evidence with the baseline, or `import` makes it from a savepoint that exists; `check` restores both builds from their own copies of it and reports each part of the answer separately. The runnable examples are [`examples/upgrade-check/`](https://github.com/orhaugh/clink/tree/main/examples/upgrade-check) and [`examples/sql-upgrade-check/`](https://github.com/orhaugh/clink/tree/main/examples/sql-upgrade-check).

An upgrade asks several questions that are easy to run together. A candidate that can decode an old snapshot may still refuse to restore it. One that restores it may lose a timer, or put an operator's state under an identity nothing reads. One that runs to the end may produce different rows. And two builds that produce the same rows may both be wrong. The workflow answers each question in its own check, against evidence that neither build can rewrite, and passes only when every required check completes and passes.

```mermaid
flowchart LR
    B["baseline build<br/>clink, clink_node, job module"] -->|"record"| E["evidence set<br/>savepoint dataset, input,<br/>committed output, reference"]
    E -->|"digest kept elsewhere"| C["check"]
    C -->|"scratch copy"| RB["baseline restored<br/>savepoint, continuation"]
    C -->|"scratch copy"| RC["candidate restored<br/>savepoint, continuation"]
    RB --> R["report<br/>JSON and text, exit 0/1/3/2"]
    RC --> R
```

Two kinds of job are supported. The next three sections describe the compiled job, and [SQL jobs and existing savepoints](#sql-jobs-and-existing-savepoints) the other; how rows and state are compared, the isolation, the limits, the verdicts and the exit statuses are common to both.

## The supported contract

One job, one configuration. The job is [`examples/upgrade-check/upgrade_job.cpp`](https://github.com/orhaugh/clink/blob/main/examples/upgrade-check/upgrade_job.cpp), compiled against each build:

- A controlled source reads numbered segment files from a local directory. Each line is an event (`E,<time>,<account>,<amount>`), a watermark (`W,<time>`) or `END`, so the watermarks are part of the input and every run sees the same ones. Its position (segment, line, last watermark) is its operator state, and a restored source emits its last watermark again first.
- `uc-windows`: the engine's keyed event-time tumbling window, 10 s, accumulating a count and a sum in keyed state (slot `windows`, state version 1).
- `uc-idle`: keyed state `last_seen` and `idle_count`, and an event-time timer per account at `last_seen` plus 30 s, keyed in the keyed state's own encoding.
- Two sinks write lines to local files. Nothing in the job talks to a network service.

The keyed operators run at parallelism 2 on one Coordinator and one Worker from each build. The test definition, [`examples/upgrade-check/test.json`](https://github.com/orhaugh/clink/blob/main/examples/upgrade-check/test.json) (`clink-upgrade-test` version 1), fixes the semantics, the input (a seeded, deterministic workload), the operators' uids and the capabilities a build must report. A definition of another kind or version is unsupported, not guessed at.

A build is three files named explicitly: `clink`, `clink_node` and the job module compiled against that build. A fourth, the tools `clink`, exports, verifies and lists checkpoint datasets; it is named explicitly too and identified in the report. Nothing an evidence set names is ever run.

## Recording evidence

```bash
clink-audit upgrade record --test=examples/upgrade-check/test.json --out=<fresh dir> \
    --tools-clink=build/clink \
    --baseline-clink=<clink> --baseline-node=<clink_node> --baseline-job=<upgrade_check_job.so>
```

The baseline runs the job over the input up to the definition's cut, while windows are open and timers are pending. Once its keyed operators report the cut's last watermark, the gate takes a savepoint (`clink savepoint`) and exports it with the tools build as a [checkpoint dataset](state-snapshot-format.md#checkpoint-datasets) while the job still runs, then cancels the job. The evidence set (`clink-upgrade-evidence` version 1) holds:

| Path | Contents |
| --- | --- |
| `evidence.json` | the test definition's SHA-256, the baseline's identity, the savepoint (job, checkpoint, dataset digest, last watermark, every operator's uid, id and subtasks), the record-time checks, and every other file's SHA-256 and size |
| `test.json` | the test definition, byte for byte |
| `input/` | every segment of the input, the continuation included |
| `checkpoint/` | the savepoint as a checkpoint dataset |
| `output/` | what the baseline's sinks wrote before the savepoint |
| `reference.json` | the independent reference's expected rows and states |

`record` prints the set's digest, the SHA-256 of `evidence.json`. Keep it somewhere the set is not: `check` needs it, and through it every file is bound. Before it publishes, `record` compares the baseline's committed output and the savepoint's decoded state with the reference's expectation at the cut; it publishes either way and exits 1 when they differ, so a baseline that is already wrong is visible before anything is compared with it.

## Checking a candidate

```bash
clink-audit upgrade check --test=examples/upgrade-check/test.json \
    --evidence=<evidence> --evidence-digest=<digest> --out=<fresh dir> --tools-clink=build/clink \
    --baseline-clink=... --baseline-node=... --baseline-job=... \
    --candidate-clink=... --candidate-node=... --candidate-job=...
```

The evidence is verified before anything runs. Each build then gets a scratch copy of the savepoint and runs through the engine's own restore path: `clink run --restore-from-dir=<copy>/_jobs/<job> --restore-from-checkpoint-id=<n>` on its own cluster. Before the restored job reads anything new, the gate takes a savepoint of it and decodes it. The restored job's input directory starts without the recorded segments, so a job started fresh rather than restored holds nothing at that savepoint and cannot pass. Then the continuation is published, the job runs to `END`, and its final checkpoint is exported.

| Check | Required | Passes when |
| --- | --- | --- |
| `evidence.integrity` | yes | `evidence.json` has the recorded digest, every file it lists hashes as recorded, it lists every file present, no link is followed, the dataset has the digest the index records, and the evidence was recorded for the test definition given |
| `isolation` | yes | loopback-only isolation was proven before any build ran (below) |
| `builds.identity` | yes | every file of both builds is hashed, and the baseline is the build that recorded the evidence |
| `builds.capabilities` | yes | both builds report what the definition requires; a capability not reported is `unsupported` |
| `evidence.readable` | yes | the tools build verifies the dataset against its digest and every row decodes in the job's documented encodings |
| `schema.candidate` | yes | the candidate's own `clink check-savepoint --expected=<its job>` accepts every snapshot |
| `restore.baseline`, `restore.candidate` | yes | the build accepted the restore, the restored job deployed without failing, and its restored savepoint holds the evidence's state logically, every operator that holds state present under the same id and uid |
| `recovery.baseline`, `recovery.candidate` | yes | the continuation ran to `END` with a checkpoint after the restored savepoint |
| `behaviour.output` | yes | the candidate's continuation rows equal the baseline's |
| `behaviour.state` | yes | the candidate's final logical state equals the baseline's |
| `reference.candidate` | yes | the baseline's committed rows plus the candidate's equal the reference's, and its final state equals the reference's |
| `evidence.unchanged` | yes | every file of the evidence hashes after the runs as it did before |
| `reference.baseline` | no | the same for the baseline |
| `state.raw` | no | `clink state-diff` finds the candidate's restored savepoint byte for byte equal to the evidence's |
| `replay.determinism` | no | unsupported: the job is compiled and the evidence carries no captures |

A check is passed, failed, unavailable (it could not run or could not decide: a timeout, a limit, a step it depends on) or unsupported. The result is `failed` (exit 1) when any check that is not informational failed, whatever else could not run; `passed` (exit 0) only when every required check passed; otherwise `not established` (exit 3). Bad usage, such as an existing `--out`, exits 2. When `behaviour.*` fails, its reason says which side the reference agrees with.

## How it compares

Rows are parsed into typed tuples and compared as multisets, so a repeated row and a missing one both count and no two encodings of one value can differ. Neither the job nor the engine documents an order across keys or across windows that fire at the same watermark, so order is not compared.

State is compared logically. The tools build lists a dataset (`clink state-cat --dataset --json`) and the gate decodes each row with the job's documented encodings: the source's position, each open window's count and sum, `last_seen`, `idle_count` and the pending timers. An operator-state row counts only from a subtask that runs its operator; copies held by other subtasks (a release before 04963a61 handed every restored subtask every participant's operator state, and they wrote it on) are counted and reported, never compared as state. A row in no documented encoding is listed, never dropped. Raw bytes are compared separately by `clink state-diff`, labelled raw and informational, because a format may encode one value in more than one way.

The independent reference (`clink_audit/upgrade/reference.py`) computes the expected rows and states from the test definition alone, by the job's specification: an event falls in the window `[s, s + 10 s)`; a window emits when the watermark reaches its end; an idle timer fires at the first watermark at or past it and emits when `last_seen` has not moved. An input with an event behind the watermark breaks the contract and is refused. Agreement between the two builds is never taken as correctness: `behaviour.*` and `reference.candidate` are separate checks, and the example shows two builds that agree and are both wrong.

## Isolation and limits

Every build process reaches loopback and nothing else. On macOS each runs under `sandbox-exec` with the loopback profile of `clink_audit.isolation.LoopbackIsolation`. On Linux a network namespace is per process, so the gate re-executes itself once inside a new user and network namespace (`unshare -rn`, loopback brought up by `netns_exec.py`) and everything it starts shares it. Run where `unshare` is refused, as in a container under Docker's default profiles, the gate can instead run in a container started with `--network none`: a namespace whose only interface is `lo` needs no re-execution, and the gate checks that `lo` is the only interface before the same probes. CI does this, in the `upgrade-gate` job. Before any build runs, the gate proves it: a connection to 192.0.2.1 attempted without the isolation must not be refused, the same connection under it must be refused before a packet leaves, and loopback must work under it. Where the environment itself is the isolation (`--network none`), there is no without: that `lo` is the only interface is checked instead.

A run is bounded by `--run-timeout-s`, the resident memory of its processes (`--max-rss-mib`), the bytes it writes (`--max-output-mib`) and `--timeout-s` for the whole command. A program the command runs outside a cluster (a build asked for its plan of a SQL job, a dataset command, a build's own `check-savepoint`, a SQL job's reference) is bounded the same way: it runs in a process group of its own, which is killed when the program ends, runs out of its own time or the command's, or writes more than the output bound, so nothing it started outlives it. A process that exits unexpectedly is a crash and fails its check; a limit reached, or SIGINT or SIGTERM to the gate, stops the run and leaves its checks unavailable, and the report is still written. A tool that reaches a limit is never read as its refusal of what it was reading, and that holds inside a run too: a submission or a `clink savepoint` still running at its limit is stopped and leaves the run's checks unavailable, where one that ends with a refusal fails them. The tools build exports a run's savepoint from a directory the job is still writing its markers into, and the exporter publishes nothing when one moved while it read: such an export is asked again, at most four times, every try is in the commands kept, and one refused every time leaves the run's checks unavailable. So does an export the exporter refuses for a bound or a time limit of its own, or for a part it does not read: only what it finds wrong with the savepoint itself is charged to the build that wrote it. An error of the workflow's own is no finding about a build either: the report records it, the checks it kept from running are unavailable, and the command exits as the report says, which is 1 only when a check had already failed. Every command, its exit status and its log are kept under `--out`.

## SQL jobs and existing savepoints

The compiled job above is the workflow's own. A SQL job is yours: the workflow is given the SQL as it was submitted, its parallelism, the destination table's definition, a savepoint and a retained log of the source topic, and answers the same question for that job. It recognises no job name, table name, operator id or transformation. What is supported is read from the job graph each build prints for the SQL (`clink_submit_sql --file job.sql -p N`, with no Coordinator). The decision record is [017](../design/017-sql-upgrade-validation.md).

```mermaid
flowchart LR
    S["a savepoint that exists<br/>its SQL, parallelism,<br/>destination definition"] -->|"import"| E["evidence set, version 2"]
    L["retained log of the topic"] --> E
    E -->|"digest kept elsewhere"| C["check"]
    C --> P["replica of the log on loopback<br/>held at the savepoint"]
    P --> RB["baseline restored"]
    P --> RC["candidate restored"]
    RB --> D["disposable ClickHouse<br/>one database a build"]
    RC --> D
    C --> F["reference program<br/>from the log alone"]
    D --> R["report"]
    F --> R
```

### The supported subset

One chain of operators at one parallelism, on the file state backend:

| Part | Supported | Refused, by name |
| --- | --- | --- |
| Script | one job: `CREATE TABLE` statements for one Kafka table and one ClickHouse table, and one `INSERT INTO ... SELECT` | a second `INSERT` (each is submitted as a job of its own, and a savepoint is one job's), `EXECUTE STATEMENT SET`, a view, a function, a model, `ANALYZE` and every other statement |
| Source | one Kafka table with `format = 'json'` and the options `brokers`, `topic`, `group_id`, `client_id`, `auto_offset_reset`; for a window, `event_time_column`, `watermark_lag_ms` and `allowed_lateness_ms` | a second table or source, another connector or format, `idle_timeout_ms` (a partition is then left out of the watermark after a stretch of wall-clock time, which the records do not show), any option the plan carries that is not listed |
| Record-wise | `WHERE` and `SELECT` over a column, a scalar literal, `CASE`, and the plan operators `add`, `sub`, `mul`, `div`, `mod`, `neg`, `concat`, `upper`, `lower`, `length`, `coalesce`, `nullif`, `greatest`, `least`, `abs`, `floor`, `ceil`, `ceiling`, `round`, `cast_int`, `cast_float`, `cast_str`, `cast_bool`, `cast_decimal`; the predicates `=`, `<>`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, `IS NULL`, `IS NOT NULL`, `LIKE` and `IN` over literals | a user-defined function, and any other operator |
| Window | at most one: `GROUP BY TUMBLE(<time column>, INTERVAL ...)` with one or more group columns declared `VARCHAR` or `BIGINT`; `COUNT(*)` and `SUM` over a `BIGINT` or `DECIMAL` column; an allowed lateness; the time column declared `BIGINT` (epoch milliseconds), the one the watermark advances on, passed through any projection unchanged; the window's start and end written as `BIGINT`, and every column of the sink the window's key, a bound or an aggregate | `HOP`, `SESSION` and `CUMULATE`; a window without a group column; `COUNT(<column>)`, `DISTINCT`, any other aggregate, a `SUM` computed as `DOUBLE`; `late_records_to_dlq`; a `GROUP BY` without a window; a join |
| Sink | one ClickHouse table with `insert_format = 'native'` and the options `host`, `port`, `database`, `table`, `user`, `password` as `env://<variable>`, `batch_interval_ms`; its columns declared `BIGINT`, `DOUBLE`, `VARCHAR`, `BOOLEAN`, `TIMESTAMP(3)` or `DECIMAL(p, s)` | the text sink, a password written in the SQL, TLS options, any other sink |
| Destination | one `CREATE TABLE` with `ENGINE = MergeTree`, its columns integers of 8 to 64 bits, `Float32` or `Float64`, `Bool`, `String`, `Decimal(p, s)`, `DateTime`, `DateTime64(p)`, `Date` or `Date32`, each `Nullable` or not | a replacing, summing, collapsing, aggregating, replicated or distributed engine, `ON CLUSTER`, a query in the definition |
| Configuration | the file state backend; the parallelism the savepoint was taken at; a savepoint that records a position for every partition of its topic | another backend's savepoint, another parallelism, a savepoint whose sink holds state, a savepoint with no position for a partition (where a restored job begins it is then decided by the consumer group's offsets or the source's reset policy, which a savepoint does not hold and a check does not reproduce) |

Each refusal says what is outside the subset and, where there is one, what to do instead. The record-wise operators are admitted because each is a function of one record's own columns: it holds no state across a restore, and a candidate that evaluates one differently shows in the output. The example's jobs exercise `IN`, the comparisons, `AND` and `OR`, searched `CASE`, unary minus, `UPPER`, multiplication and division, and `CAST` to `DOUBLE` and `BIGINT`; the others are classified by unit tests and have not been run through a restore here.

Three things the reference's contract leaves out, each reported and never guessed: a NULL or boolean group key, and a NULL, negative or fractional event time, are refused by the reference, so its checks are not established for a log that holds one.

### Evidence, and making it

A savepoint alone does not say what the job read to reach it, what it reads next, or what its rows should be. The evidence set (`clink-upgrade-evidence` version 2; a version 1 set is the compiled job's and is checked as before) binds the savepoint to what decides its meaning:

| Path | Contents |
| --- | --- |
| `evidence.json` | the definition (`clink-upgrade-sql` version 1: the SQL's and the destination definition's SHA-256, the parallelism, the reference files' SHA-256, the history's start), the baseline's and the tools build's identities, the plan's operators with the ids their state is kept under and the window's rules, the savepoint (job, checkpoint, dataset digest, every participant, the watermark and the count of open windows), the source's cluster id, topic and topic id, the savepoint's positions, the continuation's end, the checks made when the set was written, and every other file's SHA-256 and size |
| `job.sql`, `destination.sql`, `plan.json` | the SQL byte for byte, the destination's `CREATE TABLE`, and the job graph the baseline printed |
| `source/` | the retained log (`clink-retained-log` version 1): for each partition a range of offsets and its records, each with its offset, timestamp, key, value and headers |
| `checkpoint/` | the savepoint as a [checkpoint dataset](state-snapshot-format.md#checkpoint-datasets) |
| `reference/` | the files that define the reference; they are hashed, never run |
| `reference-state.json` | optional: the reference's own earlier state at the log's start |

The log is retained from the live topic, read-only, under a group id made for the read, committing nothing. It refuses a topic that compacts and writes nothing unless every range was read whole:

```bash
python -m clink_reference.retain --bootstrap <host:port> --topic <topic> --out <log dir> \
    [--from P=OFFSET,...] [--to P=OFFSET,...]
```

Retain from where the job began to read, and far enough past the savepoint to hold the continuation to be checked, before the topic's own retention removes the history. Then, from a savepoint that already exists, with the SQL and parallelism it was taken under:

```bash
clink-audit upgrade import --sql=<job.sql> --parallelism=<n> --destination-ddl=<table.sql> \
    --checkpoint-dir=<the job's checkpoint directory> --job=<id> --checkpoint=<n> \
    --source-log=<log dir> --history-from-job-start [--continue-to=P=OFFSET,...] \
    --reference-cmd='<program>' --reference-file=<each file that defines it> \
    --out=<fresh dir> --tools-clink=build/clink \
    --baseline-clink=<clink> --baseline-node=<clink_node> --baseline-submit-sql=<clink_submit_sql>
```

`import` runs no job. It has the baseline plan the SQL, exports the checkpoint from the directory (which it reads and never writes) with the tools build, decodes it, and writes the set only when the savepoint is whole, is one the contract restores, and belongs to the SQL and the log given: the log carries the cluster and topic identity the savepoint's source recorded, and holds every partition's savepoint position and the records after it. A log that ends where the savepoint stands gives a restored job nothing to read and a check nothing to show, so no set is written for it. To prepare evidence for a later upgrade without a savepoint at hand, `record --sql` has the baseline take one: it runs the job over the retained log from the log's start to `--savepoint-at`, under the same isolation as a check, and keeps that savepoint:

```bash
clink-audit upgrade record --sql=<job.sql> --parallelism=<n> --destination-ddl=<table.sql> \
    --source-log=<log dir> --savepoint-at=P=OFFSET,... [--continue-to=P=OFFSET,...] \
    --reference-cmd='<program>' --reference-file=<file> --clickhouse-server=<clickhouse binary> \
    --out=<fresh dir> --tools-clink=build/clink \
    --baseline-clink=<clink> --baseline-node=<clink_node> --baseline-submit-sql=<clink_submit_sql>
```

Both print the set's digest, to be kept somewhere the set is not. Both compare the savepoint with the reference's state at its positions before they publish (`reference.savepoint`), and both say then what the retained continuation leaves of the savepoint's state unexercised (`restore.exercised`, below), while the topic may still be retained further.

What the evidence holds decides what a check can establish:

| The log and the reference given | What follows |
| --- | --- |
| `--history-from-job-start`: the log starts where the job started reading | the reference computes the savepoint's state from the whole history |
| `--reference-state=<file> --reference-state-sha256=<hash>`: the log starts later, at positions where the reference's own state was kept | the reference starts from that state. `--write-reference-state=<file>` on an earlier `import` or `record` writes one, only at a savepoint the reference has just been seen to equal, and prints its hash |
| neither | the builds are still restored and compared with each other; `reference.savepoint` and `reference.candidate` are not established, and the result is `not established` |
| no reference program | the same |

The reference is never started from the savepoint under test, and nothing fills in for history that is missing. A claim of a whole history that is not one fails `reference.savepoint`: the savepoint then holds windows its claimed history does not open.

### The reference

The reference is a program the caller selects with `--reference-cmd`; `--reference-file` names each file that defines it, which the evidence binds by hash, so a check against another reference is refused. It runs under the same isolation as a build, with a minimal environment, as `<program> <request.json> <result.json>`. The request (`clink-upgrade-reference-request` version 1) names a scratch copy of the retained log, the parallelism, the savepoint's positions and recorded window watermark, the continuation's end, the history it may read and the destination's columns. The result (`clink-upgrade-reference` version 2) holds the state at the savepoint, the continuation's rows as canonical cells, the state and the source positions at its end, and what of the savepoint's state the continuation puts to use: the open windows it leaves unexercised (`final.unexercised`) and the partitions whose restored watermark progress its end depends on (`final.progress`). It exits 0 with a result, or 3 when the input is outside its contract.

`python/clink-reference` gives the reference its form (`clink_reference.upgrade`): a function from one source record to what the job means by it, over which the library works out the windows from the log. It shares no code with the engine or with `clink-audit`, the log's reader included. It is written from the job's specification, not from its SQL; the example's three are about thirty lines each.

Kafka offsets do not record the order partitions were read in, so they do not fix a window's result by themselves. The reference applies the operators' documented rules ([time and windowing](time-and-windowing.md)) and separates what the evidence decides from what it does not:

- A source subtask reads the partitions `p` with `p % parallelism` equal to its index. Its watermark trails the least, over its partitions, of the greatest event time each has delivered, by the lag. A partition that has delivered nothing holds it, and a subtask with no partition takes no part. The window's watermark is the least over the subtasks that take part.
- At the savepoint, the one value taken from the savepoint is the window watermark it recorded. It is evidence, bounded above by what the source positions allow and checked, not a result: every window it has not closed must hold every history record that falls in it.
- After a restore, each subtask's progress is the savepoint's and the watermark stays where the savepoint left it until every subtask that owns a partition has delivered a record. A source subtask that delivers nothing after the restore therefore holds every window open.
- A record whose window had closed at the savepoint is dropped. A record is counted when its window closes above the most the watermark can have been when it arrived. A record between the two depends on an interleaving the evidence does not hold: its window is left out of the expected result as undetermined, the reference's checks are not established for it, and every other window is still compared.

Sums are exact, and each is declared as the job's own. A sum of whole numbers (`Sum("seats")`) is a `BIGINT`: its total is kept exactly, reads NULL while it is outside `BIGINT`, and reads a value again if later values bring it back. A `DECIMAL` sum is declared with the scale of the column or expression the job sums (`Sum("takings", scale=2)`). A `DECIMAL` holds 38 significant digits, and a total that passes them overflows: the sum reads NULL from then on, whatever is added afterwards. Offsets do not say in what order values from different partitions were added, so a window whose total is within 38 digits, and whose values could have passed them on the way in some order, is undetermined and left out. A value the declared scale does not hold exactly is outside the contract and stops the reference, and a row a destination column cannot hold exactly is left out as unrepresentable, never rounded.

### The restore and the continuation

```bash
clink-audit upgrade check --sql=<job.sql> --evidence=<evidence> --evidence-digest=<digest> \
    --out=<fresh dir> --tools-clink=build/clink --clickhouse-server=<clickhouse binary> \
    --baseline-clink=... --baseline-node=... --baseline-submit-sql=... \
    --candidate-clink=... --candidate-node=... --candidate-submit-sql=... \
    --reference-cmd='<program>' --reference-file=<file>
```

Each build is restored through the engine's own path, `clink_submit_sql --restore-from-dir=<copy>/_jobs/<job> --restore-from-checkpoint-id=<n>` to its own Coordinator and Worker, from its own scratch copy of the savepoint, with the SQL each build plans itself.

**The source.** A restored Kafka source reads the cluster's id and the topic's id and refuses a log that is not the one its checkpoint names, then seeks to its recorded offsets. A disposable broker cannot be given a chosen topic id, and offsets cannot be chosen when records are produced again, so a restore against one would need the savepoint rewritten, which is the state under test. Each restored job instead reads a replica of the retained log served on loopback (`kafka_replica.py`) under the recorded cluster id, topic name, topic id and partition count, each record at its recorded offset with its recorded timestamp, key, value and headers. The engine's identity check and seek run unchanged, and offsets keep their meaning. The replica refuses a write and counts it, and acknowledges an offset commit, counts it and keeps nothing.

**The restore, proven before anything new is read.** The replica holds every record at or past the savepoint's positions. A build's `restore.*` passes, and the continuation is released, only when all of these hold:

- the Coordinator's own record of the job names the restore directory and checkpoint, which a job started fresh does not have;
- each partition's first fetch, and its least, was at its savepoint position: a source that skipped forward or went back shows the offset it asked for. Where the retained log starts at the savepoint's position and the source asked the log where it starts before its first fetch, beginning there shows nothing, since a source that fell back to its reset policy would begin there too: the restore is then not established, and the remedy is a log retained from before the savepoint. A source resuming from a savepoint asks no such thing, and neither this build's nor v0.16.3's does;
- a savepoint of the held job decodes to the evidence's logical state, under the same operator ids: the source's identity and positions, the watermark progress of each partition, the window watermark, and every open window with its count and exact sum;
- the running job's graph is the plan the build printed, and its sink holds no state;
- the destination holds no row, and the replica delivered none of the held records.

Under the file backend the supported window fires from its window watermark and registers no timer, so the watermark row is the state that decides when an open window closes. It is part of the proof, and the proof counts timer rows too: there are none, and one that appeared would be decoded and compared.

The replica answers the requests a source needs to find its topic, seek and fetch, and counts any other; a build whose source sends one is outside what the replica stands in for, and its `restore.*` or `recovery.*` is `unsupported`.

**What the continuation exercises.** The proof reads a restored job's state from what it stores, and a job that kept a group's stored windows without holding them would store the same until something made it write the group again. What shows that a restored window is held is what the job then does with it:

- a window that closes in the continuation writes a row, and a job without the window does not write that row. This counts where the row is stated: one the reference leaves out, as undetermined or as a row the destination cannot hold, is compared with nothing;
- a window still open at the end is shown by its group being written again from what the job holds, because a record is added to the group, or by another window of the group closing, which a job without the group would leave stored.

The reference names the savepoint's open windows for which the continuation does none of this (`final.unexercised.windows`). `restore.exercised` passes when it names none. Otherwise the check is not established for the windows named, with how far the topic has to be retained for a continuation to reach them, and the result is `not established` even where every comparison agrees. It is the evidence's coverage and no build's result, which is why `import` and `record` report it as soon as a set is written. A record-wise job keeps its source positions and nothing else, and every restored run reads from them, so the check passes for it.

A partition's restored watermark progress is another matter, and no verdict is drawn from it. It decides a result only where the partition delivers nothing, or nothing newer, while the others take the watermark past the savepoint's; a partition that goes on delivering newer records supersedes its own progress at once, and whichever partition moves the watermark is one of those. No continuation puts all of it to use. The reference works the watermark's end out a second time for each partition, as a job that had restored without that partition's progress would reach it (such a job knows the partition by what it delivers afterwards, and a subtask announces nothing while a partition it reads has delivered nothing), and says where the end differs (`final.progress`: `decisive`, `superseded` or `idle`). The reason of `restore.exercised` and the coverage line of the report repeat it. Where the end does not depend on a partition's restored progress, a build that restored without it would give the same result over this continuation, and the result shows nothing about it.

**The continuation.** A continuation holds at least one record. Once released, the job reads to the continuation's end; the check takes a savepoint of it there, reads the destination back, and cancels the job. A source's position at the end is the offset after the last record it delivered, which on a partition with no record in the continuation is its savepoint position. Rows are read as canonical cells from expressions that are exact for each column's type (a `Decimal` as its unscaled integer, a `Float64` by its bits, a `DateTime64` as ticks), and compared as multisets.

### Relocation and isolation

A check must not write to the job's destination, move its consumer group's offsets or change the evidence. Nothing a restored job touches is the system its SQL names:

- The SQL's endpoints are rewritten in its text: the brokers to the replica, the host, port, database, user and password to a database made for that build on a disposable ClickHouse server. The server is one the check starts from the binary `--clickhouse-server` names, with a generated configuration, loopback ports and a password made for the run, or one already running on loopback that `--clickhouse-endpoint` and `--clickhouse-http-port` name, its password read from the environment variable `--clickhouse-password-env` names; an endpoint that is not a loopback address is refused. The password reaches processes in their environment and is in no report or evidence; a server the check starts keeps the password's hash in its own configuration while it runs, and that file is removed with the server's data when the command ends. What a report quotes of a build's output has the value of every option that names a secret left out. The destination table is created there from the definition the evidence binds.
- The rewrite is then judged where it matters. Each build's own plan for the rewritten text must name only the replica and that database, and differ from its plan for the original text in nothing else. The running job's own record of its external datasets (`/api/v1/jobs/<id>/lineage`), read once the restored job has deployed, must name the same; after the continuation the replica must have refused no write and the sink must still hold no state. A submission must start one job, and the Coordinator must hold no other, since a second job would run unexamined beside the one the check follows: where it does not, every job is cancelled and `relocation` fails. The savepoint must hold no sink state: the native sink keeps none and stages nothing at a barrier, so there is no pending commit, in-doubt transaction or recorded destination to relocate, a retry goes to the one endpoint the build's plan names, and both builds must report the sink as not transactional. A savepoint whose sink does hold state is refused as unsupported, since rewriting options would not move it.
- Every build process, the reference and the disposable server run under the loopback-only isolation above, proven before anything runs. A SQL job's runs are narrowed further: on macOS the sandbox profile of a run names the loopback ports of the check's own services and the run's own cluster, and the check first proves that such a profile reaches a named listener and is denied another; in a namespace the loopback is the run's own.
- Before any build's cluster starts, the check connects, under the wrap a run has, to each endpoint the SQL as given names: every broker of the source and the destination's server, read from each build's plan. An endpoint is out of reach only for an outcome the boundary itself gives: a connection denied before a packet leaves, a name that does not resolve under the isolation, or, on a loopback address, a connection refused because nothing listens there. One that connects fails `relocation` and nothing runs, so that a build that ignored the relocation could still write nothing there. Any other outcome (a timeout, an unreachable host, an endpoint not written as a host and a port) leaves `relocation` not established, and nothing runs either. A destination whose host or port is written as `env://<variable>` is read as a run would read it: a run's environment holds only what the check passes on, so a variable it does not hold names nothing a run could reach, and the report says so.
- No endpoint is exempt. A server named with `--clickhouse-endpoint` is disposable by the caller's word, and it is still the job's own destination if the job's SQL names it: `relocation` then fails and says to have a server started for the check, or to name another. Where a check shares one loopback with the job's own endpoints, as in a container started with `--network none`, an endpoint of the SQL's that answers on loopback fails `relocation` the same way.

Builds and the reference are the programs the caller names. No path, command or program an evidence set names is run, and a build is handed scratch copies, never a file of the evidence.

### The checks

| Check | Required | Passes when |
| --- | --- | --- |
| `evidence.integrity` | yes | the set has the recorded digest and every file hashes as recorded, its index names nothing outside the set (every field that becomes a path, an argument or a name in a statement is a plain one), and it was made for the SQL, the parallelism, the destination definition and the reference given |
| `isolation` | yes | loopback-only isolation was proven before any build ran, and a run can be narrowed to the check's own services |
| `builds.identity` | yes | every file of both builds is hashed, and the baseline is the build the evidence names |
| `builds.capabilities` | yes | both builds report the SQL frontend, a replayable Kafka source and the ClickHouse native sink |
| `services` | yes | the disposable ClickHouse server answers and the destination was created as a plain MergeTree in a database for each build |
| `plan.supported` | yes | the script is one job, both builds bind it as given to the supported subset, and the baseline to the plan the evidence records |
| `relocation` | yes | every item of the section above |
| `evidence.readable` | yes | the tools build verifies the dataset against its digest, every row decodes in the documented encodings, and the savepoint is one the contract restores |
| `schema.candidate` | yes | the candidate plans each operator that holds state under the same id and the same state-defining parameters, and its own `check-savepoint` reads every snapshot; a checkpoint with no snapshot file leaves it not established |
| `reference.savepoint` | yes | the savepoint's positions, watermark progress and open windows equal the reference's, and its watermark is within what its source positions allow |
| `restore.exercised` | yes | by the reference's account, every window open at the savepoint is put to use: it closes with a row that is compared, or it is still open and its group is added to or has another window close. A record-wise job passes. The reason also says which partitions' restored watermark progress the result depends on, of which no verdict is drawn |
| `restore.baseline`, `restore.candidate` | yes | the restore proof above |
| `recovery.baseline`, `recovery.candidate` | yes | the continuation was read to its end and a savepoint taken there |
| `behaviour.output` | yes | the candidate's rows equal the baseline's as a multiset |
| `behaviour.state` | yes | the candidate's final logical state equals the baseline's |
| `reference.candidate` | yes | the candidate's rows and final state equal the reference's |
| `evidence.unchanged` | yes | every file of the evidence hashes after the runs as it did before |
| `reference.baseline` | no | the same as `reference.candidate`, for the baseline |
| `state.raw` | no | `clink state-diff` finds the candidate's restored savepoint byte for byte equal to the evidence's |
| `plan.differences` | no | the candidate plans the job as the baseline does, endpoints aside |

The verdicts and exit statuses are the compiled job's. Two builds that agree establish `behaviour.*` and nothing about correctness, which is `reference.candidate`'s; a reference that is missing, refuses its input or leaves a window undetermined leaves its checks not established, never passed; and a failed check keeps the result failed whatever else could not run. State the documented decoders do not read is never taken as equal: where the values that were read agree, the comparison is `unsupported`. Two states may also hold one meaning in different bytes (working storage that `COUNT(*)` and `SUM` do not read), which is reported as representation and not as a difference.

`import` and `record` report one required check, `evidence.written`, with two beside it that the set records and that do not decide whether it was written: the savepoint's comparison with the reference (`record.reference.savepoint`) and the continuation's coverage (`record.restore.exercised`). They exit as the report says. Evidence that is not there leaves it not established (exit 3): a checkpoint with no completion marker, a participant's snapshot that is absent, a collection that retention overtook, a log without a partition, without the records after the savepoint or with none past it. Evidence that is there and wrong fails it (exit 1): a snapshot that does not verify, the log of another topic or of a topic created again under the same name. A plan or a savepoint outside the subset is `unsupported` (exit 3). When the set is written, a failed `reference.savepoint` exits 1 and the set carries that check, so a baseline that is already wrong is visible before anything is compared with it. Bad usage found once a command has begun writes no report. Exit status 0 says that the set was written whole, and nothing else: where `reference.savepoint` or `restore.exercised` is not established, the command says so in a note beside the digest, and a check of the set will say the same.

A report names what it is evidence for: the SQL's SHA-256, each build's files and the commit it reports, the savepoint (job, checkpoint, dataset digest, participants, whether it was imported or recorded), the topic's identity and the input range, the history mode, the destination definition's and the reference files' SHA-256, and the coverage: one savepoint, one bounded continuation, that configuration.

## What it does not establish

The result is compatibility of this candidate for this job, this evidence and this configuration. It is not a claim that every job, every operator or every checkpoint upgrades. It covers the file state backend on one Worker; other backends, rescales across the upgrade, and SQL or connectors outside the subset above are outside the contract. It runs no migration: a candidate whose state needs one is refused by the engine, and the report says so. Replay determinism is not checked.

For the compiled job the input is synthetic. For a SQL job the input is the retained log, and the result covers that savepoint and that bounded continuation: one savepoint is one sample of where state sits, and a job's evidence is worth taking at more than one. `restore.exercised` says that the continuation put every window the savepoint holds to use; it does not say that the continuation took the job through every path it has. Restored watermark progress is covered only as far as the report's coverage line says: for a partition it lists as not depended on, a candidate that lost the progress would pass. The destination is a disposable server, so nothing is learnt about the job's own destination, its network or its credentials. The reference is as good as its author's reading of the job; a result agrees with it and with the baseline, and says so separately.

The workflow found the first three of these in the engine, each reproduced by a variant of the job in the example, and reproduces the fourth, which a reading of the restore path found and the workflow had missed. The first three were fixed in v0.16.0 and the fourth after v0.16.2:

- **The fluent API's stateful operators kept their state in memory.** Every fluent window aggregate but the tumbling emit form with a type registered on the job's registry, the evicting window and `reduce` held their state in memory only, so a restore, an ordinary failover included, started open windows and reduced values empty without a warning. The documented cluster job example's `aggregate<std::int64_t>` was one of them. Fixed in this release: each finds a codec for a built-in, registered or described type and keeps its state where a checkpoint holds it, and a type with none is refused in a job that takes checkpoints. Variant `memory_windows` now passes.
- **A restore dropped event-time timers keyed in another encoding than their keyed state.** Every keyed subtask was given its own key-group range as its restore filter, so a restore at the same parallelism routed its timers by the key group of their key's bytes, as a rescale does: a timer keyed as `std::to_string(key)` over an int64 key, as the `KeyedProcessFunction` example keys them, landed outside its subtask's range for about half the keys at parallelism 2 and was dropped. Fixed in this release: a restore that keeps the layout keeps every timer, and takes none from its peers. Variant `string_timer_keys` now passes.
- **A restore did not refuse state whose operator is not in the new job.** A changed or missing uid gives the operator a new id, so it started empty while the old operator's state rode along in every later checkpoint, read by nothing. Fixed in this release: a restoring subtask refuses keyed rows of an operator it does not run, and the Coordinator's restore verdict refuses any state, operator state included, that no subtask of the job runs, naming the operator and the uid it had, unless the submit passes `--allow-unrestored-state` (see [fault tolerance](fault-tolerance-and-rescale.md#the-restore-verdict)). Variants `uid_changed` and `uid_missing` are now refused by the candidate as its job deploys, with no output written, and so is `source_uid_changed`, whose source holds only its position in the feed.
- **A restore dropped open windows filed outside their subtask's key-group range.** The window operator keys an entry by the window's start and the account together, so the entry's key group is not the account's own, and a subtask restoring its own snapshot kept only the entries inside its range. Which windows that drops depends on the window's start: at the savepoint the test definition takes (after segment 9) all 8 open windows happen to fall inside, which is why the control passed. Taken after segment 3, all 14 open windows fall outside: both builds failed `restore.*` with "windows: 14 of 14 entries differ (0 present)" and wrote 256 rows against the reference's 267. Fixed after v0.16.2: a subtask restoring its own snapshot keeps every entry it wrote (see [fault tolerance](fault-tolerance-and-rescale.md)). Scenario `windows-outside-range` records at that savepoint, checks from the evidence's dataset that the open windows are filed outside their subtask's range, and now passes. One savepoint position is one sample of where state sits: a job's evidence is worth taking at more than one.

## The example and the gate

`examples/upgrade-check/run.sh` is the compiled job's qualification: the control (one build as both), a candidate with the same semantics written differently, the pinned prior release v0.15.0 (bbd63094, built from the repository's own tag, never downloaded) as the baseline with this build as the candidate, every defect variant, two builds with the same defect that agree and are both wrong, the two engine defects it found now fixed, a savepoint whose open windows are filed outside their subtask's key-group range, a submission that forgets the restore, a wrong digest, truncated evidence, an unsupported evidence version, another test definition, a missing capability, another baseline, the time, memory and output bounds, and an interrupt.

`examples/sql-upgrade-check/run.sh` is the SQL jobs' qualification, with three jobs written for it that `clink-audit` knows nothing of: two windowed jobs and a record-wise one, with different tables, keys, types, window sizes, lags and parallelisms. Its scenarios are listed in the [example's README](https://github.com/orhaugh/clink/tree/main/examples/sql-upgrade-check): the same build as both, the pinned prior release v0.16.3 (a7cf722f, built from the repository's own tag) as the baseline, a savepoint taken before any validation command starts and imported, against a stand-in broker and against a real one, other savepoint positions and seeds, a continuation that leaves restored windows unexercised and one whose watermark is decided by a quiet partition's restored progress, every defect with the fault proven applied and removed, evidence that is missing, foreign, damaged or for another scope, plans, scripts and savepoints outside the subset, the job's own endpoints answering while a candidate ignores the relocation, a server named as disposable that is the job's own destination, the bounds, a crash and an interrupt.

`scripts/upgrade-gate.sh` runs the workflow's tests and the bounded subset of each example; `--full` runs every scenario of both, which is the local qualification. CI's `upgrade-gate` job runs the bounded subsets against the build job's binaries, in the toolchain image started with `--network none`, with the ClickHouse server binary copied out of the server image `docker/integration-services.yml` pins.
