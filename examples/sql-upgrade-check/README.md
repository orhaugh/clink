# Validating an upgrade of a SQL job against its savepoint

A runnable qualification of upgrade validation for SQL jobs: evidence made from a savepoint that already exists with `clink-audit upgrade import`, or from one a baseline build takes over a retained log with `clink-audit upgrade record --sql`, and candidates checked against it with `clink-audit upgrade check --sql`. The contract is [Upgrade validation, "SQL jobs and existing savepoints"](../../docs/internals/upgrade-validation.md#sql-jobs-and-existing-savepoints).

```bash
examples/sql-upgrade-check/run.sh                        # every scenario: a qualification
QUICK=1 examples/sql-upgrade-check/run.sh                # the bounded subset CI runs
ONLY=control,imported-savepoint examples/sql-upgrade-check/run.sh
SEEDS=5,6,7 examples/sql-upgrade-check/run.sh            # other seeds for the generated layouts
scripts/upgrade-gate.sh [--full]                         # the workflow's tests, the compiled job's example, then this
```

It needs Python 3.10 or later, a built tree (`CLINK_BIN_DIR`, default `build/`) with `clink`, `clink_node` and `clink_submit_sql`, and a ClickHouse server binary (`CLICKHOUSE_SERVER`, or `clickhouse` on `PATH`): every command starts a disposable server from it on loopback. The full qualification also uses the pinned prior release (below), a release built without the SQL frontend (`build/upgrade-baselines/v0.15.0`, which [`examples/upgrade-check/run.sh`](../upgrade-check/README.md) builds), a Kafka broker that `run.sh` starts with Docker ([`docker-compose.yml`](docker-compose.yml)) and removes afterwards, and Python with `pyarrow` (the faults that rewrite a snapshot) and `confluent-kafka` (the broker scenario). A scenario whose needs are not met is reported as not run, with the reason; a run with one is not a qualification and exits 3.

Every build process runs on loopback alone, under isolation proven before anything runs, narrowed to the ports of the check's own services. Everything a run produces is kept under `WORK`: `results/summary.txt`, every expectation and what was observed (`results/scenarios.json`), the scenarios that did not run and why (`results/not-run.json`), the seed and command that reproduce a failure (`results/failures.json`), the builds' identities (`results/builds.json`), each evidence set with its digest kept apart in `results/digests/`, every command (`results/commands.txt`) with its log (`results/logs/`), the costs (`results/costs.json`), and each report and run.

## The jobs

Three SQL jobs written for the example, as a user writes them. Nothing in `clink-audit` knows their names, tables or operators: support is read from the plan each build prints for the SQL. Each is a `jobs/<name>.sql.in` whose `@...@` values are the cluster it runs against, filled in by whoever submits it, a `jobs/<name>.ddl.sql` for its destination table, and a reference under `references/`.

| Job | Shape | Topic and parallelism |
| --- | --- | --- |
| `city_fares` | a filter and a `CASE` projection into ten-second tumbling windows per city: `COUNT(*)`, an exact `SUM` over `DECIMAL(18, 2)` into `DECIMAL(38, 2)`, a `SUM` over `BIGINT`; watermark lag 2 s | `rides`, three partitions, parallelism 2 |
| `shelf_totals` | four-second tumbling windows per warehouse and SKU (a `VARCHAR` and a `BIGINT` key), renamed window bounds, sums over `BIGINT` and `DECIMAL(38, 4)`; watermark lag 500 ms, allowed lateness 1500 ms | `stock-movements`, two partitions, parallelism 3, so one source subtask owns no partition |
| `parcel_labels` | record-wise: `IN`, a comparison, `UPPER`, searched `CASE`, `CAST` to `DOUBLE` and to `BIGINT`, arithmetic on a `DECIMAL`, a three-valued `OR`, `BOOLEAN`, `TIMESTAMP(3)` and nullable columns | `parcel-scans`, two partitions, parallelism 2 |

Each reference is written from the job's specification, which is this, not from its SQL:

- **City fares.** A ride whose `status` is `completed` or `refunded` counts for its `city` in the ten-second window `[s, s + 10 s)` its `ended_at` (epoch milliseconds) falls in; any other ride is read and counts for nothing. `rides` is the number of rides counted, `takings` the exact sum of their fares with a refund's fare negated, `seats` the sum of their seats. The watermark trails the least partition maximum of `ended_at` by two seconds, a window's row is written once when the watermark reaches its end, and a ride for a window that has closed is dropped. A sum of nothing but NULL is NULL, and so is a `BIGINT` sum outside `BIGINT`.
- **Shelf totals.** Every movement counts for its `warehouse` and `sku` in the four-second window its `moved_ms` falls in: `movements` counts them, `net_quantity` sums the signed quantity and `net_value` sums the value exactly to four decimal places. The watermark trails by half a second, and a window stays open for a second and a half after the watermark passes its end: its row is written once, then, with every movement reported that late in it.
- **Parcel labels.** A scan of a parcel sent `express` or `standard`, with a weight above zero, becomes one label: the depot in capitals, the band (`heavy` from 20 kg, `standard` from 2 kg, otherwise `light`), the weight in kilograms, the declared value and the same in pence, whether it is insured (declared at 100 or more, or marked fragile; an unknown is not true), the note and the time of the scan. Any other scan becomes none, and a scan delivered twice becomes two labels.

`workloads.py` lays out what each topic holds as a pure function of a seed (`python3 workloads.py --job city_fares --seed 1 --describe`). The seed moves the filler; it does not move the anchors, so every seed has records on a window's first and last millisecond, out of order inside the watermark's lag, late for a window that has closed, a partition that falls quiet, sums at and one past the ends of `BIGINT` and `DECIMAL(38, s)`, and NULLs. Beside the records it states what the layout was designed to mean (the windows open at each named savepoint position, the rows each continuation writes, the windows still open at its end, and which of the savepoint's windows and partitions a continuation leaves unexercised), computed from nothing the engine or the reference library produces, and every passing check is also compared with that. After each position a layout is checked from, every group that holds a window there is added to, or has a window close, before each continuation's end, so a control puts every window its savepoint holds to use; the two ends `touch` and `silent` stop short of that on purpose. The layout also says, by the watermark's rule as its author reads it, which partitions' progress at the savepoint each continuation's watermark depends on.

## A savepoint that already exists

`origin.py` is the example's stand-in for production. It starts a Coordinator and a Worker from one build, submits the SQL against a Kafka endpoint and a ClickHouse server of the example's own, lets the job read its topic up to given positions, takes a savepoint with `clink savepoint` and stops. It is not part of `clink-audit upgrade`, and no validation command has started by then: what it leaves is what an operator has, a checkpoint directory. `import` is then given that directory, the job's id, the savepoint's id, the SQL as it was submitted, its parallelism, the destination's definition and a retained log of the topic, and `check` restores both builds from the evidence. The scenarios compare the job's own destination and its broker's connections and committed offsets before and after: neither is touched.

`imported-savepoint` serves the topic from a stand-in on loopback, so it runs in CI. `imported-from-broker` uses a real Kafka broker: the topic is produced to it, the prior release runs the job and takes the savepoint, more is produced, and the log is retained from the broker with `python -m clink_reference.retain`.

## Deliberately defective builds

A real build cannot be made to lose a window on request, so a defective candidate is a real build with one program replaced by a wrapper from `faults.py` that does one wrong thing and then runs the real program: it drops the restore from a submission, changes the SQL as it is submitted, alters the build's own scratch copy of the savepoint before the engine restores it, submits the job twice, inserts every row its job has written a second time, submits the SQL with its original endpoints, hides a capability, kills the Worker after a restoring submission, or probes the job's own endpoints from inside the run. Each wrapper logs every time it applies its fault; a scenario reads that log to prove the fault occurred, and then checks the same evidence with the fault removed and requires it to pass.

## The prior release

v0.16.3 at a7cf722f is the baseline of `prior-release` and the build that takes the savepoint in the import scenarios of the full qualification. `run.sh` builds it with the SQL frontend from this repository's own tag into `CLINK_SUC_PRIOR_DIR` (default `build/upgrade-baselines/v0.16.3`) when it is absent, after checking that the tag resolves to the pinned commit; nothing is downloaded. The report names both builds by the commit each reports of itself. v0.15.0 as built for the compiled job's example has no SQL frontend, which `older-release` uses to show a missing capability reported as one.

## Scenarios

Positive cases, each required to exit 0 with every required check passed, and its output and final state compared with the layout's design as well:

| Scenario | What it checks |
| --- | --- |
| `control` | `city_fares`, this build twice: 16 windows open at the savepoint, parallelism 2 over three partitions, sums at the ends of `BIGINT` carried across the restore in two halves, a sum one past the range written as NULL |
| `control-shelf-totals` | `shelf_totals`: two group keys, allowed lateness, `DECIMAL(38, 4)` at its greatest value, a decimal sum past 38 digits written as NULL, three source subtasks of which one owns no partition |
| `control-parcel-labels` | `parcel_labels`: record-wise, with NULLs, and a scan sent twice after the savepoint written twice, not merged |
| `savepoint-positions` | both windowed jobs at three more savepoint positions each: a watermark one millisecond short of a window's end, exactly on it, and inside a window's allowed lateness |
| `empty-output` | a continuation that is read and writes nothing: every record filtered out, and no window closing |
| `quiet-partition` | a partition that delivers nothing after the restore: its subtask's watermark stays at the savepoint's and no window closes however far the others are read. It was the least at the savepoint, so nothing depends on its restored progress, and the report says so |
| `carried-progress` | a partition that was ahead at the savepoint and delivers nothing after it: the others pass the savepoint's watermark, and it follows them as far as the quiet partition's progress from before the restore allows, so a window closes that would stay open had that progress been lost. The report's coverage line names the partition |
| `prior-release` | v0.16.3 as the baseline and this build as the candidate, for each of the three jobs |
| `imported-savepoint`, `imported-from-broker` | a savepoint that exists before any validation command starts, imported and checked; the job's own destination and broker unchanged |
| `history` | the reference started from the job's whole history, and from its own verified state at a later log's start (`--write-reference-state`, then `--reference-state`) |
| `moved-evidence` | the evidence copied to another directory checks as it did |
| `seeds` | the three jobs under other seeds (`SEEDS`, default 2, 3 and 4; QUICK runs `city_fares` under seed 2); a failure keeps its seed and the command that reproduces it |
| `named-server` | a disposable ClickHouse server the caller already runs on loopback, its password in the environment and in no report. The same server named while the job's own SQL writes to it is no pass: exit 1, `relocation` failed, no build ran and nothing of the check's is left on the server (where a check shares one loopback with it, `record` refuses first) |

Defects, each with the fault proven applied and the same evidence passing once it is removed:

| Scenario | The candidate | Required |
| --- | --- | --- |
| `fresh-start` | submits without the restore | exit 1, `restore.candidate` failed: the Coordinator records no restore |
| `missing-operator-state`, `dropped-window` | restores with the window operator's state, or one key's open windows, gone | exit 1, `restore.candidate` failed naming the windows missing |
| `lost-watermark` | restores without the window's watermark, the state that decides when each open window fires; the supported window keeps no timer rows, and the restore proof says so | exit 1, `restore.candidate` failed |
| `position-skipped`, `position-replayed` | resumes three offsets past the savepoint, or three before it | exit 1, `restore.candidate` failed naming the partition and the distance |
| `aggregate-layout` | reads the window state in another layout | one that decodes to other windows: exit 1, `restore.candidate` failed; one the documented decoders do not read: exit 3, `restore.candidate` unsupported |
| `changed-aggregate`, `changed-time-column`, `changed-lateness` | computes another aggregate, windows by another column, or allows no lateness | exit 1 with the restore passed: `behaviour.output` and `reference.candidate` failed, and the reason says the reference agrees with the baseline |
| `output` | writes fewer rows, changed rows, or every row twice from its one job | exit 1, `behaviour.output` and `reference.candidate` failed with the counts |
| `second-job` | starts the job a second time beside the first | exit 1, `relocation` failed naming the job the check did not start; every job is cancelled before a record is released, and nothing of the candidate's is passed |
| `agreeing-and-wrong` | the same defect in both builds | exit 1 with `behaviour.*` passed and `reference.candidate` and `reference.baseline` failed: two builds that agree and are both wrong |
| `defective-baseline` | none; the baseline has the defect | exit 1, `behaviour.output` failed, `reference.candidate` passed, `reference.baseline` failed, and the reason says which side the reference agrees with |
| `production-endpoints` | submits the SQL with its original endpoints while they answer on this machine | exit 1, `relocation` failed, and no connection arrived; a second candidate whose Worker probes them throughout its run passes with every attempt denied. Where a check shares its one loopback with those endpoints, as in a container started with `--network none`, they can be reached from a run, so `record` refuses to run anything (exit 1) |
| `crash` | its Worker is killed just after it accepted the restored job | exit 1, `restore.candidate` failed naming the signal, nothing of the candidate's passed |

Evidence and operation:

| Scenario | What is given | Required |
| --- | --- | --- |
| `unexercised-state` | a continuation that ends before it adds to or closes most of the savepoint's windows; and one in which the only partition that adds to four groups delivers nothing | `record` exits 0 and says beside the digest that `restore.exercised` is not established; a check exits 3 with `restore.exercised` unavailable, naming the windows, and every other required check passed; the reference names exactly the windows the layout leaves unexercised, and says of each partition's restored watermark progress what the layout says |
| `ambiguous-order` | a record whose fate depends on the order the partitions were read in | exit 3: the affected window is left out by the reference, `reference.candidate` is not established and nothing is chosen for it; every other window still compared. The window closes with a row that is compared with nothing, so `restore.exercised` does not count it as put to use either |
| `history` | a log that starts later with nothing to say what came before; a claim of a whole history that is not one; a reference state whose hash is not the one kept | exit 3 with the builds still compared and the reference's checks unavailable; exit 1, `reference.savepoint` failed; refused as bad usage |
| `source-evidence` | a log without one partition, one that ends before the savepoint, or one that ends where the savepoint stands, so that the continuation holds no record | `import` exits 3, not established, nothing written; `record` with the continuation's end at the savepoint the same |
| `source-evidence` | a topic created again under the same name, or another topic's log | `import` exits 1, failed, nothing written |
| `checkpoint-evidence` | a participant's snapshot gone, a checkpoint retention removed before it was collected, one that never completed | `import` exits 3, not established |
| `checkpoint-evidence` | a snapshot damaged or truncated on disk | `import` exits 1, failed |
| `sink-state`, `unsupported-savepoints` | a savepoint whose sink holds state, one taken at another parallelism, one written by RocksDB | `import` exits 3, unsupported, with what to do |
| `unplaced-partition` | a savepoint with no position for one partition of its topic | `import` exits 3, unsupported: nothing stands in for the position, and the refusal says what would decide where the job begins |
| `missing-watermark` | a savepoint whose window watermark is not there | the set is written with `reference.savepoint` failed (exit 1), and a check of it exits 1 |
| `wrong-scope` | evidence checked with another SQL, digest, parallelism, destination, reference or baseline; or with no reference | exit 1, `evidence.integrity` or `builds.identity` failed, no build ran; with no reference exit 3, the builds compared and `reference.*` unavailable |
| `damaged-evidence` | a byte of a snapshot changed, a truncated log, another savepoint in this one's place, a file gone; a set or a SQL definition in a version this release does not read | exit 1, `evidence.integrity` failed; exit 3, unsupported |
| `unsupported-plans` | another aggregate, a hopping and a session window, a text sink, a second source, an idle timeout, `latest` offsets, a late-records output, a second `INSERT`, a statement set, `ANALYZE`, a destination that is not a plain MergeTree | `record` exits 3, unsupported, naming what is outside the subset |
| `missing-capability`, `older-release` | a build that hides the native sink or a replayable source; a release without the SQL frontend | exit 3, `builds.capabilities` unsupported; `record` exits 3 naming what the build lacks |
| `limits` | a time, memory or output bound below what a run needs, and a time limit for the whole command below what the check needs | exit 3, the stopped checks unavailable and naming the bound, nothing failed, no process left running |
| `interrupted` | SIGINT while a build runs | exit 3, the report says interrupted, no process left running |

Every check that verified the evidence also shows it unchanged afterwards, and every evidence set is hashed again at the end of the qualification.
