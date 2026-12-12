# 017: Upgrade validation for SQL jobs and existing savepoints

**Status:** proposed, 2026-12-11.

## The problem

`clink-audit upgrade` answered its question for one compiled job with a controlled source: the job, its input and its semantics were the workflow's own, so everything a verdict needed was there by construction. The question an operator has before an upgrade is about a job of theirs: can this candidate release restore my SQL job from this savepoint and go on producing the expected results?

A savepoint does not answer that by itself. It says where each source partition stood and which windows were open; it does not say what the job read to get there, what it reads next, or what its rows should be. A restore that exits cleanly proves little: a job started fresh also runs, and two builds that produce the same rows may both be wrong. And the job's SQL names a broker and a destination that a check must never touch.

## The decision

Extend the workflow that exists; do not build a second one. A SQL job gets a second kind of evidence set and a second gate module beside the compiled job's, sharing its evidence integrity, isolation, bounded cluster, report and exit statuses.

- **Evidence binds the savepoint to what decides its meaning.** Evidence version 2 holds the SQL, its parallelism, the destination's definition, the plan the baseline binds the SQL to, the savepoint as a checkpoint dataset with its participants, a retained log of the source topic under its cluster and topic identity, the savepoint's positions, the continuation's end, and the files that define the reference. `import` makes one from a savepoint that already exists and runs no job; `record --sql` has the baseline take the savepoint over a retained log.
- **Support is read from the plan.** Each build prints its own job graph for the SQL as given; a classifier accepts one chain of known operators with known parameters and refuses anything else by name. A script is one job: a savepoint is one job's, and a second statement that would start another is refused before a build reads it. No job name, table name, operator id or transformation is recognised.
- **The source is replayed where the savepoint already points.** A restored Kafka source checks the cluster's and the topic's identity against its checkpoint and seeks to its recorded offsets. A loopback replica serves the retained records under the recorded identities at their recorded offsets, so that check and that seek run unchanged and the savepoint is never rewritten. It refuses writes and keeps no committed offset.
- **A restore is proven before anything new is read.** The replica holds every record at or past the savepoint's positions. The continuation is released only once the Coordinator's own record names the restore, each partition's first fetch was at its savepoint position, a savepoint of the held job decodes to the evidence's logical state under the same operators, and the destination is still empty.
- **Stored state is not yet used state.** That proof reads what a restored job stores, and a job that kept a group's stored windows without holding them would store the same. The reference therefore says which of the savepoint's windows the continuation does nothing with that a comparison would see. Where it names any, the restore is not established for them (`restore.exercised`), whatever agrees, and the evidence says so from the moment it is written. Restored watermark progress is stated and decides no verdict: a partition that goes on delivering supersedes its own progress at once, so no continuation puts all of it to use, and a requirement that one did could never be met. The reference says for each partition whether the watermark's end depends on its restored progress, and the report repeats it as coverage.
- **Every run stays inside the boundary the workflow already proves.** Builds, the reference and the disposable ClickHouse server run under the loopback-only isolation of the compiled job's workflow, proven before anything runs and, where the platform allows it, narrowed for each run to the ports of the check's own services. The one service a check uses beyond its own processes is a ClickHouse server the caller names, by a binary to start or by a loopback endpoint.
- **Relocation is judged, not assumed.** The SQL's endpoints are rewritten in its text. The rewrite is then checked in each build's own plan for the rewritten text, in the running job's record of its external datasets and in the savepoint, which must hold no sink state; and before any build runs, the endpoints the SQL names must be unreachable from inside a run, by an outcome the boundary itself gives. None is exempt: a server the caller names as disposable is still the job's own destination if the job's SQL names it.
- **Correctness comes from a reference the caller owns.** A program the caller selects, run under the same isolation, computes the state at the savepoint and the continuation's rows from the retained log alone. Where the log does not decide an outcome (a record whose fate depends on the order partitions were read in), the affected window is left out and reported as not established.
- **Each conclusion is its own check.** Integrity, isolation, identities, capabilities, the supported plan, relocation, readability, the schema, the reference at the savepoint, each build's restore and continuation, output and state equivalence, agreement with the reference, and the evidence unchanged. Missing evidence is not established; damaged or contradictory evidence is a failure; outside the contract is unsupported. A limit reached, or an error of the workflow's own, decides nothing about a build and is never a failure.

## The contract

Record-wise filters and projections, and at most one keyed event-time tumbling window with `COUNT(*)` and exact `SUM`, from one Kafka JSON source into the ClickHouse native sink on a plain MergeTree table, on the file state backend at one unchanged parallelism. The exact expressions, types, options and refusals are in [Upgrade validation](../internals/upgrade-validation.md#sql-jobs-and-existing-savepoints), which takes precedence.

Evidence a check needs, and what its absence costs:

| Evidence | Without it |
| --- | --- |
| the savepoint, complete, with every participant | nothing is written |
| the SQL, parallelism and destination definition it was taken under | nothing is written |
| a retained log under the savepoint's source identity, holding the savepoint's positions | nothing is written |
| the continuation's records, to its end, at least one of them | nothing is written: there is no continuation to check |
| a continuation that puts every window the savepoint holds to use | the builds and the reference are still compared; the restore is not established for the windows it does not reach |
| a retained log that starts before the savepoint's positions | where a source asks the log for its start and is told the savepoint's own offset, the restore is not established |
| the job's history from its start, or the reference's own verified state at the log's start | the builds are compared with each other; the reference's checks are not established |
| a reference program and the files that define it | the same |

## Acceptance

The qualification is `examples/sql-upgrade-check/run.sh`, against real binaries, with three jobs written for it that `clink-audit` knows nothing of:

- the same build as both, the pinned prior release as the baseline, a savepoint that exists before any validation command starts (against a stand-in broker and against a real one), other savepoint positions, other seeds, an empty output, a quiet partition, a quiet partition whose restored progress decides the watermark, a subtask with no partition, evidence moved to another directory, and a continuation that leaves restored windows unexercised;
- a candidate that starts fresh, loses operator state, a window, the window's watermark or a source position, reads another state layout, computes another aggregate, time column or lateness, or writes missing, changed or duplicated rows; two builds with the same defect; a defective baseline; each fault proven applied, and the same evidence passing once it is removed;
- window boundaries, late and out-of-order records, exact numeric edges and overflow, NULLs, and an order the evidence does not decide;
- missing, foreign and recreated source evidence; a missing, incomplete, purged and damaged savepoint; evidence for another SQL, parallelism, destination, reference or baseline; damaged, truncated and unsupported-version evidence; unsupported plans, scripts and savepoints; a missing capability;
- the job's own endpoints answering while a candidate ignores the relocation; a server named as disposable that is the job's own destination; time, memory and output bounds; a crash; an interrupt; the evidence unchanged after every one.

A bounded subset runs in CI beside the compiled job's (`scripts/upgrade-gate.sh`).

## Considered and not done

- **A disposable Kafka broker for the replay.** A broker cannot be given a chosen topic id, and offsets cannot be chosen when records are produced again. Restoring against one would mean rewriting the savepoint's identity and positions, which is the state under test.
- **Rewriting the savepoint to relocate a sink.** The native ClickHouse sink keeps no state, so rewriting options is enough for it. A savepoint whose sink holds state is refused: nothing here shows that such state can be relocated safely.
- **Starting the reference from the savepoint's windows.** That would test the engine against itself. The one value the reference takes from the savepoint is its recorded window watermark, which it bounds by what the source positions allow and checks, since offsets alone do not fix it.
- **Choosing a replay order where the evidence leaves one open.** The affected windows are reported as not established.
- **Standing in for a source position the savepoint does not hold.** A partition without one begins where the consumer group's offsets or the reset policy say, which a savepoint does not record. Such a savepoint is refused, not placed at the log's start.
- **State migration, rescaling across the upgrade, other state backends, joins, other windows and aggregates, other connectors, processing time.** Each is refused with what is outside the contract and, where there is one, what to do instead.

## Consequences

An operator can take a savepoint they already have, the SQL it was taken under and a retained log of its topic, and learn, for that savepoint and that bounded continuation, whether a candidate restores it and agrees with the baseline and with a reference they wrote. The result names its SQL, builds, savepoint, input range, configuration and coverage. It is evidence for that upgrade of that job, not a statement about every job or every release.

The cost is evidence that has to exist: a log retained before the topic's own retention removes it, and a reference written from the job's specification. The workflow says what is missing and what that leaves undecided, and establishes nothing in its place.
