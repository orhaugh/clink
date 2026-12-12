# clink-reference

Compute an independent reference result for one checkpoint of a clink job that reads Kafka and writes ClickHouse, for `clink incident-reconcile --reference` to audit the job's output and its destination against.

Destination reconciliation compares the destination with the sink's own record of its input. That shows whether the writes arrived, but a transformation that computes the wrong rows writes them faithfully, and the comparison passes. A reference computed outside the job, from the same source records, is what tells. This library does the parts that are the same for every reference: it reads exactly the scope's Kafka ranges, confirms they are the logs the job read, and writes the artifact. The transformation is yours.

## The workflow

```bash
clink incident-collect --checkpoint-dir=... --job=1 --capture-dir=... \
    --include-state --include-captures --out=bundle
clink incident-scope bundle --checkpoint=N --out=scope.json      # offline
python3 my_reference.py --scope=scope.json --bootstrap=HOST:PORT --out=reference.ndjson
clink incident-reconcile bundle --checkpoint=N --key=event_id --reference=reference.ndjson \
    --host=... --user=reconciler --password-env=CH_PASSWORD
```

`incident-scope` reads the bundle alone. The reference reads Kafka, on a connection you give it. `incident-reconcile` reads the destination. Each is a separate, explicit step, and nothing in a scope or an artifact names a command to run or a connection to make.

## Writing a reference

```python
from clink_reference import ReferenceWriter, Scope, read_scope

def transform(value):            # one record's value in, the rows the job should write out
    ...
    return [{"event_id": 7, "amount": Decimal("12.50"), ...}]

scope = Scope.load("scope.json")
writer = ReferenceWriter("reference.ndjson", scope, {"name": "my-reference", "version": "3"})
result = read_scope(scope, "broker:9092",
                    lambda rec: [writer.add(row) for row in transform(rec.value)],
                    config={"security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN",
                            "sasl.username": "...", "sasl.password": os.environ["KAFKA_PASSWORD"]})
writer.finish(result.complete, result.incomplete, result.verified, result.recorded, result.read)
```

A row names every column of the scope's output, as Python values: `int`, `float`, `bool`, `str`, `Decimal` (or text) for decimals, `datetime` or whole ticks for times, `date` or whole days for dates, and `None`. Each is encoded to the canonical cell its column's type gives it; a value the column cannot hold exactly raises, as it is the reference's error. Copies are kept: a transformation that yields a row twice writes it twice.

`examples/destination-reconciliation/reference_payments.py` is a complete reference for that example's job, with its transformation in `payments_transform.py`.

Write the transformation from the job's specification, not its code. The audit establishes that the artifact is whole and bound to the scope; it cannot establish that the reference is independent of the job, and a reference that shares the job's logic shares its mistakes.

## A windowed job

A job of one keyed tumbling window has a version 2 scope: its ranges start at the job's own start, and it carries the window's rules as the job declares them, each completed checkpoint's source positions and the watermark the sink recorded there, and the watermark windows are final by. A window's row depends on every record before it, and on whether each arrived before its window closed, which offsets do not record. `TumblingWindows` decides that from bounds: the record's own partition and the next checkpoint's positions bound the watermark from above, from the records alone, and the watermark the sink recorded at the checkpoint before bounds it from below. A record or window the bounds cannot place is left out, with why, never guessed.

```python
from clink_reference import ReferenceWriter, Scope, TumblingWindows, WindowRules, read_scope, write_result

rules = WindowRules(size_ms=10_000, lag_ms=2_000, time_column="ts", allowed_lateness_ms=0)
windows = TumblingWindows(scope, rules, [("events", "count"), ("net", "sum")])
read = read_scope(scope, "broker:9092",
                  lambda rec: windows.add(rec.partition, rec.offset, event_time(rec.value), select(rec.value)),
                  run_start_offsets={("payments", p): 0 for p in range(3)})
result = windows.finish()
writer = ReferenceWriter("reference.ndjson", scope, {"name": "my-windows", "version": "1"},
                         semantics=rules.semantics())
write_result(writer, result, output)  # output(key, start, end, aggregates) -> the row
writer.finish(read.complete, read.incomplete, read.verified, read.recorded, read.read,
              source_bounds=result.source_bounds, records=result.records)
```

The rules are your specification, declared, not read from the job: the audit compares them with the job graph's, and a job configured otherwise fails `reference.semantics`. `event_time` gives every record's event time, the ones the transformation filters out included, since every record the source delivers advances the watermark. `select` gives the record's key and its values for each `SUM`, or `None` for a record the transformation drops. `examples/window-audit/reference_windows.py` is a complete reference for that example's job, with its specification in `windows_transform.py`.

### One increment at a time

A whole lineage needs the job's whole history, and every lineage checkpoint's state, which a running job's Workers do not keep. `clink incident-scope --since=M` writes one increment instead (a version 3 scope): from an earlier checkpoint M to the audited one, owing the windows that close after the watermark recorded at M. Nothing before M changes a decision after it except each partition's greatest event time and the windows still open, so the reference carries those in its own state, `WindowState`, and starts the next increment from it:

```python
from clink_reference import WindowState

state = WindowState.load("state-41.json", expect_sha256=held_sha)   # refused if it changed
windows = TumblingWindows(scope, rules, aggregates, state=state)      # refused if not the base's
read = read_scope(scope, "broker:9092", lambda rec: windows.add(...))  # only the increment's range
result = windows.finish()
sha = result.state.save("state-42.json")
writer = ReferenceWriter("reference.ndjson", scope, implementation, semantics=rules.semantics(),
                         state_in={"checkpoint": state.checkpoint, "sha256": state.sha256})
write_result(writer, result, output)
writer.finish(..., source_bounds=result.source_bounds, records=result.records,
              state_out={"checkpoint": 42, "sha256": sha})
```

A version 2 computation leaves a state too (`result.state`), which starts the chain. The state is the reference's own, computed from the records it read: its checkpoint, positions, the watermark recorded there, the logs, the window rules and the aggregates must all be the increment's base, or `TumblingWindows` refuses it. Its hash shows it was not changed, not that it is right. `tests/test_window_increments.py` checks, over random keyed streams with records out of order and late, random checkpoint cuts and recorded watermarks, that a chain of increments gives exactly the whole lineage's rows, windows left out, bounds and account of every record.

## What a read establishes

For each source, before reading:

- the cluster's id and the topic's id are the ones the job's checkpoints recorded, so a topic deleted and created again under its name, or another cluster, is not read in its place;
- the topic's `cleanup.policy` does not compact, since compaction can remove records from a range without a trace in its offsets.

Each range `[from, to)` is read at the scope's isolation level. Under `read_committed`, transaction markers and the records of aborted transactions hold offsets that are never delivered, so a range's record count is not `to - from`, and a poll that returns nothing proves nothing. A range is complete only once the consumer has passed its end: a record at or after `to` was delivered, or the end of the log was reached at or after `to`.

The read is incomplete, with the reason, when:

- a range's start has expired from the log;
- the log now ends before the range's end;
- the cluster or topic id differs, or the cluster reports no topic id where the job recorded one;
- the topic compacts, or its policy cannot be read;
- an error comes before the end;
- the deadline or the record or byte bound is reached first.

Records already delivered are never made into a complete result. A range that starts at the run's own start has no recorded first offset; give it with `run_start_offsets`, which the artifact records as the operator's.

The artifact keeps what was verified apart from what is only recorded: the implementation's name, version and configuration, the client library, and any offsets the operator supplied.

The client is confluent-kafka, over librdkafka. That is a different binding from the job's but the same underlying client library, so a defect in that library's fetch path could affect both. The example's independent check reads its ranges with Kafka's own Java console consumer for that reason.

## The artifact

NDJSON, format `clink-reference-result`, version 1:

1. **A header**, with the scope document verbatim and the implementation.
2. **One line per row** of canonical cells, with copies kept.
3. **An end line** holding:
   - the row count;
   - SHA-256 hashes of the row lines and the header line;
   - `complete` and, if not, why;
   - what was verified, what was recorded, and each range's read.

A windowed scope's artifact is version 2. Its header adds `semantics`, the window rules the reference implements. Its body adds a `window` line for each window left out, open or undetermined, with why. Its end line adds `windows` and `windows_sha256`, `source_bounds` (the watermark the records allow at each checkpoint of the lineage) and `records` (what became of every record: folded, dropped late, undetermined or filtered).

An increment's artifact is version 3: its header adds `state_in`, the checkpoint and sha256 of the state it started from, and its end line `state_out`, those of the state it left, which a complete one must give. A version 2 artifact may give `state_out` too.

An artifact without its end line was not finished, and clink refuses it. So does one whose hashes or count do not hold, whose scope is not the audit's, or whose cells are not canonical for their column. The hashes show the file is whole as its writer finished it, not who wrote it.

## A reference for upgrade validation

`clink-audit upgrade` restores a SQL job from a savepoint in a baseline build and in a candidate, lets each read a bounded continuation, and asks a reference what the savepoint should hold and what the continuation should write. The reference is given a retained log and a request, and gives back a result. It never sees anything a build produced. The contract is [Upgrade validation](../../docs/internals/upgrade-validation.md#sql-jobs-and-existing-savepoints).

Retain the log while the topic still holds the job's history:

```bash
python3 -m clink_reference.retain --bootstrap=HOST:PORT --topic=rides --out=rides-log \
    [--from=0=0,1=0] [--to=0=5120,1=4988] [--config-file=kafka.json]
```

The read commits nothing: partitions are assigned by offset under a group id made for the read. A range is kept only when the read passed its end, a topic that compacts is refused, and nothing is written unless every partition was read whole. The log (`clink-retained-log` version 1) holds the cluster's id and the topic's id beside each partition's records, range and hash, so a topic created again under the name is not taken for it. Connection settings that are secret go in `--config-file` and are written nowhere.

The reference says what one source record means to the job, and `clink_reference.upgrade` works out the rest from the log:

```python
from clink_reference import upgrade

def event(record):
    v = upgrade.json_value(record)                       # a number with a fraction is a Decimal
    if v["status"] not in ("completed", "refunded"):
        return upgrade.Event(ts_ms=v["ended_at"])        # read, then filtered out
    fare = upgrade.negate(v["fare"]) if v["status"] == "refunded" else v["fare"]
    return upgrade.Event(ts_ms=v["ended_at"], key=(v["city"],), values={"takings": fare})

upgrade.main(upgrade.Windows(size_ms=10_000, lag_ms=2_000, key=("city",),
                             aggregates=(upgrade.Count("rides"), upgrade.Sum("takings", scale=2)),
                             event=event))
```

A record-wise job gives `upgrade.Records(rows=...)`: the rows, `{column: value}`, each record becomes. The program is run as `<program> <request.json> <result.json>`, and as `<program> --state-at <request.json> <state.json>` to write its own state at a savepoint's positions (a `WindowState`), which is where it starts when a later savepoint is checked against a log that no longer reaches the job's start. `examples/sql-upgrade-check/references/` holds three complete ones.

What it computes, and what it leaves undecided:

- Every record the source delivers advances its partition's progress, the ones the job filters out included, so `event` gives every record's event time. A source subtask's watermark trails the least progress of its partitions by the lag, and the window's watermark is the least over the subtasks that own a partition.
- At the savepoint, a window not yet closed by the savepoint's recorded watermark holds every history record that falls in it. The recorded watermark is evidence the reference takes from the request and bounds by what the source positions allow; it takes no window and no sum from the savepoint.
- After the restore, the watermark stays at the savepoint's until every subtask that owns a partition has delivered a record. A record whose window had closed at the savepoint is dropped; one whose window closes above the most the watermark can have been when it arrived is folded in; one between the two is undetermined, and its window is left out of the result with the reason.
- Sums are exact, and each is declared as the job's own. `Sum("seats")` is a sum of whole numbers, a BIGINT: its total is kept exactly, reads NULL while it is outside BIGINT and reads a value again if later values bring it back. `Sum("takings", scale=2)` is a DECIMAL sum to the scale of the column or expression the job sums. A DECIMAL holds 38 significant digits, and a total that passes them overflows: the sum reads NULL from then on. Where the total is within 38 digits and the values could have passed them on the way in some order, the window is undetermined and left out. An event gives a SUM an int, or a `Decimal` the declared scale holds exactly; anything else stops the reference. A row its destination column cannot hold exactly is left out as unrepresentable. Python's own `Decimal` arithmetic rounds at 28 significant digits, unary minus included, so negate and add with `upgrade.negate` and `upgrade.add`.
- At the continuation's end the result gives each partition's position (the offset after the last record delivered, or the savepoint's where the continuation holds none) and what of the savepoint's state the continuation puts to use. `final.unexercised.windows` names the windows open at the savepoint that it does nothing with that a comparison would see: a window that closes counts where its row is stated, and one still open where its group is added to or another window of the group closes. A check is not established for the windows named, since a job that did not hold them would look the same. `final.progress` says for each partition whether the watermark's end depends on its restored progress, worked out a second time as a job that restored without it would reach it: `decisive`, `superseded` by the partition's own records since, or `idle` where the partition delivers nothing and the watermark stays either way. That is an account of coverage, and nothing is refused for it.
- A NULL group key, a group key that is neither text nor a whole number, and a NULL, negative or fractional event time are outside the contract: the program exits 3 and the check reports the reference as not established.

Exit status of a reference program: 0 the result or state was written, 3 an input outside the contract, 2 bad usage.

## Tests

```bash
python3 -m unittest discover -s python/clink-reference/tests   # offline; the live suites skip
scripts/reference-live.sh                                     # with Apache Kafka in Docker
```

The live suites run against `apache/kafka:3.9.1`. One reads ranges holding committed and aborted transactions, expired history, a topic created again, a compacting topic and a bound. The other retains a topic: committed records only under the cluster's and topic's own ids, the ranges asked for, no consumer group left behind, and nothing written for expired history, a range past the end, a compacting topic or an existing directory.
