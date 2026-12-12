"""Compute an independent reference result for a clink checkpoint's scope.

    scope = Scope.load("scope.json")                     # clink incident-scope
    with ReferenceWriter("reference.ndjson", scope, {"name": "my-ref", "version": "1"}) as w:
        result = read_scope(scope, bootstrap, lambda rec: [w.add(r) for r in transform(rec)],
                            config={...credentials...})
        w.finish(result.complete, result.incomplete, result.verified, result.recorded, result.read)

`transform` is yours: it turns one Kafka record into the rows the job should
have written for it, as {column: value}. clink incident-reconcile --reference
then audits the job's output and its destination against the artifact.

A windowed job's scope (version 2) is computed with TumblingWindows: every
record of the job's lineage goes in with its event time, and the windows final
at the checkpoint come out, or why one is left out:

    rules = WindowRules(size_ms=10_000, lag_ms=2_000, time_column="ts")
    windows = TumblingWindows(scope, rules, [("events", "count"), ("net", "sum")])
    read_scope(scope, bootstrap, lambda rec: windows.add(rec.partition, rec.offset, ts(rec), row(rec)),
               run_start_offsets=...)
    with ReferenceWriter(path, scope, implementation, semantics=rules.semantics()) as w:
        result = windows.finish()
        write_result(w, result, output)
        w.finish(..., source_bounds=result.source_bounds, records=result.records)

A running job is audited one increment at a time (a version 3 scope): the
reference starts from its own state at the increment's base and leaves its
state at the increment's checkpoint for the next:

    state = WindowState.load("state-41.json", expect_sha256=...)
    windows = TumblingWindows(scope, rules, aggregates, state=state)
    ... read the increment's ranges into windows.add ...
    result = windows.finish()
    sha = result.state.save("state-42.json")
    with ReferenceWriter(path, scope, implementation, semantics=rules.semantics(),
                         state_in={"checkpoint": 41, "sha256": ...}) as w:
        write_result(w, result, output)
        w.finish(..., state_out={"checkpoint": 42, "sha256": sha})

Upgrade validation of a SQL job (`clink-audit upgrade`) asks a reference of
another shape, in the submodules it imports by name: `clink_reference.upgrade`
computes a savepoint's open windows and a continuation's rows from a retained
log, `clink_reference.retained` reads and captures that log, and
`python -m clink_reference.retain` captures one from a topic.
"""

from .artifact import (REFERENCE_FORMAT, REFERENCE_VERSION, WINDOW_INCREMENT_REFERENCE_VERSION,
                       WINDOW_REFERENCE_VERSION, ReferenceWriter)
from .canonical import CellError, ColumnType, cell
from .kafka_range import ReadResult, Record, client_versions, kafka_uuid_text, read_scope
from .scope import Aggregate, Column, LineageCheckpoint, Range, Restore, Scope, ScopeError, Source, Window
from .windows import Result, StateError, TumblingWindows, WindowRules, WindowState, write_result

__all__ = ["REFERENCE_FORMAT", "REFERENCE_VERSION", "WINDOW_REFERENCE_VERSION", "ReferenceWriter", "CellError", "ColumnType",
           "cell", "ReadResult", "Record", "client_versions", "kafka_uuid_text", "read_scope", "Column", "Range",
           "Scope", "ScopeError", "Source", "Aggregate", "LineageCheckpoint", "Restore", "Window",
           "Result", "StateError", "TumblingWindows", "WindowRules", "WindowState", "write_result",
           "WINDOW_INCREMENT_REFERENCE_VERSION"]
