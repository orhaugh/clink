"""Upgrade validation of a SQL job the user supplies: import, record, check.

The question is whether a candidate build can restore this SQL job from this
savepoint and go on producing the expected results. A savepoint alone does
not answer it, so the evidence set (`clink-upgrade-evidence` version 2) binds
the savepoint to what is needed to decide:

    evidence.json          the index: the definition below, the baseline's and
                           the tools build's identities, the plan the baseline
                           binds the SQL to (operators, the ids their state is
                           kept under, the window's rules), the savepoint (job,
                           checkpoint, dataset digest, participants, backend),
                           the source's identity, the savepoint's positions,
                           the continuation's end and the history's start, the
                           watermark the savepoint recorded, the checks made
                           when the set was written, and every file's SHA-256
    job.sql                the SQL, byte for byte
    destination.sql        the destination table's definition
    plan.json              the job graph the baseline printed for the SQL
    source/                the retained log (retained_log.py)
    checkpoint/            the savepoint as a checkpoint dataset
    reference/             the files that define the independent reference
    reference-state.json   optional: the reference's own earlier state, at the
                           log's start (clink-reference-window-state)

`import` writes one from a savepoint that already exists; it runs no job.
`record` makes the savepoint itself: it runs the baseline on the SQL over the
retained log, from the log's start to positions the caller chooses, under
the same isolation as a check. `check` verifies the set, then restores the
baseline and the candidate from their own copies through the engine's own
path (`clink_submit_sql --restore-from-dir`), and reports each conclusion
separately (report.SQL_REQUIRED).

Nothing a restored job touches is the system its SQL names. Its Kafka source
reads a replica of the retained log served on loopback under the recorded
cluster and topic identity (kafka_replica.py), so the engine's own identity
check and seek run unchanged and the savepoint is never rewritten; its sink
writes to a database made for the run on a disposable ClickHouse server
(clickhouse.py). The endpoints are rewritten in the SQL's text, and the
rewrite is then judged where it matters: in the build's own plan for the
rewritten text before anything is submitted, in the running job's record of
its external datasets, and in the savepoint, which must hold no sink state,
since state that named a destination could not be relocated by rewriting
options. Every build process also runs under the proven loopback-only
isolation, so an endpoint the checks missed is still unreachable.

A restore is proven before any continuation input is released: the replica
holds every record at or past the savepoint's positions until the
Coordinator's own record names the restore, each partition has been fetched
first at its savepoint position, a savepoint of the held job decodes to the
evidence's logical state under the same operators, and the destination is
still empty.
"""

import hashlib
import ipaddress
import json
import os
import re
import secrets
import shlex
import shutil
import time

from . import EXIT_FAIL, EXIT_NOT_ESTABLISHED, EXIT_PASS, SQL_EVIDENCE_VERSION
from . import clickhouse, evidence, retained_log, sqlcompare, sqlplan, sqlstate
from .builds import Build, sha256_file
from .cluster import PASSED_ENV, Cluster, Limits, RunStopped, free_port
from .gate import Gate, Usage, _fresh, _json_or_text, _snapshots, isolation_state, own_error
from .isolate import DENIED
from .kafka_replica import Partition, Record, Replica, Topic
from .report import (FAILED, PASSED, SQL_INFORMATIONAL, SQL_REQUIRED, UNAVAILABLE, UNSUPPORTED,
                     Report)

DEFINITION_FORMAT = "clink-upgrade-sql"
DEFINITION_VERSION = 1
SCOPE = ("compatibility of the candidate for this SQL, this savepoint, this input range and this "
         "configuration; it is not a claim that every job or every savepoint upgrades")
JOB_NAME = "upgrade-check"

# What a build must report of itself to run the supported shape.
CONNECTORS = {
    "kafka": {"source": True, "replayable": True, "offset_model": "log_offset",
              "checkpoint_integrated": True, "available_in_sql": True},
    "clickhouse_native": {"sink": True, "transactional": False, "checkpoint_integrated": True,
                          "available_in_sql": True},
}
# The parameters of each operator that holds state which decide what its
# state means. A candidate that plans one of them otherwise reads the
# savepoint as another operator's.
STATE_PARAMS = {
    "source": ("topic", "schema_columns", "decimal_columns"),
    "watermarks": ("column", "out_of_order_ms", "idle_timeout_ms"),
    "windows": ("size_ms", "time_column", "group_keys", "aggregates", "allowed_lateness_ms"),
}


def capabilities(build):
    """Why `build` cannot run the supported shape, as reasons; [] when it can."""
    out = []
    if not build.submit_sql:
        out.append("%s was given no clink_submit_sql, the program that plans a SQL job and "
                   "submits it" % build.name)
    m = getattr(build, "manifest", None)
    if m is None:
        return out + ["%s's capability manifest is unavailable (%s)" % (
            build.name, build.identity["manifest_unavailable_because"])]
    if (m.get("build") or {}).get("sql") is not True:
        out.append("%s reports build.sql = %r: it was built without the SQL frontend" % (
            build.name, (m.get("build") or {}).get("sql")))
    records = {c.get("name"): c for c in m.get("connectors") or [] if isinstance(c, dict)}
    for name, wanted in sorted(CONNECTORS.items()):
        if name not in records:
            out.append("%s reports no %s connector" % (build.name, name))
            continue
        for k, v in sorted(wanted.items()):
            if records[name].get(k) != v:
                out.append("%s reports %s.%s = %r, the supported shape needs %r" % (
                    build.name, name, k, records[name].get(k), v))
    return out


REFUSED = re.compile(r"state-export: refused \((\w+)\)")


def _read(path, what):
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError as e:
        raise Usage("%s %s cannot be read: %s" % (what, path, e))


def _positions_arg(text, what):
    out = {}
    for item in [x for x in (text or "").split(",") if x.strip()]:
        p, sep, o = item.partition("=")
        if not sep or not p.strip().isdigit() or not o.strip().isdigit():
            raise Usage("%s must be partition=offset pairs separated by commas, not %r"
                        % (what, text))
        out[int(p)] = int(o)
    return out


def _text(positions):
    return {str(p): int(o) for p, o in sorted(positions.items(), key=lambda kv: int(kv[0]))}


def _ints(positions):
    return {int(p): int(o) for p, o in positions.items()}


class Subject:
    """What the caller says the job is: its SQL, its parallelism, its
    destination's definition, and the reference it selected."""

    def __init__(self, args, need_ddl=True):
        self.sql_path = os.path.abspath(args.sql)
        self.sql = _read(self.sql_path, "--sql")
        self.sql_sha256 = hashlib.sha256(self.sql).hexdigest()
        try:
            self.sql_text = self.sql.decode("utf-8")
        except UnicodeDecodeError:
            raise Usage("--sql %s is not UTF-8 text" % self.sql_path)
        self.parallelism = getattr(args, "parallelism", None)
        if self.parallelism is not None and self.parallelism < 1:
            raise Usage("--parallelism must be at least 1")
        ddl = getattr(args, "destination_ddl", None)
        self.ddl = _read(ddl, "--destination-ddl") if ddl else None
        if need_ddl and self.ddl is None:
            raise Usage("--destination-ddl is required: the destination table's CREATE TABLE "
                        "statement, which decides how each value is written")
        self.reference_cmd = shlex.split(args.reference_cmd) if getattr(
            args, "reference_cmd", None) else None
        self.reference_files = {}
        for p in getattr(args, "reference_file", None) or []:
            name = os.path.basename(p)
            if name in self.reference_files:
                raise Usage("--reference-file names two files called %s" % name)
            self.reference_files[name] = os.path.abspath(p)
            _read(p, "--reference-file")
        if self.reference_cmd and not self.reference_files:
            raise Usage("--reference-cmd needs --reference-file for each file that defines the "
                        "reference: the evidence binds the reference by those files' hashes")
        self.write_state = getattr(args, "write_reference_state", None)
        if self.write_state:
            self.write_state = os.path.abspath(self.write_state)
            if not self.reference_cmd:
                raise Usage("--write-reference-state needs --reference-cmd: the state is the "
                            "reference's own")
            if os.path.lexists(self.write_state):
                raise Usage("--write-reference-state %s already exists" % self.write_state)

    def reference_hashes(self):
        return {name: sha256_file(p) for name, p in sorted(self.reference_files.items())}


class SqlGate(Gate):
    """The gate, with what a SQL job adds: a build's plan, the reference, and
    runs narrowed to the check's own services."""

    def offline(self, argv):
        # A plan, a dataset command and the reference connect to nothing.
        return self.isolation.narrowed(())(argv)

    def cluster(self, build, root, reach=()):
        c = Cluster(build, self.isolation.wrap, root, self.limits, self.interrupted,
                    commands=self.commands, narrow=self.isolation.narrowed, reach=reach)
        return self.within_deadline(c)

    def plan(self, build, sql_path, parallelism):
        """(plan, "") from the build's own job graph for a SQL file, or
        (None, why). A build that prints more than one graph raises
        sqlplan.Unsupported."""
        if not build.submit_sql:
            return None, "%s has no clink_submit_sql" % build.name
        code, out, err = self.ended(
            "%s's clink_submit_sql, asked for its plan of the SQL," % build.name,
            self.run(build.name, [build.submit_sql, "--file", sql_path, "-p", str(parallelism)],
                     timeout_s=60))
        if code != 0:
            # A planner quotes the line it refuses, which may be the one that
            # holds a password.
            return None, "%s does not plan the SQL (exit %s): %s" % (
                build.name, code, sqlplan.redact((err or out).strip()[-900:]))
        try:
            return sqlplan.parse_plan(out), ""
        except sqlplan.PlanError as e:
            return None, "%s printed no job graph for the SQL: %s" % (build.name, e)

    def reference_state(self, subject, work, tag):
        """Has the reference write its own state at the savepoint of the
        request it has just answered. (path, sha256, "") or (None, None, why)."""
        req_path = os.path.join(work, "reference-%s-request.json" % tag)
        path = os.path.join(work, "reference-%s-state.json" % tag)
        code, out, err = self.run("reference", subject.reference_cmd + ["--state-at", req_path,
                                                                        path],
                                  timeout_s=600, env=self._reference_env())
        if code != 0 or not os.path.isfile(path):
            return None, None, "the reference wrote no state (exit %s): %s" % (
                code, (err or out).strip()[-700:])
        return path, sha256_file(path), ""

    @staticmethod
    def _reference_env():
        return {k: os.environ[k] for k in ("HOME", "LANG", "TMPDIR", "TZ", "PYTHONPATH")
                if k in os.environ}

    def reference(self, subject, req, work, tag):
        """(result, "") from the reference program the caller selected, or
        (None, why it gave none)."""
        if not subject.reference_cmd:
            return None, "no reference program was selected (--reference-cmd)"
        req_path = os.path.join(work, "reference-%s-request.json" % tag)
        res_path = os.path.join(work, "reference-%s-result.json" % tag)
        with open(req_path, "w") as f:
            json.dump(req, f, indent=1, sort_keys=True)
        env = self._reference_env()
        code, out, err = self.run("reference", subject.reference_cmd + [req_path, res_path],
                                  timeout_s=600, env=env)
        if code == 3:
            return None, "the reference refuses its input: %s" % (err or out).strip()[-700:]
        if code != 0:
            return None, "the reference program exited %s: %s" % (code, (err or out).strip()[-700:])
        try:
            return sqlcompare.load_result(res_path, req), ""
        except sqlcompare.ReferenceInvalid as e:
            return None, str(e)


def _limits(args):
    return Limits(args.run_timeout_s, args.max_rss_mib, args.max_output_mib)


def _sql_build(name, args):
    clink = getattr(args, name + "_clink")
    node = getattr(args, name + "_node")
    if not clink or not node:
        raise Usage("--%s-clink and --%s-node are required" % (name, name))
    return Build(name, clink, node, submit_sql=getattr(args, name + "_submit_sql"), sql=True)


def _history(args, log):
    """The history the caller declares the log to hold."""
    if getattr(args, "history_from_job_start", False) and getattr(args, "reference_state", None):
        raise Usage("--history-from-job-start and --reference-state are two different claims")
    if getattr(args, "history_from_job_start", False):
        return {"mode": "from-job-start", "from": _text(log.starts()), "state": None,
                "state_sha256": None}
    if getattr(args, "reference_state", None):
        want = getattr(args, "reference_state_sha256", None)
        if not want:
            raise Usage("--reference-state needs --reference-state-sha256: a reference state is "
                        "used only as the one whose hash was kept when it was verified")
        got = sha256_file(args.reference_state)
        if got != want:
            raise Usage("--reference-state %s hashes to %s, not the %s given"
                        % (args.reference_state, got, want))
        return {"mode": "reference-state", "from": _text(log.starts()),
                "state": STATE_FILE, "state_sha256": got}
    return {"mode": "none", "from": None, "state": None, "state_sha256": None}


def _participants(dataset):
    return [{"index": p.get("index"), "node": (p.get("operator") or {}).get("graph_id"),
             "subtask": (p.get("operator") or {}).get("subtask"), "sha256": p.get("sha256"),
             "rows": p.get("rows"), "backend": p.get("backend")}
            for p in dataset.get("participants") or []]


def _savepoint_faults(state, dataset, shape, log, to):
    """Why a savepoint is not one this contract restores, as three lists: what
    the contract does not support, what the evidence given does not hold
    (missing: nothing is established), and what contradicts the SQL or the
    log given (wrong: a failure)."""
    unsupported, missing, wrong = [], [], []
    if not state["complete"]:
        missing.append("the dataset is partial: a participant's state is missing")
    if state["backends"] != ["file"]:
        unsupported.append("the savepoint was written by the %s state backend%s; upgrade "
                           "validation supports the file backend" % (
                               ", ".join(state["backends"]) or "unknown",
                               "s" if len(state["backends"]) > 1 else ""))
    nodes = {}
    for p in _participants(dataset):
        nodes.setdefault(p["node"], set()).add(p["subtask"])
    other = sorted(n for n, subtasks in nodes.items() if subtasks != set(range(shape.parallelism)))
    if other:
        unsupported.append(
            "the savepoint holds participants for subtasks %s of %s, and the job is given "
            "parallelism %d: the savepoint was taken at another parallelism. Upgrade validation "
            "restores a savepoint at the parallelism it was taken at; validate the upgrade at "
            "that parallelism, and rescale as a separate step" % (
                sorted(nodes[other[0]]), ", ".join(other), shape.parallelism))
    sink_rows = sum(p["rows"] or 0 for p in _participants(dataset) if p["node"] == shape.sink.id)
    if sink_rows or state["sink_rows"]:
        unsupported.append(
            "the savepoint holds %d row(s) of sink state: state that names a destination cannot "
            "be relocated by rewriting the SQL's options, so this savepoint is not restored "
            "against a disposable destination" % max(sink_rows, state["sink_rows"]))
    if state["undecoded"]:
        unsupported.append("%d row(s) are outside the documented encodings, first: %s" % (
            len(state["undecoded"]), state["undecoded"][0]))
    ident = state["identity"]
    if ident is None:
        missing.append("the savepoint records no source identity, so nothing binds its offsets "
                       "to a log")
    elif ident != log.identity():
        wrong.append("the savepoint was taken from topic %s (id %s) on cluster %s, and the "
                     "retained log is topic %s (id %s) on cluster %s: a foreign log, or a topic "
                     "created again under the name, whose offsets name other records" % (
                         ident.get("topic"), ident.get("topic_id"), ident.get("cluster_id"),
                         log.topic, log.topic_id, log.cluster_id))
    if ident is not None and ident.get("topic") != shape.source.params.get("topic"):
        wrong.append("the savepoint was taken from topic %s and the SQL reads %s" % (
            ident.get("topic"), shape.source.params.get("topic")))
    for p in log.partitions:
        lo, hi = log.ranges[p]
        pos = state["positions"].get(str(p))
        if pos is None:
            # A source keeps a position for every partition it owns from the
            # moment it is assigned, so a partition without one was not read
            # by the job when the savepoint was taken.
            unsupported.append(
                "the savepoint records no position for partition %d of the topic: where a "
                "restored job begins reading it is decided by the consumer group's offsets or "
                "the source's reset policy, which a savepoint does not hold and a check does "
                "not reproduce. Upgrade validation restores a savepoint that places every "
                "partition of its topic" % p)
            continue
        if not lo <= pos <= to[p] <= hi:
            missing.append("partition %d: the savepoint is at offset %d and the continuation ends "
                           "at %d, which are not in order within the retained range [%d, %d): "
                           "the log does not hold the records the job would read next" % (
                               p, pos, to[p], lo, hi))
    extra = sorted(int(p) for p in state["positions"] if int(p) not in log.ranges)
    if extra:
        missing.append("the savepoint holds positions for partition(s) %s, which the retained "
                       "log does not have" % extra)
    if shape.kind == "windows" and not state["watermark_agreed"]:
        unsupported.append("the window's subtasks hold different watermarks (%s): which windows "
                           "were open then depends on which subtask holds each key" % json.dumps(
                               state["watermarks"], sort_keys=True))
    placed = {p: state["positions"].get(str(p)) for p in log.partitions}
    if all(o is not None for o in placed.values()) and not _continuation(log, placed, to):
        missing.append(EMPTY_CONTINUATION % (json.dumps(_text(placed), sort_keys=True),
                                             json.dumps(_text(to), sort_keys=True)))
    return unsupported, missing, wrong


EMPTY_CONTINUATION = (
    "the retained log holds no record from the savepoint's positions %s to the continuation's "
    "end %s: a restored job would be given nothing to read, so a check could not show that it "
    "goes on producing the expected results. Retain the topic past the savepoint, and end the "
    "continuation after it")


def _continuation(log, positions, to):
    """The number of records a continuation from `positions` to `to` holds."""
    return sum(1 for p in log.partitions for r in log.records[p]
               if positions[p] <= r.offset < to[p])


def _savepoint_positions(state, log):
    # Every partition is placed: _savepoint_faults refuses a savepoint that
    # leaves one out, and nothing stands in for a position it does not hold.
    return {p: state["positions"][str(p)] for p in log.partitions}


def _reference_request(kind, log_dir, parallelism, positions, watermark, to, history, root,
                       columns):
    h = {"mode": history["mode"], "from": history.get("from"), "state": None,
         "state_sha256": history.get("state_sha256")}
    if history.get("state"):
        h["state"] = os.path.join(root, history["state"])
    return sqlcompare.request(kind, log_dir, sha256_file(os.path.join(log_dir, retained_log.INDEX)),
                              parallelism, positions, watermark, to, h, columns)


# ---- writing an evidence set ----------------------------------------------------------

def _stage_inputs(staged, subject, log, history, args):
    """The caller's files, copied into a set being written."""
    with open(os.path.join(staged, "job.sql"), "wb") as f:
        f.write(subject.sql)
    with open(os.path.join(staged, "destination.sql"), "wb") as f:
        f.write(subject.ddl)
    shutil.copytree(log.directory, os.path.join(staged, "source"))
    os.makedirs(os.path.join(staged, "reference"))
    for name, path in sorted(subject.reference_files.items()):
        shutil.copyfile(path, os.path.join(staged, "reference", name))
    if history["state"]:
        shutil.copyfile(args.reference_state, os.path.join(staged, history["state"]))


def _finish_evidence(command, report, staged, out, subject, destination, builds, gate, plan,
                     shape, log, state, dataset, digest, positions, to, history, origin, job,
                     checkpoint, extra):
    """Checks the reference at the savepoint when one was selected, writes
    the index, publishes the set by one rename and says what it holds.
    Returns the command's exit status."""
    with open(os.path.join(staged, "plan.json"), "w") as f:
        f.write(plan.text.strip() + "\n")
    # The reference reads a scratch copy: nothing a program of the caller's
    # is handed is a file the set will hold.
    work = os.path.dirname(staged)
    scratch = os.path.join(work, "reference-source")
    shutil.copytree(os.path.join(staged, "source"), scratch)
    if history.get("state"):
        shutil.copyfile(os.path.join(staged, history["state"]), os.path.join(work, history["state"]))
    req = _reference_request(shape.kind, scratch, shape.parallelism, positions,
                             state["watermark"], to, history, work, None)
    ref, why = gate.reference(subject, req, work, "at-import")
    exercised = None
    if ref is None:
        verdict, detail = UNAVAILABLE, why
    else:
        verdict, detail, exercised = _judged_at_writing(ref, state, shape.document())
    checks = {"reference.savepoint": {"verdict": verdict, "detail": detail}}
    if exercised is not None:
        checks["restore.exercised"] = {"verdict": exercised[0], "detail": exercised[1]}
    # The reference's own state at the savepoint, for a later savepoint whose
    # log no longer reaches the job's start: written only at a savepoint the
    # reference has just been seen to equal.
    kept_state = None
    if subject.write_state:
        if shape.kind != "windows":
            kept_state = "not written: a record-wise job holds no state between records, so a " \
                         "later check needs only a log from its savepoint's positions"
        elif verdict != PASSED:
            kept_state = "not written: the savepoint was not seen to equal the reference's " \
                         "state (reference.savepoint: %s)" % verdict
        else:
            path, sha, why_not = gate.reference_state(subject, work, "at-import")
            if path is None:
                kept_state = "not written: %s" % why_not
            else:
                shutil.copyfile(path, subject.write_state)
                kept_state = "%s, sha256 %s, at positions %s" % (
                    subject.write_state, sha, json.dumps(_text(positions), sort_keys=True))
                checks["reference.state"] = {"sha256": sha, "positions": _text(positions)}
    src = dict(log.identity(), isolation_level=log.isolation_level,
               log_sha256=sha256_file(os.path.join(staged, "source", retained_log.INDEX)),
               savepoint=_text(positions), to=_text(to),
               history_records=sum(1 for p in log.partitions for r in log.records[p]
                                   if r.offset < positions[p]),
               continuation_records=_continuation(log, positions, to))
    doc = {
        "kind": "sql",
        "definition": {
            "format": DEFINITION_FORMAT, "version": DEFINITION_VERSION,
            "sql": {"file": "job.sql", "sha256": subject.sql_sha256},
            "parallelism": shape.parallelism,
            "destination": {"file": "destination.sql",
                            "sha256": hashlib.sha256(subject.ddl).hexdigest(),
                            "table": destination.table},
            "reference": {"files": subject.reference_hashes()},
            "history": history,
        },
        "baseline": builds["baseline"],
        "tools": builds["tools"],
        "isolation": isolation_state(gate.isolation),
        "plan": {"file": "plan.json", "sha256": sha256_file(os.path.join(staged, "plan.json")),
                 "document": shape.document()},
        "checkpoint": {"job": job, "id": checkpoint, "dataset_digest": digest, "origin": origin,
                       "backend": "file", "participants": _participants(dataset),
                       "state": {"watermark": state["watermark"], "progress": state["progress"],
                                 "open_windows": len(state["windows"]),
                                 "timers": len(state["timers"]), "entries": state["entries"]}},
        "source": src,
        "recorded_checks": checks,
    }
    doc.update(extra)
    set_digest = evidence.write_index(staged, doc, version=SQL_EVIDENCE_VERSION)
    os.rename(staged, out)
    report.set("record.reference.savepoint", verdict, detail)
    cp = doc["checkpoint"]
    report.set("evidence.written", PASSED,
               "%s, digest %s: job %s checkpoint %s (%s), %d participant(s), positions %s, "
               "watermark %s, %d open window(s); continuation to %s, %d record(s); history %s, "
               "%d record(s)" % (out, set_digest, cp["job"], cp["id"], origin,
                                 len(cp["participants"]), json.dumps(src["savepoint"], sort_keys=True),
                                 cp["state"]["watermark"], cp["state"]["open_windows"],
                                 json.dumps(src["to"], sort_keys=True), src["continuation_records"],
                                 history["mode"], src["history_records"]))
    report.facts["evidence"] = {"path": out, "digest": set_digest}
    print("%s: evidence %s" % (command, out))
    print("  digest %s" % set_digest)
    print("  savepoint: job %s checkpoint %s, %d participant(s), positions %s, watermark %s, "
          "%d open window(s)" % (cp["job"], cp["id"], len(cp["participants"]),
                                 json.dumps(src["savepoint"], sort_keys=True),
                                 cp["state"]["watermark"], cp["state"]["open_windows"]))
    print("  continuation: to %s, %d record(s); history: %s, %d record(s)" % (
        json.dumps(src["to"], sort_keys=True), src["continuation_records"], history["mode"],
        src["history_records"]))
    print("  reference.savepoint: %s (%s)" % (verdict, detail))
    open_ = [] if verdict in (PASSED, FAILED) else ["reference.savepoint"]
    if exercised is not None:
        report.set("record.restore.exercised", exercised[0], exercised[1])
        print("  restore.exercised: %s (%s)" % exercised)
        if exercised[0] != PASSED:
            open_.append("restore.exercised")
    if kept_state:
        print("  reference state: %s" % kept_state)
        report.facts["reference_state"] = kept_state
    if open_:
        # The exit status of a command that writes a set is whether the set
        # was written, and says nothing a check says.
        print("  note: exit status 0 says this set was written whole, and nothing else: %s %s "
              "not established here, and a check of this set will say the same" % (
                  " and ".join(open_), "is" if len(open_) == 1 else "are"))
    return EXIT_FAIL if verdict == FAILED else EXIT_PASS


def _judged_at_writing(ref, state, plan_doc):
    """What is said of a set as it is written: the savepoint against the
    reference, and what the continuation retained will not establish, which
    is said now, while the topic may still be retained further. The two are
    judged apart, so that a result that does not say the second leaves the
    first as it came out. (verdict, detail, (verdict, detail))."""
    try:
        verdict, detail, _ = sqlcompare.savepoint_verdict(ref, state, plan_doc)
    except sqlcompare.ReferenceInvalid as e:
        verdict, detail = UNAVAILABLE, str(e)
    try:
        exercised = sqlcompare.exercised_verdict(ref, plan_doc)[:2]
    except sqlcompare.ReferenceInvalid as e:
        exercised = (UNAVAILABLE, str(e))
    return verdict, detail, exercised


def _told_its_position(queries, topic, positions):
    """The partitions whose savepoint position the source was told by the
    log itself: it asked where the partition starts (a ListOffsets for the
    earliest offset) and the answer was the savepoint's own offset. Beginning
    there then shows nothing of where the position came from."""
    told = {}
    for q in queries:
        if q.get("topic") == topic and q.get("timestamp") == -2:
            told.setdefault(q.get("partition"), set()).add(q.get("offset"))
    return sorted(p for p in positions if positions[p] in told.get(p, ()))


def _own_error(report, e):
    """An error of the workflow's own, recorded without what a script's
    options hold of a secret."""
    return own_error(report, e, sqlplan.redact)


class NotMade(Exception):
    """Why an evidence set was not written: the verdict and the reason."""

    def __init__(self, verdict, why):
        super().__init__(why)
        self.verdict, self.why = verdict, why


WRITTEN = (("evidence.written", "the evidence set was written whole, from a savepoint this "
                                "contract restores"),)


def _prepare(gate, report, builds):
    """Isolation, identities and capabilities, common to import and record."""
    report.facts["isolation"] = isolation_state(gate.isolation)
    if gate.isolation.state != "enforced":
        raise NotMade(UNAVAILABLE, "isolation is %s: %s; nothing ran" % (
            gate.isolation.state, gate.isolation.detail))
    proven, how = gate.isolation.prove_narrowing()
    report.facts["isolation"]["narrowing"] = how
    if not proven:
        raise NotMade(UNAVAILABLE, "a run cannot be narrowed to the check's own services: %s; "
                      "nothing ran" % how)
    # A build says what it is with no network at all, loopback included.
    ids = {name: b.measure(gate.isolation.narrowed(())) for name, b in builds.items()}
    report.facts["builds"] = ids
    unmet = capabilities(builds["baseline"])
    if unmet:
        raise NotMade(UNSUPPORTED, "the baseline cannot run a SQL job of the supported shape: %s"
                      % "; ".join(unmet))
    return ids


_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+._\-]*://")
_HOST = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._\-]*[A-Za-z0-9])?\.?$")
_PORT = re.compile(r"^[0-9]{1,5}$")


def endpoint(text, default_port):
    """`text` as the host and port a client connects to, "host:port" with an
    IPv6 address in brackets, or None when it is not a form this check
    reads. A form read otherwise by a build would be probed as one address
    and connected to as another, so it is never guessed at: a security
    protocol before `://` is dropped, as a Kafka client drops it, and what is
    left must be a name or an IPv4 address with an optional port, or a
    bracketed IPv6 address with one."""
    item = _SCHEME.sub("", (text or "").strip(), count=1)
    port = str(default_port)
    if item.startswith("["):
        host, sep, rest = item[1:].partition("]")
        if not sep or (rest and not rest.startswith(":")):
            return None
        port = rest[1:] if rest else port
        try:
            if ipaddress.ip_address(host).version != 6:
                return None
        except ValueError:
            return None
        host = "[%s]" % host
    else:
        host, sep, rest = item.partition(":")
        port = rest if sep else port
        if not _HOST.match(host):
            return None
    if not _PORT.match(port) or not 0 < int(port) < 65536:
        return None
    return "%s:%d" % (host, int(port))


def run_environment():
    """The environment a build's process is started with in a run, the
    check's own password variable aside: what an option written as
    env://NAME is read from there."""
    return {k: os.environ[k] for k in PASSED_ENV if k in os.environ}


def _as_a_run_reads(value, environment):
    """(an option's value as a run reads it, None), or (None, the variable
    it is read from and a run's environment does not hold)."""
    if value and value.startswith("env://"):
        name = value[len("env://"):]
        return (environment[name], None) if name in environment else (None, name)
    return value, None


def own_endpoints(shapes, environment=None):
    """The endpoints the SQL as given names, read from each build's plan:
    ({"host:port": what it is}, [what is not written as one], {what a run
    could not even name: why}). The native sink reads an option written as
    env://NAME from its process's environment and refuses to start without
    it, so a destination named by a variable a run's environment does not
    hold is one a run cannot name, whatever it is."""
    environment = run_environment() if environment is None else environment
    out, unread, unnamed = {}, [], {}
    for shape in shapes:
        e = shape.endpoints()
        brokers = [x.strip() for x in (e["source"]["brokers"] or "").split(",") if x.strip()]
        if not brokers:
            unread.append("the source names no broker")
        for item in brokers:
            at = endpoint(item, 9092)
            if at is None:
                unread.append("the source's broker %r" % item)
            else:
                out[at] = "the source's broker"
        host, lacks_host = _as_a_run_reads(e["sink"]["host"], environment)
        port, lacks_port = _as_a_run_reads(e["sink"]["port"], environment)
        lacking = [n for n in (lacks_host, lacks_port) if n]
        if lacking:
            unnamed["the destination's server (host %s, port %s)" % (
                e["sink"]["host"] or "by default", e["sink"]["port"] or "by default")] = (
                    "named by %s, which a run's environment does not hold" % " and ".join(lacking))
            continue
        host, port = host or "localhost", port or "9000"
        try:
            if ipaddress.ip_address(host).version == 6:
                host = "[%s]" % host
        except ValueError:
            pass
        at = endpoint("%s:%s" % (host, port), 9000) if "://" not in host else None
        if at is None:
            unread.append("the destination's server %r port %r" % (e["sink"]["host"],
                                                                   e["sink"]["port"]))
        else:
            out[at] = "the destination's server"
    return out, sorted(set(unread)), unnamed


def endpoint_faults(isolation, shapes, ports, server):
    """Proves, before a build's cluster starts, that a run cannot reach what
    the SQL as given names. Returns (the endpoints a run can reach, those
    whose reach is not established, {endpoint: outcome}); a cluster starts
    only when both lists are empty.

    An endpoint counts as out of reach only for an outcome the boundary
    itself gives: a connection denied before a packet leaves (DENIED), a
    name that does not resolve under the same wrap a build runs under, or,
    on a loopback address, a connection refused because nothing listens
    there. The first two cannot change while the runs last. The third can
    only by a process of the check's own taking the port, which is not the
    system the SQL names. Nothing is exempt: a server the caller names as
    disposable is still the SQL's own destination if the SQL names it, and
    a build that ignored the relocation would write there.

    A destination whose host or port is read from a variable (env://NAME)
    that a run's environment does not hold is one a run cannot name at all:
    its outcome says so, and nothing is probed for it.

    Before this is asked, a build's programs have run only to say what they
    are and to print a plan, each under the full denial (narrowed(()): no
    connection at all under sandbox-exec, the namespace's own loopback
    otherwise), and script() has refused any statement that would have a
    build's planner connect to a table."""
    named, unread, unnamed = own_endpoints(shapes)
    seen = isolation.reach(isolation.narrowed(ports), sorted(named))
    reachable, outcomes = [], dict(unnamed)
    undecided = ["%s is not written as a host and a port this check reads (host:port, or "
                 "[address]:port for IPv6), so whether a restored run can reach it is not "
                 "established" % u for u in unread]
    for at, what in sorted(named.items()):
        outcome, address = seen.get(at, ("not tried", "-"))
        outcomes[at] = outcome
        if outcome in DENIED or outcome == "unresolvable":
            continue
        if outcome == "ECONNREFUSED" and clickhouse.is_loopback(address):
            continue  # nothing listens there where a run can look
        if outcome == "connected":
            why = ("%s %s can be reached from a restored run: a check runs only where the job's "
                   "own endpoints cannot be reached, so that a build that ignored the relocation "
                   "could still write nothing there" % (what, at))
            if (server is not None and not server.started_here and clickhouse.is_loopback(address)
                    and int(at.rpartition(":")[2]) == server.native_port):
                why += ("; it is the server --clickhouse-endpoint names, and a disposable server "
                        "is one the job's own SQL does not name: have one started for the check "
                        "(--clickhouse-server), or name another")
            reachable.append(why)
        else:
            undecided.append("whether %s %s can be reached from a restored run is not "
                             "established (%s)" % (what, at, outcome))
    return reachable, undecided, outcomes


def _unreachable(gate, shapes, ports, server):
    reachable, undecided, _ = endpoint_faults(gate.isolation, shapes, ports, server)
    if reachable:
        raise NotMade(FAILED, "; ".join(reachable + undecided))
    if undecided:
        raise NotMade(UNAVAILABLE, "; ".join(undecided) + "; nothing ran")


def _bind(gate, subject, baseline, destination):
    """The baseline's plan for the SQL and its supported shape. The script
    is seen to be one job before a build reads it."""
    try:
        sqlplan.script(subject.sql_text)
        plan, why = gate.plan(baseline, subject.sql_path, subject.parallelism)
        if plan is None:
            raise NotMade(FAILED, why)
        shape = sqlplan.classify(plan, subject.parallelism)
    except sqlplan.Unsupported as e:
        raise NotMade(UNSUPPORTED, str(e))
    if destination.table != shape.sink.params.get("table"):
        raise NotMade(FAILED, "the destination's definition creates the table %s and the SQL "
                      "writes to %s" % (destination.table, shape.sink.params.get("table")))
    return plan, shape


def _load_log(path):
    try:
        return retained_log.load(os.path.abspath(path))
    except retained_log.LogUnsupported as e:
        raise NotMade(UNSUPPORTED, "the source log: %s" % e)
    except retained_log.LogInvalid as e:
        raise NotMade(FAILED, "the source log is not usable: %s" % e)


def _making(command, args, interrupted, isolation, need_services):
    """What import and record share: the caller's inputs read, and the
    report every outcome is written to."""
    subject = Subject(args)
    if subject.parallelism is None:
        raise Usage("--parallelism is required: the parallelism the savepoint is taken at")
    out = _fresh(args.out, "--out")
    work = _fresh(args.work or out + ".work", "--work")
    builds = {"baseline": _sql_build("baseline", args),
              "tools": Build("tools", args.tools_clink, tools=True)}
    gate = SqlGate(isolation, _limits(args), interrupted, args.timeout_s)
    services = Services(args, gate, work) if need_services else None
    os.makedirs(work)
    report = Report(command, WRITTEN, (), SCOPE)
    report.facts["limits"] = dict(gate.limits.document(), timeout_s=args.timeout_s)
    report.facts["artifacts"] = {"root": work}
    return subject, out, work, builds, gate, services, report


def _made(command, body, gate, services, report, work):
    """Runs `body`, and turns every way it can end into the command's exit
    status and the report's verdict. Bad usage is neither: it writes no
    report, so none can say another thing than the exit status does."""
    usage = False
    try:
        try:
            code = body()
        except NotMade as e:
            report.set("evidence.written", e.verdict, e.why)
            print("%s: %s: %s" % (command, {FAILED: "failed", UNSUPPORTED: "unsupported",
                                            UNAVAILABLE: "not established"}[e.verdict], e.why))
            code = EXIT_FAIL if e.verdict == FAILED else EXIT_NOT_ESTABLISHED
        except RunStopped as e:
            # As in a check: a process that exits unexpectedly failed, and a
            # limit or an interrupt leaves the outcome not established.
            verdict = FAILED if e.kind == "crash" else UNAVAILABLE
            report.set("evidence.written", verdict, "stopped (%s): %s" % (e.kind, e.detail))
            print("%s: stopped (%s): %s" % (command, e.kind, e.detail))
            code = EXIT_FAIL if verdict == FAILED else EXIT_NOT_ESTABLISHED
        except clickhouse.Unsupported as e:
            report.set("evidence.written", UNSUPPORTED, str(e))
            print("%s: unsupported: %s" % (command, e))
            code = EXIT_NOT_ESTABLISHED
        except clickhouse.ClickHouseError as e:
            report.set("evidence.written", UNAVAILABLE, "the disposable destination: %s" % e)
            print("%s: not established: the disposable destination: %s" % (command, e))
            code = EXIT_NOT_ESTABLISHED
        except Usage:
            usage = True
            raise
        except Exception as e:  # noqa: BLE001 - reported, and never read as a verdict
            why = _own_error(report, e)
            report.set("evidence.written", UNAVAILABLE, why)
            print("%s: not established: %s" % (command, why))
            code = EXIT_NOT_ESTABLISHED
    finally:
        if services is not None:
            services.stop()
        if not usage:
            report.fill_unavailable("not reached")
            report.facts["commands"] = gate.commands
            report.write(os.path.join(work, "%s.json" % command),
                         os.path.join(work, "%s.txt" % command))
    return code


def _to(args, log):
    to = dict(log.ends())
    given = _positions_arg(getattr(args, "continue_to", None), "--continue-to")
    for p, o in given.items():
        if p not in to:
            raise Usage("--continue-to names partition %d, which the log does not have" % p)
        to[p] = o
    return to


# ---- import -----------------------------------------------------------------------------

def _destination(subject):
    try:
        return clickhouse.Destination(subject.ddl.decode("utf-8"))
    except UnicodeDecodeError:
        raise NotMade(FAILED, "the destination's definition is not UTF-8 text")
    except clickhouse.Unsupported as e:
        raise NotMade(UNSUPPORTED, str(e))


def _export(gate, tools, checkpoints, job, checkpoint, out):
    """Keeps one completed checkpoint whole. The supported sink is the
    ClickHouse native sink, which stages nothing at a barrier, so no
    transaction can be in doubt at the checkpoint: said to the exporter,
    which records it in the dataset. Returns the dataset's digest."""
    code, o, e = gate.state_export(tools, "--checkpoint-dir=%s" % checkpoints,
                                   "--job=%d" % job, "--checkpoint=%d" % checkpoint,
                                   "--commit-confirmation=no", "--out=%s" % out)
    digest = next((line.split()[-1] for line in (o + e).split("\n")
                   if line.strip().startswith("digest ")), None)
    if code != 0 or digest is None:
        verdict, what = export_refusal(code, e or o)
        raise NotMade(verdict, "checkpoint %d of job %d in %s was not kept whole: %s "
                      "(state-export exit %s): %s" % (checkpoint, job, checkpoints, what, code,
                                                      (e or o).strip()[-1200:]))
    return digest


def export_refusal(code, text):
    """What an exporter's refusal says of the evidence: (verdict, in a few
    words). A snapshot that is there and does not verify is damaged evidence,
    a failure. A checkpoint or a participant's snapshot that is not there is
    missing evidence, and so is a collection that retention overtook: nothing
    is established, and nothing is put in its place."""
    kind = REFUSED.search(text or "")
    kind = kind.group(1) if code == 1 and kind else None
    if kind == "incomplete" and any(w in text for w in ("corrupt snapshot", "incomplete snapshot")):
        return FAILED, "a snapshot of it is damaged"
    if kind == "unsupported":
        return UNSUPPORTED, "the exporter does not read part of it"
    return UNAVAILABLE, {
        "missing": "it has no completion marker: it never completed, or retention removed it",
        "incomplete": "a participant's snapshot is not there",
        "changed": "it changed while it was collected: retention or the job moved on",
        "bound": "it is past a bound of the exporter",
        "timeout": "the exporter ran out of time",
    }.get(kind, "the exporter did not keep it")


def _kept_state(gate, tools, dataset_dir, digest, shape, log, to):
    """The kept savepoint, decoded and judged against the contract."""
    try:
        state, dataset = _decode(gate, tools, dataset_dir, digest, shape.document())
    except sqlstate.StateUnsupported as ex:
        raise NotMade(UNSUPPORTED, str(ex))
    except (RuntimeError, ValueError, OSError) as ex:
        raise NotMade(FAILED, "the savepoint cannot be read as this job's state: %s" % ex)
    unsupported, missing, wrong = _savepoint_faults(state, dataset, shape, log, to)
    if wrong:
        raise NotMade(FAILED, "the savepoint is not one this SQL and this log restore: %s"
                      % "; ".join(wrong + missing + unsupported))
    if unsupported:
        raise NotMade(UNSUPPORTED, "the savepoint is outside what upgrade validation restores: %s"
                      % "; ".join(unsupported + missing))
    if missing:
        raise NotMade(UNAVAILABLE, "the evidence given does not hold what this savepoint needs: %s"
                      % "; ".join(missing))
    return state, dataset


def import_(args, isolation, interrupted):
    subject, out, work, builds, gate, _, report = _making("import", args, interrupted, isolation,
                                                         False)

    def body():
        destination = _destination(subject)
        ids = _prepare(gate, report, builds)
        plan, shape = _bind(gate, subject, builds["baseline"], destination)
        log = _load_log(args.source_log)
        to = _to(args, log)
        history = _history(args, log)
        staged = os.path.join(work, "evidence")
        os.makedirs(staged)
        _stage_inputs(staged, subject, log, history, args)
        digest = _export(gate, builds["tools"], os.path.abspath(args.checkpoint_dir), args.job,
                         args.checkpoint, os.path.join(staged, "checkpoint"))
        state, dataset = _kept_state(gate, builds["tools"], os.path.join(staged, "checkpoint"),
                                     digest, shape, log, to)
        return _finish_evidence(
            "import", report, staged, out, subject, destination, ids, gate, plan, shape, log,
            state, dataset, digest, _savepoint_positions(state, log), to, history, "imported",
            args.job, args.checkpoint,
            {"imported_from": {"checkpoint_dir": os.path.abspath(args.checkpoint_dir)}})

    return _made("import", body, gate, None, report, work)


# ---- the services a run needs ---------------------------------------------------------

class Services:
    """The disposable ClickHouse server of one command."""

    def __init__(self, args, gate, root):
        self.gate, self.root = gate, root
        self.server = None
        self.databases = []
        a = self.args = args
        if a.clickhouse_server and a.clickhouse_endpoint:
            raise Usage("--clickhouse-server and --clickhouse-endpoint are two ways to name one "
                        "server; give one")
        if not a.clickhouse_server and not a.clickhouse_endpoint:
            raise Usage("a disposable ClickHouse server is needed: --clickhouse-server=<binary> "
                        "to have one started for the run, or --clickhouse-endpoint for one "
                        "already running on loopback")
        if a.clickhouse_server:
            self.binary = os.path.abspath(a.clickhouse_server)
            if not os.path.isfile(self.binary) or not os.access(self.binary, os.X_OK):
                raise Usage("--clickhouse-server %s is not an executable file" % self.binary)
        else:
            host, sep, port = a.clickhouse_endpoint.rpartition(":")
            if not sep or not port.isdigit() or not a.clickhouse_http_port:
                raise Usage("--clickhouse-endpoint is host:port of the native protocol, with "
                            "--clickhouse-http-port for the HTTP one")
            self.endpoint = (host.strip("[]"), int(port))
            if not clickhouse.is_loopback(self.endpoint[0]):
                raise Usage("--clickhouse-endpoint %s is not a loopback address: a check writes "
                            "only to a disposable server on this host" % a.clickhouse_endpoint)

    def start(self):
        a = self.args
        if a.clickhouse_server:
            password = secrets.token_hex(16)

            def check():
                if self.gate.interrupted():
                    raise RunStopped("interrupted", self.gate.interrupted())
                if time.monotonic() > self.gate.deadline:
                    raise RunStopped("timeout", "the command passed its time limit while the "
                                     "ClickHouse server started")
            self.server = clickhouse.start(self.binary, os.path.join(self.root, "clickhouse"),
                                           self.gate.isolation.narrowed(()), password,
                                           (free_port(), free_port()), check, self.gate.commands)
        else:
            password = os.environ.get(a.clickhouse_password_env, "")
            self.server = clickhouse.Server(self.endpoint[0], a.clickhouse_http_port,
                                            self.endpoint[1], a.clickhouse_user, password)
            if not self.server.ping():
                raise clickhouse.ClickHouseError(
                    "the ClickHouse server at %s (HTTP port %d) does not answer as user %s with "
                    "the password in %s" % (a.clickhouse_endpoint, a.clickhouse_http_port,
                                            a.clickhouse_user, a.clickhouse_password_env))
        return self.server

    def database(self, name, destination):
        db = "upgrade_%s_%s" % (name, secrets.token_hex(5))
        return db, clickhouse.create(self.server, destination, db, made=self.databases)

    def sink(self, database):
        s = self.server
        return {"host": s.host, "port": s.native_port, "database": database, "user": s.user,
                "password": "env://" + clickhouse.PASSWORD_ENV}

    def stop(self):
        if self.server is None:
            return
        for db in self.databases:
            clickhouse.drop(self.server, db)
        self.server.stop()
        if self.server.started_here:
            # What is kept of the server is its logs and its configuration:
            # not its data, and not the file that held its password's hash.
            shutil.rmtree(os.path.join(self.root, "clickhouse", "data"), ignore_errors=True)
            try:
                os.remove(os.path.join(self.root, "clickhouse", "users.xml"))
            except OSError:
                pass


def _replica(log, to, holds):
    parts = []
    for p in log.partitions:
        recs = [Record(r.offset, r.timestamp if r.timestamp is not None else -1, r.ts_type, r.key,
                       r.value, r.headers) for r in log.records[p] if r.offset < to[p]]
        parts.append(Partition(p, log.ranges[p][0], to[p], recs))
    rep = Replica(log.cluster_id, [Topic(log.topic, log.topic_id, parts)])
    rep.start()
    rep.hold(log.topic, holds)
    return rep


def _last(log, p, start, end):
    """The offset after the last record of partition p in [start, end), or
    `start` when it holds none: where a source that read them all stands."""
    offsets = [r.offset for r in log.records[p] if start <= r.offset < end]
    return offsets[-1] + 1 if offsets else start


def _datasets(doc, out=None):
    """Every (namespace, name) a job's lineage names, wherever it appears."""
    out = set() if out is None else out
    if isinstance(doc, dict):
        if isinstance(doc.get("namespace"), str) and "://" in doc["namespace"]:
            out.add((doc["namespace"], str(doc.get("name"))))
        for v in doc.values():
            _datasets(v, out)
    elif isinstance(doc, list):
        for v in doc:
            _datasets(v, out)
    return out


def _lineage(doc, brokers, topic, sink, table):
    """(the datasets the running job's own record of its external systems
    names, those that are not the check's replica or its destination), from
    the lineage document the Coordinator gave for the job. The Coordinator
    derives it from the graph it holds for the job, so it is read once. The
    first is None when the build keeps no such record."""
    named = _datasets(doc) if doc is not None else set()
    if not named:
        return None, []
    allowed = {("kafka://" + brokers, topic),
               ("clickhouse://%s:%s" % (sink["host"], sink["port"]),
                "%s.%s" % (sink["database"], table))}
    return (sorted("%s %s" % d for d in named),
            ["the job names %s %s, which is not the check's replica or its destination" % d
             for d in sorted(named - allowed)])


def _one_job(cluster, jobs):
    """Why a submission is not one job that the Coordinator holds alone, as
    faults; [] when it is. A script that started a second job would have it
    run unexamined beside the one a check follows."""
    if len(jobs) > 1:
        return ["the submission started %d jobs (ids %s), and a check restores and examines "
                "one" % (len(jobs), ", ".join(str(j) for j in jobs))]
    held = cluster.jobs()
    if held is None:
        return ["the Coordinator did not list its jobs, so that the job submitted is the only "
                "one it runs is not established"]
    if held != jobs:
        return ["the Coordinator holds the jobs %s after a submission that returned %s: a job "
                "runs that the check did not start and does not examine" % (held, jobs)]
    return []


def _unserved(stats):
    """What a job asked of its source's cluster that the replica does not
    answer, as a reason, or "". The replica says which requests it serves,
    so a client that asks for another is one the replica does not stand in
    for, and what it would have done against a broker is not known."""
    asked = list(stats.get("unserved") or []) + list(stats.get("errors") or [])
    if not asked:
        return ""
    return ("the job's source sent the replica %d request(s) it does not serve, first %s: the "
            "replica stands in for a broker only for the requests it answers, so how this build "
            "reads its source is outside what a check reproduces" % (len(asked), asked[0]))


def _graph_faults(cluster, job, plan):
    """How the running job's operators differ from the plan the build printed."""
    doc = cluster.graph(job)
    nodes = (doc or {}).get("nodes")
    if not isinstance(nodes, list):
        return ["the Coordinator reports no graph for the job"]
    running = {n.get("id"): (n.get("op_type"), n.get("parallelism")) for n in nodes}
    planned = {o.id: (o.type, o.parallelism) for o in plan.ops}
    out = []
    for node in sorted(set(running) | set(planned)):
        if running.get(node) != planned.get(node):
            out.append("operator %s runs as %s and was planned as %s" % (
                node, running.get(node), planned.get(node)))
    return out


def _wait_fetched(cluster, job, replica, log):
    """Waits until every partition has been asked for, or the job has failed.
    Returns the job's failure, or None."""
    def ready():
        done = cluster.finished(job)
        if done is not None and not done[0]:
            return ("failed", done[1])
        f = replica.stats()["fetch"]
        if all("%s/%d" % (log.topic, p) in f for p in log.partitions):
            return ("ready", None)
        return None
    state, why = cluster.wait(ready, "the job's sources to ask for every partition")
    return why if state == "failed" else None


def _wait_delivered(cluster, job, replica, log, expected):
    def ready():
        done = cluster.finished(job)
        if done is not None and not done[0]:
            return ("failed", done[1])
        f = replica.stats()["fetch"]
        for p in log.partitions:
            got = (f.get("%s/%d" % (log.topic, p)) or {}).get("delivered_to")
            if expected[p][1] and (got or 0) < expected[p][0]:
                return None
        return ("ready", None)
    state, why = cluster.wait(ready, "the replica to deliver the continuation")
    return why if state == "failed" else None


class Run:
    """One build's restored execution, and what it left to compare."""

    def __init__(self, name):
        self.name = name
        self.rows = None          # the destination's rows after the continuation
        self.final = None         # the final logical state
        self.plan_doc = None
        self.replica = None
        self.relocation = []      # faults found in the running job
        self.lineage = None       # the namespaces the running job named
        self.cluster = self.job = None
        self.started = False


def _decode(gate, tools, dataset_dir, digest, plan_doc):
    with open(os.path.join(dataset_dir, "dataset.json")) as f:
        dataset = json.load(f)
    return sqlstate.decode(gate.catalog(tools, dataset_dir, digest), dataset, plan_doc), dataset


def _savepoint_state(gate, tools, cluster, job, out_dir, plan_doc):
    """Takes a savepoint, exports it, decodes it. (state, id, digest, why)."""
    sp, text = cluster.savepoint(job)
    if sp is None:
        done = cluster.finished(job)
        return None, None, None, ("the job failed before its savepoint: %s" % done[1]
                                  if done is not None and not done[0]
                                  else "the job took no savepoint: %s" % text[-800:])
    ok, digest, text = gate.export(tools, cluster.checkpoints, job, sp, out_dir)
    if not ok:
        return None, sp, None, "savepoint %d did not export as a complete dataset: %s" % (
            sp, text[-800:])
    try:
        state, dataset = _decode(gate, tools, out_dir, digest, plan_doc)
    except (sqlstate.StateUnsupported, RuntimeError, ValueError, OSError) as e:
        return None, sp, digest, "savepoint %d cannot be read as this job's state: %s" % (sp, e)
    state["sink_participant_rows"] = sum(
        p["rows"] or 0 for p in _participants(dataset)
        if p["node"] in {o["node"] for o in plan_doc["operators"] if o["type"].endswith("_sink")})
    return state, sp, digest, ""


def _holders_faults(ev_state, state, ev_plan, plan_doc):
    """Every operator that holds state in the evidence must hold it in the
    restored job under the same identity."""
    out = []
    for role, op in sorted(ev_plan["state_holders"].items()):
        if op != plan_doc["state_holders"].get(role):
            out.append("the %s state is kept under operator %s in the evidence and this build "
                       "plans %s for it" % (role, op, plan_doc["state_holders"].get(role)))
        if ev_state["holders"].get(role) and state["holders"].get(role) != ev_state["holders"][role]:
            out.append("the %s state is held by operator(s) %s after the restore, %s in the "
                       "evidence" % (role, ",".join(state["holders"].get(role) or ["none"]),
                                     ",".join(ev_state["holders"][role])))
    return out


def _restored(build, ctx, report, run):
    """Restores `build` and proves it, with the continuation still held.
    Returns the job, or None with the verdicts set."""
    name, ev, gate = build.name, ctx["evidence"], ctx["gate"]
    cp = ev.doc["checkpoint"]
    root = os.path.join(ctx["work"], name)
    os.makedirs(root)
    restore_root = os.path.join(root, "restore")
    shutil.copytree(os.path.join(ctx["dataset"], "checkpoint"), restore_root, symlinks=True)
    restore = (os.path.join(restore_root, "_jobs", str(cp["job"])), cp["id"])
    replica = run.replica
    sink = ctx["services"].sink(run.database)
    c = gate.cluster(build, os.path.join(root, "cluster"),
                     reach=(replica.port, ctx["services"].server.native_port))
    c.env[clickhouse.PASSWORD_ENV] = ctx["services"].server.password
    c.slots = max(16, 8 * ev.parallelism)
    run.cluster = c

    def fail(why, **details):
        report.set("restore." + name, FAILED, why, replica=replica.stats(), **details)
        report.set("recovery." + name, UNAVAILABLE, "the restore was not established")
        return None

    c.start()
    ok, jobs, text = c.submit_sql(run.sql_path, JOB_NAME, ev.parallelism, restore=restore)
    text = sqlplan.redact(text)
    if not ok and len(jobs) < 2:
        return fail("the %s refused to restore checkpoint %d before running anything: %s" % (
            name, cp["id"], text[-1200:]), submission=text[-4000:])
    job = jobs[0]
    run.job, run.started = job, True
    lineage = c.lineage(job)
    for name_, doc_ in (("lineage.json", lineage), ("graph.json", c.graph(job))):
        with open(os.path.join(root, name_), "w") as f:
            json.dump(doc_, f, indent=1, sort_keys=True)
    record = c.job(job)
    run.lineage, foreign = _lineage(lineage, replica.bootstrap, ev.log.topic, sink, ev.table)
    foreign = _one_job(c, jobs) + foreign
    if foreign:
        run.relocation += foreign
        for j in c.jobs() or jobs:
            c.cancel(j)
        report.set("restore." + name, UNAVAILABLE, "the job was cancelled: " + "; ".join(foreign))
        report.set("recovery." + name, UNAVAILABLE, "the job was cancelled")
        return None
    if record is None:
        # No answer is not the answer "started fresh".
        report.set("restore." + name, UNAVAILABLE,
                   "the Coordinator gave no record of job %d, so whether the %s restored "
                   "checkpoint %d is not established" % (job, name, cp["id"]))
        report.set("recovery." + name, UNAVAILABLE, "the restore was not established")
        return None
    named = (record.get("restore_from_dir"), record.get("restore_from_checkpoint_id"))
    failure = _wait_fetched(c, job, replica, ev.log)
    stats = replica.stats()
    fetched = {p: stats["fetch"].get("%s/%d" % (ev.log.topic, p)) for p in ev.log.partitions}
    asked = "; ".join("partition %d first fetched at %s" % (p, (f or {}).get("first"))
                      for p, f in sorted(fetched.items()))
    if not named[0] or named[1] != cp["id"] or os.path.abspath(named[0]) != restore[0]:
        return fail("the Coordinator records no restore of checkpoint %d for the %s's job "
                    "(restore_from_dir %r, restore_from_checkpoint_id %r): it was started fresh, "
                    "not restored; %s; %d ListOffsets and %d OffsetFetch request(s), which a "
                    "source resuming from a savepoint does not need" % (
                        cp["id"], name, named[0], named[1], asked, len(stats["list_offsets"]),
                        stats["offset_fetches"]), job=record)
    if failure:
        return fail("the %s's restored job failed as it deployed: %s" % (name, failure))
    wrong = []
    for p, f in sorted(fetched.items()):
        want = ev.positions[p]
        if f["first"] != want or f["least"] != want:
            wrong.append("partition %d was first fetched at offset %d%s, and the savepoint is at "
                         "%d: the source %s" % (
                             p, f["first"], "" if f["least"] == f["first"] else
                             " and later at %d" % f["least"], want,
                             "skipped %d offset(s) forward" % (f["first"] - want)
                             if f["first"] > want else
                             "went %d offset(s) back and reads them again" % (want - min(
                                 f["first"], f["least"]))))
    # A source that asked the log where a partition starts, and was told the
    # savepoint's own offset, shows nothing by beginning there: one that had
    # fallen back to its reset policy would begin there too.
    undecided = _told_its_position(stats["list_offsets"], ev.log.topic, ev.positions)
    restored_ds = os.path.join(root, "restored-dataset")
    state, sp, digest, why = _savepoint_state(gate, ctx["tools"], c, job, restored_ds, run.plan_doc)
    if state is None:
        return fail("; ".join(wrong + [why]))
    fidelity = sqlstate.diff(ctx["state"], state, "evidence", "restored")
    faults = list(wrong)
    faults += _graph_faults(c, job, run.plan)
    faults += _holders_faults(ctx["state"], state, ev.plan, run.plan_doc)
    unread = None
    if fidelity["differs"]:
        faults.append("after the restore: " + sqlstate.describe(fidelity))
    elif not fidelity["equal"]:
        unread = ("after the restore: %s; every value that was read is the evidence's, and the "
                  "rows the documented decoders do not read were not compared, so whether the "
                  "restored state is the evidence's is not established. If the %s writes this "
                  "state in another encoding, this release of clink-audit does not validate "
                  "that upgrade" % (sqlstate.describe(fidelity), name))
    if state["sink_participant_rows"] or state["sink_rows"]:
        faults.append("the restored job's sink holds state")
    written = len(clickhouse.read_cells(ctx["services"].server, run.database, ev.table,
                                        ctx["columns"]))
    if written:
        faults.append("the destination holds %d row(s) before any continuation input was "
                      "released: the job is not continuing from the savepoint" % written)
    delivered = [p for p, f in fetched.items() if f.get("delivered_to")]
    if delivered:
        faults.append("the replica delivered records of partition(s) %s before release" % delivered)
    unserved = _unserved(replica.stats())
    if unserved:
        unread = "; ".join(x for x in (unread, unserved) if x)
    details = dict(savepoint=sp, fidelity=fidelity, fetched={str(p): f for p, f in fetched.items()},
                   job={k: record.get(k) for k in ("restore_from_dir", "restore_from_checkpoint_id",
                                                   "status")},
                   representation=fidelity["representation"],
                   requests=stats["requests"], rows_before_release=written)
    if faults or unread:
        report.set("restore." + name, FAILED if faults else UNSUPPORTED,
                   "; ".join(faults + ([unread] if unread else [])), **details)
        report.set("recovery." + name, UNAVAILABLE, "the restore was not established")
        return None
    if undecided:
        report.set("restore." + name, UNAVAILABLE,
                   "not established for partition(s) %s: the retained log starts at the "
                   "savepoint's position there, and the %s's source asked the log where it "
                   "starts before its first fetch, so that it began at the savepoint's position "
                   "does not show that the position came from the restored state: a source that "
                   "fell back to its reset policy would begin there too. Retain the log from "
                   "before the savepoint's positions, and check again" % (
                       ", ".join(map(str, undecided)), name), **details)
        report.set("recovery." + name, UNAVAILABLE, "the restore was not established")
        return None
    report.set("restore." + name, PASSED,
               "the Coordinator records the restore of checkpoint %d; each of %d partition(s) was "
               "first fetched at its savepoint position; savepoint %d of the held job holds the "
               "evidence's state (%s) under the same operators; the destination held no row "
               "before release" % (cp["id"], len(fetched), sp, sqlstate.summary(state)), **details)
    if name == "candidate":
        code, o, e = gate.tools(ctx["tools"], "state-diff", "--a=%s" % ctx["dataset"],
                                "--b=%s" % restored_ds, "--json")
        raw = _json_or_text(o or e)
        where = []
        if isinstance(raw, dict):
            nodes = {o["op_id"]: o["node"] for o in ev.plan["operators"]}
            for slot in raw.get("slots") or []:
                counts = ["%d %s" % (slot.get(k) or 0, k) for k in ("added", "removed", "changed",
                                                                    "relocated") if slot.get(k)]
                if counts:
                    where.append("%s slot %s: %s" % (nodes.get(str(slot.get("op_id")),
                                                               slot.get("op_id")),
                                                     slot.get("slot"), ", ".join(counts)))
            where += list(raw.get("reasons") or [])
        report.set("state.raw", PASSED if code == 0 else (FAILED if code == 1 else UNAVAILABLE),
                   "raw bytes against the evidence's: %s" % (
                       "identical" if code == 0 else "state-diff exit %s%s; restore.candidate "
                       "compares the meaning and lists what differs only in representation" % (
                           code, " (%s)" % "; ".join(where[:4]) if where else "")), report=raw)
    return job


def _continued(build, ctx, report, run, job):
    """Releases the continuation and reads what the build made of it."""
    name, ev, gate, c = build.name, ctx["evidence"], ctx["gate"], run.cluster
    replica = run.replica
    expected = {p: (_last(ev.log, p, ev.positions[p], ev.to[p]),
                    any(ev.positions[p] <= r.offset < ev.to[p] for r in ev.log.records[p]))
                for p in ev.log.partitions}
    replica.release()
    failure = _wait_delivered(c, job, replica, ev.log, expected)
    if failure:
        report.set("recovery." + name, FAILED, "the job failed after the restore: %s" % failure)
        return
    root = os.path.dirname(c.root)
    state = sp = None
    behind = ""
    for attempt in range(40):
        final_ds = os.path.join(root, "final-dataset-%d" % attempt)
        state, sp, _, why = _savepoint_state(gate, ctx["tools"], c, job, final_ds, run.plan_doc)
        if state is None:
            report.set("recovery." + name, FAILED, "after the continuation: %s" % why)
            return
        late = [p for p in ev.log.partitions if state["positions"].get(str(p)) != expected[p][0]
                and (expected[p][1] or str(p) in state["positions"])]
        if not late:
            break
        behind = "partition %d is at %s, and the continuation ends at %d" % (
            late[0], state["positions"].get(str(late[0])), expected[late[0]][0])
        shutil.rmtree(final_ds, ignore_errors=True)
        state = None
        c.wait(lambda t=time.monotonic(): time.monotonic() - t > 0.5, "the job to read on")
    if state is None:
        report.set("recovery." + name, FAILED, "the job did not read the continuation to its end: "
                   "%s" % behind)
        return
    rows = clickhouse.read_cells(ctx["services"].server, run.database, ev.table, ctx["columns"])
    c.cancel(job)
    stats = replica.stats()
    run.stats = stats
    if stats["writes_refused"]:
        run.relocation.append("the job attempted %d write(s) to its source cluster, which the "
                              "replica refused" % stats["writes_refused"])
    if state["sink_participant_rows"] or state["sink_rows"]:
        run.relocation.append("the job's sink holds state after the continuation")
    unserved = _unserved(stats)
    if unserved:
        report.set("recovery." + name, UNSUPPORTED, unserved, replica=stats)
        return
    run.rows, run.final = rows, state
    with open(os.path.join(root, "output.jsonl"), "w") as f:
        for r in sorted(rows):
            f.write(json.dumps(list(r)) + "\n")
    records = sum(1 for p in ev.log.partitions for r in ev.log.records[p]
                  if ev.positions[p] <= r.offset < ev.to[p])
    report.set("recovery." + name, PASSED,
               "the continuation (%d record(s) over %d partition(s)) was read to its end; final "
               "savepoint %d; %d row(s) written; %d offset commit(s) made to the replica, none "
               "kept" % (records, len(ev.log.partitions), sp, len(rows),
                         len(stats["offset_commits"])),
               peak_rss_mib=round(c.peak_rss_mib, 1), replica=stats, final_savepoint=sp)


def _run(build, ctx, report):
    """One build: restored from its own copy, proven, continued."""
    name, ev = build.name, ctx["evidence"]
    run = ctx["runs"][name]
    stage = "restore"
    try:
        job = _restored(build, ctx, report, run)
        if job is None:
            return run
        stage = "recovery"
        _continued(build, ctx, report, run, job)
    except RunStopped as e:
        verdict = FAILED if e.kind == "crash" else UNAVAILABLE
        report.set(stage + "." + name, verdict, "the %s run stopped during the %s (%s): %s" % (
            name, stage, e.kind, e.detail), stopped=e.kind)
        if stage == "restore":
            report.set("recovery." + name, UNAVAILABLE, "the restore did not complete")
        if e.kind == "interrupted":
            raise
    except clickhouse.ClickHouseError as e:
        report.set(stage + "." + name, UNAVAILABLE, "the destination could not be read: %s" % e)
        if stage == "restore":
            report.set("recovery." + name, UNAVAILABLE, "the restore did not complete")
    finally:
        if getattr(run, "cluster", None) is not None:
            run.cluster.stop()
        if run.replica is not None:
            run.replica.stop()
    return run


# ---- record -----------------------------------------------------------------------------

def _settled(gate, tools, cluster, job, root, plan_doc, log, expected, what):
    """A savepoint of the job once its sources stand at `expected`
    ({partition: (position, whether it read any record to get there)}).
    Returns (state, savepoint id, dataset directory, ""), or (None, ...,
    why)."""
    behind = ""
    for attempt in range(40):
        ds = os.path.join(root, "%s-dataset-%d" % (what, attempt))
        state, sp, _, why = _savepoint_state(gate, tools, cluster, job, ds, plan_doc)
        if state is None:
            return None, sp, None, why
        late = [p for p in log.partitions if state["positions"].get(str(p)) != expected[p][0]
                and (expected[p][1] or str(p) in state["positions"])]
        if not late:
            return state, sp, ds, ""
        behind = "partition %d is at %s, not at %d" % (late[0], state["positions"].get(
            str(late[0])), expected[late[0]][0])
        shutil.rmtree(ds, ignore_errors=True)
        started = time.monotonic()
        cluster.wait(lambda: time.monotonic() - started > 0.5, "the job to read on")
    return None, None, None, "the job's sources did not reach their positions: %s" % behind


def record(args, isolation, interrupted):
    subject, out, work, builds, gate, services, report = _making("record", args, interrupted,
                                                                isolation, True)

    def body():
        destination = _destination(subject)
        ids = _prepare(gate, report, builds)
        baseline = builds["baseline"]
        plan, shape = _bind(gate, subject, baseline, destination)
        if shape.source.params.get("auto_offset_reset") != "earliest":
            raise NotMade(UNSUPPORTED, "the source starts at %r: a savepoint is recorded from "
                          "the start of the retained log, which a job reads when "
                          "auto_offset_reset = 'earliest'"
                          % shape.source.params.get("auto_offset_reset"))
        log = _load_log(args.source_log)
        if log.topic != shape.source.params.get("topic"):
            raise NotMade(FAILED, "the retained log is topic %s and the SQL reads %s" % (
                log.topic, shape.source.params.get("topic")))
        to = _to(args, log)
        at = _positions_arg(args.savepoint_at, "--savepoint-at")
        if sorted(at) != log.partitions:
            raise Usage("--savepoint-at must give a position for each of the log's partitions %s"
                        % log.partitions)
        for p in log.partitions:
            if not log.ranges[p][0] <= at[p] <= to[p]:
                raise Usage("--savepoint-at puts partition %d at %d, outside [%d, %d]" % (
                    p, at[p], log.ranges[p][0], to[p]))
            nearest = _last(log, p, log.ranges[p][0], at[p])
            if at[p] != nearest:
                raise Usage("--savepoint-at puts partition %d at %d, which is not the log's start "
                            "or the offset after a record it holds (the nearest is %d): a "
                            "source's position is always one of those" % (p, at[p], nearest))
        if not _continuation(log, at, to):
            raise NotMade(UNAVAILABLE, EMPTY_CONTINUATION % (
                json.dumps(_text(at), sort_keys=True), json.dumps(_text(to), sort_keys=True)))
        history = {"mode": "from-job-start", "from": _text(log.starts()), "state": None,
                   "state_sha256": None}
        staged = os.path.join(work, "evidence")
        os.makedirs(staged)
        _stage_inputs(staged, subject, log, history, args)
        services.start()
        database, _ = services.database("record", destination)
        sink = services.sink(database)
        replica = _replica(log, to, at)
        c = None
        started = time.monotonic()
        try:
            text, _ = sqlplan.relocate(subject.sql_text, replica.bootstrap, sink)
            sql_path = os.path.join(work, "job.sql")
            with open(sql_path, "w") as f:
                f.write(text)
            try:
                relocated, why = gate.plan(baseline, sql_path, shape.parallelism)
            except sqlplan.Unsupported as e:
                relocated, why = None, "for the relocated SQL: %s" % e
            faults = [why] if relocated is None else sqlplan.relocation_faults(
                plan, relocated, replica.bootstrap, sink)
            if faults:
                raise NotMade(FAILED, "the SQL's endpoints could not be relocated safely: %s"
                              % "; ".join(faults))
            _unreachable(gate, [shape], [replica.port, services.server.native_port],
                         services.server)
            c = gate.cluster(baseline, os.path.join(work, "baseline"),
                             reach=(replica.port, services.server.native_port))
            c.env[clickhouse.PASSWORD_ENV] = services.server.password
            c.slots = max(16, 8 * shape.parallelism)
            c.start()
            ok, jobs, text = c.submit_sql(sql_path, JOB_NAME, shape.parallelism)
            text = sqlplan.redact(text)
            if not ok and len(jobs) < 2:
                raise NotMade(FAILED, "the baseline refused the job: %s" % text[-800:])
            job = jobs[0]
            named, foreign = _lineage(c.lineage(job), replica.bootstrap, log.topic, sink,
                                      destination.table)
            foreign = _one_job(c, jobs) + foreign
            if foreign:
                for j in c.jobs() or jobs:
                    c.cancel(j)
                raise NotMade(FAILED, "the job was cancelled: %s" % "; ".join(foreign))
            if named is None:
                c.cancel(job)
                raise NotMade(UNAVAILABLE, "the baseline keeps no record of its job's external "
                              "datasets, so that the running job named only the check's replica "
                              "and its disposable destination could not be confirmed; the job "
                              "was cancelled")
            expected = {p: (at[p], any(r.offset < at[p] for r in log.records[p]))
                        for p in log.partitions}
            failure = _wait_fetched(c, job, replica, log) or _wait_delivered(
                c, job, replica, log, expected)
            if failure:
                raise NotMade(FAILED, "the baseline's job failed: %s" % failure)
            stats = replica.stats()
            first = {p: stats["fetch"]["%s/%d" % (log.topic, p)]["first"] for p in log.partitions}
            if first != log.starts():
                raise NotMade(FAILED, "the baseline began reading at %s, not at the log's start "
                              "%s, so the log is not the job's whole history" % (
                                  json.dumps(_text(first), sort_keys=True),
                                  json.dumps(_text(log.starts()), sort_keys=True)))
            state, sp, _, why = _settled(gate, builds["tools"], c, job, work, shape.document(),
                                         log, expected, "savepoint")
            if state is None:
                raise NotMade(FAILED, "the baseline's savepoint: %s" % why)
            unserved = _unserved(replica.stats())
            if unserved:
                raise NotMade(UNSUPPORTED, unserved)
            digest = _export(gate, builds["tools"], c.checkpoints, job, sp,
                             os.path.join(staged, "checkpoint"))
            c.cancel(job)
        finally:
            if c is not None:
                c.stop()
            replica.stop()
        state, dataset = _kept_state(gate, builds["tools"], os.path.join(staged, "checkpoint"),
                                     digest, shape, log, to)
        return _finish_evidence(
            "record", report, staged, out, subject, destination, ids, gate, plan, shape, log,
            state, dataset, digest, _savepoint_positions(state, log), to, history, "recorded",
            job, sp,
            {"record_seconds": round(time.monotonic() - started, 2),
             "recorded_from": {"first_fetch": _text(first),
                               "statement": "the baseline read the retained log from its start, "
                                            "so the log is the job's whole history"}})

    return _made("record", body, gate, services, report, work)


# ---- check ------------------------------------------------------------------------------

class SqlEvidence:
    """A verified version 2 set, read into what a check needs."""

    def __init__(self, root, doc):
        self.root, self.doc = root, doc
        self.definition = doc["definition"]
        self.parallelism = self.definition["parallelism"]
        self.table = self.definition["destination"]["table"]
        self.plan = doc["plan"]["document"]
        self.log = retained_log.load(os.path.join(root, "source"))
        self.positions = _ints(doc["source"]["savepoint"])
        self.to = _ints(doc["source"]["to"])
        self.history = self.definition["history"]


def check(args, isolation, interrupted):
    subject = Subject(args, need_ddl=False)
    out = _fresh(args.out, "--out")
    builds = {"baseline": _sql_build("baseline", args), "candidate": _sql_build("candidate", args),
              "tools": Build("tools", args.tools_clink, tools=True)}
    gate = SqlGate(isolation, _limits(args), interrupted, args.timeout_s)
    services = Services(args, gate, os.path.join(out, "runs"))
    os.makedirs(out)
    report = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, SCOPE)
    report.facts["limits"] = dict(gate.limits.document(), timeout_s=args.timeout_s)
    report.facts["artifacts"] = {"root": out, "runs": os.path.join(out, "runs"),
                                 "commands": os.path.join(out, "commands.json")}
    report.facts["evidence"] = {"path": os.path.abspath(args.evidence),
                                "digest": args.evidence_digest}
    try:
        _check(args, subject, builds, gate, report, services, out)
    except RunStopped as e:
        report.fill_unavailable("not run: %s (%s)" % (e.kind, e.detail))
    except Usage:
        raise
    except Exception as e:  # noqa: BLE001 - reported, and never read as a verdict
        report.fill_unavailable("not run: " + _own_error(report, e))
    finally:
        try:
            services.stop()
        finally:
            why = interrupted()
            report.fill_unavailable("not run: %s" % ("interrupted (%s)" % why if why else
                                                      "an earlier step could not complete"))
            with open(os.path.join(out, "commands.json"), "w") as f:
                json.dump(gate.commands, f, indent=1)
            doc, text = report.write(os.path.join(out, "report.json"),
                                     os.path.join(out, "report.txt"))
            print(text, end="")
    return doc["exit"]


_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_PLAIN_TABLE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
STATE_FILE = "reference-state.json"


def _plain_name(name):
    return (isinstance(name, str) and name not in ("", ".", "..") and "\x00" not in name
            and name == os.path.basename(name) and "\\" not in name)


def _whole(value, least=0):
    return isinstance(value, int) and not isinstance(value, bool) and value >= least


def index_faults(doc):
    """What in a verified index is not what this workflow writes, as reasons.
    The digest says the index is the one recorded, not that what it names is
    safe to use: every field that becomes a path, a command-line argument or
    a name in a statement is seen here to be a plain one first, so that an
    index names nothing outside its own set."""
    out = []

    def want(ok, what):
        if not ok:
            out.append(what)

    d = doc.get("definition")
    cp, src, plan = doc.get("checkpoint"), doc.get("source"), doc.get("plan")
    if not all(isinstance(x, dict) for x in (d, cp, src, plan)):
        return ["the index lacks its definition, checkpoint, source or plan"]
    sql, dest, ref, h = d.get("sql"), d.get("destination"), d.get("reference"), d.get("history")
    if not all(isinstance(x, dict) for x in (sql, dest, ref, h)):
        return ["the definition lacks its sql, destination, reference or history"]
    want(sql.get("file") == "job.sql" and _HEX64.match(str(sql.get("sha256"))),
         "definition.sql is not job.sql with its hash")
    want(dest.get("file") == "destination.sql" and _HEX64.match(str(dest.get("sha256"))),
         "definition.destination is not destination.sql with its hash")
    want(isinstance(dest.get("table"), str) and _PLAIN_TABLE.match(dest["table"]),
         "definition.destination.table %r is not a plain table name" % (dest.get("table"),))
    want(_whole(d.get("parallelism"), 1), "definition.parallelism %r is not a count"
         % (d.get("parallelism"),))
    files = ref.get("files")
    want(isinstance(files, dict) and all(_plain_name(k) and _HEX64.match(str(v))
                                         for k, v in files.items()),
         "definition.reference.files does not map plain file names to hashes")
    mode, state = h.get("mode"), h.get("state")
    want(mode in ("from-job-start", "reference-state", "none"),
         "definition.history.mode %r is not a mode this release reads" % (mode,))
    want(state is None if mode != "reference-state" else
         state == STATE_FILE and bool(_HEX64.match(str(h.get("state_sha256")))),
         "definition.history.state %r is not %s with its hash, which a history of mode %r %s"
         % (state, STATE_FILE, mode, "needs" if mode == "reference-state" else "does not have"))
    want(plan.get("file") == "plan.json" and _HEX64.match(str(plan.get("sha256")))
         and isinstance(plan.get("document"), dict), "plan is not plan.json with its hash and "
         "its document")
    want(_whole(cp.get("job")), "checkpoint.job %r is not a job id" % (cp.get("job"),))
    want(_whole(cp.get("id"), 1), "checkpoint.id %r is not a checkpoint id" % (cp.get("id"),))
    want(isinstance(cp.get("participants"), list) and isinstance(cp.get("state"), dict),
         "checkpoint lacks its participants or its state")
    for key in ("savepoint", "to"):
        v = src.get(key)
        want(isinstance(v, dict) and v and all(isinstance(k, str) and k.isascii() and k.isdigit()
                                               and _whole(o) for k, o in v.items()),
             "source.%s does not map partitions to offsets" % key)
    want(all(isinstance(src.get(k), str) for k in ("topic", "cluster_id", "topic_id",
                                                   "log_sha256")),
         "source lacks the topic's identity or the log's hash")
    return out


def _integrity(args, subject, report, ev_root):
    """Verifies the set and that it is bound to what the caller gave.
    Returns the evidence, or None with the verdict set."""
    try:
        doc = evidence.verify(ev_root, args.evidence_digest)
        if doc.get("version") != SQL_EVIDENCE_VERSION or doc.get("kind") != "sql":
            report.set("evidence.integrity", UNSUPPORTED,
                       "the evidence is version %s of its format, the compiled job's set: check "
                       "it with --test and its test definition, not with --sql" % doc.get("version"))
            return None
        d = doc.get("definition") or {}
        if d.get("format") != DEFINITION_FORMAT or d.get("version") != DEFINITION_VERSION:
            report.set("evidence.integrity", UNSUPPORTED,
                       "the evidence's SQL definition is %r version %r; this release reads %s "
                       "version %d" % (d.get("format"), d.get("version"), DEFINITION_FORMAT,
                                       DEFINITION_VERSION))
            return None
        wrong = index_faults(doc)
        if wrong:
            report.set("evidence.integrity", FAILED, "the index is not one this workflow "
                       "writes: " + "; ".join(wrong))
            return None
        with open(os.path.join(ev_root, "job.sql"), "rb") as f:
            recorded = f.read()
        if recorded != subject.sql or d["sql"]["sha256"] != subject.sql_sha256:
            wrong.append("the evidence was made for the SQL %s, not the one given (%s)" % (
                d["sql"]["sha256"][:16], subject.sql_sha256[:16]))
        if subject.parallelism is not None and subject.parallelism != d["parallelism"]:
            wrong.append("the evidence's savepoint was taken at parallelism %d, not the %d given: "
                         "an upgrade is validated at the parallelism it was taken at" % (
                             d["parallelism"], subject.parallelism))
        if subject.ddl is not None and hashlib.sha256(subject.ddl).hexdigest() != d["destination"]["sha256"]:
            wrong.append("the evidence binds another destination definition than the one given")
        for rel, want in (("destination.sql", d["destination"]["sha256"]),
                          ("plan.json", doc["plan"]["sha256"]),
                          (os.path.join("source", retained_log.INDEX), doc["source"]["log_sha256"])):
            if sha256_file(os.path.join(ev_root, rel)) != want:
                wrong.append("%s is not the file the index's own record of it names" % rel)
        bound = d["reference"]["files"]
        for name, want in sorted(bound.items()):
            if sha256_file(os.path.join(ev_root, "reference", name)) != want:
                wrong.append("reference/%s is not the file the definition binds" % name)
        if subject.reference_files:
            given = subject.reference_hashes()
            if given != bound:
                changed = sorted(n for n in set(given) | set(bound) if given.get(n) != bound.get(n))
                wrong.append("the reference given is not the one the evidence binds (%s differ%s): "
                             "a result checked against another reference is not this evidence's"
                             % (", ".join(changed), "s" if len(changed) == 1 else ""))
        h = d["history"]
        if h.get("state") and sha256_file(os.path.join(ev_root, h["state"])) != h.get("state_sha256"):
            wrong.append("the reference state is not the one the definition binds")
        ev = SqlEvidence(ev_root, doc)
        if ev.log.identity() != {k: doc["source"][k] for k in ("topic", "cluster_id", "topic_id")}:
            wrong.append("the retained log is not the source the index names")
        if wrong:
            report.set("evidence.integrity", FAILED, "; ".join(wrong))
            return None
        report.set("evidence.integrity", PASSED,
                   "digest, %d files and the dataset digest verified; bound to the SQL %s, "
                   "parallelism %d, the destination's definition, the source log%s" % (
                       len(doc.get("files", {})), subject.sql_sha256[:16], d["parallelism"],
                       " and the reference given" if subject.reference_files else
                       "; no reference was given to bind"))
        return ev
    except evidence.EvidenceUnsupported as e:
        report.set("evidence.integrity", UNSUPPORTED, str(e))
    except retained_log.LogUnsupported as e:
        report.set("evidence.integrity", UNSUPPORTED, "the source log: %s" % e)
    except (evidence.EvidenceInvalid, retained_log.LogInvalid, OSError, KeyError, TypeError,
            ValueError) as e:
        report.set("evidence.integrity", FAILED, str(e))
    return None


def _check(args, subject, builds, gate, report, services, out):
    ev_root = os.path.abspath(args.evidence)
    try:
        before = evidence.fingerprint(ev_root) if os.path.isdir(ev_root) else None
    except evidence.EvidenceInvalid:
        before = None
    ev = _integrity(args, subject, report, ev_root)
    if ev is None:
        return
    try:
        _check_verified(subject, ev, builds, gate, report, services, out)
    finally:
        try:
            after = evidence.fingerprint(ev_root)
            changed = sorted(k for k in set(before or {}) | set(after)
                             if (before or {}).get(k) != after.get(k))
        except evidence.EvidenceInvalid as e:
            changed = [str(e)]
        if before is None:
            report.set("evidence.unchanged", UNAVAILABLE,
                       "the evidence could not be hashed before the runs")
        elif changed:
            report.set("evidence.unchanged", FAILED, "%d file(s) changed during the check, first %s"
                       % (len(changed), changed[0]))
        else:
            report.set("evidence.unchanged", PASSED, "every file hashes as it did before the runs")


def _coverage(report, details):
    """What of the savepoint's state the result depends on, said with the
    subject: a result is evidence for that much of the restore, and no more."""
    if not details:
        return
    held, idle = details["windows_open_at_the_savepoint"], details["unexercised_windows"]
    progress = details["watermark_progress"]
    report.facts["subject"]["coverage"].update(
        open_windows_put_to_use=held - idle, watermark_progress=progress)
    rest = progress["superseded"] + progress["idle"]
    report.facts["subject_lines"].append(
        "coverage  %d of %d open window(s) put to use; the result depends on the restored "
        "watermark progress of %s%s" % (
            held - idle, held,
            "partition(s) %s" % ", ".join(map(str, progress["decisive"]))
            if progress["decisive"] else "no partition",
            " and not on that of %s" % ", ".join(map(str, sorted(rest))) if rest else ""))


def _subject_facts(ev, subject):
    d, cp, src = ev.definition, ev.doc["checkpoint"], ev.doc["source"]
    facts = {
        "sql": {"sha256": subject.sql_sha256, "path": subject.sql_path,
                "kind": ev.plan["kind"], "parallelism": d["parallelism"]},
        "savepoint": {"job": cp["job"], "checkpoint": cp["id"], "origin": cp["origin"],
                      "dataset_digest": cp["dataset_digest"],
                      "participants": len(cp["participants"]), "backend": cp["backend"]},
        "input": {"topic": src["topic"], "cluster_id": src["cluster_id"],
                  "topic_id": src["topic_id"], "isolation_level": src["isolation_level"],
                  "from": src["savepoint"], "to": src["to"],
                  "continuation_records": src["continuation_records"],
                  "history": d["history"]["mode"], "history_records": src["history_records"]},
        "configuration": {"state_backend": "file", "alignment": "aligned",
                          "destination_table": d["destination"]["table"],
                          "destination_definition_sha256": d["destination"]["sha256"],
                          "reference_files": d["reference"]["files"]},
        "coverage": {"open_windows_at_savepoint": cp["state"]["open_windows"],
                     "partitions": len(src["savepoint"]),
                     "statement": "one savepoint, one bounded continuation, the configuration "
                                  "above; nothing outside them is covered"},
    }
    lines = [
        "sql       %s, %s, parallelism %d" % (subject.sql_sha256[:16], ev.plan["kind"],
                                              d["parallelism"]),
        "savepoint job %s checkpoint %s (%s), dataset %s, %d participant(s)" % (
            cp["job"], cp["id"], cp["origin"], cp["dataset_digest"][:16], len(cp["participants"])),
        "input     topic %s (id %s), from %s to %s, %d record(s); history %s" % (
            src["topic"], src["topic_id"], json.dumps(src["savepoint"], sort_keys=True),
            json.dumps(src["to"], sort_keys=True), src["continuation_records"],
            d["history"]["mode"]),
    ]
    return facts, lines


def _schema(report, gate, builds, plans, snaps, ev_ds):
    """The candidate against the identities and parameters the savepoint's
    state was written under, and its own reading of each snapshot."""
    base, cand = plans["baseline"], plans["candidate"]
    sb, sc = sqlplan.classify(base).document(), sqlplan.classify(cand).document()
    faults = []
    by_id = {name: {o.id: o for o in plans[name].ops} for name in plans}
    for role, op in sorted(sb["state_holders"].items()):
        node = next(o["node"] for o in sb["operators"] if o["op_id"] == op)
        other = sc["state_holders"].get(role)
        if other != op:
            cnode = next((o["node"] for o in sc["operators"] if o["op_id"] == other), None)
            faults.append("the %s state is kept under operator %s (%s) and the candidate plans "
                          "%s (%s) for it, so it would not find that state" % (
                              role, op, node, other, cnode))
            continue
        a, b = by_id["baseline"][node], by_id["candidate"][node]
        for k in STATE_PARAMS[role]:
            if a.params.get(k) != b.params.get(k):
                faults.append("the %s operator %s has %s = %s in the baseline and %s in the "
                              "candidate: the candidate would read the state as another "
                              "operator's" % (role, node, k, sqlplan._short(a.params.get(k)),
                                              sqlplan._short(b.params.get(k))))
    verdicts = []
    for s in snaps:
        code, o, e = gate.tools(builds["candidate"], "check-savepoint", "--file=%s" % s, "--quiet")
        verdicts.append((os.path.relpath(s, ev_ds), code, (o + e).strip()[-400:]))
    refused = [v for v in verdicts if v[1] != 0]
    if refused:
        faults.append("the candidate's check-savepoint refuses %d of %d snapshot(s), first %s "
                      "(exit %s): %s" % (len(refused), len(snaps), refused[0][0], refused[0][1],
                                         refused[0][2]))
    if faults:
        report.set("schema.candidate", FAILED, "; ".join(faults), snapshots=verdicts)
    elif not snaps:
        report.set("schema.candidate", UNAVAILABLE,
                   "the candidate plans the %d operator(s) that hold state under the same ids "
                   "and parameters, and the evidence's checkpoint holds no snapshot file for its "
                   "check-savepoint to read, so that it reads the savepoint is not established"
                   % len(sb["state_holders"]), snapshots=verdicts)
    else:
        report.set("schema.candidate", PASSED,
                   "the candidate plans the %d operator(s) that hold state under the same ids "
                   "and parameters, and its check-savepoint reads all %d snapshot(s)" % (
                       len(sb["state_holders"]), len(snaps)), snapshots=verdicts)
    others = [d for d in sqlplan.differences(base, cand, "the baseline", "the candidate")]
    report.set("plan.differences", PASSED if not others else FAILED,
               "the candidate plans the job as the baseline does, endpoints aside" if not others
               else "%d difference(s), first: %s" % (len(others), others[0]), differences=others)


def _check_verified(subject, ev, builds, gate, report, services, out):
    iso = gate.isolation
    report.facts["isolation"] = isolation_state(iso)
    facts, lines = _subject_facts(ev, subject)
    report.facts["subject"] = facts
    report.facts["subject_lines"] = lines
    if iso.state != "enforced":
        report.set("isolation", UNAVAILABLE if iso.state != "not-enforced" else FAILED,
                   "%s: %s" % (iso.state, iso.detail))
        return
    proven, how = iso.prove_narrowing()
    report.facts["isolation"]["narrowing"] = how
    if not proven:
        report.set("isolation", FAILED, "%s; and a run cannot be narrowed to the check's own "
                   "services: %s" % (iso.detail, how))
        return
    report.set("isolation", PASSED, "%s; each run is narrowed to the check's own services: %s"
               % (iso.detail, how))

    baseline, candidate, tools = builds["baseline"], builds["candidate"], builds["tools"]
    # A build says what it is with no network at all, loopback included.
    ids = {b.name: b.measure(iso.narrowed(())) for b in (baseline, candidate, tools)}
    report.facts["builds"] = ids
    differs = baseline.same_files_as(ev.doc.get("baseline") or {})
    if differs:
        report.set("builds.identity", FAILED, "the baseline given is not the build the evidence "
                   "names: " + "; ".join(differs), recorded=ev.doc.get("baseline"))
    else:
        unknown = [b.name for b in (baseline, candidate) if not b.identity["self_reported"].get("git_sha")]
        report.set("builds.identity", PASSED, "hashed; the baseline is the build the evidence "
                   "names%s" % ("; provenance unavailable for %s" % ", ".join(unknown)
                                if unknown else ""))
    unmet = capabilities(baseline) + capabilities(candidate)
    if unmet:
        report.set("builds.capabilities", UNSUPPORTED, "; ".join(unmet))
        return
    report.set("builds.capabilities", PASSED, "both report the SQL frontend, a replayable Kafka "
               "source and the ClickHouse native sink, which is not transactional")

    work = os.path.join(out, "runs")
    os.makedirs(work, exist_ok=True)

    # The disposable destination, before any build runs.
    try:
        destination = clickhouse.Destination(
            open(os.path.join(ev.root, "destination.sql"), "rb").read().decode("utf-8"))
        server = services.start()
        runs = {name: Run(name) for name in ("baseline", "candidate")}
        columns = None
        for name, run in runs.items():
            run.database, columns = services.database(name, destination)
        report.set("services", PASSED,
                   "ClickHouse %s on %s:%d (%s), the destination %s created as a plain MergeTree "
                   "in a database of the check's own for each build" % (
                       server.version(), server.host, server.native_port,
                       "started for this check" if server.started_here
                       else "a disposable server the caller named", ev.table),
                   server=server.describe(), columns=[list(c) for c in columns])
    except clickhouse.Unsupported as e:
        report.set("services", UNSUPPORTED, str(e))
        return
    except (clickhouse.ClickHouseError, UnicodeDecodeError) as e:
        report.set("services", UNAVAILABLE, str(e))
        return

    # Each build's plan for the SQL as given: support is read from the plan.
    # A build is handed a scratch copy, never a file of the evidence.
    as_given = os.path.join(work, "sql-as-given", "job.sql")
    os.makedirs(os.path.dirname(as_given))
    shutil.copyfile(os.path.join(ev.root, "job.sql"), as_given)
    plans, unsupported, broken = {}, [], []
    try:
        sqlplan.script(subject.sql_text)
    except sqlplan.Unsupported as e:
        report.set("plan.supported", UNSUPPORTED, str(e))
        return
    for b in (baseline, candidate):
        try:
            plan, why = gate.plan(b, as_given, ev.parallelism)
            if plan is None:
                broken.append(why)
                continue
            shape = sqlplan.classify(plan, ev.parallelism)
            plans[b.name] = plan
            runs[b.name].plan, runs[b.name].plan_doc = plan, shape.document()
        except sqlplan.Unsupported as e:
            unsupported.append("%s: %s" % (b.name, e))
    if "baseline" in plans and runs["baseline"].plan_doc != ev.plan:
        broken.append("the baseline binds the SQL to another plan than the evidence records: %s"
                      % "; ".join(sqlplan.differences(
                          sqlplan.parse_plan(open(os.path.join(ev.root, "plan.json")).read()),
                          plans["baseline"], "the evidence", "the baseline")) or "its semantics differ")
    if broken:
        report.set("plan.supported", FAILED, "; ".join(broken))
        return
    if unsupported:
        report.set("plan.supported", UNSUPPORTED, "; ".join(unsupported))
        return
    report.set("plan.supported", PASSED,
               "both builds bind the SQL to the supported shape: %s at parallelism %d, %d "
               "operator(s)" % ("a keyed event-time tumbling window" if ev.plan["kind"] == "windows"
                                else "record-wise filters and projections", ev.parallelism,
                                len(ev.plan["operators"])))

    # Relocation, judged in each build's own plan before anything is submitted.
    faults = []
    for b in (baseline, candidate):
        run = runs[b.name]
        run.replica = _replica(ev.log, ev.to, ev.positions)
        sink = services.sink(run.database)
        text, rewritten = sqlplan.relocate(subject.sql_text, run.replica.bootstrap, sink)
        root = os.path.join(work, b.name + "-plan")
        os.makedirs(root)
        run.sql_path = os.path.join(root, "job.sql")
        with open(run.sql_path, "w") as f:
            f.write(text)
        run.rewritten = rewritten
        try:
            relocated, why = gate.plan(b, run.sql_path, ev.parallelism)
        except sqlplan.Unsupported as e:
            relocated, why = None, "%s, for the relocated SQL: %s" % (b.name, e)
        if relocated is None:
            faults.append(why)
            continue
        faults += ["%s: %s" % (b.name, x) for x in sqlplan.relocation_faults(
            plans[b.name], relocated, run.replica.bootstrap, sink)]
    own = [r.replica.port for r in runs.values()] + [services.server.native_port]
    reachable, undecided, outcomes = endpoint_faults(
        iso, [sqlplan.classify(p, ev.parallelism) for p in plans.values()], own, services.server)
    faults += reachable
    ctx = {"gate": gate, "tools": tools, "evidence": ev, "work": work, "services": services,
           "columns": columns, "runs": runs}

    def relocation(final=False):
        found = faults + ["%s: %s" % (n, x) for n, r in runs.items() for x in r.relocation]
        unknown = [n for n, r in runs.items() if r.started and r.lineage is None]
        details = dict(rewritten={n: r.rewritten for n, r in runs.items()},
                       named_by_the_running_job={n: r.lineage for n, r in runs.items()},
                       the_sql_s_own_endpoints_from_a_run=outcomes)
        if found:
            report.set("relocation", FAILED, "; ".join(found + undecided), **details)
        elif undecided:
            report.set("relocation", UNAVAILABLE, "; ".join(undecided) + "; no build ran",
                       **details)
        elif unknown and final:
            report.set("relocation", UNAVAILABLE,
                       "the %s keeps no record of its job's external datasets, so what the "
                       "running job named could not be confirmed" % " and the ".join(unknown),
                       **details)
        else:
            report.set("relocation", PASSED,
                       "each build's own plan for the rewritten SQL names only the check's "
                       "replica and its disposable destination and is otherwise the plan of the "
                       "SQL as given; the SQL's own endpoints cannot be reached from a run (%s)%s; "
                       "the savepoint holds no sink state" % (
                           ", ".join("%s: %s" % kv for kv in sorted(outcomes.items())),
                           "; each running job's record of its external datasets names the same"
                           if final else ""), **details)
        return not found and not undecided

    try:
        if not relocation():
            return

        # Readability, by the tools build, from a scratch copy.
        ev_ds = os.path.join(work, "evidence-dataset")
        shutil.copytree(os.path.join(ev.root, "checkpoint"), ev_ds, symlinks=True)
        ctx["dataset"] = ev_ds
        # Judged as it was when the set was written: the baseline's plan is the
        # one the evidence records, which was established above.
        try:
            ev_state, _ = _kept_state(gate, tools, ev_ds, ev.doc["checkpoint"]["dataset_digest"],
                                      sqlplan.classify(plans["baseline"], ev.parallelism),
                                      ev.log, ev.to)
        except NotMade as e:
            report.set("evidence.readable", e.verdict, e.why)
            return
        ctx["state"] = ev_state
        if _text(ev.positions) != _text(ev_state["positions"]):
            report.set("evidence.readable", FAILED,
                       "the index places the savepoint at %s and its state holds %s: the set "
                       "does not describe its own savepoint" % (
                           json.dumps(_text(ev.positions), sort_keys=True),
                           json.dumps(_text(ev_state["positions"]), sort_keys=True)))
            return
        report.set("evidence.readable", PASSED, "verified and decoded, every row of it: %s, %d "
                   "participant(s), the file backend" % (sqlstate.summary(ev_state),
                                                        len(ev_state["participants"])))

        _schema(report, gate, builds, plans, _snapshots(os.path.join(ev_ds, "checkpoint")), ev_ds)

        # The reference, from a scratch copy of the log.
        source = os.path.join(work, "source")
        shutil.copytree(os.path.join(ev.root, "source"), source)
        if ev.history.get("state"):
            shutil.copyfile(os.path.join(ev.root, ev.history["state"]),
                            os.path.join(work, ev.history["state"]))
        req = _reference_request(ev.plan["kind"], source, ev.parallelism, ev.positions,
                                 ev_state["watermark"], ev.to, ev.history, work, columns)
        ref, why = gate.reference(subject, req, work, "check")
        ctx["reference"] = ref
        if ref is None:
            report.set("reference.savepoint", UNAVAILABLE, why)
        else:
            try:
                verdict, detail, details = sqlcompare.savepoint_verdict(ref, ev_state, ev.plan)
                report.set("reference.savepoint", verdict, detail, **details)
            except sqlcompare.ReferenceInvalid as e:
                why = str(e)
                report.set("reference.savepoint", UNAVAILABLE, why)
                ctx["reference"] = ref = None
        # What the continuation exercises of the savepoint is the reference's
        # to say: it alone knows, without either build, which open windows the
        # continuation adds to or closes.
        if ref is None:
            report.set("restore.exercised", UNAVAILABLE, "which of the savepoint's open windows "
                       "the continuation exercises is the reference's to say, and it gave no "
                       "result: %s" % why)
        else:
            try:
                verdict, detail, details = sqlcompare.exercised_verdict(ref, ev.plan)
                report.set("restore.exercised", verdict, detail, **details)
                _coverage(report, details)
            except sqlcompare.ReferenceInvalid as e:
                report.set("restore.exercised", UNAVAILABLE, str(e))

        for b in (baseline, candidate):
            _run(b, ctx, report)
        relocation(final=True)
        _compare(runs, ref, why, columns, report)
    finally:
        for run in runs.values():
            if run.replica is not None:
                run.replica.stop()


def _side(baseline_ref, candidate_ref):
    if baseline_ref == FAILED and candidate_ref == PASSED:
        return "; the reference agrees with the candidate, not the baseline"
    if baseline_ref == PASSED and candidate_ref == FAILED:
        return "; the reference agrees with the baseline, not the candidate"
    if baseline_ref == FAILED and candidate_ref == FAILED:
        return "; the reference agrees with neither"
    return ""


def _compare(runs, ref, no_reference, columns, report):
    b, c = runs["baseline"], runs["candidate"]
    for name, r in (("candidate", c), ("baseline", b)):
        cid = "reference." + name
        if r.rows is None:
            report.set(cid, UNAVAILABLE, "the %s's continuation did not complete" % name)
        elif ref is None:
            report.set(cid, UNAVAILABLE, no_reference or "the reference gave no result")
        else:
            try:
                verdict, detail, details = sqlcompare.reference_verdict(ref, r.rows, r.final,
                                                                        r.plan_doc, columns)
                report.set(cid, verdict, detail, **details)
            except sqlcompare.ReferenceInvalid as e:
                report.set(cid, UNAVAILABLE, str(e))
    if b.rows is None or c.rows is None:
        why = "the %s's continuation did not complete" % ("baseline" if b.rows is None
                                                          else "candidate")
        report.set("behaviour.output", UNAVAILABLE, why)
        report.set("behaviour.state", UNAVAILABLE, why)
        return
    side = _side(report.verdict("reference.baseline"), report.verdict("reference.candidate"))
    verdict, detail, rows = sqlcompare.output_verdict(b.rows, c.rows, ref, columns)
    report.set("behaviour.output", verdict, detail + (side if verdict == FAILED else ""), rows=rows)
    verdict, detail, state = sqlcompare.state_verdict(b.final, c.final, ref, b.plan_doc, c.plan_doc)
    report.set("behaviour.state", verdict, detail + (side if verdict == FAILED else ""), state=state)
