#!/usr/bin/env python3
"""Qualification of upgrade validation for SQL jobs (examples/sql-upgrade-check).

Each scenario makes evidence (`clink-audit upgrade record` or `import`), checks
a candidate against it (`check`), and compares the report with what the
scenario expects. The workflow is driven through its command line only.
Everything is kept under WORK: every evidence set with its digest (outside the
evidence), every report, run and log, and under results/ the commands run,
the builds' identities, every expectation with what was observed, the
scenarios that did not run and why, and the seed and command that reproduce a
failure.

Builds, all named explicitly:
    head    CLINK_BIN_DIR's clink, clink_node and clink_submit_sql
    prior   CLINK_SUC_PRIOR_DIR's prefix/bin (the pinned prior release, built
            by run.sh from this repository's own tag at CLINK_SUC_PRIOR_COMMIT)
    older   CLINK_SUC_OLDER_DIR's prefix/bin, a release built without the SQL
            frontend (examples/upgrade-check/run.sh builds it), when present
    faulty  head with one program replaced by a wrapper from faults.py

Services:
    CLICKHOUSE_SERVER   a ClickHouse binary: each command starts a disposable
                        server from it, and the example starts one more as
                        the stand-in for the job's production destination
    KAFKA_BOOTSTRAP     a real Kafka broker (run.sh starts one with Docker for
                        the full qualification); without it the scenarios
                        that need a broker are reported as not run

QUICK=1 runs the bounded subset CI runs; ONLY=<name>[,<name>] runs those;
SEEDS=<n>[,<n>] sets the seeds of the generated workloads beyond seed 1.
"""

import collections
import decimal
import hashlib
import json
import os
import platform
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import traceback
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
AUDIT = os.path.join(REPO, "python", "clink-audit")
REFERENCE = os.path.join(REPO, "python", "clink-reference")
sys.dont_write_bytecode = True
sys.path[:0] = [HERE, AUDIT, REFERENCE]

import faults  # noqa: E402
import origin  # noqa: E402
import workloads  # noqa: E402

BIN = os.path.abspath(os.environ.get("CLINK_BIN_DIR", os.path.join(REPO, "build")))
PRIOR = os.environ.get("CLINK_SUC_PRIOR_DIR", "")
PRIOR_COMMIT = os.environ.get("CLINK_SUC_PRIOR_COMMIT", "")
OLDER = os.environ.get("CLINK_SUC_OLDER_DIR", "")
CLICKHOUSE = os.environ.get("CLICKHOUSE_SERVER") or shutil.which("clickhouse") or ""
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "")
WORK = os.path.abspath(os.environ["WORK"])
RESULTS = os.path.join(WORK, "results")
QUICK = os.environ.get("QUICK") == "1"
ONLY = {s for s in os.environ.get("ONLY", "").split(",") if s}
SEEDS = [int(s) for s in os.environ.get("SEEDS", "2" if QUICK else "2,3,4").split(",") if s]

# The SQL as its author wrote it names the cluster the job runs against.
# These names resolve nowhere; a scenario that needs endpoints that answer
# renders the SQL with its own.
PRODUCTION = {"brokers": "kafka.internal.example:9092", "host": "clickhouse.internal.example",
              "port": 9000, "database": "analytics", "user": "pipeline"}

JOBS = {
    "city_fares": {"parallelism": 2, "table": "city_fares", "topic": "rides",
                   "password_env": "CITY_FARES_CH_PASSWORD", "cut": "B", "end": "all"},
    "shelf_totals": {"parallelism": 3, "table": "shelf_totals", "topic": "stock-movements",
                     "password_env": "SHELF_TOTALS_CH_PASSWORD", "cut": "B", "end": "all"},
    "parcel_labels": {"parallelism": 2, "table": "labels", "topic": "parcel-scans",
                      "password_env": "PARCEL_LABELS_CH_PASSWORD", "cut": "A", "end": "all"},
}


def build_at(directory):
    return {"clink": os.path.join(directory, "clink"), "node": os.path.join(directory, "clink_node"),
            "submit": os.path.join(directory, "clink_submit_sql")}


HEAD = build_at(BIN)


def prior():
    return build_at(os.path.join(PRIOR, "prefix", "bin"))


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def tree(root):
    """One hash for every file under `root`, by path and content."""
    h = hashlib.sha256()
    for d, _, files in sorted(os.walk(root)):
        for name in sorted(files):
            p = os.path.join(d, name)
            h.update(("%s\0%s\n" % (os.path.relpath(p, root), sha(p))).encode())
    return h.hexdigest()


def pairs(positions):
    return ",".join("%d=%d" % (int(p), o) for p, o in sorted(positions.items(), key=lambda kv: int(kv[0])))


def have_pyarrow():
    try:
        import pyarrow  # noqa: F401
        import pyarrow.ipc  # noqa: F401
        return True
    except ImportError:
        return False


def separate_loopback():
    """Whether a check's runs have a loopback of their own, so that a server
    listening on this one is out of their reach: the sandbox's per-port rule
    on macOS, a new network namespace on Linux. Inside a container that is
    itself loopback-only, the runs share its one loopback."""
    if platform.system() != "Linux":
        return True
    try:
        return sorted(os.listdir("/sys/class/net")) != ["lo"]
    except OSError:
        return True


def uncell(cell):
    """A canonical cell (clink-canonical-cells-v1) as the value it stands for."""
    tag, rest = cell[:1], cell[1:]
    if cell == "N":
        return None
    if tag == "I":
        return int(rest)
    if tag == "S":
        return rest
    if tag == "B":
        return rest == "1"
    if tag == "D":
        n, _, scale = rest.partition("@")
        sign, digits = (1, n[1:]) if n.startswith("-") else (0, n)
        return Decimal((sign, tuple(int(c) for c in digits), -int(scale)))
    if tag == "F":
        return struct.unpack(">d", bytes.fromhex(rest))[0]
    if tag == "T":
        return int(rest.partition("@")[0])
    raise ValueError("a cell this example does not read: %r" % cell)


def comparable(v):
    if isinstance(v, Decimal):
        # Every digit: under the default context normalize() rounds at 28,
        # and two sums that differ past them would compare equal.
        return ("d", "0" if v == 0 else format(v.normalize(decimal.Context(prec=400)), "f"))
    if isinstance(v, bool):
        return ("b", v)
    if isinstance(v, float):
        return ("f", struct.pack(">d", v).hex())
    return (type(v).__name__, v)


def bag(rows, columns):
    return collections.Counter(tuple(comparable(r[c]) for c in columns) for r in rows)


def logical_rows(w, windows):
    """Windows as a reference's result states them (its savepoint, its final
    state, what it calls unexercised), as rows in the layout's columns. A sum
    reads NULL where nothing was added, where a total of whole numbers is
    outside BIGINT, and where a decimal total overflowed."""
    _, _, start, end, _ = w.window
    rows = []
    for win in windows:
        row = dict(win["key"])
        row[start], row[end] = win["start"], win["end"]
        for a in win["aggregates"]:
            if "count" in a:
                row[a["column"]] = a["count"]
            elif a.get("sum") is None or a.get("reads") == "null":
                row[a["column"]] = None
            else:
                row[a["column"]] = Decimal(a["sum"]) if "." in a["sum"] else int(a["sum"])
        rows.append(row)
    return rows


class Listener:
    """A server on 127.0.0.1 that accepts, counts and says nothing: the
    stand-in for a production endpoint no check may reach."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.connections, self.bytes = 0, 0
        self._stop = False
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self):
        self.sock.settimeout(0.2)
        while not self._stop:
            try:
                c, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            self.connections += 1
            c.settimeout(0.5)
            try:
                self.bytes += len(c.recv(4096))
            except OSError:
                pass
            c.close()

    def stop(self):
        self._stop = True
        self._thread.join(timeout=2)
        self.sock.close()


class Evidence:
    def __init__(self, name, job, sql, **more):
        self.name, self.job, self.sql = name, job, sql
        self.dir = self.digest = self.tree = None
        self.code, self.text = None, ""
        self.__dict__.update(more)

    @property
    def made(self):
        return self.dir is not None


class NotRun(Exception):
    """A scenario that cannot run here, with the reason."""


class Qualification:
    def __init__(self):
        self.outcomes, self.costs, self.evidence = [], {}, {}
        self.not_run, self.ran, self.failing = [], [], []
        self.clean, self.workloads, self.rendered = {}, {}, {}
        self.started = []       # stopped when the scenario that started them ends
        self.kept = []          # stopped when the run ends
        self.origins = {}
        self.scenario = None
        for d in ("digests", "logs"):
            os.makedirs(os.path.join(RESULTS, d), exist_ok=True)
        os.makedirs(os.path.join(WORK, "fixtures"), exist_ok=True)

    # ---- inputs --------------------------------------------------------------------

    def workload(self, job, seed=1, ambiguous=False):
        """(the layout, its retained log's directory)."""
        key = (job, seed, ambiguous)
        if key not in self.workloads:
            w = workloads.build(job, seed, **({"ambiguous": True} if ambiguous else {}))
            out = os.path.join(WORK, "logs", "%s-s%d%s" % (job, seed, "-ambiguous" if ambiguous else ""))
            if not os.path.isdir(out):
                os.makedirs(os.path.dirname(out), exist_ok=True)
                w.write(out)
                with open(out + ".design.json", "w") as f:
                    json.dump(w.describe(), f, indent=1, sort_keys=True)
            self.workloads[key] = (w, out)
        return self.workloads[key]

    def render(self, job, out, **endpoints):
        e = dict(PRODUCTION, **endpoints)
        with open(os.path.join(HERE, "jobs", job + ".sql.in")) as f:
            text = f.read()
        for k, v in (("@BROKERS@", e["brokers"]), ("@CH_HOST@", e["host"]), ("@CH_PORT@", str(e["port"])),
                     ("@CH_DATABASE@", e["database"]), ("@CH_USER@", e["user"])):
            text = text.replace(k, v)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        with open(out, "w") as f:
            f.write(text)
        return out

    def sql(self, job):
        if job not in self.rendered:
            self.rendered[job] = self.render(job, os.path.join(WORK, "jobs", job, "job.sql"))
        return self.rendered[job]

    def edited(self, job, name, replace):
        """The job's SQL with one piece of text replaced: another job."""
        with open(self.sql(job)) as f:
            text = f.read()
        for old, new in replace:
            if text.count(old) != 1:
                raise RuntimeError("%r occurs %d times in %s's SQL" % (old, text.count(old), job))
            text = text.replace(old, new)
        out = os.path.join(WORK, "jobs", job, name + ".sql")
        with open(out, "w") as f:
            f.write(text)
        return out

    @staticmethod
    def ddl(job):
        return os.path.join(HERE, "jobs", job + ".ddl.sql")

    @staticmethod
    def reference(job):
        program = os.path.join(HERE, "references", job + "_reference.py")
        return ["--reference-cmd=%s %s" % (sys.executable, program), "--reference-file=%s" % program]

    @staticmethod
    def server():
        return ["--clickhouse-server=%s" % CLICKHOUSE]

    @staticmethod
    def builds_args(role, b):
        out = ["--%s-clink=%s" % (role, b["clink"]), "--%s-node=%s" % (role, b["node"])]
        return out + (["--%s-submit-sql=%s" % (role, b["submit"])] if b.get("submit") else [])

    def wrapped(self, base, name, fault, target="submit"):
        """`base` with one program replaced by a faults.py wrapper."""
        d = os.path.join(WORK, "fixtures", name)
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, os.path.basename(base[target]))
        faults.write(path, base[target], fault)
        return dict(base, **{target: path})

    # ---- running the workflow ------------------------------------------------------

    def audit(self, argv, name, interrupt_after=None, env=None):
        full = dict(os.environ, PYTHONPATH=os.pathsep.join((AUDIT, REFERENCE)),
                    PYTHONDONTWRITEBYTECODE="1", **(env or {}))
        log = os.path.join(RESULTS, "logs", name + ".log")
        cmd = [sys.executable, "-m", "clink_audit", "upgrade"] + argv
        with open(os.path.join(RESULTS, "commands.txt"), "a") as f:
            f.write("%s: PYTHONPATH=%s %s\n" % (name, full["PYTHONPATH"], " ".join(
                "'%s'" % a if " " in a else a for a in cmd)))
        t0 = time.monotonic()
        with open(log, "wb") as out:
            p = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, env=full)
            if interrupt_after is not None:
                # SIGINT once `interrupt_after()` says the moment has come: a
                # condition of the run, not a delay, so that a faster machine
                # does not finish first.
                give_up = time.monotonic() + 600
                while p.poll() is None and not interrupt_after() and time.monotonic() < give_up:
                    time.sleep(0.02)
                p.send_signal(signal.SIGINT)
            code = p.wait(timeout=1800)
        secs = time.monotonic() - t0
        self.costs[name] = {"seconds": round(secs, 1), "exit": code}
        with open(log, errors="replace") as f:
            return code, f.read()

    def _keep(self, ev, out, code, text):
        ev.code, ev.text = code, text
        if os.path.isfile(os.path.join(out, "evidence.json")):
            ev.dir = out
            ev.digest = next((line.split()[1] for line in text.split("\n")
                              if line.startswith("  digest ")), None)
            ev.tree = tree(out)
            with open(os.path.join(RESULTS, "digests", ev.name + ".sha256"), "w") as f:
                f.write("%s\n" % ev.digest)
            self.costs["record-" + ev.name if "record-" + ev.name in self.costs
                       else "import-" + ev.name]["evidence_bytes"] = sum(
                os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(out) for f in fs)
        self.evidence[ev.name] = ev
        return ev

    def record(self, name, job, base, cut, end, seed=1, ambiguous=False, sql=None, extra=(),
               reference=True):
        """Evidence the baseline records now, over the workload's log."""
        if name in self.evidence:
            return self.evidence[name]
        w, log = self.workload(job, seed, ambiguous)
        sql = sql or self.sql(job)
        out = os.path.join(WORK, "evidence", name)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        argv = ["record", "--sql=%s" % sql, "--parallelism=%d" % JOBS[job]["parallelism"],
                "--destination-ddl=%s" % self.ddl(job), "--source-log=%s" % log,
                "--savepoint-at=%s" % pairs(w.cuts[cut]["positions"]),
                "--continue-to=%s" % pairs(w.ends[end]["positions"]),
                "--out=%s" % out, "--tools-clink=%s" % HEAD["clink"]]
        argv += self.server() + self.builds_args("baseline", base)
        argv += (self.reference(job) if reference else []) + list(extra)
        code, text = self.audit(argv, "record-" + name)
        return self._keep(Evidence(name, job, sql, seed=seed, cut=cut, end=end, workload=w,
                                   base=base, ambiguous=ambiguous), out, code, text)

    def import_(self, name, job, base, checkpoints, job_id, checkpoint, log, sql, to=None,
                history=("--history-from-job-start",), extra=(), reference=True,
                parallelism=None, **more):
        """Evidence made from a savepoint that already exists."""
        if name in self.evidence:
            return self.evidence[name]
        out = os.path.join(WORK, "evidence", name)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        argv = ["import", "--sql=%s" % sql,
                "--parallelism=%d" % (parallelism or JOBS[job]["parallelism"]),
                "--destination-ddl=%s" % self.ddl(job), "--checkpoint-dir=%s" % checkpoints,
                "--job=%d" % job_id, "--checkpoint=%d" % checkpoint, "--source-log=%s" % log,
                "--out=%s" % out, "--tools-clink=%s" % HEAD["clink"]]
        argv += ["--continue-to=%s" % pairs(to)] if to else []
        argv += list(history) + self.builds_args("baseline", base)
        argv += (self.reference(job) if reference else []) + list(extra)
        code, text = self.audit(argv, "import-" + name)
        return self._keep(Evidence(name, job, sql, base=base, **more), out, code, text)

    def check(self, name, ev, base, cand, extra=(), sql=None, digest=None, evidence_dir=None,
              reference=True, interrupt_after=None, services=None, env=None):
        out = os.path.join(WORK, "checks", name)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        argv = ["check", "--sql=%s" % (sql or ev.sql), "--evidence=%s" % (evidence_dir or ev.dir),
                "--evidence-digest=%s" % (digest or ev.digest), "--out=%s" % out,
                "--tools-clink=%s" % HEAD["clink"]]
        argv += (services or self.server()) + self.builds_args("baseline", base)
        argv += self.builds_args("candidate", cand)
        argv += (self.reference(ev.job) if reference else []) + list(extra)
        code, _ = self.audit(argv, "check-" + name, interrupt_after, env)
        report = None
        if os.path.isfile(os.path.join(out, "report.json")):
            with open(os.path.join(out, "report.json")) as f:
                report = json.load(f)
        return code, report, out

    def clean_check(self, ev):
        """`ev` checked with the build that made it as baseline and candidate,
        and no fault: once, whoever asks."""
        if ev.name not in self.clean:
            self.clean[ev.name] = self.check("clean-" + ev.name, ev, ev.base, ev.base)
        return self.clean[ev.name]

    # ---- outcomes -----------------------------------------------------------------

    def expect(self, what, expected, observed, ok):
        self.outcomes.append({"scenario": self.scenario, "check": what, "expected": expected,
                              "observed": observed, "ok": bool(ok)})
        print("  %s %s: %s" % ("ok  " if ok else "FAIL", what,
                               " ".join(str(observed).split())[:300]))
        return bool(ok)

    @staticmethod
    def verdicts(report):
        return {c["id"]: c["verdict"] for c in (report or {}).get("checks", [])}

    @staticmethod
    def reason(report, cid):
        for c in (report or {}).get("checks", []):
            if c["id"] == cid:
                return c["reason"]
        return ""

    def outcome(self, code, report, exit_want, verdicts_want, reasons=()):
        v = self.verdicts(report)
        self.expect("exit", exit_want, code, code == exit_want)
        for cid, want in verdicts_want.items():
            self.expect(cid, want, "%s: %s" % (v.get(cid), self.reason(report, cid)[:240]),
                        v.get(cid) == want)
        for cid, needle in reasons:
            r = self.reason(report, cid)
            self.expect("%s names %r" % (cid, needle), needle, r[:300], needle in r)
        if report and v.get("evidence.integrity") == "passed":
            self.expect("evidence.unchanged", "passed", v.get("evidence.unchanged"),
                        v.get("evidence.unchanged") == "passed")
            self.expect("isolation proven before any build ran", "passed", v.get("isolation"),
                        v.get("isolation") == "passed")

    def made(self, ev, exit_want=0, reference="passed"):
        """An evidence set that should have been written."""
        self.expect("%s: evidence written" % ev.name, "exit %d" % exit_want,
                    "exit %s%s" % (ev.code, "" if ev.made else ": " + ev.text.strip()[-300:]),
                    ev.made and ev.code == exit_want)
        if ev.made and reference:
            line = next((l.strip() for l in ev.text.split("\n")
                         if l.strip().startswith("reference.savepoint:")), "")
            self.expect("%s: the reference at the savepoint" % ev.name, reference, line[:260],
                        line.startswith("reference.savepoint: " + reference))
        return ev.made

    def refused(self, ev, needle, how="not established"):
        """An evidence set that must not have been written, and how the
        command must say so: `failed` (exit 1: what was given is damaged or
        contradicts itself), `unsupported` or `not established` (exit 3:
        outside the contract, or evidence that is not there), `usage` (exit
        2). The command's own report must say the same."""
        exit_want = {"failed": 1, "usage": 2}.get(how, 3)
        self.expect("%s: not written" % ev.name, "exit %d, no evidence" % exit_want,
                    "exit %s, evidence %s" % (ev.code, "written" if ev.made else "not written"),
                    ev.code == exit_want and not ev.made)
        self.expect("%s: says why (%r)" % (ev.name, needle), needle, ev.text.strip()[-400:],
                    needle in ev.text)
        if how == "usage":
            return
        said = [line for line in ev.text.split("\n") if line.startswith(("import: ", "record: "))]
        self.expect("%s: refused as %s" % (ev.name, how), ": %s: " % how, (said or [""])[-1][:200],
                    any(": %s: " % how in line for line in said))
        work = os.path.join(WORK, "evidence", ev.name + ".work")
        doc = {}
        for name in ("import.json", "record.json"):
            if os.path.isfile(os.path.join(work, name)):
                with open(os.path.join(work, name)) as f:
                    doc = json.load(f)
        self.expect("%s: its report says the same" % ev.name,
                    "exit %d, evidence.written %s" % (
                        exit_want, {"not established": "unavailable"}.get(how, how)),
                    "exit %s, evidence.written %s" % (doc.get("exit"), next(
                        (c["verdict"] for c in doc.get("checks", [])
                         if c["id"] == "evidence.written"), None)),
                    doc.get("exit") == exit_want and any(
                        c["id"] == "evidence.written" and
                        c["verdict"] == {"not established": "unavailable"}.get(how, how)
                        for c in doc.get("checks", [])))

    def passes_clean(self, ev):
        """The defect removed: the same evidence, the same build, no fault."""
        code, report, _ = self.clean_check(ev)
        self.expect("with the defect removed, the same evidence passes (clean-%s)" % ev.name,
                    0, code, code == 0)

    def fault_applied(self, build, target, needle):
        log = faults.applied(build[target])
        text = json.dumps(log, sort_keys=True)
        self.expect("the fault was applied (%s)" % needle, "logged by the wrapper", text[:300],
                    bool(log) and needle in text)
        return log

    def designed(self, ev, out, cut=None, end=None):
        """The rows the layout was designed to produce against the reference's
        and each build's: three accounts of one continuation."""
        w = ev.workload
        cut, end = cut or ev.cut, end or ev.end
        rows = (workloads.rows_between(w, cut, end) if ev.job == "parcel_labels"
                else w.designed_rows(cut, end))
        with open(os.path.join(out, "runs", "reference-check-result.json")) as f:
            ref = json.load(f)
        columns = ref["continuation"]["columns"]
        want = bag(rows, columns)
        got = bag([dict(zip(columns, map(uncell, r))) for r in ref["continuation"]["rows"]], columns)
        self.expect("the reference's rows are the layout's designed rows", "%d rows" % len(rows),
                    "%d rows, %d differ" % (sum(got.values()), sum(((want - got) + (got - want)).values())),
                    want == got)
        for side in ("baseline", "candidate"):
            with open(os.path.join(out, "runs", side, "output.jsonl")) as f:
                cells = [json.loads(line) for line in f if line.strip()]
            mine = bag([dict(zip(columns, map(uncell, r))) for r in cells], columns)
            self.expect("the %s's rows are the layout's designed rows" % side, "%d rows" % len(rows),
                        "%d rows, %d differ" % (sum(mine.values()),
                                                sum(((want - mine) + (mine - want)).values())),
                        want == mine)
        if ev.job != "parcel_labels":
            # And the state: the windows open at the savepoint and those
            # still open at the continuation's end.
            for what, said, held in (
                    ("open at the savepoint", ref["savepoint"]["windows"], w.designed_open(cut)),
                    ("still open at the end", ref["final"]["windows"], w.designed_final(cut, end))):
                want, got = bag(held, columns), bag(logical_rows(w, said), columns)
                self.expect("the reference's windows %s are the layout's" % what,
                            "%d window(s)" % len(held),
                            "%d window(s), %d differ" % (
                                sum(got.values()), sum(((want - got) + (got - want)).values())),
                            want == got)
        return rows, columns

    def unexercised(self, ev, out, cut=None, end=None):
        """What the continuation puts to use of the restored state, by the
        layout's own account and by the reference's: the windows it leaves
        unused, and which partitions' watermark progress its end depends on."""
        w = ev.workload
        cut, end = cut or ev.cut, end or ev.end
        windows, progress = w.designed_unexercised(cut, end), w.designed_progress(cut, end)
        with open(os.path.join(out, "runs", "reference-check-result.json")) as f:
            final = json.load(f)["final"]
        columns = [c for c in w.window[1]] + [w.window[2], w.window[3]] + [a[0] for a in w.window[4]]
        want = bag(windows, columns)
        got = bag(logical_rows(w, final["unexercised"]["windows"]), columns)
        self.expect("the reference names the windows the layout leaves unexercised",
                    "%d window(s)" % len(windows),
                    "%d window(s), %d differ" % (
                        sum(got.values()), sum(((want - got) + (got - want)).values())),
                    want == got)
        self.expect("the reference says which partitions' restored watermark progress the "
                    "watermark's end depends on, as the layout does", progress, final["progress"],
                    final["progress"] == progress)
        return windows, progress

    # ---- the end ---------------------------------------------------------------------

    def stop_started(self, everything=False):
        for stop in reversed(self.started + (self.kept if everything else [])):
            try:
                stop()
            except Exception as e:  # noqa: BLE001 - every other one is still stopped
                print("  (stopping a service: %s)" % e)
        self.started = []
        if everything:
            self.kept = []

    def write(self):
        unchanged = {}
        for name, ev in self.evidence.items():
            if ev.made:
                unchanged[name] = tree(ev.dir) == ev.tree
        self.scenario = "evidence"
        for name, same in sorted(unchanged.items()):
            self.expect("evidence %s unchanged by every command that read it" % name, True, same, same)
        with open(os.path.join(RESULTS, "scenarios.json"), "w") as f:
            json.dump(self.outcomes, f, indent=1)
        with open(os.path.join(RESULTS, "costs.json"), "w") as f:
            json.dump(self.costs, f, indent=1, sort_keys=True)
        with open(os.path.join(RESULTS, "not-run.json"), "w") as f:
            json.dump(self.not_run, f, indent=1)
        with open(os.path.join(RESULTS, "evidence.json"), "w") as f:
            json.dump({n: {"path": e.dir, "digest": e.digest, "tree_sha256": e.tree, "job": e.job,
                           "exit": e.code} for n, e in sorted(self.evidence.items())}, f, indent=1)
        failed = [o for o in self.outcomes if not o["ok"]]
        bad = sorted({o["scenario"] for o in failed})
        repro = ["%s: ONLY=%s%s WORK=<a new directory> %s" % (
            s, s, " SEEDS=%s" % ",".join(map(str, SEEDS)) if s == "seeds" else "",
            os.path.join("examples", "sql-upgrade-check", "run.sh")) for s in bad if s != "evidence"]
        with open(os.path.join(RESULTS, "failures.json"), "w") as f:
            json.dump({"scenarios": bad, "reproduce": repro, "seeds": self.failing}, f, indent=1)
        whole = not QUICK and not ONLY
        if failed or not self.outcomes:
            verdict = "NOT QUALIFIED"
        elif not whole:
            verdict = "PASSED (%s; not a qualification)" % (
                "the bounded subset" if QUICK and not ONLY else "the scenarios selected")
        elif self.not_run:
            verdict = "INCOMPLETE (every expectation of the scenarios that ran was met; %d " \
                      "scenario(s) did not run)" % len(self.not_run)
        else:
            verdict = "QUALIFIED"
        lines = ["sql-upgrade-check: %s, %d of %d expectations met in %d scenario(s)" % (
            verdict, len(self.outcomes) - len(failed), len(self.outcomes), len(self.ran))]
        lines += ["  FAIL %s / %s: expected %s, observed %s" % (
            o["scenario"], o["check"], o["expected"], str(o["observed"])[:300]) for o in failed]
        lines += ["  reproduce %s" % r for r in repro]
        lines += ["  failing seed: %s" % json.dumps(s, sort_keys=True) for s in self.failing]
        lines += ["  NOT RUN %s: %s" % (n["scenario"], n["why"]) for n in self.not_run]
        with open(os.path.join(RESULTS, "summary.txt"), "w") as f:
            f.write("\n".join(lines) + "\n")
        print("\n".join(lines))
        if failed or not self.outcomes:
            return 1
        return 3 if whole and self.not_run else 0


# ---- stand-ins for what the job ran against ---------------------------------------------

def standin_broker(log_dir, upto):
    """clink-audit's replica used as a broker: the workload's topic as it
    stood when each partition held `upto` records. Where a real broker is
    available the example uses one instead (imported-from-broker)."""
    from clink_audit.upgrade import kafka_replica, retained_log
    log = retained_log.load(log_dir)
    parts = []
    for p in log.partitions:
        recs = [kafka_replica.Record(r.offset, r.timestamp if r.timestamp is not None else -1,
                                     r.ts_type, r.key, r.value, r.headers)
                for r in log.records[p] if r.offset < upto[p]]
        parts.append(kafka_replica.Partition(p, log.ranges[p][0], upto[p], recs))
    rep = kafka_replica.Replica(log.cluster_id, [kafka_replica.Topic(log.topic, log.topic_id, parts)])
    rep.start()
    return rep


def production_clickhouse(q, name, job, stops=None):
    """A ClickHouse server of the example's own, holding the job's
    destination table: what the job wrote to before any check began."""
    from clink_audit.upgrade import clickhouse
    root = os.path.join(WORK, "production", name)
    password = hashlib.sha256(("production/%s/%d" % (name, os.getpid())).encode()).hexdigest()[:24]
    server = clickhouse.start(CLICKHOUSE, root, list, password,
                              (origin.free_port(), origin.free_port()), lambda: None, [])
    (q.started if stops is None else stops).append(server.stop)
    with open(q.ddl(job)) as f:
        clickhouse.create(server, clickhouse.Destination(f.read()), PRODUCTION["database"])
    return server, password


def production_rows(server, job):
    table = "%s.%s" % (PRODUCTION["database"], JOBS[job]["table"])
    return server.query("SELECT count(), sum(cityHash64(*)) FROM %s" % table).strip()


def origin_savepoint(q, name, job, base, cut, seed=1, submit_args=()):
    """The job run by `base` against a stand-in broker and a production
    ClickHouse of the example's own, a savepoint taken at `cut`, the job
    stopped: what exists before any validation command starts. Returns what
    was left behind. The stand-ins stay up until the run ends, as a job's
    own cluster would, and every scenario that imports from them shares
    them."""
    cached = q.origins
    if name in cached:
        return cached[name]
    w, log = q.workload(job, seed)
    at = w.cuts[cut]["positions"]
    broker = standin_broker(log, at)
    q.kept.append(broker.stop)
    server, password = production_clickhouse(q, name, job, q.kept)
    root = os.path.join(WORK, "origin", name)
    sql = q.render(job, os.path.join(root, "job.sql"), brokers=broker.bootstrap, host="127.0.0.1",
                   port=server.native_port, database=PRODUCTION["database"], user="default")
    made = origin.run(base, HEAD["clink"], sql, name, JOBS[job]["parallelism"],
                      os.path.join(root, "cluster"), at, env={JOBS[job]["password_env"]: password},
                      submit_args=submit_args)
    made.update(sql=sql, broker=broker, server=server, workload=w, log=log, cut=cut, job_name=job,
                written=production_rows(server, job), broker_before=broker.stats())
    with open(os.path.join(root, "origin.json"), "w") as f:
        json.dump({k: made[k] for k in ("checkpoints", "job", "checkpoint", "positions",
                                        "savepoints_taken", "written")}, f, indent=1)
    cached[name] = made
    return made


def untouched(q, made, during):
    """What the stand-ins saw while `during` ran: nothing may have changed."""
    before_rows, before = made["written"], made["broker"].stats()
    result = during()
    after = made["broker"].stats()
    q.expect("the job's own destination holds what it held before the check",
             before_rows, production_rows(made["server"], made["job_name"]),
             production_rows(made["server"], made["job_name"]) == before_rows)
    q.expect("the job's own broker saw no connection and no offset commit during the check",
             "%d connection(s), %d commit(s)" % (before["connections"], len(before["offset_commits"])),
             "%d connection(s), %d commit(s)" % (after["connections"], len(after["offset_commits"])),
             after["connections"] == before["connections"] and
             len(after["offset_commits"]) == len(before["offset_commits"]))
    return result


def cut_log(q, name, job, seed, start):
    """The workload's log as it would be retained once the topic no longer
    reaches the job's start: each partition from `start` on."""
    from clink_reference import retained
    w, log = q.workload(job, seed)
    full = retained.load(log)
    out = os.path.join(WORK, "logs", name)
    if not os.path.isdir(out):
        retained.write(out, full.topic, full.cluster_id, full.topic_id,
                       {p: (start.get(p, full.ranges[p][0]), full.ranges[p][1],
                            list(full.records(p, start.get(p, full.ranges[p][0]))))
                        for p in full.partitions})
    return out


def leftover(path):
    r = subprocess.run(["ps", "-axo", "pid=,command="], capture_output=True, text=True)
    return [line.strip()[:160] for line in r.stdout.splitlines()
            if path in line and ("clink_node" in line or "clickhouse" in line)]


# ---- scenarios ----------------------------------------------------------------------------

SCENARIOS = []


def scenario(name, about, quick=False, needs=()):
    def register(fn):
        SCENARIOS.append((name, about, quick, tuple(needs), fn))
        return fn
    return register


def main_evidence(q, job="city_fares", cut=None, end=None, seed=1):
    """The evidence most scenarios check against: head recording `job` at its
    main cut, continued to its main end."""
    cut, end = cut or JOBS[job]["cut"], end or JOBS[job]["end"]
    name = "%s-%s-%s%s" % (job, cut, end, "" if seed == 1 else "-s%d" % seed)
    ev = q.record(name, job, HEAD, cut, end, seed=seed)
    if not ev.made:
        raise RuntimeError("evidence %s was not written (exit %s): %s" % (name, ev.code,
                                                                         ev.text.strip()[-400:]))
    return ev


ALL_PASS = {"evidence.integrity": "passed", "builds.identity": "passed",
            "builds.capabilities": "passed", "services": "passed", "plan.supported": "passed",
            "relocation": "passed", "evidence.readable": "passed", "schema.candidate": "passed",
            "reference.savepoint": "passed", "restore.exercised": "passed",
            "restore.baseline": "passed",
            "restore.candidate": "passed", "recovery.baseline": "passed",
            "recovery.candidate": "passed", "behaviour.output": "passed",
            "behaviour.state": "passed", "reference.candidate": "passed"}


def control(q, job, cut=None, end=None, seed=1):
    ev = main_evidence(q, job, cut, end, seed)
    q.made(ev)
    code, report, out = q.clean_check(ev)
    q.outcome(code, report, 0, ALL_PASS)
    if code == 0:
        rows, _ = q.designed(ev, out)
        w = ev.workload
        opened = len(w.designed_open(ev.cut)) if ev.job != "parcel_labels" else 0
        line = next((l for l in ev.text.split("\n") if l.strip().startswith("savepoint:")), "")
        q.expect("the savepoint holds the windows the layout opens at %s" % ev.cut,
                 "%d open window(s)" % opened, line.strip()[-60:],
                 "%d open window(s)" % opened in line)
        if ev.job != "parcel_labels":
            edges = w.boundaries()
            q.expect("the layout holds records on a window's first and last millisecond, out of "
                     "order inside the lag, and late", "each kind present", edges,
                     all(edges[k] > 0 for k in ("first_ms", "last_ms", "out_of_order", "late")))
            windows, _ = q.unexercised(ev, out)
            q.expect("the continuation puts every window the savepoint holds to use",
                     "none unexercised", "%d window(s)" % len(windows), not windows)
    return ev, code, report, out


@scenario("control", "the same build as baseline and candidate, city fares: a keyed window at "
                     "parallelism 2 over three partitions, the windows of three ten-second "
                     "spans open at the savepoint", quick=True)
def s_control(q):
    ev, code, report, out = control(q, "city_fares")
    if code != 0:
        return
    with open(os.path.join(out, "runs", "candidate", "output.jsonl")) as f:
        rows = {tuple(json.loads(line)[:1] + json.loads(line)[3:]) for line in f if line.strip()}
    # The numeric edges, each carried across the restore in two halves.
    for city, cells, what in (
            ("Maxima", ("I2", "D1999999999999999998@2", "I9223372036854775807"),
             "a BIGINT sum exactly at its greatest value"),
            ("Minima", ("I2", "D-1999999999999999998@2", "I-9223372036854775808"),
             "a BIGINT sum exactly at its least value"),
            ("Overa", ("I2", "D2@2", "N"), "a BIGINT sum one past its range is NULL"),
            ("Nullis", ("I2", "N", "N"), "sums of nothing but NULL are NULL")):
        q.expect(what, (city,) + cells, sorted(r for r in rows if r[0] == "S" + city),
                 ("S" + city,) + cells in rows)


@scenario("control-shelf-totals", "another job of the user's: two group keys, allowed lateness, "
          "DECIMAL(38, 4), parallelism 3 over two partitions (one source subtask owns none)",
          quick=True)
def s_control_shelf(q):
    ev, code, report, out = control(q, "shelf_totals")
    if code != 0:
        return
    with open(os.path.join(out, "runs", "candidate", "output.jsonl")) as f:
        rows = {tuple(json.loads(line)) for line in f if line.strip()}
    vault = sorted(r for r in rows if r[0] == "Svault")
    q.expect("DECIMAL(38, 4)'s greatest value and BIGINT's, exactly",
             ("I9223372036854775807", "D99999999999999999999999999999999999999@4"),
             vault, any(r[1] == "I9001" and r[5:] == ("I9223372036854775807",
                                                      "D99999999999999999999999999999999999999@4")
                        for r in vault))
    q.expect("a decimal sum past 38 digits and an integer sum past BIGINT are NULL", ("N", "N"),
             vault, any(r[1] == "I9002" and r[5:] == ("N", "N") for r in vault))
    with open(os.path.join(ev.dir, "evidence.json")) as f:
        doc = json.load(f)
    subtasks = sorted({p["subtask"] for p in doc["checkpoint"]["participants"] if p["node"].startswith("src")})
    held = [p["subtask"] for p in doc["checkpoint"]["participants"]
            if p["node"].startswith("src") and (p["rows"] or 0) > 1]
    q.expect("three source subtasks, one of which owns no partition", "3 subtasks, 2 with positions",
             "%d subtasks, %d with positions" % (len(subtasks), len(held)),
             len(subtasks) == 3 and len(held) == 2)


@scenario("control-parcel-labels", "a record-wise job: filters, CASE, CAST, three-valued logic, "
          "TIMESTAMP(3), NULLs, and an identical row owed three times", quick=True)
def s_control_parcels(q):
    ev, code, report, out = control(q, "parcel_labels")
    if code != 0:
        return
    with open(os.path.join(out, "runs", "candidate", "output.jsonl")) as f:
        rows = collections.Counter(tuple(json.loads(line)) for line in f if line.strip())
    twins = [n for r, n in rows.items() if "Stwin" in r]
    q.expect("the scan sent twice after the savepoint is written twice, not merged", [2], twins,
             twins == [2])


@scenario("savepoint-positions", "savepoints at other positions, each with another population of "
          "open windows: a watermark one millisecond short of a window's end and exactly on it, "
          "and inside a window's allowed lateness")
def s_positions(q):
    for job, cut, end in (("city_fares", "A", "all"), ("city_fares", "E1", "all"),
                          ("city_fares", "E2", "all"), ("shelf_totals", "A", "to-B"),
                          ("shelf_totals", "E1", "all"), ("shelf_totals", "E2", "all")):
        print(" %s from %s to %s" % (job, cut, end))
        control(q, job, cut, end)


@scenario("empty-output", "a continuation that is read and writes nothing: every record filtered "
          "out, and no window closing", quick=True)
def s_empty(q):
    for job, cut, end in (("parcel_labels", "A", "filtered"), ("city_fares", "B", "short")):
        if QUICK and job == "city_fares":
            continue
        ev, code, report, out = control(q, job, cut, end)
        r = q.reason(report, "recovery.candidate")
        q.expect("%s: records were read and no row written" % job, "0 row(s) written", r[:200],
                 "0 row(s) written" in r and "(0 record(s)" not in r)


@scenario("quiet-partition", "a partition that delivers nothing after the restore holds every "
          "window open, whatever the others deliver; it was the least at the savepoint, so "
          "nothing here depends on its restored progress, and the report says so")
def s_quiet(q):
    ev, code, report, out = control(q, "city_fares", "B", "quiet")
    r = q.reason(report, "reference.candidate")
    q.expect("no window closed and the watermark stayed at the savepoint's", "watermark 1760000017000",
             r[:260], "0 rows" in r and "watermark 1760000017000" in r)
    said = q.reason(report, "restore.exercised")
    q.expect("the report says the result does not depend on the quiet partition's progress",
             "partition(s) 2, which deliver nothing while the watermark stays",
             said[-420:], "partition(s) 2, which deliver nothing while the watermark stays where "
             "the savepoint left it" in said)


@scenario("carried-progress", "a partition that was ahead at the savepoint and delivers nothing "
          "after it: the others pass the savepoint's watermark and the watermark follows them as "
          "far as the quiet partition's progress from before the restore allows, so a window "
          "closes that would stay open had the progress been lost", quick=True)
def s_carried(q):
    ev, code, report, out = control(q, "city_fares", "B", "carried")
    if not report:
        return
    w = ev.workload
    r = q.reason(report, "reference.candidate")
    q.expect("the watermark ended at 29 000, where the quiet partition's restored progress puts "
             "it, and the first window's rows were written", "watermark 1760000029000, rows",
             r[:260], "watermark 1760000029000" in r and "0 rows" not in r)
    q.expect("the layout has the end depend on partition 0's progress alone",
             {"decisive": [0], "superseded": [1, 2], "idle": []}, w.designed_progress("B", "carried"),
             w.designed_progress("B", "carried") == {"decisive": [0], "superseded": [1, 2],
                                                     "idle": []})
    said = q.reason(report, "restore.exercised")
    q.expect("the report says which restored progress the result depends on",
             "depends on the restored progress of partition(s) 0", said[-420:],
             "the watermark's end depends on the restored progress of partition(s) 0" in said)
    with open(os.path.join(out, "report.txt")) as f:
        text = f.read()
    held = len(w.designed_open("B"))
    q.expect("and states it with the subject of the result", "a coverage line",
             next((l.strip() for l in text.split("\n") if l.strip().startswith("coverage")), ""),
             "coverage  %d of %d open window(s) put to use; the result depends on the restored "
             "watermark progress of partition(s) 0 and not on that of 1, 2" % (held, held) in text)


@scenario("unexercised-state", "a continuation that leaves restored windows unused: it neither "
          "closes them nor adds to their groups. The builds agree with each other and with the "
          "reference, and the check is not established for the windows nothing was done with",
          quick=True)
def s_unexercised(q):
    layout = q.workload("city_fares")[0]
    for end in ("touch", "silent"):
        if QUICK and end != "touch":
            continue
        needle = "%d of the %d window(s) open at the savepoint" % (
            len(layout.designed_unexercised("B", end)), len(layout.designed_open("B")))
        print(" city_fares from B to %s" % end)
        ev = q.record("city_fares-B-%s" % end, "city_fares", HEAD, "B", end)
        if not q.made(ev):
            continue
        said = [l.strip() for l in ev.text.split("\n")]
        q.expect("recording says at once what a check of this set will not establish",
                 "restore.exercised: unavailable",
                 next((l[:200] for l in said if l.startswith("restore.exercised:")), ""),
                 any(l.startswith("restore.exercised: unavailable") for l in said))
        q.expect("and that its exit status says only that the set was written",
                 "note: exit status 0 says this set was written whole",
                 next((l[:200] for l in said if l.startswith("note:")), ""),
                 any(l.startswith("note: exit status 0 says this set was written whole")
                     and "restore.exercised" in l for l in said))
        code, report, out = q.clean_check(ev)
        q.outcome(code, report, 3, dict(ALL_PASS, **{"restore.exercised": "unavailable"}),
                  (("restore.exercised", needle),))
        if not report or not os.path.isfile(os.path.join(out, "runs", "reference-check-result.json")):
            continue
        windows, progress = q.unexercised(ev, out)
        q.expect("the layout leaves windows unexercised on the way to %s" % end,
                 "at least one window", "%d window(s)" % len(windows), bool(windows))
        if end == "silent":
            said = q.reason(report, "restore.exercised")
            q.expect("the partition that delivers nothing is said to decide nothing",
                     "partition(s) 1, which deliver nothing", "%s; %s" % (progress, said[-300:]),
                     progress["idle"] == [1] and "partition(s) 1, which deliver nothing while "
                     "the watermark stays where the savepoint left it" in said)
        q.designed(ev, out)


@scenario("prior-release", "the pinned prior release as the baseline and this build as the "
          "candidate, for each of the three jobs", needs=("prior",))
def s_prior(q):
    P = prior()
    for job in JOBS:
        print(" %s" % job)
        cut, end = JOBS[job]["cut"], JOBS[job]["end"]
        ev = q.record("prior-%s-%s-%s" % (job, cut, end), job, P, cut, end)
        if not q.made(ev):
            continue
        code, report, out = q.check("prior-release-" + job, ev, P, HEAD)
        q.outcome(code, report, 0, ALL_PASS)
        ids = (report or {}).get("builds", {})
        b = ids.get("baseline", {}).get("self_reported", {})
        c = ids.get("candidate", {}).get("self_reported", {})
        q.expect("the version pair, by each build's own account",
                 "two different commits", "%s (%s) -> %s (%s)" % (b.get("version"), b.get("git_sha"),
                                                                  c.get("version"), c.get("git_sha")),
                 b.get("git_sha") and c.get("git_sha") and b.get("git_sha") != c.get("git_sha"))
        q.expect("the baseline is the release's own commit, built clean from its tag",
                 PRIOR_COMMIT or "the pinned commit", "%s, clean %s" % (b.get("git_sha"),
                                                                        b.get("git_clean")),
                 bool(PRIOR_COMMIT) and b.get("git_sha") == PRIOR_COMMIT and b.get("git_clean") is True)
        if code == 0:
            q.designed(ev, out)


@scenario("imported-savepoint", "a savepoint that exists before any validation command starts: "
          "the job run against a broker and a destination of its own, stopped, then imported "
          "with its SQL and a retained log, and checked", quick=True)
def s_imported(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    w = made["workload"]
    q.expect("the job stood at the layout's cut when its savepoint was taken", w.cuts["B"]["positions"],
             made["positions"], made["positions"] == w.cuts["B"]["positions"])
    q.expect("the job had already written rows to its own destination", "rows", made["written"],
             not made["written"].startswith("0"))
    keep = separate_loopback()
    if not keep:
        # One loopback for everything here: a check refuses to run while the
        # job's own endpoints answer on it, so they are stopped first.
        made["broker"].stop()
        made["server"].stop()

    def flow():
        ev = q.import_("imported-city-fares-B", "city_fares", base, made["checkpoints"], made["job"],
                       made["checkpoint"], made["log"], made["sql"], to=w.ends["all"]["positions"],
                       cut="B", end="all", workload=w, seed=1)
        if not q.made(ev):
            return None
        with open(os.path.join(ev.dir, "evidence.json")) as f:
            doc = json.load(f)
        q.expect("the evidence records an imported savepoint", "imported",
                 doc["checkpoint"]["origin"], doc["checkpoint"]["origin"] == "imported")
        code, report, out = q.check("imported-savepoint", ev, base, HEAD)
        q.outcome(code, report, 0, ALL_PASS)
        if code == 0:
            q.designed(ev, out)
        return ev

    if keep:
        untouched(q, made, flow)
    else:
        flow()
        print("  (the job's own endpoints were stopped for the check: this isolation gives a "
              "run no loopback of its own)")
    q.expect("the savepoint's directory is as the job left it", made.setdefault(
        "tree", tree(made["checkpoints"])), tree(made["checkpoints"]),
        tree(made["checkpoints"]) == made["tree"])


@scenario("imported-from-broker", "the same, against a real Kafka broker: the topic produced, the "
          "job run by the prior release, more produced after its savepoint, the log retained "
          "with python -m clink_reference.retain, and the broker's group offsets compared "
          "before and after the check", needs=("prior", "kafka"))
def s_broker(q):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic
    job, cut = "shelf_totals", "B"
    w, _ = q.workload(job)
    topic = JOBS[job]["topic"]
    admin = AdminClient({"bootstrap.servers": KAFKA})
    admin.create_topics([NewTopic(topic, num_partitions=len(w.records), replication_factor=1)])[
        topic].result(timeout=30)
    producer = Producer({"bootstrap.servers": KAFKA, "linger.ms": 0, "enable.idempotence": True})

    def produce(lo, hi):
        for p, recs in sorted(w.records.items()):
            for key, value, ts in recs[lo[p]:hi[p]]:
                producer.produce(topic, value=value, key=key, partition=p, timestamp=ts)
        if producer.flush(30) != 0:
            raise RuntimeError("the broker did not take every record")

    at, end = w.cuts[cut]["positions"], w.ends["all"]["positions"]
    produce({p: 0 for p in at}, at)
    server, password = production_clickhouse(q, "shelf-totals-broker", job)
    root = os.path.join(WORK, "origin", "shelf-totals-broker")
    sql = q.render(job, os.path.join(root, "job.sql"), brokers=KAFKA, host="127.0.0.1",
                   port=server.native_port, database=PRODUCTION["database"], user="default")
    made = origin.run(prior(), HEAD["clink"], sql, "shelf-totals", JOBS[job]["parallelism"],
                      os.path.join(root, "cluster"), at, env={JOBS[job]["password_env"]: password})
    q.expect("the job stood at the layout's cut when its savepoint was taken", at, made["positions"],
             made["positions"] == at)
    produce(at, end)        # the topic goes on after the savepoint
    log = os.path.join(WORK, "logs", "shelf-totals-retained")
    env = dict(os.environ, PYTHONPATH=REFERENCE, PYTHONDONTWRITEBYTECODE="1")
    cmd = [sys.executable, "-m", "clink_reference.retain", "--bootstrap", KAFKA, "--topic", topic,
           "--out", log]
    with open(os.path.join(RESULTS, "commands.txt"), "a") as f:
        f.write("retain: PYTHONPATH=%s %s\n" % (REFERENCE, " ".join(cmd)))
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    with open(os.path.join(RESULTS, "logs", "retain.log"), "w") as f:
        f.write(r.stdout + r.stderr)
    q.expect("the topic was retained whole", 0, "exit %d: %s" % (r.returncode, (r.stdout + r.stderr)[-200:]),
             r.returncode == 0)
    if r.returncode != 0:
        return
    with open(os.path.join(log, "log.json")) as f:
        index = json.load(f)
    q.expect("the retained log carries the broker's own identity, not the layout's",
             "another cluster id and topic id", "%s / %s" % (index["cluster_id"], index["topic_id"]),
             index["cluster_id"] != w.cluster_id and index["topic_id"] != w.topic_id)

    def group():
        """The job's consumer group on the broker: its committed offsets, and
        every group the broker knows."""
        c = Consumer({"bootstrap.servers": KAFKA, "group.id": "shelf-totals",
                      "enable.auto.commit": False})
        try:
            got = c.committed([TopicPartition(topic, p) for p in sorted(at)], timeout=15)
            offsets = {tp.partition: tp.offset for tp in got}
        finally:
            c.close()
        known = admin.list_consumer_groups(request_timeout=15).result()
        return offsets, sorted(g.group_id for g in known.valid)

    # The offsets an operator's tooling would have committed for the job's
    # group: what a check must leave exactly where it is.
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "shelf-totals", "enable.auto.commit": False})
    try:
        c.commit(offsets=[TopicPartition(topic, p, at[p]) for p in sorted(at)], asynchronous=False)
    finally:
        c.close()
    before_group, before_rows = group(), production_rows(server, job)
    q.expect("the job's group holds committed offsets on the broker before the check", at,
             before_group, before_group[0] == at and "shelf-totals" in before_group[1])
    P = prior()
    ev = q.import_("imported-shelf-totals-broker", job, P, made["checkpoints"], made["job"],
                   made["checkpoint"], log, sql, cut=cut, end="all", workload=w, seed=1)
    if not q.made(ev):
        return
    if not separate_loopback():
        server.stop()
    code, report, out = q.check("imported-from-broker", ev, P, HEAD)
    q.outcome(code, report, 0, ALL_PASS)
    if code == 0:
        q.designed(ev, out)
    after_group = group()
    q.expect("the broker's consumer groups and the job's committed offsets are as they were "
             "before the import and the check", before_group, after_group,
             after_group == before_group)
    if separate_loopback():
        q.expect("the job's own destination holds what it held before the check", before_rows,
                 production_rows(server, job), production_rows(server, job) == before_rows)


@scenario("history", "what the reference is given to start from: the whole history, its own "
          "verified state at the log's start, nothing, and a claim of a whole history that is "
          "not one", quick=True)
def s_history(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    w, full = made["workload"], made["log"]
    a = w.cuts["A"]["positions"]
    if not separate_loopback():
        made["broker"].stop()
        made["server"].stop()
    # The reference's own state at A, written when a savepoint at A was seen
    # to equal it.
    state = os.path.join(WORK, "reference-states", "city-fares-A.json")
    os.makedirs(os.path.dirname(state), exist_ok=True)
    first = q.record("city_fares-A-all-with-state", "city_fares", HEAD, "A", "all",
                     extra=["--write-reference-state=%s" % state])
    if not q.made(first):
        return
    line = next((l for l in first.text.split("\n") if l.strip().startswith("reference state:")), "")
    q.expect("the reference's state at A was written with its hash", state, line.strip()[:200],
             os.path.isfile(state) and sha(state) in line)
    later = cut_log(q, "city_fares-from-A", "city_fares", 1, a)
    to = w.ends["all"]["positions"]
    common = dict(to=to, cut="B", end="all", workload=w, seed=1)

    print(" the log starts at A; the reference starts from its own state there")
    ev = q.import_("imported-from-state", "city_fares", base, made["checkpoints"], made["job"],
                   made["checkpoint"], later, made["sql"],
                   history=["--reference-state=%s" % state, "--reference-state-sha256=%s" % sha(state)],
                   **common)
    if q.made(ev):
        code, report, out = q.check("history-reference-state", ev, base, HEAD)
        q.outcome(code, report, 0, ALL_PASS)
        if code == 0:
            q.designed(ev, out)

    print(" the log starts at A and nothing says what came before")
    ev = q.import_("imported-no-history", "city_fares", base, made["checkpoints"], made["job"],
                   made["checkpoint"], later, made["sql"], history=[], **common)
    if q.made(ev, reference="unavailable"):
        code, report, out = q.check("history-none", ev, base, HEAD)
        q.outcome(code, report, 3, {"restore.baseline": "passed", "restore.candidate": "passed",
                                    "behaviour.output": "passed", "behaviour.state": "passed",
                                    "reference.savepoint": "unavailable",
                                    "reference.candidate": "unavailable"},
                  (("reference.savepoint", "no history"),))

    print(" the log starts at A and is claimed to be the job's whole history")
    ev = q.import_("imported-false-history", "city_fares", base, made["checkpoints"], made["job"],
                   made["checkpoint"], later, made["sql"], **common)
    if q.made(ev, exit_want=1, reference="failed"):
        code, report, out = q.check("history-false-claim", ev, base, HEAD)
        q.outcome(code, report, 1, {"reference.savepoint": "failed"})

    print(" a reference state whose hash is not the one kept")
    ev = q.import_("imported-wrong-state", "city_fares", base, made["checkpoints"], made["job"],
                   made["checkpoint"], later, made["sql"],
                   history=["--reference-state=%s" % state, "--reference-state-sha256=%s" % ("0" * 64)],
                   **common)
    q.refused(ev, "hashes to", "usage")


@scenario("moved-evidence", "the evidence copied to another directory checks as it did",
          quick=True)
def s_moved(q):
    ev = main_evidence(q, "parcel_labels")
    dst = os.path.join(WORK, "elsewhere", "copied", "evidence")
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.copytree(ev.dir, dst, symlinks=True)
    code, report, out = q.check("moved-evidence", ev, HEAD, HEAD, evidence_dir=dst)
    q.outcome(code, report, 0, ALL_PASS)
    q.expect("the report names the copy", dst, (report or {}).get("evidence", {}).get("path"),
             (report or {}).get("evidence", {}).get("path") == dst)


@scenario("seeds", "the same layouts under other seeds: other keys, amounts and record counts "
          "between the same boundaries", quick=True)
def s_seeds(q):
    for seed in SEEDS:
        for job in JOBS:
            if QUICK and job != "city_fares":
                continue
            print(" %s, seed %d" % (job, seed))
            before = len([o for o in q.outcomes if not o["ok"]])
            control(q, job, seed=seed)
            if len([o for o in q.outcomes if not o["ok"]]) > before:
                q.failing.append({"job": job, "seed": seed,
                                  "workload": "python3 %s --job %s --seed %d --describe" % (
                                      os.path.join("examples", "sql-upgrade-check", "workloads.py"),
                                      job, seed),
                                  "reproduce": "ONLY=seeds SEEDS=%d %s" % (seed, os.path.join(
                                      "examples", "sql-upgrade-check", "run.sh"))})


@scenario("named-server", "a disposable ClickHouse server the caller already runs on loopback, "
          "its password in the environment", needs=("shared-loopback",))
def s_named(q):
    from clink_audit.upgrade import clickhouse
    ev = main_evidence(q, "parcel_labels")
    password = hashlib.sha256(("named/%d" % os.getpid()).encode()).hexdigest()[:24]
    server = clickhouse.start(CLICKHOUSE, os.path.join(WORK, "named-server"), list, password,
                              (origin.free_port(), origin.free_port()), lambda: None, [])
    q.started.append(server.stop)
    code, report, out = q.check(
        "named-server", ev, HEAD, HEAD, env={"SUC_NAMED_SERVER_PASSWORD": password},
        services=["--clickhouse-endpoint=127.0.0.1:%d" % server.native_port,
                  "--clickhouse-http-port=%d" % server.http_port,
                  "--clickhouse-password-env=SUC_NAMED_SERVER_PASSWORD"])
    q.outcome(code, report, 0, ALL_PASS, (("services", "the caller named"),))
    left = server.query("SHOW DATABASES LIKE 'upgrade_%'").strip()
    q.expect("the check's databases are gone from the server afterwards", "", left, left == "")
    with open(os.path.join(out, "report.json")) as f:
        text = f.read()
    with open(os.path.join(out, "commands.json")) as f:
        text += f.read()
    q.expect("the password is in neither the report nor the commands kept", "absent",
             "present" if password in text else "absent", password not in text)

    # The same server named as disposable while the job's own SQL writes to
    # it: a build that ignored the relocation would write where the job does.
    print(" a server named as disposable that the job's own SQL names as its destination")
    sql = q.render("parcel_labels", os.path.join(WORK, "jobs", "parcel_labels", "own-server.sql"),
                   host="127.0.0.1", port=server.native_port)
    own = q.record("parcel_labels-A-all-own-server", "parcel_labels", HEAD, "A", "all", sql=sql)
    if not separate_loopback():
        # One loopback for everything: the server answers from a run already.
        q.refused(own, "can be reached from a restored run", "failed")
        return
    if not q.made(own):
        return
    before = server.query("SHOW DATABASES").strip()
    code, report, out = q.check(
        "named-server-is-the-destination", own, HEAD, HEAD,
        env={"SUC_NAMED_SERVER_PASSWORD": password},
        services=["--clickhouse-endpoint=127.0.0.1:%d" % server.native_port,
                  "--clickhouse-http-port=%d" % server.http_port,
                  "--clickhouse-password-env=SUC_NAMED_SERVER_PASSWORD"])
    q.outcome(code, report, 1, {"relocation": "failed", "restore.baseline": "unavailable",
                                "restore.candidate": "unavailable",
                                "reference.candidate": "unavailable"},
              (("relocation", "can be reached from a restored run"),
               ("relocation", "it is the server --clickhouse-endpoint names")))
    after = server.query("SHOW DATABASES").strip()
    q.expect("no build ran, and nothing of the check's is left on the server", before, after,
             after == before)
    ran = [c for c in ((report or {}).get("checks") or [])
           if c["id"].startswith(("restore.", "recovery.")) and c["verdict"] != "unavailable"]
    q.expect("no restore was attempted", "none", [c["id"] for c in ran] or "none", not ran)


# ---- defects --------------------------------------------------------------------------------

def defect(q, name, ev, fault, exit_want, verdicts, reasons=(), applied=None, target="submit"):
    """`ev` checked with head as the baseline and head with one fault as the
    candidate; then the fault seen to have been applied, and removed."""
    cand = q.wrapped(HEAD, name, fault, target)
    code, report, out = q.check(name, ev, HEAD, cand)
    q.outcome(code, report, exit_want, verdicts, reasons)
    q.fault_applied(cand, target, applied or fault.get("edit") or fault["kind"])
    q.passes_clean(ev)
    return code, report, out


def window_operator(ev):
    with open(os.path.join(ev.dir, "evidence.json")) as f:
        return json.load(f)["plan"]["document"]["state_holders"]["windows"]


RESTORE_FAILED = {"restore.baseline": "passed", "restore.candidate": "failed",
                  "recovery.candidate": "unavailable", "reference.candidate": "unavailable"}


@scenario("fresh-start", "a candidate that submits the job without the restore: it starts "
          "empty and reads the topic from wherever its source would", quick=True)
def s_fresh(q):
    ev = main_evidence(q)
    defect(q, "fresh-start", ev, {"kind": "fresh-start"}, 1, RESTORE_FAILED,
           (("restore.candidate", "started fresh"),))


@scenario("missing-operator-state", "a candidate that restores with the window operator's "
          "state gone", needs=("pyarrow",))
def s_missing_state(q):
    ev = main_evidence(q)
    defect(q, "missing-operator-state", ev,
           {"kind": "state", "edit": "drop-operator", "operator": window_operator(ev)}, 1,
           RESTORE_FAILED, (("restore.candidate",
                             "%d missing" % len(ev.workload.designed_open(ev.cut))),))


@scenario("dropped-window", "a candidate that restores with one key's open windows gone",
          quick=True, needs=("pyarrow",))
def s_dropped(q):
    ev = main_evidence(q)
    defect(q, "dropped-window", ev,
           {"kind": "state", "edit": "drop-key", "operator": window_operator(ev)}, 1,
           RESTORE_FAILED, (("restore.candidate", "missing"),))


@scenario("lost-watermark", "a candidate that restores without the window's watermark, the "
          "state that decides when each open window fires and which records are late; the "
          "supported window keeps no timer rows, and this is the state that stands in their "
          "place", needs=("pyarrow",))
def s_watermark(q):
    ev = main_evidence(q)
    defect(q, "lost-watermark", ev,
           {"kind": "state", "edit": "drop-watermark", "operator": window_operator(ev)}, 1,
           RESTORE_FAILED, (("restore.candidate", "window watermark"),))
    r = q.reason(q.clean_check(ev)[1], "restore.candidate")
    q.expect("the restore proof counts timer rows, and the supported window writes none",
             "0 timer(s)", r[:260], "0 timer(s)" in r)


@scenario("position-skipped", "a candidate whose source resumes three offsets past the "
          "savepoint", quick=True, needs=("pyarrow",))
def s_skipped(q):
    ev = main_evidence(q)
    defect(q, "position-skipped", ev, {"kind": "state", "edit": "shift-offset", "partition": 1,
                                       "by": 3}, 1, RESTORE_FAILED,
           (("restore.candidate", "skipped 3 offset(s) forward"),))


@scenario("position-replayed", "a candidate whose source resumes three offsets before the "
          "savepoint and reads them again", needs=("pyarrow",))
def s_replayed(q):
    ev = main_evidence(q)
    defect(q, "position-replayed", ev, {"kind": "state", "edit": "shift-offset", "partition": 1,
                                        "by": -3}, 1, RESTORE_FAILED,
           (("restore.candidate", "3 offset(s) back"),))


@scenario("aggregate-layout", "a candidate that reads the window state in another layout: one "
          "that decodes to other windows, and one the documented decoders do not read",
          needs=("pyarrow",))
def s_layout(q):
    ev = main_evidence(q)
    op = window_operator(ev)
    defect(q, "aggregate-layout-reordered", ev, {"kind": "state", "edit": "swap-bounds",
                                                 "operator": op}, 1, RESTORE_FAILED,
           (("restore.candidate", "unexpected"),))
    defect(q, "aggregate-layout-unreadable", ev, {"kind": "state", "edit": "truncate-aggregates",
                                                  "operator": op}, 3,
           {"restore.baseline": "passed", "restore.candidate": "unsupported",
            "recovery.candidate": "unavailable"},
           (("restore.candidate", "outside the documented encodings"),
            ("restore.candidate", "not established")))


WRONG = {"restore.baseline": "passed", "restore.candidate": "passed",
         "recovery.candidate": "passed", "behaviour.output": "failed",
         "reference.candidate": "failed"}
SIDES = (("behaviour.output", "the reference agrees with the baseline, not the candidate"),)


@scenario("changed-aggregate", "a candidate that computes another aggregate from the same SQL: "
          "COUNT of a column in place of COUNT(*), and a sum that no longer nets refunds",
          quick=True)
def s_aggregate(q):
    ev = main_evidence(q)
    defect(q, "changed-aggregate", ev,
           {"kind": "sql", "replace": [["COUNT(*)     AS rides", "COUNT(charged) AS rides"]]},
           1, WRONG, SIDES, applied="COUNT(charged)")
    if not QUICK:
        defect(q, "changed-sum", ev,
               {"kind": "sql", "replace": [["THEN -fare ELSE fare END", "THEN fare ELSE fare END"]]},
               1, WRONG, SIDES, applied="THEN fare ELSE fare")


@scenario("changed-time-column", "a candidate that windows by another column")
def s_time_column(q):
    ev = main_evidence(q)
    defect(q, "changed-time-column", ev,
           {"kind": "sql", "replace": [["event_time_column = 'ended_at'", "event_time_column = 'started_at'"],
                                       ["SELECT city, ended_at, seats,", "SELECT city, started_at, seats,"],
                                       ["TUMBLE(ended_at,", "TUMBLE(started_at,"]]},
           1, dict(WRONG, **{"behaviour.state": "failed"}), SIDES, applied="started_at")


@scenario("changed-lateness", "a candidate that allows no lateness: a record the job's window "
          "still admits is dropped")
def s_lateness(q):
    ev = main_evidence(q, "shelf_totals", "A", "to-B")
    defect(q, "changed-lateness", ev,
           {"kind": "sql", "replace": [["allowed_lateness_ms = '1500'", "allowed_lateness_ms = '0'"]]},
           1, WRONG, SIDES + (("behaviour.output", "1 missing"),), applied="allowed_lateness_ms = '0'")


@scenario("output", "a candidate whose output is missing rows, has changed rows, or has every "
          "row twice", quick=True)
def s_output(q):
    ev = main_evidence(q, "parcel_labels")
    if not QUICK:
        defect(q, "missing-output", ev,
               {"kind": "sql", "replace": [["AND weight_g > 0", "AND weight_g > 2000"]]}, 1, WRONG,
               SIDES + (("behaviour.output", "0 unexpected"),), applied="weight_g > 2000")
        defect(q, "changed-output", ev,
               {"kind": "sql", "replace": [["UPPER(depot) AS depot", "LOWER(depot) AS depot"]]}, 1,
               WRONG, SIDES + (("behaviour.output", "19 missing, 19 unexpected"),),
               applied="LOWER(depot)")
    # Every row twice, from one job: the candidate's submitter notes where
    # its job writes, and its clink inserts each row again once the job's
    # savepoint has had the sink write everything out.
    twice = {"kind": "rows-twice", "client": CLICKHOUSE, "password_env": "CLINK_UPGRADE_CH_PASSWORD",
             "stash": os.path.join(WORK, "fixtures", "duplicated-output", "destination.json")}
    cand = q.wrapped(q.wrapped(HEAD, "duplicated-output", twice, "submit"),
                     "duplicated-output", twice, "clink")
    code, report, out = q.check("duplicated-output", ev, HEAD, cand)
    q.outcome(code, report, 1, WRONG, SIDES + (("behaviour.output", "38 rows against 19"),
                                               ("behaviour.output", "0 missing, 19 unexpected")))
    log = q.fault_applied(cand, "clink", '"now": 38')
    q.expect("the rows were written a second time once, after the continuation, and the table "
             "was empty when the held job's savepoint was taken", [(0, 0), (19, 38)],
             [(e["rows"], e["now"]) for e in log],
             [(e["rows"], e["now"]) for e in log] == [(0, 0), (19, 38)])
    q.passes_clean(ev)


@scenario("second-job", "a candidate whose submission starts the job a second time: a job the "
          "check did not start would run unexamined beside the one it follows, so every job is "
          "cancelled before a record is released", quick=True)
def s_second_job(q):
    ev = main_evidence(q, "parcel_labels")
    cand = q.wrapped(HEAD, "second-job", {"kind": "twice"})
    code, report, out = q.check("second-job", ev, HEAD, cand)
    q.outcome(code, report, 1, {"restore.baseline": "passed", "recovery.baseline": "passed",
                                "relocation": "failed", "restore.candidate": "unavailable",
                                "recovery.candidate": "unavailable",
                                "behaviour.output": "unavailable",
                                "reference.candidate": "unavailable"},
              (("relocation", "a job runs that the check did not start"),
               ("restore.candidate", "the job was cancelled")))
    q.fault_applied(cand, "submit", "second_exit\": 0")
    q.passes_clean(ev)


@scenario("agreeing-and-wrong", "two builds with the same defect: they agree with each other, "
          "and both disagree with the independent reference", quick=True)
def s_agreeing(q):
    fault = {"kind": "sql", "when": "restoring",
             "replace": [["THEN -fare ELSE fare END", "THEN fare ELSE fare END"]]}
    both = q.wrapped(HEAD, "agreeing-and-wrong", fault)
    ev = q.record("city_fares-B-all-by-faulty", "city_fares", both, "B", "all")
    if not q.made(ev):
        return
    q.expect("the defect is one of the restored job: the evidence was recorded without it",
             "not applied while recording", faults.applied(both["submit"]),
             not faults.applied(both["submit"]))
    code, report, out = q.check("agreeing-and-wrong", ev, both, both)
    q.outcome(code, report, 1, {"restore.baseline": "passed", "restore.candidate": "passed",
                                "behaviour.output": "passed", "behaviour.state": "passed",
                                "reference.candidate": "failed", "reference.baseline": "failed"})
    q.fault_applied(both, "submit", "THEN fare ELSE fare")
    q.expect("the fault was applied to both builds' restored jobs", 2,
             len(faults.applied(both["submit"])), len(faults.applied(both["submit"])) == 2)
    q.passes_clean(main_evidence(q))


@scenario("defective-baseline", "a baseline with a defect and a candidate without: they differ, "
          "and the report says which of them the reference agrees with")
def s_defective_baseline(q):
    fault = {"kind": "sql", "when": "restoring",
             "replace": [["THEN -fare ELSE fare END", "THEN fare ELSE fare END"]]}
    bad = q.wrapped(HEAD, "defective-baseline", fault)
    ev = q.record("city_fares-B-all-by-defective-baseline", "city_fares", bad, "B", "all")
    if not q.made(ev):
        return
    code, report, out = q.check("defective-baseline", ev, bad, HEAD)
    q.outcome(code, report, 1, {"restore.baseline": "passed", "restore.candidate": "passed",
                                "behaviour.output": "failed", "reference.candidate": "passed",
                                "reference.baseline": "failed"},
              (("behaviour.output", "the reference agrees with the candidate, not the baseline"),))
    q.fault_applied(bad, "submit", "THEN fare ELSE fare")
    q.passes_clean(main_evidence(q))


# ---- boundaries the evidence cannot decide ------------------------------------------------

@scenario("ambiguous-order", "a record whose window was open at the savepoint and whose fate "
          "depends on the order the partitions were read in: the affected window is not "
          "established, and nothing is chosen for it")
def s_ambiguous(q):
    ev = q.record("city_fares-B-all-ambiguous", "city_fares", HEAD, "B", "all", ambiguous=True)
    if not q.made(ev):
        return
    code, report, out = q.clean_check(ev)
    v = q.verdicts(report)
    q.expect("exit", 3, code, code == 3)
    q.expect("reference.candidate", "unavailable", "%s: %s" % (
        v.get("reference.candidate"), q.reason(report, "reference.candidate")[:300]),
        v.get("reference.candidate") == "unavailable" and
        "not established for 1 window(s)" in q.reason(report, "reference.candidate"))
    q.expect("the builds are still compared with each other: passed, or not established for "
             "that window alone", "passed or unavailable", v.get("behaviour.output"),
             v.get("behaviour.output") in ("passed", "unavailable"))
    q.expect("nothing failed", "no failed check", sorted(k for k, x in v.items() if x == "failed"
                                                         and k != "state.raw"),
             not [k for k, x in v.items() if x == "failed" and k != "state.raw"])
    with open(os.path.join(out, "runs", "reference-check-result.json")) as f:
        ref = json.load(f)
    left = ref["continuation"]["left_out"]
    q.expect("the reference leaves out the one window and says why", "1 window, undetermined",
             [(x["identity"], x["status"]) for x in left],
             len(left) == 1 and left[0]["status"] == "undetermined" and "SLisbon" in left[0]["identity"])
    # A window that closes with a row the evidence does not decide is compared
    # with nothing, so it is not counted as put to use either.
    said = q.reason(report, "restore.exercised")
    q.expect("the left-out window is not counted as put to use", "unavailable, 1 window",
             "%s: %s" % (v.get("restore.exercised"), said[:200]),
             v.get("restore.exercised") == "unavailable"
             and "not established for 1 of the %d window(s)" % len(
                 ev.workload.designed_open("B")) in said and "Lisbon" in said)
    # The unambiguous layout, the same but for that record, passes.
    q.passes_clean(main_evidence(q))


# ---- evidence that does not fit --------------------------------------------------------------

@scenario("source-evidence", "a retained log that does not hold what the savepoint needs: a "
          "partition missing, a log that ends before the savepoint, and a topic created again "
          "under the same name", quick=True)
def s_source(q):
    from clink_reference import retained
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    w = made["workload"]
    if not separate_loopback():
        made["broker"].stop()
        made["server"].stop()
    full = retained.load(made["log"])

    def variant(name, parts, topic_id=None):
        out = os.path.join(WORK, "logs", name)
        if not os.path.isdir(out):
            retained.write(out, full.topic, full.cluster_id, topic_id or full.topic_id, parts)
        return out

    def imported(name, log, **more):
        return q.import_(name, "city_fares", base, made["checkpoints"], made["job"],
                         made["checkpoint"], log, made["sql"], workload=w, **more)

    whole = {p: (full.ranges[p][0], full.ranges[p][1], list(full.records(p))) for p in full.partitions}
    q.refused(imported("no-partition-2", variant("city_fares-no-partition-2",
                                                 {p: whole[p] for p in (0, 1)})),
              "which the retained log does not have")
    b = w.cuts["B"]["positions"]
    short = dict(whole)
    short[1] = (0, b[1] - 2, list(full.records(1, 0, b[1] - 2)))
    q.refused(imported("log-ends-early", variant("city_fares-ends-early", short)),
              "does not hold the records the job would read next")
    q.refused(imported("recreated-topic", variant("city_fares-recreated", whole,
                                                  topic_id="AAAAAAAAAAAAAAAAAAAAAQ")),
              "a topic created again under the name", "failed")
    q.refused(imported("foreign-log", q.workload("shelf_totals")[1]), "a foreign log", "failed")
    # A log that ends where the savepoint stands gives a restored job nothing
    # to read: no check of it could show the job going on.
    q.refused(imported("no-continuation", made["log"], to=b),
              "holds no record from the savepoint's positions")
    ev = q.record("record-no-continuation", "city_fares", HEAD, "B", "all",
                  extra=["--continue-to=%s" % pairs(b)])
    q.refused(ev, "holds no record from the savepoint's positions")


@scenario("checkpoint-evidence", "a savepoint that is not whole or not there: a participant's "
          "snapshot gone, a checkpoint retention removed before it was collected, a checkpoint "
          "that never completed, and one damaged on disk", quick=True)
def s_checkpoint(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    w = made["workload"]
    if not separate_loopback():
        made["broker"].stop()
        made["server"].stop()

    def copy(name):
        dst = os.path.join(WORK, "origin-copies", name)
        if not os.path.isdir(dst):
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copytree(made["checkpoints"], dst, symlinks=True)
        return dst

    def snapshots(root):
        return sorted(os.path.join(d, f) for d, _, fs in os.walk(root) for f in fs
                      if f == "checkpoint-%d.snap" % made["checkpoint"])

    def imported(name, checkpoints, checkpoint=None):
        return q.import_(name, "city_fares", base, checkpoints, made["job"],
                         checkpoint or made["checkpoint"], made["log"], made["sql"], workload=w)

    c = copy("participant-gone")
    victim = snapshots(c)[3]
    os.remove(victim)
    os.remove(victim + ".meta")
    q.refused(imported("participant-gone", c), "a participant's snapshot is not there")

    c = copy("purged")
    for path in snapshots(c):
        os.remove(path)
        os.remove(path + ".meta")
    os.remove(os.path.join(c, "_jobs", str(made["job"]), "COMPLETED-%d" % made["checkpoint"]))
    q.refused(imported("purged-before-collection", c), "retention removed it")

    q.refused(imported("never-completed", copy("never-completed"), made["checkpoint"] + 40),
              "it has no completion marker")

    c = copy("damaged")
    victim = snapshots(c)[4]
    with open(victim, "r+b") as f:
        f.seek(os.path.getsize(victim) // 2)
        byte = f.read(1)
        f.seek(-1, 1)
        f.write(bytes([byte[0] ^ 0x40]))
    q.refused(imported("damaged-snapshot", c), "a snapshot of it is damaged", "failed")

    c = copy("truncated")
    victim = snapshots(c)[4]
    with open(victim, "r+b") as f:
        f.truncate(os.path.getsize(victim) - 64)
    q.refused(imported("truncated-snapshot", c), "a snapshot of it is damaged", "failed")
    q.expect("the savepoint's own directory is as the job left it", made.setdefault(
        "tree", tree(made["checkpoints"])), tree(made["checkpoints"]),
        tree(made["checkpoints"]) == made["tree"])


@scenario("sink-state", "a savepoint whose sink holds state that names a destination: refused, "
          "since rewriting the SQL's options would not relocate it", needs=("pyarrow",))
def s_sink_state(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    if not separate_loopback():
        made["broker"].stop()
        made["server"].stop()
    dst = os.path.join(WORK, "origin-copies", "sink-state")
    shutil.copytree(made["checkpoints"], dst, symlinks=True)
    with open(os.path.join(made["checkpoints"], "_jobs", str(made["job"]),
                           "COMPLETED-%d" % made["checkpoint"])) as f:
        marker = f.read()
    sink = next(line.strip().split(":")[-1] for line in marker.split("\n")
                if line.startswith("participant.") and ":snk" in line)
    done = faults.alter(dst, made["job"], made["checkpoint"],
                        {"kind": "state", "edit": "add-sink-row", "node": sink,
                         "value": {"table": "analytics.city_fares", "host": "clickhouse.internal.example",
                                   "pending": "insert-7f3a"}})
    q.expect("a row was added under the sink's operator", "1 row", done, done["rows"] == 1)
    ev = q.import_("sink-state", "city_fares", base, dst, made["job"], made["checkpoint"],
                   made["log"], made["sql"], workload=made["workload"])
    q.refused(ev, "cannot be relocated", "unsupported")


@scenario("missing-watermark", "a savepoint whose window watermark is not there: the windows it "
          "holds are not the ones its history opens under no watermark, and nothing is assumed "
          "in its place", needs=("pyarrow",))
def s_missing_watermark(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    if not separate_loopback():
        made["broker"].stop()
        made["server"].stop()
    dst = os.path.join(WORK, "origin-copies", "missing-watermark")
    shutil.copytree(made["checkpoints"], dst, symlinks=True)
    with open(os.path.join(made["checkpoints"], "_jobs", str(made["job"]),
                           "COMPLETED-%d" % made["checkpoint"])) as f:
        window = next(line.strip().split(":")[-1] for line in f
                      if line.startswith("participant.") and ":agg" in line)
    done = faults.alter(dst, made["job"], made["checkpoint"],
                        {"kind": "state", "edit": "drop-watermark", "node": window})
    q.expect("the watermark row of each window subtask was removed", "2 rows", done,
             done["rows"] == 2)
    w = made["workload"]
    ev = q.import_("missing-watermark", "city_fares", base, dst, made["job"], made["checkpoint"],
                   made["log"], made["sql"], to=w.ends["all"]["positions"], workload=w)
    q.made(ev, exit_want=1, reference="failed")
    q.expect("the import says what is missing", "no window watermark", ev.text.strip()[-500:],
             "watermark None" in ev.text and "records no window watermark" in ev.text)
    if ev.made:
        code, report, _ = q.check("missing-watermark", ev, base, HEAD)
        q.outcome(code, report, 1, {"reference.savepoint": "failed"},
                  (("reference.savepoint", "records no window watermark"),))


@scenario("unplaced-partition", "a savepoint that records no position for one of its topic's "
          "partitions: where a restored job would begin it is the consumer group's or the reset "
          "policy's to say, so nothing stands in for the position and the savepoint is refused",
          needs=("pyarrow",))
def s_unplaced(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    if not separate_loopback():
        made["broker"].stop()
        made["server"].stop()
    dst = os.path.join(WORK, "origin-copies", "unplaced-partition")
    shutil.copytree(made["checkpoints"], dst, symlinks=True)
    done = faults.alter(dst, made["job"], made["checkpoint"],
                        {"kind": "state", "edit": "drop-position", "partition": 2})
    q.expect("the position row of partition 2 was removed", "at least 1 row", done,
             done["rows"] >= 1 and all("partition 2: position" in x for x in done["what"]))
    w = made["workload"]
    ev = q.import_("unplaced-partition", "city_fares", base, dst, made["job"], made["checkpoint"],
                   made["log"], made["sql"], to=w.ends["all"]["positions"], workload=w)
    q.refused(ev, "records no position for partition 2", "unsupported")
    q.expect("it says what would decide where the job begins",
             "the consumer group's offsets or the source's reset policy", ev.text.strip()[-400:],
             "the consumer group's offsets or the source's reset policy" in ev.text)


@scenario("unsupported-savepoints", "savepoints outside what is restored: one taken at another "
          "parallelism than the job is to run at, and one written by another state backend")
def s_unsupported_savepoints(q):
    base = prior() if PRIOR and not QUICK else HEAD
    made = origin_savepoint(q, "city-fares-B", "city_fares", base, "B")
    rocks = origin_savepoint(q, "city-fares-B-rocksdb", "city_fares", base, "B", submit_args=[
        "--state-backend", "rocksdb://%s" % os.path.join(WORK, "origin", "city-fares-B-rocksdb",
                                                         "rocksdb")])
    if not separate_loopback():
        for m in (made, rocks):
            m["broker"].stop()
            m["server"].stop()
    ev = q.import_("rescaled", "city_fares", base, made["checkpoints"], made["job"],
                   made["checkpoint"], made["log"], made["sql"], parallelism=3,
                   workload=made["workload"])
    q.refused(ev, "another parallelism", "unsupported")
    q.expect("it says what to do", "validate the upgrade at that parallelism",
             ev.text.strip()[-300:], "validate the upgrade at that parallelism" in ev.text)
    ev = q.import_("other-backend", "city_fares", base, rocks["checkpoints"], rocks["job"],
                   rocks["checkpoint"], rocks["log"], rocks["sql"], workload=rocks["workload"])
    q.refused(ev, "the rocksdb state backend", "unsupported")


@scenario("wrong-scope", "evidence checked against something it was not made for: another SQL, "
          "another parallelism, another destination, another reference, another baseline, "
          "another digest", quick=True)
def s_scope(q):
    ev = main_evidence(q)
    integrity = {"evidence.integrity": "failed", "restore.candidate": "unavailable",
                 "reference.candidate": "unavailable"}
    sql = q.edited("city_fares", "other-lag", [["watermark_lag_ms  = '2000'", "watermark_lag_ms  = '2500'"]])
    code, report, _ = q.check("wrong-sql", ev, HEAD, HEAD, sql=sql)
    q.outcome(code, report, 1, integrity, (("evidence.integrity", "not the one given"),))
    code, report, _ = q.check("wrong-digest", ev, HEAD, HEAD, digest="0" * 64)
    q.outcome(code, report, 1, integrity)
    if QUICK:
        return
    code, report, _ = q.check("wrong-parallelism", ev, HEAD, HEAD, extra=["--parallelism=3"])
    q.outcome(code, report, 1, integrity, (("evidence.integrity", "taken at parallelism 2"),))
    code, report, _ = q.check("wrong-destination", ev, HEAD, HEAD,
                              extra=["--destination-ddl=%s" % q.ddl("shelf_totals")])
    q.outcome(code, report, 1, integrity, (("evidence.integrity", "another destination"),))
    other = os.path.join(HERE, "references", "shelf_totals_reference.py")
    argv = ["check", "--sql=%s" % ev.sql, "--evidence=%s" % ev.dir, "--evidence-digest=%s" % ev.digest,
            "--out=%s" % os.path.join(WORK, "checks", "wrong-reference"),
            "--tools-clink=%s" % HEAD["clink"], "--reference-cmd=%s %s" % (sys.executable, other),
            "--reference-file=%s" % other] + q.server() + q.builds_args("baseline", HEAD) + \
        q.builds_args("candidate", HEAD)
    code, _ = q.audit(argv, "check-wrong-reference")
    with open(os.path.join(WORK, "checks", "wrong-reference", "report.json")) as f:
        report = json.load(f)
    q.outcome(code, report, 1, integrity, (("evidence.integrity", "not the one the evidence binds"),))
    if PRIOR:
        code, report, _ = q.check("wrong-baseline", ev, prior(), HEAD)
        q.outcome(code, report, 1, {"builds.identity": "failed"},
                  (("builds.identity", "not the build the evidence names"),))
    code, report, _ = q.check("no-reference", ev, HEAD, HEAD, reference=False)
    q.outcome(code, report, 3, {"behaviour.output": "passed", "behaviour.state": "passed",
                                "reference.savepoint": "unavailable",
                                "reference.candidate": "unavailable"},
              (("reference.candidate", "no reference program was selected"),))


@scenario("damaged-evidence", "an evidence set changed after it was written: a byte of a "
          "snapshot, a truncated log, a file gone, and a set in a version this release does not "
          "read", quick=True)
def s_damaged(q):
    ev = main_evidence(q)

    def copy(name):
        dst = os.path.join(WORK, "evidence-copies", name)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copytree(ev.dir, dst, symlinks=True)
        return dst

    failed = {"evidence.integrity": "failed", "restore.candidate": "unavailable"}
    d = copy("corrupt")
    victim = sorted(os.path.join(x, f) for x, _, fs in os.walk(d) for f in fs if f.endswith(".snap"))[4]
    with open(victim, "r+b") as f:
        f.seek(os.path.getsize(victim) // 2)
        byte = f.read(1)
        f.seek(-1, 1)
        f.write(bytes([byte[0] ^ 0x01]))
    code, report, _ = q.check("corrupt-evidence", ev, HEAD, HEAD, evidence_dir=d)
    q.outcome(code, report, 1, failed)

    d = copy("truncated")
    victim = os.path.join(d, "source", "partition-1.jsonl")
    with open(victim, "r+b") as f:
        f.truncate(os.path.getsize(victim) - 200)
    code, report, _ = q.check("truncated-evidence", ev, HEAD, HEAD, evidence_dir=d)
    q.outcome(code, report, 1, failed)
    if QUICK:
        return

    # Another savepoint of the same job in this one's place.
    other = main_evidence(q, "city_fares", "A", "all")
    d = copy("another-checkpoint")
    shutil.rmtree(os.path.join(d, "checkpoint"))
    shutil.copytree(os.path.join(other.dir, "checkpoint"), os.path.join(d, "checkpoint"),
                    symlinks=True)
    code, report, _ = q.check("another-checkpoint", ev, HEAD, HEAD, evidence_dir=d)
    q.outcome(code, report, 1, failed)

    d = copy("file-gone")
    os.remove(os.path.join(d, "reference", "city_fares_reference.py"))
    code, report, _ = q.check("incomplete-evidence", ev, HEAD, HEAD, evidence_dir=d)
    q.outcome(code, report, 1, failed)

    d = copy("version-9")
    with open(os.path.join(d, "evidence.json")) as f:
        doc = json.load(f)
    doc["version"] = 9
    with open(os.path.join(d, "evidence.json"), "w") as f:
        json.dump(doc, f, indent=1, sort_keys=True)
    code, report, _ = q.check("unsupported-version", ev, HEAD, HEAD, evidence_dir=d,
                              digest=sha(os.path.join(d, "evidence.json")))
    q.outcome(code, report, 3, {"evidence.integrity": "unsupported",
                                "restore.candidate": "unavailable"})

    d = copy("definition-2")
    with open(os.path.join(d, "evidence.json")) as f:
        doc = json.load(f)
    doc["definition"]["version"] = 2
    with open(os.path.join(d, "evidence.json"), "w") as f:
        json.dump(doc, f, indent=1, sort_keys=True)
    code, report, _ = q.check("unsupported-definition", ev, HEAD, HEAD, evidence_dir=d,
                              digest=sha(os.path.join(d, "evidence.json")))
    v = q.verdicts(report)
    q.expect("a definition in another version is not read as this one", "not passed",
             "exit %s, evidence.integrity %s: %s" % (code, v.get("evidence.integrity"),
                                                     q.reason(report, "evidence.integrity")[:200]),
             code in (1, 3) and v.get("evidence.integrity") in ("failed", "unsupported"))


# (name, the change to city fares' SQL, what the refusal must say)
UNSUPPORTED_SQL = (
    ("another-aggregate", [["SUM(seats)   AS seats", "MAX(seats)   AS seats"]], "COUNT"),
    ("sliding-window", [["TUMBLE(ended_at, INTERVAL '10' SECOND)",
                         "HOP(ended_at, INTERVAL '10' SECOND, INTERVAL '5' SECOND)"]], "TUMBLE"),
    ("session-window", [["TUMBLE(ended_at, INTERVAL '10' SECOND)",
                         "SESSION(ended_at, INTERVAL '5' SECOND)"]], "TUMBLE"),
    ("text-sink", [["insert_format     = 'native'", "insert_format     = 'jsoneachrow'"]],
     "insert_format = 'native'"),
    ("second-source", [["CREATE TABLE city_fares (", """CREATE TABLE drivers (
    driver_id BIGINT,
    city      VARCHAR
) WITH (
    connector = 'kafka',
    format    = 'json',
    brokers   = 'kafka.internal.example:9092',
    topic     = 'drivers',
    group_id  = 'city-fares'
);

CREATE TABLE city_fares ("""]], "one Kafka table"),
    ("idle-timeout", [["watermark_lag_ms  = '2000'",
                       "watermark_lag_ms  = '2000',\n    idle_timeout_ms   = '5000'"]],
     "idle_timeout_ms"),
    ("latest-offsets", [["auto_offset_reset = 'earliest'", "auto_offset_reset = 'latest'"]],
     "auto_offset_reset"),
    ("late-records-output", [["watermark_lag_ms  = '2000'",
                              "watermark_lag_ms  = '2000',\n    late_records_to_dlq = 'true'"]],
     "late_records_to_dlq"),
    # A script that is more than one job: a savepoint is one job's.
    ("second-insert", [["GROUP BY TUMBLE(ended_at, INTERVAL '10' SECOND), city;",
                        "GROUP BY TUMBLE(ended_at, INTERVAL '10' SECOND), city;\n\n"
                        "INSERT INTO city_fares\n"
                        "SELECT city, ended_at AS window_start, ended_at AS window_end,\n"
                        "       1 AS rides, fare AS takings, seats\n"
                        "FROM rides\nWHERE status = 'completed';"]], "2 INSERT statements"),
    ("statement-set", [["INSERT INTO city_fares\nSELECT city,",
                        "EXECUTE STATEMENT SET BEGIN\nINSERT INTO city_fares\nSELECT city,"],
                       ["GROUP BY TUMBLE(ended_at, INTERVAL '10' SECOND), city;",
                        "GROUP BY TUMBLE(ended_at, INTERVAL '10' SECOND), city;\nEND;"]],
     "EXECUTE STATEMENT SET"),
    ("analyze", [["INSERT INTO city_fares\nSELECT city,",
                  "ANALYZE rides;\n\nINSERT INTO city_fares\nSELECT city,"]], "ANALYZE rides"),
)


@scenario("unsupported-plans", "SQL outside the supported subset, each refused with what is "
          "outside it, read from the build's own plan", quick=True)
def s_unsupported(q):
    w, log = q.workload("city_fares")
    for name, replace, needle in UNSUPPORTED_SQL:
        sql = q.edited("city_fares", "unsupported-" + name, replace)
        ev = q.record("unsupported-" + name, "city_fares", HEAD, "B", "all", sql=sql)
        q.refused(ev, needle, "unsupported")
    # A destination that is not a plain MergeTree.
    ddl = os.path.join(WORK, "jobs", "city_fares", "replacing.ddl.sql")
    with open(q.ddl("city_fares")) as f:
        text = f.read().replace("ENGINE = MergeTree", "ENGINE = ReplacingMergeTree")
    with open(ddl, "w") as f:
        f.write(text)
    argv = ["record", "--sql=%s" % q.sql("city_fares"), "--parallelism=2",
            "--destination-ddl=%s" % ddl, "--source-log=%s" % log,
            "--savepoint-at=%s" % pairs(w.cuts["B"]["positions"]),
            "--out=%s" % os.path.join(WORK, "evidence", "unsupported-engine"),
            "--tools-clink=%s" % HEAD["clink"]] + q.server() + q.builds_args("baseline", HEAD) + \
        q.reference("city_fares")
    code, text = q.audit(argv, "record-unsupported-engine")
    q.expect("a destination that is not a plain MergeTree is refused", "exit 3, unsupported",
             "exit %s: %s" % (code, text.strip().split("\n")[-1][:240]),
             code == 3 and "record: unsupported: " in text and "MergeTree" in text)


@scenario("missing-capability", "a build that does not report what a SQL job needs", quick=True)
def s_capability(q):
    ev = main_evidence(q)
    cand = q.wrapped(HEAD, "no-native-sink", {"kind": "capabilities",
                                              "hide_connector": "clickhouse_native"}, "clink")
    code, report, _ = q.check("missing-capability", ev, HEAD, cand)
    q.outcome(code, report, 3, {"builds.capabilities": "unsupported", "restore.candidate": "unavailable"},
              (("builds.capabilities", "clickhouse_native"),))
    q.fault_applied(cand, "clink", "clickhouse_native")
    if QUICK:
        return
    cand = q.wrapped(HEAD, "not-replayable", {"kind": "capabilities",
                                              "connector": {"kafka": {"replayable": False}}}, "clink")
    code, report, _ = q.check("source-not-replayable", ev, HEAD, cand)
    q.outcome(code, report, 3, {"builds.capabilities": "unsupported"},
              (("builds.capabilities", "kafka.replayable"),))


@scenario("older-release", "a release built without the SQL frontend as the baseline: reported "
          "as lacking the capability, and nothing is run", needs=("older",))
def s_older(q):
    old = build_at(os.path.join(OLDER, "prefix", "bin"))
    old.pop("submit")
    ev = q.record("older-release", "city_fares", old, "B", "all")
    q.refused(ev, "cannot run a SQL job", "unsupported")
    q.expect("it names what the build lacks", "build.sql", ev.text.strip()[-400:],
             "clink_submit_sql" in ev.text and "build.sql" in ev.text)


@scenario("production-endpoints", "the job's own endpoints answering on this machine while a "
          "candidate submits the SQL as its author wrote it, relocation ignored")
def s_production(q):
    kafka, ch = Listener(), Listener()
    q.started += [kafka.stop, ch.stop]
    sql = q.render("city_fares", os.path.join(WORK, "jobs", "city_fares", "local-endpoints.sql"),
                   brokers="127.0.0.1:%d" % kafka.port, host="127.0.0.1", port=ch.port)
    ev = q.record("city_fares-B-all-local-endpoints", "city_fares", HEAD, "B", "all", sql=sql)
    if not separate_loopback():
        # One loopback for everything: the endpoints can be reached from a
        # run, so nothing is run.
        q.refused(ev, "can be reached from a restored run", "failed")
        q.expect("nothing but the reachability probe arrived", "no bytes", (kafka.bytes, ch.bytes),
                 kafka.bytes == 0 and ch.bytes == 0)
        return
    if not q.made(ev):
        return
    q.expect("recording reached neither endpoint", "0 connections",
             (kafka.connections, ch.connections), kafka.connections == 0 and ch.connections == 0)
    cand = q.wrapped(HEAD, "as-given", {"kind": "as-given", "sql": sql})
    code, report, out = q.check("production-endpoints", ev, HEAD, cand)
    q.outcome(code, report, 1, {"relocation": "failed", "restore.baseline": "passed",
                                "reference.candidate": "unavailable"},
              (("relocation", "127.0.0.1:%d" % kafka.port),))
    q.fault_applied(cand, "submit", "as-given")
    q.expect("no connection reached the job's own broker or destination, from the plan, the "
             "restore or the recovery", "0 connections", (kafka.connections, ch.connections),
             kafka.connections == 0 and ch.connections == 0)
    r = q.reason(q.clean_check(ev)[1], "relocation")
    q.expect("the guard proved both endpoints out of reach before any build ran", "EPERM or refused",
             r[:300], "127.0.0.1:%d" % kafka.port in r and "127.0.0.1:%d" % ch.port in r)
    q.passes_clean(ev)
    q.expect("after the clean check too", "0 connections", (kafka.connections, ch.connections),
             kafka.connections == 0 and ch.connections == 0)
    # A Worker that keeps trying both endpoints for as long as it lives, from
    # inside the run: through the restore, the held job and the recovery.
    print(" a candidate whose Worker probes the job's own endpoints throughout its run")
    cand = q.wrapped(HEAD, "probing-worker", {
        "kind": "probe", "role": "worker", "every_s": 0.2,
        "endpoints": ["127.0.0.1:%d" % kafka.port, "127.0.0.1:%d" % ch.port]}, "node")
    code, report, out = q.check("endpoint-probes", ev, HEAD, cand)
    q.outcome(code, report, 0, ALL_PASS)
    tries = faults.applied(cand["node"])
    outcomes = collections.Counter(t["outcome"] for t in tries)
    span = tries[-1]["at"] - tries[0]["at"] if tries else 0
    q.expect("the Worker tried both endpoints from its start to its end, restore and recovery "
             "alike", "at least 8 attempts over 1.5 s",
             "%d attempts over %.1f s: %s" % (len(tries), span, dict(outcomes)),
             len(tries) >= 8 and span >= 1.5 and len({t["endpoint"] for t in tries}) == 2)
    q.expect("no attempt connected", 0, outcomes.get("connected", 0), "connected" not in outcomes)
    q.expect("and none arrived", "0 connections", (kafka.connections, ch.connections),
             kafka.connections == 0 and ch.connections == 0)


# ---- limits, crashes, interruption -------------------------------------------------------

@scenario("limits", "bounds on time, memory and output: a run stopped by one is never passed",
          quick=True)
def s_limits(q):
    ev = main_evidence(q, "parcel_labels")
    for name, extra, kind in (("timeout", ["--run-timeout-s=0.5"], "timeout"),
                              ("memory-limit", ["--max-rss-mib=24"], "memory"),
                              ("output-limit", ["--max-output-mib=0.02"], "output")):
        if QUICK and name != "timeout":
            continue
        print(" %s" % " ".join(extra))
        code, report, out = q.check(name, ev, HEAD, HEAD, extra=extra)
        q.outcome(code, report, 3, {"reference.candidate": "unavailable"})
        stopped = [c["id"] for c in (report or {}).get("checks", [])
                   if c["verdict"] == "unavailable" and "(%s)" % kind in c["reason"]]
        q.expect("a run stopped by the %s bound, never passed" % kind, "named", stopped or "none",
                 bool(stopped))
        time.sleep(1)
        q.expect("no process of the check is left running", "none", leftover(out) or "none",
                 not leftover(out))
    if QUICK:
        return
    # The whole command's bound, which every run, tool and reference shares.
    print(" --timeout-s=6")
    code, report, out = q.check("command-timeout", ev, HEAD, HEAD, extra=["--timeout-s=6"])
    v = q.verdicts(report)
    q.expect("exit", 3, code, code == 3)
    reasons = [c["reason"] for c in (report or {}).get("checks", []) if c["verdict"] == "unavailable"]
    said = [r for r in reasons if "the command's time limit of 6 s" in r
            or "the command passed its time limit" in r]
    q.expect("the report names the command's own time limit", "named", (said or reasons or ["none"])[0][:200],
             bool(said))
    q.expect("nothing failed and the candidate was not passed", "no failed check; reference.candidate "
             "unavailable", "%s; reference.candidate %s" % (
                 sorted(k for k, x in v.items() if x == "failed"), v.get("reference.candidate")),
             not [k for k, x in v.items() if x == "failed"]
             and v.get("reference.candidate") == "unavailable")
    time.sleep(1)
    q.expect("no process of the check is left running", "none", leftover(out) or "none",
             not leftover(out))


@scenario("crash", "a candidate whose Worker is killed just after it accepted the restored job: "
          "a process that dies fails its check, and nothing of the candidate's is passed")
def s_crash(q):
    ev = main_evidence(q)
    trigger = os.path.join(WORK, "fixtures", "worker-dies", "restore-accepted")
    cand = q.wrapped(HEAD, "worker-dies", {"kind": "crash", "role": "worker", "trigger": trigger,
                                           "after_s": 0.3}, "node")
    cand = q.wrapped(cand, "worker-dies", {"kind": "mark-restore", "trigger": trigger})
    if os.path.exists(trigger):
        os.remove(trigger)
    code, report, out = q.check("crash", ev, HEAD, cand)
    q.outcome(code, report, 1, {"restore.baseline": "passed", "recovery.baseline": "passed",
                                "restore.candidate": "failed", "recovery.candidate": "unavailable",
                                "behaviour.output": "unavailable",
                                "reference.candidate": "unavailable"},
              (("restore.candidate", "crash"), ("restore.candidate", "SIGKILL")))
    q.fault_applied(cand, "submit", "mark-restore")
    q.fault_applied(cand, "node", "SIGKILL")
    time.sleep(1)
    q.expect("no process of the check is left running", "none", leftover(out) or "none",
             not leftover(out))
    q.passes_clean(ev)


@scenario("interrupted", "SIGINT to the check while a build runs", quick=True)
def s_interrupted(q):
    ev = main_evidence(q, "parcel_labels")
    # The signal is sent once the baseline's Worker has been started.
    worker = os.path.join(WORK, "checks", "interrupted", "runs", "baseline", "cluster", "logs",
                          "worker-1.log")
    code, report, out = q.check("interrupted", ev, HEAD, HEAD,
                                interrupt_after=lambda: os.path.isfile(worker))
    q.outcome(code, report, 3, {})
    q.expect("the signal arrived while a build ran", "the baseline's Worker had started",
             "started" if os.path.isfile(worker) else "not started", os.path.isfile(worker))
    reasons = " ".join(c["reason"] for c in (report or {}).get("checks", []))
    q.expect("the report says interrupted", "interrupted", "interrupted" in reasons,
             "interrupted" in reasons)
    time.sleep(1.5)
    q.expect("no process of the check is left running", "none", leftover(out) or "none",
             not leftover(out))
    q.expect("the evidence is as it was", ev.tree, tree(ev.dir), tree(ev.dir) == ev.tree)


# ---- running them ----------------------------------------------------------------------------

def unmet(needs):
    for n in needs:
        if n == "prior" and not PRIOR:
            return "the prior release is not built (run.sh builds it for the full qualification)"
        if n == "older" and not OLDER:
            return "no release built without the SQL frontend is at hand (examples/upgrade-check/run.sh builds one)"
        if n == "pyarrow" and not have_pyarrow():
            return "pyarrow is not importable, and this fault rewrites a snapshot with it"
        if n == "kafka" and not KAFKA:
            return "no Kafka broker was given (run.sh starts one with Docker for the full qualification)"
        if n == "shared-loopback" and platform.system() == "Linux" and separate_loopback():
            return ("the check runs in a network namespace of its own here, from which a server "
                    "on this host's loopback cannot be reached; use --clickhouse-server")
    return None


def main():
    if not CLICKHOUSE or not os.access(CLICKHOUSE, os.X_OK):
        print("sql_upgrade_scenarios: no ClickHouse binary (CLICKHOUSE_SERVER, or clickhouse on PATH)",
              file=sys.stderr)
        return 2
    for f in HEAD.values():
        if not os.access(f, os.X_OK):
            print("sql_upgrade_scenarios: %s is missing; build the tree first" % f, file=sys.stderr)
            return 2
    q = Qualification()
    names = {s[0] for s in SCENARIOS}
    for n in sorted(ONLY - names):
        print("sql_upgrade_scenarios: no scenario is called %s" % n, file=sys.stderr)
        return 2
    selected = [s for s in SCENARIOS if (not ONLY or s[0] in ONLY) and (not QUICK or s[2] or s[0] in ONLY)]
    ids = {}
    for name, b in (("head", HEAD),) + ((("prior", prior()),) if PRIOR else ()):
        r = subprocess.run([b["clink"], "--capabilities-json"], capture_output=True, text=True)
        doc = json.loads(r.stdout) if r.returncode == 0 else {}
        ids[name] = {"files": {k: {"path": p, "sha256": sha(p)} for k, p in b.items()},
                     "version": doc.get("clink_version"), "build": doc.get("build")}
    r = subprocess.run([CLICKHOUSE, "--version"], capture_output=True, text=True)
    ids["clickhouse"] = {"path": CLICKHOUSE, "version": r.stdout.strip()}
    ids["python"] = sys.version.split()[0]
    ids["platform"] = "%s %s" % (platform.system(), platform.machine())
    ids["seeds"] = [1] + SEEDS
    with open(os.path.join(RESULTS, "builds.json"), "w") as f:
        json.dump(ids, f, indent=1, sort_keys=True)
    try:
        for name, about, _, needs, fn in selected:
            why = unmet(needs)
            if why:
                print("%s: NOT RUN: %s" % (name, why))
                q.not_run.append({"scenario": name, "why": why})
                continue
            print("%s: %s" % (name, about))
            q.scenario = name
            q.ran.append(name)
            try:
                fn(q)
            except NotRun as e:
                print("  NOT RUN: %s" % e)
                q.ran.pop()
                q.not_run.append({"scenario": name, "why": str(e)})
            except (Exception, SystemExit) as e:  # noqa: BLE001 - a scenario that breaks failed
                traceback.print_exc()
                q.expect("the scenario ran to its end", "no error", "%s: %s" % (type(e).__name__, e),
                         False)
            finally:
                q.stop_started()
    finally:
        q.stop_started(everything=True)
    return q.write()


if __name__ == "__main__":
    sys.exit(main())
