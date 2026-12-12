"""Deliberately defective builds, for the example's fault scenarios.

A real build cannot be made to lose a window on request, so a defective build
here is a real one with one of its programs replaced by a wrapper that does
one wrong thing and then runs the real program:

    fresh-start     drops the restore from a submission: the job starts empty
    sql             changes the SQL as it is submitted (and, with "plan", as it
                    is planned too), so the job runs another computation
    state           alters the build's own scratch copy of the savepoint before
                    the engine restores it: an operator's state gone, one
                    key's open windows gone, the window's watermark gone, a
                    source position moved or gone, each key's first window
                    written with its two bounds the other way round, or the
                    aggregates' bytes cut short
    twice           submits the job a second time beside the first
    rows-twice      (for clink_submit_sql and clink together) one job whose
                    rows end up in the destination twice: the submitter notes
                    where the job it submits writes, and clink, each time it
                    has taken a savepoint of that job, inserts every row the
                    table then holds a second time
    as-given        submits the SQL as its author wrote it, endpoints and all,
                    in place of the relocated text it was handed
    capabilities    (for clink) hides a capability the build reports
    crash           (for clink_node) kills the process of one role, with
                    SIGKILL, a moment after a restoring submission was
                    accepted; `mark-restore` on the same build's submitter is
                    what tells it that moment has come
    probe           (for clink_node) from inside the run, keeps trying to
                    connect to endpoints it is given for as long as the node
                    lives, and logs what each attempt came to

`write(path, real, fault)` writes the wrapper. Each time a wrapper applies its
fault it appends one JSON line to `<path>.log` saying what it did, which is
how a scenario proves the fault occurred rather than assuming it.

The savepoint a `state` fault alters is never the evidence: `check` hands each
build its own copy, and the copy is what the wrapper finds in
--restore-from-dir.

`alter(checkpoints, job, checkpoint, fault)` applies a `state` edit to a
checkpoint directory directly. The example uses it on a directory of its own
making, before anything is imported from it: a savepoint whose sink holds
state, one without its window watermark and one without a partition's
position, none of which a build of the supported shape writes.
"""

import errno
import json
import os
import re
import signal
import socket
import stat
import struct
import subprocess
import sys
import time

STUB = '''#!%(python)s
# A deliberately defective build program (examples/sql-upgrade-check/faults.py).
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, %(here)r)
import faults
sys.exit(faults.run(%(real)r, %(fault)r, __file__ + ".log", sys.argv[1:]))
'''


def write(path, real, fault):
    """Writes the wrapper `path` around the real program `real`."""
    with open(path, "w") as f:
        f.write(STUB % {"python": sys.executable, "real": os.path.abspath(real),
                        "here": os.path.dirname(os.path.abspath(__file__)),
                        "fault": json.dumps(fault, sort_keys=True)})
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    if os.path.exists(path + ".log"):
        os.remove(path + ".log")
    return path


def applied(path):
    """What the wrapper at `path` has done so far, one entry each time."""
    try:
        with open(path + ".log") as f:
            return [json.loads(line) for line in f if line.strip()]
    except OSError:
        return []


def _note(log, **what):
    with open(log, "a") as f:
        f.write(json.dumps(what, sort_keys=True) + "\n")


def _value(argv, flag):
    for i, a in enumerate(argv):
        if a == flag and i + 1 < len(argv):
            return argv[i + 1]
        if a.startswith(flag + "="):
            return a[len(flag) + 1:]
    return None


def _without(argv, flags):
    out, skip = [], False
    for a in argv:
        if skip:
            skip = False
        elif a in flags:
            skip = True
        elif not any(a.startswith(f + "=") for f in flags):
            out.append(a)
    return out


def _with(argv, flag, value):
    out = list(argv)
    for i, a in enumerate(out):
        if a == flag:
            out[i + 1] = value
            return out
    raise SystemExit("faults: the command has no %s to replace" % flag)


def run(real, fault, log, argv):
    fault = json.loads(fault) if isinstance(fault, str) else fault
    kind = fault["kind"]
    if kind == "capabilities":
        return _capabilities(real, fault, log, argv)
    if kind == "crash":
        return _crash(real, fault, log, argv)
    if kind == "probe":
        return _probe(real, fault, log, argv)
    if kind == "rows-twice":
        return _rows_twice(real, fault, log, argv)
    submitting = _value(argv, "--coordinator-host") is not None
    restoring = _value(argv, "--restore-from-dir") is not None
    wanted = fault.get("when", "always") == "always" or restoring
    if kind == "sql" and wanted and (submitting or fault.get("plan")):
        path = _value(argv, "--file")
        with open(path) as f:
            text = f.read()
        for old, new in fault["replace"]:
            if text.count(old) != 1:
                print("faults: %r occurs %d times in the SQL, not once" % (old, text.count(old)),
                      file=sys.stderr)
                return 70
            text = text.replace(old, new)
        changed = path + ".faulted.sql"
        with open(changed, "w") as f:
            f.write(text)
        argv = _with(argv, "--file", changed)
        if submitting:
            _note(log, fault="sql", replaced=fault["replace"], submitted=changed,
                  restoring=restoring)
    elif kind == "fresh-start" and submitting and restoring:
        dropped = [_value(argv, "--restore-from-dir"), _value(argv, "--restore-from-checkpoint-id")]
        argv = _without(argv, ("--restore-from-dir", "--restore-from-checkpoint-id"))
        _note(log, fault="fresh-start", dropped=dropped)
    elif kind == "as-given" and submitting:
        handed = _value(argv, "--file")
        argv = _with(argv, "--file", fault["sql"])
        _note(log, fault="as-given", handed=handed, submitted=fault["sql"])
    elif kind == "state" and submitting and restoring:
        done = _state(fault, _value(argv, "--restore-from-dir"),
                      int(_value(argv, "--restore-from-checkpoint-id")))
        _note(log, fault="state", edit=fault["edit"], **done)
    code = subprocess.call([real] + argv)
    if kind == "mark-restore" and submitting and restoring and code == 0:
        with open(fault["trigger"], "w"):
            pass
        _note(log, fault="mark-restore", trigger=fault["trigger"])
    if kind == "twice" and submitting and code == 0:
        again = _with(argv, "--name", (_value(argv, "--name") or "job") + "-again")
        r = subprocess.run([real] + again, capture_output=True, text=True)
        _note(log, fault="twice", second_exit=r.returncode, second_reply=r.stdout.strip()[-300:],
              second_error=r.stderr.strip()[-300:])
    return code


def _rows_twice(real, fault, log, argv):
    """One job, and its rows twice. A savepoint's barrier has the sink write
    out everything it received before it, so once `clink savepoint` returns
    the table holds every row the job has produced so far, and a check reads
    the table only after that: inserting each row again then is the same,
    every time, as a build that wrote each row twice."""
    if _value(argv, "--coordinator-host") is not None:
        # The submitter: where the job it submits writes.
        with open(_value(argv, "--file")) as f:
            statements = [s for s in f.read().split(";") if "'clickhouse'" in s]
        if len(statements) != 1:
            print("faults: the SQL declares %d ClickHouse tables, not one" % len(statements),
                  file=sys.stderr)
            return 70
        sink = {}
        for key in ("host", "port", "database", "table", "user"):
            m = re.search(r"\b%s\s*=\s*'([^']*)'" % key, statements[0])
            if m is None:
                print("faults: the ClickHouse table gives no %s" % key, file=sys.stderr)
                return 70
            sink[key] = m.group(1)
        with open(fault["stash"], "w") as f:
            json.dump(sink, f)
        return subprocess.call([real] + argv)
    code = subprocess.call([real] + argv)
    if argv[:1] != ["savepoint"] or code != 0 or not os.path.exists(fault["stash"]):
        return code
    with open(fault["stash"]) as f:
        sink = json.load(f)
    table = "`%s`.`%s`" % (sink["database"], sink["table"])
    env = dict(os.environ, CLICKHOUSE_PASSWORD=os.environ.get(fault["password_env"], ""))

    def query(sql):
        r = subprocess.run([fault["client"], "client", "--host", sink["host"], "--port",
                            sink["port"], "--user", sink["user"], "--query", sql],
                           capture_output=True, text=True, env=env, timeout=60)
        if r.returncode != 0:
            raise SystemExit("faults: clickhouse client exited %d: %s" % (
                r.returncode, r.stderr.strip()[-400:]))
        return r.stdout.strip()
    held = int(query("SELECT count() FROM %s" % table))
    if held:
        query("INSERT INTO %s SELECT * FROM %s" % (table, table))
    _note(log, fault="rows-twice", table=table, rows=held,
          now=int(query("SELECT count() FROM %s" % table)))
    return code


def _crash(real, fault, log, argv):
    """Runs the real node; the process of fault["role"] is killed with
    SIGKILL fault["after_s"] seconds after fault["trigger"] appears, and the
    wrapper then dies the same death, which is what whoever started it sees."""
    if "--role=%s" % fault["role"] not in argv:
        os.execv(real, [real] + argv)
    child = subprocess.Popen([real] + argv)
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    while child.poll() is None:
        if stop:
            return _stopped(child)
        if os.path.exists(fault["trigger"]):
            time.sleep(fault.get("after_s", 0.3))
            if child.poll() is None:
                child.kill()
                child.wait()
                _note(log, fault="crash", role=fault["role"], killed=child.pid, signal="SIGKILL")
                os.kill(os.getpid(), signal.SIGKILL)
        time.sleep(0.05)
    return child.returncode if child.returncode >= 0 else 128 - child.returncode


def _stopped(child):
    """Stopped by whoever started the wrapper: the real node is stopped with it."""
    child.terminate()
    try:
        child.wait(timeout=15)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait()
    return 143


def _probe(real, fault, log, argv):
    """Runs the real node and, from inside the run, keeps trying to connect
    to fault["endpoints"]: what a build that ignored the relocation could do
    at any moment of the restore or the recovery. Every attempt is logged
    with what it came to."""
    if "--role=%s" % fault["role"] not in argv:
        os.execv(real, [real] + argv)
    child = subprocess.Popen([real] + argv)
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    while child.poll() is None:
        if stop:
            return _stopped(child)
        for endpoint in fault["endpoints"]:
            host, _, port = endpoint.rpartition(":")
            s = socket.socket()
            s.settimeout(0.5)
            try:
                s.connect((host, int(port)))
                outcome = "connected"
            except OSError as e:
                outcome = errno.errorcode.get(e.errno, str(e))
            finally:
                s.close()
            _note(log, fault="probe", endpoint=endpoint, outcome=outcome, at=round(time.time(), 2))
        time.sleep(fault.get("every_s", 0.25))
    return child.returncode if child.returncode >= 0 else 128 - child.returncode


def _capabilities(real, fault, log, argv):
    if "--capabilities-json" not in argv:
        return subprocess.call([real] + argv)
    r = subprocess.run([real] + argv, capture_output=True, text=True)
    if r.returncode != 0:
        sys.stdout.write(r.stdout)
        sys.stderr.write(r.stderr)
        return r.returncode
    doc = json.loads(r.stdout)
    if fault.get("sql") is False:
        doc.setdefault("build", {})["sql"] = False
    hidden = fault.get("hide_connector")
    if hidden:
        doc["connectors"] = [c for c in doc.get("connectors") or [] if c.get("name") != hidden]
    for name, changes in (fault.get("connector") or {}).items():
        for c in doc.get("connectors") or []:
            if c.get("name") == name:
                c.update(changes)
    sys.stdout.write(json.dumps(doc))
    _note(log, fault="capabilities", changed={k: v for k, v in fault.items() if k != "kind"})
    return 0


# ---- altering a savepoint's scratch copy ----------------------------------------------

def _crc_table():
    table = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        table.append(c)
    return table


_CRC = _crc_table()


def crc32c(data):
    c = 0xFFFFFFFF
    for b in data:
        c = _CRC[(c ^ b) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


def _snapshots(restore_dir, checkpoint):
    """The snapshot files of one checkpoint of the job restored from
    `restore_dir` (<root>/_jobs/<job>), by the marker's own account."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(restore_dir)))
    state = None
    with open(os.path.join(restore_dir, "COMPLETED-%d" % checkpoint)) as f:
        for line in f:
            if line.startswith("state="):
                state = line.strip()[6:]
    out = []
    for d, _, files in os.walk(os.path.join(root, state)):
        for name in files:
            if name == "checkpoint-%d.snap" % checkpoint:
                out.append(os.path.join(d, name))
    return sorted(out)


def _rewrite(path, checkpoint, rows, schema):
    """Writes `rows` back as the snapshot at `path`, with the per-operator
    counts its metadata carries and the sidecar that makes it verify."""
    import pyarrow as pa
    import pyarrow.ipc as ipc
    md = dict(schema.metadata or {})
    ops = json.loads(md[b"clink.operators"].decode())
    for op in ops:
        mine = [r for r in rows if str(r[0]) == op["op_id"]]
        op["operator_rows"] = sum(1 for r in mine if r[1][:1] == b"\xff")
        op["keyed_rows"] = len(mine) - op["operator_rows"]
    md[b"clink.operators"] = json.dumps(ops, separators=(",", ":")).encode()
    schema = schema.with_metadata(md)
    table = pa.table({"op_id": pa.array([r[0] for r in rows], pa.uint64()),
                      "key_bytes": pa.array([r[1] for r in rows], pa.binary()),
                      "value_bytes": pa.array([r[2] for r in rows], pa.binary())}, schema=schema)
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, schema) as w:
        w.write_table(table)
    data = sink.getvalue().to_pybytes()
    with open(path, "wb") as f:
        f.write(data)
    with open(path + ".meta", "w") as f:
        f.write("clink_checkpoint_meta=1\ncheckpoint_id=%d\npayload_bytes=%d\npayload_crc32c=%d\n"
                % (checkpoint, len(data), crc32c(data)))


def alter(checkpoints, job, checkpoint, fault):
    """Applies a `state` edit to checkpoint `checkpoint` of `job` under the
    checkpoint directory `checkpoints`, in place."""
    try:
        return _state(fault, os.path.join(checkpoints, "_jobs", str(job)), checkpoint)
    except SystemExit as e:
        raise RuntimeError(str(e)) from None


def _state(fault, restore_dir, checkpoint):
    import pyarrow.ipc as ipc
    edit, op = fault["edit"], int(fault.get("operator") or 0)
    files = _snapshots(restore_dir, checkpoint)
    loaded = {}
    for path in files:
        t = ipc.open_stream(path).read_all()
        loaded[path] = (t.schema, list(zip(t.column("op_id").to_pylist(),
                                           t.column("key_bytes").to_pylist(),
                                           t.column("value_bytes").to_pylist())))
        # An operator may be named by its graph node: the snapshot says which
        # id it files that node under.
        for o in json.loads((t.schema.metadata or {})[b"clink.operators"].decode()):
            if fault.get("node") and o.get("node") == fault["node"]:
                op = int(o["op_id"])
    done = {"files": 0, "rows": 0, "what": []}
    target = None
    if edit == "drop-key":
        # One key's open windows: the least keyed row of the window operator.
        keyed = sorted(r[1] for _, rows in loaded.values() for r in rows
                       if r[0] == op and r[1][:1] != b"\xff")
        if keyed:
            target = keyed[0]
    for path, (schema, rows) in loaded.items():
        kept, touched = [], 0
        for r in rows:
            key = r[1]
            if edit == "drop-operator" and r[0] == op:
                touched += 1
                continue
            if edit == "drop-key" and r[0] == op and key == target:
                touched += 1
                done["what"].append(key[1:].decode(errors="replace"))
                continue
            if edit == "drop-watermark" and r[0] == op and key == b"\xffwinrow.wm":
                touched += 1
                continue
            if edit == "shift-offset" and key == b"\xff__kafka_off__:%d" % fault["partition"]:
                was = struct.unpack("<q", r[2])[0]
                r = (r[0], key, struct.pack("<q", was + fault["by"]))
                done["what"].append("partition %d: %d -> %d" % (fault["partition"], was,
                                                               was + fault["by"]))
                touched += 1
            if edit == "drop-position" and key == b"\xff__kafka_off__:%d" % fault["partition"]:
                done["what"].append("partition %d: position %d removed" % (
                    fault["partition"], struct.unpack("<q", r[2])[0]))
                touched += 1
                continue
            if edit == "truncate-aggregates" and r[0] == op and key[:1] != b"\xff":
                r = (r[0], key, r[2][:-fault.get("bytes", 7)])
                touched += 1
            if edit == "swap-bounds" and r[0] == op and key[:1] != b"\xff" and len(r[2]) >= 20:
                # A keyed row is a count and then its windows, each led by two
                # 64-bit bounds: the first window's are exchanged.
                v = r[2]
                r = (r[0], key, v[:4] + v[12:20] + v[4:12] + v[20:])
                touched += 1
            kept.append(r)
        if edit == "add-sink-row" and not done["rows"] and any(
                o["op_id"] == str(op) for o in json.loads(
                    (schema.metadata or {})[b"clink.operators"].decode())):
            kept.append((op, b"\xffpending.insert", json.dumps(fault["value"]).encode()))
            done["what"].append("operator %d" % op)
            touched += 1
        if touched:
            _rewrite(path, checkpoint, kept, schema)
            done["files"] += 1
            done["rows"] += touched
    if not done["rows"]:
        raise SystemExit("faults: the %s edit found nothing to alter in %s" % (edit, restore_dir))
    return done
