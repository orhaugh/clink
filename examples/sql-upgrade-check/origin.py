"""A job's life before anyone thought of validating an upgrade.

`run()` is the example's stand-in for production: it starts a Coordinator and
a Worker from one build, submits a SQL job against a Kafka endpoint and a
ClickHouse server, lets it read its topic up to given positions, takes a
savepoint there with `clink savepoint`, and stops. What it leaves behind is
what an operator would have: the job's checkpoint directory. Nothing here is
part of `clink-audit upgrade`; the validation commands start afterwards and
are handed the directory.

The savepoint is taken once the job has read its history. A savepoint's
source positions are read back with the build's own tools
(`clink state-export --checkpoint-dir`, then `clink state-cat --dataset
--json`), so "has read its history" is the job's own account, not a guess
from elapsed time.
"""

import json
import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import time
import urllib.request


class OriginError(RuntimeError):
    pass


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait(what, ready, timeout_s=60.0, procs=()):
    give_up = time.monotonic() + timeout_s
    while time.monotonic() < give_up:
        for name, p in procs:
            if p.poll() is not None:
                raise OriginError("%s exited (%s) while waiting for %s" % (name, p.returncode, what))
        got = ready()
        if got:
            return got
        time.sleep(0.2)
    raise OriginError("gave up after %g s waiting for %s" % (timeout_s, what))


def _health(port):
    try:
        urllib.request.urlopen("http://127.0.0.1:%d/api/v1/health" % port, timeout=1).read()
        return True
    except OSError:
        return False


class Cluster:
    """One Coordinator and one Worker of a build, on loopback."""

    def __init__(self, build, root, env=None, slots=32):
        self.build, self.root = build, os.path.abspath(root)
        self.env = dict({k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR", "TZ")
                         if k in os.environ}, **(env or {}))
        self.procs = []
        self.slots = slots
        for d in ("logs", "checkpoints", "ha"):
            os.makedirs(os.path.join(self.root, d), exist_ok=True)
        self.checkpoints = os.path.join(self.root, "checkpoints")

    def _spawn(self, name, args):
        with open(os.path.join(self.root, "logs", name + ".log"), "wb") as log:
            p = subprocess.Popen([self.build["node"]] + args, stdin=subprocess.DEVNULL, stdout=log,
                                 stderr=subprocess.STDOUT, env=self.env, start_new_session=True)
        self.procs.append((name, p))

    def start(self):
        self.control, self.http, wh = free_port(), free_port(), free_port()
        self._spawn("coordinator", ["--role=coordinator", "--bind-host=127.0.0.1",
                                    "--port=%d" % self.control, "--http-port=%d" % self.http,
                                    "--ha-dir=%s" % os.path.join(self.root, "ha")])
        _wait("the Coordinator", lambda: _health(self.http), procs=self.procs)
        self._spawn("worker-1", ["--role=worker", "--id=worker-1", "--coordinator-host=127.0.0.1",
                                 "--coordinator-port=%d" % self.control, "--port=%d" % free_port(),
                                 "--data-host=127.0.0.1", "--slots=%d" % self.slots,
                                 "--http-port=%d" % wh])
        _wait("the Worker", lambda: _health(wh), procs=self.procs)

    def stop(self):
        for _, p in self.procs:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):
                    pass
        for _, p in self.procs:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()

    def _run(self, argv, timeout_s=90):
        try:
            r = subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s,
                               env=self.env, stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            raise OriginError("%s did not end within %g s" % (os.path.basename(argv[0]), timeout_s))
        return r.returncode, (r.stdout + r.stderr).strip()

    def submit(self, sql, name, parallelism, extra=()):
        code, out = self._run([self.build["submit"], "--file", sql, "--coordinator-host",
                               "127.0.0.1", "--coordinator-port", str(self.http), "--name", name,
                               "-p", str(parallelism), "--checkpoint-dir", self.checkpoints,
                               "--checkpoint-interval-ms", "3600000",
                               "--max-restarts-on-worker-loss", "0"] + list(extra))
        m = re.search(r'"job_id":\s*(\d+)', out)
        if code != 0 or m is None:
            raise OriginError("the job was not accepted (exit %s): %s" % (code, out[-800:]))
        return int(m.group(1))

    def savepoint(self, job):
        code, out = self._run([self.build["clink"], "savepoint", "--job-id=%d" % job,
                               "--timeout-s=60", "--coordinator-port=%d" % self.control])
        m = re.search(r"ok=1\b.*\bid=(\d+)", out)
        if code != 0 or m is None:
            raise OriginError("no savepoint was taken (exit %s): %s" % (code, out[-800:]))
        return int(m.group(1))

    def cancel(self, job):
        self._run([self.build["clink"], "cancel", "--job-id=%d" % job,
                   "--coordinator-port=%d" % self.control])

    def failure(self, job):
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d/api/v1/jobs/%d" % (self.http, job),
                                        timeout=5) as r:
                doc = json.load(r)
        except (OSError, ValueError):
            return None
        errors = list(doc.get("errors") or []) + list(doc.get("subtask_errors") or [])
        return "; ".join(e if isinstance(e, str) else json.dumps(e) for e in errors)[:1500] or None


def positions(tools_clink, checkpoints, job, checkpoint, scratch):
    """The source positions one completed checkpoint records, {partition:
    offset}, read with the build's own dataset commands."""
    shutil.rmtree(scratch, ignore_errors=True)
    try:
        return _positions(tools_clink, checkpoints, job, checkpoint, scratch)
    except subprocess.TimeoutExpired as e:
        raise OriginError("%s did not end within %g s" % (os.path.basename(e.cmd[0]), e.timeout))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def _positions(tools_clink, checkpoints, job, checkpoint, scratch):
    # The job is running, and the exporter publishes nothing when one of the
    # job's markers moved while it read: it says to collect again, so the
    # same completed checkpoint is asked for a few times.
    for attempt in range(4):
        r = subprocess.run([tools_clink, "state-export", "--checkpoint-dir=%s" % checkpoints,
                            "--job=%d" % job, "--checkpoint=%d" % checkpoint,
                            "--commit-confirmation=no", "--out=%s" % scratch],
                           capture_output=True, text=True, timeout=120, stdin=subprocess.DEVNULL)
        if r.returncode == 0 or "refused (changed)" not in r.stdout + r.stderr:
            break
        time.sleep(0.25 * (attempt + 1))
    digest = next((line.split()[-1] for line in (r.stdout + r.stderr).split("\n")
                   if line.strip().startswith("digest ")), None)
    if r.returncode != 0 or digest is None:
        raise OriginError("checkpoint %d did not export: %s" % (checkpoint,
                                                                (r.stderr or r.stdout)[-600:]))
    c = subprocess.run([tools_clink, "state-cat", "--dataset=%s" % scratch, "--digest=%s" % digest,
                        "--json", "--max-rows=0"], capture_output=True, text=True, timeout=120,
                       stdin=subprocess.DEVNULL)
    if c.returncode != 0:
        raise OriginError("the dataset did not list: %s" % (c.stderr or c.stdout)[-600:])
    out = {}
    for slot in json.loads(c.stdout).get("slots") or []:
        for e in slot.get("entries") or []:
            key = bytes.fromhex(e.get("user_key_hex") or "")
            if key.startswith(b"__kafka_off__:"):
                out[int(key[len(b"__kafka_off__:"):])] = struct.unpack(
                    "<q", bytes.fromhex(e["value_hex"])[:8])[0]
    return out


def run(build, tools_clink, sql, name, parallelism, root, at, env=None, before_stop=None,
        submit_args=()):
    """Runs the job until its sources stand at `at` ({partition: offset}),
    takes a savepoint there and stops. `build` names the programs to run:
    {"clink", "node", "submit"}. Returns {"checkpoints", "job", "checkpoint",
    "positions", "savepoints_taken"}. `before_stop(cluster, job)` runs with
    the job still up, after the savepoint: production going on after the
    savepoint was taken. `submit_args` are further options of the
    submission (a state backend, say)."""
    cluster = Cluster(build, root, env)
    try:
        # Inside the try: a Worker that does not come up leaves no Coordinator.
        cluster.start()
        job = cluster.submit(sql, name, parallelism, submit_args)
        taken, got = 0, None
        give_up = time.monotonic() + 120
        while True:
            why = cluster.failure(job)
            if why:
                raise OriginError("the job failed: %s" % why)
            sp = cluster.savepoint(job)
            taken += 1
            got = positions(tools_clink, cluster.checkpoints, job, sp, os.path.join(root, "probe"))
            # A partition the job has read nothing of has no position yet.
            if all(got.get(p, 0) == o for p, o in at.items()):
                break
            if any(got.get(p, 0) > o for p, o in at.items()):
                raise OriginError("the job read past where its savepoint was wanted: %s, wanted %s"
                                  % (got, at))
            if time.monotonic() > give_up:
                raise OriginError("the job did not reach %s; it stands at %s" % (at, got))
            time.sleep(0.5)
        if before_stop is not None:
            before_stop(cluster, job)
        cluster.cancel(job)
        return {"checkpoints": cluster.checkpoints, "job": job, "checkpoint": sp,
                "positions": got, "savepoints_taken": taken}
    finally:
        cluster.stop()
