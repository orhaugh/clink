"""clink-audit upgrade: validate a candidate build against retained evidence.

A compiled job, with its test definition:

    clink-audit upgrade record --test=FILE --out=DIR --tools-clink=PATH
        --baseline-clink=PATH --baseline-node=PATH --baseline-job=PATH

    clink-audit upgrade check --test=FILE --evidence=DIR --evidence-digest=SHA256
        --out=DIR --tools-clink=PATH
        --baseline-clink=PATH --baseline-node=PATH --baseline-job=PATH
        --candidate-clink=PATH --candidate-node=PATH --candidate-job=PATH

A SQL job of yours (docs/internals/upgrade-validation.md, "SQL jobs and
existing savepoints", gives the supported subset). The evidence is made from
a savepoint that already exists, with the SQL and parallelism it was taken
under, the destination table's definition and a retained log of the source:

    clink-audit upgrade import --sql=FILE --parallelism=N --destination-ddl=FILE
        --checkpoint-dir=DIR --job=ID --checkpoint=N --source-log=DIR
        [--history-from-job-start | --reference-state=FILE --reference-state-sha256=SHA256]
        [--continue-to=P=OFFSET,...] [--reference-cmd=COMMAND --reference-file=PATH ...]
        [--write-reference-state=FILE]
        --out=DIR --tools-clink=PATH
        --baseline-clink=PATH --baseline-node=PATH --baseline-submit-sql=PATH

or from a savepoint the baseline takes now, over the retained log, at the
positions given:

    clink-audit upgrade record --sql=FILE --parallelism=N --destination-ddl=FILE
        --source-log=DIR --savepoint-at=P=OFFSET,... [--continue-to=P=OFFSET,...]
        [--reference-cmd=COMMAND --reference-file=PATH ...]
        (--clickhouse-server=BINARY | --clickhouse-endpoint=HOST:PORT --clickhouse-http-port=N)
        --out=DIR --tools-clink=PATH
        --baseline-clink=PATH --baseline-node=PATH --baseline-submit-sql=PATH

and checked:

    clink-audit upgrade check --sql=FILE --evidence=DIR --evidence-digest=SHA256
        --out=DIR --tools-clink=PATH
        --baseline-clink=PATH --baseline-node=PATH --baseline-submit-sql=PATH
        --candidate-clink=PATH --candidate-node=PATH --candidate-submit-sql=PATH
        (--clickhouse-server=BINARY | --clickhouse-endpoint=HOST:PORT --clickhouse-http-port=N)
        [--reference-cmd=COMMAND --reference-file=PATH ...]

Every path is explicit: nothing is taken from the evidence, and nothing it
names is run. The reference is the program --reference-cmd names, run as
`COMMAND <request.json> <result.json>`; --reference-file names each file that
defines it, which the evidence binds by hash, so a check against another
reference is refused. `import` and `record` print the evidence's digest,
which is kept somewhere the evidence is not and given back to `check`.

A savepoint alone does not say what its open windows should hold. The
reference computes that from the job's history: --history-from-job-start says
the retained log starts where the job started reading. A log that starts
later needs --reference-state, the reference's own state at the log's start,
with the hash kept when it was written: --write-reference-state writes one at
a savepoint the reference has just been seen to agree with, for a later
savepoint's import. With neither, the builds are still compared with each
other and the reference's checks are not established.

A restored job's state is read from what it stores, which shows a window held
only where the continuation closes it, or has the job write its group again:
a record is added to the group, or another window of the group closes. Where
the retained continuation does none of this for some of the savepoint's
windows, `restore.exercised` is not established and names them, and `import`
and `record` say so beside the digest: retain the topic further and make the
evidence again. The same check says which partitions' restored watermark
progress the result depends on, and draws no verdict from it: a partition
that goes on delivering supersedes its own progress at once.

A SQL job's restored runs read a replica of the retained log on loopback and
write to a database made for the run on a disposable ClickHouse server:
--clickhouse-server names a ClickHouse binary to start one for the command,
--clickhouse-endpoint one already running on loopback (its password is read
from the environment variable --clickhouse-password-env names). Neither the
SQL's own endpoints nor anything else off loopback is reachable from a run,
which is proven before a build runs; a server the SQL itself names is not
taken as disposable, whichever option names it.

Limits: --timeout-s bounds the whole command and whatever it has running
then, --run-timeout-s each build's run, --max-rss-mib the resident memory of
a run's processes and --max-output-mib the bytes a run, or a program run
outside one, writes. A limit reached stops the run and leaves its checks
unavailable, never passed and never failed; so does a program of a build's
still running at its own limit, which is not read as the build's refusal.

Exit status: 0 every required check passed; 1 a check failed; 3 not
established (a required check could not run or is unsupported, the run was
interrupted, or the command stopped on an error of its own); 2 bad usage.
record and import exit as their own report says: 0 when the evidence was
written whole, which says nothing else of it (a check made then that is not
established is named in a note); 1 when a check made as the evidence was
written failed (the evidence is still written, with that check in it) and,
for a SQL job, when what was given is damaged or contradicts itself, such as
a snapshot that does not verify or the log of another topic (nothing is
written); 3 when nothing could be written because something needed is not
there or is outside the supported contract.
"""

import argparse
import os
import signal
import sys
import traceback

from . import EXIT_NOT_ESTABLISHED, EXIT_USAGE
from . import definition, gate
from .builds import BuildError
from .cluster import RunStopped
from .isolate import NETNS_ENV, OUTSIDE_ENV, RunIsolation


def _parser():
    ap = argparse.ArgumentParser(prog="clink-audit upgrade", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)

    def builds(p, names):
        p.add_argument("--tools-clink", required=True,
                       help="the clink that exports, verifies and lists datasets (not under test)")
        for b in names:
            p.add_argument("--%s-clink" % b, required=True)
            p.add_argument("--%s-node" % b, required=True, help="its clink_node")
            p.add_argument("--%s-job" % b, help="with --test: the job module built against it")
            p.add_argument("--%s-submit-sql" % b,
                           help="with --sql: its clink_submit_sql, which plans and submits the SQL")

    def limits(p):
        p.add_argument("--timeout-s", type=float, default=900,
                       help="the whole command's time limit (default 900)")
        p.add_argument("--run-timeout-s", type=float, default=180,
                       help="each build's run (default 180)")
        p.add_argument("--max-rss-mib", type=int, default=4096,
                       help="the resident memory of a run's processes (default 4096)")
        p.add_argument("--max-output-mib", type=float, default=256,
                       help="the bytes a run, or a program run outside one, writes (default 256)")

    def subject(p):
        p.add_argument("--sql", help="the SQL job, as it was submitted")
        p.add_argument("--parallelism", type=int,
                       help="with --sql: the parallelism the savepoint is taken at")
        p.add_argument("--destination-ddl",
                       help="with --sql: the destination table's CREATE TABLE statement")
        p.add_argument("--reference-cmd",
                       help="with --sql: the reference program, run as COMMAND <request> <result>")
        p.add_argument("--reference-file", action="append", default=[],
                       help="with --sql: a file that defines the reference (repeat for each)")

    def source(p):
        p.add_argument("--write-reference-state", metavar="FILE",
                       help="with --sql: have the reference write its own state at the savepoint "
                            "to FILE, once the savepoint is seen to equal it (windowed jobs)")
        p.add_argument("--source-log", help="with --sql: the retained log of the source topic "
                       "(clink-retained-log; python -m clink_reference.retain writes one)")
        p.add_argument("--continue-to", help="with --sql: where the continuation ends, "
                       "partition=offset pairs (default: the log's end)")

    def services(p):
        p.add_argument("--clickhouse-server",
                       help="with --sql: a ClickHouse binary; a disposable server is started")
        p.add_argument("--clickhouse-endpoint",
                       help="with --sql: host:port (native protocol) of a disposable server "
                            "already running on loopback")
        p.add_argument("--clickhouse-http-port", type=int,
                       help="with --clickhouse-endpoint: its HTTP port")
        p.add_argument("--clickhouse-user", default="default")
        p.add_argument("--clickhouse-password-env", default="CLINK_UPGRADE_CH_PASSWORD",
                       help="with --clickhouse-endpoint: the environment variable holding its "
                            "password")

    p = sub.add_parser("record", help="record evidence with the baseline")
    p.add_argument("--test", help="the test definition (clink-upgrade-test) of a compiled job")
    p.add_argument("--out", required=True, help="a fresh directory")
    builds(p, ("baseline",))
    limits(p)
    subject(p)
    source(p)
    services(p)
    p.add_argument("--savepoint-at", help="with --sql: the positions the savepoint is taken at, "
                   "partition=offset pairs")
    p.add_argument("--work", help="where the baseline's run is kept (default <out>.work)")

    p = sub.add_parser("import", help="make evidence from a SQL job's existing savepoint")
    p.add_argument("--out", required=True, help="a fresh directory")
    builds(p, ("baseline",))
    limits(p)
    subject(p)
    source(p)
    p.add_argument("--checkpoint-dir", required=True,
                   help="the checkpoint directory the job wrote to (read, never written)")
    p.add_argument("--job", type=int, required=True, help="the job's id in that directory")
    p.add_argument("--checkpoint", type=int, required=True,
                   help="the completed checkpoint or savepoint to keep")
    p.add_argument("--history-from-job-start", action="store_true",
                   help="the retained log starts where the job started reading, so it is the "
                        "job's whole history")
    p.add_argument("--reference-state",
                   help="the reference's own earlier state at the log's start "
                        "(clink-reference-window-state)")
    p.add_argument("--reference-state-sha256",
                   help="that state's hash, kept when it was verified")
    p.add_argument("--work", help="where the import's working files are kept (default <out>.work)")

    p = sub.add_parser("check", help="check a candidate against recorded evidence")
    p.add_argument("--test", help="the test definition (clink-upgrade-test) of a compiled job")
    p.add_argument("--out", required=True, help="a fresh directory")
    builds(p, ("baseline", "candidate"))
    limits(p)
    subject(p)
    services(p)
    p.add_argument("--evidence", required=True)
    p.add_argument("--evidence-digest", required=True,
                   help="the digest record or import printed")
    return ap


SQL_ONLY = ("parallelism", "destination_ddl", "reference_cmd", "reference_file", "source_log",
            "continue_to", "clickhouse_server", "clickhouse_endpoint", "clickhouse_http_port",
            "savepoint_at", "write_reference_state")


def _mode(args):
    """"sql" or "test", once the flags given are seen to belong to one."""
    sql, test = getattr(args, "sql", None), getattr(args, "test", None)
    if args.command == "import":
        if not sql:
            raise gate.Usage("import needs --sql: the SQL the savepoint was taken under")
        test = None
    elif bool(sql) == bool(test):
        raise gate.Usage("give --test (a compiled job's test definition) or --sql (a SQL job), "
                         "one of them")
    names = ("baseline", "candidate") if args.command == "check" else ("baseline",)
    if sql:
        given = [n for n in names if getattr(args, n + "_job")]
        if given:
            raise gate.Usage("--%s-job belongs to --test; a SQL job is planned and submitted by "
                             "--%s-submit-sql" % (given[0], given[0]))
        if args.command != "check" and not args.source_log:
            raise gate.Usage("--source-log is required with --sql")
        if args.command == "record" and not args.savepoint_at:
            raise gate.Usage("--savepoint-at is required with --sql: the positions the baseline "
                             "is held at for its savepoint")
        return "sql"
    for n in names:
        if not getattr(args, n + "_job"):
            raise gate.Usage("--%s-job is required with --test" % n)
        if getattr(args, n + "_submit_sql"):
            raise gate.Usage("--%s-submit-sql belongs to --sql" % n)
    stray = [k for k in SQL_ONLY if getattr(args, k, None)]
    if stray:
        raise gate.Usage("--%s belongs to --sql" % stray[0].replace("_", "-"))
    return "test"


def main(argv=None, isolation=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    args = _parser().parse_args(argv)
    try:
        mode = _mode(args)
    except gate.Usage as e:
        print("clink-audit upgrade: %s" % e, file=sys.stderr)
        return EXIT_USAGE
    iso = isolation or RunIsolation()
    if isolation is None and iso.needs_reexec():
        wrapped = iso.reexec_argv([sys.executable, "-m", "clink_audit", "upgrade"] + argv)
        if wrapped is None:
            print("clink-audit upgrade: no loopback-only namespace can be made here (unshare is "
                  "needed); nothing ran", file=sys.stderr)
            return EXIT_NOT_ESTABLISHED
        env = dict(os.environ)
        env[NETNS_ENV] = "1"
        env[OUTSIDE_ENV] = iso.outside_probe()
        package_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        env["PYTHONPATH"] = os.pathsep.join(p for p in (package_root, env.get("PYTHONPATH")) if p)
        os.execvpe(wrapped[0], wrapped, env)
    iso.establish()

    stop = {"why": ""}

    def on_signal(signum, _frame):
        stop["why"] = "signal %d" % signum

    old = {s: signal.signal(s, on_signal) for s in (signal.SIGINT, signal.SIGTERM)}
    try:
        if mode == "sql":
            from . import sqlgate
            run = {"record": sqlgate.record, "import": sqlgate.import_, "check": sqlgate.check}
            return run[args.command](args, iso, lambda: stop["why"])
        if args.command == "record":
            return gate.record(args, iso, lambda: stop["why"])
        return gate.check(args, iso, lambda: stop["why"])
    except (gate.Usage, BuildError, definition.DefinitionError, OSError) as e:
        print("clink-audit upgrade: %s" % e, file=sys.stderr)
        return EXIT_USAGE
    except RunStopped as e:
        # A limit or an interrupt met outside any run: nothing is established.
        print("clink-audit upgrade: stopped (%s): %s; nothing is established by this command"
              % (e.kind, e.detail), file=sys.stderr)
        return EXIT_NOT_ESTABLISHED
    except Exception:  # noqa: BLE001 - an error of the workflow's own is no verdict
        # Never the interpreter's own exit status for an uncaught error, which
        # is 1 and would read as a failed check.
        traceback.print_exc()
        print("clink-audit upgrade: stopped on an error of its own; nothing is established by "
              "this command", file=sys.stderr)
        return EXIT_NOT_ESTABLISHED
    finally:
        for s, h in old.items():
            signal.signal(s, h)
