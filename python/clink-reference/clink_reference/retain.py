"""Retain a Kafka topic's records as a `clink-retained-log`.

    python -m clink_reference.retain --bootstrap HOST:PORT --topic NAME --out DIR
        [--from P=OFFSET,...] [--to P=OFFSET,...]
        [--isolation-level read_committed|read_uncommitted]
        [--config KEY=VALUE ...] [--config-file FILE] [--deadline-s SECONDS]

The read is read-only: partitions are assigned by offset under a group id made
for the read, and nothing is committed. A partition without a --from offset is
read from the start of its log, and one without a --to offset up to the end of
its log as it stood when the read began. Nothing is written unless every
partition's range was read whole; a topic that compacts is refused.

For upgrade validation of a SQL job, retain from where the job began to read
(the start of the log for a job that started with auto_offset_reset =
'earliest' and has never been moved), so that the log is the job's whole
history, and far enough past its savepoint to hold the continuation you want
checked. Retain before the topic's retention removes the history: a log that
starts later can only be used with a reference state taken at its start.

Connection settings beyond the bootstrap address are librdkafka's, given as
--config pairs or, for anything secret, in a JSON object --config-file names;
they are used for the read and written nowhere.

Exit status: 0 the log was written; 1 it could not be made whole (nothing is
written); 2 bad usage.
"""

import argparse
import json
import sys

from . import retained


def _positions(text, flag):
    out = {}
    for item in filter(None, (text or "").split(",")):
        p, sep, o = item.partition("=")
        if not sep or not p.strip().isdigit() or not o.strip().isdigit():
            raise SystemExit("%s: %r is not partition=offset" % (flag, item))
        out[int(p)] = int(o)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m clink_reference.retain", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", required=True)
    ap.add_argument("--topic", required=True)
    ap.add_argument("--out", required=True, help="a fresh directory")
    ap.add_argument("--from", dest="start", default="", help="partition=offset pairs")
    ap.add_argument("--to", dest="end", default="", help="partition=offset pairs")
    ap.add_argument("--isolation-level", default="read_committed",
                    choices=("read_committed", "read_uncommitted"))
    ap.add_argument("--config", action="append", default=[], metavar="KEY=VALUE")
    ap.add_argument("--config-file", help="a JSON object of librdkafka settings")
    ap.add_argument("--deadline-s", type=float, default=600.0)
    args = ap.parse_args(argv)
    config = {}
    if args.config_file:
        try:
            with open(args.config_file) as f:
                config = json.load(f)
        except (OSError, ValueError) as e:
            raise SystemExit("--config-file: %s" % e)
        if not isinstance(config, dict):
            raise SystemExit("--config-file: not a JSON object")
    for item in args.config:
        k, sep, v = item.partition("=")
        if not sep:
            raise SystemExit("--config: %r is not KEY=VALUE" % item)
        config[k] = v
    try:
        sha, doc = retained.capture(args.bootstrap, args.topic, args.out,
                                    start=_positions(args.start, "--from"),
                                    end=_positions(args.end, "--to"), config=config,
                                    isolation_level=args.isolation_level,
                                    deadline_s=args.deadline_s)
    except retained.LogError as e:
        print("retain: %s" % e, file=sys.stderr)
        return 1
    print("retained %s from cluster %s (topic id %s) into %s" % (
        doc["topic"], doc["cluster_id"], doc["topic_id"], args.out))
    for p in doc["partitions"]:
        print("  partition %d: [%d, %d), %d record(s)" % (p["partition"], p["from"], p["to"],
                                                         p["records"]))
    print("  log.json sha256 %s" % sha)
    return 0


if __name__ == "__main__":
    sys.exit(main())
