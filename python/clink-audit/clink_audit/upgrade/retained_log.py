"""A retained Kafka log, `clink-retained-log` version 1.

What a job's source read, kept so that it can be read again without the
cluster it came from: for one topic, each partition's records over a range of
offsets, with the identity the job's checkpoints name the log by.

    log.json               the topic's name, the cluster's id and the topic's
                           id, the isolation level the records were read at,
                           and for each partition its range [from, to), its
                           record count and its file's size and SHA-256
    partition-<n>.jsonl    one record a line, in offset order:
                           {"o": offset, "t": timestamp in ms or null,
                            "tt": 0 none | 1 create time | 2 log append time,
                            "k": key, "v": value, "h": [[name, value], ...]}
                           key, value and header values base64, or null

A range holds the records a consumer was delivered between its ends at that
isolation level. Offsets may be missing inside it: transaction markers and
aborted records are never delivered, and neither is a record compaction
removed. The range's end is exclusive and is where the reading stopped, so a
record at or past it is not part of the log.

`clink_reference.retain` writes this format from a live topic; the gate only
reads it. Nothing here opens a network connection.
"""

import base64
import hashlib
import json
import os

FORMAT = "clink-retained-log"
VERSION = 1
INDEX = "log.json"
ISOLATION_LEVELS = ("read_committed", "read_uncommitted")
MAX_PARTITIONS = 4096


class LogInvalid(Exception):
    """The directory is not the log its index describes."""


class LogUnsupported(Exception):
    """A log in a format or version this release does not read."""


class LogRecord:
    __slots__ = ("offset", "timestamp", "ts_type", "key", "value", "headers")

    def __init__(self, offset, timestamp, ts_type, key, value, headers=()):
        self.offset = offset
        self.timestamp = timestamp
        self.ts_type = ts_type
        self.key = key
        self.value = value
        self.headers = tuple(headers)


def partition_file(partition):
    return "partition-%d.jsonl" % partition


def _b64(data):
    return None if data is None else base64.b64encode(data).decode("ascii")


def _unb64(text, where):
    if text is None:
        return None
    if not isinstance(text, str):
        raise LogInvalid("%s is not base64 text or null" % where)
    try:
        return base64.b64decode(text, validate=True)
    except ValueError:
        raise LogInvalid("%s is not base64" % where)


def encode_record(r):
    return json.dumps({"o": r.offset, "t": r.timestamp, "tt": r.ts_type, "k": _b64(r.key),
                       "v": _b64(r.value),
                       "h": [[n, _b64(v)] for n, v in r.headers]},
                      separators=(",", ":"), sort_keys=True)


def write(directory, topic, cluster_id, topic_id, partitions, isolation_level="read_committed",
          captured=None):
    """Writes a log. `partitions` maps a partition to (from, to, records), the
    records in offset order. Returns the index document."""
    if isolation_level not in ISOLATION_LEVELS:
        raise ValueError("isolation level %r" % isolation_level)
    os.makedirs(directory, exist_ok=True)
    listed = []
    for p in sorted(partitions):
        start, end, records = partitions[p]
        last = start - 1
        lines = []
        for r in records:
            if r.offset <= last or r.offset >= end:
                raise ValueError("partition %d: offset %d is out of order or outside [%d, %d)"
                                 % (p, r.offset, start, end))
            last = r.offset
            lines.append(encode_record(r))
        data = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
        with open(os.path.join(directory, partition_file(p)), "wb") as f:
            f.write(data)
        listed.append({"partition": p, "from": start, "to": end, "records": len(lines),
                       "file": partition_file(p), "bytes": len(data),
                       "sha256": hashlib.sha256(data).hexdigest()})
    doc = {"format": FORMAT, "version": VERSION, "topic": topic, "cluster_id": cluster_id,
           "topic_id": topic_id, "isolation_level": isolation_level, "partitions": listed}
    if captured:
        doc["captured"] = captured
    with open(os.path.join(directory, INDEX), "w") as f:
        json.dump(doc, f, indent=1, sort_keys=True)
        f.write("\n")
    return doc


class Log:
    """A verified log: its identity, each partition's range, and its records."""

    def __init__(self, directory, doc, records):
        self.directory = directory
        self.document = doc
        self.topic = doc["topic"]
        self.cluster_id = doc["cluster_id"]
        self.topic_id = doc["topic_id"]
        self.isolation_level = doc["isolation_level"]
        self.ranges = {p["partition"]: (p["from"], p["to"]) for p in doc["partitions"]}
        self.records = records  # partition -> [LogRecord]

    @property
    def partitions(self):
        return sorted(self.ranges)

    def identity(self):
        return {"topic": self.topic, "cluster_id": self.cluster_id, "topic_id": self.topic_id}

    def starts(self):
        return {p: r[0] for p, r in self.ranges.items()}

    def ends(self):
        return {p: r[1] for p, r in self.ranges.items()}

    def count(self, since=None):
        """Records at or past `since[partition]` (every record when None)."""
        return sum(1 for p, recs in self.records.items() for r in recs
                   if since is None or r.offset >= since[p])


def _whole(v, where, least=0):
    if isinstance(v, bool) or not isinstance(v, int) or v < least:
        raise LogInvalid("%s must be a whole number of at least %d" % (where, least))
    return v


def load(directory):
    """Reads and verifies a log. Raises LogInvalid or LogUnsupported."""
    index = os.path.join(directory, INDEX)
    if os.path.islink(directory) or not os.path.isdir(directory):
        raise LogInvalid("%s is not a directory (a link is not followed)" % directory)
    if os.path.islink(index) or not os.path.isfile(index):
        raise LogInvalid("%s has no %s" % (directory, INDEX))
    try:
        with open(index, "rb") as f:
            doc = json.loads(f.read().decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as e:
        raise LogInvalid("%s is not JSON: %s" % (INDEX, e))
    if not isinstance(doc, dict) or doc.get("format") != FORMAT:
        raise LogUnsupported("format %r, not %r" % (doc.get("format") if isinstance(doc, dict)
                                                     else None, FORMAT))
    if doc.get("version") != VERSION:
        raise LogUnsupported("version %r of %s; this release reads version %d"
                             % (doc.get("version"), FORMAT, VERSION))
    for k in ("topic", "cluster_id", "topic_id"):
        if not isinstance(doc.get(k), str) or not doc[k]:
            raise LogInvalid("%s names no %s: a log is read under the identity the job's "
                             "checkpoints recorded, which this one does not give" % (INDEX, k))
    if doc.get("isolation_level") not in ISOLATION_LEVELS:
        raise LogInvalid("%s's isolation level is %r" % (INDEX, doc.get("isolation_level")))
    parts = doc.get("partitions")
    if not isinstance(parts, list) or not parts or len(parts) > MAX_PARTITIONS:
        raise LogInvalid("%s lists no partitions" % INDEX)
    seen = [p.get("partition") if isinstance(p, dict) else None for p in parts]
    if seen != list(range(len(parts))):
        raise LogInvalid("%s's partitions are %s, not every partition of the topic from 0 on: a "
                         "partition that is not retained cannot be served, and a job restored "
                         "against fewer partitions than it had is another job" % (INDEX, seen))
    records = {}
    for p in parts:
        n = p["partition"]
        start = _whole(p.get("from"), "partition %d's from" % n)
        end = _whole(p.get("to"), "partition %d's to" % n, start)
        name = p.get("file")
        if name != partition_file(n):
            raise LogInvalid("partition %d's file is %r, not %s" % (n, name, partition_file(n)))
        path = os.path.join(directory, name)
        if os.path.islink(path) or not os.path.isfile(path):
            raise LogInvalid("%s is listed and missing" % name)
        with open(path, "rb") as f:
            data = f.read()
        if len(data) != p.get("bytes"):
            raise LogInvalid("%s has %d bytes, its index records %s (truncated or extended)"
                             % (name, len(data), p.get("bytes")))
        if hashlib.sha256(data).hexdigest() != p.get("sha256"):
            raise LogInvalid("%s does not hash to what its index records" % name)
        recs, last = [], start - 1
        for i, line in enumerate(data.decode("utf-8").split("\n")):
            if not line:
                continue
            where = "%s line %d" % (name, i + 1)
            try:
                d = json.loads(line)
            except ValueError:
                raise LogInvalid("%s is not JSON" % where)
            if not isinstance(d, dict):
                raise LogInvalid("%s is not a record" % where)
            o = _whole(d.get("o"), where + "'s offset")
            if o <= last or o >= end:
                raise LogInvalid("%s: offset %d is out of order or outside [%d, %d)"
                                 % (where, o, start, end))
            last = o
            t = d.get("t")
            if t is not None and (isinstance(t, bool) or not isinstance(t, int)):
                raise LogInvalid("%s's timestamp is not whole milliseconds or null" % where)
            tt = d.get("tt", 1 if t is not None else 0)
            if tt not in (0, 1, 2):
                raise LogInvalid("%s's timestamp type is %r" % (where, tt))
            headers = []
            for h in d.get("h") or []:
                if not isinstance(h, list) or len(h) != 2 or not isinstance(h[0], str):
                    raise LogInvalid("%s holds a header that is not [name, value]" % where)
                headers.append((h[0], _unb64(h[1], where + "'s header")))
            recs.append(LogRecord(o, t, tt, _unb64(d.get("k"), where + "'s key"),
                                  _unb64(d.get("v"), where + "'s value"), headers))
        if len(recs) != p.get("records"):
            raise LogInvalid("%s holds %d records, its index records %s"
                             % (name, len(recs), p.get("records")))
        records[n] = recs
    return Log(directory, doc, records)
