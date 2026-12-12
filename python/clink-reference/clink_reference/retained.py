"""A retained Kafka log (`clink-retained-log` version 1): read, write, capture.

Upgrade validation restores a job from a savepoint and lets it read on. The
records it reads then, and the history an independent reference needs, come
from a log retained beforehand, so that neither the check nor the reference
touches the cluster the job ran against:

    log.json               the topic's name, the cluster's id and the topic's
                           id, the isolation level the records were read at,
                           and for each partition its range [from, to), its
                           record count and its file's size and SHA-256
    partition-<n>.jsonl    one record a line, in offset order:
                           {"o": offset, "t": timestamp in ms or null,
                            "tt": 0 none | 1 create time | 2 log append time,
                            "k": key, "v": value, "h": [[name, value], ...]}
                           key, value and header values base64, or null

`capture` writes one from a live topic, read-only: it assigns partitions
itself under a group id made for the read and commits nothing. A partition's
range is kept only when the read positively passed its end (a record at or
past it was delivered, or the end of the log was reached at or past it), and
a topic that compacts is refused, since compaction removes records without
leaving a sign in the offsets. `load` verifies a log against its index.

This reader is written apart from the one the check itself uses
(clink_audit.upgrade.retained_log), from the layout above.
"""

import base64
import hashlib
import json
import os
import time
import uuid

from .kafka_range import Record, client_versions, kafka_uuid_text

FORMAT = "clink-retained-log"
VERSION = 1
INDEX = "log.json"


class LogError(ValueError):
    """A directory that is not the log its index describes, or a capture
    that could not be made whole."""


def _b64(data):
    return None if data is None else base64.b64encode(data).decode("ascii")


def _unb64(text):
    return None if text is None else base64.b64decode(text, validate=True)


class RetainedLog:
    def __init__(self, directory, document, partitions):
        self.directory = directory
        self.document = document
        self.topic = document["topic"]
        self.cluster_id = document["cluster_id"]
        self.topic_id = document["topic_id"]
        self.isolation_level = document["isolation_level"]
        self.ranges = {p["partition"]: (p["from"], p["to"]) for p in document["partitions"]}
        self._records = partitions
        with open(os.path.join(directory, INDEX), "rb") as f:
            self.sha256 = hashlib.sha256(f.read()).hexdigest()

    @property
    def partitions(self):
        return sorted(self.ranges)

    def records(self, partition, start=None, end=None):
        """The partition's records with start <= offset < end, in offset
        order."""
        for r in self._records[partition]:
            if (start is None or r.offset >= start) and (end is None or r.offset < end):
                yield r


def load(directory):
    try:
        with open(os.path.join(directory, INDEX), "rb") as f:
            doc = json.loads(f.read().decode("utf-8"))
    except (OSError, ValueError) as e:
        raise LogError("%s holds no readable %s: %s" % (directory, INDEX, e)) from e
    if not isinstance(doc, dict) or doc.get("format") != FORMAT or doc.get("version") != VERSION:
        raise LogError("%s is not a %s version %d log" % (directory, FORMAT, VERSION))
    parts = {}
    try:
        listed = [p["partition"] for p in doc["partitions"]]
        if listed != list(range(len(listed))) or not listed:
            raise LogError("the log does not list every partition from 0 on")
        for p in doc["partitions"]:
            n, start, end = p["partition"], p["from"], p["to"]
            with open(os.path.join(directory, p["file"]), "rb") as f:
                data = f.read()
            if hashlib.sha256(data).hexdigest() != p["sha256"] or len(data) != p["bytes"]:
                raise LogError("%s is not the file the index records" % p["file"])
            recs, last = [], start - 1
            for line in data.decode("utf-8").split("\n"):
                if not line:
                    continue
                d = json.loads(line)
                if not last < d["o"] < end:
                    raise LogError("%s: offset %s is out of order or outside [%d, %d)"
                                   % (p["file"], d["o"], start, end))
                last = d["o"]
                recs.append(Record(topic=doc["topic"], partition=n, offset=d["o"],
                                   key=_unb64(d.get("k")), value=_unb64(d.get("v")),
                                   timestamp_ms=d.get("t"),
                                   headers=[(h[0], _unb64(h[1])) for h in d.get("h") or []]))
            if len(recs) != p["records"]:
                raise LogError("%s holds %d records, the index records %s"
                               % (p["file"], len(recs), p["records"]))
            parts[n] = recs
    except (KeyError, TypeError, ValueError, OSError) as e:
        if isinstance(e, LogError):
            raise
        raise LogError("the log at %s is malformed: %s" % (directory, e)) from e
    return RetainedLog(directory, doc, parts)


def write(directory, topic, cluster_id, topic_id, partitions, isolation_level="read_committed",
          captured=None, timestamp_types=None):
    """Writes a log. `partitions` maps a partition to (from, to, [Record])."""
    os.makedirs(directory, exist_ok=True)
    listed = []
    for p in sorted(partitions):
        start, end, records = partitions[p]
        lines, last = [], start - 1
        for r in records:
            if not last < r.offset < end:
                raise LogError("partition %d: offset %d is out of order or outside [%d, %d)"
                               % (p, r.offset, start, end))
            last = r.offset
            tt = (timestamp_types or {}).get((p, r.offset), 1 if r.timestamp_ms is not None else 0)
            lines.append(json.dumps(
                {"o": r.offset, "t": r.timestamp_ms, "tt": tt, "k": _b64(r.key), "v": _b64(r.value),
                 "h": [[n, _b64(v)] for n, v in (r.headers or [])]},
                separators=(",", ":"), sort_keys=True))
        data = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
        name = "partition-%d.jsonl" % p
        with open(os.path.join(directory, name), "wb") as f:
            f.write(data)
        listed.append({"partition": p, "from": start, "to": end, "records": len(lines),
                       "file": name, "bytes": len(data),
                       "sha256": hashlib.sha256(data).hexdigest()})
    doc = {"format": FORMAT, "version": VERSION, "topic": topic, "cluster_id": cluster_id,
           "topic_id": topic_id, "isolation_level": isolation_level, "partitions": listed}
    if captured:
        doc["captured"] = captured
    text = (json.dumps(doc, indent=1, sort_keys=True) + "\n").encode("utf-8")
    with open(os.path.join(directory, INDEX), "wb") as f:
        f.write(text)
    return hashlib.sha256(text).hexdigest()


def capture(bootstrap, topic, out, start=None, end=None, config=None,
            isolation_level="read_committed", deadline_s=600.0, max_records=50_000_000,
            max_bytes=8 << 30, request_timeout_s=15.0):
    """Retains `topic` from a live cluster into the fresh directory `out`.

    start, end: {partition: offset}. A partition without a start is read from
    the beginning of its log, and one without an end up to the end of its log
    as it stood when the capture began (the last stable offset under
    read_committed). Returns (index sha256, the index document); raises
    LogError when any partition's range could not be read whole, and then
    writes nothing."""
    from confluent_kafka import Consumer, KafkaError, TopicCollection, TopicPartition
    from confluent_kafka.admin import AdminClient, ConfigResource

    if os.path.lexists(out):
        raise LogError("%s already exists; a capture writes a fresh directory" % out)
    if isolation_level not in ("read_committed", "read_uncommitted"):
        raise LogError("isolation level %r" % isolation_level)
    base = {"bootstrap.servers": bootstrap}
    base.update(config or {})
    admin = AdminClient(dict(base))
    try:
        cluster_id = admin.describe_cluster(request_timeout=request_timeout_s).result().cluster_id
        desc = admin.describe_topics(TopicCollection([topic]),
                                     request_timeout=request_timeout_s)[topic].result()
        tid = desc.topic_id
        topic_id = kafka_uuid_text(tid.get_most_significant_bits(),
                                   tid.get_least_significant_bits()) if tid is not None else None
        count = len(desc.partitions)
        res = ConfigResource(ConfigResource.Type.TOPIC, topic)
        policy = admin.describe_configs([res], request_timeout=request_timeout_s)[res].result()[
            "cleanup.policy"].value
    except Exception as e:  # noqa: BLE001 - any failure leaves the identity unconfirmed
        raise LogError("topic %s could not be described on %s: %s" % (topic, bootstrap, e)) from e
    if not cluster_id or not topic_id or topic_id == "AAAAAAAAAAAAAAAAAAAAAA":
        raise LogError("the cluster reports no id for itself or for topic %s: a log without them "
                       "cannot be told from a topic created again under the same name" % topic)
    if "compact" in policy.split(","):
        raise LogError("topic %s compacts (cleanup.policy=%s), which removes records from a "
                       "range without leaving a sign in its offsets" % (topic, policy))
    started = time.monotonic()
    total, size = 0, 0
    partitions, kinds = {}, {}
    for p in range(count):
        where = "%s[%d]" % (topic, p)
        conf = dict(base)
        conf.update({"group.id": "clink-retain-" + uuid.uuid4().hex, "enable.auto.commit": False,
                     "enable.partition.eof": True, "auto.offset.reset": "error",
                     "isolation.level": isolation_level})
        consumer = Consumer(conf)
        try:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p),
                                                       timeout=request_timeout_s, cached=False)
            first = (start or {}).get(p, low)
            last = (end or {}).get(p, high)
            if first < low:
                raise LogError("%s: offsets from %d are no longer in the topic (its log now "
                               "starts at %d)" % (where, first, low))
            if last > high or last < first:
                raise LogError("%s: the range [%d, %d) is not within the log, which ends at %d"
                               % (where, first, last, high))
            recs = []
            if first < last:
                consumer.assign([TopicPartition(topic, p, first)])
                while True:
                    if time.monotonic() - started > deadline_s:
                        raise LogError("%s: the deadline (%.0f s) passed before the range's end"
                                       % (where, deadline_s))
                    msg = consumer.poll(1.0)
                    if msg is None:
                        continue  # a quiet poll proves nothing
                    err = msg.error()
                    if err is not None:
                        if err.code() == KafkaError._PARTITION_EOF:
                            if msg.offset() >= last:
                                break
                            continue
                        raise LogError("%s: %s" % (where, err.str()))
                    off = msg.offset()
                    if off >= last:
                        break
                    ts_type, ts = msg.timestamp()
                    total += 1
                    size += len(msg.value() or b"") + len(msg.key() or b"")
                    if total > max_records or size > max_bytes:
                        raise LogError("%s: the capture passed its bound (%d records, %d bytes)"
                                       % (where, max_records, max_bytes))
                    recs.append(Record(topic=topic, partition=p, offset=off, key=msg.key(),
                                       value=msg.value(), timestamp_ms=ts if ts_type else None,
                                       headers=list(msg.headers() or [])))
                    kinds[(p, off)] = int(ts_type)
            partitions[p] = (first, last, recs)
        finally:
            consumer.close()
    client, library = client_versions()
    sha = write(out, topic, cluster_id, topic_id, partitions, isolation_level,
                captured={"client": "confluent-kafka %s over librdkafka %s" % (client, library),
                          "cleanup_policy": policy, "records": total,
                          "seconds": round(time.monotonic() - started, 2)},
                timestamp_types=kinds)
    with open(os.path.join(out, INDEX)) as f:
        return sha, json.load(f)
