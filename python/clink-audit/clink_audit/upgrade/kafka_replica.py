"""A read-only replica of a retained Kafka log, served on loopback.

A restored Kafka source refuses a log that is not the one its checkpoint
names: it reads the cluster's id and the topic's id and compares them with
the identity row beside its positions. A disposable broker cannot be given a
chosen topic id, and offsets cannot be chosen when records are produced
again, so a restore against one would need the savepoint rewritten, which is
the state under test. The replica instead presents the retained records under
the recorded cluster id, topic name, topic id and partition count, each record
at its recorded offset with its recorded timestamp, key, value and headers,
so the engine's own identity check and seek run unchanged against it.

It speaks the part of the Kafka protocol a consumer with a manual assignment
uses, in the versions it advertises: ApiVersions 0-3, Metadata 1-12,
ListOffsets 1-5, Fetch 4-11, FindCoordinator 0-2, OffsetFetch 1-5 and
OffsetCommit 2-7. Produce is advertised (a client derives its message format
from it) and never served: a write closes the connection and is counted. A
group's offsets are never stored: OffsetFetch answers that none is committed,
and an OffsetCommit is acknowledged and counted, so a build that commits is
seen and nothing it commits is kept.

Records at or past a partition's hold are in the log (the log's end says so)
and are not delivered until release(): the gate proves a restore before the
job can read anything new. Every request is counted, and the first offset a
consumer fetched from each partition is kept, which a restored source, a
fresh one and one whose position moved all show differently.
"""

import socket
import socketserver
import struct
import threading
import time
import uuid

API_PRODUCE, API_FETCH, API_LIST_OFFSETS, API_METADATA = 0, 1, 2, 3
API_OFFSET_COMMIT, API_OFFSET_FETCH, API_FIND_COORDINATOR, API_VERSIONS = 8, 9, 10, 18

# api key -> (lowest, highest) version served.
SERVED = {
    API_PRODUCE: (3, 7),
    API_FETCH: (4, 11),
    API_LIST_OFFSETS: (1, 5),
    API_METADATA: (1, 12),
    API_OFFSET_COMMIT: (2, 7),
    API_OFFSET_FETCH: (1, 5),
    API_FIND_COORDINATOR: (0, 2),
    API_VERSIONS: (0, 3),
}
# The first version of each whose header and body use compact, tagged fields.
_FLEXIBLE = {API_METADATA: 9, API_VERSIONS: 3}

ERR_NONE = 0
ERR_OFFSET_OUT_OF_RANGE = 1
ERR_UNKNOWN_TOPIC_OR_PARTITION = 3
ERR_UNSUPPORTED_VERSION = 35
ERR_UNKNOWN_TOPIC_ID = 100

NODE_ID = 1
MAX_BATCH_RECORDS = 500
MAX_BATCH_BYTES = 256 << 10
MAX_HOLD_S = 0.5

TS_NOT_AVAILABLE, TS_CREATE, TS_LOG_APPEND = 0, 1, 2


def _crc32c_table():
    table = []
    for n in range(256):
        c = n
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        table.append(c)
    return table


_CRC = _crc32c_table()


def crc32c(data):
    """CRC-32C (Castagnoli), which a version 2 record batch carries."""
    crc = 0xFFFFFFFF
    table = _CRC
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def uuid_bytes(text):
    """A Kafka UUID from its text (URL-safe base64 without padding), or the
    zero id for None."""
    import base64
    if not text:
        return b"\x00" * 16
    raw = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    if len(raw) != 16:
        raise ValueError("%r is not a Kafka UUID" % text)
    return raw


class Record:
    __slots__ = ("offset", "timestamp", "ts_type", "key", "value", "headers")

    def __init__(self, offset, timestamp, ts_type, key, value, headers=()):
        self.offset = offset
        self.timestamp = timestamp
        self.ts_type = ts_type
        self.key = key
        self.value = value
        self.headers = tuple(headers)

    def size(self):
        return 32 + len(self.key or b"") + len(self.value or b"") + sum(
            len(k) + len(v or b"") + 4 for k, v in self.headers)


class Partition:
    """One partition's retained records, [start, end), with offsets as
    recorded. `hold` is the first offset not delivered yet."""

    def __init__(self, index, start, end, records):
        self.index = index
        self.start = start
        self.end = end
        self.records = list(records)
        self.offsets = [r.offset for r in self.records]
        if any(b <= a for a, b in zip(self.offsets, self.offsets[1:])):
            raise ValueError("partition %d's records are not in offset order" % index)
        if self.offsets and (self.offsets[0] < start or self.offsets[-1] >= end):
            raise ValueError("partition %d holds a record outside [%d, %d)" % (index, start, end))
        self.hold = end


class Topic:
    def __init__(self, name, topic_id, partitions):
        self.name = name
        self.topic_id = topic_id if isinstance(topic_id, bytes) else uuid_bytes(topic_id)
        self.partitions = {p.index: p for p in partitions}
        if sorted(self.partitions) != list(range(len(self.partitions))):
            raise ValueError("topic %s's partitions are not 0..%d" % (name, len(self.partitions) - 1))


# ---- the wire ---------------------------------------------------------------------------

class _Reader:
    def __init__(self, data):
        self.b = data
        self.p = 0

    def _take(self, fmt, n):
        if self.p + n > len(self.b):
            raise ValueError("a request shorter than its fields")
        (v,) = struct.unpack_from(fmt, self.b, self.p)
        self.p += n
        return v

    def i8(self):
        return self._take(">b", 1)

    def i16(self):
        return self._take(">h", 2)

    def i32(self):
        return self._take(">i", 4)

    def i64(self):
        return self._take(">q", 8)

    def raw(self, n):
        if n < 0 or self.p + n > len(self.b):
            raise ValueError("a request shorter than its fields")
        v = bytes(self.b[self.p:self.p + n])
        self.p += n
        return v

    def uvarint(self):
        shift = value = 0
        while True:
            b = self._take(">B", 1)
            value |= (b & 0x7F) << shift
            if not b & 0x80:
                return value
            shift += 7
            if shift > 63:
                raise ValueError("a varint that does not end")

    def string(self, compact=False):
        n = self.uvarint() - 1 if compact else self.i16()
        return None if n < 0 else self.raw(n).decode("utf-8", errors="replace")

    def count(self, compact=False):
        """An array's length, None for a null array."""
        n = self.uvarint() - 1 if compact else self.i32()
        return None if n < 0 else n

    def tags(self):
        for _ in range(self.uvarint()):
            self.uvarint()
            self.raw(self.uvarint())


class _Writer:
    def __init__(self):
        self.parts = []

    def i8(self, v):
        self.parts.append(struct.pack(">b", v))

    def i16(self, v):
        self.parts.append(struct.pack(">h", v))

    def i32(self, v):
        self.parts.append(struct.pack(">i", v))

    def i64(self, v):
        self.parts.append(struct.pack(">q", v))

    def raw(self, b):
        self.parts.append(bytes(b))

    def uvarint(self, v):
        out = bytearray()
        while True:
            b = v & 0x7F
            v >>= 7
            if v:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        self.parts.append(bytes(out))

    def varint(self, v):
        self.uvarint((v << 1) ^ (v >> 63))

    def string(self, s, compact=False):
        if s is None:
            self.uvarint(0) if compact else self.i16(-1)
            return
        b = s.encode("utf-8")
        self.uvarint(len(b) + 1) if compact else self.i16(len(b))
        self.raw(b)

    def count(self, n, compact=False):
        self.uvarint(n + 1) if compact else self.i32(n)

    def tags(self, flexible=True):
        if flexible:
            self.uvarint(0)

    def bytes(self):
        return b"".join(self.parts)


def encode_batch(records, leader_epoch=-1):
    """Records sharing a timestamp type as one version 2 record batch."""
    first = records[0]
    base_offset = first.offset
    base_ts = first.timestamp if first.timestamp is not None else -1
    max_ts = max((r.timestamp if r.timestamp is not None else -1) for r in records)
    body = _Writer()
    for r in records:
        rec = _Writer()
        rec.i8(0)
        rec.varint((r.timestamp if r.timestamp is not None else -1) - base_ts)
        rec.varint(r.offset - base_offset)
        if r.key is None:
            rec.varint(-1)
        else:
            rec.varint(len(r.key))
            rec.raw(r.key)
        if r.value is None:
            rec.varint(-1)
        else:
            rec.varint(len(r.value))
            rec.raw(r.value)
        rec.varint(len(r.headers))
        for name, value in r.headers:
            nb = name.encode("utf-8") if isinstance(name, str) else bytes(name)
            rec.varint(len(nb))
            rec.raw(nb)
            if value is None:
                rec.varint(-1)
            else:
                rec.varint(len(value))
                rec.raw(value)
        data = rec.bytes()
        body.varint(len(data))
        body.raw(data)
    attributes = 0x08 if first.ts_type == TS_LOG_APPEND else 0
    after_crc = struct.pack(">hiqqqhii", attributes, records[-1].offset - base_offset, base_ts,
                            max_ts, -1, -1, -1, len(records)) + body.bytes()
    head = struct.pack(">iBI", leader_epoch, 2, crc32c(after_crc))
    return struct.pack(">qi", base_offset, len(head) + len(after_crc)) + head + after_crc


def _batches(records):
    """Splits records into batches: one timestamp type per batch, and one
    timestamp per batch under log-append time, which a batch carries once."""
    group, size = [], 0
    for r in records:
        if group and (r.ts_type != group[0].ts_type
                      or (r.ts_type == TS_LOG_APPEND and r.timestamp != group[0].timestamp)
                      or len(group) >= MAX_BATCH_RECORDS or size + r.size() > MAX_BATCH_BYTES):
            yield group
            group, size = [], 0
        group.append(r)
        size += r.size()
    if group:
        yield group


# ---- the replica ------------------------------------------------------------------------

class Replica:
    """Serves `topics` under `cluster_id` on 127.0.0.1. start() returns the
    port; stats() what its clients asked for."""

    def __init__(self, cluster_id, topics, host="127.0.0.1"):
        self.cluster_id = cluster_id
        self.topics = {t.name: t for t in topics}
        self.by_id = {t.topic_id: t for t in topics}
        self.host = host
        self.port = None
        self._lock = threading.Condition()
        self._server = None
        self._thread = None
        self._stats = {"connections": 0, "requests": {}, "fetch": {}, "list_offsets": [],
                       "offset_fetches": 0, "offset_commits": [], "writes_refused": 0,
                       "unserved": [], "errors": []}

    # -- control --

    def start(self):
        replica = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                replica._serve(self.request)

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        self._server = Server((self.host, 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.1},
                                        daemon=True, name="kafka-replica")
        self._thread.start()
        return self.port

    def stop(self):
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None

    @property
    def bootstrap(self):
        return "%s:%d" % (self.host, self.port)

    def hold(self, topic, offsets):
        """Records of `topic` at or past offsets[partition] wait for release()."""
        with self._lock:
            for p, o in offsets.items():
                self.topics[topic].partitions[p].hold = o

    def release(self, topic=None):
        with self._lock:
            for t in self.topics.values():
                if topic is None or t.name == topic:
                    for p in t.partitions.values():
                        p.hold = p.end
            self._lock.notify_all()

    def stats(self):
        with self._lock:
            s = self._stats
            return {"connections": s["connections"], "requests": dict(s["requests"]),
                    "fetch": {k: dict(v) for k, v in s["fetch"].items()},
                    "list_offsets": list(s["list_offsets"]), "offset_fetches": s["offset_fetches"],
                    "offset_commits": list(s["offset_commits"]), "writes_refused": s["writes_refused"],
                    "unserved": list(s["unserved"]), "errors": list(s["errors"])}

    # -- one connection --

    def _serve(self, sock):
        with self._lock:
            self._stats["connections"] += 1
        sock.settimeout(120)
        try:
            while True:
                head = _recv_exact(sock, 4)
                if head is None:
                    return
                (size,) = struct.unpack(">i", head)
                if size < 8 or size > (64 << 20):
                    self._note("errors", "a request of %d bytes" % size)
                    return
                body = _recv_exact(sock, size)
                if body is None:
                    return
                reply = self._answer(body)
                if reply is None:
                    return
                sock.sendall(struct.pack(">i", len(reply)) + reply)
        except (OSError, ValueError, struct.error) as e:
            if not isinstance(e, (ConnectionError, socket.timeout)):
                self._note("errors", "%s: %s" % (type(e).__name__, e))
        finally:
            try:
                sock.close()
            except OSError:
                pass

    def _note(self, key, value):
        with self._lock:
            if len(self._stats[key]) < 200:
                self._stats[key].append(value)

    def _answer(self, body):
        r = _Reader(body)
        api, version, correlation = r.i16(), r.i16(), r.i32()
        r.string()  # the client's id
        flexible = api in _FLEXIBLE and version >= _FLEXIBLE[api]
        with self._lock:
            name = "%d v%d" % (api, version)
            self._stats["requests"][name] = self._stats["requests"].get(name, 0) + 1
        served = SERVED.get(api)
        if api == API_VERSIONS and (served[0] > version or version > served[1]):
            # The one request answered in a version the client did not ask
            # for: version 0's reply, with what is served, so it asks again.
            return struct.pack(">i", correlation) + self._api_versions(0, ERR_UNSUPPORTED_VERSION)
        if served is None or version < served[0] or version > served[1]:
            self._note("unserved", "api %d version %d" % (api, version))
            return None
        if flexible:
            r.tags()
        w = _Writer()
        w.i32(correlation)
        if flexible and api != API_VERSIONS:
            w.tags()
        if api == API_VERSIONS:
            w.raw(self._api_versions(version, ERR_NONE))
        elif api == API_METADATA:
            self._metadata(r, w, version)
        elif api == API_LIST_OFFSETS:
            self._list_offsets(r, w, version)
        elif api == API_FETCH:
            self._fetch(r, w, version)
        elif api == API_FIND_COORDINATOR:
            self._find_coordinator(r, w, version)
        elif api == API_OFFSET_FETCH:
            self._offset_fetch(r, w, version)
        elif api == API_OFFSET_COMMIT:
            self._offset_commit(r, w, version)
        else:  # Produce: the replica is read-only
            with self._lock:
                self._stats["writes_refused"] += 1
            return None
        return w.bytes()

    # -- the requests --

    def _api_versions(self, version, error):
        w = _Writer()
        flexible = version >= 3
        w.i16(error)
        w.count(len(SERVED), flexible)
        for api, (lo, hi) in sorted(SERVED.items()):
            w.i16(api)
            w.i16(lo)
            w.i16(hi)
            w.tags(flexible)
        if version >= 1:
            w.i32(0)
        w.tags(flexible)
        return w.bytes()

    def _metadata(self, r, w, v):
        flexible = v >= 9
        n = r.count(flexible)
        wanted = None
        if n is not None:
            wanted = []
            for _ in range(n):
                topic_id = r.raw(16) if v >= 10 else None
                name = r.string(flexible)
                if flexible:
                    r.tags()
                wanted.append((name, topic_id))
        if v >= 4:
            r.i8()
        if 8 <= v <= 10:
            r.i8()
        operations = bool(r.i8()) if v >= 8 else False
        if v >= 3:
            w.i32(0)
        w.count(1, flexible)
        w.i32(NODE_ID)
        w.string(self.host, flexible)
        w.i32(self.port)
        w.string(None, flexible)
        w.tags(flexible)
        if v >= 2:
            w.string(self.cluster_id, flexible)
        w.i32(NODE_ID)
        if wanted is None:
            listed = [(t.name, t.topic_id, t) for t in self.topics.values()]
        else:
            listed = []
            for name, topic_id in wanted:
                t = self.topics.get(name) if name is not None else self.by_id.get(topic_id)
                listed.append((name if name is not None else (t.name if t else None),
                               topic_id if t is None and topic_id else (t.topic_id if t else b"\x00" * 16),
                               t))
        w.count(len(listed), flexible)
        for name, topic_id, t in listed:
            if t is None:
                w.i16(ERR_UNKNOWN_TOPIC_ID if name is None else ERR_UNKNOWN_TOPIC_OR_PARTITION)
            else:
                w.i16(ERR_NONE)
            w.string(name if name is not None or v >= 12 else "", flexible)
            if v >= 10:
                w.raw(topic_id)
            w.i8(0)
            parts = sorted(t.partitions) if t is not None else []
            w.count(len(parts), flexible)
            for p in parts:
                w.i16(ERR_NONE)
                w.i32(p)
                w.i32(NODE_ID)
                if v >= 7:
                    w.i32(-1)
                for _ in ("replicas", "isr"):
                    w.count(1, flexible)
                    w.i32(NODE_ID)
                if v >= 5:
                    w.count(0, flexible)
                w.tags(flexible)
            if v >= 8:
                # READ and DESCRIBE when asked, and "not asked" otherwise.
                w.i32((1 << 3) | (1 << 8) if operations else -2147483648)
            w.tags(flexible)
        if 8 <= v <= 10:
            w.i32(-2147483648)
        w.tags(flexible)

    def _partition(self, topic, index):
        t = self.topics.get(topic)
        return t.partitions.get(index) if t is not None else None

    def _list_offsets(self, r, w, v):
        r.i32()
        if v >= 2:
            r.i8()
        asked = []
        for _ in range(r.count() or 0):
            topic = r.string()
            parts = []
            for _ in range(r.count() or 0):
                index = r.i32()
                if v >= 4:
                    r.i32()
                parts.append((index, r.i64()))
            asked.append((topic, parts))
        if v >= 2:
            w.i32(0)
        w.count(len(asked))
        for topic, parts in asked:
            w.string(topic)
            w.count(len(parts))
            for index, ts in parts:
                p = self._partition(topic, index)
                w.i32(index)
                if p is None:
                    w.i16(ERR_UNKNOWN_TOPIC_OR_PARTITION)
                    w.i64(-1)
                    w.i64(-1)
                else:
                    if ts == -2:
                        offset, at = p.start, -1
                    elif ts == -1:
                        offset, at = p.end, -1
                    else:
                        hit = next((x for x in p.records
                                    if x.timestamp is not None and x.timestamp >= ts), None)
                        offset, at = (hit.offset, hit.timestamp) if hit else (-1, -1)
                    self._note("list_offsets", {"topic": topic, "partition": index, "timestamp": ts,
                                                "offset": offset})
                    w.i16(ERR_NONE)
                    w.i64(at)
                    w.i64(offset)
                if v >= 4:
                    w.i32(-1)

    def _fetch(self, r, w, v):
        r.i32()
        max_wait_ms = r.i32()
        r.i32()
        max_bytes = r.i32()
        r.i8()
        if v >= 7:
            r.i32()
            r.i32()
        asked = []
        for _ in range(r.count() or 0):
            topic = r.string()
            parts = []
            for _ in range(r.count() or 0):
                index = r.i32()
                if v >= 9:
                    r.i32()
                offset = r.i64()
                if v >= 5:
                    r.i64()
                parts.append((index, offset, r.i32()))
            asked.append((topic, parts))
        with self._lock:
            for topic, parts in asked:
                for index, offset, _ in parts:
                    f = self._stats["fetch"].setdefault("%s/%d" % (topic, index),
                                                        {"first": offset, "least": offset,
                                                         "greatest": offset, "requests": 0,
                                                         "delivered_to": None})
                    f["least"] = min(f["least"], offset)
                    f["greatest"] = max(f["greatest"], offset)
                    f["requests"] += 1
            give_up = time.monotonic() + min(max(max_wait_ms, 0) / 1000.0, MAX_HOLD_S)
            while not self._anything(asked):
                left = give_up - time.monotonic()
                if left <= 0:
                    break
                self._lock.wait(left)
            answers = []
            budget = max(max_bytes, 1)
            for topic, parts in asked:
                out = []
                for index, offset, part_max in parts:
                    p = self._partition(topic, index)
                    if p is None:
                        out.append((index, ERR_UNKNOWN_TOPIC_OR_PARTITION, None, b""))
                    elif offset < p.start or offset > p.end:
                        out.append((index, ERR_OFFSET_OUT_OF_RANGE, p, b""))
                    else:
                        data, upto = self._records(p, offset, min(max(part_max, 1), budget))
                        budget = max(budget - len(data), 1)
                        if data:
                            f = self._stats["fetch"]["%s/%d" % (topic, index)]
                            f["delivered_to"] = max(f["delivered_to"] or 0, upto)
                        out.append((index, ERR_NONE, p, data))
                answers.append((topic, out))
        w.i32(0)
        if v >= 7:
            w.i16(ERR_NONE)
            w.i32(0)
        w.count(len(answers))
        for topic, out in answers:
            w.string(topic)
            w.count(len(out))
            for index, error, p, data in out:
                w.i32(index)
                w.i16(error)
                w.i64(p.end if p is not None else -1)
                w.i64(p.end if p is not None else -1)
                if v >= 5:
                    w.i64(p.start if p is not None else -1)
                w.i32(0)  # no aborted transactions
                if v >= 11:
                    w.i32(-1)
                w.i32(len(data))
                w.raw(data)

    def _anything(self, asked):
        for topic, parts in asked:
            for index, offset, _ in parts:
                p = self._partition(topic, index)
                if p is None or offset < p.start or offset > p.end:
                    return True  # an error is an answer
                i = _first_at_or_after(p.offsets, offset)
                if i < len(p.offsets) and p.offsets[i] < p.hold:
                    return True
        return False

    def _records(self, p, offset, limit):
        i = _first_at_or_after(p.offsets, offset)
        chosen, size = [], 0
        while i < len(p.records) and p.offsets[i] < p.hold:
            r = p.records[i]
            if chosen and size + r.size() > limit:
                break
            chosen.append(r)
            size += r.size()
            i += 1
        if not chosen:
            return b"", offset
        return b"".join(encode_batch(g) for g in _batches(chosen)), chosen[-1].offset + 1

    def _find_coordinator(self, r, w, v):
        r.string()
        if v >= 1:
            r.i8()
            w.i32(0)
        w.i16(ERR_NONE)
        if v >= 1:
            w.string(None)
        w.i32(NODE_ID)
        w.string(self.host)
        w.i32(self.port)

    def _offset_fetch(self, r, w, v):
        r.string()
        asked = []
        n = r.count()
        for _ in range(n or 0):
            topic = r.string()
            asked.append((topic, [r.i32() for _ in range(r.count() or 0)]))
        with self._lock:
            self._stats["offset_fetches"] += 1
        if v >= 3:
            w.i32(0)
        w.count(len(asked))
        for topic, parts in asked:
            w.string(topic)
            w.count(len(parts))
            for index in parts:
                w.i32(index)
                w.i64(-1)  # nothing is committed here, and nothing ever is
                if v >= 5:
                    w.i32(-1)
                w.string("")
                w.i16(ERR_NONE)
        if v >= 2:
            w.i16(ERR_NONE)

    def _offset_commit(self, r, w, v):
        group = r.string()
        r.i32()
        r.string()
        if v >= 7:
            r.string()
        if v <= 4:
            r.i64()
        asked = []
        for _ in range(r.count() or 0):
            topic = r.string()
            parts = []
            for _ in range(r.count() or 0):
                index = r.i32()
                offset = r.i64()
                if v >= 6:
                    r.i32()
                r.string()
                parts.append(index)
                self._note("offset_commits", {"group": group, "topic": topic, "partition": index,
                                              "offset": offset})
            asked.append((topic, parts))
        if v >= 3:
            w.i32(0)
        w.count(len(asked))
        for topic, parts in asked:
            w.string(topic)
            w.count(len(parts))
            for index in parts:
                w.i32(index)
                w.i16(ERR_NONE)


def _first_at_or_after(offsets, offset):
    import bisect
    return bisect.bisect_left(offsets, offset)


def _recv_exact(sock, n):
    chunks, got = [], 0
    while got < n:
        b = sock.recv(min(n - got, 1 << 20))
        if not b:
            return None
        chunks.append(b)
        got += len(b)
    return b"".join(chunks)


def new_topic_id():
    """A random topic id, for a log the gate itself designs."""
    import base64
    return base64.urlsafe_b64encode(uuid.uuid4().bytes).decode("ascii").rstrip("=")
