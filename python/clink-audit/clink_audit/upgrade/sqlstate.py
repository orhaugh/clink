"""A SQL job's checkpoint as its logical state, through documented decoders.

The input is the tools build's listing of a checkpoint dataset (`clink
state-cat --dataset --json --max-rows=0`) with the dataset's own index
(dataset.json), which names each participant's graph operator and subtask.
The supported shape keeps state under three operators, and these are the
rows each writes (all integers little-endian):

    the Kafka source, operator state
      __kafka_identity__            JSON {"cluster_id", "topic", "topic_id",
                                    "version": 1}, one per source subtask
      __kafka_off__:<partition>     i64, the next offset to read
    the watermark assigner, operator state (held by the subtask of the chain
    that hosts it)
      __clink_wm_progress:<subtask>:<partition>
                                    i64, the greatest event time read
      __clink_wm_declared:<subtask> the partitions the source had declared, as
                                    text; written, never read back
    the tumbling window
      winrow.wm (operator state)    i64 watermark, u8 whether one was seen
      win (keyed, by group key)     u32 n, then n windows: i64 end, i64 start,
                                    u32 length + the group's values as JSON,
                                    u32 m, then m aggregate states
      __clink_timers (operator state), where the operator registers timers:
                                    u32 n, n x (i64 time, u32 length, key),
                                    for processing time then event time

An aggregate state is: f64 sum, f64 sum of squares, u64 count, two
length-prefixed JSON texts (least, greatest), u8 initialised, a counted list
of (text, u32), another, the exact sum as length-prefixed text behind a 0x01
byte, u8 started, u8 saw a decimal, u8 complete, a counted list of f64, a
counted list of texts, a length-prefixed JSON text, u8. Of these COUNT(*)
reads the count, and SUM reads the count (zero rows sum to NULL) and the
exact sum with its three flags; the rest is working storage of other
aggregates and is compared as representation, never as meaning.

What a SUM's state means is one of five things, and two states mean the same
only where they say the same one, with the same total digit for digit:

    null             no value was added
    dec:<total>      an exact total, which the sum reads as
    null:<total>     an exact total of whole numbers outside BIGINT: the sum
                     reads NULL, and the total is kept and can come back
    overflowed       a DECIMAL total that passed 38 digits: NULL from then on
    double:<bits>    a sum of doubles, by its bits

A row under an operator's id held by a subtask it does not name (an assigner
row whose key names another subtask) is a copy nothing reads; it is counted
and left out of the logical state. Anything else that is not one of the rows
above is listed as undecoded and never dropped: a state with undecoded rows
does not compare equal to anything. It does not compare as different either,
where the only thing found is that a value is absent on the side whose rows
could not be read: `diff` reports that as a comparison that could not be made
(`differs` false), which a verdict gives as unsupported, and keeps a
difference between two values that were both read as a difference.
"""

import collections
import decimal
import hashlib
import json
import re
import struct

from .compare import _timers

MAX_SAMPLES = 10
_PROGRESS = re.compile(rb"^__clink_wm_progress:(\d{1,9}):(\d{1,9})$")
_DECLARED = re.compile(rb"^__clink_wm_declared:(\d{1,9})$")
_OFFSET = re.compile(rb"^__kafka_off__:(\d{1,9})$")
I64_MIN, I64_MAX = -(1 << 63), (1 << 63) - 1


class StateUnsupported(Exception):
    """A dataset whose layout these decoders do not read."""


class _Reader:
    def __init__(self, data):
        self.data, self.pos = data, 0

    def take(self, n):
        if n < 0 or self.pos + n > len(self.data):
            raise ValueError("truncated")
        out = self.data[self.pos:self.pos + n]
        self.pos += n
        return out

    def u8(self):
        return self.take(1)[0]

    def u32(self):
        return struct.unpack("<I", self.take(4))[0]

    def i64(self):
        return struct.unpack("<q", self.take(8))[0]

    def u64(self):
        return struct.unpack("<Q", self.take(8))[0]

    def f64_bits(self):
        return self.take(8)[::-1].hex()

    def text(self):
        return self.take(self.u32())

    def done(self):
        if self.pos != len(self.data):
            raise ValueError("%d byte(s) after the value" % (len(self.data) - self.pos))


def plain(value):
    """An exact decimal as plain text, one spelling per value: no exponent,
    no zeros after the last digit of a fraction, no sign on zero. By integer
    arithmetic: a decimal context keeps 28 digits by default and would round
    the rest, so two totals that differ past them would be spelt alike."""
    d = decimal.Decimal(value)
    if not d.is_finite():
        raise ValueError("not a finite decimal")
    sign, digits, exponent = d.as_tuple()
    n = int("".join(map(str, digits)) or "0")
    if n == 0:
        return "0"
    if exponent >= 0:
        text = str(n) + "0" * exponent
    else:
        text = str(n).rjust(1 - exponent, "0")
        fraction = text[exponent:].rstrip("0")
        text = text[:exponent] + ("." + fraction if fraction else "")
    return ("-" if sign else "") + text


def _aggregate(r):
    """One aggregate state, every field read."""
    a = {"sum_bits": r.f64_bits(), "sum_sq_bits": r.f64_bits(), "count": r.u64()}
    a["least"], a["greatest"] = r.text(), r.text()
    a["initialised"] = r.u8()
    for name in ("value_counts", "minmax_counts"):
        a[name] = [(r.text(), r.u32()) for _ in range(r.u32())]
    a["exact"] = r.text()
    a["started"], a["saw_decimal"], a["complete"] = r.u8(), r.u8(), r.u8()
    a["percentiles"] = [r.f64_bits() for _ in range(r.u32())]
    a["array"] = [r.text() for _ in range(r.u32())]
    a["udaf"], a["udaf_initialised"] = r.text(), r.u8()
    for flag in ("initialised", "started", "saw_decimal", "complete", "udaf_initialised"):
        if a[flag] not in (0, 1):
            raise ValueError("a flag that is neither 0 nor 1")
    return a


def _logical(spec, a):
    """What an aggregate state means for the aggregate the plan declares."""
    if spec["function"] == "count":
        return {"count": a["count"]}
    if a["count"] == 0:
        return {"sum": "null", "rows": 0}
    if a["started"] and a["complete"]:
        text = a["exact"]
        if not text.startswith(b"\x01"):
            raise ValueError("an exact sum that is not marked as a decimal")
        total = plain(text[1:].decode("ascii"))
        if not a["saw_decimal"]:
            # An all-integer sum is a BIGINT: it reads NULL outside that range
            # and keeps its total, which later values can bring back.
            if "." in total:
                raise ValueError("an integer sum with a fraction")
            if not I64_MIN <= int(total) <= I64_MAX:
                return {"sum": "null:" + total, "rows": a["count"]}
        return {"sum": "dec:" + total, "rows": a["count"]}
    if a["started"] and a["saw_decimal"]:
        return {"sum": "overflowed", "rows": a["count"]}
    return {"sum": "double:" + a["sum_bits"], "rows": a["count"]}


def _windows(value, aggregates):
    r = _Reader(value)
    out = []
    for _ in range(r.u32()):
        end, start = r.i64(), r.i64()
        key = json.loads(r.text().decode("utf-8"))
        if not isinstance(key, dict):
            raise ValueError("group values that are not an object")
        n = r.u32()
        if n != len(aggregates):
            raise ValueError("%d aggregate state(s) where the plan declares %d" % (
                n, len(aggregates)))
        at = r.pos
        states = [_aggregate(r) for _ in range(n)]
        out.append({"key": key, "start": start, "end": end,
                    "aggregates": [_logical(s, a) for s, a in zip(aggregates, states)],
                    "raw_sha256": hashlib.sha256(value[at:r.pos]).hexdigest()})
    r.done()
    return out


def window_id(key, start, end):
    return "%s|%d|%d" % (json.dumps(key, sort_keys=True, separators=(",", ":")), start, end)


def participants(dataset):
    """{participant index: (graph operator, subtask, backend)} from a
    dataset's index."""
    layout = dataset.get("layout") or {}
    if not layout.get("operator_subtasks"):
        raise StateUnsupported(
            "the checkpoint's marker does not record each participant's operator and subtask "
            "(%s), so operator state cannot be given to the subtask that owns it; markers record "
            "it from v0.16.0" % (layout.get("statement") or "no layout is recorded"))
    out = {}
    for p in dataset.get("participants") or []:
        op = p.get("operator") or {}
        if not isinstance(op.get("graph_id"), str) or not isinstance(op.get("subtask"), int):
            raise StateUnsupported("participant %s names no operator and subtask" % p.get("index"))
        out[p["index"]] = (op["graph_id"], op["subtask"], p.get("backend"))
    return out


def decode(catalog, dataset, plan):
    """The logical state of one checkpoint dataset of a job bound as `plan`
    (sqlplan.Shape.document() of the build that wrote it)."""
    parts = participants(dataset)
    holders = plan["state_holders"]
    nodes = {o["op_id"]: o["node"] for o in plan["operators"]}
    sink_ids = {o["op_id"] for o in plan["operators"] if o["type"].endswith("_sink")}
    aggregates = (plan.get("window") or {}).get("aggregates") or []
    st = {"complete": bool(catalog.get("complete")) and bool(dataset.get("complete")),
          "checkpoint": catalog.get("checkpoint"), "digest": catalog.get("digest"),
          "backends": sorted({str(b) for _, _, b in parts.values()}),
          "participants": [{"index": i, "node": n, "subtask": s} for i, (n, s, _) in
                           sorted(parts.items())],
          "identity": None, "positions": {}, "progress": {}, "watermarks": {},
          "watermark": None, "watermark_agreed": True, "windows": {}, "timers": [],
          "holders": {}, "sink_rows": 0, "undecoded": [], "unread": [], "copies": 0,
          "declared": {}, "entries": 0}
    identities = []
    roles = {op: role for role, op in holders.items()}

    def undecoded(op, slot, scope, key, why):
        role = "timers" if key == b"__clink_timers" else roles.get(op, "other")
        if role not in st["unread"]:
            st["unread"].append(role)
        st["undecoded"].append("operator %s%s, %s state, slot %s, key %s: %s" % (
            op, " (%s)" % nodes[op] if op in nodes else "", scope, slot,
            key.decode("ascii") if key.isascii() and key.decode("ascii").isprintable()
            else key.hex()[:48], why))

    for slot in catalog.get("slots") or []:
        op, name, scope = str(slot.get("op_id")), slot.get("slot"), slot.get("scope")
        if slot.get("truncated"):
            raise StateUnsupported("the listing of operator %s's slot %s is truncated" % (op, name))
        for e in slot.get("entries") or []:
            st["entries"] += 1
            k = bytes.fromhex(e.get("user_key_hex", ""))
            v = bytes.fromhex(e.get("value_hex", ""))
            who = parts.get(e.get("participant"))
            if who is None:
                undecoded(op, name, scope, k, "held by participant %s, which the dataset does not "
                          "list" % e.get("participant"))
                continue
            subtask = who[1]
            if op in sink_ids:
                st["sink_rows"] += 1
            try:
                if op == holders.get("source") and scope == "operator" and name == "<raw>":
                    m = _OFFSET.match(k)
                    if k == b"__kafka_identity__":
                        doc = json.loads(v.decode("utf-8"))
                        if not isinstance(doc, dict) or doc.get("version") != 1:
                            raise ValueError("not a version 1 identity")
                        identities.append({x: doc.get(x) for x in ("cluster_id", "topic", "topic_id")})
                    elif m and len(v) == 8:
                        p = str(int(m.group(1)))
                        offset = struct.unpack("<q", v)[0]
                        if p in st["positions"] and st["positions"][p] != offset:
                            raise ValueError("partition %s is at %d here and at %d in another "
                                             "subtask's state" % (p, offset, st["positions"][p]))
                        st["positions"][p] = offset
                    else:
                        raise ValueError("a row the Kafka source does not write")
                    st["holders"].setdefault("source", set()).add(op)
                elif op == holders.get("watermarks") and scope == "operator" and name == "<raw>":
                    m, d = _PROGRESS.match(k), _DECLARED.match(k)
                    if m and len(v) == 8:
                        if int(m.group(1)) != subtask:
                            st["copies"] += 1
                            continue
                        p = str(int(m.group(2)))
                        if p in st["progress"]:
                            raise ValueError("partition %s's progress is recorded twice" % p)
                        st["progress"][p] = struct.unpack("<q", v)[0]
                    elif d:
                        if int(d.group(1)) != subtask:
                            st["copies"] += 1
                            continue
                        st["declared"][str(subtask)] = v.decode("ascii")
                    else:
                        raise ValueError("a row the watermark assigner does not write")
                    st["holders"].setdefault("watermarks", set()).add(op)
                elif op == holders.get("windows") and scope == "operator" and name == "<raw>" \
                        and k == b"winrow.wm":
                    if len(v) != 9 or v[8] not in (0, 1):
                        raise ValueError("not a watermark and its flag")
                    st["watermarks"][str(subtask)] = struct.unpack("<q", v[:8])[0] if v[8] else None
                    st["holders"].setdefault("windows", set()).add(op)
                elif op == holders.get("windows") and scope == "keyed" and name == "win":
                    for w in _windows(v, aggregates):
                        wid = window_id(w["key"], w["start"], w["end"])
                        if wid in st["windows"]:
                            raise ValueError("window %s is held twice" % wid)
                        st["windows"][wid] = dict(w, subtask=subtask, key_group=e.get("key_group"))
                    st["holders"].setdefault("windows", set()).add(op)
                elif scope == "operator" and k == b"__clink_timers" and op in holders.values():
                    t = _timers(v)
                    for kind in ("processing", "event"):
                        for ts, key in t[kind]:
                            st["timers"].append("%s|%s|%d|%s" % (nodes.get(op, op), kind, ts, key.hex()))
                else:
                    raise ValueError(
                        "the sink holds state here, and upgrade validation relocates only a sink "
                        "that holds none" if op in sink_ids else
                        "not a row the supported shape writes%s" % (
                            "" if op in nodes else "; no operator of the plan has this id"))
            except (ValueError, struct.error, UnicodeDecodeError, decimal.InvalidOperation) as ex:
                undecoded(op, name, scope, k, ex)
    distinct = {json.dumps(i, sort_keys=True) for i in identities}
    if len(distinct) == 1:
        st["identity"] = identities[0]
    elif distinct:
        st["undecoded"].append("the source's subtasks record %d different identities: %s" % (
            len(distinct), "; ".join(sorted(distinct))))
        st["unread"].append("source")
    st["unread"] = sorted(set(st["unread"]))
    values = set(st["watermarks"].values())
    st["watermark_agreed"] = len(values) <= 1
    st["watermark"] = values.pop() if len(values) == 1 else None
    st["timers"].sort()
    st["holders"] = {k: sorted(v) for k, v in sorted(st["holders"].items())}
    return st


# ---- comparison -----------------------------------------------------------------------

def _meaning(a):
    """An aggregate's value: a count, or a sum. How many values a sum added
    is read only as none or some, which the value already says."""
    return {"count": a["count"]} if "count" in a else {"sum": a["sum"]}


def _logical_window(w):
    return {"key": w["key"], "start": w["start"], "end": w["end"],
            "aggregates": [_meaning(a) for a in w["aggregates"]]}


def diff(expected, got, a="expected", b="got", max_samples=MAX_SAMPLES):
    """Section by section, the meaning of two states. `equal` is true when
    every section is and neither side holds a row that could not be read.
    `differs` is true when a difference was found between values that were
    read: two values that are not the same, or a value one side lacks although
    every row of the operator that would hold it was read. Not equal and not
    `differs` is a comparison that could not be made. `representation` lists
    what differs in bytes and not in meaning, and never decides either."""
    out = {"equal": True, "differs": False, "sections": {}, "representation": []}

    def hides(side, role):
        return role in (side.get("unread") or ())

    def section(name, x, y, samples=None, decided=None):
        same = x == y
        out["sections"][name] = dict({"equal": same}, **(samples or {a: x, b: y}))
        out["equal"] = out["equal"] and same
        if not same and (decided is None or decided):
            out["differs"] = True

    def absent(x, y, role):
        """A value one side lacks, where that side's rows of the role were
        not all read: nothing was compared."""
        return (y is None and hides(got, role)) or (x is None and hides(expected, role))

    section("source identity", expected.get("identity"), got.get("identity"),
            decided=not absent(expected.get("identity"), got.get("identity"), "source"))
    for name, role in (("positions", "source"), ("progress", "watermarks")):
        x, y = expected.get(name) or {}, got.get(name) or {}
        changed = sorted((p for p in set(x) | set(y) if x.get(p) != y.get(p)), key=int)
        section("source positions" if name == "positions" else "watermark progress", x, y,
                {"partitions": len(set(x) | set(y)), "different": len(changed),
                 "samples": [{"partition": p, a: x.get(p), b: y.get(p)}
                             for p in changed[:max_samples]]},
                decided=any(not absent(x.get(p), y.get(p), role) for p in changed))
    # Subtask by subtask: one that wrote no watermark row holds none to agree with.
    wx, wy = expected.get("watermarks") or {}, got.get("watermarks") or {}
    section("window watermark", wx, wy,
            {a: expected.get("watermark"), b: got.get("watermark"),
             "per_subtask": {a: expected.get("watermarks"), b: got.get("watermarks")}},
            decided=not ((hides(got, "windows") and len(wy) < len(wx)) or
                         (hides(expected, "windows") and len(wx) < len(wy))))
    x, y = expected.get("windows") or {}, got.get("windows") or {}
    changed = sorted(w for w in set(x) | set(y) if w not in x or w not in y or
                     _logical_window(x[w]) != _logical_window(y[w]))
    section("open windows", not changed, True,
            {a: len(x), b: len(y), "different": len(changed),
             "missing": len([w for w in changed if w not in y]),
             "unexpected": len([w for w in changed if w not in x]),
             "samples": [{"window": w,
                          a: _logical_window(x[w])["aggregates"] if w in x else None,
                          b: _logical_window(y[w])["aggregates"] if w in y else None}
                         for w in changed[:max_samples]]},
            decided=any(not absent(x.get(w), y.get(w), "windows") for w in changed))
    # A multiset: a timer held twice is not the timer held once.
    tx = collections.Counter(expected.get("timers") or [])
    ty = collections.Counter(got.get("timers") or [])
    missing, unexpected = sorted((tx - ty).elements()), sorted((ty - tx).elements())
    section("timers", tx, ty, {a: sum(tx.values()), b: sum(ty.values()),
                               "missing": missing[:max_samples],
                               "unexpected": unexpected[:max_samples],
                               "missing_count": len(missing), "unexpected_count": len(unexpected)},
            decided=bool((missing and not hides(got, "timers")) or
                         (unexpected and not hides(expected, "timers"))))
    for side, name in ((expected, a), (got, b)):
        if side.get("undecoded"):
            out["equal"] = False
            out.setdefault("undecoded", {})[name] = {"count": len(side["undecoded"]),
                                                     "first": side["undecoded"][:max_samples]}
    same_bytes = [w for w in set(x) & set(y) if w not in changed and
                  x[w].get("raw_sha256") != y[w].get("raw_sha256")]
    if same_bytes:
        out["representation"].append("%d window(s) hold the same aggregates in different bytes "
                                     "(working storage COUNT(*) and SUM do not read)" % len(same_bytes))
    summed = [w for w in set(x) & set(y) if w not in changed and
              [a.get("rows") for a in x[w]["aggregates"]] != [a.get("rows") for a in y[w]["aggregates"]]]
    if summed:
        out["representation"].append("%d window(s) reach the same sums over a different number "
                                     "of values" % len(summed))
    if (expected.get("declared") or {}) != (got.get("declared") or {}):
        out["representation"].append("the declared-partition rows differ (%s %s, %s %s): written at "
                                     "each barrier and never read back" % (
                                         a, json.dumps(expected.get("declared") or {}, sort_keys=True),
                                         b, json.dumps(got.get("declared") or {}, sort_keys=True)))
    if (expected.get("copies") or 0) != (got.get("copies") or 0):
        out["representation"].append("rows held by a subtask they do not name: %s %d, %s %d (copies "
                                     "nothing reads)" % (a, expected.get("copies") or 0, b,
                                                         got.get("copies") or 0))
    return out


def describe(d):
    parts = []
    for name, v in d["sections"].items():
        if v["equal"]:
            continue
        if name == "open windows":
            parts.append("open windows: %d differ (%d missing, %d unexpected)" % (
                v["different"], v["missing"], v["unexpected"]))
        elif name == "timers":
            parts.append("timers: %d missing, %d unexpected" % (v["missing_count"],
                                                                 v["unexpected_count"]))
        elif name == "window watermark":
            per = v.get("per_subtask") or {}
            parts.append("window watermark: " + ", ".join(
                "%s %s (by subtask %s)" % (k, json.dumps(v[k]), json.dumps(per.get(k), sort_keys=True))
                for k in v if k not in ("equal", "per_subtask")))
        elif "different" in v:
            s = v["samples"][0] if v["samples"] else {}
            parts.append("%s: %d of %d partition(s) differ, first partition %s (%s)" % (
                name, v["different"], v["partitions"], s.get("partition"),
                ", ".join("%s %s" % (k, s[k]) for k in s if k != "partition")))
        else:
            keys = [k for k in v if k not in ("equal", "per_subtask")]
            parts.append("%s: %s" % (name, ", ".join("%s %s" % (k, json.dumps(v[k], sort_keys=True))
                                                      for k in keys)))
    for name, u in sorted((d.get("undecoded") or {}).items()):
        parts.append("%s holds %d row(s) outside the documented encodings, first: %s" % (
            name, u["count"], u["first"][0]))
    return "; ".join(parts) or "equal"


def summary(st):
    return "%d partition position(s), %d open window(s), watermark %s, %d timer(s)" % (
        len(st["positions"]), len(st["windows"]),
        st["watermark"] if st["watermark_agreed"] else "not agreed between subtasks",
        len(st["timers"]))
