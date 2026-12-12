"""What each job's topic holds, laid out by design.

A workload is a pure function of its seed: the records of every partition, in
offset order, and beside them what the layout was designed to mean, stated
here and computed from nothing the engine or the reference library produces:

    cuts    named savepoint positions, each with the watermark the job stands
            at there and the windows open there, as window indexes
    ends    named ends of a continuation, each with the windows that close
            between a cut and it
    facts   one line a record: its window, its key, what it adds, and whether
            the job counts it, filters it out, or drops it as late

The seed moves the filler (which key, which amount, how many records between
two anchors). It does not move an anchor: the records that set a partition's
greatest event time at a cut, the records exactly on a window's first and last
millisecond, the records out of order inside the watermark's lag, the late
ones, and the numeric edge cases are the same under every seed, so every seed
exercises the same boundaries with different data.

Offsets do not record the order partitions were read in, so a layout that is
to have one right answer keeps to two rules. A record that is to be dropped
as late belongs to a window that had closed at every cut it is read after. A
record that is to be counted is never further behind its own partition's
greatest event time than the lag plus the allowed lateness leave its window
open for. `ambiguous=True` breaks the second rule on purpose, once.

A check shows what a build did with restored state only where the
continuation uses that state, so a layout that is to be checked whole keeps to
a third rule: after each cut a windowed layout is checked from, every group
that holds a window there is added to, or has a window close, before each end
it is read to. The records that see to it are anchors too, one a group, and
the ends `touch` and `silent` stop short of them on purpose.

    python3 workloads.py --job city_fares --seed 1 --out DIR    writes the retained log
    python3 workloads.py --job city_fares --seed 1 --describe   prints the design
"""

import argparse
import base64
import decimal
import hashlib
import json
import os
import random
import sys
from decimal import Decimal

I64_MAX = (1 << 63) - 1
I64_MIN = -(1 << 63)
TOP_38_4 = Decimal("9999999999999999999999999999999999.9999")   # DECIMAL(38, 4)'s greatest
JOBS = ("city_fares", "shelf_totals", "parcel_labels")


def _id(text):
    """A 22-character id in Kafka's base64 spelling, from the text."""
    return base64.urlsafe_b64encode(hashlib.sha256(text.encode()).digest()[:16]).decode().rstrip("=")


class Workload:
    def __init__(self, job, seed, topic, partitions, parallelism, base_ms):
        self.job, self.seed, self.topic, self.parallelism = job, seed, topic, parallelism
        self.base_ms = base_ms
        self.records = {p: [] for p in range(partitions)}   # [(key, value, timestamp_ms)]
        self.facts = []
        self.cuts, self.ends = {}, {}
        self.cluster_id = _id("cluster/%s/%d" % (job, seed))
        self.topic_id = _id("topic/%s/%d" % (job, seed))
        self.window = None      # (size_ms, key columns, start column, end column, aggregates)
        self.lag_ms = None      # how far the watermark trails, for a windowed job
        # (key, window index) -> (the count it holds when whole, {sum: value}):
        # sums stated as literals where the edge is the point.
        self.special = {}

    def put(self, p, record_key, value, **fact):
        o = len(self.records[p])
        self.records[p].append((None if record_key is None else str(record_key).encode(),
                                to_json(value),
                                self.base_ms + 1_000_000 + 10 * len(self.facts)))
        self.facts.append(dict(fact, p=p, o=o))

    def mark(self):
        return {p: len(r) for p, r in sorted(self.records.items())}

    def cut(self, name, about, watermark=None, open_windows=(), **positions):
        at = self.mark()
        at.update({int(k[1:]): v for k, v in positions.items()})
        self.cuts[name] = {"positions": at, "watermark": watermark, "open": list(open_windows),
                           "about": about}

    def end(self, name, about, positions=None, closes=None, final_open=None):
        self.ends[name] = {"positions": positions or self.mark(), "closes": closes or {},
                           "final_open": final_open or {}, "about": about}

    # ---- what the layout was designed to mean ---------------------------------------

    def _tally(self, windows, upto):
        size = self.window[0]
        out = {}
        for f in self.facts:
            if f["fate"] != "counted" or f["o"] >= upto[f["p"]] or f["window"] not in windows:
                continue
            w = out.setdefault((f["key"], f["window"]), {"count": 0, "values": {}})
            w["count"] += 1
            for name, v in f["values"].items():
                if v is not None:
                    w["values"].setdefault(name, []).append(v)
        rows = []
        _, keys, start, end, aggregates = self.window
        for (key, k), w in sorted(out.items(), key=lambda kv: (kv[0][1], str(kv[0][0]))):
            row = dict(zip(keys, key))
            row[start], row[end] = self.base_ms + k * size, self.base_ms + (k + 1) * size
            for name, fn in aggregates:
                if fn == "count":
                    row[name] = w["count"]
                elif self.special.get((key, k), (None,))[0] == w["count"]:
                    row[name] = self.special[(key, k)][1][name]
                else:
                    vs = w["values"].get(name)
                    row[name] = exact_sum(vs) if vs else None
            rows.append(row)
        return rows

    def designed_open(self, cut):
        """The windows open at `cut` and what each holds, as rows."""
        c = self.cuts[cut]
        return self._tally(set(c["open"]), c["positions"])

    def designed_rows(self, cut, end):
        """The rows written between `cut` and `end`: one for each window that
        closes on the way, holding every counted record read before `end`."""
        e = self.ends[end]
        if cut not in e["closes"]:
            raise KeyError("the layout says nothing of a continuation from %s to %s" % (cut, end))
        return self._tally(set(e["closes"][cut]), e["positions"])

    def designed_final(self, cut, end):
        e = self.ends[end]
        return self._tally(set(e["final_open"][cut]), e["positions"])

    def designed_unexercised(self, cut, end):
        """The windows open at `cut` that a continuation to `end` does
        nothing with that would show a job to hold them, as rows: those that
        do not close on the way, and whose group is neither added to nor has
        another window close."""
        c, e = self.cuts[cut], self.ends[end]
        lo, hi = c["positions"], e["positions"]
        added_to = {f["key"] for f in self.facts
                    if f["fate"] == "counted" and lo[f["p"]] <= f["o"] < hi[f["p"]]}
        closing = set(e["closes"][cut])
        held = {}
        for f in self.facts:
            if f["fate"] == "counted" and f["o"] < lo[f["p"]] and f["window"] in c["open"]:
                held.setdefault(f["key"], set()).add(f["window"])
        size, keys, start = self.window[0], self.window[1], self.window[2]
        out = []
        for row in self.designed_open(cut):
            key, k = tuple(row[x] for x in keys), (row[start] - self.base_ms) // size
            if not (k in closing or key in added_to or (held[key] - {k}) & closing):
                out.append(row)
        return out

    def designed_progress(self, cut, end):
        """Which partitions' watermark progress at `cut` the watermark at
        `end` depends on. A source subtask's watermark trails the least of
        its partitions' greatest event times by the lag, a subtask announces
        nothing while one of its partitions has delivered nothing, and the
        watermark is the least of the subtasks' and never falls. Worked out
        once with the progress every partition had at `cut`, and once for
        each partition as if it had been lost: `decisive` where the end
        differs, `superseded` where the partition's own records since give
        the same end, `idle` where it delivers nothing and the end is the
        same without it."""
        lo, hi = self.cuts[cut]["positions"], self.ends[end]["positions"]
        at, since = {}, {}
        for f in self.facts:
            if f["o"] < lo[f["p"]]:
                at[f["p"]] = max(at.get(f["p"], f["t"]), f["t"])
            elif f["o"] < hi[f["p"]]:
                since.setdefault(f["p"], []).append(f["t"])
        stood = self.cuts[cut]["watermark"]
        stood = None if stood is None else stood - self.base_ms

        def watermark(progress):
            least = None
            for i in range(self.parallelism):
                owned = [p for p in self.records if p % self.parallelism == i]
                if not owned:
                    continue
                if not any(p in since for p in owned) or any(p not in progress for p in owned):
                    return stood
                least = min([progress[p] for p in owned] + ([least] if least is not None else []))
            said = None if least is None else least - self.lag_ms
            return stood if said is None else said if stood is None else max(stood, said)

        whole = {p: max(([at[p]] if p in at else []) + since.get(p, []))
                 for p in set(at) | set(since)}
        out = {"decisive": [], "superseded": [], "idle": []}
        for p in sorted(at):
            lost = dict(whole)
            if p in since:
                lost[p] = max(since[p])
            else:
                del lost[p]
            out["decisive" if watermark(lost) != watermark(whole) else
                "superseded" if p in since else "idle"].append(p)
        return out

    def boundaries(self):
        """How many records sit on each boundary a windowed layout is built
        around: a window's first and last millisecond, behind an earlier
        record of their own partition and still counted, and dropped as late."""
        if self.window is None:
            return {}
        size, greatest = self.window[0], {}
        out = {"first_ms": 0, "last_ms": 0, "out_of_order": 0, "late": 0}
        for f in self.facts:
            t = f["t"]
            out["first_ms"] += t % size == 0
            out["last_ms"] += t % size == size - 1
            out["out_of_order"] += t < greatest.get(f["p"], t) and f["fate"] != "late"
            greatest[f["p"]] = max(greatest.get(f["p"], t), t)
            out["late"] += f["fate"] == "late"
        return out

    def describe(self):
        return {"job": self.job, "seed": self.seed, "topic": self.topic,
                "records": {str(p): len(r) for p, r in sorted(self.records.items())},
                "cuts": self.cuts, "ends": self.ends, "boundaries": self.boundaries(),
                "fates": {k: sum(1 for f in self.facts if f["fate"] == k)
                          for k in sorted({f["fate"] for f in self.facts})}}

    def write(self, out):
        """Writes the retained log a broker holding this topic would give."""
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..",
                                        "python", "clink-reference"))
        from clink_reference import retained
        from clink_reference.kafka_range import Record
        parts = {}
        for p, recs in sorted(self.records.items()):
            parts[p] = (0, len(recs), [Record(topic=self.topic, partition=p, offset=o, key=k,
                                              value=v, timestamp_ms=t, headers=[])
                                       for o, (k, v, t) in enumerate(recs)])
        return retained.write(out, self.topic, self.cluster_id, self.topic_id, parts)


def to_json(value):
    """One record's value as JSON bytes, a Decimal written with every digit it
    has: a float would not carry DECIMAL(38, 4)."""
    def one(v):
        if v is None:
            return "null"
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, int):
            return str(v)
        if isinstance(v, Decimal):
            return format(v, "f")
        if isinstance(v, str):
            return json.dumps(v)
        raise TypeError("a workload value that is not JSON: %r" % (v,))
    return ("{" + ",".join("%s:%s" % (json.dumps(k), one(v)) for k, v in value.items()) + "}"
            ).encode()


def exact_sum(values):
    """The sum of ints and Decimals with every digit kept."""
    with decimal.localcontext() as ctx:
        ctx.prec = 400
        ctx.traps[decimal.Inexact] = True
        total = values[0]
        for v in values[1:]:
            total = total + v
        return total


def _times(r, lo, hi, n):
    return sorted(r.randrange(lo, hi + 1) for _ in range(n))


# ---- city fares: ten-second windows per city, parallelism 2 over three partitions ------

def city_fares(seed=1, ambiguous=False):
    r = random.Random("city_fares/%d" % seed)
    w = Workload("city_fares", seed, "rides", 3, 2, 1_760_000_000_000)
    w.window = (10_000, ("city",), "window_start", "window_end",
                (("rides", "count"), ("takings", "sum"), ("seats", "sum")))
    w.lag_ms = 2_000
    cities = ["Lisbon", "Oslo", "Quito", "Perth", "Turin"]
    n = [0]

    def ride(p, t, city=None, status=None, fare="pick", seats="pick", late=False,
             undetermined=False):
        n[0] += 1
        city = city or r.choice(cities)
        status = status or r.choices(("completed", "refunded", "cancelled", "requested"),
                                     (70, 12, 10, 8))[0]
        if fare == "pick":
            fare = None if r.random() < 0.05 else Decimal(r.randrange(250, 9000)) / 100
        if seats == "pick":
            seats = None if r.random() < 0.1 else r.randrange(1, 5)
        billable = status in ("completed", "refunded")
        charged = None if fare is None else (-fare if status == "refunded" else fare)
        # A ride took twelve to sixteen seconds: its start is in an earlier window.
        w.put(p, city, {"ride_id": n[0], "city": city, "status": status, "fare": fare,
                        "seats": seats, "started_at": w.base_ms + t - 12_000 - 1_000 * (n[0] % 5),
                        "ended_at": w.base_ms + t},
              window=t // 10_000, key=(city,), t=t,
              values={"takings": charged, "seats": seats} if billable else {},
              fate=("undetermined" if undetermined else "late" if late else "counted")
              if billable else "filtered")

    def fill(p, lo, hi, count):
        for t in _times(r, lo, hi, count + r.randrange(0, 3)):
            ride(p, t)

    # History, part one: W0 fills and closes, W1 opens.
    ride(0, 0, status="completed")                       # W0's first millisecond
    fill(0, 1, 9_998, 4)
    ride(0, 9_999, status="completed")                   # W0's last
    fill(0, 10_001, 14_400, 4)
    ride(0, 14_500, status="completed")                  # p0 stands at 14 500
    fill(1, 100, 9_900, 4)
    ride(1, 9_999, status="refunded")
    ride(1, 10_000, status="completed")                  # W1's first millisecond
    fill(1, 10_100, 15_100, 4)
    ride(1, 15_200, status="completed")                  # p1 stands at 15 200
    fill(2, 200, 9_900, 4)
    fill(2, 10_000, 12_900, 3)
    ride(2, 13_000, status="completed")
    ride(2, 11_500, status="completed")                  # 1.5 s behind, inside the 2 s lag
    ride(2, 13_900, status="cancelled")                  # a filtered record sets p2's time
    w.cut("A", "W0 has closed and W1 is open: the watermark is the least of the subtasks', "
               "min(min(14 500, 13 900), 15 200) - 2 000",
          watermark=w.base_ms + 11_900, open_windows=[1])

    # History, part two: p0 runs ahead into W3, p1 into W2, p2 holds the watermark in W1.
    fill(0, 14_600, 19_900, 3)
    ride(0, 19_999, status="completed")                  # W1's last millisecond
    ride(0, 20_000, status="completed")                  # W2's first
    ride(0, 20_050, city="Lisbon", status="completed")   # Lisbon holds a W2 window from here on
    fill(0, 20_100, 29_900, 5)
    fill(0, 30_000, 30_900, 2)
    ride(0, 31_000, status="completed")                  # p0 stands at 31 000
    fill(1, 15_300, 19_900, 3)
    fill(1, 20_000, 25_900, 4)
    # Numeric edges, first halves: each sum is carried across the restore.
    ride(1, 26_000, city="Maxima", status="completed", fare=Decimal("9999999999999999.99"),
         seats=I64_MAX - 5)
    ride(1, 26_100, city="Overa", status="completed", fare=Decimal("0.01"), seats=I64_MAX)
    ride(1, 26_200, city="Minima", status="refunded", fare=Decimal("9999999999999999.99"),
         seats=I64_MIN + 3)
    ride(1, 26_300, city="Nullis", status="completed", fare=None, seats=None)
    ride(1, 27_500, status="completed")                  # p1 stands at 27 500
    fill(2, 14_000, 18_900, 4)
    ride(2, 19_000, status="completed")                  # p2 stands at 19 000
    w.cut("B", "W1, W2 and W3 are open: min(min(31 000, 19 000), 27 500) - 2 000",
          watermark=w.base_ms + 17_000, open_windows=[1, 2, 3])

    # The continuation. p2 first: a W1 record that must still be counted, then
    # two records that put the watermark one millisecond short of W1's end and
    # exactly on it.
    ride(2, 19_800, status="completed")
    ride(2, 21_999, status="completed")
    b = w.cuts["B"]["positions"]
    w.cut("E1", "the watermark is one millisecond short of W1's end, so W1 is open",
          watermark=w.base_ms + 19_999, open_windows=[1, 2, 3], p0=b[0], p1=b[1])
    ride(2, 22_000, status="completed")
    w.cut("E2", "the watermark is exactly W1's end, so W1 has closed and its rows were written",
          watermark=w.base_ms + 20_000, open_windows=[2, 3], p0=b[0], p1=b[1])
    short = dict(w.mark())

    ride(0, 5_000, status="completed", late=True)        # W0 closed long ago: dropped
    touch = dict(w.cuts["E1"]["positions"])
    touch[0] = w.mark()[0]
    # One counted ride for each city, in W3: every city's group is added to
    # after the restore, whichever end the continuation is read to.
    for i, city in enumerate(cities):
        ride(0, 31_010 + 10 * i, city=city, status="completed")
    fill(0, 31_100, 32_900, 2)
    short[0] = w.mark()[0]
    ride(0, 33_500, status="completed")
    if ambiguous:
        # Lisbon's W2 window was open at every cut from B on, and p0 has now
        # passed its end by more than the lag: whether this is counted depends
        # on how far p1 and p2 had been read when it arrived, which no offset
        # records.
        ride(0, 25_000, city="Lisbon", status="completed", undetermined=True)
    fill(0, 33_600, 39_900, 5)
    ride(0, 40_000, status="completed")                  # W4's first millisecond
    fill(0, 40_100, 43_900, 3)
    ride(0, 44_000, status="completed")
    ride(1, 9_999, status="completed", late=True)        # W0's last millisecond, late
    touch[1] = w.mark()[1]
    fill(1, 27_600, 28_800, 2)
    ride(1, 28_900, status="completed")
    ride(1, 27_600, status="refunded")                   # 1.3 s behind, inside the lag
    ride(1, 29_000, city="Maxima", status="completed", fare=Decimal("9999999999999999.99"),
         seats=5)
    ride(1, 29_100, city="Overa", status="completed", fare=Decimal("0.01"), seats=1)
    ride(1, 29_200, city="Minima", status="refunded", fare=Decimal("9999999999999999.99"),
         seats=-3)
    ride(1, 29_300, city="Nullis", status="refunded", fare=None, seats=None)
    short[1] = w.mark()[1]                               # the four edge groups are added to
    fill(1, 29_400, 29_990, 1)
    fill(1, 30_000, 39_900, 6)
    ride(1, 39_999, status="completed")                  # W3's last millisecond
    fill(1, 40_000, 42_900, 3)
    ride(1, 43_000, status="completed")
    # One counted ride for each city on p2 as well, in W2: every city's group
    # is added to where p0 delivers nothing after the restore.
    for i, city in enumerate(cities):
        ride(2, 22_010 + 10 * i, city=city, status="completed")
    fill(2, 22_100, 29_900, 5)
    fill(2, 30_000, 39_900, 5)
    fill(2, 40_000, 42_400, 2)
    ride(2, 42_500, status="completed")
    # Sums stated, not computed: the edges are the point.
    top = Decimal("9999999999999999.99")
    w.special = {(("Maxima",), 2): (2, {"takings": Decimal("19999999999999999.98"),
                                        "seats": I64_MAX}),
                 # One past BIGINT's greatest value: NULL.
                 (("Overa",), 2): (2, {"takings": Decimal("0.02"), "seats": None}),
                 (("Minima",), 2): (2, {"takings": Decimal("-19999999999999999.98"),
                                        "seats": I64_MIN}),
                 (("Nullis",), 2): (2, {"takings": None, "seats": None})}
    assert top + top == Decimal("19999999999999999.98")
    w.end("all", "every partition read to its end: the watermark reaches "
                 "min(min(44 000, 42 500), 43 000) - 2 000 = 40 500, W4 stays open",
          closes={"A": [1, 2, 3], "B": [1, 2, 3], "E1": [1, 2, 3], "E2": [2, 3]},
          final_open={c: [4] for c in ("A", "B", "E1", "E2")})
    w.end("short", "a few records past B on every partition, every group added to: the "
                   "watermark reaches 19 999 and no window closes, so nothing is written",
          positions={0: short[0], 1: short[1], 2: w.cuts["E1"]["positions"][2]},
          closes={"B": []}, final_open={"B": [1, 2, 3]})
    w.end("touch", "two records past B on p2 and one late record on p0 and on p1: no window "
                   "closes and at most two groups are added to, so the other windows open at B "
                   "are seen only as a restored job stores them",
          positions=touch, closes={"B": []}, final_open={"B": [1, 2, 3]})
    full = w.mark()
    w.end("quiet", "p2 delivers nothing after B, so subtask 0's watermark stays at 17 000 and "
                   "no window closes however far p0 and p1 are read. p2 stood at 19 000, the "
                   "least of all, so the watermark would stay there without its progress too: "
                   "nothing here depends on it",
          positions={0: full[0], 1: full[1], 2: b[2]},
          closes={"B": []}, final_open={"B": [1, 2, 3, 4]})
    w.end("carried", "p0 delivers nothing after B and stood at 31 000, ahead of the others: "
                     "once p1 and p2 have passed it the watermark is "
                     "min(min(31 000, 42 500), 43 000) - 2 000 = 29 000, where p0's progress "
                     "from before the restore puts it, and W1 closes. Without that progress "
                     "subtask 0 would announce nothing and no window would close",
          positions={0: b[0], 1: full[1], 2: full[2]},
          closes={"B": [1]}, final_open={"B": [2, 3, 4]})
    w.end("silent", "p1 delivers nothing after B: it is all its subtask reads, so that subtask "
                    "announces no watermark again and the watermark stays at B's whatever p0 and "
                    "p2 deliver; p1's restored progress decides nothing, and the four edge "
                    "groups, which only p1 adds to, are left as they were stored",
          positions={0: full[0], 1: b[1], 2: full[2]},
          closes={"B": []}, final_open={"B": [1, 2, 3, 4]})
    return w


# ---- shelf totals: four-second windows per warehouse and SKU, allowed lateness, ------
# ---- parallelism 3 over two partitions, so one source subtask owns none -----------------

def shelf_totals(seed=1):
    r = random.Random("shelf_totals/%d" % seed)
    w = Workload("shelf_totals", seed, "stock-movements", 2, 3, 1_755_000_000_000)
    w.window = (4_000, ("warehouse", "sku"), "opens_ms", "closes_ms",
                (("movements", "count"), ("net_quantity", "sum"), ("net_value", "sum")))
    w.lag_ms = 500
    warehouses = ["north", "south", "quay"]
    n = [0]

    def move(p, t, warehouse="pick", sku=None, quantity="pick", value="pick", late=False):
        n[0] += 1
        if warehouse == "pick":
            warehouse = r.choice(warehouses)
        sku = sku or r.randrange(1001, 1004)
        if quantity == "pick":
            quantity = None if r.random() < 0.08 else r.randrange(-40, 60)
        if value == "pick":
            value = None if r.random() < 0.08 else Decimal(r.randrange(-500_000, 900_000)) / 10_000
        w.put(p, "%s/%d" % (warehouse, sku),
              {"movement_id": n[0], "warehouse": warehouse, "sku": sku, "quantity": quantity,
               "value": value, "moved_ms": w.base_ms + t},
              window=t // 4_000, key=(warehouse, sku), t=t,
              values={"net_quantity": quantity, "net_value": value},
              fate="late" if late else "counted")

    def fill(p, lo, hi, count):
        for t in _times(r, lo, hi, count + r.randrange(0, 3)):
            move(p, t)

    # History, part one: the watermark passes W0's end and stays inside its
    # allowed lateness, so W0 is still open beside W1.
    move(0, 0)
    fill(0, 1, 3_900, 4)
    move(0, 3_999)                                        # W0's last millisecond
    move(0, 4_000)                                        # W1's first
    fill(0, 4_050, 5_150, 2)
    move(0, 5_200)                                        # p0 stands at 5 200
    fill(1, 50, 3_950, 4)
    fill(1, 4_000, 5_300, 2)
    move(1, 5_400)                                        # p1 stands at 5 400
    w.cut("A", "the watermark, min(5 200, 5 400) - 500 = 4 700, is past W0's end and short of "
               "its end plus the 1 500 ms of allowed lateness: W0 and W1 are open",
          watermark=w.base_ms + 4_700, open_windows=[0, 1])

    # History, part two. p0's next record is for W0, late and allowed.
    move(0, 3_900)
    # One movement for each shelf, in W1: every group that holds a window at
    # A is added to before B.
    for i, (warehouse, sku) in enumerate((x, y) for x in warehouses for y in (1001, 1002, 1003)):
        move(0, 5_300 + 100 * i, warehouse=warehouse, sku=sku)
    fill(0, 6_200, 7_900, 3)
    fill(0, 8_000, 10_900, 3)
    # Numeric edges, first halves, in W2.
    move(0, 11_000, warehouse="vault", sku=9001, quantity=I64_MAX - 1,
         value=Decimal("5000000000000000000000000000000000.0000"))
    move(0, 11_100, warehouse="vault", sku=9002, quantity=I64_MAX, value=TOP_38_4)
    move(0, 11_200, warehouse="vault", sku=9003, quantity=None, value=None)
    move(0, 12_000)                                       # W3's first; p0 stands at 12 000
    fill(1, 5_500, 7_700, 3)
    move(1, 7_800)                                        # p1 stands at 7 800
    w.cut("B", "W0 has closed (4 000 + 1 500 <= 7 300); W1, W2 and W3 are open",
          watermark=w.base_ms + 7_300, open_windows=[1, 2, 3])
    w.end("to-B", "from A to B: W0 closes with the allowed-late record counted",
          closes={"A": [0]}, final_open={"A": [1, 2, 3]})

    # The continuation: p1 puts the watermark one millisecond short of W1's
    # end plus lateness, then exactly on it.
    b = w.cuts["B"]["positions"]
    move(1, 9_999)
    w.cut("E1", "the watermark is 9 499, one millisecond short of W1's end plus lateness",
          watermark=w.base_ms + 9_499, open_windows=[1, 2, 3], p0=b[0])
    move(1, 10_000)
    w.cut("E2", "the watermark is exactly W1's end plus lateness: W1 has closed",
          watermark=w.base_ms + 9_500, open_windows=[2, 3], p0=b[0])
    move(1, 10_500, warehouse="vault", sku=9001, quantity=1,
         value=Decimal("4999999999999999999999999999999999.9999"))
    move(1, 10_600, warehouse="vault", sku=9002, quantity=1, value=TOP_38_4)
    move(1, 10_700, warehouse="vault", sku=9003, quantity=None, value=None)
    fill(1, 10_800, 11_900, 3)
    fill(1, 12_000, 12_700, 2)
    move(1, 12_800)
    move(1, 11_500)                                       # W2 has ended for p1; inside its lateness
    fill(1, 12_900, 15_900, 4)
    fill(1, 16_000, 18_400, 3)
    move(1, 18_500)
    move(0, 2_000, late=True)                             # W0 closed before B: dropped
    fill(0, 12_100, 15_900, 4)
    fill(0, 16_000, 18_900, 3)
    move(0, 19_000)
    w.special = {
        # Exactly BIGINT's greatest value, and DECIMAL(38, 4)'s.
        (("vault", 9001), 2): (2, {"net_quantity": I64_MAX, "net_value": TOP_38_4}),
        # One past BIGINT, and past the 38 digits a DECIMAL holds: NULL.
        (("vault", 9002), 2): (2, {"net_quantity": None, "net_value": None}),
        (("vault", 9003), 2): (2, {"net_quantity": None, "net_value": None})}
    w.end("all", "both partitions read to their ends: the watermark reaches "
                 "min(19 000, 18 500) - 500 = 18 000, W3 closes at 17 500 and W4 stays open",
          closes={"B": [1, 2, 3], "E1": [1, 2, 3], "E2": [2, 3]},
          final_open={c: [4] for c in ("B", "E1", "E2")})
    return w


# ---- parcel labels: record by record, parallelism 2 over two partitions -----------------

NOTES = [None, None, "", "leave with neighbour", "quote ' and \\ backslash", "tab\tand\nnewline",
         "unicode é€\U0001F600", "x" * 300]


def label(v):
    """The row the job owes for one scan, or None: the layout's own statement
    of it, used to say what the design holds."""
    if v["service"] not in ("express", "standard") or v["weight_g"] is None or v["weight_g"] <= 0:
        return None
    d = v["declared"]
    return {"scan_id": v["scan_id"], "depot": v["depot"].upper(),
            "band": "heavy" if v["weight_g"] >= 20_000 else
                    "standard" if v["weight_g"] >= 2_000 else "light",
            "weight_kg": float(v["weight_g"]) / 1000,
            "declared": d, "declared_pence": None if d is None else int(d * 100),
            "insured": bool((d is not None and d >= 100) or v["fragile"] is True),
            "note": v["note"], "scanned_at": v["scanned_at"]}


def parcel_labels(seed=1):
    r = random.Random("parcel_labels/%d" % seed)
    w = Workload("parcel_labels", seed, "parcel-scans", 2, 2, 1_765_000_000_000)
    depots = ["Leeds-2", "bristol", "YORK", "Hull-North", "derby"]
    n = [0]

    def scan(p, service=None, weight_g="pick", declared="pick", fragile="pick", note="pick",
             again=None):
        """One scan on partition p; `again` sends an earlier scan once more,
        field for field."""
        if again is not None:
            v = dict(again)
        else:
            n[0] += 1
            v = {"scan_id": n[0], "depot": r.choice(depots),
                 "service": None if service == "null" else service or r.choices(
                     ("express", "standard", "economy", "returns"), (40, 35, 15, 10))[0],
                 "weight_g": r.randrange(1, 40_000) if weight_g == "pick" else weight_g,
                 "declared": (None if r.random() < 0.1 else Decimal(r.randrange(0, 40_000)) / 100)
                 if declared == "pick" else declared,
                 "fragile": r.choice((True, False, False, None)) if fragile == "pick" else fragile,
                 "scanned_at": w.base_ms + 1_000 * n[0] + r.randrange(0, 999),
                 "note": r.choice(NOTES) if note == "pick" else note}
        row = label(v)
        w.put(p, v["scan_id"], v, row=row, fate="filtered" if row is None else "counted")
        return v

    def fill(p, count):
        for _ in range(count + r.randrange(0, 4)):
            scan(p)

    for p in (0, 1):
        fill(p, 10)
    # The edges, in history: band boundaries, the insurance threshold, NULLs
    # in every place SQL's three-valued logic decides the row, exact limits.
    scan(0, "express", 1, Decimal("99.99"), False)
    scan(0, "express", 1_999, Decimal("100.00"), None)
    scan(0, "standard", 2_000, None, True)
    scan(0, "standard", 19_999, None, False)
    scan(0, "express", 20_000, Decimal("50.00"), None)
    scan(1, "express", I64_MAX, Decimal("9999999999.99"), True)
    scan(1, "standard", 9_007_199_254_740_993, Decimal("-5.00"), False)   # past 2^53
    scan(1, "express", 0, Decimal("10.00"), True)          # weight 0: filtered
    scan(1, "standard", None, Decimal("10.00"), True)      # weight NULL: filtered
    scan(1, "null", 500, Decimal("10.00"), True)           # service NULL: filtered
    twin = scan(0, "express", 750, Decimal("12.50"), False, note="twin")
    w.cut("A", "mid-topic: the job's state is its two source positions")
    a = w.mark()
    # A run the job filters out entirely.
    for p in (0, 1):
        for service in ("economy", "returns", "economy"):
            scan(p, service)
        scan(p, "express", 0)
        scan(p, "standard", -20)
    w.end("filtered", "every record of the continuation is filtered out: nothing is written")
    # The same scan again, twice: three identical rows are owed in all, one
    # before the cut and two after it.
    scan(0, again=twin)
    scan(0, again=twin)
    for p in (0, 1):
        fill(p, 12)
    scan(1, "express", 20_000, Decimal("100.00"), None, note=None)
    w.end("all", "both partitions read to their ends")
    w.cuts["A"]["positions"] = a
    return w


def rows_between(w, cut, end):
    """A record-wise layout's rows for the records between a cut and an end."""
    lo, hi = w.cuts[cut]["positions"], w.ends[end]["positions"]
    return [f["row"] for f in w.facts if f["fate"] == "counted" and lo[f["p"]] <= f["o"] < hi[f["p"]]]


BUILD = {"city_fares": city_fares, "shelf_totals": shelf_totals, "parcel_labels": parcel_labels}


def build(job, seed=1, **options):
    return BUILD[job](seed, **options)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--job", required=True, choices=JOBS)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--ambiguous", action="store_true")
    ap.add_argument("--out")
    ap.add_argument("--describe", action="store_true")
    args = ap.parse_args()
    w = build(args.job, args.seed, **({"ambiguous": True} if args.ambiguous else {}))
    if args.out:
        print("log %s sha256 %s" % (args.out, w.write(args.out)))
    if args.describe or not args.out:
        json.dump(w.describe(), sys.stdout, indent=1, sort_keys=True)
        print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
