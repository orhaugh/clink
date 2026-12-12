"""An independent reference for upgrade validation of a SQL job.

`clink-audit upgrade` restores a job from a savepoint, lets it read a bounded
continuation, and asks a reference what the job's state at the savepoint and
its output afterwards should be. The reference is a program of yours, a few
lines over this module: it says, for one source record, what your job means
by it, and this module works out the rest from the retained log
(clink_reference.retained), never from anything the job or the engine
produced.

A job of one keyed tumbling window:

    from clink_reference import upgrade

    def event(record):
        v = upgrade.json_value(record)
        if v["kind"] not in ("purchase", "refund"):
            return upgrade.Event(ts_ms=v["ts"])                  # read, then filtered out
        signed = upgrade.negate(v["amount"]) if v["kind"] == "refund" else v["amount"]
        return upgrade.Event(ts_ms=v["ts"], key=(v["account"],), values={"net": signed})

    upgrade.main(upgrade.Windows(
        size_ms=10_000, lag_ms=2_000, key=("account",),
        aggregates=(upgrade.Count("events"), upgrade.Sum("net", scale=2)), event=event))

A record-wise job gives the rows each record becomes:

    upgrade.main(upgrade.Records(rows=lambda record: [...]))

It is run as `<program> <request.json> <result.json>` and reads only the
request and the log it names. Run as `<program> --state-at <request.json>
<state.json>`, a windowed reference writes its own state at the request's
savepoint positions instead (a clink-reference-window-state: every window
still open there and where each partition stood). `clink-audit upgrade import
--write-reference-state` asks for one once the savepoint has been seen to
equal it; kept with its hash, it is where the reference starts when a later
savepoint is checked against a log that no longer reaches the job's start.

The window rules it implements are the operator's specification
(docs/internals/time-and-windowing.md and upgrade-validation.md):

* A record at event time t (epoch milliseconds, not negative) falls in the
  window [s, e), s = floor(t / size) * size, e = s + size.
* A source subtask reads the partitions p with p % parallelism equal to its
  index. Its watermark trails the least, over its partitions, of the greatest
  event time each has delivered, by the lag; every record it delivers counts,
  those the job then filters out included; a partition that has delivered
  nothing holds it; a subtask with no partition does not take part. The
  window's watermark is the least over the subtasks that do, and never
  regresses.
* A window closes when the watermark reaches e + allowed lateness: its row
  is written once, then, and a record for a closed window is dropped.
* At a restore each subtask's per-partition progress is the savepoint's, and
  the window's watermark is the one the savepoint recorded. A source subtask
  announces a watermark again only once it has delivered a record, so until
  every subtask that owns a partition has, the watermark stays where the
  savepoint left it.

Offsets do not record the order partitions were read in, so:

* At the savepoint, the windows not yet closed by the watermark it records
  (recorded evidence, bounded above by what the source positions allow) each
  hold every history record that falls in them: a record is dropped only when
  its window has closed, and the watermark never regresses.
* After it, a record whose window had closed at the savepoint is dropped. A
  record is folded in when its window closes above the most the watermark can
  have been when it arrived: its own partition's greatest earlier event time
  less the lag, and the watermark at the continuation's end. A record between
  the two is undetermined, and so is its window, which is then left out of
  the expected result with the reason, never guessed.

Sums are exact, and each is declared as the job's own:

* `Sum("n")` is a sum of whole numbers, a BIGINT. Its total is kept exactly;
  while the total is outside BIGINT the sum reads NULL, and it reads a value
  again if later values bring the total back.
* `Sum("net", scale=2)` is a DECIMAL sum to that many decimal places, the
  scale of the column or expression the job sums. A DECIMAL holds 38
  significant digits. A total that passes them overflows: the sum reads NULL
  from then on, whatever is added afterwards. Offsets do not say in what
  order values from different partitions were added, so where the total is
  within 38 digits and the values could have passed them on the way in some
  order, the window is undetermined and left out, never guessed.

The result also says what of the savepoint's state the continuation puts to
use, since a job that kept restored state without holding it would store the
same:

* `final.unexercised.windows`: the windows open at the savepoint that
  nothing the continuation produces shows a job to hold. One that closes is
  put to use where its row is stated; one still open, where its group is
  added to or another window of the group closes.
* `final.progress`: for each partition with progress at the savepoint,
  whether the watermark's end depends on it. A job that restored without it
  would know the partition by what it delivers afterwards, and a subtask
  announces nothing while a partition it reads has delivered nothing. The end
  is worked out that way too: `decisive` where it differs, `superseded` where
  the partition's own records since give the same end, `idle` where the
  partition delivers nothing and the watermark stays where the savepoint left
  it either way. A continuation in which every partition goes on delivering
  newer records supersedes all of it, so this is an account of coverage, and
  nothing is refused for it.

An event gives a SUM an int, or a Decimal that the declared scale holds
exactly; anything else is outside the contract and stops the reference. A row
a destination column cannot hold exactly is left out as unrepresentable,
never rounded. Python's own Decimal arithmetic rounds at 28 significant
digits without a sign, unary minus included, so an event function that
negates or adds values does it with `negate` and `add` here.
"""

import hashlib
import json
import os
import sys
from dataclasses import dataclass, field
from decimal import Decimal

from . import canonical, exact, retained
from .windows import StateError, WindowRules, WindowState, _Window

REQUEST_FORMAT = "clink-upgrade-reference-request"
REQUEST_VERSION = 1
RESULT_FORMAT = "clink-upgrade-reference"
RESULT_VERSION = 2
LIBRARY = "clink-reference upgrade 1"
_I64 = (-(1 << 63), (1 << 63) - 1)
DECIMAL_DIGITS = 38
_DEC_LIMIT = 10 ** DECIMAL_DIGITS


negate = exact.negate
add = exact.add


class ContractError(ValueError):
    """An input outside the contract the reference implements, or a request
    that is not what it says. Nothing is computed past it."""


@dataclass(frozen=True)
class Event:
    """What one source record means to a windowed job: its event time, and,
    unless the job filters it out, its group key (a tuple of text and whole
    numbers, in the order of Windows.key) and the value each SUM adds (None
    is SQL's NULL)."""
    ts_ms: int
    key: tuple | None = None
    values: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Count:
    output: str
    function: str = "count"


@dataclass(frozen=True)
class Sum:
    """SUM of the value an Event gives under `output`. Without `scale` it is
    a sum of whole numbers (BIGINT); with `scale`, a DECIMAL sum held to that
    many decimal places."""
    output: str
    function: str = "sum"
    scale: int | None = None


class Windows:
    """One keyed event-time tumbling window with COUNT(*) and SUM."""
    kind = "windows"

    def __init__(self, size_ms, lag_ms, key, aggregates, event, allowed_lateness_ms=0,
                 start="window_start", end="window_end", time_column="ts", name=None,
                 version="1"):
        if size_ms <= 0 or lag_ms < 0 or allowed_lateness_ms < 0:
            raise ValueError("size_ms must be positive, lag_ms and allowed_lateness_ms not negative")
        self.size_ms, self.lag_ms, self.allowed_lateness_ms = size_ms, lag_ms, allowed_lateness_ms
        self.key = tuple(key)
        self.aggregates = tuple(aggregates)
        if not self.key or not self.aggregates:
            raise ValueError("a window needs a key and at least one aggregate")
        names = list(self.key) + [start, end] + [a.output for a in self.aggregates]
        if len(set(names)) != len(names):
            raise ValueError("the output columns %s repeat a name" % names)
        for a in self.aggregates:
            if a.function not in ("count", "sum"):
                raise ValueError("the aggregate %s is %r: COUNT(*) and SUM are supported"
                                 % (a.output, a.function))
            scale = getattr(a, "scale", None)
            if scale is not None and (isinstance(scale, bool) or not isinstance(scale, int)
                                      or not 0 <= scale <= DECIMAL_DIGITS):
                raise ValueError("SUM %s declares the scale %r: a DECIMAL's scale is a whole "
                                 "number from 0 to %d" % (a.output, scale, DECIMAL_DIGITS))
        self.event, self.start, self.end = event, start, end
        self.rules = WindowRules(size_ms, lag_ms, time_column, allowed_lateness_ms)
        self.name, self.version = name or "upgrade-reference", version

    def semantics(self):
        return dict(self.rules.semantics(),
                    key=list(self.key), start=self.start, end=self.end,
                    aggregates=[[a.output, a.function] for a in self.aggregates],
                    sums={a.output: ("BIGINT" if a.scale is None else
                                     "DECIMAL to %d places, %d digits" % (a.scale, DECIMAL_DIGITS))
                          for a in self.aggregates if a.function == "sum"},
                    restore="a source subtask announces a watermark only once it has delivered a "
                            "record after the restore; until every subtask that owns a partition "
                            "has, the watermark is the savepoint's")


class Records:
    """A record-wise job: each source record becomes zero or more rows,
    {column: value}, whatever is read before or after it."""
    kind = "records"

    def __init__(self, rows, name=None, version="1"):
        self.rows = rows
        self.name, self.version = name or "upgrade-reference", version

    def semantics(self):
        return {"kind": "record-wise", "order": "none: rows are compared as a multiset"}


def json_value(record):
    """A record's value as JSON, numbers with a fraction kept exact."""
    try:
        return json.loads(record.value.decode("utf-8"), parse_float=Decimal)
    except (AttributeError, UnicodeDecodeError, ValueError) as e:
        raise ContractError("the record at %d@%d is not a JSON value: %s"
                            % (record.partition, record.offset, e)) from e


# ---- the request ------------------------------------------------------------------------

def _positions(d, what, partitions):
    try:
        out = {int(k): int(v) for k, v in d.items()}
    except (AttributeError, TypeError, ValueError) as e:
        raise ContractError("the request's %s are not partition positions" % what) from e
    if sorted(out) != list(partitions):
        raise ContractError("the request's %s name the partitions %s, and the log holds %s"
                            % (what, sorted(out), list(partitions)))
    return out


class _Request:
    def __init__(self, path):
        try:
            with open(path, "rb") as f:
                d = json.loads(f.read().decode("utf-8"))
        except (OSError, ValueError) as e:
            raise ContractError("the request %s cannot be read: %s" % (path, e)) from e
        if d.get("format") != REQUEST_FORMAT or d.get("version") != REQUEST_VERSION:
            raise ContractError("%s is not a %s version %d document"
                                % (path, REQUEST_FORMAT, REQUEST_VERSION))
        self.document = d
        self.kind = d.get("kind")
        try:
            self.log = retained.load(d["log"])
        except retained.LogError as e:
            raise ContractError(str(e)) from e
        if self.log.sha256 != d.get("log_sha256"):
            raise ContractError("the log at %s is not the one the request names (its index "
                                "hashes to %s, not %s)" % (d["log"], self.log.sha256,
                                                           d.get("log_sha256")))
        parts = self.log.partitions
        self.parallelism = d.get("parallelism")
        if not isinstance(self.parallelism, int) or self.parallelism < 1:
            raise ContractError("the request gives no parallelism")
        sp = d.get("savepoint") or {}
        self.savepoint = _positions(sp.get("positions"), "savepoint positions", parts)
        wm = sp.get("watermark_ms")
        if wm is not None and (isinstance(wm, bool) or not isinstance(wm, int)):
            raise ContractError("the request's savepoint watermark is not whole milliseconds")
        self.watermark = wm
        self.to = _positions(d.get("to"), "continuation end", parts)
        h = d.get("history") or {}
        self.history = h.get("mode")
        if self.history not in ("from-job-start", "reference-state", "none"):
            raise ContractError("the request's history mode is %r" % self.history)
        self.history_from = (_positions(h.get("from"), "history start", parts)
                             if self.history != "none" else dict(self.savepoint))
        self.state_path, self.state_sha256 = h.get("state"), h.get("state_sha256")
        for p in parts:
            lo, hi = self.log.ranges[p]
            if not lo <= self.history_from[p] <= self.savepoint[p] <= self.to[p] <= hi:
                raise ContractError(
                    "partition %d: the history start %d, the savepoint %d and the continuation's "
                    "end %d are not in order within the log's range [%d, %d)"
                    % (p, self.history_from[p], self.savepoint[p], self.to[p], lo, hi))
            if self.history == "from-job-start" and self.history_from[p] != lo:
                raise ContractError("partition %d: the history is said to start with the job at "
                                    "%d, and the log starts at %d" % (p, self.history_from[p], lo))
        dest = d.get("destination")
        self.columns = None if dest is None else [(c[0], c[1]) for c in dest["columns"]]

    def scope(self):
        return {"log_sha256": self.log.sha256, "topic": self.log.topic,
                "cluster_id": self.log.cluster_id, "topic_id": self.log.topic_id,
                "isolation_level": self.log.isolation_level, "parallelism": self.parallelism,
                "savepoint": {str(p): o for p, o in sorted(self.savepoint.items())},
                "savepoint_watermark_ms": self.watermark,
                "to": {str(p): o for p, o in sorted(self.to.items())},
                "history": {"mode": self.history,
                            "from": {str(p): o for p, o in sorted(self.history_from.items())},
                            "state_sha256": self.state_sha256}}


# ---- windows ----------------------------------------------------------------------------

class _Total:
    """One SUM's accumulator. `total` is exact: the sum itself for whole
    numbers, the unscaled sum for a decimal. `above` and `below` are what was
    added above and below zero since the total was last known to be exact
    (`base`), so every total on the way lay between base - below and
    base + above, whatever order the values were added in."""
    __slots__ = ("count", "total", "base", "above", "below", "overflowed", "unsure")

    def __init__(self, total=0, count=0):
        self.count, self.total, self.base = count, total, total
        self.above = self.below = 0
        self.overflowed = self.unsure = False

    def copy(self):
        c = _Total(self.total, self.count)
        c.base, c.above, c.below = self.base, self.above, self.below
        c.overflowed, c.unsure = self.overflowed, self.unsure
        return c

    def add(self, v):
        self.count += 1
        self.total += v
        if v > 0:
            self.above += v
        else:
            self.below -= v

    def settle(self):
        """Where every value so far has been added (the savepoint, the
        continuation's end): whether a total passed 38 digits on the way.
        Certainly not, when none could have in any order; certainly, when the
        total itself has, since the addition that reached it did not fit; and
        otherwise the order decides, which the evidence does not record. An
        overflow stays."""
        if self.overflowed or self.unsure:
            return
        if self.base + self.above < _DEC_LIMIT and self.base - self.below > -_DEC_LIMIT:
            self.base, self.above, self.below = self.total, 0, 0
        elif abs(self.total) >= _DEC_LIMIT:
            self.overflowed = True
        else:
            self.unsure = True


class _Fold:
    __slots__ = ("rows", "sums", "undetermined")

    def __init__(self):
        self.rows = 0
        self.sums = {}
        self.undetermined = None

    def copy(self):
        c = _Fold()
        c.rows, c.undetermined = self.rows, self.undetermined
        c.sums = {name: t.copy() for name, t in self.sums.items()}
        return c


def _scale(a):
    return getattr(a, "scale", None)


def _sums(job):
    return [a for a in job.aggregates if a.function == "sum"]


def _addend(a, v, where, total=False):
    """The value an event gives a SUM, as the integer the accumulator adds:
    the value itself for a sum of whole numbers, the unscaled value at the
    declared scale for a decimal. `total` reads a kept total the same way,
    which, of whole numbers, may be outside BIGINT."""
    scale = _scale(a)
    if isinstance(v, bool) or not isinstance(v, (int, Decimal)):
        raise ContractError("%s gives SUM %s the value %r: sums are exact, of "
                            "int or Decimal values" % (where, a.output, v))
    if scale is None:
        if isinstance(v, Decimal):
            raise ContractError(
                "%s gives SUM %s the Decimal %s, and the reference declares it a "
                "sum of whole numbers: declare the scale of the column or expression the job "
                "sums, Sum(%r, scale=...)" % (where, a.output, v, a.output))
        if not total and not _I64[0] <= v <= _I64[1]:
            raise ContractError("%s gives SUM %s the whole number %d, outside "
                                "BIGINT: a sum of whole numbers adds BIGINT values"
                                % (where, a.output, v))
        return v
    if isinstance(v, Decimal):
        if not v.is_finite():
            raise ContractError("%s gives SUM %s a value that is not finite"
                                % (where, a.output))
        u = exact.unscaled(v, scale)
        if u is None:
            raise ContractError(
                "%s gives SUM %s the value %s, which has more than the %d decimal "
                "place(s) the reference declares: give the value as the job's column holds it"
                % (where, a.output, v, scale))
    else:
        u = v * 10 ** scale
    if abs(u) >= _DEC_LIMIT:
        raise ContractError("%s gives SUM %s the value %s, which a DECIMAL of %d "
                            "digits and scale %d does not hold" % (where, a.output, v,
                                                                  DECIMAL_DIGITS, scale))
    return u


def _settle(job, windows, where):
    """Decides each open sum at a point where every value so far is in."""
    for (key, end), w in windows.items():
        for a in _sums(job):
            t = w.sums.get(a.output)
            if t is None:
                continue
            t.settle()
            if _scale(a) is None and (t.overflowed or t.unsure):
                raise ContractError("SUM %s of whole numbers reaches %d digits in the window "
                                    "ending %d, which is outside the contract"
                                    % (a.output, DECIMAL_DIGITS, end))
            if t.unsure and w.undetermined is None:
                w.undetermined = (
                    "SUM %s: the values added by %s total %s, within %d digits, and in some "
                    "orders pass them on the way; a DECIMAL sum that has overflowed stays NULL, "
                    "so the order the partitions were read in decides it"
                    % (a.output, where, exact.text(t.total, _scale(a)), DECIMAL_DIGITS))


def _sum_value(a, t):
    """What a SUM reads as: None (NULL) for no value added, a total of whole
    numbers outside BIGINT, or a decimal total that overflowed; else exact."""
    if t is None or not t.count or t.overflowed:
        return None
    if _scale(a) is None:
        return t.total if _I64[0] <= t.total <= _I64[1] else None
    return Decimal(exact.text(t.total, _scale(a)))


def _event(job, record):
    ev = job.event(record)
    where = "%d@%d" % (record.partition, record.offset)
    if not isinstance(ev, Event):
        raise ContractError("event() gave %r for the record at %s, not an Event" % (ev, where))
    if isinstance(ev.ts_ms, bool) or not isinstance(ev.ts_ms, int) or ev.ts_ms < 0:
        raise ContractError("the record at %s has the event time %r: the contract is a whole, "
                            "non-negative number of epoch milliseconds on every record"
                            % (where, ev.ts_ms))
    if ev.key is not None:
        if not isinstance(ev.key, tuple) or len(ev.key) != len(job.key):
            raise ContractError("the record at %s has the key %r, not one value for each of %s"
                                % (where, ev.key, list(job.key)))
        for v in ev.key:
            if v is None:
                raise ContractError("the record at %s has a NULL group key, which is outside the "
                                    "contract: the supported window is keyed by VARCHAR and "
                                    "BIGINT columns that hold a value on every record the job "
                                    "counts" % where)
            if isinstance(v, bool) or not isinstance(v, (str, int)):
                raise ContractError("the record at %s has a key value of type %s; keys are text "
                                    "and whole numbers" % (where, type(v).__name__))
    return ev


def _fold(job, windows, ev, end, where):
    w = windows.get((ev.key, end))
    if w is None:
        w = windows[(ev.key, end)] = _Fold()
    w.rows += 1
    for a in _sums(job):
        v = ev.values.get(a.output)
        if v is None:
            continue
        t = w.sums.get(a.output)
        if t is None:
            t = w.sums[a.output] = _Total()
        t.add(_addend(a, v, "the record at " + where))
    return w


def _bound(greatest, partitions, parallelism, lag, delivered=None):
    """The watermark the source's subtasks announce together, from each
    partition's greatest event time: None while a subtask that owns a
    partition has one that has delivered nothing, or (given `delivered`, the
    partitions that delivered since the restore) has delivered nothing since."""
    least = None
    for i in range(parallelism):
        owned = [p for p in partitions if p % parallelism == i]
        if not owned:
            continue
        if delivered is not None and not any(p in delivered for p in owned):
            return None
        if any(greatest.get(p) is None for p in owned):
            return None
        mine = min(greatest[p] for p in owned)
        least = mine if least is None else min(least, mine)
    return None if least is None else least - lag


def _logical(job, key, end, fold):
    """A window as the result states it. A SUM is {"sum": None} for no value
    added, {"sum": text} for an exact total, with "reads": "null" where the
    total of whole numbers is outside BIGINT (kept, and read as NULL),
    {"sum": None, "overflowed": True} for a decimal total that passed 38
    digits, and {"sum": None, "undetermined": True} where the order decides."""
    aggs = []
    for a in job.aggregates:
        if a.function == "count":
            aggs.append({"column": a.output, "count": fold.rows})
            continue
        t, entry = fold.sums.get(a.output), {"column": a.output, "sum": None}
        if t is not None and t.count:
            if t.unsure:
                entry["undetermined"] = True
            elif t.overflowed:
                entry["overflowed"] = True
            elif _scale(a) is None:
                entry["sum"] = str(t.total)
                if not _I64[0] <= t.total <= _I64[1]:
                    entry["reads"] = "null"
            else:
                entry["sum"] = exact.text(t.total, _scale(a))
        aggs.append(entry)
    return {"key": dict(zip(job.key, key)), "start": end - job.size_ms, "end": end,
            "aggregates": aggs}


def _sorted(windows):
    return sorted(windows.items(), key=lambda kv: (kv[0][1], json.dumps(kv[0][0])))


def _state(job, req, greatest, windows, why):
    """The reference's state at the start of the history: empty at the job's
    own start, or its own earlier state, bound by hash."""
    if req.history == "from-job-start":
        return None
    if req.history == "none":
        why.append("the evidence holds no history before the savepoint and no reference state, "
                   "so what the open windows should hold cannot be computed independently")
        return None
    try:
        st = WindowState.load(req.state_path, expect_sha256=req.state_sha256)
    except (StateError, OSError, TypeError) as e:
        raise ContractError("the reference state cannot be used: %s" % e) from e
    differs = []
    if st.positions != req.history_from:
        differs.append("its positions %s are not where the retained log starts, %s"
                       % (st.positions, req.history_from))
    if tuple(tuple(x) for x in st.logs) != (_log_identity(req.log),):
        differs.append("it was computed from the log %s, and this one is %s: another cluster, "
                       "or a topic created again under the name"
                       % ([list(x) for x in st.logs], list(_log_identity(req.log))))
    if st.semantics != job.rules.semantics():
        differs.append("it was computed under other window rules")
    if [tuple(a) for a in st.aggregates] != [(a.output, a.function) for a in job.aggregates]:
        differs.append("it was computed for other aggregates %s" % st.aggregates)
    if st.watermark_ms is not None and req.watermark is not None and st.watermark_ms > req.watermark:
        differs.append("it records the watermark %d, past the savepoint's %d"
                       % (st.watermark_ms, req.watermark))
    if differs:
        raise ContractError("the reference state is not this log's start: " + "; ".join(differs))
    for p, g in st.greatest.items():
        greatest[p] = g
    for w in st.windows:
        f = _Fold()
        f.rows, f.undetermined = w.rows, w.undetermined
        for a in _sums(job):
            if a.output not in w.sums:
                continue
            # The state holds a total that was exact where it was written, so
            # the bounds on what follows start from it.
            try:
                total = _addend(a, w.sums[a.output], "the reference state", total=True)
            except ContractError as e:
                raise ContractError("the reference state cannot be used: it was computed with "
                                    "another declaration of SUM %s (%s)" % (a.output, e)) from e
            f.sums[a.output] = _Total(total, 1)
        windows[(tuple(w.key), w.end)] = f
    return st


def _history(job, req):
    """The windows open at the savepoint and each partition's greatest event
    time there, from the history alone: (windows, greatest, why not
    established, the account of the records read)."""
    log, parts = req.log, req.log.partitions
    size, late = job.size_ms, job.allowed_lateness_ms
    wsp = req.watermark
    greatest = {p: None for p in parts}
    windows, why = {}, []
    _state(job, req, greatest, windows, why)
    account = {"read": 0, "filtered": 0, "folded": 0, "closed_before": 0}

    # Every record of a window the savepoint's watermark has not closed was
    # folded in, whatever order it was read in.
    for key in [k for k in windows if wsp is not None and k[1] + late <= wsp]:
        del windows[key]
    for p in parts:
        for r in log.records(p, req.history_from[p], req.savepoint[p]):
            ev = _event(job, r)
            account["read"] += 1
            greatest[p] = ev.ts_ms if greatest[p] is None else max(greatest[p], ev.ts_ms)
            if ev.key is None:
                account["filtered"] += 1
                continue
            end = ev.ts_ms - ev.ts_ms % size + size
            if wsp is not None and end + late <= wsp:
                account["closed_before"] += 1
                continue
            _fold(job, windows, ev, end, "%d@%d" % (p, r.offset))
            account["folded"] += 1
    _settle(job, windows, "the savepoint")
    return windows, greatest, why, account


def _log_identity(log):
    return (log.cluster_id, log.topic, log.topic_id)


def state_at(job, request_path):
    """The reference's own state at the request's savepoint positions, as a
    WindowState: what a later check starts from when its log begins there."""
    req = _Request(request_path)
    if job.kind != "windows":
        raise ContractError("a record-wise job holds no state between records: a later check "
                            "needs only a log from its savepoint's positions, and no reference "
                            "state")
    windows, greatest, why, _ = _history(job, req)
    if why:
        raise ContractError("the state at these positions is not established: " + "; ".join(why))
    held = []
    for (key, end), f in _sorted(windows):
        w = _Window(tuple(key), end - job.size_ms, end, f.rows)
        for a in _sums(job):
            t = f.sums.get(a.output)
            if t is None or not t.count:
                continue
            if t.overflowed:
                raise ContractError(
                    "SUM %s has overflowed %d digits in the window ending %d by these positions, "
                    "and a reference state carries totals, not an overflow: keep the log from "
                    "the job's start instead" % (a.output, DECIMAL_DIGITS, end))
            w.sums[a.output] = (t.total if _scale(a) is None
                                else Decimal(exact.text(t.total, _scale(a))))
        w.undetermined = f.undetermined
        held.append(w)
    scope = json.dumps(req.scope(), sort_keys=True, separators=(",", ":")).encode("utf-8")
    return WindowState(
        checkpoint=0, watermark_ms=req.watermark, positions=dict(req.savepoint),
        greatest=dict(greatest), windows=held, logs=(_log_identity(req.log),),
        semantics=job.rules.semantics(),
        aggregates=[(a.output, a.function) for a in job.aggregates],
        scope_sha256=hashlib.sha256(scope).hexdigest())


def _windows(job, req):
    log, parts = req.log, req.log.partitions
    size, lag, late = job.size_ms, job.lag_ms, job.allowed_lateness_ms
    wsp = req.watermark
    windows, greatest, why, account = _history(job, req)
    at_savepoint = {k: w.copy() for k, w in windows.items()}
    greatest_sp = dict(greatest)
    bound_sp = _bound(greatest_sp, parts, req.parallelism, lag)
    savepoint = {
        "established": not why, "why": "; ".join(why),
        "positions": {str(p): o for p, o in sorted(req.savepoint.items())},
        "greatest_ms": {str(p): g for p, g in sorted(greatest_sp.items())},
        "source_bound_ms": bound_sp, "watermark_ms": wsp,
        "windows": [_logical(job, k[0], k[1], w) for k, w in _sorted(at_savepoint)],
        "undetermined": [_logical(job, k[0], k[1], w) for k, w in _sorted(at_savepoint)
                         if w.undetermined],
        "records": account}

    # The continuation. First where the watermark ends, then each record.
    events, delivered = {}, set()
    for p in parts:
        events[p] = [(r, _event(job, r)) for r in log.records(p, req.savepoint[p], req.to[p])]
        for _, ev in events[p]:
            greatest[p] = ev.ts_ms if greatest[p] is None else max(greatest[p], ev.ts_ms)
        if events[p]:
            delivered.add(p)
    announced = _bound(greatest, parts, req.parallelism, lag, delivered)
    if wsp is None:
        wend = announced
    else:
        wend = wsp if announced is None else max(wsp, announced)
    cont = {"read": 0, "filtered": 0, "folded": 0, "dropped_late": 0, "undetermined": 0}
    fed = set()
    for p in parts:
        before = greatest_sp[p]
        for r, ev in events[p]:
            cont["read"] += 1
            earlier, before = before, (ev.ts_ms if before is None else max(before, ev.ts_ms))
            if ev.key is None:
                cont["filtered"] += 1
                continue
            end = ev.ts_ms - ev.ts_ms % size + size
            if wsp is not None and end + late <= wsp:
                cont["dropped_late"] += 1
                continue
            # The most the watermark can have been when the record arrived.
            most = None
            if earlier is not None and wend is not None:
                most = min(earlier - lag, wend)
                if wsp is not None:
                    most = max(most, wsp)
            where = "%d@%d" % (p, r.offset)
            w = _fold(job, windows, ev, end, where)
            if most is None or end + late > most:
                cont["folded"] += 1
                fed.add(ev.key)
            else:
                cont["undetermined"] += 1
                if w.undetermined is None:
                    w.undetermined = (
                        "the record at %s (event time %d) arrived when the watermark was "
                        "between %s and %d; its window closes at %d, so whether it was folded "
                        "in or dropped as late depends on the order the partitions were read in"
                        % (where, ev.ts_ms, wsp, most, end + late))
    _settle(job, windows, "the continuation's end")
    # A source's position is the offset after the last record it delivered:
    # where no record of the continuation is on a partition, the savepoint's.
    positions = {p: (events[p][-1][0].offset + 1 if events[p] else req.savepoint[p])
                 for p in parts}
    # Where the watermark's end depends on a partition's restored progress.
    # A job that restored without it would know the partition only by what it
    # delivers afterwards: its greatest event time since, or, for one that
    # delivers nothing, no progress at all, and a subtask announces no
    # watermark while a partition it reads has none. The end is worked out
    # again that way for each partition. Where it comes out the same, nothing
    # the continuation produces depends on that progress: the partition's own
    # records supersede it, or the partition is quiet and the watermark stays
    # where the savepoint left it either way.
    progress = {"decisive": [], "superseded": [], "idle": []}
    for p in parts:
        if greatest_sp[p] is None:
            continue
        since = [ev.ts_ms for _, ev in events[p]]
        other = dict(greatest)
        other[p] = max(since) if since else None
        again = _bound(other, parts, req.parallelism, lag, delivered)
        again = wsp if again is None else again if wsp is None else max(wsp, again)
        progress["decisive" if again != wend else "superseded" if since else "idle"].append(p)
    coverage = {"fed": fed, "at_savepoint": at_savepoint, "progress": progress}
    return savepoint, windows, greatest, wend, cont, positions, coverage


def _row(job, key, end, fold):
    row = dict(zip(job.key, key))
    row[job.start], row[job.end] = end - job.size_ms, end
    for a in job.aggregates:
        row[a.output] = (fold.rows if a.function == "count"
                         else _sum_value(a, fold.sums.get(a.output)))
    return row


def _cells(row, columns, types):
    return [canonical.cell(row[name], types[name]) for name, _ in columns]


def _check_columns(produced, columns, what):
    names = [c[0] for c in columns]
    if sorted(names) != sorted(produced):
        raise ContractError("%s produces the columns %s, and the destination has %s"
                            % (what, sorted(produced), sorted(names)))
    try:
        return {name: canonical.ColumnType(spelling) for name, spelling in columns}
    except canonical.CellError as e:
        raise ContractError(str(e)) from e


def _unexercised(job, coverage, final_open, closed, unstated):
    """The windows open at the savepoint that nothing the continuation
    produces shows a restored job to hold. A job that kept a group's stored
    windows without holding them would store the same until something made it
    write the group again, so a window is put to use only where a comparison
    would then differ:

    * one that closes, where its row is stated: a job without it writes no
      such row. A row left out, as undetermined or as one the destination
      cannot hold, is compared with nothing;
    * one still open at the end and not left out there, where the job writes
      its group again from what it holds (a record is added to the group) or
      another window of the group closes, which a job without the group
      would leave stored.

    A window the savepoint itself leaves undetermined is the savepoint
    check's to report, not this one's."""
    at_savepoint, fed = coverage["at_savepoint"], coverage["fed"]
    closing = {}
    for key, end in at_savepoint:
        if (key, end) in closed:
            closing.setdefault(key, set()).add(end)
    out = []
    for (key, end), w in _sorted(at_savepoint):
        if w.undetermined:
            continue
        if (key, end) in closed:
            used = (key, end) not in unstated
        else:
            used = (not final_open[(key, end)].undetermined
                    and (key in fed or bool(closing.get(key, set()) - {end})))
        if not used:
            out.append(_logical(job, key, end, w))
    return out


def _compute_windows(job, req):
    savepoint, windows, greatest, wend, cont, positions, coverage = _windows(job, req)
    late = job.allowed_lateness_ms
    result = {"savepoint": savepoint}
    final_open = {k: w for k, w in windows.items() if wend is None or k[1] + late > wend}
    closed = {k: w for k, w in windows.items() if k not in final_open}
    unstated = {k for k, w in closed.items() if w.undetermined}
    final = {"positions": {str(p): o for p, o in sorted(positions.items())},
             "greatest_ms": {str(p): g for p, g in sorted(greatest.items())},
             "watermark_ms": wend,
             "windows": [_logical(job, k[0], k[1], w) for k, w in _sorted(final_open)],
             "left_out": [{"window": _logical(job, k[0], k[1], w), "why": w.undetermined}
                          for k, w in _sorted(final_open) if w.undetermined],
             "unexercised": {"windows": _unexercised(job, coverage, final_open, closed, unstated)},
             "progress": coverage["progress"]}
    result["final"] = final
    if req.columns is None:
        return result
    identity = list(job.key) + [job.start, job.end]
    produced = identity + [a.output for a in job.aggregates]
    types = _check_columns(produced, req.columns, "the reference")
    rows, left_out = [], []
    for (key, end), w in _sorted(closed):
        row = _row(job, key, end, w)
        try:
            ident = [canonical.cell(row[n], types[n]) for n in identity]
        except canonical.CellError as e:
            raise ContractError("a window's identity cannot be held by the destination: %s" % e) from e
        if w.undetermined:
            left_out.append({"identity": ident, "status": "undetermined", "why": w.undetermined})
            continue
        try:
            rows.append(_cells(row, req.columns, types))
        except canonical.CellError as e:
            left_out.append({"identity": ident, "status": "unrepresentable", "why": str(e)})
            unstated.add((key, end))
    final["unexercised"] = {"windows": _unexercised(job, coverage, final_open, closed, unstated)}
    result["continuation"] = {"columns": [c[0] for c in req.columns], "identity": identity,
                              "rows": rows, "left_out": left_out, "records": cont}
    return result


def _compute_records(job, req):
    parts = req.log.partitions
    positions = dict(req.savepoint)
    result = {"savepoint": {"established": True, "why": "",
                            "positions": {str(p): o for p, o in sorted(req.savepoint.items())}},
              "final": {"positions": None}}
    types, rows, account = None, [], {"read": 0, "rows": 0}
    left_out = []
    for p in parts:
        for r in req.log.records(p, req.savepoint[p], req.to[p]):
            account["read"] += 1
            # A source's position is the offset after the last record it delivered.
            positions[p] = r.offset + 1
            if req.columns is None:
                continue
            for row in job.rows(r) or []:
                if not isinstance(row, dict):
                    raise ContractError("rows() gave %r for the record at %d@%d, not a "
                                        "{column: value}" % (row, p, r.offset))
                if types is None or sorted(row) != sorted(types):
                    types = _check_columns(list(row), req.columns, "the row for the record at "
                                           "%d@%d" % (p, r.offset))
                try:
                    rows.append(_cells(row, req.columns, types))
                    account["rows"] += 1
                except canonical.CellError as e:
                    left_out.append({"identity": ["%d@%d" % (p, r.offset)],
                                     "status": "unrepresentable", "why": str(e)})
    result["final"]["positions"] = {str(p): o for p, o in sorted(positions.items())}
    if req.columns is None:
        return result
    result["continuation"] = {"columns": [c[0] for c in req.columns], "identity": None,
                              "rows": rows, "left_out": left_out, "records": account}
    return result


def compute(job, request_path):
    """The result document for one request."""
    req = _Request(request_path)
    if req.kind != job.kind:
        raise ContractError("the check asks for a %s reference and this program computes %s: it "
                            "is not the reference for this job" % (req.kind, job.kind))
    body = _compute_windows(job, req) if job.kind == "windows" else _compute_records(job, req)
    return dict({"format": RESULT_FORMAT, "version": RESULT_VERSION, "kind": job.kind,
                 "implementation": {"name": job.name, "version": job.version, "library": LIBRARY},
                 "semantics": job.semantics(), "scope": req.scope()}, **body)


def main(job, argv=None):
    """`<program> <request.json> <result.json>`: exit 0 with the result
    written, 3 when the input is outside the contract (the reason on standard
    error, nothing written), 2 on bad usage. `<program> --state-at
    <request.json> <state.json>` writes the reference's own state at the
    request's savepoint positions instead, under the same exit statuses."""
    argv = list(sys.argv[1:] if argv is None else argv)
    state = argv[:1] == ["--state-at"]
    if state:
        argv = argv[1:]
    if len(argv) != 2:
        print("usage: <reference program> [--state-at] <request.json> <result.json>",
              file=sys.stderr)
        sys.exit(2)
    try:
        if state:
            st = state_at(job, argv[0])
            print("reference state: %s, sha256 %s" % (argv[1], st.save(argv[1])))
            sys.exit(0)
        doc = compute(job, argv[0])
    except (ContractError, StateError) as e:
        print("reference: %s" % e, file=sys.stderr)
        sys.exit(3)
    data = (json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
            ).encode("utf-8")
    tmp = "%s.tmp-%d" % (argv[1], os.getpid())
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, argv[1])
    print("reference: %s, sha256 %s" % (argv[1], hashlib.sha256(data).hexdigest()))
    sys.exit(0)
