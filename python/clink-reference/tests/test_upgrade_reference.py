"""The upgrade reference without a broker: the retained log's reader and
writer, exact arithmetic, the window rules over a savepoint and a
continuation (the watermark across partitions and subtasks, a restore, late
and undetermined records, exact sums), the reference's own state as a start,
record-wise jobs, and the program's exit statuses."""

import contextlib
import decimal
import hashlib
import io
import json
import os
import tempfile
import unittest
from decimal import Decimal

from clink_reference import canonical, exact, retained, upgrade
from clink_reference.kafka_range import Record

SIZE, LAG = 10_000, 2_000
I64_MAX = (1 << 63) - 1
COLUMNS = [["account", "String"], ["window_start", "Int64"], ["window_end", "Int64"],
           ["events", "Int64"], ["net", "Nullable(Int64)"]]


def value(**fields):
    return json.dumps(fields).encode()


def write_log(directory, partitions, starts=None, topic="payments", cluster="cluster-a",
              topic_id="topic-a"):
    """`partitions` is {partition: [value bytes]}; offsets count from the
    partition's start."""
    table = {}
    for p, values in partitions.items():
        start = (starts or {}).get(p, 0)
        table[p] = (start, start + len(values),
                    [Record(topic=topic, partition=p, offset=start + i, key=None, value=v,
                            timestamp_ms=None, headers=[]) for i, v in enumerate(values)])
    return retained.write(directory, topic, cluster, topic_id, table)


def event(record):
    v = upgrade.json_value(record)
    if v.get("skip"):
        return upgrade.Event(ts_ms=v["ts"])
    return upgrade.Event(ts_ms=v["ts"], key=(v["account"],), values={"net": v.get("net")})


def windows_job(lateness=0, scale=None, **kw):
    return upgrade.Windows(size_ms=SIZE, lag_ms=LAG, key=("account",),
                           aggregates=(upgrade.Count("events"), upgrade.Sum("net", scale=scale)),
                           allowed_lateness_ms=lateness, **dict({"event": event}, **kw))


def decimal_event(record):
    v = upgrade.json_value(record)
    net = None if v["net"] is None else Decimal(v["net"])
    return upgrade.Event(ts_ms=v["ts"], key=(v["account"],), values={"net": net})


def decimal_job(scale, **kw):
    return windows_job(scale=scale, **dict({"event": decimal_event}, **kw))


def sums(section, name="windows"):
    """{account: the SUM's entry without its column}, of a section's windows."""
    out = {}
    for w in section[name]:
        for a in w["aggregates"]:
            if "count" not in a:
                out[w["key"]["account"]] = {k: v for k, v in a.items() if k != "column"}
    return out


class Case(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.addCleanup(self._tmp.cleanup)

    def request(self, log_dir, savepoint, to, watermark, parallelism=1, kind="windows",
                history=None, columns=COLUMNS, name="request.json", **changes):
        log = retained.load(log_dir)
        start = {str(p): log.ranges[p][0] for p in log.partitions}
        doc = {"format": upgrade.REQUEST_FORMAT, "version": upgrade.REQUEST_VERSION, "kind": kind,
               "log": log_dir, "log_sha256": log.sha256, "parallelism": parallelism,
               "savepoint": {"positions": {str(p): o for p, o in savepoint.items()},
                             "watermark_ms": watermark},
               "to": {str(p): o for p, o in to.items()},
               "history": history or {"mode": "from-job-start", "from": start},
               "destination": None if columns is None else {"columns": columns}}
        doc.update(changes)
        path = os.path.join(self.dir, name)
        with open(path, "w") as f:
            json.dump(doc, f)
        return path

    def log(self, partitions, name="log", **kw):
        d = os.path.join(self.dir, name)
        write_log(d, partitions, **kw)
        return d


def rows(doc):
    return sorted(tuple(r) for r in doc["continuation"]["rows"])


def open_windows(section):
    return {(w["key"]["account"], w["start"]): {a["column"]: a.get("count", a.get("sum"))
                                                for a in w["aggregates"]}
            for w in section["windows"]}


class TestExact(unittest.TestCase):
    def test_a_sum_keeps_every_digit_the_default_context_would_round(self):
        a = Decimal("1234567890123456789012345678901234.5678")
        b = Decimal("0.0001")
        with decimal.localcontext() as ctx:
            ctx.prec = 28
            self.assertNotEqual(a + b, Decimal("1234567890123456789012345678901234.5679"))
            self.assertEqual(exact.add(a, b), Decimal("1234567890123456789012345678901234.5679"))
        self.assertEqual(exact.add(exact.add(a, b), exact.negate(a)), b)

    def test_negation_is_exact_where_unary_minus_rounds(self):
        a = Decimal("1234567890123456789012345678901234.5678")
        self.assertNotEqual(-a, a.copy_negate())                    # 28 digits, silently
        self.assertEqual(exact.negate(a), a.copy_negate())
        self.assertEqual(upgrade.add(upgrade.negate(a), a), 0)
        self.assertEqual(exact.negate(7), -7)

    def test_two_whole_numbers_stay_whole(self):
        self.assertEqual(exact.add(I64_MAX, 1), I64_MAX + 1)
        self.assertIsInstance(exact.add(1, 2), int)

    def test_unscaled_is_the_integer_or_none(self):
        self.assertEqual(exact.unscaled(Decimal("12.34"), 2), 1234)
        self.assertEqual(exact.unscaled(Decimal("12.340"), 2), 1234)
        self.assertIsNone(exact.unscaled(Decimal("12.345"), 2))

    def test_a_38_digit_cell_is_exact_under_any_context(self):
        top = Decimal("9999999999999999999999999999999999.9999")
        with decimal.localcontext() as ctx:
            ctx.prec = 28
            self.assertEqual(canonical.cell(top, "Decimal(38, 4)"), "D" + "9" * 38 + "@4")
            with self.assertRaises(canonical.CellError):
                canonical.cell(top + Decimal("1"), "Decimal(38, 4)")


class TestRetainedLog(Case):
    def test_a_log_reads_back_as_it_was_written(self):
        d = self.log({0: [value(a=1), value(a=2)], 1: [b"\x00\xff not json"]}, starts={1: 40})
        log = retained.load(d)
        self.assertEqual(log.partitions, [0, 1])
        self.assertEqual(log.ranges, {0: (0, 2), 1: (40, 41)})
        self.assertEqual([r.value for r in log.records(0)], [value(a=1), value(a=2)])
        self.assertEqual([(r.offset, r.value) for r in log.records(1)], [(40, b"\x00\xff not json")])
        self.assertEqual([r.offset for r in log.records(0, 1, 2)], [1])
        with open(os.path.join(d, "log.json"), "rb") as f:
            self.assertEqual(log.sha256, hashlib.sha256(f.read()).hexdigest())

    def test_a_changed_partition_file_is_refused(self):
        d = self.log({0: [value(a=1), value(a=2)]})
        path = os.path.join(d, "partition-0.jsonl")
        with open(path, "rb") as f:
            data = f.read()
        for changed in (data[:-5], data.replace(b"o\":1", b"o\":7"), data + data):
            with open(path, "wb") as f:
                f.write(changed)
            with self.assertRaisesRegex(retained.LogError, "not the file the index records"):
                retained.load(d)

    def test_an_offset_outside_its_range_or_out_of_order_is_refused_at_writing(self):
        rec = lambda o: Record(topic="t", partition=0, offset=o, key=None, value=b"x",  # noqa: E731
                               timestamp_ms=None, headers=[])
        for records in ([rec(1), rec(0)], [rec(0), rec(0)], [rec(5)]):
            with self.assertRaises(retained.LogError):
                retained.write(os.path.join(self.dir, "w"), "t", "c", "i", {0: (0, 2, records)})

    def test_another_version_or_a_missing_partition_is_refused(self):
        d = self.log({0: [value(a=1)], 1: [value(a=2)]})
        index = os.path.join(d, "log.json")
        with open(index) as f:
            doc = json.load(f)
        for mutate, needle in ((lambda x: x.update(version=2), "not a clink-retained-log"),
                               (lambda x: x.update(partitions=x["partitions"][1:]),
                                "every partition from 0"),
                               (lambda x: x["partitions"][0].update(records=9), "holds 1 records")):
            changed = json.loads(json.dumps(doc))
            mutate(changed)
            with open(index, "w") as f:
                json.dump(changed, f)
            with self.assertRaisesRegex(retained.LogError, needle):
                retained.load(d)

    def test_a_gap_in_the_offsets_is_kept_as_one(self):
        # Offsets a transaction marker or a compaction left out are simply absent.
        d = os.path.join(self.dir, "gap")
        recs = [Record(topic="t", partition=0, offset=o, key=None, value=b"x", timestamp_ms=5,
                       headers=[("h", b"\x01")]) for o in (3, 5, 6)]
        retained.write(d, "t", "c", "i", {0: (3, 8, recs)})
        log = retained.load(d)
        self.assertEqual([r.offset for r in log.records(0)], [3, 5, 6])
        self.assertEqual(log.ranges[0], (3, 8))
        self.assertEqual(list(log.records(0))[0].headers, [("h", b"\x01")])
        self.assertEqual(list(log.records(0))[0].timestamp_ms, 5)


class TestWindows(Case):
    def test_windows_close_as_the_watermark_passes_their_end(self):
        d = self.log({0: [value(ts=1_000, account="a", net=5), value(ts=9_999, account="a", net=7),
                          value(ts=10_000, account="b", net=1),
                          value(ts=23_000, account="a", net=2)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 3}, {0: 4}, watermark=8_000))
        sp = doc["savepoint"]
        self.assertTrue(sp["established"])
        self.assertEqual(sp["source_bound_ms"], 8_000)
        self.assertEqual(open_windows(sp), {("a", 0): {"events": 2, "net": "12"},
                                            ("b", 10_000): {"events": 1, "net": "1"}})
        self.assertEqual(doc["final"]["watermark_ms"], 21_000)
        self.assertEqual(rows(doc), [("Sa", "I0", "I10000", "I2", "I12"),
                                     ("Sb", "I10000", "I20000", "I1", "I1")])
        self.assertEqual(open_windows(doc["final"]), {("a", 20_000): {"events": 1, "net": "2"}})
        self.assertEqual(doc["continuation"]["left_out"], [])
        self.assertEqual(doc["scope"]["log_sha256"], retained.load(d).sha256)

    def test_a_record_exactly_on_a_bound_belongs_to_the_window_it_starts(self):
        d = self.log({0: [value(ts=9_999, account="a", net=1), value(ts=10_000, account="a", net=1),
                          value(ts=19_999, account="a", net=1), value(ts=20_000, account="a", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 4}, {0: 4}, watermark=18_000))
        self.assertEqual(open_windows(doc["savepoint"]),
                         {("a", 10_000): {"events": 2, "net": "2"},
                          ("a", 20_000): {"events": 1, "net": "1"}})

    def test_the_watermark_exactly_at_a_windows_end_closes_it_and_one_short_does_not(self):
        base = [value(ts=5_000, account="a", net=1)]
        for last, closed in ((11_999, False), (12_000, True)):
            d = self.log({0: base + [value(ts=last, account="z", net=1)]}, name="log-%d" % last)
            doc = upgrade.compute(windows_job(), self.request(d, {0: 1}, {0: 2}, watermark=3_000,
                                                              name="r-%d.json" % last))
            self.assertEqual(doc["final"]["watermark_ms"], last - LAG)
            self.assertEqual(("Sa", "I0", "I10000", "I1", "I1") in rows(doc), closed)

    def test_the_watermark_is_the_least_over_the_subtasks_that_own_a_partition(self):
        # Parallelism 3 over two partitions: subtask 2 owns none and holds nothing back.
        d = self.log({0: [value(ts=30_000, account="a", net=1)],
                      1: [value(ts=14_000, account="b", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 1, 1: 1}, {0: 1, 1: 1},
                                                          watermark=12_000, parallelism=3))
        self.assertEqual(doc["savepoint"]["source_bound_ms"], 12_000)
        self.assertEqual(doc["savepoint"]["greatest_ms"], {"0": 30_000, "1": 14_000})

    def test_a_partition_that_has_delivered_nothing_holds_the_watermark(self):
        d = self.log({0: [value(ts=30_000, account="a", net=1)], 1: []})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 1, 1: 0}, {0: 1, 1: 0},
                                                          watermark=None, parallelism=2))
        self.assertIsNone(doc["savepoint"]["source_bound_ms"])
        self.assertIsNone(doc["final"]["watermark_ms"])
        self.assertEqual(rows(doc), [])

    def test_a_filtered_record_still_advances_the_watermark(self):
        d = self.log({0: [value(ts=1_000, account="a", net=1), value(ts=13_000, skip=True)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 1}, {0: 2}, watermark=None))
        self.assertEqual(doc["final"]["watermark_ms"], 11_000)
        self.assertEqual(rows(doc), [("Sa", "I0", "I10000", "I1", "I1")])
        self.assertEqual(doc["continuation"]["records"]["filtered"], 1)

    def test_after_a_restore_the_watermark_stays_until_every_owning_subtask_delivers(self):
        # Two subtasks, a partition each. Only partition 0 delivers after the savepoint.
        d = self.log({0: [value(ts=5_000, account="a", net=1), value(ts=40_000, account="a", net=1)],
                      1: [value(ts=6_000, account="b", net=1)]})
        quiet = upgrade.compute(windows_job(), self.request(
            d, {0: 1, 1: 1}, {0: 2, 1: 1}, watermark=3_000, parallelism=2))
        self.assertEqual(quiet["final"]["watermark_ms"], 3_000)
        self.assertEqual(rows(quiet), [])
        self.assertEqual(len(quiet["final"]["windows"]), 3)

    def test_a_record_for_a_window_closed_at_the_savepoint_is_dropped(self):
        d = self.log({0: [value(ts=14_000, account="a", net=1), value(ts=5_000, account="a", net=9),
                          value(ts=33_000, account="a", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 1}, {0: 3}, watermark=12_000))
        self.assertEqual(doc["continuation"]["records"]["dropped_late"], 1)
        self.assertEqual(rows(doc), [("Sa", "I10000", "I20000", "I1", "I1")])

    def test_a_history_record_of_a_window_closed_at_the_savepoint_is_not_part_of_the_state(self):
        d = self.log({0: [value(ts=1_000, account="a", net=1), value(ts=14_000, account="a", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 2}, {0: 2}, watermark=12_000))
        self.assertEqual(open_windows(doc["savepoint"]), {("a", 10_000): {"events": 1, "net": "1"}})
        self.assertEqual(doc["savepoint"]["records"]["closed_before"], 1)

    def test_allowed_lateness_keeps_a_window_open_past_its_end(self):
        d = self.log({0: [value(ts=1_000, account="a", net=1), value(ts=13_000, account="b", net=1),
                          value(ts=2_000, account="a", net=4), value(ts=14_600, account="b", net=1)]})
        job = windows_job(lateness=1_500)
        # At the savepoint the watermark, 11 000, is past the first window's end and inside
        # its lateness: the window is open, and the late record that follows is counted.
        doc = upgrade.compute(job, self.request(d, {0: 2}, {0: 4}, watermark=11_000))
        self.assertIn(("a", 0), open_windows(doc["savepoint"]))
        self.assertEqual(doc["final"]["watermark_ms"], 12_600)
        self.assertEqual(rows(doc), [("Sa", "I0", "I10000", "I2", "I5")])
        # Without the lateness the same log drops it.
        none = upgrade.compute(windows_job(), self.request(d, {0: 2}, {0: 4}, watermark=11_000,
                                                           name="r2.json"))
        self.assertNotIn(("a", 0), open_windows(none["savepoint"]))
        self.assertEqual(none["continuation"]["records"]["dropped_late"], 1)

    def test_a_record_whose_fate_depends_on_the_read_order_leaves_its_window_out(self):
        # One subtask reads both partitions. Partition 0 runs past the second window's end
        # by more than the lag, then delivers a record for it: whether the watermark had
        # passed that end by then depends on how far partition 1 had been read.
        d = self.log({0: [value(ts=21_000, account="a", net=1), value(ts=33_500, account="a", net=1),
                          value(ts=25_000, account="a", net=8), value(ts=44_000, account="a", net=1)],
                      1: [value(ts=19_000, account="b", net=1), value(ts=19_800, account="b", net=2),
                          value(ts=42_500, account="b", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 1, 1: 1}, {0: 4, 1: 3},
                                                          watermark=17_000))
        cont = doc["continuation"]
        self.assertEqual(doc["final"]["watermark_ms"], 40_500)
        self.assertEqual(cont["records"]["undetermined"], 1)
        self.assertEqual([x["identity"] for x in cont["left_out"]], [["Sa", "I20000", "I30000"]])
        self.assertEqual(cont["left_out"][0]["status"], "undetermined")
        self.assertIn("0@2", cont["left_out"][0]["why"])
        # The window beside it is decided: the record at 19 800 was at most 17 000 behind.
        self.assertEqual(rows(doc), [("Sa", "I30000", "I40000", "I1", "I1"),
                                     ("Sb", "I10000", "I20000", "I2", "I3")])

    def test_sums_are_exact_to_the_last_of_38_digits(self):
        columns = [["account", "String"], ["window_start", "Int64"], ["window_end", "Int64"],
                   ["events", "Int64"], ["net", "Nullable(Decimal(38, 4))"]]
        d = self.log({0: [
            value(ts=1_000, account="top", net="5000000000000000000000000000000000.0000"),
            value(ts=1_100, account="top", net="4999999999999999999999999999999999.9999"),
            value(ts=1_200, account="none", net=None),
            value(ts=1_300, account="one", net=None), value(ts=1_400, account="one", net="0.5"),
            value(ts=1_500, account="whole", net="7"),
            value(ts=13_000, account="z", net="1")]})
        doc = upgrade.compute(decimal_job(4), self.request(d, {0: 3}, {0: 7}, watermark=None,
                                                           columns=columns))
        got = {r[0]: r[3:] for r in rows(doc)}
        self.assertEqual(got["Stop"], ("I2", "D" + "9" * 38 + "@4"))
        self.assertEqual(got["Snone"], ("I1", "N"))
        self.assertEqual(got["Sone"], ("I2", "D5000@4"))
        self.assertEqual(got["Swhole"], ("I1", "D70000@4"))
        # The state says each total digit for digit, and no value where none was added.
        self.assertEqual(sums(doc["savepoint"]), {
            "top": {"sum": "9999999999999999999999999999999999.9999"}, "none": {"sum": None}})

    def test_a_sum_of_whole_numbers_keeps_its_total_and_reads_null_outside_bigint(self):
        d = self.log({0: [value(ts=1_000, account="i", net=I64_MAX), value(ts=1_100, account="i", net=1),
                          value(ts=1_200, account="j", net=I64_MAX - 1),
                          value(ts=1_300, account="j", net=1),
                          value(ts=1_400, account="k", net=I64_MAX), value(ts=1_500, account="k", net=7),
                          value(ts=1_600, account="k", net=-7),
                          value(ts=13_000, account="z", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 6}, {0: 8}, watermark=None))
        self.assertEqual({r[0]: r[4] for r in rows(doc)},
                         {"Si": "N", "Sj": "I%d" % I64_MAX, "Sk": "I%d" % I64_MAX})
        # At the savepoint k's total is past BIGINT: it is kept, and said to read NULL.
        self.assertEqual(sums(doc["savepoint"]), {
            "i": {"sum": str(I64_MAX + 1), "reads": "null"}, "j": {"sum": str(I64_MAX)},
            "k": {"sum": str(I64_MAX + 7), "reads": "null"}})

    def test_a_decimal_sum_past_38_digits_overflows_and_stays_null(self):
        columns = COLUMNS[:4] + [["net", "Nullable(Decimal(38, 0))"]]
        top = "9" * 38
        d = self.log({0: [value(ts=1_000, account="w", net=top), value(ts=1_100, account="w", net="1"),
                          value(ts=1_200, account="x", net=top),
                          value(ts=1_300, account="w", net="-5"),
                          value(ts=13_000, account="z", net="1")]})
        doc = upgrade.compute(decimal_job(0), self.request(d, {0: 3}, {0: 5}, watermark=None,
                                                           columns=columns))
        # w passed 38 digits before the savepoint. What is added after it brings the total
        # back within them, and the sum stays NULL: an overflow is not undone.
        self.assertEqual(sums(doc["savepoint"]), {"w": {"sum": None, "overflowed": True},
                                                  "x": {"sum": top}})
        self.assertEqual({r[0]: r[4] for r in rows(doc)}, {"Sw": "N", "Sx": "D%s@0" % top})
        self.assertEqual(doc["continuation"]["left_out"], [])
        # A state cannot carry an overflow, and says so instead of writing a total.
        with self.assertRaisesRegex(upgrade.ContractError, "has overflowed 38 digits"):
            upgrade.state_at(decimal_job(0), self.request(d, {0: 3}, {0: 5}, watermark=None,
                                                          columns=columns, name="state.json"))

    def test_a_total_some_order_takes_past_38_digits_is_undetermined(self):
        columns = COLUMNS[:4] + [["net", "Nullable(Decimal(38, 0))"]]
        top = "9" * 38
        # +top, -top, +top: within 38 digits in this order, past them if both tops come first.
        d = self.log({0: [value(ts=1_000, account="u", net=top), value(ts=1_100, account="u", net="-" + top),
                          value(ts=1_300, account="v", net="3")],
                      1: [value(ts=1_200, account="u", net=top), value(ts=13_000, account="z", net="1")],
                      })
        doc = upgrade.compute(decimal_job(0), self.request(d, {0: 0, 1: 0}, {0: 3, 1: 2},
                                                           watermark=None, columns=columns))
        final = doc["final"]
        self.assertEqual(sums(final), {"u": {"sum": None, "undetermined": True}, "v": {"sum": "3"},
                                       "z": {"sum": "1"}})
        self.assertEqual([x["window"]["key"] for x in final["left_out"]], [{"account": "u"}])
        self.assertIn("SUM net", final["left_out"][0]["why"])
        self.assertIn("the order the partitions were read in decides it", final["left_out"][0]["why"])
        # Where every value so far is in and none could have passed them, the total is exact
        # again from there: the same values split by a savepoint after the second are decided.
        doc = upgrade.compute(decimal_job(0), self.request(d, {0: 2, 1: 0}, {0: 3, 1: 2},
                                                           watermark=None, columns=columns,
                                                           name="split.json"))
        self.assertEqual(sums(doc["savepoint"]), {"u": {"sum": "0"}})
        self.assertEqual(sums(doc["final"])["u"], {"sum": top})

    def test_a_sum_is_declared_and_a_value_outside_the_declaration_stops_the_reference(self):
        d = self.log({0: [value(ts=1_000, account="a", net="0.125")]})
        cases = ((windows_job(event=decimal_event), "declare the scale"),
                 (decimal_job(2), "more than the 2 decimal place"))
        for i, (job, needle) in enumerate(cases):
            with self.assertRaisesRegex(upgrade.ContractError, needle):
                upgrade.compute(job, self.request(d, {0: 1}, {0: 1}, watermark=None,
                                                  name="r-%d.json" % i))
        # 38 digits in all: at scale 37 a DECIMAL holds less than ten.
        d3 = self.log({0: [value(ts=1_000, account="a", net="9.5"),
                           value(ts=1_100, account="a", net="10")]}, name="log3")
        doc = upgrade.compute(decimal_job(37), self.request(d3, {0: 1}, {0: 1}, watermark=None,
                                                            name="fits.json"))
        self.assertEqual(sums(doc["savepoint"]), {"a": {"sum": "9.5" + "0" * 36}})
        with self.assertRaisesRegex(upgrade.ContractError, "does not hold"):
            upgrade.compute(decimal_job(37), self.request(d3, {0: 2}, {0: 2}, watermark=None,
                                                          name="wide-decimal.json"))
        d2 = self.log({0: [value(ts=1_000, account="a", net=I64_MAX + 1)]}, name="log2")
        with self.assertRaisesRegex(upgrade.ContractError, "outside BIGINT"):
            upgrade.compute(windows_job(), self.request(d2, {0: 1}, {0: 1}, watermark=None,
                                                        name="wide.json"))
        for bad in (-1, 39, 1.5, True, "2"):
            with self.assertRaisesRegex(ValueError, "declares the scale"):
                windows_job(scale=bad)

    def test_a_sum_the_column_cannot_hold_is_left_out_never_rounded(self):
        columns = COLUMNS[:4] + [["net", "Nullable(Decimal(38, 2))"]]
        d = self.log({0: [value(ts=1_000, account="a", net="0.125"),
                          value(ts=13_000, account="z", net="1")]})
        doc = upgrade.compute(decimal_job(3), self.request(d, {0: 0}, {0: 2}, watermark=None,
                                                           columns=columns))
        self.assertEqual(rows(doc), [])
        self.assertEqual([(x["identity"], x["status"]) for x in doc["continuation"]["left_out"]],
                         [(["Sa", "I0", "I10000"], "unrepresentable")])

    def test_a_group_the_continuation_neither_adds_to_nor_closes_is_named(self):
        def idle(doc):
            return sorted(w["key"]["account"] for w in doc["final"]["unexercised"]["windows"])

        d = self.log({0: [value(ts=1_000, account="a", net=1), value(ts=2_000, account="b", net=1),
                          value(ts=3_000, account="c", net=1), value(ts=11_000, account="c", net=1),
                          value(ts=4_000, account="a", net=1),            # adds to a
                          value(ts=12_500, account="z", net=1)]})         # closes [0, 10 000)
        # Up to the record for a: b and c are open as they were stored, a was added to.
        doc = upgrade.compute(windows_job(), self.request(d, {0: 4}, {0: 5}, watermark=None))
        self.assertEqual(idle(doc), ["b", "c", "c"])
        self.assertEqual(rows(doc), [])
        # To the end: the first window of each closes. Every group had one, so each was
        # either written out or would have been missed, c's later window with it.
        doc = upgrade.compute(windows_job(), self.request(d, {0: 4}, {0: 6}, watermark=None,
                                                          name="closed.json"))
        self.assertEqual(idle(doc), [])
        self.assertEqual(len(rows(doc)), 3)
        # A record that is filtered out adds to nothing.
        d2 = self.log({0: [value(ts=1_000, account="a", net=1),
                           value(ts=2_000, account="a", skip=True)]}, name="skipped")
        doc = upgrade.compute(windows_job(), self.request(d2, {0: 1}, {0: 2}, watermark=None,
                                                          name="skipped.json"))
        self.assertEqual(idle(doc), ["a"])

    def test_a_window_whose_only_use_is_a_row_left_out_is_named(self):
        def idle(doc):
            return sorted((w["key"]["account"], w["start"]) for w in doc["final"]["unexercised"]["windows"])

        # Group a holds [10 000, 20 000) at the savepoint. Partition 0 runs ahead for another
        # group, then delivers a record for a's window that may have come too late: the window
        # closes with a row the evidence does not decide, and nothing else is done with a.
        d = self.log({0: [value(ts=11_000, account="a", net=1), value(ts=11_200, account="a", net=1),
                          value(ts=43_500, account="z", net=1), value(ts=12_000, account="a", net=1)],
                      1: [value(ts=11_100, account="y", skip=True), value(ts=50_000, account="z", net=1)]})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 2, 1: 1}, {0: 4, 1: 2},
                                                          watermark=9_000, columns=COLUMNS))
        self.assertEqual(doc["final"]["watermark_ms"], 41_500)
        self.assertEqual([x["status"] for x in doc["continuation"]["left_out"]], ["undetermined"])
        self.assertEqual(idle(doc), [("a", 10_000)])
        # The same window closing with a row that is stated is put to use.
        d2 = self.log({0: [value(ts=11_000, account="a", net=1), value(ts=11_200, account="a", net=1),
                           value(ts=43_500, account="z", net=1)],
                       1: [value(ts=11_100, account="y", skip=True), value(ts=50_000, account="z", net=1)]},
                      name="stated")
        doc = upgrade.compute(windows_job(), self.request(d2, {0: 2, 1: 1}, {0: 3, 1: 2},
                                                          watermark=9_000, columns=COLUMNS,
                                                          name="stated.json"))
        self.assertEqual(doc["continuation"]["left_out"], [])
        self.assertEqual(idle(doc), [])
        # A window still open is put to use by another window of its group closing, and is
        # not by its group being added to where it is itself left out at the end.
        d3 = self.log({0: [value(ts=11_000, account="a", net=1), value(ts=21_000, account="a", net=1),
                           value(ts=33_500, account="z", net=1)],
                       1: [value(ts=11_100, account="y", skip=True), value(ts=40_000, account="z", net=1)]},
                      name="another")
        doc = upgrade.compute(windows_job(), self.request(d3, {0: 2, 1: 1}, {0: 3, 1: 2},
                                                          watermark=9_000, columns=COLUMNS,
                                                          name="another.json"))
        self.assertEqual(doc["final"]["watermark_ms"], 31_500)
        self.assertEqual(idle(doc), [])

    def test_the_watermarks_end_says_which_restored_progress_it_depends_on(self):
        made = []

        def progress(history, continuation, watermark, parallelism=1):
            n = len(made)
            made.append(n)
            d = self.log({p: history[p] + continuation.get(p, []) for p in history},
                         name="log-%d" % n)
            doc = upgrade.compute(windows_job(), self.request(
                d, {p: len(v) for p, v in history.items()},
                {p: len(history[p]) + len(continuation.get(p, [])) for p in history},
                watermark=watermark, parallelism=parallelism, name="r-%d.json" % n))
            return doc["final"]["progress"], doc["final"]["watermark_ms"]

        def said(decisive=(), superseded=(), idle=()):
            return {"decisive": list(decisive), "superseded": list(superseded), "idle": list(idle)}

        history = {0: [value(ts=30_000, account="a", net=1)], 1: [value(ts=9_000, account="b", net=1)],
                   2: [value(ts=31_000, account="c", net=1)]}
        # One subtask reads all three, and the watermark stands at 7 000 by partition 1.
        # Partition 0 runs ahead and the others deliver nothing. The watermark stays at 7 000
        # with partition 1's progress, and it would stay there without it too: a subtask
        # announces nothing while a partition it reads has delivered nothing. Nothing here
        # depends on any restored progress.
        self.assertEqual(progress(history, {0: [value(ts=50_000, account="a", net=1)]}, 7_000),
                         (said(superseded=[0], idle=[1, 2]), 7_000))
        # Every partition goes on delivering newer records: all of it is superseded.
        after = {p: [value(ts=50_000 + p, account="z", net=1)] for p in history}
        self.assertEqual(progress(history, after, 7_000), (said(superseded=[0, 1, 2]), 48_000))
        # A quiet partition that was ahead: the others pass the savepoint's watermark and
        # the watermark follows them as far as the quiet one's restored progress allows.
        # Without that progress it would not move at all.
        ahead = {0: [value(ts=5_000, account="a", net=1)], 1: [value(ts=13_000, account="b", net=1)]}
        self.assertEqual(progress(ahead, {0: [value(ts=50_000, account="a", net=1)]}, 3_000),
                         (said(decisive=[1], superseded=[0]), 11_000))
        # A partition whose records since are all older than its restored progress, while
        # the other moves on: its restored progress is what the watermark follows.
        behind = {0: [value(ts=20_000, account="a", net=1)], 1: [value(ts=30_000, account="b", net=1)]}
        self.assertEqual(progress(behind, {0: [value(ts=12_000, account="a", net=1)],
                                           1: [value(ts=40_000, account="b", net=1)]}, 5_000),
                         (said(decisive=[0], superseded=[1]), 18_000))
        # Two subtasks: partition 1 is all subtask 1 reads. It delivers nothing, that subtask
        # announces no watermark after the restore, and the watermark stays either way.
        self.assertEqual(progress(history, {0: [value(ts=50_000, account="a", net=1)],
                                            2: [value(ts=50_000, account="c", net=1)]},
                                  7_000, parallelism=2), (said(superseded=[0, 2], idle=[1]), 7_000))
        # A partition that never delivered has no progress to restore, and is not listed.
        empty = {0: history[0], 1: [], 2: history[2]}
        self.assertEqual(progress(empty, {0: [value(ts=50_000, account="a", net=1)]}, None),
                         (said(superseded=[0], idle=[2]), None))

    def test_the_final_position_is_the_offset_after_the_last_record_read(self):
        def record(p, offset, **fields):
            return Record(topic="payments", partition=p, offset=offset, key=None,
                          value=value(**fields), timestamp_ms=None, headers=[])

        # Partition 0 ends in two offsets that hold no record (a transaction's marker, a
        # compacted record); partition 1 holds nothing after the savepoint.
        d = os.path.join(self.dir, "gaps")
        retained.write(d, "payments", "cluster-a", "topic-a", {
            0: (0, 6, [record(0, 0, ts=1_000, account="a", net=1),
                       record(0, 1, ts=2_000, account="a", net=1),
                       record(0, 3, ts=3_000, account="a", net=1)]),
            1: (0, 2, [record(1, 0, ts=1_000, account="b", net=1),
                       record(1, 1, ts=2_000, account="b", net=1)])})
        doc = upgrade.compute(windows_job(), self.request(d, {0: 1, 1: 2}, {0: 6, 1: 2},
                                                          watermark=None, parallelism=2))
        self.assertEqual(doc["savepoint"]["positions"], {"0": 1, "1": 2})
        self.assertEqual(doc["final"]["positions"], {"0": 4, "1": 2})
        self.assertEqual(doc["scope"]["to"], {"0": 6, "1": 2})

    def test_an_input_outside_the_contract_stops_the_reference(self):
        cases = ((value(ts=-1, account="a", net=1), "event time"),
                 (value(ts=1.5, account="a", net=1), "event time"),
                 (value(ts=1_000, account=[1], net=1), "key value"),
                 (b"not json", "not a JSON value"))
        for i, (bad, needle) in enumerate(cases):
            d = self.log({0: [bad]}, name="log-%d" % i)
            with self.assertRaisesRegex(upgrade.ContractError, needle):
                upgrade.compute(windows_job(), self.request(d, {0: 1}, {0: 1}, watermark=None,
                                                            name="r-%d.json" % i))

    def test_a_fraction_in_json_is_read_exactly_and_a_float_from_the_job_is_refused(self):
        columns = COLUMNS[:4] + [["net", "Nullable(Decimal(38, 3))"]]
        d = self.log({0: [value(ts=1_000, account="a", net=0.1), value(ts=1_100, account="a", net=0.2),
                          value(ts=13_000, account="z", net=1)]})
        doc = upgrade.compute(windows_job(scale=3), self.request(d, {0: 0}, {0: 3}, watermark=None,
                                                                 columns=columns))
        self.assertEqual(rows(doc), [("Sa", "I0", "I10000", "I2", "D300@3")])

        def lossy(record):
            v = json.loads(record.value)
            return upgrade.Event(ts_ms=v["ts"], key=(v["account"],), values={"net": float(v["net"])})

        job = upgrade.Windows(size_ms=SIZE, lag_ms=LAG, key=("account",),
                              aggregates=(upgrade.Count("events"), upgrade.Sum("net")), event=lossy)
        with self.assertRaisesRegex(upgrade.ContractError, "sums are exact"):
            upgrade.compute(job, self.request(d, {0: 0}, {0: 3}, watermark=None, columns=columns,
                                              name="lossy.json"))


class TestHistory(Case):
    def records(self):
        return {0: [value(ts=1_000, account="a", net=1), value(ts=12_000, account="a", net=2),
                    value(ts=14_500, account="b", net=3), value(ts=16_000, account="a", net=4),
                    value(ts=26_000, account="b", net=5), value(ts=36_000, account="a", net=6)],
                1: [value(ts=2_000, account="c", net=1), value(ts=13_000, account="c", net=2),
                    value(ts=17_000, account="c", net=3), value(ts=27_000, account="c", net=4),
                    value(ts=35_500, account="c", net=5)]}

    def test_without_history_the_savepoint_is_not_established(self):
        recs = self.records()
        d = self.log({p: v[3:] for p, v in recs.items()}, starts={0: 3, 1: 3})
        doc = upgrade.compute(windows_job(), self.request(
            d, {0: 4, 1: 4}, {0: 6, 1: 5}, watermark=14_000, parallelism=2,
            history={"mode": "none"}))
        self.assertFalse(doc["savepoint"]["established"])
        self.assertIn("no history before the savepoint", doc["savepoint"]["why"])

    def test_the_references_own_state_stands_in_for_the_history_before_it(self):
        recs = self.records()
        whole = self.log(recs, name="whole")
        job = windows_job()
        # The state at A, computed from the whole history.
        at_a = self.request(whole, {0: 3, 1: 2}, {0: 3, 1: 2}, watermark=10_500, parallelism=2,
                            name="a.json")
        state = upgrade.state_at(job, at_a)
        path = os.path.join(self.dir, "state.json")
        sha = state.save(path)
        self.assertEqual(state.positions, {0: 3, 1: 2})
        self.assertEqual(state.greatest, {0: 14_500, 1: 13_000})
        # The later savepoint B, from the whole history and from the state at A.
        full = upgrade.compute(job, self.request(whole, {0: 5, 1: 4}, {0: 6, 1: 5},
                                                 watermark=24_000, parallelism=2, name="full.json"))
        tail = self.log({0: recs[0][3:], 1: recs[1][2:]}, starts={0: 3, 1: 2}, name="tail")
        history = {"mode": "reference-state", "from": {"0": 3, "1": 2}, "state": path,
                   "state_sha256": sha}
        short = upgrade.compute(job, self.request(tail, {0: 5, 1: 4}, {0: 6, 1: 5},
                                                  watermark=24_000, parallelism=2,
                                                  history=history, name="short.json"))
        self.assertTrue(short["savepoint"]["established"])
        self.assertEqual(short["savepoint"]["windows"], full["savepoint"]["windows"])
        self.assertEqual(short["savepoint"]["greatest_ms"], full["savepoint"]["greatest_ms"])
        self.assertEqual(rows(short), rows(full))
        self.assertEqual(short["final"]["windows"], full["final"]["windows"])
        self.assertTrue(rows(full))

    def test_a_state_that_is_not_this_logs_start_is_refused(self):
        recs = self.records()
        whole = self.log(recs, name="whole")
        job = windows_job()
        state = upgrade.state_at(job, self.request(whole, {0: 3, 1: 2}, {0: 3, 1: 2},
                                                   watermark=10_500, parallelism=2, name="a.json"))
        path = os.path.join(self.dir, "state.json")
        sha = state.save(path)

        def check(log_dir, needle, sha256=sha, start=None, job=job, name="x"):
            history = {"mode": "reference-state", "from": start or {"0": 3, "1": 2}, "state": path,
                       "state_sha256": sha256}
            with self.assertRaisesRegex(upgrade.ContractError, needle):
                upgrade.compute(job, self.request(log_dir, {0: 5, 1: 4}, {0: 6, 1: 5},
                                                  watermark=24_000, parallelism=2, history=history,
                                                  name=name + ".json"))

        tail = {0: recs[0][3:], 1: recs[1][2:]}
        good = self.log(tail, starts={0: 3, 1: 2}, name="tail")
        check(good, "hashes to", sha256="0" * 64, name="hash")
        other = self.log(tail, starts={0: 3, 1: 2}, name="recreated", topic_id="topic-b")
        check(other, "created again under the name", name="recreated")
        foreign = self.log(tail, starts={0: 3, 1: 2}, name="foreign", cluster="cluster-b")
        check(foreign, "another cluster", name="foreign")
        later = self.log({0: recs[0][4:], 1: recs[1][2:]}, starts={0: 4, 1: 2}, name="later")
        check(later, "not where the retained log starts", start={"0": 4, "1": 2}, name="later")
        check(good, "other window rules", job=windows_job(lateness=500), name="rules")
        with self.assertRaisesRegex(upgrade.ContractError, "past the savepoint's"):
            history = {"mode": "reference-state", "from": {"0": 3, "1": 2}, "state": path,
                       "state_sha256": sha}
            upgrade.compute(job, self.request(good, {0: 5, 1: 4}, {0: 6, 1: 5}, watermark=9_000,
                                              parallelism=2, history=history, name="wm.json"))

    def test_a_state_carries_exact_totals_and_is_read_under_the_declaration_that_wrote_it(self):
        top, wide = "9" * 34 + ".9999", I64_MAX + 5
        recs = {0: [value(ts=1_000, account="d", net=top), value(ts=1_100, account="d", net="-0.0001"),
                    value(ts=2_000, account="d", net="0.0001"), value(ts=13_000, account="z", net="1")]}
        whole = self.log(recs, name="whole")
        job = decimal_job(4)
        state = upgrade.state_at(job, self.request(whole, {0: 2}, {0: 2}, watermark=None,
                                                   name="a.json"))
        path = os.path.join(self.dir, "state.json")
        sha = state.save(path)
        history = {"mode": "reference-state", "from": {"0": 2}, "state": path, "state_sha256": sha}
        tail = self.log({0: recs[0][2:]}, starts={0: 2}, name="tail")
        columns = COLUMNS[:4] + [["net", "Nullable(Decimal(38, 4))"]]
        short = upgrade.compute(job, self.request(tail, {0: 3}, {0: 4}, watermark=None,
                                                  history=history, columns=columns, name="short.json"))
        full = upgrade.compute(job, self.request(whole, {0: 3}, {0: 4}, watermark=None,
                                                 columns=columns, name="full.json"))
        # The state holds the total as it stood where every value before it was in, so what
        # follows is added to that: decided, where the whole history as one stretch is not
        # (its three values pass 38 digits if the first and the last are added together).
        self.assertEqual(sums(short["savepoint"]), {"d": {"sum": top}})
        self.assertEqual(sums(full["savepoint"]), {"d": {"sum": None, "undetermined": True}})
        self.assertEqual({r[0]: r[4] for r in rows(short)}, {"Sd": "D" + "9" * 38 + "@4"})
        self.assertEqual([x["status"] for x in full["continuation"]["left_out"]], ["undetermined"])
        # Read as a sum of whole numbers, or to fewer places, its total is not that sum's.
        for i, other in enumerate((windows_job(event=decimal_event), decimal_job(2))):
            with self.assertRaisesRegex(upgrade.ContractError, "another declaration of SUM net"):
                upgrade.compute(other, self.request(tail, {0: 3}, {0: 4}, watermark=None,
                                                    history=history, columns=columns,
                                                    name="other-%d.json" % i))
        # A total of whole numbers outside BIGINT is carried as it is, and comes back.
        ints = {0: [value(ts=1_000, account="i", net=I64_MAX), value(ts=1_100, account="i", net=5),
                    value(ts=2_000, account="i", net=-5), value(ts=13_000, account="z", net=1)]}
        whole = self.log(ints, name="ints")
        state = upgrade.state_at(windows_job(), self.request(whole, {0: 2}, {0: 2}, watermark=None,
                                                             name="b.json"))
        self.assertEqual([w.sums for w in state.windows], [{"net": wide}])
        path = os.path.join(self.dir, "ints.json")
        history = {"mode": "reference-state", "from": {"0": 2}, "state": path,
                   "state_sha256": state.save(path)}
        tail = self.log({0: ints[0][2:]}, starts={0: 2}, name="ints-tail")
        doc = upgrade.compute(windows_job(), self.request(tail, {0: 2}, {0: 4}, watermark=None,
                                                          history=history, name="ints-short.json"))
        self.assertEqual(sums(doc["savepoint"]), {"i": {"sum": str(wide), "reads": "null"}})
        self.assertEqual({r[0]: r[4] for r in rows(doc)}, {"Si": "I%d" % I64_MAX})

    def test_a_record_wise_job_has_no_state_to_write(self):
        d = self.log({0: [value(a=1)]})
        job = upgrade.Records(rows=lambda r: [])
        with self.assertRaisesRegex(upgrade.ContractError, "no state between records"):
            upgrade.state_at(job, self.request(d, {0: 1}, {0: 1}, watermark=None, kind="records"))


class TestRecords(Case):
    def job(self):
        def to_rows(record):
            v = upgrade.json_value(record)
            return [] if v.get("skip") else [{"id": v["id"], "label": v.get("label")}] * v.get("n", 1)
        return upgrade.Records(rows=to_rows)

    def test_each_record_after_the_savepoint_becomes_its_rows_duplicates_kept(self):
        d = self.log({0: [value(id=1), value(id=2, label="x", n=2), value(id=3, skip=True)],
                      1: [value(id=4, label="")]})
        cols = [["id", "Int64"], ["label", "Nullable(String)"]]
        doc = upgrade.compute(self.job(), self.request(d, {0: 1, 1: 0}, {0: 3, 1: 1},
                                                       watermark=None, kind="records", columns=cols))
        self.assertEqual(rows(doc), [("I2", "Sx"), ("I2", "Sx"), ("I4", "S")])
        self.assertEqual(doc["continuation"]["records"], {"read": 3, "rows": 3})
        self.assertIsNone(doc["continuation"]["identity"])

    def test_a_value_the_column_cannot_hold_is_left_out_with_its_record(self):
        d = self.log({0: [value(id=1 << 40), value(id=5)]})
        cols = [["id", "Int32"], ["label", "Nullable(String)"]]
        doc = upgrade.compute(self.job(), self.request(d, {0: 0}, {0: 2}, watermark=None,
                                                       kind="records", columns=cols))
        self.assertEqual(rows(doc), [("I5", "N")])
        self.assertEqual([(x["identity"], x["status"]) for x in doc["continuation"]["left_out"]],
                         [(["0@0"], "unrepresentable")])

    def test_rows_with_other_columns_than_the_destination_stop_the_reference(self):
        d = self.log({0: [value(id=1)]})
        with self.assertRaisesRegex(upgrade.ContractError, "produces the columns"):
            upgrade.compute(self.job(), self.request(d, {0: 0}, {0: 1}, watermark=None,
                                                     kind="records",
                                                     columns=[["id", "Int64"], ["other", "String"]]))


class TestRequest(Case):
    def test_a_log_that_is_not_the_one_named_is_refused(self):
        d = self.log({0: [value(ts=1, account="a", net=1)]})
        path = self.request(d, {0: 1}, {0: 1}, watermark=None, log_sha256="0" * 64)
        with self.assertRaisesRegex(upgrade.ContractError, "not the one the request names"):
            upgrade.compute(windows_job(), path)

    def test_positions_out_of_order_or_for_other_partitions_are_refused(self):
        d = self.log({0: [value(ts=1, account="a", net=1), value(ts=2, account="a", net=1)]})
        for savepoint, to, needle in (({0: 2}, {0: 1}, "not in order"), ({0: 1}, {0: 3}, "not in order"),
                                      ({0: 1, 1: 0}, {0: 2, 1: 0}, "name the partitions")):
            with self.assertRaisesRegex(upgrade.ContractError, needle):
                upgrade.compute(windows_job(), self.request(d, savepoint, to, watermark=None))

    def test_a_history_said_to_start_with_the_job_must_start_where_the_log_does(self):
        d = self.log({0: [value(ts=1, account="a", net=1)]}, starts={0: 7})
        path = self.request(d, {0: 8}, {0: 8}, watermark=None,
                            history={"mode": "from-job-start", "from": {"0": 8}})
        with self.assertRaisesRegex(upgrade.ContractError, "start with the job"):
            upgrade.compute(windows_job(), path)

    def test_another_kind_or_version_is_refused(self):
        d = self.log({0: [value(ts=1, account="a", net=1)]})
        with self.assertRaisesRegex(upgrade.ContractError, "not the reference for this job"):
            upgrade.compute(windows_job(), self.request(d, {0: 1}, {0: 1}, watermark=None,
                                                        kind="records"))
        with self.assertRaisesRegex(upgrade.ContractError, "version 1 document"):
            upgrade.compute(windows_job(), self.request(d, {0: 1}, {0: 1}, watermark=None, version=2))


class TestProgram(Case):
    def run_main(self, job, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            with self.assertRaises(SystemExit) as stop:
                upgrade.main(job, argv)
        return stop.exception.code, out.getvalue(), err.getvalue()

    def test_a_result_is_written_whole_and_named_by_its_hash(self):
        d = self.log({0: [value(ts=1_000, account="a", net=1), value(ts=13_000, account="a", net=1)]})
        result = os.path.join(self.dir, "result.json")
        code, out, _ = self.run_main(windows_job(), [self.request(d, {0: 1}, {0: 2}, watermark=None),
                                                     result])
        self.assertEqual(code, 0)
        with open(result, "rb") as f:
            data = f.read()
        self.assertIn(hashlib.sha256(data).hexdigest(), out)
        doc = json.loads(data)
        self.assertEqual((doc["format"], doc["version"], doc["kind"]),
                         (upgrade.RESULT_FORMAT, upgrade.RESULT_VERSION, "windows"))
        self.assertEqual(os.listdir(self.dir).count("result.json"), 1)
        self.assertFalse([n for n in os.listdir(self.dir) if ".tmp-" in n])

    def test_an_input_outside_the_contract_exits_3_and_writes_nothing(self):
        d = self.log({0: [b"not json"]})
        result = os.path.join(self.dir, "result.json")
        code, _, err = self.run_main(windows_job(), [self.request(d, {0: 1}, {0: 1}, watermark=None),
                                                     result])
        self.assertEqual(code, 3)
        self.assertIn("not a JSON value", err)
        self.assertFalse(os.path.exists(result))

    def test_bad_usage_exits_2(self):
        self.assertEqual(self.run_main(windows_job(), [])[0], 2)
        self.assertEqual(self.run_main(windows_job(), ["--state-at", "only-one"])[0], 2)

    def test_state_at_writes_the_state_and_its_hash(self):
        d = self.log({0: [value(ts=1_000, account="a", net=1), value(ts=13_000, account="a", net=1)]})
        path = os.path.join(self.dir, "state.json")
        code, out, _ = self.run_main(windows_job(), [
            "--state-at", self.request(d, {0: 2}, {0: 2}, watermark=11_000), path])
        self.assertEqual(code, 0)
        with open(path, "rb") as f:
            data = f.read()
        self.assertIn(hashlib.sha256(data).hexdigest(), out)
        doc = json.loads(data)
        self.assertEqual(doc["format"], "clink-reference-window-state")
        self.assertEqual([(w["start"], w["rows"]) for w in doc["windows"]], [(10_000, 1)])
        self.assertEqual(doc["logs"], [["cluster-a", "payments", "topic-a"]])


if __name__ == "__main__":
    unittest.main()
