"""Upgrade validation of a SQL job without a build: which plans are the
supported shape and why another is not, the relocation of a job's endpoints,
the retained log, the replica a restored source reads, the documented state
decoders and what they leave unread, the comparisons with the reference and
between builds, the verdict, the evidence's binding to what the caller gives,
the guard on the job's own endpoints, and the command's refusals.
The workflow against real builds is examples/sql-upgrade-check/."""
import argparse
import contextlib
import copy
import decimal
import hashlib
import io
import json
import os
import socket
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from clink_audit.upgrade import SQL_EVIDENCE_VERSION, EVIDENCE_VERSION  # noqa: E402
from clink_audit.upgrade import cli as upgrade_cli  # noqa: E402
from clink_audit.upgrade import (evidence, kafka_replica, retained_log, sqlcompare, sqlgate,  # noqa: E402
                                 sqlplan, sqlstate)
from clink_audit.upgrade.clickhouse import Destination, Unsupported as DestinationUnsupported  # noqa: E402
from clink_audit.upgrade.gate import Usage  # noqa: E402
from clink_audit.upgrade.kafka_replica import Partition, Record, Replica, Topic  # noqa: E402
from clink_audit.upgrade.report import (FAILED, PASSED, SQL_INFORMATIONAL, SQL_REQUIRED,  # noqa: E402
                                        UNAVAILABLE, UNSUPPORTED, Report)

I64_MAX = (1 << 63) - 1


# ---- plans, as the planner prints them --------------------------------------------------

def op(node, kind, inputs, params, parallelism=2, key_by=None, channel="row"):
    d = {"id": node, "type": kind, "out_channel": channel, "parallelism": parallelism,
         "inputs": list(inputs), "params": dict(params)}
    if key_by:
        d["key_by"] = key_by
    return d


def aggregate(fn, name, column=""):
    return {"distinct": False, "fn": fn, "input_column": column, "name": name, "percentile": 0,
            "separator": ""}


def windows_plan(parallelism=2, brokers="kafka.internal.example:9092",
                 host="clickhouse.internal.example", port="9000", database="analytics"):
    """A keyed tumbling window with COUNT(*) and two exact sums, as a build
    binds it: rides per city."""
    source_schema = ("ride_id:i64;city:str;status:str;fare:dec_18_2;seats:i64;started_at:i64;"
                     "ended_at:i64")
    out_schema = "city:str;window_start:i64;window_end:i64;rides:i64;takings:dec_38_2;seats:i64"
    projection = [
        {"expr": {"col": "city"}, "name": "city"},
        {"expr": {"col": "ended_at"}, "name": "ended_at"},
        {"expr": {"col": "seats"}, "name": "seats"},
        {"expr": {"branches": [{"then": {"args": [{"col": "fare"}], "op": "neg"},
                                "when": {"col": "status", "literal": "refunded", "op": "eq"}}],
                  "else": {"col": "fare"}, "op": "case"}, "name": "charged"}]
    p = parallelism
    return {"determinism_coverage": "sql-planner", "ops": [
        op("src_0", "kafka_source_string", [], {
            "auto_offset_reset": "earliest", "brokers": brokers, "decimal_columns": "fare:2",
            "group_id": "city-fares", "projected_columns": "city,status,fare,seats,ended_at",
            "schema_columns": source_schema, "topic": "rides"}, p, channel="string"),
        op("bridge_1", "json_string_to_row_columnar", ["src_0"], {
            "projected_columns": "city,status,fare,seats,ended_at",
            "schema_columns": source_schema, "source": "kafka_source_string", "table": "rides"}, p),
        op("ts_2", "assign_timestamps_row", ["bridge_1"],
           {"column": "ended_at", "out_of_order_ms": "2000"}, p),
        op("filt_3", "filter_row_predicate", ["ts_2"], {"predicate": json.dumps(
            {"col": "status", "op": "in", "values": ["completed", "refunded"]})}, p),
        op("proj_4", "project_row", ["filt_3"], {"outputs": json.dumps(projection)}, p),
        op("key_5", "row_compute_key", ["proj_4"], {"columns": "city"}, p),
        op("agg_6", "tumbling_window_row", ["key_5"], {
            "aggregates": json.dumps([aggregate("count", "rides"),
                                      aggregate("sum", "takings", "charged"),
                                      aggregate("sum", "seats", "seats")]),
            "columnar_output": out_schema, "group_key_outputs": "city", "group_keys": "city",
            "size_ms": "10000", "time_column": "ended_at", "window_end_output": "window_end",
            "window_start_output": "window_start"}, p, key_by="row_key"),
        op("sinkbind_7", "row_bind_columns", ["agg_6"], {
            "select_columns": "city,window_start,window_end,rides,takings,seats",
            "sink_columns": "city,window_start,window_end,rides,takings,seats"}, p),
        op("snk_8", "clickhouse_native_sink", ["sinkbind_7"], {
            "batch_interval_ms": "200", "database": database, "decimal_columns": "takings:2",
            "host": host, "insert_format": "native", "password": "env://CITY_FARES_CH_PASSWORD",
            "port": port, "schema_columns": out_schema,
            "sql_column_types": "city:VARCHAR;window_start:BIGINT;window_end:BIGINT;rides:BIGINT;"
                                "takings:DECIMAL(38, 2);seats:BIGINT",
            "table": "city_fares", "user": "pipeline"}, p)]}


def records_plan(parallelism=2):
    """A filter and a projection, record by record: parcel labels."""
    source = ("scan_id:i64;depot:str;service:str;weight_g:i64;declared:dec_12_2;fragile:bool;"
              "scanned_at:%s;note:str")
    sink_schema = ("scan_id:i64;depot:str;band:str;weight_kg:f64;declared:dec_12_2;"
                   "declared_pence:i64;insured:bool;note:str;scanned_at:str")
    outputs = [
        {"expr": {"col": "scan_id"}, "name": "scan_id"},
        {"expr": {"args": [{"col": "depot"}], "op": "upper"}, "name": "depot"},
        {"expr": {"branches": [
            {"then": {"lit": "heavy"}, "when": {"col": "weight_g", "literal": 20000, "op": "ge"}},
            {"then": {"lit": "standard"}, "when": {"col": "weight_g", "literal": 2000, "op": "ge"}}],
            "else": {"lit": "light"}, "op": "case"}, "name": "band"},
        {"expr": {"args": [{"args": [{"col": "weight_g"}], "op": "cast_float"}, {"lit": 1000}],
                  "op": "div"}, "name": "weight_kg"},
        {"expr": {"col": "declared"}, "name": "declared"},
        {"expr": {"args": [{"args": [{"col": "declared"}, {"lit": 100}], "op": "mul"}],
                  "op": "cast_int"}, "name": "declared_pence"},
        {"expr": {"branches": [{"then": {"lit": True}, "when": {"args": [
            {"col": "declared", "literal": 100, "op": "ge"},
            {"col": "fragile", "literal": True, "op": "eq"}], "op": "or"}}],
            "else": {"lit": False}, "op": "case"}, "name": "insured"},
        {"expr": {"col": "note"}, "name": "note"},
        {"expr": {"col": "scanned_at"}, "name": "scanned_at"}]
    names = "scan_id,depot,band,weight_kg,declared,declared_pence,insured,note,scanned_at"
    p = parallelism
    return {"determinism_coverage": "sql-planner", "ops": [
        op("src_0", "kafka_source_string", [], {
            "auto_offset_reset": "earliest", "brokers": "kafka.internal.example:9092",
            "decimal_columns": "declared:2", "group_id": "parcel-labels",
            "schema_columns": source % "str", "topic": "parcel-scans"}, p, channel="string"),
        op("bridge_1", "json_string_to_row_columnar", ["src_0"], {
            "schema_columns": source % "ts_ms", "source": "kafka_source_string",
            "table": "scans"}, p),
        op("filt_2", "filter_row_predicate", ["bridge_1"], {"predicate": json.dumps(
            {"args": [{"col": "service", "op": "in", "values": ["express", "standard"]},
                      {"col": "weight_g", "literal": 0, "op": "gt"}], "op": "and"})}, p),
        op("proj_3", "project_row", ["filt_2"], {"outputs": json.dumps(outputs)}, p),
        op("sinkbind_4", "row_bind_columns", ["proj_3"],
           {"select_columns": names, "sink_columns": names}, p),
        op("snk_5", "clickhouse_native_sink", ["sinkbind_4"], {
            "batch_interval_ms": "150", "database": "analytics", "decimal_columns": "declared:2",
            "host": "clickhouse.internal.example", "insert_format": "native",
            "password": "env://PARCEL_LABELS_CH_PASSWORD", "port": "9000",
            "schema_columns": sink_schema,
            "sql_column_types": "scan_id:BIGINT;depot:VARCHAR;band:VARCHAR;weight_kg:DOUBLE;"
                                "declared:DECIMAL(12, 2);declared_pence:BIGINT;insured:BOOLEAN;"
                                "note:VARCHAR;scanned_at:TIMESTAMP(3)",
            "table": "labels", "user": "pipeline"}, p)]}


def plan_of(doc):
    return sqlplan.parse_plan(json.dumps(doc))


def node(doc, node_id):
    return next(o for o in doc["ops"] if o["id"] == node_id)


def set_json(doc, node_id, param, mutate):
    value = json.loads(node(doc, node_id)["params"][param])
    mutate(value)
    node(doc, node_id)["params"][param] = json.dumps(value)


def fnv(text):
    h = 0xCBF29CE484222325
    for b in text.encode():
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return str(h)


class TestPlanClassification(unittest.TestCase):
    def refused(self, doc, needle, parallelism=None):
        with self.assertRaises(sqlplan.Unsupported) as e:
            sqlplan.classify(plan_of(doc), parallelism)
        self.assertIn(needle, str(e.exception))
        return str(e.exception)

    def test_a_keyed_window_is_read_out_of_the_plan(self):
        sh = sqlplan.classify(plan_of(windows_plan()), 2)
        self.assertEqual((sh.kind, sh.parallelism, sh.size_ms, sh.lag_ms, sh.allowed_lateness_ms),
                         ("windows", 2, 10_000, 2_000, 0))
        self.assertEqual((sh.time_column, sh.group_keys, sh.key_columns),
                         ("ended_at", ["city"], ["city"]))
        self.assertEqual(sh.identity, ["city", "window_start", "window_end"])
        self.assertEqual([(a["function"], a["input"], a["column"]) for a in sh.aggregates],
                         [("count", None, "rides"), ("sum", "charged", "takings"),
                          ("sum", "seats", "seats")])
        doc = sh.document()
        self.assertEqual(doc["state_holders"], {"source": fnv("node/src_0"),
                                                "watermarks": fnv("node/ts_2"),
                                                "windows": fnv("node/agg_6")})
        self.assertEqual(doc["watermark"], {"column": "ended_at", "lag_ms": 2000, "idleness": "none"})
        # No endpoint is part of what the evidence and the report record of the plan.
        self.assertNotIn("internal.example", json.dumps(doc))

    def test_a_sink_is_identified_by_the_uid_a_worker_gives_it(self):
        sh = sqlplan.classify(plan_of(windows_plan()))
        ids = {o["node"]: o["op_id"] for o in sh.document()["operators"]}
        self.assertEqual(ids["snk_8"], fnv("uid/snk_8"))
        self.assertEqual(ids["snk_8"], "5919150198842129271")   # as a v0.16.3 snapshot files it
        self.assertEqual(ids["agg_6"], fnv("node/agg_6"))

    def test_a_record_wise_job_is_read_out_of_the_plan(self):
        sh = sqlplan.classify(plan_of(records_plan()), 2)
        self.assertEqual((sh.kind, sh.window, sh.assigner), ("records", None, None))
        self.assertEqual([o.type for o in sh.record_wise], ["filter_row_predicate", "project_row"])
        self.assertEqual(sh.document()["state_holders"], {"source": fnv("node/src_0")})

    def test_support_does_not_depend_on_any_name(self):
        doc = windows_plan(parallelism=3)
        renames = {"src_0": "src_9", "bridge_1": "b", "ts_2": "wm", "filt_3": "f", "proj_4": "p",
                   "key_5": "k", "agg_6": "w", "sinkbind_7": "bind", "snk_8": "out"}
        for o in doc["ops"]:
            o["id"] = renames[o["id"]]
            o["inputs"] = [renames[i] for i in o["inputs"]]
        text = json.dumps(doc).replace("city", "depot_code").replace("rides", "parcels") \
            .replace("ended_at", "seen_ms").replace("takings", "owed")
        sh = sqlplan.classify(sqlplan.parse_plan(text), 3)
        self.assertEqual((sh.kind, sh.time_column, sh.key_columns), ("windows", "seen_ms",
                                                                     ["depot_code"]))
        self.assertEqual(sh.document()["state_holders"]["windows"], fnv("node/w"))

    def test_lateness_and_renamed_bounds_are_read(self):
        doc = windows_plan()
        node(doc, "agg_6")["params"].update(allowed_lateness_ms="1500",
                                            window_start_output="opens_ms",
                                            window_end_output="closes_ms")
        for n in ("agg_6", "sinkbind_7", "snk_8"):
            for k, v in list(node(doc, n)["params"].items()):
                node(doc, n)["params"][k] = v.replace("window_start", "opens_ms") \
                    .replace("window_end", "closes_ms") if k not in (
                        "window_start_output", "window_end_output") else v
        sh = sqlplan.classify(plan_of(doc))
        self.assertEqual((sh.allowed_lateness_ms, sh.start_column, sh.end_column),
                         (1500, "opens_ms", "closes_ms"))

    def test_the_parallelism_given_must_be_the_plans(self):
        self.refused(windows_plan(parallelism=2), "parallelism 2, not the 4 given", parallelism=4)
        doc = windows_plan()
        node(doc, "agg_6")["parallelism"] = 4
        self.refused(doc, "one parallelism for the whole job")

    def test_an_operator_outside_the_shape_is_named_with_why(self):
        for kind, needle in (("interval_join_row", "a join keeps state"),
                             ("session_window_row", "only TUMBLE is supported"),
                             ("group_aggregate_row", "GROUP BY without a window"),
                             ("row_to_json_string", "insert_format = 'native'"),
                             ("kafka_sink_string", "relocating another sink's writes"),
                             ("file_source_string", "cannot be served from a retained Kafka log")):
            doc = windows_plan()
            node(doc, "filt_3")["type"] = kind
            text = self.refused(doc, needle)
            self.assertIn("filt_3 (%s)" % kind, text)

    def test_a_parameter_outside_the_contract_is_named(self):
        doc = windows_plan()
        node(doc, "agg_6")["params"]["late_records_to_dlq"] = "true"
        self.refused(doc, "late_records_to_dlq")
        doc = windows_plan()
        node(doc, "snk_8")["params"]["secure"] = "true"
        self.refused(doc, "disposable server on loopback")
        doc = windows_plan()
        node(doc, "src_0")["params"]["security_protocol"] = "SASL_SSL"
        self.refused(doc, "replica on loopback")

    def test_one_source_one_sink_one_chain(self):
        doc = windows_plan()
        doc["ops"].append(op("src_x", "kafka_source_string", [], node(doc, "src_0")["params"],
                             channel="string"))
        self.refused(doc, "2 Kafka source(s) and 1 ClickHouse native sink(s)")
        doc = windows_plan()
        node(doc, "sinkbind_7")["inputs"] = ["agg_6", "proj_4"]
        self.refused(doc, "several inputs")
        doc = windows_plan()
        doc["ops"].append(op("id_x", "identity_row", ["proj_4"], {}))
        self.refused(doc, "outside the chain")

    def test_idleness_is_outside_the_contract(self):
        doc = windows_plan()
        node(doc, "ts_2")["params"]["idle_timeout_ms"] = "5000"
        self.refused(doc, "wall-clock time")

    def test_expressions_outside_the_contract_are_named(self):
        doc = windows_plan()
        set_json(doc, "proj_4", "outputs", lambda v: v[3].update(
            expr={"op": "udf", "name": "surge", "args": [{"col": "fare"}]}))
        self.refused(doc, "user-defined function surge")
        doc = windows_plan()
        set_json(doc, "proj_4", "outputs", lambda v: v[3].update(
            expr={"op": "now", "args": []}))
        self.refused(doc, "'now'")
        doc = windows_plan()
        set_json(doc, "filt_3", "predicate", lambda v: v.update(op="regexp"))
        self.refused(doc, "the predicate 'regexp'")
        doc = windows_plan()
        set_json(doc, "filt_3", "predicate", lambda v: v.update(values=[["nested"]]))
        self.refused(doc, "operands this version does not read")

    def test_a_window_needs_its_watermark_from_the_same_bigint_column(self):
        doc = windows_plan()
        doc["ops"] = [o for o in doc["ops"] if o["id"] != "ts_2"]
        node(doc, "filt_3")["inputs"] = ["bridge_1"]
        self.refused(doc, "not assigned directly after the source")
        doc = windows_plan()
        node(doc, "agg_6")["params"]["time_column"] = "started_at"
        self.refused(doc, "must be the same column")
        doc = windows_plan()
        for n in ("src_0", "bridge_1"):
            node(doc, n)["params"]["schema_columns"] = node(doc, n)["params"][
                "schema_columns"].replace("ended_at:i64", "ended_at:str")
        self.refused(doc, "event-time column ended_at is not declared BIGINT")
        doc = windows_plan()
        set_json(doc, "proj_4", "outputs", lambda v: v[1].update(
            expr={"op": "add", "args": [{"col": "ended_at"}, {"lit": 1}]}))
        self.refused(doc, "does not pass the time column ended_at through unchanged")

    def test_a_window_is_keyed_by_varchar_or_bigint(self):
        doc = windows_plan()
        doc["ops"] = [o for o in doc["ops"] if o["id"] != "key_5"]
        node(doc, "agg_6")["inputs"] = ["proj_4"]
        self.refused(doc, "is not keyed")
        doc = windows_plan()
        node(doc, "agg_6")["params"]["group_keys"] = ""
        self.refused(doc, "groups by no column")
        doc = windows_plan()
        p = node(doc, "snk_8")["params"]
        p["sql_column_types"] = p["sql_column_types"].replace("city:VARCHAR", "city:DOUBLE")
        self.refused(doc, "the group key city is declared DOUBLE")

    def test_only_count_star_and_exact_sums(self):
        for mutate, needle in (
                (lambda a: a[0].update(input_column="seats"), "COUNT(seats)"),
                (lambda a: a[1].update(distinct=True), "is DISTINCT"),
                (lambda a: a[1].update(fn="max"), "is MAX"),
                (lambda a: a[1].update(fn="avg"), "is AVG"),
                (lambda a: a[1].update(percentile=0.5), "percentile")):
            doc = windows_plan()
            set_json(doc, "agg_6", "aggregates", mutate)
            self.refused(doc, needle)
        doc = windows_plan()
        for n in ("agg_6", "snk_8"):
            for k in ("columnar_output", "schema_columns"):
                if k in node(doc, n)["params"]:
                    node(doc, n)["params"][k] = node(doc, n)["params"][k].replace(
                        "takings:dec_38_2", "takings:f64")
        p = node(doc, "snk_8")["params"]
        p["sql_column_types"] = p["sql_column_types"].replace("DECIMAL(38, 2)", "DOUBLE")
        self.refused(doc, "a sum of DOUBLE values depends on the order")

    def test_the_sink_holds_the_windows_row_and_nothing_else(self):
        doc = windows_plan()
        p = node(doc, "snk_8")["params"]
        p["schema_columns"] = p["schema_columns"].replace("window_end:i64", "window_end:str")
        p["sql_column_types"] = p["sql_column_types"].replace("window_end:BIGINT",
                                                              "window_end:VARCHAR")
        self.refused(doc, "window_start and window_end written as BIGINT")
        doc = windows_plan()
        p = node(doc, "snk_8")["params"]
        p["schema_columns"] += ";note:str"
        p["sql_column_types"] += ";note:VARCHAR"
        self.refused(doc, "the job writes the columns")

    def test_sink_types_and_options_outside_the_contract(self):
        for old, new, needle in (
                ("rides:BIGINT", "rides:INTEGER", "declares column rides as INTEGER"),
                ("city:VARCHAR", "city:TIMESTAMP(6)", "declares column city as TIMESTAMP(6)"),
                ("city:VARCHAR", "city:DATE", "declares column city as DATE")):
            doc = windows_plan()
            p = node(doc, "snk_8")["params"]
            p["sql_column_types"] = p["sql_column_types"].replace(old, new)
            self.refused(doc, needle)
        doc = windows_plan()
        del node(doc, "snk_8")["params"]["sql_column_types"]
        self.refused(doc, "does not say which SQL types")
        doc = windows_plan()
        node(doc, "snk_8")["params"]["insert_format"] = "jsoneachrow"
        self.refused(doc, "not the native format")
        doc = windows_plan()
        node(doc, "snk_8")["params"]["password"] = "hunter2"
        text = self.refused(doc, "env://<variable>")
        self.assertNotIn("hunter2", text)
        doc = windows_plan()
        for n in ("src_0", "bridge_1"):
            node(doc, n)["params"]["schema_columns"] = node(doc, n)["params"][
                "schema_columns"].replace("seats:i64", "seats:i32")
        self.refused(doc, "gives column seats the type i32")

    def test_what_a_build_prints_is_read_past_its_log_lines(self):
        text = "[info] planning\n%s\n" % json.dumps(windows_plan())
        self.assertEqual(len(sqlplan.parse_plan(text).ops), 9)
        with self.assertRaises(sqlplan.PlanError):
            sqlplan.parse_plan("error: table rides not found\n")
        doc = windows_plan()
        node(doc, "key_5")["id"] = "agg_6"
        with self.assertRaisesRegex(sqlplan.PlanError, "share an id"):
            plan_of(doc)
        doc = windows_plan()
        node(doc, "agg_6")["params"]["size_ms"] = 10000
        with self.assertRaisesRegex(sqlplan.PlanError, "not text"):
            plan_of(doc)

    def test_a_script_a_build_compiles_to_two_jobs_is_not_read_as_its_last(self):
        one, other = json.dumps(windows_plan()), json.dumps(records_plan())
        for text in (one + "\n" + other + "\n", "[info] planning\n%s\nnote\n%s\n" % (other, one),
                     one + "\n" + one + "\n"):
            with self.assertRaisesRegex(sqlplan.Unsupported, "compiles the SQL to 2 jobs"):
                sqlplan.parse_plan(text)
        # A line that is JSON and no graph is a log line like any other.
        self.assertEqual(len(sqlplan.parse_plan('{"note": "x"}\n%s\n' % one).ops), 9)

    def test_two_plans_differ_in_what_is_named_endpoints_aside(self):
        a = plan_of(windows_plan())
        b = plan_of(windows_plan(brokers="127.0.0.1:1", host="127.0.0.1", port="2", database="d"))
        self.assertEqual(sqlplan.differences(a, b, "a", "b"), [])
        doc = windows_plan()
        node(doc, "agg_6")["params"]["size_ms"] = "20000"
        d = sqlplan.differences(a, plan_of(doc), "baseline", "candidate")
        self.assertEqual(len(d), 1)
        self.assertIn("agg_6's size_ms is '10000' in baseline and '20000' in candidate", d[0])
        doc = windows_plan()
        node(doc, "agg_6")["id"] = "agg_9"
        node(doc, "sinkbind_7")["inputs"] = ["agg_9"]
        self.assertIn("plans the operators", sqlplan.differences(a, plan_of(doc), "a", "b")[0])


# ---- relocation -------------------------------------------------------------------------

SQL = """-- reads 'brokers' from the cluster; WITH (connector = 'none') is only a comment
CREATE TABLE rides (city VARCHAR, ended_at BIGINT) WITH (
    connector = 'kafka', format = 'json',
    brokers   = 'kafka.internal.example:9092',   /* brokers = 'elsewhere:1' */
    topic     = 'rides'
);
CREATE TABLE "city_fares" (city VARCHAR, note VARCHAR) WITH (
    connector = 'clickhouse', insert_format = 'native',
    host = 'clickhouse.internal.example', port = '9000', database = 'analytics',
    table = 'city_fares', password = 'env://CITY_FARES_CH_PASSWORD'
);
INSERT INTO city_fares SELECT city, 'host = ''x''' AS note FROM rides;
"""
SINK = {"host": "127.0.0.1", "port": 40123, "database": "check_ab", "user": "check",
        "password": "it's disposable"}


class TestRelocation(unittest.TestCase):
    def test_only_the_endpoint_options_change_in_the_text(self):
        out, changed = sqlplan.relocate(SQL, "127.0.0.1:40001", SINK)
        self.assertEqual(sorted(changed), ["city_fares.database", "city_fares.host",
                                           "city_fares.password", "city_fares.port",
                                           "city_fares.user", "rides.brokers"])
        t = {x["name"]: {k: v[0] for k, v in x["options"].items()} for x in sqlplan.tables(out)}
        self.assertEqual(t["rides"]["brokers"], "127.0.0.1:40001")
        self.assertEqual(t["rides"]["topic"], "rides")
        self.assertEqual(t["city_fares"], dict(
            connector="clickhouse", insert_format="native", host="127.0.0.1", port="40123",
            database="check_ab", table="city_fares", password="it's disposable", user="check"))
        # Comments and the query keep every byte, the look-alikes inside them included.
        self.assertIn("/* brokers = 'elsewhere:1' */", out)
        self.assertIn("-- reads 'brokers' from the cluster; WITH (connector = 'none')", out)
        self.assertIn("SELECT city, 'host = ''x''' AS note FROM rides;", out)
        self.assertNotIn("internal.example", out)

    def test_a_script_whose_options_cannot_be_read_is_refused(self):
        for bad in (SQL.replace("topic     = 'rides'", "topic = 'rides', brokers = 'again:1'"),
                    SQL.replace("'rides'\n);", "'rides\n);"),
                    SQL.replace("format = 'json',", "format 'json',")):
            with self.assertRaises(sqlplan.RelocationError):
                sqlplan.relocate(bad, "127.0.0.1:1", SINK)

    def test_a_script_is_one_job_of_one_kafka_table_and_one_clickhouse_table(self):
        self.assertEqual([t["name"] for t in sqlplan.script(SQL)], ["rides", "city_fares"])
        self.assertEqual(len(sqlplan.statements(SQL)), 3)
        insert = "INSERT INTO city_fares SELECT city, 'x' AS note FROM rides;\n"
        for extra, needle in (
                (insert, "holds 2 INSERT statements, and each is submitted as a job of its own"),
                ("ANALYZE rides;", "begins 'ANALYZE rides' at line 13"),
                ("CREATE VIEW v AS SELECT city FROM rides;", "begins 'CREATE VIEW v'"),
                ("CREATE MATERIALIZED VIEW m AS SELECT city FROM rides;",
                 "begins 'CREATE MATERIALIZED VIEW'"),
                ("EXECUTE STATEMENT SET BEGIN %s END;" % insert, "begins 'EXECUTE STATEMENT SET'"),
                ("CREATE FUNCTION f(a BIGINT) RETURNS BIGINT LANGUAGE wasm AS '/x.wasm';",
                 "begins 'CREATE FUNCTION f'"),
                ("DROP TABLE rides;", "begins 'DROP TABLE rides'"),
                ("SELECT city FROM rides;", "begins 'SELECT city FROM'"),
                ("CREATE TABLE audit (city VARCHAR) WITH (connector = 'print');",
                 "declares the connectors clickhouse, kafka, print"),
                ("CREATE TABLE bare (city VARCHAR);",
                 "and 2 of them give their connector in WITH")):
            with self.assertRaisesRegex(sqlplan.Unsupported, needle):
                sqlplan.script(SQL + extra)
        with self.assertRaisesRegex(sqlplan.Unsupported, "holds 0 INSERT statements"):
            sqlplan.script(SQL.replace("INSERT INTO city_fares", "-- INSERT INTO city_fares"))
        with self.assertRaisesRegex(sqlplan.Unsupported, "declares the connectors kafka, kafka"):
            sqlplan.script(SQL.replace("connector = 'clickhouse'", "connector = 'kafka'"))
        with self.assertRaisesRegex(sqlplan.Unsupported, "cannot be read as statements"):
            sqlplan.script(SQL.replace("'rides'\n);", "'rides\n);"))
        # What only looks like a statement, in a comment or a string, is not one.
        self.assertEqual(len(sqlplan.script(SQL + "-- INSERT INTO x SELECT 1;\n/* ANALYZE t; */\n")),
                         2)

    def test_what_a_build_quotes_of_a_script_is_kept_without_its_secrets(self):
        quoted = ("parse error at line 9, column 23: syntax error\n"
                  "      password = 'hunter2''s',\n                      ^\n"
                  "  'sasl.password' = 'p q', \"api_key\": \"k\\\"1\", client_secret='s', "
                  "token = 'unterminated\n  user = 'default', brokers = 'k.example:9092'")
        text = sqlplan.redact(quoted)
        for secret in ("hunter2", "p q", "k\\\"1", "'s'", "unterminated"):
            self.assertNotIn(secret, text)
        self.assertEqual(text.count("'<left out>'"), 5)
        for kept in ("parse error at line 9, column 23", "brokers = 'k.example:9092'", "^"):
            self.assertIn(kept, text)
        self.assertEqual(sqlplan.redact("host = 'h', port = '1'"), "host = 'h', port = '1'")
        self.assertEqual(sqlplan.redact(None), "")

    def test_another_connectors_table_is_left_alone(self):
        text = "CREATE TABLE t (a BIGINT) WITH (connector = 'file', path = '/data/in', host = 'h');"
        out, changed = sqlplan.relocate(text, "127.0.0.1:1", SINK)
        self.assertEqual((out, changed), (text, []))

    def test_the_relocation_is_judged_in_the_plan(self):
        original = plan_of(windows_plan())
        sink = dict(SINK, password="env://CHECK_PASSWORD")
        good = plan_of(windows_plan(brokers="127.0.0.1:40001", host="127.0.0.1", port="40123",
                                    database="check_ab"))
        node_doc = windows_plan(brokers="127.0.0.1:40001", host="127.0.0.1", port="40123",
                                database="check_ab")
        node(node_doc, "snk_8")["params"].update(user="check", password="env://CHECK_PASSWORD")
        good = plan_of(node_doc)
        self.assertEqual(sqlplan.relocation_faults(original, good, "127.0.0.1:40001", sink), [])
        # A build that kept the job's own broker, or its own server.
        kept = copy.deepcopy(node_doc)
        node(kept, "src_0")["params"]["brokers"] = "kafka.internal.example:9092"
        faults = sqlplan.relocation_faults(original, plan_of(kept), "127.0.0.1:40001", sink)
        self.assertEqual(faults, ["the source src_0 still reads kafka.internal.example:9092"])
        kept = copy.deepcopy(node_doc)
        node(kept, "snk_8")["params"]["host"] = "clickhouse.internal.example"
        faults = sqlplan.relocation_faults(original, plan_of(kept), "127.0.0.1:40001", sink)
        self.assertEqual(faults, ["the sink snk_8's host is 'clickhouse.internal.example', not "
                                  "the check's own"])
        # A relocation that changed the job itself.
        moved = copy.deepcopy(node_doc)
        node(moved, "src_0")["params"]["topic"] = "rides-copy"
        faults = sqlplan.relocation_faults(original, plan_of(moved), "127.0.0.1:40001", sink)
        self.assertEqual(len(faults), 1)
        self.assertIn("binds another job: src_0's topic", faults[0])
        # A password is never repeated in a fault.
        leaked = copy.deepcopy(node_doc)
        node(leaked, "snk_8")["params"]["password"] = "s3cret"
        text = "; ".join(sqlplan.relocation_faults(original, plan_of(leaked), "127.0.0.1:40001", sink))
        self.assertIn("password is set", text)
        self.assertNotIn("s3cret", text)

    def test_a_destination_is_one_plain_mergetree_table(self):
        d = Destination("CREATE TABLE analytics.city_fares (city String, n Int64)\n"
                        "ENGINE = MergeTree ORDER BY city;")
        self.assertEqual(d.table, "city_fares")
        self.assertEqual(d.relocated("check_ab").split("(")[0].strip(),
                         "CREATE TABLE `check_ab`.`city_fares`")
        for text, needle in (
                ("CREATE TABLE t (a Int64) ENGINE = ReplacingMergeTree ORDER BY a", "plain MergeTree"),
                ("CREATE TABLE t ON CLUSTER c (a Int64) ENGINE = MergeTree ORDER BY a", "ON CLUSTER"),
                ("CREATE TABLE t ENGINE = MergeTree ORDER BY a AS SELECT 1 AS a", "holds a query"),
                ("CREATE TABLE t (a Int64) ENGINE = MergeTree ORDER BY a; DROP TABLE x",
                 "more than one statement"),
                ("DROP TABLE t", "one CREATE TABLE statement")):
            with self.assertRaisesRegex(DestinationUnsupported, needle):
                Destination(text)


# ---- the retained log and its replica ---------------------------------------------------

def log_records(values, start=0):
    return [retained_log.LogRecord(start + i, 1_700_000_000_000 + i, 1, b"k%d" % i, v,
                                   [("h", b"\x00")]) for i, v in enumerate(values)]


class TestRetainedLog(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = os.path.join(self._tmp.name, "log")
        self.addCleanup(self._tmp.cleanup)
        retained_log.write(self.dir, "rides", "cluster-a", "dG9waWMtaWQtMTIzNDU2Nw", {
            0: (0, 3, log_records([b"a", b"b", b"c"])), 1: (5, 9, log_records([b"x"], start=6))})

    def index(self, mutate):
        path = os.path.join(self.dir, "log.json")
        with open(path) as f:
            doc = json.load(f)
        mutate(doc)
        with open(path, "w") as f:
            json.dump(doc, f)

    def test_a_log_is_read_under_its_identity_and_ranges(self):
        log = retained_log.load(self.dir)
        self.assertEqual(log.identity(), {"topic": "rides", "cluster_id": "cluster-a",
                                          "topic_id": "dG9waWMtaWQtMTIzNDU2Nw"})
        self.assertEqual((log.starts(), log.ends()), ({0: 0, 1: 5}, {0: 3, 1: 9}))
        self.assertEqual([(r.offset, r.value, r.key, r.headers) for r in log.records[1]],
                         [(6, b"x", b"k0", (("h", b"\x00"),))])
        self.assertEqual((log.count(), log.count({0: 2, 1: 5})), (4, 2))

    def test_a_changed_or_truncated_partition_is_refused(self):
        path = os.path.join(self.dir, "partition-0.jsonl")
        with open(path, "rb") as f:
            data = f.read()
        with open(path, "wb") as f:
            f.write(data[:-10])
        with self.assertRaisesRegex(retained_log.LogInvalid, "truncated or extended"):
            retained_log.load(self.dir)
        with open(path, "wb") as f:
            f.write(data.replace(b'"o":1', b'"o":2'))
        with self.assertRaisesRegex(retained_log.LogInvalid, "does not hash"):
            retained_log.load(self.dir)

    def test_a_log_without_an_identity_or_a_partition_is_refused(self):
        self.index(lambda d: d.update(topic_id=""))
        with self.assertRaisesRegex(retained_log.LogInvalid, "names no topic_id"):
            retained_log.load(self.dir)

    def test_every_partition_from_zero_must_be_there(self):
        self.index(lambda d: d.update(partitions=d["partitions"][1:]))
        with self.assertRaisesRegex(retained_log.LogInvalid, "not every partition"):
            retained_log.load(self.dir)

    def test_another_version_is_unsupported_not_invalid(self):
        self.index(lambda d: d.update(version=2))
        with self.assertRaises(retained_log.LogUnsupported):
            retained_log.load(self.dir)

    def test_a_link_is_not_followed(self):
        link = self.dir + "-link"
        os.symlink(self.dir, link)
        with self.assertRaisesRegex(retained_log.LogInvalid, "link is not followed"):
            retained_log.load(link)

    def test_both_readers_read_what_either_writes(self):
        # The reference library reads the same layout with its own reader.
        sys.path.insert(0, str(HERE.parent.parent / "clink-reference"))
        try:
            from clink_reference import retained
        except ImportError:
            self.skipTest("clink-reference is not beside this package")
        other = retained.load(self.dir)
        mine = retained_log.load(self.dir)
        self.assertEqual({p: [(r.offset, r.key, r.value) for r in other.records(p)]
                          for p in other.partitions},
                         {p: [(r.offset, r.key, r.value) for r in mine.records[p]]
                          for p in mine.partitions})
        self.assertEqual((other.cluster_id, other.topic, other.topic_id),
                         (mine.cluster_id, mine.topic, mine.topic_id))
        self.assertEqual(other.ranges, mine.ranges)


def frame(api, version, correlation, body=b"", client=b"test"):
    head = struct.pack(">hhih", api, version, correlation, len(client)) + client
    return struct.pack(">i", len(head) + len(body)) + head + body


def reply(sock):
    def exact(n):
        out = b""
        while len(out) < n:
            chunk = sock.recv(n - len(out))
            if not chunk:
                return None
            out += chunk
        return out
    head = exact(4)
    return None if head is None else exact(struct.unpack(">i", head)[0])


class TestReplica(unittest.TestCase):
    def setUp(self):
        parts = [kafka_replica.Partition(0, 0, 5, [
            kafka_replica.Record(i, 1_700_000_000_000 + i, 1, b"k", b"v%d" % i) for i in range(5)]),
            kafka_replica.Partition(1, 3, 6, [
                kafka_replica.Record(4, -1, 0, None, b"only")])]
        self.topic_id = kafka_replica.new_topic_id()
        self.replica = kafka_replica.Replica("cluster-a", [
            kafka_replica.Topic("rides", self.topic_id, parts)])
        self.replica.start()
        self.addCleanup(self.replica.stop)

    def connect(self):
        s = socket.create_connection(("127.0.0.1", self.replica.port), timeout=10)
        self.addCleanup(s.close)
        return s

    def test_it_says_which_requests_it_serves(self):
        s = self.connect()
        s.sendall(frame(kafka_replica.API_VERSIONS, 0, 7))
        body = reply(s)
        correlation, error, n = struct.unpack(">ihi", body[:10])
        self.assertEqual((correlation, error), (7, 0))
        served = {}
        for i in range(n):
            api, lo, hi = struct.unpack(">hhh", body[10 + 6 * i:16 + 6 * i])
            served[api] = (lo, hi)
        self.assertEqual(served, kafka_replica.SERVED)

    def test_a_write_is_never_served(self):
        s = self.connect()
        s.sendall(frame(kafka_replica.API_PRODUCE, 7, 1, b"\x00" * 16))
        self.assertIsNone(reply(s))
        self.assertEqual(self.replica.stats()["writes_refused"], 1)

    def test_records_out_of_order_or_outside_a_range_are_refused(self):
        rec = lambda o: kafka_replica.Record(o, 0, 1, None, b"x")  # noqa: E731
        for records, start, end in (([rec(2), rec(1)], 0, 5), ([rec(5)], 0, 5), ([rec(0)], 1, 5)):
            with self.assertRaises(ValueError):
                kafka_replica.Partition(0, start, end, records)
        with self.assertRaises(ValueError):
            kafka_replica.Topic("t", self.topic_id, [kafka_replica.Partition(1, 0, 0, [])])

    def kafka(self):
        """The Kafka client these tests read the replica with, where it is
        installed: the engine's own client reads it in the example."""
        try:
            import confluent_kafka
            import confluent_kafka.admin
        except ImportError:
            self.skipTest("confluent-kafka is not installed")
        return confluent_kafka

    def consumer(self, **conf):
        Consumer = self.kafka().Consumer
        base = {"bootstrap.servers": self.replica.bootstrap, "group.id": "a-job",
                "enable.auto.commit": False, "enable.partition.eof": True,
                "auto.offset.reset": "error", "socket.timeout.ms": 10000}
        base.update(conf)
        c = Consumer(base)
        self.addCleanup(c.close)
        return c

    def read(self, c, count, assignment=None):
        """Reads until `count` records have arrived, and then a little longer
        for one that should not."""
        KafkaError, TopicPartition = self.kafka().KafkaError, self.kafka().TopicPartition
        if assignment is not None:
            c.assign([TopicPartition("rides", p, o) for p, o in assignment.items()])
        got, quiet, give_up = [], 0, time.monotonic() + 60
        while quiet < 5 and time.monotonic() < give_up:
            m = c.poll(0.1)
            if m is None:
                quiet += len(got) >= count
            elif not m.error():
                got.append((m.partition(), m.offset(), m.value(), m.key(), m.timestamp()[1]))
            elif m.error().code() != KafkaError._PARTITION_EOF:
                self.fail(m.error().str())
        return got

    def test_a_consumer_reads_the_records_at_their_recorded_offsets(self):
        got = self.read(self.consumer(), 4, {0: 2, 1: 3})
        self.assertEqual(sorted(got), [
            (0, 2, b"v2", b"k", 1_700_000_000_002), (0, 3, b"v3", b"k", 1_700_000_000_003),
            (0, 4, b"v4", b"k", 1_700_000_000_004), (1, 4, b"only", None, -1)])
        stats = self.replica.stats()
        self.assertEqual(sorted((k, v["first"], v["least"]) for k, v in stats["fetch"].items()),
                         [("rides/0", 2, 2), ("rides/1", 3, 3)])
        self.assertEqual((stats["writes_refused"], stats["offset_commits"]), (0, []))

    def test_the_cluster_and_the_topic_keep_their_identity(self):
        TopicCollection, AdminClient = self.kafka().TopicCollection, self.kafka().admin.AdminClient
        admin = AdminClient({"bootstrap.servers": self.replica.bootstrap})
        self.assertEqual(admin.describe_cluster(request_timeout=10).result().cluster_id, "cluster-a")
        d = admin.describe_topics(TopicCollection(["rides"]), request_timeout=10)["rides"].result()
        self.assertEqual(len(d.partitions), 2)
        raw = (d.topic_id.get_most_significant_bits() & ((1 << 64) - 1)).to_bytes(8, "big") + \
            (d.topic_id.get_least_significant_bits() & ((1 << 64) - 1)).to_bytes(8, "big")
        self.assertEqual(raw, kafka_replica.uuid_bytes(self.topic_id))

    def test_held_records_wait_for_release_and_the_log_still_ends_where_it_does(self):
        self.replica.hold("rides", {0: 3, 1: 3})
        c = self.consumer()
        TopicPartition = self.kafka().TopicPartition
        got = self.read(c, 3, {0: 0, 1: 3})
        self.assertEqual(sorted((p, o) for p, o, *_ in got), [(0, 0), (0, 1), (0, 2)])
        low, high = c.get_watermark_offsets(TopicPartition("rides", 0), timeout=10, cached=False)
        self.assertEqual((low, high), (0, 5))
        self.replica.release()
        self.assertEqual(sorted((p, o) for p, o, *_ in self.read(c, 3)), [(0, 3), (0, 4), (1, 4)])

    def test_a_commit_is_seen_and_nothing_is_kept(self):
        TopicPartition = self.kafka().TopicPartition
        c = self.consumer()
        self.read(c, 6, {0: 0, 1: 3})
        c.commit(offsets=[TopicPartition("rides", 0, 5)], asynchronous=False)
        seen = self.replica.stats()["offset_commits"]
        self.assertEqual([(x["group"], x["partition"], x["offset"]) for x in seen], [("a-job", 0, 5)])
        again = self.consumer()
        committed = again.committed([TopicPartition("rides", 0)], timeout=10)
        self.assertLess(committed[0].offset, 0, "nothing a consumer commits is kept")


# ---- state, through the documented decoders ---------------------------------------------

def lp(data):
    return struct.pack("<I", len(data)) + data


def agg_state(count=0, exact=None, started=0, saw_decimal=0, complete=0, total=0.0, noise=b""):
    """One aggregate's state as the window operator lays it out. `noise` is
    working storage of other aggregates (the least value seen)."""
    out = struct.pack("<ddQ", total, 0.0, count)
    out += lp(noise or b"null") + lp(b"null") + bytes([1 if noise else 0])
    out += struct.pack("<II", 0, 0)
    out += lp(b"" if exact is None else b"\x01" + exact.encode())
    out += bytes([started, saw_decimal, complete])
    out += struct.pack("<II", 0, 0)
    out += lp(b"null") + bytes([0])
    return out


def counted(n):
    return agg_state(count=n)


def summed(n, text, decimal_=False, complete=1):
    return agg_state(count=n, exact=text, started=1, saw_decimal=1 if decimal_ else 0,
                     complete=complete)


def window_value(windows):
    """[(key dict, start, end, [aggregate states])]"""
    out = struct.pack("<I", len(windows))
    for key, start, end, aggs in windows:
        out += struct.pack("<qq", end, start) + lp(json.dumps(key).encode())
        out += struct.pack("<I", len(aggs)) + b"".join(aggs)
    return out


PLAN_DOC = sqlplan.classify(plan_of(windows_plan())).document()
SOURCE, ASSIGNER, WINDOW = (PLAN_DOC["state_holders"][k] for k in ("source", "watermarks",
                                                                   "windows"))
SINK_ID = next(o["op_id"] for o in PLAN_DOC["operators"] if o["node"] == "snk_8")
IDENTITY = {"cluster_id": "cluster-a", "topic": "rides", "topic_id": "topic-a", "version": 1}
# Participants: (index, graph node, subtask).
PARTICIPANTS = [(0, "src_0", 0), (1, "src_0", 1), (2, "agg_6", 0), (3, "agg_6", 1), (4, "snk_8", 0),
                (5, "snk_8", 1)]


def entry(participant, key, value, key_group=None):
    e = {"participant": participant, "user_key_hex": key.hex(), "value_hex": value.hex()}
    if key_group is not None:
        e["key_group"] = key_group
    return e


def dataset(participants=PARTICIPANTS, backend="file"):
    return {"complete": True, "layout": {"operator_subtasks": True, "statement": "recorded"},
            "participants": [{"index": i, "operator": {"graph_id": n, "subtask": s},
                              "backend": backend, "rows": 0, "sha256": "0" * 64}
                             for i, n, s in participants]}


def catalog(windows=None, watermark=17_000, positions=None, progress=None, extra=()):
    """A two-subtask job's checkpoint as `state-cat --dataset --json` lists it:
    partitions 0 and 2 read by subtask 0, partition 1 by subtask 1."""
    positions = positions or {0: 30, 1: 27, 2: 20}
    progress = progress or {0: 31_000, 1: 27_500, 2: 19_000}
    windows = windows if windows is not None else {
        0: [({"city": "Lisbon"}, 10_000, 20_000, [counted(3), summed(3, "-56.21", True),
                                                  summed(2, "6")])],
        1: [({"city": "Oslo"}, 20_000, 30_000, [counted(1), summed(0, "0"), summed(1, "4")])]}
    source, assigner = [], []
    for p, offset in positions.items():
        source.append(entry(p % 2, b"__kafka_off__:%d" % p, struct.pack("<q", offset)))
    for sub in (0, 1):
        source.append(entry(sub, b"__kafka_identity__", json.dumps(IDENTITY).encode()))
        assigner.append(entry(sub, b"__clink_wm_declared:%d" % sub, b"0,2" if sub == 0 else b"1"))
    for p, greatest in progress.items():
        assigner.append(entry(p % 2, b"__clink_wm_progress:%d:%d" % (p % 2, p),
                              struct.pack("<q", greatest)))
    wm = [entry(2 + sub, b"winrow.wm", struct.pack("<q", watermark or 0) +
                bytes([0 if watermark is None else 1])) for sub in (0, 1)]
    keyed = [entry(2 + sub, json.dumps(ws[0][0]).encode(), window_value(ws), key_group=7 + sub)
             for sub, ws in sorted(windows.items()) if ws]
    slots = [{"op_id": SOURCE, "slot": "<raw>", "scope": "operator", "entries": source},
             {"op_id": ASSIGNER, "slot": "<raw>", "scope": "operator", "entries": assigner},
             {"op_id": WINDOW, "slot": "<raw>", "scope": "operator", "entries": wm},
             {"op_id": WINDOW, "slot": "win", "scope": "keyed", "entries": keyed}]
    return {"complete": True, "checkpoint": 4, "digest": "d" * 64, "slots": slots + list(extra)}


def decoded(**kw):
    return sqlstate.decode(catalog(**kw), dataset(), PLAN_DOC)


class TestState(unittest.TestCase):
    def test_a_checkpoint_decodes_into_the_jobs_logical_state(self):
        st = decoded()
        self.assertTrue(st["complete"])
        self.assertEqual(st["positions"], {"0": 30, "1": 27, "2": 20})
        self.assertEqual(st["progress"], {"0": 31_000, "1": 27_500, "2": 19_000})
        self.assertEqual((st["watermark"], st["watermark_agreed"]), (17_000, True))
        self.assertEqual(st["identity"], {"cluster_id": "cluster-a", "topic": "rides",
                                          "topic_id": "topic-a"})
        lisbon = st["windows"]['{"city":"Lisbon"}|10000|20000']
        self.assertEqual([{k: v for k, v in a.items()} for a in lisbon["aggregates"]],
                         [{"count": 3}, {"sum": "dec:-56.21", "rows": 3}, {"sum": "dec:6", "rows": 2}])
        self.assertEqual((lisbon["subtask"], lisbon["key_group"]), (0, 7))
        oslo = st["windows"]['{"city":"Oslo"}|20000|30000']
        self.assertEqual(oslo["aggregates"][1], {"sum": "null", "rows": 0})
        self.assertEqual((st["undecoded"], st["unread"], st["sink_rows"], st["timers"]),
                         ([], [], 0, []))
        self.assertEqual(st["backends"], ["file"])
        self.assertEqual(st["entries"], 14)

    def test_sums_mean_what_sql_means_by_them(self):
        wide = "12345678901234567890123456789012.345678"            # 38 digits
        cases = ((summed(2, str(I64_MAX)), {"sum": "dec:%d" % I64_MAX, "rows": 2}),
                 # A total of whole numbers outside BIGINT reads NULL and is kept.
                 (summed(2, str(I64_MAX + 1)), {"sum": "null:%d" % (I64_MAX + 1), "rows": 2}),
                 (summed(2, str(-I64_MAX - 2)), {"sum": "null:%d" % (-I64_MAX - 2), "rows": 2}),
                 (summed(2, "19999999999999999.98", True), {"sum": "dec:19999999999999999.98",
                                                            "rows": 2}),
                 (summed(2, "1.50", True), {"sum": "dec:1.5", "rows": 2}),
                 (summed(2, wide, True), {"sum": "dec:" + wide, "rows": 2}),
                 # The same number of whole digits past BIGINT, as a DECIMAL, is a value.
                 (summed(2, str(I64_MAX + 1), True), {"sum": "dec:%d" % (I64_MAX + 1), "rows": 2}),
                 (summed(2, "", True, complete=0), {"sum": "overflowed", "rows": 2}),
                 (summed(0, "0"), {"sum": "null", "rows": 0}))
        for state, meaning in cases:
            st = decoded(windows={0: [({"city": "x"}, 0, 10_000, [counted(2), state, summed(1, "1")])]})
            self.assertEqual(st["undecoded"], [])
            self.assertEqual(st["windows"]['{"city":"x"}|0|10000']["aggregates"][1], meaning)
        # A whole-number total with a fraction is not something the operator writes.
        st = decoded(windows={0: [({"city": "x"}, 0, 10_000, [counted(2), summed(2, "1.5"),
                                                              summed(1, "1")])]})
        self.assertEqual(len(st["undecoded"]), 1)
        self.assertIn("an integer sum with a fraction", st["undecoded"][0])

    def test_a_decimal_is_spelt_digit_for_digit_whatever_the_context_keeps(self):
        a, b = "12345678901234567890123456789.1234", "12345678901234567890123456788.9999"
        with decimal.localcontext() as ctx:
            ctx.prec = 28
            self.assertEqual(format(decimal.Decimal(a).normalize(), "f"),
                             format(decimal.Decimal(b).normalize(), "f"))     # what rounding does
            self.assertEqual(sqlstate.plain(a), a)
            self.assertEqual(sqlstate.plain(b), b)
        for text, spelt in (("1.50", "1.5"), ("-0.00", "0"), ("1E+2", "100"), ("5.00", "5"),
                            ("-0.0005", "-0.0005"), ("1e-5", "0.00001"), ("0010.010", "10.01"),
                            ("9" * 38, "9" * 38), ("-" + "9" * 34 + ".9999", "-" + "9" * 34 + ".9999")):
            self.assertEqual(sqlstate.plain(text), spelt)
        for bad in ("NaN", "Infinity"):
            with self.assertRaises(ValueError):
                sqlstate.plain(bad)

    def test_a_row_another_subtask_holds_a_copy_of_is_counted_and_left_out(self):
        copy_row = {"op_id": ASSIGNER, "slot": "<raw>", "scope": "operator", "entries": [
            entry(1, b"__clink_wm_progress:0:0", struct.pack("<q", 999))]}
        st = decoded(extra=[copy_row])
        self.assertEqual((st["copies"], st["progress"]["0"], st["undecoded"]), (1, 31_000, []))

    def test_a_row_outside_the_encodings_is_listed_never_dropped(self):
        for slot, role, needle in (
                ({"op_id": WINDOW, "slot": "<raw>", "scope": "operator",
                  "entries": [entry(2, b"winrow.session", b"\x00")]}, "windows",
                 "not a row the supported shape writes"),
                ({"op_id": "12345", "slot": "<raw>", "scope": "operator",
                  "entries": [entry(2, b"mystery", b"\x00")]}, "other",
                 "no operator of the plan has this id"),
                ({"op_id": SOURCE, "slot": "<raw>", "scope": "operator",
                  "entries": [entry(0, b"__kafka_off__:9", b"\x01\x02")]}, "source",
                 "a row the Kafka source does not write"),
                ({"op_id": ASSIGNER, "slot": "<raw>", "scope": "operator",
                  "entries": [entry(9, b"__clink_wm_progress:0:0", b"\x00" * 8)]}, "watermarks",
                 "which the dataset does not list")):
            st = decoded(extra=[slot])
            self.assertEqual(len(st["undecoded"]), 1, st["undecoded"])
            self.assertIn(needle, st["undecoded"][0])
            self.assertEqual(st["unread"], [role])

    def test_sink_state_is_counted_as_sink_state(self):
        row = {"op_id": SINK_ID, "slot": "<raw>", "scope": "operator",
               "entries": [entry(4, b"\xffpending.insert", b"{}")]}
        st = decoded(extra=[row])
        self.assertEqual(st["sink_rows"], 1)
        self.assertIn("relocates only a sink that holds none", st["undecoded"][0])

    def test_a_window_whose_layout_is_not_the_documented_one_is_unread(self):
        good = window_value([({"city": "x"}, 0, 10_000, [counted(1), summed(1, "1"), summed(1, "1")])])
        for bad, needle in ((good[:-3], "truncated"), (good + b"\x00", "after the value"),
                            (window_value([({"city": "x"}, 0, 10_000, [counted(1)])]),
                             "1 aggregate state(s) where the plan declares 3")):
            row = {"op_id": WINDOW, "slot": "win", "scope": "keyed",
                   "entries": [entry(3, b'{"city":"x"}', bad, key_group=1)]}
            st = decoded(extra=[row])
            self.assertIn(needle, st["undecoded"][0])
            self.assertEqual(st["unread"], ["windows"])
            self.assertNotIn('{"city":"x"}|0|10000', st["windows"])

    def test_two_subtasks_that_disagree_are_not_read_as_one_state(self):
        clash = {"op_id": SOURCE, "slot": "<raw>", "scope": "operator",
                 "entries": [entry(1, b"__kafka_off__:0", struct.pack("<q", 31))]}
        st = decoded(extra=[clash])
        self.assertIn("partition 0 is at 31 here and at 30", st["undecoded"][0])
        other = dict(IDENTITY, topic_id="topic-b")
        foreign = {"op_id": SOURCE, "slot": "<raw>", "scope": "operator",
                   "entries": [entry(1, b"__kafka_identity__", json.dumps(other).encode())]}
        st = decoded(extra=[foreign])
        self.assertIsNone(st["identity"])
        self.assertIn("different identities", st["undecoded"][0])
        c = catalog()
        c["slots"][2]["entries"][1]["value_hex"] = (struct.pack("<q", 9_000) + b"\x01").hex()
        st = sqlstate.decode(c, dataset(), PLAN_DOC)
        self.assertEqual((st["watermark"], st["watermark_agreed"]), (None, False))

    def test_a_marker_without_operator_subtasks_cannot_be_decoded(self):
        d = dataset()
        d["layout"] = {"operator_subtasks": False, "statement": "an older marker"}
        with self.assertRaisesRegex(sqlstate.StateUnsupported, "from v0.16.0"):
            sqlstate.decode(catalog(), d, PLAN_DOC)

    def test_a_truncated_listing_is_refused(self):
        c = catalog()
        c["slots"][3]["truncated"] = True
        with self.assertRaisesRegex(sqlstate.StateUnsupported, "truncated"):
            sqlstate.decode(c, dataset(), PLAN_DOC)


class TestStateDiff(unittest.TestCase):
    def test_equal_states_are_equal_whatever_bytes_hold_them(self):
        a = decoded()
        noisy = {0: [({"city": "Lisbon"}, 10_000, 20_000,
                      [agg_state(count=3, noise=b'"x"'), summed(3, "-56.21", True), summed(2, "6")])],
                 1: [({"city": "Oslo"}, 20_000, 30_000, [counted(1), summed(0, "0"), summed(1, "4")])]}
        b = decoded(windows=noisy)
        d = sqlstate.diff(a, b)
        self.assertTrue(d["equal"])
        self.assertFalse(d["differs"])
        self.assertEqual(len(d["representation"]), 1)
        self.assertIn("same aggregates in different bytes", d["representation"][0])

    def test_a_changed_sum_a_dropped_window_and_a_moved_position_differ(self):
        a = decoded()
        changed = decoded(windows={
            0: [({"city": "Lisbon"}, 10_000, 20_000, [counted(3), summed(3, "-56.20", True),
                                                      summed(2, "6")])],
            1: [({"city": "Oslo"}, 20_000, 30_000, [counted(1), summed(0, "0"), summed(1, "4")])]})
        d = sqlstate.diff(a, changed, "baseline", "candidate")
        self.assertEqual((d["equal"], d["differs"]), (False, True))
        self.assertEqual(d["sections"]["open windows"]["different"], 1)
        dropped = decoded(windows={0: [], 1: [({"city": "Oslo"}, 20_000, 30_000, [
            counted(1), summed(0, "0"), summed(1, "4")])]})
        d = sqlstate.diff(a, dropped, "baseline", "candidate")
        self.assertEqual((d["differs"], d["sections"]["open windows"]["missing"]), (True, 1))
        self.assertIn("open windows: 1 differ (1 missing, 0 unexpected)", sqlstate.describe(d))
        moved = decoded(positions={0: 30, 1: 26, 2: 20})
        d = sqlstate.diff(a, moved, "baseline", "candidate")
        self.assertTrue(d["differs"])
        self.assertIn("source positions: 1 of 3 partition(s) differ, first partition 1",
                      sqlstate.describe(d))
        lost = decoded(watermark=None)
        d = sqlstate.diff(a, lost, "baseline", "candidate")
        self.assertTrue(d["differs"])
        self.assertFalse(d["sections"]["window watermark"]["equal"])

    def test_a_value_absent_where_rows_were_not_read_is_not_a_difference(self):
        a = decoded()
        bad = window_value([({"city": "Lisbon"}, 10_000, 20_000, [counted(3)])])
        unread = catalog(windows={0: [], 1: [({"city": "Oslo"}, 20_000, 30_000, [
            counted(1), summed(0, "0"), summed(1, "4")])]},
            extra=[{"op_id": WINDOW, "slot": "win", "scope": "keyed",
                    "entries": [entry(2, b'{"city":"Lisbon"}', bad, key_group=7)]}])
        b = sqlstate.decode(unread, dataset(), PLAN_DOC)
        d = sqlstate.diff(a, b, "baseline", "candidate")
        self.assertEqual((d["equal"], d["differs"]), (False, False))
        self.assertIn("candidate", d["undecoded"])
        # A value both sides read and that differs is still a difference.
        b2 = sqlstate.decode(dict(unread, slots=[
            dict(s, entries=[dict(e, value_hex=struct.pack("<q", 99).hex())
                             if e["user_key_hex"] == b"__kafka_off__:1".hex() else e
                             for e in s["entries"]]) for s in unread["slots"]]),
            dataset(), PLAN_DOC)
        d = sqlstate.diff(a, b2, "baseline", "candidate")
        self.assertTrue(d["differs"])

    def test_a_lost_timer_is_a_difference(self):
        a = decoded()
        a["timers"] = ["agg_6|event|20000|6b"]
        b = decoded()
        d = sqlstate.diff(a, b, "baseline", "candidate")
        self.assertTrue(d["differs"])
        self.assertEqual(d["sections"]["timers"]["missing_count"], 1)
        # Held twice is not held once.
        b["timers"] = ["agg_6|event|20000|6b", "agg_6|event|20000|6b"]
        d = sqlstate.diff(a, b, "baseline", "candidate")
        self.assertEqual((d["equal"], d["differs"]), (False, True))
        self.assertEqual((d["sections"]["timers"]["missing_count"],
                          d["sections"]["timers"]["unexpected_count"]), (0, 1))

    def window_of(self, state):
        return decoded(windows={0: [({"city": "x"}, 0, 10_000, [counted(2), state, summed(1, "1")])]})

    def test_totals_that_differ_past_28_digits_differ(self):
        a = self.window_of(summed(2, "12345678901234567890123456789.1234", True))
        b = self.window_of(summed(2, "12345678901234567890123456788.9999", True))
        d = sqlstate.diff(a, b, "baseline", "candidate")
        self.assertEqual((d["equal"], d["differs"]), (False, True))
        self.assertEqual(d["sections"]["open windows"]["different"], 1)
        same = self.window_of(summed(2, "12345678901234567890123456789.12340", True))
        self.assertTrue(sqlstate.diff(a, same, "baseline", "candidate")["equal"])

    def test_sums_that_all_read_null_are_not_thereby_the_same_state(self):
        # Each of these reads NULL today. What is added next tells them apart, so they do.
        states = [summed(2, str(I64_MAX + 7)), summed(2, str(I64_MAX + 900)), summed(0, "0"),
                  summed(2, "", True, complete=0)]
        decoded_ = [self.window_of(s) for s in states]
        for i, a in enumerate(decoded_):
            for j, b in enumerate(decoded_):
                d = sqlstate.diff(a, b, "baseline", "candidate")
                self.assertEqual(d["equal"], i == j, (i, j))
                self.assertEqual(d["differs"], i != j, (i, j))

    def test_a_subtask_without_its_watermark_row_does_not_agree_by_being_absent(self):
        a = decoded()
        b = decoded()
        del b["watermarks"]["1"]
        self.assertEqual((b["watermark"], a["watermark"]), (17_000, 17_000))
        d = sqlstate.diff(a, b, "baseline", "candidate")
        self.assertEqual((d["equal"], d["differs"]), (False, True))
        self.assertFalse(d["sections"]["window watermark"]["equal"])
        self.assertIn("window watermark", sqlstate.describe(d))
        self.assertIn('"1": 17000', sqlstate.describe(d))


# ---- against the reference, and between builds ------------------------------------------

COLUMNS = [("city", "String"), ("window_start", "Int64"), ("window_end", "Int64"),
           ("rides", "Int64"), ("takings", "Nullable(Decimal(38, 2))"), ("seats", "Nullable(Int64)")]


def ref_window(city, start, rides, takings, seats, **seats_says):
    return {"key": {"city": city}, "start": start, "end": start + 10_000, "aggregates": [
        {"column": "rides", "count": rides}, {"column": "takings", "sum": takings},
        dict({"column": "seats", "sum": seats}, **seats_says)]}


def reference(rows=(), left_out=(), final_windows=(), final_left_out=(), final_watermark=17_000,
              bound=17_000, established=True):
    at = {"established": established, "why": "" if established else "no history",
          "positions": {"0": 30, "1": 27, "2": 20},
          "greatest_ms": {"0": 31_000, "1": 27_500, "2": 19_000}, "source_bound_ms": bound,
          "watermark_ms": 17_000, "undetermined": [],
          "windows": [ref_window("Lisbon", 10_000, 3, "-56.21", "6"),
                      ref_window("Oslo", 20_000, 1, None, "4")]}
    final = {"positions": {"0": 30, "1": 27, "2": 20},
             "greatest_ms": {"0": 31_000, "1": 27_500, "2": 19_000},
             "watermark_ms": final_watermark, "windows": list(final_windows) or at["windows"],
             "left_out": list(final_left_out), "unexercised": {"windows": []},
             "progress": {"decisive": [], "superseded": [0, 1, 2], "idle": []}}
    return {"savepoint": at, "final": final,
            "continuation": {"columns": [c[0] for c in COLUMNS],
                             "identity": ["city", "window_start", "window_end"],
                             "rows": [list(r) for r in rows], "left_out": list(left_out)}}


ROW_A = ("SQuito", "I0", "I10000", "I2", "D1250@2", "I3")
ROW_B = ("SPerth", "I0", "I10000", "I1", "N", "N")


class TestAgainstTheReference(unittest.TestCase):
    def test_the_savepoint_equals_the_reference(self):
        verdict, text, details = sqlcompare.savepoint_verdict(reference(), decoded(), PLAN_DOC)
        self.assertEqual(verdict, PASSED, text)
        self.assertIn("2 open window(s)", text)
        self.assertTrue(details["windows"]["equal"])

    def test_a_savepoint_that_is_not_the_references_fails_with_what_differs(self):
        for state, needle in (
                (decoded(positions={0: 30, 1: 28, 2: 20}), "source positions: partition 1 is at 28"),
                (decoded(progress={0: 31_000, 1: 27_500, 2: 18_000}), "watermark progress"),
                (decoded(windows={0: [], 1: [({"city": "Oslo"}, 20_000, 30_000, [
                    counted(1), summed(0, "0"), summed(1, "4")])]}), "open windows: 1 differ (1 missing"),
                (decoded(watermark=17_001), "records the watermark 17001, and its source positions "
                                            "allow at most 17000")):
            verdict, text, _ = sqlcompare.savepoint_verdict(reference(), state, PLAN_DOC)
            self.assertEqual(verdict, FAILED)
            self.assertIn(needle, text)

    def test_a_savepoint_without_its_watermark_is_named_as_that(self):
        ref = reference()
        ref["savepoint"]["windows"].append(ref_window("Turin", 0, 1, "1.00", "1"))
        verdict, text, _ = sqlcompare.savepoint_verdict(ref, decoded(watermark=None), PLAN_DOC)
        self.assertEqual(verdict, FAILED)
        self.assertIn("records no window watermark", text)

    def test_no_history_is_not_established_never_a_pass(self):
        verdict, text, _ = sqlcompare.savepoint_verdict(reference(established=False), decoded(),
                                                        PLAN_DOC)
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("not established: no history", text)
        verdict, _, _ = sqlcompare.reference_verdict(reference(established=False), [], decoded(),
                                                     PLAN_DOC, COLUMNS)
        self.assertEqual(verdict, UNAVAILABLE)

    def test_unread_rows_alone_are_unsupported_and_beside_a_difference_still_a_failure(self):
        junk = {"op_id": "12345", "slot": "<raw>", "scope": "operator",
                "entries": [entry(2, b"mystery", b"\x00")]}
        verdict, text, _ = sqlcompare.savepoint_verdict(reference(), decoded(extra=[junk]), PLAN_DOC)
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("do not read 1 row(s)", text)
        verdict, text, _ = sqlcompare.savepoint_verdict(
            reference(), decoded(extra=[junk], positions={0: 30, 1: 28, 2: 20}), PLAN_DOC)
        self.assertEqual(verdict, FAILED)

    def test_output_is_a_multiset_of_typed_rows(self):
        ref = reference(rows=[ROW_A, ROW_B])
        verdict, text, _ = sqlcompare.reference_verdict(ref, [ROW_B, ROW_A], decoded(), PLAN_DOC,
                                                        COLUMNS)
        self.assertEqual(verdict, PASSED, text)
        for rows, needle in (([ROW_A], "1 missing, 0 unexpected"),
                             ([ROW_A, ROW_B, ROW_B], "0 missing, 1 unexpected"),
                             ([ROW_A, ROW_B[:4] + ("D0@2", "N")], "1 missing, 1 unexpected")):
            verdict, text, _ = sqlcompare.reference_verdict(ref, rows, decoded(), PLAN_DOC, COLUMNS)
            self.assertEqual(verdict, FAILED)
            self.assertIn(needle, text)

    def test_a_final_state_that_differs_fails_whatever_the_rows_say(self):
        ref = reference(rows=[ROW_A], final_watermark=20_000)
        verdict, text, _ = sqlcompare.reference_verdict(ref, [ROW_A], decoded(), PLAN_DOC, COLUMNS)
        self.assertEqual(verdict, FAILED)
        self.assertIn("the final watermark is 17000, the reference's 20000", text)

    def test_a_window_the_evidence_does_not_decide_is_left_out_on_both_sides(self):
        undecided = {"identity": ["SPerth", "I0", "I10000"], "status": "undetermined",
                     "why": "the record at 0@36 arrived between"}
        ref = reference(rows=[ROW_A], left_out=[undecided])
        for rows in ([ROW_A], [ROW_A, ROW_B], [ROW_A, ROW_B[:3] + ("I9", "N", "N")]):
            verdict, text, details = sqlcompare.reference_verdict(ref, rows, decoded(), PLAN_DOC,
                                                                  COLUMNS)
            self.assertEqual(verdict, UNAVAILABLE)
            self.assertIn("not established for 1 window(s)", text)
            self.assertEqual(details["rows_of_left_out_windows"], len(rows) - 1)
        # A known mismatch elsewhere stays a failure.
        verdict, text, _ = sqlcompare.reference_verdict(ref, [ROW_B], decoded(), PLAN_DOC, COLUMNS)
        self.assertEqual(verdict, FAILED)
        self.assertIn("1 missing", text)

    def one_window(self, seats_state, **seats_says):
        """A state and a reference of one window whose SUM of seats is given each way."""
        state = decoded(windows={0: [({"city": "Lisbon"}, 10_000, 20_000, [
            counted(3), summed(3, "-56.21", True), seats_state])]})
        ref = reference()
        ref["savepoint"]["windows"] = [ref_window("Lisbon", 10_000, 3, "-56.21", **seats_says)]
        return ref, state

    def test_a_sum_is_one_of_five_things_and_the_reference_says_which(self):
        past = I64_MAX + 5
        agree = ((summed(2, "6"), {"seats": "6"}),
                 (summed(0, "0"), {"seats": None}),
                 (summed(2, str(past)), {"seats": str(past), "reads": "null"}),
                 (summed(2, "", True, complete=0), {"seats": None, "overflowed": True}))
        for state, says in agree:
            ref, st = self.one_window(state, **says)
            verdict, text, _ = sqlcompare.savepoint_verdict(ref, st, PLAN_DOC)
            self.assertEqual(verdict, PASSED, text)
        # Each state against what every other one means: never equal.
        for i, (state, _) in enumerate(agree):
            for j, (_, says) in enumerate(agree):
                if i == j:
                    continue
                ref, st = self.one_window(state, **says)
                verdict, text, _ = sqlcompare.savepoint_verdict(ref, st, PLAN_DOC)
                self.assertEqual(verdict, FAILED, (i, j, text))
                self.assertIn("open windows: 1 differ", text)
        # A total outside BIGINT is compared digit for digit, though it reads NULL either way.
        ref, st = self.one_window(summed(2, str(past)), seats=str(past + 1), reads="null")
        verdict, text, _ = sqlcompare.savepoint_verdict(ref, st, PLAN_DOC)
        self.assertEqual(verdict, FAILED)
        self.assertIn('"seats": "null:%d"' % past, text)
        self.assertIn('"seats": "null:%d"' % (past + 1), text)

    def test_a_sum_the_reference_states_no_known_way_is_not_read(self):
        for says in ({"seats": 6}, {"seats": "6", "reads": "zero"}, {"seats": "6", "overflowed": True},
                     {"seats": None, "reads": "null"}, {"seats": "six"},
                     {"seats": None, "overflowed": True, "undetermined": True}):
            ref, st = self.one_window(summed(2, "6"), **says)
            with self.assertRaisesRegex(sqlcompare.ReferenceInvalid, "cannot be read"):
                sqlcompare.savepoint_verdict(ref, st, PLAN_DOC)
        # A SUM the reference leaves undetermined is in a window it lists as left out.
        ref, st = self.one_window(summed(2, "6"), seats=None, undetermined=True)
        with self.assertRaisesRegex(sqlcompare.ReferenceInvalid, "does not list the window"):
            sqlcompare.savepoint_verdict(ref, st, PLAN_DOC)
        ref["savepoint"]["undetermined"] = list(ref["savepoint"]["windows"])
        verdict, text, _ = sqlcompare.savepoint_verdict(ref, st, PLAN_DOC)
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("leaves undetermined", text)

    def test_a_window_the_evidence_does_not_decide_is_still_written_once(self):
        undecided = {"identity": ["SPerth", "I0", "I10000"], "status": "undetermined", "why": "x"}
        ref = reference(rows=[ROW_A], left_out=[undecided])
        other = ROW_B[:3] + ("I9", "N", "N")
        for rows in ([ROW_A, ROW_B, ROW_B], [ROW_A, ROW_B, other]):
            verdict, text, details = sqlcompare.reference_verdict(ref, rows, decoded(), PLAN_DOC,
                                                                  COLUMNS)
            self.assertEqual(verdict, FAILED)
            self.assertIn('the window ["SPerth", "I0", "I10000"]', text)
            self.assertIn("was written 2 times", text)
            self.assertEqual(details["left_out_windows_written_twice"],
                             [[["SPerth", "I0", "I10000"], 2]])
        # Between the builds the same holds, whichever of them did it.
        for base, cand, who in (([ROW_A, ROW_B], [ROW_A, ROW_B, other], "candidate"),
                                ([ROW_A, ROW_B, ROW_B], [ROW_A, other], "baseline")):
            verdict, text, _ = sqlcompare.output_verdict(base, cand, ref, COLUMNS)
            self.assertEqual(verdict, FAILED)
            self.assertIn("the %s wrote the window" % who, text)

    def records_case(self, rows, stated, left=1):
        columns = [("scan_id", "Int64"), ("weight_kg", "Float64")]
        state = {"positions": {"0": 9, "1": 4}, "progress": {}, "watermark": None,
                 "watermark_agreed": True, "windows": {}, "undecoded": [], "unread": []}
        ref = {"savepoint": {"established": True, "why": "", "positions": {"0": 5, "1": 4}},
               "final": {"positions": {"0": 9, "1": 4}},
               "continuation": {"columns": ["scan_id", "weight_kg"], "identity": None,
                                "rows": [list(r) for r in stated],
                                "left_out": [{"identity": ["0@7"], "status": "unrepresentable",
                                              "why": "weight_kg cannot hold 0.1 exactly"}] * left}}
        return sqlcompare.reference_verdict(ref, rows, state, {"kind": "records"}, columns)

    def test_a_record_wise_row_the_reference_could_not_state_does_not_hide_a_mismatch(self):
        a, b, x, y = ("I1", "F1"), ("I2", "F2"), ("I3", "F3"), ("I4", "F4")
        # The rows it states are there, with one more: the one it could not state.
        verdict, text, _ = self.records_case([a, b, x], [a, b])
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("could not state 1 row(s) exactly", text)
        self.assertIn("the 2 it states are all among the 3 written", text)
        # A build that did not write that row at all is no different, as far as is known.
        self.assertEqual(self.records_case([a, b], [a, b])[0], UNAVAILABLE)
        # A row it states is missing: a known mismatch, whatever else is open.
        verdict, text, _ = self.records_case([a, x], [a, b])
        self.assertEqual(verdict, FAILED)
        self.assertIn("1 of those it states are missing", text)
        self.assertIn('first missing ["I2", "F2"]', text)
        # More rows than those it states and those it left out together.
        verdict, text, _ = self.records_case([a, b, x, y], [a, b])
        self.assertEqual(verdict, FAILED)
        self.assertIn("2 row(s) are not among them", text)
        # Nothing left out: an ordinary comparison.
        self.assertEqual(self.records_case([a, b], [a, b], left=0)[0], PASSED)
        self.assertEqual(self.records_case([a, b, x], [a, b], left=0)[0], FAILED)

    def test_what_the_continuation_leaves_unexercised_is_not_established(self):
        ref = reference()
        verdict, text, details = sqlcompare.exercised_verdict(ref, PLAN_DOC)
        self.assertEqual(verdict, PASSED, text)
        self.assertEqual(details["windows_open_at_the_savepoint"], 2)
        self.assertIn("every window open at the savepoint (2) is put to use", text)
        ref["final"]["unexercised"] = {"windows": [ref_window("Oslo", 20_000, 1, None, "4")]}
        verdict, text, details = sqlcompare.exercised_verdict(ref, PLAN_DOC)
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("not established for 1 of the 2 window(s) open at the savepoint", text)
        self.assertIn('{"city":"Oslo"}|20000|30000', text)
        self.assertIn("until the watermark passes 30000", text)
        self.assertEqual(details["unexercised_windows"], 1)
        # A reference that does not say is not taken to have said "none".
        for said in (None, {}, {"windows": [{"key": {}}]}, {"windows": None}):
            ref["final"]["unexercised"] = said
            with self.assertRaisesRegex(sqlcompare.ReferenceInvalid, "does not say what"):
                sqlcompare.exercised_verdict(ref, PLAN_DOC)
        ref["final"]["unexercised"] = {"windows": []}
        for said in (None, {}, {"decisive": [], "superseded": []},
                     {"decisive": ["x"], "superseded": [], "idle": []}):
            ref["final"]["progress"] = said
            with self.assertRaisesRegex(sqlcompare.ReferenceInvalid, "restored watermark progress"):
                sqlcompare.exercised_verdict(ref, PLAN_DOC)

    def test_restored_watermark_progress_is_stated_and_decides_no_verdict(self):
        ref = reference()
        # Every partition's own records supersede its restored progress: the windows
        # decide the verdict, and the reason says what the result does not depend on.
        verdict, text, details = sqlcompare.exercised_verdict(ref, PLAN_DOC)
        self.assertEqual(verdict, PASSED)
        self.assertIn("Watermark progress, of which no verdict is drawn: the watermark's end "
                      "does not depend on that of partition(s) 0, 1, 2, whose own records since "
                      "supersede it: a job that restored without it would give the same result",
                      text)
        self.assertEqual(details["watermark_progress"],
                         {"decisive": [], "superseded": [0, 1, 2], "idle": []})
        ref["final"]["progress"] = {"decisive": [0], "superseded": [2], "idle": [1]}
        verdict, text, details = sqlcompare.exercised_verdict(ref, PLAN_DOC)
        self.assertEqual(verdict, PASSED)
        self.assertIn("the watermark's end depends on the restored progress of partition(s) 0; "
                      "and not on that of partition(s) 2, whose own records since supersede it, "
                      "or of partition(s) 1, which deliver nothing while the watermark stays "
                      "where the savepoint left it", text)
        # Beside windows that are not put to use it is still said, and still decides nothing.
        ref["final"]["unexercised"] = {"windows": [ref_window("Oslo", 20_000, 1, None, "4")]}
        verdict, text, _ = sqlcompare.exercised_verdict(ref, PLAN_DOC)
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("depends on the restored progress of partition(s) 0", text)
        ref = reference()
        ref["final"]["progress"] = {"decisive": [], "superseded": [], "idle": []}
        self.assertIn("no partition had watermark progress at the savepoint",
                      sqlcompare.exercised_verdict(ref, PLAN_DOC)[1])
        self.assertEqual(sqlcompare.exercised_verdict(reference(established=False), PLAN_DOC)[0],
                         UNAVAILABLE)
        # A record-wise job holds nothing a continuation could leave untouched.
        self.assertEqual(sqlcompare.exercised_verdict({"savepoint": {}}, {"kind": "records"})[0],
                         PASSED)

    def test_a_result_for_another_scope_is_not_this_checks_reference(self):
        req = sqlcompare.request("windows", "/x/log", "a" * 64, 2, {0: 30, 1: 27}, 17_000,
                                 {0: 48, 1: 53}, {"mode": "from-job-start"}, COLUMNS)
        good = dict(reference(), format=sqlcompare.RESULT_FORMAT, version=sqlcompare.RESULT_VERSION,
                    kind="windows", scope={
                        "log_sha256": "a" * 64, "parallelism": 2, "savepoint": {"0": 30, "1": 27},
                        "savepoint_watermark_ms": 17_000, "to": {"0": 48, "1": 53},
                        "history": {"mode": "from-job-start"}})
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "result.json")

            def load(doc):
                with open(path, "w") as f:
                    json.dump(doc, f)
                return sqlcompare.load_result(path, req)

            self.assertEqual(load(good)["kind"], "windows")
            for mutate, needle in (
                    (lambda x: x["scope"].update(log_sha256="b" * 64), "another scope: its log_sha256"),
                    (lambda x: x["scope"].update(savepoint={"0": 29, "1": 27}), "its savepoint"),
                    (lambda x: x["scope"].update(savepoint_watermark_ms=None), "savepoint_watermark_ms"),
                    (lambda x: x["scope"].update(to={"0": 48, "1": 52}), "its to"),
                    (lambda x: x["scope"].update(history={"mode": "none"}), "read history as"),
                    (lambda x: x.update(version=1), "version 1"),
                    (lambda x: x.update(kind="records"), "computed 'records'"),
                    (lambda x: x.pop("final"), "no final section")):
                doc = copy.deepcopy(good)
                mutate(doc)
                with self.assertRaisesRegex(sqlcompare.ReferenceInvalid, needle):
                    load(doc)
            with self.assertRaisesRegex(sqlcompare.ReferenceInvalid, "no readable result"):
                sqlcompare.load_result(os.path.join(d, "absent.json"), req)


class TestBetweenBuilds(unittest.TestCase):
    def test_rows_equal_as_a_multiset_pass_and_a_duplicate_does_not(self):
        verdict, _, _ = sqlcompare.output_verdict([ROW_A, ROW_B], [ROW_B, ROW_A], None, COLUMNS)
        self.assertEqual(verdict, PASSED)
        verdict, text, _ = sqlcompare.output_verdict([ROW_A, ROW_B], [ROW_A, ROW_B, ROW_B], None,
                                                     COLUMNS)
        self.assertEqual(verdict, FAILED)
        self.assertIn("0 missing, 1 unexpected", text)
        verdict, text, _ = sqlcompare.output_verdict([ROW_A, ROW_B], [ROW_A], None, COLUMNS)
        self.assertEqual(verdict, FAILED)
        self.assertIn("first missing", text)

    def test_two_builds_that_agree_are_not_thereby_right(self):
        # Both builds wrote the same wrong row: equivalence passes, the reference fails.
        wrong = ROW_A[:3] + ("I3", "D1250@2", "I3")
        verdict, _, _ = sqlcompare.output_verdict([wrong], [wrong], reference(rows=[ROW_A]), COLUMNS)
        self.assertEqual(verdict, PASSED)
        verdict, _, _ = sqlcompare.reference_verdict(reference(rows=[ROW_A]), [wrong], decoded(),
                                                     PLAN_DOC, COLUMNS)
        self.assertEqual(verdict, FAILED)

    def test_a_difference_only_in_undecided_windows_is_not_established(self):
        undecided = {"identity": ["SPerth", "I0", "I10000"], "status": "undetermined", "why": "x"}
        ref = reference(rows=[ROW_A], left_out=[undecided])
        verdict, text, _ = sqlcompare.output_verdict([ROW_A, ROW_B], [ROW_A], ref, COLUMNS)
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("does not decide", text)
        verdict, _, _ = sqlcompare.output_verdict([ROW_A, ROW_B], [ROW_B], ref, COLUMNS)
        self.assertEqual(verdict, FAILED)
        # Without a reference nothing says a window is undecided.
        verdict, _, _ = sqlcompare.output_verdict([ROW_A, ROW_B], [ROW_A], None, COLUMNS)
        self.assertEqual(verdict, FAILED)

    def test_logical_state_decides_and_representation_does_not(self):
        a = decoded()
        verdict, text, _ = sqlcompare.state_verdict(a, decoded(), None, PLAN_DOC, PLAN_DOC)
        self.assertEqual(verdict, PASSED, text)
        verdict, text, _ = sqlcompare.state_verdict(a, decoded(positions={0: 30, 1: 26, 2: 20}),
                                                    None, PLAN_DOC, PLAN_DOC)
        self.assertEqual(verdict, FAILED)
        junk = {"op_id": "12345", "slot": "<raw>", "scope": "operator",
                "entries": [entry(2, b"mystery", b"\x00")]}
        verdict, text, _ = sqlcompare.state_verdict(a, decoded(extra=[junk]), None, PLAN_DOC,
                                                    PLAN_DOC)
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("were not compared", text)

    def test_states_that_differ_only_in_an_undecided_window_are_not_established(self):
        a = decoded()
        b = decoded(windows={
            0: [({"city": "Lisbon"}, 10_000, 20_000, [counted(4), summed(4, "-50.00", True),
                                                      summed(3, "8")])],
            1: [({"city": "Oslo"}, 20_000, 30_000, [counted(1), summed(0, "0"), summed(1, "4")])]})
        left = [{"window": ref_window("Lisbon", 10_000, 4, "-50.00", "8"), "why": "x"}]
        ref = reference(final_left_out=left)
        verdict, text, _ = sqlcompare.state_verdict(a, b, ref, PLAN_DOC, PLAN_DOC)
        self.assertEqual(verdict, UNAVAILABLE)
        verdict, _, _ = sqlcompare.state_verdict(a, b, reference(), PLAN_DOC, PLAN_DOC)
        self.assertEqual(verdict, FAILED)


# ---- the verdict ------------------------------------------------------------------------

class TestSqlVerdict(unittest.TestCase):
    def report(self, verdict=PASSED):
        r = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, sqlgate.SCOPE)
        for cid, _ in SQL_REQUIRED:
            r.set(cid, verdict, "x")
        return r

    def test_every_required_check_passed_is_a_pass(self):
        r = self.report()
        self.assertEqual(r.result(), ("passed", 0))
        self.assertIn("it is not a claim that every job", r.document()["scope"])

    def test_two_builds_agreeing_do_not_establish_correctness(self):
        r = self.report()
        r.set("reference.candidate", FAILED, "output: 1 missing")
        self.assertEqual(r.result(), ("failed", 1))

    def test_a_missing_reference_is_not_a_pass(self):
        for check in ("reference.savepoint", "reference.candidate"):
            r = self.report()
            r.set(check, UNAVAILABLE, "no reference program was selected")
            self.assertEqual(r.result(), ("not established", 3))

    def test_a_known_mismatch_stays_a_failure_beside_what_could_not_complete(self):
        r = self.report()
        r.set("behaviour.output", FAILED, "1 missing")
        r.set("recovery.candidate", UNAVAILABLE, "timeout")
        r.set("reference.candidate", UNSUPPORTED, "unread rows")
        self.assertEqual(r.result(), ("failed", 1))

    def test_unsupported_is_never_a_pass_or_a_failure(self):
        r = self.report()
        r.set("plan.supported", UNSUPPORTED, "a join")
        self.assertEqual(r.result(), ("not established", 3))

    def test_the_baselines_own_result_is_reported_and_does_not_decide(self):
        r = self.report()
        r.set("reference.baseline", FAILED, "the baseline is wrong")
        r.set("state.raw", FAILED, "bytes differ")
        self.assertEqual(r.result(), ("passed", 0))
        shown = {c["id"]: c for c in r.document()["checks"]}
        self.assertEqual(shown["reference.baseline"]["verdict"], FAILED)
        self.assertTrue(shown["reference.baseline"]["informational"])

    def test_a_continuation_that_leaves_restored_state_unexercised_is_not_a_pass(self):
        self.assertIn("restore.exercised", [cid for cid, _ in SQL_REQUIRED])
        ids = [cid for cid, _ in SQL_REQUIRED]
        self.assertLess(ids.index("reference.savepoint"), ids.index("restore.exercised"))
        self.assertLess(ids.index("restore.exercised"), ids.index("restore.baseline"))
        r = self.report()
        r.set("restore.exercised", UNAVAILABLE, "not established for 2 of the 12 window(s)")
        self.assertEqual(r.result(), ("not established", 3))
        # And beside a known mismatch, the mismatch stays the result.
        r.set("behaviour.state", FAILED, "1 window differs")
        self.assertEqual(r.result(), ("failed", 1))

    def test_an_error_of_the_checks_own_leaves_what_it_had_not_checked_unavailable(self):
        r = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, sqlgate.SCOPE)
        r.set("evidence.integrity", PASSED, "x")
        try:
            raise KeyError("watermark")
        except KeyError as e:
            why = sqlgate._own_error(r, e)
        r.fill_unavailable("not run: " + why)
        self.assertEqual(r.result(), ("not established", 3))
        self.assertIn("stopped on an error of its own (KeyError: 'watermark')",
                      r.checks["restore.candidate"]["reason"])
        self.assertEqual(r.facts["error"]["type"], "KeyError")
        self.assertIn("raise KeyError", r.facts["error"]["traceback"])
        # A mismatch already found is still the result.
        r = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, sqlgate.SCOPE)
        r.set("behaviour.output", FAILED, "1 missing")
        r.fill_unavailable("not run: " + why)
        self.assertEqual(r.result(), ("failed", 1))

    def test_what_did_not_run_is_unavailable(self):
        r = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, sqlgate.SCOPE)
        r.set("evidence.integrity", PASSED, "x")
        r.set("restore.baseline", FAILED, "a fresh start")
        r.fill_unavailable("not run: an earlier step could not complete")
        self.assertEqual(r.result(), ("failed", 1))
        self.assertEqual(r.verdict("restore.candidate"), UNAVAILABLE)


# ---- the evidence, bound to what the caller gives ---------------------------------------

DDL = b"CREATE TABLE city_fares (city String) ENGINE = MergeTree ORDER BY city;\n"


class TestSqlEvidence(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.addCleanup(self._tmp.cleanup)
        self.sql = os.path.join(self.tmp, "job.sql")
        self.ddl = os.path.join(self.tmp, "destination.sql")
        self.ref = os.path.join(self.tmp, "ride_reference.py")
        for path, data in ((self.sql, SQL.encode()), (self.ddl, DDL),
                           (self.ref, b"# the reference\n")):
            with open(path, "wb") as f:
                f.write(data)
        self.root = os.path.join(self.tmp, "evidence")
        self.digest = self.write()

    def write(self, version=SQL_EVIDENCE_VERSION, **changes):
        root = self.root
        os.makedirs(os.path.join(root, "checkpoint"))
        os.makedirs(os.path.join(root, "reference"))
        for name, src in (("job.sql", self.sql), ("destination.sql", self.ddl),
                          (os.path.join("reference", "ride_reference.py"), self.ref)):
            with open(src, "rb") as f, open(os.path.join(root, name), "wb") as g:
                g.write(f.read())
        plan = plan_of(windows_plan())
        with open(os.path.join(root, "plan.json"), "w") as f:
            f.write(plan.text + "\n")
        with open(os.path.join(root, "checkpoint", "dataset.json"), "w") as f:
            json.dump(dataset(), f)
        retained_log.write(os.path.join(root, "source"), "rides", "cluster-a", "topic-a", {
            0: (0, 3, log_records([b"a", b"b", b"c"])), 1: (0, 1, log_records([b"x"]))})

        def sha(rel):
            with open(os.path.join(root, rel), "rb") as f:
                return hashlib.sha256(f.read()).hexdigest()

        doc = {"kind": "sql",
               "definition": {"format": sqlgate.DEFINITION_FORMAT,
                              "version": sqlgate.DEFINITION_VERSION,
                              "sql": {"file": "job.sql", "sha256": sha("job.sql")},
                              "parallelism": 2,
                              "destination": {"file": "destination.sql",
                                              "sha256": sha("destination.sql"),
                                              "table": "city_fares"},
                              "reference": {"files": {"ride_reference.py": sha(
                                  os.path.join("reference", "ride_reference.py"))}},
                              "history": {"mode": "from-job-start", "from": {"0": 0, "1": 0},
                                          "state": None, "state_sha256": None}},
               "plan": {"file": "plan.json", "sha256": sha("plan.json"), "document": PLAN_DOC},
               "checkpoint": {"job": 1, "id": 4, "origin": "imported", "backend": "file",
                              "dataset_digest": sha(os.path.join("checkpoint", "dataset.json")),
                              "participants": [], "state": {"open_windows": 2}},
               "source": {"topic": "rides", "cluster_id": "cluster-a", "topic_id": "topic-a",
                          "log_sha256": sha(os.path.join("source", "log.json")),
                          "savepoint": {"0": 2, "1": 1}, "to": {"0": 3, "1": 1}}}
        for k, v in changes.items():
            if isinstance(v, dict):
                doc[k].update(v)
            else:
                doc[k] = v
        return evidence.write_index(root, doc, version=version)

    def args(self, **kw):
        base = dict(sql=self.sql, parallelism=2, destination_ddl=self.ddl, reference_cmd=None,
                    reference_file=[self.ref], write_reference_state=None,
                    evidence_digest=self.digest)
        base.update(kw)
        return argparse.Namespace(**base)

    def integrity(self, **kw):
        args = self.args(**kw)
        report = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, sqlgate.SCOPE)
        ev = sqlgate._integrity(args, sqlgate.Subject(args, need_ddl=False), report, self.root)
        c = report.checks["evidence.integrity"]
        return ev, c["verdict"], c["reason"]

    def other(self, name, data):
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as f:
            f.write(data)
        return path

    def test_a_whole_set_bound_to_what_is_given_verifies(self):
        ev, verdict, reason = self.integrity()
        self.assertEqual(verdict, PASSED, reason)
        self.assertEqual((ev.parallelism, ev.table, ev.positions, ev.to),
                         (2, "city_fares", {0: 2, 1: 1}, {0: 3, 1: 1}))
        self.assertIn("and the reference given", reason)
        _, verdict, reason = self.integrity(reference_file=[], parallelism=None, destination_ddl=None)
        self.assertEqual(verdict, PASSED)
        self.assertIn("no reference was given to bind", reason)

    def test_evidence_for_another_sql_configuration_or_reference_fails(self):
        for kw, needle in (
                (dict(sql=self.other("other.sql", SQL.encode() + b"-- edited\n")),
                 "was made for the SQL"),
                (dict(parallelism=3), "taken at parallelism 2, not the 3 given"),
                (dict(destination_ddl=self.other("other.ddl", DDL + b"-- edited\n")),
                 "another destination definition"),
                (dict(reference_file=[self.other("x_reference.py", b"# other\n")]),
                 "the reference given is not the one the evidence binds")):
            ev, verdict, reason = self.integrity(**kw)
            self.assertIsNone(ev)
            self.assertEqual(verdict, FAILED, reason)
            self.assertIn(needle, reason)

    def test_a_changed_reference_of_the_same_name_fails(self):
        with open(self.ref, "ab") as f:
            f.write(b"# changed since\n")
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, FAILED)
        self.assertIn("ride_reference.py differs", reason)

    def test_a_wrong_digest_a_changed_file_and_a_stray_file_fail(self):
        _, verdict, reason = self.integrity(evidence_digest="0" * 64)
        self.assertEqual(verdict, FAILED)
        self.assertIn("not the evidence that was recorded", reason)
        with open(os.path.join(self.root, "source", "partition-0.jsonl"), "ab") as f:
            f.write(b"\n")
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, FAILED)
        self.assertIn("truncated or extended", reason)

    def test_a_file_the_index_does_not_list_fails(self):
        with open(os.path.join(self.root, "reference", "extra.py"), "w") as f:
            f.write("x")
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, FAILED)
        self.assertIn("the index does not list", reason)

    def test_the_compiled_jobs_set_is_named_as_that(self):
        import shutil
        shutil.rmtree(self.root)
        self.digest = self.write(version=EVIDENCE_VERSION)
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("check it with --test", reason)

    def test_a_later_definition_or_format_is_unsupported(self):
        import shutil
        shutil.rmtree(self.root)
        self.digest = self.write(definition={"version": 2})
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("this release reads clink-upgrade-sql version 1", reason)
        shutil.rmtree(self.root)
        self.digest = self.write(version=9)
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("version 9", reason)

    def rewritten(self, **changes):
        import shutil
        shutil.rmtree(self.root)
        self.digest = self.write(**changes)
        return self.integrity()

    def test_an_index_names_nothing_outside_its_own_set(self):
        # Each of these is a path, an argument or a name somewhere later. The digest says
        # the index is the one recorded, not that what it names is safe to use.
        whole = {"mode": "reference-state", "from": {"0": 0}, "state_sha256": "a" * 64}
        for changes, needle in (
                (dict(definition={"history": dict(whole, state="../../outside.json")}),
                 "definition.history.state '../../outside.json' is not reference-state.json"),
                (dict(definition={"history": dict(whole, state="/etc/hosts")}),
                 "definition.history.state '/etc/hosts'"),
                (dict(definition={"history": {"mode": "from-job-start", "state": "x.json"}}),
                 "which a history of mode 'from-job-start' does not have"),
                (dict(definition={"history": dict(whole, state="reference-state.json",
                                                  state_sha256=None)}), "with its hash"),
                (dict(definition={"history": {"mode": "whatever", "state": None}}),
                 "definition.history.mode 'whatever'"),
                (dict(definition={"reference": {"files": {"../x_reference.py": "a" * 64}}}),
                 "definition.reference.files does not map plain file names"),
                (dict(definition={"reference": {"files": {"sub/x.py": "a" * 64}}}),
                 "definition.reference.files"),
                (dict(definition={"reference": {"files": {"x.py": "not a hash"}}}),
                 "definition.reference.files"),
                (dict(definition={"destination": {"file": "destination.sql", "sha256": "a" * 64,
                                                  "table": "fares` ENGINE"}}),
                 "is not a plain table name"),
                (dict(definition={"sql": {"file": "../job.sql", "sha256": "a" * 64}}),
                 "definition.sql is not job.sql"),
                (dict(definition={"parallelism": True}), "definition.parallelism True"),
                (dict(definition={"parallelism": 0}), "definition.parallelism 0"),
                (dict(checkpoint={"job": "../../7"}), "checkpoint.job '../../7' is not a job id"),
                (dict(checkpoint={"job": -1}), "checkpoint.job -1"),
                (dict(checkpoint={"id": 0}), "checkpoint.id 0 is not a checkpoint id"),
                (dict(checkpoint={"id": "4 --allow-unrestored-state"}), "checkpoint.id"),
                (dict(source={"savepoint": {"0": 2, "x": 1}}),
                 "source.savepoint does not map partitions to offsets"),
                (dict(source={"to": {"0": "3", "1": 1}}), "source.to does not map"),
                (dict(source={"to": {}}), "source.to does not map"),
                (dict(plan={"file": "../plan.json"}), "plan is not plan.json")):
            ev, verdict, reason = self.rewritten(**changes)
            self.assertIsNone(ev, changes)
            self.assertEqual(verdict, FAILED, (changes, reason))
            self.assertIn("the index is not one this workflow writes", reason)
            self.assertIn(needle, reason)
        ev, verdict, reason = self.rewritten(definition=None)
        self.assertEqual(verdict, UNSUPPORTED, reason)      # no definition: no known format
        ev, verdict, reason = self.rewritten(checkpoint={"participants": None})
        self.assertIn("checkpoint lacks its participants", reason)
        self.assertEqual(sqlgate.index_faults({"definition": {}, "checkpoint": {}, "source": {},
                                               "plan": []}),
                         ["the index lacks its definition, checkpoint, source or plan"])

    def test_a_log_that_is_not_the_source_the_index_names_fails(self):
        import shutil
        shutil.rmtree(self.root)
        self.digest = self.write(source={"topic_id": "topic-b"})
        _, verdict, reason = self.integrity()
        self.assertEqual(verdict, FAILED)
        self.assertIn("not the source the index names", reason)

    def test_the_fingerprint_shows_any_change(self):
        before = evidence.fingerprint(self.root)
        with open(os.path.join(self.root, "job.sql"), "ab") as f:
            f.write(b" ")
        after = evidence.fingerprint(self.root)
        self.assertEqual([k for k in before if before[k] != after[k]], ["job.sql"])


# ---- savepoints this contract does not restore ------------------------------------------

class TestSavepointFaults(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.log = self.written("log", "rides", "cluster-a", "topic-a",
                                {p: (0, 60) for p in (0, 1, 2)})
        self.shape = sqlplan.classify(plan_of(windows_plan()))
        self.to = {0: 48, 1: 53, 2: 40}

    def written(self, name, topic, cluster, topic_id, ranges):
        """A retained log holding a record at every offset of each range."""
        d = os.path.join(self._tmp.name, name)
        retained_log.write(d, topic, cluster, topic_id, {
            p: (lo, hi, [retained_log.LogRecord(o, None, 0, None, b"{}") for o in range(lo, hi)])
            for p, (lo, hi) in ranges.items()})
        return retained_log.load(d)

    def faults(self, state=None, data=None, log=None, to=None):
        return sqlgate._savepoint_faults(state or decoded(), data or dataset(), self.shape,
                                         log or self.log, to or self.to)

    def test_a_savepoint_of_this_sql_and_this_log_has_none(self):
        self.assertEqual(self.faults(), ([], [], []))

    def test_another_backend_or_parallelism_is_unsupported(self):
        unsupported, missing, wrong = self.faults(
            state=sqlstate.decode(catalog(), dataset(backend="rocksdb"), PLAN_DOC),
            data=dataset(backend="rocksdb"))
        self.assertEqual((missing, wrong), ([], []))
        self.assertIn("rocksdb state backend", unsupported[0])
        three = PARTICIPANTS + [(6, "src_0", 2), (7, "agg_6", 2), (8, "snk_8", 2)]
        unsupported, missing, wrong = self.faults(data=dataset(participants=three))
        self.assertEqual((len(unsupported), missing, wrong), (1, [], []))
        self.assertIn("taken at another parallelism", unsupported[0])

    def test_sink_state_is_never_relocated(self):
        row = {"op_id": SINK_ID, "slot": "<raw>", "scope": "operator",
               "entries": [entry(4, b"\xffpending.insert", b"{}")]}
        unsupported, _, _ = self.faults(state=decoded(extra=[row]))
        self.assertIn("holds 1 row(s) of sink state", unsupported[0])
        self.assertIn("cannot be relocated", unsupported[0])
        # Or by the dataset's own count for the sink's participants.
        d = dataset()
        d["participants"][4]["rows"] = 2
        unsupported, _, _ = self.faults(data=d)
        self.assertIn("holds 2 row(s) of sink state", unsupported[0])

    def test_a_foreign_or_recreated_source_contradicts_the_savepoint(self):
        whole = {p: (0, 60) for p in (0, 1, 2)}
        _, missing, wrong = self.faults(
            log=self.written("recreated", "rides", "cluster-a", "topic-b", whole))
        self.assertEqual(missing, [])
        self.assertIn("a topic created again under the name", wrong[0])
        _, _, wrong = self.faults(
            log=self.written("foreign", "stock-movements", "cluster-b", "topic-c", whole))
        self.assertIn("a foreign log", wrong[0])

    def test_a_log_that_lacks_what_the_savepoint_needs_is_missing_evidence_not_a_mismatch(self):
        short = self.written("short", "rides", "cluster-a", "topic-a",
                             {0: (0, 60), 1: (0, 20), 2: (0, 60)})
        unsupported, missing, wrong = self.faults(log=short, to={0: 48, 1: 20, 2: 40})
        self.assertEqual((unsupported, wrong, len(missing)), ([], [], 1))
        self.assertIn("partition 1: the savepoint is at offset 27", missing[0])
        self.assertIn("does not hold the records the job would read next", missing[0])
        late = self.written("late", "rides", "cluster-a", "topic-a",
                            {0: (0, 60), 1: (0, 60), 2: (25, 60)})
        _, missing, wrong = self.faults(log=late)
        self.assertEqual((wrong, len(missing)), ([], 1))
        self.assertIn("partition 2: the savepoint is at offset 20", missing[0])
        fewer = self.written("fewer", "rides", "cluster-a", "topic-a", {0: (0, 60), 1: (0, 60)})
        _, missing, wrong = self.faults(log=fewer, to={0: 48, 1: 53})
        self.assertEqual((wrong, len(missing)), ([], 1))
        self.assertIn("partition(s) [2], which the retained log does not have", missing[0])
        _, missing, _ = self.faults(to={0: 48, 1: 53, 2: 61})
        self.assertIn("partition 2", missing[0])

    def test_a_partition_the_savepoint_does_not_place_is_never_placed_for_it(self):
        # Where a restored job would begin such a partition is the consumer
        # group's or the reset policy's to say, and neither is in a savepoint.
        unsupported, missing, wrong = self.faults(state=decoded(positions={0: 30, 1: 27}))
        self.assertEqual((missing, wrong, len(unsupported)), ([], [], 1))
        self.assertIn("records no position for partition 2 of the topic", unsupported[0])
        self.assertIn("the consumer group's offsets or the source's reset policy", unsupported[0])
        # Whether or not the log holds a record of it.
        empty = self.written("empty-partition", "rides", "cluster-a", "topic-a",
                             {0: (0, 60), 1: (0, 60), 2: (0, 0)})
        unsupported, _, _ = self.faults(state=decoded(positions={0: 30, 1: 27}), log=empty,
                                        to={0: 48, 1: 53, 2: 0})
        self.assertIn("records no position for partition 2", unsupported[0])
        with self.assertRaises(KeyError):
            sqlgate._savepoint_positions(decoded(positions={0: 30, 1: 27}), self.log)
        self.assertEqual(sqlgate._savepoint_positions(decoded(), self.log), {0: 30, 1: 27, 2: 20})

    def test_a_continuation_that_holds_no_record_gives_a_check_nothing_to_show(self):
        unsupported, missing, wrong = self.faults(to={0: 30, 1: 27, 2: 20})
        self.assertEqual((unsupported, wrong, len(missing)), ([], [], 1))
        self.assertIn("holds no record from the savepoint's positions", missing[0])
        self.assertIn("Retain the topic past the savepoint", missing[0])
        # One record on one partition is a continuation.
        self.assertEqual(self.faults(to={0: 30, 1: 28, 2: 20}), ([], [], []))
        # A log that holds the offsets and no record in them is not.
        gaps = os.path.join(self._tmp.name, "gaps")
        retained_log.write(gaps, "rides", "cluster-a", "topic-a", {
            p: (0, 60, [retained_log.LogRecord(o, None, 0, None, b"{}") for o in range(20)])
            for p in (0, 1, 2)})
        _, missing, _ = self.faults(log=retained_log.load(gaps))
        self.assertIn("holds no record from the savepoint's positions", missing[-1])

    def test_a_savepoint_without_a_source_identity_binds_to_no_log(self):
        c = catalog()
        c["slots"][0]["entries"] = [e for e in c["slots"][0]["entries"]
                                    if e["user_key_hex"] != b"__kafka_identity__".hex()]
        _, missing, wrong = self.faults(state=sqlstate.decode(c, dataset(), PLAN_DOC))
        self.assertEqual(wrong, [])
        self.assertIn("records no source identity", missing[0])

    def test_subtasks_holding_different_watermarks_are_unsupported(self):
        c = catalog()
        c["slots"][2]["entries"][1]["value_hex"] = (struct.pack("<q", 9_000) + b"\x01").hex()
        unsupported, _, _ = self.faults(state=sqlstate.decode(c, dataset(), PLAN_DOC))
        self.assertIn("hold different watermarks", unsupported[0])

    def kept(self, listing, data=None, log=None, to=None):
        """The savepoint read as `import` reads it when it writes a set and as
        `check` reads it again: the tools build lists the dataset as scripted."""
        class Gate:
            def catalog(self, tools, dataset_dir, digest):
                if isinstance(listing, Exception):
                    raise listing
                return listing

        root = tempfile.mkdtemp(dir=self._tmp.name)
        with open(os.path.join(root, "dataset.json"), "w") as f:
            json.dump(data or dataset(), f)
        return sqlgate._kept_state(Gate(), None, root, "d" * 64, self.shape, log or self.log,
                                   to or self.to)

    def not_kept(self, *a, **kw):
        with self.assertRaises(sqlgate.NotMade) as raised:
            self.kept(*a, **kw)
        return raised.exception.verdict, raised.exception.why

    def test_one_rule_says_what_a_savepoints_fault_means(self):
        state, data = self.kept(catalog())
        self.assertEqual((state["watermark"], len(state["windows"])), (17_000, 2))
        self.assertEqual(len(data["participants"]), 6)
        # A dataset that does not verify, or cannot be listed, is damage.
        verdict, why = self.not_kept(RuntimeError("state-cat exited 1: the digest differs"))
        self.assertEqual(verdict, FAILED)
        self.assertIn("cannot be read as this job's state", why)
        # State outside the documented encodings is outside the contract.
        truncated = catalog()
        truncated["slots"][3]["truncated"] = True
        verdict, why = self.not_kept(truncated)
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("truncated", why)
        verdict, why = self.not_kept(catalog(), data=dataset(backend="rocksdb"))
        self.assertEqual(verdict, UNSUPPORTED)
        self.assertIn("rocksdb state backend", why)
        # Evidence that contradicts the savepoint fails; evidence that is not
        # there leaves it not established.
        other = os.path.join(self._tmp.name, "another-topic")
        retained_log.write(other, "rides", "cluster-a", "topic-b", {
            p: (0, 60, []) for p in (0, 1, 2)})
        verdict, why = self.not_kept(catalog(), log=retained_log.load(other))
        self.assertEqual(verdict, FAILED)
        self.assertIn("a topic created again under the name", why)
        verdict, why = self.not_kept(catalog(), to={0: 48, 1: 53, 2: 61})
        self.assertEqual(verdict, UNAVAILABLE)
        self.assertIn("partition 2", why)
        # A contradiction is not softened by what is also missing or unsupported.
        verdict, why = self.not_kept(catalog(), data=dataset(backend="rocksdb"),
                                     log=retained_log.load(other))
        self.assertEqual(verdict, FAILED)
        self.assertIn("rocksdb state backend", why)


# What the exporter says when it refuses, as v0.16.3 and this tree print it.
EXPORT_REFUSALS = (
    ("state-export: refused (missing): checkpoint 42 has no COMPLETED marker; nothing was "
     "published\n", UNAVAILABLE, "it has no completion marker"),
    ("state-export: refused (incomplete): checkpoint 2 does not export as a complete dataset; "
     "nothing was published (--allow-partial publishes it marked partial):\n"
     "  incomplete: bundle.completeness failed: 2 piece(s) of evidence the manifest promises are "
     "not in it\n  incomplete: participant 3: no snapshot (no checkpoint of the participant in "
     "its state directory)\n", UNAVAILABLE, "a participant's snapshot is not there"),
    ("state-export: refused (incomplete): checkpoint 2 does not export as a complete dataset; "
     "nothing was published (--allow-partial publishes it marked partial):\n"
     "  incomplete: participant 4: corrupt snapshot: /x/checkpoint-2.snap\n", FAILED,
     "a snapshot of it is damaged"),
    ("state-export: refused (incomplete): checkpoint 2 does not export as a complete dataset; "
     "nothing was published (--allow-partial publishes it marked partial):\n"
     "  incomplete: participant 4: incomplete snapshot: /x/checkpoint-2.snap\n", FAILED,
     "a snapshot of it is damaged"),
    ("state-export: refused (changed): the checkpoint directory changed while it was copied\n",
     UNAVAILABLE, "it changed while it was collected"),
    ("state-export: refused (unsupported): checkpoint 2 does not export\n  unsupported: a "
     "backend this build does not read\n", UNSUPPORTED, "the exporter does not read part of it"),
    ("state-export: refused (timeout): past --timeout-s\n", UNAVAILABLE, "ran out of time"),
    ("state-export: refused (other): the export failed\n", UNAVAILABLE, "did not keep it"),
)


class _Gate:
    commands = []


class TestNotMade(unittest.TestCase):
    """An evidence set that is not written: missing evidence leaves the
    outcome not established, damaged or contradictory evidence is a failure,
    and the command's exit status is its report's."""

    def test_an_exporters_refusal_is_read_by_its_kind(self):
        for text, verdict, needle in EXPORT_REFUSALS:
            got, what = sqlgate.export_refusal(1, text)
            self.assertEqual(got, verdict, text)
            self.assertIn(needle, what)
        # Anything but a refusal it names is not evidence of damage.
        self.assertEqual(sqlgate.export_refusal(2, EXPORT_REFUSALS[2][0])[0], UNAVAILABLE)
        self.assertEqual(sqlgate.export_refusal(-9, "")[0], UNAVAILABLE)
        self.assertEqual(sqlgate.export_refusal(1, "something else")[0], UNAVAILABLE)

    def made(self, raises):
        with tempfile.TemporaryDirectory() as work:
            report = Report("import", sqlgate.WRITTEN, (), sqlgate.SCOPE)

            def body():
                raise raises

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = sqlgate._made("import", body, _Gate(), None, report, work)
            with open(os.path.join(work, "import.json")) as f:
                doc = json.load(f)
            return code, doc, out.getvalue()

    def test_the_exit_status_is_the_reports_own(self):
        from clink_audit.upgrade.cluster import RunStopped
        for raises, exit_want, result, verdict, said in (
                (sqlgate.NotMade(FAILED, "a foreign log"), 1, "failed", FAILED, "import: failed: "),
                (sqlgate.NotMade(UNSUPPORTED, "a join"), 3, "not established", UNSUPPORTED,
                 "import: unsupported: "),
                (sqlgate.NotMade(UNAVAILABLE, "retention removed it"), 3, "not established",
                 UNAVAILABLE, "import: not established: "),
                (RunStopped("timeout", "past its limit"), 3, "not established", UNAVAILABLE,
                 "import: stopped (timeout)"),
                (RunStopped("crash", "clink_node exited"), 1, "failed", FAILED,
                 "import: stopped (crash)"),
                (DestinationUnsupported("ReplacingMergeTree"), 3, "not established", UNSUPPORTED,
                 "import: unsupported: ")):
            code, doc, text = self.made(raises)
            self.assertEqual((code, doc["exit"], doc["result"]), (exit_want, exit_want, result), text)
            self.assertEqual([(c["id"], c["verdict"]) for c in doc["checks"]],
                             [("evidence.written", verdict)])
            self.assertIn(said, text)

    def test_an_error_of_the_commands_own_decides_nothing(self):
        # Not a pass, and not a failure of the build or the evidence either: the report is
        # still written, says what stopped the command, and leaves the outcome not established.
        for raises in (KeyError("positions"), ZeroDivisionError("division by zero"),
                       OSError(28, "No space left on device"),
                       RuntimeError("password = 'hunter2' was refused")):
            code, doc, text = self.made(raises)
            self.assertEqual((code, doc["exit"], doc["result"]), (3, 3, "not established"), text)
            self.assertEqual([(c["id"], c["verdict"]) for c in doc["checks"]],
                             [("evidence.written", UNAVAILABLE)])
            self.assertIn("import: not established: the command stopped on an error of its own "
                          "(%s: " % type(raises).__name__, text)
            self.assertEqual(doc["error"]["type"], type(raises).__name__)
            self.assertIn("Traceback", doc["error"]["traceback"])
            self.assertNotIn("hunter2", json.dumps(doc) + text)
        with self.assertRaises(Usage):
            self.made(Usage("--out exists"))


# ---- the job's own endpoints ------------------------------------------------------------

class _Isolation:
    """Answers `reach` as scripted: {endpoint: (outcome, address)}."""

    def __init__(self, seen):
        self.seen, self.asked = seen, None

    def narrowed(self, ports):
        return ("narrowed", tuple(ports))

    def reach(self, wrap, endpoints):
        self.asked = (wrap, list(endpoints))
        return {e: self.seen[e] for e in endpoints if e in self.seen}


class _Server:
    def __init__(self, native_port, started_here):
        self.native_port, self.started_here = native_port, started_here


class _Jobs:
    def __init__(self, held):
        self.held = held

    def jobs(self):
        return self.held


class TestOneJob(unittest.TestCase):
    def test_a_submission_is_one_job_and_the_coordinator_holds_no_other(self):
        self.assertEqual(sqlgate._one_job(_Jobs([7]), [7]), [])
        faults = sqlgate._one_job(_Jobs([7, 8]), [7, 8])
        self.assertEqual(len(faults), 1)
        self.assertIn("the submission started 2 jobs (ids 7, 8)", faults[0])
        faults = sqlgate._one_job(_Jobs([7, 8]), [7])
        self.assertIn("holds the jobs [7, 8] after a submission that returned [7]", faults[0])
        self.assertIn("does not examine", faults[0])
        faults = sqlgate._one_job(_Jobs(None), [7])
        self.assertIn("did not list its jobs", faults[0])
        self.assertIn("is not established", faults[0])

    def test_a_request_the_replica_does_not_serve_is_not_passed_over(self):
        quiet = {"unserved": [], "errors": [], "requests": {"1 v11": 4}}
        self.assertEqual(sqlgate._unserved(quiet), "")
        self.assertEqual(sqlgate._unserved({}), "")
        said = sqlgate._unserved({"unserved": ["api 11 version 5", "api 14 version 3"],
                                  "errors": ["a request of 3 bytes"]})
        self.assertIn("sent the replica 3 request(s) it does not serve, first api 11 version 5",
                      said)
        self.assertIn("outside what a check reproduces", said)

    def test_the_replica_notes_what_it_does_not_serve(self):
        rep = Replica("cluster-a", [Topic("rides", kafka_replica.new_topic_id(), [
            Partition(0, 0, 1, [Record(0, 1, 0, None, b"{}", [])])])])
        port = rep.start()
        self.addCleanup(rep.stop)
        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
            sock.sendall(frame(11, 5, 1))       # JoinGroup: a group subscription, never served
            self.assertEqual(sock.recv(16), b"")
        deadline = time.monotonic() + 5
        while not rep.stats()["unserved"] and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(rep.stats()["unserved"], ["api 11 version 5"])
        self.assertIn("first api 11 version 5", sqlgate._unserved(rep.stats()))


class TestJudgedAtWriting(unittest.TestCase):
    def test_a_failed_savepoint_comparison_stands_when_the_result_says_no_coverage(self):
        ref = reference()
        ref["savepoint"]["windows"] = ref["savepoint"]["windows"][:1]
        state = decoded()
        verdict, detail, exercised = sqlgate._judged_at_writing(ref, state, PLAN_DOC)
        self.assertEqual(verdict, FAILED, detail)
        self.assertEqual(exercised[0], PASSED)
        # The same result without its account of coverage: the comparison is as it was.
        del ref["final"]["unexercised"]
        again = sqlgate._judged_at_writing(ref, state, PLAN_DOC)
        self.assertEqual(again[:2], (verdict, detail))
        self.assertEqual(again[2][0], UNAVAILABLE)
        self.assertIn("does not say what the continuation leaves unexercised", again[2][1])


class TestToldItsPosition(unittest.TestCase):
    def test_a_source_told_the_savepoints_offset_by_the_log_shows_nothing_by_starting_there(self):
        positions = {0: 30, 1: 27, 2: 20}

        def asked(partition, offset, timestamp=-2, topic="rides"):
            return {"topic": topic, "partition": partition, "timestamp": timestamp,
                    "offset": offset}
        told = sqlgate._told_its_position
        self.assertEqual(told([], "rides", positions), [])
        # Asked where partition 1 starts and told 27, the savepoint's own position.
        self.assertEqual(told([asked(1, 27), asked(0, 0)], "rides", positions), [1])
        # Told another offset, it began at the savepoint's by its own state.
        self.assertEqual(told([asked(1, 0), asked(2, 3)], "rides", positions), [])
        # The log's end, a time, or another topic is not the reset policy's question.
        self.assertEqual(told([asked(1, 27, timestamp=-1), asked(1, 27, timestamp=1_000),
                               asked(1, 27, topic="other")], "rides", positions), [])


class _SnapshotReader:
    """A gate whose candidate answers check-savepoint with the given exits."""

    def __init__(self, exits):
        self.exits, self.asked = list(exits), []

    def tools(self, build, *args):
        self.asked.append(args)
        code = self.exits.pop(0)
        return code, "", "" if code == 0 else "state schema version 9 is not one this build reads"


class TestSchemaCheck(unittest.TestCase):
    """Whether the candidate would find and read the savepoint's state."""

    def judged(self, candidate, snapshots, exits=()):
        r = Report("check", SQL_REQUIRED, SQL_INFORMATIONAL, sqlgate.SCOPE)
        gate = _SnapshotReader(exits)
        sqlgate._schema(r, gate, {"candidate": None},
                        {"baseline": plan_of(windows_plan()), "candidate": plan_of(candidate)},
                        ["/ev/checkpoint/%s" % s for s in snapshots], "/ev")
        return r, gate

    def test_every_snapshot_read_under_the_same_operators_passes(self):
        r, gate = self.judged(windows_plan(), ["a.snap", "b.snap"], (0, 0))
        self.assertEqual(r.verdict("schema.candidate"), PASSED)
        self.assertIn("reads all 2 snapshot(s)", r.checks["schema.candidate"]["reason"])
        self.assertEqual([a[0] for a in gate.asked], ["check-savepoint", "check-savepoint"])
        self.assertEqual(r.verdict("plan.differences"), PASSED)

    def test_a_savepoint_with_no_snapshot_file_is_read_by_nothing_and_is_not_a_pass(self):
        r, gate = self.judged(windows_plan(), [])
        self.assertEqual(r.verdict("schema.candidate"), UNAVAILABLE)
        self.assertIn("holds no snapshot file", r.checks["schema.candidate"]["reason"])
        self.assertEqual(gate.asked, [])

    def test_a_snapshot_the_candidate_refuses_fails(self):
        r, _ = self.judged(windows_plan(), ["a.snap", "b.snap"], (0, 1))
        self.assertEqual(r.verdict("schema.candidate"), FAILED)
        why = r.checks["schema.candidate"]["reason"]
        self.assertIn("refuses 1 of 2 snapshot(s), first checkpoint/b.snap (exit 1)", why)
        self.assertIn("state schema version 9", why)

    def test_state_the_candidate_would_read_as_another_operators_fails(self):
        other = windows_plan()
        node(other, "agg_6")["params"]["size_ms"] = "20000"
        r, _ = self.judged(other, ["a.snap"], (0,))
        self.assertEqual(r.verdict("schema.candidate"), FAILED)
        self.assertIn("size_ms = '10000' in the baseline and '20000' in the candidate",
                      r.checks["schema.candidate"]["reason"])
        # And with no snapshot to read, the difference found is still a failure.
        r, _ = self.judged(other, [])
        self.assertEqual(r.verdict("schema.candidate"), FAILED)


class _Wrap:
    """An isolation that wraps nothing: these tests are of the gate's own
    bounds on a program it runs."""
    state, mechanism, detail = "enforced", "none (a test)", ""

    def wrap(self, argv):
        return list(argv)

    def narrowed(self, ports):
        return self.wrap


class _Program:
    """A build of one executable script, for a gate to run."""

    def __init__(self, root, name, script):
        self.name = name
        self.clink = self.submit_sql = os.path.join(root, name)
        with open(self.clink, "w") as f:
            f.write("#!%s -I\n%s\n" % (sys.executable, script))
        os.chmod(self.clink, 0o755)


class TestToolRuns(unittest.TestCase):
    def gate(self, interrupted=lambda: "", output_mib=1, timeout_s=60):
        from clink_audit.upgrade.cluster import Limits
        from clink_audit.upgrade.gate import Gate
        return Gate(_Wrap(), Limits(60, 256, output_mib), interrupted, timeout_s)

    def python(self, code, *args):
        return [sys.executable, "-I", "-c", code] + list(args)

    def gone(self, pid):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            time.sleep(0.02)
        return False

    def test_a_program_that_ends_gives_its_status_and_what_it_wrote(self):
        g = self.gate()
        code, out, err = g.run("tools", self.python(
            "import sys; sys.stdout.buffer.write(b'ok \\xff\\n'); sys.stderr.write('note'); "
            "sys.exit(3)"))
        self.assertEqual((code, out, err), (3, "ok \ufffd\n", "note"))
        self.assertEqual(g.commands[-1]["exit"], 3)

    def started(self, path):
        """The pid a program under test wrote to `path` once it had started a child."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                with open(path) as f:
                    text = f.read().strip()
                if text:
                    return int(text)
            except OSError:
                pass
            time.sleep(0.02)
        self.fail("the program under test did not start its child")

    CHILD = ("import subprocess, sys, time\n"
             "p = subprocess.Popen([sys.executable, '-I', '-c', 'import time; time.sleep(120)'])\n"
             "open(sys.argv[1], 'w').write(str(p.pid))\n"
             "%s\n")

    def test_a_program_out_of_time_is_killed_with_what_it_started(self):
        with tempfile.TemporaryDirectory() as d:
            pid = os.path.join(d, "pid")
            g = self.gate()
            began = time.monotonic()
            code, out, err = g.run("reference", self.python(self.CHILD % "time.sleep(120)", pid),
                                   timeout_s=1.5)
            self.assertEqual((code, out), (None, ""))
            self.assertIn("timed out after 1.5 s", err)
            self.assertLess(time.monotonic() - began, 20)
            self.assertTrue(self.gone(self.started(pid)))
            self.assertIsNone(g.commands[-1]["exit"])

    def test_a_program_that_ends_leaves_nothing_it_started_behind(self):
        with tempfile.TemporaryDirectory() as d:
            pid = os.path.join(d, "pid")
            code, _, _ = self.gate().run("reference", self.python(self.CHILD % "", pid))
            self.assertEqual(code, 0)
            self.assertTrue(self.gone(self.started(pid)))

    def test_a_program_that_writes_past_the_bound_is_stopped_and_decides_nothing(self):
        g = self.gate(output_mib=0.05)
        code, out, err = g.run("tools", self.python(
            "import sys, time\nsys.stdout.write('x' * (1 << 20)); sys.stdout.flush(); "
            "time.sleep(120)"))
        self.assertEqual((code, out), (None, ""))
        self.assertIn("wrote more than the bound of 0.05 MiB", err)
        # And one that wrote as much and ended before it was seen to.
        code, out, err = g.run("tools", self.python("import sys; sys.stderr.write('x' * (1 << 20))"))
        self.assertEqual((code, out), (None, ""))
        self.assertIn("wrote more than the bound", err)

    def test_a_tool_that_reaches_a_limit_stops_its_step_and_is_not_read_as_a_refusal(self):
        from clink_audit.upgrade.cluster import Limits, RunStopped
        with tempfile.TemporaryDirectory() as d:
            g = self.gate(output_mib=0.05)
            slow = _Program(d, "candidate", "import time; time.sleep(120)")
            with self.assertRaises(RunStopped) as stopped:
                g.tools(slow, "check-savepoint", "--file=x", timeout_s=1)
            self.assertEqual(stopped.exception.kind, "timeout")
            self.assertEqual(stopped.exception.detail,
                             "the candidate build's clink check-savepoint timed out after 1 s")
            loud = _Program(d, "tools", "import sys; sys.stdout.write('x' * (1 << 20))")
            with self.assertRaises(RunStopped) as stopped:
                g.tools(loud, "state-cat", "--json")
            self.assertEqual(stopped.exception.kind, "output")
            self.assertIn("the tools build's clink state-cat wrote more than the bound",
                          stopped.exception.detail)
            # A tool that ends is its own answer, whatever its status.
            refuses = _Program(d, "baseline", "import sys; sys.stderr.write('no'); sys.exit(2)")
            self.assertEqual(g.tools(refuses, "check-savepoint"), (2, "", "no"))
            # A planner that does not end within the bound is no refusal of
            # the SQL either; one that refuses is.
            sg = sqlgate.SqlGate(_Wrap(), Limits(60, 256, 0.05), lambda: "", 60)
            with self.assertRaises(RunStopped) as stopped:
                sg.plan(loud, os.path.join(d, "job.sql"), 2)
            self.assertEqual(stopped.exception.kind, "output")
            self.assertIn("tools's clink_submit_sql, asked for its plan of the SQL, wrote more "
                          "than the bound", stopped.exception.detail)
            plan, why = sg.plan(refuses, os.path.join(d, "job.sql"), 2)
            self.assertIsNone(plan)
            self.assertIn("baseline does not plan the SQL (exit 2): no", why)

    CHANGED = ("import os, sys\n"
               "tries = sys.argv[-1].split('=', 1)[1]\n"
               "n = int(open(tries).read() or 0) if os.path.exists(tries) else 0\n"
               "open(tries, 'w').write(str(n + 1))\n"
               "if n < %d:\n"
               "    sys.stderr.write('state-export: refused (changed): the job\\'s marker "
               "TRIGGERED.tmp.1.2 was removed while the checkpoint was collected; nothing was "
               "published. Collect again.\\n')\n"
               "    sys.exit(1)\n"
               "%s\n")

    def test_an_export_refused_because_the_jobs_directory_changed_is_asked_again(self):
        from clink_audit.upgrade import gate as compiled
        from clink_audit.upgrade.cluster import RunStopped
        kept = compiled.time.sleep
        compiled.time.sleep = lambda s: None
        try:
            with tempfile.TemporaryDirectory() as d:
                tries = os.path.join(d, "tries")
                # Twice refused as changed, then whole: the third try is the answer.
                g = self.gate()
                tools = _Program(d, "tools", self.CHANGED % (2, "print('digest ' + 'a' * 64)"))
                ok, digest, text = g.export(tools, "/ckpt", 1, 2, tries)
                self.assertEqual((ok, digest), (True, "a" * 64))
                self.assertEqual([c["exit"] for c in g.commands], [1, 1, 0])
                # Another refusal is the exporter's answer, given once.
                os.remove(tries)
                g = self.gate()
                tools = _Program(d, "tools", self.CHANGED % (0, "sys.stderr.write('state-export: "
                                 "refused (incomplete): a snapshot is not there\\n'); sys.exit(1)"))
                ok, digest, text = g.export(tools, "/ckpt", 1, 2, tries)
                self.assertEqual((ok, digest), (False, None))
                self.assertIn("refused (incomplete)", text)
                self.assertEqual(len(g.commands), 1)
                # Changed on every try: not collected, which is no verdict on
                # the build whose savepoint it was.
                os.remove(tries)
                g = self.gate()
                tools = _Program(d, "tools", self.CHANGED % (99, ""))
                with self.assertRaises(RunStopped) as stopped:
                    g.export(tools, "/ckpt", 1, 2, tries)
                self.assertEqual(stopped.exception.kind, "collection")
                self.assertIn("the job's directory changed while the tools build read it, in "
                              "each of 4 tries", stopped.exception.detail)
                self.assertEqual(len(g.commands), compiled.EXPORT_TRIES)
                # The evidence's own export says the same as not established.
                os.remove(tries)
                g = self.gate()
                with self.assertRaises(sqlgate.NotMade) as refused:
                    sqlgate._export(g, tools, "/ckpt", 1, 2, tries)
                self.assertEqual(refused.exception.verdict, UNAVAILABLE)
                self.assertIn("it changed while it was collected", refused.exception.why)
                self.assertEqual(len(g.commands), compiled.EXPORT_TRIES)
        finally:
            compiled.time.sleep = kept

    def test_an_export_the_exporter_could_not_make_is_not_charged_to_the_build(self):
        from clink_audit.upgrade.cluster import RunStopped
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "out")
            for kind in ("bound", "timeout", "unsupported"):
                tools = _Program(d, "tools", "import sys; sys.stderr.write('state-export: refused "
                                 "(%s): x\\n'); sys.exit(1)" % kind)
                with self.assertRaises(RunStopped) as stopped:
                    self.gate().export(tools, "/ckpt", 1, 2, out)
                self.assertEqual(stopped.exception.kind, "collection")
                self.assertIn("could not be collected", stopped.exception.detail)
            # What the exporter found wrong with the checkpoint is the caller's to judge.
            for kind in ("incomplete", "missing"):
                tools = _Program(d, "tools", "import sys; sys.stderr.write('state-export: refused "
                                 "(%s): x\\n'); sys.exit(1)" % kind)
                ok, digest, text = self.gate().export(tools, "/ckpt", 1, 2, out)
                self.assertEqual((ok, digest), (False, None))
                self.assertIn("refused (%s)" % kind, text)

    def test_a_control_command_at_its_limit_stops_the_run_and_is_no_answer(self):
        from clink_audit.upgrade.cluster import Cluster, Limits, RunStopped
        with tempfile.TemporaryDirectory() as d:
            build = _Program(d, "candidate", "import sys, time\n"
                             "time.sleep(float(sys.argv[1]))\n"
                             "print('{\"ok\": true, \"job_id\": 7}')")
            c = Cluster(build, list, os.path.join(d, "run"), Limits(60, 4096, 256), lambda: "")
            # Still running at the limit: stopped, and the run with it.
            began = time.monotonic()
            with self.assertRaises(RunStopped) as stopped:
                c.ctl("30", timeout_s=1)
            self.assertEqual(stopped.exception.kind, "timeout")
            self.assertIn("candidate candidate 30 had not ended after 1 s and was stopped",
                          stopped.exception.detail)
            self.assertLess(time.monotonic() - began, 20)
            self.assertIsNone(c.commands[-1]["exit"])
            # One the run can go on without gives no answer instead.
            code, out = c.ctl("30", timeout_s=1, required=False)
            self.assertIsNone(code)
            self.assertIn("gave up after 1 s", out)
            # A program that ended is its own answer, however close to the limit.
            code, out = c.ctl("0.9", timeout_s=1)
            self.assertEqual(code, 0)
            self.assertIn('"job_id": 7', out)

    def test_the_commands_own_deadline_stops_a_program_and_starts_no_other(self):
        from clink_audit.upgrade.cluster import RunStopped
        with tempfile.TemporaryDirectory() as d:
            pid = os.path.join(d, "pid")
            g = self.gate(timeout_s=1.5)
            began = time.monotonic()
            with self.assertRaises(RunStopped) as stopped:
                g.run("reference", self.python(self.CHILD % "time.sleep(120)", pid), timeout_s=600)
            self.assertEqual(stopped.exception.kind, "timeout")
            self.assertIn("the command passed its time limit of 1.5 s while", stopped.exception.detail)
            self.assertLess(time.monotonic() - began, 20)
            self.assertTrue(self.gone(self.started(pid)))
            ran = len(g.commands)
            with self.assertRaises(RunStopped) as stopped:
                g.run("tools", self.python("print('never run')"))
            self.assertEqual(stopped.exception.kind, "timeout")
            self.assertEqual(len(g.commands), ran)

    def test_an_interrupt_stops_a_program_that_is_running(self):
        from clink_audit.upgrade.cluster import RunStopped
        calls = []

        def interrupted():
            calls.append(1)
            return "signal 2" if len(calls) > 3 else ""

        with tempfile.TemporaryDirectory() as d:
            pid = os.path.join(d, "pid")
            g = self.gate(interrupted=interrupted)
            with self.assertRaises(RunStopped) as stopped:
                g.run("tools", self.python(self.CHILD % "time.sleep(120)", pid))
            self.assertEqual(stopped.exception.kind, "interrupted")
            self.assertTrue(self.gone(self.started(pid)))


class TestDestinationName(unittest.TestCase):
    def test_a_name_or_a_backslash_that_could_end_the_quotation_is_refused(self):
        plain = "CREATE TABLE fares (a Int64) ENGINE = MergeTree ORDER BY a"
        self.assertEqual(Destination(plain).table, "fares")
        self.assertIn("`upgrade_x`.`fares`", Destination(plain).relocated("upgrade_x"))
        for text, needle in (
                ("CREATE TABLE `fa``res` (a Int64) ENGINE = MergeTree ORDER BY a", "is named"),
                ("CREATE TABLE `fares x` (a Int64) ENGINE = MergeTree ORDER BY a", "is named"),
                ("CREATE TABLE fares (a Int64 COMMENT 'it\\'s') ENGINE = MergeTree ORDER BY a",
                 "holds a backslash")):
            with self.assertRaisesRegex(DestinationUnsupported, needle):
                Destination(text)


class TestOwnEndpoints(unittest.TestCase):
    def shape(self, **kw):
        return sqlplan.classify(plan_of(windows_plan(**kw)))

    def test_the_endpoints_the_sql_names_are_read_from_its_plan(self):
        named, unread, unnamed = sqlgate.own_endpoints(
            [self.shape(brokers="b1.example:9093, b2.example")], {})
        self.assertEqual(named, {"b1.example:9093": "the source's broker",
                                 "b2.example:9092": "the source's broker",
                                 "clickhouse.internal.example:9000": "the destination's server"})
        self.assertEqual((unread, unnamed), ([], {}))

    def test_an_endpoint_is_read_as_a_client_reads_it_or_not_at_all(self):
        for text, port, want in (
                ("k1.example:9093", 9092, "k1.example:9093"), ("k2.example", 9092, "k2.example:9092"),
                # A Kafka client drops the security protocol; probing the text with it would
                # probe a name that does not exist and call the broker out of reach.
                ("PLAINTEXT://127.0.0.1:19092", 9092, "127.0.0.1:19092"),
                ("SASL_SSL://k.example", 9092, "k.example:9092"),
                ("[::1]:9092", 9092, "[::1]:9092"), ("[2001:db8::1]", 9000, "[2001:db8::1]:9000"),
                ("10.1.2.3:9000", 9000, "10.1.2.3:9000"),
                ("::1", 9092, None), ("::1:9092", 9092, None), ("2001:db8::1", 9092, None),
                ("user@host:9092", 9092, None), ("host:port", 9092, None), ("host:0", 9092, None),
                ("host:65536", 9092, None), ("", 9092, None), ("ho st:1", 9092, None),
                ("[10.1.2.3]:9000", 9000, None), ("http://h:1/path", 9000, None),
                ("h:1:2", 9000, None), ("-h:1", 9000, None)):
            self.assertEqual(sqlgate.endpoint(text, port), want, text)

    def test_an_endpoint_that_cannot_be_read_is_not_established_never_out_of_reach(self):
        shape = self.shape(brokers="k1.example:9092,::1:9092", host="2001:db8::1 ", port="9000")
        named, unread, _ = sqlgate.own_endpoints([shape, shape], {})
        self.assertEqual(named, {"k1.example:9092": "the source's broker"})
        self.assertEqual(unread, ["the destination's server '2001:db8::1 ' port '9000'",
                                  "the source's broker '::1:9092'"])
        iso = _Isolation({"k1.example:9092": ("EPERM", "10.1.2.3")})
        reachable, undecided, outcomes = sqlgate.endpoint_faults(iso, [shape], (), None)
        self.assertEqual((reachable, len(undecided)), ([], 2))
        self.assertTrue(all("is not written as a host and a port this check reads" in u
                            and "is not established" in u for u in undecided))
        # A bare IPv6 host is one, since the sink's port is an option of its own.
        named, unread, _ = sqlgate.own_endpoints([self.shape(host="2001:db8::1", port="9440")], {})
        self.assertIn("[2001:db8::1]:9440", named)
        self.assertEqual(unread, [])
        # The scheme is dropped and the address behind it is what is asked about.
        plain = self.shape(brokers="PLAINTEXT://127.0.0.1:19092")
        iso = _Isolation({"127.0.0.1:19092": ("connected", "127.0.0.1"),
                          "clickhouse.internal.example:9000": ("EPERM", "10.1.2.4")})
        reachable, undecided, _ = sqlgate.endpoint_faults(iso, [plain], (), None)
        self.assertEqual((len(reachable), undecided), (1, []))
        self.assertIn("the source's broker 127.0.0.1:19092 can be reached", reachable[0])

    def test_a_destination_named_by_a_variable_a_run_lacks_is_one_a_run_cannot_name(self):
        shape = self.shape(host="env://WAREHOUSE_HOST", port="9000")
        named, unread, unnamed = sqlgate.own_endpoints([shape], {"HOME": "/home/x"})
        self.assertEqual((sorted(named), unread), (["kafka.internal.example:9092"], []))
        self.assertEqual(unnamed, {
            "the destination's server (host env://WAREHOUSE_HOST, port 9000)":
                "named by WAREHOUSE_HOST, which a run's environment does not hold"})
        iso = _Isolation({"kafka.internal.example:9092": ("unresolvable", "-")})
        reachable, undecided, outcomes = sqlgate.endpoint_faults(iso, [shape], (), None)
        self.assertEqual((reachable, undecided), ([], []))
        self.assertEqual(len(outcomes), 2)
        # A variable a run does hold is read, and what it holds is asked about.
        named, _, unnamed = sqlgate.own_endpoints([shape], {"WAREHOUSE_HOST": "10.9.8.7"})
        self.assertIn("10.9.8.7:9000", named)
        self.assertEqual(unnamed, {})
        self.assertNotIn("WAREHOUSE_HOST", sqlgate.run_environment())

    def test_out_of_reach_is_proven_per_endpoint(self):
        iso = _Isolation({"kafka.internal.example:9092": ("unresolvable", "-"),
                          "clickhouse.internal.example:9000": ("EPERM", "10.1.2.3")})
        reachable, undecided, outcomes = sqlgate.endpoint_faults(iso, [self.shape()],
                                                                 (40001, 40123), None)
        self.assertEqual((reachable, undecided), ([], []))
        self.assertEqual(outcomes, {"kafka.internal.example:9092": "unresolvable",
                                    "clickhouse.internal.example:9000": "EPERM"})
        self.assertEqual(iso.asked[0], ("narrowed", (40001, 40123)))

    def test_an_endpoint_a_run_can_reach_fails_the_check_before_any_build_runs(self):
        iso = _Isolation({"kafka.internal.example:9092": ("connected", "10.1.2.3"),
                          "clickhouse.internal.example:9000": ("EPERM", "10.1.2.4")})
        reachable, undecided, _ = sqlgate.endpoint_faults(iso, [self.shape()], (40001,), None)
        self.assertEqual((len(reachable), undecided), (1, []))
        self.assertIn("the source's broker kafka.internal.example:9092 can be reached from a "
                      "restored run", reachable[0])

    def test_nothing_listening_on_loopback_is_out_of_reach_and_elsewhere_is_not_established(self):
        shape = self.shape(brokers="127.0.0.1:19092", host="127.0.0.1", port="19000")
        iso = _Isolation({"127.0.0.1:19092": ("ECONNREFUSED", "127.0.0.1"),
                          "127.0.0.1:19000": ("ECONNREFUSED", "127.0.0.1")})
        self.assertEqual(sqlgate.endpoint_faults(iso, [shape], (), None)[:2], ([], []))
        # Only what the boundary itself answers counts: a host that is merely unreachable
        # for now, a refusal from elsewhere, a timeout and no answer at all do not.
        for outcome in ("EHOSTUNREACH", "ECONNREFUSED", "ETIMEDOUT", "timeout", "EINVAL"):
            iso = _Isolation({"kafka.internal.example:9092": (outcome, "10.1.2.3"),
                              "clickhouse.internal.example:9000": (outcome, "10.1.2.4")})
            reachable, undecided, _ = sqlgate.endpoint_faults(iso, [self.shape()], (), None)
            self.assertEqual((reachable, len(undecided)), ([], 2), outcome)
            self.assertTrue(all("is not established" in f for f in undecided))
        iso = _Isolation({})
        reachable, undecided, outcomes = sqlgate.endpoint_faults(iso, [self.shape()], (), None)
        self.assertEqual(sorted(outcomes.values()), ["not tried", "not tried"])
        self.assertEqual((reachable, len(undecided)), ([], 2))

    def test_a_server_the_caller_names_is_not_disposable_if_the_sql_names_it_too(self):
        shape = self.shape(brokers="127.0.0.1:19092", host="127.0.0.1", port="19000")
        seen = {"127.0.0.1:19092": ("ECONNREFUSED", "127.0.0.1"),
                "127.0.0.1:19000": ("connected", "127.0.0.1")}
        # Whoever the answer comes from, a build that ignored the relocation would write
        # there: nothing is exempt.
        for ports, server in (((19000,), _Server(19000, started_here=False)), ((), None),
                              ((19000,), _Server(19001, False)), ((19000,), _Server(19000, True))):
            reachable, undecided, outcomes = sqlgate.endpoint_faults(_Isolation(seen), [shape],
                                                                     ports, server)
            self.assertEqual((len(reachable), undecided), (1, []), (ports, server))
            self.assertIn("the destination's server 127.0.0.1:19000 can be reached from a "
                          "restored run", reachable[0])
            self.assertEqual(outcomes["127.0.0.1:19000"], "connected")
            # Said so that it can be acted on, where it is the caller's own choice of server.
            named = server is not None and not server.started_here and server.native_port == 19000
            self.assertEqual("it is the server --clickhouse-endpoint names" in reachable[0], named)


# ---- the command ------------------------------------------------------------------------

class TestSqlCommand(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.addCleanup(self._tmp.cleanup)
        self.sql = os.path.join(self.tmp, "job.sql")
        with open(self.sql, "w") as f:
            f.write(SQL)

    def usage(self, argv):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code = upgrade_cli.main(argv, isolation=object())
        return code, err.getvalue()

    def base(self, command, *more):
        out = os.path.join(self.tmp, "out")
        argv = [command, "--out", out, "--tools-clink", "/nonexistent/clink",
                "--baseline-clink", "/nonexistent/clink", "--baseline-node", "/nonexistent/node"]
        if command == "check":
            argv += ["--candidate-clink", "/nonexistent/clink", "--candidate-node",
                     "/nonexistent/node", "--evidence", self.tmp, "--evidence-digest", "0" * 64]
        return argv + list(more)

    def test_a_job_is_a_test_definition_or_sql_never_both_or_neither(self):
        for argv, needle in (
                (self.base("check"), "give --test"),
                (self.base("check", "--sql", self.sql, "--test", "t.json"), "give --test"),
                (self.base("record", "--sql", self.sql, "--source-log", "x",
                           "--savepoint-at", "0=1", "--baseline-job", "job.so"),
                 "--baseline-job belongs to --test"),
                (self.base("record", "--sql", self.sql, "--savepoint-at", "0=1"),
                 "--source-log is required with --sql"),
                (self.base("record", "--sql", self.sql, "--source-log", "x"),
                 "--savepoint-at is required with --sql"),
                (self.base("record", "--test", "t.json", "--baseline-job", "job.so",
                           "--parallelism", "2"), "--parallelism belongs to --sql"),
                (self.base("record", "--test", "t.json", "--baseline-job", "job.so",
                           "--write-reference-state", "s.json"),
                 "--write-reference-state belongs to --sql"),
                (self.base("check", "--test", "t.json", "--baseline-job", "a.so",
                           "--candidate-job", "b.so", "--candidate-submit-sql", "x"),
                 "--candidate-submit-sql belongs to --sql")):
            code, err = self.usage(argv)
            self.assertEqual(code, 2, argv)
            self.assertIn(needle, err)

    def subject(self, **kw):
        base = dict(sql=self.sql, parallelism=2, destination_ddl=None, reference_cmd=None,
                    reference_file=None, write_reference_state=None)
        base.update(kw)
        return sqlgate.Subject(argparse.Namespace(**base), need_ddl=kw.pop("need_ddl", False))

    def test_the_reference_is_bound_by_files_the_caller_names(self):
        ref = os.path.join(self.tmp, "ref.py")
        with open(ref, "w") as f:
            f.write("# reference\n")
        s = self.subject(reference_cmd="python3 '%s' --flag" % ref, reference_file=[ref])
        self.assertEqual(s.reference_cmd, ["python3", ref, "--flag"])
        self.assertEqual(s.reference_hashes(),
                         {"ref.py": hashlib.sha256(b"# reference\n").hexdigest()})
        with self.assertRaisesRegex(Usage, "needs --reference-file"):
            self.subject(reference_cmd="python3 ref.py")
        other = os.path.join(self.tmp, "d")
        os.makedirs(other)
        with open(os.path.join(other, "ref.py"), "w") as f:
            f.write("x")
        with self.assertRaisesRegex(Usage, "two files called ref.py"):
            self.subject(reference_file=[ref, os.path.join(other, "ref.py")])
        with self.assertRaisesRegex(Usage, "cannot be read"):
            self.subject(reference_file=[os.path.join(self.tmp, "absent.py")])

    def test_a_reference_state_is_written_only_by_a_reference_and_never_over_a_file(self):
        ref = os.path.join(self.tmp, "ref.py")
        with open(ref, "w") as f:
            f.write("# reference\n")
        with self.assertRaisesRegex(Usage, "needs --reference-cmd"):
            self.subject(write_reference_state=os.path.join(self.tmp, "state.json"))
        with self.assertRaisesRegex(Usage, "already exists"):
            self.subject(reference_cmd="python3 ref.py", reference_file=[ref],
                         write_reference_state=ref)
        s = self.subject(reference_cmd="python3 ref.py", reference_file=[ref],
                         write_reference_state=os.path.join(self.tmp, "state.json"))
        self.assertEqual(s.write_state, os.path.join(self.tmp, "state.json"))

    def test_the_sql_and_the_parallelism_must_be_usable(self):
        with self.assertRaisesRegex(Usage, "at least 1"):
            self.subject(parallelism=0)
        bad = os.path.join(self.tmp, "bad.sql")
        with open(bad, "wb") as f:
            f.write(b"\xff\xfe")
        with self.assertRaisesRegex(Usage, "not UTF-8"):
            self.subject(sql=bad)
        with self.assertRaisesRegex(Usage, "--destination-ddl is required"):
            sqlgate.Subject(argparse.Namespace(sql=self.sql, parallelism=2, destination_ddl=None,
                                               reference_cmd=None, reference_file=None,
                                               write_reference_state=None))

    def test_positions_are_partition_offset_pairs(self):
        self.assertEqual(sqlgate._positions_arg("0=30, 1=27,2=20", "--savepoint-at"),
                         {0: 30, 1: 27, 2: 20})
        for bad in ("30", "0:30", "a=1", "0=-1"):
            with self.assertRaises(Usage):
                sqlgate._positions_arg(bad, "--savepoint-at")

    def history(self, log, **kw):
        base = dict(history_from_job_start=False, reference_state=None, reference_state_sha256=None)
        base.update(kw)
        return sqlgate._history(argparse.Namespace(**base), log)

    def test_history_is_what_the_caller_declares_and_a_state_only_by_its_hash(self):
        d = os.path.join(self.tmp, "log")
        retained_log.write(d, "rides", "cluster-a", "topic-a", {0: (4, 9, []), 1: (0, 2, [])})
        log = retained_log.load(d)
        self.assertEqual(self.history(log)["mode"], "none")
        h = self.history(log, history_from_job_start=True)
        self.assertEqual((h["mode"], h["from"]), ("from-job-start", {"0": 4, "1": 0}))
        state = os.path.join(self.tmp, "state.json")
        with open(state, "w") as f:
            f.write("{}")
        sha = hashlib.sha256(b"{}").hexdigest()
        h = self.history(log, reference_state=state, reference_state_sha256=sha)
        self.assertEqual((h["mode"], h["state"], h["state_sha256"]),
                         ("reference-state", "reference-state.json", sha))
        with self.assertRaisesRegex(Usage, "needs --reference-state-sha256"):
            self.history(log, reference_state=state)
        with self.assertRaisesRegex(Usage, "hashes to"):
            self.history(log, reference_state=state, reference_state_sha256="0" * 64)
        with self.assertRaisesRegex(Usage, "two different claims"):
            self.history(log, history_from_job_start=True, reference_state=state,
                         reference_state_sha256=sha)


class _Build:
    def __init__(self, name, manifest, submit_sql="/x/clink_submit_sql"):
        self.name, self.manifest, self.submit_sql = name, manifest, submit_sql
        self.identity = {"manifest_unavailable_because": "the build printed none"}


def manifest(**changes):
    m = {"build": {"sql": True}, "connectors": [
        dict(sqlgate.CONNECTORS["kafka"], name="kafka"),
        dict(sqlgate.CONNECTORS["clickhouse_native"], name="clickhouse_native")]}
    m.update(changes)
    return m


class TestCapabilities(unittest.TestCase):
    def test_a_build_with_the_frontend_and_both_connectors_can_run_the_shape(self):
        self.assertEqual(sqlgate.capabilities(_Build("candidate", manifest())), [])

    def test_what_a_build_lacks_is_said_by_name(self):
        for build, needle in (
                (_Build("baseline", manifest(build={"sql": False})), "build.sql = False"),
                (_Build("baseline", manifest(), submit_sql=None), "no clink_submit_sql"),
                (_Build("baseline", None), "capability manifest is unavailable"),
                (_Build("baseline", manifest(connectors=[
                    dict(sqlgate.CONNECTORS["kafka"], name="kafka")])),
                 "reports no clickhouse_native connector"),
                (_Build("baseline", manifest(connectors=[
                    dict(sqlgate.CONNECTORS["kafka"], name="kafka", replayable=False),
                    dict(sqlgate.CONNECTORS["clickhouse_native"], name="clickhouse_native")])),
                 "kafka.replayable = False")):
            reasons = sqlgate.capabilities(build)
            self.assertTrue(reasons)
            self.assertIn(needle, "; ".join(reasons))


if __name__ == "__main__":
    unittest.main()
