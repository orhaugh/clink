"""A SQL job as each build binds it: the supported shape, read from the plan.

Support is decided from the job graph a build itself prints for the SQL
(`clink_submit_sql --file job.sql -p N` with no Coordinator), never from the
SQL's text or its name. The shape upgrade validation supports is one chain:

    kafka_source_string
      -> json_string_to_row | json_string_to_row_columnar
      -> assign_timestamps_row            required before a window, optional otherwise
      -> filter_row_predicate | project_row | identity_row    any number
      -> row_compute_key -> tumbling_window_row               at most once
      -> row_bind_columns
      -> clickhouse_native_sink

every operator at one parallelism. Each operator may carry only the
parameters listed in PARAMS; each expression only the operators in VALUE_OPS
and PREDICATE_OPS; each column only the types in COLUMN_TYPES, and each
column the sink writes only the SQL types in SQL_TYPES. A window is keyed by
VARCHAR or BIGINT columns, assigns records by an event-time column declared
BIGINT (epoch milliseconds), counts rows (COUNT(*)) and sums exact columns
(SUM over BIGINT or DECIMAL), not DISTINCT, with its start and end written as
BIGINT. Anything else is Unsupported, with the operator, parameter or
expression named.

Operators are identified as the engine identifies their state
(`stable_operator_id_hash`, include/clink/core/types.hpp): an operator
without a uid keeps its state under FNV-1a 64 of "node/<graph node id>",
which a SQL plan's operators all are but its sink, and a sink is given its
graph node id as its uid by the Worker that runs it, so it keeps state under
FNV-1a 64 of "uid/<graph node id>". A build that numbers the same SQL's
operators differently derives other ids, and the savepoint's state is then
not where it looks.

The SQL's endpoints are relocated in its text, option by option, and the
relocation is then checked in the plan: the build's plan for the relocated
text names only the endpoints given, and differs from its plan for the
original text in nothing else.

A script is one job: CREATE TABLE statements for one Kafka table and one
ClickHouse table, and one INSERT INTO ... SELECT. Each INSERT a script holds
is submitted as a job of its own, and a check restores, relocates and
examines one, so script() refuses any other statement before a build reads
the text, and parse_plan refuses a build that prints more than one graph for
it. The second is the rule; the first says why in the user's own terms.
"""

import json
import re

SOURCE = "kafka_source_string"
BRIDGES = ("json_string_to_row", "json_string_to_row_columnar")
ASSIGNER = "assign_timestamps_row"
WINDOW = "tumbling_window_row"
BIND = "row_bind_columns"
SINK = "clickhouse_native_sink"
RECORD_WISE = ("filter_row_predicate", "project_row", "identity_row")

# The parameters each operator may carry. A parameter outside its list is
# refused by name: what it does to a restore has not been examined.
PARAMS = {
    SOURCE: {"brokers", "topic", "group_id", "auto_offset_reset", "schema_columns",
             "projected_columns", "decimal_columns", "client_id"},
    "json_string_to_row": {"schema_columns", "projected_columns", "source", "table",
                           "decimal_columns"},
    "json_string_to_row_columnar": {"schema_columns", "projected_columns", "source", "table",
                                    "decimal_columns"},
    ASSIGNER: {"column", "out_of_order_ms", "idle_timeout_ms"},
    "filter_row_predicate": {"predicate"},
    "project_row": {"outputs"},
    "identity_row": set(),
    "row_compute_key": {"columns"},
    WINDOW: {"aggregates", "size_ms", "time_column", "group_keys", "group_key_outputs",
             "window_start_output", "window_end_output", "columnar_output",
             "allowed_lateness_ms"},
    BIND: {"select_columns", "sink_columns"},
    SINK: {"host", "port", "database", "table", "user", "password", "batch_interval_ms",
           "insert_format", "schema_columns", "sql_column_types", "decimal_columns"},
}

# Parameters that say where an operator connects, which relocation rewrites.
SOURCE_ENDPOINT = ("brokers",)
SINK_ENDPOINT = ("host", "port", "database", "user", "password")

# Scalar operators of a projection or an expression operand: each a pure
# function of the record's own columns.
VALUE_OPS = frozenset((
    "add", "sub", "mul", "div", "mod", "neg", "concat", "upper", "lower", "length", "coalesce",
    "nullif", "greatest", "least", "abs", "floor", "ceil", "ceiling", "round",
    "cast_int", "cast_float", "cast_str", "cast_bool", "cast_decimal"))
PREDICATE_OPS = frozenset(("eq", "ne", "lt", "le", "gt", "ge", "and", "or", "not", "is_null",
                           "is_not_null", "like", "in"))
_COMPARISONS = frozenset(("eq", "ne", "lt", "le", "gt", "ge"))

# Column types as the plan spells them (schema_columns): BIGINT, DOUBLE,
# VARCHAR, BOOLEAN, TIMESTAMP and DECIMAL(p, s). A source table's own schema
# carries a TIMESTAMP as text (`str`), and the decoder after it as `ts_ms`.
COLUMN_TYPES = re.compile(r"^(i64|f64|str|bool|ts_ms|dec_\d{1,2}_\d{1,2})$")
EXACT_TYPES = re.compile(r"^(i64|dec_\d{1,2}_\d{1,2})$")
# The SQL types of the columns a sink writes, as the plan spells them
# (sql_column_types), which tells apart what schema_columns carries alike.
SQL_TYPES = re.compile(r"^(BIGINT|VARCHAR|DOUBLE|BOOLEAN|TIMESTAMP\(3\)|"
                       r"DECIMAL\(\d{1,2}, ?\d{1,2}\))$")
KEY_SQL_TYPES = ("VARCHAR", "BIGINT")


class Unsupported(Exception):
    """A plan, or a configuration, outside the supported shape."""


class PlanError(Exception):
    """What a build printed is not a plan."""


def operator_id(node, sink=False):
    """The id a SQL plan's operator keeps its state under: by its graph node,
    or for a sink by the uid a Worker gives it, which is that node's id."""
    h = 0xCBF29CE484222325
    for b in (("uid/" if sink else "node/") + node).encode("utf-8"):
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return str(h or 1)


class Op:
    def __init__(self, raw):
        if not isinstance(raw, dict) or not isinstance(raw.get("id"), str) or not raw["id"] \
                or not isinstance(raw.get("type"), str):
            raise PlanError("an operator without an id and a type")
        self.id = raw["id"]
        self.type = raw["type"]
        self.parallelism = raw.get("parallelism")
        self.inputs = list(raw.get("inputs") or [])
        self.params = dict(raw.get("params") or {})
        self.key_by = raw.get("key_by") or ""
        self.raw = raw
        if any(not isinstance(v, str) for v in self.params.values()):
            raise PlanError("operator %s carries a parameter that is not text" % self.id)

    @property
    def op_id(self):
        return operator_id(self.id, sink=self.type.endswith("_sink"))

    def describe(self):
        return "%s (%s)" % (self.id, self.type)


class Plan:
    def __init__(self, doc, text):
        if not isinstance(doc, dict) or not isinstance(doc.get("ops"), list) or not doc["ops"]:
            raise PlanError("no operators")
        self.document = doc
        self.text = text
        self.ops = [Op(o) for o in doc["ops"]]
        self.by_id = {o.id: o for o in self.ops}
        if len(self.by_id) != len(self.ops):
            raise PlanError("two operators share an id")


def parse_plan(text):
    """The job graph `clink_submit_sql --file` prints: the one line that is a
    JSON object with ops, which log lines may precede. A build prints one
    graph for each job the script submits, and more than one is Unsupported:
    a check restores one job and would leave the others unexamined."""
    graphs = []
    for line in text.split("\n"):
        if not line.strip().startswith("{"):
            continue
        try:
            doc = json.loads(line)
        except ValueError:
            continue
        if isinstance(doc, dict) and "ops" in doc:
            graphs.append((doc, line))
    if len(graphs) > 1:
        raise Unsupported(
            "the build compiles the SQL to %d jobs, one for each statement that writes: upgrade "
            "validation restores one job from one savepoint. Give the script of the job the "
            "savepoint was taken from, with its one INSERT" % len(graphs))
    if graphs:
        return Plan(*graphs[0])
    try:
        return Plan(json.loads(text), text)
    except ValueError:
        raise PlanError("the build printed no job graph: %s" % redact(text.strip()[-400:]))


# ---- expressions ----------------------------------------------------------------------

def _value(e, where):
    if not isinstance(e, dict):
        raise Unsupported("%s holds an expression that is not an object" % where)
    keys = set(e)
    if keys == {"col"} and isinstance(e["col"], str):
        return
    if keys == {"lit"}:
        if isinstance(e["lit"], (dict, list)):
            raise Unsupported("%s holds a literal that is not a scalar" % where)
        return
    op = e.get("op")
    if op == "case":
        if keys - {"op", "branches", "else"} or not isinstance(e.get("branches"), list):
            raise Unsupported("%s holds a CASE this version does not read" % where)
        for b in e["branches"]:
            if not isinstance(b, dict) or set(b) != {"when", "then"}:
                raise Unsupported("%s holds a CASE branch this version does not read" % where)
            _predicate(b["when"], where)
            _value(b["then"], where)
        if "else" in e:
            _value(e["else"], where)
        return
    if op == "udf":
        raise Unsupported("%s calls the user-defined function %s: a function supplied to the "
                          "job runs code the plan does not show, so a restore that keeps the "
                          "plan need not keep its results; rewrite the expression with built-in "
                          "operators" % (where, e.get("name")))
    if op not in VALUE_OPS:
        raise Unsupported("%s uses %r, which is not among the scalar operators upgrade "
                          "validation supports (%s)" % (where, op, ", ".join(sorted(VALUE_OPS))))
    if keys - {"op", "args"} or not isinstance(e.get("args"), list):
        raise Unsupported("%s gives %s arguments this version does not read" % (where, op))
    for a in e["args"]:
        _value(a, where)


def _predicate(p, where):
    if not isinstance(p, dict) or not isinstance(p.get("op"), str):
        raise Unsupported("%s holds a predicate that is not an object with an op" % where)
    op = p["op"]
    keys = set(p) - {"op"}
    if op not in PREDICATE_OPS:
        raise Unsupported("%s uses the predicate %r, which is not among those upgrade validation "
                          "supports (%s)" % (where, op, ", ".join(sorted(PREDICATE_OPS))))
    if op in ("and", "or"):
        if keys != {"args"} or not isinstance(p["args"], list):
            raise Unsupported("%s holds an %s this version does not read" % (where, op.upper()))
        for a in p["args"]:
            _predicate(a, where)
        return
    if op == "not":
        if keys != {"arg"}:
            raise Unsupported("%s holds a NOT this version does not read" % where)
        _predicate(p["arg"], where)
        return
    left = keys & {"col", "col_expr"}
    if len(left) != 1:
        raise Unsupported("%s holds a %s with no single left operand" % (where, op))
    if "col_expr" in p:
        _value(p["col_expr"], where)
    elif not isinstance(p["col"], str):
        raise Unsupported("%s names a column that is not text" % where)
    rest = keys - left
    if op in ("is_null", "is_not_null"):
        ok = not rest
    elif op == "like":
        ok = rest == {"pattern"} and isinstance(p["pattern"], str)
    elif op == "in":
        ok = rest == {"values"} and isinstance(p["values"], list) and \
            not any(isinstance(v, (dict, list)) for v in p["values"])
    else:
        ok = len(rest) == 1 and rest <= {"literal", "rhs_col", "rhs_expr"}
        if ok and "rhs_expr" in p:
            _value(p["rhs_expr"], where)
        if ok and "literal" in p and isinstance(p["literal"], (dict, list)):
            ok = False
    if not ok:
        raise Unsupported("%s holds a %s whose operands this version does not read" % (where, op))


def _json_param(op, name):
    try:
        return json.loads(op.params.get(name, ""))
    except ValueError:
        raise Unsupported("operator %s's %s cannot be read from the plan" % (op.describe(), name))


def _csv(text):
    return [x for x in (text or "").split(",") if x]


def _whole(op, name, default=None):
    text = op.params.get(name)
    if text is None:
        if default is None:
            raise Unsupported("operator %s gives no %s" % (op.describe(), name))
        return default
    if not re.fullmatch(r"-?\d{1,18}", text):
        raise Unsupported("operator %s's %s is %r, not a whole number" % (op.describe(), name, text))
    return int(text)


def schema(text, where):
    """`name:type;name:type` as [(name, type)], every type one this contract
    reads."""
    out = []
    for item in [x for x in (text or "").split(";") if x]:
        name, sep, kind = item.partition(":")
        if not sep or not name:
            raise Unsupported("%s holds %r, which is not a column and its type" % (where, item))
        if not COLUMN_TYPES.match(kind):
            raise Unsupported("%s gives column %s the type %s; upgrade validation reads BIGINT, "
                              "DOUBLE, VARCHAR, BOOLEAN, TIMESTAMP(3) and DECIMAL(p, s) columns"
                              % (where, name, kind))
        out.append((name, kind))
    return out


def sql_types(sink):
    """{column: SQL type} of what a sink writes, every type one this contract
    reads."""
    text = sink.params.get("sql_column_types")
    if not text:
        raise Unsupported("the plan does not say which SQL types the sink %s writes (no "
                          "sql_column_types), so what its columns hold cannot be read from it"
                          % sink.id)
    out = {}
    for item in [x for x in text.split(";") if x]:
        name, sep, kind = item.partition(":")
        if not sep or not name:
            raise Unsupported("the sink's column types hold %r, which is not a column and its "
                              "type" % item)
        if not SQL_TYPES.match(kind):
            raise Unsupported("the sink table declares column %s as %s; upgrade validation "
                              "supports sink columns declared BIGINT, DOUBLE, VARCHAR, BOOLEAN, "
                              "TIMESTAMP(3) and DECIMAL(p, s)" % (name, kind))
        out[name] = kind
    return out


# ---- the shape ------------------------------------------------------------------------

class Shape:
    """One supported plan, with what each later step needs read out of it."""

    def __init__(self):
        self.kind = None            # "records" | "windows"
        self.parallelism = None
        self.source = self.bridge = self.assigner = self.window = self.bind = self.sink = None
        self.record_wise = []
        self.key = None
        self.time_column = None
        self.lag_ms = None
        self.size_ms = None
        self.allowed_lateness_ms = 0
        self.group_keys = []
        self.aggregates = []        # [{"function", "input", "output", "column"}]
        self.identity = []          # sink columns naming one window's row: keys, start, end
        self.key_columns = []       # the sink columns holding the group key
        self.start_column = self.end_column = None
        self.sink_columns = []      # [(name, plan type)]

    @property
    def state_holders(self):
        """Which operator holds which state, by the id it is kept under."""
        out = {"source": self.source.op_id}
        if self.assigner is not None:
            out["watermarks"] = self.assigner.op_id
        if self.window is not None:
            out["windows"] = self.window.op_id
        return out

    def endpoints(self):
        s, k = self.source.params, self.sink.params
        return {"source": {"brokers": s.get("brokers"), "topic": s.get("topic"),
                           "group_id": s.get("group_id", "clink")},
                "sink": {"host": k.get("host"), "port": k.get("port"),
                         "database": k.get("database"), "table": k.get("table"),
                         "user": k.get("user"), "password": k.get("password")}}

    def document(self):
        """What the evidence and the report record of the plan: its operators
        as the engine names their state, and the semantics read from it. No
        endpoint is part of it."""
        ops = []
        for o in [self.source, self.bridge, self.assigner] + self.record_wise + \
                [self.key, self.window, self.bind, self.sink]:
            if o is None:
                continue
            ops.append({"node": o.id, "type": o.type, "op_id": o.op_id,
                        "parallelism": o.parallelism})
        doc = {"kind": self.kind, "parallelism": self.parallelism, "operators": ops,
               "state_holders": self.state_holders,
               "source": {"topic": self.source.params.get("topic"),
                          "schema_columns": self.source.params.get("schema_columns", ""),
                          "decimal_columns": self.source.params.get("decimal_columns", ""),
                          "auto_offset_reset": self.source.params.get("auto_offset_reset", "")},
               "sink": {"table": self.sink.params.get("table"),
                        "columns": [list(c) for c in self.sink_columns],
                        "sql_column_types": self.sink.params.get("sql_column_types", "")},
               "record_wise": [{"node": o.id, "type": o.type, "params": dict(o.params)}
                               for o in self.record_wise]}
        if self.assigner is not None:
            doc["watermark"] = {"column": self.time_column, "lag_ms": self.lag_ms,
                                "idleness": "none"}
        if self.window is not None:
            doc["window"] = {"size_ms": self.size_ms, "time_column": self.time_column,
                             "allowed_lateness_ms": self.allowed_lateness_ms,
                             "group_keys": list(self.group_keys),
                             "key_columns": list(self.key_columns),
                             "identity": list(self.identity),
                             "start_column": self.start_column, "end_column": self.end_column,
                             "aggregates": [dict(a) for a in self.aggregates]}
        return doc


def classify(plan, parallelism=None):
    """The plan's Shape, or Unsupported with what is outside the contract."""
    sh = Shape()
    ops = plan.ops
    for o in ops:
        allowed = PARAMS.get(o.type)
        if allowed is None:
            raise Unsupported(
                "operator %s is not part of the supported shape: upgrade validation supports a "
                "Kafka source, record-wise filters and projections, one keyed event-time "
                "tumbling window and the ClickHouse native sink%s" % (o.describe(), _hint(o.type)))
        extra = sorted(set(o.params) - allowed)
        if extra:
            raise Unsupported("operator %s carries the parameter %s, which upgrade validation "
                              "does not support for it%s" % (o.describe(), extra[0],
                                                             _param_hint(o.type, extra[0])))
    sources = [o for o in ops if o.type == SOURCE]
    sinks = [o for o in ops if o.type == SINK]
    if len(sources) != 1 or len(sinks) != 1:
        raise Unsupported("the job has %d Kafka source(s) and %d ClickHouse native sink(s); "
                          "upgrade validation supports one of each" % (len(sources), len(sinks)))
    sh.source, sh.sink = sources[0], sinks[0]

    # The chain, sink first, each operator with exactly one input.
    chain, at = [], sh.sink
    while True:
        chain.append(at)
        if len(chain) > len(ops):
            raise Unsupported("the job graph has a cycle")
        if not at.inputs:
            break
        if len(at.inputs) != 1 or at.inputs[0] not in plan.by_id:
            raise Unsupported("operator %s has several inputs; upgrade validation supports one "
                              "chain from the source to the sink" % at.describe())
        at = plan.by_id[at.inputs[0]]
    if len(chain) != len(ops):
        raise Unsupported("the job graph holds operators outside the chain from its source to "
                          "its sink")
    chain.reverse()
    if chain[0] is not sh.source:
        raise Unsupported("the chain into the sink does not start at the job's source")

    levels = sorted({o.parallelism for o in ops if isinstance(o.parallelism, int)})
    if len(levels) != 1 or any(not isinstance(o.parallelism, int) for o in ops) or levels[0] < 1:
        raise Unsupported("the job's operators run at parallelism %s; upgrade validation "
                          "supports one parallelism for the whole job"
                          % sorted({str(o.parallelism) for o in ops}))
    sh.parallelism = levels[0]
    if parallelism is not None and sh.parallelism != parallelism:
        raise Unsupported("the plan runs at parallelism %d, not the %d given"
                          % (sh.parallelism, parallelism))

    i = 1
    if i >= len(chain) or chain[i].type not in BRIDGES:
        raise Unsupported("the source's records are not decoded as JSON directly after it "
                          "(format = 'json' on the source table)")
    sh.bridge = chain[i]
    i += 1
    schema(sh.source.params.get("schema_columns"), "the source table")
    schema(sh.bridge.params.get("schema_columns"), "the source table")
    if i < len(chain) and chain[i].type == ASSIGNER:
        sh.assigner = chain[i]
        i += 1
        sh.time_column = sh.assigner.params.get("column", "")
        sh.lag_ms = _whole(sh.assigner, "out_of_order_ms", 0)
        if not sh.time_column or sh.lag_ms < 0:
            raise Unsupported("the watermark's column or lag cannot be read from the plan")
        if _whole(sh.assigner, "idle_timeout_ms", 0) != 0:
            raise Unsupported(
                "the source declares idle_timeout_ms: a partition is then left out of the "
                "watermark after a stretch of wall-clock time, which the source's records do "
                "not show and a replay cannot reproduce; upgrade validation supports a "
                "watermark without idleness")
    while i < len(chain) and chain[i].type in RECORD_WISE:
        o = chain[i]
        if o.type == "filter_row_predicate":
            _predicate(_json_param(o, "predicate"), "filter %s" % o.id)
        elif o.type == "project_row":
            outputs = _json_param(o, "outputs")
            if not isinstance(outputs, list):
                raise Unsupported("projection %s's outputs cannot be read" % o.id)
            for out in outputs:
                if not isinstance(out, dict) or not isinstance(out.get("name"), str) \
                        or "expr" not in out:
                    raise Unsupported("projection %s's outputs cannot be read" % o.id)
                _value(out["expr"], "projection %s, output %s" % (o.id, out["name"]))
        sh.record_wise.append(o)
        i += 1
    if i < len(chain) and chain[i].type == "row_compute_key":
        sh.key = chain[i]
        i += 1
        if i >= len(chain) or chain[i].type != WINDOW:
            raise Unsupported("operator %s keys the stream for %s; upgrade validation supports a "
                              "key only into one tumbling window" % (
                                  sh.key.describe(),
                                  chain[i].describe() if i < len(chain) else "nothing"))
    if i < len(chain) and chain[i].type == WINDOW:
        if sh.key is None:
            raise Unsupported("the window %s is not keyed; upgrade validation supports a keyed "
                              "window (GROUP BY the window and at least one column)" % chain[i].id)
        _window(sh, chain[i])
        i += 1
    while i < len(chain) and chain[i].type == "identity_row":
        i += 1
    if i >= len(chain) or chain[i].type != BIND:
        raise Unsupported("operator %s sits where the rows are bound to the sink's columns; "
                          "upgrade validation supports the job's rows written as they are"
                          % (chain[i].describe() if i < len(chain) else "nothing"))
    sh.bind = chain[i]
    i += 1
    if i != len(chain) - 1:
        raise Unsupported("operator %s sits between the binding and the sink"
                          % chain[i].describe())
    for o in ops:
        if o.key_by and o is not sh.window:
            raise Unsupported("operator %s is keyed; upgrade validation supports keyed state "
                              "only in one tumbling window" % o.describe())
    _sink(sh)
    sh.kind = "windows" if sh.window is not None else "records"
    return sh


def _hint(kind):
    if "join" in kind:
        return ("; a join keeps state this version does not decode, and an external lookup "
                "reads a system a replay cannot reproduce")
    if "session" in kind or "sliding" in kind or "hopping" in kind or "cumulate" in kind:
        return "; of the windows, only TUMBLE is supported"
    if kind in ("group_aggregate_row", "distinct_row") or "aggregate" in kind:
        return "; a GROUP BY without a window keeps state this version does not decode"
    if kind in ("row_to_json_string", "clickhouse_sink"):
        return ("; rows turned into text are written by a text sink, and a ClickHouse table "
                "chooses the native sink with insert_format = 'native'")
    if kind.endswith("_sink") or "sink" in kind:
        return ("; relocating another sink's writes, pending commits and recovery has not been "
                "shown safe")
    if kind.endswith("_source") or "source" in kind:
        return "; another source's positions cannot be served from a retained Kafka log"
    return ""


def _param_hint(kind, name):
    if kind == WINDOW and name == "late_records_to_dlq":
        return ": late records routed to a second output are outside the contract"
    if kind == SINK and (name.startswith("tls") or name == "secure"):
        return (": the check writes to a disposable server on loopback, which is not the "
                "secured destination; remove the option from the copy of the SQL that is "
                "validated only if the job's meaning does not depend on it")
    if kind == SOURCE:
        return (": the check reads a retained log from a replica on loopback, in plain text, "
                "at the isolation level the log was retained at")
    return ""


_INEXACT_SUM = ("SUM %s is computed or written as %s: upgrade validation supports exact sums, "
                "over BIGINT or DECIMAL columns; a sum of DOUBLE values depends on the order "
                "they are added in, which a replay does not fix")


def _window(sh, win):
    sh.window = win
    if sh.assigner is None:
        raise Unsupported(
            "the watermark is not assigned directly after the source: a window's results then "
            "depend on a watermark the source's records do not determine (declare "
            "event_time_column on the source table)")
    if win.key_by != "row_key":
        raise Unsupported("the window %s is keyed by %r, not by the key computed before it"
                          % (win.id, win.key_by))
    sh.size_ms = _whole(win, "size_ms")
    if sh.size_ms <= 0:
        raise Unsupported("the window's size cannot be read from the plan")
    if win.params.get("time_column", "") != sh.time_column:
        raise Unsupported("the window assigns records by %s and the watermark advances on %s: "
                          "event time and the watermark must be the same column"
                          % (win.params.get("time_column"), sh.time_column))
    declared = dict(schema(sh.source.params.get("schema_columns"), "the source table"))
    if declared.get(sh.time_column) != "i64":
        raise Unsupported("the event-time column %s is not declared BIGINT (the plan carries it "
                          "as %s); upgrade validation supports an event-time column declared "
                          "BIGINT, holding epoch milliseconds"
                          % (sh.time_column, declared.get(sh.time_column, "no column")))
    sh.allowed_lateness_ms = _whole(win, "allowed_lateness_ms", 0)
    if sh.allowed_lateness_ms < 0:
        raise Unsupported("the window's allowed lateness cannot be read from the plan")
    for o in sh.record_wise:
        if o.type != "project_row":
            continue
        passed = False
        for out in _json_param(o, "outputs"):
            if out.get("name") == sh.time_column:
                passed = out.get("expr") == {"col": sh.time_column}
        if not passed:
            raise Unsupported("projection %s does not pass the time column %s through unchanged, "
                              "so the window would assign records by another time than the "
                              "watermark advanced on" % (o.id, sh.time_column))
    sh.group_keys = _csv(win.params.get("group_keys"))
    if not sh.group_keys:
        raise Unsupported("the window groups by no column; upgrade validation supports a keyed "
                          "window")
    outputs = _csv(win.params.get("group_key_outputs"))
    if len(outputs) != len(sh.group_keys):
        outputs = list(sh.group_keys)
    sh._group_outputs = outputs
    sh._start_output = win.params.get("window_start_output", "window_start")
    sh._end_output = win.params.get("window_end_output", "window_end")
    aggs = _json_param(win, "aggregates")
    if not isinstance(aggs, list) or not aggs:
        raise Unsupported("the window's aggregates cannot be read from the plan")
    for a in aggs:
        if not isinstance(a, dict) or not isinstance(a.get("name"), str):
            raise Unsupported("the window's aggregates cannot be read from the plan")
        fn, name, column = a.get("fn"), a["name"], a.get("input_column") or ""
        if a.get("distinct"):
            raise Unsupported("aggregate %s is DISTINCT; upgrade validation supports COUNT(*) "
                              "and SUM" % name)
        if fn == "count" and column:
            raise Unsupported("aggregate %s is COUNT(%s), which counts the rows where the column "
                              "is not NULL; upgrade validation supports COUNT(*)" % (name, column))
        if fn not in ("count", "sum"):
            raise Unsupported("aggregate %s is %s; upgrade validation supports COUNT(*) and SUM"
                              % (name, str(fn).upper()))
        if fn == "sum" and not column:
            raise Unsupported("aggregate %s sums no column" % name)
        if a.get("percentile") not in (None, 0, 0.0) or a.get("separator") not in (None, ""):
            raise Unsupported("aggregate %s carries a percentile or a separator" % name)
        sh.aggregates.append({"function": fn, "input": column or None, "output": name})
    # What the window itself computes each aggregate as, where the plan says.
    computed = dict(schema(win.params.get("columnar_output"), "the window's output"))
    for a in sh.aggregates:
        kind = computed.get(a["output"])
        if a["function"] == "sum" and kind is not None and not EXACT_TYPES.match(kind):
            raise Unsupported(_INEXACT_SUM % (a["output"], kind))


def _sink(sh):
    sink, bind = sh.sink, sh.bind
    if sink.params.get("insert_format", "native") != "native":
        raise Unsupported("the sink writes %s, not the native format"
                          % sink.params.get("insert_format"))
    if not sink.params.get("table"):
        raise Unsupported("the sink names no table")
    password = sink.params.get("password", "")
    if password and not password.startswith("env://"):
        raise Unsupported(
            "the sink's password is written in the SQL itself: evidence is portable and holds "
            "no secret, and this SQL would be kept in it; name the password as "
            "'env://<variable>' and set the variable where the job runs")
    sh.sink_columns = schema(sink.params.get("schema_columns"), "the sink table")
    names = [n for n, _ in sh.sink_columns]
    declared = sql_types(sink)
    if sorted(declared) != sorted(names):
        raise Unsupported("the sink's column types name %s and its schema %s"
                          % (",".join(sorted(declared)), ",".join(sorted(names))))
    select = _csv(bind.params.get("select_columns"))
    bound = _csv(bind.params.get("sink_columns"))
    if len(select) != len(bound) or not select:
        raise Unsupported("the binding into the sink's columns cannot be read")
    if sorted(bound) != sorted(names):
        raise Unsupported("the job writes the columns %s and the sink table declares %s"
                          % (",".join(bound), ",".join(names)))
    if sh.window is None:
        return
    to_sink = dict(zip(select, bound))
    types = dict(sh.sink_columns)

    def column(output, what):
        if output not in to_sink:
            raise Unsupported("%s %s is not written to the sink, so a window's row cannot be "
                              "identified there" % (what, output))
        return to_sink[output]

    sh.key_columns = [column(o, "the group key") for o in sh._group_outputs]
    for c in sh.key_columns:
        if declared[c] not in KEY_SQL_TYPES:
            raise Unsupported("the group key %s is declared %s; upgrade validation supports a "
                              "window keyed by VARCHAR and BIGINT columns, whose values name a "
                              "window the same way in its state and in its row" % (c, declared[c]))
    sh.start_column = column(sh._start_output, "the window's start")
    sh.end_column = column(sh._end_output, "the window's end")
    for c in (sh.start_column, sh.end_column):
        if types[c] != "i64":
            raise Unsupported("the sink column %s holds a window bound as %s; upgrade "
                              "validation supports window_start and window_end written as "
                              "BIGINT, in epoch milliseconds" % (c, types[c]))
    sh.identity = sh.key_columns + [sh.start_column, sh.end_column]
    for a in sh.aggregates:
        a["column"] = column(a["output"], "the aggregate")
        kind = types[a["column"]]
        if a["function"] == "count" and kind != "i64":
            raise Unsupported("COUNT(*) is written to %s as %s, not BIGINT" % (a["column"], kind))
        if a["function"] == "sum" and not EXACT_TYPES.match(kind):
            raise Unsupported(_INEXACT_SUM % (a["column"], kind))
    written = set(sh.identity) | {a["column"] for a in sh.aggregates}
    if written != set(names):
        raise Unsupported("the sink's columns %s are neither the window's key, its bounds nor "
                          "an aggregate" % ",".join(sorted(set(names) - written)))


# ---- comparing plans ------------------------------------------------------------------

def _masked(plan):
    """A plan's operators with the endpoint parameters left out."""
    out = []
    for o in plan.ops:
        hide = SOURCE_ENDPOINT if o.type == SOURCE else SINK_ENDPOINT if o.type == SINK else ()
        out.append({"id": o.id, "type": o.type, "parallelism": o.parallelism,
                    "inputs": o.inputs, "key_by": o.key_by,
                    "params": {k: v for k, v in sorted(o.params.items()) if k not in hide}})
    return out


def differences(a, b, a_name, b_name):
    """How two plans differ, endpoints aside: [] when they bind the same job."""
    ma, mb = _masked(a), _masked(b)
    if ma == mb:
        return []
    out = []
    ids_a, ids_b = [o["id"] for o in ma], [o["id"] for o in mb]
    if ids_a != ids_b:
        out.append("%s plans the operators %s, %s plans %s" % (
            a_name, ",".join(ids_a), b_name, ",".join(ids_b)))
        return out
    for x, y in zip(ma, mb):
        if x == y:
            continue
        if x["type"] != y["type"]:
            out.append("%s is %s in %s and %s in %s" % (x["id"], x["type"], a_name, y["type"], b_name))
            continue
        for k in ("parallelism", "inputs", "key_by"):
            if x[k] != y[k]:
                out.append("%s's %s is %r in %s and %r in %s" % (x["id"], k, x[k], a_name, y[k], b_name))
        for k in sorted(set(x["params"]) | set(y["params"])):
            va, vb = x["params"].get(k), y["params"].get(k)
            if va != vb:
                out.append("%s's %s is %s in %s and %s in %s" % (
                    x["id"], k, _short(va), a_name, _short(vb), b_name))
    return out


def _short(v):
    if v is None:
        return "absent"
    return repr(v if len(v) <= 120 else v[:117] + "...")


# ---- relocation -----------------------------------------------------------------------

class RelocationError(Exception):
    """The SQL's endpoints could not be rewritten as text."""


def _tokens(sql):
    """(kind, text, start, end): kind is word, string, punct. Comments and
    blanks are skipped; a string's text is its value with '' unescaped."""
    out, i, n = [], 0, len(sql)
    while i < n:
        c = sql[i]
        if c.isspace():
            i += 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j + 1
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            if j < 0:
                raise RelocationError("a comment that does not end")
            i = j + 2
        elif c == "'":
            j, value = i + 1, []
            while True:
                if j >= n:
                    raise RelocationError("a string that does not end")
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        value.append("'")
                        j += 2
                        continue
                    break
                value.append(sql[j])
                j += 1
            out.append(("string", "".join(value), i, j + 1))
            i = j + 1
        elif c == '"' or c == "`":
            j = sql.find(c, i + 1)
            if j < 0:
                raise RelocationError("a quoted name that does not end")
            out.append(("word", sql[i + 1:j], i, j + 1))
            i = j + 1
        elif c.isalnum() or c == "_":
            j = i
            while j < n and (sql[j].isalnum() or sql[j] in "_$."):
                j += 1
            out.append(("word", sql[i:j], i, j))
            i = j
        else:
            out.append(("punct", c, i, i + 1))
            i += 1
    return out


def _close(tokens, i):
    """The index of the parenthesis that closes the one at tokens[i]."""
    depth = 0
    for j in range(i, len(tokens)):
        if tokens[j][0] == "punct" and tokens[j][1] == "(":
            depth += 1
        elif tokens[j][0] == "punct" and tokens[j][1] == ")":
            depth -= 1
            if depth == 0:
                return j
    raise RelocationError("a parenthesis that does not close")


def tables(sql):
    """Each CREATE TABLE ... WITH (...) of the script: its name, its options
    as {key: (value, start, end)} with the value's place in the text, and
    where its option list closes."""
    toks = _tokens(sql)
    out, i = [], 0

    def word(j, text):
        return j < len(toks) and toks[j][0] == "word" and toks[j][1].upper() == text

    while i < len(toks):
        if not (word(i, "CREATE") and (word(i + 1, "TABLE") or (
                word(i + 1, "TEMPORARY") and word(i + 2, "TABLE")))):
            i += 1
            continue
        j = i + (2 if word(i + 1, "TABLE") else 3)
        if word(j, "IF"):
            j += 3
        if j >= len(toks) or toks[j][0] != "word":
            raise RelocationError("a CREATE TABLE without a name")
        name = toks[j][1]
        j += 1
        if j < len(toks) and toks[j][1] == "(":
            j = _close(toks, j) + 1
        if not word(j, "WITH") or j + 1 >= len(toks) or toks[j + 1][1] != "(":
            i = j
            continue
        end = _close(toks, j + 1)
        options, k = {}, j + 2
        while k < end:
            key = toks[k]
            if key[0] not in ("word", "string") or k + 2 >= end + 1 or toks[k + 1][1] != "=":
                raise RelocationError("table %s's options are not key = 'value' pairs" % name)
            value = toks[k + 2]
            if value[0] not in ("string", "word"):
                raise RelocationError("table %s's option %s has no value" % (name, key[1]))
            if key[1].lower() in options:
                raise RelocationError("table %s gives the option %s twice" % (name, key[1]))
            options[key[1].lower()] = (value[1], value[2], value[3])
            k += 3
            if k < end:
                if toks[k][1] != ",":
                    raise RelocationError("table %s's options are not separated by commas" % name)
                k += 1
        out.append({"name": name, "options": options, "close": toks[end][2]})
        i = end + 1
    return out


_ONE_JOB = ("upgrade validation supports a script that is one job: CREATE TABLE statements for "
            "one Kafka table and one ClickHouse table, and one INSERT INTO ... SELECT")


def statements(sql):
    """The script's statements, each its tokens, split at every `;`."""
    out, current = [], []
    for t in _tokens(sql):
        if t[0] == "punct" and t[1] == ";":
            if current:
                out.append(current)
            current = []
        else:
            current.append(t)
    if current:
        out.append(current)
    return out


def script(sql):
    """The two tables of a script that is one job, [the Kafka table, the
    ClickHouse table] as tables() gives them. Raises Unsupported, saying
    which statement or table is outside that, for any other script."""
    try:
        found, inserts, creates = tables(sql), 0, 0
        for tokens in statements(sql):
            words = []
            for t in tokens[:3]:
                if t[0] != "word":
                    break
                words.append(t[1].upper())
            if words[:2] == ["CREATE", "TABLE"] or words == ["CREATE", "TEMPORARY", "TABLE"]:
                creates += 1
            elif words[:2] == ["INSERT", "INTO"]:
                inserts += 1
            else:
                raise Unsupported(
                    "the script holds a statement that begins %r at line %d; %s. A statement "
                    "set, a view, a function, a model, ANALYZE and the rest are outside it" % (
                        " ".join(t[1] for t in tokens[:3]), sql.count("\n", 0, tokens[0][2]) + 1,
                        _ONE_JOB))
    except RelocationError as e:
        raise Unsupported("the SQL cannot be read as statements (%s), so its endpoints cannot "
                          "be relocated" % e)
    if inserts != 1:
        raise Unsupported("the script holds %d INSERT statements, and each is submitted as a job "
                          "of its own; %s" % (inserts, _ONE_JOB))
    if creates != len(found):
        raise Unsupported("the script holds %d CREATE TABLE statement(s) and %d of them give "
                          "their connector in WITH (...) options; %s" % (creates, len(found),
                                                                         _ONE_JOB))
    kinds = sorted((t["options"].get("connector") or ("",))[0].lower() for t in found)
    if kinds != ["clickhouse", "kafka"]:
        raise Unsupported("the script declares the connectors %s; %s" % (
            ", ".join(k or "(none)" for k in kinds) or "none", _ONE_JOB))
    return sorted(found, key=lambda t: (t["options"]["connector"][0].lower() != "kafka"))


# An option whose value is a secret, wherever a build quotes the script back.
_SECRET = re.compile(
    r"(?i)((?:[\w.\-]*(?:password|passwd|secret|token|credential|api[_.\-]?key|jaas)[\w.\-]*)"
    r"['\"`]?\s*(?:=|:)\s*)(?:'(?:[^']|'')*'?|\"(?:[^\"\\]|\\.)*\"?)")


def redact(text):
    """`text` with the value of every option that names a secret left out.
    A build that refuses a script quotes the line at fault, and what the
    gate quotes of a build's output goes into a report, which holds no
    secret."""
    return _SECRET.sub(lambda m: m.group(1) + "'<left out>'", text or "")


def _quote(v):
    return "'" + str(v).replace("'", "''") + "'"


def relocate(sql, brokers, sink):
    """The SQL with every Kafka table reading `brokers` and every ClickHouse
    table writing to `sink` ({"host", "port", "database", "user", "password"}),
    and nothing else changed. Returns (text, what was rewritten)."""
    edits, changed = [], []
    for t in tables(sql):
        connector = (t["options"].get("connector") or ("",))[0].lower()
        if connector == "kafka":
            wanted = {"brokers": brokers}
        elif connector == "clickhouse":
            wanted = {k: sink[k] for k in SINK_ENDPOINT}
        else:
            continue
        added = []
        for key, value in wanted.items():
            if key in t["options"]:
                _, start, end = t["options"][key]
                edits.append((start, end, _quote(value)))
            else:
                added.append("%s = %s" % (key, _quote(value)))
            changed.append("%s.%s" % (t["name"], key))
        if added:
            edits.append((t["close"], t["close"], ",\n    " + ",\n    ".join(added) + "\n"))
    out = sql
    for start, end, text in sorted(edits, reverse=True):
        out = out[:start] + text + out[end:]
    return out, changed


def relocation_faults(original, relocated, brokers, sink):
    """What is wrong with a relocation, judged in the plans: the endpoints
    the relocated plan names, and anything else that moved with them."""
    faults = []
    for o in relocated.ops:
        if o.type == SOURCE and o.params.get("brokers") != brokers:
            faults.append("the source %s still reads %s" % (o.id, o.params.get("brokers")))
        if o.type == SINK:
            for k in SINK_ENDPOINT:
                if o.params.get(k) != str(sink[k]):
                    faults.append("the sink %s's %s is %s, not the check's own" % (
                        o.id, k, "set" if k == "password" else repr(o.params.get(k))))
    faults += ["the relocated SQL binds another job: " + d
               for d in differences(original, relocated, "the SQL as given", "the relocated SQL")]
    return faults
