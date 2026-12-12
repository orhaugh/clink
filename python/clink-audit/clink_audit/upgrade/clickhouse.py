"""The disposable ClickHouse server a SQL check writes to, and its exact reader.

A restored job is never pointed at the destination its SQL names. Each build
writes to a database of its own, created for the check on a server that is
either started by the check (`--clickhouse-server=<binary>`, under the run's
isolation, with a generated configuration, loopback ports and a password
made for the run) or named by the caller as disposable
(`--clickhouse-endpoint`, which must be a loopback address). The password is
handed to processes in their environment and is in no file: the generated
configuration holds its SHA-256.

The destination table is created from the DDL the evidence binds, in the
check's own database, after the statement is seen to create one plain
MergeTree table and nothing else; the server is then asked what it made.

Rows are read back as canonical cells (clink-canonical-cells-v1), each from
an expression that is exact for its column's type, never from a rendering
that rounds:

    N            NULL
    I<n>         Int8..Int64, UInt8..UInt64
    F<16 hex>    Float64 by its bits (f<8 hex>: Float32); NaN is Fnan / fnan
    B0, B1       Bool
    S<text>      String (x<hex> when its bytes are not UTF-8)
    D<n>@<s>     Decimal(p, s) as its unscaled integer
    T<n>@<p>     DateTime64(p) as ticks (DateTime: p = 0)
    d<n>         Date, Date32 as days since 1970-01-01

A column of any other type is refused by name. Rows are kept as a multiset:
no row is merged with its equal.
"""

import decimal
import hashlib
import ipaddress
import json
import os
import re
import signal
import subprocess
import time
import urllib.error
import urllib.request

from .sqlplan import RelocationError, _tokens

MAX_ROWS = 5_000_000
PASSWORD_ENV = "CLINK_UPGRADE_CH_PASSWORD"
_NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_INTS = {"Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64"}


class ClickHouseError(Exception):
    """The server refused a statement, or did not answer."""


class Unsupported(Exception):
    """A destination outside what the check relocates and reads."""


def is_loopback(host):
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class Server:
    """A ClickHouse server reached over loopback HTTP, by one user."""

    def __init__(self, host, http_port, native_port, user, password, process=None, root=None):
        if not is_loopback(host):
            raise Unsupported("the ClickHouse endpoint %s is not a loopback address: a check "
                              "writes only to a disposable server on this machine's loopback"
                              % host)
        self.host, self.http_port, self.native_port = host, int(http_port), int(native_port)
        self.user, self.password = user, password
        self.process, self.root = process, root
        self.statements = 0

    @property
    def started_here(self):
        return self.process is not None

    def describe(self):
        return {"host": self.host, "http_port": self.http_port, "native_port": self.native_port,
                "user": self.user, "started_by_the_check": self.started_here}

    def query(self, sql, timeout_s=60):
        req = urllib.request.Request(
            "http://%s:%d/" % (self.host if ":" not in self.host else "[%s]" % self.host,
                               self.http_port),
            data=sql.encode("utf-8"),
            headers={"X-ClickHouse-User": self.user, "X-ClickHouse-Key": self.password})
        self.statements += 1
        try:
            with _NO_PROXY.open(req, timeout=timeout_s) as r:
                return r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace").strip()
            raise ClickHouseError("%s (statement: %s)" % (body[:600], sql[:160]))
        except (OSError, urllib.error.URLError) as e:
            raise ClickHouseError("the server at %s:%d did not answer: %s"
                                  % (self.host, self.http_port, e))

    def ping(self):
        try:
            return self.query("SELECT 1", timeout_s=3).strip() == "1"
        except ClickHouseError:
            return False

    def version(self):
        return self.query("SELECT version()").strip()

    def stop(self):
        p = self.process
        if p is None:
            return
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                pass
        try:
            p.wait(timeout=40)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            p.wait()


_CONFIG = """<clickhouse>
  <logger><level>warning</level><log>{root}/server.log</log><errorlog>{root}/server.err.log</errorlog><size>20M</size><count>1</count></logger>
  <listen_host>127.0.0.1</listen_host>
  <http_port>{http}</http_port>
  <tcp_port>{native}</tcp_port>
  <path>{root}/data/</path>
  <tmp_path>{root}/tmp/</tmp_path>
  <user_files_path>{root}/user_files/</user_files_path>
  <format_schema_path>{root}/format_schemas/</format_schema_path>
  <users_config>users.xml</users_config>
  <timezone>UTC</timezone>
  <max_server_memory_usage>{memory}</max_server_memory_usage>
  <mark_cache_size>67108864</mark_cache_size>
</clickhouse>
"""
_USERS = """<clickhouse>
  <profiles><default></default></profiles>
  <users><default>
    <password_sha256_hex>{sha}</password_sha256_hex>
    <networks><ip>127.0.0.1</ip></networks>
    <profile>default</profile><quota>default</quota>
    <access_management>1</access_management>
  </default></users>
  <quotas><default></default></quotas>
</clickhouse>
"""


def start(binary, root, wrap, password, ports, check, commands, memory_mib=2048,
          ready_timeout_s=180):
    """Starts a server from `binary` under `wrap`, on the two loopback ports
    given, and waits for it to answer. `check` is called while waiting and
    raises to stop the wait (an interrupt, the command's deadline)."""
    root = os.path.abspath(root)
    for d in ("data", "tmp", "user_files", "format_schemas"):
        os.makedirs(os.path.join(root, d), exist_ok=True)
    http, native = ports
    with open(os.path.join(root, "config.xml"), "w") as f:
        f.write(_CONFIG.format(root=root, http=http, native=native, memory=memory_mib << 20))
    with open(os.path.join(root, "users.xml"), "w") as f:
        f.write(_USERS.format(sha=hashlib.sha256(password.encode()).hexdigest()))
    name = os.path.basename(binary)
    argv = [binary] + ([] if name.endswith("-server") else ["server"]) + [
        "--config-file=%s" % os.path.join(root, "config.xml")]
    argv = wrap(argv)
    commands.append({"build": "clickhouse", "argv": argv, "process": "clickhouse-server"})
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR", "TZ") if k in os.environ}
    with open(os.path.join(root, "stdout.log"), "wb") as log:
        p = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                             env=env, cwd=root, start_new_session=True, close_fds=True)
    server = Server("127.0.0.1", http, native, "default", password, process=p, root=root)
    give_up = time.monotonic() + ready_timeout_s
    try:
        while not server.ping():
            if p.poll() is not None:
                raise ClickHouseError("the ClickHouse server exited with status %d before it "
                                      "answered; its log is %s" % (
                                          p.returncode, os.path.join(root, "server.err.log")))
            if time.monotonic() > give_up:
                raise ClickHouseError("the ClickHouse server did not answer within %d s"
                                      % ready_timeout_s)
            check()
            time.sleep(0.25)
    except BaseException:
        server.stop()
        raise
    return server


# ---- the destination's definition ------------------------------------------------------

class Destination:
    """One CREATE TABLE statement, read far enough to relocate it."""

    def __init__(self, text):
        self.text = text
        # ClickHouse reads a backslash in a string or a quoted name as an
        # escape, and the reading below does not: a definition holding one
        # could close a quotation where this reading does not see it.
        if "\\" in text:
            raise Unsupported("the destination's definition holds a backslash, which this check "
                              "does not read as ClickHouse does; write the definition without one")
        try:
            toks = _tokens(text)
        except RelocationError as e:
            raise Unsupported("the destination's definition cannot be read: %s" % e)
        words = [t[1].upper() if t[0] == "word" else t[1] for t in toks]
        if len(words) < 3 or words[0] != "CREATE" or words[1] != "TABLE":
            raise Unsupported("the destination's definition must be one CREATE TABLE statement")
        i = 2
        if words[i:i + 3] == ["IF", "NOT", "EXISTS"]:
            i += 3
        if i >= len(toks) or toks[i][0] != "word":
            raise Unsupported("the destination's definition names no table")
        start = toks[i][2]
        name = toks[i][1]
        end = toks[i][3]
        if i + 2 < len(toks) and toks[i + 1][1] == "." and toks[i + 2][0] == "word":
            name, end = toks[i + 2][1], toks[i + 2][3]
        elif "." in name and text[start] not in "`\"":
            name = name.split(".")[-1]
        # The name is written back between backquotes, so it must not be able
        # to end them.
        if text[end:end + 1] in ("`", '"'):
            raise Unsupported("the destination's table is named with a quotation mark inside "
                              "its name: the check relocates a table whose name is letters, "
                              "digits and underscores")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise Unsupported("the destination's table is named %r: the check relocates a table "
                              "whose name is letters, digits and underscores" % name)
        self.table, self._span = name, (start, end)
        for j, w in enumerate(words):
            if w == ";" and j != len(words) - 1:
                raise Unsupported("the destination's definition holds more than one statement")
            if toks[j][0] != "word":
                continue
            if w == "CLUSTER" and j > 0 and words[j - 1] == "ON":
                raise Unsupported("the destination is created ON CLUSTER: the check creates one "
                                  "table on one disposable server")
            if w == "SELECT":
                raise Unsupported("the destination's definition holds a query: the check creates "
                                  "an empty table and fills it only from the job")
        engines = [toks[j + 2][1] for j, w in enumerate(words[:-2])
                   if toks[j][0] == "word" and w == "ENGINE" and words[j + 1] == "="]
        if len(engines) != 1:
            raise Unsupported("the destination's definition must name its ENGINE once")
        self.engine = engines[0]
        if self.engine != "MergeTree":
            raise Unsupported(
                "the destination's engine is %s: upgrade validation supports a plain MergeTree "
                "table, where every row the job wrote is a row that can be read back (a "
                "replacing, summing, collapsing or aggregating engine merges rows, and a "
                "replicated or distributed one needs servers the check does not start)"
                % self.engine)

    def relocated(self, database):
        start, end = self._span
        return self.text[:start] + "`%s`.`%s`" % (database, self.table) + self.text[end:]


def create(server, destination, database, made=None):
    """Creates `database` (which must not exist) and the destination in it,
    then asks the server what it made. Returns [(column, type)]. `made` is a
    list the database's name is added to once it is seen not to exist and
    before it is created, so that whatever happens next it is known to be
    the check's own to drop."""
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,60}", database):
        raise ValueError("database name %r" % database)
    existing = server.query("SELECT count() FROM system.databases WHERE name = '%s'" % database)
    if existing.strip() != "0":
        raise ClickHouseError("the database %s already exists on the server: the check writes "
                              "only to a database it created" % database)
    if made is not None:
        made.append(database)
    server.query("CREATE DATABASE `%s`" % database)
    server.query(destination.relocated(database).rstrip().rstrip(";"))
    engine = server.query("SELECT engine FROM system.tables WHERE database = '%s' AND name = '%s'"
                          % (database, destination.table.replace("'", "\\'"))).strip()
    if engine != "MergeTree":
        raise Unsupported("the server made the destination a %s table, not a plain MergeTree"
                          % (engine or "missing"))
    return columns(server, database, destination.table)


def columns(server, database, table):
    out = []
    text = server.query("SELECT name, type FROM system.columns WHERE database = '%s' AND table = "
                        "'%s' ORDER BY position FORMAT JSONEachRow"
                        % (database, table.replace("'", "\\'")))
    for line in text.split("\n"):
        if line:
            d = json.loads(line)
            out.append((d["name"], d["type"]))
    if not out:
        raise ClickHouseError("the table %s.%s has no columns" % (database, table))
    return out


def drop(server, database):
    try:
        server.query("DROP DATABASE IF EXISTS `%s` SYNC" % database)
    except ClickHouseError:
        pass


# ---- exact cells -----------------------------------------------------------------------

def _inner(spelling):
    t, nullable = spelling.strip(), False
    for _ in range(3):
        m = re.fullmatch(r"(Nullable|LowCardinality)\((.*)\)", t)
        if not m:
            break
        nullable = nullable or m.group(1) == "Nullable"
        t = m.group(2).strip()
    return t, nullable


def _reader(name, spelling):
    """(SQL expression giving exact text, function from that text to a cell)."""
    t, nullable = _inner(spelling)
    c = "assumeNotNull(`%s`)" % name if nullable else "`%s`" % name
    if t in _INTS:
        expr, cell = "toString(%s)" % c, lambda s: "I%d" % int(s)
    elif t == "Float64":
        def cell(s):
            bits = int(s)
            nan = (bits >> 52) & 0x7FF == 0x7FF and bits & ((1 << 52) - 1)
            return "Fnan" if nan else "F%016x" % bits
        expr = "toString(reinterpretAsUInt64(%s))" % c
    elif t == "Float32":
        def cell(s):
            bits = int(s)
            nan = (bits >> 23) & 0xFF == 0xFF and bits & ((1 << 23) - 1)
            return "fnan" if nan else "f%08x" % bits
        expr = "toString(reinterpretAsUInt32(%s))" % c
    elif t == "Bool":
        expr, cell = "toString(toUInt8(%s))" % c, lambda s: "B%d" % int(s)
    elif t == "String":
        def cell(s):
            raw = bytes.fromhex(s)
            try:
                return "S" + raw.decode("utf-8")
            except UnicodeDecodeError:
                return "x" + s.lower()
        expr = "hex(%s)" % c
    elif t in ("Date", "Date32"):
        expr, cell = "toString(toInt32(%s))" % c, lambda s: "d%d" % int(s)
    elif t == "DateTime" or re.fullmatch(r"DateTime\('.*'\)", t):
        expr, cell = "toString(toUnixTimestamp(%s))" % c, lambda s: "T%d@0" % int(s)
    else:
        m = re.fullmatch(r"DateTime64\((\d+)(?:,\s*'.*')?\)", t)
        d = re.fullmatch(r"Decimal\((\d+),\s*(\d+)\)", t)
        d2 = re.fullmatch(r"Decimal(32|64|128|256)\((\d+)\)", t)
        if m:
            p = int(m.group(1))
            expr, cell = "toString(reinterpretAsInt64(%s))" % c, lambda s: "T%d@%d" % (int(s), p)
        elif d or d2:
            scale = int(d.group(2) if d else d2.group(2))

            def cell(s):
                scaled = decimal.Decimal(s).scaleb(scale)
                if scaled != scaled.to_integral_value():
                    raise ClickHouseError("the server gave %s for a column of scale %d" % (s, scale))
                return "D%d@%d" % (int(scaled), scale)
            expr = "toString(%s)" % c
        else:
            raise Unsupported("the destination column %s has the type %s, which the check does "
                              "not read exactly; it reads integers, Float32/64, Bool, String, "
                              "Decimal, Date, DateTime and DateTime64, and Nullable of them"
                              % (name, spelling))
    return expr, cell, nullable


def read_cells(server, database, table, cols):
    """Every row of the table as a tuple of canonical cells, duplicates kept."""
    n = int(server.query("SELECT count() FROM `%s`.`%s`" % (database, table)).strip())
    if n > MAX_ROWS:
        raise ClickHouseError("the destination holds %d rows, more than the %d a check reads"
                              % (n, MAX_ROWS))
    readers, exprs = [], []
    for name, spelling in cols:
        expr, cell, nullable = _reader(name, spelling)
        readers.append((cell, nullable))
        if nullable:
            exprs.append("toString(toUInt8(isNull(`%s`)))" % name)
        exprs.append(expr)
    text = server.query("SELECT %s FROM `%s`.`%s` FORMAT TabSeparatedRaw"
                        % (", ".join(exprs), database, table), timeout_s=300)
    rows = []
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()  # every row ends with a newline; an empty row is still a row
    with decimal.localcontext() as ctx:
        ctx.prec = 100
        for line in lines:
            f = line.split("\t")
            if len(f) != len(exprs):
                raise ClickHouseError("the server returned a row of %d fields for %d expressions"
                                      % (len(f), len(exprs)))
            row, i = [], 0
            for cell, nullable in readers:
                if nullable:
                    null = f[i] == "1"
                    i += 1
                    row.append("N" if null else cell(f[i]))
                else:
                    row.append(cell(f[i]))
                i += 1
            rows.append(tuple(row))
    if len(rows) != n:
        # Rows written between the two statements: the caller reads only once
        # the job is held or cancelled, so this is a finding, not a retry.
        raise ClickHouseError("the destination held %d rows when counted and %d when read"
                              % (n, len(rows)))
    return rows
