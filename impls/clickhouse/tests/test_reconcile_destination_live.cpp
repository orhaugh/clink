// The incident-reconcile reader (clink/clickhouse/reconcile_destination.hpp)
// against a real server: what it reads for each supported type is the
// canonical cell the expected side makes of the same value, its identity and
// mutation reads, its bounds, and the server's refusal of a write under the
// readonly setting every statement carries. Skips unless
// CLINK_CLICKHOUSE_TEST_HOST names a server; scripts/clickhouse-live.sh runs
// it on each line.
//
// ClickHouseReconcileLiveTls.* is the same reader on a connection with
// `secure` set, against a server whose native port speaks TLS (the script's
// 26.8 TLS profile): what it trusts, what it refuses, and that a refusal reads
// nothing. It needs, beside the host and the plain port (for setup),
// CLINK_CLICKHOUSE_TEST_TLS_PORT, CLINK_CLICKHOUSE_TEST_TLS_CA (the CA that
// signed the server's certificate) and CLINK_CLICKHOUSE_TEST_TLS_WRONG_CA (one
// that did not). The script's certificate names localhost and no address, so
// the same server reached as 127.0.0.1 presents a certificate for another
// host.

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <utility>
#include <vector>

#include <clickhouse/client.h>
#include <gtest/gtest.h>

#include "clink/clickhouse/reconcile_destination.hpp"
#include "clink/config/decimal.hpp"
#include "clink/config/json.hpp"
#include "clink/incident/reconcile.hpp"

namespace rc = clink::incident::reconcile;
using clink::config::JsonValue;

namespace {

bool reconcile_server_configured() {
    const char* host = std::getenv("CLINK_CLICKHOUSE_TEST_HOST");
    return host != nullptr && *host != '\0';
}

#define REQUIRE_RECONCILE_SERVER()                                                              \
    do {                                                                                        \
        if (!reconcile_server_configured()) {                                                   \
            GTEST_SKIP() << "set CLINK_CLICKHOUSE_TEST_HOST (scripts/clickhouse-live.sh does)"; \
        }                                                                                       \
    } while (0)

std::uint16_t reconcile_port() {
    const char* p = std::getenv("CLINK_CLICKHOUSE_TEST_PORT");
    return p != nullptr && *p != '\0' ? static_cast<std::uint16_t>(std::stoi(p))
                                      : std::uint16_t{9000};
}

clickhouse::Client reconcile_admin() {
    clickhouse::ClientOptions o;
    o.SetHost(std::getenv("CLINK_CLICKHOUSE_TEST_HOST"));
    o.SetPort(reconcile_port());
    if (const char* user = std::getenv("CLINK_CLICKHOUSE_TEST_USER"); user != nullptr) {
        o.SetUser(user);
    }
    if (const char* pw = std::getenv("CLINK_CLICKHOUSE_TEST_PASSWORD"); pw != nullptr) {
        o.SetPassword(pw);
    }
    return clickhouse::Client(o);
}

clink::clickhouse::ReconcileConnection reconcile_connection(const std::string& table) {
    clink::clickhouse::ReconcileConnection c;
    c.host = std::getenv("CLINK_CLICKHOUSE_TEST_HOST");
    c.port = reconcile_port();
    if (const char* user = std::getenv("CLINK_CLICKHOUSE_TEST_USER"); user != nullptr) {
        c.user = user;
    }
    if (const char* pw = std::getenv("CLINK_CLICKHOUSE_TEST_PASSWORD"); pw != nullptr) {
        c.password = pw;
    }
    c.database = "default";
    c.table = table;
    return c;
}

std::string reconcile_table() {
    static int n = 0;
    return "clink_reconcile_" + std::to_string(static_cast<long>(::getpid())) + "_" +
           std::to_string(++n);
}

const std::vector<std::pair<std::string, std::string>>& every_type() {
    static const std::vector<std::pair<std::string, std::string>> cols = {
        {"id", "Int64"},
        {"u", "UInt32"},
        {"f", "Float64"},
        {"f32", "Float32"},
        {"d", "Decimal(18, 2)"},
        {"t", "DateTime64(3)"},
        {"t6", "DateTime64(6, 'UTC')"},
        {"t0", "DateTime"},
        {"day", "Date"},
        {"day32", "Date32"},
        {"b", "Bool"},
        {"s", "String"},
        {"ls", "LowCardinality(String)"},
        {"n", "Nullable(Int64)"},
        {"nd", "Nullable(Decimal(18, 2))"},
    };
    return cols;
}

std::vector<rc::Column> columns_of(const std::vector<std::pair<std::string, std::string>>& cols) {
    std::vector<rc::Column> out;
    for (const auto& [name, type] : cols) {
        out.push_back(rc::Column{name, rc::parse_column_type(type)});
    }
    return out;
}

// The server whose native port speaks TLS, when the environment names one.
struct ReconcileTlsServer {
    std::uint16_t port{0};
    std::string ca;
    std::string wrong_ca;
};

std::optional<ReconcileTlsServer> reconcile_tls_server() {
    const auto env = [](const char* name) {
        const char* v = std::getenv(name);
        return std::string{v != nullptr ? v : ""};
    };
    const std::string port = env("CLINK_CLICKHOUSE_TEST_TLS_PORT");
    ReconcileTlsServer s;
    s.ca = env("CLINK_CLICKHOUSE_TEST_TLS_CA");
    s.wrong_ca = env("CLINK_CLICKHOUSE_TEST_TLS_WRONG_CA");
    if (!reconcile_server_configured() || port.empty() || s.ca.empty() || s.wrong_ca.empty()) {
        return std::nullopt;
    }
    s.port = static_cast<std::uint16_t>(std::stoi(port));
    return s;
}

#define REQUIRE_RECONCILE_TLS_SERVER(server)                                             \
    const auto server = reconcile_tls_server();                                          \
    do {                                                                                 \
        if (!server) {                                                                   \
            GTEST_SKIP() << "set CLINK_CLICKHOUSE_TEST_TLS_PORT, CLINK_CLICKHOUSE_TEST_" \
                            "TLS_CA and CLINK_CLICKHOUSE_TEST_TLS_WRONG_CA beside the "  \
                            "host and plain port (scripts/clickhouse-live.sh does)";     \
        }                                                                                \
    } while (0)

// The table over TLS, trusting `ca` alone, or OpenSSL's own locations when it
// is empty.
clink::clickhouse::ReconcileConnection reconcile_tls_connection(const std::string& table,
                                                                const ReconcileTlsServer& server,
                                                                const std::string& ca) {
    auto c = reconcile_connection(table);
    c.port = server.port;
    c.secure = true;
    c.tls_ca_file = ca;
    c.connect_timeout = std::chrono::seconds{5};
    return c;
}

// Bounds under which a server that stops answering is given up on in about
// twelve seconds, not forty.
rc::ReadBounds reconcile_brisk_bounds() {
    rc::ReadBounds b;
    b.query_timeout = std::chrono::seconds{2};
    return b;
}

// What the destination said when it could not be described, or nothing when
// it was.
std::optional<std::string> reconcile_refusal(rc::Destination& destination) {
    try {
        (void)destination.describe();
    } catch (const rc::DestinationUnavailable& e) {
        return std::string{e.what()};
    }
    return std::nullopt;
}

bool reconcile_mentions(const std::string& text, std::string_view word) {
    const auto lower = [](std::string s) {
        std::transform(s.begin(), s.end(), s.begin(), [](unsigned char ch) {
            return static_cast<char>(std::tolower(ch));
        });
        return s;
    };
    return lower(text).find(lower(std::string{word})) != std::string::npos;
}

// An environment variable set, or unset when `value` is null, for a scope.
// OpenSSL reads SSL_CERT_FILE and SSL_CERT_DIR each time a context takes its
// default locations, so a case can say what those are without touching the
// machine's store.
class ReconcileScopedEnv {
public:
    ReconcileScopedEnv(std::string name, const char* value) : name_(std::move(name)) {
        if (const char* old = std::getenv(name_.c_str()); old != nullptr) {
            old_ = old;
        }
        if (value != nullptr) {
            ::setenv(name_.c_str(), value, 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }
    ~ReconcileScopedEnv() {
        if (old_) {
            ::setenv(name_.c_str(), old_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }
    ReconcileScopedEnv(const ReconcileScopedEnv&) = delete;
    ReconcileScopedEnv& operator=(const ReconcileScopedEnv&) = delete;

private:
    std::string name_;
    std::optional<std::string> old_;
};

// A two-row table for the TLS cases, and the rows a reader must find in it.
std::string reconcile_tls_table(clickhouse::Client& admin) {
    const auto t = reconcile_table();
    admin.Execute("CREATE TABLE default." + t +
                  " (id Int64, s Nullable(String)) ENGINE = MergeTree ORDER BY id "
                  "SETTINGS async_insert = 0");
    admin.Execute("INSERT INTO default." + t + " VALUES (1, 'a'), (2, NULL)");
    return t;
}

const std::vector<std::pair<std::string, std::string>>& reconcile_tls_columns() {
    static const std::vector<std::pair<std::string, std::string>> cols = {
        {"id", "Int64"}, {"s", "Nullable(String)"}};
    return cols;
}

const std::vector<rc::Row>& reconcile_tls_rows() {
    static const std::vector<rc::Row> rows = {{"I1", "Sa"}, {"I2", "N"}};
    return rows;
}

std::vector<rc::Row> reconcile_sorted(std::vector<rc::Row> rows) {
    std::sort(rows.begin(), rows.end());
    return rows;
}

}  // namespace

TEST(ClickHouseReconcileLive, WhatItReadsIsTheCellTheExpectationMakesOfTheSameValue) {
    REQUIRE_RECONCILE_SERVER();
    auto admin = reconcile_admin();
    const auto t = reconcile_table();
    std::string ddl = "CREATE TABLE default." + t + " (";
    for (std::size_t i = 0; i < every_type().size(); ++i) {
        ddl += (i == 0 ? "" : ", ") + every_type()[i].first + " " + every_type()[i].second;
    }
    admin.Execute(ddl + ") ENGINE = MergeTree ORDER BY id SETTINGS async_insert = 0");
    // The same two rows, as a Row channel record would carry them and as SQL
    // literals the server parses itself.
    admin.Execute(
        "INSERT INTO default." + t +
        " VALUES (1, 4000000000, 0.1, 0.1, 12.30, '2026-01-02 03:04:05.678', "
        "'2026-01-02 03:04:05.678912', '2026-01-02 03:04:05', '2026-01-02', '1950-06-07', true, "
        "'a''b\\\\c\\0d', 'x', NULL, NULL), (2, 0, -0.0, nan, -0.05, '1969-12-31 23:59:59.999', "
        "'1970-01-01 00:00:00.000001', '1970-01-01 00:00:00', '1970-01-01', '1900-01-01', false, "
        "'', '', -7, 1.5)");
    const auto cols = columns_of(every_type());
    auto dest =
        clink::clickhouse::make_reconcile_destination(reconcile_connection(t), rc::ReadBounds{});
    const auto rows = dest->read(cols, {0}, {{"I1"}, {"I2"}});
    ASSERT_EQ(rows.size(), 2U);
    const std::string dec = std::string{clink::config::kDecimalSentinel};
    const std::vector<std::vector<JsonValue>> expected = {
        {JsonValue{std::int64_t{1}},
         JsonValue{std::int64_t{4000000000}},
         JsonValue{0.1},
         JsonValue{0.1},
         JsonValue{dec + "12.30"},
         JsonValue{std::int64_t{1767323045678}},
         JsonValue{std::int64_t{1767323045678}},
         JsonValue{std::int64_t{1767323045000}},
         JsonValue{std::string{"2026-01-02"}},
         JsonValue{std::string{"1950-06-07"}},
         JsonValue{true},
         JsonValue{std::string{"a'b\\c"} + std::string(1, '\0') + "d"},
         JsonValue{std::string{"x"}},
         JsonValue{},
         JsonValue{}},
        {JsonValue{std::int64_t{2}},
         JsonValue{std::int64_t{0}},
         JsonValue{-0.0},
         JsonValue{std::nan("")},
         JsonValue{dec + "-0.05"},
         JsonValue{std::int64_t{-1}},
         JsonValue{std::int64_t{0}},
         JsonValue{std::int64_t{0}},
         JsonValue{std::int64_t{0}},
         JsonValue{std::string{"1900-01-01"}},
         JsonValue{false},
         JsonValue{std::string{}},
         JsonValue{std::string{}},
         JsonValue{std::int64_t{-7}},
         JsonValue{dec + "1.50"}},
    };
    for (const auto& row : rows) {
        const std::size_t which = row.at(0) == "I1" ? 0 : 1;
        for (std::size_t i = 0; i < cols.size(); ++i) {
            // t6 holds microseconds the millisecond expectation cannot carry:
            // only its row 1 value, 678912 us, differs from 678 ms, as it must.
            if (cols[i].name == "t6") {
                EXPECT_EQ(row[i], which == 0 ? "T1767323045678912@6" : "T1@6");
                continue;
            }
            EXPECT_EQ(row[i], rc::canon_expected(expected[which][i], cols[i].type))
                << "column " << cols[i].name << " of row " << which + 1;
        }
    }
    admin.Execute("DROP TABLE default." + t);
}

TEST(ClickHouseReconcileLive, ItSaysWhoTheServerAndTableAreAndListsMutations) {
    REQUIRE_RECONCILE_SERVER();
    auto admin = reconcile_admin();
    const auto t = reconcile_table();
    admin.Execute("CREATE TABLE default." + t +
                  " (id Int64, v String) ENGINE = MergeTree ORDER BY id SETTINGS async_insert = 0");
    admin.Execute("INSERT INTO default." + t + " VALUES (1, 'a'), (2, 'b')");
    auto dest =
        clink::clickhouse::make_reconcile_destination(reconcile_connection(t), rc::ReadBounds{});
    const auto d = dest->describe();
    EXPECT_EQ(d.engine, "MergeTree");
    EXPECT_EQ(d.columns.size(), 2U);
    EXPECT_FALSE(d.server_uuid.empty());
    std::string uuid;
    admin.Select(
        "SELECT toString(uuid) FROM system.tables WHERE database = 'default' AND name = '" + t +
            "'",
        [&](const clickhouse::Block& b) {
            if (b.GetRowCount() > 0) {
                uuid = std::string{b[0]->As<clickhouse::ColumnString>()->At(0)};
            }
        });
    EXPECT_EQ(d.table_uuid, uuid);
    EXPECT_TRUE(dest->mutations().empty());
    admin.Execute("ALTER TABLE default." + t +
                  " UPDATE v = 'z' WHERE id = 2 SETTINGS mutations_sync = 2");
    const auto m = dest->mutations();
    ASSERT_EQ(m.size(), 1U);
    EXPECT_TRUE(m.front().done);
    EXPECT_NE(m.front().command.find("UPDATE"), std::string::npos);
    // A table that is not there describes with no identity, which the
    // reconciliation refuses as another destination.
    auto gone = clink::clickhouse::make_reconcile_destination(reconcile_connection(t + "_gone"),
                                                              rc::ReadBounds{});
    EXPECT_TRUE(gone->describe().table_uuid.empty());
    admin.Execute("DROP TABLE default." + t);
}

TEST(ClickHouseReconcileLive, AReadPastItsBoundFailsWholeRatherThanReturningPart) {
    REQUIRE_RECONCILE_SERVER();
    auto admin = reconcile_admin();
    const auto t = reconcile_table();
    admin.Execute("CREATE TABLE default." + t +
                  " (id Int64, k Int64) ENGINE = MergeTree ORDER BY id SETTINGS async_insert = 0");
    admin.Execute("INSERT INTO default." + t + " SELECT number, number % 7 FROM numbers(3000000)");
    const auto cols = columns_of({{"id", "Int64"}, {"k", "Int64"}});
    rc::ReadBounds rows_bound;
    rows_bound.max_rows_per_query = 1;
    auto few = clink::clickhouse::make_reconcile_destination(reconcile_connection(t), rows_bound);
    EXPECT_THROW((void)few->read(cols, {0}, {{"I1"}, {"I2"}}), rc::DestinationUnavailable);
    // The key here is not the sorting key, so the read scans every row, and
    // one millisecond is not enough.
    rc::ReadBounds time_bound;
    time_bound.query_timeout = std::chrono::milliseconds{1};
    auto slow = clink::clickhouse::make_reconcile_destination(reconcile_connection(t), time_bound);
    try {
        (void)slow->read(cols, {1}, {{"I3"}});
        ADD_FAILURE() << "a read past its time bound returned";
    } catch (const rc::DestinationUnavailable& e) {
        EXPECT_NE(std::string{e.what()}.find("imeout"), std::string::npos) << e.what();
    }
    // Within its bounds the same reader answers whole.
    auto ok =
        clink::clickhouse::make_reconcile_destination(reconcile_connection(t), rc::ReadBounds{});
    EXPECT_EQ(ok->read(cols, {0}, {{"I1"}, {"I2"}}).size(), 2U);
    admin.Execute("DROP TABLE default." + t);
}

// The whole-table read a complete-table audit makes: every row, or nothing
// past its bound, and a parts marker that changes when an INSERT or a merge
// does and not otherwise.
TEST(ClickHouseReconcileLive, AWholeReadIsBoundedAndItsPartsMarkerSeesEveryChange) {
    REQUIRE_RECONCILE_SERVER();
    auto admin = reconcile_admin();
    const auto t = reconcile_table();
    admin.Execute("CREATE TABLE default." + t +
                  " (id Int64, s Nullable(String)) ENGINE = MergeTree ORDER BY id "
                  "SETTINGS async_insert = 0");
    admin.Execute("INSERT INTO default." + t + " VALUES (1, 'a'), (2, NULL)");
    const auto cols = columns_of({{"id", "Int64"}, {"s", "Nullable(String)"}});
    auto d =
        clink::clickhouse::make_reconcile_destination(reconcile_connection(t), rc::ReadBounds{});
    auto all = d->read_all(cols, 10);
    std::sort(all.begin(), all.end());
    EXPECT_EQ(all, (std::vector<rc::Row>{{"I1", "Sa"}, {"I2", "N"}}));
    EXPECT_THROW((void)d->read_all(cols, 1), rc::DestinationUnavailable);
    const std::string still = d->parts_marker();
    EXPECT_FALSE(still.empty());
    EXPECT_EQ(d->parts_marker(), still) << "nothing changed";
    admin.Execute("INSERT INTO default." + t + " VALUES (3, 'c')");
    const std::string inserted = d->parts_marker();
    EXPECT_NE(inserted, still) << "an INSERT adds a part";
    admin.Execute("OPTIMIZE TABLE default." + t + " FINAL");
    EXPECT_NE(d->parts_marker(), inserted) << "a merge replaces parts";
    EXPECT_EQ(d->read_all(cols, 10).size(), 3U);
    admin.Execute("DROP TABLE default." + t);
}

TEST(ClickHouseReconcileLive, TheServerRefusesAWriteUnderTheSettingsEveryReadCarries) {
    REQUIRE_RECONCILE_SERVER();
    auto admin = reconcile_admin();
    const auto t = reconcile_table();
    admin.Execute("CREATE TABLE default." + t + " (id Int64) ENGINE = MergeTree ORDER BY id");
    const std::string settings = clink::clickhouse::reconcile_settings(rc::ReadBounds{});
    EXPECT_NE(settings.find("readonly = 2"), std::string::npos);
    try {
        admin.Execute("INSERT INTO default." + t + " " + settings + " VALUES (1)");
        ADD_FAILURE() << "the server took a write under " << settings;
    } catch (const clickhouse::ServerException& e) {
        EXPECT_EQ(e.GetCode(), 164) << e.what();  // READONLY
    }
    std::uint64_t n = 99;
    admin.Select("SELECT count() FROM default." + t, [&](const clickhouse::Block& b) {
        if (b.GetRowCount() > 0) {
            n = b[0]->As<clickhouse::ColumnUInt64>()->At(0);
        }
    });
    EXPECT_EQ(n, 0U);
    admin.Execute("DROP TABLE default." + t);
}

// ---- over TLS ---------------------------------------------------------------

TEST(ClickHouseReconcileLiveTls, WhatItReadsOverTlsIsWhatItReadsInThePlain) {
    REQUIRE_RECONCILE_TLS_SERVER(tls);
    auto admin = reconcile_admin();
    const auto t = reconcile_tls_table(admin);
    const auto cols = columns_of(reconcile_tls_columns());
    auto plain =
        clink::clickhouse::make_reconcile_destination(reconcile_connection(t), rc::ReadBounds{});
    auto secure = clink::clickhouse::make_reconcile_destination(
        reconcile_tls_connection(t, *tls, tls->ca), rc::ReadBounds{});
    const auto p = plain->describe();
    const auto s = secure->describe();
    EXPECT_FALSE(s.server_uuid.empty());
    EXPECT_EQ(s.server_uuid, p.server_uuid);
    EXPECT_FALSE(s.table_uuid.empty());
    EXPECT_EQ(s.table_uuid, p.table_uuid);
    EXPECT_EQ(s.engine, "MergeTree");
    EXPECT_EQ(s.columns, p.columns);
    EXPECT_EQ(reconcile_sorted(secure->read(cols, {0}, {{"I1"}, {"I2"}})), reconcile_tls_rows());
    EXPECT_EQ(reconcile_sorted(secure->read_all(cols, 10)), reconcile_tls_rows());
    EXPECT_FALSE(secure->parts_marker().empty());
    EXPECT_EQ(secure->parts_marker(), plain->parts_marker());
    EXPECT_TRUE(secure->mutations().empty());

    // A result of many blocks, which crosses many TLS records, is the same
    // rows.
    const auto big = reconcile_table();
    admin.Execute("CREATE TABLE default." + big +
                  " (id Int64, s Nullable(String)) ENGINE = MergeTree ORDER BY id "
                  "SETTINGS async_insert = 0");
    admin.Execute("INSERT INTO default." + big +
                  " SELECT number, if(number % 11 = 0, NULL, concat('row-', "
                  "toString(cityHash64(number)), '-', repeat('x', number % 97))) "
                  "FROM numbers(20000)");
    auto big_plain =
        clink::clickhouse::make_reconcile_destination(reconcile_connection(big), rc::ReadBounds{});
    auto big_secure = clink::clickhouse::make_reconcile_destination(
        reconcile_tls_connection(big, *tls, tls->ca), rc::ReadBounds{});
    const auto over_tls = reconcile_sorted(big_secure->read_all(cols, 20000));
    EXPECT_EQ(over_tls.size(), 20000U);
    EXPECT_TRUE(over_tls == reconcile_sorted(big_plain->read_all(cols, 20000)))
        << "the rows read over TLS are not the rows read in the plain";

    // A read past its bound fails whole over TLS too, and the read after it
    // is made on a connection of its own, which handshakes again.
    rc::ReadBounds one_row;
    one_row.max_rows_per_query = 1;
    auto bounded = clink::clickhouse::make_reconcile_destination(
        reconcile_tls_connection(t, *tls, tls->ca), one_row);
    EXPECT_THROW((void)bounded->read(cols, {0}, {{"I1"}, {"I2"}}), rc::DestinationUnavailable);
    EXPECT_EQ(bounded->read(cols, {0}, {{"I1"}}), (std::vector<rc::Row>{{"I1", "Sa"}}));

    // The secure port speaks nothing but TLS, so what was read there was read
    // over it; and a connection of the wrong kind for its port fails, rather
    // than waiting on a peer that will never make sense of it.
    auto plain_to_secure_port = reconcile_connection(t);
    plain_to_secure_port.port = tls->port;
    auto secure_to_plain_port = reconcile_tls_connection(t, *tls, tls->ca);
    secure_to_plain_port.port = reconcile_port();
    for (const auto& wrong : {plain_to_secure_port, secure_to_plain_port}) {
        const auto t0 = std::chrono::steady_clock::now();
        auto dest = clink::clickhouse::make_reconcile_destination(wrong, reconcile_brisk_bounds());
        const auto refusal = reconcile_refusal(*dest);
        EXPECT_TRUE(refusal) << (wrong.secure ? "TLS to the plain port" : "plain to the TLS port")
                             << " was read";
        EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds{20})
            << (refusal ? *refusal : std::string{});
    }
    admin.Execute("DROP TABLE default." + big);
    admin.Execute("DROP TABLE default." + t);
}

TEST(ClickHouseReconcileLiveTls, AServerTheNamedCaDidNotSignIsNotRead) {
    REQUIRE_RECONCILE_TLS_SERVER(tls);
    auto admin = reconcile_admin();
    const auto t = reconcile_tls_table(admin);
    const auto cols = columns_of(reconcile_tls_columns());
    auto dest = clink::clickhouse::make_reconcile_destination(
        reconcile_tls_connection(t, *tls, tls->wrong_ca), reconcile_brisk_bounds());
    const auto t0 = std::chrono::steady_clock::now();
    const auto refusal = reconcile_refusal(*dest);
    ASSERT_TRUE(refusal) << "a server the named CA did not sign was described";
    EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds{10})
        << "a verify failure was retried";
    // The reason says what was presented and what it was checked against, in
    // one line: the CA that did sign it, and the file that does not hold it.
    EXPECT_TRUE(reconcile_mentions(*refusal, "certificate was not accepted")) << *refusal;
    EXPECT_TRUE(reconcile_mentions(*refusal, "issued by CN=clink live test CA")) << *refusal;
    EXPECT_NE(refusal->find("the CA file '" + tls->wrong_ca + "' alone"), std::string::npos)
        << *refusal;
    EXPECT_EQ(refusal->find('\n'), std::string::npos) << *refusal;
    // Every read makes its own connection attempt, and each is refused whole.
    EXPECT_THROW((void)dest->read(cols, {0}, {{"I1"}}), rc::DestinationUnavailable);
    EXPECT_THROW((void)dest->read_all(cols, 10), rc::DestinationUnavailable);
    EXPECT_THROW((void)dest->parts_marker(), rc::DestinationUnavailable);
    EXPECT_THROW((void)dest->mutations(), rc::DestinationUnavailable);
    admin.Execute("DROP TABLE default." + t);
}

// With no CA named, OpenSSL's own locations decide, and the test CA is in no
// store of the machine's. SSL_CERT_FILE is one of those locations, so it can
// vouch for the server; a named CA is trusted alone, so it cannot widen one.
TEST(ClickHouseReconcileLiveTls, WithNoCaNamedOpenSslsOwnLocationsDecide) {
    REQUIRE_RECONCILE_TLS_SERVER(tls);
    auto admin = reconcile_admin();
    const auto t = reconcile_tls_table(admin);
    const auto cols = columns_of(reconcile_tls_columns());
    {
        const ReconcileScopedEnv no_file("SSL_CERT_FILE", nullptr);
        const ReconcileScopedEnv no_dir("SSL_CERT_DIR", nullptr);
        auto dest = clink::clickhouse::make_reconcile_destination(
            reconcile_tls_connection(t, *tls, ""), reconcile_brisk_bounds());
        const auto refusal = reconcile_refusal(*dest);
        ASSERT_TRUE(refusal) << "a CA in no store of this machine's was trusted";
        EXPECT_TRUE(reconcile_mentions(*refusal, "certificate was not accepted")) << *refusal;
        EXPECT_TRUE(reconcile_mentions(*refusal, "OpenSSL's default CA locations")) << *refusal;
    }
    {
        const ReconcileScopedEnv file("SSL_CERT_FILE", tls->ca.c_str());
        const ReconcileScopedEnv no_dir("SSL_CERT_DIR", nullptr);
        auto trusted = clink::clickhouse::make_reconcile_destination(
            reconcile_tls_connection(t, *tls, ""), reconcile_brisk_bounds());
        EXPECT_EQ(reconcile_sorted(trusted->read(cols, {0}, {{"I1"}, {"I2"}})),
                  reconcile_tls_rows());
        auto narrowed = clink::clickhouse::make_reconcile_destination(
            reconcile_tls_connection(t, *tls, tls->wrong_ca), reconcile_brisk_bounds());
        EXPECT_TRUE(reconcile_refusal(*narrowed))
            << "the default locations were trusted beside the CA named";
    }
    admin.Execute("DROP TABLE default." + t);
}

// tls_verify off checks neither the chain nor the name: it reads a server
// that nothing vouches for, by a name its certificate does not carry.
TEST(ClickHouseReconcileLiveTls, VerificationOffReadsAServerNothingVouchesFor) {
    REQUIRE_RECONCILE_TLS_SERVER(tls);
    auto admin = reconcile_admin();
    const auto t = reconcile_tls_table(admin);
    const auto cols = columns_of(reconcile_tls_columns());
    const ReconcileScopedEnv no_file("SSL_CERT_FILE", nullptr);
    const ReconcileScopedEnv no_dir("SSL_CERT_DIR", nullptr);
    auto c = reconcile_tls_connection(t, *tls, "");
    c.tls_verify = false;
    auto unverified = clink::clickhouse::make_reconcile_destination(c, reconcile_brisk_bounds());
    EXPECT_EQ(reconcile_sorted(unverified->read(cols, {0}, {{"I1"}, {"I2"}})),
              reconcile_tls_rows());
    // Nor does a CA that did not sign it matter then.
    c.tls_ca_file = tls->wrong_ca;
    auto beside_wrong_ca =
        clink::clickhouse::make_reconcile_destination(c, reconcile_brisk_bounds());
    EXPECT_EQ(reconcile_sorted(beside_wrong_ca->read(cols, {0}, {{"I1"}, {"I2"}})),
              reconcile_tls_rows());
    if (c.host == "localhost") {
        c.host = "127.0.0.1";
        auto by_address =
            clink::clickhouse::make_reconcile_destination(c, reconcile_brisk_bounds());
        EXPECT_EQ(reconcile_sorted(by_address->read(cols, {0}, {{"I1"}, {"I2"}})),
                  reconcile_tls_rows());
    }
    admin.Execute("DROP TABLE default." + t);
}

// The CA is the right one and the certificate is good, for localhost. Reached
// by an address it does not name, only the check of the name stands between
// the reader and the server.
TEST(ClickHouseReconcileLiveTls, ACertificateForAnotherHostIsNotRead) {
    REQUIRE_RECONCILE_TLS_SERVER(tls);
    auto admin = reconcile_admin();
    const auto t = reconcile_tls_table(admin);
    const auto cols = columns_of(reconcile_tls_columns());
    auto c = reconcile_tls_connection(t, *tls, tls->ca);
    if (c.host != "localhost") {
        admin.Execute("DROP TABLE default." + t);
        GTEST_SKIP() << "needs the script's server, whose certificate names localhost alone";
    }
    auto named = clink::clickhouse::make_reconcile_destination(c, reconcile_brisk_bounds());
    EXPECT_EQ(reconcile_sorted(named->read(cols, {0}, {{"I1"}, {"I2"}})), reconcile_tls_rows());
    c.host = "127.0.0.1";
    auto other = clink::clickhouse::make_reconcile_destination(c, reconcile_brisk_bounds());
    const auto refusal = reconcile_refusal(*other);
    ASSERT_TRUE(refusal) << "a certificate for localhost was accepted from 127.0.0.1";
    // What OpenSSL calls it, the names the certificate does carry, and the
    // host it was checked for.
    EXPECT_TRUE(reconcile_mentions(*refusal, "mismatch")) << *refusal;
    EXPECT_TRUE(reconcile_mentions(*refusal, "(DNS:localhost)")) << *refusal;
    EXPECT_TRUE(reconcile_mentions(*refusal, "for the host '127.0.0.1'")) << *refusal;
    EXPECT_EQ(refusal->find('\n'), std::string::npos) << *refusal;
    EXPECT_THROW((void)other->read(cols, {0}, {{"I1"}}), rc::DestinationUnavailable);
    admin.Execute("DROP TABLE default." + t);
}

// The CA file is read when the destination is opened and not again: every
// connection made afterwards trusts what the file held then. A CA given by a
// path that can be read once, as a shell's process substitution gives, serves
// the whole reconciliation.
TEST(ClickHouseReconcileLiveTls, TheCaFileIsReadOnceWhenTheDestinationIsOpened) {
    REQUIRE_RECONCILE_TLS_SERVER(tls);
    auto admin = reconcile_admin();
    const auto t = reconcile_tls_table(admin);
    const auto cols = columns_of(reconcile_tls_columns());
    const auto dir = std::filesystem::temp_directory_path() /
                     ("clink-reconcile-ca-once-" + std::to_string(static_cast<long>(::getpid())));
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);
    const std::string copy = (dir / "ca.pem").string();
    std::filesystem::copy_file(tls->ca, copy);
    rc::ReadBounds one_row = reconcile_brisk_bounds();
    one_row.max_rows_per_query = 1;
    auto dest = clink::clickhouse::make_reconcile_destination(
        reconcile_tls_connection(t, *tls, copy), one_row);
    // Gone before anything has connected.
    std::filesystem::remove_all(dir);
    EXPECT_EQ(dest->read(cols, {0}, {{"I1"}}), (std::vector<rc::Row>{{"I1", "Sa"}}));
    // A read past its bound ends its connection, and the connection made after
    // it verifies the server against the same CA.
    EXPECT_THROW((void)dest->read(cols, {0}, {{"I1"}, {"I2"}}), rc::DestinationUnavailable);
    EXPECT_EQ(dest->read(cols, {0}, {{"I2"}}), (std::vector<rc::Row>{{"I2", "N"}}));
    admin.Execute("DROP TABLE default." + t);
}

// ---- without a server -------------------------------------------------------

// A CA file is checked when the destination is opened, so one that cannot
// serve is refused by name before anything connects, whether or not the
// certificate would have been verified.
TEST(ClickHouseReconcileConnection, ACaFileThatCannotServeIsRefusedWhenOpened) {
    clink::clickhouse::ReconcileConnection c;
    c.database = "default";
    c.table = "t";
    c.secure = true;
    const auto refusal_of = [&](const std::string& path) {
        c.tls_ca_file = path;
        try {
            (void)clink::clickhouse::make_reconcile_destination(c, rc::ReadBounds{});
        } catch (const std::runtime_error& e) {
            return std::string{e.what()};
        }
        return std::string{};
    };
    if (!clink::clickhouse::reconcile_destination_tls_available()) {
        EXPECT_TRUE(reconcile_mentions(refusal_of(""), "no TLS"));
        return;
    }
    const auto dir = std::filesystem::temp_directory_path() /
                     ("clink-reconcile-ca-" + std::to_string(static_cast<long>(::getpid())));
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);
    const auto write = [&](const char* name, std::string_view text) {
        const std::string path = (dir / name).string();
        std::ofstream(path) << text;
        return path;
    };
    const auto expect_refused = [&](const std::string& path, std::string_view why) {
        const std::string refusal = refusal_of(path);
        EXPECT_TRUE(reconcile_mentions(refusal, why)) << path << ": " << refusal;
        EXPECT_NE(refusal.find("the CA file '" + path + "'"), std::string::npos)
            << path << ": " << refusal;
    };
    const std::string missing = (dir / "absent.pem").string();
    const std::string garbled =
        write("garbled.pem",
              "-----BEGIN CERTIFICATE-----\nnot a certificate\n-----END CERTIFICATE-----\n");
    const std::string empty = write("empty.pem", "");
    const std::string prose = write("prose.pem", "this file holds no certificate\n");
    for (const bool verify : {true, false}) {
        c.tls_verify = verify;
        expect_refused(missing, "does not exist");
        expect_refused((dir / "absent" / "ca.pem").string(), "does not exist");
        expect_refused(dir.string(), "is a directory");
        expect_refused(garbled, "could not be loaded by OpenSSL");
        expect_refused(empty, "could not be loaded by OpenSSL");
        expect_refused(prose, "could not be loaded by OpenSSL");
    }
    c.tls_verify = true;
    // What OpenSSL made of a file is that file's own reason, whatever was
    // refused before it: asked again in another order, each says the same.
    const std::string garbled_why = refusal_of(garbled);
    const std::string empty_why = refusal_of(empty);
    EXPECT_TRUE(reconcile_mentions(empty_why, "no certificate")) << empty_why;
    EXPECT_TRUE(reconcile_mentions(refusal_of(prose), "no certificate")) << refusal_of(prose);
    EXPECT_EQ(refusal_of(empty), empty_why);
    EXPECT_EQ(refusal_of(garbled), garbled_why);
    EXPECT_EQ(refusal_of(garbled), garbled_why);
    EXPECT_NE(garbled_why, empty_why);
    if (::geteuid() != 0) {
        // Root reads a file whatever its mode.
        const std::string locked = write("locked.pem", "unread");
        std::filesystem::permissions(locked, std::filesystem::perms::none);
        expect_refused(locked, "cannot be read");
    }
    // No CA named is no file to check: OpenSSL's own locations will decide.
    EXPECT_EQ(refusal_of(""), "");
    std::filesystem::remove_all(dir);
}

// What the client says of a TLS failure ends with the server's certificate
// printed whole. The reason a report carries is one line: what was wrong, who
// the certificate is for, and what it was checked against.
TEST(ClickHouseReconcileConnection, TheReasonForATlsFailureIsOneLineThatSaysWhatWasChecked) {
    const std::string printed =
        "Certificate:\n"
        "    Data:\n"
        "        Version: 3 (0x2)\n"
        "        Serial Number:\n"
        "            1e:59:25:a0:19:9c:fc:dd\n"
        "        Signature Algorithm: sha256WithRSAEncryption\n"
        "        Issuer: CN=example CA\n"
        "        Validity\n"
        "            Not Before: Dec  5 09:02:02 2026 GMT\n"
        "            Not After : Dec  7 09:02:02 2026 GMT\n"
        "        Subject: CN=db.example\n"
        "        Subject Public Key Info:\n"
        "            Public Key Algorithm: rsaEncryption\n"
        "                Public-Key: (2048 bit)\n"
        "        X509v3 extensions:\n"
        "            X509v3 Subject Key Identifier: \n"
        "                5C:D9:CD:B0\n"
        "            X509v3 Subject Alternative Name: \n"
        "                DNS:db.example, IP Address:10.0.0.7\n"
        "    Signature Algorithm: sha256WithRSAEncryption\n"
        "    Signature Value:\n"
        "        d6:36:4e:6f\n";
    clink::clickhouse::ReconcileConnection c;
    c.host = "db.internal";
    c.secure = true;
    c.tls_ca_file = "/etc/clink/ca.pem";
    EXPECT_EQ(clink::clickhouse::reconcile_tls_reason(
                  "Failed to verify SSL connection, X509_v error: 62 hostname mismatch\n"
                  "Server certificate: " +
                      printed,
                  c),
              "the server's certificate was not accepted (X509 error 62, hostname mismatch); "
              "the certificate is for CN=db.example (DNS:db.example, IP Address:10.0.0.7), "
              "issued by CN=example CA, valid until Dec  7 09:02:02 2026 GMT; it was checked "
              "against the CA file '/etc/clink/ca.pem' alone and for the host 'db.internal'");
    // With no CA named, and a server that presented nothing to describe. What
    // the environment puts in the place of OpenSSL's own locations is named,
    // since that is then what the certificate was checked against.
    c.tls_ca_file.clear();
    const std::string unverified =
        "Failed to verify SSL connection, X509_v error: 20 unable to get local issuer "
        "certificate\nServer certificate: No certificate";
    {
        const ReconcileScopedEnv no_file("SSL_CERT_FILE", nullptr);
        const ReconcileScopedEnv no_dir("SSL_CERT_DIR", nullptr);
        EXPECT_EQ(clink::clickhouse::reconcile_tls_reason(unverified, c),
                  "the server's certificate was not accepted (X509 error 20, unable to get "
                  "local issuer certificate); it was checked against OpenSSL's default CA "
                  "locations and for the host 'db.internal'");
    }
    {
        const ReconcileScopedEnv file("SSL_CERT_FILE", "/etc/clink/absent.pem");
        const ReconcileScopedEnv dir("SSL_CERT_DIR", "");
        EXPECT_EQ(clink::clickhouse::reconcile_tls_reason(unverified, c),
                  "the server's certificate was not accepted (X509 error 20, unable to get "
                  "local issuer certificate); it was checked against OpenSSL's default CA "
                  "locations (SSL_CERT_FILE='/etc/clink/absent.pem', SSL_CERT_DIR='') and for "
                  "the host 'db.internal'");
    }
    // A handshake that failed for another reason keeps the client's words,
    // with the certificate, when there was one, reduced the same way.
    EXPECT_EQ(clink::clickhouse::reconcile_tls_reason(
                  "OpenSSL error: 1 : wrong version number\nServer certificate: No certificate", c),
              "OpenSSL error: 1 : wrong version number");
    EXPECT_EQ(
        clink::clickhouse::reconcile_tls_reason(
            "OpenSSL error: 1 : sslv3 alert handshake failure\nServer certificate: " + printed, c),
        "OpenSSL error: 1 : sslv3 alert handshake failure; the certificate is for "
        "CN=db.example (DNS:db.example, IP Address:10.0.0.7), issued by CN=example CA, "
        "valid until Dec  7 09:02:02 2026 GMT");
    // Only the client's own prefix is a certificate that was not accepted: a
    // subject that quotes it is not.
    EXPECT_EQ(clink::clickhouse::reconcile_tls_reason(
                  "OpenSSL error: 1 : tlsv1 alert internal error\nServer certificate: "
                  "Certificate:\n        Subject: CN=Failed to verify SSL connection, X509_v "
                  "error: 0 ok\n",
                  c),
              "OpenSSL error: 1 : tlsv1 alert internal error; the certificate is for "
              "CN=Failed to verify SSL connection, X509_v error: 0 ok");
    // The certificate is the server's to choose: a field of it is cut, so it
    // cannot make the reason as long as it likes.
    const std::string long_names(5000, 'n');
    const std::string cut = clink::clickhouse::reconcile_tls_reason(
        "Failed to verify SSL connection, X509_v error: 62 hostname mismatch\n"
        "Server certificate: Certificate:\n        Subject: CN=db.example\n"
        "            X509v3 Subject Alternative Name: \n                " +
            long_names + "\n",
        c);
    EXPECT_LT(cut.size(), 600U) << cut.size();
    EXPECT_NE(cut.find("CN=db.example (" + std::string(256, 'n') + "...)"), std::string::npos)
        << cut;
    // Anything else is left as it is.
    EXPECT_EQ(clink::clickhouse::reconcile_tls_reason("OpenSSL error: 5 : Unknown SSL error", c),
              "OpenSSL error: 5 : Unknown SSL error");
    EXPECT_EQ(clink::clickhouse::reconcile_tls_reason("", c), "");
}

TEST(ClickHouseReconcileStatements, KeysAreLiteralsAndNamesAreIdentifiers) {
    const auto cols = columns_of({{"id", "Int64"}, {"na`me", "String"}});
    const auto sql = clink::clickhouse::reconcile_read_statement(
        "db", "t`x", cols, {1}, {{"Sa'b\\c\n"}}, rc::ReadBounds{});
    EXPECT_NE(sql.find("`db`.`t\\`x`"), std::string::npos) << sql;
    EXPECT_NE(sql.find("`na\\`me` IN ('a\\'b\\\\c\\x0A')"), std::string::npos) << sql;
    EXPECT_EQ(sql.rfind("SELECT ", 0), 0U);
    EXPECT_NE(sql.find("readonly = 2"), std::string::npos);
    EXPECT_THROW((void)clink::clickhouse::reconcile_literal("I1; DROP TABLE x",
                                                            rc::parse_column_type("Int64")),
                 std::invalid_argument);
    const auto composite = clink::clickhouse::reconcile_read_statement(
        "db", "t", cols, {0, 1}, {{"I1", "Sa"}, {"I2", "Sb"}}, rc::ReadBounds{});
    EXPECT_NE(composite.find("(`id`, `na\\`me`) IN ((1, 'a'), (2, 'b'))"), std::string::npos)
        << composite;
}
