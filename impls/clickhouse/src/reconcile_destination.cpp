#include "clink/clickhouse/reconcile_destination.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <unistd.h>
#include <utility>

#include <clickhouse/client.h>
#include <clickhouse/columns/string.h>
#include <clickhouse/exceptions.h>
#include <sys/stat.h>

#include "native/sql_text.hpp"

#if defined(CLINK_CLICKHOUSE_NATIVE_TLS)
#include <openssl/err.h>

// The client's TLS socket factory, which upstream does not install. The sink's
// socket_factory.cpp asserts the client version this header was taken from.
#include "native/vendor/clickhouse/base/sslsocket.h"
#endif

namespace clink::clickhouse {

namespace rc = incident::reconcile;

namespace {

using native::quote_identifier;
using native::quote_string;

// A String literal for any bytes: ' and \ escaped, and every control byte as
// \xHH, so the statement's text holds nothing but printable bytes and the
// escapes the server reads back to the same bytes.
std::string literal_bytes(std::string_view bytes) {
    std::string out = "'";
    for (const char ch : bytes) {
        const auto u = static_cast<unsigned char>(ch);
        if (ch == '\'' || ch == '\\') {
            out += '\\';
            out += ch;
        } else if (u < 0x20 || u == 0x7f) {
            std::array<char, 8> esc{};
            std::snprintf(esc.data(), esc.size(), "\\x%02X", u);
            out += esc.data();
        } else {
            out += ch;
        }
    }
    return out + "'";
}

template <typename T>
std::optional<T> parse_number(std::string_view text) {
    T v{};
    const auto r = std::from_chars(text.data(), text.data() + text.size(), v);
    if (r.ec != std::errc{} || r.ptr != text.data() + text.size()) {
        return std::nullopt;
    }
    return v;
}

// What reconcile_value_expr selected for a column, as its canonical cell.
std::string canon_observed(bool is_null, std::string_view text, const rc::ColumnType& t) {
    if (is_null) {
        return rc::canon::null_cell();
    }
    switch (t.kind) {
        case rc::TypeKind::Int:
        case rc::TypeKind::UInt:
            return rc::canon::integer(text);
        case rc::TypeKind::Float64: {
            const auto bits = parse_number<std::uint64_t>(text);
            return bits ? rc::canon::float64_bits(*bits) : "!unreadable Float64 bits";
        }
        case rc::TypeKind::Float32: {
            const auto bits = parse_number<std::uint32_t>(text);
            return bits ? rc::canon::float32_bits(*bits) : "!unreadable Float32 bits";
        }
        case rc::TypeKind::Bool:
            return text == "1" ? rc::canon::boolean(true)
                               : (text == "0" ? rc::canon::boolean(false) : "!unreadable Bool");
        case rc::TypeKind::String:
            return rc::canon::string(text);
        case rc::TypeKind::Decimal:
            return rc::canon::decimal(text, t.scale);
        case rc::TypeKind::DateTime64:
        case rc::TypeKind::DateTime: {
            const auto n = parse_number<std::int64_t>(text);
            return n ? rc::canon::ticks(*n, t.kind == rc::TypeKind::DateTime ? 0 : t.precision)
                     : "!unreadable time";
        }
        case rc::TypeKind::Date: {
            const auto n = parse_number<std::int64_t>(text);
            return n ? rc::canon::days(*n) : "!unreadable date";
        }
        case rc::TypeKind::Unsupported:
            break;
    }
    return "!" + t.spelling + " is not compared";
}

// ---- the connection ---------------------------------------------------------

// Why `path` cannot serve as the CA file, or nothing when it can be opened.
std::optional<std::string> ca_file_problem(const std::string& path) {
    struct stat st{};
    if (::stat(path.c_str(), &st) != 0) {
        const int err = errno;
        if (err == ENOENT || err == ENOTDIR) {
            return std::string{"does not exist"};
        }
        return "cannot be reached: " + std::system_category().message(err);
    }
    if (S_ISDIR(st.st_mode)) {
        return std::string{"is a directory, where a file of CA certificates is needed"};
    }
    if (::access(path.c_str(), R_OK) != 0) {
        const int err = errno;
        return "cannot be read: " + std::system_category().message(err);
    }
    return std::nullopt;
}

::clickhouse::ClientOptions client_options(const ReconcileConnection& c, const rc::ReadBounds& b) {
    ::clickhouse::ClientOptions o;
    o.SetHost(c.host)
        .SetPort(c.port)
        .SetUser(c.user)
        .SetPassword(c.password)
        .SetDefaultDatabase("system")
        .SetPingBeforeQuery(false)
        .SetSendRetries(1)
        .SetConnectionConnectTimeout(c.connect_timeout)
        // The server enforces max_execution_time; this bounds a server that
        // stops answering at all.
        .SetConnectionRecvTimeout(b.query_timeout + std::chrono::seconds{10})
        .SetConnectionSendTimeout(b.query_timeout + std::chrono::seconds{10});
    if (c.secure) {
        // The certificate is checked against the host connected to, which is
        // also the name the handshake asks the server for.
        ::clickhouse::ClientOptions::SSLOptions ssl;
        ssl.SetUseSNI(true).SetSkipVerification(!c.tls_verify);
        if (!c.tls_ca_file.empty()) {
            // A named CA is the only one trusted: the system's store would
            // widen it.
            ssl.SetPathToCAFiles({c.tls_ca_file}).SetUseDefaultCALocations(false);
        }
        o.SetSSLOptions(std::move(ssl));
    }
    return o;
}

#if defined(CLINK_CLICKHOUSE_NATIVE_TLS)
// The client's "OpenSSL error: <packed code> : <reason>" without the code,
// which says nothing outside OpenSSL.
std::string_view openssl_reason(std::string_view said) {
    constexpr std::string_view kPrefix = "OpenSSL error: ";
    constexpr std::string_view kSeparator = " : ";
    if (said.starts_with(kPrefix)) {
        const auto sep = said.find(kSeparator, kPrefix.size());
        if (sep != std::string_view::npos) {
            return said.substr(sep + kSeparator.size());
        }
    }
    return said;
}

// The factory a destination's TLS connections are made through. Making it
// loads the CA file, so a file that is there and holds no certificate fails
// here, by name, before anything connects; what a handshake then says is about
// the server alone.
std::shared_ptr<::clickhouse::SocketFactory> tls_socket_factory(
    const ReconcileConnection& c, const ::clickhouse::ClientOptions& o) {
    // The client words a failure from the oldest error in this thread's
    // OpenSSL queue and takes that one off, where one failure can leave
    // several. Emptied before each attempt, the queue holds that attempt's
    // errors alone, so a refusal gives its own reason and not an earlier
    // one's.
    ERR_clear_error();
    try {
        return std::make_shared<::clickhouse::SSLSocketFactory>(o);
    } catch (const ::clickhouse::OpenSSLError& e) {
        const std::string why{openssl_reason(e.what())};
        if (c.tls_ca_file.empty()) {
            throw std::runtime_error("OpenSSL could not set up its default CA locations: " + why);
        }
        throw std::runtime_error("the CA file '" + c.tls_ca_file +
                                 "' could not be loaded by OpenSSL: " + why);
    }
}

// A client owns the factory it is given, and a destination connects again
// after a read that failed: each client takes this handle on the one factory
// made when the destination was opened, so the CA file is read once, then,
// and never again.
class SharedSocketFactory final : public ::clickhouse::SocketFactory {
public:
    explicit SharedSocketFactory(std::shared_ptr<::clickhouse::SocketFactory> made)
        : made_(std::move(made)) {}

    std::unique_ptr<::clickhouse::SocketBase> connect(
        const ::clickhouse::ClientOptions& opts, const ::clickhouse::Endpoint& endpoint) override {
        return made_->connect(opts, endpoint);
    }

    void sleepFor(const std::chrono::milliseconds& duration) override { made_->sleepFor(duration); }

private:
    std::shared_ptr<::clickhouse::SocketFactory> made_;
};
#endif

std::string_view trimmed(std::string_view text) {
    const auto first = text.find_first_not_of(" \t\r");
    if (first == std::string_view::npos) {
        return {};
    }
    return text.substr(first, text.find_last_not_of(" \t\r") - first + 1);
}

// A field of a certificate for a reason: at most `kFieldBytes` of it. The
// certificate is the server's to choose, and one that was not accepted is no
// one's to trust with the length of a report's line.
constexpr std::size_t kFieldBytes = 256;

void append_field(std::string& out, std::string_view field) {
    out += field.substr(0, kFieldBytes);
    if (field.size() > kFieldBytes) {
        out += "...";
    }
}

// Who a certificate is for, from OpenSSL's printed form of it: the subject,
// the names it carries, the issuer and the end of its validity, or nothing
// when the text holds none of them.
std::string certificate_summary(std::string_view printed) {
    std::string_view subject;
    std::string_view issuer;
    std::string_view names;
    std::string_view not_after;
    bool names_next = false;
    while (!printed.empty()) {
        const auto end = printed.find('\n');
        const std::string_view line = trimmed(printed.substr(0, end));
        printed = end == std::string_view::npos ? std::string_view{} : printed.substr(end + 1);
        const auto value_of = [&](std::string_view label) {
            return line.starts_with(label) ? trimmed(line.substr(label.size()))
                                           : std::string_view{};
        };
        if (names_next) {
            names = line;
            names_next = false;
        } else if (line.starts_with("X509v3 Subject Alternative Name:")) {
            names_next = true;
        } else if (subject.empty() && line.starts_with("Subject:")) {
            subject = value_of("Subject:");
        } else if (issuer.empty() && line.starts_with("Issuer:")) {
            issuer = value_of("Issuer:");
        } else if (not_after.empty() && line.starts_with("Not After")) {
            const auto colon = line.find(':');
            not_after = colon == std::string_view::npos ? std::string_view{}
                                                        : trimmed(line.substr(colon + 1));
        }
    }
    if (subject.empty() && issuer.empty() && names.empty()) {
        return {};
    }
    std::string out = "the certificate is for ";
    append_field(out, subject.empty() ? std::string_view{"no subject"} : subject);
    if (!names.empty()) {
        out += " (";
        append_field(out, names);
        out += ")";
    }
    if (!issuer.empty()) {
        out += ", issued by ";
        append_field(out, issuer);
    }
    if (!not_after.empty()) {
        out += ", valid until ";
        append_field(out, not_after);
    }
    return out;
}

// What a connection that names no CA is checked against, with what the
// environment puts in the place of OpenSSL's own file and directory: a
// variable that is set stands in for its default even when nothing is at the
// path it gives.
std::string default_ca_locations() {
    std::string env;
    for (const char* name : {"SSL_CERT_FILE", "SSL_CERT_DIR"}) {
        if (const char* value = std::getenv(name); value != nullptr) {
            env += env.empty() ? "" : ", ";
            env += name;
            env += "='";
            env += value;
            env += "'";
        }
    }
    return env.empty() ? std::string{"OpenSSL's default CA locations"}
                       : "OpenSSL's default CA locations (" + env + ")";
}

class ClickHouseDestination final : public rc::Destination {
public:
    // `tls` is the factory of a TLS connection, and nothing for a plain one.
    ClickHouseDestination(ReconcileConnection c,
                          rc::ReadBounds b,
                          std::shared_ptr<::clickhouse::SocketFactory> tls)
        : conn_(std::move(c)), bounds_(b), tls_(std::move(tls)) {}

    rc::DestinationDescription describe() override {
        rc::DestinationDescription d;
        d.database = conn_.database;
        d.table = conn_.table;
        const auto ident = select(
            "SELECT CAST(toString(serverUUID()) AS String), CAST(hostName() AS String), "
            "CAST(version() AS String), CAST(toString(now64(3, 'UTC')) AS String) " +
                reconcile_settings(bounds_),
            4);
        if (ident.size() != 1) {
            throw rc::DestinationUnavailable("the server did not say who it is");
        }
        d.server_uuid = ident[0][0];
        d.host_name = ident[0][1];
        d.version = ident[0][2];
        d.now = ident[0][3];
        const auto table = select(
            "SELECT CAST(toString(uuid) AS String), CAST(engine AS String), "
            "CAST(engine_full AS String), CAST(create_table_query AS String), "
            "CAST(toString(metadata_modification_time) AS String) FROM system.tables WHERE "
            "database = " +
                quote_string(conn_.database) + " AND name = " + quote_string(conn_.table) + " " +
                reconcile_settings(bounds_),
            5);
        if (table.empty()) {
            // No such table here: the identity check refuses it as another destination.
            return d;
        }
        d.table_uuid = table[0][0];
        d.engine = table[0][1];
        d.engine_full = table[0][2];
        d.create_table_query = table[0][3];
        d.metadata_modification_time = table[0][4];
        for (auto& row :
             select("SELECT CAST(name AS String), CAST(type AS String) FROM "
                    "system.columns WHERE database = " +
                        quote_string(conn_.database) + " AND table = " + quote_string(conn_.table) +
                        " ORDER BY position " + reconcile_settings(bounds_),
                    2)) {
            d.columns.emplace_back(std::move(row[0]), std::move(row[1]));
        }
        return d;
    }

    std::vector<rc::Mutation> mutations() override {
        std::vector<rc::Mutation> out;
        for (auto& row :
             select("SELECT CAST(mutation_id AS String), CAST(command AS String), "
                    "CAST(toString(is_done) AS String), "
                    "CAST(toString(create_time) AS String) FROM system.mutations WHERE "
                    "database = " +
                        quote_string(conn_.database) + " AND table = " + quote_string(conn_.table) +
                        " ORDER BY create_time, mutation_id " + reconcile_settings(bounds_),
                    4)) {
            out.push_back(rc::Mutation{.id = std::move(row[0]),
                                       .command = std::move(row[1]),
                                       .done = row[2] == "1",
                                       .created = std::move(row[3])});
        }
        return out;
    }

    std::vector<rc::Row> read(const std::vector<rc::Column>& columns,
                              const std::vector<std::size_t>& key,
                              const std::vector<rc::Row>& keys) override {
        std::vector<rc::Row> out;
        if (keys.empty()) {
            return out;
        }
        const auto rows = select(
            reconcile_read_statement(conn_.database, conn_.table, columns, key, keys, bounds_),
            columns.size() * 2);
        out.reserve(rows.size());
        for (const auto& r : rows) {
            rc::Row row;
            row.reserve(columns.size());
            for (std::size_t i = 0; i < columns.size(); ++i) {
                row.push_back(canon_observed(r[2 * i] == "1", r[2 * i + 1], columns[i].type));
            }
            out.push_back(std::move(row));
        }
        return out;
    }

    std::vector<rc::Row> read_all(const std::vector<rc::Column>& columns,
                                  std::uint64_t max_rows) override {
        const auto rows = select(
            reconcile_read_all_statement(conn_.database, conn_.table, columns, max_rows, bounds_),
            columns.size() * 2);
        std::vector<rc::Row> out;
        out.reserve(rows.size());
        for (const auto& r : rows) {
            rc::Row row;
            row.reserve(columns.size());
            for (std::size_t i = 0; i < columns.size(); ++i) {
                row.push_back(canon_observed(r[2 * i] == "1", r[2 * i + 1], columns[i].type));
            }
            out.push_back(std::move(row));
        }
        return out;
    }

    // The active parts by name, rows and modification time: an INSERT adds a
    // part and a merge or mutation replaces some, so any of them between two
    // markers shows.
    std::string parts_marker() override {
        std::string marker;
        for (const auto& row :
             select("SELECT CAST(name AS String), CAST(toString(rows) AS String), "
                    "CAST(toString(modification_time) AS String) FROM system.parts WHERE "
                    "database = " +
                        quote_string(conn_.database) + " AND table = " + quote_string(conn_.table) +
                        " AND active ORDER BY name " + reconcile_settings(bounds_),
                    3)) {
            marker += row[0] + ":" + row[1] + ":" + row[2] + ";";
        }
        return marker;
    }

private:
    // One SELECT, whole or not at all: every exception the client raises is
    // turned into DestinationUnavailable, and the client is rebuilt after it.
    std::vector<std::vector<std::string>> select(const std::string& sql, std::size_t width) {
        std::vector<std::vector<std::string>> rows;
        try {
            if (!client_) {
                const ::clickhouse::ClientOptions o = client_options(conn_, bounds_);
#if defined(CLINK_CLICKHOUSE_NATIVE_TLS)
                if (tls_) {
                    // As in tls_socket_factory: what this connection's
                    // handshake and reads say is then their own.
                    ERR_clear_error();
                    client_ = std::make_unique<::clickhouse::Client>(
                        o, std::make_unique<SharedSocketFactory>(tls_));
                }
#endif
                if (!client_) {
                    client_ = std::make_unique<::clickhouse::Client>(o);
                }
            }
            client_->Select(sql, [&](const ::clickhouse::Block& block) {
                if (block.GetRowCount() == 0) {
                    return;
                }
                if (block.GetColumnCount() != width) {
                    throw std::runtime_error(
                        "a result of " + std::to_string(block.GetColumnCount()) +
                        " columns where " + std::to_string(width) + " were selected");
                }
                std::vector<std::shared_ptr<::clickhouse::ColumnString>> cols;
                for (std::size_t c = 0; c < width; ++c) {
                    auto s = block[c]->As<::clickhouse::ColumnString>();
                    if (!s) {
                        throw std::runtime_error("a result column that is not String");
                    }
                    cols.push_back(std::move(s));
                }
                for (std::size_t r = 0; r < block.GetRowCount(); ++r) {
                    std::vector<std::string> row;
                    row.reserve(width);
                    for (const auto& s : cols) {
                        row.emplace_back(s->At(r));
                    }
                    rows.push_back(std::move(row));
                }
            });
        } catch (const ::clickhouse::OpenSSLError& e) {
            client_.reset();
            throw rc::DestinationUnavailable(reconcile_tls_reason(e.what(), conn_));
        } catch (const std::exception& e) {
            client_.reset();
            throw rc::DestinationUnavailable(e.what());
        }
        return rows;
    }

    ReconcileConnection conn_;
    rc::ReadBounds bounds_;
    std::shared_ptr<::clickhouse::SocketFactory> tls_;
    std::unique_ptr<::clickhouse::Client> client_;
};

}  // namespace

bool reconcile_destination_available() noexcept {
    return true;
}

bool reconcile_destination_tls_available() noexcept {
#if defined(CLINK_CLICKHOUSE_NATIVE_TLS)
    return true;
#else
    return false;
#endif
}

std::unique_ptr<rc::Destination> make_reconcile_destination(ReconcileConnection connection,
                                                            rc::ReadBounds bounds) {
    if (connection.secure && !reconcile_destination_tls_available()) {
        throw std::runtime_error("this build's ClickHouse client has no TLS");
    }
    if (connection.database.empty() || connection.table.empty()) {
        throw std::runtime_error("a reconciliation needs the database and the table");
    }
    std::shared_ptr<::clickhouse::SocketFactory> tls;
    if (connection.secure) {
        // Checked whether or not the certificate will be verified: a CA that
        // was named and cannot serve is a mistake either way.
        if (!connection.tls_ca_file.empty()) {
            if (const auto problem = ca_file_problem(connection.tls_ca_file)) {
                throw std::runtime_error("the CA file '" + connection.tls_ca_file + "' " +
                                         *problem);
            }
        }
#if defined(CLINK_CLICKHOUSE_NATIVE_TLS)
        // Made now, which proves the CA file loads, and kept for every
        // connection: the file is not read again.
        tls = tls_socket_factory(connection, client_options(connection, bounds));
#endif
    }
    return std::make_unique<ClickHouseDestination>(std::move(connection), bounds, std::move(tls));
}

std::string reconcile_tls_reason(std::string_view client_text,
                                 const ReconcileConnection& connection) {
    constexpr std::string_view kCertificate = "\nServer certificate: ";
    constexpr std::string_view kNotVerified = "Failed to verify SSL connection, X509_v error: ";
    const auto cut = client_text.find(kCertificate);
    const std::string_view said = trimmed(client_text.substr(0, cut));
    const std::string certificate =
        cut == std::string_view::npos
            ? std::string{}
            : certificate_summary(client_text.substr(cut + kCertificate.size()));
    if (!said.starts_with(kNotVerified)) {
        if (cut == std::string_view::npos) {
            return std::string{client_text};
        }
        return certificate.empty() ? std::string{said} : std::string{said} + "; " + certificate;
    }
    // "<number> <what OpenSSL calls it>".
    const std::string_view error = said.substr(kNotVerified.size());
    const auto space = error.find(' ');
    std::string out = "the server's certificate was not accepted (X509 error ";
    out += error.substr(0, space);
    if (space != std::string_view::npos) {
        out += ", ";
        out += trimmed(error.substr(space + 1));
    }
    out += "); ";
    if (!certificate.empty()) {
        out += certificate;
        out += "; ";
    }
    out += "it was checked against ";
    out += connection.tls_ca_file.empty() ? default_ca_locations()
                                          : "the CA file '" + connection.tls_ca_file + "' alone";
    out += " and for the host '" + connection.host + "'";
    return out;
}

std::string reconcile_settings(const rc::ReadBounds& bounds) {
    const auto ms = std::max<std::int64_t>(bounds.query_timeout.count(), 1);
    std::array<char, 32> secs{};
    std::snprintf(secs.data(),
                  secs.size(),
                  "%lld.%03lld",
                  static_cast<long long>(ms / 1000),
                  static_cast<long long>(ms % 1000));
    return "SETTINGS readonly = 2, max_execution_time = " + std::string{secs.data()} +
           ", timeout_overflow_mode = 'throw', max_result_rows = " +
           std::to_string(std::max<std::uint64_t>(bounds.max_rows_per_query, 1)) +
           ", result_overflow_mode = 'throw'";
}

std::string reconcile_value_expr(std::string_view quoted_column, const rc::ColumnType& t) {
    const std::string c = t.nullable ? "assumeNotNull(" + std::string{quoted_column} + ")"
                                     : std::string{quoted_column};
    switch (t.kind) {
        case rc::TypeKind::Int:
        case rc::TypeKind::UInt:
        case rc::TypeKind::Decimal:
            return "toString(" + c + ")";
        case rc::TypeKind::Float64:
            return "toString(reinterpretAsUInt64(" + c + "))";
        case rc::TypeKind::Float32:
            return "toString(reinterpretAsUInt32(" + c + "))";
        case rc::TypeKind::Bool:
            return "toString(toUInt8(" + c + "))";
        case rc::TypeKind::String:
            return "CAST(" + c + " AS String)";
        case rc::TypeKind::DateTime64:
            return "toString(reinterpretAsInt64(" + c + "))";
        case rc::TypeKind::DateTime:
            return "toString(toUnixTimestamp(" + c + "))";
        case rc::TypeKind::Date:
            return "toString(toInt32(" + c + "))";
        case rc::TypeKind::Unsupported:
            break;
    }
    throw std::invalid_argument("column type " + t.spelling + " is not read for a reconciliation");
}

std::string reconcile_literal(std::string_view cell, const rc::ColumnType& t) {
    if (cell.empty()) {
        throw std::invalid_argument("an empty key cell");
    }
    const std::string_view body = cell.substr(1);
    if ((t.kind == rc::TypeKind::Int || t.kind == rc::TypeKind::UInt) && cell.front() == 'I') {
        if (body.empty() || body.find_first_not_of("-0123456789") != std::string_view::npos) {
            throw std::invalid_argument("a key cell that is not an integer");
        }
        return std::string{body};
    }
    if (t.kind == rc::TypeKind::String && cell.front() == 'S') {
        return literal_bytes(body);
    }
    throw std::invalid_argument("a key of type " + t.spelling + " cannot be read by");
}

std::string reconcile_read_statement(std::string_view database,
                                     std::string_view table,
                                     const std::vector<rc::Column>& columns,
                                     const std::vector<std::size_t>& key,
                                     const std::vector<rc::Row>& keys,
                                     const rc::ReadBounds& bounds) {
    std::string sql = "SELECT ";
    for (std::size_t i = 0; i < columns.size(); ++i) {
        const std::string q = quote_identifier(columns[i].name);
        sql += (i == 0 ? "" : ", ");
        sql += "CAST(toString(isNull(" + q + ")) AS String), " +
               reconcile_value_expr(q, columns[i].type);
    }
    sql += " FROM " + native::qualified_table(database, table) + " WHERE ";
    const bool composite = key.size() > 1;
    if (composite) {
        sql += "(";
    }
    for (std::size_t i = 0; i < key.size(); ++i) {
        sql += (i == 0 ? "" : ", ") + quote_identifier(columns.at(key[i]).name);
    }
    sql += composite ? ") IN (" : " IN (";
    for (std::size_t r = 0; r < keys.size(); ++r) {
        sql += (r == 0 ? "" : ", ");
        if (composite) {
            sql += "(";
        }
        for (std::size_t i = 0; i < key.size(); ++i) {
            sql += (i == 0 ? "" : ", ") + reconcile_literal(keys[r].at(i), columns.at(key[i]).type);
        }
        if (composite) {
            sql += ")";
        }
    }
    sql += ") " + reconcile_settings(bounds);
    return sql;
}

std::string reconcile_read_all_statement(std::string_view database,
                                         std::string_view table,
                                         const std::vector<rc::Column>& columns,
                                         std::uint64_t max_rows,
                                         const rc::ReadBounds& bounds) {
    std::string sql = "SELECT ";
    for (std::size_t i = 0; i < columns.size(); ++i) {
        const std::string q = quote_identifier(columns[i].name);
        sql += (i == 0 ? "" : ", ");
        sql += "CAST(toString(isNull(" + q + ")) AS String), " +
               reconcile_value_expr(q, columns[i].type);
    }
    rc::ReadBounds whole = bounds;
    whole.max_rows_per_query = std::max<std::uint64_t>(max_rows, 1);
    sql += " FROM " + native::qualified_table(database, table) + " " + reconcile_settings(whole);
    return sql;
}

}  // namespace clink::clickhouse
