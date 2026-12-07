#include "clink/sql/physical_plan.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "clink/cluster/job_graph.hpp"
#include "clink/config/json.hpp"
#include "clink/metrics/sql_metrics.hpp"
#include "clink/runtime/key_groups.hpp"
#include "clink/runtime/log_buffer.hpp"
#include "clink/sql/bounded_state.hpp"
#include "clink/sql/column_lineage.hpp"
#include "clink/sql/parser.hpp"
#include "clink/sql/row_columnar_batcher.hpp"
#include "clink/sql/state_ttl.hpp"
#include "clink/sql/table_option_check.hpp"
#include "clink/sql/type.hpp"

namespace clink::sql {

namespace {

[[noreturn]] void unsupported(const std::string& msg, int pos = 0) {
    throw TranslationError(msg, pos);
}

constexpr const char* kChannelString = "string";
constexpr const char* kChannelRow = "row";

// A plan's channel type: every op on the chain must speak the same
// channel. The channel is picked at the source table based on
// column count + format='json' property.
enum class Channel { String, Row };

const char* channel_name(Channel c) {
    return c == Channel::String ? kChannelString : kChannelRow;
}

const std::string& require_property(const TableDef& table, const std::string& key) {
    auto it = table.properties.find(key);
    if (it == table.properties.end()) {
        unsupported("table " + table.name + " missing required property: " + key);
    }
    return it->second;
}

// The registry-framed value formats (Confluent Schema Registry wire format
// over Avro, Protobuf or JSON Schema). Row-channel like format='json', and
// currently a Kafka connector option: the connector decodes each message to
// the JSON text the JSON bridges already consume, and encodes the bridges'
// JSON rows on the way out, so the planner's job is to keep the channel and
// pass the format through - build_params strips `format`, so the binding
// forces it back onto the connector op. Which of the three a build actually
// has is the connector's call at build time (impls/schema_registry).
std::optional<std::string> registry_format_of(const TableDef& table) {
    const auto it = table.properties.find("format");
    if (it == table.properties.end()) {
        return std::nullopt;
    }
    const auto& f = it->second;
    if (f == "avro" || f == "protobuf") {
        return f;
    }
    if (f == "json-schema" || f == "json_schema" || f == "jsonschema") {
        return std::string{"json-schema"};
    }
    return std::nullopt;
}

void require_kafka_for_registry_format(const TableDef& table, const std::string& connector) {
    if (const auto fmt = registry_format_of(table); fmt.has_value() && connector != "kafka") {
        unsupported("table " + table.name + ": format='" + *fmt +
                    "' (Confluent Schema Registry framing) is supported on connector='kafka' "
                    "only (got connector='" +
                    connector + "')");
    }
}

// Parquet on an object store or WebHDFS: the same file layout as connector='parquet' over a
// remote filesystem, with the same factory family on each (<connector>_{string,row}_{source,sink}
// and <connector>_2pc_{string,row}_sink).
bool is_object_store_parquet(const std::string& connector) {
    return connector == "s3_parquet" || connector == "gcs_parquet" ||
           connector == "azure_parquet" || connector == "webhdfs_parquet";
}

Channel channel_for_table(const TableDef& table) {
    // The Neo4j and Relate sinks pass each row to their statement as typed
    // parameters named after the declared columns, whatever their number, and a
    // MongoDB table's columns are typed document fields: always the Row channel.
    if (const auto c = table.properties.find("connector");
        c != table.properties.end() &&
        (c->second == "neo4j" || c->second == "relate" || c->second == "mongodb")) {
        return Channel::Row;
    }
    auto fmt = table.properties.find("format");
    const bool json = fmt != table.properties.end() && fmt->second == "json";
    if (json || registry_format_of(table).has_value())
        return Channel::Row;
    if (table.columns.size() > 1)
        return Channel::Row;
    // One column and no format: a TEXT column carries each record whole, as a
    // line. A column of any other type cannot, so the table is one of typed
    // rows that happens to have a single column, as INSERT INTO t SELECT id
    // makes it.
    if (table.columns.size() == 1 && !table.columns[0].type->Equals(*arrow::utf8()))
        return Channel::Row;
    return Channel::String;
}

// Why a table is on the channel it is on, for the refusal below.
std::string channel_reason(const TableDef& table, Channel ch) {
    if (ch == Channel::String) {
        return "'" + table.name +
               "' has one TEXT column and no format, so it carries each record whole as a "
               "line of text";
    }
    return "'" + table.name + "' carries typed rows";
}

// The first table a plan scans: the one decide_channel takes the channel from.
const TableDef* first_scanned_table(const LogicalPlan& node) {
    if (node.kind() == "Scan") {
        return &static_cast<const LogicalScan&>(node).table();
    }
    auto inputs = node.inputs();
    return inputs.empty() ? nullptr : first_scanned_table(*inputs[0]);
}

void check_string_channel_table(const TableDef& table) {
    if (table.columns.size() != 1) {
        unsupported("table " + table.name +
                    " has multiple columns but no format='json' - declare "
                    "format='json' for multi-column tables");
    }
    if (!table.columns[0].type->Equals(*arrow::utf8())) {
        unsupported("string-channel table " + table.name + " column " + table.columns[0].name +
                    " must be TEXT/VARCHAR (got " +
                    arrow_to_sql_type_string(*table.columns[0].type) + ")");
    }
}

// --- Channel::String factory dispatch ---

std::string string_source_factory_for(const TableDef& table) {
    const auto& connector = require_property(table, "connector");
    if (connector == "file" || connector == "filesystem") {
        return "file_text_source";
    }
    if (connector == "kafka") {
        return "kafka_source_string";
    }
    if (connector == "rabbitmq") {
        return "rabbitmq_source_string";
    }
    if (connector == "websocket") {
        return "websocket_source_string";
    }
    if (connector == "nats") {
        return "nats_source_string";
    }
    if (connector == "pulsar") {
        return "pulsar_source_string";
    }
    if (connector == "postgres") {
        auto it = table.properties.find("mode");
        if (it != table.properties.end() && it->second == "cdc") {
            return "postgres_cdc_text_source";
        }
        return "postgres_text_source";
    }
    if (connector == "clickhouse") {
        return "clickhouse_text_source";
    }
    if (connector == "parquet") {
        return "parquet_string_source";
    }
    if (connector == "s3_parquet") {
        return "s3_parquet_string_source";
    }
    if (connector == "gcs_parquet") {
        return "gcs_parquet_string_source";
    }
    if (connector == "azure_parquet") {
        return "azure_parquet_string_source";
    }
    if (connector == "webhdfs_parquet") {
        return "webhdfs_parquet_string_source";
    }
    if (connector == "kinesis") {
        return "kinesis_source";
    }
    if (connector == "http_poll") {
        return "http_poll_source";
    }
    if (connector == "pubsub") {
        return "pubsub_source";
    }
    if (connector == "redis") {
        return "redis_source";
    }
    if (connector == "mysql") {
        auto it = table.properties.find("mode");
        if (it != table.properties.end() && it->second == "cdc") {
            return "mysql_cdc_source";
        }
        return "mysql_source";
    }
    unsupported("unsupported source connector '" + connector + "' for table " + table.name);
}

void check_cassandra_options(const TableDef& table, bool upsert);
void check_mysql_sink_options(const TableDef& table, bool upsert);
void check_postgres_sink_options(const TableDef& table, bool upsert);
void check_redis_sink_options(const TableDef& table, bool upsert);
void check_rabbitmq_sink_options(const TableDef& table);
void check_nats_sink_options(const TableDef& table);
void check_pulsar_sink_options(const TableDef& table);
void check_pubsub_sink_options(const TableDef& table);
void check_http_sink_options(const TableDef& table);

std::string string_sink_factory_for(const TableDef& table) {
    const auto& connector = require_property(table, "connector");
    if (connector == "file" || connector == "filesystem") {
        return "file_text_sink";
    }
    if (connector == "print") {
        // A bare SELECT over a table of text lines prints them as they are.
        return "print_sink_string";
    }
    if (connector == "kafka") {
        return "kafka_sink_string";
    }
    if (connector == "rabbitmq") {
        return "rabbitmq_sink_string";
    }
    if (connector == "nats") {
        return "nats_sink_string";
    }
    if (connector == "pulsar") {
        return "pulsar_sink_string";
    }
    if (connector == "cassandra") {
        check_cassandra_options(table, /*upsert=*/false);
        return "cassandra_sink_string";
    }
    if (connector == "clickhouse") {
        // The native sink writes typed columns, which a single TEXT column
        // carrying whole records cannot supply. The source and sink channels
        // must match, so the planner cannot move the table to the Row channel
        // behind the user's back; refuse and say what to declare instead.
        if (const auto it = table.properties.find("insert_format");
            it != table.properties.end() && it->second == "native") {
            unsupported(
                "connector='clickhouse' insert_format='native' writes typed columns: declare the "
                "table's columns, or format='json'");
        }
        return "clickhouse_sink";
    }
    if (connector == "s3") {
        // delivery_guarantee='exactly_once' selects the multipart-complete-on-commit
        // 2PC sink (one object per checkpoint, made visible atomically); else the
        // at-most-once rolling PutObject sink.
        return table.is_exactly_once() ? "s3_2pc_string_sink" : "s3_text_sink";
    }
    if (connector == "parquet") {
        return "parquet_string_sink";
    }
    if (is_object_store_parquet(connector)) {
        // delivery_guarantee='exactly_once' selects the 2PC sink (stages then atomically
        // promotes one file per checkpoint under <prefix>/committed); else the at-least-once
        // sink (a directory of part files).
        return table.is_exactly_once() ? connector + "_2pc_string_sink"
                                       : connector + "_string_sink";
    }
    if (connector == "redis") {
        return "redis_sink";
    }
    if (connector == "mysql") {
        return "mysql_sink";
    }
    if (connector == "postgres") {
        return "postgres_sink";
    }
    if (connector == "pubsub") {
        return "pubsub_sink";
    }
    unsupported("unsupported sink connector '" + connector + "' for table " + table.name);
}

// --- Channel::Row factory dispatch ---

// Describes how a Row-typed scan / sink lowers to one or more ops.
// 'bridge' is empty when the connector natively speaks the Row channel
// (file_json_source / file_json_sink). For string-backed connectors
// (kafka) we emit the native string-channel source / sink, then bridge
// to / from Row via json_string_to_row or row_to_json_string.
struct RowConnectorBinding {
    std::string source_or_sink_op;       // factory name for the connector op
    std::string source_or_sink_channel;  // out_channel of that op (string or row)
    std::string bridge_op;               // optional Map op converting between string and Row
    // Connector params the binding forces onto the op, merged AFTER build_params
    // (so they override / supply keys the channel selector stripped). E.g. the
    // clickhouse Row sink forces format=jsoneachrow because the SQL format='json'
    // channel selector is consumed+stripped before it reaches the sink factory.
    std::map<std::string, std::string> extra_params{};
};

// Private param key: a producer's typed output schema, parked on the op by
// compile_node and either promoted to `columnar_output` or erased by
// enable_columnar_output(). Underscore-prefixed so it cannot collide with a
// connector option, and never present in a finished spec.
constexpr const char* kOutputSchemaKey = "__output_schema";

// Convert a table's declared columns to the RowColumn list the
// schema-driven Row batcher (and its param serialiser) consume.
std::vector<RowColumn> row_columns_of(const TableDef& table) {
    std::vector<RowColumn> rc;
    rc.reserve(table.columns.size());
    for (const auto& c : table.columns) {
        rc.push_back(RowColumn{c.name, c.type});
    }
    return rc;
}

// The same, for an intermediate node's output schema rather than a declared
// table. Feeds the born-columnar output schema an operator builds its typed
// Arrow columns from.
std::vector<RowColumn> row_columns_of_schema(const arrow::Schema& schema) {
    std::vector<RowColumn> rc;
    rc.reserve(static_cast<std::size_t>(schema.num_fields()));
    for (int i = 0; i < schema.num_fields(); ++i) {
        rc.push_back(RowColumn{schema.field(i)->name(), schema.field(i)->type()});
    }
    return rc;
}

// A PostgreSQL logical-replication source table (connector='postgres',
// mode='cdc').
bool is_postgres_cdc_table(const TableDef& table) {
    const auto c = table.properties.find("connector");
    const auto m = table.properties.find("mode");
    return c != table.properties.end() && c->second == "postgres" && m != table.properties.end() &&
           m->second == "cdc";
}

// A MongoDB table (connector='mongodb'): as a source, a change stream read by one
// subtask; as a sink, the insert or upsert-by-key sink.
bool is_mongodb_table(const TableDef& table) {
    const auto c = table.properties.find("connector");
    return c != table.properties.end() && c->second == "mongodb";
}

// A connector='mongodb' table's options, for the way it is used: an option the
// connector does not read in that direction is refused rather than ignored, and
// the refusal lists the ones it reads.
void check_mongodb_options(const TableDef& table, bool as_source) {
    static const std::vector<std::string> kCommon = {"uri", "database", "collection"};
    static const std::vector<std::string> kSource = {"full_document", "max_await_ms"};
    static const std::vector<std::string> kSink = {
        "batch_records", "max_bytes", "linger_ms", "write_timeout_ms"};
    const auto& own = as_source ? kSource : kSink;
    const auto& other = as_source ? kSink : kSource;
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kCommon) || listed(own)) {
            continue;
        }
        if (key == "key_field" || key == "on_duplicate") {
            unsupported("table '" + table.name + "': connector='mongodb' takes no '" + key +
                        "' in SQL: the sink inserts, or under mode='upsert' replaces and "
                        "deletes by the table's single-column PRIMARY KEY");
        }
        if (key == "format" && value == "json") {
            continue;
        }
        if (listed(interpreted) && key != "format") {
            continue;
        }
        std::string accepted;
        for (const auto* list : {&kCommon, &own}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': connector='mongodb' " +
                    (as_source ? "source" : "sink") + " does not read option '" + key + "'" +
                    (listed(other)
                         ? std::string{" (it is a "} + (as_source ? "sink" : "source") + " option)"
                         : std::string{}) +
                    "; it reads " + accepted);
    }
    if (const auto u = table.properties.find("uri");
        u == table.properties.end() || u->second.empty()) {
        unsupported("table '" + table.name +
                    "': connector='mongodb' needs 'uri', the connection string (credentials and "
                    "TLS go in it; 'env://VAR' reads it from the worker's environment)");
    }
    if (!as_source) {
        for (const char* required : {"database", "collection"}) {
            if (const auto it = table.properties.find(required);
                it == table.properties.end() || it->second.empty()) {
                unsupported("table '" + table.name + "': a connector='mongodb' sink needs '" +
                            required + "'");
            }
        }
    }
}

// A connector='cassandra' sink table's options: an option the sink does not read
// is refused rather than ignored, and the refusal lists the ones it reads. The
// upsert sink (mode='upsert') also reads the buffer bounds; its key comes from
// the table's PRIMARY KEY, never from key_columns.
void check_cassandra_options(const TableDef& table, bool upsert) {
    static const std::vector<std::string> kCommon = {"contact_points",
                                                     "port",
                                                     "username",
                                                     "password",
                                                     "connect_timeout_ms",
                                                     "request_timeout_ms",
                                                     "consistency",
                                                     "keyspace",
                                                     "table",
                                                     "max_in_flight",
                                                     "max_in_flight_bytes"};
    static const std::vector<std::string> kUpsert = {"max_buffered_records", "max_buffered_bytes"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kCommon) || (upsert && listed(kUpsert))) {
            continue;
        }
        if (listed(kUpsert)) {
            unsupported("table '" + table.name + "': '" + key +
                        "' bounds the connector='cassandra' upsert sink's buffer, which only "
                        "mode='upsert' uses");
        }
        if (key == "key_columns") {
            unsupported("table '" + table.name +
                        "': connector='cassandra' takes no 'key_columns' in SQL: mode='upsert' "
                        "keys rows by the table's PRIMARY KEY, which must be the Cassandra "
                        "table's whole primary key");
        }
        if (key.starts_with("ssl") || key.starts_with("tls") ||
            key.find("cert") != std::string::npos || key.find("truststore") != std::string::npos ||
            key.find("keystore") != std::string::npos) {
            unsupported("table '" + table.name +
                        "': connector='cassandra' does not support TLS ('" + key +
                        "'): it connects in plain text, so reach the cluster over a "
                        "trusted network");
        }
        if (key == "format" && value == "json") {
            continue;
        }
        if (listed(interpreted) && key != "format") {
            continue;
        }
        std::string accepted;
        for (const auto* list : {&kCommon, &kUpsert}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': connector='cassandra' does not read option '" +
                    key + "'; it reads " + accepted + " (the last two with mode='upsert' only)");
    }
    for (const char* required : {"keyspace", "table"}) {
        if (const auto it = table.properties.find(required);
            it == table.properties.end() || it->second.empty()) {
            unsupported("table '" + table.name + "': a connector='cassandra' sink needs '" +
                        required + "'");
        }
    }
}

// A connector='mysql' sink table's options: an option the sinks do not read is
// refused rather than ignored, and the refusal lists the ones they read. The
// table may also be read, so the sources' options pass. mode='upsert' keys rows
// by the table's PRIMARY KEY and writes every column, so it takes neither
// key_columns, update_columns nor on_duplicate.
void check_postgres_sink_options(const TableDef& table, bool upsert) {
    static const std::vector<std::string> kSink = {"conninfo",
                                                   "table",
                                                   "columns",
                                                   "batch_records",
                                                   "max_bytes",
                                                   "max_record_bytes",
                                                   "max_statement_bytes",
                                                   "lock_wait_timeout_s",
                                                   "max_retries"};
    static const std::vector<std::string> kAppend = {
        "on_conflict", "conflict_columns", "update_columns", "linger_ms"};
    static const std::vector<std::string> kSources = {"query",
                                                      "batch_size",
                                                      "delim",
                                                      "declared_types",
                                                      "changelog_mode",
                                                      "connect_timeout_ms",
                                                      "create_slot",
                                                      "drop_slot_on_close",
                                                      "keep_rows",
                                                      "on_sub_millisecond",
                                                      "poll_interval_ms",
                                                      "publication_names",
                                                      "reconnect_timeout_ms",
                                                      "slot_name",
                                                      "snapshot_batch_rows",
                                                      "status_interval_ms",
                                                      "tables"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        if (listed(kAppend)) {
            if (!upsert) {
                continue;
            }
            unsupported("table '" + table.name + "': '" + key +
                        "' is not read with mode='upsert', which keys rows by the table's "
                        "PRIMARY KEY and writes every column of each row");
        }
        if (key == "key_columns" || key == "timestamp_columns") {
            unsupported("table '" + table.name + "': connector='postgres' takes no '" + key +
                        "' in SQL: " +
                        (key == "key_columns"
                             ? std::string{"mode='upsert' keys rows by the table's PRIMARY KEY"}
                             : std::string{"the planner names the TIMESTAMP columns itself"}));
        }
        std::string accepted;
        for (const auto* list : {&kSink, &kAppend}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name +
                    "': a connector='postgres' sink does not read option '" + key + "'; it reads " +
                    accepted + " (the last four without mode='upsert')");
    }
}

void check_redis_sink_options(const TableDef& table, bool upsert) {
    static const std::vector<std::string> kConnection = {"host",
                                                         "port",
                                                         "username",
                                                         "password",
                                                         "db",
                                                         "tls",
                                                         "tls_ca",
                                                         "tls_cert",
                                                         "tls_key",
                                                         "tls_sni",
                                                         "tls_verify",
                                                         "tls_verify_hostname"};
    static const std::vector<std::string> kSink = {
        "batch_records", "max_bytes", "max_record_bytes", "command_timeout_ms"};
    static const std::vector<std::string> kStream = {"maxlen", "approx_maxlen", "linger_ms"};
    static const std::vector<std::string> kUpsert = {"key_prefix"};
    // The source's options, and the stream and field the source and the
    // Streams sink share.
    static const std::vector<std::string> kSources = {"stream",
                                                      "field",
                                                      "group",
                                                      "consumer_prefix",
                                                      "count",
                                                      "block_ms",
                                                      "start_id",
                                                      "max_pending"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kConnection) || listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        if (listed(kStream)) {
            if (!upsert) {
                continue;
            }
            unsupported("table '" + table.name + "': '" + key +
                        "' is not read with mode='upsert', which writes one key per row and "
                        "appends to no stream");
        }
        if (listed(kUpsert)) {
            if (upsert) {
                continue;
            }
            unsupported("table '" + table.name + "': '" + key +
                        "' is read only with mode='upsert'; the Streams sink appends to "
                        "'stream'");
        }
        if (key == "key_columns") {
            unsupported("table '" + table.name +
                        "': connector='redis' takes no 'key_columns' in SQL: mode='upsert' keys "
                        "rows by the table's PRIMARY KEY");
        }
        std::string accepted;
        for (const auto* list : {&kConnection, &kSink, &kStream, &kUpsert}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': a connector='redis' sink does not read option '" +
                    key + "'; it reads stream, field, " + accepted +
                    " (maxlen, approx_maxlen and linger_ms without mode='upsert', key_prefix "
                    "with it)");
    }
}

void check_rabbitmq_sink_options(const TableDef& table) {
    static const std::vector<std::string> kConnection = {
        "host", "port", "vhost", "user", "password", "heartbeat_s", "connect_timeout_ms"};
    static const std::vector<std::string> kSink = {"exchange",
                                                   "routing_key",
                                                   "persistent",
                                                   "mandatory",
                                                   "content_type",
                                                   "confirm_timeout_ms",
                                                   "max_unconfirmed",
                                                   "max_record_bytes"};
    static const std::vector<std::string> kSources = {
        "queue", "consumer_tag", "declare_queue", "prefetch", "poll_timeout_ms", "batch_size"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kConnection) || listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        std::string accepted;
        for (const auto* list : {&kConnection, &kSink}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name +
                    "': a connector='rabbitmq' sink does not read option '" + key + "'; it reads " +
                    accepted);
    }
}

void check_nats_sink_options(const TableDef& table) {
    static const std::vector<std::string> kConnection = {"url",
                                                         "user",
                                                         "password",
                                                         "token",
                                                         "client_name",
                                                         "connect_timeout_ms",
                                                         "write_timeout_ms"};
    static const std::vector<std::string> kSink = {
        "subject", "max_pending", "max_pending_bytes", "publish_timeout_ms"};
    static const std::vector<std::string> kSources = {"stream",
                                                      "durable",
                                                      "batch",
                                                      "fetch_timeout_ms",
                                                      "ack_wait_s",
                                                      "max_lease_s",
                                                      "max_ack_pending"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kConnection) || listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        std::string accepted;
        for (const auto* list : {&kConnection, &kSink}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': a connector='nats' sink does not read option '" +
                    key + "'; it reads " + accepted);
    }
}

void check_pulsar_sink_options(const TableDef& table) {
    static const std::vector<std::string> kConnection = {
        "service_url", "token", "operation_timeout_s", "tls_ca", "tls_verify_hostname"};
    static const std::vector<std::string> kSink = {
        "topic", "batching", "send_timeout_ms", "max_pending", "max_pending_bytes"};
    static const std::vector<std::string> kSources = {"subscription",
                                                      "subscription_type",
                                                      "receiver_queue_size",
                                                      "receive_timeout_ms",
                                                      "batch_size",
                                                      "subscribe_timeout_ms"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kConnection) || listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        std::string accepted;
        for (const auto* list : {&kConnection, &kSink}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': a connector='pulsar' sink does not read option '" +
                    key + "'; it reads " + accepted);
    }
}

void check_pubsub_sink_options(const TableDef& table) {
    static const std::vector<std::string> kConnection = {"project",
                                                         "endpoint",
                                                         "auth_token",
                                                         "auth_token_file",
                                                         "headers",
                                                         "verify_tls",
                                                         "connect_timeout_ms",
                                                         "request_timeout_ms"};
    static const std::vector<std::string> kSink = {
        "topic", "batch_records", "batch_bytes", "max_retries", "dlq", "linger_ms"};
    static const std::vector<std::string> kSources = {"subscription",
                                                      "max_messages",
                                                      "return_immediately",
                                                      "poll_interval_ms",
                                                      "retry_base_backoff_ms",
                                                      "ack_deadline_s",
                                                      "max_lease_s",
                                                      "max_outstanding",
                                                      "on_decode_error"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kConnection) || listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        std::string accepted;
        for (const auto* list : {&kConnection, &kSink}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': a connector='pubsub' sink does not read option '" +
                    key + "'; it reads " + accepted);
    }
}

void check_http_sink_options(const TableDef& table) {
    static const std::vector<std::string> kSink = {"url",
                                                   "path",
                                                   "bulk_format",
                                                   "content_type",
                                                   "headers",
                                                   "verify_tls",
                                                   "connect_timeout_ms",
                                                   "request_timeout_ms",
                                                   "batch_records",
                                                   "batch_bytes",
                                                   "max_retries",
                                                   "dlq",
                                                   "linger_ms"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kSink) || listed(interpreted)) {
            continue;
        }
        std::string accepted;
        for (const auto& o : kSink) {
            accepted += (accepted.empty() ? "" : ", ") + o;
        }
        unsupported("table '" + table.name + "': a connector='http' sink does not read option '" +
                    key + "'; it reads " + accepted);
    }
}

void check_mysql_sink_options(const TableDef& table, bool upsert) {
    static const std::vector<std::string> kConnection = {"host",
                                                         "port",
                                                         "user",
                                                         "password",
                                                         "database",
                                                         "ssl",
                                                         "ssl_ca",
                                                         "ssl_cert",
                                                         "ssl_key",
                                                         "ssl_verify"};
    static const std::vector<std::string> kSink = {"table",
                                                   "columns",
                                                   "batch_records",
                                                   "max_bytes",
                                                   "max_record_bytes",
                                                   "max_statement_bytes",
                                                   "lock_wait_timeout_s",
                                                   "max_retries"};
    static const std::vector<std::string> kAppend = {"on_duplicate", "update_columns", "linger_ms"};
    static const std::vector<std::string> kSources = {"cursor_column",
                                                      "id_column",
                                                      "initial_cursor",
                                                      "batch_size",
                                                      "poll_ms",
                                                      "jitter_frac",
                                                      "bounded",
                                                      "server_id",
                                                      "tables",
                                                      "start_file",
                                                      "start_pos",
                                                      "initial_snapshot",
                                                      "snapshot_lock",
                                                      "snapshot_lock_wait_s",
                                                      "heartbeat_ms"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        (void)value;
        const auto listed = [&key](const std::vector<std::string>& v) {
            return std::find(v.begin(), v.end(), key) != v.end();
        };
        if (listed(kConnection) || listed(kSink) || listed(kSources) || listed(interpreted)) {
            continue;
        }
        if (listed(kAppend)) {
            if (!upsert) {
                continue;
            }
            unsupported("table '" + table.name + "': '" + key +
                        "' is not read with mode='upsert', which keys rows by the table's "
                        "PRIMARY KEY and writes every column of each row");
        }
        if (key == "key_columns" || key == "timestamp_columns") {
            unsupported("table '" + table.name + "': connector='mysql' takes no '" + key +
                        "' in SQL: " +
                        (key == "key_columns"
                             ? std::string{"mode='upsert' keys rows by the table's PRIMARY KEY"}
                             : std::string{"the planner names the TIMESTAMP columns itself"}));
        }
        std::string accepted;
        for (const auto* list : {&kConnection, &kSink, &kAppend}) {
            for (const auto& o : *list) {
                accepted += (accepted.empty() ? "" : ", ") + o;
            }
        }
        unsupported("table '" + table.name + "': a connector='mysql' sink does not read option '" +
                    key + "'; it reads " + accepted + " (the last three without mode='upsert')");
    }
}

// A connector='influxdb' sink table's options: an option the sink does not read
// is refused rather than ignored, and the refusal lists the ones it reads.
void check_influxdb_options(const TableDef& table) {
    static const std::vector<std::string> kOptions = {"url",
                                                      "org",
                                                      "bucket",
                                                      "token",
                                                      "measurement",
                                                      "tags",
                                                      "timestamp_field",
                                                      "precision",
                                                      "number_fields",
                                                      "headers",
                                                      "verify_tls",
                                                      "connect_timeout_ms",
                                                      "request_timeout_ms",
                                                      "batch_records",
                                                      "batch_bytes",
                                                      "max_retries",
                                                      "dlq",
                                                      "linger_ms"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        if (std::find(kOptions.begin(), kOptions.end(), key) != kOptions.end()) {
            continue;
        }
        if (key == "format" && value == "json") {
            continue;
        }
        if (std::find(interpreted.begin(), interpreted.end(), key) != interpreted.end() &&
            key != "format") {
            continue;
        }
        std::string accepted;
        for (const auto& o : kOptions) {
            accepted += (accepted.empty() ? "" : ", ") + o;
        }
        unsupported("table '" + table.name + "': connector='influxdb' does not read option '" +
                    key + "'; it reads " + accepted);
    }
}

// A connector='prometheus' sink table's options: an option the sink does not
// read is refused rather than ignored, and the refusal lists the ones it reads.
void check_prometheus_options(const TableDef& table) {
    static const std::vector<std::string> kOptions = {"url",
                                                      "job",
                                                      "grouping",
                                                      "metric_name",
                                                      "value_field",
                                                      "help",
                                                      "headers",
                                                      "verify_tls",
                                                      "push_series",
                                                      "batch_records",
                                                      "max_series",
                                                      "batch_bytes",
                                                      "max_sample_bytes",
                                                      "max_retries",
                                                      "linger_ms",
                                                      "connect_timeout_ms",
                                                      "request_timeout_ms",
                                                      "dlq"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        if (std::find(kOptions.begin(), kOptions.end(), key) != kOptions.end()) {
            continue;
        }
        if (key == "format" && value == "json") {
            continue;
        }
        if (std::find(interpreted.begin(), interpreted.end(), key) != interpreted.end() &&
            key != "format") {
            continue;
        }
        std::string accepted;
        for (const auto& o : kOptions) {
            accepted += (accepted.empty() ? "" : ", ") + o;
        }
        unsupported("table '" + table.name + "': connector='prometheus' does not read option '" +
                    key + "'; it reads " + accepted);
    }
}

// A connector='splunk_hec' (or 'splunk') sink table's options: an option the
// sink does not read is refused rather than ignored, the refusal listing the
// ones it reads, and url and token are required.
void check_splunk_options(const TableDef& table, const std::string& connector) {
    static const std::vector<std::string> kOptions = {"url",
                                                      "token",
                                                      "path",
                                                      "sourcetype",
                                                      "source",
                                                      "host",
                                                      "index",
                                                      "headers",
                                                      "verify_tls",
                                                      "batch_records",
                                                      "batch_bytes",
                                                      "max_retries",
                                                      "linger_ms",
                                                      "connect_timeout_ms",
                                                      "request_timeout_ms",
                                                      "ack",
                                                      "max_pending_acks",
                                                      "ack_poll_ms",
                                                      "ack_timeout_ms",
                                                      "dlq"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        if (std::find(kOptions.begin(), kOptions.end(), key) != kOptions.end()) {
            continue;
        }
        if (key == "format" && value == "json") {
            continue;
        }
        if (std::find(interpreted.begin(), interpreted.end(), key) != interpreted.end() &&
            key != "format") {
            continue;
        }
        std::string accepted;
        for (const auto& o : kOptions) {
            accepted += (accepted.empty() ? "" : ", ") + o;
        }
        unsupported("table '" + table.name + "': connector='" + connector +
                    "' does not read option '" + key + "'; it reads " + accepted);
    }
    for (const char* required : {"url", "token"}) {
        if (const auto it = table.properties.find(required);
            it == table.properties.end() || it->second.empty()) {
            unsupported("table '" + table.name + "': a connector='" + connector + "' sink needs '" +
                        required + "'");
        }
    }
}

// A connector='kinesis' sink table's options: an option the sink does not read
// is refused rather than ignored (a misspelt partition_key would otherwise route
// every row by a counter), the refusal listing the ones it reads, and stream is
// required.
void check_kinesis_sink_options(const TableDef& table) {
    static const std::vector<std::string> kOptions = {"stream",
                                                      "partition_key",
                                                      "region",
                                                      "endpoint_override",
                                                      "batch_records",
                                                      "max_record_bytes",
                                                      "max_request_bytes",
                                                      "max_retries",
                                                      "retry_timeout_ms",
                                                      "linger_ms",
                                                      "connect_timeout_ms",
                                                      "request_timeout_ms",
                                                      "dlq"};
    const auto& interpreted = interpreted_table_options();
    for (const auto& [key, value] : table.properties) {
        if (std::find(kOptions.begin(), kOptions.end(), key) != kOptions.end()) {
            continue;
        }
        if (key == "format" && value == "json") {
            continue;
        }
        if (std::find(interpreted.begin(), interpreted.end(), key) != interpreted.end() &&
            key != "format") {
            continue;
        }
        std::string accepted;
        for (const auto& o : kOptions) {
            accepted += (accepted.empty() ? "" : ", ") + o;
        }
        unsupported("table '" + table.name +
                    "': a connector='kinesis' sink does not read option '" + key + "'; it reads " +
                    accepted);
    }
    if (const auto it = table.properties.find("stream");
        it == table.properties.end() || it->second.empty()) {
        unsupported("table '" + table.name + "': a connector='kinesis' sink needs 'stream'");
    }
}

// A CDC table declared keep_rows='true': the plan keeps the latest row of every
// key behind its source.
bool keeps_rows(const TableDef& table) {
    const auto k = table.properties.find("keep_rows");
    return k != table.properties.end() && k->second == "true";
}

// The base op id an input reference names ("id", "id.N" or "id::tag").
std::string input_base_id(const std::string& ref) {
    if (const auto colons = ref.find("::"); colons != std::string::npos) {
        return ref.substr(0, colons);
    }
    const auto dot = ref.rfind('.');
    if (dot != std::string::npos && dot + 1 < ref.size() &&
        std::all_of(ref.begin() + static_cast<std::ptrdiff_t>(dot) + 1, ref.end(), [](char c) {
            return c >= '0' && c <= '9';
        })) {
        return ref.substr(0, dot);
    }
    return ref;
}

// A keep_rows stage in upsert mode may pass on a delete of a key it holds no
// row for (a row an earlier run may have written to the sink) only when every
// operator between it and the sink passes rows through or applies them by key.
// A consumer that retracts - a grouping, a join - never counted that row, and
// a retraction of it would be wrong, so there the stage drops such deletes.
// Removes the ops in `dropped` and points every input that named one of them
// at what `rewire` maps it to.
void drop_and_rewire(cluster::JobGraphSpec& spec,
                     const std::set<std::string>& dropped,
                     const std::map<std::string, std::string>& rewire) {
    if (rewire.empty()) {
        return;
    }
    std::vector<cluster::OperatorSpec> kept;
    kept.reserve(spec.ops.size());
    for (auto& op : spec.ops) {
        if (dropped.count(op.id) != 0) {
            continue;
        }
        for (auto& in : op.inputs) {
            if (const auto it = rewire.find(in); it != rewire.end()) {
                in = it->second;
            }
        }
        kept.push_back(std::move(op));
    }
    spec.ops = std::move(kept);
}

// CDC tables that name the same server and replication slot share one source:
// a slot has one reader. The fused source captures every table (`tables`, one
// entry per PostgreSQL table) and routes each row to its table's branch with
// the postgres_cdc_table selector; each table's JSON bridge consumes
// "<source>.<index>". The options that belong to the slot must agree.
void fuse_cdc_sources(cluster::JobGraphSpec& spec) {
    const auto param = [](const cluster::OperatorSpec& op, const std::string& key) {
        const auto it = op.params.find(key);
        return it == op.params.end() ? std::string{} : it->second;
    };
    std::map<std::pair<std::string, std::string>, std::vector<std::size_t>> groups;
    for (std::size_t i = 0; i < spec.ops.size(); ++i) {
        const auto& op = spec.ops[i];
        if (op.type == "postgres_cdc_source" && !param(op, "changelog_mode").empty()) {
            groups[{param(op, "conninfo"), param(op, "slot_name")}].push_back(i);
        }
    }
    static const std::vector<std::string> kSlotOptions = {"publication_names",
                                                          "plugin",
                                                          "snapshot_mode",
                                                          "create_slot",
                                                          "drop_slot_on_close",
                                                          "on_decode_error",
                                                          "snapshot_batch_rows",
                                                          "poll_interval_ms",
                                                          "status_interval_ms",
                                                          "connect_timeout_ms",
                                                          "reconnect_timeout_ms"};
    static const std::vector<std::string> kTableOptions = {"table",
                                                           "primary_key",
                                                           "declared_types",
                                                           "changelog_mode",
                                                           "keep_rows",
                                                           "on_sub_millisecond"};
    std::set<std::string> fused_away;
    std::map<std::string, std::string> rewire;  // op id -> what its consumers read now
    for (const auto& [key, members] : groups) {
        if (members.size() < 2) {
            continue;
        }
        const auto& base = spec.ops[members.front()];
        for (const auto i : members) {
            for (const auto& o : kSlotOptions) {
                if (param(spec.ops[i], o) != param(base, o)) {
                    throw TranslationError(
                        "tables " + param(base, "table") + " and " + param(spec.ops[i], "table") +
                            " share replication slot " + key.second +
                            " and so one source, and must agree on " + o + " ('" + param(base, o) +
                            "' and '" + param(spec.ops[i], o) + "')",
                        -1);
                }
            }
        }
        // One entry per PostgreSQL table; two SQL tables over the same one
        // share its entry when they declare it alike.
        clink::config::JsonArray entries;
        std::map<std::string, std::size_t> index_of_table;
        std::map<std::string, std::string> entry_text;
        std::vector<std::size_t> index(members.size());
        for (std::size_t m = 0; m < members.size(); ++m) {
            const auto& op = spec.ops[members[m]];
            clink::config::JsonObject entry;
            for (const auto& o : kTableOptions) {
                if (const auto v = param(op, o); !v.empty()) {
                    entry[o] = clink::config::JsonValue{v};
                }
            }
            const std::string table = param(op, "table");
            const std::string text = clink::config::JsonValue{entry}.serialize(0);
            if (const auto it = index_of_table.find(table); it != index_of_table.end()) {
                if (entry_text[table] != text) {
                    throw TranslationError("PostgreSQL table " + table +
                                               " is declared twice on replication slot " +
                                               key.second +
                                               ", with different columns or options; one source "
                                               "captures it for both, so declare it alike",
                                           -1);
                }
                index[m] = it->second;
                continue;
            }
            index[m] = entries.size();
            index_of_table[table] = entries.size();
            entry_text[table] = text;
            entries.emplace_back(std::move(entry));
        }
        if (entries.size() == 1) {
            // One table read twice: the one source feeds both.
            for (std::size_t m = 1; m < members.size(); ++m) {
                rewire[spec.ops[members[m]].id] = base.id;
                fused_away.insert(spec.ops[members[m]].id);
            }
            continue;
        }
        auto& fused = spec.ops[members.front()];
        for (const auto& o : kTableOptions) {
            fused.params.erase(o);
        }
        for (const char* o : {"schema_columns", "decimal_columns", "projected_columns"}) {
            fused.params.erase(o);
        }
        fused.params["tables"] = clink::config::JsonValue{std::move(entries)}.serialize(0);
        fused.params["selector_fn"] = "postgres_cdc_table";
        for (std::size_t m = 0; m < members.size(); ++m) {
            rewire[spec.ops[members[m]].id] = fused.id + "." + std::to_string(index[m]);
            if (m > 0) {
                fused_away.insert(spec.ops[members[m]].id);
            }
        }
    }
    drop_and_rewire(spec, fused_away, rewire);
}

// Tables declared shared_reader='true' are read once per job. Every scan of
// one such table in a job - each statement of a statement set that reads it,
// or a query that reads it twice - compiles to a source op that differs from
// the others only in its projection hint, which a Kafka source cannot act on
// (each scan's JSON bridge keeps its own). So the first op feeds the consumers
// of all of them: the statements read one stream, cut at the same checkpoint
// barriers, and the topic is fetched once. It also ties the statements' pace
// together, since a slow sink holds the shared reader back for every
// statement; that is why a table asks for it rather than getting it by
// default.
void share_readers(cluster::JobGraphSpec& spec) {
    std::map<std::string, std::vector<std::size_t>> groups;
    for (std::size_t i = 0; i < spec.ops.size(); ++i) {
        const auto& op = spec.ops[i];
        const auto it = op.params.find("shared_reader");
        if (!op.inputs.empty() || it == op.params.end() || it->second != "true") {
            continue;
        }
        std::string key =
            op.type + '\n' + op.out_channel + '\n' + std::to_string(op.parallelism) + '\n';
        for (const auto& [k, v] : op.params) {
            if (k != "projected_columns") {
                key += k + '=' + v + '\n';
            }
        }
        groups[key].push_back(i);
    }
    std::set<std::string> shared_away;
    std::map<std::string, std::string> rewire;
    for (const auto& [key, members] : groups) {
        if (members.size() < 2) {
            continue;
        }
        auto& reader = spec.ops[members.front()];
        reader.params.erase("projected_columns");
        for (std::size_t m = 1; m < members.size(); ++m) {
            rewire[spec.ops[members[m]].id] = reader.id;
            shared_away.insert(spec.ops[members[m]].id);
        }
    }
    drop_and_rewire(spec, shared_away, rewire);
}

void decide_cdc_unheld_deletes(cluster::JobGraphSpec& spec) {
    std::map<std::string, std::vector<const cluster::OperatorSpec*>> consumers;
    for (const auto& op : spec.ops) {
        for (const auto& in : op.inputs) {
            consumers[input_base_id(in)].push_back(&op);
        }
    }
    static const std::set<std::string> kPassThrough = {"filter_row_predicate",
                                                       "project_row",
                                                       "assign_timestamps_row",
                                                       "identity_row",
                                                       "row_bind_columns",
                                                       "row_compute_key",
                                                       "row_to_json_string"};
    for (auto& op : spec.ops) {
        if (op.type != "cdc_keep_rows_row" || op.params["changelog_mode"] != "upsert") {
            continue;
        }
        bool by_key = true;
        std::vector<std::string> frontier{op.id};
        std::set<std::string> seen;
        while (!frontier.empty() && by_key) {
            const std::string id = frontier.back();
            frontier.pop_back();
            for (const auto* c : consumers[id]) {
                if (!seen.insert(c->id).second || consumers[c->id].empty()) {
                    continue;  // visited, or the sink
                }
                if (kPassThrough.count(c->type) == 0) {
                    by_key = false;
                    break;
                }
                frontier.push_back(c->id);
            }
        }
        op.params["unheld_deletes"] = by_key ? "emit" : "drop";
    }
}

RowConnectorBinding row_source_binding_for(const TableDef& table) {
    const auto& connector = require_property(table, "connector");
    require_kafka_for_registry_format(table, connector);
    if (connector == "file" || connector == "filesystem") {
        return RowConnectorBinding{"file_json_source", kChannelRow, {}};
    }
    if (connector == "queryable_state") {
        // State-as-table: a bounded snapshot of another job's live
        // queryable state, read over the coordinator's HTTP scan route.
        return RowConnectorBinding{"queryable_state_row_source", kChannelRow, {}};
    }
    if (connector == "kafka") {
        // The columnar JSON bridge is the DEFAULT for a declared kafka
        // schema: it attaches a typed Arrow sidecar at decode so the
        // downstream columnar fast paths fire on the common Kafka path.
        // This is safe to default because the bridge refuses incapable
        // schemas at construction and falls back to the byte-identical
        // row decode per batch on unfaithful data, with an adaptive
        // damper so a systematically unfaithful stream does not pay a
        // double parse (see JsonStringToRowColumnarOperator).
        // columnar_decode='false' opts a table out entirely.
        const auto it = table.properties.find("columnar_decode");
        const bool row_form =
            it != table.properties.end() && (it->second == "false" || it->second == "0");
        RowConnectorBinding binding{
            "kafka_source_string",
            kChannelString,
            row_form ? "json_string_to_row" : "json_string_to_row_columnar"};
        // A registry-framed table keeps the same JSON bridge: the connector
        // decodes each message to JSON text first. The format itself rides
        // as a forced param because build_params strips it.
        if (const auto fmt = registry_format_of(table)) {
            binding.extra_params["format"] = *fmt;
        }
        return binding;
    }
    if (connector == "rabbitmq") {
        // RabbitMQ / AMQP source: each message body is a JSON object string (string
        // channel) bridged to Row. At-least-once (manual ack at the checkpoint barrier).
        return RowConnectorBinding{"rabbitmq_source_string", kChannelString, "json_string_to_row"};
    }
    if (connector == "websocket") {
        // WebSocket push feed: each text message is a JSON object string
        // (string channel) bridged to Row. At-most-once across restarts (an
        // ephemeral push stream has no offset to replay). The columnar JSON
        // bridge is the default exactly as on the kafka arm - a live feed's
        // declared schema rides the columnar decode; columnar_decode='false'
        // opts a table out.
        const auto it = table.properties.find("columnar_decode");
        const bool row_form =
            it != table.properties.end() && (it->second == "false" || it->second == "0");
        return RowConnectorBinding{"websocket_source_string",
                                   kChannelString,
                                   row_form ? "json_string_to_row" : "json_string_to_row_columnar"};
    }
    if (connector == "nats") {
        // NATS JetStream source: each message body is a JSON object string (string channel)
        // bridged to Row. At-least-once (durable pull consumer, ack at the checkpoint barrier).
        return RowConnectorBinding{"nats_source_string", kChannelString, "json_string_to_row"};
    }
    if (connector == "pulsar") {
        // Apache Pulsar source: each message body is a JSON object string (string channel)
        // bridged to Row. At-least-once (Shared subscription, ack at the checkpoint barrier).
        return RowConnectorBinding{"pulsar_source_string", kChannelString, "json_string_to_row"};
    }
    if (connector == "parquet") {
        // Typed-columnar Parquet: each declared column is its own Arrow
        // column. The Row batcher is built from the schema_columns param.
        return RowConnectorBinding{"parquet_row_source", kChannelRow, {}};
    }
    if (is_object_store_parquet(connector)) {
        // Typed-columnar Parquet on an object store or WebHDFS, read as
        // connector='parquet' reads a local file: each declared column is its
        // own Arrow column, resolved by name from the schema_columns param.
        return RowConnectorBinding{connector + "_row_source", kChannelRow, {}};
    }
    if (connector == "iceberg") {
        // Apache Iceberg snapshot scan (bounded): catalog-resolved table,
        // typed-columnar data-file reads with column pruning.
        return RowConnectorBinding{"iceberg_row_source", kChannelRow, {}};
    }
    if (connector == "nexmark") {
        // Synthetic Nexmark event generator (benchmark). The factory is
        // registered out-of-tree by the Nexmark harness; here we only map the
        // connector name to the Row-channel source op the planner emits.
        return RowConnectorBinding{"nexmark_source", kChannelRow, {}};
    }
    if (connector == "kinesis") {
        // Kinesis Data Streams source: each record's Data is a JSON object string
        // (string channel), bridged to Row. At-least-once (per-shard sequence
        // number checkpoint).
        return RowConnectorBinding{"kinesis_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "http_poll") {
        // HTTP polling source: GET a JSON endpoint on an interval, each array
        // element is a JSON object string (string channel) bridged to Row.
        // At-least-once (cursor checkpoint).
        return RowConnectorBinding{"http_poll_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "pubsub") {
        // Google Cloud Pub/Sub source (REST Pull): each message's base64-decoded
        // data is a JSON object string (string channel) bridged to Row.
        // At-least-once (acknowledged at checkpoint completion; the server
        // delivers again what was not acknowledged).
        return RowConnectorBinding{"pubsub_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "redis") {
        // Redis Streams source (XREADGROUP consumer group): each entry is a JSON
        // object string (string channel) bridged to Row. At-least-once (PEL
        // replay + XACK at checkpoint completion).
        return RowConnectorBinding{"redis_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "mysql") {
        // MySQL source on the Row path. mode='cdc': binlog CDC change events as
        // flat JSON (changed columns + __op/__table/__lsn/__xid) bridged to Row.
        // Otherwise: an incremental cursor source (SELECT WHERE cursor_col >
        // <cursor>). Both at-least-once.
        auto it = table.properties.find("mode");
        if (it != table.properties.end() && it->second == "cdc") {
            return RowConnectorBinding{"mysql_cdc_source", kChannelString, "json_string_to_row"};
        }
        return RowConnectorBinding{"mysql_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "clickhouse") {
        // ClickHouse source (M2): SELECT rows as JSON objects keyed by column name
        // (string channel) bridged to Row. Bounded query (no cursor checkpoint).
        return RowConnectorBinding{"clickhouse_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "postgres") {
        // Postgres source on the Row path. mode='cdc' (M5): logical-replication
        // change events as flat JSON objects (changed columns + __op/__table/__lsn
        // metadata) bridged to Row. Otherwise (M3): a plain SELECT cursor source,
        // each row a JSON object keyed by column name.
        auto it = table.properties.find("mode");
        if (it != table.properties.end() && it->second == "cdc") {
            return RowConnectorBinding{"postgres_cdc_source", kChannelString, "json_string_to_row"};
        }
        return RowConnectorBinding{"postgres_source", kChannelString, "json_string_to_row"};
    }
    if (connector == "mongodb") {
        // MongoDB change stream: each insert, update, replace and delete is one
        // appended row of the declared columns, converted strictly from the
        // event's BSON (sql_row.hpp in the connector). There is no changelog
        // form: the source does not ask for an update's before-image, so there
        // is none to retract. At-least-once (resume-token checkpoint).
        check_mongodb_options(table, /*as_source=*/true);
        if (table.mode() != "append") {
            unsupported("table '" + table.name +
                        "': a connector='mongodb' source appends one row per change event, with "
                        "its kind in __op; mode='" +
                        table.mode() + "' does not apply to it");
        }
        return RowConnectorBinding{"mongo_cdc_source", kChannelString, "json_string_to_row"};
    }
    unsupported(
        "format='json' source requires connector='file', 'queryable_state', 'kafka', "
        "'rabbitmq', 'websocket', 'nats', 'pulsar', 'parquet', 's3_parquet', 'gcs_parquet', "
        "'azure_parquet', 'webhdfs_parquet', 'iceberg', 'nexmark', 'kinesis', 'http_poll', "
        "'pubsub', 'redis', 'mysql', 'clickhouse', 'postgres' or 'mongodb' (got '" +
        connector + "')");
}

// `name:TYPE;name:TYPE` over the table's declared columns, each TYPE spelt by
// arrow_to_sql_type_string. schema_columns collapses TIMESTAMP, DATE, SMALLINT
// and the nested types to `str`, so a sink that builds typed columns needs
// this to tell them apart. Names never contain ':' or ';' (the schema_columns
// rule), so the join is unambiguous.
std::string render_sql_column_types(const TableDef& table) {
    std::string out;
    for (const auto& c : table.columns) {
        if (!out.empty())
            out += ';';
        out += c.name + ':' + arrow_to_sql_type_string(*c.type);
    }
    return out;
}

// The TIMESTAMP columns of a table a JSON SQL sink (PostgreSQL, MySQL) writes,
// as that sink's timestamp_columns param. The Row path carries a TIMESTAMP as
// epoch milliseconds, which a timestamp column refuses as an integer; the sink
// writes a column named here as a timestamp literal instead.
std::map<std::string, std::string> timestamp_columns_param(const TableDef& table) {
    std::string csv;
    for (const auto& c : table.columns) {
        if (c.type && c.type->id() == arrow::Type::TIMESTAMP) {
            const bool zoned =
                !static_cast<const arrow::TimestampType&>(*c.type).timezone().empty();
            csv += (csv.empty() ? "" : ",") + c.name + (zoned ? ":tstz" : ":ts");
        }
    }
    if (csv.empty()) {
        return {};
    }
    return {{"timestamp_columns", csv}};
}

RowConnectorBinding row_sink_binding_for(const TableDef& table) {
    const auto& connector = require_property(table, "connector");
    require_kafka_for_registry_format(table, connector);
    const bool upsert = table.is_upsert();
    const bool exactly_once = table.is_exactly_once();
    if (connector == "file" || connector == "filesystem") {
        // A partition_by WITH-option routes to the partitioning sink (one file
        // per distinct partition-key value). It is append-only, so reject a
        // combination with upsert / exactly-once rather than silently ignoring
        // those modes.
        if (table.properties.find("partition_by") != table.properties.end()) {
            // A full-refresh materialized-view backing (write_mode=overwrite) writes a
            // partitioned set atomically (one file per partition, whole-set swap).
            const auto wm = table.properties.find("write_mode");
            if (wm != table.properties.end() && wm->second == "overwrite") {
                return RowConnectorBinding{"partition_overwrite_sink", kChannelRow, {}};
            }
            if (upsert || exactly_once) {
                unsupported(
                    "connector='file' partition_by is append-only and cannot be combined "
                    "with mode='upsert' or exactly-once delivery");
            }
            return RowConnectorBinding{"partition_file_sink", kChannelRow, {}};
        }
        if (exactly_once) {
            // 2PC + upsert is rejected at bind time, so we know
            // we're routing an append stream into the 2PC sink.
            return RowConnectorBinding{"file_2pc_sink_row", kChannelRow, {}};
        }
        return RowConnectorBinding{
            upsert ? "file_json_upsert_sink" : "file_json_sink", kChannelRow, {}};
    }
    if (connector == "kafka") {
        // Every Kafka sink variant takes the row_to_json_string bridge; with a
        // registry-framed format the sink then encodes that JSON (Avro,
        // Protobuf or JSON Schema, framed with the registry id) as the last
        // step before the producer. The format is forced back onto the sink
        // op because build_params strips it.
        std::map<std::string, std::string> extra;
        if (const auto fmt = registry_format_of(table)) {
            extra["format"] = *fmt;
        }
        if (exactly_once) {
            // Row -> row_to_json_string -> kafka_2pc_sink_string.
            // The transactional producer wraps each barrier-bounded
            // run of records in a librdkafka transaction.
            return RowConnectorBinding{
                "kafka_2pc_sink_string", kChannelString, "row_to_json_string", extra};
        }
        if (upsert) {
            // Row -> row_to_json_string -> kafka_upsert_sink_string
            // (the sink parses the row JSON to extract the PK and
            // tomb-stones on __row_kind=delete).
            return RowConnectorBinding{
                "kafka_upsert_sink_string", kChannelString, "row_to_json_string", extra};
        }
        return RowConnectorBinding{
            "kafka_sink_string", kChannelString, "row_to_json_string", extra};
    }
    if (connector == "rabbitmq") {
        // RabbitMQ / AMQP sink. Each row -> JSON object string -> basic.publish (persistent +
        // publisher confirms). At-least-once; RabbitMQ has no producer dedup key, so
        // exactly-once and upsert are not supported.
        if (exactly_once) {
            unsupported(
                "connector='rabbitmq' sink is at-least-once (publisher confirms; no producer "
                "dedup key); exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='rabbitmq' sink does not support mode='upsert'");
        }
        check_rabbitmq_sink_options(table);
        return RowConnectorBinding{"rabbitmq_sink_string", kChannelString, "row_to_json_string"};
    }
    if (connector == "nats") {
        // NATS JetStream sink. Each row -> JSON object string -> async publish (acks awaited at
        // each barrier). At-least-once; no producer dedup key set, so exactly-once and upsert
        // are not supported.
        if (exactly_once) {
            unsupported(
                "connector='nats' sink is at-least-once (publisher acks; no producer dedup key); "
                "exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='nats' sink does not support mode='upsert'");
        }
        check_nats_sink_options(table);
        return RowConnectorBinding{"nats_sink_string", kChannelString, "row_to_json_string"};
    }
    if (connector == "pulsar") {
        // Apache Pulsar sink. Each row -> JSON object string -> async publish (acks awaited at
        // each barrier). At-least-once; no producer dedup wired, so exactly-once and upsert are
        // not supported.
        if (exactly_once) {
            unsupported(
                "connector='pulsar' sink is at-least-once (publisher acks; producer dedup not "
                "wired); exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='pulsar' sink does not support mode='upsert'");
        }
        check_pulsar_sink_options(table);
        return RowConnectorBinding{"pulsar_sink_string", kChannelString, "row_to_json_string"};
    }
    if (connector == "cassandra") {
        // Cassandra / ScyllaDB sink. Each row -> JSON object string -> INSERT ... JSON ?. At-least-
        // once; a CQL INSERT is an upsert keyed by the primary key, so replay is idempotent for a
        // stable PK. The plain sink writes inserts only: a retracting query needs mode='upsert',
        // and changelog='true' (rows written verbatim with their __row_kind) is refused, since
        // the marker is no column of the table. Exactly-once is not supported.
        check_cassandra_options(table, upsert);
        if (exactly_once) {
            unsupported(
                "connector='cassandra' sink is at-least-once (idempotent for a stable primary "
                "key); exactly-once delivery is not supported");
        }
        if (const auto cl = table.properties.find("changelog");
            cl != table.properties.end() && cl->second == "true") {
            unsupported(
                "connector='cassandra' sink does not support changelog='true': declare the "
                "table's PRIMARY KEY and mode='upsert' to apply deletes by key");
        }
        if (upsert) {
            // Changelog-aware upsert: maintain the table by PRIMARY KEY (INSERT
            // JSON - a CQL upsert - for insert/update_after, DELETE by key for
            // delete/update_before). Effectively-once on the sink table for a
            // stable PK. The binder has already checked a PRIMARY KEY; the sink
            // checks at open that it is the Cassandra table's whole key.
            std::string keys;
            for (std::size_t i = 0; i < table.primary_key.size(); ++i) {
                keys += (i ? "," : "") + table.primary_key[i];
            }
            return RowConnectorBinding{"cassandra_upsert_sink_string",
                                       kChannelString,
                                       "row_to_json_string",
                                       {{"key_columns", keys}}};
        }
        return RowConnectorBinding{"cassandra_sink_string", kChannelString, "row_to_json_string"};
    }
    if (connector == "mongodb") {
        // MongoDB sinks: each row -> JSON object string (non-finite doubles in
        // the tagged form) -> the declared columns as typed BSON. Append inserts
        // (at-least-once); mode='upsert' replaces by the single-column PRIMARY
        // KEY and deletes on a delete row (effectively once on the key, under
        // the conditions on the connector page). Refused here as well as at
        // bind time, because a materialised view's backing table is not bound.
        check_mongodb_options(table, /*as_source=*/false);
        if (exactly_once) {
            unsupported(
                "connector='mongodb' sink is at-least-once, or with mode='upsert' effectively "
                "once on its key; exactly-once delivery is not supported");
        }
        if (const auto cl = table.properties.find("changelog");
            cl != table.properties.end() && cl->second == "true") {
            unsupported(
                "connector='mongodb' sink does not support changelog='true': declare a PRIMARY "
                "KEY and mode='upsert' to apply deletes by key");
        }
        if (const auto wm = table.properties.find("write_mode");
            wm != table.properties.end() && wm->second == "overwrite") {
            unsupported(
                "connector='mongodb' sink cannot back a full-refresh materialised view: each "
                "refresh would write the whole result again");
        }
        std::map<std::string, std::string> params{
            {"sql_column_types", render_sql_column_types(table)}};
        if (upsert) {
            if (table.primary_key.size() != 1) {
                unsupported(
                    "connector='mongodb' mode='upsert' keys each document by one field: "
                    "declare a single-column PRIMARY KEY (table '" +
                    table.name + "' declares " + std::to_string(table.primary_key.size()) + ")");
            }
            params["key_field"] = table.primary_key.front();
            return RowConnectorBinding{
                "mongo_upsert_sink", kChannelString, "row_to_json_string", std::move(params)};
        }
        return RowConnectorBinding{
            "mongo_sink", kChannelString, "row_to_json_string", std::move(params)};
    }
    if (connector == "neo4j") {
        // The Neo4j sink takes Rows and sends each batch as typed parameters of
        // the table's statement, so it needs the declared column types. It is
        // at-least-once; the statement decides what a replay does. Refused here
        // as well as by the sink, which a Dag-built job reaches directly.
        if (exactly_once) {
            unsupported(
                "connector='neo4j' sink is at-least-once; exactly-once delivery is not "
                "supported (see the connector page for replay-safe statements)");
        }
        if (upsert) {
            unsupported(
                "connector='neo4j' sink does not support mode='upsert': the statement decides "
                "how a row changes the graph (MERGE on a stable key)");
        }
        if (const auto cl = table.properties.find("changelog");
            cl != table.properties.end() && cl->second == "true") {
            unsupported("connector='neo4j' sink does not support changelog='true'");
        }
        if (const auto wm = table.properties.find("write_mode");
            wm != table.properties.end() && wm->second == "overwrite") {
            unsupported(
                "connector='neo4j' sink cannot back a full-refresh materialised view: each "
                "refresh would run the statement over the whole result again");
        }
        return RowConnectorBinding{
            "neo4j_sink", kChannelRow, "", {{"sql_column_types", render_sql_column_types(table)}}};
    }
    if (connector == "relate") {
        // The Relate sink takes Rows and passes each batch to the table's statement
        // as typed parameters, in a transaction on a store this process holds open,
        // so it needs the declared column types. It is at-least-once; the statement
        // decides what a replay does. Refused here as well as by the sink, which a
        // Dag-built job reaches directly.
        if (exactly_once) {
            unsupported(
                "connector='relate' sink is at-least-once; exactly-once delivery is not "
                "supported (see the connector page for replay-safe statements)");
        }
        if (upsert) {
            unsupported(
                "connector='relate' sink does not support mode='upsert': the statement decides "
                "how a row changes the graph (MERGE on a stable key)");
        }
        if (const auto cl = table.properties.find("changelog");
            cl != table.properties.end() && cl->second == "true") {
            unsupported("connector='relate' sink does not support changelog='true'");
        }
        if (const auto wm = table.properties.find("write_mode");
            wm != table.properties.end() && wm->second == "overwrite") {
            unsupported(
                "connector='relate' sink cannot back a full-refresh materialised view: each "
                "refresh would run the statement over the whole result again");
        }
        return RowConnectorBinding{
            "relate_sink", kChannelRow, "", {{"sql_column_types", render_sql_column_types(table)}}};
    }
    if (connector == "clickhouse") {
        // ClickHouse sinks, both at-least-once (a replayed INSERT re-inserts).
        // The default (insert_format='jsoneachrow') turns each row into a JSON
        // object string for the HTTP sink's FORMAT JSONEachRow body;
        // format=jsoneachrow is FORCED via the binding because the SQL
        // format='json' channel selector is stripped before it reaches the
        // sink factory (which would otherwise default to TSV). exactly_once
        // and upsert are refused for both.
        if (exactly_once) {
            unsupported(
                "connector='clickhouse' sink is at-least-once; exactly-once delivery is not "
                "supported");
        }
        if (upsert) {
            unsupported("connector='clickhouse' sink does not support mode='upsert'");
        }
        // insert_format='native' selects the native-protocol sink, which takes
        // Rows directly and builds typed blocks against the target's columns.
        // The value is checked here as well as at CREATE TABLE, because a
        // materialised view's backing table never passes the catalog check.
        const auto fmt_it = table.properties.find("insert_format");
        const std::string fmt = fmt_it == table.properties.end() ? "jsoneachrow" : fmt_it->second;
        if (fmt == "native") {
            if (const auto wm = table.properties.find("write_mode");
                wm != table.properties.end() && wm->second == "overwrite") {
                unsupported(
                    "connector='clickhouse' insert_format='native' cannot back a full-refresh "
                    "materialised view: each refresh would append the whole result again");
            }
            if (const auto cl = table.properties.find("changelog");
                cl != table.properties.end() && cl->second == "true") {
                unsupported(
                    "connector='clickhouse' insert_format='native' does not support "
                    "changelog='true'");
            }
            return RowConnectorBinding{"clickhouse_native_sink",
                                       kChannelRow,
                                       "",
                                       {{"sql_column_types", render_sql_column_types(table)}}};
        }
        if (fmt != "jsoneachrow") {
            unsupported("connector='clickhouse': insert_format='" + fmt +
                        "' is not one of 'native', 'jsoneachrow'");
        }
        return RowConnectorBinding{
            "clickhouse_sink", kChannelString, "row_to_json_string", {{"format", "jsoneachrow"}}};
    }
    if (connector == "postgres") {
        // Postgres sink (M4). Each row -> JSON object string -> batched INSERT.
        // delivery_guarantee='exactly_once' selects the two-phase-commit sink
        // (PREPARE TRANSACTION / COMMIT PREPARED, requires the server's
        // max_prepared_transactions > 0); otherwise at-least-once. clink
        // mode='upsert' is a changelog contract (delete tombstones) this append
        // sink does not implement; use the WITH-option on_conflict='update' (+
        // conflict_columns) for idempotent insert-or-update by key.
        if (exactly_once) {
            // The two-phase-commit sink reads options of its own (commit_group).
            return RowConnectorBinding{"postgres_2pc_sink",
                                       kChannelString,
                                       "row_to_json_string",
                                       timestamp_columns_param(table)};
        }
        check_postgres_sink_options(table, upsert);
        if (upsert) {
            // Changelog-aware upsert: maintain the table by PRIMARY KEY (upsert on
            // insert/update_after, DELETE on delete/update_before). Effectively-once
            // on the sink table for a stable PK. The binder has already checked a
            // PRIMARY KEY is declared and projected. Thread it as key_columns.
            std::string keys;
            for (std::size_t i = 0; i < table.primary_key.size(); ++i) {
                keys += (i ? "," : "") + table.primary_key[i];
            }
            auto params = timestamp_columns_param(table);
            params["key_columns"] = keys;
            return RowConnectorBinding{
                "postgres_upsert_sink", kChannelString, "row_to_json_string", std::move(params)};
        }
        return RowConnectorBinding{
            "postgres_sink", kChannelString, "row_to_json_string", timestamp_columns_param(table)};
    }
    if (connector == "http") {
        // HTTP(S) bulk / webhook sink (at-least-once; no 2PC). Each row is
        // rendered to a JSON object string then POSTed in batches by http_sink.
        if (exactly_once) {
            unsupported(
                "connector='http' sink is at-least-once; exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='http' sink does not support mode='upsert'");
        }
        check_http_sink_options(table);
        return RowConnectorBinding{"http_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "pubsub") {
        // Google Cloud Pub/Sub publish sink (REST :publish). At-least-once;
        // Pub/Sub publish has no producer dedup key (a replay re-publishes). Each
        // row -> JSON object string -> base64 in a {"data":...} message.
        if (exactly_once) {
            unsupported(
                "connector='pubsub' sink is at-least-once (Pub/Sub publish has no producer "
                "dedup key); exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='pubsub' sink does not support mode='upsert'");
        }
        check_pubsub_sink_options(table);
        return RowConnectorBinding{"pubsub_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "elasticsearch" || connector == "opensearch") {
        // Bulk-index into Elasticsearch / OpenSearch (identical _bulk API).
        // At-least-once; set document_id for idempotent (effectively-once)
        // writes. Each row -> JSON object string -> NDJSON action+doc bulk body.
        if (exactly_once) {
            unsupported("connector='" + connector +
                        "' sink is at-least-once (use document_id for idempotent writes); "
                        "exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='" + connector + "' sink does not support mode='upsert'");
        }
        const std::string sink =
            connector == "opensearch" ? "opensearch_sink" : "elasticsearch_sink";
        return RowConnectorBinding{sink, kChannelString, "row_to_json_string"};
    }
    if (connector == "splunk_hec" || connector == "splunk") {
        // Splunk HTTP Event Collector. At-least-once; HEC ingestion is append
        // (an event sent again is indexed again). Each row -> JSON object
        // string -> the "event" of one HEC envelope. changelog='true' writes
        // each change as an event carrying its __row_kind.
        check_splunk_options(table, connector);
        if (exactly_once) {
            unsupported("connector='" + connector +
                        "' (Splunk HEC) sink is at-least-once; exactly-once delivery is not "
                        "supported");
        }
        if (upsert) {
            unsupported("connector='" + connector + "' sink does not support mode='upsert'");
        }
        return RowConnectorBinding{"splunk_hec_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "prometheus") {
        // Prometheus Pushgateway. At-least-once; the gateway stores the latest
        // value per series. Each row -> JSON object string; the sink takes
        // value_field as the gauge value and every other column as a label.
        // A gauge has no delete, so a changelog is refused.
        check_prometheus_options(table);
        if (exactly_once) {
            unsupported(
                "connector='prometheus' (Pushgateway) sink is at-least-once; exactly-once "
                "delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='prometheus' sink does not support mode='upsert'");
        }
        if (const auto cl = table.properties.find("changelog");
            cl != table.properties.end() && cl->second == "true") {
            unsupported(
                "connector='prometheus' sink does not support changelog='true': a pushed gauge "
                "has no delete, and the __row_kind marker is not a label name");
        }
        return RowConnectorBinding{"prometheus_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "influxdb") {
        // InfluxDB v2 line-protocol write (/api/v2/write). At-least-once; with
        // timestamp_field a replayed point lands on the same series and time.
        // Each row -> JSON object string -> exactly one line-protocol point
        // (`tags` names the tag columns, number_fields chooses the number types).
        // Line protocol has no delete, so a changelog is refused.
        check_influxdb_options(table);
        if (exactly_once) {
            unsupported(
                "connector='influxdb' sink is at-least-once (with timestamp_field a replay lands "
                "on the same points); exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='influxdb' sink does not support mode='upsert'");
        }
        if (const auto cl = table.properties.find("changelog");
            cl != table.properties.end() && cl->second == "true") {
            unsupported(
                "connector='influxdb' sink does not support changelog='true': line protocol has "
                "no delete, and the __row_kind marker would be written as a field");
        }
        return RowConnectorBinding{"influxdb_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "kinesis") {
        // Kinesis Data Streams sink (PutRecords). At-least-once; no producer
        // dedup key (a retry of throttled records may duplicate). Each row -> JSON
        // object string -> record Data; partition_key names the column whose
        // value is the Kinesis PartitionKey (shard routing).
        check_kinesis_sink_options(table);
        if (exactly_once) {
            unsupported(
                "connector='kinesis' sink is at-least-once (Kinesis has no producer dedup "
                "key); exactly-once delivery is not supported");
        }
        if (upsert) {
            unsupported("connector='kinesis' sink does not support mode='upsert'");
        }
        return RowConnectorBinding{"kinesis_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "redis") {
        // Redis Streams sink (XADD). At-least-once; XADD is append-only with no
        // producer dedup key (a replay re-appends). Each row -> JSON object string
        // -> stored under one stream field (default "v").
        if (exactly_once) {
            unsupported(
                "connector='redis' sink is at-least-once (Redis Streams XADD has no producer "
                "dedup key); exactly-once delivery is not supported");
        }
        check_redis_sink_options(table, upsert);
        if (upsert) {
            // Changelog-aware key-value upsert: maintain a keyspace by PRIMARY KEY
            // (SET on insert/update_after, DEL on delete/update_before), distinct
            // from the append-only Streams sink. Effectively-once on the keyspace
            // for a stable PK. The binder has already checked a PRIMARY KEY.
            std::string keys;
            for (std::size_t i = 0; i < table.primary_key.size(); ++i) {
                keys += (i ? "," : "") + table.primary_key[i];
            }
            return RowConnectorBinding{
                "redis_upsert_sink", kChannelString, "row_to_json_string", {{"key_columns", keys}}};
        }
        return RowConnectorBinding{"redis_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "mysql") {
        // MySQL sink (batched INSERT). At-least-once. Each row -> JSON object
        // string -> columns by name. exactly_once (XA 2PC) is not supported.
        check_mysql_sink_options(table, upsert);
        if (exactly_once) {
            unsupported(
                "connector='mysql' sink is at-least-once; exactly-once delivery is not supported");
        }
        if (upsert) {
            // Changelog-aware upsert: maintain the table by PRIMARY KEY (INSERT ON
            // DUPLICATE KEY UPDATE for insert/update_after, DELETE for delete/
            // update_before). Effectively-once on the sink table for a stable PK.
            // The binder has already checked a PRIMARY KEY is declared + projected.
            std::string keys;
            for (std::size_t i = 0; i < table.primary_key.size(); ++i) {
                keys += (i ? "," : "") + table.primary_key[i];
            }
            auto params = timestamp_columns_param(table);
            params["key_columns"] = keys;
            return RowConnectorBinding{
                "mysql_upsert_sink", kChannelString, "row_to_json_string", std::move(params)};
        }
        return RowConnectorBinding{
            "mysql_sink", kChannelString, "row_to_json_string", timestamp_columns_param(table)};
    }
    if (connector == "firehose") {
        // Amazon Data Firehose sink (PutRecordBatch). At-least-once; no partition
        // key and no ordering guarantee. Each row -> JSON object string -> record
        // Data (a newline is appended so the destination can split records).
        if (exactly_once) {
            unsupported(
                "connector='firehose' sink is at-least-once; exactly-once delivery is not "
                "supported");
        }
        if (upsert) {
            unsupported("connector='firehose' sink does not support mode='upsert'");
        }
        return RowConnectorBinding{"firehose_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "dynamodb") {
        // DynamoDB sink (BatchWriteItem). At-least-once; EFFECTIVELY-once when the
        // primary key is stable (PutItem upserts). Each row -> JSON object string
        // -> a DynamoDB item; partition_key (+ optional sort_key) name the key
        // attributes. exactly_once (2PC) is not offered, but the idempotent
        // overwrite is the effectively-once path - so reject exactly_once loudly.
        if (exactly_once) {
            unsupported(
                "connector='dynamodb' sink is at-least-once with idempotent overwrite "
                "(effectively-once via a stable primary key); 2PC exactly-once is not supported");
        }
        if (upsert) {
            // A DynamoDB put IS an upsert; mode='upsert' would be redundant, and
            // the engine's upsert path expects a primary_key/changelog contract
            // this sink does not implement. Reject rather than half-honour it.
            unsupported(
                "connector='dynamodb' sink already upserts by primary key; do not set "
                "mode='upsert' (set partition_key/sort_key instead)");
        }
        return RowConnectorBinding{"dynamodb_sink", kChannelString, "row_to_json_string"};
    }
    if (connector == "parquet") {
        // Typed-columnar Parquet. exactly_once routes to the 2PC variant
        // (staging/ + atomic commit on checkpoint); else a directory of part
        // files, one per subtask per checkpoint interval (ParquetRollingSink).
        // upsert is not supported for the Parquet sink (append-only).
        if (upsert) {
            unsupported("connector='parquet' sink does not support mode='upsert'");
        }
        if (exactly_once) {
            return RowConnectorBinding{"parquet_row_2pc_sink", kChannelRow, {}};
        }
        return RowConnectorBinding{"parquet_row_sink", kChannelRow, {}};
    }
    if (is_object_store_parquet(connector)) {
        // Object-store / WebHDFS Parquet sink, typed-columnar as connector='parquet' writes it:
        // each declared column is its own Parquet column. exactly_once routes to the 2PC variant
        // (stages one file per checkpoint under <prefix>/staging and atomically promotes it to
        // <prefix>/committed); the default is the at-least-once sink (a directory of part files).
        // upsert is not supported (append-only).
        if (upsert) {
            unsupported("connector='" + connector + "' sink does not support mode='upsert'");
        }
        return RowConnectorBinding{
            connector + (exactly_once ? "_2pc_row_sink" : "_row_sink"), kChannelRow, {}};
    }
    if (connector == "delta") {
        // Delta Lake table sink: typed Parquet data files + the _delta_log
        // transaction log (clink::delta). Append-only, single-writer,
        // at-least-once - upsert and exactly-once are not supported in v1.
        if (upsert) {
            unsupported("connector='delta' sink does not support mode='upsert' (append-only v1)");
        }
        if (exactly_once) {
            unsupported(
                "connector='delta' sink is at-least-once in v1; exactly-once is not yet supported");
        }
        return RowConnectorBinding{"delta_row_sink", kChannelRow, {}};
    }
    if (connector == "iceberg") {
        // Apache Iceberg table sink (typed Parquet data files + Iceberg snapshots via
        // iceberg-cpp + a SQLite/REST catalog). Single-writer. Exactly-once is provided
        // automatically via two-phase commit when the job checkpoints; the explicit
        // exactly_once DDL flag (its source-replay coordination contract) is a follow-on,
        // so it is still rejected here.
        if (exactly_once) {
            unsupported(
                "connector='iceberg' provides exactly-once via 2PC when the job checkpoints; "
                "the explicit exactly_once flag is not yet wired");
        }
        if (upsert) {
            // mode='upsert': consume the changelog and maintain the table by primary key via
            // Iceberg v2 equality deletes. Needs a PRIMARY KEY (or primary_key=) -> equality_key.
            if (table.primary_key.empty()) {
                unsupported(
                    "connector='iceberg' mode='upsert' requires a PRIMARY KEY (or primary_key=)");
            }
            std::string keys;
            for (std::size_t i = 0; i < table.primary_key.size(); ++i) {
                keys += (i ? "," : "") + table.primary_key[i];
            }
            return RowConnectorBinding{
                "iceberg_row_sink", kChannelRow, "", {{"equality_key", keys}}};
        }
        return RowConnectorBinding{"iceberg_row_sink", kChannelRow, {}};
    }
    if (connector == "blackhole") {
        // Discard sink: counts + drops every row (the runner's records_in
        // metric still tallies them). For benchmarks where sink I/O must not
        // distort throughput. Factory registered out-of-tree (e.g. the Nexmark
        // harness); here we map the connector name to the Row-channel sink op.
        return RowConnectorBinding{"blackhole_sink_row", kChannelRow, {}};
    }
    if (connector == "print") {
        // Line-per-record JSON to stdout, changelog kinds prefixed (-U/+U/-D).
        // The demo/debug sink behind the embedded runner's bare-SELECT output.
        return RowConnectorBinding{"print_sink_row", kChannelRow, {}};
    }
    if (connector == "collect") {
        // In-process collect sink (embedded execution / libclink): batches
        // land in a per-engine queue and reach the host as typed Arrow via
        // the Arrow C stream interface. The embedded engine stamps its scope
        // token onto this op at submit; without one (a cluster submit) the
        // factory refuses to build - collect is embedded-only by design.
        // changelog='true' opts the table into retracting SELECTs: the sink
        // prepends a row_kind utf8 column (insert / delete / update_before /
        // update_after) so the host sees the changelog rather than a silent
        // flatten; the reader prepends the same column to its schema.
        std::map<std::string, std::string> params{{"collect_table", table.name}};
        auto chit = table.properties.find("changelog");
        if (chit != table.properties.end() && chit->second == "true") {
            for (const auto& c : table.columns) {
                if (c.name == "row_kind") {
                    unsupported(
                        "connector='collect' with changelog='true' reserves the leading "
                        "'row_kind' column; rename the declared 'row_kind' column");
                }
            }
            params.emplace("collect_changelog", "true");
        }
        return RowConnectorBinding{"collect_sink_row", kChannelRow, "", std::move(params)};
    }
    if (connector == "changelog") {
        // Nets a changelog stream (insert/delete/update_*) into its final
        // relation by full-row multiplicity (no primary key), writing survivors
        // on flush. For keyless changelog outputs (e.g. a retracting aggregate
        // joined to another stream).
        return RowConnectorBinding{"changelog_net_sink", kChannelRow, {}};
    }
    unsupported(
        "format='json' sink requires connector='file', 'kafka', 'clickhouse', 'postgres', "
        "'parquet', 'http', 'pubsub', 'elasticsearch', 'opensearch', 'splunk_hec', 'prometheus', "
        "'kinesis', 'redis', 'mysql', 'firehose', 'dynamodb', 'mongodb', 'blackhole', 'print', "
        "'collect' or 'changelog' (got '" +
        connector + "')");
}

// A registry format whose encoding is binary (Avro, Protobuf). Its encoder
// reads the bridge's JSON and writes each double as an IEEE value, so a NaN or
// an infinity has a lossless form there: the bridge writes the tagged text
// clink's parser reads back as the double (non_finite_form='tagged'), and the
// JSON output option does not apply. JSON Schema is JSON text, so it follows
// json_non_finite like any JSON sink.
bool registry_format_is_binary(const TableDef& table) {
    const auto fmt = registry_format_of(table);
    return fmt.has_value() && (*fmt == "avro" || *fmt == "protobuf");
}

// The Row sinks that write the JSON themselves, with no row_to_json_string
// bridge in front, and so read json_non_finite from their own params.
bool row_sink_writes_json(const std::string& op_type) {
    return op_type == "file_json_sink" || op_type == "file_json_upsert_sink" ||
           op_type == "file_2pc_sink_row" || op_type == "partition_file_sink" ||
           op_type == "partition_overwrite_sink" || op_type == "changelog_net_sink" ||
           op_type == "print_sink_row";
}

// The sink table's json_non_finite option, checked against the sink it binds
// to: a value outside 'null' / 'string' is refused, as is the option on a sink
// that writes no JSON, where it would do nothing. Returns the value to forward
// to the op that writes the JSON, or nullopt when the table does not set it.
// Checked here as well as at CREATE TABLE, because a materialised view's
// backing table never passes the catalog check.
std::optional<std::string> sink_json_non_finite(const TableDef& table,
                                                const std::string& writer_op) {
    const auto it = table.properties.find(std::string{clink::config::kJsonNonFiniteOption});
    if (it == table.properties.end()) {
        return std::nullopt;
    }
    if (!clink::config::non_finite_from_option(it->second)) {
        unsupported("table '" + table.name + "': json_non_finite='" + it->second +
                    "' is not one of " + std::string{clink::config::kJsonNonFiniteValues});
    }
    if (writer_op.empty()) {
        unsupported("table '" + table.name +
                    "': json_non_finite applies to a sink that writes JSON, and this sink writes "
                    "each record's text as it is (a single TEXT column without format='json'). "
                    "Remove the option.");
    }
    if (writer_op != "row_to_json_string" && !row_sink_writes_json(writer_op)) {
        const auto c = table.properties.find("connector");
        unsupported("table '" + table.name +
                    "': json_non_finite applies to a sink that writes JSON, and connector='" +
                    (c == table.properties.end() ? std::string{} : c->second) +
                    "' does not (its sink is '" + writer_op + "'). Remove the option.");
    }
    if (is_mongodb_table(table)) {
        unsupported("table '" + table.name +
                    "': json_non_finite does not apply to connector='mongodb', which writes a NaN "
                    "or an infinity as the BSON double itself. Remove the option.");
    }
    if (registry_format_is_binary(table)) {
        unsupported("table '" + table.name + "': json_non_finite does not apply to format='" +
                    *registry_format_of(table) +
                    "', which writes a NaN or an infinity as the IEEE double itself. Remove the "
                    "option.");
    }
    return it->second;
}

// Copy properties from a TableDef to an OperatorSpec's params,
// excluding the connector= and format= keys (which selected the
// factory and channel respectively) and event-time keys (which the
// planner consumes to emit a separate assign_timestamps op).
std::map<std::string, std::string> build_params(const TableDef& table) {
    std::map<std::string, std::string> out;
    for (const auto& [k, v] : table.properties) {
        if (k == "connector" || k == "format")
            continue;
        if (k == "event_time_column" || k == "watermark_lag_ms" || k == "idle_timeout_ms")
            continue;
        // Window-level knobs declared on the source table: consumed by the
        // window op downstream (first_source_property), not the source op.
        if (k == "allowed_lateness_ms" || k == "late_records_to_dlq")
            continue;
        out[k] = v;
    }
    return out;
}

// Source-side watermark wiring. When the source table
// declares an event_time_column, the planner emits an
// assign_timestamps_row op right after the scan so the rest of the
// chain has event-time + watermarks to align on.
std::optional<std::string> maybe_emit_assign_timestamps(const TableDef& table,
                                                        Channel ch,
                                                        const std::string& input_id,
                                                        cluster::JobGraphSpec& spec,
                                                        int& next_id) {
    if (ch != Channel::Row)
        return std::nullopt;  // String channel: no event-time today
    auto col_it = table.properties.find("event_time_column");
    if (col_it == table.properties.end() || col_it->second.empty())
        return std::nullopt;

    cluster::OperatorSpec op;
    op.id = "ts_" + std::to_string(next_id++);
    op.type = "assign_timestamps_row";
    op.inputs = {input_id};
    op.out_channel = std::string{kChannelRow};
    op.params["column"] = col_it->second;
    auto lag_it = table.properties.find("watermark_lag_ms");
    if (lag_it != table.properties.end() && !lag_it->second.empty()) {
        op.params["out_of_order_ms"] = lag_it->second;
    }
    auto idle_it = table.properties.find("idle_timeout_ms");
    if (idle_it != table.properties.end() && !idle_it->second.empty()) {
        op.params["idle_timeout_ms"] = idle_it->second;
    }
    std::string id = op.id;
    spec.ops.push_back(std::move(op));
    return id;
}

// Walk a plan subtree to the first source scan and read one of its WITH
// properties. Window-level knobs (allowed_lateness_ms, late_records_to_dlq) are
// declared on the source table but consumed by the window op downstream; this
// threads them across the intervening project / filter / key nodes. Returns the
// property of the first scan reached in a depth-first walk, or empty if none.
std::string first_source_property(const LogicalPlan& node, const std::string& key) {
    if (node.kind() == "Scan") {
        const auto& scan = static_cast<const LogicalScan&>(node);
        auto it = scan.table().properties.find(key);
        return it != scan.table().properties.end() ? it->second : std::string{};
    }
    for (const auto* in : node.inputs()) {
        if (in == nullptr)
            continue;
        if (auto v = first_source_property(*in, key); !v.empty())
            return v;
    }
    return {};
}

// Backstop: reject a plan that carries a null child anywhere in its tree before
// compile_node walks it. compile_node dereferences children unconditionally (e.g.
// EquiJoin::left() returns *left_), so a null child would be a null-this virtual
// call (a crash), not a clean error. A well-formed bound + optimized plan never
// has null children; this guards against an optimizer pass that throws mid-rewrite
// and leaves a moved-out (null) slot (see join_reorder reorder_subtree + the
// optimize() guard) - that path then surfaces here as a clean TranslationError
// instead of a downstream crash. inputs() exposes children via unique_ptr::get(),
// so inspecting it never dereferences a null.
void require_no_null_children(const LogicalPlan& node) {
    for (const auto* in : node.inputs()) {
        if (in == nullptr) {
            unsupported("internal planner error: '" + node.kind() +
                        "' node has a null child (an optimizer pass likely failed mid-rewrite); "
                        "the query cannot be compiled");
        }
        require_no_null_children(*in);
    }
}

// Compile-node carries the active channel down the tree. Every node
// in the chain emits ops on the same channel; root (Sink) decides it
// when it first compiles the source-side scan.
// Stamp the plan's declared retention onto a stateful operator. Shared by
// every op kind the bounded-state gate flags, so a query that declares
// `state_ttl` bounds ALL of its unbounded constructs rather than whichever
// one happened to be wired up.
void stamp_state_ttl(cluster::OperatorSpec& op, const LogicalPlan& node) {
    const auto ttl_ms = resolve_plan_retention(node).ttl_ms;
    if (ttl_ms <= 0) {
        return;
    }
    op.params[kStateTtlMsParam] = std::to_string(ttl_ms);
    op.params[kStateTtlDomainParam] =
        plan_retention_uses_event_time(node) ? "event_time" : "processing_time";
}

std::string compile_node(const LogicalPlan& node,
                         Channel ch,
                         cluster::JobGraphSpec& spec,
                         int& next_id,
                         bool async_agg) {
    if (node.kind() == "Scan") {
        const auto& scan = static_cast<const LogicalScan&>(node);
        const auto& table = scan.table();
        if (ch == Channel::String)
            check_string_channel_table(table);

        cluster::OperatorSpec op;
        op.id = "src_" + std::to_string(next_id++);
        op.params = build_params(table);
        // #56: tell a Row file source which columns are DECIMAL(p,s) so it tags
        // them exact at ingestion ("name:scale,..."). String/Kafka sources
        // (which route through a bridge) don't carry this yet.
        if (ch == Channel::Row) {
            std::string dec_csv;
            for (const auto& c : table.columns) {
                if (c.type && c.type->id() == arrow::Type::DECIMAL128) {
                    const auto& d = static_cast<const arrow::Decimal128Type&>(*c.type);
                    if (!dec_csv.empty())
                        dec_csv += ',';
                    dec_csv += c.name + ':' + std::to_string(d.scale());
                }
            }
            if (!dec_csv.empty())
                op.params["decimal_columns"] = std::move(dec_csv);
            // Typed-columnar connectors (parquet) read the full column
            // schema from here to build their Arrow batcher, and the file and
            // queryable-state JSON sources to coerce declared REAL, DOUBLE,
            // BIGINT and INTEGER columns (with_declared_numeric_columns). Other
            // Row connectors ignore it.
            op.params["schema_columns"] = serialize_row_schema(row_columns_of(table));
        }
        if (ch == Channel::Row && is_mongodb_table(table)) {
            // A change stream has one reader; the other subtasks would only
            // idle. Its events keep their order through every operator behind
            // it that is not keyed (propagate_forced_singletons), and so per key
            // through a keyed one.
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
            op.parallelism = 1;
            // The declared SQL types, which each event's values are converted to
            // (refusing what a type cannot hold exactly).
            op.params["declared_types"] = render_sql_column_types(table);
        }
        if (ch == Channel::Row && is_postgres_cdc_table(table)) {
            // One replication slot has one reader: a second subtask would
            // contend for the slot. Its changes are ordered per key, and
            // propagate_forced_singletons keeps that order for every
            // operator behind it that is not keyed.
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
            op.parallelism = 1;
            // The declared SQL types, which the CDC contract converts each
            // value to (refusing what a type cannot hold exactly), and the
            // key, in whichever form the table declared it.
            std::string declared;
            for (const auto& c : table.columns) {
                if (!declared.empty()) {
                    declared += ';';
                }
                declared += c.name + ':' + (c.type ? arrow_to_sql_type_string(*c.type) : "VARCHAR");
            }
            op.params["declared_types"] = std::move(declared);
            if (!table.primary_key.empty()) {
                std::string pk;
                for (const auto& k : table.primary_key) {
                    pk += (pk.empty() ? "" : ",") + k;
                }
                op.params["primary_key"] = std::move(pk);
            }
        }
        if (!scan.projected_columns().empty()) {
            std::string csv;
            for (std::size_t i = 0; i < scan.projected_columns().size(); ++i) {
                if (i > 0)
                    csv += ',';
                csv += scan.projected_columns()[i];
            }
            op.params["projected_columns"] = std::move(csv);
        }
        // Kept separately because `op` is moved into the spec before the bridge is built.
        std::map<std::string, std::string> op_params_projection;
        if (auto pit = op.params.find("projected_columns"); pit != op.params.end()) {
            op_params_projection["projected_columns"] = pit->second;
        }

        std::string after_src;
        if (ch == Channel::Row) {
            auto binding = row_source_binding_for(table);
            op.type = binding.source_or_sink_op;
            op.out_channel = binding.source_or_sink_channel;
            for (const auto& [k, v] : binding.extra_params) {
                op.params[k] = v;  // binding-forced params override passed-through WITH-options
            }
            std::string src_id = op.id;
            spec.ops.push_back(std::move(op));
            after_src = src_id;
            if (!binding.bridge_op.empty()) {
                cluster::OperatorSpec bridge;
                bridge.id = "bridge_" + std::to_string(next_id++);
                bridge.type = binding.bridge_op;
                bridge.inputs = {src_id};
                bridge.out_channel = std::string{kChannelRow};
                // BOTH JSON bridges take the declared column schema, and they must:
                // the columnar one builds its Arrow sidecar from it, and the plain
                // one uses it to honour declared DECIMAL and FLOAT types at decode.
                // Passing it to only one would make the two carriers disagree on
                // those columns, which is precisely what kept the columnar decoder
                // from handling them at all.
                //
                // The columnar decode is an in-engine carrier, so it takes the
                // second Row layout: TIMESTAMP and TIMESTAMPTZ as epoch
                // milliseconds (ts_ms, tstz_ms), which a deployment the
                // coordinator did not admit reads as text. The row bridge builds
                // no sidecar and keeps the first layout, as every source and
                // sink does.
                if (binding.bridge_op == "json_string_to_row_columnar" ||
                    binding.bridge_op == "json_string_to_row") {
                    bridge.params["schema_columns"] = serialize_row_schema(
                        row_columns_of(table),
                        binding.bridge_op == "json_string_to_row_columnar" ? RowLayout::V2
                                                                           : RowLayout::V1);
                    // Projection pushdown for the JSON bridges. The hint was previously
                    // written ONLY onto the source op, and for a Kafka JSON table the source
                    // is kafka_source_string, which emits raw text and cannot act on it - so
                    // the one operator able to use it never saw it, and a query reading two
                    // of six columns still decoded, carried and shuffled all six.
                    //
                    // schema_columns above stays the FULL declared schema on purpose: the
                    // columnar decoder's faithfulness gate is what makes that carrier safe,
                    // and it works by requiring the JSON object to match the declared schema
                    // exactly. Narrowing the schema would make unprojected fields
                    // "undeclared", bail every batch, and after eight consecutive failures
                    // the damper would abandon the columnar path - slower, not faster. The
                    // decoder therefore treats declared-but-unprojected as
                    // consume-and-discard.
                    //
                    // Safe to take verbatim from the optimizer: set_scan_projection unions
                    // the table's event_time_column (the assign_timestamps_row op that reads
                    // it is invisible to the logical analysis), and
                    // apply_projection_pushdown fails closed - it never annotates a scan
                    // reached through a node kind it does not recognise, so an unhandled
                    // shape yields no hint rather than a short one.
                    if (auto pit = op_params_projection.find("projected_columns");
                        pit != op_params_projection.end() && !pit->second.empty()) {
                        bridge.params["projected_columns"] = pit->second;
                    }
                    // What the bridge does with a record it cannot decode: the
                    // table's on_decode_error, 'drop' when it sets none, with the
                    // table and source named for the error and the dead-letter
                    // report. The fingerprint a resume checks leaves all three out
                    // (job_graph_fingerprint).
                    if (const auto dit = table.properties.find("on_decode_error");
                        dit != table.properties.end()) {
                        bridge.params["on_decode_error"] = dit->second;
                    }
                    bridge.params["table"] = table.name;
                    bridge.params["source"] = binding.source_or_sink_op;
                }
                after_src = bridge.id;
                spec.ops.push_back(std::move(bridge));
            }
        } else {
            op.type = string_source_factory_for(table);
            op.out_channel = std::string{kChannelString};
            std::string src_id = op.id;
            spec.ops.push_back(std::move(op));
            after_src = src_id;
        }
        if (ch == Channel::Row && is_postgres_cdc_table(table) && keeps_rows(table)) {
            // keep_rows: the stage that keeps the latest row of every key
            // (cdc_keep_rows.hpp), before event time is assigned so a delete
            // it makes from a held row carries that row's columns.
            // unheld_deletes is settled by decide_cdc_unheld_deletes once
            // the consumers behind it are compiled.
            cluster::OperatorSpec keep;
            keep.id = "cdc_rows_" + std::to_string(next_id++);
            keep.type = "cdc_keep_rows_row";
            keep.inputs = {after_src};
            keep.out_channel = std::string{kChannelRow};
            std::string pk;
            for (const auto& k : table.primary_key) {
                pk += (pk.empty() ? "" : ",") + k;
            }
            keep.params["key_columns"] = std::move(pk);
            const auto mode = table.properties.find("changelog_mode");
            keep.params["changelog_mode"] =
                mode == table.properties.end() ? std::string{} : mode->second;
            keep.params["unheld_deletes"] = "emit";
            after_src = keep.id;
            spec.ops.push_back(std::move(keep));
        }
        if (auto ts_id = maybe_emit_assign_timestamps(table, ch, after_src, spec, next_id)) {
            return *ts_id;
        }
        return after_src;
    }
    if (node.kind() == "EquiJoin") {
        // Stream-stream equi-join. Mirrors the IntervalJoin
        // wiring: row_compute_key on each side keys by the join
        // column, then a co-op merges the keyed streams.
        const auto& jn = static_cast<const LogicalEquiJoin&>(node);
        if (ch != Channel::Row) {
            unsupported("equi-join requires format='json' Row channel on both sides");
        }
        std::string left_id = compile_node(jn.left(), ch, spec, next_id, async_agg);
        std::string right_id = compile_node(jn.right(), ch, spec, next_id, async_agg);

        auto emit_key = [&](const std::string& input, const std::string& column) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {input};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = column;
            std::string id = keyer.id;
            spec.ops.push_back(std::move(keyer));
            return id;
        };
        left_id = emit_key(left_id, jn.left_key_column());
        right_id = emit_key(right_id, jn.right_key_column());

        cluster::OperatorSpec op;
        op.id = "ejoin_" + std::to_string(next_id++);
        op.type = "equi_join_row";
        stamp_state_ttl(op, node);
        op.inputs = {std::move(left_id), std::move(right_id)};
        op.out_channel = std::string{kChannelRow};
        op.key_by = "row_key";
        op.params["left_key_column"] = jn.left_key_column();
        op.params["right_key_column"] = jn.right_key_column();
        op.params["left_alias"] = jn.left_alias();
        op.params["right_alias"] = jn.right_alias();
        switch (jn.join_type()) {
            case JoinType::Inner:
                op.params["join_type"] = "inner";
                break;
            case JoinType::LeftOuter:
                op.params["join_type"] = "left_outer";
                break;
            case JoinType::RightOuter:
                op.params["join_type"] = "right_outer";
                break;
            case JoinType::FullOuter:
                op.params["join_type"] = "full_outer";
                break;
        }
        // Outer joins null-pad the absent side, so the op needs each
        // side's column names (the scan schemas, unprefixed).
        auto columns_csv = [](const std::shared_ptr<arrow::Schema>& s) {
            std::string out;
            for (int i = 0; i < s->num_fields(); ++i) {
                if (i > 0)
                    out += ',';
                out += s->field(i)->name();
            }
            return out;
        };
        op.params["left_columns"] = columns_csv(jn.left().schema());
        op.params["right_columns"] = columns_csv(jn.right().schema());
        // The join's typed output schema, stashed for enable_columnar_output()
        // below to promote to the real `columnar_output` param if this join's
        // consumers can take a columnar batch. Held under a private key so a
        // plan where columnar output is not enabled carries no trace of it. In
        // the second Row layout, as an in-engine carrier: a TIMESTAMP output
        // column is held as epoch milliseconds where the deployment admits it.
        if (jn.schema() != nullptr) {
            op.params[kOutputSchemaKey] =
                serialize_row_schema(row_columns_of_schema(*jn.schema()), RowLayout::V2);
        }
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "LookupJoin") {
        // Lookup (enrichment) join: drive the probe stream through the
        // async_lookup_join_row operator, which calls the dim table's
        // registered Row -> Task<Row> function and merges aliased probe
        // + dim columns; function='neo4j' selects the Neo4j connector's
        // own lookup operator instead. INNER drops misses (null dim
        // columns) with a trailing IS NOT NULL filter on the dim key
        // output column; LEFT keeps every probe row.
        const auto& lj = static_cast<const LogicalLookupJoin&>(node);
        if (ch != Channel::Row) {
            unsupported("lookup join requires format='json' Row channel");
        }
        std::string input_id = compile_node(lj.input(), ch, spec, next_id, async_agg);

        auto join_csv = [](const std::vector<std::string>& cols) {
            std::string out;
            for (std::size_t i = 0; i < cols.size(); ++i) {
                if (i > 0)
                    out += ',';
                out += cols[i];
            }
            return out;
        };

        cluster::OperatorSpec op;
        op.id = "lookupjoin_" + std::to_string(next_id++);
        op.type = "async_lookup_join_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        op.params["function_name"] = lj.function_name();
        op.params["probe_alias"] = lj.probe_alias();
        op.params["dim_alias"] = lj.dim_alias();
        op.params["probe_columns"] = join_csv(lj.probe_columns());
        op.params["dim_columns"] = join_csv(lj.dim_columns());
        op.params["join_type"] = lj.outer() ? "left_outer" : "inner";
        if (lj.function_name() == "neo4j") {
            // The Neo4j lookup is the connector's own operator, configured by
            // the lookup table: its declared columns and types, which probe
            // column is the key, and its options, prefixed so none can be
            // mistaken for a join parameter.
            const TableDef* dim = lj.dim_table();
            const auto probe_schema = lj.input().schema();
            const auto key_field = probe_schema != nullptr
                                       ? probe_schema->GetFieldByName(lj.probe_key_column())
                                       : nullptr;
            if (dim == nullptr || key_field == nullptr) {
                unsupported("the Neo4j lookup join needs its probe key column and lookup table");
            }
            op.type = "neo4j_lookup_join_row";
            op.params["probe_key_column"] = lj.probe_key_column();
            op.params["probe_key_type"] = arrow_to_sql_type_string(*key_field->type());
            op.params["dim_key_column"] = lj.dim_key_column();
            op.params["dim_column_types"] = render_sql_column_types(*dim);
            for (const auto& [key, value] : dim->properties) {
                if (key != "connector" && key != "function") {
                    op.params["neo4j." + key] = value;
                }
            }
        }
        std::string last_id = op.id;
        spec.ops.push_back(std::move(op));

        if (!lj.outer()) {
            cluster::OperatorSpec filt;
            filt.id = "lookupfilt_" + std::to_string(next_id++);
            filt.type = "filter_row_predicate";
            filt.inputs = {last_id};
            filt.out_channel = std::string{kChannelRow};
            const std::string col = lj.dim_alias() + "_" + lj.dim_key_column();
            filt.params["predicate"] = R"({"op":"is_not_null","col":")" + col + "\"}";
            last_id = filt.id;
            spec.ops.push_back(std::move(filt));
        }
        return last_id;
    }
    if (node.kind() == "SemiJoin") {
        // Inc 4: IN / NOT IN / EXISTS. Key both sides on the join column
        // then a semi_join_row co-op emits the left rows that (do not)
        // match, as changelog.
        const auto& jn = static_cast<const LogicalSemiJoin&>(node);
        if (ch != Channel::Row) {
            unsupported("semi/anti join requires format='json' Row channel on both sides");
        }
        std::string left_id = compile_node(jn.left(), ch, spec, next_id, async_agg);
        std::string right_id = compile_node(jn.right(), ch, spec, next_id, async_agg);
        auto emit_key = [&](const std::string& input, const std::string& column) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {input};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = column;
            std::string id = keyer.id;
            spec.ops.push_back(std::move(keyer));
            return id;
        };
        auto join_csv = [](const std::vector<std::string>& cols) {
            std::string out;
            for (std::size_t i = 0; i < cols.size(); ++i) {
                if (i > 0)
                    out += ',';
                out += cols[i];
            }
            return out;
        };
        const std::string left_cols = join_csv(jn.left_key_columns());
        const std::string right_cols = join_csv(jn.right_key_columns());
        // Composite keys co-partition by hashing the column tuple in order;
        // row_compute_key takes a CSV column list.
        left_id = emit_key(left_id, left_cols);
        right_id = emit_key(right_id, right_cols);
        cluster::OperatorSpec op;
        op.id = "semijoin_" + std::to_string(next_id++);
        op.type = "semi_join_row";
        stamp_state_ttl(op, node);
        op.inputs = {std::move(left_id), std::move(right_id)};
        op.out_channel = std::string{kChannelRow};
        op.key_by = "row_key";
        op.params["left_key_column"] = left_cols;
        op.params["right_key_column"] = right_cols;
        op.params["anti"] = jn.anti() ? "1" : "0";
        op.params["null_aware"] = jn.null_aware() ? "1" : "0";
        if (jn.null_aware()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "ScalarBroadcast") {
        // Inc 4: uncorrelated scalar subquery. Runs at parallelism 1 (the
        // OperatorSpec default) so the single scalar value and every main
        // row reach the one instance; the op compares at EOS.
        const auto& sb = static_cast<const LogicalScalarBroadcast&>(node);
        if (ch != Channel::Row) {
            unsupported("scalar subquery requires format='json' Row channel");
        }
        std::string main_id = compile_node(sb.main(), ch, spec, next_id, async_agg);
        std::string scalar_id = compile_node(sb.scalar(), ch, spec, next_id, async_agg);
        cluster::OperatorSpec op;
        op.id = "scalarbcast_" + std::to_string(next_id++);
        op.type = "scalar_broadcast_filter_row";
        // The comment above is only true if nothing fans this out afterwards.
        op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        op.inputs = {std::move(main_id), std::move(scalar_id)};
        op.out_channel = std::string{kChannelRow};
        op.params["test_column"] = sb.test_column();
        op.params["comparison_op"] = sb.comparison_op();
        op.params["scalar_column"] = sb.scalar_column();
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "ScalarProject") {
        // Scalar subquery in the SELECT list. Parallelism 1 (default) so the
        // single scalar and every main row reach the one instance; the op
        // appends the scalar at EOS.
        const auto& sp = static_cast<const LogicalScalarProject&>(node);
        if (ch != Channel::Row) {
            unsupported("scalar subquery requires format='json' Row channel");
        }
        std::string main_id = compile_node(sp.main(), ch, spec, next_id, async_agg);
        std::string scalar_id = compile_node(sp.scalar(), ch, spec, next_id, async_agg);
        cluster::OperatorSpec op;
        op.id = "scalarproj_" + std::to_string(next_id++);
        op.type = "scalar_project_row";
        op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        op.inputs = {std::move(main_id), std::move(scalar_id)};  // [0]=main, [1]=scalar
        op.out_channel = std::string{kChannelRow};
        op.params["output_column"] = sp.output_column();
        op.params["scalar_column"] = sp.scalar_column();
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "IntervalJoin") {
        const auto& jn = static_cast<const LogicalIntervalJoin&>(node);
        if (ch != Channel::Row) {
            unsupported("interval join requires format='json' Row channel on both sides");
        }
        std::string left_id = compile_node(jn.left(), ch, spec, next_id, async_agg);
        std::string right_id = compile_node(jn.right(), ch, spec, next_id, async_agg);

        // Insert row_compute_key on each side so the
        // upstream routing layer hash-partitions records by the
        // join key. Without this, parallelism > 1 would route
        // same-key records to different subtasks and miss matches.
        auto emit_key = [&](const std::string& input, const std::string& column) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {input};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = column;
            std::string id = keyer.id;
            spec.ops.push_back(std::move(keyer));
            return id;
        };
        left_id = emit_key(left_id, jn.left_key_column());
        right_id = emit_key(right_id, jn.right_key_column());

        cluster::OperatorSpec op;
        op.id = "ijoin_" + std::to_string(next_id++);
        op.type = "interval_join_row";
        op.inputs = {std::move(left_id), std::move(right_id)};
        op.out_channel = std::string{kChannelRow};
        op.key_by = "row_key";
        op.params["left_key_column"] = jn.left_key_column();
        op.params["right_key_column"] = jn.right_key_column();
        op.params["left_ts_column"] = jn.left_ts_column();
        op.params["right_ts_column"] = jn.right_ts_column();
        op.params["left_alias"] = jn.left_alias();
        op.params["right_alias"] = jn.right_alias();
        op.params["lower_offset_ms"] = std::to_string(jn.lower_offset_ms());
        op.params["upper_offset_ms"] = std::to_string(jn.upper_offset_ms());
        switch (jn.join_type()) {
            case JoinType::Inner:
                op.params["join_type"] = "inner";
                break;
            case JoinType::LeftOuter:
                op.params["join_type"] = "left_outer";
                break;
            case JoinType::RightOuter:
                op.params["join_type"] = "right_outer";
                break;
            case JoinType::FullOuter:
                op.params["join_type"] = "full_outer";
                break;
        }
        // Outer interval joins null-pad the absent side, so the op needs each
        // side's (unprefixed) column names to fill nulls. Mirrors equi-join.
        auto ijoin_columns_csv = [](const std::shared_ptr<arrow::Schema>& s) {
            std::string out;
            for (int i = 0; i < s->num_fields(); ++i) {
                if (i > 0)
                    out += ',';
                out += s->field(i)->name();
            }
            return out;
        };
        op.params["left_columns"] = ijoin_columns_csv(jn.left().schema());
        op.params["right_columns"] = ijoin_columns_csv(jn.right().schema());
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Aggregate") {
        // Unbounded GROUP BY. Same Row-channel constraint as
        // the windowed path; key-by routes by group columns so par>1
        // keeps each group on one subtask. Emits an upsert-style Row
        // per input record carrying the latest aggregate values.
        const auto& agg = static_cast<const LogicalAggregate&>(node);
        std::string input_id = compile_node(agg.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("unbounded GROUP BY requires format='json' Row channel");
        }

        if (!agg.group_keys().empty()) {
            std::string keys_csv;
            for (std::size_t i = 0; i < agg.group_keys().size(); ++i) {
                if (i > 0)
                    keys_csv += ',';
                keys_csv += agg.group_keys()[i];
            }
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = std::move(keys_csv);
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }

        cluster::OperatorSpec op;
        op.id = "agg_" + std::to_string(next_id++);
        op.type = "aggregate_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (async_agg)
            op.params["async_state"] = "true";
        if (!agg.group_keys().empty())
            op.key_by = "row_key";
        // Unpartitioned: this operator's state covers the whole stream, so it must
        // not be fanned out (see kForcedSingletonParam).
        if (agg.group_keys().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }

        std::string keys_csv;
        for (std::size_t i = 0; i < agg.group_keys().size(); ++i) {
            if (i > 0)
                keys_csv += ',';
            keys_csv += agg.group_keys()[i];
        }
        op.params["group_keys"] = std::move(keys_csv);
        // Retention, if the tables declared any. This is what turns
        // `state_ttl` from a claim the gate accepts into a bound the
        // operator enforces: without it the option would satisfy the gate
        // and change nothing at runtime.
        // Resolved from THIS aggregate's own inputs, not the whole job: the
        // retention that applies to a group-by is the one its sources
        // declare, and a two-branch plan may legitimately have different
        // retention on each branch.
        stamp_state_ttl(op, node);

        // group_key_outputs: the output column name per group key (parallel to
        // group_keys), so the aggregate emits the key under its SELECT alias.
        // Absent => the runtime falls back to the raw group_keys names.
        if (!agg.key_output_names().empty()) {
            std::string key_outs_csv;
            for (std::size_t i = 0; i < agg.key_output_names().size(); ++i) {
                if (i > 0)
                    key_outs_csv += ',';
                key_outs_csv += agg.key_output_names()[i];
            }
            op.params["group_key_outputs"] = std::move(key_outs_csv);
        }

        clink::config::JsonArray arr;
        for (const auto& a : agg.aggregates()) {
            clink::config::JsonObject obj;
            obj["name"] = clink::config::JsonValue{a.output_name};
            obj["fn"] = clink::config::JsonValue{a.agg_fn};
            obj["input_column"] = clink::config::JsonValue{a.input_column};
            obj["distinct"] = clink::config::JsonValue{a.distinct};
            obj["separator"] = clink::config::JsonValue{a.separator};
            obj["percentile"] = clink::config::JsonValue{a.percentile};
            arr.emplace_back(std::move(obj));
        }
        op.params["aggregates"] = clink::config::JsonValue{std::move(arr)}.serialize(0);

        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "MatchRecognize") {
        // #61 phase 2: PARTITION BY -> row_compute_key (hash routing); the
        // match_recognize_row op rebuilds a Pattern<Row> from the params and
        // drives CepOperator<Row,Row>. ONE ROW PER MATCH, append-only.
        const auto& mr = static_cast<const LogicalMatchRecognize&>(node);
        std::string input_id = compile_node(mr.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("MATCH_RECOGNIZE requires format='json' Row channel");
        }

        std::string keys_csv;
        for (std::size_t i = 0; i < mr.partition_columns().size(); ++i) {
            if (i > 0) {
                keys_csv += ',';
            }
            keys_csv += mr.partition_columns()[i];
        }
        if (!mr.partition_columns().empty()) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = keys_csv;
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }

        cluster::OperatorSpec op;
        op.id = "match_recognize_" + std::to_string(next_id++);
        op.type = "match_recognize_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (!mr.partition_columns().empty()) {
            op.key_by = "row_key";
        }
        // Unpartitioned: this operator's state covers the whole stream, so it must
        // not be fanned out (see kForcedSingletonParam).
        if (mr.partition_columns().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }

        op.params["partition_keys"] = keys_csv;
        op.params["order_column"] = mr.order_column();
        op.params["order_by_event_time"] = mr.order_by_event_time() ? "true" : "false";
        op.params["rows_per_match"] = mr.all_rows() ? "all" : "one";

        clink::config::JsonArray pat;
        for (const auto& s : mr.pattern()) {
            clink::config::JsonObject o;
            o["name"] = clink::config::JsonValue{s.name};
            o["min"] = clink::config::JsonValue{static_cast<double>(s.min_count)};
            o["max"] = clink::config::JsonValue{static_cast<double>(s.max_count)};
            pat.emplace_back(std::move(o));
        }
        op.params["pattern"] = clink::config::JsonValue{std::move(pat)}.serialize(0);

        clink::config::JsonArray defs;
        for (const auto& d : mr.defines()) {
            clink::config::JsonObject o;
            o["var"] = clink::config::JsonValue{d.var};
            o["predicate"] = clink::config::parse(d.predicate_json);
            defs.emplace_back(std::move(o));
        }
        op.params["defines"] = clink::config::JsonValue{std::move(defs)}.serialize(0);

        clink::config::JsonArray meas;
        for (const auto& m : mr.measures()) {
            clink::config::JsonObject o;
            o["name"] = clink::config::JsonValue{m.output_name};
            o["fn"] = clink::config::JsonValue{m.fn};
            o["var"] = clink::config::JsonValue{m.var};
            o["column"] = clink::config::JsonValue{m.column};
            meas.emplace_back(std::move(o));
        }
        op.params["measures"] = clink::config::JsonValue{std::move(meas)}.serialize(0);

        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "ProcessTableFunction") {
        // SQLOPT PTF: PARTITION BY -> row_compute_key (hash routing); the
        // process_table_function_row op resolves the registered
        // KeyedProcessFunction<string,Row,Row> by name and drives it.
        const auto& ptf = static_cast<const LogicalProcessTableFunction&>(node);
        std::string input_id = compile_node(ptf.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("process table function requires format='json' Row channel");
        }
        std::string keys_csv;
        for (std::size_t i = 0; i < ptf.partition_columns().size(); ++i) {
            if (i > 0) {
                keys_csv += ',';
            }
            keys_csv += ptf.partition_columns()[i];
        }
        // PARTITION BY -> keyer + key_by together (or neither = per-subtask).
        if (!ptf.partition_columns().empty()) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = keys_csv;
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }
        cluster::OperatorSpec op;
        op.id = "ptf_" + std::to_string(next_id++);
        op.type = "process_table_function_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (!ptf.partition_columns().empty()) {
            op.key_by = "row_key";
        }
        // Unpartitioned: this operator's state covers the whole stream, so it must
        // not be fanned out (see kForcedSingletonParam).
        if (ptf.partition_columns().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }

        op.params["function_name"] = ptf.fn_name();
        op.params["partition_keys"] = keys_csv;
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "MlPredict") {
        // SQL-native AI: ml_predict_row applies a model per row and appends its
        // OUTPUT columns. The runtime factory resolves the provider from the
        // threaded model.* params (a Worker has no catalog) and runs it on the
        // sync flatmap or the async path per the provider's kind. No keyer needed.
        const auto& mp = static_cast<const LogicalMlPredict&>(node);
        std::string input_id = compile_node(mp.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("ML_PREDICT requires format='json' Row channel");
        }
        auto csv = [](const std::vector<std::string>& v) {
            std::string out;
            for (std::size_t i = 0; i < v.size(); ++i) {
                if (i > 0) {
                    out += ',';
                }
                out += v[i];
            }
            return out;
        };
        cluster::OperatorSpec op;
        op.id = "mlpredict_" + std::to_string(next_id++);
        op.type = "ml_predict_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        op.params["model_name"] = mp.model_name();
        op.params["feature_columns"] = csv(mp.feature_columns());
        op.params["output_columns"] = csv(mp.output_columns());
        // The output columns (names + types) so the runtime builds typed cells. The
        // node schema is input columns then the OUTPUT columns; the last N are ours.
        std::vector<RowColumn> out_cols;
        const auto sch = mp.schema();
        const int nout = static_cast<int>(mp.output_columns().size());
        for (int i = sch->num_fields() - nout; i < sch->num_fields(); ++i) {
            out_cols.push_back(RowColumn{sch->field(i)->name(), sch->field(i)->type()});
        }
        op.params["output_schema"] = serialize_row_schema(out_cols);
        // Provider config, namespaced so it cannot collide with the op's own params.
        for (const auto& [k, v] : mp.model_properties()) {
            op.params["model." + k] = v;
        }
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "VectorSearch") {
        // SQL-native AI: vector_search_row bounded-loads the vector table into an
        // in-memory index at open() and emits, per input row, its top_k nearest
        // rows + a score. The vector table's connector props are threaded namespaced
        // so the runtime can build the bounded source itself.
        const auto& vs = static_cast<const LogicalVectorSearch&>(node);
        std::string input_id = compile_node(vs.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("VECTOR_SEARCH requires format='json' Row channel");
        }
        auto csv = [](const std::vector<std::string>& v) {
            std::string out;
            for (std::size_t i = 0; i < v.size(); ++i) {
                if (i > 0) {
                    out += ',';
                }
                out += v[i];
            }
            return out;
        };
        const TableDef& vtab = vs.vector_table();
        // Resolve the vector table to a bounded Row source (the ANALYZE mechanism):
        // this throws for a string-backed / bridged connector, giving the v1
        // "corpus must be a Row-native bounded connector (file/parquet)" restriction
        // for free. The runtime operator rebuilds this source at open() to load +
        // index the corpus. spec.params already carries the serialised schema_columns.
        const ScanSourceSpec corpus = row_scan_source_spec(vtab);
        cluster::OperatorSpec op;
        op.id = "vsearch_" + std::to_string(next_id++);
        op.type = "vector_search_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        op.params["vector_source_factory"] = corpus.type;
        for (const auto& [k, v] : corpus.params) {
            op.params["vector_table." + k] = v;  // namespaced corpus source build params
        }
        op.params["query_column"] = vs.query_column();
        op.params["index_column"] = vs.index_column();
        op.params["top_k"] = std::to_string(vs.top_k());
        op.params["metric"] = vs.metric();
        if (vs.corpus_refresh_ms() > 0) {
            op.params["corpus_refresh_ms"] = std::to_string(vs.corpus_refresh_ms());
        }
        op.params["vector_columns"] = csv(vs.vector_columns());
        if (!vs.filter_eq().empty()) {
            op.params["filter_eq"] = vs.filter_eq();
        }
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "WindowAggregate") {
        const auto& agg = static_cast<const LogicalWindowAggregate&>(node);
        std::string input_id = compile_node(agg.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("windowed aggregation requires format='json' Row channel");
        }
        const auto& w = agg.window();

        // Insert row_compute_key upstream so the routing
        // layer hash-partitions by the group keys. It is a
        // multi-column hash so GROUP BY a, b lands every
        // (a, b) tuple on the same subtask at par > 1.
        if (!agg.group_keys().empty()) {
            std::string keys_csv;
            for (std::size_t i = 0; i < agg.group_keys().size(); ++i) {
                if (i > 0)
                    keys_csv += ',';
                keys_csv += agg.group_keys()[i];
            }
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = std::move(keys_csv);
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }

        cluster::OperatorSpec op;
        op.id = "agg_" + std::to_string(next_id++);
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (!agg.group_keys().empty())
            op.key_by = "row_key";
        if (agg.group_keys().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }
        op.params["time_column"] = w.time_column;
        switch (w.kind) {
            case WindowSpec::Kind::Tumble:
                op.type = "tumbling_window_row";
                op.params["size_ms"] = std::to_string(w.size_ms);
                break;
            case WindowSpec::Kind::Hop:
                op.type = "hopping_window_row";
                op.params["size_ms"] = std::to_string(w.size_ms);
                op.params["slide_ms"] = std::to_string(w.slide_ms);
                break;
            case WindowSpec::Kind::Session:
                op.type = "session_window_row";
                op.params["gap_ms"] = std::to_string(w.gap_ms);
                break;
            case WindowSpec::Kind::Cumulate:
                op.type = "cumulate_window_row";
                op.params["size_ms"] = std::to_string(w.size_ms);
                op.params["step_ms"] = std::to_string(w.step_ms);
                break;
        }

        // group_keys: comma-separated list.
        std::string keys_csv;
        for (std::size_t i = 0; i < agg.group_keys().size(); ++i) {
            if (i > 0)
                keys_csv += ',';
            keys_csv += agg.group_keys()[i];
        }
        op.params["group_keys"] = std::move(keys_csv);

        // group_key_outputs: the output column name per group key (parallel to
        // group_keys), so the aggregate emits the key under its SELECT alias.
        // Absent => the runtime falls back to the raw group_keys names.
        if (!agg.key_output_names().empty()) {
            std::string key_outs_csv;
            for (std::size_t i = 0; i < agg.key_output_names().size(); ++i) {
                if (i > 0)
                    key_outs_csv += ',';
                key_outs_csv += agg.key_output_names()[i];
            }
            op.params["group_key_outputs"] = std::move(key_outs_csv);
        }

        // window_start_output / window_end_output: the output column name for
        // each projected window bound (so SELECT window_start AS st emits "st").
        // Absent => the runtime emits the bound under its literal name.
        if (!agg.window_start_output().empty())
            op.params["window_start_output"] = agg.window_start_output();
        if (!agg.window_end_output().empty())
            op.params["window_end_output"] = agg.window_end_output();

        // aggregates: JSON array of {name, fn, input_column}.
        clink::config::JsonArray arr;
        for (const auto& a : agg.aggregates()) {
            clink::config::JsonObject obj;
            obj["name"] = clink::config::JsonValue{a.output_name};
            obj["fn"] = clink::config::JsonValue{a.agg_fn};
            obj["input_column"] = clink::config::JsonValue{a.input_column};
            obj["distinct"] = clink::config::JsonValue{a.distinct};
            obj["separator"] = clink::config::JsonValue{a.separator};
            obj["percentile"] = clink::config::JsonValue{a.percentile};
            arr.emplace_back(std::move(obj));
        }
        op.params["aggregates"] = clink::config::JsonValue{std::move(arr)}.serialize(0);

        // Late-data handling: a grace band that holds a window open past its end
        // and an opt-in side stream for fully-late records. Both are declared on
        // the source table and threaded here to the window op.
        if (auto al = first_source_property(agg.input(), "allowed_lateness_ms"); !al.empty())
            op.params["allowed_lateness_ms"] = al;
        if (auto lr = first_source_property(agg.input(), "late_records_to_dlq"); !lr.empty())
            op.params["late_records_to_dlq"] = lr;

        // The windowed aggregate's typed output schema, for enable_columnar_output()
        // to promote if this node's consumers can take a columnar batch. The
        // session window has no born-columnar fire yet, so it is not offered one.
        //
        // The node's schema is the RELATIONAL output, but a fired pane also always
        // carries its window bounds (finalize_window_ sets both unconditionally,
        // whether or not the query selected them). They have to be declared here or
        // the operator would refuse the schema as incomplete - which is exactly what
        // it should do, since a column list missing a produced field would silently
        // drop it. Names must match the operator's effective ones, hence the same
        // defaults the factory applies for an absent param.
        if (agg.schema() != nullptr && w.kind != WindowSpec::Kind::Session) {
            auto cols = row_columns_of_schema(*agg.schema());
            const std::string ws =
                agg.window_start_output().empty() ? "window_start" : agg.window_start_output();
            const std::string we =
                agg.window_end_output().empty() ? "window_end" : agg.window_end_output();
            for (const auto& name : {ws, we}) {
                const bool present = std::any_of(
                    cols.begin(), cols.end(), [&](const RowColumn& c) { return c.name == name; });
                if (!present) {
                    cols.push_back(RowColumn{name, arrow::int64()});
                }
            }
            // The second Row layout, as for the join's schema above.
            op.params[kOutputSchemaKey] = serialize_row_schema(cols, RowLayout::V2);
        }

        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Union") {
        // UNION ALL. Compile both sides on the same Row
        // channel and feed both into the union_row co-op. Schema is
        // identical to either side (binder validates).
        const auto& un = static_cast<const LogicalUnion&>(node);
        if (ch != Channel::Row) {
            unsupported("UNION ALL requires format='json' Row channel");
        }
        std::string left_id = compile_node(un.left(), ch, spec, next_id, async_agg);
        std::string right_id = compile_node(un.right(), ch, spec, next_id, async_agg);
        // UNION ALL matches columns by position, and its rows take the
        // union's own column names. A Row carries its fields by name, so a
        // side whose names differ is renamed on its way in; union_row passes
        // rows through, and a side that reached it under its own names
        // arrived with every column whose name differed missing, read
        // downstream as NULL.
        const auto rename_to_union = [&](std::string side_id, const LogicalPlan& side) {
            const auto from = side.schema();
            const auto to = un.schema();
            if (from == nullptr || to == nullptr || from->num_fields() != to->num_fields() ||
                from->field_names() == to->field_names()) {
                return side_id;
            }
            const auto csv = [](const std::vector<std::string>& names) {
                std::string out;
                for (const auto& n : names) {
                    out += (out.empty() ? "" : ",") + n;
                }
                return out;
            };
            cluster::OperatorSpec bind;
            bind.id = "unibind_" + std::to_string(next_id++);
            bind.type = "row_bind_columns";
            bind.inputs = {std::move(side_id)};
            bind.out_channel = std::string{kChannelRow};
            bind.params["select_columns"] = csv(from->field_names());
            bind.params["sink_columns"] = csv(to->field_names());
            std::string id = bind.id;
            spec.ops.push_back(std::move(bind));
            return id;
        };
        left_id = rename_to_union(std::move(left_id), un.left());
        right_id = rename_to_union(std::move(right_id), un.right());
        cluster::OperatorSpec op;
        op.id = "uni_" + std::to_string(next_id++);
        op.type = "union_row";
        op.inputs = {std::move(left_id), std::move(right_id)};
        op.out_channel = std::string{kChannelRow};
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "SetOp") {
        // INTERSECT / EXCEPT (distinct). Key both sides by their own
        // columns (positional: set ops match by position, not name, so
        // the keyer hashes values in column order) so equal rows
        // co-partition, then a set_op_row co-op tracks per-key presence
        // and emits the distinct result. INTERSECT is insert-only;
        // EXCEPT is changelog (emit a left row, retract when the right
        // later produces the same row).
        const auto& so = static_cast<const LogicalSetOp&>(node);
        if (ch != Channel::Row) {
            unsupported("set operation requires format='json' Row channel on both sides");
        }
        std::string left_id = compile_node(so.left(), ch, spec, next_id, async_agg);
        std::string right_id = compile_node(so.right(), ch, spec, next_id, async_agg);

        auto all_columns_csv = [](const std::shared_ptr<arrow::Schema>& s) {
            std::string out;
            for (int i = 0; s && i < s->num_fields(); ++i) {
                if (i > 0)
                    out += ',';
                out += s->field(i)->name();
            }
            return out;
        };
        const std::string left_cols = all_columns_csv(so.left().schema());
        const std::string right_cols = all_columns_csv(so.right().schema());
        auto emit_key = [&](const std::string& input, const std::string& cols) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {input};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = cols;
            std::string id = keyer.id;
            spec.ops.push_back(std::move(keyer));
            return id;
        };
        left_id = emit_key(left_id, left_cols);
        right_id = emit_key(right_id, right_cols);

        cluster::OperatorSpec op;
        op.id = "setop_" + std::to_string(next_id++);
        op.type = "set_op_row";
        stamp_state_ttl(op, node);
        op.inputs = {std::move(left_id), std::move(right_id)};
        op.out_channel = std::string{kChannelRow};
        op.key_by = "row_key";
        op.params["mode"] = so.is_except() ? "except" : "intersect";
        op.params["all"] = so.is_all() ? "true" : "false";
        op.params["left_columns"] = left_cols;
        op.params["right_columns"] = right_cols;
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "TopN") {
        const auto& topn = static_cast<const LogicalTopN&>(node);
        std::string input_id = compile_node(topn.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("ORDER BY requires format='json' Row channel");
        }
        cluster::OperatorSpec op;
        op.id = "tpn_" + std::to_string(next_id++);
        op.type = "top_n_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        std::string cols_csv;
        std::string descs_csv;
        for (std::size_t i = 0; i < topn.sort_columns().size(); ++i) {
            if (i > 0) {
                cols_csv += ',';
                descs_csv += ',';
            }
            cols_csv += topn.sort_columns()[i];
            descs_csv += topn.sort_descending()[i] ? "1" : "0";
        }
        op.params["sort_columns"] = std::move(cols_csv);
        op.params["sort_descending"] = std::move(descs_csv);
        op.params["count"] = std::to_string(topn.count());
        if (topn.offset() > 0) {
            op.params["offset"] = std::to_string(topn.offset());
        }
        // A total order has no per-subtask decomposition: fanned out, each
        // subtask would emit its own top n over its own shard - n *
        // parallelism rows, none of them the global answer. Must run on a
        // single subtask (see kForcedSingletonParam).
        op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Limit") {
        // LIMIT n. Pass-through schema; runtime emits the
        // first n records and drops the rest. The count is GLOBAL - "ten
        // rows" in the SQL means ten rows in the result - so the operator
        // must see the whole stream: fanned out it would emit n rows PER
        // SUBTASK. Forced to a single subtask below.
        const auto& lim = static_cast<const LogicalLimit&>(node);
        std::string input_id = compile_node(lim.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("LIMIT requires format='json' Row channel");
        }
        cluster::OperatorSpec op;
        op.id = "lim_" + std::to_string(next_id++);
        op.type = "limit_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        op.params["count"] = std::to_string(lim.count());
        if (lim.offset() > 0) {
            op.params["offset"] = std::to_string(lim.offset());
        }
        op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        // Valid SQL, honest report: without ORDER BY the standard leaves
        // WHICH n rows implementation-dependent, and this implementation
        // keeps the first to arrive at the singleton - an order a parallel
        // upstream does not reproduce across a replay. TopN is not marked:
        // its sort pins the result (up to ties, noted in its own docs).
        op.params[std::string{cluster::kOpDeterminismParam}] =
            "nondeterministic:LIMIT without ORDER BY keeps the first-arriving rows, and "
            "arrival order is not reproducible across a replay when any upstream runs in "
            "parallel";
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Distinct") {
        // Dedupe by every input column. For parallelism > 1
        // we must keyBy all columns so each unique row lands on a
        // deterministic subtask and the per-subtask seen-set is
        // sufficient. String-channel DISTINCT is not yet supported.
        const auto& d = static_cast<const LogicalDistinct&>(node);
        std::string input_id = compile_node(d.input(), ch, spec, next_id, async_agg);
        if (ch != Channel::Row) {
            unsupported("SELECT DISTINCT requires format='json' Row channel");
        }
        auto in_schema = d.input().schema();
        std::string columns_csv;
        for (int i = 0; in_schema && i < in_schema->num_fields(); ++i) {
            if (i > 0)
                columns_csv += ',';
            columns_csv += in_schema->field(i)->name();
        }
        if (!columns_csv.empty()) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = columns_csv;
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }
        cluster::OperatorSpec op;
        op.id = "dst_" + std::to_string(next_id++);
        op.type = "distinct_row";
        stamp_state_ttl(op, node);
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        op.key_by = "row_key";
        // The dedup columns: distinct_row builds its checkpointed per-row
        // KeyedState key from these with the same encoding row_compute_key
        // hashes, so the seen-marker routes to the record's key-group.
        op.params["columns"] = std::move(columns_csv);
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Filter") {
        const auto& filter = static_cast<const LogicalFilter&>(node);
        std::string input_id = compile_node(filter.input(), ch, spec, next_id, async_agg);
        cluster::OperatorSpec op;
        op.id = "filt_" + std::to_string(next_id++);
        op.type = ch == Channel::Row ? "filter_row_predicate" : "filter_string_predicate";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{channel_name(ch)};
        op.params["predicate"] = filter.predicate_json();
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "AsyncMap") {
        // Lower a registered async lookup to the
        // async_lookup_row runtime operator. The operator drives the
        // Row -> async::Task<Row> coroutine looked up by function_name
        // in AsyncFunctionRegistry::global(). Row channel only (the
        // enrichment is whole-row).
        const auto& amap = static_cast<const LogicalAsyncMap&>(node);
        std::string input_id = compile_node(amap.input(), ch, spec, next_id, async_agg);
        cluster::OperatorSpec op;
        op.id = "async_" + std::to_string(next_id++);
        op.type = "async_lookup_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{channel_name(ch)};
        op.params["function_name"] = amap.function_name();
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Project") {
        const auto& proj = static_cast<const LogicalProject&>(node);
        std::string input_id = compile_node(proj.input(), ch, spec, next_id, async_agg);
        cluster::OperatorSpec op;
        op.id = "proj_" + std::to_string(next_id++);
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{channel_name(ch)};

        const auto& outputs = proj.outputs();
        // identity_string fast path: single output that's a bare
        // {"col": "<source-name>"} reference into a single-column
        // string-channel scan. Anything else takes the project_row
        // path even on the string channel - we promote to Row.
        bool is_string_identity = ch == Channel::String && outputs.size() == 1 &&
                                  outputs[0].expr_json.find("\"col\"") != std::string::npos &&
                                  outputs[0].expr_json.find("\"op\"") == std::string::npos;
        if (is_string_identity) {
            op.type = "identity_string";
        } else if (ch == Channel::String) {
            unsupported(
                "string-channel projection must be the single source column; declare "
                "format='json' to use multi-column / expression projections");
        } else {
            // Row channel: emit project_row with the outputs JSON.
            clink::config::JsonArray arr;
            arr.reserve(outputs.size());
            for (const auto& o : outputs) {
                clink::config::JsonObject obj;
                obj["name"] = clink::config::JsonValue{o.name};
                obj["expr"] = clink::config::parse(o.expr_json);
                arr.emplace_back(std::move(obj));
            }
            op.type = "project_row";
            op.params["outputs"] = clink::config::JsonValue{std::move(arr)}.serialize(0);
        }
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "Sink") {
        const auto& sink = static_cast<const LogicalSink&>(node);
        const auto& table = sink.table();
        if (ch == Channel::String)
            check_string_channel_table(table);
        std::string input_id = compile_node(sink.input(), ch, spec, next_id, async_agg);

        if (ch == Channel::Row) {
            auto binding = row_sink_binding_for(table);
            // json_non_finite goes to whichever op writes the JSON: the bridge
            // when there is one, else the sink itself (through build_params).
            const auto non_finite = sink_json_non_finite(
                table, binding.bridge_op.empty() ? binding.source_or_sink_op : binding.bridge_op);
            std::string before_sink = std::move(input_id);
            // The sink-boundary schema contract: what a sink writes is the
            // TABLE's declared schema, not the row's internal one. The
            // SELECT's output columns bind POSITIONALLY to
            // the declared columns - rename a binder-synthesised _colN or a
            // bound-projected window_start to the declared name, and drop
            // every field the declaration does not have (a windowed
            // aggregate's unprojected window bounds ride the row otherwise).
            // Emitted unconditionally for every Row-channel sink: the JSON
            // family serialises the bound row verbatim, the file sink too,
            // and the typed batcher sinks pick fields BY NAME from the
            // declared schema, so an unrenamed _colN silently writes null
            // there. The bind takes a columnar batch as it is: it renames and
            // drops columns on the sidecar without building rows, so a sink
            // that takes the sidecar (blackhole, native ClickHouse) sees no row at all, and a
            // row-only sink materialises once, in the sink, as it would have
            // without the bind. A row batch costs one rebuild per record here.
            {
                const auto in_schema = sink.input().schema();
                std::vector<std::string> select_names;
                if (in_schema != nullptr) {
                    select_names = in_schema->field_names();
                }
                std::vector<std::string> sink_names;
                sink_names.reserve(table.columns.size());
                for (const auto& c : table.columns) {
                    sink_names.push_back(c.name);
                }
                if (select_names.size() != sink_names.size()) {
                    unsupported("INSERT INTO " + table.name + ": the query produces " +
                                std::to_string(select_names.size()) +
                                " columns but the table "
                                "declares " +
                                std::to_string(sink_names.size()));
                }
                if (!select_names.empty()) {
                    auto csv = [](const std::vector<std::string>& v) {
                        std::string out;
                        for (const auto& s : v) {
                            if (!out.empty())
                                out += ',';
                            out += s;
                        }
                        return out;
                    };
                    cluster::OperatorSpec bind;
                    bind.id = "sinkbind_" + std::to_string(next_id++);
                    bind.type = "row_bind_columns";
                    bind.inputs = {std::move(before_sink)};
                    bind.out_channel = std::string{kChannelRow};
                    bind.params["select_columns"] = csv(select_names);
                    bind.params["sink_columns"] = csv(sink_names);
                    before_sink = bind.id;
                    spec.ops.push_back(std::move(bind));
                }
            }
            // If the connector consumes std::string (kafka_sink_string),
            // emit a bridge first so the Row chain ends with a JSON
            // serialiser before reaching the sink.
            if (!binding.bridge_op.empty()) {
                cluster::OperatorSpec bridge;
                bridge.id = "bridge_" + std::to_string(next_id++);
                bridge.type = binding.bridge_op;
                bridge.inputs = {std::move(before_sink)};
                bridge.out_channel = binding.source_or_sink_channel;
                if (non_finite) {
                    bridge.params[std::string{clink::config::kJsonNonFiniteOption}] = *non_finite;
                }
                if (registry_format_is_binary(table) || is_mongodb_table(table)) {
                    // The JSON only reaches clink's own Avro / Protobuf encoder,
                    // or the MongoDB sink's BSON writer, which read the tagged
                    // form back as the IEEE value.
                    bridge.params["non_finite_form"] = "tagged";
                }
                before_sink = bridge.id;
                spec.ops.push_back(std::move(bridge));
            }
            cluster::OperatorSpec op;
            op.id = "snk_" + std::to_string(next_id++);
            op.type = binding.source_or_sink_op;
            op.inputs = {std::move(before_sink)};
            op.out_channel = binding.source_or_sink_channel;
            op.params = build_params(table);
            if (!binding.bridge_op.empty()) {
                // The bridge wrote the JSON; the sink after it only carries the text.
                op.params.erase(std::string{clink::config::kJsonNonFiniteOption});
            }
            for (const auto& [k, v] : binding.extra_params) {
                op.params[k] = v;  // binding-forced params override passed-through WITH-options
            }
            if (op.type == "delta_row_sink" || op.type == "iceberg_row_sink") {
                // A single-writer table sink: only subtask 0 commits to the
                // table, and a subtask beside it would drop its share of the
                // rows. Kept on one subtask whatever the job's parallelism, with
                // the operators in front fanning in to it.
                op.params[std::string{cluster::kForcedSingletonParam}] = "true";
                op.parallelism = 1;
            }
            if (op.type == "prometheus_sink") {
                // A group's only writer of its metric: each push replaces every
                // series of the metric in the group, so a second subtask would
                // replace the first's series with its own. Kept on one subtask,
                // with the operators in front fanning in to it.
                op.params[std::string{cluster::kForcedSingletonParam}] = "true";
                op.parallelism = 1;
            }
            // #56: tell the sink which columns are DECIMAL(p,s) so it quantises
            // the value to the column scale on assignment and renders clean.
            std::string dec_csv;
            for (const auto& c : table.columns) {
                if (c.type && c.type->id() == arrow::Type::DECIMAL128) {
                    const auto& d = static_cast<const arrow::Decimal128Type&>(*c.type);
                    if (!dec_csv.empty())
                        dec_csv += ',';
                    dec_csv += c.name + ':' + std::to_string(d.scale());
                }
            }
            if (!dec_csv.empty())
                op.params["decimal_columns"] = std::move(dec_csv);
            // Typed-columnar sinks (parquet) build their Arrow batcher from
            // the full column schema; other Row sinks ignore it.
            op.params["schema_columns"] = serialize_row_schema(row_columns_of(table));
            std::string id = op.id;
            spec.ops.push_back(std::move(op));
            return id;
        }
        // A string-channel sink writes each record's text as it is: no JSON is
        // encoded, so the option would do nothing. Refused rather than ignored.
        (void)sink_json_non_finite(table, std::string{});
        cluster::OperatorSpec op;
        op.id = "snk_" + std::to_string(next_id++);
        op.type = string_sink_factory_for(table);
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelString};
        op.params = build_params(table);
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "OverAggregate") {
        // OVER (running) aggregate: key by the partition columns (so
        // par>1 keeps a partition on one subtask) then an
        // over_aggregate_row op that emits one append-only Row per input
        // once the watermark passes its event time.
        const auto& ov = static_cast<const LogicalOverAggregate&>(node);
        if (ch != Channel::Row) {
            unsupported("OVER aggregates require format='json' Row channel");
        }
        std::string input_id = compile_node(ov.input(), ch, spec, next_id, async_agg);
        std::string part_csv;
        for (std::size_t i = 0; i < ov.partition_columns().size(); ++i) {
            if (i > 0)
                part_csv += ',';
            part_csv += ov.partition_columns()[i];
        }
        if (!ov.partition_columns().empty()) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = part_csv;
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }
        cluster::OperatorSpec op;
        op.id = "over_" + std::to_string(next_id++);
        op.type = "over_aggregate_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (!ov.partition_columns().empty())
            op.key_by = "row_key";
        // Unpartitioned: this operator's state covers the whole stream, so it must
        // not be fanned out (see kForcedSingletonParam).
        if (ov.partition_columns().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }

        op.params["partition_columns"] = part_csv;
        op.params["time_column"] = ov.order_time_column();
        clink::config::JsonArray arr;
        for (const auto& o : ov.outputs()) {
            clink::config::JsonObject obj;
            obj["name"] = clink::config::JsonValue{o.output_name};
            obj["fn"] = clink::config::JsonValue{o.fn};
            obj["input_column"] = clink::config::JsonValue{o.input_column};
            obj["lag_offset"] = clink::config::JsonValue{static_cast<std::int64_t>(o.lag_offset)};
            obj["frame_mode"] = clink::config::JsonValue{static_cast<std::int64_t>(o.frame_mode)};
            obj["frame_start"] = clink::config::JsonValue{static_cast<std::int64_t>(o.frame_start)};
            arr.emplace_back(std::move(obj));
        }
        op.params["outputs"] = clink::config::JsonValue{std::move(arr)}.serialize(0);
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "LastNAgg") {
        // Last-N-per-key rolling aggregate: key by the partition columns (so
        // par>1 keeps a key on one subtask) then a last_n_agg_row op that
        // emits a per-key changelog over the most-recent N elements.
        const auto& ln = static_cast<const LogicalLastNAgg&>(node);
        if (ch != Channel::Row) {
            unsupported("last-N window aggregates require format='json' Row channel");
        }
        std::string input_id = compile_node(ln.input(), ch, spec, next_id, async_agg);
        std::string part_csv;
        for (std::size_t i = 0; i < ln.partition_columns().size(); ++i) {
            if (i > 0)
                part_csv += ',';
            part_csv += ln.partition_columns()[i];
        }
        if (!ln.partition_columns().empty()) {
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = part_csv;
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }
        cluster::OperatorSpec op;
        op.id = "lastn_" + std::to_string(next_id++);
        op.type = "last_n_agg_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (!ln.partition_columns().empty())
            op.key_by = "row_key";
        // Unpartitioned: this operator's state covers the whole stream, so it must
        // not be fanned out (see kForcedSingletonParam).
        if (ln.partition_columns().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }

        op.params["partition_columns"] = part_csv;
        op.params["order_column"] = ln.order_column();
        clink::config::JsonArray arr;
        for (const auto& o : ln.outputs()) {
            clink::config::JsonObject obj;
            obj["name"] = clink::config::JsonValue{o.output_name};
            obj["fn"] = clink::config::JsonValue{o.fn};
            obj["input_column"] = clink::config::JsonValue{o.input_column};
            obj["frame_start"] = clink::config::JsonValue{static_cast<std::int64_t>(o.frame_start)};
            arr.emplace_back(std::move(obj));
        }
        op.params["outputs"] = clink::config::JsonValue{std::move(arr)}.serialize(0);
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "TopNPerKey") {
        // row_compute_key over the partition columns
        // (Hash routing keeps a partition's records on one subtask),
        // then top_n_per_key_row co-... single-input op emitting
        // changelog rows tagged via __row_kind.
        const auto& tn = static_cast<const LogicalTopNPerKey&>(node);
        if (ch != Channel::Row) {
            unsupported("ROW_NUMBER TOP-N requires format='json' Row channel");
        }
        std::string input_id = compile_node(tn.input(), ch, spec, next_id, async_agg);
        if (!tn.partition_columns().empty()) {
            std::string keys_csv;
            for (std::size_t i = 0; i < tn.partition_columns().size(); ++i) {
                if (i > 0)
                    keys_csv += ',';
                keys_csv += tn.partition_columns()[i];
            }
            cluster::OperatorSpec keyer;
            keyer.id = "key_" + std::to_string(next_id++);
            keyer.type = "row_compute_key";
            keyer.inputs = {std::move(input_id)};
            keyer.out_channel = std::string{kChannelRow};
            keyer.params["columns"] = std::move(keys_csv);
            input_id = keyer.id;
            spec.ops.push_back(std::move(keyer));
        }
        cluster::OperatorSpec op;
        op.id = "tnpk_" + std::to_string(next_id++);
        op.type = "top_n_per_key_row";
        op.inputs = {std::move(input_id)};
        op.out_channel = std::string{kChannelRow};
        if (!tn.partition_columns().empty())
            op.key_by = "row_key";
        // Unpartitioned: this operator's state covers the whole stream, so it must
        // not be fanned out (see kForcedSingletonParam).
        if (tn.partition_columns().empty()) {
            op.params[std::string{cluster::kForcedSingletonParam}] = "true";
        }

        std::string part_csv;
        for (std::size_t i = 0; i < tn.partition_columns().size(); ++i) {
            if (i > 0)
                part_csv += ',';
            part_csv += tn.partition_columns()[i];
        }
        std::string cols_csv;
        std::string descs_csv;
        for (std::size_t i = 0; i < tn.sort_columns().size(); ++i) {
            if (i > 0) {
                cols_csv += ',';
                descs_csv += ',';
            }
            cols_csv += tn.sort_columns()[i];
            descs_csv += tn.sort_descending()[i] ? "1" : "0";
        }
        op.params["partition_columns"] = std::move(part_csv);
        op.params["sort_columns"] = std::move(cols_csv);
        op.params["sort_descending"] = std::move(descs_csv);
        op.params["count"] = std::to_string(tn.count());
        switch (tn.rank_kind()) {
            case RankKind::RowNumber:
                op.params["rank_kind"] = "row_number";
                break;
            case RankKind::Rank:
                op.params["rank_kind"] = "rank";
                break;
            case RankKind::DenseRank:
                op.params["rank_kind"] = "dense_rank";
                break;
        }
        std::string id = op.id;
        spec.ops.push_back(std::move(op));
        return id;
    }
    if (node.kind() == "RowNumber") {
        // ROW_NUMBER() at the top level isn't a valid
        // runtime shape - emitting per-record ranks over an unbounded
        // stream needs unbounded state. The bounded `WHERE rn <= N`
        // pattern is rewritten into LogicalTopNPerKey;
        // anything else is rejected here with a clear message.
        unsupported(
            "ROW_NUMBER() OVER must be paired with a 'WHERE rn <= N' filter in an enclosing "
            "SELECT");
    }
    unsupported("PhysicalPlanner: unsupported LogicalPlan kind '" + node.kind() + "'");
}

// Find the root scan of a plan tree and decide the channel from its
// table. The whole chain runs on that one channel; the sink table
// must agree (no implicit conversions).
Channel decide_channel(const LogicalPlan& node) {
    if (node.kind() == "Scan") {
        return channel_for_table(static_cast<const LogicalScan&>(node).table());
    }
    auto inputs = node.inputs();
    if (inputs.empty()) {
        unsupported("PhysicalPlanner: cannot determine channel - no scan in plan");
    }
    return decide_channel(*inputs[0]);
}

// Post-pass over the built operator graph: an operator that reads a forced
// singleton without a keyed exchange (no key_by) becomes a forced singleton too,
// transitively, down to the sink. Fanning it out would put a round-robin edge
// behind the singleton, and a singleton's output is often a changelog: a row's
// insert and its later retraction then travel through different subtasks and can
// reach the sink in either order. A retraction that overtakes its insert deletes
// nothing, and the insert survives - a null-aware NOT IN returned a row its
// NULL-bearing subquery had already made UNKNOWN. A keyed consumer keeps its
// fan-out: the hash exchange sends every change to a key down the same path, so
// per-key order holds.
static void propagate_forced_singletons(cluster::JobGraphSpec& spec) {
    // An input ref may carry a split-branch (".N") or side-output ("::tag") suffix.
    auto bare = [](const std::string& raw) {
        if (const auto colons = raw.find("::"); colons != std::string::npos) {
            return raw.substr(0, colons);
        }
        const auto dot = raw.rfind('.');
        if (dot != std::string::npos && dot + 1 < raw.size() &&
            raw.find_first_not_of("0123456789", dot + 1) == std::string::npos) {
            return raw.substr(0, dot);
        }
        return raw;
    };
    std::unordered_set<std::string> singles;
    for (const auto& op : spec.ops) {
        if (cluster::is_forced_singleton(op)) {
            singles.insert(op.id);
        }
    }
    for (bool changed = !singles.empty(); changed;) {
        changed = false;
        for (auto& op : spec.ops) {
            if (!op.key_by.empty() || singles.contains(op.id)) {
                continue;
            }
            for (const auto& raw : op.inputs) {
                if (singles.contains(bare(raw))) {
                    op.params[std::string{cluster::kForcedSingletonParam}] = "true";
                    op.parallelism = 1;
                    singles.insert(op.id);
                    changed = true;
                    break;
                }
            }
        }
    }
}

// Post-pass over the built operator graph: mark every aggregate_row that feeds a
// changelog-CONSUMING op (a netting/upsert sink, or a retraction-aware join) so
// it emits update_before/update_after instead of an append snapshot. Walks back
// from each consumer through changelog-preserving pass-through ops to the first
// aggregate_row on that input. Opt-in by construction: an aggregate whose output
// only reaches append sinks is never marked, so append pipelines are unchanged.
void mark_changelog_producers(cluster::JobGraphSpec& spec) {
    std::unordered_map<std::string, std::size_t> by_id;
    for (std::size_t i = 0; i < spec.ops.size(); ++i) {
        by_id[spec.ops[i].id] = i;
    }
    auto is_consumer = [](const std::string& t) {
        // aggregate_row consumes a changelog (fold_into_ is retraction-aware), so a
        // STACKED aggregate (an aggregate over another aggregate, e.g. AVG over a
        // per-key MAX) needs the inner one to emit a changelog - else the outer
        // double-counts the inner's intermediate upsert values.
        return t == "changelog_net_sink" || t == "equi_join_row" || t == "aggregate_row" ||
               t == "last_n_agg_row";
    };
    auto is_passthrough = [](const std::string& t) {
        // Ops that forward __row_kind unchanged. union_row is multi-input, so the
        // walk below follows ALL inputs of a pass-through, not just the first.
        // row_bind_columns is the sink-boundary schema binding (item 78): it
        // renames and drops COLUMNS but carries __row_kind through verbatim.
        return t == "row_compute_key" || t == "filter_row_predicate" || t == "project_row" ||
               t == "identity_row" || t == "assign_timestamps_row" || t == "union_row" ||
               t == "async_lookup_join_row" || t == "row_bind_columns";
    };
    // Walk back (breadth-first over all inputs) from each `start` through
    // pass-throughs, marking every aggregate_row reached. The graph is a DAG;
    // marking is idempotent, so a diamond merely re-marks. The iteration guard is
    // a runaway backstop.
    auto mark_from = [&](const std::string& start) {
        std::vector<std::string> work{start};
        std::size_t guard = 0;
        const std::size_t cap = spec.ops.size() * 4 + 16;
        while (!work.empty() && guard++ < cap) {
            const std::string cur = work.back();
            work.pop_back();
            auto it = by_id.find(cur);
            if (it == by_id.end()) {
                continue;
            }
            auto& up = spec.ops[it->second];
            if (up.type == "aggregate_row") {
                up.params["emit_changelog"] = "true";
                continue;
            }
            if (is_passthrough(up.type)) {
                for (const auto& in : up.inputs) {
                    work.push_back(in);
                }
            }
            // else: not a pass-through and not an aggregate: stop this branch.
        }
    };
    for (const auto& op : spec.ops) {
        if (!is_consumer(op.type)) {
            continue;
        }
        for (const auto& in_id : op.inputs) {
            mark_from(in_id);
        }
    }
}

}  // namespace

// Born-columnar operator output: promote a producer's stashed output schema to
// the live `columnar_output` param when, and only when, every consumer of that
// producer can ingest a columnar batch.
//
// The gate is about SPEED, not correctness. An operator emitting columnar always
// attaches the lazy row decoder, so a row consumer still sees the right rows - it
// just pays the Arrow build and then the materialise, which is strictly worse
// than having been handed rows. So the decision belongs here, where the whole
// chain is visible, rather than in an operator that cannot see its consumer.
//
// The sink-boundary bind (row_bind_columns) sits in front of every Row-channel
// sink and passes a columnar batch on as it is, so what it is worth depends on
// the sink behind it. It counts as a columnar consumer only when every op it
// feeds is a sink that takes a columnar batch without building rows; in front
// of any other sink, promoting the producer would buy an Arrow build that the
// sink then materialises.
void enable_columnar_output(cluster::JobGraphSpec& spec) {
    // Diagnostic A/B lever, mirroring CLINK_DISABLE_COLUMNAR for the ingest side:
    // =1 keeps every operator's output row-form. It can only make the engine
    // slower and cannot change results, since the row path is the authoritative
    // one the columnar carrier is proved against.
    if (const char* off = std::getenv("CLINK_DISABLE_COLUMNAR_OUTPUT");
        off != nullptr && std::string_view{off} == "1") {
        for (auto& op : spec.ops) {
            op.params.erase(kOutputSchemaKey);
        }
        return;
    }
    // id -> the ops taking it as input. An op with no consumer at all is the
    // sink itself, or a dead end, and promotes nothing.
    std::unordered_map<std::string, std::vector<const cluster::OperatorSpec*>> consumers;
    for (const auto& op : spec.ops) {
        for (const auto& in : op.inputs) {
            consumers[in].push_back(&op);
        }
    }
    // Sinks that answer the terminal hook (Sink::supports_columnar) and take the
    // batch from its arrays without building a Row. This list must track
    // supports_columnar() on the Row-channel sinks; the bind counts only in
    // front of these.
    auto is_columnar_sink = [](const std::string& t) {
        return t == "blackhole_sink_row" || t == "clickhouse_native_sink";
    };
    // Operators whose process_columnar ingests a sidecar without materialising,
    // and the columnar sinks. This list must track supports_columnar() in
    // install.cpp: an op wrongly listed here costs performance (its input
    // materialises anyway), an op wrongly missing costs an optimisation, and
    // neither changes results.
    auto ingests_columnar = [&](const cluster::OperatorSpec& c) {
        const std::string& t = c.type;
        // "window_row" is NOT an operator type. It is the param-error prefix the
        // window factory prints, and it never matched anything here; the three
        // types that actually build WindowRowOp (which does implement
        // process_columnar) were absent, so every producer in front of a
        // TUMBLING window - the shape nexmark q12 uses - was held back to row
        // output for nothing. row_bind_columns declares the hook as well, and
        // counts only in front of a columnar sink.
        if (t == "filter_row_predicate" || t == "project_row" || t == "row_compute_key" ||
            t == "aggregate_row" || t == "tumbling_window_row" || t == "hopping_window_row" ||
            t == "cumulate_window_row" || t == "session_window_row" ||
            t == "assign_timestamps_row" || is_columnar_sink(t)) {
            return true;
        }
        if (t == "row_bind_columns") {
            const auto it = consumers.find(c.id);
            return it != consumers.end() && !it->second.empty() &&
                   std::all_of(
                       it->second.begin(), it->second.end(), [&](const cluster::OperatorSpec* s) {
                           return is_columnar_sink(s->type);
                       });
        }
        return false;
    };
    for (auto& op : spec.ops) {
        auto stashed = op.params.find(kOutputSchemaKey);
        if (stashed == op.params.end()) {
            continue;
        }
        std::string schema = std::move(stashed->second);
        op.params.erase(stashed);
        // An OUTER join marks every row it emits with a changelog kind, which the
        // declared output schema has no column for, so it is row-form by
        // construction. (An INNER join fed a retraction bails to row form at
        // runtime; see EquiJoinRowOp::bail_columnar_to_rows_.)
        if (op.params.count("join_type") != 0 && op.params.at("join_type") != "inner") {
            continue;
        }
        const auto it = consumers.find(op.id);
        if (it == consumers.end() || it->second.empty()) {
            continue;  // nothing consumes it at all
        }
        const bool all_columnar =
            std::all_of(it->second.begin(), it->second.end(), [&](const cluster::OperatorSpec* c) {
                return ingests_columnar(*c);
            });
        if (all_columnar) {
            op.params["columnar_output"] = std::move(schema);
        }
    }
}

cluster::JobGraphSpec PhysicalPlanner::compile(const LogicalSink& root) const {
    const auto t0 = std::chrono::steady_clock::now();
    cluster::JobGraphSpec spec;
    int next_id = 0;
    // Reject a malformed plan (a null child anywhere) before anything walks the
    // tree - decide_channel/compile_node both dereference children unconditionally,
    // so this must run first. A well-formed plan never trips it; it converts a
    // mid-rewrite optimizer failure (null slot) into a clean error, not a crash.
    require_no_null_children(root);

    // Bounded-state gate. Runs before any compilation work: a query that
    // will exhaust the worker should be refused at plan time, not after
    // it has been deployed and has spent an afternoon growing.
    //
    // A windowless GROUP BY over an unbounded source keeps one accumulator
    // per group for the life of the job; SELECT DISTINCT keeps every
    // distinct row it has ever seen; an unwindowed join keeps both sides.
    // Over a bounded input all three are fine, which is why the gate asks
    // about the sources rather than banning the constructs.
    {
        auto report = check_plan_bounded_state(root, allow_unbounded_state_);
        if (!report.ok()) {
            // -1: the finding is about the plan as a whole, not a source
            // position, and inventing one would point somewhere wrong.
            throw TranslationError(report.error_message(), /*cursor_position=*/-1);
        }
        if (report.used_unsafe_override) {
            // Prominent, and counted. An operator needs to be able to find
            // every job on their cluster that is running without a bound.
            clink::metrics::sql::unbounded_state_override();
            clink::log::warn(
                "sql.bounded_state",
                "this query runs with ALLOW UNBOUNDED STATE: its state is not bounded by a "
                "window, a TTL, or a finite input, and will grow for as long as the job runs");
        }
    }

    // Determine the channel from the source side first; cross-check
    // against the sink so users get a clear error before deploy time.
    Channel ch = decide_channel(root);
    Channel sink_ch = channel_for_table(root.table());
    if (ch != sink_ch) {
        // The two sides have to agree on what a record is. Say which table is
        // which and what to declare, since the table at fault is whichever one
        // the author did not mean as lines of text.
        const TableDef* source = first_scanned_table(root);
        const TableDef& text_side = ch == Channel::String && source ? *source : root.table();
        std::string message = "the source and the sink disagree on what a record is: ";
        if (source != nullptr) {
            message += "source " + channel_reason(*source, ch) + ", and ";
        }
        message += "sink " + channel_reason(root.table(), sink_ch) +
                   ". To read or write typed rows, add format='json' to '" + text_side.name +
                   "'; to pass whole lines through, give both tables one TEXT column and no "
                   "format";
        unsupported(message);
    }
    const std::string sink_id = compile_node(root, ch, spec, next_id, async_state_for_aggregation_);
    // Capture column-level lineage from the bound tree (column context is lost
    // once the spec is lowered to operators). Best-effort; empty for shapes it
    // cannot trace.
    spec.column_lineage = capture_column_lineage(root, sink_id);
    mark_changelog_producers(spec);
    decide_cdc_unheld_deletes(spec);
    fuse_cdc_sources(spec);
    share_readers(spec);
    propagate_forced_singletons(spec);
    enable_columnar_output(spec);
    // Every operator in this spec is planner-emitted engine code: wall-clock
    // and random functions were rejected at bind time, and the operators
    // that reach outside the job (ML_PREDICT over http, async lookups) are
    // identifiable from their specs. The delivery-guarantee analyser reads
    // this as "an absence of nondeterminism marks means deterministic",
    // where a plugin-built graph's absence means unknown.
    spec.determinism_coverage = "sql-planner";
    spec.validate();
    const auto dt =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0)
            .count();
    clink::metrics::sql::physical_plan_completed(static_cast<std::uint64_t>(dt));
    return spec;
}

ScanSourceSpec row_scan_source_spec(const TableDef& table) {
    auto binding = row_source_binding_for(table);  // throws for unsupported connectors
    if (!binding.bridge_op.empty()) {
        unsupported("ANALYZE: table " + table.name + " uses connector '" +
                    require_property(table, "connector") +
                    "', a string-channel source that needs a string->row bridge and is not a "
                    "bounded scan; ANALYZE supports bounded Row sources (file/json, parquet)");
    }
    ScanSourceSpec spec;
    spec.type = binding.source_or_sink_op;
    spec.params = build_params(table);
    std::string dec_csv;
    for (const auto& c : table.columns) {
        if (c.type && c.type->id() == arrow::Type::DECIMAL128) {
            const auto& d = static_cast<const arrow::Decimal128Type&>(*c.type);
            if (!dec_csv.empty()) {
                dec_csv += ',';
            }
            dec_csv += c.name + ':' + std::to_string(d.scale());
        }
    }
    if (!dec_csv.empty()) {
        spec.params["decimal_columns"] = std::move(dec_csv);
    }
    spec.params["schema_columns"] = serialize_row_schema(row_columns_of(table));
    return spec;
}

cluster::JobGraphSpec merge_statement_set(std::vector<cluster::JobGraphSpec> specs) {
    cluster::JobGraphSpec out;
    if (specs.empty()) {
        return out;
    }
    clink::config::JsonObject lineage;
    std::set<std::string> udfs;
    for (std::size_t n = 0; n < specs.size(); ++n) {
        auto& spec = specs[n];
        const std::string prefix = "s" + std::to_string(n) + "_";
        const auto renamed = [&](const std::string& ref) {
            return prefix + ref;  // "id", "id.N" and "id::tag" keep their suffix
        };
        for (auto& op : spec.ops) {
            op.id = renamed(op.id);
            for (auto& in : op.inputs) {
                in = renamed(in);
            }
            out.ops.push_back(std::move(op));
        }
        if (!spec.column_lineage.empty()) {
            try {
                const auto v = clink::config::parse(spec.column_lineage);
                if (v.is_object()) {
                    for (const auto& [sink, edges] : v.as_object()) {
                        lineage[prefix + sink] = edges;
                    }
                }
            } catch (const std::exception&) {
            }
        }
        for (auto& u : spec.udfs) {
            if (udfs.insert(u.name).second) {
                out.udfs.push_back(std::move(u));
            }
        }
        // The SQL planner declares no expected state versions or shapes; a
        // spec that did keeps the first one's.
        if (out.expected_state_versions.empty()) {
            out.expected_state_versions = spec.expected_state_versions;
        }
        if (out.expected_state_fingerprints.empty()) {
            out.expected_state_fingerprints = spec.expected_state_fingerprints;
        }
        if (out.determinism_coverage.empty()) {
            out.determinism_coverage = spec.determinism_coverage;
        }
    }
    if (!lineage.empty()) {
        out.column_lineage = clink::config::JsonValue{std::move(lineage)}.serialize(0);
    }
    fuse_cdc_sources(out);
    share_readers(out);
    propagate_forced_singletons(out);
    return out;
}

std::vector<std::string> declare_rescale_bounds(cluster::JobGraphSpec& spec,
                                                std::uint32_t max_parallelism) {
    std::vector<std::string> declared;
    if (max_parallelism == 0) {
        return declared;
    }
    if (max_parallelism > kNumKeyGroups) {
        throw std::invalid_argument("max parallelism " + std::to_string(max_parallelism) +
                                    " exceeds the " + std::to_string(kNumKeyGroups) +
                                    " key groups a keyed operator's state is split into");
    }
    // Each kind's state is shown to split and merge across a rescale in
    // tests/test_sql_runtime.cpp (WindowRescale, SqlOperatorRescale). A window
    // with allowed lateness fires again for a late row, which revises what it
    // emitted; the interval join's OUTER kinds pad an unmatched row once, at
    // eviction; MATCH_RECOGNIZE emits a match once; DISTINCT emits a row's first
    // occurrence.
    auto emits_inserts_only = [](const cluster::OperatorSpec& op) {
        const std::string& t = op.type;
        if (t == "tumbling_window_row" || t == "hopping_window_row" || t == "cumulate_window_row" ||
            t == "session_window_row") {
            const auto it = op.params.find("allowed_lateness_ms");
            return it == op.params.end() || it->second.empty() || it->second == "0";
        }
        return t == "interval_join_row" || t == "match_recognize_row" || t == "distinct_row";
    };
    for (auto& op : spec.ops) {
        if (op.key_by.empty() || cluster::is_forced_singleton(op) || !emits_inserts_only(op)) {
            continue;
        }
        if (op.parallelism > max_parallelism) {
            throw std::invalid_argument("max parallelism " + std::to_string(max_parallelism) +
                                        " is below the parallelism " +
                                        std::to_string(op.parallelism) + " of operator '" + op.id +
                                        "'");
        }
        op.min_parallelism = 1;
        op.max_parallelism = max_parallelism;
        // Alone in its chain, so a rescale changes its parallelism without
        // splitting a chain the replan could not restore.
        op.params[std::string{cluster::kChainAloneParam}] = "true";
        declared.push_back(op.id);
    }
    return declared;
}

}  // namespace clink::sql
