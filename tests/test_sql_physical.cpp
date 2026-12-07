#include <algorithm>
#include <set>
#include <sstream>

#include <gtest/gtest.h>

#include "clink/cluster/job_graph.hpp"
#include "clink/config/json.hpp"
#include "clink/sql/binder.hpp"
#include "clink/sql/catalog.hpp"
#include "clink/sql/join_reorder.hpp"
#include "clink/sql/materialized_view.hpp"
#include "clink/sql/optimizer.hpp"
#include "clink/sql/parser.hpp"
#include "clink/sql/physical_plan.hpp"
#include "clink/sql/row_columnar_batcher.hpp"
#include "clink/sql/script_runner.hpp"

namespace clink::sql {

namespace {

void register_text(Catalog& cat,
                   const char* name,
                   const std::string& connector,
                   const std::string& path) {
    std::string sql = std::string("CREATE TABLE ") + name + " (line TEXT) WITH (connector='" +
                      connector + "', path='" + path + "')";
    auto s = parse(sql);
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
}

std::unique_ptr<LogicalPlan> bind_insert(const Catalog& cat, const char* sql) {
    Binder b(cat);
    return b.bind_insert(std::get<ast::InsertStmt>(parse(sql).statements[0]));
}

void register_json(Catalog& cat,
                   const char* name,
                   const std::string& cols,
                   const std::string& opts) {
    std::string sql = "CREATE TABLE " + std::string(name) + " " + cols +
                      " WITH (connector='file', format='json', path='/tmp/" + name + ".ndjson'" +
                      (opts.empty() ? "" : ", " + opts) + ")";
    auto s = parse(sql);
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
}

const cluster::OperatorSpec* find_op(const cluster::JobGraphSpec& spec, const std::string& type) {
    for (const auto& op : spec.ops) {
        if (op.type == type)
            return &op;
    }
    return nullptr;
}

}  // namespace

TEST(SqlPhysical, FileSourceFileSinkCompilesToThreeOps) {
    Catalog cat;
    register_text(cat, "src_t", "file", "/tmp/in.txt");
    register_text(cat, "dst_t", "file", "/tmp/out.txt");
    auto plan = bind_insert(&cat == &cat ? cat : cat, "INSERT INTO dst_t SELECT line FROM src_t");
    auto& sink = static_cast<const LogicalSink&>(*plan);

    PhysicalPlanner pp;
    auto spec = pp.compile(sink);
    ASSERT_EQ(spec.ops.size(), 3u);

    const auto* src = find_op(spec, "file_text_source");
    const auto* proj = find_op(spec, "identity_string");
    const auto* snk = find_op(spec, "file_text_sink");
    ASSERT_NE(src, nullptr);
    ASSERT_NE(proj, nullptr);
    ASSERT_NE(snk, nullptr);

    EXPECT_EQ(src->params.at("path"), "/tmp/in.txt");
    EXPECT_EQ(snk->params.at("path"), "/tmp/out.txt");
    // connector= must NOT survive into op params (it was the factory selector).
    EXPECT_EQ(src->params.count("connector"), 0u);
    EXPECT_EQ(snk->params.count("connector"), 0u);

    // The proj's input is the src, and the snk's input is the proj.
    ASSERT_EQ(proj->inputs.size(), 1u);
    EXPECT_EQ(proj->inputs[0], src->id);
    ASSERT_EQ(snk->inputs.size(), 1u);
    EXPECT_EQ(snk->inputs[0], proj->id);
    EXPECT_EQ(src->out_channel, "string");
}

// ---- projection pushdown onto the JSON bridge --------------------------------------
//
// The hint used to be written only onto the SOURCE op. For a Kafka JSON table the source is
// kafka_source_string, which emits raw text and cannot act on it, so the one operator that
// could - the columnar JSON bridge - never saw it and a query reading two of six columns
// decoded, carried and shuffled all six.

// The bridge gets the projection, and schema_columns stays at FULL declared width. That
// pairing is the whole safety property: the decoder's faithfulness gate needs the complete
// schema, and narrowing it would make unprojected fields look undeclared, bail every batch
// and make the columnar path slower than not having it.
TEST(SqlPhysical, ProjectionReachesTheJsonBridgeWithoutNarrowingTheSchema) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE bid (auction BIGINT, bidder BIGINT, price BIGINT, channel VARCHAR, "
        "url VARCHAR, dt BIGINT) WITH (connector='kafka', format='json', topic='b', "
        "brokers='x:9092', event_time_column='dt');"
        "CREATE TABLE o (bidder BIGINT, c BIGINT) WITH (connector='blackhole');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = optimize(bind_insert(
        cat,
        "INSERT INTO o SELECT bidder, COUNT(*) FROM bid GROUP BY TUMBLE(dt, INTERVAL '10' "
        "SECOND), bidder"));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* bridge = find_op(spec, "json_string_to_row_columnar");
    ASSERT_NE(bridge, nullptr);
    ASSERT_EQ(bridge->params.count("projected_columns"), 1u)
        << "the bridge is the only op able to act on the projection and must receive it";
    const auto proj = bridge->params.at("projected_columns");
    EXPECT_NE(proj.find("bidder"), std::string::npos);
    EXPECT_NE(proj.find("dt"), std::string::npos) << "the event-time column must survive";
    EXPECT_EQ(proj.find("channel"), std::string::npos) << "channel is unused and should be dropped";
    EXPECT_EQ(proj.find("url"), std::string::npos) << "url is unused and should be dropped";

    // The declared schema must NOT be narrowed.
    ASSERT_EQ(bridge->params.count("schema_columns"), 1u);
    const auto schema = bridge->params.at("schema_columns");
    for (const char* col : {"auction", "bidder", "price", "channel", "url", "dt"}) {
        EXPECT_NE(schema.find(col), std::string::npos)
            << col
            << " vanished from schema_columns; the faithfulness gate needs the full "
               "declared schema or every batch bails and the columnar path is abandoned";
    }
}

// The safety property that matters most: the projection must cover every column any
// DOWNSTREAM op names. If it misses one, that op silently reads a column that is no longer
// there - the timestamp assigner losing its column would put every record on processing
// time, which is a wrong answer rather than a slow one.
TEST(SqlPhysical, ProjectionCoversEveryColumnDownstreamOpsReference) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE bid (auction BIGINT, bidder BIGINT, price BIGINT, channel VARCHAR, "
        "url VARCHAR, dt BIGINT) WITH (connector='kafka', format='json', topic='b', "
        "brokers='x:9092', event_time_column='dt');"
        "CREATE TABLE o (bidder BIGINT, c BIGINT) WITH (connector='blackhole');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    // Several shapes, because each wires a different set of column-naming ops between the
    // bridge and the sink.
    for (const char* q :
         {"INSERT INTO o SELECT bidder, COUNT(*) FROM bid GROUP BY TUMBLE(dt, INTERVAL '10' "
          "SECOND), bidder",
          "INSERT INTO o SELECT bidder, SUM(price) FROM bid GROUP BY TUMBLE(dt, INTERVAL '5' "
          "SECOND), bidder",
          "INSERT INTO o SELECT bidder, COUNT(*) FROM bid WHERE price > 10 GROUP BY "
          "TUMBLE(dt, INTERVAL '10' SECOND), bidder",
          // No window and no reference to dt anywhere in the query. The logical analysis
          // therefore does not collect it, and the ONLY thing keeping dt in the projection
          // is set_scan_projection's explicit union of event_time_column - which exists
          // because the assign_timestamps_row op that reads it is invisible to that
          // analysis. Without this shape the assertion below never exercises that union,
          // and starving the timestamp assigner puts every record on processing time: a
          // wrong answer, not a slow one.
          "INSERT INTO o SELECT bidder, price FROM bid"}) {
        auto plan = optimize(bind_insert(cat, q));
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* bridge = find_op(spec, "json_string_to_row_columnar");
        ASSERT_NE(bridge, nullptr) << q;
        auto pit = bridge->params.find("projected_columns");
        if (pit == bridge->params.end() || pit->second.empty()) {
            continue;  // no projection armed for this shape: nothing can be starved
        }
        const std::string proj = pit->second;
        auto kept = [&proj](const std::string& col) {
            // Substring is enough here: the declared names share no prefixes.
            return proj.find(col) != std::string::npos;
        };
        // Every param that names a source column on any op downstream of the bridge.
        for (const auto& op : spec.ops) {
            for (const char* key : {"column", "columns", "time_column", "group_keys"}) {
                auto it = op.params.find(key);
                if (it == op.params.end() || it->second.empty())
                    continue;
                std::stringstream ss(it->second);
                std::string col;
                while (std::getline(ss, col, ',')) {
                    if (col.empty() || col.rfind("__", 0) == 0)
                        continue;  // engine-only synthetic column, not from the source
                    // Only assert for names that are actually source columns.
                    bool declared = false;
                    for (const char* d : {"auction", "bidder", "price", "channel", "url", "dt"}) {
                        if (col == d)
                            declared = true;
                    }
                    if (!declared)
                        continue;
                    EXPECT_TRUE(kept(col))
                        << "query: " << q << "\n  op " << op.type << " param " << key
                        << " names source column '" << col
                        << "' but the projection dropped it - that op will read a column that "
                           "is no longer in the batch";
                }
            }
        }
    }
}

TEST(SqlPhysical, KafkaConnectorMapsToKafkaFactories) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE k_in (msg TEXT) "
        "WITH (connector='kafka', topic='clicks', bootstrap='localhost:9092');"
        "CREATE TABLE k_out (msg TEXT) "
        "WITH (connector='kafka', topic='out', bootstrap='localhost:9092');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO k_out SELECT msg FROM k_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "kafka_source_string"), nullptr);
    EXPECT_NE(find_op(spec, "kafka_sink_string"), nullptr);

    const auto* src = find_op(spec, "kafka_source_string");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("topic"), "clicks");
    EXPECT_EQ(src->params.at("bootstrap"), "localhost:9092");
}

// format='avro' | 'protobuf' | 'json-schema' on a kafka table is Row-channel
// like format='json': the same JSON bridges either side, the format forced
// back onto the connector op (build_params strips it) and every
// schema_registry_* option passed through, so the connector can build the
// registry client and the value codec from the op's params alone. The sink
// carries schema_columns for auto-registration. Any other connector refuses
// the format by name.
TEST(SqlPhysical, KafkaRegistryFormatsRideTheJsonBridgesAndForwardTheirOptions) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE k_avro (id BIGINT, name TEXT, amount DECIMAL(18,2)) "
        "WITH (connector='kafka', format='avro', brokers='b:9092', topic='orders', "
        "schema_registry_url='http://sr:8081', schema_registry_auth='env://SR_AUTH');"
        "CREATE TABLE k_proto (id BIGINT, name TEXT, amount DECIMAL(18,2)) "
        "WITH (connector='kafka', format='protobuf', brokers='b:9092', topic='out', "
        "schema_registry_url='http://sr:8081');"
        "CREATE TABLE k_js (id BIGINT, name TEXT, amount DECIMAL(18,2)) "
        "WITH (connector='kafka', format='json_schema', brokers='b:9092', topic='out2', "
        "schema_registry_url='http://sr:8081', mode='upsert', primary_key='id');"
        "CREATE TABLE f_avro (id BIGINT, name TEXT) "
        "WITH (connector='file', format='avro', path='/tmp/x.avro');"
        "CREATE TABLE f_out (id BIGINT, name TEXT) "
        "WITH (connector='file', format='json', path='/tmp/x.ndjson');");
    for (auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    PhysicalPlanner pp;
    {
        auto plan = bind_insert(cat, "INSERT INTO k_proto SELECT id, name, amount FROM k_avro");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* src = find_op(spec, "kafka_source_string");
        ASSERT_NE(src, nullptr);
        EXPECT_EQ(src->params.at("format"), "avro");
        EXPECT_EQ(src->params.at("topic"), "orders");
        EXPECT_EQ(src->params.at("schema_registry_url"), "http://sr:8081");
        EXPECT_EQ(src->params.at("schema_registry_auth"), "env://SR_AUTH");
        EXPECT_NE(find_op(spec, "json_string_to_row_columnar"), nullptr)
            << "the same bridge as format='json'";
        const auto* snk = find_op(spec, "kafka_sink_string");
        ASSERT_NE(snk, nullptr);
        EXPECT_EQ(snk->params.at("format"), "protobuf");
        EXPECT_EQ(snk->params.at("schema_registry_url"), "http://sr:8081");
        EXPECT_EQ(snk->params.at("schema_columns"), "id:i64;name:str;amount:dec_18_2");
        EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
    }
    {
        // The alias spelling is canonicalised, and the upsert variant carries it too.
        auto plan = bind_insert(cat, "INSERT INTO k_js SELECT id, name, amount FROM k_avro");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* snk = find_op(spec, "kafka_upsert_sink_string");
        ASSERT_NE(snk, nullptr);
        EXPECT_EQ(snk->params.at("format"), "json-schema");
        EXPECT_EQ(snk->params.at("primary_key"), "id");
    }
    {
        auto plan = bind_insert(cat, "INSERT INTO f_out SELECT id, name FROM f_avro");
        try {
            pp.compile(static_cast<const LogicalSink&>(*plan));
            FAIL() << "a registry format on connector='file' must be refused";
        } catch (const TranslationError& e) {
            EXPECT_NE(std::string(e.what()).find("format='avro'"), std::string::npos) << e.what();
            EXPECT_NE(std::string(e.what()).find("connector='kafka' only"), std::string::npos)
                << e.what();
        }
    }
}

// connector='websocket' lowers to websocket_source_string; a multi-column
// format='json' table takes the columnar JSON bridge by default (the kafka
// treatment - a live feed's declared schema rides the columnar decode) and
// columnar_decode='false' opts back to the plain row bridge. Source only:
// there is no websocket sink.
TEST(SqlPhysical, WebSocketConnectorMapsToTheStringSourceAndColumnarBridge) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE ws_in (symbol TEXT, px DOUBLE, ts BIGINT) "
        "WITH (connector='websocket', format='json', url='wss://feed.example.test/ws', "
        "subscribe='{\"op\":\"subscribe\"}');"
        "CREATE TABLE ws_row (symbol TEXT, px DOUBLE, ts BIGINT) "
        "WITH (connector='websocket', format='json', url='ws://feed.example.test/ws', "
        "columnar_decode='false');"
        "CREATE TABLE f_out (symbol TEXT, px DOUBLE, ts BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/ws_out.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[2]));

    PhysicalPlanner pp;
    {
        auto plan = bind_insert(cat, "INSERT INTO f_out SELECT symbol, px, ts FROM ws_in");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* src = find_op(spec, "websocket_source_string");
        ASSERT_NE(src, nullptr);
        EXPECT_EQ(src->params.at("url"), "wss://feed.example.test/ws");
        EXPECT_EQ(src->params.at("subscribe"), "{\"op\":\"subscribe\"}");
        EXPECT_NE(find_op(spec, "json_string_to_row_columnar"), nullptr);
    }
    {
        auto plan = bind_insert(cat, "INSERT INTO f_out SELECT symbol, px, ts FROM ws_row");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        ASSERT_NE(find_op(spec, "websocket_source_string"), nullptr);
        EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);
        EXPECT_EQ(find_op(spec, "json_string_to_row_columnar"), nullptr);
    }
}

// A source-only connector requested as a sink is refused at compile time
// with the role named - never planned into a factory that does not exist.
TEST(SqlPhysical, ASourceOnlyConnectorRequestedAsASinkIsRefused) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE f_in (symbol TEXT, px DOUBLE) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE ws_out (symbol TEXT, px DOUBLE) "
        "WITH (connector='websocket', format='json', url='ws://feed.example.test/ws');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));

    PhysicalPlanner pp;
    auto plan = bind_insert(cat, "INSERT INTO ws_out SELECT symbol, px FROM f_in");
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
        FAIL() << "a websocket sink was planned; websocket is source-only";
    } catch (const TranslationError& e) {
        // The diagnostic names the role and the offending connector, and
        // lists the connectors that CAN sink this format.
        const std::string msg = e.what();
        EXPECT_NE(msg.find("sink"), std::string::npos) << msg;
        EXPECT_NE(msg.find("'websocket'"), std::string::npos) << msg;
        EXPECT_NE(msg.find("requires connector="), std::string::npos)
            << "the diagnostic offers no alternatives: " << msg;
    }
}

// connector='rabbitmq' lowers to rabbitmq_source_string / rabbitmq_sink_string (string channel)
// via the json_string_to_row + row_to_json_string bridges, carrying queue/routing_key/host.
TEST(SqlPhysical, RabbitMqConnectorMapsToAmqpFactories) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE r_in (msg TEXT) "
        "WITH (connector='rabbitmq', host='mq', queue='events');"
        "CREATE TABLE r_out (msg TEXT) "
        "WITH (connector='rabbitmq', host='mq', routing_key='out');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO r_out SELECT msg FROM r_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "rabbitmq_source_string");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("queue"), "events");
    EXPECT_EQ(src->params.at("host"), "mq");
    const auto* snk = find_op(spec, "rabbitmq_sink_string");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("routing_key"), "out");
}

// connector='nats' lowers to nats_source_string / nats_sink_string (string channel) via the
// json_string_to_row + row_to_json_string bridges, carrying subject/url.
TEST(SqlPhysical, NatsConnectorMapsToJetStreamFactories) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE n_in (msg TEXT) "
        "WITH (connector='nats', url='nats://mq:4222', subject='events');"
        "CREATE TABLE n_out (msg TEXT) "
        "WITH (connector='nats', url='nats://mq:4222', subject='out');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO n_out SELECT msg FROM n_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "nats_source_string");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("subject"), "events");
    EXPECT_EQ(src->params.at("url"), "nats://mq:4222");
    const auto* snk = find_op(spec, "nats_sink_string");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("subject"), "out");
}

// connector='pulsar' lowers to pulsar_source_string / pulsar_sink_string (string channel) via
// the json_string_to_row + row_to_json_string bridges, carrying topic/service_url.
TEST(SqlPhysical, PulsarConnectorMapsToPulsarFactories) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE p_in (msg TEXT) "
        "WITH (connector='pulsar', service_url='pulsar://mq:6650', topic='events');"
        "CREATE TABLE p_out (msg TEXT) "
        "WITH (connector='pulsar', service_url='pulsar://mq:6650', topic='out');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO p_out SELECT msg FROM p_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "pulsar_source_string");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("topic"), "events");
    EXPECT_EQ(src->params.at("service_url"), "pulsar://mq:6650");
    const auto* snk = find_op(spec, "pulsar_sink_string");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("topic"), "out");
}

// connector='cassandra' (sink only) lowers to cassandra_sink_string via the row_to_json_string
// bridge, carrying keyspace/table/contact_points.
TEST(SqlPhysical, CassandraConnectorSinkLowersToJsonInsertSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE cs_out (a BIGINT) WITH (connector='cassandra', format='json', "
        "contact_points='cass', keyspace='ks', table='events');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO cs_out SELECT a FROM src_t");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "cassandra_sink_string");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("keyspace"), "ks");
    EXPECT_EQ(snk->params.at("table"), "events");
    EXPECT_EQ(snk->params.at("contact_points"), "cass");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// Wave 2 inc1: a kafka json table with columnar_decode='true' swaps the
// row-form JSON bridge for the columnar one, and the columnar bridge must
// carry the declared schema so it can build typed Arrow columns.
TEST(SqlPhysical, KafkaColumnarDecodeOptionEmitsColumnarBridgeWithSchema) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE k_in (a BIGINT, b DOUBLE, c VARCHAR) "
        "WITH (connector='kafka', format='json', topic='t', bootstrap='localhost:9092', "
        "columnar_decode='true');"
        "CREATE TABLE f_out (a BIGINT, b DOUBLE, c VARCHAR) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO f_out SELECT a, b, c FROM k_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* bridge = find_op(spec, "json_string_to_row_columnar");
    ASSERT_NE(bridge, nullptr);
    EXPECT_EQ(find_op(spec, "json_string_to_row"), nullptr);
    ASSERT_EQ(bridge->params.count("schema_columns"), 1u);
    EXPECT_FALSE(bridge->params.at("schema_columns").empty());
}

// connector='http' sink lowers to the http_sink (string channel) via the
// row_to_json_string bridge, carrying the WITH params (url/path). The http
// table is format='json' (Row channel) so it bridges to the string sink.
TEST(SqlPhysical, HttpConnectorSinkLowersToHttpSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE out_h (a BIGINT) "
        "WITH (connector='http', format='json', url='http://collector:8080', path='/ingest', "
        "bulk_format='ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_h SELECT a FROM src_t");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "http_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("url"), "http://collector:8080");
    EXPECT_EQ(snk->params.at("path"), "/ingest");
    // The framing key is "bulk_format" (NOT "format", which is the channel
    // selector and is stripped by build_params); it must reach the factory.
    EXPECT_EQ(snk->params.at("bulk_format"), "ndjson");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);  // Row -> JSON string bridge
}

// connector='elasticsearch'/'opensearch' lower to their bulk sinks (string
// channel) via the row_to_json_string bridge, carrying index/url/document_id.
TEST(SqlPhysical, ElasticsearchConnectorSinkLowersToBulkSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE es_out (a BIGINT) WITH (connector='elasticsearch', format='json', "
        "url='http://es:9200', index='logs', document_id='a');"
        "CREATE TABLE os_out (a BIGINT) WITH (connector='opensearch', format='json', "
        "url='http://os:9200', index='logs');");
    for (int i = 0; i < 3; ++i) {
        cat.register_table(
            std::get<ast::CreateTableStmt>(s.statements[static_cast<std::size_t>(i)]));
    }

    auto es_plan = bind_insert(cat, "INSERT INTO es_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto es_spec = pp.compile(static_cast<const LogicalSink&>(*es_plan));
    const auto* es = find_op(es_spec, "elasticsearch_sink");
    ASSERT_NE(es, nullptr);
    EXPECT_EQ(es->params.at("url"), "http://es:9200");
    EXPECT_EQ(es->params.at("index"), "logs");
    EXPECT_EQ(es->params.at("document_id"), "a");
    EXPECT_NE(find_op(es_spec, "row_to_json_string"), nullptr);

    auto os_plan = bind_insert(cat, "INSERT INTO os_out SELECT a FROM src_t");
    PhysicalPlanner pp2;
    auto os_spec = pp2.compile(static_cast<const LogicalSink&>(*os_plan));
    EXPECT_NE(find_op(os_spec, "opensearch_sink"), nullptr);
}

// connector='influxdb' lowers to the influxdb_sink (string channel) via the
// row_to_json_string bridge, carrying url/org/bucket/token/measurement/tags.
TEST(SqlPhysical, InfluxDbConnectorSinkLowersToLineProtocolSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE ix_out (a BIGINT) WITH (connector='influxdb', format='json', "
        "url='http://influx:8086', org='o', bucket='b', token='t', measurement='m', "
        "tags='host');");
    for (int i = 0; i < 2; ++i) {
        cat.register_table(
            std::get<ast::CreateTableStmt>(s.statements[static_cast<std::size_t>(i)]));
    }

    auto plan = bind_insert(cat, "INSERT INTO ix_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* ix = find_op(spec, "influxdb_sink");
    ASSERT_NE(ix, nullptr);
    EXPECT_EQ(ix->params.at("url"), "http://influx:8086");
    EXPECT_EQ(ix->params.at("org"), "o");
    EXPECT_EQ(ix->params.at("bucket"), "b");
    EXPECT_EQ(ix->params.at("measurement"), "m");
    EXPECT_EQ(ix->params.at("tags"), "host");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// connector='splunk_hec' lowers to the splunk_hec_sink (string channel) via the
// row_to_json_string bridge, carrying url/token/index.
TEST(SqlPhysical, SplunkHecConnectorSinkLowersToHecSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE sp_out (a BIGINT) WITH (connector='splunk_hec', format='json', "
        "url='https://splunk:8088', token='abc', index='main');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO sp_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "splunk_hec_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("url"), "https://splunk:8088");
    EXPECT_EQ(snk->params.at("token"), "abc");
    EXPECT_EQ(snk->params.at("index"), "main");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// connector='http_poll' source lowers to the http_poll_source (string channel)
// bridged to Row via json_string_to_row, carrying url/cursor_field.
TEST(SqlPhysical, HttpPollConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE api_in (a BIGINT) WITH (connector='http_poll', format='json', "
        "url='http://api:8080', path='/items', cursor_field='a');"
        "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM api_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "http_poll_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("url"), "http://api:8080");
    EXPECT_EQ(src->params.at("cursor_field"), "a");
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);  // string -> Row bridge
}

// The JSON bridge after a string-channel source takes the table's on_decode_error,
// its name and the source operator's, so a record it cannot decode fails or is
// dropped as the table says, and is named. Without the option the bridge takes no
// param and drops by default; the columnar Kafka bridge is handed the same.
TEST(SqlPhysical, TheJsonBridgeTakesTheTablesDecodeErrorPolicy) {
    const auto bridge_of = [](const std::string& ddl, const char* bridge_type) {
        Catalog cat;
        auto s = parse(ddl +
                       "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
                       "path='/tmp/o.ndjson');");
        cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
        cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
        auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM src_t");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* bridge = find_op(spec, bridge_type);
        EXPECT_NE(bridge, nullptr) << bridge_type;
        return bridge == nullptr ? std::map<std::string, std::string>{} : bridge->params;
    };
    const auto dropping = bridge_of(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='http_poll', format='json', "
        "url='http://api:8080', on_decode_error='drop');",
        "json_string_to_row");
    EXPECT_EQ(dropping.at("on_decode_error"), "drop");
    EXPECT_EQ(dropping.at("table"), "src_t");
    EXPECT_EQ(dropping.at("source"), "http_poll_source");
    const auto unset = bridge_of(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='http_poll', format='json', "
        "url='http://api:8080');",
        "json_string_to_row");
    EXPECT_EQ(unset.count("on_decode_error"), 0U);
    EXPECT_EQ(unset.at("table"), "src_t");
    const auto columnar = bridge_of(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='kafka', format='json', topic='t', "
        "on_decode_error='drop');",
        "json_string_to_row_columnar");
    EXPECT_EQ(columnar.at("on_decode_error"), "drop");
    EXPECT_EQ(columnar.at("source"), "kafka_source_string");
}

// connector='kinesis' source lowers to the kinesis_source (string channel)
// bridged to Row via json_string_to_row.
TEST(SqlPhysical, KinesisConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE kin_in (a BIGINT) WITH (connector='kinesis', format='json', "
        "stream='events');"
        "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM kin_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "kinesis_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("stream"), "events");
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);  // string -> Row bridge
}

// connector='kinesis' / 'firehose' lower to their sinks (string channel) via the
// row_to_json_string bridge, carrying stream/delivery_stream + partition_key.
TEST(SqlPhysical, KinesisAndFirehoseConnectorSinksLower) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE kin_out (a BIGINT) WITH (connector='kinesis', format='json', "
        "stream='events', partition_key='a');"
        "CREATE TABLE fh_out (a BIGINT) WITH (connector='firehose', format='json', "
        "delivery_stream='dstream');");
    for (int i = 0; i < 3; ++i) {
        cat.register_table(
            std::get<ast::CreateTableStmt>(s.statements[static_cast<std::size_t>(i)]));
    }
    PhysicalPlanner pp;
    auto kin = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO kin_out SELECT a FROM src_t")));
    const auto* ks = find_op(kin, "kinesis_sink");
    ASSERT_NE(ks, nullptr);
    EXPECT_EQ(ks->params.at("stream"), "events");
    EXPECT_EQ(ks->params.at("partition_key"), "a");
    EXPECT_NE(find_op(kin, "row_to_json_string"), nullptr);

    PhysicalPlanner pp2;
    auto fh = pp2.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO fh_out SELECT a FROM src_t")));
    const auto* fs = find_op(fh, "firehose_sink");
    ASSERT_NE(fs, nullptr);
    EXPECT_EQ(fs->params.at("delivery_stream"), "dstream");
}

// connector='dynamodb' lowers to the dynamodb_sink (string channel) via the
// row_to_json_string bridge, carrying table/partition_key/sort_key.
TEST(SqlPhysical, DynamoDbConnectorSinkLowersToBatchWriteSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE dd_out (a BIGINT) WITH (connector='dynamodb', format='json', "
        "table='events', partition_key='a', region='eu-west-1');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO dd_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "dynamodb_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("table"), "events");
    EXPECT_EQ(snk->params.at("partition_key"), "a");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// connector='redis' source lowers to the redis_source (string channel) bridged
// to Row via json_string_to_row, carrying stream/group.
TEST(SqlPhysical, RedisConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE rds_in (a BIGINT) WITH (connector='redis', format='json', "
        "stream='events', group='g');"
        "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM rds_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "redis_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("stream"), "events");
    EXPECT_EQ(src->params.at("group"), "g");
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);  // string -> Row bridge
}

// connector='redis' sink lowers to the redis_sink (string channel) via the
// row_to_json_string bridge, carrying stream.
TEST(SqlPhysical, RedisConnectorSinkLowersToXaddSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE rds_out (a BIGINT) WITH (connector='redis', format='json', "
        "stream='events');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO rds_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "redis_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("stream"), "events");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// connector='pubsub' source lowers to the pubsub_source (string channel) bridged
// to Row via json_string_to_row, carrying project/subscription.
TEST(SqlPhysical, PubSubConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE ps_in (a BIGINT) WITH (connector='pubsub', format='json', "
        "project='p', subscription='sub1');"
        "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM ps_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "pubsub_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("project"), "p");
    EXPECT_EQ(src->params.at("subscription"), "sub1");
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);  // string -> Row bridge
}

// connector='pubsub' sink lowers to the pubsub_sink (string channel) via the
// row_to_json_string bridge, carrying project/topic. exactly-once is rejected.
TEST(SqlPhysical, PubSubConnectorSinkLowersToPublishSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE ps_out (a BIGINT) WITH (connector='pubsub', format='json', "
        "project='p', topic='t1');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO ps_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "pubsub_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("project"), "p");
    EXPECT_EQ(snk->params.at("topic"), "t1");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// M4: connector='postgres' SINK lowers to postgres_sink (string channel) via the
// row_to_json_string bridge, carrying the on_conflict knob; columns derive from
// the declared schema (no columns= needed). The old rejection is gone.
TEST(SqlPhysical, PostgresConnectorSinkLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT, b VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE pg_out (a BIGINT, b VARCHAR) WITH (connector='postgres', format='json', "
        "conninfo='host=pg', table='events', on_conflict='update', conflict_columns='a');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pg_out SELECT a, b FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "postgres_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("table"), "events");
    EXPECT_EQ(snk->params.at("on_conflict"), "update");
    EXPECT_FALSE(snk->params.at("schema_columns").empty());  // factory derives columns
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// A TIMESTAMP reaches the JSON SQL sinks as epoch milliseconds; the planner
// names the TIMESTAMP columns of a PostgreSQL or MySQL table so the sink writes
// them as timestamps, and names none for a table that has none.
TEST(SqlPhysical, PostgresAndMysqlSinksAreToldWhichColumnsAreTimestamps) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT, at TIMESTAMP(3), seen TIMESTAMP(3) WITH TIME ZONE, d DATE) "
        "WITH (connector='file', format='json', path='/tmp/i.ndjson');"
        "CREATE TABLE pg_out (a BIGINT, at TIMESTAMP(3), seen TIMESTAMP(3) WITH TIME ZONE, d DATE) "
        "WITH (connector='postgres', format='json', conninfo='host=pg', table='events');"
        "CREATE TABLE pg_eo (a BIGINT, at TIMESTAMP(3), seen TIMESTAMP(3) WITH TIME ZONE, d DATE) "
        "WITH (connector='postgres', format='json', conninfo='host=pg', table='events', "
        "delivery_guarantee='exactly_once');"
        "CREATE TABLE my_out (a BIGINT, at TIMESTAMP(3), seen TIMESTAMP(3) WITH TIME ZONE, d DATE) "
        "WITH (connector='mysql', format='json', host='my', table='events');"
        "CREATE TABLE pg_plain (a BIGINT, d DATE) "
        "WITH (connector='postgres', format='json', conninfo='host=pg', table='plain');");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    PhysicalPlanner pp;
    for (const auto& [table, op_type] :
         std::vector<std::pair<std::string, std::string>>{{"pg_out", "postgres_sink"},
                                                          {"pg_eo", "postgres_2pc_sink"},
                                                          {"my_out", "mysql_sink"}}) {
        const std::string sql = "INSERT INTO " + table + " SELECT a, at, seen, d FROM src_t";
        auto spec = pp.compile(static_cast<const LogicalSink&>(*bind_insert(cat, sql.c_str())));
        const auto* snk = find_op(spec, op_type);
        ASSERT_NE(snk, nullptr) << op_type;
        EXPECT_EQ(snk->params.at("timestamp_columns"), "at:ts,seen:tstz") << op_type;
    }
    auto plain = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO pg_plain SELECT a, d FROM src_t")));
    EXPECT_EQ(find_op(plain, "postgres_sink")->params.count("timestamp_columns"), 0U);
}

// clink mode='upsert' (changelog) is NOT silently accepted for postgres - use the
// on_conflict='update' WITH-option instead.
TEST(SqlPhysical, PostgresConnectorSinkRejectsChangelogUpsert) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE pg_out (a BIGINT) WITH (connector='postgres', format='json', "
        "conninfo='host=pg', table='events', mode='upsert');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    EXPECT_ANY_THROW({
        auto plan = bind_insert(cat, "INSERT INTO pg_out SELECT a FROM src_t");
        PhysicalPlanner pp;
        pp.compile(static_cast<const LogicalSink&>(*plan));
    });
}

// M2: connector='clickhouse' SOURCE lowers to clickhouse_source (JSON objects on
// the string channel) bridged to Row via json_string_to_row.
TEST(SqlPhysical, ClickHouseConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE ch_in (a BIGINT, b VARCHAR) WITH (connector='clickhouse', format='json', "
        "query='SELECT a, b FROM events', host='ch');"
        "CREATE TABLE out_f (a BIGINT, b VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a, b FROM ch_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    ASSERT_NE(find_op(spec, "clickhouse_source"), nullptr);
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);
}

// M3: connector='postgres' SOURCE lowers to postgres_source (JSON objects on the
// string channel) bridged to Row via json_string_to_row.
TEST(SqlPhysical, PostgresConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pg_in (a BIGINT, b VARCHAR) WITH (connector='postgres', format='json', "
        "conninfo='host=pg', query='SELECT a, b FROM events');"
        "CREATE TABLE out_f (a BIGINT, b VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a, b FROM pg_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    ASSERT_NE(find_op(spec, "postgres_source"), nullptr);
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);
}

// M5: connector='postgres' mode='cdc' + format='json' lowers to the CDC JSON
// source (flat change events) bridged to Row.
TEST(SqlPhysical, PostgresCdcOnRowPathLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pg_in (id BIGINT, name VARCHAR) WITH (connector='postgres', format='json', "
        "mode='cdc', conninfo='host=pg', slot_name='s');"
        "CREATE TABLE out_f (id BIGINT, name VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT id, name FROM pg_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    ASSERT_NE(find_op(spec, "postgres_cdc_source"), nullptr);
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);
}

// The CDC source reads one replication slot, so it runs as one subtask whatever
// the job's parallelism, and so does every unkeyed operator behind it (its
// changes stay in order per key). It carries the declared SQL types and the
// key from a PRIMARY KEY constraint, which the contract converts and checks by.
TEST(SqlPhysical, PostgresCdcSourceIsASingletonWithItsTypesAndKey) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pg_in (id BIGINT PRIMARY KEY, amount DECIMAL(12, 2), at TIMESTAMP(3) WITH "
        "TIME ZONE, name VARCHAR) WITH (connector='postgres', format='json', mode='cdc', "
        "changelog_mode='append', conninfo='host=pg', slot_name='s', publication_names='p', "
        "\"table\"='public.t');"
        "CREATE TABLE out_f (id BIGINT, name VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT id, name FROM pg_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "postgres_cdc_source");
    ASSERT_NE(src, nullptr);
    EXPECT_TRUE(cluster::is_forced_singleton(*src));
    EXPECT_EQ(src->parallelism, 1);
    EXPECT_EQ(src->params.at("declared_types"),
              "id:BIGINT;amount:DECIMAL(12, 2);at:TIMESTAMP(3) WITH TIME ZONE;name:VARCHAR");
    EXPECT_EQ(src->params.at("primary_key"), "id");
    // Unkeyed operators behind it are singletons too.
    for (const auto& op : spec.ops) {
        if (op.key_by.empty()) {
            EXPECT_TRUE(cluster::is_forced_singleton(op)) << op.type << " fans out behind the slot";
        }
    }
}

// keep_rows='true': the row-keeping stage sits between the table's JSON bridge
// and the rest of the plan, keyed by the primary key, one subtask like the
// source. In upsert mode it passes on deletes of keys it holds no row for only
// when everything behind it applies rows by key.
TEST(SqlPhysical, PostgresCdcKeepRowsPlacesTheRowKeepingStage) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pg_in (id BIGINT PRIMARY KEY, status VARCHAR, amount DOUBLE) WITH ("
        "connector='postgres', format='json', mode='cdc', changelog_mode='upsert', "
        "keep_rows='true', conninfo='host=pg', slot_name='s', publication_names='p', "
        "\"table\"='public.t');"
        "CREATE TABLE replica (id BIGINT PRIMARY KEY, status VARCHAR) WITH (connector='postgres', "
        "format='json', mode='upsert', conninfo='host=pg', \"table\"='public.r');"
        "CREATE TABLE totals (status VARCHAR PRIMARY KEY, n BIGINT) WITH (connector='postgres', "
        "format='json', mode='upsert', conninfo='host=pg', \"table\"='public.totals');");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    PhysicalPlanner pp;
    const auto replica = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO replica SELECT id, status FROM pg_in WHERE status <> 'x'")));
    const auto* keep = find_op(replica, "cdc_keep_rows_row");
    ASSERT_NE(keep, nullptr);
    EXPECT_EQ(keep->params.at("key_columns"), "id");
    EXPECT_EQ(keep->params.at("changelog_mode"), "upsert");
    EXPECT_EQ(keep->params.at("unheld_deletes"), "emit");
    EXPECT_TRUE(cluster::is_forced_singleton(*keep));
    const auto* bridge = find_op(replica, "json_string_to_row");
    ASSERT_NE(bridge, nullptr);
    ASSERT_EQ(keep->inputs.size(), 1U);
    EXPECT_EQ(keep->inputs[0], bridge->id);

    const auto totals = pp.compile(static_cast<const LogicalSink&>(*bind_insert(
        cat, "INSERT INTO totals SELECT status, COUNT(*) AS n FROM pg_in GROUP BY status")));
    keep = find_op(totals, "cdc_keep_rows_row");
    ASSERT_NE(keep, nullptr);
    EXPECT_EQ(keep->params.at("unheld_deletes"), "drop");

    // Without keep_rows there is no such stage.
    auto plain = parse(
        "CREATE TABLE pg_plain (id BIGINT PRIMARY KEY, status VARCHAR) WITH (connector='postgres', "
        "format='json', mode='cdc', changelog_mode='upsert', conninfo='host=pg', slot_name='s2', "
        "publication_names='p', \"table\"='public.t2');");
    cat.register_table(std::get<ast::CreateTableStmt>(plain.statements[0]));
    const auto without = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO replica SELECT id, status FROM pg_plain")));
    EXPECT_EQ(find_op(without, "cdc_keep_rows_row"), nullptr);
}

// CDC tables on one replication slot share one source, which routes each
// table's rows to its own branch: within one statement (a join) and across the
// INSERTs of an EXECUTE STATEMENT SET. Two jobs naming one slot are refused.
namespace {

Catalog shared_slot_catalog(const std::string& orders_extra = "") {
    Catalog cat;
    const std::string cdc =
        "connector='postgres', format='json', mode='cdc', changelog_mode='upsert', "
        "keep_rows='true', conninfo='host=pg dbname=shop', slot_name='shop', "
        "publication_names='shop'";
    auto s = parse(
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, amount DOUBLE) WITH (" +
        cdc + ", \"table\"='public.orders'" + orders_extra +
        ");"
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR) WITH (" +
        cdc +
        ", \"table\"='public.customers');"
        "CREATE TABLE shown (id BIGINT, name VARCHAR, amount DOUBLE) WITH (connector='print', "
        "format='json');"
        "CREATE TABLE orders_out (id BIGINT PRIMARY KEY, customer_id BIGINT, amount DOUBLE) WITH ("
        "connector='postgres', format='json', mode='upsert', conninfo='host=pg', "
        "\"table\"='public.orders_out');"
        "CREATE TABLE customers_out (id BIGINT PRIMARY KEY, name VARCHAR) WITH ("
        "connector='postgres', format='json', mode='upsert', conninfo='host=pg', "
        "\"table\"='public.customers_out');");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    return cat;
}

std::vector<const cluster::OperatorSpec*> ops_of(const cluster::JobGraphSpec& spec,
                                                 const std::string& type) {
    std::vector<const cluster::OperatorSpec*> out;
    for (const auto& op : spec.ops) {
        if (op.type == type) {
            out.push_back(&op);
        }
    }
    return out;
}

}  // namespace

TEST(SqlPhysical, PostgresCdcTablesOnOneSlotShareOneSource) {
    const Catalog cat = shared_slot_catalog();
    PhysicalPlanner pp;
    const auto spec = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat,
                     "INSERT INTO shown SELECT o.id, c.name, o.amount FROM orders o JOIN "
                     "customers c ON o.customer_id = c.id")));
    const auto sources = ops_of(spec, "postgres_cdc_source");
    ASSERT_EQ(sources.size(), 1U);
    const auto& src = *sources.front();
    EXPECT_EQ(src.params.at("selector_fn"), "postgres_cdc_table");
    EXPECT_EQ(src.params.count("table"), 0U);
    const auto tables = clink::config::parse(src.params.at("tables"));
    ASSERT_TRUE(tables.is_array());
    ASSERT_EQ(tables.as_array().size(), 2U);
    std::vector<std::string> refs;
    for (const auto* bridge : ops_of(spec, "json_string_to_row")) {
        ASSERT_EQ(bridge->inputs.size(), 1U);
        refs.push_back(bridge->inputs.front());
    }
    std::sort(refs.begin(), refs.end());
    EXPECT_EQ(refs, (std::vector<std::string>{src.id + ".0", src.id + ".1"}));
    // Each entry is the table's own: its key and columns.
    for (const auto& e : tables.as_array()) {
        EXPECT_EQ(e.as_object().at("keep_rows").as_string(), "true");
        EXPECT_FALSE(e.as_object().at("declared_types").as_string().empty());
    }
}

TEST(SqlPhysical, PostgresCdcTablesOnOneSlotMustAgreeOnTheSlotsOptions) {
    const Catalog cat = shared_slot_catalog(", snapshot_batch_rows='50'");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(
            *bind_insert(cat,
                         "INSERT INTO shown SELECT o.id, c.name, o.amount FROM orders o JOIN "
                         "customers c ON o.customer_id = c.id")));
        FAIL() << "tables on one slot with different snapshot_batch_rows were fused";
    } catch (const std::exception& e) {
        const std::string what = e.what();
        EXPECT_NE(what.find("snapshot_batch_rows"), std::string::npos) << what;
        EXPECT_NE(what.find("slot shop"), std::string::npos) << what;
    }
}

TEST(SqlPhysical, AStatementSetIsOneJobAndItsCdcTablesShareTheSlot) {
    const Catalog cat = shared_slot_catalog();
    PhysicalPlanner pp;
    std::vector<cluster::JobGraphSpec> specs;
    specs.push_back(pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO orders_out SELECT id, customer_id, amount FROM orders"))));
    specs.push_back(pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat, "INSERT INTO customers_out SELECT id, name FROM customers"))));
    const auto merged = merge_statement_set(std::move(specs));
    std::set<std::string> ids;
    for (const auto& op : merged.ops) {
        EXPECT_TRUE(ids.insert(op.id).second) << "op id " << op.id << " twice";
    }
    ASSERT_EQ(ops_of(merged, "postgres_cdc_source").size(), 1U);
    EXPECT_EQ(ops_of(merged, "postgres_upsert_sink").size() +
                  ops_of(merged, "postgres_upsert_sink_row").size(),
              2U);
    // Every input names an op of the merged job.
    for (const auto& op : merged.ops) {
        for (const auto& in : op.inputs) {
            const auto base = in.substr(0, in.find_first_of(".:"));
            EXPECT_EQ(ids.count(base), 1U) << op.id << " reads " << in;
        }
    }

    // Through the script runner: separate INSERTs on one slot are refused,
    // a statement set is submitted as one job.
    Catalog runner_cat = shared_slot_catalog();
    std::vector<cluster::JobGraphSpec> submitted;
    const SubmitFn submit = [&](const cluster::JobGraphSpec& spec, const std::string&) {
        submitted.push_back(spec);
        return 0;
    };
    std::ostringstream out;
    std::ostringstream err;
    const ScriptIO io{&out, &err};
    EXPECT_NE(run_script("INSERT INTO orders_out SELECT id, customer_id, amount FROM orders;"
                         "INSERT INTO customers_out SELECT id, name FROM customers;",
                         runner_cat,
                         ScriptRunOptions{},
                         io,
                         submit),
              0);
    EXPECT_NE(err.str().find("EXECUTE STATEMENT SET"), std::string::npos) << err.str();
    submitted.clear();
    err.str("");
    EXPECT_EQ(run_script("EXECUTE STATEMENT SET BEGIN "
                         "INSERT INTO orders_out SELECT id, customer_id, amount FROM orders;"
                         "INSERT INTO customers_out SELECT id, name FROM customers; END;",
                         runner_cat,
                         ScriptRunOptions{},
                         io,
                         submit),
              0)
        << err.str();
    ASSERT_EQ(submitted.size(), 1U);
    EXPECT_EQ(ops_of(submitted.front(), "postgres_cdc_source").size(), 1U);
}

// A Kafka table declared shared_reader='true' is read once per job: the
// statements of a set that read it, and a query that reads it twice, take the
// same source, each through its own JSON bridge and projection.
namespace {

Catalog kafka_catalog(const std::string& shared) {
    Catalog cat;
    const std::string kafka =
        "connector='kafka', format='json', brokers='kafka:9092', "
        "group_id='keeper', auto_offset_reset='earliest'";
    auto s = parse(
        "CREATE TABLE transfers (id VARCHAR, src VARCHAR, dst VARCHAR, amount DOUBLE, ts BIGINT) "
        "WITH (" +
        kafka + ", topic='transfers'" + shared +
        ");"
        "CREATE TABLE transfers_late (id VARCHAR, src VARCHAR, dst VARCHAR, amount DOUBLE, "
        "ts BIGINT) WITH (connector='kafka', format='json', brokers='kafka:9092', "
        "group_id='keeper', auto_offset_reset='latest', topic='transfers'" +
        shared +
        ");"
        "CREATE TABLE graph (id VARCHAR, src VARCHAR, dst VARCHAR, amount DOUBLE, ts BIGINT) "
        "WITH (connector='print', format='json');"
        "CREATE TABLE announced (id VARCHAR, ts BIGINT) WITH (connector='print', "
        "format='json');");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    return cat;
}

cluster::JobGraphSpec kafka_statement_set(const Catalog& cat,
                                          const std::string& second_from = "transfers") {
    // Optimised, as a submitted statement is, so each scan carries the
    // projection its statement reads.
    PhysicalPlanner pp;
    std::vector<cluster::JobGraphSpec> specs;
    specs.push_back(pp.compile(static_cast<const LogicalSink&>(
        *optimize(bind_insert(cat, "INSERT INTO graph SELECT * FROM transfers")))));
    const std::string announce = "INSERT INTO announced SELECT id, ts FROM " + second_from;
    specs.push_back(
        pp.compile(static_cast<const LogicalSink&>(*optimize(bind_insert(cat, announce.c_str())))));
    return merge_statement_set(std::move(specs));
}

}  // namespace

TEST(SqlPhysical, AStatementSetReadsAKafkaTableThatAsksForItThroughOneReader) {
    const auto merged = kafka_statement_set(kafka_catalog(", shared_reader='true'"));
    const auto sources = ops_of(merged, "kafka_source_string");
    ASSERT_EQ(sources.size(), 1U);
    const auto& reader = *sources.front();
    // The reader carries no projection: it fetches each message whole, and
    // each statement's bridge decodes what that statement reads.
    EXPECT_EQ(reader.params.count("projected_columns"), 0U);
    const auto bridges = ops_of(merged, "json_string_to_row_columnar");
    ASSERT_EQ(bridges.size(), 2U);
    std::set<std::string> projections;
    for (const auto* bridge : bridges) {
        EXPECT_EQ(bridge->inputs, (std::vector<std::string>{reader.id}));
        projections.insert(bridge->params.count("projected_columns") != 0U
                               ? bridge->params.at("projected_columns")
                               : std::string{"(all)"});
    }
    EXPECT_EQ(projections.size(), 2U) << "each statement keeps its own projection";
    std::set<std::string> ids;
    for (const auto& op : merged.ops) {
        ids.insert(op.id);
    }
    for (const auto& op : merged.ops) {
        for (const auto& in : op.inputs) {
            EXPECT_EQ(ids.count(in.substr(0, in.find_first_of(".:"))), 1U)
                << op.id << " reads " << in;
        }
    }
}

TEST(SqlPhysical, AKafkaTableThatDoesNotAskIsReadOncePerStatement) {
    EXPECT_EQ(ops_of(kafka_statement_set(kafka_catalog("")), "kafka_source_string").size(), 2U);
    EXPECT_EQ(
        ops_of(kafka_statement_set(kafka_catalog(", shared_reader='false'")), "kafka_source_string")
            .size(),
        2U);
}

TEST(SqlPhysical, TablesOverOneTopicThatReadItDifferentlyDoNotShareAReader) {
    // Same topic, a different start: two readers, whatever they ask for.
    const auto merged =
        kafka_statement_set(kafka_catalog(", shared_reader='true'"), "transfers_late");
    EXPECT_EQ(ops_of(merged, "kafka_source_string").size(), 2U);
}

TEST(SqlPhysical, AQueryThatReadsASharedKafkaTableTwiceReadsItOnce) {
    const Catalog cat = kafka_catalog(", shared_reader='true'");
    PhysicalPlanner pp;
    const auto spec = pp.compile(static_cast<const LogicalSink&>(
        *optimize(bind_insert(cat,
                              "INSERT INTO announced SELECT id, ts FROM transfers UNION ALL "
                              "SELECT dst, ts FROM transfers"))));
    EXPECT_EQ(ops_of(spec, "kafka_source_string").size(), 1U);
}

TEST(SqlPhysical, SharedReaderIsRefusedOffKafkaAndOutsideItsValues) {
    Catalog cat;
    const auto check = [&](const std::string& ddl) {
        try {
            const auto s = parse(ddl);
            for (const auto& st : s.statements) {
                cat.register_table(std::get<ast::CreateTableStmt>(st));
            }
            return std::string{};
        } catch (const std::exception& e) {
            return std::string{e.what()};
        }
    };
    const auto off_kafka = check(
        "CREATE TABLE f (line VARCHAR) WITH (connector='file', path='/tmp/x', "
        "shared_reader='true');");
    EXPECT_NE(off_kafka.find("shared_reader applies to connector='kafka'"), std::string::npos)
        << off_kafka;
    const auto bad_value = check(
        "CREATE TABLE k (line VARCHAR) WITH (connector='kafka', brokers='b', topic='t', "
        "shared_reader='yes');");
    EXPECT_NE(bad_value.find("shared_reader"), std::string::npos) << bad_value;
}

// A union side whose column names differ from the union's is renamed by
// position on its way in; a side whose names match passes as it is.
TEST(SqlPhysical, AUnionSideIsRenamedToTheUnionsColumnsOnlyWhenItsNamesDiffer) {
    const Catalog cat = kafka_catalog("");
    PhysicalPlanner pp;
    const auto spec = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat,
                     "INSERT INTO announced SELECT id, ts FROM transfers UNION ALL "
                     "SELECT dst, ts FROM transfers")));
    const auto unions = ops_of(spec, "union_row");
    ASSERT_EQ(unions.size(), 1U);
    std::vector<const cluster::OperatorSpec*> binds;
    for (const auto& in : unions.front()->inputs) {
        for (const auto& op : spec.ops) {
            if (op.id == in && op.type == "row_bind_columns") {
                binds.push_back(&op);
            }
        }
    }
    ASSERT_EQ(binds.size(), 1U) << "only the side named dst is renamed";
    EXPECT_EQ(binds.front()->params.at("select_columns"), "dst,ts");
    EXPECT_EQ(binds.front()->params.at("sink_columns"), "id,ts");

    const auto same = pp.compile(static_cast<const LogicalSink&>(
        *bind_insert(cat,
                     "INSERT INTO announced SELECT id, ts FROM transfers UNION ALL "
                     "SELECT id, ts FROM transfers")));
    for (const auto& in : ops_of(same, "union_row").front()->inputs) {
        for (const auto& op : same.ops) {
            EXPECT_FALSE(op.id == in && op.type == "row_bind_columns") << in;
        }
    }
}

// M1: connector='clickhouse' SINK lowers to clickhouse_sink (string channel) via
// the row_to_json_string bridge, with format=jsoneachrow FORCED by the binding
// (the SQL format='json' channel selector is stripped before the factory).
TEST(SqlPhysical, ClickHouseConnectorSinkLowersWithJsonEachRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT, b VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE ch_out (a BIGINT, b VARCHAR) WITH (connector='clickhouse', format='json', "
        "table='events', host='ch', port='9000');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO ch_out SELECT a, b FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "clickhouse_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("table"), "events");
    EXPECT_EQ(snk->params.at("format"), "jsoneachrow") << "Row path must force JSONEachRow";
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);  // Row -> JSON bridge
}

// insert_format='native' binds the native-protocol sink on the Row channel:
// no JSON bridge, and the declared types ride along as sql_column_types,
// because schema_columns spells TIMESTAMP and DATE as `str`.
TEST(SqlPhysical, ClickHouseInsertFormatNativeBindsTheNativeSinkOnTheRowChannel) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT, b VARCHAR, ts TIMESTAMP(3), d DATE) WITH "
        "(connector='file', format='json', path='/tmp/i.ndjson');"
        "CREATE TABLE ch_out (a BIGINT, b VARCHAR, ts TIMESTAMP(3), d DATE) WITH "
        "(connector='clickhouse', format='json', insert_format='native', table='events', "
        "host='ch');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO ch_out SELECT a, b, ts, d FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "clickhouse_native_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(find_op(spec, "clickhouse_sink"), nullptr);
    EXPECT_EQ(find_op(spec, "row_to_json_string"), nullptr) << "the native sink takes Rows";
    EXPECT_EQ(snk->out_channel, "row");
    EXPECT_EQ(snk->params.at("table"), "events");
    EXPECT_EQ(snk->params.at("sql_column_types"), "a:BIGINT;b:VARCHAR;ts:TIMESTAMP(3);d:DATE");
    EXPECT_EQ(snk->params.count("format"), 0u) << "the JSONEachRow override is the legacy path's";
    // The sink-boundary bind still renames and drops to the declared schema,
    // which is what the native sink keys its columns on.
    EXPECT_NE(find_op(spec, "row_bind_columns"), nullptr);
}

TEST(SqlPhysical, ClickHouseInsertFormatJsonEachRowKeepsTheLegacyBinding) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE ch_out (a BIGINT) WITH (connector='clickhouse', format='json', "
        "insert_format='jsoneachrow', table='events', host='ch');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO ch_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "clickhouse_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("format"), "jsoneachrow");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
    EXPECT_EQ(find_op(spec, "clickhouse_native_sink"), nullptr);
}

namespace {

// The planner's message for a refused ClickHouse sink table, or "" when it
// compiles. The table is registered as a TableDef, which skips the CREATE
// TABLE option check, so the planner's own guard is what answers (the path a
// materialised view's backing table takes).
std::string clickhouse_sink_refusal(std::map<std::string, std::string> extra) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    TableDef dst;
    dst.name = "ch_out";
    dst.columns.push_back(ColumnSpec{"a", arrow::int64()});
    dst.properties = {{"connector", "clickhouse"}, {"format", "json"}, {"table", "events"}};
    for (auto& [k, v] : extra) {
        dst.properties[k] = v;
    }
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO ch_out SELECT a FROM src_t");
        PhysicalPlanner pp;
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(SqlPhysical, ClickHouseNativeRefusesWhatItCannotDeliver) {
    const auto overwrite =
        clickhouse_sink_refusal({{"insert_format", "native"}, {"write_mode", "overwrite"}});
    EXPECT_NE(overwrite.find("full-refresh"), std::string::npos) << overwrite;

    const auto changelog =
        clickhouse_sink_refusal({{"insert_format", "native"}, {"changelog", "true"}});
    EXPECT_NE(changelog.find("changelog='true'"), std::string::npos) << changelog;

    // The binder's exactly-once allow-list answers before the planner does.
    const auto eo = clickhouse_sink_refusal(
        {{"insert_format", "native"}, {"delivery_guarantee", "exactly_once"}});
    EXPECT_NE(eo.find("got 'clickhouse'"), std::string::npos) << eo;

    EXPECT_EQ(clickhouse_sink_refusal({{"insert_format", "native"}}), "");
}

TEST(SqlPhysical, AnUnknownClickHouseInsertFormatIsRefusedByThePlanner) {
    const auto err = clickhouse_sink_refusal({{"insert_format", "Native"}});
    EXPECT_NE(err.find("is not one of 'native', 'jsoneachrow'"), std::string::npos) << err;
}

TEST(SqlPhysical, ClickHouseNativeOnASingleTextColumnTableIsRefused) {
    Catalog cat;
    register_text(cat, "src_t", "file", "/tmp/in.txt");
    auto s = parse(
        "CREATE TABLE ch_out (line TEXT) WITH (connector='clickhouse', insert_format='native', "
        "table='events', host='ch')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    auto plan = bind_insert(cat, "INSERT INTO ch_out SELECT line FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
        FAIL() << "a string-channel native sink compiled";
    } catch (const std::exception& e) {
        EXPECT_NE(std::string(e.what()).find("writes typed columns"), std::string::npos)
            << e.what();
    }
}

// A continuous materialised view copies its WITH options onto the backing
// table, so insert_format='native' reaches the planner arm and binds the
// native sink; a full-refresh view is refused, as each refresh would append
// the whole result again.
TEST(SqlPhysical, AMaterialisedViewBacksOntoTheNativeClickHouseSink) {
    Catalog cat;
    register_json(cat, "events", "(user_id BIGINT, amount BIGINT)", "");
    auto mv = plan_materialized_view(
        std::move(std::get<ast::CreateMaterializedViewStmt>(
            parse("CREATE MATERIALIZED VIEW mv WITH (freshness='0', connector='clickhouse', "
                  "format='json', insert_format='native', mode='append', table='mv', "
                  "host='ch') AS SELECT user_id, amount FROM events")
                .statements[0])),
        cat);
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*mv.maintenance));
    const auto* snk = find_op(spec, "clickhouse_native_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("sql_column_types"), "user_id:BIGINT;amount:BIGINT");

    Catalog full_cat;
    register_json(full_cat, "events", "(user_id BIGINT, amount BIGINT)", "");
    try {
        auto full = plan_materialized_view(
            std::move(std::get<ast::CreateMaterializedViewStmt>(
                parse("CREATE MATERIALIZED VIEW fmv WITH (freshness='1h', connector='clickhouse', "
                      "format='json', insert_format='native', mode='append', table='fmv', "
                      "host='ch') AS SELECT user_id, amount FROM events")
                    .statements[0])),
            full_cat);
        PhysicalPlanner fpp;
        (void)fpp.compile(static_cast<const LogicalSink&>(*full.maintenance));
        FAIL() << "a full-refresh view bound the native sink";
    } catch (const std::exception& e) {
        EXPECT_NE(std::string(e.what()).find("full-refresh"), std::string::npos) << e.what();
    }
}

// connector='mysql' source lowers to the mysql_source (string channel) bridged
// to Row via json_string_to_row, carrying table/cursor_column.
TEST(SqlPhysical, MysqlConnectorSourceLowers) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE my_in (a BIGINT) WITH (connector='mysql', format='json', "
        "table='events', cursor_column='id', database='db');"
        "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM my_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "mysql_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("table"), "events");
    EXPECT_EQ(src->params.at("cursor_column"), "id");
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);  // string -> Row bridge
}

// connector='mysql' mode='cdc' lowers to the mysql_cdc_source (binlog CDC) on the
// string channel, bridged to Row, carrying server_id - distinct from the cursor
// source.
TEST(SqlPhysical, MysqlCdcModeLowersToCdcSource) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE my_cdc (a BIGINT) WITH (connector='mysql', format='json', mode='cdc', "
        "database='db', server_id='100');"
        "CREATE TABLE out_f (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_f SELECT a FROM my_cdc");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "mysql_cdc_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("server_id"), "100");
    EXPECT_EQ(find_op(spec, "mysql_source"), nullptr);  // not the cursor source
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);
}

// connector='mysql' sink lowers to the mysql_sink (string channel) via the
// row_to_json_string bridge; the on_duplicate='update' WITH-option passes through.
TEST(SqlPhysical, MysqlConnectorSinkLowersWithOnDuplicate) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE my_out (a BIGINT) WITH (connector='mysql', format='json', "
        "table='events', columns='a', on_duplicate='update', database='db');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO my_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "mysql_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("table"), "events");
    EXPECT_EQ(snk->params.at("on_duplicate"), "update");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

// A mysql sink WITHOUT an explicit columns= still lowers; the planner injects the
// table schema as schema_columns, from which the factory derives the projection.
TEST(SqlPhysical, MysqlConnectorSinkDerivesColumnsFromSchema) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT, b VARCHAR) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE my_out (a BIGINT, b VARCHAR) WITH (connector='mysql', format='json', "
        "table='events', database='db');");  // no columns=
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO my_out SELECT a, b FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "mysql_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_FALSE(snk->params.at("schema_columns").empty())
        << "the sink op must carry schema_columns for the factory to derive columns";
}

// clink mode='upsert' (changelog contract) is NOT silently accepted for mysql -
// the sink does not implement delete tombstones; on_duplicate='update' is the
// supported path. Rejected at bind or compile; assert it does not pass through.
TEST(SqlPhysical, MysqlConnectorSinkRejectsChangelogUpsert) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE my_out (a BIGINT) WITH (connector='mysql', format='json', "
        "table='events', columns='a', mode='upsert', database='db');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    EXPECT_ANY_THROW({
        auto plan = bind_insert(cat, "INSERT INTO my_out SELECT a FROM src_t");
        PhysicalPlanner pp;
        pp.compile(static_cast<const LogicalSink&>(*plan));
    });
}

// connector='prometheus' lowers to the prometheus_sink (string channel),
// carrying url/job/value_field.
TEST(SqlPhysical, PrometheusConnectorSinkLowersToPushSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE pm_out (a BIGINT) WITH (connector='prometheus', format='json', "
        "url='http://pushgateway:9091', job='clink', value_field='a');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pm_out SELECT a FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* snk = find_op(spec, "prometheus_sink");
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(snk->params.at("url"), "http://pushgateway:9091");
    EXPECT_EQ(snk->params.at("job"), "clink");
    EXPECT_EQ(snk->params.at("value_field"), "a");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
    // The group's only writer: one subtask whatever the job's parallelism.
    EXPECT_EQ(snk->parallelism, 1U);
    EXPECT_EQ(snk->params.at(std::string{clink::cluster::kForcedSingletonParam}), "true");
}

// exactly-once on connector='http' is rejected (http is at-least-once only).
// The rejection fires at table-registration / bind time (the connector
// allowlist), before physical planning - so assert the whole flow throws.
TEST(SqlPhysical, HttpConnectorSinkRejectsExactlyOnce) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (a BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/i.ndjson');"
        "CREATE TABLE out_h (a BIGINT) WITH (connector='http', format='json', url='http://x:1', "
        "delivery_guarantee='exactly_once');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    EXPECT_ANY_THROW({
        cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
        auto plan = bind_insert(cat, "INSERT INTO out_h SELECT a FROM src_t");
        PhysicalPlanner pp;
        pp.compile(static_cast<const LogicalSink&>(*plan));
    });
}

// Without the option, the kafka json table keeps the plain row-form bridge.
// The columnar JSON bridge is the DEFAULT for a kafka json table: no
// WITH-option needed. The bridge carries the declared schema and falls back
// to the byte-identical row decode per batch, so the default is safe for any
// schema or data.
TEST(SqlPhysical, KafkaJsonDefaultUsesColumnarBridge) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE k_in (a BIGINT, b DOUBLE, c VARCHAR) "
        "WITH (connector='kafka', format='json', topic='t', bootstrap='localhost:9092');"
        "CREATE TABLE f_out (a BIGINT, b DOUBLE, c VARCHAR) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO f_out SELECT a, b, c FROM k_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* bridge = find_op(spec, "json_string_to_row_columnar");
    ASSERT_NE(bridge, nullptr);
    EXPECT_EQ(find_op(spec, "json_string_to_row"), nullptr);
    ASSERT_EQ(bridge->params.count("schema_columns"), 1u);
    EXPECT_FALSE(bridge->params.at("schema_columns").empty());
}

// columnar_decode='false' opts a table out entirely: the planner emits the
// plain row-form bridge and no columnar op.
TEST(SqlPhysical, KafkaJsonColumnarDecodeFalseOptsOut) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE k_in (a BIGINT, b DOUBLE, c VARCHAR) "
        "WITH (connector='kafka', format='json', topic='t', bootstrap='localhost:9092', "
        "columnar_decode='false');"
        "CREATE TABLE f_out (a BIGINT, b DOUBLE, c VARCHAR) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO f_out SELECT a, b, c FROM k_in");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "json_string_to_row"), nullptr);
    EXPECT_EQ(find_op(spec, "json_string_to_row_columnar"), nullptr);
}

TEST(SqlPhysical, JsonRoundTripPreservesSpec) {
    Catalog cat;
    register_text(cat, "src_t", "file", "/tmp/a");
    register_text(cat, "dst_t", "file", "/tmp/b");
    auto plan = bind_insert(cat, "INSERT INTO dst_t SELECT line FROM src_t");

    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    auto json = spec.to_json();
    auto round = cluster::JobGraphSpec::from_json(json);
    EXPECT_EQ(round.ops.size(), spec.ops.size());
    for (std::size_t i = 0; i < spec.ops.size(); ++i) {
        EXPECT_EQ(round.ops[i].type, spec.ops[i].type);
        EXPECT_EQ(round.ops[i].id, spec.ops[i].id);
        EXPECT_EQ(round.ops[i].inputs, spec.ops[i].inputs);
        EXPECT_EQ(round.ops[i].params, spec.ops[i].params);
    }
}

TEST(SqlPhysical, ChannelMismatchSourceRowSinkStringRejected) {
    // Source and sink must agree on the channel. A Row
    // source (multi-column + format='json') feeding a string sink
    // (single TEXT, no format) is rejected at compile time.
    Catalog cat;
    auto s = parse(
        "CREATE TABLE multi (a TEXT, b TEXT) "
        "WITH (connector='file', format='json', path='/tmp/x');"
        "CREATE TABLE dst_t (line TEXT) WITH (connector='file', path='/tmp/y')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    Binder b(cat);
    auto plan =
        b.bind_select(std::get<ast::SelectStmt>(parse("SELECT a FROM multi").statements[0]));
    auto sink = std::make_unique<LogicalSink>(std::move(plan), cat.get_table("dst_t"));
    PhysicalPlanner pp;
    EXPECT_THROW(pp.compile(*sink), TranslationError);
}

TEST(SqlPhysical, PostgresSourceMapsToPostgresTextSource) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pg_in (line TEXT) WITH (connector='postgres', dsn='postgresql://...');"
        "CREATE TABLE dst (line TEXT) WITH (connector='file', path='/tmp/out')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO dst SELECT line FROM pg_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "postgres_text_source"), nullptr);
}

TEST(SqlPhysical, PostgresCdcModeMapsToCdcSource) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pg_cdc (line TEXT) WITH (connector='postgres', mode='cdc', "
        "dsn='postgresql://...', slot='clink');"
        "CREATE TABLE dst (line TEXT) WITH (connector='file', path='/tmp/out')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO dst SELECT line FROM pg_cdc");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "postgres_cdc_text_source"), nullptr);
}

TEST(SqlPhysical, ClickHouseSourceAndSinkMap) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE ch_in (line TEXT) WITH (connector='clickhouse', host='localhost', "
        "table='events');"
        "CREATE TABLE ch_out (line TEXT) WITH (connector='clickhouse', host='localhost', "
        "table='out')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO ch_out SELECT line FROM ch_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "clickhouse_text_source"), nullptr);
    EXPECT_NE(find_op(spec, "clickhouse_sink"), nullptr);
}

TEST(SqlPhysical, ParquetSourceAndSinkMap) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pq_in (line TEXT) WITH (connector='parquet', path='/tmp/in.parquet');"
        "CREATE TABLE pq_out (line TEXT) WITH (connector='parquet', path='/tmp/out.parquet')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pq_out SELECT line FROM pq_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "parquet_string_source"), nullptr);
    EXPECT_NE(find_op(spec, "parquet_string_sink"), nullptr);
}

// A multi-column parquet table runs on the Row channel and binds to the
// typed-columnar parquet_row factories, with the column schema threaded
// in the schema_columns param.
TEST(SqlPhysical, MultiColumnParquetMapsToRowFactoriesWithSchema) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pq_in (id BIGINT, name VARCHAR, px DOUBLE) "
        "WITH (connector='parquet', path='/tmp/in.parquet');"
        "CREATE TABLE pq_out (id BIGINT, name VARCHAR, px DOUBLE) "
        "WITH (connector='parquet', path='/tmp/out.parquet')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pq_out SELECT id, name, px FROM pq_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* src = find_op(spec, "parquet_row_source");
    const auto* snk = find_op(spec, "parquet_row_sink");
    ASSERT_NE(src, nullptr);
    ASSERT_NE(snk, nullptr);
    EXPECT_EQ(src->out_channel, "row");
    EXPECT_EQ(snk->out_channel, "row");

    // The full column schema is threaded so the factory can build a typed
    // Arrow batcher at runtime.
    const std::string expected = "id:i64;name:str;px:f64";
    EXPECT_EQ(src->params.at("schema_columns"), expected);
    EXPECT_EQ(snk->params.at("schema_columns"), expected);
}

// delivery_guarantee='exactly_once' routes the parquet row sink to the
// 2PC variant.
// The planner's async-state switch stamps async_state=true on the
// aggregate_row op (and leaves it off by default), which is what makes the
// runtime aggregate take the KeyedState-backed path.
TEST(SqlPhysical, AsyncStateFlagMarksAggregateRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE dst (user_id BIGINT, s BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(
        cat, "INSERT INTO dst SELECT user_id, SUM(amount) AS s FROM orders GROUP BY user_id");

    PhysicalPlanner on;
    on.set_async_state_for_aggregation(true);
    auto spec_on = on.compile(static_cast<const LogicalSink&>(*plan));
    const auto* agg_on = find_op(spec_on, "aggregate_row");
    ASSERT_NE(agg_on, nullptr);
    ASSERT_EQ(agg_on->params.count("async_state"), 1u);
    EXPECT_EQ(agg_on->params.at("async_state"), "true");

    PhysicalPlanner off;  // default: switch off
    auto spec_off = off.compile(static_cast<const LogicalSink&>(*plan));
    const auto* agg_off = find_op(spec_off, "aggregate_row");
    ASSERT_NE(agg_off, nullptr);
    EXPECT_EQ(agg_off->params.count("async_state"), 0u);
}

TEST(SqlPhysical, ExactlyOnceParquetMapsTo2pcRowSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pq_in2 (id BIGINT, px DOUBLE) WITH (connector='parquet', path='/tmp/in.pq');"
        "CREATE TABLE pq_out2 (id BIGINT, px DOUBLE) "
        "WITH (connector='parquet', path='/tmp/out', delivery_guarantee='exactly_once')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pq_out2 SELECT id, px FROM pq_in2");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "parquet_row_2pc_sink"), nullptr);
    EXPECT_EQ(find_op(spec, "parquet_row_sink"), nullptr);
}

// connector='parquet' source accepts a `prefix` (a local directory) and binds to the same
// parquet_string_source factory, which routes the prefix to the multi-object reader at build time.
TEST(SqlPhysical, LocalParquetPrefixSourceBindsAndMaps) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE pq_dir_in (v TEXT) WITH (connector='parquet', prefix='/tmp/pqdir');"
        "CREATE TABLE pq_dir_out (v TEXT) WITH (connector='file', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pq_dir_out SELECT v FROM pq_dir_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "parquet_string_source"), nullptr);
}

TEST(SqlPhysical, ExactlyOnceObjectStoreParquetMapsTo2pcSink) {
    // delivery_guarantee='exactly_once' routes each object-store / WebHDFS Parquet sink to its
    // 2PC factory; the default routes to the at-least-once string sink.
    struct Case {
        std::string connector;
        std::string src_props;   // single-object source props (string channel)
        std::string sink_props;  // 2PC sink props (writes under <prefix>/committed)
    };
    const std::vector<Case> cases = {
        {"s3_parquet", "bucket='b', key='in.parquet'", "bucket='b', prefix='out'"},
        {"gcs_parquet", "bucket='b', key='in.parquet'", "bucket='b', prefix='out'"},
        {"azure_parquet",
         "container='c', account_name='a', key='in.parquet'",
         "container='c', account_name='a', prefix='out'"},
        {"webhdfs_parquet",
         "base_url='http://nn:9870', path='/in.parquet'",
         "base_url='http://nn:9870', prefix='/out'"},
    };
    for (const auto& c : cases) {
        Catalog cat;
        auto s = parse("CREATE TABLE eo_in (v TEXT) WITH (connector='" + c.connector + "', " +
                       c.src_props +
                       ");"
                       "CREATE TABLE eo_out (v TEXT) WITH (connector='" +
                       c.connector + "', " + c.sink_props + ", delivery_guarantee='exactly_once')");
        cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
        cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
        auto plan = bind_insert(cat, "INSERT INTO eo_out SELECT v FROM eo_in");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        EXPECT_NE(find_op(spec, c.connector + "_2pc_string_sink"), nullptr) << c.connector;
        EXPECT_EQ(find_op(spec, c.connector + "_string_sink"), nullptr) << c.connector;
    }
}

// A multi-column table on an object store or WebHDFS is typed-columnar Parquet, as a
// connector='parquet' table is: each declared column is its own Parquet column, so no JSON
// bridge stands between the rows and the file in either direction, and each factory gets the
// declared columns (schema_columns) to build its batcher from. A single TEXT column stays on the
// string channel (the tests below).
TEST(SqlPhysical, MultiColumnObjectStoreParquetTablesAreTypedColumnar) {
    struct Case {
        std::string connector;
        std::string src_props;
        std::string sink_props;
    };
    const std::vector<Case> cases = {
        {"s3_parquet", "bucket='b', prefix='in'", "bucket='b', prefix='out'"},
        {"gcs_parquet", "bucket='b', prefix='in'", "bucket='b', prefix='out'"},
        {"azure_parquet",
         "container='c', account_name='a', prefix='in'",
         "container='c', account_name='a', prefix='out'"},
        {"webhdfs_parquet",
         "base_url='http://nn:9870', path='/in'",
         "base_url='http://nn:9870', prefix='/out'"},
    };
    const std::string columns = "(id BIGINT, name TEXT, score DOUBLE, ok BOOLEAN)";
    const std::string declared = "id:i64;name:str;score:f64;ok:bool";
    for (const auto& c : cases) {
        for (const bool exactly_once : {false, true}) {
            const auto label = c.connector + (exactly_once ? " exactly-once" : "");
            Catalog cat;
            auto s = parse("CREATE TABLE ty_in " + columns + " WITH (connector='" + c.connector +
                           "', " + c.src_props + ");CREATE TABLE ty_out " + columns +
                           " WITH (connector='" + c.connector + "', " + c.sink_props +
                           (exactly_once ? ", delivery_guarantee='exactly_once'" : "") + ")");
            cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
            cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
            auto plan =
                bind_insert(cat, "INSERT INTO ty_out SELECT id, name, score, ok FROM ty_in");
            PhysicalPlanner pp;
            const auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

            const auto* src = find_op(spec, c.connector + "_row_source");
            ASSERT_NE(src, nullptr) << label;
            EXPECT_EQ(src->out_channel, "row") << label;
            EXPECT_EQ(src->params.at("schema_columns"), declared) << label;

            const auto* sink =
                find_op(spec, c.connector + (exactly_once ? "_2pc_row_sink" : "_row_sink"));
            ASSERT_NE(sink, nullptr) << label;
            EXPECT_EQ(sink->out_channel, "row") << label;
            EXPECT_EQ(sink->params.at("schema_columns"), declared) << label;

            for (const char* bridge : {"row_to_json_string", "json_string_to_row"}) {
                EXPECT_EQ(find_op(spec, bridge), nullptr) << label << ": " << bridge;
            }
            for (const char* text : {"_string_source", "_string_sink", "_2pc_string_sink"}) {
                EXPECT_EQ(find_op(spec, c.connector + text), nullptr) << label << ": " << text;
            }
        }
    }
}

TEST(SqlPhysical, S3ParquetSourceAndSinkMap) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE s3_in (line TEXT) WITH (connector='s3_parquet', bucket='b', "
        "key='in.parquet');"
        "CREATE TABLE s3_out (line TEXT) WITH (connector='s3_parquet', bucket='b', "
        "key='out.parquet')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO s3_out SELECT line FROM s3_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "s3_parquet_string_source"), nullptr);
    EXPECT_NE(find_op(spec, "s3_parquet_string_sink"), nullptr);
}

TEST(SqlPhysical, GcsParquetSourceAndSinkMap) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE g_in (line TEXT) WITH (connector='gcs_parquet', bucket='b', "
        "key='in.parquet');"
        "CREATE TABLE g_out (line TEXT) WITH (connector='gcs_parquet', bucket='b', "
        "key='out.parquet')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO g_out SELECT line FROM g_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "gcs_parquet_string_source"), nullptr);
    EXPECT_NE(find_op(spec, "gcs_parquet_string_sink"), nullptr);
}

TEST(SqlPhysical, AzureParquetSourceAndSinkMap) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a_in (line TEXT) WITH (connector='azure_parquet', container='c', "
        "account_name='acct', key='in.parquet');"
        "CREATE TABLE a_out (line TEXT) WITH (connector='azure_parquet', container='c', "
        "account_name='acct', key='out.parquet')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO a_out SELECT line FROM a_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "azure_parquet_string_source"), nullptr);
    EXPECT_NE(find_op(spec, "azure_parquet_string_sink"), nullptr);
}

TEST(SqlPhysical, WebHdfsParquetSourceAndSinkMap) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE w_in (line TEXT) WITH (connector='webhdfs_parquet', "
        "base_url='http://nn:9870', path='/in.parquet');"
        "CREATE TABLE w_out (line TEXT) WITH (connector='webhdfs_parquet', "
        "base_url='http://nn:9870', path='/out.parquet')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO w_out SELECT line FROM w_in");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "webhdfs_parquet_string_source"), nullptr);
    EXPECT_NE(find_op(spec, "webhdfs_parquet_string_sink"), nullptr);
}

TEST(SqlPhysical, S3TextSinkMaps) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src (line TEXT) WITH (connector='file', path='/tmp/in');"
        "CREATE TABLE s3_out (line TEXT) WITH (connector='s3', bucket='b', key='out.txt')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO s3_out SELECT line FROM src");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "s3_text_sink"), nullptr);
}

// M4: the postgres sink is now implemented, so a postgres sink table lowers to
// postgres_sink instead of the old rejection. (The multi-column JSON
// path is covered by PostgresConnectorSinkLowers; this is the string-channel
// lowering.)
TEST(SqlPhysical, PostgresSinkLowersToPostgresSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src (line TEXT) WITH (connector='file', path='/tmp/in');"
        "CREATE TABLE pg_sink (line TEXT) WITH (connector='postgres', conninfo='host=pg', "
        "table='t')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pg_sink SELECT line FROM src");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "postgres_sink"), nullptr);
}

TEST(SqlPhysical, MultiColumnJsonFlowUsesRowFactories) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (user_id BIGINT, url TEXT, ts TIMESTAMP(3)) "
        "WITH (connector='file', format='json', path='/tmp/events.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT user_id, url FROM events");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    EXPECT_EQ(find_op(spec, "file_text_source"), nullptr);
    EXPECT_NE(find_op(spec, "file_json_source"), nullptr);
    EXPECT_NE(find_op(spec, "project_row"), nullptr);
    EXPECT_NE(find_op(spec, "file_json_sink"), nullptr);

    const auto* proj = find_op(spec, "project_row");
    ASSERT_NE(proj, nullptr);
    const auto& out_text = proj->params.at("outputs");
    EXPECT_NE(out_text.find("\"name\":\"user_id\""), std::string::npos);
    EXPECT_NE(out_text.find("\"name\":\"url\""), std::string::npos);
    EXPECT_NE(out_text.find("\"col\":\"user_id\""), std::string::npos);
    EXPECT_NE(out_text.find("\"col\":\"url\""), std::string::npos);
    EXPECT_EQ(proj->out_channel, "row");

    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("path"), "/tmp/events.ndjson");
    EXPECT_EQ(src->params.count("format"), 0u);  // format= is the channel selector, not param
}

TEST(SqlPhysical, RowChannelWhereLowersToFilterRowPredicate) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/events.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT user_id, url FROM events WHERE url = 'http://x'");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* filter = find_op(spec, "filter_row_predicate");
    ASSERT_NE(filter, nullptr);
    EXPECT_NE(filter->params.at("predicate").find("\"col\":\"url\""), std::string::npos);
    EXPECT_NE(filter->params.at("predicate").find("\"literal\":\"http://x\""), std::string::npos);
}

TEST(SqlPhysical, RowChannelProjectRespectsAliases) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/events.ndjson');"
        "CREATE TABLE out_t (id BIGINT, link TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT user_id AS id, url AS link FROM events");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* proj = find_op(spec, "project_row");
    ASSERT_NE(proj, nullptr);
    const auto& out_text = proj->params.at("outputs");
    EXPECT_NE(out_text.find("\"name\":\"id\""), std::string::npos);
    EXPECT_NE(out_text.find("\"name\":\"link\""), std::string::npos);
    EXPECT_NE(out_text.find("\"col\":\"user_id\""), std::string::npos);
    EXPECT_NE(out_text.find("\"col\":\"url\""), std::string::npos);
}

TEST(SqlPhysical, GroupByTumbleEmitsTumblingWindowRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson', "
        "event_time_column='ts');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders GROUP BY TUMBLE(ts, 1000), user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* ts = find_op(spec, "assign_timestamps_row");
    ASSERT_NE(ts, nullptr);
    const auto* agg = find_op(spec, "tumbling_window_row");
    ASSERT_NE(agg, nullptr);
    EXPECT_EQ(agg->params.at("time_column"), "ts");
    EXPECT_EQ(agg->params.at("size_ms"), "1000");
    EXPECT_EQ(agg->params.at("group_keys"), "user_id");
    EXPECT_NE(agg->params.at("aggregates").find("\"fn\":\"sum\""), std::string::npos);
    EXPECT_NE(agg->params.at("aggregates").find("\"input_column\":\"amount\""), std::string::npos);
    EXPECT_NE(agg->params.at("aggregates").find("\"name\":\"total\""), std::string::npos);

    // chain: source -> assign_timestamps -> row_compute_key -> window -> sink
    // (the keyer is inserted for par > 1 hash routing.)
    const auto* keyer = find_op(spec, "row_compute_key");
    ASSERT_NE(keyer, nullptr);
    EXPECT_EQ(keyer->inputs[0], ts->id);
    EXPECT_EQ(keyer->params.at("columns"), "user_id");
    ASSERT_EQ(agg->inputs.size(), 1u);
    EXPECT_EQ(agg->inputs[0], keyer->id);
    EXPECT_EQ(agg->key_by, "row_key");
}

TEST(SqlPhysical, IdleTimeoutOptionThreadsIntoAssignTimestampsOp) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson', "
        "event_time_column='ts', watermark_lag_ms='5', idle_timeout_ms='30000');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders GROUP BY TUMBLE(ts, 1000), user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* ts = find_op(spec, "assign_timestamps_row");
    ASSERT_NE(ts, nullptr);
    EXPECT_EQ(ts->params.at("idle_timeout_ms"), "30000");
    EXPECT_EQ(ts->params.at("out_of_order_ms"), "5");
    // The watermark options select the assigner op and must NOT leak into the
    // source op's connector params.
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.count("idle_timeout_ms"), 0u);
    EXPECT_EQ(src->params.count("event_time_column"), 0u);
}

TEST(SqlPhysical, LateDataOptionsThreadFromSourceTableIntoWindowOp) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson', "
        "event_time_column='ts', allowed_lateness_ms='5000', late_records_to_dlq='true');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders GROUP BY TUMBLE(ts, 1000), user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    // Declared on the source table, the late-data knobs are consumed by the window
    // op, not the source op.
    const auto* agg = find_op(spec, "tumbling_window_row");
    ASSERT_NE(agg, nullptr);
    EXPECT_EQ(agg->params.at("allowed_lateness_ms"), "5000");
    EXPECT_EQ(agg->params.at("late_records_to_dlq"), "true");
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.count("allowed_lateness_ms"), 0u);
    EXPECT_EQ(src->params.count("late_records_to_dlq"), 0u);
}

TEST(SqlPhysical, MultiColumnKafkaSourceBridgesViaColumnarJsonToRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, ts BIGINT, url TEXT) "
        "WITH (connector='kafka', format='json', topic='clicks', "
        "bootstrap='localhost:9092', event_time_column='ts');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT user_id, url FROM clicks");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    // Source chain: kafka_source_string (string) -> the columnar JSON bridge
    // (row) - the default for a kafka json table since the columnar-decode
    // default flip.
    const auto* src = find_op(spec, "kafka_source_string");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->out_channel, "string");
    EXPECT_EQ(src->params.at("topic"), "clicks");
    const auto* bridge = find_op(spec, "json_string_to_row_columnar");
    ASSERT_NE(bridge, nullptr);
    EXPECT_EQ(bridge->out_channel, "row");
    ASSERT_EQ(bridge->inputs.size(), 1u);
    EXPECT_EQ(bridge->inputs[0], src->id);

    // The downstream assign_timestamps_row consumes the bridge output.
    const auto* ts = find_op(spec, "assign_timestamps_row");
    ASSERT_NE(ts, nullptr);
    EXPECT_EQ(ts->inputs[0], bridge->id);
}

TEST(SqlPhysical, MultiColumnKafkaSinkBridgesViaRowToJsonString) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='kafka', format='json', topic='out', "
        "bootstrap='localhost:9092')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT user_id, url FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* bridge = find_op(spec, "row_to_json_string");
    ASSERT_NE(bridge, nullptr);
    EXPECT_EQ(bridge->out_channel, "string");
    const auto* sink = find_op(spec, "kafka_sink_string");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->inputs[0], bridge->id);
}

TEST(SqlPhysical, ProjectionPushdownAnnotatesSource) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (a BIGINT, b BIGINT, c TEXT, d TEXT) "
        "WITH (connector='file', format='json', path='/tmp/e.ndjson');"
        "CREATE TABLE out_t (a BIGINT, c TEXT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT a, c FROM events WHERE c = 'x'");
    plan = optimize(std::move(plan));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    // Used columns: 'a' (project), 'c' (project + filter predicate).
    // 'b' and 'd' are unused -> dropped from the hint.
    ASSERT_EQ(src->params.count("projected_columns"), 1u);
    EXPECT_EQ(src->params.at("projected_columns"), "a,c");
}

namespace {
const LogicalEquiJoin* find_equi_join(const LogicalPlan* p) {
    while (p != nullptr) {
        if (const auto* j = dynamic_cast<const LogicalEquiJoin*>(p)) {
            return j;
        }
        if (p->inputs().empty()) {
            return nullptr;
        }
        p = p->inputs()[0];
    }
    return nullptr;
}
const LogicalPlan* find_kind(const LogicalPlan* p, const std::string& kind) {
    while (p != nullptr) {
        if (p->kind() == kind) {
            return p;
        }
        if (p->inputs().empty()) {
            return nullptr;
        }
        p = p->inputs()[0];
    }
    return nullptr;
}
}  // namespace

// SQLOPT-4: a single-side WHERE conjunct over an INNER join is pushed below the
// join into that side's scan (de-aliased to the raw column name), shrinking the
// join input. Both single-side conjuncts here push; the outer Filter keeps the
// vacuously-true residual.
TEST(SqlPhysical, PredicatePushdownThroughInnerJoin) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (k BIGINT, x BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (k BIGINT, y BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        "CREATE TABLE out_t (a_k BIGINT, a_x BIGINT, b_k BIGINT, b_y BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT * FROM a JOIN b ON a.k = b.k WHERE a_x > 5 AND b_y < 100");
    plan = optimize(std::move(plan));
    const auto* j = find_equi_join(plan.get());
    ASSERT_NE(j, nullptr);
    // Both sides wrapped in a Filter; the pushed predicate uses the raw column
    // name (a_x -> x, b_y -> y), not the join's flat alias name.
    ASSERT_EQ(j->left().kind(), "Filter");
    ASSERT_EQ(j->right().kind(), "Filter");
    const auto& lf = static_cast<const LogicalFilter&>(j->left());
    EXPECT_NE(lf.predicate_json().find("\"x\""), std::string::npos);
    EXPECT_EQ(lf.predicate_json().find("a_x"), std::string::npos);
    const auto& rf = static_cast<const LogicalFilter&>(j->right());
    EXPECT_NE(rf.predicate_json().find("\"y\""), std::string::npos);
    EXPECT_EQ(rf.predicate_json().find("b_y"), std::string::npos);
}

// SQLOPT-4: a predicate over an OUTER join must NOT be pushed (a null-padded-side
// predicate must run after the join), so the scan children stay bare.
TEST(SqlPhysical, PredicateNotPushedThroughOuterJoin) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (k BIGINT, x BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (k BIGINT, y BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        // changelog='true': an OUTER equi join produces a changelog, and the
        // append-sink guard rejects it without the declaration.
        "CREATE TABLE out_t (a_k BIGINT, a_x BIGINT, b_k BIGINT, b_y BIGINT) "
        "WITH (connector='file', format='json', changelog='true', path='/tmp/o.ndjson')");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT * FROM a LEFT JOIN b ON a.k = b.k WHERE b_y < 100");
    plan = optimize(std::move(plan));
    const auto* j = find_equi_join(plan.get());
    ASSERT_NE(j, nullptr);
    EXPECT_EQ(j->left().kind(), "Scan");
    EXPECT_EQ(j->right().kind(), "Scan");
}

// SQLOPT-4 (projection through joins): each equi-join side's scan is narrowed to
// the columns referenced above plus the join key (de-aliased to raw names);
// columns neither side needs are dropped from both source reads.
TEST(SqlPhysical, ProjectionPushdownThroughEquiJoinNarrowsBothScans) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (k BIGINT, x BIGINT, junk_a BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (k BIGINT, y BIGINT, junk_b BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        "CREATE TABLE out_t (a_x BIGINT, b_y BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT a_x, b_y FROM a JOIN b ON a.k = b.k");
    plan = optimize(std::move(plan));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    std::vector<std::string> source_projections;
    for (const auto& op : spec.ops) {
        if (op.type == "file_json_source") {
            auto it = op.params.find("projected_columns");
            source_projections.push_back(it != op.params.end() ? it->second
                                                               : std::string{"(none)"});
        }
    }
    ASSERT_EQ(source_projections.size(), 2u);
    // Each scan keeps its key (k) + its one referenced column; junk dropped.
    EXPECT_EQ(source_projections[0], "k,x");
    EXPECT_EQ(source_projections[1], "k,y");
}

// SQLOPT-4: projection pushdown also narrows INNER interval-join scans, keeping
// each side's join key AND timestamp column (the BETWEEN bound), dropping junk.
TEST(SqlPhysical, ProjectionPushdownThroughIntervalJoinNarrowsBothScans) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE c (k BIGINT, ts BIGINT, page TEXT, junk_c BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/c.ndjson', event_time_column='ts');"
        "CREATE TABLE d (k BIGINT, ts BIGINT, ad TEXT, junk_d BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/d.ndjson', event_time_column='ts');"
        "CREATE TABLE out_t (c_page TEXT, d_ad TEXT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT c_page, d_ad FROM c JOIN d "
                            "ON c.k = d.k AND c.ts BETWEEN d.ts - 50 AND d.ts + 200");
    plan = optimize(std::move(plan));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    std::vector<std::string> source_projections;
    for (const auto& op : spec.ops) {
        if (op.type == "file_json_source") {
            auto it = op.params.find("projected_columns");
            source_projections.push_back(it != op.params.end() ? it->second
                                                               : std::string{"(none)"});
        }
    }
    ASSERT_EQ(source_projections.size(), 2u);
    // Each scan keeps key (k), timestamp (ts) and its referenced payload col;
    // junk dropped. (ts is retained both as the interval bound and via the
    // event_time_column union.)
    for (const auto& pc : source_projections) {
        EXPECT_NE(pc.find("k"), std::string::npos);
        EXPECT_NE(pc.find("ts"), std::string::npos);
        EXPECT_EQ(pc.find("junk"), std::string::npos);
    }
}

// SQLOPT-4: predicate pushdown also covers INNER interval joins (the symmetric
// sibling of the equi join), de-aliasing single-side conjuncts into the scans.
TEST(SqlPhysical, PredicatePushdownThroughInnerIntervalJoin) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE c (k BIGINT, ts BIGINT, x BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/c.ndjson', event_time_column='ts');"
        "CREATE TABLE d (k BIGINT, ts BIGINT, y BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/d.ndjson', event_time_column='ts');"
        "CREATE TABLE out_t (c_k BIGINT, c_ts BIGINT, c_x BIGINT, d_k BIGINT, d_ts BIGINT, "
        "d_y BIGINT) WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT * FROM c JOIN d "
                            "ON c.k = d.k AND c.ts BETWEEN d.ts - 50 AND d.ts + 200 "
                            "WHERE c_x > 5 AND d_y < 100");
    plan = optimize(std::move(plan));
    const auto* j = find_kind(plan.get(), "IntervalJoin");
    ASSERT_NE(j, nullptr);
    const auto& ij = static_cast<const LogicalIntervalJoin&>(*j);
    ASSERT_EQ(ij.left().kind(), "Filter");
    ASSERT_EQ(ij.right().kind(), "Filter");
    EXPECT_NE(static_cast<const LogicalFilter&>(ij.left()).predicate_json().find("\"x\""),
              std::string::npos);
    EXPECT_EQ(static_cast<const LogicalFilter&>(ij.left()).predicate_json().find("c_x"),
              std::string::npos);
}

// SQLOPT-4: a probe-side conjunct is pushed below a lookup join into the probe
// scan (cutting async lookup calls); a dim-side conjunct stays above (the dim is
// an async function with nothing to push into).
TEST(SqlPhysical, PredicatePushdownThroughLookupJoinProbeOnly) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (cust BIGINT, amt BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson');"
        "CREATE TABLE customers (id BIGINT, name TEXT) "
        "WITH (connector='lookup', function='cust_lookup');"
        "CREATE TABLE out_t (o_cust BIGINT, o_amt BIGINT, c_id BIGINT, c_name TEXT) "
        "WITH (connector='file', format='json', path='/tmp/oo.ndjson')");
    for (const auto& st : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(st));
    }
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT * FROM orders o JOIN customers c "
                            "ON o.cust = c.id WHERE o_amt > 50");
    plan = optimize(std::move(plan));
    const auto* j = find_kind(plan.get(), "LookupJoin");
    ASSERT_NE(j, nullptr);
    const auto& lj = static_cast<const LogicalLookupJoin&>(*j);
    // The probe-side conjunct o_amt>50 is pushed into the probe scan (de-aliased).
    ASSERT_EQ(lj.input().kind(), "Filter");
    EXPECT_NE(static_cast<const LogicalFilter&>(lj.input()).predicate_json().find("\"amt\""),
              std::string::npos);
    EXPECT_EQ(static_cast<const LogicalFilter&>(lj.input()).predicate_json().find("o_amt"),
              std::string::npos);
}

TEST(SqlPhysical, ProjectionPushdownIncludesEventTimeColumn) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (a BIGINT, ts BIGINT, amount BIGINT, unused TEXT) "
        "WITH (connector='file', format='json', path='/tmp/e.ndjson', event_time_column='ts');"
        "CREATE TABLE out_t (a BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT a, SUM(amount) AS total FROM events "
                            "GROUP BY TUMBLE(ts, INTERVAL '10' SECOND), a");
    plan = optimize(std::move(plan));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.at("projected_columns"), "a,ts,amount");
    EXPECT_EQ(src->params.at("projected_columns").find("unused"), std::string::npos);
}

// SQLOPT-4 (arm the hint): an event-time table's ts column must be in the
// projected set EVEN WITHOUT a window, because the physical assign_timestamps_row
// op reads it on every scan. Dropping it would silently starve watermarks.
TEST(SqlPhysical, ProjectionPushdownKeepsEventTimeColumnWithoutWindow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (a BIGINT, ts BIGINT, unused BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson', event_time_column='ts');"
        "CREATE TABLE out_t (a BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT a FROM t");
    plan = optimize(std::move(plan));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    ASSERT_EQ(src->params.count("projected_columns"), 1u);
    // 'a' (projected) and 'ts' (event-time, injected by Fix A); 'unused' dropped.
    EXPECT_NE(src->params.at("projected_columns").find("a"), std::string::npos);
    EXPECT_NE(src->params.at("projected_columns").find("ts"), std::string::npos);
    EXPECT_EQ(src->params.at("projected_columns").find("unused"), std::string::npos);
}

// SQLOPT-4 (arm the hint): a column referenced ONLY inside a CASE expression in
// the SELECT must be in the projected set. collect_columns now recurses into
// the CASE branches; without that, arming the hint would prune flag/x/y and the
// CASE would read missing columns.
TEST(SqlPhysical, ProjectionPushdownCollectsCaseColumns) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (flag BIGINT, x BIGINT, y BIGINT, unused BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson');"
        "CREATE TABLE out_t (r BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT CASE WHEN flag = 1 THEN x ELSE y END AS r FROM t");
    plan = optimize(std::move(plan));
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    ASSERT_EQ(src->params.count("projected_columns"), 1u);
    const auto& pc = src->params.at("projected_columns");
    EXPECT_NE(pc.find("flag"), std::string::npos);
    EXPECT_NE(pc.find("x"), std::string::npos);
    EXPECT_NE(pc.find("y"), std::string::npos);
    EXPECT_EQ(pc.find("unused"), std::string::npos);
}

TEST(SqlPhysical, IntervalJoinEmitsIntervalJoinRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, click_ts BIGINT, page TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson', "
        "event_time_column='click_ts');"
        "CREATE TABLE imps (user_id BIGINT, imp_ts BIGINT, ad TEXT) "
        "WITH (connector='file', format='json', path='/tmp/imps.ndjson', "
        "event_time_column='imp_ts');"
        "CREATE TABLE out_t (c_user_id BIGINT, c_click_ts BIGINT, c_page TEXT, "
        "                    i_user_id BIGINT, i_imp_ts BIGINT, i_ad TEXT) "
        "WITH (connector='file', format='json', path='/tmp/joined.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT * FROM clicks c JOIN imps i "
                            "ON c.user_id = i.user_id "
                            "AND c.click_ts BETWEEN i.imp_ts - INTERVAL '5' SECOND "
                            "AND i.imp_ts + INTERVAL '10' SECOND");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* jn = find_op(spec, "interval_join_row");
    ASSERT_NE(jn, nullptr);
    EXPECT_EQ(jn->params.at("left_key_column"), "user_id");
    EXPECT_EQ(jn->params.at("right_key_column"), "user_id");
    EXPECT_EQ(jn->params.at("left_ts_column"), "click_ts");
    EXPECT_EQ(jn->params.at("right_ts_column"), "imp_ts");
    EXPECT_EQ(jn->params.at("left_alias"), "c");
    EXPECT_EQ(jn->params.at("right_alias"), "i");
    EXPECT_EQ(jn->params.at("lower_offset_ms"), "-5000");
    EXPECT_EQ(jn->params.at("upper_offset_ms"), "10000");
    ASSERT_EQ(jn->inputs.size(), 2u);

    // Both sides should have their own assign_timestamps_row.
    int ts_count = 0;
    for (const auto& op : spec.ops) {
        if (op.type == "assign_timestamps_row")
            ++ts_count;
    }
    EXPECT_EQ(ts_count, 2);
}

TEST(SqlPhysical, EquiJoinEmitsEquiJoinRowKeyedByJoinColumn) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (k BIGINT, w BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        "CREATE TABLE out_t (a_k BIGINT, a_v BIGINT, b_k BIGINT, b_w BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT * FROM a JOIN b ON a.k = b.k");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* jn = find_op(spec, "equi_join_row");
    ASSERT_NE(jn, nullptr);
    EXPECT_EQ(jn->params.at("left_key_column"), "k");
    EXPECT_EQ(jn->params.at("right_key_column"), "k");
    EXPECT_EQ(jn->params.at("left_alias"), "a");
    EXPECT_EQ(jn->params.at("right_alias"), "b");
    EXPECT_EQ(jn->key_by, "row_key");
    ASSERT_EQ(jn->inputs.size(), 2u);

    // Both sides should land on a row_compute_key partitioned on `k`.
    int key_count = 0;
    for (const auto& op : spec.ops) {
        if (op.type == "row_compute_key" && op.params.count("columns") &&
            op.params.at("columns") == "k") {
            ++key_count;
        }
    }
    EXPECT_GE(key_count, 2);

    // No interval-specific ops should appear.
    EXPECT_EQ(find_op(spec, "interval_join_row"), nullptr);
    EXPECT_EQ(find_op(spec, "assign_timestamps_row"), nullptr);
    // Inner join carries the inner join_type.
    EXPECT_EQ(jn->params.at("join_type"), "inner");
}

TEST(SqlPhysical, OuterEquiJoinEmitsJoinTypeAndColumns) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (k BIGINT, w BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        // changelog='true': an OUTER equi join produces a changelog, and the
        // append-sink guard rejects it without the declaration.
        "CREATE TABLE out_t (a_k BIGINT, a_v BIGINT, b_k BIGINT, b_w BIGINT) "
        "WITH (connector='file', format='json', changelog='true', path='/tmp/out.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT * FROM a LEFT JOIN b ON a.k = b.k");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* jn = find_op(spec, "equi_join_row");
    ASSERT_NE(jn, nullptr);
    EXPECT_EQ(jn->params.at("join_type"), "left_outer");
    EXPECT_EQ(jn->params.at("left_columns"), "k,v");
    EXPECT_EQ(jn->params.at("right_columns"), "k,w");
}

namespace {
Catalog lookup_join_physical_catalog() {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (cust BIGINT, amt BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson');"
        "CREATE TABLE customers (id BIGINT, name TEXT) "
        "WITH (connector='lookup', function='cust_lookup');"
        "CREATE TABLE out_t (o_cust BIGINT, o_amt BIGINT, c_id BIGINT, c_name TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    return cat;
}
}  // namespace

TEST(SqlPhysical, LookupJoinEmitsAsyncLookupJoinRowWithInnerFilter) {
    Catalog cat = lookup_join_physical_catalog();
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT * FROM orders o JOIN customers c ON o.cust = c.id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* lj = find_op(spec, "async_lookup_join_row");
    ASSERT_NE(lj, nullptr);
    EXPECT_EQ(lj->params.at("function_name"), "cust_lookup");
    EXPECT_EQ(lj->params.at("probe_alias"), "o");
    EXPECT_EQ(lj->params.at("dim_alias"), "c");
    EXPECT_EQ(lj->params.at("probe_columns"), "cust,amt");
    EXPECT_EQ(lj->params.at("dim_columns"), "id,name");
    EXPECT_EQ(lj->params.at("join_type"), "inner");
    // INNER drops misses via a trailing IS NOT NULL filter on the dim key.
    const auto* filt = find_op(spec, "filter_row_predicate");
    ASSERT_NE(filt, nullptr);
    EXPECT_NE(filt->params.at("predicate").find("is_not_null"), std::string::npos);
    EXPECT_NE(filt->params.at("predicate").find("c_id"), std::string::npos);
}

TEST(SqlPhysical, LookupJoinLeftOuterHasNoMissFilter) {
    Catalog cat = lookup_join_physical_catalog();
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT * FROM orders o LEFT JOIN customers c ON o.cust = c.id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* lj = find_op(spec, "async_lookup_join_row");
    ASSERT_NE(lj, nullptr);
    EXPECT_EQ(lj->params.at("join_type"), "left_outer");
    // LEFT keeps every probe row, so no miss-dropping filter is emitted.
    EXPECT_EQ(find_op(spec, "filter_row_predicate"), nullptr);
}

TEST(SqlPhysical, UnionAllEmitsUnionRowWithTwoInputs) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        "CREATE TABLE out_t (id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[2]));
    auto plan =
        bind_insert(cat, "INSERT INTO out_t SELECT id, url FROM a UNION ALL SELECT id, url FROM b");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* un = find_op(spec, "union_row");
    ASSERT_NE(un, nullptr);
    ASSERT_EQ(un->inputs.size(), 2u);
    EXPECT_EQ(un->out_channel, "row");
}

namespace {
Catalog set_op_physical_catalog() {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE a (id BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/a.ndjson');"
        "CREATE TABLE b (id BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/b.ndjson');"
        // changelog='true': INTERSECT / EXCEPT produce a changelog, and the
        // append-sink guard rejects them without the declaration.
        "CREATE TABLE out_t (id BIGINT) "
        "WITH (connector='file', format='json', changelog='true', path='/tmp/out.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    return cat;
}
int count_ops(const cluster::JobGraphSpec& spec, const std::string& type) {
    int n = 0;
    for (const auto& op : spec.ops) {
        if (op.type == type)
            ++n;
    }
    return n;
}
}  // namespace

TEST(SqlPhysical, IntersectEmitsSetOpRowKeyedBothSides) {
    Catalog cat = set_op_physical_catalog();
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT id FROM a INTERSECT SELECT id FROM b");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* so = find_op(spec, "set_op_row");
    ASSERT_NE(so, nullptr);
    EXPECT_EQ(so->params.at("mode"), "intersect");
    EXPECT_EQ(so->params.at("left_columns"), "id");
    EXPECT_EQ(so->params.at("right_columns"), "id");
    EXPECT_EQ(so->key_by, "row_key");
    ASSERT_EQ(so->inputs.size(), 2u);
    // Both sides keyed by their columns so equal rows co-partition.
    EXPECT_EQ(count_ops(spec, "row_compute_key"), 2);
}

TEST(SqlPhysical, ExceptEmitsSetOpRowExceptMode) {
    Catalog cat = set_op_physical_catalog();
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT id FROM a EXCEPT SELECT id FROM b");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* so = find_op(spec, "set_op_row");
    ASSERT_NE(so, nullptr);
    EXPECT_EQ(so->params.at("mode"), "except");
}

TEST(SqlPhysical, UnionDistinctEmitsDistinctOverUnion) {
    Catalog cat = set_op_physical_catalog();
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT id FROM a UNION SELECT id FROM b");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "union_row"), nullptr);
    EXPECT_NE(find_op(spec, "distinct_row"), nullptr);
    EXPECT_EQ(find_op(spec, "set_op_row"), nullptr);
}

TEST(SqlPhysical, CountDistinctAndStringAggEncodeDistinctAndSeparator) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (k BIGINT, v BIGINT, s TEXT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson');"
        "CREATE TABLE out_t (k BIGINT, cd BIGINT, sa TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    auto plan =
        bind_insert(cat,
                    "INSERT INTO out_t SELECT k, COUNT(DISTINCT v) AS cd, STRING_AGG(s, '|') AS sa "
                    "FROM t GROUP BY k");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* op = find_op(spec, "aggregate_row");
    ASSERT_NE(op, nullptr);
    auto aggs = clink::config::parse(op->params.at("aggregates"));
    ASSERT_TRUE(aggs.is_array());
    bool found_cd = false;
    bool found_sa = false;
    for (const auto& e : aggs.as_array()) {
        if (e.at("name").as_string() == "cd") {
            EXPECT_TRUE(e.at("distinct").as_bool());
            found_cd = true;
        }
        if (e.at("name").as_string() == "sa") {
            EXPECT_EQ(e.at("fn").as_string(), "string_agg");
            EXPECT_EQ(e.at("separator").as_string(), "|");
            found_sa = true;
        }
    }
    EXPECT_TRUE(found_cd);
    EXPECT_TRUE(found_sa);
}

TEST(SqlPhysical, KafkaExactlyOnceSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE keo (k BIGINT, v BIGINT) "
        "WITH (connector='kafka', format='json', topic='out', "
        "      brokers='localhost:9092', "
        "      delivery_guarantee='exactly_once', "
        "      transactional_id='my-job-keo')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO keo SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "kafka_2pc_sink_string");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("transactional_id"), "my-job-keo");
    EXPECT_EQ(find_op(spec, "kafka_sink_string"), nullptr);
    EXPECT_EQ(find_op(spec, "kafka_upsert_sink_string"), nullptr);
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

TEST(SqlPhysical, FileExactlyOnceSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE eo (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/eo_dir/', "
        "      delivery_guarantee='exactly_once')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO eo SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "file_2pc_sink_row");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(find_op(spec, "file_json_sink"), nullptr);
    EXPECT_EQ(find_op(spec, "file_json_upsert_sink"), nullptr);
    // 'path' from the table definition flows through as a param;
    // the sink factory accepts 'dir' or 'path'.
    EXPECT_EQ(sink->params.at("path"), "/tmp/eo_dir/");
}

TEST(SqlPhysical, PostgresExactlyOnceSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE peo (k BIGINT, v BIGINT) "
        "WITH (connector='postgres', conninfo='host=localhost', "
        "      delivery_guarantee='exactly_once')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO peo SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "postgres_2pc_sink");
    ASSERT_NE(sink, nullptr);
    // The at-least-once variant must NOT be selected; the Row->JSON bridge is present.
    EXPECT_EQ(find_op(spec, "postgres_sink"), nullptr);
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

TEST(SqlPhysical, PostgresUpsertSinkSelected) {
    // mode='upsert' + a PRIMARY KEY selects the changelog-aware upsert sink and
    // threads the key columns through as key_columns.
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE pup (k BIGINT, v BIGINT) "
        "WITH (connector='postgres', conninfo='host=localhost', mode='upsert', primary_key='k')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pup SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "postgres_upsert_sink");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("key_columns"), "k");
    EXPECT_EQ(find_op(spec, "postgres_sink"), nullptr);
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

TEST(SqlPhysical, MysqlUpsertSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE mup (k BIGINT, v BIGINT) "
        "WITH (connector='mysql', host='localhost', table='mup', mode='upsert', "
        "primary_key='k')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO mup SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "mysql_upsert_sink");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("key_columns"), "k");
    EXPECT_EQ(find_op(spec, "mysql_sink"), nullptr);
}

namespace {

// The planner's message for a connector='mysql' sink table declared with `with`,
// or "" when it plans.
std::string mysql_sink_refusal(const std::string& with, bool upsert) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE my_out (k BIGINT, v BIGINT) WITH (connector='mysql', format='json', "
        "host='localhost', table='my_out'" +
        std::string{upsert ? ", mode='upsert', primary_key='k'" : ""} + with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO my_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='mysql' sink table's options: one the sinks do not read is
// refused, naming the ones they read; the sources' options pass, as the table
// may also be read; and mode='upsert' keys rows by the PRIMARY KEY and writes
// every column, so it takes no key_columns, update_columns or on_duplicate.
TEST(SqlPhysical, MysqlSinkTablesTakeOnlyOptionsTheSinksRead) {
    EXPECT_EQ(mysql_sink_refusal(", batch_records='10', max_bytes='4096', max_record_bytes='512', "
                                 "max_statement_bytes='2048', lock_wait_timeout_s='5', "
                                 "max_retries='1', linger_ms='100'",
                                 false),
              "");
    EXPECT_EQ(mysql_sink_refusal(", on_duplicate='update', update_columns='v'", false), "");
    EXPECT_EQ(mysql_sink_refusal(", cursor_column='k', server_id='9'", false), "");
    auto why = mysql_sink_refusal(", dsn='host=x'", false);
    EXPECT_NE(why.find("does not read option 'dsn'"), std::string::npos) << why;
    EXPECT_NE(why.find("max_statement_bytes"), std::string::npos) << why;
    why = mysql_sink_refusal(", key_columns='k'", true);
    EXPECT_NE(why.find("PRIMARY KEY"), std::string::npos) << why;
    why = mysql_sink_refusal(", update_columns='v'", true);
    EXPECT_NE(why.find("not read with mode='upsert'"), std::string::npos) << why;
    why = mysql_sink_refusal(", on_duplicate='update'", true);
    EXPECT_NE(why.find("not read with mode='upsert'"), std::string::npos) << why;
    why = mysql_sink_refusal(", timestamp_columns='k:ts'", false);
    EXPECT_NE(why.find("names the TIMESTAMP columns itself"), std::string::npos) << why;
    EXPECT_EQ(mysql_sink_refusal(", batch_records='10', max_retries='0'", true), "");
}

namespace {

std::string postgres_sink_refusal(const std::string& with, bool upsert) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE pg_out (k BIGINT, v BIGINT) WITH (connector='postgres', format='json', "
        "conninfo='host=localhost', table='pg_out'" +
        std::string{upsert ? ", mode='upsert', primary_key='k'" : ""} + with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO pg_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='postgres' sink table's options, as for MySQL: one the sinks do
// not read is refused, naming the ones they read; the sources' options pass;
// mode='upsert' takes no on_conflict, conflict_columns or update_columns; the
// planner derives key_columns and timestamp_columns itself.
TEST(SqlPhysical, PostgresSinkTablesTakeOnlyOptionsTheSinksRead) {
    EXPECT_EQ(postgres_sink_refusal(", batch_records='10', max_bytes='4096', "
                                    "max_record_bytes='512', max_statement_bytes='2048', "
                                    "lock_wait_timeout_s='5', max_retries='1', linger_ms='100'",
                                    false),
              "");
    EXPECT_EQ(postgres_sink_refusal(
                  ", on_conflict='update', conflict_columns='k', update_columns='v'", false),
              "");
    EXPECT_EQ(postgres_sink_refusal(", slot_name='s', publication_names='p'", false), "");
    auto why = postgres_sink_refusal(", dsn='host=x'", false);
    EXPECT_NE(why.find("does not read option 'dsn'"), std::string::npos) << why;
    EXPECT_NE(why.find("max_statement_bytes"), std::string::npos) << why;
    why = postgres_sink_refusal(", key_columns='k'", true);
    EXPECT_NE(why.find("PRIMARY KEY"), std::string::npos) << why;
    why = postgres_sink_refusal(", on_conflict='update'", true);
    EXPECT_NE(why.find("not read with mode='upsert'"), std::string::npos) << why;
    why = postgres_sink_refusal(", timestamp_columns='k:ts'", false);
    EXPECT_NE(why.find("names the TIMESTAMP columns itself"), std::string::npos) << why;
    EXPECT_EQ(postgres_sink_refusal(", batch_records='10', max_retries='0'", true), "");
    // The two-phase-commit sink keeps its own options.
    EXPECT_EQ(postgres_sink_refusal(", delivery_guarantee='exactly_once', commit_group='g'", false),
              "");
}

TEST(SqlPhysical, RedisUpsertSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE rup (k BIGINT, v BIGINT) "
        "WITH (connector='redis', host='localhost', mode='upsert', primary_key='k')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO rup SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "redis_upsert_sink");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("key_columns"), "k");
    EXPECT_EQ(find_op(spec, "redis_sink"), nullptr);
}

namespace {

std::string redis_sink_refusal(const std::string& with, bool upsert) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE r_out (k BIGINT, v BIGINT) WITH (connector='redis', host='localhost'" +
        std::string{upsert ? ", mode='upsert', primary_key='k'" : ", stream='s'"} + with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO r_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='redis' sink table's options: one the sinks do not read is
// refused, naming the ones they read; the source's options pass; the Streams
// options are refused with mode='upsert' and key_prefix without it; the planner
// derives key_columns itself.
TEST(SqlPhysical, RedisSinkTablesTakeOnlyOptionsTheSinksRead) {
    EXPECT_EQ(redis_sink_refusal(", port='6380', db='1', field='v', maxlen='100', "
                                 "approx_maxlen='0', batch_records='10', max_bytes='4096', "
                                 "max_record_bytes='512', command_timeout_ms='5000', "
                                 "linger_ms='100'",
                                 false),
              "");
    EXPECT_EQ(redis_sink_refusal(", group='g', consumer_prefix='c', count='10', block_ms='100', "
                                 "start_id='0', max_pending='5'",
                                 false),
              "");
    EXPECT_EQ(
        redis_sink_refusal(", key_prefix='p:', batch_records='10', command_timeout_ms='5'", true),
        "");
    auto why = redis_sink_refusal(", ttl='60'", false);
    EXPECT_NE(why.find("does not read option 'ttl'"), std::string::npos) << why;
    EXPECT_NE(why.find("command_timeout_ms"), std::string::npos) << why;
    why = redis_sink_refusal(", maxlen='10'", true);
    EXPECT_NE(why.find("not read with mode='upsert'"), std::string::npos) << why;
    why = redis_sink_refusal(", key_prefix='p:'", false);
    EXPECT_NE(why.find("read only with mode='upsert'"), std::string::npos) << why;
    why = redis_sink_refusal(", key_columns='k'", true);
    EXPECT_NE(why.find("PRIMARY KEY"), std::string::npos) << why;
}

namespace {

std::string rabbitmq_sink_refusal(const std::string& with) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE q_out (k BIGINT, v BIGINT) WITH (connector='rabbitmq', host='localhost', "
        "routing_key='q'" +
        with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO q_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='rabbitmq' sink table's options: one the sink does not read is
// refused, naming the ones it reads; the source's options pass.
TEST(SqlPhysical, RabbitMqSinkTablesTakeOnlyOptionsTheSinkReads) {
    EXPECT_EQ(rabbitmq_sink_refusal(", port='5673', vhost='/v', user='u', password='p', "
                                    "heartbeat_s='0', connect_timeout_ms='500', exchange='ex', "
                                    "persistent='false', mandatory='false', "
                                    "content_type='text/plain', confirm_timeout_ms='5000', "
                                    "max_unconfirmed='10', max_record_bytes='1024'"),
              "");
    EXPECT_EQ(rabbitmq_sink_refusal(", queue='q', consumer_tag='c', declare_queue='false', "
                                    "prefetch='5', poll_timeout_ms='10', batch_size='3'"),
              "");
    const auto why = rabbitmq_sink_refusal(", confirm_timeout='5000'");
    EXPECT_NE(why.find("does not read option 'confirm_timeout'"), std::string::npos) << why;
    EXPECT_NE(why.find("confirm_timeout_ms"), std::string::npos) << why;
}

namespace {

std::string nats_sink_refusal(const std::string& with) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE n_out (k BIGINT, v BIGINT) WITH (connector='nats', "
        "url='nats://localhost:4222', subject='s'" +
        with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO n_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='nats' sink table's options: one the sink does not read is
// refused, naming the ones it reads; the source's options pass.
TEST(SqlPhysical, NatsSinkTablesTakeOnlyOptionsTheSinkReads) {
    EXPECT_EQ(nats_sink_refusal(", user='u', password='p', client_name='c', "
                                "connect_timeout_ms='500', write_timeout_ms='500', "
                                "max_pending='10', max_pending_bytes='1024', "
                                "publish_timeout_ms='5000'"),
              "");
    EXPECT_EQ(nats_sink_refusal(", stream='S', durable='d', batch='5', fetch_timeout_ms='10', "
                                "ack_wait_s='2', max_lease_s='60', max_ack_pending='5'"),
              "");
    const auto why = nats_sink_refusal(", publish_timeout='5000'");
    EXPECT_NE(why.find("does not read option 'publish_timeout'"), std::string::npos) << why;
    EXPECT_NE(why.find("publish_timeout_ms"), std::string::npos) << why;
}

namespace {

std::string pulsar_sink_refusal(const std::string& with) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE p_out (k BIGINT, v BIGINT) WITH (connector='pulsar', "
        "service_url='pulsar://localhost:6650', topic='t'" +
        with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO p_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='pulsar' sink table's options: one the sink does not read is
// refused, naming the ones it reads; the source's options pass.
TEST(SqlPhysical, PulsarSinkTablesTakeOnlyOptionsTheSinkReads) {
    EXPECT_EQ(pulsar_sink_refusal(", token='env://T', operation_timeout_s='5', tls_ca='/ca.pem', "
                                  "tls_verify_hostname='false', batching='false', "
                                  "send_timeout_ms='5000', max_pending='10', "
                                  "max_pending_bytes='1024'"),
              "");
    EXPECT_EQ(pulsar_sink_refusal(", subscription='s', subscription_type='exclusive', "
                                  "receiver_queue_size='5', receive_timeout_ms='10', "
                                  "batch_size='3', subscribe_timeout_ms='100'"),
              "");
    const auto why = pulsar_sink_refusal(", send_timeout='5000'");
    EXPECT_NE(why.find("does not read option 'send_timeout'"), std::string::npos) << why;
    EXPECT_NE(why.find("send_timeout_ms"), std::string::npos) << why;
}

namespace {

std::string pubsub_sink_refusal(const std::string& with) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE ps_out (k BIGINT, v BIGINT) WITH (connector='pubsub', "
        "project='p', topic='t'" +
        with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO ps_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='pubsub' sink table's options: one the sink does not read is
// refused, naming the ones it reads; the source's options pass.
TEST(SqlPhysical, PubSubSinkTablesTakeOnlyOptionsTheSinkReads) {
    EXPECT_EQ(pubsub_sink_refusal(", endpoint='http://localhost:8085', auth_token='t', "
                                  "headers='X-A: 1', verify_tls='false', "
                                  "connect_timeout_ms='100', request_timeout_ms='200', "
                                  "batch_records='10', batch_bytes='1024', max_retries='2', "
                                  "dlq='drop', linger_ms='5'"),
              "");
    EXPECT_EQ(pubsub_sink_refusal(", subscription='s', max_messages='5', "
                                  "return_immediately='false', poll_interval_ms='10', "
                                  "retry_base_backoff_ms='20', ack_deadline_s='30', "
                                  "max_lease_s='60', max_outstanding='5', "
                                  "on_decode_error='drop'"),
              "");
    const auto why = pubsub_sink_refusal(", batch_record='10'");
    EXPECT_NE(why.find("does not read option 'batch_record'"), std::string::npos) << why;
    EXPECT_NE(why.find("batch_records"), std::string::npos) << why;
}

namespace {

std::string http_sink_refusal(const std::string& with) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE h_out (k BIGINT, v BIGINT) WITH (connector='http', format='json', "
        "url='http://localhost:8080'" +
        with + ")");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO h_out SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

// A connector='http' sink table's options: one the sink does not read is
// refused, naming the ones it reads.
TEST(SqlPhysical, HttpSinkTablesTakeOnlyOptionsTheSinkReads) {
    EXPECT_EQ(http_sink_refusal(", path='/ingest', bulk_format='ndjson', "
                                "content_type='application/x-ndjson', headers='X-A: 1', "
                                "verify_tls='false', connect_timeout_ms='100', "
                                "request_timeout_ms='200', batch_records='10', "
                                "batch_bytes='1024', max_retries='2', dlq='drop', linger_ms='5'"),
              "");
    const auto why = http_sink_refusal(", batch_size='10'");
    EXPECT_NE(why.find("does not read option 'batch_size'"), std::string::npos) << why;
    EXPECT_NE(why.find("batch_records"), std::string::npos) << why;
}

TEST(SqlPhysical, CassandraUpsertSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE cup (k BIGINT, v BIGINT) "
        "WITH (connector='cassandra', keyspace='ks', table='cup', mode='upsert', "
        "primary_key='k')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO cup SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "cassandra_upsert_sink_string");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("key_columns"), "k");
    EXPECT_EQ(find_op(spec, "cassandra_sink_string"), nullptr);
}

namespace {

// Plans INSERT INTO cs SELECT k, v FROM src_t into a connector='cassandra'
// table with the given options; returns the planner's refusal, or "" with the
// sink op's params in *params.
std::string cassandra_plan(const std::map<std::string, std::string>& options,
                           std::map<std::string, std::string>* params = nullptr) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    TableDef dst;
    dst.name = "cs";
    dst.columns.push_back(ColumnSpec{"k", arrow::int64()});
    dst.columns.push_back(ColumnSpec{"v", arrow::int64()});
    dst.properties = {{"connector", "cassandra"}, {"keyspace", "ks"}, {"table", "t"}};
    for (const auto& [k, v] : options) {
        if (v.empty()) {
            dst.properties.erase(k);
        } else {
            dst.properties[k] = v;
        }
    }
    if (dst.properties.count("mode") != 0 && dst.properties.at("mode") == "upsert") {
        dst.primary_key = {"k"};
    }
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO cs SELECT k, v FROM src_t");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        for (const char* name : {"cassandra_sink_string", "cassandra_upsert_sink_string"}) {
            if (const auto* op = find_op(spec, name); op != nullptr && params != nullptr) {
                *params = op->params;
            }
        }
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(SqlPhysical, CassandraOptionsAreCheckedWhenTheJobIsPlanned) {
    std::map<std::string, std::string> params;
    EXPECT_EQ(cassandra_plan({{"mode", "upsert"},
                              {"consistency", "local_quorum"},
                              {"request_timeout_ms", "3000"},
                              {"max_in_flight", "64"},
                              {"max_in_flight_bytes", "1048576"},
                              {"max_buffered_records", "500"},
                              {"max_buffered_bytes", "1048576"}},
                             &params),
              "");
    EXPECT_EQ(params.at("key_columns"), "k");
    EXPECT_EQ(params.at("consistency"), "local_quorum");
    EXPECT_EQ(params.at("max_in_flight"), "64");

    const auto typo = cassandra_plan({{"max_inflight", "64"}});
    EXPECT_NE(typo.find("does not read option 'max_inflight'"), std::string::npos) << typo;
    EXPECT_NE(typo.find("max_in_flight"), std::string::npos) << typo;
    EXPECT_NE(cassandra_plan({{"max_buffered_records", "5"}}).find("only mode='upsert' uses"),
              std::string::npos);
    EXPECT_NE(cassandra_plan({{"mode", "upsert"}, {"key_columns", "k"}})
                  .find("takes no 'key_columns' in SQL"),
              std::string::npos);
    EXPECT_NE(cassandra_plan({{"ssl", "true"}}).find("does not support TLS"), std::string::npos);
    EXPECT_NE(cassandra_plan({{"ssl_certfile", "/x.pem"}}).find("does not support TLS"),
              std::string::npos);
    EXPECT_NE(cassandra_plan({{"table", ""}}).find("needs 'table'"), std::string::npos);
    EXPECT_NE(cassandra_plan({{"changelog", "true"}}).find("does not support changelog='true'"),
              std::string::npos);
    const auto eo = cassandra_plan({{"delivery_guarantee", "exactly_once"}});
    EXPECT_NE(eo.find("exactly"), std::string::npos) << eo;
}

namespace {

// Plans INSERT INTO pts SELECT k, v FROM src_t into a connector='influxdb' table
// with the given options; returns the planner's refusal, or "" with the sink
// op's params in *params.
std::string influxdb_plan(const std::map<std::string, std::string>& options,
                          std::map<std::string, std::string>* params = nullptr) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    TableDef dst;
    dst.name = "pts";
    dst.columns.push_back(ColumnSpec{"k", arrow::int64()});
    dst.columns.push_back(ColumnSpec{"v", arrow::int64()});
    dst.properties = {{"connector", "influxdb"},
                      {"url", "http://influx:8086"},
                      {"org", "o"},
                      {"bucket", "b"},
                      {"token", "env://TOKEN"},
                      {"measurement", "m"}};
    for (const auto& [k, v] : options) {
        dst.properties[k] = v;
    }
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO pts SELECT k, v FROM src_t");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        if (const auto* op = find_op(spec, "influxdb_sink"); op != nullptr && params != nullptr) {
            *params = op->params;
        }
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(SqlPhysical, InfluxDbOptionsAreCheckedWhenTheJobIsPlanned) {
    std::map<std::string, std::string> params;
    EXPECT_EQ(influxdb_plan({{"tags", "k"},
                             {"timestamp_field", "v"},
                             {"precision", "s"},
                             {"number_fields", "typed"},
                             {"request_timeout_ms", "5000"},
                             {"dlq", "drop"}},
                            &params),
              "");
    EXPECT_EQ(params.at("timestamp_field"), "v");
    EXPECT_EQ(params.at("number_fields"), "typed");
    EXPECT_EQ(params.at("token"), "env://TOKEN");
    const auto typo = influxdb_plan({{"timestamp_feild", "v"}});
    EXPECT_NE(typo.find("does not read option 'timestamp_feild'"), std::string::npos) << typo;
    EXPECT_NE(typo.find("timestamp_field"), std::string::npos) << typo;
    EXPECT_NE(influxdb_plan({{"changelog", "true"}}).find("does not support changelog='true'"),
              std::string::npos);
    EXPECT_NE(influxdb_plan({{"mode", "upsert"}, {"primary_key", "k"}}).find("mode='upsert'"),
              std::string::npos);
}

std::string prometheus_plan(const std::map<std::string, std::string>& options,
                            const clink::cluster::OperatorSpec** sink_out = nullptr,
                            clink::cluster::JobGraphSpec* spec_out = nullptr,
                            std::uint32_t parallelism = 1) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    TableDef dst;
    dst.name = "gauges";
    dst.columns.push_back(ColumnSpec{"k", arrow::int64()});
    dst.columns.push_back(ColumnSpec{"v", arrow::int64()});
    dst.properties = {{"connector", "prometheus"},
                      {"url", "http://pushgateway:9091"},
                      {"job", "j"},
                      {"value_field", "v"}};
    for (const auto& [k, v] : options) {
        dst.properties[k] = v;
    }
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO gauges SELECT k, v FROM src_t");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        clink::cluster::apply_job_parallelism(spec, parallelism);
        if (spec_out != nullptr) {
            *spec_out = spec;
            if (sink_out != nullptr) {
                *sink_out = find_op(*spec_out, "prometheus_sink");
            }
        }
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

TEST(SqlPhysical, PrometheusOptionsAreCheckedWhenTheJobIsPlanned) {
    clink::cluster::JobGraphSpec spec;
    const clink::cluster::OperatorSpec* sink = nullptr;
    EXPECT_EQ(prometheus_plan({{"push_series", "all"},
                               {"max_series", "50"},
                               {"grouping", "region=eu"},
                               {"dlq", "drop"},
                               {"request_timeout_ms", "5000"}},
                              &sink,
                              &spec,
                              /*parallelism=*/4),
              "");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("push_series"), "all");
    EXPECT_EQ(sink->params.at("grouping"), "region=eu");
    // Pinned to one subtask at a job parallelism of 4: the group's only writer.
    EXPECT_EQ(sink->parallelism, 1U);
    const auto typo = prometheus_plan({{"push_serie", "all"}});
    EXPECT_NE(typo.find("does not read option 'push_serie'"), std::string::npos) << typo;
    EXPECT_NE(typo.find("push_series"), std::string::npos) << typo;
    EXPECT_NE(prometheus_plan({{"changelog", "true"}}).find("does not support changelog='true'"),
              std::string::npos);
    EXPECT_NE(prometheus_plan({{"mode", "upsert"}, {"primary_key", "k"}}).find("mode='upsert'"),
              std::string::npos);
}

std::string splunk_plan(const std::map<std::string, std::string>& options,
                        const clink::cluster::OperatorSpec** sink_out = nullptr,
                        clink::cluster::JobGraphSpec* spec_out = nullptr,
                        const std::string& connector = "splunk_hec") {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    TableDef dst;
    dst.name = "events";
    dst.columns.push_back(ColumnSpec{"k", arrow::int64()});
    dst.columns.push_back(ColumnSpec{"v", arrow::int64()});
    dst.properties = {
        {"connector", connector}, {"url", "https://splunk:8088"}, {"token", "env://HEC_TOKEN"}};
    for (const auto& [k, v] : options) {
        if (v.empty()) {
            dst.properties.erase(k);
        } else {
            dst.properties[k] = v;
        }
    }
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO events SELECT k, v FROM src_t");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        if (spec_out != nullptr) {
            *spec_out = spec;
            if (sink_out != nullptr) {
                *sink_out = find_op(*spec_out, "splunk_hec_sink");
            }
        }
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

// Both connector names reach the sink with every option it reads, an option it
// does not read is refused naming the ones it does, and url and token are
// required, all when the job is planned.
TEST(SqlPhysical, SplunkHecOptionsAreCheckedWhenTheJobIsPlanned) {
    for (const std::string connector : {"splunk_hec", "splunk"}) {
        clink::cluster::JobGraphSpec spec;
        const clink::cluster::OperatorSpec* sink = nullptr;
        EXPECT_EQ(splunk_plan({{"ack", "indexer"},
                               {"ack_timeout_ms", "60000"},
                               {"max_pending_acks", "10"},
                               {"ack_poll_ms", "500"},
                               {"sourcetype", "_json"},
                               {"dlq", "drop"},
                               {"format", "json"},
                               {"request_timeout_ms", "5000"}},
                              &sink,
                              &spec,
                              connector),
                  "")
            << connector;
        ASSERT_NE(sink, nullptr) << connector;
        EXPECT_EQ(sink->params.at("ack"), "indexer");
        EXPECT_EQ(sink->params.at("token"), "env://HEC_TOKEN");
        EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
    }
    const auto typo = splunk_plan({{"sourcetpye", "_json"}});
    EXPECT_NE(typo.find("connector='splunk_hec' does not read option 'sourcetpye'"),
              std::string::npos)
        << typo;
    EXPECT_NE(typo.find("sourcetype"), std::string::npos) << typo;
    EXPECT_NE(splunk_plan({{"token", ""}}).find("needs 'token'"), std::string::npos);
    EXPECT_NE(splunk_plan({{"url", ""}}, nullptr, nullptr, "splunk").find("needs 'url'"),
              std::string::npos);
    const auto eo = splunk_plan({{"delivery_guarantee", "exactly_once"}});
    EXPECT_NE(eo.find("'exactly_once' is supported only for"), std::string::npos) << eo;
}

std::string kinesis_sink_plan(const std::map<std::string, std::string>& options,
                              const clink::cluster::OperatorSpec** sink_out = nullptr,
                              clink::cluster::JobGraphSpec* spec_out = nullptr) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    TableDef dst;
    dst.name = "keyed";
    dst.columns.push_back(ColumnSpec{"k", arrow::int64()});
    dst.columns.push_back(ColumnSpec{"v", arrow::int64()});
    dst.properties = {{"connector", "kinesis"}, {"stream", "orders"}};
    for (const auto& [k, v] : options) {
        if (v.empty()) {
            dst.properties.erase(k);
        } else {
            dst.properties[k] = v;
        }
    }
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO keyed SELECT k, v FROM src_t");
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        if (spec_out != nullptr) {
            *spec_out = spec;
            if (sink_out != nullptr) {
                *sink_out = find_op(*spec_out, "kinesis_sink");
            }
        }
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

// A connector='kinesis' sink table reaches the sink with every option it reads;
// an option it does not read is refused naming the ones it does, so a misspelt
// partition_key cannot quietly route every row by a counter; stream is
// required; all when the job is planned.
TEST(SqlPhysical, KinesisSinkOptionsAreCheckedWhenTheJobIsPlanned) {
    clink::cluster::JobGraphSpec spec;
    const clink::cluster::OperatorSpec* sink = nullptr;
    EXPECT_EQ(kinesis_sink_plan({{"partition_key", "k"},
                                 {"region", "eu-west-2"},
                                 {"endpoint_override", "http://127.0.0.1:4566"},
                                 {"batch_records", "100"},
                                 {"max_record_bytes", "2097152"},
                                 {"max_request_bytes", "10485760"},
                                 {"max_retries", "4"},
                                 {"retry_timeout_ms", "30000"},
                                 {"linger_ms", "50"},
                                 {"connect_timeout_ms", "2000"},
                                 {"request_timeout_ms", "5000"},
                                 {"dlq", "drop"},
                                 {"format", "json"}},
                                &sink,
                                &spec),
              "");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("partition_key"), "k");
    EXPECT_EQ(sink->params.at("max_record_bytes"), "2097152");
    EXPECT_EQ(sink->params.at("stream"), "orders");
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
    const auto typo = kinesis_sink_plan({{"partitionkey", "k"}});
    EXPECT_NE(typo.find("a connector='kinesis' sink does not read option 'partitionkey'"),
              std::string::npos)
        << typo;
    EXPECT_NE(typo.find("partition_key"), std::string::npos) << typo;
    // A source's option on a sink table would be ignored, so it is refused too.
    EXPECT_NE(kinesis_sink_plan({{"initial_position", "latest"}}).find("'initial_position'"),
              std::string::npos);
    EXPECT_NE(kinesis_sink_plan({{"stream", ""}}).find("needs 'stream'"), std::string::npos);
    const auto eo = kinesis_sink_plan({{"delivery_guarantee", "exactly_once"}});
    EXPECT_NE(eo.find("exactly_once"), std::string::npos) << eo;
}

TEST(SqlPhysical, CommitGroupThreadsThroughToSinkParams) {
    // commit_group property on the table flows through the
    // physical planner into OperatorSpec.params, where sink factories
    // pick it up and call set_commit_group on the constructed sink.
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE eo_grouped (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/grp/', "
        "      delivery_guarantee='exactly_once', commit_group='atomic-out')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO eo_grouped SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "file_2pc_sink_row");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("commit_group"), "atomic-out");
}

TEST(SqlPhysical, FileUpsertSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE up (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson', "
        "      mode='upsert', primary_key='k')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO up SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "file_json_upsert_sink");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("primary_key"), "k");
    EXPECT_EQ(find_op(spec, "file_json_sink"), nullptr);
}

TEST(SqlPhysical, KafkaUpsertSinkSelected) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE src_t (k BIGINT, v BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE up (k BIGINT, v BIGINT) "
        "WITH (connector='kafka', format='json', topic='topk', "
        "      bootstrap='localhost:9092', brokers='localhost:9092', "
        "      mode='upsert', primary_key='k')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO up SELECT k, v FROM src_t");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sink = find_op(spec, "kafka_upsert_sink_string");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("primary_key"), "k");
    // The row_to_json_string bridge sits between the source and the sink.
    EXPECT_NE(find_op(spec, "row_to_json_string"), nullptr);
}

TEST(SqlPhysical, TopNPerKeyEmitsTopNPerKeyRowOp) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (user_id BIGINT, ts BIGINT, page TEXT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, ts BIGINT, page TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson', "
        "      mode='upsert', primary_key='user_id, ts')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT * FROM "
                            "(SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts DESC)"
                            " AS rn FROM t) sub WHERE rn <= 2");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* op = find_op(spec, "top_n_per_key_row");
    ASSERT_NE(op, nullptr);
    EXPECT_EQ(op->params.at("count"), "2");
    EXPECT_EQ(op->params.at("partition_columns"), "user_id");
    EXPECT_EQ(op->params.at("sort_columns"), "ts");
    EXPECT_EQ(op->params.at("sort_descending"), "1");
    EXPECT_EQ(op->params.at("rank_kind"), "row_number");
    EXPECT_EQ(op->key_by, "row_key");
}

TEST(SqlPhysical, RankAndDenseRankTopNEmitRankKindParam) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (user_id BIGINT, ts BIGINT, page TEXT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, ts BIGINT, page TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson', "
        "      mode='upsert', primary_key='user_id, ts')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));

    PhysicalPlanner pp;
    {
        auto plan = bind_insert(cat,
                                "INSERT INTO out_t SELECT * FROM "
                                "(SELECT *, RANK() OVER (PARTITION BY user_id ORDER BY ts DESC)"
                                " AS rn FROM t) sub WHERE rn <= 2");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* op = find_op(spec, "top_n_per_key_row");
        ASSERT_NE(op, nullptr);
        EXPECT_EQ(op->params.at("rank_kind"), "rank");
    }
    {
        auto plan =
            bind_insert(cat,
                        "INSERT INTO out_t SELECT * FROM "
                        "(SELECT *, DENSE_RANK() OVER (PARTITION BY user_id ORDER BY ts DESC)"
                        " AS rn FROM t) sub WHERE rn <= 2");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* op = find_op(spec, "top_n_per_key_row");
        ASSERT_NE(op, nullptr);
        EXPECT_EQ(op->params.at("rank_kind"), "dense_rank");
    }
}

TEST(SqlPhysical, OrderByLimitEmitsTopNRowWithParams) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (a BIGINT, b TEXT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson');"
        "CREATE TABLE out_t (a BIGINT, b TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan =
        bind_insert(cat, "INSERT INTO out_t SELECT a, b FROM t ORDER BY a DESC, b ASC LIMIT 4");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* tn = find_op(spec, "top_n_row");
    ASSERT_NE(tn, nullptr);
    EXPECT_EQ(tn->params.at("count"), "4");
    EXPECT_EQ(tn->params.at("sort_columns"), "a,b");
    EXPECT_EQ(tn->params.at("sort_descending"), "1,0");
}

TEST(SqlPhysical, LimitEmitsLimitRowWithCount) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT user_id, url FROM clicks LIMIT 3");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* lim = find_op(spec, "limit_row");
    ASSERT_NE(lim, nullptr);
    EXPECT_EQ(lim->params.at("count"), "3");
}

TEST(SqlPhysical, SelectDistinctEmitsDistinctRowKeyedByAllColumns) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT DISTINCT user_id, url FROM clicks");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* dist = find_op(spec, "distinct_row");
    ASSERT_NE(dist, nullptr);
    EXPECT_EQ(dist->key_by, "row_key");

    const auto* keyer = find_op(spec, "row_compute_key");
    ASSERT_NE(keyer, nullptr);
    EXPECT_EQ(keyer->params.at("columns"), "user_id,url");
    ASSERT_EQ(dist->inputs.size(), 1u);
    EXPECT_EQ(dist->inputs[0], keyer->id);
    // distinct_row builds its checkpointed per-row KeyedState key from the SAME
    // columns the keyer hashes, so the seen-marker routes to the record's
    // key-group. The planner must therefore hand it the identical column list.
    EXPECT_EQ(dist->params.at("columns"), "user_id,url");
}

TEST(SqlPhysical, HavingEmitsFilterRowPredicateAfterAggregate) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders GROUP BY user_id HAVING total > 100");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* agg = find_op(spec, "aggregate_row");
    ASSERT_NE(agg, nullptr);
    const auto* having = find_op(spec, "filter_row_predicate");
    ASSERT_NE(having, nullptr);
    ASSERT_EQ(having->inputs.size(), 1u);
    EXPECT_EQ(having->inputs[0], agg->id);
    EXPECT_NE(having->params.at("predicate").find("\"col\":\"total\""), std::string::npos);
}

TEST(SqlPhysical, UnboundedGroupByEmitsAggregateRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders GROUP BY user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* agg = find_op(spec, "aggregate_row");
    ASSERT_NE(agg, nullptr);
    EXPECT_EQ(agg->params.at("group_keys"), "user_id");
    EXPECT_NE(agg->params.at("aggregates").find("\"fn\":\"sum\""), std::string::npos);
    EXPECT_NE(agg->params.at("aggregates").find("\"name\":\"total\""), std::string::npos);
    EXPECT_EQ(agg->key_by, "row_key");

    const auto* keyer = find_op(spec, "row_compute_key");
    ASSERT_NE(keyer, nullptr);
    EXPECT_EQ(keyer->params.at("columns"), "user_id");
    ASSERT_EQ(agg->inputs.size(), 1u);
    EXPECT_EQ(agg->inputs[0], keyer->id);

    // No assign_timestamps_row: the unbounded path doesn't need a
    // watermark.
    EXPECT_EQ(find_op(spec, "assign_timestamps_row"), nullptr);
    EXPECT_EQ(find_op(spec, "tumbling_window_row"), nullptr);
}

TEST(SqlPhysical, MultiColumnGroupByPassesAllKeysToKeyer) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (region TEXT, user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/o.ndjson', "
        "event_time_column='ts');"
        "CREATE TABLE out_t (region TEXT, user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/x.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan =
        bind_insert(cat,
                    "INSERT INTO out_t SELECT region, user_id, SUM(amount) AS total "
                    "FROM orders GROUP BY TUMBLE(ts, INTERVAL '1' SECOND), region, user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* keyer = find_op(spec, "row_compute_key");
    ASSERT_NE(keyer, nullptr);
    EXPECT_EQ(keyer->params.at("columns"), "region,user_id");
}

TEST(SqlPhysical, IntervalJoinEmitsRowComputeKeyOnEachSide) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, click_ts BIGINT, page TEXT) "
        "WITH (connector='file', format='json', path='/tmp/c.ndjson', "
        "event_time_column='click_ts');"
        "CREATE TABLE imps (uid BIGINT, imp_ts BIGINT, ad TEXT) "
        "WITH (connector='file', format='json', path='/tmp/i.ndjson', "
        "event_time_column='imp_ts');"
        "CREATE TABLE out_t (c_user_id BIGINT, c_click_ts BIGINT, c_page TEXT, "
        "i_uid BIGINT, i_imp_ts BIGINT, i_ad TEXT) "
        "WITH (connector='file', format='json', path='/tmp/joined.ndjson')");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT * FROM clicks c JOIN imps i "
                            "ON c.user_id = i.uid AND c.click_ts BETWEEN i.imp_ts - "
                            "INTERVAL '5' SECOND AND i.imp_ts + INTERVAL '10' SECOND");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    // Two row_compute_key ops: one for each side of the join.
    int keyers = 0;
    for (const auto& op : spec.ops) {
        if (op.type == "row_compute_key")
            ++keyers;
    }
    EXPECT_EQ(keyers, 2);

    const auto* jn = find_op(spec, "interval_join_row");
    ASSERT_NE(jn, nullptr);
    EXPECT_EQ(jn->key_by, "row_key");
    ASSERT_EQ(jn->inputs.size(), 2u);
    // Both join inputs come from row_compute_key ops.
    for (const auto& input_id : jn->inputs) {
        bool from_keyer = false;
        for (const auto& op : spec.ops) {
            if (op.id == input_id && op.type == "row_compute_key") {
                from_keyer = true;
                break;
            }
        }
        EXPECT_TRUE(from_keyer) << "join input " << input_id << " not from row_compute_key";
    }
}

TEST(SqlPhysical, GroupBySessionEmitsSessionWindowRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, ts BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/c.ndjson', "
        "event_time_column='ts');"
        "CREATE TABLE out_t (user_id BIGINT, n BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, COUNT(*) AS n FROM clicks "
                            "GROUP BY SESSION(ts, INTERVAL '30' SECOND), user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* sess = find_op(spec, "session_window_row");
    ASSERT_NE(sess, nullptr);
    EXPECT_EQ(sess->params.at("gap_ms"), "30000");
    EXPECT_EQ(sess->params.at("group_keys"), "user_id");
}

TEST(SqlPhysical, GroupByHopEmitsHoppingWindowRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson', "
        "event_time_column='ts');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders "
                            "GROUP BY HOP(ts, INTERVAL '10' SECOND, INTERVAL '1' SECOND), user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* agg = find_op(spec, "hopping_window_row");
    ASSERT_NE(agg, nullptr);
    EXPECT_EQ(agg->params.at("size_ms"), "10000");
    EXPECT_EQ(agg->params.at("slide_ms"), "1000");
    EXPECT_EQ(agg->params.at("group_keys"), "user_id");
}

TEST(SqlPhysical, GroupByCumulateEmitsCumulateWindowRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson', "
        "event_time_column='ts');"
        "CREATE TABLE out_t (user_id BIGINT, total BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT user_id, SUM(amount) AS total "
                            "FROM orders "
                            "GROUP BY CUMULATE(ts, 1000, 3000), user_id");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* agg = find_op(spec, "cumulate_window_row");
    ASSERT_NE(agg, nullptr);
    EXPECT_EQ(agg->params.at("size_ms"), "3000");
    EXPECT_EQ(agg->params.at("step_ms"), "1000");
    EXPECT_EQ(agg->params.at("group_keys"), "user_id");
}

TEST(SqlPhysical, OverAggregateEmitsOverAggregateRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE evt (user_id BIGINT, ts BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/evt.ndjson', event_time_column='ts');"
        "CREATE TABLE out_t (user_id BIGINT, ts BIGINT, amount BIGINT, running BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat,
                            "INSERT INTO out_t SELECT *, SUM(amount) OVER "
                            "(PARTITION BY user_id ORDER BY ts) AS running FROM evt");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* op = find_op(spec, "over_aggregate_row");
    ASSERT_NE(op, nullptr);
    EXPECT_EQ(op->params.at("time_column"), "ts");
    EXPECT_EQ(op->params.at("partition_columns"), "user_id");
    EXPECT_EQ(op->key_by, "row_key");
    EXPECT_NE(op->params.at("outputs").find("\"running\""), std::string::npos);
    EXPECT_NE(op->params.at("outputs").find("\"sum\""), std::string::npos);
}

TEST(SqlPhysical, InAndNotInEmitSemiJoinRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson');"
        "CREATE TABLE vips (user_id BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/vips.ndjson');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', changelog='true', "
        "path='/tmp/out.ndjson')");  // NOT IN retracts, so the sink takes a changelog
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[2]));
    PhysicalPlanner pp;
    {
        auto plan = bind_insert(
            cat,
            "INSERT INTO out_t SELECT * FROM clicks WHERE user_id IN (SELECT user_id FROM vips)");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* op = find_op(spec, "semi_join_row");
        ASSERT_NE(op, nullptr);
        EXPECT_EQ(op->params.at("left_key_column"), "user_id");
        EXPECT_EQ(op->params.at("right_key_column"), "user_id");
        EXPECT_EQ(op->params.at("anti"), "0");
        EXPECT_EQ(op->key_by, "row_key");
        EXPECT_EQ(op->params.at(std::string{cluster::kForcedSingletonParam}), "true");
    }
    {
        auto plan = bind_insert(cat,
                                "INSERT INTO out_t SELECT * FROM clicks WHERE user_id NOT IN "
                                "(SELECT user_id FROM vips)");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        const auto* op = find_op(spec, "semi_join_row");
        ASSERT_NE(op, nullptr);
        EXPECT_EQ(op->params.at("anti"), "1");
        EXPECT_EQ(op->params.at(std::string{cluster::kForcedSingletonParam}), "true");
    }
}

// A table with one column that is not TEXT is a table of typed rows: a column
// of another type cannot carry a record whole as a line. INSERT INTO a
// one-column table used to be refused as a channel mismatch.
TEST(SqlPhysical, AOneColumnTableThatIsNotTextCarriesTypedRows) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson');"
        "CREATE TABLE ids (user_id BIGINT) WITH (connector='print');"
        "CREATE TABLE just_ids (user_id BIGINT) "
        "WITH (connector='file', path='/tmp/ids.ndjson')");
    for (const auto& statement : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(statement));
    }
    PhysicalPlanner pp;
    {
        auto plan = bind_insert(cat, "INSERT INTO ids SELECT user_id FROM clicks");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        EXPECT_NE(find_op(spec, "print_sink_row"), nullptr);
    }
    {
        // As a source too: its records are JSON objects, as a wider table's are.
        auto plan = bind_insert(cat, "INSERT INTO ids SELECT user_id FROM just_ids");
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        EXPECT_NE(find_op(spec, "file_json_source"), nullptr);
        EXPECT_NE(find_op(spec, "print_sink_row"), nullptr);
    }
}

// A table of text lines against a table of typed rows is refused, and the
// refusal names both tables, says which one is the lines of text, and what to
// declare.
TEST(SqlPhysical, ALineTableAgainstARowTableIsRefusedByName) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson');"
        "CREATE TABLE urls (url TEXT) WITH (connector='file', path='/tmp/urls.txt');"
        "CREATE TABLE wide (url TEXT, n BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/wide.ndjson')");
    for (const auto& statement : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(statement));
    }
    PhysicalPlanner pp;
    auto refusal = [&](const char* sql) {
        auto plan = bind_insert(cat, sql);
        try {
            (void)pp.compile(static_cast<const LogicalSink&>(*plan));
        } catch (const std::exception& e) {
            return std::string{e.what()};
        }
        return std::string{"(compiled)"};
    };
    {
        const auto message = refusal("INSERT INTO urls SELECT url FROM clicks");
        EXPECT_NE(message.find("source 'clicks' carries typed rows"), std::string::npos) << message;
        EXPECT_NE(message.find("sink 'urls' has one TEXT column and no format"), std::string::npos)
            << message;
        EXPECT_NE(message.find("add format='json' to 'urls'"), std::string::npos) << message;
    }
    {
        const auto message = refusal("INSERT INTO wide SELECT url, 1 FROM urls");
        EXPECT_NE(message.find("source 'urls' has one TEXT column and no format"),
                  std::string::npos)
            << message;
        EXPECT_NE(message.find("add format='json' to 'urls'"), std::string::npos) << message;
    }
}

// A table of text lines prints as it is: the print sink has a form for lines.
TEST(SqlPhysical, ALineTablePrintsThroughTheLineSink) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE lines (line TEXT) WITH (connector='file', path='/tmp/in.txt');"
        "CREATE TABLE shown (line TEXT) WITH (connector='print')");
    for (const auto& statement : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(statement));
    }
    PhysicalPlanner pp;
    auto plan = bind_insert(cat, "INSERT INTO shown SELECT line FROM lines");
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_NE(find_op(spec, "file_text_source"), nullptr);
    EXPECT_NE(find_op(spec, "print_sink_string"), nullptr);
}

// The Delta and Iceberg sinks write from subtask 0 alone, so the plan keeps
// them on one subtask whatever parallelism the job is fanned out to, with the
// operators in front fanning in. They used to fan out with the job, and every
// subtask beside the writer took its share of the rows and dropped it.
TEST(SqlPhysical, SingleWriterTableSinksStayOnOneSubtask) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE clicks (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/clicks.ndjson');"
        "CREATE TABLE lake (user_id BIGINT, url TEXT) "
        "WITH (connector='delta', format='json', path='/tmp/lake');"
        "CREATE TABLE ice (user_id BIGINT, url TEXT) "
        "WITH (connector='iceberg', format='json', warehouse='/tmp/wh', table='ice')");
    for (std::size_t i = 0; i < 3; ++i) {
        cat.register_table(std::get<ast::CreateTableStmt>(s.statements[i]));
    }
    PhysicalPlanner pp;
    for (const auto& [target, sink_type] :
         {std::pair{"lake", "delta_row_sink"}, std::pair{"ice", "iceberg_row_sink"}}) {
        const std::string sql = std::string{"INSERT INTO "} + target +
                                " SELECT user_id, url FROM clicks WHERE user_id > 0";
        auto plan = bind_insert(cat, sql.c_str());
        auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
        cluster::apply_job_parallelism(spec, 4);
        const auto* sink = find_op(spec, sink_type);
        ASSERT_NE(sink, nullptr) << sink_type;
        EXPECT_TRUE(cluster::is_forced_singleton(*sink)) << sink_type;
        EXPECT_EQ(sink->parallelism, 1u) << sink_type;
        const auto* source = find_op(spec, "file_json_source");
        ASSERT_NE(source, nullptr);
        EXPECT_EQ(source->parallelism, 4u) << "the rest of the plan still fans out";
    }
}

// #49: multi-column NOT IN lowers to a composite null-aware anti semi_join_row.
TEST(SqlPhysical, MultiColumnNotInEmitsCompositeAntiSemiJoinRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE t (a BIGINT, b BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/t.ndjson');"
        "CREATE TABLE s (x BIGINT, y BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/s.ndjson');"
        "CREATE TABLE out_t (a BIGINT, b BIGINT) "
        "WITH (connector='file', format='json', changelog='true', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[2]));
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT * FROM t WHERE (a, b) NOT IN (SELECT x, y FROM s)");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* op = find_op(spec, "semi_join_row");
    ASSERT_NE(op, nullptr);
    EXPECT_EQ(op->params.at("left_key_column"), "a,b");
    EXPECT_EQ(op->params.at("right_key_column"), "x,y");
    EXPECT_EQ(op->params.at("anti"), "1");
    EXPECT_EQ(op->params.at("null_aware"), "1");
    EXPECT_EQ(op->key_by, "row_key");
    EXPECT_EQ(op->params.at(std::string{cluster::kForcedSingletonParam}), "true");
}

TEST(SqlPhysical, ScalarSubqueryEmitsBroadcastFilter) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (id BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson');"
        "CREATE TABLE refs (amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/refs.ndjson');"
        "CREATE TABLE out_t (id BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[2]));
    auto plan = bind_insert(
        cat,
        "INSERT INTO out_t SELECT * FROM orders WHERE amount > (SELECT avg(amount) FROM refs)");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* op = find_op(spec, "scalar_broadcast_filter_row");
    ASSERT_NE(op, nullptr);
    EXPECT_EQ(op->params.at("test_column"), "amount");
    EXPECT_EQ(op->params.at("comparison_op"), "gt");
    EXPECT_FALSE(op->params.at("scalar_column").empty());
    // The scalar side compiled to a global aggregate.
    EXPECT_NE(find_op(spec, "aggregate_row"), nullptr);
}

// #55: scalar subquery as a SELECT item -> scalar_project_row op fed by
// the main scan and the empty-group aggregate.
TEST(SqlPhysical, ScalarSubqueryInSelectEmitsScalarProjectRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE orders (id BIGINT, amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/orders.ndjson');"
        "CREATE TABLE refs (amount BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/refs.ndjson');"
        "CREATE TABLE out_t (id BIGINT, a BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[2]));
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT id, (SELECT max(amount) FROM refs) AS a FROM orders");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* op = find_op(spec, "scalar_project_row");
    ASSERT_NE(op, nullptr);
    EXPECT_FALSE(op->params.at("output_column").empty());
    EXPECT_EQ(op->params.at("scalar_column"), op->params.at("output_column"));
    ASSERT_EQ(op->inputs.size(), 2U);  // [0]=main, [1]=scalar
    EXPECT_EQ(op->params.at(std::string{cluster::kForcedSingletonParam}), "true");
    // The scalar side compiled to a global aggregate.
    EXPECT_NE(find_op(spec, "aggregate_row"), nullptr);
}

TEST(SqlPhysical, EventTimeColumnEmitsAssignTimestampsRow) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (user_id BIGINT, ts BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson', "
        "event_time_column='ts', watermark_lag_ms='5000');"
        "CREATE TABLE out_t (user_id BIGINT, url TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT user_id, url FROM events");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* ts = find_op(spec, "assign_timestamps_row");
    ASSERT_NE(ts, nullptr);
    EXPECT_EQ(ts->params.at("column"), "ts");
    EXPECT_EQ(ts->params.at("out_of_order_ms"), "5000");
    EXPECT_EQ(ts->out_channel, "row");

    // Source params must NOT carry event_time_column / watermark_lag_ms
    // (the planner consumed them to wire the timestamps op).
    const auto* src = find_op(spec, "file_json_source");
    ASSERT_NE(src, nullptr);
    EXPECT_EQ(src->params.count("event_time_column"), 0u);
    EXPECT_EQ(src->params.count("watermark_lag_ms"), 0u);
    EXPECT_EQ(src->params.at("path"), "/tmp/in.ndjson");

    // ts op's input is the source; downstream chain (project / sink)
    // builds on the ts op's id.
    ASSERT_EQ(ts->inputs.size(), 1u);
    EXPECT_EQ(ts->inputs[0], src->id);
    const auto* proj = find_op(spec, "project_row");
    ASSERT_NE(proj, nullptr);
    EXPECT_EQ(proj->inputs[0], ts->id);
}

TEST(SqlPhysical, NoEventTimeMeansNoAssignTimestamps) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (a BIGINT, b TEXT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE out_t (a BIGINT, b TEXT) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO out_t SELECT a, b FROM events");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    EXPECT_EQ(find_op(spec, "assign_timestamps_row"), nullptr);
}

TEST(SqlPhysical, ArithmeticExpressionEmitsOpInOutputs) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE events (user_id BIGINT, age BIGINT) "
        "WITH (connector='file', format='json', path='/tmp/in.ndjson');"
        "CREATE TABLE out_t (uid BIGINT, plus_one DOUBLE PRECISION) "
        "WITH (connector='file', format='json', path='/tmp/out.ndjson')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(
        cat, "INSERT INTO out_t SELECT user_id AS uid, age + 1 AS plus_one FROM events");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    const auto* proj = find_op(spec, "project_row");
    ASSERT_NE(proj, nullptr);
    const auto& out_text = proj->params.at("outputs");
    EXPECT_NE(out_text.find("\"op\":\"add\""), std::string::npos);
    EXPECT_NE(out_text.find("\"col\":\"age\""), std::string::npos);
    EXPECT_NE(out_text.find("\"lit\":1"), std::string::npos);
}

TEST(SqlPhysical, WhereLowersToFilterStringPredicate) {
    Catalog cat;
    register_text(cat, "src_t", "file", "/tmp/in");
    register_text(cat, "dst_t", "file", "/tmp/out");
    auto plan = bind_insert(cat, "INSERT INTO dst_t SELECT line FROM src_t WHERE line = 'hi'");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));
    // 4 ops: scan, filter, project, sink.
    EXPECT_EQ(spec.ops.size(), 4u);
    const auto* filter = find_op(spec, "filter_string_predicate");
    ASSERT_NE(filter, nullptr);
    ASSERT_EQ(filter->params.count("predicate"), 1u);
    EXPECT_NE(filter->params.at("predicate").find("\"op\":\"eq\""), std::string::npos);
    EXPECT_NE(filter->params.at("predicate").find("\"literal\":\"hi\""), std::string::npos);
}

TEST(SqlPhysical, RejectsUnknownConnector) {
    Catalog cat;
    auto s = parse(
        "CREATE TABLE weird_src (line TEXT) WITH (connector='snowflake', path='/x');"
        "CREATE TABLE dst_t (line TEXT) WITH (connector='file', path='/tmp/y')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[1]));
    auto plan = bind_insert(cat, "INSERT INTO dst_t SELECT line FROM weird_src");
    PhysicalPlanner pp;
    EXPECT_THROW(pp.compile(static_cast<const LogicalSink&>(*plan)), TranslationError);
}

// A plan carrying a null child (e.g. an optimizer pass that threw mid-rewrite and
// left a moved-out slot) must be rejected by the planner with a clean
// TranslationError, never dereferenced into a crash. Exercised end-to-end: a
// forced throw inside reorder_subtree's commit window (after move_leaves nulls a
// join's slot) is absorbed by optimize()'s guard, which returns the now-null-child
// plan; compiling it must surface the null cleanly.
TEST(SqlPhysical, MidReorderThrowYieldsNullChildRejectedCleanly) {
    Catalog cat;
    register_json(cat, "big", "(k BIGINT, bv BIGINT)", "row_count='1000000', ndv_k='1000000'");
    register_json(cat, "mid", "(k BIGINT, mv BIGINT)", "row_count='1000', ndv_k='1000'");
    register_json(cat, "small", "(k BIGINT, sv BIGINT)", "row_count='10', ndv_k='10'");
    register_json(cat, "dst", "(bv BIGINT)", "");
    auto plan = bind_insert(cat,
                            "INSERT INTO dst SELECT big_bv FROM big JOIN mid ON big.k = mid.k "
                            "JOIN small ON mid.k = small.k");

    reorder_detail::force_throw_after_move_flag() = true;
    std::unique_ptr<LogicalPlan> opt;
    EXPECT_NO_THROW({ opt = optimize(std::move(plan)); });  // guard absorbs the mid-reorder throw
    reorder_detail::force_throw_after_move_flag() = false;  // reset before any ASSERT can return

    ASSERT_NE(opt, nullptr);
    PhysicalPlanner pp;
    // The mid-reorder throw left a null child; the planner backstop rejects it
    // with a clean error instead of a null-deref crash.
    EXPECT_THROW(pp.compile(static_cast<const LogicalSink&>(*opt)), TranslationError);
}

// --- Born-columnar output gate (D4 inc3) -------------------------------------
//
// An operator emitting a columnar batch only wins when its consumer can ingest
// one; a row consumer pays the Arrow build AND the materialise. So the planner,
// which is the only thing that can see the chain, decides. These pin that
// decision, because it is invisible at runtime until someone measures.

TEST(SqlPhysical, ColumnarOutputOffWhenTheProducerFeedsTheSink) {
    Catalog cat;
    register_json(cat, "cw_src", "(k BIGINT, v BIGINT, ts BIGINT)", "event_time_column='ts'");
    register_json(cat, "cw_dst", "(k BIGINT, c BIGINT)", "");
    auto plan = bind_insert(cat,
                            "INSERT INTO cw_dst SELECT k, COUNT(*) FROM cw_src "
                            "GROUP BY TUMBLE(ts, INTERVAL '10' SECOND), k");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* win = find_op(spec, "tumbling_window_row");
    ASSERT_NE(win, nullptr);
    EXPECT_EQ(win->params.count("columnar_output"), 0u)
        << "the sink materialises rows, so emitting columnar would cost a build plus a decode";
    EXPECT_EQ(win->params.count("__output_schema"), 0u)
        << "the private staging key must never survive into a finished spec";
}

TEST(SqlPhysical, ColumnarOutputOnWhenTheConsumerIngestsColumnar) {
    Catalog cat;
    register_json(cat, "cw2_src", "(k BIGINT, v BIGINT, ts BIGINT)", "event_time_column='ts'");
    register_json(cat, "cw2_dst", "(k BIGINT, c BIGINT)", "");
    // A HAVING-style filter on the aggregate lands ABOVE the window, and
    // filter_row_predicate ingests columnar - so the window should emit columnar.
    auto plan = bind_insert(cat,
                            "INSERT INTO cw2_dst SELECT k, COUNT(*) AS c FROM cw2_src "
                            "GROUP BY TUMBLE(ts, INTERVAL '10' SECOND), k HAVING COUNT(*) > 2");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*plan));

    const auto* win = find_op(spec, "tumbling_window_row");
    ASSERT_NE(win, nullptr);
    const auto* filt = find_op(spec, "filter_row_predicate");
    ASSERT_NE(filt, nullptr) << "fixture assumption: HAVING compiles to a filter above the window";
    ASSERT_EQ(win->params.count("columnar_output"), 1u)
        << "a columnar-ingesting consumer means the window should emit columnar";

    // The declared schema must name every field a fired pane produces, or the
    // operator refuses it at construction and silently stays row form.
    const auto cols = parse_row_schema(win->params.at("columnar_output"));
    std::vector<std::string> names;
    for (const auto& c : cols)
        names.push_back(c.name);
    std::sort(names.begin(), names.end());
    EXPECT_NE(std::find(names.begin(), names.end(), "k"), names.end());
    EXPECT_NE(std::find(names.begin(), names.end(), "c"), names.end());
}

// --- Born-columnar output in front of the sink-boundary bind -----------------
//
// Every Row-channel sink has row_bind_columns in front of it, so a window or
// join whose SELECT needs no projection feeds the bind, never the sink. The
// bind passes a columnar batch on as it is, so whether the producer should
// emit one depends on the sink behind the bind: a sink that takes the batch
// from its arrays (blackhole, native ClickHouse) gains from it, and any other
// sink would materialise it again after paying for the Arrow build.

namespace {

struct GateSink {
    const char* label;
    const char* with;
    const char* sink_type;
    bool columnar;
};

// The four sinks the gate distinguishes, by the DDL options of the
// destination table.
const std::vector<GateSink>& gate_sinks() {
    static const std::vector<GateSink> sinks{
        {"native ClickHouse",
         "connector='clickhouse', format='json', insert_format='native', table='events', "
         "host='ch'",
         "clickhouse_native_sink",
         true},
        {"blackhole", "connector='blackhole'", "blackhole_sink_row", true},
        {"JSONEachRow ClickHouse",
         "connector='clickhouse', format='json', table='events', host='ch'",
         "clickhouse_sink",
         false},
        {"file",
         "connector='file', format='json', path='/tmp/gate_out.ndjson'",
         "file_json_sink",
         false},
    };
    return sinks;
}

// Compiles `insert` against the tables `ddl` declares plus `dst` WITH `with`.
cluster::JobGraphSpec compile_gate_plan(const std::string& ddl,
                                        const std::string& dst_columns,
                                        const std::string& with,
                                        const std::string& insert) {
    Catalog cat;
    auto s = parse(ddl + "CREATE TABLE dst " + dst_columns + " WITH (" + with + ");");
    for (const auto& stmt : s.statements) {
        cat.register_table(std::get<ast::CreateTableStmt>(stmt));
    }
    auto plan = optimize(bind_insert(cat, insert.c_str()));
    PhysicalPlanner pp;
    return pp.compile(static_cast<const LogicalSink&>(*plan));
}

// The single op consuming `id`, or nullptr when there is not exactly one.
const cluster::OperatorSpec* sole_consumer(const cluster::JobGraphSpec& spec,
                                           const std::string& id) {
    const cluster::OperatorSpec* found = nullptr;
    for (const auto& op : spec.ops) {
        if (std::find(op.inputs.begin(), op.inputs.end(), id) != op.inputs.end()) {
            if (found != nullptr) {
                return nullptr;
            }
            found = &op;
        }
    }
    return found;
}

// Checks that `producer_type` feeds the bind, which feeds the sink directly
// or through the JSON bridge, and returns the producer.
const cluster::OperatorSpec* producer_in_front_of_the_bind(const cluster::JobGraphSpec& spec,
                                                           const std::string& producer_type,
                                                           const GateSink& sink) {
    const auto* producer = find_op(spec, producer_type);
    EXPECT_NE(producer, nullptr) << sink.label;
    if (producer == nullptr) {
        return nullptr;
    }
    const auto* bind = sole_consumer(spec, producer->id);
    EXPECT_NE(bind, nullptr) << sink.label;
    if (bind == nullptr) {
        return nullptr;
    }
    EXPECT_EQ(bind->type, "row_bind_columns")
        << sink.label << ": fixture assumption, the " << producer_type
        << " must feed the sink-boundary bind with nothing in between";
    const auto* next = sole_consumer(spec, bind->id);
    EXPECT_NE(next, nullptr) << sink.label;
    if (next != nullptr && next->type == "row_to_json_string") {
        next = sole_consumer(spec, next->id);
        EXPECT_NE(next, nullptr) << sink.label;
    }
    if (next != nullptr) {
        EXPECT_EQ(next->type, sink.sink_type) << sink.label;
    }
    return producer;
}

}  // namespace

// A tumbling window whose SELECT is its own output feeds the bind directly. It
// emits columnar output when the sink behind the bind takes a columnar batch
// without building rows, and stays row form otherwise. The blackhole case is
// nexmark q12's shape, which lost its born-columnar window when the bind went
// in front of every sink.
TEST(SqlPhysical, AWindowInFrontOfTheBindEmitsColumnarOnlyForAColumnarSink) {
    const std::string ddl =
        "CREATE TABLE ev (k BIGINT, v BIGINT, ts BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/gate_ev.ndjson', event_time_column='ts');";
    for (const auto& sink : gate_sinks()) {
        const auto spec = compile_gate_plan(ddl,
                                            "(k BIGINT, c BIGINT)",
                                            sink.with,
                                            "INSERT INTO dst SELECT k, COUNT(*) AS c FROM ev GROUP "
                                            "BY TUMBLE(ts, INTERVAL '10' SECOND), k");
        const auto* win = producer_in_front_of_the_bind(spec, "tumbling_window_row", sink);
        if (win == nullptr) {
            continue;
        }
        EXPECT_EQ(win->params.count("columnar_output"), sink.columnar ? 1U : 0U) << sink.label;
        EXPECT_EQ(win->params.count("__output_schema"), 0U) << sink.label;
    }
}

// The same four sinks behind an inner join. The binder always puts a
// projection after a join, even for SELECT *, and project_row counts as a
// columnar consumer whatever follows it, so through SQL the join emits columnar
// output in front of every sink, as it did before the bind rule. The rule
// itself is checked on a join straight into the bind, a shape only a
// hand-built spec has.
TEST(SqlPhysical, AJoinBehindItsProjectionEmitsColumnarInFrontOfEverySink) {
    const std::string ddl =
        "CREATE TABLE a (k BIGINT, v BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/gate_a.ndjson');"
        "CREATE TABLE b (k BIGINT, w BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/gate_b.ndjson');";
    for (const auto& sink : gate_sinks()) {
        const auto spec = compile_gate_plan(ddl,
                                            "(a_k BIGINT, a_v BIGINT, b_k BIGINT, b_w BIGINT)",
                                            sink.with,
                                            "INSERT INTO dst SELECT * FROM a JOIN b ON a.k = b.k");
        const auto* join = find_op(spec, "equi_join_row");
        ASSERT_NE(join, nullptr) << sink.label;
        const auto* proj = sole_consumer(spec, join->id);
        ASSERT_NE(proj, nullptr) << sink.label;
        EXPECT_EQ(proj->type, "project_row") << sink.label;
        EXPECT_EQ(join->params.count("columnar_output"), 1U) << sink.label;
    }
}

namespace {

// An inner join straight into the bind, then `sink`, with the join's output
// schema stashed as compile_node leaves it for enable_columnar_output.
cluster::JobGraphSpec join_into_the_bind(const GateSink& sink) {
    cluster::JobGraphSpec spec;
    auto add = [&](const std::string& id, const std::string& type, std::vector<std::string> in) {
        cluster::OperatorSpec op;
        op.id = id;
        op.type = type;
        op.inputs = std::move(in);
        op.out_channel = "row";
        spec.ops.push_back(std::move(op));
        return &spec.ops.back();
    };
    add("src_a", "file_json_source", {});
    add("src_b", "file_json_source", {});
    add("key_a", "row_compute_key", {"src_a"});
    add("key_b", "row_compute_key", {"src_b"});
    auto* join = add("join", "equi_join_row", {"key_a", "key_b"});
    join->params["join_type"] = "inner";
    join->params["__output_schema"] = "a_k:i64;a_v:i64;b_k:i64;b_w:i64";
    add("bind", "row_bind_columns", {"join"});
    std::string before_sink = "bind";
    if (std::string{sink.sink_type} == "clickhouse_sink") {
        add("bridge", "row_to_json_string", {"bind"});
        before_sink = "bridge";
    }
    add("snk", sink.sink_type, {before_sink});
    return spec;
}

}  // namespace

TEST(SqlPhysical, AJoinStraightIntoTheBindEmitsColumnarOnlyForAColumnarSink) {
    for (const auto& sink : gate_sinks()) {
        auto spec = join_into_the_bind(sink);
        enable_columnar_output(spec);
        const auto* join = find_op(spec, "equi_join_row");
        ASSERT_NE(join, nullptr);
        EXPECT_EQ(join->params.count("columnar_output"), sink.columnar ? 1U : 0U) << sink.label;
        EXPECT_EQ(join->params.count("__output_schema"), 0U) << sink.label;
    }
    // A bind that feeds a columnar sink and anything else counts as a row
    // consumer: the other consumer would materialise the batch.
    auto fan_out = join_into_the_bind(gate_sinks()[1]);
    cluster::OperatorSpec file_sink;
    file_sink.id = "snk_file";
    file_sink.type = "file_json_sink";
    file_sink.inputs = {"bind"};
    fan_out.ops.push_back(file_sink);
    enable_columnar_output(fan_out);
    EXPECT_EQ(find_op(fan_out, "equi_join_row")->params.count("columnar_output"), 0U);
}

// An outer join stays row form in front of a columnar sink too, because every
// row it emits carries a changelog kind the declared output schema has no
// column for.
TEST(SqlPhysical, AnOuterJoinStaysRowFormInFrontOfAColumnarSink) {
    const auto spec = compile_gate_plan(
        "CREATE TABLE a (k BIGINT, v BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/gate_a.ndjson');"
        "CREATE TABLE b (k BIGINT, w BIGINT) WITH (connector='file', format='json', "
        "path='/tmp/gate_b.ndjson');",
        "(a_k BIGINT, a_v BIGINT, b_k BIGINT, b_w BIGINT)",
        "connector='blackhole'",
        "INSERT INTO dst SELECT * FROM a LEFT JOIN b ON a.k = b.k");
    const auto* join = find_op(spec, "equi_join_row");
    ASSERT_NE(join, nullptr);
    EXPECT_EQ(join->params.count("columnar_output"), 0U);
}

// The q0 shape into the native sink: the gate adds nothing to a plan with no
// window or join, so it stays the decode, the projection, the bind and the
// sink, and no op carries columnar_output.
TEST(SqlPhysical, AQ0ShapedNativePlanIsUnchangedByTheGate) {
    const auto spec = compile_gate_plan(
        "CREATE TABLE bid (auction BIGINT, bidder BIGINT, price BIGINT, channel VARCHAR, url "
        "VARCHAR, datetime BIGINT) WITH (connector='kafka', format='json', topic='q0', "
        "brokers='x:9092');",
        "(auction BIGINT, bidder BIGINT, price BIGINT, datetime BIGINT)",
        gate_sinks()[0].with,
        "INSERT INTO dst SELECT auction, bidder, price, datetime FROM bid");
    std::vector<std::string> types;
    for (const auto& op : spec.ops) {
        types.push_back(op.type);
        EXPECT_EQ(op.params.count("columnar_output"), 0U) << op.type;
    }
    EXPECT_EQ(types,
              (std::vector<std::string>{"kafka_source_string",
                                        "json_string_to_row_columnar",
                                        "project_row",
                                        "row_bind_columns",
                                        "clickhouse_native_sink"}));
}

// --- json_non_finite --------------------------------------------------------
//
// How a JSON-writing sink renders NaN and the infinities. The planner hands the
// option to the op that writes the JSON: the row_to_json_string bridge for a
// string sink (Kafka and the rest), the sink itself for the file family.

namespace {

cluster::JobGraphSpec compile_sink(const std::string& sink_ddl, const char* insert) {
    Catalog cat;
    register_json(cat, "nf_src", "(a DOUBLE)", "");
    auto s = parse(sink_ddl);
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    auto plan = bind_insert(cat, insert);
    PhysicalPlanner pp;
    return pp.compile(static_cast<const LogicalSink&>(*plan));
}

// The planner's answer for a sink table registered as a TableDef, which skips
// the CREATE TABLE option check (the path a materialised view's backing table
// takes), or "" when it compiles.
std::string json_non_finite_refusal(std::map<std::string, std::string> props) {
    Catalog cat;
    register_json(cat, "nf_src", "(a DOUBLE)", "");
    TableDef dst;
    dst.name = "nf_out";
    dst.columns.push_back(ColumnSpec{"a", arrow::float64()});
    dst.properties = std::move(props);
    cat.register_table(std::move(dst));
    try {
        auto plan = bind_insert(cat, "INSERT INTO nf_out SELECT a FROM nf_src");
        PhysicalPlanner pp;
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(SqlPhysical, JsonNonFiniteGoesToTheBridgeInFrontOfAStringSink) {
    const auto spec = compile_sink(
        "CREATE TABLE nf_out (a DOUBLE) WITH (connector='kafka', format='json', topic='o', "
        "brokers='b:9092', json_non_finite='string')",
        "INSERT INTO nf_out SELECT a FROM nf_src");
    const auto* bridge = find_op(spec, "row_to_json_string");
    ASSERT_NE(bridge, nullptr);
    ASSERT_EQ(bridge->params.count("json_non_finite"), 1u);
    EXPECT_EQ(bridge->params.at("json_non_finite"), "string");
    const auto* sink = find_op(spec, "kafka_sink_string");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.count("json_non_finite"), 0u)
        << "the sink after the bridge only carries the text";
}

TEST(SqlPhysical, JsonNonFiniteGoesToAFileSinkItself) {
    const auto spec = compile_sink(
        "CREATE TABLE nf_out (a DOUBLE) WITH (connector='file', format='json', "
        "path='/tmp/nf_out.ndjson', json_non_finite='string')",
        "INSERT INTO nf_out SELECT a FROM nf_src");
    const auto* sink = find_op(spec, "file_json_sink");
    ASSERT_NE(sink, nullptr);
    EXPECT_EQ(sink->params.at("json_non_finite"), "string");
}

TEST(SqlPhysical, WithoutJsonNonFiniteTheBridgeTakesTheDefault) {
    const auto spec = compile_sink(
        "CREATE TABLE nf_out (a DOUBLE) WITH (connector='kafka', format='json', topic='o', "
        "brokers='b:9092')",
        "INSERT INTO nf_out SELECT a FROM nf_src");
    const auto* bridge = find_op(spec, "row_to_json_string");
    ASSERT_NE(bridge, nullptr);
    EXPECT_EQ(bridge->params.count("json_non_finite"), 0u);
}

TEST(SqlPhysical, AnUnknownJsonNonFiniteValueIsRefusedAtPlanTime) {
    for (const char* connector : {"kafka", "file"}) {
        const auto err = json_non_finite_refusal({{"connector", connector},
                                                  {"format", "json"},
                                                  {"topic", "o"},
                                                  {"path", "/tmp/nf_out.ndjson"},
                                                  {"json_non_finite", "nan"}});
        EXPECT_NE(err.find("json_non_finite='nan' is not one of 'null', 'string'"),
                  std::string::npos)
            << connector << ": " << err;
        EXPECT_NE(err.find("nf_out"), std::string::npos) << err;
    }
    EXPECT_EQ(json_non_finite_refusal({{"connector", "kafka"},
                                       {"format", "json"},
                                       {"topic", "o"},
                                       {"json_non_finite", "null"}}),
              "");
}

TEST(SqlPhysical, JsonNonFiniteIsRefusedOnASinkThatWritesNoJson) {
    const auto parquet = json_non_finite_refusal({{"connector", "parquet"},
                                                  {"format", "json"},
                                                  {"path", "/tmp/nf_out.parquet"},
                                                  {"json_non_finite", "string"}});
    EXPECT_NE(parquet.find("applies to a sink that writes JSON"), std::string::npos) << parquet;
    EXPECT_NE(parquet.find("parquet_row_sink"), std::string::npos) << parquet;

    // Parquet on an object store or WebHDFS stores the double itself, as connector='parquet' does.
    for (const std::string connector :
         {"s3_parquet", "gcs_parquet", "azure_parquet", "webhdfs_parquet"}) {
        const auto err = json_non_finite_refusal({{"connector", connector},
                                                  {"format", "json"},
                                                  {"bucket", "b"},
                                                  {"container", "c"},
                                                  {"base_url", "http://nn:9870"},
                                                  {"prefix", "out"},
                                                  {"json_non_finite", "string"}});
        EXPECT_NE(err.find("applies to a sink that writes JSON"), std::string::npos)
            << connector << ": " << err;
        EXPECT_NE(err.find(connector + "_row_sink"), std::string::npos) << err;
    }

    // A single TEXT column on the string channel writes each record as it is.
    Catalog cat;
    register_text(cat, "nf_txt_src", "file", "/tmp/in.txt");
    auto s = parse(
        "CREATE TABLE nf_txt_out (line TEXT) WITH (connector='file', path='/tmp/o.txt', "
        "json_non_finite='string')");
    cat.register_table(std::get<ast::CreateTableStmt>(s.statements[0]));
    auto plan = bind_insert(cat, "INSERT INTO nf_txt_out SELECT line FROM nf_txt_src");
    PhysicalPlanner pp;
    try {
        (void)pp.compile(static_cast<const LogicalSink&>(*plan));
        FAIL() << "json_non_finite on a raw-text sink compiled";
    } catch (const TranslationError& e) {
        EXPECT_NE(std::string(e.what()).find("applies to a sink that writes JSON"),
                  std::string::npos)
            << e.what();
    }
}

// A binary registry format (Avro, Protobuf) carries a NaN or an infinity as the
// IEEE double itself, so the bridge in front of it writes the tagged form its
// encoder reads back losslessly, and the JSON output option does not apply.
// JSON Schema output is JSON text and keeps the JSON policy.
TEST(SqlPhysical, BinaryRegistryFormatsGetTheLosslessBridgeAndRefuseJsonNonFinite) {
    const auto registry_sink = [](const std::string& format, const std::string& extra) {
        return "CREATE TABLE nf_out (a DOUBLE) WITH (connector='kafka', format='" + format +
               "', brokers='b:9092', topic='o', schema_registry_url='http://sr:8081'" + extra + ")";
    };
    for (const char* fmt : {"avro", "protobuf"}) {
        const auto spec =
            compile_sink(registry_sink(fmt, ""), "INSERT INTO nf_out SELECT a FROM nf_src");
        const auto* bridge = find_op(spec, "row_to_json_string");
        ASSERT_NE(bridge, nullptr) << fmt;
        ASSERT_EQ(bridge->params.count("non_finite_form"), 1u) << fmt;
        EXPECT_EQ(bridge->params.at("non_finite_form"), "tagged") << fmt;
        EXPECT_EQ(bridge->params.count("json_non_finite"), 0u) << fmt;

        for (const char* value : {"null", "string"}) {
            try {
                (void)compile_sink(
                    registry_sink(fmt, std::string{", json_non_finite='"} + value + "'"),
                    "INSERT INTO nf_out SELECT a FROM nf_src");
                FAIL() << "json_non_finite was accepted on format='" << fmt << "'";
            } catch (const TranslationError& e) {
                const std::string msg = e.what();
                EXPECT_NE(msg.find(std::string{"does not apply to format='"} + fmt + "'"),
                          std::string::npos)
                    << msg;
                EXPECT_NE(msg.find("IEEE"), std::string::npos) << msg;
            }
        }
    }

    const auto js = compile_sink(registry_sink("json-schema", ", json_non_finite='string'"),
                                 "INSERT INTO nf_out SELECT a FROM nf_src");
    const auto* bridge = find_op(js, "row_to_json_string");
    ASSERT_NE(bridge, nullptr);
    EXPECT_EQ(bridge->params.count("non_finite_form"), 0u);
    EXPECT_EQ(bridge->params.at("json_non_finite"), "string");
}

// --max-parallelism declares [1, N] on the keyed operators whose output is
// inserts only, and on nothing else. A rescale changes one operator's
// parallelism, so the edge from it to an operator that did not change becomes
// round-robin, and a key's rows reach the sink through different subtasks in
// either order: harmless for a result emitted once, wrong for one revised.
TEST(SqlPhysical, MaxParallelismDeclaresBoundsOnInsertOnlyKeyedOperatorsOnly) {
    Catalog cat;
    register_json(
        cat, "rb_ev", "(k BIGINT, ts BIGINT, v BIGINT, status VARCHAR)", "event_time_column='ts'");
    register_json(cat,
                  "rb_late",
                  "(k BIGINT, ts BIGINT, v BIGINT)",
                  "event_time_column='ts', allowed_lateness_ms='5000'");
    register_json(cat, "rb_other", "(k BIGINT, ts BIGINT, w BIGINT)", "event_time_column='ts'");
    register_json(cat, "rb_kv", "(k BIGINT, v BIGINT)", "");
    register_json(cat, "rb_kvw", "(k BIGINT, v BIGINT, w BIGINT)", "");
    register_json(cat, "rb_mr", "(k BIGINT, first_at BIGINT, last_at BIGINT)", "");
    struct Case {
        const char* label;
        const char* sql;
        const char* type;
        bool declared;
    };
    const Case cases[] = {
        {"a tumbling window",
         "INSERT INTO rb_kv SELECT k, SUM(v) AS v FROM rb_ev GROUP BY TUMBLE(ts, 1000), k",
         "tumbling_window_row",
         true},
        {"a window with allowed lateness, which fires again for a late row",
         "INSERT INTO rb_kv SELECT k, SUM(v) AS v FROM rb_late GROUP BY TUMBLE(ts, 1000), k",
         "tumbling_window_row",
         false},
        {"an interval join",
         "INSERT INTO rb_kvw SELECT e.k, e.v, o.w FROM rb_ev e JOIN rb_other o "
         "ON e.k = o.k AND e.ts BETWEEN o.ts - 50 AND o.ts + 200",
         "interval_join_row",
         true},
        {"MATCH_RECOGNIZE",
         "INSERT INTO rb_mr SELECT * FROM rb_ev MATCH_RECOGNIZE (PARTITION BY k ORDER BY ts "
         "MEASURES FIRST(b.ts) AS first_at, LAST(b.ts) AS last_at AFTER MATCH SKIP PAST LAST ROW "
         "PATTERN (b{3}) DEFINE b AS status = 'bounced')",
         "match_recognize_row",
         true},
        {"DISTINCT", "INSERT INTO rb_kv SELECT DISTINCT k, v FROM rb_ev", "distinct_row", true},
        {"a GROUP BY, which revises its result",
         "INSERT INTO rb_kv SELECT k, SUM(v) AS v FROM rb_ev GROUP BY k",
         "aggregate_row",
         false},
    };
    for (const auto& c : cases) {
        PhysicalPlanner pp;
        auto spec = pp.compile(static_cast<const LogicalSink&>(*bind_insert(cat, c.sql)));
        cluster::apply_job_parallelism(spec, 4);
        const auto declared = declare_rescale_bounds(spec, 8);
        const auto* op = find_op(spec, c.type);
        ASSERT_NE(op, nullptr) << c.label << ": no " << c.type << " in the plan";
        if (c.declared) {
            EXPECT_EQ(op->min_parallelism, 1u) << c.label;
            EXPECT_EQ(op->max_parallelism, 8u) << c.label;
            EXPECT_EQ(declared, std::vector<std::string>{op->id}) << c.label;
            EXPECT_TRUE(cluster::is_chain_alone(*op))
                << c.label << ": a rescalable operator must not share a chain";
        } else {
            EXPECT_EQ(op->max_parallelism, 0u) << c.label;
            EXPECT_TRUE(declared.empty()) << c.label;
        }
        for (const auto& other : spec.ops) {
            if (&other != op) {
                EXPECT_EQ(other.max_parallelism, 0u)
                    << c.label << ": " << other.id << " (" << other.type
                    << ") is not keyed, or is not the operator a rescale may resize";
            }
        }
        EXPECT_NO_THROW(spec.validate())
            << c.label << ": the declared bounds must hold the graph's "
            << "invariant min <= parallelism <= max";
    }
}

TEST(SqlPhysical, MaxParallelismAboveTheKeyGroupsOrBelowTheParallelismIsRefused) {
    Catalog cat;
    register_json(cat, "rr_ev", "(k BIGINT, ts BIGINT, v BIGINT)", "event_time_column='ts'");
    register_json(cat, "rr_kv", "(k BIGINT, v BIGINT)", "");
    PhysicalPlanner pp;
    auto spec = pp.compile(static_cast<const LogicalSink&>(*bind_insert(
        cat, "INSERT INTO rr_kv SELECT k, SUM(v) AS v FROM rr_ev GROUP BY TUMBLE(ts, 1000), k")));
    cluster::apply_job_parallelism(spec, 4);
    auto unchanged = spec;
    EXPECT_TRUE(declare_rescale_bounds(unchanged, 0).empty()) << "0 declares nothing";
    EXPECT_THROW((void)declare_rescale_bounds(unchanged, 129), std::invalid_argument)
        << "a keyed operator's state splits into 128 key groups, so a subtask above that "
           "would own none";
    EXPECT_THROW((void)declare_rescale_bounds(unchanged, 2), std::invalid_argument)
        << "a max below the operator's parallelism breaks min <= parallelism <= max";
    EXPECT_EQ(declare_rescale_bounds(unchanged, 128).size(), 1u);
}

}  // namespace clink::sql
