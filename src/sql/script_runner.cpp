#include "clink/sql/script_runner.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "clink/cluster/built_in_factories.hpp"
#include "clink/cluster/guarantee_gate.hpp"
#include "clink/core/base64.hpp"
#include "clink/http/http_client.hpp"
#include "clink/operators/agg_function_registry.hpp"
#include "clink/operators/scalar_function_registry.hpp"
#include "clink/operators/udf_language_registry.hpp"
#include "clink/plugin/plugin.hpp"
#include "clink/sql/analyze.hpp"
#include "clink/sql/binder.hpp"
#include "clink/sql/cardinality.hpp"
#include "clink/sql/install.hpp"
#include "clink/sql/materialized_view.hpp"
#include "clink/sql/optimizer.hpp"
#include "clink/sql/parser.hpp"
#include "clink/sql/physical_plan.hpp"
#include "clink/sql/type.hpp"
#include "clink/sql/view.hpp"

namespace clink::sql {

namespace {

// Percent-encode a query-param value (RFC 3986 unreserved chars pass through).
// A state-backend URI can carry its own "://" and even a "?a=1&b=2" query, so
// it must be encoded to survive the coordinator's query parsing; the server decodes it.
std::string url_encode(const std::string& s) {
    static const char* kHex = "0123456789ABCDEF";
    std::string out;
    out.reserve(s.size() * 3);
    for (char ch : s) {
        const auto c = static_cast<unsigned char>(ch);
        if (std::isalnum(c) != 0 || c == '-' || c == '_' || c == '.' || c == '~') {
            out += ch;
        } else {
            out += '%';
            out += kHex[c >> 4];
            out += kHex[c & 0x0FU];
        }
    }
    return out;
}

// Whether the bound plan runs on the row channel. Mirrors the physical
// planner's decision (follow the first input down to the scan; a scan is
// row-channel when its table declares format='json' or has more than one
// column). The synthesised bare-SELECT sink must sit on the same channel:
// without format='json' a single-column result would be mistaken for the
// single-TEXT-column string channel and rejected with a channel mismatch.
bool plan_is_row_channel(const LogicalPlan& node) {
    if (node.kind() == "Scan") {
        const auto& table = static_cast<const LogicalScan&>(node).table();
        auto fmt = table.properties.find("format");
        if (fmt != table.properties.end() && fmt->second == "json") {
            return true;
        }
        return table.columns.size() > 1;
    }
    auto inputs = node.inputs();
    if (inputs.empty()) {
        return true;  // no scan below: let the planner report it, not us
    }
    return plan_is_row_channel(*inputs[0]);
}

}  // namespace

// Long enough for the Coordinator's slot wait at its default, and planning and
// deploying after it, with room to spare.
constexpr std::chrono::milliseconds kSubmitResponseTimeout{std::chrono::minutes{2}};

SubmitFn make_http_submit(std::string coordinator_host,
                          std::uint16_t coordinator_port,
                          SubmitCheckpointOptions checkpoint,
                          std::ostream& out,
                          std::ostream& err) {
    return [coordinator_host = std::move(coordinator_host),
            coordinator_port,
            checkpoint = std::move(checkpoint),
            &out,
            &err](const cluster::JobGraphSpec& spec, const std::string& name) -> int {
        clink::http::HttpClient client(coordinator_host, coordinator_port);
        // The Coordinator answers a submission only once it has planned and
        // deployed the job, and it first waits for free slots when the cluster
        // has too few (15 s by default, --submit-wait-for-slots). The client's
        // 5 s default gave up first, so a job refused for capacity was reported
        // as a transport failure in place of the Coordinator's answer.
        client.set_read_timeout(kSubmitResponseTimeout);
        // Authenticated submission: present CLINK_AUTH_TOKEN if set, so a coordinator
        // started with the same token accepts the job (401 otherwise).
        client.present_cluster_token();
        std::string path = "/api/v1/jobs/spec";
        char sep = '?';
        auto add_param = [&](const std::string& key, const std::string& value) {
            if (value.empty()) {
                return;
            }
            path += sep;
            path += key + "=" + url_encode(value);
            sep = '&';
        };
        add_param("name", name);
        add_param("state_backend", checkpoint.state_backend_uri);
        add_param("checkpoint_dir", checkpoint.checkpoint_dir);
        if (checkpoint.checkpoint_interval_ms > 0) {
            add_param("checkpoint_interval_ms", std::to_string(checkpoint.checkpoint_interval_ms));
        }
        add_param("restore_from_dir", checkpoint.restore_from_dir);
        if (checkpoint.restore_from_checkpoint_id > 0) {
            add_param("restore_from_checkpoint_id",
                      std::to_string(checkpoint.restore_from_checkpoint_id));
        }
        if (checkpoint.max_restarts_on_worker_loss > 0) {
            add_param("max_restarts_on_worker_loss",
                      std::to_string(checkpoint.max_restarts_on_worker_loss));
        }
        add_param("alignment", checkpoint.alignment);
        add_param("capture_dir", checkpoint.capture_dir);
        if (checkpoint.capture_records > 0) {
            add_param("capture_records", std::to_string(checkpoint.capture_records));
        }
        if (checkpoint.allow_unrestored_state) {
            add_param("allow_unrestored_state", "true");
        }
        auto resp = client.post(path, spec.to_json());
        if (resp.status == 0) {
            err << "error: HTTP transport failure: " << resp.error << "\n";
            return 1;
        }
        out << resp.body << "\n";
        if (resp.status != 200) {
            err << "error: coordinator returned status " << resp.status << "\n";
            return 1;
        }
        return 0;
    };
}

SubmitFn make_print_submit(std::ostream& out) {
    return [&out](const cluster::JobGraphSpec& spec, const std::string& /*name*/) -> int {
        out << spec.to_json() << "\n";
        return 0;
    };
}

namespace {

// Where in the script an error is, for a reader: the line and column of a
// 1-based byte offset, and the line itself with a caret under the column. A
// long line (a whole script passed with -e) is shown as a window around the
// column. Columns count characters, not bytes, so the caret lines up under
// text that is not ASCII.
struct ScriptPosition {
    std::size_t line{0};
    std::size_t column{0};
    std::string excerpt;  // two lines, each indented and ending in a newline
};

std::optional<ScriptPosition> locate(const std::string& sql, int pos) {
    if (pos <= 0 || static_cast<std::size_t>(pos) > sql.size() + 1) {
        return std::nullopt;
    }
    const auto at = static_cast<std::size_t>(pos) - 1;
    std::size_t line_begin = 0;
    std::size_t line_no = 1;
    for (std::size_t i = 0; i < at; ++i) {
        if (sql[i] == '\n') {
            ++line_no;
            line_begin = i + 1;
        }
    }
    auto line_end = sql.find('\n', line_begin);
    if (line_end == std::string::npos) {
        line_end = sql.size();
    }
    const auto is_continuation = [](char c) {
        return (static_cast<unsigned char>(c) & 0xC0U) == 0x80U;
    };
    // The line as characters, so a window never cuts one in half.
    std::vector<std::string> chars;
    std::size_t column = 0;  // 0-based index of the character at `at`
    for (std::size_t i = line_begin; i < line_end; ++i) {
        if (i == at) {
            column = chars.size();
        }
        const char c = sql[i];
        if (is_continuation(c) && !chars.empty()) {
            chars.back().push_back(c);
        } else {
            chars.emplace_back(1, (c == '\t' || c == '\r') ? ' ' : c);
        }
    }
    if (at >= line_end) {
        column = chars.size();
    }
    constexpr std::size_t kWidth = 100;
    constexpr std::size_t kBefore = 60;
    std::size_t first = 0;
    std::size_t last = chars.size();
    if (chars.size() > kWidth) {
        first = column > kBefore ? column - kBefore : 0;
        last = std::min(chars.size(), first + kWidth);
    }
    ScriptPosition where;
    where.line = line_no;
    where.column = column + 1;
    std::string text = first > 0 ? "..." : "";
    const std::size_t lead = text.size();
    for (std::size_t i = first; i < last; ++i) {
        text += chars[i];
    }
    if (last < chars.size()) {
        text += "...";
    }
    where.excerpt = "  " + text + "\n  " + std::string(lead + (column - first), ' ') + "^\n";
    return where;
}

// One error line and, when the position is known, the excerpt under it. A
// position the binder or planner could not give falls back to the statement
// being compiled, which is said as such, so the reader is never pointed at
// "position 0".
void report_script_error(std::ostream& err,
                         std::string_view kind,
                         const std::string& sql,
                         int pos,
                         int statement_pos,
                         std::string_view message) {
    if (const auto where = locate(sql, pos)) {
        err << kind << " at line " << where->line << ", column " << where->column << ": " << message
            << "\n"
            << where->excerpt;
        return;
    }
    if (const auto where = locate(sql, statement_pos)) {
        err << kind << " in the statement at line " << where->line << ", column " << where->column
            << ": " << message << "\n"
            << where->excerpt;
        return;
    }
    err << kind << ": " << message << "\n";
}

}  // namespace

int run_script(const std::string& sql,
               Catalog& catalog,
               const ScriptRunOptions& opts,
               const ScriptIO& io,
               const SubmitFn& submit) {
    auto& out = *io.out;
    auto& err = *io.err;
    Binder binder(catalog);
    PhysicalPlanner planner;
    // The statement being compiled, for an error that carries no position.
    int statement_pos = 0;
    // What to add to a position inside that statement: a statement set is
    // parsed on its own, so its nodes count from the start of its body.
    int statement_offset = 0;

    try {
        auto script = parse(sql);
        // The pre-parser strips ALLOW UNBOUNDED STATE and records it on the
        // script; the planner is the thing that has to be told. Without
        // this the override is inert and the bounded-state gate refuses the
        // query while its own diagnostic advises writing the clause the
        // user has already written.
        planner.set_allow_unbounded_state(script.allow_unbounded_state);
        bool produced_spec = false;
        int stdout_table_seq = 0;
        // Lazily register the SQL operator/source factories into the host
        // registry (default_instance) so ANALYZE's in-process scan can build the
        // table's Row source. Once per process; the registrations outlive the
        // temporary PluginRegistry (which binds to OperatorRegistry::default).
        auto ensure_local_ops_installed = [installed = false]() mutable {
            if (installed) {
                return;
            }
            installed = true;
            clink::cluster::ensure_built_ins_registered();
            clink::plugin::PluginRegistry reg;
            clink::sql::install(reg);
        };
        // Fan the compiled plan out to `opts.parallelism` subtasks per op. The
        // planner emits everything at parallelism 1; setting it uniformly here
        // lets the runtime hash-partition keyed ops by key and split Kafka
        // partitions across source subtasks. Operators the planner marked as
        // forced singletons are left at 1 (see cluster::kForcedSingletonParam).
        auto apply_parallelism = [&](cluster::JobGraphSpec& spec) {
            cluster::apply_job_parallelism(spec, opts.parallelism);
            // --max-parallelism: the operators a live rescale may resize, named so
            // a request (clink rescale-op --op <id>) can find them.
            const auto rescalable = declare_rescale_bounds(spec, opts.max_parallelism);
            if (!rescalable.empty()) {
                std::string ids;
                for (const auto& id : rescalable) {
                    ids += (ids.empty() ? "" : ", ") + id;
                }
                err << "rescalable up to parallelism " << opts.max_parallelism << ": " << ids
                    << "\n";
            } else if (opts.max_parallelism != 0) {
                err << "note: --max-parallelism declared nothing: the job has no keyed operator "
                       "whose output is inserts only (a window without allowed lateness, an "
                       "interval join, MATCH_RECOGNIZE, DISTINCT)\n";
            }
        };
        // SQL-declared UDFs live in the catalog (CREATE FUNCTION registers
        // them there, persisted when the catalog has a dir). A registration
        // is process-local, so a job submitted to a remote cluster carries
        // the declarations it references (module payload included) and
        // every Worker registers them at deploy. Referenced = the
        // function name appears in an op param (lowered expressions embed
        // the call as {"op":"<name>",...}); a substring match
        // over-approximates, which only ships an unused declaration, never
        // misses a used one.
        auto attach_udfs = [&](cluster::JobGraphSpec& spec) {
            for (const auto& fname : catalog.list_functions()) {
                const auto* f = catalog.get_function(fname);
                // Shippable = a packaged module (wasm), or a language whose
                // definitions ARE the implementation (sql expression bodies).
                if (f == nullptr || (f->module_b64.empty() && f->language != "sql")) {
                    continue;
                }
                bool referenced = false;
                for (const auto& op : spec.ops) {
                    for (const auto& [key, value] : op.params) {
                        if (value.find(f->name) != std::string::npos) {
                            referenced = true;
                            break;
                        }
                    }
                    if (referenced) {
                        break;
                    }
                }
                if (referenced) {
                    spec.udfs.push_back(cluster::UdfSpec{f->name,
                                                         f->language,
                                                         f->arg_names,
                                                         f->arg_types,
                                                         f->return_type,
                                                         f->definitions,
                                                         f->module_b64,
                                                         f->kind});
                }
            }
        };
        // Persisted CREATE FUNCTION declarations: re-register any this
        // process does not know yet (a fresh process, a coordinator after failover)
        // so binding and evaluation resolve them without a re-CREATE. A
        // failure warns rather than fails the script: a function the script
        // never calls must not block it (e.g. its language impl is not
        // linked here); using it then errors as an unknown function.
        for (const auto& fname : catalog.list_functions()) {
            const auto* f = catalog.get_function(fname);
            if (f == nullptr) {
                continue;
            }
            const bool is_aggregate = f->kind == "aggregate";
            const bool already = is_aggregate ? AggFunctionRegistry::global().contains(f->name)
                                              : ScalarFunctionRegistry::global().contains(f->name);
            if (already) {
                continue;
            }
            try {
                UdfLanguageRegistry::FunctionDecl decl;
                decl.name = f->name;
                decl.arg_names = f->arg_names;
                decl.is_aggregate = is_aggregate;
                decl.arg_types.reserve(f->arg_types.size());
                for (const auto& t : f->arg_types) {
                    decl.arg_types.push_back(udf_type_from_wire_name(t));
                }
                if (!f->return_type.empty()) {
                    decl.return_type = udf_type_from_wire_name(f->return_type);
                }
                decl.definitions = f->definitions;
                if (!f->module_b64.empty()) {
                    const auto bytes = clink::base64_decode(f->module_b64);
                    if (!bytes) {
                        throw std::runtime_error("invalid persisted module payload");
                    }
                    decl.module_bytes.assign(bytes->begin(), bytes->end());
                }
                UdfLanguageRegistry::global().load(f->language, decl);
            } catch (const std::exception& e) {
                err << "warning: persisted function '" << fname
                    << "' was not re-registered: " << e.what() << "\n";
            }
        }
        // EXPLAIN trailer: the replay-determinism verdict, so a user learns
        // BEFORE submitting that (say) their LIMIT keeps arrival-order rows
        // or their ML_PREDICT reaches a remote service. Computed from the
        // compiled spec because that is where the marks live; graph-only
        // facts, so no checkpoint config is needed or invented. Bare-SELECT
        // EXPLAIN has no sink to compile and carries no trailer. A plan the
        // planner refuses still explains - the refusal is stated rather
        // than swallowed, since the submit path would hit it anyway.
        auto explain_determinism = [&](const LogicalSink& sink) {
            try {
                const auto spec = planner.compile(sink);
                const auto facts =
                    cluster::pipeline_facts_from_graph(spec, cluster::CheckpointConfig{});
                if (facts.determinism.deterministic()) {
                    out << "replay determinism: deterministic\n";
                } else {
                    out << "replay determinism: NONDETERMINISTIC\n";
                    for (const auto& why : facts.determinism.sources_of_nondeterminism) {
                        out << "  - " << why << "\n";
                    }
                }
            } catch (const std::exception& e) {
                out << "replay determinism: not computed (the plan does not compile: " << e.what()
                    << ")\n";
            }
        };
        // A replication slot has one reader, so the jobs one script submits
        // must not share one; the tables that do belong in one statement set.
        std::map<std::string, std::string> slot_users;  // "conninfo|slot" -> sink table
        auto claim_slots = [&](const cluster::JobGraphSpec& spec, const std::string& who) {
            for (const auto& op : spec.ops) {
                if (op.type != "postgres_cdc_source") {
                    continue;
                }
                const auto get = [&](const char* k) {
                    const auto it = op.params.find(k);
                    return it == op.params.end() ? std::string{} : it->second;
                };
                const std::string slot = get("conninfo") + "|" + get("slot_name");
                const auto [it, fresh] = slot_users.emplace(slot, who);
                if (!fresh) {
                    throw TranslationError("the jobs writing " + it->second + " and " + who +
                                               " would both read replication slot " +
                                               get("slot_name") +
                                               ", which has one reader; run their INSERTs as one "
                                               "job with EXECUTE STATEMENT SET BEGIN ... END;",
                                           -1);
                }
            }
        };
        // Bind + optimize + compile an INSERT, then submit (or explain).
        auto compile_insert =
            [&](const ast::InsertStmt& ins) -> std::optional<cluster::JobGraphSpec> {
            auto plan = binder.bind_insert(ins);
            plan = optimize(std::move(plan));
            if (opts.explain) {
                out << explain_with_estimates(*plan);
                explain_determinism(static_cast<const LogicalSink&>(*plan));
                return std::nullopt;
            }
            const auto& sink = static_cast<const LogicalSink&>(*plan);
            return planner.compile(sink);
        };
        auto handle_insert = [&](const ast::InsertStmt& ins) -> int {
            auto spec = compile_insert(ins);
            if (!spec) {
                return 0;
            }
            claim_slots(*spec, ins.target.name);
            apply_parallelism(*spec);
            attach_udfs(*spec);
            return submit(*spec, opts.job_name);
        };
        // The INSERTs of one EXECUTE STATEMENT SET: one job.
        auto handle_statement_set = [&](std::size_t first, std::size_t last) -> int {
            std::vector<cluster::JobGraphSpec> specs;
            std::string targets;
            for (std::size_t i = first; i < last; ++i) {
                statement_pos = i < script.statement_starts.size() ? script.statement_starts[i] : 0;
                if (!std::holds_alternative<ast::InsertStmt>(script.statements[i])) {
                    err << "error: a statement set holds INSERT statements only\n";
                    return 1;
                }
                const auto& ins = std::get<ast::InsertStmt>(script.statements[i]);
                auto spec = compile_insert(ins);
                if (spec) {
                    specs.push_back(std::move(*spec));
                }
                targets += (targets.empty() ? "" : ", ") + ins.target.name;
            }
            if (specs.empty()) {
                return 0;  // EXPLAIN
            }
            auto spec = merge_statement_set(std::move(specs));
            claim_slots(spec, targets);
            apply_parallelism(spec);
            attach_udfs(spec);
            return submit(spec, opts.job_name);
        };
        for (std::size_t si = 0; si < script.statements.size(); ++si) {
            statement_pos = si < script.statement_starts.size() ? script.statement_starts[si] : 0;
            statement_offset =
                si < script.statement_offsets.size() ? script.statement_offsets[si] : 0;
            if (!script.statement_sets.empty() && script.statement_sets[si] >= 0) {
                std::size_t last = si;
                while (last < script.statements.size() &&
                       script.statement_sets[last] == script.statement_sets[si]) {
                    ++last;
                }
                if (int rc = handle_statement_set(si, last); rc != 0) {
                    return rc;
                }
                produced_spec = true;
                si = last - 1;
                continue;
            }
            auto& stmt = script.statements[si];
            if (std::holds_alternative<std::unique_ptr<ast::ExplainStmt>>(stmt)) {
                const auto& exp = *std::get<std::unique_ptr<ast::ExplainStmt>>(stmt);
                if (std::holds_alternative<ast::InsertStmt>(exp.query)) {
                    // Optimize before rendering so EXPLAIN shows the plan that
                    // would actually run (join reorders, pushdowns applied).
                    auto plan = optimize(binder.bind_insert(std::get<ast::InsertStmt>(exp.query)));
                    out << explain_with_estimates(*plan);
                    explain_determinism(static_cast<const LogicalSink&>(*plan));
                } else if (std::holds_alternative<ast::SelectStmt>(exp.query)) {
                    auto plan = optimize(binder.bind_select(std::get<ast::SelectStmt>(exp.query)));
                    out << explain_with_estimates(*plan);
                } else {
                    err << "error: EXPLAIN only supports SELECT / INSERT INTO\n";
                    return 1;
                }
                produced_spec = true;
                continue;
            }
            if (std::holds_alternative<ast::CreateTableStmt>(stmt)) {
                catalog.register_table(std::get<ast::CreateTableStmt>(stmt));
                continue;
            }
            if (std::holds_alternative<ast::CreateModelStmt>(stmt)) {
                // SQL-native AI: CREATE MODEL is pure catalog registration (no job).
                // ML_PREDICT reads the model's OUTPUT columns + provider properties
                // from the catalog when it binds.
                catalog.register_model(std::get<ast::CreateModelStmt>(stmt));
                continue;
            }
            if (std::holds_alternative<ast::CreateViewStmt>(stmt)) {
                // A logical view is pure catalog registration (no storage, no
                // job): bind the defining query for its columns and store it; a
                // reference to the view is expanded inline at bind time.
                register_view(catalog, std::move(std::get<ast::CreateViewStmt>(stmt)));
                continue;
            }
            if (std::holds_alternative<ast::CreateFunctionStmt>(stmt)) {
                // Scalar UDF declaration: resolve the LANGUAGE's installed
                // loader (e.g. 'wasm' from clink::wasm) and hand it the
                // declared signature + AS definitions; the loader validates
                // and registers the runnable closure into
                // ScalarFunctionRegistry, where the binder and evaluator
                // already find it. No job is submitted.
                const auto& cf = std::get<ast::CreateFunctionStmt>(stmt);
                const char* noun = cf.is_aggregate ? "aggregate" : "function";
                try {
                    UdfLanguageRegistry::FunctionDecl decl;
                    decl.name = cf.function_name;
                    decl.arg_names = cf.arg_names;
                    decl.is_aggregate = cf.is_aggregate;
                    decl.return_type = sql_type_to_arrow(cf.return_type);
                    decl.arg_types.reserve(cf.arg_types.size());
                    for (const auto& t : cf.arg_types) {
                        decl.arg_types.push_back(sql_type_to_arrow(t));
                    }
                    decl.definitions = cf.definitions;
                    const bool exists =
                        cf.is_aggregate
                            ? AggFunctionRegistry::global().contains(cf.function_name)
                            : ScalarFunctionRegistry::global().contains(cf.function_name);
                    if (!cf.or_replace && exists) {
                        throw std::runtime_error(std::string{noun} + " '" + cf.function_name +
                                                 "' already exists (use CREATE OR REPLACE " +
                                                 (cf.is_aggregate ? "AGGREGATE" : "FUNCTION") +
                                                 " to replace it)");
                    }
                    UdfLanguageRegistry::global().load(cf.language, decl);
                    // Record the declaration in the catalog (persisted when
                    // the catalog has a dir, so it survives a restart like a
                    // table or model). The packaged payload makes the reload
                    // and any cluster submit independent of the AS path;
                    // packaging failures (unreadable module, over the ship
                    // cap) fail the statement here, not a later deploy. A
                    // language without a packager stays declaration-only.
                    FunctionDef fdef;
                    fdef.name = cf.function_name;
                    fdef.language = cf.language;
                    fdef.arg_names = cf.arg_names;
                    fdef.arg_types.reserve(decl.arg_types.size());
                    for (const auto& t : decl.arg_types) {
                        fdef.arg_types.push_back(t->ToString());
                    }
                    fdef.return_type =
                        decl.return_type != nullptr ? decl.return_type->ToString() : "";
                    fdef.definitions = cf.definitions;
                    fdef.kind = cf.is_aggregate ? "aggregate" : "";
                    if (auto payload = UdfLanguageRegistry::global().package(cf.language, decl);
                        !payload.empty()) {
                        fdef.module_b64 = clink::base64_encode(std::string_view{
                            reinterpret_cast<const char*>(payload.data()), payload.size()});
                    }
                    // The duplicate gate above ran against the runtime
                    // registry (which the catalog pass pre-seeded), so the
                    // catalog write is always a replace.
                    catalog.register_function(std::move(fdef), /*or_replace=*/true);
                } catch (const std::exception& e) {
                    err << "error: CREATE " << (cf.is_aggregate ? "AGGREGATE " : "FUNCTION ")
                        << cf.function_name << ": " << e.what() << "\n";
                    return 1;
                }
                out << "created " << noun << " " << cf.function_name << " (language " << cf.language
                    << ")\n";
                continue;
            }
            if (std::holds_alternative<ast::DropFunctionStmt>(stmt)) {
                const auto& df = std::get<ast::DropFunctionStmt>(stmt);
                for (const auto& fname : df.function_names) {
                    const bool known = ScalarFunctionRegistry::global().contains(fname) ||
                                       AggFunctionRegistry::global().contains(fname) ||
                                       catalog.get_function(fname) != nullptr;
                    if (!known) {
                        if (df.if_exists) {
                            out << "function " << fname << " does not exist, skipping\n";
                            continue;
                        }
                        err << "error: DROP FUNCTION: function '" << fname << "' does not exist\n";
                        return 1;
                    }
                    // Drops the declaration (and its persisted file) plus
                    // THIS process's registration - scalar or aggregate
                    // (DROP FUNCTION and DROP AGGREGATE share semantics).
                    // Workers that registered it from an earlier deploy
                    // keep theirs for the process lifetime, like
                    // C++-registered UDFs.
                    ScalarFunctionRegistry::global().remove(fname);
                    AggFunctionRegistry::global().remove(fname);
                    catalog.drop_function(fname);
                    out << "dropped function " << fname << "\n";
                }
                continue;
            }
            if (std::holds_alternative<ast::AlterTableStmt>(stmt)) {
                // ALTER TABLE mutates the catalog declaration (column add/drop);
                // a streaming table has no stored data to rewrite.
                catalog.alter_table(std::get<ast::AlterTableStmt>(stmt));
                continue;
            }
            if (std::holds_alternative<ast::RenameStmt>(stmt)) {
                // ALTER TABLE RENAME TO / RENAME COLUMN: a catalog rename, rejected
                // (and rolled back) if it would break a dependent logical view.
                rename_object(catalog, std::get<ast::RenameStmt>(stmt));
                continue;
            }
            if (std::holds_alternative<ast::CreateMaterializedViewStmt>(stmt)) {
                // MATTBL: register the backing table and submit the continuous
                // maintenance job (INSERT INTO <view> <SELECT>). The original
                // statement text is stored on the backing table for future
                // restart re-binding; passing the whole script is a v1
                // approximation (single-statement submits are the common case).
                auto& mv = std::get<ast::CreateMaterializedViewStmt>(stmt);
                auto mvplan = plan_materialized_view(std::move(mv), catalog, sql);
                const std::string view_name = mvplan.backing.name;
                const bool full_refresh = mvplan.arm == RefreshArm::Full;
                auto plan = optimize(std::move(mvplan.maintenance));
                if (opts.explain) {
                    out << explain_with_estimates(*plan);
                } else {
                    const auto& sink = static_cast<const LogicalSink&>(*plan);
                    auto spec = planner.compile(sink);
                    apply_parallelism(spec);
                    attach_udfs(spec);
                    // Continuous: a live maintenance job (mv_<name>). Full-refresh: a
                    // one-shot bounded initial population (refresh_<name>) - it runs to
                    // completion and the overwrite sink atomically publishes; a later
                    // REFRESH MATERIALIZED VIEW re-runs the same recompute.
                    const std::string default_name =
                        (full_refresh ? "refresh_" : "mv_") + view_name;
                    const std::string name = opts.job_name.empty() ? default_name : opts.job_name;
                    if (int rc = submit(spec, name); rc != 0) {
                        return rc;
                    }
                }
                produced_spec = true;
                continue;
            }
            if (std::holds_alternative<ast::RefreshMatViewStmt>(stmt)) {
                // REFRESH MATERIALIZED VIEW <name>: recompute the full-refresh backing
                // as a bounded INSERT that atomically overwrites it. Runs the same
                // recompute the initial population + a scheduler tick would.
                const auto& rf = std::get<ast::RefreshMatViewStmt>(stmt);
                auto plan = optimize(plan_materialized_view_refresh(rf.view_name, catalog));
                if (opts.explain) {
                    out << explain_with_estimates(*plan);
                } else {
                    const auto& sink = static_cast<const LogicalSink&>(*plan);
                    auto spec = planner.compile(sink);
                    apply_parallelism(spec);
                    attach_udfs(spec);
                    const std::string name =
                        opts.job_name.empty() ? ("refresh_" + rf.view_name) : opts.job_name;
                    if (int rc = submit(spec, name); rc != 0) {
                        return rc;
                    }
                }
                produced_spec = true;
                continue;
            }
            if (std::holds_alternative<ast::DropTableStmt>(stmt)) {
                const auto& drop = std::get<ast::DropTableStmt>(stmt);
                const char* kind_noun =
                    drop.object_kind == ast::DropKind::MaterializedView
                        ? "materialized view"
                        : (drop.object_kind == ast::DropKind::View ? "view" : "table");
                bool failed = false;
                for (const auto& tbl : drop.table_names) {
                    switch (catalog.drop_object(tbl, drop.object_kind)) {
                        case Catalog::DropResult::Dropped:
                            break;
                        case Catalog::DropResult::NotFound:
                            if (!drop.if_exists) {
                                err << "error: " << kind_noun << " does not exist: " << tbl << "\n";
                                failed = true;
                            }
                            break;
                        case Catalog::DropResult::KindMismatch:
                            err << "error: \"" << tbl << "\" is not a " << kind_noun << "\n";
                            failed = true;
                            break;
                    }
                }
                if (failed) {
                    return 1;
                }
                continue;
            }
            if (std::holds_alternative<ast::ShowTablesStmt>(stmt)) {
                auto names = catalog.list_tables();
                for (const auto& name : names) {
                    out << name << "\n";
                }
                continue;
            }
            if (std::holds_alternative<ast::AnalyzeStmt>(stmt)) {
                // ANALYZE runs a local in-process bounded scan, so the SQL source
                // factories must be registered here (a spec-compiling front door
                // otherwise only builds specs for the coordinator). Install once, lazily.
                ensure_local_ops_installed();
                const auto& an = std::get<ast::AnalyzeStmt>(stmt);
                try {
                    analyze_table(catalog, an.table, an.columns);
                } catch (const std::exception& e) {
                    err << "error: ANALYZE " << an.table << ": " << e.what() << "\n";
                    return 1;
                }
                out << "analyzed " << an.table << "\n";
                continue;
            }
            if (std::holds_alternative<ast::InsertStmt>(stmt)) {
                if (int rc = handle_insert(std::get<ast::InsertStmt>(stmt)); rc != 0) {
                    return rc;
                }
                produced_spec = true;
                continue;
            }
            if (std::holds_alternative<ast::SelectStmt>(stmt)) {
                auto& sel = std::get<ast::SelectStmt>(stmt);
                if (opts.explain) {
                    auto plan = optimize(binder.bind_select(sel));
                    out << explain_with_estimates(*plan);
                } else if (opts.bare_select_to_collect != nullptr) {
                    // Bind the SELECT for its output schema and synthesise a
                    // connector='collect' sink table carrying that schema -
                    // changelog-aware, so a retracting plan streams with a
                    // leading row_kind column instead of being rejected.
                    auto plan = binder.bind_select(sel);
                    const auto schema = plan->schema();
                    TableDef def;
                    static std::atomic<std::uint64_t> collect_table_seq{0};
                    def.name = "__collect_" + std::to_string(collect_table_seq++);
                    def.columns.reserve(static_cast<std::size_t>(schema->num_fields()));
                    for (const auto& field : schema->fields()) {
                        def.columns.push_back(ColumnSpec{field->name(), field->type()});
                    }
                    def.properties["connector"] = "collect";
                    if (plan_is_row_channel(*plan)) {
                        def.properties["format"] = "json";
                    }
                    if (is_changelog_plan(*plan)) {
                        def.properties["changelog"] = "true";
                    }
                    catalog.register_table(def);
                    ast::InsertStmt ins;
                    ins.target.name = def.name;
                    ins.select = std::move(sel);
                    if (int rc = handle_insert(ins); rc != 0) {
                        return rc;
                    }
                    opts.bare_select_to_collect->push_back(def.name);
                } else if (opts.bare_select_to_print) {
                    // Bind the SELECT for its output schema, synthesise a
                    // connector='print' sink table carrying that schema
                    // verbatim (ColumnSpec holds Arrow types directly), and
                    // compile the statement as INSERT INTO it.
                    auto plan = binder.bind_select(sel);
                    const auto schema = plan->schema();
                    TableDef def;
                    def.name = "__stdout_" + std::to_string(stdout_table_seq++);
                    def.columns.reserve(static_cast<std::size_t>(schema->num_fields()));
                    for (const auto& field : schema->fields()) {
                        def.columns.push_back(ColumnSpec{field->name(), field->type()});
                    }
                    def.properties["connector"] = "print";
                    if (plan_is_row_channel(*plan)) {
                        def.properties["format"] = "json";
                    }
                    catalog.register_table(def);
                    ast::InsertStmt ins;
                    ins.target.name = def.name;
                    ins.select = std::move(sel);
                    if (int rc = handle_insert(ins); rc != 0) {
                        return rc;
                    }
                } else {
                    err << "error: bare SELECT must be wrapped in INSERT INTO ... "
                        << "SELECT (no print-to-stdout sink yet); "
                        << "use --explain to inspect the LogicalPlan\n";
                    return 1;
                }
                produced_spec = true;
                continue;
            }
        }
        if (!produced_spec) {
            err << "warning: no INSERT / SELECT statement found; " << script.statements.size()
                << " statement(s) processed\n";
        }
        return 0;
    } catch (const ParseError& e) {
        report_script_error(err, "parse error", sql, e.cursor_position(), 0, e.what());
        return 1;
    } catch (const TranslationError& e) {
        const int pos = e.cursor_position() > 0 ? e.cursor_position() + statement_offset : 0;
        report_script_error(err, "compile error", sql, pos, statement_pos, e.what());
        return 1;
    } catch (const std::exception& e) {
        err << "error: " << e.what() << "\n";
        return 1;
    }
}

}  // namespace clink::sql
