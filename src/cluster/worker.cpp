#include "clink/cluster/worker.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "clink/cluster/built_in_factories.hpp"
#include "clink/cluster/commit_dispatch_gate.hpp"
#include "clink/cluster/coordination_store.hpp"
#include "clink/cluster/dag_builder_registry.hpp"
#include "clink/cluster/frame_io.hpp"
#include "clink/cluster/in_doubt_resolution.hpp"
#include "clink/cluster/job_bundle.hpp"
#include "clink/cluster/job_planner.hpp"
#include "clink/cluster/messages.hpp"
#include "clink/cluster/operator_registry.hpp"
#include "clink/cluster/plugin_cache.hpp"
#include "clink/cluster/plugin_loader.hpp"
#include "clink/cluster/protocol_trace.hpp"
#include "clink/cluster/runner_registry.hpp"
#include "clink/cluster/service_discovery.hpp"
#include "clink/cluster/type_registry.hpp"
#include "clink/core/base64.hpp"
#include "clink/core/codec.hpp"
#include "clink/metrics/metrics_registry.hpp"
#include "clink/metrics/orchestration_metrics.hpp"
#include "clink/metrics/process_metrics.hpp"
#include "clink/metrics/state_metrics.hpp"
#include "clink/operators/operator_base.hpp"
#include "clink/operators/udf_language_registry.hpp"
#include "clink/plugin/plugin.hpp"       // BuildContext
#include "clink/plugin/plugin_impl.hpp"  // make_subtask_job_config
#include "clink/runtime/dag.hpp"
#include "clink/runtime/key_groups.hpp"
#include "clink/runtime/local_executor.hpp"
#include "clink/runtime/log_buffer.hpp"
#include "clink/runtime/logging.hpp"
#include "clink/runtime/network/network_bridge.hpp"
#include "clink/runtime/network/network_socket.hpp"
#include "clink/state/checkpoint_integrity.hpp"
#include "clink/state/in_memory_state_backend.hpp"
#include "clink/state/restore_error.hpp"
#include "clink/state/state_backend_factory.hpp"

namespace clink::cluster {

namespace {

// The previous run's subtasks a deployed subtask succeeds, in its operator's
// own indices (clink::RestoreSuccession). kRestoreFromSelf is every deploy
// that is not a rescale: the subtask succeeds only itself.
clink::RestoreSuccession succession_for(const DeploymentTask& task,
                                        std::uint32_t subtask_idx_in_op,
                                        std::uint32_t generation,
                                        std::uint32_t restore_generation) {
    clink::RestoreSuccession s;
    if (task.succeeds_first == kRestoreFromSelf) {
        s.first = subtask_idx_in_op;
        s.count = 1;
    } else {
        s.first = task.succeeds_first;
        s.count = task.succeeds_count;
    }
    s.generation = generation;
    s.restore_generation = restore_generation;
    return s;
}

std::int64_t steady_now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// Register the job's shipped UDF declarations (DeployMsg.udfs_packed) into
// the process-wide registries via each declaration's LANGUAGE loader. The
// module payload travels base64 in the spec; the local path in
// `definitions` is only meaningful where the CREATE FUNCTION ran, so the
// decoded bytes are what the loader instantiates from. Throws on an
// unknown language, a bad payload, or a loader failure - the caller
// surfaces that as the subtask's error.
void register_shipped_udfs(const std::string& packed) {
    for (const auto& u : unpack_udf_specs(packed)) {
        UdfLanguageRegistry::FunctionDecl decl;
        decl.name = u.name;
        decl.arg_names = u.arg_names;
        decl.arg_types.reserve(u.arg_types.size());
        for (const auto& t : u.arg_types) {
            decl.arg_types.push_back(udf_type_from_wire_name(t));
        }
        if (!u.return_type.empty()) {
            decl.return_type = udf_type_from_wire_name(u.return_type);
        }
        decl.definitions = u.definitions;
        decl.is_aggregate = u.kind == "aggregate";
        if (!u.module_b64.empty()) {
            const auto bytes = base64_decode(u.module_b64);
            if (!bytes) {
                throw std::runtime_error("UDF deploy: invalid base64 module payload for '" +
                                         u.name + "'");
            }
            decl.module_bytes.assign(bytes->begin(), bytes->end());
        }
        UdfLanguageRegistry::global().load(u.language, decl);
    }
}

// Type-erased handle for a bound NetworkBridgeSource. The cast back to
// the typed shared_ptr happens in the channel-type dispatch arms below.
// `arm_drain_at` carries the typed armed-cutover hook across the erasure
// (see TypeOps::BoundInboundBridge).
struct InboundBridge {
    std::uint16_t bound_port{0};
    std::shared_ptr<void> bridge;
    std::function<void(std::uint64_t)> arm_drain_at;
};

InboundBridge make_inbound_bridge(const ChannelType& ct, const TypeRegistry& type_registry) {
    // TypeRegistry holds typed bridge builders for every registered
    // channel. Built-ins (int64, string) live in the default-instance;
    // plugin types live in the per-job bundle. `type_registry` is the
    // bundle's TR (which parent-falls-through to the default), so a
    // single lookup handles both.
    const auto* ops = type_registry.find(ct);
    if (ops == nullptr || !ops->bind_inbound_bridge) {
        return {};
    }
    auto bound = ops->bind_inbound_bridge();
    return InboundBridge{bound.port, std::move(bound.bridge), std::move(bound.arm_drain_at)};
}

// Build the input side of a Dag for a typed channel:
//   1+ inbound bridges -> (union if >1) -> StageHandle<T>
template <typename T>
StageHandle<T> build_input_stage(Dag& dag, const std::vector<std::shared_ptr<void>>& bridges) {
    std::vector<StageHandle<T>> handles;
    handles.reserve(bridges.size());
    for (const auto& b : bridges) {
        auto src = std::static_pointer_cast<network::NetworkBridgeSource<T>>(b);
        handles.push_back(dag.template add_source<T>(src));
    }
    if (handles.size() == 1) {
        return handles.front();
    }
    return dag.template union_streams<T>(std::move(handles));
}

// Add the output side of a chain Dag for one resolved group:
//   * Forward + 1 peer:  single NetworkBridgeSink
//   * Rebalance + N peers: split with round-robin selector, one sink
//     per branch (records distribute; watermarks/barriers broadcast)
//   * Forward + N peers:  treat as broadcast fork (defensive; planner
//     normally only produces N peers for Rebalance)
template <typename T>
void attach_group_output(Dag& dag,
                         StageHandle<T> handle,
                         const ResolvedOutputGroup& group,
                         const Codec<T>& codec,
                         const ArrowBatcher<T>& batcher) {
    // Use the 4-arg NetworkBridgeSink ctor so the sender's Arrow schema
    // matches whatever batcher is registered for this type on the
    // receiver side (e.g. columnar for built-in int64/string). Without
    // this, the codec-only ctor would default to the binary-fallback
    // batcher and produce a schema-mismatch with the receiver's
    // registered batcher - UB on parse.
    if (group.peers.size() == 1) {
        auto bridge = std::make_shared<network::NetworkBridgeSink<T>>(
            group.peers.front().host, group.peers.front().data_port, codec, batcher);
        dag.template add_sink<T>(handle, bridge);
        return;
    }
    if (group.mode == RoutingMode::Rebalance) {
        // Round-robin across the downstream subtasks. The selector
        // closure owns a counter that increments per data record.
        auto counter = std::make_shared<std::atomic<std::size_t>>(0);
        const std::size_t n = group.peers.size();
        auto selector = [counter, n](const T&) {
            return static_cast<int>(counter->fetch_add(1, std::memory_order_relaxed) % n);
        };
        auto branches = dag.template add_split<T>(handle, selector, n, "rebalance");
        for (std::size_t i = 0; i < n; ++i) {
            auto bridge = std::make_shared<network::NetworkBridgeSink<T>>(
                group.peers[i].host, group.peers[i].data_port, codec, batcher);
            dag.template add_sink<T>(branches[i], bridge);
        }
        return;
    }
    if (group.mode == RoutingMode::Hash) {
        // Mirror attach_typed_group_output's Hash handling in
        // runner_helpers.hpp: resolve the typed key extractor, route
        // each record to peer = subtask_for_key_group(hash(key), n).
        // Without this branch the chain dispatch path falls through to
        // the broadcast-fork below and silently duplicates records to
        // every peer.
        if (group.key_extractor_fn.empty()) {
            throw std::runtime_error(
                "generic subtask: Hash routing but no key_extractor_fn set on output group");
        }
        auto extractor = KeyExtractorRegistry::default_instance().find<T>(
            std::is_same_v<T, std::int64_t> ? std::string{clink::cluster::kChannelInt64}
                                            : std::string{clink::cluster::kChannelString},
            group.key_extractor_fn);
        if (!extractor) {
            throw std::runtime_error("generic subtask: key extractor '" + group.key_extractor_fn +
                                     "' not registered for chain output");
        }
        const std::size_t n = group.peers.size();
        auto selector = [extractor, n](const T& v) {
            const auto k = extractor(v);
            const auto k_bytes =
                std::span<const std::byte>{reinterpret_cast<const std::byte*>(&k), sizeof(k)};
            const auto group_id = key_group_for_key(k_bytes);
            return static_cast<int>(subtask_for_key_group(group_id, static_cast<std::uint32_t>(n)));
        };
        // Columnar keyed split when the channel registered a columnar key
        // extractor - mirrors attach_typed_group_output (runner_helpers.hpp):
        // identical routing, sidecar kept, row fallback otherwise.
        std::function<std::optional<std::vector<Batch<T>>>(const Batch<T>&)> columnar_split;
#ifdef CLINK_HAS_ARROW
        if (auto columnar_keys = KeyExtractorRegistry::default_instance().find_columnar<T>(
                std::is_same_v<T, std::int64_t> ? std::string{clink::cluster::kChannelInt64}
                                                : std::string{clink::cluster::kChannelString},
                group.key_extractor_fn);
            columnar_keys) {
            columnar_split = make_keyed_columnar_split<T>(std::move(columnar_keys), n);
        }
#endif
        auto branches = dag.template add_split<T>(
            handle, std::move(selector), n, "hash", std::move(columnar_split));
        for (std::size_t i = 0; i < n; ++i) {
            auto bridge = std::make_shared<network::NetworkBridgeSink<T>>(
                group.peers[i].host, group.peers[i].data_port, codec, batcher);
            dag.template add_sink<T>(branches[i], bridge);
        }
        return;
    }
    // Forward with multiple peers - planner shouldn't produce this, but
    // fall back to broadcast for safety.
    auto branches = dag.template fork<T>(handle, group.peers.size());
    for (std::size_t i = 0; i < group.peers.size(); ++i) {
        auto bridge = std::make_shared<network::NetworkBridgeSink<T>>(
            group.peers[i].host, group.peers[i].data_port, codec, batcher);
        dag.template add_sink<T>(branches[i], bridge);
    }
}

// Attach the full output side: outer routing across consumer groups
// (broadcast fork by default; per-record split via a named selector
// when output_routing == Split), then per-group routing.
template <typename T>
void attach_output_groups(Dag& dag,
                          StageHandle<T> handle,
                          const std::vector<ResolvedOutputGroup>& groups,
                          const Codec<T>& codec,
                          const ArrowBatcher<T>& batcher,
                          OperatorChainSpec::OutputRouting routing,
                          const std::string& selector_fn) {
    if (groups.empty()) {
        return;
    }
    if (groups.size() == 1) {
        attach_group_output<T>(dag, handle, groups.front(), codec, batcher);
        return;
    }
    if (routing == OperatorChainSpec::OutputRouting::Split) {
        std::function<int(const T&)> selector;
        if constexpr (std::is_same_v<T, std::int64_t>) {
            const auto* fn = SelectorRegistry::default_instance().find_int64(selector_fn);
            if (fn == nullptr) {
                throw std::runtime_error("generic subtask: int64 selector not registered: " +
                                         selector_fn);
            }
            selector = *fn;
        } else if constexpr (std::is_same_v<T, std::string>) {
            const auto* fn = SelectorRegistry::default_instance().find_string(selector_fn);
            if (fn == nullptr) {
                throw std::runtime_error("generic subtask: string selector not registered: " +
                                         selector_fn);
            }
            selector = *fn;
        } else {
            throw std::runtime_error("generic subtask: unsupported channel type for Split output");
        }
        auto branches =
            dag.template add_split<T>(handle, std::move(selector), groups.size(), "split");
        for (std::size_t i = 0; i < groups.size(); ++i) {
            attach_group_output<T>(dag, branches[i], groups[i], codec, batcher);
        }
        return;
    }
    auto branches = dag.template fork<T>(handle, groups.size());
    for (std::size_t i = 0; i < groups.size(); ++i) {
        attach_group_output<T>(dag, branches[i], groups[i], codec, batcher);
    }
}

// Resolve the registered ArrowBatcher<T> for a built-in channel type
// keyed by T. The cluster path hardcodes its dispatch on the two
// built-in types (int64, string); the helper centralises the
// type→batcher mapping so any new built-in only needs one spot to
// extend. Plugin types go through TypeOps::connect_outbound_bridge
// (runner_helpers.hpp::attach_typed_group_output) which already
// captures the registered batcher - that path doesn't need this.
template <typename T>
ArrowBatcher<T> builtin_arrow_batcher();

template <>
inline ArrowBatcher<std::int64_t> builtin_arrow_batcher<std::int64_t>() {
    return int64_arrow_batcher();
}

template <>
inline ArrowBatcher<std::string> builtin_arrow_batcher<std::string>() {
    return string_arrow_batcher();
}

// A built-in arm's executor, cancelled when the subtask's registered token
// flips, as a SubtaskRunner's is through its RunnerContext.
inline JobConfig cancellable_config(const std::shared_ptr<std::atomic<bool>>& cancel_token) {
    JobConfig cfg;
    cfg.external_cancel_token = cancel_token;
    return cfg;
}

// Source kind: factory<Source<Out>> -> output groups
template <typename Out>
void run_source_dispatch(std::shared_ptr<Source<Out>> src,
                         const std::vector<ResolvedOutputGroup>& groups,
                         Codec<Out> codec,
                         OperatorChainSpec::OutputRouting routing,
                         const std::string& selector_fn,
                         const std::shared_ptr<std::atomic<bool>>& cancel_token) {
    Dag dag;
    auto h0 = dag.template add_source<Out>(src);
    attach_output_groups<Out>(
        dag, h0, groups, codec, builtin_arrow_batcher<Out>(), routing, selector_fn);
    LocalExecutor exec(std::move(dag), cancellable_config(cancel_token));
    // NOT a bare exec.run(): the executor CATCHES operator-thread exceptions
    // into operator_errors_ and returns normally, so a bare run() reports a
    // clean exit for a subtask whose operator threw. See item 82.
    clink::plugin::detail::run_subtask_to_completion(exec, cancel_token);
}

// Sink kind: bridges -> union (optional) -> factory<Sink<In>>
template <typename In>
void run_sink_dispatch(const std::vector<std::shared_ptr<void>>& in_bridges,
                       std::shared_ptr<Sink<In>> sink,
                       const std::shared_ptr<std::atomic<bool>>& cancel_token) {
    Dag dag;
    auto h0 = build_input_stage<In>(dag, in_bridges);
    dag.template add_sink<In>(h0, sink);
    LocalExecutor exec(std::move(dag), cancellable_config(cancel_token));
    clink::plugin::detail::run_subtask_to_completion(exec, cancel_token);
}

// Operator kind: bridges -> union -> Operator<In, Out> -> output groups
template <typename In, typename Out>
void run_operator_dispatch(const std::vector<std::shared_ptr<void>>& in_bridges,
                           std::shared_ptr<Operator<In, Out>> op,
                           const std::vector<ResolvedOutputGroup>& groups,
                           Codec<Out> out_codec,
                           OperatorChainSpec::OutputRouting routing,
                           const std::string& selector_fn,
                           const std::shared_ptr<std::atomic<bool>>& cancel_token) {
    Dag dag;
    auto h0 = build_input_stage<In>(dag, in_bridges);
    auto h1 = dag.template add_operator<In, Out>(h0, op);
    attach_output_groups<Out>(
        dag, h1, groups, out_codec, builtin_arrow_batcher<Out>(), routing, selector_fn);
    LocalExecutor exec(std::move(dag), cancellable_config(cancel_token));
    clink::plugin::detail::run_subtask_to_completion(exec, cancel_token);
}

// compose_chain_step was removed when chain dispatch was migrated to
// the DagBuilder path (see the length>=2 block in run_generic_subtask_).
// It hardcoded eight channel-type combinations and couldn't handle
// user-registered channel types; the new path builds the typed Dag
// directly via per-op DagBuilders and TypeOps closures.

// Built-in `int64_int64_match_join` SubtaskRunner. Captured here as a
// closure registered via RunnerRegistry::register_join so the planner
// can detect the join type generically (has_join_for_type) and the
// dispatch loop just invokes the runner - no special-case branch in
// the generic-subtask path. Plugin-defined joins register the same
// way (own type name + own dispatch closure).
SubtaskRunner make_int64_int64_match_join_runner() {
    return [](const RunnerContext& ctx) {
        if (ctx.in_bridges.size() != 2) {
            throw std::runtime_error("int64_int64_match_join: needs exactly 2 input bridges, got " +
                                     std::to_string(ctx.in_bridges.size()));
        }
        auto left =
            std::static_pointer_cast<network::NetworkBridgeSource<std::int64_t>>(ctx.in_bridges[0]);
        auto right =
            std::static_pointer_cast<network::NetworkBridgeSource<std::int64_t>>(ctx.in_bridges[1]);
        Dag dag;
        auto lh = dag.add_source<std::int64_t>(left);
        auto rh = dag.add_source<std::int64_t>(right);
        using namespace std::chrono_literals;
        auto joiner = [](const std::optional<std::int64_t>& l,
                         const std::optional<std::int64_t>& r) -> std::string {
            return std::to_string(l.value_or(0)) + ":" + std::to_string(r.value_or(0));
        };
        auto jh = dag.interval_join<std::int64_t, std::int64_t, std::int64_t, std::string>(
            lh,
            rh,
            [](const std::int64_t& v) { return v; },
            [](const std::int64_t& v) { return v; },
            /*lower=*/1h,
            /*upper=*/1h,
            joiner,
            Dag::JoinType::Inner,
            "int64_int64_match_join");
        attach_output_groups<std::string>(dag,
                                          jh,
                                          ctx.output_groups,
                                          string_codec(),
                                          builtin_arrow_batcher<std::string>(),
                                          ctx.chain.output_routing,
                                          ctx.chain.output_selector_fn);
        LocalExecutor exec(std::move(dag));
        clink::plugin::detail::run_subtask_to_completion(exec, ctx.cancel_token);
    };
}

// Whether a generic subtask running `chain` hands the worker barrier
// injectors: the single-op source path of run_generic_subtask_, and a chain
// with a source fused into it. A fused source used to register none, so no
// barrier reached it and no checkpoint of its job ever completed.
bool registers_source_injectors(const OperatorChainSpec& chain) {
    return (chain.ops.size() == 1 && chain.ops[0].kind == OperatorKind::Source &&
            !chain.fused_source.has_value() && !chain.fused_sink.has_value()) ||
           chain.fused_source.has_value();
}

}  // namespace

KeyGroupRange restore_key_group_narrowing(const DeploymentTask& task) noexcept {
    KeyGroupRange range{};
    const bool parent_named = task.restore_from_subtask_idx != kRestoreFromSelf;
    const bool range_set = !(task.key_group_first == 0 && task.key_group_last == 0);
    if (parent_named && range_set) {
        range.first = static_cast<KeyGroup>(task.key_group_first);
        range.last = static_cast<KeyGroup>(task.key_group_last);
    }
    return range;
}

void register_builtin_joins(RunnerRegistry& rr) {
    rr.register_join(/*type=*/"int64_int64_match_join",
                     /*in1=*/std::string{kChannelInt64},
                     /*in2=*/std::string{kChannelInt64},
                     /*out=*/std::string{kChannelString},
                     make_int64_int64_match_join_runner());
}

Worker::Worker(std::string worker_id, std::string data_host)
    : Worker(std::move(worker_id), std::move(data_host), Config{}) {}

Worker::Worker(std::string worker_id, std::string data_host, Config cfg)
    : cfg_(cfg), worker_id_(std::move(worker_id)), data_host_(std::move(data_host)) {
    protocol_trace::set_process_role("worker");
    if (cfg_.heartbeat_interval.count() < 0) {
        throw std::invalid_argument("Worker: heartbeat_interval must not be negative");
    }
    if (cfg_.coordinator_heartbeat_timeout.count() < 0) {
        throw std::invalid_argument("Worker: coordinator_heartbeat_timeout must not be negative");
    }
    // Auto-register the generic subtask role so any submission can run
    // on this worker without job-specific C++ glue.
    roles_[kGenericSubtaskRole] = [](const DeploymentTask& /*task*/) {
        // Sentinel - run_task_ takes the kGenericSubtaskRole branch
        // before reaching this function. Defensive: if somehow invoked,
        // report a clear error.
        throw std::runtime_error("generic subtask handler reached via legacy dispatch");
    };
    // Default to plain-TCP for the coordinator connection. TLS callers override
    // via set_connect_factory() before connect_to_coordinator.
    connect_factory_ = [](const std::string& host, std::uint16_t port) {
        return network::connect_plain(host, port);
    };
}

Worker::~Worker() {
    stop();
}

void Worker::register_role(std::string role, RoleHandler handler) {
    if (role == kGenericSubtaskRole) {
        // Refuse to overwrite the built-in generic role.
        return;
    }
    roles_[std::move(role)] = std::move(handler);
}

void Worker::connect_to_coordinator(const std::string& coordinator_host,
                                    std::uint16_t coordinator_port) {
    coordinator_host_ = coordinator_host;
    coordinator_port_ = coordinator_port;
    metrics::worker::slot_capacity_set(cfg_.slot_count);
    // The coordinator refuses these unread, by closing the connection, so say
    // why here rather than let it read as a coordinator that hung up. Not
    // retryable: the next attempt would carry the same strings.
    if (worker_id_.size() > kMaxRegisterStringBytes ||
        data_host_.size() > kMaxRegisterStringBytes) {
        throw WorkerConnectionError(
            WorkerConnectionError::Kind::FatalHandshake,
            "Worker::connect_to_coordinator: the worker id and the data host may each be at most " +
                std::to_string(kMaxRegisterStringBytes) + " bytes (they are " +
                std::to_string(worker_id_.size()) + " and " + std::to_string(data_host_.size()) +
                ")");
    }
    try {
        conn_ = connect_factory_(coordinator_host, coordinator_port);
    } catch (const std::exception& e) {
        throw WorkerConnectionError(WorkerConnectionError::Kind::Transient,
                                    "Worker::connect_to_coordinator: connect failed for " +
                                        coordinator_host + ":" + std::to_string(coordinator_port) +
                                        ": " + e.what());
    }
    if (!conn_) {
        throw WorkerConnectionError(WorkerConnectionError::Kind::Transient,
                                    "Worker::connect_to_coordinator: connect failed for " +
                                        coordinator_host + ":" + std::to_string(coordinator_port));
    }

    RegisterMsg reg{worker_id_, data_host_, cfg_.slot_count, cfg_.http_port};
    // Test-only: declare an older protocol version than this build speaks,
    // so a cluster test can stand up a mixed-version cluster from one build.
    // Only versions this build can still talk to are honoured; anything else
    // is ignored and the worker declares its own.
    if (const char* v = std::getenv("CLINK_TEST_REGISTER_PROTOCOL_VERSION");
        v != nullptr && *v != '\0') {
        char* end = nullptr;
        const auto declared = std::strtoul(v, &end, 10);
        if (end != nullptr && *end == '\0' && declared >= kMinCompatibleClusterProtocolVersion &&
            declared <= kClusterProtocolVersion) {
            reg.protocol_version = static_cast<std::uint32_t>(declared);
        }
    }
    const auto reg_frame = encode_frame(MessageKind::Register, reg);
    if (!send_frame_(reg_frame)) {
        throw WorkerConnectionError(WorkerConnectionError::Kind::Transient,
                                    "Worker::connect_to_coordinator: Register send failed");
    }

    // Bound the registration handshake as well as the established session.
    // A TCP peer can accept and then send nothing; without this deadline the
    // supervisor cannot retry discovery or honour shutdown. Plain TCP and any
    // transport that implements set_recv_timeout enforce the bound.
    if (cfg_.coordinator_heartbeat_timeout.count() > 0) {
        (void)conn_->set_recv_timeout(cfg_.coordinator_heartbeat_timeout);
    }
    auto frame = read_frame(*conn_);
    (void)conn_->set_recv_timeout(std::chrono::milliseconds{0});
    if (!frame.has_value()) {
        throw WorkerConnectionError(WorkerConnectionError::Kind::Transient,
                                    "Worker::connect_to_coordinator: connection closed before ack");
    }
    RegisterAckMsg ack;
    try {
        MessageReader r(std::move(*frame));
        const auto kind = static_cast<MessageKind>(r.read_u8());
        if (kind != MessageKind::RegisterAck) {
            throw WorkerConnectionError(
                WorkerConnectionError::Kind::FatalHandshake,
                "Worker::connect_to_coordinator: unexpected first message kind " +
                    std::to_string(static_cast<int>(kind)));
        }
        ack = decode_register_ack(r);
    } catch (const WorkerConnectionError&) {
        throw;
    } catch (const std::exception& e) {
        throw WorkerConnectionError(
            WorkerConnectionError::Kind::FatalHandshake,
            "Worker::connect_to_coordinator: malformed RegisterAck: " + std::string{e.what()});
    }
    if (!ack.ok) {
        throw WorkerConnectionError(
            ack.retryable ? WorkerConnectionError::Kind::Transient
                          : WorkerConnectionError::Kind::FatalHandshake,
            "Worker::connect_to_coordinator: register rejected: " + ack.message);
    }
    // The worker's half of the negotiation. The coordinator has already
    // checked the worker; this checks the coordinator. Both directions are
    // needed - "the coordinator can read me" does not imply "I can read
    // the coordinator", and a half-compatible pairing shows up later as a
    // decode failure on a control frame, far from the cause.
    if (const auto compat = check_protocol_compatibility(
            ack.protocol_version, ack.min_compatible_protocol_version, "coordinator");
        !compat.compatible) {
        metrics::orch::protocol_mismatch();
        throw WorkerConnectionError(WorkerConnectionError::Kind::FatalHandshake,
                                    "Worker::connect_to_coordinator: " + compat.reason);
    }
    // Bind to the epoch of the coordinator that admitted us. Every later
    // control frame is measured against this. Reconnecting - which is how
    // a worker follows a failover - re-registers and so re-binds, which is
    // why binding unconditionally here is right rather than max()-ing.
    bound_epoch_.store(ack.coordinator_epoch, std::memory_order_release);
    coordinator_protocol_version_.store(ack.protocol_version, std::memory_order_release);
    heartbeat_sequence_.store(0, std::memory_order_release);
    heartbeat_ack_sequence_.store(0, std::memory_order_release);
    last_coordinator_contact_ms_.store(steady_now_ms(), std::memory_order_release);

    reader_ = std::thread([this] { reader_loop_(); });
    if (cfg_.heartbeat_interval.count() > 0) {
        heartbeat_ = std::thread([this] { heartbeat_loop_(); });
    }
}

void Worker::connect_to_coordinator(ServiceDiscovery& sd,
                                    std::chrono::milliseconds discover_timeout) {
    auto ep = sd.discover_coordinator(discover_timeout);
    if (!ep.has_value()) {
        throw std::runtime_error("Worker::connect_to_coordinator: service discovery timed out");
    }
    connect_to_coordinator(ep->host, ep->port);
}

void Worker::publish_job_state_sizes_() {
    // Per-job state size, from the backends this worker hosts.
    //
    // The worker is the only place this can be computed: a backend has no idea
    // which job it belongs to, and the coordinator does not hold backends. Here
    // both facts are in one map.
    //
    // Snapshot the (job -> backends) shape under the lock and read the sizes
    // outside it. last_snapshot_bytes() is an atomic load on the backends that
    // implement it, so it is safe to call while operator threads are mutating
    // state - which is the point of sampling the last snapshot rather than
    // measuring live state.
    std::unordered_map<JobId, std::vector<std::shared_ptr<StateBackend>>> per_job;
    {
        std::lock_guard lock(mu_);
        for (const auto& [job_id, by_subtask] : per_job_backends_) {
            auto& v = per_job[job_id];
            v.reserve(by_subtask.size());
            for (const auto& [_, backend] : by_subtask) {
                if (backend) {
                    v.push_back(backend);
                }
            }
        }
    }
    for (const auto& [job_id, backends] : per_job) {
        std::uint64_t total = 0;
        std::int64_t reporting = 0;
        for (const auto& b : backends) {
            if (const auto bytes = b->last_snapshot_bytes(); bytes.has_value()) {
                total += *bytes;
                ++reporting;
            }
        }
        // Publish even when nothing reported, so the reporting-backend count says
        // "unmeasured" rather than the bytes gauge silently reading zero.
        metrics::state::job_state_bytes_set(job_id, static_cast<std::int64_t>(total));
        metrics::state::job_state_reporting_backends_set(job_id, reporting);
    }
}

void Worker::heartbeat_loop_() {
    while (!stop_.load(std::memory_order_acquire)) {
        {
            // A wait stop() ends, not a sleep: a sleep held every stop for
            // the rest of the interval, a quarter of a second on average at
            // the default, which was most of what a short embedded job took.
            std::unique_lock lock(heartbeat_mu_);
            heartbeat_cv_.wait_for(lock, cfg_.heartbeat_interval, [this] {
                return stop_.load(std::memory_order_acquire);
            });
        }
        if (stop_.load(std::memory_order_acquire)) {
            return;
        }
        // Piggybacked on the heartbeat rather than given its own thread: the
        // cadence a heartbeat runs at is already the right one for a gauge, and
        // a state size that updates only at checkpoints does not need finer.
        publish_job_state_sizes_();
        const auto sequence = heartbeat_sequence_.fetch_add(1, std::memory_order_acq_rel) + 1;
        const auto frame = encode_frame(MessageKind::Heartbeat, HeartbeatMsg{worker_id_, sequence});
        if (!send_frame_(frame)) {
            signal_disconnect_("heartbeat send failed");
            return;
        }
        // Only v2+ coordinators promise HeartbeatAck. Retaining the EOF-only
        // behaviour with a v1 peer is what keeps rolling upgrades compatible.
        if (coordinator_protocol_version_.load(std::memory_order_acquire) >= 2 &&
            cfg_.coordinator_heartbeat_timeout.count() > 0) {
            const auto silent_ms =
                steady_now_ms() - last_coordinator_contact_ms_.load(std::memory_order_acquire);
            // An in-flight dispatch is contact, not silence: the clock goes
            // stale while the reader processes the coordinator's own frame,
            // and a Deploy the OS stalls (first-execution scanning of the
            // freshly written plugin .so held nine readers past this lease
            // at once) must not make the worker sever its own session
            // mid-deploy. The reader restamps the clock when dispatch
            // returns, so a coordinator that genuinely died during a long
            // dispatch is detected one lease window later.
            if (silent_ms > cfg_.coordinator_heartbeat_timeout.count() &&
                !dispatching_frame_.load(std::memory_order_acquire)) {
                signal_disconnect_("coordinator heartbeat lease expired after " +
                                   std::to_string(silent_ms) + "ms");
                return;
            }
        }
    }
}

void Worker::signal_disconnect_(const std::string& reason) {
    bool expected = false;
    if (!disconnected_.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return;
    }
    // stop() shuts the connection down itself, which the reader takes for the
    // coordinator closing it: a session this worker ended, not one it lost.
    if (stop_.load(std::memory_order_acquire)) {
        log::info("worker.connection", "control session closed: the worker is stopping");
    } else {
        log::warn("worker.connection", "control session ended: " + reason);
    }
    {
        std::lock_guard lock(mu_);
        for (auto& [_, pt] : pending_) {
            pt->cancelled = true;
            pt->cv.notify_all();
        }
        // And every subtask waiting for a restore verdict that cannot come.
        for (auto& [_, verdict] : restore_verdicts_) {
            if (verdict) {
                verdict->cancelled = true;
            }
        }
        restore_verdict_cv_.notify_all();
        // Fence all work from the dead session immediately. Waiting for the
        // process supervisor to notice the disconnect leaves a window where a
        // partitioned worker can keep publishing while the coordinator has
        // already restored the same job elsewhere.
        for (auto& [_job_id, per_subtask] : per_job_cancel_tokens_) {
            for (auto& [_subtask, token] : per_subtask) {
                if (token) {
                    token->store(true, std::memory_order_release);
                }
            }
        }
        std::vector<JobId> pump_jobs;
        pump_jobs.reserve(per_job_rebind_pumps_.size());
        for (const auto& [job_id, _] : per_job_rebind_pumps_) {
            pump_jobs.push_back(job_id);
        }
        for (const auto job_id : pump_jobs) {
            cancel_rebind_pumps_locked_(job_id);
        }
        cv_.notify_all();
    }
    {
        std::lock_guard<std::mutex> wake(final_ckpt_mu_);
    }
    final_ckpt_cv_.notify_all();
    if (conn_) {
        conn_->close();
    }
}

bool Worker::accept_epoch_(std::uint64_t frame_epoch, const char* what) {
    const auto bound = bound_epoch_.load(std::memory_order_acquire);
    if (frame_epoch >= bound) {
        // A higher epoch means leadership moved while this connection
        // stayed up. Follow it: the new leader is authoritative, and
        // staying on the old epoch would fence US off from it.
        if (frame_epoch > bound) {
            bound_epoch_.store(frame_epoch, std::memory_order_release);
            log::info("worker.fencing",
                      "coordinator epoch advanced " + std::to_string(bound) + " -> " +
                          std::to_string(frame_epoch) + "; following the new leader");
        }
        return true;
    }
    fenced_frames_.fetch_add(1, std::memory_order_acq_rel);
    log::error("worker.fencing",
               std::string("dropped ") + what + " from a superseded coordinator (frame epoch " +
                   std::to_string(frame_epoch) + " < bound epoch " + std::to_string(bound) +
                   "). This is a split-brain signal: a coordinator that has lost leadership is "
                   "still issuing commands.");
    metrics::worker::frame_fenced();
    return false;
}

void Worker::reader_loop_() {
    while (!stop_.load(std::memory_order_acquire)) {
        if (!conn_) {
            signal_disconnect_("connection object is absent");
            return;
        }
        auto frame = read_frame(*conn_);
        if (!frame.has_value()) {
            signal_disconnect_("coordinator closed the connection");
            return;
        }
        last_coordinator_contact_ms_.store(steady_now_ms(), std::memory_order_release);
        MessageReader r(std::move(*frame));
        // A malformed control frame must not terminate the process.
        //
        // The decoders throw by design on a truncated or nonsensical
        // payload, and nothing here caught it: the throw left this thread
        // function, which is std::terminate. A coordinator with a version
        // skew, or anything else able to write to this socket, could kill
        // every task the worker was running. Bound it to this control session
        // instead, then let the supervisor drain and recover cleanly.
        dispatching_frame_.store(true, std::memory_order_release);
        try {
            dispatch_control_frame_(r);
        } catch (const std::exception& e) {
            dispatching_frame_.store(false, std::memory_order_release);
            log::error("worker.protocol",
                       std::string{"control frame did not decode; dropping the coordinator "
                                   "connection: "} +
                           e.what());
            metrics::orch::malformed_frame();
            signal_disconnect_(std::string{"malformed control frame: "} + e.what());
            return;
        }
        // Restamp BEFORE clearing the flag: the heartbeat thread must never
        // observe not-dispatching with a clock still dated to the frame's
        // arrival - a dispatch that legitimately ran longer than the lease
        // (a Deploy stalled in first-execution scanning of its plugin .so)
        // would be read as coordinator silence in that gap.
        last_coordinator_contact_ms_.store(steady_now_ms(), std::memory_order_release);
        dispatching_frame_.store(false, std::memory_order_release);
    }
}

// Dispatch one decoded control frame. Extracted from reader_loop_ so the
// loop can bound a throw to a single frame.
void Worker::dispatch_control_frame_(MessageReader& r) {
    {
        const auto kind = static_cast<MessageKind>(r.read_u8());
        switch (kind) {
            case MessageKind::Deploy:
                handle_deploy_(r);
                break;
            case MessageKind::PeerUpdate:
                handle_peer_update_(r);
                break;
            case MessageKind::RestoreVerdict: {
                const auto verdict = decode_restore_verdict(r);
                if (!accept_epoch_(verdict.coordinator_epoch, "RestoreVerdict")) {
                    break;
                }
                std::lock_guard lock(mu_);
                // Only a deploy that asked for a verdict waits for one.
                if (auto v = restore_verdicts_.find(verdict.job_id);
                    v != restore_verdicts_.end() && v->second) {
                    v->second->received = true;
                    v->second->ok = verdict.ok;
                    v->second->reason = verdict.reason;
                    restore_verdict_cv_.notify_all();
                }
                break;
            }
            case MessageKind::HeartbeatAck: {
                const auto ack = decode_heartbeat_ack(r);
                if (!accept_epoch_(ack.coordinator_epoch, "HeartbeatAck")) {
                    break;
                }
                if (ack.worker_id != worker_id_) {
                    throw std::runtime_error("HeartbeatAck names worker '" + ack.worker_id +
                                             "', expected '" + worker_id_ + "'");
                }
                const auto sent = heartbeat_sequence_.load(std::memory_order_acquire);
                if (ack.sequence > sent) {
                    throw std::runtime_error(
                        "HeartbeatAck sequence " + std::to_string(ack.sequence) +
                        " is ahead of the last sent heartbeat " + std::to_string(sent));
                }
                auto observed = heartbeat_ack_sequence_.load(std::memory_order_acquire);
                while (ack.sequence > observed &&
                       !heartbeat_ack_sequence_.compare_exchange_weak(
                           observed, ack.sequence, std::memory_order_acq_rel)) {
                }
                break;
            }
            case MessageKind::CancelJob: {
                auto cj = decode_cancel_job(r);
                if (!accept_epoch_(cj.coordinator_epoch, "CancelJob")) {
                    break;
                }
                cancelled_.store(true, std::memory_order_release);
                std::lock_guard lock(mu_);
                // Latch before the flip: a task still constructing on its
                // task thread registers its token AFTER this handler ran,
                // and without the latch it would start as an orphan of a
                // cancelled deployment (followups item 75b). run_task_
                // consults the latch at registration.
                cancelled_jobs_.insert(cj.job_id);
                // Wake any subtask waiting for the job's restore verdict.
                if (auto v = restore_verdicts_.find(cj.job_id);
                    v != restore_verdicts_.end() && v->second) {
                    v->second->cancelled = true;
                    restore_verdict_cv_.notify_all();
                }
                // Wake any subtasks blocked in await_peer_update_ - for
                // jobs cancelled before peer-update arrived.
                for (auto& [key, pt] : pending_) {
                    if (std::get<0>(key) == cj.job_id) {
                        pt->cancelled = true;
                        pt->cv.notify_all();
                    }
                }
                // Flip the LocalExecutor cancel token for every running
                // subtask of this job. Each executor's stop_predicate
                // observes the flip and winds the runner down; run_task_
                // sends SubtaskFinished with had_error=true, error
                // message "cancelled" once the runner exits.
                std::size_t flipped = 0;
                auto it = per_job_cancel_tokens_.find(cj.job_id);
                if (it != per_job_cancel_tokens_.end()) {
                    for (auto& [subtask_idx, token] : it->second) {
                        if (token) {
                            token->store(true, std::memory_order_release);
                            ++flipped;
                        }
                    }
                }
                // Paired with the subtask-exit log in run_task_: a cancel
                // that flipped N tokens must be followed by N exits, and
                // the gap names the runner a drain timeout is stuck on.
                log::info("worker.cancel",
                          "job_id=" + std::to_string(cj.job_id) + " cancel received; flipped " +
                              std::to_string(flipped) + " cancel token(s)");
                // Rebind pump relays block in pop() with no view of any
                // cancel token; wake them so their jthreads can join.
                cancel_rebind_pumps_locked_(cj.job_id);
                cv_.notify_all();
                // Wake any source blocked in the EOS final-checkpoint waits so
                // it observes the flipped cancel token at once (its predicate
                // checks cancel_token) instead of stalling its 30s wait. The
                // predicate state (the token) is mutated outside final_ckpt_mu_,
                // so briefly take that mutex before notifying: this serialises
                // against a waiter mid-predicate and closes the lost-wakeup window
                // (a notify that would otherwise land before the waiter suspends).
                {
                    std::lock_guard<std::mutex> wake(final_ckpt_mu_);
                }
                final_ckpt_cv_.notify_all();
                break;
            }
            case MessageKind::StartJob:
                break;
            case MessageKind::TriggerCheckpoint:
                handle_trigger_checkpoint_(r);
                break;
            case MessageKind::CommitCheckpoint:
                handle_commit_checkpoint_(r);
                break;
            case MessageKind::FinalCheckpointAssigned:
                handle_final_checkpoint_assigned_(r);
                break;
            case MessageKind::AbortCheckpoint:
                handle_abort_checkpoint_(r);
                break;
            case MessageKind::StopSubtasks:
                handle_stop_subtasks_(r);
                break;
            case MessageKind::BeginRescale:
                handle_begin_rescale_(r);
                break;
            case MessageKind::CutoverPeerUpdate:
                handle_cutover_peer_update_(r);
                break;
            case MessageKind::CutoverRebind:
                handle_cutover_rebind_(r);
                break;
            default:
                // Not silence: a kind this build does not know means the
                // peer is speaking a protocol this one cannot honour, and
                // the sender is waiting for an effect that will never
                // happen. Counted and logged so a rolling upgrade shows
                // the boundary it crossed.
                clink::metrics::orch::unknown_control_frame();
                clink::log::warn("worker.protocol",
                                 "dropping an unrecognised control frame (kind " +
                                     std::to_string(static_cast<int>(kind)) +
                                     "): this build cannot handle it, so whatever the "
                                     "coordinator expected of it will not happen");
                break;
        }
    }
}

void Worker::handle_commit_checkpoint_(MessageReader& r) {
    auto msg = decode_commit_checkpoint(r);
    if (!accept_epoch_(msg.coordinator_epoch, "CommitCheckpoint")) {
        return;
    }
    // Hand the dispatch to its own thread and return to reading frames.
    // Running commit callbacks on the reader was "outside mu_" but still ON
    // the reader: a Kafka commit_transaction against an unreachable broker
    // blocks for the transaction timeout, during which no frame is read and
    // the coordinator-contact clock the lease check consults is frozen -
    // the worker then self-disconnects mid-outage with a healthy process
    // (qual01-20260819g severed two live workers exactly this way). One
    // FIFO consumer preserves per-worker commit order across checkpoints,
    // which the 2PC sinks' open-transaction sequencing relies on.
    {
        std::lock_guard lock(commit_dispatch_mu_);
        if (!commit_dispatch_.joinable()) {
            commit_dispatch_ = std::thread([this] { commit_dispatch_loop_(); });
        }
        commit_dispatch_queue_.push_back(std::move(msg));
    }
    commit_dispatch_cv_.notify_one();
}

void Worker::commit_dispatch_loop_() {
    std::unique_lock lock(commit_dispatch_mu_);
    while (true) {
        commit_dispatch_cv_.wait(
            lock, [this] { return commit_dispatch_stop_ || !commit_dispatch_queue_.empty(); });
        if (commit_dispatch_stop_) {
            // Abandon the backlog: a commit not dispatched leaves its
            // PREPARED transaction and staged handle for restore-time
            // recovery, exactly like a dispatch refused after retirement.
            return;
        }
        auto msg = std::move(commit_dispatch_queue_.front());
        commit_dispatch_queue_.pop_front();
        lock.unlock();
        CLINK_FAULT_POINT(clink::fault::points::kWorkerBeforeCommitDispatch);
        dispatch_commit_checkpoint_(msg);
        lock.lock();
    }
}

void Worker::dispatch_commit_checkpoint_(const CommitCheckpointMsg& msg) {
    // Snapshot per-job commit callbacks under the lock, then dispatch
    // without it. The sink's commit work (atomic rename, Kafka commitTx,
    // SQL COMMIT PREPARED) may block on the external system; doing it
    // outside mu_ keeps this dispatch thread's queue draining without
    // stalling anything the reader owes the coordinator.
    // Grouped by subtask so success is ATTRIBUTABLE: a subtask whose
    // callbacks all executed without throwing has provably run its external
    // commit, and the CommitConfirmed it sends below is what the
    // commit-confirmed restore protocol gates CONFIRMED-N markers on. The
    // coordinator ignores confirmations from tasks it is not tracking, so
    // sending for every committer subtask is correct for unflagged jobs
    // too (one small frame per subtask per checkpoint).
    std::vector<std::pair<std::uint32_t, std::vector<CommitCallback>>> to_invoke;
    std::vector<std::pair<std::uint32_t, std::size_t>> dropped;
    {
        std::lock_guard lock(mu_);
        auto job_it = per_job_committers_.find(msg.job_id);
        if (job_it != per_job_committers_.end()) {
            for (auto& [sub_idx, entry] : job_it->second) {
                // Drop callbacks whose gate has retired: their sink has begun
                // its teardown, or their runner has exited. A gate never
                // un-retires, so these can only refuse - and one refusal
                // blocks confirmation for the whole subtask, including a live
                // callback registered beside it by the runner that replaced
                // them. A subtask whose teardown hangs never reaches the code
                // that removes its own registrations, so without this the job
                // stops confirming anything, permanently.
                const auto n =
                    std::erase_if(entry, [](const CommitCallback& c) { return c.dead(); });
                if (n > 0) {
                    dropped.emplace_back(sub_idx, n);
                }
                to_invoke.emplace_back(sub_idx, entry);
            }
        }
    }
    for (const auto& [sub_idx, n] : dropped) {
        // A drop is a refusal made early, and as with the refusal below this
        // line is its only witness: nothing was committed through these
        // callbacks, so nothing is confirmed for them.
        clink::log::info("worker.commit",
                         "checkpoint " + std::to_string(msg.checkpoint_id) +
                             " not dispatched to subtask " + std::to_string(sub_idx) + ": " +
                             std::to_string(n) +
                             " commit callback(s) belong to a task that has begun its teardown, so "
                             "nothing ran through them and nothing is confirmed for them; a "
                             "prepared handle stays persisted for restore-time recovery");
    }
    for (auto& [sub_idx, fns] : to_invoke) {
        bool all_ok = true;
        for (auto& fn : fns) {
            try {
                fn(msg.checkpoint_id);
            } catch (const CommitDispatchRefused& refused) {
                // The runner behind this callback retired before the dispatch
                // reached it, so the external commit did NOT execute. That is
                // safe only while the checkpoint stays unconfirmed: the
                // prepared handle is still persisted and a later restore
                // re-commits it. Confirming it instead advances the restore
                // point past a transaction nothing will ever replay, which is
                // how a healthy-looking job stopped producing visible output
                // altogether.
                all_ok = false;
                clink::log::info("worker.commit",
                                 std::string{"not confirming checkpoint "} +
                                     std::to_string(msg.checkpoint_id) + " for subtask " +
                                     std::to_string(sub_idx) + ": " + refused.what() +
                                     "; the prepared handle stays persisted for restore-time "
                                     "recovery");
            } catch (const std::exception& e) {
                // Best-effort: a single sink failing to commit must not stall
                // the reader; a recoverable sink's persisted handle is retried
                // at the next restore. But NEVER silently: a swallowed commit
                // failure reads as completed-with-missing-output downstream,
                // and this log line is the only witness.
                all_ok = false;
                clink::log::error("worker.commit",
                                  "commit callback for checkpoint " +
                                      std::to_string(msg.checkpoint_id) +
                                      " failed: " + std::string(e.what()));
            } catch (...) {
                all_ok = false;
                clink::log::error("worker.commit",
                                  "commit callback for checkpoint " +
                                      std::to_string(msg.checkpoint_id) +
                                      " failed with a non-exception throw");
            }
        }
        if (all_ok && !fns.empty()) {
            CommitConfirmedMsg cm;
            cm.job_id = msg.job_id;
            cm.checkpoint_id = msg.checkpoint_id;
            cm.role = kGenericSubtaskRole;
            cm.subtask_idx = sub_idx;
            if (protocol_trace::enabled()) {
                protocol_trace::Event("SinkConfirm")
                    .u("job", msg.job_id)
                    .u("sub", sub_idx)
                    .u("ckpt", msg.checkpoint_id)
                    .emit();
            }
            send_frame_(encode_frame(MessageKind::CommitConfirmed, cm));
        }
    }
    // Record the committed high-water mark + wake any source blocked in
    // wait_final_committed() for its final checkpoint id (see EOS handling).
    // Deliberately AFTER the committer dispatch above: a runner that
    // unblocks on this notification may exit and retire its commit
    // dispatch gate, so the high-water must not advance until this
    // worker's commit work for the checkpoint has actually run.
    // Notifying first opened a wake-then-retire window in which the final
    // commit was refused (previously: found its callbacks already erased)
    // and its staged transaction stranded with no restart coming.
    {
        std::lock_guard lk(final_ckpt_mu_);
        auto& hw = final_committed_high_water_[msg.job_id];
        hw = std::max(hw, msg.checkpoint_id);
    }
    final_ckpt_cv_.notify_all();

    // Checkpoint retention: a CommitCheckpoint means this checkpoint is
    // globally complete. Record it and purge any now-subsumed older
    // checkpoint from every hosted subtask backend so storage stays
    // bounded. Collect the (backend, id) work under the lock, run the
    // purges (filesystem remove_all / unlink) outside it.
    std::vector<std::pair<std::shared_ptr<StateBackend>, CheckpointId>> to_purge;
    std::vector<std::shared_ptr<StateBackend>> sweep_backends;
    std::uint64_t sweep_cutoff = 0;
    std::set<std::uint64_t> sweep_retained;
    std::set<std::uint64_t> pinned;
    std::string receipt_store_root;
    std::vector<CheckpointId> receipt_purge_ids;
    {
        std::lock_guard lock(mu_);
        auto ret_it = per_job_retention_.find(msg.job_id);
        if (ret_it == per_job_retention_.end()) {
            ret_it = per_job_retention_
                         .emplace(msg.job_id, CheckpointRetention{cfg_.checkpoint_num_retained})
                         .first;
            // A run this Worker restored began from a completed checkpoint it
            // never saw complete: it is one of the newest until enough of the
            // run's own complete.
            if (const auto cp = per_job_checkpoint_.find(msg.job_id);
                cp != per_job_checkpoint_.end()) {
                ret_it->second.record_restore_point(
                    CheckpointId{cp->second.restore_from_checkpoint_id});
            }
        }
        auto purge_ids = ret_it->second.record_completed(CheckpointId{msg.checkpoint_id});
        // A savepoint is a checkpoint the operator asked to keep. Neither the
        // keep-newest purge nor the orphan sweep below may touch it (item 74).
        pinned.insert(msg.pinned_checkpoint_ids.begin(), msg.pinned_checkpoint_ids.end());
        std::erase_if(purge_ids,
                      [&](const CheckpointId id) { return pinned.contains(id.value()); });
        // Commit-confirmed restore protocol: the coordinator's retention
        // floor forbids purging anything at or above the newest CONFIRMED
        // checkpoint - that is the job's restore target while newer
        // checkpoints sit completed but unconfirmed, and purging it would
        // erase the only state a correct restore can use. Zero = untracked
        // job, no constraint (the pre-protocol behaviour, byte for byte).
        if (msg.retain_floor > 0) {
            std::erase_if(purge_ids,
                          [&](const CheckpointId id) { return id.value() >= msg.retain_floor; });
        }
        // Self-healing sweep inputs: the tracker only ever returns ids it
        // SAW complete, so a completion broadcast this worker missed
        // (partitioned at completion time, or a worker restart since) is a
        // snapshot no broadcast will ever purge - a permanent leak on a
        // bounded volume (QUAL-09 measured 30 orphans from two 150s
        // partitions). Every broadcast therefore also sweeps ids on disk
        // below the retention cutoff that the tracker does not retain.
        // The floor clamps the cutoff for the same reason it filters
        // purge_ids: nothing at or above the newest CONFIRMED checkpoint
        // may go.
        sweep_cutoff = ret_it->second.sweep_cutoff().value();
        if (msg.retain_floor > 0) {
            sweep_cutoff = std::min(sweep_cutoff, msg.retain_floor);
        }
        sweep_retained = ret_it->second.retained_ids();
        if (auto be_it = per_job_backends_.find(msg.job_id); be_it != per_job_backends_.end()) {
            for (const auto& [_, backend] : be_it->second) {
                if (!backend) {
                    continue;
                }
                for (const auto id : purge_ids) {
                    to_purge.emplace_back(backend, id);
                }
                if (sweep_cutoff > 0) {
                    sweep_backends.push_back(backend);
                }
            }
        }
        if (!purge_ids.empty() || sweep_cutoff > 0) {
            // Commit receipts ride the same retention window: a purged
            // checkpoint's receipts (sub<K>-<id>, any subtask) go with it,
            // and the orphan sweep covers receipts too. The retain_floor
            // filter above already keeps every receipt at or above the
            // newest CONFIRMED checkpoint - the ones recovery and replay
            // suppression still read.
            if (auto cp_it = per_job_checkpoint_.find(msg.job_id);
                cp_it != per_job_checkpoint_.end() && !cp_it->second.checkpoint_dir.empty()) {
                receipt_store_root = cp_it->second.checkpoint_dir;
                receipt_purge_ids.assign(purge_ids.begin(), purge_ids.end());
            }
        }
    }
    for (auto& [backend, id] : to_purge) {
        try {
            backend->purge_checkpoint(id);
        } catch (...) {
            // Best-effort: a failed purge only leaves disk un-reclaimed.
        }
    }
    // The orphan sweep, outside the lock (it walks the backend's storage).
    // Runs after the broadcast-driven purges so a just-evicted id is
    // already gone rather than double-purged.
    const auto is_sweepable = [&](const std::uint64_t id) {
        return sweep_cutoff > 0 && id < sweep_cutoff && !sweep_retained.contains(id) &&
               !pinned.contains(id);
    };
    for (const auto& backend : sweep_backends) {
        std::vector<CheckpointId> held;
        try {
            held = backend->list_checkpoints();
        } catch (...) {
            continue;
        }
        for (const auto id : held) {
            if (!is_sweepable(id.value())) {
                continue;
            }
            try {
                backend->purge_checkpoint(id);
            } catch (...) {
                // Best-effort, as above.
            }
        }
    }
    if (!receipt_store_root.empty()) {
        const auto store = make_coordination_store(receipt_store_root);
        const auto prefix = "_jobs/" + std::to_string(msg.job_id) + "/receipts";
        for (const auto& key : store->list(prefix)) {
            const auto name = std::filesystem::path(key).filename().string();
            const auto dash = name.rfind('-');
            if (name.rfind("sub", 0) != 0 || dash == std::string::npos) {
                continue;
            }
            const auto id = std::strtoull(name.c_str() + dash + 1, nullptr, 10);
            bool drop = is_sweepable(id);
            for (const auto purge_id : receipt_purge_ids) {
                drop = drop || id == purge_id.value();
            }
            if (drop) {
                store->remove(key);
            }
        }
    }
}

void Worker::handle_final_checkpoint_assigned_(MessageReader& r) {
    auto msg = decode_final_checkpoint_assigned(r);
    if (!accept_epoch_(msg.coordinator_epoch, "FinalCheckpointAssigned")) {
        if (protocol_trace::enabled() && msg.final_checkpoint_id != 0) {
            protocol_trace::Event("DeliverBarrier")
                .u("job", msg.job_id)
                .u("ckpt", msg.final_checkpoint_id)
                .u("epoch", msg.coordinator_epoch)
                .s("worker", worker_id_)
                .b("fenced", true)
                .b("final", true)
                .emit();
        }
        return;
    }
    // The assigned id is the final barrier: the source injects it at
    // end-of-stream the moment this reply lands.
    if (protocol_trace::enabled() && msg.final_checkpoint_id != 0) {
        protocol_trace::Event("DeliverBarrier")
            .u("job", msg.job_id)
            .u("ckpt", msg.final_checkpoint_id)
            .u("epoch", msg.coordinator_epoch)
            .s("worker", worker_id_)
            .b("fenced", false)
            .b("final", true)
            .emit();
    }
    const std::string key =
        std::to_string(msg.job_id) + ":" + msg.role + ":" + std::to_string(msg.subtask_idx);
    {
        std::lock_guard lk(final_ckpt_mu_);
        // Only fulfil a request that is still waiting; a reply that arrives after
        // the source already timed out + erased its entry is dropped (no leak).
        auto it = final_assigned_.find(key);
        if (it != final_assigned_.end()) {
            it->second = msg.final_checkpoint_id;  // 0 = coordinator declined
            final_declines_[key] = msg.decline;
        }
    }
    final_ckpt_cv_.notify_all();
}

void Worker::handle_stop_subtasks_(MessageReader& r) {
    auto msg = decode_stop_subtasks(r);
    if (!accept_epoch_(msg.coordinator_epoch, "StopSubtasks")) {
        return;
    }
    // Snapshot under the lock, invoke outside it - same discipline as the
    // commit, abort and drain dispatchers. Setting the stop flag does not block,
    // but the callback is user-supplied through RunnerContext and holding mu_
    // across it would be a latent deadlock.
    std::vector<StopCallback> to_invoke;
    {
        std::lock_guard lock(mu_);
        auto it = per_job_stop_callbacks_.find(msg.job_id);
        if (it != per_job_stop_callbacks_.end()) {
            to_invoke = it->second;
        }
    }
    log::info("worker.stop",
              "job_id=" + std::to_string(msg.job_id) + ": stopping " +
                  std::to_string(to_invoke.size()) +
                  " source subtask(s); each will run its end-of-input path and take a final "
                  "checkpoint");
    for (auto& fn : to_invoke) {
        try {
            fn();
        } catch (...) {
            // Best-effort, as with the drain dispatcher: one subtask failing to
            // set its flag must not stop the others being told.
        }
    }
}

void Worker::handle_begin_rescale_(MessageReader& r) {
    auto msg = decode_begin_rescale(r);
    if (!accept_epoch_(msg.coordinator_epoch, "BeginRescale")) {
        return;
    }
    // A message that names a cutover checkpoint ARMS: the addressed
    // subtasks stop exactly at barrier C (which the coordinator sends
    // BEFORE triggering C - stopping at a barrier that has already passed
    // would stop nothing). One that names none is the legacy drain-now.
    // Snapshot the callbacks for the addressed (job, op) under the lock,
    // invoke outside it. Same lock-discipline as handle_commit_checkpoint_:
    // drain choreography may block on output-channel push (when downstream
    // is slow), so we must not hold mu_ across the dispatch.
    if (msg.cutover_checkpoint != 0) {
        std::vector<CutoverArmCallback> to_arm;
        BeginRescaleAckMsg ack;
        ack.job_id = msg.job_id;
        ack.op_id = msg.op_id;
        ack.worker_id = worker_id_;
        {
            std::lock_guard lock(mu_);
            auto job_it = per_job_arm_callbacks_.find(msg.job_id);
            if (job_it != per_job_arm_callbacks_.end()) {
                auto op_it = job_it->second.find(msg.op_id);
                if (op_it != job_it->second.end()) {
                    to_arm = op_it->second;
                }
            }
            if (auto g_it = per_job_group_cutovers_.find(msg.job_id);
                g_it != per_job_group_cutovers_.end()) {
                if (auto op_it = g_it->second.find(msg.op_id); op_it != g_it->second.end()) {
                    ack.armed_groups = static_cast<std::uint32_t>(op_it->second.size());
                }
            }
            if (auto r_it = per_job_rebinds_.find(msg.job_id); r_it != per_job_rebinds_.end()) {
                if (auto op_it = r_it->second.find(msg.op_id); op_it != r_it->second.end()) {
                    ack.rebind_tasks = static_cast<std::uint32_t>(op_it->second.size());
                }
            }
        }
        for (auto& fn : to_arm) {
            try {
                fn(msg.cutover_checkpoint);
                ++ack.armed_callbacks;
            } catch (...) {
                // Best-effort, as below: an uncounted arm shows up as a
                // shortfall in the ack and aborts the hot cutover.
            }
        }
        // Report what was actually armed. The coordinator compares against
        // what the deployed identity and the graph say SHOULD exist here;
        // a shortfall aborts to the replan path before C is triggered.
        if (!send_frame_(encode_frame(MessageKind::BeginRescaleAck, ack))) {
            log::warn("worker.rescale",
                      "armed for cutover but could not report it (BeginRescaleAck send "
                      "failed) for job " +
                          std::to_string(msg.job_id));
        }
        return;
    }
    std::vector<DrainCallback> to_invoke;
    {
        std::lock_guard lock(mu_);
        auto job_it = per_job_drain_callbacks_.find(msg.job_id);
        if (job_it != per_job_drain_callbacks_.end()) {
            auto op_it = job_it->second.find(msg.op_id);
            if (op_it != job_it->second.end()) {
                to_invoke = op_it->second;
            }
        }
    }
    for (auto& fn : to_invoke) {
        try {
            fn(msg.target_parallelism);
        } catch (...) {
            // Best-effort: a single subtask failing to drain isn't
            // fatal to the dispatcher. The coordinator will time out the
            // rescale if the SubtaskFinished ack never arrives.
        }
    }
}

void Worker::handle_cutover_peer_update_(MessageReader& r) {
    auto msg = decode_cutover_peer_update(r);
    if (!accept_epoch_(msg.coordinator_epoch, "CutoverPeerUpdate")) {
        return;
    }
    // Snapshot the registered hooks under the lock, apply outside it: each
    // apply_swap blocks until its group has flushed the armed barrier,
    // which is data-volume work. Same inline-on-the-reader precedent as
    // commit dispatch; the flush is bounded by the branch queues draining
    // through C, which the held split guarantees is finite. Each feeding
    // task gets ITS OWN endpoint list - the new subtasks bind one port per
    // feeder edge, so applying one list to every group would wire every
    // feeder to the same ports.
    std::vector<RegisteredGroupCutover> registered;
    {
        std::lock_guard lock(mu_);
        auto job_it = per_job_group_cutovers_.find(msg.job_id);
        if (job_it != per_job_group_cutovers_.end()) {
            auto op_it = job_it->second.find(msg.op_id);
            if (op_it != job_it->second.end()) {
                registered = op_it->second;
            }
        }
    }
    std::size_t applied = 0;
    std::size_t matched = 0;
    for (const auto& tp : msg.tasks) {
        for (auto& reg : registered) {
            if (reg.task_role != tp.task_role || reg.task_subtask_idx != tp.task_subtask_idx) {
                continue;
            }
            ++matched;
            try {
                if (reg.hooks.apply_swap && reg.hooks.apply_swap(tp.peers)) {
                    ++applied;
                }
            } catch (const std::exception& e) {
                log::warn("worker.rescale",
                          "cutover peer swap failed for op '" + msg.op_id + "' task " +
                              tp.task_role + ":" + std::to_string(tp.task_subtask_idx) +
                              " of job " + std::to_string(msg.job_id) + ": " + e.what());
            }
        }
    }
    log::info("worker.rescale",
              "cutover peer update applied job_id=" + std::to_string(msg.job_id) +
                  " op_id=" + msg.op_id + " groups=" + std::to_string(applied) + "/" +
                  std::to_string(matched) + " (registered=" + std::to_string(registered.size()) +
                  ", addressed=" + std::to_string(msg.tasks.size()) + ")");
}

void Worker::cancel_rebind_pumps_locked_(JobId job_id) {
    auto it = per_job_rebind_pumps_.find(job_id);
    if (it == per_job_rebind_pumps_.end()) {
        return;
    }
    // Cancel first - the pumps block in the relay's pop with no view of
    // any token - then erase, whose jthread destructors join. The join is
    // prompt once cancelled (the relay's shutdown wakes its recv thread
    // and produce returns false), and the pump lambdas never take mu_, so
    // joining under it cannot deadlock.
    for (auto& pump : it->second) {
        if (pump.cancel) {
            try {
                pump.cancel();
            } catch (...) {
            }
        }
    }
    per_job_rebind_pumps_.erase(it);
}

void Worker::handle_cutover_rebind_(MessageReader& r) {
    auto msg = decode_cutover_rebind(r);
    if (!accept_epoch_(msg.coordinator_epoch, "CutoverRebind")) {
        return;
    }
    // Snapshot the registered hooks under the lock; bind outside it (each
    // bind opens a listener and spawns a pump). One SubtaskListening per
    // registered TASK, carrying every new edge port it bound, exactly the
    // shape the at-deploy report uses - so the coordinator's port map and
    // the cutover deploy's peer resolution work unchanged.
    std::vector<RegisteredInputRebind> to_bind;
    {
        std::lock_guard lock(mu_);
        auto job_it = per_job_rebinds_.find(msg.job_id);
        if (job_it != per_job_rebinds_.end()) {
            auto op_it = job_it->second.find(msg.op_id);
            if (op_it != job_it->second.end()) {
                to_bind = op_it->second;
            }
        }
    }
    std::size_t bound_total = 0;
    for (auto& reg : to_bind) {
        SubtaskListeningMsg sl;
        sl.job_id = msg.job_id;
        sl.worker_id = worker_id_;
        sl.role = reg.task_role;
        sl.subtask_idx = reg.task_subtask_idx;
        sl.host = data_host_;
        for (const auto new_idx : msg.new_subtask_indices) {
            try {
                auto bound = reg.hooks.bind_new_input(new_idx);
                {
                    std::lock_guard lock(mu_);
                    per_job_rebind_pumps_[msg.job_id].push_back(RebindPump{
                        .cancel = bound.cancel, .thread = std::jthread{std::move(bound.pump)}});
                }
                sl.edge_ports.push_back(SubtaskListeningMsg::EdgePort{
                    .upstream_role = msg.upstream_role,
                    .upstream_subtask_idx = new_idx,
                    .port = bound.port,
                });
                ++bound_total;
            } catch (const std::exception& e) {
                log::warn("worker.rescale",
                          "cutover rebind failed to bind a listener for upstream idx " +
                              std::to_string(new_idx) + " of op '" + msg.op_id + "': " + e.what());
            }
        }
        if (!sl.edge_ports.empty() &&
            !send_frame_(encode_frame(MessageKind::SubtaskListening, sl))) {
            log::warn("worker.rescale",
                      "cutover rebind bound listeners but could not report them "
                      "(SubtaskListening send failed) for job " +
                          std::to_string(msg.job_id));
        }
    }
    log::info("worker.rescale",
              "cutover rebind job_id=" + std::to_string(msg.job_id) + " op_id=" + msg.op_id +
                  " tasks=" + std::to_string(to_bind.size()) +
                  " listeners_bound=" + std::to_string(bound_total));
}

void Worker::handle_abort_checkpoint_(MessageReader& r) {
    auto msg = decode_abort_checkpoint(r);
    if (!accept_epoch_(msg.coordinator_epoch, "AbortCheckpoint")) {
        return;
    }
    // Same dispatch shape as handle_commit_checkpoint_: snapshot the
    // aborter callbacks under the lock, invoke outside it. on_abort
    // must be best-effort (any single failure shouldn't stall the
    // reader); the worst case is a staging file lingering until the
    // next restart's recovery sweep.
    std::vector<AbortCallback> to_invoke;
    {
        std::lock_guard lock(mu_);
        auto job_it = per_job_aborters_.find(msg.job_id);
        if (job_it != per_job_aborters_.end()) {
            for (auto& [sub_idx, entry] : job_it->second) {
                // Same pruning as the commit path: a retired runner's abort
                // callback can only refuse. Nothing is confirmed on the abort
                // path, so this is tidiness rather than correctness - but a
                // dead entry that stays registered forever is how the commit
                // path's defect looked too.
                std::erase_if(entry, [](const AbortCallback& c) { return c.dead(); });
                for (auto& fn : entry) {
                    to_invoke.push_back(fn);
                }
            }
        }
    }
    for (auto& fn : to_invoke) {
        try {
            fn(msg.checkpoint_id);
        } catch (...) {
            // Best-effort: a single sink failing to abort isn't fatal -
            // worst case the staging file lingers until recovery.
        }
    }
}

void Worker::handle_trigger_checkpoint_(MessageReader& r) {
    auto msg = decode_trigger_checkpoint(r);
    // A stale leader triggering checkpoints is not benign: it picks
    // checkpoint ids from its own counter, so two coordinators writing
    // into one checkpoint dir would produce two different checkpoint 7s.
    if (!accept_epoch_(msg.coordinator_epoch, "TriggerCheckpoint")) {
        if (protocol_trace::enabled()) {
            protocol_trace::Event("DeliverBarrier")
                .u("job", msg.job_id)
                .u("ckpt", msg.checkpoint_id)
                .u("epoch", msg.coordinator_epoch)
                .s("worker", worker_id_)
                .b("fenced", true)
                .emit();
        }
        return;
    }
    // Snapshot per-job injectors under the lock and invoke them after it, so
    // injection does not contend with deploy / peer-update bookkeeping. A
    // source of the job that has not registered its injectors yet gets the
    // trigger held for it instead (held_source_triggers_), and injected when
    // it registers.
    std::vector<RunnerContext::SourceInjectorFn> to_invoke;
    bool held = false;
    {
        std::lock_guard lock(mu_);
        // Generation fence (F84). A trigger issued against one topology and
        // arriving after the swap used to be queued below and replayed into
        // the NEW generation's sources, which then snapshotted the old id
        // into the new generation's directories - the follow-up 49 leftover,
        // reproduced at 120+ per run with the transition window held open.
        // Zero means a pre-F84 coordinator: accepted, old behaviour.
        if (msg.generation != 0) {
            if (auto gen_it = per_job_generation_.find(msg.job_id);
                gen_it != per_job_generation_.end() && gen_it->second != msg.generation) {
                log::warn("worker.checkpoint",
                          "dropping checkpoint trigger " + std::to_string(msg.checkpoint_id) +
                              " for job " + std::to_string(msg.job_id) +
                              ": issued for generation " + std::to_string(msg.generation) +
                              " but this worker is deployed at " + std::to_string(gen_it->second) +
                              " - the trigger straddled a rescale and injecting it would write "
                              "the old id into the new generation");
                return;
            }
        }
        if (auto job_it = per_job_injectors_.find(msg.job_id); job_it != per_job_injectors_.end()) {
            for (auto& [sub_idx, entry] : job_it->second) {
                for (auto& fn : entry.injectors) {
                    to_invoke.push_back(fn);
                }
            }
        }
        if (auto held_it = held_source_triggers_.find(msg.job_id);
            held_it != held_source_triggers_.end()) {
            for (auto& [sub_idx, entry] : held_it->second) {
                auto& triggers = entry->triggers;
                if (triggers.size() >= kMaxHeldSourceTriggers) {
                    triggers.erase(triggers.begin());
                }
                triggers.push_back(HeldTrigger{.checkpoint_id = msg.checkpoint_id,
                                               .generation = msg.generation,
                                               .barrier_mode_plus1 = msg.barrier_mode_plus1});
                held = true;
            }
        }
        if (to_invoke.empty() && !held) {
            // No source of this job runs on this worker, registered or still
            // coming up, so there is nothing to deliver the barrier to. A
            // source deployed here later belongs to a later deployment, which
            // this trigger is not part of. Keeping it would be the defect the
            // old per-job queue had to guard against: a worker with no source
            // of the job accumulated its trigger history, and a restarted
            // deployment landing here replayed it into its restored sources
            // from id 1, re-persisting snapshot files the earlier run had
            // written and pre-committing the 2PC sink under retired ids.
            return;
        }
        // Traced before any injection, not after: an injected barrier can
        // reach a sink and be prepared before this thread runs again, and the
        // trace must show the delivery ahead of the prepare it causes. Under
        // the lock, because a source that registers the moment it is released
        // injects a held trigger on its own thread.
        if (protocol_trace::enabled()) {
            protocol_trace::Event("DeliverBarrier")
                .u("job", msg.job_id)
                .u("ckpt", msg.checkpoint_id)
                .u("epoch", msg.coordinator_epoch)
                .s("worker", worker_id_)
                .b("fenced", false)
                .emit();
        }
    }
    // Per-trigger barrier mode (adaptive checkpoints). When the
    // coordinator stamped a mode on this trigger, the injected barrier
    // carries it and adaptive-deployed sources forward it untouched; a
    // legacy trigger (0) leaves the barrier at its Aligned default and
    // the deploy-static stamping applies as before.
    const auto barrier_mode = msg.barrier_mode_plus1 == 2 ? CheckpointBarrier::Mode::Unaligned
                                                          : CheckpointBarrier::Mode::Aligned;
    CheckpointBarrier barrier(CheckpointId{msg.checkpoint_id}, barrier_mode);
    for (auto& fn : to_invoke) {
        try {
            fn(barrier);
        } catch (...) {
            // Best-effort: if a barrier injection fails the coordinator's ack
            // timeout will surface the missed subtask.
        }
    }
    CLINK_FAULT_POINT(clink::fault::points::kWorkerAfterTriggerDelivered);
}

void Worker::handle_deploy_(MessageReader& r) {
    auto msg = decode_deploy(r);
    if (!accept_epoch_(msg.coordinator_epoch, "Deploy")) {
        return;
    }
    // Deploy dispatch runs on the reader thread and includes writing the
    // plugin bytes to cache and dlopen'ing them - work the OS can stall
    // for seconds (first-execution scanning of a fresh .so). The armed
    // Delay makes that stall reproducible for the lease test below it.
    CLINK_FAULT_POINT(clink::fault::points::kWorkerDeployDispatch);

    // Allocate (or reuse) the per-job bundle. Plugin .so bytes that
    // come with this Deploy will register their op factories INTO this
    // bundle's PluginRegistry view, NOT the worker's default singletons.
    // Subtask dispatch below looks runners up via the bundle (with
    // fallback to default singletons for built-ins).
    JobBundle* job_bundle = nullptr;
    {
        std::lock_guard lock(mu_);
        // A fresh deployment supersedes any earlier cancel of this job id:
        // a whole-job restart redeploys under the SAME id, and its tasks
        // must not inherit the previous attempt's cancel latch.
        cancelled_jobs_.erase(msg.job_id);
        auto it = per_job_bundle_.find(msg.job_id);
        if (it == per_job_bundle_.end()) {
            it = per_job_bundle_.emplace(msg.job_id, std::make_unique<JobBundle>()).first;
        }
        job_bundle = it->second.get();
    }
    auto bundle_preg = job_bundle->as_plugin_registry();

    // Load plugins bundled with this job before spawning task threads.
    // Any failure here is reported back via a synthetic
    // SubtaskFinished for every task in this deploy, so the coordinator doesn't
    // wedge waiting for a subtask that never started.
    std::string plugin_err;
    auto plugin_failure = clink::cluster::PluginLoadFailure::None;
    for (const auto& plug : msg.plugins) {
        try {
            // A hash-only reference (item 30) claims this worker's cache
            // already holds the bytes - the coordinator shipped them on an
            // earlier Deploy over this same connection. A miss is a real
            // fault (someone removed the cache file mid-process), and it
            // fails the deploy LOUDLY through the same synthetic
            // SubtaskFinished path as any other plugin failure: a
            // reference is never permission to run without the module.
            std::string path;
            if (plug.is_reference()) {
                path = clink::cluster::find_plugin_in_cache(plug.content_hash);
                if (path.empty()) {
                    plugin_err = "plugin '" + plug.name + "': hash-only reference " +
                                 plug.content_hash +
                                 " is not in this worker's cache - the coordinator "
                                 "believed it was already delivered";
                    break;
                }
            } else {
                path = clink::cluster::write_plugin_to_cache(plug);
            }
            auto res =
                clink::cluster::PluginLoader::default_instance().load_into(path, bundle_preg);
            if (!res.ok) {
                plugin_err = "plugin '" + plug.name + "': " + res.error;
                plugin_failure = res.failure;
                break;
            }
            job_bundle->retain_plugin(std::move(res.plugin));
        } catch (const std::exception& e) {
            plugin_err = "plugin '" + plug.name + "': " + e.what();
            break;
        }
    }
    if (!plugin_err.empty()) {
        // The three deterministic gate refusals can never succeed on a retry
        // of the same binaries, so they are FATAL: the coordinator fails the
        // job with this cause instead of burning its restart budget through
        // redeploy-and-refuse loops. Reachable only on a mixed-version
        // cluster (the coordinator admitted the plugin with ITS gate at
        // submit), i.e. mid rolling upgrade - failing loudly with both
        // identities named beats a non-deterministic retry, because the
        // scheduler has no notion of ABI affinity to retry TOWARDS. Cache
        // misses, dlopen I/O errors and register-hook failures keep the
        // ordinary retry semantics: those can be environmental or job logic.
        const bool gate_refusal = clink::cluster::is_plugin_gate_refusal(plugin_failure);
        if (gate_refusal) {
            metrics::worker::plugin_gate_refused();
            log::error("worker.plugin",
                       "deploy refused by the plugin ABI gate (job " + std::to_string(msg.job_id) +
                           "): " + plugin_err);
        }
        for (const auto& task : msg.tasks) {
            SubtaskFinishedMsg done;
            done.job_id = msg.job_id;
            done.worker_id = worker_id_;
            done.role = task.role;
            done.subtask_idx = task.subtask_idx;
            done.had_error = true;
            done.error_message = plugin_err;
            done.fatal = gate_refusal;
            send_frame_(encode_frame(MessageKind::SubtaskFinished, done));
        }
        return;
    }

    // The sources among the tasks, whose checkpoint triggers are held from
    // here until each registers its barrier injectors: a savepoint is
    // triggered as soon as the job is deployed, without waiting for its
    // subtasks to report themselves listening, so its trigger can arrive
    // before a source's thread has even parsed its chain. Each hold goes to
    // the thread that runs its subtask. A chain spec that does not parse is
    // left to fail its subtask, which reports it.
    std::unordered_map<std::uint32_t, std::shared_ptr<HeldSourceTriggers>> held_for;
    for (const auto& task : msg.tasks) {
        if (task.role != kGenericSubtaskRole) {
            continue;
        }
        try {
            if (registers_source_injectors(OperatorChainSpec::from_json(task.extra_config))) {
                held_for[task.subtask_idx] = std::make_shared<HeldSourceTriggers>();
            }
        } catch (const std::exception&) {
        }
    }
    {
        std::lock_guard lock(mu_);
        in_flight_tasks_ += msg.tasks.size();
        deployed_ = true;
        // A Deploy starts a fresh incarnation of the job on this worker, and
        // no trigger of an earlier one may reach its sources: replaying one
        // injects a checkpoint id the coordinator has already moved past
        // (observed: a restarted source persisting checkpoint-1..N.snap over
        // the files its restore point was about to be read from). None can:
        // each source's triggers are held from here (held_source_triggers_),
        // in an entry this Deploy creates fresh, and every earlier
        // incarnation's triggers arrived before it.
        for (const auto& task : msg.tasks) {
            const PendingKey key{msg.job_id, task.role, task.subtask_idx};
            pending_[key] = std::make_shared<PendingTask>();
        }
        for (const auto& [sub, held] : held_for) {
            held_source_triggers_[msg.job_id][sub] = held;
        }
        // Stash this job's checkpoint config so the trigger handler
        // can find the right barrier injectors for the right job.
        per_job_checkpoint_[msg.job_id] = JobCheckpointState{
            .checkpoint_dir = msg.checkpoint_dir,
            .restore_from_dir = msg.restore_from_dir,
            .restore_from_checkpoint_id = msg.restore_from_checkpoint_id,
            .generation = msg.generation,
            .restore_from_generation = msg.restore_generation,
            .state_backend_uri = msg.state_backend_uri,
            .capture_dir = msg.capture_dir,
            .capture_records = msg.capture_records,
            .run_checkpoint_floor = msg.run_checkpoint_floor,
            .allow_unrestored_state = msg.allow_unrestored_state,
            .await_restore_verdict = msg.await_restore_verdict,
        };
        if (msg.await_restore_verdict) {
            restore_verdicts_[msg.job_id] = std::make_shared<RestoreVerdictState>();
        }
    }
    for (auto& task : msg.tasks) {
        const JobId jid = msg.job_id;
        // Copied before `task` is moved into the closure below; used only
        // to name this subtask if the teardown join blocks on it.
        const std::string task_role = task.role;
        const std::uint32_t task_subtask_idx = task.subtask_idx;
        const std::string ckpt_dir = msg.checkpoint_dir;
        const std::string restore_dir = msg.restore_from_dir;
        const std::uint64_t restore_id = msg.restore_from_checkpoint_id;
        const std::uint32_t generation = msg.generation;
        {
            // The generation this worker is now RUNNING for the job, for the
            // trigger fence below (F84): a checkpoint trigger that straddled a
            // rescale must be dropped, not queued into the new topology.
            std::lock_guard lock(mu_);
            per_job_generation_[msg.job_id] = msg.generation;
        }
        const std::uint32_t restore_generation = msg.restore_generation;
        const bool unaligned = msg.unaligned_checkpoints;
        const bool adaptive = msg.adaptive_barrier_mode;
        const std::string expected_versions = msg.expected_state_versions_packed;
        const std::string udfs = msg.udfs_packed;
        // Reap before spawning: the vector is the only thing holding
        // finished subtasks' thread handles, and an unjoined exited
        // pthread keeps its stack mapping.
        reap_finished_task_threads_locked_();
        auto done = std::make_shared<std::atomic<bool>>(false);
        std::shared_ptr<HeldSourceTriggers> held;
        if (auto h = held_for.find(task_subtask_idx);
            h != held_for.end() && task_role == kGenericSubtaskRole) {
            held = h->second;
        }
        std::thread t([this,
                       jid,
                       task = std::move(task),
                       ckpt_dir,
                       restore_dir,
                       restore_id,
                       generation,
                       restore_generation,
                       unaligned,
                       adaptive,
                       expected_versions,
                       udfs,
                       done,
                       held = std::move(held)] {
            // Set on EVERY exit path, including an exception escaping
            // run_task_: a thread that died is exactly the one whose
            // handle must be reclaimed.
            struct MarkDone {
                std::shared_ptr<std::atomic<bool>> flag;
                ~MarkDone() { flag->store(true, std::memory_order_release); }
            } mark{done};
            run_task_(jid,
                      task,
                      ckpt_dir,
                      restore_dir,
                      restore_id,
                      generation,
                      restore_generation,
                      unaligned,
                      adaptive,
                      expected_versions,
                      udfs,
                      held);
        });
        task_threads_.push_back(
            TaskThread{std::move(t), std::move(done), jid, task_role, task_subtask_idx});
    }
}

void Worker::handle_peer_update_(MessageReader& r) {
    auto msg = decode_peer_update(r);
    if (!accept_epoch_(msg.coordinator_epoch, "PeerUpdate")) {
        return;
    }
    std::lock_guard lock(mu_);
    if (msg.tasks.empty()) {
        // Empty PeerUpdate = "go" signal for tasks with no peers. Mark
        // every pending task for this job as ready.
        for (auto& [key, pt] : pending_) {
            if (std::get<0>(key) == msg.job_id && !pt->ready && !pt->cancelled) {
                pt->ready = true;
                pt->cv.notify_all();
            }
        }
        return;
    }
    for (const auto& tp : msg.tasks) {
        const PendingKey key{msg.job_id, tp.role, tp.subtask_idx};
        auto it = pending_.find(key);
        if (it == pending_.end()) {
            continue;
        }
        it->second->resolved_peers = tp.peers;
        it->second->ready = true;
        it->second->cv.notify_all();
    }
    // A PeerUpdate that listed only some tasks still implies "go" for
    // the rest of this job's tasks (those with no peers). Set ready on
    // the unmentioned ones as well.
    for (auto& [key, pt] : pending_) {
        if (std::get<0>(key) == msg.job_id && !pt->ready && !pt->cancelled) {
            pt->ready = true;
            pt->cv.notify_all();
        }
    }
}

std::function<void(const clink::RestoreReport&)> Worker::make_restore_reporter_(
    JobId job_id, const std::string& role, std::uint32_t subtask_idx) {
    std::shared_ptr<RestoreVerdictState> verdict;
    {
        std::lock_guard lock(mu_);
        auto& slot = restore_verdicts_[job_id];
        if (!slot) {
            slot = std::make_shared<RestoreVerdictState>();
        }
        verdict = slot;
    }
    return [this, job_id, role, subtask_idx, verdict](const clink::RestoreReport& report) {
        SubtaskRestoredMsg msg;
        msg.job_id = job_id;
        msg.worker_id = worker_id_;
        msg.role = role;
        msg.subtask_idx = subtask_idx;
        for (const auto id : report.hosted) {
            msg.hosted.push_back(id.value());
        }
        for (const auto id : report.claimed) {
            msg.claimed.push_back(id.value());
        }
        const auto name_of = [&report](std::uint64_t op) {
            const auto it = report.names.find(op);
            return it == report.names.end() ? std::string{} : it->second;
        };
        if (report.restored.has_value()) {
            for (const auto& [op, counts] : *report.restored) {
                msg.restored.push_back(
                    RestoredOperator{op.value(), counts.first, counts.second, name_of(op.value())});
            }
        } else {
            msg.listing_complete = false;
        }
        for (const auto& [op, rows] : report.dropped) {
            msg.dropped.push_back(RestoredOperator{op, 0, rows, name_of(op)});
        }
        msg.restored_legacy = report.restored_legacy;
        if (!send_frame_(encode_frame(MessageKind::SubtaskRestored, msg))) {
            throw std::runtime_error("subtask " + role + "[" + std::to_string(subtask_idx) +
                                     "]: the restore report could not be sent");
        }
        std::unique_lock lock(mu_);
        const auto deadline = std::chrono::steady_clock::now() + cfg_.restore_verdict_timeout;
        while (true) {
            if (verdict->cancelled || stop_.load(std::memory_order_acquire)) {
                throw std::runtime_error("cancelled while waiting for the restore verdict");
            }
            if (verdict->received) {
                if (verdict->ok) {
                    return;
                }
                throw clink::state::RestoreRefused(verdict->reason);
            }
            if (restore_verdict_cv_.wait_until(lock, deadline) == std::cv_status::timeout) {
                throw std::runtime_error("no restore verdict from the coordinator within " +
                                         std::to_string(cfg_.restore_verdict_timeout.count()) +
                                         " ms");
            }
        }
    };
}

std::optional<Worker::ResolvedPeers> Worker::await_peer_update_(JobId job_id,
                                                                const std::string& role,
                                                                std::uint32_t subtask_idx) {
    std::shared_ptr<PendingTask> pt;
    {
        std::lock_guard lock(mu_);
        auto it = pending_.find(PendingKey{job_id, role, subtask_idx});
        if (it == pending_.end()) {
            return std::nullopt;
        }
        pt = it->second;
    }
    std::unique_lock plock(mu_);
    const auto deadline = std::chrono::steady_clock::now() + cfg_.peer_update_timeout;
    while (!pt->ready && !pt->cancelled && !stop_.load(std::memory_order_acquire)) {
        if (pt->cv.wait_until(plock, deadline) == std::cv_status::timeout) {
            return std::nullopt;
        }
    }
    if (pt->cancelled || stop_.load(std::memory_order_acquire)) {
        return std::nullopt;
    }
    return ResolvedPeers{pt->resolved_peers};
}

void Worker::run_task_(JobId job_id,
                       const DeploymentTask& task,
                       const std::string& checkpoint_dir,
                       const std::string& restore_from_dir,
                       std::uint64_t restore_from_checkpoint_id,
                       std::uint32_t generation,
                       std::uint32_t restore_from_generation,
                       bool unaligned_checkpoints,
                       bool adaptive_barrier_mode,
                       const std::string& expected_state_versions_packed,
                       const std::string& udfs_packed,
                       std::shared_ptr<HeldSourceTriggers> held_triggers) {
    // The triggers the Deploy held for this subtask, if it is a source.
    // Normally the source's registration takes the entry out; this covers a
    // subtask that fails or is cancelled before its runner registers, and a
    // runner that never does.
    struct HeldTriggersRelease {
        HeldTriggersRelease(Worker* w,
                            JobId job,
                            std::uint32_t sub_idx,
                            std::shared_ptr<HeldSourceTriggers> h)
            : worker(w), job_id(job), sub(sub_idx), held(std::move(h)) {}
        Worker* worker;
        JobId job_id;
        std::uint32_t sub;
        std::shared_ptr<HeldSourceTriggers> held;
        ~HeldTriggersRelease() {
            if (held) {
                std::lock_guard lock(worker->mu_);
                worker->release_held_source_triggers_locked_(job_id, sub, held);
            }
        }
        HeldTriggersRelease(const HeldTriggersRelease&) = delete;
        HeldTriggersRelease& operator=(const HeldTriggersRelease&) = delete;
        HeldTriggersRelease(HeldTriggersRelease&&) = delete;
        HeldTriggersRelease& operator=(HeldTriggersRelease&&) = delete;
    } held_release{this, job_id, task.subtask_idx, held_triggers};
    metrics::worker::subtask_started();
    const auto task_start = std::chrono::steady_clock::now();
    bool had_error = false;
    bool fatal = false;
    bool transport_only = false;
    std::string err_msg;
    {
        std::lock_guard lock(mu_);
        ++per_job_live_subtasks_[job_id];
    }
    try {
        // SQL-declared UDFs shipped with the job: register each before any
        // operator runs so expression evaluation resolves them. Process-wide
        // and idempotent (same-name re-registration replaces), so subtasks
        // racing here is harmless; a failure (unknown language, bad module)
        // fails this subtask with the loader's message.
        if (!udfs_packed.empty()) {
            register_shipped_udfs(udfs_packed);
        }
        if (task.role == kGenericSubtaskRole) {
            run_generic_subtask_(job_id,
                                 task,
                                 checkpoint_dir,
                                 restore_from_dir,
                                 restore_from_checkpoint_id,
                                 generation,
                                 restore_from_generation,
                                 unaligned_checkpoints,
                                 adaptive_barrier_mode,
                                 expected_state_versions_packed,
                                 held_triggers);
        } else {
            auto it = roles_.find(task.role);
            if (it == roles_.end()) {
                had_error = true;
                err_msg = "no handler registered for role '" + task.role + "'";
            } else {
                it->second(task);
            }
        }
    } catch (const clink::state::NonRetryableRestoreError& e) {
        // Non-retryable by nature: the configured restore point itself is
        // damaged (CheckpointIntegrityError), or the engine refused it
        // (RestoreRefused: state no operator here reads, a missing
        // participant, no migration path, a format newer than this build).
        // A whole-job restart restores the same point and meets the same
        // refusal until the restart budget is spent - and for a damaged
        // point the restart machinery restores the job's OWN latest
        // checkpoint (of which a fresh attempt has none) and comes back up
        // on empty state, converting this loud refusal into silently empty
        // output. Marked fatal so the coordinator fails the job with this
        // message instead of restarting (item 19).
        had_error = true;
        fatal = true;
        err_msg = e.what();
    } catch (const clink::plugin::detail::TransportOnlyFailure& e) {
        // Every failure was a refused send to a departed peer. Still an error
        // - the records did not reach the stream - but a SYMPTOM: the cause
        // is already travelling to the coordinator, which waits briefly for
        // it rather than restarting on this and racing ahead of it (item 83).
        had_error = true;
        transport_only = true;
        err_msg = e.what();
    } catch (const std::exception& e) {
        had_error = true;
        err_msg = e.what();
    } catch (...) {
        had_error = true;
        err_msg = "unknown exception";
    }
    if (had_error) {
        metrics::worker::subtask_failed();
        // Test-only (env-gated, default off): delay a FAILED subtask's
        // SubtaskFinished so a peer that finishes cleanly in the same window
        // reports first. Lets the failover bench deterministically exercise the
        // coordinator's finished-peer redeploy path (a subtask errors AFTER its peer
        // already finished -> restart_drain_expected empty -> restart_pending
        // must re-add the finished peer) instead of racing it. No-op in
        // production.
        if (const char* d = std::getenv("CLINK_TEST_DELAY_ERROR_FINISH_MS")) {
            const long ms = std::strtol(d, nullptr, 10);
            if (ms > 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(ms));
            }
        }
    } else {
        metrics::worker::subtask_completed_ok();
    }

    // The exit line the cancel log pairs with: every flipped token must be
    // followed by one of these, and a missing one names the wedged runner
    // when a restart drain times out (watch item 63).
    log::info("worker.task",
              "job_id=" + std::to_string(job_id) + " " + task.role + "[" +
                  std::to_string(task.subtask_idx) + "] exited after " +
                  std::to_string(std::chrono::duration_cast<std::chrono::seconds>(
                                     std::chrono::steady_clock::now() - task_start)
                                     .count()) +
                  "s had_error=" + (had_error ? "true" : "false") +
                  (err_msg.empty() ? "" : " error=" + err_msg));

    {
        // The last subtask of this job to leave this worker takes the job's
        // per-op registrations with it. Those buckets - drain, cutover-arm,
        // group-cutover, input-rebind hooks and the barrier injectors - are
        // APPEND-ONLY at deploy: every redeploy of the same job pushes a
        // fresh set in, and until now nothing took the previous set out. A
        // worker that SURVIVED repeated restarts therefore stacked one
        // generation of closures per recovery, each pinning its
        // generation's operator state, channels and backends.
        //
        // Measured on a 9.4h campaign at 27 recoveries: a surviving
        // worker's RSS 292 MiB -> 1656 MiB, threads 136 -> 224, fds
        // 42 -> 67, while a fault-free window on the SAME process stayed
        // flat to within 1 MiB over two hours (item 84).
        //
        // Here rather than at CancelJob: a subtask still mid-deploy when the
        // cancel lands registers its hooks AFTER a cancel-time erase and they
        // survive - the regression test caught exactly that. A subtask's own
        // exit is the one point both dispatch paths share, and the
        // coordinator drains every old subtask before a restart redeploys,
        // so the count reaching zero is the old generation being gone.
        std::lock_guard lock(mu_);
        auto live = per_job_live_subtasks_.find(job_id);
        if (live != per_job_live_subtasks_.end() && --live->second == 0) {
            per_job_live_subtasks_.erase(live);
            per_job_drain_callbacks_.erase(job_id);
            per_job_arm_callbacks_.erase(job_id);
            per_job_group_cutovers_.erase(job_id);
            per_job_rebinds_.erase(job_id);
            per_job_injectors_.erase(job_id);
            held_source_triggers_.erase(job_id);
        }
    }

    SubtaskFinishedMsg done;
    done.job_id = job_id;
    done.worker_id = worker_id_;
    done.role = task.role;
    done.subtask_idx = task.subtask_idx;
    done.had_error = had_error;
    done.error_message = err_msg;
    done.fatal = fatal;
    done.transport_only = transport_only;
    // A Delay here holds this worker's exit reports back, so a restart drain
    // that is waiting on them stays open for the duration (test aid).
    CLINK_FAULT_POINT(clink::fault::points::kWorkerBeforeSubtaskFinished);
    send_frame_(encode_frame(MessageKind::SubtaskFinished, done));

    {
        std::lock_guard lock(mu_);
        --in_flight_tasks_;
        pending_.erase(PendingKey{job_id, task.role, task.subtask_idx});
    }
    cv_.notify_all();
}

void Worker::register_source_injectors_(JobId job_id,
                                        std::uint32_t sub,
                                        const std::shared_ptr<HeldSourceTriggers>& held_triggers,
                                        std::vector<RunnerContext::SourceInjectorFn> injectors) {
    CLINK_FAULT_POINT(clink::fault::points::kWorkerBeforeSourceInjectors);
    std::lock_guard lock(mu_);
    auto& entry = per_job_injectors_[job_id][sub];
    entry.injectors = std::move(injectors);
    if (!held_triggers) {
        return;
    }
    release_held_source_triggers_locked_(job_id, sub, held_triggers);
    std::uint64_t current_gen = 0;
    if (auto g = per_job_generation_.find(job_id); g != per_job_generation_.end()) {
        current_gen = g->second;
    }
    for (const auto& t : held_triggers->triggers) {
        // Re-validate at REPLAY time (F84): a deploy can land between
        // holding and this drain, and a trigger stamped for the old
        // generation replayed into the new one writes the old id into
        // the new generation's directories.
        if (t.generation != 0 && current_gen != 0 && t.generation != current_gen) {
            log::warn("worker.checkpoint",
                      "dropping held checkpoint trigger " + std::to_string(t.checkpoint_id) +
                          " for job " + std::to_string(job_id) + ": stamped generation " +
                          std::to_string(t.generation) + ", deployed generation " +
                          std::to_string(current_gen));
            continue;
        }
        const CheckpointBarrier barrier(CheckpointId{t.checkpoint_id},
                                        t.barrier_mode_plus1 == 2
                                            ? CheckpointBarrier::Mode::Unaligned
                                            : CheckpointBarrier::Mode::Aligned);
        for (auto& fn : entry.injectors) {
            try {
                fn(barrier);
            } catch (...) {
                // Best-effort, as on the direct path.
            }
        }
    }
    held_triggers->triggers.clear();
}

void Worker::run_generic_subtask_(JobId job_id,
                                  const DeploymentTask& task,
                                  const std::string& checkpoint_dir,
                                  const std::string& restore_from_dir,
                                  std::uint64_t restore_from_checkpoint_id,
                                  std::uint32_t generation,
                                  std::uint32_t restore_from_generation,
                                  bool unaligned_ckpt,
                                  bool adaptive_barrier_mode,
                                  const std::string& expected_state_versions_packed,
                                  std::shared_ptr<HeldSourceTriggers> held_triggers) {
    // Built-in channels and op-runners must be present before we look
    // up TypeRegistry entries for bridge construction. Idempotent.
    ensure_built_ins_registered();

    // Per-job bundle for plugin/inline-lambda registrations. Created
    // by handle_deploy_; if missing (legacy non-plugin in-process tests),
    // fall back to the process-wide default singletons.
    const TypeRegistry* job_tr = &TypeRegistry::default_instance();
    const RunnerRegistry* job_rr = nullptr;
    const OperatorRegistry* job_or = nullptr;
    const DagBuilderRegistry* job_dbr = nullptr;
    // Side-output attachers for plugin types live in the bundle's registry
    // (populated through the host PluginRegistry the plugin registered
    // into); the .so's own default-instance singleton is a DIFFERENT copy
    // under RTLD_LOCAL, so the process-wide default only covers built-ins.
    const SideOutputAttacherRegistry* job_soar = &SideOutputAttacherRegistry::default_instance();
    const KeyExtractorRegistry* job_kex = nullptr;
    // Per-subtask state-backend URI (decoupled from checkpoint_dir). Empty
    // keeps the legacy behaviour where checkpoint_dir is the backend URI.
    std::string state_backend_uri;
    // Record-capture flight recorder (empty = off).
    std::string capture_dir;
    std::uint64_t capture_records = 0;
    // The run's checkpoint-id floor, for the 2PC sinks' receipts (unset when the
    // coordinator sent none).
    std::optional<std::uint64_t> run_checkpoint_floor;
    // Whether a restore drops keyed state no operator here reads (from the Deploy).
    bool allow_unrestored_state = false;
    // Whether this subtask reports its restore and waits for the verdict.
    bool await_restore_verdict = false;
    {
        std::lock_guard lock(mu_);
        auto it = per_job_bundle_.find(job_id);
        if (it != per_job_bundle_.end()) {
            job_tr = &it->second->type_registry();
            job_rr = &it->second->runner_registry();
            job_or = &it->second->operator_registry();
            job_dbr = &it->second->dag_builder_registry();
            job_soar = &it->second->side_output_attacher_registry();
            job_kex = &it->second->key_extractor_registry();
        }
        if (auto ck = per_job_checkpoint_.find(job_id); ck != per_job_checkpoint_.end()) {
            state_backend_uri = ck->second.state_backend_uri;
            capture_dir = ck->second.capture_dir;
            capture_records = ck->second.capture_records;
            run_checkpoint_floor = ck->second.run_checkpoint_floor;
            allow_unrestored_state = ck->second.allow_unrestored_state;
            await_restore_verdict = ck->second.await_restore_verdict;
        }
    }
    const auto& bundle_tr = *job_tr;

    CLINK_FAULT_POINT(clink::fault::points::kWorkerBeforeChainParse);
    // 1. Parse the OperatorChainSpec embedded by the JobPlanner. A bare
    // parser message ("TAPE_ERROR: ...") with no payload is unactionable, so
    // name the artefact and carry a bounded excerpt of what arrived.
    OperatorChainSpec chain;
    try {
        chain = OperatorChainSpec::from_json(task.extra_config);
    } catch (const std::exception& e) {
        throw std::runtime_error(
            std::string{"generic subtask: planner chain spec failed to parse ("} + e.what() +
            "); extra_config[" + std::to_string(task.extra_config.size()) +
            " bytes] begins: " + task.extra_config.substr(0, 256));
    }
    if (protocol_trace::enabled()) {
        protocol_trace::Event("Placement")
            .u("job", job_id)
            .u("sub", task.subtask_idx)
            .s("worker", worker_id_)
            .b("source", chain.input_edges.empty())
            .emit();
    }
    if (chain.ops.empty()) {
        throw std::runtime_error("generic subtask: chain has no ops");
    }
    // For dispatch we use the chain's endpoints: the head op sets the
    // chain's input edges (and acts as the Source if kind=Source); the
    // tail op sets the output edges (and acts as the Sink if kind=Sink).
    // For chains of length >= 2 we fold the ops into a single
    // Operator<chain_in, chain_out> via repeated ChainedOperator.
    const auto& op = chain.ops[0];

    // A source hands the worker its barrier injectors only once its runner is
    // built, after the PeerUpdate this subtask is about to ask for, while the
    // coordinator triggers checkpoints from the moment that PeerUpdate goes
    // out, and a savepoint from the moment the job is deployed. The Deploy
    // has held every trigger for it since (held_triggers,
    // held_source_triggers_), so it emits the same barriers as its siblings
    // however late it registers; registers_source_injectors() decided which
    // subtasks get a hold, from this same chain spec.

    // 2. Bind one NetworkBridgeSource per input edge. With multi-input
    // (union/join), each upstream connects to a distinct port on this
    // subtask. Single-input is just the N=1 case.
    std::vector<std::shared_ptr<void>> in_bridges;
    in_bridges.reserve(chain.input_edges.size());
    std::vector<std::function<void(std::uint64_t)>> bridge_arms;
    SubtaskListeningMsg sl;
    sl.job_id = job_id;
    sl.worker_id = worker_id_;
    sl.role = task.role;
    sl.subtask_idx = task.subtask_idx;
    sl.host = data_host_;
    for (const auto& edge : chain.input_edges) {
        auto inb = make_inbound_bridge(edge.channel_type, bundle_tr);
        if (!inb.bridge) {
            throw std::runtime_error("generic subtask: unsupported in_channel for edge");
        }
        in_bridges.push_back(inb.bridge);
        if (inb.arm_drain_at) {
            bridge_arms.push_back(std::move(inb.arm_drain_at));
        }
        sl.edge_ports.push_back(SubtaskListeningMsg::EdgePort{
            .upstream_role = edge.peer_role,
            .upstream_subtask_idx = edge.peer_subtask_idx,
            .port = inb.bound_port,
        });
    }

    // 2a. A chain task is armed for a cutover at its INPUT boundary: the
    // relay stops forwarding after the named barrier, the chain sees C then
    // end-of-input, the chain's checkpoint owner snapshots at exactly C,
    // and the task drains through the ordinary close cascade. Register the
    // typed arm hooks under every operator id this chain hosts, exactly
    // like the drain callbacks, so a BeginRescale naming any of them (and a
    // cutover checkpoint) reaches the relays. Source chains have no input
    // edges; their arm rides the barrier injector instead (the runner-side
    // registration below).
    const auto drain_keys = drain_registration_keys(chain, task.role);
    if (!bridge_arms.empty()) {
        std::lock_guard lock(mu_);
        for (const auto& key : drain_keys) {
            auto& bucket = per_job_arm_callbacks_[job_id][key];
            for (const auto& fn : bridge_arms) {
                bucket.push_back(fn);
            }
        }
    }

    // 3. Report SubtaskListening - one entry per input edge. Sources
    // send an empty edge_ports list; the coordinator uses this only as a "ready"
    // tick.
    if (!send_frame_(encode_frame(MessageKind::SubtaskListening, sl))) {
        throw std::runtime_error("generic subtask: SubtaskListening send failed");
    }

    // 4. Wait for PeerUpdate.
    auto resolved = await_peer_update_(job_id, task.role, task.subtask_idx);
    if (!resolved.has_value()) {
        throw std::runtime_error("generic subtask: cancelled or peer-update timed out");
    }

    // 4b. Build ResolvedOutputGroups by matching each chain output_group's
    // edges to resolved peers via (peer_role, peer_subtask_idx). The
    // peer ordering inside each group preserves the planner's intent so
    // round-robin selectors see a stable mapping.
    auto find_peer = [&](const std::string& role, std::uint32_t sub) -> const PeerAddress* {
        for (const auto& p : resolved->peers) {
            if (p.role == role && p.subtask_idx == sub) {
                return &p;
            }
        }
        return nullptr;
    };
    std::vector<ResolvedOutputGroup> resolved_groups;
    resolved_groups.reserve(chain.output_groups.size());
    for (const auto& g : chain.output_groups) {
        ResolvedOutputGroup rg;
        rg.mode = g.mode;
        rg.key_extractor_fn = g.key_extractor_fn;
        rg.side_output_tag = g.side_output_tag;
        rg.downstream_op_id = g.downstream_op_id;
        rg.downstream_max_parallelism = g.downstream_max_parallelism;
        if (!g.edges.empty()) {
            rg.channel_type = g.edges.front().channel_type;
        }
        rg.peers.reserve(g.edges.size());
        for (const auto& e : g.edges) {
            const auto* p = find_peer(e.peer_role, e.peer_subtask_idx);
            if (p == nullptr) {
                throw std::runtime_error("generic subtask: missing resolved peer for edge");
            }
            rg.peers.push_back(*p);
        }
        resolved_groups.push_back(std::move(rg));
    }

    // 5a. New path: for length-1 chains, look up a SubtaskRunner in
    // RunnerRegistry and call it. Built-ins are registered in the
    // process-wide default-instance via ensure_built_ins_registered()
    // (called below). Plugin/inline-lambda registrations live in this
    // job's bundle, which parent-falls-through to the default for
    // built-ins. Fall through to the legacy OperatorRegistry-based
    // dispatch on a miss so the existing build path keeps working
    // during migration.
    ensure_built_ins_registered();
    // Commit-dispatch gate for this task run. Every commit/abort callback the
    // task registers (2PC sink, ack-at-barrier source, fused endpoint hooks)
    // is wrapped to enter the gate for the duration of its dispatch. The
    // task's sink retires it as its teardown begins (the fence its
    // registration installs), and the runner retires it again before its
    // LocalExecutor is destroyed. Without the second, a commit held in the
    // external system (broker transaction, SQL COMMIT PREPARED) that overlaps
    // a cancel-for-restart runs the sink's finalise path against the freed
    // StateBackend the executor owned and takes the whole worker down with
    // SIGSEGV; without the first, a commit reaches a sink already closed and
    // detached, finalises nothing, and is confirmed. A refused dispatch is
    // safe: the prepared handle stays persisted, so the next restore
    // re-commits it idempotently.
    auto dispatch_gate = std::make_shared<CommitDispatchGate>();
    auto gated = [dispatch_gate](RunnerContext::CommitCheckpointFn fn) {
        // gated_dispatch THROWS on refusal. It used to log and return, which
        // the dispatch loop below could not tell apart from a commit that
        // ran - so a refused checkpoint was confirmed, the coordinator
        // advanced the restore point past it, and the transaction it named
        // was neither committed nor ever replayed.
        //
        // The gate rides along so the dispatch can drop this entry once the
        // runner behind it retires, rather than refusing on it forever.
        return GatedCallback{dispatch_gate,
                             clink::cluster::gated_dispatch(dispatch_gate, std::move(fn))};
    };
    // Skip the legacy single-op runner path when fusion is in play:
    // even a chain of one operator with fused source/sink needs the
    // DagBuilder chain dispatch below so the typed source/sink land
    // on the same Dag as the operator.
    const bool has_fused_endpoints = chain.fused_source.has_value() || chain.fused_sink.has_value();
    if (chain.ops.size() == 1 && !has_fused_endpoints) {
        // Use the per-job bundle's RunnerRegistry (looked up at the top
        // of this function), with parent fallback to the default
        // singletons for built-ins. job_rr is nullptr only for legacy
        // in-process callers without a bundle.
        const auto& rreg = job_rr != nullptr ? *job_rr : RunnerRegistry::default_instance();
        const SubtaskRunner* runner = nullptr;
        switch (op.kind) {
            case OperatorKind::Source:
                runner = rreg.find_source(op.type, op.out_channel);
                break;
            case OperatorKind::Operator:
                runner = rreg.find_operator(op.type, op.in_channel, op.out_channel);
                break;
            case OperatorKind::Sink:
                runner = rreg.find_sink(op.type, op.in_channel);
                break;
            case OperatorKind::Join:
                // Join goes through RunnerRegistry::find_join.
                // Built-ins (int64_int64_match_join) self-register via
                // ensure_built_ins_registered → register_builtin_joins.
                // Plugin-defined joins register the same way at .so
                // load time, so the planner's has_join_for_type sees
                // them and the dispatch routes through this code path.
                if (chain.input_edges.size() < 2) {
                    throw std::runtime_error("generic subtask: join needs >= 2 input edges, got " +
                                             std::to_string(chain.input_edges.size()));
                }
                {
                    // Order matches first-occurrence in input_edges.
                    // Like the co_operator path: the closure captured
                    // at registration time partitions in_bridges by
                    // channel_type, so the registry-side ordering of
                    // (in1, in2) matches what the user passed.
                    const auto in1_ct = chain.input_edges[0].channel_type;
                    const auto in2_ct = chain.input_edges[1].channel_type;
                    runner = rreg.find_join(op.type, in1_ct, in2_ct, op.out_channel);
                }
                break;
            case OperatorKind::CoOperator:
                // CoOperators always go through RunnerRegistry. The
                // runner closure (built by PluginRegistry::register_co_operator)
                // partitions in_bridges across In1/In2 by channel_type.
                if (chain.input_edges.size() < 2) {
                    throw std::runtime_error(
                        "generic subtask: co_operator needs >= 2 input edges, got " +
                        std::to_string(chain.input_edges.size()));
                }
                {
                    // Find the two input channel types. Order matches
                    // first-occurrence in input_edges, which is also
                    // the order the user passed register_co_operator
                    // <In1, In2, Out> (the planner emits them in graph
                    // input order). When In1 and In2 share a channel
                    // type (Row/Row/Row co-ops like SQL interval-join
                    // and union-all), the runner closure in
                    // PluginRegistry::register_co_operator falls back
                    // to ordinal partitioning of in_bridges, so we
                    // just pass the same channel type for both sides
                    // here and trust the planner to order inputs.
                    std::string in1_ct;
                    std::string in2_ct;
                    for (const auto& e : chain.input_edges) {
                        if (in1_ct.empty()) {
                            in1_ct = e.channel_type;
                        } else if (e.channel_type != in1_ct && in2_ct.empty()) {
                            in2_ct = e.channel_type;
                        }
                    }
                    if (in1_ct.empty()) {
                        throw std::runtime_error("generic subtask: co_operator has no input edges");
                    }
                    if (in2_ct.empty()) {
                        in2_ct = in1_ct;
                    }
                    runner = rreg.find_co_operator(op.type, in1_ct, in2_ct, op.out_channel);
                }
                break;
        }
        if (runner != nullptr) {
            // Build a checkpoint-ack callback that sends
            // SubtaskCheckpointed back to the coordinator whenever the runner
            // (via the operator runner's snapshot-on-barrier path)
            // completes a checkpoint id.
            auto ack_cb = [this, job_id, role = task.role, sub = task.subtask_idx](
                              std::uint64_t ckpt_id, bool ok, std::string error) {
                SubtaskCheckpointedMsg m;
                m.job_id = job_id;
                m.checkpoint_id = ckpt_id;
                m.role = role;
                m.subtask_idx = sub;
                m.ok = ok;
                m.error = std::move(error);
                // The ack is the subtask's own step: recorded here, where it is
                // sent, so it precedes the subtask's next prepare in the merged
                // trace. Recorded at the coordinator's receipt it landed after a
                // final checkpoint's prepare that followed within microseconds.
                if (protocol_trace::enabled()) {
                    protocol_trace::Event("SubtaskAck")
                        .u("job", job_id)
                        .u("sub", sub)
                        .u("ckpt", ckpt_id)
                        .b("ok", ok)
                        .emit();
                }
                send_frame_(encode_frame(MessageKind::SubtaskCheckpointed, m));
            };
            // Cancel token for this subtask: ORed into the runner's stop
            // predicate via JobConfig.external_cancel_token (so should_stop()
            // observes it) AND captured by the EOS final-checkpoint waits below
            // so a CancelJob/worker-stop wakes a source blocked at EOS promptly
            // instead of stalling its bounded 30s wait. Registered under mu_ (and
            // threaded onto rctx) just before the runner starts, lower down.
            auto cancel_token = std::make_shared<std::atomic<bool>>(false);
            // Bounded-source EOS hooks. request_final_checkpoint asks the coordinator for
            // a final coordinated checkpoint id and blocks (bounded) for the
            // reply; wait_final_committed blocks (bounded) until this worker observes
            // CommitCheckpoint for that id. Only a real bounded source at clean
            // EOS invokes these (relays/unbounded sources never do). Both waits
            // also wake on cancel_token / stop_ for prompt teardown.
            auto request_final_ckpt = [this,
                                       job_id,
                                       role = task.role,
                                       sub = task.subtask_idx,
                                       cancel_token]() -> std::uint64_t {
                const std::string key =
                    std::to_string(job_id) + ":" + role + ":" + std::to_string(sub);
                {
                    std::lock_guard lk(final_ckpt_mu_);
                    final_assigned_[key] = std::nullopt;  // register before sending
                }
                RequestFinalCheckpointMsg req;
                req.job_id = job_id;
                req.role = role;
                req.subtask_idx = sub;
                // Only an explicit "this job takes no checkpoints" lets the
                // source commit its tail locally. Any other way of not getting
                // an id - the job is stopping, the coordinator is unreachable or
                // silent - used to fall back to that local commit too, publishing
                // a tail no checkpoint covers, which a restore then published
                // again. A stopping job now stops here; a lost request fails the
                // subtask, so the restart replays the tail under a checkpoint.
                if (!send_frame_(encode_frame(MessageKind::RequestFinalCheckpoint, req))) {
                    {
                        std::lock_guard lk(final_ckpt_mu_);
                        final_assigned_.erase(key);
                    }
                    if (cancel_token->load(std::memory_order_acquire) ||
                        stop_.load(std::memory_order_acquire)) {
                        return 0;
                    }
                    throw std::runtime_error(
                        "the final checkpoint request at end of input could not be sent to "
                        "the coordinator; failing the subtask so the restart replays the tail");
                }
                std::unique_lock lk(final_ckpt_mu_);
                final_ckpt_cv_.wait_for(lk, std::chrono::seconds(30), [&] {
                    return final_assigned_[key].has_value() ||
                           cancel_token->load(std::memory_order_acquire) ||
                           stop_.load(std::memory_order_acquire);
                });
                const auto v = final_assigned_[key];
                const auto decline = final_declines_[key];
                final_assigned_.erase(key);
                final_declines_.erase(key);
                lk.unlock();
                if (cancel_token->load(std::memory_order_acquire) ||
                    stop_.load(std::memory_order_acquire)) {
                    return 0;  // torn down: the source skips the commit
                }
                if (!v.has_value()) {
                    throw std::runtime_error(
                        "the coordinator did not answer the final checkpoint request at end of "
                        "input within 30s; failing the subtask so the restart replays the tail");
                }
                if (*v != 0) {
                    return *v;
                }
                if (decline == FinalCheckpointDecline::NoCheckpointDir) {
                    // No checkpoints to cover it: the tail commits locally, and
                    // nothing recovers it if this run dies before it does.
                    log::info("worker.final_checkpoint",
                              "job_id=" + std::to_string(job_id) + " " + role + ":" +
                                  std::to_string(sub) +
                                  " takes no checkpoints; its tail commits locally");
                    return 0;
                }
                // Stopping, unknown job, or a coordinator that does not say: the
                // job is going away. Stop this task now rather than wait for the
                // cancel broadcast, so the source exits without committing.
                cancel_token->store(true, std::memory_order_release);
                log::info("worker.final_checkpoint",
                          "job_id=" + std::to_string(job_id) + " " + role + ":" +
                              std::to_string(sub) +
                              " was declined a final checkpoint because the job is stopping; "
                              "its tail is not committed");
                return 0;
            };
            auto wait_final_committed = [this, job_id, cancel_token](
                                            std::uint64_t id,
                                            std::chrono::milliseconds timeout) -> bool {
                std::unique_lock lk(final_ckpt_mu_);
                final_ckpt_cv_.wait_for(lk, timeout, [&] {
                    auto it = final_committed_high_water_.find(job_id);
                    return (it != final_committed_high_water_.end() && it->second >= id) ||
                           cancel_token->load(std::memory_order_acquire) ||
                           stop_.load(std::memory_order_acquire);
                });
                // Return the ACTUAL committed status: a cancel/stop wake returns
                // false so the source exits cleanly (the runner's !should_stop()
                // gate suppresses the throw) rather than claiming the tail durable.
                auto it = final_committed_high_water_.find(job_id);
                return it != final_committed_high_water_.end() && it->second >= id;
            };
            // Callback the source runner uses to register its barrier
            // injectors with the worker. Multiple subtasks per (job, sub_idx)
            // would overwrite; in v1 each subtask has at most one set.
            // Registration injects every trigger held for this source since its
            // Deploy (held_source_triggers_), oldest first, and does
            // it under the lock: a trigger the reader thread handles after
            // this registration is injected after it, so this source's
            // barriers stay in trigger order. Injection only queues the
            // barrier for the source's runner, so it is cheap to hold the
            // lock across. The DeliverBarrier trace line for each was written
            // when the trigger arrived.
            auto register_injectors = [this, job_id, sub = task.subtask_idx, held_triggers](
                                          std::vector<RunnerContext::SourceInjectorFn> injectors) {
                register_source_injectors_(job_id, sub, held_triggers, std::move(injectors));
            };
            // 2PC commit-callback registration. Sink runners that
            // implement the 2PC protocol register one or more callbacks
            // here; the worker dispatches them on CommitCheckpoint.
            auto register_commits = [this, job_id, sub = task.subtask_idx, gated](
                                        std::vector<RunnerContext::CommitCheckpointFn> cbs) {
                std::lock_guard lock(mu_);
                auto& bucket = per_job_committers_[job_id][sub];
                for (auto& cb : cbs)
                    bucket.push_back(gated(std::move(cb)));
            };
            // Abort-callback registration. Mirrors the
            // commit-callback path; sink runners register one or more
            // abort callbacks alongside their commits, and the worker
            // dispatches them on AbortCheckpoint.
            auto register_aborts = [this, job_id, sub = task.subtask_idx, gated](
                                       std::vector<RunnerContext::AbortCheckpointFn> cbs) {
                std::lock_guard lock(mu_);
                auto& bucket = per_job_aborters_[job_id][sub];
                for (auto& cb : cbs)
                    bucket.push_back(gated(std::move(cb)));
            };
            // Drain-callback registration. Subtasks
            // participating in adaptive rescaling register their
            // drain closure here; the worker keys the registration by
            // (job_id, operator id) so BeginRescale dispatch can target
            // the right operator's subtasks. Keying by role matched
            // nothing under the chain planner, where every task shares
            // the generic role (F40, item 27) - the chain spec names the
            // operators this task hosts, and the task is addressable by
            // any of them. Multiple subtasks of the same operator
            // accumulate in the same vector. drain_keys computed once at
            // the input-bridge arming above.
            auto register_drains =
                [this, job_id, keys = drain_keys](std::vector<RunnerContext::DrainFn> cbs) {
                    std::lock_guard lock(mu_);
                    for (const auto& key : keys) {
                        auto& bucket = per_job_drain_callbacks_[job_id][key];
                        for (const auto& cb : cbs)
                            bucket.push_back(cb);
                    }
                };
            // Armed-cutover registration, keyed identically. Which of the
            // two fires is the dispatch's decision (handle_begin_rescale_):
            // a named cutover checkpoint arms, none drains now.
            auto register_arms =
                [this, job_id, keys = drain_keys](std::vector<RunnerContext::CutoverArmFn> cbs) {
                    std::lock_guard lock(mu_);
                    for (const auto& key : keys) {
                        auto& bucket = per_job_arm_callbacks_[job_id][key];
                        for (const auto& cb : cbs)
                            bucket.push_back(cb);
                    }
                };
            // Rescale-eligible output groups register their hold-and-swap
            // hooks here. Keyed by the DOWNSTREAM op the group feeds (the
            // op a rescale request names), not by this task's own ops:
            // BeginRescale(op=X) must arm the groups feeding X on every
            // upstream task, and CutoverPeerUpdate(op=X) must reach their
            // swaps. The gate also joins the arm map under the same key so
            // the arm dispatch stays one code path.
            auto register_group_cutover = [this, job_id, role = task.role, sub = task.subtask_idx](
                                              RunnerContext::GroupCutoverHooks hooks) {
                if (hooks.downstream_op_id.empty() || !hooks.gate) {
                    return;
                }
                std::lock_guard lock(mu_);
                auto gate = hooks.gate;
                per_job_arm_callbacks_[job_id][hooks.downstream_op_id].push_back(
                    [gate](std::uint64_t cutover_ckpt) { (void)gate->arm(cutover_ckpt); });
                per_job_group_cutovers_[job_id][hooks.downstream_op_id].push_back(
                    RegisteredGroupCutover{role, sub, std::move(hooks)});
            };
            // Input-side rebind registration, keyed by the UPSTREAM op the
            // task's fan-shaped input edges come from: CutoverRebind(op=X)
            // must reach every task LISTENING to X. Task identity rides
            // along so the mid-run SubtaskListening report names the task
            // the new ports belong to.
            auto register_input_rebind = [this, job_id, role = task.role, sub = task.subtask_idx](
                                             RunnerContext::InputRebindHooks hooks) {
                if (hooks.upstream_op_id.empty() || !hooks.bind_new_input) {
                    return;
                }
                std::lock_guard lock(mu_);
                // The ARM (which precedes the cutover checkpoint) must hold
                // this task's union open: its old inputs end and close
                // before the new subtasks exist to splice, and a fully-
                // closed membership otherwise reads as end-of-input.
                if (hooks.hold_open) {
                    per_job_arm_callbacks_[job_id][hooks.upstream_op_id].push_back(
                        [hold = hooks.hold_open](std::uint64_t /*cutover_ckpt*/) { hold(); });
                }
                per_job_rebinds_[job_id][hooks.upstream_op_id].push_back(
                    RegisteredInputRebind{role, sub, std::move(hooks)});
            };
            // Graceful stop. Keyed by job only: a stop addresses every subtask,
            // so there is no role to select on.
            auto register_stops = [this, job_id](std::vector<RunnerContext::StopFn> cbs) {
                std::lock_guard lock(mu_);
                auto& bucket = per_job_stop_callbacks_[job_id];
                for (auto& cb : cbs)
                    bucket.push_back(std::move(cb));
            };
            // Checkpoint-retention registration. make_subtask_job_config
            // calls this with the subtask's freshly-built state backend;
            // CommitCheckpoint then purges its superseded checkpoints.
            auto register_backend =
                [this, job_id, sub = task.subtask_idx](std::shared_ptr<StateBackend> backend) {
                    std::lock_guard lock(mu_);
                    per_job_backends_[job_id][sub] = std::move(backend);
                };
            // Rescale directives: kRestoreFromSelf + {0,0} means "no
            // override" (back-compat). Widen the {0,0} sentinel range
            // to the full [0, kNumKeyGroups) so the runner's eventual
            // restore() call gets a no-op filter rather than dropping
            // every key.
            const std::uint32_t rescale_parent_idx = task.restore_from_subtask_idx;
            const std::uint32_t rescale_parent_count =
                task.restore_from_parent_count == 0 ? 1 : task.restore_from_parent_count;
            // The range narrows a restore only when a parent is named
            // (restore_key_group_narrowing). The runner context carries it
            // across the plugin boundary, so leaving it wide for a subtask
            // restoring its own snapshot also stops a job module built before
            // this rule from narrowing.
            const clink::KeyGroupRange kg_filter = restore_key_group_narrowing(task);
            RunnerContext rctx{
                .in_bridges = in_bridges,
                .output_groups = resolved_groups,
                .chain = chain,
                .checkpoint_dir = checkpoint_dir,
                .restore_from_dir = restore_from_dir,
                .restore_from_checkpoint_id = restore_from_checkpoint_id,
                // 2PC sinks record executed commits here; the resolution
                // walk and the sink's own restore path read them back.
                .commit_receipt_dir = checkpoint_dir.empty()
                                          ? std::string{}
                                          : commit_receipt_dir_for(checkpoint_dir, job_id).string(),
                .run_checkpoint_floor = run_checkpoint_floor,
                .generation = generation,
                .restore_from_generation = restore_from_generation,
                .capture_dir = capture_dir,
                .capture_records = capture_records,
                .state_backend_uri = state_backend_uri,
                // Build the backend through the HOST's factory (this TU is
                // clink_node, whose singleton has the dynamically-registered
                // remote-read://-style schemes), not the dlopen'd plugin's
                // .so-local singleton which only has the ctor builtins.
                .state_backend_factory = &clink::StateBackendFactory::default_instance(),
                // Capture the HOST's logger + metrics registry in this clink_node
                // TU and carry them across the dlopen boundary by data, so an
                // operator's logs/gauges reach the node (not the .so's private
                // per-RTLD_LOCAL singletons). See RunnerContext::logger.
                .logger = clink::logging::host_logger(),
                .metrics = &clink::MetricsRegistry::global(),
                // The per-job bundle's attacher registry, resolved above.
                // The .so's default_instance() is a different object under
                // RTLD_LOCAL and holds only its own built-ins, so a side
                // output carrying a PLUGIN type cannot attach without this
                // (F39: Linux-only, since macOS resolved both to one).
                .side_output_attachers = job_soar,
                .unaligned_checkpoints = unaligned_ckpt,
                .adaptive_barrier_mode = adaptive_barrier_mode,
                .expected_state_versions_packed = expected_state_versions_packed,
                .restore_from_subtask_idx = rescale_parent_idx,
                .restore_from_parent_count = rescale_parent_count,
                .restore_key_group_filter = kg_filter,
                .allow_unrestored_state = allow_unrestored_state,
                .report_restore = await_restore_verdict
                                      ? make_restore_reporter_(job_id, task.role, task.subtask_idx)
                                      : std::function<void(const clink::RestoreReport&)>{},
                .restore_succession = succession_for(
                    task, chain.subtask_idx_in_op, generation, restore_from_generation),
                .on_checkpoint_ack = std::move(ack_cb),
                .request_final_checkpoint = std::move(request_final_ckpt),
                .wait_final_committed = std::move(wait_final_committed),
                .register_source_injectors = std::move(register_injectors),
                .register_commit_callbacks = std::move(register_commits),
                .register_abort_callbacks = std::move(register_aborts),
                .commit_dispatch_gate = dispatch_gate,
                .register_drain_callbacks = std::move(register_drains),
                .register_cutover_arm_callbacks = std::move(register_arms),
                .key_extractors = job_kex,
                .register_group_cutover = std::move(register_group_cutover),
                .register_input_rebind = std::move(register_input_rebind),
                .register_stop_callbacks = std::move(register_stops),
                .register_checkpoint_backend = std::move(register_backend),
                .runner_role = task.role,
                .runner_job_id = job_id,
            };
            // Register the cancel token (created above so the EOS waits could
            // capture it) under mu_ before the runner starts, so the CancelJob
            // handler sees it immediately; cleared in run_task_'s finally block.
            // Holds this task in construction across a concurrently arriving
            // CancelJob, which is the window the latch below closes.
            CLINK_FAULT_POINT(clink::fault::points::kWorkerTaskTokenRegister);
            {
                std::lock_guard lock(mu_);
                per_job_cancel_tokens_[job_id][task.subtask_idx] = cancel_token;
                // The job's CancelJob may have been processed while this
                // task was still constructing - the flip walks only tokens
                // registered at that moment. Cancel it here rather than let
                // it run as an orphan the coordinator counts against a
                // completion that then never converges (item 75b).
                if (cancelled_jobs_.count(job_id) != 0) {
                    cancel_token->store(true, std::memory_order_release);
                }
            }
            rctx.cancel_token = cancel_token;
            // A task cancelled before its runner starts, by the latch above or
            // by a CancelJob that flipped the token since, is not run at all.
            // The runner builds every operator before it first reads the
            // token, and a build can take a long time (int64_range_source
            // creates every record up front): the cancelled job stayed open
            // until the build finished, 12.9 s for ten million records under
            // ThreadSanitizer. A cancel that lands once the runner has started
            // still waits for the build in progress.
            if (cancel_token->load(std::memory_order_acquire)) {
                log::info("worker.cancel",
                          "job_id=" + std::to_string(job_id) + " subtask " +
                              std::to_string(task.subtask_idx) +
                              " was cancelled before it started; not running it");
            } else {
                (*runner)(rctx);
            }
            {
                std::lock_guard lock(mu_);
                auto job_it = per_job_cancel_tokens_.find(job_id);
                if (job_it != per_job_cancel_tokens_.end()) {
                    job_it->second.erase(task.subtask_idx);
                    if (job_it->second.empty()) {
                        per_job_cancel_tokens_.erase(job_it);
                    }
                }
                // Drop registered commit callbacks for this subtask:
                // the sink has finished, so any further CommitCheckpoint
                // for this subtask is moot. Late CommitCheckpoint for
                // already-committed checkpoints will simply find no
                // callbacks registered.
                auto cm_it = per_job_committers_.find(job_id);
                if (cm_it != per_job_committers_.end()) {
                    cm_it->second.erase(task.subtask_idx);
                    if (cm_it->second.empty())
                        per_job_committers_.erase(cm_it);
                }
                // Drop this subtask's retention backend handle. When the
                // last subtask of the job exits, also drop the job's
                // retention tracker so neither map leaks across jobs.
                auto be_it = per_job_backends_.find(job_id);
                if (be_it != per_job_backends_.end()) {
                    be_it->second.erase(task.subtask_idx);
                    if (be_it->second.empty()) {
                        per_job_backends_.erase(be_it);
                        per_job_retention_.erase(job_id);
                    }
                }
                // Same cleanup for abort callbacks - any late
                // AbortCheckpoint for this dead subtask finds no
                // registered callback and falls through silently.
                auto ab_it = per_job_aborters_.find(job_id);
                if (ab_it != per_job_aborters_.end()) {
                    ab_it->second.erase(task.subtask_idx);
                    if (ab_it->second.empty())
                        per_job_aborters_.erase(ab_it);
                }
                // Drain callbacks are keyed by
                // (job_id, operator id) not (job_id, subtask_idx).
                // Erasing the whole operator's entry on any subtask
                // exit would drop callbacks for sibling subtasks still
                // running, so we leave the entry in place; cleanup
                // happens when the job ends (jobs_ teardown elsewhere).
                // Late BeginRescale for an op whose subtasks have
                // all exited finds no callbacks invoked (the
                // closures captured weak refs that no longer lock).
            }
            return;
        }
    }

    // Both paths below run the subtask in a LocalExecutor that the job's
    // CancelJob and the coordinator's loss must reach, as they reach the
    // SubtaskRunner path's: each flips only the tokens in
    // per_job_cancel_tokens_, and neither path registered one. A chain whose
    // upstream peers failed before connecting then waited in its bridges'
    // pop() for good - no peer would ever close them - holding every restart
    // drain of its job until the watchdog failed the job, and outliving the
    // coordinator itself. Registered here, before anything is built, with the
    // latch for a cancel that came first (cancelled_jobs_); released on return.
    struct CancelTokenRegistration {
        CancelTokenRegistration(Worker* w, JobId job, std::uint32_t sub_idx)
            : worker(w),
              job_id(job),
              sub(sub_idx),
              token(std::make_shared<std::atomic<bool>>(false)) {
            std::lock_guard lock(worker->mu_);
            worker->per_job_cancel_tokens_[job_id][sub] = token;
            if (worker->cancelled_jobs_.count(job_id) != 0) {
                token->store(true, std::memory_order_release);
            }
        }
        ~CancelTokenRegistration() {
            std::lock_guard lock(worker->mu_);
            auto it = worker->per_job_cancel_tokens_.find(job_id);
            if (it == worker->per_job_cancel_tokens_.end()) {
                return;
            }
            if (auto s = it->second.find(sub); s != it->second.end() && s->second == token) {
                it->second.erase(s);
            }
            if (it->second.empty()) {
                worker->per_job_cancel_tokens_.erase(it);
            }
        }
        CancelTokenRegistration(const CancelTokenRegistration&) = delete;
        CancelTokenRegistration& operator=(const CancelTokenRegistration&) = delete;
        CancelTokenRegistration(CancelTokenRegistration&&) = delete;
        CancelTokenRegistration& operator=(CancelTokenRegistration&&) = delete;
        Worker* worker;
        JobId job_id;
        std::uint32_t sub;
        std::shared_ptr<std::atomic<bool>> token;
    };
    const CancelTokenRegistration cancel_registration(this, job_id, task.subtask_idx);
    const auto& subtask_cancel_token = cancel_registration.token;
    // Cancelled before anything is built: run nothing. A cancel that lands
    // during the build below starts the executor with its token already set,
    // which cancels every runner as soon as it starts.
    if (subtask_cancel_token->load(std::memory_order_acquire)) {
        log::info("worker.cancel",
                  "job_id=" + std::to_string(job_id) + " subtask " +
                      std::to_string(task.subtask_idx) +
                      " was cancelled before it started; not running it");
        return;
    }

    // 5. Legacy fallback: typed Dag dispatch via OperatorRegistry.
    // Handles length>=2 chains (composition via ChainedOperator) and
    // any op types not yet migrated to the runner registry.
    //
    // Prefer the per-job bundle's OperatorRegistry (parent-fallback to
    // the default singleton) so chain dispatch finds inline-lambda
    // ops that were mirrored in via PluginRegistry::register_operator.
    // Without that the chain dispatch can't build typed Operators for
    // inline ops and the planner has to leave them unchained, costing
    // a per-record cross-thread channel hop at every op boundary.
    const auto& reg = job_or != nullptr ? *job_or : OperatorRegistry::default_instance();
    OperatorBuildContext ctx;
    ctx.params = op.params;
    ctx.subtask_idx = chain.subtask_idx_in_op;
    ctx.parallelism = op.parallelism;

    // Chained ops: build a single typed Dag containing every chain op
    // wired via DagBuilders. This replaces the previous compose_chain_step
    // path which was limited to the 8 built-in (int64/string) channel-
    // type combinations and couldn't dispatch chains with user-registered
    // types like bench.in/bench.out. The DagBuilder path is fully type-
    // erased: each registered builder captures its T at registration
    // time, threads handles through std::any, and we collect runner
    // indices per op for side-output attachment.
    if (chain.ops.size() >= 2 || has_fused_endpoints) {
        for (const auto& co : chain.ops) {
            if (co.kind != OperatorKind::Operator) {
                throw std::runtime_error("generic subtask: chained ops must all be Operator kind");
            }
        }
        // Validate adjacency before doing any work.
        for (std::size_t i = 1; i < chain.ops.size(); ++i) {
            if (chain.ops[i - 1].out_channel != chain.ops[i].in_channel) {
                throw std::runtime_error("generic subtask: chain channel type mismatch at index " +
                                         std::to_string(i));
            }
        }

        Dag dag;
        // 1. Input stage. Either fused (Dag::add_source from inline
        //    Source<T> built via OperatorRegistry) or normal
        //    (NetworkBridgeSource<T> handles built earlier from
        //    chain.input_edges).
        const auto& chain_head = chain.ops.front();
        const auto* in_ops = job_tr->find(chain_head.in_channel);
        if (in_ops == nullptr) {
            throw std::runtime_error("generic subtask: TypeOps missing for chain input channel '" +
                                     chain_head.in_channel + "'");
        }
        std::any prev;
        if (chain.fused_source.has_value()) {
            const auto& fs = *chain.fused_source;
            const auto* sf = reg.find_source(fs.type, fs.out_channel);
            if (sf == nullptr) {
                throw std::runtime_error(
                    "generic subtask: fused source factory missing for type '" + fs.type +
                    "' on channel '" + fs.out_channel + "'");
            }
            if (!in_ops->add_fused_source_to_dag) {
                throw std::runtime_error(
                    "generic subtask: TypeOps missing add_fused_source_to_dag for channel '" +
                    fs.out_channel + "'");
            }
            OperatorBuildContext bctx;
            bctx.params = fs.params;
            bctx.subtask_idx = chain.subtask_idx_in_op;
            bctx.parallelism = fs.parallelism;
            auto boxed = sf->build(bctx);
            // Wire the fused source's checkpoint commit/abort notifications
            // (messaging sources defer their broker ack to commit). The non-fused
            // SubtaskRunner does this via register_commit_callbacks; the inline
            // fused-chain path has no such wiring, so register directly into the
            // worker's per-subtask committer/aborter buckets - dispatched by
            // handle_commit_checkpoint_ / handle_abort_checkpoint_ the same way. A
            // shared copy of the boxed source is passed (weak-captured inside), so
            // ownership still moves to the dag below.
            if (in_ops->fused_source_commit_hooks) {
                auto [commit_cb, abort_cb] = in_ops->fused_source_commit_hooks(boxed);
                std::lock_guard lock(mu_);
                per_job_committers_[job_id][task.subtask_idx].push_back(
                    gated(std::move(commit_cb)));
                per_job_aborters_[job_id][task.subtask_idx].push_back(gated(std::move(abort_cb)));
            }
            prev = in_ops->add_fused_source_to_dag(dag, std::move(boxed));
        } else {
            if (!in_ops->build_chain_input_stage) {
                throw std::runtime_error(
                    "generic subtask: chain input builder missing for channel '" +
                    chain_head.in_channel + "' (re-register type T?)");
            }
            prev = in_ops->build_chain_input_stage(dag, in_bridges);
        }

        // 2. DagBuilders for each chain op. Collect per-op runner index
        //    for side-output attachment below. Use the per-job bundle's
        //    DagBuilderRegistry so inline-lambda DagBuilders that the
        //    .so registered via PluginRegistry::register_operator are
        //    visible (the worker's default-instance singleton isn't, due
        //    to RTLD_LOCAL).
        const auto& dbr = job_dbr != nullptr ? *job_dbr : DagBuilderRegistry::default_instance();
        std::vector<std::size_t> runner_indexes;
        runner_indexes.reserve(chain.ops.size());
        for (std::size_t i = 0; i < chain.ops.size(); ++i) {
            const auto& co = chain.ops[i];
            const auto* builder = dbr.find(co.type);
            if (builder == nullptr) {
                throw std::runtime_error("generic subtask: DagBuilder missing for '" + co.type +
                                         "' in chain (op not registered via "
                                         "PluginRegistry::register_operator?)");
            }
            clink::plugin::BuildContext bctx;
            bctx.params = co.params;
            bctx.subtask_idx = chain.subtask_idx_in_op;
            bctx.parallelism = 1;  // chain dispatch is per-subtask
            // The chained op's identity goes in with the build, so the Dag
            // fixes its id from its uid when it is added: stamped afterwards,
            // its keyed state took the uid's id while its timers and capture
            // kept the position id, and the timers were dropped at every
            // restore.
            bctx.uid = co.uid;
            bctx.spec_node_id = co.id;
            auto handle = (*builder)(dag, std::vector<std::any>{std::move(prev)}, bctx);
            runner_indexes.push_back(handle.runner_index);
            // Record the spec node id + uid on the runner so LocalExecutor
            // emits the op_id<->node mapping (clink_op_info); it refuses an id
            // the builder fixed differently.
            dag.set_runner_identity(handle.runner_index, co.id, co.uid);
            // Record-capture op-spec sidecar: persist each chained op's build
            // spec next to its epochs so `clink replay` can rebuild it offline.
            if (!capture_dir.empty()) {
                clink::capture::write_op_spec(
                    capture_dir,
                    clink::OperatorId{dag.runner_id_at(handle.runner_index)},
                    chain.subtask_idx,
                    clink::capture::OpSpecSidecar{
                        .op_type = co.type,
                        .in_channel = co.in_channel,
                        .out_channel = co.out_channel,
                        .uid = co.uid,
                        .params = co.params,
                        .legacy_ids = dag.legacy_ids_at(handle.runner_index),
                    });
            }
            prev = std::move(handle.main_handle);
        }

        // 3. Output stage. Either fused (Dag::add_sink to inline
        //    Sink<T> built via OperatorRegistry) or normal
        //    (peer-bridge groups via attach_chain_main_outputs).
        const auto& chain_tail = chain.ops.back();
        const auto* out_ops = job_tr->find(chain_tail.out_channel);
        if (out_ops == nullptr) {
            throw std::runtime_error("generic subtask: TypeOps missing for chain output channel '" +
                                     chain_tail.out_channel + "'");
        }
        if (chain.fused_sink.has_value()) {
            const auto& fk = *chain.fused_sink;
            const auto* sf = reg.find_sink(fk.type, fk.in_channel);
            if (sf == nullptr) {
                throw std::runtime_error("generic subtask: fused sink factory missing for type '" +
                                         fk.type + "' on channel '" + fk.in_channel + "'");
            }
            if (!out_ops->add_fused_sink_to_dag) {
                throw std::runtime_error(
                    "generic subtask: TypeOps missing add_fused_sink_to_dag for channel '" +
                    fk.in_channel + "'");
            }
            OperatorBuildContext bctx;
            bctx.params = fk.params;
            bctx.subtask_idx = chain.subtask_idx_in_op;
            bctx.parallelism = fk.parallelism;
            auto boxed = sf->build(bctx);
            // Wire the fused 2PC sink's per-checkpoint commit/abort (the inline
            // fused-chain rctx has no register_commit_callbacks; without this a
            // fused 2PC sink would only commit at terminal via the dag path). A
            // shared copy of the boxed sink is passed (weak-captured inside), so
            // ownership still moves to the dag below. The same post-run cleanup
            // that drops the fused source's callbacks covers these.
            if (out_ops->fused_sink_commit_hooks) {
                // The sink's runner retires the gate as its teardown begins, as
                // the SubtaskRunner path does: a commit already running
                // finishes before close(), and a later one is refused.
                auto [commit_cb, abort_cb] = out_ops->fused_sink_commit_hooks(
                    boxed, [dispatch_gate] { dispatch_gate->retire_and_drain(); });
                std::lock_guard lock(mu_);
                per_job_committers_[job_id][task.subtask_idx].push_back(
                    gated(std::move(commit_cb)));
                per_job_aborters_[job_id][task.subtask_idx].push_back(gated(std::move(abort_cb)));
            }
            // Stamp the fused sink's stable identity: its uid if set, else
            // its unique graph-local spec id. A stateful sink (2PC /
            // committing) keys per-operator state and external transaction
            // ids on its OperatorId, so a uid-less position hash would
            // collide across sibling same-type sinks in same-shaped
            // subtasks (observed: five postgres_2pc_sink instances sharing
            // one PREPARE TRANSACTION gid).
            const std::string fused_sink_uid = fk.uid.empty() ? fk.id : fk.uid;
            out_ops->add_fused_sink_to_dag(dag, std::move(prev), std::move(boxed), fused_sink_uid);
        } else {
            if (!out_ops->attach_chain_main_outputs) {
                throw std::runtime_error(
                    "generic subtask: chain main-output attacher missing for channel '" +
                    chain_tail.out_channel + "'");
            }
            const auto main_groups = main_output_groups_of(resolved_groups);
            const bool is_split = chain.output_routing == OperatorChainSpec::OutputRouting::Split;
            out_ops->attach_chain_main_outputs(
                dag, std::move(prev), main_groups, is_split, chain.output_selector_fn);
        }

        // 4. Side outputs. Each side-output group names a tag; find which
        //    inner op declared it and attach via that op's runner_index.
        for (const auto& g : resolved_groups) {
            if (g.side_output_tag.empty() || g.peers.empty()) {
                continue;
            }
            std::size_t owner_runner_idx = 0;
            bool found = false;
            for (std::size_t i = 0; i < chain.ops.size(); ++i) {
                for (const auto& so : chain.ops[i].side_outputs) {
                    if (so.tag == g.side_output_tag) {
                        owner_runner_idx = runner_indexes[i];
                        found = true;
                        break;
                    }
                }
                if (found) {
                    break;
                }
            }
            if (!found) {
                throw std::runtime_error("generic subtask: side output tag '" + g.side_output_tag +
                                         "' not declared by any chain op");
            }
            // The bundle-scoped registry (parent-falls-through to the
            // default for built-ins) - a plugin type's attacher only
            // exists there, never in the process-wide default.
            const auto* attach = job_soar->find(g.channel_type);
            if (attach == nullptr) {
                throw std::runtime_error("generic subtask: no side-output attacher for channel '" +
                                         g.channel_type + "' (tag '" + g.side_output_tag + "')");
            }
            (*attach)(dag, owner_runner_idx, g.side_output_tag, g);
        }

        // Per-operator network bytes attribution for this chain. Input-side
        // runners (bridges + any union) carry the chain head's input bytes
        // (bytes_received); output-side runners (bridges + any split/fork) carry
        // the chain tail's output bytes (bytes_sent). The op runners themselves
        // ignore the attribution. For a single-op chain (the common case) head
        // == tail. The bridges read this via their RuntimeContext.
        if (!runner_indexes.empty()) {
            const auto head_id = dag.runner_id_at(runner_indexes.front());
            const auto tail_id = dag.runner_id_at(runner_indexes.back());
            for (std::size_t i = 0; i < runner_indexes.front(); ++i) {
                dag.set_runner_attributed_op_id(i, head_id);
            }
            for (std::size_t i = runner_indexes.back() + 1; i < dag.runners().size(); ++i) {
                dag.set_runner_attributed_op_id(i, tail_id);
            }
        }

        // Build a RunnerContext so make_subtask_job_config can wire
        // the state backend, restore directory, checkpoint-ack
        // callback, and cancel token onto the JobConfig. Without this
        // the chain task ran with no state backend - operators that
        // checked has_state_backend() (e.g. TumblingWindowOperator's
        // persistent ctor path) silently fell back to the in-memory
        // store, breaking per-record durability assumptions.
        clink::cluster::RunnerContext rctx{
            .in_bridges = in_bridges,
            .output_groups = resolved_groups,
            .chain = chain,
            .checkpoint_dir = checkpoint_dir,
            .restore_from_dir = restore_from_dir,
            .restore_from_checkpoint_id = restore_from_checkpoint_id,
            // 2PC sinks record executed commits here (see the deploy-path
            // RunnerContext above for the contract).
            .commit_receipt_dir =
                checkpoint_dir.empty()
                    ? std::string{}
                    : clink::cluster::commit_receipt_dir_for(checkpoint_dir, job_id).string(),
            .run_checkpoint_floor = run_checkpoint_floor,
            .generation = generation,
            .restore_from_generation = restore_from_generation,
            .capture_dir = capture_dir,
            .capture_records = capture_records,
            .state_backend_uri = state_backend_uri,
            // Host-captured logger + metrics (this is the clink_node TU), carried
            // across the dlopen boundary by data. See RunnerContext::logger.
            .logger = clink::logging::host_logger(),
            .metrics = &clink::MetricsRegistry::global(),
            // See above: the plugin .so's own default_instance() holds only
            // its built-ins under RTLD_LOCAL (F39).
            .side_output_attachers = job_soar,
            .unaligned_checkpoints = unaligned_ckpt,
            .adaptive_barrier_mode = adaptive_barrier_mode,
            .expected_state_versions_packed = expected_state_versions_packed,
            .restore_from_subtask_idx = task.restore_from_subtask_idx == kRestoreFromSelf
                                            ? std::numeric_limits<std::uint32_t>::max()
                                            : task.restore_from_subtask_idx,
            .restore_from_parent_count =
                task.restore_from_parent_count == 0 ? 1 : task.restore_from_parent_count,
            .restore_key_group_filter = {},
            .allow_unrestored_state = allow_unrestored_state,
            .report_restore = await_restore_verdict
                                  ? make_restore_reporter_(job_id, task.role, task.subtask_idx)
                                  : std::function<void(const clink::RestoreReport&)>{},
            .restore_succession =
                succession_for(task, chain.subtask_idx_in_op, generation, restore_from_generation),
            // Wire the checkpoint-ack callback so chained subtasks report
            // SubtaskCheckpointed to the coordinator, keyed by the GLOBAL
            // task.subtask_idx (what the coordinator tracks in task_records). The
            // single-op path below does this; without it here, any job
            // with a chained operator never completes a periodic
            // checkpoint - every chained subtask's ack slot stays
            // pending, so latest_completed_checkpoint_id never advances
            // (which in turn blocks rescale and distributed recovery).
            .on_checkpoint_ack =
                [this, job_id, role = task.role, sub = task.subtask_idx](
                    std::uint64_t ckpt_id, bool ok, std::string error) {
                    SubtaskCheckpointedMsg m;
                    m.job_id = job_id;
                    m.checkpoint_id = ckpt_id;
                    m.role = role;
                    m.subtask_idx = sub;
                    m.ok = ok;
                    m.error = std::move(error);
                    // Recorded where the ack is sent; see the single-op path.
                    if (protocol_trace::enabled()) {
                        protocol_trace::Event("SubtaskAck")
                            .u("job", job_id)
                            .u("sub", sub)
                            .u("ckpt", ckpt_id)
                            .b("ok", ok)
                            .emit();
                    }
                    send_frame_(encode_frame(MessageKind::SubtaskCheckpointed, m));
                },
            // Checkpoint-retention registration, exactly as the single-op
            // path wires it. This was MISSING here, and the omission is
            // followups item 77a: every chain task's snapshot directory
            // was never purged - the SQL pipelines' interior operators all
            // run as chains, so five campaigns' state trees quietly held
            // every checkpoint since 1, and QUAL-09's bounded state volume
            // turned that into ENOSPC and a restart crashloop in 40
            // minutes.
            .register_checkpoint_backend =
                [this, job_id, sub = task.subtask_idx](std::shared_ptr<StateBackend> backend) {
                    std::lock_guard lock(mu_);
                    per_job_backends_[job_id][sub] = std::move(backend);
                },
            .runner_role = task.role,
            .runner_job_id = job_id,
        };
        rctx.cancel_token = subtask_cancel_token;
        // A fused source takes its barriers from the worker as a single-op
        // source does; the Deploy held every trigger since for it.
        if (chain.fused_source.has_value()) {
            register_source_injectors_(
                job_id, task.subtask_idx, held_triggers, dag.source_injectors());
        }
        auto cfg = clink::plugin::detail::make_subtask_job_config(
            rctx,
            clink::plugin::detail::hosted_operator_ids(dag),
            clink::plugin::detail::operator_aliases_of(dag));
        LocalExecutor exec(std::move(dag), std::move(cfg));
        // Constructed after exec so reverse destruction retires the commit
        // dispatch gate - draining any in-flight CommitCheckpoint/
        // AbortCheckpoint dispatch into the fused endpoints - before the
        // executor and the StateBackend it owns are destroyed, on every exit
        // path including a throw from run().
        CommitDispatchRetirer commit_retirer(dispatch_gate);
        clink::plugin::detail::run_subtask_to_completion(exec, rctx.cancel_token);
        // Drop this subtask's fused-source commit/abort callbacks now the runner
        // has exited; a late CommitCheckpoint/AbortCheckpoint then finds none
        // registered (mirrors the SubtaskRunner path's cleanup above).
        {
            std::lock_guard lock(mu_);
            if (auto it = per_job_committers_.find(job_id); it != per_job_committers_.end()) {
                it->second.erase(task.subtask_idx);
                if (it->second.empty()) {
                    per_job_committers_.erase(it);
                }
            }
            if (auto it = per_job_aborters_.find(job_id); it != per_job_aborters_.end()) {
                it->second.erase(task.subtask_idx);
                if (it->second.empty()) {
                    per_job_aborters_.erase(it);
                }
            }
            // Drop the retention backend handle too (mirrors the single-op
            // path): a late CommitCheckpoint must not purge through a
            // backend whose task has exited, and the map must not grow
            // across the restarts a long campaign accumulates.
            if (auto it = per_job_backends_.find(job_id); it != per_job_backends_.end()) {
                it->second.erase(task.subtask_idx);
                if (it->second.empty()) {
                    per_job_backends_.erase(it);
                }
            }
        }
        return;
    }

    // The built-in dispatch arms run under the token registered above: it
    // cancels their executor, and decides whether an operator exception is a
    // genuine failure or the legitimate teardown throw of a cancelled subtask.

    // They hold no state, but the coordinator waits for every subtask's report
    // before its verdict, and they wait for the verdict like the rest, so no
    // record flows before it.
    if (await_restore_verdict) {
        clink::RestoreReport empty;
        empty.restored.emplace();
        make_restore_reporter_(job_id, task.role, task.subtask_idx)(empty);
    }

    if (op.kind == OperatorKind::Source) {
        const auto* fac = reg.find_source(op.type, op.out_channel);
        if (fac == nullptr) {
            throw std::runtime_error("generic subtask: source factory not found for '" + op.type +
                                     "'");
        }
        if (resolved_groups.empty()) {
            throw std::runtime_error("generic subtask: source has no resolved peers");
        }
        auto raw = fac->build(ctx);
        if (op.out_channel == kChannelInt64) {
            auto src = std::static_pointer_cast<Source<std::int64_t>>(raw);
            run_source_dispatch<std::int64_t>(src,
                                              resolved_groups,
                                              int64_codec(),
                                              chain.output_routing,
                                              chain.output_selector_fn,
                                              subtask_cancel_token);
        } else if (op.out_channel == kChannelString) {
            auto src = std::static_pointer_cast<Source<std::string>>(raw);
            run_source_dispatch<std::string>(src,
                                             resolved_groups,
                                             string_codec(),
                                             chain.output_routing,
                                             chain.output_selector_fn,
                                             subtask_cancel_token);
        } else {
            throw std::runtime_error("generic subtask: unsupported source out_channel '" +
                                     op.out_channel + "'");
        }
        return;
    }

    // Join kind: dispatched through RunnerRegistry::find_join above.
    // Reaching here with kind==Join + null runner means no registration
    // existed for (op.type, in1, in2, out) - either a typo or a
    // plugin failed to register. Surface a clear error.
    if (op.kind == OperatorKind::Join) {
        throw std::runtime_error(
            "generic subtask: unknown join op type '" + op.type +
            "' (no SubtaskRunner registered via RunnerRegistry::register_join)");
    }

    if (op.kind == OperatorKind::Sink) {
        const auto* fac = reg.find_sink(op.type, op.in_channel);
        if (fac == nullptr) {
            throw std::runtime_error("generic subtask: sink factory not found for '" + op.type +
                                     "'");
        }
        if (in_bridges.empty()) {
            throw std::runtime_error("generic subtask: sink has no input bridges");
        }
        auto raw = fac->build(ctx);
        // Same stable-identity stamp as the fused-sink path: a standalone
        // stateful sink (its own subtask) must not position-hash to an id
        // shared with sibling sinks. uid if set, else the unique spec id.
        const std::string sink_uid = op.uid.empty() ? op.id : op.uid;
        if (op.in_channel == kChannelInt64) {
            auto sink = std::static_pointer_cast<Sink<std::int64_t>>(raw);
            sink->set_uid(sink_uid);
            run_sink_dispatch<std::int64_t>(in_bridges, sink, subtask_cancel_token);
        } else if (op.in_channel == kChannelString) {
            auto sink = std::static_pointer_cast<Sink<std::string>>(raw);
            sink->set_uid(sink_uid);
            run_sink_dispatch<std::string>(in_bridges, sink, subtask_cancel_token);
        } else {
            throw std::runtime_error("generic subtask: unsupported sink in_channel '" +
                                     op.in_channel + "'");
        }
        return;
    }

    // OperatorKind::Operator - mid-chain transform.
    const auto* op_fac = reg.find_operator(op.type, op.in_channel, op.out_channel);
    if (op_fac == nullptr) {
        throw std::runtime_error("generic subtask: operator factory not found for '" + op.type +
                                 "' (in=" + channel_type_name(op.in_channel) +
                                 ", out=" + channel_type_name(op.out_channel) + ")");
    }
    if (in_bridges.empty()) {
        throw std::runtime_error("generic subtask: operator has no input bridges");
    }
    if (resolved_groups.empty()) {
        throw std::runtime_error("generic subtask: operator has no resolved output peers");
    }
    auto raw = op_fac->build(ctx);

    // 2x2 channel-type matrix. Adding a new ChannelType means adding
    // arms here (and to run_source_dispatch / run_sink_dispatch).
    if (op.in_channel == std::string{clink::cluster::kChannelInt64} &&
        op.out_channel == std::string{clink::cluster::kChannelInt64}) {
        auto op_typed = std::static_pointer_cast<Operator<std::int64_t, std::int64_t>>(raw);
        run_operator_dispatch<std::int64_t, std::int64_t>(in_bridges,
                                                          op_typed,
                                                          resolved_groups,
                                                          int64_codec(),
                                                          chain.output_routing,
                                                          chain.output_selector_fn,
                                                          subtask_cancel_token);
    } else if (op.in_channel == std::string{clink::cluster::kChannelString} &&
               op.out_channel == std::string{clink::cluster::kChannelString}) {
        auto op_typed = std::static_pointer_cast<Operator<std::string, std::string>>(raw);
        run_operator_dispatch<std::string, std::string>(in_bridges,
                                                        op_typed,
                                                        resolved_groups,
                                                        string_codec(),
                                                        chain.output_routing,
                                                        chain.output_selector_fn,
                                                        subtask_cancel_token);
    } else if (op.in_channel == std::string{clink::cluster::kChannelInt64} &&
               op.out_channel == std::string{clink::cluster::kChannelString}) {
        auto op_typed = std::static_pointer_cast<Operator<std::int64_t, std::string>>(raw);
        run_operator_dispatch<std::int64_t, std::string>(in_bridges,
                                                         op_typed,
                                                         resolved_groups,
                                                         string_codec(),
                                                         chain.output_routing,
                                                         chain.output_selector_fn,
                                                         subtask_cancel_token);
    } else if (op.in_channel == std::string{clink::cluster::kChannelString} &&
               op.out_channel == std::string{clink::cluster::kChannelInt64}) {
        auto op_typed = std::static_pointer_cast<Operator<std::string, std::int64_t>>(raw);
        run_operator_dispatch<std::string, std::int64_t>(in_bridges,
                                                         op_typed,
                                                         resolved_groups,
                                                         int64_codec(),
                                                         chain.output_routing,
                                                         chain.output_selector_fn,
                                                         subtask_cancel_token);
    } else {
        throw std::runtime_error("generic subtask: unsupported (in,out) channel pair");
    }
}

bool Worker::send_frame_(const std::vector<std::byte>& frame) {
    std::lock_guard lock(send_mu_);
    if (!conn_)
        return false;
    return conn_->send_all(frame.data(), frame.size());
}

bool Worker::await_all_tasks(std::chrono::milliseconds timeout) {
    std::unique_lock lock(mu_);
    return cv_.wait_for(lock, timeout, [this] {
        return cancelled_.load(std::memory_order_acquire) || (deployed_ && in_flight_tasks_ == 0);
    });
}

void Worker::stop() {
    stop_.store(true, std::memory_order_release);
    {
        std::lock_guard lock(mu_);
        for (auto& [_, pt] : pending_) {
            pt->cancelled = true;
            pt->cv.notify_all();
        }
        // And every subtask waiting for a restore verdict that cannot come.
        for (auto& [_, verdict] : restore_verdicts_) {
            if (verdict) {
                verdict->cancelled = true;
            }
        }
        restore_verdict_cv_.notify_all();
        // Wind down every RUNNING subtask, not just the ones still waiting
        // to start.
        //
        // stop_ is not enough. A running subtask's LocalExecutor watches
        // JobConfig::external_cancel_token - this token - and nothing
        // else; it has no view of the Worker at all. So stop() used to set
        // a flag no runner was looking at and then block forever in the
        // join below, for any job whose source had not finished on its
        // own. An unbounded source never does.
        //
        // That made SIGTERM work on an idle worker and hang on a busy one,
        // which is the wrong way round: a container runtime waits out its
        // grace period and then SIGKILLs, so the case where a clean
        // shutdown was worth something is exactly the case that did not
        // get one. The idle-worker test passed throughout.
        //
        // Same flip CancelJob performs. Cancelling on shutdown is correct
        // rather than merely expedient: the subtasks are going away with
        // the process either way, and a cancelled subtask runs its normal
        // teardown - sinks abort their pending transactions instead of
        // leaving them dangling for recovery to resolve.
        for (auto& [job_id, per_subtask] : per_job_cancel_tokens_) {
            for (auto& [subtask_idx, token] : per_subtask) {
                if (token) {
                    token->store(true, std::memory_order_release);
                }
            }
        }
        // Same for the rebind pump relays: their jthreads join at map
        // destruction, which blocks forever unless the relays are woken.
        std::vector<JobId> pump_jobs;
        pump_jobs.reserve(per_job_rebind_pumps_.size());
        for (const auto& [job_id, _] : per_job_rebind_pumps_) {
            pump_jobs.push_back(job_id);
        }
        for (const auto job_id : pump_jobs) {
            cancel_rebind_pumps_locked_(job_id);
        }
        cv_.notify_all();
    }
    // Wake any source blocked in the EOS final-checkpoint waits (their
    // predicates check stop_) so the runner threads can be joined promptly.
    // Brief final_ckpt_mu_ acquire serialises against a mid-predicate waiter
    // (stop_ lives outside the mutex), closing the lost-wakeup window.
    {
        std::lock_guard<std::mutex> wake(final_ckpt_mu_);
    }
    final_ckpt_cv_.notify_all();
    // And the heartbeat thread out of the wait between beats, the same way.
    {
        std::lock_guard<std::mutex> wake(heartbeat_mu_);
    }
    heartbeat_cv_.notify_all();
    if (conn_) {
        conn_->shutdown_read();
    }
    if (reader_.joinable()) {
        reader_.join();
    }
    if (heartbeat_.joinable()) {
        heartbeat_.join();
    }
    {
        std::lock_guard lock(commit_dispatch_mu_);
        commit_dispatch_stop_ = true;
    }
    commit_dispatch_cv_.notify_all();
    if (commit_dispatch_.joinable()) {
        // Unbounded for the same reason as the joins above: an in-flight
        // commit callback is touching this Worker's members (gates,
        // backends); detaching it trades a loud hang for a use-after-free.
        commit_dispatch_.join();
    }
    // These joins are unbounded on purpose: once cancellation has been
    // signalled, a subtask that still will not exit is a bug in that
    // operator, and cutting the join short would detach a thread that is
    // still touching this Worker's members while it is being destroyed.
    // A hang here is a loud symptom with a stack to look at; a use-after-
    // free is neither.
    //
    // The one case cancellation cannot reach is a role registered through
    // register_role, which receives no cancel token - there is no way to
    // interrupt an arbitrary callback. That path is the in-process test
    // API, not how clink_node runs work.
    //
    // The joins stay unbounded, for the reason above. They must not stay
    // SILENT, though, and that is the part that bit: a worker wedged here
    // never re-registers, so the coordinator recovers its job, finds no
    // workers, parks it for capacity and waits for a registration that
    // will never arrive. QUAL-04's rig reproduced it three times, and the
    // last line any worker logged was "control session ended" - after
    // which the cluster showed three healthy containers, no workers, and
    // no job. A hang is only "a loud symptom with a stack to look at" if
    // something says it is hanging.
    drain_started_unix_.store(std::chrono::duration_cast<std::chrono::seconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count(),
                              std::memory_order_release);
    std::size_t outstanding = 0;
    for (const auto& t : task_threads_) {
        if (t.thread.joinable() && !t.done->load(std::memory_order_acquire)) {
            ++outstanding;
        }
    }
    draining_subtasks_.store(outstanding, std::memory_order_release);
    const auto drain_start = std::chrono::steady_clock::now();
    for (auto& t : task_threads_) {
        if (!t.thread.joinable()) {
            continue;
        }
        // Wait in slices so a subtask that will not exit is reported
        // repeatedly, with its identity, rather than swallowed. join()
        // below then returns immediately.
        while (!t.done->load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::seconds{5});
            if (t.done->load(std::memory_order_acquire)) {
                break;
            }
            const auto held = std::chrono::duration_cast<std::chrono::seconds>(
                                  std::chrono::steady_clock::now() - drain_start)
                                  .count();
            log::warn("worker.drain",
                      "still draining after " + std::to_string(held) +
                          "s: job_id=" + std::to_string(t.job_id) + " " + t.role + "[" +
                          std::to_string(t.subtask_idx) +
                          "] has not exited. This worker will not re-register until it "
                          "does, so its slots stay unavailable and any job needing them "
                          "cannot be placed.");
        }
        t.thread.join();
        if (draining_subtasks_.load(std::memory_order_acquire) > 0) {
            draining_subtasks_.fetch_sub(1, std::memory_order_acq_rel);
        }
    }
    draining_subtasks_.store(0, std::memory_order_release);
    drain_started_unix_.store(0, std::memory_order_release);
    task_threads_.clear();
    conn_.reset();
}

std::size_t Worker::retained_task_thread_count() const {
    std::lock_guard lock(mu_);
    return task_threads_.size();
}

std::size_t Worker::registration_count(JobId job_id) const {
    std::lock_guard lock(mu_);
    std::size_t n = 0;
    if (auto it = per_job_drain_callbacks_.find(job_id); it != per_job_drain_callbacks_.end()) {
        for (const auto& [_, v] : it->second)
            n += v.size();
    }
    if (auto it = per_job_arm_callbacks_.find(job_id); it != per_job_arm_callbacks_.end()) {
        for (const auto& [_, v] : it->second)
            n += v.size();
    }
    if (auto it = per_job_group_cutovers_.find(job_id); it != per_job_group_cutovers_.end()) {
        for (const auto& [_, v] : it->second)
            n += v.size();
    }
    if (auto it = per_job_rebinds_.find(job_id); it != per_job_rebinds_.end()) {
        for (const auto& [_, v] : it->second)
            n += v.size();
    }
    if (auto it = held_source_triggers_.find(job_id); it != held_source_triggers_.end()) {
        n += it->second.size();
    }
    return n;
}

void Worker::release_held_source_triggers_locked_(JobId job_id,
                                                  std::uint32_t sub,
                                                  const std::shared_ptr<HeldSourceTriggers>& held) {
    auto job_it = held_source_triggers_.find(job_id);
    if (job_it == held_source_triggers_.end()) {
        return;
    }
    if (auto it = job_it->second.find(sub); it != job_it->second.end() && it->second == held) {
        job_it->second.erase(it);
    }
    if (job_it->second.empty()) {
        held_source_triggers_.erase(job_it);
    }
}

void Worker::reap_finished_task_threads_locked_() {
    auto it = task_threads_.begin();
    while (it != task_threads_.end()) {
        if (it->done->load(std::memory_order_acquire)) {
            if (it->thread.joinable()) {
                it->thread.join();  // already exited: returns immediately
            }
            it = task_threads_.erase(it);
        } else {
            ++it;
        }
    }
}

std::optional<Worker::JobStateExport> Worker::export_job_state_arrow(JobId job_id) const {
    // Copy the backend handles out under the lock, export outside it: a
    // backend export takes the backend's own locks and can be slow (a
    // RocksDB iteration), and must not block deploys or heartbeats.
    std::vector<std::shared_ptr<StateBackend>> backends;
    {
        std::lock_guard lock(mu_);
        auto it = per_job_backends_.find(job_id);
        if (it == per_job_backends_.end() || it->second.empty()) {
            return std::nullopt;
        }
        backends.reserve(it->second.size());
        for (const auto& [subtask, backend] : it->second) {
            if (backend) {
                backends.push_back(backend);
            }
        }
    }
    if (backends.empty()) {
        return std::nullopt;
    }
    JobStateExport out;
    std::vector<std::vector<std::byte>> parts;
    parts.reserve(backends.size());
    for (const auto& backend : backends) {
        try {
            parts.push_back(backend->export_arrow_snapshot());
        } catch (const std::exception&) {
            // A backend without a complete live view (disaggregated hot
            // tier) refuses; report it rather than silently omitting.
            ++out.skipped_subtasks;
        }
    }
    out.bytes = InMemoryStateBackend::merge_snapshot_bytes(parts);
    return out;
}

WorkerSnapshot Worker::snapshot_worker() const {
    WorkerSnapshot s;
    s.worker_id = worker_id_;
    s.data_host = data_host_;
    s.slot_capacity = cfg_.slot_count;
    s.coordinator_host = coordinator_host_;
    s.coordinator_port = coordinator_port_;
    std::lock_guard lock(mu_);
    s.slots_in_use = static_cast<std::uint32_t>(in_flight_tasks_);
    s.active_subtasks = in_flight_tasks_;
    return s;
}

std::vector<SubtaskRecord> Worker::snapshot_subtasks() const {
    std::vector<SubtaskRecord> out;
    std::lock_guard lock(mu_);
    out.reserve(pending_.size());
    for (const auto& [key, pt] : pending_) {
        SubtaskRecord r;
        r.job_id = std::get<0>(key);
        r.role = std::get<1>(key);
        r.subtask_idx = std::get<2>(key);
        // ready=true means PeerUpdate arrived and the runner is on
        // its way; pre-PeerUpdate the slot is "pending". cancelled
        // wins over both because the runner never actually starts.
        if (pt->cancelled) {
            r.status = "cancelled";
        } else if (pt->ready) {
            r.status = "ready";
        } else {
            r.status = "pending";
        }
        out.push_back(std::move(r));
    }
    return out;
}

}  // namespace clink::cluster
