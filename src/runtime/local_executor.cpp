#include "clink/runtime/local_executor.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <utility>
#if defined(CLINK_HAS_STACKTRACE)
#include <stacktrace>
#endif

#include "clink/metrics/checkpoint_metrics.hpp"
#include "clink/metrics/metrics_registry.hpp"
#include "clink/metrics/operator_metrics.hpp"
#include "clink/runtime/cpu_affinity.hpp"
#include "clink/runtime/dead_letter.hpp"
#include "clink/state/state_migration_on_restore.hpp"

namespace clink {

namespace {

// The stop token of the helper thread this is read on. The two helper loops
// are member functions declared in a header the plugin ABI fingerprint
// hashes, so each thread leaves its token here as it starts instead of taking
// it as an argument.
thread_local std::stop_token t_helper_stop;

// The pause between a helper loop's passes: `interval`, or less when the
// thread is asked to stop first, and false once it has been asked.
// await_termination() asks, so the end of a job does not wait out a pause.
[[nodiscard]] bool helper_pause(std::chrono::milliseconds interval) {
    std::mutex mu;
    std::condition_variable_any cv;
    std::unique_lock lock(mu);
    (void)cv.wait_for(lock, t_helper_stop, interval, [] { return false; });
    return !t_helper_stop.stop_requested();
}

}  // namespace

LocalExecutor::LocalExecutor(Dag dag, JobConfig config)
    : dag_(std::move(dag)), config_(std::move(config)) {
    // A Dag declared to run where no checkpoint completes may hold sinks that
    // must own their chain's checkpoint side by side (Dag::add_sink); with an
    // acknowledgement callback a checkpoint could complete before such a sink
    // had written what preceded its barrier.
    if (!dag_.checkpoints_can_complete() && config_.on_checkpoint_ack) {
        throw std::logic_error(
            "LocalExecutor: the Dag was declared to run where no checkpoint completes "
            "(Dag::run_without_checkpoint_completion), which lets sinks that must own their "
            "chain's checkpoint share a chain, but the JobConfig sets on_checkpoint_ack, so a "
            "checkpoint could complete before such a sink had written what preceded its "
            "barrier. Build the Dag without the declaration, with each such sink alone on its "
            "chain.");
    }
    // Parallel stages take no part in a checkpoint (Dag::has_parallel_stages):
    // with an acknowledgement callback their checkpoints would never complete,
    // or a completion rule counting the other runners' acknowledgements would
    // declare one complete over state nothing captured.
    if (dag_.has_parallel_stages() && config_.on_checkpoint_ack) {
        throw std::logic_error(
            "LocalExecutor: the Dag has parallel stages (add_parallel_operator, "
            "add_parallel_sink or fork_parallel; LocalSubmitter builds them for an operator "
            "whose parallelism is above 1), whose subtasks take no part in a checkpoint: they "
            "neither snapshot their state nor acknowledge, so no checkpoint can cover them, but "
            "the JobConfig sets on_checkpoint_ack. Run the Dag without an acknowledgement "
            "callback, where each sink commits at the end of the input, or run the job on a "
            "cluster or the embedded engine, which plan each parallel subtask as a task of its "
            "own and complete its checkpoints.");
    }
    if (config_.memory_budget && config_.memory_limit_bytes != 0)
        throw std::invalid_argument("set memory_budget or memory_limit_bytes, not both");
    if (!config_.memory_budget) {
        auto limit = config_.memory_limit_bytes;
        if (limit == 0) {
            if (const auto* value = std::getenv("CLINK_EXECUTION_MEMORY_LIMIT_BYTES"))
                limit = parse_memory_limit_bytes(value);
        }
        if (limit != 0 || !config_.operator_memory_limits.empty())
            config_.memory_budget = std::make_shared<MemoryBudget>(limit);
    }
}

LocalExecutor::~LocalExecutor() {
    cancel();
    // jthread destructors will join
}

void LocalExecutor::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return;
    }
    try {
        for (const auto& [id, limit] : config_.operator_memory_limits) {
            (void)limit;
            if (std::none_of(dag_.runners().begin(),
                             dag_.runners().end(),
                             [id](const auto& runner) { return runner.id == id; }))
                throw std::invalid_argument("operator memory limit names no runner: " +
                                            std::to_string(id.value()));
        }
        if (config_.memory_budget)
            dag_.set_memory_budget(config_.memory_budget);
        if (config_.memory_budget && config_.state_backend)
            config_.state_backend->set_memory_budget(config_.memory_budget);
        // The identities of the operators this subtask runs, which a backend
        // that writes canonical snapshots records beside their rows.
        if (config_.state_backend) {
            OperatorIdentities identities;
            for (const auto& runner : dag_.runners()) {
                if (!runner.spec_uid.empty() || !runner.spec_node_id.empty()) {
                    identities[runner.id] = OperatorIdentity{runner.spec_uid, runner.spec_node_id};
                }
            }
            config_.state_backend->set_operator_identities(identities);
        }
        // Restore state from snapshot before any operator starts processing.
        bool restored_legacy = false;
        if (config_.state_backend && config_.restore_from.has_value()) {
            // FOUND-3: hand the backend the relocated savepoint dir (if any) so it
            // can rebase cp-dir references that embed a capture-time absolute path.
            if (!config_.restore_base.empty()) {
                config_.state_backend->set_restore_base(config_.restore_base);
            }
            // Timed: clink_ckpt_restore_ns is how long a job is dark after a
            // fault, and it grows with state size - the number a large-state
            // campaign has to calibrate its recovery deadlines from, rather
            // than guess. The metric, its registration and a Grafana panel
            // all existed already; nothing ever called restore_observe(), so
            // the panel plotted an always-empty series.
            //
            // The window covers the migration too, deliberately: what matters
            // to a recovery deadline is when the job can run again, not when
            // the backend's own read finished.
            const auto restore_started = std::chrono::steady_clock::now();
            // A subtask restoring its own snapshot under the layout it was
            // written with takes back every keyed entry it wrote. Its snapshot
            // holds no other subtask's keyed rows (peers contribute operator
            // rows only), so there is nothing for the filter to share out, and
            // an entry is this subtask's whatever key group its stored key
            // hashes to. That group is the hash of the state's own key bytes,
            // which is not always the group the record was routed by: a window
            // operator keys an entry by (window start, key), so the entry's
            // group sits a window-dependent offset from its key's, and
            // narrowing to the subtask's range dropped open windows on a plain
            // restart. Only a rescale, which hands a subtask a parent's
            // snapshot to keep its share of, narrows.
            const KeyGroupRange keyed_state_filter = config_.restore_keeps_key_groups
                                                         ? KeyGroupRange{}
                                                         : config_.restore_key_group_filter;
            config_.state_backend->restore(*config_.restore_from, keyed_state_filter);
            restored_legacy =
                config_.state_backend->operator_id_scheme() == OperatorIdScheme::Legacy;
            // State an older build wrote under the operator ids it derived moves
            // to the ids this build derives, version stamps with it, before the
            // migration below reads the stamps or any operator reads its state.
            // The aliases are the caller's and every runner's own; the remap runs
            // even with none to move, because it records that the backend's state
            // is now in this build's scheme.
            OperatorIdAliases aliases = config_.operator_id_aliases;
            for (const auto& runner : dag_.runners()) {
                for (const auto legacy : runner.legacy_uid_ids) {
                    aliases.push_back(OperatorIdAlias{legacy, runner.id});
                }
                for (const auto legacy : runner.legacy_position_ids) {
                    aliases.push_back(OperatorIdAlias{legacy, runner.id});
                }
            }
            config_.state_backend->remap_operator_ids(aliases, kCurrentOperatorIdScheme);
            // State schema evolution: migrate the restored state up to the
            // versions the live job expects, before any operator reads it.
            // has_path-gated; throws on a missing path (the pre-deploy
            // checker should have caught it, but the HA auto-restart path
            // can restore without that gate, so this is the last line of
            // defence against silently reading stale-schema bytes).
            if (config_.expected_state_versions.has_value()) {
                migrate_restored_state(*config_.state_backend, *config_.expected_state_versions);
            }
            clink::metrics::ckpt::restore_observe(
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                               std::chrono::steady_clock::now() - restore_started)
                                               .count()));
        } else if (config_.state_backend && config_.expected_state_versions.has_value()) {
            // Fresh start (no restore): stamp the expected versions so the
            // snapshots this job produces record them, enabling a future
            // restore to compare and migrate.
            config_.state_backend->set_state_versions(*config_.expected_state_versions);
        }
        // The restore verdict: report what this subtask holds and wait for the
        // coordinator's word, before any operator runs (JobConfig::on_restored).
        if (config_.on_restored) {
            RestoreReport report;
            for (const auto& runner : dag_.runners()) {
                report.hosted.push_back(runner.id);
                report.claimed.insert(report.claimed.end(),
                                      runner.legacy_uid_ids.begin(),
                                      runner.legacy_uid_ids.end());
                report.claimed.insert(report.claimed.end(),
                                      runner.legacy_position_ids.begin(),
                                      runner.legacy_position_ids.end());
            }
            if (config_.state_backend) {
                report.restored = config_.state_backend->restored_operator_rows();
            } else {
                report.restored.emplace();
            }
            report.dropped = config_.restore_dropped_operator_rows;
            report.names = config_.restore_operator_names;
            report.restored_legacy = restored_legacy;
            config_.on_restored(report);
        }
    } catch (...) {
        running_.store(false, std::memory_order_release);
        throw;
    }
    register_metrics();

    threads_.reserve(dag_.runners().size());
    contexts_.reserve(dag_.runners().size());
    // Resolve the dead-letter queue every subtask reports poison records to. When
    // the job did not supply one, install the default (logs bad records over the
    // host logger) so they are visible with zero config. Owned by default_dlq_ so
    // it outlives the contexts that point at it.
    DeadLetterQueue* dlq = config_.dead_letter_queue;
    if (dlq == nullptr) {
        default_dlq_ = std::make_unique<LoggingDeadLetterQueue>(config_.logger);
        dlq = default_dlq_.get();
    }
    for (std::size_t i = 0; i < dag_.runners().size(); ++i) {
        const auto& runner = dag_.runners()[i];
        contexts_.push_back(std::make_unique<RuntimeContext>(
            runner.id, runner.name, config_.state_backend.get(), config_.metrics));
        {
            std::vector<OperatorId> legacy = runner.legacy_uid_ids;
            legacy.insert(
                legacy.end(), runner.legacy_position_ids.begin(), runner.legacy_position_ids.end());
            contexts_.back()->set_legacy_operator_ids(std::move(legacy));
        }
        auto operator_budget = config_.memory_budget;
        if (auto limit = config_.operator_memory_limits.find(runner.id);
            limit != config_.operator_memory_limits.end()) {
            operator_budget =
                std::make_shared<MemoryBudget>(limit->second, runner.name, config_.memory_budget);
        }
        contexts_.back()->set_memory_budget(std::move(operator_budget));
        contexts_.back()->set_side_output_channels(dag_.side_channels_for(i));
        // Network-bridge byte attribution: a bridge's bytes belong to its
        // chain's primary operator, not the bridge's own (internal) op id.
        contexts_.back()->set_attributed_op_id(runner.attributed_op_id);
        if (config_.on_checkpoint_ack) {
            contexts_.back()->set_checkpoint_ack(config_.on_checkpoint_ack);
        }
        // Bounded-source EOS final-checkpoint hooks (cluster path only). Only
        // the source runner invokes them at clean bounded EOS; copying onto
        // every context is harmless (no other runner calls them).
        if (config_.request_final_checkpoint) {
            contexts_.back()->set_request_final_checkpoint(config_.request_final_checkpoint);
        }
        if (config_.wait_final_committed) {
            contexts_.back()->set_wait_final_committed(config_.wait_final_committed);
        }
        contexts_.back()->set_unaligned_checkpoints(config_.unaligned_checkpoints);
        contexts_.back()->set_checkpointed(config_.checkpointed);
        contexts_.back()->set_adaptive_barrier_mode(config_.adaptive_barrier_mode);
        // Give operators the restore key-group range so timer restore can
        // route each timer to the subtask owning its key group on a rescale
        // (full range = same layout, keep all). See Operator::restore_timers.
        contexts_.back()->set_restore_key_group_range(
            config_.restore_keeps_key_groups ? KeyGroupRange{} : config_.restore_key_group_filter);
        // Stamp the per-operator mode override (if any)
        // so this operator's runner can stamp barriers passing
        // through with the override mode.
        if (auto it = config_.barrier_mode_overrides_by_operator.find(runner.id);
            it != config_.barrier_mode_overrides_by_operator.end()) {
            contexts_.back()->set_barrier_mode_override(it->second);
        }
        // Thread the shared drain-target signal so the
        // source runner can poll it and emit DrainMarker on rescale.
        // Null in non-cluster paths; the runner observes 0 and
        // produces normally.
        contexts_.back()->set_drain_target_signal(config_.drain_target);
        contexts_.back()->set_drain_at_checkpoint_signal(config_.drain_at_checkpoint);
        contexts_.back()->set_stop_requested_signal(config_.stop_requested);
        // Cancellation for operators that block or keep their own threads: the
        // same flags the runner's stop predicate reads.
        contexts_.back()->set_cancel_signal(CancelSignal{cancel_, config_.external_cancel_token});
        // Host-owned logger threaded across the plugin boundary by data (see
        // JobConfig::logger). Null in in-process / legacy paths, where the
        // operator log helpers fall back to the process LogBuffer.
        contexts_.back()->set_logger(config_.logger);
        // Ambient DLQ: a connector routes a poison record here instead of dropping
        // it silently. Same instance on every context (it is thread-safe).
        contexts_.back()->set_dead_letter_queue(dlq);
        // Record-capture flight recorder: arm runners whose registration
        // supplied an input codec (no-op for the rest).
        if (!config_.capture_dir.empty()) {
            contexts_.back()->set_capture(
                config_.capture_dir, config_.capture_records, config_.capture_subtask_idx);
        }
        // Queryable-state identity (cluster path): lets operators bind
        // state slots under the (role, subtask) address clients query.
        if (!config_.runner_role.empty()) {
            contexts_.back()->set_runner_identity(config_.runner_role, config_.runner_subtask_idx);
        }
        // The job this runner belongs to, for the protocol trace's sink events.
        contexts_.back()->set_runner_job_id(config_.runner_job_id);
        // Commit receipts (2PC sinks): where executed commits are recorded
        // and the restore point receipts are judged against. Empty dir in
        // in-process / legacy paths keeps the feature off.
        if (!config_.commit_receipt_dir.empty()) {
            contexts_.back()->set_commit_receipts(config_.commit_receipt_dir,
                                                  config_.restore_from_checkpoint_id);
        }
        // The restore point reaches every task whether or not receipts are on:
        // sinks that keep their output across a restore decide on it, and a
        // savepoint restore can run with no checkpoint directory at all.
        contexts_.back()->set_restore_from_checkpoint_id(config_.restore_from_checkpoint_id);
        // The run's checkpoint-id floor, when the deploy carried one: receipts
        // and markers above it are this run's to read.
        if (config_.run_checkpoint_floor.has_value()) {
            contexts_.back()->set_run_checkpoint_floor(*config_.run_checkpoint_floor);
        }
        // Which previous subtasks' single-owner state (a 2PC sink's prepared
        // transactions) this task takes over; unset = only its own.
        if (config_.restore_succession.has_value()) {
            contexts_.back()->set_restore_succession(*config_.restore_succession);
        }
        auto* ctx_ptr = contexts_.back().get();
        auto run_fn = runner.run;
        auto op_name = runner.name;
        // Stop predicate ORs the internal cancel flag with the external
        // token from JobConfig (if set). The Worker wires that
        // token into CancelJob handling so a client-initiated cancel
        // can wind the executor down without a reference to it.
        auto ext_token = config_.external_cancel_token;
        auto stop_predicate = [this, ext_token] {
            if (cancel_->load(std::memory_order_acquire)) {
                return true;
            }
            return ext_token != nullptr && ext_token->load(std::memory_order_acquire);
        };
        // Per-operator core for the opt-in pinning path: round-robin the
        // operator threads over the available cores. Best-effort (no-op where
        // hard affinity is unavailable), so it never affects correctness.
        const unsigned core = static_cast<unsigned>(i);
        const bool pin = config_.pin_operator_threads;
        // Catch operator-thread exceptions so a single failing operator
        // doesn't terminate the process. The error is recorded; channels
        // get closed via the runner's cancel hook so downstream threads
        // can drain and exit cleanly.
        threads_.emplace_back(
            [this, run_fn, ctx_ptr, stop_predicate, op_name, core, pin](std::stop_token /*tok*/) {
                // Name the thread for diagnostics (top -H, perf, gdb) and pin it
                // when requested. Both are best-effort and never throw.
                set_current_thread_name(op_name);
                if (pin) {
                    pin_current_thread_to_core(core);
                }
                try {
                    MemoryBudgetScope memory_scope(ctx_ptr->memory_budget());
                    run_fn(*ctx_ptr, stop_predicate);
                } catch (const std::exception& e) {
                    std::string message = e.what();
#if defined(CLINK_HAS_STACKTRACE)
                    // Best-effort trace. This is the CAPTURE site (the runner
                    // thread, post-unwind), not the throw site, so it shows the
                    // runner -> operator call chain rather than the exact throw
                    // frame; still useful for correlating the failure.
                    message += "\n--- stack trace (capture site) ---\n";
                    message += std::to_string(std::stacktrace::current());
#endif
                    {
                        std::lock_guard lock(error_mu_);
                        const auto& ext = config_.external_cancel_token;
                        if (!(ext && ext->load(std::memory_order_acquire))) {
                            ++errors_before_cancel_;
                        }
                        operator_errors_.emplace_back(op_name, std::move(message));
                    }
                    // Wake every edge, including a producer blocked on an
                    // unrelated branch of this execution.
                    cancel();
                }
            });
    }
    // Spawn the metrics-poll thread once operator threads exist. If
    // there's no MetricsRegistry on this JobConfig (some legacy in-
    // process tests), skip - the loop would just be a no-op anyway.
    if (config_.metrics != nullptr) {
        metrics_thread_ = std::jthread([this](std::stop_token tok) {
            t_helper_stop = std::move(tok);
            metrics_poll_loop_();
        });
    }
    // Watch the external cancel token (if set) so that the operator
    // runners don't have to poll it directly. When the token flips,
    // call cancel() which closes every runner's channels; pop_for
    // wakes from close immediately. Without this watcher each runner
    // would need a short pop_for timeout (the old 1s fallback) just
    // to notice the token, which produced an idle wakeup storm.
    if (config_.external_cancel_token) {
        external_cancel_watch_thread_ = std::jthread([this](std::stop_token tok) {
            t_helper_stop = std::move(tok);
            external_cancel_watch_loop_();
        });
    }
}

void LocalExecutor::await_termination() {
    for (auto& t : threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    threads_.clear();
    contexts_.clear();
    // Operator threads done → flip running_ and ask the metrics-poll loop
    // and the external-cancel watcher to stop, which ends the pause either
    // is in, then join them. Without the request each join would wait out
    // what is left of a pause.
    running_.store(false, std::memory_order_release);
    metrics_thread_.request_stop();
    external_cancel_watch_thread_.request_stop();
    if (metrics_thread_.joinable()) {
        metrics_thread_.join();
    }
    if (external_cancel_watch_thread_.joinable()) {
        external_cancel_watch_thread_.join();
    }
    report_memory_metrics_();
}

void LocalExecutor::cancel() {
    cancel_->store(true, std::memory_order_release);
    for (const auto& runner : dag_.runners()) {
        if (runner.cancel) {
            runner.cancel();
        }
    }
}

void LocalExecutor::run() {
    start();
    await_termination();
}

bool LocalExecutor::is_bounded_job() const noexcept {
    switch (config_.execution_mode) {
        case JobConfig::ExecutionMode::Batch:
            return true;
        case JobConfig::ExecutionMode::Streaming:
            return false;
        case JobConfig::ExecutionMode::Auto:
            break;
    }
    return dag_.all_sources_bounded();
}

void LocalExecutor::run_to_completion() {
    // Guard: a job explicitly declared Batch must actually be bounded, or it
    // would block here forever. Auto/Streaming need no guard - Auto only claims
    // boundedness when the sources back it, and a Streaming caller is opting
    // into the continuous path knowingly. Catching the contradiction up front
    // turns "hangs silently" into a clear error at the call site.
    if (config_.execution_mode == JobConfig::ExecutionMode::Batch && !dag_.all_sources_bounded()) {
        throw std::logic_error(
            "LocalExecutor::run_to_completion: execution_mode is Batch but the job has an "
            "unbounded source (or no source); it would never reach end-of-input. Mark every "
            "source bounded (Source::is_bounded) or use the streaming run() path.");
    }
    start();
    await_termination();
}

Snapshot LocalExecutor::take_savepoint(CheckpointId id) {
    if (!config_.state_backend) {
        throw std::logic_error(
            "LocalExecutor::take_savepoint: no state backend configured on this job");
    }
    if (running()) {
        throw std::logic_error(
            "LocalExecutor::take_savepoint: job is still running; call after "
            "run_to_completion()/await_termination() so the captured state is final");
    }
    return config_.state_backend->snapshot(id);
}

void LocalExecutor::report_memory_metrics_() {
    if (!config_.metrics || !config_.memory_budget || dag_.runners().empty())
        return;
    const auto usage = config_.memory_budget->usage();
    const auto labels =
        "{root_op_id=\"" + std::to_string(dag_.runners().front().id.value()) + "\"}";
    const auto set = [&](const std::string& suffix, std::size_t value) {
        config_.metrics->gauge("clink_execution_memory_" + suffix + labels)
            .set(static_cast<std::int64_t>(std::min(value, static_cast<std::size_t>(INT64_MAX))));
    };
    set("used_bytes", usage.used);
    set("peak_bytes", usage.peak);
    set("limit_bytes", config_.memory_budget->limit());
    set("refused", usage.refused);
    for (std::size_t i = 0; i < usage.categories.size(); ++i)
        set(std::string(memory_category_name(static_cast<MemoryCategory>(i))) + "_bytes",
            usage.categories[i]);
}

void LocalExecutor::register_metrics() {
    if (config_.metrics == nullptr) {
        return;
    }
    report_memory_metrics_();
    for (const auto& runner : dag_.runners()) {
        const auto id = runner.id.value();
        // Touch the backpressure gauges so they exist before the runner starts;
        // the metrics-poll thread updates them in metrics_poll_loop_(). Keyed by
        // op_id (clink_op_input_depth{op_id="N"}) so the per-operator overlay
        // joins them uniformly with the other clink_op_* series.
        config_.metrics->gauge(metrics::op_metric_name("input_depth", id));
        config_.metrics->gauge(metrics::op_metric_name("input_capacity", id));
        config_.metrics->gauge(metrics::op_metric_name("input_depth_high_water", id));
        // Identity mapping so a metrics scraper can map this numeric op_id back
        // to a graph node. Only runners that carry a spec node id (user
        // operators built via apply_chain_identity) emit it; internal runners
        // (bridges, fork/split) and uid-only keyed stages do not (the coordinator maps
        // uid'd nodes by computing operator_id_from_uid directly).
        metrics::op::op_info_set(config_.metrics, id, runner.spec_node_id, runner.spec_uid);
    }
}

void LocalExecutor::metrics_poll_loop_() {
    using namespace std::chrono_literals;
    // Capture (id, depth_fn, capacity_fn) up front so we don't touch
    // dag_.runners() inside the loop (it's stable for the lifetime of
    // the executor, but the local snapshot keeps the loop tight).
    struct Probe {
        std::string depth_name;
        std::string capacity_name;
        std::string high_water_name;
        std::function<std::size_t()> depth;
        std::function<std::size_t()> capacity;
        std::int64_t high_water{0};
    };
    std::vector<Probe> probes;
    probes.reserve(dag_.runners().size());
    for (const auto& runner : dag_.runners()) {
        Probe p;
        // clink_op_input_depth{op_id="N"} (and _capacity / _high_water), keyed
        // like the rest of the per-operator series so the overlay joins them.
        p.depth_name = metrics::op_metric_name("input_depth", runner.id.value());
        p.capacity_name = metrics::op_metric_name("input_capacity", runner.id.value());
        p.high_water_name = metrics::op_metric_name("input_depth_high_water", runner.id.value());
        p.depth = runner.input_depth;
        p.capacity = runner.input_capacity;
        probes.push_back(std::move(p));
    }

    while (running_.load(std::memory_order_acquire) && !cancel_->load(std::memory_order_acquire)) {
        report_memory_metrics_();
        for (auto& p : probes) {
            const std::int64_t d = p.depth ? static_cast<std::int64_t>(p.depth()) : 0;
            const std::int64_t c = p.capacity ? static_cast<std::int64_t>(p.capacity()) : 0;
            config_.metrics->gauge(p.depth_name).set(d);
            config_.metrics->gauge(p.capacity_name).set(c);
            if (d > p.high_water) {
                p.high_water = d;
                config_.metrics->gauge(p.high_water_name).set(d);
            }
        }
        // 100ms is fine-grained enough to catch transient saturation
        // without flooding the registry. Real dashboards scrape every
        // 5-15s; this just makes sure the values are fresh between
        // scrapes.
        if (!helper_pause(100ms)) {
            return;
        }
    }
}

void LocalExecutor::external_cancel_watch_loop_() {
    using namespace std::chrono_literals;
    const auto& token = config_.external_cancel_token;
    while (running_.load(std::memory_order_acquire) && !cancel_->load(std::memory_order_acquire)) {
        if (token && token->load(std::memory_order_acquire)) {
            cancel();
            return;
        }
        // 100ms is enough to surface a token flip as cancellation
        // well within a human-perceivable response time; runners get
        // the channel-close wake immediately once cancel() fires.
        if (!helper_pause(100ms)) {
            return;
        }
    }
}

}  // namespace clink
