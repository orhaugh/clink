# Core test suite. Links clink::core only - no impl deps. If any
# core test pulls in a vendor header (clink/connectors/kafka_*.hpp,
# clink/state/rocksdb_state_backend.hpp, etc.) the build fails here,
# which is the point: it proves clink_core stands on its own.
#
# Per-impl test suites live under impls/<x>/tests/ and link only
# clink::core + clink::<x>.

add_executable(clink_core_tests
    test_sha256.cpp
    test_base64.cpp
    test_flat_map.cpp
    test_remote_read_backend.cpp
    test_state_parquet_export.cpp
    test_format_fixtures.cpp
    test_otlp_export.cpp
    test_coordination_store.cpp
    test_in_doubt_resolution.cpp
    test_incident_bundle.cpp
    test_incident_reconcile.cpp
    test_state_dataset.cpp
    test_state_location.cpp
    test_source_contract.cpp
    test_sink_contract.cpp
    test_window_state_codecs.cpp
    test_typed_state.cpp
    test_session_window_persistence.cpp
    test_evicting_window_persistence.cpp
    test_sliding_window_persistence.cpp
    test_trigger_persistence.cpp
    test_dag_construction.cpp
    test_batch_bounded_execution.cpp
    test_blocking_exchange.cpp
    test_batch_scheduler.cpp
    test_batch_bootstrap.cpp
    test_map_filter.cpp
    test_watermark_propagation.cpp
    test_watermark_strategy.cpp
    test_dag_fork.cpp
    test_chain_barrier_quiescence.cpp
    test_group_cutover.cpp
    test_source_armed_drain.cpp
    test_source_barrier_ready.cpp
    test_union_rebind.cpp
    test_checkpoint_ack_durability.cpp
    test_checkpoint_cut_consistency.cpp
    test_keyed_shuffle_cut.cpp
    test_periodic_checkpoint.cpp
    test_file_connector.cpp
    test_arrow_batcher.cpp
    test_arrow_fs_uri.cpp
    test_columnar_batcher.cpp
    test_columnar_nested.cpp
    test_row_columnar_batcher.cpp
    test_columnar_registration.cpp
    test_derived_codec.cpp
    test_state_fingerprint_gate.cpp
    test_columnar_parquet.cpp
    test_parquet_2pc_sink.cpp
    test_parquet_rolling_sink.cpp
    test_columnar_parquet_factories.cpp
    test_parquet_connector.cpp
    test_multi_object_parquet_source.cpp
    test_parquet_fs_2pc_sink.cpp
    test_polling_source.cpp
    test_file_2pc_sink.cpp
    test_committing_sink.cpp
    test_state_recovery.cpp
    test_keyed_state.cpp
    test_window_recovery.cpp
    test_dag_union.cpp
    test_dag_join.cpp
    test_join_recovery.cpp
    test_co_operator_unaligned.cpp
    test_fan_in_checkpoint_cut.cpp
    test_dag_self_join.cpp
    test_broadcast_state.cpp
    test_parallel_reduce.cpp
    test_keyed_aggregate_operator.cpp
    test_deadline_keyed_operator.cpp
    test_network_channel.cpp
    test_network_channel_credit.cpp
    test_state_schema_version.cpp
    test_check_savepoint_cli.cpp
    test_restore_compat_gate.cpp
    test_async_task.cpp
    test_async_lookup_operator.cpp
    test_async_pool_primitives.cpp
    test_io_uring_reactor.cpp
    test_io_uring_completion_executor.cpp
    test_http_pool_io_uring.cpp
    test_http_auth.cpp
    test_http_forward.cpp
    test_http_static_files.cpp
    test_pid_controller.cpp
    test_rescale_coordinator.cpp
    test_rescale_dispatch.cpp
    test_autoscaler.cpp
    test_refresh_scheduler.cpp
    test_operator_metrics.cpp
    test_state_metrics.cpp
    test_checkpoint_metrics.cpp
    test_alert_rules.cpp
    test_dashboard.cpp
    test_restore_key_group_drop.cpp
    test_shutdown_leaks.cpp
    test_client_conn_lifetime.cpp
    test_connector_metrics.cpp
    test_network_metrics.cpp
    test_orchestration_metrics.cpp
    test_async_metrics.cpp
    test_distributed_bridge.cpp
    test_cluster.cpp
    test_coordinator_fencing.cpp
    test_protocol_versioning.cpp
    test_row_layout_admission.cpp
    test_frame_robustness.cpp
    test_outbox.cpp
    test_plugin_cache.cpp
    test_cancel_teardown.cpp
    test_network_sink_cancel.cpp
    test_sink_chain_ownership.cpp
    test_commit_teardown_fence.cpp
    test_checkpoint_completion.cpp
    test_source_trigger_handoff.cpp
    test_protocol_trace.cpp
    test_checkpoint_retention_e2e.cpp
    test_restart_drain_readiness.cpp
    test_error_cancel_convergence.cpp
    test_fuzz_corpus.cpp
    test_config_lint.cpp
    test_ha_coordinator.cpp
    test_key_groups.cpp
    test_service_discovery.cpp
    test_worker_supervisor.cpp
    test_codec.cpp
    test_stream_element.cpp
    test_wire_protocol.cpp
    test_job_graph.cpp
    test_operator_ids.cpp
    test_operator_id_remap.cpp
    test_lineage.cpp
    test_openlineage_config.cpp
    test_job_planner.cpp
    test_operator_registry.cpp
    test_plugin_registry.cpp
    test_plugin_loader.cpp
    test_flat_map_operator.cpp
    test_key_by_operator.cpp
    test_tumbling_window_operator.cpp
    test_async_tumbling_window_operator.cpp
    test_async_sliding_window_operator.cpp
    test_async_session_window_operator.cpp
    test_gated_timer_fire.cpp
    test_async_keyed_process_function.cpp
    test_async_co_process_function.cpp
    test_watermark_assigner_operator.cpp
    test_allocator_info.cpp
    test_task_placement.cpp
    test_arrow_compute.cpp
    test_metrics_registry.cpp
    test_histogram.cpp
    test_disagg_metrics.cpp
    test_json.cpp
    test_sql_json_builder.cpp
    test_sink_record_rules.cpp
    test_dag_split.cpp
    test_sliding_window_operator.cpp
    test_sliding_window_scenario.cpp
    test_session_window_operator.cpp
    test_window_allowed_lateness.cpp
    test_window_triggers.cpp
    test_window_pane_info.cpp
    test_window_evictors.cpp
    test_subtask_emitter.cpp
    test_keyed_state_multitype.cpp
    test_runtime_context.cpp
    test_memory_budget.cpp
    test_dead_letter.cpp
    test_operator_lifecycle.cpp
    test_checkpoint_barrier.cpp
    test_adaptive_checkpoint_mode.cpp
    test_in_memory_state.cpp
    test_async_state_get.cpp
    test_async_execution_controller.cpp
    test_completion_executor.cpp
    test_get_many_async.cpp
    test_coalescing_backend.cpp
    test_async_operator_runner.cpp
    test_bounded_channel.cpp
    test_timer_service.cpp
    test_checkpoint_retention.cpp
    test_close_reason_alignment.cpp
    test_close_completes_alignment.cpp
    test_skipped_barrier_alignment.cpp
    test_cli_tls_args.cpp
    test_side_output.cpp
    test_real_connectors_factory.cpp
    test_file_backed_state.cpp
    test_snapshot_worker.cpp
    test_durable_file_write.cpp
    test_fault_injection.cpp
    test_checkpoint_integrity.cpp
    test_exactly_once_windows.cpp
    test_guarantee_gate.cpp
    test_connector_capability.cpp
    test_connector_availability.cpp
    test_columnar_filter.cpp
    test_columnar_string_filter.cpp
    test_columnar_sql_filter.cpp
    test_interned_name.cpp
    test_predicate_operand_exprs.cpp
    test_columnar_sql_project.cpp
    test_columnar_expr_program.cpp
    test_row_wire_batcher.cpp
    test_columnar_keyed_aggregate.cpp
    test_columnar_keyed_string_aggregate.cpp
    test_columnar_window_agg.cpp
    test_sharded_in_memory_state.cpp
    test_cpu_affinity.cpp
    test_key_group_partitioner.cpp
    test_sharded_keyed_stage.cpp
    test_state_backend_factory.cpp
    test_stream_env.cpp
    test_local_submitter.cpp
    test_inline_ops_e2e.cpp
    test_pipe_throughput_floor.cpp
    test_source_replay.cpp
    test_checkpoint_ack_ledger.cpp
    test_source_ack_hooks.cpp
    test_keyed_state_ttl.cpp
    test_keyed_state_ttl_depth.cpp
    test_typed_state_ttl.cpp
    test_expiry_compaction.cpp
    test_expiring_collection_state.cpp
    test_async_map_operator.cpp
    test_dag_iteration.cpp
    test_process_function.cpp
    test_cep.cpp
    test_cep_event_time_order.cpp
    test_cep_state_ttl.cpp
    test_state_processor.cpp
    test_harness_framework.cpp
    test_record_capture.cpp
    test_queryable_state.cpp
    test_changelog_state_backend.cpp
    test_operator_uid.cpp
    test_operator_uid_cluster.cpp
    test_queryable_state_cluster.cpp
    test_queryable_state_routing.cpp
    test_window_late_side_output.cpp
    test_watermark_idleness.cpp
    test_process_window_lateness.cpp
    test_process_window_persistence.cpp
    test_fluent_window_config.cpp
    test_fluent_state_durability.cpp
    test_fluent_side_outputs.cpp
    test_watermark_alignment.cpp
    test_throttle_map.cpp
    test_split_by_variant_operator.cpp
    test_json_predicate.cpp
    test_json_value_expr.cpp
    test_decimal.cpp
    test_logging.cpp
    test_system_metrics.cpp
)

target_link_libraries(clink_core_tests PRIVATE
    clink::core
    GTest::gtest_main
 clink::test_support)
# test_logging.cpp constructs the spdlog-backed sinks directly. spdlog is
# linked PRIVATE to clink_core (header-only) so its include path does not
# reach this test exe; add it here. Harmless for the test binary (it is not a
# plugin .so, so the per-.so registry hazard does not apply).
if(TARGET spdlog::spdlog_header_only)
    target_link_libraries(clink_core_tests PRIVATE spdlog::spdlog_header_only)
    # Force the pinned FetchContent spdlog ahead of any Homebrew copy on the
    # -isystem path (same fix as clink_core); otherwise a system spdlog +
    # external fmt v12 shadows it and leaves fmt symbols undefined at link.
    if(spdlog_SOURCE_DIR)
        target_include_directories(clink_core_tests BEFORE PRIVATE ${spdlog_SOURCE_DIR}/include)
    endif()
endif()
clink_set_warnings(clink_core_tests)

# ---------------------------------------------------------------------------
# Example plugin shared libraries for the plugin-loader tests.
#
# Built as real .dylib / .so against the clink public headers; the
# loader test dlopens them and verifies the registration path. The
# library has NO link to libclink - it only consumes the header-only
# parts and inline templates. The clink symbols it references (codec
# helpers, NetworkBridgeSource/Sink templates, registry classes)
# resolve to whatever's loaded in the host process at dlopen time, so
# we don't get duplicate-symbol diagnostics or ABI drift.
# ---------------------------------------------------------------------------
clink_add_job_module(clink_hello_plugin
    SOURCES plugin_examples/hello_plugin.cpp
    OUTPUT_NAME hello_plugin)

clink_add_job_module(clink_gateway_plugin
    SOURCES plugin_examples/gateway_plugin.cpp
    OUTPUT_NAME gateway_plugin)

# Deliberately incompatible plugins: one identity value doctored per variant,
# everything else genuine (see plugin_examples/mismatched_abi_plugin.cpp).
# They drive the loader's refusal paths against a REAL dlopen'd module - the
# pure-function gate tests cannot prove the symbols are read, the dlclose
# happens, or the register hook stays unrun.
foreach(_clink_mismatch fingerprint triple toolchain)
    string(TOUPPER "${_clink_mismatch}" _clink_mismatch_upper)
    clink_add_job_module(clink_mismatched_${_clink_mismatch}_plugin
        SOURCES plugin_examples/mismatched_abi_plugin.cpp
        OUTPUT_NAME mismatched_${_clink_mismatch}_plugin
        DEFINES CLINK_MISMATCH_${_clink_mismatch_upper}=1)
endforeach()

# A job whose operator throws a typed clink exception from plugin-compiled
# code; pins the cross-boundary catch-by-type contract (worker.cpp item 19).
clink_add_job_module(clink_integrity_throw_job
    SOURCES plugin_examples/integrity_throw_job.cpp
    OUTPUT_NAME integrity_throw_job)
# The same job throwing clink::state::RestoreRefused: a refused restore is as
# non-retryable as a damaged one.
clink_add_job_module(clink_restore_refused_throw_job
    SOURCES plugin_examples/integrity_throw_job.cpp
    OUTPUT_NAME restore_refused_throw_job
    DEFINES CLINK_THROW_RESTORE_REFUSED=1)

# Make the plugin's on-disk path available to the test as a
# preprocessor define. $<TARGET_FILE:...> resolves to the per-config
# build artifact location.
target_compile_definitions(clink_core_tests PRIVATE
    CLINK_HELLO_PLUGIN_PATH=\"$<TARGET_FILE:clink_hello_plugin>\"
    CLINK_MISMATCHED_FINGERPRINT_PLUGIN_PATH=\"$<TARGET_FILE:clink_mismatched_fingerprint_plugin>\"
    CLINK_MISMATCHED_TRIPLE_PLUGIN_PATH=\"$<TARGET_FILE:clink_mismatched_triple_plugin>\"
    CLINK_MISMATCHED_TOOLCHAIN_PLUGIN_PATH=\"$<TARGET_FILE:clink_mismatched_toolchain_plugin>\"
    CLINK_INTEGRITY_THROW_JOB_PATH=\"$<TARGET_FILE:clink_integrity_throw_job>\"
    CLINK_RESTORE_REFUSED_THROW_JOB_PATH=\"$<TARGET_FILE:clink_restore_refused_throw_job>\"
    CLINK_CLI_BINARY=\"$<TARGET_FILE:clink>\"
    CLINK_SCHEMA_EVO_JOB_PATH=\"$<TARGET_FILE:clink_schema_evo_test_job>\"
    # A job module that registers its own source on a built-in channel type
    # ahead of its fluent calls (test_plugin_loader.cpp).
    CLINK_CANCEL_TEST_JOB_PATH=\"$<TARGET_FILE:clink_cancel_test_job>\"
    # The protocol trace test invokes scripts/formal-check.sh --trace when asked.
    CLINK_SOURCE_DIR=\"${CMAKE_SOURCE_DIR}\"
    # Where the committed fuzz corpus lives. The replay test asserts this
    # resolves, because a moved path would leave it reporting green over
    # zero inputs - a regression corpus that quietly stopped running.
    CLINK_FUZZ_CORPUS_DIR=\"${CMAKE_SOURCE_DIR}/fuzz/corpus\"
    # Frozen-bytes compatibility fixtures (test_format_fixtures.cpp): files
    # written by one build that every later build must keep reading. Same
    # green-over-nothing concern as the corpus above: the tests fail when a
    # fixture is missing rather than skipping it.
    CLINK_FORMAT_FIXTURE_DIR=\"${CMAKE_CURRENT_SOURCE_DIR}/fixtures\"
    # The shipped Prometheus rules. Asserted against the metric constants so
    # a renamed metric fails here rather than silently disabling an alert.
    CLINK_ALERT_RULES_PATH=\"${CMAKE_SOURCE_DIR}/deploy/prometheus/clink-alerts.yaml\"
    # The shipped Grafana dashboard, gated the same way: a renamed metric
    # blanks a panel silently, so its tokens are checked against the
    # constants too.
    CLINK_DASHBOARD_PATH=\"${CMAKE_SOURCE_DIR}/deploy/grafana/clink-dashboard.json\")
# Seeds are generated by clink_fuzz_seeds at ITS build time, so the replay
# test needs it built first or it races an empty corpus on a clean tree.
add_dependencies(clink_core_tests
    clink_hello_plugin clink clink_schema_evo_test_job clink_cancel_test_job clink_fuzz_seeds
    clink_mismatched_fingerprint_plugin clink_mismatched_triple_plugin
    clink_mismatched_toolchain_plugin clink_integrity_throw_job clink_restore_refused_throw_job)
target_include_directories(clink_core_tests PRIVATE ${CMAKE_SOURCE_DIR})

# Sanitizer builds run 5-10x slower (the same ratio kTimingSlack in
# tests/test_helpers/sanitizer_slack.hpp scales in-test budgets by), so the
# per-test ctest cap scales with them: a heavyweight cluster test that takes
# 16s under ThreadSanitizer is making progress, not hanging, and killing it
# at the production 30s bound reports a timeout for code that is correct.
set(_clink_core_test_timeout 30)
if(CMAKE_CXX_FLAGS MATCHES "-fsanitize")
    set(_clink_core_test_timeout 300)
endif()

# Listing the suite's tests takes over four seconds in an AddressSanitizer
# build, against a default discovery bound of five, and a listing that times
# out fails the whole ctest run before a test has started.
gtest_discover_tests(clink_core_tests
    DISCOVERY_MODE PRE_TEST
    DISCOVERY_TIMEOUT 120
    PROPERTIES TIMEOUT ${_clink_core_test_timeout} LABELS core
)

# ---------------------------------------------------------------------------
# Integration tests. Cross-cutting tests that exercise full pipelines
# end-to-end across multiple impls. Need external services (Docker for
# now); off by default, opt in with -DCLINK_INTEGRATION_TESTS=ON.
# Each test self-skips when its required services aren't reachable.
#
# These tests link clink::clink (the kitchen-sink aggregator)
# because by their nature they need every available impl: Postgres
# CDC + Kafka topics + plugin submission etc. The core-isolation
# invariant doesn't apply here - these are deliberately cross-cutting.
# ---------------------------------------------------------------------------
# Capability-coverage gate: links clink::clink (every enabled impl) and
# asserts each enabled impl either declares connector capability records or
# is exempted with a reason. Separate exe because the core suite's
# no-impl-deps isolation invariant forbids linking impls there. Runs in the
# default (unlabelled) ctest bucket, so CI's ordinary test step gates it.
if(CLINK_BUILD_IMPLS)
    add_executable(clink_manifest_tests test_connector_manifest_gate.cpp)
    target_link_libraries(clink_manifest_tests PRIVATE
        clink::clink
        GTest::gtest_main)
    # The SQL-surface arm compiles one probe statement per record through the
    # planner, so a record cannot claim `available_in_sql` for a connector no
    # `connector='...'` reaches. Needs the frontend when it is built.
    if(TARGET clink::sql)
        target_link_libraries(clink_manifest_tests PRIVATE clink::sql)
    endif()
    # The gate also runs `clink --capabilities-json` and checks the rendered
    # manifest covers the same impls the registry does.
    target_compile_definitions(clink_manifest_tests PRIVATE
        CLINK_CLI_BINARY=\"$<TARGET_FILE:clink>\")
    add_dependencies(clink_manifest_tests clink)
    clink_set_warnings(clink_manifest_tests)
    include(GoogleTest)
    gtest_discover_tests(clink_manifest_tests PROPERTIES LABELS "manifest" DISCOVERY_TIMEOUT 60)
endif()

# ---------------------------------------------------------------------------
if(CLINK_INTEGRATION_TESTS)
    add_executable(clink_integration_tests
        integration/test_docker_ports.cpp
        integration/test_postgres_pipeline.cpp
        integration/test_postgres_sink.cpp
        integration/test_postgres_cdc.cpp
        integration/test_postgres_cdc_pgoutput.cpp
        integration/test_postgres_cdc_slot.cpp
        integration/test_postgres_cdc_add_column.cpp
        integration/test_connector_exactly_once.cpp
        integration/test_kafka_window_recovery.cpp
        integration/test_kafka_source_ownership.cpp
        integration/test_embedded_resume_kafka.cpp
        integration/test_multiprocess_cluster.cpp
        integration/test_plugin_submission.cpp
        integration/test_application_mode.cpp
        integration/test_list_jobs.cpp
        integration/test_stream_env_end_to_end.cpp
        integration/test_gateway_pipeline.cpp
        integration/test_job_plugin_e2e.cpp
        integration/test_job_bundle_isolation.cpp
        integration/test_application_mode_e2e.cpp
        integration/test_heavy_pipeline_e2e.cpp
        integration/test_cross_process_bench.cpp
        integration/test_cancel_job_e2e.cpp
        integration/test_sigterm_shutdown.cpp
        integration/test_http_health.cpp
        integration/test_http_read_api.cpp
        integration/test_http_federation.cpp
        integration/test_http_observability.cpp
        integration/test_http_sse.cpp
        integration/test_http_dashboard.cpp
        integration/test_http_submit.cpp
        integration/test_cluster_tls.cpp
        integration/test_two_phase_commit.cpp
        integration/test_worker_crash_recovery.cpp
        integration/test_fault_recovery.cpp
        integration/test_fault_pairs.cpp
        integration/test_ha_failover.cpp
        integration/test_commit_group_atomicity.cpp
        integration/test_cli_lint.cpp
        integration/test_rescale_exactly_once.cpp
        integration/test_side_output_recovery.cpp
        integration/test_split_brain.cpp
        integration/test_graceful_stop.cpp
        integration/test_graceful_shutdown.cpp
        integration/test_coordinator_ha_failover.cpp
        integration/test_coordinator_rescale.cpp
        integration/test_schema_evo_check.cpp
        integration/test_qual11_predeploy.cpp
        integration/test_qual12_pg_transport_live.cpp
        test_helpers/register_linked_impls.cpp
    )
    # The native ClickHouse sink's kill matrix: a coordinator and two workers
    # against real ClickHouse servers, with faults at the sink's own points.
    # And the PostgreSQL CDC recovery cells: the CDC source into ClickHouse
    # through the same cluster, with faults at the source's points.
    if(TARGET clink_clickhouse_testing)
        target_sources(clink_integration_tests PRIVATE
            integration/test_clickhouse_native_recovery.cpp
            integration/test_postgres_cdc_clickhouse_recovery.cpp
            integration/test_postgres_cdc_clickhouse_backfill.cpp)
    endif()
    # The Neo4j sink's and lookup's recovery cells: a coordinator and two
    # workers running SQL jobs from Kafka into, or enriched from, the pinned
    # Neo4j server that scripts/neo4j-live.sh starts, with faults at the
    # connector's own points. They skip without it.
    if(TARGET clink::neo4j AND TARGET clink::kafka)
        target_sources(clink_integration_tests PRIVATE integration/test_neo4j_recovery.cpp)
    endif()
    # The MongoDB connector's recovery cells: a coordinator and two workers
    # running a change-stream job into MongoDB, against the replica set that
    # scripts/mongodb-live.sh starts, with faults at the connector's own points
    # and a verifier that reads MongoDB through the driver. They skip without it.
    if(TARGET clink::mongodb AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_mongodb_recovery.cpp)
        target_link_libraries(clink_integration_tests PRIVATE clink_mongodb_driver)
    endif()
    # The Elasticsearch and OpenSearch sinks' recovery cells: a coordinator and
    # two workers polling a feed the test serves into the product's bulk sink,
    # against the server scripts/search-live.sh starts, with faults at the sink's
    # own points and through the fault proxies. They skip without it.
    # The HTTP polling source's recovery cells and SQL paths, against a feed the
    # test serves itself; they need no service, only the node, SQL and CLI binaries.
    # The SQL JSON bridge's decode-error cases read such a feed through `clink run`.
    if(TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE
            integration/test_search_recovery.cpp
            integration/test_http_poll_recovery.cpp
            integration/test_sql_json_decode.cpp)
        target_link_libraries(clink_integration_tests PRIVATE $<BUILD_INTERFACE:httplib::httplib>)
    endif()
    # The MySQL change stream's and sinks' recovery cells: a coordinator and two
    # workers reading a table's binlog into the file two-phase-commit sink, and
    # polling a feed the test serves into the sinks, against the server
    # scripts/mysql-live.sh starts, with faults at the connector's own points
    # and a verifier that reads the table through the mysql client in the
    # server's container. They skip without it.
    if(TARGET clink::mysql AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE
            integration/test_mysql_cdc_recovery.cpp
            integration/test_mysql_sink_recovery.cpp)
    endif()
    # The PostgreSQL sinks' recovery cells: a coordinator and two workers
    # polling a feed the test serves into the sinks, against the server
    # scripts/postgres-live.sh names, with faults at the sinks' own points and a
    # verifier that reads the table through a libpq connection of its own. They
    # skip without it.
    if(TARGET clink::postgres AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_postgres_sink_recovery.cpp)
    endif()
    # The Redis sinks' recovery cells: a coordinator and two workers polling a
    # feed the test serves into the Streams and keyed sinks, against the server
    # scripts/brokers-live.sh starts, with faults at the sinks' own points and a
    # verifier that reads Redis over a RESP connection of its own. They skip
    # without it.
    if(TARGET clink::redis AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_redis_sink_recovery.cpp)
    endif()
    # The RabbitMQ sink's recovery cells: as the Redis ones, into a durable
    # queue on the broker scripts/brokers-live.sh starts, with a verifier that
    # reads the queue through RabbitMQ's management API. They skip without it.
    if(TARGET clink::rabbitmq AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_rabbitmq_sink_recovery.cpp)
    endif()
    # The NATS JetStream sink's recovery cells: as the Redis ones, into a stream
    # on the server scripts/brokers-live.sh starts, with a verifier that reads
    # the stream through nats.c. They skip without it.
    if(TARGET clink::nats AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_nats_sink_recovery.cpp)
        target_link_libraries(clink_integration_tests PRIVATE ${CLINK_NATS_LIBS_EXPORT})
    endif()
    # The Pulsar sink's recovery cells: as the Redis ones, into a topic on the
    # broker scripts/brokers-live.sh starts, with a verifier that reads the
    # topic through a consumer of its own. They skip without it.
    if(TARGET clink::pulsar AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_pulsar_sink_recovery.cpp)
        target_link_libraries(clink_integration_tests PRIVATE _clink_pulsar_external)
    endif()
    # The generic HTTP sink's recovery cells: as the Redis ones, posting to an
    # endpoint the test serves, which is the verifier. They need no service.
    if(TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_http_sink_recovery.cpp)
    endif()
    # The Pub/Sub sink's recovery cells: as the Redis ones, into a topic on the
    # emulator scripts/brokers-live.sh starts, with a verifier that pulls a
    # subscription of its own over REST. They skip without it.
    if(TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_pubsub_sink_recovery.cpp)
    endif()
    # The MQTT sink's recovery cells: as the Redis ones, into a topic on the
    # broker scripts/brokers-live.sh starts, with a verifier that subscribes to
    # the topic through the impl's own MQTT client. They skip without it.
    if(TARGET clink::mqtt AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_mqtt_sink_recovery.cpp)
        target_link_libraries(clink_integration_tests PRIVATE clink::mqtt)
    endif()
    # The Cassandra and ScyllaDB sinks' recovery cells: a coordinator and two
    # workers polling a feed the test serves into the sinks, against the server
    # scripts/cassandra-live.sh starts, with faults at the sinks' own points and
    # a verifier that reads the table through the driver. They skip without it.
    if(TARGET clink::cassandra AND TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE integration/test_cassandra_recovery.cpp)
        target_link_libraries(clink_integration_tests PRIVATE ${CLINK_CASSANDRA_LIBS_EXPORT})
        target_include_directories(clink_integration_tests PRIVATE
            ${CMAKE_SOURCE_DIR}/impls/cassandra/tests)
    endif()
    # The InfluxDB sink's recovery cells: a coordinator and two workers polling a
    # feed the test serves into influxdb_sink, against the server
    # scripts/influxdb-live.sh starts, each verified by reading the measurement
    # back with Flux. The Pushgateway sink's cells do the same into
    # prometheus_sink, against the gateway scripts/prometheus-live.sh starts,
    # each verified by scraping it. They skip without their server. The Splunk
    # HEC sink's cells write to a stub HEC the test serves (hec_stub.hpp) and
    # need no service, only the node and SQL binaries.
    if(TARGET clink::http_connector)
        target_sources(clink_integration_tests PRIVATE
            integration/test_influxdb_recovery.cpp
            integration/test_prometheus_recovery.cpp
            integration/test_splunk_recovery.cpp)
        target_include_directories(clink_integration_tests PRIVATE
            ${CMAKE_SOURCE_DIR}/impls/http_connector/tests)
    endif()
    # The Kinesis source's recovery cells, against the LocalStack stream
    # scripts/kinesis-live.sh starts; they skip without it. The test creates,
    # writes and reshards the stream with the SDK's Kinesis client, found here
    # the way impls/aws finds it (imported targets are scoped to a directory).
    # The DynamoDB sink's cells read such a stream into a LocalStack table
    # (scripts/dynamodb-live.sh), which the test reads with the SDK's DynamoDB
    # client.
    if(TARGET clink::aws AND TARGET clink::http_connector)
        find_package(aws-cpp-sdk-kinesis CONFIG QUIET)
        find_package(aws-cpp-sdk-dynamodb CONFIG QUIET)
        if(TARGET aws-cpp-sdk-kinesis)
            target_sources(clink_integration_tests PRIVATE integration/test_kinesis_recovery.cpp)
            # The Kinesis sink's cells write such a stream into a second one,
            # which the test reads back with the same client.
            target_sources(clink_integration_tests PRIVATE
                integration/test_kinesis_sink_recovery.cpp)
            target_link_libraries(clink_integration_tests PRIVATE
                clink::aws aws-cpp-sdk-kinesis aws-cpp-sdk-core)
            if(TARGET aws-cpp-sdk-dynamodb)
                target_sources(clink_integration_tests PRIVATE
                    integration/test_dynamodb_recovery.cpp)
                target_link_libraries(clink_integration_tests PRIVATE aws-cpp-sdk-dynamodb)
            endif()
            # The Firehose sink's cells read such a stream into a LocalStack
            # delivery stream and read its S3 destination back
            # (scripts/firehose-live.sh).
            find_package(aws-cpp-sdk-firehose CONFIG QUIET)
            find_package(aws-cpp-sdk-s3 CONFIG QUIET)
            if(TARGET aws-cpp-sdk-firehose AND TARGET aws-cpp-sdk-s3)
                target_sources(clink_integration_tests PRIVATE
                    integration/test_firehose_recovery.cpp)
                target_link_libraries(clink_integration_tests PRIVATE
                    aws-cpp-sdk-firehose aws-cpp-sdk-s3)
            endif()
        endif()
    endif()
    target_link_libraries(clink_integration_tests PRIVATE
        clink::clink
        GTest::gtest_main
    )
    target_include_directories(clink_integration_tests PRIVATE
        ${CMAKE_SOURCE_DIR})
    foreach(_impl kafka postgres clickhouse s3 rocksdb tls)
        if(TARGET clink::${_impl})
            string(TOUPPER ${_impl} _IMPL_UC)
            target_compile_definitions(clink_integration_tests PRIVATE
                CLINK_LINKED_${_IMPL_UC}
                CLINK_HAS_${_IMPL_UC}
            )
        endif()
    endforeach()
    if(TARGET clink::s3)
        target_compile_definitions(clink_integration_tests PRIVATE CLINK_HAS_AWS_S3)
    endif()
    if(TARGET clink::tls)
        target_compile_definitions(clink_integration_tests PRIVATE CLINK_HAS_OPENSSL)
    endif()
    if(TARGET clink::postgres)
        # Integration tests drive a real Postgres instance via libpq
        # directly. Re-run find_package here so PostgreSQL::PostgreSQL
        # is reliably visible at this scope.
        find_package(PostgreSQL REQUIRED)
        target_link_libraries(clink_integration_tests PRIVATE PostgreSQL::PostgreSQL)
        # The Postgres arm of the multi-connector exactly-once coverage
        # (test_connector_exactly_once.cpp) submits this job plugin.
        target_compile_definitions(clink_integration_tests PRIVATE
            CLINK_POSTGRES_2PC_JOB_PATH=\"$<TARGET_FILE:clink_postgres_2pc_job>\")
    else()
        message(WARNING "CLINK_INTEGRATION_TESTS=ON but clink::postgres not built; "
                        "the integration tests will fail to build")
    endif()
    if(TARGET clink::kafka)
        # The Kafka arm: the job plugin under test, plus the read_committed
        # drain helper (clink::kafka::consume_all_committed) the verifier uses.
        target_link_libraries(clink_integration_tests PRIVATE clink::kafka)
        target_compile_definitions(clink_integration_tests PRIVATE
            CLINK_HAS_KAFKA
            CLINK_KAFKA_2PC_JOB_PATH=\"$<TARGET_FILE:clink_kafka_2pc_job>\")
    endif()
    if(TARGET clink::s3)
        # The S3 arm: the job plugin under test, plus the object-drain and
        # multipart-witness helpers (clink::s3::read_all_lines etc.).
        target_link_libraries(clink_integration_tests PRIVATE clink::s3)
        target_compile_definitions(clink_integration_tests PRIVATE
            CLINK_S3_2PC_JOB_PATH=\"$<TARGET_FILE:clink_s3_2pc_job>\")
    endif()
    target_compile_definitions(clink_integration_tests PRIVATE
        CLINK_NODE_BINARY=\"$<TARGET_FILE:clink_node>\"
        CLINK_SUBMIT_BINARY=\"$<TARGET_FILE:clink_submit_job>\"
        CLINK_SUBMIT_SQL_BINARY=\"$<TARGET_FILE:clink_submit_sql>\"
        CLINK_APP_BINARY=\"$<TARGET_FILE:clink_app>\"
        CLINK_RESCALE_BINARY=\"$<TARGET_FILE:clink_rescale_job>\"
        CLINK_RESCALE_TEST_JOB_PATH=\"$<TARGET_FILE:clink_rescale_test_job>\"
        CLINK_HELLO_PLUGIN_PATH=\"$<TARGET_FILE:clink_hello_plugin>\"
        CLINK_GATEWAY_PLUGIN_PATH=\"$<TARGET_FILE:clink_gateway_plugin>\"
        CLINK_CANONICAL_JOB_PATH=\"$<TARGET_FILE:clink_canonical_pipeline_job>\"
        CLINK_COLLISION_JOB_A_PATH=\"$<TARGET_FILE:clink_collision_job_a>\"
        CLINK_COLLISION_JOB_B_PATH=\"$<TARGET_FILE:clink_collision_job_b>\"
        CLINK_HEAVY_JOB_PATH=\"$<TARGET_FILE:clink_heavy_pipeline_job>\"
        CLINK_BENCH_JOB_PATH=\"$<TARGET_FILE:clink_bench_pipeline_job>\"
        CLINK_CANCEL_BINARY=\"$<TARGET_FILE:clink_cancel_job>\"
        CLINK_CANCEL_TEST_JOB_PATH=\"$<TARGET_FILE:clink_cancel_test_job>\"
        CLINK_TWO_PHASE_COMMIT_JOB_PATH=\"$<TARGET_FILE:clink_two_phase_commit_job>\"
        CLINK_TWO_SINK_JOB_PATH=\"$<TARGET_FILE:clink_two_sink_commit_group_job>\"
        CLINK_SCHEMA_EVO_JOB_PATH=\"$<TARGET_FILE:clink_schema_evo_test_job>\"
        CLINK_CLI_BINARY=\"$<TARGET_FILE:clink>\"
        CLINK_RESCALE_XO_JOB_PATH=\"$<TARGET_FILE:clink_rescale_exactly_once_job>\"
        CLINK_SIDE_OUTPUT_RECOVERY_JOB_PATH=\"$<TARGET_FILE:clink_side_output_recovery_job>\")
    add_dependencies(clink_integration_tests
        clink
        clink_rescale_exactly_once_job
        clink_side_output_recovery_job
        clink_two_sink_commit_group_job
        clink_node
        clink_submit_job
        clink_submit_sql
        clink_app
        clink_cancel_job
        clink_rescale_job
        clink_hello_plugin
        clink_gateway_plugin
        clink_canonical_pipeline_job
        clink_collision_job_a
        clink_collision_job_b
        clink_heavy_pipeline_job
        clink_bench_pipeline_job
        clink_cancel_test_job
        clink_two_phase_commit_job
        clink_rescale_test_job
        clink_schema_evo_test_job)
    # The connector 2PC job plugins test_connector_exactly_once.cpp submits.
    # Conditional, because each is only built when its impl is - but NOT
    # optional: without these, `--target clink_integration_tests` leaves them
    # at whatever commit they were last built at, and since the plugin ABI
    # fingerprint IS the git SHA, the next commit makes every one of them
    # stale. The failure that produces is an ABI-fingerprint rejection at
    # submit time, which reads like an engine regression and costs a
    # diagnosis to trace back to a build-graph omission.
    foreach(_job clink_postgres_2pc_job clink_kafka_2pc_job clink_s3_2pc_job)
        if(TARGET ${_job})
            add_dependencies(clink_integration_tests ${_job})
        endif()
    endforeach()
    # QUAL-11's schema-evolution job variants (built only with
    # -DCLINK_BUILD_QUAL11_JOBS=ON). Same staleness rule as above: when
    # present they MUST be dependencies, or the ABI fingerprint (= git
    # SHA) goes stale on the next commit and reads like a regression.
    if(TARGET clink_qual11_job_v1)
        target_compile_definitions(clink_integration_tests PRIVATE
            CLINK_QUAL11_V1_PATH=\"$<TARGET_FILE:clink_qual11_job_v1>\"
            CLINK_QUAL11_V2_PATH=\"$<TARGET_FILE:clink_qual11_job_v2>\"
            CLINK_QUAL11_V2_BROKEN_PATH=\"$<TARGET_FILE:clink_qual11_job_v2_broken>\")
        add_dependencies(clink_integration_tests
            clink_qual11_job_v1 clink_qual11_job_v2 clink_qual11_job_v2_broken)
    endif()
    clink_set_warnings(clink_integration_tests)
    # RESOURCE_LOCK on the whole integration binary, so ctest runs its cases one at a
    # time while every OTHER label still runs in parallel.
    #
    # These cases spawn a coordinator, two or three workers and a submitter, then kill
    # workers and wait for a real recovery. Four at once under `-j4` oversubscribes a
    # 12-core machine several times over, and the symptom is a DIFFERENT one or two
    # failing per run - the rotating "flakes" that cost this workstream a day of
    # misattribution before the cause was pinned to load. Every one of them passes
    # serially.
    #
    # This is a resource declaration, not a weakened test: no timeout is raised, no
    # retry is added, nothing is marked advisory. It states what these tests need in
    # order to run at all.
    #
    # Applied to the whole binary rather than the ~12 heavy cases because
    # DISCOVERY_MODE PRE_TEST registers test names at TEST time, so
    # set_tests_properties cannot see them at configure time. Narrowing it would mean
    # moving to POST_BUILD discovery, which is a larger change than this is worth.
    gtest_discover_tests(clink_integration_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 600 LABELS integration
                   RESOURCE_LOCK clink_multiprocess_cluster)

    # Soak: wall-clock endurance under a kill cadence (hardening item 22).
    # Its own executable and its own label so `-L integration` stays
    # minutes-scale; the budget comes from CLINK_SOAK_MINUTES (default 8).
    # The ctest cap is sized for the LONGEST run anyone is expected to ask
    # for on demand, not for the default - a soak that outgrows its cap
    # reports as a timeout, which reads as a hang and buries the real
    # measurements it took.
    add_executable(clink_soak_tests integration/test_soak.cpp)
    target_link_libraries(clink_soak_tests PRIVATE
        clink::core
        GTest::gtest_main
        clink::test_support)
    target_include_directories(clink_soak_tests PRIVATE ${CMAKE_SOURCE_DIR})
    target_compile_definitions(clink_soak_tests PRIVATE
        CLINK_NODE_BINARY=\"$<TARGET_FILE:clink_node>\")
    add_dependencies(clink_soak_tests clink_node)
    clink_set_warnings(clink_soak_tests)
    gtest_discover_tests(clink_soak_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 14400 LABELS soak
                   RESOURCE_LOCK clink_multiprocess_cluster)

    # Failover + cold-start benchmark. A standalone (non-gtest) driver that
    # spawns real clink_node coordinator/worker processes, times the cold-start path and
    # a worker-crash recovery, and prints a clink-only scoreboard. It reuses the
    # same cluster binaries + 2PC job .so as the crash-recovery test, so it
    # lives under the integration gate. Labelled 'benchmark' so it is opt-in
    # (ctest -L benchmark) and not part of the normal integration run.
    add_executable(clink_failover_coldstart_bench
        integration/bench_failover_coldstart.cpp)
    target_link_libraries(clink_failover_coldstart_bench PRIVATE clink::core)
    target_include_directories(clink_failover_coldstart_bench PRIVATE ${CMAKE_SOURCE_DIR})
    target_compile_definitions(clink_failover_coldstart_bench PRIVATE
        CLINK_NODE_BINARY=\"$<TARGET_FILE:clink_node>\"
        CLINK_SUBMIT_BINARY=\"$<TARGET_FILE:clink_submit_job>\"
        CLINK_TWO_PHASE_COMMIT_JOB_PATH=\"$<TARGET_FILE:clink_two_phase_commit_job>\")
    add_dependencies(clink_failover_coldstart_bench
        clink_node
        clink_submit_job
        clink_two_phase_commit_job)
    clink_set_warnings(clink_failover_coldstart_bench)
    add_test(NAME FailoverColdStartBench COMMAND clink_failover_coldstart_bench)
    set_tests_properties(FailoverColdStartBench PROPERTIES TIMEOUT 300 LABELS benchmark)
endif()

# ---------------------------------------------------------------------------
# SQL frontend tests. Built when CLINK_BUILD_SQL is ON. Pure-parser
# and pure-planner tests live here; integration tests that drive a
# real Kafka/ClickHouse cluster live alongside the rest of the
# integration suite.
# ---------------------------------------------------------------------------
if(CLINK_BUILD_SQL)
    add_executable(clink_sql_tests
        test_sql_parser.cpp
        test_delta_sink.cpp
        test_sql_catalog.cpp
        test_sql_binder.cpp
        test_sql_type_conformance.cpp
        test_sql_cardinality.cpp
        test_sql_physical.cpp
        test_column_lineage.cpp
        test_sql_cli.cpp
        test_sql_row.cpp
        test_sql_runtime.cpp
        test_sql_bounded_state.cpp
        test_sql_unsupported_semantics.cpp
        test_sql_grouped_expressions.cpp
        test_submit_checkpoint_config.cpp
        test_sql_state_ttl_runtime.cpp
        test_sql_memory_budget.cpp
        test_sql_cdc_keep_rows.cpp
        test_columnar_split.cpp
        test_key_routing_parity.cpp
        test_json_columnar_decode.cpp
        test_born_columnar_parity.cpp
        test_sql_metrics.cpp
        test_async_function_registry.cpp
        test_table_api.cpp
        test_sql_preparse.cpp
        test_sql_ai.cpp
        test_sql_queryable_state.cpp
        test_embedded_engine.cpp
        test_replay_cli.cpp
        test_replay_plugin_types.cpp
        test_incident_replay.cpp
        test_sql_conformance.cpp
        test_sql_catalog_fixtures.cpp
    )
    target_link_libraries(clink_sql_tests PRIVATE
        clink::sql
        clink::embed
        GTest::gtest_main
    )
    # The frozen SQL conformance corpus (design record 011) and the persisted
    # catalog fixtures: files written by one build that every later one must
    # keep honouring. See test_sql_conformance.cpp for the additions-only rule.
    target_compile_definitions(clink_sql_tests PRIVATE
        CLINK_SQL_CONFORMANCE_DIR=\"${CMAKE_CURRENT_SOURCE_DIR}/sql_conformance\"
        CLINK_SQL_FIXTURE_DIR=\"${CMAKE_CURRENT_SOURCE_DIR}/fixtures\")
    # SQL-native AI: link the vector_search impl so the in-process SqlRuntime cluster
    # can register + run vector_search_row end to end (guarded - the impl may be off).
    if(TARGET clink::vector_search)
        target_link_libraries(clink_sql_tests PRIVATE clink::vector_search)
        target_compile_definitions(clink_sql_tests PRIVATE CLINK_TESTS_HAVE_VECTOR_SEARCH)
    endif()
    # The rocksdb:// state backend, for the embedded resumes that run on it.
    if(TARGET clink::rocksdb)
        target_link_libraries(clink_sql_tests PRIVATE clink::rocksdb)
        target_compile_definitions(clink_sql_tests PRIVATE CLINK_TESTS_HAVE_ROCKSDB)
    endif()
    target_compile_definitions(clink_sql_tests PRIVATE
        CLINK_SUBMIT_SQL_BINARY=\"$<TARGET_FILE:clink_submit_sql>\"
        CLINK_NODE_BINARY=\"$<TARGET_FILE:clink_node>\"
        CLINK_CLI_BINARY=\"$<TARGET_FILE:clink>\")
    add_dependencies(clink_sql_tests clink_submit_sql clink_node clink)
    clink_set_warnings(clink_sql_tests)
    gtest_discover_tests(clink_sql_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 30 LABELS sql
    )
    # The sink-boundary bind's file-sink bytes again with the columnar ingest
    # off. The runner reads CLINK_DISABLE_COLUMNAR once per process, so the row
    # path needs a process of its own; both runs must write the same bytes. The
    # pinned googletest exits 0 when a filter selects nothing, so a renamed test
    # or a misspelt filter would pass here having run nothing; the fail pattern
    # turns that into a failure.
    add_test(NAME SqlRuntime.RowBindIntoJsonFileSinkKeepsRowPathBytes.ColumnarDisabled
             COMMAND clink_sql_tests
                     --gtest_filter=SqlRuntime.RowBindIntoJsonFileSinkKeepsRowPathBytes)
    set_tests_properties(SqlRuntime.RowBindIntoJsonFileSinkKeepsRowPathBytes.ColumnarDisabled
        PROPERTIES TIMEOUT 30 LABELS sql ENVIRONMENT "CLINK_DISABLE_COLUMNAR=1"
                   FAIL_REGULAR_EXPRESSION "0 tests from 0 test suites ran")
    # Epoch-millisecond timestamps through a filter, through windows and through
    # arithmetic, BIGINT and INTEGER columns fed integral numerals through
    # arithmetic, a DOUBLE column fed integer tokens through arithmetic, and SUM
    # over a whole-valued DOUBLE column through every operator that sums, again
    # with the columnar path off, for the same reason: both runs must write the
    # row path's lines.
    foreach(_ems_case EpochMillisTimestampsFilterAsTheRowPathDoes
                      EpochMillisTimestampsWindowAsTheRowPathDoes
                      EpochMillisIntegralDoubleTimestampsComputeAsTheRowPathDoes
                      IntegralDoubleIntegersComputeAsTheRowPathDoes
                      IntegerTokensInADoubleColumnComputeAsDoubles
                      SumOfAWholeValuedDoubleColumnIsADouble
                      SumOverAChangelogOfWholeDoublesIsADouble)
        add_test(NAME SqlRuntime.${_ems_case}.ColumnarDisabled
                 COMMAND clink_sql_tests --gtest_filter=SqlRuntime.${_ems_case})
        set_tests_properties(SqlRuntime.${_ems_case}.ColumnarDisabled
            PROPERTIES TIMEOUT 30 LABELS sql ENVIRONMENT "CLINK_DISABLE_COLUMNAR=1"
                       FAIL_REGULAR_EXPRESSION "0 tests from 0 test suites ran")
    endforeach()

    # The native ClickHouse sink driven through the SQL frontend, against the
    # in-process fake server: a differential with the collect sink, the keys
    # the planner puts on the op, and held barriers on the periodic and the
    # bounded paths. Its own binary, so the SQL suite does not grow and
    # -L clickhouse reaches it. The final-checkpoint bound is read once per
    # process, so it is set for the whole binary; every case runs in a
    # process of its own.
    if(TARGET clink_clickhouse_testing)
        add_executable(clink_clickhouse_sql_tests test_clickhouse_native_sql.cpp)
        target_link_libraries(clink_clickhouse_sql_tests PRIVATE
            clink::sql
            clink::embed
            clink::clickhouse
            clink_clickhouse_testing
            GTest::gtest_main
        )
        target_compile_definitions(clink_clickhouse_sql_tests PRIVATE CLINK_HAS_CLICKHOUSE)
        # The tutorial's ClickHouse init script, embedded so that the live
        # case creates the tutorial's own table wherever the binary runs; an
        # edit to the script reconfigures and re-embeds it.
        set(_tutorial_ch_init
            "${CMAKE_SOURCE_DIR}/examples/kafka-to-clickhouse/clickhouse-init.sql")
        file(READ "${_tutorial_ch_init}" CLINK_TUTORIAL_CLICKHOUSE_INIT)
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_tutorial_ch_init}")
        configure_file(tutorial_clickhouse_init.hpp.in
                       "${CMAKE_CURRENT_BINARY_DIR}/generated/tutorial_clickhouse_init.hpp"
                       @ONLY)
        target_include_directories(clink_clickhouse_sql_tests PRIVATE
            "${CMAKE_CURRENT_BINARY_DIR}/generated")
        clink_set_warnings(clink_clickhouse_sql_tests)
        # A job module that carries the typed native sink, for the plugin route:
        # register_clickhouse_native_sink<Trade> resolved and built by a worker
        # that loaded it. The live runner points at it through
        # CLINK_CLICKHOUSE_TYPED_JOB, because the path compiled in here names
        # the build job's own workspace.
        clink_add_job_module(clink_clickhouse_typed_job
            SOURCES plugin_examples/clickhouse_typed_job.cpp
            OUTPUT_NAME clickhouse_typed_job
            LINK clink::clickhouse)
        target_compile_definitions(clink_clickhouse_sql_tests PRIVATE
            CLINK_CLICKHOUSE_TYPED_JOB_PATH=\"$<TARGET_FILE:clink_clickhouse_typed_job>\")
        add_dependencies(clink_clickhouse_sql_tests clink_clickhouse_typed_job)
        gtest_discover_tests(clink_clickhouse_sql_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 180 LABELS clickhouse
                       ENVIRONMENT "CLINK_EOS_FINAL_CKPT_TIMEOUT_MS=3000"
        )
        # The q0-shaped pipeline again with the columnar path off: every
        # batch reaches the native sink through its rows, and the same rows
        # land. The runner reads CLINK_DISABLE_COLUMNAR once per process, so
        # this run needs its own; the fail pattern turns a filter that selects
        # nothing into a failure.
        add_test(NAME ClickHouseNativeSql.AQ0ShapedPipelineBuildsNoRowAtTheSinkHop.ColumnarDisabled
                 COMMAND clink_clickhouse_sql_tests
                         --gtest_filter=ClickHouseNativeSql.AQ0ShapedPipelineBuildsNoRowAtTheSinkHop)
        set_tests_properties(
            ClickHouseNativeSql.AQ0ShapedPipelineBuildsNoRowAtTheSinkHop.ColumnarDisabled
            PROPERTIES TIMEOUT 180 LABELS clickhouse
                       ENVIRONMENT "CLINK_EOS_FINAL_CKPT_TIMEOUT_MS=3000;CLINK_DISABLE_COLUMNAR=1"
                       FAIL_REGULAR_EXPRESSION "0 tests from 0 test suites ran")
    endif()

    # The PostgreSQL CDC contract through the SQL frontend against a live
    # server: a changelog_mode='upsert' table maintaining a PostgreSQL table
    # through the upsert sink, checked against the source table. Skipped
    # unless CLINK_POSTGRES_CDC_TEST_DSN is set (the postgres-cdc service of
    # docker/integration-services.yml).
    if(TARGET clink::postgres)
        find_package(PostgreSQL REQUIRED)
        add_executable(clink_postgres_sql_tests test_postgres_cdc_sql.cpp)
        target_link_libraries(clink_postgres_sql_tests PRIVATE
            clink::sql
            clink::embed
            clink::postgres
            PostgreSQL::PostgreSQL
            GTest::gtest_main
        )
        clink_set_warnings(clink_postgres_sql_tests)
        gtest_discover_tests(clink_postgres_sql_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 180 LABELS postgres
        )
    endif()

    # The Neo4j sink through the SQL frontend: the keys the planner puts on the
    # sink op, the plans it refuses, and an embedded SQL pipeline into the
    # in-process Query API stand-in. Its one live case runs against the pinned
    # server when CLINK_NEO4J_TEST_ENDPOINT names it (scripts/neo4j-live.sh) and
    # skips otherwise. Its own binary, so -L neo4j reaches it.
    if(TARGET clink::neo4j)
        add_executable(clink_neo4j_sql_tests test_neo4j_sql.cpp)
        target_link_libraries(clink_neo4j_sql_tests PRIVATE
            clink::sql
            clink::embed
            clink::neo4j
            GTest::gtest_main
            $<BUILD_INTERFACE:httplib::httplib>
        )
        target_include_directories(clink_neo4j_sql_tests PRIVATE
            ${CMAKE_SOURCE_DIR}/impls/neo4j/src
            ${CMAKE_SOURCE_DIR}/impls/neo4j/tests
        )
        clink_set_warnings(clink_neo4j_sql_tests)
        gtest_discover_tests(clink_neo4j_sql_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 120 LABELS neo4j
        )
    endif()

    # The Relate sink through the SQL frontend: the keys the planner puts on the
    # sink op, the plans it refuses, and embedded SQL pipelines into real stores
    # under the temporary directory, several jobs writing one store among them.
    # Relate is embedded, so nothing is skipped. Its own binary, so -L relate
    # reaches it.
    if(TARGET clink::relate)
        add_executable(clink_relate_sql_tests test_relate_sql.cpp)
        target_link_libraries(clink_relate_sql_tests PRIVATE
            clink::sql
            clink::embed
            clink::relate
            ${CLINK_RELATE_LIBS_EXPORT}
            GTest::gtest_main
        )
        target_include_directories(clink_relate_sql_tests PRIVATE
            ${CMAKE_SOURCE_DIR}/impls/relate/src
            ${CMAKE_SOURCE_DIR}/impls/relate/tests
        )
        clink_set_warnings(clink_relate_sql_tests)
        gtest_discover_tests(clink_relate_sql_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 120 LABELS relate
        )
    endif()

    # The MongoDB connector through the SQL frontend: the source and sink ops the
    # planner builds, the plans and options it refuses, and embedded SQL
    # pipelines against the replica set scripts/mongodb-live.sh starts, read back
    # through the driver. The live cases skip without CLINK_MONGODB_TEST_URI.
    if(TARGET clink::mongodb)
        add_executable(clink_mongodb_sql_tests test_mongodb_sql.cpp)
        target_link_libraries(clink_mongodb_sql_tests PRIVATE
            clink::sql
            clink::embed
            clink::mongodb
            clink_mongodb_driver
            GTest::gtest_main
        )
        clink_set_warnings(clink_mongodb_sql_tests)
        gtest_discover_tests(clink_mongodb_sql_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 180 LABELS mongodb
        )
    endif()

    # The Cassandra and ScyllaDB sinks through the SQL frontend: append and
    # retracting queries on an embedded engine against the server
    # scripts/cassandra-live.sh starts, read back through the driver. The live
    # cases skip without CLINK_CASSANDRA_TEST_CONTACT_POINTS.
    if(TARGET clink::cassandra)
        add_executable(clink_cassandra_sql_tests test_cassandra_sql.cpp)
        target_link_libraries(clink_cassandra_sql_tests PRIVATE
            clink::sql
            clink::embed
            clink::cassandra
            ${CLINK_CASSANDRA_LIBS_EXPORT}
            GTest::gtest_main
        )
        target_include_directories(clink_cassandra_sql_tests PRIVATE
            ${CMAKE_SOURCE_DIR}/impls/cassandra/tests)
        clink_set_warnings(clink_cassandra_sql_tests)
        gtest_discover_tests(clink_cassandra_sql_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 300 LABELS cassandra
        )
    endif()

    # Differential SQL oracle: the same query and data through clink's
    # EmbeddedEngine and through DuckDB, answers compared as multisets.
    # Needs a duckdb binary at runtime (CLINK_DUCKDB or PATH) and SKIPS
    # without one - same posture as the docker-gated suites. Own label so
    # `-L oracle` runs it alone; deliberately NOT matched by `-L sql`.
    add_executable(clink_sql_oracle_tests test_sql_oracle.cpp)
    target_link_libraries(clink_sql_oracle_tests PRIVATE
        clink::sql
        clink::embed
        GTest::gtest_main
    )
    clink_set_warnings(clink_sql_oracle_tests)
    gtest_discover_tests(clink_sql_oracle_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 120 LABELS oracle
    )

    # libclink C ABI. The gtest suite links ONLY the shared library (plus
    # Arrow C++ to import the C stream on the consumer side) - the engine,
    # its registries and every connector live inside libclink, mirroring a
    # real embedding. The pure-C smoke proves the header compiles as C and
    # the whole open/exec/collect/close flow runs with no C++ consumer.
    if(TARGET clink::flightsql)
        add_executable(clink_flight_tests test_flight_sql.cpp)
        target_link_libraries(clink_flight_tests PRIVATE
            clink::flightsql
            GTest::gtest_main
        )
        clink_set_warnings(clink_flight_tests)
        # 120s like the integration tier: the test spawns an embedded
        # coordinator+worker plus a gRPC server, and under a parallel full-suite run
        # (heavy multi-process SQL ITs saturating every core) the 60s
        # guard produced a false Timeout; solo the test runs in ~1s.
        gtest_discover_tests(clink_flight_tests
            DISCOVERY_MODE PRE_TEST
            PROPERTIES TIMEOUT 120 LABELS "sql;flight"
        )
    endif()

    add_executable(clink_c_abi_tests test_clink_c_abi.cpp)
    target_include_directories(clink_c_abi_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
    target_link_libraries(clink_c_abi_tests PRIVATE
        clink_shared
        Arrow::arrow_shared
        GTest::gtest_main
    )
    clink_set_warnings(clink_c_abi_tests)
    gtest_discover_tests(clink_c_abi_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 60 LABELS sql
    )

    enable_language(C)
    add_executable(clink_c_smoke test_clink_c_smoke.c)
    target_include_directories(clink_c_smoke PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
    target_link_libraries(clink_c_smoke PRIVATE clink_shared)
    add_test(NAME ClinkCSmoke COMMAND clink_c_smoke)
    set_tests_properties(ClinkCSmoke PROPERTIES TIMEOUT 60 LABELS sql)

    # The Stable C ABI symbol manifest (design record 011): the clink_* symbols
    # the built libclink exports must equal scripts/libclink-abi-symbols.txt,
    # which the header-side check (CI, pre-commit) already holds equal to the
    # declarations in clink.h. A declared-but-undefined function or a leaked
    # extern "C" clink_* symbol fails here.
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        set(_clink_c_abi_python "${Python3_EXECUTABLE}")
    else()
        set(_clink_c_abi_python python3)
    endif()
    add_test(NAME ClinkCAbiSymbolManifest
        COMMAND "${_clink_c_abi_python}" "${CMAKE_SOURCE_DIR}/scripts/check-c-abi-symbols.py"
                --library "$<TARGET_FILE:clink_shared>")
    set_tests_properties(ClinkCAbiSymbolManifest PROPERTIES TIMEOUT 60 LABELS sql)
endif()

# SQL-on-disaggregated-state end-to-end. Needs both the SQL frontend and the
# S3 impl (which provides the remote-read:// state-backend scheme), so it only
# builds when the AWS SDK was found (clink::s3 exists). Live tests gate on
# CLINK_S3_TEST_ENDPOINT + CLINK_S3_TEST_BUCKET at runtime; skipped otherwise.
if(CLINK_BUILD_SQL AND TARGET clink::s3)
    add_executable(clink_sql_s3_e2e_tests test_sql_remote_read_e2e.cpp)
    target_link_libraries(clink_sql_s3_e2e_tests PRIVATE
        clink::sql
        clink::s3
        GTest::gtest_main
    )
    clink_set_warnings(clink_sql_s3_e2e_tests)
    gtest_discover_tests(clink_sql_s3_e2e_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 120 LABELS "sql;s3"
    )
endif()

# Item 30: the test plugins ship on every PluginSubmission-family submit;
# strip them the same way the example jobs are stripped.
clink_split_debug_and_strip_modules_in_dir()

# Stable public API gates (design record 011): every Stable header compiles on
# its own, and the frozen member enumeration under api_conformance/ compiles.
add_subdirectory(api_conformance)

