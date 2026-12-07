#include "clink/state/in_memory_state_backend.hpp"

#include <chrono>

#include "clink/config/json.hpp"
#include "clink/metrics/state_metrics.hpp"
#include "clink/runtime/log_buffer.hpp"
#include "clink/state/snapshot_arrow_writer.hpp"

#ifndef CLINK_HAS_ARROW
#error \
    "clink requires CLINK_BUILD_ARROW=ON. InMemoryStateBackend::snapshot/restore are Arrow-IPC-only."
#endif

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/api.h>

namespace clink {

namespace {

// Canonical snapshot schema. Three columns, one row per (operator, key)
// entry. op_id is uint64 (matches OperatorId::value()). Keys and values
// are opaque binary blobs - the backend does not care about their
// internal structure; the kg-filter byte is just the leading byte of
// key_bytes when applied.
//
// Field structure is identical across all snapshots. The schema's
// arrow::KeyValueMetadata carries optional state-version annotations:
//   - "clink.state_versions": packed StateVersionMap. Absent on
//     v1-format snapshots; restore must tolerate missing metadata.
std::shared_ptr<arrow::Schema> snapshot_schema() {
    // thread_local, not a plain function-local static: arrow::Schema is
    // immutable to US but not internally const - Equals() consults a
    // fingerprint the Schema computes and CACHES on first use. A single
    // shared instance therefore has that cache lazily initialised by
    // whichever thread calls Equals() first, and two threads arriving
    // together race on it inside libarrow.
    //
    // Two subtasks restoring at the same moment is the ordinary case in a
    // worker (run_generic_subtask_ runs one thread per task), so this is a
    // production race, not a test artifact - it simply had no way to
    // surface until restores could overlap in one process. ThreadSanitizer
    // caught it as a write/read pair on a 32-byte block allocated by
    // arrow::Schema::ComputeFingerprint, both stacks inside
    // FileBackedStateBackend::restore holding DIFFERENT backend mutexes,
    // which is the signature of shared state behind two correctly-locked
    // callers.
    //
    // Per-thread costs one three-field Schema per thread that ever
    // snapshots or restores, built once; the alternative (pre-warming the
    // cache at init) depends on which Arrow call populates it and would
    // break silently on an Arrow upgrade. Pointer identity is not required
    // anywhere - the schema is compared and serialised by value.
    static thread_local const auto schema = arrow::schema({
        arrow::field("op_id", arrow::uint64(), /*nullable=*/false),
        arrow::field("key_bytes", arrow::binary(), /*nullable=*/false),
        arrow::field("value_bytes", arrow::binary(), /*nullable=*/false),
    });
    return schema;
}

[[noreturn]] void throw_arrow(const std::string& where, const arrow::Status& s) {
    throw std::runtime_error("InMemoryStateBackend " + where + ": " + s.ToString());
}

// Decode an exactly-8-byte little-endian value as an int64 (the wire form of
// a source offset). Returns nullopt for any other width - e.g. broadcast
// state, whose values are arbitrary and must not be compared as offsets.
std::optional<std::int64_t> as_offset_i64(const StateBackend::Value& v) {
    if (v.size() != 8) {
        return std::nullopt;
    }
    std::uint64_t u = 0;
    for (int i = 0; i < 8; ++i) {
        u |= static_cast<std::uint64_t>(
                 std::to_integer<std::uint8_t>(v[static_cast<std::size_t>(i)]))
             << (i * 8);
    }
    return static_cast<std::int64_t>(u);
}

}  // namespace

std::vector<std::byte> InMemoryStateBackend::export_arrow_snapshot() const {
    std::lock_guard lock(mu_);

    // Count rows so the writer reserves exactly once on each builder.
    std::size_t total_rows = 0;
    for (const auto& [op, kv] : state_) {
        total_rows += kv.size();
    }

    // The canonical writer emits a complete Arrow IPC stream (schema +
    // record-batch + EOS): the canonical Arrow blob any standard consumer
    // (pyarrow, duckdb, polars, ...) can open directly. Version stamps
    // registered before this snapshot fired ride the schema metadata so
    // (a) any Arrow reader sees them, and (b) the restore path reloads
    // them into state_versions_ for the control plane.
    SnapshotArrowWriter writer(total_rows, memory_budget_);
    for (const auto& [op, kv] : state_) {
        const auto op_id_val = op.value();
        for (const auto& [k, v] : kv) {
            writer.append(op_id_val,
                          std::string_view(k.data(), k.size()),
                          std::string_view(reinterpret_cast<const char*>(v.data()), v.size()));
        }
    }
    return writer.finish(state_versions_, state_fingerprints_, id_scheme_, identities_);
}

Snapshot InMemoryStateBackend::snapshot(CheckpointId id) {
    const auto t0 = std::chrono::steady_clock::now();
    std::vector<std::byte> bytes;
    {
        // Serialise under the lock, substituting any rows STAGED for this
        // checkpoint id in place of the live rows: the live map may already
        // contain post-barrier mutations from a runner that raced ahead
        // (the source-offset tear stage_operator_rows exists to close).
        std::lock_guard lock(mu_);
        const auto staged_it = staged_.find(id.value());
        const auto* staged_ops = staged_it != staged_.end() ? &staged_it->second : nullptr;
        const auto rows_for = [&](OperatorId op, const PerOp& live) -> const PerOp* {
            if (staged_ops != nullptr) {
                if (auto s = staged_ops->find(op); s != staged_ops->end()) {
                    return &s->second;
                }
            }
            return &live;
        };
        std::size_t total_rows = 0;
        for (const auto& [op, kv] : state_) {
            total_rows += rows_for(op, kv)->size();
        }
        if (staged_ops != nullptr) {
            // A staged op with no live rows still contributes its staged copy.
            for (const auto& [op, kv] : *staged_ops) {
                if (state_.find(op) == state_.end()) {
                    total_rows += kv.size();
                }
            }
        }
        SnapshotArrowWriter writer(total_rows, memory_budget_);
        for (const auto& [op, kv] : state_) {
            const auto op_id_val = op.value();
            const auto* rows = rows_for(op, kv);
            for (const auto& [k, v] : *rows) {
                writer.append(op_id_val,
                              std::string_view(k.data(), k.size()),
                              std::string_view(reinterpret_cast<const char*>(v.data()), v.size()));
            }
        }
        if (staged_ops != nullptr) {
            for (const auto& [op, kv] : *staged_ops) {
                if (state_.find(op) != state_.end()) {
                    continue;  // already written (possibly substituted) above
                }
                const auto op_id_val = op.value();
                for (const auto& [k, v] : kv) {
                    writer.append(
                        op_id_val,
                        std::string_view(k.data(), k.size()),
                        std::string_view(reinterpret_cast<const char*>(v.data()), v.size()));
                }
            }
        }
        bytes = writer.finish(state_versions_, state_fingerprints_, id_scheme_, identities_);
        // Consume: this id's staging is used up, and anything at or below it
        // (aborted or superseded checkpoints) will never be asked for again.
        staged_.erase(staged_.begin(), staged_.upper_bound(id.value()));
        staged_memory_.erase(staged_memory_.begin(), staged_memory_.upper_bound(id.value()));
    }
    std::lock_guard lock(mu_);
    const auto dt =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0)
            .count();
    std::size_t live_keys = 0;
    for (const auto& [_, kv] : state_) {
        live_keys += kv.size();
    }
    last_snapshot_bytes_.store(static_cast<std::uint64_t>(bytes.size()), std::memory_order_relaxed);
    clink::metrics::state::snapshot_completed(
        "in_memory", bytes.size(), static_cast<std::uint64_t>(dt));
    clink::metrics::state::keyed_keys_set("in_memory", static_cast<std::int64_t>(live_keys));
    return Snapshot{.checkpoint_id = id, .bytes = std::move(bytes)};
}

void InMemoryStateBackend::restore(const Snapshot& snap, const KeyGroupRange& kg_filter) {
    const auto t0 = std::chrono::steady_clock::now();
    std::lock_guard lock(mu_);
    state_.clear();
    memory_.clear();
    state_versions_.clear();
    state_fingerprints_.clear();
    id_scheme_ = kCurrentOperatorIdScheme;
    // Staged rows belong to the incarnation that staged them; a restored
    // instance must not let them substitute into its own checkpoints.
    staged_.clear();
    staged_memory_.clear();

    if (snap.bytes.empty()) {
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        clink::metrics::state::restore_completed("in_memory", static_cast<std::uint64_t>(dt));
        return;
    }

    auto buffer =
        std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snap.bytes.data()),
                                        static_cast<int64_t>(snap.bytes.size()));
    auto input = std::make_shared<arrow::io::BufferReader>(buffer);
    auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(input);
    if (!reader_result.ok())
        throw_arrow("restore (open reader)", reader_result.status());
    auto reader = *reader_result;
    verify_snapshot_format_version(reader->schema()->metadata(), "InMemoryStateBackend restore");
    id_scheme_ =
        snapshot_operator_id_scheme(reader->schema()->metadata(), "InMemoryStateBackend restore");

    // Validate schema matches what we wrote. The stream reader gives us
    // the schema for free; a mismatch means someone tried to restore
    // from a snapshot produced by an incompatible writer.
    if (!reader->schema()->Equals(*snapshot_schema(), /*check_metadata=*/false)) {
        throw std::runtime_error(
            "InMemoryStateBackend restore: snapshot schema mismatch - expected "
            "[op_id:uint64, key_bytes:binary, value_bytes:binary], got " +
            reader->schema()->ToString());
    }

    // Recover the state version map if present. Absence is
    // expected for older snapshots; treat that as "no stamps recorded"
    // (control plane will then assume version 1 per the trait default).
    if (const auto& metadata = reader->schema()->metadata(); metadata) {
        if (auto idx = metadata->FindKey(kStateVersionsMetadataKey); idx != -1) {
            state_versions_ = StateVersionMap::unpack(metadata->value(idx));
        }
        if (auto idx = metadata->FindKey(kStateFingerprintsMetadataKey); idx != -1) {
            state_fingerprints_ = StateFingerprintMap::unpack(metadata->value(idx));
        }
    }

    const bool apply_filter = !kg_filter.covers_all();
    std::uint64_t dropped_out_of_range = 0;
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
        if (auto s = reader->ReadNext(&batch); !s.ok()) {
            throw_arrow("restore (read batch)", s);
        }
        if (!batch)
            break;  // end of stream

        const auto* op_arr = static_cast<const arrow::UInt64Array*>(batch->column(0).get());
        const auto* key_arr = static_cast<const arrow::BinaryArray*>(batch->column(1).get());
        const auto* val_arr = static_cast<const arrow::BinaryArray*>(batch->column(2).get());

        const auto rows = batch->num_rows();
        for (int64_t i = 0; i < rows; ++i) {
            const auto op_id_val = op_arr->Value(i);

            int32_t klen = 0;
            const uint8_t* kptr = key_arr->GetValue(i, &klen);
            int32_t vlen = 0;
            const uint8_t* vptr = val_arr->GetValue(i, &vlen);

            // Narrow by key group only for KEYED rows, whose first byte is
            // their key group (< kNumKeyGroups). Operator-state rows carry a
            // reserved prefix byte >= kNumKeyGroups (kOperatorStateKeyPrefix)
            // and are exempt - every subtask restores them whole. Without
            // this gate the prefix-less legacy/operator keys were silently
            // dropped on rescale (their first byte aliased a real key group).
            if (apply_filter && klen > 0 && static_cast<KeyGroup>(kptr[0]) < kNumKeyGroups) {
                const auto kg = static_cast<KeyGroup>(kptr[0]);
                if (!kg_filter.contains(kg)) {
                    // Counted, not merely skipped. At a scale-up this is
                    // correct and expected - a subtask reads a parent's
                    // snapshot and keeps its own share. Otherwise it is state
                    // loss: the entry was filed under a key group no subtask
                    // reading this snapshot is given, so none restores it. The
                    // caller knows which case it is, and narrows only a
                    // restore that names a parent; this only has to make the
                    // number visible rather than discard it in silence, which
                    // is how F38 hid.
                    ++dropped_out_of_range;
                    continue;
                }
            }

            std::string key(reinterpret_cast<const char*>(kptr), static_cast<std::size_t>(klen));
            Value val(static_cast<std::size_t>(vlen));
            if (vlen > 0) {
                std::memcpy(val.data(), vptr, static_cast<std::size_t>(vlen));
            }
            auto& slot = state_[OperatorId{op_id_val}];
            // Operator-state rows (first byte >= kNumKeyGroups) can appear in
            // more than one merged parent's snapshot for the same key - a Kafka
            // partition that migrated between subtasks via a consumer-group
            // rebalance, or a stale row a non-owning subtask re-persisted. For
            // fixed-width i64-LE values (source offsets, which are monotonic)
            // keep the GREATER value so the union never rewinds, independent of
            // merge/iteration order. Other widths (broadcast state, identical
            // across subtasks) keep last-writer-wins. Keyed rows never collide
            // (disjoint key-group prefixes), so this only affects operator state.
            if (klen > 0 && static_cast<KeyGroup>(kptr[0]) >= kNumKeyGroups) {
                auto existing = slot.find(key);
                if (existing != slot.end()) {
                    auto cur = as_offset_i64(existing->second);
                    auto inc = as_offset_i64(val);
                    if (cur && inc && *cur >= *inc) {
                        continue;  // existing offset is at least as advanced
                    }
                }
            }
            if (memory_.enabled())
                memory_.update(memory_key_(OperatorId{op_id_val}, key),
                               key.size() + val.size() + sizeof(std::string) + sizeof(Value) +
                                   4 * sizeof(void*));
            slot[std::move(key)] = std::move(val);
        }
    }
    if (dropped_out_of_range > 0) {
        clink::metrics::state::restore_keys_dropped("in_memory", dropped_out_of_range);
        clink::log::warn("state.restore",
                         "restore discarded " + std::to_string(dropped_out_of_range) +
                             " keyed entries whose key group falls outside this subtask's "
                             "assigned range [" +
                             std::to_string(static_cast<unsigned>(kg_filter.first)) + ", " +
                             std::to_string(static_cast<unsigned>(kg_filter.last)) +
                             "). At a scale-up that is correct - a subtask keeps only its "
                             "share of a parent's snapshot and its siblings keep the rest. It is "
                             "state LOSS when no sibling's range holds the entry: it was filed "
                             "under another key group than the one its records are routed by (a "
                             "window operator's entries, keyed by the window's start and the key "
                             "together, or a key the shuffle hashes another way), or by an "
                             "operator keeping keyed state on a stream that was never "
                             "key-partitioned. Only a restore that names a parent is narrowed; a "
                             "subtask restoring its own snapshot keeps every entry.");
    }
    const auto dt =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0)
            .count();
    clink::metrics::state::restore_completed("in_memory", static_cast<std::uint64_t>(dt));
}

Snapshot InMemoryStateBackend::combine_snapshots(std::vector<Snapshot> parts) const {
    if (parts.empty()) {
        return Snapshot{};
    }
    if (parts.size() == 1) {
        return std::move(parts.front());
    }
    const auto id = parts.front().checkpoint_id;
    std::vector<std::vector<std::byte>> byte_parts;
    byte_parts.reserve(parts.size());
    for (auto& p : parts) {
        byte_parts.push_back(std::move(p.bytes));
    }
    return Snapshot{.checkpoint_id = id, .bytes = merge_snapshot_bytes(byte_parts)};
}

std::vector<std::byte> InMemoryStateBackend::merge_snapshot_bytes(
    std::span<const std::vector<std::byte>> parts) {
    const auto schema = snapshot_schema();

    // Output schema = the FIRST non-empty input's schema, so its metadata
    // (the packed StateVersionMap under "clink.state_versions") survives the
    // merge. Writing batches under it is safe: every input shares the
    // canonical field layout (validated below with check_metadata=false) and
    // the IPC writer matches batches to the stream schema by fields, not
    // metadata. Falls back to the bare canonical schema when all inputs are
    // empty. Without this, merge dropped state versions (a latent scale-down
    // bug) and broke the sharded backend's snapshot round-trip.
    //
    // Invariant: callers pass parts that share one job-level version map - the
    // scale-down parents of a single global checkpoint, or one backend's own
    // shards. The first part's metadata therefore represents them all; this
    // does NOT reconcile divergent version maps (no reachable path produces
    // them).
    std::shared_ptr<arrow::Schema> out_schema = schema;
    for (const auto& part : parts) {
        if (part.empty()) {
            continue;
        }
        auto buf = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(part.data()),
                                                   static_cast<int64_t>(part.size()));
        auto in = std::make_shared<arrow::io::BufferReader>(buf);
        auto rr = arrow::ipc::RecordBatchStreamReader::Open(in);
        if (!rr.ok()) {
            throw_arrow("merge (open reader for schema)", rr.status());
        }
        out_schema = (*rr)->schema();
        break;
    }

    auto sink_result = arrow::io::BufferOutputStream::Create();
    if (!sink_result.ok())
        throw_arrow("merge (create sink)", sink_result.status());
    auto sink = *sink_result;
    auto writer_result = arrow::ipc::MakeStreamWriter(sink, out_schema);
    if (!writer_result.ok())
        throw_arrow("merge (make writer)", writer_result.status());
    auto writer = *writer_result;

    for (const auto& part : parts) {
        if (part.empty())
            continue;
        auto buffer = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(part.data()),
                                                      static_cast<int64_t>(part.size()));
        auto input = std::make_shared<arrow::io::BufferReader>(buffer);
        auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(input);
        if (!reader_result.ok())
            throw_arrow("merge (open reader)", reader_result.status());
        auto reader = *reader_result;
        verify_snapshot_format_version(reader->schema()->metadata(),
                                       "InMemoryStateBackend merge_snapshot_bytes");
        if (!reader->schema()->Equals(*schema, /*check_metadata=*/false)) {
            throw std::runtime_error(
                "InMemoryStateBackend merge_snapshot_bytes: input schema mismatch - got " +
                reader->schema()->ToString());
        }
        std::shared_ptr<arrow::RecordBatch> batch;
        while (true) {
            if (auto s = reader->ReadNext(&batch); !s.ok()) {
                throw_arrow("merge (read batch)", s);
            }
            if (!batch)
                break;
            if (auto s = writer->WriteRecordBatch(*batch); !s.ok()) {
                throw_arrow("merge (write batch)", s);
            }
        }
    }

    if (auto s = writer->Close(); !s.ok())
        throw_arrow("merge (close writer)", s);
    auto buf_result = sink->Finish();
    if (!buf_result.ok())
        throw_arrow("merge (finish sink)", buf_result.status());
    auto buf = *buf_result;
    std::vector<std::byte> bytes(static_cast<std::size_t>(buf->size()));
    if (buf->size() > 0) {
        std::memcpy(bytes.data(), buf->data(), static_cast<std::size_t>(buf->size()));
    }
    return bytes;
}

std::set<std::pair<std::uint64_t, std::string>> InMemoryStateBackend::operator_state_keys(
    std::span<const std::byte> snapshot_bytes) {
    std::set<std::pair<std::uint64_t, std::string>> out;
    if (snapshot_bytes.empty()) {
        return out;
    }
    auto buffer =
        std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snapshot_bytes.data()),
                                        static_cast<int64_t>(snapshot_bytes.size()));
    auto input = std::make_shared<arrow::io::BufferReader>(buffer);
    auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(input);
    if (!reader_result.ok())
        throw_arrow("operator_state_keys (open reader)", reader_result.status());
    auto reader = *reader_result;
    verify_snapshot_format_version(reader->schema()->metadata(),
                                   "InMemoryStateBackend operator_state_keys");
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
        if (auto s = reader->ReadNext(&batch); !s.ok())
            throw_arrow("operator_state_keys (read batch)", s);
        if (!batch)
            break;
        const auto* op_arr = static_cast<const arrow::UInt64Array*>(batch->column(0).get());
        const auto* key_arr = static_cast<const arrow::BinaryArray*>(batch->column(1).get());
        for (int64_t i = 0; i < batch->num_rows(); ++i) {
            int32_t klen = 0;
            const uint8_t* kptr = key_arr->GetValue(i, &klen);
            if (klen == 0 || static_cast<KeyGroup>(kptr[0]) < kNumKeyGroups)
                continue;  // keyed row, not operator state
            out.emplace(
                op_arr->Value(i),
                std::string(reinterpret_cast<const char*>(kptr), static_cast<std::size_t>(klen)));
        }
    }
    return out;
}

std::vector<std::byte> InMemoryStateBackend::filter_snapshot_rows(
    std::span<const std::byte> snapshot_bytes,
    const std::function<bool(std::uint64_t op, bool keyed)>& keep,
    const char* what) {
    if (snapshot_bytes.empty()) {
        return {};
    }
    const std::string label = std::string{"InMemoryStateBackend "} + what;
    auto buffer =
        std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snapshot_bytes.data()),
                                        static_cast<int64_t>(snapshot_bytes.size()));
    auto input = std::make_shared<arrow::io::BufferReader>(buffer);
    auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(input);
    if (!reader_result.ok())
        throw_arrow(std::string{what} + " (open reader)", reader_result.status());
    auto reader = *reader_result;
    verify_snapshot_format_version(reader->schema()->metadata(), label);
    if (!reader->schema()->Equals(*snapshot_schema(), /*check_metadata=*/false)) {
        throw std::runtime_error(label + ": input schema mismatch");
    }
    // Written under the input's own schema, so its metadata (the state versions
    // and fingerprints) survives, as merge_snapshot_bytes keeps it.
    auto sink_result = arrow::io::BufferOutputStream::Create();
    if (!sink_result.ok())
        throw_arrow(std::string{what} + " (create sink)", sink_result.status());
    auto sink = *sink_result;
    auto writer_result = arrow::ipc::MakeStreamWriter(sink, reader->schema());
    if (!writer_result.ok())
        throw_arrow(std::string{what} + " (make writer)", writer_result.status());
    auto writer = *writer_result;
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
        if (auto s = reader->ReadNext(&batch); !s.ok())
            throw_arrow(std::string{what} + " (read batch)", s);
        if (!batch)
            break;
        const auto* op_arr = static_cast<const arrow::UInt64Array*>(batch->column(0).get());
        const auto* key_arr = static_cast<const arrow::BinaryArray*>(batch->column(1).get());
        // Each run of kept rows is written as a slice of the batch.
        int64_t run = -1;
        const auto write_run = [&](int64_t end) {
            if (run < 0)
                return;
            if (auto s = writer->WriteRecordBatch(*batch->Slice(run, end - run)); !s.ok())
                throw_arrow(std::string{what} + " (write batch)", s);
            run = -1;
        };
        for (int64_t i = 0; i < batch->num_rows(); ++i) {
            int32_t klen = 0;
            const uint8_t* kptr = key_arr->GetValue(i, &klen);
            const bool keyed = klen == 0 || static_cast<KeyGroup>(kptr[0]) < kNumKeyGroups;
            if (keep(op_arr->Value(i), keyed)) {
                if (run < 0)
                    run = i;
            } else {
                write_run(i);
            }
        }
        write_run(batch->num_rows());
    }
    if (auto s = writer->Close(); !s.ok())
        throw_arrow(std::string{what} + " (close writer)", s);
    auto buf_result = sink->Finish();
    if (!buf_result.ok())
        throw_arrow(std::string{what} + " (finish sink)", buf_result.status());
    const auto& buf = *buf_result;
    std::vector<std::byte> bytes(static_cast<std::size_t>(buf->size()));
    if (buf->size() > 0) {
        std::memcpy(bytes.data(), buf->data(), static_cast<std::size_t>(buf->size()));
    }
    return bytes;
}

std::vector<std::byte> InMemoryStateBackend::retain_operator_state_of(
    std::span<const std::byte> snapshot_bytes, const std::set<std::uint64_t>& operators) {
    return filter_snapshot_rows(
        snapshot_bytes,
        [&](std::uint64_t op, bool keyed) { return keyed || operators.count(op) != 0; },
        "retain_operator_state_of");
}

std::vector<std::byte> InMemoryStateBackend::drop_keyed_state_of(
    std::span<const std::byte> snapshot_bytes, const std::set<std::uint64_t>& operators) {
    return filter_snapshot_rows(
        snapshot_bytes,
        [&](std::uint64_t op, bool keyed) { return !keyed || operators.count(op) == 0; },
        "drop_keyed_state_of");
}

std::vector<std::byte> InMemoryStateBackend::remap_snapshot_operator_ids(
    std::span<const std::byte> snapshot_bytes,
    const std::map<std::uint64_t, std::uint64_t>& to_of) {
    if (snapshot_bytes.empty() || to_of.empty()) {
        return {snapshot_bytes.begin(), snapshot_bytes.end()};
    }
    auto buffer =
        std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snapshot_bytes.data()),
                                        static_cast<int64_t>(snapshot_bytes.size()));
    auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(
        std::make_shared<arrow::io::BufferReader>(buffer));
    if (!reader_result.ok())
        throw_arrow("remap_snapshot_operator_ids (open reader)", reader_result.status());
    auto reader = *reader_result;
    verify_snapshot_format_version(reader->schema()->metadata(),
                                   "InMemoryStateBackend remap_snapshot_operator_ids");
    if (!reader->schema()->Equals(*snapshot_schema(), /*check_metadata=*/false)) {
        throw std::runtime_error(
            "InMemoryStateBackend remap_snapshot_operator_ids: input schema mismatch");
    }
    // The stamps move with the rows.
    OperatorIdAliases aliases;
    for (const auto& [from, to] : to_of) {
        aliases.push_back(OperatorIdAlias{OperatorId{from}, OperatorId{to}});
    }
    std::shared_ptr<arrow::Schema> schema = reader->schema();
    if (const auto& metadata = schema->metadata(); metadata) {
        auto rewritten = std::make_shared<arrow::KeyValueMetadata>();
        for (int64_t i = 0; i < metadata->size(); ++i) {
            const auto& key = metadata->key(i);
            if (key == kStateVersionsMetadataKey) {
                rewritten->Append(
                    key,
                    remap_operators(StateVersionMap::unpack(metadata->value(i)), aliases).pack());
            } else if (key == kStateFingerprintsMetadataKey) {
                rewritten->Append(
                    key,
                    remap_operators(StateFingerprintMap::unpack(metadata->value(i)), aliases)
                        .pack());
            } else {
                rewritten->Append(key, metadata->value(i));
            }
        }
        schema = schema->WithMetadata(rewritten);
    }
    auto sink_result = arrow::io::BufferOutputStream::Create();
    if (!sink_result.ok())
        throw_arrow("remap_snapshot_operator_ids (create sink)", sink_result.status());
    auto sink = *sink_result;
    auto writer_result = arrow::ipc::MakeStreamWriter(sink, schema);
    if (!writer_result.ok())
        throw_arrow("remap_snapshot_operator_ids (make writer)", writer_result.status());
    auto writer = *writer_result;
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
        if (auto st = reader->ReadNext(&batch); !st.ok())
            throw_arrow("remap_snapshot_operator_ids (read batch)", st);
        if (!batch)
            break;
        const auto* op_arr = static_cast<const arrow::UInt64Array*>(batch->column(0).get());
        arrow::UInt64Builder ops;
        if (auto st = ops.Reserve(batch->num_rows()); !st.ok())
            throw_arrow("remap_snapshot_operator_ids (reserve)", st);
        for (int64_t i = 0; i < batch->num_rows(); ++i) {
            const auto op = op_arr->Value(i);
            const auto it = to_of.find(op);
            ops.UnsafeAppend(it == to_of.end() ? op : it->second);
        }
        std::shared_ptr<arrow::Array> new_ops;
        if (auto st = ops.Finish(&new_ops); !st.ok())
            throw_arrow("remap_snapshot_operator_ids (finish ops)", st);
        auto out = arrow::RecordBatch::Make(
            schema, batch->num_rows(), {new_ops, batch->column(1), batch->column(2)});
        if (auto st = writer->WriteRecordBatch(*out); !st.ok())
            throw_arrow("remap_snapshot_operator_ids (write batch)", st);
    }
    if (auto st = writer->Close(); !st.ok())
        throw_arrow("remap_snapshot_operator_ids (close writer)", st);
    auto buf_result = sink->Finish();
    if (!buf_result.ok())
        throw_arrow("remap_snapshot_operator_ids (finish sink)", buf_result.status());
    const auto& buf = *buf_result;
    std::vector<std::byte> bytes(static_cast<std::size_t>(buf->size()));
    if (buf->size() > 0) {
        std::memcpy(bytes.data(), buf->data(), static_cast<std::size_t>(buf->size()));
    }
    return bytes;
}

std::map<OperatorId, std::uint64_t> InMemoryStateBackend::remap_operator_ids(
    const OperatorIdAliases& aliases, OperatorIdScheme scheme) {
    std::lock_guard lock(mu_);
    std::map<OperatorId, std::uint64_t> moved;
    for (const auto& alias : aliases) {
        if (alias.from == alias.to) {
            continue;
        }
        auto it = state_.find(alias.from);
        if (it == state_.end()) {
            continue;
        }
        PerOp rows = std::move(it->second);
        state_.erase(it);
        auto& dst = state_[alias.to];
        std::uint64_t n = 0;
        for (auto& [key, value] : rows) {
            ++n;
            const bool kept = dst.find(key) == dst.end();
            if (memory_.enabled()) {
                memory_.erase(memory_key_(alias.from, key));
                if (kept) {
                    memory_.update(memory_key_(alias.to, key),
                                   key.size() + value.size() + sizeof(std::string) + sizeof(Value) +
                                       4 * sizeof(void*));
                }
            }
            if (kept) {
                dst.emplace(key, std::move(value));
            }
        }
        if (dst.empty()) {
            state_.erase(alias.to);
        }
        moved[alias.to] += n;
    }
    state_versions_ = remap_operators(state_versions_, aliases);
    state_fingerprints_ = remap_operators(state_fingerprints_, aliases);
    id_scheme_ = scheme;
    return moved;
}

std::map<std::uint64_t, std::uint64_t> InMemoryStateBackend::keyed_rows_by_operator(
    std::span<const std::byte> snapshot_bytes) {
    std::map<std::uint64_t, std::uint64_t> out;
    for (const auto& [op, counts] : rows_by_operator(snapshot_bytes)) {
        if (counts.first > 0) {
            out[op] = counts.first;
        }
    }
    return out;
}

std::map<std::uint64_t, std::string> InMemoryStateBackend::operator_names(
    std::span<const std::byte> snapshot_bytes) {
    std::map<std::uint64_t, std::string> out;
    if (snapshot_bytes.empty()) {
        return out;
    }
    auto buffer =
        std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snapshot_bytes.data()),
                                        static_cast<int64_t>(snapshot_bytes.size()));
    auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(
        std::make_shared<arrow::io::BufferReader>(buffer));
    if (!reader_result.ok()) {
        return out;
    }
    const auto& metadata = (*reader_result)->schema()->metadata();
    if (!metadata) {
        return out;
    }
    const auto idx = metadata->FindKey(kOperatorsMetadataKey);
    if (idx == -1) {
        return out;
    }
    // A description, never a decision: an entry that does not parse names
    // nothing rather than failing the restore it would only have described.
    try {
        const auto doc = config::parse(metadata->value(idx));
        if (!doc.is_array()) {
            return out;
        }
        for (const auto& entry : doc.as_array()) {
            if (!entry.is_object()) {
                continue;
            }
            const auto op = std::stoull(entry.string_or("op_id", "0"));
            const auto uid = entry.string_or("uid", "");
            const auto node = entry.string_or("node", "");
            if (op == 0 || (uid.empty() && node.empty())) {
                continue;
            }
            out[op] = uid.empty() ? "node '" + node + "'" : "uid '" + uid + "'";
        }
    } catch (const std::exception&) {
        return {};
    }
    return out;
}

std::map<std::uint64_t, std::pair<std::uint64_t, std::uint64_t>>
InMemoryStateBackend::rows_by_operator(std::span<const std::byte> snapshot_bytes) {
    std::map<std::uint64_t, std::pair<std::uint64_t, std::uint64_t>> out;
    if (snapshot_bytes.empty()) {
        return out;
    }
    auto buffer =
        std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snapshot_bytes.data()),
                                        static_cast<int64_t>(snapshot_bytes.size()));
    auto input = std::make_shared<arrow::io::BufferReader>(buffer);
    auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(input);
    if (!reader_result.ok())
        throw_arrow("rows_by_operator (open reader)", reader_result.status());
    auto reader = *reader_result;
    verify_snapshot_format_version(reader->schema()->metadata(),
                                   "InMemoryStateBackend rows_by_operator");
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
        if (auto st = reader->ReadNext(&batch); !st.ok())
            throw_arrow("rows_by_operator (read batch)", st);
        if (!batch)
            break;
        const auto* op_arr = static_cast<const arrow::UInt64Array*>(batch->column(0).get());
        const auto* key_arr = static_cast<const arrow::BinaryArray*>(batch->column(1).get());
        for (int64_t i = 0; i < batch->num_rows(); ++i) {
            int32_t klen = 0;
            const uint8_t* kptr = key_arr->GetValue(i, &klen);
            auto& counts = out[op_arr->Value(i)];
            if (klen == 0 || static_cast<KeyGroup>(kptr[0]) < kNumKeyGroups) {
                ++counts.first;
            } else {
                ++counts.second;
            }
        }
    }
    return out;
}

std::vector<std::byte> InMemoryStateBackend::extract_operator_state_bytes(
    std::span<const std::byte> snapshot_bytes,
    const std::set<std::pair<std::uint64_t, std::string>>* exclude) {
    const auto schema = snapshot_schema();

    SnapshotArrowWriter writer;

    if (!snapshot_bytes.empty()) {
        auto buffer =
            std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(snapshot_bytes.data()),
                                            static_cast<int64_t>(snapshot_bytes.size()));
        auto input = std::make_shared<arrow::io::BufferReader>(buffer);
        auto reader_result = arrow::ipc::RecordBatchStreamReader::Open(input);
        if (!reader_result.ok())
            throw_arrow("extract_operator_state (open reader)", reader_result.status());
        auto reader = *reader_result;
        verify_snapshot_format_version(reader->schema()->metadata(),
                                       "InMemoryStateBackend extract_operator_state_bytes");
        if (!reader->schema()->Equals(*schema, /*check_metadata=*/false)) {
            throw std::runtime_error(
                "InMemoryStateBackend extract_operator_state_bytes: input schema mismatch");
        }
        std::shared_ptr<arrow::RecordBatch> batch;
        while (true) {
            if (auto s = reader->ReadNext(&batch); !s.ok())
                throw_arrow("extract_operator_state (read batch)", s);
            if (!batch)
                break;
            const auto* op_arr = static_cast<const arrow::UInt64Array*>(batch->column(0).get());
            const auto* key_arr = static_cast<const arrow::BinaryArray*>(batch->column(1).get());
            const auto* val_arr = static_cast<const arrow::BinaryArray*>(batch->column(2).get());
            for (int64_t i = 0; i < batch->num_rows(); ++i) {
                int32_t klen = 0;
                const uint8_t* kptr = key_arr->GetValue(i, &klen);
                // Keep only operator-state rows: leading byte >= kNumKeyGroups
                // (the reserved kOperatorStateKeyPrefix). Keyed rows are dropped.
                if (klen == 0 || static_cast<KeyGroup>(kptr[0]) < kNumKeyGroups)
                    continue;
                // A key the caller already holds is its own, and its own is
                // authoritative: peers fill gaps, they do not overwrite.
                if (exclude != nullptr &&
                    exclude->count({op_arr->Value(i),
                                    std::string(reinterpret_cast<const char*>(kptr),
                                                static_cast<std::size_t>(klen))}) != 0) {
                    continue;
                }
                int32_t vlen = 0;
                const uint8_t* vptr = val_arr->GetValue(i, &vlen);
                writer.append(op_arr->Value(i),
                              std::string_view(reinterpret_cast<const char*>(kptr),
                                               static_cast<std::size_t>(klen)),
                              std::string_view(reinterpret_cast<const char*>(vptr),
                                               static_cast<std::size_t>(vlen)));
            }
        }
    }

    // Bare schema (no versions metadata), matching the historic output of
    // this path: the extracted operator-state rows feed a rescale merge,
    // which takes its version map from the primary parent snapshot.
    return writer.finish();
}

}  // namespace clink
