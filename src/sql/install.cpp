#include "clink/sql/install.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cmath>
#include <coroutine>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "clink/async/completion_executor.hpp"
#include "clink/cep/cep_operator.hpp"
#include "clink/cep/pattern.hpp"
#include "clink/cluster/job_planner.hpp"
#include "clink/cluster/row_layout_admission.hpp"
#include "clink/config/json.hpp"
#include "clink/connectors/capability.hpp"
#include "clink/connectors/directory_file_source.hpp"
#include "clink/connectors/file_2pc_sink.hpp"
#include "clink/connectors/file_sink.hpp"
#include "clink/connectors/file_source.hpp"
#include "clink/connectors/parquet_2pc_sink.hpp"
#include "clink/connectors/parquet_rolling_sink.hpp"
#include "clink/connectors/parquet_sink.hpp"
#include "clink/connectors/parquet_source.hpp"
#include "clink/core/hash_map.hpp"
#include "clink/http/http_client.hpp"
#include "clink/metrics/connector_metrics.hpp"
#include "clink/operators/agg_function_registry.hpp"
#include "clink/operators/async_lookup_operator.hpp"
#include "clink/operators/columnar_row_filter_operator.hpp"
#include "clink/operators/columnar_row_project_operator.hpp"
#include "clink/operators/filter_operator.hpp"
#include "clink/operators/json_predicate.hpp"
#include "clink/operators/json_value_expr.hpp"
#include "clink/operators/map_operator.hpp"
#include "clink/operators/operator_base.hpp"
#include "clink/operators/predicate_operand_exprs.hpp"
#include "clink/operators/scalar_function_registry.hpp"
#include "clink/operators/sink_operator.hpp"
#include "clink/operators/source_operator.hpp"
#include "clink/operators/udf_language_registry.hpp"
#include "clink/operators/watermark_assigner_operator.hpp"
#include "clink/queryable_state/registry.hpp"
#include "clink/runtime/async_execution_controller.hpp"
#include "clink/runtime/keyed_memory_account.hpp"
#include "clink/runtime/runtime_context.hpp"
#include "clink/sql/async_function_registry.hpp"
#include "clink/sql/blackhole_row_sink.hpp"
#include "clink/sql/cdc_keep_rows.hpp"
#include "clink/sql/delta_row_sink.hpp"
#include "clink/sql/expr_lowering.hpp"
#include "clink/sql/json_string_to_row_columnar.hpp"
#include "clink/sql/lookup_join.hpp"
#include "clink/sql/model_provider.hpp"
#include "clink/sql/parser.hpp"
#include "clink/sql/partitioned_list.hpp"
#include "clink/sql/ptf_registry.hpp"
#include "clink/sql/row.hpp"
#include "clink/sql/row_channel.hpp"
#include "clink/sql/row_columnar_batcher.hpp"
#include "clink/sql/row_columnar_output.hpp"
#include "clink/sql/row_kind.hpp"
#include "clink/sql/spill_heap.hpp"
#include "clink/sql/spill_store.hpp"
#include "clink/sql/state_ttl.hpp"
#include "clink/sql/working_set.hpp"
#include "clink/time/watermark_strategy.hpp"
#include "clink/time/window_arithmetic.hpp"

namespace clink::sql {

using clink::plugin::BuildContext;

namespace {

// Aggregate-function dispatch over a single value at a time, with
// Intern a list of column names once, at operator build. Every use of the result
// is a per-record Row key, where interning would be a hash and a probe per column
// per record - see interned_name.hpp.
inline std::vector<clink::config::InternedName> intern_names(
    const std::vector<std::string>& names) {
    std::vector<clink::config::InternedName> out;
    out.reserve(names.size());
    for (const auto& n : names) {
        out.emplace_back(n);
    }
    return out;
}

// per-(group, window) state stored alongside each output column.
struct AggSpec {
    clink::config::InternedName output_name;
    std::string fn;
    std::string input_column;  // "" for COUNT(*)
    bool distinct = false;     // COUNT(DISTINCT x) / STRING_AGG(DISTINCT x)
    std::string separator;     // STRING_AGG element separator
    double percentile = 0.0;   // PERCENTILE / APPROX_PERCENTILE fraction in [0,1]
    // When true, MIN / MAX keep a type-ordered multiset of live values so
    // a retraction (changelog delete) can recompute the extreme exactly.
    // Set only by the changelog GROUP BY, whose input may carry deletes;
    // the append-only window / OVER operators leave it false and use the
    // single-value fast path (no per-value memory).
    bool retractable = false;
    // UDAF (SQLOPT-3): set when `fn` names a registered aggregate UDF. `udaf`
    // holds the resolved accumulator closures (shared so copying an AggSpec is
    // cheap). When set, update/retract/finalize/merge dispatch to the closures
    // and the built-in AggState fields are untouched. `input_columns` is the
    // decoded argument list (input_column is the comma-joined form on the
    // plan): a UDAF takes 0..N column arguments in declaration order.
    bool is_udaf = false;
    std::shared_ptr<const clink::AggFunctionRegistry::Entry> udaf;
    std::vector<std::string> input_columns;
};

// Strict-weak ordering over JsonValue for the MIN / MAX multiset. Within
// a SQL column the values are homogeneous (all numbers or all strings),
// but the comparator is total over every JSON type so std::map stays
// well-formed: order by a type rank, then numerically / lexicographically
// within number / string (other types compare equal - MIN / MAX over them
// is not meaningful).
struct JsonValueLess {
    static int rank_(const clink::config::JsonValue& v) {
        if (v.is_null())
            return 0;
        if (v.is_bool())
            return 1;
        // #56: decimals (dec-strings) sort WITH numbers by value, not as plain
        // strings (a lexical sentinel-string compare would order MIN/MAX wrong).
        if (v.is_number() || clink::config::is_dec_string(v))
            return 2;
        if (v.is_string())
            return 3;
        return 4;  // array / object
    }
    static double as_double_(const clink::config::JsonValue& v) {
        if (clink::config::is_dec_string(v)) {
            auto d = clink::config::dec_parse(v.as_string());
            return d ? clink::config::dec_to_double(*d) : 0.0;
        }
        return v.as_number();
    }
    bool operator()(const clink::config::JsonValue& a, const clink::config::JsonValue& b) const {
        const int ra = rank_(a);
        const int rb = rank_(b);
        if (ra != rb)
            return ra < rb;
        if (ra == 2) {
            if (clink::config::is_dec_string(a) || clink::config::is_dec_string(b)) {
                auto da = clink::config::as_decimal(a);
                auto db = clink::config::as_decimal(b);
                if (da && db)
                    return clink::config::dec_compare(*da, *db) < 0;  // exact
                return as_double_(a) < as_double_(b);  // decimal vs non-integral double
            }
            return a.as_number() < b.as_number();
        }
        if (ra == 3)
            return a.as_string() < b.as_string();
        if (ra == 1)
            return static_cast<int>(a.as_bool()) < static_cast<int>(b.as_bool());
        return false;  // null / array / object: equal under this order
    }
};

// Cold aggregate members, allocated only when an aggregate family actually needs them.
//
// These five cost 128 bytes of every AggState whether or not the query uses them, and
// most queries do not: COUNT(DISTINCT) and STRING_AGG want value_counts, retractable
// MIN/MAX wants minmax_counts, PERCENTILE wants percentile_values, ARRAY_AGG wants
// array_values, a decimal SUM wants running_sum_dec, and a user-defined aggregate wants
// udaf_acc. A COUNT(*) - the shape nexmark q12 runs - touches none of them and used to
// carry all six anyway, in every group.
//
// Measured on the rig: q12 held 3.9 KB of state per group for an int64 key and a counter.
// Locally, against the real operator through the embedded engine, the same query costs
// 681 bytes per group, of which AggState at 264 bytes was the single largest item.
struct AggStateExtras {
    // COUNT(DISTINCT) and STRING_AGG: value -> multiplicity, sorted so STRING_AGG output
    // is deterministic and retraction just decrements.
    std::map<std::string, int> value_counts;
    // Retractable MIN/MAX: type-ordered value -> multiplicity, so a delete can recompute
    // the new extreme.
    std::map<clink::config::JsonValue, int, JsonValueLess> minmax_counts;
    // PERCENTILE / APPROX_PERCENTILE: live numeric values, sorted lazily at finalize.
    std::vector<double> percentile_values;
    // ARRAY_AGG: live values in insertion order.
    std::vector<clink::config::JsonValue> array_values;
    // #56 exact decimal SUM: accumulates every value exactly, in parallel with the double
    // running_sum that AVG and the variance family need.
    clink::config::Decimal running_sum_dec{};
    // UDAF: the opaque accumulator a registered aggregate UDF manages.
    clink::config::JsonValue udaf_acc{nullptr};
};

struct AggState {
    // Hot members, inline: every aggregate family reads or writes some of these.
    double running_sum = 0.0;
    double running_sum_sq = 0.0;
    std::int64_t running_count = 0;
    // MIN / MAX keep a single running value on the append-only path; the retractable path
    // additionally uses extras().minmax_counts.
    clink::config::JsonValue running_min{nullptr};
    clink::config::JsonValue running_max{nullptr};
    bool initialised = false;
    // Decimal-SUM bookkeeping. The flags stay inline (4 bytes) while the Decimal itself
    // moved to extras: the flags are read on every SUM, the value only when one is exact.
    bool sum_dec_started = false;
    bool sum_saw_decimal = false;
    bool sum_dec_complete = true;
    bool udaf_initialised = false;

    // ---- cold members -----------------------------------------------------------
    // Null until an aggregate family that needs them touches one. Access through
    // extras() to write (allocates on first use) and extras_or_null() to read.
    std::unique_ptr<AggStateExtras> cold;

    AggStateExtras& extras() {
        if (!cold) {
            cold = std::make_unique<AggStateExtras>();
        }
        return *cold;
    }
    [[nodiscard]] const AggStateExtras* extras_or_null() const noexcept { return cold.get(); }
    // Read-side default for the empty case, so a reader never allocates just to find
    // nothing. Static because every absent extras block is equivalent.
    [[nodiscard]] const AggStateExtras& extras_read() const noexcept {
        static const AggStateExtras kEmpty{};
        return cold ? *cold : kEmpty;
    }

    // AggState is copied (into and out of keyed state, and by the bucket codecs), so the
    // unique_ptr needs a deep copy rather than the deleted default.
    AggState() = default;
    ~AggState() = default;
    AggState(AggState&&) noexcept = default;
    AggState& operator=(AggState&&) noexcept = default;
    AggState(const AggState& o)
        : running_sum(o.running_sum),
          running_sum_sq(o.running_sum_sq),
          running_count(o.running_count),
          running_min(o.running_min),
          running_max(o.running_max),
          initialised(o.initialised),
          sum_dec_started(o.sum_dec_started),
          sum_saw_decimal(o.sum_saw_decimal),
          sum_dec_complete(o.sum_dec_complete),
          udaf_initialised(o.udaf_initialised),
          cold(o.cold ? std::make_unique<AggStateExtras>(*o.cold) : nullptr) {}
    AggState& operator=(const AggState& o) {
        if (this != &o) {
            AggState tmp(o);
            *this = std::move(tmp);
        }
        return *this;
    }
};

// A per-group accumulator bucket: the group-key column values plus one
// AggState per aggregate. Lifted to file scope (was nested in
// AggregateRowOp) so it can ride KeyedState<std::string, AggBucket> on the
// async/backend-backed path.
struct AggBucket {
    Row group_values;
    std::vector<AggState> agg_states;
    // The last aggregate row this group emitted (bare, no __row_kind). Only
    // populated when the operator emits a changelog (emit_changelog), so it can
    // retract the prior value (update_before) before emitting the new one.
    std::optional<Row> prior_emitted;
};

// Retained-state estimates are evaluated only when a budget is configured.
// Include cold aggregate families: one key with ARRAY_AGG can grow without
// increasing the number of groups.
std::size_t agg_state_retained_bytes(const AggState& state) {
    std::size_t bytes = sizeof(state) + state.running_min.retained_bytes() -
                        sizeof(state.running_min) + state.running_max.retained_bytes() -
                        sizeof(state.running_max);
    if (const auto* cold = state.extras_or_null()) {
        bytes += sizeof(*cold);
        for (const auto& [key, count] : cold->value_counts) {
            (void)count;
            bytes +=
                sizeof(std::pair<const std::string, int>) + 4 * sizeof(void*) + key.capacity() + 1;
        }
        for (const auto& [key, count] : cold->minmax_counts) {
            (void)count;
            bytes += sizeof(std::pair<const clink::config::JsonValue, int>) + 4 * sizeof(void*) +
                     key.retained_bytes() - sizeof(key);
        }
        bytes += cold->percentile_values.capacity() * sizeof(double);
        bytes += cold->array_values.capacity() * sizeof(clink::config::JsonValue);
        for (const auto& value : cold->array_values)
            bytes += value.retained_bytes() - sizeof(value);
        bytes += cold->udaf_acc.retained_bytes() - sizeof(cold->udaf_acc);
    }
    return bytes;
}
template <class Bucket>
std::size_t aggregate_bucket_retained_bytes(const Bucket& bucket) {
    std::size_t bytes = sizeof(bucket) + bucket.group_values.retained_bytes() -
                        sizeof(bucket.group_values) +
                        bucket.agg_states.capacity() * sizeof(AggState);
    for (const auto& state : bucket.agg_states)
        bytes += agg_state_retained_bytes(state) - sizeof(state);
    if constexpr (requires { bucket.prior_emitted; }) {
        if (bucket.prior_emitted)
            bytes += bucket.prior_emitted->retained_bytes() - sizeof(Row);
    }
    return bytes;
}

// Exact, round-trip serialisation of AggBucket so the SQL GROUP BY operator
// can hold per-group state in a StateBackend (KeyedState) instead of an
// in-memory map - the prerequisite for the async-state path and for
// checkpointed aggregates. Every AggState field is encoded; a serialisation
// bug would silently corrupt aggregates, so the end-to-end test compares the
// backend-backed path against the in-memory path across many aggregate
// functions. Layout is little-endian binary: doubles by exact bit pattern
// (no JSON-text precision loss), JsonValues via their canonical JSON text.
namespace agg_codec_detail {

inline void put_u32(std::vector<std::byte>& o, std::uint32_t v) {
    for (int i = 0; i < 4; ++i)
        o.push_back(static_cast<std::byte>((v >> (i * 8)) & 0xFF));
}
inline void put_u64(std::vector<std::byte>& o, std::uint64_t v) {
    for (int i = 0; i < 8; ++i)
        o.push_back(static_cast<std::byte>((v >> (i * 8)) & 0xFF));
}
inline void put_double(std::vector<std::byte>& o, double d) {
    std::uint64_t b = 0;
    std::memcpy(&b, &d, 8);
    put_u64(o, b);
}
inline void put_bool(std::vector<std::byte>& o, bool b) {
    o.push_back(static_cast<std::byte>(b ? 1 : 0));
}
inline void put_str(std::vector<std::byte>& o, const std::string& s) {
    put_u32(o, static_cast<std::uint32_t>(s.size()));
    for (char c : s)
        o.push_back(static_cast<std::byte>(static_cast<unsigned char>(c)));
}
inline void put_json(std::vector<std::byte>& o, const clink::config::JsonValue& v) {
    put_str(o, clink::sql::kind_preserving_json(v));
}

struct Reader {
    std::span<const std::byte> buf;
    std::size_t pos = 0;
    bool ok = true;
    bool need(std::size_t n) {
        if (pos + n > buf.size())
            ok = false;
        return ok;
    }
    std::uint32_t u32() {
        if (!need(4))
            return 0;
        std::uint32_t v = 0;
        for (int i = 0; i < 4; ++i)
            v |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(buf[pos + i])) << (i * 8);
        pos += 4;
        return v;
    }
    std::uint64_t u64() {
        if (!need(8))
            return 0;
        std::uint64_t v = 0;
        for (int i = 0; i < 8; ++i)
            v |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(buf[pos + i])) << (i * 8);
        pos += 8;
        return v;
    }
    double dbl() {
        std::uint64_t b = u64();
        double d = 0.0;
        std::memcpy(&d, &b, 8);
        return d;
    }
    bool boolean() {
        if (!need(1))
            return false;
        return static_cast<std::uint8_t>(buf[pos++]) != 0;
    }
    std::string str() {
        const std::uint32_t n = u32();
        if (!need(n))
            return {};
        std::string s(reinterpret_cast<const char*>(buf.data() + pos), n);
        pos += n;
        return s;
    }
    clink::config::JsonValue json() {
        const std::string text = str();
        if (!ok)
            return clink::config::JsonValue{nullptr};
        try {
            return clink::config::parse(text);
        } catch (...) {
            ok = false;
            return clink::config::JsonValue{nullptr};
        }
    }
};

inline void encode_agg_state(std::vector<std::byte>& o, const AggState& s) {
    put_double(o, s.running_sum);
    put_double(o, s.running_sum_sq);
    put_u64(o, static_cast<std::uint64_t>(s.running_count));
    put_json(o, s.running_min);
    put_json(o, s.running_max);
    put_bool(o, s.initialised);
    put_u32(o, static_cast<std::uint32_t>(s.extras_read().value_counts.size()));
    for (const auto& [k, v] : s.extras_read().value_counts) {
        put_str(o, k);
        put_u32(o, static_cast<std::uint32_t>(v));
    }
    put_u32(o, static_cast<std::uint32_t>(s.extras_read().minmax_counts.size()));
    for (const auto& [k, v] : s.extras_read().minmax_counts) {
        put_json(o, k);
        put_u32(o, static_cast<std::uint32_t>(v));
    }
    // exact-decimal sum: dec-string text (default Decimal -> "0").
    put_str(o,
            clink::config::make_dec_value(s.extras_read().running_sum_dec).is_string()
                ? clink::config::make_dec_value(s.extras_read().running_sum_dec).as_string()
                : std::string{});
    put_bool(o, s.sum_dec_started);
    put_bool(o, s.sum_saw_decimal);
    put_bool(o, s.sum_dec_complete);
    put_u32(o, static_cast<std::uint32_t>(s.extras_read().percentile_values.size()));
    for (double d : s.extras_read().percentile_values)
        put_double(o, d);
    put_u32(o, static_cast<std::uint32_t>(s.extras_read().array_values.size()));
    for (const auto& v : s.extras_read().array_values)
        put_json(o, v);
    put_json(o, s.extras_read().udaf_acc);
    put_bool(o, s.udaf_initialised);
}

inline AggState decode_agg_state(Reader& r) {
    AggState s;
    s.running_sum = r.dbl();
    s.running_sum_sq = r.dbl();
    s.running_count = static_cast<std::int64_t>(r.u64());
    s.running_min = r.json();
    s.running_max = r.json();
    s.initialised = r.boolean();
    for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
        std::string k = r.str();
        s.extras().value_counts[k] = static_cast<int>(r.u32());
    }
    for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
        clink::config::JsonValue k = r.json();
        s.extras().minmax_counts[k] = static_cast<int>(r.u32());
    }
    {
        const std::string dec = r.str();
        if (!dec.empty()) {
            if (auto d = clink::config::dec_parse(dec))
                s.extras().running_sum_dec = *d;
        }
    }
    s.sum_dec_started = r.boolean();
    s.sum_saw_decimal = r.boolean();
    s.sum_dec_complete = r.boolean();
    for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i)
        s.extras().percentile_values.push_back(r.dbl());
    for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i)
        s.extras().array_values.push_back(r.json());
    s.extras().udaf_acc = r.json();
    s.udaf_initialised = r.boolean();
    return s;
}

}  // namespace agg_codec_detail

inline clink::Codec<AggBucket> agg_bucket_codec() {
    using Bytes = clink::Codec<AggBucket>::Bytes;
    using BytesView = clink::Codec<AggBucket>::BytesView;
    // Single append-body shared by encode (wrap) and encode_into (direct), so
    // the zero-alloc keyed-state path is byte-identical to encode by
    // construction. encode_into appends to the caller-cleared scratch buffer.
    auto body = [](const AggBucket& b, Bytes& o) {
        clink::config::JsonValue gv{clink::sql::to_json_object(b.group_values.values)};
        agg_codec_detail::put_str(o, clink::sql::kind_preserving_json(gv));
        agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(b.agg_states.size()));
        for (const auto& s : b.agg_states)
            agg_codec_detail::encode_agg_state(o, s);
        // prior_emitted (changelog path only): a flag + the bare row JSON.
        agg_codec_detail::put_u32(o, b.prior_emitted.has_value() ? 1u : 0u);
        if (b.prior_emitted.has_value()) {
            clink::config::JsonValue pe{clink::sql::to_json_object(b.prior_emitted->values)};
            agg_codec_detail::put_str(o, clink::sql::kind_preserving_json(pe));
        }
    };
    return clink::Codec<AggBucket>{
        .encode = [body](const AggBucket& b) -> Bytes {
            Bytes o;
            body(b, o);
            return o;
        },
        .decode = [](BytesView buf) -> std::optional<AggBucket> {
            agg_codec_detail::Reader r{buf, 0, true};
            AggBucket b;
            const std::string gv_text = r.str();
            if (!r.ok)
                return std::nullopt;
            try {
                auto j = clink::config::parse(gv_text);
                if (j.is_object())
                    b.group_values.values =
                        clink::sql::row_columns_from_json(std::move(j.as_object()));
            } catch (...) {
                return std::nullopt;
            }
            const std::uint32_t n = r.u32();
            b.agg_states.reserve(n);
            for (std::uint32_t i = 0; i < n && r.ok; ++i)
                b.agg_states.push_back(agg_codec_detail::decode_agg_state(r));
            if (!r.ok)
                return std::nullopt;
            if (r.u32() == 1) {
                const std::string pe_text = r.str();
                if (!r.ok)
                    return std::nullopt;
                try {
                    auto j = clink::config::parse(pe_text);
                    Row pr;
                    if (j.is_object())
                        pr.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
                    b.prior_emitted = std::move(pr);
                } catch (...) {
                    return std::nullopt;
                }
            }
            return b;
        },
        .encode_into = body,
    };
}

// Key a value for the multiplicity map. STRING_AGG joins the raw text
// (strings unquoted); COUNT(DISTINCT) keys on the canonical
// serialization so 1 and "1" stay distinct.
inline std::string agg_value_key(const clink::config::JsonValue& v, const AggSpec& spec) {
    // #56: a decimal keys on its scale-invariant canonical text (1.10 == 1.1),
    // and string_agg joins that clean text form (sentinel stripped).
    if (clink::config::is_dec_string(v)) {
        if (auto d = clink::config::as_decimal(v))
            return clink::config::dec_canonical_key(*d);
    }
    if (spec.fn == "string_agg") {
        if (v.is_string())
            return v.as_string();
        // Joined text, not JSON: a NaN or infinity is named, as a person reads it.
        if (v.is_number() && !std::isfinite(v.as_number()))
            return std::string{clink::config::non_finite_name(v.as_number())};
        return v.serialize(0);
    }
    return v.serialize(0);
}

// #56: numeric value as a double for the double-accumulating aggregates
// (AVG / variance), tolerating a dec-string operand (would otherwise crash on
// as_number). Returns nullopt for non-numeric / null.
inline std::optional<double> agg_numeric_double(const clink::config::JsonValue& v) {
    return clink::operators::value_expr_detail::numeric_as_double(v);
}

// #56: parse a "name:scale,name:scale,..." param into a column -> scale map
// (used by the schema-aware Row source + sinks to tag/quantise DECIMAL columns).
inline std::map<std::string, int> parse_decimal_columns(const std::string& csv) {
    std::map<std::string, int> out;
    std::size_t pos = 0;
    while (pos < csv.size()) {
        const std::size_t comma = csv.find(',', pos);
        const std::string entry = csv.substr(pos, comma - pos);
        const std::size_t colon = entry.rfind(':');
        if (colon != std::string::npos) {
            try {
                out[entry.substr(0, colon)] = std::stoi(entry.substr(colon + 1));
            } catch (...) {
            }
        }
        if (comma == std::string::npos)
            break;
        pos = comma + 1;
    }
    return out;
}

// The json_non_finite param of an op that writes JSON for a reader other than
// clink: how a NaN or infinity is written. Absent means null; any value but
// 'null' or 'string' fails the build, naming the op.
inline clink::config::NonFinite json_non_finite_param(const BuildContext& ctx,
                                                      std::string_view op) {
    return clink::config::require_non_finite_option(
        ctx.param_or(std::string{clink::config::kJsonNonFiniteOption}, "null"), op);
}

// Decode the optional distinct / separator fields shared by every
// aggregate-bearing operator factory (group-by, tumbling / hopping /
// session / cumulate windows).
// Built-in aggregate names. A UDAF must never shadow one (else dispatch would
// route a built-in through the UDAF path), so decode_agg_extras only resolves a
// UDAF for a name NOT in this set. Mirrors the binder's is_aggregate_fn_name
// literal set.
inline bool is_builtin_agg_fn(const std::string& fn) {
    return fn == "sum" || fn == "count" || fn == "min" || fn == "max" || fn == "avg" ||
           fn == "stddev" || fn == "stddev_pop" || fn == "stddev_samp" || fn == "variance" ||
           fn == "var_pop" || fn == "var_samp" || fn == "string_agg" || fn == "listagg" ||
           fn == "percentile" || fn == "approx_percentile" || fn == "array_agg" || fn == "collect";
}

inline void decode_agg_extras(const clink::config::JsonValue& entry, AggSpec& spec) {
    if (entry.contains("distinct") && entry.at("distinct").is_bool())
        spec.distinct = entry.at("distinct").as_bool();
    if (entry.contains("separator") && entry.at("separator").is_string())
        spec.separator = entry.at("separator").as_string();
    if (entry.contains("percentile") && entry.at("percentile").is_number())
        spec.percentile = entry.at("percentile").as_number();
    // UDAF (SQLOPT-3): resolve a registered aggregate UDF by name (single seam;
    // every aggregate factory calls this right after setting spec.fn and
    // spec.input_column). Built-in names are never treated as UDAFs.
    if (!is_builtin_agg_fn(spec.fn)) {
        if (auto e = clink::AggFunctionRegistry::global().lookup(spec.fn)) {
            spec.is_udaf = true;
            spec.udaf = std::make_shared<const clink::AggFunctionRegistry::Entry>(std::move(*e));
            // Multi-arg UDAF: the binder joins the argument columns with ','
            // into the plan's input_column; decode the list once here. A
            // no-arg UDAF decodes to an empty list.
            spec.input_columns.clear();
            std::size_t pos = 0;
            while (pos <= spec.input_column.size() && !spec.input_column.empty()) {
                const auto comma = spec.input_column.find(',', pos);
                if (comma == std::string::npos) {
                    spec.input_columns.push_back(spec.input_column.substr(pos));
                    break;
                }
                spec.input_columns.push_back(spec.input_column.substr(pos, comma - pos));
                pos = comma + 1;
            }
        }
    }
}

// Gather a UDAF's argument values from the row in declaration order. Returns
// nullopt when any argument is NULL or missing: a multi-arg aggregate skips a
// row when ANY aggregated expression is null (the multi-column analogue of
// the single-arg NULL-skip convention). A no-arg UDAF returns an empty vector
// for every row, so it folds each one.
inline std::optional<std::vector<clink::config::JsonValue>> udaf_args_of(const AggSpec& spec,
                                                                         const Row& row) {
    std::vector<clink::config::JsonValue> args;
    args.reserve(spec.input_columns.size());
    for (const auto& col : spec.input_columns) {
        auto it = row.values.find(col);
        if (it == row.values.end() || it->second.is_null()) {
            return std::nullopt;
        }
        args.push_back(it->second);
    }
    return args;
}

// Multiplicity-map key for DISTINCT UDAF dedup: the canonically serialised
// argument tuple, so ("a", 1) and ("a1",) can never collide.
inline std::string udaf_distinct_key(const std::vector<clink::config::JsonValue>& args) {
    clink::config::JsonArray arr;
    arr.reserve(args.size());
    for (const auto& a : args) {
        arr.push_back(a);
    }
    return clink::config::JsonValue{std::move(arr)}.serialize(0);
}

// Lazily initialise a UDAF accumulator the first time a group/window touches it,
// so finalize/merge over an empty group still see a well-formed init() value.
inline void ensure_udaf_init(AggState& st, const clink::AggFunctionRegistry::Entry& e) {
    if (!st.udaf_initialised) {
        st.extras().udaf_acc = e.init();
        st.udaf_initialised = true;
    }
}

inline bool is_percentile_fn(const std::string& fn) {
    return fn == "percentile" || fn == "approx_percentile";
}

inline bool splits_aggregate_values(const AggSpec& spec) {
    return !spec.is_udaf &&
           ((spec.fn == "count" && spec.distinct && !spec.input_column.empty()) ||
            ((spec.fn == "min" || spec.fn == "max") && spec.retractable) ||
            is_percentile_fn(spec.fn) || spec.fn == "string_agg" || spec.fn == "array_agg");
}

// The sample-variance family (stddev / variance / *_samp) divides by
// n-1; the population family (*_pop) divides by n.
inline bool is_variance_fn(const std::string& fn) {
    return fn == "stddev" || fn == "stddev_pop" || fn == "stddev_samp" || fn == "variance" ||
           fn == "var_pop" || fn == "var_samp";
}

// WS3 (within-batch group-by): a batch-foldable aggregate is commutative,
// associative, and order-insensitive with no per-value memory, so folding a
// group's rows in any order and emitting once equals N sequential update_agg
// calls. Explicit allowlist: SUM / COUNT / AVG / the variance family /
// non-retractable MIN/MAX. The unsafe class keeps per-value state or is
// order/identity-sensitive and MUST stay per-row: STRING_AGG / LISTAGG /
// ARRAY_AGG (arrival order + text), PERCENTILE (value set), DISTINCT (value
// set), retractable MIN/MAX (multiset for deletes), and UDAFs (opaque, no
// associativity guarantee).
inline bool is_batch_foldable(const AggSpec& spec) {
    if (spec.is_udaf || spec.distinct) {
        return false;
    }
    const std::string& fn = spec.fn;
    if (fn == "sum" || fn == "count" || fn == "avg") {
        return true;
    }
    if (is_variance_fn(fn)) {
        return true;
    }
    return (fn == "min" || fn == "max") && !spec.retractable;
}

// Subtract one input row's column value from the running
// accumulator. Mirrors update_agg but inverted for SUM / COUNT / AVG.
// MIN and MAX retraction needs a multiset of seen values, which we
// don't track; for those functions retraction is a no-op (the
// running min/max may be stale until the next non-retracting input).
void retract_agg(AggState& st, const AggSpec& spec, const Row& row) {
    if (spec.is_udaf) {
        // A UDAF can only retract if it supplied a retract closure. Receiving a
        // changelog delete without one would silently corrupt the accumulator,
        // so reject clearly (retract_agg is reached only from the changelog
        // GROUP BY; window/OVER ops never call it).
        if (!spec.udaf->has_retract()) {
            throw std::runtime_error(
                "UDAF '" + spec.fn +
                "' received a changelog delete but has no retract closure; register a retract "
                "closure or use it only on append-only / windowed input");
        }
        ensure_udaf_init(st, *spec.udaf);
        auto args = udaf_args_of(spec, row);
        if (!args.has_value())
            return;
        if (spec.distinct) {
            // The accumulator folded each distinct tuple exactly once, so
            // retract only when the LAST live occurrence of the tuple goes.
            auto& vcs = st.extras().value_counts;
            auto vc = vcs.find(udaf_distinct_key(*args));
            if (vc == vcs.end())
                return;  // never accumulated; nothing to undo
            if (--vc->second > 0)
                return;  // other live occurrences keep the tuple folded
            st.extras().value_counts.erase(vc);
        }
        st.extras().udaf_acc = spec.udaf->retract(std::move(st.extras_read().udaf_acc), *args);
        return;
    }
    // Decrement the multiplicity map and erase a value at zero (used by
    // COUNT(DISTINCT) and STRING_AGG).
    auto retract_value = [&st](const std::string& key) {
        auto vc = st.extras().value_counts.find(key);
        if (vc != st.extras().value_counts.end() && --vc->second <= 0) {
            st.extras().value_counts.erase(vc);
        }
    };
    if (spec.fn == "count") {
        if (spec.input_column.empty()) {
            if (st.running_count > 0)
                --st.running_count;
            return;
        }
        auto it = row.values.find(spec.input_column);
        if (it != row.values.end() && !it->second.is_null()) {
            if (spec.distinct) {
                retract_value(agg_value_key(it->second, spec));
            } else if (st.running_count > 0) {
                --st.running_count;
            }
        }
        return;
    }
    auto it = row.values.find(spec.input_column);
    if (it == row.values.end() || it->second.is_null())
        return;
    const auto& v = it->second;
    if (spec.fn == "string_agg") {
        retract_value(agg_value_key(v, spec));
        return;
    }
    if (is_percentile_fn(spec.fn)) {
        if (const auto ranked = agg_numeric_double(v)) {
            auto& pv = st.extras().percentile_values;
            auto found = std::find(pv.begin(), pv.end(), *ranked);
            if (found != pv.end())
                pv.erase(found);
        }
        return;
    }
    if (spec.fn == "array_agg") {
        // Remove one occurrence matching the deleted value (serialized
        // equality, so 1 and "1" stay distinct). Insertion order of the
        // survivors is preserved.
        auto& av = st.extras().array_values;
        const std::string key = v.serialize(0);
        auto found = std::find_if(av.begin(), av.end(), [&key](const clink::config::JsonValue& x) {
            return x.serialize(0) == key;
        });
        if (found != av.end())
            av.erase(found);
        return;
    }
    if (spec.fn == "sum" || spec.fn == "avg") {
        if (v.is_number() && !v.is_integral_number()) {
            // Mirrors update_agg: a double leaves the exact sum alone and clears
            // sum_dec_complete. A state an earlier release wrote can hold whole
            // doubles in the exact sum, marked complete; were this one taken off
            // the double running_sum only, that exact sum, still holding it,
            // would be the result.
            st.running_sum -= v.as_number();
            st.sum_dec_complete = false;
        } else if (auto dv = clink::config::as_decimal(v)) {  // #56: mirror the exact decimal sum
            if (st.sum_dec_started) {
                if (auto s = clink::config::dec_sub(st.extras_read().running_sum_dec, *dv))
                    st.extras().running_sum_dec = *s;
                else
                    st.sum_dec_complete = false;
            }
            st.running_sum -= clink::config::dec_to_double(*dv);
        }
        if (st.running_count > 0)
            --st.running_count;
        return;
    }
    if (is_variance_fn(spec.fn)) {
        if (auto d = agg_numeric_double(v)) {
            st.running_sum -= *d;
            st.running_sum_sq -= *d * *d;
        }
        if (st.running_count > 0)
            --st.running_count;
        return;
    }
    if (spec.fn == "min" || spec.fn == "max") {
        // Retractable MIN / MAX: drop one occurrence of the deleted value
        // from the multiset; finalize then reads the new extreme from the
        // remaining live values. (On the non-retractable path retract_agg
        // is never called - only the changelog GROUP BY retracts, and it
        // sets retractable.)
        if (spec.retractable) {
            auto mc = st.extras().minmax_counts.find(v);
            if (mc != st.extras().minmax_counts.end() && --mc->second <= 0) {
                st.extras().minmax_counts.erase(mc);
            }
        }
        return;
    }
}

// Update accumulator state with one input row's column value.
void update_agg(AggState& st, const AggSpec& spec, const Row& row) {
    if (spec.is_udaf) {
        ensure_udaf_init(st, *spec.udaf);
        auto args = udaf_args_of(spec, row);
        if (!args.has_value())
            return;  // NULL-skip, matching the built-in convention
        if (spec.distinct) {
            // Fold each distinct argument tuple exactly once; further
            // occurrences only bump the multiplicity for retraction.
            if (++st.extras().value_counts[udaf_distinct_key(*args)] != 1)
                return;
        }
        st.extras().udaf_acc = spec.udaf->accumulate(std::move(st.extras_read().udaf_acc), *args);
        return;
    }
    if (spec.fn == "count") {
        if (spec.input_column.empty()) {
            ++st.running_count;
            return;
        }
        // COUNT(col): count only when col is non-null. COUNT(DISTINCT
        // col) tracks per-value multiplicity instead.
        auto it = row.values.find(spec.input_column);
        if (it != row.values.end() && !it->second.is_null()) {
            if (spec.distinct) {
                ++st.extras().value_counts[agg_value_key(it->second, spec)];
            } else {
                ++st.running_count;
            }
        }
        return;
    }
    auto it = row.values.find(spec.input_column);
    if (it == row.values.end() || it->second.is_null())
        return;
    const auto& v = it->second;
    if (spec.fn == "string_agg") {
        ++st.extras().value_counts[agg_value_key(v, spec)];
        return;
    }
    if (is_percentile_fn(spec.fn)) {
        // Ranked by value: a number, or a DECIMAL (a tagged string) as its double.
        if (const auto ranked = agg_numeric_double(v))
            st.extras().percentile_values.push_back(*ranked);
        return;
    }
    if (spec.fn == "array_agg") {
        // Append in arrival order; DISTINCT dedup happens at finalize so
        // retraction stays a simple erase-one-occurrence.
        st.extras().array_values.push_back(v);
        return;
    }
    if (spec.fn == "sum" || spec.fn == "avg") {
        if (v.is_number() && !v.is_integral_number()) {
            // A double sums as a double, whole or not: SUM over a DOUBLE or REAL
            // column is a DOUBLE. Clearing sum_dec_complete makes the double
            // running_sum the result, as the columnar fold of a double column
            // does. Checked before as_decimal, which takes a whole double as an
            // integer: through it 9.0 + 3.0 summed to the integer 12, and
            // SUM(x) / 8 gave 1 where SQL gives 1.5.
            st.running_sum += v.as_number();
            st.sum_dec_complete = false;
        } else if (auto dv = clink::config::as_decimal(v)) {
            // #56: accumulate an EXACT decimal sum (covers decimals and integers)
            // alongside the double running_sum used by AVG.
            if (st.sum_dec_started) {
                if (auto s = clink::config::dec_add(st.extras_read().running_sum_dec, *dv))
                    st.extras().running_sum_dec = *s;
                else
                    st.sum_dec_complete = false;  // overflow -> fall back to double for the result
            } else {
                st.extras().running_sum_dec = *dv;
                st.sum_dec_started = true;
            }
            if (clink::config::is_dec_string(v))
                st.sum_saw_decimal = true;
            st.running_sum += clink::config::dec_to_double(*dv);
        }
        ++st.running_count;
        return;
    }
    if (is_variance_fn(spec.fn)) {
        if (auto d = agg_numeric_double(v)) {
            st.running_sum += *d;
            st.running_sum_sq += *d * *d;
        }
        ++st.running_count;
        return;
    }
    if (spec.fn == "min" || spec.fn == "max") {
        if (spec.retractable) {
            // Retractable path: track every live value so a later delete
            // can recompute the extreme. finalize reads begin()/rbegin().
            ++st.extras().minmax_counts[v];
            return;
        }
        const bool is_min = spec.fn == "min";
        auto& running = is_min ? st.running_min : st.running_max;
        bool replace = !st.initialised;
        if (!replace) {
            // #56: decimal-aware comparison (a lexical compare of dec-strings
            // would order MIN/MAX wrong).
            if (clink::config::is_dec_string(v) || clink::config::is_dec_string(running)) {
                auto dv = clink::config::as_decimal(v);
                auto dr = clink::config::as_decimal(running);
                if (dv && dr) {
                    const int c = clink::config::dec_compare(*dv, *dr);
                    replace = is_min ? c < 0 : c > 0;
                }
            } else if (v.is_number() && running.is_number()) {
                replace = is_min ? v.as_number() < running.as_number()
                                 : v.as_number() > running.as_number();
            } else if (v.is_string() && running.is_string()) {
                replace = is_min ? v.as_string() < running.as_string()
                                 : v.as_string() > running.as_string();
            }
        }
        if (replace) {
            running = v;
            st.initialised = true;
        }
        return;
    }
}

// Finalise a per-(group, window) AggState into a JsonValue for the
// final output Row.
clink::config::JsonValue finalize_agg(const AggState& st, const AggSpec& spec) {
    if (spec.is_udaf) {
        // Empty group/window (never accumulated): result over a fresh init().
        if (!st.udaf_initialised) {
            return spec.udaf->result(spec.udaf->init());
        }
        return spec.udaf->result(st.extras_read().udaf_acc);
    }
    if (spec.fn == "count") {
        if (spec.distinct) {
            return clink::config::JsonValue{
                static_cast<std::int64_t>(st.extras_read().value_counts.size())};
        }
        return clink::config::JsonValue{static_cast<std::int64_t>(st.running_count)};
    }
    if (is_percentile_fn(spec.fn)) {
        if (st.extras_read().percentile_values.empty())
            return clink::config::JsonValue{nullptr};
        std::vector<double> sorted = st.extras_read().percentile_values;
        std::sort(sorted.begin(), sorted.end());
        // PERCENTILE_CONT semantics: linear interpolation between the two
        // closest ranks. approx_percentile uses the same exact path here
        // (the "approx" affordance is reserved for a future sketch backend
        // on very large groups; for streaming-correctness it returns the
        // exact value).
        const double idx = spec.percentile * static_cast<double>(sorted.size() - 1);
        const auto lo = static_cast<std::size_t>(std::floor(idx));
        const auto hi = static_cast<std::size_t>(std::ceil(idx));
        const double w = idx - static_cast<double>(lo);
        return clink::config::JsonValue{sorted[lo] + (sorted[hi] - sorted[lo]) * w};
    }
    if (spec.fn == "array_agg") {
        // SQL ARRAY_AGG over zero (non-null) rows is NULL, matching
        // PostgreSQL. DISTINCT dedups on serialized equality, keeping the
        // first occurrence so order stays deterministic.
        if (st.extras_read().array_values.empty())
            return clink::config::JsonValue{nullptr};
        clink::config::JsonArray arr;
        if (spec.distinct) {
            std::set<std::string> seen;
            for (const auto& val : st.extras_read().array_values) {
                if (seen.insert(val.serialize(0)).second)
                    arr.push_back(val);
            }
        } else {
            arr.assign(st.extras_read().array_values.begin(), st.extras_read().array_values.end());
        }
        return clink::config::JsonValue{std::move(arr)};
    }
    if (spec.fn == "string_agg") {
        if (st.extras_read().value_counts.empty())
            return clink::config::JsonValue{nullptr};
        std::string out;
        bool first = true;
        for (const auto& [key, count] : st.extras_read().value_counts) {
            const int reps = spec.distinct ? 1 : count;
            for (int i = 0; i < reps; ++i) {
                if (!first)
                    out += spec.separator;
                out += key;
                first = false;
            }
        }
        return clink::config::JsonValue{out};
    }
    if (spec.fn == "sum") {
        // SUM over zero non-NULL inputs is NULL, not 0 (ISO; Postgres and
        // DuckDB agree). running_count only moves on non-NULL accumulates,
        // so 0 means "never saw a value" - the same signal AVG and the
        // variance family already key their NULL on. Found by the
        // differential oracle: an accumulator seeded with 0 passes every
        // self-referential test, because the tests were written by the
        // same hands that seeded it.
        if (st.running_count == 0)
            return clink::config::JsonValue{nullptr};
        // The exact 128-bit accumulator (running_sum_dec) covers integers and
        // decimals; it is authoritative unless a double was summed or retracted
        // (SUM over a DOUBLE is a DOUBLE, whole values included) or it overflowed
        // 128-bit (either clears sum_dec_complete). A state an earlier release
        // wrote holds whole doubles in it, marked complete, so a group restored
        // from one emits the exact integer, as that release did, until it folds
        // or retracts its next double.
        if (st.sum_dec_started && st.sum_dec_complete) {
            if (st.sum_saw_decimal)
                return clink::config::make_dec_value(
                    st.extras_read().running_sum_dec);  // exact decimal
            // All-integer SUM is a BIGINT: the exact int64 when it fits, never
            // rounded through a double (past 2^53 the old running-double path
            // lost precision), and NULL past the int64 range, as integer
            // overflow is in SQL arithmetic. It used to be the exact DECIMAL,
            // which a BIGINT column then held as NULL anyway.
            if (auto i = clink::config::dec_to_int64(st.extras_read().running_sum_dec))
                return clink::config::JsonValue{*i};
            return clink::config::JsonValue{nullptr};
        }
        // A DECIMAL sum whose exact total overflowed is NULL, as DECIMAL
        // arithmetic is; the double beside it is not of the declared type.
        if (st.sum_dec_started && st.sum_saw_decimal)
            return clink::config::JsonValue{nullptr};
        // A double was summed: the double running_sum is the answer.
        return clink::config::JsonValue{st.running_sum};
    }
    if (spec.fn == "avg") {
        if (st.running_count == 0)
            return clink::config::JsonValue{nullptr};
        return clink::config::JsonValue{st.running_sum / static_cast<double>(st.running_count)};
    }
    if (spec.fn == "min") {
        if (spec.retractable) {
            return st.extras_read().minmax_counts.empty()
                       ? clink::config::JsonValue{nullptr}
                       : st.extras_read().minmax_counts.begin()->first;
        }
        return st.running_min;
    }
    if (spec.fn == "max") {
        if (spec.retractable) {
            return st.extras_read().minmax_counts.empty()
                       ? clink::config::JsonValue{nullptr}
                       : st.extras_read().minmax_counts.rbegin()->first;
        }
        return st.running_max;
    }
    if (is_variance_fn(spec.fn)) {
        const std::int64_t n = st.running_count;
        const bool sample = spec.fn == "stddev" || spec.fn == "stddev_samp" ||
                            spec.fn == "variance" || spec.fn == "var_samp";
        if (n == 0 || (sample && n < 2))
            return clink::config::JsonValue{nullptr};
        const double mean = st.running_sum / static_cast<double>(n);
        // sum of squared deviations = sum_sq - n*mean^2 (guard tiny
        // negative from floating-point cancellation).
        double ss = st.running_sum_sq - static_cast<double>(n) * mean * mean;
        if (ss < 0.0)
            ss = 0.0;
        const double denom = sample ? static_cast<double>(n - 1) : static_cast<double>(n);
        const double var = ss / denom;
        const bool is_stddev =
            spec.fn == "stddev" || spec.fn == "stddev_pop" || spec.fn == "stddev_samp";
        return clink::config::JsonValue{is_stddev ? std::sqrt(var) : var};
    }
    return clink::config::JsonValue{nullptr};
}

// --- WS6 columnar aggregate kernel (shared by GROUP BY + window ops) ---------
// One aggregate's input column resolved to its typed Arrow array(s) once per
// batch. value() reads a numeric cell as a double, matching read_cell's widening
// (int32->int64, float->double) and the row path's double accumulation. The
// decimal path is handled separately in vectorised_fold_slice (exact Decimal128).
struct VecAggCol {
    const arrow::Array* base = nullptr;
    const arrow::Int64Array* i64 = nullptr;
    const arrow::Int32Array* i32 = nullptr;
    const arrow::DoubleArray* f64 = nullptr;
    const arrow::FloatArray* f32 = nullptr;
    const arrow::Decimal128Array* dec = nullptr;
    int dec_scale = 0;
    double value(std::int64_t i) const {
        if (i64 != nullptr) {
            return static_cast<double>(i64->Value(i));
        }
        if (i32 != nullptr) {
            return static_cast<double>(i32->Value(i));
        }
        if (f64 != nullptr) {
            return f64->Value(i);
        }
        if (f32 != nullptr) {
            return static_cast<double>(f32->Value(i));
        }
        return 0.0;  // unreachable: aggs_vectorisable validated the type
    }
    // Typed JsonValue for row i, byte-identical to read_cell for the numeric
    // types - used by MIN/MAX so finalize_agg returns the input's type (an int64
    // column's MAX is an int64, not a double). Caller checks IsNull first.
    clink::config::JsonValue read_json(std::int64_t i) const {
        if (i64 != nullptr) {
            return clink::config::JsonValue{i64->Value(i)};
        }
        if (i32 != nullptr) {
            return clink::config::JsonValue{static_cast<std::int64_t>(i32->Value(i))};
        }
        if (f64 != nullptr) {
            return clink::config::JsonValue{f64->Value(i)};
        }
        if (f32 != nullptr) {
            return clink::config::JsonValue{static_cast<double>(f32->Value(i))};
        }
        return clink::config::JsonValue{};  // unreachable for MIN/MAX (numeric only)
    }
};

// Is `id` a numeric Arrow type the kernel can fold (excludes decimal/string/bool)?
inline bool is_vectorisable_numeric(arrow::Type::type id) {
    return id == arrow::Type::INT64 || id == arrow::Type::INT32 || id == arrow::Type::DOUBLE ||
           id == arrow::Type::FLOAT;
}

// True iff EVERY aggregate folds column-at-a-time for this batch's column types:
// COUNT (any input), SUM/AVG/variance over int64/int32/double/float/decimal128,
// and NON-retractable MIN/MAX over int64/int32/double/float. string_agg,
// array_agg, percentile, distinct, udaf, retractable MIN/MAX, decimal MIN/MAX
// -> false (row path).
// Read an event-time column EXACTLY.
//
// as_number() returns a double, and a double carries 53 bits of mantissa, so any
// integer above 2^53 (about 9.0e15) is silently rounded. Epoch MILLISECONDS are
// around 1.7e12 and survive that, which is why every test and every benchmark
// passed - but epoch NANOSECONDS are around 1.7e18 and do not, so a
// nanosecond-resolution timestamp column was being bucketed by a rounded value.
// An integral JsonValue already holds the full int64; read it.
[[nodiscard]] inline std::int64_t event_time_of(const clink::config::JsonValue& v) {
    return v.is_integral_number() ? v.as_int() : static_cast<std::int64_t>(v.as_number());
}

inline bool aggs_vectorisable(const std::vector<AggSpec>& aggs, const arrow::RecordBatch& rb) {
    for (const auto& a : aggs) {
        // DISTINCT and UDAF are never column-foldable (the kernel drives only the
        // scalar accumulators, not extras().value_counts / the udaf accumulator), matching
        // is_batch_foldable's first check. Critical for the WINDOW path, which
        // gates ONLY on this (the GROUP BY path is also gated on
        // batch_fold_eligible_): without this, a windowed COUNT(DISTINCT) would
        // fold via running_count and finalize to 0.
        if (a.distinct || a.is_udaf) {
            return false;
        }
        if (a.fn == "count") {
            continue;
        }
        if (a.fn == "sum" || a.fn == "avg" || is_variance_fn(a.fn)) {
            if (a.input_column.empty()) {
                return false;
            }
            const int idx = rb.schema()->GetFieldIndex(a.input_column);
            if (idx < 0) {
                return false;
            }
            const auto id = rb.schema()->field(idx)->type()->id();
            // SUM/AVG/variance also fold an exact-decimal column (increment 3).
            if (!is_vectorisable_numeric(id) && id != arrow::Type::DECIMAL128) {
                return false;
            }
            continue;
        }
        if (a.fn == "min" || a.fn == "max") {
            // Non-retractable numeric MIN/MAX only. GROUP BY marks MIN/MAX
            // retractable (multiset-for-deletes path), so it stays row-path there;
            // window/session MIN/MAX are non-retractable and fold here. DECIMAL /
            // string MIN/MAX keep the row path (type-aware compare).
            if (a.retractable || a.input_column.empty()) {
                return false;
            }
            const int idx = rb.schema()->GetFieldIndex(a.input_column);
            if (idx < 0 || !is_vectorisable_numeric(rb.schema()->field(idx)->type()->id())) {
                return false;
            }
            continue;
        }
        return false;  // string_agg, array_agg, percentile, listagg
    }
    return true;
}

// Resolve each aggregate's input column to typed Arrow arrays once per batch.
inline std::vector<VecAggCol> resolve_vec_agg_cols(const std::vector<AggSpec>& aggs,
                                                   const arrow::RecordBatch& rb) {
    std::vector<VecAggCol> cols(aggs.size());
    for (std::size_t ai = 0; ai < aggs.size(); ++ai) {
        if (aggs[ai].input_column.empty()) {
            continue;  // COUNT(*)
        }
        const int idx = rb.schema()->GetFieldIndex(aggs[ai].input_column);
        if (idx < 0) {
            continue;
        }
        VecAggCol& c = cols[ai];
        c.base = rb.column(idx).get();
        c.i64 = dynamic_cast<const arrow::Int64Array*>(c.base);
        c.i32 = dynamic_cast<const arrow::Int32Array*>(c.base);
        c.f64 = dynamic_cast<const arrow::DoubleArray*>(c.base);
        c.f32 = dynamic_cast<const arrow::FloatArray*>(c.base);
        c.dec = dynamic_cast<const arrow::Decimal128Array*>(c.base);
        if (c.dec != nullptr) {
            c.dec_scale = static_cast<const arrow::Decimal128Type&>(*c.base->type()).scale();
        }
    }
    return cols;
}

// Fold the records at `idxs` into `states` (one AggState per aggregate)
// column-at-a-time, byte-identical to update_agg over the vectorisable set:
// COUNT(*) = slice size, COUNT(col) = non-null count, SUM/AVG/variance skip nulls
// and accumulate the double (and, for decimal SUM/AVG, the exact extras().running_sum_dec).
inline void vectorised_fold_slice(const std::vector<AggSpec>& aggs,
                                  const std::vector<VecAggCol>& cols,
                                  const std::vector<std::int64_t>& idxs,
                                  std::vector<AggState>& states) {
    for (std::size_t ai = 0; ai < aggs.size(); ++ai) {
        const auto& a = aggs[ai];
        AggState& st = states[ai];
        const VecAggCol& ac = cols[ai];
        if (a.fn == "count" && a.input_column.empty()) {
            st.running_count += static_cast<std::int64_t>(idxs.size());
        } else if (a.fn == "count") {
            for (const std::int64_t i : idxs) {
                if (ac.base != nullptr && !ac.base->IsNull(i)) {
                    ++st.running_count;
                }
            }
        } else if (a.fn == "min" || a.fn == "max") {
            // Non-retractable numeric MIN/MAX (aggs_vectorisable admits only those):
            // numeric compare, store the typed JsonValue so finalize_agg returns the
            // input's type. Mirrors update_agg's non-retractable numeric branch.
            const bool is_min = (a.fn == "min");
            clink::config::JsonValue& running = is_min ? st.running_min : st.running_max;
            for (const std::int64_t i : idxs) {
                if (ac.base == nullptr || ac.base->IsNull(i)) {
                    continue;
                }
                const auto v = ac.read_json(i);
                bool replace = !st.initialised;
                if (!replace && v.is_number() && running.is_number()) {
                    replace = is_min ? v.as_number() < running.as_number()
                                     : v.as_number() > running.as_number();
                }
                if (replace) {
                    running = v;
                    st.initialised = true;
                }
            }
        } else if (ac.dec != nullptr) {
            const bool variance = is_variance_fn(a.fn);
            for (const std::int64_t i : idxs) {
                if (ac.dec->IsNull(i)) {
                    continue;
                }
                const clink::config::Decimal dv{arrow::Decimal128(ac.dec->GetValue(i)),
                                                ac.dec_scale};
                const double d = clink::config::dec_to_double(dv);
                if (variance) {
                    st.running_sum += d;
                    st.running_sum_sq += d * d;
                } else {
                    if (!st.sum_dec_started) {
                        st.extras().running_sum_dec = dv;
                        st.sum_dec_started = true;
                    } else if (auto s =
                                   clink::config::dec_add(st.extras_read().running_sum_dec, dv)) {
                        st.extras().running_sum_dec = *s;
                    } else {
                        st.sum_dec_complete = false;
                    }
                    st.sum_saw_decimal = true;
                    st.running_sum += d;
                }
                ++st.running_count;
            }
        } else {
            const bool variance = is_variance_fn(a.fn);
            const bool integral = ac.i64 != nullptr || ac.i32 != nullptr;
            if (ac.base != nullptr) {
                for (const std::int64_t i : idxs) {
                    if (ac.base->IsNull(i)) {
                        continue;
                    }
                    const double d = ac.value(i);
                    st.running_sum += d;
                    if (variance) {
                        st.running_sum_sq += d * d;
                    } else if (integral) {
                        // Exact integer SUM: accumulate the int64 into the 128-bit
                        // accumulator (scale 0), mirroring the row path, so the
                        // shared finalize emits an exact int64 past 2^53 instead
                        // of the running double.
                        const std::int64_t iv = ac.i64 != nullptr
                                                    ? ac.i64->Value(i)
                                                    : static_cast<std::int64_t>(ac.i32->Value(i));
                        const clink::config::Decimal dv{arrow::Decimal128(iv), 0};
                        if (!st.sum_dec_started) {
                            st.extras().running_sum_dec = dv;
                            st.sum_dec_started = true;
                        } else if (auto s = clink::config::dec_add(st.extras_read().running_sum_dec,
                                                                   dv)) {
                            st.extras().running_sum_dec = *s;
                        } else {
                            st.sum_dec_complete = false;  // 128-bit overflow -> double result
                        }
                    } else {
                        // A float/double column sums as a double, whole values
                        // included, as update_agg sums a double.
                        st.sum_dec_complete = false;
                    }
                    ++st.running_count;
                }
            }
        }
    }
}

// A group-key column resolved to (index, type) for columnar key building.
using KeyCol = std::pair<int, std::shared_ptr<arrow::DataType>>;

// Transparent hash for the hot group-key maps: probe with the reused scratch
// key (a string_view) without constructing a std::string per record - only a
// NEW group's insert copies the key. Same idiom as the state backend's
// detail::TransparentStringHash; local so install.cpp does not grow a header
// dependency for one struct. The stored keys are unchanged std::strings, so
// snapshot/restore and the async KeyedState path are untouched.
struct TransparentKeyHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
    std::size_t operator()(const std::string& s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
};

// Build the group key directly from the key columns' Arrow cells, byte-for-byte
// identical to group_key_(a row read via read_cell): the SAME read_cell, the SAME
// serialize(0) join on '\x1f', null keys contributing the empty string. Shared by
// the GROUP BY and window vectorised folds (their group_key_ are character-identical).
// The _into variant appends into a reused scratch (cleared here) and returns a
// view of it - the zero-alloc per-record form for the hot folds.
inline std::string_view columnar_group_key_into(const arrow::RecordBatch& rb,
                                                const std::vector<KeyCol>& key_cols,
                                                std::int64_t i,
                                                std::string& scratch) {
    scratch.clear();
    for (std::size_t k = 0; k < key_cols.size(); ++k) {
        if (k > 0) {
            scratch += '\x1f';
        }
        const int idx = key_cols[k].first;
        if (idx >= 0) {
            const auto& arr = *rb.column(idx);
            if (!arr.IsNull(i)) {
                row_columnar_detail::read_cell(key_cols[k].second, arr, i).serialize_into(scratch);
            }
        }
    }
    return scratch;
}

inline std::string columnar_group_key(const arrow::RecordBatch& rb,
                                      const std::vector<KeyCol>& key_cols,
                                      std::int64_t i) {
    std::string key;
    (void)columnar_group_key_into(rb, key_cols, i, key);
    return key;
}

// Per-record state for one (group_key, window) bucket.
struct WindowBucket {
    std::vector<AggState> agg_states;
    Row group_values;  // Captured at first record so the emit Row has the group columns.
    // Stored explicitly because the inner state map is keyed by
    // window_end (CUMULATE slices share a start but differ by end).
    std::int64_t window_start = 0;
};

// AggState is allocated once per aggregate PER GROUP, so its size is a memory budget,
// not a detail. It reached 264 bytes by accretion - every new aggregate family added its
// container inline and nothing ever paid attention - which cost 264 bytes in every group
// of every windowed query, including a COUNT(*) that uses 8 of them.
//
// This assert exists to make the next such addition a deliberate decision. If a new family
// needs per-group storage, put it in AggStateExtras (allocated only when used) rather than
// inline here. Raise the bound only with a reason.
// The bound is EXPRESSED IN TERMS OF THE MEMBERS, not as a literal byte count, because a
// literal is only correct on the standard library it was measured against. 112 was right on
// libc++ (JsonValue 32) and wrong on libstdc++ (JsonValue 40, since std::string is 32 rather
// than 24 there), so a macOS-calibrated constant broke the Linux container build - the exact
// host-versus-target trap this codebase has been caught by before.
//
// What it is really guarding is that no CONTAINER sits inline: the two JsonValues that MIN
// and MAX need, plus room for the scalars and flags and the extras pointer. Adding a
// std::map or std::vector inline blows through it on either library (a map is 48 bytes on
// libstdc++), which is the regression this exists to catch.
static_assert(sizeof(AggState) <= 2 * sizeof(clink::config::JsonValue) + 6 * sizeof(std::int64_t),
              "AggState grew: new per-group aggregate storage belongs in AggStateExtras, "
              "which is allocated only when the aggregate family actually uses it. See the "
              "note on AggStateExtras.");

// The same discipline one level up. A WindowBucket is allocated once per (key, WINDOW),
// not per key, so a HOP multiplies it by ceil(size / slide) - a 10s/2s hop holds five
// per key - and a CUMULATE by size / step. Anything added inline here is paid that many
// times over, which is why the unit to reason about is the pane and not the group.
//
// Bounds expressed in members rather than byte literals, for the reason given above: a
// constant calibrated on libc++ is wrong on libstdc++, and this file builds on both. What
// they guard is that no second container joins the two already here. The slack is one
// int64 for padding, so a new scalar passes and a std::map or std::vector does not.
static_assert(sizeof(WindowBucket) <=
                  sizeof(std::vector<AggState>) + sizeof(Row) + 2 * sizeof(std::int64_t),
              "WindowBucket grew, and it is allocated once per (key, window). Per-pane "
              "storage for a new aggregate family belongs in AggStateExtras; anything "
              "else needs a reason and a raised bound.");

namespace window_codec_detail {
// (de)serialise one WindowBucket: window_start + group_values (Row JSON) + the
// agg states (reusing the exact AggState (de)serialisation the GROUP BY's
// AggBucket codec proves).
inline void encode_bucket(std::vector<std::byte>& o, const WindowBucket& b) {
    agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(b.window_start));
    clink::config::JsonValue gv{clink::sql::to_json_object(b.group_values.values)};
    agg_codec_detail::put_str(o, clink::sql::kind_preserving_json(gv));
    agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(b.agg_states.size()));
    for (const auto& s : b.agg_states) {
        agg_codec_detail::encode_agg_state(o, s);
    }
}
inline bool decode_bucket(agg_codec_detail::Reader& r, WindowBucket& b) {
    b.window_start = static_cast<std::int64_t>(r.u64());
    const std::string gv_text = r.str();
    if (!r.ok) {
        return false;
    }
    try {
        auto j = clink::config::parse(gv_text);
        if (j.is_object()) {
            b.group_values.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
        }
    } catch (...) {
        return false;
    }
    for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
        b.agg_states.push_back(agg_codec_detail::decode_agg_state(r));
    }
    return r.ok;
}
}  // namespace window_codec_detail

// Codec for ONE group key's window map (window_end -> bucket) over the async /
// disaggregated KeyedState path. The keyed state is keyed by the GROUP KEY (so
// routing/key-group is identical to the sync keyer's), and the value holds all
// of that group's live windows. Firing reads only the due group's map (its
// event-time timer carries the group key), never a scan of all groups.
inline clink::Codec<std::map<std::int64_t, WindowBucket>> window_map_codec() {
    using Map = std::map<std::int64_t, WindowBucket>;
    using Bytes = clink::Codec<Map>::Bytes;
    using BytesView = clink::Codec<Map>::BytesView;
    // Single append-body shared by encode (wrap) and encode_into (direct) - the
    // zero-alloc keyed-state path is byte-identical to encode by construction.
    auto body = [](const Map& m, Bytes& o) {
        agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(m.size()));
        for (const auto& [win_end, b] : m) {
            agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(win_end));
            window_codec_detail::encode_bucket(o, b);
        }
    };
    return clink::Codec<Map>{
        .encode = [body](const Map& m) -> Bytes {
            Bytes o;
            body(m, o);
            return o;
        },
        .decode = [](BytesView buf) -> std::optional<Map> {
            agg_codec_detail::Reader r{buf, 0, true};
            Map m;
            for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
                const auto win_end = static_cast<std::int64_t>(r.u64());
                WindowBucket b;
                if (!window_codec_detail::decode_bucket(r, b)) {
                    return std::nullopt;
                }
                m.emplace(win_end, std::move(b));
            }
            if (!r.ok) {
                return std::nullopt;
            }
            return m;
        },
        .encode_into = body,
    };
}

// Growing built-in aggregate values for one fixed-window pane. The pane metadata
// remains in win.entries; these cells use the same group partition so one value is
// loaded at a time even when a single pane contains more values than the budget.
struct WindowValueCell {
    std::int64_t window_end = 0;
    std::uint64_t aggregate = 0;
    std::string key;
    clink::config::JsonValue value;
    std::int64_t count = 1;
};

inline clink::Codec<WindowValueCell> window_value_cell_codec() {
    return {
        .encode =
            [](const WindowValueCell& cell) {
                clink::Codec<WindowValueCell>::Bytes bytes;
                agg_codec_detail::put_u64(bytes, static_cast<std::uint64_t>(cell.window_end));
                agg_codec_detail::put_u64(bytes, cell.aggregate);
                agg_codec_detail::put_str(bytes, cell.key);
                agg_codec_detail::put_json(bytes, cell.value);
                agg_codec_detail::put_u64(bytes, static_cast<std::uint64_t>(cell.count));
                return bytes;
            },
        .decode =
            [](clink::Codec<WindowValueCell>::BytesView bytes) -> std::optional<WindowValueCell> {
            agg_codec_detail::Reader reader{bytes, 0, true};
            WindowValueCell cell;
            cell.window_end = static_cast<std::int64_t>(reader.u64());
            cell.aggregate = reader.u64();
            cell.key = reader.str();
            cell.value = reader.json();
            cell.count = static_cast<std::int64_t>(reader.u64());
            if (!reader.ok || cell.count <= 0)
                return std::nullopt;
            return cell;
        },
    };
}

// Projection-benefit gate for the WS3 columnar ingest (window / session /
// group-by). That ingest still builds a per-record narrow Row from the Arrow
// sidecar and adds a group pass, so it only pays off when it SKIPS value columns
// the row path would otherwise materialise. When an op needs as many value
// columns as the batch carries, the row path is faster (measured ~12-22% on a
// narrow source), so callers return false and fall back to process(). The
// wide-source projection-pushdown win is preserved. rb column 0 is the
// event_time sidecar column; the remaining columns are values.
inline bool ws3_columnar_projection_benefit(std::size_t needed_value_cols,
                                            const arrow::RecordBatch& rb) {
    // Count real DATA columns only. The batch also carries engine bookkeeping
    // columns - the "event_time" sidecar and the "__key" / "__row_kind" routing
    // columns - which are present regardless of the query's projection and carry
    // no skippable payload, so they must not count toward "columns available to
    // skip". With those excluded: a query that reads as many data columns as the
    // batch has gets no projection benefit (needed >= data -> row path, which is
    // measurably faster for the WS3 ingest); a query reading fewer rides columnar
    // and skips materialising the rest (the wide-source win).
    std::size_t data_cols = 0;
    for (const auto& f : rb.schema()->fields()) {
        const auto& nm = f->name();
        if (nm == "event_time" || (nm.size() >= 2 && nm[0] == '_' && nm[1] == '_')) {
            continue;
        }
        ++data_cols;
    }
    return needed_value_cols < data_cols;
}

// Tumbling / hopping / cumulate window aggregate over Row records.
// State shape: group_key_string -> window_end_ms -> bucket (keyed by
// end so CUMULATE's shared-start slices coexist).
// TUMBLE:   each event lands in exactly one bucket
// HOP:      each event lands in size/slide buckets simultaneously
// CUMULATE: each event lands in every slice [anchor, anchor + k*step)
//           that still contains it; slices share the size-aligned anchor
// Watermarks fire windows whose end <= watermark.
// Scratch-backed operators read the same named inputs as their columnar
// folds. A bare Arrow batch need not carry an event-time column at position 0.
Row read_spill_input_row(const arrow::RecordBatch& batch,
                         std::int64_t index,
                         const std::vector<std::string>& columns) {
    Row row;
    for (const auto& name : columns) {
        const auto column = batch.schema()->GetFieldIndex(name);
        if (column >= 0)
            row.values[name] = row_columnar_detail::read_cell(
                batch.schema()->field(column)->type(), *batch.column(column), index);
    }
    return row;
}

class WindowRowOp final : public Operator<Row, Row> {
public:
    enum class Kind { Tumble, Hop, Cumulate };

    WindowRowOp(Kind kind,
                std::string time_column,
                std::int64_t size_ms,
                std::int64_t slide_ms,
                std::vector<std::string> group_keys,
                std::vector<AggSpec> aggregates,
                std::vector<std::string> group_key_outputs = {},
                std::string window_start_output = "window_start",
                std::string window_end_output = "window_end",
                std::vector<RowColumn> output_schema = {})
        : kind_(kind),
          time_column_(std::move(time_column)),
          size_ms_(size_ms),
          slide_ms_(slide_ms),
          group_keys_(std::move(group_keys)),
          aggregates_(std::move(aggregates)),
          group_key_outputs_(intern_names(group_key_outputs)),
          window_start_output_(clink::config::InternedName{window_start_output}),
          window_end_output_(clink::config::InternedName{window_end_output}),
          output_schema_(std::move(output_schema)) {
        if (group_key_outputs_.size() != group_keys_.size()) {
            // default: emit each key under its raw name
            group_key_outputs_ = intern_names(group_keys_);
        }
        if (size_ms_ <= 0)
            throw std::runtime_error("window_row: size_ms must be > 0");
        if (kind_ == Kind::Hop && (slide_ms_ <= 0 || slide_ms_ > size_ms_)) {
            throw std::runtime_error("window_row: HOP needs 0 < slide_ms <= size_ms");
        }
        // For CUMULATE, slide_ms_ carries the step.
        if (kind_ == Kind::Cumulate && (slide_ms_ <= 0 || size_ms_ % slide_ms_ != 0)) {
            throw std::runtime_error(
                "window_row: CUMULATE needs step > 0 and size divisible "
                "by step");
        }
        // Columns the columnar ingest reads per record: the time column, the
        // group keys, and each aggregate's input column.
        columnar_needed_.push_back(time_column_);
        for (const auto& k : group_keys_) {
            columnar_needed_.push_back(k);
        }
        for (const auto& a : aggregates_) {
            if (!a.input_column.empty()) {
                columnar_needed_.push_back(a.input_column);
            }
        }
        init_columnar_output_();
    }

    // Grace band for late records (fire the window once at window_end + this).
    void set_allowed_lateness_ms(std::int64_t v) { allowed_lateness_ms_ = v < 0 ? 0 : v; }
    // Route fully-late dropped records to the dead-letter channel.
    void set_report_late(bool v) { report_late_ = v; }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            const auto& batch = element.as_data();
            for (const auto& rec : batch) {
                handle_record_(rec.value());
            }
        } else if (element.is_watermark()) {
            auto wm = element.as_watermark();
            if (!wm.is_idle()) {
                note_watermark_(wm.timestamp());
                fire_due_(wm.timestamp(), out);
            }
            this->on_watermark(wm, out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    // Eager watermark observation for the async ingest path: the runner calls
    // this the instant it pulls a watermark (before the fire/forward is
    // epoch-deferred), so the process_async fold sees the same drop horizon the
    // sync path does. The sync/columnar paths take the watermark through
    // process() above; both route through note_watermark_.
    void on_watermark_observed(Watermark wm) override {
        if (!wm.is_idle())
            note_watermark_(wm.timestamp());
    }

    // Columnar ingest: buffer columnar data by reading only the time / group /
    // agg-input columns from the Arrow sidecar into a narrow row, then run the
    // identical per-record windowing. Window emission still happens on the
    // watermark via process(); the runner only routes columnar DATA here.
    // Disabled on the async path (which ingests via process_async over
    // KeyedState); the columnar fast path drives the sync in-memory state_.
    [[nodiscard]] bool supports_columnar() const noexcept override { return !effective_async_; }

    bool process_columnar(const StreamElement<Row>& element, Emitter<Row>& /*out*/) override {
        if (!element.is_data() || !element.as_data().is_columnar()) {
            return false;
        }
        const auto& rb = element.as_data().arrow();
        if (!rb) {
            return false;
        }
        if (entries_.enabled()) {
            for (std::int64_t index = 0; index < rb->num_rows(); ++index)
                handle_record_(read_spill_input_row(*rb, index, columnar_needed_));
            return true;
        }
        const std::int64_t n = rb->num_rows();
        // WS6: fully-columnar window fold when every aggregate is vectorisable
        // (COUNT / SUM-AVG-variance over numeric/decimal). Builds no per-record Row
        // - reads time / group / agg cells straight from Arrow - so it beats the
        // row path regardless of projection width and is NOT subject to the
        // projection-benefit gate below (which guards the per-record-Row ingest).
        // Reachable now that assign_timestamps_row forwards columnar batches. A
        // window with min/max / string_agg / array_agg / percentile falls through.
        if (aggs_vectorisable(aggregates_, *rb)) {
            vectorised_window_fold_(*rb);
            return true;
        }
        if (!ws3_columnar_projection_benefit(columnar_needed_.size(), *rb)) {
            return false;  // no projection benefit: the row path is faster here
        }
        struct Col {
            const std::string* name;
            // Interned once per batch: the row loop below writes this name into a
            // Row per record, and interning there would put a hash and a probe on
            // every column of every record.
            clink::config::InternedName iname;
            int idx;
            std::shared_ptr<arrow::DataType> type;
        };
        std::vector<Col> cols;
        cols.reserve(columnar_needed_.size());
        for (const auto& nm : columnar_needed_) {
            const int idx = rb->schema()->GetFieldIndex(nm);
            if (idx >= 0) {
                cols.push_back(
                    {&nm, clink::config::InternedName{nm}, idx, rb->schema()->field(idx)->type()});
            }
        }
        // WS3 within-batch group-by: amortise the per-record state_[group_key]
        // hash probe. Group the batch's rows by group key (first-seen order) and
        // fold each group's rows into its window map behind ONE state_ probe.
        // fold_record_into_ runs per row in input order exactly as handle_record_
        // does, so the result is byte-identical to the per-record path for EVERY
        // aggregate: cross-group folds touch disjoint window maps, and
        // within-group arrival order is preserved. Window emission is
        // watermark-driven and unchanged, so there is no cadence change and no
        // aggregate-safety restriction (unlike the GROUP BY case).
        std::vector<Row> rows;
        rows.reserve(static_cast<std::size_t>(n));
        for (std::int64_t i = 0; i < n; ++i) {
            Row row;
            for (const auto& c : cols) {
                row.values[c.iname] = row_columnar_detail::read_cell(c.type, *rb->column(c.idx), i);
            }
            rows.push_back(std::move(row));
        }
        clink::FlatMap<std::string, std::size_t, TransparentKeyHash, std::equal_to<>> group_of;
        std::vector<std::vector<std::int64_t>> groups;
        std::vector<std::string> group_keys;
        for (std::int64_t i = 0; i < n; ++i) {
            // Match handle_record_'s pre-probe guard: a row whose time column is
            // missing or non-numeric folds nothing and creates no state_ entry,
            // so skip it before grouping. This keeps the state_ footprint
            // byte-identical to the per-record path (incl. leaving NO entry for a
            // group all of whose rows have a bad time column).
            const Row& r = rows[static_cast<std::size_t>(i)];
            const auto tit = r.values.find(time_column_);
            if (tit == r.values.end() || !tit->second.is_number()) {
                continue;
            }
            const auto key = group_key_scratch_(r);
            auto git = group_of.find(key);
            if (git == group_of.end()) {
                group_of.emplace(std::string(key), groups.size());
                groups.push_back({i});
                group_keys.emplace_back(key);
            } else {
                groups[git->second].push_back(i);
            }
        }
        const std::int64_t horizon = drop_horizon_();  // late-data cutoff (live: sync fold)
        for (std::size_t g = 0; g < groups.size(); ++g) {
            working_.load(group_keys[g]);
            auto& by_window = state_[group_keys[g]];
            for (const std::int64_t idx : groups[g]) {
                fold_record_into_(by_window, rows[static_cast<std::size_t>(idx)], nullptr, horizon);
            }
            if (by_window.empty()) {
                if (persist_inmem_)
                    keyed_state_().erase(group_keys[g]);
                working_.erase(group_keys[g]);
            } else {
                working_.commit(group_keys[g]);
            }
        }
        return true;
    }

    std::string name() const override {
        switch (kind_) {
            case Kind::Hop:
                return "hopping_window_row";
            case Kind::Cumulate:
                return "cumulate_window_row";
            case Kind::Tumble:
                break;
        }
        return "tumbling_window_row";
    }

    // Auto-on the async/disaggregated path when the bound backend defers reads:
    // per-group window maps live in KeyedState (the pool, evictable, lazy-restore)
    // keyed by the GROUP KEY (so routing matches the keyer), and each window
    // registers an event-time timer so firing point-reads only the due group's
    // map - never scans all groups. Default (non-deferring backend) keeps the
    // byte-identical in-memory state_ + watermark scan.
    void open() override {
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        // On the async path the fire happens in on_event_time_timers_async, which
        // does not run through fire_due_, so a shared output builder would collect
        // panes nothing flushes. Row-form output there.
        if (effective_async_) {
            columnar_out_.reset();
        }
        // Durability for the in-memory path, matching AggregateRowOp.
        //
        // On a synchronous backend every open window lived only in state_ and was
        // never written to the backend, so a restore brought back a window operator
        // with no windows. That is silent data loss rather than a slow recovery: the
        // source resumes at the checkpointed offset, so the records that had already
        // been folded into those windows are NOT replayed, and their contribution is
        // simply gone. Same slot and codec the async paths use, so a job can move
        // between storage modes across restarts.
        persist_inmem_ =
            !effective_async_ && this->runtime() != nullptr && this->runtime()->has_state_backend();

        if (persist_inmem_) {
            // Older checkpoints can contain empty maps for expired accounts.
            // Collect first: erasing during a backend scan is not portable.
            auto kv = keyed_state_();
            std::vector<std::string> expired;
            kv.scan([&](const auto& key, const auto& windows) {
                if (windows.empty())
                    expired.push_back(key);
            });
            for (const auto& key : expired)
                kv.erase(key);
        }

        if (entries_.bind(
                this->runtime(), "win.entries", window_map_codec(), [](const auto& values) {
                    std::size_t bytes = sizeof(values);
                    for (const auto& [key, value] : values)
                        bytes += sizeof(key) + 4 * sizeof(void*) +
                                 aggregate_bucket_retained_bytes(value);
                    return bytes;
                })) {
            if (std::any_of(aggregates_.begin(), aggregates_.end(), split_values_)) {
                values_.bind(
                    this->runtime(),
                    "win.values",
                    window_value_cell_codec(),
                    [](const WindowValueCell& cell) {
                        return sizeof(cell) + cell.key.capacity() + 1 +
                               cell.value.retained_bytes() - sizeof(cell.value);
                    },
                    {},
                    /*companion=*/true);
                if (values_.restored() && !entries_.restored())
                    throw std::runtime_error(
                        "SQL_SPILL_ERROR: window value format has no pane metadata");
            }
            if (persist_inmem_ && !entries_.restored())
                keyed_state_().scan([&](const auto& key, const auto& values) {
                    for (const auto& value : values) {
                        WindowBucket bucket = value.second;
                        migrate_values_(key, value.first, bucket);
                        entries_.append(key, EntryMap{{value.first, std::move(bucket)}});
                    }
                });
            if (entries_.restored() && values_.enabled() && !values_.restored()) {
                entries_.groups([&](const auto& key, auto count) {
                    for (std::uint64_t index = 0; index < count; ++index) {
                        auto entry = entries_.at(key, index);
                        auto& [end, bucket] = *entry.value.begin();
                        migrate_values_(key, end, bucket);
                        entries_.put(key, index, entry.value);
                    }
                });
            }
            return;
        }

        working_.bind(
            this->runtime() && !effective_async_ ? this->runtime()->memory_budget() : nullptr,
            window_map_codec(),
            [](const auto& windows) {
                std::size_t bytes = sizeof(windows);
                for (const auto& [end, bucket] : windows)
                    bytes +=
                        sizeof(end) + 4 * sizeof(void*) + aggregate_bucket_retained_bytes(bucket);
                return bytes;
            });
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan(
                [&](const std::string& key, const std::map<std::int64_t, WindowBucket>& by_window) {
                    if (by_window.empty()) {
                        return;
                    }
                    working_.restore(key, by_window);
                    // fire_due_'s fast path skips the scan when this bound says
                    // nothing is due, so a restore that did not rebuild it would
                    // leave every restored window unfireable.
                    earliest_win_end_ = std::min(earliest_win_end_, by_window.begin()->first);
                });
        }
    }

    // Flush the in-memory windows to the backend at checkpoint time. The runner
    // calls this immediately before taking the snapshot, which is the same hook the
    // aggregate operator uses.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot = "") override {
        Operator<Row, Row>::snapshot_timers(backend, op_id, slot);
        // The late-drop horizon is part of the cut. A fired window is
        // erased from state and its row is downstream; only the restored
        // watermark keeps a REPLAYED late record from rebuilding it and
        // firing a second, partial row beside the committed one. Written on
        // both sync and async paths - KeyedState holds the windows for
        // async, never the watermark. Same 9-byte blob OverAggregateRowOp
        // has persisted since its identical fix: wm (8, LE) + have flag.
        std::array<std::byte, 9> wm_bytes{};
        const auto wv = static_cast<std::uint64_t>(current_wm_);
        for (int i = 0; i < 8; ++i) {
            wm_bytes[static_cast<std::size_t>(i)] = static_cast<std::byte>((wv >> (i * 8)) & 0xFF);
        }
        wm_bytes[8] = static_cast<std::byte>(have_wm_ ? 1 : 0);
        const std::string wm_key = std::string("winrow.wm") + slot;
        backend.put_operator_state(
            op_id,
            StateBackend::KeyView{wm_key.data(), wm_key.size()},
            StateBackend::ValueView{reinterpret_cast<const char*>(wm_bytes.data()),
                                    wm_bytes.size()});
        if (entries_.enabled()) {
            entries_.snapshot();
            if (values_.enabled())
                values_.snapshot();
            if (persist_inmem_) {
                auto legacy = keyed_state_();
                entries_.groups([&](const auto& key, auto) { legacy.erase(key); });
            }
            return;
        }
        if (!persist_inmem_) {
            return;  // the async path already holds its windows in KeyedState
        }
        auto kv = keyed_state_();
        working_.scan([&](const auto& key, const auto& by_window) { kv.put(key, by_window); });
    }
    void restore_timers(StateBackend& backend,
                        OperatorId op_id,
                        const std::string& slot = "") override {
        Operator<Row, Row>::restore_timers(backend, op_id, slot);
        const std::string wm_key = std::string("winrow.wm") + slot;
        const auto v =
            backend.get_operator_state(op_id, StateBackend::KeyView{wm_key.data(), wm_key.size()});
        if (v.has_value() && v->size() >= 9) {
            std::uint64_t raw = 0;
            for (int i = 0; i < 8; ++i) {
                raw |= static_cast<std::uint64_t>(static_cast<std::uint8_t>((*v)[i])) << (i * 8);
            }
            current_wm_ = static_cast<std::int64_t>(raw);
            have_wm_ = static_cast<std::uint8_t>((*v)[8]) != 0;
        }
    }
    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }
    // The fire (on_event_time_timer) reads + writes the group's window map.
    [[nodiscard]] bool fires_state_touching_timers() const noexcept override {
        return effective_async_;
    }
    // Fire due windows as gate-routed async coroutines so the per-group reads of
    // distinct due groups OVERLAP (one coalesced get_many) at a watermark,
    // instead of one blocking point read per group inside the release.
    [[nodiscard]] bool fires_async_event_time_timers() const noexcept override {
        return effective_async_;
    }
    // Coalesce both the ingest reads and the fire reads into batched get_many
    // round-trips (the runner wraps the backend in a CoalescingBackend). Static
    // true like the join/aggregate ops: the runner gates the wrap on a deferring
    // backend (supports_async_get()), and this is evaluated BEFORE open() sets
    // effective_async_, so it must not depend on it (a sync backend makes the
    // wrap inert anyway).
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    // Async ingest: fold each record into its group's window map (one keyed read
    // + write under gate-key = group key, so same-group records serialise), and
    // register an event-time timer for each newly-created window. No emit here -
    // windows emit when their timer fires.
    void process_async(const StreamElement<Row>& element,
                       Emitter<Row>& /*out*/,
                       AsyncExecutionController& aec) override {
        if (!element.is_data()) {
            return;
        }
        // Late-data cutoff captured AT INGEST: this coroutine folds later (after
        // get_async), by which time current_wm_ may have advanced past the
        // record's window. Freezing the horizon here drops only records that were
        // already too late when received, matching the sync path's inline drop.
        const std::int64_t horizon = drop_horizon_();
        for (const auto& rec : element.as_data()) {
            Row row = rec.value();
            auto tit = row.values.find(time_column_);
            if (tit == row.values.end() || !tit->second.is_number()) {
                continue;
            }
            // Skip a wholly-late record before paying for a get_async/put round
            // trip: if every window it lands in is already purged, drop it. The
            // sync path reports this drop from fold_record_into_ (folded == 0);
            // the async fold never runs for these, so report here to match.
            const auto ts = event_time_of(tit->second);
            bool any_live = false;
            for (auto [ws, we] : windows_for_(ts)) {
                (void)ws;
                if (we > horizon) {
                    any_live = true;
                    break;
                }
            }
            if (!any_live) {
                if (report_late_)
                    emit_late_(row);
                continue;
            }
            std::string key = group_key_(row);
            auto kv = keyed_state_();
            auto* rt = this->runtime();
            auto factory =
                [this, kv, row = std::move(row), key, rt, horizon]() mutable -> async::Task<void> {
                auto cur = co_await kv.get_async(key);
                std::map<std::int64_t, WindowBucket> by_window =
                    cur.has_value() ? std::move(*cur) : std::map<std::int64_t, WindowBucket>{};
                std::vector<std::int64_t> new_win_ends;
                this->fold_record_into_(by_window, row, &new_win_ends, horizon);
                kv.put(key, by_window);
                for (std::int64_t we : new_win_ends) {
                    // Fire at window_end + allowed_lateness (the grace-band end);
                    // on_event_time_timer maps the timer time back to window_end.
                    rt->timer_service()->register_event_time_timer(
                        clink::sat_add(we, allowed_lateness_ms_), key);
                }
                co_return;
            };
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();  // flush parked coalesced reads so the cap can free
            }
        }
    }

    // Timer-indexed fire (async path): point-read ONLY this group's window map
    // (the timer key IS the group key), emit + remove the due window. Sync read
    // for now; the async-overlap variant follows. The async runner fires this
    // after the epoch drains + through the per-key gate, so the keyed-state
    // access is safe (no same-key in-flight read outstanding).
    void on_event_time_timer(std::int64_t timer_time,
                             const std::string& key,
                             Emitter<Row>& out) override {
        // The timer was registered at window_end + allowed_lateness; recover the
        // window_end (the map key) by subtracting the grace band.
        const std::int64_t win_end = clink::sat_sub(timer_time, allowed_lateness_ms_);
        auto kv = keyed_state_();
        auto cur = kv.get(key);
        if (!cur.has_value()) {
            return;
        }
        auto by_window = std::move(*cur);
        auto wit = by_window.find(win_end);
        if (wit == by_window.end()) {
            return;  // already fired / never existed
        }
        Batch<Row> batch;
        // Fired panes carry the window's max event time (end - 1): downstream
        // event-time consumers - cascading windows, the 2PC sink's replay
        // suppression - order emissions on it.
        Record<Row> fired{finalize_window_(wit->second, win_end)};
        fired.set_event_time(EventTime{clink::sat_sub(win_end, 1)});
        batch.push(std::move(fired));
        by_window.erase(wit);
        out.emit_data(std::move(batch));
        if (by_window.empty())
            kv.erase(key);
        else
            kv.put(key, by_window);
    }

    // Async fire (the overlap path): ONE co_await get_async point-read of the due
    // group's window map, fire EVERY due window for the group (a hopping /
    // cumulate record lands in several overlapping windows, so a group can have
    // multiple due win_ends at one watermark), write back once. The runner
    // submits one of these per group, so distinct groups' reads coalesce into
    // ONE get_many and a single group's several due windows cost ONE read (not
    // one per window). Runs on the runner thread under the per-key gate, after
    // the epoch drained (no in-flight same-key read), so the put is safe.
    async::Task<void> on_event_time_timers_async(std::vector<std::int64_t> win_ends,
                                                 std::string key,
                                                 Emitter<Row>& out) override {
        auto kv = keyed_state_();
        auto cur = co_await kv.get_async(key);
        if (!cur.has_value()) {
            co_return;
        }
        auto by_window = std::move(*cur);
        Batch<Row> batch;
        bool changed = false;
        for (std::int64_t timer_time : win_ends) {
            const std::int64_t win_end = clink::sat_sub(timer_time, allowed_lateness_ms_);
            auto wit = by_window.find(win_end);
            if (wit == by_window.end()) {
                continue;  // already fired / never existed
            }
            // Fired panes carry the window's max event time (end - 1): downstream
            // event-time consumers - cascading windows, the 2PC sink's replay
            // suppression - order emissions on it.
            Record<Row> fired{finalize_window_(wit->second, win_end)};
            fired.set_event_time(EventTime{clink::sat_sub(win_end, 1)});
            batch.push(std::move(fired));
            by_window.erase(wit);
            changed = true;
        }
        if (!batch.empty()) {
            out.emit_data(std::move(batch));
        }
        if (changed) {
            if (by_window.empty())
                kv.erase(key);
            else
                kv.put(key, by_window);
        }
    }

private:
    // --- shared windowing helpers (sync in-memory + async KeyedState paths) ---

    // The concatenated group-key string (the keyer / KeyedState / timer key).
    // The scratch variant builds the same bytes into the reused member buffer
    // and returns a view - the zero-alloc per-record form for the hot sync
    // folds; the owned form remains for the async KeyedState / timer
    // contracts, which keep their own strings.
    std::string_view group_key_scratch_(const Row& row) const {
        key_scratch_.clear();
        for (std::size_t i = 0; i < group_keys_.size(); ++i) {
            if (i > 0)
                key_scratch_ += '\x1f';
            auto vit = row.values.find(group_keys_[i]);
            if (vit != row.values.end() && !vit->second.is_null()) {
                vit->second.serialize_into(key_scratch_);
            }
        }
        return key_scratch_;
    }
    std::string group_key_(const Row& row) const { return std::string(group_key_scratch_(row)); }

    // The (window_start, window_end) slices an event at `ts` belongs to.
    std::vector<std::pair<std::int64_t, std::int64_t>> windows_for_(std::int64_t ts) const {
        std::vector<std::pair<std::int64_t, std::int64_t>> windows;
        if (kind_ == Kind::Tumble) {
            const std::int64_t start = clink::window_start_for(ts, size_ms_);
            windows.emplace_back(start, clink::window_end_for(start, size_ms_));
        } else if (kind_ == Kind::Hop) {
            for (const std::int64_t s : clink::hop_window_starts_for(ts, size_ms_, slide_ms_)) {
                windows.emplace_back(s, clink::window_end_for(s, size_ms_));
            }
        } else {
            const std::int64_t anchor = clink::window_start_for(ts, size_ms_);
            // Counted by step rather than accumulating `end`, so neither the loop
            // bound (anchor + size) nor the running value can overflow for a
            // timestamp near INT64_MAX. The constructor guarantees size is divisible
            // by step, so `steps` is exact.
            const std::int64_t steps = size_ms_ / slide_ms_;
            for (std::int64_t i = 1; i <= steps; ++i) {
                const std::int64_t end = clink::window_end_for(anchor, slide_ms_ * i);
                if (ts < end) {
                    windows.emplace_back(anchor, end);
                }
            }
        }
        return windows;
    }

    // Fold `row` into one group's window map (keyed by window_end), creating
    // buckets as needed. When new_win_ends != nullptr, appends the window_end of
    // each window first created here (so the async path can register a timer).
    //
    // `drop_horizon` is the late-data cutoff: a window whose end is <= it has
    // already fired and been purged, so re-folding would re-create the bucket
    // and emit a second, partial row for the same (group, window_end). Such
    // contributions are dropped. The caller passes the horizon so it reflects
    // the watermark AT INGEST: the sync/columnar paths fold inline (live
    // current_wm_), but the async path folds inside a deferred coroutine, where
    // current_wm_ may already have advanced past the record's window - using the
    // live value there would wrongly drop a record that arrived on time. Pass
    // kNoDropHorizon to fold everything.
    void fold_record_into_(std::map<std::int64_t, WindowBucket>& by_window,
                           const Row& row,
                           std::vector<std::int64_t>* new_win_ends,
                           std::int64_t drop_horizon) const {
        auto it = row.values.find(time_column_);
        if (it == row.values.end() || !it->second.is_number())
            return;
        const auto ts = event_time_of(it->second);
        int folded = 0;
        for (auto [win_start, win_end] : windows_for_(ts)) {
            if (win_end <= drop_horizon)
                continue;  // late: window already fired + purged
            ++folded;
            auto wit = by_window.find(win_end);
            if (wit == by_window.end()) {
                WindowBucket b;
                b.window_start = win_start;
                b.agg_states.resize(aggregates_.size());
                for (std::size_t i = 0; i < group_keys_.size(); ++i) {
                    auto v = row.values.find(group_keys_[i]);
                    if (v != row.values.end())
                        b.group_values.values[group_key_outputs_[i]] = v->second;
                }
                wit = by_window.emplace(win_end, std::move(b)).first;
                earliest_win_end_ = std::min(earliest_win_end_, win_end);
                if (new_win_ends != nullptr)
                    new_win_ends->push_back(win_end);
            }
            for (std::size_t i = 0; i < aggregates_.size(); ++i) {
                update_agg(wit->second.agg_states[i], aggregates_[i], row);
            }
        }
        // The record had a valid event time but every window it belongs to is
        // already purged - it is fully late. Surface it to the dead-letter
        // channel when opted in (the sync, columnar-WS3 and async paths all
        // route through here). Default: silent drop.
        if (folded == 0 && report_late_)
            emit_late_(row);
    }

    // WS6: fully-columnar window fold. Slices the batch's records by
    // (group_key, window_end) - computing windows_for_ per record from the time
    // column read straight from Arrow - then folds each slice's agg columns into
    // its WindowBucket via the shared kernel. No per-record Row. Byte-identical to
    // the per-record fold_record_into_ for the vectorisable (commutative) set:
    // window membership is identical (same windows_for_), group_values come from
    // the first record (group cols are equal across a group), and COUNT / SUM /
    // AVG / variance are order-independent. Emission stays watermark-driven.
    void vectorised_window_fold_(const arrow::RecordBatch& rb) {
        const std::int64_t n = rb.num_rows();
        const std::int64_t horizon = drop_horizon_();  // late-data cutoff (live: sync fold)
        const int time_idx = rb.schema()->GetFieldIndex(time_column_);
        const auto time_type = time_idx >= 0 ? rb.schema()->field(time_idx)->type() : nullptr;
        std::vector<KeyCol> key_cols;
        key_cols.reserve(group_keys_.size());
        for (const auto& k : group_keys_) {
            const int idx = rb.schema()->GetFieldIndex(k);
            key_cols.emplace_back(idx, idx >= 0 ? rb.schema()->field(idx)->type() : nullptr);
        }
        const std::vector<VecAggCol> agg_cols = resolve_vec_agg_cols(aggregates_, rb);

        // Slice: group_key -> window_end -> {window_start, record indices}.
        struct Slice {
            std::int64_t window_start = 0;
            std::vector<std::int64_t> idxs;
        };
        clink::
            FlatMap<std::string, std::map<std::int64_t, Slice>, TransparentKeyHash, std::equal_to<>>
                by_group;
        for (std::int64_t i = 0; i < n; ++i) {
            if (time_idx < 0) {
                continue;  // no time column -> nothing folds (matches the row guard)
            }
            // Match fold_record_into_'s guard: skip a missing/non-numeric time cell.
            const clink::config::JsonValue tv =
                row_columnar_detail::read_cell(time_type, *rb.column(time_idx), i);
            if (!tv.is_number()) {
                continue;
            }
            const auto ts = event_time_of(tv);
            // Transparent probe with the reused scratch key: no per-record
            // string alloc; a NEW group's insert copies once. The entry is
            // created lazily on the FIRST surviving window so a record whose
            // windows are all past the horizon leaves no group (and thus no
            // state_) entry, exactly like the per-record path.
            const auto key = columnar_group_key_into(rb, key_cols, i, key_scratch_);
            auto git = by_group.find(key);
            bool folded = false;
            for (auto [win_start, win_end] : windows_for_(ts)) {
                if (win_end <= horizon)
                    continue;  // already-fired window: drop (matches fold_record_into_)
                folded = true;
                if (git == by_group.end()) {
                    git = by_group.emplace(std::string(key), std::map<std::int64_t, Slice>{}).first;
                }
                auto& slice = git->second[win_end];
                slice.window_start = win_start;
                slice.idxs.push_back(i);
            }
            // Fully late, as fold_record_into_ reports it. Only this record is
            // read back as a row, with every column the batch carries.
            if (!folded && report_late_) {
                Row late;
                for (int c = 0; c < rb.num_columns(); ++c) {
                    late.values[rb.schema()->field(c)->name()] = row_columnar_detail::read_cell(
                        rb.schema()->field(c)->type(), *rb.column(c), i);
                }
                emit_late_(late);
            }
        }
        // Fold each (group_key, window_end) slice into its bucket.
        for (auto& [key, windows] : by_group) {
            working_.load(key);
            auto& by_window = state_[key];
            for (auto& [win_end, slice] : windows) {
                auto wit = by_window.find(win_end);
                if (wit == by_window.end()) {
                    WindowBucket b;
                    b.window_start = slice.window_start;
                    b.agg_states.resize(aggregates_.size());
                    const std::int64_t first = slice.idxs.front();
                    for (std::size_t k = 0; k < key_cols.size(); ++k) {
                        const int idx = key_cols[k].first;
                        if (idx >= 0) {
                            b.group_values.values[group_key_outputs_[k]] =
                                row_columnar_detail::read_cell(
                                    key_cols[k].second, *rb.column(idx), first);
                        }
                    }
                    wit = by_window.emplace(win_end, std::move(b)).first;
                    earliest_win_end_ = std::min(earliest_win_end_, win_end);
                }
                vectorised_fold_slice(aggregates_, agg_cols, slice.idxs, wit->second.agg_states);
            }
            working_.commit(key);
        }
    }

    // Build the emit Row for a fired window.
    Row finalize_window_(const WindowBucket& b, std::int64_t win_end) const {
        Row out_row = b.group_values;
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            out_row.values[aggregates_[i].output_name] =
                finalize_agg(b.agg_states[i], aggregates_[i]);
        }
        out_row.values[window_start_output_] =
            clink::config::JsonValue{static_cast<std::int64_t>(b.window_start)};
        out_row.values[window_end_output_] =
            clink::config::JsonValue{static_cast<std::int64_t>(win_end)};
        return out_row;
    }

    KeyedState<std::string, std::map<std::int64_t, WindowBucket>> keyed_state_() {
        return this->runtime()
            ->template keyed_state<std::string, std::map<std::int64_t, WindowBucket>>(
                "win", clink::string_codec(), window_map_codec());
    }

    static bool split_values_(const AggSpec& spec) { return splits_aggregate_values(spec); }
    bool value_less_(const WindowValueCell& a, const WindowValueCell& b) const {
        if (a.window_end != b.window_end)
            return a.window_end < b.window_end;
        if (a.aggregate != b.aggregate)
            return a.aggregate < b.aggregate;
        const auto& fn = aggregates_.at(a.aggregate).fn;
        return fn == "count" || fn == "string_agg" ? a.key < b.key
                                                   : JsonValueLess{}(a.value, b.value);
    }
    void migrate_values_(const std::string& key, std::int64_t window_end, WindowBucket& bucket) {
        if (!values_.enabled())
            return;
        for (std::size_t aggregate = 0; aggregate < aggregates_.size(); ++aggregate) {
            if (!split_values_(aggregates_[aggregate]))
                continue;
            auto& state = bucket.agg_states[aggregate];
            const auto& spec = aggregates_[aggregate];
            if (spec.fn == "count" || spec.fn == "string_agg") {
                for (const auto& [value, count] : state.extras_read().value_counts)
                    values_.append(key, WindowValueCell{window_end, aggregate, value, {}, count});
                if (state.cold)
                    state.cold->value_counts.clear();
            } else if (spec.fn == "array_agg") {
                for (const auto& value : state.extras_read().array_values)
                    values_.append(key, WindowValueCell{window_end, aggregate, {}, value, 1});
                if (state.cold)
                    state.cold->array_values.clear();
            } else if (is_percentile_fn(spec.fn)) {
                auto& old = state.extras().percentile_values;
                std::sort(old.begin(), old.end());
                std::optional<WindowValueCell> pending;
                for (const auto value : old) {
                    if (pending && pending->value.as_number() == value) {
                        ++pending->count;
                        continue;
                    }
                    if (pending)
                        values_.append(key, *pending);
                    pending =
                        WindowValueCell{window_end, aggregate, {}, config::JsonValue{value}, 1};
                }
                if (pending)
                    values_.append(key, *pending);
                if (state.cold)
                    state.cold->percentile_values.clear();
            } else {
                for (const auto& [value, count] : state.extras_read().minmax_counts)
                    values_.append(key, WindowValueCell{window_end, aggregate, {}, value, count});
                if (state.cold)
                    state.cold->minmax_counts.clear();
            }
        }
    }
    void update_values_(const std::string& key,
                        std::int64_t window_end,
                        std::size_t aggregate,
                        const Row& row) {
        const auto& spec = aggregates_[aggregate];
        const auto field = row.values.find(spec.input_column);
        if (field == row.values.end() || field->second.is_null())
            return;
        // PERCENTILE ranks a DECIMAL by its value as a double, as the in-memory
        // fold does; a number is kept as it arrived.
        config::JsonValue ranked;
        if (is_percentile_fn(spec.fn) && !field->second.is_number()) {
            const auto number = agg_numeric_double(field->second);
            if (!number)
                return;
            ranked = config::JsonValue{*number};
        }
        const auto& input = ranked.is_null() ? field->second : ranked;
        if (spec.fn == "array_agg") {
            values_.append(key, WindowValueCell{window_end, aggregate, {}, input, 1});
            return;
        }
        WindowValueCell incoming;
        incoming.window_end = window_end;
        incoming.aggregate = aggregate;
        if (spec.fn == "count" || spec.fn == "string_agg")
            incoming.key = agg_value_key(input, spec);
        else
            incoming.value = input;
        std::uint64_t position = 0;
        bool found = false;
        bool insert_here = false;
        values_.scan(key, [&](auto, const WindowValueCell& existing) {
            if (existing.window_end == window_end && existing.aggregate == aggregate) {
                if (!value_less_(existing, incoming) && !value_less_(incoming, existing)) {
                    found = true;
                    return false;
                }
                if ((is_percentile_fn(spec.fn) || spec.fn == "string_agg") &&
                    value_less_(incoming, existing)) {
                    insert_here = true;
                    return false;
                }
            }
            ++position;
            return true;
        });
        if (found) {
            auto entry = values_.at(key, position);
            if (entry.value.count == std::numeric_limits<std::int64_t>::max())
                throw std::runtime_error("SQL_STATE_ERROR: aggregate multiplicity overflow");
            ++entry.value.count;
            values_.put(key, position, entry.value);
        } else if (insert_here) {
            values_.insert(key, position, incoming);
        } else {
            values_.append(key, incoming);
        }
    }
    config::JsonValue finalize_values_(const std::string& key,
                                       std::int64_t window_end,
                                       std::size_t aggregate) const {
        const auto& spec = aggregates_[aggregate];
        if (is_percentile_fn(spec.fn)) {
            std::uint64_t total = 0;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end == window_end && cell.aggregate == aggregate) {
                    const auto multiplicity = static_cast<std::uint64_t>(cell.count);
                    if (multiplicity > std::numeric_limits<std::uint64_t>::max() - total)
                        throw std::runtime_error(
                            "SQL_STATE_ERROR: aggregate multiplicity overflow");
                    total += multiplicity;
                }
                return true;
            });
            if (!total)
                return {};
            const double rank = spec.percentile * static_cast<double>(total - 1);
            const auto lower = static_cast<std::uint64_t>(std::floor(rank));
            const auto upper = static_cast<std::uint64_t>(std::ceil(rank));
            std::uint64_t seen = 0;
            double lo = 0.0, hi = 0.0;
            bool have_lo = false;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end != window_end || cell.aggregate != aggregate)
                    return true;
                const auto end = seen + static_cast<std::uint64_t>(cell.count);
                if (!have_lo && lower < end) {
                    lo = cell.value.as_number();
                    have_lo = true;
                }
                if (upper < end) {
                    hi = cell.value.as_number();
                    return false;
                }
                seen = end;
                return true;
            });
            return config::JsonValue{lo + (hi - lo) * (rank - static_cast<double>(lower))};
        }
        if (spec.fn == "string_agg") {
            std::string result;
            bool first = true;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end != window_end || cell.aggregate != aggregate)
                    return true;
                const auto repetitions = spec.distinct ? std::int64_t{1} : cell.count;
                for (std::int64_t i = 0; i < repetitions; ++i) {
                    if (!first)
                        result += spec.separator;
                    result += cell.key;
                    first = false;
                }
                return true;
            });
            return first ? config::JsonValue{} : config::JsonValue{std::move(result)};
        }
        if (spec.fn == "array_agg") {
            config::JsonArray result;
            values_.scan(key, [&](auto index, const WindowValueCell& cell) {
                if (cell.window_end != window_end || cell.aggregate != aggregate)
                    return true;
                if (spec.distinct) {
                    const auto encoded = cell.value.serialize(0);
                    bool seen = false;
                    values_.scan(key, [&](auto prior, const WindowValueCell& candidate) {
                        if (prior == index)
                            return false;
                        if (candidate.window_end == window_end &&
                            candidate.aggregate == aggregate &&
                            candidate.value.serialize(0) == encoded) {
                            seen = true;
                            return false;
                        }
                        return true;
                    });
                    if (seen)
                        return true;
                }
                result.push_back(cell.value);
                return true;
            });
            return result.empty() ? config::JsonValue{} : config::JsonValue{std::move(result)};
        }
        std::int64_t distinct_count = 0;
        config::JsonValue result;
        bool have_result = false;
        values_.scan(key, [&](auto, const WindowValueCell& cell) {
            if (cell.window_end != window_end || cell.aggregate != aggregate)
                return true;
            if (spec.fn == "count") {
                ++distinct_count;
            } else if (!have_result || (spec.fn == "min" ? JsonValueLess{}(cell.value, result)
                                                         : JsonValueLess{}(result, cell.value))) {
                result = cell.value;
                have_result = true;
            }
            return true;
        });
        return spec.fn == "count" ? config::JsonValue{distinct_count} : result;
    }
    Row finalize_entry_window_(const std::string& key,
                               const WindowBucket& bucket,
                               std::int64_t window_end) const {
        Row result = bucket.group_values;
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            result.values[aggregates_[i].output_name] =
                values_.enabled() && split_values_(aggregates_[i])
                    ? finalize_values_(key, window_end, i)
                    : finalize_agg(bucket.agg_states[i], aggregates_[i]);
        }
        result.values[window_start_output_] = config::JsonValue{bucket.window_start};
        result.values[window_end_output_] = config::JsonValue{window_end};
        return result;
    }
    void erase_values_(const std::string& key, std::int64_t window_end) {
        if (!values_.enabled())
            return;
        std::uint64_t index = 0;
        while (index < values_.size(key)) {
            auto entry = values_.at(key, index);
            if (entry.value.window_end == window_end)
                values_.erase(key, index);
            else
                ++index;
        }
    }

    void handle_entry_record_(const Row& row) {
        const auto time = row.values.find(time_column_);
        if (time == row.values.end() || !time->second.is_number())
            return;
        const auto key = group_key_(row);
        bool folded = false;
        for (const auto& [start, end] : windows_for_(event_time_of(time->second))) {
            if (end <= drop_horizon_())
                continue;
            folded = true;
            std::uint64_t position = 0;
            bool found = false;
            entries_.scan(key, [&](auto, const auto& value) {
                if (value.begin()->first >= end) {
                    found = value.begin()->first == end;
                    return false;
                }
                ++position;
                return true;
            });
            EntryMap value;
            if (found) {
                auto entry = entries_.at(key, position);
                auto& bucket = entry.value.begin()->second;
                for (std::size_t i = 0; i < aggregates_.size(); ++i) {
                    if (values_.enabled() && split_values_(aggregates_[i]))
                        update_values_(key, end, i, row);
                    else
                        update_agg(bucket.agg_states[i], aggregates_[i], row);
                }
                entries_.put(key, position, entry.value);
            } else {
                WindowBucket bucket;
                bucket.window_start = start;
                bucket.agg_states.resize(aggregates_.size());
                for (std::size_t i = 0; i < group_keys_.size(); ++i) {
                    const auto field = row.values.find(group_keys_[i]);
                    if (field != row.values.end())
                        bucket.group_values.values[group_key_outputs_[i]] = field->second;
                }
                for (std::size_t i = 0; i < aggregates_.size(); ++i) {
                    if (values_.enabled() && split_values_(aggregates_[i]))
                        update_values_(key, end, i, row);
                    else
                        update_agg(bucket.agg_states[i], aggregates_[i], row);
                }
                value.emplace(end, std::move(bucket));
                entries_.insert(key, position, value);
            }
        }
        if (!folded && report_late_)
            emit_late_(row);
    }
    void fire_entries_(EventTime wm, Emitter<Row>& out) {
        Batch<Row> batch;
        entries_.visit_groups([&](const auto& key, auto count) {
            std::uint64_t retained = 0;
            for (std::uint64_t index = 0; index < count; ++index) {
                auto entry = entries_.at(key, index);
                const auto& value = *entry.value.begin();
                if (clink::sat_add(value.first, allowed_lateness_ms_) <= wm.millis()) {
                    Record<Row> fired{finalize_entry_window_(key, value.second, value.first)};
                    fired.set_event_time(EventTime{clink::sat_sub(value.first, 1)});
                    batch.push(std::move(fired));
                    if (batch.size() >= 64) {
                        out.emit_data(std::move(batch));
                        batch = Batch<Row>{};
                    }
                    erase_values_(key, value.first);
                } else {
                    if (retained != index)
                        entries_.put(key, retained, entry.value);
                    ++retained;
                }
            }
            entries_.truncate(key, retained);
        });
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }

    void handle_record_(const Row& row) {
        if (entries_.enabled()) {
            handle_entry_record_(row);
            return;
        }
        auto it = row.values.find(time_column_);
        if (it == row.values.end() || !it->second.is_number())
            return;
        // Transparent probe with the scratch key: no per-record string alloc;
        // only a NEW group's insert copies the key.
        const auto key = group_key_scratch_(row);
        if (working_.enabled())
            working_.load(std::string(key));
        auto sit = state_.find(key);
        if (sit == state_.end()) {
            sit = state_.emplace(std::string(key), std::map<std::int64_t, WindowBucket>{}).first;
        }
        fold_record_into_(sit->second, row, nullptr, drop_horizon_());
        if (sit->second.empty()) {
            const std::string owned = sit->first;
            if (persist_inmem_)
                keyed_state_().erase(owned);
            working_.erase(owned);
        } else {
            working_.commit(sit->first);
        }
    }

    // Append one fired pane straight into the typed output builders: group values
    // from the bucket, aggregates finalised in place, window bounds as int64. No
    // output Row is built.
    //
    // Returns false, having appended nothing, when this pane cannot ride the
    // columnar carrier, and the fire then goes out in row form:
    //   - the row path OMITS a group column that was absent from the record,
    //     while a fixed column list would emit it as null, and those are
    //     different rows. Rare (a record missing a GROUP BY column) but silent,
    //     so it is checked per pane rather than assumed away;
    //   - a cell the sidecar would not hand back unchanged (try_append_row): a
    //     TIMESTAMP, SMALLINT or DATE key, say, which the layout stores as text.
    bool append_pane_columnar_(const WindowBucket& b, std::int64_t win_end) {
        if (b.group_values.values.size() != group_key_outputs_.size()) {
            return false;
        }
        pane_values_.clear();
        pane_values_.reserve(pane_cols_.size());
        pane_cells_.clear();
        pane_cells_.reserve(pane_cols_.size());
        for (const auto& pc : pane_cols_) {
            switch (pc.src) {
                case PaneSrc::Group: {
                    const auto* v = row_columnar_detail::field(b.group_values,
                                                               group_key_outputs_[pc.idx].str());
                    if (v == nullptr) {
                        return false;  // as above: an absent group value, not a null one
                    }
                    pane_cells_.push_back(v);
                    continue;
                }
                case PaneSrc::Agg:
                    pane_values_.push_back(finalize_agg(b.agg_states[pc.idx], aggregates_[pc.idx]));
                    break;
                case PaneSrc::WinStart:
                    pane_values_.emplace_back(static_cast<std::int64_t>(b.window_start));
                    break;
                case PaneSrc::WinEnd:
                    pane_values_.emplace_back(static_cast<std::int64_t>(win_end));
                    break;
            }
            // Filled in below, once pane_values_ has stopped moving.
            pane_cells_.push_back(nullptr);
        }
        std::size_t next_value = 0;
        for (std::size_t i = 0; i < pane_cols_.size(); ++i) {
            if (pane_cols_[i].src != PaneSrc::Group) {
                pane_cells_[i] = &pane_values_[next_value++];
            }
        }
        // The same event-time stamp as the row fire: end - 1.
        return columnar_out_->try_append_row(pane_cells_, EventTime{clink::sat_sub(win_end, 1)});
    }

    // Resolve the planner-declared output schema against the fields a fired pane
    // actually produces. Columnar output is enabled only when the two name sets
    // match EXACTLY: a declared column with no source would be emitted as null,
    // and a produced field with no column would be dropped. Either is a silent
    // difference from the row path, so neither is allowed.
    void init_columnar_output_() {
        if (output_schema_.empty()) {
            return;
        }
        std::vector<PaneCol> plan;
        plan.reserve(output_schema_.size());
        for (const auto& c : output_schema_) {
            const auto g = std::find(group_key_outputs_.begin(), group_key_outputs_.end(), c.name);
            if (g != group_key_outputs_.end()) {
                plan.push_back(
                    {PaneSrc::Group, static_cast<std::size_t>(g - group_key_outputs_.begin())});
                continue;
            }
            const auto a = std::find_if(aggregates_.begin(),
                                        aggregates_.end(),
                                        [&](const AggSpec& s) { return s.output_name == c.name; });
            if (a != aggregates_.end()) {
                plan.push_back({PaneSrc::Agg, static_cast<std::size_t>(a - aggregates_.begin())});
                continue;
            }
            if (c.name == window_start_output_) {
                plan.push_back({PaneSrc::WinStart, 0});
                continue;
            }
            if (c.name == window_end_output_) {
                plan.push_back({PaneSrc::WinEnd, 0});
                continue;
            }
            return;  // a declared column nothing produces: stay row form
        }
        // And nothing produced is left undeclared. finalize_window_ always emits
        // both window bounds, so both must appear.
        const std::size_t produced = group_key_outputs_.size() + aggregates_.size() +
                                     (window_start_output_.empty() ? 0 : 1) +
                                     (window_end_output_.empty() ? 0 : 1);
        if (plan.size() != produced) {
            return;
        }
        pane_cols_ = std::move(plan);
        columnar_out_.emplace(output_schema_);
    }

    void fire_due_(EventTime wm, Emitter<Row>& out) {
        if (entries_.enabled()) {
            fire_entries_(wm, out);
            return;
        }
        const auto wm_value = wm.millis();
        // Nothing can be due: skip the scan of every group. A watermark arrives once per
        // batch, so without this the operator walked all of state_ per batch even when no
        // window was close to firing - O(batches x groups). earliest_win_end_ is a lower
        // bound, so this can only ever skip a scan that would have found nothing.
        if (earliest_win_end_ != std::numeric_limits<std::int64_t>::max() &&
            clink::sat_add(earliest_win_end_, allowed_lateness_ms_) > wm_value) {
#ifndef NDEBUG
            // The bound must never exceed the true minimum, or this early-out skips a due
            // window and silently loses output. It is maintained at each window-creation
            // site, so a NEW creation site that forgets to update it would break the
            // invariant in a way no output test necessarily catches - the fully-columnar
            // WS6 fold, for instance, is not reached by the file source at all, so a
            // regression there would pass the SQL suite. This check makes any test that
            // exercises a missed site fail loudly in a debug build.
            working_.scan([&](const auto& dbg_k, const auto& dbg_win) {
                (void)dbg_k;
                if (!dbg_win.empty()) {
                    assert(earliest_win_end_ <= dbg_win.begin()->first &&
                           "earliest_win_end_ exceeds the true minimum window_end: a window "
                           "creation site is not updating it, so fire_due_ can skip a due "
                           "window");
                }
            });
#endif
            return;
        }
        // Born-columnar fire: panes append into the typed builders and the batch
        // is emitted with an Arrow sidecar. A pane the carrier cannot represent
        // (see append_pane_columnar_) drops this WHOLE fire back to row form,
        // converting whatever was appended so the emission order is preserved.
        const bool columnar = columnar_out_.has_value() && damper_.active();
        bool bailed = false;
        Batch<Row> emit_batch;
        auto bail = [&] {
            bailed = true;
            clink::detail::columnar_output_bail_counter().fetch_add(1, std::memory_order_relaxed);
            if (auto rb = columnar_out_->finish(); rb != nullptr) {
                for (const auto& rec : columnar_row_batch(rb)) {
                    emit_batch.push(rec);
                }
            }
        };
        working_.visit([&](const auto& k, auto& by_window) {
            (void)k;
            for (auto it = by_window.begin(); it != by_window.end();) {
                // Fire-once-after-grace-band: hold a window open until the
                // watermark passes window_end + allowed_lateness, so late-but-
                // within-band records are folded in before the single emit. With
                // the default lateness 0 this is "fire + purge at window_end <=
                // watermark", unchanged. Past the band, the late guard in
                // fold_record_into_ drops further records.
                if (clink::sat_add(it->first, allowed_lateness_ms_) > wm_value) {
                    ++it;
                    continue;
                }
                if (columnar && !bailed) {
                    if (append_pane_columnar_(it->second, it->first)) {
                        it = by_window.erase(it);
                        continue;
                    }
                    bail();
                }
                // Same event-time stamp as the timer fires above: end - 1.
                Record<Row> fired{finalize_window_(it->second, it->first)};
                fired.set_event_time(EventTime{clink::sat_sub(it->first, 1)});
                emit_batch.push(std::move(fired));
                it = by_window.erase(it);
            }
            if (by_window.empty()) {
                if (persist_inmem_)
                    keyed_state_().erase(k);
                return false;
            }
            return true;
        });

        // The scan erased every due window, so the previous bound is stale (too low).
        // Recompute it exactly - each group's window map is ordered, so its smallest
        // window_end is begin(). O(groups), but only on a watermark that actually fired,
        // where the scan above already cost that much.
        earliest_win_end_ = std::numeric_limits<std::int64_t>::max();
        working_.scan([&](const auto& k, const auto& by_window) {
            (void)k;
            if (!by_window.empty()) {
                earliest_win_end_ = std::min(earliest_win_end_, by_window.begin()->first);
            }
        });
        std::size_t emitted = emit_batch.size();
        if (columnar && !bailed) {
            emitted += columnar_out_->rows();
            if (auto rb = columnar_out_->finish(); rb != nullptr) {
                out.emit_data(columnar_row_batch(rb));
            }
        }
        if (!emit_batch.empty())
            out.emit_data(std::move(emit_batch));
        // A windowed fire emits one row per group per due window, which for most
        // queries is far too few for a RecordBatch to pay for itself. The damper
        // learns that from the first few fires and stops building them.
        if (emitted > 0) {
            damper_.observed(emitted);
        }
    }

    // Record the latest event-time watermark seen, across every ingest path.
    void note_watermark_(EventTime wm) {
        have_wm_ = true;
        if (wm.millis() > current_wm_)
            current_wm_ = wm.millis();
    }

    // Late-data cutoff: a window whose end is <= this has already fired (and, at
    // the default allowed_lateness of 0, been erased), so a record landing in it
    // now is too late. Before the first watermark nothing is late.
    static constexpr std::int64_t kNoDropHorizon = std::numeric_limits<std::int64_t>::min();
    [[nodiscard]] std::int64_t drop_horizon_() const {
        return have_wm_ ? clink::sat_sub(current_wm_, allowed_lateness_ms_) : kNoDropHorizon;
    }

    // Surface a dropped late record to the dead-letter channel (opt-in). Late
    // records are valid but past their window's grace band; routing them here
    // gives a recoverable/observable side stream instead of a silent drop. It is
    // best-effort and not barrier-tied (a replayed late record is re-reported).
    void emit_late_(const Row& row) const {
        auto* rt = this->runtime();
        if (rt == nullptr)
            return;
        clink::BadRecord br;
        // Read only outside clink (the logging queue, or a host's own queue),
        // so it is external JSON: a NaN or infinity is null.
        br.payload =
            clink::config::JsonValue{clink::sql::to_json_object(row.values)}.serialize_external();
        br.error = "late record dropped: window fired and purged";
        br.connector = "sql_window";
        br.direction = "operator";
        rt->report_bad_record(br);
    }

    bool effective_async_ = false;
    // True when a state backend is attached but the KeyedState paths are not: the
    // in-memory windows are then flushed to the "win" slot at snapshot time and
    // reloaded in open(), so an open window survives a restore.
    bool persist_inmem_ = false;
    bool have_wm_ = false;
    std::int64_t current_wm_ = 0;
    // Grace period a fired window is kept open: it fires once when the watermark
    // passes window_end + allowed_lateness_ms_, including late-but-within-band
    // records. 0 (default) = fire at window_end, drop anything later.
    std::int64_t allowed_lateness_ms_ = 0;
    // When true, fully-late dropped records are reported to the dead-letter
    // channel; default false = silent drop.
    bool report_late_ = false;
    Kind kind_;
    std::string time_column_;
    std::int64_t size_ms_;
    std::int64_t slide_ms_;
    std::vector<std::string> group_keys_;
    std::vector<AggSpec> aggregates_;
    std::vector<clink::config::InternedName> group_key_outputs_;
    clink::config::InternedName window_start_output_;
    clink::config::InternedName window_end_output_;
    clink::FlatMap<std::string,
                   std::map<std::int64_t, WindowBucket>,
                   TransparentKeyHash,
                   std::equal_to<>>
        state_;
    using EntryMap = std::map<std::int64_t, WindowBucket>;
    PartitionedList<EntryMap> entries_;
    PartitionedList<WindowValueCell> values_;
    WorkingSet<decltype(state_)> working_{state_};
    // A LOWER BOUND on the smallest window_end held anywhere in state_, so a watermark
    // that cannot fire anything costs one comparison instead of a scan of every group.
    //
    // fire_due_ used to walk the whole of state_ on EVERY watermark, and a watermark is
    // emitted once per batch. That is O(batches x groups) for a query whose windows are
    // not yet due - which is the normal case for a long window. Measured on 2M records
    // with an advancing watermark and a 1-hour window: 1.23s at 1,000 groups against
    // 5.29s at 200,000, on identical per-record work.
    //
    // The invariant is one-sided ON PURPOSE: this may be SMALLER than the true minimum
    // (a stale-low bound costs a scan that finds nothing, which is merely slow) but must
    // never be LARGER (that would skip a due window and lose output). Every window
    // creation lowers it with min(); fire_due_ recomputes it exactly after a scan, when
    // the O(groups) walk has been paid for anyway.
    mutable std::int64_t earliest_win_end_ = std::numeric_limits<std::int64_t>::max();
    mutable std::string key_scratch_;           // group_key_scratch_'s reused buffer
    std::vector<std::string> columnar_needed_;  // time + group + agg-input columns

    // Born-columnar output (D4): the planner-declared output schema, the typed
    // builder over it, and where each of its columns comes from in a fired pane.
    // columnar_out_ empty = the row-form fire, which is the default.
    enum class PaneSrc : std::uint8_t { Group, Agg, WinStart, WinEnd };
    struct PaneCol {
        PaneSrc src;
        std::size_t idx;  // into group_key_outputs_ / aggregates_; unused otherwise
    };
    std::vector<RowColumn> output_schema_;
    std::optional<RowColumnarOutput> columnar_out_;
    std::vector<PaneCol> pane_cols_;
    // Scratch for one pane's cells, reused across panes: the finalised
    // aggregates and window bounds, and a pointer per output column.
    std::vector<clink::config::JsonValue> pane_values_;
    std::vector<const clink::config::JsonValue*> pane_cells_;
    ColumnarOutputDamper damper_;
};

// Session-window aggregate. Per-group state is an ordered map keyed
// by session start. Each new event either extends an existing session,
// merges multiple sessions whose [start - gap, end + gap] intervals
// the event bridges, or opens a new session. Watermarks fire sessions
// whose end + gap <= watermark (no further event can extend them).
class SessionWindowRowOp final : public Operator<Row, Row> {
public:
    SessionWindowRowOp(std::string time_column,
                       std::int64_t gap_ms,
                       std::vector<std::string> group_keys,
                       std::vector<AggSpec> aggregates,
                       std::vector<std::string> group_key_outputs = {},
                       std::string window_start_output = "window_start",
                       std::string window_end_output = "window_end")
        : time_column_(std::move(time_column)),
          gap_ms_(gap_ms),
          group_keys_(std::move(group_keys)),
          aggregates_(std::move(aggregates)),
          group_key_outputs_(intern_names(group_key_outputs)),
          window_start_output_(std::move(window_start_output)),
          window_end_output_(std::move(window_end_output)) {
        if (group_key_outputs_.size() != group_keys_.size()) {
            // default: emit each key under its raw name
            group_key_outputs_ = intern_names(group_keys_);
        }
        if (gap_ms_ <= 0)
            throw std::runtime_error("session_window_row: gap_ms must be > 0");
        columnar_needed_.push_back(time_column_);
        for (const auto& k : group_keys_) {
            columnar_needed_.push_back(k);
        }
        for (const auto& a : aggregates_) {
            if (!a.input_column.empty()) {
                columnar_needed_.push_back(a.input_column);
            }
        }
    }

    // Grace band for late records (fire the session once at end + gap + this).
    void set_allowed_lateness_ms(std::int64_t v) { allowed_lateness_ms_ = v < 0 ? 0 : v; }
    // Route fully-late dropped records (new-session branch) to the dead-letter channel.
    void set_report_late(bool v) { report_late_ = v; }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            for (const auto& rec : element.as_data())
                handle_record_(rec.value());
        } else if (element.is_watermark()) {
            auto wm = element.as_watermark();
            if (!wm.is_idle()) {
                have_wm_ = true;
                if (wm.timestamp().millis() > current_wm_)
                    current_wm_ = wm.timestamp().millis();
                fire_due_(wm.timestamp(), out);
            }
            this->on_watermark(wm, out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    // Auto-on the async/disaggregated path when the bound backend defers reads:
    // per-group session maps live in KeyedState keyed by the GROUP KEY (routing
    // matches the keyer), and each fold registers an event-time timer at the
    // session's end + gap + lateness so firing point-reads only the due group's
    // map - never a scan of all groups. Default (non-deferring backend) keeps the
    // byte-identical in-memory state_ + watermark scan.
    void open() override {
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        // Durability for the in-memory path, the same shape WindowRowOp and
        // AggregateRowOp use. A session carries strictly more state than a fixed
        // window - its extent is mutable, so an unfired session holds records that
        // may still merge - and without this it lived only in state_ and was lost
        // on restore, with the source resuming past the records that built it.
        persist_inmem_ =
            !effective_async_ && this->runtime() != nullptr && this->runtime()->has_state_backend();

        if (entries_.bind(
                this->runtime(), "sesswin.entries", session_map_codec(), [](const auto& values) {
                    std::size_t bytes = sizeof(values);
                    for (const auto& [key, value] : values)
                        bytes += sizeof(key) + 4 * sizeof(void*) +
                                 aggregate_bucket_retained_bytes(value);
                    return bytes;
                })) {
            if (std::any_of(aggregates_.begin(), aggregates_.end(), splits_aggregate_values)) {
                values_.bind(
                    this->runtime(),
                    "sesswin.values",
                    window_value_cell_codec(),
                    [](const WindowValueCell& cell) {
                        return sizeof(cell) + cell.key.capacity() + 1 +
                               cell.value.retained_bytes() - sizeof(cell.value);
                    },
                    {},
                    /*companion=*/true);
                if (values_.restored() && !entries_.restored())
                    throw std::runtime_error(
                        "SQL_SPILL_ERROR: session value format has no session metadata");
            }
            if (persist_inmem_ && !entries_.restored())
                keyed_state_().scan([&](const auto& key, const auto& values) {
                    for (const auto& value : values) {
                        Session session = value.second;
                        migrate_values_(key, value.first, session);
                        entries_.append(key, EntryMap{{value.first, std::move(session)}});
                    }
                });
            if (entries_.restored() && values_.enabled() && !values_.restored()) {
                entries_.groups([&](const auto& key, auto count) {
                    for (std::uint64_t index = 0; index < count; ++index) {
                        auto entry = entries_.at(key, index);
                        auto& [start, session] = *entry.value.begin();
                        migrate_values_(key, start, session);
                        entries_.put(key, index, entry.value);
                    }
                });
            }
            return;
        }

        working_.bind(
            this->runtime() && !effective_async_ ? this->runtime()->memory_budget() : nullptr,
            session_map_codec(),
            [](const auto& windows) {
                std::size_t bytes = sizeof(windows);
                for (const auto& [end, bucket] : windows)
                    bytes +=
                        sizeof(end) + 4 * sizeof(void*) + aggregate_bucket_retained_bytes(bucket);
                return bytes;
            });
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan(
                [&](const std::string& key, const std::map<std::int64_t, Session>& by_session) {
                    if (by_session.empty()) {
                        return;
                    }
                    working_.restore(key, by_session);
                });
        }
    }

    // Flush the in-memory sessions to the backend at checkpoint time. fire_due_
    // erases a fired session but keeps its (now empty) group entry, so the flush
    // overwrites the group and a fired session is never resurrected by a restore.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot = "") override {
        Operator<Row, Row>::snapshot_timers(backend, op_id, slot);
        // Same cut rule as the tumbling operator above: a replayed late
        // record must meet the restored horizon, or it opens a spurious
        // second session beside one whose row already committed.
        std::array<std::byte, 9> wm_bytes{};
        const auto wv = static_cast<std::uint64_t>(current_wm_);
        for (int i = 0; i < 8; ++i) {
            wm_bytes[static_cast<std::size_t>(i)] = static_cast<std::byte>((wv >> (i * 8)) & 0xFF);
        }
        wm_bytes[8] = static_cast<std::byte>(have_wm_ ? 1 : 0);
        const std::string wm_key = std::string("sesswin.wm") + slot;
        backend.put_operator_state(
            op_id,
            StateBackend::KeyView{wm_key.data(), wm_key.size()},
            StateBackend::ValueView{reinterpret_cast<const char*>(wm_bytes.data()),
                                    wm_bytes.size()});
        if (entries_.enabled()) {
            entries_.snapshot();
            if (values_.enabled())
                values_.snapshot();
            if (persist_inmem_) {
                auto legacy = keyed_state_();
                entries_.groups([&](const auto& key, auto) { legacy.erase(key); });
            }
            return;
        }
        if (!persist_inmem_) {
            return;  // the async path already holds its sessions in KeyedState
        }
        auto kv = keyed_state_();
        working_.scan([&](const auto& key, const auto& by_session) { kv.put(key, by_session); });
    }
    void restore_timers(StateBackend& backend,
                        OperatorId op_id,
                        const std::string& slot = "") override {
        Operator<Row, Row>::restore_timers(backend, op_id, slot);
        const std::string wm_key = std::string("sesswin.wm") + slot;
        const auto v =
            backend.get_operator_state(op_id, StateBackend::KeyView{wm_key.data(), wm_key.size()});
        if (v.has_value() && v->size() >= 9) {
            std::uint64_t raw = 0;
            for (int i = 0; i < 8; ++i) {
                raw |= static_cast<std::uint64_t>(static_cast<std::uint8_t>((*v)[i])) << (i * 8);
            }
            current_wm_ = static_cast<std::int64_t>(raw);
            have_wm_ = static_cast<std::uint8_t>((*v)[8]) != 0;
        }
    }
    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }
    // The fire (on_event_time_timers_async) reads + writes the group's session map.
    [[nodiscard]] bool fires_state_touching_timers() const noexcept override {
        return effective_async_;
    }
    [[nodiscard]] bool fires_async_event_time_timers() const noexcept override {
        return effective_async_;
    }
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    // Async path: the runner delivers the watermark here the instant it is pulled
    // (before the deferred fire), so the fold's late-drop horizon and the timer
    // fire's due-check see the same watermark the sync process() would. Idle
    // watermarks carry no timestamp.
    void on_watermark_observed(Watermark wm) override {
        if (wm.is_idle()) {
            return;
        }
        have_wm_ = true;
        if (wm.timestamp().millis() > current_wm_) {
            current_wm_ = wm.timestamp().millis();
        }
    }

    // A record at `ts` is too late iff even a brand-new single-event session
    // [ts, ts] would already have fired and been purged (ts + gap is at/under
    // the current watermark, less allowed_lateness). It is only applied in the
    // "open a new session" branch of the fold: a record that merges into a still
    // -live session legitimately extends it (the session's end is beyond the
    // watermark), so merge always proceeds. Sessions fold synchronously on the
    // sync and columnar paths, so the live watermark is the ingest watermark.
    [[nodiscard]] bool session_too_late_(std::int64_t ts) const {
        return have_wm_ &&
               clink::sat_add(ts, gap_ms_) <= clink::sat_sub(current_wm_, allowed_lateness_ms_);
    }

    // Surface a dropped late record to the dead-letter channel (opt-in); see the
    // WindowRowOp equivalent. Best-effort, not barrier-tied.
    void emit_late_(const Row& row) const {
        auto* rt = this->runtime();
        if (rt == nullptr)
            return;
        clink::BadRecord br;
        // Read only outside clink (the logging queue, or a host's own queue),
        // so it is external JSON: a NaN or infinity is null.
        br.payload =
            clink::config::JsonValue{clink::sql::to_json_object(row.values)}.serialize_external();
        br.error = "late record dropped: session fired and purged";
        br.connector = "sql_session_window";
        br.direction = "operator";
        rt->report_bad_record(br);
    }

    // Columnar ingest: buffer columnar data via the time / group / agg-input
    // columns read straight from the sidecar into a narrow row; session firing
    // stays on the watermark via process(). The runner only routes columnar
    // DATA here. Disabled on the async path (which ingests via process_async
    // over KeyedState), mirroring WindowRowOp.
    [[nodiscard]] bool supports_columnar() const noexcept override { return !effective_async_; }

    bool process_columnar(const StreamElement<Row>& element, Emitter<Row>& /*out*/) override {
        if (!element.is_data() || !element.as_data().is_columnar()) {
            return false;
        }
        const auto& rb = element.as_data().arrow();
        if (!rb) {
            return false;
        }
        if (entries_.enabled()) {
            for (std::int64_t index = 0; index < rb->num_rows(); ++index)
                handle_record_(read_spill_input_row(*rb, index, columnar_needed_));
            return true;
        }
        const std::int64_t n = rb->num_rows();
        // WS6: fully-columnar session fold when every aggregate is vectorisable.
        // Sessions are sequential (merge-on-gap) so this is not a slice fold, but
        // it still reads cells straight from Arrow with no per-record Row, and is
        // reachable now that assign_timestamps_row forwards columnar batches. Not
        // subject to the projection-benefit gate (it builds no Row regardless of
        // width). A session with min/max / string_agg / percentile falls through.
        if (aggs_vectorisable(aggregates_, *rb)) {
            vectorised_session_fold_(*rb);
            return true;
        }
        if (!ws3_columnar_projection_benefit(columnar_needed_.size(), *rb)) {
            return false;  // no projection benefit: the row path is faster here
        }
        struct Col {
            const std::string* name;
            // Interned once per batch: the row loop below writes this name into a
            // Row per record, and interning there would put a hash and a probe on
            // every column of every record.
            clink::config::InternedName iname;
            int idx;
            std::shared_ptr<arrow::DataType> type;
        };
        std::vector<Col> cols;
        cols.reserve(columnar_needed_.size());
        for (const auto& nm : columnar_needed_) {
            const int idx = rb->schema()->GetFieldIndex(nm);
            if (idx >= 0) {
                cols.push_back(
                    {&nm, clink::config::InternedName{nm}, idx, rb->schema()->field(idx)->type()});
            }
        }
        // WS3 within-batch group-by: amortise the per-record state_[group_key]
        // hash probe. Group the batch's rows by group key (first-seen order) and
        // fold each group's events into its session map behind ONE state_ probe.
        // fold_session_ runs per row in arrival order exactly as handle_record_
        // does; session merges within a key are order-sensitive, but within-group
        // order is preserved and cross-group folds touch disjoint session maps,
        // so the result is byte-identical for every aggregate. Bad-time rows are
        // skipped before grouping (matching handle_record_'s guard), so no empty
        // state_ entry is created.
        std::vector<Row> rows;
        rows.reserve(static_cast<std::size_t>(n));
        for (std::int64_t i = 0; i < n; ++i) {
            Row row;
            for (const auto& c : cols) {
                row.values[c.iname] = row_columnar_detail::read_cell(c.type, *rb->column(c.idx), i);
            }
            rows.push_back(std::move(row));
        }
        clink::FlatMap<std::string, std::size_t, TransparentKeyHash, std::equal_to<>> group_of;
        std::vector<std::vector<std::int64_t>> groups;
        std::vector<std::string> group_keys;
        for (std::int64_t i = 0; i < n; ++i) {
            const Row& r = rows[static_cast<std::size_t>(i)];
            const auto tit = r.values.find(time_column_);
            if (tit == r.values.end() || !tit->second.is_number()) {
                continue;  // bad time: handle_record_ would return early, no state_ entry
            }
            const auto key = group_key_scratch_(r);
            auto git = group_of.find(key);
            if (git == group_of.end()) {
                group_of.emplace(std::string(key), groups.size());
                groups.push_back({i});
                group_keys.emplace_back(key);
            } else {
                groups[git->second].push_back(i);
            }
        }
        const std::int64_t late_bound = late_bound_();
        for (std::size_t g = 0; g < groups.size(); ++g) {
            working_.load(group_keys[g]);
            auto& by_session = state_[group_keys[g]];
            for (const std::int64_t idx : groups[g]) {
                const Row& r = rows[static_cast<std::size_t>(idx)];
                const auto ts = event_time_of(r.values.find(time_column_)->second);
                fold_session_(by_session, r, ts, late_bound);
            }
            working_.commit(group_keys[g]);
        }
        return true;
    }

    std::string name() const override { return "session_window_row"; }

private:
    struct Session {
        std::int64_t start;
        std::int64_t end;  // last event timestamp seen
        std::vector<AggState> agg_states;
        Row group_values;
    };
    // One per live session, so the same per-pane budget as WindowBucket applies. See the
    // note on that assert for why the bound is written in members rather than bytes.
    static_assert(sizeof(Session) <=
                      sizeof(std::vector<AggState>) + sizeof(Row) + 3 * sizeof(std::int64_t),
                  "Session grew, and it is allocated once per live session. Per-session "
                  "storage for a new aggregate family belongs in AggStateExtras.");

    static void merge_into(Session& dst,
                           Session& src,
                           const std::vector<AggSpec>& specs,
                           bool split_values = false) {
        dst.start = std::min(dst.start, src.start);
        dst.end = std::max(dst.end, src.end);
        for (std::size_t i = 0; i < specs.size(); ++i) {
            const auto& spec = specs[i];
            auto& a = dst.agg_states[i];
            const auto& b = src.agg_states[i];
            // UDAF (SQLOPT-3): merge the opaque accumulators. A merge-less UDAF
            // cannot combine two sessions, so reject clearly (silently dropping
            // src's state was the exact prior bug fixed for the built-in
            // families). Skip the built-in field merges below for a UDAF spec.
            if (spec.is_udaf) {
                if (b.udaf_initialised) {
                    ensure_udaf_init(a, *spec.udaf);
                    if (!spec.udaf->has_merge()) {
                        throw std::runtime_error(
                            "UDAF '" + spec.fn +
                            "' used in a SESSION window but has no merge closure; register a merge "
                            "closure or use it only with TUMBLE/HOP/CUMULATE/GROUP BY");
                    }
                    // DISTINCT folded each side's tuples into its own opaque
                    // accumulator; a tuple seen by both sides would be folded
                    // twice by merge and cannot be un-folded. Reject rather
                    // than miscount.
                    if (spec.distinct) {
                        throw std::runtime_error(
                            "DISTINCT " + spec.fn +
                            " cannot merge SESSION windows (cross-session dedup is not possible "
                            "over an opaque accumulator); use TUMBLE/HOP/CUMULATE/GROUP BY");
                    }
                    a.extras().udaf_acc = spec.udaf->merge(std::move(a.extras_read().udaf_acc),
                                                           b.extras_read().udaf_acc);
                }
                continue;
            }
            if (split_values && splits_aggregate_values(spec))
                continue;
            // Generic accumulator merge. Every aggregate reads only its own
            // AggState fields at finalize, so merging all of them when two
            // sessions combine is safe and keeps SUM/AVG/COUNT, the variance
            // family, STRING_AGG, PERCENTILE and ARRAY_AGG correct across a
            // merge (previously only SUM/AVG/COUNT were merged, silently
            // dropping the others' buffered state).
            a.running_sum += b.running_sum;
            a.running_sum_sq += b.running_sum_sq;
            a.running_count += b.running_count;
            // #56: merge the exact decimal sum across the combined sessions.
            if (b.sum_dec_started) {
                if (a.sum_dec_started) {
                    if (auto s = clink::config::dec_add(a.extras_read().running_sum_dec,
                                                        b.extras_read().running_sum_dec))
                        a.extras().running_sum_dec = *s;
                    else
                        a.sum_dec_complete = false;
                } else {
                    a.extras().running_sum_dec = b.extras_read().running_sum_dec;
                    a.sum_dec_started = true;
                }
            }
            a.sum_saw_decimal = a.sum_saw_decimal || b.sum_saw_decimal;
            // A double summed on either side makes the merged sum a double.
            a.sum_dec_complete = a.sum_dec_complete && b.sum_dec_complete;
            for (const auto& [k, c] : b.extras_read().value_counts)
                a.extras().value_counts[k] += c;
            for (const auto& [k, c] : b.extras_read().minmax_counts)
                a.extras().minmax_counts[k] += c;
            a.extras().percentile_values.insert(a.extras_read().percentile_values.end(),
                                                b.extras_read().percentile_values.begin(),
                                                b.extras_read().percentile_values.end());
            a.extras().array_values.insert(a.extras_read().array_values.end(),
                                           b.extras_read().array_values.begin(),
                                           b.extras_read().array_values.end());
            // Running MIN / MAX hold a single value (the append-only window
            // path); merge by comparison rather than addition.
            if (spec.fn == "min") {
                if (!a.initialised) {
                    a.running_min = b.running_min;
                    a.initialised = b.initialised;
                } else if (b.initialised) {
                    // #56: decimal-aware order BEFORE the lexical string branch.
                    if (clink::config::is_dec_string(a.running_min) ||
                        clink::config::is_dec_string(b.running_min)) {
                        auto da = clink::config::as_decimal(a.running_min);
                        auto db = clink::config::as_decimal(b.running_min);
                        if (da && db && clink::config::dec_compare(*db, *da) < 0)
                            a.running_min = b.running_min;
                    } else if (a.running_min.is_number() && b.running_min.is_number()) {
                        if (b.running_min.as_number() < a.running_min.as_number())
                            a.running_min = b.running_min;
                    } else if (a.running_min.is_string() && b.running_min.is_string()) {
                        if (b.running_min.as_string() < a.running_min.as_string())
                            a.running_min = b.running_min;
                    }
                }
            } else if (spec.fn == "max") {
                if (!a.initialised) {
                    a.running_max = b.running_max;
                    a.initialised = b.initialised;
                } else if (b.initialised) {
                    // #56: decimal-aware order BEFORE the lexical string branch.
                    if (clink::config::is_dec_string(a.running_max) ||
                        clink::config::is_dec_string(b.running_max)) {
                        auto da = clink::config::as_decimal(a.running_max);
                        auto db = clink::config::as_decimal(b.running_max);
                        if (da && db && clink::config::dec_compare(*db, *da) > 0)
                            a.running_max = b.running_max;
                    } else if (a.running_max.is_number() && b.running_max.is_number()) {
                        if (b.running_max.as_number() > a.running_max.as_number())
                            a.running_max = b.running_max;
                    } else if (a.running_max.is_string() && b.running_max.is_string()) {
                        if (b.running_max.as_string() > a.running_max.as_string())
                            a.running_max = b.running_max;
                    }
                }
            }
        }
    }

    // Concatenated group-key values (0x1f separator; null/missing skipped). The
    // state_ key and the within-batch grouping key. The scratch variant is the
    // zero-alloc per-record form (see WindowRowOp).
    std::string_view group_key_scratch_(const Row& row) const {
        key_scratch_.clear();
        for (std::size_t i = 0; i < group_keys_.size(); ++i) {
            if (i > 0)
                key_scratch_ += '\x1f';
            auto vit = row.values.find(group_keys_[i]);
            if (vit != row.values.end() && !vit->second.is_null()) {
                vit->second.serialize_into(key_scratch_);
            }
        }
        return key_scratch_;
    }
    std::string group_key_(const Row& row) const { return std::string(group_key_scratch_(row)); }

    // Merge one event (at `ts`) into a group's session map WITHOUT touching
    // state_ - the inner body of handle_record_. The within-batch group-by
    // reuses this so a group's rows fold behind ONE state_ probe in arrival
    // order, byte-identical to the per-record path (session merges within a key
    // are order-sensitive, so input order is preserved).
    // Late-drop bound: a fresh single-event session [ts,ts] is too late iff
    // ts + gap <= late_bound. INT64_MIN (no watermark yet) never drops. Frozen
    // at ingest on the async path so a watermark advancing between ingest and
    // the deferred fold cannot drop a record that was on time when received;
    // the sync callers pass the live bound.
    [[nodiscard]] std::int64_t late_bound_() const {
        return have_wm_ ? clink::sat_sub(current_wm_, allowed_lateness_ms_)
                        : std::numeric_limits<std::int64_t>::min();
    }

    // Fold one event into a group's session map and return the start of the
    // session it landed in (nullopt if dropped as late) so the async path can
    // register that session's firing timer. `late_bound` is the frozen
    // late-drop horizon (see late_bound_()).
    std::optional<std::int64_t> fold_session_(std::map<std::int64_t, Session>& by_session,
                                              const Row& row,
                                              std::int64_t ts,
                                              std::int64_t late_bound) const {
        // Find sessions that the new event extends or merges. Iterate
        // upper-bound back: any session with end + gap >= ts and
        // start - gap <= ts overlaps.
        std::vector<std::int64_t> overlap_starts;
        for (auto it = by_session.begin(); it != by_session.end(); ++it) {
            const auto& s = it->second;
            if (clink::sat_add(s.end, gap_ms_) < ts)
                continue;  // session already ended
            if (s.start > clink::sat_add(ts, gap_ms_))
                break;  // future session, no overlap
            overlap_starts.push_back(it->first);
        }

        if (overlap_starts.empty()) {
            // No live session to extend: this record would open a fresh session.
            // If that session has already fired and been purged, the record is
            // late - drop it rather than re-create the window and re-fire.
            if (clink::sat_add(ts, gap_ms_) <= late_bound) {
                if (report_late_)
                    emit_late_(row);
                return std::nullopt;
            }
            Session s;
            s.start = ts;
            s.end = ts;
            s.agg_states.resize(aggregates_.size());
            for (std::size_t i = 0; i < group_keys_.size(); ++i) {
                auto v = row.values.find(group_keys_[i]);
                if (v != row.values.end())
                    s.group_values.values[group_key_outputs_[i]] = v->second;
            }
            for (std::size_t i = 0; i < aggregates_.size(); ++i) {
                update_agg(s.agg_states[i], aggregates_[i], row);
            }
            by_session.emplace(ts, std::move(s));
            return ts;
        }

        // Merge all overlapping sessions plus the new event into the
        // earliest session. Remove the others from the map.
        Session merged = std::move(by_session[overlap_starts.front()]);
        for (std::size_t i = 1; i < overlap_starts.size(); ++i) {
            auto& s = by_session[overlap_starts[i]];
            merge_into(merged, s, aggregates_);
            by_session.erase(overlap_starts[i]);
        }
        by_session.erase(overlap_starts.front());

        // Update with the new event.
        merged.start = std::min(merged.start, ts);
        merged.end = std::max(merged.end, ts);
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            update_agg(merged.agg_states[i], aggregates_[i], row);
        }
        // group_values stay the same (group key unchanged within group).
        std::int64_t new_start = merged.start;
        by_session.emplace(new_start, std::move(merged));
        return new_start;
    }

    bool value_less_(const WindowValueCell& a, const WindowValueCell& b) const {
        if (a.aggregate != b.aggregate)
            return a.aggregate < b.aggregate;
        const auto& fn = aggregates_.at(a.aggregate).fn;
        return fn == "count" || fn == "string_agg" ? a.key < b.key
                                                   : JsonValueLess{}(a.value, b.value);
    }
    void add_value_cell_(const std::string& key, WindowValueCell incoming) {
        const auto& spec = aggregates_.at(incoming.aggregate);
        if (spec.fn == "array_agg") {
            values_.append(key, incoming);
            return;
        }
        std::uint64_t position = 0;
        bool found = false;
        bool insert_here = false;
        values_.scan(key, [&](auto, const WindowValueCell& existing) {
            if (existing.window_end == incoming.window_end &&
                existing.aggregate == incoming.aggregate) {
                if (!value_less_(existing, incoming) && !value_less_(incoming, existing)) {
                    found = true;
                    return false;
                }
                if ((is_percentile_fn(spec.fn) || spec.fn == "string_agg") &&
                    value_less_(incoming, existing)) {
                    insert_here = true;
                    return false;
                }
            }
            ++position;
            return true;
        });
        if (found) {
            auto entry = values_.at(key, position);
            if (incoming.count > std::numeric_limits<std::int64_t>::max() - entry.value.count)
                throw std::runtime_error("SQL_STATE_ERROR: aggregate multiplicity overflow");
            entry.value.count += incoming.count;
            values_.put(key, position, entry.value);
        } else if (insert_here) {
            values_.insert(key, position, incoming);
        } else {
            values_.append(key, incoming);
        }
    }
    void migrate_values_(const std::string& key, std::int64_t start, Session& session) {
        if (!values_.enabled())
            return;
        for (std::size_t aggregate = 0; aggregate < aggregates_.size(); ++aggregate) {
            if (!splits_aggregate_values(aggregates_[aggregate]))
                continue;
            auto& state = session.agg_states[aggregate];
            const auto& spec = aggregates_[aggregate];
            if (spec.fn == "count" || spec.fn == "string_agg") {
                for (const auto& [value, count] : state.extras_read().value_counts)
                    add_value_cell_(key, WindowValueCell{start, aggregate, value, {}, count});
                if (state.cold)
                    state.cold->value_counts.clear();
            } else if (spec.fn == "array_agg") {
                for (const auto& value : state.extras_read().array_values)
                    add_value_cell_(key, WindowValueCell{start, aggregate, {}, value, 1});
                if (state.cold)
                    state.cold->array_values.clear();
            } else if (is_percentile_fn(spec.fn)) {
                auto& old = state.extras().percentile_values;
                std::sort(old.begin(), old.end());
                for (const auto value : old)
                    add_value_cell_(
                        key, WindowValueCell{start, aggregate, {}, config::JsonValue{value}, 1});
                if (state.cold)
                    state.cold->percentile_values.clear();
            } else {
                for (const auto& [value, count] : state.extras_read().minmax_counts)
                    add_value_cell_(key, WindowValueCell{start, aggregate, {}, value, count});
                if (state.cold)
                    state.cold->minmax_counts.clear();
            }
        }
    }
    void merge_value_owner_(const std::string& key, std::int64_t source, std::int64_t target) {
        if (!values_.enabled() || source == target)
            return;
        for (;;) {
            std::uint64_t position = 0;
            bool found = false;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end == source) {
                    found = true;
                    return false;
                }
                ++position;
                return true;
            });
            if (!found)
                return;
            auto entry = values_.at(key, position);
            values_.erase(key, position);
            entry.value.window_end = target;
            add_value_cell_(key, std::move(entry.value));
        }
    }
    void update_values_(const std::string& key,
                        std::int64_t start,
                        std::size_t aggregate,
                        const Row& row) {
        const auto& spec = aggregates_[aggregate];
        const auto field = row.values.find(spec.input_column);
        if (field == row.values.end() || field->second.is_null())
            return;
        // PERCENTILE ranks a DECIMAL by its value as a double, as the in-memory
        // fold does; a number is kept as it arrived.
        config::JsonValue ranked;
        if (is_percentile_fn(spec.fn) && !field->second.is_number()) {
            const auto number = agg_numeric_double(field->second);
            if (!number)
                return;
            ranked = config::JsonValue{*number};
        }
        const auto& input = ranked.is_null() ? field->second : ranked;
        WindowValueCell cell;
        cell.window_end = start;
        cell.aggregate = aggregate;
        if (spec.fn == "count" || spec.fn == "string_agg")
            cell.key = agg_value_key(input, spec);
        else
            cell.value = input;
        add_value_cell_(key, std::move(cell));
    }
    config::JsonValue finalize_values_(const std::string& key,
                                       std::int64_t start,
                                       std::size_t aggregate) const {
        const auto& spec = aggregates_[aggregate];
        if (is_percentile_fn(spec.fn)) {
            std::uint64_t total = 0;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end == start && cell.aggregate == aggregate) {
                    const auto count = static_cast<std::uint64_t>(cell.count);
                    if (count > std::numeric_limits<std::uint64_t>::max() - total)
                        throw std::runtime_error(
                            "SQL_STATE_ERROR: aggregate multiplicity overflow");
                    total += count;
                }
                return true;
            });
            if (!total)
                return {};
            const double rank = spec.percentile * static_cast<double>(total - 1);
            const auto lower = static_cast<std::uint64_t>(std::floor(rank));
            const auto upper = static_cast<std::uint64_t>(std::ceil(rank));
            std::uint64_t seen = 0;
            double lo = 0.0, hi = 0.0;
            bool have_lo = false;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end != start || cell.aggregate != aggregate)
                    return true;
                const auto end = seen + static_cast<std::uint64_t>(cell.count);
                if (!have_lo && lower < end) {
                    lo = cell.value.as_number();
                    have_lo = true;
                }
                if (upper < end) {
                    hi = cell.value.as_number();
                    return false;
                }
                seen = end;
                return true;
            });
            return config::JsonValue{lo + (hi - lo) * (rank - static_cast<double>(lower))};
        }
        if (spec.fn == "string_agg") {
            std::string result;
            bool first = true;
            values_.scan(key, [&](auto, const WindowValueCell& cell) {
                if (cell.window_end != start || cell.aggregate != aggregate)
                    return true;
                const auto repetitions = spec.distinct ? std::int64_t{1} : cell.count;
                for (std::int64_t i = 0; i < repetitions; ++i) {
                    if (!first)
                        result += spec.separator;
                    result += cell.key;
                    first = false;
                }
                return true;
            });
            return first ? config::JsonValue{} : config::JsonValue{std::move(result)};
        }
        if (spec.fn == "array_agg") {
            config::JsonArray result;
            values_.scan(key, [&](auto index, const WindowValueCell& cell) {
                if (cell.window_end != start || cell.aggregate != aggregate)
                    return true;
                if (spec.distinct) {
                    const auto encoded = cell.value.serialize(0);
                    bool seen = false;
                    values_.scan(key, [&](auto prior, const WindowValueCell& candidate) {
                        if (prior == index)
                            return false;
                        if (candidate.window_end == start && candidate.aggregate == aggregate &&
                            candidate.value.serialize(0) == encoded) {
                            seen = true;
                            return false;
                        }
                        return true;
                    });
                    if (seen)
                        return true;
                }
                result.push_back(cell.value);
                return true;
            });
            return result.empty() ? config::JsonValue{} : config::JsonValue{std::move(result)};
        }
        std::int64_t count = 0;
        config::JsonValue result;
        bool have_result = false;
        values_.scan(key, [&](auto, const WindowValueCell& cell) {
            if (cell.window_end != start || cell.aggregate != aggregate)
                return true;
            if (spec.fn == "count")
                ++count;
            else if (!have_result || (spec.fn == "min" ? JsonValueLess{}(cell.value, result)
                                                       : JsonValueLess{}(result, cell.value))) {
                result = cell.value;
                have_result = true;
            }
            return true;
        });
        return spec.fn == "count" ? config::JsonValue{count} : result;
    }
    Row finalize_entry_session_(const std::string& key, const Session& session) const {
        Row result = session.group_values;
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            result.values[aggregates_[i].output_name] =
                values_.enabled() && splits_aggregate_values(aggregates_[i])
                    ? finalize_values_(key, session.start, i)
                    : finalize_agg(session.agg_states[i], aggregates_[i]);
        }
        result.values[window_start_output_] = config::JsonValue{session.start};
        result.values[window_end_output_] = config::JsonValue{clink::sat_add(session.end, gap_ms_)};
        return result;
    }
    void erase_values_(const std::string& key, std::int64_t start) {
        if (!values_.enabled())
            return;
        std::uint64_t index = 0;
        while (index < values_.size(key)) {
            auto entry = values_.at(key, index);
            if (entry.value.window_end == start)
                values_.erase(key, index);
            else
                ++index;
        }
    }

    void handle_entry_record_(const Row& row) {
        const auto time = row.values.find(time_column_);
        if (time == row.values.end() || !time->second.is_number())
            return;
        const auto ts = event_time_of(time->second);
        const auto key = group_key_(row);
        std::optional<Session> merged;
        std::optional<std::int64_t> value_owner;
        MemoryReservation charge(this->runtime()->memory_budget(), MemoryCategory::State);
        std::uint64_t index = 0;
        while (index < entries_.size(key)) {
            auto entry = entries_.at(key, index);
            auto& session = entry.value.begin()->second;
            if (clink::sat_add(session.end, gap_ms_) < ts) {
                ++index;
                continue;
            }
            if (session.start > clink::sat_add(ts, gap_ms_))
                break;
            if (!merged) {
                merged = std::move(session);
                value_owner = session.start;
            } else {
                merge_into(*merged, session, aggregates_, true);
                merge_value_owner_(key, session.start, *value_owner);
            }
            charge.resize(aggregate_bucket_retained_bytes(*merged));
            entries_.erase(key, index);
        }
        if (!merged) {
            if (clink::sat_add(ts, gap_ms_) <= late_bound_()) {
                if (report_late_)
                    emit_late_(row);
                return;
            }
            merged.emplace();
            merged->start = merged->end = ts;
            merged->agg_states.resize(aggregates_.size());
            for (std::size_t i = 0; i < group_keys_.size(); ++i) {
                auto field = row.values.find(group_keys_[i]);
                if (field != row.values.end())
                    merged->group_values.values[group_key_outputs_[i]] = field->second;
            }
        }
        merged->start = std::min(merged->start, ts);
        merged->end = std::max(merged->end, ts);
        if (value_owner && *value_owner != merged->start)
            merge_value_owner_(key, *value_owner, merged->start);
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            if (values_.enabled() && splits_aggregate_values(aggregates_[i]))
                update_values_(key, merged->start, i, row);
            else
                update_agg(merged->agg_states[i], aggregates_[i], row);
        }
        charge.resize(aggregate_bucket_retained_bytes(*merged));
        std::uint64_t position = 0;
        entries_.scan(key, [&](auto, const auto& value) {
            if (value.begin()->first >= merged->start)
                return false;
            ++position;
            return true;
        });
        const auto start = merged->start;
        entries_.insert(key, position, EntryMap{{start, std::move(*merged)}});
    }
    void fire_entries_(EventTime wm, Emitter<Row>& out) {
        Batch<Row> batch;
        entries_.visit_groups([&](const auto& key, auto count) {
            std::uint64_t retained = 0;
            for (std::uint64_t index = 0; index < count; ++index) {
                auto entry = entries_.at(key, index);
                const auto& value = *entry.value.begin();
                if (clink::sat_add(clink::sat_add(value.second.end, gap_ms_),
                                   allowed_lateness_ms_) <= wm.millis()) {
                    Record<Row> fired{finalize_entry_session_(key, value.second)};
                    fired.set_event_time(
                        EventTime{clink::sat_sub(clink::sat_add(value.second.end, gap_ms_), 1)});
                    batch.push(std::move(fired));
                    if (batch.size() >= 64) {
                        out.emit_data(std::move(batch));
                        batch = Batch<Row>{};
                    }
                    erase_values_(key, value.second.start);
                } else {
                    if (retained != index)
                        entries_.put(key, retained, entry.value);
                    ++retained;
                }
            }
            entries_.truncate(key, retained);
        });
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }

    void handle_record_(const Row& row) {
        if (entries_.enabled()) {
            handle_entry_record_(row);
            return;
        }
        if (!working_.enabled()) {
            handle_record_loaded_(row);
            return;
        }
        const std::string key = group_key_(row);
        working_.load(key);
        handle_record_loaded_(row);
        working_.commit(key);
    }

    void handle_record_loaded_(const Row& row) {
        auto tit = row.values.find(time_column_);
        if (tit == row.values.end() || !tit->second.is_number())
            return;
        const auto ts = event_time_of(tit->second);
        // Transparent probe with the scratch key (see WindowRowOp).
        const auto key = group_key_scratch_(row);
        auto sit = state_.find(key);
        if (sit == state_.end()) {
            sit = state_.emplace(std::string(key), std::map<std::int64_t, Session>{}).first;
        }
        fold_session_(sit->second, row, ts, late_bound_());
    }

    // WS6 cell-based session fold: the byte-identical twin of fold_session_ that
    // reads the agg input + group-key columns straight from the Arrow sidecar
    // (one_idx = {the current record's row index}) instead of a per-record Row.
    // The session merge logic is unchanged (order-sensitive, sequential); only the
    // agg update + group_values init are sourced from columns - the agg fold reuses
    // the shared kernel, byte-identical to update_agg for the vectorisable set.
    void fold_session_columnar_(std::map<std::int64_t, Session>& by_session,
                                const arrow::RecordBatch& rb,
                                std::int64_t ts,
                                const std::vector<KeyCol>& key_cols,
                                const std::vector<VecAggCol>& agg_cols,
                                const std::vector<std::int64_t>& one_idx) const {
        std::vector<std::int64_t> overlap_starts;
        for (auto it = by_session.begin(); it != by_session.end(); ++it) {
            const auto& s = it->second;
            if (clink::sat_add(s.end, gap_ms_) < ts)
                continue;
            if (s.start > clink::sat_add(ts, gap_ms_))
                break;
            overlap_starts.push_back(it->first);
        }
        if (overlap_starts.empty()) {
            if (session_too_late_(ts)) {
                // Fresh session already purged: drop the late record, reporting
                // it as fold_session_ does, with every column the batch carries.
                if (report_late_) {
                    Row late;
                    for (int c = 0; c < rb.num_columns(); ++c) {
                        late.values[rb.schema()->field(c)->name()] = row_columnar_detail::read_cell(
                            rb.schema()->field(c)->type(), *rb.column(c), one_idx[0]);
                    }
                    emit_late_(late);
                }
                return;
            }
            Session s;
            s.start = ts;
            s.end = ts;
            s.agg_states.resize(aggregates_.size());
            for (std::size_t k = 0; k < key_cols.size(); ++k) {
                const int idx = key_cols[k].first;
                if (idx >= 0) {
                    s.group_values.values[group_key_outputs_[k]] = row_columnar_detail::read_cell(
                        key_cols[k].second, *rb.column(idx), one_idx[0]);
                }
            }
            vectorised_fold_slice(aggregates_, agg_cols, one_idx, s.agg_states);
            by_session.emplace(ts, std::move(s));
            return;
        }
        Session merged = std::move(by_session[overlap_starts.front()]);
        for (std::size_t i = 1; i < overlap_starts.size(); ++i) {
            auto& s = by_session[overlap_starts[i]];
            merge_into(merged, s, aggregates_);
            by_session.erase(overlap_starts[i]);
        }
        by_session.erase(overlap_starts.front());
        merged.start = std::min(merged.start, ts);
        merged.end = std::max(merged.end, ts);
        vectorised_fold_slice(aggregates_, agg_cols, one_idx, merged.agg_states);
        const std::int64_t new_start = merged.start;
        by_session.emplace(new_start, std::move(merged));
    }

    // WS6: fully-columnar session fold. Reads time + group + agg cells straight
    // from Arrow (no per-record Row). Sessions are sequential (merge-on-gap), so
    // this is NOT a slice fold - it folds each record in arrival order via the
    // cell-based fold_session_columnar_, byte-identical to the per-record path for
    // the vectorisable aggregate set. Caller guarantees aggs_vectorisable.
    void vectorised_session_fold_(const arrow::RecordBatch& rb) {
        const std::int64_t n = rb.num_rows();
        const int time_idx = rb.schema()->GetFieldIndex(time_column_);
        const auto time_type = time_idx >= 0 ? rb.schema()->field(time_idx)->type() : nullptr;
        std::vector<KeyCol> key_cols;
        key_cols.reserve(group_keys_.size());
        for (const auto& k : group_keys_) {
            const int idx = rb.schema()->GetFieldIndex(k);
            key_cols.emplace_back(idx, idx >= 0 ? rb.schema()->field(idx)->type() : nullptr);
        }
        const std::vector<VecAggCol> agg_cols = resolve_vec_agg_cols(aggregates_, rb);

        // Group record indices by key in first-seen order; skip bad-time rows
        // (matching handle_record_'s guard) so no empty state_ entry is created.
        clink::FlatMap<std::string, std::size_t> group_of;
        std::vector<std::vector<std::int64_t>> groups;
        std::vector<std::string> group_keys;
        for (std::int64_t i = 0; i < n; ++i) {
            if (time_idx < 0) {
                continue;
            }
            const auto tv = row_columnar_detail::read_cell(time_type, *rb.column(time_idx), i);
            if (!tv.is_number()) {
                continue;
            }
            std::string key = columnar_group_key(rb, key_cols, i);
            auto git = group_of.find(key);
            if (git == group_of.end()) {
                group_of.emplace(key, groups.size());
                groups.push_back({i});
                group_keys.push_back(std::move(key));
            } else {
                groups[git->second].push_back(i);
            }
        }
        std::vector<std::int64_t> one_idx(1);
        for (std::size_t g = 0; g < groups.size(); ++g) {
            working_.load(group_keys[g]);
            auto& by_session = state_[group_keys[g]];
            for (const std::int64_t idx : groups[g]) {
                // Exact, as the row fold reads it: through a double, a time
                // above 2^53 is rounded and a session's bounds with it.
                const auto ts = event_time_of(
                    row_columnar_detail::read_cell(time_type, *rb.column(time_idx), idx));
                one_idx[0] = idx;
                fold_session_columnar_(by_session, rb, ts, key_cols, agg_cols, one_idx);
            }
            working_.commit(group_keys[g]);
        }
    }

    // Build the emit Row for one fired session (group columns + finalised
    // aggregates + window_start/window_end). window_end is end + gap (the
    // session's inactivity close), matching the sync and async fire paths.
    Row finalize_session_(const Session& s) const {
        Row out_row = s.group_values;
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            out_row.values[aggregates_[i].output_name] =
                finalize_agg(s.agg_states[i], aggregates_[i]);
        }
        out_row.values[window_start_output_] =
            clink::config::JsonValue{static_cast<std::int64_t>(s.start)};
        out_row.values[window_end_output_] =
            clink::config::JsonValue{clink::sat_add(s.end, gap_ms_)};
        return out_row;
    }

    // Fire + erase every session in one group's map that is due at current_wm_
    // (end + gap + allowed_lateness <= watermark). Shared by the sync scan and
    // the async timer fire; returns whether the map changed. Re-checking each
    // session's live end makes a stale or duplicate timer (a session extended
    // past its timer, or several timers from merges) an idempotent no-op.
    bool fire_due_sessions_(std::map<std::int64_t, Session>& by_session, Batch<Row>& batch) const {
        bool changed = false;
        for (auto it = by_session.begin(); it != by_session.end();) {
            if (clink::sat_add(clink::sat_add(it->second.end, gap_ms_), allowed_lateness_ms_) >
                current_wm_) {
                ++it;
                continue;
            }
            // Fired sessions carry the session window's max event time
            // (end + gap - 1), mirroring the fixed-window fires: downstream
            // event-time consumers order emissions on it.
            Record<Row> fired{finalize_session_(it->second)};
            fired.set_event_time(
                EventTime{clink::sat_sub(clink::sat_add(it->second.end, gap_ms_), 1)});
            batch.push(std::move(fired));
            it = by_session.erase(it);
            changed = true;
        }
        return changed;
    }

    void fire_due_(EventTime wm, Emitter<Row>& out) {
        if (entries_.enabled()) {
            fire_entries_(wm, out);
            return;
        }
        const auto wm_value = wm.millis();
        Batch<Row> emit_batch;
        working_.visit([&](const auto& k, auto& by_session) {
            (void)k;
            for (auto it = by_session.begin(); it != by_session.end();) {
                // Fire-once-after-grace-band: a session closes at end + gap, and
                // is held a further allowed_lateness_ms_ to absorb late records
                // before the single emit. Default lateness 0 = fire at end + gap.
                if (clink::sat_add(clink::sat_add(it->second.end, gap_ms_), allowed_lateness_ms_) >
                    wm_value) {
                    ++it;
                    continue;
                }
                // Same event-time stamp as fire_due_sessions_: end + gap - 1.
                Record<Row> fired{finalize_session_(it->second)};
                fired.set_event_time(
                    EventTime{clink::sat_sub(clink::sat_add(it->second.end, gap_ms_), 1)});
                emit_batch.push(std::move(fired));
                it = by_session.erase(it);
            }
        });
        if (!emit_batch.empty())
            out.emit_data(std::move(emit_batch));
    }

    // Async ingest: fold each record into its group's session map (one keyed
    // read + write under gate-key = group key, so same-group records serialise),
    // and register an event-time timer at the landed session's end + gap +
    // lateness. No emit here - sessions emit when their timer fires.
    void process_async(const StreamElement<Row>& element,
                       Emitter<Row>& /*out*/,
                       AsyncExecutionController& aec) override {
        if (!element.is_data()) {
            return;
        }
        const std::int64_t late_bound = late_bound_();  // frozen at ingest
        auto kv = keyed_state_();
        auto* rt = this->runtime();
        for (const auto& rec : element.as_data()) {
            Row row = rec.value();
            auto tit = row.values.find(time_column_);
            if (tit == row.values.end() || !tit->second.is_number()) {
                continue;
            }
            const auto ts = event_time_of(tit->second);
            std::string key = group_key_(row);
            auto factory = [this, kv, row = std::move(row), key, ts, late_bound, rt]() mutable
                -> async::Task<void> {
                auto cur = co_await kv.get_async(key);
                std::map<std::int64_t, Session> by_session =
                    cur.has_value() ? std::move(*cur) : std::map<std::int64_t, Session>{};
                auto landed = fold_session_(by_session, row, ts, late_bound);
                if (landed.has_value()) {
                    const std::int64_t fire_at = clink::sat_add(
                        clink::sat_add(by_session[*landed].end, gap_ms_), allowed_lateness_ms_);
                    kv.put(key, by_session);
                    rt->timer_service()->register_event_time_timer(fire_at, key);
                }
                co_return;
            };
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();  // flush parked coalesced reads so the cap can free
            }
        }
    }

    // Timer-indexed fire (async path): point-read ONLY this group's session map
    // (the timer key IS the group key) and fire every session now due. Sync-read
    // fallback for a state-touching (non-overlap) timer.
    void on_event_time_timer(std::int64_t /*timer_time*/,
                             const std::string& key,
                             Emitter<Row>& out) override {
        auto kv = keyed_state_();
        auto cur = kv.get(key);
        if (!cur.has_value()) {
            return;
        }
        auto by_session = std::move(*cur);
        Batch<Row> batch;
        const bool changed = fire_due_sessions_(by_session, batch);
        if (!batch.empty()) {
            out.emit_data(std::move(batch));
        }
        if (changed) {
            kv.put(key, by_session);
        }
    }

    // Async fire (the overlap path): ONE co_await get_async point-read of the due
    // group's session map, fire every session due at the watermark, write back
    // once. Distinct groups' reads coalesce into one get_many. The specific timer
    // times are ignored - fire_due_sessions_ re-checks each session's live end
    // against current_wm_, so stale/duplicate timers are idempotent no-ops.
    async::Task<void> on_event_time_timers_async(std::vector<std::int64_t> /*timer_times*/,
                                                 std::string key,
                                                 Emitter<Row>& out) override {
        auto kv = keyed_state_();
        auto cur = co_await kv.get_async(key);
        if (!cur.has_value()) {
            co_return;
        }
        auto by_session = std::move(*cur);
        Batch<Row> batch;
        const bool changed = fire_due_sessions_(by_session, batch);
        if (!batch.empty()) {
            out.emit_data(std::move(batch));
        }
        if (changed) {
            kv.put(key, by_session);
        }
        co_return;
    }

    KeyedState<std::string, std::map<std::int64_t, Session>> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, std::map<std::int64_t, Session>>(
            "session", clink::string_codec(), session_map_codec());
    }

    // Codec for ONE group key's session map (session_start -> Session) over the
    // async/disaggregated KeyedState path. Reuses the exact AggState
    // (de)serialisation the GROUP BY / window codecs prove; a Session is a
    // WindowBucket plus an explicit end.
    static clink::Codec<std::map<std::int64_t, Session>> session_map_codec() {
        using Map = std::map<std::int64_t, Session>;
        using Bytes = clink::Codec<Map>::Bytes;
        using BytesView = clink::Codec<Map>::BytesView;
        auto body = [](const Map& m, Bytes& o) {
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(m.size()));
            for (const auto& [start, s] : m) {
                agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(start));
                agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(s.end));
                clink::config::JsonValue gv{clink::sql::to_json_object(s.group_values.values)};
                agg_codec_detail::put_str(o, clink::sql::kind_preserving_json(gv));
                agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(s.agg_states.size()));
                for (const auto& as : s.agg_states) {
                    agg_codec_detail::encode_agg_state(o, as);
                }
            }
        };
        return clink::Codec<Map>{
            .encode = [body](const Map& m) -> Bytes {
                Bytes o;
                body(m, o);
                return o;
            },
            .decode = [](BytesView buf) -> std::optional<Map> {
                agg_codec_detail::Reader r{buf, 0, true};
                Map m;
                for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
                    const auto start = static_cast<std::int64_t>(r.u64());
                    Session s;
                    s.start = start;
                    s.end = static_cast<std::int64_t>(r.u64());
                    const std::string gv_text = r.str();
                    if (!r.ok) {
                        return std::nullopt;
                    }
                    try {
                        auto j = clink::config::parse(gv_text);
                        if (j.is_object()) {
                            s.group_values.values =
                                clink::sql::row_columns_from_json(std::move(j.as_object()));
                        }
                    } catch (...) {
                        return std::nullopt;
                    }
                    for (std::uint32_t an = r.u32(), k = 0; k < an && r.ok; ++k) {
                        s.agg_states.push_back(agg_codec_detail::decode_agg_state(r));
                    }
                    if (!r.ok) {
                        return std::nullopt;
                    }
                    m.emplace(start, std::move(s));
                }
                if (!r.ok) {
                    return std::nullopt;
                }
                return m;
            },
            .encode_into = body,
        };
    }

    std::string time_column_;
    std::int64_t gap_ms_;
    bool have_wm_ = false;
    std::int64_t current_wm_ = 0;
    // Grace period a fired session is held open: it fires once when the
    // watermark passes end + gap + allowed_lateness_ms_, including late-but-
    // within-band records. 0 (default) = fire at end + gap, drop anything later.
    std::int64_t allowed_lateness_ms_ = 0;
    // When true, fully-late dropped records go to the dead-letter channel.
    bool report_late_ = false;
    std::vector<std::string> group_keys_;
    std::vector<AggSpec> aggregates_;
    std::vector<clink::config::InternedName> group_key_outputs_;
    clink::config::InternedName window_start_output_;
    clink::config::InternedName window_end_output_;
    // Finalised in open(): a deferring backend -> the async KeyedState path
    // (process_async + event-time timers); otherwise the sync in-memory state_.
    bool effective_async_ = false;
    // True when a state backend is attached but the KeyedState paths are not: the
    // in-memory sessions are then flushed to the "session" slot at snapshot time
    // and reloaded in open(), so an open session survives a restore.
    bool persist_inmem_ = false;
    clink::
        FlatMap<std::string, std::map<std::int64_t, Session>, TransparentKeyHash, std::equal_to<>>
            state_;
    using EntryMap = std::map<std::int64_t, Session>;
    PartitionedList<EntryMap> entries_;
    PartitionedList<WindowValueCell> values_;
    WorkingSet<decltype(state_)> working_{state_};
    mutable std::string key_scratch_;           // group_key_scratch_'s reused buffer
    std::vector<std::string> columnar_needed_;  // time + group + agg-input columns
};

// One OVER output column. fn is one of sum/count/avg/min/max (running
// aggregate) or first_value/last_value/lag (navigation).
struct OverSpec {
    clink::config::InternedName output_name;
    std::string fn;
    std::string input_column;     // "" for COUNT(*)
    std::int64_t lag_offset = 1;  // LAG only
    // Window frame (Wave 7): 0 = running (UNBOUNDED PRECEDING ... CURRENT
    // ROW); 1 = ROWS <n> PRECEDING; 2 = RANGE <n> PRECEDING. frame_start is
    // the row count (ROWS) or ms span (RANGE).
    int frame_mode = 0;
    std::int64_t frame_start = 0;
    [[nodiscard]] bool bounded() const { return frame_mode != 0; }
};

// OVER aggregate over Row records (running UNBOUNDED PRECEDING ...
// CURRENT ROW, bounded ROWS / RANGE <n> PRECEDING frames, and the
// navigation fns FIRST_VALUE / LAST_VALUE / LAG). Emits one append-only
// Row per input, carrying the original columns plus the OVER outputs,
// finalised once the watermark passes the row's event time so its frame
// is complete. No retraction: the result for a row never changes after it
// is emitted.
//
// Per-partition state: a running AggState per aggregate output, the
// first folded row (FIRST_VALUE), a small ring of the most recent
// folded rows (LAG), and a (ts, seq)-ordered buffer of rows not yet
// folded. seq is a monotonic counter giving deterministic order among
// equal timestamps (which would otherwise be nondeterministic).
class OverAggregateRowOp final : public Operator<Row, Row> {
public:
    OverAggregateRowOp(std::string time_column,
                       std::vector<std::string> partition_columns,
                       std::vector<OverSpec> specs)
        : time_column_(std::move(time_column)),
          partition_columns_(std::move(partition_columns)),
          specs_(std::move(specs)) {
        for (const auto& s : specs_) {
            if (s.fn == "lag")
                max_lag_ = std::max(max_lag_, s.lag_offset);
            AggSpec a;
            a.output_name = s.output_name;
            a.fn = s.fn;
            a.input_column = s.input_column;
            agg_specs_.push_back(std::move(a));
            // Bounded frames need a per-partition buffer of folded rows so
            // each row's frame can be recomputed. Track the widest reach so
            // the buffer can be trimmed.
            if (s.frame_mode == 1) {  // ROWS <n> PRECEDING
                needs_buffer_ = true;
                max_rows_back_ = std::max(max_rows_back_, s.frame_start);
            } else if (s.frame_mode == 2) {  // RANGE <n> PRECEDING
                needs_buffer_ = true;
                max_range_back_ = std::max(max_range_back_, s.frame_start);
            }
        }
    }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            for (const auto& rec : element.as_data()) {
                handle_record_(rec.value());
            }
        } else if (element.is_watermark()) {
            auto wm = element.as_watermark();
            if (!wm.is_idle())
                fire_due_(wm.timestamp(), out);
            this->on_watermark(wm, out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    std::string name() const override { return "over_aggregate_row"; }

    // Auto-on the async/disaggregated path when the bound backend defers reads.
    // A partition's whole state - running aggregates, first_row, the LAG ring
    // (recent), the bounded-frame buffer (folded) and the pending buffer - lives
    // in KeyedState (the pool, evictable + lazy-restore) keyed by the PARTITION
    // key (so routing matches the keyer), and each buffered row registers an
    // event-time timer at its event time. A watermark fires the due partition's
    // timer, which point-reads ONLY that partition's state - never a scan of
    // every partition. LAG and ROWS / RANGE bounded frames are covered too: the
    // codec serialises recent/folded and emit_one_ maintains them identically on
    // both paths, so the async output matches the sync in-memory path exactly.
    void open() override {
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        // Durability for the sync path - the sixth and last member of the family,
        // and the one the durability inventory recorded as UNVERIFIED rather than
        // assumed either way. Verified by test before this existed: a pending
        // pre-checkpoint row was lost outright (the source does not replay it) and
        // every post-restore running value was computed from an empty fold. Same
        // slot and codec the async path already checkpoints through, so a job can
        // move between storage modes across restarts.
        persist_inmem_ =
            !effective_async_ && this->runtime() != nullptr && this->runtime()->has_state_backend();

        if (entry_meta_.bind(this->runtime(),
                             "over.entries.meta",
                             part_state_codec(),
                             [](const PartState& state) {
                                 std::size_t bytes = sizeof(state);
                                 for (const auto& agg : state.agg)
                                     bytes += agg_state_retained_bytes(agg);
                                 if (state.first_row)
                                     bytes += state.first_row->retained_bytes();
                                 return bytes;
                             })) {
            auto estimate = [](const Row& row) { return row.retained_bytes(); };
            if (!entry_pending_.bind(
                    this->runtime(), "over.entries.pending", row_json_codec(), estimate) ||
                !entry_history_.bind(
                    this->runtime(), "over.entries.history", row_json_codec(), estimate) ||
                entry_meta_.restored() != entry_pending_.restored() ||
                entry_meta_.restored() != entry_history_.restored())
                throw std::runtime_error("SQL_SPILL_ERROR: inconsistent OVER entry format");
            if (persist_inmem_ && !entry_meta_.restored())
                keyed_state_().scan([&](const auto& key, const PartState& state) {
                    for (const auto& [order, row] : state.pending)
                        entry_pending_.append(key, row);
                    // Both buffers end at the last folded row. Keep the longer
                    // suffix to cover both LAG and bounded frame requirements.
                    if (state.folded.size() >= state.recent.size()) {
                        for (const auto& [time, row] : state.folded)
                            entry_history_.append(key, row);
                    } else {
                        for (const auto& row : state.recent)
                            entry_history_.append(key, row);
                    }
                    PartState meta;
                    meta.first_row = state.first_row;
                    entry_meta_.append(key, meta);
                    for (std::size_t i = 0; i < specs_.size(); ++i) {
                        PartState accumulator;
                        accumulator.agg.resize(1);
                        if (i < state.agg.size())
                            accumulator.agg.front() = state.agg[i];
                        entry_meta_.append(key, accumulator);
                    }
                });
            return;
        }

        working_.bind(
            this->runtime() && !effective_async_ ? this->runtime()->memory_budget() : nullptr,
            part_state_codec(),
            [](const PartState& st) {
                std::size_t bytes = sizeof(st) + st.agg.capacity() * sizeof(AggState);
                for (const auto& a : st.agg)
                    bytes += agg_state_retained_bytes(a) - sizeof(a);
                if (st.first_row)
                    bytes += st.first_row->retained_bytes() - sizeof(Row);
                for (const auto& r : st.recent)
                    bytes += r.retained_bytes() + 2 * sizeof(void*);
                for (const auto& [ts, r] : st.pending)
                    bytes += sizeof(ts) + r.retained_bytes() + 4 * sizeof(void*);
                for (const auto& [ts, r] : st.folded)
                    bytes += sizeof(ts) + r.retained_bytes() + 2 * sizeof(void*);
                return bytes;
            });
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan([&](const std::string& key, const PartState& st) {
                if (st.pending.empty() && st.agg.empty() && !st.first_row.has_value() &&
                    st.recent.empty() && st.folded.empty()) {
                    return;
                }
                // Belt and braces for the tie-break counter (also persisted in the
                // over.wm blob below): whatever produced these pending seqs - this
                // path's operator-global seq_ or the async path's per-partition
                // next_seq - the sync counter must resume ABOVE all of them, or a
                // new row at an already-pending timestamp emplaces onto the same
                // (ts, seq) key and map::emplace silently drops it.
                for (const auto& [ts_seq, row] : st.pending) {
                    (void)row;
                    seq_ = std::max(seq_, ts_seq.second + 1);
                }
                working_.restore(key, st);
            });
        }
    }
    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }
    [[nodiscard]] bool fires_state_touching_timers() const noexcept override {
        return effective_async_;
    }
    [[nodiscard]] bool fires_async_event_time_timers() const noexcept override {
        return effective_async_;
    }
    // Coalesce both ingest and fire reads into batched get_many round-trips (the
    // runner wraps the backend in a CoalescingBackend, gated on a deferring
    // backend; inert on a sync one). Evaluated before open(), so it must be a
    // static opt-in like the window/join/aggregate ops.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    // Async ingest: buffer each non-late record into its partition's pending map
    // under gate-key = partition key (so same-partition records serialise), and
    // register an event-time timer at the record's event time. The (ts, seq)
    // tiebreaker uses the PER-PARTITION st.next_seq, assigned inside the gated
    // coroutine in arrival order - byte-identical pending order to the sync path
    // (pending is per-partition; the gate keeps same-key records in arrival
    // order) AND checkpoint-safe (next_seq rides PartState, so a restore never
    // resets it and collides). No emit here - rows emit when their partition's
    // timer fires. The late-record drop uses current_wm_, kept up to date by
    // on_watermark_observed (the runner calls it synchronously when it pulls a
    // watermark, BEFORE the watermark's effect is epoch-deferred) and restored by
    // restore_timers, so it matches the sync handle_record_ drop exactly.
    void process_async(const StreamElement<Row>& element,
                       Emitter<Row>& /*out*/,
                       AsyncExecutionController& aec) override {
        if (!element.is_data()) {
            return;
        }
        for (const auto& rec : element.as_data()) {
            const Row& row = rec.value();
            auto ts_opt = ts_of_(row);
            if (!ts_opt) {
                continue;  // no usable event time -> dropped (matches handle_record_)
            }
            if (have_wm_ && *ts_opt <= current_wm_) {
                continue;  // late: its running value already emitted (matches handle_record_)
            }
            std::string key = partition_key_(row);
            const std::int64_t ts = *ts_opt;
            auto kv = keyed_state_();
            auto* rt = this->runtime();
            Row row_copy = row;
            auto factory =
                [this, kv, key, ts, row = std::move(row_copy), rt]() mutable -> async::Task<void> {
                auto cur = co_await kv.get_async(key);
                PartState st = cur.has_value() ? std::move(*cur) : PartState{};
                if (st.agg.empty()) {
                    st.agg.resize(specs_.size());
                }
                const std::uint64_t myseq = st.next_seq++;  // per-partition, arrival order
                st.pending.emplace(std::make_pair(ts, myseq), std::move(row));
                kv.put(key, st);
                rt->timer_service()->register_event_time_timer(ts, key);
                co_return;
            };
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();  // flush parked coalesced reads so the cap can free
            }
        }
    }

    // Checkpoint the async late-drop bound alongside the operator's timers (the
    // runner calls these at the barrier / on restore). pending rides KeyedState
    // and the per-partition next_seq rides PartState, so persisting current_wm_ /
    // have_wm_ here makes the whole async OVER state checkpoint-consistent: a
    // restore re-establishes the late bound so post-restore records are dropped
    // exactly as before the checkpoint. Mirrors detail::snapshot_timer_service.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot = "") override {
        Operator<Row, Row>::snapshot_timers(backend, op_id, slot);
        if (entry_meta_.enabled()) {
            entry_meta_.snapshot();
            entry_pending_.snapshot();
            entry_history_.snapshot();
            if (persist_inmem_) {
                auto legacy = keyed_state_();
                entry_meta_.groups([&](const auto& key, auto) { legacy.erase(key); });
            }
        } else if (persist_inmem_) {
            // handle_record_ never erases a partition entry, so overwriting every
            // key each barrier also overwrites whatever an earlier snapshot held.
            auto kv = keyed_state_();
            working_.scan([&](const auto& key, const auto& st) { kv.put(key, st); });
        }
        // 17 bytes: wm (8) + have_wm flag (1) + the sync tie-break seq_ (8). The
        // seq_ tail is NEW; a reader of the old 9-byte blob ignores it and an old
        // blob leaves seq_ at 0 on restore (the pending-seq max in open() still
        // guards the collision) - same trailing-bytes-tolerant rule as the
        // barrier mode byte on the wire.
        std::array<std::byte, 17> bytes{};
        const auto v = static_cast<std::uint64_t>(current_wm_);
        for (int i = 0; i < 8; ++i) {
            bytes[static_cast<std::size_t>(i)] = static_cast<std::byte>((v >> (i * 8)) & 0xFF);
        }
        bytes[8] = static_cast<std::byte>(have_wm_ ? 1 : 0);
        for (int i = 0; i < 8; ++i) {
            bytes[static_cast<std::size_t>(9 + i)] =
                static_cast<std::byte>((seq_ >> (i * 8)) & 0xFF);
        }
        const std::string wm_key = std::string("over.wm") + slot;
        backend.put_operator_state(
            op_id,
            StateBackend::KeyView{wm_key.data(), wm_key.size()},
            StateBackend::ValueView{reinterpret_cast<const char*>(bytes.data()), bytes.size()});
    }
    void restore_timers(StateBackend& backend,
                        OperatorId op_id,
                        const std::string& slot = "") override {
        Operator<Row, Row>::restore_timers(backend, op_id, slot);
        const std::string wm_key = std::string("over.wm") + slot;
        auto v =
            backend.get_operator_state(op_id, StateBackend::KeyView{wm_key.data(), wm_key.size()});
        if (v.has_value() && v->size() >= 9) {
            std::uint64_t raw = 0;
            for (int i = 0; i < 8; ++i) {
                raw |= static_cast<std::uint64_t>(static_cast<std::uint8_t>((*v)[i])) << (i * 8);
            }
            current_wm_ = static_cast<std::int64_t>(raw);
            have_wm_ = static_cast<std::uint8_t>((*v)[8]) != 0;
            if (v->size() >= 17) {
                std::uint64_t sq = 0;
                for (int i = 0; i < 8; ++i) {
                    sq |= static_cast<std::uint64_t>(static_cast<std::uint8_t>((*v)[9 + i]))
                          << (i * 8);
                }
                seq_ = std::max(seq_, sq);
            }
        }
    }

    // Sync single-timer fire (fallback path): drain this partition's pending rows
    // due at <= win_end in (ts, seq) order, fold + emit each, write back once.
    void on_event_time_timer(std::int64_t win_end,
                             const std::string& key,
                             Emitter<Row>& out) override {
        auto kv = keyed_state_();
        auto cur = kv.get(key);
        if (!cur.has_value()) {
            return;
        }
        PartState st = std::move(*cur);
        Batch<Row> batch;
        drain_due_(st, win_end, batch);
        if (!batch.empty()) {
            out.emit_data(std::move(batch));
        }
        kv.put(key, st);
    }

    // Async fire (overlap path): ONE point-read of the due partition's state,
    // drain every pending row with ts <= the max fired timer (each pending ts <=
    // wm registered a timer, so the max fired ts is this partition's largest due
    // event time), fold + emit in (ts, seq) order, one write-back. The runner
    // submits one of these per due partition, so distinct partitions' reads
    // coalesce into ONE get_many.
    async::Task<void> on_event_time_timers_async(std::vector<std::int64_t> timestamps,
                                                 std::string key,
                                                 Emitter<Row>& out) override {
        auto kv = keyed_state_();
        auto cur = co_await kv.get_async(key);
        if (!cur.has_value()) {
            co_return;
        }
        PartState st = std::move(*cur);
        const std::int64_t bound = timestamps.empty() ? current_wm_ : timestamps.back();
        Batch<Row> batch;
        drain_due_(st, bound, batch);
        if (!batch.empty()) {
            out.emit_data(std::move(batch));
        }
        kv.put(key, st);
    }

    // Eager watermark observation (async path): the runner calls this the moment
    // it pulls a watermark, BEFORE deferring the watermark's fire/forward to its
    // epoch drain. Updating current_wm_ here (not in on_watermark, which lags
    // ingest because its release runs only after the epoch drains) keeps the
    // process_async late-drop in step with the sync handle_record_ drop. Records
    // that arrived before the watermark are already submitted, so advancing the
    // bound only affects records pulled after it - exactly the late ones.
    void on_watermark_observed(Watermark wm) override {
        if (!wm.is_idle()) {
            have_wm_ = true;
            const std::int64_t t = wm.timestamp().millis();
            if (t > current_wm_) {
                current_wm_ = t;
            }
        }
    }

private:
    struct PartState {
        std::vector<AggState> agg;     // parallel to specs_ (used for aggregate fns)
        std::optional<Row> first_row;  // FIRST_VALUE
        std::deque<Row> recent;        // last max_lag_ folded rows; back = most recent
        std::map<std::pair<std::int64_t, std::uint64_t>, Row> pending;  // (ts, seq) -> not folded
        // Bounded-frame buffer (Wave 7): folded rows in fire (ts, seq) order
        // with their event time. Only maintained when a spec has a ROWS /
        // RANGE frame; trimmed to the widest frame reach.
        std::deque<std::pair<std::int64_t, Row>> folded;
        // Per-partition pending-tiebreaker seq used ONLY by the async path. It is
        // checkpointed with the rest of PartState, so a restore never resets it to
        // 0 and collides with a restored pending entry's (ts, seq) key (which would
        // silently drop a record via map::emplace). Within a partition it is
        // monotonic in arrival order - byte-identical pending order to the sync
        // path's operator-global seq_, because pending is per-partition and the
        // per-key gate keeps same-partition records in arrival order.
        std::uint64_t next_seq = 0;
    };

    std::optional<std::int64_t> ts_of_(const Row& row) const {
        auto it = row.values.find(time_column_);
        if (it == row.values.end() || !it->second.is_number())
            return std::nullopt;
        return static_cast<std::int64_t>(it->second.as_number());
    }

    std::string partition_key_(const Row& row) const {
        std::string key;
        for (std::size_t i = 0; i < partition_columns_.size(); ++i) {
            if (i > 0)
                key += '\x1f';
            auto it = row.values.find(partition_columns_[i]);
            if (it != row.values.end() && !it->second.is_null())
                it->second.serialize_into(key);
        }
        return key;
    }

    void handle_record_(const Row& row) {
        if (entry_meta_.enabled()) {
            const auto ts = ts_of_(row);
            if (!ts || (have_wm_ && *ts <= current_wm_))
                return;
            const auto key = partition_key_(row);
            if (!entry_meta_.size(key)) {
                PartState meta;
                entry_meta_.append(key, meta);
                for (std::size_t i = 0; i < specs_.size(); ++i) {
                    PartState accumulator;
                    accumulator.agg.resize(1);
                    entry_meta_.append(key, accumulator);
                }
            }
            std::uint64_t position = 0;
            entry_pending_.scan(key, [&](auto, const Row& existing) {
                if (ts_of_(existing).value() > *ts)
                    return false;
                ++position;
                return true;
            });
            entry_pending_.insert(key, position, row);
            return;
        }

        if (!working_.enabled()) {
            handle_record_loaded_(row);
            return;
        }
        const std::string key = partition_key_(row);
        working_.load(key);
        handle_record_loaded_(row);
        working_.commit(key);
    }

    void handle_record_loaded_(const Row& row) {
        auto ts_opt = ts_of_(row);
        if (!ts_opt)
            return;  // rows without a usable event time are dropped
        if (have_wm_ && *ts_opt <= current_wm_)
            return;  // late: the running value at this point already emitted
        auto& st = state_[partition_key_(row)];
        if (st.agg.empty())
            st.agg.resize(specs_.size());
        st.pending.emplace(std::make_pair(*ts_opt, seq_++), row);
    }

    void fire_due_(EventTime wm, Emitter<Row>& out) {
        const auto wm_value = wm.millis();
        have_wm_ = true;
        if (wm_value > current_wm_)
            current_wm_ = wm_value;
        if (entry_meta_.enabled()) {
            fire_entries_(wm_value, out);
            return;
        }
        Batch<Row> emit_batch;
        working_.visit([&](const auto& key, auto& st) {
            (void)key;
            while (!st.pending.empty() && st.pending.begin()->first.first <= wm_value) {
                Row r = std::move(st.pending.begin()->second);
                st.pending.erase(st.pending.begin());
                emit_one_(st, r, emit_batch);
            }
        });
        if (!emit_batch.empty())
            out.emit_data(std::move(emit_batch));
    }

    void fire_entries_(std::int64_t bound, Emitter<Row>& out) {
        Batch<Row> batch;
        entry_meta_.groups([&](const auto& key, auto) {
            auto meta = entry_meta_.at(key, 0);
            while (entry_pending_.size(key)) {
                auto pending = entry_pending_.at(key, 0);
                const auto ts = ts_of_(pending.value).value();
                if (ts > bound)
                    break;
                const auto& row = pending.value;
                Row result = row;
                result.values.erase("__key");
                auto history = entry_history_.size(key);
                for (const auto& spec : specs_) {
                    if (spec.fn != "lag")
                        continue;
                    config::JsonValue value{nullptr};
                    if (history >= static_cast<std::uint64_t>(spec.lag_offset)) {
                        auto previous = entry_history_.at(key, history - spec.lag_offset);
                        auto field = previous.value.values.find(spec.input_column);
                        if (field != previous.value.values.end())
                            value = field->second;
                    }
                    result.values[spec.output_name] = std::move(value);
                }
                if (needs_buffer_ || max_lag_ > 0)
                    entry_history_.append(key, row);
                history = entry_history_.size(key);
                if (!meta.value.first_row)
                    meta.value.first_row = row;
                for (std::size_t i = 0; i < specs_.size(); ++i) {
                    const auto& spec = specs_[i];
                    if (is_running_agg_(spec.fn)) {
                        if (spec.frame_mode == 0) {
                            auto accumulator = entry_meta_.at(key, i + 1);
                            update_agg(accumulator.value.agg.front(), agg_specs_[i], row);
                            result.values[spec.output_name] =
                                finalize_agg(accumulator.value.agg.front(), agg_specs_[i]);
                            entry_meta_.put(key, i + 1, accumulator.value);
                        } else {
                            AggState accumulator;
                            MemoryReservation charge(this->runtime()->memory_budget(),
                                                     MemoryCategory::State);
                            const auto span = static_cast<std::uint64_t>(spec.frame_start) + 1;
                            const auto start =
                                spec.frame_mode == 1 && history > span ? history - span : 0;
                            for (auto index = start; index < history; ++index) {
                                auto value = entry_history_.at(key, index);
                                if (spec.frame_mode == 2 &&
                                    static_cast<__int128>(ts) - ts_of_(value.value).value() >
                                        spec.frame_start)
                                    continue;
                                update_agg(accumulator, agg_specs_[i], value.value);
                                charge.resize(agg_state_retained_bytes(accumulator));
                            }
                            result.values[spec.output_name] =
                                finalize_agg(accumulator, agg_specs_[i]);
                        }
                    } else if (spec.fn == "first_value" || spec.fn == "last_value") {
                        const auto& source = spec.fn == "first_value" ? *meta.value.first_row : row;
                        const auto field = source.values.find(spec.input_column);
                        result.values[spec.output_name] =
                            field == source.values.end() ? config::JsonValue{} : field->second;
                    }
                }
                // Retain the union of the ROWS, RANGE and LAG suffixes.
                const auto rows_to_keep =
                    std::max(static_cast<std::uint64_t>(max_lag_),
                             needs_buffer_ ? static_cast<std::uint64_t>(max_rows_back_) + 1 : 0);
                while (entry_history_.size(key) > rows_to_keep) {
                    auto first = entry_history_.at(key, 0);
                    if (needs_buffer_ &&
                        static_cast<__int128>(ts) - ts_of_(first.value).value() <= max_range_back_)
                        break;
                    entry_history_.erase(key, 0);
                }
                entry_meta_.put(key, 0, meta.value);
                entry_pending_.erase(key, 0);
                batch.emplace(std::move(result), EventTime{ts});
                if (batch.size() >= 64) {
                    out.emit_data(std::move(batch));
                    batch = Batch<Row>{};
                }
            }
        });
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }

    // Fold row r (the current row, in (ts, seq) order) into the running
    // state and emit its output Row.
    void emit_one_(PartState& st, const Row& r, Batch<Row>& emit_batch) {
        Row out_row = r;
        out_row.values.erase("__key");  // drop the synthetic routing key

        // LAG reads rows folded BEFORE r (the recent ring).
        for (std::size_t i = 0; i < specs_.size(); ++i) {
            const auto& s = specs_[i];
            if (s.fn != "lag")
                continue;
            clink::config::JsonValue v{nullptr};
            if (static_cast<std::int64_t>(st.recent.size()) >= s.lag_offset) {
                const Row& prev =
                    st.recent[st.recent.size() - static_cast<std::size_t>(s.lag_offset)];
                auto it = prev.values.find(s.input_column);
                if (it != prev.values.end())
                    v = it->second;
            }
            out_row.values[s.output_name] = std::move(v);
        }

        // Append r to the bounded-frame buffer (fire order) and trim it to
        // the widest frame reach.
        if (needs_buffer_) {
            const std::int64_t ts = ts_of_(r).value_or(0);
            st.folded.emplace_back(ts, r);
            while (st.folded.size() > static_cast<std::size_t>(max_rows_back_) + 1 &&
                   ts - st.folded.front().first > max_range_back_) {
                st.folded.pop_front();
            }
        }

        // Fold r into the running aggregates (running frame only) and
        // capture the first row.
        for (std::size_t i = 0; i < specs_.size(); ++i) {
            if (specs_[i].frame_mode == 0 && is_running_agg_(specs_[i].fn))
                update_agg(st.agg[i], agg_specs_[i], r);
        }
        if (!st.first_row.has_value())
            st.first_row = r;

        // Aggregate / first_value / last_value read state including r.
        for (std::size_t i = 0; i < specs_.size(); ++i) {
            const auto& s = specs_[i];
            if (is_running_agg_(s.fn)) {
                out_row.values[s.output_name] = s.frame_mode == 0
                                                    ? finalize_agg(st.agg[i], agg_specs_[i])
                                                    : bounded_frame_agg_(st, s, agg_specs_[i]);
            } else if (s.fn == "first_value") {
                clink::config::JsonValue v{nullptr};
                if (st.first_row.has_value()) {
                    auto it = st.first_row->values.find(s.input_column);
                    if (it != st.first_row->values.end())
                        v = it->second;
                }
                out_row.values[s.output_name] = std::move(v);
            } else if (s.fn == "last_value") {
                clink::config::JsonValue v{nullptr};
                auto it = r.values.find(s.input_column);
                if (it != r.values.end())
                    v = it->second;
                out_row.values[s.output_name] = std::move(v);
            }
        }
        // The row keeps its event time, so an operator that reads this one's
        // output in event time, another OVER or a pattern, places it in time.
        if (const auto ts = ts_of_(r)) {
            emit_batch.push(Record<Row>{std::move(out_row), EventTime{*ts}});
        } else {
            emit_batch.push(Record<Row>{std::move(out_row)});
        }

        if (max_lag_ > 0) {
            st.recent.push_back(r);
            while (static_cast<std::int64_t>(st.recent.size()) > max_lag_)
                st.recent.pop_front();
        }
    }

    // Recompute an aggregate over a bounded frame from the folded buffer.
    // ROWS <n> PRECEDING = the last (n+1) folded rows including the current;
    // RANGE <n> PRECEDING = folded rows with ts in [cur_ts - n, cur_ts]. The
    // buffer is in fire (ts, seq) order; same-timestamp peers follow that
    // deterministic order (consistent with the running frame), not strict
    // SQL RANGE-peer equivalence.
    clink::config::JsonValue bounded_frame_agg_(const PartState& st,
                                                const OverSpec& s,
                                                const AggSpec& aspec) const {
        const auto& folded = st.folded;
        if (folded.empty())
            return clink::config::JsonValue{nullptr};
        std::size_t start = 0;
        if (s.frame_mode == 1) {  // ROWS
            const std::size_t span = static_cast<std::size_t>(s.frame_start) + 1;
            start = folded.size() > span ? folded.size() - span : 0;
        } else {  // RANGE
            const std::int64_t lo = folded.back().first - s.frame_start;
            while (start < folded.size() && folded[start].first < lo)
                ++start;
        }
        AggState acc;
        for (std::size_t k = start; k < folded.size(); ++k)
            update_agg(acc, aspec, folded[k].second);
        return finalize_agg(acc, aspec);
    }

    static bool is_running_agg_(const std::string& fn) {
        return fn == "sum" || fn == "count" || fn == "avg" || fn == "min" || fn == "max" ||
               fn == "array_agg";
    }

    // Pop this partition's pending rows with ts <= bound in (ts, seq) order and
    // fold + emit each via the shared emit_one_ - byte-identical to fire_due_'s
    // inner loop for one partition. emit_one_ maintains the LAG ring and the
    // bounded-frame buffer, which ride PartState in KeyedState, so LAG and
    // ROWS / RANGE frames are correct on the async path too.
    void drain_due_(PartState& st, std::int64_t bound, Batch<Row>& batch) {
        while (!st.pending.empty() && st.pending.begin()->first.first <= bound) {
            Row r = std::move(st.pending.begin()->second);
            st.pending.erase(st.pending.begin());
            emit_one_(st, r, batch);
        }
    }

    KeyedState<std::string, PartState> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, PartState>(
            "over", clink::string_codec(), part_state_codec());
    }

    // Binary codec for one partition's PartState over the async/disaggregated
    // KeyedState path. Reuses the exact AggState (de)serialisation the GROUP BY's
    // AggBucket codec proves, and the Row-as-JSON idiom the window codec uses. All
    // fields ride the codec - the LAG ring (recent) and bounded-frame buffer
    // (folded) included - so a LAG / ROWS / RANGE OVER disaggregates correctly.
    static clink::Codec<PartState> part_state_codec() {
        using Bytes = clink::Codec<PartState>::Bytes;
        using BytesView = clink::Codec<PartState>::BytesView;
        auto row_text = [](const Row& r) {
            return clink::sql::kind_preserving_json(
                clink::config::JsonValue{clink::sql::to_json_object(r.values)});
        };
        auto parse_row = [](const std::string& t) -> Row {
            Row r;
            try {
                auto j = clink::config::parse(t);
                if (j.is_object()) {
                    r.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
                }
            } catch (...) {
            }
            return r;
        };
        auto body = [row_text](const PartState& st, Bytes& o) {
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(st.agg.size()));
            for (const auto& a : st.agg) {
                agg_codec_detail::encode_agg_state(o, a);
            }
            agg_codec_detail::put_bool(o, st.first_row.has_value());
            if (st.first_row.has_value()) {
                agg_codec_detail::put_str(o, row_text(*st.first_row));
            }
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(st.recent.size()));
            for (const auto& r : st.recent) {
                agg_codec_detail::put_str(o, row_text(r));
            }
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(st.pending.size()));
            for (const auto& [k, r] : st.pending) {
                agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(k.first));
                agg_codec_detail::put_u64(o, k.second);
                agg_codec_detail::put_str(o, row_text(r));
            }
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(st.folded.size()));
            for (const auto& [ts, r] : st.folded) {
                agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(ts));
                agg_codec_detail::put_str(o, row_text(r));
            }
            agg_codec_detail::put_u64(o, st.next_seq);
        };
        return clink::Codec<PartState>{
            .encode = [body](const PartState& st) -> Bytes {
                Bytes o;
                body(st, o);
                return o;
            },
            .decode = [parse_row](BytesView buf) -> std::optional<PartState> {
                agg_codec_detail::Reader r{buf, 0, true};
                PartState st;
                for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
                    st.agg.push_back(agg_codec_detail::decode_agg_state(r));
                }
                if (r.boolean()) {
                    st.first_row = parse_row(r.str());
                }
                for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
                    st.recent.push_back(parse_row(r.str()));
                }
                for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
                    const auto ts = static_cast<std::int64_t>(r.u64());
                    const auto seq = r.u64();
                    Row row = parse_row(r.str());
                    st.pending.emplace(std::make_pair(ts, seq), std::move(row));
                }
                for (std::uint32_t n = r.u32(), i = 0; i < n && r.ok; ++i) {
                    const auto ts = static_cast<std::int64_t>(r.u64());
                    st.folded.emplace_back(ts, parse_row(r.str()));
                }
                st.next_seq = r.u64();
                if (!r.ok) {
                    return std::nullopt;
                }
                return st;
            },
            .encode_into = body,
        };
    }

    bool effective_async_ = false;
    std::string time_column_;
    std::vector<std::string> partition_columns_;
    std::vector<OverSpec> specs_;
    std::vector<AggSpec> agg_specs_;  // parallel to specs_; used for aggregate fns
    std::int64_t max_lag_ = 0;
    // True when a state backend is attached but not a deferring one; the sync
    // in-memory partitions are then flushed to the "over" slot at snapshot time
    // and reloaded in open(). Same gate and same stated deferring-backend gap as
    // the rest of the family (on a deferring backend the ASYNC path owns state
    // per-record, so unlike TopN/LastN there is no gap here).
    bool persist_inmem_ = false;
    std::uint64_t seq_ = 0;
    bool have_wm_ = false;
    std::int64_t current_wm_ = 0;
    // Bounded-frame bookkeeping (Wave 7).
    bool needs_buffer_ = false;
    std::int64_t max_rows_back_ = 0;   // widest ROWS <n> PRECEDING
    std::int64_t max_range_back_ = 0;  // widest RANGE <n> PRECEDING (ms)
    clink::FlatMap<std::string, PartState> state_;
    PartitionedList<PartState> entry_meta_;
    PartitionedList<Row> entry_pending_, entry_history_;
    WorkingSet<decltype(state_)> working_{state_};
};

// Last-N-per-key aggregate. For each partition key it keeps the most-recent
// N elements ordered by an ORDER BY column and emits a running aggregate
// (SUM/COUNT/AVG/MIN/MAX) over exactly those N as a CHANGELOG keyed on the
// partition columns: a per-key materialised view that re-emits
// update_before/update_after as the window slides, and CONSUMES upstream
// retractions. This is the engine primitive behind "metric over the last N
// events per key" (rolling averages, recent-window KPIs per entity) and
// Nexmark q6 (average winning price over a seller's last-10 closed auctions).
//
// Unlike OverAggregateRowOp this is per-arrival, not watermark-driven: it
// has no event-time/lateness model, so the ORDER BY column is an ordinary
// recency key (e.g. an auction's close time) rather than a declared event
// time. The aggregate is recomputed from scratch over the kept window slice
// on every change (O(N) per event), which is exact and needs no incremental
// retract arithmetic.
//
// Retraction model. An insert/update_after row is added to the window at its
// sorted position; a delete/update_before row removes the first window
// element equal to it (by full bare-row value, ignoring __row_kind). For the
// aggregate functions supported here, value-identical rows are
// interchangeable, so a value match is correct without a separate primary
// key. The window is capped at the widest frame reach (max frame_start + 1);
// a brand-new element past the cap evicts the oldest, which correctly slides
// the frame. LIMITATION: because only the capped window is retained, a PURE
// delete of a kept element (with no paired re-insert of the same key)
// under-counts by one until a later insert refills - it cannot promote a
// previously-evicted older element back in. q6 never hits this (every
// upstream delete is paired with a same-close-time re-insert when a winning
// bid changes); document it for other changelog inputs.
//
// Synchronous checkpoints retain the frame and prior changelog row. With
// configured scratch storage, frame rows are stored and restored individually.
class LastNAggRowOp final : public Operator<Row, Row> {
public:
    LastNAggRowOp(std::vector<std::string> partition_columns,
                  std::string order_column,
                  std::vector<OverSpec> specs)
        : partition_columns_(std::move(partition_columns)),
          order_column_(std::move(order_column)),
          specs_(std::move(specs)) {
        for (const auto& s : specs_) {
            AggSpec a;
            a.output_name = s.output_name;
            a.fn = s.fn;
            a.input_column = s.input_column;
            agg_specs_.push_back(std::move(a));
            capacity_ = std::max(capacity_, s.frame_start + 1);
        }
        if (capacity_ < 1)
            capacity_ = 1;
    }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            Batch<Row> emit_batch;
            for (const auto& rec : element.as_data()) {
                if (entries_.enabled())
                    handle_entries_(rec.value(), emit_batch);
                else
                    handle_(rec.value(), emit_batch);
                if (entries_.enabled() && emit_batch.size() >= 64) {
                    out.emit_data(std::move(emit_batch));
                    emit_batch = Batch<Row>{};
                }
            }
            if (!emit_batch.empty())
                out.emit_data(std::move(emit_batch));
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    std::string name() const override { return "last_n_agg_row"; }

    // Durability for the in-memory path - the fifth member of the family
    // (Window, Session, Aggregate, TopNPerKey, now this), found by the
    // inventory those fixes ended with rather than by a fourth production
    // surprise. Same shape: flush state_ in snapshot_timers, hydrate in open().
    //
    // BOTH PartState fields are load-bearing, in different ways:
    //
    //   window          - the rows the bounded frames aggregate over. Restored
    //                     empty, every post-restore result is computed over a
    //                     partial frame (wrong values), and a retraction of a
    //                     pre-snapshot row cannot find its match. Its ORDER is
    //                     state too: ascending by the order column with
    //                     arrival-order ties, and eviction pops the FRONT - so a
    //                     restore that lost order would evict the wrong row.
    //   prior_emitted   - what this key's changelog has already told the sink is
    //                     live. Restored empty, a value change emits a bare
    //                     insert instead of update_before + update_after (the
    //                     sink now holds two live rows), and a drained window
    //                     emits NOTHING instead of the delete - the stale row
    //                     never leaves the sink.
    //
    // Neither is derivable from the other, so unlike TopNPerKeyRowOp's codec
    // (which stores encoded rows only and rebuilds sort keys), this one
    // serialises both fields.
    void open() override {
        persist_inmem_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                         !this->runtime()->state_backend()->supports_async_get();

        if (entries_.bind(this->runtime(), "lastn.entries", row_json_codec(), [](const Row& row) {
                return row.retained_bytes();
            })) {
            if (!prior_entries_.bind(
                    this->runtime(), "lastn.prior", row_json_codec(), [](const Row& row) {
                        return row.retained_bytes();
                    }))
                throw std::runtime_error("SQL_SPILL_ERROR: missing last-N prior state format");
            if (entries_.restored() != prior_entries_.restored())
                throw std::runtime_error("SQL_SPILL_ERROR: inconsistent last-N state format");
            if (!entries_.restored() && persist_inmem_) {
                keyed_state_().scan([&](const auto& key, const PartState& state) {
                    for (const auto& row : state.window)
                        entries_.append(key, row);
                    if (state.prior_emitted)
                        prior_entries_.append(key, *state.prior_emitted);
                });
            }
            return;
        }

        working_.bind(this->runtime() ? this->runtime()->memory_budget() : nullptr,
                      part_state_codec(),
                      [](const PartState& st) {
                          std::size_t bytes = sizeof(st) + st.window.capacity() * sizeof(Row);
                          for (const auto& r : st.window)
                              bytes += r.retained_bytes() - sizeof(Row);
                          if (st.prior_emitted)
                              bytes += st.prior_emitted->retained_bytes() - sizeof(Row);
                          return bytes;
                      });
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan([&](const std::string& key, const PartState& st) {
                if (st.window.empty() && !st.prior_emitted.has_value()) {
                    return;
                }
                working_.restore(key, st);
            });
        }
    }

    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot = "") override {
        Operator<Row, Row>::snapshot_timers(backend, op_id, slot);
        if (entries_.enabled()) {
            entries_.snapshot();
            prior_entries_.snapshot();
            if (this->runtime() && this->runtime()->has_state_backend()) {
                auto legacy = keyed_state_();
                entries_.groups([&](const auto& key, auto) { legacy.erase(key); });
                prior_entries_.groups([&](const auto& key, auto) { legacy.erase(key); });
            }
            return;
        }
        if (!persist_inmem_) {
            return;
        }
        // handle_ never erases a map entry (a drained partition keeps its
        // empty PartState), so overwriting every key each barrier also
        // overwrites whatever an earlier snapshot held for it.
        auto kv = keyed_state_();
        working_.scan([&](const auto& key, const auto& st) { kv.put(key, st); });
    }

private:
    struct PartState {
        std::vector<Row> window;           // ascending by order_column_, bare rows
        std::optional<Row> prior_emitted;  // last bare aggregate row emitted for this key
    };

    std::string partition_key_(const Row& row) const {
        std::string key;
        for (std::size_t i = 0; i < partition_columns_.size(); ++i) {
            if (i > 0)
                key += '\x1f';
            auto it = row.values.find(partition_columns_[i]);
            if (it != row.values.end() && !it->second.is_null())
                it->second.serialize_into(key);
        }
        return key;
    }

    // a sorts strictly before b under the ascending order column. NULLs sort
    // first. Numbers compare numerically, strings lexically, else by serialise.
    bool order_before_(const Row& a, const Row& b) const {
        const auto ait = a.values.find(order_column_);
        const auto bit = b.values.find(order_column_);
        const auto& av = ait != a.values.end() ? ait->second : clink::config::JsonValue{nullptr};
        const auto& bv = bit != b.values.end() ? bit->second : clink::config::JsonValue{nullptr};
        if (av.is_null() || bv.is_null())
            return av.is_null() && !bv.is_null();
        if (av.is_number() && bv.is_number())
            return av.as_number() < bv.as_number();
        if (av.is_string() && bv.is_string())
            return av.as_string() < bv.as_string();
        return av.serialize(0) < bv.serialize(0);
    }

    static Row bare_(const Row& row) {
        Row b = row;
        b.values.erase(std::string{kRowKindField});
        return b;
    }

    static std::string serialize_bare_(const Row& r) {
        return clink::config::JsonValue{clink::sql::to_json_object(r.values)}.serialize(0);
    }

    static bool rows_equal_(const Row& a, const Row& b) {
        return serialize_bare_(a) == serialize_bare_(b);
    }

    void handle_entries_(const Row& row, Batch<Row>& batch) {
        const auto key = partition_key_(row);
        const Row bare = bare_(row);
        const bool retract = has_row_kind(row) && is_delete_like(row_kind_of(row));
        if (retract) {
            const auto encoded = serialize_bare_(bare);
            std::optional<std::uint64_t> position;
            entries_.scan(key, [&](auto index, const Row& value) {
                if (serialize_bare_(value) != encoded)
                    return true;
                position = index;
                return false;
            });
            if (position)
                entries_.erase(key, *position);
        } else {
            std::uint64_t position = 0;
            entries_.scan(key, [&](auto, const Row& value) {
                if (order_before_(bare, value))
                    return false;
                ++position;
                return true;
            });
            entries_.insert(key, position, bare);
            if (entries_.size(key) > static_cast<std::uint64_t>(capacity_))
                entries_.erase(key, 0);
        }
        std::optional<PartitionedList<Row>::Entry> prior;
        if (prior_entries_.size(key))
            prior = prior_entries_.at(key, 0);
        const auto count = entries_.size(key);
        if (!count) {
            if (prior) {
                Row deleted = prior->value;
                set_row_kind(deleted, kRowKindDelete);
                batch.emplace(std::move(deleted));
                prior_entries_.truncate(key, 0);
            }
            return;
        }
        Row result;
        for (const auto& column : partition_columns_) {
            auto value = row.values.find(column);
            result.values[column] = value != row.values.end() ? value->second : config::JsonValue{};
        }
        for (std::size_t spec = 0; spec < specs_.size(); ++spec) {
            const auto span = static_cast<std::uint64_t>(specs_[spec].frame_start) + 1;
            const auto start = count > span ? count - span : 0;
            AggState accumulator;
            MemoryReservation charge(this->runtime()->memory_budget(), MemoryCategory::State);
            for (auto index = start; index < count; ++index) {
                auto entry = entries_.at(key, index);
                update_agg(accumulator, agg_specs_[spec], entry.value);
                charge.resize(agg_state_retained_bytes(accumulator));
            }
            result.values[specs_[spec].output_name] = finalize_agg(accumulator, agg_specs_[spec]);
        }
        if (prior && rows_equal_(prior->value, result))
            return;
        if (prior) {
            Row before = prior->value;
            set_row_kind(before, kRowKindUpdateBefore);
            batch.emplace(std::move(before));
            prior_entries_.put(key, 0, result);
        } else
            prior_entries_.append(key, result);
        set_row_kind(result, prior ? kRowKindUpdateAfter : kRowKindInsert);
        batch.emplace(std::move(result));
    }

    void handle_(const Row& row, Batch<Row>& emit_batch) {
        if (!working_.enabled()) {
            handle_loaded_(row, emit_batch);
            return;
        }
        const std::string key = partition_key_(row);
        working_.load(key);
        handle_loaded_(row, emit_batch);
        working_.commit(key);
    }

    void handle_loaded_(const Row& row, Batch<Row>& emit_batch) {
        const bool retract = has_row_kind(row) && is_delete_like(row_kind_of(row));
        auto& st = state_[partition_key_(row)];
        const Row bare = bare_(row);
        if (retract) {
            // Remove the first window element value-equal to the retracted row
            // (serialise the incoming row once, then scan).
            const std::string bare_key = serialize_bare_(bare);
            for (std::size_t i = 0; i < st.window.size(); ++i) {
                if (serialize_bare_(st.window[i]) == bare_key) {
                    st.window.erase(st.window.begin() + static_cast<std::ptrdiff_t>(i));
                    break;
                }
            }
        } else {
            // Insert after every element that is <= bare (so equal-order-key
            // rows order by arrival, most recent last).
            std::size_t pos = 0;
            while (pos < st.window.size() && !order_before_(bare, st.window[pos]))
                ++pos;
            st.window.insert(st.window.begin() + static_cast<std::ptrdiff_t>(pos), bare);
            // A brand-new element past the cap evicts the oldest (front), which
            // slides the frame forward.
            if (st.window.size() > static_cast<std::size_t>(capacity_))
                st.window.erase(st.window.begin());
        }

        // Empty window: a retraction (or a delete that drained the last element)
        // leaves no rows to aggregate. Do NOT emit a fabricated/stale null row.
        // If the key had a prior emission, retract it (delete) so an upsert /
        // netting sink erases the key; otherwise (a leading or unmatched delete
        // for a never-seen key) emit nothing.
        if (st.window.empty()) {
            if (st.prior_emitted.has_value()) {
                Row del = *st.prior_emitted;
                set_row_kind(del, kRowKindDelete);
                emit_batch.push(Record<Row>{std::move(del)});
                st.prior_emitted.reset();
            }
            return;
        }

        // Recompute each aggregate over its frame slice (the last
        // frame_start+1 elements of the window) and build the bare output row.
        Row result;
        for (const auto& pc : partition_columns_) {
            auto it = row.values.find(pc);
            result.values[pc] = it != row.values.end() ? it->second : clink::config::JsonValue{};
        }
        for (std::size_t i = 0; i < specs_.size(); ++i) {
            const std::size_t span = static_cast<std::size_t>(specs_[i].frame_start) + 1;
            const std::size_t start = st.window.size() > span ? st.window.size() - span : 0;
            AggState acc;
            for (std::size_t k = start; k < st.window.size(); ++k)
                update_agg(acc, agg_specs_[i], st.window[k]);
            result.values[specs_[i].output_name] = finalize_agg(acc, agg_specs_[i]);
        }

        // Emit the per-key changelog: update_before(prior)+update_after(new) on
        // a value change, insert on first emission, nothing if unchanged.
        const bool had_prior = st.prior_emitted.has_value();
        if (had_prior && rows_equal_(*st.prior_emitted, result))
            return;
        if (had_prior) {
            Row before = *st.prior_emitted;
            set_row_kind(before, kRowKindUpdateBefore);
            emit_batch.push(Record<Row>{std::move(before)});
        }
        st.prior_emitted = result;
        set_row_kind(result, had_prior ? kRowKindUpdateAfter : kRowKindInsert);
        emit_batch.push(Record<Row>{std::move(result)});
    }

    // Inverse of state_text_, for the codec. Encoded by state_text_, so a
    // parse failure is impossible short of corruption; a throw propagates to the
    // runner, which fails the task loudly.
    static Row parse_bare_(const std::string& text) {
        auto j = clink::config::parse(text);
        Row row;
        if (j.is_object()) {
            row.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
        }
        return row;
    }

    KeyedState<std::string, PartState> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, PartState>(
            "lastn", clink::string_codec(), part_state_codec());
    }

    // Codec for ONE partition's state: the window rows IN VECTOR ORDER (the order
    // is the eviction order and the tie-break - see the note on open()), then the
    // prior emission. Rows ride as kind-preserving JSON object text, so a double
    // column comes back a double. Retraction matching compares serialize_bare_
    // text, which writes 9.0 and 9 alike, so a row restored from a snapshot an
    // earlier release wrote (integral doubles bare) still matches its retraction;
    // the retract-after-restore test gates that.
    static std::string state_text_(const Row& r) {
        return clink::sql::kind_preserving_json(
            clink::config::JsonValue{clink::sql::to_json_object(r.values)});
    }
    static clink::Codec<PartState> part_state_codec() {
        using Bytes = clink::Codec<PartState>::Bytes;
        using BytesView = clink::Codec<PartState>::BytesView;
        auto body = [](const PartState& st, Bytes& o) {
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(st.window.size()));
            for (const auto& r : st.window) {
                agg_codec_detail::put_str(o, state_text_(r));
            }
            agg_codec_detail::put_bool(o, st.prior_emitted.has_value());
            if (st.prior_emitted.has_value()) {
                agg_codec_detail::put_str(o, state_text_(*st.prior_emitted));
            }
        };
        return clink::Codec<PartState>{
            .encode = [body](const PartState& st) -> Bytes {
                Bytes o;
                body(st, o);
                return o;
            },
            .decode = [](BytesView buf) -> std::optional<PartState> {
                agg_codec_detail::Reader r{buf, 0, true};
                PartState st;
                const std::uint32_t n = r.u32();
                st.window.reserve(n);
                for (std::uint32_t i = 0; i < n && r.ok; ++i) {
                    st.window.push_back(parse_bare_(r.str()));
                }
                if (r.boolean()) {
                    st.prior_emitted = parse_bare_(r.str());
                }
                if (!r.ok) {
                    return std::nullopt;
                }
                return st;
            },
            .encode_into = body,
        };
    }

    std::vector<std::string> partition_columns_;
    std::string order_column_;
    std::vector<OverSpec> specs_;
    std::vector<AggSpec> agg_specs_;  // parallel to specs_
    std::int64_t capacity_ = 1;       // widest frame reach + 1
    // True when a state backend is attached but not a deferring one; same gate
    // and same stated deferring-backend gap as TopNPerKeyRowOp.
    bool persist_inmem_ = false;
    clink::FlatMap<std::string, PartState> state_;
    WorkingSet<decltype(state_)> working_{state_};
    PartitionedList<Row> entries_;
    PartitionedList<Row> prior_entries_;
};

// Unbounded GROUP BY aggregator (no window TVF).
//
// Per-group running state kept in an unordered_map keyed by the
// concatenated group-key values. Each input record updates the
// matching group's aggregate state and emits one Row carrying the
// group columns plus the latest finalised aggregate values
// (upsert-style stream). Watermarks and barriers are forwarded
// unchanged; state never expires.
// async_state=true makes per-group state live in KeyedState (the
// StateBackend) instead of the in-memory map, which (a) makes the
// aggregate checkpointed/recoverable and (b) lets it ride the async-state
// execution path (process_async) so a slow remote/disaggregated read
// suspends a record instead of blocking the runner. The in-memory path is
// the default and is byte-for-byte unchanged. The fold logic is shared by
// both paths, so they produce identical results.
// Feed every data record's event time into a retention tracker BEFORE the
// operator folds the element, so deadline stamping can never lag the data
// it is stamping for (StateTtlTracker::observe_event_time - the
// skewed-catch-up under-count, followups item 70). Called at the head of
// every data path of every TTL'd operator; a no-op when retention is off
// or the element carries no data.
inline void ttl_observe_element_(clink::sql::StateTtlTracker& ttl,
                                 const StreamElement<Row>& element) {
    if (!ttl.enabled() || !element.is_data()) {
        return;
    }
    for (const auto& rec : element.as_data()) {
        if (const auto ts = rec.event_time(); ts.has_value()) {
            ttl.observe_event_time(ts->millis());
        }
    }
}

class AggregateRowOp final : public Operator<Row, Row> {
public:
    // An allocation refusal can unwind the runner before its normal close.
    // The process-wide serving registry must not retain this operator then.
    ~AggregateRowOp() override { close(); }

    AggregateRowOp(std::vector<std::string> group_keys,
                   std::vector<AggSpec> aggregates,
                   std::vector<std::string> group_key_outputs = {},
                   bool async_state = false,
                   bool emit_changelog = false,
                   std::int64_t state_ttl_ms = 0,
                   bool ttl_event_time = true,
                   std::string spill_dir = {})
        : group_keys_(std::move(group_keys)),
          aggregates_(std::move(aggregates)),
          group_key_outputs_(intern_names(group_key_outputs)),
          async_state_(async_state),
          effective_async_state_(async_state),
          emit_changelog_(emit_changelog),
          ttl_(state_ttl_ms, ttl_event_time),
          spill_dir_(std::move(spill_dir)) {
        if (group_key_outputs_.size() != group_keys_.size()) {
            // default: emit each key under its raw name
            group_key_outputs_ = intern_names(group_keys_);
        }
        // Columns this op actually reads from each input row: the group keys,
        // each aggregate's input column, and the changelog marker. The columnar
        // ingest reads ONLY these from the Arrow sidecar (a narrow row), so a
        // wide table's unused columns are never decoded.
        for (const auto& k : group_keys_) {
            columnar_needed_.push_back(k);
        }
        for (const auto& a : aggregates_) {
            if (!a.input_column.empty()) {
                columnar_needed_.push_back(a.input_column);
            }
        }
        columnar_needed_.push_back(std::string{kRowKindField});
    }

    // Event-time retention is driven from here: the watermark IS the clock,
    // so an advance is exactly when a group can newly become expired.
    // Evicting on the watermark (rather than only at checkpoint time) means
    // a running job reclaims memory as it goes, which is the whole point of
    // asking for a TTL.
    void on_watermark(Watermark wm, Emitter<Row>& out) override {
        if (ttl_.advance_watermark(wm.timestamp().millis())) {
            ttl_evict_();
            ttl_.report_metrics(this->id());
        }
        Operator<Row, Row>::on_watermark(wm, out);
    }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (element.is_data()) {
            // Batch-granularity serving lock: external queryable-state
            // lookups read the live buckets from the worker's HTTP thread.
            // Uncontended in the steady state, so the fold path pays one
            // lock per batch, not per record.
            std::lock_guard serving_lock(serving_mu_);
            Batch<Row> emit_batch;
            if (effective_async_state_) {
                // KeyedState (synchronous) path: used when async is on but the
                // backend cannot defer reads, so the runner stays on process().
                // State still rides the StateBackend.
                auto kv = keyed_state_();
                for (const auto& rec : element.as_data()) {
                    const Row& row = rec.value();
                    const std::string key = group_key_(row);
                    auto cur = kv.get(key);
                    AggBucket bucket = cur.has_value() ? std::move(*cur) : init_bucket_(row);
                    fold_into_(bucket, row, emit_batch);
                    kv.put(key, bucket);
                }
            } else {
                for (const auto& rec : element.as_data()) {
                    handle_record_inmem_(rec.value(), emit_batch);
                }
            }
            if (!emit_batch.empty())
                out.emit_data(std::move(emit_batch));
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    // Columnar ingest (in-memory path only). When the keyed shuffle delivers a
    // columnar batch, read ONLY the columns this aggregate uses (group keys,
    // agg inputs, __row_kind) straight from the Arrow buffers into a narrow row
    // and fold it through the SAME in-memory state machine - so a wide table's
    // unused columns are never decoded and the result is byte-identical to the
    // row path. Disabled when the async/disaggregated KeyedState path is active
    // (that path runs through process_async); on a row-only batch the runner
    // calls process().
    [[nodiscard]] bool supports_columnar() const noexcept override {
        return !effective_async_state_;
    }

    bool process_columnar(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (!element.is_data() || !element.as_data().is_columnar()) {
            return false;
        }
        const auto& rb = element.as_data().arrow();
        if (!rb) {
            return false;
        }
        // The columnar twin of ttl_observe_element_: the record event times
        // ride the batch's event_time column here rather than on Records.
        if (ttl_.enabled()) {
            if (const auto ti = rb->schema()->GetFieldIndex("event_time"); ti >= 0) {
                if (const auto* a = dynamic_cast<const arrow::Int64Array*>(rb->column(ti).get())) {
                    for (std::int64_t i = 0; i < a->length(); ++i) {
                        if (!a->IsNull(i)) {
                            ttl_.observe_event_time(a->Value(i));
                        }
                    }
                }
            }
        }
        // Same serving lock as process(): one acquisition per batch.
        std::lock_guard serving_lock(serving_mu_);
        if (entries_.enabled()) {
            Batch<Row> rows;
            for (std::int64_t index = 0; index < rb->num_rows(); ++index)
                rows.emplace(read_spill_input_row(*rb, index, columnar_needed_));
            bool grouped = batch_fold_eligible_;
            for (const auto& record : rows)
                if (is_delete_like(row_kind_of(record.value())))
                    grouped = false;
            Batch<Row> batch;
            if (grouped) {
                std::map<std::string, std::vector<Row>> groups;
                std::vector<std::string> order;
                for (const auto& record : rows) {
                    auto key = group_key_(record.value());
                    if (!groups.contains(key))
                        order.push_back(key);
                    groups[key].push_back(record.value());
                }
                for (const auto& key : order) {
                    const auto& values = groups.at(key);
                    for (std::size_t index = 0; index < values.size(); ++index)
                        handle_entry_record_(values[index], batch, index + 1 == values.size());
                }
            } else {
                for (const auto& record : rows) {
                    handle_entry_record_(record.value(), batch);
                    if (batch.size() >= 64) {
                        out.emit_data(std::move(batch));
                        batch = Batch<Row>{};
                    }
                }
            }
            if (!batch.empty())
                out.emit_data(std::move(batch));
            return true;
        }
        const std::int64_t n = rb->num_rows();
        // WS6 Increment 1: the fully-columnar vectorised fold (COUNT / SUM-int /
        // AVG-int over a pure-append batch) builds NO per-record Row, so it beats
        // the row path regardless of projection width - it is NOT subject to the
        // projection-benefit gate (which only guards the per-record-Row columnar
        // ingest below). Take it whenever eligible.
        if (batch_fold_eligible_ && batch_vectorisable_(*rb) &&
            rb->schema()->GetFieldIndex(std::string{kRowKindField}) < 0) {
            vectorised_group_fold_(*rb, out);
            return true;
        }
        if (!ws3_columnar_projection_benefit(columnar_needed_.size(), *rb)) {
            return false;  // no projection benefit: the per-record-Row ingest is slower
        }
        // Resolve the needed columns to (name, index, type) once per batch.
        struct Col {
            const std::string* name;
            // Interned once per batch: the row loop below writes this name into a
            // Row per record, and interning there would put a hash and a probe on
            // every column of every record.
            clink::config::InternedName iname;
            int idx;
            std::shared_ptr<arrow::DataType> type;
        };
        std::vector<Col> cols;
        cols.reserve(columnar_needed_.size());
        for (const auto& nm : columnar_needed_) {
            const int idx = rb->schema()->GetFieldIndex(nm);
            if (idx >= 0) {
                cols.push_back(
                    {&nm, clink::config::InternedName{nm}, idx, rb->schema()->field(idx)->type()});
            }
        }
        auto read_row = [&](std::int64_t i) {
            Row row;
            for (const auto& c : cols) {
                row.values[c.iname] = row_columnar_detail::read_cell(c.type, *rb->column(c.idx), i);
            }
            return row;
        };
        Batch<Row> emit_batch;
        emit_batch.reserve(static_cast<std::size_t>(n));

        // WS3 within-batch group-by: when every aggregate is batch-foldable and
        // the batch is insert-only, probe the state map ONCE per distinct group
        // (not once per row) and emit one running-aggregate row per group. The
        // fold reuses update_agg/finalize_agg verbatim (parity by construction);
        // the only observable change is the coarser one-row-per-group-per-batch
        // emission in append mode (signed off; same final state). Changelog mode,
        // any unsafe aggregate, or a batch carrying a retraction take the per-row
        // path unchanged.
        if (batch_fold_eligible_) {
            std::vector<Row> rows;
            rows.reserve(static_cast<std::size_t>(n));
            bool insert_only = true;
            for (std::int64_t i = 0; i < n; ++i) {
                rows.push_back(read_row(i));
                if (has_row_kind(rows.back()) && is_delete_like(row_kind_of(rows.back()))) {
                    insert_only = false;
                }
            }
            if (insert_only) {
                // Group row indices by key in FIRST-SEEN order (stable emit order
                // close to the per-row path's input order).
                clink::FlatMap<std::string, std::size_t, TransparentKeyHash, std::equal_to<>>
                    group_of;
                std::vector<std::vector<std::int64_t>> groups;
                std::vector<std::string> group_keys;
                for (std::int64_t i = 0; i < n; ++i) {
                    const auto key = group_key_scratch_(rows[static_cast<std::size_t>(i)]);
                    auto git = group_of.find(key);
                    if (git == group_of.end()) {
                        group_of.emplace(std::string(key), groups.size());
                        groups.push_back({i});
                        group_keys.emplace_back(key);
                    } else {
                        groups[git->second].push_back(i);
                    }
                }
                for (std::size_t g = 0; g < groups.size(); ++g) {
                    const auto& idxs = groups[g];
                    load_spilled_key_(group_keys[g]);
                    auto sit = state_.find(group_keys[g]);
                    if (sit == state_.end()) {
                        sit = state_
                                  .emplace(group_keys[g],
                                           init_bucket_(rows[static_cast<std::size_t>(idxs[0])]))
                                  .first;
                    }
                    // Fold every row of the group; emit the running aggregate once
                    // (fold_into_ folds the last row and emits).
                    for (std::size_t j = 0; j + 1 < idxs.size(); ++j) {
                        fold_step_(sit->second, rows[static_cast<std::size_t>(idxs[j])]);
                    }
                    fold_into_(
                        sit->second, rows[static_cast<std::size_t>(idxs.back())], emit_batch);
                    mark_dirty_(group_keys[g]);
                }
                if (!emit_batch.empty()) {
                    out.emit_data(std::move(emit_batch));
                }
                return true;
            }
            // A retraction in the batch: fall back to per-row over the built rows.
            for (auto& row : rows) {
                handle_record_inmem_(row, emit_batch);
            }
            if (!emit_batch.empty()) {
                out.emit_data(std::move(emit_batch));
            }
            return true;
        }

        // Per-row path (changelog mode or an unsafe aggregate): unchanged.
        for (std::int64_t i = 0; i < n; ++i) {
            Row row = read_row(i);
            handle_record_inmem_(row, emit_batch);
        }
        if (!emit_batch.empty()) {
            out.emit_data(std::move(emit_batch));
        }
        return true;
    }

    // WS6 Increment 1: is every aggregate foldable column-at-a-time for THIS
    // batch's column types? The set is aggs_vectorisable's, and
    // vectorised_fold_slice folds each aggregate as update_agg does: an integer
    // column summed exactly, a DOUBLE or FLOAT column as a double, a DECIMAL
    // column exactly. batch_fold_eligible_ has already excluded
    // distinct/udaf/retractable.
    bool batch_vectorisable_(const arrow::RecordBatch& rb) const {
        return aggs_vectorisable(aggregates_, rb);
    }

    // WS6 Increment 1: fully-columnar group-by + aggregate fold. No per-record Row
    // is built; group keys come straight from the key columns and each aggregate
    // folds its column directly into the AggState. Parity with the per-row fold is
    // by construction: COUNT(*) = slice size, COUNT(col) = non-null count,
    // SUM/AVG accumulate (double)Value(i) over non-null cells exactly as the row
    // path does for an integer column (which finalises to running_sum). Caller
    // guarantees batch_vectorisable_ AND no __row_kind column (pure append), so
    // emit_group_ is called with input_was_changelog=false.
    void vectorised_group_fold_(const arrow::RecordBatch& rb, Emitter<Row>& out) {
        const std::int64_t n = rb.num_rows();
        std::vector<std::pair<int, std::shared_ptr<arrow::DataType>>> key_cols;
        key_cols.reserve(group_keys_.size());
        for (const auto& k : group_keys_) {
            const int idx = rb.schema()->GetFieldIndex(k);
            key_cols.emplace_back(idx, idx >= 0 ? rb.schema()->field(idx)->type() : nullptr);
        }
        // Group row indices by key in first-seen order (matches the row path).
        clink::FlatMap<std::string, std::size_t> group_of;
        std::vector<std::vector<std::int64_t>> groups;
        std::vector<std::string> group_keys;
        for (std::int64_t i = 0; i < n; ++i) {
            std::string key = columnar_group_key(rb, key_cols, i);
            auto git = group_of.find(key);
            if (git == group_of.end()) {
                group_of.emplace(key, groups.size());
                groups.push_back({i});
                group_keys.push_back(std::move(key));
            } else {
                groups[git->second].push_back(i);
            }
        }
        const std::vector<VecAggCol> agg_cols = resolve_vec_agg_cols(aggregates_, rb);
        Batch<Row> emit_batch;
        emit_batch.reserve(groups.size());
        for (std::size_t g = 0; g < groups.size(); ++g) {
            const auto& idxs = groups[g];
            load_spilled_key_(group_keys[g]);
            auto sit = state_.find(group_keys[g]);
            if (sit == state_.end()) {
                // New group: build the bucket directly from the first index's key
                // cells - no intermediate Row. group_values is byte-identical to
                // init_bucket_ (key column read_cell -> group_key_outputs_ name);
                // group_key_outputs_.size() == group_keys_.size() (ctor invariant).
                AggBucket b;
                b.agg_states.resize(aggregates_.size());
                for (std::size_t k = 0; k < key_cols.size(); ++k) {
                    const int idx = key_cols[k].first;
                    if (idx >= 0) {
                        b.group_values.values[group_key_outputs_[k]] =
                            row_columnar_detail::read_cell(
                                key_cols[k].second, *rb.column(idx), idxs[0]);
                    }
                }
                sit = state_.emplace(group_keys[g], std::move(b)).first;
            }
            vectorised_fold_slice(aggregates_, agg_cols, idxs, sit->second.agg_states);
            emit_group_(sit->second, /*input_was_changelog=*/false, emit_batch);
            mark_dirty_(group_keys[g]);
        }
        if (!emit_batch.empty()) {
            out.emit_data(std::move(emit_batch));
        }
    }

    // Auto-on: finalise the storage decision once the runtime + backend are
    // attached (the runner calls open() before supports_async() and before any
    // process()). Ride the async/disaggregated KeyedState path whenever the
    // bound backend can genuinely defer reads (supports_async_get()), with no
    // manual opt-in; an explicit async_state_ still forces it. On a
    // non-deferring backend (memory/file/changelog) this stays false, so
    // process() keeps the byte-for-byte in-memory path and the runner stays
    // synchronous - existing jobs are unchanged.
    void open() override {
        ttl_.bind_memory_budget(this->runtime() ? this->runtime()->memory_budget() : nullptr);
        memory_.bind(this->runtime() ? this->runtime()->memory_budget() : nullptr);
        effective_async_state_ =
            async_state_ || (this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                             this->runtime()->state_backend()->supports_async_get());
        // Durability for the in-memory path: when a state backend is attached
        // but the KeyedState paths are not active, the buckets are flushed to
        // the "agg" slot at snapshot time (see mark_dirty_/flush_dirty_) and
        // reloaded here after a restore. Same slot + codec as the async
        // paths, so a job can move between storage modes across restarts.
        persist_inmem_ = !effective_async_state_ && this->runtime() != nullptr &&
                         this->runtime()->has_state_backend();
        if (!effective_async_state_)
            entries_.bind(
                this->runtime(),
                "agg.entries",
                agg_bucket_codec(),
                [](const AggBucket& bucket) { return aggregate_bucket_retained_bytes(bucket); },
                spill_dir_);
        if (entries_.enabled() &&
            std::any_of(aggregates_.begin(), aggregates_.end(), split_values_)) {
            values_.bind(
                this->runtime(),
                "agg.values",
                value_count_codec_(),
                [](const ValueCount& value) {
                    return sizeof(value) + value.key.capacity() + 1 + value.value.retained_bytes() -
                           sizeof(value.value);
                },
                spill_dir_,
                /*companion=*/true);
            if (values_.restored() && !entries_.restored())
                throw std::runtime_error(
                    "SQL_SPILL_ERROR: aggregate value format has no entry metadata");
        }
        if (!entries_.enabled() && !effective_async_state_ && memory_.enabled()) {
            if (spill_dir_.empty()) {
                if (const auto* path = std::getenv("CLINK_SQL_SPILL_DIR"))
                    spill_dir_ = path;
            }
            if (!spill_dir_.empty())
                spill_ = std::make_unique<SpillStore>(spill_dir_);
        }
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan([&](const std::string& key, const AggBucket& bucket) {
                if (entries_.enabled()) {
                    if (!entries_.restored()) {
                        AggBucket meta;
                        meta.group_values = bucket.group_values;
                        meta.prior_emitted = bucket.prior_emitted;
                        entries_.append(key, meta);
                        for (std::size_t i = 0; i < bucket.agg_states.size(); ++i) {
                            AggBucket value;
                            value.agg_states.push_back(bucket.agg_states[i]);
                            if (values_.enabled() && split_values_(aggregates_.at(i)))
                                migrate_values_(key, i, value.agg_states.front());
                            entries_.append(key, value);
                        }
                    }
                } else {
                    state_[key] = bucket;
                    account_or_spill_(key);
                }
            });
        }
        // The earlier entry layout still carried each accumulator's whole
        // multiset. Upgrade those cells once, alongside the normal checkpoint.
        if (entries_.restored() && values_.enabled() && !values_.restored()) {
            entries_.groups([&](const auto& key, auto) {
                for (std::size_t i = 0; i < aggregates_.size(); ++i) {
                    if (!split_values_(aggregates_[i]))
                        continue;
                    auto entry = entries_.at(key, i + 1);
                    migrate_values_(key, i, entry.value.agg_states.front());
                    entries_.put(key, i + 1, entry.value);
                }
            });
        }
        // Deadlines are absolute, so a restored group resumes its original
        // expiry rather than getting a fresh full TTL. Without this a job
        // that restarts often would never expire anything.
        restore_ttl_();
        if (entries_.enabled())
            entries_.groups([&](const auto& key, auto) { ttl_.enrol_restored_key(key); });
        // WS3: within-batch group-by is eligible only for append-mode GROUP BY
        // whose every aggregate is batch-foldable (commutative, no per-value
        // memory). Static decision; the per-batch insert-only check is in
        // process_columnar. Changelog mode keeps the per-record netting path.
        batch_fold_eligible_ = !emit_changelog_;
        for (const auto& a : aggregates_) {
            if (!is_batch_foldable(a)) {
                batch_fold_eligible_ = false;
                break;
            }
        }
        // Queryable state: expose the live buckets for external JSON lookup
        // (the serving surface - see queryable_state/). In-memory path only;
        // the closure reads state_ under serving_mu_, which the processing
        // paths hold at batch granularity. The slot address is the exact
        // (deployment role, global subtask, "agg") triple the coordinator routes
        // clients to, and the served value is the FINALISED output row for
        // the key - what a downstream consumer would see - not the raw
        // accumulators. Keys are the operator's composite group-key string
        // (JSON-serialised values joined by \x1f); for the common
        // single-TEXT-key GROUP BY the closure also accepts the bare string
        // and retries it JSON-quoted.
        if (!effective_async_state_ && this->runtime() != nullptr &&
            !this->runtime()->runner_role().empty()) {
            queryable_slot_ = clink::queryable_state::compose_subtask_slot(
                this->runtime()->runner_role(),
                static_cast<std::uint32_t>(this->runtime()->runner_subtask_idx()),
                "agg");
            clink::queryable_state::Registry::global().register_json_slot(
                queryable_slot_, [this](const std::string& key) -> std::optional<std::string> {
                    std::lock_guard lk(serving_mu_);
                    if (entries_.enabled()) {
                        auto result = entry_result_(key);
                        if (!result && key.find('\x1f') == std::string::npos &&
                            group_keys_.size() == 1)
                            result = entry_result_(config::JsonValue{key}.serialize(0));
                        if (!result)
                            return std::nullopt;
                        return config::JsonValue{to_json_object(result->values)}.serialize(0);
                    }
                    auto bucket = lookup_bucket_(key);
                    if (!bucket && key.find('\x1f') == std::string::npos &&
                        (key.empty() || key.front() != '"')) {
                        // UX fallback: a bare string key retried in its
                        // JSON-serialised form (group_key_ stores values as
                        // their JSON literals, so TEXT keys carry quotes).
                        bucket = lookup_bucket_(clink::config::JsonValue{key}.serialize(0));
                    }
                    if (!bucket)
                        return std::nullopt;
                    return serving_row_json_(*bucket);
                });
            // Bounded whole-slot scan: state-as-table. Holds the serving
            // lock for its duration; the route layer clamps the limit.
            clink::queryable_state::Registry::global().register_json_scan(
                queryable_slot_,
                [this](std::size_t limit) -> clink::queryable_state::JsonScanResult {
                    clink::queryable_state::JsonScanResult out;
                    std::lock_guard lk(serving_mu_);
                    if (entries_.enabled()) {
                        entries_.scan_groups([&](const auto& key, auto) {
                            if (out.entries.size() >= limit) {
                                out.truncated = true;
                                return false;
                            }
                            auto result = entry_result_(key);
                            if (result)
                                out.entries.emplace_back(
                                    key,
                                    config::JsonValue{to_json_object(result->values)}.serialize(0));
                            return true;
                        });
                        return out;
                    }
                    if (spilling_) {
                        spill_->scan([&](const std::string& key, const SpillStore::Bytes& bytes) {
                            if (out.entries.size() >= limit) {
                                out.truncated = true;
                                return false;
                            }
                            out.entries.emplace_back(key, serving_row_json_(decode_spill_(bytes)));
                            return true;
                        });
                        return out;
                    }
                    for (const auto& [key, bucket] : state_) {
                        if (out.entries.size() >= limit) {
                            out.truncated = true;
                            break;
                        }
                        out.entries.emplace_back(key, serving_row_json_(bucket));
                    }
                    return out;
                });
        }
    }

    // Unbind the queryable slot before the buckets go away: the registry
    // is process-wide and outlives this operator.
    void close() override {
        if (!queryable_slot_.empty()) {
            clink::queryable_state::Registry::global().unregister_json_slot(queryable_slot_);
            clink::queryable_state::Registry::global().unregister_json_scan(queryable_slot_);
            queryable_slot_.clear();
        }
    }

    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_state_; }

    // The runner's pre-snapshot hook: called on every checkpoint/savepoint
    // barrier BEFORE the backend snapshot is taken, on every runner flavour.
    // Flush the dirty in-memory buckets into KeyedState here so the snapshot
    // captures the aggregate's accumulators.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot = "") override {
        Operator<Row, Row>::snapshot_timers(backend, op_id, slot);
        flush_dirty_();
    }

    // Opt into ASYNC-10 read coalescing: each record's process_async issues one
    // get_async for its group key, so a batch of records reading many distinct
    // groups collapses into ONE get_many_async (and the S3 pool dedups identical
    // objects), cutting remote round-trips on a high-cardinality GROUP BY. Static
    // (no runtime needed); the runner only wraps the CoalescingBackend when the
    // bound backend actually defers reads, so this is a no-op on a non-deferring
    // (memory/file) backend.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    void process_async(const StreamElement<Row>& element,
                       Emitter<Row>& out,
                       AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data()) {
            return;  // the runner routes watermarks/barriers through the controller
        }
        auto kv = keyed_state_();
        for (const auto& rec : element.as_data()) {
            Row row = rec.value();
            std::string key = group_key_(row);
            auto factory =
                [this, kv, row = std::move(row), key, &out]() mutable -> async::Task<void> {
                auto cur = co_await kv.get_async(key);
                AggBucket bucket = cur.has_value() ? std::move(*cur) : init_bucket_(row);
                Batch<Row> b;
                fold_into_(bucket, row, b);
                kv.put(key, bucket);
                if (!b.empty())
                    out.emit_data(std::move(b));
                co_return;
            };
            // Backpressure: at the in-flight cap submit() refuses without
            // consuming the factory; poll() drains completions and we retry.
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();  // flush parked coalesced reads so the cap can free
            }
        }
    }

    std::string name() const override { return "aggregate_row"; }

private:
    // Concatenated group-key values; the KeyedState key and the per-key gate
    // key. The scratch variant is the zero-alloc per-record form for the hot
    // in-memory paths (see WindowRowOp); the async/KeyedState paths keep
    // owned strings.
    std::string_view group_key_scratch_(const Row& row) const {
        key_scratch_.clear();
        for (std::size_t i = 0; i < group_keys_.size(); ++i) {
            if (i > 0)
                key_scratch_ += '\x1f';
            auto vit = row.values.find(group_keys_[i]);
            if (vit != row.values.end() && !vit->second.is_null()) {
                vit->second.serialize_into(key_scratch_);
            }
        }
        return key_scratch_;
    }
    std::string group_key_(const Row& row) const { return std::string(group_key_scratch_(row)); }

    // A fresh bucket: group-key output columns populated, one AggState per aggregate.
    AggBucket init_bucket_(const Row& row) const {
        AggBucket b;
        b.agg_states.resize(aggregates_.size());
        for (std::size_t i = 0; i < group_keys_.size(); ++i) {
            auto v = row.values.find(group_keys_[i]);
            if (v != row.values.end())
                b.group_values.values[group_key_outputs_[i]] = v->second;
        }
        return b;
    }

    // Fold one input row into the bucket and emit the output row(s) into `out`.
    // Retraction-aware INPUT. Input rows tagged delete / update_before
    // subtract; insert / update_after / untagged add.
    //
    // Two emission modes:
    //   - append (emit_changelog_ == false, default): emit ONE row - the new
    //     aggregate snapshot - tagged update_after iff the input was changelog,
    //     else untagged. Byte-identical to the prior behaviour; every existing
    //     append pipeline is unchanged.
    //   - changelog (emit_changelog_ == true): emit a proper changelog of the
    //     group's own value change, regardless of input kind. First emission for
    //     a group is an insert; a later change emits update_before(prior) +
    //     update_after(new); an unchanged value emits nothing. A downstream
    //     retraction-aware join / netting sink nets these to the final relation
    //     (so e.g. a join does not multiply against intermediate updates).
    // WS3: fold one row's contribution into the bucket's aggregate states
    // WITHOUT emitting - the inner loop of fold_into_. The within-batch group-by
    // folds all but the last row of a group with this, then fold_into_ folds the
    // last row and emits the group once.
    void fold_step_(AggBucket& b, const Row& row) const {
        const bool retract = has_row_kind(row) && is_delete_like(row_kind_of(row));
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            if (retract) {
                retract_agg(b.agg_states[i], aggregates_[i], row);
            } else {
                update_agg(b.agg_states[i], aggregates_[i], row);
            }
        }
    }

    // WS3: finalize the bucket and emit. `input_was_changelog` = whether the
    // triggering input row carried a __row_kind tag (uniform across a batch).
    // Append mode emits one snapshot row (tagged update_after iff the input was a
    // changelog row); changelog mode nets update_before/update_after.
    void emit_group_(AggBucket& b, bool input_was_changelog, Batch<Row>& out) const {
        Row result = b.group_values;  // bare aggregate row (no __row_kind yet)
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            result.values[aggregates_[i].output_name] =
                finalize_agg(b.agg_states[i], aggregates_[i]);
        }
        if (!emit_changelog_) {
            if (input_was_changelog) {
                set_row_kind(result, kRowKindUpdateAfter);
            }
            out.push(Record<Row>{std::move(result)});
            return;
        }
        // Changelog mode: retract the prior value (if it changed) then emit the new.
        const bool had_prior = b.prior_emitted.has_value();
        if (had_prior && rows_equal_(*b.prior_emitted, result)) {
            return;  // value unchanged -> no changelog entry
        }
        if (had_prior) {
            Row before = *b.prior_emitted;
            set_row_kind(before, kRowKindUpdateBefore);
            out.push(Record<Row>{std::move(before)});
        }
        b.prior_emitted = result;  // remember the bare row for the next retraction
        set_row_kind(result, had_prior ? kRowKindUpdateAfter : kRowKindInsert);
        out.push(Record<Row>{std::move(result)});
    }

    void fold_into_(AggBucket& b, const Row& row, Batch<Row>& out) const {
        fold_step_(b, row);
        emit_group_(b, has_row_kind(row), out);
    }

    // Deep value equality of two bare aggregate rows (no __row_kind on either),
    // via canonical JSON. JsonObject is an ordered map so the text is stable.
    static bool rows_equal_(const Row& a, const Row& b) {
        return clink::config::JsonValue{clink::sql::to_json_object(a.values)}.serialize(0) ==
               clink::config::JsonValue{clink::sql::to_json_object(b.values)}.serialize(0);
    }

    struct ValueCount {
        std::uint64_t aggregate = 0;
        std::string key;
        config::JsonValue value;
        std::int64_t count = 1;
    };
    static bool split_values_(const AggSpec& spec) { return splits_aggregate_values(spec); }
    static bool ordered_values_(const AggSpec& spec) {
        return is_percentile_fn(spec.fn) || spec.fn == "string_agg";
    }
    static Codec<ValueCount> value_count_codec_() {
        return {.encode =
                    [](const ValueCount& value) {
                        Codec<ValueCount>::Bytes bytes;
                        agg_codec_detail::put_u64(bytes, value.aggregate);
                        agg_codec_detail::put_str(bytes, value.key);
                        agg_codec_detail::put_json(bytes, value.value);
                        agg_codec_detail::put_u64(bytes, static_cast<std::uint64_t>(value.count));
                        return bytes;
                    },
                .decode = [](Codec<ValueCount>::BytesView bytes) -> std::optional<ValueCount> {
                    agg_codec_detail::Reader reader{bytes, 0, true};
                    ValueCount value;
                    value.aggregate = reader.u64();
                    value.key = reader.str();
                    value.value = reader.json();
                    value.count = static_cast<std::int64_t>(reader.u64());
                    if (!reader.ok || value.count <= 0)
                        return std::nullopt;
                    return value;
                }};
    }
    bool value_less_(const ValueCount& a, const ValueCount& b) const {
        if (a.aggregate != b.aggregate)
            return a.aggregate < b.aggregate;
        const auto& fn = aggregates_.at(a.aggregate).fn;
        return fn == "count" || fn == "string_agg" ? a.key < b.key
                                                   : JsonValueLess{}(a.value, b.value);
    }
    void migrate_values_(const std::string& key, std::size_t aggregate, AggState& state) {
        // Cells need no resident index. Percentile and STRING_AGG cells retain
        // relative sort order for streaming finalisation.
        if (aggregates_[aggregate].fn == "count" || aggregates_[aggregate].fn == "string_agg") {
            for (const auto& [value, count] : state.extras_read().value_counts)
                values_.append(key, ValueCount{aggregate, value, {}, count});
            if (state.cold)
                state.cold->value_counts.clear();
        } else if (aggregates_[aggregate].fn == "array_agg") {
            for (const auto& value : state.extras_read().array_values)
                values_.append(key, ValueCount{aggregate, {}, value, 1});
            if (state.cold)
                state.cold->array_values.clear();
        } else if (is_percentile_fn(aggregates_[aggregate].fn)) {
            auto& old = state.extras().percentile_values;
            std::sort(old.begin(), old.end());
            std::optional<ValueCount> pending;
            for (const auto value : old) {
                if (pending && pending->value.as_number() == value) {
                    ++pending->count;
                    continue;
                }
                if (pending)
                    values_.append(key, *pending);
                pending = ValueCount{aggregate, {}, config::JsonValue{value}, 1};
            }
            if (pending)
                values_.append(key, *pending);
            if (state.cold)
                state.cold->percentile_values.clear();
        } else {
            for (const auto& [value, count] : state.extras_read().minmax_counts)
                values_.append(key, ValueCount{aggregate, {}, value, count});
            if (state.cold)
                state.cold->minmax_counts.clear();
        }
    }
    void update_values_(const std::string& key,
                        std::size_t aggregate,
                        const Row& row,
                        bool retract) {
        const auto& spec = aggregates_[aggregate];
        const auto field = row.values.find(spec.input_column);
        if (field == row.values.end() || field->second.is_null())
            return;
        // PERCENTILE ranks a DECIMAL by its value as a double, as the in-memory
        // fold does; a number is kept as it arrived.
        config::JsonValue ranked;
        if (is_percentile_fn(spec.fn) && !field->second.is_number()) {
            const auto number = agg_numeric_double(field->second);
            if (!number)
                return;
            ranked = config::JsonValue{*number};
        }
        const auto& input = ranked.is_null() ? field->second : ranked;
        if (spec.fn == "array_agg") {
            update_array_values_(key, aggregate, input, retract);
            return;
        }
        ValueCount incoming;
        incoming.aggregate = aggregate;
        if (spec.fn == "count" || spec.fn == "string_agg")
            incoming.key = agg_value_key(input, spec);
        else
            incoming.value = input;
        std::uint64_t position = 0;
        bool found = false;
        values_.scan(key, [&](auto, const ValueCount& existing) {
            if (!value_less_(existing, incoming) && !value_less_(incoming, existing)) {
                found = true;
                return false;
            }
            if (ordered_values_(spec) && existing.aggregate == aggregate &&
                value_less_(incoming, existing))
                return false;
            ++position;
            return true;
        });
        if (!found) {
            if (!retract) {
                if (ordered_values_(spec) && position != values_.size(key))
                    values_.insert(key, position, incoming);
                else
                    values_.append(key, incoming);
            }
            return;
        }
        auto entry = values_.at(key, position);
        if (retract && entry.value.count == 1) {
            // Shifting preserves ordered cells even when another aggregate's
            // cells are interleaved in this group.
            values_.erase(key, position);
            return;
        }
        if (!retract && entry.value.count == std::numeric_limits<std::int64_t>::max())
            throw std::runtime_error("SQL_STATE_ERROR: aggregate multiplicity overflow");
        entry.value.count += retract ? -1 : 1;
        values_.put(key, position, entry.value);
    }
    void update_array_values_(const std::string& key,
                              std::size_t aggregate,
                              const config::JsonValue& value,
                              bool retract) {
        if (!retract) {
            values_.append(key, ValueCount{aggregate, {}, value, 1});
            return;
        }
        const auto encoded = value.serialize(0);
        std::uint64_t position = 0;
        bool found = false;
        values_.scan(key, [&](auto, const ValueCount& existing) {
            if (existing.aggregate == aggregate && existing.value.serialize(0) == encoded) {
                found = true;
                return false;
            }
            ++position;
            return true;
        });
        if (found)
            values_.erase(key, position);
    }
    config::JsonValue finalize_values_(const std::string& key, std::size_t aggregate) const {
        const auto& spec = aggregates_[aggregate];
        if (is_percentile_fn(spec.fn))
            return finalize_percentile_values_(key, aggregate);
        if (spec.fn == "string_agg")
            return finalize_string_values_(key, aggregate);
        if (spec.fn == "array_agg")
            return finalize_array_values_(key, aggregate);
        std::int64_t count = 0;
        config::JsonValue result;
        bool have_result = false;
        values_.scan(key, [&](auto, const ValueCount& entry) {
            if (entry.aggregate != aggregate)
                return true;
            if (spec.fn == "count")
                ++count;
            else {
                const bool replace =
                    !have_result || (spec.fn == "min" ? JsonValueLess{}(entry.value, result)
                                                      : JsonValueLess{}(result, entry.value));
                if (replace)
                    result = entry.value;
                have_result = true;
            }
            return true;
        });
        return spec.fn == "count" ? config::JsonValue{count} : result;
    }
    config::JsonValue finalize_percentile_values_(const std::string& key,
                                                  std::size_t aggregate) const {
        std::uint64_t total = 0;
        values_.scan(key, [&](auto, const ValueCount& entry) {
            if (entry.aggregate != aggregate)
                return true;
            const auto multiplicity = static_cast<std::uint64_t>(entry.count);
            if (multiplicity > std::numeric_limits<std::uint64_t>::max() - total)
                throw std::runtime_error("SQL_STATE_ERROR: aggregate multiplicity overflow");
            total += multiplicity;
            return true;
        });
        if (!total)
            return config::JsonValue{};
        const double index = aggregates_[aggregate].percentile * static_cast<double>(total - 1);
        const auto lower = static_cast<std::uint64_t>(std::floor(index));
        const auto upper = static_cast<std::uint64_t>(std::ceil(index));
        double lower_value = 0.0;
        double upper_value = 0.0;
        bool have_lower = false;
        std::uint64_t seen = 0;
        values_.scan(key, [&](auto, const ValueCount& entry) {
            if (entry.aggregate != aggregate)
                return true;
            const auto end = seen + static_cast<std::uint64_t>(entry.count);
            if (!have_lower && lower < end) {
                lower_value = entry.value.as_number();
                have_lower = true;
            }
            if (upper < end) {
                upper_value = entry.value.as_number();
                return false;
            }
            seen = end;
            return true;
        });
        const double weight = index - static_cast<double>(lower);
        return config::JsonValue{lower_value + (upper_value - lower_value) * weight};
    }
    config::JsonValue finalize_string_values_(const std::string& key, std::size_t aggregate) const {
        const auto& spec = aggregates_[aggregate];
        std::string result;
        bool first = true;
        values_.scan(key, [&](auto, const ValueCount& entry) {
            if (entry.aggregate != aggregate)
                return true;
            const auto repetitions = spec.distinct ? std::int64_t{1} : entry.count;
            for (std::int64_t i = 0; i < repetitions; ++i) {
                if (!first)
                    result += spec.separator;
                result += entry.key;
                first = false;
            }
            return true;
        });
        return first ? config::JsonValue{} : config::JsonValue{std::move(result)};
    }
    config::JsonValue finalize_array_values_(const std::string& key, std::size_t aggregate) const {
        const auto& spec = aggregates_[aggregate];
        config::JsonArray result;
        values_.scan(key, [&](auto index, const ValueCount& entry) {
            if (entry.aggregate != aggregate)
                return true;
            if (spec.distinct) {
                const auto encoded = entry.value.serialize(0);
                bool seen = false;
                values_.scan(key, [&](auto prior, const ValueCount& candidate) {
                    if (prior == index)
                        return false;
                    if (candidate.aggregate == aggregate &&
                        candidate.value.serialize(0) == encoded) {
                        seen = true;
                        return false;
                    }
                    return true;
                });
                if (seen)
                    return true;
            }
            result.push_back(entry.value);
            return true;
        });
        return result.empty() ? config::JsonValue{} : config::JsonValue{std::move(result)};
    }

    std::optional<Row> entry_result_(const std::string& key) const {
        if (!entries_.size(key))
            return std::nullopt;
        auto meta = entries_.at(key, 0);
        Row result = meta.value.group_values;
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            if (values_.enabled() && split_values_(aggregates_[i])) {
                result.values[aggregates_[i].output_name] = finalize_values_(key, i);
            } else {
                auto entry = entries_.at(key, i + 1);
                result.values[aggregates_[i].output_name] =
                    finalize_agg(entry.value.agg_states.front(), aggregates_[i]);
            }
        }
        return result;
    }

    void handle_entry_record_(const Row& row, Batch<Row>& out, bool emit = true) {
        const auto key = group_key_(row);
        if (!entries_.size(key)) {
            AggBucket meta;
            for (std::size_t i = 0; i < group_keys_.size(); ++i) {
                const auto field = row.values.find(group_keys_[i]);
                if (field != row.values.end())
                    meta.group_values.values[group_key_outputs_[i]] = field->second;
            }
            entries_.append(key, meta);
            for (std::size_t i = 0; i < aggregates_.size(); ++i) {
                AggBucket entry;
                entry.agg_states.resize(1);
                entries_.append(key, entry);
            }
        }
        const bool retract = has_row_kind(row) && is_delete_like(row_kind_of(row));
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            if (values_.enabled() && split_values_(aggregates_[i])) {
                update_values_(key, i, row, retract);
                continue;
            }
            auto entry = entries_.at(key, i + 1);
            if (retract)
                retract_agg(entry.value.agg_states.front(), aggregates_[i], row);
            else
                update_agg(entry.value.agg_states.front(), aggregates_[i], row);
            entries_.put(key, i + 1, entry.value);
        }
        ttl_.touch(key);
        if (!emit)
            return;
        Row result = *entry_result_(key);
        if (!emit_changelog_) {
            if (has_row_kind(row))
                set_row_kind(result, kRowKindUpdateAfter);
            out.emplace(std::move(result));
            return;
        }
        auto meta = entries_.at(key, 0);
        const bool prior = meta.value.prior_emitted.has_value();
        if (prior && rows_equal_(*meta.value.prior_emitted, result))
            return;
        if (prior) {
            Row before = *meta.value.prior_emitted;
            set_row_kind(before, kRowKindUpdateBefore);
            out.emplace(std::move(before));
        }
        meta.value.prior_emitted = result;
        entries_.put(key, 0, meta.value);
        set_row_kind(result, prior ? kRowKindUpdateAfter : kRowKindInsert);
        out.emplace(std::move(result));
    }

    // In-memory (default) per-record path.
    void handle_record_inmem_(const Row& row, Batch<Row>& out) {
        if (entries_.enabled()) {
            handle_entry_record_(row, out);
            return;
        }

        // Transparent probe with the scratch key (see WindowRowOp).
        const auto key = group_key_scratch_(row);
        if (spilling_)
            load_spilled_key_(std::string(key));
        auto it = state_.find(key);
        if (it == state_.end()) {
            it = state_.emplace(std::string(key), init_bucket_(row)).first;
        }
        fold_into_(it->second, row, out);
        mark_dirty_(it->first);  // the map's owned copy of the scratch key
    }

    // The in-memory buckets are the WORKING SET; durability rides the
    // StateBackend via a write-behind flush at snapshot time. Every mutation
    // site (per-record, WS3 within-batch fold, WS6 vectorised fold) marks its
    // group dirty; snapshot_timers() - the runner's pre-snapshot hook - puts
    // the dirty buckets into the "agg" KeyedState slot so the checkpoint
    // captures them, and open() loads them back after a restore. Without
    // this, the default (non-async) GROUP BY held its accumulators ONLY in
    // operator memory: checkpoints carried no aggregate state, and any
    // restore (failover self-heal, savepoint upgrade, park/resume) silently
    // dropped every pre-checkpoint contribution from the running totals.
    // The serving form of one bucket: the FINALISED output row (group
    // columns + aggregate results) as a JSON document. Caller holds
    // serving_mu_. clink's internal JSON, so a NaN or infinity keeps its value
    // as the tagged form: the queryable-state routes turn it into null for a
    // JSON response and back into the double for an Arrow scan
    // (detail::served_json in queryable_state/server.hpp).
    std::string serving_row_json_(const AggBucket& bucket) const {
        Row result = bucket.group_values;
        for (std::size_t i = 0; i < aggregates_.size(); ++i) {
            result.values[aggregates_[i].output_name] =
                finalize_agg(bucket.agg_states[i], aggregates_[i]);
        }
        return clink::config::JsonValue{clink::sql::to_json_object(result.values)}.serialize(0);
    }

    AggBucket decode_spill_(const SpillStore::Bytes& bytes) const {
        auto bucket = agg_bucket_codec().decode(bytes);
        if (!bucket)
            throw std::runtime_error("SQL_SPILL_ERROR: invalid aggregate bucket");
        return std::move(*bucket);
    }

    std::optional<AggBucket> lookup_bucket_(const std::string& key) const {
        if (spilling_) {
            auto bytes = spill_->get(key);
            if (bytes)
                return decode_spill_(*bytes);
            return std::nullopt;
        }
        const auto it = state_.find(key);
        return it == state_.end() ? std::nullopt : std::optional<AggBucket>{it->second};
    }

    void load_spilled_key_(const std::string& key) {
        if (!spilling_ || state_.contains(key))
            return;
        auto bytes = spill_->get(key);
        if (bytes) {
            state_.emplace(key, decode_spill_(*bytes));
            // A group must fit on its own, including after restore or a limit
            // reduction. Disk storage cannot bound one growing accumulator.
            account_key_(key);
        }
    }

    void account_or_spill_(const std::string& key) {
        try {
            account_key_(key);
        } catch (const MemoryLimitExceeded&) {
            if (!spill_ || spilling_)
                throw;
            // Switch the whole working set to disk. No resident key index or
            // dirty set grows with spilled cardinality; subsequent folds keep
            // just their active group in memory and write it back immediately.
            for (const auto& [stored_key, bucket] : state_)
                spill_->put(stored_key, agg_bucket_codec().encode(bucket));
            decltype(state_){}.swap(state_);
            decltype(dirty_){}.swap(dirty_);
            memory_ = KeyedMemoryAccount{};
            memory_.bind(this->runtime()->memory_budget());
            spilling_ = true;
            load_spilled_key_(key);  // Refuse a single group larger than the budget.
            if (this->runtime())
                this->runtime()->log_info(
                    "SQL GROUP BY switched to local spill after memory pressure");
        }
        if (spilling_) {
            auto it = state_.find(key);
            if (it != state_.end()) {
                spill_->put(key, agg_bucket_codec().encode(it->second));
                state_.erase(it);
                memory_.erase(key);
            }
        }
    }

    void account_key_(const std::string& key) {
        if (!memory_.enabled())
            return;
        const auto it = state_.find(key);
        if (it == state_.end()) {
            memory_.erase(key);
            return;
        }
        memory_.update(key,
                       key.capacity() + 1 + aggregate_bucket_retained_bytes(it->second) +
                           sizeof(std::string) + 6 * sizeof(void*));
    }

    void mark_dirty_(const std::string& key) {
        // Spilling can erase the map node whose key the caller passed.
        const std::string owned_key = spill_ ? key : std::string{};
        const auto& stable_key = spill_ ? owned_key : key;
        account_or_spill_(stable_key);
        if (persist_inmem_ && !spilling_) {
            dirty_.insert(stable_key);
        }
        // Retention is refreshed by DATA touching the group, and this is
        // the one place every write path funnels through. Note it is
        // outside the persist_inmem_ guard: the async/KeyedState path holds
        // its buckets in the backend but still needs deadlines.
        ttl_touch_(stable_key);
    }

    void flush_dirty_() {
        // Deadlines flush even when the buckets do not: the async path
        // keeps its buckets in the backend already, but its deadlines live
        // here and would be lost on a restart without this.
        flush_ttl_dirty_();
        if (entries_.enabled()) {
            std::lock_guard serving_lock(serving_mu_);
            if (values_.enabled())
                values_.snapshot();
            entries_.snapshot();
            if (persist_inmem_) {
                auto legacy = keyed_state_();
                entries_.groups([&](const auto& key, auto) { legacy.erase(key); });
            }
            return;
        }
        if (!persist_inmem_ || (!spilling_ && dirty_.empty())) {
            return;
        }
        // Serving lock: a queryable lookup must not observe buckets while
        // this thread iterates them (same discipline as the fold paths).
        std::lock_guard serving_lock(serving_mu_);
        auto kv = keyed_state_();
        if (spilling_) {
            spill_->scan([&](const std::string& key, const SpillStore::Bytes& bytes) {
                kv.put(key, decode_spill_(bytes));
                return true;
            });
            return;
        }
        for (const auto& key : dirty_) {
            auto it = state_.find(key);
            if (it != state_.end()) {
                kv.put(key, it->second);
            }
        }
        dirty_.clear();
    }

    KeyedState<std::string, AggBucket> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, AggBucket>(
            "agg", clink::string_codec(), agg_bucket_codec());
    }

    // --- state_ttl -------------------------------------------------------
    //
    // Retention for a windowless GROUP BY, which otherwise keeps one
    // accumulator per group for the life of the job. The SQL gate refuses
    // such a query over an unbounded source unless the table declares
    // `state_ttl`; this is where that declaration is enforced. The
    // deadline bookkeeping is shared with the other stateful SQL operators
    // (clink/sql/state_ttl.hpp) so the semantics cannot drift between them.
    //
    // Deadlines persist in their own slot rather than inside AggBucket:
    // additive, so no existing checkpoint's bucket encoding changes, and a
    // job that never sets state_ttl writes nothing extra.
    StateTtlTracker::DeadlineSlot deadline_state_() {
        return this->runtime()->template keyed_state<std::string, std::int64_t>(
            "agg_ttl", clink::string_codec(), clink::int64_codec());
    }

    [[nodiscard]] bool ttl_enabled_() const noexcept { return ttl_.enabled(); }

    void ttl_touch_(const std::string& key) { ttl_.touch(key); }

    // Evict every group whose deadline has passed, from the in-memory map
    // and from both backing slots.
    void ttl_evict_() {
        if (!ttl_.enabled()) {
            return;
        }
        const auto doomed = ttl_.expired();
        if (doomed.empty()) {
            return;
        }
        // Serving lock: a queryable-state lookup must not observe the map
        // mid-erase (the same discipline the fold paths use).
        std::lock_guard serving_lock(serving_mu_);
        const bool have_backend =
            this->runtime() != nullptr && this->runtime()->has_state_backend();
        std::optional<KeyedState<std::string, AggBucket>> agg;
        std::optional<StateTtlTracker::DeadlineSlot> dl;
        if (have_backend) {
            agg.emplace(keyed_state_());
            dl.emplace(deadline_state_());
        }
        for (const auto& key : doomed) {
            if (entries_.enabled())
                entries_.erase_group(key);
            if (values_.enabled())
                values_.erase_group(key);
            if (spilling_)
                spill_->erase(key);
            state_.erase(key);
            memory_.erase(key);
            dirty_.erase(key);
            ttl_.forget(key);
            if (have_backend) {
                agg->erase(key);
                StateTtlTracker::erase_persisted(*dl, key);
            }
        }
    }

    void flush_ttl_dirty_() {
        if (!ttl_.enabled() || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        auto dl = deadline_state_();
        ttl_.flush(dl);
    }

    void restore_ttl_() {
        if (!ttl_.enabled() || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        auto dl = deadline_state_();
        ttl_.restore(dl);
    }

public:
    // Groups evicted by retention so far. Read by the TTL tests and
    // available for metrics reporting.
    [[nodiscard]] std::uint64_t ttl_expired_groups() const noexcept { return ttl_.expired_total(); }
    [[nodiscard]] std::size_t live_group_count() const {
        if (entries_.enabled()) {
            std::size_t count = 0;
            entries_.groups([&](const auto&, auto) { ++count; });
            return count;
        }
        return spilling_ ? spill_->size() : state_.size();
    }

private:
    std::vector<std::string> group_keys_;
    std::vector<AggSpec> aggregates_;
    std::vector<clink::config::InternedName> group_key_outputs_;
    // Retention. Set from the table's `state_ttl` / `state_ttl_domain`
    // options via the physical planner; disabled (and free) when unset.
    StateTtlTracker ttl_;
    std::string spill_dir_;
    std::unique_ptr<SpillStore> spill_;
    bool spilling_ = false;
    PartitionedList<AggBucket> entries_;
    PartitionedList<ValueCount> values_;
    bool async_state_ = false;
    // Effective decision: async_state_ OR the bound backend can defer reads.
    // Seeded from async_state_ in the ctor and finalised in open() once the
    // runtime + backend are attached, so process()/process_async()/
    // supports_async() all agree on one storage choice (no split-brain).
    bool effective_async_state_ = false;
    // Emit a changelog (update_before/update_after) of the group's value change
    // instead of an append snapshot. Opt-in; the planner sets it when this
    // aggregate feeds a retraction-aware consumer (a join / netting sink).
    bool emit_changelog_ = false;
    // WS3: set in open() - true iff append mode and every aggregate is
    // batch-foldable, so process_columnar can probe state once per distinct
    // group per (insert-only) batch instead of once per row.
    bool batch_fold_eligible_ = false;
    // Queryable-state serving: the slot this operator bound (empty = not
    // bound) and the lock external lookups share with the fold paths.
    std::string queryable_slot_;
    mutable std::mutex serving_mu_;
    // Set in open(): the in-memory buckets must be flushed to KeyedState at
    // snapshot time (backend attached, KeyedState paths not active).
    bool persist_inmem_ = false;
    // Group keys mutated since the last flush (write-behind working set).
    std::unordered_set<std::string> dirty_;
    clink::KeyedMemoryAccount memory_;
    clink::FlatMap<std::string, AggBucket, TransparentKeyHash, std::equal_to<>> state_;
    mutable std::string key_scratch_;  // group_key_scratch_'s reused buffer
    // Columns the columnar ingest reads from each input row (group keys, agg
    // inputs, __row_kind); precomputed in the ctor.
    std::vector<std::string> columnar_needed_;
};

enum class EquiJoinKind { Inner, LeftOuter, RightOuter, FullOuter };

// Stream-stream equi-join (Inner / Left / Right / Full outer). Per-side
// state is keyed by the serialised join key. INNER emits matched pairs
// only (plain rows). The outer variants emit a null-padded row for an
// unmatched row on the kept side and RETRACT it (changelog delete) when
// a match later arrives, then emit the paired row. Output columns are
// <alias>_<col> for every column on each side (built from the column
// lists), with the absent side filled with nulls. State is unbounded;
// bound the inputs or add TTL for production.
// (BlackholeRowSink moved to include/clink/sql/blackhole_row_sink.hpp so the nexmark
// register module registers the SAME class rather than shadowing this one with a
// per-record FunctionSink - see that header for what the shadowing cost.)

class EquiJoinRowOp final : public CoOperator<Row, Row, Row> {
public:
    EquiJoinRowOp(std::string left_key_column,
                  std::string right_key_column,
                  std::string left_alias,
                  std::string right_alias,
                  EquiJoinKind kind,
                  std::vector<std::string> left_columns,
                  std::vector<std::string> right_columns,
                  std::vector<RowColumn> output_schema = {},
                  std::int64_t state_ttl_ms = 0,
                  bool ttl_event_time = true)
        : left_key_column_(std::move(left_key_column)),
          right_key_column_(std::move(right_key_column)),
          left_alias_(std::move(left_alias)),
          right_alias_(std::move(right_alias)),
          kind_(kind),
          left_columns_(std::move(left_columns)),
          right_columns_(std::move(right_columns)),
          ttl_(state_ttl_ms, ttl_event_time),
          output_schema_(std::move(output_schema)) {
        // Precompute the joined row's output columns in FlatMap (sorted-key)
        // order, so build_ assembles each output row in ONE sorted pass via
        // from_entries instead of a binary-search-plus-memmove insert per
        // column. The name set is static per operator. Semantics guard: the
        // legacy per-column fill is last-wins on a duplicate output name
        // (right overwrites left) while from_entries is first-wins, so a
        // (planner-anomalous) duplicate disables the fast path.
        for (const auto& c : left_columns_) {
            sorted_out_cols_.push_back(
                {clink::config::InternedName{left_alias_.empty() ? c : left_alias_ + "_" + c},
                 /*from_left=*/true,
                 &c});
        }
        for (const auto& c : right_columns_) {
            sorted_out_cols_.push_back(
                {clink::config::InternedName{right_alias_.empty() ? c : right_alias_ + "_" + c},
                 /*from_left=*/false,
                 &c});
        }
        std::stable_sort(sorted_out_cols_.begin(),
                         sorted_out_cols_.end(),
                         [](const auto& a, const auto& b) { return a.name < b.name; });
        for (std::size_t i = 1; i < sorted_out_cols_.size(); ++i) {
            if (sorted_out_cols_[i - 1].name == sorted_out_cols_[i].name) {
                out_name_collision_ = true;
                break;
            }
        }
        init_columnar_output_();
    }

    // Retention sweep. The watermark is the clock under event time, and its
    // advance is exactly when a key can newly become expired. Evicting here
    // rather than only at checkpoint time means a running join reclaims
    // memory as it goes.
    void on_watermark(Watermark wm, Emitter<Row>& out) override {
        if (ttl_.advance_watermark(wm.timestamp().millis())) {
            ttl_evict_();
            ttl_.report_metrics(this->id());
        }
        CoOperator<Row, Row, Row>::on_watermark(wm, out);
    }

    void process_element1(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        Batch<Row> batch;
        for (const auto& rec : element.as_data())
            handle_(rec.value(), /*is_left=*/true, batch, out);
        emit_joined_(batch, out);
    }
    void process_element2(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        Batch<Row> batch;
        for (const auto& rec : element.as_data())
            handle_(rec.value(), /*is_left=*/false, batch, out);
        emit_joined_(batch, out);
    }

    // Auto-on the async/disaggregated KeyedState path (all join kinds) whenever
    // the bound backend can genuinely defer reads (supports_async_get()), so a
    // join over a disaggregated backend overlaps the opposite-side cold read for
    // one key with progress on others - no manual flag, identical output to the
    // synchronous in-memory path. INNER reads the opposite side and appends its
    // own; the OUTER variants additionally retract a matched row's null padding
    // by mutating the OTHER side's entries (a read-modify-write of both sides,
    // serialised under the per-key gate so it is consistent).
    void open() override {
        ttl_.bind_memory_budget(this->runtime() ? this->runtime()->memory_budget() : nullptr);
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        if (left_entries_.bind(
                this->runtime(), "join.left.entries", entry_codec_(), entry_bytes_)) {
            if (!right_entries_.bind(
                    this->runtime(), "join.right.entries", entry_codec_(), entry_bytes_) ||
                left_entries_.restored() != right_entries_.restored())
                throw std::runtime_error("SQL_SPILL_ERROR: inconsistent join entry format");
            columnar_out_.reset();
            if (this->runtime()->has_state_backend()) {
                if (!left_entries_.restored()) {
                    kv_left_().scan([&](const auto& key, const auto& rows) {
                        for (const auto& row : rows)
                            left_entries_.append(key, row);
                    });
                    kv_right_().scan([&](const auto& key, const auto& rows) {
                        for (const auto& row : rows)
                            right_entries_.append(key, row);
                    });
                }
                auto deadlines = deadline_state_();
                ttl_.restore(deadlines);
            }
            left_entries_.groups([&](const auto& key, auto) { ttl_.enrol_restored_key(key); });
            right_entries_.groups([&](const auto& key, auto) { ttl_.enrol_restored_key(key); });
            return;
        }
        auto budget =
            this->runtime() && !effective_async_ ? this->runtime()->memory_budget() : nullptr;
        auto estimate = [](const std::vector<Entry>& entries) {
            std::size_t bytes = sizeof(entries) + entries.capacity() * sizeof(Entry);
            for (const auto& e : entries)
                bytes += e.row.retained_bytes() - sizeof(Row);
            return bytes;
        };
        left_working_.bind(budget, entry_list_codec(), estimate);
        right_working_.bind(budget, entry_list_codec(), estimate);
        link_working_sets(left_working_, right_working_);

        // The async path emits from inside its coroutines, which do not run
        // through emit_joined_, so a shared output builder would accumulate rows
        // nothing ever flushes. Row-form output only there.
        if (effective_async_) {
            columnar_out_.reset();
        }
        // Sync-path hydrate. The async path reads through KeyedState per
        // record, so the backend IS its state; the sync path works on the
        // in-memory maps and must load what snapshot_timers persisted, or a
        // restore silently loses every buffered row on both sides - the
        // join then misses every match against pre-crash rows (F99: this
        // operator had no snapshot hook at all, so on every non-deferring
        // backend its state was absent from every checkpoint).
        if (!effective_async_ && this->runtime() != nullptr &&
            this->runtime()->has_state_backend()) {
            auto kl = kv_left_();
            kl.scan([&](const std::string& key, const std::vector<Entry>& entries) {
                left_working_.restore(key, entries);
            });
            auto kr = kv_right_();
            kr.scan([&](const std::string& key, const std::vector<Entry>& entries) {
                right_working_.restore(key, entries);
            });
            auto dl = deadline_state_();
            ttl_.restore(dl);
            // A key restored with data but no persisted deadline was
            // pre-clock at snapshot time; re-enrol it so the first
            // post-restore watermark starts its clock instead of leaving it
            // immortal.
            left_working_.scan(
                [&](const auto& key, const auto& entries) { ttl_.enrol_restored_key(key); });
            right_working_.scan(
                [&](const auto& key, const auto& entries) { ttl_.enrol_restored_key(key); });
        }
    }

    // Sync-path persistence, called by the co-op runner at every barrier
    // just before it captures the backend. Writes both maps into the
    // KeyedState slots the async path shares (so the two paths restore each
    // other's state). Empty retracted vectors overwrite previous values;
    // TTL expiry erases working and backend keys immediately. Retention
    // deadlines are persisted alongside the data - the
    // tracker's absolute-deadline contract is only real if the deadlines
    // survive with the entries they belong to.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot) override {
        CoOperator<Row, Row, Row>::snapshot_timers(backend, op_id, slot);
        if (effective_async_ || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        if (left_entries_.enabled()) {
            left_entries_.snapshot();
            right_entries_.snapshot();
            auto left = kv_left_();
            auto right = kv_right_();
            left_entries_.groups([&](const auto& key, auto) { left.erase(key); });
            right_entries_.groups([&](const auto& key, auto) { right.erase(key); });
            auto deadlines = deadline_state_();
            ttl_.flush(deadlines);
            return;
        }
        auto kl = kv_left_();
        left_working_.scan([&](const auto& key, const auto& entries) { kl.put(key, entries); });
        auto kr = kv_right_();
        right_working_.scan([&](const auto& key, const auto& entries) { kr.put(key, entries); });
        auto dl = deadline_state_();
        ttl_.flush(dl);
    }

    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }

    // Each record issues one get_async for its join key (the opposite side's
    // entry list), so a batch of records over many distinct keys collapses into
    // one get_many_async on a disaggregated backend.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    void process_async1(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_async_(rec.value(), /*is_left=*/true, out, aec);
    }
    void process_async2(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_async_(rec.value(), /*is_left=*/false, out, aec);
    }

    std::string name() const override { return "equi_join_row"; }

private:
    struct Entry {
        Row row;
        bool null_emitted = false;  // an outer null-padded row is currently live for this entry
    };

    static std::optional<std::string> key_of_(const Row& row, const std::string& column) {
        auto it = row.values.find(column);
        if (it == row.values.end() || it->second.is_null())
            return std::nullopt;  // NULL key never matches
        return it->second.serialize(0);
    }

    // Zero-alloc variant for the hot sync path: serialises the key into the
    // reused member scratch and returns a view (same bytes as key_of_). The
    // async path keeps the owning key_of_ - its coroutine outlives the call.
    std::optional<std::string_view> key_of_scratch_(const Row& row, const std::string& column) {
        auto it = row.values.find(column);
        if (it == row.values.end() || it->second.is_null())
            return std::nullopt;  // NULL key never matches
        key_scratch_.clear();
        it->second.serialize_into(key_scratch_);
        return std::string_view{key_scratch_};
    }

    bool left_keeps_unmatched_() const {
        return kind_ == EquiJoinKind::LeftOuter || kind_ == EquiJoinKind::FullOuter;
    }
    bool right_keeps_unmatched_() const {
        return kind_ == EquiJoinKind::RightOuter || kind_ == EquiJoinKind::FullOuter;
    }

    // Build a joined Row from the column lists; nulls for the absent side. An
    // EMPTY alias means passthrough: the column name is emitted unchanged rather
    // than prefixed. This is what a nested join uses for its sub-join side,
    // whose columns are already flat ("<alias>_<col>") from the inner join, so
    // they are not double-prefixed. A base-table side keeps its non-empty alias.
    Row build_(const Row* left, const Row* right) const {
        Row out;
        if (!out_name_collision_) {
            // Fast path: emit the pairs in the precomputed sorted order and
            // bulk-adopt them - from_entries takes its one-pass sorted branch,
            // so there is no per-column binary search or tail memmove.
            std::vector<std::pair<clink::config::InternedName, clink::config::JsonValue>> entries;
            entries.reserve(sorted_out_cols_.size());
            for (const auto& oc : sorted_out_cols_) {
                const Row* src = oc.from_left ? left : right;
                clink::config::JsonValue v{nullptr};
                if (src != nullptr) {
                    auto it = src->values.find(*oc.src);
                    if (it != src->values.end())
                        v = it->second;
                }
                entries.emplace_back(oc.name, std::move(v));
            }
            out.values = clink::sql::RowColumns::from_entries(std::move(entries));
            return out;
        }
        auto fill =
            [&](const std::vector<std::string>& cols, const std::string& alias, const Row* src) {
                for (const auto& c : cols) {
                    clink::config::JsonValue v{nullptr};
                    if (src != nullptr) {
                        auto it = src->values.find(c);
                        if (it != src->values.end())
                            v = it->second;
                    }
                    out.values[alias.empty() ? c : alias + "_" + c] = std::move(v);
                }
            };
        fill(left_columns_, left_alias_, left);
        fill(right_columns_, right_alias_, right);
        return out;
    }

    // Emit a joined pair. `kind` (when non-empty) tags the output - used to emit
    // a retraction (delete) of a previously-joined pair when an input row is
    // retracted. Otherwise an OUTER join's pair is tagged insert (so its later
    // null-padding retraction nets) and an INNER pair is left untagged (an
    // implicit insert).
    void emit_pair_(const Row& left,
                    const Row& right,
                    Batch<Row>& batch,
                    std::string_view kind = {}) {
        // Born-columnar output: append the joined cells straight into the typed
        // builders, so no output Row (and no per-column string key) is built at
        // all. Only for a pair that carries no changelog marker - a marker is a
        // Row field the declared output schema does not have a column for, so a
        // marked row cannot ride this carrier (see bail_columnar_to_rows_).
        //
        // A pair with a cell the sidecar would not hand back unchanged (a
        // TIMESTAMP, SMALLINT or DATE number, an ARRAY, MAP or ROW value, which
        // the layout stores as text) takes the same way out: try_append_row
        // appends nothing and the row path takes over from here.
        const bool needs_marker = !kind.empty() || kind_ != EquiJoinKind::Inner;
        if (columnar_out_.has_value() && damper_.active() && !needs_marker) {
            columnar_cells_.clear();
            for (const auto c : columnar_cols_) {
                const auto& oc = sorted_out_cols_[c];
                const Row* src = oc.from_left ? &left : &right;
                columnar_cells_.push_back(row_columnar_detail::field(*src, *oc.src));
            }
            if (columnar_out_->try_append_row(columnar_cells_)) {
                return;
            }
        }
        if (columnar_out_.has_value()) {
            bail_columnar_to_rows_(batch);
        }
        Row r = build_(&left, &right);
        if (!kind.empty()) {
            set_row_kind(r, kind);
        } else if (kind_ != EquiJoinKind::Inner) {
            set_row_kind(r, kRowKindInsert);
        }
        batch.push(Record<Row>{std::move(r)});
    }

    // Canonical content of a row ignoring its __row_kind marker. Used to match a
    // retraction (update_before / delete) against the buffered entry it cancels.
    static std::string bare_row_key_(const Row& row) {
        Row b = row;
        b.values.erase(std::string{kRowKindField});
        return clink::config::JsonValue{clink::sql::to_json_object(b.values)}.serialize(0);
    }
    static bool entries_match_(const Entry& e, const Row& row) {
        return bare_row_key_(e.row) == bare_row_key_(row);
    }
    // Emit / retract a null-padded row for `present` on its own side.
    void emit_outer_(const Row& present,
                     bool present_is_left,
                     std::string_view kind,
                     Batch<Row>& batch) {
        // Always marked, so never columnar: fold any accumulated columnar rows
        // back to row form first so the batch stays in emission order.
        if (columnar_out_.has_value()) {
            bail_columnar_to_rows_(batch);
        }
        Row r = present_is_left ? build_(&present, nullptr) : build_(nullptr, &present);
        set_row_kind(r, kind);
        batch.push(Record<Row>{std::move(r)});
    }

    // Columnar output is planner-enabled for append-only INNER joins, where no
    // emission carries a changelog marker. If a marked row turns up anyway, or a
    // row with a cell the sidecar cannot hold exactly, this converts the rows
    // accumulated columnar so far back into `batch` (in order), drops the
    // columnar carrier for the rest of this operator's life, and lets the caller
    // continue on the row path. Correctness does not depend on the planner being
    // right about the gate - only performance does.
    void bail_columnar_to_rows_(Batch<Row>& batch) {
        clink::detail::columnar_output_bail_counter().fetch_add(1, std::memory_order_relaxed);
        auto rb = columnar_out_->finish();
        columnar_out_.reset();
        if (rb == nullptr) {
            return;
        }
        auto pending = columnar_row_batch(rb);
        for (const auto& rec : pending) {
            batch.push(rec);
        }
    }

    // Emit whatever the input element produced. A columnar builder with rows in
    // it emits first: bail_columnar_to_rows_ guarantees the two carriers are
    // never both non-empty, so this cannot reorder output.
    void emit_joined_(Batch<Row>& batch, Emitter<Row>& out) {
        std::size_t emitted = batch.size();
        if (columnar_out_.has_value() && !columnar_out_->empty()) {
            emitted += columnar_out_->rows();
            if (auto rb = columnar_out_->finish(); rb != nullptr) {
                out.emit_data(columnar_row_batch(rb));
            }
        }
        if (!batch.empty())
            out.emit_data(std::move(batch));
        // Feed the size back so the carrier for the next batch is chosen from what
        // this operator actually emits, not from what the planner hoped.
        if (emitted > 0) {
            damper_.observed(emitted);
        }
    }

    // Resolve the planner-declared output schema against this join's actual
    // output columns. Columnar output is on only when every output column has a
    // declared type and the names do not collide (the collision case has
    // last-wins Row semantics that a fixed column list would not reproduce).
    void init_columnar_output_() {
        if (output_schema_.empty() || out_name_collision_) {
            return;
        }
        std::vector<RowColumn> cols;
        cols.reserve(sorted_out_cols_.size());
        columnar_cols_.reserve(sorted_out_cols_.size());
        columnar_cells_.reserve(sorted_out_cols_.size());
        for (std::size_t i = 0; i < sorted_out_cols_.size(); ++i) {
            const auto& name = sorted_out_cols_[i].name;
            auto it = std::find_if(output_schema_.begin(),
                                   output_schema_.end(),
                                   [&](const RowColumn& c) { return c.name == name; });
            if (it == output_schema_.end()) {
                return;  // planner schema does not describe this output: stay row form
            }
            cols.push_back(*it);
            columnar_cols_.push_back(i);
        }
        columnar_out_.emplace(std::move(cols));
    }

    static std::size_t entry_bytes_(const Entry& entry) {
        return sizeof(entry) + entry.row.retained_bytes() - sizeof(Row);
    }
    static Codec<Entry> entry_codec_() {
        auto codec = entry_list_codec();
        return {.encode = [codec](const Entry& entry) { return codec.encode({entry}); },
                .decode = [codec](Codec<Entry>::BytesView bytes) -> std::optional<Entry> {
                    auto rows = codec.decode(bytes);
                    if (!rows || rows->size() != 1)
                        return std::nullopt;
                    return std::move(rows->front());
                }};
    }
    void handle_entries_(const Row& row, bool is_left, Batch<Row>& batch, Emitter<Row>& out) {
        const auto key = key_of_(row, is_left ? left_key_column_ : right_key_column_);
        const bool this_outer = is_left ? left_keeps_unmatched_() : right_keeps_unmatched_();
        const bool other_outer = is_left ? right_keeps_unmatched_() : left_keeps_unmatched_();
        const bool retract = is_delete_like(row_kind_of(row));
        auto flush = [&] {
            if (batch.size() >= 64) {
                emit_joined_(batch, out);
                batch = Batch<Row>{};
            }
        };
        if (!key) {
            if (this_outer)
                emit_outer_(row, is_left, retract ? kRowKindDelete : kRowKindInsert, batch);
            flush();
            return;
        }
        auto& self = is_left ? left_entries_ : right_entries_;
        auto& other = is_left ? right_entries_ : left_entries_;
        const auto matches = other.size(*key);
        if (retract) {
            std::optional<std::uint64_t> position;
            self.scan(*key, [&](auto index, const Entry& entry) {
                if (!entries_match_(entry, row))
                    return true;
                position = index;
                return false;
            });
            if (!position)
                return;
            auto removed = self.at(*key, *position);
            self.erase(*key, *position);
            if (!matches) {
                if (this_outer && removed.value.null_emitted)
                    emit_outer_(removed.value.row, is_left, kRowKindDelete, batch);
                flush();
                return;
            }
            other.scan(*key, [&](auto, const Entry& entry) {
                if (is_left)
                    emit_pair_(removed.value.row, entry.row, batch, kRowKindDelete);
                else
                    emit_pair_(entry.row, removed.value.row, batch, kRowKindDelete);
                flush();
                return true;
            });
            if (other_outer && !self.size(*key)) {
                for (std::uint64_t index = 0; index < matches; ++index) {
                    auto entry = other.at(*key, index);
                    if (!entry.value.null_emitted) {
                        emit_outer_(entry.value.row, !is_left, kRowKindInsert, batch);
                        entry.value.null_emitted = true;
                        other.put(*key, index, entry.value);
                        flush();
                    }
                }
            }
            flush();
            return;
        }
        self.append(*key, Entry{row, this_outer && !matches});
        ttl_.touch(*key);
        if (!matches) {
            if (this_outer)
                emit_outer_(row, is_left, kRowKindInsert, batch);
            flush();
            return;
        }
        for (std::uint64_t index = 0; index < matches; ++index) {
            auto entry = other.at(*key, index);
            if (other_outer && entry.value.null_emitted) {
                emit_outer_(entry.value.row, !is_left, kRowKindDelete, batch);
                entry.value.null_emitted = false;
                other.put(*key, index, entry.value);
            }
            if (is_left)
                emit_pair_(row, entry.value.row, batch);
            else
                emit_pair_(entry.value.row, row, batch);
            flush();
        }
    }

    void handle_(const Row& row, bool is_left, Batch<Row>& batch, Emitter<Row>& out) {
        if (left_entries_.enabled()) {
            handle_entries_(row, is_left, batch, out);
            return;
        }
        if (!left_working_.enabled()) {
            handle_loaded_(row, is_left, batch);
            return;
        }
        auto key = key_of_(row, is_left ? left_key_column_ : right_key_column_);
        if (!key) {
            handle_loaded_(row, is_left, batch);
            return;
        }
        left_working_.load(*key);
        right_working_.load(*key);
        handle_loaded_(row, is_left, batch);
        left_working_.commit(*key);
        right_working_.commit(*key);
    }

    void handle_loaded_(const Row& row, bool is_left, Batch<Row>& batch) {
        const auto& key_col = is_left ? left_key_column_ : right_key_column_;
        // Scratch key + transparent probes: no per-record key allocation, and
        // the insert path below does one probe instead of three.
        auto key = key_of_scratch_(row, key_col);
        const bool this_outer = is_left ? left_keeps_unmatched_() : right_keeps_unmatched_();
        const bool other_outer = is_left ? right_keeps_unmatched_() : left_keeps_unmatched_();
        const bool retract = is_delete_like(row_kind_of(row));

        if (!key.has_value()) {
            // NULL join key never matches; emit (or, on a retraction, withdraw)
            // a null-padded row if this side is kept. Never stored (can't join).
            if (this_outer)
                emit_outer_(row, is_left, retract ? kRowKindDelete : kRowKindInsert, batch);
            return;
        }
        auto& self = is_left ? left_state_ : right_state_;
        auto& other = is_left ? right_state_ : left_state_;

        if (retract) {
            // Changelog retraction: remove the matching buffered entry and emit a
            // delete of every joined pair it had produced with the opposite side.
            auto sit = self.find(*key);
            if (sit == self.end())
                return;
            auto& vec = sit->second;
            auto eit = std::find_if(
                vec.begin(), vec.end(), [&](const Entry& e) { return entries_match_(e, row); });
            if (eit == vec.end())
                return;  // retract with no matching insert: no-op
            const bool was_null = eit->null_emitted;
            const Row me_row = eit->row;
            vec.erase(eit);
            auto oit = other.find(*key);
            if (oit == other.end() || oit->second.empty()) {
                // Was unmatched; withdraw its outer null-pad if one is live.
                if (this_outer && was_null)
                    emit_outer_(me_row, is_left, kRowKindDelete, batch);
                return;
            }
            for (auto& oe : oit->second) {
                if (is_left)
                    emit_pair_(me_row, oe.row, batch, kRowKindDelete);
                else
                    emit_pair_(oe.row, me_row, batch, kRowKindDelete);
            }
            // Outer: if this side has no more entries for the key, the opposite
            // rows are unmatched again -> re-pad them.
            if (other_outer && vec.empty()) {
                for (auto& oe : oit->second) {
                    if (!oe.null_emitted) {
                        emit_outer_(oe.row, /*present_is_left=*/!is_left, kRowKindInsert, batch);
                        oe.null_emitted = true;
                    }
                }
            }
            return;
        }

        auto sit = self.find(*key);
        if (sit == self.end()) {
            sit = self.emplace(std::string(*key), std::vector<Entry>{}).first;
        }
        sit->second.push_back(Entry{row, false});
        Entry& me = sit->second.back();
        // Retention: a join key is alive while EITHER side keeps receiving
        // rows for it. Touching from both sides is the point - expiring a
        // key whose left side went quiet but whose right side is active
        // would drop matches that are still arriving.
        ttl_.touch(std::string(*key));

        auto oit = other.find(*key);
        if (oit == other.end() || oit->second.empty()) {
            if (this_outer) {
                emit_outer_(row, is_left, kRowKindInsert, batch);
                me.null_emitted = true;
            }
            return;
        }
        for (auto& oe : oit->second) {
            if (other_outer && oe.null_emitted) {
                // The matched other-side row was outer-null-padded; the
                // match means it is no longer unmatched, so retract it.
                emit_outer_(oe.row, /*present_is_left=*/!is_left, kRowKindDelete, batch);
                oe.null_emitted = false;
            }
            if (is_left)
                emit_pair_(row, oe.row, batch);
            else
                emit_pair_(oe.row, row, batch);
        }
    }

    // Async path (mirror of the synchronous handle_), covering INNER and the
    // OUTER variants. One record: read its own side's entry list (append itself),
    // read the opposite side, emit a joined row per match, and - for an outer
    // join - emit/retract null-padded rows. Submitted under gate-key=join-key, so
    // same-key records from EITHER input serialise (the co-op shares one per-key
    // gate): each coroutine has exclusive read-modify-write of both sides' state
    // for its key, so the cross-product and the null-padding retraction stay
    // correct (no concurrent mutation of self[key]/other[key]).
    void handle_async_(Row row, bool is_left, Emitter<Row>& out, AsyncExecutionController& aec) {
        const std::string& key_col = is_left ? left_key_column_ : right_key_column_;
        const bool this_outer = is_left ? left_keeps_unmatched_() : right_keeps_unmatched_();
        const bool other_outer = is_left ? right_keeps_unmatched_() : left_keeps_unmatched_();
        const bool retract = is_delete_like(row_kind_of(row));
        auto key_opt = key_of_(row, key_col);
        if (!key_opt) {
            // NULL join key never matches: emit (or, on a retraction, withdraw) a
            // null-padded row if this side is kept; never stored. No async read.
            if (this_outer) {
                Batch<Row> batch;
                emit_outer_(row, is_left, retract ? kRowKindDelete : kRowKindInsert, batch);
                out.emit_data(std::move(batch));
            }
            return;
        }
        std::string key = std::move(*key_opt);
        auto self = is_left ? kv_left_() : kv_right_();
        auto other = is_left ? kv_right_() : kv_left_();
        auto factory = [this,
                        self,
                        other,
                        row = std::move(row),
                        key,
                        is_left,
                        this_outer,
                        other_outer,
                        retract,
                        &out]() mutable -> async::Task<void> {
            auto self_cur = co_await self.get_async(key);
            std::vector<Entry> self_list =
                self_cur.has_value() ? std::move(*self_cur) : std::vector<Entry>{};

            if (retract) {
                // Changelog retraction: remove the matching buffered entry and
                // emit a delete of every joined pair it produced. Mirror of the
                // synchronous handle_ retract path.
                Batch<Row> batch;
                auto eit = std::find_if(self_list.begin(), self_list.end(), [&](const Entry& e) {
                    return entries_match_(e, row);
                });
                if (eit == self_list.end()) {
                    co_return;  // nothing matching to retract; state unchanged
                }
                const bool was_null = eit->null_emitted;
                const Row me_row = eit->row;
                self_list.erase(eit);
                auto other_cur = co_await other.get_async(key);
                if (!other_cur.has_value() || other_cur->empty()) {
                    if (this_outer && was_null)
                        emit_outer_(me_row, is_left, kRowKindDelete, batch);
                    ttl_.touch(key);
                    self.put(key, self_list);
                    if (!batch.empty())
                        out.emit_data(std::move(batch));
                    co_return;
                }
                std::vector<Entry> other_list = std::move(*other_cur);
                for (auto& oe : other_list) {
                    if (is_left)
                        emit_pair_(me_row, oe.row, batch, kRowKindDelete);
                    else
                        emit_pair_(oe.row, me_row, batch, kRowKindDelete);
                }
                bool other_dirty = false;
                if (other_outer && self_list.empty()) {
                    for (auto& oe : other_list) {
                        if (!oe.null_emitted) {
                            emit_outer_(
                                oe.row, /*present_is_left=*/!is_left, kRowKindInsert, batch);
                            oe.null_emitted = true;
                            other_dirty = true;
                        }
                    }
                }
                self.put(key, self_list);
                if (other_dirty)
                    other.put(key, other_list);
                if (!batch.empty())
                    out.emit_data(std::move(batch));
                co_return;
            }

            // Append this row to its own side so future opposite-side rows match.
            self_list.push_back(Entry{row, false});
            const std::size_t me = self_list.size() - 1;

            auto other_cur = co_await other.get_async(key);
            Batch<Row> batch;
            if (!other_cur.has_value() || other_cur->empty()) {
                // No match yet. If this side is kept, emit its null-padded row
                // and remember it (retracted when a match later arrives).
                if (this_outer) {
                    emit_outer_(row, is_left, kRowKindInsert, batch);
                    self_list[me].null_emitted = true;
                }
                self.put(key, self_list);
                if (!batch.empty()) {
                    out.emit_data(std::move(batch));
                }
                co_return;
            }
            std::vector<Entry> other_list = std::move(*other_cur);
            bool other_dirty = false;
            for (auto& oe : other_list) {
                if (other_outer && oe.null_emitted) {
                    // A match cancels the matched row's live null padding: retract
                    // it and clear the flag (write the other side back below).
                    emit_outer_(oe.row, /*present_is_left=*/!is_left, kRowKindDelete, batch);
                    oe.null_emitted = false;
                    other_dirty = true;
                }
                if (is_left) {
                    emit_pair_(row, oe.row, batch);
                } else {
                    emit_pair_(oe.row, row, batch);
                }
            }
            self.put(key, self_list);
            if (other_dirty) {
                other.put(key, other_list);
            }
            if (!batch.empty()) {
                out.emit_data(std::move(batch));
            }
            co_return;
        };
        while (!aec.submit(key, factory)) {
            // backpressure: flush parked coalesced reads + drain completions, retry
            aec.poll_or_flush();
        }
    }

    // Codec for one join side's per-key entry list (rows + their live-null-padding
    // flag) over the async/disaggregated KeyedState path: a JSON array of
    // {"r": <row object>, "n": <null_emitted>}. INNER never sets "n".
    static clink::Codec<std::vector<Entry>> entry_list_codec() {
        using Bytes = clink::Codec<std::vector<Entry>>::Bytes;
        using BytesView = clink::Codec<std::vector<Entry>>::BytesView;
        // Shared append-body: encode (wrap) and encode_into (direct) serialise
        // the same JSON array; encode_into appends to the caller-cleared buffer,
        // avoiding the per-put Bytes allocation. Byte-identical by construction.
        auto body = [](const std::vector<Entry>& es, Bytes& out) {
            clink::config::JsonArray arr;
            arr.reserve(es.size());
            for (const auto& e : es) {
                clink::config::JsonObject o;
                o["r"] = clink::config::JsonValue{clink::sql::to_json_object(e.row.values)};
                o["n"] = clink::config::JsonValue{e.null_emitted};
                arr.emplace_back(std::move(o));
            }
            const std::string s =
                clink::sql::kind_preserving_json(clink::config::JsonValue{std::move(arr)});
            const auto* p = reinterpret_cast<const std::byte*>(s.data());
            out.insert(out.end(), p, p + s.size());
        };
        return clink::Codec<std::vector<Entry>>{
            .encode = [body](const std::vector<Entry>& es) -> Bytes {
                Bytes out;
                body(es, out);
                return out;
            },
            .decode = [](BytesView b) -> std::optional<std::vector<Entry>> {
                std::string text(reinterpret_cast<const char*>(b.data()), b.size());
                try {
                    auto j = clink::config::parse(text);
                    if (!j.is_array()) {
                        return std::nullopt;
                    }
                    std::vector<Entry> es;
                    es.reserve(j.as_array().size());
                    for (const auto& el : j.as_array()) {
                        if (!el.is_object()) {
                            return std::nullopt;
                        }
                        const auto& o = el.as_object();
                        Entry e;
                        if (auto it = o.find("r"); it != o.end() && it->second.is_object()) {
                            e.row.values =
                                clink::sql::row_columns_from_json(it->second.as_object());
                        }
                        if (auto it = o.find("n"); it != o.end() && it->second.is_bool()) {
                            e.null_emitted = it->second.as_bool();
                        }
                        es.push_back(std::move(e));
                    }
                    return es;
                } catch (...) {
                    return std::nullopt;
                }
            },
            .encode_into = body,
        };
    }

    // --- state_ttl -------------------------------------------------------
    //
    // An unwindowed equi-join retains every row from both inputs so that
    // either side can match a future row from the other, which is exactly
    // the unbounded growth the SQL gate refuses without a declared
    // retention. Eviction drops a key from BOTH sides at once: keeping one
    // side of an expired key would leave a half-join that can never
    // complete but still occupies memory.
    StateTtlTracker::DeadlineSlot deadline_state_() {
        return this->runtime()->template keyed_state<std::string, std::int64_t>(
            "ej_ttl", clink::string_codec(), clink::int64_codec());
    }

    void ttl_evict_() {
        if (!ttl_.enabled()) {
            return;
        }
        const auto doomed = ttl_.expired();
        if (doomed.empty()) {
            return;
        }
        const bool have_backend =
            this->runtime() != nullptr && this->runtime()->has_state_backend();
        std::optional<KeyedState<std::string, std::vector<Entry>>> kl;
        std::optional<KeyedState<std::string, std::vector<Entry>>> kr;
        std::optional<StateTtlTracker::DeadlineSlot> dl;
        if (have_backend) {
            kl.emplace(kv_left_());
            kr.emplace(kv_right_());
            dl.emplace(deadline_state_());
        }
        for (const auto& key : doomed) {
            if (left_entries_.enabled()) {
                left_entries_.erase_group(key);
                right_entries_.erase_group(key);
            }
            left_working_.erase(key);
            right_working_.erase(key);
            ttl_.forget(key);
            if (have_backend) {
                kl->erase(key);
                kr->erase(key);
                StateTtlTracker::erase_persisted(*dl, key);
            }
        }
    }

    KeyedState<std::string, std::vector<Entry>> kv_left_() {
        return this->runtime()->template keyed_state<std::string, std::vector<Entry>>(
            "ejL", clink::string_codec(), entry_list_codec());
    }
    KeyedState<std::string, std::vector<Entry>> kv_right_() {
        return this->runtime()->template keyed_state<std::string, std::vector<Entry>>(
            "ejR", clink::string_codec(), entry_list_codec());
    }

    std::string left_key_column_;
    std::string right_key_column_;
    std::string left_alias_;
    std::string right_alias_;
    EquiJoinKind kind_;
    std::vector<std::string> left_columns_;
    std::vector<std::string> right_columns_;
    // Retention, from the table's `state_ttl` option via the planner.
    StateTtlTracker ttl_;
    // Finalised in open(): INNER + a deferring backend -> the async KeyedState
    // path (process_async{1,2}); otherwise the sync in-memory path below.
    bool effective_async_ = false;
    clink::FlatMap<std::string, std::vector<Entry>, TransparentKeyHash, std::equal_to<>>
        left_state_;
    WorkingSet<decltype(left_state_)> left_working_{left_state_};
    clink::FlatMap<std::string, std::vector<Entry>, TransparentKeyHash, std::equal_to<>>
        right_state_;
    WorkingSet<decltype(right_state_)> right_working_{right_state_};
    PartitionedList<Entry> left_entries_, right_entries_;
    std::string key_scratch_;  // key_of_scratch_'s reused buffer

    // build_'s precomputed output layout (see the constructor).
    struct OutCol {
        // Interned once here, so building an output row per record copies a
        // pointer instead of hashing the name into the intern table.
        clink::config::InternedName name;  // final output column name (alias applied)
        bool from_left;                    // which side supplies the value
        const std::string* src;            // source column name (points into *_columns_)
    };
    std::vector<OutCol> sorted_out_cols_;
    bool out_name_collision_ = false;

    // Born-columnar output (D4): the planner-declared output schema, the typed
    // builder built from it, and the sorted_out_cols_ index each builder column
    // draws from. columnar_out_ empty = row-form output, which is the default and
    // what every join that is not an append-only INNER join keeps.
    std::vector<RowColumn> output_schema_;
    std::optional<RowColumnarOutput> columnar_out_;
    std::vector<std::size_t> columnar_cols_;
    // Scratch for one joined pair's cells, reused across pairs.
    std::vector<const clink::config::JsonValue*> columnar_cells_;
    ColumnarOutputDamper damper_;
};

// Inc 4: semi / anti join over Row - the runtime for IN / NOT IN and
// equality-correlated EXISTS / NOT EXISTS. Output is the LEFT row only
// (a filter), tagged via __row_kind. Inputs are append-only: semi emits
// a left row once its key appears on the right; anti emits a left row
// while its key is absent and retracts it (delete) when the key, or any
// NULL, appears on the right. NOT IN follows the SQL standard - a NULL
// anywhere on the right makes every probe UNKNOWN, so no left row
// qualifies.
class SemiAntiJoinRowOp final : public CoOperator<Row, Row, Row> {
public:
    // null_aware distinguishes the two anti flavors (ignored for semi):
    //  - true  = NOT IN: SQL 3VL poison - a NULL on the right makes every
    //            probe UNKNOWN, and a NULL-component probe never qualifies.
    //  - false = NOT EXISTS: plain anti - NULL keys simply don't match, so a
    //            NULL-component probe IS included and a NULL right is ignored.
    SemiAntiJoinRowOp(std::vector<std::string> left_key_columns,
                      std::vector<std::string> right_key_columns,
                      bool anti,
                      bool null_aware,
                      std::int64_t state_ttl_ms = 0,
                      bool ttl_event_time = true)
        : left_key_columns_(std::move(left_key_columns)),
          right_key_columns_(std::move(right_key_columns)),
          anti_(anti),
          null_aware_(null_aware),
          ttl_(state_ttl_ms, ttl_event_time) {}

    // Retention sweep on watermark advance. A semi/anti join retains every
    // probed key so a later build row can match it, which is the unbounded
    // growth the SQL gate refuses without a declared retention.
    void on_watermark(Watermark wm, Emitter<Row>& out) override {
        if (ttl_.advance_watermark(wm.timestamp().millis())) {
            ttl_evict_();
            ttl_.report_metrics(this->id());
        }
        CoOperator<Row, Row, Row>::on_watermark(wm, out);
    }

    // The PLAIN semi / anti path (IN / EXISTS / NOT EXISTS) is per-key: the
    // left entries and the right presence-count key by the join tuple, so it
    // rides checkpointed KeyedState and, on a deferring backend, the async
    // path. The former in-memory maps were not snapshotted, so a restore
    // replayed or dropped rows. Null-aware NOT IN can spill its exact-key maps,
    // and its cross-key null indexes as individually budgeted spill entries.
    // Both are persisted at checkpoints on this parallelism-1 path.
    void open() override {
        ttl_.bind_memory_budget(this->runtime() ? this->runtime()->memory_budget() : nullptr);
        effective_async_ = !null_aware_ && this->runtime() != nullptr &&
                           this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        auto budget = null_aware_ && this->runtime() ? this->runtime()->memory_budget() : nullptr;
        memory_enabled_ = static_cast<bool>(budget);
        null_probes_working_.bind(budget, null_probe_codec_(), [](const NaProbe& probe) {
            return sizeof(probe) + probe.row.retained_bytes() - sizeof(Row) +
                   masked_bytes_(probe.key) - sizeof(MaskedKey);
        });
        null_rights_working_.bind(budget, masked_codec_(), masked_bytes_);
        if (null_aware_)
            exact_entries_.bind(
                this->runtime(), "saExact.entries", left_entry_list_codec(), [](const auto& rows) {
                    std::size_t bytes = sizeof(rows);
                    for (const auto& entry : rows)
                        bytes += sizeof(entry) + entry.row.retained_bytes();
                    return bytes;
                });
        left_working_.bind(budget, left_entry_list_codec(), [](const auto& entries) {
            std::size_t bytes = sizeof(entries) + entries.capacity() * sizeof(LeftEntry);
            for (const auto& e : entries)
                bytes += e.row.retained_bytes() - sizeof(Row);
            return bytes;
        });
        right_working_.bind(
            budget, int64_codec(), [](std::int64_t) { return sizeof(std::int64_t); });
        link_working_sets(
            left_working_, right_working_, null_probes_working_, null_rights_working_);
        if (null_aware_ && this->runtime() && this->runtime()->has_state_backend()) {
            if (!exact_entries_.restored())
                kv_left_().scan([&](const auto& key, const auto& rows) {
                    if (exact_entries_.enabled()) {
                        for (const auto& row : rows)
                            exact_entries_.append(key, std::vector<LeftEntry>{row});
                    } else
                        left_working_.restore(key, rows);
                });
            kv_right_().scan(
                [&](const auto& key, auto count) { right_working_.restore(key, count); });
            if (auto saved = null_slot_().get(""))
                restore_nulls_(*saved);
            null_probes_slot_().scan([&](const auto& key, const NaProbe& probe) {
                next_probe_ =
                    std::max(next_probe_, static_cast<std::uint64_t>(std::stoull(key)) + 1);
                null_probes_working_.restore(key, probe);
            });
            null_rights_slot_().scan([&](const auto& key, const MaskedKey& mask) {
                next_right_ =
                    std::max(next_right_, static_cast<std::uint64_t>(std::stoull(key)) + 1);
                null_rights_working_.restore(key, mask);
            });
        }

        // Restore retention DEADLINES for both storage paths,
        // and keys persisted with data but no deadline (pre-clock at
        // snapshot time) re-enrolled, or every restored key is immortal
        // until data happens to touch it again.
        if (ttl_.enabled() && this->runtime() != nullptr && this->runtime()->has_state_backend()) {
            auto dl = deadline_state_();
            ttl_.restore(dl);
            auto kl = kv_left_();
            kl.scan([&](const std::string& key, const std::vector<LeftEntry>&) {
                ttl_.enrol_restored_key(key);
            });
        }
        if (exact_entries_.enabled())
            exact_entries_.groups([&](const auto& key, auto) { ttl_.enrol_restored_key(key); });
    }

    // Persist the retention deadlines alongside the per-key data the
    // operator already writes through, at the same barrier the runner
    // captures. Without this the absolute-deadline contract died at every
    // restore.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot) override {
        CoOperator<Row, Row, Row>::snapshot_timers(backend, op_id, slot);
        if (null_aware_ && this->runtime() && this->runtime()->has_state_backend()) {
            auto left = kv_left_();
            auto right = kv_right_();
            if (exact_entries_.enabled()) {
                exact_entries_.snapshot();
                exact_entries_.groups([&](const auto& key, auto) { left.erase(key); });
            } else
                left_working_.scan([&](const auto& key, const auto& rows) { left.put(key, rows); });
            right_working_.scan([&](const auto& key, auto count) { right.put(key, count); });
            auto probes = null_probes_slot_();
            auto rights = null_rights_slot_();
            null_probes_working_.scan(
                [&](const auto& key, const auto& probe) { probes.put(key, probe); });
            null_rights_working_.scan(
                [&](const auto& key, const auto& mask) { rights.put(key, mask); });
            // Upgrade the legacy single-blob representation atomically with
            // the normal backend checkpoint; never write it alongside entries.
            null_slot_().erase("");
        }

        if (!ttl_.enabled() || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        auto dl = deadline_state_();
        ttl_.flush(dl);
    }

    void process_element1(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        Batch<Row> batch;
        entry_output_ = &out;
        if (null_aware_) {
            for (const auto& rec : element.as_data())
                handle_left_(rec.value(), batch);
        } else {
            auto kv_l = kv_left_();
            auto kv_r = kv_right_();
            for (const auto& rec : element.as_data())
                handle_left_keyed_(rec.value(), batch, kv_l, kv_r);
        }
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }
    void process_element2(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        Batch<Row> batch;
        entry_output_ = &out;
        if (null_aware_) {
            for (const auto& rec : element.as_data())
                handle_right_(rec.value(), batch);
        } else {
            auto kv_l = kv_left_();
            auto kv_r = kv_right_();
            for (const auto& rec : element.as_data())
                handle_right_keyed_(rec.value(), batch, kv_l, kv_r);
        }
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }

    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }

    // ASYNC-10 read coalescing: each arrival's process_async issues get_async
    // for its join key on the two slots. No-op on a non-deferring backend.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    void process_async1(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        auto kv_l = kv_left_();
        auto kv_r = kv_right_();
        for (const auto& rec : element.as_data()) {
            Row row = rec.value();
            auto keyopt = key_of_(row, left_key_columns_);
            if (!keyopt.has_value()) {
                // Plain NULL-component probe: semi (IN) never matches (drop);
                // anti (NOT EXISTS) qualifies and can never be retracted. It
                // touches no state, so emit inline.
                if (anti_) {
                    Batch<Row> b;
                    emit_(row, kRowKindInsert, b);
                    out.emit_data(std::move(b));
                }
                continue;
            }
            std::string key = *keyopt;
            auto factory =
                [this, kv_l, kv_r, row = std::move(row), key, &out]() mutable -> async::Task<void> {
                const bool right_present = (co_await kv_r.get_async(key)).value_or(0) > 0;
                LeftEntry e{std::move(row), false};
                Batch<Row> b;
                if (!anti_) {
                    if (right_present) {
                        e.emitted = true;
                        emit_(e.row, kRowKindInsert, b);
                    }
                } else if (!right_present) {
                    e.emitted = true;
                    emit_(e.row, kRowKindInsert, b);
                }
                auto list = (co_await kv_l.get_async(key)).value_or(std::vector<LeftEntry>{});
                list.push_back(std::move(e));
                kv_l.put(key, list);
                if (!b.empty())
                    out.emit_data(std::move(b));
                co_return;
            };
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();
            }
        }
    }
    void process_async2(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        auto kv_l = kv_left_();
        auto kv_r = kv_right_();
        for (const auto& rec : element.as_data()) {
            auto keyopt = key_of_(rec.value(), right_key_columns_);
            if (!keyopt.has_value()) {
                continue;  // plain: a NULL-component right tuple matches nothing
            }
            std::string key = *keyopt;
            auto factory = [this, kv_l, kv_r, key, &out]() mutable -> async::Task<void> {
                const int before = static_cast<int>((co_await kv_r.get_async(key)).value_or(0));
                kv_r.put(key, static_cast<std::int64_t>(before + 1));
                if (before != 0) {
                    co_return;  // key already present; no transition
                }
                auto list = (co_await kv_l.get_async(key)).value_or(std::vector<LeftEntry>{});
                Batch<Row> b;
                bool changed = false;
                for (auto& e : list) {
                    if (!anti_) {
                        if (!e.emitted) {
                            e.emitted = true;
                            emit_(e.row, kRowKindInsert, b);
                            changed = true;
                        }
                    } else if (e.emitted) {
                        e.emitted = false;
                        emit_(e.row, kRowKindDelete, b);
                        changed = true;
                    }
                }
                if (changed) {
                    kv_l.put(key, list);
                }
                if (!b.empty())
                    out.emit_data(std::move(b));
                co_return;
            };
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();
            }
        }
    }

    std::string name() const override { return "semi_join_row"; }

private:
    struct LeftEntry {
        Row row;
        bool emitted = false;
    };

    // #49: per-position key for the null-aware NOT IN path. Each element is
    // the serialized value of one key position, or nullopt when that
    // position is NULL. A NULL position is a WILDCARD in potential_match_
    // (it can equal any value), which is exactly the SQL 3VL row-comparison
    // semantics: (p1..pk) and (t1..tk) "potentially match" iff they agree on
    // every position where BOTH are non-null. The single scalar poison used
    // for single-column NOT IN cannot express this (it records neither the
    // null position nor the tuple's non-null values), so the multi-column
    // path keeps null-bearing tuples and matches them position-wise.
    using MaskedKey = std::vector<std::optional<std::string>>;
    struct NaProbe {
        Row row;
        MaskedKey key;  // has >= 1 nullopt component
        bool emitted = false;
    };

    // Composite key: the serialized tuple of the key columns' values. Any
    // NULL component makes the tuple-equality UNKNOWN (never a definite
    // match), so the whole key is nullopt - a probe with a NULL component
    // never matches (IN) and a right tuple with a NULL component matches
    // nothing (and, for plain anti / NOT EXISTS, is ignored). The null-aware
    // NOT IN path handles a nullopt key via the per-position MaskedKey model
    // below rather than this whole-tuple collapse.
    static std::optional<std::string> key_of_(const Row& row,
                                              const std::vector<std::string>& cols) {
        clink::config::JsonArray arr;
        arr.reserve(cols.size());
        for (const auto& col : cols) {
            auto it = row.values.find(col);
            if (it == row.values.end() || it->second.is_null())
                return std::nullopt;  // NULL component -> UNKNOWN
            arr.push_back(it->second);
        }
        return clink::config::JsonValue{std::move(arr)}.serialize(0);
    }

    void emit_(const Row& row, std::string_view kind, Batch<Row>& batch) {
        Row r = row;
        r.values.erase("__key");  // drop the synthetic routing key
        set_row_kind(r, kind);
        batch.push(Record<Row>{std::move(r)});
        if (exact_entries_.enabled() && entry_output_ && batch.size() >= 64) {
            entry_output_->emit_data(std::move(batch));
            batch = Batch<Row>{};
        }
    }

    void handle_left_(const Row& row, Batch<Row>& batch) {
        if (!memory_enabled_) {
            handle_left_loaded_(row, batch);
            return;
        }
        auto key = key_of_(row, left_key_columns_);
        if (key) {
            if (!exact_entries_.enabled())
                left_working_.load(*key);
            right_working_.load(*key);
        }
        handle_left_loaded_(row, batch);
        if (key) {
            if (!exact_entries_.enabled())
                left_working_.commit(*key);
            right_working_.commit(*key);
        }
    }

    void handle_left_loaded_(const Row& row, Batch<Row>& batch) {
        auto key = key_of_(row, left_key_columns_);
        if (!key.has_value()) {
            // NULL-component probe.
            if (anti_ && !null_aware_) {
                // NOT EXISTS (plain anti): a NULL probe matches nothing, so it
                // qualifies and can never be retracted.
                emit_(row, kRowKindInsert, batch);
                return;
            }
            if (anti_ && null_aware_) {
                // NOT IN (null-aware): per-position 3VL. The probe qualifies
                // iff NO right tuple potentially-matches it. Its NULL positions
                // are wildcards, so any right tuple agreeing on the probe's
                // non-null positions poisons it. Track it for later poisoning.
                MaskedKey pk = masked_key_of_(row, left_key_columns_);
                const bool matched = na_probe_has_right_match_(pk);
                append_null_probe_(NaProbe{row, pk, !matched});
                if (!matched)
                    emit_(row, kRowKindInsert, batch);
            }
            // semi (IN) with a NULL probe: never matches -> not emitted.
            return;
        }
        if (exact_entries_.enabled()) {
            const bool matched = right_count_[*key] > 0;
            LeftEntry entry{
                row,
                anti_ ? !matched && !na_null_right_matches_(masked_key_of_(row, left_key_columns_))
                      : matched};
            exact_entries_.append(*key, std::vector<LeftEntry>{entry});
            ttl_.touch(*key);
            if (entry.emitted)
                emit_(row, kRowKindInsert, batch);
            return;
        }
        auto& entries = left_state_[*key];
        entries.push_back(LeftEntry{row, false});
        ttl_.touch(*key);
        LeftEntry& e = entries.back();
        if (!anti_) {
            if (right_count_[*key] > 0) {  // semi: key present -> matched
                e.emitted = true;
                emit_(e.row, kRowKindInsert, batch);
            }
        } else if (right_count_[*key] == 0) {
            // anti: no exact (no-null) right match. For null-aware NOT IN also
            // require that no null-bearing right tuple poisons this probe (a
            // right tuple agreeing on this probe's positions where both are
            // non-null). For plain anti the null-right check is skipped.
            if (!null_aware_ || !na_null_right_matches_(masked_key_of_(row, left_key_columns_))) {
                e.emitted = true;
                emit_(e.row, kRowKindInsert, batch);
            }
        }
    }

    void handle_right_(const Row& row, Batch<Row>& batch) {
        if (!memory_enabled_) {
            handle_right_loaded_(row, batch);
            return;
        }
        auto key = key_of_(row, right_key_columns_);
        if (key) {
            if (!exact_entries_.enabled())
                left_working_.load(*key);
            right_working_.load(*key);
        }
        handle_right_loaded_(row, batch);
        if (key) {
            if (!exact_entries_.enabled())
                left_working_.commit(*key);
            right_working_.commit(*key);
        }
    }

    void handle_right_loaded_(const Row& row, Batch<Row>& batch) {
        auto key = key_of_(row, right_key_columns_);
        if (!key.has_value()) {
            // NULL-component right tuple. For IN (semi) and plain NOT EXISTS a
            // NULL right contributes no match: ignore it.
            if (!null_aware_)
                return;
            // Null-aware NOT IN: this right tuple poisons exactly the probes
            // that agree with it on its non-null positions (per-position 3VL),
            // not every probe. Record it (deduplicated; multiplicity is
            // irrelevant to the 0-vs-present qualification boundary) and, on a
            // genuinely new distinct tuple, retract the emitted probes it now
            // poisons.
            MaskedKey rk = masked_key_of_(row, right_key_columns_);
            bool is_new = true;
            null_rights_working_.scan([&](const auto&, const auto& existing) {
                if (existing == rk)
                    is_new = false;
            });
            if (is_new) {
                append_null_right_(rk);
                if (anti_)
                    retract_poisoned_(rk, batch);
            }
            return;
        }
        const auto before = right_count_[*key];
        right_count_[*key] = before + 1;
        // A key is alive while EITHER side keeps receiving rows for it.
        ttl_.touch(*key);
        if (before != 0)
            return;  // key already present; no transition (poison already applied)
        // Exact-match transition: emit (semi) / retract (anti) the no-null
        // probes with this exact key.
        visit_exact_key_(*key, [&](LeftEntry& entry) {
            if (!anti_ && !entry.emitted) {
                entry.emitted = true;
                emit_(entry.row, kRowKindInsert, batch);
            } else if (anti_ && entry.emitted) {
                entry.emitted = false;
                emit_(entry.row, kRowKindDelete, batch);
            }
        });
        // Null-aware NOT IN: a no-null right tuple also poisons null-bearing
        // probes that agree on their non-null positions.
        if (anti_ && null_aware_ && next_probe_ != 0) {
            MaskedKey rk = masked_key_of_(row, right_key_columns_);
            visit_null_probes_([&](auto& p) {
                if (p.emitted && potential_match_(p.key, rk)) {
                    p.emitted = false;
                    emit_(p.row, kRowKindDelete, batch);
                }
            });
        }
    }

    // --- #49 per-position NULL-poison helpers (null-aware NOT IN only) ---

    // Build the per-position masked key for a row (nullopt for NULL / missing
    // positions). Unlike key_of_ this never collapses to a single nullopt.
    static MaskedKey masked_key_of_(const Row& row, const std::vector<std::string>& cols) {
        MaskedKey mk;
        mk.reserve(cols.size());
        for (const auto& col : cols) {
            auto it = row.values.find(col);
            if (it == row.values.end() || it->second.is_null())
                mk.push_back(std::nullopt);
            else
                mk.push_back(it->second.serialize(0));
        }
        return mk;
    }

    // Reconstruct a masked key (all positions present) from a right_count_
    // exact key (a serialized JSON array of the no-null component values).
    static MaskedKey masked_key_from_exact_(const std::string& serialized) {
        MaskedKey mk;
        auto v = clink::config::parse(serialized);
        if (v.is_array()) {
            for (const auto& el : v.as_array())
                mk.push_back(el.is_null() ? std::optional<std::string>{}
                                          : std::optional<std::string>{el.serialize(0)});
        }
        return mk;
    }

    // Two tuples potentially-match iff they agree on every position where BOTH
    // are non-null (a NULL position is a wildcard). Equivalent to the SQL
    // row-comparison being not-FALSE (TRUE or UNKNOWN).
    static bool potential_match_(const MaskedKey& a, const MaskedKey& b) {
        const std::size_t n = std::min(a.size(), b.size());
        for (std::size_t i = 0; i < n; ++i) {
            if (a[i].has_value() && b[i].has_value() && *a[i] != *b[i])
                return false;
        }
        return true;
    }

    // Does any recorded null-bearing right tuple potentially-match this probe?
    bool na_null_right_matches_(const MaskedKey& pk) const {
        bool matched = false;
        null_rights_working_.scan([&](const auto&, const auto& rk) {
            if (potential_match_(pk, rk))
                matched = true;
        });
        return matched;
    }

    // Does any right tuple (exact no-null OR null-bearing) potentially-match
    // this (null-bearing) probe? Used for the probe's initial qualification.
    bool na_probe_has_right_match_(const MaskedKey& pk) const {
        bool matched = false;
        right_working_.scan([&](const auto& rkey, auto count) {
            if (!matched && count > 0 && potential_match_(pk, masked_key_from_exact_(rkey)))
                matched = true;
        });
        return matched || na_null_right_matches_(pk);
    }

    // A new null-bearing right tuple arrived: retract every currently-emitted
    // probe (no-null in left_state_ and null-bearing in na_null_probes_) it now
    // poisons. The `emitted` guard makes this idempotent (retract at most once).
    template <class Visitor>
    void visit_exact_key_(const std::string& key, Visitor visitor) {
        if (exact_entries_.enabled()) {
            const auto count = exact_entries_.size(key);
            for (std::uint64_t index = 0; index < count; ++index) {
                auto entry = exact_entries_.at(key, index);
                visitor(entry.value.front());
                exact_entries_.put(key, index, entry.value);
            }
        } else {
            auto found = left_state_.find(key);
            if (found != left_state_.end())
                for (auto& entry : found->second)
                    visitor(entry);
        }
    }

    void retract_poisoned_(const MaskedKey& rk, Batch<Row>& batch) {
        auto poison = [&](LeftEntry& entry) {
            if (entry.emitted &&
                potential_match_(masked_key_of_(entry.row, left_key_columns_), rk)) {
                entry.emitted = false;
                emit_(entry.row, kRowKindDelete, batch);
            }
        };
        if (exact_entries_.enabled())
            exact_entries_.groups([&](const auto& key, auto) { visit_exact_key_(key, poison); });
        else
            left_working_.visit([&](const auto&, auto& entries) {
                for (auto& entry : entries)
                    poison(entry);
            });
        visit_null_probes_([&](auto& p) {
            if (p.emitted && potential_match_(p.key, rk)) {
                p.emitted = false;
                emit_(p.row, kRowKindDelete, batch);
            }
        });
    }

    // --- plain (non-null-aware) keyed-state path: sync twins of the async
    // process_async{1,2}, used when the bound backend cannot defer reads. Both
    // slots key by the join tuple, so left entries and the right presence-count
    // for a key co-locate on the subtask the record routes to. ---
    void handle_left_keyed_(const Row& row,
                            Batch<Row>& batch,
                            KeyedState<std::string, std::vector<LeftEntry>>& kv_l,
                            KeyedState<std::string, std::int64_t>& kv_r) {
        auto key = key_of_(row, left_key_columns_);
        if (!key.has_value()) {
            // Plain NULL-component probe: semi (IN) never matches; anti
            // (NOT EXISTS) qualifies once, never retracted (no state needed).
            if (anti_) {
                emit_(row, kRowKindInsert, batch);
            }
            return;
        }
        const bool right_present = kv_r.get(*key).value_or(0) > 0;
        LeftEntry e{row, false};
        if (!anti_) {
            if (right_present) {
                e.emitted = true;
                emit_(e.row, kRowKindInsert, batch);
            }
        } else if (!right_present) {
            e.emitted = true;
            emit_(e.row, kRowKindInsert, batch);
        }
        // Retention: the probed side's key is alive while data keeps
        // arriving for it. Without this the keyed (non-null-aware) path -
        // the DEFAULT semi join - never tracked anything, so state_ttl was
        // accepted and enforced nothing: the persisted entries grew without
        // bound (found by the semi TTL release probe: tracked=0 at every
        // sweep).
        ttl_.touch(*key);
        auto list = kv_l.get(*key).value_or(std::vector<LeftEntry>{});
        list.push_back(std::move(e));
        kv_l.put(*key, list);
    }

    void handle_right_keyed_(const Row& row,
                             Batch<Row>& batch,
                             KeyedState<std::string, std::vector<LeftEntry>>& kv_l,
                             KeyedState<std::string, std::int64_t>& kv_r) {
        auto key = key_of_(row, right_key_columns_);
        if (!key.has_value()) {
            return;  // plain: a NULL-component right tuple matches nothing
        }
        ttl_.touch(*key);
        const int before = static_cast<int>(kv_r.get(*key).value_or(0));
        kv_r.put(*key, static_cast<std::int64_t>(before + 1));
        if (before != 0) {
            return;  // key already present; no transition
        }
        auto list = kv_l.get(*key).value_or(std::vector<LeftEntry>{});
        bool changed = false;
        for (auto& e : list) {
            if (!anti_) {
                if (!e.emitted) {
                    e.emitted = true;
                    emit_(e.row, kRowKindInsert, batch);
                    changed = true;
                }
            } else if (e.emitted) {
                e.emitted = false;
                emit_(e.row, kRowKindDelete, batch);
                changed = true;
            }
        }
        if (changed) {
            kv_l.put(*key, list);
        }
    }

    // Codec for one key's left-entry list over the async/disaggregated path: a
    // JSON array of {"r": <row object>, "e": <emitted>}.
    static clink::Codec<std::vector<LeftEntry>> left_entry_list_codec() {
        using Bytes = clink::Codec<std::vector<LeftEntry>>::Bytes;
        using BytesView = clink::Codec<std::vector<LeftEntry>>::BytesView;
        auto body = [](const std::vector<LeftEntry>& es, Bytes& out) {
            clink::config::JsonArray arr;
            arr.reserve(es.size());
            for (const auto& e : es) {
                clink::config::JsonObject o;
                o["r"] = clink::config::JsonValue{clink::sql::to_json_object(e.row.values)};
                o["e"] = clink::config::JsonValue{e.emitted};
                arr.emplace_back(std::move(o));
            }
            const std::string s =
                clink::sql::kind_preserving_json(clink::config::JsonValue{std::move(arr)});
            const auto* p = reinterpret_cast<const std::byte*>(s.data());
            out.insert(out.end(), p, p + s.size());
        };
        return clink::Codec<std::vector<LeftEntry>>{
            .encode = [body](const std::vector<LeftEntry>& es) -> Bytes {
                Bytes out;
                body(es, out);
                return out;
            },
            .decode = [](BytesView b) -> std::optional<std::vector<LeftEntry>> {
                std::string text(reinterpret_cast<const char*>(b.data()), b.size());
                try {
                    auto j = clink::config::parse(text);
                    if (!j.is_array()) {
                        return std::nullopt;
                    }
                    std::vector<LeftEntry> es;
                    es.reserve(j.as_array().size());
                    for (const auto& el : j.as_array()) {
                        if (!el.is_object()) {
                            return std::nullopt;
                        }
                        const auto& o = el.as_object();
                        LeftEntry e;
                        if (auto it = o.find("r"); it != o.end() && it->second.is_object()) {
                            e.row.values =
                                clink::sql::row_columns_from_json(it->second.as_object());
                        }
                        if (auto it = o.find("e"); it != o.end() && it->second.is_bool()) {
                            e.emitted = it->second.as_bool();
                        }
                        es.push_back(std::move(e));
                    }
                    return es;
                } catch (...) {
                    return std::nullopt;
                }
            },
            .encode_into = body,
        };
    }

    KeyedState<std::string, std::vector<LeftEntry>> kv_left_() {
        return this->runtime()->template keyed_state<std::string, std::vector<LeftEntry>>(
            "saL", clink::string_codec(), left_entry_list_codec());
    }
    KeyedState<std::string, std::int64_t> kv_right_() {
        return this->runtime()->template keyed_state<std::string, std::int64_t>(
            "saR", clink::string_codec(), clink::int64_codec());
    }

    // Drop an expired key from BOTH the probed entries and the build-side
    // presence count: keeping one without the other would leave a key that
    // reports matches it can no longer justify.
    StateTtlTracker::DeadlineSlot deadline_state_() {
        return this->runtime()->template keyed_state<std::string, std::int64_t>(
            "sj_ttl", clink::string_codec(), clink::int64_codec());
    }

    void ttl_evict_() {
        if (!ttl_.enabled()) {
            return;
        }
        const auto doomed = ttl_.expired();
        if (doomed.empty()) {
            return;
        }
        const bool have_backend =
            this->runtime() != nullptr && this->runtime()->has_state_backend();
        std::optional<KeyedState<std::string, std::vector<LeftEntry>>> kl;
        std::optional<KeyedState<std::string, std::int64_t>> kr;
        std::optional<StateTtlTracker::DeadlineSlot> dl;
        if (have_backend) {
            kl.emplace(kv_left_());
            kr.emplace(kv_right_());
            dl.emplace(deadline_state_());
        }
        for (const auto& key : doomed) {
            if (exact_entries_.enabled())
                exact_entries_.erase_group(key);
            left_working_.erase(key);
            right_working_.erase(key);
            ttl_.forget(key);
            if (have_backend) {
                // The PERSISTED entries too, not only the in-memory maps and
                // the deadline bookkeeping. Erasing just the maps looked
                // expired while leaving the backend copy in place - a
                // restore resurrected every "expired" key, and on a
                // deferring backend (where the per-key state lives remotely)
                // nothing was ever reclaimed at all. Found by the semi-join
                // TTL release probe; the equi join's sweep had this right.
                kl->erase(key);
                kr->erase(key);
                StateTtlTracker::erase_persisted(*dl, key);
            }
        }
    }

    static std::size_t masked_bytes_(const MaskedKey& key) {
        std::size_t bytes = sizeof(key) + key.capacity() * sizeof(std::optional<std::string>);
        for (const auto& value : key)
            if (value)
                bytes += value->capacity() + 1;
        return bytes;
    }
    Codec<MaskedKey> masked_codec_() {
        return {
            .encode =
                [](const MaskedKey& key) {
                    config::JsonArray tuple;
                    for (const auto& value : key)
                        tuple.emplace_back(value ? config::JsonValue{*value} : config::JsonValue{});
                    return string_codec().encode(config::JsonValue{std::move(tuple)}.serialize(0));
                },
            .decode = [](Codec<MaskedKey>::BytesView bytes) -> std::optional<MaskedKey> {
                auto text = string_codec().decode(bytes);
                if (!text)
                    return std::nullopt;
                MaskedKey key;
                auto parsed = config::parse(*text);
                for (const auto& cell : parsed.as_array())
                    key.push_back(cell.is_null() ? std::nullopt
                                                 : std::optional<std::string>{cell.as_string()});
                return key;
            }};
    }
    Codec<NaProbe> null_probe_codec_() {
        auto codec = left_entry_list_codec();
        return {.encode =
                    [codec](const NaProbe& probe) {
                        return codec.encode({LeftEntry{probe.row, probe.emitted}});
                    },
                .decode = [this, codec](Codec<NaProbe>::BytesView bytes) -> std::optional<NaProbe> {
                    auto entries = codec.decode(bytes);
                    if (!entries || entries->size() != 1)
                        return std::nullopt;
                    auto& entry = entries->front();
                    auto mask = masked_key_of_(entry.row, left_key_columns_);
                    return NaProbe{std::move(entry.row), std::move(mask), entry.emitted};
                }};
    }
    template <class Visitor>
    void visit_null_probes_(Visitor visitor) {
        // Preserve arrival order even after spilling; directory enumeration
        // order must not decide the sequence of changelog retractions.
        for (std::uint64_t index = 0; index < next_probe_; ++index) {
            const auto key = std::to_string(index);
            null_probes_working_.load(key);
            visitor(na_null_probes_.at(key));
            null_probes_working_.commit(key);
        }
    }
    void append_null_probe_(NaProbe probe) {
        null_probes_working_.restore(std::to_string(next_probe_++), std::move(probe));
    }
    void append_null_right_(MaskedKey mask) {
        null_rights_working_.restore(std::to_string(next_right_++), std::move(mask));
    }
    KeyedState<std::string, NaProbe> null_probes_slot_() {
        return this->runtime()->template keyed_state<std::string, NaProbe>(
            "saNullProbes", string_codec(), null_probe_codec_());
    }
    KeyedState<std::string, MaskedKey> null_rights_slot_() {
        return this->runtime()->template keyed_state<std::string, MaskedKey>(
            "saNullRights", string_codec(), masked_codec_());
    }
    KeyedState<std::string, std::string> null_slot_() {
        return this->runtime()->template keyed_state<std::string, std::string>(
            "saNull", string_codec(), string_codec());
    }
    void restore_nulls_(const std::string& bytes) {
        auto root = config::parse(bytes);
        for (const auto& value : root.as_object().at("probes").as_array()) {
            Row row;
            row.values = row_columns_from_json(value.as_object().at("row").as_object());
            append_null_probe_({row,
                                masked_key_of_(row, left_key_columns_),
                                value.as_object().at("emitted").as_bool()});
        }
        for (const auto& value : root.as_object().at("rights").as_array()) {
            MaskedKey key;
            for (const auto& cell : value.as_array())
                key.push_back(cell.is_null() ? std::nullopt
                                             : std::optional<std::string>{cell.as_string()});
            append_null_right_(std::move(key));
        }
    }
    bool memory_enabled_{false};

    std::vector<std::string> left_key_columns_;
    std::vector<std::string> right_key_columns_;
    bool anti_;
    bool null_aware_;
    // Retention, from the table's `state_ttl` option via the planner.
    StateTtlTracker ttl_;
    // Finalised in open(): the plain path on a deferring backend -> async
    // process_async{1,2}; otherwise the sync path above.
    bool effective_async_ = false;
    clink::FlatMap<std::string, std::vector<LeftEntry>> left_state_;
    PartitionedList<std::vector<LeftEntry>> exact_entries_;
    Emitter<Row>* entry_output_{nullptr};
    WorkingSet<decltype(left_state_)> left_working_{left_state_};
    clink::FlatMap<std::string, std::int64_t> right_count_;
    WorkingSet<decltype(right_count_)> right_working_{right_count_};
    // #49 null-aware NOT IN only: probes with >= 1 NULL key component (never
    // entered left_state_), and the distinct null-bearing right tuples that
    // poison probes position-wise. Empty unless NULLs actually appear, so the
    // no-null exact-hash path above stays the unchanged fast path.
    //
    // Correctness depends on this operator running at parallelism 1 (the
    // OperatorSpec default the SQL planner leaves in place): a probe and a
    // null-bearing right tuple that potentially-match hash to DIFFERENT
    // row_compute_key partitions (their full tuples differ), so only a single
    // instance sees both. The pre-existing global single-column poison had the
    // same parallelism-1 invariant. Raising semi_join_row parallelism would
    // require broadcasting null-bearing right tuples to every instance.
    std::map<std::string, NaProbe> na_null_probes_;
    WorkingSet<decltype(na_null_probes_)> null_probes_working_{na_null_probes_};
    std::map<std::string, MaskedKey> na_null_rights_;
    WorkingSet<decltype(na_null_rights_)> null_rights_working_{na_null_rights_};
    std::uint64_t next_probe_{0};
    std::uint64_t next_right_{0};
};

// Set operation INTERSECT / EXCEPT (distinct) over two union-compatible
// Row streams. Unlike a semi/anti join, set ops match on the WHOLE row
// by position (not a single column) and treat NULL = NULL, so the key
// is the canonical serialization of the per-side column values in
// order. Output is distinct (each qualifying row at most once).
//   INTERSECT: emit a row once both sides have produced it (insert
//     only - monotonic over append-only inputs).
//   EXCEPT: emit a left row when the right has not produced it, and
//     RETRACT it (changelog delete) when the right later does. Always
//     emits a left-side row so the output carries the left's columns
//     (set-op output takes its names from the left branch).
class SetOpRowOp final : public CoOperator<Row, Row, Row> {
public:
    SetOpRowOp(std::vector<std::string> left_columns,
               std::vector<std::string> right_columns,
               bool is_except,
               bool all,
               std::int64_t state_ttl_ms = 0,
               bool ttl_event_time = true)
        : left_columns_(std::move(left_columns)),
          right_columns_(std::move(right_columns)),
          is_except_(is_except),
          all_(all),
          ttl_(state_ttl_ms, ttl_event_time) {}

    // Retention, on the same deadline tracker the aggregate, both joins and
    // DISTINCT use. Eviction is driven by the index, not by scanning the
    // slot: the scan this replaced released at most its 256-entry budget
    // per watermark while visiting every key, so any arrival rate above
    // that outran it for ever. See DistinctRowOp::on_watermark, where the
    // same defect was measured.
    void on_watermark(Watermark wm, Emitter<Row>& out) override {
        if (ttl_.enabled()) {
            if (ttl_.advance_watermark(wm.timestamp().millis())) {
                ttl_evict_();
                ttl_.report_metrics(this->id());
            }
        }
        CoOperator<Row, Row, Row>::on_watermark(wm, out);
    }

    // Absolute deadlines have to survive a restart, and this operator
    // writes its buckets through on every arrival, so the barrier is the
    // only place the deadline slot needs catching up.
    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot) override {
        CoOperator<Row, Row, Row>::snapshot_timers(backend, op_id, slot);
        if (!ttl_.enabled() || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        auto dl = deadline_state_();
        ttl_.flush(dl);
    }

    // Ride the async/disaggregated KeyedState path whenever the bound backend
    // can genuinely defer reads (supports_async_get()); on a non-deferring
    // backend this stays false and process_element{1,2} drive the synchronous
    // KeyedState get/put. Either way the per-key state is checkpointed - the
    // former in-memory maps were not, so a restore re-emitted or dropped rows.
    void open() override {
        ttl_.bind_memory_budget(this->runtime() ? this->runtime()->memory_budget() : nullptr);
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        if (!ttl_.enabled() || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        auto dl = deadline_state_();
        ttl_.restore(dl);
        // A bucket restored without a persisted deadline was pre-clock at
        // snapshot time; re-enrol it so the first post-restore watermark
        // starts its clock rather than leaving it immortal.
        auto kv = keyed_state_();
        kv.scan([&](const std::string& key, const Bucket&) { ttl_.enrol_restored_key(key); });
    }

    void process_element1(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        Batch<Row> batch;
        auto kv = keyed_state_();
        for (const auto& rec : element.as_data())
            handle_sync_(rec.value(), /*left=*/true, batch, kv);
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }
    void process_element2(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        Batch<Row> batch;
        auto kv = keyed_state_();
        for (const auto& rec : element.as_data())
            handle_sync_(rec.value(), /*left=*/false, batch, kv);
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }

    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }

    // ASYNC-10 read coalescing: each arrival's process_async issues one
    // get_async for its tuple key, so a batch spanning many distinct tuples
    // collapses into one get_many_async. No-op on a non-deferring backend.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    void process_async1(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_async_(rec.value(), /*left=*/true, out, aec);
    }
    void process_async2(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_async_(rec.value(), /*left=*/false, out, aec);
    }

    std::string name() const override { return "set_op_row"; }

private:
    // Per-tuple state bundled into ONE keyed value: both sides' live
    // multiplicities, the currently-emitted multiplicity, and a
    // representative row per side (preferring the left) that backs both the
    // insert and the owed retraction. Both left and right records for the
    // same tuple route to the same key-group, so one slot per key suffices.
    struct Bucket {
        int left_count = 0;
        int right_count = 0;
        int emitted = 0;
        bool has_left_rep = false;
        bool has_right_rep = false;
        Row left_rep;
        Row right_rep;
    };

    static std::string key_of_(const Row& row, const std::vector<std::string>& cols) {
        clink::config::JsonArray arr;
        arr.reserve(cols.size());
        for (const auto& c : cols) {
            auto it = row.values.find(c);
            arr.push_back(it != row.values.end() ? it->second : clink::config::JsonValue{});
        }
        return clink::config::JsonValue{std::move(arr)}.serialize(0);
    }
    static void emit_(const Row& row, std::string_view kind, Batch<Row>& batch) {
        Row r = row;
        r.values.erase("__key");  // drop the synthetic routing key
        set_row_kind(r, kind);
        batch.push(Record<Row>{std::move(r)});
    }

    // Fold one input row into its side of the bucket. INTERSECT wants
    // min(L, R) copies of each key; EXCEPT wants max(L - R, 0); the distinct
    // (set) variants clamp the same formulas to 0/1. Input row-kind is
    // honored: a delete-tagged input decrements its side (correct for
    // changelog inputs); plain sources are all inserts. The representative is
    // seeded on the first insert and kept while the bucket lives so
    // recompute_ can emit the retraction a count dropping to zero owes.
    static void apply_(Bucket& b, const Row& row, bool left) {
        const int delta = is_delete_like(row_kind_of(row)) ? -1 : 1;
        int& count = left ? b.left_count : b.right_count;
        const int newc = count + delta;
        count = newc > 0 ? newc : 0;
        if (delta > 0) {
            if (left && !b.has_left_rep) {
                b.left_rep = row;
                b.has_left_rep = true;
            } else if (!left && !b.has_right_rep) {
                b.right_rep = row;
                b.has_right_rep = true;
            }
        }
    }

    // Recompute the desired multiplicity from the bucket's L/R counts and
    // emit the changelog delta (inserts as it grows, deletes as it shrinks),
    // so the model is identical for the set and multiset cases. Mutates
    // b.emitted.
    void recompute_(Bucket& b, Batch<Row>& batch) const {
        const int L = b.left_count;
        const int R = b.right_count;
        // Multiset: INTERSECT wants min(L,R); EXCEPT wants max(L-R,0).
        // Distinct collapses to presence: INTERSECT iff both sides have the
        // key; EXCEPT iff the left has it and the right does NOT (note this
        // is NOT max(L-R,0)>0, which would wrongly keep a key the right also
        // holds when L>R).
        int want;
        if (all_) {
            want = is_except_ ? std::max(L - R, 0) : std::min(L, R);
        } else {
            want = is_except_ ? (L > 0 && R == 0 ? 1 : 0) : (L > 0 && R > 0 ? 1 : 0);
        }
        int cur = b.emitted;
        if (cur == want)
            return;
        // A representative row exists whenever want > 0 (which requires
        // L > 0). Prefer the left row; fall back to the right.
        const Row* rep = b.has_left_rep ? &b.left_rep : (b.has_right_rep ? &b.right_rep : nullptr);
        if (rep == nullptr)
            return;  // defensive: nothing to emit without a representative
        while (cur < want) {
            emit_(*rep, kRowKindInsert, batch);
            ++cur;
        }
        while (cur > want) {
            emit_(*rep, kRowKindDelete, batch);
            --cur;
        }
        b.emitted = cur;
    }

    // Persist the bucket, or erase it once the key is fully drained (both
    // sides empty and nothing emitted, so nothing is owed) - keeps keyed
    // state bounded. A future insert re-seeds its own representative.
    void store_(KeyedState<std::string, Bucket>& kv, const std::string& key, const Bucket& b) {
        if (b.left_count == 0 && b.right_count == 0 && b.emitted == 0) {
            kv.erase(key);
            if (ttl_.enabled()) {
                auto dl = deadline_state_();
                StateTtlTracker::erase_persisted(dl, key);
                ttl_.forget(key);
            }
        } else {
            kv.put(key, b);
            // Retention runs from the last arrival that touched the tuple,
            // which is what the stamp-on-write it replaced also gave.
            ttl_.touch(key);
        }
    }

    void handle_sync_(const Row& row,
                      bool left,
                      Batch<Row>& batch,
                      KeyedState<std::string, Bucket>& kv) {
        const std::string key = key_of_(row, left ? left_columns_ : right_columns_);
        Bucket b = kv.get(key).value_or(Bucket{});
        apply_(b, row, left);
        recompute_(b, batch);
        store_(kv, key, b);
    }

    void handle_async_(const Row& row,
                       bool left,
                       Emitter<Row>& out,
                       AsyncExecutionController& aec) {
        auto kv = keyed_state_();
        std::string key = key_of_(row, left ? left_columns_ : right_columns_);
        auto factory = [this, kv, row, key, left, &out]() mutable -> async::Task<void> {
            Bucket b = (co_await kv.get_async(key)).value_or(Bucket{});
            Batch<Row> batch;
            apply_(b, row, left);
            recompute_(b, batch);
            store_(kv, key, b);
            if (!batch.empty())
                out.emit_data(std::move(batch));
            co_return;
        };
        while (!aec.submit(key, factory)) {
            // backpressure: flush parked coalesced reads + drain completions, retry
            aec.poll_or_flush();
        }
    }

    // Codec for one tuple's Bucket over the async/disaggregated KeyedState
    // path: a JSON object {"lc","rc","em"} plus the representative rows
    // {"lr","rr"} (present only when seeded).
    static clink::Codec<Bucket> bucket_codec() {
        using Bytes = clink::Codec<Bucket>::Bytes;
        using BytesView = clink::Codec<Bucket>::BytesView;
        auto body = [](const Bucket& b, Bytes& out) {
            clink::config::JsonObject o;
            o["lc"] = clink::config::JsonValue{static_cast<double>(b.left_count)};
            o["rc"] = clink::config::JsonValue{static_cast<double>(b.right_count)};
            o["em"] = clink::config::JsonValue{static_cast<double>(b.emitted)};
            if (b.has_left_rep)
                o["lr"] = clink::config::JsonValue{clink::sql::to_json_object(b.left_rep.values)};
            if (b.has_right_rep)
                o["rr"] = clink::config::JsonValue{clink::sql::to_json_object(b.right_rep.values)};
            const std::string s =
                clink::sql::kind_preserving_json(clink::config::JsonValue{std::move(o)});
            const auto* p = reinterpret_cast<const std::byte*>(s.data());
            out.insert(out.end(), p, p + s.size());
        };
        return clink::Codec<Bucket>{
            .encode = [body](const Bucket& b) -> Bytes {
                Bytes out;
                body(b, out);
                return out;
            },
            .decode = [](BytesView bv) -> std::optional<Bucket> {
                std::string text(reinterpret_cast<const char*>(bv.data()), bv.size());
                try {
                    auto j = clink::config::parse(text);
                    if (!j.is_object())
                        return std::nullopt;
                    const auto& o = j.as_object();
                    Bucket b;
                    auto geti = [&](const char* k) -> int {
                        auto it = o.find(k);
                        return it != o.end() && it->second.is_number()
                                   ? static_cast<int>(it->second.as_number())
                                   : 0;
                    };
                    b.left_count = geti("lc");
                    b.right_count = geti("rc");
                    b.emitted = geti("em");
                    if (auto it = o.find("lr"); it != o.end() && it->second.is_object()) {
                        b.left_rep.values =
                            clink::sql::row_columns_from_json(it->second.as_object());
                        b.has_left_rep = true;
                    }
                    if (auto it = o.find("rr"); it != o.end() && it->second.is_object()) {
                        b.right_rep.values =
                            clink::sql::row_columns_from_json(it->second.as_object());
                        b.has_right_rep = true;
                    }
                    return b;
                } catch (...) {
                    return std::nullopt;
                }
            },
            .encode_into = body,
        };
    }

    // Release every tuple whose deadline has passed, from the bucket slot
    // and from the deadline slot. O(expired), not O(state).
    void ttl_evict_() {
        const auto doomed = ttl_.expired();
        if (doomed.empty() || this->runtime() == nullptr || !this->runtime()->has_state_backend()) {
            return;
        }
        auto kv = keyed_state_();
        auto dl = deadline_state_();
        for (const auto& key : doomed) {
            kv.erase(key);
            StateTtlTracker::erase_persisted(dl, key);
            ttl_.forget(key);
        }
    }

    StateTtlTracker::DeadlineSlot deadline_state_() {
        return this->runtime()->template keyed_state<std::string, std::int64_t>(
            "setop_ttl", clink::string_codec(), clink::int64_codec());
    }

    KeyedState<std::string, Bucket> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, Bucket>(
            "setop", clink::string_codec(), bucket_codec());
    }

    std::vector<std::string> left_columns_;
    std::vector<std::string> right_columns_;
    bool is_except_;
    bool all_;
    // Retention (0 = off) and the clock it runs on, from the table's
    // `state_ttl` / `state_ttl_domain` options via the physical planner.
    StateTtlTracker ttl_;
    // Finalised in open(): a deferring backend -> the async KeyedState path
    // (process_async{1,2}); otherwise the sync path above.
    bool effective_async_ = false;
};

// Main-side rows for an uncorrelated scalar subquery have to wait for the
// scalar side to settle. Keep that retained input inside the execution budget,
// and use one-row spill entries when SQL scratch storage is configured.
class ScalarMainBuffer {
public:
    void open(RuntimeContext* runtime, std::string prefix) {
        memory_ =
            MemoryReservation(runtime ? runtime->memory_budget() : nullptr, MemoryCategory::State);
        entries_.bind(runtime, std::move(prefix), row_json_codec(), [](const Row& row) {
            return row.retained_bytes();
        });
    }

    void push(const Row& row) {
        if (entries_.enabled()) {
            entries_.append("", row);
            return;
        }
        rows_.push_back(row);
        memory_.resize(retained_bytes_());
    }

    template <class Visitor>
    void scan(Visitor visitor) const {
        if (entries_.enabled()) {
            entries_.scan("", [&](auto, const Row& row) {
                visitor(row);
                return true;
            });
            return;
        }
        for (const auto& row : rows_)
            visitor(row);
    }

    void clear() {
        if (entries_.enabled())
            entries_.truncate("", 0);
        std::vector<Row>{}.swap(rows_);
        memory_.resize(0);
    }

    [[nodiscard]] std::size_t output_batch_size() const noexcept {
        return entries_.enabled() ? 1 : 64;
    }

private:
    std::size_t retained_bytes_() const {
        std::size_t bytes = rows_.capacity() * sizeof(Row);
        for (const auto& row : rows_)
            bytes = checked_memory_sum(bytes, row.retained_bytes() - sizeof(Row));
        return bytes;
    }

    std::vector<Row> rows_;
    PartitionedList<Row> entries_;
    MemoryReservation memory_;
};

// Inc 4: uncorrelated scalar-subquery filter. The scalar (right) side is
// a single-value aggregate; main (left) rows are buffered and, at EOS,
// compared against the settled scalar value (v1 semantics: the scalar is
// a moving aggregate, so we compare against its final value rather than
// retracting as it changes). Output is the matching main rows.
class ScalarBroadcastFilterRowOp final : public CoOperator<Row, Row, Row> {
public:
    ScalarBroadcastFilterRowOp(std::string test_column,
                               std::string comparison_op,
                               std::string scalar_column)
        : test_column_(std::move(test_column)),
          comparison_op_(std::move(comparison_op)),
          scalar_column_(std::move(scalar_column)) {}

    void open() override { main_buffer_.open(this->runtime(), "scalar_filter.main"); }

    void process_element1(const StreamElement<Row>& element, Emitter<Row>& /*out*/) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            main_buffer_.push(rec.value());
    }
    void process_element2(const StreamElement<Row>& element, Emitter<Row>& /*out*/) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data()) {
            if (!is_insert_like(row_kind_of(rec.value())))
                continue;
            auto it = rec.value().values.find(scalar_column_);
            if (it != rec.value().values.end() && !it->second.is_null()) {
                scalar_value_ = it->second;
                scalar_set_ = true;
            }
        }
    }
    void flush(Emitter<Row>& out) override {
        if (!scalar_set_) {
            main_buffer_.clear();
            return;  // no scalar value -> comparison is UNKNOWN -> no rows
        }
        Batch<Row> batch;
        main_buffer_.scan([&](const Row& row) {
            auto it = row.values.find(test_column_);
            if (it == row.values.end() || it->second.is_null())
                return;  // NULL test value -> UNKNOWN
            if (compare_(it->second, scalar_value_, comparison_op_)) {
                Row r = row;
                r.values.erase("__key");
                set_row_kind(r, kRowKindInsert);
                batch.push(Record<Row>{std::move(r)});
                if (batch.size() >= main_buffer_.output_batch_size()) {
                    out.emit_data(std::move(batch));
                    batch = Batch<Row>{};
                }
            }
        });
        if (!batch.empty())
            out.emit_data(std::move(batch));
        main_buffer_.clear();
    }
    std::string name() const override { return "scalar_broadcast_filter_row"; }

private:
    static bool compare_(const clink::config::JsonValue& a,
                         const clink::config::JsonValue& b,
                         const std::string& op) {
        // The rule a WHERE against a literal uses: decimals by value, a
        // number against numeric text by value, and operands with no order
        // between them UNKNOWN, which keeps no row under any operator.
        const auto ordered = clink::operators::detail::compare(a, b);
        if (!ordered)
            return false;
        const int cmp = *ordered;
        if (op == "eq")
            return cmp == 0;
        if (op == "ne")
            return cmp != 0;
        if (op == "lt")
            return cmp < 0;
        if (op == "le")
            return cmp <= 0;
        if (op == "gt")
            return cmp > 0;
        if (op == "ge")
            return cmp >= 0;
        return false;
    }

    std::string test_column_;
    std::string comparison_op_;
    std::string scalar_column_;
    ScalarMainBuffer main_buffer_;
    clink::config::JsonValue scalar_value_{nullptr};
    bool scalar_set_ = false;
};

// Scalar subquery in the SELECT list: append the broadcast scalar (right
// side, a single-value aggregate) to every main (left) row as a new column.
// Buffers main rows, caches the latest insert-like scalar value (v1: a moving
// aggregate, so its final value is used), and at EOS emits each main row with
// the column appended. Differs from ScalarBroadcastFilterRowOp in two ways:
// (1) it does NOT drop rows when the scalar is unset - an empty/NULL subquery
// yields a NULL appended column, the main rows still flow; (2) it preserves
// each main row's changelog kind rather than forcing insert, so a changelog
// main stream keeps its delete/update semantics.
class ScalarProjectRowOp final : public CoOperator<Row, Row, Row> {
public:
    ScalarProjectRowOp(std::string output_column, std::string scalar_column)
        : output_column_(std::move(output_column)), scalar_column_(std::move(scalar_column)) {}

    void open() override { main_buffer_.open(this->runtime(), "scalar_project.main"); }

    void process_element1(const StreamElement<Row>& element, Emitter<Row>& /*out*/) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            main_buffer_.push(rec.value());
    }
    void process_element2(const StreamElement<Row>& element, Emitter<Row>& /*out*/) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data()) {
            if (!is_insert_like(row_kind_of(rec.value())))
                continue;  // append-only: track the latest insert-like value
            auto it = rec.value().values.find(scalar_column_);
            scalar_value_ =
                (it != rec.value().values.end()) ? it->second : clink::config::JsonValue{nullptr};
        }
    }
    void flush(Emitter<Row>& out) override {
        Batch<Row> batch;
        main_buffer_.scan([&](const Row& row) {
            Row r = row;
            r.values.erase("__key");
            r.values[output_column_] = scalar_value_;  // NULL if subquery produced nothing
            batch.push(Record<Row>{std::move(r)});     // keep the main row's __row_kind
            if (batch.size() >= main_buffer_.output_batch_size()) {
                out.emit_data(std::move(batch));
                batch = Batch<Row>{};
            }
        });
        if (!batch.empty())
            out.emit_data(std::move(batch));
        main_buffer_.clear();
    }
    std::string name() const override { return "scalar_project_row"; }

private:
    clink::config::InternedName output_column_;
    std::string scalar_column_;
    ScalarMainBuffer main_buffer_;
    clink::config::JsonValue scalar_value_{nullptr};
};

// In-memory upsert sink that maintains the current value
// for each primary key and writes the final state to an NDJSON file
// on EOS (flush()). Atomic via write-tmp-then-rename. State is
// unbounded (one entry per surviving PK); typical use is downstream
// of a bounded-N producer like top_n_per_key_row, which caps the
// live set size by construction.
class FileJsonUpsertSink final : public Sink<Row> {
public:
    FileJsonUpsertSink(std::string path,
                       std::vector<std::string> primary_key,
                       std::map<std::string, int> decimal_scales = {},
                       clink::config::NonFinite non_finite = clink::config::NonFinite::Null)
        : path_(std::move(path)),
          primary_key_(std::move(primary_key)),
          decimal_scales_(std::move(decimal_scales)),
          non_finite_(non_finite) {
        if (primary_key_.empty()) {
            throw std::runtime_error("file_json_upsert_sink: 'primary_key' is required");
        }
    }

    // Durability of the compaction view. This sink materialises nothing until
    // flush() at end-of-stream, so mid-job the WHOLE view lives in state_ - a
    // restore used to lose every row whose last change predated the checkpoint,
    // and the final file silently described only the post-restore suffix of the
    // changelog. (The ledger had this recorded as a duplicate-emission class;
    // reading the flush path showed it is a data-LOSS class, and the record was
    // corrected with the fix.)
    //
    // The persistence is WRITE-THROUGH at on_data (dirty keys coalesced per
    // batch), not barrier-time: the sink runner snapshots the backend BEFORE it
    // delivers the barrier to the sink, so an on_barrier flush would always be
    // one checkpoint stale and a restore would lose the last inter-barrier span.
    // Write-through means the snapshot captures the aligned view by construction
    // - the strict-write model the evicting window already uses. Deletes must
    // reach the backend too, or the row comes back at the NEXT restore.
    //
    // Every backend takes it. A backend that defers reads (remote-read://,
    // forst://...?defer_reads=1) answers the synchronous put, erase and scan
    // this needs, and the sink has no asynchronous path of its own; it used to
    // be left out, so on one the sink kept nothing and a restore lost every row
    // whose last change predated the checkpoint.
    void open() override {
        persist_inmem_ = this->runtime() != nullptr && this->runtime()->has_state_backend();
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan([&](const std::string& key, const Row& row) { state_[key] = row; });
        }
    }

    void on_data(const Batch<Row>& batch) override {
        // Dirty-key coalescing: several changes to one key inside a batch write
        // through once, with the key's final state.
        std::vector<std::string> dirty;
        for (const auto& rec : batch) {
            const auto& row = rec.value();
            auto key = make_key_(row);
            const auto kind = row_kind_of(row);
            // delete erases; update_before is dropped on
            // the floor because the matching update_after will
            // overwrite by PK on the same logical change. insert and
            // update_after both materialise the row.
            if (kind == kRowKindDelete) {
                state_.erase(key);
                if (persist_inmem_) {
                    dirty.push_back(std::move(key));
                }
                continue;
            }
            if (kind == kRowKindUpdateBefore) {
                continue;
            }
            // Strip the __row_kind marker before storing so the final
            // file contains clean rows (the kind isn't part of the
            // logical table).
            Row stored = row;
            stored.values.erase(std::string{kRowKindField});
            if (persist_inmem_) {
                dirty.push_back(key);
            }
            state_[key] = std::move(stored);
        }
        if (persist_inmem_ && !dirty.empty()) {
            auto kv = keyed_state_();
            for (const auto& key : dirty) {
                auto it = state_.find(key);
                if (it != state_.end()) {
                    kv.put(key, it->second);
                } else {
                    kv.erase(key);
                }
            }
        }
    }

    void flush() override {
        if (flushed_)
            return;
        flushed_ = true;
        const std::string tmp_path = path_ + ".tmp";
        {
            std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
            if (!out) {
                throw std::runtime_error("file_json_upsert_sink: cannot open " + tmp_path);
            }
            for (const auto& [_k, row] : state_) {
                Row q = row;  // #56: quantise DECIMAL columns to declared scale + clean render
                requantise_row_decimals(q, decimal_scales_);
                clink::config::JsonValue v{clink::sql::to_json_object(q.values)};
                auto s = clink::config::serialize_output(v, non_finite_);
                out.write(s.data(), static_cast<std::streamsize>(s.size()));
                out.put('\n');
            }
            // A write the stream refused (a full disk) must not be renamed over
            // the previous file as if it were the whole view.
            out.flush();
            if (!out) {
                throw std::runtime_error("file_json_upsert_sink: write to " + tmp_path +
                                         " failed; " + path_ + " keeps its previous contents");
            }
        }
        std::filesystem::rename(tmp_path, path_);
    }

    // Its state is written through to the chain's backend as each record
    // arrives, so a checkpoint holds every record before its barrier only when
    // the snapshot follows this sink's processing of them, which holds while
    // it owns its chain's checkpoint. Dag::add_sink refuses another sink
    // beside it.
    [[nodiscard]] bool gates_checkpoint_ack() const noexcept override { return true; }

    std::string name() const override { return "file_json_upsert_sink"; }

private:
    std::string make_key_(const Row& row) const {
        std::string key;
        for (std::size_t i = 0; i < primary_key_.size(); ++i) {
            if (i > 0)
                key += '\x1f';
            auto it = row.values.find(primary_key_[i]);
            if (it != row.values.end() && !it->second.is_null()) {
                it->second.serialize_into(key);
            }
        }
        return key;
    }

    KeyedState<std::string, Row> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, Row>(
            "upsert", clink::string_codec(), row_json_codec_());
    }

    // Row as its JSON-object text - the encoding whose exact round-trip the
    // top-N and LAST_N restore work gated, byte-stability included.
    static clink::Codec<Row> row_json_codec_() {
        using Bytes = clink::Codec<Row>::Bytes;
        using BytesView = clink::Codec<Row>::BytesView;
        auto body = [](const Row& r, Bytes& o) {
            agg_codec_detail::put_str(
                o, clink::config::JsonValue{clink::sql::to_json_object(r.values)}.serialize(0));
        };
        return clink::Codec<Row>{
            .encode = [body](const Row& r) -> Bytes {
                Bytes o;
                body(r, o);
                return o;
            },
            .decode = [](BytesView buf) -> std::optional<Row> {
                agg_codec_detail::Reader rd{buf, 0, true};
                const std::string text = rd.str();
                if (!rd.ok) {
                    return std::nullopt;
                }
                auto j = clink::config::parse(text);
                Row row;
                if (j.is_object()) {
                    row.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
                }
                return row;
            },
            .encode_into = body,
        };
    }

    std::string path_;
    std::vector<std::string> primary_key_;
    std::map<std::string, int> decimal_scales_;  // #56: column -> declared scale
    clink::config::NonFinite non_finite_;        // json_non_finite: how NaN / Inf are written
    // True when a state backend is attached but not a deferring one; the view is
    // then written through per dirty key and reloaded in open(). Same gate and
    // same stated deferring-backend gap as the operator family.
    bool persist_inmem_ = false;
    clink::FlatMap<std::string, Row> state_;
    bool flushed_{false};
};

// A changelog-netting sink: nets an insert/delete/update_before/update_after
// stream into its final relation by FULL-ROW multiplicity (no primary key
// required), then writes the surviving rows on flush. Used for changelog
// outputs that have no natural key - e.g. the result of a retracting aggregate
// joined to another stream (Nexmark q5). insert / update_after add one
// occurrence of the row; delete / update_before remove one; a row survives
// while its net count stays positive.
class ChangelogNetSink final : public Sink<Row> {
public:
    ChangelogNetSink(std::string path,
                     std::map<std::string, int> decimal_scales = {},
                     clink::config::NonFinite non_finite = clink::config::NonFinite::Null)
        : path_(std::move(path)),
          decimal_scales_(std::move(decimal_scales)),
          non_finite_(non_finite) {}

    void on_data(const Batch<Row>& batch) override {
        std::vector<std::string> dirty;
        for (const auto& rec : batch) {
            const auto& row = rec.value();
            const bool del = is_delete_like(row_kind_of(row));
            Row bare = row;
            bare.values.erase(std::string{kRowKindField});
            const std::string key =
                clink::config::JsonValue{clink::sql::to_json_object(bare.values)}.serialize(0);
            auto& slot = state_[key];
            slot.count += del ? -1 : 1;
            if (slot.count <= 0) {
                state_.erase(key);
            } else {
                slot.row = std::move(bare);
            }
            if (persist_inmem_) {
                dirty.push_back(key);
            }
        }
        if (persist_inmem_ && !dirty.empty()) {
            auto kv = keyed_state_();
            for (const auto& key : dirty) {
                auto it = state_.find(key);
                if (it != state_.end()) {
                    kv.put(key, it->second);
                } else {
                    kv.erase(key);
                }
            }
        }
    }

    // Same write-through durability, gate and rationale as FileJsonUpsertSink
    // above; the netted MULTIPLICITY must survive a restore, not just the row -
    // a count of 2 restored as 1 nets to empty one delete early.
    void open() override {
        persist_inmem_ = this->runtime() != nullptr && this->runtime()->has_state_backend();
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan([&](const std::string& key, const Slot& slot) {
                if (slot.count > 0) {
                    state_[key] = slot;
                }
            });
        }
    }

    void flush() override {
        if (flushed_)
            return;
        flushed_ = true;
        const std::string tmp_path = path_ + ".tmp";
        {
            std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
            if (!out) {
                throw std::runtime_error("changelog_net_sink: cannot open " + tmp_path);
            }
            for (const auto& [_k, slot] : state_) {
                Row q = slot.row;
                requantise_row_decimals(q, decimal_scales_);
                clink::config::JsonValue v{clink::sql::to_json_object(q.values)};
                auto s = clink::config::serialize_output(v, non_finite_);
                out.write(s.data(), static_cast<std::streamsize>(s.size()));
                out.put('\n');
            }
            // A write the stream refused (a full disk) must not be renamed over
            // the previous file as if it were the whole view.
            out.flush();
            if (!out) {
                throw std::runtime_error("changelog_net_sink: write to " + tmp_path + " failed; " +
                                         path_ + " keeps its previous contents");
            }
        }
        std::filesystem::rename(tmp_path, path_);
    }

    // Its state is written through to the chain's backend as each record
    // arrives, so a checkpoint holds every record before its barrier only when
    // the snapshot follows this sink's processing of them, which holds while
    // it owns its chain's checkpoint. Dag::add_sink refuses another sink
    // beside it.
    [[nodiscard]] bool gates_checkpoint_ack() const noexcept override { return true; }

    std::string name() const override { return "changelog_net_sink"; }

private:
    struct Slot {
        Row row;
        std::int64_t count = 0;
    };

    KeyedState<std::string, Slot> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, Slot>(
            "net", clink::string_codec(), slot_codec_());
    }

    static clink::Codec<Slot> slot_codec_() {
        using Bytes = clink::Codec<Slot>::Bytes;
        using BytesView = clink::Codec<Slot>::BytesView;
        auto body = [](const Slot& sl, Bytes& o) {
            agg_codec_detail::put_u64(o, static_cast<std::uint64_t>(sl.count));
            agg_codec_detail::put_str(
                o,
                clink::config::JsonValue{clink::sql::to_json_object(sl.row.values)}.serialize(0));
        };
        return clink::Codec<Slot>{
            .encode = [body](const Slot& sl) -> Bytes {
                Bytes o;
                body(sl, o);
                return o;
            },
            .decode = [](BytesView buf) -> std::optional<Slot> {
                agg_codec_detail::Reader rd{buf, 0, true};
                Slot sl;
                sl.count = static_cast<std::int64_t>(rd.u64());
                const std::string text = rd.str();
                if (!rd.ok) {
                    return std::nullopt;
                }
                auto j = clink::config::parse(text);
                if (j.is_object()) {
                    sl.row.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
                }
                return sl;
            },
            .encode_into = body,
        };
    }

    std::string path_;
    std::map<std::string, int> decimal_scales_;
    clink::config::NonFinite non_finite_;  // json_non_finite: how NaN / Inf are written
    // Same gate and stated deferring-backend gap as FileJsonUpsertSink.
    bool persist_inmem_ = false;
    clink::FlatMap<std::string, Slot> state_;
    bool flushed_{false};
};

// The text a partition value contributes to its file name, before percent-
// encoding: a string verbatim, a NaN or infinity by name ("NaN", "Infinity",
// "-Infinity"), anything else as its JSON text. A name, not JSON, so it is the
// same whichever json_non_finite form the rows inside take.
std::string partition_value_text(const clink::config::JsonValue& v) {
    if (v.is_string()) {
        return v.as_string();
    }
    if (v.is_number() && !std::isfinite(v.as_number())) {
        return std::string{clink::config::non_finite_name(v.as_number())};
    }
    return v.serialize(0);
}

// A partitioning JSON sink: routes each row to a per-partition-key file (one
// file per distinct value of the partition_by column), written on flush. For
// "log to partitioned storage" outputs (Nexmark q10). Buffers per partition and
// writes <base>.<key> files. At parallelism > 1 the factory appends the subtask
// index to <base> so subtasks never collide on the same partition file.
class PartitionedJsonSink final : public Sink<Row> {
public:
    PartitionedJsonSink(std::string base_path,
                        std::string partition_col,
                        std::map<std::string, int> decimal_scales = {},
                        clink::config::NonFinite non_finite = clink::config::NonFinite::Null)
        : base_path_(std::move(base_path)),
          partition_col_(std::move(partition_col)),
          decimal_scales_(std::move(decimal_scales)),
          non_finite_(non_finite) {
        if (partition_col_.empty()) {
            throw std::runtime_error("partition_file_sink: 'partition_by' is required");
        }
    }

    void on_data(const Batch<Row>& batch) override {
        for (const auto& rec : batch) {
            const auto& row = rec.value();
            const std::string key = partition_key_(row);
            Row q = row;
            requantise_row_decimals(q, decimal_scales_);
            const std::string line = clink::config::serialize_output(
                clink::config::JsonValue{clink::sql::to_json_object(q.values)}, non_finite_);
            // Write incrementally to a per-partition file handle (opened once,
            // truncating; kept open until flush) rather than buffering all rows -
            // so memory stays bounded by the number of distinct partitions. A
            // restored run appends instead: its sources replay only what follows
            // the restore point, so truncating would lose the rows before it
            // (at-least-once, as FileSink).
            auto [it, inserted] = files_.try_emplace(key);
            if (inserted) {
                const std::string path = base_path_ + "." + key;
                if (restored_()) {
                    clink::detail::drop_torn_tail(path);  // a kill's partial last line
                }
                it->second.open(path,
                                std::ios::binary | (restored_() ? std::ios::app : std::ios::trunc));
                if (!it->second) {
                    throw std::runtime_error("partition_file_sink: cannot open " + path);
                }
            }
            it->second.write(line.data(), static_cast<std::streamsize>(line.size()));
            it->second.put('\n');
            if (!it->second) {
                throw std::runtime_error("partition_file_sink: write to " + base_path_ + "." + key +
                                         " failed");
            }
        }
    }

    // A restored run keeps every partition file and appends, so no line before
    // the barrier may still be in a stream's buffer when the checkpoint is
    // acknowledged, which follows this hook only while the sink owns its
    // chain's checkpoint. Dag::add_sink refuses another sink beside it.
    void on_barrier(CheckpointBarrier /*b*/) override { flush_files_(/*close=*/false); }
    [[nodiscard]] bool gates_checkpoint_ack() const noexcept override { return true; }

    void flush() override {
        flush_files_(/*close=*/true);
        files_.clear();
    }

    std::string name() const override { return "partition_file_sink"; }

private:
    [[nodiscard]] bool restored_() const {
        return this->runtime() != nullptr && this->runtime()->restore_from_checkpoint_id() > 0;
    }
    void flush_files_(bool close) {
        for (auto& [key, f] : files_) {
            f.flush();
            if (!f) {
                throw std::runtime_error("partition_file_sink: flush to " + base_path_ + "." + key +
                                         " failed");
            }
            if (close) {
                f.close();
            }
        }
    }
    // Map a partition value to a collision-free, path-safe filename component:
    // percent-encode every byte outside [A-Za-z0-9_-] (so '/' -> %2F can't escape
    // the base dir, '.' -> %2E avoids '.'/'..', and the encoding is reversible so
    // distinct values never share a file). NULL and empty map to sentinels that
    // no real value can encode to (a '%' is always followed by two hex digits).
    std::string partition_key_(const Row& row) const {
        auto it = row.values.find(partition_col_);
        if (it == row.values.end() || it->second.is_null()) {
            return "%null";
        }
        const std::string raw = partition_value_text(it->second);
        if (raw.empty()) {
            return "%empty";
        }
        static const char* kHex = "0123456789ABCDEF";
        std::string key;
        key.reserve(raw.size());
        for (unsigned char c : raw) {
            const bool safe = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                              (c >= '0' && c <= '9') || c == '_' || c == '-';
            if (safe) {
                key.push_back(static_cast<char>(c));
            } else {
                key.push_back('%');
                key.push_back(kHex[c >> 4]);
                key.push_back(kHex[c & 0xF]);
            }
        }
        return key;
    }

    std::string base_path_;
    std::string partition_col_;
    std::map<std::string, int> decimal_scales_;
    clink::config::NonFinite non_finite_;  // json_non_finite: how NaN / Inf are written
    std::map<std::string, std::ofstream> files_;
};

// Full-refresh partitioned overwrite sink (materialized tables with partition_by):
// writes one file per distinct partition value into a STAGING directory
// (<dir>.staging/<key>), then on clean end-of-input (flush) publishes the whole
// partitioned set by replacing <dir> with the staging directory: <dir> is removed,
// then the staging directory renamed to it. A reader that lists <dir> sees the
// previous partitioned snapshot for the whole job and then the new one, except in
// the moment between the two steps, when there is no <dir>; a mid-job failure (no
// flush) leaves the staging dir orphaned and <dir> untouched. Single-file-per-partition, so
// parallelism 1. Reading a partitioned directory backing back into a query needs a
// directory-capable Row source, which is a documented follow-on.
class PartitionOverwriteSink final : public Sink<Row> {
public:
    PartitionOverwriteSink(std::string dir,
                           std::vector<std::string> partition_cols,
                           std::map<std::string, int> decimal_scales = {},
                           clink::config::NonFinite non_finite = clink::config::NonFinite::Null)
        : dir_(std::move(dir)),
          partition_cols_(std::move(partition_cols)),
          decimal_scales_(std::move(decimal_scales)),
          non_finite_(non_finite) {
        if (partition_cols_.empty()) {
            throw std::runtime_error("partition_overwrite_sink: 'partition_by' is required");
        }
    }

    void open() override {
        staging_ = dir_ + ".staging";
        std::error_code ec;
        // A restored run keeps the staging set it is continuing (recovering it
        // from the published set when a kill landed after the publish) and
        // appends to it; only a fresh run starts from an empty one.
        restored_ = this->runtime() != nullptr && this->runtime()->restore_from_checkpoint_id() > 0;
        if (!restored_) {
            std::filesystem::remove_all(staging_, ec);  // clear any stale staging
        } else if (!std::filesystem::exists(staging_, ec) && std::filesystem::exists(dir_, ec)) {
            std::filesystem::copy(dir_, staging_, std::filesystem::copy_options::recursive, ec);
        }
        ec.clear();
        std::filesystem::create_directories(staging_, ec);
        if (ec) {
            throw std::runtime_error("partition_overwrite_sink: cannot create staging dir " +
                                     staging_ + ": " + ec.message());
        }
    }

    void on_data(const Batch<Row>& batch) override {
        for (const auto& rec : batch) {
            const auto& row = rec.value();
            const std::string key = partition_key_(row);
            Row q = row;
            requantise_row_decimals(q, decimal_scales_);
            const std::string line = clink::config::serialize_output(
                clink::config::JsonValue{clink::sql::to_json_object(q.values)}, non_finite_);
            auto [it, inserted] = files_.try_emplace(key);
            if (inserted) {
                const std::string path = staging_ + "/" + key;
                if (restored_) {
                    clink::detail::drop_torn_tail(path);  // a kill's partial last line
                }
                it->second.open(path,
                                std::ios::binary | (restored_ ? std::ios::app : std::ios::trunc));
                if (!it->second) {
                    throw std::runtime_error("partition_overwrite_sink: cannot open " + path);
                }
            }
            it->second.write(line.data(), static_cast<std::streamsize>(line.size()));
            it->second.put('\n');
            if (!it->second) {
                throw std::runtime_error("partition_overwrite_sink: write to " + staging_ + "/" +
                                         key + " failed");
            }
        }
    }

    // A restored run continues the staging set and appends, so no line before
    // the barrier may still be in a stream's buffer when the checkpoint is
    // acknowledged, which follows this hook only while the sink owns its
    // chain's checkpoint. Dag::add_sink refuses another sink beside it.
    void on_barrier(CheckpointBarrier /*b*/) override {
        for (auto& [key, f] : files_) {
            f.flush();
            if (!f) {
                throw std::runtime_error("partition_overwrite_sink: flush to " + staging_ + "/" +
                                         key + " failed");
            }
        }
    }
    [[nodiscard]] bool gates_checkpoint_ack() const noexcept override { return true; }

    void flush() override {
        if (published_) {
            return;
        }
        for (auto& [key, f] : files_) {
            f.flush();
            // A write the stream refused (a full disk) must not be published
            // over the previous set as if it were the whole result.
            if (!f) {
                throw std::runtime_error("partition_overwrite_sink: write to " + staging_ + "/" +
                                         key + " failed; " + dir_ + " keeps its previous set");
            }
            f.close();
        }
        files_.clear();
        // Publish: replace <dir> with the freshly-built staging dir. A non-empty dir
        // cannot be renamed over in one step, so remove-then-rename. Between the
        // two a reader finds no <dir>; a crash there leaves the new set in staging,
        // which the restored run continues and publishes.
        std::error_code ec;
        std::filesystem::remove_all(dir_, ec);
        std::filesystem::rename(staging_, dir_, ec);
        if (ec) {
            throw std::runtime_error("partition_overwrite_sink: cannot publish " + staging_ +
                                     " -> " + dir_ + ": " + ec.message());
        }
        published_ = true;
    }

    void close() override {
        for (auto& [_k, f] : files_) {
            if (f.is_open()) {
                f.close();
            }
        }
    }

    std::string name() const override { return "partition_overwrite_sink"; }

private:
    bool restored_ = false;
    // Path-safe, collision-free key from the partition columns: percent-encode each
    // column value (as PartitionedJsonSink does) and join multi-column keys with '.'
    // (a '.' can never appear in the encoded output, so the join is unambiguous).
    std::string partition_key_(const Row& row) const {
        static const char* kHex = "0123456789ABCDEF";
        std::string key;
        for (std::size_t i = 0; i < partition_cols_.size(); ++i) {
            if (i > 0) {
                key.push_back('.');
            }
            const auto it = row.values.find(partition_cols_[i]);
            if (it == row.values.end() || it->second.is_null()) {
                key += "%null";
                continue;
            }
            const std::string raw = partition_value_text(it->second);
            if (raw.empty()) {
                key += "%empty";
                continue;
            }
            for (const unsigned char c : raw) {
                const bool safe = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                                  (c >= '0' && c <= '9') || c == '_' || c == '-';
                if (safe) {
                    key.push_back(static_cast<char>(c));
                } else {
                    key.push_back('%');
                    key.push_back(kHex[c >> 4]);
                    key.push_back(kHex[c & 0xF]);
                }
            }
        }
        return key;
    }

    std::string dir_;
    std::vector<std::string> partition_cols_;
    std::string staging_;
    std::map<std::string, int> decimal_scales_;
    clink::config::NonFinite non_finite_;  // json_non_finite: how NaN / Inf are written
    std::map<std::string, std::ofstream> files_;
    bool published_ = false;
};

// TOP-N-per-partition. Single-input op that maintains a
// per-partition sorted buffer of at most `count_` records. On each
// arriving record:
//   1. Compute the partition key (concatenated values of the
//      configured partition columns).
//   2. Find the position where the record sorts in the partition's
//      buffer using the configured (column, direction) comparator.
//   3. If the position is outside top-N, drop the record.
//   4. Otherwise insert; if the buffer was already at capacity, the
//      worst-ranked record is evicted - emit a `delete` for it.
//   5. Emit an `insert` for the new record.
// Records carry __row_kind in the emitted Row.values; downstream
// sinks pass it through as-is for now (upsert-aware sinks land in
// a later phase). Watermarks and barriers forward unchanged.
// Ranking semantics for top_n_per_key_row. ROW_NUMBER keeps exactly
// `count` rows per partition (ties broken by arrival order). RANK and
// DENSE_RANK keep every row whose rank is <= count, so tied rows are
// retained together and a partition may hold more than `count` rows.
// RANK leaves a gap after a tie group (rank = 1 + number of strictly-
// better rows); DENSE_RANK leaves no gap (rank = 1 + number of
// strictly-better distinct sort keys).
enum class OverRankKind { RowNumber, Rank, DenseRank };

class TopNPerKeyRowOp final : public Operator<Row, Row> {
public:
    TopNPerKeyRowOp(std::vector<std::string> partition_columns,
                    std::vector<std::string> sort_columns,
                    std::vector<bool> sort_descending,
                    std::int64_t count,
                    OverRankKind rank_kind = OverRankKind::RowNumber)
        : partition_columns_(std::move(partition_columns)),
          sort_columns_(std::move(sort_columns)),
          sort_descending_(std::move(sort_descending)),
          count_(count),
          rank_kind_(rank_kind) {}

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            Batch<Row> emit_batch;
            for (const auto& rec : element.as_data()) {
                if (entries_.enabled())
                    handle_entries_(rec.value(), emit_batch, out);
                else
                    handle_(rec.value(), emit_batch);
                if (entries_.enabled() && emit_batch.size() >= 64) {
                    out.emit_data(std::move(emit_batch));
                    emit_batch = Batch<Row>{};
                }
            }
            if (!emit_batch.empty())
                out.emit_data(std::move(emit_batch));
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    std::string name() const override { return "top_n_per_key_row"; }

    // Durability for the in-memory path, the same shape WindowRowOp,
    // SessionWindowRowOp and AggregateRowOp use: flush state_ to the backend in
    // snapshot_timers (the runner's pre-snapshot hook), hydrate it in open().
    //
    // What a restore must guarantee for a CHANGELOG producer is sharper than for
    // an aggregate: this operator's retained rows are the rows it has told the
    // downstream sink are LIVE. Restored without them, the next displacing record
    // finds an empty partition and emits no delete for the row it displaces - the
    // stale row sits in the upsert sink forever, and every rank is computed over a
    // partial buffer. Nothing needs re-emitting on restore (the sink's state
    // corresponds to the same checkpoint); the state just has to be there.
    //
    // Order round-trips too, deliberately: the codec writes each partition's rows
    // in vector order and open() rebuilds in that order, because for ROW_NUMBER
    // the order among tied rows IS the arrival-order tie-break, and it exists
    // nowhere but the vector.
    void open() override {
        persist_inmem_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                         !this->runtime()->state_backend()->supports_async_get();

        if (entries_.bind(this->runtime(), "topn.entries", entry_codec_(), entry_bytes_)) {
            if (!entries_.restored() && persist_inmem_) {
                keyed_state_().scan([&](const auto& key, const auto& rows) {
                    for (const auto& row : rows)
                        entries_.append(
                            key, StoredRow{row.encoded, sort_vals_of_(decode_row_(row.encoded))});
                });
            }
            return;
        }

        working_.bind(this->runtime() ? this->runtime()->memory_budget() : nullptr,
                      spill_rows_codec_(),
                      [](const auto& rows) {
                          std::size_t bytes = sizeof(rows) + rows.capacity() * sizeof(StoredRow);
                          for (const auto& row : rows) {
                              bytes += row.encoded.capacity() + 1 +
                                       row.sort_vals.capacity() * sizeof(config::JsonValue);
                              for (const auto& v : row.sort_vals)
                                  bytes += v.retained_bytes() - sizeof(v);
                          }
                          return bytes;
                      });
        if (persist_inmem_ && state_.empty()) {
            keyed_state_().scan([&](const std::string& key, const std::vector<StoredRow>& rows) {
                if (rows.empty()) {
                    return;
                }
                auto& part = state_[key];
                part.reserve(rows.size());
                for (const auto& sr : rows) {
                    // The codec stores only the encoded row (see
                    // topn_rows_codec); sort_vals are rebuilt here from the
                    // decoded row against the LIVE sort_columns_, so they can
                    // never be misaligned with the configuration doing the
                    // comparing. One parse per retained row, on the rare path.
                    part.push_back(StoredRow{sr.encoded, sort_vals_of_(decode_row_(sr.encoded))});
                }
                working_.commit(key);
            });
        }
    }

    void snapshot_timers(StateBackend& backend,
                         OperatorId op_id,
                         const std::string& slot = "") override {
        Operator<Row, Row>::snapshot_timers(backend, op_id, slot);
        if (entries_.enabled()) {
            entries_.snapshot();
            if (this->runtime() && this->runtime()->has_state_backend()) {
                auto legacy = keyed_state_();
                entries_.groups([&](const auto& key, auto) { legacy.erase(key); });
            }
            return;
        }
        if (!persist_inmem_) {
            return;
        }
        // handle_ shrinks a partition's vector but never erases the map entry, so
        // overwriting every key each barrier also overwrites any snapshot rows a
        // later eviction removed - a restored partition is exactly the barrier's.
        auto kv = keyed_state_();
        working_.scan([&](const auto& key, const auto& rows) { kv.put(key, rows); });
    }

private:
    // A retained row. The full row is held ENCODED - the same JSON-object text the
    // window codec uses for group_values - and its sort-column values are held
    // decoded beside it, so the insertion probe and the RANK tie tests never touch
    // the encoding.
    //
    // Why not a materialized Row: this state retains one row per rank slot per
    // partition, and on a dedup-shaped query that is nearly the whole stream. On
    // the 2026-07-28 rig run, nexmark q18 retained 9,193,877 rows at ~428 bytes
    // each for a 124-byte serialized payload - the column map's array block, the
    // per-string heap blocks and the allocator rounding all paid once per retained
    // row. One string plus the sort keys prices the same row at roughly half that
    // (measured by benchmarks/clink_topn_state_bench, before/after in its header
    // commit). The costs the encoding adds sit off the per-record fast path: one
    // encode per arrival, one decode per EVICTED row (needed only to emit its
    // changelog delete), and none per comparison.
    //
    // The decode round-trip is exact - integers parse to exact int64, doubles
    // print at full precision (an integral one as 9.0, so it parses back a
    // double), dec-strings ride as strings - so the delete a decoded row emits
    // carries the same column values, number kinds included, as the insert
    // emitted from the original. The upsert sink keys its tombstone from those values and
    // the changelog tests replay them, both of which gate this change.
    struct StoredRow {
        std::string encoded;
        std::vector<clink::config::JsonValue> sort_vals;  // aligned to sort_columns_
    };

    // Kind-preserving, so a double column comes back a double in the delete an
    // evicted row emits and after a restore. Nothing compares this text: the
    // probe and the tie tests use sort_vals, and a downstream retraction match
    // keys on serialize(0) text, which writes 9.0 and 9 alike.
    static std::string encode_row_(const Row& row) {
        return clink::sql::kind_preserving_json(
            clink::config::JsonValue{clink::sql::to_json_object(row.values)});
    }

    static Row decode_row_(const std::string& encoded) {
        // Encoded by encode_row_ above, so a parse failure is impossible short of
        // memory corruption; a throw here propagates to the runner, which fails
        // the task loudly - the correct behaviour for impossible states.
        auto j = clink::config::parse(encoded);
        Row row;
        if (j.is_object()) {
            row.values = clink::sql::row_columns_from_json(std::move(j.as_object()));
        }
        return row;
    }

    // The incoming row's sort-column values, extracted once per arrival. Absent
    // columns become explicit nulls so the comparison semantics match the old
    // find-or-null lookup exactly.
    std::vector<clink::config::JsonValue> sort_vals_of_(const Row& row) const {
        std::vector<clink::config::JsonValue> vals;
        vals.reserve(sort_columns_.size());
        for (const auto& col : sort_columns_) {
            auto it = row.values.find(col);
            vals.push_back(it != row.values.end() ? it->second : clink::config::JsonValue{nullptr});
        }
        return vals;
    }

    std::string partition_key_(const Row& row) const {
        std::string key;
        for (std::size_t i = 0; i < partition_columns_.size(); ++i) {
            if (i > 0)
                key += '\x1f';
            auto it = row.values.find(partition_columns_[i]);
            if (it != row.values.end() && !it->second.is_null()) {
                it->second.serialize_into(key);
            }
        }
        return key;
    }

    // One sort-column comparison, type-aware. Byte-for-byte the ordering the old
    // Row-based comparator applied; only the value lookup moved (done once at
    // arrival instead of on every comparison).
    static int cmp_val_(const clink::config::JsonValue& av, const clink::config::JsonValue& bv) {
        if (av.is_null() && bv.is_null())
            return 0;
        if (av.is_null())
            return -1;
        if (bv.is_null())
            return 1;
        if (av.is_number() && bv.is_number()) {
            const double ad = av.as_number(), bd = bv.as_number();
            return (ad < bd) ? -1 : (ad > bd ? 1 : 0);
        }
        if (av.is_string() && bv.is_string()) {
            return av.as_string().compare(bv.as_string());
        }
        return av.serialize(0).compare(bv.serialize(0));
    }

    // Returns true if `a` should sort before `b` under the configured
    // (column, direction) tuple list.
    bool better_(const std::vector<clink::config::JsonValue>& a,
                 const std::vector<clink::config::JsonValue>& b) const {
        for (std::size_t i = 0; i < sort_columns_.size(); ++i) {
            const int cmp = cmp_val_(a[i], b[i]);
            if (cmp == 0)
                continue;
            return sort_descending_[i] ? cmp > 0 : cmp < 0;
        }
        return false;
    }

    // Two rows are tied when neither sorts before the other under the
    // configured (column, direction) tuple list - i.e. equal on every
    // sort column. This is the equality predicate RANK / DENSE_RANK
    // need; ROW_NUMBER ignores it and breaks ties by arrival order.
    bool tied_(const std::vector<clink::config::JsonValue>& a,
               const std::vector<clink::config::JsonValue>& b) const {
        return !better_(a, b) && !better_(b, a);
    }

    // Given a partition buffer sorted best-first, return the index of
    // the first row whose rank exceeds count_ (the cut point). Rows
    // before the cut stay in the top-N; rows from the cut onward are
    // out. Ranks are monotonic non-decreasing down the buffer, so a
    // single cut point exists.
    std::size_t compute_cut_(const std::vector<StoredRow>& part) const {
        // ROW_NUMBER ranks by position, so its cut is the count itself and no
        // comparison is needed to find it. Only RANK / DENSE_RANK have to locate
        // tie-group boundaries, and each boundary test is two better_ calls -
        // every one of which re-finds its sort columns in both rows' sorted
        // column maps. Walking the buffer for ROW_NUMBER spent ~2N of those on
        // a group_start / group_idx pair that ROW_NUMBER never reads.
        if (rank_kind_ == OverRankKind::RowNumber) {
            return std::min(static_cast<std::size_t>(count_), part.size());
        }
        std::size_t group_start = 0;
        std::int64_t group_idx = 0;
        for (std::size_t i = 0; i < part.size(); ++i) {
            if (i > 0 && !tied_(part[i].sort_vals, part[i - 1].sort_vals)) {
                group_start = i;
                ++group_idx;
            }
            std::int64_t rank = 0;
            switch (rank_kind_) {
                case OverRankKind::RowNumber:
                    rank = static_cast<std::int64_t>(i) + 1;
                    break;
                case OverRankKind::Rank:
                    rank = static_cast<std::int64_t>(group_start) + 1;
                    break;
                case OverRankKind::DenseRank:
                    rank = group_idx + 1;
                    break;
            }
            if (rank > count_)
                return i;
        }
        return part.size();
    }

    static std::size_t entry_bytes_(const StoredRow& row) {
        std::size_t bytes = sizeof(row) + row.encoded.capacity() + 1 +
                            row.sort_vals.capacity() * sizeof(config::JsonValue);
        for (const auto& value : row.sort_vals)
            bytes += value.retained_bytes() - sizeof(value);
        return bytes;
    }
    Codec<StoredRow> entry_codec_() {
        return {.encode = [](const StoredRow& row) { return string_codec().encode(row.encoded); },
                .decode = [this](Codec<StoredRow>::BytesView bytes) -> std::optional<StoredRow> {
                    auto encoded = string_codec().decode(bytes);
                    if (!encoded)
                        return std::nullopt;
                    auto values = sort_vals_of_(decode_row_(*encoded));
                    return StoredRow{std::move(*encoded), std::move(values)};
                }};
    }
    void handle_entries_(const Row& row, Batch<Row>& batch, Emitter<Row>& out) {
        if (count_ <= 0)
            return;
        const auto key = partition_key_(row);
        StoredRow incoming{encode_row_(row), sort_vals_of_(row)};
        std::uint64_t position = 0;
        entries_.scan(key, [&](auto, const auto& existing) {
            if (!better_(existing.sort_vals, incoming.sort_vals))
                return false;
            ++position;
            return true;
        });
        entries_.insert(key, position, incoming);
        const auto count = entries_.size(key);
        auto cut = std::min(count, static_cast<std::uint64_t>(count_));
        if (rank_kind_ != OverRankKind::RowNumber) {
            cut = count;
            std::uint64_t group_start = 0, group_index = 0;
            std::optional<PartitionedList<StoredRow>::Entry> previous;
            for (std::uint64_t index = 0; index < count; ++index) {
                auto current = entries_.at(key, index);
                if (previous && !tied_(current.value.sort_vals, previous->value.sort_vals)) {
                    group_start = index;
                    ++group_index;
                }
                const auto rank =
                    rank_kind_ == OverRankKind::Rank ? group_start + 1 : group_index + 1;
                if (rank > static_cast<std::uint64_t>(count_)) {
                    cut = index;
                    break;
                }
                previous = std::move(current);
            }
        }
        for (auto index = cut; index < count; ++index) {
            if (index == position)
                continue;
            auto entry = entries_.at(key, index);
            Row evicted = decode_row_(entry.value.encoded);
            set_row_kind(evicted, kRowKindDelete);
            batch.emplace(std::move(evicted));
            if (batch.size() >= 64) {
                out.emit_data(std::move(batch));
                batch = Batch<Row>{};
            }
        }
        entries_.truncate(key, cut);
        if (position < cut) {
            Row inserted = row;
            set_row_kind(inserted, kRowKindInsert);
            batch.emplace(std::move(inserted));
        }
    }

    void handle_(const Row& row, Batch<Row>& emit_batch) {
        if (!working_.enabled()) {
            handle_loaded_(row, emit_batch);
            return;
        }
        const std::string key = partition_key_(row);
        working_.load(key);
        handle_loaded_(row, emit_batch);
        working_.commit(key);
    }

    void handle_loaded_(const Row& row, Batch<Row>& emit_batch) {
        if (count_ <= 0)
            return;
        auto key = partition_key_(row);
        auto& part = state_[key];
        auto in_vals = sort_vals_of_(row);
        // Insertion position = number of strictly-better rows. The new
        // row sorts ahead of any existing rows it ties with; that
        // arrival-order tiebreak is irrelevant for RANK / DENSE_RANK,
        // which treat a tie group as a unit.
        std::size_t pos = 0;
        while (pos < part.size() && better_(part[pos].sort_vals, in_vals))
            ++pos;
        part.insert(part.begin() + static_cast<std::ptrdiff_t>(pos),
                    StoredRow{encode_row_(row), std::move(in_vals)});
        const std::size_t cut = compute_cut_(part);
        // Rows from the cut onward are no longer in the top-N. Existing
        // rows there were previously emitted as inserts and must be
        // retracted; the just-inserted row (at index pos) is brand new
        // and is simply dropped without a delete. TopN-per-key emits
        // delete+insert (not update_before/update_after) because the
        // displaced and incoming records have different primary keys -
        // the upsert sink keys by PK and would otherwise leave the
        // displaced row in state when it dropped the update_before
        // half. update_before/update_after is reserved for PK-stable
        // changes (CDC sources, retracting aggregates).
        for (std::size_t i = cut; i < part.size(); ++i) {
            if (i == pos)
                continue;
            Row evicted = decode_row_(part[i].encoded);
            set_row_kind(evicted, kRowKindDelete);
            emit_batch.push(Record<Row>{std::move(evicted)});
        }
        const bool admitted = pos < cut;
        part.erase(part.begin() + static_cast<std::ptrdiff_t>(cut), part.end());
        // The new row is emitted only when it lands inside the kept
        // prefix; otherwise it was tentatively inserted past the cut
        // and has now been erased.
        if (admitted) {
            Row inserted = row;
            set_row_kind(inserted, kRowKindInsert);
            emit_batch.push(Record<Row>{std::move(inserted)});
        }
    }

    std::vector<std::string> partition_columns_;
    std::vector<std::string> sort_columns_;
    std::vector<bool> sort_descending_;
    std::int64_t count_;
    OverRankKind rank_kind_;
    KeyedState<std::string, std::vector<StoredRow>> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, std::vector<StoredRow>>(
            "topn", clink::string_codec(), topn_rows_codec());
    }

    // Codec for ONE partition's retained rows. It serialises the ENCODED row text
    // only, in vector order; it does NOT serialise sort_vals, so a decoded
    // StoredRow comes back with sort_vals EMPTY and open() - the sole consumer -
    // rebuilds them against the live sort_columns_ before anything compares.
    // Deliberate: sort_vals are derivable from the row, storing them would let
    // them disagree with it, and rebuilding keeps a restored buffer correct even
    // if the encoded rows outlive a change to the sort configuration.
    static clink::Codec<std::vector<StoredRow>> topn_rows_codec() {
        using Rows = std::vector<StoredRow>;
        using Bytes = clink::Codec<Rows>::Bytes;
        using BytesView = clink::Codec<Rows>::BytesView;
        auto body = [](const Rows& rows, Bytes& o) {
            agg_codec_detail::put_u32(o, static_cast<std::uint32_t>(rows.size()));
            for (const auto& r : rows) {
                agg_codec_detail::put_str(o, r.encoded);
            }
        };
        return clink::Codec<Rows>{
            .encode = [body](const Rows& rows) -> Bytes {
                Bytes o;
                body(rows, o);
                return o;
            },
            .decode = [](BytesView buf) -> std::optional<Rows> {
                agg_codec_detail::Reader r{buf, 0, true};
                Rows rows;
                const std::uint32_t n = r.u32();
                rows.reserve(n);
                for (std::uint32_t i = 0; i < n && r.ok; ++i) {
                    rows.push_back(StoredRow{r.str(), {}});
                }
                if (!r.ok) {
                    return std::nullopt;
                }
                return rows;
            },
            .encode_into = body,
        };
    }

    Codec<std::vector<StoredRow>> spill_rows_codec_() {
        auto codec = topn_rows_codec();
        auto decode = codec.decode;
        codec.decode = [this, decode](auto bytes) -> std::optional<std::vector<StoredRow>> {
            auto rows = decode(bytes);
            if (rows)
                for (auto& row : *rows)
                    row.sort_vals = sort_vals_of_(decode_row_(row.encoded));
            return rows;
        };
        return codec;
    }

    // True when a state backend is attached but not a deferring one: state_ is
    // then flushed to the "topn" slot at snapshot time and reloaded in open(), so
    // the retained rows survive a restore. Mirrors the window/session gate; on a
    // DEFERRING backend this operator has no KeyedState per-record path to fall
    // back on, so its state is not durable there - a known, stated gap rather
    // than a silent one.
    bool persist_inmem_ = false;
    clink::FlatMap<std::string, std::vector<StoredRow>> state_;
    WorkingSet<decltype(state_)> working_{state_};
    PartitionedList<StoredRow> entries_;
};

// UNION ALL. Single-input identity map; the OperatorSpec
// carries multiple upstreams in `inputs` and the runtime merges
// them into one Row stream via build_typed_input_stage<Row>. We
// don't model this as a CoOperator because that path requires
// In1 != In2 channel types - same-type two-input ops fall out of
// the channel-partitioning logic in PluginRegistry.
//
// Order across upstreams isn't guaranteed; that matches SQL UNION
// ALL semantics where row order across the two branches is
// unspecified.

// ORDER BY + LIMIT n (TOP-N). Holds up to N records in a
// reverse-priority-queue so the worst element by sort key sits at
// the top and is evicted when a better record arrives. Watermarks
// and barriers pass through; the buffered top-n is emitted at the
// final flush hook (end-of-stream).
class TopNRowOp final : public Operator<Row, Row> {
public:
    TopNRowOp(std::vector<std::string> sort_columns,
              std::vector<bool> sort_descending,
              std::int64_t count,
              std::int64_t offset)
        : sort_columns_(std::move(sort_columns)),
          sort_descending_(std::move(sort_descending)),
          count_(count),
          offset_(offset) {}

    void open() override {
        budget_ = this->runtime() ? this->runtime()->memory_budget() : nullptr;
        spill_directory_ = sql_spill_directory();
        memory_enabled_ = static_cast<bool>(budget_);
        memory_ = MemoryReservation(this->runtime() ? this->runtime()->memory_budget() : nullptr,
                                    MemoryCategory::State);
    }
    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            for (const auto& rec : element.as_data())
                consider_(rec.value());
        } else if (element.is_watermark()) {
            auto wm = element.as_watermark();
            if (wm.timestamp() == clink::EventTime::max()) {
                flush(out);
            }
            this->on_watermark(wm, out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    void flush(Emitter<Row>& out) override {
        if (flushed_)
            return;
        flushed_ = true;
        if (spilled_) {
            spilled_->reverse_order();
            std::uint64_t skipped = 0;
            while (spilled_->size()) {
                auto entry = spilled_->pop();
                if (skipped++ < static_cast<std::uint64_t>(offset_))
                    continue;
                Batch<Row> batch;
                batch.emplace(std::move(entry.value));
                out.emit_data(std::move(batch));
            }
            spilled_.reset();
            return;
        }
        std::vector<Row> sorted;
        sorted.reserve(heap_.size());
        for (auto& [_key, row] : heap_)
            sorted.push_back(std::move(row));
        // sort ascending by the same comparator the heap uses so the
        // emitted order matches the SQL ORDER BY direction.
        std::sort(sorted.begin(), sorted.end(), [this](const Row& a, const Row& b) {
            return compare_(a, b);
        });
        // OFFSET: skip the first `offset_` rows. The heap held the
        // best count+offset rows, so after sorting indices
        // [offset_, offset_+count_) are the right ones.
        Batch<Row> batch;
        std::size_t skip = std::min<std::size_t>(static_cast<std::size_t>(offset_), sorted.size());
        for (std::size_t i = skip; i < sorted.size(); ++i)
            batch.push(Record<Row>{std::move(sorted[i])});
        if (!batch.empty())
            out.emit_data(std::move(batch));
        decltype(heap_){}.swap(heap_);
        memory_.resize(0);
    }

    std::string name() const override { return "top_n_row"; }

private:
    // Returns true if `a` should sort before `b` under the configured
    // (column, direction) tuple list.
    bool compare_(const Row& a, const Row& b) const {
        for (std::size_t i = 0; i < sort_columns_.size(); ++i) {
            const auto& col = sort_columns_[i];
            const auto ait = a.values.find(col);
            const auto bit = b.values.find(col);
            const auto& av =
                ait != a.values.end() ? ait->second : clink::config::JsonValue{nullptr};
            const auto& bv =
                bit != b.values.end() ? bit->second : clink::config::JsonValue{nullptr};
            int cmp = compare_values_(av, bv);
            if (cmp == 0)
                continue;
            const bool desc = sort_descending_[i];
            return desc ? cmp > 0 : cmp < 0;
        }
        return false;
    }

    static int compare_values_(const clink::config::JsonValue& a,
                               const clink::config::JsonValue& b) {
        if (a.is_null() && b.is_null())
            return 0;
        if (a.is_null())
            return -1;
        if (b.is_null())
            return 1;
        if (a.is_number() && b.is_number()) {
            if (a.as_number() < b.as_number())
                return -1;
            if (a.as_number() > b.as_number())
                return 1;
            return 0;
        }
        if (a.is_string() && b.is_string()) {
            return a.as_string().compare(b.as_string());
        }
        return a.serialize(0).compare(b.serialize(0));
    }

    void consider_(const Row& row) {
        if (spilled_) {
            consider_spilled_(row);
            return;
        }
        consider_unaccounted_(row);
        if (!memory_enabled_)
            return;
        std::size_t bytes = heap_.capacity() * sizeof(decltype(heap_)::value_type);
        for (const auto& item : heap_)
            bytes += item.second.retained_bytes() - sizeof(Row);
        try {
            memory_.resize(bytes);
        } catch (const MemoryLimitExceeded&) {
            if (spill_directory_.empty())
                throw;
            spilled_ = std::make_unique<SpillHeap<Row>>(
                spill_directory_,
                budget_,
                row_json_codec(),
                [](const Row& value) { return value.retained_bytes(); },
                [this](const Row& a, const Row& b) { return compare_(b, a); });
            // Migrate the already updated candidates; incoming data has been
            // considered exactly once. No retained row index remains in RAM.
            memory_.resize(0);
            for (const auto& item : heap_)
                spilled_->push(item.second);
            decltype(heap_){}.swap(heap_);
        }
    }

    void consider_spilled_(const Row& row) {
        const auto capacity =
            static_cast<std::uint64_t>(count_) + static_cast<std::uint64_t>(offset_);
        if (spilled_->size() < capacity) {
            spilled_->push(row);
            return;
        }
        bool replace;
        {
            auto worst = spilled_->top();
            replace = compare_(row, worst.value);
        }
        if (replace)
            spilled_->replace_top(row);
    }

    void consider_unaccounted_(const Row& row) {
        // Linear scan: heap stays small (count+offset for TOP-N is
        // typically tiny). When at capacity, replace the worst entry
        // only if `row` sorts strictly before it. OFFSET widens the
        // buffer so flush() can drop the first `offset_` rows after
        // sorting and still emit `count_` of them.
        const std::int64_t capacity = count_ + offset_;
        if (capacity <= 0)
            return;
        if (static_cast<std::int64_t>(heap_.size()) < capacity) {
            heap_.emplace_back(0, row);
            return;
        }
        std::size_t worst = 0;
        for (std::size_t i = 1; i < heap_.size(); ++i) {
            if (compare_(heap_[worst].second, heap_[i].second))
                worst = i;
        }
        if (compare_(row, heap_[worst].second)) {
            heap_[worst].second = row;
        }
    }

    std::shared_ptr<MemoryBudget> budget_;
    std::string spill_directory_;
    std::unique_ptr<SpillHeap<Row>> spilled_;
    bool memory_enabled_{false};
    MemoryReservation memory_;
    std::vector<std::string> sort_columns_;
    std::vector<bool> sort_descending_;
    std::int64_t count_;
    std::int64_t offset_;
    // (unused-int-key, row). Keeps the structure trivially swappable.
    std::vector<std::pair<int, Row>> heap_;
    bool flushed_{false};
};

// LIMIT n. Stateful counter, no per-key state. Forwards
// the first `count` records and drops the rest. Watermarks and
// barriers always pass through so the rest of the graph still sees
// the lifecycle signals.
class LimitRowOp final : public Operator<Row, Row> {
public:
    LimitRowOp(std::int64_t count, std::int64_t offset) : remaining_(count), to_skip_(offset) {}

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            if (remaining_ <= 0)
                return;
            Batch<Row> emit_batch;
            for (const auto& rec : element.as_data()) {
                if (remaining_ <= 0)
                    break;
                if (to_skip_ > 0) {
                    --to_skip_;
                    continue;
                }
                emit_batch.push(rec);
                --remaining_;
            }
            if (!emit_batch.empty())
                out.emit_data(std::move(emit_batch));
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    std::string name() const override { return "limit_row"; }

private:
    std::int64_t remaining_;
    std::int64_t to_skip_;
};

// Dedupe operator. Holds one presence marker per distinct row in
// KeyedState, so the seen-set is CHECKPOINTED and survives failover: the
// former in-memory FlatSet was not snapshotted, so a restore replayed
// already-emitted rows and broke DISTINCT's at-most-once contract. On a
// deferring (RemoteReadBackend) backend the per-key presence read runs
// through the async path, so the seen-set spills / disaggregates like any
// other keyed state. State grows unbounded; pair with a row_compute_key
// upstream (the planner always does) so each subtask sees only the rows
// hashing to it. The state key is built from the SAME columns with the
// SAME serialize(0) encoding as GROUP BY's group_key_, so a row's per-key
// state lands in the same key-group its record routes to.
class DistinctRowOp final : public Operator<Row, Row> {
public:
    explicit DistinctRowOp(std::vector<std::string> columns = {},
                           std::int64_t state_ttl_ms = 0,
                           bool ttl_event_time = true)
        : columns_(std::move(columns)), ttl_(state_ttl_ms, ttl_event_time) {}

    // Ride the async/disaggregated KeyedState path whenever the bound
    // backend can genuinely defer reads (supports_async_get()); on a
    // non-deferring backend (memory/file/changelog) this stays false and
    // process() drives the synchronous KeyedState get/put. Either way the
    // seen-set is checkpointed - unlike the former in-memory set.
    void open() override {
        ttl_.bind_memory_budget(this->runtime() ? this->runtime()->memory_budget() : nullptr);
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        if (!ttl_.enabled() || this->runtime() == nullptr ||
            !this->runtime()->has_state_backend()) {
            return;
        }
        auto dl = deadline_state_();
        ttl_.restore(dl);
        // A value restored with a presence marker but no persisted deadline
        // was pre-clock at snapshot time; re-enrol it so the first
        // post-restore watermark starts its clock instead of leaving it
        // immortal. Same contract the joins keep.
        auto kv = keyed_state_();
        kv.scan([&](const std::string& key, const std::string&) { ttl_.enrol_restored_key(key); });
    }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        ttl_observe_element_(ttl_, element);
        if (element.is_data()) {
            Batch<Row> emit_batch;
            auto kv = keyed_state_();
            for (const auto& rec : element.as_data()) {
                const std::string key = state_key_(rec.value());
                if (!kv.get(key).has_value()) {
                    kv.put(key, kSeen);
                    ttl_.touch(key);
                    emit_batch.push(rec);
                }
            }
            if (!emit_batch.empty())
                out.emit_data(std::move(emit_batch));
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    // Retention needs the watermark for its clock, and needs to release:
    // hiding an expired value from readers while leaving it resident is
    // how a DISTINCT over a high-cardinality stream grows without bound.
    //
    // Eviction is driven by the deadline index, not by scanning the slot.
    // The scan it replaced cost O(state) per watermark and released at
    // most its 256-entry budget, so any arrival rate above that outran it
    // for ever - measured at 4,880 entries resident of 10,000 emitted.
    // (The budget never bounded the scan either: StateBackend::scan has no
    // early exit, so every key was visited regardless, and on a deferring
    // backend that means fetching the whole slot from the object store.)
    void on_watermark(Watermark wm, Emitter<Row>& out) override {
        if (ttl_.enabled()) {
            if (ttl_.advance_watermark(wm.timestamp().millis())) {
                ttl_evict_();
                ttl_.report_metrics(this->id());
            }
        }
        Operator<Row, Row>::on_watermark(wm, out);
    }

    // Deadlines are absolute and must survive a restart, so they are
    // persisted alongside the presence markers they belong to. DISTINCT
    // writes its data through on every insert, so the barrier is the only
    // place the deadline slot needs catching up.
    void on_barrier(CheckpointBarrier b, Emitter<Row>& out) override {
        if (ttl_.enabled() && this->runtime() != nullptr && this->runtime()->has_state_backend()) {
            auto dl = deadline_state_();
            ttl_.flush(dl);
        }
        Operator<Row, Row>::on_barrier(b, out);
    }

    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }

    // ASYNC-10 read coalescing: each record's process_async issues one
    // get_async for its row key, so a batch reading many distinct rows
    // collapses into one get_many_async. No-op on a non-deferring backend.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    void process_async(const StreamElement<Row>& element,
                       Emitter<Row>& out,
                       AsyncExecutionController& aec) override {
        ttl_observe_element_(ttl_, element);
        if (!element.is_data()) {
            return;  // the runner routes watermarks/barriers through the controller
        }
        auto kv = keyed_state_();
        for (const auto& rec : element.as_data()) {
            std::string key = state_key_(rec.value());
            auto factory = [this, kv, rec, key, &out]() mutable -> async::Task<void> {
                auto cur = co_await kv.get_async(key);
                if (!cur.has_value()) {
                    kv.put(key, kSeen);
                    // Same thread as the sync path: the controller resumes
                    // completions on the runner thread, so the tracker needs
                    // no lock of its own.
                    ttl_.touch(key);
                    Batch<Row> b;
                    b.push(std::move(rec));
                    out.emit_data(std::move(b));
                }
                co_return;
            };
            // Backpressure: at the in-flight cap submit() refuses without
            // consuming the factory; poll_or_flush() drains completions
            // (and flushes parked coalesced reads) and we retry.
            while (!aec.submit(key, factory)) {
                aec.poll_or_flush();
            }
        }
    }

    std::string name() const override { return "distinct_row"; }

private:
    // The KeyedState key for a row: its dedup identity. Built byte-for-byte
    // like GROUP BY's group_key_ - each column's serialize(0) joined on
    // '\x1f', a null/absent column contributing the empty string - over the
    // SAME columns the upstream row_compute_key hashes, so the state
    // key-group matches the record's routing key-group. Falls back to the
    // full-row JSON serialization when no columns are declared (parallelism
    // 1, no upstream keyer) - the historical dedup identity.
    std::string state_key_(const Row& row) const {
        if (columns_.empty()) {
            clink::config::JsonObject obj = clink::sql::to_json_object(row.values);
            return clink::config::JsonValue{std::move(obj)}.serialize(0);
        }
        std::string key;
        for (std::size_t i = 0; i < columns_.size(); ++i) {
            if (i > 0)
                key += '\x1f';
            auto vit = row.values.find(columns_[i]);
            if (vit != row.values.end() && !vit->second.is_null()) {
                vit->second.serialize_into(key);
            }
        }
        return key;
    }

    // Release every value whose deadline has passed, from the seen-set and
    // from the deadline slot. O(expired), not O(state).
    void ttl_evict_() {
        const auto doomed = ttl_.expired();
        if (doomed.empty() || this->runtime() == nullptr || !this->runtime()->has_state_backend()) {
            return;
        }
        auto kv = keyed_state_();
        auto dl = deadline_state_();
        for (const auto& key : doomed) {
            kv.erase(key);
            StateTtlTracker::erase_persisted(dl, key);
            ttl_.forget(key);
        }
    }

    // The deadline slot. Separate from the presence slot so the marker
    // value stays a marker; additive, so a job that sets no state_ttl
    // writes nothing extra.
    StateTtlTracker::DeadlineSlot deadline_state_() {
        return this->runtime()->template keyed_state<std::string, std::int64_t>(
            "distinct_ttl", clink::string_codec(), clink::int64_codec());
    }

public:
    // Values still under retention. The live-entry count for this operator,
    // read by the TTL tests and by metrics reporting.
    [[nodiscard]] std::size_t ttl_tracked_values() const noexcept { return ttl_.tracked(); }
    [[nodiscard]] std::uint64_t ttl_expired_values() const noexcept { return ttl_.expired_total(); }

private:
    // Retention rides the same deadline tracker the aggregate and both
    // joins use, rather than KeyedState's own TtlConfig.
    //
    // KeyedState's TTL was the natural fit on paper - DISTINCT keeps all
    // its state in KeyedState, with no hot map whose flush would re-stamp
    // a deadline - and it was wrong twice in practice. Its sweep could not
    // keep up (see on_watermark), and its stamp for a value written before
    // the first watermark is `0 + ttl`, so the first real watermark expired
    // the entire pre-clock batch at once. The tracker holds such keys until
    // the clock starts and then gives them the full retention from it,
    // which is the same F97 contract the other three operators keep.
    //
    // A checkpoint written by the previous shape restores cleanly: its
    // values carry an 8-byte expiry prefix that this operator never reads,
    // and the marker only has to exist to answer "seen?".
    //
    // The historic note, kept because it is still the reason the two
    // mechanisms differ elsewhere: unlike the aggregate, DISTINCT keeps ALL
    // of its state in KeyedState - there is no in-memory hot map and
    // therefore no checkpoint flush that would re-stamp deadlines. That is
    // what made KeyedState's own TtlConfig look preferable to a second
    // mechanism, and why the retention semantics below are what they are.
    //
    // A value is remembered for `state_ttl` after it was FIRST seen, and a
    // sighting after that re-emits it. Retention deliberately does not
    // depend on duplicate rate: a repeated sighting finds the marker
    // present, writes nothing, and so does not touch the deadline.
    KeyedState<std::string, std::string> keyed_state_() {
        return this->runtime()->template keyed_state<std::string, std::string>(
            "distinct", clink::string_codec(), clink::string_codec());
    }

    // Value is a presence marker only; get().has_value() answers "seen?".
    static inline const std::string kSeen = "1";

    std::vector<std::string> columns_;
    // Retention (0 = off) and the clock it runs on, from the table's
    // `state_ttl` / `state_ttl_domain` options via the physical planner.
    StateTtlTracker ttl_;
    bool effective_async_ = false;
};

// Stream-stream interval join over Row records.
//
// Match condition:
//   left.ts BETWEEN right.ts + lower_offset_ms AND right.ts + upper_offset_ms
// equivalently
//   right.ts in [left.ts - upper, left.ts - lower].
//
// Per-side state is keyed by the string-rendered join key. Records
// are stored in arrival order; the watermark prunes records that can
// no longer match. Emitted Rows carry every column from both sides
// prefixed by the aliases declared in the SELECT (`<alias>_<col>`).
class IntervalJoinRowOp final : public CoOperator<Row, Row, Row> {
public:
    IntervalJoinRowOp(std::string left_key_column,
                      std::string right_key_column,
                      std::string left_ts_column,
                      std::string right_ts_column,
                      std::string left_alias,
                      std::string right_alias,
                      std::int64_t lower_offset_ms,
                      std::int64_t upper_offset_ms,
                      EquiJoinKind kind = EquiJoinKind::Inner,
                      std::vector<std::string> left_columns = {},
                      std::vector<std::string> right_columns = {})
        : left_key_column_(std::move(left_key_column)),
          right_key_column_(std::move(right_key_column)),
          left_ts_column_(std::move(left_ts_column)),
          right_ts_column_(std::move(right_ts_column)),
          left_alias_(std::move(left_alias)),
          right_alias_(std::move(right_alias)),
          lower_offset_ms_(lower_offset_ms),
          upper_offset_ms_(upper_offset_ms),
          kind_(kind),
          left_columns_(std::move(left_columns)),
          right_columns_(std::move(right_columns)) {
        if (lower_offset_ms_ > upper_offset_ms_) {
            throw std::runtime_error(
                "interval_join_row: lower_offset_ms must be <= upper_offset_ms");
        }
    }

    void process_element1(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (!element.is_data())
            return;  // watermark/barrier go through on_watermark/on_barrier
        for (const auto& rec : element.as_data())
            handle_left_(rec.value(), out);
    }

    void process_element2(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_right_(rec.value(), out);
    }

    // Auto-on the async/disaggregated path (INNER and OUTER) when the bound
    // backend defers reads. Each side's per-key buffer lives in KeyedState keyed
    // by the join key (routing matches the keyer), so a left arrival reads the
    // right buffer, emits matches (and, for OUTER, marks the matched right rows),
    // then appends to the left buffer - the EquiJoin RMW shape plus the time
    // predicate. Eviction is watermark-driven per key via event-time timers: each
    // buffered row registers a timer at its eviction time, and the fire drops due
    // rows, null-padding an unmatched kept-side (OUTER) row exactly as the sync
    // watermark scan does. This sidesteps any "scan every key" primitive.
    void open() override {
        effective_async_ = this->runtime() != nullptr && this->runtime()->has_state_backend() &&
                           this->runtime()->state_backend()->supports_async_get();
        if (left_entries_.bind(
                this->runtime(), "interval.left.entries", entry_codec_(), entry_bytes_)) {
            if (!right_entries_.bind(
                    this->runtime(), "interval.right.entries", entry_codec_(), entry_bytes_) ||
                left_entries_.restored() != right_entries_.restored())
                throw std::runtime_error("SQL_SPILL_ERROR: inconsistent interval entry format");
            if (!left_entries_.restored() && this->runtime()->has_state_backend()) {
                kv_left_().scan([&](const auto& key, const auto& rows) {
                    for (const auto& row : rows)
                        left_entries_.append(key, row);
                });
                kv_right_().scan([&](const auto& key, const auto& rows) {
                    for (const auto& row : rows)
                        right_entries_.append(key, row);
                });
            }
            return;
        }
        auto budget =
            this->runtime() && !effective_async_ ? this->runtime()->memory_budget() : nullptr;
        auto estimate = [](const std::vector<Buffered>& entries) {
            std::size_t bytes = sizeof(entries) + entries.capacity() * sizeof(Buffered);
            for (const auto& e : entries)
                bytes += e.row.retained_bytes() - sizeof(Row);
            return bytes;
        };
        left_working_.bind(budget, buffered_list_codec(), estimate);
        right_working_.bind(budget, buffered_list_codec(), estimate);
        link_working_sets(left_working_, right_working_);

        if (!effective_async_ && this->runtime() && this->runtime()->has_state_backend()) {
            kv_left_().scan([&](const auto& key, const auto& rows) {
                if (!rows.empty())
                    left_working_.restore(key, rows);
            });
            kv_right_().scan([&](const auto& key, const auto& rows) {
                if (!rows.empty())
                    right_working_.restore(key, rows);
            });
        }
    }
    void snapshot_timers(StateBackend& backend, OperatorId id, const std::string& slot) override {
        CoOperator<Row, Row, Row>::snapshot_timers(backend, id, slot);
        if (effective_async_ || !this->runtime() || !this->runtime()->has_state_backend())
            return;
        if (left_entries_.enabled()) {
            left_entries_.snapshot();
            right_entries_.snapshot();
            auto left = kv_left_();
            auto right = kv_right_();
            left_entries_.groups([&](const auto& key, auto) { left.erase(key); });
            right_entries_.groups([&](const auto& key, auto) { right.erase(key); });
            return;
        }
        auto left = kv_left_();
        auto right = kv_right_();
        left_working_.scan([&](const auto& key, const auto& rows) { left.put(key, rows); });
        right_working_.scan([&](const auto& key, const auto& rows) { right.put(key, rows); });
    }

    [[nodiscard]] bool supports_async() const noexcept override { return effective_async_; }
    // The eviction fire (on_event_time_timers_async) reads + writes both side
    // buffers for the due key.
    [[nodiscard]] bool fires_state_touching_timers() const noexcept override {
        return effective_async_;
    }
    [[nodiscard]] bool fires_async_event_time_timers() const noexcept override {
        return effective_async_;
    }
    // ASYNC-10 read coalescing: each arrival's process_async issues get_async for
    // its join key on the two side slots. No-op on a non-deferring backend.
    [[nodiscard]] bool coalesce_reads() const noexcept override { return true; }

    void process_async1(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_left_async_(rec.value(), out, aec);
    }
    void process_async2(const StreamElement<Row>& element,
                        Emitter<Row>& out,
                        AsyncExecutionController& aec) override {
        if (!element.is_data())
            return;
        for (const auto& rec : element.as_data())
            handle_right_async_(rec.value(), out, aec);
    }

    void on_watermark(Watermark wm, Emitter<Row>& out) override {
        if (left_entries_.enabled()) {
            if (!wm.is_idle()) {
                prune_entries_(left_entries_,
                               left_cutoff_(wm.timestamp().millis()),
                               left_keeps_unmatched_(),
                               true,
                               out);
                prune_entries_(right_entries_,
                               right_cutoff_(wm.timestamp().millis()),
                               right_keeps_unmatched_(),
                               false,
                               out);
            }
            CoOperator<Row, Row, Row>::on_watermark(wm, out);
            return;
        }
        if (!wm.is_idle()) {
            const auto wm_ms = wm.timestamp().millis();
            // Sync path only: prune the in-memory buffers. On the async path these
            // maps are empty (arrivals go to KeyedState), so this is a no-op there
            // and eviction happens via the per-key event-time timers instead.
            // OUTER: null-pad unmatched rows as they are evicted, emitting them
            // BEFORE the watermark is forwarded, so none of them is late.
            Batch<Row> null_pads;
            // Drop the left rows no right row still to come can match, then the
            // right rows no left row still to come can match (see left_cutoff_
            // and right_cutoff_).
            prune_(left_working_,
                   left_cutoff_(wm_ms),
                   left_keeps_unmatched_(),
                   /*present_is_left=*/true,
                   null_pads);
            prune_(right_working_,
                   right_cutoff_(wm_ms),
                   right_keeps_unmatched_(),
                   /*present_is_left=*/false,
                   null_pads);
            if (!null_pads.empty()) {
                out.emit_data(std::move(null_pads));
            }
        }
        CoOperator<Row, Row, Row>::on_watermark(wm, out);
    }

    std::string name() const override { return "interval_join_row"; }

private:
    struct Buffered {
        std::int64_t ts;
        Row row;
        bool matched = false;  // OUTER: was this row ever part of a join match?
    };

    bool left_keeps_unmatched_() const {
        return kind_ == EquiJoinKind::LeftOuter || kind_ == EquiJoinKind::FullOuter;
    }
    bool right_keeps_unmatched_() const {
        return kind_ == EquiJoinKind::RightOuter || kind_ == EquiJoinKind::FullOuter;
    }

    // Null-padded output for an unmatched kept-side row: the present side's
    // columns prefixed by its alias, and the absent side's columns (from the
    // column list) filled with null. Mirrors the equi-join's build_().
    Row build_outer_(const Row& present, bool present_is_left) const {
        Row out;
        const std::string& present_alias = present_is_left ? left_alias_ : right_alias_;
        for (const auto& [k, v] : present.values) {
            out.values[present_alias + "_" + k.str()] = v;
        }
        const auto& absent_cols = present_is_left ? right_columns_ : left_columns_;
        const std::string& absent_alias = present_is_left ? right_alias_ : left_alias_;
        for (const auto& c : absent_cols) {
            out.values[absent_alias + "_" + c] = clink::config::JsonValue{nullptr};
        }
        return out;
    }

    // The buffered rows a watermark closes are those below a cutoff per side.
    // The join emits when left.ts - right.ts lies in [lower, upper], and a row
    // still to come has ts >= wm, the row at the watermark itself being on time.
    //
    // A left row can meet right rows up to right.ts = left.ts - lower, so it is
    // dead once wm > left.ts - lower: left.ts < wm + lower. A right row can meet
    // left rows up to left.ts = right.ts + upper, so it is dead once
    // wm > right.ts + upper: right.ts < wm - upper. The two differ in sign
    // because the bounds are both measured from the right row. The end-of-stream
    // watermark closes every row, whatever the bounds.
    std::int64_t left_cutoff_(std::int64_t wm_ms) const {
        return wm_ms == INT64_MAX ? INT64_MAX : sat_add_(wm_ms, lower_offset_ms_);
    }
    std::int64_t right_cutoff_(std::int64_t wm_ms) const {
        return wm_ms == INT64_MAX ? INT64_MAX : sat_sub_(wm_ms, upper_offset_ms_);
    }
    // The first watermark that closes a buffered row, which is where its
    // eviction timer goes on the async path: one past the last watermark at
    // which a row still to come could match it.
    std::int64_t left_evict_at_(std::int64_t ts) const {
        return sat_add_(sat_sub_(ts, lower_offset_ms_), 1);
    }
    std::int64_t right_evict_at_(std::int64_t ts) const {
        return sat_add_(sat_add_(ts, upper_offset_ms_), 1);
    }

    // a - b clamped to the int64 range. Guards the cutoffs and the timer times
    // against signed-overflow UB at extreme timestamps and offsets.
    static std::int64_t sat_sub_(std::int64_t a, std::int64_t b) {
        if (b < 0 && a > INT64_MAX + b) {
            return INT64_MAX;
        }
        if (b > 0 && a < INT64_MIN + b) {
            return INT64_MIN;
        }
        return a - b;
    }

    // a + b clamped to the int64 range, for the same reason.
    static std::int64_t sat_add_(std::int64_t a, std::int64_t b) {
        if (b > 0 && a > INT64_MAX - b) {
            return INT64_MAX;
        }
        if (b < 0 && a < INT64_MIN - b) {
            return INT64_MIN;
        }
        return a + b;
    }

    static std::string key_string(const Row& row, const std::string& key_column) {
        auto it = row.values.find(key_column);
        if (it == row.values.end() || it->second.is_null())
            return {};
        return it->second.serialize(0);
    }

    static std::optional<std::int64_t> ts_value(const Row& row, const std::string& ts_column) {
        auto it = row.values.find(ts_column);
        if (it == row.values.end() || !it->second.is_number())
            return std::nullopt;
        return it->second.as_int();
    }

    Row build_joined_(const Row& l, const Row& r) const {
        Row out;
        for (const auto& [k, v] : l.values)
            out.values[left_alias_ + "_" + k.str()] = v;
        for (const auto& [k, v] : r.values)
            out.values[right_alias_ + "_" + k.str()] = v;
        return out;
    }

    static std::size_t entry_bytes_(const Buffered& entry) {
        return sizeof(entry) + entry.row.retained_bytes() - sizeof(Row);
    }
    static Codec<Buffered> entry_codec_() {
        auto codec = buffered_list_codec();
        return {.encode = [codec](const Buffered& entry) { return codec.encode({entry}); },
                .decode = [codec](Codec<Buffered>::BytesView bytes) -> std::optional<Buffered> {
                    auto rows = codec.decode(bytes);
                    if (!rows || rows->size() != 1)
                        return std::nullopt;
                    return std::move(rows->front());
                }};
    }
    void handle_entries_(const Row& row, bool is_left, Emitter<Row>& out) {
        auto timestamp = ts_value(row, is_left ? left_ts_column_ : right_ts_column_);
        if (!timestamp)
            return;
        const auto key = key_string(row, is_left ? left_key_column_ : right_key_column_);
        auto& self = is_left ? left_entries_ : right_entries_;
        auto& other = is_left ? right_entries_ : left_entries_;
        const auto count = other.size(key);
        bool matched = false;
        Batch<Row> batch;
        for (std::uint64_t index = 0; index < count; ++index) {
            auto entry = other.at(key, index);
            const auto delta = is_left ? static_cast<__int128>(*timestamp) - entry.value.ts
                                       : static_cast<__int128>(entry.value.ts) - *timestamp;
            if (delta < lower_offset_ms_ || delta > upper_offset_ms_)
                continue;
            batch.emplace(is_left ? build_joined_(row, entry.value.row)
                                  : build_joined_(entry.value.row, row));
            matched = true;
            if (!entry.value.matched) {
                entry.value.matched = true;
                other.put(key, index, entry.value);
            }
            if (batch.size() >= 64) {
                out.emit_data(std::move(batch));
                batch = Batch<Row>{};
            }
        }
        self.append(key, Buffered{*timestamp, row, matched});
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }
    void prune_entries_(PartitionedList<Buffered>& side,
                        std::int64_t cutoff,
                        bool emit_unmatched,
                        bool is_left,
                        Emitter<Row>& out) {
        Batch<Row> batch;
        side.visit_groups([&](const auto& key, auto count) {
            std::uint64_t kept = 0;
            for (std::uint64_t index = 0; index < count; ++index) {
                auto entry = side.at(key, index);
                if (entry.value.ts < cutoff) {
                    if (emit_unmatched && !entry.value.matched) {
                        batch.emplace(build_outer_(entry.value.row, is_left));
                        if (batch.size() >= 64) {
                            out.emit_data(std::move(batch));
                            batch = Batch<Row>{};
                        }
                    }
                } else {
                    if (kept != index)
                        side.put(key, kept, entry.value);
                    ++kept;
                }
            }
            if (kept)
                side.truncate(key, kept);
            else {
                side.erase_group(key);
                if (this->runtime()->has_state_backend()) {
                    auto legacy = is_left ? kv_left_() : kv_right_();
                    legacy.erase(key);
                }
            }
        });
        if (!batch.empty())
            out.emit_data(std::move(batch));
    }

    // The join condition's equality does not hold for a NULL key, so such a row
    // joins nothing and is never buffered. On a side the join keeps it is
    // unmatched for good, and is padded here rather than at its eviction. A
    // row without a timestamp is left to the caller, which drops it.
    bool settle_null_key_(const Row& row, bool is_left, Emitter<Row>& out) const {
        const auto it = row.values.find(is_left ? left_key_column_ : right_key_column_);
        if (it != row.values.end() && !it->second.is_null())
            return false;
        if (!ts_value(row, is_left ? left_ts_column_ : right_ts_column_))
            return false;
        if (is_left ? left_keeps_unmatched_() : right_keeps_unmatched_()) {
            Batch<Row> pad;
            pad.emplace(build_outer_(row, is_left));
            out.emit_data(std::move(pad));
        }
        return true;
    }

    void handle_left_(const Row& l, Emitter<Row>& out) {
        if (settle_null_key_(l, true, out))
            return;
        if (left_entries_.enabled()) {
            handle_entries_(l, true, out);
            return;
        }
        if (!left_working_.enabled()) {
            handle_left_loaded_(l, out);
            return;
        }
        const auto key = key_string(l, left_key_column_);
        left_working_.load(key);
        right_working_.load(key);
        handle_left_loaded_(l, out);
        left_working_.commit(key);
        right_working_.commit(key);
    }

    void handle_left_loaded_(const Row& l, Emitter<Row>& out) {
        auto ts_opt = ts_value(l, left_ts_column_);
        if (!ts_opt.has_value())
            return;
        auto ts = *ts_opt;
        auto key = key_string(l, left_key_column_);
        // Match right rows whose right.ts in [ts - upper, ts - lower].
        const auto rlow = ts - upper_offset_ms_;
        const auto rhigh = ts - lower_offset_ms_;
        Batch<Row> emit;
        bool any_match = false;
        auto it = right_state_.find(key);
        if (it != right_state_.end()) {
            for (auto& r : it->second) {
                if (r.ts >= rlow && r.ts <= rhigh) {
                    emit.push(Record<Row>{build_joined_(l, r.row)});
                    r.matched = true;  // OUTER: this right row found a partner
                    any_match = true;
                }
            }
        }
        if (!emit.empty())
            out.emit_data(std::move(emit));
        left_state_[key].push_back(Buffered{ts, l, any_match});
    }

    void handle_right_(const Row& r, Emitter<Row>& out) {
        if (settle_null_key_(r, false, out))
            return;
        if (left_entries_.enabled()) {
            handle_entries_(r, false, out);
            return;
        }
        if (!left_working_.enabled()) {
            handle_right_loaded_(r, out);
            return;
        }
        const auto key = key_string(r, right_key_column_);
        left_working_.load(key);
        right_working_.load(key);
        handle_right_loaded_(r, out);
        left_working_.commit(key);
        right_working_.commit(key);
    }

    void handle_right_loaded_(const Row& r, Emitter<Row>& out) {
        auto ts_opt = ts_value(r, right_ts_column_);
        if (!ts_opt.has_value())
            return;
        auto ts = *ts_opt;
        auto key = key_string(r, right_key_column_);
        // Match left rows whose left.ts in [ts + lower, ts + upper].
        const auto llow = ts + lower_offset_ms_;
        const auto lhigh = ts + upper_offset_ms_;
        Batch<Row> emit;
        bool any_match = false;
        auto it = left_state_.find(key);
        if (it != left_state_.end()) {
            for (auto& l : it->second) {
                if (l.ts >= llow && l.ts <= lhigh) {
                    emit.push(Record<Row>{build_joined_(l.row, r)});
                    l.matched = true;  // OUTER: this left row found a partner
                    any_match = true;
                }
            }
        }
        if (!emit.empty())
            out.emit_data(std::move(emit));
        right_state_[key].push_back(Buffered{ts, r, any_match});
    }

    // Evict rows whose ts < cutoff (no future partner can fall in their window).
    // For an OUTER kept side, a row evicted while still unmatched gets a final
    // null-padded emission into `null_pads` - the window is closed, so the
    // unmatched verdict is final and needs no later retraction.
    void prune_(WorkingSet<clink::FlatMap<std::string, std::vector<Buffered>>>& side,
                std::int64_t cutoff,
                bool emit_unmatched,
                bool present_is_left,
                Batch<Row>& null_pads) {
        side.visit([&](const auto& key, auto& vec) {
            evict_side_(vec, cutoff, emit_unmatched, present_is_left, null_pads);
            if (vec.empty() && this->runtime() && this->runtime()->has_state_backend()) {
                auto kv = present_is_left ? kv_left_() : kv_right_();
                kv.erase(key);
            }
            return !vec.empty();
        });
    }

    // Evict one side's buffered rows with ts < cutoff (the single-vector twin of
    // prune_'s inner compaction), null-padding an unmatched kept-side (OUTER) row
    // as it goes. Used by the async eviction-timer fire.
    void evict_side_(std::vector<Buffered>& vec,
                     std::int64_t cutoff,
                     bool emit_unmatched,
                     bool present_is_left,
                     Batch<Row>& null_pads) const {
        std::size_t w = 0;
        for (std::size_t r = 0; r < vec.size(); ++r) {
            if (vec[r].ts < cutoff) {
                if (emit_unmatched && !vec[r].matched) {
                    null_pads.push(Record<Row>{build_outer_(vec[r].row, present_is_left)});
                }
                continue;  // evicted
            }
            if (w != r) {
                vec[w] = std::move(vec[r]);
            }
            ++w;
        }
        vec.resize(w);
    }

    // Register an eviction timer (keyed by the join key) at the first watermark
    // that closes a buffered row: left_evict_at_ or right_evict_at_ of its ts.
    // Registering a time a key already has is a no-op, and the fire evicts by
    // the watermark it answers, so it drops exactly the set the sync scan does.
    void register_evict_timer_(std::int64_t at, const std::string& key) {
        auto* rt = this->runtime();
        if (rt != nullptr) {
            rt->timer_service()->register_event_time_timer(at, key);
        }
    }

    // Async left arrival: read the right buffer, emit joins for right rows in
    // [ts - upper, ts - lower] (marking those right rows matched for OUTER), write
    // it back, then append this left row (matched = did it join?) to the left
    // buffer and arm its eviction timer. Both slots key by the join key, so both
    // sides for a key co-locate on the subtask the record routes to.
    void handle_left_async_(const Row& l, Emitter<Row>& out, AsyncExecutionController& aec) {
        if (settle_null_key_(l, true, out))
            return;
        auto ts_opt = ts_value(l, left_ts_column_);
        if (!ts_opt.has_value()) {
            return;
        }
        const std::int64_t ts = *ts_opt;
        std::string key = key_string(l, left_key_column_);
        register_evict_timer_(left_evict_at_(ts), key);
        auto kv_l = kv_left_();
        auto kv_r = kv_right_();
        auto factory = [this, kv_l, kv_r, l, ts, key, &out]() mutable -> async::Task<void> {
            auto right = (co_await kv_r.get_async(key)).value_or(std::vector<Buffered>{});
            const std::int64_t rlow = ts - upper_offset_ms_;
            const std::int64_t rhigh = ts - lower_offset_ms_;
            Batch<Row> emit;
            bool any_match = false;
            for (auto& r : right) {
                if (r.ts >= rlow && r.ts <= rhigh) {
                    emit.push(Record<Row>{build_joined_(l, r.row)});
                    r.matched = true;  // OUTER: this right row found a partner
                    any_match = true;
                }
            }
            if (!emit.empty()) {
                out.emit_data(std::move(emit));
            }
            kv_r.put(key, right);
            auto left = (co_await kv_l.get_async(key)).value_or(std::vector<Buffered>{});
            left.push_back(Buffered{ts, l, any_match});
            kv_l.put(key, left);
            co_return;
        };
        while (!aec.submit(key, factory)) {
            aec.poll_or_flush();
        }
    }

    // Async right arrival: symmetric to handle_left_async_.
    void handle_right_async_(const Row& r, Emitter<Row>& out, AsyncExecutionController& aec) {
        if (settle_null_key_(r, false, out))
            return;
        auto ts_opt = ts_value(r, right_ts_column_);
        if (!ts_opt.has_value()) {
            return;
        }
        const std::int64_t ts = *ts_opt;
        std::string key = key_string(r, right_key_column_);
        register_evict_timer_(right_evict_at_(ts), key);
        auto kv_l = kv_left_();
        auto kv_r = kv_right_();
        auto factory = [this, kv_l, kv_r, r, ts, key, &out]() mutable -> async::Task<void> {
            auto left = (co_await kv_l.get_async(key)).value_or(std::vector<Buffered>{});
            const std::int64_t llow = ts + lower_offset_ms_;
            const std::int64_t lhigh = ts + upper_offset_ms_;
            Batch<Row> emit;
            bool any_match = false;
            for (auto& l : left) {
                if (l.ts >= llow && l.ts <= lhigh) {
                    emit.push(Record<Row>{build_joined_(l.row, r)});
                    l.matched = true;  // OUTER: this left row found a partner
                    any_match = true;
                }
            }
            if (!emit.empty()) {
                out.emit_data(std::move(emit));
            }
            kv_l.put(key, left);
            auto right = (co_await kv_r.get_async(key)).value_or(std::vector<Buffered>{});
            right.push_back(Buffered{ts, r, any_match});
            kv_r.put(key, right);
            co_return;
        };
        while (!aec.submit(key, factory)) {
            aec.poll_or_flush();
        }
    }

    // Async eviction fire: one point-read of the due key's two buffers, evict
    // every row the watermark has closed, null-pad unmatched kept-side (OUTER)
    // rows, write back. `timestamps` are this key's due eviction-timer times
    // (ascending, all <= the firing watermark). The cutoffs come from the
    // watermark itself, as on the sync path, so the fire drops the rows the sync
    // scan would, whichever of the key's timers brought it here.
    async::Task<void> on_event_time_timers_async(std::vector<std::int64_t> timestamps,
                                                 std::string key,
                                                 Emitter<Row>& out) override {
        if (timestamps.empty()) {
            co_return;
        }
        auto kv_l = kv_left_();
        auto kv_r = kv_right_();
        auto left = (co_await kv_l.get_async(key)).value_or(std::vector<Buffered>{});
        auto right = (co_await kv_r.get_async(key)).value_or(std::vector<Buffered>{});
        // The watermark this fire answers. The timer service records it as it
        // hands out the due timers; the largest due timer, which is never above
        // it, stands in where the service has none.
        std::int64_t wm_ms = timestamps.back();
        if (auto* rt = this->runtime(); rt != nullptr) {
            if (const auto current = rt->timer_service()->current_watermark();
                current.has_value() && *current > wm_ms) {
                wm_ms = *current;
            }
        }
        Batch<Row> null_pads;
        evict_side_(left,
                    left_cutoff_(wm_ms),
                    left_keeps_unmatched_(),
                    /*present_is_left=*/true,
                    null_pads);
        evict_side_(right,
                    right_cutoff_(wm_ms),
                    right_keeps_unmatched_(),
                    /*present_is_left=*/false,
                    null_pads);
        if (!null_pads.empty()) {
            out.emit_data(std::move(null_pads));
        }
        kv_l.put(key, left);
        kv_r.put(key, right);
        // A left row that outlives this fire needs a timer at its own eviction
        // point. A row this build buffered has one, and registering it again is
        // a no-op. A row restored from a checkpoint written while the left side
        // was cut at wm - lower has only a timer at ts + lower + 1, which for a
        // negative lower bound is earlier than its eviction point and may be
        // the one that has just fired. Without this it would stay in state, and
        // an outer join would never pad it, once its key went quiet.
        if (!left.empty()) {
            std::int64_t earliest = left.front().ts;
            for (const auto& row : left) {
                earliest = std::min(earliest, row.ts);
            }
            register_evict_timer_(left_evict_at_(earliest), key);
        }
        co_return;
    }

    // Codec for one key's buffered rows over the async/disaggregated path: a JSON
    // array of {"t": ts, "r": <row object>, "m": matched}.
    static clink::Codec<std::vector<Buffered>> buffered_list_codec() {
        using Bytes = clink::Codec<std::vector<Buffered>>::Bytes;
        using BytesView = clink::Codec<std::vector<Buffered>>::BytesView;
        auto body = [](const std::vector<Buffered>& es, Bytes& out) {
            clink::config::JsonArray arr;
            arr.reserve(es.size());
            for (const auto& e : es) {
                clink::config::JsonObject o;
                o["t"] = clink::config::JsonValue{e.ts};
                o["r"] = clink::config::JsonValue{clink::sql::to_json_object(e.row.values)};
                o["m"] = clink::config::JsonValue{e.matched};
                arr.emplace_back(std::move(o));
            }
            const std::string s =
                clink::sql::kind_preserving_json(clink::config::JsonValue{std::move(arr)});
            const auto* p = reinterpret_cast<const std::byte*>(s.data());
            out.insert(out.end(), p, p + s.size());
        };
        return clink::Codec<std::vector<Buffered>>{
            .encode = [body](const std::vector<Buffered>& es) -> Bytes {
                Bytes out;
                body(es, out);
                return out;
            },
            .decode = [](BytesView b) -> std::optional<std::vector<Buffered>> {
                std::string text(reinterpret_cast<const char*>(b.data()), b.size());
                try {
                    auto j = clink::config::parse(text);
                    if (!j.is_array()) {
                        return std::nullopt;
                    }
                    std::vector<Buffered> es;
                    es.reserve(j.as_array().size());
                    for (const auto& el : j.as_array()) {
                        if (!el.is_object()) {
                            return std::nullopt;
                        }
                        const auto& o = el.as_object();
                        Buffered e;
                        if (auto it = o.find("t"); it != o.end() && it->second.is_number()) {
                            e.ts = event_time_of(it->second);
                        }
                        if (auto it = o.find("r"); it != o.end() && it->second.is_object()) {
                            e.row.values =
                                clink::sql::row_columns_from_json(it->second.as_object());
                        }
                        if (auto it = o.find("m"); it != o.end() && it->second.is_bool()) {
                            e.matched = it->second.as_bool();
                        }
                        es.push_back(std::move(e));
                    }
                    return es;
                } catch (...) {
                    return std::nullopt;
                }
            },
            .encode_into = body,
        };
    }

    KeyedState<std::string, std::vector<Buffered>> kv_left_() {
        return this->runtime()->template keyed_state<std::string, std::vector<Buffered>>(
            "ijL", clink::string_codec(), buffered_list_codec());
    }
    KeyedState<std::string, std::vector<Buffered>> kv_right_() {
        return this->runtime()->template keyed_state<std::string, std::vector<Buffered>>(
            "ijR", clink::string_codec(), buffered_list_codec());
    }

    std::string left_key_column_;
    std::string right_key_column_;
    std::string left_ts_column_;
    std::string right_ts_column_;
    std::string left_alias_;
    std::string right_alias_;
    std::int64_t lower_offset_ms_;
    std::int64_t upper_offset_ms_;
    EquiJoinKind kind_;
    std::vector<std::string> left_columns_;
    std::vector<std::string> right_columns_;
    // Finalised in open(): a deferring backend -> the async KeyedState path
    // (process_async{1,2} + eviction timers); otherwise the sync in-memory path.
    bool effective_async_ = false;
    clink::FlatMap<std::string, std::vector<Buffered>> left_state_;
    WorkingSet<decltype(left_state_)> left_working_{left_state_};
    clink::FlatMap<std::string, std::vector<Buffered>> right_state_;
    WorkingSet<decltype(right_state_)> right_working_{right_state_};
    PartitionedList<Buffered> left_entries_, right_entries_;
};

}  // namespace

// Hash one JsonValue stably. Used by row_compute_key.
std::int64_t hash_json_value(const clink::config::JsonValue& v) {
    std::string s;
    if (v.is_string()) {
        s = v.as_string();
    } else if (v.is_number()) {
        s = std::to_string(static_cast<std::int64_t>(v.as_number()));
    } else if (v.is_bool()) {
        s = v.as_bool() ? "1" : "0";
    } else if (v.is_null()) {
        return 0;
    } else {
        s = v.serialize(0);
    }
    // FNV-1a 64. Accumulate in unsigned so the multiply/xor wrap
    // (defined behavior); the final bit pattern is reinterpreted as
    // int64 for key routing - identical bits to the previous signed
    // form, just without the signed-overflow UB.
    std::uint64_t h = 0xcbf29ce484222325ULL;
    for (char c : s) {
        h ^= static_cast<unsigned char>(c);
        h *= 0x100000001b3ULL;
    }
    return static_cast<std::int64_t>(h);
}

constexpr const char* kRowKeyField = "__key";

// The contract between a keyed Row shuffle and the keyed state it feeds.
//
// The shuffle routes a record by key_group_for_key over the eight bytes of its
// __key. A keyed Row operator stores its state under the record's canonical
// key string: each key column's serialize(0), joined on '\x1f', a null or
// absent column contributing nothing (the GROUP BY group key, the window's,
// DISTINCT's, the joins' single-column key_of_). The state backend files every
// entry under key_group_for_key over that string's bytes, and a restore at
// parallelism above one keeps only the entries in the subtask's key-group
// range. So the record's routing key group and its state key group must be
// the same number, or a restore discards the state of every key the two
// hashes disagree on, on a plain restart as much as on a rescale: the
// dispatch job of a showcase lost two thirds of an interval join's buffered
// rows at a worker kill with parallelism three, and the state.restore warning
// counted exactly those entries.
//
// row_compute_key therefore does not hash the key into __key. It computes the
// state key group from the canonical string and writes an int64 whose own
// eight bytes hash to that group: routing_key_for_group(g) is the smallest
// non-negative int64 with key_group_for_key(its bytes) == g, found once per
// process. __key is a routing token with 128 values, not a hash of the key;
// nothing reads it but the "row_key" extractors below and the columnar split,
// which hash exactly these eight bytes.
inline std::int64_t routing_key_for_group(KeyGroup group) {
    static const std::array<std::int64_t, kNumKeyGroups> table = [] {
        std::array<std::int64_t, kNumKeyGroups> out{};
        std::array<bool, kNumKeyGroups> found{};
        std::size_t remaining = kNumKeyGroups;
        for (std::int64_t x = 0; remaining > 0; ++x) {
            const auto g = key_group_for_key(
                std::span<const std::byte>{reinterpret_cast<const std::byte*>(&x), sizeof(x)});
            if (!found[g]) {
                found[g] = true;
                out[g] = x;
                --remaining;
            }
        }
        return out;
    }();
    return table[group];
}

// The canonical state key of `row` over `columns`, written into `out`.
inline void canonical_key_into(const Row& row,
                               const std::vector<std::string>& columns,
                               std::string& out) {
    out.clear();
    for (std::size_t c = 0; c < columns.size(); ++c) {
        if (c > 0) {
            out += '\x1f';
        }
        auto it = row.values.find(columns[c]);
        if (it != row.values.end() && !it->second.is_null()) {
            it->second.serialize_into(out);
        }
    }
}

inline std::int64_t routing_key_of(std::string_view canonical) {
    return routing_key_for_group(key_group_for_key(std::span<const std::byte>{
        reinterpret_cast<const std::byte*>(canonical.data()), canonical.size()}));
}

// The Row sidecar layout the coordinator admitted for this deployment. It
// stamps `row_layout=2` onto the factories that parse a layout-bearing schema
// only when every worker hosting the job reads the second layout; without the
// stamp (an older coordinator, a mixed cluster, a Dag-direct caller) its codes
// resolve to their first-layout types. See row_layout_admission.hpp.
inline RowLayout admitted_row_layout(const BuildContext& ctx) {
    return ctx.param_or(std::string{cluster::kRowLayoutParam}, "1") == "2" ? RowLayout::V2
                                                                           : RowLayout::V1;
}

// Comma-separated column list -> names, skipping empties. The projected_columns idiom was
// already open-coded in file_json_source and parquet_row_source; the columnar JSON bridge
// is the third caller, so it lives here once.
inline std::vector<std::string> projection_from_csv(const std::string& csv) {
    std::vector<std::string> out;
    std::size_t pos = 0;
    while (pos <= csv.size()) {
        auto end = csv.find(',', pos);
        if (end == std::string::npos)
            end = csv.size();
        if (auto c = csv.substr(pos, end - pos); !c.empty())
            out.push_back(std::move(c));
        pos = end + 1;
    }
    return out;
}

// Columnar-native row_compute_key. Computes the synthetic __key column straight
// from the named group columns' Arrow cells (FNV-1a over hash_json_value,
// byte-identical to the row path) and appends it to the sidecar, so the keyed
// shuffle downstream can partition the batch columnar (see SubtaskEmitter). The
// output carries the schema-self-describing row materializer so the new __key
// column round-trips. Row-only input falls back to the identical per-row map.
// row_compute_key sits upstream of the shuffle and sees uniform input per
// operator, so the columnar and row paths never split one group across subtasks.
class ColumnarRowComputeKeyOp final : public Operator<Row, Row> {
public:
    explicit ColumnarRowComputeKeyOp(std::vector<std::string> columns)
        : columns_(std::move(columns)) {}

    [[nodiscard]] bool supports_columnar() const noexcept override { return true; }

    bool process_columnar(const StreamElement<Row>& el, Emitter<Row>& out) override {
        if (!el.is_data() || !el.as_data().is_columnar()) {
            return false;
        }
        const auto& rb = el.as_data().arrow();
        if (!rb) {
            return false;
        }
        const std::int64_t n = rb->num_rows();
        if (n == 0) {
            return true;  // suppress empty emission, matching the row path
        }
        std::vector<int> idx;
        idx.reserve(columns_.size());
        for (const auto& c : columns_) {
            idx.push_back(rb->schema()->GetFieldIndex(c));
        }
        // The same canonical key the row path builds, straight from the cells
        // (columnar_group_key_into is character-identical to the row form).
        std::vector<KeyCol> key_cols;
        key_cols.reserve(columns_.size());
        for (const int i : idx) {
            key_cols.emplace_back(i, i >= 0 ? rb->schema()->field(i)->type() : nullptr);
        }
        arrow::Int64Builder kb;
        if (!kb.Reserve(n).ok()) {
            return false;
        }
        std::string scratch;
        for (std::int64_t i = 0; i < n; ++i) {
            kb.UnsafeAppend(routing_key_of(columnar_group_key_into(*rb, key_cols, i, scratch)));
        }
        std::shared_ptr<arrow::Array> karr;
        if (!kb.Finish(&karr).ok()) {
            return false;
        }
        auto fields = rb->schema()->fields();
        std::vector<std::shared_ptr<arrow::Array>> cols(rb->columns().begin(), rb->columns().end());
        if (const int existing = rb->schema()->GetFieldIndex(kRowKeyField); existing >= 0) {
            cols[static_cast<std::size_t>(existing)] = std::move(karr);
        } else {
            fields.push_back(arrow::field(kRowKeyField, arrow::int64(), /*nullable=*/true));
            cols.push_back(std::move(karr));
        }
        // Fields and cols are moved into the batch so no local reference outlives
        // emit_data - see the TSan note in columnar_string_keyed_vector_source.hpp.
        auto new_rb =
            arrow::RecordBatch::Make(arrow::schema(std::move(fields)), n, std::move(cols));
        out.emit_data(Batch<Row>{
            std::move(new_rb), static_cast<std::size_t>(n), clink::sql::row_materialize_fn()});
        return true;
    }

    void process(const StreamElement<Row>& el, Emitter<Row>& out) override {
        if (el.is_data()) {
            Batch<Row> b;
            b.reserve(el.as_data().size());
            thread_local std::string canonical;
            for (const auto& rec : el.as_data()) {
                const Row& r = rec.value();
                Row o = r;
                canonical_key_into(r, columns_, canonical);
                static const clink::config::InternedName kRowKeyName{kRowKeyField};
                o.values[kRowKeyName] = clink::config::JsonValue{routing_key_of(canonical)};
                Record<Row> out_rec(std::move(o));
                if (const auto ts = rec.event_time(); ts.has_value()) {
                    out_rec.set_event_time(*ts);
                }
                if (const auto p = rec.pane(); p.has_value()) {
                    out_rec.set_pane(*p);
                }
                b.push(std::move(out_rec));
            }
            if (!b.empty()) {
                out.emit_data(std::move(b));
            }
        } else if (el.is_watermark()) {
            this->on_watermark(el.as_watermark(), out);
        } else {
            this->on_barrier(el.as_barrier(), out);
        }
    }

    std::string name() const override { return "row_compute_key"; }

private:
    std::vector<std::string> columns_;
};

// SQL-native AI: ML_PREDICT applies a model per row and appends its OUTPUT columns.
// A synchronous flatmap (v1 providers are synchronous - inference is a blocking call
// on the operator thread, so throughput is one inference at a time; a concurrent /
// async provider is a documented follow-on). The provider is built once at
// construction from the model's WITH-options via ModelProviderRegistry.
class MlPredictRowOp final : public Operator<Row, Row> {
public:
    MlPredictRowOp(std::shared_ptr<ModelProvider> provider,
                   std::vector<std::string> feature_columns,
                   std::vector<std::string> output_columns,
                   bool null_on_error)
        : provider_(std::move(provider)),
          feature_columns_(std::move(feature_columns)),
          output_columns_(std::move(output_columns)),
          null_on_error_(null_on_error) {}

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            Batch<Row> emit_batch;
            for (const auto& rec : element.as_data()) {
                const Row& in = rec.value();
                // The features Row is keyed by the DESCRIPTOR feature-column names.
                Row features;
                for (const auto& c : feature_columns_) {
                    auto it = in.values.find(c);
                    if (it != in.values.end()) {
                        features.values[c] = it->second;
                    }
                }
                // on_error='null': a failed inference yields null OUTPUT columns (an empty
                // prediction merges to nulls below) instead of failing the job; 'fail'
                // (default) lets the exception propagate.
                Row prediction;
                try {
                    prediction = provider_->predict(features);
                } catch (const std::exception&) {
                    if (!null_on_error_) {
                        throw;
                    }
                }
                Row out_row = in;  // carry input columns + __row_kind through
                for (const auto& oc : output_columns_) {
                    auto it = prediction.values.find(oc);
                    out_row.values[oc] =
                        it != prediction.values.end() ? it->second : clink::config::JsonValue{};
                }
                if (rec.event_time().has_value()) {
                    emit_batch.push(Record<Row>{std::move(out_row), *rec.event_time()});
                } else {
                    emit_batch.push(Record<Row>{std::move(out_row)});
                }
            }
            if (!emit_batch.empty()) {
                out.emit_data(std::move(emit_batch));
            }
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else if (element.is_barrier()) {
            this->on_barrier(element.as_barrier(), out);
        } else if (element.is_drain()) {
            out.emit_drain(element.as_drain());
        }
    }

    std::string name() const override { return "ml_predict_row"; }

private:
    std::shared_ptr<ModelProvider> provider_;
    std::vector<std::string> feature_columns_;
    std::vector<std::string> output_columns_;
    bool null_on_error_;
};

// Batched ML_PREDICT: buffers up to max_batch_size input rows and applies the model to
// the whole buffer in one provider->predict_batch call (one request for a batch-capable
// endpoint, amortising the per-request overhead over the batch). The buffer flushes on a
// full buffer, a watermark, a barrier (so no buffered row crosses a checkpoint
// unemitted), a drain, and end-of-input. Per-record event-times are preserved.
class MlPredictBatchRowOp final : public Operator<Row, Row> {
public:
    MlPredictBatchRowOp(std::shared_ptr<ModelProvider> provider,
                        std::vector<std::string> feature_columns,
                        std::vector<std::string> output_columns,
                        std::size_t max_batch_size,
                        bool null_on_error)
        : provider_(std::move(provider)),
          feature_columns_(std::move(feature_columns)),
          output_columns_(std::move(output_columns)),
          max_batch_size_(max_batch_size < 1 ? 1 : max_batch_size),
          null_on_error_(null_on_error) {}

    void open() override {
        budget_ = this->runtime() ? this->runtime()->memory_budget() : nullptr;
        if (budget_)
            budgeted_buffer_.emplace(BudgetAllocator<BufferedRecord>{budget_});
    }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            for (const auto& rec : element.as_data()) {
                if (budgeted_buffer_) {
                    try {
                        budgeted_buffer_->emplace_back(budget_, rec);
                    } catch (const MemoryLimitExceeded&) {
                        if (budgeted_buffer_->empty())
                            throw;
                        flush_(out);
                        budgeted_buffer_->emplace_back(budget_, rec);
                    }
                } else {
                    buffer_.push_back(rec);
                }
                if (buffer_size_() >= max_batch_size_) {
                    flush_(out);
                }
            }
        } else if (element.is_watermark()) {
            flush_(out);
            this->on_watermark(element.as_watermark(), out);
        } else if (element.is_barrier()) {
            flush_(out);
            this->on_barrier(element.as_barrier(), out);
        } else if (element.is_drain()) {
            flush_(out);
            out.emit_drain(element.as_drain());
        }
    }

    // End-of-input: apply the model to any partial buffer before teardown.
    void flush(Emitter<Row>& out) override { flush_(out); }

    std::string name() const override { return "ml_predict_batch_row"; }

private:
    struct BufferedRecord {
        BufferedRecord(std::shared_ptr<MemoryBudget> budget, const Record<Row>& source)
            : payload(std::move(budget),
                      MemoryCategory::State,
                      source.value().retained_bytes() - sizeof(Row)),
              record(source) {}

        MemoryReservation payload;
        Record<Row> record;
    };
    using BufferedList = std::list<BufferedRecord, BudgetAllocator<BufferedRecord>>;

    [[nodiscard]] std::size_t buffer_size_() const noexcept {
        return budgeted_buffer_ ? budgeted_buffer_->size() : buffer_.size();
    }
    template <class Visitor>
    void visit_buffer_(Visitor visitor) const {
        if (budgeted_buffer_) {
            for (const auto& buffered : *budgeted_buffer_)
                visitor(buffered.record);
        } else {
            for (const auto& record : buffer_)
                visitor(record);
        }
    }
    void clear_buffer_() {
        if (budgeted_buffer_)
            budgeted_buffer_->clear();
        else
            buffer_.clear();
    }

    void flush_(Emitter<Row>& out) {
        if (buffer_size_() == 0) {
            return;
        }
        std::vector<Row> features_batch;
        features_batch.reserve(buffer_size_());
        visit_buffer_([&](const Record<Row>& rec) {
            Row features;
            for (const auto& c : feature_columns_) {
                auto it = rec.value().values.find(c);
                if (it != rec.value().values.end()) {
                    features.values[c] = it->second;
                }
            }
            features_batch.push_back(std::move(features));
        });
        // One request for the whole buffer. Contract: one prediction per input row, same
        // order (a shortfall leaves the tail rows with null OUTPUT columns). on_error=
        // 'null' turns a failed batch request into null OUTPUT columns for every buffered
        // row (an empty preds vector) instead of failing the job.
        std::vector<Row> preds;
        try {
            preds = provider_->predict_batch(features_batch);
        } catch (const std::exception&) {
            if (!null_on_error_) {
                throw;
            }
        }
        Batch<Row> emit_batch;
        std::size_t i = 0;
        visit_buffer_([&](const Record<Row>& rec) {
            Row out_row = rec.value();  // input columns (and __row_kind) through
            if (i < preds.size()) {
                for (const auto& oc : output_columns_) {
                    auto it = preds[i].values.find(oc);
                    out_row.values[oc] =
                        it != preds[i].values.end() ? it->second : clink::config::JsonValue{};
                }
            }
            if (rec.event_time().has_value()) {
                emit_batch.push(Record<Row>{std::move(out_row), *rec.event_time()});
            } else {
                emit_batch.push(Record<Row>{std::move(out_row)});
            }
            ++i;
        });
        clear_buffer_();
        if (!emit_batch.empty()) {
            out.emit_data(std::move(emit_batch));
        }
    }

    std::shared_ptr<ModelProvider> provider_;
    std::vector<std::string> feature_columns_;
    std::vector<std::string> output_columns_;
    std::size_t max_batch_size_;
    bool null_on_error_;
    std::shared_ptr<MemoryBudget> budget_;
    std::optional<BufferedList> budgeted_buffer_;
    std::vector<Record<Row>> buffer_;
};

// connector='queryable_state': state-as-table. A bounded source that
// snapshots another job's live queryable state through the coordinator's JSON scan
// route and emits one Row per entry (the served value document's fields
// become the row's columns). A SELECT or join over it reads the CURRENT
// aggregate values with no sink round-trip: one job's state is another
// job's table. The snapshot is taken once, at the first produce() - a
// bounded read of a moving target, consistent per subtask scan.
class QueryableStateSource final : public Source<Row> {
public:
    QueryableStateSource(std::string coordinator_host,
                         std::uint16_t coordinator_port,
                         std::string job_id,
                         std::string role,
                         std::string slot,
                         std::size_t limit,
                         std::size_t batch_size,
                         DeclaredNumericColumns numerics = {})
        : coordinator_host_(std::move(coordinator_host)),
          coordinator_port_(coordinator_port),
          job_id_(std::move(job_id)),
          role_(std::move(role)),
          slot_(std::move(slot)),
          limit_(limit),
          batch_size_(batch_size == 0 ? 256 : batch_size),
          numerics_(std::move(numerics)) {}

    [[nodiscard]] bool is_bounded() const noexcept override { return true; }

    bool produce(Emitter<Row>& out) override {
        if (done_) {
            return false;
        }
        done_ = true;
        clink::http::HttpClient client(coordinator_host_, coordinator_port_);
        client.present_cluster_token();
        auto resp = client.get("/api/v1/queryable_state/job/" + job_id_ + "/op/" + role_ +
                               "/json/" + slot_ + "/scan?limit=" + std::to_string(limit_));
        if (resp.status != 200) {
            throw std::runtime_error("queryable_state source: coordinator scan for job " + job_id_ +
                                     " op " + role_ + " returned status " +
                                     std::to_string(resp.status) +
                                     (resp.body.empty() ? std::string{} : (": " + resp.body)));
        }
        auto js = clink::config::parse(resp.body);
        if (!js.is_object() || !js.contains("entries") || !js.at("entries").is_array()) {
            throw std::runtime_error("queryable_state source: malformed scan response");
        }
        Batch<Row> batch;
        std::size_t in_batch = 0;
        for (const auto& entry : js.at("entries").as_array()) {
            if (!entry.is_object() || !entry.contains("value") || !entry.at("value").is_object()) {
                continue;
            }
            Row row;
            row.values = clink::sql::row_columns_from_json(entry.at("value").as_object());
            // A served value is JSON, where a whole double is a bare integer, so the
            // declared REAL, DOUBLE, BIGINT and INTEGER columns are coerced as the
            // JSON bridges do.
            numerics_.coerce(row);
            batch.push(Record<Row>{std::move(row)});
            if (++in_batch >= batch_size_) {
                out.emit_data(std::move(batch));
                batch = Batch<Row>{};
                in_batch = 0;
            }
        }
        if (in_batch != 0) {
            out.emit_data(std::move(batch));
        }
        return false;  // bounded: one snapshot, then EOS
    }

private:
    std::string coordinator_host_;
    std::uint16_t coordinator_port_;
    std::string job_id_;
    std::string role_;
    std::string slot_;
    std::size_t limit_;
    std::size_t batch_size_;
    DeclaredNumericColumns numerics_;
    bool done_{false};
};

namespace {

// row_bind_columns: the sink-boundary schema contract. Binds the SELECT's output
// columns POSITIONALLY to the sink table's declared columns: reads each field by
// its planner-side name (select), emits it under the declared name (sink), and
// drops everything else - a windowed aggregate's unprojected window bounds, a
// binder-synthesised _colN expression name, any internal field. Without it the
// JSON sink serialises the row's INTERNAL schema, which is not what the table
// declared. A field the row does not carry stays absent (the row path's
// convention for an absent value, distinct from an explicit null). __row_kind
// survives: it is the changelog tag the upsert/2PC sinks read, not a column.
//
// A columnar batch is bound without building rows: the same columns are
// selected, renamed and dropped on the sidecar, and the result carries the
// self-describing row_materialize_fn(), never the parent's closure through
// with_arrow, because the decoder's and the declared batcher's closures resolve
// their own declared names and would silently drop a renamed column. A sink that
// takes the sidecar (blackhole) then never sees a row; a row-only sink
// materialises once, in the sink instead of here.
class ColumnarRowBindOperator final : public Operator<Row, Row> {
public:
    ColumnarRowBindOperator(std::vector<std::string> select, std::vector<std::string> sink)
        : select_(std::move(select)), sink_(std::move(sink)) {
        select_names_.reserve(select_.size());
        sink_names_.reserve(sink_.size());
        for (std::size_t i = 0; i < select_.size(); ++i) {
            select_names_.emplace_back(select_[i]);
            sink_names_.emplace_back(sink_[i]);
            // A declared column named like an engine field: the self-describing
            // decode drops __source_partition from the values, and __row_kind
            // would meet the carried tag. The row path writes both as values, so
            // such a bind stays on the row path.
            if (sink_[i] == kSourcePartitionColumn || sink_[i] == kRowKindField) {
                sink_names_engine_field_ = true;
            }
        }
    }

    [[nodiscard]] bool supports_columnar() const noexcept override { return true; }

    bool process_columnar(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (sink_names_engine_field_ || !element.is_data() || !element.as_data().is_columnar()) {
            return false;
        }
        const auto& rb = element.as_data().arrow();
        if (!rb || rb->num_columns() < 1 ||
            dynamic_cast<const arrow::Int64Array*>(rb->column(0).get()) == nullptr) {
            return false;
        }
        const std::int64_t n = rb->num_rows();
        if (n == 0) {
            return true;  // suppress empty emission, as the columnar projection does
        }
        const auto& schema = *rb->schema();

        std::vector<std::shared_ptr<arrow::Field>> fields;
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        fields.reserve(select_.size() + 3);
        arrays.reserve(select_.size() + 3);

        // Event time rides through at position 0, so a materialised row keeps the
        // event time the row path copies off the record.
        fields.push_back(schema.field(0));
        arrays.push_back(rb->column(0));

        for (std::size_t i = 0; i < select_.size(); ++i) {
            // From index 1, as the row decode reads values: a user column named
            // event_time resolves to the user column, never to the timestamp.
            const int idx = clink::operators::expr_detail::value_field_index(schema, select_[i]);
            // The row decode never exposes the source partition as a value, so a
            // select name that matches it is absent there too.
            if (idx < 0 || select_[i] == kSourcePartitionColumn) {
                continue;  // the row path leaves the field absent
            }
            // The row decode keeps the LAST of two same-named value fields and the
            // lookup above found the first; decline rather than bind the wrong one.
            if (has_later_field(schema, idx)) {
                return false;
            }
            fields.push_back(arrow::field(sink_[i], schema.field(idx)->type(), /*nullable=*/true));
            arrays.push_back(rb->column(idx));
        }

        // The changelog tag, carried as the row path copies it. And the source
        // partition: metadata the row path keeps on the record, not a Row value
        // (the self-describing decode drops it from values), so carrying the
        // column changes nothing a sink reads.
        static const std::string kCarried[] = {std::string{kRowKindField},
                                               std::string{kSourcePartitionColumn}};
        for (const auto& carried : kCarried) {
            const int idx = clink::operators::expr_detail::value_field_index(schema, carried);
            if (idx < 0) {
                continue;
            }
            if (has_later_field(schema, idx)) {
                return false;
            }
            fields.push_back(schema.field(idx));
            arrays.push_back(rb->column(idx));
        }

        // Fields and arrays are moved into the batch so no local reference outlives
        // emit_data - see the TSan note in columnar_string_keyed_vector_source.hpp.
        auto out_rb =
            arrow::RecordBatch::Make(arrow::schema(std::move(fields)), n, std::move(arrays));
        // Defensive: row_materialize_fn() decodes only the supported column types,
        // and would hand a row consumer zero rows for anything else. The parent's
        // own closure may cope, so leave such a batch to the row path.
        if (!row_record_batch_supported(*out_rb)) {
            return false;
        }
        out.emit_data(
            Batch<Row>{std::move(out_rb), static_cast<std::size_t>(n), row_materialize_fn()});
        return true;
    }

    void process(const StreamElement<Row>& element, Emitter<Row>& out) override {
        if (element.is_data()) {
            const Batch<Row>& in_batch = element.as_data();
            Batch<Row> out_batch;
            for (const auto& record : in_batch) {
                Record<Row> out_rec =
                    record.event_time().has_value()
                        ? Record<Row>(bind_row(record.value()), *record.event_time())
                        : Record<Row>(bind_row(record.value()));
                // Engine-only source-split metadata survives the bind, as it
                // survives every value-mapping hop.
                if (auto p = record.source_partition(); p.has_value()) {
                    out_rec.set_source_partition(*p);
                }
                out_batch.push(std::move(out_rec));
            }
            out.emit_data(std::move(out_batch));
        } else if (element.is_watermark()) {
            this->on_watermark(element.as_watermark(), out);
        } else {
            this->on_barrier(element.as_barrier(), out);
        }
    }

    std::string name() const override { return "row_bind_columns"; }

private:
    // True when a value field after `idx` has the same name.
    static bool has_later_field(const arrow::Schema& schema, int idx) {
        const auto& name = schema.field(idx)->name();
        for (int j = idx + 1; j < schema.num_fields(); ++j) {
            if (schema.field(j)->name() == name) {
                return true;
            }
        }
        return false;
    }

    Row bind_row(const Row& r) const {
        Row out;
        for (std::size_t i = 0; i < select_names_.size(); ++i) {
            if (auto it = r.values.find(select_names_[i]); it != r.values.end()) {
                out.values[sink_names_[i]] = it->second;
            }
        }
        if (auto it = r.values.find(row_kind_name()); it != r.values.end()) {
            out.values[row_kind_name()] = it->second;
        }
        return out;
    }

    std::vector<std::string> select_;
    std::vector<std::string> sink_;
    // Interned once at build: the row path writes these into a Row per record.
    std::vector<clink::config::InternedName> select_names_;
    std::vector<clink::config::InternedName> sink_names_;
    bool sink_names_engine_field_{false};
};

}  // namespace

// The two retention params, read identically by every operator that can
// enforce a TTL. One place, so a future third param cannot be wired into
// three factories and forgotten in the fourth.
namespace {

struct TtlParams {
    std::int64_t ms{0};
    bool event_time{true};
};

TtlParams read_ttl_params(const BuildContext& ctx) {
    TtlParams p;
    p.ms = ctx.param_int64_or(kStateTtlMsParam, 0);
    p.event_time = ctx.param_or(kStateTtlDomainParam, "event_time") != "processing_time";
    return p;
}

}  // namespace

// The capability records of the connectors this file registers itself, so
// `clink --capabilities` and the delivery analyser know them as they know an
// impl's. Each field is read out of the factory below and the sink or source
// it builds. A sink's level is the floor the code holds to; none claims more
// than at-least-once, the level the analyser assumed while they had no record.
namespace {

void declare_sql_frontend_capabilities() {
    using clink::connectors::Boundedness;
    using clink::connectors::ConnectorCapabilities;
    using clink::connectors::DeliveryGuarantee;
    using clink::connectors::OffsetModel;

    // delta_row_sink: one Parquet data file per checkpoint interval, committed
    // as the next _delta_log version at the barrier. An interval replayed after
    // a recovery is committed again as a new version.
    clink::connectors::declare_connector(ConnectorCapabilities{
        .name = "delta",
        .version = "1",
        .is_source = false,
        .is_sink = true,
        .build_dependencies = {"arrow", "parquet", "aws-sdk-cpp (s3:// table roots)"},
        .formats = {"parquet"},
        .boundedness = Boundedness::Either,
        .replayable = false,
        .offset_model = OffsetModel::None,
        .checkpoint_integrated = true,
        .delivery = DeliveryGuarantee::AtLeastOnce,
        .transactional = false,
        .schema_evolution = false,
        .partition_discovery = false,
        .auth_methods = {"filesystem", "s3-credentials"},
        .tls = true,
        .backpressure = true,
        .retries = false,
        .timeout_options = {},
        .available_in_sql = true,
        .limitations = {"single-writer: SQL plans the sink on one subtask, and the factory "
                        "refuses a parallelism above 1",
                        "append-only: mode='upsert' is refused, and nothing updates, deletes, "
                        "merges or compacts the table",
                        "at-least-once: an interval replayed after a recovery is committed "
                        "again as a new version, so its rows can appear twice; "
                        "delivery_guarantee='exactly_once' is refused",
                        "partition_by is not honoured: the table is written unpartitioned",
                        "no endpoint_override, so an S3-compatible store on a custom endpoint "
                        "cannot be the table root",
                        "the sink must be the only sink on its chain: Dag::add_sink refuses "
                        "another sink beside it"},
    });

    // print_sink_row: one JSON line per row, written and flushed as it arrives,
    // so a recovery prints the rows since the last completed checkpoint again
    // and loses none.
    clink::connectors::declare_connector(ConnectorCapabilities{
        .name = "print",
        .version = "1",
        .is_source = false,
        .is_sink = true,
        .formats = {"json"},
        .boundedness = Boundedness::Either,
        .replayable = false,
        .offset_model = OffsetModel::None,
        .checkpoint_integrated = false,
        .delivery = DeliveryGuarantee::AtLeastOnce,
        .transactional = false,
        .backpressure = true,
        .available_in_sql = true,
        .limitations = {"a demo and debugging sink: one JSON line per row on the process's "
                        "stdout, so on a cluster each Worker prints the rows of its own "
                        "subtasks",
                        "a recovery prints the rows since the last completed checkpoint again"},
    });

    // collect_sink_row (src/embed/collect_hub.cpp): batches go to a per-engine
    // queue the host reads. The queue does not bound itself.
    clink::connectors::declare_connector(ConnectorCapabilities{
        .name = "collect",
        .version = "1",
        .is_source = false,
        .is_sink = true,
        .formats = {"arrow"},
        .boundedness = Boundedness::Either,
        .replayable = false,
        .offset_model = OffsetModel::None,
        .checkpoint_integrated = false,
        .delivery = DeliveryGuarantee::AtLeastOnce,
        .transactional = false,
        .backpressure = false,
        .available_in_sql = true,
        .limitations = {"embedded execution only (EmbeddedEngine, clink run, pyclink): the "
                        "factory refuses a job submitted to a cluster, which has no host "
                        "process to deliver to",
                        "one consumer per table, and the queue is unbounded: a host that does "
                        "not read holds every batch in memory",
                        "append-only unless the table sets changelog='true', which adds a "
                        "leading row_kind column",
                        "a restored run delivers the rows since the last completed checkpoint "
                        "again"},
    });

    // changelog_net_sink: nets the changelog by full-row multiplicity in state
    // written through to the chain's backend, then replaces the file at path
    // with the survivors when the input ends.
    clink::connectors::declare_connector(ConnectorCapabilities{
        .name = "changelog",
        .version = "1",
        .is_source = false,
        .is_sink = true,
        .formats = {"json"},
        .boundedness = Boundedness::Bounded,
        .replayable = false,
        .offset_model = OffsetModel::None,
        .checkpoint_integrated = true,
        .delivery = DeliveryGuarantee::AtLeastOnce,
        .transactional = false,
        .auth_methods = {"filesystem-permissions"},
        .backpressure = true,
        .available_in_sql = true,
        .limitations = {"writes the netted relation once, when the input ends, replacing the "
                        "file at path: an unbounded job never writes it",
                        "nets by full-row multiplicity, with no key",
                        "at parallelism above 1 each subtask writes <path>.<subtask>",
                        "the sink must be the only sink on its chain: Dag::add_sink refuses "
                        "another sink beside it"},
    });

    // queryable_state_row_source: one scan of another job's live state over
    // the Coordinator's HTTP route, by subtask 0 at its first produce. It keeps
    // no position, so a restart reads the state as it is then.
    clink::connectors::declare_connector(ConnectorCapabilities{
        .name = "queryable_state",
        .version = "1",
        .is_source = true,
        .is_sink = false,
        .formats = {"json"},
        .boundedness = Boundedness::Bounded,
        .replayable = false,
        .offset_model = OffsetModel::None,
        .checkpoint_integrated = false,
        .delivery = DeliveryGuarantee::NoDurableRestartGuarantee,
        .transactional = false,
        .auth_methods = {"none", "bearer-token"},
        .tls = false,
        .backpressure = true,
        .available_in_sql = true,
        .limitations = {"a bounded read of a moving target: each scan is consistent, but it "
                        "is not a point-in-time snapshot of the job",
                        "the scan is cut at limit (default 100000, the route's cap)",
                        "plain HTTP to the Coordinator; CLINK_AUTH_TOKEN, when set, is sent as "
                        "the bearer token",
                        "a restart reads the state as it is then, not as it was"},
    });
}

}  // namespace

void install(clink::plugin::PluginRegistry& reg) {
    // Announce the SQL frontend to the capability manifest. clink_core (which
    // renders the manifest) sits below clink_sql and cannot detect it with a
    // preprocessor check, and "is the frontend in this process" is the
    // question that actually matters to someone reading the manifest.
    clink::connectors::mark_sql_frontend_present();
    declare_sql_frontend_capabilities();

    // ---- CREATE FUNCTION ... LANGUAGE SQL ----
    // Expression-bodied scalar UDFs interpreted by the engine's own
    // expression evaluator - no wasm module, no C++ registration:
    //
    //   CREATE FUNCTION with_tax(amount BIGINT) RETURNS BIGINT
    //     AS 'amount + amount / 10' LANGUAGE SQL;
    //
    // The body parses through the normal expression path, lowers against a
    // synthetic table whose columns are the named parameters, compiles once
    // to the json_value_expr program, and registers as an ordinary scalar
    // function. The definition text IS the implementation, so it ships to
    // Workers verbatim (no packager) and reloads from the catalog.
    UdfLanguageRegistry::global().register_language(
        "sql", [](const UdfLanguageRegistry::FunctionDecl& decl) {
            if (decl.is_aggregate) {
                throw std::runtime_error(
                    "LANGUAGE sql supports scalar functions only (aggregates need a native "
                    "or wasm implementation)");
            }
            if (decl.definitions.size() != 1) {
                throw std::runtime_error("LANGUAGE sql expects exactly one AS '<expression>' body");
            }
            if (decl.arg_names.size() != decl.arg_types.size()) {
                throw std::runtime_error("LANGUAGE sql: malformed parameter list");
            }
            TableDef params;
            params.name = "__sql_udf_params";
            params.columns.reserve(decl.arg_types.size());
            for (std::size_t i = 0; i < decl.arg_types.size(); ++i) {
                if (decl.arg_names[i].empty()) {
                    throw std::runtime_error(
                        "LANGUAGE sql: every parameter must be named (the body references "
                        "parameters by name)");
                }
                params.columns.push_back(ColumnSpec{decl.arg_names[i], decl.arg_types[i]});
            }
            auto script = parse("SELECT " + decl.definitions[0]);
            if (script.statements.size() != 1 ||
                !std::holds_alternative<ast::SelectStmt>(script.statements[0])) {
                throw std::runtime_error("LANGUAGE sql: could not parse the function body: " +
                                         decl.definitions[0]);
            }
            auto& sel = std::get<ast::SelectStmt>(script.statements[0]);
            if (sel.target_list.size() != 1) {
                throw std::runtime_error("LANGUAGE sql: the body must be a single expression: " +
                                         decl.definitions[0]);
            }
            auto ir = lowering::value_expr(sel.target_list[0].expr, params, "");
            auto compiled = clink::operators::CompiledValueExpr::compile(ir);
            auto names = std::make_shared<const std::vector<std::string>>(decl.arg_names);
            ScalarFunctionRegistry::global().register_function(
                decl.name,
                decl.return_type,
                [compiled, names](
                    const std::vector<clink::config::JsonValue>& args) -> clink::config::JsonValue {
                    auto resolve = [&](const std::string& nm) -> clink::config::JsonValue {
                        for (std::size_t i = 0; i < names->size() && i < args.size(); ++i) {
                            if ((*names)[i] == nm) {
                                return args[i];
                            }
                        }
                        return clink::config::JsonValue{nullptr};
                    };
                    const clink::operators::ColumnLookup lookup{resolve};
                    return compiled.evaluate(lookup);
                });
        });

    // ---- Channel type ----
    register_row_channel(reg);

    // Row key extractor for parallelism > 1. Reads the synthetic
    // __key field that row_compute_key wrote, hashes it as int64.
    // The routing layer reduces modulo subtask count, so same-key
    // records land on the same subtask of a downstream keyed op
    // (window aggregate / interval join).
    reg.register_key_extractor<Row>("row_key", [](const Row& r) -> std::int64_t {
        auto it = r.values.find(kRowKeyField);
        if (it == r.values.end())
            return 0;
        // as_int(), NOT as_number(). __key holds a full 64-bit FNV fold, and as_number()
        // widens int64 to double, so everything below the 53-bit mantissa is lost. The
        // COLUMNAR companion below reads the Int64Array cell exactly, so the two carriers
        // of the SAME shuffle edge disagreed about where a key belongs: measured over
        // 100,000 keys, 99.4% changed value on the int64 -> double -> int64 round trip and
        // 74.5% landed on a different subtask at parallelism 4.
        //
        // A stream mixes carriers by design - the columnar JSON bridge falls back per
        // batch and, once damped, emits one columnar probe every 64 row batches - so a key
        // arriving on both split its group state across two subtasks and produced a
        // silently wrong aggregate. Routing parity between the two extractors is a
        // correctness requirement (see columnar_split.hpp), not an optimisation.
        if (it->second.is_number())
            return it->second.as_int();
        return hash_json_value(it->second);
    });

    // Columnar companion: read the same int64 partition keys straight from
    // the sidecar's __key column (appended by row_compute_key's columnar
    // path), so the keyed shuffle can split a columnar batch without
    // materialising rows. Routing parity with the row extractor above is
    // exact: __key is the int64 FNV hash itself, so the row path's
    // is_number() branch returns the identical value; a NULL cell mirrors
    // the row path's missing-field 0. nullopt (no sidecar / no __key /
    // unexpected column type) falls back to the row extractor.
    reg.register_columnar_key_extractor<Row>(
        "row_key", [](const Batch<Row>& b) -> std::optional<std::vector<std::int64_t>> {
            const auto& rb = b.arrow();
            if (!rb) {
                return std::nullopt;
            }
            const int ki = rb->schema()->GetFieldIndex(kRowKeyField);
            if (ki < 0) {
                return std::nullopt;
            }
            const auto* karr = dynamic_cast<const arrow::Int64Array*>(rb->column(ki).get());
            if (karr == nullptr) {
                return std::nullopt;
            }
            std::vector<std::int64_t> keys;
            keys.reserve(static_cast<std::size_t>(rb->num_rows()));
            for (std::int64_t i = 0; i < rb->num_rows(); ++i) {
                keys.push_back(karr->IsNull(i) ? 0 : karr->Value(i));
            }
            return keys;
        });

    // ---- Sources ----

    // queryable_state_row_source: state-as-table (see QueryableStateSource).
    //   coordinator_port (required): the Coordinator's HTTP port
    //   job_id (required): the job whose state to read
    //   coordinator_host (default 127.0.0.1), role (default the generic subtask
    //   role), slot (default 'agg'), limit (default 100000, the route cap),
    //   batch_size (default 256)
    reg.register_source<Row>(
        "queryable_state_row_source", [](const BuildContext& ctx) -> std::shared_ptr<Source<Row>> {
            auto coordinator_host = ctx.param_or("coordinator_host");
            if (coordinator_host.empty()) {
                coordinator_host = "127.0.0.1";
            }
            const auto coordinator_port = ctx.param_int64_or("coordinator_port", 0);
            if (coordinator_port <= 0 || coordinator_port > 65535) {
                throw std::runtime_error(
                    "queryable_state source: 'coordinator_port' param is required (the "
                    "Coordinator's "
                    "HTTP port)");
            }
            auto job_id = ctx.param_or("job_id");
            if (job_id.empty()) {
                throw std::runtime_error("queryable_state source: 'job_id' param is required");
            }
            auto role = ctx.param_or("role");
            if (role.empty()) {
                role = clink::cluster::kGenericSubtaskRole;
            }
            auto slot = ctx.param_or("slot");
            if (slot.empty()) {
                slot = "agg";
            }
            const auto limit = ctx.param_int64_or("limit", 100'000);
            const auto batch_size = ctx.param_int64_or("batch_size", 256);
            return read_on_first_subtask<Row>(
                ctx.subtask_idx,
                std::make_shared<QueryableStateSource>(
                    std::move(coordinator_host),
                    static_cast<std::uint16_t>(coordinator_port),
                    std::move(job_id),
                    std::move(role),
                    std::move(slot),
                    static_cast<std::size_t>(limit),
                    static_cast<std::size_t>(batch_size),
                    declared_numeric_columns(parse_row_schema(ctx.param_or("schema_columns")))));
        });

    // file_json_source: read NDJSON, emit one Row per line. When `path` names a
    // directory it reads every file directly under it (a DirectoryFileSource) in a
    // stable filename order, so a partitioned / full-refresh materialized-view backing
    // (a directory of files) can be read straight back into a downstream query. A plain
    // file path keeps the single-file FileSource.
    // Either is read on the first subtask only: at a parallelism above 1 each subtask
    // would read all of it (read_on_first_subtask).
    //   path (required): filesystem path (a file, or a directory to read wholesale)
    //   batch_size (default 256): lines per produce() batch
    reg.register_source<Row>(
        "file_json_source", [](const BuildContext& ctx) -> std::shared_ptr<Source<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("file_json_source: 'path' param is required");
            }
            auto batch_size = static_cast<std::size_t>(ctx.param_int64_or("batch_size", 256));
            // SQLOPT-4: the optimizer's projection pushdown narrows the read to
            // these columns (empty => keep all). Drop unprojected columns at
            // decode so a narrow query carries only what it needs downstream.
            std::vector<std::string> projected;
            {
                const auto csv = ctx.param_or("projected_columns");
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto c = csv.substr(pos, end - pos);
                    if (!c.empty())
                        projected.push_back(std::move(c));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
            }
            // #56: DECIMAL columns are tagged exact at ingestion.
            auto decimals = parse_decimal_columns(ctx.param_or("decimal_columns"));
            // Declared REAL, DOUBLE, BIGINT and INTEGER columns decode as the JSON
            // bridges decode them, from the schema_columns the planner gives every
            // Row source.
            // Without the param (a programmatic construction) the decode is as it
            // was.
            auto format = with_declared_numeric_columns(
                row_json_text_format_projected(std::move(decimals), std::move(projected)),
                parse_row_schema(ctx.param_or("schema_columns")));
            // A line the decode cannot read goes the way the table's
            // on_decode_error says, as it does on the connectors that decode
            // through the JSON bridge: 'drop' (the default) skips it, counts it
            // and says so in the log, and 'fail' stops the job. It used to be
            // skipped with no count and no word, so a file with a broken line
            // gave a result short of rows and nothing to say why.
            {
                const auto policy = json_decode_error_policy(
                    ctx.param_or("on_decode_error", "drop"), "file_json_source");
                auto reported = std::make_shared<std::atomic<std::uint64_t>>(0);
                format.decode = [decode = std::move(format.decode), policy, path, reported](
                                    std::string_view line) -> std::optional<Row> {
                    auto row = decode(line);
                    if (row.has_value() ||
                        line.find_first_not_of(" \t\r\n") == std::string_view::npos) {
                        return row;  // a row, or a blank line, which carries none
                    }
                    const std::string what =
                        "a line of " + path + " (" + std::to_string(line.size()) +
                        " bytes) is not a JSON object the row decoder can read: " +
                        why_json_is_not_a_row(line);
                    if (policy == JsonDecodeErrorPolicy::Fail) {
                        throw std::runtime_error(
                            "file_json_source: " + what +
                            ". on_decode_error='fail' stops here; set on_decode_error='drop' on "
                            "the table to skip such lines");
                    }
                    clink::metrics::connector::dropped_events_inc("file_json_source");
                    // The first few are named; after that the metric carries the count.
                    constexpr std::uint64_t kNamed = 5;
                    const auto seen = reported->fetch_add(1, std::memory_order_relaxed);
                    if (seen < kNamed) {
                        clink::log::warn("file_json_source",
                                         "skipped: " + what +
                                             ". Set on_decode_error='fail' on the table to stop "
                                             "the job on such a line instead");
                    } else if (seen == kNamed) {
                        clink::log::warn("file_json_source",
                                         "more lines of " + path +
                                             " are being skipped; each is counted in "
                                             "clink_connector_dropped_events_total");
                    }
                    return std::nullopt;
                };
            }
            std::error_code dir_ec;
            if (std::filesystem::is_directory(path, dir_ec)) {
                return read_on_first_subtask<Row>(
                    ctx.subtask_idx,
                    std::make_shared<DirectoryFileSource<Row>>(
                        path, std::move(format), batch_size, "file_json_source"));
            }
            return read_on_first_subtask<Row>(
                ctx.subtask_idx,
                std::make_shared<FileSource<Row>>(
                    path, std::move(format), batch_size, "file_json_source"));
        });

    // ---- Sinks ----

    // file_json_sink: write one Row per line as a JSON object.
    //   path (required): filesystem path
    //   append (default "false"): open in append mode if "true"
    //   write_mode=overwrite: atomically replace `path` on clean end-of-input (the
    //     full-refresh materialized-table mechanic; single-file, so parallelism 1).
    reg.register_sink<Row>(
        "file_json_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("file_json_sink: 'path' param is required");
            }
            const bool overwrite = ctx.param_or("write_mode", "") == "overwrite";
            if (overwrite && ctx.parallelism > 1) {
                throw std::runtime_error(
                    "file_json_sink: write_mode=overwrite requires parallelism 1 (a single output "
                    "file is swapped atomically); set the maintenance job parallelism to 1");
            }
            if (ctx.parallelism > 1) {
                path += "." + std::to_string(ctx.subtask_idx);
            }
            const bool append = ctx.param_or("append", "false") == "true";
            return std::make_shared<FileSink<Row>>(
                path,
                row_json_text_format_with_decimals(
                    parse_decimal_columns(ctx.param_or("decimal_columns")),
                    json_non_finite_param(ctx, "file_json_sink")),
                append,
                "file_json_sink",
                overwrite);
        });

    // file_2pc_sink_row: two-phase-commit file sink for the Row
    // channel. Wraps the general-purpose FileSink2PC<T> with the
    // row_json text format. Activated by mode='exactly_once' (Phase
    // 23). Records are staged per-checkpoint and atomically renamed
    // into a committed/ subdirectory once the coordinator confirms the
    // checkpoint is globally durable. Params:
    //   dir (required) - output directory; both staging/ and
    //                    committed/ subdirectories are created here.
    reg.register_sink<Row>(
        "file_2pc_sink_row", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            const auto dir = ctx.param_or("dir", ctx.param_or("path", ""));
            if (dir.empty()) {
                throw std::runtime_error("file_2pc_sink_row: 'dir' or 'path' is required");
            }
            auto sink = std::make_shared<FileSink2PC<Row>>(
                dir,
                row_json_text_format_with_decimals(
                    parse_decimal_columns(ctx.param_or("decimal_columns")),
                    json_non_finite_param(ctx, "file_2pc_sink_row")),
                ctx.subtask_idx,
                "file_2pc_sink_row");
            // Declare commit-group membership so the coordinator can
            // gate this sink's CommitCheckpoint on its group peers.
            if (auto cg = ctx.param_or("commit_group", ""); !cg.empty()) {
                sink->set_commit_group(cg);
            }
            return sink;
        });

    // ---- Typed-columnar Parquet for the Row channel ----
    //
    // connector='parquet' (format='json') tables. Each declared SQL
    // column becomes its own typed Arrow/Parquet column via the
    // schema-driven Row batcher, so the files are externally readable
    // field-by-field (pyarrow/duckdb/polars). The planner threads the
    // column schema in the "schema_columns" param (see row_columnar_batcher).

    // parquet_row_source: read a typed-columnar Parquet file into Rows.
    //   path (required), schema_columns (required for typed columns),
    //   projected_columns (optional, from the optimizer's projection
    //   pushdown): narrows the batcher to those columns, and the source
    //   reads ONLY them from the file - true Parquet column-skip.
    reg.register_source<Row>(
        "parquet_row_source", [](const BuildContext& ctx) -> std::shared_ptr<Source<Row>> {
            auto path = ctx.param_or("path");
            const auto prefix = ctx.param_or("prefix", "");
            if (path.empty() && prefix.empty()) {
                throw std::runtime_error(
                    "parquet_row_source: 'path' or 'prefix' param is required");
            }
            auto cols = projected_row_columns(parse_row_schema(ctx.param_or("schema_columns")),
                                              ctx.param_or("projected_columns"));
            // A prefix reads every matching file beneath a directory tree,
            // sharded round-robin across subtasks, as the int64 and string
            // Parquet sources do.
            if (!prefix.empty()) {
                MultiObjectParquetSource<Row>::Options o;
                o.prefix = prefix;
                o.subtask_idx = static_cast<int>(ctx.subtask_idx);
                o.parallelism = static_cast<int>(ctx.parallelism);
                o.recursive = ctx.param_or("recursive", "true") == "true";
                o.suffix = ctx.param_or("suffix", ".parquet");
                return std::make_shared<MultiObjectParquetSource<Row>>(
                    []() -> std::shared_ptr<arrow::fs::FileSystem> {
                        return std::make_shared<arrow::fs::LocalFileSystem>();
                    },
                    std::move(o),
                    make_row_columnar_arrow_batcher(std::move(cols)),
                    "parquet_row_source");
            }
            // A directory (what the rolling parquet_row_sink writes) reads every
            // part, with the same by-name projection as one file.
            if (auto dir =
                    make_local_parquet_directory_source<Row>(path,
                                                             ctx.subtask_idx,
                                                             ctx.parallelism,
                                                             make_row_columnar_arrow_batcher(cols),
                                                             "parquet_row_source")) {
                return dir;
            }
            // One file does not divide between subtasks (a directory or prefix does).
            return read_on_first_subtask<Row>(
                ctx.subtask_idx,
                std::make_shared<ParquetSource<Row>>(
                    path, make_row_columnar_arrow_batcher(std::move(cols)), "parquet_row_source"));
        });

    // parquet_row_sink: write Rows as one typed Parquet file per subtask.
    //   path (required), schema_columns (required for typed columns)
    reg.register_sink<Row>(
        "parquet_row_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            const auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("parquet_row_sink: 'path' param is required");
            }
            return make_local_parquet_rolling_sink<Row>(
                path,
                ctx.subtask_idx,
                ctx.parallelism,
                make_row_columnar_arrow_batcher(parse_row_schema(ctx.param_or("schema_columns"))),
                "parquet_row_sink");
        });

    // delta_row_sink: write Rows as a Delta Lake table (Parquet data files + the
    // _delta_log transaction log) at a local path or s3:// URI. Append-only,
    // single-writer, at-least-once (see delta_row_sink.hpp). One commit per
    // checkpoint interval.
    //   path / table_root (required), schema_columns (required for typed columns)
    reg.register_sink<Row>(
        "delta_row_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                path = ctx.param_or("table_root");
            }
            if (path.empty()) {
                throw std::runtime_error("delta_row_sink: 'path' (the table root) is required");
            }
            if (ctx.parallelism > 1) {
                // Only subtask 0 writes; the others would drop their rows.
                throw std::runtime_error(
                    "delta_row_sink: a single-writer table sink, so it requires parallelism 1 "
                    "(a subtask beside the writer would drop its share of the rows); give the "
                    "sink operator parallelism 1, as SQL plans it");
            }
            DeltaRowSinkOptions o;
            o.table_root = path;
            o.batcher =
                make_row_columnar_arrow_batcher(parse_row_schema(ctx.param_or("schema_columns")));
            o.subtask_idx = ctx.subtask_idx;
            o.name = "delta_row_sink";
            return std::make_shared<DeltaRowSink>(std::move(o));
        });

    // parquet_row_2pc_sink: transactional typed-columnar Parquet
    // (delivery_guarantee='exactly_once'). Staged per checkpoint and
    // atomically committed when the checkpoint is globally durable.
    //   dir|path (required), schema_columns (required for typed columns)
    reg.register_sink<Row>(
        "parquet_row_2pc_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            const auto dir = ctx.param_or("dir", ctx.param_or("path", ""));
            if (dir.empty()) {
                throw std::runtime_error("parquet_row_2pc_sink: 'dir' or 'path' is required");
            }
            auto sink = std::make_shared<ParquetSink2PC<Row>>(
                dir,
                make_row_columnar_arrow_batcher(parse_row_schema(ctx.param_or("schema_columns"))),
                ctx.subtask_idx,
                parquet::Compression::ZSTD,
                "parquet_row_2pc_sink");
            if (auto cg = ctx.param_or("commit_group", ""); !cg.empty()) {
                sink->set_commit_group(cg);
            }
            return sink;
        });

    // file_json_upsert_sink: in-memory upsert table flushed to an
    // NDJSON file on EOS. Reads __row_kind from each Row; 'insert'
    // (default) overwrites by primary key, 'delete' erases.
    //   path (required)
    //   primary_key (required, CSV)
    reg.register_sink<Row>(
        "file_json_upsert_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("file_json_upsert_sink: 'path' param is required");
            }
            if (ctx.parallelism > 1) {
                path += "." + std::to_string(ctx.subtask_idx);
            }
            auto pk_csv = ctx.param_or("primary_key", "");
            if (pk_csv.empty()) {
                throw std::runtime_error("file_json_upsert_sink: 'primary_key' is required");
            }
            std::vector<std::string> pk;
            std::size_t pos = 0;
            while (pos <= pk_csv.size()) {
                auto end = pk_csv.find(',', pos);
                if (end == std::string::npos)
                    end = pk_csv.size();
                auto k = pk_csv.substr(pos, end - pos);
                auto a = k.find_first_not_of(" \t");
                auto b = k.find_last_not_of(" \t");
                if (a != std::string::npos)
                    pk.push_back(k.substr(a, b - a + 1));
                if (end == pk_csv.size())
                    break;
                pos = end + 1;
            }
            return std::make_shared<FileJsonUpsertSink>(
                std::move(path),
                std::move(pk),
                parse_decimal_columns(ctx.param_or("decimal_columns")),
                json_non_finite_param(ctx, "file_json_upsert_sink"));
        });

    // changelog_net_sink: nets a changelog stream (insert/delete/update_*) into
    // its final relation by full-row multiplicity (no primary key), then writes
    // the survivors on flush. For changelog outputs with no natural key.
    //   path (required)
    reg.register_sink<Row>(
        "changelog_net_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("changelog_net_sink: 'path' param is required");
            }
            if (ctx.parallelism > 1) {
                path += "." + std::to_string(ctx.subtask_idx);
            }
            return std::make_shared<ChangelogNetSink>(
                std::move(path),
                parse_decimal_columns(ctx.param_or("decimal_columns")),
                json_non_finite_param(ctx, "changelog_net_sink"));
        });

    // partition_file_sink: writes one JSON file per distinct value of the
    // partition_by column (<path>.<key>). Params: path, partition_by.
    reg.register_sink<Row>(
        "partition_file_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("partition_file_sink: 'path' param is required");
            }
            auto partition_by = ctx.param_or("partition_by");
            if (partition_by.empty()) {
                throw std::runtime_error("partition_file_sink: 'partition_by' param is required");
            }
            if (ctx.parallelism > 1) {
                path += "." + std::to_string(ctx.subtask_idx);
            }
            return std::make_shared<PartitionedJsonSink>(
                std::move(path),
                std::move(partition_by),
                parse_decimal_columns(ctx.param_or("decimal_columns")),
                json_non_finite_param(ctx, "partition_file_sink"));
        });

    // partition_overwrite_sink: the full-refresh partitioned backing (materialized
    // tables with partition_by). Writes one file per partition value into
    // <path>.staging/ and publishes the whole partitioned set (replacing <path>,
    // remove then rename) on clean end-of-input. Single output set, so parallelism 1. Params:
    // path (a directory), partition_by (csv).
    reg.register_sink<Row>(
        "partition_overwrite_sink", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            auto path = ctx.param_or("path");
            if (path.empty()) {
                throw std::runtime_error("partition_overwrite_sink: 'path' param is required");
            }
            const auto partition_by = ctx.param_or("partition_by");
            if (partition_by.empty()) {
                throw std::runtime_error(
                    "partition_overwrite_sink: 'partition_by' param is required");
            }
            if (ctx.parallelism > 1) {
                throw std::runtime_error(
                    "partition_overwrite_sink: requires parallelism 1 (a single partitioned set "
                    "is published atomically)");
            }
            std::vector<std::string> cols;
            std::size_t start = 0;
            while (start <= partition_by.size()) {
                const auto comma = partition_by.find(',', start);
                const auto end = comma == std::string::npos ? partition_by.size() : comma;
                auto c = partition_by.substr(start, end - start);
                const auto a = c.find_first_not_of(" \t");
                const auto b = c.find_last_not_of(" \t");
                if (a != std::string::npos) {
                    cols.push_back(c.substr(a, b - a + 1));
                }
                if (comma == std::string::npos) {
                    break;
                }
                start = comma + 1;
            }
            return std::make_shared<PartitionOverwriteSink>(
                std::move(path),
                std::move(cols),
                parse_decimal_columns(ctx.param_or("decimal_columns")),
                json_non_finite_param(ctx, "partition_overwrite_sink"));
        });

    // blackhole_sink_row: discard sink - counts then drops every row (the
    // runner's records_in metric still tallies them). connector='blackhole' maps
    // here (row_sink_binding_for). Lets a pipeline run without sink I/O so a
    // benchmark measures the engine, not the output connector; also handy for
    // driving a job whose output is irrelevant. No params.
    reg.register_sink<Row>("blackhole_sink_row",
                           [](const BuildContext& /*ctx*/) -> std::shared_ptr<Sink<Row>> {
                               return std::make_shared<BlackholeRowSink>();
                           });

    // print_sink_row: line-per-record JSON to stdout - the demo/debug sink
    // behind the embedded runner's bare-SELECT output. connector='print' maps
    // here (row_sink_binding_for). Append rows print as plain JSON objects;
    // changelog rows stay readable: a non-insert __row_kind prefixes the line
    // (-U / +U / -D) and the marker field itself is stripped from the printed
    // object. One fwrite per line keeps concurrent subtasks' lines whole, and
    // each record flushes immediately (a demo sink favours promptness over
    // throughput). Params: json_non_finite (optional, 'null' or 'string').
    reg.register_sink<Row>(
        "print_sink_row", [](const BuildContext& ctx) -> std::shared_ptr<Sink<Row>> {
            const auto non_finite = json_non_finite_param(ctx, "print_sink_row");
            return std::make_shared<FunctionSink<Row>>(
                [non_finite](const Row& row) {
                    std::string prefix;
                    auto vals = clink::sql::to_json_object(row.values);
                    if (auto it = vals.find(std::string{kRowKindField}); it != vals.end()) {
                        const std::string kind =
                            it->second.is_string() ? it->second.as_string() : std::string{};
                        if (kind == kRowKindDelete) {
                            prefix = "-D ";
                        } else if (kind == kRowKindUpdateBefore) {
                            prefix = "-U ";
                        } else if (kind == kRowKindUpdateAfter) {
                            prefix = "+U ";
                        }
                        vals.erase(it);
                    }
                    const std::string line =
                        prefix +
                        clink::config::serialize_output(
                            clink::config::JsonValue{clink::config::JsonObject{std::move(vals)}},
                            non_finite) +
                        "\n";
                    std::fwrite(line.data(), 1, line.size(), stdout);
                    std::fflush(stdout);
                },
                "print_sink_row");
        });

    // print_sink_string: the same sink for a table of text lines, which a bare
    // SELECT over a single-TEXT-column table produces. Each record is printed
    // as it is, one fwrite per line, flushed as it arrives.
    reg.register_sink<std::string>(
        "print_sink_string", [](const BuildContext& /*ctx*/) -> std::shared_ptr<Sink<std::string>> {
            return std::make_shared<FunctionSink<std::string>>(
                [](const std::string& record) {
                    const std::string line = record + "\n";
                    std::fwrite(line.data(), 1, line.size(), stdout);
                    std::fflush(stdout);
                },
                "print_sink_string");
        });

    // ---- Operators ----

    // assign_timestamps_row: extract the event-time column from each
    // Row and emit watermarks. Params:
    //   column (required): name of the timestamp column. The column
    //                      value must be a JSON integer carrying
    //                      milliseconds-since-epoch (ISO-string parsing
    //                      follows in a later phase).
    //   out_of_order_ms (default 0): bounded out-of-orderness lag in
    //                      milliseconds. 0 -> monotonic watermarks.
    //   idle_timeout_ms (default 0): mark the source / a quiet partition idle
    //                      after this many ms of no records, so it stops pinning
    //                      the watermark. 0 disables idleness.
    //
    // The op is a pure pass-through for record values - the only
    // observable effect downstream is watermark emission.
    reg.register_operator<Row, Row>(
        "assign_timestamps_row",
        [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto column = ctx.param_or("column", "");
            if (column.empty()) {
                throw std::runtime_error("assign_timestamps_row: 'column' param is required");
            }
            const auto bound_ms = ctx.param_int64_or("out_of_order_ms", 0);
            auto extractor = [column](const Row& r) -> EventTime {
                auto it = r.values.find(column);
                if (it == r.values.end() || it->second.is_null()) {
                    return EventTime::min();
                }
                if (it->second.is_number()) {
                    return EventTime{event_time_of(it->second)};
                }
                if (it->second.is_string()) {
                    try {
                        return EventTime{
                            static_cast<std::int64_t>(std::stoll(it->second.as_string()))};
                    } catch (...) {
                        return EventTime::min();
                    }
                }
                return EventTime::min();
            };
            // Per-partition (per-source-split) watermarking: tracks event time
            // PER Kafka partition (Record::source_partition, set by the source)
            // and emits the MIN across partitions, so one subtask reading
            // several interleaved partitions does not race its watermark to the
            // fastest partition (which would mark slower partitions' in-window
            // records late -> wrong windowed results). Degrades to a single
            // global max for non-partitioned sources (file / generator), so
            // their behaviour is unchanged. Handles bound==0 (min, no lateness)
            // and bound>0 (min - lateness) uniformly.
            auto strategy = std::make_unique<PartitionAwareBoundedOutOfOrdernessStrategy<Row>>(
                std::chrono::milliseconds(bound_ms < 0 ? 0 : bound_ms));
            auto op = std::make_shared<WatermarkAssignerOperator<Row>>(
                std::move(extractor), std::move(strategy), "assign_timestamps_row");
            // Columnar fast path: read the event-time column straight from the
            // Arrow sidecar so a Parquet/file-sourced windowed query keeps the
            // stream columnar through the assigner (the window op then folds it
            // column-at-a-time). Mirrors the row `extractor` byte-for-byte:
            // number -> ms, numeric string -> ms, null/other -> EventTime::min().
            // Only triggers on columnar batches, which today come only from
            // non-partitioned sources, so the loss of source_partition matches
            // those sources' row-path behaviour (single global watermark).
            op->with_columnar_event_times(
                [column](const arrow::RecordBatch& rb, std::vector<EventTime>& out) -> bool {
                    const int idx = rb.schema()->GetFieldIndex(column);
                    if (idx < 0) {
                        return false;  // column absent -> fall back to the row path
                    }
                    const auto type = rb.schema()->field(idx)->type();
                    const auto& arr = *rb.column(idx);
                    // Precedence MUST match process(): a record's own inline
                    // event_time (the sidecar "event_time" column 0, what
                    // materialize sets) wins; the declared event_time_column is
                    // only the fallback when the inline value is unset. Otherwise
                    // a batch whose column-0 sidecar is populated AND differs from
                    // the named column would watermark differently on the two
                    // paths (the row path's all-timestamped fast path reads the
                    // inline value). Column 0 is the int64 arrow_event_time_field.
                    const arrow::Int64Array* et0 =
                        rb.num_columns() > 0
                            ? dynamic_cast<const arrow::Int64Array*>(rb.column(0).get())
                            : nullptr;
                    const std::int64_t n = rb.num_rows();
                    out.resize(static_cast<std::size_t>(n));
                    for (std::int64_t i = 0; i < n; ++i) {
                        if (et0 != nullptr) {
                            if (auto et = clink::detail::read_event_time(*et0, i); et.has_value()) {
                                out[static_cast<std::size_t>(i)] = *et;  // inline event_time wins
                                continue;
                            }
                        }
                        const auto v = row_columnar_detail::read_cell(type, arr, i);
                        if (v.is_number()) {
                            out[static_cast<std::size_t>(i)] = EventTime{event_time_of(v)};
                        } else if (v.is_string()) {
                            try {
                                out[static_cast<std::size_t>(i)] =
                                    EventTime{static_cast<std::int64_t>(std::stoll(v.as_string()))};
                            } catch (...) {
                                out[static_cast<std::size_t>(i)] = EventTime::min();
                            }
                        } else {
                            out[static_cast<std::size_t>(i)] = EventTime::min();  // null / other
                        }
                    }
                    return true;
                });
            // Per-partition columnar watermarking: read the engine-only
            // __source_partition sidecar column (attached by
            // json_string_to_row_columnar for a partitioned Kafka source) so the
            // partition-aware strategy tracks per partition on the columnar fast
            // path, matching the row path. Absent (e.g. a Parquet source) -> all
            // unset -> a single global watermark, which is correct for a
            // non-partitioned source.
            op->with_columnar_partitions([](const arrow::RecordBatch& rb,
                                            std::vector<std::optional<std::int32_t>>& out) -> bool {
                const int idx = rb.schema()->GetFieldIndex(kSourcePartitionColumn);
                const std::int64_t n = rb.num_rows();
                out.assign(static_cast<std::size_t>(n), std::nullopt);
                if (idx < 0) {
                    return true;  // no partition column -> global watermark
                }
                const auto* p_arr = dynamic_cast<const arrow::Int32Array*>(rb.column(idx).get());
                if (p_arr == nullptr) {
                    return true;
                }
                for (std::int64_t i = 0; i < n; ++i) {
                    if (!p_arr->IsNull(i)) {
                        out[static_cast<std::size_t>(i)] = p_arr->Value(i);
                    }
                }
                return true;
            });
            // Idleness: when set, a source (or one of its partitions) that goes
            // quiet for this long stops pinning the watermark - the assigner
            // emits a stream-level idle marker and excludes quiet partitions from
            // the partition-aware min, so downstream windows keep firing. 0
            // (default) disables it (a quiet partition pins the watermark, the
            // pre-existing behaviour).
            if (const auto idle_ms = ctx.param_int64_or("idle_timeout_ms", 0); idle_ms > 0) {
                op->with_idleness(std::chrono::milliseconds(idle_ms));
            }
            // Its subtask index tags the watermark progress it checkpoints, so
            // a restore takes back its own and not its peers'.
            op->with_subtask_index(static_cast<std::uint32_t>(ctx.subtask_idx));
            return op;
        });

    // What a JSON bridge does with a record its decode refuses, from the params
    // the planner forwards: on_decode_error (the source table's option, 'drop'
    // when absent), the table's name and the source operator's, for the error
    // and the dead-letter report.
    const auto refusals_of = [](const BuildContext& ctx, const char* who) {
        return JsonRowRefusals{
            json_decode_error_policy(ctx.param_or("on_decode_error", "drop"), who),
            ctx.param_or("table", ""),
            ctx.param_or("source", "")};
    };

    // json_string_to_row: bridge from the string channel (raw NDJSON
    // payload) to the Row channel. Used by the SQL planner when a
    // Row-typed table is backed by a string-typed connector (e.g.
    // kafka_source_string). A record that is not a JSON object the decode can
    // read is skipped and reported to the dead-letter queue, or under
    // on_decode_error='fail' fails the subtask; an empty payload carries no row
    // and is skipped. Such a record used to become a row of nulls.
    reg.register_operator<std::string, Row>(
        "json_string_to_row",
        [refusals_of](const BuildContext& ctx) -> std::shared_ptr<Operator<std::string, Row>> {
            // Schema-aware when the planner passes the table's typed columns:
            // declared DECIMAL columns are ingested exactly and quantised to their
            // scale, declared FLOAT columns are rounded to float precision. Without
            // the param (a programmatic or legacy construction) this is exactly
            // row_json_text_format, as before.
            //
            // The columnar decoder is written against THIS decode, so the two
            // carriers must derive their coercion from the same place; hence both
            // read the same schema_columns param.
            return std::make_shared<JsonStringToRowOperator>(
                row_json_text_format_for_columns(parse_row_schema(ctx.param_or("schema_columns"))),
                refusals_of(ctx, "json_string_to_row"));
        });

    // json_string_to_row_columnar: Wave 2 increment 1. Same decode as
    // json_string_to_row, but attaches a typed Arrow sidecar (built from the
    // schema_columns param) so the columnar fast paths fire on the Kafka path
    // instead of staying dormant. Emits a columnar batch only when every record
    // round-trips exactly; otherwise falls back to the row-form decode, so it
    // is byte-equivalent to json_string_to_row in every case. The SQL planner
    // emits this in place of json_string_to_row when a kafka table sets the
    // columnar_decode WITH-option.
    reg.register_operator<std::string, Row>(
        "json_string_to_row_columnar",
        [refusals_of](const BuildContext& ctx) -> std::shared_ptr<Operator<std::string, Row>> {
            // schema_columns stays the FULL declared schema - the faithfulness gate needs
            // it - while projected_columns (optional) narrows only what gets built. See
            // the operator's constructor comment for why narrowing the schema instead
            // would disable the columnar path rather than speed it up.
            auto op = std::make_shared<JsonStringToRowColumnarOperator>(
                parse_row_schema(ctx.param_or("schema_columns"), admitted_row_layout(ctx)),
                projection_from_csv(ctx.param_or("projected_columns", "")));
            op->set_refusals(refusals_of(ctx, "json_string_to_row_columnar"));
            return op;
        });

    // row_to_json_string: bridge from the Row channel back to the
    // string channel for sinks that consume std::string (kafka_sink_
    // string). Encodes each Row as a single-line JSON object. Params:
    // json_non_finite (optional): how a NaN or infinity is written, 'null'
    // (default) or 'string'. The planner forwards the sink table's option.
    // non_finite_form='tagged' (optional) instead writes the tagged form clink's
    // own parser reads back as the double, for a sink that hands the JSON to
    // clink's Avro or Protobuf encoder rather than to a reader outside clink;
    // the planner sets it for those formats. Any other value fails the build.
    reg.register_operator<Row, std::string>(
        "row_to_json_string",
        [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, std::string>> {
            auto non_finite = json_non_finite_param(ctx, "row_to_json_string");
            if (const auto form = ctx.param_or("non_finite_form"); form == "tagged") {
                non_finite = clink::config::NonFinite::Tagged;
            } else if (!form.empty()) {
                throw std::invalid_argument("row_to_json_string: non_finite_form='" + form +
                                            "' is not 'tagged'");
            }
            auto fmt = std::make_shared<clink::TextFormat<Row>>(row_json_text_format(non_finite));
            return std::make_shared<MapOperator<Row, std::string>>(
                [fmt](const Row& r) -> std::string { return fmt->encode(r); },
                "row_to_json_string");
        });

    // row_compute_key: writes the routing token for the named columns into
    // the synthetic __key field that the "row_key" extractor reads. The
    // SQL planner emits this Map immediately upstream of every keyed
    // op (window aggregate, interval join) so hash routing partitions
    // by the SQL key columns at parallelism > 1, and the token is chosen
    // so the routing key group is the key group of the operator's state
    // key (see routing_key_for_group).
    //
    // Params:
    //   columns - CSV list of source column names, in the order the keyed
    //             operator builds its state key from them.
    //   column  - single-column shortcut for the common case; equivalent
    //             to columns=<col>.
    reg.register_operator<Row, Row>(
        "row_compute_key", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            std::vector<std::string> columns;
            auto csv = ctx.param_or("columns", "");
            if (csv.empty()) {
                csv = ctx.param_or("column", "");
            }
            std::size_t pos = 0;
            while (pos <= csv.size()) {
                auto end = csv.find(',', pos);
                if (end == std::string::npos)
                    end = csv.size();
                auto k = csv.substr(pos, end - pos);
                if (!k.empty())
                    columns.push_back(std::move(k));
                if (end == csv.size())
                    break;
                pos = end + 1;
            }
            if (columns.empty()) {
                throw std::runtime_error(
                    "row_compute_key: 'columns' (or 'column') param is required");
            }
            // Columnar-native: appends __key to the Arrow sidecar so the keyed
            // shuffle stays columnar; identical FNV-1a key on the row fallback.
            return std::make_shared<ColumnarRowComputeKeyOp>(std::move(columns));
        });

    // identity_row: passthrough. SQL planner emits this for SELECT *
    // when no real projection is needed.
    reg.register_operator<Row, Row>("identity_row",
                                    [](const BuildContext&) -> std::shared_ptr<Operator<Row, Row>> {
                                        return std::make_shared<MapOperator<Row, Row>>(
                                            [](const Row& r) { return r; }, "identity_row");
                                    });

    // row_bind_columns: the sink-boundary schema contract. Params:
    // select_columns (the SELECT's output names) and sink_columns (the table's
    // declared names), bound positionally. See ColumnarRowBindOperator.
    reg.register_operator<Row, Row>(
        "row_bind_columns", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto from = projection_from_csv(ctx.param_or("select_columns", ""));
            auto to = projection_from_csv(ctx.param_or("sink_columns", ""));
            if (from.empty() || from.size() != to.size()) {
                throw std::runtime_error(
                    "row_bind_columns: select_columns and sink_columns must be non-empty "
                    "and the same length (got " +
                    std::to_string(from.size()) + " and " + std::to_string(to.size()) + ")");
            }
            return std::make_shared<ColumnarRowBindOperator>(std::move(from), std::move(to));
        });

    // SQL-native AI: ml_predict_row. Builds the model provider from the namespaced
    // model.* params (provider / endpoint / task / ...) via ModelProviderRegistry,
    // injecting the query-level feature/output column lists so the provider knows the
    // request / response shape. Params: model_name, feature_columns (DESCRIPTOR cols),
    // output_columns (model OUTPUT cols), output_schema, model.<k> provider config.
    reg.register_operator<Row, Row>(
        "ml_predict_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t start = 0;
                while (start <= csv.size()) {
                    const auto comma = csv.find(',', start);
                    if (comma == std::string::npos) {
                        if (start < csv.size()) {
                            out.push_back(csv.substr(start));
                        }
                        break;
                    }
                    out.push_back(csv.substr(start, comma - start));
                    start = comma + 1;
                }
                return out;
            };
            const auto feature_cols = split_csv(ctx.param_or("feature_columns", ""));
            const auto output_cols = split_csv(ctx.param_or("output_columns", ""));
            // Reconstruct the provider options from the namespaced model.* params.
            std::map<std::string, std::string> opts;
            const std::string prefix = "model.";
            for (const auto& [k, v] : ctx.params) {
                if (k.rfind(prefix, 0) == 0) {
                    opts[k.substr(prefix.size())] = v;
                }
            }
            // Hand the provider the request/response shape (feature + output columns).
            opts["feature_columns"] = ctx.param_or("feature_columns", "");
            opts["output_columns"] = ctx.param_or("output_columns", "");
            opts["output_schema"] = ctx.param_or("output_schema", "");
            const auto it = opts.find("provider");
            if (it == opts.end() || it->second.empty()) {
                throw std::runtime_error(
                    "ml_predict_row: model has no 'provider' (set it in CREATE MODEL WITH)");
            }
            auto provider = ModelProviderRegistry::global().create(it->second, opts);
            // on_error policy (model WITH-option): 'fail' (default) lets a failed
            // inference propagate and fail the job; 'null' emits the row with null OUTPUT
            // columns instead so a flaky endpoint does not kill a long-running job.
            // Applies uniformly to all three ml_predict operators.
            const bool null_on_error =
                opts.find("on_error") != opts.end() && opts.at("on_error") == "null";
            // Batching takes priority: a model declaring max_batch_size > 1 sends the
            // whole buffer in one request (best for a batch-capable endpoint), which
            // beats many concurrent single requests. Then the async path (concurrent
            // per-row); then the synchronous flatmap. The choice is made here from the
            // actual provider, so the physical plan stays provider-agnostic.
            if (provider->max_batch_size() > 1) {
                const std::size_t mb = provider->max_batch_size();
                return std::make_shared<MlPredictBatchRowOp>(
                    std::move(provider), feature_cols, output_cols, mb, null_on_error);
            }
            // An async provider (a slow-I/O model such as an HTTP endpoint) drives many
            // inferences at once on the AsyncLookupOperator; a synchronous provider (a
            // CPU-bound local model) uses the one-at-a-time flatmap. The provider knows
            // which it is (is_async()), so the choice is made here at build time and the
            // physical plan stays provider-agnostic.
            if (provider->is_async()) {
                const std::size_t max_in_flight =
                    static_cast<std::size_t>(ctx.param_int64_or("max_in_flight", 64));
                const bool ordered = ctx.param_or("ordered", "true") != "false";
                const std::size_t pool_threads =
                    static_cast<std::size_t>(ctx.param_int64_or("async_threads", 16));
                // The operator owns the pool; predict() is run on it with many calls in
                // flight (the provider guarantees predict() is concurrency-safe when
                // is_async()). shared_ptr so every in-flight coroutine keeps it alive.
                auto pool = std::make_shared<clink::async::ThreadPoolCompletionExecutor>(
                    pool_threads == 0 ? 1 : pool_threads);
                auto lookup = [provider, pool, feature_cols, output_cols, null_on_error](
                                  const Row& in_ref) -> clink::async::Task<Row> {
                    // Copy the input row before the coroutine can suspend: the source
                    // record does not outlive process(), but the coroutine is driven
                    // later, so nothing may reference `in_ref` past the first co_await.
                    Row row = in_ref;
                    Row features;
                    for (const auto& c : feature_cols) {
                        auto fit = row.values.find(c);
                        if (fit != row.values.end()) {
                            features.values[c] = fit->second;
                        }
                    }
                    // Run the blocking inference on the pool and await it nudge-safely:
                    // the worker flips ready (release), the OPERATOR thread (the only one
                    // that resumes this coroutine) polls it (acquire) via suspend_always,
                    // so there is no cross-thread coroutine resume and no nested-coroutine
                    // hazard. This is a single coroutine, driven directly by the operator.
                    struct Call {
                        std::atomic<bool> ready{false};
                        Row result;
                        std::exception_ptr err;
                    };
                    auto call = std::make_shared<Call>();
                    pool->submit_blocking([provider, call, features]() {
                        try {
                            call->result = provider->predict(features);
                        } catch (...) {
                            call->err = std::current_exception();
                        }
                        call->ready.store(true, std::memory_order_release);
                    });
                    while (!call->ready.load(std::memory_order_acquire)) {
                        co_await std::suspend_always{};
                    }
                    if (call->err && !null_on_error) {
                        std::rethrow_exception(call->err);
                    }
                    // On error under the 'null' policy, call->result stays empty, so every
                    // OUTPUT column merges to null below.
                    for (const auto& oc : output_cols) {
                        auto pit = call->result.values.find(oc);
                        row.values[oc] = pit != call->result.values.end()
                                             ? pit->second
                                             : clink::config::JsonValue{};
                    }
                    co_return row;
                };
                return std::make_shared<AsyncLookupOperator<Row, Row>>(
                    std::move(lookup), max_in_flight, ordered, "async_ml_predict_row");
            }
            return std::make_shared<MlPredictRowOp>(
                std::move(provider), feature_cols, output_cols, null_on_error);
        });

    // async_lookup_row. Drives a registered
    // AsyncLookupFn against Row input via AsyncLookupOperator<Row, Row>.
    // Params:
    //   function_name (required) - key in AsyncFunctionRegistry::global()
    //   max_in_flight (optional)  - default 64
    //   ordered (optional)        - default "true"
    // SQL-frontend wiring is shipped: the binder lowers an async UDF
    // call to a LogicalAsyncMap (binder.cpp detect_async_lookup) and the
    // physical planner emits this op (physical_plan.cpp). Users may also
    // construct the JobGraphSpec entry directly.
    reg.register_operator<Row, Row>(
        "async_lookup_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto fn_name = ctx.param_or("function_name", "");
            if (fn_name.empty()) {
                throw std::runtime_error("async_lookup_row: 'function_name' param is required");
            }
            auto fn = AsyncFunctionRegistry::global().lookup(fn_name);
            if (!fn) {
                throw std::runtime_error("async_lookup_row: function '" + fn_name +
                                         "' is not registered in AsyncFunctionRegistry::global()");
            }
            const auto max_in_flight_str = ctx.param_or("max_in_flight", "64");
            const std::size_t max_in_flight =
                static_cast<std::size_t>(std::stoull(max_in_flight_str));
            const auto ordered_str = ctx.param_or("ordered", "true");
            const bool ordered = (ordered_str != "false" && ordered_str != "0");
            return std::make_shared<AsyncLookupOperator<Row, Row>>(
                std::move(fn), max_in_flight, ordered, "async_lookup_row");
        });

    // SQLOPT PTF: process_table_function_row. Resolves a registered keyed
    // Row->Rows KeyedProcessFunction by name and wraps it in the keyed adapter.
    // PARTITION BY columns build the per-key string key (\x1f-joined serialised
    // values, the engine-wide SQL Row key convention); cross-subtask routing is
    // handled by the physical row_compute_key + key_by=row_key (set in the
    // planner). v1 is timerless (no timer-key decoder).
    reg.register_operator<Row, Row>(
        "process_table_function_row",
        [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto fn_name = ctx.param_or("function_name", "");
            if (fn_name.empty()) {
                throw std::runtime_error(
                    "process_table_function_row: 'function_name' param is required");
            }
            auto entry = PtfRegistry::global().lookup(fn_name);
            if (!entry) {
                throw std::runtime_error("process_table_function_row: function '" + fn_name +
                                         "' is not registered in PtfRegistry::global()");
            }
            auto fn = entry->factory();
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t start = 0;
                while (start <= csv.size()) {
                    auto comma = csv.find(',', start);
                    if (comma == std::string::npos) {
                        if (start < csv.size()) {
                            out.push_back(csv.substr(start));
                        }
                        break;
                    }
                    out.push_back(csv.substr(start, comma - start));
                    start = comma + 1;
                }
                return out;
            };
            const auto cols = split_csv(ctx.param_or("partition_keys", ""));
            auto key_fn = [cols](const Row& row) -> std::string {
                std::string key;
                for (std::size_t i = 0; i < cols.size(); ++i) {
                    if (i > 0) {
                        key += '\x1f';
                    }
                    auto vit = row.values.find(cols[i]);
                    if (vit != row.values.end() && !vit->second.is_null()) {
                        vit->second.serialize_into(key);
                    }
                }
                return key;  // "" when unpartitioned (single per-subtask key)
            };
            return std::make_shared<detail::KeyedProcessFunctionAdapter<std::string, Row, Row>>(
                std::move(fn),
                std::move(key_fn),
                /*timer_key_fn=*/nullptr,
                "process_table_function_row");
        });

    // async_lookup_join_row: SQL lookup (enrichment) join. The probe
    // stream is enriched per row against a connector='lookup' dim table
    // whose registered Row -> async::Task<Row> function returns the dim
    // columns for the probe's key (an empty/missing column set on a
    // miss). This wraps the registered dim function in a merge step and
    // drives it through AsyncLookupOperator<Row, Row>, so cascading
    // co_await I/O (HTTP pool, io_uring) composes exactly as for
    // async_lookup_row. The wrapper builds the join output row: every
    // probe column aliased <probe_alias>_<col>, then every dim column
    // aliased <dim_alias>_<col> (null when the dim row omits it). INNER
    // vs LEFT is handled upstream by the physical plan (INNER appends an
    // IS NOT NULL filter on the dim key column); this op is the same for
    // both. Params: function_name, probe_alias, dim_alias,
    // probe_columns (csv), dim_columns (csv), max_in_flight, ordered.
    reg.register_operator<Row, Row>(
        "async_lookup_join_row",
        [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto fn_name = ctx.param_or("function_name", "");
            if (fn_name.empty()) {
                throw std::runtime_error(
                    "async_lookup_join_row: 'function_name' param is required");
            }
            auto dim_fn = AsyncFunctionRegistry::global().lookup(fn_name);
            if (!dim_fn) {
                throw std::runtime_error("async_lookup_join_row: function '" + fn_name +
                                         "' is not registered in AsyncFunctionRegistry::global()");
            }
            clink::sql::LookupJoinShape shape;
            shape.probe_alias = ctx.param_or("probe_alias", "");
            shape.dim_alias = ctx.param_or("dim_alias", "");
            shape.probe_columns =
                clink::sql::split_lookup_columns(ctx.param_or("probe_columns", ""));
            shape.dim_columns = clink::sql::split_lookup_columns(ctx.param_or("dim_columns", ""));
            const std::size_t max_in_flight =
                static_cast<std::size_t>(std::stoull(ctx.param_or("max_in_flight", "64")));
            const auto ordered_str = ctx.param_or("ordered", "true");
            const bool ordered = (ordered_str != "false" && ordered_str != "0");

            // The probe is taken by value, so the coroutine frame owns its copy
            // for as long as the lookup runs.
            AsyncLookupFn wrapper = [dim_fn = std::move(dim_fn), shape = std::move(shape)](
                                        Row probe) -> clink::async::Task<Row> {
                Row dim = co_await dim_fn(probe);
                co_return clink::sql::merge_lookup_row(shape, probe, dim);
            };
            return std::make_shared<AsyncLookupOperator<Row, Row>>(
                std::move(wrapper), max_in_flight, ordered, "async_lookup_join_row");
        });

    // filter_row_predicate: WHERE clause on multi-column rows. The
    // 'predicate' param is the JSON predicate format from
    // include/clink/operators/json_predicate.hpp. The column resolver
    // looks up names in the Row's JsonObject and returns string-
    // rendered values (numeric / bool get stringified per Row::get_string).
    reg.register_operator<Row, Row>(
        "filter_row_predicate", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto pred_text = ctx.param_or("predicate", "");
            if (pred_text.empty()) {
                throw std::runtime_error("filter_row_predicate: 'predicate' param is required");
            }
            auto pred_json =
                std::make_shared<clink::config::JsonValue>(clink::config::parse(pred_text));
            // Columnar-native filter: rides the Arrow RecordBatch sidecar when
            // the input is columnar (Parquet source / upstream columnar op /
            // sidecar-preserving Row wire), evaluating the predicate over the
            // typed buffers with no Row materialization and keeping the output
            // columnar. Falls back to the identical row predicate otherwise.
            return std::make_shared<clink::ColumnarRowFilterOperator>(std::move(pred_json),
                                                                      "filter_row_predicate");
        });

    // #61 phase 2: match_recognize_row - SQL MATCH_RECOGNIZE lowered onto the
    // CEP engine. Rebuilds a Pattern<Row> from the params (strict-contiguity
    // steps, DEFINE predicates as json_predicate closures, greedy quantifiers)
    // and drives CepOperator<Row,Row>. ONE ROW PER MATCH; the SelectFn emits
    // partition-key columns + FIRST/LAST(var.col) measures. When ORDER BY is
    // the input's event-time column (order_by_event_time), each partition's
    // rows are matched in event-time order as the watermark passes them;
    // otherwise in arrival order, so the input must arrive ordered by the
    // ORDER BY column. Params: partition_keys (CSV), order_column,
    // order_by_event_time, pattern / defines / measures (JSON arrays).
    reg.register_operator<Row, Row>(
        "match_recognize_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto pattern_text = ctx.param_or("pattern", "");
            if (pattern_text.empty()) {
                throw std::runtime_error("match_recognize_row: 'pattern' param is required");
            }
            const auto defines_text = ctx.param_or("defines", "[]");
            const auto measures_text = ctx.param_or("measures", "[]");
            const auto partition_keys = ctx.param_or("partition_keys", "");
            const bool event_time_order = ctx.param_or("order_by_event_time", "false") == "true";

            auto pattern_json = clink::config::parse(pattern_text);
            auto defines_json = clink::config::parse(defines_text.empty() ? "[]" : defines_text);
            auto measures_json = clink::config::parse(measures_text.empty() ? "[]" : measures_text);

            // var -> DEFINE predicate (json_predicate IR).
            std::unordered_map<std::string, std::shared_ptr<clink::config::JsonValue>> var_pred;
            for (const auto& d : defines_json.as_array()) {
                var_pred[d.at("var").as_string()] =
                    std::make_shared<clink::config::JsonValue>(d.at("predicate"));
            }

            // Build Pattern<Row>: first step = begin, rest = next (strict
            // contiguity); attach each var's predicate + greedy quantifier.
            const auto& steps = pattern_json.as_array();
            if (steps.empty()) {
                throw std::runtime_error("match_recognize_row: empty pattern");
            }
            std::optional<clink::cep::Pattern<Row>> pattern;
            for (std::size_t i = 0; i < steps.size(); ++i) {
                const std::string name = steps[i].at("name").as_string();
                const auto minc = static_cast<std::uint32_t>(steps[i].at("min").as_number());
                const auto maxc = static_cast<std::uint32_t>(steps[i].at("max").as_number());
                if (!pattern.has_value()) {
                    pattern.emplace(clink::cep::Pattern<Row>::begin(name));
                } else {
                    pattern->next(name);
                }
                if (auto it = var_pred.find(name); it != var_pred.end()) {
                    // A DEFINE predicate arrives from the binder, so a
                    // comparison operand can be an expression rather than a
                    // named column (`price < PREV(price) * 0.997` emits
                    // rhs_expr). Lift those to synthetic $exprN names exactly
                    // as the filter operators do; compiling the raw predicate
                    // directly leaves $exprN unresolvable, and the predicate
                    // silently never matches.
                    auto operand_exprs =
                        std::make_shared<const clink::operators::PredicateOperandExprs>(
                            clink::operators::PredicateOperandExprs::build(*it->second));
                    auto compiled =
                        clink::operators::CompiledPredicate::compile(operand_exprs->predicate());
                    // Step order for PREV resolution: the previous input row
                    // is the LAST row of the match so far (exact under the v1
                    // strict-contiguity patterns).
                    std::vector<std::string> step_order;
                    step_order.reserve(steps.size());
                    for (const auto& st : steps) {
                        step_order.push_back(st.at("name").as_string());
                    }
                    pattern->where(
                        [compiled, operand_exprs, step_order](
                            const Row& r, const clink::cep::PatternMatch<Row>& so_far) -> bool {
                            const Row* prev = nullptr;
                            for (const auto& sn : step_order) {
                                auto mit = so_far.find(sn);
                                if (mit != so_far.end() && !mit->second.empty()) {
                                    prev = &mit->second.back();
                                }
                            }
                            auto resolve = [&](const std::string& nm) -> clink::config::JsonValue {
                                if (nm.rfind("__prev_", 0) == 0) {
                                    // PREV(col): the previous row's value; NULL at
                                    // the start of a match (SQL PREV semantics).
                                    if (prev == nullptr) {
                                        return clink::config::JsonValue{nullptr};
                                    }
                                    auto pit = prev->values.find(nm.substr(7));
                                    if (pit == prev->values.end()) {
                                        return clink::config::JsonValue{nullptr};
                                    }
                                    return pit->second;
                                }
                                auto vit = r.values.find(nm);
                                if (vit == r.values.end()) {
                                    return clink::config::JsonValue{nullptr};
                                }
                                return vit->second;
                            };
                            // Synthetic operand names evaluate their lifted
                            // expression against this same resolver, so a
                            // PREV reference inside the expression keeps its
                            // match-relative meaning.
                            clink::operators::SynthOperandResolver wrapped{*operand_exprs, resolve};
                            const clink::operators::ColumnLookup lookup{wrapped};
                            return compiled.evaluate(lookup);
                        });
                }
                if (minc == 0 && maxc == 1) {
                    pattern->optional();
                } else if (minc == 1 && maxc == std::numeric_limits<std::uint32_t>::max()) {
                    pattern->one_or_more();
                } else if (minc == 0 && maxc == std::numeric_limits<std::uint32_t>::max()) {
                    pattern->times(0, std::numeric_limits<std::uint32_t>::max());
                } else if (!(minc == 1 && maxc == 1)) {
                    pattern->times(minc, maxc);
                }
                // A pattern variable's rows are consecutive in the partition:
                // `b{3}` is three bounces in a row, and a row between them that
                // is not one ends the attempt. The engine's repetition would
                // otherwise wait through such a row.
                pattern->consecutive();
            }

            // The MR contract is AFTER MATCH SKIP PAST LAST ROW: a completed
            // match consumes its rows, so an overlapping second match (easy to
            // produce under quantifiers) never emits.
            pattern->after_match_skip(clink::cep::SkipStrategy::skip_past_last_event());

            std::vector<std::string> part_cols;
            for (std::size_t a = 0, b = 0; a <= partition_keys.size(); ++a) {
                if (a == partition_keys.size() || partition_keys[a] == ',') {
                    if (a > b) {
                        part_cols.push_back(partition_keys.substr(b, a - b));
                    }
                    b = a + 1;
                }
            }

            struct MeasureSpec {
                std::string name;
                std::string fn;
                std::string var;
                std::string column;
            };
            std::vector<MeasureSpec> measures;
            for (const auto& m : measures_json.as_array()) {
                measures.push_back(MeasureSpec{m.at("name").as_string(),
                                               m.at("fn").as_string(),
                                               m.at("var").as_string(),
                                               m.at("column").as_string()});
            }

            // Pattern-order step names, shared by the emit paths (map
            // iteration over PatternMatch is name-ordered, not step-ordered).
            std::vector<std::string> step_order;
            step_order.reserve(steps.size());
            for (const auto& st : steps) {
                step_order.push_back(st.at("name").as_string());
            }

            // The pattern variable that matched LAST (for CLASSIFIER() under
            // ONE ROW PER MATCH).
            auto last_var =
                [step_order](
                    const clink::cep::PatternMatch<Row>& match) -> clink::config::JsonValue {
                std::string last;
                for (const auto& sn : step_order) {
                    auto mit = match.find(sn);
                    if (mit != match.end() && !mit->second.empty()) {
                        last = sn;
                    }
                }
                if (last.empty()) {
                    return clink::config::JsonValue{nullptr};
                }
                return clink::config::JsonValue{last};
            };

            auto measure_values = [measures, last_var](const clink::cep::PatternMatch<Row>& match,
                                                       Row& out) {
                for (const auto& ms : measures) {
                    if (ms.fn == "classifier") {
                        out.values[ms.name] = last_var(match);
                        continue;
                    }
                    auto vit = match.find(ms.var);
                    if (vit == match.end() || vit->second.empty()) {
                        out.values[ms.name] = clink::config::JsonValue{nullptr};
                        continue;
                    }
                    const Row& src = (ms.fn == "first") ? vit->second.front() : vit->second.back();
                    auto cit = src.values.find(ms.column);
                    out.values[ms.name] =
                        (cit != src.values.end()) ? cit->second : clink::config::JsonValue{nullptr};
                }
            };

            // The pattern's partition is the row's canonical partition key,
            // the string every keyed Row operator stores its state under
            // (see row_compute_key), whose key group is the one the shuffle
            // routed the row by. It is not the row's __key: that is a routing
            // token with 128 values, and keying the pattern by it merged every
            // two partitions whose keys share a key group into one sequence
            // of events, so a row of one ended a run of the other.
            auto key_fn = [part_cols](const Row& r) -> std::string {
                std::string canonical;
                canonical_key_into(r, part_cols, canonical);
                return canonical;
            };

            if (ctx.param_or("rows_per_match", "one") == "all") {
                // ALL ROWS PER MATCH: every matched input row, in pattern
                // order, each carrying its own CLASSIFIER() and the match's
                // FINAL measures.
                auto flat_select =
                    [measures, step_order, last_var, measure_values](
                        const clink::cep::PatternMatch<Row>& match) -> std::vector<Row> {
                    std::vector<Row> out_rows;
                    for (const auto& sn : step_order) {
                        auto mit = match.find(sn);
                        if (mit == match.end()) {
                            continue;
                        }
                        for (const auto& src : mit->second) {
                            Row out = src;
                            measure_values(match, out);
                            for (const auto& ms : measures) {
                                if (ms.fn == "classifier") {
                                    out.values[ms.name] = clink::config::JsonValue{sn};
                                }
                            }
                            out_rows.push_back(std::move(out));
                        }
                    }
                    return out_rows;
                };
                auto op = std::make_shared<clink::cep::CepOperator<Row, Row, std::string>>(
                    std::move(*pattern),
                    row_json_codec(),
                    key_fn,
                    flat_select,
                    "match_recognize_row");
                // A row at or behind the watermark is late: dropped, as OVER drops it.
                op->drop_late_records();
                op->order_by_event_time(event_time_order);
                return op;
            }

            auto select_fn = [part_cols,
                              measure_values](const clink::cep::PatternMatch<Row>& match) -> Row {
                Row out;
                // Partition keys are identical across the match; take from any
                // matched event.
                const Row* any = nullptr;
                for (const auto& [step, rows] : match) {
                    if (!rows.empty()) {
                        any = &rows.front();
                        break;
                    }
                }
                if (any != nullptr) {
                    for (const auto& pc : part_cols) {
                        if (auto it = any->values.find(pc); it != any->values.end()) {
                            out.values[pc] = it->second;
                        }
                    }
                }
                measure_values(match, out);
                return out;
            };

            auto op = std::make_shared<clink::cep::CepOperator<Row, Row, std::string>>(
                std::move(*pattern), row_json_codec(), key_fn, select_fn, "match_recognize_row");
            // A row at or behind the watermark is late: dropped, as OVER drops it.
            op->drop_late_records();
            op->order_by_event_time(event_time_order);
            return op;
        });

    // tumbling_window_row / hopping_window_row: per-(group, window)
    // aggregation over Row records. Shared factory body; the
    // planner picks the right factory name per window kind.
    // Common params:
    //   time_column (required): event-time column name
    //   size_ms     (required): window size in milliseconds
    //   slide_ms    (HOP only): slide in ms; must satisfy 0 < slide_ms <= size_ms
    //   group_keys             : comma-separated group-by column names
    //                            (empty = global aggregate per window)
    //   aggregates  (required): JSON array of {name, fn, input_column}
    //                            where fn is sum/count/min/max/avg.
    //
    // Emits one Row per fired window per group, carrying group
    // columns, each aggregate output by its declared name, plus
    // synthetic window_start / window_end columns (ms-since-epoch).
    auto build_window_op = [](const BuildContext& ctx,
                              WindowRowOp::Kind kind) -> std::shared_ptr<Operator<Row, Row>> {
        auto time_column = ctx.param_or("time_column", "");
        if (time_column.empty()) {
            throw std::runtime_error("window_row: 'time_column' param is required");
        }
        auto size_ms = ctx.param_int64_or("size_ms", 0);
        if (size_ms <= 0) {
            throw std::runtime_error("window_row: 'size_ms' must be > 0");
        }
        // HOP carries the slide; CUMULATE carries the step in the same
        // WindowRowOp slot.
        auto slide_ms = kind == WindowRowOp::Kind::Cumulate ? ctx.param_int64_or("step_ms", 0)
                                                            : ctx.param_int64_or("slide_ms", 0);

        auto split_csv = [](const std::string& s) {
            std::vector<std::string> out;
            std::size_t pos = 0;
            while (pos <= s.size()) {
                auto end = s.find(',', pos);
                if (end == std::string::npos)
                    end = s.size();
                auto k = s.substr(pos, end - pos);
                if (!k.empty())
                    out.push_back(std::move(k));
                if (end == s.size())
                    break;
                pos = end + 1;
            }
            return out;
        };
        std::vector<std::string> group_keys = split_csv(ctx.param_or("group_keys", ""));
        std::vector<std::string> group_key_outputs =
            split_csv(ctx.param_or("group_key_outputs", ""));
        auto window_start_output = ctx.param_or("window_start_output", "window_start");
        auto window_end_output = ctx.param_or("window_end_output", "window_end");

        const auto aggregates_text = ctx.param_or("aggregates", "");
        if (aggregates_text.empty()) {
            throw std::runtime_error("window_row: 'aggregates' param is required");
        }
        auto agg_json = clink::config::parse(aggregates_text);
        if (!agg_json.is_array()) {
            throw std::runtime_error("window_row: 'aggregates' must be a JSON array");
        }
        std::vector<AggSpec> aggregates;
        for (const auto& entry : agg_json.as_array()) {
            if (!entry.is_object()) {
                throw std::runtime_error("window_row: aggregate entry must be an object");
            }
            AggSpec spec;
            spec.output_name = clink::config::InternedName{entry.at("name").as_string()};
            spec.fn = entry.at("fn").as_string();
            if (entry.contains("input_column") && entry.at("input_column").is_string()) {
                spec.input_column = entry.at("input_column").as_string();
            }
            decode_agg_extras(entry, spec);
            aggregates.push_back(std::move(spec));
        }
        auto op = std::make_shared<WindowRowOp>(
            kind,
            std::move(time_column),
            size_ms,
            slide_ms,
            std::move(group_keys),
            std::move(aggregates),
            std::move(group_key_outputs),
            std::move(window_start_output),
            std::move(window_end_output),
            // Born-columnar output: set by the planner only when the consumer can
            // ingest columnar.
            parse_row_schema(ctx.param_or("columnar_output", ""), admitted_row_layout(ctx)));
        op->set_allowed_lateness_ms(ctx.param_int64_or("allowed_lateness_ms", 0));
        op->set_report_late(ctx.param_or("late_records_to_dlq", "") == "true");
        return op;
    };

    reg.register_operator<Row, Row>(
        "tumbling_window_row",
        [build_window_op](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            return build_window_op(ctx, WindowRowOp::Kind::Tumble);
        });
    reg.register_operator<Row, Row>(
        "hopping_window_row",
        [build_window_op](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            return build_window_op(ctx, WindowRowOp::Kind::Hop);
        });
    reg.register_operator<Row, Row>(
        "cumulate_window_row",
        [build_window_op](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            return build_window_op(ctx, WindowRowOp::Kind::Cumulate);
        });

    // over_aggregate_row: running OVER aggregate. Required params:
    //   time_column        - event-time column (must equal the source's
    //                        event_time_column so the frame closes with
    //                        the watermark)
    //   partition_columns  - CSV of PARTITION BY columns (may be empty)
    //   outputs            - JSON array of {name, fn, input_column,
    //                        lag_offset}
    reg.register_operator<Row, Row>(
        "over_aggregate_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto time_column = ctx.param_or("time_column", "");
            if (time_column.empty())
                throw std::runtime_error("over_aggregate_row: 'time_column' param is required");
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            auto partition_columns = split_csv(ctx.param_or("partition_columns", ""));
            const auto outputs_text = ctx.param_or("outputs", "");
            if (outputs_text.empty())
                throw std::runtime_error("over_aggregate_row: 'outputs' param is required");
            auto outs_json = clink::config::parse(outputs_text);
            if (!outs_json.is_array())
                throw std::runtime_error("over_aggregate_row: 'outputs' must be a JSON array");
            std::vector<OverSpec> specs;
            for (const auto& entry : outs_json.as_array()) {
                if (!entry.is_object())
                    throw std::runtime_error("over_aggregate_row: output entry must be an object");
                OverSpec s;
                s.output_name = clink::config::InternedName{entry.at("name").as_string()};
                s.fn = entry.at("fn").as_string();
                if (entry.contains("input_column") && entry.at("input_column").is_string())
                    s.input_column = entry.at("input_column").as_string();
                if (entry.contains("lag_offset") && entry.at("lag_offset").is_number())
                    s.lag_offset = static_cast<std::int64_t>(entry.at("lag_offset").as_number());
                if (entry.contains("frame_mode") && entry.at("frame_mode").is_number())
                    s.frame_mode = static_cast<int>(entry.at("frame_mode").as_number());
                if (entry.contains("frame_start") && entry.at("frame_start").is_number())
                    s.frame_start = static_cast<std::int64_t>(entry.at("frame_start").as_number());
                specs.push_back(std::move(s));
            }
            return std::make_shared<OverAggregateRowOp>(
                std::move(time_column), std::move(partition_columns), std::move(specs));
        });

    // last_n_agg_row: last-N-per-key rolling aggregate, emitting a per-key
    // changelog. Required params:
    //   order_column       - the recency ORDER BY column
    //   partition_columns  - CSV of PARTITION BY columns (may be empty)
    //   outputs            - JSON array of {name, fn, input_column, frame_start}
    //                        where frame_start is the ROWS <n> PRECEDING count
    reg.register_operator<Row, Row>(
        "last_n_agg_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto order_column = ctx.param_or("order_column", "");
            if (order_column.empty())
                throw std::runtime_error("last_n_agg_row: 'order_column' param is required");
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            auto partition_columns = split_csv(ctx.param_or("partition_columns", ""));
            const auto outputs_text = ctx.param_or("outputs", "");
            if (outputs_text.empty())
                throw std::runtime_error("last_n_agg_row: 'outputs' param is required");
            auto outs_json = clink::config::parse(outputs_text);
            if (!outs_json.is_array())
                throw std::runtime_error("last_n_agg_row: 'outputs' must be a JSON array");
            std::vector<OverSpec> specs;
            for (const auto& entry : outs_json.as_array()) {
                if (!entry.is_object())
                    throw std::runtime_error("last_n_agg_row: output entry must be an object");
                OverSpec s;
                s.output_name = clink::config::InternedName{entry.at("name").as_string()};
                s.fn = entry.at("fn").as_string();
                if (entry.contains("input_column") && entry.at("input_column").is_string())
                    s.input_column = entry.at("input_column").as_string();
                if (entry.contains("frame_start") && entry.at("frame_start").is_number())
                    s.frame_start = static_cast<std::int64_t>(entry.at("frame_start").as_number());
                specs.push_back(std::move(s));
            }
            return std::make_shared<LastNAggRowOp>(
                std::move(partition_columns), std::move(order_column), std::move(specs));
        });

    // interval_join_row: stream-stream interval join. Required params:
    //   left_key_column, right_key_column,
    //   left_ts_column,  right_ts_column,
    //   left_alias,      right_alias,
    //   lower_offset_ms, upper_offset_ms.
    // Output Row carries every column from each side prefixed by the
    // configured alias ("<alias>_<col>").
    reg.register_co_operator<Row, Row, Row>(
        "interval_join_row",
        [](const BuildContext& ctx) -> std::shared_ptr<CoOperator<Row, Row, Row>> {
            auto need = [&](const char* k) {
                auto v = ctx.param_or(k, "");
                if (v.empty()) {
                    throw std::runtime_error(std::string{"interval_join_row: '"} + k +
                                             "' param is required");
                }
                return v;
            };
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            const auto jt_str = ctx.param_or("join_type", "inner");
            EquiJoinKind kind = EquiJoinKind::Inner;
            if (jt_str == "left_outer")
                kind = EquiJoinKind::LeftOuter;
            else if (jt_str == "right_outer")
                kind = EquiJoinKind::RightOuter;
            else if (jt_str == "full_outer")
                kind = EquiJoinKind::FullOuter;
            else if (jt_str != "inner")
                throw std::runtime_error("interval_join_row: unknown join_type '" + jt_str + "'");
            return std::make_shared<IntervalJoinRowOp>(
                need("left_key_column"),
                need("right_key_column"),
                need("left_ts_column"),
                need("right_ts_column"),
                need("left_alias"),
                need("right_alias"),
                ctx.param_int64_or("lower_offset_ms", 0),
                ctx.param_int64_or("upper_offset_ms", 0),
                kind,
                split_csv(ctx.param_or("left_columns", "")),
                split_csv(ctx.param_or("right_columns", "")));
        });

    // equi_join_row: stream-stream INNER equi-join. Required params:
    //   left_key_column, right_key_column,
    //   left_alias,      right_alias.
    // State is unbounded; pair with TTL state for production use.
    reg.register_co_operator<Row, Row, Row>(
        "equi_join_row", [](const BuildContext& ctx) -> std::shared_ptr<CoOperator<Row, Row, Row>> {
            auto need = [&](const char* k) {
                auto v = ctx.param_or(k, "");
                if (v.empty()) {
                    throw std::runtime_error(std::string{"equi_join_row: '"} + k +
                                             "' param is required");
                }
                return v;
            };
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            const auto jt_str = ctx.param_or("join_type", "inner");
            EquiJoinKind kind = EquiJoinKind::Inner;
            if (jt_str == "left_outer")
                kind = EquiJoinKind::LeftOuter;
            else if (jt_str == "right_outer")
                kind = EquiJoinKind::RightOuter;
            else if (jt_str == "full_outer")
                kind = EquiJoinKind::FullOuter;
            else if (jt_str != "inner")
                throw std::runtime_error("equi_join_row: unknown join_type '" + jt_str + "'");
            // left_alias / right_alias may be EMPTY: an empty alias means the
            // side passes its columns through unprefixed (EquiJoinRowOp::build_).
            // The nested multi-way join uses this for its sub-join side, whose
            // columns are already flat "<alias>_<col>". Only the key columns are
            // strictly required.
            return std::make_shared<EquiJoinRowOp>(
                need("left_key_column"),
                need("right_key_column"),
                ctx.param_or("left_alias", ""),
                ctx.param_or("right_alias", ""),
                kind,
                split_csv(ctx.param_or("left_columns", "")),
                split_csv(ctx.param_or("right_columns", "")),
                // Born-columnar output: set by
                // the planner only when the
                // consumer can ingest columnar
                // (see physical_plan.cpp).
                parse_row_schema(ctx.param_or("columnar_output", ""), admitted_row_layout(ctx)),
                read_ttl_params(ctx).ms,
                read_ttl_params(ctx).event_time);
        });

    // semi_join_row: IN / NOT IN / EXISTS lowering. Required params:
    //   left_key_column, right_key_column; anti ("1"/"0", default "0").
    // Emits left rows only, as changelog (insert / delete).
    reg.register_co_operator<Row, Row, Row>(
        "semi_join_row", [](const BuildContext& ctx) -> std::shared_ptr<CoOperator<Row, Row, Row>> {
            auto need = [&](const char* k) {
                auto v = ctx.param_or(k, "");
                if (v.empty()) {
                    throw std::runtime_error(std::string{"semi_join_row: '"} + k +
                                             "' param is required");
                }
                return v;
            };
            const auto anti_str = ctx.param_or("anti", "0");
            const bool anti = anti_str == "1" || anti_str == "true";
            // null_aware = NOT IN (SQL 3VL poison); plain anti = NOT EXISTS.
            // Defaults true so a legacy single-column NOT IN keeps its
            // semantics when the param is absent.
            const auto na_str = ctx.param_or("null_aware", "1");
            const bool null_aware = na_str == "1" || na_str == "true";
            // Key columns are CSV (one entry for single-column IN/EXISTS,
            // several for a composite multi-column IN / multi-equality EXISTS).
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t start = 0;
                while (start <= csv.size()) {
                    auto comma = csv.find(',', start);
                    if (comma == std::string::npos) {
                        if (start < csv.size())
                            out.push_back(csv.substr(start));
                        break;
                    }
                    out.push_back(csv.substr(start, comma - start));
                    start = comma + 1;
                }
                return out;
            };
            const auto ttl = read_ttl_params(ctx);
            return std::make_shared<SemiAntiJoinRowOp>(split_csv(need("left_key_column")),
                                                       split_csv(need("right_key_column")),
                                                       anti,
                                                       null_aware,
                                                       ttl.ms,
                                                       ttl.event_time);
        });

    // set_op_row: INTERSECT / EXCEPT (distinct). Params:
    //   mode ("intersect" | "except"), left_columns (CSV),
    //   right_columns (CSV). Rows match by position over those columns
    //   (NULL = NULL); INTERSECT emits inserts only, EXCEPT is changelog.
    reg.register_co_operator<Row, Row, Row>(
        "set_op_row", [](const BuildContext& ctx) -> std::shared_ptr<CoOperator<Row, Row, Row>> {
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t start = 0;
                while (start <= csv.size()) {
                    auto comma = csv.find(',', start);
                    if (comma == std::string::npos) {
                        if (start < csv.size())
                            out.push_back(csv.substr(start));
                        break;
                    }
                    out.push_back(csv.substr(start, comma - start));
                    start = comma + 1;
                }
                return out;
            };
            const auto mode = ctx.param_or("mode", "intersect");
            if (mode != "intersect" && mode != "except") {
                throw std::runtime_error("set_op_row: 'mode' must be 'intersect' or 'except'");
            }
            const bool all = ctx.param_or("all", "false") == "true";
            const auto ttl = read_ttl_params(ctx);
            return std::make_shared<SetOpRowOp>(split_csv(ctx.param_or("left_columns", "")),
                                                split_csv(ctx.param_or("right_columns", "")),
                                                mode == "except",
                                                all,
                                                ttl.ms,
                                                ttl.event_time);
        });

    // scalar_broadcast_filter_row: uncorrelated scalar-subquery filter.
    // Required params: test_column, comparison_op (eq/ne/lt/le/gt/ge),
    // scalar_column. Main rows compared against the settled scalar value.
    reg.register_co_operator<Row, Row, Row>(
        "scalar_broadcast_filter_row",
        [](const BuildContext& ctx) -> std::shared_ptr<CoOperator<Row, Row, Row>> {
            auto need = [&](const char* k) {
                auto v = ctx.param_or(k, "");
                if (v.empty()) {
                    throw std::runtime_error(std::string{"scalar_broadcast_filter_row: '"} + k +
                                             "' param is required");
                }
                return v;
            };
            return std::make_shared<ScalarBroadcastFilterRowOp>(
                need("test_column"), need("comparison_op"), need("scalar_column"));
        });

    // scalar_project_row: scalar subquery in the SELECT list. Required params:
    // output_column (appended column name), scalar_column (column the agg
    // subplan emits). Appends the settled scalar to every main row.
    reg.register_co_operator<Row, Row, Row>(
        "scalar_project_row",
        [](const BuildContext& ctx) -> std::shared_ptr<CoOperator<Row, Row, Row>> {
            auto need = [&](const char* k) {
                auto v = ctx.param_or(k, "");
                if (v.empty()) {
                    throw std::runtime_error(std::string{"scalar_project_row: '"} + k +
                                             "' param is required");
                }
                return v;
            };
            return std::make_shared<ScalarProjectRowOp>(need("output_column"),
                                                        need("scalar_column"));
        });

    // session_window_row: gap-based dynamic windows. Params:
    //   time_column (required), gap_ms (required), group_keys (CSV),
    //   aggregates (JSON array of {name, fn, input_column}).
    reg.register_operator<Row, Row>(
        "session_window_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto time_column = ctx.param_or("time_column", "");
            if (time_column.empty()) {
                throw std::runtime_error("session_window_row: 'time_column' param is required");
            }
            auto gap_ms = ctx.param_int64_or("gap_ms", 0);
            if (gap_ms <= 0) {
                throw std::runtime_error("session_window_row: 'gap_ms' must be > 0");
            }
            auto split_csv = [](const std::string& s) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= s.size()) {
                    auto end = s.find(',', pos);
                    if (end == std::string::npos)
                        end = s.size();
                    auto k = s.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == s.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            std::vector<std::string> group_keys = split_csv(ctx.param_or("group_keys", ""));
            std::vector<std::string> group_key_outputs =
                split_csv(ctx.param_or("group_key_outputs", ""));
            auto window_start_output = ctx.param_or("window_start_output", "window_start");
            auto window_end_output = ctx.param_or("window_end_output", "window_end");
            const auto aggregates_text = ctx.param_or("aggregates", "");
            if (aggregates_text.empty()) {
                throw std::runtime_error("session_window_row: 'aggregates' param is required");
            }
            auto agg_json = clink::config::parse(aggregates_text);
            if (!agg_json.is_array()) {
                throw std::runtime_error("session_window_row: 'aggregates' must be JSON array");
            }
            std::vector<AggSpec> aggregates;
            for (const auto& entry : agg_json.as_array()) {
                AggSpec spec;
                spec.output_name = clink::config::InternedName{entry.at("name").as_string()};
                spec.fn = entry.at("fn").as_string();
                if (entry.contains("input_column") && entry.at("input_column").is_string()) {
                    spec.input_column = entry.at("input_column").as_string();
                }
                decode_agg_extras(entry, spec);
                aggregates.push_back(std::move(spec));
            }
            auto op = std::make_shared<SessionWindowRowOp>(std::move(time_column),
                                                           gap_ms,
                                                           std::move(group_keys),
                                                           std::move(aggregates),
                                                           std::move(group_key_outputs),
                                                           std::move(window_start_output),
                                                           std::move(window_end_output));
            op->set_allowed_lateness_ms(ctx.param_int64_or("allowed_lateness_ms", 0));
            op->set_report_late(ctx.param_or("late_records_to_dlq", "") == "true");
            return op;
        });

    // union_row: identity Map for UNION ALL. The OperatorSpec wires
    // both upstream branches as `inputs`; the runtime merges them
    // into one Row stream.
    reg.register_operator<Row, Row>("union_row",
                                    [](const BuildContext&) -> std::shared_ptr<Operator<Row, Row>> {
                                        return std::make_shared<MapOperator<Row, Row>>(
                                            [](const Row& r) { return r; }, "union_row");
                                    });

    // top_n_per_key_row: ROW_NUMBER() + WHERE rn <= N pattern.
    // Params:
    //   partition_columns (CSV, possibly empty for global TOP-N)
    //   sort_columns (CSV, non-empty)
    //   sort_descending (CSV of 0/1, same arity as sort_columns)
    //   count (int >= 1)
    // Emits changelog Rows tagged via __row_kind (insert / delete).
    reg.register_operator<Row, Row>(
        "top_n_per_key_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto count = ctx.param_int64_or("count", -1);
            if (count < 1) {
                throw std::runtime_error("top_n_per_key_row: 'count' must be >= 1");
            }
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            auto part = split_csv(ctx.param_or("partition_columns", ""));
            auto cols = split_csv(ctx.param_or("sort_columns", ""));
            auto descs = split_csv(ctx.param_or("sort_descending", ""));
            if (cols.empty() || cols.size() != descs.size()) {
                throw std::runtime_error(
                    "top_n_per_key_row: 'sort_columns' must be non-empty and match "
                    "'sort_descending' arity");
            }
            std::vector<bool> sort_descending;
            sort_descending.reserve(descs.size());
            for (const auto& d : descs)
                sort_descending.push_back(d == "1" || d == "true");
            const auto rank_kind_str = ctx.param_or("rank_kind", "row_number");
            OverRankKind rank_kind = OverRankKind::RowNumber;
            if (rank_kind_str == "rank")
                rank_kind = OverRankKind::Rank;
            else if (rank_kind_str == "dense_rank")
                rank_kind = OverRankKind::DenseRank;
            else if (rank_kind_str != "row_number")
                throw std::runtime_error("top_n_per_key_row: unknown rank_kind '" + rank_kind_str +
                                         "'");
            return std::make_shared<TopNPerKeyRowOp>(
                std::move(part), std::move(cols), std::move(sort_descending), count, rank_kind);
        });

    // top_n_row: ORDER BY + LIMIT. Params:
    //   count (int >= 0)
    //   sort_columns (CSV) and sort_descending (CSV of 0/1, same arity)
    reg.register_operator<Row, Row>(
        "top_n_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto count = ctx.param_int64_or("count", -1);
            if (count < 0) {
                throw std::runtime_error("top_n_row: 'count' is required and must be >= 0");
            }
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            auto cols = split_csv(ctx.param_or("sort_columns", ""));
            auto descs = split_csv(ctx.param_or("sort_descending", ""));
            if (cols.empty() || cols.size() != descs.size()) {
                throw std::runtime_error(
                    "top_n_row: 'sort_columns' and 'sort_descending' must be non-empty + "
                    "same arity");
            }
            std::vector<bool> sort_descending;
            sort_descending.reserve(descs.size());
            for (const auto& d : descs)
                sort_descending.push_back(d == "1" || d == "true");
            const auto offset = ctx.param_int64_or("offset", 0);
            if (offset < 0) {
                throw std::runtime_error("top_n_row: 'offset' must be >= 0");
            }
            return std::make_shared<TopNRowOp>(
                std::move(cols), std::move(sort_descending), count, offset);
        });

    // limit_row: forward at most 'count' records, drop the rest.
    // count >= 0; per-subtask semantics at parallelism > 1.
    reg.register_operator<Row, Row>(
        "limit_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto count = ctx.param_int64_or("count", -1);
            if (count < 0) {
                throw std::runtime_error("limit_row: 'count' param is required and must be >= 0");
            }
            const auto offset = ctx.param_int64_or("offset", 0);
            if (offset < 0) {
                throw std::runtime_error("limit_row: 'offset' must be >= 0");
            }
            return std::make_shared<LimitRowOp>(count, offset);
        });

    // distinct_row: dedupe each Row across the run. The seen-set is a
    // checkpointed KeyedState presence-marker per distinct row (failover-safe)
    // and rides the async path on a deferring backend. 'columns' (csv, set by
    // the planner) are the dedup columns - the same set the upstream
    // row_compute_key hashes, so the per-key state routes with the record.
    reg.register_operator<Row, Row>(
        "distinct_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            std::vector<std::string> columns;
            const auto csv = ctx.param_or("columns", "");
            std::size_t pos = 0;
            while (pos <= csv.size()) {
                auto end = csv.find(',', pos);
                if (end == std::string::npos)
                    end = csv.size();
                auto k = csv.substr(pos, end - pos);
                if (!k.empty())
                    columns.push_back(std::move(k));
                if (end == csv.size())
                    break;
                pos = end + 1;
            }
            const auto ttl = read_ttl_params(ctx);
            return std::make_shared<DistinctRowOp>(std::move(columns), ttl.ms, ttl.event_time);
        });

    // cdc_keep_rows_row: the latest row of every key of a CDC table declared
    // with keep_rows='true' (cdc_keep_rows.hpp). The planner sets every param:
    // key_columns (csv, the primary key), changelog_mode (upsert | append) and
    // unheld_deletes (emit | drop).
    reg.register_operator<Row, Row>(
        "cdc_keep_rows_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto mode = ctx.param_or("changelog_mode", "");
            if (mode != "upsert" && mode != "append") {
                throw std::runtime_error(
                    "cdc_keep_rows_row: 'changelog_mode' must be 'upsert' or 'append' (got '" +
                    mode + "')");
            }
            const auto unheld = ctx.param_or("unheld_deletes", "drop");
            if (unheld != "emit" && unheld != "drop") {
                throw std::runtime_error(
                    "cdc_keep_rows_row: 'unheld_deletes' must be 'emit' or 'drop' (got '" + unheld +
                    "')");
            }
            return std::make_shared<CdcKeepRowsOperator>(
                projection_from_csv(ctx.param_or("key_columns", "")),
                mode == "upsert" ? CdcKeepRowsOperator::Mode::Upsert
                                 : CdcKeepRowsOperator::Mode::Append,
                unheld == "emit");
        });

    // aggregate_row: unbounded GROUP BY (no window TVF). Params mirror
    // the window factories minus the time/size knobs:
    //   group_keys (CSV, may be empty for global aggregate)
    //   aggregates (JSON array of {name, fn, input_column}; same shape
    //               as window factories).
    // Emits one upsert-style Row per input record: group columns plus
    // the latest finalised aggregate values.
    reg.register_operator<Row, Row>(
        "aggregate_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            auto split_csv = [](const std::string& csv) {
                std::vector<std::string> out;
                std::size_t pos = 0;
                while (pos <= csv.size()) {
                    auto end = csv.find(',', pos);
                    if (end == std::string::npos)
                        end = csv.size();
                    auto k = csv.substr(pos, end - pos);
                    if (!k.empty())
                        out.push_back(std::move(k));
                    if (end == csv.size())
                        break;
                    pos = end + 1;
                }
                return out;
            };
            std::vector<std::string> group_keys = split_csv(ctx.param_or("group_keys", ""));
            std::vector<std::string> group_key_outputs =
                split_csv(ctx.param_or("group_key_outputs", ""));
            const auto aggregates_text = ctx.param_or("aggregates", "");
            if (aggregates_text.empty()) {
                throw std::runtime_error("aggregate_row: 'aggregates' param is required");
            }
            auto agg_json = clink::config::parse(aggregates_text);
            if (!agg_json.is_array()) {
                throw std::runtime_error("aggregate_row: 'aggregates' must be a JSON array");
            }
            std::vector<AggSpec> aggregates;
            for (const auto& entry : agg_json.as_array()) {
                if (!entry.is_object()) {
                    throw std::runtime_error("aggregate_row: aggregate entry must be an object");
                }
                AggSpec spec;
                spec.output_name = clink::config::InternedName{entry.at("name").as_string()};
                spec.fn = entry.at("fn").as_string();
                if (entry.contains("input_column") && entry.at("input_column").is_string()) {
                    spec.input_column = entry.at("input_column").as_string();
                }
                decode_agg_extras(entry, spec);
                // The GROUP BY operator's input may be a changelog (deletes
                // from an upstream retraction), so MIN / MAX must track a
                // live-value multiset to recompute the extreme on retract.
                spec.retractable = true;
                aggregates.push_back(std::move(spec));
            }
            const bool async_state = ctx.param_or("async_state", "false") == "true";
            // emit_changelog: emit update_before/update_after on each value change
            // (set by the planner when this aggregate feeds a retraction-aware
            // consumer) instead of an append snapshot. Default off.
            const bool emit_changelog = ctx.param_or("emit_changelog", "false") == "true";
            // Retention resolved by the planner from the tables'
            // `state_ttl` option. Absent = none, the historic behaviour.
            const auto ttl = read_ttl_params(ctx);
            return std::make_shared<AggregateRowOp>(std::move(group_keys),
                                                    std::move(aggregates),
                                                    std::move(group_key_outputs),
                                                    async_state,
                                                    emit_changelog,
                                                    ttl.ms,
                                                    ttl.event_time,
                                                    ctx.param_or("spill_dir", ""));
        });

    // project_row: per-row expression evaluation. The 'outputs' param
    // is a JSON array of {name, expr} where expr is in the value-
    // expression format defined by
    // include/clink/operators/json_value_expr.hpp. Each input Row is
    // mapped to a new Row containing one field per output, the field
    // value being the expression's evaluation against the input.
    reg.register_operator<Row, Row>(
        "project_row", [](const BuildContext& ctx) -> std::shared_ptr<Operator<Row, Row>> {
            const auto outputs_text = ctx.param_or("outputs", "");
            if (outputs_text.empty()) {
                throw std::runtime_error("project_row: 'outputs' param is required");
            }
            auto outputs_json =
                std::make_shared<clink::config::JsonValue>(clink::config::parse(outputs_text));
            if (!outputs_json->is_array()) {
                throw std::runtime_error("project_row: 'outputs' must be a JSON array");
            }
            // Pre-extract (name, expr) pairs once. Columnar-native projection:
            // pure column-reference outputs assemble the output RecordBatch by
            // zero-copy column selection when the input is columnar (column
            // pruning / rename with no Row materialization), keeping the chain
            // columnar; literal / computed outputs and row-only input fall back
            // to the identical row evaluator (incl. __row_kind passthrough).
            std::vector<clink::ColumnarRowProjectOperator::Output> outs;
            for (const auto& entry : outputs_json->as_array()) {
                if (!entry.is_object() || !entry.contains("name") || !entry.contains("expr")) {
                    throw std::runtime_error("project_row: each output must be {name, expr}");
                }
                outs.emplace_back(entry.at("name").as_string(), entry.at("expr"));
            }
            return std::make_shared<clink::ColumnarRowProjectOperator>(std::move(outs),
                                                                       "project_row");
        });
}

}  // namespace clink::sql
