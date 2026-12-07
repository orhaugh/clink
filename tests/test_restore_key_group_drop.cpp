// A restore that discards keyed state must say so.
//
// The silent case is F38 in docs/history/production-hardening-2026-08.md, and it cost a
// day to find from the outside. A job restored, reported success, and came
// back with half its keyed state missing. The mechanism:
//
//   * the job ran at parallelism 3, so subtask 1 owned key groups [43, 86);
//   * every record went through subtask 1 regardless of key, because the
//     operator kept keyed state on a stream that was never key-partitioned;
//   * its snapshot therefore held entries for key groups 36 AND 69;
//   * on restore, subtask 1 correctly kept kg 69 and discarded kg 36, and
//     subtask 0 - which owns kg 36 - had an empty snapshot.
//
// The discard is right. Doing it in silence is not: nothing in the logs, no
// metric, no failure. These cases pin the reporting, which is what turns a
// hole in a job's state into something an operator can see.
//
// Deliberately NOT asserting that restore throws. Discarding out-of-range
// entries is correct and routine during a rescale, and a backend cannot tell
// a rescale from a same-parallelism restore - only the caller knows. So the
// backend's job is to count and report, and the counter is what an alert
// watches.
//
// The caller is the executor, and it narrows only for a rescale. A subtask
// restoring its own snapshot under the layout it was written with is handed no
// other subtask's keyed entries, and an entry it wrote is its own whatever key
// group the entry's stored key hashes to: a window operator files an entry
// under (window start, key), whose group is not the group its record was
// routed by. Narrowing that restore to the subtask's range dropped open
// windows on a plain restart. The executor cases pin both halves, and the
// last case the Worker's own decision, which reaches a job module through the
// runner context whatever executor the module was built with.

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "clink/cluster/protocol.hpp"
#include "clink/cluster/worker.hpp"
#include "clink/core/types.hpp"
#include "clink/metrics/metrics_registry.hpp"
#include "clink/metrics/state_metrics.hpp"
#include "clink/operators/sink_operator.hpp"
#include "clink/operators/source_operator.hpp"
#include "clink/runtime/dag.hpp"
#include "clink/runtime/job_config.hpp"
#include "clink/runtime/key_groups.hpp"
#include "clink/runtime/local_executor.hpp"
#include "clink/state/in_memory_state_backend.hpp"

namespace {

using namespace clink;

constexpr OperatorId kOp{7};

std::uint64_t dropped_total() {
    const auto name = clink::metrics::state_metric_name("restore_keys_dropped_total", "in_memory");
    const auto snap = MetricsRegistry::global().snapshot();
    for (const auto& [n, v] : snap.counters) {
        if (n == name) {
            return v;
        }
    }
    return 0;
}

// A keyed entry as the backend stores one: first byte is the key group.
std::string keyed(KeyGroup kg, const std::string& rest) {
    std::string k;
    k.push_back(static_cast<char>(kg));
    k += rest;
    return k;
}

// What a subtask holds once the executor has restored `snap` for it, given the
// range the cluster assigns it and whether the restore keeps the layout the
// snapshot was written with (its own snapshot) or not (a rescale parent's).
std::shared_ptr<InMemoryStateBackend> restored_by_the_executor(Snapshot snap,
                                                               KeyGroupRange assigned,
                                                               bool keeps_layout) {
    Dag dag;
    auto h = dag.add_source<int>(std::make_shared<VectorSource<int>>(std::vector<Record<int>>{}));
    dag.add_sink<int>(h, std::make_shared<CollectingSink<int>>());
    auto backend = std::make_shared<InMemoryStateBackend>();
    JobConfig cfg;
    cfg.state_backend = backend;
    cfg.restore_from = std::move(snap);
    cfg.restore_key_group_filter = assigned;
    cfg.restore_keeps_key_groups = keeps_layout;
    LocalExecutor exec(std::move(dag), std::move(cfg));
    exec.run();
    return backend;
}

}  // namespace

TEST(RestoreKeyGroupDrop, EntriesOutsideTheAssignedRangeAreCountedNotJustSkipped) {
    InMemoryStateBackend writer;
    // Two entries whose key groups sit either side of the range the reader
    // will be given - the exact shape of F38, where one subtask's snapshot
    // held state belonging to another.
    writer.put(kOp, keyed(KeyGroup{36}, "a"), "v1");
    writer.put(kOp, keyed(KeyGroup{69}, "b"), "v2");
    const auto snap = writer.snapshot(CheckpointId{1});

    const auto before = dropped_total();

    InMemoryStateBackend reader;
    reader.restore(snap, KeyGroupRange{KeyGroup{43}, KeyGroup{86}});

    // The in-range entry is present, the out-of-range one is gone. That part
    // is correct and is asserted so the test cannot pass by restoring
    // nothing at all.
    EXPECT_TRUE(reader.get(kOp, keyed(KeyGroup{69}, "b")).has_value())
        << "an entry INSIDE the assigned range was dropped";
    EXPECT_FALSE(reader.get(kOp, keyed(KeyGroup{36}, "a")).has_value())
        << "an entry outside the assigned range was restored anyway";

    EXPECT_EQ(dropped_total() - before, 1u)
        << "the discarded entry was not counted, so a job that resumed with a hole in its state "
           "has no signal that it did";
}

TEST(RestoreKeyGroupDrop, ARestoreThatDropsNothingDoesNotMoveTheCounter) {
    // Without this the counter could be incremented unconditionally and the
    // case above would still pass, making the metric useless for alerting -
    // it would be non-zero on every healthy restore.
    InMemoryStateBackend writer;
    writer.put(kOp, keyed(KeyGroup{50}, "a"), "v1");
    writer.put(kOp, keyed(KeyGroup{60}, "b"), "v2");
    const auto snap = writer.snapshot(CheckpointId{1});

    const auto before = dropped_total();
    InMemoryStateBackend reader;
    reader.restore(snap, KeyGroupRange{KeyGroup{43}, KeyGroup{86}});

    EXPECT_TRUE(reader.get(kOp, keyed(KeyGroup{50}, "a")).has_value());
    EXPECT_TRUE(reader.get(kOp, keyed(KeyGroup{60}, "b")).has_value());
    EXPECT_EQ(dropped_total() - before, 0u)
        << "a restore that discarded nothing still incremented the drop counter";
}

TEST(RestoreKeyGroupDrop, AnUnfilteredRestoreKeepsEverythingAndCountsNothing) {
    // The default path: no rescale, no filter. Every entry must survive, and
    // a job restoring its own snapshot must never look like it lost state.
    InMemoryStateBackend writer;
    writer.put(kOp, keyed(KeyGroup{1}, "a"), "v1");
    writer.put(kOp, keyed(KeyGroup{127}, "b"), "v2");
    const auto snap = writer.snapshot(CheckpointId{1});

    const auto before = dropped_total();
    InMemoryStateBackend reader;
    reader.restore(snap);

    EXPECT_TRUE(reader.get(kOp, keyed(KeyGroup{1}, "a")).has_value());
    EXPECT_TRUE(reader.get(kOp, keyed(KeyGroup{127}, "b")).has_value());
    EXPECT_EQ(dropped_total() - before, 0u);
}

TEST(RestoreKeyGroupDrop, ASubtaskRestoringItsOwnSnapshotKeepsEveryKeyedEntry) {
    // Its own snapshot, its own range: one entry inside the range and one
    // whose stored key hashes outside it, as a window operator's entries do.
    // Both are the subtask's, and nothing is counted as discarded.
    InMemoryStateBackend writer;
    writer.put(kOp, keyed(KeyGroup{36}, "a"), "v1");
    writer.put(kOp, keyed(KeyGroup{69}, "b"), "v2");

    const auto before = dropped_total();
    const auto restored = restored_by_the_executor(writer.snapshot(CheckpointId{1}),
                                                   KeyGroupRange{KeyGroup{43}, KeyGroup{86}},
                                                   /*keeps_layout=*/true);

    EXPECT_TRUE(restored->get(kOp, keyed(KeyGroup{69}, "b")).has_value());
    EXPECT_TRUE(restored->get(kOp, keyed(KeyGroup{36}, "a")).has_value())
        << "a subtask restoring its own snapshot lost an entry it wrote";
    EXPECT_EQ(dropped_total() - before, 0u);
}

TEST(RestoreKeyGroupDrop, ARescaledSubtaskKeepsOnlyItsShareOfAParentsSnapshot) {
    // The same snapshot read as a rescale parent's: the subtask keeps the
    // entry in its range, leaves the other to the sibling that owns it, and
    // the discard is counted.
    InMemoryStateBackend writer;
    writer.put(kOp, keyed(KeyGroup{36}, "a"), "v1");
    writer.put(kOp, keyed(KeyGroup{69}, "b"), "v2");

    const auto before = dropped_total();
    const auto restored = restored_by_the_executor(writer.snapshot(CheckpointId{1}),
                                                   KeyGroupRange{KeyGroup{43}, KeyGroup{86}},
                                                   /*keeps_layout=*/false);

    EXPECT_TRUE(restored->get(kOp, keyed(KeyGroup{69}, "b")).has_value());
    EXPECT_FALSE(restored->get(kOp, keyed(KeyGroup{36}, "a")).has_value())
        << "a rescaled subtask kept an entry outside its range";
    EXPECT_EQ(dropped_total() - before, 1u);
}

TEST(RestoreKeyGroupDrop, TheWorkerNarrowsOnlyWhenTheDeployNamesAParent) {
    using clink::cluster::DeploymentTask;
    using clink::cluster::kRestoreFromSelf;
    using clink::cluster::restore_key_group_narrowing;

    // Every planned task carries its key-group range. For a subtask restoring
    // its own snapshot it is not a filter.
    DeploymentTask own;
    own.key_group_first = 64;
    own.key_group_last = 128;
    ASSERT_EQ(own.restore_from_subtask_idx, kRestoreFromSelf);
    EXPECT_TRUE(restore_key_group_narrowing(own).covers_all());

    // With a rescale parent named, the subtask keeps its share.
    DeploymentTask child = own;
    child.restore_from_subtask_idx = 0;
    const auto share = restore_key_group_narrowing(child);
    EXPECT_FALSE(share.covers_all());
    EXPECT_TRUE(share.contains(KeyGroup{64}));
    EXPECT_TRUE(share.contains(KeyGroup{127}));
    EXPECT_FALSE(share.contains(KeyGroup{63}));

    // A parent named with no range set: the whole key space, which keeps
    // data when the two disagree.
    DeploymentTask unset;
    unset.restore_from_subtask_idx = 0;
    EXPECT_TRUE(restore_key_group_narrowing(unset).covers_all());
}
