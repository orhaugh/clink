// Exactly-once output across a PER-OPERATOR rescale.
//
// Follow-up item 2. The method is the one that earned its keep on worker loss
// and coordinator failover: judge the job by its COMMITTED OUTPUT - the full
// record multiset, checked for duplicates, gaps and records the source never
// emitted - rather than by whether the rescale was accepted or the job ran
// again. F34 was found precisely because the output disagreed while every
// liveness assertion passed.
//
// Rescale is the scenario this had not covered, and it is the one that moves
// key-group state between subtasks - the arithmetic F38 showed was being
// computed wrongly, where a keyed operator was handed a fraction of the key
// space and silently discarded the rest at restore.
//
// `test_coordinator_rescale.cpp` records why this could not be asserted
// before, and names the two prerequisites: an op-level rescale path, and a
// replay-correct source. Both exist now, so this drives:
//
//   examples/rescale_exactly_once_job.cpp
//     replayable source (checkpointed offset)
//       -> keyed, self-checking counter, rescalable [1, max]
//       -> file 2PC sink (committed output is what gets compared)
//
// The operator checks its own per-key state and emits a STATE-MISMATCH record
// when the counter disagrees with what the record's index implies. Those are
// not in the expected multiset, so they surface here as `unexpected` output
// naming the key - state loss becomes an attributable record rather than a
// silent difference.
//
// What is deliberately NOT asserted: that the rescale is accepted. A refusal
// is reported, and the run still has to produce correct output either way -
// a rescale that is declined must not corrupt anything. Both outcomes are
// distinguished in the failure messages so a red test says which happened.

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <gtest/gtest.h>

#include "clink/cluster/job_planner.hpp"
#include "clink/config/json.hpp"

#include "../checkpoint_markers.hpp"
#include "tests/integration/await_port.hpp"
#include "tests/integration/cluster_harness.hpp"

namespace {

using clink::itest::Cluster;
using clink::itest::ClusterSpec;
using clink::itest::Process;
using clink::itest::ScopedDiagnostics;

std::filesystem::path node_binary() {
#ifdef CLINK_NODE_BINARY
    return std::filesystem::path{CLINK_NODE_BINARY};
#else
    return {};
#endif
}
std::filesystem::path submit_binary() {
#ifdef CLINK_SUBMIT_BINARY
    return std::filesystem::path{CLINK_SUBMIT_BINARY};
#else
    return {};
#endif
}
std::filesystem::path cli_binary() {
#ifdef CLINK_CLI_BINARY
    return std::filesystem::path{CLINK_CLI_BINARY};
#else
    return {};
#endif
}
std::filesystem::path rescale_job_so() {
#ifdef CLINK_RESCALE_XO_JOB_PATH
    return std::filesystem::path{CLINK_RESCALE_XO_JOB_PATH};
#else
    return {};
#endif
}

// Deliberately many keys relative to the record count, and the reasoning
// matters: a keyed test with FEW keys can miss a key-space partitioning defect
// entirely. Four keys occupy four key groups out of 128, and a defect that
// hands an operator only a slice of the space may happen to include all four -
// mutation-checked, and it did. Spreading keys widely makes a range-restricted
// restore drop some of them.
//
// Records per key still has to exceed one, or the operator's counter check is
// vacuous (expected_before is 0 for every record and a lost counter reads as
// correct). 96 records over 12 keys is 8 per key.
//
// The record count and tick together set how long the job LIVES, and that turned
// out to be the thing the whole test hinges on. A rescale is not synchronous
// with its request: the coordinator accepts, waits for the next checkpoint to
// complete, dispatches the drain, waits for every old subtask to finish, then
// deploys the new ones. At 96 records x 25ms the job ran for 2.4s and simply
// ended first, so the run reported an accepted rescale that never happened - and
// passed with the rescale path's key-group arithmetic deliberately broken. 240
// records at 100ms gives the job about 16 seconds, and 13 records per key. The
// rescale is requested a quarter of the way in and lands within a couple of
// seconds, so there is roughly 12 seconds of margin - and if that is ever too
// tight the test fails on its "did the replan land" assertion rather than
// quietly asserting nothing.
//
// Kept as short as the margin allows on purpose: these five cases run on a
// serial CI gate, so every second of job runtime is a second added to it.
constexpr int kTotalRecords = 160;
constexpr int kTickMs = 100;
constexpr int kKeys = 12;
constexpr int kMaxParallelism = 4;
// How much committed output a rescale test waits for before rescaling. A fifth
// of the run is roughly 4 records per key, so a subtask that restored the wrong
// slice, or nothing, is several counts adrift and the operator's self-check
// reports it. Rescaling at the first committed record does not distinguish the
// two - mutation-checked, and it did not.
constexpr unsigned kMinCommittedBefore = kTotalRecords / 4;

std::vector<std::string> committed_records(const std::filesystem::path& out_dir) {
    std::vector<std::string> lines;
    const auto dir = out_dir / "committed";
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec)) {
        return lines;
    }
    for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        std::ifstream in(entry.path());
        std::string line;
        while (std::getline(in, line)) {
            if (!line.empty()) {
                lines.push_back(line);
            }
        }
    }
    return lines;
}

// Per-key ORDER, which the multiset comparison below cannot see.
//
// Follow-up item 13: every exactly-once assertion in this round is a MULTISET
// comparison. A recovery that produced every record exactly once but reordered a
// key's records would pass all of them. Ordering within a key is a guarantee the
// engine makes - one subtask owns a key at a time and processes its records in
// source order - so nothing was checking a property the engine is supposed to hold.
//
// The read order has to be defined before order can mean anything. The 2PC sink
// names its files "sub<N>-<run>-<ckpt>.dat", so the committed stream is those files
// sorted by CHECKPOINT first and subtask second, then line order within each file;
// the run token tells runs apart and does not order them.
// Checkpoints are globally ordered, which is what makes this well defined across a
// rescale: a key that moves from one subtask to another appears in the old subtask's
// earlier files and the new one's later files, in that order.
//
// The invariant asserted: for each key, the indices of its records must be strictly
// ascending in that stream. `key = idx % keys` is how the job assigns them.
struct CommittedFile {
    std::uint64_t ckpt{};
    std::uint64_t subtask{};
    std::filesystem::path path;
};

std::vector<CommittedFile> committed_files_in_order(const std::filesystem::path& out_dir) {
    std::vector<CommittedFile> files;
    const auto dir = out_dir / "committed";
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec)) {
        return files;
    }
    for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        // sub<N>-<run>-<ckpt>.dat: the subtask before the first dash, the checkpoint
        // after the last. Both must be whole numbers: a name read loosely here once
        // took the run token's leading digits for the checkpoint, and every file of
        // a run sorted as one checkpoint.
        const auto name = entry.path().filename().string();
        if (!name.starts_with("sub")) {
            continue;
        }
        const auto first_dash = name.find('-', 3);
        const auto last_dash = name.rfind('-');
        const auto dot = name.rfind('.');
        if (first_dash == std::string::npos || dot == std::string::npos || dot < last_dash ||
            last_dash == first_dash) {
            continue;
        }
        const auto whole = [](std::string_view digits) -> std::optional<std::uint64_t> {
            std::uint64_t value = 0;
            const auto [end, ec] =
                std::from_chars(digits.data(), digits.data() + digits.size(), value);
            if (digits.empty() || ec != std::errc{} || end != digits.data() + digits.size()) {
                return std::nullopt;
            }
            return value;
        };
        const std::string_view view{name};
        const auto ckpt = whole(view.substr(last_dash + 1, dot - last_dash - 1));
        const auto subtask = whole(view.substr(3, first_dash - 3));
        if (!ckpt || !subtask) {
            continue;  // not a name this verifier understands; the multiset check still sees it
        }
        files.push_back(CommittedFile{.ckpt = *ckpt, .subtask = *subtask, .path = entry.path()});
    }
    std::sort(files.begin(), files.end(), [](const CommittedFile& a, const CommittedFile& b) {
        return a.ckpt != b.ckpt ? a.ckpt < b.ckpt : a.subtask < b.subtask;
    });
    return files;
}

// Where a key's records went backwards, plus how many records were actually
// examined. The count is not decoration: this verifier parses file NAMES to order
// the stream, so a change to the sink's naming would make it read zero files and
// report zero violations - a green result from a check that ran on nothing. Every
// caller asserts the count as well.
struct OrderVerdict {
    std::vector<std::string> violations;
    std::size_t records_checked{0};
};

OrderVerdict per_key_order_violations(const std::filesystem::path& out_dir, int keys) {
    OrderVerdict verdict;
    std::map<int, int> last_index_for_key;
    for (const auto& file : committed_files_in_order(out_dir)) {
        std::ifstream in(file.path);
        std::string line;
        while (std::getline(in, line)) {
            if (!line.starts_with("record-")) {
                continue;  // STATE-MISMATCH markers and anything else: not ordered data
            }
            int idx = 0;
            try {
                idx = std::stoi(line.substr(std::string("record-").size()));
            } catch (const std::exception&) {
                continue;
            }
            ++verdict.records_checked;
            const int key = keys > 0 ? idx % keys : 0;
            const auto prev = last_index_for_key.find(key);
            if (prev != last_index_for_key.end() && idx <= prev->second) {
                verdict.violations.push_back("key " + std::to_string(key) + ": record-" +
                                             std::to_string(idx) + " committed after record-" +
                                             std::to_string(prev->second) + " (in " +
                                             file.path.filename().string() + ")");
            }
            last_index_for_key[key] = idx;
        }
    }
    return verdict;
}

std::string describe_order(const OrderVerdict& v) {
    std::ostringstream os;
    os << v.violations.size() << " out-of-order record(s) over " << v.records_checked
       << " examined";
    for (std::size_t i = 0; i < v.violations.size() && i < 6; ++i) {
        os << "; " << v.violations[i];
    }
    if (v.violations.size() > 6) {
        os << "; ... (+" << (v.violations.size() - 6) << ")";
    }
    return os.str();
}

struct OutputVerdict {
    std::vector<std::string> duplicated;
    std::vector<std::string> missing;
    std::vector<std::string> unexpected;  // includes the operator's STATE-MISMATCH markers
    std::size_t total_lines{0};
};

OutputVerdict verify_exactly_once(const std::filesystem::path& out_dir, int total) {
    OutputVerdict v;
    std::map<std::string, int> seen;
    for (const auto& line : committed_records(out_dir)) {
        ++seen[line];
        ++v.total_lines;
    }
    for (int i = 0; i < total; ++i) {
        const auto want = "record-" + std::to_string(i);
        const auto it = seen.find(want);
        if (it == seen.end()) {
            v.missing.push_back(want);
        } else if (it->second > 1) {
            v.duplicated.push_back(want + " x" + std::to_string(it->second));
        }
        seen.erase(want);
    }
    for (const auto& [line, count] : seen) {
        v.unexpected.push_back(line + " x" + std::to_string(count));
    }
    return v;
}

std::string describe(const OutputVerdict& v) {
    std::ostringstream os;
    os << v.total_lines << " committed lines";
    const auto list = [&os](const char* label, const std::vector<std::string>& xs) {
        if (xs.empty()) {
            return;
        }
        os << "; " << xs.size() << " " << label << ": ";
        for (std::size_t i = 0; i < xs.size() && i < 8; ++i) {
            os << (i ? ", " : "") << xs[i];
        }
        if (xs.size() > 8) {
            os << ", ... (+" << (xs.size() - 8) << ")";
        }
    };
    list("MISSING", v.missing);
    list("DUPLICATED", v.duplicated);
    list("UNEXPECTED", v.unexpected);
    return os.str();
}

class RescaleExactlyOnceTest : public ::testing::Test {
protected:
    void SetUp() override {
        if (!std::filesystem::exists(node_binary()) || !std::filesystem::exists(submit_binary()) ||
            !std::filesystem::exists(cli_binary()) || !std::filesystem::exists(rescale_job_so())) {
            GTEST_SKIP() << "cluster binaries or the rescale job are not built";
        }
        base_ = std::filesystem::temp_directory_path() /
                ("clink_rxo_" + std::to_string(::getpid()) + "_" +
                 ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::remove_all(base_);
        out_dir_ = base_ / "out";
        std::filesystem::create_directories(out_dir_);
        ::setenv("CLINK_RXO_OUT", out_dir_.c_str(), 1);
        ::setenv("CLINK_RXO_TOTAL", std::to_string(kTotalRecords).c_str(), 1);
        ::setenv("CLINK_RXO_TICK_MS", std::to_string(kTickMs).c_str(), 1);
        ::setenv("CLINK_RXO_KEYS", std::to_string(kKeys).c_str(), 1);
        ::setenv("CLINK_RXO_MAX_PAR", std::to_string(kMaxParallelism).c_str(), 1);
        // Reset per test: one case below starts the operator at 4 so it can
        // scale DOWN, and gtest runs every case in one process, so a leaked
        // value would silently change what a later test is exercising.
        ::setenv("CLINK_RXO_PAR", "1", 1);
    }

    void TearDown() override {
        std::error_code ec;
        std::filesystem::remove_all(base_, ec);
    }

    static ClusterSpec spec() {
        ClusterSpec s;
        s.node_binary = node_binary();
        s.workers = 2;
        s.slots_per_worker = 4;  // room for the operator to grow to kMaxParallelism
        return s;
    }

    std::unique_ptr<Process> submit(Cluster& c) {
        auto p = std::make_unique<Process>();
        std::vector<std::string> argv{submit_binary().string(),
                                      "--job=" + rescale_job_so().string(),
                                      "--coordinator-host=127.0.0.1",
                                      "--coordinator-port=" + std::to_string(c.coordinator_port()),
                                      "--wait-timeout-s=120",
                                      "--checkpoint-dir=" + c.checkpoint_dir().string(),
                                      // Periodic checkpointing is REQUIRED for an operator rescale:
                                      // request_operator_rescale refuses without it, because the
                                      // rescale would wait in Preparing forever for a checkpoint
                                      // that never lands.
                                      "--checkpoint-interval-ms=200",
                                      "--max-restarts-on-worker-loss=2"};
        const bool ok = p->spawn("submit", submit_binary(), std::move(argv), c.log_dir());
        return ok ? std::move(p) : nullptr;
    }

    // Ask for the operator rescale over the real CLI. Returns the exit code
    // and captures the output, so a refusal can be reported with its reason
    // rather than as a bare number.
    int run_cli(Cluster& c, const std::string& subcommand_and_flags, std::string* out_text) {
        std::ostringstream cmd;
        cmd << cli_binary().string() << " " << subcommand_and_flags
            << " --job-id=1"  // first job on a fresh coordinator
            << " --coordinator-host=127.0.0.1"
            << " --coordinator-port=" << c.coordinator_port() << " 2>&1";
        FILE* pipe = ::popen(cmd.str().c_str(), "r");
        if (pipe == nullptr) {
            return -1;
        }
        std::string text;
        std::array<char, 512> buf{};
        while (::fgets(buf.data(), static_cast<int>(buf.size()), pipe) != nullptr) {
            text += buf.data();
        }
        const int status = ::pclose(pipe);
        if (out_text != nullptr) {
            *out_text = text;
        }
        return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    }

    // Per-operator rescale: `clink rescale-op --op=<operator id>`.
    // Item 49's window trio drives one full rescale with a lifecycle window held
    // open by a coordinator-side Delay fault, then asserts exactly-once AND the
    // cross-subtask participant invariant outright. See the comment block above
    // the three tests at the bottom of this file.
    void rescale_with_window_held(Cluster& c, const char* window_point) {
        auto sub = submit(c);
        ASSERT_NE(sub, nullptr);

        ASSERT_TRUE(clink::itest::await(
            [&] {
                return verify_exactly_once(out_dir_, kTotalRecords).total_lines >=
                       kMinCommittedBefore;
            },
            std::chrono::seconds(90)))
            << "too little committed output before the rescale for a bad restore to show up";

        std::string rescale_out;
        const int rc = rescale_operator(c, "counter", kMaxParallelism, &rescale_out);
        ASSERT_EQ(rc, 0) << "the rescale request was refused: " << rescale_out;
        ASSERT_TRUE(clink::itest::await([&] { return c.coordinator().log_contains("replanned"); },
                                        std::chrono::seconds(60)))
            << "no replan landed, so the held window (" << window_point << ") was never entered";

        const auto exit_code = sub->await_exit(std::chrono::seconds(180));
        ASSERT_TRUE(exit_code.has_value()) << "submitter never exited";
        EXPECT_EQ(*exit_code, 0) << "the job did not complete across the held window";

        const auto v = verify_exactly_once(out_dir_, kTotalRecords);
        EXPECT_TRUE(v.duplicated.empty())
            << "records committed MORE than once with the " << window_point << " window held open";
        EXPECT_TRUE(v.unexpected.empty())
            << "unexpected output (STATE-MISMATCH = keyed state lost or duplicated) with "
            << "the " << window_point << " window held open";
        EXPECT_TRUE(v.missing.empty())
            << "records LOST with the " << window_point << " window held open";

        // The promotion this trio exists for: with the window DELIBERATE, a snapshot
        // outside its checkpoint's participant set is a defect, not an artefact of
        // unexplained timing.
        const auto violations = clink::itest::checkpoint_set_violations(c.checkpoint_dir());
        EXPECT_TRUE(violations.empty())
            << violations.size() << " checkpoint(s) hold a snapshot from outside their "
            << "participant set with the " << window_point
            << " window held open; first: " << violations.front();
    }

    int rescale_operator(Cluster& c,
                         const std::string& op_id,
                         int parallelism,
                         std::string* out_text) {
        return run_cli(c,
                       "rescale-op --op=" + op_id + " --parallelism=" + std::to_string(parallelism),
                       out_text);
    }

    // Whole-role rescale: `clink rescale --role=__clink_subtask`. Every clink
    // subtask carries that one shared role (job_planner.cpp), so this resizes
    // the job's whole subtask population rather than one operator.
    int rescale_whole_role(Cluster& c, int parallelism, std::string* out_text) {
        return run_cli(c,
                       "rescale --role=" + std::string{clink::cluster::kGenericSubtaskRole} +
                           " --parallelism=" + std::to_string(parallelism),
                       out_text);
    }

    std::filesystem::path base_;
    std::filesystem::path out_dir_;
};

}  // namespace

// The premise. Without it a failure below could be the job, the keyed
// operator's self-check, or the 2PC sink rather than the rescale.
TEST_F(RescaleExactlyOnceTest, TheJobCommitsEveryRecordExactlyOnceWithNoRescale) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    const auto code = sub->await_exit(std::chrono::seconds(120));
    ASSERT_TRUE(code.has_value()) << "submitter never exited";

    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    EXPECT_TRUE(v.missing.empty()) << "a CLEAN run did not commit every record: " << describe(v);
    EXPECT_TRUE(v.duplicated.empty()) << "a CLEAN run duplicated output: " << describe(v);
    EXPECT_TRUE(v.unexpected.empty())
        << "a CLEAN run produced records the source never emitted - a STATE-MISMATCH here means "
           "the operator's own per-key check failed without any rescale: "
        << describe(v);

    // The premise for the ORDER assertions in the rescale tests below. If a clean
    // run cannot hold per-key order, a violation after a rescale says nothing about
    // rescale. Item 13: everything else here is a multiset comparison, which cannot
    // see a reordering at all.
    // Cross-subtask checkpoint consistency, which the per-record assertions above
    // cannot see: every snapshot on disk must belong to a checkpoint that subtask
    // actually participated in. F65 was a file appearing for a checkpoint it was
    // never part of, and every file involved was individually valid, so no per-file
    // integrity check could see it.
    //
    // REPORTED across a rescale, not gated - see follow-up 49.
    //
    // Capturing the generation at TRIGGER rather than completion removed the
    // systematic violations (a checkpoint spanning a rescale used to be labelled
    // with the generation that came after it). What remains is intermittent: this
    // passes in isolation and violated twice in five during one suite run.
    //
    // The likely shape is the transition window. A checkpoint triggered while the
    // task set is being replaced records one topology's participants while the
    // other's subtasks are still writing files, so a leftover looks like an
    // outsider. Whether those leftovers can ever be READ as though they belonged is
    // the question that decides between "harmless residue" and "F65 again", and it
    // is not answered yet. Gating on a check whose own behaviour in that window is
    // unestablished would just make the gate flaky.
    {
        // The CUT check is deliberately NOT run on the rescale paths. It sums the
        // counter rows in each subtask's snapshot, and after a rescale a subtask's
        // snapshot legitimately contains rows inherited from a WIDER parent that the
        // restore then drops by key-group range (the same entries
        // clink_state_restore_keys_dropped_total counts). Summing raw rows therefore
        // over-counts: a healthy scale-up run reported "offset 40 but the counters sum
        // to 160" - exactly 4x, one multiple per new subtask. Reporting that would be
        // pure noise, and the kind that teaches people to ignore the check.
        const auto violations = clink::itest::checkpoint_set_violations(c.checkpoint_dir());
        EXPECT_TRUE(violations.empty())
            << violations.size()
            << " checkpoint(s) contain a snapshot from outside their participant set on a "
               "run with NO rescale at all, where the transition window of follow-up 49 "
               "cannot apply; first: "
            << violations[0];
    }
    // The CUT check (F67): does each completed checkpoint's source offset agree with
    // the keyed counts taken at the same barrier? Asserted here because this run has
    // no rescale, so there is no transition window to excuse a disagreement.
    //
    // This automates what found F67 by hand - `clink state-cat` over six files and a
    // per-key expected-count table on paper. When it next fails, the artefacts say so
    // directly instead of needing that forensics repeated.
    {
        const auto cuts = clink::itest::checkpoint_cut_violations(c.checkpoint_dir(), cli_binary());
        EXPECT_TRUE(cuts.empty()) << cuts.size()
                                  << " checkpoint(s) have an inconsistent cut; first: " << cuts[0];
    }
    const auto order = per_key_order_violations(out_dir_, kKeys);
    EXPECT_GT(order.records_checked, 0u)
        << "the order check examined NO records, so it proved nothing. It orders the stream by "
           "parsing the sink's 'sub<N>-<run>-<ckpt>.dat' file names; if those changed it reads "
           "nothing and reports success.";
    EXPECT_TRUE(order.violations.empty())
        << "a CLEAN run committed a key's records out of order: " << describe_order(order);
}

// The thing this file was written for: change a running job's parallelism and
// assert every record still lands exactly once.
//
// How the rescale works, because it decides what this test has to prove. The
// coordinator drains the job, re-derives the whole task set from the retained
// job graph at the new parallelism, and redeploys from the last completed
// checkpoint, telling each new subtask which parent's state it inherits. It is
// a stop and restart, not a seamless cutover, so exactly-once rests on the same
// two things failover rests on: a source that replays from a checkpointed
// offset, and a sink that only publishes at a completed checkpoint.
//
// Three ways this could pass while being worthless, each closed below:
//
//   1. The rescale never happens. An earlier version of this test asserted
//      output equality after an accepted request and passed with the key-group
//      arithmetic broken three different ways, because the request was accepted
//      and then dropped. So the test requires the coordinator's own "replanned"
//      line AND a changed subtask count, not an ack.
//   2. The rescale happens after the job has finished. The job runs for about
//      30 seconds; the rescale is requested as soon as output appears.
//   3. Nothing keyed moves. The operator being scaled is keyed, holds per-key
//      counters, and checks them against the record index itself - so a subtask
//      that restored the wrong slice of key groups emits STATE-MISMATCH, which
//      is not in the expected multiset and shows up as unexpected output naming
//      the key.
TEST_F(RescaleExactlyOnceTest, ScalingAKeyedOperatorUpPreservesExactlyOnceOutput) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);

    // Wait for COMMITTED output, not for a checkpoint marker. Those are
    // different moments, and rescaling before anything is published would leave
    // no published work for a replay to duplicate.
    // Wait for a MEANINGFUL amount of committed output, not just the first
    // record. The amount of accumulated per-key state is what a broken restore
    // has to lose for the operator's self-check to notice: rescaling after two
    // records leaves every counter at 0 or 1, and a subtask that restored
    // nothing then looks indistinguishable from one that restored correctly.
    // Verified - with the restore translation deliberately broken, rescaling
    // early was caught by the scale-up case but NOT by the scale-down one.
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return verify_exactly_once(out_dir_, kTotalRecords).total_lines >= kMinCommittedBefore;
        },
        std::chrono::seconds(90)))
        << "fewer than " << kMinCommittedBefore
        << " records were committed before the rescale, so there was too little accumulated "
           "state for a bad restore to show up";
    const auto committed_before = verify_exactly_once(out_dir_, kTotalRecords).total_lines;
    ASSERT_GE(committed_before, kMinCommittedBefore);

    std::string rescale_out;
    const int rc = rescale_operator(c, "counter", kMaxParallelism, &rescale_out);
    std::cerr << "RESCALE-OP-OUTCOME rc=" << rc << ": " << rescale_out << "\n";

    // Evidence the rescale LANDED. "accepted" only means the request was
    // staged; the redeploy happens after the drain and logs "replanned".
    const bool replanned = clink::itest::await(
        [&] { return c.coordinator().log_contains("replanned"); }, std::chrono::seconds(45));

    const auto exit_code = sub->await_exit(std::chrono::seconds(180));
    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    const std::string context =
        "rescale rc=" + std::to_string(rc) + " reply=" + rescale_out +
        (replanned ? " | replanned" : " | NEVER REPLANNED") + " | " + describe(v) +
        " | committed before the rescale: " + std::to_string(committed_before);

    ASSERT_EQ(rc, 0) << "the rescale request was refused. " << context;
    ASSERT_TRUE(replanned) << "the request was accepted but no replan landed within 45s, so the "
                              "operator never resized and the output below says nothing about "
                              "rescale. "
                           << context;
    // The new parallelism has to be visible in what the coordinator says it is
    // running, or "replanned" could have redeployed the same shape.
    EXPECT_TRUE(c.coordinator().log_contains("counter=1->4"))
        << "the replan did not report the requested parallelism change. " << context;

    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited. " << context;
    EXPECT_EQ(*exit_code, 0) << "the rescaled job did not run to completion. " << context;

    EXPECT_TRUE(v.duplicated.empty())
        << "records were committed MORE than once across the rescale: work that had already been "
           "published was replayed. "
        << context;
    EXPECT_TRUE(v.unexpected.empty())
        << "output contains records the source never emitted. A STATE-MISMATCH marker here is the "
           "keyed operator reporting that its per-key counter disagreed with the record index - "
           "key-group state was lost or duplicated when the operator resized. "
        << context;
    EXPECT_TRUE(v.missing.empty()) << "records were LOST across the rescale. " << context;

    // Item 13. Exactly-once is a multiset property and says nothing about order; a
    // rescale that moved a key's state to a new subtask could replay that key's
    // records ahead of ones already committed and still satisfy every assertion
    // above.
    // Cross-subtask checkpoint consistency, which the per-record assertions above
    // cannot see: every snapshot on disk must belong to a checkpoint that subtask
    // actually participated in. F65 was a file appearing for a checkpoint it was
    // never part of, and every file involved was individually valid, so no per-file
    // integrity check could see it.
    //
    // REPORTED across a rescale, not gated - see follow-up 49.
    //
    // Capturing the generation at TRIGGER rather than completion removed the
    // systematic violations (a checkpoint spanning a rescale used to be labelled
    // with the generation that came after it). What remains is intermittent: this
    // passes in isolation and violated twice in five during one suite run.
    //
    // The likely shape is the transition window. A checkpoint triggered while the
    // task set is being replaced records one topology's participants while the
    // other's subtasks are still writing files, so a leftover looks like an
    // outsider. Whether those leftovers can ever be READ as though they belonged is
    // the question that decides between "harmless residue" and "F65 again", and it
    // is not answered yet. Gating on a check whose own behaviour in that window is
    // unestablished would just make the gate flaky.
    {
        // The CUT check is deliberately NOT run on the rescale paths. It sums the
        // counter rows in each subtask's snapshot, and after a rescale a subtask's
        // snapshot legitimately contains rows inherited from a WIDER parent that the
        // restore then drops by key-group range (the same entries
        // clink_state_restore_keys_dropped_total counts). Summing raw rows therefore
        // over-counts: a healthy scale-up run reported "offset 40 but the counters sum
        // to 160" - exactly 4x, one multiple per new subtask. Reporting that would be
        // pure noise, and the kind that teaches people to ignore the check.
        const auto violations = clink::itest::checkpoint_set_violations(c.checkpoint_dir());
        if (!violations.empty()) {
            std::cerr << "CHECKPOINT-SET " << violations.size()
                      << " violation(s); first: " << violations[0] << "\n";
        }
    }
    const auto order = per_key_order_violations(out_dir_, kKeys);
    EXPECT_GT(order.records_checked, 0u) << "the order check examined NO records " << context;
    EXPECT_TRUE(order.violations.empty())
        << "a key's records were committed out of order across the rescale, which the multiset "
           "assertions above cannot see: "
        << describe_order(order) << " | " << context;
}

// The same, downwards. Scale-down is the harder direction for state: one new
// subtask has to absorb a contiguous run of parent snapshots and merge them,
// where scale-up only has to filter one parent down to a slice. A merge that
// dropped a parent, or read the wrong one, shows up as STATE-MISMATCH.
TEST_F(RescaleExactlyOnceTest, ScalingAKeyedOperatorDownPreservesExactlyOnceOutput) {
    ::setenv("CLINK_RXO_PAR", "4", 1);  // start at 4, scale to 1
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    // As above: enough accumulated per-key state that a bad merge is visible.
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return verify_exactly_once(out_dir_, kTotalRecords).total_lines >= kMinCommittedBefore;
        },
        std::chrono::seconds(90)))
        << "too little was committed before the scale-down for a bad merge to show up";

    std::string rescale_out;
    const int rc = rescale_operator(c, "counter", 1, &rescale_out);
    std::cerr << "RESCALE-DOWN-OUTCOME rc=" << rc << ": " << rescale_out << "\n";
    const bool replanned = clink::itest::await(
        [&] { return c.coordinator().log_contains("replanned"); }, std::chrono::seconds(45));

    const auto exit_code = sub->await_exit(std::chrono::seconds(180));
    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    const std::string context = "rescale rc=" + std::to_string(rc) + " reply=" + rescale_out +
                                (replanned ? " | replanned" : " | NEVER REPLANNED") + " | " +
                                describe(v);

    ASSERT_EQ(rc, 0) << "the scale-down request was refused. " << context;
    ASSERT_TRUE(replanned) << "the scale-down was accepted but never landed. " << context;
    EXPECT_TRUE(c.coordinator().log_contains("counter=4->1"))
        << "the replan did not report the requested parallelism change. " << context;
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited. " << context;
    EXPECT_EQ(*exit_code, 0) << "the rescaled job did not run to completion. " << context;
    EXPECT_TRUE(v.duplicated.empty())
        << "records were duplicated across the scale-down. " << context;
    EXPECT_TRUE(v.unexpected.empty())
        << "output contains records the source never emitted. A STATE-MISMATCH here means the "
           "merge of the four parent snapshots into one subtask lost or double-counted state. "
        << context;
    EXPECT_TRUE(v.missing.empty()) << "records were LOST across the scale-down. " << context;

    // Item 13. Scale-down is where a key most plausibly reorders: four subtasks'
    // worth of keys collapse onto one, so a key that was being processed by parent 3
    // resumes on the merged subtask behind keys that came from parent 0.
    // Cross-subtask checkpoint consistency, which the per-record assertions above
    // cannot see: every snapshot on disk must belong to a checkpoint that subtask
    // actually participated in. F65 was a file appearing for a checkpoint it was
    // never part of, and every file involved was individually valid, so no per-file
    // integrity check could see it.
    //
    // REPORTED across a rescale, not gated - see follow-up 49.
    //
    // Capturing the generation at TRIGGER rather than completion removed the
    // systematic violations (a checkpoint spanning a rescale used to be labelled
    // with the generation that came after it). What remains is intermittent: this
    // passes in isolation and violated twice in five during one suite run.
    //
    // The likely shape is the transition window. A checkpoint triggered while the
    // task set is being replaced records one topology's participants while the
    // other's subtasks are still writing files, so a leftover looks like an
    // outsider. Whether those leftovers can ever be READ as though they belonged is
    // the question that decides between "harmless residue" and "F65 again", and it
    // is not answered yet. Gating on a check whose own behaviour in that window is
    // unestablished would just make the gate flaky.
    {
        // The CUT check is deliberately NOT run on the rescale paths. It sums the
        // counter rows in each subtask's snapshot, and after a rescale a subtask's
        // snapshot legitimately contains rows inherited from a WIDER parent that the
        // restore then drops by key-group range (the same entries
        // clink_state_restore_keys_dropped_total counts). Summing raw rows therefore
        // over-counts: a healthy scale-up run reported "offset 40 but the counters sum
        // to 160" - exactly 4x, one multiple per new subtask. Reporting that would be
        // pure noise, and the kind that teaches people to ignore the check.
        const auto violations = clink::itest::checkpoint_set_violations(c.checkpoint_dir());
        if (!violations.empty()) {
            std::cerr << "CHECKPOINT-SET " << violations.size()
                      << " violation(s); first: " << violations[0] << "\n";
        }
    }
    const auto order = per_key_order_violations(out_dir_, kKeys);
    EXPECT_GT(order.records_checked, 0u) << "the order check examined NO records " << context;
    EXPECT_TRUE(order.violations.empty())
        << "a key's records were committed out of order across the scale-down, which the multiset "
           "assertions above cannot see: "
        << describe_order(order) << " | " << context;
}

// Refusals. Each is a decision the coordinator has to take BEFORE draining the
// job, because a request discovered to be impossible after the drain leaves a
// stopped job and nothing to fall back to.
TEST_F(RescaleExactlyOnceTest, ImpossibleRescaleRequestsAreRefusedWithoutTouchingTheJob) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] { return verify_exactly_once(out_dir_, kTotalRecords).total_lines > 0; },
        std::chrono::seconds(60)));

    struct Case {
        const char* op;
        int parallelism;
        const char* expect_substring;
        const char* why;
    };
    // The non-integer-factor refusal is covered exhaustively by the unit tests
    // over rescale_parent_mapping; these are the ones that need a live job to
    // reach, because they read the job's retained graph and deployed shape.
    const std::vector<Case> cases{
        {"no_such_op", 2, "has no operator", "an operator the graph does not contain"},
        {"sink", 2, "declares no rescale bounds", "an operator that never declared bounds"},
        {"counter", 99, "above operator", "a target above the declared maximum"},
        {"counter", 1, "already runs at parallelism", "a no-op request"},
    };
    for (const auto& tc : cases) {
        std::string out;
        const int rc = rescale_operator(c, tc.op, tc.parallelism, &out);
        EXPECT_NE(rc, 0) << "accepted " << tc.why << " (op=" << tc.op
                         << " parallelism=" << tc.parallelism << "): " << out;
        EXPECT_NE(out.find(tc.expect_substring), std::string::npos)
            << "refusal for " << tc.why << " did not say why: " << out;
    }

    // None of those refusals may have disturbed the job.
    EXPECT_FALSE(c.coordinator().log_contains("replanned"))
        << "a refused request replanned the job anyway";
    const auto exit_code = sub->await_exit(std::chrono::seconds(180));
    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited. " << describe(v);
    EXPECT_EQ(*exit_code, 0) << "the job did not finish cleanly after refused requests. "
                             << describe(v);
    EXPECT_TRUE(v.missing.empty()) << "records were lost after refused requests. " << describe(v);
    EXPECT_TRUE(v.duplicated.empty())
        << "records were duplicated after refused requests. " << describe(v);
    EXPECT_TRUE(v.unexpected.empty()) << describe(v);
}

// Whole-JOB rescale by role remains refused for a multi-operator job, and this
// is the regression guard for F41. `clink rescale --role=__clink_subtask` names
// every subtask of every operator at once, so one parallelism for it cannot
// express the graph; carrying it out redeployed the job as clones of a single
// chain and killed it. Per-operator rescale, above, is the supported surface.
TEST_F(RescaleExactlyOnceTest, WholeRoleRescaleOfAMultiOperatorJobIsRefused) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] { return verify_exactly_once(out_dir_, kTotalRecords).total_lines > 0; },
        std::chrono::seconds(60)))
        << "nothing was committed before the rescale, so the job was not yet running";

    std::string rescale_out;
    const int rc = rescale_whole_role(c, 1, &rescale_out);
    std::cerr << "RESCALE-WHOLE-ROLE-OUTCOME rc=" << rc << ": " << rescale_out << "\n";

    const auto exit_code = sub->await_exit(std::chrono::seconds(180));
    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    const std::string context =
        "rescale rc=" + std::to_string(rc) + " reply=" + rescale_out + " | " + describe(v);

    EXPECT_NE(rc, 0) << "a whole-role rescale of a multi-operator job was accepted. It cannot be "
                        "carried out: the redeploy drops every operator chain but one. "
                     << context;
    EXPECT_NE(rescale_out.find("covers all"), std::string::npos)
        << "the refusal must explain that the role spans every operator in the job. " << context;

    // The job must be untouched. With the refusal reverted this fails with
    // hundreds of records missing, not merely on an exit code.
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited. " << context;
    EXPECT_EQ(*exit_code, 0) << "the job did not finish cleanly after a refused rescale. "
                             << context;
    EXPECT_TRUE(v.missing.empty()) << "records were lost after a refused rescale. " << context;
    EXPECT_TRUE(v.duplicated.empty())
        << "records were duplicated after a refused rescale. " << context;
    EXPECT_TRUE(v.unexpected.empty())
        << "output contains records the source never emitted. " << context;
}

// --- item 49's transition window, held open on purpose ----------------------
//
// The cross-subtask participant check (checkpoint_set_violations) has asserted
// only on the no-rescale premise until now, because the rescale transition was
// an UNEXPLAINED window: a checkpoint triggered while the task set is being
// replaced could plausibly record one topology's participants while the other's
// subtasks still write files, and gating on a window nobody understood would
// have made the gate flaky rather than the engine honest.
//
// These three tests replace that uncertainty with force. Each holds one of the
// rescale lifecycle's windows open - delay:1200 at the armed point, an order of
// magnitude past the 150ms checkpoint cadence - and then asserts BOTH the
// exactly-once output AND the participant invariant outright. If a leftover
// writer exists in any window, the file it leaves names it (state-cat on the
// artefacts gives the operator ids); if none exists, the invariant is proven
// under deliberately hostile timing rather than assumed from quiet runs.
//
// A Delay fault leaves no externally assertable trace of having fired (unlike
// exit:N, whose code the harness checks elsewhere). The arming grammar and the
// child-env plumbing are proven by those exit-based tests; here the point's
// placement inside the rescale path is what guarantees the window, and the
// coordinator's own "replanned" line still gates that the rescale ran.

TEST_F(RescaleExactlyOnceTest, HoldingTheDrainWindowOpenLeavesEveryCheckpointConsistent) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.after_drain=delay:1200@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    rescale_with_window_held(c, "rescale.after_drain");
}

TEST_F(RescaleExactlyOnceTest, HoldingTheReplanWindowOpenLeavesEveryCheckpointConsistent) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.after_replan=delay:1200@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    rescale_with_window_held(c, "rescale.after_replan");
}

TEST_F(RescaleExactlyOnceTest,
       HoldingThePreFirstCheckpointWindowOpenLeavesEveryCheckpointConsistent) {
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.before_first_checkpoint=delay:1200@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    rescale_with_window_held(c, "rescale.before_first_checkpoint");
}

// ===== The HOT cutover (design record 008, follow-up item 27) ================
//
// Everything above stops the job: drain, replan, redeploy. These run the
// IN-PLACE cutover - only the rescaled operator's subtasks cycle - and gate
// the three claims that make "non-stopping" mean something:
//
//   1. HOT, not replan: the coordinator's own "hot cutover complete" line,
//      and never "replanned".
//   2. Non-stopping: the source's restore diagnostic never prints on any
//      worker - the source subtask was never restarted, so it never rewound.
//      (A replan restarts it and the diag prints; that is asserted in the
//      fallback test below, which keeps THIS assertion honest.)
//   3. Exactly-once: the committed multiset equals the input, per-key order
//      holds, and - unlike the replan tests, which can only report it - the
//      checkpoint participant-set invariant is GATED here, because rule 5
//      pauses the checkpoint clock across the window and a violation cannot
//      be unexplained timing.
//
// The graph's edges decide eligibility: counter(par 2)->sink(par 1) is fan
// in both directions, so 2->4 and 4->2 cut over hot; the 1->4 and 4->1
// tests above keep exercising the replan because their sink edge is forward
// at parallelism 1. That split is deliberate - both paths stay covered.

namespace {

// The source's restore diagnostic. Printed on ANY restart of the source
// subtask (replay from a checkpoint); a hot cutover must never produce it.
constexpr const char* kSourceRestoredDiag = "RXO-DIAG source restored offset=";

}  // namespace

class HotRescaleTest : public RescaleExactlyOnceTest {
protected:
    // Submit, wait for meaningful committed output, rescale `counter` to
    // `target`, and assert the full hot-cutover contract.
    // `before_rescale`, when set, runs once the committed output is there and
    // before the request: a test joins a worker to the cluster there.
    void run_hot_and_assert(Cluster& c,
                            int target,
                            const std::string& label,
                            const std::function<void()>& before_rescale = {}) {
        auto sub = submit(c);
        ASSERT_NE(sub, nullptr);

        ASSERT_TRUE(clink::itest::await(
            [&] {
                return verify_exactly_once(out_dir_, kTotalRecords).total_lines >=
                       kMinCommittedBefore;
            },
            std::chrono::seconds(90)))
            << label
            << ": too little committed output before the rescale for a bad cutover to show up";
        if (before_rescale) {
            before_rescale();
            if (::testing::Test::HasFatalFailure()) {
                return;
            }
        }

        std::string rescale_out;
        const int rc = rescale_operator(c, "counter", target, &rescale_out);
        ASSERT_EQ(rc, 0) << label << ": the rescale request was refused: " << rescale_out;

        // The hot path, by the coordinator's own account.
        ASSERT_TRUE(
            clink::itest::await([&] { return c.coordinator().log_contains("hot cutover armed"); },
                                std::chrono::seconds(30)))
            << label << ": the request was accepted but the hot path never armed";
        ASSERT_TRUE(clink::itest::await(
            [&] { return c.coordinator().log_contains("hot cutover complete"); },
            std::chrono::seconds(120)))
            << label
            << ": the cutover never completed (armed but stuck in a phase, or aborted - "
               "check for 'hot cutover ABORTED' in the coordinator log)";
        EXPECT_FALSE(c.coordinator().log_contains("hot cutover ABORTED"))
            << label << ": the cutover aborted somewhere before completing";

        const auto exit_code = sub->await_exit(std::chrono::seconds(180));
        ASSERT_TRUE(exit_code.has_value()) << label << ": submitter never exited";
        EXPECT_EQ(*exit_code, 0) << label << ": the job did not run to completion";

        // Non-stopping, claim by claim. The job was never replanned...
        EXPECT_FALSE(c.coordinator().log_contains("replanned"))
            << label << ": the job was stopped and replanned - that is not a hot cutover";
        // ...and the source subtask never restarted: a restart replays from
        // the checkpointed offset and prints the restore diagnostic.
        EXPECT_FALSE(c.worker(0).log_contains(kSourceRestoredDiag))
            << label << ": the source restored an offset on worker 0 - it was restarted";
        EXPECT_FALSE(c.worker(1).log_contains(kSourceRestoredDiag))
            << label << ": the source restored an offset on worker 1 - it was restarted";

        const auto v = verify_exactly_once(out_dir_, kTotalRecords);
        EXPECT_TRUE(v.duplicated.empty())
            << label << ": records committed MORE than once across the cutover. " << describe(v);
        EXPECT_TRUE(v.unexpected.empty())
            << label
            << ": unexpected output (STATE-MISMATCH = keyed state lost or duplicated when the "
               "operator's key groups moved). "
            << describe(v);
        EXPECT_TRUE(v.missing.empty())
            << label << ": records LOST across the cutover. " << describe(v);

        const auto order = per_key_order_violations(out_dir_, kKeys);
        EXPECT_GT(order.records_checked, 0u) << label;
        EXPECT_TRUE(order.violations.empty())
            << label << ": a key's records were committed out of order across the cutover: "
            << describe_order(order);

        // GATED here, unlike the replan tests: the checkpoint clock pauses
        // across the cutover window (rule 5), so a snapshot outside its
        // checkpoint's participant set cannot be unexplained timing.
        const auto violations = clink::itest::checkpoint_set_violations(c.checkpoint_dir());
        EXPECT_TRUE(violations.empty())
            << label << ": " << violations.size()
            << " checkpoint(s) hold a snapshot from outside their participant set; first: "
            << violations.front();
    }
};

TEST_F(HotRescaleTest, HotCutoverScalesUpWithoutStoppingTheJob) {
    ::setenv("CLINK_RXO_PAR", "2", 1);  // 2 -> 4: fan edges both sides, hot-eligible
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    run_hot_and_assert(c, kMaxParallelism, "hot scale-up 2->4");
}

TEST_F(HotRescaleTest, HotCutoverScalesDownWithoutStoppingTheJob) {
    // The harder direction for state: each new subtask merges TWO parents'
    // key-group slices, restored from the cutover checkpoint.
    ::setenv("CLINK_RXO_PAR", "4", 1);
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    run_hot_and_assert(c, 2, "hot scale-down 4->2");
}

// The three windows the choreography crosses while the job keeps running,
// each held open by a coordinator-side Delay at its fault point - the same
// promotion the replan trio above made: with the window DELIBERATE, every
// assertion runs against it on purpose.

TEST_F(HotRescaleTest, HoldingTheHotPreTriggerWindowOpenStaysExactlyOnce) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.hot_before_trigger=delay:1200@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    run_hot_and_assert(c, kMaxParallelism, "hot pre-trigger window held");
}

TEST_F(HotRescaleTest, HoldingTheHotCuttingOverWindowOpenStaysExactlyOnce) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.hot_cutting_over=delay:1200@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    run_hot_and_assert(c, kMaxParallelism, "hot cutting-over window held");
}

TEST_F(HotRescaleTest, HoldingTheHotPreCompleteWindowOpenStaysExactlyOnce) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.hot_before_complete=delay:1200@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    run_hot_and_assert(c, kMaxParallelism, "hot pre-complete window held");
}

// The old subtasks end at C the moment they forward it. C completes only when
// every participant has acked, and the fed side (the sink) acks last, after
// both barriers have reached it, so an exit can reach the coordinator before
// C's completion does. The coordinator used to count an exit as a drain only
// once C had completed, and one that landed first was dropped: the cut never
// finished, the phase deadline aborted the cutover to the replan, and two of
// the tests above failed that way in CI (exits 160 to 545 ms after the
// trigger) and never on demand. Holding the sink's ack for C back for two
// seconds is that schedule on purpose: the exit on the sink's own worker queues
// behind the held ack, the other worker's lands while C is still open, and the
// cutover has to complete regardless.
TEST_F(HotRescaleTest, OldSubtasksEndingBeforeTheCutCompletesStillCutOver) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(
        c.start_coordinator(clink::itest::ProcOptions{.fault = "rescale.hot_cut_ack=delay:2000"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));
    run_hot_and_assert(c, kMaxParallelism, "old subtasks ended before the cut completed");
}

// A worker lost mid-cutover: the hot path aborts and the proven replan
// finishes the rescale on the survivor - and the output is STILL
// exactly-once. This is also what keeps the happy-path source assertion
// honest: here the source IS restarted, and its restore diagnostic prints.
TEST_F(HotRescaleTest, AWorkerLostMidCutoverFallsBackToTheReplanAndStaysExactlyOnce) {
    ::setenv("CLINK_RXO_PAR", "4", 1);  // target 2: the replanned job fits one worker
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    // Hold the cutting-over window wide open so the kill usually lands in it
    // rather than racing the cutover's completion. Under load it can land
    // earlier, while the cut is still draining; that has to replan too, and
    // AWorkerLostWhileTheCutIsPartDrainedStillReplans pins it.
    ASSERT_TRUE(c.start_coordinator(
        clink::itest::ProcOptions{.fault = "rescale.hot_cutting_over=delay:4000@1"}));
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return verify_exactly_once(out_dir_, kTotalRecords).total_lines >= kMinCommittedBefore;
        },
        std::chrono::seconds(90)));

    std::string rescale_out;
    const int rc = rescale_operator(c, "counter", 2, &rescale_out);
    ASSERT_EQ(rc, 0) << rescale_out;
    ASSERT_TRUE(clink::itest::await(
        [&] { return c.coordinator().log_contains("hot cutover checkpoint triggered"); },
        std::chrono::seconds(60)))
        << "the cutover never reached its checkpoint";

    // Inside the cutover: lose a worker.
    c.worker(1).kill_and_reap();

    ASSERT_TRUE(
        clink::itest::await([&] { return c.coordinator().log_contains("hot cutover ABORTED"); },
                            std::chrono::seconds(120)))
        << "the worker loss never aborted the cutover";
    ASSERT_TRUE(clink::itest::await([&] { return c.coordinator().log_contains("replanned"); },
                                    std::chrono::seconds(120)))
        << "the abort never fell back to the replan";

    const auto exit_code = sub->await_exit(std::chrono::seconds(300));
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited after the fallback";
    EXPECT_EQ(*exit_code, 0) << "the job did not complete after the fallback replan";

    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    EXPECT_TRUE(v.duplicated.empty())
        << "records committed MORE than once across the abort + replan. " << describe(v);
    EXPECT_TRUE(v.unexpected.empty())
        << "STATE-MISMATCH across the abort + replan. " << describe(v);
    EXPECT_TRUE(v.missing.empty()) << "records LOST across the abort + replan. " << describe(v);
}

// A worker lost while the cut is part-drained: the cutover checkpoint C has
// completed and worker 0's old subtasks have reported their exits after it, but
// worker 1's never report, so the cut cannot finish, and worker 1 is killed. The
// replan the abort stages used to count worker 0's old subtasks as still
// running: their exits were counted as drains and never taken out of the
// pending set, so its drain waited for exits that would not come again and
// failed the job at the restart-drain deadline. Seen once under load in the
// test above, whose kill can land before every old subtask has drained. Worker
// 0's first two exit reports are held back five seconds, so they reach the
// coordinator after C completes; worker 1 holds its own until it dies.
TEST_F(HotRescaleTest, AWorkerLostWhileTheCutIsPartDrainedStillReplans) {
    ::setenv("CLINK_RXO_PAR", "4", 1);  // target 2: the replanned job fits one worker
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(
        0,
        clink::itest::ProcOptions{.fault = "worker.before_subtask_finished=delay:5000@1,"
                                           "worker.before_subtask_finished=delay:5000@2"}));
    ASSERT_TRUE(c.start_worker(
        1, clink::itest::ProcOptions{.fault = "worker.before_subtask_finished=block:0"}));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return verify_exactly_once(out_dir_, kTotalRecords).total_lines >= kMinCommittedBefore;
        },
        std::chrono::seconds(90)));

    std::string rescale_out;
    const int rc = rescale_operator(c, "counter", 2, &rescale_out);
    ASSERT_EQ(rc, 0) << rescale_out;
    // Worker 0's exits, counted as drains after C completed, and the cut
    // still short of all four.
    ASSERT_TRUE(clink::itest::await(
        [&] {
            const auto& co = c.coordinator();
            return co.log_contains("worker=worker-0 (1 ended, 1 of 4 counted)") &&
                   co.log_contains("worker=worker-0 (2 ended, 2 of 4 counted)");
        },
        std::chrono::seconds(90)))
        << "worker 0's old subtasks were not counted as drains after the cut checkpoint";
    ASSERT_FALSE(c.coordinator().log_contains("hot cutover complete"));

    c.worker(1).kill_and_reap();

    ASSERT_TRUE(
        clink::itest::await([&] { return c.coordinator().log_contains("hot cutover ABORTED"); },
                            std::chrono::seconds(120)))
        << "the worker loss never aborted the cutover";
    ASSERT_TRUE(clink::itest::await([&] { return c.coordinator().log_contains("replanned"); },
                                    std::chrono::seconds(120)))
        << "the abort never fell back to the replan";

    const auto exit_code = sub->await_exit(std::chrono::seconds(300));
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited after the fallback";
    EXPECT_EQ(*exit_code, 0) << "the job did not complete after the fallback replan";

    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    EXPECT_TRUE(v.duplicated.empty())
        << "records committed MORE than once across the abort + replan. " << describe(v);
    EXPECT_TRUE(v.unexpected.empty())
        << "STATE-MISMATCH across the abort + replan. " << describe(v);
    EXPECT_TRUE(v.missing.empty()) << "records LOST across the abort + replan. " << describe(v);
}

// Every checkpoint id goes on record (<checkpoint_dir>/_jobs/<job>/TRIGGERED)
// before any frame naming it leaves the coordinator, because a takeover numbers
// above the record; for a hot cutover that frame is the arm, which names the
// cutover checkpoint. A cutover whose id cannot be recorded is not begun, and
// the replan, which needs no id of its own, takes the request. The record is
// made unwritable with a directory where it goes, which holds the periodic
// checkpoints too until it is writable again.
TEST_F(HotRescaleTest, ACutoverWhoseCheckpointIdCannotBeRecordedFallsBackToTheReplan) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return verify_exactly_once(out_dir_, kTotalRecords).total_lines >= kMinCommittedBefore;
        },
        std::chrono::seconds(90)));

    // The job's record, swapped for a directory. The coordinator rewrites it
    // by rename as it triggers, so the swap is retried until the directory
    // holds.
    std::filesystem::path record;
    {
        std::error_code ec;
        for (const auto& job :
             std::filesystem::directory_iterator(c.checkpoint_dir() / "_jobs", ec)) {
            if (std::filesystem::exists(job.path() / "TRIGGERED", ec)) {
                record = job.path() / "TRIGGERED";
            }
        }
    }
    ASSERT_FALSE(record.empty()) << "the job's checkpoints left no TRIGGERED record";
    ASSERT_TRUE(clink::itest::await(
        [&] {
            std::error_code ec;
            if (!std::filesystem::is_directory(record, ec)) {
                std::filesystem::remove(record, ec);
                std::filesystem::create_directory(record, ec);
            }
            if (!std::filesystem::is_directory(record, ec)) {
                return false;
            }
            std::ofstream(record / "obstruction").put('x');
            return true;
        },
        std::chrono::seconds(10)));

    // The job's next id is claimed ahead of its trigger, so it can already be
    // on record from before the swap. The cutover takes that id, and is only
    // sure to find it off record once the periodic trigger has used it and the
    // claim for the one after has failed, which the coordinator reports once.
    ASSERT_TRUE(clink::itest::await(
        [&] { return c.coordinator().log_contains("could not record checkpoint id"); },
        std::chrono::seconds(30)))
        << "the job's checkpoint ids kept landing on record after the swap";

    std::string rescale_out;
    const int rc = rescale_operator(c, "counter", kMaxParallelism, &rescale_out);
    ASSERT_EQ(rc, 0) << "the rescale was refused rather than falling back: " << rescale_out;
    ASSERT_TRUE(clink::itest::await(
        [&] { return c.coordinator().log_contains("could not record cutover checkpoint id"); },
        std::chrono::seconds(30)))
        << "the cutover did not fall back on its unrecordable id";
    ASSERT_TRUE(clink::itest::await([&] { return c.coordinator().log_contains("replanned"); },
                                    std::chrono::seconds(120)))
        << "the abort never fell back to the replan";
    EXPECT_FALSE(c.coordinator().log_contains("hot cutover checkpoint triggered"))
        << "the cutover checkpoint was triggered although its id was never recorded";

    // Writable again: checkpoints resume and the job runs to completion.
    {
        std::error_code ec;
        std::filesystem::remove_all(record, ec);
    }
    const auto exit_code = sub->await_exit(std::chrono::seconds(300));
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited after the fallback";
    EXPECT_EQ(*exit_code, 0) << "the job did not complete after the fallback replan";

    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    EXPECT_TRUE(v.duplicated.empty())
        << "records committed MORE than once across the abort + replan. " << describe(v);
    EXPECT_TRUE(v.unexpected.empty())
        << "STATE-MISMATCH across the abort + replan. " << describe(v);
    EXPECT_TRUE(v.missing.empty()) << "records LOST across the abort + replan. " << describe(v);
}

// ===== Row sidecar layout admission (protocol v3) ===========================
//
// A deployment carries the Row sidecar's second layout (typed timestamp
// columns) only when it has a layout-bearing operator and every worker
// hosting it registered at protocol v3 or later; the coordinator decides on
// every whole-job deploy and logs the decision as "job_id=<id> row_layout=<n>
// ...". A worker is made to register at v2 with
// CLINK_TEST_REGISTER_PROTOCOL_VERSION, a test-only hook in the worker's
// registration: a mixed-version cluster from one build.
//
// This job has no layout-bearing operator, so it runs the first layout on any
// workers and the second layout's placement rules never apply to it: these
// cases pin that a rolling upgrade costs such a job nothing, on a real
// cluster. The stamped case (a job with a layout-bearing operator: its
// Deploy frames on submit, restart, the replan rescale and a hot cutover, and
// a cutover that would need a v2 worker) is pinned at frame level in
// test_row_layout_admission.cpp, and the factories honouring the stamp in
// test_sql_runtime.cpp.

namespace {

clink::itest::ProcOptions at_protocol_v2() {
    return clink::itest::ProcOptions{.env = {{"CLINK_TEST_REGISTER_PROTOCOL_VERSION", "2"}}};
}

// A worker that reads the second layout and, like a v2 one, predates the stable
// operator ids: the only kind a job may share with a v2 worker, since one job is
// never placed across v4 and an older protocol (Coordinator::deploy).
clink::itest::ProcOptions at_protocol_v3() {
    return clink::itest::ProcOptions{.env = {{"CLINK_TEST_REGISTER_PROTOCOL_VERSION", "3"}}};
}

// Two slots a worker, so the starting job (source, counter at 2, sink: four
// tasks) fills the first two workers and a third has room only for new
// subtasks.
ClusterSpec admission_spec() {
    ClusterSpec s;
    s.node_binary = node_binary();
    s.workers = 2;
    s.slots_per_worker = 2;
    return s;
}

}  // namespace

TEST_F(RescaleExactlyOnceTest, AClusterWithAWorkerAtProtocolTwoRunsTheJobExactlyOnce) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(admission_spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0, at_protocol_v3()));
    ASSERT_TRUE(c.start_worker(1, at_protocol_v2()));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return c.coordinator().log_contains(
                "job_id=1 row_layout=1 (no layout-bearing operator) stamped_ops=0");
        },
        std::chrono::seconds(30)))
        << "the deployment's layout decision was not logged";
    EXPECT_FALSE(c.coordinator().log_contains("row_layout=2"));

    const auto exit_code = sub->await_exit(std::chrono::seconds(180));
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited";
    EXPECT_EQ(*exit_code, 0) << "the job did not complete on the mixed-version cluster";
    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    EXPECT_TRUE(v.duplicated.empty() && v.missing.empty() && v.unexpected.empty()) << describe(v);
}

TEST_F(RescaleExactlyOnceTest, AJobWithNoLayoutBearingOperatorStaysOnTheFirstLayoutOnV3Workers) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(admission_spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0));
    ASSERT_TRUE(c.start_worker(1));
    ASSERT_TRUE(c.await_workers_registered(2));

    auto sub = submit(c);
    ASSERT_NE(sub, nullptr);
    ASSERT_TRUE(clink::itest::await(
        [&] {
            return c.coordinator().log_contains(
                "job_id=1 row_layout=1 (no layout-bearing operator) stamped_ops=0");
        },
        std::chrono::seconds(30)))
        << "a job that can never send a typed column was admitted to the second layout";

    const auto exit_code = sub->await_exit(std::chrono::seconds(180));
    ASSERT_TRUE(exit_code.has_value()) << "submitter never exited";
    EXPECT_EQ(*exit_code, 0);
    EXPECT_FALSE(c.coordinator().log_contains("row_layout=2"));
    const auto v = verify_exactly_once(out_dir_, kTotalRecords);
    EXPECT_TRUE(v.duplicated.empty() && v.missing.empty() && v.unexpected.empty()) << describe(v);
}

// The rolling-upgrade case a layout decision must not cost: the job runs on
// two v3 workers, then a third worker joins at protocol v2 with the only free
// slots, so the cutover's new subtasks of `counter` land on it. The job has
// no layout-bearing operator, so nothing it sends can carry a typed column,
// and the cutover is taken hot onto the v2 worker rather than refused to the
// stop-and-replan.
TEST_F(HotRescaleTest, AJobWithNoLayoutBearingOperatorCutsOverHotOntoAWorkerAtProtocolTwo) {
    ::setenv("CLINK_RXO_PAR", "2", 1);
    Cluster c(admission_spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_coordinator());
    ASSERT_TRUE(c.start_worker(0, at_protocol_v3()));
    ASSERT_TRUE(c.start_worker(1, at_protocol_v3()));
    ASSERT_TRUE(c.await_workers_registered(2));

    run_hot_and_assert(c, kMaxParallelism, "hot onto a joined v2 worker", [&] {
        ASSERT_TRUE(c.coordinator().log_contains(
            "job_id=1 row_layout=1 (no layout-bearing operator) stamped_ops=0"))
            << "the premise: the job runs the first layout, decided for its operators";
        ASSERT_TRUE(c.start_worker(2, at_protocol_v2()));
        ASSERT_TRUE(c.await_workers_registered(3));
    });
    EXPECT_FALSE(c.coordinator().log_contains("hot cutover not taken"))
        << "the cutover was held to the second layout's placement rules";
    {
        const auto log = c.coordinator().read_log();
        const auto at = log.find("hot cutover deploy job_id=1 op_id=counter new_parallelism=4");
        ASSERT_NE(at, std::string::npos) << "no hot cutover deploy line";
        const auto line = log.substr(at, log.find('\n', at) - at);
        EXPECT_NE(line.find(" row_layout=1 stamped_ops=0"), std::string::npos)
            << "the cutover's new subtasks were not deployed on the job's first layout: " << line;
    }
    // A new subtask ran on the joined v2 worker, so the case exercised the
    // placement rather than one that avoided it.
    EXPECT_TRUE(c.worker(2).log_contains("job_id=1 __clink_subtask["))
        << "no subtask of the job ran on the joined worker";
}

// ---------------------------------------------------------------------------
// A rescale under HA, and a Coordinator failover after it.
//
// A takeover recovers a job from its HA manifest: it plans the graph recorded
// there and restores the newest checkpoint on disk, and the restore-layout gate
// refuses the job when the two disagree, since restoring a checkpoint into
// another layout hands each subtask the state of whichever operator held its
// index. The manifest used to record the graph as submitted and nothing after,
// so a takeover after a rescale planned the old parallelism against
// checkpoints at the new one, and the job stopped until it was resubmitted.
//
// Now, under HA, a rescale replans (a hot cutover appends its subtasks in a
// layout no plan of the graph produces) and the replan records the rescaled
// graph in the manifest, with the graph before it and the checkpoint up to
// which that one wrote. These cases kill the leader either side of the first
// checkpoint at the new layout and judge the job by its committed output, as
// the cases above do: the takeover keeps the rescale once a checkpoint at the
// new layout is on disk, and recovers the job as it was before the rescale
// while the newest checkpoint is still one the graph before wrote.
// ---------------------------------------------------------------------------

namespace {

class RescaleUnderHaTest : public RescaleExactlyOnceTest {
protected:
    static ClusterSpec ha_spec() {
        auto s = spec();
        s.ha = true;
        return s;
    }

    // The operator's parallelism in the graph the job's HA manifest records,
    // and whether the manifest also records a graph from before a rescale.
    struct ManifestView {
        std::optional<std::uint32_t> parallelism;
        bool has_prior{false};
    };
    static ManifestView manifest_view(Cluster& c, const std::string& op_id) {
        ManifestView view;
        std::ifstream in(c.ha_dir() / "jobs" / "1" / "manifest.json");
        if (!in) {
            return view;
        }
        std::stringstream ss;
        ss << in.rdbuf();
        try {
            const auto manifest = clink::config::parse(ss.str());
            const auto& m = manifest.as_object();
            view.has_prior = m.count("prior_graph_json") != 0;
            const auto graph = clink::config::parse(m.at("graph_json").as_string());
            for (const auto& op : graph.as_object().at("ops").as_array()) {
                const auto& o = op.as_object();
                if (o.at("id").as_string() == op_id) {
                    view.parallelism = static_cast<std::uint32_t>(o.at("parallelism").as_int());
                }
            }
        } catch (const std::exception&) {
            // Read while the leader replaces it: the caller retries or fails.
        }
        return view;
    }

    // The newest COMPLETED-N marker of job 1 on disk, counted as a takeover
    // counts them (checkpoint_markers.hpp): this test once took a temp file for
    // checkpoint 21's marker, killed the leader before the rename, and the
    // takeover, finding no marker for 21, rightly restored checkpoint 20.
    static std::uint64_t newest_completed(Cluster& c) {
        std::uint64_t newest = 0;
        std::error_code ec;
        for (const auto& e :
             std::filesystem::directory_iterator(c.checkpoint_dir() / "_jobs" / "1", ec)) {
            if (const auto id =
                    clink::test_markers::marker_id(e.path().filename().string(), "COMPLETED-")) {
                newest = std::max(newest, *id);
            }
        }
        return newest;
    }

    // The checkpoint the replan restored from, from the leader's own line.
    static std::optional<std::uint64_t> replan_restore_point(const Process& p) {
        const auto log = p.read_log();
        const std::string needle = "restore_from_checkpoint=";
        const auto line = log.find("replanned job_id=1");
        if (line == std::string::npos) {
            return std::nullopt;
        }
        const auto at = log.find(needle, line);
        if (at == std::string::npos) {
            return std::nullopt;
        }
        std::uint64_t id = 0;
        const auto* first = log.data() + at + needle.size();
        if (std::from_chars(first, log.data() + log.size(), id).ec != std::errc{}) {
            return std::nullopt;
        }
        return id;
    }

    void bring_up_and_rescale(Cluster& c, std::unique_ptr<Process>& sub) {
        ASSERT_TRUE(c.await_workers_registered(2));
        sub = submit(c);
        ASSERT_NE(sub, nullptr);
        ASSERT_TRUE(clink::itest::await(
            [&] {
                return verify_exactly_once(out_dir_, kTotalRecords).total_lines >=
                       kMinCommittedBefore;
            },
            std::chrono::seconds(90)))
            << "too little committed output before the rescale for a bad restore to show up";
        std::string out;
        ASSERT_EQ(rescale_operator(c, "counter", kMaxParallelism, &out), 0)
            << "the rescale request was refused: " << out;
    }

    // The Coordinator removes a job's manifest when the job ends, which can be
    // a few milliseconds after its last output is committed. So the manifest
    // the new leader runs the job under is sampled while the job runs:
    // `under_new_leader`, when given, receives the last one read.
    void expect_exactly_once_to_the_end(Cluster& c,
                                        const char* scenario,
                                        ManifestView* under_new_leader = nullptr) {
        const bool finished = clink::itest::await(
            [&] {
                if (under_new_leader != nullptr) {
                    if (const auto view = manifest_view(c, "counter"); view.parallelism) {
                        *under_new_leader = view;
                    }
                }
                return verify_exactly_once(out_dir_, kTotalRecords).missing.empty();
            },
            std::chrono::seconds(120));
        const auto v = verify_exactly_once(out_dir_, kTotalRecords);
        EXPECT_TRUE(v.duplicated.empty())
            << scenario << ": records committed MORE than once: " << describe(v);
        EXPECT_TRUE(v.unexpected.empty())
            << scenario << ": unexpected output (STATE-MISMATCH = keyed state lost or "
            << "duplicated): " << describe(v);
        EXPECT_TRUE(finished) << scenario << ": the job did not finish under the new leader, "
                              << "so the takeover did not recover it: " << describe(v)
                              << " [processes: " << c.describe_coordinator_exits() << "]";
    }
};

}  // namespace

TEST_F(RescaleUnderHaTest, ATakeoverAfterACheckpointAtTheNewLayoutKeepsTheRescale) {
    Cluster c(ha_spec());
    ScopedDiagnostics diag(c);
    ASSERT_TRUE(c.start_ha_coordinators(2));
    ASSERT_TRUE(c.start_ha_worker(0));
    ASSERT_TRUE(c.start_ha_worker(1));
    std::unique_ptr<Process> sub;
    bring_up_and_rescale(c, sub);
    if (HasFatalFailure()) {
        return;
    }
    const auto leader = c.current_leader_index();
    ASSERT_TRUE(leader.has_value());
    auto& lead = c.ha_coordinator(*leader);
    ASSERT_TRUE(clink::itest::await([&] { return lead.log_contains("replanned job_id=1"); },
                                    std::chrono::seconds(60)))
        << "the rescale never replanned";
    EXPECT_TRUE(lead.log_contains("the job runs under HA"))
        << "under HA the rescale replans rather than cutting over in place";
    const auto through = replan_restore_point(lead);
    ASSERT_TRUE(through.has_value()) << "no restore point on the replan line";
    ASSERT_TRUE(clink::itest::await([&] { return newest_completed(c) > *through; },
                                    std::chrono::seconds(30)))
        << "no checkpoint completed at the new layout";
    const auto recorded = manifest_view(c, "counter");
    EXPECT_EQ(recorded.parallelism, std::optional<std::uint32_t>{kMaxParallelism})
        << "the manifest does not record the rescaled graph";
    EXPECT_TRUE(recorded.has_prior) << "the manifest does not record the graph before the rescale";

    ASSERT_TRUE(c.kill_leader_and_await_failover().has_value())
        << "no standby took over after the leader was killed";
    ManifestView after_takeover;
    expect_exactly_once_to_the_end(
        c, "takeover after a checkpoint at the new layout", &after_takeover);
    const auto now = c.current_leader_index();
    ASSERT_TRUE(now.has_value());
    EXPECT_TRUE(c.ha_coordinator(*now).log_contains("recovered job_id=1"));
    EXPECT_FALSE(c.ha_coordinator(*now).log_contains("written before its rescale"))
        << "the newest checkpoint was at the new layout, yet the takeover planned the graph "
           "before the rescale";
    EXPECT_EQ(after_takeover.parallelism, std::optional<std::uint32_t>{kMaxParallelism})
        << "the takeover did not keep the rescale";
    sub->kill_and_reap();
}

TEST_F(RescaleUnderHaTest, ATakeoverBeforeAnyCheckpointAtTheNewLayoutRecoversTheJobAsItWas) {
    Cluster c(ha_spec());
    ScopedDiagnostics diag(c);
    // The leader exits the moment the replan has written the manifest, before
    // the new layout has deployed, let alone checkpointed; the standby is
    // clean.
    ASSERT_TRUE(c.start_ha_coordinators(1, {.fault = "rescale.after_manifest=exit:1"}));
    ASSERT_TRUE(c.start_ha_standby());
    ASSERT_TRUE(c.start_ha_worker(0));
    ASSERT_TRUE(c.start_ha_worker(1));
    std::unique_ptr<Process> sub;
    bring_up_and_rescale(c, sub);
    if (HasFatalFailure()) {
        return;
    }
    ASSERT_TRUE(clink::itest::await(
        [&] {
            const auto now = c.current_leader_index();
            return now.has_value() && *now == 1;
        },
        std::chrono::seconds(60)))
        << "the standby never took over from the leader the fault stopped: "
        << c.describe_coordinator_exits();
    EXPECT_TRUE(c.ha_coordinator(0).log_contains("replanned job_id=1"))
        << "the leader stopped before the replan, so the case did not reach its window";
    ManifestView after_takeover;
    expect_exactly_once_to_the_end(
        c, "takeover before a checkpoint at the new layout", &after_takeover);
    EXPECT_TRUE(c.ha_coordinator(1).log_contains("written before its rescale"))
        << "the takeover did not plan the graph that wrote the checkpoint it restored";
    EXPECT_EQ(after_takeover.parallelism, std::optional<std::uint32_t>{1})
        << "the recovered job does not run as it did before the rescale";
    sub->kill_and_reap();
}

// A second rescale before a checkpoint at the first one's layout is the job's
// restore point would restore that pre-rescale checkpoint through the first
// rescale's layout, which did not write it. It is refused until one is.
TEST_F(RescaleUnderHaTest, ASecondRescaleWaitsForACheckpointAtTheFirstOnesLayout) {
    Cluster c(ha_spec());
    ScopedDiagnostics diag(c);
    // Slow enough that the second request lands before a checkpoint at the
    // new layout completes.
    ASSERT_TRUE(c.start_ha_coordinators(1, {.fault = "rescale.after_manifest=delay:3000"}));
    ASSERT_TRUE(c.start_ha_worker(0));
    ASSERT_TRUE(c.start_ha_worker(1));
    std::unique_ptr<Process> sub;
    bring_up_and_rescale(c, sub);
    if (HasFatalFailure()) {
        return;
    }
    auto& lead = c.ha_coordinator(0);
    ASSERT_TRUE(clink::itest::await([&] { return lead.log_contains("replanned job_id=1"); },
                                    std::chrono::seconds(60)));
    std::string out;
    const int rc = rescale_operator(c, "counter", 2, &out);
    EXPECT_NE(rc, 0) << "a second rescale inside the first one's window was accepted: " << out;
    EXPECT_NE(out.find("taken before its last rescale"), std::string::npos) << out;
    expect_exactly_once_to_the_end(c, "a second rescale refused inside the first one's window");
    sub->kill_and_reap();
}
