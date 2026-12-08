// End-to-end determinism gate for `clink replay` (the incident-replay
// loop): run a windowed SQL job with the flight recorder armed, then
// replay the tumbling-window operator's captured epoch through the CLI
// and require (a) the emissions to equal the live job's sink output and
// (b) --verify to pass (two runs byte-identical). This is the
// executable form of docs/internals/replay-determinism.md.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <unistd.h>
#include <vector>

#include <gtest/gtest.h>

#include "clink/config/json.hpp"
#include "clink/sql/replay.hpp"

namespace fs = std::filesystem;

namespace {

struct CmdResult {
    int exit_code{-1};
    std::string output;  // stdout + stderr
};

CmdResult run_cmd(const std::string& cmd) {
    CmdResult r;
    FILE* pipe = popen((cmd + " 2>&1").c_str(), "r");
    if (pipe == nullptr) {
        return r;
    }
    std::array<char, 4096> buf{};
    while (fgets(buf.data(), buf.size(), pipe) != nullptr) {
        r.output += buf.data();
    }
    const int status = pclose(pipe);
    r.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    return r;
}

std::string read_file(const fs::path& p) {
    std::ifstream in(p, std::ios::binary);
    std::stringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

void write_file(const fs::path& p, const std::string& body) {
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    out << body;
}

// Run `clink run <dir>/job.sql` with the flight recorder and checkpointing armed.
// No periodic checkpoint (--checkpoint-interval-ms=0): the only one is the final
// checkpoint the bounded source asks for at its end, so epoch 1 holds every
// record. A periodic checkpoint is due as soon as the job is up, and whether it
// lands before, among or after the records is a matter of timing.
CmdResult run_captured(const std::string& cli, const fs::path& dir) {
    return run_cmd(cli + " run " + (dir / "job.sql").string() +
                   " --checkpoint-dir=" + (dir / "ckpt").string() +
                   " --checkpoint-interval-ms=0 --capture-dir=" + (dir / "capture").string());
}

// Whole-job replay --verify over a capture tree (default the `capture` subdir).
CmdResult whole_job_verify(const std::string& cli,
                           const fs::path& dir,
                           const std::string& capture_subdir = "capture") {
    return run_cmd(cli + " replay --capture-dir=" + (dir / capture_subdir).string() +
                   " --checkpoint-dir=" + (dir / "ckpt").string() + " --epoch=1 --verify");
}

}  // namespace

TEST(ReplayCli, WindowedEpochReplaysTheLiveEmissionsAndVerifiesDeterministic) {
    const std::string cli = CLINK_CLI_BINARY;
    const auto dir = fs::temp_directory_path() / "clink_replay_cli_e2e";
    fs::remove_all(dir);
    fs::create_directories(dir);

    // Input spanning two event-time windows for two keys.
    {
        std::ofstream in(dir / "in.jsonl");
        in << R"({"usr":"alice","ts":100,"amount":10})" << "\n"
           << R"({"usr":"alice","ts":400,"amount":5})" << "\n"
           << R"({"usr":"bob","ts":700,"amount":7})" << "\n"
           << R"({"usr":"alice","ts":1200,"amount":100})" << "\n"
           << R"({"usr":"bob","ts":1500,"amount":50})" << "\n";
    }
    {
        std::ofstream sql(dir / "job.sql");
        sql << "CREATE TABLE evt (usr TEXT, ts BIGINT, amount BIGINT) WITH (connector='file', "
               "format='json', path='"
            << (dir / "in.jsonl").string() << "', event_time_column='ts');\n"
            << "CREATE TABLE totals (usr TEXT, total BIGINT) WITH (connector='file', "
               "format='json', path='"
            << (dir / "out.jsonl").string() << "');\n"
            << "INSERT INTO totals SELECT usr, SUM(amount) AS total FROM evt "
               "GROUP BY TUMBLE(ts, 1000), usr;\n";
    }

    // Live run with the flight recorder armed, and only the final checkpoint,
    // so epoch 1 holds every record (see run_captured).
    const auto run = run_cmd(cli + " run " + (dir / "job.sql").string() + " --checkpoint-dir=" +
                             (dir / "ckpt").string() + " --checkpoint-interval-ms=0" +
                             " --capture-dir=" + (dir / "capture").string());
    ASSERT_EQ(run.exit_code, 0) << run.output;
    const auto live_out = read_file(dir / "out.jsonl");
    ASSERT_FALSE(live_out.empty());

    // Find the tumbling-window operator's capture by its op.json type.
    std::string window_op;
    for (const auto& entry : fs::directory_iterator(dir / "capture")) {
        const auto op_json = entry.path() / "subtask-1" / "op.json";
        if (!fs::exists(op_json)) {
            continue;
        }
        auto js = clink::config::parse(read_file(op_json));
        if (js.is_object() && js.at("op_type").is_string() &&
            js.at("op_type").as_string() == "tumbling_window_row") {
            window_op = entry.path().filename().string().substr(3);  // strip "op-"
        }
    }
    ASSERT_FALSE(window_op.empty()) << "no tumbling_window_row capture found";

    const std::string replay_base = cli + " replay --capture-dir=" + (dir / "capture").string() +
                                    " --checkpoint-dir=" + (dir / "ckpt").string() +
                                    " --op=" + window_op + " --epoch=1";

    // The replayed emissions must be exactly the live job's output rows
    // (same rows, same order - the sink wrote what this operator emitted).
    const auto replay = run_cmd(replay_base + " --max-rows=0");
    ASSERT_EQ(replay.exit_code, 0) << replay.output;
    std::vector<std::string> replay_rows;
    {
        std::istringstream is(replay.output);
        std::string line;
        bool in_body = false;
        while (std::getline(is, line)) {
            if (line == "---") {
                in_body = !in_body;
                continue;
            }
            if (in_body && !line.empty() && line.front() == '{') {
                replay_rows.push_back(line);
            }
        }
    }
    std::vector<std::string> live_rows;
    {
        std::istringstream is(live_out);
        std::string line;
        while (std::getline(is, line)) {
            if (!line.empty()) {
                live_rows.push_back(line);
            }
        }
    }
    // The window operator's emissions carry the synthetic window bounds; the
    // sink-boundary binding (followups item 78) renames the SELECT outputs to
    // the table's declared columns and drops the bounds before the sink
    // writes. So the live sink file is the operator's emissions MINUS the
    // bound columns - strip them from the replay before comparing (rows and
    // order must still match exactly).
    const auto canon = [](const std::string& line, bool strip_bounds) {
        auto js = clink::config::parse(line);
        if (strip_bounds && js.is_object()) {
            auto& obj = js.as_object();
            for (const auto* k : {"window_start", "window_end"}) {
                if (auto it = obj.find(k); it != obj.end()) {
                    obj.erase(it);
                }
            }
        }
        return js.serialize();
    };
    std::vector<std::string> replay_rows_bound;
    replay_rows_bound.reserve(replay_rows.size());
    for (const auto& r : replay_rows) {
        replay_rows_bound.push_back(canon(r, /*strip_bounds=*/true));
    }
    std::vector<std::string> live_rows_canon;
    live_rows_canon.reserve(live_rows.size());
    for (const auto& l : live_rows) {
        live_rows_canon.push_back(canon(l, /*strip_bounds=*/false));
    }
    EXPECT_EQ(replay_rows_bound, live_rows_canon)
        << "replayed emissions (bounds stripped) differ from the live sink output\nreplay:\n"
        << replay.output << "\nlive:\n"
        << live_out;

    // And the determinism gate: two runs byte-identical.
    const auto verify = run_cmd(replay_base + " --verify");
    EXPECT_EQ(verify.exit_code, 0) << verify.output;
    EXPECT_NE(verify.output.find("deterministic:"), std::string::npos) << verify.output;

    // Whole-job sweep (no --op): every captured operator replays and
    // verifies deterministic in one command.
    const auto whole =
        run_cmd(cli + " replay --capture-dir=" + (dir / "capture").string() +
                " --checkpoint-dir=" + (dir / "ckpt").string() + " --epoch=1 --verify");
    EXPECT_EQ(whole.exit_code, 0) << whole.output;
    EXPECT_NE(whole.output.find("skipped 0"), std::string::npos) << whole.output;
    EXPECT_NE(whole.output.find("every replayed operator byte-identical"), std::string::npos)
        << whole.output;

    // Cross-version A/B plumbing: two --out dumps diff identical (exit 0);
    // a doctored dump diffs different (exit 1) with the emission located.
    const auto dump_a = run_cmd(replay_base + " --out=" + (dir / "a.ndjson").string());
    const auto dump_b = run_cmd(replay_base + " --out=" + (dir / "b.ndjson").string());
    ASSERT_EQ(dump_a.exit_code, 0) << dump_a.output;
    ASSERT_EQ(dump_b.exit_code, 0) << dump_b.output;
    const auto same = run_cmd(cli + " replay-diff " + (dir / "a.ndjson").string() + " " +
                              (dir / "b.ndjson").string());
    EXPECT_EQ(same.exit_code, 0) << same.output;
    EXPECT_NE(same.output.find("identical:"), std::string::npos) << same.output;
    {
        auto doctored = read_file(dir / "a.ndjson");
        const auto pos = doctored.find(":15");  // alice's first-window total
        ASSERT_NE(pos, std::string::npos) << doctored;
        doctored.replace(pos, 3, ":16");
        std::ofstream out(dir / "c.ndjson", std::ios::binary);
        out << doctored;
    }
    const auto diff = run_cmd(cli + " replay-diff " + (dir / "a.ndjson").string() + " " +
                              (dir / "c.ndjson").string());
    EXPECT_EQ(diff.exit_code, 1) << diff.output;
    EXPECT_NE(diff.output.find("differing emission"), std::string::npos) << diff.output;

    // Incident -> regression test: emit a self-contained bundle, then run
    // it through the library exactly as the generated gtest does. The
    // bundle must pass against its own golden, the artefacts must all
    // exist, and a doctored golden must fail with the divergence located.
    const auto bundle = dir / "bundle";
    const auto emit = run_cmd(replay_base + " --emit-test=" + bundle.string());
    ASSERT_EQ(emit.exit_code, 0) << emit.output;
    EXPECT_TRUE(fs::exists(bundle / "bundle.json"));
    EXPECT_TRUE(fs::exists(bundle / "golden.ndjson"));
    EXPECT_TRUE(fs::exists(bundle / "replay_regression_test.cpp"));
    EXPECT_EQ(clink::sql::run_replay_regression(bundle.string()), "");
    {
        auto golden = read_file(bundle / "golden.ndjson");
        const auto pos = golden.find(":15");
        ASSERT_NE(pos, std::string::npos) << golden;
        golden.replace(pos, 3, ":99");
        std::ofstream out(bundle / "golden.ndjson", std::ios::binary | std::ios::trunc);
        out << golden;
    }
    const auto regression_error = clink::sql::run_replay_regression(bundle.string());
    EXPECT_NE(regression_error.find("first divergence"), std::string::npos) << regression_error;

    // Retention round trip: push the capture tree to an Arrow-filesystem
    // remote (file:// exercises the same machinery as s3://), fetch it
    // back, and replay the fetched tree - still deterministic.
    const auto pushed = run_cmd(cli + " capture-push --dir=" + (dir / "capture").string() +
                                " --to=file://" + (dir / "remote").string());
    ASSERT_EQ(pushed.exit_code, 0) << pushed.output;
    const auto fetched = run_cmd(cli + " capture-fetch --from=file://" + (dir / "remote").string() +
                                 " --dir=" + (dir / "fetched").string() + " --epoch=1");
    ASSERT_EQ(fetched.exit_code, 0) << fetched.output;
    const auto refetch_verify =
        run_cmd(cli + " replay --capture-dir=" + (dir / "fetched").string() +
                " --checkpoint-dir=" + (dir / "ckpt").string() + " --epoch=1 --verify");
    EXPECT_EQ(refetch_verify.exit_code, 0) << refetch_verify.output;
    EXPECT_NE(refetch_verify.output.find("every replayed operator byte-identical"),
              std::string::npos)
        << refetch_verify.output;

    fs::remove_all(dir);
}

// A job CONTAINING an IMPL operator (VECTOR_SEARCH). Before `clink replay` installed
// the linked impls, replaying this skipped vector_search_row with "no registered
// factory"; the replay path now registers the impl operators exactly as `clink run`
// does, so the whole-job sweep reconstructs and verifies the impl operator with NO
// plugin. Literal 2-D vectors keep the job dependency-free (no embedding model).
// --epoch=final names the run's last epoch. A checkpointed bounded run's tail
// is covered by its final checkpoint, which carries a real id, so the capture
// holds epoch files and no final.cap, and --epoch=final failed for want of
// one; it now replays the highest epoch, as naming that epoch does.
TEST(ReplayCli, EpochFinalReplaysTheLastEpochOfACheckpointedRun) {
    const std::string cli = CLINK_CLI_BINARY;
    const auto dir = fs::temp_directory_path() / "clink_replay_cli_final";
    fs::remove_all(dir);
    fs::create_directories(dir);
    {
        std::ofstream in(dir / "in.jsonl");
        in << R"({"usr":"alice","ts":100,"amount":10})" << "\n"
           << R"({"usr":"bob","ts":700,"amount":7})" << "\n"
           << R"({"usr":"alice","ts":1200,"amount":100})" << "\n";
    }
    {
        std::ofstream sql(dir / "job.sql");
        sql << "CREATE TABLE evt (usr TEXT, ts BIGINT, amount BIGINT) WITH (connector='file', "
               "format='json', path='"
            << (dir / "in.jsonl").string() << "', event_time_column='ts');\n"
            << "CREATE TABLE totals (usr TEXT, total BIGINT) WITH (connector='file', "
               "format='json', path='"
            << (dir / "out.jsonl").string() << "');\n"
            << "INSERT INTO totals SELECT usr, SUM(amount) AS total FROM evt "
               "GROUP BY TUMBLE(ts, 1000), usr;\n";
    }
    const auto run = run_captured(cli, dir);
    ASSERT_EQ(run.exit_code, 0) << run.output;

    std::string window_op;
    std::uint64_t last_epoch = 0;
    for (const auto& entry : fs::directory_iterator(dir / "capture")) {
        const auto subtask = entry.path() / "subtask-1";
        if (!fs::exists(subtask / "op.json")) {
            continue;
        }
        auto js = clink::config::parse(read_file(subtask / "op.json"));
        if (!js.is_object() || !js.at("op_type").is_string() ||
            js.at("op_type").as_string() != "tumbling_window_row") {
            continue;
        }
        window_op = entry.path().filename().string().substr(3);  // strip "op-"
        EXPECT_FALSE(fs::exists(subtask / "final.cap")) << "the final checkpoint covered the tail";
        for (const auto& f : fs::directory_iterator(subtask)) {
            const auto name = f.path().filename().string();
            if (name.rfind("epoch-", 0) == 0 && name.size() > 10) {
                last_epoch = std::max<std::uint64_t>(last_epoch,
                                                     std::stoull(name.substr(6, name.size() - 10)));
            }
        }
    }
    ASSERT_FALSE(window_op.empty()) << "no tumbling_window_row capture found";
    ASSERT_GT(last_epoch, 0U);

    const auto rows = [](const std::string& output) {
        std::vector<std::string> out;
        std::istringstream is(output);
        std::string line;
        bool in_body = false;
        while (std::getline(is, line)) {
            if (line == "---") {
                in_body = !in_body;
                continue;
            }
            if (in_body && !line.empty() && line.front() == '{') {
                out.push_back(line);
            }
        }
        return out;
    };
    const std::string base = cli + " replay --capture-dir=" + (dir / "capture").string() +
                             " --checkpoint-dir=" + (dir / "ckpt").string() + " --op=" + window_op +
                             " --max-rows=0";
    const auto final_replay = run_cmd(base + " --epoch=final");
    ASSERT_EQ(final_replay.exit_code, 0) << final_replay.output;
    const auto numbered = run_cmd(base + " --epoch=" + std::to_string(last_epoch));
    ASSERT_EQ(numbered.exit_code, 0) << numbered.output;
    EXPECT_FALSE(rows(numbered.output).empty()) << numbered.output;
    EXPECT_EQ(rows(final_replay.output), rows(numbered.output)) << final_replay.output;
    fs::remove_all(dir);
}

TEST(ReplayCli, ImplOperatorJobReplaysWithoutAPlugin) {
    const std::string cli = CLINK_CLI_BINARY;
    const auto dir = fs::temp_directory_path() / "clink_replay_cli_impl";
    fs::remove_all(dir);
    fs::create_directories(dir);

    write_file(dir / "docs.jsonl",
               R"({"doc_id":"d1","vec":[1.0,0.0],"title":"a"})"
               "\n"
               R"({"doc_id":"d2","vec":[0.0,1.0],"title":"b"})"
               "\n");
    write_file(dir / "q.jsonl",
               R"({"qid":"q1","emb":[1.0,0.1]})"
               "\n");
    {
        std::ofstream sql(dir / "job.sql");
        sql << "CREATE TABLE q (qid TEXT, emb DOUBLE PRECISION ARRAY) WITH (connector='file', "
               "format='json', path='"
            << (dir / "q.jsonl").string() << "');\n"
            << "CREATE TABLE docs (doc_id TEXT, vec DOUBLE PRECISION ARRAY, title TEXT) WITH "
               "(connector='file', format='json', path='"
            << (dir / "docs.jsonl").string() << "');\n"
            << "CREATE TABLE out (qid TEXT, emb DOUBLE PRECISION ARRAY, doc_id TEXT, vec DOUBLE "
               "PRECISION ARRAY, title TEXT, score DOUBLE PRECISION) WITH (connector='file', "
               "format='json', path='"
            << (dir / "out.jsonl").string() << "');\n"
            << "INSERT INTO out SELECT * FROM VECTOR_SEARCH(TABLE q, emb, docs, DESCRIPTOR(vec), "
               "2, metric='cosine');\n";
    }

    const auto run = run_captured(cli, dir);
    ASSERT_EQ(run.exit_code, 0) << run.output;
    ASSERT_FALSE(read_file(dir / "out.jsonl").empty());

    // A vector_search_row capture must exist...
    bool found = false;
    for (const auto& entry : fs::directory_iterator(dir / "capture")) {
        const auto op_json = entry.path() / "subtask-1" / "op.json";
        if (fs::exists(op_json)) {
            auto js = clink::config::parse(read_file(op_json));
            if (js.is_object() && js.at("op_type").is_string() &&
                js.at("op_type").as_string() == "vector_search_row") {
                found = true;
            }
        }
    }
    ASSERT_TRUE(found) << "no vector_search_row capture found";

    // ...and the whole-job sweep replays it with NO plugin: skipped 0, deterministic.
    const auto whole = whole_job_verify(cli, dir);
    EXPECT_EQ(whole.exit_code, 0) << whole.output;
    EXPECT_NE(whole.output.find("vector_search_row"), std::string::npos) << whole.output;
    EXPECT_NE(whole.output.find("skipped 0"), std::string::npos) << whole.output;
    EXPECT_NE(whole.output.find("every replayed operator byte-identical"), std::string::npos)
        << whole.output;

    fs::remove_all(dir);
}

// A job CONTAINING a stream-stream join: the single-input operators around the
// join (timestamp assign, project, key_by) capture and replay deterministically,
// and the whole-job sweep is byte-identical. The two-input join operator itself
// is deliberately NOT captured/replayed (docs/internals/replay-determinism.md:
// the two-input interleaving is not recorded); it is bracketed by its inputs'
// and output's captures. This pins that boundary: replay never silently offers a
// non-deterministic multi-input replay.
TEST(ReplayCli, JoinContainingJobReplaysSingleInputOpsAndBracketsTheJoin) {
    const std::string cli = CLINK_CLI_BINARY;
    const auto dir = fs::temp_directory_path() / "clink_replay_cli_join";
    fs::remove_all(dir);
    fs::create_directories(dir);

    write_file(dir / "orders.jsonl",
               R"({"id":1,"amount":10,"ts":100})"
               "\n"
               R"({"id":2,"amount":20,"ts":200})"
               "\n"
               R"({"id":1,"amount":5,"ts":300})"
               "\n");
    write_file(dir / "users.jsonl",
               R"({"id":1,"region":"eu","ts":100})"
               "\n"
               R"({"id":2,"region":"us","ts":150})"
               "\n");
    write_file(dir / "job.sql",
               "CREATE TABLE orders (id BIGINT, amount BIGINT, ts BIGINT) WITH (connector='file', "
               "format='json', path='" +
                   (dir / "orders.jsonl").string() +
                   "', event_time_column='ts');\n"
                   "CREATE TABLE users (id BIGINT, region TEXT, ts BIGINT) WITH (connector='file', "
                   "format='json', path='" +
                   (dir / "users.jsonl").string() +
                   "', event_time_column='ts');\n"
                   "CREATE TABLE joined (id BIGINT, amount BIGINT, region TEXT) WITH "
                   "(connector='file', format='json', path='" +
                   (dir / "joined.jsonl").string() +
                   "');\n"
                   "INSERT INTO joined SELECT o.id, o.amount, u.region FROM orders o JOIN users u "
                   "ON o.id = u.id;\n");

    const auto run = run_captured(cli, dir);
    ASSERT_EQ(run.exit_code, 0) << run.output;

    const auto verify = whole_job_verify(cli, dir);
    EXPECT_EQ(verify.exit_code, 0) << verify.output;
    EXPECT_NE(verify.output.find("every replayed operator byte-identical"), std::string::npos)
        << verify.output;
    EXPECT_NE(verify.output.find("skipped 0"), std::string::npos) << verify.output;
    // The two-input join is bracketed, not replayed: the replayed operators are
    // all single-input, and no co-operator / two-input op appears in the sweep.
    EXPECT_EQ(verify.output.find("co_operator"), std::string::npos) << verify.output;
    EXPECT_EQ(verify.output.find("interval_join"), std::string::npos) << verify.output;
    EXPECT_NE(verify.output.find("[deterministic]"), std::string::npos) << verify.output;

    fs::remove_all(dir);
}

// A byte-truncated capture (a crash mid-write, or a partial fetch) must not crash
// the replayer: it replays the surviving prefix and stays deterministic across
// two runs, so a truncated recording is degraded, never wrong. (The
// recorder-driven truncation path - header records the true count and the tool
// says so - is covered by docs/internals/replay-determinism.md; this pins the
// robustness of the reader against an arbitrarily cut file.)
TEST(ReplayCli, TruncatedCaptureReplaysSurvivingPrefixDeterministically) {
    const std::string cli = CLINK_CLI_BINARY;
    const auto dir = fs::temp_directory_path() / "clink_replay_cli_trunc";
    fs::remove_all(dir);
    fs::create_directories(dir);

    write_file(dir / "in.jsonl",
               R"({"usr":"alice","ts":100,"amount":10})"
               "\n"
               R"({"usr":"alice","ts":400,"amount":5})"
               "\n"
               R"({"usr":"bob","ts":700,"amount":7})"
               "\n"
               R"({"usr":"alice","ts":1200,"amount":100})"
               "\n");
    write_file(dir / "job.sql",
               "CREATE TABLE evt (usr TEXT, ts BIGINT, amount BIGINT) WITH (connector='file', "
               "format='json', path='" +
                   (dir / "in.jsonl").string() +
                   "', event_time_column='ts');\n"
                   "CREATE TABLE totals (usr TEXT, total BIGINT) WITH (connector='file', "
                   "format='json', path='" +
                   (dir / "out.jsonl").string() +
                   "');\n"
                   "INSERT INTO totals SELECT usr, SUM(amount) AS total FROM evt "
                   "GROUP BY TUMBLE(ts, 1000), usr;\n");

    const auto run = run_captured(cli, dir);
    ASSERT_EQ(run.exit_code, 0) << run.output;

    // Copy the capture tree and truncate the largest .cap to half its bytes.
    const auto trunc = dir / "capture_trunc";
    fs::copy(dir / "capture", trunc, fs::copy_options::recursive);
    fs::path biggest;
    std::uintmax_t biggest_sz = 0;
    for (const auto& e : fs::recursive_directory_iterator(trunc)) {
        if (e.path().extension() == ".cap" && e.file_size() > biggest_sz) {
            biggest = e.path();
            biggest_sz = e.file_size();
        }
    }
    ASSERT_FALSE(biggest.empty()) << "no .cap files in the capture tree";
    fs::resize_file(biggest, biggest_sz / 2);

    // Replay must not crash and must still be deterministic on the prefix.
    const auto verify = whole_job_verify(cli, dir, "capture_trunc");
    EXPECT_EQ(verify.exit_code, 0) << verify.output;
    EXPECT_NE(verify.output.find("deterministic"), std::string::npos) << verify.output;

    fs::remove_all(dir);
}

// A script run prints its rows, its warnings and its errors. The lifecycle of
// the Coordinator and Worker inside the process is info, which a run shows
// only when asked.
TEST(ReplayCli, AScriptRunLogsWarningsAndErrorsUnlessToldOtherwise) {
    const std::string cli = CLINK_CLI_BINARY;
    const auto dir =
        fs::temp_directory_path() / ("clink_run_log_level_" + std::to_string(::getpid()));
    fs::remove_all(dir);
    fs::create_directories(dir);
    write_file(dir / "in.jsonl", "{\"a\":1}\n{\"a\":2}\nnot json\n");
    write_file(dir / "job.sql",
               "CREATE TABLE src (a BIGINT) WITH (connector='file', format='json', path='" +
                   (dir / "in.jsonl").string() +
                   "');\n"
                   "CREATE TABLE out (a BIGINT) WITH (connector='print');\n"
                   "INSERT INTO out SELECT a FROM src;\n");
    const std::string run = cli + " run " + (dir / "job.sql").string();

    const auto quiet = run_cmd("env -u CLINK_LOG_LEVEL " + run);
    EXPECT_EQ(quiet.exit_code, 0) << quiet.output;
    EXPECT_EQ(quiet.output.find("[info]"), std::string::npos) << quiet.output;
    EXPECT_NE(quiet.output.find("\"a\":2"), std::string::npos) << quiet.output;
    // The warning about the line that is not JSON still reaches the reader.
    EXPECT_NE(quiet.output.find("[warning]"), std::string::npos) << quiet.output;
    EXPECT_NE(quiet.output.find("not a JSON object"), std::string::npos) << quiet.output;

    const auto told = run_cmd("env CLINK_LOG_LEVEL=info " + run);
    EXPECT_EQ(told.exit_code, 0) << told.output;
    EXPECT_NE(told.output.find("[info]"), std::string::npos) << told.output;

    fs::remove_all(dir);
}
