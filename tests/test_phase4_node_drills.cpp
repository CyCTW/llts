#include "tests/test_framework.hpp"

#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>

// End-to-end check of the Phase 4 llts_node options (functional assertions only - no latency or
// throughput thresholds beyond "it ran", so the test is meaningful under ASan / TSan and when
// sharing the machine with `ctest -j8`):
//   --md-rate         open-loop soak: drained accounting has 0 unexplained messages
//   --kill-drill      every emergency stop observed by BOTH exit gates, 0 timeouts
//   --strategy-kill-drill  strategy 0 restarted, strategy 1 kept trading in and out of the window
//
// Each run gets its own SHM tag and run directory (pid-derived), so concurrent copies of this
// test - or of any other llts_node test - never share a segment or a journal.

namespace {

std::string run_node(const std::string& args) {
    const std::string cmd = std::string(LLTS_NODE_PATH) + " supervisor " + args + " 2>&1";
    FILE* p = ::popen(cmd.c_str(), "r");
    if (p == nullptr) {
        return {};
    }
    std::string out;
    char line[2048];
    while (std::fgets(line, sizeof(line), p) != nullptr) {
        out += line;
    }
    const int status = ::pclose(p);
    if (status != 0) {
        std::printf("node exited with status %d\n%s\n", status, out.c_str());
    }
    LLTS_EXPECT_EQ(status, 0);
    return out;
}

// Parses "<key>=<number>" from the first line containing `anchor`.
long long field(const std::string& out, const char* anchor, const char* key) {
    const std::size_t a = out.find(anchor);
    if (a == std::string::npos) {
        return -1;
    }
    const std::size_t eol = out.find('\n', a);
    const std::string ln = out.substr(a, eol == std::string::npos ? std::string::npos : eol - a);
    const std::string k = std::string(key) + "=";
    const std::size_t p = ln.find(k);
    if (p == std::string::npos) {
        return -1;
    }
    return std::strtoll(ln.c_str() + p + k.size(), nullptr, 10);
}

// SHM tag namespace: family (0x3..0x5, one per drill) in the top nibble + pid (macOS pids < 2^17),
// disjoint from test_supervisor_multiprocess (0x1) and the chaos suite (0x2).
std::string run_drill(const std::string& args, unsigned family) {
    char tag[16];
    std::snprintf(tag, sizeof(tag), "%06x", (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU));
    const std::string dir = llts::test::run_dir(std::string("node-") + tag);
    llts::test::Leftovers::get().node(tag);
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    const auto out = run_node(args + " --tag " + tag + " --run-dir " + dir);
    std::filesystem::remove_all(dir, ec);
    return out;
}

}  // namespace

LLTS_TEST(KillDrillEveryStopReachesBothGates) {
    const std::string out = run_drill("--duration-ms 300 --kill-drill 40", 0x3U);
    const long long n = field(out, "kill drill all", "n");
    const long long timeouts = field(out, "kill drill: timeouts", "timeouts");
    std::printf("  kill drill: n=%lld timeouts=%lld\n", n, timeouts);
    if (n != 40) {
        std::printf("%s\n", out.c_str());
    }
    LLTS_EXPECT_EQ(n, 40LL);
    LLTS_EXPECT_EQ(timeouts, 0LL);
    LLTS_EXPECT_EQ(field(out, "kill drill ctrl-path", "n"), 20LL);
    LLTS_EXPECT_EQ(field(out, "kill drill oob-gate", "n"), 20LL);
    LLTS_EXPECT_EQ(field(out, "summary: crashes", "dup_orders"), 0LL);
}

LLTS_TEST(StrategyKillDrillIsolatesTheFaultedStrategy) {
    // The drill is about kill -9 isolation. The default 250 ms strategy heartbeat leash would also
    // SIGKILL a strategy that a loaded sanitizer build merely failed to schedule for 250 ms - an
    // extra, unrelated restart - so this run uses a 5 s leash (hang detection: chaos S21).
    const std::string out =
        run_drill("--duration-ms 300 --strategy-kill-drill 2 --strategy-leash-ms 5000", 0x4U);
    const long long restarts = field(out, "strategy-kill drill: fault windows", "restarts");
    const long long n0 = field(out, "strategy-kill drill venue 0", "n");
    std::printf("  strategy0 restarts=%lld, strategy1 orders outside fault windows (venue 0)=%lld\n", restarts, n0);
    if (restarts != 2) {
        std::printf("%s\n", out.c_str());
    }
    LLTS_EXPECT_EQ(restarts, 2LL);
    LLTS_EXPECT_GT(n0, 0LL);
    LLTS_EXPECT_EQ(field(out, "summary: crashes", "crashes"), 2LL);
    LLTS_EXPECT_EQ(field(out, "summary: crashes", "dup_orders"), 0LL);
}

LLTS_TEST(OpenLoopSoakHasNoUnexplainedLoss) {
    // Keep the sample-size assertions under TSan, without imposing a throughput deadline.
    const std::string out = run_drill("--md-rate 100000 --quote-interval-us 2000 --duration-ms 2000 "
                                      "--md-min-messages 100001 --md-min-samples 10001", 0x5U);
    const long long gen = field(out, "phase4 md msgs", "generated");
    const long long unexplained = field(out, "phase4 md msgs", "unexplained");
    const long long fwd = field(out, "phase4 md msgs", "forwarded");
    std::printf("  soak: generated=%lld forwarded=%lld unexplained=%lld\n", gen, fwd, unexplained);
    if (unexplained != 0) {
        std::printf("%s\n", out.c_str());
    }
    LLTS_EXPECT_GT(gen, 100'000LL);
    LLTS_EXPECT_EQ(unexplained, 0LL);
    LLTS_EXPECT_GT(field(out, "open-loop latency", "n"), 10'000LL);
    LLTS_EXPECT_TRUE(out.find("md drain: complete") != std::string::npos);
}

LLTS_TEST_MAIN()
