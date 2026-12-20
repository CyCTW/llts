#include "tests/test_framework.hpp"

#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

// End-to-end check of the Phase 4 llts_node options (functional assertions only - no latency
// thresholds, so the test is meaningful under ASan / TSan too):
//   --md-rate         open-loop soak: drained accounting has 0 unexplained messages
//   --kill-drill      every emergency stop observed by BOTH exit gates, 0 timeouts
//   --strategy-kill-drill  strategy 0 restarted, strategy 1 kept trading in and out of the window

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
    (void)::pclose(p);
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

std::string tag_args(const char* suffix) {
    char tag[16];
    std::snprintf(tag, sizeof(tag), "%06x", (static_cast<unsigned>(::getpid()) * 7U + static_cast<unsigned>(suffix[0])) & 0xFFFFFFU);
    const std::string dir = std::string("/tmp/llts-p4test-") + tag;
    (void)std::system(("rm -rf " + dir).c_str());
    return std::string(" --tag ") + tag + " --run-dir " + dir;
}

}  // namespace

LLTS_TEST(KillDrillEveryStopReachesBothGates) {
    const std::string out = run_node("--duration-ms 300 --kill-drill 40" + tag_args("k"));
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
    const std::string out = run_node("--duration-ms 300 --strategy-kill-drill 2" + tag_args("s"));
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
    const std::string out = run_node("--md-rate 100000 --quote-interval-us 2000 --duration-ms 2000" + tag_args("m"));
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
}

LLTS_TEST_MAIN()
