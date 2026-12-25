// A node asked to stop (NodeControl::shutdown) while market data runs: the source is frozen first, everything
// it sent is read and compared, and only then the processes leave.

#include "tests/test_framework.hpp"

#include <signal.h>

#include <chrono>
#include <cstdio>
#include <string>
#include <thread>

#include "tests/node_session_harness.hpp"

using namespace llts;
using test::has;
using test::Node;
using test::wait_for;
using Clock = std::chrono::steady_clock;

namespace {

struct Stopped {
    int rc{-1};
    long long ms{0};
    std::string log;
};

// `md_gw_behind_ms`: the gateway is stopped that long while the node is asked to stop, so data waits for it.
Stopped ask_to_stop(Node& n, unsigned md_gw_behind_ms) {
    const int32_t md_gw = n.nc->procs[sup::kSlotMdGw].pid.load();
    if (md_gw_behind_ms != 0) {
        (void)::kill(md_gw, SIGSTOP);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    const auto t0 = Clock::now();
    n.nc->shutdown.store(1);
    if (md_gw_behind_ms != 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(md_gw_behind_ms));
        (void)::kill(md_gw, SIGCONT);
    }
    Stopped s;
    s.rc = test::wait_exit(n.sup);
    s.ms = static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count());
    n.sup = -1;
    s.log = test::slurp(n.log_path);
    const std::size_t at = s.log.find("md drain:");
    std::printf("  rc=%d after %lld ms, %s\n", s.rc, s.ms,
                at == std::string::npos ? "no md drain" : s.log.substr(at, s.log.find('\n', at) - at).c_str());
    std::fflush(stdout);
    return s;
}

}  // namespace

LLTS_TEST(everything_sent_is_read_before_the_node_stops) {
    for (const unsigned behind_ms : {0U, 200U}) {
        Node n;
        LLTS_REQUIRE(n.boot(0x4U, {"--md-rate", "2000"}));
        LLTS_REQUIRE(n.trades());
        const Stopped s = ask_to_stop(n, behind_ms);
        LLTS_EXPECT_EQ(s.rc, 0);
        LLTS_EXPECT_TRUE(has(s.log, "md drain: complete"));
        LLTS_EXPECT_LT(s.ms, 5'000LL);
    }
}

// The last messages reach neither line and nothing tells the gateway so: the comparison must fail.
LLTS_TEST(lost_market_data_still_fails_the_stop) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, {"--md-rate", "2000"}));
    LLTS_REQUIRE(n.trades());
    n.nc->fault_sim_md_silent_ms.store(120'000);
    const uint64_t sent = n.nc->sim_msgs.load();
    LLTS_REQUIRE(wait_for(10'000, [&] { return n.nc->sim_msgs.load() > sent + 100; }));
    const Stopped s = ask_to_stop(n, 0);
    LLTS_EXPECT_EQ(s.rc, 1);
    LLTS_EXPECT_TRUE(has(s.log, "md drain: FAILED"));
}

LLTS_TEST_MAIN()
