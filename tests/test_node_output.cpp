// The terminal or pipe behind a node is held up (Ctrl-S, a pager, a log collector that hangs): heartbeat,
// watchdog, emergency stop and the normal stop work as ever, and what could not be shown is counted.

#include "tests/test_framework.hpp"

#include <fcntl.h>
#include <signal.h>

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>

#include "tests/node_session_harness.hpp"

using namespace llts;
using test::has;
using test::Node;
using test::wait_for;

LLTS_TEST(output_that_nobody_reads_holds_nothing_up) {
    int fd[2];
    LLTS_REQUIRE(::pipe(fd) == 0);
    LLTS_REQUIRE(::fcntl(fd[0], F_SETFD, FD_CLOEXEC) == 0);
    // Full before the node says its first word.
    LLTS_REQUIRE(::fcntl(fd[1], F_SETFL, O_NONBLOCK) == 0);
    const std::string junk(512, '.');
    while (::write(fd[1], junk.data(), junk.size()) > 0) {
    }
    while (::write(fd[1], ".", 1) > 0) {
    }
    LLTS_REQUIRE(::fcntl(fd[1], F_SETFL, 0) == 0);

    Node n;
    n.write_to = fd[1];
    const bool booted = n.boot(0x4U, {"--strategy", "0=join_touch_mm", "--strategy", "1=join_touch_mm"});
    ::close(fd[1]);
    LLTS_REQUIRE(booted && n.trades());
    // The supervisor writes a line whenever a strategy is stopped or may trade again: it is told so over and over
    // (core puts it right within 1 ms), until there is more to say than it can keep.
    uint64_t silent = 0;
    const bool dropped = wait_for(120'000, [&] {
        n.nc->core_strategy_stop[0].store(sup::kStrategyHalted);
        const uint64_t now = sup::xproc_now_ns(), beat = n.nc->supervisor_heartbeat_ns.load();
        silent = std::max(silent, now > beat ? now - beat : 0);
        return n.nc->supervisor_lines_dropped.load() > 20;
    });
    std::printf("  %llu line(s) dropped, supervisor silent for at most %.1f ms\n",
                static_cast<unsigned long long>(n.nc->supervisor_lines_dropped.load()), static_cast<double>(silent) / 1e6);
    LLTS_EXPECT_TRUE(dropped);
    LLTS_EXPECT_LT(silent, n.nc->supervisor_leash_ns / 2);
    LLTS_EXPECT_EQ(n.nc->orphan_shutdown.load(), 0U);
    LLTS_EXPECT_TRUE(has(n.status(), "OUTPUT NOT READ: "));
    LLTS_REQUIRE(n.trades());
    // The watchdog still ends what hangs.
    const uint64_t hangs = n.nc->hangs_detected.load();
    LLTS_REQUIRE(::kill(n.nc->procs[sup::kSlotStrategy0].pid.load(), SIGSTOP) == 0);
    LLTS_EXPECT_TRUE(wait_for(15'000, [&] { return n.nc->hangs_detected.load() > hangs; }));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.command("estop"), 0);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] {
        return n.nc->venue_live_client_orders[0].load() + n.nc->venue_live_client_orders[1].load() == 0;
    }));
    LLTS_EXPECT_EQ(n.command("stop"), 0);
    LLTS_EXPECT_EQ(test::wait_exit(n.sup), 0);
    n.sup = -1;
    ::close(fd[0]);
}

LLTS_TEST_MAIN()
