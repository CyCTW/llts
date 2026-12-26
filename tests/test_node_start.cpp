// A process that was started again and does not get ready: the supervisor tells one that stands still from one
// that is only slow, and nobody takes a standby core for warm before it is.

#include <signal.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

#include "tests/node_session_harness.hpp"

using namespace llts;
using test::has;
using test::Node;
using test::wait_for;

namespace {

void sleep_ms(uint64_t ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

pid_t pid_of(const Node& n, std::size_t slot) { return n.nc->procs[slot].pid.load(); }
bool in_state(const Node& n, std::size_t slot, sup::ProcState s) {
    return n.nc->procs[slot].state.load() == static_cast<uint32_t>(s);
}
bool ready(const Node& n, std::size_t slot) { return in_state(n, slot, sup::ProcState::READY); }

// Ends the process of `slot` and stops the one that is started for it before it is ready. Its pid.
pid_t stop_while_starting(const Node& n, std::size_t slot) {
    for (int i = 0; i < 20; ++i) {
        const pid_t old = pid_of(n, slot);
        if (old <= 0 || ::kill(old, SIGKILL) != 0) {
            return -1;
        }
        pid_t p = 0;
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        do {  // (no sleep: it is ready within milliseconds)
            p = pid_of(n, slot);
        } while ((p <= 0 || p == old) && std::chrono::steady_clock::now() < until);
        if (p <= 0 || p == old) {
            return -1;
        }
        (void)::kill(p, SIGSTOP);
        sleep_ms(5);  // it may still have been running when that arrived
        if (in_state(n, slot, sup::ProcState::STARTING)) {
            return p;
        }
        (void)::kill(p, SIGCONT);
        if (!wait_for(10'000, [&] { return ready(n, slot); })) {
            return -1;
        }
    }
    return -1;
}

std::size_t standby_slot(const Node& n) {
    return n.nc->ha_primary_slot.load() == sup::kSlotCore ? sup::kSlotCoreStandby : sup::kSlotCore;
}

}  // namespace

// The bug: the supervisor watched a process only from when it was ready. One that stopped before that stayed for ever.
LLTS_TEST(process_that_stands_still_while_starting_is_replaced) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9U));
    for (const std::vector<std::size_t>& slots :
         {std::vector<std::size_t>{sup::kSlotStrategy0, sup::kSlotTelemetryd, sup::kSlotCtrl, sup::kSlotHwSim},
          std::vector<std::size_t>{sup::kSlotMdGw, sup::kSlotOrdGw0, sup::kSlotOrdGw1},
          std::vector<std::size_t>{sup::kSlotCoreStandby, sup::kSlotJournald}}) {
        LLTS_REQUIRE(n.trades());
        const uint64_t hangs = n.nc->hangs_detected.load();
        std::vector<pid_t> stopped;
        for (const std::size_t s : slots) {
            stopped.push_back(stop_while_starting(n, s));
            LLTS_REQUIRE(stopped.back() > 0);
        }
        const uint64_t t0 = sup::xproc_now_ns();
        for (std::size_t i = 0; i < slots.size(); ++i) {
            const std::size_t s = slots[i];
            const bool replaced = wait_for(15'000, [&] { return pid_of(n, s) > 0 && pid_of(n, s) != stopped[i]; });
            std::printf("  %s %u: %s after %.1f s\n", sup::role_name(sup::kSlotSpecs[s].role), sup::kSlotSpecs[s].instance,
                        replaced ? "replaced" : "NOT replaced", static_cast<double>(sup::xproc_now_ns() - t0) / 1e9);
            std::fflush(stdout);
            LLTS_EXPECT_TRUE(replaced);
            if (!replaced) {
                (void)::kill(stopped[i], SIGCONT);
            }
        }
        for (const std::size_t s : slots) {
            LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return ready(n, s); }));
        }
        LLTS_EXPECT_EQ(n.nc->hangs_detected.load() - hangs, slots.size());
    }
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(has(test::slurp(n.log_path), "while starting"));
    n.finish();
}

// md-gw is not ready before it has a book. That may take any time, also with a pause of the whole node in it.
LLTS_TEST(slow_start_is_left_alone) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9U));
    LLTS_REQUIRE(n.trades());
    const uint64_t hangs = n.nc->hangs_detected.load();
    const std::vector<std::size_t> slots{sup::kSlotStrategy0, sup::kSlotMdGw};
    std::vector<pid_t> before, slow;
    for (const std::size_t s : slots) {
        before.push_back(pid_of(n, s));
    }
    n.nc->fault_sim_md_silent_ms.store(22'000);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->fault_sim_md_silent_ms.load() == 0; }));
    // What was sent before that must be read first: it can be enough for a book.
    LLTS_REQUIRE(wait_for(10'000, [&] {
        const auto& rx = n.nc->md_feed.last_rx_ns;
        return sup::xproc_now_ns() > std::max(rx[0].load(), rx[1].load()) + 1'000'000'000ULL;
    }));
    for (const pid_t p : before) {
        LLTS_REQUIRE(::kill(p, SIGKILL) == 0);
    }
    const uint64_t t0 = sup::xproc_now_ns();
    for (std::size_t i = 0; i < slots.size(); ++i) {
        LLTS_REQUIRE(wait_for(10'000, [&] { return pid_of(n, slots[i]) > 0 && pid_of(n, slots[i]) != before[i]; }));
        slow.push_back(pid_of(n, slots[i]));
    }
    sleep_ms(7'000);  // longer than a process may stand still
    for (std::size_t i = 0; i < slots.size(); ++i) {
        LLTS_EXPECT_EQ(pid_of(n, slots[i]), slow[i]);
    }
    LLTS_EXPECT_TRUE(in_state(n, sup::kSlotMdGw, sup::ProcState::STARTING));
    std::vector<pid_t> all{n.sup};
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        if (pid_of(n, s) > 0) {
            all.push_back(pid_of(n, s));
        }
    }
    for (const pid_t p : all) {
        (void)::kill(p, SIGSTOP);
    }
    sleep_ms(7'000);
    for (std::size_t i = 0; i < all.size(); ++i) {
        (void)::kill(all[i], SIGCONT);  // the supervisor first: to it all the others look dead
        if (i == 0) {
            sleep_ms(100);
        }
    }
    LLTS_EXPECT_TRUE(wait_for(60'000, [&] { return ready(n, slots[0]) && ready(n, slots[1]); }));
    std::printf("  ready after %.1f s\n", static_cast<double>(sup::xproc_now_ns() - t0) / 1e9);
    for (std::size_t i = 0; i < slots.size(); ++i) {
        LLTS_EXPECT_EQ(pid_of(n, slots[i]), slow[i]);
    }
    LLTS_EXPECT_EQ(n.nc->hangs_detected.load(), hangs);
    LLTS_REQUIRE(n.trades());
    n.finish();
}

// The bug: ha_standby_warm stayed 1 from the standby that had taken over, or had died, until the next one was ready.
LLTS_TEST(standby_counts_as_warm_only_while_there_is_one) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9U));
    const auto warm = [&] { return n.nc->ha_standby_warm.load() == 1; };
    for (const bool takeover : {true, false}) {
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(wait_for(20'000, [&] { return ready(n, standby_slot(n)) && warm(); }));
        const uint64_t takeovers = n.nc->ha_takeovers.load();
        // The process that is started for the one that dies becomes the next standby.
        const pid_t next = stop_while_starting(n, takeover ? n.nc->ha_primary_slot.load() : standby_slot(n));
        LLTS_REQUIRE(next > 0);
        LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->ha_takeovers.load() >= takeovers + (takeover ? 1U : 0U); }));
        std::printf("  %s: the next one is not ready yet, warm=%u\n", takeover ? "takeover" : "standby died",
                    n.nc->ha_standby_warm.load());
        LLTS_EXPECT_TRUE(in_state(n, standby_slot(n), sup::ProcState::STARTING));
        LLTS_EXPECT_FALSE(warm());
        LLTS_REQUIRE(::kill(next, SIGCONT) == 0);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return ready(n, standby_slot(n)) && warm(); }));
        LLTS_EXPECT_EQ(pid_of(n, standby_slot(n)), next);
    }
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST_MAIN()
