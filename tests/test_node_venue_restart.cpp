// The venue process is killed while the node trades and comes back without its orders and trades. No order
// that was sent before may become an order there again; the sessions log on again and are reconciled before
// anything new is sent, or, if the venue does not say that its sequence numbers started over, stay down.

#include "tests/node_session_harness.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

using namespace llts;
using namespace llts::test;
using sup::SimFixRestart;

namespace {

bool reason_is(const Node& n, exec::SessionDown why) {
    return n.nc->gw_session[kFix].down_reason.load() == static_cast<uint32_t>(why);
}

// FIX stays down for a while, with the reason, while OUCH trades on.
void expect_stopped(Node& n) {
    LLTS_REQUIRE(wait_for(20'000, [&] { return reason_is(n, exec::SessionDown::SEQ_TOO_LOW); }));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.up(kOuch) && n.nc->gw_session[kOuch].unreconciled.load() == 0; }));
    const uint64_t logons = n.nc->gw_session[kFix].logons.load();
    const uint32_t restarts = n.nc->procs[sup::kSlotOrdGw1].restarts.load();
    std::this_thread::sleep_for(std::chrono::seconds(4));
    LLTS_EXPECT_FALSE(n.up(kFix));
    LLTS_EXPECT_TRUE(reason_is(n, exec::SessionDown::SEQ_TOO_LOW));
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].logons.load(), logons);
    LLTS_EXPECT_EQ(n.nc->procs[sup::kSlotOrdGw1].restarts.load(), restarts);
    LLTS_EXPECT_EQ(n.repeated(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->venue_acks[kFix].load(), 0ULL);
    LLTS_EXPECT_TRUE(has(n.status(), "reason: venue sequence number too low, needs an operator"));
    LLTS_EXPECT_TRUE(has(slurp(n.log_path), "DOWN for") && has(slurp(n.log_path), "venue sequence number too low, needs an operator"));
    LLTS_EXPECT_TRUE(has(slurp(n.log_path), "[ord-gw 1] the venue sent MsgSeqNum "));
    const uint64_t acks = n.nc->venue_acks[kOuch].load();
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] { return n.nc->venue_acks[kOuch].load() > acks + 5; }));
}

// What the operator does then: the venue announces the reset, and the gateway is started again.
void operator_recovers(Node& n) {
    LLTS_REQUIRE(n.kill_venue(SimFixRestart::RESET));
    LLTS_REQUIRE(n.kill_slot(sup::kSlotOrdGw1));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.up(kFix); }));
    LLTS_REQUIRE(n.trades());
}

}  // namespace

// The bug: the new venue asked for everything from 1, and the gateway sent its old orders again.
LLTS_TEST(venue_that_lost_its_sequence_numbers_gets_no_old_order_and_fix_stops) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U));
    LLTS_REQUIRE(n.trades());
    std::this_thread::sleep_for(std::chrono::seconds(2));
    LLTS_REQUIRE(n.kill_venue(SimFixRestart::LOST));
    expect_stopped(n);
    operator_recovers(n);
    n.finish();
}

// The other way to be asked for old orders: the venue's own numbers are right.
LLTS_TEST(venue_that_asks_for_everything_again_gets_no_old_order) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2U));
    LLTS_REQUIRE(n.trades());
    std::this_thread::sleep_for(std::chrono::seconds(2));
    LLTS_REQUIRE(n.kill_venue(SimFixRestart::KEPT_OUT));
    std::this_thread::sleep_for(std::chrono::seconds(3));  // (it asks as soon as it hears from the gateway)
    LLTS_EXPECT_EQ(n.repeated(), 0ULL);
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.lost(kFix), 1ULL);
    LLTS_EXPECT_TRUE(has(slurp(n.log_path), "the venue lost messages of this session"));
    n.finish();
}

LLTS_TEST(venue_restarts_again_and_again_and_resets_the_numbers) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U));
    for (int i = 0; i < 3; ++i) {
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.restart_venue(SimFixRestart::RESET));
    }
    LLTS_REQUIRE(n.trades());
    // Killed once more while the sessions are still coming back.
    LLTS_REQUIRE(n.restart_venue(SimFixRestart::RESET));
    LLTS_REQUIRE(n.kill_venue(SimFixRestart::RESET));
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST(venue_restarts_while_the_standby_takes_over) {
    for (const auto how : {SimFixRestart::RESET, SimFixRestart::KEPT_OUT}) {
        Node n;
        LLTS_REQUIRE(n.boot(how == SimFixRestart::RESET ? 0x4U : 0x5U));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.kill_venue(how));
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

LLTS_TEST(venue_and_gateways_restart_together) {
    for (const auto how : {SimFixRestart::RESET, SimFixRestart::LOST}) {
        Node n;
        LLTS_REQUIRE(n.boot(how == SimFixRestart::RESET ? 0x6U : 0x7U));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.kill_venue(how));
        LLTS_REQUIRE(n.kill_slot(sup::kSlotOrdGw0) && n.kill_slot(sup::kSlotOrdGw1));
        if (how == SimFixRestart::LOST) {
            expect_stopped(n);
            operator_recovers(n);
        }
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

LLTS_TEST(venue_restarts_with_message_limits) {
    for (const auto how : {SimFixRestart::RESET, SimFixRestart::KEPT_OUT}) {
        Node n;
        LLTS_REQUIRE(n.boot(how == SimFixRestart::RESET ? 0x8U : 0x9U, {"--account-rate", "400", "--venue-rate", "300"}));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.restart_venue(how));
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

// With a receive thread the gateway process ends with its session, unless it must not log on again.
LLTS_TEST(venue_restarts_with_a_receive_thread) {
    for (const auto how : {SimFixRestart::RESET, SimFixRestart::LOST}) {
        Node n;
        LLTS_REQUIRE(n.boot(how == SimFixRestart::RESET ? 0xAU : 0xBU, {"--split-gateway-rx"}));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.kill_venue(how));
        if (how == SimFixRestart::LOST) {
            expect_stopped(n);
            operator_recovers(n);
        } else {
            LLTS_REQUIRE(wait_for(20'000, [&] { return n.lost(kFix) > 0 && n.lost(kOuch) > 0; }));
        }
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

LLTS_TEST_MAIN()
