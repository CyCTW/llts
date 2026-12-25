// The position here and what a venue says it has traded differ (it lost its trades, or a fill reached
// nobody). A journal back-pressure must then end only after the operator has accepted exactly that
// difference, and the reason must be visible. Accepting it ends no other stop.

#include "tests/node_session_harness.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <thread>

using namespace llts;
using namespace llts::test;
using sup::PositionState;
using sup::SimFixRestart;

namespace {

const char* const kVenue[] = {"OUCH", "FIX"};

const sup::PositionReport& report(const Node& n, unsigned v) { return n.nc->position_report[v][0]; }
PositionState state(const Node& n, unsigned v) { return static_cast<PositionState>(report(n, v).state.load()); }
void sleep_ms(unsigned ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

bool cancel_only(const Node& n) {
    return n.nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::CANCEL_ONLY);
}
// journald stops for longer than its heartbeat may be late: CANCEL_ONLY.
// (On a busy machine that may have happened by itself; with an open difference it then lasts.)
bool back_pressure(Node& n) {
    if (cancel_only(n)) {
        return true;
    }
    const uint64_t locks = n.nc->journal_lock_events.load();
    const int32_t pid = n.nc->procs[sup::kSlotJournald].pid.load();
    if (pid <= 0 || ::kill(pid, SIGSTOP) != 0) {
        return false;
    }
    const bool locked = wait_for(20'000, [&] { return n.nc->journal_lock_events.load() > locks; });
    return ::kill(pid, SIGCONT) == 0 && locked;
}
bool recovers(Node& n, uint64_t before) {
    return wait_for(20'000, [&] { return n.nc->journal_recoveries.load() > before; }) && n.trades();
}
bool open_to(const Node& n, unsigned v, int64_t diff) {
    return wait_for(20'000, [&] { return state(n, v) == PositionState::OPEN && report(n, v).diff.load() == diff; });
}
int accept(const Node& n, unsigned v, int64_t diff) {
    return n.command(std::string("accept-diff ") + kVenue[v] + " " + std::to_string(diff));
}
// The venue loses its trades while there is a position from at least one of the venues.
void lose_trades(Node& n) {
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->venue_net_fill[0].load() != 0 && n.nc->venue_net_fill[1].load() != 0; }));
    LLTS_REQUIRE(n.restart_venue(SimFixRestart::RESET));
    LLTS_REQUIRE(n.trades() || cancel_only(n));
    LLTS_REQUIRE(wait_for(20'000, [&] {
        const uint64_t record = n.nc->procs[sup::kSlotExchangeSim].generation.load();
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            if (report(n, v).record.load() != record || state(n, v) == PositionState::UNKNOWN ||
                (report(n, v).diff.load() != 0) != (state(n, v) == PositionState::OPEN)) {
                return false;
            }
        }
        return state(n, kOuch) == PositionState::OPEN || state(n, kFix) == PositionState::OPEN;
    }));
}
void accept_all(Node& n) {
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        if (state(n, v) == PositionState::OPEN) {
            const int64_t diff = report(n, v).diff.load();
            LLTS_EXPECT_EQ(accept(n, v, diff), 0);
            LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return state(n, v) == PositionState::ACCEPTED; }));
        }
    }
}
// Stops the venue (whoever calls this kills it then) between two fills, with orders live, and waits until the core has
// taken in all it had sent: nothing changed for 300 ms.
bool venue_stands_still(const Node& n) {
    const pid_t venue = n.nc->procs[sup::kSlotExchangeSim].pid.load();
    return venue > 0 && wait_for(30'000, [&] {
        if (::kill(venue, SIGSTOP) != 0) {
            return false;
        }
        const auto seen = [&] {
            return n.nc->exec_reuse.counted.load() + n.nc->core_dropcopy_applied.load() + n.nc->core_dropcopy_seen.load();
        };
        uint64_t before = 0;
        do {
            before = seen();
            sleep_ms(300);
        } while (seen() != before);
        if (n.nc->venue_fill_in_hand[kOuch].step.load() == sup::VenueFillInHand::NONE &&
            n.nc->venue_fill_in_hand[kFix].step.load() == sup::VenueFillInHand::NONE &&
            n.nc->venue_live_client_orders[kOuch].load() + n.nc->venue_live_client_orders[kFix].load() > 0) {
            return true;
        }
        (void)::kill(venue, SIGCONT);
        sleep_ms(20);
        return false;
    });
}
bool held(const Node& n, uint32_t reason) {  // in CANCEL_ONLY, and that is why
    return wait_for(20'000, [&] { return n.nc->recovery_wait.load() == reason; });
}

}  // namespace

// The bug: CANCEL_ONLY for ever, and status showed only cancel_only=1.
LLTS_TEST(lost_trades_hold_the_recovery_until_accepted) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1));
    lose_trades(n);
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(held(n, sup::kWaitDiff));
    sleep_ms(3'000);
    LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), before);
    LLTS_EXPECT_TRUE(cancel_only(n));
    const std::string status = n.status();
    LLTS_EXPECT_TRUE(has(status, "[position difference not accepted]") && has(status, "NOT ACCEPTED"));
    LLTS_EXPECT_TRUE(has(slurp(n.log_path), "POSITION DIFFERENCE"));
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return has(slurp(n.log_path), "waiting for: [position difference not accepted]"); }));

    const unsigned v = state(n, kOuch) == PositionState::OPEN ? kOuch : kFix;
    const int64_t diff = report(n, v).diff.load();
    LLTS_EXPECT_EQ(accept(n, v, diff + 1), 4);  // a wrong number changes nothing
    LLTS_EXPECT_EQ(accept(n, v, -diff), 4);
    LLTS_EXPECT_TRUE(state(n, v) == PositionState::OPEN && cancel_only(n));
    LLTS_EXPECT_EQ(n.command(std::string("accept-diff ") + kVenue[v] + " 1x"), 1);
    LLTS_EXPECT_EQ(n.command("accept-diff XYZ 1"), 1);
    LLTS_EXPECT_EQ(n.command(std::string("accept-diff ") + kVenue[v] + " " + std::to_string(diff) + " --instrument 9"), 4);
    accept_all(n);
    LLTS_EXPECT_TRUE(recovers(n, before));  // (that the position has not moved: finish())
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return has(slurp(n.log_path), "CANCEL_ONLY is over"); }));

    // Remembered: the next back-pressure recovers by itself.
    const uint64_t again = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(recovers(n, again));
    n.finish();
}

// Accepted while the node trades. A fill that nobody was told of makes it another difference.
LLTS_TEST(accepted_ahead_and_then_another_difference) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2));
    lose_trades(n);
    LLTS_EXPECT_TRUE(n.armed());
    accept_all(n);
    LLTS_EXPECT_TRUE(n.trades());
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(recovers(n, before));

    const int64_t diff = report(n, kOuch).diff.load();
    n.nc->fault_sim_untold_fill[kOuch].store(7);
    LLTS_EXPECT_TRUE(open_to(n, kOuch, diff - 7));
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return report(n, kOuch).accepted_ns.load() == 0; }));
    const uint64_t again = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(held(n, sup::kWaitDiff));
    // Back at the number accepted before: two fills are missing now, so that does not count.
    n.nc->fault_sim_untold_fill[kOuch].store(-7);
    if (diff != 0) {
        LLTS_EXPECT_TRUE(open_to(n, kOuch, diff));
        sleep_ms(1'500);
        LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), again);
        LLTS_EXPECT_EQ(accept(n, kOuch, diff), 0);
    }
    LLTS_EXPECT_TRUE(recovers(n, again));
    n.finish();
}

// +5 at one venue and -5 at the other: the total agrees, neither venue does.
LLTS_TEST(opposite_differences_do_not_cancel_out) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3));
    LLTS_REQUIRE(n.trades());
    sleep_ms(1'000);
    LLTS_EXPECT_TRUE(!has(slurp(n.log_path), "POSITION DIFFERENCE"));  // fills on their way are no difference
    n.nc->fault_sim_untold_fill[kOuch].store(5);
    n.nc->fault_sim_untold_fill[kFix].store(-5);
    LLTS_EXPECT_TRUE(open_to(n, kOuch, -5) && open_to(n, kFix, 5));
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(held(n, sup::kWaitDiff));
    LLTS_EXPECT_EQ(accept(n, kOuch, -5), 0);
    LLTS_EXPECT_TRUE(held(n, sup::kWaitDiff));  // the other one is still open
    sleep_ms(1'500);
    LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), before);
    LLTS_EXPECT_EQ(accept(n, kFix, 5), 0);
    LLTS_EXPECT_TRUE(recovers(n, before));
    n.finish();
}

LLTS_TEST(venue_starts_over_again_after_the_acceptance) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4));
    lose_trades(n);
    accept_all(n);
    lose_trades(n);  // checks that every difference is open again
    LLTS_EXPECT_EQ(report(n, kOuch).accepted_ns.load(), 0ULL);
    LLTS_EXPECT_EQ(report(n, kFix).accepted_ns.load(), 0ULL);
    LLTS_EXPECT_TRUE(has(slurp(n.log_path), "the venue has started over"));
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(held(n, sup::kWaitDiff));
    accept_all(n);
    LLTS_EXPECT_TRUE(recovers(n, before));
    n.finish();
}

// By the standby, and then by the process that replaced it, which has read it from the journal.
LLTS_TEST(acceptance_survives_two_takeovers) {
    Node n;
    LLTS_REQUIRE(n.boot(0x5));
    lose_trades(n);
    accept_all(n);
    const int64_t diff[] = {report(n, kOuch).accepted.load(), report(n, kFix).accepted.load()};
    const uint64_t at[] = {report(n, kOuch).accepted_ns.load(), report(n, kFix).accepted_ns.load()};
    for (int k = 0; k < 2; ++k) {
        LLTS_REQUIRE(wait_for(30'000, [&] { return n.nc->procs[sup::kSlotCoreStandby].state.load() == static_cast<uint32_t>(sup::ProcState::READY) &&
                                                   n.nc->procs[sup::kSlotCore].state.load() == static_cast<uint32_t>(sup::ProcState::READY); }));
        const uint64_t t = sup::xproc_now_ns();
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return report(n, v).as_of_ns.load() > t && report(n, v).since_ns.load() > t; }));
            LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return state(n, v) == (diff[v] != 0 ? PositionState::ACCEPTED : PositionState::EQUAL); }));
            LLTS_EXPECT_EQ(report(n, v).accepted.load(), diff[v]);
            LLTS_EXPECT_EQ(report(n, v).accepted_ns.load(), at[v]);
        }
    }
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(recovers(n, before));
    n.finish();
}

LLTS_TEST(acceptance_ends_no_operator_halt) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6));
    lose_trades(n);
    LLTS_REQUIRE(back_pressure(n));
    LLTS_REQUIRE(held(n, sup::kWaitDiff));
    LLTS_EXPECT_EQ(n.command("kill"), 0);
    accept_all(n);
    LLTS_EXPECT_TRUE(held(n, sup::kWaitArm));
    sleep_ms(1'500);
    LLTS_EXPECT_TRUE(cancel_only(n));
    // The back-pressure is over, the halt is not. (Refused if the market data has a gap at that moment.)
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.command("arm") == 0; }));
    const uint64_t acks = n.nc->venue_acks[kOuch].load() + n.nc->venue_acks[kFix].load();
    sleep_ms(1'000);
    LLTS_EXPECT_EQ(n.nc->venue_acks[kOuch].load() + n.nc->venue_acks[kFix].load(), acks);
    LLTS_EXPECT_EQ(n.command("restore"), 0);
    LLTS_EXPECT_TRUE(n.trades());
    n.finish();
}

// Without figures of the venue there is no "no difference".
LLTS_TEST(venue_that_gives_no_figures) {
    Node n;
    LLTS_REQUIRE(n.boot(0x7));
    n.nc->fault_sim_no_positions.store(1);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return state(n, kOuch) == PositionState::UNKNOWN && state(n, kFix) == PositionState::UNKNOWN; }));
    LLTS_EXPECT_TRUE(n.trades());
    LLTS_EXPECT_TRUE(has(n.status(), "CANNOT BE COMPARED"));
    LLTS_EXPECT_EQ(accept(n, kOuch, 0), 4);
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(held(n, sup::kWaitNoFigures));
    sleep_ms(1'500);
    LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), before);
    n.nc->fault_sim_no_positions.store(0);
    LLTS_EXPECT_TRUE(recovers(n, before));
    n.finish();
}

// Gateways that start again are reconciled once more. That changes no difference, ends no CANCEL_ONLY and
// takes back no acceptance.
LLTS_TEST(gateways_restart_during_cancel_only_and_after_the_acceptance) {
    Node n;
    LLTS_REQUIRE(n.boot(0xA));
    lose_trades(n);
    const auto restart_gateways = [&] {
        const uint32_t g0 = n.nc->procs[sup::kSlotOrdGw0].generation.load(), g1 = n.nc->procs[sup::kSlotOrdGw1].generation.load();
        return n.kill_slot(sup::kSlotOrdGw0) && n.kill_slot(sup::kSlotOrdGw1) && n.restarted(sup::kSlotOrdGw0, g0) &&
               n.restarted(sup::kSlotOrdGw1, g1) && wait_for(30'000, [&] {
                   return n.up(kOuch) && n.up(kFix) && n.nc->gw_session[kOuch].unreconciled.load() == 0 &&
                          n.nc->gw_session[kFix].unreconciled.load() == 0;
               });
    };
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_REQUIRE(held(n, sup::kWaitDiff));
    LLTS_REQUIRE(restart_gateways());
    LLTS_EXPECT_TRUE(held(n, sup::kWaitDiff));
    sleep_ms(1'000);
    LLTS_EXPECT_TRUE(cancel_only(n));
    LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), before);
    accept_all(n);
    LLTS_REQUIRE(recovers(n, before));

    LLTS_REQUIRE(restart_gateways());
    LLTS_REQUIRE(n.trades());
    const uint64_t again = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    LLTS_EXPECT_TRUE(recovers(n, again));
    n.finish();
}

// Everything at once: the venue lost its trades and its FIX numbers, and the journal falls behind while FIX is
// down. The operator resets the numbers, and only then can the difference be accepted.
LLTS_TEST(sequence_reset_during_cancel_only) {
    Node n;
    LLTS_REQUIRE(n.boot(0xB));
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->venue_net_fill[0].load() != 0 && n.nc->venue_net_fill[1].load() != 0; }));
    LLTS_REQUIRE(n.kill_venue(SimFixRestart::LOST));
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->gw_session[kFix].down_reason.load() == static_cast<uint32_t>(exec::SessionDown::SEQ_TOO_LOW);
    }));
    const uint64_t before = n.nc->journal_recoveries.load();
    LLTS_REQUIRE(back_pressure(n));
    sleep_ms(2'000);
    LLTS_EXPECT_TRUE(cancel_only(n));
    LLTS_EXPECT_TRUE((n.nc->recovery_wait.load() & ~sup::kWaitDiff) != 0);  // not only the difference
    LLTS_EXPECT_EQ(accept(n, kFix, report(n, kFix).diff.load()), 4);        // no figures to rely on while FIX is down
    LLTS_EXPECT_EQ(n.command("reset-seq FIX"), 0);
    LLTS_REQUIRE(held(n, sup::kWaitDiff));
    LLTS_EXPECT_TRUE(cancel_only(n));
    LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), before);
    accept_all(n);
    LLTS_EXPECT_TRUE(recovers(n, before));
    n.finish();
}

// For the test itself: `traded()` must be right although the venue is killed at any point of booking a fill
// (before and after it tells the drop copy, before and after the total). Told twice, it counts once.
LLTS_TEST(venue_killed_while_it_books_a_fill) {
    for (uint32_t point = 1; point <= 4; ++point) {
        Node n;
        LLTS_REQUIRE(n.boot(0xBU + point));
        for (int i = 0; i < 5; ++i) {
            const uint32_t generation = n.nc->procs[sup::kSlotExchangeSim].generation.load();
            n.nc->sim_fix_restart.store(static_cast<uint32_t>(SimFixRestart::RESET));
            n.nc->fault_sim_die_in_fill.store(point);
            LLTS_REQUIRE(n.restarted(sup::kSlotExchangeSim, generation));
            // Nothing can trade before the sessions are back, after a second.
            LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->core_position.load() == n.traded(); }));
        }
        n.finish();
    }
}

// The venue starts over and uses its ExecIDs from 1 on again. The bug: every such fill was dropped as a
// repeated one, without a word (position 265 here, 287 traded).
LLTS_TEST(venue_uses_its_exec_ids_again) {
    Node n;
    LLTS_REQUIRE(n.boot(0x8));
    n.nc->fault_sim_reuse_exec_ids.store(1);
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->core_dropcopy_applied.load() + n.nc->core_dropcopy_seen.load() > 40; }));
    LLTS_REQUIRE(n.restart_venue(SimFixRestart::RESET));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(wait_for(60'000, [&] { return n.nc->exec_reuse.counted.load() >= 10; }));
    LLTS_REQUIRE(n.kill_core());  // the other core remembers both fills of an id, too
    LLTS_REQUIRE(n.trades());
    // Only what the second restart causes may count: from before it, but with nothing of the first one left to
    // come. (Afterwards is too late: most ids that can come again may have done so before trading is up.)
    LLTS_REQUIRE(venue_stands_still(n));
    const uint64_t counted = n.nc->exec_reuse.counted.load();
    LLTS_REQUIRE(n.restart_venue(SimFixRestart::RESET));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(wait_for(60'000, [&] { return n.nc->exec_reuse.counted.load() > counted + 5; }));
    LLTS_EXPECT_EQ(n.nc->exec_reuse.conflicts.load(), 0ULL);
    LLTS_EXPECT_TRUE(has(n.status(), "ExecIDs used again for other orders"));
    n.finish();
}

// Gateway and drop copy disagree about a fill. One of them counts, the other is reported; the position
// difference shows it, also if another one was accepted before.
LLTS_TEST(conflicting_drop_copy_is_reported_and_shows_in_the_difference) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9));
    n.nc->fault_sim_untold_fill[kOuch].store(5);
    LLTS_REQUIRE(open_to(n, kOuch, -5));
    LLTS_REQUIRE(accept(n, kOuch, -5) == 0);
    LLTS_REQUIRE(wait_for(5'000, [&] { return state(n, kOuch) == PositionState::ACCEPTED; }));
    // One copy that says one less. The difference stays: the right report is not counted after it. If the
    // gateway was faster all the same, the right one counted and the copy is refused: try again.
    const auto seen = [&] { return state(n, kOuch) == PositionState::OPEN && report(n, kOuch).diff.load() != -5; };
    for (int i = 0; i < 10 && !seen(); ++i) {
        n.nc->fault_sim_wrong_drop_copy[kOuch].store(1);
        LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->fault_sim_wrong_drop_copy[kOuch].load() == 0; }));
        (void)wait_for(5'000, seen);
    }
    LLTS_REQUIRE(seen());
    LLTS_EXPECT_EQ(std::abs(report(n, kOuch).diff.load() + 5), 1);
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return report(n, kOuch).accepted_ns.load() == 0; }));
    sleep_ms(500);
    const uint64_t conflicts = n.nc->exec_reuse.conflicts.load();
    LLTS_EXPECT_GE(conflicts, 1ULL);
    LLTS_EXPECT_TRUE(has(n.status(), "EXEC ID CONFLICT") && has(n.status(), "same order, other content"));
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return has(slurp(n.log_path), "EXEC ID CONFLICT"); }));
    const uint64_t id = n.nc->exec_reuse.exec_id.load();
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.nc->exec_reuse.conflicts.load(), conflicts);
    LLTS_EXPECT_EQ(n.nc->exec_reuse.exec_id.load(), id);
    LLTS_EXPECT_TRUE(has(n.status(), "EXEC ID CONFLICT"));
    LLTS_REQUIRE(wait_for(20'000, [&] { return state(n, kOuch) == PositionState::OPEN && report(n, kOuch).as_of_ns.load() + 1'000'000'000 > sup::xproc_now_ns(); }));
    n.finish(report(n, kOuch).diff.load() + 5);
}

LLTS_TEST_MAIN()
