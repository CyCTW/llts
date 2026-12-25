// Order sessions of the whole node when the venue stalls or ends them: ord-gw logs on again, core reconciles,
// trading goes on, and a core that dies meanwhile is replaced without an operator.
// The stall is a fault of exchange-sim (it neither reads nor answers one session for N ms), because a
// stopped process would be killed by the supervisor's 2 s watchdog.

#include "tests/node_session_harness.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

using namespace llts;
using namespace llts::test;

// Orders are live and on their way when the venue stops answering.
LLTS_TEST(fix_session_recovers_after_a_stall_with_orders_in_flight) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U));
    LLTS_REQUIRE(n.trades());
    const uint64_t recons = n.nc->core_session_recons.load();
    LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_GT(n.nc->core_session_recons.load(), recons);
    LLTS_EXPECT_EQ(n.lost(kOuch), 0ULL);
    LLTS_EXPECT_EQ(n.nc->crashes_handled.load(), 0ULL);  // nothing was restarted
    n.finish();
}

// The bug: the standby took over and waited for the lost session for ever.
LLTS_TEST(standby_takes_over_after_a_stall) {
    for (const bool while_down : {false, true}) {
        Node n;
        LLTS_REQUIRE(n.boot(while_down ? 0x3U : 0x2U));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
        if (!while_down) {
            // As reported: the venue has been answering again for 2 s.
            std::this_thread::sleep_for(std::chrono::milliseconds(kStallMs - 1'000 + 2'000));
        }
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

LLTS_TEST(fix_session_recovers_from_repeated_stalls) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U));
    for (int i = 0; i < 4; ++i) {
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
    }
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_GE(n.lost(kFix), 4ULL);
    LLTS_EXPECT_LE(n.nc->gw_session[kFix].logons.load(), 1 + 4 * n.lost(kFix));  // attempts are spaced out
    n.finish();
}

// As long as a session is down, the status names it, the reason and the attempts; so does the log.
LLTS_TEST(status_shows_which_session_is_down_and_why) {
    Node n;
    LLTS_REQUIRE(n.boot(0x5U));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(has(n.status(), "session OUCH UP") && has(n.status(), "session FIX  UP"));
    LLTS_REQUIRE(n.stall_and_lose(kFix, 11'000));
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->gw_session[kFix].logons.load() >= n.nc->gw_session[kFix].logons_at_loss.load() + 2;
    }));
    const std::string s = n.status();
    const std::size_t at = s.find("session OUCH");
    std::printf("%s", at == std::string::npos ? s.c_str() : s.substr(at, s.find("  slot") - at).c_str());
    LLTS_EXPECT_TRUE(has(s, "session OUCH UP"));
    LLTS_EXPECT_TRUE(has(s, "session FIX  DOWN"));
    LLTS_EXPECT_TRUE(has(s, "login attempts=2  reason: venue stopped answering"));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(has(n.status(), "session FIX  UP"));
    const std::string log = slurp(n.log_path);
    LLTS_EXPECT_TRUE(has(log, "session FIX DOWN for") && has(log, "session FIX still DOWN for") && has(log, "session FIX up again after"));
    n.finish();
}

// The venue ends the session: the same for OUCH and FIX.
LLTS_TEST(both_sessions_log_on_again_after_the_venue_ended_them) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U));
    for (const unsigned v : {kOuch, kFix}) {
        LLTS_REQUIRE(n.trades());
        const uint64_t before = n.lost(v);
        n.nc->fault_sim_end_session[v].store(1);
        LLTS_REQUIRE(wait_for(20'000, [&] { return n.lost(v) > before; }));
    }
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    n.finish();
}

// OUCH has no TestRequest, and 15 s without a heartbeat are allowed: a short stall does not end the session,
// and it goes on afterwards.
LLTS_TEST(ouch_session_survives_a_stall_and_a_takeover) {
    Node n;
    LLTS_REQUIRE(n.boot(0x7U));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kOuch, kStallMs));
    std::this_thread::sleep_for(std::chrono::milliseconds(kStallMs + 500));
    LLTS_EXPECT_EQ(n.lost(kOuch), 0ULL);
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    n.finish();
}

// The bug: a venue that stopped answering for good was never declared lost. As FIX: the reason is shown, the
// gateway logs on again, core reconciles, trading goes on.
LLTS_TEST(silent_ouch_venue_is_lost_and_comes_back) {
    struct Case {
        unsigned family;
        std::vector<std::string> options;
    };
    for (const Case& c : {Case{0x1U, {}}, Case{0x2U, {"--account-rate", "400", "--venue-rate", "300"}}, Case{0x3U, {"--split-gateway-rx"}}}) {
        Node n;
        std::vector<std::string> options = c.options;
        options.insert(options.end(), {"--ouch-silence-ms", "3000"});
        LLTS_REQUIRE(n.boot(c.family, options));
        LLTS_REQUIRE(n.trades());
        const uint64_t recons = n.nc->core_recon_runs.load();
        LLTS_REQUIRE(n.stall_and_lose(kOuch, 6'000));
        LLTS_EXPECT_TRUE(has(n.status(), "session OUCH DOWN") && has(n.status(), "reason: venue stopped answering"));
        LLTS_REQUIRE(n.trades());
        LLTS_EXPECT_GT(n.nc->core_recon_runs.load(), recons);
        LLTS_EXPECT_EQ(n.lost(kFix), 0ULL);
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

// The default, and a standby that takes over while the venue is silent.
LLTS_TEST(silent_ouch_venue_is_lost_after_15_seconds) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kOuch, 20'000));
    const uint64_t t0 = sup::xproc_now_ns();
    LLTS_REQUIRE(wait_for(25'000, [&] { return n.lost(kOuch) > 0; }));
    const uint64_t took_ms = (sup::xproc_now_ns() - t0) / 1'000'000ULL;
    std::printf("  lost after %llu ms\n", static_cast<unsigned long long>(took_ms));
    LLTS_EXPECT_GE(took_ms, 14'500ULL);
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.lost(kOuch), 1ULL);
    n.finish();
}

// Nothing to say is not silence: without orders the venue's heartbeats alone keep the session up.
LLTS_TEST(quiet_ouch_session_stays_up) {
    Node n;
    LLTS_REQUIRE(n.boot(0x5U, {"--ouch-silence-ms", "3000"}));
    LLTS_REQUIRE(n.trades());
    (void)std::system((std::string(LLTS_NODE_PATH) + " ctl " + n.tag + " disarm > /dev/null 2>&1").c_str());
    LLTS_REQUIRE(wait_for(10'000, [&] {
        return n.nc->trading_state.load() != static_cast<uint32_t>(sup::TradingState::ARMED) && n.nc->venue_live_client_orders[kOuch].load() == 0;
    }));
    const uint64_t sent = n.nc->venue_acks[kOuch].load();
    std::this_thread::sleep_for(std::chrono::milliseconds(9'000));
    LLTS_EXPECT_EQ(n.nc->venue_acks[kOuch].load(), sent);  // it was quiet
    LLTS_EXPECT_EQ(n.lost(kOuch), 0ULL);
    n.finish();
}

// With message limits lost cancels are the gateway's to repeat; with a receive thread the process ends with
// its session and the supervisor starts it again.
LLTS_TEST(fix_session_recovers_with_message_limits_and_with_a_receive_thread) {
    for (const bool limits : {true, false}) {
        Node n;
        LLTS_REQUIRE(n.boot(limits ? 0x8U : 0x9U, limits ? std::vector<std::string>{"--account-rate", "400", "--venue-rate", "300"}
                                                         : std::vector<std::string>{"--split-gateway-rx"}));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

// Orders time out during a reconciliation the stalled venue does not answer, then the session is lost: what
// is left over from both is one reconciliation, not one for each.
LLTS_TEST(lost_session_with_orders_timed_out_is_reconciled_once) {
    Node n;
    LLTS_REQUIRE(n.boot(0xAU));
    LLTS_REQUIRE(n.trades());
    const uint64_t runs = n.nc->core_recon_runs.load(), session = n.nc->core_session_recons.load();
    LLTS_REQUIRE(n.stall(kOuch, 8'000));
    std::this_thread::sleep_for(std::chrono::milliseconds(6'500));  // orders time out after 5 s
    n.nc->fault_sim_end_session[kOuch].store(1);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.lost(kOuch) > 0; }));
    LLTS_REQUIRE(n.trades());
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    std::printf("  reconciliations: %llu, for the session %llu\n",
                static_cast<unsigned long long>(n.nc->core_recon_runs.load() - runs),
                static_cast<unsigned long long>(n.nc->core_session_recons.load() - session));
    LLTS_EXPECT_EQ(n.lost(kOuch), 1ULL);
    LLTS_EXPECT_EQ(n.nc->core_session_recons.load() - session, 1ULL);
    LLTS_EXPECT_EQ(n.nc->core_recon_runs.load() - runs, 2ULL);  // the unanswered one and the one after the login
    n.finish();
}

// ---- ord-gw dies in the middle of a reconciliation ---------------------------------------------------
// It has taken the request of the core out of the ring, the venue has not answered yet: nobody but the core
// knows that an answer is owed.
namespace {

// Kills the gateway of venue v while it waits for the venue's list. The venue holds it back for 700 ms.
bool kill_gateway_in_reconciliation(Node& n, unsigned v, uint64_t queries_before) {
    if (!wait_for(30'000, [&] { return n.nc->gw_recon_queries[v].load() > queries_before; })) {
        return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    return n.kill_slot(v == kOuch ? sup::kSlotOrdGw0 : sup::kSlotOrdGw1);
}

}  // namespace

LLTS_TEST(gateway_dies_in_the_reconciliation_of_the_boot) {
    for (const unsigned v : {kOuch, kFix}) {
        Node n;
        const auto during = [&] {
            n.nc->fault_sim_mute_queries_ms[v].store(700);
            LLTS_EXPECT_TRUE(kill_gateway_in_reconciliation(n, v, 0));
        };
        LLTS_REQUIRE(n.boot(v == kOuch ? 0xBU : 0xCU, {}, during));
        LLTS_EXPECT_EQ(n.nc->crashes_handled.load(), 1ULL);
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

LLTS_TEST(gateway_dies_in_the_reconciliation_of_a_takeover) {
    for (const unsigned v : {kOuch, kFix}) {
        Node n;
        LLTS_REQUIRE(n.boot(v == kOuch ? 0xDU : 0xEU));
        LLTS_REQUIRE(n.trades());
        const uint64_t queries = n.nc->gw_recon_queries[v].load();
        n.nc->fault_sim_mute_queries_ms[v].store(700);
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(kill_gateway_in_reconciliation(n, v, queries));
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

// The disk stalls, core cancels everything and reconciles before it may trade again.
LLTS_TEST(gateway_dies_in_the_reconciliation_after_a_journal_stall) {
    for (const unsigned v : {kOuch, kFix}) {
        Node n;
        LLTS_REQUIRE(n.boot(v == kOuch ? 0x6U : 0x7U));
        LLTS_REQUIRE(n.trades());
        const uint64_t recoveries = n.nc->journal_recoveries.load();
        const int32_t journald = n.nc->procs[sup::kSlotJournald].pid.load();
        LLTS_REQUIRE(journald > 0 && ::kill(journald, SIGSTOP) == 0);
        const bool locked = wait_for(5'000, [&] { return n.nc->journal_cancel_only.load() != 0; });
        const uint64_t queries = n.nc->gw_recon_queries[v].load();
        n.nc->fault_sim_mute_queries_ms[v].store(700);
        LLTS_REQUIRE(::kill(journald, SIGCONT) == 0 && locked);
        LLTS_REQUIRE(kill_gateway_in_reconciliation(n, v, queries));
        LLTS_REQUIRE(n.trades());
        LLTS_EXPECT_GT(n.nc->journal_recoveries.load(), recoveries);
        n.finish();
    }
}

LLTS_TEST(gateway_dies_in_a_reconciliation_while_trading) {
    Node n;
    LLTS_REQUIRE(n.boot(0xFU));
    for (const unsigned v : {kOuch, kFix}) {
        LLTS_REQUIRE(n.trades());
        const uint64_t queries = n.nc->gw_recon_queries[v].load();
        n.nc->fault_sim_mute_queries_ms[v].store(700);
        (void)std::system((std::string(LLTS_NODE_PATH) + " ctl " + n.tag + " reconcile " + std::to_string(v) + " > /dev/null 2>&1").c_str());
        LLTS_REQUIRE(kill_gateway_in_reconciliation(n, v, queries));
    }
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST_MAIN()
