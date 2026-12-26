// The venue process is killed while the node trades and comes back with a market data feed that starts
// over at sequence 1, in a new MoldUDP64 session or in the same one. md-gw must notice, drop its book, say
// so, build the new one and trade on; the offline replay of the capture must give the same result.

#include "tests/node_session_harness.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "llts/hal/hal_contract.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/persistence/node_market.hpp"

using namespace llts;
using namespace llts::test;
using capture::MarketDown;
using md::FeedRestart;
using sup::SimFixRestart;

namespace {

uint64_t restarts(const Node& n) { return n.nc->md_feed.restarts.load(); }
bool synced(const Node& n) { return n.nc->md_synced.load() != 0 && n.nc->md_feed.down.load() == 0; }

// Kill the venue; its market data comes back as `bits` say.
bool kill_venue(Node& n, uint32_t bits) {
    n.nc->sim_md_restart.store(bits);
    return n.kill_venue(SimFixRestart::RESET);
}

// The feed was followed: one restart seen, a new book from a snapshot, and new messages in it.
void expect_followed(Node& n, uint64_t restarts_before, FeedRestart why) {
    LLTS_REQUIRE(wait_for(30'000, [&] { return restarts(n) > restarts_before && synced(n); }));
    LLTS_EXPECT_EQ(restarts(n), restarts_before + 1);
    // (If the new venue answers a request before it sends anything, the snapshot is the first to tell.)
    const uint32_t reason = n.nc->md_feed.restart_reason.load();
    LLTS_EXPECT_TRUE(reason == static_cast<uint32_t>(why) || reason == static_cast<uint32_t>(FeedRestart::SNAPSHOT));
    const uint64_t msgs = n.nc->md_fwd_msgs.load();
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->md_fwd_msgs.load() > msgs + 1'000; }));
}

void restart_and_trade(Node& n, uint32_t bits) {
    const uint64_t before = restarts(n), stale = n.nc->md_stale_published.load();
    const uint32_t gen = n.nc->procs[sup::kSlotExchangeSim].generation.load();
    LLTS_REQUIRE(kill_venue(n, bits));
    LLTS_REQUIRE(n.restarted(sup::kSlotExchangeSim, gen));
    const auto t0 = std::chrono::steady_clock::now();
    expect_followed(n, before, (bits & sup::kSimMdNewSession) != 0 ? FeedRestart::NEW_SESSION : FeedRestart::SEQ_RESET);
    std::printf("  usable %lld ms after the venue was back\n",
                static_cast<long long>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count()));
    LLTS_EXPECT_GT(n.nc->md_stale_published.load(), stale);
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return has(slurp(n.log_path), "market data: the feed started over"); }));
}

}  // namespace

// The bug: the new messages were dropped as repeated for as long as the venue had run before, with
// md_synced = 1, and what came after that went into the old book.
LLTS_TEST(same_session_from_one_again) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U));
    LLTS_REQUIRE(n.trades());
    std::this_thread::sleep_for(std::chrono::seconds(5));
    restart_and_trade(n, 0);
    LLTS_REQUIRE(n.trades());
    std::string s;
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return has(s = n.status(), "market data  UP"); }));  // (it may be repairing a gap)
    LLTS_EXPECT_TRUE(has(s, "started over=1") && has(s, "sequence numbers started over"));
    n.finish();
}

LLTS_TEST(new_session) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2U));
    LLTS_REQUIRE(n.trades());
    restart_and_trade(n, sup::kSimMdNewSession);
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(has(n.status(), "new session"));
    n.finish();
}

LLTS_TEST(line_b_switches_later_or_never) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U));
    LLTS_REQUIRE(n.trades());
    std::this_thread::sleep_for(std::chrono::seconds(2));
    for (const uint32_t session : {0U, uint32_t{sup::kSimMdNewSession}}) {
        restart_and_trade(n, session | sup::kSimMdLineBLate);
        LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->md_feed.line_other[1].load() == 0; }));
        LLTS_REQUIRE(n.trades());
        restart_and_trade(n, session | sup::kSimMdLineBOld);
        LLTS_REQUIRE(n.trades());
        LLTS_EXPECT_EQ(n.nc->md_feed.line_other[1].load(), 1U);
        LLTS_EXPECT_TRUE(has(n.status(), "(other session or numbering, not used)"));
    }
    n.finish();
}

LLTS_TEST(again_and_again) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U));
    LLTS_REQUIRE(n.trades());
    for (const uint32_t bits : {0U, uint32_t{sup::kSimMdNewSession}, 0U}) {
        restart_and_trade(n, bits);
        // Once more before anything has settled.
        const uint32_t gen = n.nc->procs[sup::kSlotExchangeSim].generation.load();
        const uint64_t before = restarts(n);
        LLTS_REQUIRE(kill_venue(n, bits));
        LLTS_REQUIRE(n.restarted(sup::kSlotExchangeSim, gen));
        LLTS_REQUIRE(wait_for(30'000, [&] { return restarts(n) > before && synced(n); }));
        LLTS_REQUIRE(n.trades());
    }
    n.finish();
}

LLTS_TEST(while_the_standby_takes_over) {
    Node n;
    LLTS_REQUIRE(n.boot(0x5U));
    LLTS_REQUIRE(n.trades());
    const uint64_t before = restarts(n);
    LLTS_REQUIRE(kill_venue(n, 0));
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(wait_for(30'000, [&] { return restarts(n) == before + 1 && synced(n); }));
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST(together_with_md_gw) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U));
    for (const uint32_t bits : {0U, uint32_t{sup::kSimMdNewSession}}) {
        LLTS_REQUIRE(n.trades());
        const uint32_t gen = n.nc->procs[sup::kSlotExchangeSim].generation.load();
        const uint32_t md_gen = n.nc->procs[sup::kSlotMdGw].generation.load();
        LLTS_REQUIRE(kill_venue(n, bits));
        LLTS_REQUIRE(n.kill_slot(sup::kSlotMdGw));
        LLTS_REQUIRE(n.restarted(sup::kSlotExchangeSim, gen) && n.restarted(sup::kSlotMdGw, md_gen));
        LLTS_REQUIRE(wait_for(30'000, [&] { return synced(n); }));
        LLTS_REQUIRE(n.trades());
        const uint64_t msgs = n.nc->md_fwd_msgs.load();
        LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->md_fwd_msgs.load() > msgs + 1'000; }));
    }
    n.finish();
}

// Nothing arrives at all, while the order sessions are fine: it shows, and no order is sent on the old book.
LLTS_TEST(silent_feed_shows_and_stops_new_orders) {
    Node n;
    LLTS_REQUIRE(n.boot(0x7U));
    LLTS_REQUIRE(n.trades());
    const uint64_t before = restarts(n);
    n.nc->fault_sim_md_silent_ms.store(6'000);
    LLTS_REQUIRE(wait_for(10'000, [&] { return n.nc->md_feed.down.load() == static_cast<uint32_t>(MarketDown::SILENT); }));
    LLTS_EXPECT_TRUE(wait_for(1'000, [&] { return n.nc->md_synced.load() == 0; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const uint64_t acks = n.nc->venue_acks[kOuch].load() + n.nc->venue_acks[kFix].load();
    std::this_thread::sleep_for(std::chrono::milliseconds(1'500));
    LLTS_EXPECT_EQ(n.nc->venue_acks[kOuch].load() + n.nc->venue_acks[kFix].load(), acks);
    const std::string s = n.status();
    LLTS_EXPECT_TRUE(has(s, "market data  DOWN") && has(s, "synced=0") && has(s, "reason: no packets on either line"));
    LLTS_EXPECT_TRUE(has(slurp(n.log_path), "no packets on either line"));
    // md-gw writes md_synced only if it is not right: it must notice what somebody else has left there.
    n.nc->md_synced.store(1);
    LLTS_EXPECT_TRUE(wait_for(1'000, [&] { return n.nc->md_synced.load() == 0; }));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(synced(n));
    n.nc->md_synced.store(0);
    LLTS_EXPECT_TRUE(wait_for(1'000, [&] { return synced(n); }));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(restarts(n), before);
    n.finish();
}

// md-gw is far behind the venue. What waits in the lines is older than any snapshot; that is no reason to doubt
// a good book, to see one restart several times or to give a line up.
namespace {

// A feed slow enough for the lines to hold what comes in 3 seconds. (Not --md-rate: at the end of such a run the
// supervisor wants to account for every message, which a restarted venue does not allow.)
bool boot_with_a_slow_feed(Node& n, unsigned family) {
    if (!n.boot(family) || !n.trades()) {
        return false;
    }
    n.nc->md_rate_steps_per_sec = 2'500;  // read by exchange-sim when it starts
    const uint64_t before = restarts(n);
    return kill_venue(n, 0) && wait_for(30'000, [&] { return restarts(n) > before && synced(n); });
}

// Lets md-gw fall behind by `ms`; the venue is killed meanwhile if `bits` is given.
bool fall_behind(Node& n, uint32_t ms, const uint32_t* bits) {
    const uint64_t before = restarts(n);
    const int failures = failure_count();
    bool stalled = false;
    n.nc->fault_sim_md_silent_ms.store(5);  // a hole at the head of the queue: a snapshot is used while the rest waits
    LLTS_EXPECT_TRUE(wait_for(1'000, [&] { return n.nc->fault_sim_md_silent_ms.load() == 0; }));
    n.nc->fault_md_gw_lag_ms.store(ms);
    std::this_thread::sleep_for(std::chrono::milliseconds(ms / 3));
    if (bits != nullptr) {
        LLTS_EXPECT_TRUE(kill_venue(n, *bits));
    }
    const auto t0 = std::chrono::steady_clock::now();
    const bool caught_up = wait_for(30'000, [&] {
        stalled = stalled || n.nc->md_feed.down.load() == static_cast<uint32_t>(MarketDown::STALLED);
        return n.nc->fault_md_gw_lag_ms.load() == 0 && synced(n) && restarts(n) >= before + (bits != nullptr ? 1U : 0U);
    });
    std::printf("  %u ms behind, venue %s: %s after %lld ms\n", ms, bits != nullptr ? "restarted" : "up", caught_up ? "good" : "NOT GOOD",
                static_cast<long long>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count()));
    LLTS_EXPECT_TRUE(caught_up);
    LLTS_EXPECT_FALSE(stalled);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->md_feed.line_other[0].load() == 0 && n.nc->md_feed.line_other[1].load() == 0; }));
    LLTS_EXPECT_TRUE(n.trades());
    LLTS_EXPECT_EQ(restarts(n), before + (bits != nullptr ? 1U : 0U));
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return synced(n); }));
    return failure_count() == failures;
}

}  // namespace

LLTS_TEST(md_gw_falls_behind) {
    Node n;
    LLTS_REQUIRE(boot_with_a_slow_feed(n, 0xEU));
    LLTS_REQUIRE(n.trades());
    for (const uint32_t ms : {300U, 1'000U, 3'000U}) {
        LLTS_REQUIRE(fall_behind(n, ms, nullptr));
    }
    n.finish();
}

LLTS_TEST(md_gw_falls_behind_while_the_venue_restarts) {
    Node n;
    LLTS_REQUIRE(boot_with_a_slow_feed(n, 0xFU));
    LLTS_REQUIRE(n.trades());
    constexpr uint32_t kSame = 0, kNew = sup::kSimMdNewSession;
    for (const auto& [ms, bits] : {std::pair{300U, kSame}, {1'000U, kNew}, {1'000U, kSame}, {3'000U, kSame}, {3'000U, kNew}}) {
        LLTS_REQUIRE(fall_behind(n, ms, &bits));
    }
    n.finish();
}

// ---- the hardware rule (it hears the feed by itself, also while md-gw has no book) ----

namespace {

const std::vector<std::string> kHw{"--hw-rule", "buy:le:150000:10:2"};  // every ask fires it

uint64_t fired(const Node& n) { return n.nc->hw_fired.load(); }
bool stopped_by(const Node& n, uint32_t bits) { return (n.nc->hw_stop.load() & bits) == bits; }
bool device_killed(const Node& n) { return (n.nc->hw_status_flags.load() & hal::kHalStatusKilled) != 0; }

// No market data for `ms`; returns when md-gw has noticed (2 s; a gap at the beginning may be repaired before)
// and the device has been switched off for it.
bool lose_market_data(Node& n, uint32_t ms) {
    n.nc->fault_sim_md_silent_ms.store(ms);
    return wait_for(10'000, [&] { return n.nc->md_feed.down.load() == static_cast<uint32_t>(MarketDown::SILENT) && stopped_by(n, sup::kHwStopMarketData) && n.nc->md_synced.load() == 0 && device_killed(n); });
}
void expect_no_fire(Node& n, unsigned ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));  // the counter is published by core, every 1 ms if it runs
    const uint64_t f = fired(n);
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
    LLTS_EXPECT_EQ(fired(n), f);
}
void expect_fires_again(Node& n) {
    const uint64_t f = fired(n);
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return fired(n) >= f + 2; }));
}
void finish_hw(Node& n) {
    LLTS_EXPECT_TRUE(has(n.status(), "hardware rule: "));
    n.nc->quiesce.store(1);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->hw_reserved.load() == 0 && n.nc->hw_orders_adopted.load() == fired(n); }));
    n.finish();
}

}  // namespace

LLTS_TEST(hw_rule_is_withdrawn_while_the_market_data_is_down) {
    Node n;
    LLTS_REQUIRE(n.boot(0x8U, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 2; }));
    LLTS_REQUIRE(lose_market_data(n, 5'000));
    expect_no_fire(n, 1'500);
    LLTS_EXPECT_EQ(n.nc->hw_reserved.load(), 0);
    LLTS_EXPECT_GT(n.nc->hw_md_stop_ns.load(), 0ULL);
    LLTS_EXPECT_TRUE(has(n.status(), "hardware rule: STOPPED by [market data]"));
    std::printf("  market data lost -> device off: %.3f ms, sent meanwhile %llu\n",
                static_cast<double>(n.nc->hw_md_stop_ns.load()) / 1e6,
                static_cast<unsigned long long>(n.nc->hw_fired_unsynced.load()));
    LLTS_REQUIRE(wait_for(20'000, [&] { return synced(n); }));
    expect_fires_again(n);
    finish_hw(n);
}

LLTS_TEST(hw_rule_stays_away_if_something_else_stopped_it_meanwhile) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9U, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    LLTS_REQUIRE(lose_market_data(n, 4'000));
    n.nc->oob_kill.store(1);
    LLTS_REQUIRE(wait_for(20'000, [&] { return synced(n) && !stopped_by(n, sup::kHwStopMarketData); }));
    LLTS_EXPECT_TRUE(stopped_by(n, sup::kHwStopOobKill));
    expect_no_fire(n, 1'000);
    n.nc->oob_kill.store(0);
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    expect_fires_again(n);
    // The operator halts the rule's strategy during the next outage.
    LLTS_REQUIRE(lose_market_data(n, 4'000));
    LLTS_REQUIRE(n.command("kill --strategy 0") == 0);
    LLTS_REQUIRE(wait_for(20'000, [&] { return synced(n) && !stopped_by(n, sup::kHwStopMarketData); }));
    LLTS_EXPECT_EQ(n.nc->hw_stop.load(), uint32_t{sup::kHwStopKilled});
    LLTS_EXPECT_TRUE(device_killed(n));
    expect_no_fire(n, 1'000);
    LLTS_REQUIRE(n.command("restore --strategy 0") == 0);
    expect_fires_again(n);
    finish_hw(n);
}

LLTS_TEST(hw_rule_of_a_strategy_over_its_loss_limit_stays_away) {
    std::vector<std::string> args = kHw;
    // Strategy 0 only has what the rule buys, at the ask: that is a loss at once. With orders of its own it can be
    // in the black for as long as the market pleases.
    args.insert(args.end(), {"--max-loss-ticks", "1", "--quote-interval-us", "60000000"});
    Node n;
    LLTS_REQUIRE(n.boot(0xAU, args));
    LLTS_REQUIRE(wait_for(30'000, [&] { return (n.nc->core_strategy_killed_mask.load() & 1U) != 0; }));
    LLTS_REQUIRE(wait_for(5'000, [&] { return stopped_by(n, sup::kHwStopKilled) && device_killed(n); }));
    LLTS_REQUIRE(lose_market_data(n, 3'000));
    LLTS_REQUIRE(wait_for(20'000, [&] { return synced(n) && !stopped_by(n, sup::kHwStopMarketData); }));
    LLTS_EXPECT_TRUE(stopped_by(n, sup::kHwStopKilled));
    expect_no_fire(n, 1'000);
    finish_hw(n);
}

LLTS_TEST(hw_credit_is_right_after_many_short_gaps) {
    Node n;
    LLTS_REQUIRE(n.boot(0xBU, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    const uint64_t stops = n.nc->hw_stops[0].load(), armed = n.nc->hw_rules_armed.load(),
                   snapshots = n.nc->md_snapshots.load();
    int64_t most = 0;
    // 60 gaps; more if the machine is too busy to notice enough of them.
    for (int i = 0; i < 60 || (i < 600 && n.nc->hw_stops[0].load() < stops + 20); ++i) {
        n.nc->fault_sim_md_silent_ms.store(5);
        for (int k = 0; k < 100; ++k) {
            most = std::max(most, n.nc->hw_reserved.load());
            std::this_thread::sleep_for(std::chrono::microseconds(500));
        }
    }
    std::printf("  book rebuilt %llu times, stops for market data %llu, rules put on the device %llu, reclaimed %llu, longest %.3f ms, sent meanwhile %llu\n",
                static_cast<unsigned long long>(n.nc->md_snapshots.load() - snapshots),
                static_cast<unsigned long long>(n.nc->hw_stops[0].load() - stops),
                static_cast<unsigned long long>(n.nc->hw_rules_armed.load() - armed),
                static_cast<unsigned long long>(n.nc->hw_rules_reclaimed.load()),
                static_cast<double>(n.nc->hw_md_stop_max_ns.load()) / 1e6,
                static_cast<unsigned long long>(n.nc->hw_fired_unsynced.load()));
    LLTS_EXPECT_GE(n.nc->hw_stops[0].load(), stops + 20);
    LLTS_EXPECT_LE(most, 10);
    expect_fires_again(n);
    finish_hw(n);
}

LLTS_TEST(hw_rule_waits_for_the_market_data_after_a_takeover) {
    Node n;
    LLTS_REQUIRE(n.boot(0xCU, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    LLTS_REQUIRE(lose_market_data(n, 6'000));
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->hw_kill.load() != 0 && device_killed(n); }));
    const uint64_t f = fired(n);
    LLTS_REQUIRE(wait_for(20'000, [&] { return synced(n); }));
    LLTS_EXPECT_EQ(fired(n), f);
    LLTS_REQUIRE(n.trades());
    expect_fires_again(n);
    finish_hw(n);
}

// The feed counts from 1 again: so does what the device says it has heard. It says so with the next rule it gets.
// That may have to wait for the FIX session (up to 3.2 s): the old feed runs for twice as long (about 60,000/s),
// so that the new one has not come as far by then.
LLTS_TEST(hw_sequence_numbers_follow_the_feed_that_started_over) {
    Node n;
    LLTS_REQUIRE(n.boot(0xEU, kHw));
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->hw_commit_seq.load() > 400'000; }));
    const uint64_t before = n.nc->hw_commit_seq.load();
    LLTS_REQUIRE(kill_venue(n, 0));
    const uint64_t t0 = sup::xproc_now_ns();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { const uint64_t seq = n.nc->hw_commit_seq.load(); return seq != 0 && seq < before; }));
    std::printf("  last sequence the device named: %llu before, %llu after %.0f ms\n", static_cast<unsigned long long>(before),
                static_cast<unsigned long long>(n.nc->hw_commit_seq.load()), static_cast<double>(sup::xproc_now_ns() - t0) / 1e6);
    LLTS_REQUIRE(n.trades());
    expect_fires_again(n);
    finish_hw(n);
}

// The device follows the first session it hears and would ignore a new one for good.
LLTS_TEST(hw_rule_fires_on_the_new_session) {
    Node n;
    LLTS_REQUIRE(n.boot(0xDU, kHw));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    restart_and_trade(n, sup::kSimMdNewSession);
    LLTS_REQUIRE(n.trades());
    expect_fires_again(n);
    finish_hw(n);
}

LLTS_TEST_MAIN()
