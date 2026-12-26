// A strategy that crashes, hangs or is stopped: what it has at the venue and on the hardware goes away with
// it, and nothing else does.

#include <algorithm>

#include "llts/hal/hal_constants.hpp"
#include "tests/node_session_harness.hpp"

using namespace llts;
using namespace llts::test;

namespace {

constexpr int kQuota = 10;
constexpr uint32_t kHoldCommands = 1, kHoldMarket = 2;
// Every ask fires the rule. The device's own watchdog is out of the way: it would hide what core does.
const std::vector<std::string> kHw{"--hw-rule", "buy:le:150000:10:2", "--hw-wd-us", "60000000"};

uint64_t fired(const Node& n) { return n.nc->hw_fired.load(); }
bool device_killed(const Node& n) { return (n.nc->hw_status_flags.load() & hal::kHalStatusKilled) != 0; }
bool rule_stopped(const Node& n) { return (n.nc->hw_stop.load() & sup::kHwStopStrategyDown) != 0; }
void pause_ms(int ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

// That process has seen everything stored before the call: its loop began anew, after its sign of life.
bool passes(const Node& n, std::size_t slot) {
    const auto& alive = n.nc->procs[slot].heartbeat_ns;
    for (int pass = 0; pass < 2; ++pass) {
        const uint64_t before = alive.load();
        if (!wait_for(10'000, [&] { return alive.load() != before; })) {
            return false;
        }
    }
    return true;
}
// The device has the rule and sees no market data: it would fire on the next ask. With kHoldCommands core
// cannot take the rule away from it any more. (On a busy machine core may just have done so: then once more.)
bool loaded(Node& n, uint32_t hold) {
    for (int tries = 0; tries < 100; ++tries) {
        n.nc->fault_hw_hold.store(kHoldMarket);
        if (!passes(n, sup::kSlotHwSim)) {
            return false;
        }
        const uint64_t rules = n.nc->hw_rules_armed.load(), f = fired(n), off = n.nc->hw_killed_at_ns.load();
        pause_ms(100);
        if (n.nc->hw_reserved.load() != kQuota || device_killed(n)) {
            continue;
        }
        n.nc->fault_hw_hold.store(hold);
        if (!passes(n, sup::kSlotHwSim)) {
            return false;
        }
        if (n.nc->hw_reserved.load() == kQuota && n.nc->hw_rules_armed.load() == rules && fired(n) == f &&
            n.nc->hw_killed_at_ns.load() == off) {
            return true;
        }
    }
    return false;
}
// Strategy 0 crashes. The supervisor lets it trade again only while core is reconciled: it stays down until
// comes_back(), also when the process that replaces it is ready.
bool goes_down(Node& n) {
    n.nc->core_reconciled.store(0);
    return n.kill_slot(sup::kSlotStrategy0);
}
void comes_back(Node& n) { n.nc->core_reconciled.store(1); }
bool rule_is_back(Node& n) {
    const uint64_t f = fired(n), rules = n.nc->hw_rules_armed.load();
    return wait_for(30'000, [&] { return n.nc->hw_rules_armed.load() > rules && fired(n) > f + 1; });
}
// Every order of the device is in the books, and its credit is back.
void finish_hw(Node& n) {
    n.nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->hw_reserved.load() == 0 && n.nc->hw_orders_adopted.load() == fired(n); }));
    n.finish();
}

}  // namespace

// The next ask would fire the rule when its strategy dies.
LLTS_TEST(hw_rule_about_to_fire_goes_with_its_strategy) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 2; }));
    LLTS_REQUIRE(loaded(n, kHoldMarket));
    LLTS_REQUIRE(goes_down(n));
    LLTS_REQUIRE(wait_for(10'000, [&] { return rule_stopped(n) && device_killed(n) && n.nc->hw_reserved.load() == 0; }));
    const uint64_t f = fired(n), rules = n.nc->hw_rules_armed.load();
    n.nc->fault_hw_hold.store(0);
    pause_ms(1'500);
    LLTS_EXPECT_EQ(fired(n), f);
    LLTS_EXPECT_EQ(n.nc->hw_rules_armed.load(), rules);
    LLTS_EXPECT_EQ(n.nc->hw_fired_strategy_down.load(), 0ULL);
    LLTS_EXPECT_TRUE(has(n.status(), "strategy down"));
    comes_back(n);
    LLTS_EXPECT_TRUE(rule_is_back(n));  // a new rule, once the strategy trades again
    LLTS_EXPECT_FALSE(rule_stopped(n));
    finish_hw(n);
}

// The device fires while the withdrawal is on its way: that order counts, and it is the last one.
LLTS_TEST(hw_order_sent_during_the_withdrawal_is_in_the_books) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2U, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    LLTS_REQUIRE(loaded(n, kHoldCommands | kHoldMarket));
    const uint64_t f = fired(n), rules = n.nc->hw_rules_armed.load(), done = n.nc->strategy_cancel_done[0].load();
    LLTS_REQUIRE(goes_down(n));
    LLTS_REQUIRE(wait_for(10'000, [&] { return rule_stopped(n) && n.nc->hw_kill.load() == 1; }));
    LLTS_EXPECT_EQ(n.nc->strategy_cancel_done[0].load(), done);  // not while the device can still fire
    n.nc->fault_hw_hold.store(kHoldCommands);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->hw_orders_adopted.load() == f + 1; }));
    pause_ms(500);  // longer than from one rule to the next
    LLTS_EXPECT_EQ(fired(n), f + 1);
    LLTS_EXPECT_EQ(n.nc->hw_rules_armed.load(), rules);
    n.nc->fault_hw_hold.store(0);
    comes_back(n);
    LLTS_EXPECT_TRUE(rule_is_back(n));
    LLTS_EXPECT_EQ(n.nc->hw_fired_strategy_down.load(), 1ULL);
    finish_hw(n);
}

// The core dies with the withdrawal on its way. Its successor finishes it, and the strategy comes back.
LLTS_TEST(hw_withdrawal_survives_a_takeover) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U, kHw));
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    LLTS_REQUIRE(loaded(n, kHoldCommands | kHoldMarket));
    const uint64_t f = fired(n), rules = n.nc->hw_rules_armed.load();
    LLTS_REQUIRE(n.kill_slot(sup::kSlotStrategy0));
    LLTS_REQUIRE(wait_for(10'000, [&] { return rule_stopped(n) && n.nc->hw_kill.load() == 1; }));
    LLTS_REQUIRE(n.kill_core());
    n.nc->fault_hw_hold.store(kHoldCommands);  // no one has told the device yet: it fires
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return fired(n) == f + 1; }));
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->core_reconciled.load() != 0; }));
    LLTS_EXPECT_EQ(n.nc->hw_rules_armed.load(), rules);
    n.nc->fault_hw_hold.store(0);
    LLTS_EXPECT_TRUE(rule_is_back(n));
    LLTS_EXPECT_EQ(n.nc->strategy_down_ns[0].load(), 0ULL);
    LLTS_EXPECT_TRUE(n.trades());
    finish_hw(n);
}

// From the crash, or the last sign of life of a strategy that hangs, until the device is off.
LLTS_TEST(hw_rule_is_gone_soon_after_a_crash_or_a_hang) {
    constexpr uint64_t kLeashMs = 500;
    Node n;
    // No ask is that low: the rule stays on the device. One that fires is there for some microseconds, too short to be
    // seen from here. And (almost) no orders of the strategies, so there is always room for it below the position limit.
    LLTS_REQUIRE(n.boot(0x4U, {"--hw-rule", "buy:le:1:10:2", "--hw-wd-us", "60000000", "--quote-interval-us", "60000000",
                               "--strategy-leash-ms", std::to_string(kLeashMs)}));
    const auto on_device = [&] {
        return wait_for(30'000, [&] { return n.nc->hw_stop.load() == 0 && !device_killed(n) && n.nc->hw_reserved.load() == kQuota; });
    };
    // A strategy member shut up by the watchdog of its own group: the process is alive.
    auto& slot = n.nc->procs[sup::kSlotStrategy0];
    LLTS_REQUIRE(on_device());
    slot.members_muted.store(1);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return rule_stopped(n) && device_killed(n) && n.nc->hw_reserved.load() == 0; }));
    slot.members_muted.store(0);
    for (const bool hang : {false, true}) {
        double longest = 0, sum = 0;
        const int rounds = hang ? 4 : 10;  // (the leash decides how long a hang takes)
        for (int i = 0; i < rounds; ++i) {
            LLTS_REQUIRE(on_device());
            const int32_t pid = slot.pid.load();
            LLTS_REQUIRE(pid > 0);
            const uint64_t t0 = sup::xproc_now_ns();
            LLTS_REQUIRE(::kill(pid, hang ? SIGSTOP : SIGKILL) == 0);
            // A moment without market data turns the device off as well: only this reason counts.
            while (!rule_stopped(n) && sup::xproc_now_ns() - t0 < 20'000'000'000ULL) {
            }
            const uint64_t stopped = sup::xproc_now_ns();
            LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->hw_reserved.load() == 0 && device_killed(n); }));
            const uint64_t off = n.nc->hw_killed_at_ns.load();
            const double ms = static_cast<double>((off > t0 && off < stopped ? stopped : off) - t0) / 1e6;
            longest = std::max(longest, ms);
            sum += ms;
            LLTS_REQUIRE(wait_for(30'000, [&] { return slot.pid.load() != pid && n.nc->strategy_down_ns[0].load() == 0; }));
        }
        std::printf("  strategy %s -> device off: mean %.3f ms, longest %.3f ms of %d\n",
                    hang ? "hangs (leash 500 ms)" : "crashes", sum / rounds, longest, rounds);
    }
    std::printf("  found by the supervisor -> device off: longest %.3f ms\n",
                static_cast<double>(n.nc->hw_down_stop_max_ns.load()) / 1e6);
    LLTS_EXPECT_TRUE(on_device());
    finish_hw(n);
}

// ---- ctl kill --strategy: the orders go too -------------------------------------------------------
namespace {

const std::vector<std::string> kQuoting{"--strategy", "0=join_touch_mm"};  // it leaves its orders where they are
uint64_t open_orders(const Node& n, unsigned sid) { return n.nc->core_strategy_live[sid].load(); }
uint64_t accepted(const Node& n, unsigned sid) { return n.nc->core_strategy_accepted[sid].load(); }
bool goes_on(const Node& n, unsigned sid) {
    const uint64_t a = accepted(n, sid);
    return wait_for(20'000, [&] { return accepted(n, sid) > a + 5; });
}

}  // namespace

LLTS_TEST(killed_strategy_leaves_no_orders) {
    Node n;
    auto args = kQuoting;
    args.insert(args.end(), kHw.begin(), kHw.end());
    LLTS_REQUIRE(n.boot(0x5U, args));
    int code = -1;
    for (int i = 0; i < 5; ++i) {
        LLTS_REQUIRE(wait_for(20'000, [&] { return open_orders(n, 0) >= 1 && n.nc->hw_reserved.load() != 0; }));
        const std::string out = n.output("kill --strategy 0 --timeout-ms 20000", &code);
        LLTS_EXPECT_EQ(open_orders(n, 0), 0ULL);
        LLTS_EXPECT_EQ(n.nc->hw_reserved.load(), 0);
        LLTS_EXPECT_EQ(code, 0);
        LLTS_EXPECT_TRUE(has(out, "strategy 0 is stopped, no open orders"));
        LLTS_EXPECT_TRUE(has(n.status(), "strategy 0: STOPPED by [operator]  open orders=0"));
        const uint64_t a = accepted(n, 0), f = fired(n);
        LLTS_EXPECT_TRUE(goes_on(n, 1));  // the other strategy notices nothing
        LLTS_EXPECT_EQ(accepted(n, 0), a);
        LLTS_EXPECT_EQ(fired(n), f);
        LLTS_EXPECT_EQ(n.command("restore --strategy 0"), 0);
        LLTS_EXPECT_TRUE(goes_on(n, 0));
    }
    LLTS_EXPECT_FALSE(has(n.status(), "STOPPED by [operator]"));
    for (const char* bad : {"kill --strategy 2", "kill --strategy 7"}) {  // nothing trades under these
        LLTS_EXPECT_EQ(n.command(bad), 1);
    }
    LLTS_EXPECT_TRUE(goes_on(n, 0));
    finish_hw(n);
}

// Two strategies in one process: the other one keeps trading.
LLTS_TEST(killed_member_of_a_group_goes_alone) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, {"--strategy", "0=momentum_pair"}));
    LLTS_REQUIRE(wait_for(20'000, [&] { return accepted(n, 0) > 0 && accepted(n, 2) > 0; }));
    LLTS_EXPECT_EQ(n.command("kill --strategy 2 --timeout-ms 20000"), 0);
    LLTS_EXPECT_EQ(open_orders(n, 2), 0ULL);
    const uint64_t a = accepted(n, 2), other = accepted(n, 0);
    pause_ms(500);
    // How often member 0 trades is up to the market: either it does, or the order it waits for is still open.
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return accepted(n, 0) > other || open_orders(n, 0) != 0; }));
    LLTS_EXPECT_EQ(n.nc->core_strategy_stop[0].load(), 0U);
    LLTS_EXPECT_TRUE(goes_on(n, 1));
    LLTS_EXPECT_EQ(accepted(n, 2), a);
    const std::string s = n.status();
    LLTS_EXPECT_TRUE(has(s, "strategy 2: STOPPED"));
    LLTS_EXPECT_FALSE(has(s, "strategy 0: STOPPED"));
    n.finish();
}

// The venues do not answer, or the sessions are gone: not done is what the command says, and the node
// goes on until it is.
LLTS_TEST(kill_is_not_done_while_orders_are_open) {
    Node n;
    auto args = kQuoting;
    args.insert(args.end(), {"--max-order-age-us", "0"});  // a busy machine must not keep the orders from the venues
    LLTS_REQUIRE(n.boot(0x7U, args));
    for (const bool drop : {false, true}) {
        LLTS_REQUIRE(goes_on(n, 0));
        LLTS_REQUIRE(wait_for(20'000, [&] { return open_orders(n, 0) >= 1; }));
        for (unsigned v : {kOuch, kFix}) {
            (drop ? n.nc->fault_session_drop_ms : n.nc->fault_sim_silent_ms)[v].store(kStallMs);
        }
        if (drop) {
            LLTS_REQUIRE(wait_for(10'000, [&] { return n.nc->core_unknown_orders.load() != 0 && open_orders(n, 0) != 0; }));
        } else {
            // Every answer from before arrives first: what is open then stays open.
            LLTS_REQUIRE(wait_for(10'000, [&] { return n.nc->fault_sim_silent_ms[kOuch].load() + n.nc->fault_sim_silent_ms[kFix].load() == 0; }));
            LLTS_REQUIRE(passes(n, sup::kSlotOrdGw0) && passes(n, sup::kSlotOrdGw1) && passes(n, sup::kSlotCore));
            n.nc->core_strategy_live[0].store(0);  // (core writes it again within 1 ms)
            LLTS_REQUIRE(wait_for(kStallMs / 2, [&] { return open_orders(n, 0) != 0; }));
        }
        int code = -1;
        const std::string out = n.output("kill --strategy 0 --timeout-ms 200", &code);
        const std::string s = n.status();
        LLTS_EXPECT_EQ(code, 6);
        LLTS_EXPECT_TRUE(has(out, "NOT DONE"));
        LLTS_EXPECT_TRUE(has(s, "strategy 0: STOPPED by [operator]") && has(s, "(being canceled)"));
        std::printf("  %s: %s", drop ? "sessions lost" : "venues silent", out.substr(out.find("strategy 0")).c_str());
        LLTS_EXPECT_TRUE(wait_for(30'000, [&] { return open_orders(n, 0) == 0; }));
        LLTS_EXPECT_EQ(n.command("kill --strategy 0"), 0);
        LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return has(slurp(n.log_path), "strategy 0 has no open orders any more"); }));
        LLTS_EXPECT_TRUE(n.trades());  // strategy 1 does
        LLTS_EXPECT_EQ(n.command("restore --strategy 0"), 0);
    }
    LLTS_EXPECT_TRUE(goes_on(n, 0));
    n.finish();
}

LLTS_TEST_MAIN()
