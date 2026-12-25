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
    auto args = kHw;
    args.insert(args.end(), {"--strategy-leash-ms", std::to_string(kLeashMs)});
    LLTS_REQUIRE(n.boot(0x4U, args));
    // A strategy member shut up by the watchdog of its own group: the process is alive.
    auto& slot = n.nc->procs[sup::kSlotStrategy0];
    LLTS_REQUIRE(wait_for(20'000, [&] { return fired(n) >= 1; }));
    slot.members_muted.store(1);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return rule_stopped(n) && device_killed(n) && n.nc->hw_reserved.load() == 0; }));
    slot.members_muted.store(0);
    LLTS_EXPECT_TRUE(rule_is_back(n));
    for (const bool hang : {false, true}) {
        double longest = 0, sum = 0;
        const int rounds = hang ? 4 : 10;  // (the leash decides how long a hang takes)
        for (int i = 0; i < rounds; ++i) {
            LLTS_REQUIRE(wait_for(30'000, [&] {
                return n.nc->hw_stop.load() == 0 && !device_killed(n) && n.nc->hw_reserved.load() == kQuota;
            }));
            const int32_t pid = slot.pid.load();
            LLTS_REQUIRE(pid > 0);
            const uint64_t t0 = sup::xproc_now_ns();
            LLTS_REQUIRE(::kill(pid, hang ? SIGSTOP : SIGKILL) == 0);
            LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->hw_killed_at_ns.load() > t0; }));
            const double ms = static_cast<double>(n.nc->hw_killed_at_ns.load() - t0) / 1e6;
            longest = std::max(longest, ms);
            sum += ms;
            LLTS_REQUIRE(wait_for(30'000, [&] { return slot.pid.load() != pid && n.nc->strategy_down_ns[0].load() == 0; }));
        }
        std::printf("  strategy %s -> device off: mean %.3f ms, longest %.3f ms of %d\n",
                    hang ? "hangs (leash 500 ms)" : "crashes", sum / rounds, longest, rounds);
    }
    std::printf("  found by the supervisor -> device off: longest %.3f ms, orders sent meanwhile %llu\n",
                static_cast<double>(n.nc->hw_down_stop_max_ns.load()) / 1e6,
                static_cast<unsigned long long>(n.nc->hw_fired_strategy_down.load()));
    LLTS_EXPECT_TRUE(rule_is_back(n));
    finish_hw(n);
}

LLTS_TEST_MAIN()
