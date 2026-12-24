// on_order_state (strategy/order_state.hpp): the strategy hears about every action its host sends,
// exactly once, with the values in the intent; wrappers pass the events on; and a strategy that
// does not define the hook is not affected by it.
#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/risk_guarded.hpp"
#include "llts/backtest/multi_leg.hpp"
#include "llts/backtest/study.hpp"
#include "llts/strategy/order_state.hpp"
#include "llts/strategy/strategy_host.hpp"

using namespace llts;
using protocol::OrderAction;
using protocol::Side;
using strategy::OrderPhase;
using strategy::OrderStateEvent;
using strategy::QuoteActionKind;

namespace {

struct Quiet {  // no optional hook at all
    std::vector<uint64_t> submitted;
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch& out) noexcept { out.count = 0; }
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
    void on_order_submitted(Side, uint64_t id, int64_t, uint32_t) noexcept { submitted.push_back(id); }
};
struct Listener : Quiet {
    std::vector<OrderStateEvent> events;
    std::vector<std::size_t> submitted_before;  // NEW orders announced when each event arrived
    void on_order_state(const OrderStateEvent& e) noexcept {
        events.push_back(e);
        submitted_before.push_back(submitted.size());
    }
};
static_assert(strategy::StrategyConcept<Listener> && strategy::HasOrderStateHook<Listener>);
static_assert(!strategy::HasOrderStateHook<Quiet>);

struct Sink {
    std::vector<protocol::OrderIntent> out;
    std::size_t room{1'000};
    bool push(const protocol::OrderIntent& in) {
        if (out.size() >= room) {
            return false;
        }
        out.push_back(in);
        return true;
    }
};

template <typename S>
struct Rig {
    S strat{};
    Sink sink{};
    strategy::StrategyHost<S> host;
    uint64_t now{1'000};
    Rig() : host(strat, config(), exec::OrderIdGenerator(1, 0, 1)) {}
    static strategy::HostConfig config() {
        strategy::HostConfig c{};
        c.instrument_id = 7;
        c.strategy_id = 2;
        c.market_protection_ticks = 3;
        return c;
    }
    void book() {
        protocol::MarketBook5Snapshot s{};
        s.header = protocol::make_header<protocol::MarketBook5Snapshot>(1, now);
        s.bid_levels = 1;
        s.ask_levels = 2;
        s.bids[0].price_ticks = 100;
        s.asks[0].price_ticks = 102;
        s.asks[1].price_ticks = 105;
        host.observe(s);
    }
    std::size_t decide(const strategy::StrategyDecision& d) {
        strategy::DecisionBatch b{};
        b.push(d);
        return host.submit(b, ++now, sink);
    }
    void report(uint64_t clord, protocol::ExecType t, int32_t leaves, uint64_t exec_id = 0) {
        host.on_report(exec::make_exec_report(clord, exec_id, t, protocol::OrderStatus::NONE, 0, 0, leaves, 7, 0, ++now, 0),
                       sink);
    }
};

// One script with every way a decision can end: sent, refused by the host, refused by a full ring.
template <typename S>
void run_script(Rig<S>& r) {
    r.book();
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 99, .qty = 10,
                             .tif = exec::OuchTif::POST_ONLY}), 1U);
    const uint64_t a = r.strat.submitted.back();
    r.report(a, protocol::ExecType::NEW_ACK, 10);
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 99, .qty = 0}), 0U);
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::REPLACE_ORDER, .side = Side::BUY, .orig_clord_id = a,
                             .price_ticks = 101, .qty = 12}), 1U);
    const uint64_t b = r.sink.out.back().client_order_id;
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::CANCEL_ORDER, .side = Side::BUY, .orig_clord_id = a}), 0U);
    r.report(a, protocol::ExecType::REPLACED, 12, b);
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::CANCEL_ORDER, .side = Side::BUY, .orig_clord_id = b}), 1U);
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::CANCEL_ORDER, .side = Side::BUY, .orig_clord_id = 999}), 0U);
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 0, .qty = 4,
                             .order_type = exec::OuchOrderType::MARKET}), 1U);
    r.sink.room = r.sink.out.size();
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::SELL, .price_ticks = 110, .qty = 1}), 0U);
    r.sink.room = 1'000;
}

}  // namespace

LLTS_TEST(order_state_reports_every_action_sent_once) {
    Rig<Listener> r;
    run_script(r);
    const auto& ev = r.strat.events;
    const auto& in = r.sink.out;
    LLTS_REQUIRE(ev.size() == 4U);  // NEW, REPLACE, CANCEL, MARKET NEW: the refused ones produce none
    LLTS_REQUIRE(in.size() == ev.size());
    for (std::size_t i = 0; i < ev.size(); ++i) {
        LLTS_EXPECT_TRUE(ev[i].phase == OrderPhase::SENT);
        LLTS_EXPECT_EQ(static_cast<uint8_t>(ev[i].action), in[i].action);
        LLTS_EXPECT_EQ(static_cast<uint8_t>(ev[i].side), in[i].side);
        LLTS_EXPECT_EQ(static_cast<uint8_t>(ev[i].tif), in[i].tif);
        LLTS_EXPECT_EQ(ev[i].ts_ns, in[i].header.ts_ns);
    }
    const uint64_t a = r.strat.submitted[0];
    const uint64_t b = in[1].client_order_id;
    LLTS_EXPECT_TRUE(ev[0].action == OrderAction::NEW);
    LLTS_EXPECT_EQ(ev[0].clord_id, a);
    LLTS_EXPECT_EQ(ev[0].op_clord_id, a);
    LLTS_EXPECT_EQ(ev[0].price_ticks, 99);
    LLTS_EXPECT_EQ(ev[0].total_qty, 10);
    LLTS_EXPECT_TRUE(ev[0].tif == exec::OuchTif::POST_ONLY);
    LLTS_EXPECT_EQ(r.strat.submitted_before[0], 1U);  // on_order_submitted came first
    // the successor's id and target, which no other callback gives
    LLTS_EXPECT_TRUE(ev[1].action == OrderAction::REPLACE);
    LLTS_EXPECT_EQ(ev[1].clord_id, a);
    LLTS_EXPECT_EQ(ev[1].op_clord_id, b);
    LLTS_EXPECT_EQ(ev[1].price_ticks, 101);
    LLTS_EXPECT_EQ(ev[1].total_qty, 12);
    LLTS_EXPECT_TRUE(ev[2].action == OrderAction::CANCEL);
    LLTS_EXPECT_EQ(ev[2].clord_id, b);
    LLTS_EXPECT_EQ(ev[2].op_clord_id, 0ULL);
    LLTS_EXPECT_EQ(ev[2].price_ticks, 0);
    LLTS_EXPECT_EQ(ev[2].total_qty, 0);
    // MARKET: the protected limit that was sent (worst ask 105 + 3), not the mid
    LLTS_EXPECT_EQ(ev[3].price_ticks, 108);
    LLTS_EXPECT_TRUE(ev[3].tif == exec::OuchTif::IOC);
}

// The hook changes nothing the host does.
LLTS_TEST(order_state_hook_does_not_change_what_is_sent) {
    Rig<Listener> with;
    Rig<Quiet> without;
    run_script(with);
    run_script(without);
    LLTS_REQUIRE(with.sink.out.size() == without.sink.out.size());
    for (std::size_t i = 0; i < with.sink.out.size(); ++i) {
        LLTS_EXPECT_EQ(std::memcmp(&with.sink.out[i], &without.sink.out[i], sizeof(protocol::OrderIntent)), 0);
    }
    LLTS_EXPECT_TRUE(with.strat.submitted == without.strat.submitted);
    LLTS_EXPECT_EQ(with.host.stats().local_rejects, without.host.stats().local_rejects);
}

// Watchdog isolation: a muted strategy hears nothing any more, also not about the cancels.
LLTS_TEST(order_state_is_silent_for_a_muted_strategy) {
    Rig<Listener> r;
    r.book();
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 99, .qty = 10}), 1U);
    LLTS_EXPECT_EQ(r.host.cancel_all(++r.now, r.sink), 1U);  // not muted: told
    LLTS_REQUIRE(r.strat.events.size() == 2U);
    LLTS_EXPECT_TRUE(r.strat.events[1].action == OrderAction::CANCEL);
    LLTS_EXPECT_EQ(r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 98, .qty = 10}), 1U);
    r.host.set_muted(true);
    LLTS_EXPECT_EQ(r.host.cancel_all(++r.now, r.sink), 1U);
    LLTS_EXPECT_EQ(r.strat.events.size(), 3U);
}

namespace {
// JoinTouchMarketMaker (an unmodified example) that also logs its events.
struct LoggingMaker : examples::JoinTouchMarketMaker {
    LoggingMaker() noexcept = default;
    uint64_t news{0}, replaces{0}, cancels{0}, submits{0};
    void on_order_submitted(Side s, uint64_t id, int64_t px, uint32_t q) noexcept {
        ++submits;
        examples::JoinTouchMarketMaker::on_order_submitted(s, id, px, q);
    }
    void on_order_state(const OrderStateEvent& e) noexcept {
        news += e.action == OrderAction::NEW ? 1U : 0U;
        replaces += e.action == OrderAction::REPLACE ? 1U : 0U;
        cancels += e.action == OrderAction::CANCEL ? 1U : 0U;
        examples::JoinTouchMarketMaker::on_order_state(e);
    }
};

// A leg has the hook exactly when the strategy inside has it. RiskGuarded always has it: it keeps
// an order book of its own.
template <typename S>
constexpr bool kGuarded = strategy::HasOrderStateHook<examples::RiskGuarded<S>>;
template <typename S>
constexpr bool kLeg = strategy::HasOrderStateHook<backtest::LegStrategy<backtest::SingleStrategyCoordinator<S>>>;
static_assert(kGuarded<LoggingMaker> && kGuarded<Quiet>);
static_assert(kLeg<LoggingMaker> && !kLeg<Quiet>);
static_assert(kLeg<examples::RiskGuarded<LoggingMaker>> && kLeg<examples::RiskGuarded<Quiet>>);
}  // namespace

// In a full backtest: same result with and without a listener, and every wrapper delivers the same
// events as the bare strategy.
LLTS_TEST(order_state_backtest_unchanged_and_forwarded_by_wrappers) {
    using namespace backtest;
    const auto rec = record_synthetic_market(phase6_recording(30'000, 0x05'7A7EULL));
    const auto pc = phase6_pipeline_config(1);
    const auto lat = latency_measured();
    const auto run = [&]<typename S>(S s) {
        using C = SingleStrategyCoordinator<S>;
        auto bt = std::make_unique<MultiLegBacktester<C, 1>>();
        bt->reset({LegConfig{&rec, pc, lat.cfg}}, C(s));
        bt->run();
        return bt;
    };
    const auto plain = run(examples::JoinTouchMarketMaker{});
    const auto logged = run(LoggingMaker{});
    LLTS_EXPECT_TRUE(plain->leg_digest(0).sha == logged->leg_digest(0).sha);
    const LoggingMaker& m = logged->coordinator().strategy();
    LLTS_EXPECT_TRUE(m.news > 0 && m.replaces + m.cancels > 0);
    LLTS_EXPECT_EQ(m.news, m.submits);

    const examples::RiskGuardConfig loose{.max_drawdown_ticks = 1'000'000'000, .max_position = 1'000'000};
    const auto guarded = run(examples::RiskGuarded<LoggingMaker>(LoggingMaker{}, loose));
    const auto guarded_plain =
        run(examples::RiskGuarded<examples::JoinTouchMarketMaker>(examples::JoinTouchMarketMaker{}, loose));
    LLTS_EXPECT_TRUE(guarded->leg_digest(0).sha == guarded_plain->leg_digest(0).sha);
    const LoggingMaker& g = guarded->coordinator().strategy().inner();
    LLTS_EXPECT_TRUE(g.news > 0 && g.replaces + g.cancels > 0);
    LLTS_EXPECT_EQ(g.news, g.submits);
}

LLTS_TEST_MAIN()
