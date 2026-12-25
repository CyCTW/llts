// Group C: one trading core for backtest and node, native REPLACE, single-process multi-strategy.
//
//   * MultiStrategyCore native replace lifecycle (RSK-10): reserve (non-atomic / atomic),
//     REPLACED, refusal, deferred cancel, successor overtaking REPLACED, fill on the original.
//   * TradingCore ring binding and STRATEGY-scope fan-out for StrategyGroup members (RSK-08).
//   * GroupHost: static dispatch, report routing, per-callback watchdog faults one member.
//   * TradingPipeline<StrategyGroup>: members trade as separate core strategies.
//   * ord-gw gw_admit_replace: successor recorded in the SHM order view before sending.
//   * TradingCore drop copy (GW-01, decision 3): a venue fill reaches the strategy exactly once,
//     whichever of drop copy / gateway delivers it first.

#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <memory>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/core/trading_core.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/persistence/node_decisions.hpp"
#include "llts/persistence/node_snapshot.hpp"
#include "llts/strategy/strategy_group.hpp"
#include "llts/supervisor/node_control.hpp"

using namespace llts;
using protocol::ExecType;
using protocol::RejectReason;
using protocol::Side;

namespace {

risk::RiskLimits loose_limits() {
    risk::RiskLimits l{};
    l.max_long_pos = 1'000;
    l.max_short_pos = 1'000;
    l.max_order_qty = 1'000;
    l.max_notional_ticks = 1'000'000'000;
    l.max_open_orders = 100;
    l.trading_armed = true;
    return l;
}

using Core = core::MultiStrategyCore<4, 1024, 4>;

struct Actions {
    std::vector<core::CoreAction> v;
    void operator()(const core::CoreAction& a) { v.push_back(a); }
};

protocol::OrderIntent intent(protocol::OrderAction a, uint64_t clord, uint64_t orig, Side side, int64_t px, int64_t qty,
                             uint8_t sid = 0) {
    protocol::OrderIntent in{};
    in.client_order_id = clord;
    in.orig_client_order_id = orig;
    in.price_ticks = px;
    in.qty = static_cast<int32_t>(qty);
    in.instrument_id = 1;
    in.side = static_cast<uint8_t>(side);
    in.action = static_cast<uint8_t>(a);
    in.strategy_id = sid;
    return in;
}

protocol::ExecutionReport rep(uint64_t clord, ExecType et, int64_t px = 0, int32_t last = 0, int32_t leaves = 0,
                              uint64_t exec_id = 0) {
    return exec::make_exec_report(clord, exec_id, et, protocol::OrderStatus::NONE, px, last, leaves, 1, 0, 1'000, 0);
}

std::unique_ptr<Core> make_core(bool atomic) {
    auto c = std::make_unique<Core>();
    c->configure_strategy(0, loose_limits());
    c->set_account_limits(risk::AccountLimits{.max_long_pos = 1'000'000, .max_short_pos = 1'000'000});
    c->set_trading_armed(true);
    c->set_atomic_replace(atomic);
    return c;
}

}  // namespace

LLTS_TEST(core_native_replace_lifecycle_non_atomic) {
    auto c = make_core(false);
    Actions a;
    LLTS_REQUIRE(c->on_intent(intent(protocol::OrderAction::NEW, 1, 0, Side::BUY, 100, 10), 1, a) == RejectReason::NONE);
    LLTS_REQUIRE(c->on_exec(rep(1, ExecType::NEW_ACK, 100, 0, 10), a));
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 10);

    // REPLACE 1 -> 2 (new total qty 12): SEND_REPLACE, worst-case reserve = old 10 + new 12
    LLTS_REQUIRE(c->on_intent(intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 101, 12), 2, a) ==
                 RejectReason::NONE);
    LLTS_REQUIRE(a.v.size() == 2U);
    LLTS_EXPECT_TRUE(a.v[1].kind == core::CoreAction::Kind::SEND_REPLACE);
    LLTS_EXPECT_EQ(a.v[1].order.side, static_cast<uint8_t>(Side::BUY));  // taken from the original
    LLTS_EXPECT_TRUE(c->order(1)->state == core::CoreOrderState::PENDING_REPLACE);
    LLTS_EXPECT_TRUE(c->order(2)->state == core::CoreOrderState::PENDING_SUCCESSOR);
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 22);
    // a second change while one is in flight: THROTTLED
    LLTS_EXPECT_TRUE(c->on_intent(intent(protocol::OrderAction::REPLACE, 3, 1, Side::NONE, 102, 12), 3, a) ==
                     RejectReason::THROTTLED);
    // a cancel now is deferred until the replace resolves
    LLTS_EXPECT_TRUE(c->request_cancel(1, 0, a) == RejectReason::NONE);
    LLTS_EXPECT_EQ(a.v.size(), 2U);

    // REPLACED (keyed by the original, successor in exec_id): successor LIVE with 12, the deferred
    // cancel goes out for the successor
    LLTS_REQUIRE(c->on_exec(rep(1, ExecType::REPLACED, 101, 12, 12, 2), a));
    LLTS_EXPECT_TRUE(c->order(1)->state == core::CoreOrderState::REPLACED);
    LLTS_EXPECT_TRUE(c->order(2)->state == core::CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(c->order(2)->leaves, 12);
    LLTS_EXPECT_EQ(c->order(2)->price, 101);
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 12);
    LLTS_REQUIRE(a.v.size() == 3U);
    LLTS_EXPECT_TRUE(a.v[2].kind == core::CoreAction::Kind::SEND_CANCEL);
    LLTS_EXPECT_EQ(a.v[2].order.client_order_id, 2ULL);
    LLTS_REQUIRE(c->on_exec(rep(2, ExecType::CANCELED, 0, 12, 0), a));
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 0);
    LLTS_EXPECT_EQ(c->open_orders(0), 0U);
    LLTS_EXPECT_EQ(c->stats(0).replaces, 1U);
    LLTS_EXPECT_EQ(c->stats(0).replaced, 1U);
}

LLTS_TEST(core_native_replace_refused_overtaken_and_atomic) {
    {
        // refused: CANCEL_REJECTED on the original restores it and its reserve
        auto c = make_core(false);
        Actions a;
        (void)c->on_intent(intent(protocol::OrderAction::NEW, 1, 0, Side::SELL, 100, 10), 1, a);
        (void)c->on_exec(rep(1, ExecType::NEW_ACK, 100, 0, 10), a);
        (void)c->on_intent(intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 99, 5), 2, a);
        LLTS_EXPECT_EQ(c->strategy_pending_sell(0, 1), 15);
        LLTS_REQUIRE(c->on_exec(rep(1, ExecType::CANCEL_REJECTED), a));
        LLTS_EXPECT_TRUE(c->order(1)->state == core::CoreOrderState::LIVE);
        LLTS_EXPECT_EQ(c->strategy_pending_sell(0, 1), 10);
        LLTS_EXPECT_EQ(c->stats(0).replace_refused, 1U);
        // the successor id is free again: a report for it is unknown
        LLTS_EXPECT_TRUE(c->order(2) == nullptr || core::is_terminal(c->order(2)->state));
    }
    {
        // the successor's fill overtakes REPLACED: applied once, position and reserve exact
        auto c = make_core(false);
        Actions a;
        (void)c->on_intent(intent(protocol::OrderAction::NEW, 1, 0, Side::BUY, 100, 10), 1, a);
        (void)c->on_exec(rep(1, ExecType::NEW_ACK, 100, 0, 10), a);
        (void)c->on_intent(intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 101, 10), 2, a);
        LLTS_REQUIRE(c->on_exec(rep(2, ExecType::FILL, 101, 10, 0, 77), a));
        LLTS_EXPECT_EQ(c->strategy_position(0, 1), 10);
        (void)c->on_exec(rep(1, ExecType::REPLACED, 101, 10, 10, 2), a);
        LLTS_EXPECT_EQ(c->strategy_position(0, 1), 10);
        LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 0);
        LLTS_EXPECT_EQ(c->open_orders(0), 0U);
    }
    {
        // a fill on the original while the replace is in flight, then REPLACED with the rest
        auto c = make_core(false);
        Actions a;
        (void)c->on_intent(intent(protocol::OrderAction::NEW, 1, 0, Side::BUY, 100, 10), 1, a);
        (void)c->on_exec(rep(1, ExecType::NEW_ACK, 100, 0, 10), a);
        (void)c->on_intent(intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 101, 10), 2, a);
        LLTS_REQUIRE(c->on_exec(rep(1, ExecType::PARTIAL_FILL, 100, 4, 6, 55), a));
        LLTS_EXPECT_EQ(c->strategy_position(0, 1), 4);
        LLTS_REQUIRE(c->on_exec(rep(1, ExecType::REPLACED, 101, 10, 6, 2), a));  // new total 10, 4 done
        LLTS_EXPECT_EQ(c->order(2)->leaves, 6);
        LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 6);
    }
    {
        // atomic venue: only the increase is reserved while in flight
        auto c = make_core(true);
        Actions a;
        (void)c->on_intent(intent(protocol::OrderAction::NEW, 1, 0, Side::BUY, 100, 10), 1, a);
        (void)c->on_exec(rep(1, ExecType::NEW_ACK, 100, 0, 10), a);
        (void)c->on_intent(intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 101, 12), 2, a);
        LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 12);
        (void)c->on_intent(intent(protocol::OrderAction::REPLACE, 3, 2, Side::NONE, 101, 4), 3, a);  // successor not live yet
        LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 12);
    }
}

namespace {
struct RecSink {
    std::vector<protocol::OrderIntent> orders;
    std::vector<std::pair<protocol::ExecutionReport, int32_t>> notes;
    bool order(const protocol::OrderIntent& o, bool) {
        orders.push_back(o);
        return true;
    }
    void notify(const protocol::ExecutionReport& r, int32_t owner) { notes.emplace_back(r, owner); }
    template <class T>
    void record(core::CoreRecordKind, const T&) {}
};
}  // namespace

LLTS_TEST(trading_core_ring_binding_and_group_fan_out) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    auto tc = std::make_unique<core::TradingCore<core::NodeCoreTraits>>(cfg);
    tc->eng.set_trading_armed(true);
    RecSink s;
    // process 0 hosts ids 0 and 2; process 1 hosts 1 and 3
    tc->intent(core::CoreInput{intent(protocol::OrderAction::NEW, 11, 0, Side::BUY, 100, 1, 0), 1U, 0, 1U}, 1, s);
    tc->intent(core::CoreInput{intent(protocol::OrderAction::NEW, 12, 0, Side::BUY, 99, 1, 2), 1U, 0, 1U}, 2, s);
    tc->intent(core::CoreInput{intent(protocol::OrderAction::NEW, 13, 0, Side::BUY, 98, 1, 1), 1U, 0, 1U}, 3, s);
    LLTS_EXPECT_EQ(s.orders.size(), 2U);   // id 1 from ring 0 is foreign: dropped
    LLTS_EXPECT_EQ(tc->foreign_intents, 1U);
    LLTS_EXPECT_TRUE(s.notes.empty());     // never answered on another process' fill ring
    tc->intent(core::CoreInput{intent(protocol::OrderAction::NEW, 14, 0, Side::BUY, 97, 1, 3), 1U, 1, 1U}, 4, s);
    LLTS_EXPECT_EQ(s.orders.size(), 3U);
    for (uint64_t id : {11ULL, 12ULL, 14ULL}) {
        tc->report(rep(id, ExecType::NEW_ACK, 100, 0, 1), s);
    }
    LLTS_EXPECT_EQ(s.notes.size(), 3U);
    LLTS_EXPECT_EQ(s.notes[1].second, 2);  // owner = core strategy id (the node maps it to fill ring 2 % 2)
    // STRATEGY_FAULTED for process 0 cancels both of its ids, not process 1's
    protocol::ControlCommand f{};
    f.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::STRATEGY_FAULTED);
    f.scope = static_cast<uint8_t>(protocol::ControlScope::STRATEGY);
    f.target_id = 0;
    const std::size_t before = s.orders.size();
    tc->control(f, s);
    LLTS_REQUIRE(s.orders.size() == before + 2U);
    LLTS_EXPECT_EQ(s.orders[before].client_order_id + s.orders[before + 1].client_order_id, 11ULL + 12ULL);
    LLTS_EXPECT_TRUE(tc->eng.strategy_state(0) == core::StrategyState::FAULTED);
    LLTS_EXPECT_TRUE(tc->eng.strategy_state(2) == core::StrategyState::FAULTED);
    LLTS_EXPECT_TRUE(tc->eng.strategy_state(1) == core::StrategyState::ACTIVE);
    LLTS_EXPECT_TRUE(tc->eng.strategy_state(3) == core::StrategyState::ACTIVE);
    // strategy ARM for process 0 re-activates both
    protocol::ControlCommand arm = f;
    arm.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::ARM_TRADING);
    tc->control(arm, s);
    LLTS_EXPECT_TRUE(tc->eng.strategy_state(2) == core::StrategyState::ACTIVE);
}

namespace {
// Shared fake time for the watchdog: a "slow" member advances it inside its callback.
inline uint64_t g_fake_ns = 0;
struct FakeClock {
    [[nodiscard]] uint64_t now_ns() const noexcept { return g_fake_ns; }
};

template <int Tag>
struct Quoter {
    uint64_t calls{0};
    uint64_t burn_ns{0};
    uint64_t live{0};
    std::vector<exec::OuchOutboundType> seen;
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch& out) noexcept {
        ++calls;
        g_fake_ns += burn_ns;
        if (live == 0) {
            out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 100 - Tag,
                      .qty = 1});
        }
    }
    void on_order_submitted(Side, uint64_t id, int64_t, uint32_t) noexcept { live = id; }
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept { seen.push_back(r.type); }
};

struct VecSink {
    std::vector<protocol::OrderIntent> out;
    bool push(const protocol::OrderIntent& in) {
        out.push_back(in);
        return true;
    }
};

protocol::MarketBook5Snapshot snap(uint64_t seq) {
    protocol::MarketBook5Snapshot s{};
    s.header = protocol::make_header<protocol::MarketBook5Snapshot>(seq, 1'000 + seq, 0, protocol::FLAG_END_OF_PACKET);
    s.instrument_id = 1;
    s.bid_levels = 1;
    s.ask_levels = 1;
    s.bids[0] = {100, 5};
    s.asks[0] = {102, 5};
    return s;
}
}  // namespace

LLTS_TEST(group_host_routes_reports_and_watchdog_faults_one_member) {
    using G = strategy::StrategyGroup<Quoter<0>, Quoter<1>>;
    G g;
    g.member<1>().burn_ns = 5'000'000;  // 5 ms per callback
    std::array<exec::OrderIdGenerator, 2> ids{exec::OrderIdGenerator{1, 0, 0, 1}, exec::OrderIdGenerator{1, 2, 0, 1}};
    strategy::GroupHost<G, FakeClock> host(g, strategy::HostConfig{.instrument_id = 1, .strategy_id = 0}, ids,
                                           /*stride=*/2, strategy::WatchdogConfig{.budget_ns = 1'000'000, .max_overruns = 2});
    LLTS_EXPECT_EQ(host.member_strategy_id(0), 0U);
    LLTS_EXPECT_EQ(host.member_strategy_id(1), 2U);
    VecSink sink;
    (void)host.on_snapshot(snap(1), sink);
    LLTS_REQUIRE(sink.out.size() == 2U);
    LLTS_EXPECT_EQ(sink.out[0].strategy_id, 0U);
    LLTS_EXPECT_EQ(sink.out[1].strategy_id, 2U);
    const uint64_t a = sink.out[0].client_order_id;
    const uint64_t b = sink.out[1].client_order_id;
    LLTS_EXPECT_EQ(exec::OrderIdCodec::strategy_id(b), 2U);
    // reports reach the owning member only
    host.on_report(rep(a, ExecType::NEW_ACK, 100, 0, 1), sink);
    host.on_report(rep(b, ExecType::NEW_ACK, 99, 0, 1), sink);
    LLTS_EXPECT_EQ(g.member<0>().seen.size(), 1U);
    LLTS_EXPECT_EQ(g.member<1>().seen.size(), 1U);
    host.on_report(rep(exec::OrderIdGenerator{1, 1, 0, 1}.next(), ExecType::NEW_ACK), sink);  // sid 1: not ours
    LLTS_EXPECT_EQ(host.unrouted_reports(), 1U);
    LLTS_EXPECT_EQ(host.member_stats(1).overruns, 1U);
    LLTS_EXPECT_FALSE(host.member_stats(1).faulted);

    // second overrun -> member 1 faulted: muted, its live order canceled through the intent path
    (void)host.on_snapshot(snap(2), sink);
    LLTS_EXPECT_TRUE(host.member_stats(1).faulted);
    LLTS_EXPECT_EQ(host.faults(), 1U);
    LLTS_EXPECT_EQ(host.member_stats(1).fault_cancels, 1U);
    LLTS_REQUIRE(!sink.out.empty());
    LLTS_EXPECT_EQ(sink.out.back().action, static_cast<uint8_t>(protocol::OrderAction::CANCEL));
    LLTS_EXPECT_EQ(sink.out.back().client_order_id, b);
    LLTS_EXPECT_FALSE(host.member_stats(0).faulted);

    // member 1 is never called again; member 0 keeps getting the book
    const uint64_t calls1 = g.member<1>().calls;
    const uint64_t calls0 = g.member<0>().calls;
    (void)host.on_snapshot(snap(3), sink);
    LLTS_EXPECT_EQ(g.member<1>().calls, calls1);
    LLTS_EXPECT_EQ(g.member<0>().calls, calls0 + 1);
    // the venue refuses the cancel: it is sent again, once per call, for this member only
    const std::size_t before = sink.out.size();
    LLTS_EXPECT_EQ(host.cancel_faulted(2'000, sink), 0U);  // the first one has no answer yet
    host.on_report(rep(b, ExecType::CANCEL_REJECTED), sink);
    LLTS_EXPECT_EQ(host.cancel_faulted(3'000, sink), 1U);
    LLTS_REQUIRE(sink.out.size() == before + 1U);
    LLTS_EXPECT_EQ(sink.out.back().client_order_id, b);
    LLTS_EXPECT_EQ(sink.out.back().action, static_cast<uint8_t>(protocol::OrderAction::CANCEL));
    // its reports are still tracked (the cancel confirm releases the slot) but not delivered
    const std::size_t seen1 = g.member<1>().seen.size();
    host.on_report(rep(b, ExecType::CANCELED, 0, 1, 0), sink);
    LLTS_EXPECT_EQ(g.member<1>().seen.size(), seen1);
    LLTS_EXPECT_EQ(host.host<1>().live_orders(), 0U);
}

namespace {
struct CaptureTransport {
    std::vector<std::vector<uint8_t>> sent;
    std::size_t poll_md(uint8_t*, std::size_t) noexcept { return 0; }
    std::size_t poll_exec(uint8_t*, std::size_t) noexcept { return 0; }
    bool send_order_wire(const uint8_t* d, std::size_t n) noexcept {
        sent.emplace_back(d, d + n);
        return true;
    }
};

std::size_t feed_exec(auto& pipe, const exec::OuchExecuted& e) {
    uint8_t p[exec::kOuchExecutedSize];
    const std::size_t n = exec::OuchCodec::encode_executed(e, p, sizeof(p));
    uint8_t f[exec::kSoupHeaderSize + exec::kOuchExecutedSize];
    const std::size_t fl = exec::OuchCodec::frame_outbound(p, n, f, sizeof(f));
    return pipe.on_exec_wire_bytes(f, fl);
}
}  // namespace

LLTS_TEST(pipeline_runs_a_strategy_group_as_separate_core_strategies) {
    using G = strategy::StrategyGroup<Quoter<0>, Quoter<1>>;
    G g;
    common::SimulatedClock clock(1'000);
    CaptureTransport tr;
    core::PipelineConfig pc{};
    pc.risk = loose_limits();
    pc.risk.max_long_pos = 5;  // per member
    using Pipe = core::TradingPipeline<common::SimulatedClock, G, CaptureTransport>;
    auto pipe = std::make_unique<Pipe>(clock, g, tr, pc);
    LLTS_EXPECT_EQ(pipe->member_strategy_id(0), 1U);
    LLTS_EXPECT_EQ(pipe->member_strategy_id(1), 2U);
    (void)pipe->book().add_order(1, Side::BUY, 100, 5);
    (void)pipe->book().add_order(2, Side::SELL, 102, 5);
    pipe->refresh_quote();
    strategy::DecisionBatch b0{}, b1{};
    b0.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 100, .qty = 5});
    b1.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 99, .qty = 5});
    LLTS_EXPECT_EQ(pipe->submit_decisions<0>(b0), 1U);
    LLTS_EXPECT_EQ(pipe->submit_decisions<1>(b1), 1U);  // its own budget: not blocked by member 0
    LLTS_REQUIRE(tr.sent.size() == 2U);
    exec::OuchInboundDecoded in0{}, in1{};
    (void)exec::OuchCodec::decode_inbound(tr.sent[0].data() + exec::kSoupHeaderSize,
                                          tr.sent[0].size() - exec::kSoupHeaderSize, in0);
    (void)exec::OuchCodec::decode_inbound(tr.sent[1].data() + exec::kSoupHeaderSize,
                                          tr.sent[1].size() - exec::kSoupHeaderSize, in1);
    LLTS_EXPECT_EQ(in0.enter.strategy_id, 1U);
    LLTS_EXPECT_EQ(in1.enter.strategy_id, 2U);
    (void)feed_exec(*pipe, exec::OuchExecuted{.timestamp_ns = 2, .client_order_id = in0.enter.client_order_id,
                                              .exec_id = 1, .exec_qty = 5, .exec_price_ticks = 100, .leaves_qty = 0,
                                              .instrument_id = 1});
    (void)feed_exec(*pipe, exec::OuchExecuted{.timestamp_ns = 3, .client_order_id = in1.enter.client_order_id,
                                              .exec_id = 2, .exec_qty = 2, .exec_price_ticks = 99, .leaves_qty = 3,
                                              .instrument_id = 1});
    LLTS_EXPECT_EQ(pipe->core().eng.strategy_position(1, 1), 5);
    LLTS_EXPECT_EQ(pipe->core().eng.strategy_position(2, 1), 2);
    LLTS_EXPECT_EQ(pipe->oms().net_position(), 7);           // the ledger view sums the members
    LLTS_EXPECT_EQ(pipe->host().net_position(), 7);
    LLTS_EXPECT_EQ(pipe->host().host<1>().net_position(), 2);
    // member 0 is at its own limit, member 1 is not
    LLTS_EXPECT_EQ(pipe->submit_decisions<0>(b0), 0U);
    // the kill switch covers every member
    (void)pipe->trip_kill_switch(true);
    LLTS_EXPECT_TRUE(pipe->core().eng.strategy_killed(1));
    LLTS_EXPECT_TRUE(pipe->core().eng.strategy_killed(2));
    LLTS_EXPECT_EQ(pipe->mass_cancel_frames(), 1U);  // member 1's 3 lots left
}

// N6: the venue may refuse a replace under the successor's id. The original is alive and must
// stay changeable; the successor must leave the view.
LLTS_TEST(ord_gw_refused_successor_id_frees_the_original) {
    for (const auto refusal : {protocol::ExecType::REJECTED, protocol::ExecType::CANCEL_REJECTED}) {
        auto view = std::make_unique<sup::GwOrderView>();
        LLTS_REQUIRE(sup::gw_admit_new(*view, intent(protocol::OrderAction::NEW, 1, 0, Side::BUY, 100, 10, 1), true) ==
                     sup::GwAdmit::SEND);
        LLTS_REQUIRE(sup::gw_admit_replace(*view, intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 101, 12, 1),
                                           true) == sup::GwAdmit::SEND);
        std::vector<uint64_t> retired;
        const auto on_terminal = [&](uint64_t c) noexcept { retired.push_back(c); };
        const auto apply = [&](uint64_t clord, protocol::ExecType t, protocol::OrderStatus st) {
            sup::gw_apply_report(*view, exec::make_exec_report(clord, 0, t, st, 0, 0, 0, 1,
                                                              static_cast<uint8_t>(Side::BUY), 1, 0),
                                 on_terminal);
        };
        apply(1, protocol::ExecType::NEW_ACK, protocol::OrderStatus::WORKING);
        apply(2, refusal, protocol::OrderStatus::REJECTED);
        LLTS_EXPECT_TRUE(sup::gw_terminal(view->find(2)->status));
        LLTS_REQUIRE(retired.size() == 1U);
        LLTS_EXPECT_EQ(retired[0], 2ULL);
        LLTS_EXPECT_EQ(view->find(1)->status, static_cast<uint8_t>(protocol::OrderStatus::WORKING));
        // before and after the refused successor was retired from the view
        LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, intent(protocol::OrderAction::REPLACE, 3, 1, Side::NONE, 102, 12, 1),
                                               true) == sup::GwAdmit::SEND);
        apply(3, refusal, protocol::OrderStatus::REJECTED);
        (void)view->erase(2);
        (void)view->erase(3);
        LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, intent(protocol::OrderAction::REPLACE, 4, 1, Side::NONE, 102, 12, 1),
                                               true) == sup::GwAdmit::SEND);
        LLTS_EXPECT_EQ(view->find(1)->repl, 4ULL);
    }
}

LLTS_TEST(ord_gw_admits_replace_into_the_order_view) {
    auto view = std::make_unique<sup::GwOrderView>();
    auto in = intent(protocol::OrderAction::NEW, 1, 0, Side::BUY, 100, 10, 1);
    LLTS_REQUIRE(sup::gw_admit_new(*view, in, true) == sup::GwAdmit::SEND);
    auto r = intent(protocol::OrderAction::REPLACE, 2, 1, Side::NONE, 101, 12, 1);
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, r, false) == sup::GwAdmit::REJECT_LOCKED);  // exit gate
    LLTS_EXPECT_TRUE(view->find(2) == nullptr);
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, r, true) == sup::GwAdmit::SEND);
    const sup::GwOrderEntry* s = view->find(2);
    LLTS_REQUIRE(s != nullptr);
    LLTS_EXPECT_EQ(s->status, static_cast<uint8_t>(protocol::OrderStatus::PENDING_REPLACE));
    LLTS_EXPECT_EQ(s->side, static_cast<uint8_t>(Side::BUY));
    LLTS_EXPECT_EQ(s->leaves, 0);
    LLTS_EXPECT_EQ(view->find(1)->repl, 2ULL);
    // read again after a crash: it was sent, so it is neither sent nor refused, whatever came of it
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, r, true) == sup::GwAdmit::HANDLED);
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, r, false) == sup::GwAdmit::HANDLED);
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, r, true, false) == sup::GwAdmit::HANDLED);  // not reconciled yet
    LLTS_EXPECT_EQ(view->find(1)->repl, 2ULL);
    // one change at a time; the successor id cannot be reused; unknown originals are refused
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, intent(protocol::OrderAction::REPLACE, 3, 1, Side::NONE, 101, 12),
                                           true) == sup::GwAdmit::REJECT_UNKNOWN);
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, intent(protocol::OrderAction::REPLACE, 4, 9, Side::NONE, 101, 12),
                                           true) == sup::GwAdmit::REJECT_UNKNOWN);
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, intent(protocol::OrderAction::NEW, 2, 0, Side::BUY, 100, 1), true) ==
                     sup::GwAdmit::REJECT_DUPLICATE);
}

LLTS_TEST(trading_core_drop_copy_applies_each_fill_once) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    auto tc = std::make_unique<core::TradingCore<core::NodeCoreTraits>>(cfg);
    tc->eng.set_trading_armed(true);
    RecSink s;
    tc->intent(core::CoreInput{intent(protocol::OrderAction::NEW, 21, 0, Side::BUY, 100, 10, 0), 1U, 0, 1U}, 1, s);
    LLTS_REQUIRE(s.orders.size() == 1U);
    const unsigned v = tc->eng.order(21)->venue;
    tc->report(rep(21, ExecType::NEW_ACK, 100, 0, 10), s);
    const std::size_t n0 = s.notes.size();

    // drop copy first: applied and passed to the strategy
    auto fill = [&](uint64_t exec_id, int32_t qty, int32_t leaves) {
        auto r = rep(21, leaves == 0 ? ExecType::FILL : ExecType::PARTIAL_FILL, 100, qty, leaves, exec_id);
        r.side = static_cast<uint8_t>(Side::BUY);
        return r;
    };
    LLTS_EXPECT_TRUE(tc->drop_copy(v, fill(0x501, 4, 6), s));
    LLTS_EXPECT_EQ(s.notes.size(), n0 + 1U);
    LLTS_EXPECT_EQ(tc->eng.order(21)->leaves, 6);
    // the gateway's copy of the same fill: de-duplicated and NOT passed on again
    tc->report(fill(0x501, 4, 6), s);
    LLTS_EXPECT_EQ(s.notes.size(), n0 + 1U);
    LLTS_EXPECT_EQ(tc->eng.order(21)->leaves, 6);
    LLTS_EXPECT_EQ(tc->eng.duplicate_execs(), 1U);
    // gateway first, drop copy second
    tc->report(fill(0x502, 2, 4), s);
    LLTS_EXPECT_EQ(s.notes.size(), n0 + 2U);
    LLTS_EXPECT_FALSE(tc->drop_copy(v, fill(0x502, 2, 4), s));
    LLTS_EXPECT_EQ(tc->dropcopy_seen, 1U);
    LLTS_EXPECT_EQ(s.notes.size(), n0 + 2U);
    // not attributable: unknown order, another venue, a non-fill -> left to the gateway
    auto stranger = fill(0x503, 1, 0);
    stranger.client_order_id = 999;
    LLTS_EXPECT_FALSE(tc->drop_copy(v, stranger, s));
    LLTS_EXPECT_FALSE(tc->drop_copy(v ^ 1U, fill(0x504, 1, 3), s));
    LLTS_EXPECT_EQ(tc->dropcopy_deferred, 2U);
    LLTS_EXPECT_FALSE(tc->drop_copy(v, rep(21, ExecType::CANCELED, 0, 0, 0), s));
    LLTS_EXPECT_EQ(tc->dropcopy_applied, 1U);
    LLTS_EXPECT_EQ(tc->eng.order(21)->leaves, 4);
}

// Over the core's rate limit: the refusal names the exact time of the next token, in the price field.
// Every other refusal carries 0 there, THROTTLED for a change in flight included.
LLTS_TEST(trading_core_says_when_to_retry_after_a_rate_limit) {
    constexpr uint64_t kGap = 1'000'000;  // 1000 messages per second
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.strategy_limits.max_msgs_per_sec = 1'000;
    cfg.strategy_limits.burst = 2;
    cfg.ack_timeout_ns = 0;
    auto tc = std::make_unique<core::TradingCore<core::NodeCoreTraits>>(cfg);
    tc->eng.set_trading_armed(true);
    RecSink s;
    auto send = [&](protocol::OrderAction a, uint64_t id, uint64_t orig, uint64_t now) {
        const std::size_t orders = s.orders.size();
        tc->intent(core::CoreInput{intent(a, id, orig, a == protocol::OrderAction::NEW ? Side::BUY : Side::NONE, 100, 10, 0),
                                   1U, 0, 1U}, now, s);
        return s.orders.size() == orders + 1;
    };
    constexpr uint64_t t0 = 5'000'000'000ULL;
    LLTS_EXPECT_TRUE(send(protocol::OrderAction::NEW, 21, 0, t0));
    LLTS_EXPECT_TRUE(send(protocol::OrderAction::NEW, 22, 0, t0 + 10));
    tc->report(rep(21, ExecType::NEW_ACK, 100, 0, 10), s);

    // both tokens gone; the next one is there kGap after the first was taken
    LLTS_EXPECT_FALSE(send(protocol::OrderAction::NEW, 23, 0, t0 + 20));
    LLTS_EXPECT_EQ(s.notes.back().first.reject_reason, static_cast<uint8_t>(RejectReason::THROTTLED));
    LLTS_EXPECT_EQ(s.notes.back().first.last_price_ticks, static_cast<int64_t>(t0 + kGap));
    LLTS_EXPECT_FALSE(send(protocol::OrderAction::REPLACE, 24, 21, t0 + 30));
    LLTS_EXPECT_EQ(s.notes.back().first.exec_type, static_cast<uint8_t>(ExecType::CANCEL_REJECTED));
    LLTS_EXPECT_EQ(s.notes.back().first.exec_id, 24U);
    LLTS_EXPECT_EQ(s.notes.back().first.last_price_ticks, static_cast<int64_t>(t0 + kGap));

    // the time is exact, and the refused id is still good
    LLTS_EXPECT_FALSE(send(protocol::OrderAction::REPLACE, 24, 21, t0 + kGap - 1));
    LLTS_EXPECT_TRUE(send(protocol::OrderAction::REPLACE, 24, 21, t0 + kGap));

    // a change in flight: also THROTTLED, but nobody knows until when
    LLTS_EXPECT_FALSE(send(protocol::OrderAction::REPLACE, 25, 21, t0 + 9 * kGap));
    LLTS_EXPECT_EQ(s.notes.back().first.reject_reason, static_cast<uint8_t>(RejectReason::THROTTLED));
    LLTS_EXPECT_EQ(s.notes.back().first.last_price_ticks, 0);
}

// SUP-04 (Group C decision 5): a core state snapshot is a faithful cut of the replicated
// history - a core loaded from it and then fed the remaining records ends byte-identical to the
// core that saw everything; a damaged newest snapshot falls back to the previous one.
namespace {
template <class C>
std::vector<uint8_t> state_bytes(const C& c) {
    capture::ByteWriter w;
    if (!c.save_state(w)) {
        w.b.clear();  // the comparisons below fail on an empty cut
    }
    return w.b;
}
template <class C>
void drive(C& c, RecSink& s, uint64_t clord, uint64_t exec_id) {
    c.intent(core::CoreInput{intent(protocol::OrderAction::NEW, clord, 0, Side::BUY, 100, 10, 0), 1U, 0, 1U}, clord, s);
    c.report(rep(clord, ExecType::NEW_ACK, 100, 0, 10), s);
    auto f = rep(clord, ExecType::PARTIAL_FILL, 100, 3, 7, exec_id);
    f.side = static_cast<uint8_t>(Side::BUY);
    c.report(f, s);
}
}  // namespace

// The rate is a recorded parameter: every strategy gets its own bucket, and a core restored from a
// snapshot refuses with the same time.
LLTS_TEST(trading_core_message_rate_is_a_recorded_parameter) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    using TC = core::TradingCore<core::NodeCoreTraits>;
    auto tc = std::make_unique<TC>(cfg);
    tc->eng.set_trading_armed(true);
    RecSink s;
    protocol::ControlCommand c{};
    c.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::UPDATE_PARAM);
    c.target_id = core::kParamStrategyRate;
    c.value_ticks = 100;
    c.param1 = 1;
    tc->control(c, s);
    auto send = [](TC& t, RecSink& sink, uint64_t id, uint8_t sid, uint64_t now) {
        const std::size_t orders = sink.orders.size();
        t.intent(core::CoreInput{intent(protocol::OrderAction::NEW, id, 0, Side::BUY, 100, 10, sid), 1U,
                                 static_cast<uint8_t>(sid % 2U), 1U}, now, sink);
        return sink.orders.size() == orders + 1;
    };
    LLTS_EXPECT_TRUE(send(*tc, s, 41, 0, 1'000));
    LLTS_EXPECT_TRUE(send(*tc, s, 42, 1, 1'000));  // its own bucket
    LLTS_EXPECT_TRUE(send(*tc, s, 43, 2, 1'000));  // the second member of a group in process 0
    LLTS_EXPECT_FALSE(send(*tc, s, 44, 0, 2'000));

    auto restored = std::make_unique<TC>(cfg);
    const auto cut = state_bytes(*tc);
    capture::ByteReader r{cut.data(), cut.size()};
    LLTS_REQUIRE(restored->load_state(r));
    RecSink a, b;
    LLTS_EXPECT_FALSE(send(*tc, a, 45, 1, 3'000));
    LLTS_EXPECT_FALSE(send(*restored, b, 45, 1, 3'000));
    LLTS_EXPECT_EQ(a.notes.back().first.last_price_ticks, 1'000 + 10'000'000);
    LLTS_EXPECT_EQ(b.notes.back().first.last_price_ticks, 1'000 + 10'000'000);
}

LLTS_TEST(core_snapshot_plus_suffix_equals_full_history) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    using TC = core::TradingCore<core::NodeCoreTraits>;
    auto full = std::make_unique<TC>(cfg);
    full->eng.set_trading_armed(true);
    full->set_epoch(3);
    RecSink s1;
    drive(*full, s1, 31, 0x901);
    drive(*full, s1, 32, 0x902);
    LLTS_REQUIRE(s1.orders.size() == 2U);
    LLTS_EXPECT_EQ(ha::fence_epoch_of(s1.orders[0].header.seq), 3ULL);
    const auto cut = state_bytes(*full);
    LLTS_REQUIRE(!cut.empty());

    auto restored = std::make_unique<TC>(cfg);
    capture::ByteReader r{cut.data(), cut.size()};
    LLTS_REQUIRE(restored->load_state(r));
    LLTS_EXPECT_EQ(r.n, 0U);
    LLTS_EXPECT_EQ(restored->state().crc, full->state().crc);
    LLTS_EXPECT_EQ(restored->epoch(), 3ULL);
    LLTS_EXPECT_TRUE(state_bytes(*restored) == cut);

    // the suffix: identical inputs -> identical outputs and identical state
    RecSink a, b;
    drive(*full, a, 33, 0x903);
    drive(*restored, b, 33, 0x903);
    LLTS_REQUIRE(a.orders.size() == 1U && b.orders.size() == 1U);
    LLTS_EXPECT_EQ(a.orders[0].header.seq, b.orders[0].header.seq);  // local_seq continues, same epoch
    LLTS_EXPECT_EQ(a.notes.size(), b.notes.size());
    LLTS_EXPECT_TRUE(state_bytes(*full) == state_bytes(*restored));
    // a duplicate of a fill seen before the cut is still recognised after it
    auto dup = rep(31, ExecType::PARTIAL_FILL, 100, 3, 7, 0x901);
    dup.side = static_cast<uint8_t>(Side::BUY);
    restored->report(dup, b);
    LLTS_EXPECT_EQ(restored->eng.order(31)->leaves, 7);
    // truncated payloads are refused
    auto short_core = std::make_unique<TC>(cfg);
    capture::ByteReader trunc{cut.data(), cut.size() / 2};
    LLTS_EXPECT_FALSE(short_core->load_state(trunc));
}

LLTS_TEST(node_snapshot_files_roundtrip_and_fall_back) {
    const std::string cap = test::run_dir("snapshots");
    LLTS_REQUIRE(::mkdir(cap.c_str(), 0755) == 0);
    constexpr uint64_t kId = 0xC5C5;
    auto d = std::make_unique<capture::Decisions>();
    d->eng.set_trading_armed(true);
    d->set_epoch(2);
    LLTS_REQUIRE(capture::write_snapshot(cap, kId, 100, *d));
    const uint64_t crc100 = d->state().crc;
    LLTS_REQUIRE(capture::write_snapshot(cap, kId, 200, *d));
    LLTS_REQUIRE(capture::write_snapshot(cap, kId, 300, *d));
    LLTS_EXPECT_EQ(capture::list_snapshots(capture::snapshot_dir(cap)).size(), capture::kSnapshotKeep);

    auto x = std::make_unique<capture::Decisions>();
    LLTS_EXPECT_EQ(capture::load_latest_snapshot(cap, kId, ~0ULL, x), 300ULL);
    LLTS_EXPECT_EQ(x->state().crc, crc100);
    LLTS_EXPECT_EQ(x->epoch(), 2ULL);
    // only snapshots at or below the durable WAL seq qualify
    x = std::make_unique<capture::Decisions>();
    LLTS_EXPECT_EQ(capture::load_latest_snapshot(cap, kId, 250, x), 200ULL);
    // another capture's snapshot is never loaded
    x = std::make_unique<capture::Decisions>();
    LLTS_EXPECT_EQ(capture::load_latest_snapshot(cap, kId + 1, ~0ULL, x), 0ULL);
    // a damaged newest snapshot falls back to the previous one
    char file[64];
    std::snprintf(file, sizeof(file), "/core-%020llu.snap", 300ULL);
    if (FILE* f = std::fopen((capture::snapshot_dir(cap) + file).c_str(), "r+b"); f != nullptr) {
        std::fseek(f, 4096, SEEK_SET);
        std::fputc(0x5A, f);
        std::fclose(f);
    }
    x = std::make_unique<capture::Decisions>();
    LLTS_EXPECT_EQ(capture::load_latest_snapshot(cap, kId, ~0ULL, x), 200ULL);
    (void)std::system(("rm -rf " + cap).c_str());
}

// HAL-01 (Group C decision 6): hardware credit ledger - hard partition, fire adoption, and
// Freeze -> Drain -> Reclaim on the BANK_COMMIT of the flip that froze an instance.
LLTS_TEST(core_hw_credit_partition_fire_and_reclaim) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    using TC = core::TradingCore<core::NodeCoreTraits>;
    auto tc = std::make_unique<TC>(cfg);
    tc->eng.set_trading_armed(true);
    tc->eng.set_account_limits(risk::AccountLimits{.max_long_pos = 30, .max_short_pos = 30});
    LLTS_EXPECT_EQ(tc->hw_headroom(Side::BUY), 30);

    core::HwPublish p{};
    p.version = 1;
    p.bank = 1;
    p.arm = 1;
    p.side = static_cast<uint8_t>(Side::BUY);
    p.instrument_id = 1;
    p.quota = 20;
    p.order_qty = 5;
    p.base_clord = exec::OrderIdCodec::encode(1, 0, core::kHwGatewayId, 1ULL << 12);
    LLTS_REQUIRE(tc->hw_publish(p));
    LLTS_EXPECT_EQ(tc->hw.reserved_buy, 20);
    LLTS_EXPECT_EQ(tc->hw_headroom(Side::BUY), 10);  // software sees the partition
    LLTS_EXPECT_TRUE(core::is_hw_clord(p.base_clord));

    // RULE_FIRED: the order joins the OMS, its qty moves to pending, the one-shot remainder frees.
    protocol::HwAuditEvent fire{};
    fire.trigger_rule_id = hal::audit_rule_key(1, 0);
    fire.client_order_id = p.base_clord;
    fire.price_ticks = 100;
    fire.qty = 5;
    fire.instrument_id = 1;
    fire.audit_code = static_cast<uint8_t>(protocol::HwAuditCode::RULE_FIRED);
    tc->hw_audit(fire);
    LLTS_REQUIRE(tc->eng.order(p.base_clord) != nullptr);
    LLTS_EXPECT_EQ(tc->eng.account_pending_buy(1), 5);
    LLTS_EXPECT_EQ(tc->hw.reserved_buy, 0);
    LLTS_EXPECT_EQ(tc->hw.fired_orders, 1U);
    LLTS_EXPECT_EQ(tc->hw_headroom(Side::BUY), 25);

    // A second instance, frozen by an empty-bank flip: its quota stays reserved until the
    // BANK_COMMIT of that flip is drained.
    p.version = 2;
    p.bank = 0;
    p.base_clord = exec::OrderIdCodec::encode(1, 0, core::kHwGatewayId, 2ULL << 12);
    LLTS_REQUIRE(tc->hw_publish(p));
    core::HwPublish empty{};
    empty.version = 3;
    empty.bank = 1;
    LLTS_REQUIRE(tc->hw_publish(empty));
    LLTS_EXPECT_EQ(tc->hw.reserved_buy, 20);
    LLTS_EXPECT_FALSE(tc->hw.any_live());
    protocol::HwAuditEvent commit{};
    commit.audit_code = static_cast<uint8_t>(protocol::HwAuditCode::BANK_COMMIT);
    commit.trigger_rule_id = hal::audit_rule_key(2, hal::kHalBankCommitRule);
    tc->hw_audit(commit);  // the commit of version 2 does not cover the freeze at version 3
    LLTS_EXPECT_EQ(tc->hw.reserved_buy, 20);
    commit.trigger_rule_id = hal::audit_rule_key(3, hal::kHalBankCommitRule);
    tc->hw_audit(commit);
    LLTS_EXPECT_EQ(tc->hw.reserved_buy, 0);
    LLTS_EXPECT_FALSE(tc->hw.any_used());

    // The ledger is part of the snapshot.
    capture::ByteWriter w;
    LLTS_REQUIRE(tc->save_state(w));
    auto back = std::make_unique<TC>(cfg);
    capture::ByteReader r{w.b.data(), w.b.size()};
    LLTS_REQUIRE(back->load_state(r));
    LLTS_EXPECT_EQ(back->hw.publishes, 3U);
    LLTS_EXPECT_EQ(back->hw.bank_version, 3U);
}

// The position is also kept per venue, and an accepted difference to a venue is a recorded parameter:
// it is in the state and in the snapshot, and record 0 ends it.
LLTS_TEST(accepted_position_difference_is_part_of_the_state) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    using TC = core::TradingCore<core::NodeCoreTraits>;
    auto tc = std::make_unique<TC>(cfg);
    tc->eng.set_trading_armed(true);
    RecSink s;
    drive(*tc, s, 100, 1);
    const unsigned v = tc->eng.order(100)->venue;
    LLTS_EXPECT_EQ(tc->eng.venue_position(v, 1), 3);
    LLTS_EXPECT_EQ(tc->eng.venue_position(1U - v, 1), 0);
    tc->report(rep(100, ExecType::CANCELED), s);
    tc->report(rep(100, ExecType::PARTIAL_FILL, 100, 2, 5, 2), s);  // late, the order is closed
    LLTS_EXPECT_EQ(tc->eng.venue_position(v, 1), 5);
    LLTS_EXPECT_EQ(tc->eng.account_position(1), 5);

    const auto accept = [&](uint32_t target, int64_t diff, uint64_t record) {
        protocol::ControlCommand c{};
        c.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::UPDATE_PARAM);
        c.header.ts_ns = 77;
        c.target_id = target;
        c.value_ticks = diff;
        c.param0 = record;
        tc->control(c, s);
    };
    const auto none = tc->state().crc;
    accept(core::accepted_diff_target(1, 1), -17, 2);
    LLTS_EXPECT_EQ(tc->accepted_diff[1][1].diff, -17);
    LLTS_EXPECT_EQ(tc->accepted_diff[1][1].record, 2ULL);
    LLTS_EXPECT_EQ(tc->accepted_diff[1][1].ts_ns, 77ULL);
    LLTS_EXPECT_EQ(tc->accepted_diff[0][1].record, 0ULL);
    LLTS_EXPECT_TRUE(tc->state().crc != none);
    LLTS_EXPECT_EQ(tc->eng.account_position(1), 5);
    accept(core::accepted_diff_target(200, 1), 1, 1);  // out of range: nothing
    accept(core::accepted_diff_target(0, 60'000), 1, 1);

    capture::ByteWriter w;
    LLTS_REQUIRE(tc->save_state(w));
    auto back = std::make_unique<TC>(cfg);
    capture::ByteReader r{w.b.data(), w.b.size()};
    LLTS_REQUIRE(back->load_state(r));
    LLTS_EXPECT_EQ(back->accepted_diff[1][1].diff, -17);
    LLTS_EXPECT_EQ(back->eng.venue_position(v, 1), 5);
    LLTS_EXPECT_TRUE(back->state().crc == tc->state().crc);
    accept(core::accepted_diff_target(1, 1), 0, 0);
    LLTS_EXPECT_TRUE(tc->state().crc == none);
}

LLTS_TEST(position_difference_counts_once_it_has_settled) {
    sup::PositionTrack t;
    constexpr uint64_t k = sup::PositionTrack::kSettleNs;
    LLTS_EXPECT_FALSE(t.settled());
    t.cut(1, 5, 1'000);
    t.cut(1, 5, 1'000 + k - 1);
    LLTS_EXPECT_FALSE(t.settled());
    t.cut(1, 5, 1'000 + k);
    LLTS_EXPECT_TRUE(t.settled());
    t.cut(1, 6, 2'000 + k);  // a fill on its way
    LLTS_EXPECT_FALSE(t.settled());
    t.cut(1, 5, 3'000 + k);
    LLTS_EXPECT_FALSE(t.settled());
    t.cut(1, 5, 3'000 + 2 * k);
    LLTS_EXPECT_TRUE(t.settled());
    t.cut(2, 5, 4'000 + 2 * k);  // another trade record of the venue
    LLTS_EXPECT_FALSE(t.settled());
    t.cut(2, 5, 4'000 + 3 * k);
    LLTS_EXPECT_TRUE(t.settled());
    t.interrupt();
    LLTS_EXPECT_FALSE(t.settled());
    t.cut(2, 5, 5'000 + 9 * k);
    LLTS_EXPECT_FALSE(t.settled());
}

// An order ord-gw refused because it was too old (FLAG_STALE on the report) never reached the
// venue, so it is not one of the venue's consecutive rejects - and does not end a run of them.
LLTS_TEST(orders_refused_as_too_old_do_not_trip_the_reject_breaker) {
    core::TradingCoreConfig cfg{};
    cfg.strategy_slots = 4;
    cfg.rings = 2;
    cfg.strategy_limits = loose_limits();
    cfg.ack_timeout_ns = 0;
    cfg.max_consecutive_rejects = 3;
    auto tc = std::make_unique<core::TradingCore<core::NodeCoreTraits>>(cfg);
    tc->eng.set_trading_armed(true);
    RecSink s;
    uint64_t id = 100;
    const auto refused = [&](uint16_t flags) {
        ++id;
        tc->intent(core::CoreInput{intent(protocol::OrderAction::NEW, id, 0, Side::BUY, 100, 1, 0), 1U, 0, 1U}, id, s);
        auto r = rep(id, ExecType::REJECTED);
        r.reject_reason = static_cast<uint8_t>(RejectReason::RISK_LIMIT);
        r.header.flags = flags;
        tc->report(r, s);
        LLTS_EXPECT_TRUE(tc->eng.order(id) == nullptr || tc->eng.open_orders(0) == 0U);  // closed either way
    };
    refused(protocol::FLAG_NONE);
    refused(protocol::FLAG_NONE);
    for (int i = 0; i < 10; ++i) {
        refused(protocol::FLAG_STALE);
    }
    LLTS_EXPECT_EQ(tc->reject_breaker_trips, 0U);
    LLTS_EXPECT_FALSE(tc->eng.strategy_killed(0));
    refused(protocol::FLAG_NONE);  // the venue's third in a row
    LLTS_EXPECT_EQ(tc->reject_breaker_trips, 1U);
    LLTS_EXPECT_TRUE(tc->eng.strategy_killed(0));
}

LLTS_TEST_MAIN()
