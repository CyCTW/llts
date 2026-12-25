// R2-5: pluggable llts_node strategies.
//   * StrategyHost translation contract (intents, reports, emulated replace, MARKET protection,
//     local refusals) on a scripted strategy;
//   * node lockstep (md-gw Market + StrategyHost + core Decisions + ord-gw OUCH adapter) gives
//     the same fills as the zero-latency closed-loop backtest for the example strategies;
//   * a real llts_node runs registry strategies in both slots; journal replay verifies the run.

#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "apps/llts_node_strategies.hpp"
#include "examples/strategies/depth_imbalance_taker.hpp"
#include "examples/strategies/ema_momentum_taker.hpp"
#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/twap_slicer.hpp"
#include "llts/backtest/node_lockstep.hpp"
#include "llts/backtest/scenarios.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/strategy/imbalance_taker.hpp"
#include "llts/strategy/strategy_host.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"
#include "tests/stop_node.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

// Emits whatever the test queued, records every callback.
struct Scripted {
    strategy::DecisionBatch next{};
    std::vector<exec::OuchOutboundDecoded> reports;
    std::vector<protocol::RejectReason> refused;
    std::vector<uint64_t> submitted;
    int64_t last_px{0};
    int64_t seen_pos{0};
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t pos, uint64_t, strategy::DecisionBatch& out) noexcept {
        seen_pos = pos;
        out = next;
        next = {};
    }
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept { reports.push_back(r); }
    void on_order_submitted(protocol::Side, uint64_t id, int64_t px, uint32_t) noexcept {
        submitted.push_back(id);
        last_px = px;
    }
    void on_decision_rejected(const strategy::StrategyDecision&, protocol::RejectReason why) noexcept {
        refused.push_back(why);
    }
};
static_assert(strategy::StrategyConcept<Scripted>);

struct VecSink {
    std::vector<protocol::OrderIntent> out;
    bool full{false};
    bool push(const protocol::OrderIntent& in) {
        if (full) {
            return false;
        }
        out.push_back(in);
        return true;
    }
};

protocol::MarketBook5Snapshot snap(uint64_t seq, int64_t bid, int64_t ask, uint8_t levels = 3) {
    protocol::MarketBook5Snapshot s{};
    s.header = protocol::make_header<protocol::MarketBook5Snapshot>(seq, 1'000 + seq, 0, protocol::FLAG_END_OF_PACKET);
    s.instrument_id = 1;
    s.bid_levels = levels;
    s.ask_levels = levels;
    for (uint8_t i = 0; i < levels; ++i) {
        s.bids[i] = {bid - i, 10};
        s.asks[i] = {ask + i, 10};
    }
    return s;
}

protocol::ExecutionReport report(uint64_t clord, protocol::ExecType et, int64_t px = 0, int32_t last = 0,
                                 int32_t leaves = 0, protocol::RejectReason why = protocol::RejectReason::NONE) {
    auto r = exec::make_exec_report(clord, et == protocol::ExecType::FILL || et == protocol::ExecType::PARTIAL_FILL
                                               ? clord * 7
                                               : 0,
                                    et, protocol::OrderStatus::NONE, px, last, leaves, 1, 0, 5'000, 0);
    r.reject_reason = static_cast<uint8_t>(why);
    return r;
}

using Kind = strategy::QuoteActionKind;

}  // namespace

LLTS_TEST(node_host_new_report_translation_and_position) {
    Scripted s;
    strategy::StrategyHost<Scripted> host(s, strategy::HostConfig{.instrument_id = 1, .strategy_id = 1}, {1, 1, 1, 1});
    exec::OrderIdGenerator ref(1, 1, 1, 1);
    VecSink sink;
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 5});
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::SELL, .price_ticks = 103, .qty = 4,
                 .tif = exec::OuchTif::POST_ONLY});
    LLTS_EXPECT_EQ(host.on_snapshot(snap(7, 100, 102), sink), 2U);
    LLTS_REQUIRE(sink.out.size() == 2U);
    const uint64_t buy = ref.next();
    const uint64_t sell = ref.next();
    const auto& in = sink.out[0];
    LLTS_EXPECT_EQ(in.client_order_id, buy);
    LLTS_EXPECT_EQ(in.action, static_cast<uint8_t>(protocol::OrderAction::NEW));
    LLTS_EXPECT_EQ(in.tif, static_cast<uint8_t>(exec::OuchTif::DAY));  // kDefaultTif -> HostConfig::default_tif
    LLTS_EXPECT_EQ(in.strategy_id, 1U);
    LLTS_EXPECT_EQ(in.instrument_id, 1U);
    LLTS_EXPECT_EQ(in.header.seq, 7U);  // trigger publication: T2T is measured from it
    LLTS_EXPECT_EQ(in.header.ts_ns, 1'007U);
    LLTS_EXPECT_EQ(sink.out[1].tif, static_cast<uint8_t>(exec::OuchTif::POST_ONLY));
    LLTS_REQUIRE(s.submitted.size() == 2U);
    LLTS_EXPECT_EQ(s.submitted[1], sell);

    host.on_report(report(buy, protocol::ExecType::NEW_ACK, 100, 0, 5), sink);
    LLTS_REQUIRE(s.reports.size() == 1U);
    LLTS_EXPECT_TRUE(s.reports[0].type == exec::OuchOutboundType::ACCEPTED);
    LLTS_EXPECT_TRUE(s.reports[0].accepted.side == protocol::Side::BUY);
    LLTS_EXPECT_EQ(s.reports[0].accepted.price_ticks, 100);
    host.on_report(report(buy, protocol::ExecType::PARTIAL_FILL, 100, 2, 3), sink);
    host.on_report(report(sell, protocol::ExecType::FILL, 103, 4, 0), sink);
    LLTS_EXPECT_EQ(host.net_position(), -2);
    LLTS_EXPECT_EQ(host.live_orders(), 1U);
    LLTS_REQUIRE(s.reports.size() == 3U);
    LLTS_EXPECT_TRUE(s.reports[1].type == exec::OuchOutboundType::EXECUTED);
    LLTS_EXPECT_EQ(s.reports[1].executed.exec_qty, 2U);
    LLTS_EXPECT_EQ(s.reports[1].executed.leaves_qty, 3U);
    (void)host.on_snapshot(snap(8, 100, 102), sink);
    LLTS_EXPECT_EQ(s.seen_pos, -2);  // net_pos passed to the strategy = signed fills, as in the pipeline

    // the core refuses a NEW (risk): REJECTED 'O', the order is gone
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 99, .qty = 1});
    (void)host.on_snapshot(snap(9, 100, 102), sink);
    const uint64_t refused = ref.next();
    host.on_report(report(refused, protocol::ExecType::REJECTED, 0, 0, 0, protocol::RejectReason::RISK_LIMIT), sink);
    LLTS_EXPECT_TRUE(s.reports.back().type == exec::OuchOutboundType::REJECTED);
    LLTS_EXPECT_TRUE(s.reports.back().rejected.reason == protocol::RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(s.reports.back().rejected.orig_msg_type, static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER));
    LLTS_EXPECT_EQ(host.live_orders(), 1U);
    // no route (core reason NONE) is reported as NO_ROUTE
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 99, .qty = 1,
                 .tif = exec::OuchTif::IOC});
    (void)host.on_snapshot(snap(10, 100, 102), sink);
    host.on_report(report(ref.next(), protocol::ExecType::REJECTED), sink);
    LLTS_EXPECT_TRUE(s.reports.back().rejected.reason == protocol::RejectReason::NO_ROUTE);
    LLTS_EXPECT_EQ(host.stats().untracked_reports, 0U);
}

LLTS_TEST(node_host_native_replace) {
    Scripted s;
    strategy::StrategyHost<Scripted> host(s, strategy::HostConfig{.instrument_id = 1, .strategy_id = 0}, {1, 0, 0, 1});
    exec::OrderIdGenerator ref(1, 0, 0, 1);
    VecSink sink;
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 5});
    (void)host.on_snapshot(snap(1, 100, 102), sink);
    const uint64_t a = ref.next();
    host.on_report(report(a, protocol::ExecType::NEW_ACK, 100, 0, 5), sink);

    // REPLACE -> one REPLACE intent (orig a -> new b); a second change while in flight is THROTTLED
    s.next.push({.action = Kind::REPLACE_ORDER, .orig_clord_id = a, .price_ticks = 101, .qty = 6});
    s.next.push({.action = Kind::REPLACE_ORDER, .orig_clord_id = a, .price_ticks = 99, .qty = 6});
    (void)host.on_snapshot(snap(2, 101, 103), sink);
    const uint64_t b = ref.next();
    (void)ref.next();  // the THROTTLED replace consumed an id too, as in TradingPipeline
    LLTS_REQUIRE(sink.out.size() == 2U);
    LLTS_EXPECT_EQ(sink.out[1].action, static_cast<uint8_t>(protocol::OrderAction::REPLACE));
    LLTS_EXPECT_EQ(sink.out[1].orig_client_order_id, a);
    LLTS_EXPECT_EQ(sink.out[1].client_order_id, b);
    LLTS_EXPECT_EQ(sink.out[1].price_ticks, 101);
    LLTS_EXPECT_EQ(sink.out[1].qty, 6);
    LLTS_EXPECT_EQ(sink.out[1].side, static_cast<uint8_t>(protocol::Side::BUY));
    LLTS_REQUIRE(s.refused.size() == 1U);
    LLTS_EXPECT_TRUE(s.refused[0] == protocol::RejectReason::THROTTLED);

    // REPLACED (keyed by the original, exec_id = successor) -> OuchReplaced a -> b
    const std::size_t before = s.reports.size();
    auto rep = report(a, protocol::ExecType::REPLACED, 101, 6, 6);
    rep.exec_id = b;
    host.on_report(rep, sink);
    LLTS_EXPECT_EQ(sink.out.size(), 2U);  // nothing new is sent
    LLTS_REQUIRE(s.reports.size() == before + 1U);
    LLTS_EXPECT_TRUE(s.reports.back().type == exec::OuchOutboundType::REPLACED);
    LLTS_EXPECT_EQ(s.reports.back().replaced.orig_client_order_id, a);
    LLTS_EXPECT_EQ(s.reports.back().replaced.new_client_order_id, b);
    LLTS_EXPECT_EQ(s.reports.back().replaced.leaves_qty, 6U);
    LLTS_EXPECT_EQ(host.stats().replaces_sent, 1U);
    LLTS_EXPECT_EQ(host.stats().replaces_done, 1U);
    LLTS_EXPECT_EQ(host.live_orders(), 1U);

    // a refused replace (CANCEL_REJECTED on the original, exec_id = successor): REJECTED 'U', the
    // order keeps working
    s.next.push({.action = Kind::REPLACE_ORDER, .orig_clord_id = b, .price_ticks = 105, .qty = 6});
    (void)host.on_snapshot(snap(3, 101, 103), sink);
    auto no = report(b, protocol::ExecType::CANCEL_REJECTED, 0, 0, 0, protocol::RejectReason::RISK_LIMIT);
    no.exec_id = ref.next();
    host.on_report(no, sink);
    LLTS_EXPECT_TRUE(s.reports.back().type == exec::OuchOutboundType::REJECTED);
    LLTS_EXPECT_EQ(s.reports.back().rejected.orig_msg_type, static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER));
    LLTS_EXPECT_TRUE(s.reports.back().rejected.reason == protocol::RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(host.stats().replaces_refused, 1U);
    LLTS_EXPECT_EQ(host.live_orders(), 1U);
    const std::size_t before2 = s.reports.size();

    // REPLACE racing a complete fill: EXECUTED, then REJECTED 'U' (a refused native replace)
    s.next.push({.action = Kind::REPLACE_ORDER, .orig_clord_id = b, .price_ticks = 102, .qty = 6});
    (void)host.on_snapshot(snap(4, 102, 104), sink);
    (void)ref.next();
    host.on_report(report(b, protocol::ExecType::FILL, 101, 6, 0), sink);
    LLTS_REQUIRE(s.reports.size() == before2 + 2U);
    LLTS_EXPECT_TRUE(s.reports[before2].type == exec::OuchOutboundType::EXECUTED);
    LLTS_EXPECT_TRUE(s.reports[before2 + 1].type == exec::OuchOutboundType::REJECTED);
    LLTS_EXPECT_EQ(s.reports[before2 + 1].rejected.orig_msg_type,
                   static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER));
    LLTS_EXPECT_EQ(host.net_position(), 6);
    LLTS_EXPECT_EQ(host.live_orders(), 0U);
    // the venue's refusal of the now pointless cancel is swallowed
    host.on_report(report(b, protocol::ExecType::CANCEL_REJECTED), sink);
    LLTS_EXPECT_EQ(s.reports.size(), before2 + 2U);

    // CANCEL of an unknown order: UNKNOWN_ORDER, nothing sent
    const std::size_t sent = sink.out.size();
    s.next.push({.action = Kind::CANCEL_ORDER, .orig_clord_id = 0xDEAD});
    (void)host.on_snapshot(snap(4, 102, 104), sink);
    LLTS_EXPECT_EQ(sink.out.size(), sent);
    LLTS_EXPECT_TRUE(s.refused.back() == protocol::RejectReason::UNKNOWN_ORDER);

    // a venue cancel reject for a live order: REJECTED 'X', the order keeps working
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::SELL, .price_ticks = 110, .qty = 1});
    (void)host.on_snapshot(snap(5, 102, 104), sink);
    const uint64_t c = ref.next();
    s.next.push({.action = Kind::CANCEL_ORDER, .orig_clord_id = c});
    (void)host.on_snapshot(snap(6, 102, 104), sink);
    host.on_report(report(c, protocol::ExecType::CANCEL_REJECTED), sink);
    LLTS_EXPECT_TRUE(s.reports.back().type == exec::OuchOutboundType::REJECTED);
    LLTS_EXPECT_EQ(s.reports.back().rejected.orig_msg_type, static_cast<uint8_t>(exec::OuchInboundType::CANCEL_ORDER));
    LLTS_EXPECT_EQ(host.live_orders(), 1U);
}

LLTS_TEST(node_host_market_protection_and_full_ring) {
    Scripted s;
    strategy::StrategyHost<Scripted> host(
        s, strategy::HostConfig{.instrument_id = 1, .strategy_id = 0, .market_protection_ticks = 2}, {1, 0, 0, 1});
    exec::OrderIdGenerator ref(1, 0, 0, 1);
    VecSink sink;
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 0, .qty = 3,
                 .order_type = exec::OuchOrderType::MARKET});
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::SELL, .price_ticks = 0, .qty = 3,
                 .tif = exec::OuchTif::FOK, .order_type = exec::OuchOrderType::MARKET});
    (void)host.on_snapshot(snap(1, 100, 102, 3), sink);
    LLTS_REQUIRE(sink.out.size() == 2U);
    LLTS_EXPECT_EQ(sink.out[0].price_ticks, 104 + 2);  // worst visible ask (102,103,104) + protection
    LLTS_EXPECT_EQ(sink.out[0].tif, static_cast<uint8_t>(exec::OuchTif::IOC));
    LLTS_EXPECT_EQ(sink.out[1].price_ticks, 98 - 2);
    LLTS_EXPECT_EQ(sink.out[1].tif, static_cast<uint8_t>(exec::OuchTif::FOK));
    LLTS_EXPECT_EQ(s.last_px, 101);  // on_order_submitted gets the BBO mid, like the pipeline's eval price
    (void)ref.next();
    (void)ref.next();

    // no opposite level: refused locally
    auto one_sided = snap(2, 100, 102, 3);
    one_sided.ask_levels = 0;
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .qty = 1,
                 .order_type = exec::OuchOrderType::MARKET});
    (void)host.on_snapshot(one_sided, sink);
    LLTS_EXPECT_TRUE(s.refused.back() == protocol::RejectReason::INVALID_PRICE);
    (void)ref.next();

    // intent ring full: THROTTLED, the id is still consumed
    sink.full = true;
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 1});
    (void)host.on_snapshot(snap(3, 100, 102), sink);
    LLTS_EXPECT_TRUE(s.refused.back() == protocol::RejectReason::THROTTLED);
    (void)ref.next();
    sink.full = false;
    s.next.push({.action = Kind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 1});
    (void)host.on_snapshot(snap(4, 100, 102), sink);
    LLTS_EXPECT_EQ(sink.out.back().client_order_id, ref.next());
    LLTS_EXPECT_EQ(host.stats().markets_converted, 2U);
    LLTS_EXPECT_EQ(host.stats().ring_full, 1U);
}

namespace {

bool same_fills(const std::vector<FillRecord>& a, const std::vector<FillRecord>& b) {
    if (a.size() != b.size()) {
        return false;
    }
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (a[i].ts_ns != b[i].ts_ns || a[i].clord_id != b[i].clord_id || a[i].price_ticks != b[i].price_ticks ||
            a[i].qty != b[i].qty || a[i].side != b[i].side || a[i].aggressive != b[i].aggressive) {
            return false;
        }
    }
    return true;
}

}  // namespace

// The backtested example strategies, unchanged, on the node code path: identical fills.
LLTS_TEST(node_lockstep_equals_closed_loop_backtest) {
    const auto rec = record_synthetic_market(phase6_recording(60'000, 0xD5'0001ULL));
    const auto pc = phase6_pipeline_config(1);
    NodeLockstepConfig nc{};
    nc.budget = pc.risk;  // R2-3: one risk::RiskLimits for the backtest pipeline and the node core
    auto check = [&](const char* name, const auto& proto, const core::PipelineConfig& p, const NodeLockstepConfig& n,
                     uint64_t min_fills) {
        const auto cl = run_closed_loop_reference(rec, p, proto);
        const auto nl = run_node_lockstep(rec, proto, n);
        LLTS_EXPECT_TRUE(same_fills(cl.fills, nl.fills));
        LLTS_EXPECT_EQ(nl.host_position, cl.digest.position);
        LLTS_EXPECT_EQ(nl.core_position, cl.digest.position);
        LLTS_EXPECT_EQ(nl.final_mid_x2, cl.final_mid_x2);
        LLTS_EXPECT_EQ(nl.host.untracked_reports, 0U);
        LLTS_EXPECT_GE(cl.fills.size(), min_fills);
        std::printf("  %-16s backtest fills=%zu pos=%lld | node fills=%zu pos=%lld (core %lld) market->limit=%llu\n",
                    name, cl.fills.size(), static_cast<long long>(cl.digest.position), nl.fills.size(),
                    static_cast<long long>(nl.host_position), static_cast<long long>(nl.core_position),
                    static_cast<unsigned long long>(nl.host.markets_converted));
    };
    check("ema_momentum", examples::EmaMomentumTaker{}, pc, nc, 100);
    check("depth_imbalance", examples::DepthImbalanceTaker{}, pc, nc, 100);
    check("twap", examples::TwapSlicer{}, pc, nc, 1);
    auto pci = phase6_pipeline_config(1, exec::OuchTif::IOC);
    auto nci = nc;
    nci.default_tif = exec::OuchTif::IOC;
    check("imbalance_taker", strategy::ImbalanceTaker{phase6_taker_config()}, pci, nci, 100);
}

// R2-3: one risk::RiskLimits object, tight enough that every class of check fires, given to the
// backtest pipeline and to the node core: the core refuses exactly what the backtest refused,
// so fills stay identical.
LLTS_TEST(node_lockstep_tight_shared_limits_identical) {
    const auto rec = record_synthetic_market(phase6_recording(60'000, 0xD5'0001ULL));
    auto pc = phase6_pipeline_config(1);
    pc.risk = risk::RiskLimits{.max_long_pos = 20,
                               .max_short_pos = 20,
                               .max_order_qty = 10,
                               .max_notional_ticks = 1'000'000'000LL,
                               .price_collar_bps = 300,
                               .max_open_orders = 2,
                               .max_msgs_per_sec = 200,
                               .burst = 2,
                               .max_loss_ticks = 0,
                               .self_trade_prevention = true,
                               .trading_armed = true,
                               .kill_flag = false};
    NodeLockstepConfig nc{};
    nc.budget = pc.risk;
    auto check = [&](const char* name, const auto& proto) {
        const auto cl = run_closed_loop_reference(rec, pc, proto);
        const auto nl = run_node_lockstep(rec, proto, nc);
        LLTS_EXPECT_TRUE(same_fills(cl.fills, nl.fills));
        LLTS_EXPECT_EQ(nl.core_position, cl.digest.position);
        LLTS_EXPECT_EQ(nl.host_position, cl.digest.position);
        LLTS_EXPECT_GT(nl.core_rejects, 0U);
        LLTS_EXPECT_LE(cl.digest.position < 0 ? -cl.digest.position : cl.digest.position, 20);
        LLTS_EXPECT_GT(cl.fills.size(), 0U);
        std::printf("  %-16s tight limits: backtest fills=%zu pos=%lld | node fills=%zu pos=%lld core rejects=%llu\n",
                    name, cl.fills.size(), static_cast<long long>(cl.digest.position), nl.fills.size(),
                    static_cast<long long>(nl.core_position), static_cast<unsigned long long>(nl.core_rejects));
    };
    check("ema_momentum", examples::EmaMomentumTaker{});
    check("depth_imbalance", examples::DepthImbalanceTaker{});
    check("twap", examples::TwapSlicer{});
}

// Replace-heavy market making (Group C): the backtest and the node run the same native replace
// path (StrategyHost -> TradingCore -> OUCH 'U'), so the fill logs must now be identical too.
LLTS_TEST(node_lockstep_replace_strategy_identical) {
    const auto rec = record_synthetic_market(phase6_recording(40'000, 0xD5'0007ULL));
    const auto pc = phase6_pipeline_config(1);
    NodeLockstepConfig nc{};
    nc.budget = pc.risk;
    const auto cl = run_closed_loop_reference(rec, pc, examples::JoinTouchMarketMaker{});
    const auto nl = run_node_lockstep(rec, examples::JoinTouchMarketMaker{}, nc);
    int64_t fill_pos = 0;
    for (const auto& f : nl.fills) {
        fill_pos += f.side == protocol::Side::BUY ? f.qty : -static_cast<int64_t>(f.qty);
    }
    LLTS_EXPECT_GT(nl.host.replaces_done, 100U);
    LLTS_EXPECT_TRUE(same_fills(cl.fills, nl.fills));
    LLTS_EXPECT_EQ(nl.core_position, cl.digest.position);
    LLTS_EXPECT_EQ(nl.host_position, fill_pos);
    LLTS_EXPECT_EQ(nl.core_position, fill_pos);
    LLTS_EXPECT_EQ(nl.host.untracked_reports, 0U);
    LLTS_EXPECT_EQ(nl.strategy.orders().untracked_reports(), 0U);
    LLTS_EXPECT_LE(nl.strategy.orders().size(), 2U);
    LLTS_EXPECT_LE(fill_pos < 0 ? -fill_pos : fill_pos, 60 + 10);  // the strategy's hard cap still holds
    std::printf("  join_touch_mm    backtest fills=%zu pos=%lld | node fills=%zu pos=%lld replaces=%llu\n",
                cl.fills.size(), static_cast<long long>(cl.digest.position), nl.fills.size(),
                static_cast<long long>(nl.host_position), static_cast<unsigned long long>(nl.host.replaces_done));
}

LLTS_TEST(node_registry_is_compile_time_and_lists_examples) {
    constexpr auto& reg = node_registry::kNodeStrategies;
    static_assert(sup::find_strategy(reg, "demo") != nullptr && sup::find_strategy(reg, "demo")->main == nullptr);
    static_assert(sup::find_strategy(reg, "join_touch_mm") != nullptr);
    static_assert(sup::find_strategy(reg, "no_such_strategy") == nullptr);
    for (const auto& e : reg) {
        LLTS_EXPECT_LT(e.name.size(), sup::kStrategyNameLen);
        for (const auto& o : reg) {
            LLTS_EXPECT_TRUE(&o == &e || o.name != e.name);
        }
    }
    // an unknown name is refused before anything starts
    const pid_t pid = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--strategy", "0=no_such_strategy"});
    LLTS_REQUIRE(pid > 0);
    LLTS_EXPECT_EQ(test::wait_exit(pid), 1);
}

// Two registry strategies on the real multi-process node, then an offline replay of the capture.
LLTS_TEST(node_runs_registry_strategies_end_to_end) {
    const std::string dir = test::run_dir("node-strat");
    sup::ShmNames names;
    names.set(static_cast<uint32_t>(::getpid()) ^ 0x5E0000U);
    const pid_t pid =
        test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--run-dir", dir, "--tag", names.tag, "--duration-ms", "60000",
                                         "--strategy", "0=join_touch_mm", "--strategy", "1=depth_imbalance"});
    LLTS_REQUIRE(pid > 0);
    test::StopNode node(pid, names.tag);
    using namespace std::chrono_literals;
    auto wait_until = [](auto pred) {
        const auto deadline = std::chrono::steady_clock::now() + 45s;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    };
    char name[32];
    names.make(name, sizeof(name), sup::kShmControl);
    ipc::ShmRegion ctl;
    const bool attached = wait_until([&] {
        if (!ctl.valid() && !ctl.attach(name, sizeof(sup::NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    });
    LLTS_EXPECT_TRUE(attached);
    if (attached) {
        auto* nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        LLTS_EXPECT_EQ(std::string(nc->strategy_name[0]), std::string("join_touch_mm"));
        LLTS_EXPECT_EQ(std::string(nc->strategy_name[1]), std::string("depth_imbalance"));
        // both hosted strategies trade through the core (risk / STP / SOR) and get reports back
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->core_strategy_accepted[0].load() >= 50 && nc->core_strategy_accepted[1].load() >= 5 &&
                   nc->procs[sup::kSlotStrategy0].stat[sup::stat::kStratReports].load() > 0 &&
                   nc->procs[sup::kSlotStrategy0 + 1].stat[sup::stat::kStratReports].load() > 0;
        }));
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() == 0 && nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        }));
        LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0U);
        LLTS_EXPECT_EQ(nc->crashes_handled.load(), 0U);
        // ARC-04: the hosted strategies run under the armed hot-path AllocationGuard too.
        for (std::size_t s = sup::kSlotStrategy0; s < sup::kSlotStrategy0 + sup::kNumStrategies; ++s) {
            LLTS_EXPECT_EQ(nc->procs[s].alloc_guard_armed.load(std::memory_order_acquire), 1U);
            LLTS_EXPECT_EQ(nc->procs[s].hot_allocs.load(std::memory_order_relaxed), 0ULL);
        }
        nc->shutdown.store(1);
    }
    LLTS_EXPECT_EQ(node.wait(), 0);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
    std::filesystem::remove_all(dir);
}

// ord-gw loses REPLACED reports: the originals time out and the venue only lists their successors.
namespace {

// ord-gw `venue` dies after it sent a message of `action` and before the intent left the ring, while the
// venue has not answered: the restarted gateway reads the intent again. Nothing may be left working at
// the venue that the core does not manage.
void gateway_reads_an_intent_again(protocol::OrderAction action, unsigned venue, bool limited = false) {
    const std::string dir = test::run_dir("node-strat");
    sup::ShmNames names;
    names.set(static_cast<uint32_t>(::getpid()) ^ 0x5E0000U);
    // On a busy sanitizer runner the default limits leave hardly any order to send. With this age limit the
    // only reason to refuse what is read again is that the restarted session is not reconciled yet.
    std::vector<std::string> args{"supervisor", "--run-dir", dir, "--tag", names.tag, "--duration-ms", "60000",
                                  "--strategy", "0=join_touch_mm", "--strategy-leash-ms", "5000",
                                  "--max-order-age-us", "2000000"};
    if (limited) {
        args.insert(args.end(), {"--venue-rate", "300"});
    }
    const pid_t pid = test::spawn_exe(LLTS_NODE_PATH, args);
    LLTS_REQUIRE(pid > 0);
    test::StopNode node(pid, names.tag);
    using namespace std::chrono_literals;
    auto wait_until = [](auto pred) {
        const auto deadline = std::chrono::steady_clock::now() + 45s;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    };
    char name[32];
    names.make(name, sizeof(name), sup::kShmControl);
    ipc::ShmRegion ctl;
    const bool attached = wait_until([&] {
        if (!ctl.valid() && !ctl.attach(name, sizeof(sup::NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    });
    LLTS_EXPECT_TRUE(attached);
    if (attached) {
        auto* nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        LLTS_EXPECT_TRUE(wait_until([&] { return nc->core_strategy_accepted[0].load() >= 50; }));
        const uint64_t runs0 = nc->core_recon_runs.load();
        nc->fault_gw_crash_before_consume[venue].store(1U << static_cast<unsigned>(action));
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->fault_gw_crash_before_consume[venue].load() == 0 && nc->core_recon_runs.load() > runs0 &&
                   nc->core_unknown_orders.load() == 0;
        }));
        const uint64_t more = nc->core_strategy_accepted[0].load() + 50;
        LLTS_EXPECT_TRUE(wait_until([&] { return nc->core_strategy_accepted[0].load() >= more; }));
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() == 0 && nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        }));
        const auto u = [](const std::atomic<uint64_t>& a) { return static_cast<unsigned long long>(a.load()); };
        const auto& core = nc->procs[sup::kSlotCore].stat;
        const auto& duplicates = nc->procs[sup::kSlotOrdGw0 + venue].stat[sup::stat::kGwDupRejected];
        if (action == protocol::OrderAction::NEW) {
            // The gateway publishes this every 10 ms. Then a few times more: a second one must show as well.
            LLTS_EXPECT_TRUE(wait_until([&] { return duplicates.load() >= 1; }));
            std::this_thread::sleep_for(50ms);
        }
        std::printf("  venue %u: position %lld, at the venues %lld, ghosts %llu, taken back %llu, late fills %llu, "
                    "read again: NEW %llu, REPLACE %llu\n",
                    venue, static_cast<long long>(nc->core_position.load()),
                    static_cast<long long>(nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load()),
                    u(core[sup::stat::kCoreReconGhosts]), u(nc->core_recon_taken_back), u(nc->core_late_fills),
                    u(duplicates), u(nc->gw_reread_replaces[venue]));
        LLTS_EXPECT_EQ(nc->gw_reread_replaces[venue].load(), action == protocol::OrderAction::REPLACE ? 1U : 0U);
        LLTS_EXPECT_TRUE(action != protocol::OrderAction::NEW || duplicates.load() == 1U);
        LLTS_EXPECT_EQ(core[sup::stat::kCoreReconGhosts].load(), 0U);
        LLTS_EXPECT_EQ(nc->core_recon_taken_back.load(), 0U);
        LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0U);
        nc->shutdown.store(1);
    }
    LLTS_EXPECT_EQ(node.wait(), 0);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
    std::filesystem::remove_all(dir);
}

}  // namespace

LLTS_TEST(node_reread_replace_ouch) { gateway_reads_an_intent_again(protocol::OrderAction::REPLACE, 0); }
LLTS_TEST(node_reread_replace_limited) { gateway_reads_an_intent_again(protocol::OrderAction::REPLACE, 0, true); }
LLTS_TEST(node_reread_replace_fix) { gateway_reads_an_intent_again(protocol::OrderAction::REPLACE, 1); }
LLTS_TEST(node_reread_new_ouch) { gateway_reads_an_intent_again(protocol::OrderAction::NEW, 0); }
LLTS_TEST(node_reread_new_fix) { gateway_reads_an_intent_again(protocol::OrderAction::NEW, 1); }
LLTS_TEST(node_reread_cancel_ouch) { gateway_reads_an_intent_again(protocol::OrderAction::CANCEL, 0); }
LLTS_TEST(node_reread_cancel_fix) { gateway_reads_an_intent_again(protocol::OrderAction::CANCEL, 1); }

LLTS_TEST(node_keeps_the_successor_of_a_replace_whose_report_was_lost) {
    const std::string dir = test::run_dir("node-strat");
    sup::ShmNames names;
    names.set(static_cast<uint32_t>(::getpid()) ^ 0x5D0000U);
    const pid_t pid =
        test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--run-dir", dir, "--tag", names.tag, "--duration-ms", "60000",
                                         "--strategy", "0=join_touch_mm", "--strategy-leash-ms", "5000",
                                         "--max-order-age-us", "2000000"});  // (as above: a busy sanitizer runner)
    LLTS_REQUIRE(pid > 0);
    test::StopNode node(pid, names.tag);
    using namespace std::chrono_literals;
    auto wait_until = [](auto pred) {
        const auto deadline = std::chrono::steady_clock::now() + 45s;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    };
    char name[32];
    names.make(name, sizeof(name), sup::kShmControl);
    ipc::ShmRegion ctl;
    const bool attached = wait_until([&] {
        if (!ctl.valid() && !ctl.attach(name, sizeof(sup::NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    });
    LLTS_EXPECT_TRUE(attached);
    if (attached) {
        auto* nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        // Armed first: a gateway that is still booting has no replace to lose.
        LLTS_EXPECT_TRUE(wait_until([&] { return nc->core_strategy_accepted[0].load() >= 50; }));
        const auto ghosts = [&] { return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconGhosts].load(); };
        const auto orphans = [&] { return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconOrphans].load(); };
        const uint64_t ghosts0 = ghosts(), orphans0 = orphans();
        const uint32_t runs0 = static_cast<uint32_t>(nc->core_recon_runs.load());
        nc->fault_gw_lost_replaced[0].store(4);
        nc->fault_gw_lost_replaced[1].store(4);
        // A successor that trades first completes its replace without the report. The others time out
        // (5 s) and are reconciled: reports are lost until that has happened. Not all of them need to be
        // used up, a strategy at its position limit may have orders at one venue only.
        LLTS_EXPECT_TRUE(wait_until([&] {
            if (nc->core_recon_runs.load() > runs0) {
                return nc->core_unknown_orders.load() == 0;
            }
            for (auto& left : nc->fault_gw_lost_replaced) {
                if (left.load() == 0) {
                    left.store(4);
                }
            }
            return false;
        }));
        std::printf("  reconciliations %llu, unknown %llu, reports still to lose %u and %u, live %llu\n",
                    static_cast<unsigned long long>(nc->core_recon_runs.load() - runs0),
                    static_cast<unsigned long long>(nc->core_unknown_orders.load()), nc->fault_gw_lost_replaced[0].load(),
                    nc->fault_gw_lost_replaced[1].load(),
                    static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load()));
        const uint64_t more = nc->core_strategy_accepted[0].load() + 50;
        LLTS_EXPECT_TRUE(wait_until([&] { return nc->core_strategy_accepted[0].load() >= more; }));
        LLTS_EXPECT_EQ(ghosts(), ghosts0);  // the originals were replaced, not lost
        LLTS_EXPECT_EQ(orphans(), orphans0);
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() == 0 && nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        }));
        LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0U);
        nc->shutdown.store(1);
    }
    LLTS_EXPECT_EQ(node.wait(), 0);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
    std::filesystem::remove_all(dir);
}

// Group C (RSK-08): a StrategyGroup in one strategy process. Both members trade as separate core
// strategy ids (process 0 -> ids 0 and 2), reports come back on the one fill ring, the node
// flattens on quiesce and the capture replays.
LLTS_TEST(node_runs_a_strategy_group_in_one_process) {
    const std::string dir = test::run_dir("node-group");
    sup::ShmNames names;
    names.set(static_cast<uint32_t>(::getpid()) ^ 0x6C0000U);
    const pid_t pid =
        test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--run-dir", dir, "--tag", names.tag, "--duration-ms", "60000",
                                         "--strategy", "0=momentum_pair", "--strategy", "1=join_touch_mm"});
    LLTS_REQUIRE(pid > 0);
    test::StopNode node(pid, names.tag);
    using namespace std::chrono_literals;
    auto wait_until = [](auto pred) {
        const auto deadline = std::chrono::steady_clock::now() + 45s;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    };
    char name[32];
    names.make(name, sizeof(name), sup::kShmControl);
    ipc::ShmRegion ctl;
    const bool attached = wait_until([&] {
        if (!ctl.valid() && !ctl.attach(name, sizeof(sup::NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    });
    LLTS_EXPECT_TRUE(attached);
    if (attached) {
        auto* nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        // member 0 (ema_momentum) = id 0, member 1 (depth_imbalance) = id 2, both in process 0
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->core_strategy_accepted[0].load() >= 5 && nc->core_strategy_accepted[2].load() >= 5 &&
                   nc->core_strategy_accepted[1].load() >= 5;
        }));
        LLTS_EXPECT_EQ(nc->core_strategy_accepted[3].load(), 0U);  // process 1 hosts a single strategy
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() == 0 && nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        }));
        // the account ledger is the sum of every strategy id's ledger
        int64_t sum = 0;
        for (std::size_t s = 0; s < sup::kCoreStrategySlots; ++s) {
            sum += nc->core_strategy_position[s].load();
        }
        LLTS_EXPECT_EQ(sum, nc->core_position.load());
        LLTS_EXPECT_EQ(nc->crashes_handled.load(), 0U);
        LLTS_EXPECT_EQ(nc->procs[sup::kSlotStrategy0].hot_allocs.load(std::memory_order_relaxed), 0ULL);
        nc->shutdown.store(1);
    }
    LLTS_EXPECT_EQ(node.wait(), 0);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
    std::filesystem::remove_all(dir);
}

// --strategy-rate on the real node: the core admits no more than that from each strategy, and the
// capture, which holds the setting, replays.
LLTS_TEST(node_limits_each_strategy_to_the_configured_rate) {
    constexpr uint64_t kRate = 100;
    constexpr uint64_t kBurst = 4;
    const std::string dir = test::run_dir("node-rate");
    sup::ShmNames names;
    names.set(static_cast<uint32_t>(::getpid()) ^ 0x7D0000U);
    const pid_t pid =
        test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--run-dir", dir, "--tag", names.tag, "--duration-ms", "60000",
                                         "--strategy-rate", "100:4", "--strategy", "0=join_touch_mm"});
    LLTS_REQUIRE(pid > 0);
    test::StopNode node(pid, names.tag);
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    auto wait_until = [](auto pred) {
        const auto deadline = Clock::now() + 45s;
        while (!pred()) {
            if (Clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    };
    char name[32];
    names.make(name, sizeof(name), sup::kShmControl);
    ipc::ShmRegion ctl;
    const bool attached = wait_until([&] {
        if (!ctl.valid() && !ctl.attach(name, sizeof(sup::NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    });
    LLTS_EXPECT_TRUE(attached);
    if (attached) {
        auto* nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED) &&
                   nc->core_strategy_accepted[0].load() >= 10;
        }));
        const uint64_t accepted = nc->core_strategy_accepted[0].load();
        const auto t0 = Clock::now();
        std::this_thread::sleep_for(2s);
        const uint64_t more = nc->core_strategy_accepted[0].load() - accepted;
        const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
        std::printf("  %llu accepted in %.2f s at %llu per second\n", static_cast<unsigned long long>(more), secs,
                    static_cast<unsigned long long>(kRate));
        LLTS_EXPECT_TRUE(more > 0);
        // the counter is published every few ms: some of it may be older than t0
        LLTS_EXPECT_TRUE(static_cast<double>(more) <= secs * static_cast<double>(kRate) * 1.1 + static_cast<double>(kBurst));
        LLTS_EXPECT_EQ(nc->crashes_handled.load(), 0U);
        nc->shutdown.store(1);
    }
    LLTS_EXPECT_EQ(node.wait(), 0);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
    std::filesystem::remove_all(dir);
}

LLTS_TEST_MAIN()
