// RD user validation: example strategies written only from the public docs, run through the
// backtester (L3 queue venue / full-visibility venue) and the Phase 1 closed loop, plus
// regression tests for every framework issue the exercise found (docs/rd-user-validation.md).

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include "examples/strategies/cross_venue_arb.hpp"
#include "examples/strategies/depth_imbalance_taker.hpp"
#include "examples/strategies/ema_momentum_taker.hpp"
#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/pairs_spread.hpp"
#include "examples/strategies/risk_guarded.hpp"
#include "examples/strategies/twap_slicer.hpp"
#include "llts/backtest/multi_leg.hpp"
#include "llts/backtest/socket_lockstep.hpp"
#include "llts/backtest/study.hpp"
#include "llts/exec/callback_transport.hpp"
#include "llts/strategy/own_order_tracker.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

// RSK-07: risk defaults to disarmed (fail-safe); these rigs arm trading explicitly.
core::PipelineConfig armed_pipeline() {
    core::PipelineConfig pc{};
    pc.risk.trading_armed = true;
    return pc;
}
exec::PreTradeRiskConfig armed_risk() {
    exec::PreTradeRiskConfig r{};
    r.trading_armed = true;
    return r;
}

std::string hex16(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return std::string(h, 16);
}

// ---------------------------------------------------------------- venue harness
struct ReportSink {
    std::vector<exec::OuchOutboundDecoded> reports;
    std::vector<FillRecord> fills;
    void emit_md(uint64_t, const uint8_t*, std::size_t) {}
    void emit_exec(uint64_t, const uint8_t* d, std::size_t n) { decode(d, n); }
    void on_fill(const FillRecord& f) { fills.push_back(f); }
    void on_mid(uint64_t, int64_t) {}
    void decode(const uint8_t* d, std::size_t n) {
        exec::OuchOutboundDecoded r{};
        if (n > exec::kSoupHeaderSize &&
            exec::OuchCodec::decode_outbound(d + exec::kSoupHeaderSize, n - exec::kSoupHeaderSize, r) ==
                exec::OuchDecodeStatus::OK) {
            reports.push_back(r);
        }
    }
    [[nodiscard]] int64_t filled(uint64_t clord) const {
        int64_t q = 0;
        for (const auto& r : reports) {
            if (r.type == exec::OuchOutboundType::EXECUTED && r.executed.client_order_id == clord) {
                q += r.executed.exec_qty;
            }
        }
        return q;
    }
    [[nodiscard]] std::size_t count(exec::OuchOutboundType t, uint64_t clord) const {
        std::size_t c = 0;
        for (const auto& r : reports) {
            if (r.type != t) {
                continue;
            }
            const uint64_t id = t == exec::OuchOutboundType::EXECUTED   ? r.executed.client_order_id
                                : t == exec::OuchOutboundType::CANCELED ? r.canceled.client_order_id
                                : t == exec::OuchOutboundType::REJECTED ? r.rejected.client_order_id
                                : t == exec::OuchOutboundType::REPLACED ? r.replaced.orig_client_order_id
                                                                        : r.accepted.client_order_id;
            c += id == clord ? 1U : 0U;
        }
        return c;
    }
};

std::vector<uint8_t> frame_enter(uint64_t clord, protocol::Side s, int64_t px, uint32_t q, exec::OuchTif tif,
                                 exec::StpMode stp = exec::StpMode::CANCEL_NEWEST,
                                 exec::OuchOrderType otype = exec::OuchOrderType::LIMIT) {
    uint8_t p[exec::kOuchEnterOrderSize];
    const std::size_t n = exec::OuchCodec::encode_enter(
        exec::OuchEnterOrder{.client_order_id = clord, .side = s, .qty = q, .instrument_id = 1, .price_ticks = px,
                             .tif = tif, .order_type = otype, .stp_mode = stp,
                             .strategy_id = 1, .firm_id = 1, .account_id = 1},
        p, sizeof(p));
    std::vector<uint8_t> f(exec::kSoupHeaderSize + n);
    (void)exec::OuchCodec::frame_inbound(p, n, f.data(), f.size());
    return f;
}

std::vector<uint8_t> frame_replace(uint64_t orig, uint64_t nid, int64_t px, uint32_t q, exec::OuchTif tif) {
    uint8_t p[exec::kOuchReplaceOrderSize];
    const std::size_t n = exec::OuchCodec::encode_replace(
        exec::OuchReplaceOrder{.orig_client_order_id = orig, .new_client_order_id = nid, .qty = q, .price_ticks = px,
                               .tif = tif, .instrument_id = 1},
        p, sizeof(p));
    std::vector<uint8_t> f(exec::kSoupHeaderSize + n);
    (void)exec::OuchCodec::frame_inbound(p, n, f.data(), f.size());
    return f;
}

// A one-datagram L3 market: bids 99 x 20, asks 101 x 20 (background orders).
MarketRecording tiny_market() {
    MarketRecording rec{};
    rec.instrument_id = 1;
    rec.min_px = 90;
    rec.max_px = 110;
    uint8_t pkt[512];
    static constexpr char kS[10] = {'R', 'D', 'V', 'A', 'L', 'I', 'D', '0', '0', '1'};
    md::MoldUdp64PacketBuilder b(pkt, sizeof(pkt), kS, 1);
    auto add = [&](uint64_t ref, protocol::Side s, int64_t px, uint32_t q) {
        uint8_t m[md::kItchAddOrderSize];
        const auto n = md::ItchEncoder::encode_add_order(
            md::ItchAddOrder{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref, .side = s,
                             .shares = q, .instrument_id = 1, .price_ticks = px},
            m, sizeof(m));
        (void)b.append_message(m, static_cast<uint16_t>(n));
    };
    add(1, protocol::Side::BUY, 99, 20);
    add(2, protocol::Side::SELL, 101, 20);
    const std::size_t n = b.finalize();
    rec.md.push_back(MdRecord{1000, 0, static_cast<uint16_t>(n), 2});
    rec.md_bytes.assign(pkt, pkt + n);
    rec.tape.push_back(FlowOp{.ts_ns = 1000});
    return rec;
}

// Same market on the Phase 1 ExchangeSimulator (FULL venue).
struct SimMarket {
    sim::ExchangeSimulator ex{1};
    ReportSink sink;
    SimMarket() {
        ex.set_sinks([](const uint8_t*, std::size_t) {}, [this](const uint8_t* d, std::size_t n) { sink.decode(d, n); });
        bg(1, protocol::Side::BUY, 99, 20);
        bg(2, protocol::Side::SELL, 101, 20);
    }
    void bg(uint64_t id, protocol::Side s, int64_t px, uint32_t q) {
        ex.submit_enter(exec::OuchEnterOrder{.client_order_id = id, .side = s, .qty = q, .instrument_id = 1,
                                             .price_ticks = px, .tif = exec::OuchTif::DAY,
                                             .order_type = exec::OuchOrderType::LIMIT, .stp_mode = exec::StpMode::NONE,
                                             .strategy_id = 0, .firm_id = sim::ExchangeSimulator::kBackgroundFirmId,
                                             .account_id = 9999},
                        1000, false);
    }
    void client(const std::vector<uint8_t>& f) { (void)ex.on_client_wire_bytes(f.data(), f.size(), 2000); }
};

struct QueueMarket {
    MarketRecording rec = tiny_market();
    QueueVenue v;
    ReportSink sink;
    QueueMarket() {
        v.reset(rec, QueueVenueConfig{});
        v.process_market_event(sink);
    }
    void client(const std::vector<uint8_t>& f) { v.process_client_frame(2000, f.data(), f.size(), sink); }
};

}  // namespace

// ============================================================== round 1: venue order-type parity

// FOK for 30 against 20 displayed must be killed with zero fills on BOTH venues.
LLTS_TEST(rd_r1_fok_is_all_or_none_on_both_venues) {
    QueueMarket q;
    q.client(frame_enter(10, protocol::Side::BUY, 101, 30, exec::OuchTif::FOK));
    SimMarket s;
    s.client(frame_enter(10, protocol::Side::BUY, 101, 30, exec::OuchTif::FOK));
    LLTS_EXPECT_EQ(s.sink.filled(10), 0);
    LLTS_EXPECT_EQ(q.sink.filled(10), 0);  // was 20: QueueVenue treated FOK as IOC
    LLTS_EXPECT_EQ(q.sink.count(exec::OuchOutboundType::CANCELED, 10), 1U);
    // A FOK that fits is filled completely on both.
    q.client(frame_enter(11, protocol::Side::BUY, 101, 20, exec::OuchTif::FOK));
    s.client(frame_enter(11, protocol::Side::BUY, 101, 20, exec::OuchTif::FOK));
    LLTS_EXPECT_EQ(q.sink.filled(11), 20);
    LLTS_EXPECT_EQ(s.sink.filled(11), 20);
}

// POST_ONLY that would take liquidity is rejected (enter) / refused (replace) with zero fills.
LLTS_TEST(rd_r1_post_only_never_takes_liquidity_on_both_venues) {
    QueueMarket q;
    SimMarket s;
    q.client(frame_enter(20, protocol::Side::BUY, 101, 5, exec::OuchTif::POST_ONLY));
    s.client(frame_enter(20, protocol::Side::BUY, 101, 5, exec::OuchTif::POST_ONLY));
    LLTS_EXPECT_EQ(s.sink.filled(20), 0);
    LLTS_EXPECT_EQ(q.sink.filled(20), 0);  // was 5 (aggressive fill)
    LLTS_EXPECT_EQ(q.sink.count(exec::OuchOutboundType::REJECTED, 20), 1U);
    // Rest a maker-only bid at 100, then try to replace it through the ask.
    q.client(frame_enter(21, protocol::Side::BUY, 100, 5, exec::OuchTif::POST_ONLY));
    s.client(frame_enter(21, protocol::Side::BUY, 100, 5, exec::OuchTif::POST_ONLY));
    q.client(frame_replace(21, 22, 101, 5, exec::OuchTif::POST_ONLY));
    s.client(frame_replace(21, 22, 101, 5, exec::OuchTif::POST_ONLY));
    LLTS_EXPECT_EQ(q.sink.filled(22), 0);
    LLTS_EXPECT_EQ(s.sink.filled(22), 0);  // was 5: ExchangeSimulator replace ignored POST_ONLY
    LLTS_EXPECT_EQ(q.sink.count(exec::OuchOutboundType::REJECTED, 21), 1U);
    LLTS_EXPECT_EQ(s.sink.count(exec::OuchOutboundType::REJECTED, 21), 1U);
    // The original order is still working and can be canceled.
    LLTS_EXPECT_EQ(s.ex.level_order_clord_ids(protocol::Side::BUY, 100).size(), 1U);
}

// A replace that crosses our own resting order must not self-trade on the FULL venue.
LLTS_TEST(rd_r1_crossing_replace_respects_stp_on_exchange_simulator) {
    SimMarket s;
    s.client(frame_enter(30, protocol::Side::SELL, 100, 5, exec::OuchTif::DAY));  // own ask 100 (in front)
    s.client(frame_enter(31, protocol::Side::BUY, 98, 5, exec::OuchTif::DAY));    // own bid 98
    s.client(frame_replace(31, 32, 100, 5, exec::OuchTif::DAY));                  // bid -> 100 crosses own ask
    LLTS_EXPECT_EQ(s.sink.filled(30), 0);  // was 5: self-trade through the replace path
    LLTS_EXPECT_EQ(s.sink.filled(32), 0);
    LLTS_EXPECT_EQ(s.sink.count(exec::OuchOutboundType::CANCELED, 32), 1U);  // STP cancel-newest
    LLTS_EXPECT_GE(s.ex.stp_triggers(), 1U);
    // Queue venue: same outcome.
    QueueMarket q;
    q.client(frame_enter(30, protocol::Side::SELL, 100, 5, exec::OuchTif::DAY));
    q.client(frame_enter(31, protocol::Side::BUY, 98, 5, exec::OuchTif::DAY));
    q.client(frame_replace(31, 32, 100, 5, exec::OuchTif::DAY));
    LLTS_EXPECT_EQ(q.sink.filled(30), 0);
    LLTS_EXPECT_EQ(q.sink.filled(32), 0);
}

// ============================================================== round 1: pipeline extension points

namespace {

// Emits a scripted batch on the next book update; records every hook call.
struct ScriptedStrategy {
    strategy::DecisionBatch next{};
    std::vector<std::pair<strategy::StrategyDecision, protocol::RejectReason>> rejected;
    std::vector<uint64_t> submitted;
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch& out) noexcept {
        out = next;
        next.count = 0;
    }
    // Core refusals (Group C: asynchronous, as OuchRejected) - (client order id, reason).
    std::vector<std::pair<uint64_t, protocol::RejectReason>> core_rejected;
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept {
        if (r.type == exec::OuchOutboundType::REJECTED) {
            core_rejected.emplace_back(r.rejected.client_order_id, r.rejected.reason);
        }
    }
    void on_order_submitted(protocol::Side, uint64_t id, int64_t, uint32_t) noexcept { submitted.push_back(id); }
    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
        rejected.emplace_back(d, why);
    }
};
static_assert(strategy::StrategyConcept<ScriptedStrategy>);
static_assert(strategy::HasDecisionRejectHook<ScriptedStrategy>);

struct PipeRig {
    common::SimulatedClock clock{1000};
    ScriptedStrategy strat{};
    BtTransport tr{};
    std::vector<std::vector<uint8_t>> out;
    MarketRecording rec = tiny_market();
    std::unique_ptr<BtPipeline<ScriptedStrategy>> pipe;
    explicit PipeRig(core::PipelineConfig pc = armed_pipeline()) {
        tr.bind([](void* c, const uint8_t* d, std::size_t n) {
            static_cast<std::vector<std::vector<uint8_t>>*>(c)->emplace_back(d, d + n);
        }, &out);
        pipe = std::make_unique<BtPipeline<ScriptedStrategy>>(clock, strat, tr, pc);
    }
    void tick() { (void)pipe->on_md_datagram(rec.data(rec.md[0]), rec.md[0].len); }
    [[nodiscard]] exec::OuchInboundDecoded frame(std::size_t i) const {
        exec::OuchInboundDecoded in{};
        (void)exec::OuchCodec::decode_inbound(out[i].data() + exec::kSoupHeaderSize,
                                              out[i].size() - exec::kSoupHeaderSize, in);
        return in;
    }
};

}  // namespace

// StrategyDecision::tif overrides PipelineConfig::default_tif per order (enter and replace);
// kDefaultTif keeps the configured default.
LLTS_TEST(rd_r1_per_order_tif_override) {
    core::PipelineConfig pc = armed_pipeline();
    pc.default_tif = exec::OuchTif::DAY;
    PipeRig r(pc);
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 101, .qty = 5, .tif = exec::OuchTif::IOC});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                       .price_ticks = 102, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.out.size() == 2U);
    LLTS_EXPECT_TRUE(r.frame(0).enter.tif == exec::OuchTif::IOC);
    LLTS_EXPECT_TRUE(r.frame(1).enter.tif == exec::OuchTif::DAY);  // template restored
    r.strat.next.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = protocol::Side::SELL,
                       .orig_clord_id = r.strat.submitted[1], .price_ticks = 103, .qty = 5,
                       .tif = exec::OuchTif::POST_ONLY});
    r.tick();
    LLTS_REQUIRE(r.out.size() == 3U);
    LLTS_EXPECT_TRUE(r.frame(2).type == exec::OuchInboundType::REPLACE_ORDER);
    LLTS_EXPECT_TRUE(r.frame(2).replace.tif == exec::OuchTif::POST_ONLY);
}

// Every decision that never reaches the wire is reported to the strategy: host-local refusals
// (change in flight, unknown order) synchronously through on_decision_rejected, core refusals
// (risk, kill switch) asynchronously as OuchRejected - the same contract as on llts_node.
LLTS_TEST(rd_r1_local_rejects_reach_the_strategy) {
    core::PipelineConfig pc = armed_pipeline();
    pc.risk.max_long_pos = 10;
    PipeRig r(pc);
    // 1) position limit: 11 > max_long 10 (core)
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 99, .qty = 11});
    // 2) accepted
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 98, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.submitted.size() == 2U);
    LLTS_REQUIRE(r.strat.core_rejected.size() == 1U);
    LLTS_EXPECT_EQ(r.strat.core_rejected[0].first, r.strat.submitted[0]);
    LLTS_EXPECT_TRUE(r.strat.core_rejected[0].second == protocol::RejectReason::RISK_LIMIT);
    LLTS_EXPECT_TRUE(r.strat.rejected.empty());
    const uint64_t id = r.strat.submitted[1];
    // 3) replace sent, 4) second change while the first is in flight -> THROTTLED (host, not sent)
    r.strat.next.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = protocol::Side::BUY,
                       .orig_clord_id = id, .price_ticks = 97, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .side = protocol::Side::BUY,
                       .orig_clord_id = id, .price_ticks = 0, .qty = 0});
    r.tick();
    LLTS_REQUIRE(r.strat.rejected.size() == 1U);
    LLTS_EXPECT_TRUE(r.strat.rejected[0].second == protocol::RejectReason::THROTTLED);
    LLTS_EXPECT_TRUE(r.strat.rejected[0].first.action == strategy::QuoteActionKind::CANCEL_ORDER);
    // 5) kill switch (core)
    (void)r.pipe->trip_kill_switch(false);
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                       .price_ticks = 105, .qty = 1});
    r.tick();
    LLTS_REQUIRE(r.strat.core_rejected.size() == 2U);
    LLTS_EXPECT_TRUE(r.strat.core_rejected[1].second == protocol::RejectReason::KILL_SWITCH);
    LLTS_EXPECT_EQ(r.out.size(), 2U);  // only the accepted NEW and the first REPLACE hit the wire
}

// Found by the POST_ONLY market maker under measured latency: the venue rejects a NEW order
// (maker-only would cross) after the strategy already sent a replace for it. The OMS ignored
// REJECTED in PENDING_REPLACE / PENDING_CANCEL -> ghost WORKING order, exposure leaked, and after
// a few hundred ms every new quote failed RISK_LIMIT (strategy silently stopped quoting).
LLTS_TEST(rd_r1_oms_new_reject_while_change_in_flight_releases_exposure) {
    for (int variant = 0; variant < 2; ++variant) {
        exec::OrderStateMachine<> oms(armed_risk());
        const uint64_t id = 0x0101'0000'0000'0001ULL;
        LLTS_REQUIRE(oms.submit_new(id, 1, protocol::Side::BUY, 100, 10) == protocol::RejectReason::NONE);
        if (variant == 0) {
            LLTS_REQUIRE(oms.request_replace(id, id + 1, 101, 10) == protocol::RejectReason::NONE);
        } else {
            LLTS_REQUIRE(oms.request_cancel(id) == protocol::RejectReason::NONE);
        }
        exec::OuchOutboundDecoded r{};
        r.type = exec::OuchOutboundType::REJECTED;
        r.rejected = exec::OuchRejected{.timestamp_ns = 1, .client_order_id = id,
                                        .reason = protocol::RejectReason::INVALID_PRICE,
                                        .orig_msg_type = static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER),
                                        .instrument_id = 1};
        (void)oms.on_ouch_outbound(r);
        LLTS_EXPECT_EQ(oms.active_order_count(), 0U);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0);
        // the change is then refused as unknown: benign late reject, nothing resurrected
        r.rejected.reason = protocol::RejectReason::UNKNOWN_ORDER;
        r.rejected.orig_msg_type = static_cast<uint8_t>(variant == 0 ? exec::OuchInboundType::REPLACE_ORDER
                                                                     : exec::OuchInboundType::CANCEL_ORDER);
        (void)oms.on_ouch_outbound(r);
        LLTS_EXPECT_EQ(oms.active_order_count(), 0U);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0);
        LLTS_EXPECT_EQ(oms.late_change_rejects(), 1U);
    }
}

// ============================================================== round 1: strategies end to end

namespace {

struct RunSummary {
    common::Sha256::Digest sha{};
    std::size_t fills{0};
    uint64_t aggressive{0};
    int64_t max_abs_pos{0};
    int64_t final_pos{0};
    uint64_t orders{0};
    uint64_t risk_rejects{0};
    bool ledger_consistent{false};
};

template <typename S, typename V, typename VC>
RunSummary run_bt(const MarketRecording& rec, const S& proto, const core::PipelineConfig& pc, const VC& vc,
                  const LatencyScenario& lat) {
    BacktestConfig cfg{};
    cfg.pipeline = pc;
    cfg.latency = lat.cfg;
    auto bt = std::make_unique<Backtester<S, V>>();
    bt->reset(rec, cfg, vc, proto);
    bt->run();
    RunSummary r{};
    r.sha = bt->digest().sha;
    r.fills = bt->fills().size();
    r.aggressive = bt->stats().aggressive_fills;
    int64_t pos = 0;
    for (const auto& f : bt->fills()) {
        pos += f.side == protocol::Side::BUY ? static_cast<int64_t>(f.qty) : -static_cast<int64_t>(f.qty);
        r.max_abs_pos = std::max(r.max_abs_pos, pos < 0 ? -pos : pos);
    }
    const auto& oms = bt->pipeline().oms();
    r.final_pos = oms.net_position();
    r.orders = bt->pipeline().orders_sent();
    r.risk_rejects = bt->pipeline().risk_rejects();
    // strategy-side view == OMS view == fill log once everything has been delivered
    const auto& trk = bt->strategy().orders();
    r.ledger_consistent = pos == r.final_pos && trk.size() == oms.active_order_count() &&
                          trk.total(protocol::Side::BUY, strategy::leg::kCurrent).qty == oms.pending_buy_qty() &&
                          trk.total(protocol::Side::SELL, strategy::leg::kCurrent).qty == oms.pending_sell_qty() &&
                          trk.untracked_reports() == 0;
    return r;
}

}  // namespace

LLTS_TEST(rd_r1_strategies_full_venue_zero_latency_equals_closed_loop) {
    const auto rec = record_synthetic_market(phase6_recording(60'000, 0xD5'0001ULL));
    const auto pc = phase6_pipeline_config(1);
    {
        const auto cl = run_closed_loop_reference(rec, pc, examples::JoinTouchMarketMaker{});
        const auto bt = run_bt<examples::JoinTouchMarketMaker, ExchangeVenue>(
            rec, examples::JoinTouchMarketMaker{}, pc, ExchangeVenueConfig{1}, latency_constant("zero", 0));
        LLTS_EXPECT_TRUE(cl.digest.sha == bt.sha);
        LLTS_EXPECT_GT(bt.fills, 1000U);
        std::printf("  mm   closed-loop == backtest(full, 0 ns): %s fills=%zu\n", hex16(bt.sha).c_str(), bt.fills);
    }
    {
        const auto cl = run_closed_loop_reference(rec, pc, examples::EmaMomentumTaker{});
        const auto bt = run_bt<examples::EmaMomentumTaker, ExchangeVenue>(
            rec, examples::EmaMomentumTaker{}, pc, ExchangeVenueConfig{1}, latency_constant("zero", 0));
        LLTS_EXPECT_TRUE(cl.digest.sha == bt.sha);
        LLTS_EXPECT_GT(bt.fills, 100U);
        std::printf("  mom  closed-loop == backtest(full, 0 ns): %s fills=%zu\n", hex16(bt.sha).c_str(), bt.fills);
    }
}

LLTS_TEST(rd_r1_strategies_ledger_limits_and_determinism_under_latency) {
    const auto rec = record_synthetic_market(phase6_recording(120'000, 0xD5'0002ULL));
    const auto pc = phase6_pipeline_config(1);
    const LatencyScenario lats[] = {latency_constant("10us", 10'000), latency_measured()};
    for (const auto& lat : lats) {
        const auto a = run_bt<examples::JoinTouchMarketMaker, QueueVenue>(rec, examples::JoinTouchMarketMaker{}, pc,
                                                                         QueueVenueConfig{}, lat);
        const auto b = run_bt<examples::JoinTouchMarketMaker, QueueVenue>(rec, examples::JoinTouchMarketMaker{}, pc,
                                                                         QueueVenueConfig{}, lat);
        const auto f = run_bt<examples::JoinTouchMarketMaker, ExchangeVenue>(rec, examples::JoinTouchMarketMaker{}, pc,
                                                                            ExchangeVenueConfig{1}, lat);
        LLTS_EXPECT_TRUE(a.sha == b.sha);
        for (const auto* r : {&a, &f}) {
            LLTS_EXPECT_TRUE(r->ledger_consistent);
            LLTS_EXPECT_EQ(r->aggressive, 0U);                // POST_ONLY quotes never take
            LLTS_EXPECT_EQ(r->risk_rejects, 0U);              // no leaked exposure
            LLTS_EXPECT_LE(r->max_abs_pos, 60 + 10);          // cap + one quote in flight
            LLTS_EXPECT_GT(r->fills, 2000U);
        }
        std::printf("  mm  %-8s L3 fills=%zu max|pos|=%lld | full fills=%zu max|pos|=%lld\n", lat.name, a.fills,
                    static_cast<long long>(a.max_abs_pos), f.fills, static_cast<long long>(f.max_abs_pos));

        const auto m = run_bt<examples::EmaMomentumTaker, QueueVenue>(rec, examples::EmaMomentumTaker{}, pc,
                                                                     QueueVenueConfig{}, lat);
        const auto mf = run_bt<examples::EmaMomentumTaker, ExchangeVenue>(rec, examples::EmaMomentumTaker{}, pc,
                                                                         ExchangeVenueConfig{1}, lat);
        for (const auto* r : {&m, &mf}) {
            LLTS_EXPECT_TRUE(r->ledger_consistent);
            LLTS_EXPECT_LE(r->max_abs_pos, 30);
            LLTS_EXPECT_GT(r->aggressive, 100U);
            LLTS_EXPECT_LT(r->aggressive, r->fills);  // passive take-profits fill too
        }
        std::printf("  mom %-8s L3 fills=%zu aggr=%llu | full fills=%zu aggr=%llu\n", lat.name, m.fills,
                    static_cast<unsigned long long>(m.aggressive), mf.fills,
                    static_cast<unsigned long long>(mf.aggressive));
    }
}

// ============================================================== round 2: risk triggers, kill switch

namespace {

std::vector<uint8_t> outbound_frame(const exec::OuchOutboundDecoded& r) {
    uint8_t p[96];
    std::size_t n = 0;
    switch (r.type) {
        case exec::OuchOutboundType::ACCEPTED: n = exec::OuchCodec::encode_accepted(r.accepted, p, sizeof(p)); break;
        case exec::OuchOutboundType::EXECUTED: n = exec::OuchCodec::encode_executed(r.executed, p, sizeof(p)); break;
        case exec::OuchOutboundType::CANCELED: n = exec::OuchCodec::encode_canceled(r.canceled, p, sizeof(p)); break;
        case exec::OuchOutboundType::REPLACED: n = exec::OuchCodec::encode_replaced(r.replaced, p, sizeof(p)); break;
        case exec::OuchOutboundType::REJECTED: n = exec::OuchCodec::encode_rejected(r.rejected, p, sizeof(p)); break;
    }
    std::vector<uint8_t> f(exec::kSoupHeaderSize + n + 8);
    f.resize(exec::OuchCodec::frame_outbound(p, n, f.data(), f.size()));
    return f;
}

template <typename Pipe>
void feed(Pipe& pipe, const exec::OuchOutboundDecoded& r) {
    const auto f = outbound_frame(r);
    (void)pipe.on_exec_wire_bytes(f.data(), f.size());
}

exec::OuchOutboundDecoded accepted(uint64_t id, protocol::Side s, int64_t px, uint32_t q) {
    exec::OuchOutboundDecoded r{};
    r.type = exec::OuchOutboundType::ACCEPTED;
    r.accepted = exec::OuchAccepted{.timestamp_ns = 1, .client_order_id = id, .exchange_order_ref = id, .side = s,
                                    .qty = q, .instrument_id = 1, .price_ticks = px, .tif = exec::OuchTif::DAY,
                                    .order_state = 1};
    return r;
}

exec::OuchOutboundDecoded replaced(uint64_t orig, uint64_t nid, int64_t px, uint32_t q) {
    exec::OuchOutboundDecoded r{};
    r.type = exec::OuchOutboundType::REPLACED;
    r.replaced = exec::OuchReplaced{.timestamp_ns = 2, .orig_client_order_id = orig, .new_client_order_id = nid,
                                    .exchange_order_ref = nid, .qty = q, .price_ticks = px, .leaves_qty = q};
    return r;
}

std::size_t count_cancels(const std::vector<std::vector<uint8_t>>& out, std::size_t from, uint64_t id) {
    std::size_t c = 0;
    for (std::size_t i = from; i < out.size(); ++i) {
        exec::OuchInboundDecoded in{};
        if (exec::OuchCodec::decode_inbound(out[i].data() + exec::kSoupHeaderSize,
                                            out[i].size() - exec::kSoupHeaderSize, in) == exec::OuchDecodeStatus::OK &&
            in.type == exec::OuchInboundType::CANCEL_ORDER && in.cancel.orig_client_order_id == id) {
            ++c;
        }
    }
    return c;
}

}  // namespace

// Kill switch mid-backtest. Before: only the OMS kill flag existed, so new orders and replaces
// were refused but every resting quote stayed live at the venue and kept getting filled.
LLTS_TEST(rd_r2_kill_switch_mass_cancels_resting_quotes_mid_backtest) {
    const auto rec = record_synthetic_market(phase6_recording(60'000, 0xD5'0003ULL));
    const uint64_t t_kill = rec.first_ts() + (rec.last_ts() - rec.first_ts()) / 2;
    const auto lat = latency_constant("10us", 10'000);
    BacktestConfig cfg{};
    cfg.pipeline = phase6_pipeline_config(1);
    cfg.latency = lat.cfg;
    for (const bool mass_cancel : {false, true}) {
        auto bt = std::make_unique<Backtester<examples::JoinTouchMarketMaker, QueueVenue>>();
        bt->reset(rec, cfg, QueueVenueConfig{}, examples::JoinTouchMarketMaker{});
        LLTS_REQUIRE(bt->run_until(t_kill));
        const std::size_t fills_at_kill = bt->fills().size();
        const uint64_t live_at_kill = bt->pipeline().oms().active_order_count();
        (void)bt->pipeline().trip_kill_switch(mass_cancel);
        bt->run();
        std::size_t late_fills = 0;  // fills after the cancels could have reached the venue
        for (std::size_t i = fills_at_kill; i < bt->fills().size(); ++i) {
            late_fills += bt->fills()[i].ts_ns > t_kill + 10'000 ? 1U : 0U;
        }
        const auto& oms = bt->pipeline().oms();
        std::printf("  kill at t/2 (mass_cancel=%d): live at kill=%llu, live at end=%llu, fills after kill+10us=%zu\n",
                    mass_cancel ? 1 : 0, static_cast<unsigned long long>(live_at_kill),
                    static_cast<unsigned long long>(oms.active_order_count()), late_fills);
        LLTS_EXPECT_GT(live_at_kill, 0U);
        LLTS_EXPECT_TRUE(bt->pipeline().kill_switch_tripped());
        if (mass_cancel) {
            LLTS_EXPECT_EQ(oms.active_order_count(), 0U);
            LLTS_EXPECT_EQ(late_fills, 0U);
            LLTS_EXPECT_EQ(oms.pending_buy_qty() + oms.pending_sell_qty(), 0);
            LLTS_EXPECT_TRUE(bt->strategy().orders().size() == 0U);
        } else {
            LLTS_EXPECT_GT(late_fills, 0U);  // the gap the mass cancel closes: quotes kept trading
        }
    }
}

// Mass cancel while a replace is in flight: the old id cannot be canceled (THROTTLED); the
// pipeline remembers it and cancels the successor as soon as REPLACED arrives.
LLTS_TEST(rd_r2_mass_cancel_chases_inflight_replace_successor) {
    PipeRig r;
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 98, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.submitted.size() == 1U);
    const uint64_t a = r.strat.submitted[0];
    feed(*r.pipe, accepted(a, protocol::Side::BUY, 98, 5));
    r.strat.next.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = protocol::Side::BUY,
                       .orig_clord_id = a, .price_ticks = 97, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.out.size() == 2U);
    const uint64_t b = r.frame(1).replace.new_client_order_id;
    const std::size_t before = r.out.size();
    LLTS_EXPECT_EQ(r.pipe->trip_kill_switch(), 0U);  // nothing cancellable right now
    LLTS_EXPECT_EQ(r.pipe->deferred_cancels(), 1U);
    feed(*r.pipe, replaced(a, b, 97, 5));
    LLTS_EXPECT_EQ(count_cancels(r.out, before, b), 1U);
    LLTS_EXPECT_EQ(r.pipe->deferred_cancels(), 0U);
    // and new orders are refused while the kill switch is set
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                       .price_ticks = 105, .qty = 1});
    r.tick();
    LLTS_REQUIRE(!r.strat.core_rejected.empty());
    LLTS_EXPECT_TRUE(r.strat.core_rejected.back().second == protocol::RejectReason::KILL_SWITCH);
}

// RiskLimits::self_trade_prevention (pipeline core): a NEW / REPLACE that would trade with our own opposite
// order is refused (SELF_TRADE, as OuchRejected); an order with a replace in flight counts at both prices.
LLTS_TEST(rd_r2_local_stp_guard) {
    core::PipelineConfig pc = armed_pipeline();
    pc.risk.self_trade_prevention = true;
    PipeRig r(pc);
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                       .price_ticks = 100, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 100, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.submitted.size() == 2U);
    LLTS_REQUIRE(r.strat.core_rejected.size() == 1U);
    LLTS_EXPECT_EQ(r.strat.core_rejected[0].first, r.strat.submitted[1]);
    LLTS_EXPECT_TRUE(r.strat.core_rejected[0].second == protocol::RejectReason::SELF_TRADE);
    const uint64_t ask = r.strat.submitted[0];
    feed(*r.pipe, accepted(ask, protocol::Side::SELL, 100, 5));
    // move the ask up to 103 (in flight), then a bid at 101 still crosses the old price 100
    r.strat.next.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = protocol::Side::SELL,
                       .orig_clord_id = ask, .price_ticks = 103, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 101, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.core_rejected.size() == 2U);
    LLTS_EXPECT_TRUE(r.strat.core_rejected[1].second == protocol::RejectReason::SELF_TRADE);
    const uint64_t ask2 = r.frame(1).replace.new_client_order_id;
    feed(*r.pipe, replaced(ask, ask2, 103, 5));
    // replace landed: 101 is now fine, 103 is not
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 101, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 103, .qty = 5});
    r.tick();
    LLTS_EXPECT_EQ(r.strat.submitted.size(), 5U);
    LLTS_REQUIRE(r.strat.core_rejected.size() == 3U);
    LLTS_EXPECT_TRUE(r.strat.core_rejected[2].second == protocol::RejectReason::SELF_TRADE);
    LLTS_EXPECT_TRUE(r.strat.rejected.empty());
    LLTS_EXPECT_EQ(r.pipe->stp_rejects(), 3U);
}

// RiskLimits::max_loss_ticks (pipeline) trips the kill switch and leaves no open order;
// max_msgs_per_sec caps NEW + REPLACE traffic.
LLTS_TEST(rd_r2_loss_and_rate_guards_in_backtest) {
    const auto rec = record_synthetic_market(phase6_recording(120'000, 0xD5'0004ULL));
    const auto lat = latency_measured();
    {
        BacktestConfig cfg{};
        cfg.pipeline = phase6_pipeline_config(1);
        cfg.pipeline.risk.max_loss_ticks = 1'500;
        cfg.latency = lat.cfg;
        auto bt = std::make_unique<Backtester<examples::EmaMomentumTaker, QueueVenue>>();
        bt->reset(rec, cfg, QueueVenueConfig{}, examples::EmaMomentumTaker{});
        bt->run();
        const auto& p = bt->pipeline();
        std::printf("  loss guard: trips=%llu kill=%d live_at_end=%llu mtm=%lld strategy_local_rejects=%llu\n",
                    static_cast<unsigned long long>(p.guard_kill_trips()), p.kill_switch_tripped() ? 1 : 0,
                    static_cast<unsigned long long>(p.oms().active_order_count()),
                    static_cast<long long>(p.oms().mark_to_market_pnl_ticks(bt->final_mid_x2() / 2)),
                    static_cast<unsigned long long>(bt->strategy().stats().local_rejects));
        LLTS_EXPECT_EQ(p.guard_kill_trips(), 1U);
        LLTS_EXPECT_TRUE(p.kill_switch_tripped());
        LLTS_EXPECT_EQ(p.oms().active_order_count(), 0U);
        LLTS_EXPECT_GT(p.risk_rejects(), 0U);  // NEW after the kill: KILL_SWITCH from the core
    }
    {
        BacktestConfig cfg{};
        cfg.pipeline = phase6_pipeline_config(1);
        cfg.pipeline.risk.max_msgs_per_sec = 2'000;
        cfg.pipeline.risk.burst = 20;
        cfg.latency = lat.cfg;
        auto bt = std::make_unique<Backtester<examples::JoinTouchMarketMaker, QueueVenue>>();
        bt->reset(rec, cfg, QueueVenueConfig{}, examples::JoinTouchMarketMaker{});
        bt->run();
        const auto& p = bt->pipeline();
        const double secs = static_cast<double>(rec.last_ts() - rec.first_ts()) / 1e9;
        // NEW + REPLACE the core let through (core `accepted` counts both; rate refusals are THROTTLED)
        const double sent_new_replace = static_cast<double>(p.oms().total_orders_submitted());
        std::printf("  rate guard: %.2f s of market, NEW+REPLACE sent <= %.0f (limit %.0f + burst), throttled=%llu\n",
                    secs, sent_new_replace, 2'000.0 * secs, static_cast<unsigned long long>(p.rate_throttled()));
        LLTS_EXPECT_GT(p.rate_throttled(), 0U);
        LLTS_EXPECT_LE(sent_new_replace, 2'000.0 * secs + 20.0 + 1.0);
        LLTS_EXPECT_TRUE(bt->strategy().orders().size() == p.oms().active_order_count());
    }
}

// Strategy-level controls (examples/strategies/risk_guarded.hpp).
LLTS_TEST(rd_r2_risk_guarded_strategy_halts_and_caps) {
    const auto rec = record_synthetic_market(phase6_recording(120'000, 0xD5'0005ULL));
    BacktestConfig cfg{};
    cfg.pipeline = phase6_pipeline_config(1);
    cfg.latency = latency_measured().cfg;
    using G = examples::RiskGuarded<examples::JoinTouchMarketMaker>;
    examples::JoinTouchMmConfig mm{};
    mm.max_inventory = 1'000;  // inner strategy would run up inventory; the wrapper caps it
    mm.lean_unit_qty = 0;
    const G proto(examples::JoinTouchMarketMaker(mm), examples::RiskGuardConfig{.max_drawdown_ticks = 1'000'000,
                                                                               .max_position = 30});
    auto bt = std::make_unique<Backtester<G, QueueVenue>>();
    bt->reset(rec, cfg, QueueVenueConfig{}, proto);
    bt->run();
    int64_t pos = 0;
    int64_t max_abs = 0;
    for (const auto& f : bt->fills()) {
        pos += f.side == protocol::Side::BUY ? static_cast<int64_t>(f.qty) : -static_cast<int64_t>(f.qty);
        max_abs = std::max(max_abs, pos < 0 ? -pos : pos);
    }
    std::printf("  risk-guarded mm: max|pos|=%lld cap_blocks=%llu stp_blocks=%llu\n", static_cast<long long>(max_abs),
                static_cast<unsigned long long>(bt->strategy().stats().cap_blocks),
                static_cast<unsigned long long>(bt->strategy().stats().stp_blocks));
    LLTS_EXPECT_LE(max_abs, 30);  // cap counts working quotes, so even in-flight fills stay inside
    LLTS_EXPECT_GT(bt->strategy().stats().cap_blocks, 0U);

    const G tight(examples::JoinTouchMarketMaker{}, examples::RiskGuardConfig{.max_drawdown_ticks = 300,
                                                                            .max_position = 60});
    auto bt2 = std::make_unique<Backtester<G, QueueVenue>>();
    bt2->reset(rec, cfg, QueueVenueConfig{}, tight);
    bt2->run();
    LLTS_EXPECT_TRUE(bt2->strategy().halted());
    LLTS_EXPECT_EQ(bt2->pipeline().oms().active_order_count(), 0U);
    LLTS_EXPECT_EQ(bt2->strategy().orders().size(), 0U);
}

// Backtest -> paper trading consistency: the same strategies over real loopback UDP + TCP,
// lock-stepped, give the same SHA-256 and fills as the closed loop / zero-latency backtest.
LLTS_TEST(rd_r2_socket_paper_trading_equals_closed_loop) {
    const auto rec = record_synthetic_market(phase6_recording(20'000, 0xD5'0006ULL));
    auto pc = phase6_pipeline_config(1);
    pc.risk.self_trade_prevention = true;
    pc.risk.max_msgs_per_sec = 50'000;
    pc.risk.burst = 50;
    auto check = [&](const char* name, const auto& proto) {
        const auto cl = run_closed_loop_reference(rec, pc, proto);
        const auto so = run_socket_lockstep(rec, pc, proto);
        LLTS_EXPECT_TRUE(so.ok);
        LLTS_EXPECT_TRUE(so.digest.sha == cl.digest.sha);
        LLTS_EXPECT_EQ(so.fills.size(), cl.fills.size());
        std::printf("  %-12s closed-loop %s | sockets %s udp=%llu tcp_exec=%llu B tcp_orders=%llu B fills=%zu\n", name,
                    hex16(cl.digest.sha).c_str(), hex16(so.digest.sha).c_str(),
                    static_cast<unsigned long long>(so.udp_datagrams), static_cast<unsigned long long>(so.tcp_exec_bytes),
                    static_cast<unsigned long long>(so.tcp_order_bytes), so.fills.size());
    };
    check("mm", examples::JoinTouchMarketMaker{});
    check("momentum", examples::EmaMomentumTaker{});
    check("risk-guarded", examples::RiskGuarded<examples::JoinTouchMarketMaker>{});
}

// ============================================================== round 3: multi-instrument / multi-venue

namespace {

struct LegMarkets {
    MarketRecording a;
    MarketRecording b;
};

// Pairs: instrument 2 replays the same exogenous random walk as instrument 1 (same flow seed,
// different base price) on a different clock (timing seed), so the spread mean-reverts.
LegMarkets pair_markets(uint64_t steps, uint64_t seed) {
    auto ca = phase6_recording(steps, seed);
    auto cb = phase6_recording(steps, seed);
    cb.flow.instrument_id = 2;
    cb.flow.initial_mid_ticks = 50'000;
    cb.timing_seed ^= 0x55ULL;
    return LegMarkets{record_synthetic_market(ca), record_synthetic_market(cb)};
}

template <typename C>
int64_t total_mtm(MultiLegBacktester<C, 2>& bt) {
    int64_t pnl = 0;
    for (std::size_t i = 0; i < 2; ++i) {
        pnl += bt.pipeline(i).oms().mark_to_market_pnl_ticks(bt.mid_x2(i) / 2);
    }
    return pnl;
}

}  // namespace

// MultiLegBacktester with one leg must reproduce the single-leg Backtester bit-for-bit.
LLTS_TEST(rd_r3_multileg_one_leg_equals_backtester) {
    const auto rec = record_synthetic_market(phase6_recording(60'000, 0xD5'0007ULL));
    const auto pc = phase6_pipeline_config(1);
    for (const auto& lat : {latency_constant("zero", 0), latency_measured()}) {
        const auto single = run_bt<examples::JoinTouchMarketMaker, QueueVenue>(rec, examples::JoinTouchMarketMaker{}, pc,
                                                                              QueueVenueConfig{}, lat);
        using C = SingleStrategyCoordinator<examples::JoinTouchMarketMaker>;
        auto ml = std::make_unique<MultiLegBacktester<C, 1>>();
        ml->reset({LegConfig{&rec, pc, lat.cfg}}, C{});
        ml->run();
        LLTS_EXPECT_TRUE(ml->leg_digest(0).sha == single.sha);
        std::printf("  1-leg %-8s %s == %s\n", lat.name, hex16(ml->leg_digest(0).sha).c_str(), hex16(single.sha).c_str());
    }
}

LLTS_TEST(rd_r3_pairs_trading_two_instruments) {
    const auto m = pair_markets(100'000, 77);
    auto pa = phase6_pipeline_config(1);
    auto pb = phase6_pipeline_config(1);
    pb.instrument_id = 2;
    for (const uint64_t lat_ns : {10'000ULL, 100'000ULL}) {
        const auto lat = latency_constant("c", lat_ns);
        const std::array<LegConfig, 2> legs{LegConfig{&m.a, pa, lat.cfg}, LegConfig{&m.b, pb, lat.cfg}};
        auto bt = std::make_unique<MultiLegBacktester<examples::PairsSpread, 2>>();
        bt->reset(legs, examples::PairsSpread{});
        bt->run();
        auto bt2 = std::make_unique<MultiLegBacktester<examples::PairsSpread, 2>>();
        bt2->reset(legs, examples::PairsSpread{});
        bt2->run();
        const auto& c = bt->coordinator();
        std::printf("  pairs %6llu ns: fills %zu/%zu entries=%llu unwinds=%llu rehedges=%llu pos %lld/%lld mtm=%lld\n",
                    static_cast<unsigned long long>(lat_ns), bt->fills(0).size(), bt->fills(1).size(),
                    static_cast<unsigned long long>(c.stats().entries), static_cast<unsigned long long>(c.stats().unwinds),
                    static_cast<unsigned long long>(c.stats().rehedges),
                    static_cast<long long>(bt->pipeline(0).oms().net_position()),
                    static_cast<long long>(bt->pipeline(1).oms().net_position()), static_cast<long long>(total_mtm(*bt)));
        LLTS_EXPECT_TRUE(bt->digest() == bt2->digest());
        LLTS_EXPECT_GT(bt->fills(0).size(), 100U);
        LLTS_EXPECT_GT(bt->fills(1).size(), 100U);
        for (std::size_t i = 0; i < 2; ++i) {
            LLTS_EXPECT_EQ(c.position(i), bt->pipeline(i).oms().net_position());  // coordinator == OMS per leg
            LLTS_EXPECT_EQ(c.live_orders(i), 0U);
            LLTS_EXPECT_LE(std::abs(c.position(i)), 30 + 10);
        }
        LLTS_EXPECT_LE(std::abs(c.position(0) + c.position(1)), 10);  // hedged within one clip
        LLTS_EXPECT_EQ(bt->router().dropped(), 0U);
    }
}

// Same instrument on two venues; venue 1 sees the market 200 us later. Lead-lag arbitrage pays
// while our one-way latency is well below the lag and stops paying when it is not.
LLTS_TEST(rd_r3_cross_venue_arbitrage_lead_lag) {
    const auto fast = record_synthetic_market(phase6_recording(100'000, 77));
    const auto slow = delayed_copy(fast, 200'000);
    const auto pc = phase6_pipeline_config(1);
    int64_t pnl_fast = 0;
    int64_t pnl_slow = 0;
    for (const uint64_t lat_ns : {10'000ULL, 300'000ULL}) {
        const auto lat = latency_constant("c", lat_ns);
        const std::array<LegConfig, 2> legs{LegConfig{&fast, pc, lat.cfg}, LegConfig{&slow, pc, lat.cfg}};
        auto bt = std::make_unique<MultiLegBacktester<examples::CrossVenueArb, 2>>();
        bt->reset(legs, examples::CrossVenueArb{});
        bt->run();
        const auto& c = bt->coordinator();
        const int64_t pnl = total_mtm(*bt);
        (lat_ns == 10'000 ? pnl_fast : pnl_slow) = pnl;
        std::printf("  arb %6llu ns: arbs=%llu quoted edge=%lld fills %zu/%zu rehedges=%llu pos %lld/%lld mtm=%lld\n",
                    static_cast<unsigned long long>(lat_ns), static_cast<unsigned long long>(c.stats().arbs),
                    static_cast<long long>(c.stats().edge_ticks), bt->fills(0).size(), bt->fills(1).size(),
                    static_cast<unsigned long long>(c.stats().rehedges), static_cast<long long>(c.position(0)),
                    static_cast<long long>(c.position(1)), static_cast<long long>(pnl));
        LLTS_EXPECT_GT(c.stats().arbs, 10U);
        LLTS_EXPECT_EQ(c.position(0) + c.position(1), 0);  // flat across venues at the end
        for (std::size_t i = 0; i < 2; ++i) {
            LLTS_EXPECT_EQ(c.position(i), bt->pipeline(i).oms().net_position());
            LLTS_EXPECT_LE(std::abs(c.position(i)), 50);
        }
    }
    LLTS_EXPECT_GT(pnl_fast, 0);
    LLTS_EXPECT_GT(pnl_fast, pnl_slow);
}

// Found while writing the pairs example: leaving leg 1's PipelineConfig::instrument_id at the
// default (1) sent instrument-1 orders to the instrument-2 venue and both venues filled them.
// Venues now refuse a client message for an instrument they do not carry (NO_ROUTE).
LLTS_TEST(rd_r3_venue_refuses_orders_for_another_instrument) {
    const auto m = pair_markets(20'000, 78);
    const auto pa = phase6_pipeline_config(1);  // leg 1 misconfigured: instrument 1 on venue 2
    const auto lat = latency_constant("c", 10'000);
    const std::array<LegConfig, 2> legs{LegConfig{&m.a, pa, lat.cfg}, LegConfig{&m.b, pa, lat.cfg}};
    auto bt = std::make_unique<MultiLegBacktester<examples::PairsSpread, 2>>();
    bt->reset(legs, examples::PairsSpread{});
    bt->run();
    LLTS_EXPECT_EQ(bt->fills(1).size(), 0U);
    LLTS_EXPECT_GT(bt->venue(1).stats().wrong_instrument_rejects, 0U);
    SimMarket s;  // ExchangeSimulator listing instrument 1
    auto f = frame_enter(40, protocol::Side::BUY, 101, 5, exec::OuchTif::DAY);
    exec::OuchInboundDecoded in{};
    (void)exec::OuchCodec::decode_inbound(f.data() + exec::kSoupHeaderSize, f.size() - exec::kSoupHeaderSize, in);
    in.enter.instrument_id = 2;
    uint8_t p[exec::kOuchEnterOrderSize];
    const std::size_t n = exec::OuchCodec::encode_enter(in.enter, p, sizeof(p));
    (void)exec::OuchCodec::frame_inbound(p, n, f.data(), f.size());
    s.client(f);
    LLTS_EXPECT_EQ(s.sink.filled(40), 0);
    LLTS_EXPECT_EQ(s.sink.count(exec::OuchOutboundType::REJECTED, 40), 1U);
    LLTS_EXPECT_EQ(s.ex.wrong_instrument_rejects(), 1U);
}

// ============================================================== round 4: sweep for new issues

// Every single-leg example x several seeds x {L3, L2 pro-rata, full} under measured latency:
// strategy ledger == OMS == fill log, limits hold, no leaked exposure; zero latency on the full
// venue equals the closed loop. Round 4 found no new framework issue (docs/rd-user-validation.md).
LLTS_TEST(rd_r4_sweep_seeds_venues_invariants) {
    const auto lat = latency_measured();
    QueueVenueConfig l2{};
    l2.visibility = QueueVisibility::L2_LEVEL;
    l2.cancel = CancelAssumption::PRORATA;
    std::size_t runs = 0;
    for (const uint64_t seed : {0xA1ULL, 0xB2ULL, 0xC3ULL}) {
        const auto rec = record_synthetic_market(phase6_recording(50'000, seed));
        auto pc = phase6_pipeline_config(1);
        pc.risk.self_trade_prevention = true;
        auto check = [&](const auto& proto, int64_t pos_bound) {
            using S = std::decay_t<decltype(proto)>;
            const RunSummary rs[] = {run_bt<S, QueueVenue>(rec, proto, pc, QueueVenueConfig{}, lat),
                                     run_bt<S, QueueVenue>(rec, proto, pc, l2, lat),
                                     run_bt<S, ExchangeVenue>(rec, proto, pc, ExchangeVenueConfig{1}, lat)};
            for (const auto& r : rs) {
                LLTS_EXPECT_TRUE(r.ledger_consistent);
                LLTS_EXPECT_LE(r.max_abs_pos, pos_bound);
                LLTS_EXPECT_GT(r.fills, 50U);
                ++runs;
            }
            const auto cl = run_closed_loop_reference(rec, pc, proto);
            const auto z = run_bt<S, ExchangeVenue>(rec, proto, pc, ExchangeVenueConfig{1}, latency_constant("zero", 0));
            LLTS_EXPECT_TRUE(cl.digest.sha == z.sha);
        };
        check(examples::JoinTouchMarketMaker{}, 70);
        check(examples::EmaMomentumTaker{}, 30);
        check(examples::RiskGuarded<examples::JoinTouchMarketMaker>{}, 70);
    }
    std::printf("  %zu sweep runs: ledgers consistent, limits held, closed loop == zero-latency backtest\n", runs);
}

// ============================================================== round 5: MARKET, IOC/FOK replace,
//                                                                local STP, CallbackTransport,
//                                                                BookDepth<5>, TWAP, multi-leg ops

// Custom two-venue book helper for Round 5 parity tests (identical background orders on both).
struct CustomLevel {
    protocol::Side side;
    int64_t px;
    uint32_t qty;
};
struct DualVenuePair {
    sim::ExchangeSimulator ex{1};
    ReportSink sim_sink;
    MarketRecording rec{};
    QueueVenue qv;
    ReportSink q_sink;

    explicit DualVenuePair(std::initializer_list<CustomLevel> levels) {
        ex.set_sinks([](const uint8_t*, std::size_t) {},
                     [this](const uint8_t* d, std::size_t n) { sim_sink.decode(d, n); });
        rec.instrument_id = 1;
        rec.min_px = 90;
        rec.max_px = 110;
        uint8_t pkt[1024];
        static constexpr char kS[10] = {'R', 'D', 'V', 'A', 'L', 'I', 'D', '0', '0', '5'};
        md::MoldUdp64PacketBuilder b(pkt, sizeof(pkt), kS, 1);
        uint64_t ref = 1;
        uint16_t cnt = 0;
        for (const auto& lv : levels) {
            ex.submit_enter(exec::OuchEnterOrder{.client_order_id = ref, .side = lv.side, .qty = lv.qty,
                                                 .instrument_id = 1, .price_ticks = lv.px, .tif = exec::OuchTif::DAY,
                                                 .order_type = exec::OuchOrderType::LIMIT,
                                                 .stp_mode = exec::StpMode::NONE, .strategy_id = 0,
                                                 .firm_id = sim::ExchangeSimulator::kBackgroundFirmId,
                                                 .account_id = 9999},
                            1000, false);
            uint8_t m[md::kItchAddOrderSize];
            const auto n = md::ItchEncoder::encode_add_order(
                md::ItchAddOrder{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref,
                                 .side = lv.side, .shares = lv.qty, .instrument_id = 1, .price_ticks = lv.px},
                m, sizeof(m));
            (void)b.append_message(m, static_cast<uint16_t>(n));
            ++ref;
            ++cnt;
        }
        const std::size_t n = b.finalize();
        rec.md.push_back(MdRecord{1000, 0, static_cast<uint16_t>(n), cnt});
        rec.md_bytes.assign(pkt, pkt + n);
        rec.tape.push_back(FlowOp{.ts_ns = 1000});
        qv.reset(rec, QueueVenueConfig{});
        qv.process_market_event(q_sink);
    }

    void client(const std::vector<uint8_t>& f) {
        (void)ex.on_client_wire_bytes(f.data(), f.size(), 2000);
        qv.process_client_frame(2000, f.data(), f.size(), q_sink);
    }
};

// R5-3: OuchOrderType::MARKET behaves identically on ExchangeSimulator and QueueVenue:
// sweeps across levels with price_ticks = 0, cancels unfilled remainder (never rests),
// rejects POST_ONLY, honours FOK all-or-none, and respects STP against own opposite orders.
LLTS_TEST(rd_r5_market_orders_parity_both_venues) {
    // 1) Multi-level sweep + cancel unfilled remainder (ask 101 x 10, ask 103 x 15; BUY MARKET 30 -> 25 filled, 5 canceled)
    {
        DualVenuePair dv({{protocol::Side::SELL, 101, 10}, {protocol::Side::SELL, 103, 15}});
        dv.client(frame_enter(501, protocol::Side::BUY, 0, 30, exec::OuchTif::DAY,
                              exec::StpMode::CANCEL_NEWEST, exec::OuchOrderType::MARKET));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(501), 25);
        LLTS_EXPECT_EQ(dv.q_sink.filled(501), 25);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 501), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 501), 1U);
        LLTS_EXPECT_EQ(dv.ex.best_bid().price_ticks, 0);  // never rested
    }
    // 2) MARKET into empty opposite side -> accepted + canceled, 0 fills, never rests
    {
        DualVenuePair dv({{protocol::Side::BUY, 100, 10}});
        dv.client(frame_enter(502, protocol::Side::BUY, 0, 10, exec::OuchTif::DAY,
                              exec::StpMode::CANCEL_NEWEST, exec::OuchOrderType::MARKET));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(502), 0);
        LLTS_EXPECT_EQ(dv.q_sink.filled(502), 0);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 502), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 502), 1U);
    }
    // 3) POST_ONLY + MARKET -> rejected INVALID_PRICE on both venues
    {
        DualVenuePair dv({{protocol::Side::SELL, 101, 10}});
        dv.client(frame_enter(503, protocol::Side::BUY, 0, 5, exec::OuchTif::POST_ONLY,
                              exec::StpMode::CANCEL_NEWEST, exec::OuchOrderType::MARKET));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(503), 0);
        LLTS_EXPECT_EQ(dv.q_sink.filled(503), 0);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::REJECTED, 503), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::REJECTED, 503), 1U);
    }
    // 4) FOK + MARKET -> 0 fills when liquidity insufficient, full fill when sufficient
    {
        DualVenuePair dv({{protocol::Side::SELL, 101, 10}, {protocol::Side::SELL, 102, 10}});
        dv.client(frame_enter(504, protocol::Side::BUY, 0, 25, exec::OuchTif::FOK,
                              exec::StpMode::CANCEL_NEWEST, exec::OuchOrderType::MARKET));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(504), 0);
        LLTS_EXPECT_EQ(dv.q_sink.filled(504), 0);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 504), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 504), 1U);

        dv.client(frame_enter(505, protocol::Side::BUY, 0, 20, exec::OuchTif::FOK,
                              exec::StpMode::CANCEL_NEWEST, exec::OuchOrderType::MARKET));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(505), 20);
        LLTS_EXPECT_EQ(dv.q_sink.filled(505), 20);
    }
    // 5) MARKET + STP -> stops before own opposite resting order
    {
        DualVenuePair dv({{protocol::Side::SELL, 101, 10}});
        dv.client(frame_enter(506, protocol::Side::SELL, 102, 10, exec::OuchTif::DAY));
        dv.client(frame_enter(507, protocol::Side::BUY, 0, 20, exec::OuchTif::DAY,
                              exec::StpMode::CANCEL_NEWEST, exec::OuchOrderType::MARKET));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(507), 10);
        LLTS_EXPECT_EQ(dv.q_sink.filled(507), 10);
        LLTS_EXPECT_EQ(dv.sim_sink.filled(506), 0);
        LLTS_EXPECT_EQ(dv.q_sink.filled(506), 0);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 507), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 507), 1U);
    }
}

// R5-4: IOC / FOK on REPLACE_ORDER behave consistently on ExchangeSimulator and QueueVenue.
LLTS_TEST(rd_r5_replace_ioc_and_fok_parity_both_venues) {
    // 1) Crossing IOC replace partially fills and cancels remainder (never rests).
    {
        DualVenuePair dv({{protocol::Side::SELL, 102, 10}});
        dv.client(frame_enter(601, protocol::Side::BUY, 100, 25, exec::OuchTif::DAY));
        dv.client(frame_replace(601, 602, 102, 25, exec::OuchTif::IOC));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(602), 10);
        LLTS_EXPECT_EQ(dv.q_sink.filled(602), 10);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 602), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 602), 1U);
        LLTS_EXPECT_EQ(dv.ex.best_bid().price_ticks, 0);  // never rested
    }
    // 2) Non-crossing IOC replace cancels instead of resting.
    {
        DualVenuePair dv({{protocol::Side::SELL, 105, 10}});
        dv.client(frame_enter(603, protocol::Side::BUY, 100, 10, exec::OuchTif::DAY));
        dv.client(frame_replace(603, 604, 101, 10, exec::OuchTif::IOC));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(604), 0);
        LLTS_EXPECT_EQ(dv.q_sink.filled(604), 0);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 604), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 604), 1U);
        LLTS_EXPECT_EQ(dv.ex.best_bid().price_ticks, 0);  // never rested
    }
    // 3) FOK replace refused when insufficient liquidity (original stays intact), filled when sufficient.
    {
        DualVenuePair dv({{protocol::Side::SELL, 102, 10}});
        dv.client(frame_enter(605, protocol::Side::BUY, 100, 20, exec::OuchTif::DAY));
        dv.client(frame_replace(605, 606, 102, 20, exec::OuchTif::FOK));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(606), 0);
        LLTS_EXPECT_EQ(dv.q_sink.filled(606), 0);
        LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::REJECTED, 605), 1U);
        LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::REJECTED, 605), 1U);

        // Original order 605 is still alive: downsizing to 10 with FOK at 102 now fills completely.
        dv.client(frame_replace(605, 607, 102, 10, exec::OuchTif::FOK));
        LLTS_EXPECT_EQ(dv.sim_sink.filled(607), 10);
        LLTS_EXPECT_EQ(dv.q_sink.filled(607), 10);
    }
}

// R5-1 & R5-5: local_stp resolves REPLACE side from OMS (even if StrategyDecision::side is NONE),
// catches MARKET orders against opposite resting orders, rebuilds index on live update_risk_config(),
// and loss guard re-arms after clear_kill_switch() + update_risk_config().
LLTS_TEST(rd_r5_local_stp_replace_side_and_loss_guard_rearm) {
    struct ManualStrat {
        strategy::OwnOrderTracker<> tracker{};
        std::vector<protocol::RejectReason> rejects;
        void reset() noexcept { tracker.reset(); rejects.clear(); }
        void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch&) noexcept {}
        void on_order_submitted(protocol::Side s, uint64_t id, int64_t px, uint32_t q) noexcept {
            tracker.add(s, id, px, q);
        }
        void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
            if (rpt.type == exec::OuchOutboundType::REJECTED) {
                rejects.push_back(rpt.rejected.reason);  // core refusals arrive as OuchRejected
            }
            (void)tracker.on_exec_report(rpt);
        }
        void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
            if (d.action != strategy::QuoteActionKind::NEW_ORDER) {
                tracker.on_local_reject(d.orig_clord_id);
            }
            rejects.push_back(why);
        }
    };
    struct NullTransport {
        std::vector<std::vector<uint8_t>> sent;
        std::size_t poll_md(uint8_t*, std::size_t) noexcept { return 0; }
        std::size_t poll_exec(uint8_t*, std::size_t) noexcept { return 0; }
        bool send_order_wire(const uint8_t* d, std::size_t n) noexcept {
            sent.emplace_back(d, d + n);
            return true;
        }
    };

    common::SimulatedClock clock(1'000);
    ManualStrat strat;
    NullTransport tr;
    core::PipelineConfig pcfg = phase6_pipeline_config(1);
    pcfg.risk.self_trade_prevention = false;  // start disabled, then enable dynamically via update_risk_config
    auto pipe = std::make_unique<core::TradingPipeline<common::SimulatedClock, ManualStrat, NullTransport>>(
        clock, strat, tr, pcfg);
    // Seed a two-sided book (100 / 106) so mid = 103
    (void)pipe->book().add_order(1, protocol::Side::BUY, 100, 50);
    (void)pipe->book().add_order(2, protocol::Side::SELL, 106, 50);
    pipe->refresh_quote();

    // Submit BUY @ 100 and SELL @ 105 while local_stp is off.
    strategy::DecisionBatch b{};
    b.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 10});
    b.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .price_ticks = 105, .qty = 10});
    LLTS_EXPECT_EQ(pipe->submit_decisions(b), 2U);
    const uint64_t buy_id = strat.tracker.working(protocol::Side::BUY)->clord_id;
    const uint64_t sell_id = strat.tracker.working(protocol::Side::SELL)->clord_id;

    // Enable local_stp live (without reset): index must pick up existing open orders.
    risk::RiskLimits g = pcfg.risk;
    g.self_trade_prevention = true;
    g.max_loss_ticks = 20;
    pipe->update_risk_config(g);

    // Replace BUY @ 100 -> 102 WITHOUT setting .side (defaults to Side::NONE): must NOT false-STP!
    strategy::DecisionBatch ok_rep{};
    ok_rep.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .orig_clord_id = buy_id, .price_ticks = 102, .qty = 10});
    LLTS_EXPECT_EQ(pipe->submit_decisions(ok_rep), 1U);
    LLTS_EXPECT_EQ(pipe->stp_rejects(), 0U);

    // Replace SELL @ 105 -> 101 WITHOUT setting .side: crosses BUY's pending_replace_price 102 -> SELF_TRADE!
    strategy::DecisionBatch bad_rep{};
    bad_rep.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .orig_clord_id = sell_id, .price_ticks = 101, .qty = 10});
    LLTS_EXPECT_EQ(pipe->submit_decisions(bad_rep), 0U);
    LLTS_EXPECT_EQ(pipe->stp_rejects(), 1U);
    LLTS_REQUIRE(!strat.rejects.empty());
    LLTS_EXPECT_EQ(strat.rejects.back(), protocol::RejectReason::SELF_TRADE);

    // MARKET BUY while SELL @ 105 rests -> SELF_TRADE!
    strategy::DecisionBatch mkt_stp{};
    mkt_stp.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                  .side = protocol::Side::BUY,
                  .price_ticks = 0,
                  .qty = 5,
                  .tif = exec::OuchTif::IOC,
                  .order_type = exec::OuchOrderType::MARKET});
    LLTS_EXPECT_EQ(pipe->submit_decisions(mkt_stp), 0U);
    LLTS_EXPECT_EQ(pipe->stp_rejects(), 2U);

    // Simulate a losing fill on buy_id at 110 (mid = 103 -> unrealized loss = -70 <= -20) -> trips loss guard!
    uint8_t ep[exec::kOuchExecutedSize];
    const std::size_t en = exec::OuchCodec::encode_executed(
        exec::OuchExecuted{.timestamp_ns = 2'000, .client_order_id = buy_id, .exec_id = 1,
                           .exec_qty = 10, .exec_price_ticks = 110, .leaves_qty = 0, .instrument_id = 1},
        ep, sizeof(ep));
    uint8_t ef[exec::kSoupHeaderSize + exec::kOuchExecutedSize];
    const std::size_t efl = exec::OuchCodec::frame_outbound(ep, en, ef, sizeof(ef));
    LLTS_EXPECT_EQ(pipe->on_exec_wire_bytes(ef, efl), 1U);
    LLTS_EXPECT_TRUE(pipe->kill_switch_tripped());
    LLTS_EXPECT_EQ(pipe->guard_kill_trips(), 1U);

    // Operator widens max_loss_ticks to 100 and clears kill switch -> trading resumes, AND a further
    // drop to mid = 95 (loss = -150 <= -100) trips the loss guard a SECOND time!
    g.max_loss_ticks = 100;
    pipe->update_risk_config(g);
    pipe->clear_kill_switch();
    LLTS_EXPECT_FALSE(pipe->kill_switch_tripped());

    // Live risk limit update via update_risk_config (RCU-style): raise max_order_qty without reset.
    auto rcfg = pipe->oms().config();
    rcfg.max_order_qty = 500;
    pipe->update_risk_config(rcfg);
    LLTS_EXPECT_EQ(pipe->oms().config().max_order_qty, 500);
    LLTS_EXPECT_EQ(pipe->oms().net_position(), 10);  // preserved across live update

    // Move book down to 94 / 96 (mid = 95 -> PnL = -150 <= -100) via an ITCH datagram -> trips again!
    (void)pipe->book().delete_order(1);
    (void)pipe->book().delete_order(2);
    (void)pipe->book().add_order(3, protocol::Side::BUY, 94, 50);
    (void)pipe->book().add_order(4, protocol::Side::SELL, 96, 50);
    uint8_t itch[md::kItchAddOrderSize];
    const std::size_t ilen = md::ItchEncoder::encode_add_order(
        md::ItchAddOrder{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 3'000, .order_ref = 5,
                         .side = protocol::Side::BUY, .shares = 10, .instrument_id = 1, .price_ticks = 94},
        itch, sizeof(itch));
    static constexpr char kS[10] = {'R', 'D', 'V', 'A', 'L', 'I', 'D', '0', '0', '5'};
    uint8_t dgram[md::kMoldUdp64HeaderSize + 2 + md::kItchAddOrderSize];
    md::MoldUdp64PacketBuilder enc(dgram, sizeof(dgram), kS, 1);
    LLTS_REQUIRE(enc.append_message(itch, static_cast<uint16_t>(ilen)));
    (void)pipe->on_md_datagram(dgram, enc.finalize());
    LLTS_EXPECT_TRUE(pipe->kill_switch_tripped());
    LLTS_EXPECT_EQ(pipe->guard_kill_trips(), 2U);
}

// R5-2: CallbackTransport integration with TradingPipeline:
//   (a) ambiguous send failure with an early ACCEPTED + EXECUTED callback still notifies
//       on_order_submitted so OwnOrderTracker attributes the fill with 0 untracked reports;
//   (b) remaining batch decisions after disconnect are refused (OuchRejected TRADING_LOCKED);
//   (c) trip_kill_switch / cancel_all_open when !can_send() does NOT move LIVE orders to PENDING_CANCEL.
LLTS_TEST(rd_r5_callback_transport_disconnect_oms_and_tracker_parity) {
    struct SyncSdk {
        std::optional<exec::GatewayInbox<exec::GatewayFrame, 8>::Callback> cb{};
        bool fail_first_send{true};
        bool emit_early_fill{true};
        unsigned sends{0};
        std::size_t poll_md(uint8_t*, std::size_t) noexcept { return 0; }
        bool send_order_wire(const uint8_t* p, std::size_t n) noexcept {
            ++sends;
            exec::OuchInboundDecoded in{};
            if (n <= exec::kSoupHeaderSize ||
                exec::OuchCodec::decode_inbound(p + exec::kSoupHeaderSize, n - exec::kSoupHeaderSize, in) !=
                    exec::OuchDecodeStatus::OK) {
                return false;
            }
            if (in.type == exec::OuchInboundType::ENTER_ORDER) {
                uint8_t pl[64], fr[96];
                const std::size_t an = exec::OuchCodec::encode_accepted(
                    exec::OuchAccepted{1, in.enter.client_order_id, 100 + sends, in.enter.side, in.enter.qty, 1,
                                       in.enter.price_ticks},
                    pl, sizeof(pl));
                const std::size_t af = exec::OuchCodec::frame_outbound(pl, an, fr, sizeof(fr));
                (void)cb->on_bytes(fr, af);
                if (emit_early_fill) {
                    const std::size_t en = exec::OuchCodec::encode_executed(
                        exec::OuchExecuted{2, in.enter.client_order_id, 900 + sends, in.enter.qty,
                                           in.enter.price_ticks, 0, 1},
                        pl, sizeof(pl));
                    const std::size_t ef = exec::OuchCodec::frame_outbound(pl, en, fr, sizeof(fr));
                    (void)cb->on_bytes(fr, ef);
                }
            }
            return !fail_first_send;
        }
    };
    struct TrackedStrat {
        strategy::OwnOrderTracker<> tracker{};
        int64_t pos{0};
        std::vector<protocol::RejectReason> rejects;
        void reset() noexcept { tracker.reset(); pos = 0; rejects.clear(); }
        void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch&) noexcept {}
        void on_order_submitted(protocol::Side s, uint64_t id, int64_t px, uint32_t q) noexcept {
            tracker.add(s, id, px, q);
        }
        void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
            if (rpt.type == exec::OuchOutboundType::REJECTED) {
                rejects.push_back(rpt.rejected.reason);
            }
            strategy::OwnFill f{};
            if (tracker.on_exec_report(rpt, &f)) {
                pos += f.side == protocol::Side::BUY ? f.qty : -f.qty;
            }
        }
        void on_decision_rejected(const strategy::StrategyDecision&, protocol::RejectReason why) noexcept {
            rejects.push_back(why);  // host-local refusals (none expected here)
        }
    };

    // Case A & B: send_order_wire fails after posting early ACCEPTED + EXECUTED; 2nd decision in batch rejected.
    {
        SyncSdk sdk;
        exec::CallbackTransport<SyncSdk, 8> wire(sdk);
        sdk.cb = wire.callback();
        common::SimulatedClock clock(100);
        TrackedStrat strat;
        auto pipe = std::make_unique<core::TradingPipeline<common::SimulatedClock, TrackedStrat,
                                                           exec::CallbackTransport<SyncSdk, 8>>>(
            clock, strat, wire, phase6_pipeline_config(1));

        strategy::DecisionBatch batch{};
        batch.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 10});
        batch.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .price_ticks = 102, .qty = 10});
        LLTS_EXPECT_EQ(pipe->submit_decisions(batch), 0U);  // 1st send returned false -> sealed; 2nd not sent
        LLTS_EXPECT_EQ(sdk.sends, 1U);
        LLTS_EXPECT_EQ(wire.state(), exec::GatewayState::DISCONNECTED);
        LLTS_REQUIRE(strat.rejects.size() == 1U);
        LLTS_EXPECT_EQ(strat.rejects[0], protocol::RejectReason::TRADING_LOCKED);
        LLTS_EXPECT_EQ(pipe->oms().pending_sell_qty(), 0);  // 2nd order never reserved

        // Drain the accepted prefix: OwnOrderTracker must track the 1st order and attribute its fill!
        while (!wire.drained()) {
            (void)pipe->poll_once();
        }
        LLTS_EXPECT_EQ(strat.tracker.untracked_reports(), 0U);
        LLTS_EXPECT_EQ(strat.pos, 10);
        LLTS_EXPECT_EQ(pipe->oms().net_position(), 10);
    }

    // Case C: trip_kill_switch(true) / cancel_all_open() after disconnect must NOT mutate WORKING -> PENDING_CANCEL.
    {
        SyncSdk sdk;
        sdk.fail_first_send = false;
        sdk.emit_early_fill = false;
        exec::CallbackTransport<SyncSdk, 8> wire(sdk);
        sdk.cb = wire.callback();
        common::SimulatedClock clock(100);
        TrackedStrat strat;
        auto pipe = std::make_unique<core::TradingPipeline<common::SimulatedClock, TrackedStrat,
                                                           exec::CallbackTransport<SyncSdk, 8>>>(
            clock, strat, wire, phase6_pipeline_config(1));

        strategy::DecisionBatch one{};
        one.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .price_ticks = 100, .qty = 10});
        LLTS_EXPECT_EQ(pipe->submit_decisions(one), 1U);
        // Connection is still OPEN (so wire.drained() is false until sealed); poll available reports.
        while (pipe->poll_once() != 0) {
        }
        const uint64_t id = strat.tracker.working(protocol::Side::BUY)->clord_id;
        LLTS_EXPECT_EQ(pipe->oms().find_order(id)->state, core::CoreOrderState::LIVE);

        // Connection drops, then operator calls trip_kill_switch(true): must send 0 and keep WORKING!
        wire.callback().on_disconnect();
        LLTS_EXPECT_EQ(pipe->trip_kill_switch(true), 0U);
        LLTS_EXPECT_TRUE(pipe->kill_switch_tripped());
        LLTS_EXPECT_EQ(pipe->oms().find_order(id)->state, core::CoreOrderState::LIVE);
    }
}

// R5-3 & R5-4: TwapSlicer (passive slices -> IOC replace omitting .side -> MARKET deadline sweep)
// across L3, L2, ExchangeVenue, closed-loop, socket lockstep, and timer-driven run_until().
LLTS_TEST(rd_r5_twap_slicer_passive_to_ioc_to_market_and_timer_consistency) {
    const auto rec = record_synthetic_market(phase6_recording(40'000, 501));
    auto pcfg = phase6_pipeline_config(1);
    pcfg.risk.self_trade_prevention = true;  // verifies IOC replace without .side does not false-STP
    const examples::TwapSlicerConfig tcfg{
        .side = protocol::Side::BUY,
        .target_qty = 60,
        .num_slices = 6,
        .duration_ns = 300'000'000,
        .passive_timeout_ns = 15'000'000,
        .aggressive_slippage_ticks = 1,
        .market_sweep_on_deadline = true,
    };
    const examples::TwapSlicer proto(tcfg);
    const auto lat = latency_measured();

    // 1) QueueVenue L3 & ExchangeVenue under measured latency
    for (int v = 0; v < 2; ++v) {
        if (v == 0) {
            auto bt = std::make_unique<Backtester<examples::TwapSlicer, QueueVenue>>();
            bt->reset(rec, BacktestConfig{pcfg, lat.cfg}, QueueVenueConfig{}, proto);
            bt->run();
            LLTS_EXPECT_EQ(bt->strategy().filled_qty(), bt->pipeline().oms().net_position());
            LLTS_EXPECT_EQ(bt->strategy().filled_qty(), tcfg.target_qty);
            LLTS_EXPECT_EQ(bt->strategy().orders().untracked_reports(), 0U);
            LLTS_EXPECT_EQ(bt->pipeline().oms().active_order_count(), 0U);
            LLTS_EXPECT_GT(bt->strategy().stats().passive_slices, 0U);
        } else {
            auto bt = std::make_unique<Backtester<examples::TwapSlicer, ExchangeVenue>>();
            bt->reset(rec, BacktestConfig{pcfg, lat.cfg}, ExchangeVenueConfig{1}, proto);
            bt->run();
            LLTS_EXPECT_EQ(bt->strategy().filled_qty(), bt->pipeline().oms().net_position());
            LLTS_EXPECT_EQ(bt->strategy().filled_qty(), tcfg.target_qty);
            LLTS_EXPECT_EQ(bt->strategy().orders().untracked_reports(), 0U);
            LLTS_EXPECT_EQ(bt->pipeline().oms().active_order_count(), 0U);
        }
    }

    // 2) Short-deadline MARKET sweep: ensure MARKET order path actually executes and completes target
    {
        examples::TwapSlicerConfig urgent = tcfg;
        urgent.target_qty = 40;
        urgent.duration_ns = 1'000'000;  // 1 ms -> triggers MARKET deadline sweep
        urgent.passive_timeout_ns = 500'000;
        auto bt = std::make_unique<Backtester<examples::TwapSlicer, QueueVenue>>();
        bt->reset(rec, BacktestConfig{pcfg, lat.cfg}, QueueVenueConfig{}, examples::TwapSlicer(urgent));
        bt->run();
        LLTS_EXPECT_GT(bt->strategy().stats().market_sweeps, 0U);
        LLTS_EXPECT_EQ(bt->strategy().filled_qty(), urgent.target_qty);
        LLTS_EXPECT_EQ(bt->pipeline().oms().net_position(), urgent.target_qty);
    }

    // 3) Timer-driven execution via Backtester::run_until() + pipeline().submit_decisions()
    {
        auto bt = std::make_unique<Backtester<examples::TwapSlicer, QueueVenue>>();
        bt->reset(rec, BacktestConfig{pcfg, lat.cfg}, QueueVenueConfig{}, proto);
        uint64_t next_tick = rec.first_ts() + 25'000'000;
        while (bt->run_until(next_tick)) {
            strategy::DecisionBatch out{};
            const auto tob = bt->pipeline().book().top_of_book();
            // Exercise on_timer -> submit_decisions on a non-const strategy via const_cast or pipeline copy:
            // here we verify run_until + submit_decisions works seamlessly at scheduled timer intervals.
            if (tob.has_both() && bt->pipeline().oms().net_position() < tcfg.target_qty &&
                bt->pipeline().oms().active_order_count() == 0) {
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                          .side = protocol::Side::BUY,
                          .price_ticks = 0,
                          .qty = 5,
                          .tif = exec::OuchTif::IOC,
                          .order_type = exec::OuchOrderType::MARKET});
                (void)bt->pipeline().submit_decisions(out);
            }
            next_tick += 25'000'000;
        }
        bt->run();
        LLTS_EXPECT_EQ(bt->strategy().filled_qty(), bt->pipeline().oms().net_position());
        LLTS_EXPECT_GE(bt->strategy().filled_qty(), tcfg.target_qty);
    }

    // 4) Bit-for-bit parity: closed-loop == zero-latency ExchangeVenue == real loopback socket lockstep!
    const auto rec_sm = record_synthetic_market(phase6_recording(8'000, 502));
    const auto cl = run_closed_loop_reference(rec_sm, pcfg, proto);
    const auto zv = run_bt<examples::TwapSlicer, ExchangeVenue>(rec_sm, proto, pcfg, ExchangeVenueConfig{1},
                                                               latency_constant("zero", 0));
    const auto sock = run_socket_lockstep(rec_sm, pcfg, proto);
    LLTS_EXPECT_TRUE(cl.digest.sha == zv.sha);
    LLTS_EXPECT_TRUE(cl.digest.sha == sock.digest.sha);
}

// R5-6: DepthImbalanceTaker exercises HasBookDepthHook (Top-5 levels + sweep_vwap_ticks + MARKET exit),
// dry_run() cache-warming purity, and closed-loop == zero-latency == socket lockstep parity.
LLTS_TEST(rd_r5_depth_imbalance_taker_top5_hook_and_dry_run_purity) {
    const auto rec = record_synthetic_market(phase6_recording(30'000, 503));
    auto pcfg = phase6_pipeline_config(1);
    pcfg.risk.self_trade_prevention = true;
    const examples::DepthImbalanceTaker proto{};
    const auto lat = latency_measured();

    // 1) QueueVenue L3 + ExchangeVenue under measured latency
    {
        auto bt_q = std::make_unique<Backtester<examples::DepthImbalanceTaker, QueueVenue>>();
        bt_q->reset(rec, BacktestConfig{pcfg, lat.cfg}, QueueVenueConfig{}, proto);
        bt_q->run();
        const auto& st = bt_q->strategy().stats();
        LLTS_EXPECT_GT(st.depth_callbacks, 1000U);
        LLTS_EXPECT_GT(st.multi_level_ticks, 500U);
        LLTS_EXPECT_GT(st.entries, 0U);
        LLTS_EXPECT_EQ(bt_q->strategy().strategy_position(), bt_q->pipeline().oms().net_position());
        LLTS_EXPECT_EQ(bt_q->strategy().orders().untracked_reports(), 0U);
        LLTS_EXPECT_LE(std::abs(bt_q->pipeline().oms().net_position()), 30);

        auto bt_e = std::make_unique<Backtester<examples::DepthImbalanceTaker, ExchangeVenue>>();
        bt_e->reset(rec, BacktestConfig{pcfg, lat.cfg}, ExchangeVenueConfig{1}, proto);
        bt_e->run();
        LLTS_EXPECT_GT(bt_e->strategy().stats().multi_level_ticks, 500U);
        LLTS_EXPECT_EQ(bt_e->strategy().strategy_position(), bt_e->pipeline().oms().net_position());
        LLTS_EXPECT_EQ(bt_e->strategy().orders().untracked_reports(), 0U);
    }

    // 2) dry_run() purity with HasBookDepthHook + PipelineRiskGuard: calling dry_run between events
    // must produce the EXACT same digest as running without dry_run!
    {
        auto bt_clean = std::make_unique<Backtester<examples::DepthImbalanceTaker, QueueVenue>>();
        bt_clean->reset(rec, BacktestConfig{pcfg, lat.cfg}, QueueVenueConfig{}, proto);
        bt_clean->run();

        auto bt_warm = std::make_unique<Backtester<examples::DepthImbalanceTaker, QueueVenue>>();
        bt_warm->reset(rec, BacktestConfig{pcfg, lat.cfg}, QueueVenueConfig{}, proto);
        const uint64_t mid_ts = rec.first_ts() + (rec.last_ts() - rec.first_ts()) / 2;
        LLTS_REQUIRE(bt_warm->run_until(mid_ts));
        LLTS_REQUIRE(!rec.md.empty());
        const auto& m0 = rec.md[0];
        (void)bt_warm->pipeline().dry_run(rec.md_bytes.data() + m0.offset, m0.len);
        (void)bt_warm->pipeline().dry_run(rec.md_bytes.data() + m0.offset, m0.len);
        LLTS_EXPECT_EQ(bt_warm->pipeline().dry_runs(), 2U);
        bt_warm->run();
        LLTS_EXPECT_TRUE(bt_clean->digest().sha == bt_warm->digest().sha);
    }

    // 3) Closed-loop == zero-latency ExchangeVenue == socket lockstep parity
    const auto rec_sm = record_synthetic_market(phase6_recording(8'000, 504));
    const auto cl = run_closed_loop_reference(rec_sm, pcfg, proto);
    const auto zv = run_bt<examples::DepthImbalanceTaker, ExchangeVenue>(rec_sm, proto, pcfg, ExchangeVenueConfig{1},
                                                                         latency_constant("zero", 0));
    const auto sock = run_socket_lockstep(rec_sm, pcfg, proto);
    LLTS_EXPECT_TRUE(cl.digest.sha == zv.sha);
    LLTS_EXPECT_TRUE(cl.digest.sha == sock.digest.sha);
}

// The order that closes a position at once is still on its way (a message limit holds it, say): it is not
// taken for the take-profit order, which has to go first.
LLTS_TEST(rd_r5_depth_imbalance_taker_leaves_its_exit_alone) {
    examples::DepthImbalanceTaker s{};
    s.reset();
    uint64_t t = 1'000'000;
    const auto tick = [&](int64_t bid) {
        strategy::DecisionBatch out{};
        s.on_book_update(md::TopOfBook{.bid_price = bid, .bid_qty = 100, .ask_price = bid + 2, .ask_qty = 100}, s.strategy_position(),
                         ++t, out);
        return out;
    };
    const auto sent = [&](uint64_t id, protocol::Side side, protocol::OrderAction what, exec::OuchTif tif) {
        if (what == protocol::OrderAction::NEW) {
            s.on_order_submitted(side, id, 100, 10);
        }
        s.on_order_state({.ts_ns = t, .clord_id = id, .op_clord_id = what == protocol::OrderAction::NEW ? id : 0, .price_ticks = 100,
                          .total_qty = 10, .action = what, .side = side, .tif = tif});
    };
    const auto ends = [&](uint64_t id, bool filled, int64_t px) {
        exec::OuchOutboundDecoded r{};
        r.type = filled ? exec::OuchOutboundType::EXECUTED : exec::OuchOutboundType::CANCELED;
        if (filled) {
            r.executed = {.timestamp_ns = t, .client_order_id = id, .exec_id = id, .exec_qty = 10, .exec_price_ticks = px, .leaves_qty = 0,
                          .instrument_id = 1};
        } else {
            r.canceled = {.timestamp_ns = t, .client_order_id = id, .canceled_qty = 10, .leaves_qty = 0, .reason = 0, .instrument_id = 1};
        }
        s.on_exec_report(r);
    };
    using protocol::OrderAction;
    using protocol::Side;
    sent(1, Side::BUY, OrderAction::NEW, exec::OuchTif::IOC);
    ends(1, true, 100);
    LLTS_REQUIRE(s.strategy_position() == 10);
    LLTS_REQUIRE(tick(100).count == 1U);  // take profit
    sent(2, Side::SELL, OrderAction::NEW, exec::OuchTif::DAY);
    LLTS_EXPECT_EQ(tick(100).count, 0U);
    auto d = tick(90);  // stop loss: the take-profit order goes first
    LLTS_REQUIRE(d.count == 1U && d.items[0].action == strategy::QuoteActionKind::CANCEL_ORDER);
    LLTS_EXPECT_EQ(d.items[0].orig_clord_id, 2U);
    sent(2, Side::SELL, OrderAction::CANCEL, exec::OuchTif::DAY);
    LLTS_EXPECT_EQ(tick(90).count, 0U);
    ends(2, false, 0);
    d = tick(90);
    LLTS_REQUIRE(d.count == 1U && d.items[0].order_type == exec::OuchOrderType::MARKET);
    sent(3, Side::SELL, OrderAction::NEW, exec::OuchTif::IOC);
    for (int i = 0; i < 5; ++i) {
        LLTS_EXPECT_EQ(tick(90).count, 0U);  // it waits
    }
    ends(3, false, 0);  // nothing left to trade with: once more
    d = tick(90);
    LLTS_REQUIRE(d.count == 1U && d.items[0].order_type == exec::OuchOrderType::MARKET);
    sent(4, Side::SELL, OrderAction::NEW, exec::OuchTif::IOC);
    ends(4, true, 90);
    LLTS_EXPECT_EQ(s.strategy_position(), 0);

    // The take-profit order fills while its cancel is on the way: nothing is left to sell.
    sent(5, Side::BUY, OrderAction::NEW, exec::OuchTif::IOC);
    ends(5, true, 100);
    LLTS_REQUIRE(tick(100).count == 1U);
    sent(6, Side::SELL, OrderAction::NEW, exec::OuchTif::DAY);
    d = tick(90);
    LLTS_REQUIRE(d.count == 1U && d.items[0].action == strategy::QuoteActionKind::CANCEL_ORDER);  // after an exit too
    sent(6, Side::SELL, OrderAction::CANCEL, exec::OuchTif::DAY);
    LLTS_EXPECT_EQ(tick(90).count, 0U);
    ends(6, true, 103);
    LLTS_EXPECT_EQ(s.strategy_position(), 0);
    LLTS_EXPECT_EQ(tick(90).count, 0U);

    // A restarted process has the position from the core and has not seen its fills.
    s.reset();
    const auto inherited = [&](int64_t bid) {
        strategy::DecisionBatch out{};
        s.on_book_update(md::TopOfBook{.bid_price = bid, .bid_qty = 1, .ask_price = bid + 2, .ask_qty = 100}, 10, ++t, out);
        return out;
    };
    d = inherited(90);  // reversal
    LLTS_REQUIRE(d.count == 1U && d.items[0].order_type == exec::OuchOrderType::MARKET);
    sent(7, Side::SELL, OrderAction::NEW, exec::OuchTif::IOC);
    LLTS_EXPECT_EQ(inherited(90).count, 0U);
}

namespace {
// Counts what the strategy inside it has open against its position, at every step.
struct ExitWatch {
    examples::DepthImbalanceTaker in{};
    uint64_t oversold{0}, canceled_resting{0}, canceled_ioc{0}, exits{0}, steps{0};
    std::vector<uint64_t> ioc;
    void reset() noexcept { in.reset(); }
    void on_book_update(const md::TopOfBook& tob, int64_t pos, uint64_t now, strategy::DecisionBatch& out) noexcept {
        in.on_book_update(tob, pos, now, out);
        look(pos, out);
    }
    void on_book_depth(const md::BookDepth<5>& d, int64_t pos, uint64_t now, strategy::DecisionBatch& out) noexcept {
        in.on_book_depth(d, pos, now, out);
        look(pos, out);
    }
    void look(int64_t pos, const strategy::DecisionBatch& out) noexcept {
        ++steps;
        int64_t closing = pos == 0 ? 0 : in.orders().total(pos > 0 ? protocol::Side::SELL : protocol::Side::BUY, strategy::leg::kAll).qty;
        for (std::size_t i = 0; i < out.count; ++i) {
            const auto& d = out.items[i];
            if (d.action == strategy::QuoteActionKind::CANCEL_ORDER) {
                const bool own_exit = std::find(ioc.begin(), ioc.end(), d.orig_clord_id) != ioc.end();
                ++(own_exit ? canceled_ioc : canceled_resting);
            } else if (pos != 0) {
                exits += d.order_type == exec::OuchOrderType::MARKET ? 1U : 0U;
                closing += d.qty;
            }
        }
        oversold += pos != 0 && closing > std::abs(pos) ? 1U : 0U;
    }
    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        in.on_order_submitted(side, id, px, qty);
    }
    void on_order_state(const strategy::OrderStateEvent& e) noexcept {
        in.on_order_state(e);
        if (e.action == protocol::OrderAction::NEW && e.tif == exec::OuchTif::IOC) {
            ioc.push_back(e.clord_id);
        }
    }
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept { in.on_exec_report(r); }
    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
        in.on_decision_rejected(d, why);
    }
};
}  // namespace

// Whole runs with orders in flight: the take-profit order goes before the exit is sent, so both together
// never close more than there is; and no exit is canceled.
LLTS_TEST(rd_r5_depth_imbalance_taker_never_closes_more_than_it_has) {
    const auto rec = record_synthetic_market(phase6_recording(30'000, 503));
    auto pc = phase6_pipeline_config(1);
    pc.risk.self_trade_prevention = true;
    for (const auto& lat : {latency_constant("zero", 0), latency_constant("c", 20'000), latency_measured()}) {
        auto bt = std::make_unique<Backtester<ExitWatch, QueueVenue>>();
        bt->reset(rec, BacktestConfig{pc, lat.cfg}, QueueVenueConfig{}, ExitWatch{});
        bt->run();
        const ExitWatch& w = bt->strategy();
        LLTS_EXPECT_EQ(w.oversold, 0U);
        LLTS_EXPECT_EQ(w.canceled_ioc, 0U);
        LLTS_EXPECT_GT(w.canceled_resting, 50U);
        LLTS_EXPECT_GT(w.exits, 50U);
    }
}

// R5-7: MultiLegBacktester supports per-leg QueueVenueConfig (L2_LEVEL + PRORATA) and
// cross-leg trip_kill_switch_all() mid-run via run_until().
LLTS_TEST(rd_r5_multileg_l2_venue_config_and_cross_leg_kill_switch) {
    const auto m = pair_markets(30'000, 505);
    const auto pa = phase6_pipeline_config(1);
    const auto pb = phase6_pipeline_config(2);
    const auto lat = latency_constant("c", 20'000);
    QueueVenueConfig l2{};
    l2.visibility = QueueVisibility::L2_LEVEL;
    l2.cancel = CancelAssumption::PRORATA;

    const std::array<LegConfig, 2> legs{LegConfig{&m.a, pa, lat.cfg, l2}, LegConfig{&m.b, pb, lat.cfg, l2}};
    auto bt = std::make_unique<MultiLegBacktester<examples::PairsSpread, 2>>();
    bt->reset(legs, examples::PairsSpread{});
    const uint64_t kill_ts = m.a.first_ts() + (m.a.last_ts() - m.a.first_ts()) / 3;
    LLTS_REQUIRE(bt->run_until(kill_ts));
    (void)bt->trip_kill_switch_all(true);
    const uint64_t orders_at_kill_0 = bt->pipeline(0).orders_sent();
    const uint64_t orders_at_kill_1 = bt->pipeline(1).orders_sent();
    bt->run();

    LLTS_EXPECT_TRUE(bt->pipeline(0).kill_switch_tripped());
    LLTS_EXPECT_TRUE(bt->pipeline(1).kill_switch_tripped());
    LLTS_EXPECT_EQ(bt->pipeline(0).oms().active_order_count(), 0U);
    LLTS_EXPECT_EQ(bt->pipeline(1).oms().active_order_count(), 0U);
    // Only deferred cancels (if any) may be sent after kill; never any new orders.
    LLTS_EXPECT_EQ(bt->pipeline(0).orders_sent(), orders_at_kill_0);
    LLTS_EXPECT_EQ(bt->pipeline(1).orders_sent(), orders_at_kill_1);
    for (const auto& f : bt->fills(0)) {
        LLTS_EXPECT_LE(f.ts_ns, kill_ts + 100'000);
    }
    for (const auto& f : bt->fills(1)) {
        LLTS_EXPECT_LE(f.ts_ns, kill_ts + 100'000);
    }
}

// ============================================================== round 6: composition & sweep

// R6-1: RiskGuarded<Inner> preserves HasBookDepthHook, resolves omitted REPLACE .side, and catches
// MARKET self-trade when wrapping DepthImbalanceTaker and TwapSlicer.
LLTS_TEST(rd_r6_risk_guarded_depth_and_twap_composition) {
    static_assert(strategy::HasBookDepthHook<examples::RiskGuarded<examples::DepthImbalanceTaker>>);
    static_assert(!strategy::HasBookDepthHook<examples::RiskGuarded<examples::JoinTouchMarketMaker>>);

    const auto rec = record_synthetic_market(phase6_recording(30'000, 601));
    auto pc = phase6_pipeline_config(1);
    pc.risk.self_trade_prevention = true;
    const auto lat = latency_measured();

    // RiskGuarded<DepthImbalanceTaker> receives Top-5 callbacks and enforces position cap.
    {
        examples::RiskGuarded<examples::DepthImbalanceTaker> proto(
            examples::DepthImbalanceTaker{}, examples::RiskGuardConfig{.max_drawdown_ticks = 50'000, .max_position = 20});
        auto bt = std::make_unique<Backtester<examples::RiskGuarded<examples::DepthImbalanceTaker>, QueueVenue>>();
        bt->reset(rec, BacktestConfig{pc, lat.cfg}, QueueVenueConfig{}, proto);
        bt->run();
        LLTS_EXPECT_GT(bt->strategy().inner().stats().multi_level_ticks, 500U);
        LLTS_EXPECT_EQ(bt->strategy().strategy_position(), bt->pipeline().oms().net_position());
        LLTS_EXPECT_EQ(bt->strategy().orders().untracked_reports(), 0U);
        LLTS_EXPECT_LE(std::abs(bt->pipeline().oms().net_position()), 20);
    }
    // RiskGuarded<TwapSlicer> handles IOC REPLACE with omitted .side and MARKET sweep without false STP.
    {
        examples::TwapSlicerConfig tcfg{.side = protocol::Side::BUY, .target_qty = 40, .num_slices = 4,
                                        .duration_ns = 120'000'000, .passive_timeout_ns = 10'000'000};
        examples::RiskGuarded<examples::TwapSlicer> proto(
            examples::TwapSlicer(tcfg), examples::RiskGuardConfig{.max_drawdown_ticks = 50'000, .max_position = 40});
        auto bt = std::make_unique<Backtester<examples::RiskGuarded<examples::TwapSlicer>, ExchangeVenue>>();
        bt->reset(rec, BacktestConfig{pc, lat.cfg}, ExchangeVenueConfig{1}, proto);
        bt->run();
        LLTS_EXPECT_EQ(bt->strategy().strategy_position(), bt->pipeline().oms().net_position());
        LLTS_EXPECT_EQ(bt->strategy().inner().filled_qty(), 40);
        LLTS_EXPECT_EQ(bt->strategy().orders().untracked_reports(), 0U);
    }
}

// R6-2: MultiLegBacktester HasLegDepthHook + downsizing REPLACE to <= cum_qty cancels cleanly
// on both venues and releases all OMS exposure.
LLTS_TEST(rd_r6_multileg_depth_hook_and_replace_down_to_cancel) {
    // 1) MultiLegBacktester HasLegDepthHook
    struct DepthCoord {
        std::array<uint64_t, 2> depth_ticks{};
        std::array<uint64_t, 2> multi_lvl{};
        void reset() noexcept { depth_ticks = {}; multi_lvl = {}; }
        void on_leg_book(std::size_t, const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch&,
                         LegRouter&) noexcept {}
        void on_leg_depth(std::size_t leg, const md::BookDepth<5>& d, int64_t, uint64_t,
                          strategy::DecisionBatch&, LegRouter&) noexcept {
            ++depth_ticks[leg];
            if (d.bid_levels > 1 || d.ask_levels > 1) {
                ++multi_lvl[leg];
            }
        }
        void on_leg_exec(std::size_t, const exec::OuchOutboundDecoded&, LegRouter&) noexcept {}
        void on_leg_submitted(std::size_t, protocol::Side, uint64_t, int64_t, uint32_t) noexcept {}
        void on_leg_rejected(std::size_t, const strategy::StrategyDecision&, protocol::RejectReason) noexcept {}
    };
    static_assert(HasLegDepthHook<DepthCoord>);
    const auto m = pair_markets(5'000, 602);
    const std::array<LegConfig, 2> legs{LegConfig{&m.a, phase6_pipeline_config(1), latency_constant("z", 0).cfg},
                                        LegConfig{&m.b, phase6_pipeline_config(2), latency_constant("z", 0).cfg}};
    auto ml = std::make_unique<MultiLegBacktester<DepthCoord, 2>>();
    ml->reset(legs, DepthCoord{});
    ml->run();
    LLTS_EXPECT_GT(ml->coordinator().depth_ticks[0], 100U);
    LLTS_EXPECT_GT(ml->coordinator().depth_ticks[1], 100U);
    LLTS_EXPECT_GT(ml->coordinator().multi_lvl[0], 50U);
    LLTS_EXPECT_GT(ml->coordinator().multi_lvl[1], 50U);

    // 2) Downsize REPLACE to qty <= cum_qty -> venue emits CANCELED on orig_clord_id; OMS releases exposure.
    DualVenuePair dv({{protocol::Side::SELL, 100, 10}});
    // BUY 25 @ 100 -> fills 10 immediately, 15 rests.
    dv.client(frame_enter(701, protocol::Side::BUY, 100, 25, exec::OuchTif::DAY));
    LLTS_EXPECT_EQ(dv.sim_sink.filled(701), 10);
    LLTS_EXPECT_EQ(dv.q_sink.filled(701), 10);
    // Replace 701 -> 702 with new total qty = 10 (<= cum_qty 10) -> cancels remaining 15 on both venues!
    dv.client(frame_replace(701, 702, 100, 10, exec::OuchTif::DAY));
    LLTS_EXPECT_EQ(dv.sim_sink.count(exec::OuchOutboundType::CANCELED, 701), 1U);
    LLTS_EXPECT_EQ(dv.q_sink.count(exec::OuchOutboundType::CANCELED, 701), 1U);
    LLTS_EXPECT_EQ(dv.ex.best_bid().price_ticks, 0);

    // Verify OMS transitions PENDING_REPLACE + CANCELED(orig) cleanly with 0 leaked exposure!
    exec::OrderStateMachine<> oms(phase6_pipeline_config(1).risk);
    LLTS_EXPECT_EQ(oms.submit_new(701, 1, protocol::Side::BUY, 100, 25, 100), protocol::RejectReason::NONE);
    for (const auto& r : dv.sim_sink.reports) {
        if (r.type == exec::OuchOutboundType::CANCELED) {
            // Submit replace before applying the resulting CANCELED report (simulating real wire order).
            LLTS_EXPECT_EQ(oms.request_replace(701, 702, 100, 10, 100), protocol::RejectReason::NONE);
        }
        (void)oms.on_ouch_outbound(r);
    }
    LLTS_EXPECT_EQ(oms.net_position(), 10);
    LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0);
    LLTS_EXPECT_EQ(oms.active_order_count(), 0U);
}

// R6-3: Multi-seed x multi-venue sweep for Round 5/6 strategies (TwapSlicer, DepthImbalanceTaker,
// RiskGuarded<DepthImbalanceTaker>) across L3, L2 pro-rata, L2 front, and ExchangeVenue under
// measured latency + local_stp = true, plus zero-latency closed-loop parity.
LLTS_TEST(rd_r6_full_sweep_new_strategies_seeds_venues) {
    const auto lat = latency_measured();
    QueueVenueConfig l2_pro{};
    l2_pro.visibility = QueueVisibility::L2_LEVEL;
    l2_pro.cancel = CancelAssumption::PRORATA;
    QueueVenueConfig l2_front{};
    l2_front.visibility = QueueVisibility::L2_LEVEL;
    l2_front.cancel = CancelAssumption::FRONT;
    std::size_t runs = 0;

    for (const uint64_t seed : {0xD4ULL, 0xE5ULL, 0xF6ULL}) {
        const auto rec = record_synthetic_market(phase6_recording(30'000, seed));
        auto pc = phase6_pipeline_config(1);
        pc.risk.self_trade_prevention = true;

        auto sweep = [&](const auto& proto, int64_t pos_bound) {
            using S = std::decay_t<decltype(proto)>;
            auto check_one = [&](const auto& vcfg, bool is_full) {
                if (is_full) {
                    auto bt = std::make_unique<Backtester<S, ExchangeVenue>>();
                    bt->reset(rec, BacktestConfig{pc, lat.cfg}, ExchangeVenueConfig{1}, proto);
                    bt->run();
                    const auto& trk = bt->strategy().orders();
                    const auto& oms = bt->pipeline().oms();
                    LLTS_EXPECT_EQ(trk.size(), oms.active_order_count());
                    LLTS_EXPECT_EQ(trk.total(protocol::Side::BUY, strategy::leg::kCurrent).qty, oms.pending_buy_qty());
                    LLTS_EXPECT_EQ(trk.total(protocol::Side::SELL, strategy::leg::kCurrent).qty, oms.pending_sell_qty());
                    LLTS_EXPECT_LE(std::abs(oms.net_position()), pos_bound);
                    LLTS_EXPECT_EQ(trk.untracked_reports(), 0U);
                    ++runs;
                } else {
                    auto bt = std::make_unique<Backtester<S, QueueVenue>>();
                    bt->reset(rec, BacktestConfig{pc, lat.cfg}, vcfg, proto);
                    bt->run();
                    const auto& trk = bt->strategy().orders();
                    const auto& oms = bt->pipeline().oms();
                    LLTS_EXPECT_EQ(trk.size(), oms.active_order_count());
                    LLTS_EXPECT_EQ(trk.total(protocol::Side::BUY, strategy::leg::kCurrent).qty, oms.pending_buy_qty());
                    LLTS_EXPECT_EQ(trk.total(protocol::Side::SELL, strategy::leg::kCurrent).qty, oms.pending_sell_qty());
                    LLTS_EXPECT_LE(std::abs(oms.net_position()), pos_bound);
                    LLTS_EXPECT_EQ(trk.untracked_reports(), 0U);
                    ++runs;
                }
            };
            check_one(QueueVenueConfig{}, false);
            check_one(l2_pro, false);
            check_one(l2_front, false);
            check_one(QueueVenueConfig{}, true);

            const auto cl = run_closed_loop_reference(rec, pc, proto);
            auto bt_z = std::make_unique<Backtester<S, ExchangeVenue>>();
            bt_z->reset(rec, BacktestConfig{pc, latency_constant("zero", 0).cfg}, ExchangeVenueConfig{1}, proto);
            bt_z->run();
            LLTS_EXPECT_TRUE(cl.digest.sha == bt_z->digest().sha);
        };

        sweep(examples::TwapSlicer{examples::TwapSlicerConfig{.target_qty = 40, .num_slices = 4,
                                                              .duration_ns = 150'000'000,
                                                              .passive_timeout_ns = 15'000'000}},
              40);
        sweep(examples::DepthImbalanceTaker{}, 30);
        sweep(examples::RiskGuarded<examples::DepthImbalanceTaker>{
                  examples::DepthImbalanceTaker{},
                  examples::RiskGuardConfig{.max_drawdown_ticks = 50'000, .max_position = 20}},
              20);
    }
    std::printf("  %zu R6 sweep runs passed (3 seeds x 3 strategies x 4 venues + zero-latency closed-loop parity)\n",
                runs);
}

LLTS_TEST_MAIN()
