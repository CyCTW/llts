// RD user validation: example strategies written only from the public docs, run through the
// backtester (L3 queue venue / full-visibility venue) and the Phase 1 closed loop, plus
// regression tests for every framework issue the exercise found (docs/rd-user-validation.md).

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "examples/strategies/cross_venue_arb.hpp"
#include "examples/strategies/ema_momentum_taker.hpp"
#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/pairs_spread.hpp"
#include "examples/strategies/risk_guarded.hpp"
#include "llts/backtest/multi_leg.hpp"
#include "llts/backtest/socket_lockstep.hpp"
#include "llts/backtest/study.hpp"
#include "llts/strategy/own_order_tracker.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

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
                                 exec::StpMode stp = exec::StpMode::CANCEL_NEWEST) {
    uint8_t p[exec::kOuchEnterOrderSize];
    const std::size_t n = exec::OuchCodec::encode_enter(
        exec::OuchEnterOrder{.client_order_id = clord, .side = s, .qty = q, .instrument_id = 1, .price_ticks = px,
                             .tif = tif, .order_type = exec::OuchOrderType::LIMIT, .stp_mode = stp,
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
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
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
    explicit PipeRig(core::PipelineConfig pc = {}) {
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
    core::PipelineConfig pc{};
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

// Every decision that never reaches the wire is reported through on_decision_rejected.
LLTS_TEST(rd_r1_local_rejects_reach_the_strategy) {
    core::PipelineConfig pc{};
    pc.risk.max_long_pos = 10;
    PipeRig r(pc);
    // 1) position limit: 11 > max_long 10
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 99, .qty = 11});
    // 2) accepted
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 98, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.rejected.size() == 1U);
    LLTS_EXPECT_TRUE(r.strat.rejected[0].second == protocol::RejectReason::RISK_LIMIT);
    LLTS_REQUIRE(r.strat.submitted.size() == 1U);
    const uint64_t id = r.strat.submitted[0];
    // 3) replace sent, 4) second change while the first is in flight -> THROTTLED (not sent)
    r.strat.next.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = protocol::Side::BUY,
                       .orig_clord_id = id, .price_ticks = 97, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .side = protocol::Side::BUY,
                       .orig_clord_id = id, .price_ticks = 0, .qty = 0});
    r.tick();
    LLTS_REQUIRE(r.strat.rejected.size() == 2U);
    LLTS_EXPECT_TRUE(r.strat.rejected[1].second == protocol::RejectReason::THROTTLED);
    LLTS_EXPECT_TRUE(r.strat.rejected[1].first.action == strategy::QuoteActionKind::CANCEL_ORDER);
    // 5) kill switch
    r.pipe->oms().trip_kill_flag();
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                       .price_ticks = 105, .qty = 1});
    r.tick();
    LLTS_REQUIRE(r.strat.rejected.size() == 3U);
    LLTS_EXPECT_TRUE(r.strat.rejected[2].second == protocol::RejectReason::KILL_SWITCH);
    LLTS_EXPECT_EQ(r.out.size(), 2U);  // only the accepted NEW and the first REPLACE hit the wire
}

// Found by the POST_ONLY market maker under measured latency: the venue rejects a NEW order
// (maker-only would cross) after the strategy already sent a replace for it. The OMS ignored
// REJECTED in PENDING_REPLACE / PENDING_CANCEL -> ghost WORKING order, exposure leaked, and after
// a few hundred ms every new quote failed RISK_LIMIT (strategy silently stopped quoting).
LLTS_TEST(rd_r1_oms_new_reject_while_change_in_flight_releases_exposure) {
    for (int variant = 0; variant < 2; ++variant) {
        exec::OrderStateMachine<> oms(exec::PreTradeRiskConfig{});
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
    const auto& trk = bt->strategy().tracker();
    r.ledger_consistent = pos == r.final_pos && trk.live_count() == oms.active_order_count() &&
                          trk.working_qty(protocol::Side::BUY) == oms.pending_buy_qty() &&
                          trk.working_qty(protocol::Side::SELL) == oms.pending_sell_qty() &&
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
            LLTS_EXPECT_TRUE(bt->strategy().tracker().live_count() == 0U);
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
    LLTS_EXPECT_TRUE(r.strat.rejected.back().second == protocol::RejectReason::KILL_SWITCH);
}

// PipelineRiskGuard::local_stp: a NEW / REPLACE that would trade with our own opposite order is
// refused locally (SELF_TRADE); an order with a replace in flight counts at both prices.
LLTS_TEST(rd_r2_local_stp_guard) {
    core::PipelineConfig pc{};
    pc.guard.local_stp = true;
    PipeRig r(pc);
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                       .price_ticks = 100, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 100, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.submitted.size() == 1U);
    LLTS_REQUIRE(r.strat.rejected.size() == 1U);
    LLTS_EXPECT_TRUE(r.strat.rejected[0].second == protocol::RejectReason::SELF_TRADE);
    const uint64_t ask = r.strat.submitted[0];
    feed(*r.pipe, accepted(ask, protocol::Side::SELL, 100, 5));
    // move the ask up to 103 (in flight), then a bid at 101 still crosses the old price 100
    r.strat.next.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = protocol::Side::SELL,
                       .orig_clord_id = ask, .price_ticks = 103, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 101, .qty = 5});
    r.tick();
    LLTS_REQUIRE(r.strat.rejected.size() == 2U);
    LLTS_EXPECT_TRUE(r.strat.rejected[1].second == protocol::RejectReason::SELF_TRADE);
    const uint64_t ask2 = r.frame(1).replace.new_client_order_id;
    feed(*r.pipe, replaced(ask, ask2, 103, 5));
    // replace landed: 101 is now fine, 103 is not
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 101, .qty = 5});
    r.strat.next.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                       .price_ticks = 103, .qty = 5});
    r.tick();
    LLTS_EXPECT_EQ(r.strat.submitted.size(), 2U);
    LLTS_REQUIRE(r.strat.rejected.size() == 3U);
    LLTS_EXPECT_TRUE(r.strat.rejected[2].second == protocol::RejectReason::SELF_TRADE);
    LLTS_EXPECT_EQ(r.pipe->stp_rejects(), 3U);
}

// PipelineRiskGuard::max_loss_ticks trips the kill switch and leaves no open order;
// max_msgs_per_sec caps NEW + REPLACE traffic.
LLTS_TEST(rd_r2_loss_and_rate_guards_in_backtest) {
    const auto rec = record_synthetic_market(phase6_recording(120'000, 0xD5'0004ULL));
    const auto lat = latency_measured();
    {
        BacktestConfig cfg{};
        cfg.pipeline = phase6_pipeline_config(1);
        cfg.pipeline.guard.max_loss_ticks = 1'500;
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
        LLTS_EXPECT_GT(bt->strategy().stats().local_rejects, 0U);
    }
    {
        BacktestConfig cfg{};
        cfg.pipeline = phase6_pipeline_config(1);
        cfg.pipeline.guard.max_msgs_per_sec = 2'000;
        cfg.pipeline.guard.burst = 20;
        cfg.latency = lat.cfg;
        auto bt = std::make_unique<Backtester<examples::JoinTouchMarketMaker, QueueVenue>>();
        bt->reset(rec, cfg, QueueVenueConfig{}, examples::JoinTouchMarketMaker{});
        bt->run();
        const auto& p = bt->pipeline();
        const double secs = static_cast<double>(rec.last_ts() - rec.first_ts()) / 1e9;
        const auto& st = bt->strategy().stats();
        const double sent_new_replace = static_cast<double>(st.new_orders + st.replaces - st.local_rejects);
        std::printf("  rate guard: %.2f s of market, NEW+REPLACE sent <= %.0f (limit %.0f + burst), throttled=%llu\n",
                    secs, sent_new_replace, 2'000.0 * secs, static_cast<unsigned long long>(p.rate_throttled()));
        LLTS_EXPECT_GT(p.rate_throttled(), 0U);
        LLTS_EXPECT_LE(sent_new_replace, 2'000.0 * secs + 20.0 + 1.0);
        LLTS_EXPECT_TRUE(bt->strategy().tracker().live_count() == p.oms().active_order_count());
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
    LLTS_EXPECT_EQ(bt2->strategy().tracker().live_count(), 0U);
}

// Backtest -> paper trading consistency: the same strategies over real loopback UDP + TCP,
// lock-stepped, give the same SHA-256 and fills as the closed loop / zero-latency backtest.
LLTS_TEST(rd_r2_socket_paper_trading_equals_closed_loop) {
    const auto rec = record_synthetic_market(phase6_recording(20'000, 0xD5'0006ULL));
    auto pc = phase6_pipeline_config(1);
    pc.guard.local_stp = true;
    pc.guard.max_msgs_per_sec = 50'000;
    pc.guard.burst = 50;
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
        pc.guard.local_stp = true;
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

LLTS_TEST_MAIN()
