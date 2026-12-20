// Phase 6: deterministic microstructure backtester, queue-position model, latency model, markout.
//
//   - recording: deterministic, save/load round trip
//   - cross-validation: Backtester<ExchangeVenue> at zero latency == Phase 1 closed loop (SHA-256,
//     every fill), for the market maker and the taker
//   - determinism: same input + config -> bit-identical SHA-256 (queue venue, empirical latencies)
//   - queue model unit cases: join behind displayed qty, L3 exact cancels, L2 front/back/prorata,
//     trade-through, aggressive take + virtual consumption, self-trade prevention
//   - latency: an order is matched against the book at ARRIVAL time
//   - markout: hand-computed values

#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "llts/backtest/backtester.hpp"
#include "llts/backtest/exchange_venue.hpp"
#include "llts/backtest/market_recording.hpp"
#include "llts/backtest/markout.hpp"
#include "llts/backtest/queue_venue.hpp"
#include "llts/backtest/scenarios.hpp"
#include "llts/strategy/imbalance_taker.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

RecordingConfig small_recording(uint64_t steps, uint64_t seed) {
    RecordingConfig rc{};
    rc.steps = steps;
    rc.flow.seed = seed;
    rc.timing_seed = seed ^ 0xABCDULL;
    return rc;
}

core::PipelineConfig mm_pcfg() { return phase6_pipeline_config(1); }
core::PipelineConfig taker_pcfg() { return phase6_pipeline_config(2, exec::OuchTif::IOC); }

std::string hex(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return std::string(h);
}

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

// ---- hand-built ITCH recordings for queue-model unit cases ----
struct ItchScript {
    MarketRecording rec{};
    uint64_t seq{1};

    ItchScript() {
        rec.instrument_id = 1;
        rec.min_px = 90;
        rec.max_px = 110;
    }
    void datagram(uint64_t ts, const std::vector<std::vector<uint8_t>>& msgs) {
        uint8_t pkt[1500];
        static constexpr char kS[10] = {'T', 'E', 'S', 'T', 'S', 'E', 'S', 'S', '0', '1'};
        md::MoldUdp64PacketBuilder b(pkt, sizeof(pkt), kS, seq);
        for (const auto& m : msgs) {
            (void)b.append_message(m.data(), static_cast<uint16_t>(m.size()));
        }
        const std::size_t n = b.finalize();
        rec.md.push_back(MdRecord{ts, static_cast<uint32_t>(rec.md_bytes.size()), static_cast<uint16_t>(n),
                                  static_cast<uint16_t>(msgs.size())});
        rec.md_bytes.insert(rec.md_bytes.end(), pkt, pkt + n);
        seq += msgs.size();
        rec.tape.push_back(FlowOp{.ts_ns = ts});  // first_ts()/last_ts() bookkeeping only
    }
    static std::vector<uint8_t> add(uint64_t ref, protocol::Side s, int64_t px, uint32_t q) {
        std::vector<uint8_t> m(md::kItchAddOrderSize);
        (void)md::ItchEncoder::encode_add_order(
            md::ItchAddOrder{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref, .side = s,
                             .shares = q, .instrument_id = 1, .price_ticks = px},
            m.data(), m.size());
        return m;
    }
    static std::vector<uint8_t> exec(uint64_t ref, uint32_t q) {
        std::vector<uint8_t> m(md::kItchOrderExecutedSize);
        (void)md::ItchEncoder::encode_order_executed(
            md::ItchOrderExecuted{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref,
                                  .executed_shares = q, .match_number = 1},
            m.data(), m.size());
        return m;
    }
    static std::vector<uint8_t> cancel(uint64_t ref, uint32_t q) {
        std::vector<uint8_t> m(md::kItchOrderCancelSize);
        (void)md::ItchEncoder::encode_order_cancel(
            md::ItchOrderCancel{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref,
                                .canceled_shares = q},
            m.data(), m.size());
        return m;
    }
    static std::vector<uint8_t> del(uint64_t ref) {
        std::vector<uint8_t> m(md::kItchOrderDeleteSize);
        (void)md::ItchEncoder::encode_order_delete(
            md::ItchOrderDelete{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref},
            m.data(), m.size());
        return m;
    }
};

struct TestSink {
    std::vector<FillRecord> fills;
    uint64_t md{0};
    uint64_t exec{0};
    std::vector<exec::OuchOutboundDecoded> reports;
    void emit_md(uint64_t, const uint8_t*, std::size_t) { ++md; }
    void emit_exec(uint64_t, const uint8_t* d, std::size_t n) {
        ++exec;
        exec::OuchOutboundDecoded r{};
        if (exec::OuchCodec::decode_outbound(d + exec::kSoupHeaderSize, n - exec::kSoupHeaderSize, r) ==
            exec::OuchDecodeStatus::OK) {
            reports.push_back(r);
        }
    }
    void on_fill(const FillRecord& f) { fills.push_back(f); }
    void on_mid(uint64_t, int64_t) {}
    [[nodiscard]] int64_t filled() const {
        int64_t q = 0;
        for (const auto& f : fills) {
            q += f.qty;
        }
        return q;
    }
};

std::vector<uint8_t> enter_frame(uint64_t clord, protocol::Side s, int64_t px, uint32_t q,
                                 exec::OuchTif tif = exec::OuchTif::DAY) {
    uint8_t p[exec::kOuchEnterOrderSize];
    const std::size_t n = exec::OuchCodec::encode_enter(
        exec::OuchEnterOrder{.client_order_id = clord, .side = s, .qty = q, .instrument_id = 1, .price_ticks = px,
                             .tif = tif, .order_type = exec::OuchOrderType::LIMIT, .stp_mode = exec::StpMode::CANCEL_NEWEST,
                             .strategy_id = 1, .firm_id = 1, .account_id = 1},
        p, sizeof(p));
    std::vector<uint8_t> f(exec::kSoupHeaderSize + n);
    (void)exec::OuchCodec::frame_inbound(p, n, f.data(), f.size());
    return f;
}

// Queue case: our bid joins at 100 behind A(30) and B(20); then C(40) joins behind us.
// Market then cancels 25 shares at the level and executes 30.
//   L3: cancel of A (ahead) -> ahead 25 ; exec of A's remaining 5 + B 20 -> ahead 0 ; exec of C (behind) -> fill
int64_t run_queue_case(QueueVisibility vis, CancelAssumption ca, uint64_t cancel_ref, uint32_t cancel_qty,
                       uint64_t exec_ref, uint32_t exec_qty) {
    ItchScript s;
    s.datagram(1000, {ItchScript::add(1, protocol::Side::BUY, 100, 30), ItchScript::add(2, protocol::Side::BUY, 100, 20),
                      ItchScript::add(9, protocol::Side::SELL, 105, 50)});
    s.datagram(3000, {ItchScript::add(3, protocol::Side::BUY, 100, 40)});
    s.datagram(4000, {ItchScript::cancel(cancel_ref, cancel_qty)});
    s.datagram(5000, {ItchScript::exec(exec_ref, exec_qty)});
    QueueVenue v;
    v.reset(s.rec, QueueVenueConfig{.visibility = vis, .cancel = ca, .strategy_id = 1, .client_firm_id = 1});
    TestSink sink;
    v.process_market_event(sink);  // t=1000
    const auto f = enter_frame(77, protocol::Side::BUY, 100, 10);
    v.process_client_frame(2000, f.data(), f.size(), sink);
    while (v.has_market_event()) {
        v.process_market_event(sink);
    }
    return sink.filled();
}

}  // namespace

LLTS_TEST(phase6_recording_deterministic_and_file_roundtrip) {
    const auto a = record_synthetic_market(small_recording(20'000, 42));
    const auto b = record_synthetic_market(small_recording(20'000, 42));
    const auto c = record_synthetic_market(small_recording(20'000, 43));
    LLTS_EXPECT_TRUE(a.digest() == b.digest());
    LLTS_EXPECT_TRUE(a.digest() != c.digest());
    LLTS_EXPECT_GT(a.itch_msgs, 20'000ULL);
    LLTS_EXPECT_GE(a.md.size(), 20'000ULL - 4'000ULL);
    const std::string path = "/tmp/llts_phase6_rec_test.bin";
    LLTS_REQUIRE(a.save(path));
    MarketRecording l{};
    LLTS_REQUIRE(l.load(path));
    LLTS_EXPECT_TRUE(l.digest() == a.digest());
    std::remove(path.c_str());
    std::printf("  recording: %zu tape ops, %zu datagrams, %llu ITCH msgs, px [%lld, %lld], %.1f ms of market\n",
                a.tape.size(), a.md.size(), static_cast<unsigned long long>(a.itch_msgs),
                static_cast<long long>(a.min_px), static_cast<long long>(a.max_px),
                static_cast<double>(a.last_ts() - a.first_ts()) / 1e6);
}

LLTS_TEST(phase6_crossval_full_visibility_zero_latency_equals_phase1_closed_loop) {
    const auto rec = record_synthetic_market(small_recording(60'000, 7));
    // market maker
    {
        const strategy::InventorySkewedMarketMaker mm(phase6_mm_config());
        const auto ref = run_closed_loop_reference(rec, mm_pcfg(), mm);
        Backtester<strategy::InventorySkewedMarketMaker, ExchangeVenue> bt;
        BacktestConfig cfg{};
        cfg.pipeline = mm_pcfg();
        bt.reset(rec, cfg, ExchangeVenueConfig{.strategy_id = mm_pcfg().strategy_id}, mm);
        bt.run();
        const auto d = bt.digest();
        std::printf("  MM    closed-loop sha=%s fills=%llu qty=%lld pos=%lld orders=%llu\n", hex(ref.digest.sha).c_str(),
                    static_cast<unsigned long long>(ref.digest.fills), static_cast<long long>(ref.digest.fill_qty),
                    static_cast<long long>(ref.digest.position), static_cast<unsigned long long>(ref.digest.orders_sent));
        std::printf("  MM    backtester  sha=%s fills=%llu qty=%lld pos=%lld orders=%llu\n", hex(d.sha).c_str(),
                    static_cast<unsigned long long>(d.fills), static_cast<long long>(d.fill_qty),
                    static_cast<long long>(d.position), static_cast<unsigned long long>(d.orders_sent));
        LLTS_EXPECT_GT(ref.digest.fills, 100ULL);
        LLTS_EXPECT_TRUE(d.sha == ref.digest.sha);
        LLTS_EXPECT_TRUE(same_fills(bt.fills(), ref.fills));
        LLTS_EXPECT_EQ(d.position, ref.digest.position);
        LLTS_EXPECT_EQ(d.cash_ticks, ref.digest.cash_ticks);
    }
    // taker (IOC, aggressive fills)
    {
        const strategy::ImbalanceTaker tk(phase6_taker_config());
        const auto ref = run_closed_loop_reference(rec, taker_pcfg(), tk);
        Backtester<strategy::ImbalanceTaker, ExchangeVenue> bt;
        BacktestConfig cfg{};
        cfg.pipeline = taker_pcfg();
        bt.reset(rec, cfg, ExchangeVenueConfig{.strategy_id = 2}, tk);
        bt.run();
        const auto d = bt.digest();
        std::printf("  TAKER closed-loop fills=%llu backtester fills=%llu (aggr %llu) %s\n",
                    static_cast<unsigned long long>(ref.digest.fills), static_cast<unsigned long long>(d.fills),
                    static_cast<unsigned long long>(bt.stats().aggressive_fills),
                    d.sha == ref.digest.sha ? "BIT-IDENTICAL" : "MISMATCH");
        LLTS_EXPECT_GT(ref.digest.fills, 10ULL);
        LLTS_EXPECT_TRUE(d.sha == ref.digest.sha);
        LLTS_EXPECT_TRUE(same_fills(bt.fills(), ref.fills));
        LLTS_EXPECT_GT(bt.stats().aggressive_fills, 0ULL);
    }
}

LLTS_TEST(phase6_queue_backtest_bit_identical_reruns_with_latency) {
    const auto rec = record_synthetic_market(small_recording(60'000, 11));
    const strategy::InventorySkewedMarketMaker mm(phase6_mm_config());
    BacktestConfig cfg{};
    cfg.pipeline = mm_pcfg();
    cfg.latency.md = presets::md_phase4_open_loop(5'000);
    cfg.latency.order = presets::t2t_phase3_default(5'000);
    cfg.latency.exec = presets::md_phase4_open_loop(5'000);
    std::vector<common::Sha256::Digest> shas;
    for (int run = 0; run < 3; ++run) {
        Backtester<strategy::InventorySkewedMarketMaker, QueueVenue> bt;
        bt.reset(rec, cfg, QueueVenueConfig{}, mm);
        bt.run();
        shas.push_back(bt.digest().sha);
        if (run == 0) {
            std::printf("  L3 queue + phase3/4 latencies: events=%llu fills=%llu (passive %llu aggr %llu) qty=%lld "
                        "order-lat mean=%llu ns md-lat mean=%llu ns sha=%s\n",
                        static_cast<unsigned long long>(bt.stats().market_events),
                        static_cast<unsigned long long>(bt.fills().size()),
                        static_cast<unsigned long long>(bt.stats().passive_fills),
                        static_cast<unsigned long long>(bt.stats().aggressive_fills),
                        static_cast<long long>(bt.stats().fill_qty),
                        static_cast<unsigned long long>(bt.stats().order_latency_mean_ns),
                        static_cast<unsigned long long>(bt.stats().md_latency_mean_ns), hex(shas[0]).c_str());
            LLTS_EXPECT_GT(bt.fills().size(), 50ULL);
            LLTS_EXPECT_EQ(bt.venue().stats().unknown_refs, 0ULL);
        }
    }
    LLTS_EXPECT_TRUE(hex(shas[0]) == "9c0fa3f815ae5d512f4f463e1bd4f82c12624edfac78c48b326e3c5a436c1034");
    LLTS_EXPECT_TRUE(shas[0] == shas[1]);
    LLTS_EXPECT_TRUE(shas[1] == shas[2]);
    // a different latency seed must change the outcome (the latency model is actually used)
    cfg.latency.seed ^= 0xFFFFULL;
    Backtester<strategy::InventorySkewedMarketMaker, QueueVenue> bt;
    bt.reset(rec, cfg, QueueVenueConfig{}, mm);
    bt.run();
    LLTS_EXPECT_TRUE(bt.digest().sha != shas[0]);
}

// Phase 6 finding, end to end: market maker re-quoting every 20 us over a 400 us order link.
// Before the OMS fix, 35,058 of 37,589 REPLACEs got UNKNOWN_ORDER: 32,641 named an already
// replaced id, 2,417 a filled id. Now the OMS keeps one change in flight per order; the
// only UNKNOWN_ORDER rejects left are replaces that genuinely crossed a fill, and the OMS
// attributes every one of them to an order it already holds as terminal.
LLTS_TEST(phase6_chained_replaces_under_latency_no_late_unknown_order) {
    const auto rec = record_synthetic_market(small_recording(60'000, 11));
    const strategy::InventorySkewedMarketMaker mm(phase6_mm_config());
    BacktestConfig cfg{};
    cfg.pipeline = mm_pcfg();
    cfg.latency.md = LatencyDistribution::constant(100'000);
    cfg.latency.order = LatencyDistribution::constant(400'000);
    cfg.latency.exec = LatencyDistribution::constant(100'000);
    Backtester<strategy::InventorySkewedMarketMaker, QueueVenue> bt;
    bt.reset(rec, cfg, QueueVenueConfig{}, mm);
    bt.run();
    const auto& v = bt.venue().stats();
    const auto& oms = bt.pipeline().oms();
    std::printf("  400 us link: replaces=%llu venue UNKNOWN_ORDER (replace %llu, cancel %llu) deferred=%llu "
                "late(benign)=%llu unattributed=%llu/%llu fills=%zu\n",
                static_cast<unsigned long long>(v.own_replaces), static_cast<unsigned long long>(v.own_replace_unknown),
                static_cast<unsigned long long>(v.own_cancel_unknown),
                static_cast<unsigned long long>(oms.changes_deferred()),
                static_cast<unsigned long long>(oms.late_change_rejects()),
                static_cast<unsigned long long>(oms.unattributed_rejects()),
                static_cast<unsigned long long>(oms.unattributed_reports()), bt.fills().size());
    LLTS_EXPECT_GT(oms.changes_deferred(), 1'000ULL);  // the chained-replace timing really occurred
    LLTS_EXPECT_EQ(v.own_replaces, 2'837ULL);
    LLTS_EXPECT_EQ(v.own_replace_unknown, 306ULL);
    LLTS_EXPECT_EQ(v.own_cancel_unknown, 0ULL);
    // every venue UNKNOWN_ORDER is a cancel/replace that crossed a fill of an order the OMS knows is done
    LLTS_EXPECT_EQ(v.own_replace_unknown + v.own_cancel_unknown, oms.late_change_rejects());
    LLTS_EXPECT_LE(oms.late_change_rejects(), static_cast<uint64_t>(bt.fills().size()));
    LLTS_EXPECT_EQ(oms.unattributed_rejects(), 0ULL);
    LLTS_EXPECT_EQ(oms.unattributed_reports(), 0ULL);
    LLTS_EXPECT_EQ(bt.pipeline().risk_rejects(), 0ULL);
    const auto digest = bt.digest();
    LLTS_EXPECT_EQ(digest.fills, 507ULL);
    LLTS_EXPECT_EQ(digest.position, -20LL);
    LLTS_EXPECT_TRUE(hex(digest.sha) == "697e1c6dd86de74cd61584f0a23f9a8220708271ba46b7262eb6bfab14555239");
}

LLTS_TEST(phase6_queue_model_join_behind_and_cancel_assumptions) {
    // L3 exact: cancel 25 of A (ahead), then exec 40 of C (behind us) -> ahead 25 left, but C behind
    // us traded -> the aggressor went through us: fill 10.
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L3_EXACT, CancelAssumption::BACK, 1, 25, 3, 40), 10);
    // L3 exact: exec 30 of A (ahead) only -> ahead 50 -> 20, no fill.
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L3_EXACT, CancelAssumption::FRONT, 1, 0, 1, 30), 0);
    // L3 exact: cancel C (behind) never helps us; exec 45 of A+... A only has 30 -> clamps to 30, no fill.
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L3_EXACT, CancelAssumption::FRONT, 3, 40, 1, 45), 0);
    // L2: level 100 = A30 B20 (ahead 50) | us 10 | C40. Cancel 40 (of C, but L2 cannot tell), then 25 trade.
    //   FRONT  : ahead 50 -> 10, trade 25 -> 10 consumed, 15 reaches us -> fill 10
    //   BACK   : behind 40 >= 40 -> ahead stays 50, trade 25 -> ahead 25, no fill
    //   PRORATA: level 90, ahead 50 -> 50 - 40*50/90 = 50 - 22 = 28, trade 25 -> 3 left, no fill
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L2_LEVEL, CancelAssumption::FRONT, 3, 40, 1, 25), 10);
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L2_LEVEL, CancelAssumption::BACK, 3, 40, 1, 25), 0);
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L2_LEVEL, CancelAssumption::PRORATA, 3, 40, 1, 25), 0);
    // PRORATA with a larger trade: ahead 28, trade 30 -> 2 reach us
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L2_LEVEL, CancelAssumption::PRORATA, 3, 40, 1, 30), 2);
    // L3 with the same events: C cancel is behind us -> ahead stays 50 -> trade 25 no fill
    LLTS_EXPECT_EQ(run_queue_case(QueueVisibility::L3_EXACT, CancelAssumption::FRONT, 3, 40, 1, 25), 0);
}

LLTS_TEST(phase6_queue_model_trade_through_aggressive_take_and_stp) {
    ItchScript s;
    s.datagram(1000, {ItchScript::add(1, protocol::Side::BUY, 99, 30), ItchScript::add(2, protocol::Side::SELL, 102, 15),
                      ItchScript::add(3, protocol::Side::SELL, 103, 50)});
    s.datagram(3000, {ItchScript::exec(1, 12)});  // sell aggressor hit 99: our bid at 100 is better -> trade-through
    QueueVenue v;
    v.reset(s.rec, QueueVenueConfig{});
    TestSink sink;
    v.process_market_event(sink);
    const auto bid = enter_frame(10, protocol::Side::BUY, 100, 10);
    v.process_client_frame(2000, bid.data(), bid.size(), sink);
    v.process_market_event(sink);
    LLTS_REQUIRE(sink.fills.size() == 1U);
    LLTS_EXPECT_EQ(sink.fills[0].qty, 10U);
    LLTS_EXPECT_EQ(sink.fills[0].price_ticks, 100);
    LLTS_EXPECT_EQ(sink.fills[0].aggressive, 0);
    LLTS_EXPECT_EQ(v.stats().trade_through_fills, 1ULL);

    // Aggressive buy 40 @ 103: takes 15 @ 102 + 25 @ 103 (displayed), remembered as consumed.
    const auto take = enter_frame(11, protocol::Side::BUY, 103, 40, exec::OuchTif::IOC);
    v.process_client_frame(4000, take.data(), take.size(), sink);
    LLTS_REQUIRE(sink.fills.size() == 3U);
    LLTS_EXPECT_EQ(sink.fills[1].price_ticks, 102);
    LLTS_EXPECT_EQ(sink.fills[1].qty, 15U);
    LLTS_EXPECT_EQ(sink.fills[2].price_ticks, 103);
    LLTS_EXPECT_EQ(sink.fills[2].qty, 25U);
    LLTS_EXPECT_EQ(sink.fills[2].aggressive, 1);
    // Second take of 40 @ 103: only 25 left un-consumed at 103 -> IOC remainder 15 canceled.
    const auto take2 = enter_frame(12, protocol::Side::BUY, 103, 40, exec::OuchTif::IOC);
    v.process_client_frame(4100, take2.data(), take2.size(), sink);
    LLTS_REQUIRE(sink.fills.size() == 4U);
    LLTS_EXPECT_EQ(sink.fills[3].qty, 25U);
    LLTS_EXPECT_EQ(sink.reports.back().type, exec::OuchOutboundType::CANCELED);
    LLTS_EXPECT_EQ(sink.reports.back().canceled.canceled_qty, 15U);

    // STP: our resting ask at 101, then our buy at 101 would self-trade -> newest canceled.
    const auto ask = enter_frame(13, protocol::Side::SELL, 101, 5);
    v.process_client_frame(4200, ask.data(), ask.size(), sink);
    const auto cross = enter_frame(14, protocol::Side::BUY, 101, 5);
    v.process_client_frame(4300, cross.data(), cross.size(), sink);
    LLTS_EXPECT_EQ(v.stats().stp_cancels, 1ULL);
    LLTS_EXPECT_EQ(sink.reports.back().type, exec::OuchOutboundType::CANCELED);
    LLTS_EXPECT_EQ(sink.reports.back().canceled.reason, 5);
    LLTS_EXPECT_EQ(sink.fills.size(), 4U);
}

namespace {
// Buys 5 @ ask once, on the first two-sided book.
struct OneShotBuyer {
    bool sent{false};
    void reset() noexcept { sent = false; }
    void on_book_update(const md::TopOfBook& tob, int64_t, uint64_t, strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        if (!sent && tob.has_both()) {
            out.push(strategy::StrategyDecision{.action = strategy::QuoteActionKind::NEW_ORDER,
                                                .side = protocol::Side::BUY,
                                                .orig_clord_id = 0,
                                                .price_ticks = tob.ask_price,
                                                .qty = 5});
            sent = true;
        }
    }
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
    void on_order_submitted(protocol::Side, uint64_t, int64_t, uint32_t) noexcept {}
};
static_assert(strategy::StrategyConcept<OneShotBuyer>);
}  // namespace

LLTS_TEST(phase6_latency_order_matched_against_book_at_arrival) {
    ItchScript s;
    s.datagram(10'000, {ItchScript::add(1, protocol::Side::BUY, 99, 10), ItchScript::add(2, protocol::Side::SELL, 100, 10)});
    s.datagram(15'000, {ItchScript::del(2), ItchScript::add(3, protocol::Side::SELL, 101, 10)});
    s.datagram(50'000, {ItchScript::add(4, protocol::Side::BUY, 98, 10)});
    auto run = [&](uint64_t order_lat) {
        Backtester<OneShotBuyer, QueueVenue> bt;
        BacktestConfig cfg{};
        cfg.pipeline = mm_pcfg();
        cfg.latency.order = LatencyDistribution::constant(order_lat);
        bt.reset(s.rec, cfg, QueueVenueConfig{}, OneShotBuyer{});
        bt.run();
        return bt.fills();
    };
    const auto fast = run(1'000);   // arrives at 11'000: ask 100 still there -> aggressive fill
    const auto slow = run(10'000);  // arrives at 20'000: ask 100 gone, rests as bid 100 -> no fill
    LLTS_REQUIRE(fast.size() == 1U);
    LLTS_EXPECT_EQ(fast[0].ts_ns, 11'000ULL);
    LLTS_EXPECT_EQ(fast[0].price_ticks, 100);
    LLTS_EXPECT_EQ(fast[0].aggressive, 1);
    LLTS_EXPECT_EQ(slow.size(), 0U);
}

LLTS_TEST(phase6_latency_model_fifo_and_empirical_quantiles) {
    LatencyPath p;
    p.reset(presets::t2t_phase3_spin(), 99);
    uint64_t prev = 0;
    std::vector<uint64_t> lat;
    for (uint64_t i = 0; i < 200'000; ++i) {
        const uint64_t send = i * 100;  // 100 ns apart: heavy tail must cause head-of-line blocking
        const uint64_t a = p.arrival(send);
        LLTS_REQUIRE(a >= prev);
        prev = a;
    }
    // empirical inverse CDF hits the measured quantiles exactly
    const auto d = presets::t2t_phase3_spin();
    LLTS_EXPECT_EQ(d.sample_from_ppm(500'000), 2'130ULL);
    LLTS_EXPECT_EQ(d.sample_from_ppm(990'000), 600'000ULL);
    LLTS_EXPECT_EQ(d.sample_from_ppm(999'000), 3'900'000ULL);
    const auto c = presets::md_phase4_open_loop(5'000);
    LLTS_EXPECT_EQ(c.sample_from_ppm(500'000), 6'000ULL);
}

LLTS_TEST(phase6_markout_hand_computed) {
    std::vector<MidPoint> mids = {{1000, 200}, {1'500'000, 204}, {20'000'000, 190}};
    std::vector<FillRecord> fills = {
        FillRecord{.ts_ns = 1000, .clord_id = 1, .price_ticks = 99, .qty = 10, .side = protocol::Side::BUY},
        FillRecord{.ts_ns = 2000, .clord_id = 2, .price_ticks = 101, .qty = 5, .side = protocol::Side::SELL,
                   .aggressive = 1},
    };
    std::vector<FillMarkout> m;
    compute_markouts(fills, mids, m);
    // buy @99: mid_pre = 100 (first mid), +0: 100 -> +1 ; +1ms (1'001'000): 100 -> +1 ; +10ms: 102 -> +3
    LLTS_EXPECT_EQ(m[0].mo_x2[0], 2);
    LLTS_EXPECT_EQ(m[0].mo_x2[2], 2);
    LLTS_EXPECT_EQ(m[0].mo_x2[3], 6);
    LLTS_EXPECT_EQ(m[0].mo_x2[4] == 0 && (m[0].valid_mask & (1U << 4)) == 0, true);  // +100ms beyond data
    // sell @101: +10ms (10'002'000): mid 102 -> -1 per share
    LLTS_EXPECT_EQ(m[1].mo_x2[3], -2);
    MarkoutSummary s;
    s.build(fills, m);
    // all @10ms: (10*3 + 5*-1) / 15 = 25/15
    const double v = s.g[4].markout_ticks(3);
    LLTS_EXPECT_TRUE(v > 1.66 && v < 1.67);
    LLTS_EXPECT_EQ(s.g[0].fills, 1ULL);
    LLTS_EXPECT_EQ(s.g[3].fills, 1ULL);
}

LLTS_TEST_MAIN()
