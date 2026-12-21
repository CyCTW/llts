// R2-3 / R2-6: one pre-trade risk engine for backtest and live, one sign convention for short
// limits.
//   - the TradingPipeline OMS (backtest) and the node core (MultiStrategyCore) give the same
//     verdict, reason for reason, on the same order stream under the same risk::RiskLimits;
//   - every short limit is a magnitude; the legacy negative spelling means the same limit in the
//     OMS, the core, InlinePreTradeRisk and the Phase 0 WorstCaseRiskManager;
//   - the core's per-strategy loss limit kills only that strategy and cancels only its orders.

#include <cstdint>
#include <memory>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/core/multi_strategy_core.hpp"
#include "llts/core/oms_risk.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/pretrade_engine.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using protocol::ExecType;
using protocol::RejectReason;
using protocol::Side;

namespace {

struct RecStrat {
    std::vector<RejectReason> rejects;
    std::vector<uint64_t> submitted;
    void reset() noexcept {
        rejects.clear();
        submitted.clear();
    }
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch&) noexcept {}
    void on_order_submitted(Side, uint64_t id, int64_t, uint32_t) noexcept { submitted.push_back(id); }
    // Group C: the pipeline runs TradingCore, whose refusals arrive as OuchRejected (host-local
    // ones, e.g. qty 0, through on_decision_rejected).
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept {
        if (r.type == exec::OuchOutboundType::REJECTED) {
            rejects.push_back(r.rejected.reason);
        }
    }
    void on_decision_rejected(const strategy::StrategyDecision&, RejectReason why) noexcept { rejects.push_back(why); }
};

struct NullTransport {
    std::size_t poll_md(uint8_t*, std::size_t) noexcept { return 0; }
    std::size_t poll_exec(uint8_t*, std::size_t) noexcept { return 0; }
    bool send_order_wire(const uint8_t*, std::size_t) noexcept { return true; }
};

using Pipe = core::TradingPipeline<common::SimulatedClock, RecStrat, NullTransport>;
using Core = core::MultiStrategyCore<4, 4096, 4>;

struct NoEmit {
    void operator()(const core::CoreAction&) const noexcept {}
};

template <typename Msg, typename Enc>
std::size_t feed(Pipe& p, const Msg& m, Enc enc) {
    uint8_t payload[64];
    const std::size_t n = enc(m, payload, sizeof(payload));
    uint8_t frame[96];
    const std::size_t fl = exec::OuchCodec::frame_outbound(payload, n, frame, sizeof(frame));
    return p.on_exec_wire_bytes(frame, fl);
}

protocol::ExecutionReport core_rep(uint64_t clord, ExecType et, int32_t qty, int64_t px, uint64_t exec_id) {
    protocol::ExecutionReport r{};
    r.client_order_id = clord;
    r.exec_type = static_cast<uint8_t>(et);
    r.last_qty = qty;
    r.last_price_ticks = px;
    r.exec_id = exec_id;
    r.instrument_id = 1;
    return r;
}

}  // namespace

// The same random order stream, the same RiskLimits (every check active and tight), through the
// backtest pipeline's OMS and through the node core: identical verdicts and reasons.
LLTS_TEST(unified_risk_pipeline_and_core_agree) {
    const risk::RiskLimits lim{.max_long_pos = 24,
                               .max_short_pos = 18,
                               .max_order_qty = 8,
                               .max_notional_ticks = 700,
                               .price_collar_bps = 400,  // 4% of mid 103 -> 98.88 .. 107.12
                               .max_open_orders = 6,
                               .max_msgs_per_sec = 8'000,
                               .burst = 2,
                               .max_loss_ticks = 0,
                               .self_trade_prevention = true,
                               .trading_armed = true,
                               .kill_flag = false};
    core::PipelineConfig pc{};
    pc.risk = lim;
    common::SimulatedClock clock(1'000);
    RecStrat strat;
    NullTransport tr;
    auto pipe = std::make_unique<Pipe>(clock, strat, tr, pc);
    (void)pipe->book().add_order(1, Side::BUY, 100, 50);
    (void)pipe->book().add_order(2, Side::SELL, 106, 50);
    const int64_t mid = pipe->book().top_of_book().mid_price_ticks();
    LLTS_REQUIRE(mid == 103);
    pipe->refresh_quote();  // what the feed stage publishes at end of packet

    auto core = std::make_unique<Core>();
    core->configure_strategy(1, lim);
    core->set_account_limits(risk::AccountLimits{.max_long_pos = 1'000'000, .max_short_pos = 1'000'000});
    core->set_stp_policy(core::StpPolicy::REJECT_INCOMING);
    core->set_trading_armed(true);
    core->set_reference_price(1, mid);
    exec::OrderIdGenerator ids(pc.session_epoch, pc.strategy_id, pc.gateway_id, 1);

    struct Live {
        uint64_t id;
        Side side;
        int64_t px;
        int64_t leaves;
        bool acked;
        bool canceling;
    };
    std::vector<Live> live;
    sim::FastPrng rng(0x5EED'0203ULL);
    uint64_t exec_id = 1;
    uint64_t news = 0, rejected = 0, mismatches = 0;
    uint64_t by_reason[32]{};
    for (int step = 0; step < 40'000; ++step) {
        clock.advance_ns(1'000 + rng.next_u64() % 60'000);
        const uint64_t now = clock.now_ns();
        const uint64_t dice = rng.next_u64() % 100;
        if (dice < 55 || live.empty()) {
            const Side side = (rng.next_u64() & 1U) != 0 ? Side::BUY : Side::SELL;
            const int64_t px = 96 + static_cast<int64_t>(rng.next_u64() % 15);  // 96 .. 110
            const int64_t qty = static_cast<int64_t>(rng.next_u64() % 10);        // 0 .. 9
            strategy::DecisionBatch b{};
            b.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = side, .price_ticks = px,
                    .qty = static_cast<uint32_t>(qty)});
            const std::size_t rj = strat.rejects.size();
            (void)pipe->submit_decisions(b);
            const RejectReason p = strat.rejects.size() > rj ? strat.rejects.back() : RejectReason::NONE;
            protocol::OrderIntent in{};
            in.client_order_id = ids.next();
            in.strategy_id = 1;
            in.instrument_id = 1;
            in.side = static_cast<uint8_t>(side);
            in.price_ticks = px;
            in.qty = static_cast<int32_t>(qty);
            in.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
            const RejectReason c = core->on_intent(in, now, NoEmit{});
            ++news;
            if (p != c) {
                ++mismatches;
                if (mismatches <= 5) {
                    std::printf("  step %d %s %lld x %lld: pipeline=%u core=%u\n", step,
                                side == Side::BUY ? "BUY" : "SELL", static_cast<long long>(px),
                                static_cast<long long>(qty), static_cast<unsigned>(p), static_cast<unsigned>(c));
                }
            }
            ++by_reason[static_cast<unsigned>(p) & 31U];
            if (p == RejectReason::NONE) {
                LLTS_REQUIRE(!strat.submitted.empty() && strat.submitted.back() == in.client_order_id);
                live.push_back(Live{in.client_order_id, side, px, qty, false, false});
            } else {
                ++rejected;
            }
            continue;
        }
        const std::size_t k = static_cast<std::size_t>(rng.next_u64() % live.size());
        Live& o = live[k];
        bool gone = false;
        if (!o.acked) {
            (void)feed(*pipe,
                       exec::OuchAccepted{.timestamp_ns = now, .client_order_id = o.id, .exchange_order_ref = o.id,
                                          .side = o.side, .qty = static_cast<uint32_t>(o.leaves), .instrument_id = 1,
                                          .price_ticks = o.px},
                       exec::OuchCodec::encode_accepted);
            (void)core->on_exec(core_rep(o.id, ExecType::NEW_ACK, 0, 0, 0));
            o.acked = true;
        } else if (dice < 75) {
            const int64_t q = 1 + static_cast<int64_t>(rng.next_u64() % static_cast<uint64_t>(o.leaves));
            o.leaves -= q;
            (void)feed(*pipe,
                       exec::OuchExecuted{.timestamp_ns = now, .client_order_id = o.id, .exec_id = exec_id,
                                          .exec_qty = static_cast<uint32_t>(q), .exec_price_ticks = o.px,
                                          .leaves_qty = static_cast<uint32_t>(o.leaves), .instrument_id = 1},
                       exec::OuchCodec::encode_executed);
            (void)core->on_exec(core_rep(o.id, o.leaves == 0 ? ExecType::FILL : ExecType::PARTIAL_FILL,
                                         static_cast<int32_t>(q), o.px, exec_id));
            ++exec_id;
            gone = o.leaves == 0;
        } else if (!o.canceling) {
            strategy::DecisionBatch b{};
            b.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .orig_clord_id = o.id});
            (void)pipe->submit_decisions(b);
            LLTS_EXPECT_EQ(core->request_cancel(o.id, 1, NoEmit{}), RejectReason::NONE);
            o.canceling = true;
        } else {
            (void)feed(*pipe,
                       exec::OuchCanceled{.timestamp_ns = now, .client_order_id = o.id,
                                          .canceled_qty = static_cast<uint32_t>(o.leaves), .leaves_qty = 0,
                                          .instrument_id = 1},
                       exec::OuchCodec::encode_canceled);
            (void)core->on_exec(core_rep(o.id, ExecType::CANCELED, 0, 0, 0));
            gone = true;
        }
        if (gone) {
            live[k] = live.back();
            live.pop_back();
        }
        LLTS_EXPECT_EQ(pipe->oms().net_position(), core->strategy_position(1, 1));
    }
    std::printf("  %llu NEW, %llu rejected (collar/price %llu, qty %llu, limit %llu, throttled %llu, stp %llu), "
                "%llu mismatches\n",
                static_cast<unsigned long long>(news), static_cast<unsigned long long>(rejected),
                static_cast<unsigned long long>(by_reason[static_cast<unsigned>(RejectReason::INVALID_PRICE)]),
                static_cast<unsigned long long>(by_reason[static_cast<unsigned>(RejectReason::INVALID_QTY)]),
                static_cast<unsigned long long>(by_reason[static_cast<unsigned>(RejectReason::RISK_LIMIT)]),
                static_cast<unsigned long long>(by_reason[static_cast<unsigned>(RejectReason::THROTTLED)]),
                static_cast<unsigned long long>(by_reason[static_cast<unsigned>(RejectReason::SELF_TRADE)]),
                static_cast<unsigned long long>(mismatches));
    LLTS_EXPECT_EQ(mismatches, 0ULL);
    // every check actually fired
    for (RejectReason r : {RejectReason::INVALID_PRICE, RejectReason::INVALID_QTY, RejectReason::RISK_LIMIT,
                           RejectReason::THROTTLED, RejectReason::SELF_TRADE}) {
        LLTS_EXPECT_GT(by_reason[static_cast<unsigned>(r)], 0ULL);
    }
    LLTS_EXPECT_GT(news - rejected, 1'000ULL);
}

// R2-6: a short limit is a magnitude everywhere; the legacy negative spelling is the same limit.
LLTS_TEST(unified_risk_short_limit_is_a_magnitude_everywhere) {
    for (const int64_t spelled : {int64_t{30}, int64_t{-30}}) {
        // pipeline OMS
        risk::RiskLimits lim{};
        lim.max_short_pos = spelled;
        lim.trading_armed = true;  // RSK-07: limits start LOCKED
        exec::OrderStateMachine<> oms(lim);
        LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::SELL, 100, 30), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.submit_new(2, 1, Side::SELL, 100, 1), RejectReason::RISK_LIMIT);
        // node core (strategy and account)
        auto c = std::make_unique<Core>();
        c->configure_strategy(0, lim);
        c->set_account_limits(risk::AccountLimits{.max_long_pos = 100, .max_short_pos = spelled});
        c->set_trading_armed(true);
        protocol::OrderIntent in{};
        in.strategy_id = 0;
        in.instrument_id = 1;
        in.side = static_cast<uint8_t>(Side::SELL);
        in.price_ticks = 100;
        in.qty = 30;
        in.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
        in.client_order_id = 11;
        LLTS_EXPECT_EQ(c->on_intent(in, 1, NoEmit{}), RejectReason::NONE);
        in.client_order_id = 12;
        in.qty = 1;
        LLTS_EXPECT_EQ(c->on_intent(in, 1, NoEmit{}), RejectReason::RISK_LIMIT);
        // Phase 0 WorstCaseRiskManager
        core::WorstCaseRiskManager wc(core::RiskConfig{.max_long_pos = 100, .max_short_pos = spelled, .trading_armed = true});
        LLTS_EXPECT_EQ(wc.check_and_reserve(Side::SELL, 100, 30), RejectReason::NONE);
        LLTS_EXPECT_EQ(wc.check_and_reserve(Side::SELL, 100, 1), RejectReason::RISK_LIMIT);
        // shared rule (InlinePreTradeRisk uses the same function on its normalized magnitude)
        LLTS_EXPECT_TRUE(risk::rules::position_fits(100, spelled, risk::Exposure{}, Side::SELL, 30));
        LLTS_EXPECT_FALSE(risk::rules::position_fits(100, spelled, risk::Exposure{}, Side::SELL, 31));
    }
    risk::InstrumentRiskConfig ic{};
    ic.max_short_pos = -30;
    risk::InstrumentRiskConfig ip{};
    ip.max_short_pos = 30;
    auto a = std::make_unique<risk::InlinePreTradeRisk<4>>();
    auto b = std::make_unique<risk::InlinePreTradeRisk<4>>();
    a->configure_instrument(1, ic);
    b->configure_instrument(1, ip);
    LLTS_EXPECT_EQ(a->slot(1).max_short_pos, 30);
    LLTS_EXPECT_EQ(b->slot(1).max_short_pos, 30);
}

// Core loss limit: a strategy at or below -max_loss_ticks (cash + pos * mid) is killed and only
// its orders are canceled; operator ARM (clear_strategy_kill) resumes it.
LLTS_TEST(unified_risk_core_loss_limit_kills_one_strategy) {
    risk::RiskLimits lim{};
    lim.max_loss_ticks = 50;
    auto c = std::make_unique<Core>();
    c->configure_strategy(0, lim);
    c->configure_strategy(1, lim);
    c->set_trading_armed(true);
    std::vector<core::CoreAction> out;
    auto emit = [&](const core::CoreAction& a) { out.push_back(a); };
    auto nw = [&](uint64_t id, uint8_t sid, Side side, int64_t px, int32_t q) {
        protocol::OrderIntent in{};
        in.client_order_id = id;
        in.strategy_id = sid;
        in.instrument_id = 1;
        in.side = static_cast<uint8_t>(side);
        in.price_ticks = px;
        in.qty = q;
        in.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
        return c->on_intent(in, 1, emit);
    };
    LLTS_REQUIRE(nw(1, 0, Side::BUY, 100, 10) == RejectReason::NONE);
    LLTS_REQUIRE(nw(2, 0, Side::BUY, 95, 5) == RejectReason::NONE);   // stays live
    LLTS_REQUIRE(nw(3, 1, Side::BUY, 94, 5) == RejectReason::NONE);   // other strategy
    (void)c->on_exec(core_rep(1, ExecType::FILL, 10, 100, 1));
    out.clear();
    LLTS_EXPECT_EQ(c->mark_to_market(1, 96, emit), 0U);  // -40: within the limit
    LLTS_EXPECT_EQ(c->mark_to_market(1, 95, emit), 1U);  // -50: killed
    LLTS_EXPECT_TRUE(c->strategy_killed(0));
    LLTS_EXPECT_FALSE(c->strategy_killed(1));
    LLTS_REQUIRE(out.size() == 1U);
    LLTS_EXPECT_EQ(out[0].order.client_order_id, 2ULL);
    LLTS_EXPECT_EQ(nw(4, 0, Side::SELL, 95, 1), RejectReason::KILL_SWITCH);
    LLTS_EXPECT_EQ(nw(5, 1, Side::BUY, 94, 1), RejectReason::NONE);
    c->clear_strategy_kill(0);
    LLTS_EXPECT_EQ(nw(6, 0, Side::SELL, 95, 1), RejectReason::NONE);
}

LLTS_TEST_MAIN()
