#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>

#include "llts/memory/allocation_guard.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/intraday_monitor.hpp"
#include "llts/risk/kill_switch.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::risk;
using namespace llts::protocol;

namespace {

InstrumentRiskConfig make_std_cfg() noexcept {
    return InstrumentRiskConfig{
        .lower_limit_ticks = 90'000,
        .upper_limit_ticks = 110'000,
        .max_collar_bps = 500,        // +/- 5%
        .max_collar_ticks = 5'000,
        .max_order_qty = 500,
        .max_order_notional_ticks = 60'000'000,
        .max_long_pos = 1'000,
        .max_short_pos = 1'000,
        .max_md_age_ns = 1'000'000'000ULL,  // 1s
        .stp_enabled = true,
        .atomic_replace = false,
    };
}

}  // namespace

LLTS_TEST(InlinePreTradeRisk_All7ChecksAndReduceOnly) {
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    const uint32_t inst = 1;
    const uint16_t acct = 0;
    const uint16_t strat = 1;

    risk->configure_instrument(inst, make_std_cfg());
    risk->configure_throttle(/*order_rate=*/100, /*order_burst=*/5,
                             /*cancel_rate=*/1000, /*cancel_burst=*/20);
    risk->on_market_data(inst, 100'000, 10'000'000ULL, MdHealthState::VALID);

    // 1. Default global state is HALTED!
    RiskOrderRequest req{
        .client_order_id = 1,
        .now_ns = 10'001'000ULL,
        .price_ticks = 100'000,
        .qty = 100,
        .instrument_id = inst,
        .account_id = acct,
        .strategy_id = strat,
        .side = Side::BUY,
        .action = OrderAction::NEW,
    };
    LLTS_EXPECT_EQ(risk->evaluate(req), kRiskRejectHalted);

    // Activate global gate
    risk->set_global_gate(TradingGateState::ACTIVE);
    LLTS_EXPECT_EQ(risk->evaluate(req), kRiskOk);

    // 2. Multi-level REDUCE_ONLY: strictly reduce |pos| without crossing zero!
    risk->set_position_state(inst, /*confirmed_pos=*/200, /*pending_buy=*/0, /*pending_sell=*/50);
    risk->set_strategy_gate(strat, TradingGateState::REDUCE_ONLY);

    // BUY while long -> rejected!
    LLTS_EXPECT_NE(risk->evaluate(req) & kRiskRejectReduceOnly, 0U);

    // SELL 150 (pending_sell=50 + 150 = 200 <= confirmed_pos=200) -> ALLOWED!
    RiskOrderRequest sell_ok = req;
    sell_ok.side = Side::SELL;
    sell_ok.qty = 150;
    LLTS_EXPECT_EQ(risk->evaluate(sell_ok), kRiskOk);

    // SELL 151 (50 + 151 = 201 > 200 -> would cross zero!) -> REJECTED!
    RiskOrderRequest sell_cross = sell_ok;
    sell_cross.qty = 151;
    LLTS_EXPECT_NE(risk->evaluate(sell_cross) & kRiskRejectReduceOnly, 0U);

    // CANCEL is ALWAYS allowed even in HALTED!
    risk->set_instrument_gate(inst, TradingGateState::HALTED);
    RiskOrderRequest cxl = req;
    cxl.action = OrderAction::CANCEL;
    LLTS_EXPECT_EQ(risk->evaluate(cxl), kRiskOk);

    // Restore ACTIVE gates
    risk->set_instrument_gate(inst, TradingGateState::ACTIVE);
    risk->set_strategy_gate(strat, TradingGateState::ACTIVE);
    risk->set_position_state(inst, 0, 0, 0);

    // 3. Fat-finger Price Collar & Circuit Breaker limits
    RiskOrderRequest fat = req;
    fat.price_ticks = 106'000;  // +6% > 5% collar
    LLTS_EXPECT_NE(risk->evaluate(fat) & kRiskRejectPriceCollar, 0U);
    fat.price_ticks = 89'000;   // Below lower circuit limit 90,000
    LLTS_EXPECT_NE(risk->evaluate(fat) & kRiskRejectPriceCollar, 0U);

    // 4. Max Order Size & __int128 Overflow-Safe Notional
    RiskOrderRequest big = req;
    big.qty = 501;  // > max_order_qty=500
    LLTS_EXPECT_NE(risk->evaluate(big) & kRiskRejectOrderSizeOrNotional, 0U);

    RiskOrderRequest notional_ovf = req;
    notional_ovf.price_ticks = std::numeric_limits<int64_t>::max() / 2;
    notional_ovf.qty = 100;  // 64-bit multiply would wrap negative if not __int128!
    LLTS_EXPECT_NE(risk->evaluate(notional_ovf) & kRiskRejectOrderSizeOrNotional, 0U);

    // 5. Worst-case Position Exposure (incl. HW reserved + Non-Atomic Replace double-fill!)
    risk->set_position_state(inst, 600, 200, 0);
    risk->set_hw_reserved(inst, 150, 0);  // Total worst long already 950 / 1000
    RiskOrderRequest pos_ok = req;
    pos_ok.qty = 50;
    LLTS_EXPECT_EQ(risk->evaluate(pos_ok), kRiskOk);

    RiskOrderRequest pos_bad = req;
    pos_bad.qty = 51;  // 950 + 51 = 1001 > 1000!
    LLTS_EXPECT_NE(risk->evaluate(pos_bad) & kRiskRejectPositionLimit, 0U);

    // Non-atomic Replace: both old order (already in pending_buy=200) and new order (qty=60)
    // might fill simultaneously -> 600 + 200 + 150 + 60 = 1010 > 1000 -> REJECTED!
    RiskOrderRequest rep_non_atomic = req;
    rep_non_atomic.action = OrderAction::REPLACE;
    rep_non_atomic.qty = 60;
    rep_non_atomic.orig_order_leaves_qty = 200;
    LLTS_EXPECT_NE(risk->evaluate(rep_non_atomic) & kRiskRejectPositionLimit, 0U);

    // 6. Throttle + Independent Reserved Cancel Bandwidth!
    risk->set_position_state(inst, 0, 0, 0);
    risk->set_hw_reserved(inst, 0, 0);
    uint64_t t = 10'001'000ULL;
    for (int i = 0; i < 5; ++i) {
        RiskOrderRequest r = req;
        r.now_ns = t;
        r.qty = 10;
        LLTS_EXPECT_EQ(risk->check_and_reserve(r), kRiskOk);
    }
    // 6th order at same timestamp MUST be throttled!
    RiskOrderRequest r6 = req;
    r6.now_ns = t;
    r6.qty = 10;
    LLTS_EXPECT_NE(risk->check_and_reserve(r6) & kRiskRejectThrottle, 0U);

    // Yet CANCEL at exact same timestamp MUST STILL PASS via dedicated reserved cancel bucket!
    for (int i = 0; i < 10; ++i) {
        RiskOrderRequest emergency_cxl = req;
        emergency_cxl.action = OrderAction::CANCEL;
        emergency_cxl.now_ns = t;
        LLTS_EXPECT_EQ(risk->check_and_reserve(emergency_cxl), kRiskOk);
    }

    // 7. Internal Cross-Strategy Same-Account STP
    risk->configure_throttle(0, 0, 0, 0);  // Disable throttle for STP test
    risk->set_position_state(inst, 0, 0, 0);
    // Strategy 1 rests SELL @ 100,050 on account 0
    risk->on_own_order_resting(5001, inst, acct, /*strat=*/1, Side::SELL, 100'050);

    // Strategy 2 on SAME account 0 tries to BUY @ 100,050 -> STP BLOCKED!
    RiskOrderRequest stp_buy = req;
    stp_buy.strategy_id = 2;
    stp_buy.side = Side::BUY;
    stp_buy.price_ticks = 100'050;
    LLTS_EXPECT_NE(risk->evaluate(stp_buy) & kRiskRejectSelfTrade, 0U);

    // Strategy 2 BUY @ 100,049 (strictly below own ask) -> ALLOWED!
    stp_buy.price_ticks = 100'049;
    LLTS_EXPECT_EQ(risk->evaluate(stp_buy), kRiskOk);

    // Remove resting ask -> BUY @ 100,050 now allowed!
    risk->on_own_order_closed(5001);
    stp_buy.price_ticks = 100'050;
    LLTS_EXPECT_EQ(risk->evaluate(stp_buy), kRiskOk);

    // 8. Stale / Recovering Market Data Check
    RiskOrderRequest stale_age = req;
    stale_age.now_ns = 12'000'000'000ULL;  // > 1s after last_md_ts_ns
    LLTS_EXPECT_NE(risk->evaluate(stale_age) & kRiskRejectStaleMd, 0U);

    // The clock went back: how old the market data is cannot be told any more.
    risk->on_market_data(inst, 100'000, req.now_ns + 1'000'000'000ULL, MdHealthState::VALID);
    LLTS_EXPECT_EQ(risk->evaluate(req) & kRiskRejectStaleMd, 0U);
    risk->on_market_data(inst, 100'000, req.now_ns + 1'000'000'001ULL, MdHealthState::VALID);
    LLTS_EXPECT_NE(risk->evaluate(req) & kRiskRejectStaleMd, 0U);

    risk->set_md_health(inst, MdHealthState::RECOVERING);
    LLTS_EXPECT_NE(risk->evaluate(req) & kRiskRejectStaleMd, 0U);
}

LLTS_TEST(InlinePreTradeRisk_10MillionAdversarialFuzz_ZeroPenetration) {
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    const uint32_t inst = 3;
    const uint16_t acct = 1;
    const uint16_t strat = 2;

    const InstrumentRiskConfig cfg = make_std_cfg();
    risk->configure_instrument(inst, cfg);
    risk->set_global_gate(TradingGateState::ACTIVE);
    risk->on_market_data(inst, 100'000, 1'000'000'000ULL, MdHealthState::VALID);
    risk->on_own_order_resting(9001, inst, acct, 1, Side::SELL, 100'200);
    risk->on_own_order_resting(9002, inst, acct, 1, Side::BUY, 99'800);
    risk->set_hw_reserved(inst, 100, 100);

    sim::FastPrng rng(0xFA57'F022'2026ULL);
    constexpr uint64_t kFuzzOrders = 10'000'000ULL;
    uint64_t violations_penetrated = 0;
    uint64_t valid_passed = 0;
    uint64_t rejected = 0;

    {
        memory::ScopedNoAlloc no_alloc(true);
        for (uint64_t i = 0; i < kFuzzOrders; ++i) {
            // Periodically mutate gates, position, MD health to cover ALL state space!
            if ((i & 0x3FFFU) == 0) {
                const uint64_t mode = rng.uniform(6);
                if (mode == 0) {
                    risk->set_global_gate(TradingGateState::HALTED);
                } else if (mode == 1) {
                    risk->set_global_gate(TradingGateState::REDUCE_ONLY);
                } else {
                    risk->set_global_gate(TradingGateState::ACTIVE);
                }
                const int64_t pos = static_cast<int64_t>(rng.uniform(1601)) - 800;
                const int64_t pb = static_cast<int64_t>(rng.uniform(250));
                const int64_t ps = static_cast<int64_t>(rng.uniform(250));
                risk->set_position_state(inst, pos, pb, ps);
                const MdHealthState mh = (rng.uniform(8) == 0) ? MdHealthState::RECOVERING
                                                               : MdHealthState::VALID;
                risk->on_market_data(inst, 100'000, 1'000'000'000ULL, mh);
            }

            const Side side = (rng.uniform(2) == 0) ? Side::BUY : Side::SELL;
            int64_t px = 100'000;
            int64_t qty = 10;
            uint64_t now_ns = 1'000'500'000ULL;

            const uint64_t scenario = rng.uniform(10);
            switch (scenario) {
                case 0:  // Valid price near mid (no STP cross)
                    px = (side == Side::BUY) ? (99'850 + static_cast<int64_t>(rng.uniform(300)))
                                             : (99'850 + static_cast<int64_t>(rng.uniform(300)));
                    qty = 1 + static_cast<int64_t>(rng.uniform(200));
                    break;
                case 1:  // Extreme __int128 overflow bait!
                    px = (rng.uniform(2) == 0) ? (std::numeric_limits<int64_t>::max() / 3)
                                               : std::numeric_limits<int64_t>::min();
                    qty = static_cast<int64_t>(100 + rng.uniform(500));
                    break;
                case 2:  // Price collar / limit band breach
                    px = (rng.uniform(2) == 0) ? 105'001 : 89'999;
                    qty = 50;
                    break;
                case 3:  // Huge order qty / negative qty / zero qty
                    qty = (rng.uniform(2) == 0) ? (501 + static_cast<int64_t>(rng.uniform(1000)))
                                                : -static_cast<int64_t>(rng.uniform(100));
                    break;
                case 4:  // STP crossing bait
                    px = (side == Side::BUY) ? 100'200 : 99'800;
                    qty = 25;
                    break;
                case 5:  // Stale timestamp bait
                    now_ns = 3'000'000'000ULL;  // 2s old > 1s max_md_age_ns
                    qty = 25;
                    break;
                case 6:  // Notional breach (valid qty=500, price=125,000 -> 62.5M > 60M)
                    px = 104'900;
                    qty = 500;  // 52.45M (ok) or let's push above limit with qty=600
                    if (rng.uniform(2) == 0) {
                        qty = 600;
                    }
                    break;
                default:  // Mixed random price & qty
                    px = 95'000 + static_cast<int64_t>(rng.uniform(10'000));
                    qty = 1 + static_cast<int64_t>(rng.uniform(600));
                    break;
            }

            const RiskOrderRequest req{
                .client_order_id = i + 1,
                .now_ns = now_ns,
                .price_ticks = px,
                .qty = qty,
                .instrument_id = inst,
                .account_id = acct,
                .strategy_id = strat,
                .side = side,
                .action = OrderAction::NEW,
            };

            const auto& slot = risk->slot(inst);
            const RiskRejectMask mask = risk->evaluate(req);

            // Independent Oracle verifying EVERY single invariant when mask == kRiskOk!
            bool oracle_violated = false;
            if (risk->global_gate() == TradingGateState::HALTED) {
                oracle_violated = true;
            }
            if (risk->global_gate() == TradingGateState::REDUCE_ONLY) {
                if (qty <= 0) {
                    oracle_violated = true;
                } else if (slot.confirmed_pos > 0) {
                    if (side != Side::SELL ||
                        static_cast<__int128>(slot.pending_sell) + slot.hw_reserved_sell + qty >
                            slot.confirmed_pos) {
                        oracle_violated = true;
                    }
                } else if (slot.confirmed_pos < 0) {
                    if (side != Side::BUY ||
                        static_cast<__int128>(slot.pending_buy) + slot.hw_reserved_buy + qty >
                            -static_cast<__int128>(slot.confirmed_pos)) {
                        oracle_violated = true;
                    }
                } else {
                    oracle_violated = true;
                }
            }
            if (px <= 0 || px < cfg.lower_limit_ticks || px > cfg.upper_limit_ticks) {
                oracle_violated = true;
            } else {
                const __int128 diff =
                    (px >= slot.ref_price_ticks)
                        ? (static_cast<__int128>(px) - slot.ref_price_ticks)
                        : (static_cast<__int128>(slot.ref_price_ticks) - px);
                if (diff * 10'000 > static_cast<__int128>(slot.ref_price_ticks) * cfg.max_collar_bps ||
                    diff > cfg.max_collar_ticks) {
                    oracle_violated = true;
                }
            }
            if (qty <= 0 || qty > cfg.max_order_qty ||
                (px > 0 && static_cast<__int128>(px) * static_cast<__int128>(qty) >
                               cfg.max_order_notional_ticks)) {
                oracle_violated = true;
            }
            if (qty > 0) {
                if (side == Side::BUY) {
                    if (static_cast<__int128>(slot.confirmed_pos) + slot.pending_buy +
                            slot.hw_reserved_buy + qty >
                        cfg.max_long_pos) {
                        oracle_violated = true;
                    }
                } else {
                    if (static_cast<__int128>(slot.confirmed_pos) - slot.pending_sell -
                            slot.hw_reserved_sell - qty <
                        -cfg.max_short_pos) {
                        oracle_violated = true;
                    }
                }
            }
            if (side == Side::BUY && px >= 100'200) {
                oracle_violated = true;
            }
            if (side == Side::SELL && px <= 99'800) {
                oracle_violated = true;
            }
            if (slot.md_state != MdHealthState::VALID ||
                (now_ns > slot.last_md_ts_ns && (now_ns - slot.last_md_ts_ns) > cfg.max_md_age_ns)) {
                oracle_violated = true;
            }

            if (mask == kRiskOk) {
                ++valid_passed;
                if (oracle_violated) {
                    ++violations_penetrated;
                }
            } else {
                ++rejected;
            }
        }
        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }

    std::printf("  [Fuzz 10M] Passed=%llu Rejected=%llu Penetrations=%llu\n",
                static_cast<unsigned long long>(valid_passed),
                static_cast<unsigned long long>(rejected),
                static_cast<unsigned long long>(violations_penetrated));
    LLTS_EXPECT_EQ(violations_penetrated, 0ULL);
    LLTS_EXPECT_GT(valid_passed, 100'000ULL);
    LLTS_EXPECT_GT(rejected, 1'000'000ULL);
}

LLTS_TEST(IntradayMonitor_And_MultiLayerKillSwitch_WithExchangeCod) {
    IntradayRiskMonitor<> mon(IntradayMonitorConfig{
        .soft_loss_limit_ticks = 5'000,
        .hard_loss_limit_ticks = 10'000,
        .max_drawdown_ticks = 6'000,
        .max_otr_ratio = 10,
        .min_orders_for_otr = 20,
        .max_consecutive_rejects = 3,
        .max_unacked_order_age_ns = 100'000'000ULL,  // 100 ms
    });

    // Realized + Unrealized PnL + Max Drawdown verification
    mon.on_order_sent(1, 1'000ULL);
    mon.on_fill(1, Side::BUY, 100, 10'000);   // Long 100 @ 10,000
    auto snap1 = mon.evaluate(2'000ULL, 10'080);  // +8,000 unrealized -> peak = 8,000
    LLTS_EXPECT_EQ(snap1.realized_pnl_ticks, 0LL);
    LLTS_EXPECT_EQ(snap1.unrealized_pnl_ticks, 8'000LL);
    LLTS_EXPECT_EQ(snap1.total_mtm_pnl_ticks, 8'000LL);
    LLTS_EXPECT_EQ(snap1.breach_mask, kBreachNone);

    // Close half @ 10,050 -> realizes +2,500; mark drops to 10,010 -> unrealized = +500; total = +3,000
    mon.on_order_sent(2, 3'000ULL);
    mon.on_fill(2, Side::SELL, 50, 10'050);
    auto snap2 = mon.evaluate(4'000ULL, 10'010);
    LLTS_EXPECT_EQ(snap2.realized_pnl_ticks, 2'500LL);
    LLTS_EXPECT_EQ(snap2.unrealized_pnl_ticks, 500LL);
    LLTS_EXPECT_EQ(snap2.total_mtm_pnl_ticks, 3'000LL);
    LLTS_EXPECT_EQ(snap2.current_drawdown_ticks, 5'000LL);  // 8000 - 3000 = 5000 < 6000

    // Mark drops further to 9,970 -> total = 2500 + (9970-10000)*50 = +1000 -> drawdown = 7000 >= 6000!
    auto snap3 = mon.evaluate(5'000ULL, 9'970);
    LLTS_EXPECT_NE(snap3.breach_mask & kBreachMaxDrawdown, 0U);
    LLTS_EXPECT_EQ(snap3.recommended_action, EscalationAction::LEVEL2_HARD_FLATTEN);

    // Consecutive rejects -> STRATEGY_KILL
    mon.reset(mon.config());
    mon.on_order_sent(10, 1000);
    mon.on_order_rejected(10);
    mon.on_order_sent(11, 2000);
    mon.on_order_rejected(11);
    mon.on_order_sent(12, 3000);
    mon.on_order_rejected(12);
    auto snap_rej = mon.evaluate(4000, 10'000);
    LLTS_EXPECT_NE(snap_rej.breach_mask & kBreachConsecutiveRejects, 0U);
    LLTS_EXPECT_EQ(snap_rej.recommended_action, EscalationAction::STRATEGY_KILL);

    // OTR breach (25 orders, 1 trade -> 25 > 10 * 1)
    mon.reset(mon.config());
    mon.on_order_sent(1, 1000);
    mon.on_fill(1, Side::BUY, 1, 10'000);
    for (uint64_t k = 2; k <= 25; ++k) {
        mon.on_order_sent(k, 1000 + k, /*track_unacked=*/false);
    }
    auto snap_otr = mon.evaluate(2000, 10'000);
    LLTS_EXPECT_NE(snap_otr.breach_mask & kBreachOtrExceeded, 0U);

    // Oldest unacked order age > 100ms -> LEVEL3_OOB_DISCONNECT
    mon.reset(mon.config());
    mon.on_order_sent(77, 1'000'000ULL, true);
    auto snap_age = mon.evaluate(200'000'000ULL, 10'000);
    LLTS_EXPECT_NE(snap_age.breach_mask & kBreachUnackedOrderAge, 0U);
    LLTS_EXPECT_EQ(snap_age.recommended_action, EscalationAction::LEVEL3_OOB_DISCONNECT);

    // RSK-07: a default-constructed MultiLayerKillSwitch has no hardcoded default token and
    // refuses every unlock attempt (including 0 and the former default constant) until a non-zero
    // token is injected via constructor / reset().
    {
        MultiLayerKillSwitch<> unconfigured;
        const UnlockSafetyConditions all_ok{true, 0, true, true, true};
        LLTS_EXPECT_NE(unconfigured.try_unlock(UnlockAuthorization{0, 1, 1}, all_ok, 1'000ULL) & kUnlockBadAuth, 0U);
        LLTS_EXPECT_NE(unconfigured.try_unlock(UnlockAuthorization{0xA11CE'5AFE'2026ULL, 1, 2}, all_ok, 1'000ULL) &
                           kUnlockBadAuth,
                       0U);
        LLTS_EXPECT_EQ(unconfigured.global_level(), GlobalKillLevel::LOCKED_STARTUP);
        LLTS_EXPECT_FALSE(unconfigured.is_oob_egress_open());

        unconfigured.reset(0xCAFE'BABE'7777ULL);
        LLTS_EXPECT_NE(unconfigured.try_unlock(UnlockAuthorization{0xA11CE'5AFE'2026ULL, 1, 3}, all_ok, 1'000ULL) &
                           kUnlockBadAuth,
                       0U);
        LLTS_EXPECT_EQ(unconfigured.try_unlock(UnlockAuthorization{0xCAFE'BABE'7777ULL, 1, 4}, all_ok, 1'000ULL),
                       kUnlockOk);
        LLTS_EXPECT_EQ(unconfigured.global_level(), GlobalKillLevel::ACTIVE);
    }

    // ---------------- Multi-Layer Kill Switch + Startup Iron Law + Exchange COD ----------------
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    MultiLayerKillSwitch<> ks;
    ks.reset(/*auth_token=*/0xDEADBEEF1234ULL, /*watchdog_timeout_ns=*/50'000'000ULL);
    ks.sync_to_risk(*risk);

    // Safety Iron Law: MUST boot in LOCKED_STARTUP!
    LLTS_EXPECT_EQ(ks.global_level(), GlobalKillLevel::LOCKED_STARTUP);
    LLTS_EXPECT_FALSE(ks.is_oob_egress_open());
    LLTS_EXPECT_FALSE(ks.is_new_order_allowed());
    LLTS_EXPECT_EQ(risk->global_gate(), TradingGateState::HALTED);

    // Attempt unlock with missing conditions / bad auth -> MUST REJECT!
    UnlockAuthorization bad_auth{0xBADULL, 1, 100};
    UnlockSafetyConditions bad_conds{false, 2, false, true, false};
    const auto rej_mask = ks.try_unlock(bad_auth, bad_conds, 1'000ULL);
    LLTS_EXPECT_NE(rej_mask & kUnlockBadAuth, 0U);
    LLTS_EXPECT_NE(rej_mask & kUnlockMdInvalid, 0U);
    LLTS_EXPECT_NE(rej_mask & kUnlockUnknownOrders, 0U);
    LLTS_EXPECT_NE(rej_mask & kUnlockReconcileNotClean, 0U);
    LLTS_EXPECT_NE(rej_mask & kUnlockMidlogCorrupted, 0U);
    LLTS_EXPECT_EQ(ks.global_level(), GlobalKillLevel::LOCKED_STARTUP);

    // Explicit valid unlock -> ACTIVE!
    UnlockAuthorization good_auth{0xDEADBEEF1234ULL, 42, 101};
    UnlockSafetyConditions good_conds{true, 0, true, true, true};
    LLTS_EXPECT_EQ(ks.try_unlock(good_auth, good_conds, 1'000'000ULL), kUnlockOk);
    ks.sync_to_risk(*risk);
    LLTS_EXPECT_EQ(ks.global_level(), GlobalKillLevel::ACTIVE);
    LLTS_EXPECT_TRUE(ks.is_oob_egress_open());
    LLTS_EXPECT_EQ(risk->global_gate(), TradingGateState::ACTIVE);

    // Strategy Kill generates Strategy MassCancel directive
    ks.kill_strategy(3, 2'000'000ULL);
    ks.sync_to_risk(*risk);
    LLTS_EXPECT_EQ(risk->strategy_gate(3), TradingGateState::HALTED);
    LLTS_EXPECT_EQ(risk->strategy_gate(1), TradingGateState::ACTIVE);
    MassCancelDirective dir{};
    LLTS_EXPECT_TRUE(ks.pop_mass_cancel(dir));
    LLTS_EXPECT_EQ(dir.scope, MassCancelScope::STRATEGY);
    LLTS_EXPECT_EQ(dir.target_id, 3U);

    // Level 1 -> Level 2 Hard Flatten -> Level 3 Dead-man Watchdog + Exchange COD!
    ks.trigger_level1_reduce_only(3'000'000ULL);
    ks.sync_to_risk(*risk);
    LLTS_EXPECT_EQ(risk->global_gate(), TradingGateState::REDUCE_ONLY);

    ks.trigger_level2_hard_flatten(4'000'000ULL);
    ks.sync_to_risk(*risk);
    LLTS_EXPECT_EQ(risk->global_gate(), TradingGateState::HALTED);
    LLTS_EXPECT_TRUE(ks.is_cancel_egress_allowed());
    LLTS_EXPECT_TRUE(ks.is_exec_ingress_open());
    LLTS_EXPECT_TRUE(ks.pop_mass_cancel(dir));
    LLTS_EXPECT_EQ(dir.scope, MassCancelScope::GLOBAL);

    // A last heartbeat ahead of the clock is no sign of life either, except for a moment.
    MultiLayerKillSwitch back(0xDEADBEEF1234ULL, 50'000'000ULL);
    back.heartbeat(100'000'000'000ULL);
    LLTS_EXPECT_TRUE(back.check_watchdog(100'000'000'000ULL - 1, [](uint64_t) {}));
    LLTS_EXPECT_FALSE(back.check_watchdog(1, [](uint64_t) {}));

    // Seed resting client orders in ExchangeSimulator & trigger Dead-Man Watchdog timeout -> COD!
    sim::ExchangeSimulator ex(1);
    ex.set_record_drop_copy(true);
    ex.submit_enter(exec::OuchEnterOrder{1001, Side::BUY, 50, 1, 99'900, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 1, 1, 1},
                    4'000'000ULL, /*is_client=*/true);
    ex.submit_enter(exec::OuchEnterOrder{1002, Side::SELL, 50, 1, 100'100, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 1, 1, 1},
                    4'000'100ULL, /*is_client=*/true);
    LLTS_EXPECT_EQ(ex.query_open_orders().orders.size(), 2U);

    std::size_t cod_canceled = 0;
    const bool wd_ok = ks.check_watchdog(100'000'000ULL, [&](uint64_t ts) {
        cod_canceled = ex.trigger_cancel_on_disconnect(ts);
    });
    LLTS_EXPECT_FALSE(wd_ok);
    LLTS_EXPECT_TRUE(ks.watchdog_tripped());
    LLTS_EXPECT_EQ(ks.global_level(), GlobalKillLevel::LEVEL3_OOB_DISCONNECT);
    LLTS_EXPECT_FALSE(ks.is_oob_egress_open());
    LLTS_EXPECT_TRUE(ks.cod_triggered());
    LLTS_EXPECT_EQ(cod_canceled, 2U);
    LLTS_EXPECT_EQ(ex.query_open_orders().orders.size(), 0U);
}

LLTS_TEST_MAIN()
