// Phase 3: multi-strategy core (budgets, account limit, cross-strategy STP, mass cancel of one
// strategy, throttle, exec de-dup, fairness) + Smart Order Router.

#include <array>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>

#include "llts/core/multi_strategy_core.hpp"
#include "llts/exec/smart_order_router.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using protocol::ExecType;
using protocol::RejectReason;
using protocol::Side;

namespace {

using Core = core::MultiStrategyCore<16, 4096, 4>;

struct Sink {
    std::vector<core::CoreAction> acts;
    void operator()(const core::CoreAction& a) { acts.push_back(a); }
    [[nodiscard]] std::size_t cancels() const {
        std::size_t n = 0;
        for (const auto& a : acts) {
            n += a.kind == core::CoreAction::Kind::SEND_CANCEL ? 1U : 0U;
        }
        return n;
    }
};

protocol::OrderIntent intent(uint64_t clord, uint8_t sid, Side side, int64_t px, int64_t qty) {
    protocol::OrderIntent in{};
    in.client_order_id = clord;
    in.strategy_id = sid;
    in.side = static_cast<uint8_t>(side);
    in.price_ticks = px;
    in.qty = qty;
    in.instrument_id = 1;
    in.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
    return in;
}

protocol::ExecutionReport rep(uint64_t clord, ExecType et, int32_t last_qty, uint64_t exec_id) {
    protocol::ExecutionReport r{};
    r.client_order_id = clord;
    r.exec_type = static_cast<uint8_t>(et);
    r.last_qty = last_qty;
    r.exec_id = exec_id;
    r.instrument_id = 1;
    return r;
}

std::unique_ptr<Core> make_core() {
    auto c = std::make_unique<Core>();
    core::StrategyBudget b{};
    b.max_long_pos = 100;
    b.max_short_pos = 100;
    b.max_order_qty = 50;
    b.self_trade_prevention = true;
    c->configure_strategy(0, b);
    c->configure_strategy(1, b);
    c->configure_strategy(2, b);
    c->set_account_limits(core::AccountLimits{.max_long_pos = 150, .max_short_pos = 150});
    c->set_trading_armed(true);
    return c;
}

}  // namespace

LLTS_TEST(ms_locked_until_armed_and_inactive_strategy_rejected) {
    auto c = make_core();
    Sink s;
    c->set_trading_armed(false);
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 100, 1), 1, s), RejectReason::TRADING_LOCKED);
    c->set_trading_armed(true);
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 5, Side::BUY, 100, 1), 1, s), RejectReason::STRATEGY_FAULTED);
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 0, Side::BUY, 100, 1), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 0, Side::BUY, 100, 1), 1, s), RejectReason::DUPLICATE_ORDER);
    LLTS_EXPECT_EQ(s.acts.size(), 1U);
}

LLTS_TEST(ms_per_strategy_budget_and_account_limit) {
    auto c = make_core();
    Sink s;
    // strategy 0: 100 long max (worst case pending counts)
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 100, 50), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 0, Side::BUY, 100, 50), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 0, Side::BUY, 100, 1), 1, s), RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(c->on_intent(intent(4, 0, Side::BUY, 100, 51), 1, s), RejectReason::INVALID_QTY);
    // strategy 1 has its own budget, but the account (150) is the shared ceiling
    LLTS_EXPECT_EQ(c->on_intent(intent(10, 1, Side::BUY, 100, 50), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(11, 1, Side::BUY, 100, 1), 1, s), RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(c->account_pending_buy(1), 150);
    // a cancel confirmation releases exposure; a cancel *request* does not
    LLTS_EXPECT_EQ(c->request_cancel(1, 0, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(12, 1, Side::BUY, 100, 1), 1, s), RejectReason::RISK_LIMIT);
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::CANCELED, 0, 1001)));
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 50);
    LLTS_EXPECT_EQ(c->account_pending_buy(1), 100);
    LLTS_EXPECT_EQ(c->on_intent(intent(13, 1, Side::BUY, 100, 1), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->strategy_pending_buy(1, 1), 51);
    // strategy 2 is untouched by 0/1's budgets but still bounded by the account
    LLTS_EXPECT_EQ(c->on_intent(intent(14, 2, Side::BUY, 100, 50), 1, s), RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(c->on_intent(intent(15, 2, Side::BUY, 100, 49), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->account_pending_buy(1), 150);
    // strategy 1 may not cancel strategy 0's order
    LLTS_EXPECT_EQ(c->request_cancel(2, 1, s), RejectReason::UNKNOWN_ORDER);
}

LLTS_TEST(ms_cross_strategy_stp_reject_incoming) {
    auto c = make_core();
    Sink s;
    c->set_stp_policy(core::StpPolicy::REJECT_INCOMING);
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 100, 5), 1, s), RejectReason::NONE);
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::NEW_ACK, 0, 1)));
    // strategy 1 sell at or below the account's own bid would self-trade
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 1, Side::SELL, 100, 5), 1, s), RejectReason::SELF_TRADE);
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 1, Side::SELL, 99, 5), 1, s), RejectReason::SELF_TRADE);
    LLTS_EXPECT_EQ(c->on_intent(intent(4, 1, Side::SELL, 101, 5), 1, s), RejectReason::NONE);
    // same strategy is checked too
    LLTS_EXPECT_EQ(c->on_intent(intent(5, 0, Side::SELL, 100, 5), 1, s), RejectReason::SELF_TRADE);
    LLTS_EXPECT_EQ(c->stats(1).rejected_stp, 2ULL);
    // a resting order with a cancel in flight still blocks: it can trade until the venue confirms
    (void)c->request_cancel(1, 0, s);
    LLTS_EXPECT_EQ(c->on_intent(intent(6, 1, Side::SELL, 100, 5), 1, s), RejectReason::SELF_TRADE);
    // once the cancel is confirmed, the sell is allowed
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::CANCELED, 0, 2)));
    LLTS_EXPECT_EQ(c->on_intent(intent(7, 1, Side::SELL, 100, 5), 1, s), RejectReason::NONE);
}

LLTS_TEST(ms_cross_strategy_stp_cancel_resting) {
    auto c = make_core();
    Sink s;
    c->set_stp_policy(core::StpPolicy::CANCEL_RESTING);
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 100, 5), 1, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 0, Side::BUY, 98, 5), 1, s), RejectReason::NONE);
    s.acts.clear();
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 1, Side::SELL, 99, 5), 1, s), RejectReason::NONE);
    // cancel for #1 (crossing) goes out *before* the new sell; #2 at 98 is untouched
    LLTS_REQUIRE(s.acts.size() == 2U);
    LLTS_EXPECT_TRUE(s.acts[0].kind == core::CoreAction::Kind::SEND_CANCEL);
    LLTS_EXPECT_EQ(s.acts[0].order.orig_client_order_id, 1ULL);
    LLTS_EXPECT_TRUE(s.acts[1].kind == core::CoreAction::Kind::SEND_NEW);
    LLTS_EXPECT_EQ(c->stats(1).stp_cancels + c->stats(0).stp_cancels, 1ULL);
}

LLTS_TEST(ms_mass_cancel_only_faulted_strategy) {
    auto c = make_core();
    Sink s;
    for (uint64_t i = 0; i < 20; ++i) {
        const uint8_t sid = static_cast<uint8_t>(i % 2);
        const Side side = (i / 2) % 2 == 0 ? Side::BUY : Side::SELL;
        const int64_t px = side == Side::BUY ? 90 - static_cast<int64_t>(i) : 110 + static_cast<int64_t>(i);
        LLTS_REQUIRE(c->on_intent(intent(100 + i, sid, side, px, 2), 1, s) == RejectReason::NONE);
        LLTS_REQUIRE(c->on_exec(rep(100 + i, ExecType::NEW_ACK, 0, 500 + i)));
    }
    // strategy 0 has a fill -> its position must survive the mass cancel
    LLTS_REQUIRE(c->on_exec(rep(100, ExecType::PARTIAL_FILL, 1, 900)));
    LLTS_EXPECT_EQ(c->strategy_position(0, 1), 1);
    s.acts.clear();
    const uint32_t n = c->mass_cancel_strategy(0, s);
    LLTS_EXPECT_EQ(n, 10U);
    LLTS_EXPECT_EQ(s.cancels(), 10U);
    for (const auto& a : s.acts) {
        LLTS_EXPECT_EQ(c->owner_of(a.order.orig_client_order_id), 0);
    }
    LLTS_EXPECT_TRUE(c->strategy_state(0) == core::StrategyState::FAULTED);
    LLTS_EXPECT_TRUE(c->strategy_state(1) == core::StrategyState::ACTIVE);
    // faulted strategy cannot send; the other keeps trading
    LLTS_EXPECT_EQ(c->on_intent(intent(200, 0, Side::BUY, 80, 1), 2, s), RejectReason::STRATEGY_FAULTED);
    LLTS_EXPECT_EQ(c->on_intent(intent(201, 1, Side::BUY, 80, 1), 2, s), RejectReason::NONE);
    // exposure is released only as the venue confirms
    LLTS_EXPECT_GT(c->strategy_pending_buy(0, 1) + c->strategy_pending_sell(0, 1), 0);
    for (const auto& a : s.acts) {
        if (a.kind == core::CoreAction::Kind::SEND_CANCEL) {
            (void)c->on_exec(rep(a.order.orig_client_order_id, ExecType::CANCELED, 0, 10'000 + a.order.orig_client_order_id));
        }
    }
    LLTS_EXPECT_EQ(c->open_orders(0), 0U);
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 0);
    LLTS_EXPECT_EQ(c->strategy_pending_sell(0, 1), 0);
    LLTS_EXPECT_EQ(c->strategy_position(0, 1), 1);
    LLTS_EXPECT_EQ(c->open_orders(1), 11U);
    // re-arm after restart
    c->set_strategy_state(0, core::StrategyState::ACTIVE);
    LLTS_EXPECT_EQ(c->on_intent(intent(202, 0, Side::BUY, 80, 1), 3, s), RejectReason::NONE);
}

LLTS_TEST(ms_throttle_per_strategy) {
    auto c = make_core();
    core::StrategyBudget b{};
    b.max_msgs_per_sec = 1000;  // 1 per ms
    b.burst = 5;
    c->configure_strategy(3, b);
    Sink s;
    uint32_t ok = 0, thr = 0;
    for (uint64_t i = 0; i < 20; ++i) {
        const auto r = c->on_intent(intent(1000 + i, 3, Side::BUY, 50, 1), 1'000'000, s);
        ok += r == RejectReason::NONE ? 1U : 0U;
        thr += r == RejectReason::THROTTLED ? 1U : 0U;
    }
    LLTS_EXPECT_EQ(ok, 5U);
    LLTS_EXPECT_EQ(thr, 15U);
    // strategy 0 (unthrottled) is unaffected
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 50, 1), 1'000'000, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(2000, 3, Side::BUY, 50, 1), 3'000'000, s), RejectReason::NONE);
}

LLTS_TEST(ms_exec_dedup_and_cancel_fill_race) {
    auto c = make_core();
    Sink s;
    LLTS_REQUIRE(c->on_intent(intent(1, 0, Side::BUY, 100, 10), 1, s) == RejectReason::NONE);
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::NEW_ACK, 0, 1)));
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::PARTIAL_FILL, 4, 2)));
    LLTS_EXPECT_FALSE(c->on_exec(rep(1, ExecType::PARTIAL_FILL, 4, 2)));  // duplicate (e.g. drop copy + gw)
    LLTS_EXPECT_EQ(c->duplicate_execs(), 1ULL);
    LLTS_EXPECT_EQ(c->strategy_position(0, 1), 4);
    // cancel sent, then the rest fills before the venue sees the cancel
    (void)c->request_cancel(1, 0, s);
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::FILL, 6, 3)));
    LLTS_EXPECT_FALSE(c->on_exec(rep(1, ExecType::CANCEL_REJECTED, 0, 4)));  // order already terminal
    LLTS_EXPECT_EQ(c->strategy_position(0, 1), 10);
    LLTS_EXPECT_EQ(c->strategy_pending_buy(0, 1), 0);
    LLTS_EXPECT_EQ(c->open_orders(0), 0U);
    LLTS_EXPECT_EQ(c->live_orders(), 0ULL);
}

LLTS_TEST(ms_randomized_invariants) {
    // Random intents/acks/fills/cancels/duplicates across 4 strategies. Invariants:
    //   - account pos == sum strategy pos; account pending == sum strategy pending
    //   - every strategy's worst-case exposure within its budget; account within limits
    //   - no two live orders of the account cross each other (STP), checked against a mirror
    auto c = std::make_unique<Core>();
    core::StrategyBudget b{};
    b.max_long_pos = 60;
    b.max_short_pos = 60;
    b.max_order_qty = 10;
    b.max_open_orders = 40;
    b.self_trade_prevention = true;
    for (uint16_t i = 0; i < 4; ++i) {
        c->configure_strategy(i, b);
    }
    c->set_account_limits(core::AccountLimits{.max_long_pos = 150, .max_short_pos = 150});
    c->set_trading_armed(true);
    sim::FastPrng rng(42);
    std::vector<core::CoreAction> outbox;
    auto emit = [&](const core::CoreAction& a) { outbox.push_back(a); };
    uint64_t next_clord = 1, next_exec = 1;
    struct Live {
        uint64_t clord;
        int64_t leaves;
    };
    std::vector<Live> venue_live;  // orders the "venue" has
    uint64_t violations = 0;
    for (uint64_t step = 0; step < 200'000; ++step) {
        const uint64_t op = rng.uniform(100);
        if (op < 45) {
            const auto sid = static_cast<uint8_t>(rng.uniform(4));
            const Side side = rng.uniform(2) == 0 ? Side::BUY : Side::SELL;
            const int64_t px = 100 + static_cast<int64_t>(rng.uniform(11)) - 5;
            (void)c->on_intent(intent(next_clord++, sid, side, px, 1 + static_cast<int64_t>(rng.uniform(10))), step * 1000, emit);
        } else if (op < 55 && !venue_live.empty()) {
            const std::size_t k = rng.uniform(venue_live.size());
            (void)c->request_cancel(venue_live[k].clord, 0xFFFF, emit);
        } else if (op < 60) {
            (void)c->mass_cancel_strategy(static_cast<uint16_t>(rng.uniform(4)), emit);
        } else if (op < 63) {
            c->set_strategy_state(static_cast<uint16_t>(rng.uniform(4)), core::StrategyState::ACTIVE);
        }
        // "venue": process outbox
        for (const auto& a : outbox) {
            if (a.kind == core::CoreAction::Kind::SEND_NEW) {
                if (rng.uniform(20) == 0) {
                    (void)c->on_exec(rep(a.order.client_order_id, ExecType::REJECTED, 0, next_exec++));
                } else {
                    (void)c->on_exec(rep(a.order.client_order_id, ExecType::NEW_ACK, 0, next_exec++));
                    venue_live.push_back(Live{a.order.client_order_id, a.order.qty});
                }
            } else {
                for (std::size_t k = 0; k < venue_live.size(); ++k) {
                    if (venue_live[k].clord == a.order.orig_client_order_id) {
                        (void)c->on_exec(rep(venue_live[k].clord, ExecType::CANCELED, 0, next_exec++));
                        venue_live[k] = venue_live.back();
                        venue_live.pop_back();
                        break;
                    }
                }
            }
        }
        outbox.clear();
        // random fills (with duplicate delivery)
        if (!venue_live.empty() && rng.uniform(4) == 0) {
            const std::size_t k = rng.uniform(venue_live.size());
            const int64_t q = 1 + static_cast<int64_t>(rng.uniform(static_cast<uint64_t>(venue_live[k].leaves)));
            const uint64_t eid = next_exec++;
            const ExecType et = q == venue_live[k].leaves ? ExecType::FILL : ExecType::PARTIAL_FILL;
            (void)c->on_exec(rep(venue_live[k].clord, et, static_cast<int32_t>(q), eid));
            if (rng.uniform(3) == 0) {
                (void)c->on_exec(rep(venue_live[k].clord, et, static_cast<int32_t>(q), eid));
            }
            venue_live[k].leaves -= q;
            if (venue_live[k].leaves == 0) {
                venue_live[k] = venue_live.back();
                venue_live.pop_back();
            }
        }
        // invariants
        int64_t sp = 0, spb = 0, sps = 0;
        for (uint16_t i = 0; i < 4; ++i) {
            const int64_t p = c->strategy_position(i, 1), pb = c->strategy_pending_buy(i, 1), ps = c->strategy_pending_sell(i, 1);
            sp += p;
            spb += pb;
            sps += ps;
            if (p + pb > b.max_long_pos + 0 && pb > 0) {
                ++violations;
            }
            if (p - ps < -b.max_short_pos && ps > 0) {
                ++violations;
            }
        }
        if (sp != c->account_position(1) || spb != c->account_pending_buy(1) || sps != c->account_pending_sell(1)) {
            ++violations;
        }
        if ((c->account_pending_buy(1) > 0 && c->account_position(1) + c->account_pending_buy(1) > 150) ||
            (c->account_pending_sell(1) > 0 && c->account_position(1) - c->account_pending_sell(1) < -150)) {
            ++violations;
        }
        // STP: max live bid < min live ask (orders not pending cancel)
        int64_t max_bid = 0, min_ask = INT64_MAX;
        c->for_each_live([&](const core::CoreOrder& o) {
            if (o.state == core::CoreOrderState::PENDING_CANCEL) {
                return;
            }
            if (o.side == static_cast<uint8_t>(Side::BUY)) {
                max_bid = o.price > max_bid ? o.price : max_bid;
            } else {
                min_ask = o.price < min_ask ? o.price : min_ask;
            }
        });
        if (max_bid >= min_ask) {
            ++violations;
        }
        if (violations != 0) {
            std::printf("  violation at step %llu\n", static_cast<unsigned long long>(step));
            break;
        }
    }
    LLTS_EXPECT_EQ(violations, 0ULL);
    std::printf("  accepted=%llu stp=%llu risk=%llu dup_execs=%llu\n",
                static_cast<unsigned long long>(c->stats(0).accepted + c->stats(1).accepted + c->stats(2).accepted + c->stats(3).accepted),
                static_cast<unsigned long long>(c->stats(0).rejected_stp + c->stats(1).rejected_stp + c->stats(2).rejected_stp + c->stats(3).rejected_stp),
                static_cast<unsigned long long>(c->stats(0).rejected_risk + c->stats(1).rejected_risk + c->stats(2).rejected_risk + c->stats(3).rejected_risk),
                static_cast<unsigned long long>(c->duplicate_execs()));
    LLTS_EXPECT_GT(c->duplicate_execs(), 0ULL);
}

// RSK-01/02: the Tier 1 inline gate inside the node core (kill layers, collar, md staleness,
// hw_reserved). Budget / STP / throttle stay in the budget layer.
std::unique_ptr<Core> make_tier1_core() {
    auto c = make_core();
    c->enable_inline_risk(true);
    risk::InstrumentRiskConfig cfg{};
    cfg.max_collar_bps = 500;      // 5 % around the reference price
    cfg.max_long_pos = 120;
    cfg.max_short_pos = 120;
    cfg.max_md_age_ns = 1'000'000;  // 1 ms
    c->configure_instrument_risk(1, cfg);
    return c;
}

LLTS_TEST(ms_tier1_blocks_new_orders_without_fresh_market_data) {
    auto c = make_tier1_core();
    Sink s;
    // no market data yet -> stale
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 100, 1), 10, s), RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(c->stats(0).rejected_stale_md, 1ULL);
    c->on_market_data(1, 100, 10, false);
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 0, Side::BUY, 100, 1), 20, s), RejectReason::NONE);
    // FLAG_STALE snapshot (gap / md-gw down): opening orders blocked, cancels still flow
    c->on_market_data(1, 100, 30, true);
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 0, Side::BUY, 100, 1), 40, s), RejectReason::RISK_LIMIT);
    protocol::OrderIntent cx = intent(2, 0, Side::BUY, 100, 1);
    cx.action = static_cast<uint8_t>(protocol::OrderAction::CANCEL);
    cx.orig_client_order_id = 2;
    LLTS_EXPECT_EQ(c->on_intent(cx, 41, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(s.cancels(), 1U);
    // fresh again, then too old (> 1 ms without an update)
    c->on_market_data(1, 100, 50, false);
    LLTS_EXPECT_EQ(c->on_intent(intent(4, 0, Side::BUY, 100, 1), 60, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->on_intent(intent(5, 0, Side::BUY, 100, 1), 50 + 2'000'000, s), RejectReason::RISK_LIMIT);
    c->set_md_stale(1);
    LLTS_EXPECT_EQ(c->on_intent(intent(6, 0, Side::BUY, 100, 1), 50 + 2'000'001, s), RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(c->stats(0).rejected_stale_md, 4ULL);
}

LLTS_TEST(ms_tier1_price_collar_and_kill_layers) {
    auto c = make_tier1_core();
    Sink s;
    c->on_market_data(1, 1000, 1, false);
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 1051, 1), 2, s), RejectReason::INVALID_PRICE);  // +5.1 %
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 0, Side::SELL, 949, 1), 2, s), RejectReason::INVALID_PRICE);
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 0, Side::BUY, 1050, 1), 2, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->stats(0).rejected_collar, 2ULL);
    // strategy kill: only strategy 1 is halted
    c->set_strategy_gate(1, risk::TradingGateState::HALTED);
    LLTS_EXPECT_EQ(c->on_intent(intent(4, 1, Side::BUY, 1000, 1), 3, s), RejectReason::KILL_SWITCH);
    LLTS_EXPECT_EQ(c->on_intent(intent(5, 0, Side::BUY, 1000, 1), 3, s), RejectReason::NONE);
    c->set_strategy_gate(1, risk::TradingGateState::ACTIVE);
    // instrument kill / account kill block everyone
    c->set_instrument_gate(1, risk::TradingGateState::HALTED);
    LLTS_EXPECT_EQ(c->on_intent(intent(6, 0, Side::BUY, 1000, 1), 4, s), RejectReason::KILL_SWITCH);
    c->set_instrument_gate(1, risk::TradingGateState::ACTIVE);
    c->set_account_gate(risk::TradingGateState::HALTED);
    LLTS_EXPECT_EQ(c->on_intent(intent(7, 2, Side::BUY, 1000, 1), 5, s), RejectReason::KILL_SWITCH);
    c->set_account_gate(risk::TradingGateState::ACTIVE);
    LLTS_EXPECT_EQ(c->on_intent(intent(8, 2, Side::BUY, 1000, 1), 6, s), RejectReason::NONE);
    LLTS_EXPECT_EQ(c->stats(1).rejected_kill + c->stats(0).rejected_kill + c->stats(2).rejected_kill, 3ULL);
}

LLTS_TEST(ms_tier1_worst_case_includes_hw_reserved) {
    auto c = make_tier1_core();
    Sink s;
    c->on_market_data(1, 1000, 1, false);
    LLTS_EXPECT_EQ(c->on_intent(intent(1, 0, Side::BUY, 1000, 50), 2, s), RejectReason::NONE);
    // the budget layer alone would allow +50 more (account 150); hardware already reserves 30
    c->set_hw_reserved(1, 30, 0);
    LLTS_EXPECT_EQ(c->on_intent(intent(2, 1, Side::BUY, 1000, 50), 3, s), RejectReason::RISK_LIMIT);  // 50+30+50 > 120
    LLTS_EXPECT_EQ(c->on_intent(intent(3, 1, Side::BUY, 1000, 40), 3, s), RejectReason::NONE);         // 50+30+40 = 120
    c->set_hw_reserved(1, 0, 0);
    LLTS_EXPECT_EQ(c->on_intent(intent(4, 2, Side::BUY, 1000, 30), 4, s), RejectReason::NONE);         // 90+30 = 120
}

// RSK-03: LinkDown / AckTimeout / unreconciled replay -> UNKNOWN, exposure kept until resolved.
LLTS_TEST(ms_unknown_on_link_down_keeps_exposure_until_resolved) {
    auto c = make_core();
    Sink s;
    auto on_venue = [](protocol::OrderIntent in, uint16_t v) {
        in.header.src_id = v;
        return in;
    };
    LLTS_REQUIRE(c->on_intent(on_venue(intent(1, 0, Side::BUY, 100, 5), 1), 10, s) == RejectReason::NONE);
    LLTS_REQUIRE(c->on_intent(on_venue(intent(2, 0, Side::BUY, 99, 5), 1), 10, s) == RejectReason::NONE);
    LLTS_REQUIRE(c->on_intent(on_venue(intent(3, 1, Side::BUY, 98, 5), 0), 10, s) == RejectReason::NONE);
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::NEW_ACK, 0, 0)));
    // venue 1 session lost: its two orders become UNKNOWN, venue 0 untouched
    LLTS_EXPECT_EQ(c->mark_venue_unknown(1), 2U);
    LLTS_EXPECT_EQ(c->unknown_orders(), 2ULL);
    LLTS_EXPECT_TRUE(c->order(1)->state == core::CoreOrderState::UNKNOWN);
    LLTS_EXPECT_TRUE(c->order(3)->state == core::CoreOrderState::PENDING_NEW);
    LLTS_EXPECT_EQ(c->account_pending_buy(1), 15);  // nothing released
    // late fill on an UNKNOWN order: applied, resolves it
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::PARTIAL_FILL, 2, 501)));
    LLTS_EXPECT_TRUE(c->order(1)->state == core::CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(c->unknown_orders(), 1ULL);
    LLTS_EXPECT_EQ(c->account_position(1), 2);
    // mass cancel reaches the UNKNOWN order (cancel emitted, still UNKNOWN until answered)
    Sink mc;
    LLTS_EXPECT_EQ(c->mass_cancel_strategy(0, mc), 2U);
    LLTS_EXPECT_EQ(mc.cancels(), 2U);
    LLTS_EXPECT_TRUE(c->order(2)->state == core::CoreOrderState::UNKNOWN);
    LLTS_EXPECT_EQ(c->unknown_orders(), 1ULL);
    // reconciliation: the gateway still holds id 2 live -> resolved to its pre-UNKNOWN intent
    LLTS_EXPECT_TRUE(c->resolve_unknown_live(2));
    LLTS_EXPECT_TRUE(c->order(2)->state == core::CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(c->unknown_orders(), 0ULL);
    LLTS_EXPECT_TRUE(c->on_exec(rep(2, ExecType::CANCELED, 0, 502)));
    LLTS_EXPECT_EQ(c->account_pending_buy(1), 8);  // 3 (id 1 leaves) + 5 (id 3)
}

LLTS_TEST(ms_unknown_on_ack_timeout_and_after_replay) {
    auto c = make_core();
    Sink s;
    LLTS_REQUIRE(c->on_intent(intent(1, 0, Side::SELL, 120, 3), 1'000, s) == RejectReason::NONE);
    LLTS_REQUIRE(c->on_intent(intent(2, 0, Side::SELL, 121, 3), 4'000, s) == RejectReason::NONE);
    LLTS_EXPECT_TRUE(c->on_exec(rep(2, ExecType::NEW_ACK, 0, 0)));
    // only the un-acked order times out; the returned venue mask says which venue to reconcile
    LLTS_EXPECT_EQ(c->mark_ack_timeouts(3'000, 5'000), 0U);
    LLTS_EXPECT_EQ(c->mark_ack_timeouts(7'000, 5'000), 1U);
    LLTS_EXPECT_EQ(c->unknown_orders(), 1ULL);
    LLTS_EXPECT_TRUE(c->order(1)->state == core::CoreOrderState::UNKNOWN);
    LLTS_EXPECT_TRUE(c->on_exec(rep(1, ExecType::REJECTED, 0, 601)));  // terminal answer closes it
    LLTS_EXPECT_EQ(c->unknown_orders(), 0ULL);
    LLTS_EXPECT_EQ(c->account_pending_sell(1), 3);
    // core restart: replayed orders are UNKNOWN until reconciled
    LLTS_EXPECT_EQ(c->mark_all_unknown(), 1U);
    LLTS_EXPECT_EQ(c->unknown_orders(), 1ULL);
    // a crossing STP cancel must not silently drop the UNKNOWN marker
    Sink x;
    c->set_stp_policy(core::StpPolicy::CANCEL_RESTING);
    LLTS_EXPECT_EQ(c->on_intent(intent(5, 1, Side::BUY, 125, 1), 8'000, x), RejectReason::NONE);
    LLTS_EXPECT_EQ(x.cancels(), 1U);
    LLTS_EXPECT_EQ(c->unknown_orders(), 1ULL);
    LLTS_EXPECT_TRUE(c->on_exec(rep(2, ExecType::CANCELED, 0, 602)));
    LLTS_EXPECT_EQ(c->unknown_orders(), 0ULL);
}

LLTS_TEST(ms_fair_scheduler_flooder_cannot_starve) {
    core::FairIntentScheduler<4> sch(4);
    for (uint16_t i = 0; i < 3; ++i) {
        sch.set_active(i, true);
    }
    std::array<uint64_t, 4> backlog{1'000'000, 10, 10, 0};  // strategy 0 floods
    std::array<uint64_t, 4> served_round{};
    uint64_t rounds_until_small_done = 0;
    for (uint64_t r = 0; r < 100; ++r) {
        (void)sch.run_round(
            [&](uint16_t sid, protocol::OrderIntent& in) {
                if (backlog[sid] == 0) {
                    return false;
                }
                --backlog[sid];
                in.strategy_id = static_cast<uint8_t>(sid);
                return true;
            },
            [&](const protocol::OrderIntent& in) { ++served_round[in.strategy_id]; });
        if (backlog[1] == 0 && backlog[2] == 0 && rounds_until_small_done == 0) {
            rounds_until_small_done = r + 1;
        }
    }
    LLTS_EXPECT_EQ(rounds_until_small_done, 3ULL);  // 10 intents / quantum 4
    LLTS_EXPECT_EQ(sch.served(1), 10ULL);
    LLTS_EXPECT_EQ(sch.served(0), 400ULL);
}

LLTS_TEST(sor_marketable_sweep_fees_and_health) {
    exec::SmartOrderRouter<8> sor;
    sor.set_venue_count(3);
    for (std::size_t v = 0; v < 3; ++v) {
        sor.venue(v).healthy = true;
        sor.venue(v).latency_ns = 10 * (v + 1);
    }
    sor.update_quote(0, 99, 10, 101, 5, 1);
    sor.update_quote(1, 99, 10, 101, 8, 1);
    sor.update_quote(2, 98, 10, 100, 3, 1);
    sor.venue(1).taker_fee_x = 2'000;  // 0.2 tick
    std::array<exec::RouteSlice, 8> out{};
    // buy 12 limit 101: venue 2 (100) first, then venue 0 (101 no fee), then venue 1
    std::size_t n = sor.route_marketable(Side::BUY, 101, 12, 2, out);
    LLTS_REQUIRE(n == 3U);
    LLTS_EXPECT_EQ(out[0].venue, 2);
    LLTS_EXPECT_EQ(out[0].qty, 3);
    LLTS_EXPECT_EQ(out[1].venue, 0);
    LLTS_EXPECT_EQ(out[1].qty, 5);
    LLTS_EXPECT_EQ(out[2].venue, 1);
    LLTS_EXPECT_EQ(out[2].qty, 4);
    // limit 100: only venue 2 qualifies; remainder rests there
    n = sor.route_marketable(Side::BUY, 100, 12, 2, out);
    LLTS_REQUIRE(n == 1U);
    LLTS_EXPECT_EQ(out[0].venue, 2);
    LLTS_EXPECT_EQ(out[0].qty, 12);
    // unhealthy venue skipped
    sor.venue(2).healthy = false;
    n = sor.route_marketable(Side::SELL, 99, 4, 2, out);
    LLTS_REQUIRE(n == 1U);
    LLTS_EXPECT_EQ(out[0].venue, 0);  // same bid as venue 1 but no fee
    // stale quotes skipped
    sor.set_max_quote_age(100);
    sor.update_quote(0, 99, 10, 101, 5, 1000);
    n = sor.route_marketable(Side::SELL, 99, 4, 1050, out);
    LLTS_REQUIRE(n == 1U);
    LLTS_EXPECT_EQ(out[0].venue, 0);
    sor.venue(0).healthy = false;
    sor.venue(1).healthy = false;
    LLTS_EXPECT_EQ(sor.route_marketable(Side::SELL, 99, 4, 1050, out), 0U);
    LLTS_EXPECT_EQ(sor.stats().no_route, 1ULL);
}

LLTS_TEST(sor_passive_fee_then_load_then_latency) {
    exec::SmartOrderRouter<8> sor;
    sor.set_venue_count(2);
    sor.venue(0).healthy = true;
    sor.venue(1).healthy = true;
    sor.venue(0).latency_ns = 5;
    sor.venue(1).latency_ns = 50;
    LLTS_EXPECT_EQ(sor.route_passive(0), 0);
    sor.venue(0).outstanding = 3;
    LLTS_EXPECT_EQ(sor.route_passive(0), 1);
    sor.venue(1).maker_fee_x = 1;
    LLTS_EXPECT_EQ(sor.route_passive(0), 0);
    sor.venue(0).healthy = false;
    LLTS_EXPECT_EQ(sor.route_passive(0), 1);
    sor.venue(1).healthy = false;
    LLTS_EXPECT_EQ(sor.route_passive(0), -1);
}

LLTS_TEST_MAIN()
