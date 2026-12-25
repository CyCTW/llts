// Fills whose ExecID was used before. The same fill twice (gateway and drop copy, or sent again) counts
// once. A venue that starts over may use its ids again: a fill of another order counts, and both are
// remembered under the id. Anything that cannot be told apart safely is not counted and is reported.

#include "tests/test_framework.hpp"

#include <cstdint>
#include <memory>
#include <vector>

#include "llts/core/trading_core.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/persistence/node_decisions.hpp"
#include "llts/persistence/node_snapshot.hpp"

using namespace llts;
using core::ExecConflict;
using protocol::ExecType;
using protocol::OrderAction;
using protocol::Side;

namespace {

using TC = core::TradingCore<core::NodeCoreTraits>;

struct Sink {
    std::size_t fills{0};
    bool order(const protocol::OrderIntent&, bool) { return true; }
    void notify(const protocol::ExecutionReport& r, int32_t) {
        const auto t = static_cast<ExecType>(r.exec_type);
        fills += t == ExecType::FILL || t == ExecType::PARTIAL_FILL ? 1U : 0U;
    }
    template <class T>
    void record(core::CoreRecordKind, const T&) {}
};

struct Bench {
    core::TradingCoreConfig cfg{};
    std::unique_ptr<TC> tc;
    Sink s;
    uint64_t now{1'000};

    Bench() {
        cfg.strategy_slots = 4;
        cfg.rings = 2;
        cfg.strategy_limits.max_long_pos = 1'000'000;
        cfg.strategy_limits.max_short_pos = 1'000'000;
        cfg.strategy_limits.max_order_qty = 1'000'000;
        cfg.strategy_limits.max_notional_ticks = 1'000'000'000'000;
        cfg.strategy_limits.max_open_orders = 1'000;
        cfg.ack_timeout_ns = 0;
        tc = std::make_unique<TC>(cfg);
        tc->eng.set_account_limits(risk::AccountLimits{.max_long_pos = 1'000'000, .max_short_pos = 1'000'000});
        tc->eng.set_trading_armed(true);
    }
    void send(OrderAction a, uint64_t id, uint64_t orig, int32_t qty) {
        protocol::OrderIntent in{};
        in.client_order_id = id;
        in.orig_client_order_id = orig;
        in.price_ticks = 100;
        in.qty = qty;
        in.instrument_id = 1;
        in.side = static_cast<uint8_t>(Side::BUY);
        in.action = static_cast<uint8_t>(a);
        tc->intent(core::CoreInput{in, 1U, 0, 1U}, ++now, s);  // only venue 0 is healthy
    }
    protocol::ExecutionReport rep(uint64_t id, ExecType t, uint64_t exec_id, int32_t qty, int32_t leaves, int64_t px = 100,
                                  uint8_t side = 0) const {
        return exec::make_exec_report(id, exec_id, t, protocol::OrderStatus::NONE, px, qty, leaves, 1, side, now, 0);
    }
    void open(uint64_t id, int32_t qty) {
        send(OrderAction::NEW, id, 0, qty);
        LLTS_REQUIRE(tc->eng.order(id) != nullptr && tc->eng.order(id)->venue == 0);
        tc->report(rep(id, ExecType::NEW_ACK, 0, 0, qty), s);
    }
    void replace(uint64_t from, uint64_t to, int32_t qty, int32_t leaves) {
        send(OrderAction::REPLACE, to, from, qty);
        tc->report(rep(from, ExecType::REPLACED, to, qty, leaves), s);
        LLTS_REQUIRE(tc->eng.order(to) != nullptr && tc->eng.order(to)->state == core::CoreOrderState::LIVE);
    }
    void gateway(uint64_t id, uint64_t exec_id, int32_t qty, int32_t leaves, int64_t px = 100) {  // OUCH: no side
        tc->report(rep(id, leaves == 0 ? ExecType::FILL : ExecType::PARTIAL_FILL, exec_id, qty, leaves, px), s);
    }
    void drop_copy(uint64_t id, uint64_t exec_id, int32_t qty, int32_t leaves, int64_t px = 100, Side side = Side::BUY) {
        (void)tc->drop_copy(0, rep(id, leaves == 0 ? ExecType::FILL : ExecType::PARTIAL_FILL, exec_id, qty, leaves, px,
                                   static_cast<uint8_t>(side)), s);
    }
    [[nodiscard]] int64_t pos() const { return tc->eng.account_position(1); }
    [[nodiscard]] const core::ExecReuse& reuse() const { return tc->eng.exec_reuse(); }
};

}  // namespace

LLTS_TEST(reused_id_of_another_order_counts_and_both_are_remembered) {
    Bench b;
    b.open(11, 10);
    b.open(12, 10);
    b.gateway(11, 7, 3, 7);
    b.drop_copy(11, 7, 3, 7);
    LLTS_EXPECT_EQ(b.pos(), 3);
    b.drop_copy(12, 7, 4, 6);  // the venue started over: id 7 again
    b.gateway(12, 7, 4, 6);
    LLTS_EXPECT_EQ(b.pos(), 7);
    for (int k = 0; k < 3; ++k) {  // either of them again, either way
        b.gateway(11, 7, 3, 7);
        b.drop_copy(12, 7, 4, 6);
        b.gateway(12, 7, 4, 6);
        b.drop_copy(11, 7, 3, 7);
    }
    LLTS_EXPECT_EQ(b.pos(), 7);
    LLTS_EXPECT_EQ(b.s.fills, 2U);
    LLTS_EXPECT_EQ(b.reuse().counted, 1ULL);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 0ULL);
    b.open(13, 10);  // and a third one, with the same numbers as the first
    b.gateway(13, 7, 3, 7);
    b.drop_copy(13, 7, 3, 7);
    LLTS_EXPECT_EQ(b.pos(), 10);
    LLTS_EXPECT_EQ(b.reuse().counted, 2ULL);
}

// One source names the order before, the other the order after any number of replaces.
LLTS_TEST(ids_of_a_replace_chain_are_one_order) {
    Bench b;
    b.open(21, 10);
    b.replace(21, 22, 12, 12);
    b.replace(22, 23, 14, 14);
    b.replace(23, 24, 16, 16);
    b.drop_copy(24, 7, 3, 13);
    b.gateway(21, 7, 3, 13);
    b.gateway(22, 7, 3, 13);
    b.gateway(24, 7, 3, 13);
    LLTS_EXPECT_EQ(b.pos(), 3);
    LLTS_EXPECT_EQ(b.reuse().counted + b.reuse().conflicts, 0ULL);
    // Also while the last replace is still on its way.
    b.send(OrderAction::REPLACE, 25, 24, 20);
    b.gateway(24, 8, 2, 11);
    b.drop_copy(25, 8, 2, 11);
    LLTS_EXPECT_EQ(b.pos(), 5);
    LLTS_EXPECT_EQ(b.reuse().counted + b.reuse().conflicts, 0ULL);
}

LLTS_TEST(same_order_with_other_content_is_not_counted_and_shown) {
    Bench b;
    b.open(31, 100);
    b.gateway(31, 7, 3, 97);
    b.drop_copy(31, 7, 4, 96);  // quantity
    LLTS_EXPECT_EQ(b.pos(), 3);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 1ULL);
    LLTS_EXPECT_EQ(b.reuse().reason, static_cast<uint64_t>(ExecConflict::CONTENT));
    LLTS_EXPECT_EQ(b.reuse().exec_id, 7ULL);
    LLTS_EXPECT_EQ(b.reuse().first.qty, 3);
    LLTS_EXPECT_EQ(b.reuse().second.qty, 4);
    b.gateway(31, 7, 4, 96);  // the same conflicting content again is no second conflict
    LLTS_EXPECT_EQ(b.reuse().conflicts, 1ULL);
    b.gateway(31, 7, 3, 97, 101);  // price
    b.drop_copy(31, 7, 3, 90);     // left
    b.drop_copy(31, 7, 3, 97, 100, Side::SELL);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 4ULL);
    LLTS_EXPECT_EQ(b.pos(), 3);
    LLTS_EXPECT_EQ(b.s.fills, 1U);
}

// A field one source does not give is no difference, whichever comes first.
LLTS_TEST(missing_fields_are_no_difference) {
    Bench b;
    b.open(41, 100);
    b.drop_copy(41, 7, 3, 97);
    b.tc->report(b.rep(41, ExecType::PARTIAL_FILL, 7, 3, 0, 0), b.s);  // neither price nor side nor what is left
    b.tc->report(b.rep(41, ExecType::PARTIAL_FILL, 8, 2, 0, 0), b.s);
    b.drop_copy(41, 8, 2, 95);
    LLTS_EXPECT_EQ(b.pos(), 5);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 0ULL);
    LLTS_EXPECT_EQ(b.reuse().counted, 0ULL);
}

// What a closed order may still have traded is what the venue may have traded, not 0.
LLTS_TEST(late_fill_of_a_closed_order_with_a_reused_id) {
    Bench b;
    b.open(51, 10);
    b.gateway(51, 7, 1, 9);
    b.gateway(51, 9, 1, 8);
    b.open(52, 10);
    b.gateway(52, 8, 3, 7);
    b.tc->report(b.rep(52, ExecType::CANCELED, 0, 7, 0), b.s);
    LLTS_EXPECT_EQ(b.pos(), 5);
    b.drop_copy(52, 9, 8, 0);  // 7 were left
    LLTS_EXPECT_EQ(b.pos(), 5);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 1ULL);
    LLTS_EXPECT_EQ(b.reuse().reason, static_cast<uint64_t>(ExecConflict::TOO_MUCH));
    b.gateway(52, 7, 7, 0);
    b.drop_copy(52, 7, 7, 0);
    LLTS_EXPECT_EQ(b.pos(), 12);
    LLTS_EXPECT_EQ(b.reuse().counted, 1ULL);
}

LLTS_TEST(order_that_is_not_on_record_or_at_another_venue_is_not_counted) {
    Bench b;
    b.open(61, 10);
    b.gateway(61, 7, 1, 9);
    b.drop_copy(999, 7, 1, 9);
    b.gateway(999, 7, 1, 9);
    LLTS_EXPECT_EQ(b.pos(), 1);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 1ULL);
    LLTS_EXPECT_EQ(b.reuse().reason, static_cast<uint64_t>(ExecConflict::ORDER_GONE));
    // The id space is per venue: id 9 of venue 1 cannot be a fill at venue 0.
    const uint64_t id = exec::venue_exec_id(1, 9);
    b.open(62, 10);
    b.gateway(61, id, 1, 8);
    b.gateway(62, id, 1, 9);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 2ULL);
    LLTS_EXPECT_EQ(b.reuse().reason, static_cast<uint64_t>(ExecConflict::VENUE));
}

// The engine alone, with few slots: the order's record is really recycled.
LLTS_TEST(recycled_order_record) {
    auto c = std::make_unique<core::MultiStrategyCore<4, 64, 4>>();
    risk::RiskLimits l{};
    l.max_long_pos = l.max_short_pos = l.max_order_qty = 1'000'000;
    l.max_notional_ticks = 1'000'000'000'000;
    l.max_open_orders = 1'000;
    l.trading_armed = true;
    c->configure_strategy(0, l);
    c->set_account_limits(risk::AccountLimits{.max_long_pos = 1'000'000, .max_short_pos = 1'000'000});
    c->set_trading_armed(true);
    const auto fill = [&](uint64_t id, uint64_t exec_id, int32_t qty) {
        return c->on_exec(exec::make_exec_report(id, exec_id, ExecType::FILL, protocol::OrderStatus::FILLED, 100, qty, 0, 1, 0, 1, 0));
    };
    const auto trade = [&](uint64_t id, uint64_t exec_id, int32_t qty) {
        protocol::OrderIntent in{};
        in.client_order_id = id;
        in.price_ticks = 100;
        in.qty = qty;
        in.instrument_id = 1;
        in.side = static_cast<uint8_t>(Side::BUY);
        in.action = static_cast<uint8_t>(OrderAction::NEW);
        LLTS_REQUIRE(c->restore_order(in));
        LLTS_REQUIRE(fill(id, exec_id, qty));
    };
    trade(1, 1'000, 5);
    trade(2, 1'001, 6);
    for (uint64_t id = 3; id < 200; ++id) {
        trade(id, 1'000 + id, 1);
    }
    LLTS_REQUIRE(c->order(1) == nullptr && c->order(2) == nullptr);
    const int64_t pos = c->account_position(1);
    LLTS_EXPECT_FALSE(fill(1, 1'000, 5));  // the same fill once more: known by its own order id
    LLTS_EXPECT_EQ(c->exec_reuse().conflicts, 0ULL);
    LLTS_EXPECT_FALSE(fill(2, 1'000, 6));  // of an order nobody knows any more
    LLTS_EXPECT_EQ(c->exec_reuse().conflicts, 1ULL);
    LLTS_EXPECT_EQ(c->exec_reuse().reason, static_cast<uint64_t>(ExecConflict::ORDER_GONE));
    LLTS_EXPECT_EQ(c->account_position(1), pos);
}

// What a takeover or a restart from a snapshot knows: every content, the counters, the last conflict.
LLTS_TEST(snapshot_keeps_the_contents_and_the_conflict) {
    Bench a, b;
    a.open(71, 10);
    a.open(72, 10);
    a.gateway(71, 7, 3, 7);
    a.gateway(72, 7, 4, 6);
    a.drop_copy(71, 7, 2, 8);
    capture::ByteWriter w;
    LLTS_REQUIRE(a.tc->save_state(w));
    capture::ByteReader r{w.b.data(), w.b.size()};
    LLTS_REQUIRE(b.tc->load_state(r));
    LLTS_EXPECT_TRUE(a.tc->state().crc == b.tc->state().crc);
    for (Bench* x : {&a, &b}) {
        x->drop_copy(71, 7, 3, 7);
        x->drop_copy(72, 7, 4, 6);
        x->gateway(71, 7, 2, 8);
        LLTS_EXPECT_EQ(x->pos(), 7);
        LLTS_EXPECT_EQ(x->reuse().counted, 1ULL);
        LLTS_EXPECT_EQ(x->reuse().conflicts, 1ULL);
        LLTS_EXPECT_EQ(x->reuse().first.qty, 3);
        LLTS_EXPECT_EQ(x->reuse().second.qty, 2);
    }
    LLTS_EXPECT_TRUE(a.tc->state().crc == b.tc->state().crc);
}

// The table holds 65,536 ids. Beyond that old ones are forgotten, which is counted; recent ones are not.
LLTS_TEST(full_table_forgets_old_ids_and_says_so) {
    Bench b;
    b.open(81, 200'000);
    for (int32_t k = 1; k <= 100'000; ++k) {
        b.gateway(81, static_cast<uint64_t>(k), 1, 200'000 - k);
    }
    LLTS_EXPECT_EQ(b.pos(), 100'000);
    LLTS_EXPECT_GT(b.reuse().evicted, 0ULL);
    b.drop_copy(81, 100'000, 1, 100'000);
    LLTS_EXPECT_EQ(b.pos(), 100'000);
    LLTS_EXPECT_EQ(b.reuse().conflicts, 0ULL);
}

LLTS_TEST_MAIN()
