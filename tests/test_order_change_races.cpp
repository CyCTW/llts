// Order change races between the strategy host, the trading core and the venue.
//
// Every scenario drives the real StrategyHost and the real TradingCore against each other, the
// test only decides in which order the messages in flight are read:
//
//   strategy decision -> StrategyHost -> [intent ring] -> TradingCore -> [order ring] -> venue
//                              ^------- [fill ring] <-------'    ^---- venue report ----'
//
//   * a cancel that crosses the REPLACED of the same order reaches the successor;
//   * a refused cancel the core sent on its own is not mistaken for a refused replace;
//   * a venue rejection keyed by the successor id leaves the original working on both sides;
//   * a replace the core undoes on its own (not recorded, or never seen by the gateway) is
//     answered to the strategy.

#include "tests/test_framework.hpp"

#include <cstdint>
#include <memory>
#include <vector>

#include "llts/core/trading_core.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/strategy/strategy_host.hpp"

using namespace llts;
using core::CoreOrderState;
using protocol::ExecType;
using protocol::OrderAction;
using protocol::RejectReason;
using protocol::Side;
using Decide = strategy::QuoteActionKind;

namespace {

struct Recorder {
    std::vector<exec::OuchOutboundDecoded> seen;
    std::vector<RejectReason> refused;  // decisions the host refused locally
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch&) noexcept {}
    void on_exec_report(const exec::OuchOutboundDecoded& d) noexcept { seen.push_back(d); }
    void on_order_submitted(Side, uint64_t, int64_t, uint32_t) noexcept {}
    void on_decision_rejected(const strategy::StrategyDecision&, RejectReason why) noexcept { refused.push_back(why); }

    [[nodiscard]] std::size_t rejected(exec::OuchInboundType what) const {
        std::size_t n = 0;
        for (const auto& d : seen) {
            n += d.type == exec::OuchOutboundType::REJECTED && d.rejected.orig_msg_type == static_cast<uint8_t>(what);
        }
        return n;
    }
};
static_assert(strategy::StrategyConcept<Recorder>);

struct IntentRing {
    std::vector<protocol::OrderIntent> v;
    bool push(const protocol::OrderIntent& in) {
        v.push_back(in);
        return true;
    }
};

// Core output: what reached the order ring and the fill ring.
struct Sink {
    std::vector<protocol::OrderIntent> wire;
    std::vector<protocol::ExecutionReport> up;
    bool journal_full{false};  // NEW / REPLACE cannot be recorded -> not routed
    bool order(const protocol::OrderIntent& o, bool opening) {
        if (journal_full && opening) {
            return false;
        }
        wire.push_back(o);
        return true;
    }
    void notify(const protocol::ExecutionReport& r, int32_t) { up.push_back(r); }
    template <class T>
    void record(core::CoreRecordKind, const T&) {}
};

using Core = core::TradingCore<core::PipelineCoreTraits<>>;

core::TradingCoreConfig core_config() {
    core::TradingCoreConfig c{};
    c.strategy_slots = 1;
    c.ack_timeout_ns = 0;
    return c;
}

protocol::ExecutionReport venue(uint64_t clord, ExecType et, int64_t px = 0, int32_t last = 0, int32_t leaves = 0,
                                uint64_t exec_id = 0) {
    return exec::make_exec_report(clord, exec_id, et, protocol::OrderStatus::NONE, px, last, leaves, 1, 0, 2'000, 0);
}

struct World {
    Recorder strat;
    IntentRing intents;
    Sink sink;
    strategy::StrategyHost<Recorder> host{strat, strategy::HostConfig{.instrument_id = 1, .strategy_id = 0},
                                          exec::OrderIdGenerator(1, 0, 1, 1)};
    std::unique_ptr<Core> core{std::make_unique<Core>(core_config())};
    std::size_t core_at{0}, host_at{0};
    uint64_t t{10};

    World() { core->eng.set_trading_armed(true); }

    // Strategy decision -> intent ring. Returns the id of the intent, 0 if the host refused it.
    uint64_t decide(Decide k, uint64_t orig, int64_t px = 0, uint32_t qty = 10) {
        strategy::DecisionBatch b{};
        b.push({.action = k, .side = Side::BUY, .orig_clord_id = orig, .price_ticks = px, .qty = qty});
        const std::size_t n = intents.v.size();
        (void)host.submit(b, ++t, intents);
        return intents.v.size() > n ? intents.v.back().client_order_id : 0;
    }
    void core_reads_intents() {
        while (core_at < intents.v.size()) {
            core->intent(core::CoreInput{intents.v[core_at++], 1U, 0, 1U}, ++t, sink);
        }
    }
    void host_reads_reports() {
        while (host_at < sink.up.size()) {
            host.on_report(sink.up[host_at++], intents);
        }
    }
    void from_venue(const protocol::ExecutionReport& r) { core->report(r, sink); }
    // A live order both sides agree on.
    uint64_t live_order(int64_t px = 100) {
        const uint64_t a = decide(Decide::NEW_ORDER, 0, px);
        core_reads_intents();
        from_venue(venue(a, ExecType::NEW_ACK, px, 0, 10));
        host_reads_reports();
        return a;
    }
    [[nodiscard]] std::size_t cancels_on_wire(uint64_t clord) const {
        std::size_t n = 0;
        for (const auto& o : sink.wire) {
            n += o.action == static_cast<uint8_t>(OrderAction::CANCEL) && o.client_order_id == clord;
        }
        return n;
    }
    [[nodiscard]] CoreOrderState state(uint64_t clord) const {
        const auto* o = core->eng.order(clord);
        return o == nullptr ? CoreOrderState::EMPTY : o->state;
    }
};

protocol::OrderIntent cancel_of(uint64_t clord, uint8_t sid = 0) {
    protocol::OrderIntent in{};
    in.client_order_id = clord;
    in.orig_client_order_id = clord;
    in.instrument_id = 1;
    in.side = static_cast<uint8_t>(Side::BUY);
    in.action = static_cast<uint8_t>(OrderAction::CANCEL);
    in.strategy_id = sid;
    return in;
}

}  // namespace

// Whoever sent CANCEL(A) had not seen REPLACED(A -> B) yet. The core used to answer "A is already
// terminal", send nothing and leave B working.
LLTS_TEST(cancel_crossing_replaced_reaches_the_successor) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    LLTS_REQUIRE(w.state(a) == CoreOrderState::REPLACED);

    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 20, w.sink);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 0U);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::PENDING_CANCEL);
    // asked again: one change in flight, nothing more is sent
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 21, w.sink);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    w.from_venue(venue(b, ExecType::CANCELED, 0, 10, 0));
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    // the chain ended: a late cancel is a no-op
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 22, w.sink);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
}

LLTS_TEST(cancel_follows_a_chain_of_replaces_and_respects_ownership) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    w.host_reads_reports();
    const uint64_t c = w.decide(Decide::REPLACE_ORDER, b, 102);
    w.core_reads_intents();
    LLTS_REQUIRE(w.state(b) == CoreOrderState::PENDING_REPLACE);
    // another strategy cannot reach the successor through the old id
    LLTS_EXPECT_TRUE(w.core->eng.request_cancel(a, 1, [](const core::CoreAction&) {}) == RejectReason::UNKNOWN_ORDER);
    // B is being replaced itself: the cancel waits for whichever order survives
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 30, w.sink);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 0U);
    w.from_venue(venue(b, ExecType::REPLACED, 102, 10, 10, c));
    LLTS_EXPECT_EQ(w.cancels_on_wire(c), 1U);
    LLTS_EXPECT_TRUE(w.state(c) == CoreOrderState::PENDING_CANCEL);
}

// The other direction: the venue acknowledged the successor before it confirmed the replace. The
// strategy already works with B, the core still waits for REPLACED.
LLTS_TEST(cancel_of_an_acknowledged_successor_waits_for_replaced) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.from_venue(venue(b, ExecType::NEW_ACK, 101, 0, 10));
    w.host_reads_reports();
    LLTS_REQUIRE(w.decide(Decide::CANCEL_ORDER, b) == b);
    w.core_reads_intents();
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    w.from_venue(venue(b, ExecType::CANCELED, 0, 10, 0));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
}

// The core cancels A on its own (mass cancel, kill, self-trade prevention) and the venue refuses.
// The host has a replace of A in the intent ring, which the core accepts afterwards. The host used
// to read the refusal as "replace refused" and lost track of the successor.
LLTS_TEST(refused_core_cancel_is_not_a_refused_replace) {
    World w;
    const uint64_t a = w.live_order();
    LLTS_REQUIRE(w.core->eng.cancel_strategy(0, w.core->dispatcher(w.sink)) == 1U);
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);  // still in the intent ring
    w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 0U);
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::CANCEL_ORDER), 0U);  // it never asked for one
    LLTS_EXPECT_EQ(w.host.stats().replaces_refused, 0U);
    // the replace is still in flight: a second change waits
    LLTS_EXPECT_EQ(w.decide(Decide::REPLACE_ORDER, a, 102), 0U);
    w.core_reads_intents();
    LLTS_REQUIRE(w.state(b) == CoreOrderState::PENDING_SUCCESSOR);
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.host.stats().replaces_done, 1U);
    LLTS_EXPECT_EQ(w.host.stats().untracked_reports, 0U);
    // both sides work with B: the strategy can still cancel it
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, b), b);
    w.core_reads_intents();
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
}

// Every refusal of a replace names the successor id in exec_id: the core's own refusal, the
// venue's (which has only the original's id on the wire) and that of an order the core holds.
LLTS_TEST(refused_replace_names_its_successor) {
    World w;
    const uint64_t a = w.live_order();
    // venue refusal
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
    LLTS_EXPECT_EQ(w.sink.up.back().exec_id, b);
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 1U);
    // core refusal while its own cancel is pending
    LLTS_REQUIRE(w.core->eng.cancel_strategy(0, w.core->dispatcher(w.sink)) == 1U);
    const uint64_t c = w.decide(Decide::REPLACE_ORDER, a, 102);
    LLTS_REQUIRE(c != 0U);
    w.core_reads_intents();
    LLTS_EXPECT_EQ(w.sink.up.back().exec_id, c);
    LLTS_EXPECT_EQ(w.sink.up.back().reject_reason, static_cast<uint8_t>(RejectReason::THROTTLED));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 2U);
    // the refused cancel that follows names nothing
    w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
    LLTS_EXPECT_EQ(w.sink.up.back().exec_id, 0U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
}

// The venue refuses the replacement id itself (REJECTED(B), e.g. a duplicate id) instead of the
// change of A. The core kept A, the host released the order: a live order nobody managed.
LLTS_TEST(rejected_successor_id_keeps_the_original_on_both_sides) {
    for (const ExecType how : {ExecType::REJECTED, ExecType::CANCEL_REJECTED}) {
        World w;
        const uint64_t a = w.live_order();
        const uint32_t outstanding = w.core->sor.venue(0).outstanding;
        const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101, 12);
        w.core_reads_intents();
        auto no = venue(b, how);
        no.reject_reason = static_cast<uint8_t>(RejectReason::DUPLICATE_ORDER);
        w.from_venue(no);
        w.host_reads_reports();
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
        LLTS_EXPECT_EQ(w.core->eng.open_orders(0), 1U);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
        LLTS_EXPECT_EQ(w.core->sor.venue(0).outstanding, outstanding);
        LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
        // the strategy sees a refused replace of A, never a REPLACED
        LLTS_EXPECT_EQ(w.host.stats().replaces_done, 0U);
        LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 1U);
        LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::ENTER_ORDER), 0U);
        LLTS_EXPECT_EQ(w.strat.seen.back().rejected.client_order_id, a);
        LLTS_EXPECT_TRUE(w.strat.seen.back().rejected.reason == RejectReason::DUPLICATE_ORDER);
        // and still controls it
        LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, a), a);
        w.core_reads_intents();
        LLTS_EXPECT_EQ(w.cancels_on_wire(a), 1U);
    }
}

// The host alone, fed with the venue's own report: same conclusion as the core.
LLTS_TEST(host_reads_a_rejected_successor_as_a_refused_replace) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101, 12);
    w.host.on_report(venue(b, ExecType::REJECTED), w.intents);
    LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
    LLTS_EXPECT_EQ(w.host.stats().replaces_done, 0U);
    LLTS_EXPECT_EQ(w.host.stats().replaces_refused, 1U);
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 1U);
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, a), a);
}

// The journal has no room for the REPLACE: the core does not send it and restores A. The
// strategy was not told and could never change A again.
LLTS_TEST(unrecorded_replace_is_answered_to_the_strategy) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.sink.journal_full = true;
    const std::size_t sent = w.sink.wire.size();
    const std::size_t told = w.sink.up.size();
    w.core_reads_intents();
    w.sink.journal_full = false;
    LLTS_EXPECT_EQ(w.sink.wire.size(), sent);
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
    LLTS_REQUIRE(w.sink.up.size() == told + 1U);  // once
    LLTS_EXPECT_EQ(w.sink.up.back().client_order_id, a);
    LLTS_EXPECT_EQ(w.sink.up.back().exec_id, b);
    LLTS_EXPECT_EQ(w.sink.up.back().exec_type, static_cast<uint8_t>(ExecType::CANCEL_REJECTED));
    LLTS_EXPECT_EQ(w.sink.up.back().reject_reason, static_cast<uint8_t>(RejectReason::TRADING_LOCKED));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 1U);
    LLTS_EXPECT_TRUE(w.decide(Decide::REPLACE_ORDER, a, 102) != 0U);  // A can be changed again
}

// Reconciliation: the gateway holds A but never saw the successor (it died before the wire).
LLTS_TEST(replace_undone_by_reconciliation_is_answered_to_the_strategy) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    protocol::ControlCommand c{};
    c.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::RECONCILE_REQUEST);
    c.command_id = 77;
    c.target_id = 0;
    const std::size_t told = w.sink.up.size();
    w.core->start_recon(c);
    w.core->recon_row(0, venue(a, ExecType::NONE, 100, 0, 10));
    LLTS_REQUIRE(w.core->recon_end(0, c, 500, w.sink));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
    LLTS_REQUIRE(w.sink.up.size() == told + 1U);
    LLTS_EXPECT_EQ(w.sink.up.back().client_order_id, a);
    LLTS_EXPECT_EQ(w.sink.up.back().exec_id, b);
    LLTS_EXPECT_EQ(w.sink.up.back().header.ts_ns, 500U);
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 1U);
    LLTS_EXPECT_TRUE(w.decide(Decide::REPLACE_ORDER, a, 102) != 0U);
}

LLTS_TEST_MAIN()
