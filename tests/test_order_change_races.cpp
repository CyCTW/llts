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
//   * a venue rejection keyed by the successor id leaves the original working on both sides, also
//     after the venue had acknowledged that id;
//   * a replace the core undoes on its own (not recorded, or never seen by the gateway) is
//     answered to the strategy;
//   * a watchdog / fault / kill cancel reaches an order with a replace in flight, also when the
//     core is restarted (or a standby takes over) before the cancel went out;
//   * a cancel that is lost times out, whatever the order was told before, and is sent again;
//   * a reconciliation only undoes replaces that were in flight when it started;
//   * a venue drop-copy fill of a successor whose REPLACED has not arrived (or never does) is
//     applied, exactly once, also across a core restart or a standby takeover;
//   * an order the core closed but the venue still has is taken back and canceled; a fill of a closed
//     order counts, once;
//   * whatever stops a strategy (its process, a limit, the operator) takes its orders away, again after
//     a refused cancel, and leaves the other strategy of the process alone;
//   * a loss-limit kill, decided by a market mark, outlives the core that decided it: only the
//     operator lifts it.

#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "llts/core/trading_core.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/persistence/node_market.hpp"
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

struct World {
    Recorder strat;
    IntentRing intents;
    Sink sink;
    strategy::StrategyHost<Recorder> host{strat, strategy::HostConfig{.instrument_id = 1, .strategy_id = 0},
                                          exec::OrderIdGenerator(1, 0, 1, 1)};
    std::unique_ptr<Core> core{std::make_unique<Core>(core_config())};
    std::size_t core_at{0}, host_at{0};
    uint64_t t{10};

    explicit World(uint64_t ack_timeout_ns = 0) {
        if (ack_timeout_ns != 0) {
            auto c = core_config();
            c.ack_timeout_ns = ack_timeout_ns;
            core = std::make_unique<Core>(c);
        }
        core->eng.set_trading_armed(true);
    }
    // Some unrelated intent reaches the core at `now` (that is when it looks at its clocks). Returns
    // whether it found a venue that owes an answer, which llts_node reconciles.
    bool clock(uint64_t now) {
        core->last_ack_timeout_venues = 0;
        core->intent(core::CoreInput{cancel_of(999'999), 1U, 0, 1U}, now, sink);
        host_at = sink.up.size();
        return core->last_ack_timeout_venues != 0;
    }
    void reconcile(uint64_t now, const std::vector<uint64_t>& live_at_venue, int32_t leaves = 10) {
        protocol::ControlCommand c{};
        c.command_id = now;
        core->start_recon(c);
        for (const uint64_t id : live_at_venue) {
            core->recon_row(0, venue(id, ExecType::NONE, 100, 0, leaves, c.command_id));
        }
        LLTS_EXPECT_TRUE(core->recon_end(0, c, now, sink));
    }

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

// The other direction: the venue acknowledged the successor before it confirmed the replace. Both
// sides wait for REPLACED; a cancel that names B (operator, node tool) waits with them.
LLTS_TEST(cancel_of_an_acknowledged_successor_waits_for_replaced) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.from_venue(venue(b, ExecType::NEW_ACK, 101, 0, 10));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, b), 0U);  // not the strategy's order yet
    w.core->intent(core::CoreInput{cancel_of(b), 1U, 0, 1U}, 20, w.sink);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 0U);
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

// The venue acknowledges the replacement id first and then refuses it (FIX: ExecType New, then
// Rejected, both with ClOrdID = B). An ACK of B does not prove the replace: the core keeps waiting,
// and so must the host. It used to move to B, so the refusal named an order it no longer knew and
// A kept working with nobody managing it.
LLTS_TEST(successor_acknowledged_then_refused_keeps_the_original_on_both_sides) {
    struct Refusal {
        bool by_successor;
        ExecType how;
    };
    for (const Refusal f : {Refusal{true, ExecType::REJECTED}, Refusal{true, ExecType::CANCEL_REJECTED},
                            Refusal{false, ExecType::CANCEL_REJECTED}}) {
        World w;
        const uint64_t a = w.live_order();
        const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101, 12);
        w.core_reads_intents();
        w.from_venue(venue(b, ExecType::NEW_ACK, 101, 0, 12));
        w.host_reads_reports();
        // nothing decided yet, on either side
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_REPLACE);
        LLTS_EXPECT_EQ(w.host.stats().replaces_done, 0U);
        w.from_venue(venue(f.by_successor ? b : a, f.how));
        w.host_reads_reports();
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
        LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::REJECTED);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
        LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
        LLTS_EXPECT_EQ(w.host.stats().replaces_done, 0U);
        LLTS_EXPECT_EQ(w.host.stats().replaces_refused, 1U);
        LLTS_EXPECT_EQ(w.host.stats().untracked_reports, 0U);
        LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::REPLACE_ORDER), 1U);
        // the strategy still controls A
        LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, a), a);
        w.core_reads_intents();
        LLTS_EXPECT_EQ(w.cancels_on_wire(a), 1U);
        w.from_venue(venue(a, ExecType::CANCELED, 0, 10, 0));
        w.host_reads_reports();
        LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    }
}

// The same ACK followed by what does prove the replace: both sides move to B, once.
LLTS_TEST(successor_acknowledged_then_confirmed_moves_both_sides) {
    for (const bool fill : {false, true}) {
        World w;
        const uint64_t a = w.live_order();
        const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101, 12);
        w.core_reads_intents();
        w.from_venue(venue(b, ExecType::NEW_ACK, 101, 0, 12));
        if (fill) {
            w.from_venue(venue(b, ExecType::PARTIAL_FILL, 101, 5, 7, 900));
        }
        w.from_venue(venue(a, ExecType::REPLACED, 101, 12, 12, b));
        w.host_reads_reports();
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::REPLACED);
        LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::LIVE);
        LLTS_EXPECT_EQ(w.host.stats().replaces_done, 1U);
        LLTS_EXPECT_EQ(w.host.stats().untracked_reports, 0U);
        LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
        LLTS_EXPECT_EQ(w.host.net_position(), fill ? 5 : 0);
        LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, b), b);
        w.core_reads_intents();
        LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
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
    w.core->recon_row(0, venue(a, ExecType::NONE, 100, 0, 10, c.command_id));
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

// Watchdog isolation while a replace is in flight: the strategy is muted, so nobody else will
// ever cancel what the replace leaves behind.
LLTS_TEST(watchdog_cancel_reaches_an_order_being_replaced) {
    enum class Race { CORE_SEES_CANCEL_FIRST, CORE_SEES_REPLACED_FIRST, REPLACE_STILL_IN_RING, REPLACE_REFUSED };
    for (const Race race : {Race::CORE_SEES_CANCEL_FIRST, Race::CORE_SEES_REPLACED_FIRST, Race::REPLACE_STILL_IN_RING,
                            Race::REPLACE_REFUSED}) {
        World w;
        const uint64_t a = w.live_order();
        const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
        const auto replaced = venue(a, ExecType::REPLACED, 101, 10, 10, b);
        if (race != Race::REPLACE_STILL_IN_RING) {
            w.core_reads_intents();
        }
        if (race == Race::CORE_SEES_REPLACED_FIRST) {
            w.from_venue(replaced);
        }
        w.host.set_muted(true);
        LLTS_EXPECT_EQ(w.host.cancel_all(++w.t, w.intents), 1U);
        LLTS_EXPECT_EQ(w.host.cancel_all(++w.t, w.intents), 0U);  // once per order
        w.core_reads_intents();
        if (race == Race::REPLACE_REFUSED) {
            w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
        } else if (race != Race::CORE_SEES_REPLACED_FIRST) {
            w.from_venue(replaced);
        }
        const uint64_t survivor = race == Race::REPLACE_REFUSED ? a : b;
        LLTS_EXPECT_EQ(w.cancels_on_wire(survivor), 1U);
        w.host_reads_reports();
        LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
        w.from_venue(venue(survivor, ExecType::CANCELED, 0, 10, 0));
        w.host_reads_reports();
        LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    }
}

// ---- answers that never come --------------------------------------------------------------------
namespace {
constexpr uint64_t kSec = 1'000'000'000ULL;
constexpr uint64_t kTimeout = 5 * kSec;
}  // namespace

// A cancel of an acknowledged order is lost. The ACK had cleared the order's clock and the cancel
// did not start it again: the order stayed PENDING_CANCEL for good, with every further change of it
// refused. It has to time out, be reconciled, and be canceled again, as often as it takes.
LLTS_TEST(lost_cancel_times_out_and_is_sent_again) {
    enum class By { STRATEGY, MASS_CANCEL };
    for (const By by : {By::STRATEGY, By::MASS_CANCEL}) {
        World w(kTimeout);
        const uint64_t a = w.live_order();
        LLTS_EXPECT_FALSE(w.clock(60 * kSec));  // a resting order owes nothing
        if (by == By::STRATEGY) {
            w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 60 * kSec, w.sink);
        } else {
            (void)w.core->eng.mass_cancel_all(w.core->dispatcher(w.sink));
        }
        LLTS_REQUIRE(w.cancels_on_wire(a) == 1U);
        uint64_t now = 60 * kSec;
        for (std::size_t sent = 2; sent <= 4; ++sent) {
            LLTS_EXPECT_FALSE(w.clock(now += kSec / 2));
            LLTS_EXPECT_FALSE(w.clock(now += kTimeout - kSec));  // not before the full timeout
            LLTS_EXPECT_TRUE(w.clock(now += 2 * kSec));
            LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
            w.reconcile(now, {a});  // the venue still has it
            LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_CANCEL);
            LLTS_EXPECT_EQ(w.cancels_on_wire(a), sent);
            LLTS_EXPECT_EQ(w.core->eng.unknown_orders(), 0U);
        }
        w.from_venue(venue(a, ExecType::CANCELED, 0, 10, 0));
        LLTS_EXPECT_FALSE(w.clock(now + 60 * kSec));
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    }
}

// Same loss, but the venue did cancel and only its answer is missing: closed, nothing sent again.
LLTS_TEST(lost_cancel_answer_is_closed_by_reconciliation) {
    World w(kTimeout);
    const uint64_t a = w.live_order();
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 60 * kSec, w.sink);
    LLTS_EXPECT_FALSE(w.clock(61 * kSec));
    LLTS_EXPECT_TRUE(w.clock(67 * kSec));
    w.reconcile(67 * kSec, {});
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 1U);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
}

// An answered cancel leaves no clock behind, and a cancel never inherits the clock of an order the
// venue answered with a fill instead of an ACK.
LLTS_TEST(answered_changes_do_not_time_out) {
    World w(kTimeout);
    const uint64_t a = w.live_order();
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 60 * kSec, w.sink);
    LLTS_EXPECT_FALSE(w.clock(61 * kSec));
    w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
    LLTS_EXPECT_FALSE(w.clock(90 * kSec));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);

    World f(kTimeout);
    const uint64_t b = f.decide(Decide::NEW_ORDER, 0, 100);
    f.core_reads_intents();
    f.from_venue(venue(b, ExecType::PARTIAL_FILL, 100, 4, 6, 700));
    f.core->intent(core::CoreInput{cancel_of(b), 1U, 0, 1U}, 60 * kSec, f.sink);
    LLTS_EXPECT_FALSE(f.clock(61 * kSec));
    LLTS_EXPECT_TRUE(f.state(b) == CoreOrderState::PENDING_CANCEL);
}

// The clock of a cancel starts when the core sends it: not when it was asked for while a replace was
// in flight, not when the order was sent, and a late ACK of the order does not stop it.
LLTS_TEST(cancel_clock_starts_when_the_cancel_is_sent) {
    for (const bool refused : {false, true}) {
        World w(kTimeout);
        const uint64_t a = w.live_order();
        w.t = 57 * kSec;
        const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
        w.core_reads_intents();
        w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 58 * kSec, w.sink);  // waits for the replace
        auto answer = refused ? venue(a, ExecType::CANCEL_REJECTED) : venue(a, ExecType::REPLACED, 101, 10, 10, b);
        answer.header.ts_ns = 60 * kSec;
        w.from_venue(answer);
        const uint64_t survivor = refused ? a : b;
        LLTS_REQUIRE(w.cancels_on_wire(survivor) == 1U);
        LLTS_EXPECT_FALSE(w.clock(65 * kSec - 1));
        LLTS_EXPECT_TRUE(w.clock(65 * kSec + kSec / 2));
        LLTS_EXPECT_TRUE(w.state(survivor) == CoreOrderState::UNKNOWN);
    }
    World w(kTimeout);
    w.t = 57 * kSec;
    const uint64_t a = w.decide(Decide::NEW_ORDER, 0, 100);
    w.core_reads_intents();
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 60 * kSec, w.sink);
    auto ack = venue(a, ExecType::NEW_ACK, 100, 0, 10);
    ack.header.ts_ns = 61 * kSec;
    w.from_venue(ack);
    LLTS_EXPECT_FALSE(w.clock(65 * kSec - 1));
    LLTS_EXPECT_TRUE(w.clock(65 * kSec + kSec / 2));
}

// No strategy says anything any more: an overdue order still gets the core an input with the time. That
// input moves the ack timeouts and nothing else.
LLTS_TEST(silent_strategies_do_not_stop_the_ack_timeouts) {
    enum class Quiet { SILENT, STRATEGY_KILLED, STRATEGY_FAULTED, EMERGENCY_STOP };
    for (const Quiet q :
         {Quiet::SILENT, Quiet::STRATEGY_KILLED, Quiet::STRATEGY_FAULTED, Quiet::EMERGENCY_STOP}) {
        World w(kTimeout);
        const uint64_t a = w.live_order();
        LLTS_EXPECT_FALSE(w.core->clock_due(1U, 3'600 * kSec));  // a resting order owes nothing
        protocol::ControlCommand c{};
        c.header = protocol::make_header<protocol::ControlCommand>(1, 50 * kSec, 0);
        c.scope = static_cast<uint8_t>(q == Quiet::EMERGENCY_STOP ? protocol::ControlScope::GLOBAL
                                                                  : protocol::ControlScope::STRATEGY);
        if (q == Quiet::SILENT) {
            w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 50 * kSec, w.sink);
        } else if (q == Quiet::STRATEGY_KILLED) {  // loss limit, reject breaker
            w.core->eng.set_now(50 * kSec);
            LLTS_EXPECT_EQ(w.core->eng.kill_strategy(0, true, w.core->dispatcher(w.sink)), 1U);
        } else {
            c.cmd_type = static_cast<uint16_t>(q == Quiet::STRATEGY_FAULTED ? protocol::ControlCmdType::STRATEGY_FAULTED
                                                                            : protocol::ControlCmdType::CANCEL_ALL);
            w.core->control(c, w.sink);
        }
        LLTS_REQUIRE(w.state(a) == CoreOrderState::PENDING_CANCEL);
        LLTS_EXPECT_EQ(w.cancels_on_wire(a), 1U);

        const auto before = w.core->eng.stats(0);
        const std::size_t told = w.sink.up.size();
        LLTS_EXPECT_FALSE(w.core->clock_due(1U, 54 * kSec));
        LLTS_EXPECT_TRUE(w.core->clock_due(1U, 56 * kSec));
        w.core->intent(core::clock_input(1U | core::kHealthMdStale, 56 * kSec), 56 * kSec, w.sink);
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
        LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, 1U);
        LLTS_EXPECT_FALSE(w.core->clock_due(1U, 3'600 * kSec));  // once per overdue order, not for ever
        const auto after = w.core->eng.stats(0);
        LLTS_EXPECT_EQ(std::memcmp(&before, &after, sizeof(before)), 0);
        LLTS_EXPECT_EQ(w.core->foreign_intents, 0U);
        LLTS_EXPECT_EQ(w.sink.up.size(), told);

        w.reconcile(57 * kSec, {a});  // the venue still has it: the lost cancel goes out again
        LLTS_EXPECT_EQ(w.cancels_on_wire(a), 2U);
        LLTS_EXPECT_TRUE(w.core->clock_due(1U, 63 * kSec));  // and has a clock of its own
    }
}

// The gateway holds the cancel back for a message limit, as long as it has to, and the strategies are
// silent: the answer is late only when it is missing for the timeout after the cancel was really sent,
// at whatever moment that was.
LLTS_TEST(silent_strategies_and_a_held_back_cancel) {
    constexpr uint64_t kStep = kSec / 10;
    for (uint64_t sent = 60 * kSec; sent < 67 * kSec; sent += kStep) {
        World w(kTimeout);
        const uint64_t a = w.live_order();
        w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 50 * kSec, w.sink);
        w.core->eng.cancel_delayed(a, 50 * kSec, 51 * kSec);
        uint64_t unknown_at = 0;
        std::size_t clocks = 0;
        for (uint64_t now = 50 * kSec; now < 80 * kSec && unknown_at == 0; now += kStep) {  // llts_node's loop
            const uint32_t health = 1U | core::health_wait(0, now < sent ? 50 * kSec : 0, now);
            if (w.core->clock_due(health, now)) {
                ++clocks;
                w.core->intent(core::clock_input(health, now), now, w.sink);
            }
            unknown_at = w.state(a) == CoreOrderState::UNKNOWN ? now : 0;
        }
        LLTS_EXPECT_GE(unknown_at, sent + kTimeout / 2);
        LLTS_EXPECT_LE(unknown_at, sent + kTimeout + kSec / 2);
        LLTS_EXPECT_LE(clocks, 20U);
    }
}

// The session went down with the cancel on its way. The order is UNKNOWN by then, and the reconciliation
// after the re-logon gives the cancel a new clock.
LLTS_TEST(silent_strategies_and_a_dead_session_do_not_lose_the_cancel) {
    World w(kTimeout);
    const uint64_t a = w.live_order();
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 50 * kSec, w.sink);
    LLTS_REQUIRE(w.core->clock_due(1U, 56 * kSec));
    w.core->intent(core::clock_input(0U, 56 * kSec), 56 * kSec, w.sink);
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
    LLTS_EXPECT_FALSE(w.core->clock_due(1U, 60 * kSec));
    w.reconcile(70 * kSec, {a});
    LLTS_REQUIRE(w.core->clock_due(1U, 76 * kSec));
    w.core->intent(core::clock_input(1U, 76 * kSec), 76 * kSec, w.sink);
    LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, 1U);
    w.reconcile(77 * kSec, {a});
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 2U);
}

// The strategy's message budget is spent by its intents only, and the last market data keeps its time.
LLTS_TEST(clock_inputs_spend_no_rate_and_keep_the_market_time) {
    World w(kTimeout);
    protocol::ControlCommand c{};
    c.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::UPDATE_PARAM);
    c.target_id = core::kParamStrategyRate;
    c.value_ticks = 1;
    c.param1 = 1;  // one message, then one per second
    w.core->control(c, w.sink);
    const auto new_at = [&](uint64_t id, uint64_t now) {
        auto o = cancel_of(id);
        o.action = static_cast<uint8_t>(OrderAction::NEW);
        o.orig_client_order_id = 0;
        o.price_ticks = 100;
        o.qty = 1;
        w.core->intent(core::CoreInput{o, 1U, 0, 1U}, now, w.sink);
        return w.core->eng.order(id) != nullptr;
    };
    LLTS_EXPECT_TRUE(new_at(0xC01, 10 * kSec));
    const uint64_t quote_ns = w.core->last_quote_ns;
    for (uint64_t i = 0; i < 50; ++i) {
        w.core->intent(core::clock_input(1U | core::kHealthMdStale, 11 * kSec + i), 11 * kSec + i, w.sink);
    }
    LLTS_EXPECT_EQ(w.core->last_quote_ns, quote_ns);
    LLTS_EXPECT_TRUE(new_at(0xC02, 11 * kSec + 100));
    LLTS_EXPECT_FALSE(new_at(0xC03, 11 * kSec + 101));
}

// Orders that time out while a reconciliation runs were sent after its request: the venue stays marked
// until the next one starts.
LLTS_TEST(timeout_during_a_reconciliation_waits_for_the_next_one) {
    World w(kTimeout);
    LLTS_REQUIRE(w.decide(Decide::NEW_ORDER, 0, 100) != 0);
    w.core_reads_intents();
    LLTS_EXPECT_TRUE(w.clock(60 * kSec));
    protocol::ControlCommand c{};
    c.command_id = 77;
    w.core->start_recon(c);
    LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, 0U);  // this one covers it
    const uint64_t late = w.decide(Decide::NEW_ORDER, 0, 99);
    w.core_reads_intents();
    LLTS_EXPECT_TRUE(w.clock(68 * kSec));
    LLTS_EXPECT_TRUE(w.core->recon_end(0, c, 69 * kSec, w.sink));
    LLTS_EXPECT_TRUE(w.state(late) == CoreOrderState::UNKNOWN);
    LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, 1U);
    w.reconcile(70 * kSec, {});
    LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, 0U);
    LLTS_EXPECT_EQ(w.core->eng.unknown_orders(), 0U);
}

// A reconciliation that finds a replace still open at the gateway restores it as pending, without a
// clock: an answer lost after that was never missed.
LLTS_TEST(replace_restored_by_reconciliation_can_time_out_again) {
    World w(kTimeout);
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    LLTS_REQUIRE(w.state(a) == CoreOrderState::PENDING_REPLACE);
    LLTS_EXPECT_TRUE(w.clock(60 * kSec));
    w.reconcile(60 * kSec, {a, b});
    LLTS_REQUIRE(w.state(a) == CoreOrderState::PENDING_REPLACE);
    LLTS_EXPECT_FALSE(w.clock(61 * kSec));
    LLTS_EXPECT_TRUE(w.clock(67 * kSec));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
}

// ---- core restart / HA takeover ----------------------------------------------------------------
namespace {

using CoreKind = core::CoreRecordKind;
using SmallCore = core::TradingCore<core::TradingCoreTraits<4, 1024, 4, 2, 1024, 512>>;

struct WalRecord {
    CoreKind kind;
    std::vector<uint8_t> data;
};

// The live core with its WAL, as llts_node runs it: every input is recorded, then applied; every
// output is recorded, then routed.
struct Journaled {
    std::vector<WalRecord> wal;
    std::vector<protocol::OrderIntent> wire;
    std::unique_ptr<SmallCore> core{std::make_unique<SmallCore>(config())};
    uint64_t t{10};
    static inline uint64_t ack_timeout_ns = 0;

    static core::TradingCoreConfig config() {
        core::TradingCoreConfig c{};
        c.strategy_slots = 4;
        c.rings = 2;  // process 0 runs strategies 0 and 2
        c.ack_timeout_ns = ack_timeout_ns;
        return c;
    }
    template <class T>
    void put(CoreKind k, const T& v) {
        const auto* p = reinterpret_cast<const uint8_t*>(&v);
        wal.push_back({k, std::vector<uint8_t>(p, p + sizeof(v))});
    }
    // core sink
    bool order(const protocol::OrderIntent& o, bool) {
        put(CoreKind::ORDER_INTENT_WAL, o);
        wire.push_back(o);
        return true;
    }
    void notify(const protocol::ExecutionReport& r, int32_t owner) {
        put(CoreKind::STRATEGY_OUTPUT, core::CoreOutput{r, owner});
    }
    template <class T>
    void record(CoreKind k, const T& v) {
        put(k, v);
    }

    void intent(OrderAction a, uint64_t id, uint64_t orig, int64_t px, uint8_t sid) {
        protocol::OrderIntent o{};
        o.header = protocol::make_header<protocol::OrderIntent>(1, ++t, 0);
        o.client_order_id = id;
        o.orig_client_order_id = orig;
        o.price_ticks = px;
        o.qty = 10;
        o.instrument_id = 1;
        o.side = static_cast<uint8_t>(Side::BUY);
        o.action = static_cast<uint8_t>(a);
        o.strategy_id = sid;
        const core::CoreInput in{o, 1U, static_cast<uint16_t>(sid % 2U), 1U};
        put(CoreKind::STRATEGY_INPUT, in);
        core->intent(in, t, *this);
    }
    void report(const protocol::ExecutionReport& r) {
        put(CoreKind::ORDER_EXEC_APPLIED, r);
        core->report(r, *this);
    }
    void control(protocol::ControlCmdType type, protocol::ControlScope scope, uint32_t target, int64_t value = 0) {
        protocol::ControlCommand c{};
        c.header = protocol::make_header<protocol::ControlCommand>(1, ++t, 0);
        c.cmd_type = static_cast<uint16_t>(type);
        c.scope = static_cast<uint8_t>(scope);
        c.target_id = target;
        c.value_ticks = value;
        put(CoreKind::CONTROL_APPLIED, c);
        core->control(c, *this);
    }
    void reconcile(const std::vector<uint64_t>& live_at_venue, int32_t leaves = 10) {
        protocol::ControlCommand c{};
        c.command_id = ++t;
        core->start_recon(c);
        for (const uint64_t id : live_at_venue) {
            core->recon_row(0, venue(id, ExecType::NONE, 100, 0, leaves, c.command_id));
        }
        LLTS_EXPECT_TRUE(core->recon_end(0, c, ++t, *this));
    }
    [[nodiscard]] std::size_t cancels(uint64_t clord) const {
        std::size_t n = 0;
        for (const auto& o : wire) {
            n += o.action == static_cast<uint8_t>(OrderAction::CANCEL) && o.client_order_id == clord;
        }
        return n;
    }
    // Killed after `n` WAL records; the replacement (restart or standby) applies exactly those.
    [[nodiscard]] std::unique_ptr<Journaled> replacement(std::size_t n) const {
        auto r = std::make_unique<Journaled>();
        for (std::size_t i = 0; i < n; ++i) {
            const auto& rec = wal[i];
            LLTS_EXPECT_TRUE(r->core->restore(rec.kind, rec.data.data(), static_cast<uint16_t>(rec.data.size()), 0, 0));
        }
        r->core->set_epoch(2);
        (void)r->core->eng.mark_all_unknown();
        r->t = t + 100;
        return r;
    }
};

// Orders 11 (strategy 0) and 21 (strategy 2) are live, 11 is being replaced by 12.
constexpr uint64_t kA = 11, kB = 12, kOther = 21;
std::unique_ptr<Journaled> replacing_node() {
    auto n = std::make_unique<Journaled>();
    n->core->eng.set_trading_armed(true);
    n->control(protocol::ControlCmdType::UPDATE_PARAM, protocol::ControlScope::GLOBAL, core::kParamRejectBreaker, 2);
    n->intent(OrderAction::NEW, kA, 0, 100, 0);
    n->intent(OrderAction::NEW, kOther, 0, 99, 2);
    n->report(venue(kA, ExecType::NEW_ACK, 100, 0, 10));
    n->report(venue(kOther, ExecType::NEW_ACK, 99, 0, 10));
    n->intent(OrderAction::REPLACE, kB, kA, 101, 0);
    LLTS_EXPECT_EQ(n->core->eng.pending_replacement(kA), kB);
    return n;
}

enum class Trigger { STRATEGY_FAULT, CANCEL_ALL, REJECT_BREAKER, OPERATOR_KILL, HOST_CANCEL };
enum class Outcome {
    REPLACED,        // the venue replaced A by B
    REFUSED_STALE,   // the gateway refused everything the dead core still had in the order ring
    NEVER_SENT,      // the gateway never saw the REPLACE nor a cancel
};

void pull(Journaled& n, Trigger t) {
    using protocol::ControlCmdType;
    using protocol::ControlScope;
    switch (t) {
        case Trigger::STRATEGY_FAULT:
            n.control(ControlCmdType::STRATEGY_FAULTED, ControlScope::STRATEGY, 0);
            break;
        case Trigger::CANCEL_ALL:
            n.control(ControlCmdType::CANCEL_ALL, ControlScope::GLOBAL, 0);
            break;
        case Trigger::REJECT_BREAKER:
            n.report(venue(31, ExecType::REJECTED));  // the 2nd in a row (see below): strategy 0 killed
            break;
        case Trigger::OPERATOR_KILL:
            n.control(ControlCmdType::KILL_SWITCH, ControlScope::STRATEGY, 0);
            break;
        case Trigger::HOST_CANCEL:
            n.intent(OrderAction::CANCEL, kA, kA, 0, 0);
            n.intent(OrderAction::CANCEL, kOther, kOther, 0, 2);
            break;
    }
}

}  // namespace

// Kill -9 at every WAL position from the recorded trigger on, whatever became of the messages the
// dead core had already queued: the replacement cancels everything the trigger was meant to
// cancel, exactly once.
LLTS_TEST(kill_and_fault_cancels_survive_a_core_restart) {
    for (const Trigger trig :
         {Trigger::STRATEGY_FAULT, Trigger::CANCEL_ALL, Trigger::REJECT_BREAKER, Trigger::OPERATOR_KILL, Trigger::HOST_CANCEL}) {
        const bool all = trig != Trigger::REJECT_BREAKER && trig != Trigger::OPERATOR_KILL;  // strategy 0 only
        auto live = replacing_node();
        if (trig == Trigger::REJECT_BREAKER) {
            live->intent(OrderAction::NEW, 30, 0, 98, 0);
            live->intent(OrderAction::NEW, 31, 0, 98, 0);
            live->report(venue(30, ExecType::REJECTED));
        }
        const std::size_t before = live->wal.size();
        pull(*live, trig);
        // HOST_CANCEL is two inputs; both must be on record
        const std::size_t first = trig == Trigger::HOST_CANCEL ? live->wal.size() - 1U : before + 1U;
        for (std::size_t cut = first; cut <= live->wal.size(); ++cut) {
            for (const Outcome how : {Outcome::REPLACED, Outcome::REFUSED_STALE, Outcome::NEVER_SENT}) {
                auto next = live->replacement(cut);
                if (trig == Trigger::STRATEGY_FAULT) {
                    LLTS_EXPECT_TRUE(next->core->eng.strategy_state(0) == core::StrategyState::FAULTED);
                    LLTS_EXPECT_TRUE(next->core->eng.strategy_state(2) == core::StrategyState::FAULTED);
                }
                LLTS_EXPECT_EQ(next->core->eng.strategy_killed(0), trig == Trigger::REJECT_BREAKER);
                uint64_t survivor = kA;
                if (how == Outcome::REPLACED) {
                    next->report(venue(kA, ExecType::REPLACED, 101, 10, 10, kB));
                    survivor = kB;
                } else if (how == Outcome::REFUSED_STALE) {
                    next->report(venue(kA, ExecType::CANCEL_REJECTED));      // the REPLACE
                    next->report(venue(kOther, ExecType::CANCEL_REJECTED));  // its CANCEL, if any
                }
                next->reconcile({survivor, kOther});
                LLTS_EXPECT_EQ(next->cancels(survivor), 1U);
                LLTS_EXPECT_EQ(next->cancels(kOther), all ? 1U : 0U);
                LLTS_EXPECT_EQ(next->core->eng.unknown_orders(), 0U);
                // a later reconciliation does not repeat them
                next->reconcile({survivor, kOther});
                LLTS_EXPECT_EQ(next->cancels(survivor), 1U);
                LLTS_EXPECT_EQ(next->cancels(kOther), all ? 1U : 0U);
            }
        }
    }
}

// Nothing was to be canceled: a restart alone cancels nothing.
LLTS_TEST(core_restart_does_not_cancel_healthy_orders) {
    auto live = replacing_node();
    auto next = live->replacement(live->wal.size());
    next->report(venue(kA, ExecType::REPLACED, 101, 10, 10, kB));
    next->reconcile({kB, kOther});
    LLTS_EXPECT_TRUE(next->wire.empty());
    LLTS_EXPECT_EQ(next->core->eng.live_orders(), 2U);
}

// The strategy replaces A while an online reconciliation is running: the REPLACE sits behind the
// request in the order ring and is sent once the snapshot is done. The snapshot cannot contain the
// successor, which says nothing about whether the gateway will see it.
LLTS_TEST(replace_sent_during_reconciliation_is_not_undone) {
    World w;
    const uint64_t a = w.live_order();
    protocol::ControlCommand c{};
    c.command_id = 78;
    w.core->start_recon(c);
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    LLTS_REQUIRE(w.sink.wire.back().action == static_cast<uint8_t>(OrderAction::REPLACE));
    w.core->recon_row(0, venue(a, ExecType::NONE, 100, 0, 10, c.command_id));
    LLTS_REQUIRE(w.core->recon_end(0, c, 500, w.sink));
    LLTS_EXPECT_EQ(w.core->eng.pending_replacement(a), b);
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.host.stats().replaces_refused, 0U);
    // the venue confirms it: both sides work with B
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    w.host_reads_reports();
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(w.core->eng.unknown_reports(), 0U);
    LLTS_EXPECT_EQ(w.host.stats().replaces_done, 1U);
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, b), b);
    w.core_reads_intents();
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
}

// The same missing answer for a NEW the journal has no room for: the host kept a slot for an
// order that never existed.
LLTS_TEST(unrecorded_new_is_answered_to_the_strategy) {
    World w;
    const uint64_t a = w.decide(Decide::NEW_ORDER, 0, 100);
    w.sink.journal_full = true;
    w.core_reads_intents();
    LLTS_EXPECT_TRUE(w.sink.wire.empty());
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_REQUIRE(w.sink.up.size() == 1U);
    LLTS_EXPECT_EQ(w.sink.up.back().client_order_id, a);
    LLTS_EXPECT_EQ(w.sink.up.back().exec_type, static_cast<uint8_t>(ExecType::REJECTED));
    LLTS_EXPECT_EQ(w.sink.up.back().reject_reason, static_cast<uint8_t>(RejectReason::TRADING_LOCKED));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.strat.rejected(exec::OuchInboundType::ENTER_ORDER), 1U);
}

// The live core undid A -> B (the gateway never saw it) and replaced A again. The replacement core
// has to forget the first replace too, or B's reserve stays on the books for good.
LLTS_TEST(replace_undone_by_reconciliation_stays_undone_after_a_restart) {
    auto live = replacing_node();
    live->reconcile({kA, kOther});
    LLTS_REQUIRE(live->core->eng.pending_replacement(kA) == 0U);
    {
        auto next = live->replacement(live->wal.size());
        LLTS_EXPECT_EQ(next->core->eng.pending_replacement(kA), 0U);
        LLTS_EXPECT_EQ(next->core->eng.account_pending_buy(1), live->core->eng.account_pending_buy(1));
    }
    live->intent(OrderAction::REPLACE, 13, kA, 102, 0);
    live->report(venue(kA, ExecType::REPLACED, 102, 10, 10, 13));
    live->report(venue(13, ExecType::CANCELED, 0, 10, 0));
    auto next = live->replacement(live->wal.size());
    LLTS_EXPECT_EQ(live->core->eng.account_pending_buy(1), 10);  // the other order
    LLTS_EXPECT_EQ(next->core->eng.account_pending_buy(1), 10);
    LLTS_EXPECT_EQ(next->core->eng.strategy_pending_buy(0, 1), 0);
    LLTS_EXPECT_EQ(next->core->eng.live_orders(), 1U);
}

// Killed right after the reconciliation input, before its effects were recorded: the replace is
// still open and the next reconciliation undoes it.
LLTS_TEST(replace_undone_but_not_recorded_is_undone_again_after_a_restart) {
    auto live = replacing_node();
    auto next = live->replacement(live->wal.size());
    next->reconcile({kA, kOther});
    LLTS_EXPECT_EQ(next->core->eng.pending_replacement(kA), 0U);
    LLTS_EXPECT_EQ(next->core->eng.account_pending_buy(1), 20);
}

// ---- drop copy fill of a successor the gateway has not confirmed yet ---------------------------
namespace {

constexpr uint64_t kFill1 = 0x501, kFill2 = 0x502;

protocol::ExecutionReport fill_of(uint64_t clord, int32_t last, int32_t leaves, uint64_t exec_id) {
    return venue(clord, leaves == 0 ? ExecType::FILL : ExecType::PARTIAL_FILL, 101, last, leaves, exec_id);
}

std::size_t seen(const Recorder& s, exec::OuchOutboundType what) {
    std::size_t n = 0;
    for (const auto& d : s.seen) {
        n += d.type == what;
    }
    return n;
}

void drop_copy(Journaled& n, const protocol::ExecutionReport& r) {
    n.put(CoreKind::DROP_COPY, core::CoreOnVenue<protocol::ExecutionReport>{r, 0, 0});
    (void)n.core->drop_copy(0, r, n);
}

}  // namespace

// The drop copy is faster than the gateway: the fill of B is applied when it arrives. The gateway's
// REPLACED and its copy of the fill change nothing, on either side.
LLTS_TEST(drop_copy_fill_of_an_unconfirmed_successor_counts_once) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(b, 10, 0, kFill1), w.sink));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
    // the strategy sees the same sequence as without the overtaking
    LLTS_REQUIRE(w.strat.seen.size() >= 2U);
    LLTS_EXPECT_TRUE(w.strat.seen[w.strat.seen.size() - 2U].type == exec::OuchOutboundType::REPLACED);
    LLTS_EXPECT_TRUE(w.strat.seen.back().type == exec::OuchOutboundType::EXECUTED);

    const std::size_t told = w.strat.seen.size();
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    w.from_venue(fill_of(b, 10, 0, kFill1));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.strat.seen.size(), told);
    LLTS_EXPECT_EQ(seen(w.strat, exec::OuchOutboundType::EXECUTED), 1U);
    LLTS_EXPECT_EQ(w.host.stats().replaces_done, 1U);
}

// The same with a partial fill: B stays open with the right leaves and can be canceled.
LLTS_TEST(drop_copy_partial_fill_of_an_unconfirmed_successor_keeps_it_open) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(b, 4, 6, kFill1), w.sink));
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    w.from_venue(fill_of(b, 4, 6, kFill1));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 4);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 6);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(seen(w.strat, exec::OuchOutboundType::REPLACED), 1U);
    LLTS_EXPECT_EQ(seen(w.strat, exec::OuchOutboundType::EXECUTED), 1U);
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, b), b);
    w.core_reads_intents();
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    w.from_venue(venue(b, ExecType::CANCELED, 0, 6, 0));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 4);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
}

// Another venue's drop copy cannot fill it.
LLTS_TEST(drop_copy_of_another_venue_does_not_touch_the_successor) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    LLTS_EXPECT_FALSE(w.core->drop_copy(1, fill_of(b, 10, 0, kFill1), w.sink));
    LLTS_EXPECT_EQ(w.core->dropcopy_deferred, 1U);
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 0);
    LLTS_EXPECT_EQ(w.core->eng.pending_replacement(a), b);
}

// Only a fill proves the replace. Whatever else the drop copy says about B - above all that the venue
// refused it - leaves the replace open and A working; the gateway's answer then decides.
LLTS_TEST(drop_copy_without_a_fill_does_not_complete_a_replace) {
    for (const ExecType et : {ExecType::REJECTED, ExecType::CANCEL_REJECTED, ExecType::CANCELED, ExecType::EXPIRED,
                              ExecType::NEW_ACK, ExecType::REPLACED, ExecType::NONE, ExecType::FILL}) {
        for (const bool refused : {true, false}) {
            World w;
            const uint64_t a = w.live_order();
            const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
            w.core_reads_intents();
            const std::size_t told = w.sink.up.size();
            // (a FILL of quantity 0 fills nothing and proves nothing)
            LLTS_EXPECT_FALSE(w.core->drop_copy(0, venue(b, et, 101, 0, 0, kFill1), w.sink));
            LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_REPLACE);
            LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::PENDING_SUCCESSOR);
            LLTS_EXPECT_EQ(w.core->eng.pending_replacement(a), b);
            LLTS_EXPECT_EQ(w.sink.up.size(), told);
            LLTS_EXPECT_EQ(w.core->dropcopy_applied, 0U);
            if (refused) {
                w.from_venue(venue(b, ExecType::REJECTED));
            } else {
                w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
            }
            w.host_reads_reports();
            const uint64_t survivor = refused ? a : b;
            LLTS_EXPECT_TRUE(w.state(survivor) == CoreOrderState::LIVE);
            LLTS_EXPECT_EQ(w.core->eng.live_orders(), 1U);
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
            LLTS_EXPECT_EQ(w.host.stats().replaces_refused, refused ? 1U : 0U);
            LLTS_EXPECT_EQ(w.host.stats().replaces_done, refused ? 0U : 1U);
            // the survivor still takes its fill from the drop copy
            LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(survivor, 10, 0, kFill2), w.sink));
            LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
        }
    }
}

// B is filled in part and then canceled at the venue: the fill completes the replace, the cancel
// reaches the core through the gateway or through reconciliation.
LLTS_TEST(drop_copy_partial_fill_then_cancel_of_an_unconfirmed_successor) {
    for (const bool gateway : {true, false}) {
        auto n = replacing_node();
        drop_copy(*n, fill_of(kB, 4, 6, kFill1));
        drop_copy(*n, venue(kB, ExecType::CANCELED, 0, 0, 0));  // not a fill: ignored
        LLTS_EXPECT_EQ(n->core->eng.live_orders(), 2U);
        if (gateway) {
            n->report(venue(kA, ExecType::REPLACED, 101, 10, 10, kB));
            n->report(fill_of(kB, 4, 6, kFill1));
            n->report(venue(kB, ExecType::CANCELED, 0, 6, 0));
        } else {
            n->reconcile({kOther});
        }
        LLTS_EXPECT_EQ(n->core->eng.account_position(1), 4);
        LLTS_EXPECT_EQ(n->core->eng.account_pending_buy(1), 10);  // the other order
        LLTS_EXPECT_EQ(n->core->eng.live_orders(), 1U);
        LLTS_EXPECT_EQ(n->core->ghosts, gateway ? 0U : 1U);
    }
}

// The session died with REPLACED and the fills in it. The venue has no (or a smaller) open order;
// reconciliation closed A as never sent and the position missed the fill for good.
LLTS_TEST(drop_copy_fill_survives_the_loss_of_the_gateway_reports) {
    for (const bool full : {true, false}) {
        auto n = replacing_node();
        drop_copy(*n, fill_of(kB, 4, 6, kFill1));
        if (full) {
            drop_copy(*n, fill_of(kB, 6, 0, kFill2));
        }
        protocol::ControlCommand c{};
        c.command_id = ++n->t;
        n->core->start_recon(c);
        n->core->recon_row(0, venue(kOther, ExecType::NONE, 99, 0, 10, c.command_id));
        if (!full) {
            n->core->recon_row(0, venue(kB, ExecType::NONE, 101, 0, 6, c.command_id));
        }
        LLTS_REQUIRE(n->core->recon_end(0, c, ++n->t, *n));
        LLTS_EXPECT_EQ(n->core->eng.account_position(1), full ? 10 : 4);
        LLTS_EXPECT_EQ(n->core->eng.account_pending_buy(1), full ? 10 : 16);  // 21 holds 10
        LLTS_EXPECT_EQ(n->core->eng.live_orders(), full ? 1U : 2U);
        LLTS_EXPECT_EQ(n->core->ghosts, 0U);
        LLTS_EXPECT_EQ(n->core->recon_leaves_breaks, 0U);
    }
}

// Kill -9 at every WAL position around the two fills. The replacement first re-applies the record,
// then reads what its predecessor had not consumed; the record it died on is delivered again. The
// gateway's copies arrive late or never: the position is the venue's either way.
LLTS_TEST(drop_copy_fill_of_a_successor_is_the_same_after_a_core_restart) {
    auto live = replacing_node();
    const std::size_t before = live->wal.size();
    const auto f1 = fill_of(kB, 4, 6, kFill1), f2 = fill_of(kB, 6, 0, kFill2);
    drop_copy(*live, f1);
    drop_copy(*live, f2);
    LLTS_EXPECT_EQ(live->core->eng.account_position(1), 10);
    LLTS_EXPECT_EQ(live->core->eng.strategy_position(0, 1), 10);
    for (std::size_t cut = before; cut <= live->wal.size(); ++cut) {
        for (const bool gateway_late : {true, false}) {
            auto next = live->replacement(cut);
            drop_copy(*next, f1);
            drop_copy(*next, f2);
            if (gateway_late) {
                next->report(venue(kA, ExecType::REPLACED, 101, 10, 10, kB));
                next->report(f1);
                next->report(f2);
            }
            next->reconcile({kOther});
            LLTS_EXPECT_EQ(next->core->eng.account_position(1), 10);
            LLTS_EXPECT_EQ(next->core->eng.strategy_position(0, 1), 10);
            LLTS_EXPECT_EQ(next->core->eng.account_pending_buy(1), 10);
            LLTS_EXPECT_EQ(next->core->eng.live_orders(), 1U);
            LLTS_EXPECT_EQ(next->core->eng.unknown_orders(), 0U);
            LLTS_EXPECT_EQ(next->core->ghosts, 0U);
        }
    }
}

// A standby applies the records as they are written: after each one it is in the primary's state.
LLTS_TEST(drop_copy_fill_of_a_successor_is_the_same_on_the_standby) {
    auto live = replacing_node();
    auto standby = std::make_unique<Journaled>();
    std::size_t applied = 0;
    const auto follow = [&] {
        for (; applied < live->wal.size(); ++applied) {
            const auto& rec = live->wal[applied];
            LLTS_EXPECT_TRUE(
                standby->core->restore(rec.kind, rec.data.data(), static_cast<uint16_t>(rec.data.size()), 0, 0));
        }
        const auto& p = live->core->eng;
        const auto& q = standby->core->eng;
        LLTS_EXPECT_EQ(q.account_position(1), p.account_position(1));
        LLTS_EXPECT_EQ(q.strategy_position(0, 1), p.strategy_position(0, 1));
        LLTS_EXPECT_EQ(q.account_pending_buy(1), p.account_pending_buy(1));
        LLTS_EXPECT_EQ(q.live_orders(), p.live_orders());
        LLTS_EXPECT_EQ(q.duplicate_execs(), p.duplicate_execs());
        LLTS_EXPECT_EQ(standby->core->dropcopy_applied, live->core->dropcopy_applied);
        LLTS_EXPECT_EQ(standby->core->dropcopy_seen, live->core->dropcopy_seen);
        LLTS_EXPECT_EQ(standby->core->dropcopy_deferred, live->core->dropcopy_deferred);
        for (const uint64_t id : {kA, kB, kOther}) {
            const auto *x = p.order(id), *y = q.order(id);
            LLTS_REQUIRE((x == nullptr) == (y == nullptr));
            if (x != nullptr) {
                LLTS_EXPECT_TRUE(x->state == y->state);
                LLTS_EXPECT_EQ(x->leaves, y->leaves);
                LLTS_EXPECT_EQ(x->cum, y->cum);
            }
        }
    };
    follow();
    drop_copy(*live, fill_of(kB, 4, 6, kFill1));
    follow();
    LLTS_EXPECT_EQ(standby->core->eng.account_position(1), 4);
    live->report(venue(kA, ExecType::REPLACED, 101, 10, 10, kB));
    follow();
    live->report(fill_of(kB, 4, 6, kFill1));
    follow();
    LLTS_EXPECT_EQ(standby->core->eng.account_position(1), 4);
    drop_copy(*live, fill_of(kB, 6, 0, kFill2));
    follow();
    LLTS_EXPECT_EQ(standby->core->eng.account_position(1), 10);
    LLTS_EXPECT_EQ(standby->core->eng.live_orders(), 1U);
}

// ---- the venue holds the successor, its REPLACED is lost ------------------------------------------

// The session died with the REPLACED in it. The venue's open orders list B and not A. Reconciliation
// closed A as never sent and B with it: B stayed live at the venue and nobody managed it.
LLTS_TEST(reconciliation_hands_a_lost_replace_to_the_successor) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101, 12);
    w.core_reads_intents();
    w.reconcile(5'000, {b}, 12);
    w.host_reads_reports();
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::REPLACED);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(w.core->ghosts, 0U);
    LLTS_EXPECT_EQ(w.core->orphans, 0U);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 1U);
    LLTS_EXPECT_EQ(w.core->eng.open_orders(0), 1U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 12);
    LLTS_EXPECT_EQ(w.core->eng.strategy_pending_buy(0, 1), 12);
    LLTS_EXPECT_EQ(w.core->sor.venue(0).outstanding, 1U);
    // the strategy learns it like any other replace, and manages B from then on
    LLTS_EXPECT_EQ(w.host.stats().replaces_done, 1U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, b), b);
    w.core_reads_intents();
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
}

// A timed-out replace with a cancel waiting behind it: the cancel goes to B.
LLTS_TEST(lost_replace_passes_the_waiting_cancel_to_the_successor) {
    World w(kTimeout);
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.core->intent(core::CoreInput{cancel_of(a), 1U, 0, 1U}, 20, w.sink);
    LLTS_EXPECT_TRUE(w.clock(60 * kSec));
    LLTS_REQUIRE(w.state(a) == CoreOrderState::UNKNOWN);
    w.reconcile(61 * kSec, {b});
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.unknown_orders(), 0U);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 0U);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    LLTS_EXPECT_EQ(w.host.stats().replaces_done, 1U);
    w.from_venue(venue(b, ExecType::CANCELED, 0, 10, 0));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
}

// The REPLACED was only late: nobody hears of it a second time.
LLTS_TEST(late_replaced_after_the_reconciliation_changes_nothing) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.reconcile(5'000, {b});
    w.host_reads_reports();
    const std::size_t told = w.sink.up.size();
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
    LLTS_EXPECT_EQ(w.sink.up.size(), told);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    w.from_venue(fill_of(b, 10, 0, 0x611));
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
}

// The leaves B gets. Fills of A are known (`traded`), the replace asks for a new total, the venue lists
// its own number: the larger one counts, a difference is a break, and B stays managed in any case.
LLTS_TEST(leaves_of_a_reconciled_successor_never_understate_the_exposure) {
    struct Case {
        int32_t traded, total, at_venue;
        int64_t leaves;
        uint64_t breaks;
    };
    for (const Case& c : {Case{0, 10, 10, 10, 0}, Case{4, 10, 6, 6, 0}, Case{0, 12, 12, 12, 0},
                          Case{0, 10, 7, 10, 1},    // the venue filled 3 the core never saw
                          Case{4, 10, 9, 9, 1},     // more at the venue than in the ledger
                          Case{4, 4, 3, 3, 1},      // finished by the ledger, live at the venue
                          Case{4, 3, 3, 3, 1}}) {
        World w;
        const uint64_t a = w.live_order();
        if (c.traded != 0) {
            w.from_venue(fill_of(a, c.traded, 10 - c.traded, 0x620));
            w.host_reads_reports();
        }
        const uint64_t b = 0xB0B;
        auto in = cancel_of(a);
        in.action = static_cast<uint8_t>(OrderAction::REPLACE);
        in.client_order_id = b;
        in.price_ticks = 101;
        in.qty = c.total;
        w.core->intent(core::CoreInput{in, 1U, 0, 1U}, 20, w.sink);
        if (c.total <= c.traded) {  // the core refuses such a replace; an older one may be in the WAL
            LLTS_REQUIRE(w.core->eng.restore_replace(in));
        }
        LLTS_REQUIRE(w.core->eng.pending_replacement(a) == b);
        w.reconcile(5'000, {b}, c.at_venue);
        const auto* o = w.core->eng.order(b);
        LLTS_REQUIRE(o != nullptr);
        LLTS_EXPECT_TRUE(o->state == CoreOrderState::LIVE);
        LLTS_EXPECT_EQ(o->leaves, c.leaves);
        LLTS_EXPECT_EQ(o->cum, c.traded);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), c.leaves);
        LLTS_EXPECT_EQ(w.core->eng.strategy_pending_buy(0, 1), c.leaves);
        LLTS_EXPECT_EQ(w.core->recon_leaves_breaks, c.breaks);
        LLTS_EXPECT_EQ(w.core->ghosts, 0U);
        w.core->intent(core::CoreInput{cancel_of(b), 1U, 0, 1U}, 6'000, w.sink);
        LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    }
}

// The venue filled 3 of B before the snapshot, the drop copy tells the core only afterwards.
LLTS_TEST(fill_after_the_reconciliation_is_not_subtracted_twice) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.reconcile(5'000, {b}, 7);
    LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(b, 3, 7, kFill1), w.sink));
    LLTS_EXPECT_EQ(w.core->eng.order(b)->leaves, 7);
    LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(b, 7, 0, kFill2), w.sink));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
}

// A snapshot with both A and B cannot be right. Neither is closed and nothing is concluded; the replace
// stays open with the exposure of both, is counted, and runs into its timeout again.
LLTS_TEST(snapshot_with_both_sides_of_a_replace_is_a_break) {
    World w(kTimeout);
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    const int64_t reserved = w.core->eng.account_pending_buy(1);
    LLTS_EXPECT_TRUE(w.clock(60 * kSec));
    w.reconcile(61 * kSec, {a, b});
    LLTS_EXPECT_EQ(w.core->recon_leaves_breaks, 1U);
    LLTS_EXPECT_EQ(w.core->ghosts, 0U);
    LLTS_EXPECT_EQ(w.core->orphans, 0U);
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_REPLACE);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::PENDING_SUCCESSOR);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), reserved);
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
    LLTS_EXPECT_TRUE(w.clock(68 * kSec));  // reconciled again
    w.reconcile(69 * kSec, {b});
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
}

// Kill -9 at every WAL position around such a reconciliation, and a standby that follows it.
LLTS_TEST(reconciled_successor_is_the_same_after_a_restart_and_on_the_standby) {
    for (const bool canceled : {false, true}) {
        auto live = replacing_node();
        if (canceled) {
            live->intent(OrderAction::CANCEL, kA, kA, 0, 0);
        }
        const std::size_t before = live->wal.size();
        live->reconcile({kB, kOther});
        LLTS_REQUIRE(live->core->eng.order(kB)->state ==
                     (canceled ? CoreOrderState::PENDING_CANCEL : CoreOrderState::LIVE));

        Journaled standby;
        for (const auto& rec : live->wal) {
            LLTS_EXPECT_TRUE(
                standby.core->restore(rec.kind, rec.data.data(), static_cast<uint16_t>(rec.data.size()), 0, 0));
        }
        for (const uint64_t id : {kA, kB, kOther}) {
            const auto *x = live->core->eng.order(id), *y = standby.core->eng.order(id);
            LLTS_REQUIRE(x != nullptr && y != nullptr);
            LLTS_EXPECT_TRUE(x->state == y->state);
            LLTS_EXPECT_EQ(x->leaves, y->leaves);
            LLTS_EXPECT_EQ(x->price, y->price);
        }
        LLTS_EXPECT_EQ(standby.core->eng.account_pending_buy(1), live->core->eng.account_pending_buy(1));
        LLTS_EXPECT_EQ(standby.core->eng.strategy_pending_buy(0, 1), live->core->eng.strategy_pending_buy(0, 1));
        LLTS_EXPECT_EQ(standby.core->eng.live_orders(), live->core->eng.live_orders());

        for (std::size_t cut = before; cut <= live->wal.size(); ++cut) {
            auto next = live->replacement(cut);
            next->reconcile({kB, kOther});
            LLTS_EXPECT_EQ(next->core->eng.unknown_orders(), 0U);
            LLTS_EXPECT_EQ(next->core->ghosts, 0U);
            LLTS_EXPECT_EQ(next->core->orphans, 0U);
            LLTS_EXPECT_EQ(next->core->eng.live_orders(), 2U);
            LLTS_EXPECT_EQ(next->core->eng.account_pending_buy(1), 20);
            LLTS_EXPECT_EQ(next->cancels(kB), canceled ? 1U : 0U);
            LLTS_EXPECT_EQ(next->cancels(kA), 0U);
        }
    }
}

// ---- the venue still has an order the core closed ---------------------------------------------------

// A replace was refused by mistake (e.g. by a gateway that read it twice), yet the venue did it: A is
// gone, B works there and the core has it as refused. It used to be skipped without a word.
LLTS_TEST(closed_order_the_venue_still_has_is_taken_back_and_canceled) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.decide(Decide::REPLACE_ORDER, a, 101);
    w.core_reads_intents();
    w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
    w.host_reads_reports();
    LLTS_REQUIRE(w.state(b) == CoreOrderState::REJECTED);
    w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));  // too late: ignored
    w.reconcile(5'000, {b});
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::REJECTED);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(w.cancels_on_wire(b), 1U);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 1U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    LLTS_EXPECT_EQ(w.core->orphans, 1U);
    LLTS_EXPECT_EQ(w.core->taken_back, 1U);
    LLTS_EXPECT_EQ(w.core->taken_back_unseen, 0U);
    // what it trades before the cancel arrives counts, once, for the core and for the strategy
    w.from_venue(fill_of(b, 4, 6, 0x701));
    w.from_venue(fill_of(b, 4, 6, 0x701));
    w.from_venue(venue(b, ExecType::CANCELED, 0, 6, 0));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 4);
    LLTS_EXPECT_EQ(w.host.net_position(), 4);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    w.from_venue(fill_of(b, 1, 0, 0x702));
    LLTS_EXPECT_EQ(w.core->late_fills, 1U);
    w.core->reset(core_config());
    LLTS_EXPECT_EQ(w.core->taken_back + w.core->late_fills + w.core->taken_back_unseen, 0U);
}

// The session is lost before the cancel of such an order is answered. The reconciliation after the login
// neither takes it back again nor frees its exposure while the venue has it; the cancel is repeated once
// it is overdue.
LLTS_TEST(order_taken_back_and_then_a_lost_session) {
    for (const bool gone : {false, true}) {
        World w(kTimeout);
        const uint64_t a = w.live_order();
        w.reconcile(20 * kSec, {});
        LLTS_REQUIRE(w.state(a) == CoreOrderState::REJECTED);
        w.reconcile(30 * kSec, {a});
        LLTS_REQUIRE(w.state(a) == CoreOrderState::PENDING_CANCEL);
        w.core->intent(core::clock_input(0U, 31 * kSec), 31 * kSec, w.sink);  // the session is lost
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
        w.core->intent(core::clock_input(1U, 32 * kSec), 32 * kSec, w.sink);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
        if (gone) {
            w.reconcile(33 * kSec, {});
        } else {
            w.reconcile(33 * kSec, {a});
            LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_CANCEL);
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
            LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, 0U);
            w.core->intent(core::clock_input(1U, 39 * kSec), 39 * kSec, w.sink);  // no answer: it was lost
            w.reconcile(40 * kSec, {a});
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
            LLTS_EXPECT_EQ(w.cancels_on_wire(a), 2U);
            w.from_venue(venue(a, ExecType::CANCELED));
        }
        LLTS_EXPECT_EQ(w.core->taken_back, 1U);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    }
}

// Whatever state the order was closed in. Fills it had before it was closed are not counted again; what
// the venue traded and the core never saw shows as a difference, and still counts if it arrives later.
LLTS_TEST(order_taken_back_keeps_its_fills_and_shows_what_is_missing) {
    for (const int32_t at_venue : {6, 3, 8}) {
        World w;
        const uint64_t a = w.live_order();
        w.from_venue(fill_of(a, 4, 6, 0x711));
        w.reconcile(5'000, {});  // a wrong answer: closed as never sent
        LLTS_REQUIRE(w.state(a) == CoreOrderState::REJECTED);
        w.reconcile(6'000, {a}, at_venue);
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_CANCEL);
        const auto* o = w.core->eng.order(a);
        LLTS_EXPECT_EQ(o->cum, 4);
        LLTS_EXPECT_EQ(o->leaves, at_venue == 8 ? 8 : 6);  // the larger one: exposure is never understated
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), o->leaves);
        LLTS_EXPECT_EQ(w.core->taken_back, 1U);
        LLTS_EXPECT_EQ(w.core->taken_back_unseen, at_venue == 3 ? 3U : 0U);
        LLTS_EXPECT_EQ(w.core->last_taken_back[0].clord, a);
        LLTS_EXPECT_EQ(w.core->last_taken_back[0].ledger, 6);
        LLTS_EXPECT_EQ(w.core->last_taken_back[0].at_venue, at_venue);
        w.from_venue(fill_of(a, 4, 6, 0x711));  // again
        LLTS_EXPECT_EQ(w.core->eng.account_position(1), 4);
        if (at_venue == 3) {
            LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(a, 3, 3, 0x712), w.sink));  // the missing one
            w.from_venue(fill_of(a, 3, 3, 0x712));
            LLTS_EXPECT_EQ(w.core->eng.account_position(1), 7);
            LLTS_EXPECT_EQ(w.core->eng.order(a)->leaves, 3);
        }
        w.from_venue(venue(a, ExecType::CANCELED));
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    }
}

// An order that ended while the reconciliation ran may well be in the list: that is no contradiction.
// This includes the successor of a replace that was in flight at the start.
LLTS_TEST(order_that_ends_during_the_reconciliation_stays_closed) {
    for (const ExecType end : {ExecType::CANCELED, ExecType::FILL}) {
        for (const bool replaced : {false, true}) {
            World w;
            const uint64_t a = w.live_order();
            const uint64_t b = replaced ? w.decide(Decide::REPLACE_ORDER, a, 101) : a;
            w.core_reads_intents();
            protocol::ControlCommand c{};
            c.command_id = 80;
            w.core->start_recon(c);
            if (replaced) {
                w.from_venue(venue(a, ExecType::REPLACED, 101, 10, 10, b));
            }
            w.from_venue(end == ExecType::FILL ? fill_of(b, 10, 0, 0x721) : venue(b, end));
            const std::size_t wire = w.sink.wire.size();
            w.core->recon_row(0, venue(b, ExecType::NONE, 100, 0, 10, c.command_id));
            LLTS_EXPECT_TRUE(w.core->recon_end(0, c, 500, w.sink));
            LLTS_EXPECT_TRUE(w.state(b) == (end == ExecType::FILL ? CoreOrderState::FILLED : CoreOrderState::CANCELED));
            LLTS_EXPECT_EQ(w.sink.wire.size(), wire);
            LLTS_EXPECT_EQ(w.core->orphans, 0U);
            LLTS_EXPECT_EQ(w.core->taken_back, 0U);
            LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
            // still there when the next one starts: now it is one
            w.reconcile(6'000, {b});
            LLTS_EXPECT_EQ(w.core->taken_back, 1U);
        }
    }
}

// The closed order trades while the reconciliation runs. The list may be older than those fills or not.
LLTS_TEST(fills_during_the_reconciliation_are_not_open_any_more) {
    struct Case {
        int32_t traded, at_venue;
        int64_t leaves;  // 0: finished, not taken back
        uint64_t unseen;
    };
    for (const Case& c : {Case{10, 10, 0, 0},   // all of it after the snapshot
                          Case{4, 10, 6, 0}, Case{4, 6, 6, 0},  // after it, before it
                          Case{4, 3, 6, 3},     // and 3 more nobody told the core about
                          Case{0, 10, 10, 0}}) {
        World w;
        const uint64_t a = w.live_order();
        w.reconcile(5'000, {});
        protocol::ControlCommand r{};
        r.command_id = 81;
        w.core->start_recon(r);
        w.core->recon_row(0, venue(a, ExecType::NONE, 100, 0, c.at_venue, r.command_id));
        if (c.traded != 0) {
            LLTS_EXPECT_TRUE(w.core->drop_copy(0, fill_of(a, c.traded, 10 - c.traded, 0x741), w.sink));
        }
        LLTS_EXPECT_TRUE(w.core->recon_end(0, r, 500, w.sink));
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), c.leaves != 0 ? 1U : 0U);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), c.leaves);
        LLTS_EXPECT_EQ(w.core->eng.account_position(1), c.traded);
        LLTS_EXPECT_EQ(w.core->taken_back, c.leaves != 0 ? 1U : 0U);
        LLTS_EXPECT_EQ(w.core->taken_back_unseen, c.unseen);
        LLTS_EXPECT_EQ(w.cancels_on_wire(a), c.leaves != 0 ? 1U : 0U);
    }
}

// Rows and end marker of an earlier request arrive after a new one started. They describe the past.
LLTS_TEST(answer_to_an_earlier_reconciliation_is_not_used) {
    World w;
    const uint64_t a = w.live_order();
    const uint64_t b = w.live_order(99);
    protocol::ControlCommand first{}, second{};
    first.command_id = 90;
    second.command_id = 91;
    w.core->start_recon(first);
    w.from_venue(venue(a, ExecType::CANCELED));
    w.core->start_recon(second);
    w.core->recon_row(0, venue(a, ExecType::NONE, 100, 0, 10, first.command_id));
    w.core->recon_row(0, venue(b, ExecType::NONE, 99, 0, 10, first.command_id));
    LLTS_EXPECT_FALSE(w.core->recon_end(0, first, 500, w.sink));
    LLTS_EXPECT_TRUE(w.core->recon_end(0, second, 501, w.sink));  // the venue has neither
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::CANCELED);
    LLTS_EXPECT_TRUE(w.state(b) == CoreOrderState::REJECTED);
    LLTS_EXPECT_EQ(w.core->taken_back, 0U);
    LLTS_EXPECT_EQ(w.core->ghosts, 1U);
}

// A fill of an order the core has closed is real. By either path, once, for every way it was closed.
LLTS_TEST(late_fill_of_a_closed_order_counts_once) {
    enum class Closed { GHOST, CANCELED, REFUSED_SUCCESSOR };
    for (const Closed how : {Closed::GHOST, Closed::CANCELED, Closed::REFUSED_SUCCESSOR}) {
        for (const bool drop_copy_first : {true, false}) {
            World w;
            uint64_t id = w.live_order();
            if (how == Closed::GHOST) {
                w.reconcile(5'000, {});
            } else if (how == Closed::CANCELED) {
                w.from_venue(venue(id, ExecType::CANCELED));
            } else {
                const uint64_t a = id;
                id = w.decide(Decide::REPLACE_ORDER, a, 101);
                w.core_reads_intents();
                w.from_venue(venue(a, ExecType::CANCEL_REJECTED));
            }
            w.host_reads_reports();
            const int64_t reserved = w.core->eng.account_pending_buy(1);
            const auto f = fill_of(id, 4, 6, 0x731);
            if (drop_copy_first) {
                LLTS_EXPECT_TRUE(w.core->drop_copy(0, f, w.sink));
                w.from_venue(f);
            } else {
                w.from_venue(f);
                LLTS_EXPECT_FALSE(w.core->drop_copy(0, f, w.sink));
            }
            w.host_reads_reports();
            LLTS_EXPECT_EQ(w.core->eng.account_position(1), 4);
            LLTS_EXPECT_EQ(w.core->eng.strategy_position(0, 1), 4);
            LLTS_EXPECT_EQ(w.host.net_position(), 4);
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), reserved);
            LLTS_EXPECT_EQ(w.core->late_fills, 1U);
            w.from_venue(fill_of(id, 9, 0, 0x732));  // never more than the order had left
            LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
            w.from_venue(fill_of(id, 1, 0, 0x733));
            LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
        }
    }
}

// Kill -9 at every WAL position from the wrong refusal to the end of B, and a standby that follows.
LLTS_TEST(order_taken_back_is_the_same_after_a_restart_and_on_the_standby) {
    auto live = replacing_node();
    live->report(venue(kA, ExecType::CANCEL_REJECTED));
    const std::size_t before = live->wal.size();
    drop_copy(*live, fill_of(kB, 2, 8, kFill1));
    live->reconcile({kB, kOther}, 8);
    LLTS_REQUIRE(live->core->taken_back == 1U);
    LLTS_EXPECT_EQ(live->core->eng.account_pending_buy(1), 8 + 10);
    drop_copy(*live, fill_of(kB, 3, 5, kFill2));
    LLTS_EXPECT_EQ(live->core->eng.account_position(1), 5);

    Journaled standby;
    for (const auto& rec : live->wal) {
        LLTS_EXPECT_TRUE(standby.core->restore(rec.kind, rec.data.data(), static_cast<uint16_t>(rec.data.size()), 0, 0));
    }
    for (const uint64_t id : {kA, kB, kOther}) {
        const auto *x = live->core->eng.order(id), *y = standby.core->eng.order(id);
        LLTS_REQUIRE(x != nullptr && y != nullptr);
        LLTS_EXPECT_TRUE(x->state == y->state);
        LLTS_EXPECT_EQ(x->leaves, y->leaves);
        LLTS_EXPECT_EQ(x->cum, y->cum);
    }
    LLTS_EXPECT_EQ(standby.core->eng.account_position(1), 5);
    LLTS_EXPECT_EQ(standby.core->eng.account_pending_buy(1), live->core->eng.account_pending_buy(1));
    LLTS_EXPECT_EQ(standby.core->eng.live_orders(), live->core->eng.live_orders());
    LLTS_EXPECT_EQ(standby.core->taken_back, 1U);
    LLTS_EXPECT_EQ(standby.core->orphans, 1U);

    for (std::size_t cut = before; cut <= live->wal.size(); ++cut) {
        auto next = live->replacement(cut);
        drop_copy(*next, fill_of(kB, 2, 8, kFill1));
        drop_copy(*next, fill_of(kB, 3, 5, kFill2));
        next->reconcile({kB, kOther}, 5);
        LLTS_EXPECT_EQ(next->core->eng.account_position(1), 5);
        LLTS_EXPECT_TRUE(next->core->eng.order(kB)->state == CoreOrderState::PENDING_CANCEL);
        LLTS_EXPECT_EQ(next->core->eng.order(kB)->leaves, 5);
        LLTS_EXPECT_EQ(next->cancels(kB), 1U);  // the one that may be lost with the dead core
        LLTS_EXPECT_EQ(next->core->eng.unknown_orders(), 0U);
        LLTS_EXPECT_EQ(next->core->taken_back, 1U);
        next->report(venue(kB, ExecType::CANCELED));
        LLTS_EXPECT_EQ(next->core->eng.live_orders(), 1U);  // 21
    }
}

// ---- a cancel refused because the venue does not know the order ------------------------------------

namespace {
protocol::ExecutionReport refused_cancel(uint64_t clord, RejectReason why = RejectReason::UNKNOWN_ORDER) {
    auto r = venue(clord, ExecType::CANCEL_REJECTED);
    r.reject_reason = static_cast<uint8_t>(why);
    return r;
}
constexpr uint64_t kWait = core::TradingCoreConfig{}.refused_cancel_wait_ns, kScan = 100'000'000;
constexpr uint64_t kGap = Core::kRefusedCancelGapNs;

// A canceled order; the venue answers at `t`.
uint64_t canceled_order(World& w, uint64_t t, int64_t px = 100) {
    const uint64_t id = w.decide(Decide::NEW_ORDER, 0, px, 10);
    w.core->intent(core::CoreInput{w.intents.v.back(), 1U, 0, 1U}, t, w.sink);
    w.core_at = w.intents.v.size();
    w.core->intent(core::CoreInput{cancel_of(id), 1U, 0, 1U}, t, w.sink);
    LLTS_EXPECT_TRUE(w.state(id) == CoreOrderState::PENDING_CANCEL);
    return id;
}
void venue_at(World& w, uint64_t t, protocol::ExecutionReport r) {
    r.header.ts_ns = t;
    w.from_venue(r);
}
}  // namespace

// It never got there, or it has just been filled: the refusal does not say. The core waits a moment for
// the fill, then asks the venue. Until then nothing that was reserved is released.
LLTS_TEST(refused_cancel_of_an_unknown_order_is_reconciled) {
    World w(kTimeout);
    const uint64_t a = canceled_order(w, 60 * kSec);
    venue_at(w, 60 * kSec, refused_cancel(a));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    LLTS_EXPECT_FALSE(w.core->clock_due(3U, 60 * kSec + kWait - 1));
    LLTS_EXPECT_FALSE(w.clock(60 * kSec + kWait - 1));
    LLTS_EXPECT_TRUE(w.core->clock_due(3U, 60 * kSec + kWait + 2 * kScan));  // also while the strategies are silent
    LLTS_EXPECT_TRUE(w.clock(60 * kSec + kWait + 2 * kScan));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    w.reconcile(61 * kSec, {});
    w.host_reads_reports();
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::REJECTED);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
    LLTS_EXPECT_EQ(w.core->eng.unknown_orders(), 0U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
    // it was filled after all, and the report was slow
    w.from_venue(fill_of(a, 10, 0, 0x751));
    LLTS_EXPECT_FALSE(w.core->drop_copy(0, fill_of(a, 10, 0, 0x751), w.sink));
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
}

// The usual case: the fill crossed the cancel. It arrives within the wait and nothing is reconciled.
LLTS_TEST(refused_cancel_that_crossed_a_fill_needs_no_reconciliation) {
    for (const ExecType end : {ExecType::FILL, ExecType::CANCELED}) {
        World w(kTimeout);
        const uint64_t a = canceled_order(w, 60 * kSec);
        venue_at(w, 60 * kSec, refused_cancel(a));
        venue_at(w, 60 * kSec + kWait / 2, end == ExecType::FILL ? fill_of(a, 10, 0, 0x761) : venue(a, end));
        LLTS_EXPECT_EQ(w.core->eng.account_position(1), end == ExecType::FILL ? 10 : 0);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
        LLTS_EXPECT_FALSE(w.clock(70 * kSec));
        LLTS_EXPECT_EQ(w.core->eng.unknown_orders(), 0U);
    }
}

// The venue does have it (it answered too soon, or wrongly). The cancel is sent again, once: a venue
// that keeps saying so must not keep the core reconciling.
LLTS_TEST(refused_cancel_of_an_order_the_venue_has_is_sent_again_once) {
    World w(kTimeout);
    const uint64_t a = canceled_order(w, 60 * kSec);
    venue_at(w, 60 * kSec, refused_cancel(a));
    LLTS_EXPECT_TRUE(w.clock(61 * kSec));
    w.reconcile(61 * kSec, {a});
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 2U);
    venue_at(w, 62 * kSec, refused_cancel(a));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    LLTS_EXPECT_FALSE(w.clock(80 * kSec));
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 2U);
}

// The session is lost while the core waits. The reconciliation after the login answers this as well: it does
// not take a second one, nothing is released before it, and the cancel the venue refused is sent again.
LLTS_TEST(refused_cancel_and_a_lost_session_share_a_reconciliation) {
    for (const bool at_venue : {false, true}) {
        for (const bool overdue_first : {false, true}) {
            World w(kTimeout);
            const uint64_t a = canceled_order(w, 60 * kSec);
            venue_at(w, 60 * kSec, refused_cancel(a));
            uint64_t t = 60 * kSec + kWait / 2;
            if (overdue_first) {
                LLTS_EXPECT_TRUE(w.clock(t = 60 * kSec + kWait + 2 * kScan));
            }
            w.core->intent(core::clock_input(0U, t), t, w.sink);  // the session is lost
            LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
            w.core->intent(core::clock_input(0U, 63 * kSec), 63 * kSec, w.sink);
            w.core->intent(core::clock_input(1U, 64 * kSec), 64 * kSec, w.sink);
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
            LLTS_EXPECT_EQ(w.core->last_ack_timeout_venues, overdue_first ? 1U : 0U);
            w.reconcile(64 * kSec, at_venue ? std::vector<uint64_t>{a} : std::vector<uint64_t>{});
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), at_venue ? 10 : 0);
            LLTS_EXPECT_EQ(w.cancels_on_wire(a), at_venue ? 2U : 1U);
            LLTS_EXPECT_FALSE(w.clock(66 * kSec));
            if (at_venue) {
                w.from_venue(venue(a, ExecType::CANCELED));
            }
            LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
            LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
        }
    }
}

// Closed because the venue did not know it, then in its list after all, and its cancel is refused again: no
// strategy manages the order any more, so the core has to go on.
LLTS_TEST(refused_cancel_of_an_order_taken_back_is_reconciled_again) {
    World w(kTimeout);
    const uint64_t a = canceled_order(w, 60 * kSec);
    venue_at(w, 60 * kSec, refused_cancel(a));
    LLTS_REQUIRE(w.clock(61 * kSec));
    w.reconcile(61 * kSec, {});
    LLTS_REQUIRE(w.state(a) == CoreOrderState::REJECTED);
    w.reconcile(70 * kSec, {a});
    LLTS_REQUIRE(w.core->taken_back == 1U);
    venue_at(w, 71 * kSec, refused_cancel(a));
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_CANCEL);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    LLTS_EXPECT_TRUE(w.clock(73 * kSec));
    w.reconcile(73 * kSec, {});
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
}

// Many at once are one reconciliation, and a stream of them is one per kRefusedCancelGapNs.
LLTS_TEST(refused_cancels_share_a_reconciliation) {
    World w(kTimeout);
    unsigned runs = 0;
    uint64_t now = 60 * kSec, last = 0;
    std::size_t refused = 0;
    for (unsigned step = 0; step < 450; ++step, now += 10'000'000) {  // 4.5 s, one more every 20 ms for 3 s
        if (step < 300 && step % 2 == 0) {
            venue_at(w, now, refused_cancel(canceled_order(w, now, 50 + static_cast<int64_t>(step % 40))));
            ++refused;
        } else {
            w.core->intent(core::CoreInput{cancel_of(999'999), 1U, 0, 1U}, now, w.sink);
        }
        w.host_reads_reports();
        if (w.core->last_ack_timeout_venues != 0) {
            LLTS_EXPECT_TRUE(last == 0 || now - last >= kGap);
            last = now;
            ++runs;
            w.reconcile(now, {});
        }
    }
    std::printf("  %zu refused cancels in 3 s, %u reconciliations\n", refused, runs);
    LLTS_EXPECT_TRUE(runs >= 3U && runs <= 5U);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 0);
}

// Any other refusal means the order works on. So does this one where nobody can reconcile.
LLTS_TEST(refused_cancel_for_another_reason_leaves_the_order_working) {
    for (const RejectReason why : {RejectReason::NONE, RejectReason::NO_ROUTE, RejectReason::THROTTLED,
                                   RejectReason::UNKNOWN_ORDER}) {
        World w(why == RejectReason::UNKNOWN_ORDER ? 0 : kTimeout);
        const uint64_t a = canceled_order(w, 60 * kSec);
        venue_at(w, 60 * kSec, refused_cancel(a, why));
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
        LLTS_EXPECT_FALSE(w.clock(80 * kSec));
    }
}

// The core dies anywhere between the refusal and the end: the next one reconciles first and asks again.
LLTS_TEST(refused_cancel_is_settled_after_a_core_restart_too) {
    Journaled::ack_timeout_ns = kTimeout;
    for (const bool at_venue : {false, true}) {
        auto live = replacing_node();
        live->report(venue(kA, ExecType::REPLACED, 101, 10, 10, kB));
        live->t = 60 * kSec;
        live->intent(OrderAction::CANCEL, kB, kB, 0, 0);
        const std::size_t before = live->wal.size();
        auto refused = refused_cancel(kB);
        refused.header.ts_ns = 60 * kSec;
        live->report(refused);
        LLTS_EXPECT_EQ(live->core->doubted_cancels, 1U);
        for (std::size_t cut = before; cut <= live->wal.size(); ++cut) {
            auto next = live->replacement(cut);
            next->reconcile(at_venue ? std::vector<uint64_t>{kB, kOther} : std::vector<uint64_t>{kOther});
            LLTS_EXPECT_EQ(next->cancels(kB), at_venue ? 1U : 0U);
            LLTS_EXPECT_EQ(next->core->eng.live_orders(), at_venue ? 2U : 1U);
            LLTS_EXPECT_EQ(next->core->eng.account_pending_buy(1), at_venue ? 20 : 10);
        }
    }
    Journaled::ack_timeout_ns = 0;
}

// ---- a refused duplicate of an order the venue holds -----------------------------------------------

namespace {
protocol::ExecutionReport refused_duplicate(uint64_t clord) {
    auto r = venue(clord, ExecType::REJECTED);
    r.reject_reason = static_cast<uint8_t>(RejectReason::DUPLICATE_ORDER);
    return r;
}
}  // namespace

// The venue refuses a second NEW with an id it already has. That says nothing against the first one.
LLTS_TEST(refused_duplicate_does_not_close_the_working_order) {
    World w;
    const uint64_t a = w.live_order();
    w.from_venue(refused_duplicate(a));
    w.host_reads_reports();
    LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::LIVE);
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 1U);
    LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
    LLTS_EXPECT_EQ(w.core->sor.venue(0).outstanding, 1U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 1U);
    LLTS_EXPECT_EQ(w.decide(Decide::CANCEL_ORDER, a), a);
    w.core_reads_intents();
    LLTS_EXPECT_EQ(w.cancels_on_wire(a), 1U);
    w.from_venue(fill_of(a, 10, 0, 0x601));  // the fill that crosses the cancel is counted
    LLTS_EXPECT_EQ(w.core->eng.account_position(1), 10);
}

// A change in flight still waits for its own answer.
LLTS_TEST(refused_duplicate_leaves_a_change_in_flight_alone) {
    for (const Decide change : {Decide::CANCEL_ORDER, Decide::REPLACE_ORDER}) {
        World w(kTimeout);
        const uint64_t a = w.live_order();
        const uint64_t id = w.decide(change, a, 101);
        w.core_reads_intents();
        const auto before = w.state(a);
        const int64_t reserved = w.core->eng.account_pending_buy(1);
        w.from_venue(refused_duplicate(a));
        LLTS_EXPECT_TRUE(w.state(a) == before);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), reserved);
        w.from_venue(change == Decide::CANCEL_ORDER ? venue(a, ExecType::CANCELED, 0, 10, 0)
                                                    : venue(a, ExecType::REPLACED, 101, 10, 10, id));
        w.host_reads_reports();
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), change == Decide::CANCEL_ORDER ? 0U : 1U);
        LLTS_EXPECT_EQ(w.host.live_orders(), change == Decide::CANCEL_ORDER ? 0U : 1U);
    }
}

// The NEW itself was never answered: the core cannot know whether the venue has it. It neither closes
// the order nor trusts it, the ack timeout has it reconciled.
LLTS_TEST(refused_duplicate_of_an_unanswered_new_is_reconciled) {
    for (const bool at_venue : {true, false}) {
        World w(kTimeout);
        const uint64_t a = w.decide(Decide::NEW_ORDER, 0, 100);
        w.core_reads_intents();
        w.from_venue(refused_duplicate(a));
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::PENDING_NEW);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), 10);
        LLTS_EXPECT_TRUE(w.clock(60 * kSec));
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
        w.from_venue(refused_duplicate(a));  // no answer to the first one either
        LLTS_EXPECT_TRUE(w.state(a) == CoreOrderState::UNKNOWN);
        w.reconcile(61 * kSec, at_venue ? std::vector<uint64_t>{a} : std::vector<uint64_t>{});
        w.host_reads_reports();
        LLTS_EXPECT_EQ(w.core->eng.unknown_orders(), 0U);
        LLTS_EXPECT_EQ(w.core->eng.live_orders(), at_venue ? 1U : 0U);
        LLTS_EXPECT_EQ(w.core->eng.account_pending_buy(1), at_venue ? 10 : 0);
        LLTS_EXPECT_EQ(w.core->sor.venue(0).outstanding, at_venue ? 1U : 0U);
        LLTS_EXPECT_EQ(w.host.live_orders(), at_venue ? 1U : 0U);
    }
    World w;  // no timeouts, so nothing would ever reconcile it: refused as before
    const uint64_t a = w.decide(Decide::NEW_ORDER, 0, 100);
    w.core_reads_intents();
    w.from_venue(refused_duplicate(a));
    w.host_reads_reports();
    LLTS_EXPECT_EQ(w.core->eng.live_orders(), 0U);
    LLTS_EXPECT_EQ(w.host.live_orders(), 0U);
}

// NEWs that are only ever refused as duplicates still trip the reject breaker; refusals of a second NEW
// for an order that was acknowledged do not.
LLTS_TEST(refused_duplicates_of_unanswered_news_count_for_the_breaker) {
    for (const bool acknowledged : {true, false}) {
        World w;
        auto c = core_config();
        c.ack_timeout_ns = kTimeout;
        c.max_consecutive_rejects = 3;
        w.core = std::make_unique<Core>(c);
        w.core->eng.set_trading_armed(true);
        for (int i = 0; i < 3; ++i) {
            LLTS_EXPECT_FALSE(w.core->eng.strategy_killed(0));
            uint64_t a = 0;
            if (acknowledged) {
                a = w.live_order(100 - i);
            } else {
                a = w.decide(Decide::NEW_ORDER, 0, 100 - i);
                w.core_reads_intents();
            }
            LLTS_REQUIRE(a != 0);
            w.from_venue(refused_duplicate(a));
        }
        LLTS_EXPECT_EQ(w.core->eng.strategy_killed(0), !acknowledged);
        LLTS_EXPECT_EQ(w.core->reject_breaker_trips, acknowledged ? 0U : 1U);
    }
}

// ord-gw's own view: the order stays there, so its cancel is still sent.
LLTS_TEST(refused_duplicate_stays_in_the_gateway_view) {
    auto view = std::make_unique<sup::GwOrderView>();
    std::size_t retired = 0;
    const auto on_terminal = [&](uint64_t) { ++retired; };
    protocol::OrderIntent o{};
    o.client_order_id = 7;
    o.price_ticks = 100;
    o.qty = 10;
    o.side = static_cast<uint8_t>(Side::BUY);
    LLTS_REQUIRE(sup::gw_admit_new(*view, o, true, true) == sup::GwAdmit::SEND);
    sup::gw_apply_report(*view, refused_duplicate(7), on_terminal);
    LLTS_EXPECT_FALSE(sup::gw_terminal(view->find(7)->status));
    sup::gw_apply_report(*view, venue(7, ExecType::NEW_ACK, 100, 0, 10), on_terminal);
    sup::gw_apply_report(*view, refused_duplicate(7), on_terminal);
    LLTS_EXPECT_EQ(view->find(7)->status, static_cast<uint8_t>(protocol::OrderStatus::WORKING));
    LLTS_EXPECT_EQ(view->find(7)->leaves, 10);
    LLTS_EXPECT_EQ(retired, 0U);
    // any other reason does close it
    sup::gw_apply_report(*view, venue(7, ExecType::REJECTED), on_terminal);
    LLTS_EXPECT_TRUE(sup::gw_terminal(view->find(7)->status));
    LLTS_EXPECT_EQ(retired, 1U);
}

LLTS_TEST(refused_duplicate_is_ignored_after_a_restart_too) {
    auto live = replacing_node();
    live->report(refused_duplicate(kOther));
    auto next = live->replacement(live->wal.size());
    next->reconcile({kA, kOther});
    LLTS_EXPECT_TRUE(live->core->eng.order(kOther)->state == CoreOrderState::LIVE);
    LLTS_EXPECT_TRUE(next->core->eng.order(kOther)->state == CoreOrderState::LIVE);
}

LLTS_TEST(clock_inputs_change_nothing_in_a_restart) {
    auto live = replacing_node();
    const auto in = core::clock_input(3U, ++live->t);
    live->put(CoreKind::STRATEGY_INPUT, in);
    live->core->intent(in, live->t, *live);
    LLTS_EXPECT_EQ(live->core->foreign_intents, 0U);
    auto next = live->replacement(live->wal.size());
    next->reconcile({kA, kOther});
    LLTS_EXPECT_EQ(next->core->eng.live_orders(), 2U);
    LLTS_EXPECT_EQ(next->cancels(kA) + next->cancels(kOther), 0U);
}

// ---- loss-limit kill ------------------------------------------------------------------------------
namespace {

constexpr uint16_t kFromSupervisor = 0, kFromOperator = 1;

void quote(Journaled& n, int64_t mid) {
    static uint64_t pub = 0;
    protocol::MarketBook5Snapshot ms{};
    ms.header = protocol::make_header<protocol::MarketBook5Snapshot>(++pub, ++n.t, 0, protocol::FLAG_END_OF_PACKET);
    ms.instrument_id = 1;
    ms.bid_levels = ms.ask_levels = 1;
    ms.bids[0] = {mid - 1, 50};
    ms.asks[0] = {mid + 1, 50};
    auto read = capture::reference(ms);
    read.consumed = 1;
    n.put(CoreKind::MARKET_READ, read);
    n.core->quote(ms, n.t, n);
}

void arm_strategy(Journaled& n, uint32_t sid, uint16_t from) {
    protocol::ControlCommand c{};
    c.header = protocol::make_header<protocol::ControlCommand>(1, ++n.t, from);
    c.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::ARM_TRADING);
    c.scope = static_cast<uint8_t>(protocol::ControlScope::STRATEGY);
    c.target_id = sid;
    n.put(CoreKind::CONTROL_APPLIED, c);
    n.core->control(c, n);
}

// Strategy 0 bought 10 at 1000 and has kA2 resting; strategy 2 has kOther. A mid of 995 is a loss of 50.
constexpr uint64_t kBought = 41, kA2 = 42;
std::unique_ptr<Journaled> exposed_node() {
    auto n = std::make_unique<Journaled>();
    n->core->eng.set_trading_armed(true);
    n->control(protocol::ControlCmdType::UPDATE_PARAM, protocol::ControlScope::GLOBAL, core::kParamMaxLoss, 50);
    quote(*n, 1'000);
    n->intent(OrderAction::NEW, kBought, 0, 1'000, 0);
    n->intent(OrderAction::NEW, kA2, 0, 990, 0);
    n->intent(OrderAction::NEW, kOther, 0, 989, 2);
    n->report(venue(kBought, ExecType::NEW_ACK, 1'000, 0, 10));
    n->report(venue(kA2, ExecType::NEW_ACK, 990, 0, 10));
    n->report(venue(kOther, ExecType::NEW_ACK, 989, 0, 10));
    n->report(venue(kBought, ExecType::FILL, 1'000, 10, 0, 0x601));
    quote(*n, 996);
    return n;
}

bool new_is_refused(Journaled& n, uint64_t id, uint8_t sid) {
    n.core->eng.set_trading_armed(true);  // the global gate is another matter
    n.intent(OrderAction::NEW, id, 0, 980, sid);
    return n.core->eng.order(id) == nullptr;
}

}  // namespace

// The kill was decided by a quote, of which the WAL kept only a checksum: a restarted core, or the
// standby, traded on. It has to stay stopped at every point the old core can die, with the cancels
// it owes, and whoever restarted the processes must not lift it: only the operator does.
LLTS_TEST(loss_limit_kill_survives_a_core_restart) {
    auto live = exposed_node();
    LLTS_REQUIRE(!live->core->eng.strategy_killed(0));
    const std::size_t before = live->wal.size();
    quote(*live, 995);
    LLTS_REQUIRE(live->core->eng.strategy_killed(0));
    LLTS_REQUIRE(live->cancels(kA2) == 1U);
    quote(*live, 1'020);  // recovering prices do not lift it either
    for (std::size_t cut = before; cut <= live->wal.size(); ++cut) {
        auto next = live->replacement(cut);
        const bool killed = cut > before;
        LLTS_EXPECT_EQ(next->core->eng.strategy_killed(0), killed);
        LLTS_EXPECT_FALSE(next->core->eng.strategy_killed(2));
        next->reconcile({kA2, kOther});
        LLTS_EXPECT_EQ(next->cancels(kA2), killed ? 1U : 0U);  // whatever became of the first one
        LLTS_EXPECT_EQ(next->cancels(kOther), 0U);
        // the supervisor puts the strategies back to work after a core restart
        arm_strategy(*next, 0, kFromSupervisor);
        LLTS_EXPECT_EQ(next->core->eng.strategy_killed(0), killed);
        LLTS_EXPECT_EQ(new_is_refused(*next, 50, 0), killed);
        LLTS_EXPECT_FALSE(new_is_refused(*next, 51, 2));
        arm_strategy(*next, 0, kFromOperator);
        LLTS_EXPECT_FALSE(next->core->eng.strategy_killed(0));
    }
}

// The operator's release is on record too: it is not undone by a later restart.
LLTS_TEST(released_loss_limit_kill_stays_released_after_a_restart) {
    auto live = exposed_node();
    quote(*live, 995);
    arm_strategy(*live, 0, kFromSupervisor);
    LLTS_EXPECT_TRUE(live->core->eng.strategy_killed(0));
    LLTS_EXPECT_TRUE(live->replacement(live->wal.size())->core->eng.strategy_killed(0));
    quote(*live, 999);
    arm_strategy(*live, 0, kFromOperator);
    LLTS_EXPECT_FALSE(live->core->eng.strategy_killed(0));
    auto next = live->replacement(live->wal.size());
    LLTS_EXPECT_FALSE(next->core->eng.strategy_killed(0));
    LLTS_EXPECT_FALSE(new_is_refused(*next, 50, 0));
    // the limit itself is still there
    quote(*next, 995);
    LLTS_EXPECT_TRUE(next->core->eng.strategy_killed(0));
}

// How old a price is counts from when md-gw received it, not from when the core got round to reading it.
LLTS_TEST(market_data_that_waited_in_the_ring_is_as_old_as_it_is) {
    constexpr uint64_t kOneSec = 1'000'000'000ULL;
    auto cfg = Journaled::config();
    cfg.tier1 = true;  // refuses on prices older than 5 s
    const auto opens = [&](uint64_t waited_ns, uint64_t later_ns) {
        auto n = std::make_unique<Journaled>();
        n->core = std::make_unique<SmallCore>(cfg);
        n->core->eng.set_trading_armed(true);
        n->t += 100 * kOneSec;
        protocol::MarketBook5Snapshot ms{};
        ms.header = protocol::make_header<protocol::MarketBook5Snapshot>(1, n->t - waited_ns, 0, protocol::FLAG_END_OF_PACKET);
        ms.instrument_id = 1;
        ms.bid_levels = ms.ask_levels = 1;
        ms.bids[0] = {999, 50};
        ms.asks[0] = {1'001, 50};
        n->core->quote(ms, n->t, *n);
        n->t += later_ns;
        n->intent(OrderAction::NEW, kA, 0, 990, 0);
        return n->core->eng.order(kA) != nullptr;
    };
    LLTS_EXPECT_TRUE(opens(0, 4 * kOneSec));
    LLTS_EXPECT_TRUE(opens(kOneSec / 2, 4 * kOneSec));
    LLTS_EXPECT_FALSE(opens(2 * kOneSec, 4 * kOneSec));
}

// The restored core also needs the marks before the kill: a fill is checked against the last one,
// and without any the whole purchase looks like a loss. Same state as the live core at every record.
LLTS_TEST(restored_marks_neither_invent_nor_miss_a_loss_limit_kill) {
    auto live = std::make_unique<Journaled>();
    auto standby = std::make_unique<Journaled>();
    std::size_t applied = 0;
    const auto follow = [&] {
        for (; applied < live->wal.size(); ++applied) {
            const auto& rec = live->wal[applied];
            LLTS_EXPECT_TRUE(
                standby->core->restore(rec.kind, rec.data.data(), static_cast<uint16_t>(rec.data.size()), 0, 0));
        }
        for (const uint16_t sid : {uint16_t{0}, uint16_t{2}}) {
            LLTS_EXPECT_EQ(standby->core->eng.strategy_killed(sid), live->core->eng.strategy_killed(sid));
            LLTS_EXPECT_EQ(standby->core->eng.strategy_pnl_ticks(sid), live->core->eng.strategy_pnl_ticks(sid));
        }
    };
    live->core->eng.set_trading_armed(true);
    live->control(protocol::ControlCmdType::UPDATE_PARAM, protocol::ControlScope::GLOBAL, core::kParamMaxLoss, 50);
    follow();
    quote(*live, 1'000);
    follow();
    live->intent(OrderAction::NEW, kBought, 0, 1'000, 0);
    live->intent(OrderAction::NEW, kOther, 0, 1'003, 2);
    follow();
    live->report(venue(kBought, ExecType::FILL, 1'000, 10, 0, 0x601));  // no loss at 1000
    follow();
    LLTS_EXPECT_FALSE(live->core->eng.strategy_killed(0));
    quote(*live, 997);
    follow();
    live->report(venue(kOther, ExecType::FILL, 1'003, 10, 0, 0x602));  // a loss of 60 at 997: killed by the fill
    follow();
    LLTS_EXPECT_TRUE(live->core->eng.strategy_killed(2));
    LLTS_EXPECT_FALSE(live->core->eng.strategy_killed(0));
    quote(*live, 995);
    follow();
    LLTS_EXPECT_TRUE(live->core->eng.strategy_killed(0));
}

// ---- a stopped strategy and its orders ------------------------------------------------------------
namespace {

enum class Stop { PROCESS_DOWN, LIMIT, OPERATOR };

void stop_strategy(Journaled& n, Stop how, uint32_t sid) {
    using protocol::ControlCmdType;
    using protocol::ControlScope;
    if (how == Stop::LIMIT) {
        n.control(ControlCmdType::MASS_CANCEL_STRATEGY, ControlScope::STRATEGY, sid, 1);  // what the limits do too
    } else {
        n.control(how == Stop::OPERATOR ? ControlCmdType::KILL_SWITCH : ControlCmdType::STRATEGY_FAULTED,
                  ControlScope::STRATEGY, sid);
    }
}
// No strategy says anything; the core looks at its clocks if it has a reason to.
void idle_until(Journaled& n, uint64_t until) {
    n.t = until;
    if (n.core->clock_due(1U, n.t)) {
        const auto in = core::clock_input(1U, n.t);
        n.put(CoreKind::STRATEGY_INPUT, in);
        n.core->intent(in, n.t, n);
    }
}
void answer(Journaled& n, uint64_t id, ExecType et, uint64_t exec_id = 0) {
    auto r = venue(id, et, 101, et == ExecType::CANCEL_REJECTED ? 0 : 10, 10, exec_id);
    r.header.ts_ns = ++n.t;
    n.report(r);
}

}  // namespace

// One order rests, one is being replaced, one has not been answered, one is lost with its session. After
// the stop each is canceled, a refused cancel is repeated, and strategy 2 notices nothing.
LLTS_TEST(orders_of_a_stopped_strategy_are_canceled_until_they_are_gone) {
    Journaled::ack_timeout_ns = kTimeout;
    for (const Stop how : {Stop::PROCESS_DOWN, Stop::LIMIT, Stop::OPERATOR}) {
        for (const bool restart : {false, true}) {
            auto n = replacing_node();  // kA is being replaced by kB, kOther belongs to strategy 2
            constexpr uint64_t kResting = 51, kNew = 52;
            n->t = 60 * kSec;
            n->intent(OrderAction::NEW, kResting, 0, 97, 0);
            answer(*n, kResting, ExecType::NEW_ACK);
            n->intent(OrderAction::NEW, kNew, 0, 96, 0);
            stop_strategy(*n, how, 0);
            const bool both = how == Stop::PROCESS_DOWN;  // the process of strategy 0 is that of strategy 2
            LLTS_EXPECT_EQ(n->cancels(kResting), 1U);
            LLTS_EXPECT_EQ(n->cancels(kNew), 1U);
            LLTS_EXPECT_EQ(n->cancels(kOther), both ? 1U : 0U);
            answer(*n, kA, ExecType::REPLACED, kB);
            LLTS_EXPECT_EQ(n->cancels(kB), 1U);
            answer(*n, kNew, ExecType::CANCELED);
            // (The operator's gate is part of the Tier 1 checks, which this core does without.)
            LLTS_EXPECT_TRUE(how == Stop::OPERATOR || new_is_refused(*n, 60, 0));

            answer(*n, kResting, ExecType::CANCEL_REJECTED);
            const uint64_t refused = n->t;
            LLTS_EXPECT_EQ(n->core->eng.open_orders(0), 2U);  // still there, and not hidden
            idle_until(*n, refused + kSec / 2);
            LLTS_EXPECT_EQ(n->cancels(kResting), 1U);  // not at once: the venue has just refused
            if (restart) {
                n = n->replacement(n->wal.size());
                n->core->eng.set_trading_armed(true);
                n->reconcile({kResting, kB, kOther});
                n->wire.clear();
                n->t = refused + 2 * kSec;
                idle_until(*n, n->t);
                n->t += kSec;
            }
            idle_until(*n, n->t + 2 * kSec);
            LLTS_EXPECT_EQ(n->cancels(kResting), restart ? 1U : 2U);
            LLTS_EXPECT_EQ(n->cancels(kOther), both && !restart ? 1U : 0U);
            answer(*n, kResting, ExecType::CANCELED);
            answer(*n, kB, ExecType::CANCELED);
            LLTS_EXPECT_EQ(n->core->eng.open_orders(0), 0U);
            LLTS_EXPECT_EQ(n->core->eng.open_orders(2), 1U);
            LLTS_EXPECT_EQ(new_is_refused(*n, 61, 2), both);
        }
    }
    Journaled::ack_timeout_ns = 0;
}

// The session is lost before the stop: nobody knows what is left. What reconciliation finds is canceled.
LLTS_TEST(unknown_orders_of_a_stopped_strategy_are_canceled_when_they_turn_up) {
    Journaled::ack_timeout_ns = kTimeout;
    for (const Stop how : {Stop::PROCESS_DOWN, Stop::LIMIT, Stop::OPERATOR}) {
        auto n = replacing_node();
        answer(*n, kA, ExecType::REPLACED, kB);
        n->t = 60 * kSec;
        (void)n->core->eng.mark_venue_unknown(0);
        LLTS_REQUIRE(n->core->eng.unknown_orders() == 2U);
        stop_strategy(*n, how, 0);
        const std::size_t sent = n->cancels(kB);
        LLTS_EXPECT_EQ(n->core->eng.open_orders(0), 1U);
        n->t = 62 * kSec;
        n->reconcile({kB, kOther});
        answer(*n, kB, ExecType::CANCEL_REJECTED);  // the gateway did not get that far
        idle_until(*n, n->t + 2 * kSec);
        LLTS_EXPECT_EQ(n->cancels(kB), sent + 1U);
        answer(*n, kB, ExecType::CANCELED);
        LLTS_EXPECT_EQ(n->core->eng.open_orders(0), 0U);
        LLTS_EXPECT_EQ(n->core->eng.open_orders(2), 1U);
    }
    Journaled::ack_timeout_ns = 0;
}

// Restored by the operator: the strategy trades, and what it does then is left alone.
LLTS_TEST(orders_of_a_restored_strategy_stay) {
    Journaled::ack_timeout_ns = kTimeout;
    auto n = replacing_node();
    stop_strategy(*n, Stop::OPERATOR, 0);
    answer(*n, kA, ExecType::REPLACED, kB);
    answer(*n, kB, ExecType::CANCEL_REJECTED);
    n->control(protocol::ControlCmdType::KILL_SWITCH, protocol::ControlScope::STRATEGY, 0, 1);
    const std::size_t sent = n->cancels(kB);
    idle_until(*n, 90 * kSec);
    LLTS_EXPECT_EQ(n->cancels(kB), sent);
    LLTS_EXPECT_FALSE(new_is_refused(*n, 61, 0));
    Journaled::ack_timeout_ns = 0;
}

LLTS_TEST_MAIN()
