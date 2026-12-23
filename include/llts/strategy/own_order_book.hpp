#pragma once

// OwnOrderBook: a strategy's own orders by price level and state.
//
// The strategy owns it and passes three callbacks on unchanged:
//
//   on_order_submitted(side, id, px, qty)  -> on_order_submitted()
//   on_exec_report(rpt)                    -> on_exec_report()  (returns the fill, if any)
//   on_order_state(event)                  -> on_order_state()  (strategy/order_state.hpp)
//
// It believes only what the host confirmed, so there is nothing to mark and nothing to undo when a
// decision is refused.
//
// An order being changed concerns up to three prices: where it is, where the change in flight
// takes it, and where a change still waiting in the host takes it. Each is a "leg" in exactly one
// state, and every query says which states it means (LegMask, no default), so quantity that is not
// at the venue yet is never mistaken for quantity that is.
//
// Order inside a price level: first the legs that were sent, in the order they were sent (what the
// venue sees on one session), then the legs still waiting in the host. The core picks the venue
// and reports do not name it, so with several venues this is the sending order, not the place in
// one venue's queue.
//
// Structure: one sorted array per side, 16 bytes per leg, best price at the end, first in line at
// the lower index. The order of the cells is the time order; there are no stamps and no links. An
// order has at most three legs, so 3 * MaxOrders cells per side can never overflow. No allocation.

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>

#include "llts/exec/ouch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/strategy/order_state.hpp"
#include "llts/strategy/own_order_tracker.hpp"  // OwnFill

namespace llts::strategy {

// Set of leg states. A strong type: a price, a quantity or 0xFF does not convert to it.
enum class LegMask : uint8_t {};
[[nodiscard]] constexpr LegMask operator|(LegMask a, LegMask b) noexcept {
    return LegMask{static_cast<uint8_t>(static_cast<uint8_t>(a) | static_cast<uint8_t>(b))};
}
[[nodiscard]] constexpr LegMask operator~(LegMask a) noexcept {
    return LegMask{static_cast<uint8_t>(~static_cast<uint8_t>(a))};
}

namespace leg {
inline constexpr LegMask kNewQueued{1U << 0};       // new order, waiting in the host
inline constexpr LegMask kNewFlying{1U << 1};       // new order, sent, no answer yet
inline constexpr LegMask kWorking{1U << 2};         // at the venue, no change under way
inline constexpr LegMask kLeavingQueued{1U << 3};   // current price; its cancel / replace waits
inline constexpr LegMask kLeavingFlying{1U << 4};   // current price; its cancel / replace was sent
inline constexpr LegMask kArrivingQueued{1U << 5};  // price of a replace waiting in the host
inline constexpr LegMask kArrivingFlying{1U << 6};  // price of a replace that was sent
inline constexpr LegMask kTransitFlying{1U << 7};   // same, but another change already waits behind it

inline constexpr LegMask kQueueing = kNewQueued | kArrivingQueued;                       // not sent yet
inline constexpr LegMask kFlying = kNewFlying | kArrivingFlying | kTransitFlying;        // sent, unanswered
inline constexpr LegMask kResting = kWorking | kLeavingQueued | kLeavingFlying;          // visible in the market
inline constexpr LegMask kMayTrade = ~kQueueing;                                         // worst case
inline constexpr LegMask kCurrent = kNewQueued | kNewFlying | kResting;                  // every order once
inline constexpr LegMask kTarget =                                                       // once all is done
    kNewQueued | kNewFlying | kWorking | kArrivingQueued | kArrivingFlying;
inline constexpr LegMask kAll{0xFF};
}  // namespace leg

struct LevelQty {
    int64_t price_ticks{0};
    int64_t qty{0};
    uint32_t orders{0};  // 0: nothing matched. An order counts once per matching leg
    bool operator==(const LevelQty&) const = default;
};

struct LevelSplit {
    int64_t price_ticks{0};
    std::array<int64_t, 8> qty{};  // index = bit position in `leg`
    std::array<uint32_t, 8> orders{};
    bool operator==(const LevelSplit&) const = default;
};

struct OwnOrderView {
    uint64_t clord_id{0};
    int64_t price_ticks{0};  // current price, as the venue knows it
    int64_t leaves_qty{0};
    int64_t cum_qty{0};
    uint64_t flying_id{0};  // flying == REPLACE: successor id, limit price, new total
    int64_t flying_price_ticks{0};
    int64_t flying_total_qty{0};
    uint64_t queued_id{0};  // queued == REPLACE: same
    int64_t queued_price_ticks{0};
    int64_t queued_total_qty{0};
    uint64_t queued_deadline_ns{0};  // new_queued or queued == REPLACE
    protocol::Side side{protocol::Side::NONE};
    bool new_queued{false};  // the order itself still waits in the host
    bool acked{false};
    protocol::OrderAction flying{protocol::OrderAction::NONE};  // NONE / CANCEL / REPLACE
    protocol::OrderAction queued{protocol::OrderAction::NONE};  // NONE / CANCEL / REPLACE

    // A cancel or replace is on its way or waiting. A host that does not queue refuses another one.
    [[nodiscard]] bool changing() const noexcept {
        return flying != protocol::OrderAction::NONE || queued != protocol::OrderAction::NONE;
    }
    [[nodiscard]] bool cancel_requested() const noexcept {
        return flying == protocol::OrderAction::CANCEL || queued == protocol::OrderAction::CANCEL;
    }
    // Where the order ends up once every change went through.
    [[nodiscard]] int64_t target_price() const noexcept {
        return queued == protocol::OrderAction::REPLACE   ? queued_price_ticks
               : flying == protocol::OrderAction::REPLACE ? flying_price_ticks
                                                          : price_ticks;
    }
};

// Place in line after a replace. Venues differ: OUCH 5.0 gives every replace a new time; the
// simulator keeps the place when only the quantity goes down.
enum class ReplacePriority : uint8_t { ALWAYS_LOST = 0, KEPT_ON_REDUCE = 1 };

template <std::size_t MaxOrders = kMaxOwnOrders>
class OwnOrderBook {
public:
    static constexpr std::size_t kMaxLegs = 3 * MaxOrders;  // cells per side
    static_assert(MaxOrders > 0 && MaxOrders <= (1U << 14), "a cell has 14 bits for the order slot");

    explicit OwnOrderBook(ReplacePriority priority = ReplacePriority::ALWAYS_LOST) noexcept : priority_(priority) {
        reset();
    }

    void reset() noexcept {
        n_ = {};
        total_ = {};
        count_ = {};
        ids_ = {};
        untracked_ = 0;
        free_n_ = MaxOrders;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            free_[i] = static_cast<uint16_t>(MaxOrders - 1U - i);
        }
    }

    // ---- input ------------------------------------------------------------------------------

    // false: no slot left, the order is NOT tracked (only possible when MaxOrders is smaller than
    // the host's; ask can_add() first).
    bool on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        if (free_n_ == 0 || id == 0 || qty == 0 || find_slot(id) != kNone ||
            (side != protocol::Side::BUY && side != protocol::Side::SELL)) {
            ++untracked_;
            return false;
        }
        const uint16_t i = free_[--free_n_];
        orders_[i] = OwnOrderView{.clord_id = id, .price_ticks = px, .leaves_qty = qty, .side = side};
        id_put(id, i);
        add(i, 0, legs_of(orders_[i]), Place::BACK);
        return true;
    }

    // Returns true and fills `fill` when the report is a fill of one of our orders.
    bool on_exec_report(const exec::OuchOutboundDecoded& rpt, OwnFill* fill = nullptr) noexcept {
        switch (rpt.type) {
            case exec::OuchOutboundType::ACCEPTED: {
                const uint16_t i = known(rpt.accepted.client_order_id);
                if (i != kNone) {
                    const Legs before = legs_of(orders_[i]);
                    orders_[i].acked = true;
                    move(i, before);
                }
                return false;
            }
            case exec::OuchOutboundType::EXECUTED: {
                const uint16_t i = known(rpt.executed.client_order_id);
                if (i == kNone) {
                    return false;
                }
                OwnOrderView& o = orders_[i];
                if (fill != nullptr) {
                    *fill = OwnFill{.clord_id = o.clord_id,
                                    .price_ticks = rpt.executed.exec_price_ticks,
                                    .qty = rpt.executed.exec_qty,
                                    .side = o.side,
                                    .order_done = rpt.executed.leaves_qty == 0};
                }
                const Legs before = legs_of(o);
                o.acked = true;
                o.cum_qty += rpt.executed.exec_qty;
                o.leaves_qty = rpt.executed.leaves_qty;
                move(i, before);
                return true;
            }
            case exec::OuchOutboundType::CANCELED: {
                const uint16_t i = known(rpt.canceled.client_order_id);
                if (i != kNone) {
                    const Legs before = legs_of(orders_[i]);
                    orders_[i].leaves_qty = rpt.canceled.leaves_qty;
                    move(i, before);
                }
                return false;
            }
            case exec::OuchOutboundType::REPLACED: {
                const uint16_t i = known(rpt.replaced.orig_client_order_id);
                if (i != kNone) {
                    replaced(i, rpt.replaced);
                }
                return false;
            }
            case exec::OuchOutboundType::REJECTED:
                rejected(rpt.rejected);
                return false;
        }
        return false;
    }

    void on_order_state(const OrderStateEvent& e) noexcept {
        const uint16_t i = find_slot(e.clord_id);
        if (i == kNone) {
            // A change dropped after its order finished is normal; anything else is not.
            untracked_ += e.phase == OrderPhase::DROPPED || e.phase == OrderPhase::SUPERSEDED ? 0U : 1U;
            return;
        }
        OwnOrderView& o = orders_[i];
        const Legs before = legs_of(o);
        Place place = Place::BACK;
        switch (e.phase) {
            case OrderPhase::SENT:
                sent(o, e);
                break;
            case OrderPhase::QUEUED:
                place = e.cause == OrderCause::CORE_THROTTLED ? Place::FRONT : Place::BACK;
                queued(o, e, place == Place::FRONT);
                break;
            case OrderPhase::SUPERSEDED:
                // A waiting change is overwritten by the QUEUED event of the newer decision, which
                // follows. Only a change that came back from the core has to be cleared here.
                if (o.flying == protocol::OrderAction::REPLACE && e.op_clord_id == o.flying_id) {
                    clear_flying(o);
                }
                break;
            case OrderPhase::DROPPED:
                // A dropped NEW ends with its OuchRejected / OuchCanceled.
                if (e.action == protocol::OrderAction::REPLACE) {
                    if (o.queued == protocol::OrderAction::REPLACE && e.op_clord_id == o.queued_id) {
                        clear_queued(o);
                    } else if (o.flying == protocol::OrderAction::REPLACE && e.op_clord_id == o.flying_id) {
                        clear_flying(o);
                    }
                } else if (e.action == protocol::OrderAction::CANCEL && o.queued == protocol::OrderAction::CANCEL) {
                    clear_queued(o);
                }
                break;
        }
        move(i, before, place);
    }

    // Is there room for one more NEW, with `batched` others already in the same DecisionBatch?
    [[nodiscard]] bool can_add(std::size_t batched = 0) const noexcept { return free_n_ > batched; }

    // ---- by price level ---------------------------------------------------------------------

    [[nodiscard]] LevelQty at(protocol::Side side, int64_t px, LegMask m) const noexcept {
        LevelQty r{.price_ticks = px};
        const std::size_t s = index(side);
        const int64_t key = price_key(s, px);
        for (std::size_t p = lower(s, key * 2); p < n_[s] && cells_[s][p].price() == key; ++p) {
            take(r, cells_[s][p], m);
        }
        return r;
    }

    [[nodiscard]] LevelSplit split_at(protocol::Side side, int64_t px) const noexcept {
        LevelSplit r{.price_ticks = px};
        const std::size_t s = index(side);
        const int64_t key = price_key(s, px);
        for (std::size_t p = lower(s, key * 2); p < n_[s] && cells_[s][p].price() == key; ++p) {
            r.qty[cells_[s][p].state()] += cells_[s][p].qty();
            ++r.orders[cells_[s][p].state()];
        }
        return r;
    }

    // Best price with a matching leg, and what matches there. orders == 0: none.
    [[nodiscard]] LevelQty best(protocol::Side side, LegMask m) const noexcept {
        LevelQty r{};
        (void)top(side, m, std::span<LevelQty>(&r, 1));
        return r;
    }

    // The best out.size() prices, best first. Returns how many there are.
    std::size_t top(protocol::Side side, LegMask m, std::span<LevelQty> out) const noexcept {
        const std::size_t s = index(side);
        std::size_t n = 0;
        int64_t key = 0;
        for (std::size_t p = n_[s]; p-- > 0;) {
            const Cell& c = cells_[s][p];
            const bool next = n == 0 || c.price() != key;
            if (next && n == out.size()) {
                break;
            }
            if (!c.in(m)) {
                continue;
            }
            if (next) {
                key = c.price();
                out[n++] = LevelQty{.price_ticks = price_key(s, key)};
            }
            take(out[n - 1], c, m);
        }
        return n;
    }

    // Whole side; price_ticks = 0. Constant time.
    [[nodiscard]] LevelQty total(protocol::Side side, LegMask m) const noexcept {
        LevelQty r{};
        const std::size_t s = index(side);
        for (std::size_t b = 0; b < 8; ++b) {
            if ((static_cast<unsigned>(m) >> b & 1U) != 0) {
                r.qty += total_[s][b];
                r.orders += count_[s][b];
            }
        }
        return r;
    }

    // ---- by order ---------------------------------------------------------------------------

    // By current id. The successor of a replace is found only after OuchReplaced.
    // Pointers are valid until the next input.
    [[nodiscard]] const OwnOrderView* find(uint64_t clord_id) const noexcept {
        const uint16_t i = find_slot(clord_id);
        return i == kNone ? nullptr : &orders_[i];
    }

    // First in line at the best price with a matching leg.
    [[nodiscard]] const OwnOrderView* first(protocol::Side side, LegMask m) const noexcept {
        const OwnOrderView* r = nullptr;
        for_each_order(side, m, [&r](const OwnOrderView& o) noexcept {
            r = &o;
            return false;
        });
        return r;
    }

    // fn(const OwnOrderView&) -> bool (false = stop), best price first, first in line first. Called
    // once per matching leg: with kCurrent exactly once per order, with kResting or kTarget at most.
    template <typename Fn>
    void for_each_order(protocol::Side side, LegMask m, Fn&& fn) const noexcept {
        const std::size_t s = index(side);
        for (std::size_t end = n_[s]; end > 0;) {
            std::size_t p = end - 1U;
            while (p > 0 && cells_[s][p - 1U].price() == cells_[s][end - 1U].price()) {
                --p;
            }
            for (std::size_t q = p; q < end; ++q) {
                if (cells_[s][q].in(m) && !fn(orders_[cells_[s][q].slot()])) {
                    return;
                }
            }
            end = p;
        }
    }

    [[nodiscard]] std::size_t size() const noexcept { return MaxOrders - free_n_; }
    // Reports and events for orders the book does not know. 0 when all three callbacks are passed on.
    [[nodiscard]] uint64_t untracked_reports() const noexcept { return untracked_; }

    // Everything the queries can see, independent of slot numbers (tests).
    [[nodiscard]] uint64_t state_hash() const noexcept {
        uint64_t h = 0xCBF2'9CE4'8422'2325ULL;
        const auto mix = [&h](uint64_t v) noexcept {
            h = (h ^ v) * 0x0000'0100'0000'01B3ULL;
            h ^= h >> 29;
        };
        for (std::size_t s = 0; s < 2; ++s) {
            mix(n_[s]);
            for (std::size_t p = 0; p < n_[s]; ++p) {
                const Cell& c = cells_[s][p];
                const OwnOrderView& o = orders_[c.slot()];
                mix(static_cast<uint64_t>(c.key));
                mix(c.bits >> 16U);
                mix(o.clord_id);
                mix(static_cast<uint64_t>(o.cum_qty));
                mix(o.flying_id);
                mix(o.queued_id);
            }
        }
        return h;
    }

private:
    static constexpr uint16_t kNone = 0xFFFF;
    enum class Place : uint8_t { BACK, FRONT };  // where a leg joins the waiting part of its level

    // key = (price, better is greater) * 2 + waiting. bits = quantity 45 | state 3 | slot 14 | leg 2.
    struct Cell {
        int64_t key;
        uint64_t bits;
        [[nodiscard]] int64_t price() const noexcept { return key >> 1; }
        [[nodiscard]] unsigned state() const noexcept { return static_cast<unsigned>(bits >> 16U) & 7U; }
        [[nodiscard]] int64_t qty() const noexcept { return static_cast<int64_t>(bits >> 19U); }
        [[nodiscard]] uint16_t tag() const noexcept { return static_cast<uint16_t>(bits); }
        [[nodiscard]] uint16_t slot() const noexcept { return static_cast<uint16_t>(tag() >> 2U); }
        [[nodiscard]] bool in(LegMask m) const noexcept { return (static_cast<unsigned>(m) >> state() & 1U) != 0; }
    };
    static_assert(sizeof(Cell) == 16);
    static constexpr int64_t kMaxQty = (int64_t{1} << 45) - 1;  // decisions carry 32-bit quantities

    struct Leg {
        int64_t px{0};
        int64_t qty{0};  // 0 = no such leg
        uint8_t state{0};
        [[nodiscard]] bool waiting() const noexcept {
            return (static_cast<unsigned>(leg::kQueueing) >> state & 1U) != 0;
        }
        bool operator==(const Leg&) const = default;
    };
    // 0 = the order itself, 1 = target of the change in flight, 2 = target of the waiting change
    using Legs = std::array<Leg, 3>;

    [[nodiscard]] static constexpr uint8_t bit(LegMask one) noexcept {
        return static_cast<uint8_t>(std::countr_zero(static_cast<unsigned>(one)));
    }
    [[nodiscard]] static Legs legs_of(const OwnOrderView& o) noexcept {
        using protocol::OrderAction;
        Legs l{};
        if (o.leaves_qty <= 0) {
            return l;
        }
        const auto open = [&o](int64_t total) noexcept { return std::clamp<int64_t>(total - o.cum_qty, 0, kMaxQty); };
        l[0] = Leg{o.price_ticks, std::min(o.leaves_qty, kMaxQty),
                   o.new_queued                      ? bit(leg::kNewQueued)
                   : o.flying != OrderAction::NONE   ? bit(leg::kLeavingFlying)
                   : o.queued != OrderAction::NONE   ? bit(leg::kLeavingQueued)
                   : o.acked                         ? bit(leg::kWorking)
                                                     : bit(leg::kNewFlying)};
        if (o.flying == OrderAction::REPLACE) {
            l[1] = Leg{o.flying_price_ticks, open(o.flying_total_qty),
                       o.queued != OrderAction::NONE ? bit(leg::kTransitFlying) : bit(leg::kArrivingFlying)};
        }
        if (o.queued == OrderAction::REPLACE) {
            l[2] = Leg{o.queued_price_ticks, open(o.queued_total_qty), bit(leg::kArrivingQueued)};
        }
        return l;
    }

    // ---- events -----------------------------------------------------------------------------

    static void clear_flying(OwnOrderView& o) noexcept {
        o.flying = protocol::OrderAction::NONE;
        o.flying_id = 0;
        o.flying_price_ticks = o.flying_total_qty = 0;
    }
    static void clear_queued(OwnOrderView& o) noexcept {
        o.queued = protocol::OrderAction::NONE;
        o.queued_id = 0;
        o.queued_price_ticks = o.queued_total_qty = 0;
        o.queued_deadline_ns = 0;
    }

    static void sent(OwnOrderView& o, const OrderStateEvent& e) noexcept {
        switch (e.action) {
            case protocol::OrderAction::NEW:
                o.new_queued = false;
                o.queued_deadline_ns = 0;
                o.price_ticks = e.price_ticks;  // MARKET: on_order_submitted gave the mid
                o.leaves_qty = e.total_qty - o.cum_qty;
                break;
            case protocol::OrderAction::REPLACE:
                clear_queued(o);
                o.flying = protocol::OrderAction::REPLACE;
                o.flying_id = e.op_clord_id;
                o.flying_price_ticks = e.price_ticks;
                o.flying_total_qty = e.total_qty;
                break;
            case protocol::OrderAction::CANCEL:
                clear_queued(o);
                if (o.flying == protocol::OrderAction::REPLACE) {
                    o.queued = protocol::OrderAction::CANCEL;  // the core sends it after the replace's answer
                } else {
                    o.flying = protocol::OrderAction::CANCEL;
                }
                break;
            case protocol::OrderAction::NONE:
                break;
        }
    }

    static void queued(OwnOrderView& o, const OrderStateEvent& e, bool bounced) noexcept {
        switch (e.action) {
            case protocol::OrderAction::NEW:
                o.new_queued = true;
                o.price_ticks = e.price_ticks;
                o.leaves_qty = e.total_qty;
                o.queued_deadline_ns = e.deadline_ns;
                break;
            case protocol::OrderAction::REPLACE:
                if (bounced) {
                    clear_flying(o);
                }
                o.queued = protocol::OrderAction::REPLACE;
                o.queued_id = e.op_clord_id;
                o.queued_price_ticks = e.price_ticks;
                o.queued_total_qty = e.total_qty;
                o.queued_deadline_ns = e.deadline_ns;
                break;
            case protocol::OrderAction::CANCEL:
                clear_queued(o);
                o.queued = protocol::OrderAction::CANCEL;
                break;
            case protocol::OrderAction::NONE:
                break;
        }
    }

    void replaced(uint16_t i, const exec::OuchReplaced& r) noexcept {
        OwnOrderView& o = orders_[i];
        const Legs before = legs_of(o);
        id_erase(o.clord_id);
        o.clord_id = r.new_client_order_id;
        o.price_ticks = r.price_ticks;
        const int64_t old_leaves = o.leaves_qty;
        o.leaves_qty = r.leaves_qty;
        if (o.new_queued) {  // a waiting NEW changed in place is still waiting
            if (o.queued == protocol::OrderAction::REPLACE && o.queued_id == r.new_client_order_id) {
                clear_queued(o);  // it waited behind the NEW, which the core returned
            }
        } else {
            o.acked = true;
            if (o.flying == protocol::OrderAction::REPLACE) {
                clear_flying(o);
            }
        }
        const Legs after = legs_of(o);
        id_put(o.clord_id, i);
        const bool keeps_place = o.new_queued || (priority_ == ReplacePriority::KEPT_ON_REDUCE &&
                                                  before[0].px == after[0].px && after[0].qty <= old_leaves);
        if (keeps_place || after[0].qty == 0) {
            settle_all(i, before, after, Place::BACK);
            return;
        }
        remove(i, 0, before);
        if (before[1].qty != 0 && before[1].px == after[0].px) {
            // The replace took its place in line when it was sent: the same cell is now the order.
            const std::size_t s = index(o.side);
            cells_[s][locate(s, i, 1, before[1])] = cell_of(s, i, 0, after[0]);
            tally(s, before[1], -1);
            tally(s, after[0], 1);
        } else {
            if (before[1].qty != 0) {
                remove(i, 1, before);
            }
            add(i, 0, after, Place::BACK);
        }
        settle(i, 2, before, after, Place::BACK);
    }

    void rejected(const exec::OuchRejected& r) noexcept {
        const uint16_t i = find_slot(r.client_order_id);
        if (i == kNone) {
            return;  // a refused change of an order that finished first
        }
        OwnOrderView& o = orders_[i];
        const Legs before = legs_of(o);
        if (r.orig_msg_type == static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER)) {
            o.leaves_qty = 0;
        } else if (r.orig_msg_type == static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER)) {
            if (o.flying == protocol::OrderAction::REPLACE) {
                clear_flying(o);
            }
        } else if (o.flying == protocol::OrderAction::CANCEL) {
            clear_flying(o);
        } else if (o.queued == protocol::OrderAction::CANCEL) {
            clear_queued(o);
        }
        move(i, before);
    }

    // ---- cells ------------------------------------------------------------------------------

    [[nodiscard]] static std::size_t index(protocol::Side side) noexcept { return side == protocol::Side::BUY ? 0 : 1; }
    // Better price = greater key on both sides. Its own inverse.
    [[nodiscard]] static int64_t price_key(std::size_t s, int64_t px) noexcept { return s == 0 ? px : -px; }

    static void take(LevelQty& r, const Cell& c, LegMask m) noexcept {
        if (c.in(m)) {
            r.qty += c.qty();
            ++r.orders;
        }
    }

    // First cell with key >= k. Changes cluster near the best price: look there before bisecting.
    [[nodiscard]] std::size_t lower(std::size_t s, int64_t k) const noexcept {
        const Cell* const c = cells_[s].data();
        std::size_t hi = n_[s];
        for (std::size_t near = 0; near < 8 && hi > 0; ++near, --hi) {
            if (c[hi - 1U].key < k) {
                return hi;
            }
        }
        return static_cast<std::size_t>(
            std::lower_bound(c, c + hi, k, [](const Cell& x, int64_t key) noexcept { return x.key < key; }) - c);
    }

    [[nodiscard]] static uint16_t tag_of(uint16_t i, std::size_t k) noexcept {
        return static_cast<uint16_t>(static_cast<std::size_t>(i) << 2U | k);
    }
    [[nodiscard]] static Cell cell_of(std::size_t s, uint16_t i, std::size_t k, const Leg& l) noexcept {
        return Cell{price_key(s, l.px) * 2 + (l.waiting() ? 1 : 0),
                    static_cast<uint64_t>(l.qty) << 19U | static_cast<uint64_t>(l.state) << 16U | tag_of(i, k)};
    }
    [[nodiscard]] std::size_t locate(std::size_t s, uint16_t i, std::size_t k, const Leg& l) const noexcept {
        std::size_t p = lower(s, price_key(s, l.px) * 2 + (l.waiting() ? 1 : 0));
        while (cells_[s][p].tag() != tag_of(i, k)) {
            ++p;
        }
        return p;
    }

    void add(uint16_t i, std::size_t k, const Legs& legs, Place place) noexcept {
        const std::size_t s = index(orders_[i].side);
        const Leg& l = legs[k];
        const Cell c = cell_of(s, i, k, l);
        const std::size_t p = lower(s, place == Place::FRONT && l.waiting() ? c.key : c.key + 1);
        Cell* const d = cells_[s].data();
        for (std::size_t j = n_[s]; j > p; --j) {  // few cells near the best price: beats memmove
            d[j] = d[j - 1U];
        }
        d[p] = c;
        ++n_[s];
        tally(s, l, 1);
    }
    void remove(uint16_t i, std::size_t k, const Legs& legs) noexcept {
        const std::size_t s = index(orders_[i].side);
        const std::size_t p = locate(s, i, k, legs[k]);
        Cell* const d = cells_[s].data();
        for (std::size_t j = p + 1U; j < n_[s]; ++j) {
            d[j - 1U] = d[j];
        }
        --n_[s];
        tally(s, legs[k], -1);
    }
    void tally(std::size_t s, const Leg& l, int64_t sign) noexcept {
        total_[s][l.state] += sign * l.qty;
        count_[s][l.state] = static_cast<uint32_t>(count_[s][l.state] + sign);
    }

    // Bring the cell of leg k from `before` to `after`. A leg that keeps its price and its part of
    // the level keeps its place.
    void settle(uint16_t i, std::size_t k, const Legs& before, const Legs& after, Place place) noexcept {
        const Leg& a = before[k];
        const Leg& b = after[k];
        if (a == b) {
            return;
        }
        if (a.qty != 0 && b.qty != 0 && a.px == b.px && a.waiting() == b.waiting()) {
            const std::size_t s = index(orders_[i].side);
            cells_[s][locate(s, i, k, a)] = cell_of(s, i, k, b);
            tally(s, a, -1);
            tally(s, b, 1);
            return;
        }
        if (a.qty != 0) {
            remove(i, k, before);
        }
        if (b.qty != 0) {
            add(i, k, after, place);
        }
    }

    void settle_all(uint16_t i, const Legs& before, const Legs& after, Place place) noexcept {
        for (std::size_t k = 0; k < 3; ++k) {
            settle(i, k, before, after, place);
        }
        if (after[0].qty == 0) {  // finished: the slot is free again
            id_erase(orders_[i].clord_id);
            orders_[i] = OwnOrderView{};
            free_[free_n_++] = i;
        }
    }
    void move(uint16_t i, const Legs& before, Place place = Place::BACK) noexcept {
        settle_all(i, before, legs_of(orders_[i]), place);
    }

    // ---- id -> slot, open addressing with backward-shift deletion ----------------------------

    static constexpr std::size_t kIds = std::bit_ceil(2 * MaxOrders);
    struct IdEntry {
        uint64_t id{0};  // 0 = empty
        uint16_t slot{0};
    };
    [[nodiscard]] static std::size_t home(uint64_t id) noexcept {
        return static_cast<std::size_t>((id * 0x9E37'79B9'7F4A'7C15ULL) >> 32U) & (kIds - 1U);
    }
    [[nodiscard]] uint16_t find_slot(uint64_t id) const noexcept {
        if (id == 0) {
            return kNone;
        }
        for (std::size_t h = home(id); ids_[h].id != 0; h = (h + 1U) & (kIds - 1U)) {
            if (ids_[h].id == id) {
                return ids_[h].slot;
            }
        }
        return kNone;
    }
    [[nodiscard]] uint16_t known(uint64_t id) noexcept {
        const uint16_t i = find_slot(id);
        untracked_ += i == kNone ? 1U : 0U;
        return i;
    }
    void id_put(uint64_t id, uint16_t slot) noexcept {
        std::size_t h = home(id);
        while (ids_[h].id != 0) {
            h = (h + 1U) & (kIds - 1U);
        }
        ids_[h] = IdEntry{id, slot};
    }
    void id_erase(uint64_t id) noexcept {
        std::size_t hole = home(id);
        while (ids_[hole].id != id) {
            hole = (hole + 1U) & (kIds - 1U);
        }
        for (std::size_t j = (hole + 1U) & (kIds - 1U); ids_[j].id != 0; j = (j + 1U) & (kIds - 1U)) {
            if (((j - home(ids_[j].id)) & (kIds - 1U)) >= ((j - hole) & (kIds - 1U))) {
                ids_[hole] = ids_[j];
                hole = j;
            }
        }
        ids_[hole] = IdEntry{};
    }

    ReplacePriority priority_;
    std::size_t free_n_{0};
    uint64_t untracked_{0};
    std::array<std::size_t, 2> n_{};
    std::array<std::array<int64_t, 8>, 2> total_{};
    std::array<std::array<uint32_t, 8>, 2> count_{};
    std::array<OwnOrderView, MaxOrders> orders_{};
    std::array<uint16_t, MaxOrders> free_{};
    std::array<IdEntry, kIds> ids_{};
    std::array<std::array<Cell, kMaxLegs>, 2> cells_;
};

}  // namespace llts::strategy
