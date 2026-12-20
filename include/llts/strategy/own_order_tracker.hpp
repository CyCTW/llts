#pragma once

// Strategy-side view of the strategy's own working orders.
//
// Every StrategyConcept implementation needs the same bookkeeping: which client order ids are
// still working, on which side, at which price and with how many shares left; which id a REPLACE
// moved the order to; and whether a cancel / replace is still in flight (the OMS allows only one
// change per order at a time and silently defers a second one with THROTTLED). OUCH EXECUTED and
// CANCELED reports carry no side, so a strategy cannot even attribute a fill without this table.
//
// OwnOrderTracker keeps that table in a fixed array (zero allocation, noexcept) and is driven by
// the same three strategy callbacks the TradingPipeline already makes:
//
//   on_order_submitted(side, id, px, qty)        -> add()
//   on_exec_report(rpt)                          -> on_exec_report()  (returns the fill, if any)
//   on_decision_rejected(decision, reason)       -> on_local_reject(decision.orig_clord_id) (optional)
//
// It is a helper, not a policy: strategies decide what to do with the state.

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/exec/ouch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::strategy {

struct OwnOrder {
    uint64_t clord_id{0};
    int64_t price_ticks{0};
    int64_t leaves_qty{0};
    protocol::Side side{protocol::Side::NONE};
    bool change_in_flight{false};  // a CANCEL or REPLACE for this id has been sent, no answer yet
    bool live{false};
};

// One own fill decoded from an EXECUTED report, with the side resolved by the tracker.
struct OwnFill {
    uint64_t clord_id{0};
    int64_t price_ticks{0};
    int64_t qty{0};
    protocol::Side side{protocol::Side::NONE};
    bool order_done{false};  // leaves == 0 after this fill
};

template <std::size_t Capacity = 16>
class OwnOrderTracker {
public:
    void reset() noexcept {
        orders_ = {};
        live_count_ = 0;
        untracked_reports_ = 0;
    }

    // NEW order accepted by the local OMS and written to the transport.
    void add(protocol::Side side, uint64_t clord_id, int64_t price_ticks, int64_t qty) noexcept {
        OwnOrder* o = find_mut(clord_id);
        if (o == nullptr) {
            o = free_slot();
            if (o == nullptr) {
                ++untracked_reports_;
                return;
            }
            ++live_count_;
        }
        *o = OwnOrder{.clord_id = clord_id,
                      .price_ticks = price_ticks,
                      .leaves_qty = qty,
                      .side = side,
                      .change_in_flight = false,
                      .live = true};
    }

    // Mark a change (cancel / replace) as sent for `clord_id`.
    void mark_change_sent(uint64_t clord_id) noexcept {
        if (OwnOrder* o = find_mut(clord_id)) {
            o->change_in_flight = true;
        }
    }

    // Feed every exec report. Returns true and fills `fill` when the report is a fill on one of
    // our tracked orders.
    bool on_exec_report(const exec::OuchOutboundDecoded& rpt, OwnFill* fill = nullptr) noexcept {
        switch (rpt.type) {
            case exec::OuchOutboundType::ACCEPTED:
                return false;
            case exec::OuchOutboundType::EXECUTED: {
                OwnOrder* o = find_mut(rpt.executed.client_order_id);
                if (o == nullptr) {
                    ++untracked_reports_;
                    return false;
                }
                const OwnFill f{.clord_id = o->clord_id,
                                .price_ticks = rpt.executed.exec_price_ticks,
                                .qty = static_cast<int64_t>(rpt.executed.exec_qty),
                                .side = o->side,
                                .order_done = rpt.executed.leaves_qty == 0};
                o->leaves_qty = static_cast<int64_t>(rpt.executed.leaves_qty);
                if (o->leaves_qty == 0) {
                    retire(*o);
                }
                if (fill != nullptr) {
                    *fill = f;
                }
                return true;
            }
            case exec::OuchOutboundType::CANCELED: {
                OwnOrder* o = find_mut(rpt.canceled.client_order_id);
                if (o == nullptr) {
                    ++untracked_reports_;
                    return false;
                }
                o->leaves_qty = static_cast<int64_t>(rpt.canceled.leaves_qty);
                o->change_in_flight = false;
                if (o->leaves_qty == 0) {
                    retire(*o);
                }
                return false;
            }
            case exec::OuchOutboundType::REPLACED: {
                OwnOrder* o = find_mut(rpt.replaced.orig_client_order_id);
                if (o == nullptr) {
                    ++untracked_reports_;
                    return false;
                }
                o->clord_id = rpt.replaced.new_client_order_id;
                o->price_ticks = rpt.replaced.price_ticks;
                o->leaves_qty = static_cast<int64_t>(rpt.replaced.leaves_qty);
                o->change_in_flight = false;
                if (o->leaves_qty == 0) {
                    retire(*o);
                }
                return false;
            }
            case exec::OuchOutboundType::REJECTED: {
                OwnOrder* o = find_mut(rpt.rejected.client_order_id);
                if (o == nullptr) {
                    return false;  // e.g. a rejected change for an id that already finished
                }
                if (rpt.rejected.orig_msg_type == static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER)) {
                    retire(*o);
                } else {
                    o->change_in_flight = false;  // change refused: the order is still working
                }
                return false;
            }
        }
        return false;
    }

    // Optional pipeline hook: a decision the strategy emitted was refused locally (risk / OMS) or
    // deferred (THROTTLED). Clears the in-flight mark so the strategy may retry later.
    void on_local_reject(uint64_t orig_clord_id) noexcept {
        if (OwnOrder* o = find_mut(orig_clord_id)) {
            o->change_in_flight = false;
        }
    }

    [[nodiscard]] const OwnOrder* find(uint64_t clord_id) const noexcept {
        for (const auto& o : orders_) {
            if (o.live && o.clord_id == clord_id) {
                return &o;
            }
        }
        return nullptr;
    }

    // The (first) working order on `side`, or nullptr.
    [[nodiscard]] const OwnOrder* working(protocol::Side side) const noexcept {
        for (const auto& o : orders_) {
            if (o.live && o.side == side) {
                return &o;
            }
        }
        return nullptr;
    }

    [[nodiscard]] int64_t working_qty(protocol::Side side) const noexcept {
        int64_t q = 0;
        for (const auto& o : orders_) {
            if (o.live && o.side == side) {
                q += o.leaves_qty;
            }
        }
        return q;
    }

    template <typename Fn>
    void for_each_live(Fn&& fn) const noexcept {
        for (const auto& o : orders_) {
            if (o.live) {
                fn(o);
            }
        }
    }

    [[nodiscard]] std::size_t live_count() const noexcept { return live_count_; }
    [[nodiscard]] uint64_t untracked_reports() const noexcept { return untracked_reports_; }

private:
    OwnOrder* find_mut(uint64_t clord_id) noexcept {
        for (auto& o : orders_) {
            if (o.live && o.clord_id == clord_id) {
                return &o;
            }
        }
        return nullptr;
    }
    OwnOrder* free_slot() noexcept {
        for (auto& o : orders_) {
            if (!o.live) {
                return &o;
            }
        }
        return nullptr;
    }
    void retire(OwnOrder& o) noexcept {
        o = OwnOrder{};
        --live_count_;
    }

    std::array<OwnOrder, Capacity> orders_{};
    std::size_t live_count_{0};
    uint64_t untracked_reports_{0};
};

}  // namespace llts::strategy
