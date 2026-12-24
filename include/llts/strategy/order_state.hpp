#pragma once

// Optional strategy callback about the strategy's own actions: what the host did with a decision.
// on_order_submitted covers only NEW orders and gives a MARKET order's mid, not its limit; nothing
// else tells a strategy that a REPLACE or CANCEL left, or which price and total a REPLACE carries.

#include <concepts>
#include <cstdint>

#include "llts/exec/ouch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::strategy {

enum class OrderPhase : uint8_t {
    SENT = 1,  // handed to the core (intent ring). The core may still refuse it: OuchRejected
};

struct OrderStateEvent {
    uint64_t ts_ns{0};        // the event the decision was made on
    uint64_t clord_id{0};     // the order, by its current id
    uint64_t op_clord_id{0};  // id of this action: NEW = clord_id, REPLACE = successor id, CANCEL = 0
    int64_t price_ticks{0};   // NEW / REPLACE: the limit price in the intent (MARKET: the protected limit)
    int64_t total_qty{0};     // NEW / REPLACE: total quantity, executed part included
    protocol::OrderAction action{protocol::OrderAction::NONE};
    OrderPhase phase{OrderPhase::SENT};
    protocol::Side side{protocol::Side::NONE};
    exec::OuchTif tif{exec::OuchTif::DAY};
};

// A strategy that defines
//     void on_order_state(const OrderStateEvent& e) noexcept;
// gets one event per NEW / REPLACE / CANCEL its host sends; for a NEW right after
// on_order_submitted. Refused decisions (on_decision_rejected) and cancels the core makes on its
// own produce none. Strategies that do not define it pay nothing.
//
// A wrapper that forwards callbacks to an inner strategy must forward this one too, and only when
// the inner strategy has it (`requires HasOrderStateHook<Inner>`).
template <typename S>
concept HasOrderStateHook = requires(S& s, const OrderStateEvent& e) {
    { s.on_order_state(e) } noexcept -> std::same_as<void>;
};

}  // namespace llts::strategy
