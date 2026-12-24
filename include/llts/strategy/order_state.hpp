#pragma once

// Optional strategy callback about the strategy's own actions: what the host did with a decision.
// on_order_submitted covers only NEW orders and gives a MARKET order's mid, not its limit; nothing
// else tells a strategy that a REPLACE or CANCEL left, or which price and total a REPLACE carries.

#include <concepts>
#include <cstddef>
#include <cstdint>

#include "llts/exec/ouch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::strategy {

// Orders one strategy can have open: the slots of its StrategyHost and of its OwnOrderBook.
inline constexpr std::size_t kMaxOwnOrders = 256;

// What the host did with an action. The host sends everything at once today and emits only SENT;
// the other phases are for actions it holds back, and OwnOrderBook already understands them.
enum class OrderPhase : uint8_t {
    SENT = 1,        // handed to the core (intent ring). The core may still refuse it: OuchRejected
    QUEUED = 2,      // waiting in the host; also: refused by the core for its rate, waiting again
    SUPERSEDED = 3,  // will not be sent: a newer decision for the same order took its place
    DROPPED = 4,     // will not be sent: expired or purged
};

enum class OrderCause : uint8_t {
    NONE = 0,
    CORE_THROTTLED = 1,  // QUEUED: was SENT, the core refused it for its rate (keeps its turn)
};

struct OrderStateEvent {
    uint64_t ts_ns{0};        // the event the decision was made on
    uint64_t clord_id{0};     // the order, by its current id
    uint64_t op_clord_id{0};  // id of this action: NEW = clord_id, REPLACE = successor id, CANCEL = 0
    int64_t price_ticks{0};   // NEW / REPLACE: the limit price in the intent (MARKET: the protected limit)
    int64_t total_qty{0};     // NEW / REPLACE: total quantity, executed part included
    uint64_t deadline_ns{0};  // QUEUED: dropped if still waiting then; 0 = never (CANCEL)
    protocol::OrderAction action{protocol::OrderAction::NONE};
    OrderPhase phase{OrderPhase::SENT};
    OrderCause cause{OrderCause::NONE};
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
