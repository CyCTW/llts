#pragma once

// Actions a StrategyHost holds back because they cannot be sent yet: a replace while another change
// of the same order is in flight, or anything while the intent ring is full.
//
// Opt-in per strategy: define `QueueConfig queue_config() const noexcept` (and on_order_state, which
// tells the strategy what is waiting). Without it the queue is not compiled into the host and a
// decision that cannot be sent is refused with THROTTLED, as before.
//
//   * At most one waiting action per order; the newest decision wins. It keeps its place in line.
//   * Lines go out in this order: cancels, replaces, new orders; first in, first out in each.
//   * NEW and REPLACE wait at most ttl_ns. A cancel never expires and is never dropped.
//   * Nothing waiting reserves exposure: the core checks an order when it is sent.
//   * When trading stops, the core changes or a venue session drops, waiting NEW / REPLACE are
//     dropped and the strategy decides again.
//
// Fixed size, no allocation: one record per order slot, lines linked by slot index.

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "llts/exec/ouch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/strategy/order_state.hpp"

namespace llts::strategy {

struct QueueConfig {
    bool enabled{false};
    uint64_t ttl_ns{10'000'000};  // longest wait of a NEW / REPLACE since its last decision; 1 ns .. 1 s
    uint16_t max_queued_new{16};  // more waiting NEW orders are refused with THROTTLED
    int64_t max_drift_ticks{0};   // drop when the mid moved further than this since the decision; 0 = off
};
inline constexpr uint64_t kMaxQueueTtlNs = 1'000'000'000;

template <typename S>
concept HasQueueConfig = requires(const S& s) {
    { s.queue_config() } noexcept -> std::same_as<QueueConfig>;
};

struct WaitingAction {
    uint64_t op_id{0};  // client order id it will be sent with (0 for a CANCEL)
    int64_t price_ticks{0};
    uint64_t deadline_ns{0};  // 0 = never
    int64_t mid_x2{0};        // book when decided; 0 = one-sided
    uint32_t qty{0};          // total quantity, executed part included
    protocol::OrderAction action{protocol::OrderAction::NONE};
    OrderCause cause{OrderCause::NONE};
    exec::OuchTif tif{exec::OuchTif::DAY};
    exec::OuchOrderType type{exec::OuchOrderType::LIMIT};
};

template <std::size_t N>
class OrderQueue {
    static_assert(N < 0xFFFF);

public:
    static constexpr uint16_t kNone = 0xFFFF;
    static constexpr uint64_t kNever = std::numeric_limits<uint64_t>::max();
    enum Line : uint8_t { CANCELS = 0, REPLACES = 1, NEWS = 2, NOT_IN_LINE = 3 };

    explicit OrderQueue(const QueueConfig& cfg) noexcept : cfg_(cfg) {
        cfg_.ttl_ns = std::clamp<uint64_t>(cfg.ttl_ns, 1, kMaxQueueTtlNs);
    }

    [[nodiscard]] const QueueConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] const WaitingAction& at(std::size_t i) const noexcept { return slots_[i].w; }
    [[nodiscard]] std::size_t waiting() const noexcept { return waiting_; }
    [[nodiscard]] std::size_t in_line(Line l) const noexcept { return lines_[l].n; }
    [[nodiscard]] uint16_t front(Line l) const noexcept { return lines_[l].head; }

    // Set or overwrite what order i waits with. Same kind of action: the place in line is kept.
    void put(std::size_t i, const WaitingAction& w) noexcept {
        Slot& s = slots_[i];
        if (s.w.action != w.action) {
            clear(i);
            ++waiting_;
        }
        s.w = w;
        if (w.deadline_ns != 0) {
            next_deadline_ = std::min(next_deadline_, w.deadline_ns);
        }
    }
    // Ready to go: join the end of its line.
    void line_up(std::size_t i) noexcept {
        Slot& s = slots_[i];
        if (s.line != NOT_IN_LINE) {
            return;
        }
        s.line = s.w.action == protocol::OrderAction::CANCEL    ? CANCELS
                 : s.w.action == protocol::OrderAction::REPLACE ? REPLACES
                                                                : NEWS;
        Ends& e = lines_[s.line];
        s.prev = e.tail;
        s.next = kNone;
        (e.tail == kNone ? e.head : slots_[e.tail].next) = static_cast<uint16_t>(i);
        e.tail = static_cast<uint16_t>(i);
        ++e.n;
    }
    void clear(std::size_t i) noexcept {
        Slot& s = slots_[i];
        if (s.w.action == protocol::OrderAction::NONE) {
            return;
        }
        if (s.line != NOT_IN_LINE) {
            Ends& e = lines_[s.line];
            (s.prev == kNone ? e.head : slots_[s.prev].next) = s.next;
            (s.next == kNone ? e.tail : slots_[s.next].prev) = s.prev;
            --e.n;
            s.line = NOT_IN_LINE;
        }
        s.w = WaitingAction{};
        if (--waiting_ == 0) {
            next_deadline_ = kNever;
        }
        ring_full = ring_full && anyone_in_line();
    }

    // Per order, whether or not something waits: executed quantity, and whether the core holds a
    // cancel that it sends once the replace in flight is answered.
    [[nodiscard]] int64_t& filled(std::size_t i) noexcept { return slots_[i].filled; }
    [[nodiscard]] bool& cancel_held(std::size_t i) noexcept { return slots_[i].cancel_held; }
    void forget(std::size_t i) noexcept {  // the order is gone
        clear(i);
        slots_[i].filled = 0;
        slots_[i].cancel_held = false;
    }

    // Earliest time poll() has something to do: 0 = now, kNever = nothing waits.
    [[nodiscard]] uint64_t wake_ns() const noexcept {
        return anyone_in_line() ? 0 : next_deadline_;
    }
    [[nodiscard]] bool anyone_in_line() const noexcept {
        return lines_[CANCELS].n + lines_[REPLACES].n + lines_[NEWS].n != 0;
    }
    [[nodiscard]] bool deadline_passed(uint64_t now) const noexcept { return now >= next_deadline_; }
    void rescan_deadlines() noexcept {
        next_deadline_ = kNever;
        for (std::size_t i = 0; waiting_ != 0 && i < N; ++i) {
            if (slots_[i].w.deadline_ns != 0) {
                next_deadline_ = std::min(next_deadline_, slots_[i].w.deadline_ns);
            }
        }
    }

    // The intent ring refused an action that is now in line: nobody may pass it until poll() has
    // tried again. Never set while the lines are empty.
    bool ring_full{false};

private:
    struct Slot {
        WaitingAction w{};
        int64_t filled{0};
        bool cancel_held{false};
        uint16_t prev{kNone};
        uint16_t next{kNone};
        Line line{NOT_IN_LINE};
    };
    struct Ends {
        uint16_t head{kNone};
        uint16_t tail{kNone};
        uint16_t n{0};
    };

    QueueConfig cfg_{};
    std::array<Ends, 3> lines_{};
    std::size_t waiting_{0};
    uint64_t next_deadline_{kNever};
    std::array<Slot, N> slots_{};
};

}  // namespace llts::strategy
