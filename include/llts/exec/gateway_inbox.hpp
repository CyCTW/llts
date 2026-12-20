#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <type_traits>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::exec {

// One inbox per connection. A framework keeps Callback BY VALUE, never an adapter,
// session, OMS, or a pointer to a gateway worker. A stale handle can only see its old,
// sealed inbox. Only the owner peeks/consumes, calls the adapter and emits reports.
enum class GatewayState : uint8_t { OPEN, DISCONNECTED, QUEUE_OVERFLOW, INVALID_FRAME, CLOSED };
enum class GatewayPost : uint8_t { ACCEPTED, FULL, INVALID, STOPPED };

struct GatewayFrame {
    static constexpr std::size_t kMaxBytes = 2048;
    std::size_t size{};
    std::array<uint8_t, kMaxBytes> bytes{};
};

// Bounded MPSC. Reservations and the terminal reason share one atomic so sealing
// cannot overtake a successful admission. Even a preempted producer owns a place
// in FIFO order. The owner never skips an unpublished slot. No callback waits for
// the owner (which might itself be inside the framework's synchronous send).
template <typename Message = protocol::ExecutionReport, std::size_t Capacity = 256>
class GatewayInbox {
    static_assert(is_power_of_two(Capacity) && Capacity >= 2);
    static_assert(std::is_trivially_copyable_v<Message>);
    static constexpr unsigned kStateShift = 56;
    static constexpr uint64_t kTicketMask = (1ULL << kStateShift) - 1;
    static constexpr uint64_t kMask = Capacity - 1;

    struct Slot {
        std::atomic<bool> ready{false};
        Message value{};
    };

    static GatewayState reason(uint64_t word) noexcept { return static_cast<GatewayState>(word >> kStateShift); }

    struct Queue {
        alignas(kCacheLineSize) std::atomic<uint64_t> tail{0};
        alignas(kCacheLineSize) std::atomic<uint64_t> head{0};
        alignas(kCacheLineSize) std::array<Slot, Capacity> slots{};

        bool seal(GatewayState why) noexcept {
            uint64_t t = tail.load(std::memory_order_relaxed);
            while (reason(t) == GatewayState::OPEN) {
                if (tail.compare_exchange_weak(t, t | (static_cast<uint64_t>(why) << kStateShift),
                                               std::memory_order_release, std::memory_order_relaxed)) {
                    return true;
                }
            }
            return false;
        }

        template <typename Write>
        GatewayPost post(bool retryable, Write write) noexcept {
            uint64_t t = tail.load(std::memory_order_relaxed);
            while (reason(t) == GatewayState::OPEN) {
                const uint64_t h = head.load(std::memory_order_acquire);
                if (((t - h) & kTicketMask) >= Capacity) {
                    if (retryable) {
                        return GatewayPost::FULL;
                    }
                    // Fence at this exact ticket. If another producer advanced
                    // tail, recheck capacity against the new ticket first.
                    if (tail.compare_exchange_weak(t, t | (static_cast<uint64_t>(GatewayState::QUEUE_OVERFLOW) << kStateShift),
                                                   std::memory_order_release, std::memory_order_relaxed)) {
                        return GatewayPost::FULL;
                    }
                } else if (tail.compare_exchange_weak(t, (t + 1) & kTicketMask, std::memory_order_relaxed)) {
                    Slot& s = slots[t & kMask];
                    write(s.value);
                    s.ready.store(true, std::memory_order_release);
                    return GatewayPost::ACCEPTED;
                }
            }
            return GatewayPost::STOPPED;
        }
    };

public:
    class Callback {
    public:
        // For SDKs delivering already-decoded, self-contained values.
        [[nodiscard]] GatewayPost on_report(const Message& report) const noexcept
            requires (!std::is_same_v<Message, GatewayFrame>)
        {
            return queue_->post(false, [&](Message& dst) { dst = report; });
        }

        // Ordinary callbacks cannot replay a lost chunk. Full/invalid input
        // seals this connection to prevent applying a suffix across a gap.
        [[nodiscard]] GatewayPost on_bytes(const uint8_t* data, std::size_t len) const noexcept
            requires std::is_same_v<Message, GatewayFrame>
        {
            return copy_bytes(data, len, false);
        }

        // Only for a source retaining the same record for retry (e.g. SHM).
        [[nodiscard]] GatewayPost try_bytes(const uint8_t* data, std::size_t len) const noexcept
            requires std::is_same_v<Message, GatewayFrame>
        {
            return copy_bytes(data, len, true);
        }

        void on_disconnect() const noexcept { queue_->seal(GatewayState::DISCONNECTED); }

    private:
        friend class GatewayInbox;
        explicit Callback(const std::shared_ptr<Queue>& q) noexcept : queue_(q) {}

        GatewayPost copy_bytes(const uint8_t* data, std::size_t len, bool retryable) const noexcept {
            if (data == nullptr || len == 0 || len > GatewayFrame::kMaxBytes) {
                return queue_->seal(GatewayState::INVALID_FRAME) ? GatewayPost::INVALID : GatewayPost::STOPPED;
            }
            return queue_->post(retryable, [&](GatewayFrame& dst) {
                dst.size = len;
                std::memcpy(dst.bytes.data(), data, len);
            });
        }
        std::shared_ptr<Queue> queue_;
    };

    GatewayInbox() = default;
    ~GatewayInbox() { close(); }
    GatewayInbox(const GatewayInbox&) = delete;
    GatewayInbox& operator=(const GatewayInbox&) = delete;

    [[nodiscard]] Callback callback() const noexcept { return Callback(queue_); }
    [[nodiscard]] GatewayState state() const noexcept { return reason(queue_->tail.load(std::memory_order_acquire)); }
    void close() noexcept { queue_->seal(GatewayState::CLOSED); }

    // Owner only. Borrow lasts until consume(). A null front can also mean a
    // callback is still copying. Use drained() after sealing, not front()==nullptr.
    [[nodiscard]] const Message* front() const noexcept {
        const Slot& s = queue_->slots[queue_->head.load(std::memory_order_relaxed) & kMask];
        return s.ready.load(std::memory_order_acquire) ? &s.value : nullptr;
    }
    void consume() noexcept {
        const uint64_t h = queue_->head.load(std::memory_order_relaxed);
        queue_->slots[h & kMask].ready.store(false, std::memory_order_relaxed);
        queue_->head.store((h + 1) & kTicketMask, std::memory_order_release);
    }
    [[nodiscard]] bool drained() const noexcept {
        const uint64_t t = queue_->tail.load(std::memory_order_acquire);
        return reason(t) != GatewayState::OPEN && queue_->head.load(std::memory_order_relaxed) == (t & kTicketMask);
    }

private:
    std::shared_ptr<Queue> queue_{std::make_shared<Queue>()};
};

}  // namespace llts::exec
