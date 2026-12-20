#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "llts/common/platform.hpp"
#include "llts/memory/mirrored_buffer.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::memory {

// Fixed-type lock-free SPSC Ring Buffer with 128-byte cache line separation,
// cached remote indices, producer_epoch metadata, and strict acquire/release ordering.
template <typename T, std::size_t Capacity>
class SpscRingBuffer {
    static_assert(is_power_of_two(Capacity), "SpscRingBuffer Capacity must be a power of two");
    static_assert(Capacity >= 2, "SpscRingBuffer Capacity must be >= 2");
    static_assert(std::is_trivially_copyable_v<T>, "SpscRingBuffer requires trivially copyable T");

public:
    static constexpr std::size_t kCapacity = Capacity;
    static constexpr std::size_t kMask = Capacity - 1;

    SpscRingBuffer() noexcept = default;
    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

    [[nodiscard]] LLTS_FORCE_INLINE bool try_push(const T& item) noexcept {
        const uint64_t w = write_idx_.load(std::memory_order_relaxed);
        if (LLTS_UNLIKELY((w - cached_read_idx_) >= Capacity)) {
            cached_read_idx_ = read_idx_.load(std::memory_order_acquire);
            if (LLTS_UNLIKELY((w - cached_read_idx_) >= Capacity)) {
                return false;
            }
        }
        slots_[w & kMask] = item;
        write_idx_.store(w + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] LLTS_FORCE_INLINE bool try_pop(T& out) noexcept {
        const uint64_t r = read_idx_.load(std::memory_order_relaxed);
        if (LLTS_UNLIKELY(r == cached_write_idx_)) {
            cached_write_idx_ = write_idx_.load(std::memory_order_acquire);
            if (LLTS_UNLIKELY(r == cached_write_idx_)) {
                return false;
            }
        }
        out = slots_[r & kMask];
        read_idx_.store(r + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }

    [[nodiscard]] std::size_t size_approx() const noexcept {
        const uint64_t w = write_idx_.load(std::memory_order_acquire);
        const uint64_t r = read_idx_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(w - r);
    }

    [[nodiscard]] bool empty_approx() const noexcept { return size_approx() == 0; }

    [[nodiscard]] uint64_t producer_epoch() const noexcept {
        return producer_epoch_.load(std::memory_order_acquire);
    }

    uint64_t bump_producer_epoch() noexcept {
        return producer_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
    }

    [[nodiscard]] static constexpr uint64_t schema_hash() noexcept {
        return protocol::kSchemaHash;
    }

private:
    alignas(kCacheLineSize) std::atomic<uint64_t> write_idx_{0};
    uint64_t cached_read_idx_{0};
    std::atomic<uint64_t> producer_epoch_{1};

    alignas(kCacheLineSize) std::atomic<uint64_t> read_idx_{0};
    uint64_t cached_write_idx_{0};

    alignas(kCacheLineSize) std::array<T, Capacity> slots_{};
};

// Variable-slot (1..4 x 64B blocks) lock-free SPSC Ring for canonical events.
// When backed by MirroredRingBuffer (Magic Ring), multi-slot frames such as
// MarketBook5Snapshot (256B = 4 slots) wrap across the end of the ring with
// zero-copy contiguous pointer access. In non-mirrored fallback mode, a
// PaddingEvent is automatically emitted to wrap cleanly without tearing.
class SpanningSpscRing {
public:
    static constexpr std::size_t kBlockSize = protocol::kBlockSize;
    static constexpr std::size_t kMaxSpanSlots = protocol::kMaxSpanSlots;

    // slot_capacity must be a power of two (e.g. 256 slots = 16KB = 1 Apple Silicon page).
    explicit SpanningSpscRing(std::size_t slot_capacity = 1024,
                              bool prefer_mirrored = true) noexcept {
        (void)init(slot_capacity, prefer_mirrored);
    }

    SpanningSpscRing(const SpanningSpscRing&) = delete;
    SpanningSpscRing& operator=(const SpanningSpscRing&) = delete;

    [[nodiscard]] bool init(std::size_t slot_capacity, bool prefer_mirrored = true) noexcept {
        if (!is_power_of_two(slot_capacity) || slot_capacity < 8) {
            return false;
        }
        const std::size_t byte_size = slot_capacity * kBlockSize;
        if (!storage_.init(byte_size, prefer_mirrored)) {
            return false;
        }
        slot_capacity_ = slot_capacity;
        slot_mask_ = slot_capacity - 1;
        write_slot_.store(0, std::memory_order_relaxed);
        cached_read_slot_ = 0;
        read_slot_.store(0, std::memory_order_relaxed);
        cached_write_slot_ = 0;
        producer_epoch_.store(1, std::memory_order_relaxed);
        return true;
    }

    [[nodiscard]] bool valid() const noexcept { return storage_.valid(); }
    [[nodiscard]] bool is_mirrored() const noexcept { return storage_.is_mirrored(); }
    [[nodiscard]] std::size_t slot_capacity() const noexcept { return slot_capacity_; }
    [[nodiscard]] std::size_t byte_capacity() const noexcept { return storage_.byte_size(); }
    [[nodiscard]] uint64_t schema_hash() const noexcept { return schema_hash_; }

    [[nodiscard]] uint64_t producer_epoch() const noexcept {
        return producer_epoch_.load(std::memory_order_acquire);
    }

    uint64_t bump_producer_epoch() noexcept {
        return producer_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
    }

    // Zero-copy claim of `slot_count` contiguous 64B blocks.
    // Must be followed by commit(slot_count) if non-null.
    [[nodiscard]] void* try_claim_raw(uint8_t slot_count) noexcept {
        if (LLTS_UNLIKELY(slot_count == 0 || slot_count > kMaxSpanSlots)) {
            return nullptr;
        }
        uint64_t w = write_slot_.load(std::memory_order_relaxed);
        const std::size_t idx = static_cast<std::size_t>(w & slot_mask_);
        const std::size_t tail_room = slot_capacity_ - idx;

        std::size_t padding_slots = 0;
        if (!storage_.is_mirrored() && tail_room < slot_count) {
            padding_slots = tail_room;
        }

        const uint64_t needed = static_cast<uint64_t>(padding_slots + slot_count);
        if (LLTS_UNLIKELY((w - cached_read_slot_) + needed > slot_capacity_)) {
            cached_read_slot_ = read_slot_.load(std::memory_order_acquire);
            if (LLTS_UNLIKELY((w - cached_read_slot_) + needed > slot_capacity_)) {
                return nullptr;
            }
        }

        if (LLTS_UNLIKELY(padding_slots > 0)) {
            auto* pad = reinterpret_cast<protocol::PaddingEvent*>(
                storage_.data() + idx * kBlockSize);
            pad->header = protocol::EventHeader{
                .seq = 0,
                .ts_ns = 0,
                .type = static_cast<uint16_t>(protocol::EventType::PADDING),
                .flags = protocol::FLAG_PADDING,
                .src_id = 0,
                .schema_ver = protocol::kSchemaVersion,
                .slot_count = static_cast<uint8_t>(padding_slots),
            };
            w += padding_slots;
            // Advance staged write index before returning wrapped pointer at slot 0.
            staged_write_slot_ = w;
            return storage_.data();
        }

        staged_write_slot_ = w;
        return storage_.data() + idx * kBlockSize;
    }

    void commit_raw(uint8_t slot_count) noexcept {
        write_slot_.store(staged_write_slot_ + slot_count, std::memory_order_release);
    }

    template <typename EventT>
    [[nodiscard]] EventT* try_claim() noexcept {
        static_assert(std::is_trivially_copyable_v<EventT>);
        static_assert(sizeof(EventT) == kBlockSize * EventT::kSlotCount);
        return static_cast<EventT*>(try_claim_raw(EventT::kSlotCount));
    }

    template <typename EventT>
    void commit() noexcept {
        commit_raw(EventT::kSlotCount);
    }

    template <typename EventT>
    [[nodiscard]] bool try_push(const EventT& evt) noexcept {
        static_assert(std::is_trivially_copyable_v<EventT>);
        static_assert(sizeof(EventT) == kBlockSize * EventT::kSlotCount);
        void* dst = try_claim_raw(EventT::kSlotCount);
        if (LLTS_UNLIKELY(dst == nullptr)) {
            return false;
        }
        std::memcpy(dst, &evt, sizeof(EventT));
        commit_raw(EventT::kSlotCount);
        return true;
    }

    // Zero-copy peek at the next canonical event header (skipping any fallback padding).
    // Returned pointer is valid for `hdr->slot_count * kBlockSize` contiguous bytes
    // until consume() is called.
    [[nodiscard]] const protocol::EventHeader* peek() noexcept {
        uint64_t r = read_slot_.load(std::memory_order_relaxed);
        while (true) {
            if (r == cached_write_slot_) {
                cached_write_slot_ = write_slot_.load(std::memory_order_acquire);
                if (r == cached_write_slot_) {
                    return nullptr;
                }
            }
            const std::size_t idx = static_cast<std::size_t>(r & slot_mask_);
            const auto* hdr = reinterpret_cast<const protocol::EventHeader*>(
                storage_.data() + idx * kBlockSize);
            if (LLTS_UNLIKELY(hdr->type == static_cast<uint16_t>(protocol::EventType::PADDING))) {
                r += hdr->slot_count;
                read_slot_.store(r, std::memory_order_release);
                continue;
            }
            return hdr;
        }
    }

    void consume(uint8_t slot_count) noexcept {
        const uint64_t r = read_slot_.load(std::memory_order_relaxed);
        read_slot_.store(r + slot_count, std::memory_order_release);
    }

    // Convenience copy-out pop for generic callers.
    [[nodiscard]] bool try_pop_copy(void* dst, std::size_t max_bytes,
                                    std::size_t& out_bytes) noexcept {
        const auto* hdr = peek();
        if (hdr == nullptr) {
            return false;
        }
        const std::size_t bytes = static_cast<std::size_t>(hdr->slot_count) * kBlockSize;
        if (LLTS_UNLIKELY(bytes > max_bytes)) {
            return false;
        }
        std::memcpy(dst, hdr, bytes);
        out_bytes = bytes;
        consume(hdr->slot_count);
        return true;
    }

    [[nodiscard]] std::size_t used_slots_approx() const noexcept {
        const uint64_t w = write_slot_.load(std::memory_order_acquire);
        const uint64_t r = read_slot_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(w - r);
    }

private:
    MirroredRingBuffer storage_{};
    std::size_t slot_capacity_{0};
    std::size_t slot_mask_{0};
    uint64_t schema_hash_{protocol::kSchemaHash};

    alignas(kCacheLineSize) std::atomic<uint64_t> write_slot_{0};
    uint64_t cached_read_slot_{0};
    uint64_t staged_write_slot_{0};
    std::atomic<uint64_t> producer_epoch_{1};

    alignas(kCacheLineSize) std::atomic<uint64_t> read_slot_{0};
    uint64_t cached_write_slot_{0};
};

}  // namespace llts::memory
