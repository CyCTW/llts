#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <utility>

namespace llts::memory {

// Fixed-capacity pre-allocated slab object pool with generation-tagged handles
// (prevents ABA bugs and detects stale/dangling dereferences without raw pointers).
template <typename T, std::size_t Capacity>
class SlabObjectPool {
    static_assert(Capacity > 0 && Capacity <= std::numeric_limits<uint32_t>::max() - 1,
                  "SlabObjectPool Capacity out of uint32_t range");

public:
    static constexpr uint32_t kInvalidIndex = std::numeric_limits<uint32_t>::max();

    struct Handle {
        uint32_t index{kInvalidIndex};
        uint32_t generation{0};

        [[nodiscard]] constexpr bool is_null() const noexcept {
            return generation == 0 || index == kInvalidIndex;
        }

        [[nodiscard]] constexpr uint64_t raw() const noexcept {
            return (static_cast<uint64_t>(generation) << 32) | static_cast<uint64_t>(index);
        }

        [[nodiscard]] static constexpr Handle from_raw(uint64_t v) noexcept {
            return Handle{
                .index = static_cast<uint32_t>(v & 0xFFFFFFFFULL),
                .generation = static_cast<uint32_t>(v >> 32),
            };
        }

        [[nodiscard]] constexpr bool operator==(const Handle&) const noexcept = default;
    };

    SlabObjectPool() noexcept {
        for (uint32_t i = 0; i < Capacity; ++i) {
            slots_[i].generation = 1;
            slots_[i].occupied = false;
            slots_[i].next_free = (i + 1 < Capacity) ? (i + 1) : kInvalidIndex;
        }
        free_head_ = 0;
        live_count_ = 0;
    }

    ~SlabObjectPool() noexcept {
        clear();
    }

    SlabObjectPool(const SlabObjectPool&) = delete;
    SlabObjectPool& operator=(const SlabObjectPool&) = delete;

    template <typename... Args>
    [[nodiscard]] Handle allocate(Args&&... args) noexcept {
        if (free_head_ == kInvalidIndex) {
            return Handle{};
        }
        const uint32_t idx = free_head_;
        Slot& slot = slots_[idx];
        free_head_ = slot.next_free;
        slot.next_free = kInvalidIndex;
        slot.occupied = true;
        std::construct_at(slot.ptr(), std::forward<Args>(args)...);
        ++live_count_;
        return Handle{.index = idx, .generation = slot.generation};
    }

    bool deallocate(Handle h) noexcept {
        if (!is_valid(h)) {
            return false;
        }
        Slot& slot = slots_[h.index];
        std::destroy_at(slot.ptr());
        slot.occupied = false;
        // Advance generation (skip 0 so valid handles always have generation != 0).
        ++slot.generation;
        if (slot.generation == 0) {
            slot.generation = 1;
        }
        slot.next_free = free_head_;
        free_head_ = h.index;
        --live_count_;
        return true;
    }

    [[nodiscard]] bool is_valid(Handle h) const noexcept {
        if (h.is_null() || h.index >= Capacity) {
            return false;
        }
        const Slot& slot = slots_[h.index];
        return slot.occupied && slot.generation == h.generation;
    }

    [[nodiscard]] T* get(Handle h) noexcept {
        if (!is_valid(h)) {
            return nullptr;
        }
        return slots_[h.index].ptr();
    }

    [[nodiscard]] const T* get(Handle h) const noexcept {
        if (!is_valid(h)) {
            return nullptr;
        }
        return slots_[h.index].ptr();
    }

    void clear() noexcept {
        for (uint32_t i = 0; i < Capacity; ++i) {
            Slot& slot = slots_[i];
            if (slot.occupied) {
                std::destroy_at(slot.ptr());
                slot.occupied = false;
                ++slot.generation;
                if (slot.generation == 0) {
                    slot.generation = 1;
                }
            }
            slot.next_free = (i + 1 < Capacity) ? (i + 1) : kInvalidIndex;
        }
        free_head_ = 0;
        live_count_ = 0;
    }

    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }
    [[nodiscard]] std::size_t live_count() const noexcept { return live_count_; }
    [[nodiscard]] std::size_t free_count() const noexcept { return Capacity - live_count_; }
    [[nodiscard]] bool empty() const noexcept { return live_count_ == 0; }
    [[nodiscard]] bool full() const noexcept { return live_count_ == Capacity; }

private:
    struct Slot {
        alignas(T) std::byte storage[sizeof(T)];
        uint32_t generation{1};
        uint32_t next_free{kInvalidIndex};
        bool occupied{false};

        T* ptr() noexcept { return std::launder(reinterpret_cast<T*>(storage)); }
        const T* ptr() const noexcept { return std::launder(reinterpret_cast<const T*>(storage)); }
    };

    std::array<Slot, Capacity> slots_{};
    uint32_t free_head_{0};
    std::size_t live_count_{0};
};

}  // namespace llts::memory
