#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "llts/common/platform.hpp"

namespace llts::control {

// Multi-Slot Epoch QSBR (Quiescent-State-Based Reclamation) RCU Parameter Store:
//   - Control thread builds & validates new parameter table into an inactive slot, then
//     atomically switches `active_slot_` with `memory_order_release`.
//   - Trading core hot path reads `active()` with a single `memory_order_acquire` load
//     (zero locks, zero heap allocations, zero stores on steady ticks).
//   - At each event-loop safepoint, hot path invokes `quiescent_state()`; ONLY when
//     `published_epoch_` has changed does it publish `reader_epoch_` with `memory_order_release`,
//     creating a strict TSan happens-before edge for zero torn reads on ARM64 & x86-64!
template <typename T, std::size_t NumSlots = 4>
class RcuParamStore {
    static_assert(NumSlots >= 2, "RcuParamStore requires at least 2 slots");
    static_assert(is_power_of_two(NumSlots), "NumSlots must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>, "RcuParamStore payload must be trivially copyable");

public:
    static constexpr std::size_t kSlotMask = NumSlots - 1U;

    struct alignas(kCacheLineSize) Slot {
        T payload{};
        uint64_t version{0};
        uint64_t retired_epoch{0};
    };

    explicit RcuParamStore(const T& initial = T{}) noexcept { reset(initial); }

    RcuParamStore(const RcuParamStore&) = delete;
    RcuParamStore& operator=(const RcuParamStore&) = delete;

    void reset(const T& initial = T{}) noexcept {
        for (auto& s : slots_) {
            s.payload = T{};
            s.version = 0;
            s.retired_epoch = 0;
        }
        slots_[0].payload = initial;
        slots_[0].version = 1;
        active_idx_writer_ = 0;
        active_slot_.store(&slots_[0], std::memory_order_release);
        published_epoch_.store(1, std::memory_order_release);
        reader_epoch_.store(1, std::memory_order_release);
        reader_local_epoch_ = 1;
        reader_registered_.store(false, std::memory_order_release);
        publish_count_ = 0;
    }

    // ---------------- Reader (Trading Core Fast Path) ----------------

    // Register fast-path reader thread before entering its event loop.
    void register_reader() noexcept {
        const uint64_t g = published_epoch_.load(std::memory_order_acquire);
        reader_local_epoch_ = g;
        reader_epoch_.store(g, std::memory_order_release);
        reader_registered_.store(true, std::memory_order_release);
    }

    // Unregister fast-path reader thread after exiting its event loop (establishes happens-before).
    void unregister_reader() noexcept {
        quiescent_state();
        reader_registered_.store(false, std::memory_order_release);
    }

    // Wait-free, zero-lock hot-path read of currently published parameter table.
    // Valid until next `quiescent_state()` call!
    [[nodiscard]] LLTS_FORCE_INLINE const T& active() const noexcept {
        return active_slot_.load(std::memory_order_acquire)->payload;
    }

    [[nodiscard]] LLTS_FORCE_INLINE const Slot* active_slot() const noexcept {
        return active_slot_.load(std::memory_order_acquire);
    }

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t active_version() const noexcept {
        return active_slot_.load(std::memory_order_acquire)->version;
    }

    // Called by trading core at the end of each tick / event boundary (safepoint).
    // When no update occurred (99.99% of ticks), performs ONLY 1 L1 acquire load and 0 stores!
    LLTS_FORCE_INLINE void quiescent_state() noexcept {
        const uint64_t g = published_epoch_.load(std::memory_order_acquire);
        if (LLTS_UNLIKELY(g != reader_local_epoch_)) {
            reader_local_epoch_ = g;
            reader_epoch_.store(g, std::memory_order_release);
        }
    }

    // Convenience RAII guard for ad-hoc single-read scopes.
    class ScopedRead {
    public:
        explicit ScopedRead(RcuParamStore& store) noexcept
            : store_(store), slot_(store.active_slot()) {}
        ~ScopedRead() noexcept { store_.quiescent_state(); }

        ScopedRead(const ScopedRead&) = delete;
        ScopedRead& operator=(const ScopedRead&) = delete;

        [[nodiscard]] const T& get() const noexcept { return slot_->payload; }
        [[nodiscard]] uint64_t version() const noexcept { return slot_->version; }

    private:
        RcuParamStore& store_;
        const Slot* slot_;
    };

    [[nodiscard]] ScopedRead scoped_read() noexcept { return ScopedRead(*this); }

    // ---------------- Writer (Single Control Plane Thread) ----------------

    // Build + validate new parameter table in an inactive slot and atomically publish it.
    // `validate_fn(const T&) -> bool` runs before publication; if validation fails, returns 0.
    // Returns the newly published version (> 0) on success.
    template <typename ValidateFn>
    [[nodiscard]] uint64_t publish(const T& candidate, ValidateFn&& validate_fn) noexcept {
        if (!validate_fn(candidate)) {
            return 0;
        }
        const std::size_t next_idx = (active_idx_writer_ + 1U) & kSlotMask;
        Slot& target = slots_[next_idx];

        // Wait until fast-path reader has passed a quiescent state >= target.retired_epoch
        // (guaranteed zero torn reads and strict TSan release->acquire happens-before!).
        wait_for_slot_reclaim(target.retired_epoch);

        const uint64_t prev_epoch = published_epoch_.load(std::memory_order_relaxed);
        const uint64_t new_epoch = prev_epoch + 1ULL;

        target.payload = candidate;
        target.version = new_epoch;

        // Publish pointer FIRST, then advance epoch (both release) so any reader observing
        // `published_epoch_ == new_epoch` is guaranteed on ARM64 to see `active_slot_ >= &target`
        // on its subsequent tick!
        active_slot_.store(&target, std::memory_order_release);
        published_epoch_.store(new_epoch, std::memory_order_release);

        slots_[active_idx_writer_].retired_epoch = new_epoch;
        active_idx_writer_ = next_idx;
        ++publish_count_;
        return new_epoch;
    }

    [[nodiscard]] uint64_t publish(const T& candidate) noexcept {
        return publish(candidate, [](const T&) noexcept { return true; });
    }

    // Non-blocking publish attempt: returns 0 immediately if the next slot is still pinned by reader.
    template <typename ValidateFn>
    [[nodiscard]] uint64_t try_publish(const T& candidate, ValidateFn&& validate_fn) noexcept {
        if (!validate_fn(candidate)) {
            return 0;
        }
        const std::size_t next_idx = (active_idx_writer_ + 1U) & kSlotMask;
        Slot& target = slots_[next_idx];
        if (!is_slot_reclaimed(target.retired_epoch)) {
            return 0;
        }

        const uint64_t prev_epoch = published_epoch_.load(std::memory_order_relaxed);
        const uint64_t new_epoch = prev_epoch + 1ULL;

        target.payload = candidate;
        target.version = new_epoch;

        active_slot_.store(&target, std::memory_order_release);
        published_epoch_.store(new_epoch, std::memory_order_release);

        slots_[active_idx_writer_].retired_epoch = new_epoch;
        active_idx_writer_ = next_idx;
        ++publish_count_;
        return new_epoch;
    }

    [[nodiscard]] uint64_t publish_count() const noexcept { return publish_count_; }
    [[nodiscard]] uint64_t published_epoch() const noexcept {
        return published_epoch_.load(std::memory_order_acquire);
    }

private:
    [[nodiscard]] bool is_slot_reclaimed(uint64_t retired_epoch) const noexcept {
        if (retired_epoch == 0) {
            return true;
        }
        if (!reader_registered_.load(std::memory_order_acquire)) {
            return true;
        }
        return reader_epoch_.load(std::memory_order_acquire) >= retired_epoch;
    }

    void wait_for_slot_reclaim(uint64_t retired_epoch) const noexcept {
        if (retired_epoch == 0) {
            return;
        }
        while (reader_registered_.load(std::memory_order_acquire)) {
            if (reader_epoch_.load(std::memory_order_acquire) >= retired_epoch) {
                return;
            }
            cpu_relax();
        }
    }

    std::array<Slot, NumSlots> slots_{};

    // active_slot_ and published_epoch_ are written together by the publisher and both read
    // by the reader on every tick (active() + quiescent_state()), so they share ONE cache line:
    // each publish costs the reader a single coherence miss instead of two.
    alignas(kCacheLineSize) std::atomic<const Slot*> active_slot_{&slots_[0]};
    std::atomic<uint64_t> published_epoch_{1};

    alignas(kCacheLineSize) std::atomic<uint64_t> reader_epoch_{1};
    uint64_t reader_local_epoch_{1};
    alignas(kCacheLineSize) std::atomic<bool> reader_registered_{false};

    alignas(kCacheLineSize) std::size_t active_idx_writer_{0};
    uint64_t publish_count_{0};
};

}  // namespace llts::control
