#pragma once

#include <cstdint>

namespace llts::memory {

struct AllocationStats {
    uint64_t global_new_count{0};
    uint64_t global_delete_count{0};
    uint64_t global_bytes_allocated{0};
    uint64_t thread_new_count{0};
    uint64_t thread_delete_count{0};
    uint64_t thread_violations{0};
};

// Thread-safe dynamic allocation tracker & hot-path guard.
// Backed by global operator new/delete overrides in src/allocation_guard.cpp.
class AllocationGuard {
public:
    static AllocationStats snapshot() noexcept;
    static uint64_t global_new_count() noexcept;
    static uint64_t thread_new_count() noexcept;
    static uint64_t thread_violations() noexcept;

    static void reset_thread_counters() noexcept;

    // Arm the current thread: any operator new while armed increments
    // thread_violations, and calls std::abort() if abort_on_violation is true.
    static void arm(bool abort_on_violation = true) noexcept;
    static void disarm() noexcept;
    static bool is_armed() noexcept;
};

class ScopedNoAlloc {
public:
    explicit ScopedNoAlloc(bool abort_on_violation = true) noexcept
        : start_new_count_(AllocationGuard::thread_new_count()),
          start_violations_(AllocationGuard::thread_violations()) {
        AllocationGuard::arm(abort_on_violation);
    }

    ~ScopedNoAlloc() noexcept { AllocationGuard::disarm(); }

    ScopedNoAlloc(const ScopedNoAlloc&) = delete;
    ScopedNoAlloc& operator=(const ScopedNoAlloc&) = delete;

    [[nodiscard]] uint64_t allocs_since_enter() const noexcept {
        return AllocationGuard::thread_new_count() - start_new_count_;
    }

    [[nodiscard]] uint64_t violations_since_enter() const noexcept {
        return AllocationGuard::thread_violations() - start_violations_;
    }

private:
    uint64_t start_new_count_{0};
    uint64_t start_violations_{0};
};

}  // namespace llts::memory
