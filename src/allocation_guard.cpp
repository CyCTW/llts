#include "llts/memory/allocation_guard.hpp"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <new>

namespace {

std::atomic<uint64_t> g_new_count{0};
std::atomic<uint64_t> g_delete_count{0};
std::atomic<uint64_t> g_bytes_allocated{0};

struct ThreadAllocState {
    uint64_t new_count{0};
    uint64_t delete_count{0};
    uint64_t violations{0};
    uint32_t armed_depth{0};
    bool abort_on_violation{true};
    bool in_hook{false};
};

thread_local ThreadAllocState tls_state{};

void record_alloc(std::size_t size) noexcept {
    if (tls_state.in_hook) {
        return;
    }
    tls_state.in_hook = true;
    g_new_count.fetch_add(1, std::memory_order_relaxed);
    g_bytes_allocated.fetch_add(static_cast<uint64_t>(size), std::memory_order_relaxed);
    ++tls_state.new_count;
    if (tls_state.armed_depth > 0) {
        ++tls_state.violations;
        if (tls_state.abort_on_violation) {
            std::fprintf(stderr,
                         "[LLTS FATAL] Dynamic allocation (%zu bytes) detected while AllocationGuard is armed!\n",
                         size);
            std::fflush(stderr);
            std::abort();
        }
    }
    tls_state.in_hook = false;
}

void record_dealloc() noexcept {
    if (tls_state.in_hook) {
        return;
    }
    tls_state.in_hook = true;
    g_delete_count.fetch_add(1, std::memory_order_relaxed);
    ++tls_state.delete_count;
    tls_state.in_hook = false;
}

void* alloc_unaligned(std::size_t size) noexcept {
    record_alloc(size);
    const std::size_t actual = (size == 0) ? 1U : size;
    return std::malloc(actual);
}

void* alloc_aligned(std::size_t size, std::align_val_t alignment) noexcept {
    record_alloc(size);
    std::size_t align = static_cast<std::size_t>(alignment);
    if (align < sizeof(void*)) {
        align = sizeof(void*);
    }
    const std::size_t actual = (size == 0) ? align : size;
    void* ptr = nullptr;
    if (::posix_memalign(&ptr, align, actual) != 0) {
        return nullptr;
    }
    return ptr;
}

}  // namespace

namespace llts::memory {

AllocationStats AllocationGuard::snapshot() noexcept {
    return AllocationStats{
        .global_new_count = g_new_count.load(std::memory_order_relaxed),
        .global_delete_count = g_delete_count.load(std::memory_order_relaxed),
        .global_bytes_allocated = g_bytes_allocated.load(std::memory_order_relaxed),
        .thread_new_count = tls_state.new_count,
        .thread_delete_count = tls_state.delete_count,
        .thread_violations = tls_state.violations,
    };
}

uint64_t AllocationGuard::global_new_count() noexcept {
    return g_new_count.load(std::memory_order_relaxed);
}

uint64_t AllocationGuard::thread_new_count() noexcept {
    return tls_state.new_count;
}

uint64_t AllocationGuard::thread_violations() noexcept {
    return tls_state.violations;
}

void AllocationGuard::reset_thread_counters() noexcept {
    tls_state.new_count = 0;
    tls_state.delete_count = 0;
    tls_state.violations = 0;
}

void AllocationGuard::arm(bool abort_on_violation) noexcept {
    if (tls_state.armed_depth == 0) {
        tls_state.abort_on_violation = abort_on_violation;
    } else if (abort_on_violation) {
        tls_state.abort_on_violation = true;
    }
    ++tls_state.armed_depth;
}

void AllocationGuard::disarm() noexcept {
    if (tls_state.armed_depth > 0) {
        --tls_state.armed_depth;
    }
}

bool AllocationGuard::is_armed() noexcept {
    return tls_state.armed_depth > 0;
}

}  // namespace llts::memory

// Global operator new / delete overrides (compiled with -fno-exceptions).
void* operator new(std::size_t size) {
    void* p = alloc_unaligned(size);
    if (p == nullptr) {
        std::abort();
    }
    return p;
}

void* operator new[](std::size_t size) {
    void* p = alloc_unaligned(size);
    if (p == nullptr) {
        std::abort();
    }
    return p;
}

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    return alloc_unaligned(size);
}

void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    return alloc_unaligned(size);
}

void* operator new(std::size_t size, std::align_val_t alignment) {
    void* p = alloc_aligned(size, alignment);
    if (p == nullptr) {
        std::abort();
    }
    return p;
}

void* operator new[](std::size_t size, std::align_val_t alignment) {
    void* p = alloc_aligned(size, alignment);
    if (p == nullptr) {
        std::abort();
    }
    return p;
}

void* operator new(std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return alloc_aligned(size, alignment);
}

void* operator new[](std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return alloc_aligned(size, alignment);
}

void operator delete(void* ptr) noexcept {
    if (ptr != nullptr) {
        record_dealloc();
        std::free(ptr);
    }
}

void operator delete[](void* ptr) noexcept {
    if (ptr != nullptr) {
        record_dealloc();
        std::free(ptr);
    }
}

void operator delete(void* ptr, std::size_t) noexcept {
    ::operator delete(ptr);
}

void operator delete[](void* ptr, std::size_t) noexcept {
    ::operator delete[](ptr);
}

void operator delete(void* ptr, std::align_val_t) noexcept {
    ::operator delete(ptr);
}

void operator delete[](void* ptr, std::align_val_t) noexcept {
    ::operator delete[](ptr);
}

void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept {
    ::operator delete(ptr);
}

void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept {
    ::operator delete[](ptr);
}

void operator delete(void* ptr, const std::nothrow_t&) noexcept {
    ::operator delete(ptr);
}

void operator delete[](void* ptr, const std::nothrow_t&) noexcept {
    ::operator delete[](ptr);
}
