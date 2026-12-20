#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#endif

#if defined(__APPLE__) || defined(__linux__)
#include <unistd.h>
#endif

namespace llts {

// 128 bytes matches Apple Silicon L1/L2 cache line size and guards against
// x86-64 adjacent-cache-line spatial prefetcher false sharing.
inline constexpr std::size_t kCacheLineSize = 128;

#if defined(__GNUC__) || defined(__clang__)
#define LLTS_LIKELY(x) (__builtin_expect(!!(x), 1))
#define LLTS_UNLIKELY(x) (__builtin_expect(!!(x), 0))
#define LLTS_COLD_NOINLINE __attribute__((cold, noinline))
#define LLTS_FORCE_INLINE __attribute__((always_inline)) inline
#else
#define LLTS_LIKELY(x) (x)
#define LLTS_UNLIKELY(x) (x)
#define LLTS_COLD_NOINLINE
#define LLTS_FORCE_INLINE inline
#endif

LLTS_FORCE_INLINE void cpu_relax() noexcept {
#if defined(__aarch64__) || defined(_M_ARM64)
    asm volatile("yield" ::: "memory");
#elif defined(__x86_64__) || defined(_M_X64)
    _mm_pause();
#else
    asm volatile("" ::: "memory");
#endif
}

LLTS_FORCE_INLINE void compiler_barrier() noexcept {
    asm volatile("" ::: "memory");
}

template <typename T>
LLTS_FORCE_INLINE void do_not_optimize(T const& val) noexcept {
    asm volatile("" : : "r,m"(val) : "memory");
}

template <typename T>
LLTS_FORCE_INLINE void do_not_optimize(T& val) noexcept {
#if defined(__clang__)
    asm volatile("" : "+r,m"(val) : : "memory");
#else
    asm volatile("" : "+m,r"(val) : : "memory");
#endif
}

[[nodiscard]] inline std::size_t os_page_size() noexcept {
#if defined(__APPLE__) || defined(__linux__)
    static const std::size_t page = []() noexcept -> std::size_t {
        const long sz = ::sysconf(_SC_PAGESIZE);
        return (sz > 0) ? static_cast<std::size_t>(sz) : 4096U;
    }();
    return page;
#else
    return 4096U;
#endif
}

[[nodiscard]] inline constexpr bool is_power_of_two(std::size_t v) noexcept {
    return v != 0 && (v & (v - 1)) == 0;
}

// Zero-exception error status codes for hot-path operations.
enum class Status : uint8_t {
    OK = 0,
    QUEUE_FULL,
    QUEUE_EMPTY,
    OVERRUN,
    INVALID_ARG,
    OVERFLOW_ERR,
    OUT_OF_MEMORY,
    SCHEMA_MISMATCH,
    EPOCH_CHANGED,
    NOT_FOUND,
};

// Compile-time channel concept shared across Phase 0-2 single-process rings
// and Phase 3 shared-memory multi-process transports.
template <typename Ch, typename T>
concept ChannelConcept = requires(Ch& ch, const T& item, T& out) {
    { ch.try_push(item) } noexcept -> std::same_as<bool>;
    { ch.try_pop(out) } noexcept -> std::same_as<bool>;
    { ch.capacity() } noexcept -> std::convertible_to<std::size_t>;
};

}  // namespace llts
