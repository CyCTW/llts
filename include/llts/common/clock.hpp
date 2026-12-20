#pragma once

#include <concepts>
#include <cstdint>
#include <ctime>

#include "llts/common/platform.hpp"

#if defined(__APPLE__)
#include <mach/mach_time.h>
#endif

#if defined(__x86_64__) || defined(_M_X64)
#include <x86intrin.h>
#endif

namespace llts::common {

template <typename C>
concept ClockConcept = requires(const C& clock) {
    { clock.now_ns() } noexcept -> std::same_as<uint64_t>;
};

// Division-free linear hardware clock using __uint128_t fixed-point scaling:
//   ns = base_ns + (((ticks - base_ticks) * mult) >> shift)
class HardwareClock {
public:
    static constexpr uint32_t kDefaultShift = 32;

    HardwareClock() noexcept { calibrate(); }

    // Fast unsynchronized hardware counter read (hot path).
    [[nodiscard]] LLTS_FORCE_INLINE static uint64_t read_ticks() noexcept {
#if defined(__aarch64__)
        uint64_t v = 0;
        asm volatile("mrs %0, cntvct_el0" : "=r"(v));
        return v;
#elif defined(__x86_64__) || defined(_M_X64)
        return __rdtsc();
#else
        return monotonic_ns();
#endif
    }

    // Serialized hardware counter read (for tight microbenchmarks / fencing).
    [[nodiscard]] LLTS_FORCE_INLINE static uint64_t read_ticks_serialized() noexcept {
#if defined(__aarch64__)
        uint64_t v = 0;
        // Note: on AArch64 assemblers ';' starts a comment, so use '\n\t' between instructions.
        asm volatile("isb\n\tmrs %0, cntvct_el0" : "=r"(v) :: "memory");
        return v;
#elif defined(__x86_64__) || defined(_M_X64)
        unsigned int aux = 0;
        return __rdtscp(&aux);
#else
        return monotonic_ns();
#endif
    }

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t ticks_to_ns(uint64_t ticks) const noexcept {
        if (LLTS_UNLIKELY(ticks < base_ticks_)) {
            const uint64_t diff = base_ticks_ - ticks;
            const uint64_t delta_ns =
                static_cast<uint64_t>((static_cast<unsigned __int128>(diff) * mult_) >> shift_);
            return (delta_ns < base_ns_) ? (base_ns_ - delta_ns) : 0ULL;
        }
        const uint64_t diff = ticks - base_ticks_;
        const uint64_t delta_ns =
            static_cast<uint64_t>((static_cast<unsigned __int128>(diff) * mult_) >> shift_);
        return base_ns_ + delta_ns;
    }

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t delta_ticks_to_ns(uint64_t delta_ticks) const noexcept {
        return static_cast<uint64_t>((static_cast<unsigned __int128>(delta_ticks) * mult_) >> shift_);
    }

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t now_ns() const noexcept {
        return ticks_to_ns(read_ticks());
    }

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t now_ns_serialized() const noexcept {
        return ticks_to_ns(read_ticks_serialized());
    }

    [[nodiscard]] uint64_t frequency_hz() const noexcept { return freq_hz_; }
    [[nodiscard]] uint64_t mult() const noexcept { return mult_; }
    [[nodiscard]] uint32_t shift() const noexcept { return shift_; }
    [[nodiscard]] uint64_t base_ticks() const noexcept { return base_ticks_; }
    [[nodiscard]] uint64_t base_ns() const noexcept { return base_ns_; }

    void calibrate() noexcept {
        shift_ = kDefaultShift;
#if defined(__aarch64__)
        uint64_t cntfrq = 0;
        asm volatile("mrs %0, cntfrq_el0" : "=r"(cntfrq));
        // Always derive cntvct_el0 scaling from cntfrq_el0:
        //   - Apple M1/M2 (ARMv8.5): cntfrq_el0 = 24 MHz (41.667 ns/tick)
        //   - Apple M3/M4 (ARMv8.6): cntfrq_el0 = 1 GHz (1.0 ns/tick), whereas
        //     mach_timebase_info() stays 125/3 for mach_absolute_time() compatibility.
        if (cntfrq != 0) {
            freq_hz_ = cntfrq;
            const unsigned __int128 num =
                (static_cast<unsigned __int128>(1'000'000'000ULL) << shift_) + (freq_hz_ / 2U);
            mult_ = static_cast<uint64_t>(num / freq_hz_);
        } else {
#if defined(__APPLE__)
            mach_timebase_info_data_t tb{};
            mach_timebase_info(&tb);
            if (tb.denom != 0 && tb.numer != 0) {
                const unsigned __int128 num =
                    (static_cast<unsigned __int128>(tb.numer) << shift_) + (tb.denom / 2U);
                mult_ = static_cast<uint64_t>(num / tb.denom);
                freq_hz_ = static_cast<uint64_t>((1'000'000'000ULL * tb.denom) / tb.numer);
            } else {
                freq_hz_ = 24'000'000ULL;
                const unsigned __int128 num =
                    (static_cast<unsigned __int128>(1'000'000'000ULL) << shift_) + (freq_hz_ / 2U);
                mult_ = static_cast<uint64_t>(num / freq_hz_);
            }
#else
            freq_hz_ = 1'000'000'000ULL;
            mult_ = 1ULL << shift_;
#endif
        }
        base_ticks_ = read_ticks_serialized();
        base_ns_ = monotonic_ns();
#elif defined(__x86_64__) || defined(_M_X64)
        // Calibrate TSC frequency against CLOCK_MONOTONIC_RAW over ~10ms.
        const uint64_t ns0 = monotonic_ns();
        const uint64_t t0 = read_ticks_serialized();
        uint64_t ns1 = ns0;
        while ((ns1 - ns0) < 10'000'000ULL) {
            cpu_relax();
            ns1 = monotonic_ns();
        }
        const uint64_t t1 = read_ticks_serialized();
        const uint64_t dt = (t1 > t0) ? (t1 - t0) : 1ULL;
        const uint64_t dns = (ns1 > ns0) ? (ns1 - ns0) : 1ULL;
        freq_hz_ = static_cast<uint64_t>(
            (static_cast<unsigned __int128>(dt) * 1'000'000'000ULL) / dns);
        const unsigned __int128 num =
            (static_cast<unsigned __int128>(dns) << shift_) + (dt / 2U);
        mult_ = static_cast<uint64_t>(num / dt);
        base_ticks_ = t1;
        base_ns_ = ns1;
#else
        freq_hz_ = 1'000'000'000ULL;
        mult_ = 1ULL << shift_;
        base_ticks_ = monotonic_ns();
        base_ns_ = base_ticks_;
#endif
    }

    [[nodiscard]] static uint64_t monotonic_ns() noexcept {
        struct timespec ts{};
#if defined(CLOCK_MONOTONIC_RAW)
        ::clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
#else
        ::clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
        return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
               static_cast<uint64_t>(ts.tv_nsec);
    }

private:
    uint64_t base_ticks_{0};
    uint64_t base_ns_{0};
    uint64_t mult_{1ULL << kDefaultShift};
    uint64_t freq_hz_{1'000'000'000ULL};
    uint32_t shift_{kDefaultShift};
};

static_assert(ClockConcept<HardwareClock>);

// Deterministic manual clock for replay, simulation, and unit tests.
class SimulatedClock {
public:
    explicit constexpr SimulatedClock(uint64_t initial_ns = 0) noexcept
        : now_ns_(initial_ns) {}

    [[nodiscard]] constexpr uint64_t now_ns() const noexcept { return now_ns_; }

    constexpr void set_ns(uint64_t ns) noexcept { now_ns_ = ns; }

    constexpr uint64_t advance_ns(uint64_t delta_ns) noexcept {
        now_ns_ += delta_ns;
        return now_ns_;
    }

private:
    uint64_t now_ns_{0};
};

static_assert(ClockConcept<SimulatedClock>);

}  // namespace llts::common
