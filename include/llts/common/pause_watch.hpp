#pragma once

#include <algorithm>
#include <cstdint>

#if defined(__APPLE__)
#include <mach/mach_time.h>
#else
#include <time.h>
#endif

namespace llts::common {

// For how long this machine has been asleep since it was started. The counter the node takes its time from
// does not tell: on Apple Silicon it does not go on through all of the sleep. Not exact (two clocks are read
// one after the other): only a change larger than any pause between the two means something.
[[nodiscard]] inline uint64_t asleep_ns() noexcept {
#if defined(__APPLE__)
    static const mach_timebase_info_data_t tb = [] {
        mach_timebase_info_data_t t{};
        (void)::mach_timebase_info(&t);
        return t;
    }();
    const uint64_t awake = ::mach_absolute_time(), all = ::mach_continuous_time();
    return all > awake ? static_cast<uint64_t>(static_cast<unsigned __int128>(all - awake) * tb.numer / tb.denom) : 0U;
#else
    timespec awake{}, all{};
    (void)::clock_gettime(CLOCK_MONOTONIC, &awake);
    (void)::clock_gettime(CLOCK_BOOTTIME, &all);
    const int64_t d = (all.tv_sec - awake.tv_sec) * 1'000'000'000LL + (all.tv_nsec - awake.tv_nsec);
    return d > 0 ? static_cast<uint64_t>(d) : 0U;
#endif
}

// Did this process itself stand still (stopped, not scheduled, or the machine asleep)? Then what it holds and
// what waits in its rings may be old, however new it looks. For a loop that never blocks:
//     if (pause.due(now) && pause.look(now)) { ... }
class PauseWatch {
public:
    static constexpr uint64_t kLookNs = 100'000ULL;

    // limit_ns: two looks this far apart are a pause; 0 = never.
    PauseWatch(uint64_t limit_ns, uint64_t now_ns, uint64_t asleep = asleep_ns()) noexcept
        : limit_ns_(limit_ns), looked_ns_(now_ns), asleep_ns_(asleep) {}

    // Every pass: one comparison. (Also true if the counter went back.)
    [[nodiscard]] bool due(uint64_t now_ns) const noexcept { return now_ns - looked_ns_ >= kLookNs; }

    [[nodiscard]] bool look(uint64_t now_ns) noexcept { return look(now_ns, asleep_ns()); }
    [[nodiscard]] bool look(uint64_t now_ns, uint64_t asleep) noexcept {
        const uint64_t ran = now_ns >= looked_ns_ ? now_ns - looked_ns_ : 0U;
        const uint64_t slept = asleep > asleep_ns_ ? asleep - asleep_ns_ : 0U;
        const bool back = now_ns < looked_ns_;
        looked_ns_ = now_ns;
        asleep_ns_ = asleep;
        const uint64_t gap = std::max(ran, slept);
        if (limit_ns_ == 0 || (gap < limit_ns_ && !back)) {
            return false;
        }
        gap_ns_ = gap;
        return true;
    }
    [[nodiscard]] uint64_t gap_ns() const noexcept { return gap_ns_; }  // of the last pause
    [[nodiscard]] uint64_t limit_ns() const noexcept { return limit_ns_; }

private:
    uint64_t limit_ns_;
    uint64_t looked_ns_;
    uint64_t asleep_ns_;
    uint64_t gap_ns_{0};
};

}  // namespace llts::common
