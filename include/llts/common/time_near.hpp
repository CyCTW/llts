#pragma once

#include <cstdint>

namespace llts::common {

// Is `ts` at most `limit` away from `now`? For "is this recent enough", where both are times of the same counter.
// "now - ts <= limit" alone says nothing about a time ahead of now, and "or ts >= now" would take every such time
// for recent, for ever. A moment ahead is normal: now was read just before the other side wrote ts. Further ahead,
// the counter went back or the time is wrong, and nobody can tell how old it is.
[[nodiscard]] constexpr bool time_near(uint64_t ts, uint64_t now, uint64_t limit) noexcept {
    return (now >= ts ? now - ts : ts - now) <= limit;
}

}  // namespace llts::common
