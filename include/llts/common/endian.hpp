#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/platform.hpp"

namespace llts::common {

// Strict-aliasing-safe, unaligned-safe Big-Endian wire helpers.
// Compiles to single LDR/REV/STR instructions on ARM64 and MOV/BSWAP on x86-64.

[[nodiscard]] LLTS_FORCE_INLINE uint16_t bswap16(uint16_t v) noexcept {
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
    return std::byteswap(v);
#else
    return __builtin_bswap16(v);
#endif
}

[[nodiscard]] LLTS_FORCE_INLINE uint32_t bswap32(uint32_t v) noexcept {
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
    return std::byteswap(v);
#else
    return __builtin_bswap32(v);
#endif
}

[[nodiscard]] LLTS_FORCE_INLINE uint64_t bswap64(uint64_t v) noexcept {
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
    return std::byteswap(v);
#else
    return __builtin_bswap64(v);
#endif
}

[[nodiscard]] LLTS_FORCE_INLINE uint16_t load_be16(const uint8_t* p) noexcept {
    uint16_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (std::endian::native == std::endian::little) {
        return bswap16(v);
    } else {
        return v;
    }
}

[[nodiscard]] LLTS_FORCE_INLINE uint32_t load_be32(const uint8_t* p) noexcept {
    uint32_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (std::endian::native == std::endian::little) {
        return bswap32(v);
    } else {
        return v;
    }
}

[[nodiscard]] LLTS_FORCE_INLINE uint64_t load_be64(const uint8_t* p) noexcept {
    uint64_t v = 0;
    std::memcpy(&v, p, sizeof(v));
    if constexpr (std::endian::native == std::endian::little) {
        return bswap64(v);
    } else {
        return v;
    }
}

[[nodiscard]] LLTS_FORCE_INLINE int64_t load_be64_signed(const uint8_t* p) noexcept {
    return static_cast<int64_t>(load_be64(p));
}

// 48-bit unsigned Big-Endian integer (used by NASDAQ ITCH 5.0 6-byte timestamps).
[[nodiscard]] LLTS_FORCE_INLINE uint64_t load_be48(const uint8_t* p) noexcept {
    return (static_cast<uint64_t>(p[0]) << 40) |
           (static_cast<uint64_t>(p[1]) << 32) |
           (static_cast<uint64_t>(p[2]) << 24) |
           (static_cast<uint64_t>(p[3]) << 16) |
           (static_cast<uint64_t>(p[4]) << 8) |
           static_cast<uint64_t>(p[5]);
}

LLTS_FORCE_INLINE void store_be16(uint8_t* p, uint16_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        v = bswap16(v);
    }
    std::memcpy(p, &v, sizeof(v));
}

LLTS_FORCE_INLINE void store_be32(uint8_t* p, uint32_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        v = bswap32(v);
    }
    std::memcpy(p, &v, sizeof(v));
}

LLTS_FORCE_INLINE void store_be64(uint8_t* p, uint64_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        v = bswap64(v);
    }
    std::memcpy(p, &v, sizeof(v));
}

LLTS_FORCE_INLINE void store_be64_signed(uint8_t* p, int64_t v) noexcept {
    store_be64(p, static_cast<uint64_t>(v));
}

LLTS_FORCE_INLINE void store_be48(uint8_t* p, uint64_t v) noexcept {
    p[0] = static_cast<uint8_t>((v >> 40) & 0xFFULL);
    p[1] = static_cast<uint8_t>((v >> 32) & 0xFFULL);
    p[2] = static_cast<uint8_t>((v >> 24) & 0xFFULL);
    p[3] = static_cast<uint8_t>((v >> 16) & 0xFFULL);
    p[4] = static_cast<uint8_t>((v >> 8) & 0xFFULL);
    p[5] = static_cast<uint8_t>(v & 0xFFULL);
}

// Fast CRC32 (IEEE 802.3 polynomial 0xEDB88320) for binary journal integrity.
[[nodiscard]] inline uint32_t crc32_update(uint32_t crc, const uint8_t* data,
                                           std::size_t len) noexcept {
    static constexpr auto kTable = []() constexpr {
        std::array<uint32_t, 256> tbl{};
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int b = 0; b < 8; ++b) {
                c = (c & 1U) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
            }
            tbl[i] = c;
        }
        return tbl;
    }();
    uint32_t c = ~crc;
    for (std::size_t i = 0; i < len; ++i) {
        c = kTable[(c ^ data[i]) & 0xFFU] ^ (c >> 8);
    }
    return ~c;
}

}  // namespace llts::common
