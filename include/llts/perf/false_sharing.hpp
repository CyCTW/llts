#pragma once

// Phase 4 A/B experiment: false-sharing padding of SPSC ring cursors.
//
// Same algorithm as memory::SpscRing (cached remote index, acquire/release), only the memory
// layout of the producer-owned and consumer-owned cursors changes:
//   PACKED  : producer + consumer cursors share one cache line (classic false sharing)
//   PAD_64  : each side on its own 64 B block - enough on x86, but on Apple M-series the
//             cache line is 128 B, so both blocks still live in ONE line
//   PAD_128 : each side on its own 128 B line (what SpscRing ships with)
// run_spsc_counter() pushes `n` sequence numbers through a 1024-slot ring between two threads
// and returns the item count + checksum (must be identical for every layout) and the time.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>

#include "llts/common/platform.hpp"

namespace llts::perf {

enum class CursorLayout : uint8_t { PACKED = 0, PAD_64 = 1, PAD_128 = 2 };

[[nodiscard]] constexpr const char* layout_name(CursorLayout l) noexcept {
    switch (l) {
        case CursorLayout::PACKED:
            return "packed";
        case CursorLayout::PAD_64:
            return "pad-64";
        case CursorLayout::PAD_128:
            return "pad-128";
    }
    return "?";
}

namespace detail {

struct ProdSide {
    std::atomic<uint64_t> tail{0};
    uint64_t cached_head{0};
};
struct ConsSide {
    std::atomic<uint64_t> head{0};
    uint64_t cached_tail{0};
};

template <CursorLayout L>
struct Cursors;

template <>
struct Cursors<CursorLayout::PACKED> {
    ProdSide p;
    ConsSide c;
};
template <>
struct Cursors<CursorLayout::PAD_64> {
    alignas(64) ProdSide p;
    alignas(64) ConsSide c;
};
template <>
struct Cursors<CursorLayout::PAD_128> {
    alignas(128) ProdSide p;
    alignas(128) ConsSide c;
};

}  // namespace detail

struct SpscCounterResult {
    uint64_t items{0};
    uint64_t checksum{0};
    uint64_t elapsed_ns{0};
};

template <CursorLayout L>
SpscCounterResult run_spsc_counter(uint64_t n) {
    static constexpr std::size_t kSlots = 1024;
    struct alignas(128) Shared {
        detail::Cursors<L> cur;
        alignas(128) uint64_t slots[kSlots];
    };
    auto sh = std::make_unique<Shared>();
    std::atomic<bool> go{false};
    SpscCounterResult res{};

    std::thread consumer([&] {
        while (!go.load(std::memory_order_acquire)) {
            cpu_relax();
        }
        uint64_t head = 0;
        uint64_t sum = 0;
        uint64_t got = 0;
        auto& c = sh->cur.c;
        while (got < n) {
            if (head == c.cached_tail) {
                c.cached_tail = sh->cur.p.tail.load(std::memory_order_acquire);
                if (head == c.cached_tail) {
                    cpu_relax();
                    continue;
                }
            }
            sum = sum * 31U + sh->slots[head & (kSlots - 1U)];
            ++head;
            ++got;
            c.head.store(head, std::memory_order_release);
        }
        res.items = got;
        res.checksum = sum;
    });

    const auto t0 = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);
    auto& p = sh->cur.p;
    uint64_t tail = 0;
    for (uint64_t i = 0; i < n; ++i) {
        while (tail - p.cached_head >= kSlots) {
            p.cached_head = sh->cur.c.head.load(std::memory_order_acquire);
            if (tail - p.cached_head >= kSlots) {
                cpu_relax();
            }
        }
        sh->slots[tail & (kSlots - 1U)] = i * 2654435761ULL;
        ++tail;
        p.tail.store(tail, std::memory_order_release);
    }
    consumer.join();
    res.elapsed_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0).count());
    return res;
}

}  // namespace llts::perf
