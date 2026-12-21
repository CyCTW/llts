#include "tests/test_framework.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "llts/common/platform.hpp"
#include "llts/memory/spmc_ring.hpp"
#include "llts/memory/spsc_ring.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/telemetry/async_binary_logger.hpp"

namespace {

using namespace llts::protocol;

MarketBook5Snapshot build_verified_snapshot(uint64_t seq) noexcept {
    MarketBook5Snapshot snap{};
    snap.header = make_header<MarketBook5Snapshot>(seq, seq * 100ULL, 9, FLAG_END_OF_PACKET);
    snap.instrument_id = 7;
    snap.bid_levels = 5;
    snap.ask_levels = 5;
    snap.bid_valid_mask = 0x1F;
    snap.ask_valid_mask = 0x1F;
    snap.exchange_seq = seq;
    snap.exchange_ts_ns = seq * 100ULL + 1;
    snap.last_trade_price_ticks = static_cast<int64_t>(seq * 13);
    snap.last_trade_qty = static_cast<int64_t>((seq % 97) + 1);
    snap.total_volume = static_cast<int64_t>(seq * 7);
    snap.turnover_ticks = static_cast<int64_t>(seq * 91);
    snap.open_interest = static_cast<int64_t>(seq ^ 0x5A5A5A5AULL);
    snap.reserved = seq * 0x1010101ULL;
    for (int i = 0; i < 5; ++i) {
        const int64_t off = static_cast<int64_t>(seq & 0xFFULL);
        snap.bids[i] = PriceQty{100000 - i * 10 + off,
                                static_cast<int64_t>(seq + static_cast<uint64_t>(i))};
        snap.asks[i] = PriceQty{100500 + i * 10 + off,
                                static_cast<int64_t>(seq + static_cast<uint64_t>(i) + 10)};
    }
    return snap;
}

bool verify_snapshot_integrity(const MarketBook5Snapshot& snap) noexcept {
    const uint64_t seq = snap.header.seq;
    if (snap.exchange_seq != seq) return false;
    if (snap.last_trade_price_ticks != static_cast<int64_t>(seq * 13)) return false;
    if (snap.reserved != seq * 0x1010101ULL) return false;
    for (int i = 0; i < 5; ++i) {
        if (snap.bids[i].qty != static_cast<int64_t>(seq + static_cast<uint64_t>(i))) return false;
        if (snap.asks[i].qty != static_cast<int64_t>(seq + static_cast<uint64_t>(i) + 10)) {
            return false;
        }
    }
    return true;
}

}  // namespace

LLTS_TEST(TsanSpscFixed64BStress) {
    constexpr uint64_t kCount = 500'000;
    auto ring = std::make_unique<llts::memory::SpscRingBuffer<MarketDeltaEvent, 1024>>();

    std::atomic<bool> consumer_ok{true};

    std::thread consumer([&]() {
        MarketDeltaEvent evt{};
        for (uint64_t expected = 1; expected <= kCount; ++expected) {
            while (!ring->try_pop(evt)) {
                llts::cpu_relax();
            }
            if (evt.header.seq != expected || evt.order_ref != expected * 3ULL ||
                evt.price_ticks != static_cast<int64_t>(expected * 7ULL)) {
                consumer_ok.store(false, std::memory_order_relaxed);
                break;
            }
        }
    });

    std::thread producer([&]() {
        for (uint64_t seq = 1; seq <= kCount; ++seq) {
            MarketDeltaEvent evt{};
            evt.header = make_header<MarketDeltaEvent>(seq, seq * 10, 1, FLAG_END_OF_PACKET);
            evt.order_ref = seq * 3ULL;
            evt.price_ticks = static_cast<int64_t>(seq * 7ULL);
            evt.qty = 100;
            while (!ring->try_push(evt)) {
                llts::cpu_relax();
            }
        }
    });

    producer.join();
    consumer.join();
    LLTS_EXPECT_TRUE(consumer_ok.load());
}

LLTS_TEST(TsanSpanningSpscMagicRingMixed64BAnd256BStress) {
    constexpr uint64_t kCount = 300'000;
    // 256 slots = 16KB = exact 1 page on Apple Silicon -> heavy wrap-around across mirror boundary!
    llts::memory::SpanningSpscRing ring(256, /*prefer_mirrored=*/true);
    LLTS_REQUIRE(ring.valid());
    LLTS_EXPECT_TRUE(ring.is_mirrored());

    std::atomic<bool> consumer_ok{true};

    std::thread consumer([&]() {
        for (uint64_t seq = 1; seq <= kCount; ++seq) {
            const EventHeader* hdr = nullptr;
            while ((hdr = ring.peek()) == nullptr) {
                llts::cpu_relax();
            }
            const bool expect_snap = (seq % 2 == 0);
            if (expect_snap) {
                if (hdr->slot_count != 4 ||
                    hdr->type != static_cast<uint16_t>(EventType::MARKET_BOOK5_SNAPSHOT) ||
                    hdr->seq != seq) {
                    consumer_ok.store(false, std::memory_order_relaxed);
                    break;
                }
                const auto* snap = reinterpret_cast<const MarketBook5Snapshot*>(hdr);
                if (!verify_snapshot_integrity(*snap)) {
                    consumer_ok.store(false, std::memory_order_relaxed);
                    break;
                }
            } else {
                if (hdr->slot_count != 1 ||
                    hdr->type != static_cast<uint16_t>(EventType::MARKET_DELTA) ||
                    hdr->seq != seq) {
                    consumer_ok.store(false, std::memory_order_relaxed);
                    break;
                }
                const auto* d = reinterpret_cast<const MarketDeltaEvent*>(hdr);
                if (d->order_ref != seq * 11ULL) {
                    consumer_ok.store(false, std::memory_order_relaxed);
                    break;
                }
            }
            ring.consume(hdr->slot_count);
        }
    });

    std::thread producer([&]() {
        for (uint64_t seq = 1; seq <= kCount; ++seq) {
            if (seq % 2 == 0) {
                const auto snap = build_verified_snapshot(seq);
                while (!ring.try_push(snap)) {
                    llts::cpu_relax();
                }
            } else {
                MarketDeltaEvent d{};
                d.header = make_header<MarketDeltaEvent>(seq, seq * 10, 1, FLAG_END_OF_PACKET);
                d.order_ref = seq * 11ULL;
                d.price_ticks = static_cast<int64_t>(seq);
                while (!ring.try_push(d)) {
                    llts::cpu_relax();
                }
            }
        }
    });

    producer.join();
    consumer.join();
    LLTS_EXPECT_TRUE(consumer_ok.load());
}

LLTS_TEST(TsanSpmcMultiConsumerWithDeliberateOverrun) {
    constexpr uint64_t kCount = 150'000;
    llts::memory::SpmcSequencedRing ring(256, /*prefer_mirrored=*/true);
    LLTS_REQUIRE(ring.valid());
    LLTS_EXPECT_TRUE(ring.is_mirrored());

    std::atomic<bool> producer_done{false};
    std::atomic<bool> integrity_ok{true};
    std::atomic<uint64_t> slow_overruns{0};
    std::atomic<uint64_t> total_reads{0};
    std::atomic<int> consumers_ready{0};

    constexpr int kNumConsumers = 4;  // 3 fast + 1 intentionally slow
    std::vector<std::thread> consumers;
    consumers.reserve(kNumConsumers);

    for (int cid = 0; cid < kNumConsumers; ++cid) {
        consumers.emplace_back([&, cid]() {
            auto cursor = ring.make_consumer_from_start();
            alignas(64) uint8_t buf[256];
            std::size_t out_bytes = 0;
            uint64_t last_seq = 0;
            consumers_ready.fetch_add(1, std::memory_order_release);

            while (true) {
                const auto st = ring.try_read(cursor, buf, sizeof(buf), out_bytes);
                if (st == llts::Status::OK) {
                    const auto* hdr = reinterpret_cast<const EventHeader*>(buf);
                    if (hdr->seq <= last_seq) {
                        integrity_ok.store(false, std::memory_order_relaxed);
                        break;
                    }
                    last_seq = hdr->seq;
                    if (hdr->type == static_cast<uint16_t>(EventType::MARKET_BOOK5_SNAPSHOT)) {
                        const auto* snap = reinterpret_cast<const MarketBook5Snapshot*>(buf);
                        if (out_bytes != 256 || !verify_snapshot_integrity(*snap)) {
                            integrity_ok.store(false, std::memory_order_relaxed);
                            break;
                        }
                    } else if (hdr->type == static_cast<uint16_t>(EventType::MARKET_DELTA)) {
                        const auto* d = reinterpret_cast<const MarketDeltaEvent*>(buf);
                        if (out_bytes != 64 || d->order_ref != hdr->seq * 17ULL) {
                            integrity_ok.store(false, std::memory_order_relaxed);
                            break;
                        }
                    } else {
                        integrity_ok.store(false, std::memory_order_relaxed);
                        break;
                    }
                    total_reads.fetch_add(1, std::memory_order_relaxed);

                    if (cid == 3) {
                        // Deliberately slow consumer: yield frequently so producer laps it.
                        std::this_thread::yield();
                    }
                } else if (st == llts::Status::OVERRUN) {
                    if (cid == 3) {
                        slow_overruns.fetch_add(1, std::memory_order_relaxed);
                    }
                    ring.seek_to_latest(cursor);
                } else if (st == llts::Status::QUEUE_EMPTY) {
                    if (producer_done.load(std::memory_order_acquire)) {
                        break;
                    }
                    llts::cpu_relax();
                } else {
                    integrity_ok.store(false, std::memory_order_relaxed);
                    break;
                }
            }
        });
    }

    std::thread producer([&]() {
        // Start barrier: in Release the producer could otherwise lap every consumer before it
        // has a cursor; they would then seek to the latest, see EMPTY + done, and read nothing.
        while (consumers_ready.load(std::memory_order_acquire) < kNumConsumers) {
            std::this_thread::yield();
        }
        for (uint64_t seq = 1; seq <= kCount; ++seq) {
            if (seq % 2 == 0) {
                ring.publish(build_verified_snapshot(seq));
            } else {
                MarketDeltaEvent d{};
                d.header = make_header<MarketDeltaEvent>(seq, seq * 10, 1, FLAG_END_OF_PACKET);
                d.order_ref = seq * 17ULL;
                d.price_ticks = static_cast<int64_t>(seq);
                ring.publish(d);
            }
        }
        producer_done.store(true, std::memory_order_release);
    });

    producer.join();
    for (auto& t : consumers) {
        t.join();
    }

    LLTS_EXPECT_TRUE(integrity_ok.load());
    LLTS_EXPECT_GT(total_reads.load(), 0ULL);
    // Slow consumer is expected to have safely detected overruns without any torn frame.
    LLTS_EXPECT_GE(slow_overruns.load(), 1ULL);
}

LLTS_TEST(TsanAsyncBinaryLoggerStress) {
    struct Ctx {
        std::atomic<uint64_t> seen{0};
    } ctx;

    auto sink = [](const llts::telemetry::LogRecord&, void* p) noexcept {
        static_cast<Ctx*>(p)->seen.fetch_add(1, std::memory_order_relaxed);
    };

    llts::telemetry::AsyncBinaryLogger<4096> logger(nullptr, sink, &ctx);
    logger.start();

    constexpr uint64_t kTotal = 50'000;
    for (uint64_t i = 1; i <= kTotal; ++i) {
        while (!logger.log(llts::telemetry::LogLevel::DEBUG, 2, i, "tsan_stress", i, 0, 0, 0, 1)) {
            std::this_thread::yield();
        }
    }
    logger.flush_wait();
    logger.stop();

    LLTS_EXPECT_EQ(ctx.seen.load(), kTotal);
    LLTS_EXPECT_EQ(logger.processed_count(), kTotal);
}

LLTS_TEST_MAIN()
