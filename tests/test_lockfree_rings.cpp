#include "tests/test_framework.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>

#include "llts/common/platform.hpp"
#include "llts/core/book_view.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/memory/mirrored_buffer.hpp"
#include "llts/memory/spmc_ring.hpp"
#include "llts/memory/spsc_ring.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/telemetry/async_binary_logger.hpp"

namespace {

llts::protocol::MarketBook5Snapshot make_snapshot(uint64_t seq, uint16_t flags) noexcept {
    using namespace llts::protocol;
    MarketBook5Snapshot snap{};
    snap.header = make_header<MarketBook5Snapshot>(seq, seq * 1000ULL, /*src_id=*/7, flags);
    snap.instrument_id = 42;
    snap.bid_levels = 5;
    snap.ask_levels = 5;
    snap.bid_valid_mask = 0x1F;
    snap.ask_valid_mask = 0x1F;
    snap.exchange_seq = 5000 + seq;
    snap.exchange_ts_ns = seq * 1000ULL + 55;
    snap.last_trade_price_ticks = 1'000'000 + static_cast<int64_t>(seq % 100) * 10;
    snap.last_trade_qty = 10 + static_cast<int64_t>(seq % 50);
    snap.total_volume = static_cast<int64_t>(seq * 25);
    snap.turnover_ticks = snap.total_volume * snap.last_trade_price_ticks;
    snap.open_interest = 12345;
    snap.reserved = 0;
    const int64_t mid = 1'000'000 + static_cast<int64_t>(seq % 500) * 100;
    for (int i = 0; i < 5; ++i) {
        snap.bids[i] = PriceQty{mid - (i + 1) * 10, 100 + i * 20 + static_cast<int64_t>(seq & 0xF)};
        snap.asks[i] = PriceQty{mid + (i + 1) * 10, 110 + i * 25 + static_cast<int64_t>(seq & 0xF)};
    }
    return snap;
}

llts::protocol::MarketDeltaEvent make_delta(uint64_t seq, uint16_t flags) noexcept {
    using namespace llts::protocol;
    MarketDeltaEvent evt{};
    evt.header = make_header<MarketDeltaEvent>(seq, seq * 500ULL, /*src_id=*/3, flags);
    evt.order_ref = 900000 + seq;
    evt.price_ticks = 999'000 + static_cast<int64_t>(seq % 50) * 10;
    evt.qty = 50 + static_cast<int64_t>(seq % 10);
    evt.exchange_ts_ns = seq * 500ULL + 12;
    evt.instrument_id = 42;
    evt.side = static_cast<uint8_t>((seq & 1) ? Side::BUY : Side::SELL);
    evt.action = static_cast<uint8_t>(MarketDeltaAction::TRADE);
    evt.level_idx = 0;
    evt.reserved = 0;
    return evt;
}

}  // namespace

static_assert(llts::ChannelConcept<llts::memory::SpscRingBuffer<llts::protocol::MarketDeltaEvent, 64>,
                                   llts::protocol::MarketDeltaEvent>);

LLTS_TEST(MirroredRingBufferDoubleMapping) {
    const std::size_t page_sz = llts::os_page_size();
    llts::memory::MirroredRingBuffer buf(page_sz, /*prefer_mirrored=*/true);
    LLTS_REQUIRE(buf.valid());
    LLTS_EXPECT_TRUE(buf.is_mirrored());
    LLTS_EXPECT_EQ(buf.byte_size(), page_sz);

    // Write a 256-byte MarketBook5Snapshot crossing the physical wrap boundary (start at page_sz - 64).
    const auto snap = make_snapshot(777, llts::protocol::FLAG_END_OF_PACKET);
    uint8_t* wrap_ptr = buf.data() + page_sz - 64;
    std::memcpy(wrap_ptr, &snap, sizeof(snap));

    // Verify first 64 bytes live at [page_sz - 64, page_sz) and remaining 192 bytes mirrored at [0, 192).
    llts::protocol::MarketBook5Snapshot reconstructed{};
    uint8_t* out = reinterpret_cast<uint8_t*>(&reconstructed);
    std::memcpy(out, buf.data() + page_sz - 64, 64);
    std::memcpy(out + 64, buf.data(), 192);
    LLTS_EXPECT_EQ(std::memcmp(&snap, &reconstructed, sizeof(snap)), 0);

    // Verify zero-copy contiguous read via mirror pointer matches bit-for-bit.
    const auto* direct = reinterpret_cast<const llts::protocol::MarketBook5Snapshot*>(wrap_ptr);
    LLTS_EXPECT_EQ(std::memcmp(&snap, direct, sizeof(snap)), 0);
}

LLTS_TEST(FixedSpscRingBasicAndWrap) {
    llts::memory::SpscRingBuffer<uint64_t, 16> ring;
    LLTS_EXPECT_EQ(ring.capacity(), 16U);
    LLTS_EXPECT_EQ(ring.producer_epoch(), 1ULL);
    LLTS_EXPECT_EQ(ring.bump_producer_epoch(), 2ULL);

    llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);
    for (uint64_t round = 0; round < 100; ++round) {
        for (uint64_t i = 0; i < 16; ++i) {
            LLTS_EXPECT_TRUE(ring.try_push(round * 100 + i));
        }
        LLTS_EXPECT_FALSE(ring.try_push(999999));
        for (uint64_t i = 0; i < 16; ++i) {
            uint64_t out = 0;
            LLTS_EXPECT_TRUE(ring.try_pop(out));
            LLTS_EXPECT_EQ(out, round * 100 + i);
        }
        uint64_t dummy = 0;
        LLTS_EXPECT_FALSE(ring.try_pop(dummy));
    }
    LLTS_EXPECT_EQ(strict_guard.allocs_since_enter(), 0ULL);
}

LLTS_TEST(SpanningSpscWrapStressMagicAndFallback) {
    // 256 slots * 64B = 16384B (exact 1 page on Apple Silicon -> Magic Ring active!).
    for (bool prefer_mirrored : {true, false}) {
        llts::memory::SpanningSpscRing ring(256, prefer_mirrored);
        LLTS_REQUIRE(ring.valid());
        LLTS_EXPECT_EQ(ring.is_mirrored(), prefer_mirrored);
        LLTS_EXPECT_EQ(ring.schema_hash(), llts::protocol::kSchemaHash);

        llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);
        // Mix 1-slot (64B) and 4-slot (256B) events so every possible wrap alignment (253, 254, 255)
        // is exercised hundreds of times!
        for (uint64_t seq = 1; seq <= 20'000; ++seq) {
            const bool is_snap = (seq % 3 != 0);  // 2/3 snapshots (4 slots), 1/3 deltas (1 slot)
            if (is_snap) {
                const auto expected = make_snapshot(seq, llts::protocol::FLAG_END_OF_PACKET);
                LLTS_REQUIRE(ring.try_push(expected));
                const auto* hdr = ring.peek();
                LLTS_REQUIRE(hdr != nullptr);
                LLTS_EXPECT_EQ(hdr->slot_count, 4U);
                LLTS_EXPECT_EQ(
                    hdr->type,
                    static_cast<uint16_t>(llts::protocol::EventType::MARKET_BOOK5_SNAPSHOT));
                const auto* got =
                    reinterpret_cast<const llts::protocol::MarketBook5Snapshot*>(hdr);
                LLTS_EXPECT_EQ(std::memcmp(&expected, got, sizeof(expected)), 0);
                ring.consume(hdr->slot_count);
            } else {
                const auto expected = make_delta(seq, llts::protocol::FLAG_END_OF_PACKET);
                LLTS_REQUIRE(ring.try_push(expected));
                const auto* hdr = ring.peek();
                LLTS_REQUIRE(hdr != nullptr);
                LLTS_EXPECT_EQ(hdr->slot_count, 1U);
                LLTS_EXPECT_EQ(hdr->type,
                               static_cast<uint16_t>(llts::protocol::EventType::MARKET_DELTA));
                const auto* got = reinterpret_cast<const llts::protocol::MarketDeltaEvent*>(hdr);
                LLTS_EXPECT_EQ(std::memcmp(&expected, got, sizeof(expected)), 0);
                ring.consume(hdr->slot_count);
            }
        }
        LLTS_EXPECT_EQ(strict_guard.allocs_since_enter(), 0ULL);
    }
}

LLTS_TEST(BookViewAntiTornBookAndFiveLevelOverwrite) {
    using namespace llts::protocol;
    llts::core::BookView book;
    book.reset(42);

    int callbacks = 0;
    auto on_book = [&](const llts::core::BookView& b) noexcept {
        ++callbacks;
        // Strategy must NEVER observe a crossed/torn book inside on_book().
        LLTS_EXPECT_TRUE(b.is_consistent());
    };

    // Multi-event atomic batch with FLAG_BATCH_CONT: on_book MUST NOT fire mid-batch!
    MarketDeltaEvent d1{};
    d1.header = make_header<MarketDeltaEvent>(1, 100, 1, FLAG_BATCH_CONT);
    d1.instrument_id = 42;
    d1.side = static_cast<uint8_t>(Side::BUY);
    d1.action = static_cast<uint8_t>(MarketDeltaAction::ADD);
    d1.price_ticks = 1'000'000;
    d1.qty = 50;
    book.apply_delta(d1, on_book);
    LLTS_EXPECT_EQ(callbacks, 0);
    LLTS_EXPECT_TRUE(book.is_in_batch());

    // Second event temporarily crosses book if observed prematurely, still FLAG_BATCH_CONT:
    MarketDeltaEvent d2{};
    d2.header = make_header<MarketDeltaEvent>(2, 100, 1, FLAG_BATCH_CONT);
    d2.instrument_id = 42;
    d2.side = static_cast<uint8_t>(Side::SELL);
    d2.action = static_cast<uint8_t>(MarketDeltaAction::ADD);
    d2.price_ticks = 1'000'000;
    d2.qty = 30;
    book.apply_delta(d2, on_book);
    LLTS_EXPECT_EQ(callbacks, 0);

    // Third event resolves the cross and sets FLAG_END_OF_PACKET -> triggers on_book once!
    MarketDeltaEvent d3{};
    d3.header = make_header<MarketDeltaEvent>(3, 100, 1, FLAG_END_OF_PACKET);
    d3.instrument_id = 42;
    d3.side = static_cast<uint8_t>(Side::SELL);
    d3.action = static_cast<uint8_t>(MarketDeltaAction::DELETE);
    d3.price_ticks = 1'000'000;
    d3.qty = 30;
    book.apply_delta(d3, on_book);
    LLTS_EXPECT_EQ(callbacks, 1);
    LLTS_EXPECT_FALSE(book.is_in_batch());

    // Now test MarketBook5Snapshot with FLAG_BATCH_CONT (suppressed) followed by FLAG_END_OF_PACKET.
    auto snap_cont = make_snapshot(10, FLAG_BATCH_CONT);
    book.apply_book5_snapshot(snap_cont, on_book);
    LLTS_EXPECT_EQ(callbacks, 1);  // still suppressed during BATCH_CONT!

    auto snap_eop = make_snapshot(11, FLAG_END_OF_PACKET);
    book.apply_book5_snapshot(snap_eop, on_book);
    LLTS_EXPECT_EQ(callbacks, 2);
    LLTS_EXPECT_EQ(book.bid_levels(), 5U);
    LLTS_EXPECT_EQ(book.ask_levels(), 5U);
    LLTS_EXPECT_EQ(book.best_bid_price(), snap_eop.bids[0].price_ticks);
    LLTS_EXPECT_EQ(book.best_ask_price(), snap_eop.asks[0].price_ticks);
    LLTS_EXPECT_EQ(book.total_volume(), snap_eop.total_volume);
    LLTS_EXPECT_TRUE(book.is_consistent());
}

LLTS_TEST(SpmcRingMultiConsumerOverrunAndEpoch) {
    llts::memory::SpmcSequencedRing ring(256, /*prefer_mirrored=*/true);
    LLTS_REQUIRE(ring.valid());
    LLTS_EXPECT_TRUE(ring.is_mirrored());

    auto fast_cur = ring.make_consumer_from_start();
    auto slow_cur = ring.make_consumer_from_start();

    alignas(64) uint8_t buf[256];
    std::size_t out_bytes = 0;

    // Publish 300 4-slot snapshots (1200 slots > 256 capacity) while fast_cur keeps up
    // and slow_cur lags behind -> slow_cur MUST detect overrun, producer NEVER blocks!
    for (uint64_t seq = 1; seq <= 300; ++seq) {
        const auto snap = make_snapshot(seq, llts::protocol::FLAG_END_OF_PACKET);
        ring.publish(snap);

        const auto st = ring.try_read(fast_cur, buf, sizeof(buf), out_bytes);
        LLTS_REQUIRE(st == llts::Status::OK);
        LLTS_EXPECT_EQ(out_bytes, sizeof(snap));
        LLTS_EXPECT_EQ(std::memcmp(&snap, buf, sizeof(snap)), 0);
    }

    // Slow consumer must report OVERRUN and cleanly resync via seek_to_latest().
    const auto slow_st = ring.try_read(slow_cur, buf, sizeof(buf), out_bytes);
    LLTS_EXPECT_EQ(slow_st, llts::Status::OVERRUN);
    LLTS_EXPECT_EQ(slow_cur.overrun_count, 1ULL);
    ring.seek_to_latest(slow_cur);
    LLTS_EXPECT_EQ(ring.try_read(slow_cur, buf, sizeof(buf), out_bytes), llts::Status::QUEUE_EMPTY);

    // Publish one more event and confirm slow_cur reads it cleanly after resync.
    const auto next_snap = make_snapshot(301, llts::protocol::FLAG_END_OF_PACKET);
    ring.publish(next_snap);
    LLTS_EXPECT_EQ(ring.try_read(slow_cur, buf, sizeof(buf), out_bytes), llts::Status::OK);
    LLTS_EXPECT_EQ(std::memcmp(&next_snap, buf, sizeof(next_snap)), 0);

    // Bump producer epoch -> consumers must detect EPOCH_CHANGED.
    LLTS_EXPECT_EQ(ring.bump_producer_epoch(), 2ULL);
    LLTS_EXPECT_EQ(ring.try_read(fast_cur, buf, sizeof(buf), out_bytes),
                   llts::Status::EPOCH_CHANGED);
}

LLTS_TEST(AsyncBinaryLoggerHotPathZeroAlloc) {
    struct SinkState {
        std::atomic<uint64_t> count{0};
        std::atomic<uint64_t> sum_a0{0};
        std::atomic<uint32_t> last_seq{0};
        std::atomic<bool> ordered{true};
    } state;

    auto sink = [](const llts::telemetry::LogRecord& rec, void* ctx) noexcept {
        auto* s = static_cast<SinkState*>(ctx);
        const uint32_t prev = s->last_seq.load(std::memory_order_relaxed);
        if (rec.seq <= prev) {
            s->ordered.store(false, std::memory_order_relaxed);
        }
        s->last_seq.store(rec.seq, std::memory_order_relaxed);
        s->sum_a0.fetch_add(rec.arg0, std::memory_order_relaxed);
        s->count.fetch_add(1, std::memory_order_relaxed);
    };

    llts::telemetry::AsyncBinaryLogger<2048> logger(nullptr, sink, &state);
    logger.start();

    constexpr uint64_t kCount = 1000;
    {
        llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);
        for (uint64_t i = 1; i <= kCount; ++i) {
            LLTS_EXPECT_TRUE(logger.log(llts::telemetry::LogLevel::INFO, 1, i * 100,
                                        "order_event", i, 2, 3, 4, 4, -7));
        }
        LLTS_EXPECT_EQ(strict_guard.allocs_since_enter(), 0ULL);
    }

    logger.flush_wait();
    logger.stop();

    LLTS_EXPECT_EQ(logger.dropped_count(), 0ULL);
    LLTS_EXPECT_EQ(logger.processed_count(), kCount);
    LLTS_EXPECT_EQ(state.count.load(), kCount);
    LLTS_EXPECT_EQ(state.sum_a0.load(), (kCount * (kCount + 1)) / 2);
    LLTS_EXPECT_TRUE(state.ordered.load());
}

LLTS_TEST_MAIN()
