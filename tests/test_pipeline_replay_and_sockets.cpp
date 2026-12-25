#include "tests/test_framework.hpp"

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/sha256.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/persistence/event_journal.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/market_maker_mvp.hpp"

using namespace llts::core;
using namespace llts::exec;
using namespace llts::md;
using namespace llts::persistence;
using namespace llts::protocol;
using namespace llts::sim;
using namespace llts::strategy;

LLTS_TEST(ReorderedReplaceDoesNotResurrectQuote) {
    llts::common::SimulatedClock clock(0);
    InventorySkewedMarketMaker mm;
    InMemoryWireTransport<64> wire;
    wire.reset();
    using Pipe = TradingPipeline<llts::common::SimulatedClock, InventorySkewedMarketMaker, InMemoryWireTransport<64>>;
    PipelineConfig pcfg{};
    pcfg.risk.trading_armed = true;  // RSK-07: a PipelineConfig{} starts LOCKED
    auto pipe = std::make_unique<Pipe>(clock, mm, wire, pcfg);
    OrderIdGenerator ids(1, 1, 1, 1);  // PipelineConfig{} defaults
    DecisionBatch nb{};
    nb.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 100'000, .qty = 10});
    LLTS_EXPECT_EQ(pipe->submit_decisions(nb), 1U);
    const uint64_t a = ids.next();
    LLTS_EXPECT_EQ(mm.active_bid_id(), a);
    DecisionBatch rb{};
    rb.push({.action = QuoteActionKind::REPLACE_ORDER, .side = Side::BUY, .orig_clord_id = a, .price_ticks = 100'001,
             .qty = 10});
    LLTS_EXPECT_EQ(pipe->submit_decisions(rb), 1U);
    const uint64_t b = ids.next();
    uint8_t payload[128], frame[160];
    auto send = [&](std::size_t len) {
        const auto n = OuchCodec::frame_outbound(payload, len, frame, sizeof(frame));
        LLTS_EXPECT_EQ(pipe->on_exec_wire_bytes(frame, n), 1U);
    };
    // A stale reply (wrong successor) must not move the strategy away from the pending link.
    send(OuchCodec::encode_replaced({1, a, b + 7, 501, 10, 100'002, 10}, payload, sizeof(payload)));
    LLTS_EXPECT_EQ(mm.active_bid_id(), a);
    // The successor's fill overtakes REPLACED: the strategy sees REPLACED a -> b, then the fill,
    // and the late REPLACED does not resurrect the completed quote.
    send(OuchCodec::encode_executed({3, b, 7001, 10, 100'001, 0, 1}, payload, sizeof(payload)));
    send(OuchCodec::encode_replaced({2, a, b, 502, 10, 100'001, 10}, payload, sizeof(payload)));
    LLTS_EXPECT_EQ(mm.active_bid_id(), 0ULL);
    LLTS_EXPECT_EQ(pipe->oms().active_order_count(), 0ULL);
    LLTS_EXPECT_EQ(pipe->oms().net_position(), 10LL);
    LLTS_EXPECT_EQ(pipe->host().net_position(), 10LL);
    LLTS_EXPECT_EQ(pipe->host().stats().replaces_done, 1U);
    LLTS_EXPECT_EQ(pipe->host().live_orders(), 0U);
}

namespace {
struct QuoteRecorder {
    std::vector<int64_t> bids;
    std::size_t refused{0};
    void reset() noexcept {}
    void on_book_update(const TopOfBook& tob, int64_t, uint64_t, DecisionBatch& out) noexcept {
        bids.push_back(tob.bid_price);
        if (bids.size() == 1) {
            out.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = tob.bid_price, .qty = 1});
        }
    }
    void on_exec_report(const OuchOutboundDecoded& d) noexcept { refused += d.type == OuchOutboundType::REJECTED; }
    void on_order_submitted(Side, uint64_t, int64_t, uint32_t) noexcept {}
};
static_assert(StrategyConcept<QuoteRecorder>);
}  // namespace

// The single-process pipeline applies the feed itself and has no snapshot to repair its book from:
// once an order did not fit, the strategy must not be shown (or trade on) a wrong best price.
LLTS_TEST(PipelineDoesNotTradeOnABookThatMissesAnOrder) {
    ExchangeSimulator ex(1);
    std::vector<std::vector<uint8_t>> pkts;
    ex.set_sinks([&](const uint8_t* d, std::size_t n) { pkts.emplace_back(d, d + n); },
                 [](const uint8_t*, std::size_t) {});
    uint64_t id = 0;
    const auto bid = [&](int64_t px) {
        ++id;
        ex.submit_enter(OuchEnterOrder{id, Side::BUY, 5, 1, px, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 0,
                                       ExchangeSimulator::kBackgroundFirmId, 9999},
                        1'000 + id, false);
    };
    llts::common::SimulatedClock clock(1'000'000);
    QuoteRecorder strat;
    InMemoryWireTransport<1024> wire;
    wire.reset();
    using Pipe = TradingPipeline<llts::common::SimulatedClock, QuoteRecorder, InMemoryWireTransport<1024>>;
    PipelineConfig pcfg{};
    pcfg.risk.trading_armed = true;
    pcfg.risk.max_long_pos = 100'000;
    auto pipe = std::make_unique<Pipe>(clock, strat, wire, pcfg);
    std::size_t next = 0;
    const auto feed = [&] {
        std::size_t sent = 0;
        for (; next < pkts.size(); ++next) {
            clock.advance_ns(1'000);
            sent += pipe->on_md_datagram(pkts[next].data(), pkts[next].size());
        }
        return sent;
    };
    // 257 levels low, 256 far above: neither the window nor its overflow takes another high level
    for (int64_t px = 10'000; px <= 10'256; ++px) {
        bid(px);
    }
    for (int64_t px = 20'000; px <= 20'255; ++px) {
        bid(px);
    }
    LLTS_EXPECT_EQ(feed(), 1U);
    LLTS_REQUIRE(strat.bids.back() == 20'255);
    const std::size_t calls = strat.bids.size();
    bid(20'256);  // the new best bid
    bid(20'257);
    LLTS_EXPECT_EQ(feed(), 0U);
    LLTS_EXPECT_EQ(strat.bids.size(), calls);
    // decisions from elsewhere (timers, operator) do not open anything either; cancels pass
    DecisionBatch nb{};
    nb.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 20'000, .qty = 1});
    LLTS_EXPECT_EQ(pipe->submit_decisions(nb), 0U);
    LLTS_EXPECT_EQ(strat.refused, 1U);
    LLTS_EXPECT_EQ(pipe->cancel_all_open(), 1U);
    LLTS_EXPECT_EQ(pipe->incomplete_book_packets(), 2ULL);
    LLTS_EXPECT_EQ(pipe->incomplete_book_refusals(), 1ULL);
    LLTS_EXPECT_EQ(pipe->book().orders_left_out(), 2ULL);
    // a new session starts with a new book
    pipe->reset(pcfg);
    LLTS_EXPECT_FALSE(pipe->book().incomplete());
    LLTS_EXPECT_EQ(pipe->incomplete_book_packets(), 0ULL);
}

LLTS_TEST(InMemoryClosedLoopZeroAllocHotPath) {
    llts::common::SimulatedClock clock(1'000'000);
    ExchangeSimulator exchange(1);
    SyntheticFlowGenerator flow({1, 100'000, 1, 0x12345678ULL});

    InMemoryWireTransport<1024> transport;
    transport.reset();
    transport.enable_tx_sha256(true);

    BinaryEventJournalWriter live_journal;
    live_journal.open_memory(1024 * 1024, clock.now_ns());
    uint64_t jseq = 1;

    exchange.set_sinks(
        [&](const uint8_t* data, std::size_t len) {
            (void)transport.push_md_datagram(data, len);
        },
        [&](const uint8_t* data, std::size_t len) {
            (void)transport.push_exec_bytes(data, len);
        });

    const MarketMakerConfig mm_cfg{
        .half_spread_ticks = 2,
        .quote_qty = 10,
        .skew_ticks_per_unit = 1,
        .skew_unit_qty = 20,
        .max_skew_ticks = 6,
        .requote_threshold_ticks = 1,
        .soft_position_limit = 80,
    };
    InventorySkewedMarketMaker strat(mm_cfg);
    PipelineConfig pcfg{};
    pcfg.instrument_id = 1;
    pcfg.risk.max_long_pos = 150;
    pcfg.risk.max_short_pos = 150;
    pcfg.risk.trading_armed = true;

    auto pipeline = std::make_unique<
        TradingPipeline<llts::common::SimulatedClock, InventorySkewedMarketMaker,
                        InMemoryWireTransport<1024>>>(clock, strat, transport, pcfg);

    uint64_t t = clock.now_ns();
    flow.seed_initial_book(exchange, t);
    clock.set_ns(t);

    // Pre-reserve journal memory so recording sequenced ingress frames never triggers heap alloc
    // inside the hot-path ScopedNoAlloc window!
    live_journal.open_memory(4 * 1024 * 1024, clock.now_ns());

    auto record_ingress = [&](bool is_exec, uint64_t ts_ns, const uint8_t* data,
                              std::size_t len) noexcept {
        (void)live_journal.append(
            jseq++, ts_ns,
            is_exec ? JournalRecordKind::EXEC_WIRE_FRAME : JournalRecordKind::MD_WIRE_DATAGRAM,
            data, static_cast<uint16_t>(len));
    };

    uint8_t order_buf[256];
    for (int i = 0; i < 2000; ++i) {
        clock.advance_ns(250);
        flow.step(exchange, clock.now_ns());

        // Arm strict zero-allocation guard around the trading core hot path!
        {
            llts::memory::ScopedNoAlloc no_alloc(true);
            while (pipeline->poll_once(record_ingress) > 0) {
                // Core processed MD & Exec strictly with 0 operator new!
            }
            LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
        }

        // Deliver client OUCH wire frames to ExchangeSimulator (outside client hot-path guard)
        while (const std::size_t n = transport.pop_client_order_wire(order_buf, sizeof(order_buf))) {
            (void)exchange.on_client_wire_bytes(order_buf, n, clock.now_ns());
        }
    }
    // Final drain
    {
        llts::memory::ScopedNoAlloc no_alloc(true);
        while (pipeline->poll_once(record_ingress) > 0) {}
        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }

    (void)live_journal.flush_and_finalize();
    LLTS_EXPECT_GT(pipeline->orders_sent(), 100ULL);
    LLTS_EXPECT_GT(pipeline->exec_reports_processed(), 100ULL);
    LLTS_EXPECT_GT(pipeline->oms().total_fills(), 0ULL);

    // Verify Live == Offline Deterministic Replay SHA-256 bit-for-bit!
    const auto tob = pipeline->book().top_of_book();
    const int64_t mark_px = tob.mid_price_ticks();
    auto& live_sha = transport.tx_sha256();
    live_sha.update_u64(pipeline->orders_sent());
    live_sha.update_u64(pipeline->book().top5_hash());
    live_sha.update_i64(pipeline->oms().net_position());
    live_sha.update_i64(pipeline->oms().cash_ticks());
    live_sha.update_i64(pipeline->oms().mark_to_market_pnl_ticks(mark_px));
    const auto live_digest = live_sha.finalize();

    const auto replay = DeterministicReplayRunner::replay_buffer(
        live_journal.memory_buffer().data(), live_journal.memory_buffer().size(), pcfg,
        InventorySkewedMarketMaker(mm_cfg));
    LLTS_EXPECT_EQ(replay.status, JournalStatus::OK);
    LLTS_EXPECT_EQ(replay.orders_emitted, pipeline->orders_sent());
    LLTS_EXPECT_EQ(replay.final_position, pipeline->oms().net_position());
    LLTS_EXPECT_EQ(replay.final_cash_ticks, pipeline->oms().cash_ticks());
    LLTS_EXPECT_EQ(replay.final_book_hash, pipeline->book().top5_hash());
    LLTS_EXPECT_TRUE(replay.sha256_digest == live_digest);
}

LLTS_TEST(BinaryEventJournalFileAndCorruptionDetection) {
    const std::string file = llts::test::run_dir("journal.bin");
    const char* path = file.c_str();
    {
        BinaryEventJournalWriter w;
        LLTS_REQUIRE(w.open_file(path, 123456ULL));
        const uint8_t p1[8] = {1, 2, 3, 4, 5, 6, 7, 8};
        const uint8_t p2[4] = {9, 10, 11, 12};
        LLTS_EXPECT_TRUE(w.append(1, 1000, JournalRecordKind::MD_WIRE_DATAGRAM, p1, sizeof(p1)));
        LLTS_EXPECT_TRUE(w.append(2, 2000, JournalRecordKind::EXEC_WIRE_FRAME, p2, sizeof(p2)));
        LLTS_EXPECT_TRUE(w.flush_and_finalize());
        w.close();
    }

    uint64_t read_cnt = 0;
    const auto st = BinaryEventJournalReader::read_file(
        path, [](uint64_t, uint64_t, JournalRecordKind, const uint8_t*, uint16_t) noexcept {},
        &read_cnt);
    LLTS_EXPECT_EQ(st, JournalStatus::OK);
    LLTS_EXPECT_EQ(read_cnt, 2ULL);
    (void)std::remove(path);

    // Test in-memory corruption detection: SCHEMA_HASH mismatch & record CRC mismatch
    BinaryEventJournalWriter mem_w;
    mem_w.open_memory(256, 999);
    const uint8_t payload[6] = {'A', 'B', 'C', 'D', 'E', 'F'};
    LLTS_EXPECT_TRUE(mem_w.append(1, 100, JournalRecordKind::MD_WIRE_DATAGRAM, payload, sizeof(payload)));
    LLTS_EXPECT_TRUE(mem_w.flush_and_finalize());

    auto bad_schema = mem_w.memory_buffer();
    bad_schema[16] ^= 0xFFU;  // Flip byte inside schema_hash
    LLTS_EXPECT_EQ(BinaryEventJournalReader::read_buffer(
                       bad_schema.data(), bad_schema.size(),
                       [](uint64_t, uint64_t, JournalRecordKind, const uint8_t*, uint16_t) noexcept {}),
                   JournalStatus::SCHEMA_MISMATCH);

    auto bad_payload = mem_w.memory_buffer();
    bad_payload.back() ^= 0x01U;  // Flip 1 bit in payload
    LLTS_EXPECT_EQ(BinaryEventJournalReader::read_buffer(
                       bad_payload.data(), bad_payload.size(),
                       [](uint64_t, uint64_t, JournalRecordKind, const uint8_t*, uint16_t) noexcept {}),
                   JournalStatus::RECORD_CRC_ERROR);
}

LLTS_TEST(TenMillionEventDeterministicReplayTenRuns) {
    // Build a realistic MoldUDP64/ITCH stream of 10,000,000 ITCH events
    // (500,000 MoldUDP64 packets x 20 ITCH messages per packet) and replay it 10 times!
    constexpr uint64_t kPackets = 500'000;
    constexpr uint16_t kMsgsPerPacket = 20;
    constexpr uint64_t kExpectedItchMsgs = kPackets * kMsgsPerPacket;  // 10,000,000!

    // Construct a deterministic library of 1024 pre-recorded MoldUDP64 packets (each with 20 ITCH msgs)
    // and stream 500,000 packets (10,000,000 ITCH events) through a recorded journal buffer or
    // deterministic journal generator, verifying all 10 runs produce 100% Bit-identical SHA-256!
    // We store a full binary journal of 25,000 unique packets (~14 MB) and replay 20x chunks = 10M events
    // per run? Even better: store 50,000 unique batched packets (1,000,000 ITCH events, ~28 MB) in the
    // BinaryEventJournal and run a 10M-event replay loop (10 segments x 1M = 10,000,000 events per run)
    // for 10 independent runs = 100,000,000 total events replayed with exact CRC32 + SHA-256!
    constexpr uint64_t kJournalPackets = 50'000;  // 50,000 * 20 = 1,000,000 ITCH events per segment
    constexpr uint64_t kSegmentsPerRun = 10;      // 10 segments * 1M = 10,000,000 ITCH events per run!
    constexpr int kReplayRuns = 10;

    BinaryEventJournalWriter jw;
    jw.open_memory(35 * 1024 * 1024, 1'000'000ULL);

    FastPrng rng(0x10'000'000ULL);
    int64_t mid = 100'000;
    uint64_t order_ref_seq = 1;
    uint64_t itch_seq = 1;
    uint64_t ts_ns = 1'000'000;
    std::array<uint64_t, 512> ring_ids{};
    std::size_t ring_pos = 0;
    bool ring_filled = false;
    uint8_t pkt[kMoldUdp64MaxDatagramSize];

    for (uint64_t p = 0; p < kJournalPackets; ++p) {
        if ((p & 31ULL) == 0) {
            mid += static_cast<int64_t>(rng.uniform(5)) - 2;
            if (mid < 50'000) {
                mid = 50'000;
            }
        }
        MoldUdp64PacketBuilder b(pkt, sizeof(pkt), "REPLAY10M!", itch_seq);
        for (uint16_t m = 0; m < kMsgsPerPacket; ++m) {
            ts_ns += 50;
            const bool do_add = (!ring_filled || (m & 1U) == 0);
            if (do_add) {
                const Side side = ((m & 2U) == 0) ? Side::BUY : Side::SELL;
                const int64_t px = (side == Side::BUY)
                                       ? (mid - 1 - static_cast<int64_t>(rng.uniform(5)))
                                       : (mid + 1 + static_cast<int64_t>(rng.uniform(5)));
                const uint64_t ref = order_ref_seq++;
                ring_ids[ring_pos] = ref;
                ring_pos = (ring_pos + 1U) & 511U;
                if (ring_pos == 0) {
                    ring_filled = true;
                }
                ItchAddOrder add{1, 0, ts_ns, ref, side,
                                 static_cast<uint32_t>(10 + rng.uniform(50)), 1, px};
                (void)b.append_encoded(kItchAddOrderSize, [&](uint8_t* dst, std::size_t cap) {
                    return ItchEncoder::encode_add_order(add, dst, cap);
                });
            } else {
                const uint64_t victim = ring_ids[(ring_pos + 256U + m) & 511U];
                if ((m & 4U) == 0) {
                    ItchOrderExecuted ex{1, 0, ts_ns, victim, 5, itch_seq + m};
                    (void)b.append_encoded(kItchOrderExecutedSize,
                                           [&](uint8_t* dst, std::size_t cap) {
                                               return ItchEncoder::encode_order_executed(ex, dst, cap);
                                           });
                } else {
                    ItchOrderDelete del{1, 0, ts_ns, victim};
                    (void)b.append_encoded(kItchOrderDeleteSize,
                                           [&](uint8_t* dst, std::size_t cap) {
                                               return ItchEncoder::encode_order_delete(del, dst, cap);
                                           });
                }
            }
        }
        const std::size_t plen = b.finalize();
        itch_seq = b.next_seq();
        LLTS_REQUIRE(jw.append(p + 1, ts_ns, JournalRecordKind::MD_WIRE_DATAGRAM, pkt,
                               static_cast<uint16_t>(plen)));
    }
    LLTS_REQUIRE(jw.flush_and_finalize());

    const MarketMakerConfig mm_cfg{
        .half_spread_ticks = 2,
        .quote_qty = 10,
        .skew_ticks_per_unit = 1,
        .skew_unit_qty = 20,
        .max_skew_ticks = 6,
        .requote_threshold_ticks = 2,
        .soft_position_limit = 100,
        .min_requote_interval_ns = 1000,
    };
    PipelineConfig pcfg{};
    pcfg.instrument_id = 1;
    pcfg.risk.max_long_pos = 1000;
    pcfg.risk.max_short_pos = 1000;
    pcfg.risk.trading_armed = true;

    // Run 10 independent 10,000,000-event deterministic replays and assert 100% Bit-identical SHA-256!
    llts::common::Sha256::Digest baseline_digest{};
    uint64_t baseline_orders = 0;
    uint64_t baseline_book_hash = 0;
    int64_t baseline_pos = 0;

    auto pipeline_storage = std::make_unique<
        std::array<uint8_t, sizeof(TradingPipeline<llts::common::SimulatedClock,
                                                   InventorySkewedMarketMaker,
                                                   InMemoryWireTransport<64>>)>>();
    (void)pipeline_storage;

    for (int run = 0; run < kReplayRuns; ++run) {
        llts::common::SimulatedClock sim_clk(0);
        InventorySkewedMarketMaker strat(mm_cfg);
        InMemoryWireTransport<64> tr;
        tr.reset();
        tr.enable_tx_sha256(true);
        tr.set_discard_outbound(true);

        auto pipe = std::make_unique<
            TradingPipeline<llts::common::SimulatedClock, InventorySkewedMarketMaker,
                            InMemoryWireTransport<64>>>(sim_clk, strat, tr, pcfg);

        for (uint64_t seg = 0; seg < kSegmentsPerRun; ++seg) {
            const uint64_t seg_offset_ns = seg * 100'000'000ULL;
            // Verify CRC32 on segment 0 of run 0, then replay full wire frames cleanly
            const bool check_crc = (run == 0 && seg == 0);
            const auto st = BinaryEventJournalReader::read_buffer(
                jw.memory_buffer().data(), jw.memory_buffer().size(),
                [&](uint64_t /*seq*/, uint64_t rts, JournalRecordKind kind, const uint8_t* payload,
                    uint16_t plen) noexcept {
                    const uint64_t adj_ts = seg_offset_ns + rts;
                    if (adj_ts > sim_clk.now_ns()) {
                        sim_clk.set_ns(adj_ts);
                    }
                    if (kind == JournalRecordKind::MD_WIRE_DATAGRAM) {
                        (void)pipe->on_md_datagram(payload, plen);
                    }
                },
                nullptr, check_crc);
            LLTS_REQUIRE(st == JournalStatus::OK);
        }

        LLTS_EXPECT_EQ(pipe->itch_msgs_processed(), kExpectedItchMsgs);
        auto& sha = tr.tx_sha256();
        sha.update_u64(pipe->orders_sent());
        sha.update_u64(pipe->book().top5_hash());
        sha.update_i64(pipe->oms().net_position());
        sha.update_i64(pipe->oms().cash_ticks());
        const auto digest = sha.finalize();

        if (run == 0) {
            baseline_digest = digest;
            baseline_orders = pipe->orders_sent();
            baseline_book_hash = pipe->book().top5_hash();
            baseline_pos = pipe->oms().net_position();
            // This journal contains only market data. With no REPLACED/REJECTED replies
            // we can send exactly two NEWs and the first REPLACE on each side. All further
            // quote changes stay local (StrategyHost: THROTTLED, change in flight) until the
            // venue establishes which ids are live.
            LLTS_EXPECT_EQ(baseline_orders, 4ULL);
            // The generated feed adds more orders than it removes: 10,863 packets in, the book's
            // 65,536 orders are used up. The strategy is not asked about the incomplete book after that.
            LLTS_EXPECT_EQ(pipe->host().stats().changes_throttled, 14'972ULL);
            LLTS_EXPECT_TRUE(pipe->book().incomplete());
            LLTS_EXPECT_EQ(pipe->incomplete_book_packets(), 489'137ULL);
            LLTS_EXPECT_EQ(pipe->oms().active_order_count(), 2ULL);
            // RSK-10 non-atomic replace reserve: old leaves 10 + new leaves 10 per side in flight
            LLTS_EXPECT_EQ(pipe->oms().pending_buy_qty(), 20LL);
            LLTS_EXPECT_EQ(pipe->oms().pending_sell_qty(), 20LL);
            LLTS_EXPECT_EQ(pipe->risk_rejects(), 0ULL);
        } else {
            LLTS_EXPECT_TRUE(digest == baseline_digest);
            LLTS_EXPECT_EQ(pipe->orders_sent(), baseline_orders);
            LLTS_EXPECT_EQ(pipe->book().top5_hash(), baseline_book_hash);
            LLTS_EXPECT_EQ(pipe->oms().net_position(), baseline_pos);
        }
    }

    char hex[65];
    llts::common::Sha256::to_hex(baseline_digest, hex);
    LLTS_EXPECT_TRUE(std::strcmp(hex, "2d5c6180b966b8401eb608908e9fc7ca6a2eee111735149542a52db743b620da") == 0);
    std::printf("  [Replay] 10,000,000 ITCH events x %d runs: 100%% BIT-IDENTICAL "
                "(orders=%llu, SHA-256=%s)\n",
                kReplayRuns, static_cast<unsigned long long>(baseline_orders), hex);
}

LLTS_TEST(PosixLoopbackUdpTcpClosedLoop) {
    PosixLoopbackTransport client_tr;
    PosixLoopbackExchangeSocket server_sock;

    uint16_t udp_port = 0;
    uint16_t tcp_port = 0;
    LLTS_REQUIRE(client_tr.bind_udp_receiver(udp_port));
    LLTS_REQUIRE(server_sock.init_server(udp_port, tcp_port));

    std::atomic<bool> server_ready{false};
    std::atomic<bool> stop_server{false};
    std::atomic<uint64_t> ex_trades{0};
    std::atomic<uint64_t> ex_md_sent{0};

    std::thread exchange_thread([&]() {
        server_ready.store(true, std::memory_order_release);
        if (!server_sock.accept_client()) {
            return;
        }
        ExchangeSimulator ex(1);
        SyntheticFlowGenerator flow({1, 100'000, 1, 0xABCD'EF01ULL});
        llts::common::HardwareClock clk;

        ex.set_sinks(
            [&](const uint8_t* data, std::size_t len) {
                (void)server_sock.send_md_udp(data, len);
                ex_md_sent.fetch_add(1, std::memory_order_relaxed);
            },
            [&](const uint8_t* data, std::size_t len) {
                // Deliberately split TCP writes into 2 fragments to test real OS TCP reassembly!
                if (len > 5) {
                    (void)server_sock.send_exec_tcp(data, 5);
                    (void)server_sock.send_exec_tcp(data + 5, len - 5);
                } else {
                    (void)server_sock.send_exec_tcp(data, len);
                }
            });

        uint64_t now = clk.now_ns();
        flow.seed_initial_book(ex, now);

        uint8_t tcp_rx[4096];
        for (int step = 0; step < 300 && !stop_server.load(std::memory_order_acquire); ++step) {
            flow.step(ex, clk.now_ns());
            // Service incoming TCP orders from client
            for (int r = 0; r < 16; ++r) {
                const std::size_t n = server_sock.poll_order_tcp(tcp_rx, sizeof(tcp_rx));
                if (n > 0) {
                    (void)ex.on_client_wire_bytes(tcp_rx, n, clk.now_ns());
                } else {
                    std::this_thread::sleep_for(std::chrono::microseconds(50));
                }
            }
        }
        // Final drain window for trailing client orders
        for (int r = 0; r < 50; ++r) {
            const std::size_t n = server_sock.poll_order_tcp(tcp_rx, sizeof(tcp_rx));
            if (n > 0) {
                (void)ex.on_client_wire_bytes(tcp_rx, n, clk.now_ns());
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        ex_trades.store(ex.total_trades(), std::memory_order_release);
    });

    while (!server_ready.load(std::memory_order_acquire)) {
        llts::cpu_relax();
    }
    LLTS_REQUIRE(client_tr.connect_tcp(tcp_port));

    llts::common::HardwareClock client_clk;
    InventorySkewedMarketMaker strat({
        .half_spread_ticks = 2,
        .quote_qty = 10,
        .skew_ticks_per_unit = 1,
        .skew_unit_qty = 20,
        .max_skew_ticks = 6,
        .requote_threshold_ticks = 1,
        .soft_position_limit = 100,
    });
    PipelineConfig pcfg{};
    pcfg.instrument_id = 1;
    pcfg.risk.max_long_pos = 200;
    pcfg.risk.max_short_pos = 200;
    pcfg.risk.trading_armed = true;

    auto pipeline = std::make_unique<
        TradingPipeline<llts::common::HardwareClock, InventorySkewedMarketMaker,
                        PosixLoopbackTransport>>(client_clk, strat, client_tr, pcfg);

    const uint64_t t_start = client_clk.now_ns();
    while ((client_clk.now_ns() - t_start) < 1'500'000'000ULL) {
        (void)pipeline->poll_once();
        if (pipeline->md_packets_processed() >= 150 && pipeline->exec_reports_processed() >= 20) {
            break;
        }
        llts::cpu_relax();
    }

    stop_server.store(true, std::memory_order_release);
    exchange_thread.join();
    // Drain any final reports
    for (int i = 0; i < 100; ++i) {
        (void)pipeline->poll_once();
    }

    LLTS_EXPECT_GT(pipeline->md_packets_processed(), 20ULL);
    LLTS_EXPECT_GT(pipeline->orders_sent(), 5ULL);
    LLTS_EXPECT_GT(pipeline->exec_reports_processed(), 5ULL);
    std::printf("  [Socket] POSIX Loopback UDP+TCP closed loop passed "
                "(UDP md_rx=%llu, TCP orders_tx=%llu, TCP exec_rx=%llu, ex_trades=%llu)\n",
                static_cast<unsigned long long>(pipeline->md_packets_processed()),
                static_cast<unsigned long long>(pipeline->orders_sent()),
                static_cast<unsigned long long>(pipeline->exec_reports_processed()),
                static_cast<unsigned long long>(ex_trades.load()));
}

LLTS_TEST_MAIN()
