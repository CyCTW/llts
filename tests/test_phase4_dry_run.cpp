#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>

#include "llts/common/clock.hpp"
#include "llts/common/sha256.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/loadgen/recorded_workload.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/sim/exchange_simulator.hpp"

using namespace llts;
using Strat = strategy::InventorySkewedMarketMaker;
using Wire = core::InMemoryWireTransport<1024>;
using Pipe = core::TradingPipeline<common::SimulatedClock, Strat, Wire>;

namespace {

// Golden digest of record_closed_loop(20'000, kSeedA). Originally captured from commit b63cdfe
// (pre-Phase 4: 7789ecec...); re-captured after the OMS "one change in flight per order" fix,
// which removed the chained replaces the venue answered with UNKNOWN_ORDER (see
// test_phase4_microopt_equivalence.cpp for the before/after event counts).
constexpr const char* kGoldenSeedA = "e74372af3c041d26bbefcd9b05fefa9aba21d5bef11aef217055aa4ca92a1bb4";
constexpr uint64_t kSeedA = 0x9E3779B97F4A7C15ULL;

struct Snapshot {
    uint64_t tx_packets;
    bool pending_out;
    uint64_t orders_sent;
    uint64_t risk_rejects;
    uint64_t md_packets;
    uint64_t itch_msgs;
    uint64_t book_hash;
    uint64_t active_orders;
    uint64_t submitted;
    uint64_t rejected;
    int64_t pending_buy;
    int64_t pending_sell;
    int64_t position;
    uint64_t bid_id;
    uint64_t ask_id;
    uint64_t decisions;

    bool operator==(const Snapshot&) const = default;
};

Snapshot snap(const Pipe& p, const Wire& w) {
    return Snapshot{w.tx_packets(),
                    w.has_pending_outbound(),
                    p.orders_sent(),
                    p.risk_rejects(),
                    p.md_packets_processed(),
                    p.itch_msgs_processed(),
                    p.book().top5_hash(),
                    p.oms().active_order_count(),
                    p.oms().total_orders_submitted(),
                    p.oms().total_orders_rejected(),
                    p.oms().pending_buy_qty(),
                    p.oms().pending_sell_qty(),
                    p.oms().net_position(),
                    p.strategy().active_bid_id(),
                    p.strategy().active_ask_id(),
                    p.strategy().decisions_emitted()};
}

std::string hex(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return h;
}

}  // namespace

LLTS_TEST(DryRunNeverTransmitsAndMutatesNothing) {
    const auto w = loadgen::record_closed_loop(4'000, kSeedA);
    common::SimulatedClock clock(1'000'000);
    auto wire = std::make_unique<Wire>();
    wire->reset();
    Strat strat(loadgen::golden_mm_config());
    auto pipe = std::make_unique<Pipe>(clock, strat, *wire, loadgen::golden_pipeline_config());
    // Warm the pipeline to a realistic mid-session state (orders live, positions open), stopping
    // at a point where the strategy has something to decide (so the dry runs evaluate real
    // decisions rather than an all-quiet book).
    std::size_t fed = 0;
    for (const auto& f : w.frames) {
        loadgen::feed_frame(*pipe, clock, w, f);
        if (++fed >= w.frames.size() * 3 / 4 && !f.is_exec) {
            Strat shadow = pipe->strategy();
            strategy::DecisionBatch b{};
            shadow.on_book_update(pipe->book().top_of_book(), pipe->oms().net_position(), clock.now_ns(), b);
            if (b.count > 0) {
                break;
            }
        }
    }
    // Drain whatever the real path sent so "no transmission" is unambiguous.
    uint8_t buf[256];
    while (wire->pop_client_order_wire(buf, sizeof(buf)) > 0) {
    }
    const Snapshot before = snap(*pipe, *wire);
    LLTS_EXPECT_GT(before.orders_sent, 100ULL);
    LLTS_EXPECT_GT(before.active_orders, 0ULL);

    uint8_t warm[512];
    // Reference an order that really rests in the book (lookups hit) and one that does not.
    const std::size_t wl_miss = loadgen::build_warmup_datagram(warm, sizeof(warm), 1, 0xFFFF'FFFF'0000ULL, 100'000);
    LLTS_REQUIRE(wl_miss > 0);
    uint64_t evaluated = 0;
    for (int i = 0; i < 20'000; ++i) {
        clock.advance_ns(37);
        evaluated += pipe->dry_run(warm, wl_miss);
    }
    // Also replay real recorded datagrams in dry-run mode: decisions get evaluated for real.
    for (std::size_t k = 0; k < w.frames.size(); k += 3) {
        const auto& f = w.frames[k];
        if (!f.is_exec) {
            evaluated += pipe->dry_run(w.data(f), f.len);
        }
    }
    const Snapshot after = snap(*pipe, *wire);
    LLTS_EXPECT_TRUE(before == after);
    LLTS_EXPECT_EQ(wire->tx_packets(), before.tx_packets);
    LLTS_EXPECT_FALSE(wire->has_pending_outbound());
    LLTS_EXPECT_GT(pipe->dry_runs(), 20'000ULL);
    std::printf("  dry_runs=%llu decisions evaluated=%llu, tx unchanged=%llu\n",
                static_cast<unsigned long long>(pipe->dry_runs()), static_cast<unsigned long long>(evaluated),
                static_cast<unsigned long long>(after.tx_packets));
    LLTS_EXPECT_GT(evaluated, 0ULL);
}

LLTS_TEST(DryRunInterleavedReplayIsBitIdenticalToGolden) {
    const auto w = loadgen::record_closed_loop(20'000, kSeedA);
    uint8_t warm[512];
    const std::size_t wl = loadgen::build_warmup_datagram(warm, sizeof(warm), 1, 0xFFFF'FFFF'0000ULL, 100'000);
    for (const std::size_t every : {std::size_t{1}, std::size_t{7}, std::size_t{64}}) {
        common::SimulatedClock clock(1'000'000);
        auto wire = std::make_unique<Wire>();
        wire->reset();
        wire->enable_tx_sha256(true);
        wire->set_discard_outbound(true);
        Strat strat(loadgen::golden_mm_config());
        auto pipe = std::make_unique<Pipe>(clock, strat, *wire, loadgen::golden_pipeline_config());
        std::size_t k = 0;
        for (const auto& f : w.frames) {
            loadgen::feed_frame(*pipe, clock, w, f);
            if (++k % every == 0) {
                // warm with the synthetic packet AND with the packet just processed
                (void)pipe->dry_run(warm, wl);
                if (!f.is_exec) {
                    (void)pipe->dry_run(w.data(f), f.len);
                }
            }
        }
        const auto d = loadgen::finalize_digest(*pipe, wire->tx_sha256());
        std::printf("  dry_run every %zu frames (%llu dry runs): sha=%s\n", every,
                    static_cast<unsigned long long>(pipe->dry_runs()), hex(d.sha).c_str());
        LLTS_EXPECT_TRUE(hex(d.sha) == kGoldenSeedA);
        LLTS_EXPECT_EQ(d.orders_sent, w.live_orders_sent);
    }
}

LLTS_TEST(DryRunIsAllocationFree) {
    const auto w = loadgen::record_closed_loop(2'000, 0x1234ULL);
    common::SimulatedClock clock(1'000'000);
    auto wire = std::make_unique<Wire>();
    wire->reset();
    Strat strat(loadgen::golden_mm_config());
    auto pipe = std::make_unique<Pipe>(clock, strat, *wire, loadgen::golden_pipeline_config());
    for (const auto& f : w.frames) {
        loadgen::feed_frame(*pipe, clock, w, f);
    }
    uint8_t warm[512];
    const std::size_t wl = loadgen::build_warmup_datagram(warm, sizeof(warm), 1, 77, 100'000);
    uint64_t allocs = 0;
    {
        memory::ScopedNoAlloc guard(true);
        for (int i = 0; i < 50'000; ++i) {
            (void)pipe->dry_run(warm, wl);
        }
        allocs = guard.allocs_since_enter();
    }
    LLTS_EXPECT_EQ(allocs, 0ULL);
}

LLTS_TEST(DryRunSurvivesMalformedInput) {
    common::SimulatedClock clock(1'000'000);
    auto wire = std::make_unique<Wire>();
    wire->reset();
    Strat strat(loadgen::golden_mm_config());
    auto pipe = std::make_unique<Pipe>(clock, strat, *wire, loadgen::golden_pipeline_config());
    sim::FastPrng rng(99);
    uint8_t junk[256];
    uint8_t warm[512];
    const std::size_t wl = loadgen::build_warmup_datagram(warm, sizeof(warm), 1, 5, 100'000);
    for (int i = 0; i < 100'000; ++i) {
        const std::size_t n = static_cast<std::size_t>(rng.uniform(sizeof(junk)));
        if ((i & 1) == 0) {
            for (std::size_t k = 0; k < n; ++k) {
                junk[k] = static_cast<uint8_t>(rng.uniform(256));
            }
        } else {
            std::memcpy(junk, warm, wl);
            junk[rng.uniform(wl)] ^= static_cast<uint8_t>(1U + rng.uniform(255));
        }
        (void)pipe->dry_run(junk, i % 5 == 0 ? wl : n);
    }
    LLTS_EXPECT_EQ(wire->tx_packets(), 0ULL);
    LLTS_EXPECT_EQ(pipe->orders_sent(), 0ULL);
    LLTS_EXPECT_EQ(pipe->md_packets_processed(), 0ULL);
    auto empty = std::make_unique<md::L3OrderBook<65536, 131072>>();
    empty->clear(1, 1);
    LLTS_EXPECT_EQ(pipe->book().top5_hash(), empty->top5_hash());
}

LLTS_TEST_MAIN()
