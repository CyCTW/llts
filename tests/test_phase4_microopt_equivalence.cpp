#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>

#include "llts/common/clock.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/order_state_machine.hpp"
#include "llts/loadgen/recorded_workload.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/perf/false_sharing.hpp"
#include "llts/sim/exchange_simulator.hpp"

using namespace llts;
using Strat = strategy::InventorySkewedMarketMaker;
using Wire = core::InMemoryWireTransport<1024>;

namespace {

// Golden digests of loadgen::record_closed_loop(20'000, seed) + replay_digest. Originally captured
// from commit b63cdfe (before any Phase 4 change): 7789ecec... / b6c602ed... . Re-captured after the
// OMS "one cancel/replace in flight per order" fix: the closed loop no longer sends a second
// REPLACE for an id whose first REPLACE is unanswered, so the order stream changes (seed A:
// 9,958 -> 5,182 REPLACEs, venue UNKNOWN_ORDER rejects 5,410 -> 130, all remaining ones being
// replace-vs-fill races). All 16 tuning variants still agree with each other.
// Seed B re-captured again by the RD user validation (docs/rd-user-validation.md, R1-6): the
// ExchangeSimulator now applies self-trade prevention to a REPLACE that crosses, like a NEW order.
// In this workload exactly one replaced bid crossed our own resting ask; the old simulator printed
// a self-trade (two client fill reports), the new one cancels the replace remainder (STP cancel
// newest) and the run diverges from there: 32,507 -> 33,003 frames, 377 -> 389 client fill
// reports. Seed A has no crossing replace and keeps its digest.
struct Golden {
    uint64_t seed;
    const char* sha;
};
constexpr Golden kGolden[] = {
    {0x9E3779B97F4A7C15ULL, "e74372af3c041d26bbefcd9b05fefa9aba21d5bef11aef217055aa4ca92a1bb4"},
    {0x12345678ULL, "6e520f50594f6032f0ff406be0ab826606183c9494a0a4438e1d298751c51eba"},
};

std::string hex(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return h;
}

template <unsigned Mask>
using TuningOf = core::HotPathTuning<(Mask & 1U) != 0, (Mask & 2U) != 0, (Mask & 4U) != 0, (Mask & 8U) != 0>;

template <unsigned Mask>
using PipeOf = core::TradingPipeline<common::SimulatedClock, Strat, Wire, 65536, 131072, TuningOf<Mask>>;

template <unsigned Mask>
void check_all(const loadgen::RecordedWorkload& w, const char* golden, int& mismatches) {
    if constexpr (Mask < 16U) {
        const auto d = loadgen::replay_digest<PipeOf<Mask>>(w);
        if (hex(d.sha) != golden) {
            ++mismatches;
            std::printf("  MISMATCH tuning mask %u: %s\n", Mask, hex(d.sha).c_str());
        }
        check_all<Mask + 1U>(w, golden, mismatches);
    }
}

}  // namespace

LLTS_TEST(AllSixteenTuningCombinationsMatchPrePhase4Golden) {
    for (const auto& g : kGolden) {
        const auto w = loadgen::record_closed_loop(20'000, g.seed);
        int mismatches = 0;
        check_all<0U>(w, g.sha, mismatches);
        std::printf("  seed %016llx: %zu frames, 16/16 tuning variants checked, mismatches=%d\n",
                    static_cast<unsigned long long>(g.seed), w.frames.size(), mismatches);
        LLTS_EXPECT_EQ(mismatches, 0);
    }
    // The production default must be one of them (and is, by construction) - pin it explicitly.
    const auto w = loadgen::record_closed_loop(20'000, kGolden[0].seed);
    const auto d = loadgen::replay_digest<core::TradingPipeline<common::SimulatedClock, Strat, Wire>>(w);
    LLTS_EXPECT_TRUE(hex(d.sha) == kGolden[0].sha);
}

LLTS_TEST(BranchlessRiskAndKeySoAMatchBaselineOnRandomOps) {
    using Base = exec::OrderStateMachine<4096, 16384, false, false>;
    using Opt = exec::OrderStateMachine<4096, 16384, true, true>;
    using Bl = exec::OrderStateMachine<4096, 16384, true, false>;
    using Soa = exec::OrderStateMachine<4096, 16384, false, true>;
    exec::PreTradeRiskConfig cfg{};
    cfg.max_long_pos = 20'000;
    cfg.max_short_pos = -20'000;
    cfg.max_order_qty = 120;
    cfg.max_notional_ticks = 15'000'000;
    cfg.price_collar_bps = 300;
    auto a = std::make_unique<Base>(cfg);
    auto b = std::make_unique<Opt>(cfg);
    auto c = std::make_unique<Bl>(cfg);
    auto e = std::make_unique<Soa>(cfg);
    sim::FastPrng rng(2024);
    uint64_t next_id = 1;
    uint64_t live[512]{};
    std::size_t nlive = 0;
    uint64_t mismatches = 0;
    uint64_t rejects = 0;
    uint64_t accepted = 0;
    std::size_t max_live = 0;
    auto same_state = [&] {
        return a->net_position() == b->net_position() && a->pending_buy_qty() == b->pending_buy_qty() &&
               a->pending_sell_qty() == b->pending_sell_qty() && a->active_order_count() == b->active_order_count() &&
               a->total_orders_rejected() == b->total_orders_rejected() && a->cash_ticks() == b->cash_ticks() &&
               a->active_order_count() == c->active_order_count() && a->active_order_count() == e->active_order_count() &&
               a->pending_buy_qty() == e->pending_buy_qty() && a->net_position() == c->net_position();
    };
    for (int step = 0; step < 300'000; ++step) {
        const uint64_t r = rng.uniform(100);
        if (r < 55 || nlive == 0) {
            // NEW with a mix of valid / invalid fields
            const uint64_t id = rng.uniform(50) == 0 ? (nlive > 0 ? live[rng.uniform(nlive)] : 0) : next_id++;
            const auto side = rng.uniform(20) == 0 ? protocol::Side::NONE
                                                   : (rng.uniform(2) == 0 ? protocol::Side::BUY : protocol::Side::SELL);
            const int64_t px = rng.uniform(10) == 0 ? static_cast<int64_t>(rng.uniform(200'000)) - 5'000
                                                    : 97'000 + static_cast<int64_t>(rng.uniform(6'000));
            const int64_t qty = static_cast<int64_t>(rng.uniform(160)) - 10;
            const int64_t ref = rng.uniform(4) == 0 ? 0 : 100'000;
            if ((step & 7) == 0) {
                a->set_trading_armed(rng.uniform(30) != 0);
                b->set_trading_armed(a->config().trading_armed);
                c->set_trading_armed(a->config().trading_armed);
                e->set_trading_armed(a->config().trading_armed);
            }
            const auto ea = a->evaluate_new(1, id, side, px, qty, ref);
            const auto eb = b->evaluate_new(1, id, side, px, qty, ref);
            const auto ra = a->submit_new(id, 1, side, px, qty, ref);
            const auto rb = b->submit_new(id, 1, side, px, qty, ref);
            const auto rc = c->submit_new(id, 1, side, px, qty, ref);
            const auto re = e->submit_new(id, 1, side, px, qty, ref);
            mismatches += (ea != eb || ea != ra || ra != rb || ra != rc || ra != re) ? 1U : 0U;
            if (ra == protocol::RejectReason::NONE) {
                ++accepted;
                if (nlive < 512) {
                    live[nlive++] = id;
                    max_live = nlive > max_live ? nlive : max_live;
                }
            } else {
                ++rejects;
            }
        } else if (r < 65) {
            // exchange ack + (partial) fill
            const std::size_t k = static_cast<std::size_t>(rng.uniform(nlive));
            const uint64_t id = live[k];
            const exec::ManagedOrder* o = a->find_order(id);
            if (o == nullptr) {
                live[k] = live[--nlive];
                continue;
            }
            exec::OuchAccepted acc{1, id, id + 1'000'000, o->side, static_cast<uint32_t>(o->orig_qty), 1, o->price_ticks};
            mismatches += a->on_accepted(acc) != b->on_accepted(acc) ? 1U : 0U;
            (void)c->on_accepted(acc);
            (void)e->on_accepted(acc);
            const auto leaves = static_cast<uint32_t>(o->leaves_qty);
            if (leaves > 0) {
                const uint32_t q = 1U + static_cast<uint32_t>(rng.uniform(leaves));
                exec::OuchExecuted ex{2, id, rng.next_u64(), q, o->price_ticks, leaves - q, 1};
                mismatches += a->on_executed(ex) != b->on_executed(ex) ? 1U : 0U;
                (void)c->on_executed(ex);
                (void)e->on_executed(ex);
            }
        } else if (r < 75) {
            // cancel request + confirm
            const std::size_t k = static_cast<std::size_t>(rng.uniform(nlive));
            const uint64_t id = live[k];
            mismatches += a->request_cancel(id) != b->request_cancel(id) ? 1U : 0U;
            (void)c->request_cancel(id);
            (void)e->request_cancel(id);
            const exec::ManagedOrder* o = a->find_order(id);
            const uint32_t leaves = o != nullptr ? static_cast<uint32_t>(o->leaves_qty) : 0;
            exec::OuchCanceled cx{3, id, leaves, 0, 0, 1};
            mismatches += a->on_canceled(cx) != b->on_canceled(cx) ? 1U : 0U;
            (void)c->on_canceled(cx);
            (void)e->on_canceled(cx);
            live[k] = live[--nlive];
        } else {
            // replace request + exchange replaced
            const std::size_t k = static_cast<std::size_t>(rng.uniform(nlive));
            const uint64_t id = live[k];
            const uint64_t nid = next_id++;
            const int64_t npx = 99'000 + static_cast<int64_t>(rng.uniform(2'000));
            const int64_t nq = 1 + static_cast<int64_t>(rng.uniform(100));
            const auto ra = a->request_replace(id, nid, npx, nq, 100'000);
            mismatches += ra != b->request_replace(id, nid, npx, nq, 100'000) ? 1U : 0U;
            (void)c->request_replace(id, nid, npx, nq, 100'000);
            (void)e->request_replace(id, nid, npx, nq, 100'000);
            if (ra == protocol::RejectReason::NONE) {
                exec::OuchReplaced rp{4, id, nid, nid + 7, static_cast<uint32_t>(nq), npx, static_cast<uint32_t>(nq)};
                mismatches += a->on_replaced(rp) != b->on_replaced(rp) ? 1U : 0U;
                (void)c->on_replaced(rp);
                (void)e->on_replaced(rp);
                live[k] = nid;
            }
        }
        if (!same_state()) {
            ++mismatches;
        }
        // lookups agree (SoA probe vs AoS probe)
        const uint64_t probe = rng.uniform(next_id + 10);
        if ((a->find_order(probe) == nullptr) != (b->find_order(probe) == nullptr) ||
            (a->find_order(probe) == nullptr) != (e->find_order(probe) == nullptr)) {
            ++mismatches;
        }
    }
    std::printf("  300k random OMS ops: accepted=%llu rejects=%llu max_live=%zu active_now=%llu mismatches=%llu\n",
                static_cast<unsigned long long>(accepted), static_cast<unsigned long long>(rejects), max_live,
                static_cast<unsigned long long>(a->active_order_count()), static_cast<unsigned long long>(mismatches));
    LLTS_EXPECT_EQ(mismatches, 0ULL);
    LLTS_EXPECT_GT(rejects, 1'000ULL);
    LLTS_EXPECT_GT(accepted, 10'000ULL);
    LLTS_EXPECT_GT(max_live, 100U);
}

LLTS_TEST(DecodeHintsAndTwoPassPrefetchAgreeOnMalformedPackets) {
    // Fuzz: mutated real datagrams must produce identical decoder results with/without hints,
    // and identical pipeline state on the single-pass vs two-pass (prefetch) path.
    const auto w = loadgen::record_closed_loop(3'000, 0x777ULL);
    sim::FastPrng rng(31337);
    common::SimulatedClock clock(1'000'000);
    auto wa = std::make_unique<Wire>();
    auto wb = std::make_unique<Wire>();
    wa->reset();
    wb->reset();
    wa->set_discard_outbound(true);
    wb->set_discard_outbound(true);
    Strat sa(loadgen::golden_mm_config());
    Strat sb(loadgen::golden_mm_config());
    auto pa = std::make_unique<PipeOf<0U>>(clock, sa, *wa, loadgen::golden_pipeline_config());
    auto pb = std::make_unique<PipeOf<9U>>(clock, sb, *wb, loadgen::golden_pipeline_config());  // prefetch + hints
    uint64_t decode_mismatch = 0;
    uint64_t state_mismatch = 0;
    uint64_t ok_packets = 0;
    uint8_t buf[2048];
    for (int round = 0; round < 6; ++round) {
        for (const auto& f : w.frames) {
            if (f.is_exec) {
                (void)pa->on_exec_wire_bytes(w.data(f), f.len);
                (void)pb->on_exec_wire_bytes(w.data(f), f.len);
                continue;
            }
            std::memcpy(buf, w.data(f), f.len);
            std::size_t len = f.len;
            const uint64_t m = rng.uniform(10);
            if (m < 3) {
                buf[rng.uniform(len)] ^= static_cast<uint8_t>(1U + rng.uniform(255));
            } else if (m == 3) {
                len = static_cast<std::size_t>(rng.uniform(len + 1));
            }
            uint64_t ha = 0;
            uint64_t hb = 0;
            const auto ra = md::MoldUdp64Decoder::decode_itch_packet<false>(
                buf, len, 1, 1, [&](uint64_t s, uint16_t fl, const md::ItchDecoded& d) noexcept {
                    ha = ha * 1'000'003ULL + s + fl + static_cast<uint64_t>(d.type);
                });
            const auto rb = md::MoldUdp64Decoder::decode_itch_packet<true>(
                buf, len, 1, 1, [&](uint64_t s, uint16_t fl, const md::ItchDecoded& d) noexcept {
                    hb = hb * 1'000'003ULL + s + fl + static_cast<uint64_t>(d.type);
                });
            decode_mismatch += (ra.status != rb.status || ra.decoded_messages != rb.decoded_messages || ha != hb) ? 1U : 0U;
            ok_packets += ra.status == md::MoldDecodeStatus::OK ? 1U : 0U;
            clock.set_ns(f.ts_ns);
            const std::size_t sa_n = pa->on_md_datagram(buf, len);
            const std::size_t sb_n = pb->on_md_datagram(buf, len);
            state_mismatch += (sa_n != sb_n || pa->md_packets_processed() != pb->md_packets_processed() ||
                               pa->itch_msgs_processed() != pb->itch_msgs_processed() ||
                               pa->book().top5_hash() != pb->book().top5_hash() || pa->orders_sent() != pb->orders_sent())
                                  ? 1U
                                  : 0U;
        }
    }
    std::printf("  fuzzed datagrams: ok=%llu decode_mismatch=%llu state_mismatch=%llu\n",
                static_cast<unsigned long long>(ok_packets), static_cast<unsigned long long>(decode_mismatch),
                static_cast<unsigned long long>(state_mismatch));
    LLTS_EXPECT_EQ(decode_mismatch, 0ULL);
    LLTS_EXPECT_EQ(state_mismatch, 0ULL);
    LLTS_EXPECT_GT(ok_packets, 1'000ULL);
}

LLTS_TEST(FalseSharingVariantsCountExactly) {
    // The padding experiment changes layout only: every variant must deliver every item once.
    const auto a = perf::run_spsc_counter<perf::CursorLayout::PACKED>(200'000);
    const auto b = perf::run_spsc_counter<perf::CursorLayout::PAD_64>(200'000);
    const auto c = perf::run_spsc_counter<perf::CursorLayout::PAD_128>(200'000);
    LLTS_EXPECT_EQ(a.checksum, b.checksum);
    LLTS_EXPECT_EQ(b.checksum, c.checksum);
    LLTS_EXPECT_EQ(a.items, 200'000ULL);
    LLTS_EXPECT_EQ(c.items, 200'000ULL);
}

LLTS_TEST_MAIN()
