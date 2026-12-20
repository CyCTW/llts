// Phase 3: MoldUDP64 A/B line arbitration
//   - identical lines, single-line loss, independent loss on both lines, in-line reordering,
//     one dead line, same-seq/different-content detection, and the full pipeline
//     arbiter -> GapRecoveryManager -> L3 book compared against the exchange's true book.

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>

#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/md/gap_recovery_manager.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;

namespace {

struct Packet {
    uint64_t first{0};
    uint16_t count{0};
    std::vector<uint8_t> bytes;
};

struct Arrival {
    uint64_t t{0};
    md::FeedLine line{md::FeedLine::A};
    std::size_t idx{0};
};

struct LineModel {
    uint32_t drop_ppm{0};
    uint64_t base_delay_ns{5'000};
    uint64_t jitter_ns{0};  // > packet spacing => in-line reordering
    bool dead{false};
};

// Drives an exchange simulator in lock-step with time and feeds the arbiter from two
// independently lossy lines; optionally runs the full recovery pipeline.
struct Harness {
    std::unique_ptr<sim::ExchangeSimulator> ex = std::make_unique<sim::ExchangeSimulator>(1);
    sim::SyntheticFlowGenerator flow{sim::SyntheticFlowConfig{1, 100'000, 1, 0xABCDEF}};
    std::vector<Packet> packets;
    std::vector<uint8_t> lost_a, lost_b;
    std::vector<Arrival> pending;  // min-heap by time
    sim::FastPrng rng{0x1234};
    LineModel la{}, lb{};

    std::unique_ptr<md::AbFeedArbiter<>> arb;
    std::unique_ptr<md::L3OrderBook<65536, 131072>> truth = std::make_unique<md::L3OrderBook<65536, 131072>>();
    std::unique_ptr<md::L3OrderBook<65536, 131072>> book = std::make_unique<md::L3OrderBook<65536, 131072>>();
    std::unique_ptr<risk::InlinePreTradeRisk<>> risk = std::make_unique<risk::InlinePreTradeRisk<>>();
    std::unique_ptr<md::GapRecoveryManager<4096>> gap = std::make_unique<md::GapRecoveryManager<4096>>(1);
    bool pipeline{false};
    bool corrupt_b{false};

    // output accounting
    uint64_t expected{1};
    uint64_t delivered{0};
    uint64_t missing{0};
    uint64_t dup_out{0};
    uint64_t snapshots{0};
    uint64_t now{0};

    explicit Harness(md::AbArbiterConfig cfg = {}) : arb(std::make_unique<md::AbFeedArbiter<>>(cfg)) {
        truth->clear(1, 1);
        book->clear(1, 1);
        ex->set_sinks([this](const uint8_t* d, std::size_t n) { on_md(d, n); }, [](const uint8_t*, std::size_t) {});
    }

    void on_md(const uint8_t* d, std::size_t n) {
        Packet p;
        p.first = common::load_be64(d + 10);
        p.count = common::load_be16(d + 18);
        p.bytes.assign(d, d + n);
        // truth book sees every message exactly once, in order
        (void)md::MoldUdp64Decoder::decode_itch_packet(d, n, now, 1, [&](uint64_t, uint16_t, const md::ItchDecoded& m) {
            md::GapRecoveryManager<4096>::apply_itch_msg(*truth, m);
        });
        const std::size_t idx = packets.size();
        packets.push_back(std::move(p));
        const bool da = la.dead || rng.uniform(1'000'000) < la.drop_ppm;
        const bool db = lb.dead || rng.uniform(1'000'000) < lb.drop_ppm;
        lost_a.push_back(da ? 1 : 0);
        lost_b.push_back(db ? 1 : 0);
        if (!da) {
            push_arrival(now + la.base_delay_ns + (la.jitter_ns ? rng.uniform(la.jitter_ns) : 0), md::FeedLine::A, idx);
        }
        if (!db) {
            push_arrival(now + lb.base_delay_ns + (lb.jitter_ns ? rng.uniform(lb.jitter_ns) : 0), md::FeedLine::B, idx);
        }
    }

    void push_arrival(uint64_t t, md::FeedLine l, std::size_t idx) {
        pending.push_back(Arrival{t, l, idx});
        std::push_heap(pending.begin(), pending.end(), [](const Arrival& a, const Arrival& b) { return a.t > b.t; });
    }

    void forward(const uint8_t* d, std::size_t n) {
        const uint64_t first = common::load_be64(d + 10);
        const uint16_t count = common::load_be16(d + 18);
        if (count == 0 || count == 0xFFFF) {
            return;
        }
        const uint64_t end = first + count;
        if (end <= expected) {
            ++dup_out;
        } else {
            if (first > expected) {
                missing += first - expected;
                delivered += end - first;
            } else {
                delivered += end - expected;
            }
            expected = end;
        }
        if (pipeline) {
            (void)gap->on_mold_datagram(d, n, now, *book, *risk);
        }
    }

    void deliver_until(uint64_t t) {
        auto cmp = [](const Arrival& a, const Arrival& b) { return a.t > b.t; };
        while (!pending.empty() && pending.front().t <= t) {
            std::pop_heap(pending.begin(), pending.end(), cmp);
            const Arrival a = pending.back();
            pending.pop_back();
            now = a.t;
            std::vector<uint8_t> copy = packets[a.idx].bytes;
            if (corrupt_b && a.line == md::FeedLine::B && (a.idx % 97U) == 5U && copy.size() > 30) {
                copy[copy.size() - 1] ^= 0x5A;  // same seq, different payload byte
            }
            arb->on_packet(a.line, copy.data(), copy.size(), a.t,
                           [this](const uint8_t* d, std::size_t n) { forward(d, n); });
        }
        now = t;
        arb->poll(t, [this](const uint8_t* d, std::size_t n) { forward(d, n); });
        if (pipeline && gap->needs_snapshot()) {
            const auto snap = ex->capture_l3_snapshot();
            if (gap->apply_venue_snapshot(snap, t, *book, *risk)) {
                ++snapshots;
                arb->resync(gap->expected_seq());
                expected = std::max(expected, gap->expected_seq());
            }
        }
    }

    void run(std::size_t steps, uint64_t spacing_ns = 1'000) {
        uint64_t t = 1'000'000;
        now = t;
        uint64_t seed_now = t;
        flow.seed_initial_book(*ex, seed_now);
        for (std::size_t i = 0; i < steps; ++i) {
            t += spacing_ns;
            now = t;
            flow.step(*ex, t);
            deliver_until(t);
        }
        deliver_until(t + 50'000'000);  // drain + time out any remaining hole
    }

    [[nodiscard]] uint64_t total_msgs() const {
        uint64_t n = 0;
        for (const auto& p : packets) {
            n += p.count;
        }
        return n;
    }
    [[nodiscard]] uint64_t both_lost_msgs() const {
        uint64_t n = 0;
        for (std::size_t i = 0; i < packets.size(); ++i) {
            if (lost_a[i] != 0 && lost_b[i] != 0) {
                n += packets[i].count;
            }
        }
        return n;
    }
};

}  // namespace

LLTS_TEST(ab_identical_lines_no_loss) {
    Harness h;
    h.run(20'000);
    const auto& st = h.arb->stats();
    LLTS_EXPECT_EQ(h.missing, 0ULL);
    LLTS_EXPECT_EQ(h.delivered, h.total_msgs());
    LLTS_EXPECT_EQ(h.dup_out, 0ULL);
    LLTS_EXPECT_EQ(st.gaps_declared, 0ULL);
    LLTS_EXPECT_EQ(st.line[0].msgs_won + st.line[1].msgs_won, h.total_msgs());
    LLTS_EXPECT_EQ(st.line[0].msgs_duplicate + st.line[1].msgs_duplicate, h.total_msgs());
    LLTS_EXPECT_EQ(st.content_mismatches, 0ULL);
    // Line A is 1 us faster: it should win (almost) everything.
    LLTS_EXPECT_GT(st.line[0].msgs_won, st.line[1].msgs_won);
    std::printf("  identical: msgs=%llu A won=%llu B won=%llu A lead avg=%.0f ns\n",
                static_cast<unsigned long long>(h.total_msgs()), static_cast<unsigned long long>(st.line[0].msgs_won),
                static_cast<unsigned long long>(st.line[1].msgs_won),
                st.line[0].lead_count ? static_cast<double>(st.line[0].lead_sum_ns) / static_cast<double>(st.line[0].lead_count) : 0.0);
}

LLTS_TEST(ab_single_line_one_percent_loss_zero_gaps) {
    // Phase 3 gate: one line with 1% loss, the other clean -> zero gaps after arbitration.
    Harness h;
    h.la.drop_ppm = 10'000;
    h.lb.base_delay_ns = 6'000;
    h.run(100'000);
    const auto& st = h.arb->stats();
    std::printf("  single-line 1%%: msgs=%llu lostA_pkts=%llu filled=%llu declared=%llu\n",
                static_cast<unsigned long long>(h.total_msgs()),
                static_cast<unsigned long long>(std::count(h.lost_a.begin(), h.lost_a.end(), 1)),
                static_cast<unsigned long long>(st.single_line_gaps_filled), static_cast<unsigned long long>(st.gaps_declared));
    LLTS_EXPECT_EQ(h.missing, 0ULL);
    LLTS_EXPECT_EQ(st.gaps_declared, 0ULL);
    LLTS_EXPECT_EQ(h.delivered, h.total_msgs());
    LLTS_EXPECT_GT(st.line[1].fills_for_other, 0ULL);
}

LLTS_TEST(ab_independent_loss_and_reorder_exact_residual) {
    // Both lines 1% independent loss + in-line reordering (jitter 3x the packet spacing).
    // Only sequence numbers lost on BOTH lines may be declared missing.
    for (uint64_t seed : {1ULL, 7ULL, 42ULL}) {
        Harness h(md::AbArbiterConfig{1'000'000, 50'000, true});
        h.rng = sim::FastPrng(seed * 0x9E37);
        h.la = LineModel{10'000, 5'000, 3'000, false};
        h.lb = LineModel{10'000, 6'000, 3'000, false};
        h.run(100'000);
        const auto& st = h.arb->stats();
        const uint64_t both = h.both_lost_msgs();
        std::printf("  seed=%llu msgs=%llu both-lost=%llu declared-missing=%llu gaps=%llu held=%llu filled=%llu\n",
                    static_cast<unsigned long long>(seed), static_cast<unsigned long long>(h.total_msgs()),
                    static_cast<unsigned long long>(both), static_cast<unsigned long long>(h.missing),
                    static_cast<unsigned long long>(st.gaps_declared), static_cast<unsigned long long>(st.packets_held),
                    static_cast<unsigned long long>(st.single_line_gaps_filled));
        LLTS_EXPECT_EQ(h.missing, both);
        LLTS_EXPECT_EQ(h.delivered + h.missing, h.total_msgs());
        LLTS_EXPECT_EQ(h.dup_out, 0ULL);
        LLTS_EXPECT_EQ(st.content_mismatches, 0ULL);
        // residual loss after arbitration ~ p^2 = 1e-4 of packets
        LLTS_EXPECT_LT(static_cast<double>(h.missing) / static_cast<double>(h.total_msgs()), 0.001);
    }
}

LLTS_TEST(ab_dual_gap_recovers_via_snapshot_book_matches_exchange) {
    Harness h(md::AbArbiterConfig{1'000'000, 20'000, true});
    h.pipeline = true;
    h.la = LineModel{20'000, 5'000, 2'000, false};
    h.lb = LineModel{20'000, 6'000, 2'000, false};
    h.run(150'000);
    const auto& st = h.arb->stats();
    std::printf("  pipeline: msgs=%llu dual-gaps=%llu snapshots=%llu book_valid=%d\n",
                static_cast<unsigned long long>(h.total_msgs()), static_cast<unsigned long long>(st.gaps_declared),
                static_cast<unsigned long long>(h.snapshots), h.gap->is_book_valid() ? 1 : 0);
    LLTS_EXPECT_GT(st.gaps_declared, 0ULL);
    LLTS_EXPECT_GT(h.snapshots, 0ULL);
    LLTS_EXPECT_TRUE(h.gap->is_book_valid());
    LLTS_EXPECT_EQ(h.book->top5_hash(), h.truth->top5_hash());
    LLTS_EXPECT_EQ(h.book->order_count(), h.truth->order_count());
}

LLTS_TEST(ab_dead_line_b_falls_back_to_timeout_and_snapshot) {
    Harness h(md::AbArbiterConfig{500'000, 20'000, true});
    h.pipeline = true;
    h.la = LineModel{10'000, 5'000, 0, false};
    h.lb.dead = true;
    h.run(60'000);
    const auto& st = h.arb->stats();
    LLTS_EXPECT_EQ(st.line[1].packets, 0ULL);
    LLTS_EXPECT_GT(st.gaps_declared, 0ULL);
    LLTS_EXPECT_TRUE(h.gap->is_book_valid());
    LLTS_EXPECT_EQ(h.book->top5_hash(), h.truth->top5_hash());
}

LLTS_TEST(ab_same_seq_different_content_is_flagged) {
    Harness h;
    h.corrupt_b = true;
    h.run(20'000);
    const auto& st = h.arb->stats();
    LLTS_EXPECT_GT(st.content_mismatches, 0ULL);
    LLTS_EXPECT_EQ(h.missing, 0ULL);
}

LLTS_TEST(ab_malformed_datagrams_rejected) {
    md::AbFeedArbiter<> arb;
    uint64_t fwd = 0;
    std::vector<uint8_t> junk(40, 0x7F);  // count 0x7F7F with no valid message blocks
    arb.on_packet(md::FeedLine::A, junk.data(), junk.size(), 1, [&](const uint8_t*, std::size_t) { ++fwd; });
    arb.on_packet(md::FeedLine::B, junk.data(), 5, 2, [&](const uint8_t*, std::size_t) { ++fwd; });
    LLTS_EXPECT_EQ(fwd, 0ULL);
    LLTS_EXPECT_EQ(arb.stats().line[0].malformed + arb.stats().line[1].malformed, 2ULL);
}

// The last packet of a burst is lost on BOTH lines and the feed then goes quiet: only the idle
// MoldUDP64 heartbeats (next sequence number) reveal it. The arbiter must declare that tail gap
// exactly once - every heartbeat after the declaration is forwarded, not a new gap - so that
// generated == forwarded + gap-declared holds (Phase 4 soak drain accounting).
LLTS_TEST(ab_heartbeat_reveals_tail_loss_declared_once) {
    sim::ExchangeSimulator ex(1);
    sim::SyntheticFlowGenerator flow{sim::SyntheticFlowConfig{1, 100'000, 1, 0x7A11}};
    std::vector<std::vector<uint8_t>> pkts;
    ex.set_sinks([&](const uint8_t* d, std::size_t n) { pkts.emplace_back(d, d + n); }, [](const uint8_t*, std::size_t) {});
    uint64_t t = 1'000;
    flow.seed_initial_book(ex, t);
    for (int i = 0; i < 200; ++i) {
        flow.step(ex, t += 1'000);
    }
    LLTS_REQUIRE(pkts.size() > 10U);
    uint64_t total = 0;
    for (const auto& p : pkts) {
        total += common::load_be16(p.data() + 18);
    }
    const uint64_t lost = common::load_be16(pkts.back().data() + 18);
    md::AbFeedArbiter<> arb;
    uint64_t fwd_hb = 0;
    auto fwd = [&](const uint8_t* d, std::size_t) { fwd_hb += common::load_be16(d + 18) == 0 ? 1U : 0U; };
    uint64_t now = 0;
    for (std::size_t i = 0; i + 1 < pkts.size(); ++i) {  // tail packet lost on both lines
        arb.on_packet(md::FeedLine::A, pkts[i].data(), pkts[i].size(), now += 1'000, fwd);
        arb.on_packet(md::FeedLine::B, pkts[i].data(), pkts[i].size(), now += 1'000, fwd);
    }
    pkts.clear();
    ex.emit_md_heartbeat();  // the venue's idle heartbeat: next sequence number = after the lost tail
    LLTS_REQUIRE(pkts.size() == 1U);
    const std::vector<uint8_t> hb = pkts[0];
    for (int k = 0; k < 20; ++k) {  // one heartbeat per ms on both lines, well past the gap timeout
        now += 1'000'000;
        arb.on_packet(md::FeedLine::A, hb.data(), hb.size(), now, fwd);
        arb.on_packet(md::FeedLine::B, hb.data(), hb.size(), now + 10, fwd);
        arb.poll(now + 20, fwd);
    }
    const auto& st = arb.stats();
    LLTS_EXPECT_EQ(st.gaps_declared, 1ULL);
    LLTS_EXPECT_EQ(st.gap_msgs_declared, lost);
    LLTS_EXPECT_EQ(st.msgs_forwarded + st.gap_msgs_declared, total);
    LLTS_EXPECT_EQ(arb.next_seq(), common::load_be64(hb.data() + 10));
    LLTS_EXPECT_GT(fwd_hb, 10ULL);  // downstream sees the jump (and liveness) via the heartbeats
}

LLTS_TEST_MAIN()
