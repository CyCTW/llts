// A market data feed that starts over (the venue restarted), against md-gw's own book building
// (capture::Market): it must be noticed, the old book must be gone at once, the new one must come from a
// snapshot of the new feed - and late, repeated or reordered packets must never look like it.
// Every input is also replayed into a second Market, which must publish the same bytes.

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "llts/persistence/node_market.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/strategy_host.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using capture::Kind;
using capture::MarketDown;
using md::FeedRestart;

namespace {

constexpr uint64_t kMs = 1'000'000;
constexpr const char* kS1 = "SESSION001";
constexpr const char* kS2 = "SESSION002";
constexpr const char* kS3 = "SESSION003";

using Packet = std::vector<uint8_t>;

uint64_t first_of(const Packet& p) { return common::load_be64(p.data() + 10); }

// One life of the venue: its packets, and its book at any time.
struct Venue {
    std::unique_ptr<sim::ExchangeSimulator> ex = std::make_unique<sim::ExchangeSimulator>(1);
    sim::SyntheticFlowGenerator flow;
    std::vector<Packet> out;

    Venue(const char* session, uint64_t seed, uint64_t now) : flow(sim::SyntheticFlowConfig{1, 100'000, 1, seed}) {
        ex->set_md_session(session);
        ex->set_sinks([this](const uint8_t* d, std::size_t n) { out.emplace_back(d, d + n); }, [](const uint8_t*, std::size_t) {});
        flow.seed_initial_book(*ex, now);
    }
    // Trade until `n` more packets are out.
    void run(std::size_t n, uint64_t now) {
        for (const std::size_t want = out.size() + n; out.size() < want;) {
            flow.step(*ex, now);
        }
    }
    [[nodiscard]] uint64_t next() const { return ex->capture_l3_snapshot().as_of_seq + 1; }
    Packet heartbeat() {
        const std::size_t n = out.size();
        ex->emit_md_heartbeat();
        Packet p = out.back();
        out.resize(n);
        return p;
    }
};

struct World {
    struct Input {
        Kind kind;
        uint64_t ts;
        Packet data;
    };
    std::unique_ptr<capture::Market> m = std::make_unique<capture::Market>(1);
    std::vector<Input> log;
    std::vector<protocol::MarketBook5Snapshot> published;
    uint64_t now{1'000 * kMs};
    uint64_t requests{0};

    void input(Kind k, const Packet& p = {}) {
        log.push_back({k, now, p});
        (void)m->apply(k, now, p.data(), p.size(), [&](const auto& s) { published.push_back(s); });
    }
    void line(md::FeedLine l, const Packet& p) {
        now += 10'000;
        input(l == md::FeedLine::A ? Kind::MD_A : Kind::MD_B, p);
        if (m->arb.gap_open()) {
            input(Kind::MD_POLL);
        }
    }
    void a(const Packet& p) { line(md::FeedLine::A, p); }
    void b(const Packet& p) { line(md::FeedLine::B, p); }
    void both(const Packet& p) {
        a(p);
        b(p);
    }
    // Packets [from, to) of a venue on both lines.
    void both(const Venue& v, std::size_t from, std::size_t to = SIZE_MAX) {
        for (std::size_t i = from; i < std::min(to, v.out.size()); ++i) {
            both(v.out[i]);
        }
    }
    void request() {
        const uint64_t id = ++requests;
        Packet p(sizeof(id));
        std::memcpy(p.data(), &id, sizeof(id));
        input(Kind::MD_REQUEST, p);
    }
    struct Answer {
        capture::SnapHdrWire h{};
        Packet rows;
    };
    // What the venue answers to the last request at this moment.
    [[nodiscard]] Answer answer(const Venue& v) const {
        const auto s = v.ex->capture_l3_snapshot();
        Answer r;
        r.h = {requests, s.as_of_seq, s.last_trade_price_ticks, s.last_trade_qty, s.total_volume, 1,
               static_cast<uint32_t>(s.orders.size()), {}, {}};
        std::memcpy(r.h.session, v.ex->md_session().data(), sizeof(r.h.session));
        for (const auto& o : s.orders) {
            const capture::SnapOrderWire w{o.exchange_order_ref, o.price_ticks, o.qty, static_cast<uint8_t>(o.side), {}};
            const auto* p = reinterpret_cast<const uint8_t*>(&w);
            r.rows.insert(r.rows.end(), p, p + sizeof(w));
        }
        return r;
    }
    void deliver(const Answer& r) {
        const auto* p = reinterpret_cast<const uint8_t*>(&r.h);
        input(Kind::MD_SNAPSHOT_HEADER, Packet(p, p + sizeof(r.h)));
        for (std::size_t i = 0; i < r.rows.size(); i += 128 * sizeof(capture::SnapOrderWire)) {
            input(Kind::MD_SNAPSHOT_ORDERS,
                  Packet(r.rows.begin() + static_cast<std::ptrdiff_t>(i),
                         r.rows.begin() + static_cast<std::ptrdiff_t>(std::min(r.rows.size(), i + 128 * sizeof(capture::SnapOrderWire)))));
        }
        input(Kind::MD_SNAPSHOT_END, Packet{1});
    }
    void snapshot(const Venue& v) {
        request();
        deliver(answer(v));
    }
    [[nodiscard]] bool valid() const { return m->gap.is_book_valid(); }
    [[nodiscard]] uint64_t restarts() const { return m->arb.stats().restarts; }

    // The last published book is the venue's book.
    void expect_book(const Venue& v) {
        LLTS_EXPECT_TRUE(valid());
        LLTS_REQUIRE(!published.empty());
        auto truth = std::make_unique<md::L3OrderBook<65536, 131072>>();
        truth->clear(1, 1);
        const auto s = v.ex->capture_l3_snapshot();
        for (const auto& o : s.orders) {
            (void)truth->add_order(o.exchange_order_ref, o.side, o.price_ticks, o.qty);
        }
        const auto want = truth->to_book5_snapshot(0, 0, 0, 0);
        const auto& got = published.back();
        LLTS_EXPECT_EQ(got.exchange_seq, s.as_of_seq);
        LLTS_EXPECT_EQ(got.bid_levels, want.bid_levels);
        LLTS_EXPECT_EQ(got.ask_levels, want.ask_levels);
        LLTS_EXPECT_EQ(std::memcmp(&got.bids, &want.bids, sizeof(got.bids)), 0);
        LLTS_EXPECT_EQ(std::memcmp(&got.asks, &want.asks, sizeof(got.asks)), 0);
    }
    // Not usable, and nothing of the old book left in what strategies are told.
    void expect_gone() {
        LLTS_EXPECT_FALSE(valid());
        LLTS_EXPECT_TRUE(m->down() == MarketDown::RESTARTED);
        const auto s = m->make_stale_snapshot(now);
        LLTS_EXPECT_TRUE((s.header.flags & protocol::FLAG_STALE) != 0);
        LLTS_EXPECT_EQ(int{s.bid_levels}, 0);
        LLTS_EXPECT_EQ(int{s.ask_levels}, 0);
    }
    ~World() {
        auto again = std::make_unique<capture::Market>(1);
        std::size_t n = 0, wrong = 0;
        for (const Input& i : log) {
            (void)again->apply(i.kind, i.ts, i.data.data(), i.data.size(), [&](const auto& s) {
                wrong += n < published.size() && std::memcmp(&s, &published[n], sizeof(s)) == 0 ? 0U : 1U;
                ++n;
            });
        }
        LLTS_EXPECT_EQ(n, published.size());
        LLTS_EXPECT_EQ(wrong, 0U);
    }
};

// A venue whose feed the market follows, long enough that the history does not reach back to 1.
constexpr std::size_t kLong = 12'000;

}  // namespace

LLTS_TEST(same_session_from_one_again_drops_the_book_and_is_rebuilt) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(kLong, w.now);
    w.both(v1, 0);
    w.expect_book(v1);
    const std::size_t before = w.published.size();

    Venue v2(kS1, 2, w.now);
    v2.run(1'000, w.now);
    std::size_t i = 0;
    for (; i < v2.out.size() && w.restarts() == 0; ++i) {
        w.both(v2.out[i]);
    }
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    LLTS_EXPECT_TRUE(w.m->arb.last_restart() == FeedRestart::SEQ_RESET);
    LLTS_EXPECT_LT(i, std::size_t{270});  // 5 ms at 20 us per packet
    LLTS_EXPECT_EQ(w.published.size(), before);  // nothing was published on the old book meanwhile
    w.expect_gone();
    w.request();
    const auto answer = w.answer(v2);
    w.both(v2, i);
    LLTS_EXPECT_FALSE(w.valid());
    w.deliver(answer);
    w.expect_book(v2);
    v2.run(500, w.now);
    w.both(v2, 1'000);
    w.both(v2, i);  // everything once more: only repeats
    w.expect_book(v2);
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
}

LLTS_TEST(new_session_is_followed_after_two_packets) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(300, w.now);
    w.both(v1, 0);
    Venue v2(kS2, 2, w.now);
    v2.run(400, w.now);
    w.a(v2.out[0]);
    LLTS_EXPECT_TRUE(w.valid());  // one may be a stray
    w.a(v2.out[1]);
    LLTS_EXPECT_TRUE(w.m->arb.last_restart() == FeedRestart::NEW_SESSION);
    w.expect_gone();
    w.both(v2, 2);
    // The rest of the old session arrives late: it does not come back.
    w.both(v1, 250);
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    LLTS_EXPECT_GT(w.m->arb.stats().line[0].other_feed_packets, 0ULL);
    w.snapshot(v2);
    w.expect_book(v2);
}

// Only one line is left, and late packets of the old session come in between.
LLTS_TEST(late_packets_of_the_old_session_do_not_disturb_a_single_line) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(300, w.now);
    w.both(v1, 0);
    Venue v2(kS2, 2, w.now);
    v2.run(400, w.now);
    for (std::size_t i = 0; i < v2.out.size(); ++i) {
        w.a(v2.out[i]);
        if (i % 50 == 10) {
            w.a(v1.out[250 + i / 50]);
        }
        if (i == 100) {
            w.request();
            w.deliver(w.answer(v2));
        }
    }
    const std::size_t from = v2.out.size();
    v2.run(100, w.now);
    for (std::size_t i = from; i < v2.out.size(); ++i) {
        w.a(v2.out[i]);
    }
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    LLTS_EXPECT_TRUE(w.m->arb.line_followed(md::FeedLine::A));
    w.expect_book(v2);
}

// The new numbers may start where the old ones have ended, or above (nothing was received in between).
LLTS_TEST(new_session_that_continues_the_numbers_is_no_continuation) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(300, w.now);
    w.both(v1, 0);
    Venue v2(kS2, 2, w.now);
    v2.run(2'000, w.now);
    std::size_t i = 0;
    while (first_of(v2.out[i]) < v1.next()) {
        ++i;
    }
    const std::size_t before = w.published.size();
    w.both(v2, i);
    LLTS_EXPECT_EQ(w.published.size(), before);
    w.expect_gone();
    w.snapshot(v2);
    w.expect_book(v2);
}

LLTS_TEST(short_lived_feeds_never_mix) {
    for (const bool same : {true, false}) {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(40, w.now);
        w.both(v1, 0);
        w.expect_book(v1);
        // Reaches the old numbers within microseconds: the content tells.
        Venue v2(same ? kS1 : kS2, 2, w.now);
        v2.run(30, w.now);
        w.both(v2, 0);
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        w.expect_gone();
        // And again before a snapshot came.
        w.request();
        const auto old = w.answer(v2);
        Venue v3(same ? kS1 : kS3, 3, w.now);
        v3.run(200, w.now);
        w.both(v3, 0);
        LLTS_EXPECT_EQ(w.restarts(), 2ULL);
        w.deliver(old);  // the answer of the one before
        w.expect_gone();
        w.snapshot(v3);
        w.expect_book(v3);
    }
}

LLTS_TEST(lines_switch_at_different_times) {
    for (const bool same : {true, false}) {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(kLong, w.now);
        w.both(v1, 0, kLong);
        Venue v2(same ? kS1 : kS2, 2, w.now);
        v2.run(3'000, w.now);
        // Line A is in the new feed; line B still delivers the end of the old one.
        for (std::size_t i = 0; i < 1'000; ++i) {
            w.a(v2.out[i]);
            if (kLong + i / 4 < v1.out.size()) {
                w.b(v1.out[kLong + i / 4]);
            }
        }
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        LLTS_EXPECT_FALSE(w.m->arb.line_followed(md::FeedLine::B));
        w.expect_gone();
        w.request();
        const auto answer = w.answer(v2);
        // Line B comes 300 packets behind, then line A stops.
        for (std::size_t i = 1'000; i < 3'000; ++i) {
            if (i < 2'000) {
                w.a(v2.out[i]);
            }
            w.b(v2.out[i - 300]);
        }
        for (std::size_t i = 2'700; i < v2.out.size(); ++i) {
            w.b(v2.out[i]);
        }
        LLTS_EXPECT_TRUE(w.m->arb.line_followed(md::FeedLine::B));
        w.deliver(answer);
        w.expect_book(v2);
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    }
}

// Line B is always the first: its messages are never known when they come.
LLTS_TEST(line_that_is_always_ahead_is_followed_again) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(kLong, w.now);
    w.both(v1, 0);
    Venue v2(kS1, 2, w.now);
    v2.run(2'000, w.now);
    std::size_t i = 0;
    for (; w.restarts() == 0 && i < 1'000; ++i) {
        w.a(v2.out[i]);
    }
    for (; i + 5 < v2.out.size(); ++i) {
        w.b(v2.out[i + 5]);
        w.a(v2.out[i]);
    }
    LLTS_EXPECT_TRUE(w.m->arb.line_followed(md::FeedLine::B));
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
}

LLTS_TEST(only_one_line_switches) {
    // To a new session: it is followed, the other line is left out for good.
    {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(2'000, w.now);
        w.both(v1, 0, 1'000);
        Venue v2(kS2, 2, w.now);
        v2.run(1'000, w.now);
        for (std::size_t i = 0; i < 1'000; ++i) {
            w.a(v2.out[i]);
            w.b(v1.out[1'000 + i]);
        }
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        w.snapshot(v2);
        for (std::size_t i = 1'000; i < v2.out.size(); ++i) {
            w.a(v2.out[i]);
        }
        w.expect_book(v2);
        LLTS_EXPECT_FALSE(w.m->arb.line_followed(md::FeedLine::B));
    }
    // Same session, and the other line only repeats heartbeats of the old numbers.
    {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(kLong, w.now);
        w.both(v1, 0);
        const Packet hb = v1.heartbeat();
        Venue v2(kS1, 2, w.now);
        v2.run(1'000, w.now);
        for (const Packet& p : v2.out) {
            w.a(p);
            w.b(hb);
        }
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        w.snapshot(v2);
        w.expect_book(v2);
        LLTS_EXPECT_FALSE(w.m->arb.line_followed(md::FeedLine::B));
    }
    // ... and line A pauses: that does not make the old heartbeats right.
    {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(2'000, w.now);
        w.both(v1, 0);
        const Packet old = v1.heartbeat(), older = [&] {
            Venue v(kS1, 1, w.now);
            v.run(1'900, w.now);
            return v.heartbeat();
        }();
        Venue v2(kS1, 2, w.now);
        v2.run(200, w.now);
        for (std::size_t i = 0; i < 100; ++i) {
            w.a(v2.out[i]);
        }
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        for (int i = 0; i < 100; ++i) {
            w.now += kMs;
            w.b(i % 3 == 0 ? old : older);
        }
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        w.a(v2.out[100]);
        w.snapshot(v2);
        LLTS_EXPECT_TRUE(w.valid());
    }
    // Same session, and the old numbers go on with new messages on line B: that feed is alive and stays
    // the one that is followed, until it stops.
    {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(kLong + 2'000, w.now);
        w.both(v1, 0, kLong);
        Venue v2(kS1, 2, w.now);
        v2.run(4'000, w.now);
        std::size_t j = kLong;
        for (std::size_t i = 0; i < 2'000; ++i) {
            w.a(v2.out[i]);
            w.b(v1.out[j++]);
        }
        LLTS_EXPECT_EQ(w.restarts(), 0ULL);
        LLTS_EXPECT_FALSE(w.m->arb.line_followed(md::FeedLine::A));
        for (; j < v1.out.size(); ++j) {
            w.b(v1.out[j]);
        }
        w.expect_book(v1);
        for (std::size_t i = 2'000; i < v2.out.size(); ++i) {
            w.a(v2.out[i]);
        }
        LLTS_EXPECT_EQ(w.restarts(), 1ULL);
        w.snapshot(v2);
        w.expect_book(v2);
    }
}

LLTS_TEST(late_repeated_and_reordered_packets_are_no_restart) {
    sim::FastPrng rng(77);
    // One line far behind the other (more than the history holds), then alone.
    {
        World w;
        Venue v(kS1, 1, w.now);
        v.run(24'000, w.now);
        for (std::size_t i = 0; i < 24'000; ++i) {
            w.a(v.out[i]);
            if (i >= 14'000) {
                w.b(v.out[i - 14'000]);
            }
        }
        for (std::size_t i = 10'000; i < v.out.size(); ++i) {
            w.b(v.out[i]);
        }
        LLTS_EXPECT_EQ(w.restarts(), 0ULL);
        w.both(v, 24'000);
        w.expect_book(v);
    }
    // Reordered, repeated and lost packets, stray packets of another session, on both lines.
    {
        World w;
        Venue v(kS1, 1, w.now);
        v.run(20'000, w.now);
        Venue other(kS3, 9, w.now);
        std::vector<Packet> late[2];
        for (std::size_t i = 0; i < v.out.size(); ++i) {
            for (const auto l : {md::FeedLine::A, md::FeedLine::B}) {
                auto& q = late[static_cast<std::size_t>(l)];
                const uint64_t r = rng.uniform(1'000);
                if (r < 30) {
                    q.push_back(v.out[i]);  // comes later
                } else if (r >= 60) {
                    w.line(l, v.out[i]);
                }
                if (r > 990) {
                    w.line(l, v.out[i - std::min<std::size_t>(i, rng.uniform(4'000))]);  // sent again
                }
                if (rng.uniform(100) == 0) {
                    w.line(l, other.out[rng.uniform(other.out.size())]);
                }
                if (q.size() >= 5) {
                    for (const Packet& p : q) {
                        w.line(l, p);
                    }
                    q.clear();
                }
            }
        }
        LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    }
    // A whole stretch sent again on one line, while the other goes on, and with nothing else.
    {
        World w;
        Venue v(kS1, 1, w.now);
        v.run(6'000, w.now);
        w.both(v, 0, 5'000);
        for (std::size_t i = 0; i < 1'000; ++i) {
            w.a(v.out[i + 100]);
            w.b(v.out[5'000 + i]);
        }
        w.both(v, 0, 3'000);
        LLTS_EXPECT_EQ(w.restarts(), 0ULL);
        w.both(v, 5'990);
        w.expect_book(v);
    }
}

// Messages both lines had lost arrive after the gap was given up: nothing they could be compared with.
LLTS_TEST(late_packets_of_a_declared_gap_are_no_restart) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(500, w.now);
    w.both(v, 0, 300);
    w.now += 2 * kMs;
    w.both(v, 310, 450);  // 300..309 missing
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_TRUE(w.m->down() == MarketDown::GAP);
    w.now += 2 * kMs;
    for (std::size_t i = 300; i < 310; ++i) {
        w.a(v.out[i]);
    }
    w.both(v, 450);
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    w.snapshot(v);
    w.expect_book(v);
}

LLTS_TEST(quiet_feed_that_started_over_shows_in_its_heartbeats) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(1'000, w.now);
    w.both(v1, 0);
    Venue v2(kS1, 2, w.now);
    const Packet hb = v2.heartbeat();
    // One that was overtaken says nothing.
    w.a(hb);
    w.a(v1.heartbeat());
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    for (int i = 0; i < 4; ++i) {
        w.now += 100 * kMs;
        w.both(hb);
    }
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    w.expect_gone();
    w.snapshot(v2);
    w.expect_book(v2);
}

LLTS_TEST(snapshot_of_the_old_feed_is_not_used) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(kLong, w.now);
    w.both(v1, 0, 11'000);
    w.now += 2 * kMs;
    w.both(v1, 11'010);  // a gap
    LLTS_EXPECT_FALSE(w.valid());
    w.request();
    const auto old = w.answer(v1);
    Venue v2(kS1, 2, w.now);
    v2.run(1'000, w.now);
    w.both(v2, 0);
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    w.deliver(old);
    w.expect_gone();
    // Asked for after the restart, but half of the answer is missing.
    w.request();
    auto half = w.answer(v2);
    half.rows.resize(half.rows.size() / 2);
    w.deliver(half);
    w.expect_gone();
    w.snapshot(v2);
    w.expect_book(v2);
}

// The answer comes from a venue in a session no line has sent: not used while the lines may still follow.
LLTS_TEST(snapshot_of_another_session_waits_for_the_lines) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(1'000, w.now);
    w.both(v1, 0, 900);
    w.now += 2 * kMs;
    w.both(v1, 910);
    Venue v2(kS2, 2, w.now);
    v2.run(500, w.now);
    w.snapshot(v2);
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_EQ(w.m->snapshots_other_feed, 1ULL);
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    w.both(v2, 0);
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    w.snapshot(v2);
    w.expect_book(v2);
}

// md-gw starts at the same time: what is left in its input is the end of the old feed.
LLTS_TEST(new_md_gw_finds_the_end_of_the_old_feed_first) {
    for (const bool same : {true, false}) {
        World w;
        Venue v1(kS1, 1, w.now);
        v1.run(kLong, w.now);
        w.both(v1, kLong - 50);
        w.now += 2 * kMs;
        LLTS_EXPECT_FALSE(w.valid());
        w.request();
        Venue v2(same ? kS1 : kS2, 2, w.now);
        v2.run(1'000, w.now);
        w.deliver(w.answer(v2));
        w.both(v2, 0);
        const std::size_t from = v2.out.size();
        v2.run(20, w.now);
        w.both(v2, from);
        w.snapshot(v2);
        w.expect_book(v2);
    }
}

// Line A was dead since long before the restart, line B since the restart. Line A goes on above its own
// last number, so it looks like a line that is behind: nothing it sends is new.
LLTS_TEST(feed_that_brings_nothing_new_is_given_up_and_a_snapshot_decides) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(kLong, w.now);
    w.both(v1, 0, 100);
    for (std::size_t i = 100; i < v1.out.size(); ++i) {
        w.b(v1.out[i]);
    }
    LLTS_EXPECT_TRUE(w.valid());
    Venue v2(kS1, 2, w.now);
    v2.run(1'000, w.now);
    for (std::size_t i = 200; i < 400; ++i) {
        w.now += 2 * kMs;
        w.a(v2.out[i]);
        if (w.m->check(w.now) != MarketDown::NONE) {
            w.input(Kind::MD_STALLED);
        }
    }
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_TRUE(w.m->down() == MarketDown::STALLED);
    LLTS_EXPECT_TRUE(w.m->wants_snapshot(w.now, w.now - 300 * kMs, true));
    w.snapshot(v2);
    LLTS_EXPECT_TRUE(w.m->arb.last_restart() == FeedRestart::SNAPSHOT);
    w.expect_gone();  // the lines have to show that they follow
    w.snapshot(v2);
    LLTS_EXPECT_FALSE(w.valid());
    const std::size_t from = v2.out.size();
    v2.run(20, w.now);
    for (std::size_t i = from; i < v2.out.size(); ++i) {
        w.a(v2.out[i]);
    }
    w.snapshot(v2);
    w.expect_book(v2);
}

// The lines were taken for a restart, but the venue goes on where it was: the snapshot is right.
LLTS_TEST(snapshot_that_contradicts_the_lines_is_believed_in_the_end) {
    World w;
    Venue v2(kS1, 2, w.now);
    v2.run(500, w.now);
    w.both(v2, 0);
    // Heartbeats of a higher numbering nobody else knows of: a gap, and then a snapshot from below it.
    Venue v1(kS1, 1, w.now);
    v1.run(kLong, w.now);
    const Packet hb = v1.heartbeat();
    w.now += 2 * kMs;
    w.both(hb);
    w.now += 2 * kMs;
    w.both(hb);
    LLTS_EXPECT_FALSE(w.valid());
    w.snapshot(v2);
    LLTS_EXPECT_FALSE(w.valid());  // too early to tell
    w.now += 300 * kMs;
    w.snapshot(v2);
    LLTS_EXPECT_TRUE(w.m->arb.last_restart() == FeedRestart::SNAPSHOT);
    const std::size_t from = v2.out.size();
    v2.run(20, w.now);
    w.both(v2, from);
    w.snapshot(v2);
    w.expect_book(v2);
}

// md-gw is behind: the venue has started over and answers from its new feed, while packets of the old one
// still wait in the lines. That is one restart, seen when the lines get there.
LLTS_TEST(snapshot_ahead_of_a_backlog_waits_for_the_lines) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(4'000, w.now);
    w.both(v1, 0, 1'000);
    w.now += 2 * kMs;
    w.both(v1, 1'010, 1'011);  // a gap
    Venue v2(kS1, 2, w.now);
    v2.run(500, w.now);
    for (std::size_t i = 1'011; i < 1'800; ++i) {  // 800 ms of them
        w.now += kMs;
        w.both(v1.out[i]);
        if (i % 200 == 0) {
            w.snapshot(v2);
            w.now -= kMs / 2;  // md-gw stamps answers with the start of its loop
        }
    }
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    LLTS_EXPECT_FALSE(w.valid());
    w.both(v2, 0);
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    LLTS_EXPECT_TRUE(w.m->arb.last_restart() == FeedRestart::SEQ_RESET);
    w.snapshot(v2);
    w.expect_book(v2);
}

// But not for good: lines that go on with a feed the venue does not know of are not believed.
LLTS_TEST(snapshot_decides_if_the_lines_never_get_there) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(4'000, w.now);
    w.both(v1, 0, 1'000);
    w.now += 2 * kMs;
    w.both(v1, 1'010, 1'011);
    Venue v2(kS1, 2, w.now);
    v2.run(500, w.now);
    const uint64_t t0 = w.now;
    std::size_t i = 1'011;
    for (; w.restarts() == 0 && i < v1.out.size(); ++i) {
        w.now += 2 * kMs;
        w.both(v1.out[i]);
        if (i % 100 == 0) {
            w.snapshot(v2);
        }
    }
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    LLTS_EXPECT_TRUE(w.m->arb.last_restart() == FeedRestart::SNAPSHOT);
    LLTS_EXPECT_GE(w.now - t0, 2'000 * kMs);
    LLTS_EXPECT_LE(w.now - t0, 2'600 * kMs);
}

// md-gw is behind and a snapshot takes the book ahead of what waits in the lines: until they are there,
// all of it is repeated, but they do get on.
LLTS_TEST(lines_that_catch_up_with_a_snapshot_are_not_stalled) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(4'000, w.now);
    w.both(v, 0, 1'000);
    w.now += 2 * kMs;
    w.both(v, 1'010, 1'012);  // a gap
    w.now += 2 * kMs;
    w.both(v, 1'012, 1'014);
    LLTS_EXPECT_FALSE(w.valid());
    w.snapshot(v);
    w.expect_book(v);
    for (std::size_t i = 1'014; i < 2'000; ++i) {
        w.now += kMs;
        w.both(v.out[i]);
        LLTS_REQUIRE(w.m->check(w.now) == MarketDown::NONE);
    }
    // The same packets over and over are something else.
    for (std::size_t i = 0; i < 600 && w.m->check(w.now) == MarketDown::NONE; ++i) {
        w.now += kMs;
        w.both(v.out[1'990 + i % 10]);
    }
    LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::STALLED);
    w.both(v, 2'000);
    const std::size_t from = v.out.size();
    v.run(100, w.now);
    w.both(v, from);
    w.expect_book(v);
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
}

// After a pause of md-gw the first packets are behind a hole: new, although the book cannot use them yet.
LLTS_TEST(packets_behind_a_hole_are_not_nothing_new) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(1'000, w.now);
    w.both(v, 0, 500);
    LLTS_EXPECT_TRUE(w.valid());
    w.now += 300 * kMs;
    for (std::size_t i = 510; i < 530; ++i) {  // in one go, before the hole is given up
        w.now += 100;
        w.input(Kind::MD_A, v.out[i]);
    }
    LLTS_EXPECT_TRUE(w.valid());
    LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::NONE);
    w.now += 2 * kMs;
    w.input(Kind::MD_POLL);
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_TRUE(w.m->down() == MarketDown::GAP);
    w.snapshot(v);
    w.expect_book(v);
}

// md-gw has more of line A to work off than of line B, which has just come back: B is far ahead.
LLTS_TEST(second_line_far_ahead_is_followed_again) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(2'000, w.now);
    w.both(v1, 0);
    Venue v2(kS1, 2, w.now);
    v2.run(6'000, w.now);
    for (std::size_t i = 0; i < 500; ++i) {
        w.a(v2.out[i]);
    }
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    for (std::size_t i = 500; i < 3'000 && !w.m->arb.line_followed(md::FeedLine::B); ++i) {
        w.a(v2.out[i]);
        w.b(v2.out[i + 1'000]);
    }
    LLTS_EXPECT_TRUE(w.m->arb.line_followed(md::FeedLine::B));
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
}

// The second copies of line B come after the last of line A, and then there is silence. That is not a feed that
// goes on without anything new.
LLTS_TEST(line_that_trails_the_other_is_not_a_stalled_feed) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(1'000, w.now);
    w.both(v, 0, 900);
    for (std::size_t i = 900; i < v.out.size(); ++i) {
        w.a(v.out[i]);
    }
    for (std::size_t i = 900; i < v.out.size(); ++i) {
        w.b(v.out[i]);
    }
    const uint64_t t0 = w.now;
    w.now = t0 + 300 * kMs;
    LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::NONE);
    w.now = t0 + capture::kMdSilentNs + kMs;
    LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::SILENT);
}

// A line that switches later is recognised by its content, also if snapshots are always ahead of the lines.
LLTS_TEST(second_line_is_followed_again_although_snapshots_are_ahead) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(2'000, w.now);
    w.both(v1, 0);
    Venue v2(kS1, 2, w.now);
    v2.run(20, w.now);
    for (const auto& p : std::vector<Packet>(v2.out)) {
        w.a(p);
    }
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
    LLTS_EXPECT_FALSE(w.m->arb.line_followed(md::FeedLine::B));
    for (int k = 0; k < 20; ++k) {
        const std::size_t from = v2.out.size();
        v2.run(50, w.now);
        w.snapshot(v2);
        for (std::size_t i = from; i < from + 50; ++i) {
            if (i < from + 40) {
                w.both(v2.out[i]);
            }
        }
        w.now += 2 * kMs;
        w.a(v2.out[from + 49]);
        v2.run(2, w.now);
        w.now += 2 * kMs;
        w.a(v2.out.back());  // a gap, so the next snapshot is used as well
        w.now += 2 * kMs;
        w.input(Kind::MD_POLL);
    }
    LLTS_EXPECT_TRUE(w.m->arb.line_followed(md::FeedLine::B));
    LLTS_EXPECT_EQ(w.restarts(), 1ULL);
}

LLTS_TEST(silent_lines_are_noticed_and_a_snapshot_alone_does_not_hide_it) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(1'000, w.now);
    w.both(v, 0, 990);
    const uint64_t t0 = w.now;
    w.now = t0 + capture::kMdSilentNs - kMs;
    LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::NONE);
    w.now = t0 + capture::kMdSilentNs + kMs;
    LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::SILENT);
    w.input(Kind::MD_SILENT);
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_TRUE(w.m->down() == MarketDown::SILENT);
    LLTS_EXPECT_FALSE(w.m->wants_snapshot(w.now, 0, false));  // nobody there to ask
    w.snapshot(v);
    LLTS_EXPECT_FALSE(w.valid());
    w.both(v, 990);
    LLTS_EXPECT_TRUE(w.m->wants_snapshot(w.now, 0, false));
    w.snapshot(v);
    w.expect_book(v);
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    const Packet hb = v.heartbeat();  // quiet is not silent
    for (int i = 0; i < 50; ++i) {
        w.now += 100 * kMs;
        w.both(hb);
        LLTS_EXPECT_TRUE(w.m->check(w.now) == MarketDown::NONE);
    }
}

// md-gw stood still: whatever it reads next may be from before that, and so may an answer to an old question.
LLTS_TEST(after_a_pause_only_a_snapshot_asked_for_afterwards_counts) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(1'000, w.now);
    w.both(v, 0, 900);
    LLTS_EXPECT_TRUE(w.valid());
    const std::size_t before = w.published.size();
    w.now += 1'000 * kMs;
    w.input(Kind::MD_PAUSED);
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_TRUE(w.m->down() == MarketDown::PAUSED);
    const auto gone = w.m->make_stale_snapshot(w.now);
    LLTS_EXPECT_EQ(int{gone.bid_levels} + int{gone.ask_levels}, 0);
    w.both(v, 900, 950);  // what waited on the lines
    LLTS_EXPECT_EQ(w.published.size(), before);
    LLTS_EXPECT_TRUE(w.m->wants_snapshot(w.now, 0, false));
    w.request();
    const auto old = w.answer(v);
    w.now += 1'000 * kMs;
    w.input(Kind::MD_PAUSED);  // again, while it waits
    w.both(v, 950);
    w.deliver(old);
    LLTS_EXPECT_FALSE(w.valid());
    LLTS_EXPECT_EQ(w.published.size(), before);
    v.run(100, w.now);
    w.both(v, 1'000);
    w.snapshot(v);
    w.expect_book(v);
    LLTS_EXPECT_EQ(w.published.size(), before + 1);
    LLTS_EXPECT_EQ(w.published.back().header.ts_ns, w.now);
    LLTS_EXPECT_EQ(w.restarts(), 0ULL);
    v.run(100, w.now);
    w.both(v, 1'100);
    w.expect_book(v);
}

LLTS_TEST(a_pause_while_a_book_is_being_built_keeps_the_reason) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(1'000, w.now);
    w.input(Kind::MD_PAUSED);  // before anything has arrived
    LLTS_EXPECT_TRUE(w.m->down() == MarketDown::STARTING);
    w.both(v, 0, 500);
    if (!w.valid()) {
        w.snapshot(v);
    }
    w.both(v, 500);
    w.expect_book(v);
}

namespace {

struct Listener {
    int books{0}, downs{0}, empty_timers{0};
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch&) noexcept { ++books; }
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
    void on_order_submitted(protocol::Side, uint64_t, int64_t, uint32_t) noexcept {}
    void on_market_down(uint64_t, strategy::DecisionBatch&) noexcept { ++downs; }
    void on_timer(const md::TopOfBook& tob, int64_t, uint64_t, strategy::DecisionBatch&) noexcept {
        empty_timers += tob.has_both() ? 0 : 1;
    }
    void reset() noexcept {}
};
struct Sink {
    bool push(const protocol::OrderIntent&) noexcept { return true; }
};

}  // namespace

LLTS_TEST(strategy_is_told_once_that_its_book_is_gone) {
    World w;
    Venue v1(kS1, 1, w.now);
    v1.run(300, w.now);
    w.both(v1, 0);
    Listener s;
    Sink sink;
    auto host = std::make_unique<strategy::StrategyHost<Listener>>(s, strategy::HostConfig{}, exec::OrderIdGenerator{});
    (void)host->on_snapshot(w.published.back(), sink);
    LLTS_EXPECT_EQ(s.books, 1);
    Venue v2(kS2, 2, w.now);
    v2.run(300, w.now);
    w.both(v2, 0);
    for (int i = 0; i < 3; ++i) {
        (void)host->on_stale(w.m->make_stale_snapshot(w.now), true, sink);
        (void)host->on_timer(w.now, sink);
    }
    LLTS_EXPECT_EQ(s.downs, 1);
    LLTS_EXPECT_EQ(s.empty_timers, 3);
    LLTS_EXPECT_EQ(s.books, 1);
    w.snapshot(v2);
    (void)host->on_snapshot(w.published.back(), sink);
    LLTS_EXPECT_EQ(s.books, 2);
    (void)host->on_stale(w.m->make_stale_snapshot(w.now), true, sink);
    LLTS_EXPECT_EQ(s.downs, 2);
}

// Messages are missing: the last book still has its levels. A timer does not get to see them.
LLTS_TEST(timer_of_a_strategy_does_not_see_an_outdated_book) {
    World w;
    Venue v(kS1, 1, w.now);
    v.run(300, w.now);
    w.both(v, 0);
    Listener s;
    Sink sink;
    auto host = std::make_unique<strategy::StrategyHost<Listener>>(s, strategy::HostConfig{}, exec::OrderIdGenerator{});
    (void)host->on_snapshot(w.published.back(), sink);
    (void)host->on_timer(w.now, sink);
    LLTS_EXPECT_EQ(s.empty_timers, 0);
    protocol::MarketBook5Snapshot old = w.published.back();
    LLTS_REQUIRE(old.bid_levels > 0 && old.ask_levels > 0);
    old.header.flags |= protocol::FLAG_STALE;
    for (const bool trading : {true, false}) {
        (void)host->on_stale(old, trading, sink);
        (void)host->on_timer(w.now, sink);
    }
    LLTS_EXPECT_EQ(s.empty_timers, 2);
    host->observe(old);
    (void)host->on_timer(w.now, sink);
    LLTS_EXPECT_EQ(s.empty_timers, 3);
    (void)host->on_snapshot(w.published.back(), sink);
    (void)host->on_timer(w.now, sink);
    LLTS_EXPECT_EQ(s.empty_timers, 3);
}

// md-gw is gone or stands still: nobody publishes a stale book, the strategy process has to look elsewhere.
LLTS_TEST(silent_md_gw_counts_as_market_down) {
    auto nc = std::make_unique<sup::NodeControl>();
    LLTS_EXPECT_TRUE(sup::market_data_down(*nc));
    nc->md_synced.store(1);
    LLTS_EXPECT_TRUE(!sup::market_data_down(*nc));
    nc->md_wait.store(static_cast<uint32_t>(sup::MdWait::MD_GW_SILENT));
    LLTS_EXPECT_TRUE(sup::market_data_down(*nc));
    nc->md_wait.store(static_cast<uint32_t>(sup::MdWait::NONE));
    LLTS_EXPECT_TRUE(!sup::market_data_down(*nc));
}

LLTS_TEST_MAIN()
