// An order session that is lost comes back without help: exec::ReloginTimer + the venue adapters, driven
// like ord-gw drives them, against a counterparty that behaves like a real one (exchange-sim is more
// forgiving): it closes the connection when the peer is silent, whatever is in flight on a closed
// connection is gone, and on a new one it listens to nothing but a Logon.

#include "tests/test_framework.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <memory>
#include <string>
#include <vector>

#include "llts/exec/session_relogin.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/exec/venue_adapters.hpp"

using namespace llts;
using namespace llts::exec;

namespace {

constexpr uint64_t kMs = 1'000'000ULL;
constexpr uint64_t kSec = 1'000 * kMs;

struct Pipe {
    std::deque<std::string> q;
    static void send(void* ctx, const char* d, std::size_t n) { static_cast<Pipe*>(ctx)->q.emplace_back(d, n); }
};

bool is_logon(const std::string& m) { return m.find("\00135=A\001") != std::string::npos; }

struct FixLink {
    fix::FixSessionConfig venue_cfg{"VENUE", "LLTS", kSec, false};
    Pipe up, down;  // gateway -> venue, venue -> gateway
    std::unique_ptr<FixVenueAdapter> gw = std::make_unique<FixVenueAdapter>(uint8_t{1}, fix::FixSessionConfig{"LLTS", "VENUE", kSec, true});
    std::unique_ptr<fix::FixSession<>> venue = std::make_unique<fix::FixSession<>>(venue_cfg);
    ReloginTimer timer;
    uint64_t now{kSec};
    uint64_t stalled_until{0};
    bool connected{false}, gw_up{false};
    uint64_t logons{0}, ups{0}, losses{0};
    SessionDown why{SessionDown::NONE};
    std::vector<uint64_t> venue_orders;  // ClOrdIDs, in order of arrival
    std::vector<uint64_t> reports;

    FixLink() {
        gw->set_transport(&up, &Pipe::send);
        venue->set_transport(&down, &Pipe::send);
        log_on();
    }
    void log_on() {
        up.q.clear();  // a new connection: nothing of the old one arrives any more
        down.q.clear();
        connected = false;
        gw->on_connect();
        gw->logon(now);
        timer.logon_sent(now);
        ++logons;
    }
    void order(uint64_t id) {
        protocol::OrderIntent o{};
        o.client_order_id = id;
        o.price_ticks = 100;
        o.qty = 1;
        o.instrument_id = 1;
        o.side = static_cast<uint8_t>(protocol::Side::BUY);
        (void)gw->send_new(o, now);
    }
    void report(uint64_t id) {  // (the venue books it even while nobody is connected)
        (void)venue->send_app(fix::msg_type::ExecutionReport, now, [&](fix::FixWriter& w) {
            w.add_u64(fix::tag::ClOrdID, id);
            w.add_u64(fix::tag::ExecID, 0);
            w.add_char(fix::tag::ExecType, '0');
            w.add_u64(fix::tag::Symbol, 1);
            w.add_u64(fix::tag::LeavesQty, 1);
        });
        if (!connected) {
            down.q.clear();
        }
    }
    void step() {  // 10 ms
        now += 10 * kMs;
        if (now >= stalled_until) {
            while (!up.q.empty()) {
                const std::string m = std::move(up.q.front());
                up.q.pop_front();
                if (!connected && !is_logon(m)) {
                    continue;
                }
                connected = true;
                venue->on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now, [&](const fix::FixMessageView& v) {
                    uint64_t id = 0;
                    (void)v.get_u64(fix::tag::ClOrdID, id);
                    venue_orders.push_back(id);
                });
            }
            if (connected && (!venue->on_timer(now) || venue->state() == fix::FixSessionState::CLOSED)) {
                connected = false;
            }
        }
        while (!down.q.empty()) {
            const std::string m = std::move(down.q.front());
            down.q.pop_front();
            const bool was = gw->logged_in();
            gw->on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now,
                         [&](const protocol::ExecutionReport& r) { reports.push_back(r.client_order_id); });
            ups += !was && gw->logged_in() ? 1U : 0U;
        }
        gw->heartbeat(now);
        // as in ord_gw_loop
        if (gw->logged_in() != gw_up) {
            gw_up = gw->logged_in();
            if (gw_up) {
                timer.up(now);
            } else {
                ++losses;
                timer.lost(now);
                why = gw->down_reason();
            }
        }
        if (!gw_up && may_relogin(gw->down_reason()) && timer.due(now)) {
            log_on();
        }
    }
    bool run_until(uint64_t limit_ns, auto&& pred) {
        const uint64_t end = now + limit_ns;
        while (now < end && !pred()) {
            step();
        }
        return pred();
    }
    void run(uint64_t ns) {
        (void)run_until(ns, [] { return false; });
    }
    [[nodiscard]] bool in_step() const {
        return gw->session().next_out_seq() == venue->next_in_seq() && venue->next_out_seq() == gw->session().next_in_seq();
    }
};

}  // namespace

LLTS_TEST(relogin_waits_longer_each_time_and_starts_over_after_a_stable_session) {
    ReloginTimer t;
    uint64_t now = 100 * kSec;
    t.logon_sent(now);
    std::vector<uint64_t> waits;
    const auto wait = [&] {
        uint64_t w = 0;
        while (!t.due(now + w)) {
            w += 10 * kMs;
        }
        return w / kMs;
    };
    for (int i = 0; i < 6; ++i) {
        waits.push_back(wait());
        now += waits.back() * kMs;
        t.logon_sent(now);
    }
    LLTS_EXPECT_TRUE((waits == std::vector<uint64_t>{1000, 2000, 4000, 5000, 5000, 5000}));
    t.up(now);
    t.lost(now + 9 * kSec);  // it did not last
    now += 9 * kSec;
    LLTS_EXPECT_EQ(wait(), 5000ULL);
    now += 5 * kSec;
    t.logon_sent(now);
    t.up(now);
    now += 10 * kSec;
    t.lost(now);
    LLTS_EXPECT_EQ(wait(), 100ULL);
}

// The stall is as long as in the bug report and longer; what the gateway sent meanwhile is lost.
LLTS_TEST(fix_session_comes_back_after_the_venue_stalled) {
    for (const uint64_t stall_ms : {1'900ULL, 2'300ULL, 3'000ULL, 30'000ULL}) {
        FixLink l;
        LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
        l.run(20 * kSec);
        l.order(1);
        l.step();
        l.stalled_until = l.now + stall_ms * kMs;
        l.order(2);
        l.run(500 * kMs);
        l.order(3);
        const uint64_t before = l.logons;
        l.run(stall_ms * kMs - 500 * kMs);
        LLTS_REQUIRE(l.run_until(10 * kSec, [&] { return l.gw_up && l.connected && l.in_step(); }));
        if (stall_ms >= 2'300) {
            LLTS_EXPECT_EQ(l.losses, 1ULL);
            LLTS_EXPECT_TRUE(l.why == SessionDown::PEER_SILENT);
            LLTS_EXPECT_LE(l.logons - before, stall_ms / 4'000 + 3);  // no busy loop
        }
        // Orders 2 and 3 arrived with the old connection or never. They do not come late.
        const std::size_t arrived = l.venue_orders.size();
        l.order(4);
        l.report(77);
        l.run(kSec);
        LLTS_EXPECT_EQ(l.venue_orders.size(), arrived + 1);
        LLTS_EXPECT_EQ(l.venue_orders.back(), 4ULL);
        LLTS_EXPECT_EQ(l.gw->session().stats().messages_resent, 0ULL);
        LLTS_REQUIRE(!l.reports.empty());
        LLTS_EXPECT_EQ(l.reports.back(), 77ULL);
        LLTS_EXPECT_EQ(l.gw->session().stats().seq_too_low + l.venue->stats().seq_too_low, 0ULL);
    }
}

// The venue keeps booking while we are away: its reports come after the logon, all of them, once.
LLTS_TEST(fix_reports_missed_while_disconnected_are_resent_after_the_logon) {
    FixLink l;
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    l.connected = false;  // the connection breaks, unnoticed by the gateway
    l.up.q.clear();
    for (uint64_t i = 1; i <= 30; ++i) {
        l.report(i);
    }
    LLTS_REQUIRE(l.run_until(20 * kSec, [&] { return l.losses == 1 && l.gw_up && l.in_step() && !l.gw->gap_open(); }));
    LLTS_REQUIRE(l.reports.size() == 30);
    for (uint64_t i = 0; i < 30; ++i) {
        LLTS_EXPECT_EQ(l.reports[i], i + 1);
    }
}

LLTS_TEST(fix_session_survives_repeated_stalls) {
    FixLink l;
    uint64_t id = 0;
    for (int i = 0; i < 25; ++i) {
        LLTS_REQUIRE(l.run_until(15 * kSec, [&] { return l.gw_up && l.connected && l.in_step(); }));
        l.order(++id);
        l.step();
        l.run(static_cast<uint64_t>(i % 5) * kSec);
        LLTS_REQUIRE(!l.venue_orders.empty() && l.venue_orders.back() == id);
        l.stalled_until = l.now + 2'500 * kMs;
        l.run(2'500 * kMs);
    }
    LLTS_REQUIRE(l.run_until(15 * kSec, [&] { return l.gw_up && l.connected && l.in_step(); }));
    LLTS_EXPECT_GT(l.losses, 20ULL);
    LLTS_EXPECT_EQ(l.venue_orders.size(), 25U);
    LLTS_EXPECT_LE(l.logons, l.losses * 3 + 1);
}

LLTS_TEST(fix_session_logs_on_again_after_the_venue_logged_out) {
    FixLink l;
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    l.venue->logout(l.now);
    LLTS_REQUIRE(l.run_until(kSec, [&] { return !l.gw_up; }));
    LLTS_EXPECT_TRUE(l.why == SessionDown::PEER_LOGOUT);
    LLTS_REQUIRE(l.run_until(10 * kSec, [&] { return l.gw_up && l.in_step(); }));
}

// The venue starts over at 1 without saying so. Its messages up to the number we expect would be taken for
// repeated ones, so this is no session to trade on, and trying again and again would only hide the gap.
LLTS_TEST(fix_sequence_too_low_stops_with_the_reason_and_is_not_retried) {
    FixLink l;
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    l.run(20 * kSec);
    l.venue = std::make_unique<fix::FixSession<>>(l.venue_cfg);
    l.venue->restore_seqs(1, l.gw->session().next_out_seq());
    l.venue->set_transport(&l.down, &Pipe::send);
    l.connected = false;
    LLTS_REQUIRE(l.run_until(20 * kSec, [&] { return l.gw->down_reason() == SessionDown::SEQ_TOO_LOW; }));
    const uint64_t logons = l.logons;
    l.run(5 * kSec);  // (the venue notices that we are gone)
    const uint64_t venue_seq = l.venue->next_out_seq();
    l.run(60 * kSec);
    LLTS_EXPECT_EQ(l.logons, logons);
    LLTS_EXPECT_EQ(l.ups, 1ULL);  // not even for a moment
    LLTS_EXPECT_FALSE(l.gw->logged_in());
    LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::SEQ_TOO_LOW);
    LLTS_EXPECT_EQ(l.venue->next_out_seq(), venue_seq);  // no endless exchange of Logouts
}

// The other way round: the venue refuses a Logon whose number it has seen. It does not answer with a Logon
// first, so the session never looks up, and the attempts stay spaced out.
LLTS_TEST(fix_logon_with_a_used_sequence_number_is_refused) {
    FixLink l;
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    l.run(60 * kSec);
    l.gw->session().restore_seqs(1, l.gw->session().next_in_seq());
    l.venue->logout(l.now);
    const uint64_t logons = l.logons;
    l.run(20 * kSec);
    LLTS_EXPECT_EQ(l.ups, 1ULL);
    LLTS_EXPECT_GE(l.logons, logons + 3);
    LLTS_EXPECT_LE(l.logons, logons + 7);
}

LLTS_TEST(ouch_session_tells_why_it_ended_and_can_log_on_again) {
    OuchVenueAdapter ad(0);
    Pipe up;
    ad.set_transport(&up, &Pipe::send);
    const auto feed = [&](SoupPacketType t, const uint8_t* p, std::size_t n) {
        uint8_t f[64];
        const std::size_t len = SoupBinTcpCodec::encode_frame(t, p, n, f, sizeof(f));
        ad.on_bytes(f, len, 1, [](const protocol::ExecutionReport&) {});
    };
    const uint8_t accepted[SoupBinTcpCodec::kLoginAcceptedPayloadSize]{};
    ad.on_connect();
    ad.logon(1);
    feed(SoupPacketType::LOGIN_ACCEPTED, accepted, sizeof(accepted));
    LLTS_EXPECT_TRUE(ad.logged_in() && ad.down_reason() == SessionDown::NONE);
    feed(SoupPacketType::END_OF_SESSION, nullptr, 0);
    LLTS_EXPECT_TRUE(!ad.logged_in() && ad.down_reason() == SessionDown::PEER_LOGOUT);
    ad.on_connect();
    ad.logon(2);
    LLTS_EXPECT_TRUE(ad.down_reason() == SessionDown::NONE);  // on its way
    const uint8_t reason = 'S';
    feed(SoupPacketType::LOGIN_REJECTED, &reason, 1);
    LLTS_EXPECT_TRUE(!ad.logged_in() && ad.down_reason() == SessionDown::REJECTED);
    LLTS_EXPECT_TRUE(may_relogin(ad.down_reason()));
    ad.on_connect();
    ad.logon(3);
    feed(SoupPacketType::LOGIN_ACCEPTED, accepted, sizeof(accepted));
    LLTS_EXPECT_TRUE(ad.logged_in());
    LLTS_EXPECT_EQ(up.q.size(), 3U);
}

LLTS_TEST_MAIN()
