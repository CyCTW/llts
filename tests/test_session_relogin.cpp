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
#include <set>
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
    bool start_over{false};  // the venue has no numbers: it waits for a Logon and answers it with a reset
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
                if (start_over) {
                    if (is_logon(m)) {
                        start_over = false;
                        connected = true;
                        venue->accept_with_reset(now);
                    }
                    continue;
                }
                connected = true;
                venue->on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now, [&](const fix::FixMessageView& v) {
                    uint64_t id = 0;
                    (void)v.get_u64(fix::tag::ClOrdID, id);
                    venue_orders.push_back(id);
                });
            }
            if (connected && !start_over && (!venue->on_timer(now) || venue->state() == fix::FixSessionState::CLOSED)) {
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

// ---- ctl reset-seq: an operator starts both directions over -------------------------------------------
namespace {

// The venue has started over at 1 without a word, so the session is stopped.
void stopped(FixLink& l, fix::FixSeqPersist& p) {
    l.gw->set_persist(&p);
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    l.order(1);
    l.order(2);
    l.run(20 * kSec);
    l.venue = std::make_unique<fix::FixSession<>>(l.venue_cfg);
    l.venue->restore_seqs(1, l.gw->session().next_out_seq());
    l.venue->set_transport(&l.down, &Pipe::send);
    l.connected = false;
    LLTS_REQUIRE(l.run_until(20 * kSec, [&] { return l.gw->down_reason() == SessionDown::SEQ_TOO_LOW; }));
    l.run(5 * kSec);
    l.venue_orders.clear();
}
void reset(FixLink& l) {
    l.up.q.clear();
    l.down.q.clear();
    l.gw->on_connect();
    l.gw->logon(l.now, true);
}
void answer(FixLink& l, char type, std::string_view more, uint64_t seq = 1) {
    fix::FixWriter w;
    w.begin(type, "VENUE", "LLTS", seq, l.now);
    if (type == fix::msg_type::Logon) {
        w.add_u64(fix::tag::EncryptMethod, 0);
        w.add_u64(fix::tag::HeartBtInt, 1);
        if (!more.empty()) {
            w.add_char(fix::tag::ResetSeqNumFlag, more[0]);
        }
    }
    const std::string f(w.finish());
    l.gw->on_bytes(reinterpret_cast<const uint8_t*>(f.data()), f.size(), l.now, [](const protocol::ExecutionReport&) {});
}

}  // namespace

LLTS_TEST(fix_operator_reset_starts_both_directions_over) {
    FixLink l;
    fix::FixSeqPersist p{};
    stopped(l, p);
    const uint64_t out = l.gw->session().next_out_seq(), in = l.gw->session().next_in_seq();
    LLTS_REQUIRE(out > 5 && in > 5);
    reset(l);
    LLTS_REQUIRE(l.up.q.size() == 1);
    LLTS_EXPECT_TRUE(l.up.q.front().find("\001141=Y\001") != std::string::npos &&
                     l.up.q.front().find("\00134=1\001") != std::string::npos);
    LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::RESETTING);
    LLTS_EXPECT_FALSE(may_relogin(SessionDown::RESETTING));
    LLTS_EXPECT_EQ(p.next_out_seq.load(), out);  // a gateway that dies now still knows the old numbers
    LLTS_EXPECT_EQ(p.next_in_seq.load(), in);
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    LLTS_EXPECT_EQ(l.gw->session().next_out_seq(), 2ULL);
    LLTS_EXPECT_EQ(l.gw->session().next_in_seq(), 2ULL);
    LLTS_EXPECT_EQ(p.next_out_seq.load(), 2ULL);
    LLTS_EXPECT_EQ(p.next_in_seq.load(), 2ULL);
    l.order(3);
    l.run(30 * kSec);
    LLTS_EXPECT_TRUE(l.run_until(kSec, [&] { return l.gw->logged_in() && l.in_step(); }));
    LLTS_EXPECT_EQ(l.ups, 2ULL);
    LLTS_EXPECT_TRUE(l.venue_orders == std::vector<uint64_t>{3});  // nothing from before
}

// Only time in which this side looked counts: the answer may be there already, or the venue was paused as well.
LLTS_TEST(fix_operator_reset_is_not_given_up_because_of_a_pause_of_our_own) {
    for (const uint64_t pause : {6 * kSec, 3'600 * kSec}) {
        FixLink l;
        fix::FixSeqPersist p{};
        stopped(l, p);
        reset(l);
        l.now += pause;
        l.gw->heartbeat(l.now);
        LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::RESETTING);
        answer(l, fix::msg_type::Logon, "Y");
        LLTS_EXPECT_TRUE(l.gw->logged_in());
        LLTS_EXPECT_EQ(p.next_out_seq.load(), 2ULL);
    }
    // No answer is still found out in the same time, and soon after a pause.
    for (const uint64_t pause : {uint64_t{0}, 3'600 * kSec}) {
        FixLink l;
        fix::FixSeqPersist p{};
        stopped(l, p);
        reset(l);
        l.now += pause;
        const uint64_t from = l.now;
        while (l.gw->down_reason() == SessionDown::RESETTING && l.now < from + 20 * kSec) {
            l.now += kSec / 10;
            l.gw->heartbeat(l.now);
        }
        LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::RESET_NO_ANSWER);
        LLTS_EXPECT_LE(l.now - from, fix::FixSession<>::kResetAnswerNs + kSec / 5);
        LLTS_EXPECT_GE(l.now - from, (pause == 0 ? fix::FixSession<>::kResetAnswerNs : 3 * kSec));
    }
}

LLTS_TEST(fix_operator_reset_that_is_not_confirmed_stops_with_the_reason) {
    const auto check = [](SessionDown why, auto&& venue_says) {
        FixLink l;
        fix::FixSeqPersist p{};
        stopped(l, p);
        const uint64_t out = l.gw->session().next_out_seq(), in = l.gw->session().next_in_seq();
        reset(l);
        venue_says(l);
        LLTS_EXPECT_TRUE(l.gw->down_reason() == why);
        LLTS_EXPECT_FALSE(l.gw->logged_in());
        LLTS_EXPECT_FALSE(may_relogin(why));
        LLTS_EXPECT_EQ(l.gw->session().next_out_seq(), out);
        LLTS_EXPECT_EQ(l.gw->session().next_in_seq(), in);
        LLTS_EXPECT_EQ(p.next_out_seq.load(), out);
        LLTS_EXPECT_EQ(p.next_in_seq.load(), in);
        answer(l, fix::msg_type::Logon, "Y");  // too late: a Logon now opens nothing
        LLTS_EXPECT_TRUE(l.gw->down_reason() == why && !l.gw->logged_in());
        reset(l);  // the operator tries again
        LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::RESETTING);
        answer(l, fix::msg_type::Logon, "Y");
        LLTS_EXPECT_TRUE(l.gw->logged_in());
        LLTS_EXPECT_EQ(p.next_out_seq.load(), 2ULL);
    };
    check(SessionDown::RESET_REFUSED, [](FixLink& l) { answer(l, fix::msg_type::Logout, "", 77); });
    check(SessionDown::RESET_REFUSED, [](FixLink& l) { answer(l, fix::msg_type::Reject, ""); });
    check(SessionDown::RESET_NO_FLAG, [](FixLink& l) { answer(l, fix::msg_type::Logon, ""); });
    check(SessionDown::RESET_NO_FLAG, [](FixLink& l) { answer(l, fix::msg_type::Logon, "N", 900); });
    check(SessionDown::RESET_NO_ANSWER, [](FixLink& l) {
        answer(l, fix::msg_type::Heartbeat, "", 900);  // what was on its way is no answer
        const uint64_t end = l.now + fix::FixSession<>::kResetAnswerNs;
        while (l.now + kSec / 10 < end) {
            l.now += kSec / 10;
            l.gw->heartbeat(l.now);
        }
        l.gw->heartbeat(end - 1);
        LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::RESETTING);
        LLTS_EXPECT_TRUE(l.up.q.size() == 1);  // no ResendRequest for it either
        l.gw->heartbeat(end);
    });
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

// ---- The venue restarts ------------------------------------------------------------------------------
// It has forgotten the orders it had; the connection may survive (a load balancer in between), so nobody
// tells the gateway. What was sent before must not become an order there again.
namespace {

enum class Restart {
    LOST,      // the numbers start at 1 again, nobody says so
    RESET,     // the same, but the Logon answers with ResetSeqNumFlag=Y (and nothing before a Logon counts)
    KEPT_OUT,  // it goes on with its own numbers, but does not know what it had received
};

void restart_venue(FixLink& l, Restart how) {
    const uint64_t out = l.venue->next_out_seq();
    l.venue = std::make_unique<fix::FixSession<>>(l.venue_cfg);
    l.venue->set_transport(&l.down, &Pipe::send);
    if (how == Restart::KEPT_OUT) {
        l.venue->restore_seqs(out, 1);
    }
    l.venue_orders.clear();
    l.start_over = how == Restart::RESET;
}

// Orders 1..n, all of them at the venue.
void trade(FixLink& l, uint64_t n) {
    LLTS_REQUIRE(l.run_until(kSec, [&] { return l.gw_up; }));
    for (uint64_t i = 1; i <= n; ++i) {
        l.order(i);
        l.report(i);
        l.step();
    }
    l.run(100 * kMs);
    LLTS_REQUIRE(l.venue_orders.size() == n && l.reports.size() == n);
}

}  // namespace

LLTS_TEST(fix_venue_that_lost_its_numbers_gets_no_old_order_and_the_session_stops) {
    FixLink l;
    trade(l, 200);
    restart_venue(l, Restart::LOST);
    l.order(201);  // the venue sees 203 where it expects 1 and asks for everything
    LLTS_REQUIRE(l.run_until(5 * kSec, [&] { return !l.gw_up; }));
    LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::SEQ_TOO_LOW);
    // It reports on, until its numbers have reached the one we expect, and then logs out.
    const uint64_t expected = l.gw->session().next_in_seq();
    while (l.venue->next_out_seq() < expected + 50) {
        l.report(9'000);
    }
    l.venue->logout(l.now);
    const uint64_t logons = l.logons;
    l.run(30 * kSec);
    LLTS_EXPECT_TRUE(l.venue_orders.empty());
    LLTS_EXPECT_EQ(l.reports.size(), 200U);  // nothing of the new numbering was taken for the old one
    LLTS_EXPECT_FALSE(l.gw->logged_in());
    LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::SEQ_TOO_LOW);
    LLTS_EXPECT_EQ(l.logons, logons);
    LLTS_EXPECT_EQ(l.gw->session().next_in_seq(), expected);
}

// The venue's numbers are fine, so its ResendRequest is valid.
LLTS_TEST(fix_venue_that_asks_for_everything_gets_no_old_order) {
    FixLink l;
    trade(l, 200);
    const uint64_t breaks = l.gw->breaks();
    restart_venue(l, Restart::KEPT_OUT);
    l.order(201);
    LLTS_REQUIRE(l.run_until(5 * kSec, [&] { return l.in_step(); }));
    LLTS_EXPECT_TRUE(l.venue_orders.empty());
    LLTS_EXPECT_EQ(l.gw->breaks(), breaks + 1);  // orders of this connection are gone: reconcile
    l.order(202);
    l.run(100 * kMs);
    LLTS_EXPECT_TRUE((l.venue_orders == std::vector<uint64_t>{202}));
    LLTS_EXPECT_EQ(l.losses, 0ULL);
}

LLTS_TEST(fix_venue_that_resets_the_numbers_is_logged_on_again) {
    FixLink l;
    trade(l, 200);
    for (int i = 0; i < 5; ++i) {
        const uint64_t ups = l.ups, id = 1'000 + static_cast<uint64_t>(i) * 10;
        restart_venue(l, Restart::RESET);
        l.order(id);  // goes nowhere
        LLTS_REQUIRE(l.run_until(20 * kSec, [&] { return l.ups > ups && l.in_step(); }));
        LLTS_EXPECT_TRUE(l.why == SessionDown::PEER_SILENT);
        LLTS_EXPECT_TRUE(l.venue_orders.empty());
        LLTS_EXPECT_LE(l.gw->session().next_out_seq(), 5ULL);
        l.order(id + 1);
        l.report(id + 1);
        l.run(100 * kMs);
        LLTS_EXPECT_TRUE((l.venue_orders == std::vector<uint64_t>{id + 1}));
        LLTS_EXPECT_EQ(l.reports.back(), id + 1);
        // Later losses are handled in the new numbers.
        l.stalled_until = l.now + 2'500 * kMs;
        l.run(2'500 * kMs);
        LLTS_REQUIRE(l.run_until(20 * kSec, [&] { return l.gw_up && l.in_step(); }));
        LLTS_EXPECT_EQ(l.venue_orders.size(), 1U);
    }
    LLTS_EXPECT_EQ(l.gw->session().stats().seq_too_low, 0ULL);
}

// Resets in the middle of a session, message by message.
LLTS_TEST(fix_resets_during_a_session) {
    const auto send = [](FixLink& l, char type, uint64_t seq, auto&& fields) {
        fix::FixWriter w;
        w.begin(type, "VENUE", "LLTS", seq, l.now);
        fields(w);
        const std::string_view f = w.finish();
        l.gw->on_bytes(reinterpret_cast<const uint8_t*>(f.data()), f.size(), l.now,
                       [&](const protocol::ExecutionReport& r) { l.reports.push_back(r.client_order_id); });
    };
    const auto none = [](fix::FixWriter&) {};
    {  // SequenceReset-Reset goes up: what is in between never comes. MsgSeqNum does not matter.
        FixLink l;
        trade(l, 20);
        const uint64_t next = l.gw->session().next_in_seq(), breaks = l.gw->breaks();
        send(l, fix::msg_type::SequenceReset, 1, [&](fix::FixWriter& w) { w.add_u64(fix::tag::NewSeqNo, next + 10); });
        LLTS_EXPECT_TRUE(l.gw->logged_in());
        LLTS_EXPECT_EQ(l.gw->session().next_in_seq(), next + 10);
        LLTS_EXPECT_EQ(l.gw->breaks(), breaks + 1);
        send(l, fix::msg_type::Heartbeat, next + 10, none);
        LLTS_EXPECT_TRUE(l.gw->logged_in() && !l.gw->gap_open());
        // It must not go down.
        send(l, fix::msg_type::SequenceReset, next + 11, [&](fix::FixWriter& w) { w.add_u64(fix::tag::NewSeqNo, 1); });
        LLTS_EXPECT_FALSE(l.gw->logged_in());
        LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::SEQ_TOO_LOW);
    }
    {  // GapFill below the expected number: a repeated one is ignored, a new one is an error.
        FixLink l;
        trade(l, 20);
        const uint64_t next = l.gw->session().next_in_seq();
        const auto fill = [&](bool dup) {
            send(l, fix::msg_type::SequenceReset, 3, [&](fix::FixWriter& w) {
                if (dup) {
                    w.add_char(fix::tag::PossDupFlag, 'Y');
                }
                w.add_char(fix::tag::GapFillFlag, 'Y');
                w.add_u64(fix::tag::NewSeqNo, 5);
            });
        };
        fill(true);
        LLTS_EXPECT_TRUE(l.gw->logged_in());
        LLTS_EXPECT_EQ(l.gw->session().next_in_seq(), next);
        fill(false);
        LLTS_EXPECT_TRUE(l.gw->down_reason() == SessionDown::SEQ_TOO_LOW);
    }
    {  // The venue starts over with a Logon of its own: it is answered in the same way, once.
        FixLink l;
        trade(l, 20);
        const uint64_t breaks = l.gw->breaks();
        l.up.q.clear();
        for (int i = 0; i < 2; ++i) {  // the second one answers ours
            send(l, fix::msg_type::Logon, 1, [](fix::FixWriter& w) { w.add_char(fix::tag::ResetSeqNumFlag, 'Y'); });
        }
        LLTS_EXPECT_TRUE(l.gw->logged_in());
        LLTS_EXPECT_EQ(l.gw->breaks(), breaks + 1);
        LLTS_REQUIRE(l.up.q.size() == 1);
        LLTS_EXPECT_TRUE(is_logon(l.up.q[0]) && l.up.q[0].find("\00134=1\001") != std::string::npos &&
                         l.up.q[0].find("\001141=Y\001") != std::string::npos);
        LLTS_EXPECT_EQ(l.gw->session().next_out_seq(), 2ULL);
        LLTS_EXPECT_EQ(l.gw->session().next_in_seq(), 2ULL);
        send(l, fix::msg_type::ResendRequest, 2, [](fix::FixWriter& w) {
            w.add_u64(fix::tag::BeginSeqNo, 1);
            w.add_u64(fix::tag::EndSeqNo, 0);
        });
        for (const auto& m : l.up.q) {
            LLTS_EXPECT_TRUE(m.find("\00135=D\001") == std::string::npos);
        }
    }
}

// Any range, at any time, over reconnects, resets and more orders than are stored: each order goes out once.
LLTS_TEST(fix_no_resend_request_brings_an_order_back) {
    auto gw = std::make_unique<FixVenueAdapter>(uint8_t{1}, fix::FixSessionConfig{"LLTS", "VENUE", kSec, true});
    Pipe up;
    gw->set_transport(&up, &Pipe::send);
    uint64_t now = kSec, rnd = 0x9E3779B97F4A7C15ULL, id = 0, requests = 0, frames = 0;
    std::set<std::string> sent;
    const auto pick = [&](uint64_t n) {
        rnd ^= rnd << 13U;
        rnd ^= rnd >> 7U;
        rnd ^= rnd << 17U;
        return rnd % n;
    };
    const auto recv = [&](char type, uint64_t seq, auto&& fields) {
        fix::FixWriter w;
        w.begin(type, "VENUE", "LLTS", seq, now);
        fields(w);
        const std::string_view f = w.finish();
        gw->on_bytes(reinterpret_cast<const uint8_t*>(f.data()), f.size(), now, [](const protocol::ExecutionReport&) {});
    };
    const auto connect = [&](bool reset) {
        gw->on_connect();
        gw->logon(now);
        recv(fix::msg_type::Logon, reset ? 1 : gw->session().next_in_seq(), [&](fix::FixWriter& w) {
            if (reset) {
                w.add_char(fix::tag::ResetSeqNumFlag, 'Y');
            }
        });
    };
    connect(false);
    for (int i = 0; i < 60'000; ++i) {
        now += kMs;
        protocol::OrderIntent o{};
        o.client_order_id = ++id;
        o.orig_client_order_id = id / 2;
        o.qty = 1;
        o.price_ticks = 100;
        o.instrument_id = 1;
        o.side = static_cast<uint8_t>(protocol::Side::BUY);
        LLTS_REQUIRE(i % 3 == 0 ? gw->send_new(o, now) : i % 3 == 1 ? gw->send_replace(o, now) : gw->send_cancel(id, 1, now));
        if (pick(20) == 0) {
            const uint64_t next = gw->session().next_out_seq();
            const uint64_t begin = pick(4) == 0 ? pick(3) : pick(next + 2);
            const uint64_t end = pick(2) == 0 ? 0 : begin + pick(next + 2);
            recv(fix::msg_type::ResendRequest, gw->session().next_in_seq(), [&](fix::FixWriter& w) {
                w.add_u64(fix::tag::BeginSeqNo, begin);
                w.add_u64(fix::tag::EndSeqNo, end);
            });
            ++requests;
        } else if (pick(2'000) == 0) {
            connect(pick(2) == 0);
        }
        for (; !up.q.empty(); up.q.pop_front()) {
            const std::string& m = up.q.front();
            for (const char* t : {"\00135=D\001", "\00135=G\001", "\00135=F\001"}) {
                if (m.find(t) != std::string::npos) {
                    ++frames;
                    const std::size_t at = m.find("\00111=") + 4;
                    LLTS_REQUIRE(sent.insert(t + m.substr(at, m.find('\001', at) - at)).second);
                }
            }
        }
    }
    LLTS_EXPECT_EQ(frames, 60'000ULL);
    LLTS_EXPECT_GT(requests, 2'000ULL);
    LLTS_EXPECT_TRUE(gw->logged_in());
}

// The venue's heartbeats keep a session up on which nothing else happens; without them it is over after the
// limit. Time in which the gateway itself did not run does not count.
LLTS_TEST(ouch_silence_counts_only_while_we_are_looking) {
    constexpr uint64_t kTick = 100 * kMs;
    SilenceTimer t(SilenceTimer::kDefaultLimitNs);
    LLTS_EXPECT_EQ(SilenceTimer::kDefaultLimitNs, 15 * kSec);
    uint64_t now = 1'000 * kSec, rx = now;
    for (int i = 0; i < 3'000; ++i, now += kTick) {  // 5 minutes of nothing but heartbeats
        rx = i % 10 == 0 ? now : rx;
        LLTS_REQUIRE(!t.expired(rx, now));
    }
    // 14 heartbeats are missing, the next one arrives; then we are stopped for a minute, twice.
    for (rx = now; now - rx < 14'900 * kMs; now += kTick) {
        LLTS_REQUIRE(!t.expired(rx, now));
    }
    rx = now;
    LLTS_EXPECT_TRUE(!t.expired(rx, now));
    LLTS_EXPECT_TRUE(!t.expired(rx, now += 60 * kSec));
    LLTS_EXPECT_TRUE(!t.expired(rx, now += 60 * kSec));
    rx = now += kTick;  // what had been waiting is read
    uint64_t gone = 0;
    for (; gone == 0 && now - rx < 60 * kSec; now += kTick) {
        gone = t.expired(rx, now) ? now - rx : 0;
    }
    LLTS_EXPECT_EQ(gone, 15 * kSec);
    rx = now;  // logged on again
    LLTS_EXPECT_TRUE(!t.expired(rx, now));

    OuchVenueAdapter ad(0);
    ad.peer_silent();
    LLTS_EXPECT_TRUE(!ad.logged_in() && ad.down_reason() == SessionDown::PEER_SILENT && may_relogin(ad.down_reason()));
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
