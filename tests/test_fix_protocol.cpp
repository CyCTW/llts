// Phase 3: FIX 4.4 codec + session layer + FIX venue
//   - encode/decode round trip, BodyLength / CheckSum, fixed-point prices (no double)
//   - 1M-case fuzz (mutations, truncations, garbage, random TCP splits): no crash, no false OK
//   - session over a lossy link: ResendRequest / PossDup / SequenceReset-GapFill, exactly-once
//   - restart with persisted sequence numbers; TestRequest timeout
//   - FIX venue vs OUCH venue: identical order flow gives identical canonical reports

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <memory>
#include <string>
#include <vector>

#include "llts/exec/fix_codec.hpp"
#include "llts/exec/fix_session.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/sim/fix_venue_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::exec::fix;

namespace {

std::string sample_new_order(uint64_t seq, uint64_t clord, int64_t px) {
    FixWriter w;
    w.begin(msg_type::NewOrderSingle, "LLTS", "VENUE", seq, 123456789);
    w.add_u64(tag::ClOrdID, clord);
    w.add_u64(tag::Symbol, 1);
    w.add_char(tag::Side, '1');
    w.add_i64(tag::OrderQty, 10);
    w.add_char(tag::OrdType, '2');
    w.add_price(tag::Price, px);
    w.add_char(tag::TimeInForce, '0');
    const auto f = w.finish();
    return std::string(f);
}

// In-memory link with optional loss, used to connect two sessions.
struct Link {
    std::deque<std::string> q;
    sim::FastPrng rng{1};
    uint32_t drop_ppm{0};
    uint64_t dropped{0};
    bool down{false};
    static void send(void* ctx, const char* d, std::size_t n) {
        auto* l = static_cast<Link*>(ctx);
        if (l->down) {
            return;
        }
        if (l->drop_ppm != 0 && l->rng.uniform(1'000'000) < l->drop_ppm) {
            ++l->dropped;
            return;
        }
        l->q.emplace_back(d, n);
    }
};

}  // namespace

LLTS_TEST(fix_roundtrip_bodylength_checksum_price) {
    const std::string m = sample_new_order(7, 987654321ULL, 1'002'500);
    LLTS_EXPECT_EQ(m.substr(0, 10), std::string("8=FIX.4.4\x01"));
    // independent checksum
    const std::size_t cs = m.rfind("10=");
    uint32_t sum = 0;
    for (std::size_t i = 0; i < cs; ++i) {
        sum += static_cast<uint8_t>(m[i]);
    }
    char want[4];
    std::snprintf(want, sizeof(want), "%03u", sum % 256U);
    LLTS_EXPECT_EQ(m.substr(cs + 3, 3), std::string(want));
    // independent body length
    const std::size_t b0 = m.find('\x01', 10) + 1;
    LLTS_EXPECT_EQ(std::to_string(cs - b0), m.substr(12, m.find('\x01', 10) - 12));

    FixMessageView v{};
    std::size_t used = 0;
    LLTS_REQUIRE(FixCodec::parse(m.data(), m.size(), v, used) == FixParseStatus::OK);
    LLTS_EXPECT_EQ(used, m.size());
    LLTS_EXPECT_EQ(v.msg_type, msg_type::NewOrderSingle);
    LLTS_EXPECT_EQ(v.seq, 7ULL);
    uint64_t clord = 0;
    int64_t px = 0;
    LLTS_EXPECT_TRUE(v.get_u64(tag::ClOrdID, clord));
    LLTS_EXPECT_EQ(clord, 987654321ULL);
    LLTS_EXPECT_TRUE(v.get_price(tag::Price, px));
    LLTS_EXPECT_EQ(px, 1'002'500);
    LLTS_EXPECT_EQ(v.get(tag::Price), std::string_view("100.2500"));

    int64_t t = 0;
    LLTS_EXPECT_TRUE(parse_price("0.0001", t));
    LLTS_EXPECT_EQ(t, 1);
    LLTS_EXPECT_TRUE(parse_price("-12.5", t));
    LLTS_EXPECT_EQ(t, -125'000);
    LLTS_EXPECT_FALSE(parse_price("1.00001", t));  // too many decimals
    LLTS_EXPECT_FALSE(parse_price("1.", t));
    LLTS_EXPECT_FALSE(parse_price("99999999999999999999", t));
    char buf[32];
    const std::size_t n = write_price(buf, -125'000);
    LLTS_EXPECT_EQ(std::string(buf, n), std::string("-12.5000"));
}

LLTS_TEST(fix_fuzz_one_million_cases_no_false_ok) {
    sim::FastPrng rng(0xF1F1);
    std::vector<std::string> seeds;
    for (uint64_t i = 1; i <= 64; ++i) {
        seeds.push_back(sample_new_order(i, i * 1000003ULL, static_cast<int64_t>(i * 17 + 1)));
    }
    uint64_t ok = 0, rejected = 0, need_more = 0;
    const uint64_t kCases = 1'000'000;
    std::string m;
    for (uint64_t c = 0; c < kCases; ++c) {
        m = seeds[rng.uniform(seeds.size())];
        const uint64_t mode = rng.uniform(6);
        if (mode == 0) {
            const std::size_t k = 1 + rng.uniform(4);
            for (std::size_t j = 0; j < k; ++j) {
                m[rng.uniform(m.size())] = static_cast<char>(rng.uniform(256));
            }
        } else if (mode == 1) {
            m.resize(rng.uniform(m.size()));
        } else if (mode == 2) {
            m.insert(rng.uniform(m.size()), 1, static_cast<char>(rng.uniform(256)));
        } else if (mode == 3) {
            m.assign(rng.uniform(200), '\0');
            for (auto& ch : m) {
                ch = static_cast<char>(rng.uniform(256));
            }
        } else if (mode == 4) {
            m.erase(rng.uniform(m.size()), 1 + rng.uniform(8));
        }
        FixMessageView v{};
        std::size_t used = 0;
        const auto st = FixCodec::parse(m.data(), m.size(), v, used);
        if (st == FixParseStatus::OK) {
            ++ok;
            // an accepted frame must have a correct checksum and body length
            LLTS_REQUIRE(used <= m.size() && used >= 7);
            uint32_t sum = 0;
            for (std::size_t i = 0; i + 7 < used; ++i) {
                sum += static_cast<uint8_t>(m[i]);
            }
            const uint32_t got = static_cast<uint32_t>((m[used - 4] - '0') * 100 + (m[used - 3] - '0') * 10 + (m[used - 2] - '0'));
            LLTS_REQUIRE(sum % 256U == got);
            LLTS_REQUIRE(v.field_count > 0 && v.fields[0].tag == tag::MsgType);
        } else if (st == FixParseStatus::NEED_MORE_DATA) {
            ++need_more;
        } else {
            ++rejected;
        }
    }
    std::printf("  fuzz: %llu cases ok=%llu need_more=%llu rejected=%llu\n", static_cast<unsigned long long>(kCases),
                static_cast<unsigned long long>(ok), static_cast<unsigned long long>(need_more),
                static_cast<unsigned long long>(rejected));
    LLTS_EXPECT_GT(ok, 0ULL);
    LLTS_EXPECT_GT(rejected, 0ULL);
}

LLTS_TEST(fix_stream_parser_random_splits) {
    sim::FastPrng rng(5);
    std::string stream;
    const uint64_t n = 5000;
    for (uint64_t i = 1; i <= n; ++i) {
        stream += sample_new_order(i, i, static_cast<int64_t>(i));
    }
    auto parser = std::make_unique<FixStreamParser<>>();
    uint64_t next = 1, bad = 0;
    std::size_t pos = 0;
    while (pos < stream.size()) {
        const std::size_t chunk = 1 + rng.uniform(300);
        const std::size_t len = std::min(chunk, stream.size() - pos);
        const auto st = parser->feed(reinterpret_cast<const uint8_t*>(stream.data() + pos), len, [&](const FixMessageView& v) {
            uint64_t clord = 0;
            if (!v.get_u64(tag::ClOrdID, clord) || clord != next || v.seq != next) {
                ++bad;
            }
            ++next;
        });
        LLTS_REQUIRE(st == FixParseStatus::OK);
        pos += len;
    }
    LLTS_EXPECT_EQ(bad, 0ULL);
    LLTS_EXPECT_EQ(next, n + 1);
}

namespace {
struct SessionPair {
    std::unique_ptr<FixSession<>> ini =
        std::make_unique<FixSession<>>(FixSessionConfig{"LLTS", "VENUE", 1'000'000'000ULL, true, 5'000'000ULL});
    std::unique_ptr<FixSession<>> acc =
        std::make_unique<FixSession<>>(FixSessionConfig{"VENUE", "LLTS", 1'000'000'000ULL, false, 5'000'000ULL});
    Link to_acc, to_ini;
    std::vector<uint64_t> acc_got, ini_got;
    uint64_t now{1};

    SessionPair() {
        to_ini.rng = sim::FastPrng(2);  // independent loss pattern per direction
        ini->set_transport(&to_acc, &Link::send);
        acc->set_transport(&to_ini, &Link::send);
    }
    void pump() {
        for (int guard = 0; guard < 100000 && (!to_acc.q.empty() || !to_ini.q.empty()); ++guard) {
            while (!to_acc.q.empty()) {
                const std::string m = std::move(to_acc.q.front());
                to_acc.q.pop_front();
                acc->on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now, [&](const FixMessageView& v) {
                    uint64_t id = 0;
                    (void)v.get_u64(tag::ClOrdID, id);
                    acc_got.push_back(id);
                });
            }
            while (!to_ini.q.empty()) {
                const std::string m = std::move(to_ini.q.front());
                to_ini.q.pop_front();
                ini->on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now, [&](const FixMessageView& v) {
                    uint64_t id = 0;
                    (void)v.get_u64(tag::ClOrdID, id);
                    ini_got.push_back(id);
                });
            }
        }
    }
    static void add_clord(FixWriter& w, uint64_t id) {
        w.add_u64(tag::ClOrdID, id);
        w.add_u64(tag::Symbol, 1);
    }
};
}  // namespace

LLTS_TEST(fix_session_lossy_link_exactly_once_in_order) {
    SessionPair p;
    p.ini->logon(p.now);
    p.pump();
    LLTS_REQUIRE(p.ini->active() && p.acc->active());
    // 0.2% message loss in both directions (FIX rides on TCP: loss shows up as occasional holes,
    // e.g. around a reconnect, not as heavy i.i.d. loss). Lost ResendRequests / resent
    // messages are themselves recovered by the resend timeout.
    p.to_acc.drop_ppm = 2'000;
    p.to_ini.drop_ppm = 2'000;
    const uint64_t n = 20'000;
    for (uint64_t i = 1; i <= n; ++i) {
        (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, i); });
        (void)p.acc->send_app(msg_type::ExecutionReport, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, i); });
        p.now += 50'000;  // 20k msgs/s each way
        (void)p.ini->on_timer(p.now);
        (void)p.acc->on_timer(p.now);
        p.pump();
    }
    // stop losing and flush the tails with heartbeats (a gap is only noticed on the next message)
    p.to_acc.drop_ppm = 0;
    p.to_ini.drop_ppm = 0;
    for (int k = 0; k < 6; ++k) {
        p.now += 2'000'000'000ULL;
        (void)p.ini->on_timer(p.now);
        (void)p.acc->on_timer(p.now);
        p.pump();
    }
    std::printf("  dropped: to_acc=%llu to_ini=%llu | ini resend_req=%llu gapfill_tx=%llu resent=%llu possdup_ignored=%llu\n",
                static_cast<unsigned long long>(p.to_acc.dropped), static_cast<unsigned long long>(p.to_ini.dropped),
                static_cast<unsigned long long>(p.ini->stats().resend_requests_sent),
                static_cast<unsigned long long>(p.acc->stats().gap_fills_sent),
                static_cast<unsigned long long>(p.ini->stats().messages_resent + p.acc->stats().messages_resent),
                static_cast<unsigned long long>(p.ini->stats().possdup_ignored + p.acc->stats().possdup_ignored));
    LLTS_REQUIRE(p.acc_got.size() == n);
    LLTS_REQUIRE(p.ini_got.size() == n);
    for (uint64_t i = 0; i < n; ++i) {
        LLTS_REQUIRE(p.acc_got[i] == i + 1 && p.ini_got[i] == i + 1);
    }
    LLTS_EXPECT_GT(p.ini->stats().resend_requests_sent + p.acc->stats().resend_requests_sent, 0ULL);
    LLTS_EXPECT_EQ(p.ini->stats().seq_too_low + p.acc->stats().seq_too_low, 0ULL);
}

LLTS_TEST(fix_session_restart_resumes_persisted_sequence) {
    SessionPair p;
    FixSeqPersist persist{};
    p.ini->set_persist(&persist);
    p.ini->logon(p.now);
    p.pump();
    for (uint64_t i = 1; i <= 100; ++i) {
        (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, i); });
    }
    p.pump();
    // Initiator process dies. While it is down the venue keeps sending execution reports.
    p.ini.reset();
    for (uint64_t i = 1; i <= 50; ++i) {
        (void)p.acc->send_app(msg_type::ExecutionReport, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, 1000 + i); });
    }
    const uint64_t out_before = persist.next_out_seq.load();
    const uint64_t in_before = persist.next_in_seq.load();
    // Restart: new process, sequence numbers from persistent storage, same session.
    p.ini = std::make_unique<FixSession<>>(FixSessionConfig{"LLTS", "VENUE", 1'000'000'000ULL, true});
    p.ini->set_transport(&p.to_acc, &Link::send);
    p.ini->restore_seqs(out_before, in_before);
    p.ini->set_persist(&persist);
    p.ini->on_connect();
    p.ini->logon(p.now);  // no ResetSeqNumFlag
    p.pump();
    LLTS_EXPECT_TRUE(p.ini->active());
    LLTS_EXPECT_EQ(p.acc->stats().seq_too_low, 0ULL);
    LLTS_EXPECT_EQ(p.ini->stats().seq_too_low, 0ULL);
    // The 50 reports queued while down are delivered once, in order.
    LLTS_REQUIRE(p.ini_got.size() == 50);
    for (uint64_t i = 0; i < 50; ++i) {
        LLTS_EXPECT_EQ(p.ini_got[i], 1001 + i);
    }
    for (uint64_t i = 101; i <= 120; ++i) {
        (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, i); });
    }
    p.pump();
    LLTS_EXPECT_EQ(p.acc_got.size(), 120U);
    LLTS_EXPECT_GE(persist.next_out_seq.load(), out_before + 21);
}

LLTS_TEST(fix_session_restart_with_lost_outbound_store_gap_fills) {
    // Messages sent just before the crash were lost on the wire and the new process has no
    // copy: the peer's ResendRequest is answered with SequenceReset-GapFill (no stale resend).
    SessionPair p;
    FixSeqPersist persist{};
    p.ini->set_persist(&persist);
    p.ini->logon(p.now);
    p.pump();
    p.to_acc.down = true;
    for (uint64_t i = 1; i <= 5; ++i) {
        (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, i); });
    }
    p.to_acc.down = false;
    const uint64_t o = persist.next_out_seq.load(), in = persist.next_in_seq.load();
    p.ini = std::make_unique<FixSession<>>(FixSessionConfig{"LLTS", "VENUE", 1'000'000'000ULL, true});
    p.ini->set_transport(&p.to_acc, &Link::send);
    p.ini->restore_seqs(o, in);
    p.ini->logon(p.now);
    p.pump();
    (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, 6); });
    p.pump();
    LLTS_EXPECT_GT(p.acc->stats().resend_requests_sent, 0ULL);
    LLTS_EXPECT_GT(p.ini->stats().gap_fills_sent, 0ULL);
    LLTS_EXPECT_EQ(p.acc_got.size(), 1U);  // only #6: #1..#5 never reached the venue
    LLTS_EXPECT_EQ(p.acc->next_in_seq(), p.ini->next_out_seq());
}

// With a message limit the gateway does not repeat old orders on request: the missing numbers are
// closed with GapFill only, and the session goes on.
LLTS_TEST(fix_session_without_resending_only_gap_fills) {
    SessionPair p;
    FixSessionConfig cfg{"LLTS", "VENUE", 1'000'000'000ULL, true, 5'000'000ULL};
    cfg.resend_app = false;
    p.ini = std::make_unique<FixSession<>>(cfg);
    p.ini->set_transport(&p.to_acc, &Link::send);
    p.ini->logon(p.now);
    p.pump();
    p.to_acc.down = true;
    for (uint64_t i = 1; i <= 5; ++i) {
        (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, i); });
    }
    p.to_acc.down = false;
    // #6 shows the gap and is dropped with it; it is not repeated either.
    (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, 6); });
    p.pump();
    LLTS_EXPECT_EQ(p.acc->stats().resend_requests_sent, 1ULL);
    LLTS_EXPECT_EQ(p.ini->stats().messages_resent, 0ULL);
    LLTS_EXPECT_EQ(p.ini->stats().app_not_resent, 6ULL);
    LLTS_EXPECT_TRUE(p.acc_got.empty());
    LLTS_EXPECT_EQ(p.acc->next_in_seq(), p.ini->next_out_seq());
    (void)p.ini->send_app(msg_type::NewOrderSingle, p.now, [&](FixWriter& w) { SessionPair::add_clord(w, 7); });
    p.pump();
    LLTS_REQUIRE(p.acc_got.size() == 1);
    LLTS_EXPECT_EQ(p.acc_got[0], 7ULL);
}

LLTS_TEST(fix_session_test_request_timeout) {
    SessionPair p;
    p.ini->logon(p.now);
    p.pump();
    p.to_ini.down = true;  // venue goes silent
    uint64_t t = p.now;
    bool alive = true;
    for (int i = 0; i < 10 && alive; ++i) {
        t += 700'000'000ULL;
        alive = p.ini->on_timer(t);
        p.to_acc.q.clear();
    }
    LLTS_EXPECT_FALSE(alive);
    LLTS_EXPECT_GT(p.ini->stats().test_requests_sent, 0ULL);
    LLTS_EXPECT_EQ(p.ini->stats().timeouts, 1ULL);
}

namespace {
struct Wire {
    std::deque<std::string> q;
    static void send(void* ctx, const char* d, std::size_t n) { static_cast<Wire*>(ctx)->q.emplace_back(d, n); }
};

struct Rep {
    uint64_t clord;
    uint8_t et;
    int32_t last_qty;
    int32_t leaves;
    int64_t px;
    uint64_t succ{0};  // REPLACED: the successor id (canonical exec_id)
    bool operator==(const Rep&) const = default;
};

Rep rep_of(const protocol::ExecutionReport& r) {
    const auto et = static_cast<protocol::ExecType>(r.exec_type);
    const bool replaced = et == protocol::ExecType::REPLACED;
    return Rep{r.client_order_id, r.exec_type, r.last_qty, r.leaves_qty,
               et == protocol::ExecType::NEW_ACK || replaced ? r.last_price_ticks : 0, replaced ? r.exec_id : 0};
}
}  // namespace

LLTS_TEST(fix_venue_equivalent_to_ouch_venue) {
    // Same book, same orders: OUCH path and FIX path must yield identical canonical reports.
    auto ouch_ex = std::make_unique<sim::ExchangeSimulator>(1);
    auto fix_ex = std::make_unique<sim::FixVenueSimulator>(1);
    Wire o_up, o_down, f_up, f_down;
    ouch_ex->set_sinks([](const uint8_t*, std::size_t) {},
                       [&](const uint8_t* d, std::size_t n) { o_down.q.emplace_back(reinterpret_cast<const char*>(d), n); });
    fix_ex->set_transport(&f_down, &Wire::send);
    exec::OuchVenueAdapter oa(0);
    exec::FixVenueAdapter fa(1);
    oa.set_transport(&o_up, &Wire::send);
    fa.set_transport(&f_up, &Wire::send);
    std::vector<Rep> o_reps, f_reps;
    uint64_t now = 1000;
    auto pump = [&] {
        while (!o_up.q.empty() || !o_down.q.empty() || !f_up.q.empty() || !f_down.q.empty()) {
            while (!o_up.q.empty()) {
                auto m = std::move(o_up.q.front());
                o_up.q.pop_front();
                (void)ouch_ex->on_client_wire_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now);
            }
            while (!f_up.q.empty()) {
                auto m = std::move(f_up.q.front());
                f_up.q.pop_front();
                fix_ex->on_client_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now);
            }
            while (!o_down.q.empty()) {
                auto m = std::move(o_down.q.front());
                o_down.q.pop_front();
                oa.on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now,
                            [&](const protocol::ExecutionReport& r) { o_reps.push_back(rep_of(r)); });
            }
            while (!f_down.q.empty()) {
                auto m = std::move(f_down.q.front());
                f_down.q.pop_front();
                fa.on_bytes(reinterpret_cast<const uint8_t*>(m.data()), m.size(), now,
                            [&](const protocol::ExecutionReport& r) { f_reps.push_back(rep_of(r)); });
            }
        }
    };
    oa.logon(now);
    fa.logon(now);
    pump();
    LLTS_REQUIRE(oa.logged_in() && fa.logged_in());
    // identical background books
    sim::SyntheticFlowGenerator g1(sim::SyntheticFlowConfig{1, 100'000, 1, 77});
    sim::SyntheticFlowGenerator g2(sim::SyntheticFlowConfig{1, 100'000, 1, 77});
    uint64_t t1 = now, t2 = now;
    g1.seed_initial_book(*ouch_ex, t1);
    g2.seed_initial_book(fix_ex->engine(), t2);
    sim::FastPrng rng(3);
    std::vector<uint64_t> live;
    for (uint64_t i = 1; i <= 3000; ++i) {
        ++now;
        g1.step(*ouch_ex, now);
        g2.step(fix_ex->engine(), now);
        pump();
        const auto pick = rng.uniform(4);
        if (pick == 0 && !live.empty()) {
            const uint64_t c = live[rng.uniform(live.size())];
            (void)oa.send_cancel(c, 1, now);
            (void)fa.send_cancel(c, 1, now);
        } else if (pick == 1 && !live.empty()) {
            // RSK-10 native replace: OUCH 'U' and FIX 35=G must answer identically (REPLACED keyed
            // by the original with the successor in exec_id, or CANCEL_REJECTED on the original)
            protocol::OrderIntent in{};
            in.orig_client_order_id = live[rng.uniform(live.size())];
            in.client_order_id = 1'000'000 + i;
            in.price_ticks = 100'000 + static_cast<int64_t>(rng.uniform(9)) - 4;
            in.qty = 1 + static_cast<int64_t>(rng.uniform(20));
            in.instrument_id = 1;
            in.tif = static_cast<uint8_t>(protocol::TimeInForce::DAY);
            (void)oa.send_replace(in, now);
            (void)fa.send_replace(in, now);
            live.push_back(in.client_order_id);
        } else {
            protocol::OrderIntent in{};
            in.client_order_id = i;
            in.side = static_cast<uint8_t>(rng.uniform(2) == 0 ? protocol::Side::BUY : protocol::Side::SELL);
            in.price_ticks = 100'000 + static_cast<int64_t>(rng.uniform(9)) - 4;
            in.qty = 1 + static_cast<int64_t>(rng.uniform(20));
            in.instrument_id = 1;
            in.tif = static_cast<uint8_t>(rng.uniform(4) == 0 ? protocol::TimeInForce::IOC : protocol::TimeInForce::DAY);
            (void)oa.send_new(in, now);
            (void)fa.send_new(in, now);
            live.push_back(i);
        }
        pump();
    }
    std::printf("  reports: ouch=%zu fix=%zu (fix session app_sent=%llu)\n", o_reps.size(), f_reps.size(),
                static_cast<unsigned long long>(fa.session().stats().app_sent));
    LLTS_EXPECT_GT(o_reps.size(), 3000U);
    LLTS_REQUIRE(o_reps.size() == f_reps.size());
    std::size_t diff = 0;
    for (std::size_t i = 0; i < o_reps.size(); ++i) {
        diff += (o_reps[i] == f_reps[i]) ? 0U : 1U;
    }
    LLTS_EXPECT_EQ(diff, 0U);
    LLTS_EXPECT_EQ(fa.decode_errors(), 0ULL);
    std::size_t replaced = 0, refused = 0;
    for (const auto& r : o_reps) {
        replaced += r.et == static_cast<uint8_t>(protocol::ExecType::REPLACED) ? 1U : 0U;
        refused += r.et == static_cast<uint8_t>(protocol::ExecType::CANCEL_REJECTED) ? 1U : 0U;
    }
    std::printf("  replaces: REPLACED=%zu CANCEL_REJECTED=%zu (fix venue saw %llu 35=G)\n", replaced, refused,
                static_cast<unsigned long long>(fix_ex->replaces_received()));
    LLTS_EXPECT_GT(replaced, 50U);
    LLTS_EXPECT_GT(refused, 0U);
    LLTS_EXPECT_GT(fix_ex->replaces_received(), 100ULL);
}

namespace {
// A refusal as a FIX 4.4 venue sends it: 35=8 with OrdRejReason (103) or 35=9 with CxlRejReason (102).
// `code` empty: the tag is missing.
protocol::ExecutionReport refusal(bool of_change, const std::string& code) {
    FixWriter w;
    w.begin(of_change ? msg_type::OrderCancelReject : msg_type::ExecutionReport, "VENUE", "LLTS", 2, 1);
    w.add_u64(of_change ? tag::OrigClOrdID : tag::ClOrdID, 7);
    if (!of_change) {
        w.add_char(tag::ExecType, '8');
        w.add_u64(tag::Symbol, 1);
        w.add_u64(tag::LeavesQty, 0);
    }
    if (!code.empty()) {
        w.add_str(of_change ? 102U : 103U, code);
    }
    const std::string m(w.finish());
    FixMessageView v{};
    std::size_t used = 0;
    protocol::ExecutionReport r{};
    LLTS_EXPECT_TRUE(FixCodec::parse(m.data(), m.size(), v, used) == FixParseStatus::OK);
    LLTS_EXPECT_TRUE(exec::FixVenueAdapter(1).translate(v, 1, r));
    LLTS_EXPECT_EQ(r.client_order_id, 7ULL);
    LLTS_EXPECT_EQ(r.exec_type, static_cast<uint8_t>(of_change ? protocol::ExecType::CANCEL_REJECTED
                                                               : protocol::ExecType::REJECTED));
    return r;
}
protocol::RejectReason reason_of(const protocol::ExecutionReport& r) {
    return static_cast<protocol::RejectReason>(r.reject_reason);
}
}  // namespace

// The numbers of FIX are not the numbers of RejectReason: 6 is a duplicate order there and
// TRADING_LOCKED here, which makes the strategy host drop its queue. 7 refuses this order (it was also
// phoned in); DUPLICATE_ORDER here says that another one goes on.
LLTS_TEST(fix_reject_codes_have_their_own_meaning) {
    using R = protocol::RejectReason;
    const auto order = [](int code) {
        return code == 3 ? R::RISK_LIMIT : code == 5 ? R::UNKNOWN_ORDER : code == 6 ? R::DUPLICATE_ORDER
               : code == 13 ? R::INVALID_QTY : R::NO_ROUTE;
    };
    const auto change = [](int code) {
        return code == 0 || code == 1 ? R::UNKNOWN_ORDER : code == 6 ? R::DUPLICATE_ORDER : R::NO_ROUTE;
    };
    for (int code = -1; code <= 300; ++code) {
        LLTS_EXPECT_TRUE(reason_of(refusal(false, std::to_string(code))) == order(code));
        LLTS_EXPECT_TRUE(reason_of(refusal(true, std::to_string(code))) == change(code));
    }
    // missing, not a number, does not fit
    for (const char* code : {"", "x", "6x", "99999999999999999999999", "4294967302"}) {
        LLTS_EXPECT_TRUE(reason_of(refusal(false, code)) == R::NO_ROUTE);
        LLTS_EXPECT_TRUE(reason_of(refusal(true, code)) == R::NO_ROUTE);
    }
}

// OUCH carries one byte of RejectReason. A venue cannot say what only this system decides, and an
// unknown value means no more than "refused".
LLTS_TEST(ouch_reject_codes_only_say_what_a_venue_can_know) {
    using R = protocol::RejectReason;
    const exec::OuchVenueAdapter ad(0);
    for (unsigned code = 0; code < 256; ++code) {
        for (const auto what : {exec::OuchInboundType::ENTER_ORDER, exec::OuchInboundType::REPLACE_ORDER}) {
            exec::OuchOutboundDecoded d{};
            d.type = exec::OuchOutboundType::REJECTED;
            d.rejected.client_order_id = 7;
            d.rejected.reason = static_cast<R>(code);
            d.rejected.orig_msg_type = static_cast<uint8_t>(what);
            protocol::ExecutionReport r{};
            LLTS_REQUIRE(ad.translate(d, 1, r));
            const auto in = static_cast<R>(code);
            const bool venue = in == R::RISK_LIMIT || in == R::INVALID_PRICE || in == R::INVALID_QTY ||
                               in == R::UNKNOWN_ORDER || in == R::DUPLICATE_ORDER || in == R::SELF_TRADE ||
                               in == R::THROTTLED;
            LLTS_EXPECT_TRUE(reason_of(r) == (venue ? in : R::NO_ROUTE));
        }
    }
}

// The simulated FIX venue speaks the standard too, in both messages.
LLTS_TEST(fix_venue_sends_standard_reject_codes) {
    auto venue = std::make_unique<sim::FixVenueSimulator>(1);
    Wire up, down;
    exec::FixVenueAdapter ad(1);
    venue->set_transport(&down, &Wire::send);
    ad.set_transport(&up, &Wire::send);
    std::vector<protocol::ExecutionReport> got;
    std::string wire;
    const auto pump = [&] {
        wire.clear();
        got.clear();
        while (!up.q.empty() || !down.q.empty()) {
            auto& q = up.q.empty() ? down.q : up.q;
            const bool to_venue = &q == &up.q;
            const std::string m = std::move(q.front());
            q.pop_front();
            const auto* p = reinterpret_cast<const uint8_t*>(m.data());
            if (to_venue) {
                venue->on_client_bytes(p, m.size(), 5);
            } else {
                wire += m;
                ad.on_bytes(p, m.size(), 5, [&](const protocol::ExecutionReport& r) { got.push_back(r); });
            }
        }
    };
    const auto says = [&](const char* field) { return wire.find(std::string("\x01") + field + "\x01") != std::string::npos; };
    ad.logon(1);
    pump();
    LLTS_REQUIRE(ad.logged_in());
    protocol::OrderIntent in{};
    in.client_order_id = 1;
    in.side = static_cast<uint8_t>(protocol::Side::BUY);
    in.price_ticks = 100'000;
    in.qty = 10;
    in.instrument_id = 1;
    (void)ad.send_new(in, 5);
    pump();
    LLTS_REQUIRE(got.size() == 1U && got[0].exec_type == static_cast<uint8_t>(protocol::ExecType::NEW_ACK));

    (void)ad.send_new(in, 5);  // the same id again
    pump();
    LLTS_REQUIRE(got.size() == 1U);
    LLTS_EXPECT_TRUE(says("103=6"));
    LLTS_EXPECT_TRUE(reason_of(got[0]) == protocol::RejectReason::DUPLICATE_ORDER);

    in.client_order_id = 2;
    in.price_ticks = 0;  // refused for its price: there is no code for that
    (void)ad.send_new(in, 5);
    pump();
    LLTS_REQUIRE(got.size() == 1U);
    LLTS_EXPECT_TRUE(says("103=99"));
    LLTS_EXPECT_TRUE(reason_of(got[0]) == protocol::RejectReason::NO_ROUTE);

    (void)ad.send_cancel(99, 1, 5);  // never sent
    pump();
    LLTS_REQUIRE(got.size() == 1U);
    LLTS_EXPECT_TRUE(says("35=9") && says("102=1") && says("434=1"));
    LLTS_EXPECT_TRUE(reason_of(got[0]) == protocol::RejectReason::UNKNOWN_ORDER);

    in.orig_client_order_id = 99;
    in.client_order_id = 3;
    in.price_ticks = 100'000;
    (void)ad.send_replace(in, 5);
    pump();
    LLTS_REQUIRE(got.size() == 1U);
    LLTS_EXPECT_TRUE(says("35=9") && says("102=1") && says("434=2"));
    LLTS_EXPECT_TRUE(reason_of(got[0]) == protocol::RejectReason::UNKNOWN_ORDER);

    in.orig_client_order_id = 1;
    in.client_order_id = 4;
    in.price_ticks = 0;
    (void)ad.send_replace(in, 5);
    pump();
    LLTS_REQUIRE(got.size() == 1U);
    LLTS_EXPECT_TRUE(says("35=9") && says("102=99"));
    LLTS_EXPECT_TRUE(reason_of(got[0]) == protocol::RejectReason::NO_ROUTE);

    in.client_order_id = 1;  // an id in use
    in.price_ticks = 100'000;
    (void)ad.send_replace(in, 5);
    pump();
    LLTS_REQUIRE(got.size() == 1U);
    LLTS_EXPECT_TRUE(says("35=9") && says("102=6"));
    LLTS_EXPECT_TRUE(reason_of(got[0]) == protocol::RejectReason::DUPLICATE_ORDER);
    LLTS_EXPECT_EQ(ad.decode_errors(), 0ULL);
}

LLTS_TEST_MAIN()
