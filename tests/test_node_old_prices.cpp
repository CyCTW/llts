// After a pause nothing is opened on market data from before it, whoever was paused: the whole node, md-gw,
// the core or the strategies. What waited in the rings is old, though it looks new to whoever reads it.
//
// The venue stays stopped for 300 ms after everybody else has gone on. The capture tells what the core did
// meanwhile. No NEW or REPLACE may
//   - be sent before the core has read a book from after the pause. If md-gw was paused, that is one from after the
//     venue went on: until then md-gw has nothing but what waited for it, whatever time it puts on it. (Not if
//     only the strategies were paused: the core went on, and may get an order a moment before it reads the
//     same new book itself.)
//   - go back to market data or a timer from before the end of the pause, whenever it is sent.
// After that the node trades again by itself.
//
// LLTS_PAUSE_ROUNDS: how often each pause (default 1).

#include "tests/test_framework.hpp"

#include <signal.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "llts/persistence/node_replay.hpp"
#include "llts/supervisor/node_order_ids.hpp"
#include "tests/node_session_harness.hpp"

using namespace llts;
using capture::Kind;
using test::has;
using test::Node;
using test::wait_for;

namespace {

constexpr uint64_t kMs = 1'000'000ULL;
constexpr uint64_t kQuietMs = 300;
constexpr uint64_t kPassMs = 50;  // md-gw stamps an answer of the venue with the time its pass began

void sleep_ms(uint64_t ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

unsigned rounds() {
    const char* e = std::getenv("LLTS_PAUSE_ROUNDS");
    return e != nullptr ? static_cast<unsigned>(std::strtoul(e, nullptr, 10)) : 1U;
}

struct Window {
    unsigned pause_ms;
    uint64_t from;      // nothing may be opened from here ...
    uint64_t received;  // ... until the core has read a book md-gw received after this. Nor on anything older than `from`
    bool hw{false};     // nor may the device fire
    bool core_first{true};
    uint64_t opened{0}, fired{0}, open_again{0};
    bool over{false};
};

void signal_all(const std::vector<pid_t>& pids, int sig) {
    for (const pid_t p : pids) {
        if (p > 0) {
            (void)::kill(p, sig);
        }
    }
}
pid_t pid_of(const Node& n, std::size_t slot) { return n.nc->procs[slot].pid.load(); }

// What the core did in each window, from its journal. Also: a core that has just taken over opens nothing
// before it has read the market itself.
void expect_nothing_opened(const Node& n, const char* who, std::vector<Window>& windows) {
    std::size_t w = 0;
    uint64_t too_early = 0, cores = 0, last_read = 0;
    bool read = true;
    (void)capture::Journal::scan_directory(
        n.run_dir + "/capture-1/journal", [&](uint64_t, uint64_t ts, Kind k, const uint8_t* p, uint16_t len) {
            while (w + 1 < windows.size() && ts >= windows[w + 1].from) {
                ++w;
            }
            Window& x = windows[w];
            const bool in = ts >= x.from;
            if (k == Kind::CORE_START) {
                read = false;
                ++cores;
            } else if (k == Kind::MARKET_READ && len >= sizeof(capture::Read)) {
                capture::Read r{};
                std::memcpy(&r, p, sizeof(r));
                read = true;
                last_read = r.receive_ns;
                x.over = x.over || (in && r.receive_ns > x.received);
            } else if (k == Kind::ORDER_INTENT_WAL && len >= sizeof(protocol::OrderIntent)) {
                protocol::OrderIntent o{};
                std::memcpy(&o, p, sizeof(o));
                if (o.action != static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
                    too_early += read ? 0U : 1U;
                    const bool old = o.header.ts_ns < x.from;
                    if (in && (old || (x.core_first && !x.over))) {
                        ++x.opened;
                        const auto ms_after = [&](uint64_t t) { return (static_cast<double>(t) - static_cast<double>(x.from)) / 1e6; };
                        std::printf("  %s, pause of %u ms: %s sent %.3f ms after its end, decided on %.3f ms, the core had read %.3f ms\n",
                                    who, x.pause_ms, o.action == static_cast<uint8_t>(protocol::OrderAction::NEW) ? "NEW" : "REPLACE",
                                    ms_after(ts), ms_after(o.header.ts_ns), ms_after(last_read));
                    }
                    if (x.over && !old && x.open_again == 0) {
                        x.open_again = ts;
                    }
                }
            } else if (k == Kind::HW_AUDIT && len >= sizeof(protocol::HwAuditEvent)) {
                protocol::HwAuditEvent e{};
                std::memcpy(&e, p, sizeof(e));
                x.fired += in && x.hw && !x.over && e.audit_code == static_cast<uint8_t>(protocol::HwAuditCode::RULE_FIRED) ? 1U : 0U;
            }
        });
    LLTS_EXPECT_EQ(too_early, 0ULL);
    for (const unsigned ms : {300U, 1'000U, 3'000U, 7'000U}) {
        unsigned runs = 0, with = 0;
        uint64_t orders = 0, fired = 0;
        double again_ms = 0;
        for (const Window& x : windows) {
            if (x.pause_ms == ms) {
                ++runs;
                with += x.opened + x.fired != 0 ? 1U : 0U;
                orders += x.opened;
                fired += x.fired;
                LLTS_EXPECT_TRUE(x.over);
                LLTS_EXPECT_GT(x.open_again, uint64_t{0});
                again_ms = std::max(again_ms, x.open_again > x.received ? static_cast<double>(x.open_again - x.received) / 1e6 : 0.0);
            }
        }
        if (runs != 0) {
            std::printf("  %-10s paused %u ms, %u times: opened on old prices in %u (%llu orders, %llu by the device); "
                        "orders again after %.0f ms at most\n",
                        who, ms, runs, with, static_cast<unsigned long long>(orders), static_cast<unsigned long long>(fired), again_ms);
        }
        LLTS_EXPECT_EQ(orders, 0ULL);
        LLTS_EXPECT_EQ(fired, 0ULL);
    }
    std::printf("  %-10s cores started: %llu\n", who, static_cast<unsigned long long>(cores));
    std::fflush(stdout);
}

// Nothing decided long ago left a gateway either, also not by a process that was stopped while it sent.
void expect_no_old_order_sent(const Node& n) {
    for (const auto& age : n.nc->gw_sent_age_max_ns) {
        LLTS_EXPECT_LE(age.load(), n.nc->gw_max_order_age_ns);
    }
}

// LLTS_PAUSE_LIMIT_MS=0 turns the rule off: then the tests must fail.
std::vector<std::string> with(std::vector<std::string> more) {
    more.insert(more.end(), {"--strategy-leash-ms", "20000"});
    if (const char* e = std::getenv("LLTS_PAUSE_LIMIT_MS"); e != nullptr) {
        more.insert(more.end(), {"--pause-limit-ms", e});
    }
    return more;
}

}  // namespace

// Also the hardware rule: every ask fires it.
LLTS_TEST(whole_node_paused) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with({"--hw-rule", "buy:le:150000:10:2"})));
    LLTS_REQUIRE(n.trades());
    std::vector<Window> windows;
    for (unsigned round = 0; round < rounds(); ++round) {
        for (const unsigned ms : {300U, 1'000U, 3'000U, 7'000U}) {
            LLTS_REQUIRE(n.trades());
            const pid_t sim = pid_of(n, sup::kSlotExchangeSim), core = n.nc->ha_primary_pid.load();
            // Every other time in this order: market data is left on the lines, and the core has journaled
            // all the device did before it stopped.
            const bool ordered = round % 2 == 0;
            const std::vector<pid_t> first{pid_of(n, sup::kSlotHwSim), pid_of(n, sup::kSlotMdGw)};
            std::vector<pid_t> all{n.sup};
            for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                if (pid_of(n, s) != sim) {
                    all.push_back(pid_of(n, s));
                }
            }
            if (ordered) {
                signal_all(first, SIGSTOP);
                sleep_ms(3);
                (void)::kill(sim, SIGSTOP);
                sleep_ms(3);
                (void)::kill(core, SIGSTOP);
            }
            (void)::kill(sim, SIGSTOP);
            signal_all(all, SIGSTOP);
            sleep_ms(ms);
            const uint64_t from = sup::xproc_now_ns();
            signal_all(all, SIGCONT);
            sleep_ms(kQuietMs);
            const std::string status = round == 0 ? n.status() : std::string{};
            const uint32_t stopped = n.nc->hw_stop.load();
            windows.push_back({ms, from, sup::xproc_now_ns() - kPassMs * kMs, ordered});
            (void)::kill(sim, SIGCONT);
            LLTS_EXPECT_TRUE((stopped & sup::kHwStopMarketData) != 0);
            if (round == 0) {
                LLTS_EXPECT_TRUE(has(status, "new orders wait for new market data: the core was paused"));
                LLTS_EXPECT_TRUE(has(status, "md-gw was paused, waiting for a snapshot from after it"));
                LLTS_EXPECT_TRUE(has(status, "md-gw 0 stood still"));
            }
            LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->hw_stop.load() == 0; }));
        }
    }
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.nc->ha_takeovers.load(), 0ULL);
    n.finish();
    expect_nothing_opened(n, "whole node", windows);
    expect_no_old_order_sent(n);
}

namespace {

// Only `slots` are paused. The venue is stopped shortly before they go on: until then the others get new data.
void only(const char* who, const std::vector<std::size_t>& slots, const std::vector<unsigned>& pauses,
          const std::vector<std::string>& options) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with(options)));
    LLTS_REQUIRE(n.trades());
    std::vector<Window> windows;
    for (unsigned round = 0; round < rounds(); ++round) {
        for (const unsigned ms : pauses) {
            LLTS_REQUIRE(n.trades());
            const pid_t sim = pid_of(n, sup::kSlotExchangeSim);
            std::vector<pid_t> paused;
            for (const std::size_t s : slots) {
                paused.push_back(pid_of(n, s));
            }
            const bool md_gw = slots.front() == sup::kSlotMdGw;
            uint64_t t0 = sup::xproc_now_ns();
            signal_all(paused, SIGSTOP);
            // It has to stand still with a valid book, not while it repairs a gap.
            for (sleep_ms(2); md_gw && n.nc->md_synced.load() == 0; sleep_ms(2)) {
                signal_all(paused, SIGCONT);
                LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->md_synced.load() != 0; }));
                t0 = sup::xproc_now_ns();
                signal_all(paused, SIGSTOP);
            }
            if (md_gw && ms > 2'000) {
                // The supervisor replaces it after 2 s. Until the new one has a book, nothing is opened.
                sleep_ms(ms);
                signal_all(paused, SIGCONT);
                const uint64_t from = t0 + n.nc->pause_limit_ns + 50 * kMs;
                windows.push_back({ms, from, from});
                continue;
            }
            sleep_ms(ms - 20);
            // md_synced is written only when it changes: a pause of md-gw leaves it at 1. The core must not go by it.
            LLTS_EXPECT_TRUE(!md_gw || n.nc->md_synced.load() == 1U);
            if (md_gw && ms >= 1'000) {
                LLTS_EXPECT_EQ(n.nc->md_wait.load(), static_cast<uint32_t>(sup::MdWait::MD_GW_SILENT));
            }
            (void)::kill(sim, SIGSTOP);
            sleep_ms(20);
            const uint64_t from = sup::xproc_now_ns();
            signal_all(paused, SIGCONT);
            sleep_ms(kQuietMs);
            // (md-gw goes on if it is another one that was paused, and may still have data to read)
            windows.push_back({ms, from, md_gw ? sup::xproc_now_ns() - kPassMs * kMs : from, false,
                               slots.front() != sup::kSlotStrategy0});
            (void)::kill(sim, SIGCONT);
        }
    }
    LLTS_REQUIRE(n.trades());
    uint64_t pauses_seen = 0;
    for (const std::size_t s : slots) {
        pauses_seen += n.nc->procs[s].pauses.load();
    }
    LLTS_EXPECT_GE(pauses_seen, uint64_t{rounds()});
    n.finish();
    expect_nothing_opened(n, who, windows);
    expect_no_old_order_sent(n);
}

}  // namespace

LLTS_TEST(only_md_gw_paused) { only("md-gw", {sup::kSlotMdGw}, {300, 1'000, 3'000, 7'000}, {}); }
// Both cores, so nobody takes over.
LLTS_TEST(only_the_core_paused) { only("core", {sup::kSlotCore, sup::kSlotCoreStandby}, {300, 1'000}, {}); }
// One of each kind of loop. (The demo sends new orders all the time, which is what trades() waits for; the
// other one mostly replaces.)
LLTS_TEST(only_the_strategies_paused) {
    only("strategies", {sup::kSlotStrategy0, sup::kSlotStrategy0 + 1}, {300, 1'000, 3'000, 7'000},
         {"--strategy", "0=queued_touch_mm"});
}

// The primary alone, for longer than the standby waits: the new core starts without a price it could trust.
LLTS_TEST(the_core_that_takes_over_waits_for_the_market) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with({})));
    LLTS_REQUIRE(n.trades());
    for (unsigned round = 0; round < rounds(); ++round) {
        for (const unsigned ms : {1'000U, 3'000U}) {
            LLTS_REQUIRE(wait_for(60'000, [&] {
                const std::size_t s = n.nc->ha_primary_slot.load() == sup::kSlotCore ? sup::kSlotCoreStandby : sup::kSlotCore;
                return n.nc->procs[s].state.load() == static_cast<uint32_t>(sup::ProcState::READY) && n.nc->ha_standby_warm.load() == 1;
            }));
            const uint64_t takeovers = n.nc->ha_takeovers.load();
            const pid_t old = n.nc->ha_primary_pid.load();
            LLTS_REQUIRE(old > 0 && ::kill(old, SIGSTOP) == 0);
            sleep_ms(ms);
            (void)::kill(old, SIGCONT);
            LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->ha_takeovers.load() == takeovers + 1; }));
            LLTS_REQUIRE(n.trades());
        }
    }
    n.finish();
    std::vector<Window> none{{0, ~0ULL, 0}};
    expect_nothing_opened(n, "takeover", none);
    expect_no_old_order_sent(n);
}

// Together with what an operator does (ctl accept-diff, ctl reset-seq): the node is paused meanwhile, and that the
// trading may go on again is no reason to go on with the old prices.
namespace {

// The whole node, 1 s if not told otherwise, while the venue is stopped; `meanwhile` runs before the venue goes on.
template <typename F>
void pause_node(const Node& n, std::vector<Window>& windows, F meanwhile, unsigned pause_ms = 1'000) {
    const pid_t sim = pid_of(n, sup::kSlotExchangeSim);
    std::vector<pid_t> all{n.sup};
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        if (pid_of(n, s) != sim) {
            all.push_back(pid_of(n, s));
        }
    }
    (void)::kill(sim, SIGSTOP);
    signal_all(all, SIGSTOP);
    sleep_ms(pause_ms);
    const uint64_t from = sup::xproc_now_ns();
    signal_all(all, SIGCONT);
    meanwhile();
    sleep_ms(kQuietMs);
    windows.push_back({pause_ms, from, sup::xproc_now_ns() - kPassMs * kMs});
    (void)::kill(sim, SIGCONT);
}

sup::PositionState position(const Node& n, unsigned v) {
    return static_cast<sup::PositionState>(n.nc->position_report[v][0].state.load());
}
bool open_difference(const Node& n) {
    return position(n, test::kOuch) == sup::PositionState::OPEN || position(n, test::kFix) == sup::PositionState::OPEN;
}
void accept_differences(const Node& n) {
    for (const unsigned v : {test::kOuch, test::kFix}) {
        if (position(n, v) == sup::PositionState::OPEN) {
            (void)n.command(std::string("accept-diff ") + (v == test::kOuch ? "OUCH " : "FIX ") +
                            std::to_string(n.nc->position_report[v][0].diff.load()));
        }
    }
}

}  // namespace

// The node is in CANCEL_ONLY only because of a position difference. Paused, and then the operator accepts it before
// there is any new market data: that ends CANCEL_ONLY, not the wait for the market.
LLTS_TEST(difference_accepted_right_after_a_pause) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with({})));
    std::vector<Window> windows;
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->venue_net_fill[0].load() != 0 && n.nc->venue_net_fill[1].load() != 0; }));
    LLTS_REQUIRE(n.restart_venue(sup::SimFixRestart::RESET));
    LLTS_REQUIRE(wait_for(30'000, [&] { return open_difference(n); }));
    const uint64_t locks = n.nc->journal_lock_events.load(), recovered = n.nc->journal_recoveries.load();
    const pid_t journald = pid_of(n, sup::kSlotJournald);
    LLTS_REQUIRE(::kill(journald, SIGSTOP) == 0);
    const bool locked = wait_for(20'000, [&] { return n.nc->journal_lock_events.load() > locks; });
    (void)::kill(journald, SIGCONT);
    LLTS_REQUIRE(locked);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->recovery_wait.load() == sup::kWaitDiff; }));

    pause_node(n, windows, [&] {
        sleep_ms(250);  // a difference counts once it was the same for 200 ms
        accept_differences(n);
        LLTS_EXPECT_EQ(n.nc->journal_recoveries.load(), recovered);
    });
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] {
        accept_differences(n);  // the venue may have been stopped while it booked a fill: then it could not be compared
        return n.nc->journal_recoveries.load() > recovered;
    }));
    LLTS_REQUIRE(n.trades());

    // What was accepted holds over a pause.
    const auto accepted = [&] {
        return position(n, test::kOuch) == sup::PositionState::ACCEPTED || position(n, test::kFix) == sup::PositionState::ACCEPTED;
    };
    LLTS_EXPECT_TRUE(wait_for(5'000, accepted));
    pause_node(n, windows, [] {});
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(wait_for(5'000, accepted));
    LLTS_EXPECT_FALSE(open_difference(n));
    LLTS_EXPECT_EQ(n.nc->ha_takeovers.load(), 0ULL);
    n.finish();
    expect_nothing_opened(n, "accept", windows);
    expect_no_old_order_sent(n);
}

// FIX waits for an operator, who has asked for the reset when the node is paused. The venue answers afterwards; that
// this is more than the 5 s it has for its answer is not its fault.
void sequence_reset_during_a_pause(unsigned pause_ms) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with({})));
    std::vector<Window> windows;
    auto& fix = n.nc->gw_session[test::kFix];
    LLTS_REQUIRE(n.trades() && n.kill_venue(sup::SimFixRestart::LOST));
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return fix.down_reason.load() == static_cast<uint32_t>(exec::SessionDown::SEQ_TOO_LOW);
    }));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->md_wait.load() == 0 && n.nc->md_synced.load() != 0; }));
    const uint64_t finished = fix.reset.finished.load();
    const pid_t sim = pid_of(n, sup::kSlotExchangeSim);
    LLTS_REQUIRE(::kill(sim, SIGSTOP) == 0);
    fix.reset.asked_ns.store(sup::xproc_now_ns());  // as ctl does; that would wait here for the answer
    fix.reset.request.fetch_add(1);
    LLTS_EXPECT_TRUE(wait_for(1'000, [&] {
        return fix.reset.outcome.load() == static_cast<uint32_t>(sup::SeqResetResult::SENT);
    }));
    pause_node(n, windows, [] {}, pause_ms);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return fix.reset.finished.load() > finished; }));
    LLTS_EXPECT_EQ(fix.reset.outcome.load(), static_cast<uint32_t>(sup::SeqResetResult::DONE));
    // If the core runs before journald after the pause, it sees no heartbeat and goes to CANCEL_ONLY. The venue has
    // lost its trades, so that ends only when an operator accepts the difference.
    LLTS_REQUIRE(wait_for(60'000, [&] {
        if ((n.nc->recovery_wait.load() & sup::kWaitDiff) != 0) {
            accept_differences(n);
        }
        return n.nc->journal_cancel_only.load() == 0;
    }));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.nc->ha_takeovers.load(), 0ULL);
    n.finish();
    expect_nothing_opened(n, "reset", windows);
    expect_no_old_order_sent(n);
}
LLTS_TEST(sequence_reset_during_a_short_pause) { sequence_reset_during_a_pause(1'000); }
LLTS_TEST(sequence_reset_during_a_long_pause) { sequence_reset_during_a_pause(7'000); }

// ---- a time that is still to come ----------------------------------------------------------------------
namespace {

constexpr uint64_t kHour = 3'600'000 * kMs;

template <typename Ring>
bool attach(Ring& r, const Node& n, const char* what, int index = -1) {
    sup::ShmNames names{};
    names.set(static_cast<uint32_t>(std::strtoul(n.tag.c_str(), nullptr, 16)));
    char name[32];
    if (index < 0) {
        names.make(name, sizeof(name), what);
    } else {
        names.make_idx(name, sizeof(name), what, static_cast<unsigned>(index));
    }
    return r.attach(name) == ipc::AttachStatus::OK;
}

}  // namespace

// A strategy writes the time of its orders itself. One from the future is no newer than one without a time.
LLTS_TEST(order_with_a_time_ahead_is_not_sent) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with({})));
    LLTS_REQUIRE(n.trades());
    ipc::ShmSpscRing intents;
    LLTS_REQUIRE(attach(intents, n, sup::kShmIntent, 0));
    const std::size_t slot = sup::kSlotStrategy0;
    LLTS_REQUIRE(::kill(pid_of(n, slot), SIGSTOP) == 0);  // this test writes to its ring now
    sleep_ms(5);
    const uint64_t taken = n.nc->core_strategy_accepted[0].load();
    LLTS_REQUIRE(intents.producer_bind(static_cast<int32_t>(::getpid())));
    // (not the numbers of the process started after this one)
    auto ids = sup::strategy_order_ids(n.nc->boot_epoch, n.nc->procs[slot].generation.load() + 50U, 0);
    const auto send = [&](uint64_t ahead_ns) {
        protocol::OrderIntent o{};
        o.header.ts_ns = sup::xproc_now_ns() + ahead_ns;
        o.header.type = static_cast<uint16_t>(protocol::EventType::ORDER_INTENT);
        o.header.schema_ver = protocol::kSchemaVersion;
        o.header.slot_count = protocol::OrderIntent::kSlotCount;
        o.client_order_id = ids.next();
        o.price_ticks = 99'950;  // rests
        o.qty = 1;
        o.instrument_id = sup::kInstrument;
        o.side = static_cast<uint8_t>(protocol::Side::BUY);
        o.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
        o.tif = static_cast<uint8_t>(protocol::TimeInForce::DAY);
        o.strategy_id = 0;
        LLTS_EXPECT_TRUE(intents.try_push(o));
        return o.client_order_id;
    };
    const uint64_t good = send(0);
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->core_strategy_accepted[0].load() > taken; }));
    const uint64_t old0 = n.nc->old_intents.load();
    const uint64_t ahead = send(kHour);
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->old_intents.load() > old0; }));
    LLTS_REQUIRE(::kill(pid_of(n, slot), SIGKILL) == 0);
    LLTS_REQUIRE(n.trades());
    n.finish();
    bool good_sent = false, ahead_sent = false;
    (void)capture::Journal::scan_directory(
        n.run_dir + "/capture-1/journal", [&](uint64_t, uint64_t, Kind k, const uint8_t* p, uint16_t len) {
            if (k == Kind::ORDER_INTENT_WAL && len >= sizeof(protocol::OrderIntent)) {
                protocol::OrderIntent o{};
                std::memcpy(&o, p, sizeof(o));
                good_sent = good_sent || o.client_order_id == good;
                ahead_sent = ahead_sent || o.client_order_id == ahead;
            }
        });
    LLTS_EXPECT_TRUE(good_sent);
    LLTS_EXPECT_FALSE(ahead_sent);
}

// If the counter went back, what md-gw wrote before that is ahead of it. The core was paused and waits for a newer
// book: that is none.
LLTS_TEST(market_data_with_a_time_ahead_does_not_end_the_wait) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U, with({})));
    LLTS_REQUIRE(n.trades());
    ipc::ShmSpmcRing market;
    LLTS_REQUIRE(attach(market, n, sup::kShmMarket));
    const std::vector<pid_t> cores{pid_of(n, sup::kSlotCore), pid_of(n, sup::kSlotCoreStandby)};
    const pid_t md_gw = pid_of(n, sup::kSlotMdGw);
    // Not the supervisor either, or it would replace md-gw.
    LLTS_REQUIRE(::kill(n.sup, SIGSTOP) == 0 && ::kill(md_gw, SIGSTOP) == 0);
    signal_all(cores, SIGSTOP);
    sleep_ms(300);
    LLTS_REQUIRE(market.producer_bind(static_cast<int32_t>(::getpid())));
    protocol::MarketBook5Snapshot book{};
    book.header.ts_ns = sup::xproc_now_ns() + kHour;
    book.header.type = static_cast<uint16_t>(protocol::EventType::MARKET_BOOK5_SNAPSHOT);
    book.header.flags = protocol::FLAG_END_OF_PACKET;
    book.header.schema_ver = protocol::kSchemaVersion;
    book.header.slot_count = protocol::MarketBook5Snapshot::kSlotCount;
    book.instrument_id = sup::kInstrument;
    book.bid_levels = book.ask_levels = 1;
    book.bids[0].price_ticks = 99'999;
    book.asks[0].price_ticks = 100'001;
    book.bids[0].qty = book.asks[0].qty = 10;
    (void)market.publish(book);
    const uint64_t from = sup::xproc_now_ns();
    signal_all(cores, SIGCONT);
    LLTS_EXPECT_TRUE(wait_for(2'000, [&] { return n.nc->md_wait.load() == static_cast<uint32_t>(sup::MdWait::CORE_PAUSED); }));
    sleep_ms(100);
    (void)::kill(md_gw, SIGKILL);
    (void)::kill(n.sup, SIGCONT);
    LLTS_REQUIRE(n.trades());
    n.finish();
    unsigned read = 0;
    (void)capture::Journal::scan_directory(
        n.run_dir + "/capture-1/journal", [&](uint64_t, uint64_t ts, Kind k, const uint8_t* p, uint16_t len) {
            if (k == Kind::MARKET_READ && len >= sizeof(capture::Read) && ts >= from) {
                capture::Read r{};
                std::memcpy(&r, p, sizeof(r));
                read += r.receive_ns > ts + kHour / 2 ? 1U : 0U;
            }
        });
    LLTS_EXPECT_EQ(read, 0U);
}

LLTS_TEST_MAIN()
