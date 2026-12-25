// ctl reset-seq: an operator starts the sequence numbers of the FIX session over while the node runs. It never
// happens by itself, not on a session that works, and nothing new is sent before the reconciliation. If the venue
// does not confirm the reset, the session stays down and says why.

#include "tests/node_session_harness.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <thread>

using namespace llts;
using namespace llts::test;
using sup::SeqResetResult;
using sup::SimFixRestart;

namespace {

constexpr int kDone = 0, kUsage = 1, kRefused = 4;

bool reason_is(const Node& n, exec::SessionDown why) {
    return n.nc->gw_session[kFix].down_reason.load() == static_cast<uint32_t>(why);
}
bool outcome_is(const Node& n, SeqResetResult r) {
    return n.nc->gw_session[kFix].reset.outcome.load() == static_cast<uint32_t>(r);
}

// The venue comes back with FIX numbers from 1 and does not say so.
bool lose_numbers(Node& n) {
    return n.trades() && n.kill_venue(SimFixRestart::LOST) &&
           wait_for(20'000, [&] { return reason_is(n, exec::SessionDown::SEQ_TOO_LOW); });
}

int reset(Node& n, std::string* text = nullptr, const char* more = "") {
    int code = -1;
    const std::string s = n.output(std::string("reset-seq FIX --operator 7 ") + more, &code);
    if (text != nullptr) {
        *text = s;
    }
    return code;
}

// A request as ctl writes it, age_ns ago; what the gateway decides.
SeqResetResult ask(Node& n, uint64_t age_ns) {
    sup::SeqReset& r = n.nc->gw_session[kFix].reset;
    int32_t nobody = 0;  // the mailbox: another ctl may still have to read its answer
    if (!wait_for(5'000, [&] { return n.nc->cli_owner.compare_exchange_strong(nobody = 0, static_cast<int32_t>(::getpid())); })) {
        return SeqResetResult::NONE;
    }
    const uint64_t id = r.request.load() + 1;
    r.asked_ns.store(sup::xproc_now_ns() - age_ns);
    r.force.store(1);
    r.request.store(id);
    const bool taken = wait_for(5'000, [&] { return r.taken.load() == id; });
    const auto result = static_cast<SeqResetResult>(r.result.load());
    n.nc->cli_owner.store(0);
    return taken ? result : SeqResetResult::NONE;
}

// Down with this reason, no login by itself, and OUCH goes on.
void expect_down(Node& n, exec::SessionDown why) {
    LLTS_EXPECT_TRUE(wait_for(2'000, [&] { return reason_is(n, why); }));
    const uint64_t logons = n.nc->gw_session[kFix].logons.load();
    const uint32_t restarts = n.nc->procs[sup::kSlotOrdGw1].restarts.load();
    std::this_thread::sleep_for(std::chrono::seconds(3));
    LLTS_EXPECT_FALSE(n.up(kFix));
    LLTS_EXPECT_TRUE(reason_is(n, why));
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].logons.load(), logons);
    LLTS_EXPECT_EQ(n.nc->procs[sup::kSlotOrdGw1].restarts.load(), restarts);
    LLTS_EXPECT_EQ(n.nc->venue_acks[kFix].load(), 0ULL);  // (counted by the new venue process)
    LLTS_EXPECT_TRUE(has(n.status(), exec::session_down_text(why)));
    // Orders on FIX with an unknown result still count as resting. Once the price has moved through one of them, new
    // orders on the other side are refused as self-trades, on OUCH too: that also shows that the core goes on.
    const auto& stp = n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreStpRejects];
    const uint64_t acks = n.nc->venue_acks[kOuch].load(), refused = stp.load();
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] { return n.nc->venue_acks[kOuch].load() > acks + 5 || stp.load() > refused + 200; }));
    LLTS_EXPECT_TRUE(n.up(kOuch));
    if (n.nc->venue_acks[kOuch].load() <= acks + 5) {
        std::printf("  OUCH: %llu orders refused as self-trades\n", static_cast<unsigned long long>(stp.load() - refused));
    }
}

}  // namespace

LLTS_TEST(operator_resets_the_numbers_and_fix_trades_again_without_a_restart) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U));
    LLTS_REQUIRE(lose_numbers(n));
    expect_down(n, exec::SessionDown::SEQ_TOO_LOW);
    const uint64_t logons = n.nc->gw_session[kFix].logons.load();
    const uint32_t generation = n.nc->procs[sup::kSlotOrdGw1].generation.load();

    // A request nobody waits for any more (the gateway was down when it came) is not carried out.
    LLTS_EXPECT_TRUE(ask(n, 3'000'000'000ULL) == SeqResetResult::EXPIRED);

    // Wrong target or arguments: a message, and nothing is sent.
    int code = -1;
    LLTS_EXPECT_TRUE(has(n.output("reset-seq OUCH", &code), "OUCH has no sequence numbers"));
    LLTS_EXPECT_EQ(code, kUsage);
    for (const char* bad : {"reset-seq", "reset-seq fix2", "reset-seq --force"}) {
        LLTS_EXPECT_TRUE(has(n.output(bad, &code), "reset-seq needs the session: FIX"));
        LLTS_EXPECT_EQ(code, kUsage);
    }
    LLTS_EXPECT_TRUE(has(n.output("reset-seq FIX --strategy 1", &code), "takes no --strategy"));
    LLTS_EXPECT_EQ(code, kUsage);
    (void)n.output("reset-seq FIX --forse", &code);
    LLTS_EXPECT_EQ(code, kUsage);
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].logons.load(), logons);

    std::string text;
    LLTS_EXPECT_EQ(reset(n, &text), kDone);
    LLTS_EXPECT_TRUE(has(text, "will NOT be sent again after a reset"));
    LLTS_EXPECT_TRUE(has(text, "It does NOT restore: fills that neither the gateway nor the drop copy has delivered"));
    LLTS_EXPECT_TRUE(has(text, "session FIX sequence reset by operator 7 at 20"));
    LLTS_EXPECT_TRUE(has(text, ": done; next numbers out="));
    LLTS_REQUIRE(n.trades());
    const sup::SeqReset& r = n.nc->gw_session[kFix].reset;
    LLTS_EXPECT_TRUE(r.old_out.load() > r.new_out.load() && r.old_in.load() > r.new_in.load());
    LLTS_EXPECT_EQ(r.new_in.load(), 2ULL);  // the venue's Logon was number 1
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].logons.load(), logons + 1);
    LLTS_EXPECT_EQ(n.nc->procs[sup::kSlotOrdGw1].generation.load(), generation);
    LLTS_EXPECT_TRUE(has(n.status(), ": done; next numbers out="));
    LLTS_EXPECT_TRUE(wait_for(3'000, [&] { return has(slurp(n.log_path), "session FIX sequence reset by operator 7"); }));
    n.finish();
}

LLTS_TEST(reset_of_a_session_that_works_needs_force) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2U));
    LLTS_REQUIRE(n.trades());
    const uint64_t lost = n.lost(kFix), logons = n.nc->gw_session[kFix].logons.load();
    std::string text;
    LLTS_EXPECT_EQ(reset(n, &text), kRefused);
    LLTS_EXPECT_TRUE(has(text, "refused, session FIX is up and works") && has(text, "--force"));
    LLTS_EXPECT_FALSE(has(text, "Sequence reset sent"));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.lost(kFix), lost);
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].logons.load(), logons);
    LLTS_EXPECT_TRUE(outcome_is(n, SeqResetResult::NONE));

    LLTS_REQUIRE(wait_for(30'000, [&] { return n.nc->venue_live_client_orders[kFix].load() > 0; }));
    LLTS_EXPECT_EQ(reset(n, nullptr, "--force"), kDone);
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.lost(kFix), lost + 1);  // reconciled like any other loss
    n.finish();
}

LLTS_TEST(unconfirmed_reset_leaves_the_session_down_with_the_reason_and_can_be_repeated) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U));
    LLTS_REQUIRE(lose_numbers(n));
    const uint64_t out = n.nc->fix_seq.next_out_seq.load(), in = n.nc->fix_seq.next_in_seq.load();
    const exec::SessionDown why[] = {exec::SessionDown::RESET_REFUSED, exec::SessionDown::RESET_NO_ANSWER,
                                     exec::SessionDown::RESET_NO_FLAG};
    for (uint32_t how = 1; how <= 3; ++how) {
        n.nc->fault_sim_reset_answer.store(how);
        std::string text;
        LLTS_EXPECT_EQ(reset(n, &text), kRefused);
        LLTS_EXPECT_TRUE(has(text, "FAILED") && has(text, exec::session_down_text(why[how - 1])));
        expect_down(n, why[how - 1]);
        LLTS_EXPECT_EQ(n.nc->fix_seq.next_out_seq.load(), out);
        LLTS_EXPECT_EQ(n.nc->fix_seq.next_in_seq.load(), in);
        LLTS_EXPECT_EQ(n.repeated(), 0ULL);
    }
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].reset.finished.load(), 3ULL);
    n.nc->fault_sim_reset_answer.store(0);
    LLTS_EXPECT_EQ(reset(n), kDone);
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST(reset_with_a_receive_thread) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, {"--split-gateway-rx"}));
    LLTS_REQUIRE(lose_numbers(n));
    LLTS_EXPECT_EQ(reset(n), kDone);
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST(standby_takes_over_right_after_a_reset) {
    Node n;
    LLTS_REQUIRE(n.boot(0x5U));
    LLTS_REQUIRE(lose_numbers(n));
    std::thread operator_types([&] { LLTS_EXPECT_EQ(reset(n), kDone); });
    const bool sent = wait_for(10'000, [&] { return n.nc->gw_session[kFix].reset.taken.load() != 0; });
    const bool taken_over = n.kill_core();
    operator_types.join();
    LLTS_REQUIRE(sent && taken_over);
    LLTS_REQUIRE(n.trades());
    n.finish();
}

// The gateway dies before the venue has answered: the numbers are still the old ones, and nobody repeats the reset.
LLTS_TEST(gateway_dies_during_a_reset) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U));
    LLTS_REQUIRE(lose_numbers(n));
    n.nc->fault_sim_reset_answer.store(2);
    int code = -1;
    std::string text;
    std::thread operator_types([&] { code = reset(n, &text); });
    const bool killed = wait_for(10'000, [&] { return outcome_is(n, SeqResetResult::SENT); }) &&
                        ask(n, 0) == SeqResetResult::BUSY && n.kill_slot(sup::kSlotOrdGw1);
    operator_types.join();
    LLTS_REQUIRE(killed);
    LLTS_EXPECT_EQ(code, kRefused);
    LLTS_EXPECT_TRUE(has(text, "FAILED, the gateway restarted before the venue answered"));
    LLTS_REQUIRE(wait_for(20'000, [&] { return reason_is(n, exec::SessionDown::SEQ_TOO_LOW); }));
    LLTS_EXPECT_EQ(n.nc->gw_session[kFix].reset.finished.load(), 1ULL);
    expect_down(n, exec::SessionDown::SEQ_TOO_LOW);
    n.nc->fault_sim_reset_answer.store(0);
    LLTS_EXPECT_EQ(reset(n), kDone);
    LLTS_REQUIRE(n.trades());
    n.finish();
}

LLTS_TEST_MAIN()
