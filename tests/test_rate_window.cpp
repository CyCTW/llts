// Message limits (risk/rate_window.hpp) against an independent count: the send times are kept in a
// plain list and every window is counted again from scratch.

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <random>
#include <thread>
#include <vector>

#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/rate_window.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using risk::RateLimit;
using risk::RatePermits;
using risk::RateSchedule;

namespace {

constexpr uint64_t kSec = 1'000'000'000ULL;
constexpr uint64_t kMs = 1'000'000ULL;

struct Sent {
    uint64_t t;
    bool cancel;
};

// Most messages in any window of `w` ns, both ends included.
std::size_t peak(std::vector<uint64_t> t, uint64_t w) {
    std::sort(t.begin(), t.end());
    std::size_t best = 0;
    for (std::size_t i = 0, j = 0; j < t.size(); ++j) {
        while (t[j] - t[i] > w) {
            ++i;
        }
        best = std::max(best, j - i + 1);
    }
    return best;
}
std::size_t peak(const std::vector<Sent>& s, uint64_t w, bool openings_only) {
    std::vector<uint64_t> t;
    for (const Sent& x : s) {
        if (!openings_only || !x.cancel) {
            t.push_back(x.t);
        }
    }
    return peak(std::move(t), w);
}
std::size_t in_window(const std::vector<Sent>& s, uint64_t now, uint64_t w) {
    std::size_t n = 0;
    for (auto it = s.rbegin(); it != s.rend() && now - it->t <= w; ++it) {
        ++n;
    }
    return n;
}

}  // namespace

LLTS_TEST(rate_token_bucket_exceeds_its_rate_but_the_window_never_does) {
    for (const uint64_t burst : {1ULL, 10ULL, 200ULL}) {
        risk::IntegerTokenBucket b;
        b.configure(200, burst);
        auto w = std::make_unique<RateSchedule>();
        w->configure(RateLimit{200, 0, kSec}, 0);
        std::vector<uint64_t> tb, sw;
        for (uint64_t t = 5 * kSec; t < 9 * kSec; t += 50'000) {
            while (b.can_consume(t)) {
                b.consume(t);
                tb.push_back(t);
            }
            while (t >= w->open_from()) {
                w->open(t);
                sw.push_back(t);
            }
        }
        LLTS_EXPECT_EQ(peak(tb, kSec), 200 + burst);  // why a token bucket is not enough
        LLTS_EXPECT_EQ(peak(sw, kSec), 200U);
        LLTS_EXPECT_TRUE(sw.size() >= 3 * 200);  // and the window gives the full rate
    }
}

// Random traffic. Never over the limit, never over the openings' part, a refusal always has a reason,
// and cancels keep their order.
LLTS_TEST(rate_schedule_random_against_a_recount) {
    std::mt19937_64 rng(0x5A7E);
    for (int round = 0; round < 120; ++round) {
        const auto limit = static_cast<uint32_t>(1 + rng() % 60);
        const auto reserve = static_cast<uint32_t>(rng() % limit);
        const uint64_t w = 1 + rng() % (20 * kMs);
        const RateLimit l{limit, reserve, w};
        LLTS_REQUIRE(l.valid());
        auto s = std::make_unique<RateSchedule>();
        uint64_t now = kSec;
        s->configure(l, now);
        LLTS_EXPECT_EQ(s->open_from(), now + w + 1);  // nothing right after the start
        std::vector<Sent> sent;
        uint64_t last_cancel = 0;
        for (int i = 0; i < 3'000; ++i) {
            now += rng() % 8 == 0 ? rng() % (2 * w) : rng() % (2 * w / limit + 2);
            if (rng() % 100 < 30) {
                const uint64_t t = s->cancel(now);
                LLTS_EXPECT_TRUE(t >= now && t >= last_cancel);
                if (sent.size() >= limit && t > now) {
                    // it waits only for the limit itself: the window before it is full
                    std::size_t n = 0;
                    for (const Sent& x : sent) {
                        n += x.t + w >= t - 1 && x.t <= t ? 1U : 0U;
                    }
                    LLTS_EXPECT_TRUE(n >= limit);
                }
                last_cancel = t;
                sent.push_back({t, true});
            } else if (now >= s->open_from()) {
                s->open(now);
                sent.push_back({now, false});
            }
        }
        LLTS_EXPECT_LE(peak(sent, w, false), limit);
        LLTS_EXPECT_LE(peak(sent, w, true), limit - reserve);
        LLTS_EXPECT_TRUE(sent.size() > limit);
    }
}

LLTS_TEST(rate_schedule_a_cancel_backlog_blocks_openings_until_it_is_done) {
    auto s = std::make_unique<RateSchedule>();
    s->configure(RateLimit{200, 40, kSec}, 0);
    const uint64_t now = 10 * kSec;
    for (int i = 0; i < 160; ++i) {
        LLTS_REQUIRE(now >= s->open_from());
        s->open(now);
    }
    LLTS_EXPECT_EQ(s->open_from(), now + kSec + 1);
    // 40 cancels still go at once, the others in steps of 200 a second
    std::vector<uint64_t> t;
    for (int i = 0; i < 500; ++i) {
        t.push_back(s->cancel(now));
    }
    LLTS_EXPECT_EQ(t[39], now);
    LLTS_EXPECT_EQ(t[40], now + kSec + 1);
    LLTS_EXPECT_EQ(t[239], now + kSec + 1);
    LLTS_EXPECT_EQ(t[499], now + 3 * (kSec + 1));
    LLTS_EXPECT_TRUE(s->open_from() > now + 2 * kSec);
}

LLTS_TEST(rate_schedule_sets_permits_aside_for_the_hardware) {
    auto s = std::make_unique<RateSchedule>();
    s->configure(RateLimit{4, 1, kSec}, 0);
    uint64_t now = 10 * kSec;
    s->open(now);
    s->open(now + 1);
    LLTS_EXPECT_TRUE(now + 2 >= s->open_from(0));
    LLTS_EXPECT_EQ(s->open_from(1), now + kSec + 1);  // the third is the hardware's
    LLTS_EXPECT_EQ(s->open_from(3), risk::kRateNever);
    auto off = std::make_unique<RateSchedule>();
    LLTS_EXPECT_EQ(off->open_from(9), 0U);
    LLTS_EXPECT_EQ(off->cancel(7), 7U);
}

LLTS_TEST(rate_permits_random_against_a_recount) {
    std::mt19937_64 rng(0xBEEF);
    auto scratch = std::make_unique<std::array<uint64_t, risk::kMaxRateLimit>>();
    for (int round = 0; round < 120; ++round) {
        const auto limit = static_cast<uint32_t>(1 + rng() % 60);
        const auto reserve = static_cast<uint32_t>(rng() % limit);
        const uint64_t w = 1 + rng() % (20 * kMs);
        auto p = std::make_unique<RatePermits>();
        uint64_t now = kSec;
        p->configure(RateLimit{limit, reserve, w}, now);
        std::vector<Sent> sent;
        for (int i = 0; i < 3'000; ++i) {
            now += rng() % 8 == 0 ? rng() % (2 * w) : rng() % (2 * w / limit + 2);
            const bool cancel = rng() % 100 < 30;
            const uint64_t predicted = p->nth_from(1, now, scratch->data());
            RatePermits::Permit x;
            const bool ok = cancel ? p->claim_cancel(0, now, x) : p->claim_open(0, now, x);
            if (cancel) {
                LLTS_EXPECT_EQ(ok, predicted <= now);
            }
            if (!ok) {
                // refused only because the window is full
                LLTS_EXPECT_TRUE(sent.size() < limit || in_window(sent, now, w) >= (cancel ? limit : limit - reserve));
                continue;
            }
            if (rng() % 10 == 0) {
                p->give_back(x);  // refused after the claim: nothing went out
                continue;
            }
            const uint64_t written = now + rng() % (w / 4 + 1);  // descheduled between claim and write
            sent.push_back({written, cancel});
            p->sent(x, written);
            now = written;
        }
        LLTS_EXPECT_LE(peak(sent, w, false), limit);
        LLTS_EXPECT_LE(peak(sent, w, true), limit - reserve);
        LLTS_EXPECT_TRUE(sent.size() > limit);
    }
}

LLTS_TEST(rate_permits_say_when_a_backlog_is_done) {
    auto scratch = std::make_unique<std::array<uint64_t, risk::kMaxRateLimit>>();
    auto p = std::make_unique<RatePermits>();
    p->configure(RateLimit{10, 2, kSec}, 0);
    uint64_t now = 5 * kSec;
    RatePermits::Permit x;
    for (uint64_t i = 0; i < 4; ++i) {
        LLTS_REQUIRE(p->claim_open(0, now + i, x));
        p->sent(x, now + i);
    }
    now += 10;
    LLTS_EXPECT_EQ(p->nth_from(6, now, scratch->data()), now);
    const uint64_t eta = p->nth_from(37, now, scratch->data());
    // and that is when the 37th cancel really goes
    uint64_t t = now;
    for (int n = 0; n < 37;) {
        if (p->claim_cancel(0, t, x)) {
            p->sent(x, t);
            ++n;
        } else {
            t = p->nth_from(1, t, scratch->data());
        }
    }
    LLTS_EXPECT_TRUE(t >= eta && t - eta < 100);
}

LLTS_TEST(rate_permits_survive_their_users) {
    auto p = std::make_unique<RatePermits>();
    p->configure(RateLimit{3, 0, kSec}, 0);
    RatePermits::Permit a, b, held;
    LLTS_EXPECT_TRUE(!p->claim_open(0, kSec / 2, a));  // nothing in the first window after the start
    uint64_t now = 5 * kSec;
    LLTS_REQUIRE(p->claim_open(0, now, a) && p->claim_open(1, now, b) && p->hold(now, held));
    // Nobody takes a claimed or held permit, however long it stays that way.
    LLTS_EXPECT_TRUE(!p->claim_cancel(1, now + 100 * kSec, b));
    now += 100 * kSec;
    p->settle(0, 0, now);  // gateway 0 came back: its message may have gone out just now
    LLTS_EXPECT_TRUE(!p->claim_open(0, now + kSec, a));
    LLTS_EXPECT_TRUE(p->claim_open(0, now + kSec + 1, a));
    p->settle(RatePermits::kHardware, 1, now);  // the rule is still armed
    LLTS_EXPECT_TRUE(!p->hold(now + 50 * kSec, held));
    p->settle(RatePermits::kHardware, 0, now);
    LLTS_EXPECT_TRUE(p->hold(now + 50 * kSec, held));
    auto off = std::make_unique<RatePermits>();
    for (int i = 0; i < 100; ++i) {
        LLTS_EXPECT_TRUE(off->claim_open(0, 1, a) && off->hold(1, held));
    }
}

// Two gateways and the hardware share the account's permits.
LLTS_TEST(rate_permits_shared_by_concurrent_users) {
    constexpr uint64_t kWindow = 2 * kMs;
    auto p = std::make_unique<RatePermits>();
    p->configure(RateLimit{50, 10, kWindow}, 0);
    const auto now_ns = [] {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                         std::chrono::steady_clock::now().time_since_epoch())
                                         .count());
    };
    const uint64_t end = now_ns() + 400 * kMs;
    std::array<std::vector<uint64_t>, 3> opens, cancels;
    std::array<std::thread, 3> th;
    for (uint32_t u = 0; u < 3; ++u) {
        opens[u].reserve(1U << 18);
        cancels[u].reserve(1U << 18);
        th[u] = std::thread([&, u] {
            std::mt19937_64 rng(u);
            while (now_ns() < end) {
                if (u == 2) {
                    RatePermits::Permit held;
                    if (p->hold(now_ns(), held)) {
                        opens[u].push_back(now_ns());
                        p->settle(RatePermits::kHardware, 0, now_ns());
                    }
                    continue;
                }
                const bool cancel = rng() % 4 == 0;
                RatePermits::Permit x;
                if (!(cancel ? p->claim_cancel(u, now_ns(), x) : p->claim_open(u, now_ns(), x))) {
                    continue;
                }
                (cancel ? cancels : opens)[u].push_back(now_ns());  // the write
                p->sent(x, now_ns());
            }
        });
    }
    for (auto& t : th) {
        t.join();
    }
    std::vector<uint64_t> o, all;
    for (uint32_t u = 0; u < 3; ++u) {
        o.insert(o.end(), opens[u].begin(), opens[u].end());
        all.insert(all.end(), cancels[u].begin(), cancels[u].end());
    }
    all.insert(all.end(), o.begin(), o.end());
    LLTS_EXPECT_LE(peak(all, kWindow), 50U);
    LLTS_EXPECT_LE(peak(o, kWindow), 40U);
    LLTS_EXPECT_TRUE(all.size() > 1'000);
}

LLTS_TEST(rate_plan_checks_fixed_shares) {
    using Rates = std::array<risk::StrategyRate, 4>;
    const RateLimit acct = risk::make_rate_limit(200, 20, kSec);
    LLTS_EXPECT_EQ(acct.cancel_reserve, 40U);
    LLTS_EXPECT_EQ(risk::make_rate_limit(7, 20, kSec).cancel_reserve, 2U);  // rounded up
    const RateLimit off = risk::make_rate_limit(0, 20, kSec);
    const auto two = [](uint64_t a, uint64_t b, uint64_t burst = 1) {
        Rates r{};
        r[0] = {true, true, a, burst};
        r[1] = {true, true, b, burst};
        return r;
    };
    Rates r = two(80, 80);
    LLTS_EXPECT_EQ(risk::plan_rates(acct, acct, 0, r), "");
    r = two(80, 81);
    LLTS_EXPECT_TRUE(risk::plan_rates(acct, off, 0, r).find("161/s") != std::string::npos);
    r = two(80, 81);
    LLTS_EXPECT_TRUE(!risk::plan_rates(off, acct, 0, r).empty());  // one connection is a limit of its own
    r = two(80, 80);
    LLTS_EXPECT_TRUE(!risk::plan_rates(acct, risk::make_rate_limit(100, 20, kSec), 0, r).empty());
    r = two(70, 70, 11);
    LLTS_EXPECT_EQ(risk::plan_rates(acct, acct, 0, r), "");
    r = two(70, 70, 12);
    LLTS_EXPECT_TRUE(!risk::plan_rates(acct, acct, 0, r).empty());  // the burst counts
    r = two(80, 80);
    LLTS_EXPECT_TRUE(!risk::plan_rates(acct, acct, 6, r).empty());  // so does the hardware

    // Without a rate: an equal part of the rest.
    Rates s{};
    s[0] = {true, true, 100, 1};
    s[1].present = s[3].present = true;
    LLTS_EXPECT_EQ(risk::plan_rates(acct, acct, 0, s), "");
    LLTS_EXPECT_TRUE(s[1].per_sec == 30 && s[3].per_sec == 30 && s[1].burst == 1 && s[2].per_sec == 0);
    Rates full = two(80, 80);
    full[2].present = true;
    LLTS_EXPECT_TRUE(!risk::plan_rates(acct, acct, 0, full).empty());  // nothing is left for it
    Rates zero = two(80, 0);
    LLTS_EXPECT_TRUE(risk::plan_rates(acct, off, 0, zero).find("strategy 1") != std::string::npos);
    Rates any = two(5'000, 0);
    LLTS_EXPECT_EQ(risk::plan_rates(off, off, 6, any), "");  // no limits: as before
    LLTS_EXPECT_TRUE(!risk::plan_rates(risk::make_rate_limit(1, 20, kSec), off, 0, any).empty());
    LLTS_EXPECT_TRUE(!risk::plan_rates(risk::make_rate_limit(5'000, 20, kSec), off, 0, any).empty());
}

LLTS_TEST_MAIN()
