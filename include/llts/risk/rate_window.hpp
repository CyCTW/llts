#pragma once

// Message limits of an exchange account or connection: at most N messages in ANY window.
//
// A token bucket cannot promise that: a full bucket of B plus the refill passes B + R messages in
// one second. Here a limit of N is N permits. A permit that was used is free again only once a
// whole window has passed, so no window ever holds more than N uses, however they are spread.
//
// `cancel_reserve` of the permits are for cancels only. NEW and REPLACE use the others; a cancel
// takes a reserved permit first and any other when those are used up. A cancel is therefore refused
// only when N messages went out in the last window, and NEW / REPLACE never exceed N - reserve.
//
//   RateSchedule   the core's view: plain, deterministic state (WAL replay, snapshots). NEW and
//                  REPLACE are refused while no permit is free. A cancel is never refused; it is
//                  given the time at which it can go, which blocks the permit until then.
//   RatePermits    the exit: shared memory, claimed right before bytes are written. Survives the
//                  processes that use it, so a restart or a takeover never gets a fresh limit.
//   plan_rates()   fixed shares: the strategies' own rates must fit what the limits leave them.

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <string>

namespace llts::risk {

inline constexpr uint32_t kMaxRateLimit = 4096;
// One second plus 10 ms: what left more than a second apart can arrive closer together.
inline constexpr uint64_t kDefaultRateWindowNs = 1'010'000'000ULL;
inline constexpr uint32_t kDefaultCancelReservePct = 20;
inline constexpr uint64_t kRateNever = std::numeric_limits<uint64_t>::max();

struct RateLimit {
    uint32_t limit{0};           // messages per window; 0 = no limit
    uint32_t cancel_reserve{0};  // of those, for cancels only
    uint64_t window_ns{kDefaultRateWindowNs};

    [[nodiscard]] constexpr uint32_t openings() const noexcept { return limit - cancel_reserve; }
    [[nodiscard]] constexpr bool valid() const noexcept {
        return limit == 0 || (limit <= kMaxRateLimit && cancel_reserve < limit && window_ns != 0);
    }
    friend constexpr bool operator==(const RateLimit&, const RateLimit&) noexcept = default;
};

// `pct` percent of the limit for cancels, rounded up.
[[nodiscard]] constexpr RateLimit make_rate_limit(uint32_t limit, uint32_t pct, uint64_t window_ns) noexcept {
    return RateLimit{limit, static_cast<uint32_t>((static_cast<uint64_t>(limit) * pct + 99U) / 100U), window_ns};
}

class RateSchedule {
public:
    // Every permit counts as used at `now`: what was sent before is not known.
    void configure(const RateLimit& l, uint64_t now) noexcept {
        cfg_ = l;
        oldest_ = {0, 0};
        used_at_.fill(0);
        std::fill_n(used_at_.begin(), l.limit, now);
    }
    [[nodiscard]] const RateLimit& config() const noexcept { return cfg_; }
    [[nodiscard]] bool on() const noexcept { return cfg_.limit != 0; }

    // Earliest time a NEW / REPLACE may go, with `held` permits set aside for the hardware.
    // 0 without a limit.
    [[nodiscard]] uint64_t open_from(uint32_t held = 0) const noexcept {
        if (!on()) {
            return 0;
        }
        const uint32_t n = cfg_.openings();
        return held >= n ? kRateNever : free_from(OPENINGS, held);
    }
    // One went out. (Hardware orders are not asked about, so there may be no free permit.)
    void open(uint64_t now) noexcept {
        if (on()) {
            use(OPENINGS, std::max(now, free_from(OPENINGS, 0)));
        }
    }
    // A cancel decided now: the time it can go.
    uint64_t cancel(uint64_t now) noexcept {
        if (!on()) {
            return now;
        }
        Class c = OPENINGS;
        if (cfg_.cancel_reserve != 0 &&
            std::max(now, free_from(CANCELS, 0)) <= std::max(now, free_from(OPENINGS, 0))) {
            c = CANCELS;
        }
        const uint64_t t = std::max(now, free_from(c, 0));
        use(c, t);
        return t;
    }

private:
    // used_at_[0, openings) and [openings, limit) are two rings, each in time order.
    enum Class : uint8_t { OPENINGS = 0, CANCELS = 1 };
    [[nodiscard]] uint32_t size(Class c) const noexcept {
        return c == OPENINGS ? cfg_.openings() : cfg_.cancel_reserve;
    }
    [[nodiscard]] uint32_t slot(Class c, uint32_t skip) const noexcept {
        uint32_t i = oldest_[c] + skip;
        i -= i >= size(c) ? size(c) : 0U;
        return c == OPENINGS ? i : cfg_.openings() + i;
    }
    [[nodiscard]] uint64_t free_from(Class c, uint32_t skip) const noexcept {
        return used_at_[slot(c, skip)] + cfg_.window_ns + 1U;
    }
    void use(Class c, uint64_t t) noexcept {
        used_at_[slot(c, 0)] = t;
        oldest_[c] = oldest_[c] + 1U == size(c) ? 0U : oldest_[c] + 1U;
    }

    RateLimit cfg_{};
    std::array<uint32_t, 2> oldest_{};
    std::array<uint64_t, kMaxRateLimit> used_at_{};
};

// Zero-initialised shared memory is a valid "no limit".
class RatePermits {
public:
    static constexpr uint32_t kNone = std::numeric_limits<uint32_t>::max();
    struct Permit {
        uint32_t slot{kNone};
        uint64_t before{0};  // what the slot held, for give_back()
    };

    // Before any other process maps it. Every permit counts as used at `now`: the previous boot of
    // this node may have used them a moment ago.
    void configure(const RateLimit& l, uint64_t now) noexcept {
        cfg_ = l;
        for (uint32_t i = 0; i < l.limit; ++i) {
            used_at_[i].store(now, std::memory_order_relaxed);
        }
    }
    [[nodiscard]] const RateLimit& config() const noexcept { return cfg_; }
    [[nodiscard]] bool on() const noexcept { return cfg_.limit != 0; }

    // Between claim and sent() / give_back() the permit belongs to `user` (a gateway, < kUsers - 1),
    // however long that takes.
    [[nodiscard]] bool claim_open(uint32_t user, uint64_t now, Permit& p) noexcept {
        return !on() || claim(0, now, mark(user), p);
    }
    [[nodiscard]] bool claim_cancel(uint32_t user, uint64_t now, Permit& p) noexcept {
        return !on() || (cfg_.cancel_reserve != 0 && claim(1, now, mark(user), p)) || claim(0, now, mark(user), p);
    }
    // The message has been written: the permit is free one window after this moment.
    void sent(const Permit& p, uint64_t now) noexcept {
        if (p.slot != kNone) {
            used_at_[p.slot].store(now, std::memory_order_release);
        }
    }
    void give_back(const Permit& p) noexcept {  // nothing was sent
        if (p.slot != kNone) {
            used_at_[p.slot].store(p.before, std::memory_order_release);
        }
    }

    // The hardware sends without asking: a permit is held for as long as it may do so.
    static constexpr uint32_t kUsers = 16;
    static constexpr uint32_t kHardware = kUsers - 1U;
    [[nodiscard]] bool hold(uint64_t now, Permit& p) noexcept { return !on() || claim(0, now, mark(kHardware), p); }
    // All but `keep` of the permits `user` still has count as used now: hardware rules that ended, or
    // whatever a gateway that died had claimed. The message went out before now, or never will.
    void settle(uint32_t user, uint32_t keep, uint64_t now) noexcept {
        for (uint32_t i = 0; i < cfg_.limit; ++i) {
            if (used_at_[i].load(std::memory_order_acquire) == mark(user) && (keep == 0 || keep-- == 0)) {
                used_at_[i].store(now, std::memory_order_release);
            }
        }
    }

    // When the n-th message from now (n >= 1) has a permit, if nothing else is sent. `scratch` has
    // room for kMaxRateLimit values.
    [[nodiscard]] uint64_t nth_from(uint64_t n, uint64_t now, uint64_t* scratch) const noexcept {
        if (!on() || n == 0) {
            return now;
        }
        uint32_t m = 0;
        for (uint32_t i = 0; i < cfg_.limit; ++i) {
            if (const uint64_t t = used_at_[i].load(std::memory_order_relaxed); t < kTaken) {
                scratch[m++] = std::max(now, t + cfg_.window_ns + 1U);
            }
        }
        if (m == 0) {
            return kRateNever;
        }
        const uint64_t round = (n - 1U) / m;
        const auto k = static_cast<uint32_t>((n - 1U) % m);
        std::nth_element(scratch, scratch + k, scratch + m);
        return scratch[k] + round * (cfg_.window_ns + 1U);
    }

private:
    static constexpr uint64_t kTaken = kRateNever - kUsers;
    [[nodiscard]] static constexpr uint64_t mark(uint32_t user) noexcept { return kTaken + 1U + user; }

    // Class 0: [0, openings), class 1: [openings, limit). Used in turn, so the hint names the oldest
    // one; when it is wrong (two gateways, held permits) the scan still finds every free permit.
    bool claim(uint32_t c, uint64_t now, uint64_t owner, Permit& p) noexcept {
        const uint32_t base = c == 0 ? 0U : cfg_.openings();
        const uint32_t n = c == 0 ? cfg_.openings() : cfg_.cancel_reserve;
        uint32_t i = hint_[c].load(std::memory_order_relaxed);
        i = i < n ? i : 0U;
        for (uint32_t k = 0; k < n; ++k) {
            uint64_t t = used_at_[base + i].load(std::memory_order_acquire);
            const uint32_t next = i + 1U == n ? 0U : i + 1U;
            if (t < kTaken && now > t && now - t > cfg_.window_ns &&
                used_at_[base + i].compare_exchange_strong(t, owner, std::memory_order_acq_rel)) {
                p = Permit{base + i, t};
                hint_[c].store(next, std::memory_order_relaxed);
                return true;
            }
            i = next;
        }
        return false;
    }

    RateLimit cfg_{0, 0, 0};
    std::atomic<uint32_t> hint_[2]{};
    std::atomic<uint64_t> used_at_[kMaxRateLimit]{};
};

// ---- fixed shares ------------------------------------------------------------------------------

struct StrategyRate {
    bool present{false};  // this strategy id trades
    bool given{false};    // set by the operator; else it gets an equal part of what is left
    uint64_t per_sec{0};  // 0 = no limit
    uint64_t burst{0};

    // Most messages a token bucket passes in one second.
    [[nodiscard]] constexpr uint64_t per_window() const noexcept { return per_sec + (burst > 1 ? burst - 1U : 0U); }
};

// The most NEW / REPLACE all strategies together may send per second: the smaller of the account's and
// one connection's openings (every order may go to the same exchange). 0 = no limit configured.
[[nodiscard]] constexpr uint32_t rate_budget(const RateLimit& account, const RateLimit& connection) noexcept {
    if (account.limit == 0 || connection.limit == 0) {
        return account.limit != 0 ? account.openings() : connection.limit != 0 ? connection.openings() : 0U;
    }
    return std::min(account.openings(), connection.openings());
}

// Fills the shares of the strategies without a rate. Returns why the node must not start, or "".
// `hardware`: messages per second set aside for hardware orders.
template <std::size_t N>
[[nodiscard]] std::string plan_rates(const RateLimit& account, const RateLimit& connection, uint32_t hardware,
                                     std::array<StrategyRate, N>& rates) {
    char why[320];
    const auto refuse = [&](auto... args) {
        std::snprintf(why, sizeof(why), args...);
        return std::string(why);
    };
    for (const RateLimit* l : {&account, &connection}) {
        if (!l->valid()) {
            return refuse("%s limit %u with %u for cancels: want 1 to %u, and at least one message left for orders",
                          l == &account ? "account" : "connection", l->limit, l->cancel_reserve, kMaxRateLimit);
        }
    }
    if (account.limit == 0 && connection.limit == 0) {
        return {};
    }
    const uint64_t budget = rate_budget(account, connection);
    uint64_t used = hardware;
    uint64_t open = 0;
    for (std::size_t s = 0; s < N; ++s) {
        if (!rates[s].present) {
            continue;
        }
        if (rates[s].given && rates[s].per_sec == 0) {
            return refuse("strategy %zu has no rate limit (--strategy-rate 0), which an account or connection limit "
                          "does not allow", s);
        }
        used += rates[s].given ? rates[s].per_window() : 0U;
        open += rates[s].given ? 0U : 1U;
    }
    if (used > budget || (open != 0 && (budget - used) / open == 0)) {
        return refuse("the strategies' rates need %llu/s (rate + burst - 1 each, %u for hardware orders)%s, but the "
                      "account and connection limits leave %llu/s after the share for cancels",
                      static_cast<unsigned long long>(used), hardware,
                      open != 0 ? " plus at least 1 for each strategy without a rate" : "",
                      static_cast<unsigned long long>(budget));
    }
    for (auto& r : rates) {
        if (r.present && !r.given) {
            r.per_sec = (budget - used) / open;
            r.burst = 1;
        }
    }
    return {};
}

}  // namespace llts::risk
