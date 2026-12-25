#pragma once

#include <algorithm>
#include <cstdint>

namespace llts::common {

// For how long somebody else has given no sign of life, as far as this process was there to see it.
// "Now minus the last sign" also counts time in which we did not run ourselves: stopped (SIGSTOP), between
// two reads on a machine too busy to run us, or asleep with the whole machine. The other side may well have
// given a sign meanwhile, or may have been stopped as well. So count only the steps between two looks, each of
// them up to `max_step`: one long pause is one step.
//
// A sign is a value that is not the one seen at the look before; it is never compared with our clock.
// Limit: whoever is silent for good reaches `limit` after limit / max_step looks (rounded up) at the latest,
// however far apart these are. Looking often, that is `limit` after the last sign.
class Silence {
public:
    // To be asked regularly. last_sign: any value that changes with every sign of life.
    uint64_t observe(uint64_t last_sign, uint64_t now_ns, uint64_t max_step_ns) noexcept {
        if (!looked_ || last_sign != last_sign_) {
            looked_ = true;
            last_sign_ = last_sign;
            silent_ns_ = 0;
        } else if (now_ns > asked_ns_) {
            silent_ns_ += std::min(now_ns - asked_ns_, max_step_ns);
        }
        asked_ns_ = now_ns;
        return silent_ns_;
    }
    // Somebody else is watched from now on (a new process, a new primary).
    void reset() noexcept { *this = Silence{}; }

private:
    uint64_t last_sign_{0};
    uint64_t asked_ns_{0};
    uint64_t silent_ns_{0};
    bool looked_{false};
};

// Is a process of this node dead or stuck? Its heartbeat did not change for `timeout_ns`, seen in at least
// kLooks looks. Used for all of them: supervisor -> workers, standby core -> primary, workers -> supervisor.
class HeartbeatWatch {
public:
    static constexpr uint64_t kLooks = 4;

    [[nodiscard]] bool expired(uint64_t heartbeat, uint64_t now_ns, uint64_t timeout_ns) noexcept {
        silent_ns_ = silence_.observe(heartbeat, now_ns, (timeout_ns + kLooks - 1U) / kLooks);
        return silent_ns_ >= timeout_ns;
    }
    [[nodiscard]] uint64_t silent_ns() const noexcept { return silent_ns_; }
    void reset() noexcept { *this = HeartbeatWatch{}; }

private:
    Silence silence_{};
    uint64_t silent_ns_{0};
};

}  // namespace llts::common
