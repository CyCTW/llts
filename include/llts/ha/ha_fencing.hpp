#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"

namespace llts::ha {

// ---------------------------------------------------------------------------------------------
// Primary / Hot-Standby core with epoch fencing.
//
// One SHM HaControlBlock is shared by both core nodes and every order gateway.
//   fencing_epoch  monotonically increasing token; whoever acquired the current value is the
//                  only node allowed to send orders. Taking over = CAS(epoch, epoch + 1).
//   primary_hb_ns  primary heartbeat (relaxed store every loop, no syscall).
//   gate_fenced    highest epoch for which every gateway has drained and fenced the older
//                  epochs. A new primary must wait for gate_fenced >= its epoch before it
//                  computes "what did the old primary already send"; after that point no
//                  old-epoch order can ever be admitted, so the answer is final.
//
// Gateways stamp nothing: they read the epoch carried by each order (FencingGate) and refuse
// anything older than the newest epoch they have seen or the current SHM epoch. A paused
// (SIGSTOP) old primary that wakes up can therefore never get an order onto the wire.
// ---------------------------------------------------------------------------------------------

inline constexpr unsigned kFenceShift = 40;  // OrderIntent.header.seq = epoch << 40 | local seq
inline constexpr uint64_t kLocalSeqMask = (1ULL << kFenceShift) - 1ULL;

[[nodiscard]] inline constexpr uint64_t make_fenced_seq(uint64_t epoch, uint64_t local_seq) noexcept {
    return (epoch << kFenceShift) | (local_seq & kLocalSeqMask);
}
[[nodiscard]] inline constexpr uint64_t fence_epoch_of(uint64_t seq) noexcept { return seq >> kFenceShift; }
[[nodiscard]] inline constexpr uint64_t owner_epoch(uint64_t owner) noexcept { return owner >> 32; }
[[nodiscard]] inline constexpr int32_t owner_pid(uint64_t owner) noexcept {
    return static_cast<int32_t>(owner & 0xFFFFFFFFULL);
}

struct alignas(kCacheLineSize) HaControlBlock {
    std::atomic<uint64_t> fencing_epoch{0};
    // Authoritative "who holds which epoch": epoch << 32 | pid, only ever moves forward.
    // (Separate pid / node stores could be overwritten by a slow loser of an earlier epoch.)
    std::atomic<uint64_t> primary_owner{0};
    std::atomic<int32_t> primary_node{-1};  // informational
    std::atomic<int32_t> primary_pid{0};    // informational
    std::atomic<uint64_t> failovers{0};
    std::atomic<uint64_t> last_takeover_ns{0};

    alignas(kCacheLineSize) std::atomic<uint64_t> primary_hb_ns{0};

    alignas(kCacheLineSize) std::atomic<uint64_t> gate_fenced{0};
    std::atomic<uint64_t> gate_rejected_stale{0};
};

enum class HaRole : uint8_t { STANDBY = 0, PRIMARY = 1 };

class HaNode {
public:
    HaNode(HaControlBlock* blk, int32_t node_id, int32_t pid) noexcept : blk_(blk), node_(node_id), pid_(pid) {}

    // First boot: become primary if nobody holds an epoch yet.
    bool try_acquire_initial(uint64_t now_ns) noexcept {
        uint64_t expected = 0;
        if (blk_->fencing_epoch.compare_exchange_strong(expected, 1, std::memory_order_acq_rel)) {
            become_primary(1, now_ns);
            return true;
        }
        return false;
    }

    // Standby: take over if the primary heartbeat is older than `timeout_ns`.
    // Returns true if this node just became primary.
    bool maybe_take_over(uint64_t now_ns, uint64_t timeout_ns) noexcept {
        if (role_ == HaRole::PRIMARY) {
            return false;
        }
        // A standby only takes over from an epoch it has watched, unchanged, for a whole
        // timeout. Without this, a second standby that loads the epoch right after another
        // standby's CAS - but before the winner's first heartbeat store - sees the dead
        // primary's stale heartbeat and fences the fresh primary as well. Every takeover resets
        // the clock, so a new primary always gets one full timeout to heartbeat.
        uint64_t cur = blk_->fencing_epoch.load(std::memory_order_acquire);
        if (cur != watched_epoch_ || watched_since_ns_ == 0) {
            watched_epoch_ = cur;
            watched_since_ns_ = now_ns;
            return false;
        }
        if (now_ns < watched_since_ns_ || now_ns - watched_since_ns_ < timeout_ns) {
            return false;
        }
        const uint64_t hb = blk_->primary_hb_ns.load(std::memory_order_acquire);
        if (now_ns < hb || now_ns - hb < timeout_ns) {
            return false;
        }
        if (blk_->fencing_epoch.compare_exchange_strong(cur, cur + 1U, std::memory_order_acq_rel)) {
            blk_->failovers.fetch_add(1, std::memory_order_relaxed);
            blk_->last_takeover_ns.store(now_ns, std::memory_order_relaxed);
            become_primary(cur + 1U, now_ns);
            return true;
        }
        return false;
    }

    // Primary: refresh heartbeat; also detects that we were fenced (epoch moved on while we
    // were paused) and demotes to standby. Returns current role.
    HaRole tick(uint64_t now_ns) noexcept {
        if (role_ == HaRole::PRIMARY) {
            if (blk_->fencing_epoch.load(std::memory_order_acquire) != my_epoch_) {
                role_ = HaRole::STANDBY;
                ++demotions_;
            } else {
                blk_->primary_hb_ns.store(now_ns, std::memory_order_release);
            }
        }
        return role_;
    }

    [[nodiscard]] bool still_primary() const noexcept {
        return role_ == HaRole::PRIMARY && blk_->fencing_epoch.load(std::memory_order_acquire) == my_epoch_;
    }

    [[nodiscard]] bool gateway_fenced_for_me() const noexcept {
        return blk_->gate_fenced.load(std::memory_order_acquire) >= my_epoch_;
    }

    [[nodiscard]] HaRole role() const noexcept { return role_; }
    [[nodiscard]] uint64_t epoch() const noexcept { return my_epoch_; }
    [[nodiscard]] uint64_t demotions() const noexcept { return demotions_; }

private:
    void become_primary(uint64_t epoch, uint64_t now_ns) noexcept {
        my_epoch_ = epoch;
        role_ = HaRole::PRIMARY;
        blk_->primary_hb_ns.store(now_ns, std::memory_order_release);
        const uint64_t want = (epoch << 32) | static_cast<uint32_t>(pid_);
        uint64_t cur = blk_->primary_owner.load(std::memory_order_acquire);
        while ((cur >> 32) < epoch) {
            if (blk_->primary_owner.compare_exchange_weak(cur, want, std::memory_order_acq_rel)) {
                blk_->primary_node.store(node_, std::memory_order_relaxed);
                blk_->primary_pid.store(pid_, std::memory_order_relaxed);
                break;
            }
        }
    }

    HaControlBlock* blk_{nullptr};
    int32_t node_{0};
    int32_t pid_{0};
    HaRole role_{HaRole::STANDBY};
    uint64_t my_epoch_{0};
    uint64_t demotions_{0};
    uint64_t watched_epoch_{0};     // standby: epoch value observed since watched_since_ns_
    uint64_t watched_since_ns_{0};
};

// Gateway-side fence. admit() is the last check before bytes go on the wire.
class FencingGate {
public:
    explicit FencingGate(HaControlBlock* blk) noexcept : blk_(blk) {}

    [[nodiscard]] bool admit(uint64_t order_epoch) noexcept {
        const uint64_t cur = blk_->fencing_epoch.load(std::memory_order_acquire);
        if (cur > highest_) {
            highest_ = cur;
        }
        if (order_epoch < highest_) {
            ++rejected_;
            blk_->gate_rejected_stale.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        if (order_epoch > highest_) {
            highest_ = order_epoch;
        }
        return true;
    }

    // Call after the gateway has drained (and fenced) every input ring once it observed
    // `epoch`; publishes that no older order can be admitted any more.
    void publish_fenced(uint64_t epoch) noexcept {
        uint64_t cur = blk_->gate_fenced.load(std::memory_order_acquire);
        while (cur < epoch && !blk_->gate_fenced.compare_exchange_weak(cur, epoch, std::memory_order_acq_rel)) {
        }
    }

    [[nodiscard]] uint64_t current_epoch() const noexcept {
        return blk_->fencing_epoch.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t highest_seen() const noexcept { return highest_; }
    [[nodiscard]] uint64_t rejected() const noexcept { return rejected_; }

private:
    HaControlBlock* blk_{nullptr};
    uint64_t highest_{0};
    uint64_t rejected_{0};
};

}  // namespace llts::ha
