#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <type_traits>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::ipc {

// ---------------------------------------------------------------------------------------------
// Cross-process ring control block (lives in the first page of every ring's SHM object).
//
//   Cache line 0  immutable metadata written once by the creator (supervisor, Stage 0)
//   Cache line 1  producer-owned: write_idx, producer_epoch, producer_state, heartbeat
//   Cache line 2  consumer-owned: read_idx, ack_epoch
//
// `magic` is stored last with release, so an attacher that sees the magic also sees every
// other metadata field.
// ---------------------------------------------------------------------------------------------
inline constexpr uint64_t kShmRingMagic = 0x4C4C5453'52494E47ULL;  // "LLTSRING"
inline constexpr uint32_t kShmRingLayoutVersion = 1;

enum class ProducerState : uint32_t {
    INIT = 0,
    RUNNING = 1,
    DRAINING = 2,
    FAULTED = 3,
};

enum class RingKind : uint32_t {
    SPSC_EVENTS = 1,
    SPMC_EVENTS = 2,
    SPSC_BYTES = 3,
};

enum class AttachStatus : uint8_t {
    OK = 0,
    NOT_FOUND,
    BAD_MAGIC,
    SCHEMA_MISMATCH,
    KIND_MISMATCH,
    LAYOUT_MISMATCH,
};

struct alignas(kCacheLineSize) ShmRingControl {
    // ---- Cache line 0: immutable metadata ----
    std::atomic<uint64_t> magic;
    uint64_t schema_hash;
    uint64_t boot_epoch;
    uint64_t capacity_mask;  // slots (event rings) or bytes (byte pipe) minus one
    uint64_t capacity;
    uint32_t layout_version;
    uint32_t kind;
    uint32_t mirrored;
    uint32_t reserved0;

    // ---- Cache line 1: producer-owned ----
    alignas(kCacheLineSize) std::atomic<uint64_t> write_idx;
    std::atomic<uint64_t> producer_epoch;
    std::atomic<uint32_t> producer_state;
    std::atomic<int32_t> producer_pid;
    std::atomic<uint64_t> heartbeat_tsc;
    std::atomic<uint64_t> writing_idx;   // SPMC only: highest slot the producer may be touching
    std::atomic<uint64_t> fenced_writes;  // claims refused because epoch moved (zombie writer)

    // ---- Cache line 2: consumer-owned ----
    alignas(kCacheLineSize) std::atomic<uint64_t> read_idx;
    std::atomic<uint64_t> ack_epoch;
    std::atomic<int32_t> consumer_pid;
    std::atomic<uint64_t> consumer_heartbeat_tsc;
};
static_assert(sizeof(ShmRingControl) == 3 * kCacheLineSize);
static_assert(std::atomic<uint64_t>::is_always_lock_free);
static_assert(std::atomic<uint32_t>::is_always_lock_free);

namespace detail {

inline void init_control(ShmRingControl* c, RingKind kind, uint64_t capacity, uint64_t boot_epoch,
                         bool mirrored) noexcept {
    new (c) ShmRingControl{};
    c->schema_hash = protocol::kSchemaHash;
    c->boot_epoch = boot_epoch;
    c->capacity = capacity;
    c->capacity_mask = capacity - 1U;
    c->layout_version = kShmRingLayoutVersion;
    c->kind = static_cast<uint32_t>(kind);
    c->mirrored = mirrored ? 1U : 0U;
    c->write_idx.store(0, std::memory_order_relaxed);
    c->writing_idx.store(0, std::memory_order_relaxed);
    c->producer_epoch.store(1, std::memory_order_relaxed);
    c->producer_state.store(static_cast<uint32_t>(ProducerState::INIT), std::memory_order_relaxed);
    c->producer_pid.store(0, std::memory_order_relaxed);
    c->heartbeat_tsc.store(0, std::memory_order_relaxed);
    c->fenced_writes.store(0, std::memory_order_relaxed);
    c->read_idx.store(0, std::memory_order_relaxed);
    c->ack_epoch.store(1, std::memory_order_relaxed);
    c->consumer_pid.store(0, std::memory_order_relaxed);
    c->consumer_heartbeat_tsc.store(0, std::memory_order_relaxed);
    c->magic.store(kShmRingMagic, std::memory_order_release);
}

[[nodiscard]] inline AttachStatus validate_control(const ShmRingControl* c, RingKind kind) noexcept {
    if (c->magic.load(std::memory_order_acquire) != kShmRingMagic) {
        return AttachStatus::BAD_MAGIC;
    }
    if (c->schema_hash != protocol::kSchemaHash) {
        return AttachStatus::SCHEMA_MISMATCH;
    }
    if (c->layout_version != kShmRingLayoutVersion) {
        return AttachStatus::LAYOUT_MISMATCH;
    }
    if (c->kind != static_cast<uint32_t>(kind)) {
        return AttachStatus::KIND_MISMATCH;
    }
    return AttachStatus::OK;
}

}  // namespace detail

// ---------------------------------------------------------------------------------------------
// ShmSpscRing: cross-process SPSC ring of canonical 64B blocks (1..4 slots per event).
//
// - Payload first, then a single release store of write_idx. A producer killed in the middle
//   of a frame leaves write_idx untouched, so the consumer never sees the torn bytes.
// - Mirrored mode (Magic Ring): a 256B MarketBook5Snapshot that straddles the end of the ring
//   is one contiguous pointer in both processes. Non-mirrored mode writes a PADDING frame and
//   wraps to slot 0 instead.
// - producer_epoch fences zombie writers: a claim is refused once the supervisor has bumped
//   the epoch after declaring this producer dead.
// ---------------------------------------------------------------------------------------------
class ShmSpscRing {
public:
    static constexpr std::size_t kBlockSize = protocol::kBlockSize;
    static constexpr std::size_t kMaxSpanSlots = protocol::kMaxSpanSlots;

    ShmSpscRing() noexcept = default;
    ShmSpscRing(const ShmSpscRing&) = delete;
    ShmSpscRing& operator=(const ShmSpscRing&) = delete;

    [[nodiscard]] bool create(const char* name, std::size_t slot_capacity, uint64_t boot_epoch,
                              bool mirrored = true,
                              ShmBacking backing = ShmBacking::PosixShm) noexcept {
        if (!is_power_of_two(slot_capacity) || slot_capacity < 8) {
            return false;
        }
        const std::size_t bytes = slot_capacity * kBlockSize;
        if (mirrored && bytes % os_page_size() != 0) {
            return false;
        }
        if (!region_.create(name, sizeof(ShmRingControl), bytes, mirrored, backing)) {
            return false;
        }
        ctrl_ = reinterpret_cast<ShmRingControl*>(region_.header());
        detail::init_control(ctrl_, RingKind::SPSC_EVENTS, slot_capacity, boot_epoch, mirrored);
        bind_locals();
        return true;
    }

    [[nodiscard]] AttachStatus attach(const char* name,
                                      ShmBacking backing = ShmBacking::PosixShm) noexcept {
        ShmRegion probe;
        if (!probe.attach(name, sizeof(ShmRingControl), false, backing)) {
            return AttachStatus::NOT_FOUND;
        }
        const auto* c = reinterpret_cast<const ShmRingControl*>(probe.header());
        const AttachStatus st = detail::validate_control(c, RingKind::SPSC_EVENTS);
        if (st != AttachStatus::OK) {
            return st;
        }
        const bool mirrored = c->mirrored != 0;
        probe.unmap();
        if (!region_.attach(name, sizeof(ShmRingControl), mirrored, backing)) {
            return AttachStatus::NOT_FOUND;
        }
        ctrl_ = reinterpret_cast<ShmRingControl*>(region_.header());
        bind_locals();
        return AttachStatus::OK;
    }

    void detach() noexcept {
        region_.unmap();
        ctrl_ = nullptr;
    }

    [[nodiscard]] bool valid() const noexcept { return ctrl_ != nullptr; }
    [[nodiscard]] ShmRingControl* control() noexcept { return ctrl_; }
    [[nodiscard]] const ShmRingControl* control() const noexcept { return ctrl_; }
    [[nodiscard]] bool is_mirrored() const noexcept { return region_.is_mirrored(); }
    [[nodiscard]] std::size_t slot_capacity() const noexcept { return slot_capacity_; }
    [[nodiscard]] uint8_t* data() noexcept { return region_.data(); }

    // ---------------- Producer side ----------------

    // Bind this handle as the producer for the ring's current epoch. Fails if the
    // supervisor has not yet recovered a FAULTED ring.
    [[nodiscard]] bool producer_bind(int32_t pid) noexcept {
        const auto st = static_cast<ProducerState>(ctrl_->producer_state.load(std::memory_order_acquire));
        if (st == ProducerState::FAULTED) {
            return false;
        }
        my_epoch_ = ctrl_->producer_epoch.load(std::memory_order_acquire);
        staged_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
        cached_read_ = ctrl_->read_idx.load(std::memory_order_acquire);
        ctrl_->producer_pid.store(pid, std::memory_order_relaxed);
        ctrl_->producer_state.store(static_cast<uint32_t>(ProducerState::RUNNING),
                                    std::memory_order_release);
        return true;
    }

    [[nodiscard]] uint64_t bound_epoch() const noexcept { return my_epoch_; }

    [[nodiscard]] void* try_claim_raw(uint8_t slot_count) noexcept {
        if (LLTS_UNLIKELY(slot_count == 0 || slot_count > kMaxSpanSlots)) {
            return nullptr;
        }
        // Zombie fence: producer_epoch shares the producer's own cache line, so this load is
        // an L1 hit on the steady-state path.
        if (LLTS_UNLIKELY(ctrl_->producer_epoch.load(std::memory_order_relaxed) != my_epoch_)) {
            ctrl_->fenced_writes.fetch_add(1, std::memory_order_relaxed);
            return nullptr;
        }
        uint64_t w = ctrl_->write_idx.load(std::memory_order_relaxed);
        const std::size_t idx = static_cast<std::size_t>(w & slot_mask_);
        const std::size_t tail_room = slot_capacity_ - idx;
        std::size_t padding = 0;
        if (!mirrored_ && tail_room < slot_count) {
            padding = tail_room;
        }
        const uint64_t needed = static_cast<uint64_t>(padding + slot_count);
        if (LLTS_UNLIKELY((w - cached_read_) + needed > slot_capacity_)) {
            cached_read_ = ctrl_->read_idx.load(std::memory_order_acquire);
            if ((w - cached_read_) + needed > slot_capacity_) {
                return nullptr;
            }
        }
        uint8_t* base = region_.data();
        if (LLTS_UNLIKELY(padding > 0)) {
            auto* pad = reinterpret_cast<protocol::PaddingEvent*>(base + idx * kBlockSize);
            pad->header = protocol::EventHeader{
                .seq = 0,
                .ts_ns = 0,
                .type = static_cast<uint16_t>(protocol::EventType::PADDING),
                .flags = protocol::FLAG_PADDING,
                .src_id = 0,
                .schema_ver = protocol::kSchemaVersion,
                .slot_count = static_cast<uint8_t>(padding),
            };
            w += padding;
            staged_write_ = w;
            return base;
        }
        staged_write_ = w;
        return base + idx * kBlockSize;
    }

    LLTS_FORCE_INLINE void commit_raw(uint8_t slot_count) noexcept {
        ctrl_->write_idx.store(staged_write_ + slot_count, std::memory_order_release);
    }

    template <typename EventT>
    [[nodiscard]] bool try_push(const EventT& evt) noexcept {
        static_assert(std::is_trivially_copyable_v<EventT>);
        static_assert(sizeof(EventT) == kBlockSize * EventT::kSlotCount);
        void* dst = try_claim_raw(EventT::kSlotCount);
        if (LLTS_UNLIKELY(dst == nullptr)) {
            return false;
        }
        std::memcpy(dst, &evt, sizeof(EventT));
        commit_raw(EventT::kSlotCount);
        return true;
    }

    LLTS_FORCE_INLINE void heartbeat(uint64_t tsc) noexcept {
        ctrl_->heartbeat_tsc.store(tsc, std::memory_order_relaxed);
    }

    // ---------------- Consumer side ----------------

    void consumer_bind(int32_t pid) noexcept {
        ctrl_->consumer_pid.store(pid, std::memory_order_relaxed);
        cached_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
        known_epoch_ = ctrl_->producer_epoch.load(std::memory_order_acquire);
        ctrl_->ack_epoch.store(known_epoch_, std::memory_order_release);
    }

    // Zero-copy view of the next committed event (valid for slot_count * 64 contiguous bytes
    // until consume()). Skips PADDING frames.
    [[nodiscard]] const protocol::EventHeader* peek() noexcept {
        uint64_t r = ctrl_->read_idx.load(std::memory_order_relaxed);
        while (true) {
            if (r == cached_write_) {
                cached_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
                if (r == cached_write_) {
                    ack_epoch_if_changed();
                    return nullptr;
                }
            }
            const std::size_t idx = static_cast<std::size_t>(r & slot_mask_);
            const auto* hdr =
                reinterpret_cast<const protocol::EventHeader*>(region_.data() + idx * kBlockSize);
            if (LLTS_UNLIKELY(hdr->type == static_cast<uint16_t>(protocol::EventType::PADDING))) {
                r += hdr->slot_count;
                ctrl_->read_idx.store(r, std::memory_order_release);
                continue;
            }
            return hdr;
        }
    }

    LLTS_FORCE_INLINE void consume(uint8_t slot_count) noexcept {
        const uint64_t r = ctrl_->read_idx.load(std::memory_order_relaxed);
        ctrl_->read_idx.store(r + slot_count, std::memory_order_release);
    }

    [[nodiscard]] bool try_pop_copy(void* dst, std::size_t max_bytes, std::size_t& out_bytes) noexcept {
        const auto* hdr = peek();
        if (hdr == nullptr) {
            return false;
        }
        const std::size_t bytes = static_cast<std::size_t>(hdr->slot_count) * kBlockSize;
        if (bytes == 0 || bytes > max_bytes) {
            return false;
        }
        std::memcpy(dst, hdr, bytes);
        out_bytes = bytes;
        consume(hdr->slot_count);
        return true;
    }

    template <typename EventT>
    [[nodiscard]] bool try_pop(EventT& out) noexcept {
        const auto* hdr = peek();
        if (hdr == nullptr || hdr->slot_count != EventT::kSlotCount) {
            return false;
        }
        std::memcpy(&out, hdr, sizeof(EventT));
        consume(EventT::kSlotCount);
        return true;
    }

    [[nodiscard]] std::size_t used_slots() const noexcept {
        return static_cast<std::size_t>(ctrl_->write_idx.load(std::memory_order_acquire) -
                                        ctrl_->read_idx.load(std::memory_order_acquire));
    }

    // ---------------- Supervisor-side recovery ----------------

    // Called after the producer process has been confirmed dead (waitpid). Marks the ring
    // FAULTED, wipes every slot the dead producer could have been writing (all free slots
    // past write_idx), bumps producer_epoch, and re-opens the ring for a new producer.
    // Returns the new epoch.
    uint64_t recover_after_producer_crash() noexcept {
        ctrl_->producer_state.store(static_cast<uint32_t>(ProducerState::FAULTED),
                                    std::memory_order_release);
        const uint64_t w = ctrl_->write_idx.load(std::memory_order_acquire);
        const uint64_t r = ctrl_->read_idx.load(std::memory_order_acquire);
        const uint64_t free_slots = slot_capacity_ - (w - r);
        uint8_t* base = region_.data();
        for (uint64_t i = 0; i < free_slots; ++i) {
            const std::size_t idx = static_cast<std::size_t>((w + i) & slot_mask_);
            std::memset(base + idx * kBlockSize, 0, kBlockSize);
        }
        std::atomic_thread_fence(std::memory_order_release);
        const uint64_t ep = ctrl_->producer_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        ctrl_->producer_pid.store(0, std::memory_order_relaxed);
        ctrl_->producer_state.store(static_cast<uint32_t>(ProducerState::INIT),
                                    std::memory_order_release);
        return ep;
    }

    // Raw view of the slot the next commit would land in. Used by tests to prove a torn
    // frame really existed in the uncommitted area before recovery wiped it.
    [[nodiscard]] const uint8_t* uncommitted_slot_ptr() const noexcept {
        const uint64_t w = ctrl_->write_idx.load(std::memory_order_acquire);
        return region_.data() + static_cast<std::size_t>(w & slot_mask_) * kBlockSize;
    }

private:
    void bind_locals() noexcept {
        slot_capacity_ = static_cast<std::size_t>(ctrl_->capacity);
        slot_mask_ = static_cast<std::size_t>(ctrl_->capacity_mask);
        mirrored_ = ctrl_->mirrored != 0;
        my_epoch_ = ctrl_->producer_epoch.load(std::memory_order_acquire);
        known_epoch_ = my_epoch_;
        staged_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
        cached_read_ = ctrl_->read_idx.load(std::memory_order_acquire);
        cached_write_ = staged_write_;
    }

    void ack_epoch_if_changed() noexcept {
        const uint64_t ep = ctrl_->producer_epoch.load(std::memory_order_acquire);
        if (LLTS_UNLIKELY(ep != known_epoch_)) {
            known_epoch_ = ep;
            ctrl_->ack_epoch.store(ep, std::memory_order_release);
        }
    }

    ShmRegion region_{};
    ShmRingControl* ctrl_{nullptr};
    std::size_t slot_capacity_{0};
    std::size_t slot_mask_{0};
    bool mirrored_{true};
    // Producer-local
    uint64_t my_epoch_{1};
    uint64_t staged_write_{0};
    uint64_t cached_read_{0};
    // Consumer-local
    uint64_t cached_write_{0};
    uint64_t known_epoch_{1};
};

// ---------------------------------------------------------------------------------------------
// ShmSpmcRing: cross-process broadcast ring (one md-gw -> N strategies). The producer never
// reads consumer cursors, so a slow or dead strategy can never back-pressure market data.
// Consumers detect being lapped (OVERRUN) and resync. Same word-atomic seqlock-style protocol
// as memory::SpmcSequencedRing, but every cursor lives in SHM so it works across processes.
// ---------------------------------------------------------------------------------------------
class ShmSpmcRing {
public:
    static constexpr std::size_t kBlockSize = protocol::kBlockSize;
    static constexpr std::size_t kWordsPerSlot = kBlockSize / sizeof(uint64_t);
    static constexpr std::size_t kMaxSpanSlots = protocol::kMaxSpanSlots;

    struct Cursor {
        uint64_t next_slot{0};
        uint64_t epoch{1};
        uint64_t overruns{0};
    };

    [[nodiscard]] bool create(const char* name, std::size_t slot_capacity, uint64_t boot_epoch,
                              ShmBacking backing = ShmBacking::PosixShm) noexcept {
        if (!is_power_of_two(slot_capacity) || slot_capacity < 16) {
            return false;
        }
        const std::size_t bytes = slot_capacity * kBlockSize;
        if (bytes % os_page_size() != 0) {
            return false;
        }
        if (!region_.create(name, sizeof(ShmRingControl), bytes, true, backing)) {
            return false;
        }
        ctrl_ = reinterpret_cast<ShmRingControl*>(region_.header());
        detail::init_control(ctrl_, RingKind::SPMC_EVENTS, slot_capacity, boot_epoch, true);
        bind_locals();
        return true;
    }

    [[nodiscard]] AttachStatus attach(const char* name,
                                      ShmBacking backing = ShmBacking::PosixShm) noexcept {
        ShmRegion probe;
        if (!probe.attach(name, sizeof(ShmRingControl), false, backing)) {
            return AttachStatus::NOT_FOUND;
        }
        const AttachStatus st = detail::validate_control(
            reinterpret_cast<const ShmRingControl*>(probe.header()), RingKind::SPMC_EVENTS);
        if (st != AttachStatus::OK) {
            return st;
        }
        probe.unmap();
        if (!region_.attach(name, sizeof(ShmRingControl), true, backing)) {
            return AttachStatus::NOT_FOUND;
        }
        ctrl_ = reinterpret_cast<ShmRingControl*>(region_.header());
        bind_locals();
        return AttachStatus::OK;
    }

    [[nodiscard]] bool valid() const noexcept { return ctrl_ != nullptr; }
    [[nodiscard]] ShmRingControl* control() noexcept { return ctrl_; }

    [[nodiscard]] bool producer_bind(int32_t pid) noexcept {
        if (static_cast<ProducerState>(ctrl_->producer_state.load(std::memory_order_acquire)) ==
            ProducerState::FAULTED) {
            return false;
        }
        my_epoch_ = ctrl_->producer_epoch.load(std::memory_order_acquire);
        ctrl_->producer_pid.store(pid, std::memory_order_relaxed);
        ctrl_->producer_state.store(static_cast<uint32_t>(ProducerState::RUNNING),
                                    std::memory_order_release);
        return true;
    }

    template <typename EventT>
    bool publish(const EventT& evt) noexcept {
        static_assert(std::is_trivially_copyable_v<EventT>);
        static_assert(sizeof(EventT) == kBlockSize * EventT::kSlotCount);
        return publish_raw(&evt, EventT::kSlotCount);
    }

    bool publish_raw(const void* src, uint8_t slot_count) noexcept {
        if (LLTS_UNLIKELY(ctrl_->producer_epoch.load(std::memory_order_relaxed) != my_epoch_)) {
            ctrl_->fenced_writes.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        const uint64_t w = ctrl_->write_idx.load(std::memory_order_relaxed);
        const uint64_t next_w = w + slot_count;
        ctrl_->writing_idx.store(next_w, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        auto* words = reinterpret_cast<std::atomic<uint64_t>*>(region_.data());
        alignas(8) uint64_t tmp[kMaxSpanSlots * kWordsPerSlot];
        std::memcpy(tmp, src, static_cast<std::size_t>(slot_count) * kBlockSize);
        // Mirrored mapping: word_base + i may run past the end of the first half; it lands
        // in the mirror, i.e. the start of the ring.
        const std::size_t word_base = static_cast<std::size_t>(w & slot_mask_) * kWordsPerSlot;
        const std::size_t total = static_cast<std::size_t>(slot_count) * kWordsPerSlot;
        for (std::size_t i = 0; i < total; ++i) {
            words[word_base + i].store(tmp[i], std::memory_order_relaxed);
        }
        ctrl_->write_idx.store(next_w, std::memory_order_release);
        return true;
    }

    LLTS_FORCE_INLINE void heartbeat(uint64_t tsc) noexcept {
        ctrl_->heartbeat_tsc.store(tsc, std::memory_order_relaxed);
    }

    [[nodiscard]] Cursor cursor_at_latest() const noexcept {
        return Cursor{ctrl_->write_idx.load(std::memory_order_acquire),
                      ctrl_->producer_epoch.load(std::memory_order_acquire), 0};
    }

    [[nodiscard]] Cursor cursor_from_oldest() const noexcept {
        const uint64_t w = ctrl_->write_idx.load(std::memory_order_acquire);
        const uint64_t start = (w > slot_capacity_ / 2U) ? (w - slot_capacity_ / 2U) : 0U;
        return Cursor{start, ctrl_->producer_epoch.load(std::memory_order_acquire), 0};
    }

    void resync(Cursor& c) const noexcept {
        c.epoch = ctrl_->producer_epoch.load(std::memory_order_acquire);
        c.next_slot = ctrl_->write_idx.load(std::memory_order_acquire);
    }

    // Returns OK (event copied), QUEUE_EMPTY, OVERRUN (lapped; call resync) or EPOCH_CHANGED.
    [[nodiscard]] Status try_read(Cursor& c, void* dst, std::size_t max_bytes,
                                  std::size_t& out_bytes) const noexcept {
        const uint64_t ep = ctrl_->producer_epoch.load(std::memory_order_acquire);
        if (LLTS_UNLIKELY(ep != c.epoch)) {
            return Status::EPOCH_CHANGED;
        }
        const uint64_t committed = ctrl_->write_idx.load(std::memory_order_acquire);
        if (c.next_slot >= committed) {
            return Status::QUEUE_EMPTY;
        }
        if (LLTS_UNLIKELY(committed - c.next_slot > slot_capacity_)) {
            ++c.overruns;
            return Status::OVERRUN;
        }
        const auto* words = reinterpret_cast<const std::atomic<uint64_t>*>(region_.data());
        const std::size_t word_base = static_cast<std::size_t>(c.next_slot & slot_mask_) * kWordsPerSlot;
        alignas(8) uint64_t buf[kMaxSpanSlots * kWordsPerSlot];
        buf[0] = words[word_base + 0].load(std::memory_order_relaxed);
        buf[1] = words[word_base + 1].load(std::memory_order_relaxed);
        buf[2] = words[word_base + 2].load(std::memory_order_relaxed);
        protocol::EventHeader hdr{};
        std::memcpy(&hdr, buf, sizeof(hdr));
        const uint8_t sc = hdr.slot_count;
        const bool plausible = sc >= 1 && sc <= kMaxSpanSlots && hdr.schema_ver == protocol::kSchemaVersion;
        std::size_t bytes = 0;
        if (plausible) {
            bytes = static_cast<std::size_t>(sc) * kBlockSize;
            const std::size_t total = static_cast<std::size_t>(sc) * kWordsPerSlot;
            for (std::size_t i = 3; i < total; ++i) {
                buf[i] = words[word_base + i].load(std::memory_order_relaxed);
            }
        }
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint64_t writing_after = ctrl_->writing_idx.load(std::memory_order_relaxed);
        if (LLTS_UNLIKELY(writing_after - c.next_slot > slot_capacity_ || !plausible)) {
            ++c.overruns;
            return Status::OVERRUN;
        }
        if (LLTS_UNLIKELY(bytes > max_bytes)) {
            return Status::INVALID_ARG;
        }
        std::memcpy(dst, buf, bytes);
        out_bytes = bytes;
        c.next_slot += sc;
        return Status::OK;
    }

    uint64_t recover_after_producer_crash() noexcept {
        ctrl_->producer_state.store(static_cast<uint32_t>(ProducerState::FAULTED),
                                    std::memory_order_release);
        // A broadcast producer may have been mid-frame at write_idx; publish_raw only ever
        // touches slots >= write_idx and consumers never read past write_idx, so resetting
        // writing_idx is enough to close the frame.
        const uint64_t w = ctrl_->write_idx.load(std::memory_order_acquire);
        ctrl_->writing_idx.store(w, std::memory_order_release);
        const uint64_t ep = ctrl_->producer_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        ctrl_->producer_pid.store(0, std::memory_order_relaxed);
        ctrl_->producer_state.store(static_cast<uint32_t>(ProducerState::INIT),
                                    std::memory_order_release);
        return ep;
    }

private:
    void bind_locals() noexcept {
        slot_capacity_ = static_cast<std::size_t>(ctrl_->capacity);
        slot_mask_ = static_cast<std::size_t>(ctrl_->capacity_mask);
        my_epoch_ = ctrl_->producer_epoch.load(std::memory_order_acquire);
    }

    ShmRegion region_{};
    ShmRingControl* ctrl_{nullptr};
    std::size_t slot_capacity_{0};
    std::size_t slot_mask_{0};
    uint64_t my_epoch_{1};
};

// ---------------------------------------------------------------------------------------------
// ShmBytePipe: cross-process SPSC stream of variable-length byte records. Used as the
// simulated wire (multicast line / TCP session) between exchange-sim and the gateways so
// that the gateways still parse real MoldUDP64/ITCH, SoupBinTCP/OUCH and FIX bytes.
// Record = [u32 len][u32 tag][payload][pad to 8]. Mirrored mapping keeps records contiguous.
// ---------------------------------------------------------------------------------------------
class ShmBytePipe {
public:
    static constexpr std::size_t kRecordHeader = 8;

    [[nodiscard]] bool create(const char* name, std::size_t byte_capacity, uint64_t boot_epoch,
                              ShmBacking backing = ShmBacking::PosixShm) noexcept {
        if (!is_power_of_two(byte_capacity) || byte_capacity % os_page_size() != 0) {
            return false;
        }
        if (!region_.create(name, sizeof(ShmRingControl), byte_capacity, true, backing)) {
            return false;
        }
        ctrl_ = reinterpret_cast<ShmRingControl*>(region_.header());
        detail::init_control(ctrl_, RingKind::SPSC_BYTES, byte_capacity, boot_epoch, true);
        bind_locals();
        return true;
    }

    [[nodiscard]] AttachStatus attach(const char* name,
                                      ShmBacking backing = ShmBacking::PosixShm) noexcept {
        ShmRegion probe;
        if (!probe.attach(name, sizeof(ShmRingControl), false, backing)) {
            return AttachStatus::NOT_FOUND;
        }
        const AttachStatus st = detail::validate_control(
            reinterpret_cast<const ShmRingControl*>(probe.header()), RingKind::SPSC_BYTES);
        if (st != AttachStatus::OK) {
            return st;
        }
        probe.unmap();
        if (!region_.attach(name, sizeof(ShmRingControl), true, backing)) {
            return AttachStatus::NOT_FOUND;
        }
        ctrl_ = reinterpret_cast<ShmRingControl*>(region_.header());
        bind_locals();
        return AttachStatus::OK;
    }

    [[nodiscard]] bool valid() const noexcept { return ctrl_ != nullptr; }
    [[nodiscard]] ShmRingControl* control() noexcept { return ctrl_; }

    // Writer re-reads its cursor from SHM (needed when a restarted process takes over).
    void writer_resync() noexcept {
        cached_read_ = ctrl_->read_idx.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool write(const void* data, std::size_t len, uint32_t tag = 0) noexcept {
        const std::size_t rec = (kRecordHeader + len + 7U) & ~static_cast<std::size_t>(7U);
        if (len == 0 || rec > cap_ / 2U) {
            return false;
        }
        const uint64_t w = ctrl_->write_idx.load(std::memory_order_relaxed);
        if ((w - cached_read_) + rec > cap_) {
            cached_read_ = ctrl_->read_idx.load(std::memory_order_acquire);
            if ((w - cached_read_) + rec > cap_) {
                return false;
            }
        }
        uint8_t* p = region_.data() + static_cast<std::size_t>(w & mask_);
        const auto len32 = static_cast<uint32_t>(len);
        std::memcpy(p, &len32, 4);
        std::memcpy(p + 4, &tag, 4);
        std::memcpy(p + kRecordHeader, data, len);
        ctrl_->write_idx.store(w + rec, std::memory_order_release);
        return true;
    }

    // Zero-copy read of the next record. Returns nullptr if empty.
    [[nodiscard]] const uint8_t* peek(std::size_t& len, uint32_t& tag) noexcept {
        const uint64_t r = ctrl_->read_idx.load(std::memory_order_relaxed);
        if (r == cached_write_) {
            cached_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
            if (r == cached_write_) {
                return nullptr;
            }
        }
        const uint8_t* p = region_.data() + static_cast<std::size_t>(r & mask_);
        uint32_t len32 = 0;
        std::memcpy(&len32, p, 4);
        std::memcpy(&tag, p + 4, 4);
        len = len32;
        return p + kRecordHeader;
    }

    void consume(std::size_t len) noexcept {
        const std::size_t rec = (kRecordHeader + len + 7U) & ~static_cast<std::size_t>(7U);
        const uint64_t r = ctrl_->read_idx.load(std::memory_order_relaxed);
        ctrl_->read_idx.store(r + rec, std::memory_order_release);
    }

    [[nodiscard]] std::size_t used_bytes() const noexcept {
        return static_cast<std::size_t>(ctrl_->write_idx.load(std::memory_order_acquire) -
                                        ctrl_->read_idx.load(std::memory_order_acquire));
    }

    // ---- Phase 4 multi-record lending (zero-copy transport contract) ----
    // Bytes a record of `len` payload bytes occupies in the ring.
    [[nodiscard]] static constexpr std::size_t record_bytes(std::size_t len) noexcept {
        return (kRecordHeader + len + 7U) & ~static_cast<std::size_t>(7U);
    }
    [[nodiscard]] uint64_t read_pos() const noexcept { return ctrl_->read_idx.load(std::memory_order_relaxed); }
    // Absolute write cursor (bytes ever written). The writer uses it as a stream position: a reader
    // whose read_pos() reached it has consumed every record written before that point.
    [[nodiscard]] uint64_t write_pos() const noexcept { return ctrl_->write_idx.load(std::memory_order_acquire); }

    // Zero-copy read of the record at absolute position `pos` (read_pos() <= pos). Lets a consumer
    // hold several records at once; nothing is freed until release_to().
    [[nodiscard]] const uint8_t* peek_at(uint64_t pos, std::size_t& len, uint32_t& tag) noexcept {
        if (pos >= cached_write_) {
            cached_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
            if (pos >= cached_write_) {
                return nullptr;
            }
        }
        const uint8_t* p = region_.data() + static_cast<std::size_t>(pos & mask_);
        uint32_t len32 = 0;
        std::memcpy(&len32, p, 4);
        std::memcpy(&tag, p + 4, 4);
        len = len32;
        return p + kRecordHeader;
    }

    // Hand every record before absolute position `pos` back to the writer.
    void release_to(uint64_t pos) noexcept { ctrl_->read_idx.store(pos, std::memory_order_release); }

private:
    void bind_locals() noexcept {
        cap_ = static_cast<std::size_t>(ctrl_->capacity);
        mask_ = static_cast<std::size_t>(ctrl_->capacity_mask);
        cached_read_ = ctrl_->read_idx.load(std::memory_order_acquire);
        cached_write_ = ctrl_->write_idx.load(std::memory_order_acquire);
    }

    ShmRegion region_{};
    ShmRingControl* ctrl_{nullptr};
    std::size_t cap_{0};
    std::size_t mask_{0};
    uint64_t cached_read_{0};
    uint64_t cached_write_{0};
};

}  // namespace llts::ipc
