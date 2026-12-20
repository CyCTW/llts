#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "llts/common/platform.hpp"
#include "llts/memory/mirrored_buffer.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::memory {

// Non-blocking Single-Producer, Multi-Consumer (SPMC) sequenced ring supporting
// variable-slot (1..4 x 64B blocks) canonical events over a Magic Ring Buffer.
//
// Properties:
// - Producer NEVER blocks or reads consumer cursors (zero backpressure).
// - Multiple read-only consumers maintain independent cursors and share the ring
//   cache lines strictly in read-only MESI Shared state.
// - Slow consumers detect overrun cleanly (Status::OVERRUN) and can resync via
//   seek_to_latest() without tearing or undefined behavior.
// - Uses atomic 64-bit word slots + seq_cst fences around writing_cursor_ so that
//   even lapped concurrent reads are 100% data-race-free under C++23 and TSan on ARM64.
class SpmcSequencedRing {
public:
    static constexpr std::size_t kBlockSize = protocol::kBlockSize;
    static constexpr std::size_t kWordsPerSlot = kBlockSize / sizeof(uint64_t);
    static constexpr std::size_t kMaxSpanSlots = protocol::kMaxSpanSlots;

    static_assert(sizeof(std::atomic<uint64_t>) == sizeof(uint64_t));
    static_assert(std::atomic<uint64_t>::is_always_lock_free);

    struct ConsumerCursor {
        uint64_t next_slot{0};
        uint64_t epoch{1};
        uint64_t overrun_count{0};
    };

    explicit SpmcSequencedRing(std::size_t slot_capacity = 1024,
                               bool prefer_mirrored = true) noexcept {
        (void)init(slot_capacity, prefer_mirrored);
    }

    SpmcSequencedRing(const SpmcSequencedRing&) = delete;
    SpmcSequencedRing& operator=(const SpmcSequencedRing&) = delete;

    [[nodiscard]] bool init(std::size_t slot_capacity, bool prefer_mirrored = true) noexcept {
        if (!is_power_of_two(slot_capacity) || slot_capacity < 16) {
            return false;
        }
        const std::size_t byte_size = slot_capacity * kBlockSize;
        if (!storage_.init(byte_size, prefer_mirrored)) {
            return false;
        }
        slot_capacity_ = slot_capacity;
        slot_mask_ = slot_capacity - 1;
        writing_slot_.store(0, std::memory_order_relaxed);
        committed_slot_.store(0, std::memory_order_relaxed);
        producer_epoch_.store(1, std::memory_order_relaxed);
        return true;
    }

    [[nodiscard]] bool valid() const noexcept { return storage_.valid(); }
    [[nodiscard]] bool is_mirrored() const noexcept { return storage_.is_mirrored(); }
    [[nodiscard]] std::size_t slot_capacity() const noexcept { return slot_capacity_; }
    [[nodiscard]] uint64_t schema_hash() const noexcept { return schema_hash_; }

    [[nodiscard]] uint64_t producer_epoch() const noexcept {
        return producer_epoch_.load(std::memory_order_acquire);
    }

    // Called when a restarted producer takes ownership of the SHM ring.
    uint64_t bump_producer_epoch() noexcept {
        const uint64_t cur = committed_slot_.load(std::memory_order_relaxed);
        writing_slot_.store(cur, std::memory_order_release);
        return producer_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
    }

    [[nodiscard]] ConsumerCursor make_consumer_from_start() const noexcept {
        return ConsumerCursor{
            .next_slot = 0,
            .epoch = producer_epoch_.load(std::memory_order_acquire),
            .overrun_count = 0,
        };
    }

    [[nodiscard]] ConsumerCursor make_consumer_at_latest() const noexcept {
        return ConsumerCursor{
            .next_slot = committed_slot_.load(std::memory_order_acquire),
            .epoch = producer_epoch_.load(std::memory_order_acquire),
            .overrun_count = 0,
        };
    }

    void seek_to_latest(ConsumerCursor& cursor) const noexcept {
        cursor.epoch = producer_epoch_.load(std::memory_order_acquire);
        cursor.next_slot = committed_slot_.load(std::memory_order_acquire);
    }

    // Publish an event unconditionally (never blocks).
    template <typename EventT>
    void publish(const EventT& evt) noexcept {
        static_assert(std::is_trivially_copyable_v<EventT>);
        static_assert(sizeof(EventT) == kBlockSize * EventT::kSlotCount);
        static_assert(EventT::kSlotCount >= 1 && EventT::kSlotCount <= kMaxSpanSlots);
        publish_raw(&evt, EventT::kSlotCount);
    }

    void publish_raw(const void* src, uint8_t slot_count) noexcept {
        uint64_t w = committed_slot_.load(std::memory_order_relaxed);
        const std::size_t idx = static_cast<std::size_t>(w & slot_mask_);
        const std::size_t tail_room = slot_capacity_ - idx;

        std::size_t padding_slots = 0;
        if (!storage_.is_mirrored() && tail_room < slot_count) {
            padding_slots = tail_room;
        }

        const uint64_t next_w = w + padding_slots + slot_count;

        // Announce intent to write up to `next_w` BEFORE modifying slot payloads.
        // Full fence ensures readers checking `writing_slot_` AFTER reading
        // payloads are guaranteed to see `next_w` if any slot could have been overwritten.
        writing_slot_.store(next_w, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);

        auto* words = reinterpret_cast<std::atomic<uint64_t>*>(storage_.data());

        if (LLTS_UNLIKELY(padding_slots > 0)) {
            protocol::PaddingEvent pad{};
            pad.header = protocol::EventHeader{
                .seq = 0,
                .ts_ns = 0,
                .type = static_cast<uint16_t>(protocol::EventType::PADDING),
                .flags = protocol::FLAG_PADDING,
                .src_id = 0,
                .schema_ver = protocol::kSchemaVersion,
                .slot_count = static_cast<uint8_t>(padding_slots),
            };
            uint64_t pad_words[kWordsPerSlot];
            std::memcpy(pad_words, &pad, kBlockSize);
            const std::size_t pad_word_base = idx * kWordsPerSlot;
            for (std::size_t i = 0; i < kWordsPerSlot; ++i) {
                words[pad_word_base + i].store(pad_words[i], std::memory_order_relaxed);
            }
            w += padding_slots;
        }

        const std::size_t data_idx = static_cast<std::size_t>(w & slot_mask_);
        const std::size_t total_words = static_cast<std::size_t>(slot_count) * kWordsPerSlot;
        alignas(8) uint64_t tmp[kMaxSpanSlots * kWordsPerSlot];
        std::memcpy(tmp, src, static_cast<std::size_t>(slot_count) * kBlockSize);

        const std::size_t word_base = data_idx * kWordsPerSlot;
        for (std::size_t i = 0; i < total_words; ++i) {
            words[word_base + i].store(tmp[i], std::memory_order_relaxed);
        }

        // Release-publish the completed frame so consumers acquiring committed_slot_
        // observe all payload stores.
        committed_slot_.store(next_w, std::memory_order_release);
    }

    // Non-blocking read of the next event for `cursor`.
    // Returns:
    //   Status::OK            — event copied into `dst` (`out_bytes` set), cursor advanced.
    //   Status::QUEUE_EMPTY   — caught up to producer.
    //   Status::OVERRUN       — producer lapped this consumer; caller should resync via seek_to_latest().
    //   Status::EPOCH_CHANGED — producer restarted; caller should resync.
    [[nodiscard]] Status try_read(ConsumerCursor& cursor,
                                  void* dst,
                                  std::size_t max_bytes,
                                  std::size_t& out_bytes) const noexcept {
        const uint64_t ep = producer_epoch_.load(std::memory_order_acquire);
        if (LLTS_UNLIKELY(ep != cursor.epoch)) {
            return Status::EPOCH_CHANGED;
        }

        while (true) {
            const uint64_t committed = committed_slot_.load(std::memory_order_acquire);
            if (cursor.next_slot >= committed) {
                return Status::QUEUE_EMPTY;
            }
            if (LLTS_UNLIKELY((committed - cursor.next_slot) > slot_capacity_)) {
                ++cursor.overrun_count;
                return Status::OVERRUN;
            }

            // Pre-check whether producer has already begun overwriting our target slot.
            const uint64_t writing_before = writing_slot_.load(std::memory_order_acquire);
            if (LLTS_UNLIKELY((writing_before - cursor.next_slot) > slot_capacity_)) {
                ++cursor.overrun_count;
                return Status::OVERRUN;
            }

            const auto* words = reinterpret_cast<const std::atomic<uint64_t>*>(storage_.data());
            const std::size_t idx = static_cast<std::size_t>(cursor.next_slot & slot_mask_);
            const std::size_t word_base = idx * kWordsPerSlot;

            // Read first 3 words (24B EventHeader).
            uint64_t hdr_words[3];
            hdr_words[0] = words[word_base + 0].load(std::memory_order_relaxed);
            hdr_words[1] = words[word_base + 1].load(std::memory_order_relaxed);
            hdr_words[2] = words[word_base + 2].load(std::memory_order_relaxed);

            protocol::EventHeader hdr{};
            std::memcpy(&hdr, hdr_words, sizeof(hdr));

            // Validate header plausibility before copying remaining words.
            const uint8_t sc = hdr.slot_count;
            const bool is_padding =
                (hdr.type == static_cast<uint16_t>(protocol::EventType::PADDING));
            const bool plausible =
                (hdr.schema_ver == protocol::kSchemaVersion) &&
                (is_padding ? (sc >= 1 && sc <= kMaxSpanSlots)
                            : (sc >= 1 && sc <= kMaxSpanSlots));

            alignas(8) uint64_t buf[kMaxSpanSlots * kWordsPerSlot];
            std::size_t bytes = 0;

            if (plausible && !is_padding) {
                bytes = static_cast<std::size_t>(sc) * kBlockSize;
                if (LLTS_UNLIKELY(bytes > max_bytes)) {
                    // Could be corrupted due to concurrent lap; verify below before erroring.
                } else {
                    buf[0] = hdr_words[0];
                    buf[1] = hdr_words[1];
                    buf[2] = hdr_words[2];
                    const std::size_t total_words = static_cast<std::size_t>(sc) * kWordsPerSlot;
                    for (std::size_t i = 3; i < total_words; ++i) {
                        buf[i] = words[word_base + i].load(std::memory_order_relaxed);
                    }
                }
            }

            // Post-read verification: full fence prevents any payload load above from
            // reordering past the writing_slot_ check below.
            std::atomic_thread_fence(std::memory_order_seq_cst);
            const uint64_t writing_after = writing_slot_.load(std::memory_order_relaxed);
            const uint64_t ep_after = producer_epoch_.load(std::memory_order_relaxed);

            if (LLTS_UNLIKELY(ep_after != cursor.epoch)) {
                return Status::EPOCH_CHANGED;
            }
            if (LLTS_UNLIKELY((writing_after - cursor.next_slot) > slot_capacity_)) {
                ++cursor.overrun_count;
                return Status::OVERRUN;
            }
            if (LLTS_UNLIKELY(!plausible)) {
                ++cursor.overrun_count;
                return Status::OVERRUN;
            }

            if (LLTS_UNLIKELY(is_padding)) {
                cursor.next_slot += sc;
                continue;
            }
            if (LLTS_UNLIKELY(bytes > max_bytes)) {
                return Status::INVALID_ARG;
            }

            std::memcpy(dst, buf, bytes);
            out_bytes = bytes;
            cursor.next_slot += sc;
            return Status::OK;
        }
    }

    [[nodiscard]] uint64_t committed_slot() const noexcept {
        return committed_slot_.load(std::memory_order_acquire);
    }

private:
    MirroredRingBuffer storage_{};
    std::size_t slot_capacity_{0};
    std::size_t slot_mask_{0};
    uint64_t schema_hash_{protocol::kSchemaHash};

    alignas(kCacheLineSize) std::atomic<uint64_t> writing_slot_{0};
    std::atomic<uint64_t> committed_slot_{0};
    std::atomic<uint64_t> producer_epoch_{1};
};

}  // namespace llts::memory
