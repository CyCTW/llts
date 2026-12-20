#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <type_traits>

#include "llts/common/platform.hpp"
#include "llts/memory/spsc_ring.hpp"

namespace llts::telemetry {

enum class LogLevel : uint8_t {
    TRACE = 0,
    DEBUG = 1,
    INFO = 2,
    WARN = 3,
    ERROR = 4,
    FATAL = 5,
};

[[nodiscard]] inline constexpr const char* log_level_name(LogLevel lvl) noexcept {
    switch (lvl) {
        case LogLevel::TRACE: return "TRACE";
        case LogLevel::DEBUG: return "DEBUG";
        case LogLevel::INFO: return "INFO";
        case LogLevel::WARN: return "WARN";
        case LogLevel::ERROR: return "ERROR";
        case LogLevel::FATAL: return "FATAL";
    }
    return "UNKNOWN";
}

// Fixed 64-byte binary log entry pushed on the hot path (zero formatting, zero alloc).
struct alignas(64) LogRecord {
    uint64_t ts_ns{0};
    uint64_t arg0{0};
    uint64_t arg1{0};
    uint64_t arg2{0};
    uint64_t arg3{0};
    const char* fmt{nullptr};
    uint32_t seq{0};
    uint16_t tag{0};
    uint8_t level{0};
    uint8_t arg_count{0};
    int64_t extra{0};
};
static_assert(sizeof(LogRecord) == 64);
static_assert(std::is_trivially_copyable_v<LogRecord>);

// Non-blocking asynchronous binary logger.
// Hot path pushes a 64B POD LogRecord into an SPSC ring buffer and never blocks.
// Background consumer thread drains the ring and formats records to a FILE* or sink callback.
template <std::size_t RingCapacity = 4096>
class AsyncBinaryLogger {
public:
    using SinkCallback = void (*)(const LogRecord&, void* user_ctx) noexcept;

    explicit AsyncBinaryLogger(FILE* output = nullptr,
                               SinkCallback custom_sink = nullptr,
                               void* custom_ctx = nullptr) noexcept
        : output_(output), custom_sink_(custom_sink), custom_ctx_(custom_ctx) {}

    ~AsyncBinaryLogger() noexcept { stop(); }

    AsyncBinaryLogger(const AsyncBinaryLogger&) = delete;
    AsyncBinaryLogger& operator=(const AsyncBinaryLogger&) = delete;

    void start() noexcept {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }
        stop_requested_.store(false, std::memory_order_release);
        worker_ = std::thread([this]() noexcept { worker_loop(); });
    }

    void stop() noexcept {
        if (!running_.load(std::memory_order_acquire)) {
            return;
        }
        stop_requested_.store(true, std::memory_order_release);
        if (worker_.joinable()) {
            worker_.join();
        }
        running_.store(false, std::memory_order_release);
    }

    // Hot-path log call: zero dynamic allocation, zero formatting, never blocks.
    LLTS_FORCE_INLINE bool log(LogLevel level,
                               uint16_t tag,
                               uint64_t ts_ns,
                               const char* fmt,
                               uint64_t a0 = 0,
                               uint64_t a1 = 0,
                               uint64_t a2 = 0,
                               uint64_t a3 = 0,
                               uint8_t arg_count = 0,
                               int64_t extra = 0) noexcept {
        const LogRecord rec{
            .ts_ns = ts_ns,
            .arg0 = a0,
            .arg1 = a1,
            .arg2 = a2,
            .arg3 = a3,
            .fmt = fmt,
            .seq = next_seq_++,
            .tag = tag,
            .level = static_cast<uint8_t>(level),
            .arg_count = arg_count,
            .extra = extra,
        };
        if (LLTS_LIKELY(ring_.try_push(rec))) {
            enqueued_.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        dropped_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    // Wait until background thread has processed all records enqueued so far.
    void flush_wait() const noexcept {
        const uint64_t target = enqueued_.load(std::memory_order_acquire);
        while (processed_.load(std::memory_order_acquire) < target &&
               running_.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    [[nodiscard]] uint64_t enqueued_count() const noexcept {
        return enqueued_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t processed_count() const noexcept {
        return processed_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t dropped_count() const noexcept {
        return dropped_.load(std::memory_order_acquire);
    }

private:
    void handle_record(const LogRecord& rec) noexcept {
        if (custom_sink_ != nullptr) {
            custom_sink_(rec, custom_ctx_);
        } else if (output_ != nullptr) {
            const char* lvl = log_level_name(static_cast<LogLevel>(rec.level));
            const char* fmt = (rec.fmt != nullptr) ? rec.fmt : "";
            std::fprintf(output_,
                         "[%llu][%s][seq=%u][tag=%u] %s | a0=%llu a1=%llu a2=%llu a3=%llu extra=%lld\n",
                         static_cast<unsigned long long>(rec.ts_ns),
                         lvl,
                         rec.seq,
                         rec.tag,
                         fmt,
                         static_cast<unsigned long long>(rec.arg0),
                         static_cast<unsigned long long>(rec.arg1),
                         static_cast<unsigned long long>(rec.arg2),
                         static_cast<unsigned long long>(rec.arg3),
                         static_cast<long long>(rec.extra));
        }
        processed_.fetch_add(1, std::memory_order_release);
    }

    void worker_loop() noexcept {
        LogRecord rec{};
        uint32_t idle_spins = 0;
        while (true) {
            bool drained_any = false;
            while (ring_.try_pop(rec)) {
                handle_record(rec);
                drained_any = true;
            }
            if (drained_any) {
                idle_spins = 0;
                continue;
            }
            if (stop_requested_.load(std::memory_order_acquire)) {
                // Final drain before exiting.
                while (ring_.try_pop(rec)) {
                    handle_record(rec);
                }
                if (output_ != nullptr) {
                    std::fflush(output_);
                }
                break;
            }
            if (++idle_spins < 64) {
                cpu_relax();
            } else {
                std::this_thread::yield();
            }
        }
    }

    memory::SpscRingBuffer<LogRecord, RingCapacity> ring_{};
    FILE* output_{nullptr};
    SinkCallback custom_sink_{nullptr};
    void* custom_ctx_{nullptr};
    uint32_t next_seq_{1};

    alignas(kCacheLineSize) std::atomic<uint64_t> enqueued_{0};
    alignas(kCacheLineSize) std::atomic<uint64_t> processed_{0};
    std::atomic<uint64_t> dropped_{0};
    std::atomic<bool> running_{false};
    std::atomic<bool> stop_requested_{false};
    std::thread worker_{};
};

}  // namespace llts::telemetry
