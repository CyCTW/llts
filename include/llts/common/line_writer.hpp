#pragma once

// Lines for a terminal, a pipe or a file that nobody may be reading. The caller never waits: a thread of its
// own writes. What does not fit into the buffer meanwhile is dropped and counted, and once lines get
// through again one of them says how many are missing.

#include <errno.h>
#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string_view>
#include <thread>
#include <vector>

namespace llts::common {

class LineWriter {
public:
    static constexpr std::size_t kLongest = 4096;  // a longer line is cut

    // Never destroyed: its thread may be stuck in write() when the process ends.
    static LineWriter& start(int fd, std::size_t bytes) { return *new LineWriter(fd, bytes); }
    LineWriter(const LineWriter&) = delete;
    LineWriter& operator=(const LineWriter&) = delete;

    // False: dropped. Allocates nothing. The lock is never held while anything is written.
    bool vprint(const char* fmt, va_list ap) noexcept {
        char line[kLongest + 1];
        const int n = std::vsnprintf(line, kLongest, fmt, ap);
        if (n < 0) {
            return false;
        }
        std::size_t len = std::min<std::size_t>(static_cast<std::size_t>(n), kLongest - 1);
        line[len++] = '\n';
        {
            const std::lock_guard lock(mutex_);
            tell_missing(len);
            if (missing_ != 0 || free() < len) {
                ++missing_;
                dropped_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            put({line, len});
        }
        wake_.notify_one();
        return true;
    }
    __attribute__((format(printf, 2, 3))) bool print(const char* fmt, ...) noexcept {
        va_list ap;
        va_start(ap, fmt);
        const bool ok = vprint(fmt, ap);
        va_end(ap);
        return ok;
    }

    [[nodiscard]] uint64_t dropped() const noexcept { return dropped_.load(std::memory_order_relaxed); }

    // Before the process ends: true once everything is written, false if that takes longer.
    bool flush(std::chrono::milliseconds longest) {
        std::unique_lock lock(mutex_);
        const auto until = std::chrono::steady_clock::now() + longest;
        if (missing_ != 0) {
            (void)empty_.wait_until(lock, until, [&] { return used_ == 0; });
            tell_missing(0);
            wake_.notify_one();
        }
        return empty_.wait_until(lock, until, [&] { return used_ == 0 && !writing_; });
    }

private:
    LineWriter(int fd, std::size_t bytes) : fd_(fd), buffer_(bytes) { std::thread([this] { run(); }).detach(); }

    [[nodiscard]] std::size_t free() const noexcept { return buffer_.size() - used_; }
    void put(std::string_view text) noexcept {
        for (const char c : text) {
            buffer_[(first_ + used_++) % buffer_.size()] = c;
        }
    }

    // Says how many lines are missing, if that and `more` bytes fit.
    void tell_missing(std::size_t more) noexcept {
        char note[96];
        const int n = missing_ == 0 ? 0
                                    : std::snprintf(note, sizeof(note), "[%llu line(s) are missing here: nobody was reading the output]\n",
                                                    static_cast<unsigned long long>(missing_));
        if (n > 0 && free() >= static_cast<std::size_t>(n) + more) {
            put({note, static_cast<std::size_t>(n)});
            missing_ = 0;
        }
    }

    void run() {
        std::array<char, 4096> part;
        std::unique_lock lock(mutex_);
        for (;;) {
            wake_.wait(lock, [&] { return used_ != 0; });
            const std::size_t n = std::min(part.size(), used_);
            for (std::size_t i = 0; i < n; ++i) {
                part[i] = buffer_[(first_ + i) % buffer_.size()];
            }
            first_ = (first_ + n) % buffer_.size();
            used_ -= n;
            writing_ = true;
            lock.unlock();
            write_all(part.data(), n);
            lock.lock();
            writing_ = false;
            if (used_ == 0) {
                empty_.notify_all();
            }
        }
    }

    // Waits for the reader as long as it takes. A reader that is gone for good loses the text.
    void write_all(const char* p, std::size_t n) const noexcept {
        while (n != 0) {
            const ssize_t w = ::write(fd_, p, n);
            if (w > 0) {
                p += w;
                n -= static_cast<std::size_t>(w);
            } else if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                pollfd ready{fd_, POLLOUT, 0};
                (void)::poll(&ready, 1, 1000);
            } else if (w == 0 || errno != EINTR) {
                return;
            }
        }
    }

    const int fd_;
    std::mutex mutex_;
    std::condition_variable wake_, empty_;
    std::vector<char> buffer_;
    std::size_t first_{0}, used_{0};
    uint64_t missing_{0};  // dropped since the last line that got in
    bool writing_{false};
    std::atomic<uint64_t> dropped_{0};
};

}  // namespace llts::common
