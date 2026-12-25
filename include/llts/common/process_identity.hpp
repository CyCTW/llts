#pragma once

#include <sys/types.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <string>

#if defined(__APPLE__)
#include <sys/proc.h>
#include <sys/sysctl.h>
#endif

namespace llts::common {

// When process `pid` started, 0 if there is none (or only its zombie). The system gives a pid out again
// after a while: pid and start time together name one process.
[[nodiscard]] inline uint64_t process_start_time(pid_t pid) noexcept {
    if (pid <= 0) {
        return 0;
    }
#if defined(__APPLE__)
    int mib[] = {CTL_KERN, KERN_PROC, KERN_PROC_PID, pid};
    kinfo_proc info{};
    std::size_t n = sizeof(info);
    if (::sysctl(mib, 4, &info, &n, nullptr, 0) != 0 || n != sizeof(info) || info.kp_proc.p_stat == SZOMB) {
        return 0;
    }
    return static_cast<uint64_t>(info.kp_proc.p_starttime.tv_sec) * 1'000'000ULL +
           static_cast<uint64_t>(info.kp_proc.p_starttime.tv_usec);
#else
    char path[64];
    std::snprintf(path, sizeof(path), "/proc/%d/stat", static_cast<int>(pid));
    std::FILE* f = std::fopen(path, "r");
    if (f == nullptr) {
        return 0;
    }
    char state = 0;
    unsigned long long start = 0;
    // pid (name) state, then 18 fields, then the start time
    const int n = std::fscanf(f, "%*d (%*[^)]) %c %*d %*d %*d %*d %*d %*u %*u %*u %*u %*u %*u %*u %*d %*d %*d %*d %*d %*d %llu",
                              &state, &start);
    std::fclose(f);
    return n == 2 && state != 'Z' ? start : 0;
#endif
}

struct ProcessIdentity {
    pid_t pid{0};
    uint64_t started{0};

    [[nodiscard]] static ProcessIdentity of(pid_t p) noexcept { return {p, process_start_time(p)}; }
    [[nodiscard]] bool running() const noexcept { return started != 0 && process_start_time(pid) == started; }

    // "PID:START", or "PID" for the process that has that pid now.
    [[nodiscard]] std::string text() const { return std::to_string(pid) + ":" + std::to_string(started); }
    [[nodiscard]] static bool parse(const char* s, ProcessIdentity& out) noexcept {
        int p = 0;
        unsigned long long t = 0;
        char rest = 0;
        const int n = std::sscanf(s, "%d:%llu%c", &p, &t, &rest);
        if (p <= 0 || (n != 2 && !(n == 1 && std::to_string(p) == s))) {
            return false;
        }
        out = n == 2 ? ProcessIdentity{p, t} : of(p);
        return true;
    }
};

}  // namespace llts::common
