#pragma once

// Helpers for multi-process tests: re-exec the current test binary in a child role
// (posix_spawn instead of fork, so sanitizer runtimes start cleanly in every child).

#include <spawn.h>
#if defined(__APPLE__)
#include <sys/proc.h>
#include <sys/sysctl.h>
#endif
#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif

extern char** environ;

namespace llts::test {

inline std::string self_path() {
#if defined(__APPLE__)
    char buf[4096];
    uint32_t sz = sizeof(buf);
    if (_NSGetExecutablePath(buf, &sz) == 0) {
        return buf;
    }
#elif defined(__linux__)
    char buf[4096];
    const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n > 0) {
        buf[n] = '\0';
        return buf;
    }
#endif
    return {};
}

inline pid_t spawn_exe(const std::string& exe, const std::vector<std::string>& args) {
    std::vector<char*> argv;
    argv.push_back(const_cast<char*>(exe.c_str()));
    for (const auto& a : args) {
        argv.push_back(const_cast<char*>(a.c_str()));
    }
    argv.push_back(nullptr);
    pid_t pid = 0;
    if (::posix_spawn(&pid, exe.c_str(), nullptr, nullptr, argv.data(), environ) != 0) {
        return -1;
    }
    return pid;
}

inline pid_t spawn_self(const std::vector<std::string>& args) { return spawn_exe(self_path(), args); }

// SIGSTOP takes effect some time after kill() returned.
inline bool is_stopped(pid_t pid) {
#if defined(__APPLE__)
    int mib[] = {CTL_KERN, KERN_PROC, KERN_PROC_PID, pid};
    kinfo_proc info{};
    std::size_t n = sizeof(info);
    return ::sysctl(mib, 4, &info, &n, nullptr, 0) == 0 && n == sizeof(info) && info.kp_proc.p_stat == SSTOP;
#else
    std::FILE* f = std::fopen(("/proc/" + std::to_string(pid) + "/stat").c_str(), "r");
    char state = 0;
    const bool read = f != nullptr && std::fscanf(f, "%*d (%*[^)]) %c", &state) == 1;
    if (f != nullptr) {
        std::fclose(f);
    }
    return read && state == 'T';
#endif
}

inline int wait_exit(pid_t pid) {
    int st = 0;
    if (::waitpid(pid, &st, 0) != pid) {
        return -1;
    }
    return WIFEXITED(st) ? WEXITSTATUS(st) : 128 + (WIFSIGNALED(st) ? WTERMSIG(st) : 0);
}

}  // namespace llts::test
