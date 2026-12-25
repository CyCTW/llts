#pragma once

// Helpers for multi-process tests: re-exec the current test binary in a child role
// (posix_spawn instead of fork, so sanitizer runtimes start cleanly in every child).

#include <signal.h>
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

#include "tests/leftovers.hpp"

namespace llts::test {

// own_group: like a command typed into a terminal, kill(-pid, SIGINT) is Ctrl-C.
// output: where stdout and stderr go, -1: where those of the test go.
inline pid_t spawn_exe(const std::string& exe, const std::vector<std::string>& args, bool own_group = false, int output = -1) {
    std::vector<char*> argv;
    argv.push_back(const_cast<char*>(exe.c_str()));
    for (const auto& a : args) {
        argv.push_back(const_cast<char*>(a.c_str()));
    }
    argv.push_back(nullptr);
    for (std::size_t i = 0; i + 1 < args.size(); ++i) {
        if (args[i] == "--tag") {
            Leftovers::get().node(args[i + 1]);
        }
    }
    posix_spawnattr_t attr;
    ::posix_spawnattr_init(&attr);
    if (own_group) {
        sigset_t usual;  // regression.sh starts ctest with SIGINT ignored
        sigemptyset(&usual);
        sigaddset(&usual, SIGINT);
        ::posix_spawnattr_setsigdefault(&attr, &usual);
        ::posix_spawnattr_setpgroup(&attr, 0);
        ::posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_SETSIGDEF);
    }
    posix_spawn_file_actions_t files;
    ::posix_spawn_file_actions_init(&files);
    if (output >= 0) {
        ::posix_spawn_file_actions_adddup2(&files, output, STDOUT_FILENO);
        ::posix_spawn_file_actions_adddup2(&files, output, STDERR_FILENO);
    }
    pid_t pid = 0;
    const int rc = ::posix_spawn(&pid, exe.c_str(), &files, &attr, argv.data(), environ);
    ::posix_spawn_file_actions_destroy(&files);
    ::posix_spawnattr_destroy(&attr);
    if (rc != 0) {
        return -1;
    }
    Leftovers::get().process(pid);
    return pid;
}

// `usual` options and `wanted` ones. A node refuses an option that is given twice with different values, so
// what is wanted replaces the usual (`--strategy 0=...` only the one of strategy 0).
inline std::vector<std::string> with_options(std::vector<std::string> usual, const std::vector<std::string>& wanted) {
    const auto key = [](const std::vector<std::string>& v, std::size_t i) {
        return v[i] == "--strategy" && i + 1 < v.size() ? v[i] + v[i + 1].substr(0, v[i + 1].find('=')) : v[i];
    };
    for (std::size_t w = 0; w < wanted.size(); ++w) {
        for (std::size_t i = 0; wanted[w].starts_with("--") && i + 1 < usual.size(); ++i) {
            if (usual[i].starts_with("--") && key(usual, i) == key(wanted, w)) {
                usual.erase(usual.begin() + static_cast<std::ptrdiff_t>(i), usual.begin() + static_cast<std::ptrdiff_t>(i) + 2);
                break;
            }
        }
    }
    usual.insert(usual.end(), wanted.begin(), wanted.end());
    return usual;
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
