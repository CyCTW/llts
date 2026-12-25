#pragma once

// Nothing a test starts or writes outlives it, however it ends: a failed check, a crash, SIGKILL, the time
// limit of ctest, Ctrl-C.
//   * Nodes shut themselves down when the test process is gone (LLTS_NODE_EXIT_WITH).
//   * run_dir() is below <directory of the test>/test-run, so no other workspace uses or removes it.
//   * A small process outside the process tree of the test (llts_test_guard.cpp) waits until the test and all
//     its children are gone, ends what does not stop, and removes the directory and the shared memory. If the
//     test did not pass it keeps a limited part in <directory of the test>/test-failures/<name of the test>.

#include <fcntl.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif

#include "llts/common/process_identity.hpp"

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

class Leftovers {
public:
    static Leftovers& get() {
        static Leftovers l;
        return l;
    }

    // Nodes started from here on follow this process.
    static void nodes_follow_me() {
        ::setenv("LLTS_NODE_EXIT_WITH", common::ProcessIdentity::of(::getpid()).text().c_str(), 1);
    }

    // A directory for this test process; `name` tells several apart. Not created here.
    std::string run_dir(const std::string& name) {
        start();
        return root_ + "/" + name;
    }
    void node(const std::string& tag) { tell("tag " + tag); }
    void process(pid_t pid) {
        const auto id = common::ProcessIdentity::of(pid);
        if (id.started != 0) {
            tell("pid " + id.text());
        }
    }

    // The end of a test program that got there.
    void finish(bool passed) {
        if (to_guard_ < 0) {
            return;
        }
        if (passed) {
            tell("passed");
            std::error_code ec;
            std::filesystem::remove_all(root_, ec);
        } else {
            std::printf("what the nodes wrote (up to 64 MB) is kept in %s\n", kept_.c_str());
            std::fflush(stdout);
        }
    }

private:
    void tell(const std::string& what) {
        start();
        const std::string line = what + "\n";
        if (::write(to_guard_, line.data(), line.size()) != static_cast<ssize_t>(line.size())) {
            give_up("cannot reach the guard");
        }
    }

    // Without the guard a test could fill the disk: do not run.
    [[noreturn]] static void give_up(const char* why) {
        std::fprintf(stderr, "[FAIL] leftovers.hpp: %s\n", why);
        std::exit(3);
    }

    void start() {
        if (to_guard_ >= 0) {
            return;
        }
        nodes_follow_me();
        std::error_code ec;
        const std::filesystem::path self = std::filesystem::canonical(self_path(), ec);
        const std::filesystem::path runs = self.parent_path() / "test-run";
        std::filesystem::create_directories(runs, ec);
        root_ = (runs / (self.filename().string() + "-" + std::to_string(::getpid()) + "-XXXXXX")).string();
        if (::mkdtemp(root_.data()) == nullptr) {
            give_up("cannot create a run directory");
        }
        kept_ = (self.parent_path() / "test-failures" / self.filename()).string();

        // Every child inherits the end to write to: the guard reads the end of the file when all are gone.
        int fd[2];
        if (::pipe(fd) != 0 || ::fcntl(fd[0], F_SETFD, FD_CLOEXEC) != 0) {
            give_up("pipe");
        }
        posix_spawn_file_actions_t files;
        ::posix_spawn_file_actions_init(&files);
        ::posix_spawn_file_actions_adddup2(&files, fd[0], 0);
        ::posix_spawn_file_actions_addclose(&files, fd[1]);
        ::posix_spawn_file_actions_addopen(&files, 1, "/dev/null", O_WRONLY, 0);  // ctest waits for its end
        ::posix_spawn_file_actions_addopen(&files, 2, "/dev/null", O_WRONLY, 0);
        posix_spawnattr_t attr;
        ::posix_spawnattr_init(&attr);
        ::posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETSID);  // Ctrl-C does not reach it
        std::string guard = (self.parent_path() / "llts_test_guard").string();
        std::string owner = common::ProcessIdentity::of(::getpid()).text();
        char* argv[] = {guard.data(), owner.data(), root_.data(), kept_.data(), nullptr};
        pid_t pid = 0;
        const int rc = ::posix_spawn(&pid, guard.c_str(), &files, &attr, argv, environ);
        ::posix_spawn_file_actions_destroy(&files);
        ::posix_spawnattr_destroy(&attr);
        ::close(fd[0]);
        int st = 0;
        if (rc != 0 || ::waitpid(pid, &st, 0) != pid || st != 0) {  // it goes on in the background
            std::filesystem::remove(root_, ec);
            give_up("cannot start llts_test_guard (build that target)");
        }
        to_guard_ = fd[1];
    }

    int to_guard_{-1};
    std::string root_, kept_;
};

inline std::string run_dir(const std::string& name) { return Leftovers::get().run_dir(name); }

}  // namespace llts::test
