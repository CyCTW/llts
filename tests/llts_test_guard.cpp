// Cleans up after one test process (see leftovers.hpp):
//
//   llts_test_guard PID:START RUN_DIR KEEP_DIR     < pipe from the test
//
// The test and every process it started hold the other end of the pipe; the end of the file means they are all
// gone. Lines: "tag HEX" a node, "pid PID:START" a child, "passed" keep nothing.
//
//   LLTS_TEST_MAX_MB       the test is killed when its directory grows beyond this (default 4096, 0 = no limit)
//   LLTS_TEST_MAX_SECONDS  or when it runs longer (default 3600, 0 = no limit)
//
// Only processes this test has started are ended, by pid, after checking that the pid is still theirs.

#include <poll.h>
#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "llts/common/process_identity.hpp"
#include "llts/supervisor/node_shm.hpp"

namespace {

using namespace llts;
namespace fs = std::filesystem;
using common::ProcessIdentity;
using Clock = std::chrono::steady_clock;

constexpr uint64_t kKeepBytes = 64ULL << 20U;
constexpr uint64_t kKeepOfOneLog = 4ULL << 20U;
// A node shuts down within 3 s once it notices; a sanitizer on a busy machine takes longer.
constexpr std::chrono::seconds kGrace{20};

uint64_t limit(const char* env, uint64_t otherwise) {
    const char* v = std::getenv(env);
    return v != nullptr && *v != 0 ? std::strtoull(v, nullptr, 10) : otherwise;
}

std::string command_line(pid_t pid) {
    std::string out;
    if (FILE* f = ::popen(("ps -ww -p " + std::to_string(pid) + " -o command=").c_str(), "r"); f != nullptr) {
        char buf[1024];
        while (std::fgets(buf, sizeof(buf), f) != nullptr) {
            out += buf;
        }
        (void)::pclose(f);
    }
    return out;
}

struct File {
    fs::path path;
    uint64_t bytes{0};
    fs::file_time_type written{};
    int rank{0};
};

std::vector<File> files_below(const fs::path& dir) {
    std::vector<File> out;
    std::error_code ec;
    for (fs::recursive_directory_iterator it(dir, ec), end; !ec && it != end; it.increment(ec)) {
        std::error_code e;
        if (it->is_symlink(e) || !it->is_regular_file(e)) {
            continue;
        }
        const std::string p = it->path().string();
        // Logs first, then what the core recorded, then the market data.
        const int rank = p.find("/market/") != std::string::npos                                               ? 2
                         : p.find("/journal/") != std::string::npos || p.find("/snapshot/") != std::string::npos ? 1
                                                                                                                 : 0;
        const auto bytes = it->file_size(e);
        out.push_back({it->path(), e ? 0 : bytes, it->last_write_time(e), rank});
    }
    return out;
}

uint64_t size_of(const std::vector<File>& files) {
    uint64_t n = 0;
    for (const File& f : files) {
        n += f.bytes;
    }
    return n;
}

void copy_end(const File& f, const fs::path& to, uint64_t bytes) {
    std::ifstream in(f.path, std::ios::binary);
    std::ofstream out(to, std::ios::binary);
    if (f.bytes > bytes) {
        out << "[only the last " << bytes << " of " << f.bytes << " bytes]\n";
        in.seekg(static_cast<std::streamoff>(f.bytes - bytes));
    }
    if (f.bytes != 0) {
        out << in.rdbuf();
    }
}

struct Guard {
    ProcessIdentity owner;
    fs::path run, kept;
    std::vector<std::string> tags;
    std::vector<ProcessIdentity> children;
    bool passed{false};
    std::string why{"the test failed, crashed or was killed"};

    void line(const std::string& l) {
        ProcessIdentity id;
        if (l == "passed") {
            passed = true;
        } else if (l.rfind("tag ", 0) == 0) {
            if (std::find(tags.begin(), tags.end(), l.substr(4)) == tags.end()) {
                tags.push_back(l.substr(4));
            }
        } else if (l.rfind("pid ", 0) == 0 && ProcessIdentity::parse(l.c_str() + 4, id)) {
            children.push_back(id);
        }
    }

    // The processes of node `tag` that are still there, as the node itself has noted them.
    static std::vector<pid_t> node_processes(const std::string& tag) {
        std::vector<pid_t> out;
        sup::ShmNames names;
        names.set(static_cast<uint32_t>(std::strtoul(tag.c_str(), nullptr, 16)));
        char ctl_name[48];
        names.make(ctl_name, sizeof(ctl_name), sup::kShmControl);
        ipc::ShmRegion ctl;
        if (!ctl.attach(ctl_name, sizeof(sup::NodeControl), false)) {
            return out;
        }
        const auto& nc = *reinterpret_cast<const sup::NodeControl*>(ctl.header());
        std::vector<pid_t> noted{nc.supervisor_pid};
        for (const auto& p : nc.procs) {
            noted.push_back(p.pid.load());
        }
        for (const pid_t pid : noted) {
            if (common::process_start_time(pid) != 0) {
                const std::string cmd = command_line(pid);
                if (cmd.find("llts_node") != std::string::npos && cmd.find(" " + std::string(names.tag)) != std::string::npos) {
                    out.push_back(pid);
                }
            }
        }
        return out;
    }

    void end_what_is_left() const {
        for (const ProcessIdentity& c : children) {
            if (c.running()) {
                (void)::kill(c.pid, SIGKILL);
            }
        }
        for (const std::string& tag : tags) {
            for (const pid_t pid : node_processes(tag)) {
                (void)::kill(pid, SIGKILL);
            }
        }
    }

    void wait_for_all() {
        const uint64_t max_mb = limit("LLTS_TEST_MAX_MB", 4096), max_s = limit("LLTS_TEST_MAX_SECONDS", 3600);
        const auto start = Clock::now();
        auto next_look = start;
        Clock::time_point gone{};
        std::string text;
        for (;;) {
            pollfd p{0, POLLIN, 0};
            (void)::poll(&p, 1, 200);
            if (p.revents != 0) {
                char buf[512];
                const ssize_t n = ::read(0, buf, sizeof(buf));
                if (n == 0) {
                    return;
                }
                for (ssize_t i = 0; i < n; ++i) {
                    if (buf[i] != '\n') {
                        text += buf[i];
                    } else {
                        line(text);
                        text.clear();
                    }
                }
                continue;
            }
            const auto now = Clock::now();
            if (!owner.running()) {
                if (gone == Clock::time_point{}) {
                    gone = now;
                } else if (now - gone > 2 * kGrace) {
                    return;
                } else if (now - gone > kGrace) {
                    end_what_is_left();
                }
                continue;
            }
            if (now < next_look) {
                continue;
            }
            next_look = now + std::chrono::seconds(2);
            const uint64_t mb = size_of(files_below(run)) >> 20U;
            const bool long_enough = max_s != 0 && now - start > std::chrono::seconds(max_s);
            if (long_enough || (max_mb != 0 && mb > max_mb)) {
                why = long_enough ? "the guard killed the test: it ran longer than " + std::to_string(max_s) + " s"
                                  : "the guard killed the test: its files had " + std::to_string(mb) + " MB, the limit is " +
                                        std::to_string(max_mb);
                (void)::kill(owner.pid, SIGKILL);
            }
        }
    }

    void remove_shared_memory() const {
        for (const std::string& tag : tags) {
            if (node_processes(tag).empty()) {
                sup::ShmNames names;
                names.set(static_cast<uint32_t>(std::strtoul(tag.c_str(), nullptr, 16)));
                sup::unlink_node_shm(names);
            }
        }
    }

    void keep() const {
        std::error_code ec;
        fs::remove_all(kept, ec);
        fs::create_directories(kept, ec);
        auto files = files_below(run);
        std::sort(files.begin(), files.end(), [](const File& a, const File& b) {
            return a.rank != b.rank ? a.rank < b.rank : a.written > b.written;
        });
        std::ofstream note(kept / "README.txt");
        note << "test process " << owner.pid << ": " << why << "\n"
             << "files at the end: " << files.size() << ", " << (size_of(files) >> 10U) << " KB\n\n";
        uint64_t left = kKeepBytes;
        for (const File& f : files) {
            const fs::path to = kept / fs::relative(f.path, run, ec);
            const uint64_t want = f.rank == 0 ? std::min(f.bytes, kKeepOfOneLog) : f.bytes;
            const bool fits = want <= left;
            note << (fits ? "kept     " : "NOT KEPT ") << f.bytes << "  " << fs::relative(f.path, run, ec).string() << "\n";
            if (fits) {
                left -= want;
                fs::create_directories(to.parent_path(), ec);
                copy_end(f, to, want);
            }
        }
    }
};

}  // namespace

int main(int argc, char** argv) {
    Guard g;
    if (argc != 4 || !ProcessIdentity::parse(argv[1], g.owner)) {
        std::fprintf(stderr, "started by tests, see tests/leftovers.hpp\n");
        return 2;
    }
    g.run = argv[2];
    g.kept = argv[3];
    // ctest ends the whole process tree of a test: leave it.
    if (const pid_t p = ::fork(); p != 0) {
        ::_exit(p > 0 ? 0 : 1);
    }
    (void)::signal(SIGHUP, SIG_IGN);
    g.wait_for_all();
    g.remove_shared_memory();
    if (!g.passed) {
        g.keep();
    }
    std::error_code ec;
    fs::remove_all(g.run, ec);
    return 0;
}
