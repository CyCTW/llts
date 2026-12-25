// However a test ends, the nodes it has started stop soon, and no files or shared memory pile up.
//
// Each case starts a copy of this program ("the victim") in a build directory of its own. The victim starts a
// real node and ends without cleaning up, in one of the ways below.

#include "tests/test_framework.hpp"

#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "llts/hal/shm_device.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

using namespace llts;
namespace fs = std::filesystem;
using common::ProcessIdentity;
using Clock = std::chrono::steady_clock;

namespace {

template <typename Pred>
bool wait_for(uint64_t timeout_ms, Pred&& p) {
    const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
    while (!p()) {
        if (Clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

std::string slurp(const fs::path& p) {
    std::ifstream f(p);
    std::stringstream s;
    s << f.rdbuf();
    return s.str();
}

bool segment_exists(const std::string& tag) {
    ipc::ShmRegion r;
    return r.attach(("/l" + tag + "_ctl").c_str(), sizeof(sup::NodeControl), false);
}

// ---------------------------------------------------------------------------------------------
// The victim: writes the tag and every process of its node to <build>/started.
// ---------------------------------------------------------------------------------------------
std::string g_how, g_started;

void write_started(const std::string& tag, const std::vector<pid_t>& pids) {
    std::ofstream f(g_started + ".tmp");
    f << tag << "\n";
    for (const pid_t p : pids) {
        f << ProcessIdentity::of(p).text() << "\n";
    }
    f.close();
    fs::rename(g_started + ".tmp", g_started);
}

void victim_body() {
    (void)::signal(SIGINT, SIG_DFL);  // regression.sh starts ctest with SIGINT ignored
    if (g_how == "hw-sim") {
        hal::ShmDevice d;
        const std::string prefix = "/lv" + std::to_string(::getpid());
        LLTS_REQUIRE(d.open(prefix.c_str(), hal::ShmDevice::Mode::PROCESS, LLTS_NODE_PATH));
        pid_t dev = 0;
        if (FILE* f = ::popen(("pgrep -P " + std::to_string(::getpid()) + " llts_node").c_str(), "r"); f != nullptr) {
            LLTS_EXPECT_EQ(std::fscanf(f, "%d", &dev), 1);
            (void)::pclose(f);
        }
        write_started(prefix, {dev});
        ::pause();
    }
    char tag[16];
    std::snprintf(tag, sizeof(tag), "%06x", 0xE00000U | (static_cast<unsigned>(::getpid()) & 0xFFFFFU));
    const std::string dir = test::run_dir("node");
    if (g_how == "not-followed") {
        ::unsetenv("LLTS_NODE_EXIT_WITH");
    }
    const pid_t sup = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--tag", tag, "--run-dir", dir, "--strategy-leash-ms", "5000"});
    ipc::ShmRegion ctl;
    LLTS_REQUIRE(sup > 0 && wait_for(120'000, [&] {
        if (!ctl.valid() && !ctl.attach((std::string("/l") + tag + "_ctl").c_str(), sizeof(sup::NodeControl), false)) {
            return false;
        }
        const auto& nc = *reinterpret_cast<const sup::NodeControl*>(ctl.header());
        return nc.magic.load() == sup::kNodeMagic && (g_how == "booting" ? nc.stage.load() >= 1 : nc.stage.load() == 5);
    }));
    std::vector<pid_t> pids{sup};
    for (const auto& p : reinterpret_cast<const sup::NodeControl*>(ctl.header())->procs) {
        if (p.pid.load() > 0) {
            pids.push_back(p.pid.load());
        }
    }
    if (g_how == "stopped") {  // a stopped supervisor cannot notice anything
        LLTS_EXPECT_EQ(::kill(sup, SIGSTOP), 0);
    }
    write_started(tag, pids);
    if (g_how == "passes") {
        reinterpret_cast<sup::NodeControl*>(ctl.header())->shutdown.store(1);
        LLTS_EXPECT_EQ(test::wait_exit(sup), 0);
        return;
    }
    LLTS_REQUIRE(g_how != "failed check");
    if (g_how == "crash") {
        (void)::signal(SIGSEGV, SIG_DFL);  // no sanitizer report
        (void)::raise(SIGSEGV);
    }
    if (g_how == "exit") {
        std::_Exit(0);
    }
    for (;;) {
        ::pause();
    }
}

// ---------------------------------------------------------------------------------------------
// A build directory with a copy of this program and its guard.
// ---------------------------------------------------------------------------------------------
struct Victim {
    fs::path build;
    pid_t pid{-1};
    std::string tag;
    std::vector<ProcessIdentity> node;

    explicit Victim(const std::string& name) : build(test::run_dir(name)) {
        const fs::path here = fs::canonical(test::self_path()).parent_path();
        fs::create_directories(build);
        fs::copy_file(fs::canonical(test::self_path()), exe());
        fs::copy_file(here / "llts_test_guard", build / "llts_test_guard");
    }
    [[nodiscard]] fs::path exe() const { return build / "victim"; }

    bool start(const std::string& how) {
        pid = test::spawn_exe(exe().string(), {"--victim", how, (build / "started").string()});
        return pid > 0 && started();
    }
    bool started() {
        if (!wait_for(150'000, [&] { return fs::exists(build / "started"); })) {
            return false;
        }
        std::ifstream f(build / "started");
        std::string id;
        f >> tag;
        while (f >> id) {
            ProcessIdentity p;
            if (ProcessIdentity::parse(id.c_str(), p)) {
                node.push_back(p);
            }
        }
        return !node.empty();
    }
    [[nodiscard]] std::size_t running() const {
        std::size_t n = 0;
        for (const auto& p : node) {
            n += p.running() ? 1 : 0;
        }
        return n;
    }
    [[nodiscard]] bool run_dir_empty() const { return !fs::exists(build / "test-run") || fs::is_empty(build / "test-run"); }
    [[nodiscard]] fs::path kept() const { return build / "test-failures" / "victim"; }
    [[nodiscard]] uint64_t bytes() const {
        uint64_t n = 0;
        for (const char* d : {"test-run", "test-failures"}) {
            if (fs::exists(build / d)) {
                for (const auto& e : fs::recursive_directory_iterator(build / d)) {
                    n += e.is_regular_file() ? e.file_size() : 0;
                }
            }
        }
        return n;
    }
    // From now on: processes gone, then files and shared memory.
    void expect_gone(const char* how, uint64_t within_ms, bool keeps) {
        const auto t0 = Clock::now();
        const auto ms = [&] {
            return static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count());
        };
        const std::size_t before = running();
        LLTS_EXPECT_TRUE(wait_for(within_ms, [&] { return running() == 0; }));
        const long long stopped = ms();
        LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return run_dir_empty(); }));
        LLTS_EXPECT_FALSE(segment_exists(tag));
        std::printf("  %-13s %zu of %zu processes ran on, all gone after %lld ms, files after %lld ms, %llu KB kept\n", how,
                    before, node.size(), stopped, ms(), static_cast<unsigned long long>(bytes() >> 10U));
        std::fflush(stdout);
        LLTS_EXPECT_EQ(fs::exists(kept() / "README.txt"), keeps);
        LLTS_EXPECT_LT(bytes(), 65ULL << 20U);
    }
};

constexpr uint64_t kSoon = 15'000;  // a node needs up to 3 s; here also under a sanitizer

void ends_by_itself(const char* how, int status, bool keeps = true) {
    Victim v(how);
    LLTS_REQUIRE(v.start(how));
    LLTS_EXPECT_EQ(test::wait_exit(v.pid), status);
    v.expect_gone(how, kSoon, keeps);
}

}  // namespace

LLTS_TEST(passes) { ends_by_itself("passes", 0, false); }
LLTS_TEST(failed_check) { ends_by_itself("failed check", 1); }
LLTS_TEST(exits_early) { ends_by_itself("exit", 0); }
LLTS_TEST(crash) { ends_by_itself("crash", 128 + SIGSEGV); }

LLTS_TEST(killed) {
    // What is kept names a file the node has by then: md-gw opens its own before Stage 3 ("killed" waits for
    // Stage 5), journald before Stage 1 ("booting"). A node that stops in Stage 2 never starts md-gw.
    for (const auto& [how, file] : {std::pair{"killed", "/market/"}, std::pair{"booting", "/journal/"}}) {
        Victim v(how);
        LLTS_REQUIRE(v.start(how));
        ::kill(v.pid, SIGKILL);
        (void)test::wait_exit(v.pid);
        v.expect_gone(how, kSoon, true);
        LLTS_EXPECT_TRUE(slurp(v.kept() / "README.txt").find(file) != std::string::npos);
    }
}

// Ctrl-C: the whole process group gets SIGINT, the nodes too, and none of them cleans up.
LLTS_TEST(ctrl_c) {
    Victim v("ctrl-c");
    const pid_t shell = test::spawn_exe("/bin/sh", {"-c", "set -m; \"$0\" --victim wait \"$1\" & echo $! > \"$2\"; wait",
                                                    v.exe().string(), (v.build / "started").string(), (v.build / "group").string()});
    LLTS_REQUIRE(shell > 0 && v.started());
    const int group = std::atoi(slurp(v.build / "group").c_str());
    LLTS_REQUIRE(group > 1);
    LLTS_EXPECT_EQ(::kill(-group, SIGINT), 0);
    v.expect_gone("ctrl-c", kSoon, true);
    (void)test::wait_exit(shell);
}

// The real ctest: at the time limit it kills the test and every process below it.
LLTS_TEST(ctest_time_limit) {
    Victim v("ctest");
    std::ofstream(v.build / "CTestTestfile.cmake")
        << "add_test(victim \"" << v.exe().string() << "\" --victim wait \"" << (v.build / "started").string() << "\")\n"
        << "set_tests_properties(victim PROPERTIES TIMEOUT 40)\n";
    const pid_t ctest = test::spawn_exe(LLTS_CTEST_PATH, {"--test-dir", v.build.string(), "-Q"});
    LLTS_REQUIRE(ctest > 0 && v.started());
    LLTS_EXPECT_EQ(test::wait_exit(ctest), 8);
    v.expect_gone("ctest", kSoon, true);
}

// The guard ends what does not stop by itself.
LLTS_TEST(stopped_supervisor) {
    Victim v("stopped");
    LLTS_REQUIRE(v.start("stopped"));
    ::kill(v.pid, SIGKILL);
    (void)test::wait_exit(v.pid);
    v.expect_gone("stopped", 40'000, true);
}

LLTS_TEST(hw_sim_process) {
    Victim v("hw-sim");
    LLTS_REQUIRE(v.start("hw-sim"));
    ::kill(v.pid, SIGKILL);
    (void)test::wait_exit(v.pid);
    v.expect_gone("hw-sim", kSoon, false);
}

LLTS_TEST(runs_too_long_or_writes_too_much) {
    for (const auto& [variable, value, why] :
         {std::array<const char*, 3>{"LLTS_TEST_MAX_SECONDS", "1", "it ran longer than 1 s"},
          std::array<const char*, 3>{"LLTS_TEST_MAX_MB", "1", "the limit is 1"}}) {
        Victim v(variable);
        ::setenv(variable, value, 1);
        v.pid = test::spawn_exe(v.exe().string(), {"--victim", "wait", (v.build / "started").string()});
        ::unsetenv(variable);
        LLTS_REQUIRE(v.pid > 0);
        LLTS_EXPECT_EQ(test::wait_exit(v.pid), 128 + SIGKILL);
        LLTS_EXPECT_TRUE(wait_for(kSoon, [&] { return fs::exists(v.kept() / "README.txt") && v.run_dir_empty(); }));
        LLTS_EXPECT_TRUE(slurp(v.kept() / "README.txt").find(why) != std::string::npos);
        LLTS_EXPECT_LT(v.bytes(), 65ULL << 20U);
    }
}

// Two workspaces at the same time: what happens to the tests of one does not touch the other.
LLTS_TEST(another_workspace_is_left_alone) {
    Victim a("workspace-a"), b("workspace-b");
    LLTS_REQUIRE(a.start("wait") && b.start("wait"));
    ::kill(a.pid, SIGKILL);
    (void)test::wait_exit(a.pid);
    a.expect_gone("workspace a", kSoon, true);
    std::this_thread::sleep_for(std::chrono::seconds(1));
    LLTS_EXPECT_EQ(b.running(), b.node.size());
    LLTS_EXPECT_FALSE(b.run_dir_empty());
    LLTS_EXPECT_TRUE(segment_exists(b.tag));
    ::kill(b.pid, SIGKILL);
    (void)test::wait_exit(b.pid);
    b.expect_gone("workspace b", kSoon, true);
}

// Not asked for, a node goes on when the process that started it is gone.
LLTS_TEST(a_node_follows_nobody_by_default) {
    Victim v("not-followed");
    LLTS_REQUIRE(v.start("not-followed"));
    ::kill(v.pid, SIGKILL);
    (void)test::wait_exit(v.pid);
    std::this_thread::sleep_for(std::chrono::seconds(3));
    LLTS_EXPECT_EQ(v.running(), v.node.size());
    ipc::ShmRegion ctl;
    LLTS_REQUIRE(ctl.attach(("/l" + v.tag + "_ctl").c_str(), sizeof(sup::NodeControl), false));
    reinterpret_cast<sup::NodeControl*>(ctl.header())->shutdown.store(1);
    v.expect_gone("not followed", kSoon, true);
}

LLTS_TEST(refuses_to_follow_a_process_that_is_gone) {
    const std::string mine = std::getenv("LLTS_NODE_EXIT_WITH");
    const pid_t gone = test::spawn_exe("/usr/bin/true", {});
    (void)test::wait_exit(gone);
    for (const std::string& who : {std::to_string(gone), std::to_string(::getpid()) + ":1", std::string("nobody"), std::string()}) {
        ::setenv("LLTS_NODE_EXIT_WITH", who.c_str(), 1);
        const pid_t p = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--duration-ms", "1", "--run-dir", test::run_dir("refused")});
        LLTS_EXPECT_EQ(p > 0 ? test::wait_exit(p) : -1, 1);
    }
    LLTS_EXPECT_FALSE(fs::exists(test::run_dir("refused")));
    ::setenv("LLTS_NODE_EXIT_WITH", mine.c_str(), 1);
}

int main(int argc, char** argv) {
    if (argc == 4 && std::string(argv[1]) == "--victim") {
        g_how = argv[2];
        g_started = argv[3];
        test::registry().assign(1, test::TestCase{"victim", &victim_body});
        return test::run_all(1, argv);
    }
    return test::run_all(argc, argv);
}
