#pragma once

#include <signal.h>

#include <chrono>
#include <string>
#include <thread>

#include "llts/ipc/shm_region.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"

namespace llts::test {

// A node a test has started. Stops it if the test leaves early (failed LLTS_REQUIRE).
struct StopNode {
    pid_t pid{-1};
    std::string tag;

    StopNode(pid_t p, std::string t) : pid(p), tag(std::move(t)) {}
    StopNode(const StopNode&) = delete;
    StopNode& operator=(const StopNode&) = delete;
    ~StopNode() {
        if (pid <= 0) {
            return;
        }
        ipc::ShmRegion ctl;
        if (ctl.attach(("/l" + tag + "_ctl").c_str(), sizeof(sup::NodeControl), false)) {
            reinterpret_cast<sup::NodeControl*>(ctl.header())->shutdown.store(1);
        }
        for (int i = 0; i < 1000; ++i) {
            if (::waitpid(pid, nullptr, WNOHANG) == pid) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ::kill(pid, SIGKILL);
        (void)wait_exit(pid);
    }
    // The test has asked the node to stop: its exit code.
    int wait() {
        const int rc = wait_exit(pid);
        pid = -1;
        return rc;
    }
};

}  // namespace llts::test
