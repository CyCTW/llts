#pragma once

// Phase 5 — Stage B backend: ShmDevice. The device fast path (HalDeviceModel) runs in its own
// process (`llts_node hw-sim <prefix>`) or thread, connected by Phase 3 SHM primitives:
//
//   <prefix>c  ShmBytePipe  host -> device   posted ops (RX frame / MMIO write / tick / shutdown)
//   <prefix>t  ShmBytePipe  device -> host   TX frames (what the device put on the wire)
//   <prefix>a  ShmSpscRing  device -> host   HwAuditEvent DMA ring (channel 4)
//   <prefix>s  ShmRegion    device -> host   status mirror (channel 1 read side) + ops_done
//
// MMIO writes travel on the same ordered pipe as RX frames so that a test can reproduce one
// global op order (a real NIC orders PCIe posted writes and wire RX independently; the HAL
// protocol, not the transport, is what makes that race safe — see quota_protocol.hpp).

#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>

#include "llts/common/platform.hpp"
#include "llts/hal/hal_contract.hpp"
#include "llts/hal/hal_device_model.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/ipc/shm_ring.hpp"

extern char** environ;

namespace llts::hal {

struct alignas(128) ShmDeviceStatus {
    std::atomic<uint64_t> ops_done;
    std::atomic<uint32_t> ready;
    std::atomic<uint32_t> exited;
    alignas(64) HalControlRegisters regs;
};

struct ShmDeviceNames {
    char cmd[32]{};
    char tx[32]{};
    char audit[32]{};
    char status[32]{};
    void set(const char* prefix) noexcept {
        std::snprintf(cmd, sizeof(cmd), "%sc", prefix);
        std::snprintf(tx, sizeof(tx), "%st", prefix);
        std::snprintf(audit, sizeof(audit), "%sa", prefix);
        std::snprintf(status, sizeof(status), "%ss", prefix);
    }
};

inline constexpr std::size_t kShmCmdBytes = 1U << 20;
inline constexpr std::size_t kShmTxBytes = 1U << 20;
inline constexpr std::size_t kShmAuditSlots = 1U << 14;

struct ShmMmioRecord {
    uint32_t addr;
    uint32_t pad;
    uint64_t value;
};

// ------------------------------------------------------------------------------------------
// Device side (the "hw-sim" process body)
// ------------------------------------------------------------------------------------------
class ShmDeviceServer final : public HalOutputSink {
public:
    // Returns 0 on clean shutdown.
    int run(const char* prefix) noexcept {
        ShmDeviceNames n;
        n.set(prefix);
        bool ok = false;
        for (int i = 0; i < 5000 && !ok; ++i) {  // up to ~5 s for the host to create segments
            ok = status_region_.attach(n.status, sizeof(ShmDeviceStatus), false) &&
                 cmd_.attach(n.cmd) == ipc::AttachStatus::OK && tx_.attach(n.tx) == ipc::AttachStatus::OK &&
                 audit_.attach(n.audit) == ipc::AttachStatus::OK;
            if (!ok) {
                ::usleep(1000);
            }
        }
        if (!ok) {
            return 2;
        }
        status_ = reinterpret_cast<ShmDeviceStatus*>(status_region_.header());
        if (!audit_.producer_bind(static_cast<int32_t>(::getpid()))) {
            return 3;
        }
        tx_.writer_resync();
        model_.set_sink(this);
        status_->regs = model_.status();
        status_->ready.store(1, std::memory_order_release);
        uint64_t done = 0;
        uint32_t idle = 0;
        bool stop = false;
        while (!stop) {
            uint32_t batch = 0;
            std::size_t len = 0;
            uint32_t tag = 0;
            const uint8_t* p = nullptr;
            while (batch < 256 && (p = cmd_.peek(len, tag)) != nullptr) {
                switch (static_cast<HalOpKind>(tag)) {
                    case HalOpKind::RX_FRAME:
                        model_.rx_frame(p, len);
                        break;
                    case HalOpKind::MMIO_WRITE: {
                        ShmMmioRecord m{};
                        std::memcpy(&m, p, sizeof(m));
                        model_.mmio_write(m.addr, m.value);
                        break;
                    }
                    case HalOpKind::TICK: {
                        uint32_t t = 0;
                        std::memcpy(&t, p, 4);
                        model_.tick(t);
                        break;
                    }
                    case HalOpKind::SHUTDOWN:
                        stop = true;
                        break;
                    case HalOpKind::NONE:
                        break;
                }
                cmd_.consume(len);
                ++batch;
                if (stop) {
                    break;
                }
            }
            if (batch > 0) {
                status_->regs = model_.status();
                done += batch;
                status_->ops_done.store(done, std::memory_order_release);
                idle = 0;
            } else if (++idle > 4096) {
                std::this_thread::yield();
            } else {
                cpu_relax();
            }
        }
        status_->exited.store(1, std::memory_order_release);
        return 0;
    }

    void on_tx_frame(const uint8_t* data, std::size_t len) noexcept override {
        while (!tx_.write(data, len, 0)) {
            cpu_relax();
        }
    }
    void on_audit(const protocol::HwAuditEvent& e) noexcept override {
        while (!audit_.try_push(e)) {
            cpu_relax();
        }
    }

private:
    HalDeviceModel model_{};
    ipc::ShmRegion status_region_{};
    ShmDeviceStatus* status_{nullptr};
    ipc::ShmBytePipe cmd_{};
    ipc::ShmBytePipe tx_{};
    ipc::ShmSpscRing audit_{};
};

// ------------------------------------------------------------------------------------------
// Host side backend
// ------------------------------------------------------------------------------------------
class ShmDevice final : public HalDevice {
public:
    enum class Mode : uint8_t { THREAD, PROCESS };

    ShmDevice() noexcept = default;
    ShmDevice(const ShmDevice&) = delete;
    ShmDevice& operator=(const ShmDevice&) = delete;
    ~ShmDevice() override { close(); }

    // `exe` is the llts_node binary for PROCESS mode (runs `llts_node hw-sim <prefix>`).
    [[nodiscard]] bool open(const char* prefix, Mode mode, const char* exe = nullptr) noexcept {
        std::snprintf(prefix_, sizeof(prefix_), "%s", prefix);
        names_.set(prefix);
        if (!status_region_.create(names_.status, sizeof(ShmDeviceStatus), 0, false) ||
            !cmd_.create(names_.cmd, kShmCmdBytes, 1) || !tx_.create(names_.tx, kShmTxBytes, 1) ||
            !audit_.create(names_.audit, kShmAuditSlots, 1, true)) {
            unlink_all();
            return false;
        }
        status_ = reinterpret_cast<ShmDeviceStatus*>(status_region_.header());
        audit_.consumer_bind(static_cast<int32_t>(::getpid()));
        if (mode == Mode::THREAD) {
            thread_ = std::thread([this] { thread_rc_ = server_.run(prefix_); });
        } else {
            if (exe == nullptr) {
                return false;
            }
            char* argv[] = {const_cast<char*>(exe), const_cast<char*>("hw-sim"), prefix_, nullptr};
            if (::posix_spawn(&pid_, exe, nullptr, nullptr, argv, environ) != 0) {
                pid_ = -1;
                return false;
            }
        }
        for (int i = 0; i < 10000; ++i) {
            if (status_->ready.load(std::memory_order_acquire) != 0) {
                open_ = true;
                return true;
            }
            ::usleep(1000);
        }
        return false;
    }

    // Returns the device's exit code (0 = clean).
    int close() noexcept {
        if (!open_ && !thread_.joinable() && pid_ <= 0) {
            return 0;
        }
        int rc = 0;
        if (open_) {
            post(HalOpKind::SHUTDOWN, "", 1);
            sync();
        }
        if (thread_.joinable()) {
            thread_.join();
            rc = thread_rc_;
        }
        if (pid_ > 0) {
            int st = 0;
            ::waitpid(pid_, &st, 0);
            rc = WIFEXITED(st) ? WEXITSTATUS(st) : 128;
            pid_ = -1;
        }
        open_ = false;
        unlink_all();
        return rc;
    }

    void mmio_write(uint32_t addr, uint64_t value) noexcept override {
        const ShmMmioRecord m{addr, 0, value};
        post(HalOpKind::MMIO_WRITE, &m, sizeof(m));
    }
    void rx_frame(const uint8_t* data, std::size_t len) noexcept override { post(HalOpKind::RX_FRAME, data, len); }
    void tick(uint32_t n) noexcept override { post(HalOpKind::TICK, &n, sizeof(n)); }

    void sync() noexcept override {
        while (status_->ops_done.load(std::memory_order_acquire) < posted_) {
            if (poll() == 0) {
                cpu_relax();
            }
        }
        poll();
    }

    std::size_t poll() noexcept override {
        std::size_t n = 0;
        std::size_t len = 0;
        uint32_t tag = 0;
        const uint8_t* p = nullptr;
        while ((p = tx_.peek(len, tag)) != nullptr) {
            if (sink_ != nullptr) {
                sink_->on_tx_frame(p, len);
            }
            tx_.consume(len);
            ++n;
        }
        protocol::HwAuditEvent e{};
        while (audit_.try_pop(e)) {
            if (sink_ != nullptr) {
                sink_->on_audit(e);
            }
            ++n;
        }
        return n;
    }

    [[nodiscard]] HalControlRegisters read_status() noexcept override {
        sync();
        return status_->regs;
    }
    [[nodiscard]] const char* name() const noexcept override { return pid_ > 0 ? "ShmDevice(process)" : "ShmDevice(thread)"; }
    [[nodiscard]] uint64_t posted() const noexcept { return posted_; }

private:
    void post(HalOpKind kind, const void* data, std::size_t len) noexcept {
        while (!cmd_.write(data, len, static_cast<uint32_t>(kind))) {
            if (poll() == 0) {
                cpu_relax();
            }
        }
        ++posted_;
    }
    void unlink_all() noexcept {
        if (names_.cmd[0] == '\0') {
            return;
        }
        ipc::ShmRegion::unlink(names_.cmd);
        ipc::ShmRegion::unlink(names_.tx);
        ipc::ShmRegion::unlink(names_.audit);
        ipc::ShmRegion::unlink(names_.status);
    }

    char prefix_[24]{};
    ShmDeviceNames names_{};
    ipc::ShmRegion status_region_{};
    ShmDeviceStatus* status_{nullptr};
    ipc::ShmBytePipe cmd_{};
    ipc::ShmBytePipe tx_{};
    ipc::ShmSpscRing audit_{};
    ShmDeviceServer server_{};
    std::thread thread_{};
    int thread_rc_{0};
    pid_t pid_{-1};
    bool open_{false};
    uint64_t posted_{0};
};

}  // namespace llts::hal
