// VerilatorDevice implementation (compiled inside llts_rtl next to the verilated model).

#include "verilator_device.hpp"

#include <cstring>
#include <deque>
#include <memory>

#include "Vllts_hw_top.h"
#include "verilated.h"
#include "verilated_vcd_c.h"

namespace llts::hal {

struct VerilatorDevice::Impl {
    std::unique_ptr<VerilatedContext> ctx;
    std::unique_ptr<Vllts_hw_top> top;
    std::unique_ptr<VerilatedVcdC> vcd;
    uint64_t cycle{0};
    uint64_t sim_time{0};
    bool streaming{false};
    HalOutputSink** sink{nullptr};

    struct Mmio {
        uint32_t addr;
        uint64_t value;
    };
    std::deque<Mmio> async_mmio;

    uint8_t tx_buf[512]{};
    std::size_t tx_len{0};
    bool tx_in_frame{false};

    uint64_t last_sop_edge{0};
    std::vector<uint32_t> latencies;
    std::FILE* cyc_log{nullptr};

    void eval_half(bool clk) {
        top->clk = clk ? 1 : 0;
        top->eval();
        if (vcd) {
            vcd->dump(sim_time);
        }
        ++sim_time;
    }

    // One full clock. Inputs must be set before the call. Returns true if an async MMIO was
    // accepted on this edge.
    void step() {
        bool presented_async = false;
        if (!async_mmio.empty() && !top->tick) {
            top->mmio_valid = 1;
            top->mmio_addr = static_cast<uint16_t>(async_mmio.front().addr);
            top->mmio_wdata = async_mmio.front().value;
            presented_async = true;
        }
        eval_half(false);
        const bool ready = top->op_ready != 0;
        const bool sop = top->s_axis_tvalid != 0 && (top->dbg_pipe & 1U) == 0;
        if (cyc_log != nullptr) {
            std::fprintf(cyc_log, "%8llu  rx=%d last=%d | in_pkt=%d md=%d c1=%d c2=%d fire=%d txb=%d | tx=%d tlast=%d | aud=%d | mmio=%d rdy=%d\n",
                         static_cast<unsigned long long>(cycle), top->s_axis_tvalid, top->s_axis_tlast,
                         top->dbg_pipe & 1, (top->dbg_pipe >> 1) & 1, (top->dbg_pipe >> 2) & 1, (top->dbg_pipe >> 3) & 1,
                         (top->dbg_pipe >> 4) & 1, (top->dbg_pipe >> 5) & 1, top->m_axis_tvalid, top->m_axis_tlast,
                         top->audit_valid, top->mmio_valid, ready ? 1 : 0);
        }
        eval_half(true);
        ++cycle;
        if (sop) {
            last_sop_edge = cycle;
        }
        if (presented_async) {
            if (ready) {
                async_mmio.pop_front();
            }
            top->mmio_valid = 0;
        }
        sample_outputs();
    }

    void sample_outputs() {
        if (top->m_axis_tvalid != 0) {
            if (!tx_in_frame) {
                tx_in_frame = true;
                tx_len = 0;
                if (!streaming) {
                    latencies.push_back(static_cast<uint32_t>(cycle - last_sop_edge));
                }
            }
            const uint64_t d = top->m_axis_tdata;
            const uint8_t keep = top->m_axis_tkeep;
            for (unsigned l = 0; l < 8; ++l) {
                if ((keep >> l) & 1U) {
                    if (tx_len < sizeof(tx_buf)) {
                        tx_buf[tx_len] = static_cast<uint8_t>(d >> (8U * l));
                    }
                    ++tx_len;
                }
            }
            if (top->m_axis_tlast != 0) {
                tx_in_frame = false;
                if (*sink != nullptr) {
                    (*sink)->on_tx_frame(tx_buf, tx_len);
                }
            }
        }
        if (top->audit_valid != 0) {
            protocol::HwAuditEvent e{};
            uint8_t raw[64];
            for (unsigned w = 0; w < 16; ++w) {
                const uint32_t v = top->audit_data[w];
                std::memcpy(raw + w * 4U, &v, 4);
            }
            std::memcpy(&e, raw, sizeof(e));
            if (*sink != nullptr) {
                (*sink)->on_audit(e);
            }
        }
    }

    void wait_ready() {
        // The async queue drains first so the op order seen by the device is program order.
        while (!async_mmio.empty() || top->busy != 0) {
            step();
        }
    }
};

VerilatorDevice::VerilatorDevice() : impl_(std::make_unique<Impl>()) {
    impl_->ctx = std::make_unique<VerilatedContext>();
    impl_->ctx->traceEverOn(true);
    impl_->top = std::make_unique<Vllts_hw_top>(impl_->ctx.get(), "llts_hw_top");
    impl_->sink = &sink_;
    auto* t = impl_->top.get();
    t->rst_n = 0;
    t->s_axis_tvalid = 0;
    t->mmio_valid = 0;
    t->tick = 0;
    for (int i = 0; i < 4; ++i) {
        impl_->step();
    }
    t->rst_n = 1;
    impl_->step();
    impl_->cycle = 0;
}

VerilatorDevice::~VerilatorDevice() {
    close_vcd();
    impl_->top->final();
}

void VerilatorDevice::mmio_write(uint32_t addr, uint64_t value) noexcept {
    impl_->wait_ready();
    auto* t = impl_->top.get();
    t->mmio_valid = 1;
    t->mmio_addr = static_cast<uint16_t>(addr);
    t->mmio_wdata = value;
    impl_->step();
    t->mmio_valid = 0;
}

void VerilatorDevice::tick(uint32_t n) noexcept {
    impl_->wait_ready();
    auto* t = impl_->top.get();
    t->tick = 1;
    for (uint32_t i = 0; i < n; ++i) {
        impl_->step();
    }
    t->tick = 0;
}

void VerilatorDevice::rx_frame(const uint8_t* data, std::size_t len) noexcept {
    rx_frame_inject(data, len, SIZE_MAX, 0, 0);
}

void VerilatorDevice::rx_frame_inject(const uint8_t* data, std::size_t len, std::size_t at_beat, uint32_t addr,
                                      uint64_t value) noexcept {
    if (len == 0) {
        return;
    }
    if (impl_->streaming) {
        while (!impl_->async_mmio.empty()) {
            impl_->step();
        }
    } else {
        impl_->wait_ready();
    }
    auto* t = impl_->top.get();
    const std::size_t beats = (len + 7U) / 8U;
    for (std::size_t b = 0; b < beats; ++b) {
        if (b == at_beat) {
            impl_->async_mmio.push_back({addr, value});
        }
        uint64_t d = 0;
        uint8_t keep = 0;
        for (unsigned l = 0; l < 8; ++l) {
            const std::size_t i = b * 8U + l;
            if (i < len) {
                d |= static_cast<uint64_t>(data[i]) << (8U * l);
                keep = static_cast<uint8_t>(keep | (1U << l));
            }
        }
        t->s_axis_tdata = d;
        t->s_axis_tkeep = keep;
        t->s_axis_tlast = (b + 1 == beats) ? 1 : 0;
        t->s_axis_tvalid = 1;
        impl_->step();
    }
    t->s_axis_tvalid = 0;
    t->s_axis_tlast = 0;
}

void VerilatorDevice::sync() noexcept { impl_->wait_ready(); }

void VerilatorDevice::idle_cycles(uint32_t n) noexcept {
    for (uint32_t i = 0; i < n; ++i) {
        impl_->step();
    }
}

VerilatorDevice::ContinuousRxStats VerilatorDevice::run_continuous_rx_burst(
    const std::vector<std::vector<uint8_t>>& frames,
    bool assert_tick, uint64_t tick_start_beat,
    bool assert_mmio, uint64_t mmio_start_beat, uint32_t mmio_addr, uint64_t mmio_value) noexcept {
    ContinuousRxStats st{};
    impl_->wait_ready();
    auto* t = impl_->top.get();
    bool mmio_pending = false;
    bool mmio_done = false;
    uint64_t beat_idx = 0;
    uint64_t gate_closed_beat = UINT64_MAX;
    uint64_t total_cycles = 0;

    auto read_flags = [&]() noexcept -> uint32_t {
        // status_regs qword 5 low dword (word 10) = offset 0x28 hw_status_flags
        return t->status_regs[10];
    };

    for (const auto& frame : frames) {
        if (frame.empty()) {
            continue;
        }
        const std::size_t beats = (frame.size() + 7U) / 8U;
        for (std::size_t b = 0; b < beats; ++b) {
            uint64_t d = 0;
            uint8_t keep = 0;
            for (unsigned l = 0; l < 8; ++l) {
                const std::size_t i = b * 8U + l;
                if (i < frame.size()) {
                    d |= static_cast<uint64_t>(frame[i]) << (8U * l);
                    keep = static_cast<uint8_t>(keep | (1U << l));
                }
            }
            t->s_axis_tdata = d;
            t->s_axis_tkeep = keep;
            t->s_axis_tlast = (b + 1 == beats) ? 1 : 0;
            t->s_axis_tvalid = 1;
            t->tick = (assert_tick && beat_idx >= tick_start_beat) ? 1 : 0;
            if (assert_mmio && !mmio_done && beat_idx >= mmio_start_beat) {
                mmio_pending = true;
                t->mmio_valid = 1;
                t->mmio_addr = static_cast<uint16_t>(mmio_addr);
                t->mmio_wdata = mmio_value;
            } else {
                t->mmio_valid = 0;
            }

            impl_->eval_half(false);
            const bool ready = t->op_ready != 0;
            if (ready) {
                ++st.op_ready_cycles;
            }
            const bool sop = t->s_axis_tvalid != 0 && (t->dbg_pipe & 1U) == 0;
            impl_->eval_half(true);
            ++impl_->cycle;
            if (sop) {
                impl_->last_sop_edge = impl_->cycle;
            }
            if (mmio_pending && ready) {
                st.mmio_wait_cycles = beat_idx - mmio_start_beat;
                mmio_pending = false;
                mmio_done = true;
            }
            const uint32_t flags = read_flags();
            if ((flags & kHalStatusKilled) != 0 && st.kill_latch_beat == UINT64_MAX) {
                st.kill_latch_beat = beat_idx;
                if (gate_closed_beat == UINT64_MAX) {
                    gate_closed_beat = total_cycles;
                }
            }
            if ((flags & kHalStatusWdTripped) != 0 && st.wd_trip_beat == UINT64_MAX) {
                st.wd_trip_beat = beat_idx;
                if (gate_closed_beat == UINT64_MAX) {
                    gate_closed_beat = total_cycles;
                }
            }
            if (t->audit_valid != 0) {
                // Byte 62 of HwAuditEvent is audit_code (word 15 byte 2).
                // An audit appearing on audit_valid at edge C was approved by G1 at edge C-1:
                // if gate closed at edge G, any G1 approval at edge >= G+1 (audit_valid at >= G+2)
                // would be an illegal post-gate approval.
                const uint8_t code = static_cast<uint8_t>((t->audit_data[15] >> 16) & 0xFFU);
                if (code == static_cast<uint8_t>(protocol::HwAuditCode::RULE_FIRED)) {
                    if (gate_closed_beat != UINT64_MAX && total_cycles >= gate_closed_beat + 2) {
                        ++st.fired_after_gate;
                    } else {
                        ++st.fired_before_gate;
                    }
                }
            }
            if (t->m_axis_tvalid != 0 && t->m_axis_tlast != 0) {
                ++st.tx_frames_total;
            }
            impl_->sample_outputs();
            ++beat_idx;
            ++total_cycles;
        }
    }
    t->s_axis_tvalid = 0;
    t->s_axis_tlast = 0;
    t->tick = 0;
    t->mmio_valid = 0;
    st.total_beats = beat_idx;

    // Drain any in-flight pipeline stages & pending audits cleanly after burst ends.
    while (t->busy != 0) {
        impl_->eval_half(false);
        impl_->eval_half(true);
        ++impl_->cycle;
        if (t->audit_valid != 0) {
            const uint8_t code = static_cast<uint8_t>((t->audit_data[15] >> 16) & 0xFFU);
            if (code == static_cast<uint8_t>(protocol::HwAuditCode::RULE_FIRED)) {
                if (gate_closed_beat != UINT64_MAX && total_cycles >= gate_closed_beat + 2) {
                    ++st.fired_after_gate;
                } else {
                    ++st.fired_before_gate;
                }
            }
        }
        if (t->m_axis_tvalid != 0 && t->m_axis_tlast != 0) {
            ++st.tx_frames_total;
        }
        impl_->sample_outputs();
        ++total_cycles;
    }
    return st;
}

HalControlRegisters VerilatorDevice::read_status() noexcept {
    sync();
    uint8_t raw[128];
    for (unsigned w = 0; w < 32; ++w) {
        const uint32_t v = impl_->top->status_regs[w];
        std::memcpy(raw + w * 4U, &v, 4);
    }
    HalControlRegisters r{};
    std::memcpy(&r, raw, sizeof(r));
    return r;
}

void VerilatorDevice::set_streaming(bool on) noexcept { impl_->streaming = on; }
void VerilatorDevice::post_mmio_async(uint32_t addr, uint64_t value) noexcept { impl_->async_mmio.push_back({addr, value}); }
uint64_t VerilatorDevice::cycles() const noexcept { return impl_->cycle; }
const std::vector<uint32_t>& VerilatorDevice::fire_latency_cycles() const noexcept { return impl_->latencies; }
void VerilatorDevice::clear_latency() noexcept { impl_->latencies.clear(); }
void VerilatorDevice::set_cycle_log(std::FILE* f) noexcept { impl_->cyc_log = f; }

bool VerilatorDevice::open_vcd(const char* path) noexcept {
    impl_->vcd = std::make_unique<VerilatedVcdC>();
    impl_->top->trace(impl_->vcd.get(), 99);
    impl_->vcd->open(path);
    return impl_->vcd->isOpen();
}

void VerilatorDevice::close_vcd() noexcept {
    if (impl_->vcd) {
        impl_->vcd->close();
        impl_->vcd.reset();
    }
}

}  // namespace llts::hal
