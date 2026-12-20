#pragma once

// Phase 5 — Stage C backend: VerilatorDevice. Drives the cycle-accurate Verilator model of
// rtl/llts_hw_top.sv through the same HalDevice contract as SwMockDevice / ShmDevice.
//
// The Verilator-generated headers stay inside the llts_rtl library (pimpl), so code that only
// uses this header compiles with the project's strict warning set.

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>

#include "llts/hal/hal_contract.hpp"

namespace llts::hal {

class VerilatorDevice final : public HalDevice {
public:
    VerilatorDevice();
    ~VerilatorDevice() override;
    VerilatorDevice(const VerilatorDevice&) = delete;
    VerilatorDevice& operator=(const VerilatorDevice&) = delete;

    void mmio_write(uint32_t addr, uint64_t value) noexcept override;
    void rx_frame(const uint8_t* data, std::size_t len) noexcept override;
    void tick(uint32_t n) noexcept override;
    void sync() noexcept override;
    std::size_t poll() noexcept override { return 0; }
    [[nodiscard]] HalControlRegisters read_status() noexcept override;
    [[nodiscard]] const char* name() const noexcept override { return "VerilatorRTL"; }

    // ---- simulation-only extras ----
    // Streaming: rx_frame starts the next frame without waiting for the pipeline to drain
    // (back-to-back line rate). Default off (one packet in flight).
    void set_streaming(bool on) noexcept;
    // Queue an MMIO write that is presented on the next clock and held (posted-write
    // semantics) until the device accepts it — used to inject writes mid-packet.
    void post_mmio_async(uint32_t addr, uint64_t value) noexcept;
    // Present `frame` and inject `addr/value` while beat `at_beat` is on the bus.
    void rx_frame_inject(const uint8_t* data, std::size_t len, std::size_t at_beat, uint32_t addr,
                         uint64_t value) noexcept;
    void idle_cycles(uint32_t n) noexcept;

    // C01 / HAL-04: drive a continuous stream of RX frames with ZERO idle beats between packets
    // (s_axis_tvalid continuously high), asserting either a held MMIO request (until accepted by
    // op_ready) or continuous 1 us tick pulses starting at the specified beat index.
    struct ContinuousRxStats {
        uint64_t total_beats{0};
        uint64_t op_ready_cycles{0};
        uint64_t mmio_wait_cycles{UINT64_MAX};
        uint64_t wd_trip_beat{UINT64_MAX};
        uint64_t kill_latch_beat{UINT64_MAX};
        uint64_t fired_before_gate{0};
        uint64_t fired_after_gate{0};
        uint64_t tx_frames_total{0};
    };
    [[nodiscard]] ContinuousRxStats run_continuous_rx_burst(
        const std::vector<std::vector<uint8_t>>& frames,
        bool assert_tick, uint64_t tick_start_beat,
        bool assert_mmio, uint64_t mmio_start_beat, uint32_t mmio_addr, uint64_t mmio_value) noexcept;

    [[nodiscard]] uint64_t cycles() const noexcept;
    // Per fired order: cycles from the edge accepting RX beat 0 to the edge presenting TX beat 0.
    [[nodiscard]] const std::vector<uint32_t>& fire_latency_cycles() const noexcept;
    void clear_latency() noexcept;
    // VCD waveform of every signal in the design (GTKWave / Surfer).
    [[nodiscard]] bool open_vcd(const char* path) noexcept;
    void close_vcd() noexcept;
    // ASCII waveform of the top-level pipeline signals (one line per cycle) while enabled.
    void set_cycle_log(std::FILE* f) noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace llts::hal
