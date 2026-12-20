#pragma once

// Phase 4 Kernel-Bypass transport abstraction: the ZeroCopyTransport contract.
//
// One interface for every way packets can reach the trading core - standard POSIX sockets,
// in-process memory, cross-process SHM, and kernel-bypass NICs (Solarflare ef_vi, DPDK, Linux
// AF_XDP). The contract is shaped after what the bypass APIs actually do (descriptor rings over
// pre-registered buffers) so the socket backends are the special case, not the other way round.
//
// CONTRACT (checked by tests/test_phase4_transport_contract.cpp against every backend)
//
//  C1 RX ownership (lend / release).
//     rx_burst(ch, out, max) lends up to `max` received packets. Each RxPacket::data points
//     into a transport-owned buffer that stays valid and unmodified until the caller passes
//     that packet back through rx_release(). The caller never frees, the transport never
//     recycles a lent buffer. Release order is free (ef_vi / DPDK / AF_XDP all allow it).
//     Releasing an unknown or already-released buffer is a contract violation: it is ignored
//     and counted in stats().contract_violations.
//  C2 No silent overwrite. When every RX buffer is lent out, new packets are DROPPED and
//     counted in stats().rx_dropped_no_buffer - exactly what a NIC does when its fill ring /
//     mempool / posted-RX ring is empty. Lent data is never overwritten.
//  C3 Batched poll, ordered. rx_burst returns packets of one channel in arrival order and never
//     more than min(max, caps().max_burst). 0 means "nothing now" - it never blocks.
//  C4 TX ownership. tx_acquire(len) hands out a transport-owned buffer (data == nullptr ->
//     back-pressure: no free TX buffer). The caller writes the frame in place and either
//     tx_commit(slot, len) (queue it) or tx_commit(slot, 0) (abort, buffer returned).
//     tx_flush() rings the doorbell: queued frames go to the wire in commit order and the
//     number pushed is returned. Buffers return to the free pool on completion.
//  C5 Timestamps. Every RxPacket carries ts_ns and its TimestampSource; caps().rx_ts reports the
//     best source the backend offers. Consumers must not mix sources when computing Lwire.
//  C6 Zero allocation after construction (AllocationGuard-verified) and no exceptions.
//
// Backends in this file
//   InMemoryZcTransport      : in-process descriptor rings (deterministic, simulated timestamps)
//   ShmZcTransport           : cross-process ShmBytePipe; RX lends records in place (true zero copy)
//   PosixZcTransport         : UDP (MD) + TCP (exec / orders); one kernel copy into owned buffers
//   MockEfViTransport        : ef_vi model - posted RX ring, event queue, HW timestamp in prefix
//   MockDpdkTransport        : DPDK model - rte_mempool mbufs, rx_burst / pktmbuf_free / tx_burst
//   MockAfXdpTransport       : AF_XDP model - UMEM frames, fill / RX / TX / completion rings
// The three Mock* backends emulate the NIC side in memory so the contract can be verified on
// macOS; website/roadmap/phase-4 maps each call to the real library API.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/platform.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/ipc/shm_ring.hpp"

namespace llts::net {

enum class Channel : uint8_t { MD = 0, EXEC = 1 };
inline constexpr std::size_t kNumChannels = 2;

enum class TimestampSource : uint8_t {
    NONE = 0,
    SOFTWARE_POLL = 1,       // clock read by the application when the packet was polled
    KERNEL_SOFTWARE = 2,     // SO_TIMESTAMP(NS) / SO_TIMESTAMPING software RX stamp
    NIC_HARDWARE = 3,        // NIC MAC clock (ef_vi prefix, DPDK dynfield, AF_XDP rx metadata)
    SIMULATED = 4,           // supplied by a test / replay harness
};

[[nodiscard]] constexpr const char* ts_source_name(TimestampSource s) noexcept {
    switch (s) {
        case TimestampSource::NONE:
            return "none";
        case TimestampSource::SOFTWARE_POLL:
            return "sw-poll";
        case TimestampSource::KERNEL_SOFTWARE:
            return "kernel-sw";
        case TimestampSource::NIC_HARDWARE:
            return "nic-hw";
        case TimestampSource::SIMULATED:
            return "simulated";
    }
    return "?";
}

struct RxPacket {
    const uint8_t* data{nullptr};
    uint32_t len{0};
    uint32_t buf_id{0};
    uint64_t ts_ns{0};
    TimestampSource ts_src{TimestampSource::NONE};
    Channel ch{Channel::MD};
};

struct TxSlot {
    uint8_t* data{nullptr};  // nullptr = back-pressure
    uint32_t cap{0};
    uint32_t buf_id{0};
};

struct TransportCaps {
    const char* name{""};
    bool zero_copy_rx{false};   // RxPacket::data points at the buffer the wire/NIC wrote
    bool zero_copy_tx{false};   // TX buffer is handed to the wire/NIC without another copy
    bool kernel_bypass{false};
    TimestampSource rx_ts{TimestampSource::NONE};
    uint32_t max_burst{0};
    uint32_t rx_buffers{0};
    uint32_t tx_buffers{0};
    uint32_t buf_size{0};
};

struct TransportStats {
    uint64_t rx_packets{0};
    uint64_t rx_bytes{0};
    uint64_t rx_dropped_no_buffer{0};
    uint64_t tx_frames{0};
    uint64_t tx_bytes{0};
    uint64_t tx_backpressure{0};
    uint64_t contract_violations{0};
};

template <typename T>
concept ZeroCopyTransport = requires(T& t, const T& ct, Channel ch, RxPacket* pk, std::size_t n, uint32_t len,
                                     TxSlot slot) {
    { t.rx_burst(ch, pk, n) } noexcept -> std::same_as<std::size_t>;
    { t.rx_release(pk, n) } noexcept -> std::same_as<void>;
    { t.tx_acquire(len) } noexcept -> std::same_as<TxSlot>;
    { t.tx_commit(slot, len) } noexcept -> std::same_as<bool>;
    { t.tx_flush() } noexcept -> std::same_as<std::size_t>;
    { ct.caps() } noexcept -> std::same_as<TransportCaps>;
    { ct.stats() } noexcept -> std::same_as<TransportStats>;
};

namespace detail {

// Fixed-capacity FIFO of small PODs (power-of-two capacity, single thread).
template <typename T, std::size_t Cap>
class Fifo {
    static_assert(is_power_of_two(Cap));

public:
    [[nodiscard]] bool push(const T& v) noexcept {
        if (tail_ - head_ >= Cap) {
            return false;
        }
        q_[tail_++ & (Cap - 1U)] = v;
        return true;
    }
    [[nodiscard]] bool pop(T& out) noexcept {
        if (head_ == tail_) {
            return false;
        }
        out = q_[head_++ & (Cap - 1U)];
        return true;
    }
    [[nodiscard]] const T* front() const noexcept { return head_ == tail_ ? nullptr : &q_[head_ & (Cap - 1U)]; }
    [[nodiscard]] std::size_t size() const noexcept { return tail_ - head_; }
    [[nodiscard]] bool empty() const noexcept { return head_ == tail_; }
    void clear() noexcept { head_ = tail_ = 0; }

private:
    std::array<T, Cap> q_{};
    std::size_t head_{0};
    std::size_t tail_{0};
};

enum class BufState : uint8_t { FREE = 0, POSTED = 1, FILLED = 2, LENT = 3, TX_OWNED = 4, TX_QUEUED = 5 };

struct RxDesc {
    uint32_t buf_id;
    uint32_t len;
    uint64_t ts_ns;
};

// Descriptor-ring NIC model shared by the in-memory and mock kernel-bypass backends.
// The "NIC side" (nic_deliver / wire_pop) stands in for DMA and the remote peer.
//   NBuf      : packet buffers per direction (RX pool, TX pool)
//   BufSize   : bytes per buffer (2 KiB like AF_XDP default frame / DPDK default mbuf room)
template <std::size_t NBuf, std::size_t BufSize>
class DescriptorNic {
    static_assert(is_power_of_two(NBuf));

public:
    DescriptorNic() noexcept { reset(); }

    void reset() noexcept {
        for (auto& q : rx_ready_) {
            q.clear();
        }
        rx_free_.clear();
        tx_free_.clear();
        tx_queue_.clear();
        wire_.clear();
        for (uint32_t i = 0; i < NBuf; ++i) {
            rx_state_[i] = BufState::POSTED;  // all RX buffers start posted to the NIC
            (void)rx_free_.push(i);
            tx_state_[i] = BufState::FREE;
            (void)tx_free_.push(i);
        }
        stats_ = {};
    }

    // ---- NIC / peer side ----
    // DMA one received frame into a posted buffer. false + counted drop if none is posted (C2).
    [[nodiscard]] bool nic_deliver(Channel ch, const uint8_t* data, std::size_t len, uint64_t ts_ns) noexcept {
        uint32_t id = 0;
        if (len > BufSize || !rx_free_.pop(id)) {
            ++stats_.rx_dropped_no_buffer;
            return false;
        }
        std::memcpy(rx_buf_[id].data(), data, len);
        rx_state_[id] = BufState::FILLED;
        (void)rx_ready_[static_cast<std::size_t>(ch)].push(RxDesc{id, static_cast<uint32_t>(len), ts_ns});
        return true;
    }

    // Peer side: pop the next frame the application transmitted.
    [[nodiscard]] std::size_t wire_pop(uint8_t* dst, std::size_t cap) noexcept {
        const RxDesc* d = wire_.front();
        if (d == nullptr || d->len > cap) {
            return 0;
        }
        std::memcpy(dst, wire_bytes_[d->buf_id].data(), d->len);
        RxDesc out{};
        (void)wire_.pop(out);
        return out.len;
    }

    // ---- application side primitives ----
    [[nodiscard]] std::size_t rx_take(Channel ch, RxPacket* out, std::size_t max, TimestampSource src) noexcept {
        auto& q = rx_ready_[static_cast<std::size_t>(ch)];
        std::size_t n = 0;
        RxDesc d{};
        while (n < max && q.pop(d)) {
            rx_state_[d.buf_id] = BufState::LENT;
            out[n] = RxPacket{rx_buf_[d.buf_id].data(), d.len, d.buf_id, d.ts_ns, src, ch};
            ++stats_.rx_packets;
            stats_.rx_bytes += d.len;
            ++n;
        }
        return n;
    }

    // Return a lent buffer to the posted pool (fill ring / mempool / RX ring refill).
    void rx_give_back(uint32_t id) noexcept {
        if (id >= NBuf || rx_state_[id] != BufState::LENT) {
            ++stats_.contract_violations;
            return;
        }
        rx_state_[id] = BufState::POSTED;
        (void)rx_free_.push(id);
    }

    [[nodiscard]] TxSlot tx_take(uint32_t len) noexcept {
        uint32_t id = 0;
        if (len > BufSize || !tx_free_.pop(id)) {
            ++stats_.tx_backpressure;
            return {};
        }
        tx_state_[id] = BufState::TX_OWNED;
        return TxSlot{tx_buf_[id].data(), static_cast<uint32_t>(BufSize), id};
    }

    [[nodiscard]] bool tx_queue(TxSlot s, uint32_t len) noexcept {
        if (s.data == nullptr || s.buf_id >= NBuf || tx_state_[s.buf_id] != BufState::TX_OWNED || len > BufSize) {
            ++stats_.contract_violations;
            return false;
        }
        if (len == 0) {  // abort
            tx_state_[s.buf_id] = BufState::FREE;
            (void)tx_free_.push(s.buf_id);
            return true;
        }
        tx_state_[s.buf_id] = BufState::TX_QUEUED;
        return tx_queue_.push(RxDesc{s.buf_id, len, 0});
    }

    // Doorbell: "transmit" up to `max` queued frames (copy to the wire model), then either
    // complete them immediately (complete_now) or leave completions pending.
    std::size_t tx_kick(std::size_t max, bool complete_now) noexcept {
        std::size_t n = 0;
        RxDesc d{};
        while (n < max && wire_.size() < NBuf && tx_queue_.pop(d)) {
            const uint32_t slot = wire_slot_++ & (NBuf - 1U);
            std::memcpy(wire_bytes_[slot].data(), tx_buf_[d.buf_id].data(), d.len);
            (void)wire_.push(RxDesc{slot, d.len, 0});
            ++stats_.tx_frames;
            stats_.tx_bytes += d.len;
            if (complete_now) {
                tx_state_[d.buf_id] = BufState::FREE;
                (void)tx_free_.push(d.buf_id);
            } else {
                (void)tx_completions_.push(d.buf_id);
            }
            ++n;
        }
        return n;
    }

    // Reap up to `max` TX completions back into the free pool.
    std::size_t tx_reap(std::size_t max) noexcept {
        std::size_t n = 0;
        uint32_t id = 0;
        while (n < max && tx_completions_.pop(id)) {
            tx_state_[id] = BufState::FREE;
            (void)tx_free_.push(id);
            ++n;
        }
        return n;
    }

    [[nodiscard]] std::size_t rx_posted() const noexcept { return rx_free_.size(); }
    [[nodiscard]] std::size_t tx_free() const noexcept { return tx_free_.size(); }
    [[nodiscard]] std::size_t tx_pending_completions() const noexcept { return tx_completions_.size(); }
    [[nodiscard]] const TransportStats& stats() const noexcept { return stats_; }

private:
    std::array<std::array<uint8_t, BufSize>, NBuf> rx_buf_{};
    std::array<std::array<uint8_t, BufSize>, NBuf> tx_buf_{};
    std::array<std::array<uint8_t, BufSize>, NBuf> wire_bytes_{};
    std::array<BufState, NBuf> rx_state_{};
    std::array<BufState, NBuf> tx_state_{};
    std::array<Fifo<RxDesc, NBuf>, kNumChannels> rx_ready_{};
    Fifo<uint32_t, NBuf> rx_free_{};
    Fifo<uint32_t, NBuf> tx_free_{};
    Fifo<RxDesc, NBuf> tx_queue_{};
    Fifo<uint32_t, NBuf> tx_completions_{};
    Fifo<RxDesc, NBuf> wire_{};
    uint32_t wire_slot_{0};
    TransportStats stats_{};
};

}  // namespace detail

// -------------------------------------------------------------------------------------------
// InMemoryZcTransport: deterministic in-process backend (Phase 1 InMemoryWire, contract form).
// -------------------------------------------------------------------------------------------
template <std::size_t NBuf = 256, std::size_t BufSize = 2048>
class InMemoryZcTransport {
public:
    static constexpr uint32_t kMaxBurst = 32;

    [[nodiscard]] std::size_t rx_burst(Channel ch, RxPacket* out, std::size_t max) noexcept {
        return nic_.rx_take(ch, out, max < kMaxBurst ? max : kMaxBurst, TimestampSource::SIMULATED);
    }
    void rx_release(const RxPacket* pk, std::size_t n) noexcept {
        for (std::size_t i = 0; i < n; ++i) {
            nic_.rx_give_back(pk[i].buf_id);
        }
    }
    [[nodiscard]] TxSlot tx_acquire(uint32_t len) noexcept { return nic_.tx_take(len); }
    [[nodiscard]] bool tx_commit(TxSlot s, uint32_t len) noexcept { return nic_.tx_queue(s, len); }
    std::size_t tx_flush() noexcept { return nic_.tx_kick(NBuf, /*complete_now=*/true); }
    [[nodiscard]] TransportCaps caps() const noexcept {
        return TransportCaps{"in-memory", true, true, false, TimestampSource::SIMULATED, kMaxBurst,
                             static_cast<uint32_t>(NBuf), static_cast<uint32_t>(NBuf), static_cast<uint32_t>(BufSize)};
    }
    [[nodiscard]] TransportStats stats() const noexcept { return nic_.stats(); }

    // Peer side
    [[nodiscard]] bool peer_send(Channel ch, const uint8_t* d, std::size_t n, uint64_t ts_ns) noexcept {
        return nic_.nic_deliver(ch, d, n, ts_ns);
    }
    [[nodiscard]] std::size_t peer_recv(uint8_t* dst, std::size_t cap) noexcept { return nic_.wire_pop(dst, cap); }
    [[nodiscard]] std::size_t rx_posted() const noexcept { return nic_.rx_posted(); }

private:
    detail::DescriptorNic<NBuf, BufSize> nic_{};
};

// -------------------------------------------------------------------------------------------
// MockEfViTransport - Solarflare/AMD ef_vi model.
//   RX: buffers are *posted* to the VI's RX descriptor ring (ef_vi_receive_init + _push).
//       The NIC DMAs a frame (with a packet prefix carrying the HW timestamp) and raises an
//       EF_EVENT_TYPE_RX on the event queue; ef_eventq_poll returns a batch of events.
//       rx_release == re-post (ef_vi_receive_init/_push). Empty RX ring -> NIC drops.
//   TX: ef_vi_transmit(dma_addr of a pre-registered ef_memreg buffer, len); completions come
//       back as EF_EVENT_TYPE_TX events, *batched* (ef_vi_transmit_unbundle) - modelled by
//       reaping completions only every `kTxCompletionBatch` frames.
// -------------------------------------------------------------------------------------------
template <std::size_t NBuf = 256, std::size_t BufSize = 2048>
class MockEfViTransport {
public:
    static constexpr uint32_t kMaxBurst = 16;  // EF_VI_RECEIVE_BATCH
    static constexpr std::size_t kTxCompletionBatch = 8;

    [[nodiscard]] std::size_t rx_burst(Channel ch, RxPacket* out, std::size_t max) noexcept {
        return nic_.rx_take(ch, out, max < kMaxBurst ? max : kMaxBurst, TimestampSource::NIC_HARDWARE);
    }
    void rx_release(const RxPacket* pk, std::size_t n) noexcept {
        for (std::size_t i = 0; i < n; ++i) {
            nic_.rx_give_back(pk[i].buf_id);  // ef_vi_receive_init(vi, dma_addr, id)
        }
    }
    [[nodiscard]] TxSlot tx_acquire(uint32_t len) noexcept {
        TxSlot s = nic_.tx_take(len);
        if (s.data == nullptr && nic_.tx_pending_completions() > 0) {
            (void)nic_.tx_reap(NBuf);  // ef_eventq_poll -> EF_EVENT_TYPE_TX -> unbundle
            s = nic_.tx_take(len);
        }
        return s;
    }
    [[nodiscard]] bool tx_commit(TxSlot s, uint32_t len) noexcept { return nic_.tx_queue(s, len); }
    std::size_t tx_flush() noexcept {
        const std::size_t n = nic_.tx_kick(NBuf, /*complete_now=*/false);  // ef_vi_transmit
        if (nic_.tx_pending_completions() >= kTxCompletionBatch) {
            (void)nic_.tx_reap(kTxCompletionBatch);
        }
        return n;
    }
    [[nodiscard]] TransportCaps caps() const noexcept {
        return TransportCaps{"mock-ef_vi", true, true, true, TimestampSource::NIC_HARDWARE, kMaxBurst,
                             static_cast<uint32_t>(NBuf), static_cast<uint32_t>(NBuf), static_cast<uint32_t>(BufSize)};
    }
    [[nodiscard]] TransportStats stats() const noexcept { return nic_.stats(); }

    [[nodiscard]] bool peer_send(Channel ch, const uint8_t* d, std::size_t n, uint64_t ts_ns) noexcept {
        return nic_.nic_deliver(ch, d, n, ts_ns);
    }
    [[nodiscard]] std::size_t peer_recv(uint8_t* dst, std::size_t cap) noexcept { return nic_.wire_pop(dst, cap); }
    [[nodiscard]] std::size_t rx_posted() const noexcept { return nic_.rx_posted(); }

private:
    detail::DescriptorNic<NBuf, BufSize> nic_{};
};

// -------------------------------------------------------------------------------------------
// MockDpdkTransport - DPDK poll-mode-driver model.
//   RX: rte_eth_rx_burst(port, queue, mbufs, n) returns mbufs allocated from an rte_mempool;
//       the application owns them until rte_pktmbuf_free (rx_release). Mempool empty -> the
//       PMD cannot refill descriptors -> imissed / rx_nombuf drops.
//   TX: rte_pktmbuf_alloc (tx_acquire), write payload, rte_eth_tx_burst (tx_flush). The PMD
//       frees transmitted mbufs lazily on a later tx_burst (tx_free_thresh) - modelled by
//       reaping completions at the start of each flush.
//   Timestamp: RTE_MBUF_DYNFIELD_TIMESTAMP_NAME (rte_mbuf_dyn_rx_timestamp_register).
// -------------------------------------------------------------------------------------------
template <std::size_t NBuf = 256, std::size_t BufSize = 2048>
class MockDpdkTransport {
public:
    static constexpr uint32_t kMaxBurst = 32;  // typical RX burst size

    [[nodiscard]] std::size_t rx_burst(Channel ch, RxPacket* out, std::size_t max) noexcept {
        return nic_.rx_take(ch, out, max < kMaxBurst ? max : kMaxBurst, TimestampSource::NIC_HARDWARE);
    }
    void rx_release(const RxPacket* pk, std::size_t n) noexcept {
        for (std::size_t i = 0; i < n; ++i) {
            nic_.rx_give_back(pk[i].buf_id);  // rte_pktmbuf_free
        }
    }
    [[nodiscard]] TxSlot tx_acquire(uint32_t len) noexcept { return nic_.tx_take(len); }  // rte_pktmbuf_alloc
    [[nodiscard]] bool tx_commit(TxSlot s, uint32_t len) noexcept { return nic_.tx_queue(s, len); }
    std::size_t tx_flush() noexcept {
        (void)nic_.tx_reap(NBuf);  // tx_free_thresh: free mbufs sent by the previous burst
        return nic_.tx_kick(NBuf, /*complete_now=*/false);  // rte_eth_tx_burst
    }
    [[nodiscard]] TransportCaps caps() const noexcept {
        return TransportCaps{"mock-dpdk", true, true, true, TimestampSource::NIC_HARDWARE, kMaxBurst,
                             static_cast<uint32_t>(NBuf), static_cast<uint32_t>(NBuf), static_cast<uint32_t>(BufSize)};
    }
    [[nodiscard]] TransportStats stats() const noexcept { return nic_.stats(); }

    [[nodiscard]] bool peer_send(Channel ch, const uint8_t* d, std::size_t n, uint64_t ts_ns) noexcept {
        return nic_.nic_deliver(ch, d, n, ts_ns);
    }
    [[nodiscard]] std::size_t peer_recv(uint8_t* dst, std::size_t cap) noexcept { return nic_.wire_pop(dst, cap); }
    [[nodiscard]] std::size_t rx_posted() const noexcept { return nic_.rx_posted(); }

private:
    detail::DescriptorNic<NBuf, BufSize> nic_{};
};

// -------------------------------------------------------------------------------------------
// MockAfXdpTransport - Linux AF_XDP (XSK) model.
//   UMEM: one registered area split into frames. Four single-producer rings:
//     FILL (user -> kernel: empty frames for RX)   RX (kernel -> user: filled descriptors)
//     TX   (user -> kernel: frames to send)        COMPLETION (kernel -> user: sent frames)
//   rx_burst  = xsk_ring_cons__peek(RX) ... __release;  rx_release = xsk_ring_prod__submit(FILL)
//   tx_acquire= take a free UMEM frame (user-managed free list, refilled from COMPLETION)
//   tx_commit = xsk_ring_prod__reserve/submit(TX);      tx_flush = sendto(xsk_fd, MSG_DONTWAIT)
//   Empty FILL ring -> the driver drops (rx_dropped / "fill ring empty").
//   Timestamp: XDP RX metadata kfunc bpf_xdp_metadata_rx_timestamp (kernel >= 6.3) -> NIC HW.
// -------------------------------------------------------------------------------------------
template <std::size_t NBuf = 256, std::size_t BufSize = 2048>
class MockAfXdpTransport {
public:
    static constexpr uint32_t kMaxBurst = 64;

    [[nodiscard]] std::size_t rx_burst(Channel ch, RxPacket* out, std::size_t max) noexcept {
        return nic_.rx_take(ch, out, max < kMaxBurst ? max : kMaxBurst, TimestampSource::NIC_HARDWARE);
    }
    void rx_release(const RxPacket* pk, std::size_t n) noexcept {
        for (std::size_t i = 0; i < n; ++i) {
            nic_.rx_give_back(pk[i].buf_id);  // back onto the FILL ring
        }
    }
    [[nodiscard]] TxSlot tx_acquire(uint32_t len) noexcept {
        if (nic_.tx_free() == 0) {
            (void)nic_.tx_reap(NBuf);  // drain COMPLETION ring
        }
        return nic_.tx_take(len);
    }
    [[nodiscard]] bool tx_commit(TxSlot s, uint32_t len) noexcept { return nic_.tx_queue(s, len); }
    std::size_t tx_flush() noexcept { return nic_.tx_kick(NBuf, /*complete_now=*/false); }  // sendto() kick
    [[nodiscard]] TransportCaps caps() const noexcept {
        return TransportCaps{"mock-af_xdp", true, true, true, TimestampSource::NIC_HARDWARE, kMaxBurst,
                             static_cast<uint32_t>(NBuf), static_cast<uint32_t>(NBuf), static_cast<uint32_t>(BufSize)};
    }
    [[nodiscard]] TransportStats stats() const noexcept { return nic_.stats(); }

    [[nodiscard]] bool peer_send(Channel ch, const uint8_t* d, std::size_t n, uint64_t ts_ns) noexcept {
        return nic_.nic_deliver(ch, d, n, ts_ns);
    }
    [[nodiscard]] std::size_t peer_recv(uint8_t* dst, std::size_t cap) noexcept { return nic_.wire_pop(dst, cap); }
    [[nodiscard]] std::size_t rx_posted() const noexcept { return nic_.rx_posted(); }

private:
    detail::DescriptorNic<NBuf, BufSize> nic_{};
};

// -------------------------------------------------------------------------------------------
// ShmZcTransport: cross-process SHM byte pipes. RX lends records *in place* in the shared ring
// (true zero copy); records are handed back to the writer in ring order as soon as every
// earlier lent record has been released (out-of-order releases are parked).
// TX buffers are local staging slots copied into the outbound pipe on flush (one copy).
// -------------------------------------------------------------------------------------------
template <typename ClockT, std::size_t MaxLent = 64, std::size_t NTx = 64, std::size_t TxBufSize = 2048>
class ShmZcTransport {
    static_assert(is_power_of_two(MaxLent) && is_power_of_two(NTx));

public:
    static constexpr uint32_t kMaxBurst = 32;

    ShmZcTransport(const ClockT& clock, ipc::ShmBytePipe* md_in, ipc::ShmBytePipe* exec_in,
                   ipc::ShmBytePipe* order_out) noexcept
        : clock_(clock), out_(order_out) {
        in_[0] = md_in;
        in_[1] = exec_in;
        for (std::size_t c = 0; c < kNumChannels; ++c) {
            if (in_[c] != nullptr) {
                cursor_[c] = in_[c]->read_pos();
            }
        }
        for (uint32_t i = 0; i < NTx; ++i) {
            (void)tx_free_.push(i);
        }
    }

    [[nodiscard]] std::size_t rx_burst(Channel ch, RxPacket* out, std::size_t max) noexcept {
        const auto c = static_cast<std::size_t>(ch);
        ipc::ShmBytePipe* p = in_[c];
        if (p == nullptr) {
            return 0;
        }
        if (max > kMaxBurst) {
            max = kMaxBurst;
        }
        std::size_t n = 0;
        const uint64_t ts = clock_.now_ns();
        while (n < max && lent_[c].size() < MaxLent) {
            std::size_t len = 0;
            uint32_t tag = 0;
            const uint8_t* d = p->peek_at(cursor_[c], len, tag);
            if (d == nullptr) {
                break;
            }
            const uint64_t pos = cursor_[c];
            cursor_[c] += ipc::ShmBytePipe::record_bytes(len);
            const auto id = static_cast<uint32_t>((seq_[c]++ & (MaxLent - 1U)) | (static_cast<uint32_t>(c) << 30U));
            (void)lent_[c].push(Lent{pos, cursor_[c], id, false});
            out[n] = RxPacket{d, static_cast<uint32_t>(len), id, ts, TimestampSource::SOFTWARE_POLL, ch};
            ++stats_.rx_packets;
            stats_.rx_bytes += len;
            ++n;
        }
        return n;
    }

    void rx_release(const RxPacket* pk, std::size_t n) noexcept {
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t c = pk[i].buf_id >> 30U;
            if (c >= kNumChannels || !mark_released(c, pk[i].buf_id)) {
                ++stats_.contract_violations;
                continue;
            }
            // Hand back the released prefix to the writer.
            Lent head{};
            uint64_t release_pos = 0;
            bool any = false;
            while (const Lent* f = lent_[c].front()) {
                if (!f->released) {
                    break;
                }
                (void)lent_[c].pop(head);
                release_pos = head.end;
                any = true;
            }
            if (any) {
                in_[c]->release_to(release_pos);
            }
        }
    }

    [[nodiscard]] TxSlot tx_acquire(uint32_t len) noexcept {
        uint32_t id = 0;
        if (len > TxBufSize || !tx_free_.pop(id)) {
            ++stats_.tx_backpressure;
            return {};
        }
        return TxSlot{tx_buf_[id].data(), static_cast<uint32_t>(TxBufSize), id};
    }
    [[nodiscard]] bool tx_commit(TxSlot s, uint32_t len) noexcept {
        if (s.data == nullptr || s.buf_id >= NTx || len > TxBufSize) {
            ++stats_.contract_violations;
            return false;
        }
        if (len == 0) {
            return tx_free_.push(s.buf_id);
        }
        return tx_q_.push(TxRec{s.buf_id, len});
    }
    std::size_t tx_flush() noexcept {
        std::size_t n = 0;
        while (const TxRec* r = tx_q_.front()) {
            if (out_ == nullptr || !out_->write(tx_buf_[r->id].data(), r->len, 0)) {
                break;  // pipe full: keep queued (back-pressure stays visible to the caller)
            }
            ++stats_.tx_frames;
            stats_.tx_bytes += r->len;
            TxRec done{};
            (void)tx_q_.pop(done);
            (void)tx_free_.push(done.id);
            ++n;
        }
        return n;
    }
    [[nodiscard]] TransportCaps caps() const noexcept {
        return TransportCaps{"shm", true, false, false, TimestampSource::SOFTWARE_POLL, kMaxBurst,
                             static_cast<uint32_t>(MaxLent), static_cast<uint32_t>(NTx),
                             static_cast<uint32_t>(TxBufSize)};
    }
    [[nodiscard]] TransportStats stats() const noexcept { return stats_; }

private:
    struct Lent {
        uint64_t pos;
        uint64_t end;
        uint32_t id;
        bool released;
    };
    struct TxRec {
        uint32_t id;
        uint32_t len;
    };

    [[nodiscard]] bool mark_released(std::size_t c, uint32_t id) noexcept {
        // Lent entries are few (<= MaxLent); a linear scan of the outstanding window is cheap.
        auto& q = lent_[c];
        for (std::size_t k = 0; k < q.size(); ++k) {
            Lent* e = q.at(k);
            if (e->id == id) {
                if (e->released) {
                    return false;
                }
                e->released = true;
                return true;
            }
        }
        return false;
    }

    template <typename T, std::size_t Cap>
    class IndexableFifo {
    public:
        [[nodiscard]] bool push(const T& v) noexcept {
            if (tail_ - head_ >= Cap) {
                return false;
            }
            q_[tail_++ & (Cap - 1U)] = v;
            return true;
        }
        [[nodiscard]] bool pop(T& out) noexcept {
            if (head_ == tail_) {
                return false;
            }
            out = q_[head_++ & (Cap - 1U)];
            return true;
        }
        [[nodiscard]] const T* front() const noexcept { return head_ == tail_ ? nullptr : &q_[head_ & (Cap - 1U)]; }
        [[nodiscard]] T* at(std::size_t k) noexcept { return &q_[(head_ + k) & (Cap - 1U)]; }
        [[nodiscard]] std::size_t size() const noexcept { return tail_ - head_; }

    private:
        std::array<T, Cap> q_{};
        std::size_t head_{0};
        std::size_t tail_{0};
    };

    const ClockT& clock_;
    std::array<ipc::ShmBytePipe*, kNumChannels> in_{};
    ipc::ShmBytePipe* out_{nullptr};
    std::array<uint64_t, kNumChannels> cursor_{};
    std::array<uint64_t, kNumChannels> seq_{};
    std::array<IndexableFifo<Lent, MaxLent>, kNumChannels> lent_{};
    std::array<std::array<uint8_t, TxBufSize>, NTx> tx_buf_{};
    detail::Fifo<uint32_t, NTx> tx_free_{};
    detail::Fifo<TxRec, NTx> tx_q_{};
    TransportStats stats_{};
};

// -------------------------------------------------------------------------------------------
// PosixZcTransport: standard sockets behind the same contract. MD = non-blocking UDP,
// EXEC = non-blocking TCP byte stream, orders = TCP (TCP_NODELAY). recv() copies from the
// kernel into transport-owned RX buffers (one copy - the cost kernel bypass removes); TX
// buffers are sent with send() on flush. Software poll timestamps.
// -------------------------------------------------------------------------------------------
template <typename ClockT, std::size_t NBuf = 64, std::size_t BufSize = 2048>
class PosixZcTransport {
public:
    static constexpr uint32_t kMaxBurst = 16;

    explicit PosixZcTransport(const ClockT& clock) noexcept : clock_(clock) {
        for (uint32_t i = 0; i < NBuf; ++i) {
            (void)rx_free_.push(i);
            (void)tx_free_.push(i);
        }
    }
    ~PosixZcTransport() noexcept { close_all(); }
    PosixZcTransport(const PosixZcTransport&) = delete;
    PosixZcTransport& operator=(const PosixZcTransport&) = delete;

    // Same socket setup as core::PosixLoopbackTransport (reuse its helpers by composition).
    [[nodiscard]] bool bind_udp_receiver(uint16_t& out_port) noexcept { return sock_.bind_udp_receiver(out_port); }
    [[nodiscard]] bool connect_tcp(uint16_t port) noexcept { return sock_.connect_tcp(port); }
    void close_all() noexcept { sock_.close_all(); }

    [[nodiscard]] std::size_t rx_burst(Channel ch, RxPacket* out, std::size_t max) noexcept {
        if (max > kMaxBurst) {
            max = kMaxBurst;
        }
        std::size_t n = 0;
        while (n < max) {
            uint32_t id = 0;
            if (!rx_free_.pop(id)) {
                // Every buffer lent: leave data in the kernel socket buffer (never overwrite).
                break;
            }
            const std::size_t got = ch == Channel::MD ? sock_.poll_md(rx_buf_[id].data(), BufSize)
                                                      : sock_.poll_exec(rx_buf_[id].data(), BufSize);
            if (got == 0) {
                (void)rx_free_.push(id);
                break;
            }
            lent_[id] = true;
            out[n] = RxPacket{rx_buf_[id].data(), static_cast<uint32_t>(got), id, clock_.now_ns(),
                              TimestampSource::SOFTWARE_POLL, ch};
            ++stats_.rx_packets;
            stats_.rx_bytes += got;
            ++n;
        }
        return n;
    }
    void rx_release(const RxPacket* pk, std::size_t n) noexcept {
        for (std::size_t i = 0; i < n; ++i) {
            const uint32_t id = pk[i].buf_id;
            if (id >= NBuf || !lent_[id]) {
                ++stats_.contract_violations;
                continue;
            }
            lent_[id] = false;
            (void)rx_free_.push(id);
        }
    }
    [[nodiscard]] TxSlot tx_acquire(uint32_t len) noexcept {
        uint32_t id = 0;
        if (len > BufSize || !tx_free_.pop(id)) {
            ++stats_.tx_backpressure;
            return {};
        }
        return TxSlot{tx_buf_[id].data(), static_cast<uint32_t>(BufSize), id};
    }
    [[nodiscard]] bool tx_commit(TxSlot s, uint32_t len) noexcept {
        if (s.data == nullptr || s.buf_id >= NBuf || len > BufSize) {
            ++stats_.contract_violations;
            return false;
        }
        if (len == 0) {
            return tx_free_.push(s.buf_id);
        }
        return tx_q_.push(detail::RxDesc{s.buf_id, len, 0});
    }
    std::size_t tx_flush() noexcept {
        std::size_t n = 0;
        detail::RxDesc d{};
        while (tx_q_.pop(d)) {
            if (sock_.send_order_wire(tx_buf_[d.buf_id].data(), d.len)) {
                ++stats_.tx_frames;
                stats_.tx_bytes += d.len;
                ++n;
            }
            (void)tx_free_.push(d.buf_id);
        }
        return n;
    }
    [[nodiscard]] TransportCaps caps() const noexcept {
        return TransportCaps{"posix-udp-tcp", false, false, false, TimestampSource::SOFTWARE_POLL, kMaxBurst,
                             static_cast<uint32_t>(NBuf), static_cast<uint32_t>(NBuf), static_cast<uint32_t>(BufSize)};
    }
    [[nodiscard]] TransportStats stats() const noexcept { return stats_; }

private:
    const ClockT& clock_;
    core::PosixLoopbackTransport sock_{};
    std::array<std::array<uint8_t, BufSize>, NBuf> rx_buf_{};
    std::array<std::array<uint8_t, BufSize>, NBuf> tx_buf_{};
    std::array<bool, NBuf> lent_{};
    detail::Fifo<uint32_t, NBuf> rx_free_{};
    detail::Fifo<uint32_t, NBuf> tx_free_{};
    detail::Fifo<detail::RxDesc, NBuf> tx_q_{};
    TransportStats stats_{};
};

// -------------------------------------------------------------------------------------------
// Pipeline glue
// -------------------------------------------------------------------------------------------

// Order egress through the contract: TransportConcept::send_order_wire on top of any
// ZeroCopyTransport (tx_acquire -> write in place -> tx_commit -> tx_flush). Optionally hashes
// every transmitted byte so different backends can be compared bit-for-bit.
template <ZeroCopyTransport ZcT>
class ZcEgressAdapter {
public:
    explicit ZcEgressAdapter(ZcT& zc) noexcept : zc_(zc) {}

    // TransportConcept: RX goes through drive_zero_copy(), not through these copy-based polls.
    [[nodiscard]] std::size_t poll_md(uint8_t*, std::size_t) noexcept { return 0; }
    [[nodiscard]] std::size_t poll_exec(uint8_t*, std::size_t) noexcept { return 0; }

    [[nodiscard]] bool send_order_wire(const uint8_t* data, std::size_t len) noexcept {
        const TxSlot s = zc_.tx_acquire(static_cast<uint32_t>(len));
        if (s.data == nullptr) {
            ++tx_failed_;
            return false;
        }
        std::memcpy(s.data, data, len);
        if (!zc_.tx_commit(s, static_cast<uint32_t>(len))) {
            ++tx_failed_;
            return false;
        }
        (void)zc_.tx_flush();
        if (hash_) {
            sha_.update(data, len);
        }
        return true;
    }

    void enable_sha(bool on) noexcept {
        hash_ = on;
        sha_.reset();
    }
    [[nodiscard]] common::Sha256& sha() noexcept { return sha_; }
    [[nodiscard]] uint64_t tx_failed() const noexcept { return tx_failed_; }

private:
    ZcT& zc_;
    common::Sha256 sha_{};
    bool hash_{false};
    uint64_t tx_failed_{0};
};

// Zero-copy ingress: hand lent buffers straight to the pipeline (exec first, like poll_once),
// then release them. Returns frames processed.
template <ZeroCopyTransport ZcT, typename Pipe, typename OnFrame>
std::size_t drive_zero_copy(ZcT& zc, Pipe& pipe, OnFrame&& on_frame, std::size_t burst = 16) noexcept {
    std::array<RxPacket, 64> pk{};
    if (burst > pk.size()) {
        burst = pk.size();
    }
    std::size_t work = 0;
    std::size_t n = zc.rx_burst(Channel::EXEC, pk.data(), burst);
    for (std::size_t i = 0; i < n; ++i) {
        on_frame(pk[i]);
        (void)pipe.on_exec_wire_bytes(pk[i].data, pk[i].len);
    }
    zc.rx_release(pk.data(), n);
    work += n;
    n = zc.rx_burst(Channel::MD, pk.data(), burst);
    for (std::size_t i = 0; i < n; ++i) {
        on_frame(pk[i]);
        (void)pipe.on_md_datagram(pk[i].data, pk[i].len);
    }
    zc.rx_release(pk.data(), n);
    work += n;
    return work;
}

template <ZeroCopyTransport ZcT, typename Pipe>
std::size_t drive_zero_copy(ZcT& zc, Pipe& pipe, std::size_t burst = 16) noexcept {
    return drive_zero_copy(zc, pipe, [](const RxPacket&) noexcept {}, burst);
}

static_assert(ZeroCopyTransport<InMemoryZcTransport<16, 256>>);
static_assert(ZeroCopyTransport<MockEfViTransport<16, 256>>);
static_assert(ZeroCopyTransport<MockDpdkTransport<16, 256>>);
static_assert(ZeroCopyTransport<MockAfXdpTransport<16, 256>>);
static_assert(core::TransportConcept<ZcEgressAdapter<InMemoryZcTransport<16, 256>>>);

}  // namespace llts::net
