#pragma once

#include "llts/exec/gateway_inbox.hpp"

namespace llts::exec {

// TradingPipeline transport for an externally scheduled SoupBinTCP/OUCH RX.
// The owner polls MD and sends via the supplied transport. RX *only* comes from
// the captured callback. poll_once's existing ingress hook still sequences it.
template <typename Transport, std::size_t Capacity = 256>
class CallbackTransport {
public:
    explicit CallbackTransport(Transport& transport) noexcept : transport_(transport) {}

    [[nodiscard]] auto callback() const noexcept { return inbox_.callback(); }
    [[nodiscard]] GatewayState state() const noexcept { return inbox_.state(); }
    [[nodiscard]] bool can_send() const noexcept { return state() == GatewayState::OPEN; }
    void close() noexcept { inbox_.close(); }
    [[nodiscard]] bool drained() const noexcept { return inbox_.drained(); }

    [[nodiscard]] std::size_t poll_md(uint8_t* dst, std::size_t cap) noexcept {
        return can_send() ? transport_.poll_md(dst, cap) : 0;
    }
    [[nodiscard]] std::size_t poll_exec(uint8_t* dst, std::size_t cap) noexcept {
        const GatewayFrame* f = inbox_.front();
        if (f == nullptr || dst == nullptr || cap < f->size) {
            return 0;
        }
        const std::size_t n = f->size;
        std::memcpy(dst, f->bytes.data(), n);
        inbox_.consume();
        return n;
    }
    [[nodiscard]] bool send_order_wire(const uint8_t* data, std::size_t len) noexcept {
        if (!can_send()) {
            return false;
        }
        if (!transport_.send_order_wire(data, len)) {
            // A partial write or an early callback makes delivery ambiguous.
            // Keep the reservation until reports/reconciliation resolve it.
            inbox_.callback().on_disconnect();
            return false;
        }
        return true;
    }

private:
    Transport& transport_;
    GatewayInbox<GatewayFrame, Capacity> inbox_;
};

}  // namespace llts::exec
