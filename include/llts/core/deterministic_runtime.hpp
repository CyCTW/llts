#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/clock.hpp"
#include "llts/core/book_view.hpp"
#include "llts/core/matching_engine.hpp"
#include "llts/core/oms_risk.hpp"
#include "llts/memory/spsc_ring.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::core {

// Tagged single-slot or multi-slot canonical event record for deterministic replay & journaling.
struct alignas(64) JournalFrame {
    alignas(64) uint8_t bytes[protocol::kBlockSize * protocol::kMaxSpanSlots]{};
    uint8_t slot_count{1};
    uint16_t type{0};

    template <typename EventT>
    static JournalFrame from_event(const EventT& evt) noexcept {
        JournalFrame f{};
        std::memcpy(f.bytes, &evt, sizeof(EventT));
        f.slot_count = EventT::kSlotCount;
        f.type = static_cast<uint16_t>(EventT::kEventType);
        return f;
    }

    template <typename EventT>
    [[nodiscard]] const EventT& as() const noexcept {
        return *reinterpret_cast<const EventT*>(bytes);
    }
};

// Single-core deterministic trading runtime combining:
//   - SimulatedClock
//   - BookView (L2/L3 deltas + MarketBook5Snapshot anti-torn-book)
//   - OmsEngine + WorstCaseRiskManager
//   - MiniMatchingEngine (FIFO price-time priority)
//   - Deferred event queue (strictly non-recursive report delivery)
//   - Optional append-only event journal for crash-boundary replay verification
template <std::size_t QueueSlots = 1024, std::size_t MaxJournal = 4096>
class DeterministicRuntime {
public:
    explicit DeterministicRuntime(RiskConfig risk_cfg = {}) noexcept
        : risk_cfg_(risk_cfg), oms_(risk_cfg) {
        (void)event_queue_.init(QueueSlots, /*prefer_mirrored=*/true);
        reset(risk_cfg);
    }

    void reset(RiskConfig risk_cfg) noexcept {
        risk_cfg_ = risk_cfg;
        clock_.set_ns(0);
        book_.reset();
        oms_.reset(risk_cfg);
        exchange_.reset();
        journal_size_ = 0;
        replaying_ = false;
        processed_events_ = 0;
        book_callbacks_ = 0;
        // Drain any leftover queue frames.
        while (const auto* hdr = event_queue_.peek()) {
            event_queue_.consume(hdr->slot_count);
        }
    }

    // Reset ONLY OMS/local state (simulating a local core crash while exchange keeps running),
    // then replay recorded journal frames [0, replay_count) with FLAG_REPLAY so zero duplicate
    // NEW orders are sent to the simulated exchange!
    void simulate_crash_and_recover(std::size_t replay_count) noexcept {
        oms_.reset(risk_cfg_);
        book_.reset();
        replaying_ = true;
        const std::size_t limit = (replay_count < journal_size_) ? replay_count : journal_size_;
        for (std::size_t i = 0; i < limit; ++i) {
            dispatch_frame_local_only(journal_[i]);
        }
        replaying_ = false;
    }

    template <typename EventT>
    bool schedule(const EventT& evt) noexcept {
        return event_queue_.try_push(evt);
    }

    // Step one event from the deferred queue. Returns false if queue is empty.
    bool step_one() noexcept {
        const auto* hdr = event_queue_.peek();
        if (hdr == nullptr) {
            return false;
        }
        const uint8_t sc = hdr->slot_count;
        const auto evt_type = static_cast<protocol::EventType>(hdr->type);

        // Copy frame out before consuming so dispatch can safely schedule follow-up events.
        JournalFrame frame{};
        frame.slot_count = sc;
        frame.type = hdr->type;
        std::memcpy(frame.bytes, hdr, static_cast<std::size_t>(sc) * protocol::kBlockSize);
        event_queue_.consume(sc);

        if (hdr->ts_ns > clock_.now_ns()) {
            clock_.set_ns(hdr->ts_ns);
        }

        switch (evt_type) {
            case protocol::EventType::MARKET_DELTA: {
                const auto& evt = frame.as<protocol::MarketDeltaEvent>();
                record_journal(frame);
                book_.apply_delta(evt, [this](const BookView&) noexcept { ++book_callbacks_; });
                break;
            }
            case protocol::EventType::MARKET_BOOK5_SNAPSHOT: {
                const auto& snap = frame.as<protocol::MarketBook5Snapshot>();
                record_journal(frame);
                book_.apply_book5_snapshot(snap,
                                           [this](const BookView&) noexcept { ++book_callbacks_; });
                break;
            }
            case protocol::EventType::ORDER_INTENT: {
                const auto& intent = frame.as<protocol::OrderIntent>();
                const bool is_client = (intent.header.src_id == 1);
                const auto action = static_cast<protocol::OrderAction>(intent.action);

                if (is_client) {
                    if (action == protocol::OrderAction::NEW) {
                        const auto rej = oms_.submit_new(intent);
                        record_journal(frame);
                        if (rej == protocol::RejectReason::NONE && !replaying_) {
                            exchange_.submit_order(
                                intent, clock_.now_ns(),
                                [this](const protocol::ExecutionReport& rpt) noexcept {
                                    (void)event_queue_.try_push(rpt);
                                });
                        }
                    } else if (action == protocol::OrderAction::CANCEL) {
                        const auto rej = oms_.request_cancel(intent.orig_client_order_id);
                        record_journal(frame);
                        if (rej == protocol::RejectReason::NONE && !replaying_) {
                            exchange_.cancel_order(
                                intent.orig_client_order_id, clock_.now_ns(),
                                [this](const protocol::ExecutionReport& rpt) noexcept {
                                    (void)event_queue_.try_push(rpt);
                                });
                        }
                    }
                } else {
                    // Counterparty flow directly into the matching engine (never recorded as OMS order).
                    if (action == protocol::OrderAction::NEW) {
                        exchange_.submit_order(
                            intent, clock_.now_ns(),
                            [this](const protocol::ExecutionReport& rpt) noexcept {
                                (void)event_queue_.try_push(rpt);
                            });
                    } else if (action == protocol::OrderAction::CANCEL) {
                        exchange_.cancel_order(
                            intent.orig_client_order_id, clock_.now_ns(),
                            [this](const protocol::ExecutionReport& rpt) noexcept {
                                (void)event_queue_.try_push(rpt);
                            });
                    }
                }
                break;
            }
            case protocol::EventType::EXECUTION_REPORT: {
                const auto& rpt = frame.as<protocol::ExecutionReport>();
                record_journal(frame);
                (void)oms_.on_execution_report(rpt);
                break;
            }
            case protocol::EventType::CONTROL_COMMAND: {
                const auto& cmd = frame.as<protocol::ControlCommand>();
                record_journal(frame);
                const auto ct = static_cast<protocol::ControlCmdType>(cmd.cmd_type);
                if (ct == protocol::ControlCmdType::ARM_TRADING) {
                    oms_.risk().set_trading_armed(true);
                } else if (ct == protocol::ControlCmdType::DISARM_TRADING ||
                           ct == protocol::ControlCmdType::LOCK_NEW_ORDERS) {
                    oms_.risk().set_trading_armed(false);
                } else if (ct == protocol::ControlCmdType::KILL_SWITCH) {
                    oms_.risk().trip_kill_switch();
                }
                break;
            }
            default:
                break;
        }

        ++processed_events_;
        return true;
    }

    std::size_t drain_all() noexcept {
        std::size_t n = 0;
        while (step_one()) {
            ++n;
        }
        return n;
    }

    [[nodiscard]] const common::SimulatedClock& clock() const noexcept { return clock_; }
    [[nodiscard]] common::SimulatedClock& clock() noexcept { return clock_; }
    [[nodiscard]] const BookView& book() const noexcept { return book_; }
    [[nodiscard]] const OmsEngine<>& oms() const noexcept { return oms_; }
    [[nodiscard]] const MiniMatchingEngine<>& exchange() const noexcept { return exchange_; }
    [[nodiscard]] std::size_t journal_size() const noexcept { return journal_size_; }
    [[nodiscard]] uint64_t processed_events() const noexcept { return processed_events_; }
    [[nodiscard]] uint64_t book_callbacks() const noexcept { return book_callbacks_; }

    [[nodiscard]] uint64_t combined_state_hash() const noexcept {
        uint64_t h = kFnv1aOffsetBasis;
        h = fnv1a_mix(h, book_.state_hash());
        h = fnv1a_mix(h, oms_.state_hash());
        h = fnv1a_mix(h, exchange_.match_checksum());
        return h;
    }

private:
    void record_journal(const JournalFrame& frame) noexcept {
        if (!replaying_ && journal_size_ < MaxJournal) {
            journal_[journal_size_++] = frame;
        }
    }

    void dispatch_frame_local_only(const JournalFrame& frame) noexcept {
        const auto evt_type = static_cast<protocol::EventType>(frame.type);
        switch (evt_type) {
            case protocol::EventType::MARKET_DELTA:
                book_.apply_delta(frame.as<protocol::MarketDeltaEvent>(),
                                  [](const BookView&) noexcept {});
                break;
            case protocol::EventType::MARKET_BOOK5_SNAPSHOT:
                book_.apply_book5_snapshot(frame.as<protocol::MarketBook5Snapshot>(),
                                           [](const BookView&) noexcept {});
                break;
            case protocol::EventType::ORDER_INTENT: {
                const auto& intent = frame.as<protocol::OrderIntent>();
                const auto action = static_cast<protocol::OrderAction>(intent.action);
                if (action == protocol::OrderAction::NEW) {
                    (void)oms_.submit_new(intent);
                } else if (action == protocol::OrderAction::CANCEL) {
                    (void)oms_.request_cancel(intent.orig_client_order_id);
                }
                break;
            }
            case protocol::EventType::EXECUTION_REPORT:
                (void)oms_.on_execution_report(frame.as<protocol::ExecutionReport>());
                break;
            case protocol::EventType::CONTROL_COMMAND: {
                const auto& cmd = frame.as<protocol::ControlCommand>();
                const auto ct = static_cast<protocol::ControlCmdType>(cmd.cmd_type);
                if (ct == protocol::ControlCmdType::ARM_TRADING) {
                    oms_.risk().set_trading_armed(true);
                } else if (ct == protocol::ControlCmdType::DISARM_TRADING ||
                           ct == protocol::ControlCmdType::LOCK_NEW_ORDERS) {
                    oms_.risk().set_trading_armed(false);
                } else if (ct == protocol::ControlCmdType::KILL_SWITCH) {
                    oms_.risk().trip_kill_switch();
                }
                break;
            }
            default:
                break;
        }
    }

    RiskConfig risk_cfg_{};
    common::SimulatedClock clock_{};
    BookView book_{};
    OmsEngine<> oms_{};
    MiniMatchingEngine<> exchange_{};
    memory::SpanningSpscRing event_queue_{};
    std::array<JournalFrame, MaxJournal> journal_{};
    std::size_t journal_size_{0};
    bool replaying_{false};
    uint64_t processed_events_{0};
    uint64_t book_callbacks_{0};
};

}  // namespace llts::core
