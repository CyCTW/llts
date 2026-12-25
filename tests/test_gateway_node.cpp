#include "tests/test_framework.hpp"

#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <thread>
#include <unordered_map>

#include "llts/ipc/shm_ring.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"
#include "tests/stop_node.hpp"

using namespace llts;

LLTS_TEST(SplitGatewayNodeSequencesBothVenuesThroughOneCoreJournal) {
    const std::string dir = test::run_dir("node");
    sup::ShmNames names;
    names.set(static_cast<uint32_t>(::getpid()) ^ 0xBA0000U);
    const pid_t pid = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--run-dir", dir, "--tag", names.tag,
                                                       "--split-gateway-rx", "--duration-ms", "30000",
                                                       "--quote-interval-us", "2000"});
    LLTS_REQUIRE(pid > 0);
    test::StopNode node(pid, names.tag);

    // Wait for actual traffic on both venues instead of assuming a fixed
    // interval is enough on a contended sanitizer runner.
    using namespace std::chrono_literals;
    auto wait_until = [](auto pred) {
        const auto deadline = std::chrono::steady_clock::now() + 30s;
        while (!pred()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    };
    char name[32];
    names.make(name, sizeof(name), sup::kShmControl);
    ipc::ShmRegion ctl;
    const bool attached = wait_until([&] {
        if (!ctl.valid() && !ctl.attach(name, sizeof(sup::NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    });
    LLTS_EXPECT_TRUE(attached);
    if (attached) {
        auto* nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        LLTS_EXPECT_EQ(nc->split_gateway_rx, 1U);
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->venue_acks[0].load() >= 5 && nc->venue_acks[1].load() >= 5 &&
                   nc->procs[sup::kSlotOrdGw0].stat[sup::stat::kGwCancelsSent].load() +
                       nc->procs[sup::kSlotOrdGw1].stat[sup::stat::kGwCancelsSent].load() > 0;
        }));
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_until([&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() == 0 && nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_pending_buy.load() == 0 && nc->core_pending_sell.load() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        }));
        LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0U);
        // Observe only the cursors. Never bind as a producer or consumer.
        ipc::ShmSpscRing tap;
        names.make(name, sizeof(name), sup::kShmJournalTap);
        LLTS_EXPECT_EQ(tap.attach(name), ipc::AttachStatus::OK);
        if (tap.valid()) {
            LLTS_EXPECT_TRUE(wait_until([&] { return tap.used_slots() == 0; }));
        }
        nc->shutdown.store(1);
    }
    LLTS_EXPECT_EQ(node.wait(), 0);

    // Every report in the committed prefix must follow its NEW on the same venue.
    std::unordered_map<uint64_t, uint16_t> orders;
    std::array<unsigned, 2> acks{};
    uint64_t prev = 0;
    unsigned cancels = 0;
    using Kind = persistence::SegmentedRecordKind;
    const auto scan = persistence::MmapSegmentedJournal::scan_directory(
        dir + "/journal", [&](uint64_t seq, uint64_t, Kind kind, const uint8_t* p, uint16_t len) {
            LLTS_EXPECT_EQ(seq, prev + 1);
            prev = seq;
            if (kind == Kind::ORDER_INTENT_WAL) {
                protocol::OrderIntent o{};
                LLTS_REQUIRE(len == sizeof(o));
                std::memcpy(&o, p, len);
                if (o.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                    LLTS_EXPECT_TRUE(orders.emplace(o.client_order_id, o.header.src_id).second);
                } else {
                    LLTS_EXPECT_TRUE(orders.contains(o.client_order_id));
                    ++cancels;
                }
            } else if (kind == Kind::ORDER_EXEC_APPLIED) {
                protocol::ExecutionReport r{};
                LLTS_REQUIRE(len == sizeof(r));
                std::memcpy(&r, p, len);
                const auto it = orders.find(r.client_order_id);
                LLTS_REQUIRE(it != orders.end());
                LLTS_EXPECT_EQ(it->second, r.header.src_id);
                LLTS_REQUIRE(r.header.src_id < acks.size());
                if (r.exec_type == static_cast<uint8_t>(protocol::ExecType::NEW_ACK)) {
                    ++acks[r.header.src_id];
                }
            }
        });
    LLTS_EXPECT_EQ(scan.status, persistence::JournalScanStatus::OK);
    LLTS_EXPECT_GT(acks[0], 0U);
    LLTS_EXPECT_GT(acks[1], 0U);
    LLTS_EXPECT_GT(cancels, 0U);
    std::filesystem::remove_all(dir);
}

LLTS_TEST_MAIN()
