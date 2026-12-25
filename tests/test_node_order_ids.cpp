// IPC-04: ClOrdID uniqueness of llts_node strategies across strategy restarts and across
// supervisor reboots on the same run directory (whose journal core replays).
//   - unit: the generator of one strategy incarnation, keyed by (boot_epoch, generation)
//   - end to end: two boots on one --run-dir; every NEW ClOrdID in the shared journal is unique

#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <unordered_set>
#include <vector>

#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/supervisor/node_order_ids.hpp"
#include "tests/test_framework.hpp"

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

using namespace llts;

namespace {

std::vector<uint64_t> first_ids(uint64_t boot, uint32_t gen, uint8_t sid, std::size_t n) {
    auto g = sup::strategy_order_ids(boot, gen, sid);
    std::vector<uint64_t> v;
    for (std::size_t i = 0; i < n; ++i) {
        v.push_back(g.next());
    }
    return v;
}

bool overlap(const std::vector<uint64_t>& a, const std::vector<uint64_t>& b) {
    const std::unordered_set<uint64_t> s(a.begin(), a.end());
    for (uint64_t x : b) {
        if (s.count(x) != 0) {
            return true;
        }
    }
    return false;
}

// NEW intents journaled by core, in journal order.
std::vector<protocol::OrderIntent> journaled_news(const std::string& dir) {
    std::vector<protocol::OrderIntent> v;
    (void)persistence::MmapSegmentedJournal::scan_directory(
        dir, [&](uint64_t, uint64_t, persistence::SegmentedRecordKind kind, const uint8_t* p, uint16_t n) {
            if (kind == persistence::SegmentedRecordKind::ORDER_INTENT_WAL && n == sizeof(protocol::OrderIntent)) {
                protocol::OrderIntent oi{};
                std::memcpy(&oi, p, n);
                if (oi.action == static_cast<uint8_t>(protocol::OrderAction::NEW) && oi.header.seq != 0) {
                    v.push_back(oi);
                }
            }
        });
    return v;
}

int run_node(const std::string& args) {
    const std::string cmd = std::string(LLTS_NODE_PATH) + " supervisor " + args + " > /dev/null 2>&1";
    const int st = std::system(cmd.c_str());
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

}  // namespace

LLTS_TEST(StrategyRestartsWithinOneBootNeverReuseIds) {
    // 64+ restarts of one strategy in a single boot (generation wraps a 6-bit field)
    const auto base = first_ids(1, 1, 0, 1000);
    for (uint32_t gen = 2; gen <= 300; ++gen) {
        if (overlap(base, first_ids(1, gen, 0, 1000))) {
            std::printf("  generation %u reuses generation 1's ClOrdIDs\n", gen);
            LLTS_EXPECT_TRUE(false);
            return;
        }
    }
}

LLTS_TEST(RebootOnSameRunDirNeverReusesIds) {
    // boot_epoch is persisted in <run-dir>/boot_epoch and incremented on every cold start
    for (uint64_t boot = 2; boot <= 300; ++boot) {
        if (overlap(first_ids(1, 1, 0, 1000), first_ids(boot, 1, 0, 1000))) {
            std::printf("  boot %llu (generation 1) reuses boot 1's ClOrdIDs\n", static_cast<unsigned long long>(boot));
            LLTS_EXPECT_TRUE(false);
            return;
        }
    }
}

LLTS_TEST(StrategiesNeverShareIdsAndStrategyFieldDecodes) {
    LLTS_EXPECT_FALSE(overlap(first_ids(7, 3, 0, 1000), first_ids(7, 3, 1, 1000)));
    for (uint64_t id : first_ids(4100, 4097, 1, 10)) {
        LLTS_EXPECT_EQ(exec::OrderIdCodec::strategy_id(id), 1U);  // core's orphan adoption decodes it
    }
}

LLTS_TEST(NodeTwoBootsOnOneRunDirJournalHasUniqueClOrdIds) {
    char tag[16];
    std::snprintf(tag, sizeof(tag), "%06x", (0xBU << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU));
    const std::string dir = test::run_dir(std::string("node-") + tag);
    test::Leftovers::get().node(tag);
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    const std::string args = std::string("--duration-ms 1500 --tag ") + tag + " --run-dir " + dir;
    LLTS_REQUIRE(run_node(args) == 0);
    const auto boot1 = journaled_news(dir + "/capture-1/journal");
    LLTS_REQUIRE(run_node(args) == 0);  // same run dir: boot_epoch increments -> capture-2
    const auto boot2 = journaled_news(dir + "/capture-2/journal");
    std::unordered_set<uint64_t> seen;
    std::size_t dups = 0;
    for (const auto& oi : boot1) {
        dups += seen.insert(oi.client_order_id).second ? 0U : 1U;
    }
    for (const auto& oi : boot2) {
        dups += seen.insert(oi.client_order_id).second ? 0U : 1U;
    }
    // Boot 2's ids must not live in boot 1's id space: had they collided, a real venue would see
    // repeated ClOrdIDs across reboots. Before the fix both boots used the same 32-bit id prefix
    // (epoch = generation 1) and reused identical ClOrdIDs.
    std::unordered_set<uint64_t> prefixes1;
    for (const auto& oi : boot1) {
        prefixes1.insert(oi.client_order_id >> 32U);
    }
    std::size_t shared_prefix = 0;
    for (const auto& oi : boot2) {
        shared_prefix += prefixes1.count(oi.client_order_id >> 32U);
    }
    std::printf("  boot1 NEW=%zu boot2 NEW=%zu duplicates=%zu boot2 ids in boot1's prefixes=%zu\n", boot1.size(),
                boot2.size(), dups, shared_prefix);
    LLTS_EXPECT_GT(boot1.size(), 0U);
    LLTS_EXPECT_GT(boot2.size(), 0U);
    LLTS_EXPECT_EQ(dups, 0U);
    LLTS_EXPECT_EQ(shared_prefix, 0U);
    std::filesystem::remove_all(dir, ec);
}

LLTS_TEST_MAIN()
