#pragma once

#include "llts/ipc/shm_region.hpp"
#include "llts/supervisor/node_control.hpp"

namespace llts::sup {

// Removes the names of every shared memory segment of one node (they outlive a node that was killed).
inline void unlink_node_shm(const ShmNames& names) {
    char buf[48];
    for (const char* s : {kShmControl, kShmMdLineA, kShmMdLineB, kShmSnapReq, kShmSnapResp, kShmMarket, kShmJournalTap,
                          kShmSupCmd, kShmCtrlCmd, kShmHwCmd, kShmHwMd, kShmHwTx, kShmHwAudit}) {
        names.make(buf, sizeof(buf), s);
        ipc::ShmRegion::unlink(buf);
    }
    for (unsigned i = 0; i < 2; ++i) {
        for (const char* s : {kShmVenueIn, kShmVenueOut, kShmOrder, kShmExec, kShmIntent, kShmFill, kShmVenueQuery,
                              kShmVenueQueryResp, kShmDropCopy, kShmReplica}) {
            names.make_idx(buf, sizeof(buf), s, i);
            ipc::ShmRegion::unlink(buf);
        }
    }
}

}  // namespace llts::sup
