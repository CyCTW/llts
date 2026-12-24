#pragma once

// Core state snapshots (SUP-04, Group C decision 5).
//
// <capture>/snapshot/core-<wal seq, 20 digits>.snap
//   header  magic "LLTSCSN1" | version | capture id | WAL seq covered | payload bytes |
//           payload FNV-1a 64 | state CRC (TradingCore::state().crc)
//   payload TradingCore::save_state() of the state after applying WAL records 1..seq
//
// Written by the hot-standby core (off the hot path): tmp file -> fsync -> rename -> fsync dir,
// keeping the newest kKeep files. A starting core loads the newest snapshot that validates
// (magic, capture id, size, checksum, and the state CRC recomputed after loading) and replays
// only the WAL suffix after it; anything invalid is skipped, the oldest fallback is the full WAL.

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <memory>
#include <vector>

namespace llts::capture {

struct SnapshotHeader {
    char magic[8];
    uint64_t version;
    uint64_t capture_id;
    uint64_t wal_seq;
    uint64_t payload_bytes;
    uint64_t payload_fnv;
    uint64_t state_crc;
    uint64_t reserved;
};
static_assert(sizeof(SnapshotHeader) == 64);
inline constexpr char kSnapshotMagic[8] = {'L', 'L', 'T', 'S', 'C', 'S', 'N', '1'};
// v2: CoreOrder::cancel_owed. v3: message limits of the account and the connections, decision time of cancels.
// A snapshot of another version is skipped (full WAL instead).
inline constexpr uint64_t kSnapshotVersion = 3;
inline constexpr std::size_t kSnapshotKeep = 2;

inline uint64_t fnv1a(const uint8_t* p, std::size_t n) noexcept {
    uint64_t h = 0xcbf29ce484222325ULL;
    for (std::size_t i = 0; i < n; ++i) {
        h ^= p[i];
        h *= 0x100000001b3ULL;
    }
    return h;
}

struct ByteWriter {
    std::vector<uint8_t> b;
    void put(const void* p, std::size_t n) {
        const auto* c = static_cast<const uint8_t*>(p);
        b.insert(b.end(), c, c + n);
    }
};
struct ByteReader {
    const uint8_t* p{nullptr};
    std::size_t n{0};
    bool get(void* out, std::size_t k) noexcept {
        if (k > n) {
            return false;
        }
        std::memcpy(out, p, k);
        p += k;
        n -= k;
        return true;
    }
};

inline std::string snapshot_dir(const std::string& capture) { return capture + "/snapshot"; }

inline std::vector<std::pair<uint64_t, std::string>> list_snapshots(const std::string& dir) {
    std::vector<std::pair<uint64_t, std::string>> out;
    if (DIR* d = ::opendir(dir.c_str()); d != nullptr) {
        while (const dirent* e = ::readdir(d)) {
            unsigned long long seq = 0;
            char tail[8]{};
            if (std::sscanf(e->d_name, "core-%20llu.%5s", &seq, tail) == 2 && std::strcmp(tail, "snap") == 0) {
                out.emplace_back(seq, dir + "/" + e->d_name);
            }
        }
        ::closedir(d);
    }
    std::sort(out.begin(), out.end(), [](const auto& a, const auto& b) { return a.first > b.first; });
    return out;
}

// Core: something with save_state(W&) -> bool and state().crc.
template <class Core>
bool write_snapshot(const std::string& capture, uint64_t capture_id, uint64_t wal_seq, const Core& core) {
    ByteWriter w;
    if (!core.save_state(w)) {
        return false;
    }
    const std::string dir = snapshot_dir(capture);
    (void)::mkdir(dir.c_str(), 0755);
    SnapshotHeader h{};
    std::memcpy(h.magic, kSnapshotMagic, sizeof(h.magic));
    h.version = kSnapshotVersion;
    h.capture_id = capture_id;
    h.wal_seq = wal_seq;
    h.payload_bytes = w.b.size();
    h.payload_fnv = fnv1a(w.b.data(), w.b.size());
    h.state_crc = core.state().crc;
    char name[64];
    std::snprintf(name, sizeof(name), "/core-%020llu.snap", static_cast<unsigned long long>(wal_seq));
    const std::string path = dir + name;
    const std::string tmp = path + ".tmp";
    const int fd = ::open(tmp.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) {
        return false;
    }
    bool ok = ::write(fd, &h, sizeof(h)) == static_cast<ssize_t>(sizeof(h));
    for (std::size_t off = 0; ok && off < w.b.size();) {
        const ssize_t k = ::write(fd, w.b.data() + off, w.b.size() - off);
        ok = k > 0;
        off += ok ? static_cast<std::size_t>(k) : 0U;
    }
    ok = ok && ::fsync(fd) == 0;
    ::close(fd);
    if (!ok || ::rename(tmp.c_str(), path.c_str()) != 0) {
        (void)::unlink(tmp.c_str());
        return false;
    }
    if (const int dfd = ::open(dir.c_str(), O_RDONLY); dfd >= 0) {
        (void)::fsync(dfd);
        ::close(dfd);
    }
    const auto all = list_snapshots(dir);
    for (std::size_t i = kSnapshotKeep; i < all.size(); ++i) {
        (void)::unlink(all[i].second.c_str());
    }
    return true;
}

// Loads the newest valid snapshot covering at most `max_seq` into `core`. Returns the WAL seq
// it covers, or 0. A partially loaded core is replaced by a fresh one before the next attempt
// (and before returning 0), so the caller never sees a half-restored state.
template <class Core>
uint64_t load_latest_snapshot(const std::string& capture, uint64_t capture_id, uint64_t max_seq,
                              std::unique_ptr<Core>& core) {
    for (const auto& [seq, path] : list_snapshots(snapshot_dir(capture))) {
        if (seq == 0 || seq > max_seq) {
            continue;
        }
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            continue;
        }
        SnapshotHeader h{};
        std::vector<uint8_t> payload;
        bool ok = ::read(fd, &h, sizeof(h)) == static_cast<ssize_t>(sizeof(h)) &&
                  std::memcmp(h.magic, kSnapshotMagic, sizeof(h.magic)) == 0 && h.version == kSnapshotVersion &&
                  h.capture_id == capture_id && h.wal_seq == seq && h.payload_bytes < (1ULL << 32);
        if (ok) {
            payload.resize(h.payload_bytes);
            std::size_t off = 0;
            while (ok && off < payload.size()) {
                const ssize_t k = ::read(fd, payload.data() + off, payload.size() - off);
                ok = k > 0;
                off += ok ? static_cast<std::size_t>(k) : 0U;
            }
        }
        ::close(fd);
        if (!ok || fnv1a(payload.data(), payload.size()) != h.payload_fnv) {
            continue;
        }
        ByteReader r{payload.data(), payload.size()};
        if (core->load_state(r) && r.n == 0 && core->state().crc == h.state_crc) {
            return seq;
        }
        core = std::make_unique<Core>();
    }
    return 0;
}

}  // namespace llts::capture
