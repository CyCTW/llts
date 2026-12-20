#pragma once

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "llts/common/platform.hpp"

namespace llts::ipc {

// Named cross-process shared memory region.
//
// Layout of one object:
//   [0, header_bytes)                   control area, mapped once
//   [header_bytes, header_bytes + N)    data area, optionally mapped twice back to back
//                                       (Magic Ring: data(i + N) aliases data(i))
//
// Backing:
//   PosixShm  shm_open() objects. Never touch the filesystem. Default for the runtime.
//   File      a regular file (e.g. under /tmp). Lets Python tools mmap a live ring.
//
// macOS limits shm names to 31 characters including the leading '/'.
enum class ShmBacking : uint8_t { PosixShm = 0, File = 1 };

class ShmRegion {
public:
    static constexpr std::size_t kMaxNameLen = 31;

    ShmRegion() noexcept = default;
    ~ShmRegion() noexcept { unmap(); }

    ShmRegion(const ShmRegion&) = delete;
    ShmRegion& operator=(const ShmRegion&) = delete;

    ShmRegion(ShmRegion&& o) noexcept { steal(o); }
    ShmRegion& operator=(ShmRegion&& o) noexcept {
        if (this != &o) {
            unmap();
            steal(o);
        }
        return *this;
    }

    // Creates (truncating any stale object of the same name) and maps the region.
    // `header_bytes` and `data_bytes` are rounded up to the OS page size.
    [[nodiscard]] bool create(const char* name, std::size_t header_bytes, std::size_t data_bytes,
                              bool mirror_data, ShmBacking backing = ShmBacking::PosixShm) noexcept {
        unmap();
        if (!valid_name(name, backing)) {
            return false;
        }
        const std::size_t page = os_page_size();
        header_bytes_ = round_up(header_bytes == 0 ? 1 : header_bytes, page);
        data_bytes_ = round_up(data_bytes, page);
        backing_ = backing;
        unlink(name, backing);
        int fd = open_object(name, O_CREAT | O_EXCL | O_RDWR, backing);
        if (fd < 0) {
            return false;
        }
        if (::ftruncate(fd, static_cast<off_t>(header_bytes_ + data_bytes_)) != 0) {
            ::close(fd);
            unlink(name, backing);
            return false;
        }
        const bool ok = map_fd(fd, mirror_data);
        ::close(fd);
        if (!ok) {
            unlink(name, backing);
            return false;
        }
        // Pre-fault every page now (Stage 0) so the hot path never takes a minor fault.
        std::memset(header_, 0, header_bytes_);
        if (data_bytes_ > 0) {
            std::memset(data_, 0, data_bytes_);
        }
        copy_name(name);
        return true;
    }

    // Attaches to an existing object. Sizes are taken from the object itself; the caller
    // supplies the header size used at creation.
    [[nodiscard]] bool attach(const char* name, std::size_t header_bytes, bool mirror_data,
                              ShmBacking backing = ShmBacking::PosixShm) noexcept {
        unmap();
        if (!valid_name(name, backing)) {
            return false;
        }
        int fd = open_object(name, O_RDWR, backing);
        if (fd < 0) {
            return false;
        }
        struct stat st {};
        if (::fstat(fd, &st) != 0) {
            ::close(fd);
            return false;
        }
        const std::size_t page = os_page_size();
        header_bytes_ = round_up(header_bytes == 0 ? 1 : header_bytes, page);
        const auto total = static_cast<std::size_t>(st.st_size);
        if (total < header_bytes_) {
            ::close(fd);
            return false;
        }
        data_bytes_ = total - header_bytes_;
        backing_ = backing;
        const bool ok = map_fd(fd, mirror_data);
        ::close(fd);
        if (ok) {
            // Touch pages so the attaching process also pays its faults up front.
            volatile uint8_t sink = 0;
            for (std::size_t off = 0; off < header_bytes_; off += page) {
                sink = static_cast<uint8_t>(sink ^ header_[off]);
            }
            for (std::size_t off = 0; off < data_bytes_; off += page) {
                sink = static_cast<uint8_t>(sink ^ data_[off]);
            }
            (void)sink;
            copy_name(name);
        }
        return ok;
    }

    static void unlink(const char* name, ShmBacking backing = ShmBacking::PosixShm) noexcept {
        if (name == nullptr) {
            return;
        }
        if (backing == ShmBacking::PosixShm) {
            (void)::shm_unlink(name);
        } else {
            (void)::unlink(name);
        }
    }

    void unmap() noexcept {
        if (header_ != nullptr) {
            ::munmap(header_, header_bytes_);
        }
        if (data_ != nullptr) {
            ::munmap(data_, mirrored_ ? data_bytes_ * 2U : data_bytes_);
        }
        header_ = nullptr;
        data_ = nullptr;
        header_bytes_ = 0;
        data_bytes_ = 0;
        mirrored_ = false;
        name_[0] = '\0';
    }

    [[nodiscard]] bool valid() const noexcept { return header_ != nullptr; }
    [[nodiscard]] uint8_t* header() noexcept { return header_; }
    [[nodiscard]] const uint8_t* header() const noexcept { return header_; }
    [[nodiscard]] uint8_t* data() noexcept { return data_; }
    [[nodiscard]] const uint8_t* data() const noexcept { return data_; }
    [[nodiscard]] std::size_t header_bytes() const noexcept { return header_bytes_; }
    [[nodiscard]] std::size_t data_bytes() const noexcept { return data_bytes_; }
    [[nodiscard]] bool is_mirrored() const noexcept { return mirrored_; }
    [[nodiscard]] const char* name() const noexcept { return name_; }
    [[nodiscard]] ShmBacking backing() const noexcept { return backing_; }

private:
    static std::size_t round_up(std::size_t v, std::size_t a) noexcept {
        return (v + a - 1U) / a * a;
    }

    static bool valid_name(const char* name, ShmBacking backing) noexcept {
        if (name == nullptr || name[0] == '\0') {
            return false;
        }
        if (backing == ShmBacking::PosixShm) {
            return name[0] == '/' && std::strlen(name) <= kMaxNameLen;
        }
        return std::strlen(name) < sizeof(name_);
    }

    static int open_object(const char* name, int flags, ShmBacking backing) noexcept {
        if (backing == ShmBacking::PosixShm) {
            return ::shm_open(name, flags, 0600);
        }
        return ::open(name, flags, 0600);
    }

    bool map_fd(int fd, bool mirror_data) noexcept {
        void* hdr = ::mmap(nullptr, header_bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (hdr == MAP_FAILED) {
            return false;
        }
        header_ = static_cast<uint8_t*>(hdr);
        if (data_bytes_ == 0) {
            return true;
        }
        const auto data_off = static_cast<off_t>(header_bytes_);
        if (!mirror_data) {
            void* d = ::mmap(nullptr, data_bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, data_off);
            if (d == MAP_FAILED) {
                ::munmap(header_, header_bytes_);
                header_ = nullptr;
                return false;
            }
            data_ = static_cast<uint8_t*>(d);
            mirrored_ = false;
            return true;
        }
        // Reserve 2N of address space, then map the same file range into both halves.
        void* region = ::mmap(nullptr, data_bytes_ * 2U, PROT_NONE, MAP_PRIVATE | MAP_ANON, -1, 0);
        if (region == MAP_FAILED) {
            ::munmap(header_, header_bytes_);
            header_ = nullptr;
            return false;
        }
        auto* base = static_cast<uint8_t*>(region);
        void* first = ::mmap(base, data_bytes_, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED, fd,
                             data_off);
        void* second = ::mmap(base + data_bytes_, data_bytes_, PROT_READ | PROT_WRITE,
                              MAP_SHARED | MAP_FIXED, fd, data_off);
        if (first == MAP_FAILED || second == MAP_FAILED) {
            ::munmap(region, data_bytes_ * 2U);
            ::munmap(header_, header_bytes_);
            header_ = nullptr;
            return false;
        }
        data_ = base;
        mirrored_ = true;
        return true;
    }

    void copy_name(const char* name) noexcept {
        std::snprintf(name_, sizeof(name_), "%s", name);
    }

    void steal(ShmRegion& o) noexcept {
        header_ = o.header_;
        data_ = o.data_;
        header_bytes_ = o.header_bytes_;
        data_bytes_ = o.data_bytes_;
        mirrored_ = o.mirrored_;
        backing_ = o.backing_;
        std::memcpy(name_, o.name_, sizeof(name_));
        o.header_ = nullptr;
        o.data_ = nullptr;
        o.header_bytes_ = 0;
        o.data_bytes_ = 0;
        o.mirrored_ = false;
        o.name_[0] = '\0';
    }

    uint8_t* header_{nullptr};
    uint8_t* data_{nullptr};
    std::size_t header_bytes_{0};
    std::size_t data_bytes_{0};
    bool mirrored_{false};
    ShmBacking backing_{ShmBacking::PosixShm};
    char name_[256]{};
};

}  // namespace llts::ipc
