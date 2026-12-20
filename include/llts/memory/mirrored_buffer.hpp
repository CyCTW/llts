#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>

#include "llts/common/platform.hpp"

#if defined(__APPLE__)
#include <mach/mach.h>
#include <mach/mach_vm.h>
#elif defined(__linux__)
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#endif

namespace llts::memory {

// Magic Ring Buffer backing memory:
// Maps a page-aligned power-of-two region [0, byte_size) twice consecutively in
// virtual address space ([0, byte_size) and [byte_size, 2*byte_size)) pointing
// to the same physical pages. A multi-slot frame wrapping past the end of the
// ring can therefore be read and written as a single contiguous pointer without
// copying or splitting.
//
// If `prefer_mirrored` is false, or `byte_size` is not a multiple of OS page size,
// or OS remapping fails, falls back cleanly to cache-line-aligned storage where
// callers can use PaddingEvent wrap-around.
class MirroredRingBuffer {
public:
    MirroredRingBuffer() noexcept = default;

    explicit MirroredRingBuffer(std::size_t byte_size, bool prefer_mirrored = true) noexcept {
        (void)init(byte_size, prefer_mirrored);
    }

    ~MirroredRingBuffer() noexcept { release(); }

    MirroredRingBuffer(const MirroredRingBuffer&) = delete;
    MirroredRingBuffer& operator=(const MirroredRingBuffer&) = delete;

    MirroredRingBuffer(MirroredRingBuffer&& other) noexcept
        : base_(other.base_),
          byte_size_(other.byte_size_),
          mirrored_(other.mirrored_),
          vm_allocated_(other.vm_allocated_) {
        other.base_ = nullptr;
        other.byte_size_ = 0;
        other.mirrored_ = false;
        other.vm_allocated_ = false;
    }

    MirroredRingBuffer& operator=(MirroredRingBuffer&& other) noexcept {
        if (this != &other) {
            release();
            base_ = other.base_;
            byte_size_ = other.byte_size_;
            mirrored_ = other.mirrored_;
            vm_allocated_ = other.vm_allocated_;
            other.base_ = nullptr;
            other.byte_size_ = 0;
            other.mirrored_ = false;
            other.vm_allocated_ = false;
        }
        return *this;
    }

    [[nodiscard]] bool init(std::size_t byte_size, bool prefer_mirrored = true) noexcept {
        release();
        if (byte_size == 0 || !is_power_of_two(byte_size)) {
            return false;
        }

        const std::size_t page_sz = os_page_size();
        if (prefer_mirrored && (byte_size % page_sz == 0)) {
            if (try_init_mirrored(byte_size)) {
                // Pre-fault all physical pages up front to avoid hot-path minor faults.
                std::memset(base_, 0, byte_size_);
                return true;
            }
        }

        // Fallback: single aligned allocation (callers use PaddingEvent for wrap-around).
        void* ptr = nullptr;
        const std::size_t align = kCacheLineSize;
        if (::posix_memalign(&ptr, align, byte_size) != 0 || ptr == nullptr) {
            return false;
        }
        std::memset(ptr, 0, byte_size);
        base_ = static_cast<uint8_t*>(ptr);
        byte_size_ = byte_size;
        mirrored_ = false;
        vm_allocated_ = false;
        return true;
    }

    void release() noexcept {
        if (base_ == nullptr) {
            return;
        }
        if (vm_allocated_) {
#if defined(__APPLE__)
            ::mach_vm_deallocate(mach_task_self(),
                                 reinterpret_cast<mach_vm_address_t>(base_),
                                 static_cast<mach_vm_size_t>(byte_size_ * 2U));
#elif defined(__linux__)
            ::munmap(base_, byte_size_ * 2U);
#endif
        } else {
            std::free(base_);
        }
        base_ = nullptr;
        byte_size_ = 0;
        mirrored_ = false;
        vm_allocated_ = false;
    }

    [[nodiscard]] uint8_t* data() noexcept { return base_; }
    [[nodiscard]] const uint8_t* data() const noexcept { return base_; }
    [[nodiscard]] std::size_t byte_size() const noexcept { return byte_size_; }
    [[nodiscard]] bool is_mirrored() const noexcept { return mirrored_; }
    [[nodiscard]] bool valid() const noexcept { return base_ != nullptr; }

private:
    bool try_init_mirrored(std::size_t byte_size) noexcept {
#if defined(__APPLE__)
        mach_vm_address_t base_addr = 0;
        kern_return_t kr = ::mach_vm_allocate(mach_task_self(),
                                              &base_addr,
                                              static_cast<mach_vm_size_t>(byte_size * 2U),
                                              VM_FLAGS_ANYWHERE);
        if (kr != KERN_SUCCESS) {
            return false;
        }

        mach_vm_address_t mirror_addr = base_addr + static_cast<mach_vm_address_t>(byte_size);
        vm_prot_t cur_prot = VM_PROT_NONE;
        vm_prot_t max_prot = VM_PROT_NONE;
        kr = ::mach_vm_remap(mach_task_self(),
                             &mirror_addr,
                             static_cast<mach_vm_size_t>(byte_size),
                             0,
                             VM_FLAGS_FIXED | VM_FLAGS_OVERWRITE,
                             mach_task_self(),
                             base_addr,
                             FALSE,
                             &cur_prot,
                             &max_prot,
                             VM_INHERIT_NONE);
        if (kr != KERN_SUCCESS) {
            ::mach_vm_deallocate(mach_task_self(),
                                 base_addr,
                                 static_cast<mach_vm_size_t>(byte_size * 2U));
            return false;
        }

        base_ = reinterpret_cast<uint8_t*>(base_addr);
        byte_size_ = byte_size;
        mirrored_ = true;
        vm_allocated_ = true;
        return true;
#elif defined(__linux__)
        int fd = ::memfd_create("llts_magic_ring", MFD_CLOEXEC);
        if (fd < 0) {
            return false;
        }
        if (::ftruncate(fd, static_cast<off_t>(byte_size)) != 0) {
            ::close(fd);
            return false;
        }
        void* region = ::mmap(nullptr, byte_size * 2U, PROT_NONE,
                              MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (region == MAP_FAILED) {
            ::close(fd);
            return false;
        }
        void* first = ::mmap(region, byte_size, PROT_READ | PROT_WRITE,
                             MAP_SHARED | MAP_FIXED, fd, 0);
        void* second = ::mmap(static_cast<uint8_t*>(region) + byte_size, byte_size,
                              PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED, fd, 0);
        ::close(fd);
        if (first == MAP_FAILED || second == MAP_FAILED) {
            ::munmap(region, byte_size * 2U);
            return false;
        }
        base_ = static_cast<uint8_t*>(region);
        byte_size_ = byte_size;
        mirrored_ = true;
        vm_allocated_ = true;
        return true;
#else
        (void)byte_size;
        return false;
#endif
    }

    uint8_t* base_{nullptr};
    std::size_t byte_size_{0};
    bool mirrored_{false};
    bool vm_allocated_{false};
};

}  // namespace llts::memory
