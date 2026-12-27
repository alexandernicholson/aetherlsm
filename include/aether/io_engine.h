#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <vector>
#include "aether/types.h"

namespace aether {

// RAII read-only mmap wrapper for zero-copy SSTable reads.
class MmapRegion {
public:
    MmapRegion() = default;
    ~MmapRegion();

    MmapRegion(const MmapRegion&) = delete;
    MmapRegion& operator=(const MmapRegion&) = delete;

    Status MapFile(int fd, size_t size, bool random_access = true);
    void Unmap();

    const char* Data() const noexcept { return data_; }
    size_t Size() const noexcept { return size_; }
    bool Valid() const noexcept { return data_ != nullptr; }

private:
    const char* data_ = nullptr;
    size_t size_ = 0;
};

// Batched async I/O engine using Linux io_uring (with pread fallback).
class IoEngine {
public:
    struct ReadReq {
        int fd;
        uint64_t offset;
        size_t length;
        char* dst;
        ssize_t result = 0;
    };

    explicit IoEngine(bool enable_uring = true, uint32_t queue_depth = 128);
    ~IoEngine();

    IoEngine(const IoEngine&) = delete;
    IoEngine& operator=(const IoEngine&) = delete;

    Status ReadSingle(int fd, uint64_t offset, size_t length, char* dst);
    Status ReadBatch(std::vector<ReadReq>& reqs);
    bool UsingUring() const noexcept { return uring_ready_.load(std::memory_order_acquire); }

private:
    std::atomic<bool> uring_ready_{false};
    uint32_t queue_depth_ = 64;
    void* ring_ptr_ = nullptr; // opaque struct io_uring*
    std::mutex mu_;
};

} // namespace aether
