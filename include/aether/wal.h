#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>
#include "aether/types.h"

namespace aether {

// High-throughput Write-Ahead Log with Hardware SSE4.2+PCLMULQDQ CRC32C framing
// and Zero-Allocation Lock-Free-Queue Spin-Coalesced writev(2) Group Commit!
// - Single-threaded: direct write(2) with ZERO heap allocs and ZERO futex/cv overhead.
// - Multi-threaded: concurrent writers push onto an intrusive stack-allocated waiter list
//   and spin-wait briefly (~2us) while the Leader coalesces all frames into ONE writev(2) syscall!
// - Default mode (`buffered = false`): commits EVERY record to OS page cache via write/writev(2)
//   BEFORE returning to caller (100% SIGKILL durability parity with RocksDB/LevelDB!).
class WalWriter {
public:
    static constexpr uint16_t kMagic = 0xAE01;
    static constexpr size_t kHeaderSize = 12;
    static constexpr size_t kBufferCapacity = 256 * 1024;
    static constexpr size_t kMaxFramePayload = 256ULL * 1024 * 1024;

    explicit WalWriter(bool buffered = false) : buffered_(buffered) {}
    ~WalWriter();

    WalWriter(const WalWriter&) = delete;
    WalWriter& operator=(const WalWriter&) = delete;

    Status Open(const std::string& path);
    Status AppendSingle(SeqNo seq, ValueType type, std::string_view key, std::string_view value, bool sync);
    Status AppendBatch(SeqNo base_seq, const WriteBatch& batch, bool sync);
    Status Flush(bool sync);
    Status Close();

    const std::string& Path() const noexcept { return path_; }
    uint64_t BytesWritten() const noexcept { return bytes_written_.load(std::memory_order_relaxed); }

private:
    struct CommitWaiter {
        const char* data = nullptr;
        size_t len = 0;
        bool sync = false;
        CommitWaiter* next = nullptr;
        std::atomic<uint8_t> state{0}; // 0=waiting, 1=done, 2=promoted_to_leader
        Status status;
    };

    Status CommitFrame(const char* data, size_t len, bool sync);
    Status FlushBufferLocked(bool sync);
    static Status WriteAllFd(int fd, const char* data, size_t len, size_t* written_out = nullptr);
    static Status WritevChainFd(int fd, CommitWaiter* const* group, size_t count, size_t* total_bytes_out);

    bool buffered_ = false;
    int fd_ = -1;
    std::string path_;

    std::mutex mu_; // Protects fd_, buf_, valid_offset_, and leader serialization
    uint64_t valid_offset_ = 0;
    alignas(64) std::atomic<CommitWaiter*> pending_head_{nullptr};
    alignas(64) std::atomic<bool> leader_active_{false};

    std::vector<char> buf_;
    alignas(64) std::atomic<uint64_t> bytes_written_{0};
};

class WalReader {
public:
    struct RecoveredOp {
        SeqNo seq;
        ValueType type;
        std::string_view key;
        std::string_view value;
    };

    // Streaming CRC32C-verified WAL replay (bounded RAM, retries EINTR, safely stops at partial/corrupted tail).
    static Status Replay(const std::string& path,
                         const std::function<void(const RecoveredOp&)>& cb,
                         SeqNo* max_seq_out = nullptr);
};

// Utility to fsync a directory after rename/file creation for POSIX crash durability.
Status FsyncDirectory(const std::string& dir_path);

} // namespace aether
