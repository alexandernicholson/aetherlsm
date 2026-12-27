#include "aether/wal.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <thread>
#include "aether/cpu_accel.h"

namespace aether {

Status FsyncDirectory(const std::string& dir_path) {
    int dfd = ::open(dir_path.c_str(), O_RDONLY | O_DIRECTORY);
    if (dfd < 0) return Status::IOError("open dir for fsync failed: " + std::string(std::strerror(errno)));
    int rc = ::fsync(dfd);
    int saved_errno = errno;
    ::close(dfd);
    if (rc != 0 && saved_errno != EINVAL) {
        return Status::IOError("fsync dir failed: " + std::string(std::strerror(saved_errno)));
    }
    return Status::OK();
}

WalWriter::~WalWriter() {
    Close();
}

Status WalWriter::Open(const std::string& path) {
    std::lock_guard<std::mutex> lk(mu_);
    if (fd_ >= 0) {
        FlushBufferLocked(false);
        ::close(fd_);
        fd_ = -1;
    }
    path_ = path;
    fd_ = ::open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd_ < 0) {
        return Status::IOError("WAL open failed: " + std::string(std::strerror(errno)));
    }
    valid_offset_ = 0;
    // Fsync parent directory so newly created WAL filename is durable across power loss (Neon M)
    std::filesystem::path p(path);
    if (p.has_parent_path() && !p.parent_path().empty()) {
        FsyncDirectory(p.parent_path().string());
    }
    buf_.clear();
    if (buffered_) buf_.reserve(kBufferCapacity);
    return Status::OK();
}

Status WalWriter::WriteAllFd(int fd, const char* data, size_t len, size_t* written_out) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = ::write(fd, data + off, len - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (written_out) *written_out = off;
            return Status::IOError("WAL write failed: " + std::string(std::strerror(errno)));
        }
        if (n == 0) {
            if (written_out) *written_out = off;
            return Status::IOError("WAL write returned 0 bytes");
        }
        off += static_cast<size_t>(n);
    }
    if (written_out) *written_out = off;
    return Status::OK();
}

Status WalWriter::WritevChainFd(int fd, CommitWaiter* const* group, size_t count, size_t* total_bytes_out) {
    size_t total = 0;
    if (count == 1) {
        Status s = WriteAllFd(fd, group[0]->data, group[0]->len, &total);
        if (total_bytes_out) *total_bytes_out = total;
        return s;
    }

    constexpr size_t kMaxIov = 64;
    struct iovec iov[kMaxIov];
    size_t idx = 0;
    while (idx < count) {
        size_t chunk = std::min(kMaxIov, count - idx);
        size_t chunk_bytes = 0;
        for (size_t i = 0; i < chunk; ++i) {
            iov[i].iov_base = const_cast<char*>(group[idx + i]->data);
            iov[i].iov_len = group[idx + i]->len;
            chunk_bytes += group[idx + i]->len;
        }
        size_t iov_pos = 0;
        size_t written = 0;
        while (written < chunk_bytes) {
            ssize_t n = ::writev(fd, iov + iov_pos, static_cast<int>(chunk - iov_pos));
            if (n < 0) {
                if (errno == EINTR) continue;
                if (total_bytes_out) *total_bytes_out = total + written;
                return Status::IOError("WAL writev failed: " + std::string(std::strerror(errno)));
            }
            if (n == 0) {
                if (total_bytes_out) *total_bytes_out = total + written;
                return Status::IOError("WAL writev returned 0 bytes");
            }
            size_t rem = static_cast<size_t>(n);
            written += rem;
            while (iov_pos < chunk && rem >= iov[iov_pos].iov_len) {
                rem -= iov[iov_pos].iov_len;
                ++iov_pos;
            }
            if (iov_pos < chunk && rem > 0) {
                iov[iov_pos].iov_base = static_cast<char*>(iov[iov_pos].iov_base) + rem;
                iov[iov_pos].iov_len -= rem;
            }
        }
        total += written;
        idx += chunk;
    }
    if (total_bytes_out) *total_bytes_out = total;
    return Status::OK();
}

Status WalWriter::FlushBufferLocked(bool sync) {
    if (fd_ < 0) return Status::OK();
    if (!buf_.empty()) {
        size_t written = 0;
        Status s = WriteAllFd(fd_, buf_.data(), buf_.size(), &written);
        if (!s.ok()) {
            // Roll back any torn tail bytes so subsequent writes never sit behind a corrupted frame! (Neon H3)
            if (written > 0) {
                if (::ftruncate(fd_, static_cast<off_t>(valid_offset_)) != 0 ||
                    ::lseek(fd_, static_cast<off_t>(valid_offset_), SEEK_SET) < 0) {
                    ::close(fd_);
                    fd_ = -1;
                }
            }
            return s;
        }
        valid_offset_ += written;
        buf_.clear();
    }
    if (sync) {
        if (::fdatasync(fd_) != 0) {
            return Status::IOError("WAL fdatasync failed: " + std::string(std::strerror(errno)));
        }
    }
    return Status::OK();
}

namespace {
struct LeaderGuard {
    std::atomic<bool>& flag;
    ~LeaderGuard() noexcept { flag.store(false, std::memory_order_release); }
};
} // namespace

Status WalWriter::CommitFrame(const char* data, size_t len, bool sync) {
    if (buffered_ && !sync && len <= kBufferCapacity) {
        std::lock_guard<std::mutex> lk(mu_);
        if (fd_ < 0) return Status::IOError("WAL not open");
        if (buf_.size() + len > kBufferCapacity) {
            Status fs = FlushBufferLocked(false);
            if (!fs.ok()) return fs;
        }
        size_t old_sz = buf_.size();
        buf_.resize(old_sz + len);
        std::memcpy(buf_.data() + old_sz, data, len);
        bytes_written_.store(bytes_written_.load(std::memory_order_relaxed) + len, std::memory_order_relaxed);
        return Status::OK();
    }

    // Fast path for uncontended single-threaded writes: ZERO pending_head_ CAS, ZERO heap alloc, direct write(2)!
    if (!leader_active_.load(std::memory_order_relaxed) &&
        !leader_active_.exchange(true, std::memory_order_acquire)) {
        LeaderGuard lg{leader_active_};
        if (pending_head_.load(std::memory_order_acquire) == nullptr) {
            size_t written_bytes = 0;
            Status st = Status::OK();
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (fd_ < 0) {
                    st = Status::IOError("WAL not open");
                } else {
                    if (!buf_.empty()) st = FlushBufferLocked(false);
                    if (st.ok()) {
                        st = WriteAllFd(fd_, data, len, &written_bytes);
                        if (!st.ok()) {
                            // Truncate any partial torn frame back to valid_offset_! (Neon H3)
                            if (written_bytes > 0) {
                                if (::ftruncate(fd_, static_cast<off_t>(valid_offset_)) != 0 ||
                                    ::lseek(fd_, static_cast<off_t>(valid_offset_), SEEK_SET) < 0) {
                                    ::close(fd_);
                                    fd_ = -1;
                                }
                            }
                        } else {
                            valid_offset_ += written_bytes;
                            if (sync && ::fdatasync(fd_) != 0) {
                                st = Status::IOError("WAL fdatasync failed: " + std::string(std::strerror(errno)));
                            }
                            bytes_written_.store(bytes_written_.load(std::memory_order_relaxed) + written_bytes,
                                                 std::memory_order_relaxed);
                        }
                    }
                }
            }
            return st;
        }
        // Someone pushed to pending_head_ just now -> LeaderGuard releases leader_active_ and we join group commit!
    }

    // Contended multi-threaded Group-Commit path: intrusive lock-free waiter stack + spin-coalesced writev(2)!
    CommitWaiter waiter;
    waiter.data = data;
    waiter.len = len;
    waiter.sync = sync;

    CommitWaiter* old_head = pending_head_.load(std::memory_order_relaxed);
    do {
        waiter.next = old_head;
    } while (!pending_head_.compare_exchange_weak(old_head, &waiter,
                                                  std::memory_order_release,
                                                  std::memory_order_relaxed));

    uint32_t spins = 0;
    while (true) {
        if (waiter.state.load(std::memory_order_acquire) == 1) {
            return waiter.status;
        }
        if (!leader_active_.load(std::memory_order_relaxed) &&
            !leader_active_.exchange(true, std::memory_order_acquire)) {
            LeaderGuard lg{leader_active_};
            if (waiter.state.load(std::memory_order_acquire) == 1) {
                return waiter.status;
            }

            CommitWaiter* head = pending_head_.exchange(nullptr, std::memory_order_acq_rel);
            if (!head) {
                if (waiter.state.load(std::memory_order_acquire) == 1) return waiter.status;
                continue;
            }

            CommitWaiter* stack_group[64];
            std::vector<CommitWaiter*> heap_group;
            CommitWaiter** group = stack_group;
            size_t count = 0;
            bool need_sync = false;

            for (CommitWaiter* p = head; p != nullptr; p = p->next) {
                if (p->sync) need_sync = true;
                if (count < 64) {
                    stack_group[count++] = p;
                } else {
                    if (heap_group.empty()) {
                        heap_group.assign(stack_group, stack_group + 64);
                    }
                    heap_group.push_back(p);
                    group = heap_group.data();
                    ++count;
                }
            }
            std::reverse(group, group + count);

            size_t written_bytes = 0;
            Status st = Status::OK();
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (fd_ < 0) {
                    st = Status::IOError("WAL not open");
                } else {
                    if (!buf_.empty()) st = FlushBufferLocked(false);
                    if (st.ok()) {
                        st = WritevChainFd(fd_, group, count, &written_bytes);
                        if (!st.ok()) {
                            // Truncate torn group write back to valid_offset_ so WAL stays replayable! (Neon H3)
                            if (written_bytes > 0) {
                                if (::ftruncate(fd_, static_cast<off_t>(valid_offset_)) != 0 ||
                                    ::lseek(fd_, static_cast<off_t>(valid_offset_), SEEK_SET) < 0) {
                                    ::close(fd_);
                                    fd_ = -1;
                                }
                            }
                        } else {
                            valid_offset_ += written_bytes;
                            if (need_sync && ::fdatasync(fd_) != 0) {
                                st = Status::IOError("WAL fdatasync failed: " + std::string(std::strerror(errno)));
                            }
                            bytes_written_.store(bytes_written_.load(std::memory_order_relaxed) + written_bytes,
                                                 std::memory_order_relaxed);
                        }
                    }
                }
            }

            for (size_t i = 0; i < count; ++i) {
                group[i]->status = st;
                group[i]->state.store(1, std::memory_order_release);
            }

            if (waiter.state.load(std::memory_order_acquire) == 1) {
                return waiter.status;
            }
            continue;
        }
        if (++spins < 128) {
            _mm_pause();
        } else {
            spins = 0;
            std::this_thread::yield();
        }
    }
}

Status WalWriter::AppendSingle(SeqNo seq, ValueType type, std::string_view key, std::string_view value, bool sync) {
    const size_t payload_sz = 8 + 4 + 1 + 4 + 4 + key.size() + value.size();
    if (payload_sz > kMaxFramePayload) {
        return Status::InvalidArgument("WAL record exceeds max payload size");
    }
    const uint32_t payload_len = static_cast<uint32_t>(payload_sz);
    const size_t frame_len = kHeaderSize + payload_len;

    char stack_buf[2048];
    std::vector<char> heap_buf;
    char* dst = stack_buf;
    if (frame_len > sizeof(stack_buf)) {
        heap_buf.resize(frame_len);
        dst = heap_buf.data();
    }

    char* p = dst + kHeaderSize;
    EncodeFixed64(p, seq); p += 8;
    EncodeFixed32(p, 1u); p += 4;
    *p++ = static_cast<char>(type);
    EncodeFixed32(p, static_cast<uint32_t>(key.size())); p += 4;
    EncodeFixed32(p, static_cast<uint32_t>(value.size())); p += 4;
    if (!key.empty()) { std::memcpy(p, key.data(), key.size()); p += key.size(); }
    if (!value.empty()) { std::memcpy(p, value.data(), value.size()); p += value.size(); }

    uint32_t crc = MaskCrc32c(Crc32c(dst + kHeaderSize, payload_len));
    EncodeFixed16(dst + 0, kMagic);
    EncodeFixed16(dst + 2, 0u);
    EncodeFixed32(dst + 4, payload_len);
    EncodeFixed32(dst + 8, crc);

    return CommitFrame(dst, frame_len, sync);
}

Status WalWriter::AppendBatch(SeqNo base_seq, const WriteBatch& batch, bool sync) {
    if (batch.Empty()) return Status::OK();
    size_t payload_sz = 8 + 4;
    for (const auto& op : batch.ops) {
        payload_sz += 1 + 4 + 4 + op.key.size() + op.value.size();
        if (payload_sz > kMaxFramePayload) {
            return Status::InvalidArgument("WAL batch exceeds max payload size");
        }
    }
    const uint32_t payload_len = static_cast<uint32_t>(payload_sz);
    const size_t frame_len = kHeaderSize + payload_len;

    thread_local std::vector<char> tls_batch_buf;
    if (tls_batch_buf.size() < frame_len) tls_batch_buf.resize(frame_len);
    char* dst = tls_batch_buf.data();

    char* p = dst + kHeaderSize;
    EncodeFixed64(p, base_seq); p += 8;
    EncodeFixed32(p, static_cast<uint32_t>(batch.ops.size())); p += 4;
    for (const auto& op : batch.ops) {
        *p++ = static_cast<char>(op.type);
        EncodeFixed32(p, static_cast<uint32_t>(op.key.size())); p += 4;
        EncodeFixed32(p, static_cast<uint32_t>(op.value.size())); p += 4;
        if (!op.key.empty()) { std::memcpy(p, op.key.data(), op.key.size()); p += op.key.size(); }
        if (!op.value.empty()) { std::memcpy(p, op.value.data(), op.value.size()); p += op.value.size(); }
    }

    uint32_t crc = MaskCrc32c(Crc32c(dst + kHeaderSize, payload_len));
    EncodeFixed16(dst + 0, kMagic);
    EncodeFixed16(dst + 2, 0u);
    EncodeFixed32(dst + 4, payload_len);
    EncodeFixed32(dst + 8, crc);

    return CommitFrame(dst, frame_len, sync);
}

Status WalWriter::Flush(bool sync) {
    std::lock_guard<std::mutex> lk(mu_);
    return FlushBufferLocked(sync);
}

Status WalWriter::Close() {
    std::lock_guard<std::mutex> lk(mu_);
    if (fd_ < 0) return Status::OK();
    Status s = FlushBufferLocked(false);
    int rc = ::close(fd_);
    fd_ = -1;
    if (s.ok() && rc != 0) return Status::IOError("WAL close failed");
    return s;
}

// ---------------- WalReader (Streaming, EINTR-safe, OOM-safe) ----------------

static bool ReadExactFd(int fd, char* dst, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = ::read(fd, dst + got, len - got);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        got += static_cast<size_t>(n);
    }
    return true;
}

Status WalReader::Replay(const std::string& path,
                         const std::function<void(const RecoveredOp&)>& cb,
                         SeqNo* max_seq_out) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        if (errno == ENOENT) return Status::OK();
        return Status::IOError("WAL replay open failed");
    }

    struct stat st{};
    uint64_t file_size = 0;
    if (::fstat(fd, &st) == 0 && st.st_size > 0) {
        file_size = static_cast<uint64_t>(st.st_size);
    }
    uint64_t file_pos = 0;

    char hdr[WalWriter::kHeaderSize];
    std::vector<char> payload;
    std::vector<RecoveredOp> batch_ops;
    SeqNo max_seq = 0;

    while (ReadExactFd(fd, hdr, sizeof(hdr))) {
        file_pos += sizeof(hdr);
        uint16_t magic = DecodeFixed16(hdr + 0);
        if (magic != WalWriter::kMagic) break;

        uint32_t payload_len = DecodeFixed32(hdr + 4);
        uint32_t expected_crc = DecodeFixed32(hdr + 8);
        if (payload_len < 12 || payload_len > WalWriter::kMaxFramePayload) break;
        if (file_size > 0 && payload_len > file_size - file_pos) break; // Bound alloc to remaining file bytes!

        payload.resize(payload_len);
        if (!ReadExactFd(fd, payload.data(), payload_len)) break;
        file_pos += payload_len;

        uint32_t actual_crc = MaskCrc32c(Crc32c(payload.data(), payload_len));
        if (actual_crc != expected_crc) break;

        SeqNo base_seq = DecodeFixed64(payload.data());
        uint32_t op_count = DecodeFixed32(payload.data() + 8);
        if (op_count > (payload_len - 12u) / 9u) break;

        batch_ops.clear();
        batch_ops.reserve(op_count);
        size_t p = 12;
        bool valid_batch = true;
        for (uint32_t i = 0; i < op_count; ++i) {
            if (p + 9 > payload_len) { valid_batch = false; break; }
            ValueType t = static_cast<ValueType>(static_cast<uint8_t>(payload[p]));
            uint32_t klen = DecodeFixed32(payload.data() + p + 1);
            uint32_t vlen = DecodeFixed32(payload.data() + p + 5);
            p += 9;
            if (klen > payload_len - p || vlen > payload_len - p - klen) {
                valid_batch = false;
                break;
            }
            batch_ops.push_back({base_seq + i, t,
                                 std::string_view(payload.data() + p, klen),
                                 std::string_view(payload.data() + p + klen, vlen)});
            p += klen + vlen;
        }
        if (!valid_batch) break;

        for (const auto& op : batch_ops) {
            cb(op);
            if (op.seq > max_seq) max_seq = op.seq;
        }
    }

    ::close(fd);
    if (max_seq_out && max_seq > *max_seq_out) {
        *max_seq_out = max_seq;
    }
    return Status::OK();
}

} // namespace aether
