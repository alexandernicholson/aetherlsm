#include "aether/io_engine.h"
#include <sys/mman.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>

#ifdef AETHER_HAS_IO_URING
#include <liburing.h>
#endif

namespace aether {

MmapRegion::~MmapRegion() {
    Unmap();
}

Status MmapRegion::MapFile(int fd, size_t size, bool random_access) {
    Unmap();
    if (size == 0) return Status::OK();
    void* addr = ::mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (addr == MAP_FAILED) {
        return Status::IOError("mmap failed: " + std::string(std::strerror(errno)));
    }
    ::madvise(addr, size, random_access ? MADV_RANDOM : MADV_SEQUENTIAL);
    data_ = static_cast<const char*>(addr);
    size_ = size;
    return Status::OK();
}

void MmapRegion::Unmap() {
    if (data_ != nullptr) {
        ::munmap(const_cast<char*>(data_), size_);
        data_ = nullptr;
        size_ = 0;
    }
}

// ---------------- IoEngine ----------------

static Status PreadAll(int fd, uint64_t offset, size_t length, char* dst) {
    size_t done = 0;
    while (done < length) {
        ssize_t n = ::pread(fd, dst + done, length - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            return Status::IOError("pread failed: " + std::string(std::strerror(errno)));
        }
        if (n == 0) {
            return Status::IOError("pread unexpected EOF");
        }
        done += static_cast<size_t>(n);
    }
    return Status::OK();
}

IoEngine::IoEngine(bool enable_uring, uint32_t queue_depth) {
#ifdef AETHER_HAS_IO_URING
    if (enable_uring) {
        uint32_t qd = std::max<uint32_t>(8, std::min<uint32_t>(queue_depth, 256));
        auto* ring = new io_uring{};
        if (io_uring_queue_init(qd, ring, 0) == 0) {
            ring_ptr_ = ring;
            queue_depth_ = qd;
            uring_ready_.store(true, std::memory_order_release);
        } else {
            delete ring;
        }
    }
#else
    (void)enable_uring;
    (void)queue_depth;
#endif
}

IoEngine::~IoEngine() {
#ifdef AETHER_HAS_IO_URING
    if (ring_ptr_) {
        auto* ring = static_cast<io_uring*>(ring_ptr_);
        io_uring_queue_exit(ring);
        delete ring;
        ring_ptr_ = nullptr;
        uring_ready_.store(false, std::memory_order_release);
    }
#endif
}

Status IoEngine::ReadSingle(int fd, uint64_t offset, size_t length, char* dst) {
    return PreadAll(fd, offset, length, dst);
}

Status IoEngine::ReadBatch(std::vector<ReadReq>& reqs) {
    if (reqs.empty()) return Status::OK();
#ifdef AETHER_HAS_IO_URING
    if (uring_ready_.load(std::memory_order_acquire) && reqs.size() > 1) {
        std::lock_guard<std::mutex> lk(mu_);
        if (uring_ready_.load(std::memory_order_relaxed) && ring_ptr_) {
            auto* ring = static_cast<io_uring*>(ring_ptr_);
            const size_t total = reqs.size();
            const size_t max_batch = std::min<size_t>(queue_depth_, 64);

            size_t pos = 0;
            while (pos < total) {
                size_t prepared = 0;
                while (pos + prepared < total && prepared < max_batch) {
                    const auto& r = reqs[pos + prepared];
                    if (r.length > UINT32_MAX) {
                        break;
                    }
                    io_uring_sqe* sqe = io_uring_get_sqe(ring);
                    if (!sqe) break;
                    io_uring_prep_read(sqe, r.fd, r.dst, static_cast<unsigned>(r.length), r.offset);
                    io_uring_sqe_set_data64(sqe, pos + prepared);
                    ++prepared;
                }

                if (prepared == 0) {
                    auto& r = reqs[pos];
                    Status s = PreadAll(r.fd, r.offset, r.length, r.dst);
                    if (!s.ok()) return s;
                    r.result = static_cast<ssize_t>(r.length);
                    ++pos;
                    continue;
                }

                // Submit all prepared SQEs (retrying EINTR) and ALWAYS reap ALL submitted CQEs!
                size_t submitted = 0;
                while (submitted < prepared) {
                    int ret = io_uring_submit(ring);
                    if (ret == -EINTR) continue;
                    if (ret <= 0) {
                        for (size_t k = 0; k < submitted; ++k) {
                            io_uring_cqe* cqe = nullptr;
                            while (io_uring_wait_cqe(ring, &cqe) == -EINTR) {}
                            if (cqe) io_uring_cqe_seen(ring, cqe);
                        }
                        // Tear down and null ring_ptr_ under mu_ so neither ~IoEngine() nor any
                        // waiting thread can ever double-exit or touch the dead ring! (Carbon R3 HIGH #1)
                        io_uring_queue_exit(ring);
                        delete ring;
                        ring_ptr_ = nullptr;
                        uring_ready_.store(false, std::memory_order_release);
                        return Status::IOError(ret == 0 ? "io_uring_submit returned 0" : "io_uring_submit failed");
                    }
                    submitted += static_cast<size_t>(ret);
                }

            Status first_err = Status::OK();
            for (size_t k = 0; k < submitted; ++k) {
                io_uring_cqe* cqe = nullptr;
                int w;
                do {
                    w = io_uring_wait_cqe(ring, &cqe);
                } while (w == -EINTR);

                if (w < 0 || !cqe) {
                    if (first_err.ok()) first_err = Status::IOError("io_uring_wait_cqe failed");
                    continue;
                }
                uint64_t idx = io_uring_cqe_get_data64(cqe);
                int32_t res = cqe->res;
                io_uring_cqe_seen(ring, cqe);

                if (idx >= total) {
                    if (first_err.ok()) first_err = Status::IOError("io_uring invalid user_data");
                    continue;
                }
                reqs[idx].result = res;
                if (res < 0) {
                    if (first_err.ok()) first_err = Status::IOError("io_uring read failed");
                } else if (static_cast<size_t>(res) < reqs[idx].length) {
                    size_t done = static_cast<size_t>(res);
                    Status s = PreadAll(reqs[idx].fd, reqs[idx].offset + done,
                                        reqs[idx].length - done, reqs[idx].dst + done);
                    if (!s.ok() && first_err.ok()) first_err = s;
                    else if (s.ok()) reqs[idx].result = static_cast<ssize_t>(reqs[idx].length);
                }
            }
            if (!first_err.ok()) return first_err;
            pos += prepared;
            }
            return Status::OK();
        }
    }
#endif
    for (auto& r : reqs) {
        Status s = PreadAll(r.fd, r.offset, r.length, r.dst);
        if (!s.ok()) return s;
        r.result = static_cast<ssize_t>(r.length);
    }
    return Status::OK();
}

} // namespace aether
