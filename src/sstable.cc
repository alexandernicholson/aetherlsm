#include "aether/sstable.h"
#include <fcntl.h>
#include <lz4.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zstd.h>
#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>

namespace aether {

// ---------------- SSTableBuilder ----------------

SSTableBuilder::SSTableBuilder(uint64_t file_id, uint32_t level, const Options& opts)
    : file_id_(file_id), level_(level), opts_(opts) {
    if (level == 0) compression_ = opts.l0_compression;
    else if (level == 1) compression_ = opts.l1_compression;
    else compression_ = opts.deep_compression;

    block_data_.reserve(opts.block_size_bytes + 4096);
    block_fps_.reserve(256);
    block_prefixes_.reserve(256);
    block_metas_.reserve(256);
    io_buf_.reserve(256 * 1024);
}

SSTableBuilder::~SSTableBuilder() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

Status SSTableBuilder::Open(const std::string& path) {
    path_ = path;
    fd_ = ::open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd_ < 0) {
        return Status::IOError("SSTableBuilder open failed: " + std::string(std::strerror(errno)));
    }
    return Status::OK();
}

Status SSTableBuilder::WriteRaw(const void* data, size_t len) {
    const auto* p = static_cast<const char*>(data);
    if (io_buf_.size() + len > 256 * 1024) {
        size_t off = 0;
        while (off < io_buf_.size()) {
            ssize_t n = ::write(fd_, io_buf_.data() + off, io_buf_.size() - off);
            if (n < 0) {
                if (errno == EINTR) continue;
                return Status::IOError("SST write failed");
            }
            off += static_cast<size_t>(n);
        }
        io_buf_.clear();
    }
    if (len > 256 * 1024) {
        size_t off = 0;
        while (off < len) {
            ssize_t n = ::write(fd_, p + off, len - off);
            if (n < 0) {
                if (errno == EINTR) continue;
                return Status::IOError("SST write failed");
            }
            off += static_cast<size_t>(n);
        }
    } else {
        size_t old = io_buf_.size();
        io_buf_.resize(old + len);
        std::memcpy(io_buf_.data() + old, p, len);
    }
    offset_ += len;
    return Status::OK();
}

Status SSTableBuilder::Add(std::string_view key, SeqNo seq, ValueType type, std::string_view value) {
    bool is_new_key = !has_last_key_ || key != last_unique_key_;
    if (!block_metas_.empty()) {
        size_t est_block_bytes = block_data_.size() + ((block_fps_.size() + 31) & ~size_t{31}) +
                                 block_prefixes_.size() * 8 + block_metas_.size() * sizeof(FastEntryMeta) + 64;
        // Flush on key boundary at block_size_bytes, OR force-flush at 4x block_size_bytes to bound single-key blowup
        if ((is_new_key && est_block_bytes >= opts_.block_size_bytes) ||
            est_block_bytes >= opts_.block_size_bytes * 4) {
            Status fs = FlushBlock();
            if (!fs.ok()) return fs;
        }
    }

    if (num_entries_ == 0) {
        min_key_.assign(key.data(), key.size());
    }
    max_key_.assign(key.data(), key.size());
    if (seq < min_seq_) min_seq_ = seq;
    if (seq > max_seq_) max_seq_ = seq;

    uint64_t prefix8 = LoadPrefix8BE(key);
    uint64_t h = FastHash64(key);
    uint8_t fp8 = Fingerprint8(h);

    if (is_new_key) {
        filter_hashes_.push_back(h);
        last_unique_key_.assign(key.data(), key.size());
        has_last_key_ = true;
    }

    if (block_metas_.empty()) {
        block_first_key_.assign(key.data(), key.size());
        block_first_prefix8_ = prefix8;
        block_continues_prev_key_ = !is_new_key;
        block_data_.resize(sizeof(FastBlockHeader));
    }

    FastEntryMeta em{};
    em.seq_type = (seq << 8) | static_cast<uint8_t>(type);
    em.data_off = static_cast<uint32_t>(block_data_.size());
    em.key_len = static_cast<uint32_t>(key.size());
    em.val_len = static_cast<uint32_t>(value.size());
    em.reserved = 0;

    size_t old_sz = block_data_.size();
    block_data_.resize(old_sz + key.size() + value.size());
    if (!key.empty()) std::memcpy(block_data_.data() + old_sz, key.data(), key.size());
    if (!value.empty()) std::memcpy(block_data_.data() + old_sz + key.size(), value.data(), value.size());

    block_fps_.push_back(fp8);
    block_prefixes_.push_back(prefix8);
    block_metas_.push_back(em);
    ++num_entries_;
    return Status::OK();
}

Status SSTableBuilder::FlushBlock() {
    if (block_metas_.empty()) return Status::OK();

    uint32_t n = static_cast<uint32_t>(block_metas_.size());
    // Align fp_offset to 32 bytes for zero split-cache-line AVX2 loads!
    while ((block_data_.size() & 31u) != 0) block_data_.push_back(0);
    uint32_t fp_off = static_cast<uint32_t>(block_data_.size());

    size_t fp_padded = (n + 31u) & ~size_t{31};
    block_data_.resize(fp_off + fp_padded, 0);
    std::memcpy(block_data_.data() + fp_off, block_fps_.data(), n);

    uint32_t prefix_off = static_cast<uint32_t>(block_data_.size());
    block_data_.resize(prefix_off + static_cast<size_t>(n) * sizeof(uint64_t));
    std::memcpy(block_data_.data() + prefix_off, block_prefixes_.data(), static_cast<size_t>(n) * sizeof(uint64_t));

    uint32_t meta_off = static_cast<uint32_t>(block_data_.size());
    block_data_.resize(meta_off + static_cast<size_t>(n) * sizeof(FastEntryMeta));
    std::memcpy(block_data_.data() + meta_off, block_metas_.data(), static_cast<size_t>(n) * sizeof(FastEntryMeta));

    FastBlockHeader hdr{n, fp_off, prefix_off, meta_off};
    std::memcpy(block_data_.data(), &hdr, sizeof(FastBlockHeader));

    CompressionType actual_comp = compression_;
    const char* payload_ptr = block_data_.data();
    size_t payload_size = block_data_.size();

    if (compression_ == CompressionType::kLZ4 && block_data_.size() <= static_cast<size_t>(LZ4_MAX_INPUT_SIZE)) {
        int max_dst = LZ4_compressBound(static_cast<int>(block_data_.size()));
        comp_buf_.resize(4 + static_cast<size_t>(max_dst));
        EncodeFixed32(comp_buf_.data(), static_cast<uint32_t>(block_data_.size()));
        int csz = LZ4_compress_default(block_data_.data(), comp_buf_.data() + 4,
                                       static_cast<int>(block_data_.size()), max_dst);
        if (csz > 0 && static_cast<size_t>(csz) + 4 < block_data_.size() * 7 / 8) {
            payload_ptr = comp_buf_.data();
            payload_size = 4 + static_cast<size_t>(csz);
        } else {
            actual_comp = CompressionType::kNone;
        }
    } else if (compression_ == CompressionType::kZstd) {
        size_t bound = ZSTD_compressBound(block_data_.size());
        comp_buf_.resize(4 + bound);
        EncodeFixed32(comp_buf_.data(), static_cast<uint32_t>(block_data_.size()));
        size_t csz = ZSTD_compress(comp_buf_.data() + 4, bound, block_data_.data(), block_data_.size(), 1);
        if (!ZSTD_isError(csz) && csz + 4 < block_data_.size() * 7 / 8) {
            payload_ptr = comp_buf_.data();
            payload_size = 4 + csz;
        } else {
            actual_comp = CompressionType::kNone;
        }
    } else if (compression_ != CompressionType::kNone) {
        actual_comp = CompressionType::kNone;
    }

    uint64_t blk_offset = offset_;
    Status s = WriteRaw(payload_ptr, payload_size);
    if (!s.ok()) return s;

    char trailer[SSTableReader::kBlockTrailerSize];
    trailer[0] = static_cast<char>(actual_comp);
    uint32_t crc = Crc32c(payload_ptr, payload_size);
    crc = ~_mm_crc32_u8(~crc, static_cast<uint8_t>(actual_comp));
    EncodeFixed32(trailer + 1, MaskCrc32c(crc));
    s = WriteRaw(trailer, sizeof(trailer));
    if (!s.ok()) return s;

    // Pad next block start to 32-byte alignment for zero split-cache-line mmap AVX2 loads!
    size_t pad = (32u - (offset_ & 31u)) & 31u;
    if (pad > 0) {
        static const char kZeros[32] = {0};
        s = WriteRaw(kZeros, pad);
        if (!s.ok()) return s;
    }

    if (payload_size >= SSTableReader::kIndexFlagContinuesPrevKey) {
        return Status::InvalidArgument("SSTable block payload exceeds max 2GiB index limit");
    }
    index_.push_back({std::move(block_first_key_), block_first_prefix8_, blk_offset,
                      static_cast<uint32_t>(payload_size), block_continues_prev_key_});

    block_data_.clear();
    block_fps_.clear();
    block_prefixes_.clear();
    block_metas_.clear();
    block_first_key_.clear();
    block_continues_prev_key_ = false;
    return Status::OK();
}

Status SSTableBuilder::Finish(FileMeta* meta_out) {
    Status s = FlushBlock();
    if (!s.ok()) return s;

    SSTFilter filter;
    if (level_ == 0) {
        filter.BuildBloom(filter_hashes_, opts_.bloom_bits_per_key_l0);
    } else if (level_ == 1 || !opts_.use_ribbon_l2_plus) {
        filter.BuildBloom(filter_hashes_, opts_.bloom_bits_per_key_l1);
    } else {
        filter.BuildRibbonOrBloom(filter_hashes_, static_cast<uint8_t>(opts_.ribbon_fp_bits),
                                  opts_.bloom_bits_per_key_l1);
    }

    std::string filter_bytes = filter.Serialize();
    uint64_t filter_offset = offset_;
    uint64_t filter_size = filter_bytes.size();
    if (!filter_bytes.empty()) {
        s = WriteRaw(filter_bytes.data(), filter_bytes.size());
        if (!s.ok()) return s;
    }

    std::string index_bytes;
    index_bytes.reserve(index_.size() * 40 + 4);
    index_bytes.resize(4);
    EncodeFixed32(index_bytes.data(), static_cast<uint32_t>(index_.size()));
    for (const auto& ie : index_) {
        size_t pos = index_bytes.size();
        index_bytes.resize(pos + 24 + ie.first_key.size());
        EncodeFixed64(index_bytes.data() + pos + 0, ie.first_prefix8);
        EncodeFixed64(index_bytes.data() + pos + 8, ie.offset);
        uint32_t encoded_sz = (ie.size & ~SSTableReader::kIndexFlagContinuesPrevKey) |
                              (ie.continues_prev_key ? SSTableReader::kIndexFlagContinuesPrevKey : 0u);
        EncodeFixed32(index_bytes.data() + pos + 16, encoded_sz);
        EncodeFixed32(index_bytes.data() + pos + 20, static_cast<uint32_t>(ie.first_key.size()));
        if (!ie.first_key.empty()) {
            std::memcpy(index_bytes.data() + pos + 24, ie.first_key.data(), ie.first_key.size());
        }
    }

    uint64_t index_offset = offset_;
    uint64_t index_size = index_bytes.size();
    s = WriteRaw(index_bytes.data(), index_bytes.size());
    if (!s.ok()) return s;

    char footer[SSTableReader::kFooterSize];
    std::memset(footer, 0, sizeof(footer));
    EncodeFixed64(footer + 0, SSTableReader::kFooterMagic);
    EncodeFixed32(footer + 8, 1u);
    EncodeFixed32(footer + 12, level_);
    EncodeFixed64(footer + 16, filter_offset);
    EncodeFixed64(footer + 24, filter_size);
    EncodeFixed64(footer + 32, index_offset);
    EncodeFixed64(footer + 40, index_size);
    EncodeFixed64(footer + 48, num_entries_);
    EncodeFixed32(footer + 56, MaskCrc32c(Crc32c(footer, 56)));

    s = WriteRaw(footer, sizeof(footer));
    if (!s.ok()) return s;

    size_t off = 0;
    while (off < io_buf_.size()) {
        ssize_t n = ::write(fd_, io_buf_.data() + off, io_buf_.size() - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            return Status::IOError("SST final write failed");
        }
        off += static_cast<size_t>(n);
    }
    io_buf_.clear();

    if (::fdatasync(fd_) != 0) {
        return Status::IOError("SST fdatasync failed: " + std::string(std::strerror(errno)));
    }
    int rc = ::close(fd_);
    fd_ = -1;
    if (rc != 0) {
        return Status::IOError("SST close failed: " + std::string(std::strerror(errno)));
    }

    if (meta_out) {
        meta_out->file_id = file_id_;
        meta_out->level = level_;
        meta_out->file_size = offset_;
        meta_out->num_entries = num_entries_;
        meta_out->min_seq = (num_entries_ > 0) ? min_seq_ : 0;
        meta_out->max_seq = max_seq_;
        meta_out->min_key = std::move(min_key_);
        meta_out->max_key = std::move(max_key_);
        meta_out->min_prefix8 = LoadPrefix8BE(meta_out->min_key);
        meta_out->max_prefix8 = LoadPrefix8BE(meta_out->max_key);
        meta_out->filter_offset = filter_offset;
        meta_out->filter_size = filter_size;
        meta_out->index_offset = index_offset;
        meta_out->index_size = index_size;
        meta_out->local_present = true;
    }
    return Status::OK();
}

void SSTableBuilder::Abandon() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    if (!path_.empty()) {
        ::unlink(path_.c_str());
    }
}

// ---------------- SSTableReader ----------------

SSTableReader::SSTableReader(FileMeta meta, std::string local_path,
                             ShardedS3FifoCache* block_cache,
                             IoEngine* io_engine,
                             RemoteRangeReadFn remote_read_fn,
                             Metrics* metrics,
                             bool use_mmap,
                             bool verify_checksums)
    : meta_(std::move(meta)),
      level_(meta_.level),
      local_path_(std::move(local_path)),
      block_cache_(block_cache),
      io_engine_(io_engine),
      remote_read_fn_(std::move(remote_read_fn)),
      metrics_(metrics),
      use_mmap_(use_mmap),
      verify_checksums_(verify_checksums) {}

SSTableReader::~SSTableReader() {
    DetachLocalFile();
    std::function<void()> cb;
    {
        std::lock_guard<std::mutex> lk(cleanup_mu_);
        cb = std::move(obsolete_cleanup_);
    }
    if (cb) cb();
}

void SSTableReader::SetObsoleteCleanup(std::function<void()> cleanup) {
    std::lock_guard<std::mutex> lk(cleanup_mu_);
    obsolete_cleanup_ = std::move(cleanup);
}

void SSTableReader::DetachLocalFile() {
    std::shared_ptr<const MmapRegion> old_mmap;
    int old_fd = -1;
    {
        std::lock_guard<std::mutex> lk(local_mu_);
        local_attached_.store(false, std::memory_order_release);
        old_mmap = std::move(mmap_);
        old_fd = fd_;
        fd_ = -1;
    }
    // Only drops reader's reference; any live reader/iterator holding a copy of shared_ptr<MmapRegion> stays safe!
    old_mmap.reset();
    if (old_fd >= 0) ::close(old_fd);
}

Status SSTableReader::ReadRawRange(uint64_t offset, size_t length, std::string* out) const {
    if (local_attached_.load(std::memory_order_acquire)) {
        std::shared_ptr<const MmapRegion> mp;
        int local_fd = -1;
        {
            std::lock_guard<std::mutex> lk(local_mu_);
            if (local_attached_.load(std::memory_order_relaxed)) {
                mp = mmap_;
                local_fd = fd_;
            }
        }
        if (mp && mp->Valid() && offset <= mp->Size() && length <= mp->Size() - offset) {
            out->assign(mp->Data() + offset, length);
            return Status::OK();
        }
        if (local_fd >= 0) {
            std::lock_guard<std::mutex> lk(local_mu_);
            if (local_attached_.load(std::memory_order_relaxed) && fd_ >= 0) {
                out->resize(length);
                return io_engine_->ReadSingle(fd_, offset, length, out->data());
            }
        }
    }
    if (remote_read_fn_ && !meta_.s3_key.empty()) {
        if (metrics_) {
            metrics_->s3_range_reads.fetch_add(1, std::memory_order_relaxed);
            metrics_->s3_bytes_fetched.fetch_add(length, std::memory_order_relaxed);
        }
        return remote_read_fn_(meta_.file_id, meta_.s3_key, offset, length, out);
    }
    return Status::IOError("SSTable not available locally or in S3");
}

bool SSTableReader::ValidateFastBlock(const char* bptr, size_t blen, FastBlockHeader* hdr_out) noexcept {
    if (blen < sizeof(FastBlockHeader)) return false;
    FastBlockHeader hdr{};
    std::memcpy(&hdr, bptr, sizeof(FastBlockHeader));
    if (hdr.num_entries == 0) {
        *hdr_out = hdr;
        return true;
    }
    size_t n = hdr.num_entries;
    size_t fp_padded = (n + 31u) & ~size_t{31};
    if (hdr.fp_offset > blen || fp_padded > blen - hdr.fp_offset) return false;
    if ((hdr.prefix_offset & 7u) != 0 || hdr.prefix_offset > blen || n * sizeof(uint64_t) > blen - hdr.prefix_offset) {
        return false;
    }
    if ((hdr.meta_offset & 7u) != 0 || hdr.meta_offset > blen || n * sizeof(FastEntryMeta) > blen - hdr.meta_offset) {
        return false;
    }
    *hdr_out = hdr;
    return true;
}

Status SSTableReader::Open() {
    if (!local_path_.empty()) {
        int fd = ::open(local_path_.c_str(), O_RDONLY);
        if (fd >= 0) {
            struct stat st{};
            if (::fstat(fd, &st) == 0 && static_cast<uint64_t>(st.st_size) >= kFooterSize) {
                meta_.file_size = static_cast<uint64_t>(st.st_size);
                fd_ = fd;
                if (use_mmap_) {
                    auto mp = std::make_shared<MmapRegion>();
                    if (mp->MapFile(fd_, static_cast<size_t>(st.st_size), true).ok()) {
                        mmap_ = std::move(mp);
                    }
                }
                local_attached_.store(true, std::memory_order_release);
            } else {
                ::close(fd);
            }
        }
    }

    if (meta_.index_size == 0) {
        if (meta_.file_size < kFooterSize) return Status::Corruption("SSTable too small for footer");
        std::string fbuf;
        Status s = ReadRawRange(meta_.file_size - kFooterSize, kFooterSize, &fbuf);
        if (!s.ok()) return s;
        if (fbuf.size() != kFooterSize) return Status::Corruption("Short footer read");

        if (DecodeFixed64(fbuf.data()) != kFooterMagic) return Status::Corruption("Invalid SSTable magic");
        if (MaskCrc32c(Crc32c(fbuf.data(), 56)) != DecodeFixed32(fbuf.data() + 56)) {
            return Status::Corruption("SSTable footer CRC mismatch");
        }
        meta_.filter_offset = DecodeFixed64(fbuf.data() + 16);
        meta_.filter_size = DecodeFixed64(fbuf.data() + 24);
        meta_.index_offset = DecodeFixed64(fbuf.data() + 32);
        meta_.index_size = DecodeFixed64(fbuf.data() + 40);
        meta_.num_entries = DecodeFixed64(fbuf.data() + 48);
    }

    // Overflow-safe validation of metadata offsets against file_size
    if (meta_.index_offset > meta_.file_size || meta_.index_size > meta_.file_size - meta_.index_offset) {
        return Status::Corruption("SST index offsets exceed file size");
    }
    if (meta_.filter_size > 0 &&
        (meta_.filter_offset > meta_.file_size || meta_.filter_size > meta_.file_size - meta_.filter_offset)) {
        return Status::Corruption("SST filter offsets exceed file size");
    }

    uint64_t meta_start = (meta_.filter_size > 0) ? std::min(meta_.filter_offset, meta_.index_offset) : meta_.index_offset;
    uint64_t meta_end = std::max<uint64_t>(meta_.index_offset + meta_.index_size,
                                           meta_.filter_size > 0 ? (meta_.filter_offset + meta_.filter_size) : 0ULL);
    if (meta_end < meta_start || meta_end > meta_.file_size) {
        return Status::Corruption("Invalid SST metadata span");
    }

    size_t expected_len = static_cast<size_t>(meta_end - meta_start);
    std::string combined;
    Status s = ReadRawRange(meta_start, expected_len, &combined);
    if (!s.ok()) return s;
    if (combined.size() != expected_len) return Status::Corruption("Short SST metadata read");

    if (meta_.filter_size > 0) {
        size_t f_rel = static_cast<size_t>(meta_.filter_offset - meta_start);
        if (!filter_.Deserialize(std::string_view(combined.data() + f_rel, meta_.filter_size))) {
            return Status::Corruption("Failed to deserialize SST filter");
        }
    }

    size_t i_rel = static_cast<size_t>(meta_.index_offset - meta_start);
    std::string_view idx_sv(combined.data() + i_rel, meta_.index_size);
    if (idx_sv.size() < 4) return Status::Corruption("Truncated SST index");

    uint32_t nblocks = DecodeFixed32(idx_sv.data());
    if (nblocks > (idx_sv.size() - 4) / 24) return Status::Corruption("Invalid SST index block count");

    index_.reserve(nblocks);
    index_prefixes_.reserve(nblocks);
    index_keys_arena_.reserve(meta_.index_size);

    size_t pos = 4;
    for (uint32_t i = 0; i < nblocks; ++i) {
        if (pos + 24 > idx_sv.size()) return Status::Corruption("Truncated SST index entry");
        uint64_t fp8 = DecodeFixed64(idx_sv.data() + pos + 0);
        uint64_t boff = DecodeFixed64(idx_sv.data() + pos + 8);
        uint32_t raw_sz = DecodeFixed32(idx_sv.data() + pos + 16);
        bool cont_prev = (raw_sz & kIndexFlagContinuesPrevKey) != 0;
        uint32_t bsz = raw_sz & ~kIndexFlagContinuesPrevKey;
        uint32_t klen = DecodeFixed32(idx_sv.data() + pos + 20);
        pos += 24;
        if (klen > idx_sv.size() - pos) return Status::Corruption("Truncated SST index key");
        if (index_keys_arena_.size() > UINT32_MAX - klen) return Status::Corruption("SST index keys exceed 4GB");

        uint32_t koff = static_cast<uint32_t>(index_keys_arena_.size());
        index_keys_arena_.append(idx_sv.data() + pos, klen);
        pos += klen;

        index_prefixes_.push_back(fp8);
        index_.push_back({fp8, boff, bsz, koff, klen, cont_prev});
    }

    // Allocate per-block CRC verification bitset
    size_t bit_words = (nblocks + 63u) / 64u;
    std::vector<std::atomic<uint64_t>> vbits(bit_words);
    for (auto& w : vbits) w.store(0, std::memory_order_relaxed);
    verified_bits_.swap(vbits);

    return Status::OK();
}

uint32_t SSTableReader::FindBlockIndex(std::string_view key, uint64_t prefix8) const noexcept {
    uint32_t n = static_cast<uint32_t>(index_.size());
    if (n <= 1) return 0;

    const uint64_t* pbase = index_prefixes_.data();
    uint32_t lo = 0, hi = n;
    while (lo < hi) {
        uint32_t mid = (lo + hi) >> 1;
        uint64_t mp = pbase[mid];
        int cmp;
        if (prefix8 != mp) {
            cmp = (prefix8 < mp) ? -1 : 1;
        } else {
            auto ik = IndexKey(mid);
            cmp = FastCompareWithPrefix(prefix8, key.data(), key.size(), mp, ik.data(), ik.size());
        }
        if (cmp <= 0) hi = mid;
        else lo = mid + 1;
    }
    if (lo < n && pbase[lo] == prefix8 && IndexKey(lo) == key) {
        // Walk back past any mid-key continuation blocks so we NEVER skip the newest versions of `key`! (Carbon H1 / Neon C1)
        while (lo > 0 && index_[lo].continues_prev_key) {
            --lo;
        }
        return lo;
    }
    return (lo == 0) ? 0 : (lo - 1);
}

Status SSTableReader::DecompressAndVerify(const char* raw, size_t payload_size, CompressionType comp,
                                          uint32_t expected_crc, bool verify_crc, std::vector<char>* out) const {
    if (verify_crc) {
        uint32_t crc = Crc32c(raw, payload_size);
        crc = ~_mm_crc32_u8(~crc, static_cast<uint8_t>(comp));
        if (MaskCrc32c(crc) != expected_crc) {
            return Status::Corruption("SST data block CRC32C mismatch");
        }
    }

    if (comp == CompressionType::kNone) {
        if (payload_size > kMaxBlockUncompressedBytes) return Status::Corruption("Block exceeds max size");
        out->resize(payload_size);
        std::memcpy(out->data(), raw, payload_size);
        return Status::OK();
    }
    if (payload_size < 4) return Status::Corruption("Compressed block missing size header");
    uint32_t raw_size = DecodeFixed32(raw);
    if (raw_size > kMaxBlockUncompressedBytes || raw_size > static_cast<uint32_t>(INT_MAX)) {
        return Status::Corruption("Decompressed block size exceeds limit");
    }
    out->resize(raw_size);

    if (comp == CompressionType::kLZ4) {
        if (payload_size - 4 > static_cast<size_t>(INT_MAX)) return Status::Corruption("LZ4 input too large");
        int res = LZ4_decompress_safe(raw + 4, out->data(),
                                      static_cast<int>(payload_size - 4), static_cast<int>(raw_size));
        if (res < 0 || static_cast<uint32_t>(res) != raw_size) {
            return Status::Corruption("LZ4 decompression failed");
        }
        return Status::OK();
    }
    if (comp == CompressionType::kZstd) {
        size_t res = ZSTD_decompress(out->data(), raw_size, raw + 4, payload_size - 4);
        if (ZSTD_isError(res) || res != raw_size) {
            return Status::Corruption("Zstd decompression failed");
        }
        return Status::OK();
    }
    return Status::Corruption("Unknown compression type");
}

Status SSTableReader::ReadBlock(uint32_t block_idx,
                                std::shared_ptr<const CachedBlock>* cached_out,
                                std::shared_ptr<const MmapRegion>* mmap_pin_out,
                                const char** zero_copy_ptr_out,
                                size_t* zero_copy_len_out,
                                bool fill_cache,
                                bool force_verify_checksum) const {
    if (block_idx >= index_.size()) return Status::InvalidArgument("Block index out of range");
    const auto& ie = index_[block_idx];
    const bool do_verify = verify_checksums_ || force_verify_checksum;

    // 1. Check local mmap handle safely (works in BOTH local AND S3-cached modes!)
    std::shared_ptr<const MmapRegion> mp;
    if (use_mmap_ && local_attached_.load(std::memory_order_acquire)) {
        if (!remote_read_fn_) {
            // Fast path: in local-only mode DetachLocalFile() is only called in ~SSTableReader(),
            // so mmap_ is immutable for the lifetime of SSTableReader -> zero mutex!
            mp = mmap_;
        } else {
            std::lock_guard<std::mutex> lk(local_mu_);
            mp = mmap_;
        }
    }

    if (mp && mp->Valid() && ie.offset <= mp->Size() &&
        ie.size + kBlockTrailerSize <= mp->Size() - ie.offset) {
        const char* ptr = mp->Data() + ie.offset;
        CompressionType comp = static_cast<CompressionType>(static_cast<uint8_t>(ptr[ie.size]));
        if (comp == CompressionType::kNone) {
            // Verify CRC32C once per immutable mmap block (or always if caller explicitly forced verify)
            if (do_verify) {
                uint32_t w = block_idx >> 6;
                uint64_t bit = uint64_t{1} << (block_idx & 63u);
                bool already_ok = !force_verify_checksum &&
                                  (verified_bits_[w].load(std::memory_order_relaxed) & bit) != 0;
                if (!already_ok) {
                    uint32_t crc = Crc32c(ptr, ie.size);
                    crc = ~_mm_crc32_u8(~crc, static_cast<uint8_t>(comp));
                    if (MaskCrc32c(crc) != DecodeFixed32(ptr + ie.size + 1)) {
                        return Status::Corruption("SST mmap block CRC mismatch");
                    }
                    verified_bits_[w].fetch_or(bit, std::memory_order_relaxed);
                }
            }
            *zero_copy_ptr_out = ptr;
            *zero_copy_len_out = ie.size;
            if (mmap_pin_out) *mmap_pin_out = std::move(mp);
            return Status::OK();
        }
    }

    // 2. Check TLS L1 TLB -> 64-Sharded Flat S3-FIFO Block Cache!
    if (block_cache_) {
        const CachedBlock* blk = block_cache_->GetFast(meta_.file_id, ie.offset, cached_out);
        if (blk) {
            if (metrics_) HotMetricsShard::Add(metrics_->Hot().cache_hits);
            *zero_copy_ptr_out = blk->raw.data();
            *zero_copy_len_out = blk->raw.size();
            return Status::OK();
        }
        if (metrics_) HotMetricsShard::Add(metrics_->Hot().cache_misses);
    }

    // 3. Zero-copy decompress straight from mmap (avoids temporary std::string raw allocation+copy!)
    if (mp && mp->Valid() && ie.offset <= mp->Size() &&
        ie.size + kBlockTrailerSize <= mp->Size() - ie.offset) {
        const char* ptr = mp->Data() + ie.offset;
        CompressionType comp = static_cast<CompressionType>(static_cast<uint8_t>(ptr[ie.size]));
        uint32_t expected_crc = DecodeFixed32(ptr + ie.size + 1);
        auto cb = std::make_shared<CachedBlock>();
        Status s = DecompressAndVerify(ptr, ie.size, comp, expected_crc, do_verify, &cb->raw);
        if (!s.ok()) return s;
        cb->charge = cb->raw.size() + sizeof(CachedBlock);
        if (block_cache_ && fill_cache) block_cache_->Put(meta_.file_id, ie.offset, cb);
        *zero_copy_ptr_out = cb->raw.data();
        *zero_copy_len_out = cb->raw.size();
        if (cached_out) *cached_out = std::move(cb);
        return Status::OK();
    }

    // 4. Cold path: read from local fd OR exact HTTP Range-GET from S3!
    std::string raw;
    Status s = ReadRawRange(ie.offset, ie.size + kBlockTrailerSize, &raw);
    if (!s.ok()) return s;
    if (raw.size() != ie.size + kBlockTrailerSize) return Status::Corruption("Short block read");

    CompressionType comp = static_cast<CompressionType>(static_cast<uint8_t>(raw[ie.size]));
    uint32_t expected_crc = DecodeFixed32(raw.data() + ie.size + 1);

    auto cb = std::make_shared<CachedBlock>();
    s = DecompressAndVerify(raw.data(), ie.size, comp, expected_crc, do_verify, &cb->raw);
    if (!s.ok()) return s;
    cb->charge = cb->raw.size() + sizeof(CachedBlock);

    if (block_cache_ && fill_cache) {
        block_cache_->Put(meta_.file_id, ie.offset, cb);
    }
    *zero_copy_ptr_out = cb->raw.data();
    *zero_copy_len_out = cb->raw.size();
    if (cached_out) *cached_out = std::move(cb);
    return Status::OK();
}

void SSTableReader::PrefetchBlocks(uint32_t start_block, uint32_t count) const {
    if (!block_cache_ || count == 0 || start_block >= index_.size()) return;
    uint32_t end_block = std::min<uint32_t>(start_block + count, static_cast<uint32_t>(index_.size()));

    uint64_t miss_mask = 0;
    uint32_t first_miss = end_block;
    uint32_t last_miss = start_block;
    for (uint32_t b = start_block; b < end_block && (b - start_block) < 64; ++b) {
        if (!block_cache_->Get(meta_.file_id, index_[b].offset)) {
            miss_mask |= (uint64_t{1} << (b - start_block));
            if (first_miss == end_block) first_miss = b;
            last_miss = b;
        }
    }
    if (first_miss >= end_block) return;

    uint64_t range_start = index_[first_miss].offset;
    uint64_t range_end = index_[last_miss].offset + index_[last_miss].size + kBlockTrailerSize;
    if (range_end < range_start) return;
    std::string combined;
    Status s = ReadRawRange(range_start, static_cast<size_t>(range_end - range_start), &combined);
    if (!s.ok()) return;

    for (uint32_t b = first_miss; b <= last_miss; ++b) {
        if ((miss_mask & (uint64_t{1} << (b - start_block))) == 0) continue;
        const auto& ie = index_[b];
        if (ie.offset < range_start) break;
        size_t rel = static_cast<size_t>(ie.offset - range_start);
        if (rel > combined.size() || ie.size + kBlockTrailerSize > combined.size() - rel) break;
        CompressionType comp = static_cast<CompressionType>(static_cast<uint8_t>(combined[rel + ie.size]));
        uint32_t expected_crc = DecodeFixed32(combined.data() + rel + ie.size + 1);
        auto cb = std::make_shared<CachedBlock>();
        if (DecompressAndVerify(combined.data() + rel, ie.size, comp, expected_crc, verify_checksums_, &cb->raw).ok()) {
            cb->charge = cb->raw.size() + sizeof(CachedBlock);
            block_cache_->Put(meta_.file_id, ie.offset, std::move(cb));
        }
    }
}

SSTableReader::LookupResult SSTableReader::SearchFastBlock(
    const char* bptr, size_t blen,
    std::string_view key, uint64_t prefix8, uint8_t fp8,
    SeqNo read_seq, SeqNo min_seq_exclusive,
    std::string* value_out, std::vector<std::string>* merge_operands,
    bool* matched_any_out, bool* saw_merge_out, Status* err_out) noexcept {
    FastBlockHeader hdr{};
    if (!ValidateFastBlock(bptr, blen, &hdr)) {
        if (err_out) *err_out = Status::Corruption("Invalid FastBlock header");
        return LookupResult::kError;
    }
    const uint32_t n = hdr.num_entries;
    if (n == 0) return LookupResult::kNotFound;

    const auto* fps = reinterpret_cast<const uint8_t*>(bptr + hdr.fp_offset);
    const char* prefix_base = bptr + hdr.prefix_offset;
    const char* meta_base = bptr + hdr.meta_offset;

    for (uint32_t base = 0; base < n; base += 32) {
        uint32_t mask = Avx2Match32(fps + base, fp8);
        uint32_t rem = n - base;
        if (rem < 32) mask &= (uint32_t{1} << rem) - 1u;

        while (mask != 0) {
            uint32_t bit = static_cast<uint32_t>(__builtin_ctz(mask));
            mask &= (mask - 1u);
            uint32_t idx = base + bit;
            uint64_t ep = DecodeFixed64(prefix_base + static_cast<size_t>(idx) * 8);
            if (ep == prefix8) {
                FastEntryMeta em{};
                std::memcpy(&em, meta_base + static_cast<size_t>(idx) * sizeof(FastEntryMeta), sizeof(em));
                if (em.data_off > blen || em.key_len > blen - em.data_off || em.val_len > blen - em.data_off - em.key_len) {
                    if (err_out) *err_out = Status::Corruption("FastBlock entry bounds invalid");
                    return LookupResult::kError;
                }
                if (em.key_len == key.size() &&
                    (key.size() <= 8 ||
                     std::memcmp(bptr + em.data_off + 8, key.data() + 8, key.size() - 8) == 0)) {
                    *matched_any_out = true;
                    SeqNo eseq = em.Seq();
                    if (eseq <= read_seq) {
                        if (min_seq_exclusive > 0 && eseq <= min_seq_exclusive) {
                            return LookupResult::kFoundDelete;
                        }
                        ValueType t = em.Type();
                        if (t == ValueType::kPut) {
                            if (value_out) value_out->assign(bptr + em.data_off + em.key_len, em.val_len);
                            return LookupResult::kFoundPut;
                        }
                        if (t == ValueType::kDelete) return LookupResult::kFoundDelete;
                        if (t == ValueType::kMerge) {
                            *saw_merge_out = true;
                            if (merge_operands) {
                                merge_operands->emplace_back(bptr + em.data_off + em.key_len, em.val_len);
                            }
                        }
                    }
                }
            }
        }
    }
    return LookupResult::kNotFound;
}

SSTableReader::LookupResult SSTableReader::Get(std::string_view key, uint64_t key_hash,
                                               uint64_t prefix8, uint8_t fp8,
                                               SeqNo read_seq, std::string* value_out,
                                               std::vector<std::string>* merge_operands,
                                               bool fill_cache,
                                               SeqNo min_seq_exclusive,
                                               bool force_verify_checksum,
                                               Status* err_out) const {
    if (prefix8 < meta_.min_prefix8 || prefix8 > meta_.max_prefix8) return LookupResult::kNotFound;
    if (prefix8 == meta_.min_prefix8 &&
        FastCompareWithPrefix(prefix8, key.data(), key.size(), meta_.min_prefix8, meta_.min_key.data(), meta_.min_key.size()) < 0) {
        return LookupResult::kNotFound;
    }
    if (prefix8 == meta_.max_prefix8 &&
        FastCompareWithPrefix(prefix8, key.data(), key.size(), meta_.max_prefix8, meta_.max_key.data(), meta_.max_key.size()) > 0) {
        return LookupResult::kNotFound;
    }

    if (!filter_.MayContainHash(key_hash)) {
        if (metrics_) HotMetricsShard::Add(metrics_->Hot().filter_rejects);
        return LookupResult::kNotFound;
    }

    uint32_t bidx = FindBlockIndex(key, prefix8);
    bool saw_merge = false;

    for (uint32_t cur_blk = bidx; cur_blk < index_.size(); ++cur_blk) {
        if (cur_blk > bidx) {
            if (index_prefixes_[cur_blk] != prefix8 || IndexKey(cur_blk) != key) break;
        }

        bool matched_any_in_block = false;
        LookupResult lr = LookupResult::kNotFound;

        // Fast path A: local-only uncompressed mmap block (ZERO shared_ptr copy, ZERO cache probe!)
        bool probed_fast = false;
        if (!remote_read_fn_ && use_mmap_ && !verify_checksums_ && !force_verify_checksum &&
            mmap_ && mmap_->Valid()) {
            const auto& ie = index_[cur_blk];
            if (ie.offset <= mmap_->Size() && ie.size + kBlockTrailerSize <= mmap_->Size() - ie.offset) {
                const char* ptr = mmap_->Data() + ie.offset;
                if (static_cast<CompressionType>(static_cast<uint8_t>(ptr[ie.size])) == CompressionType::kNone) {
                    lr = SearchFastBlock(ptr, ie.size, key, prefix8, fp8,
                                         read_seq, min_seq_exclusive, value_out, merge_operands,
                                         &matched_any_in_block, &saw_merge, err_out);
                    probed_fast = true;
                }
            }
        }

        // Fast path B: zero-refcount flat S3-FIFO block cache probe (ZERO shared_ptr atomic LOCK XADD!)
        if (!probed_fast && block_cache_ && !force_verify_checksum) {
            probed_fast = block_cache_->GetAndProbe(
                meta_.file_id, index_[cur_blk].offset,
                [&](const CachedBlock* cb) {
                    lr = SearchFastBlock(cb->raw.data(), cb->raw.size(), key, prefix8, fp8,
                                         read_seq, min_seq_exclusive, value_out, merge_operands,
                                         &matched_any_in_block, &saw_merge, err_out);
                });
            if (probed_fast) {
                if (metrics_) HotMetricsShard::Add(metrics_->Hot().cache_hits);
            }
        }

        if (!probed_fast) {
            std::shared_ptr<const CachedBlock> held;
            std::shared_ptr<const MmapRegion> held_mmap;
            const char* bptr = nullptr;
            size_t blen = 0;
            Status rs = ReadBlock(cur_blk, &held, &held_mmap, &bptr, &blen, fill_cache, force_verify_checksum);
            if (!rs.ok()) {
                if (err_out) *err_out = rs;
                return LookupResult::kError;
            }
            lr = SearchFastBlock(bptr, blen, key, prefix8, fp8,
                                 read_seq, min_seq_exclusive, value_out, merge_operands,
                                 &matched_any_in_block, &saw_merge, err_out);
        }

        if (lr != LookupResult::kNotFound) return lr;

        if (!matched_any_in_block && !saw_merge) {
            // Do not bail out early if the next block is a continuation of `key`! (Neon C1)
            if (cur_blk + 1 < index_.size() && index_[cur_blk + 1].continues_prev_key &&
                index_prefixes_[cur_blk + 1] == prefix8 && IndexKey(cur_blk + 1) == key) {
                continue;
            }
            if (metrics_) HotMetricsShard::Add(metrics_->Hot().filter_false_positives);
            return LookupResult::kNotFound;
        }
    }

    return saw_merge ? LookupResult::kFoundMerge : LookupResult::kNotFound;
}

// ---------------- SSTableReader::Iterator ----------------

SSTableReader::Iterator::Iterator(const SSTableReader* reader, bool fill_cache, uint32_t prefetch)
    : reader_(reader), fill_cache_(fill_cache), prefetch_(prefetch) {}

bool SSTableReader::Iterator::LoadBlock(uint32_t bidx) {
    if (!reader_ || bidx >= reader_->NumBlocks()) {
        valid_ = false;
        block_idx_ = UINT32_MAX;
        held_block_.reset();
        held_mmap_.reset();
        return false;
    }
    if (bidx == block_idx_ && valid_) {
        return true;
    }
    if (prefetch_ > 0 && !reader_->HasLocalFile() && bidx >= prefetched_until_) {
        reader_->PrefetchBlocks(bidx, prefetch_);
        prefetched_until_ = bidx + prefetch_;
    }
    held_block_.reset();
    held_mmap_.reset();
    Status s = reader_->ReadBlock(bidx, &held_block_, &held_mmap_, &block_ptr_, &block_len_, fill_cache_);
    FastBlockHeader hdr{};
    if (!s.ok() || !ValidateFastBlock(block_ptr_, block_len_, &hdr) || hdr.num_entries == 0) {
        valid_ = false;
        block_idx_ = UINT32_MAX;
        return false;
    }
    block_idx_ = bidx;
    num_entries_ = hdr.num_entries;
    prefix_off_ = hdr.prefix_offset;
    meta_off_ = hdr.meta_offset;
    LoadEntry(0);
    return true;
}

void SSTableReader::Iterator::LoadEntry(uint32_t eidx) {
    entry_idx_ = eidx;
    std::memcpy(&cur_meta_, block_ptr_ + meta_off_ + static_cast<size_t>(eidx) * sizeof(FastEntryMeta), sizeof(cur_meta_));
    cur_prefix8_ = DecodeFixed64(block_ptr_ + prefix_off_ + static_cast<size_t>(eidx) * 8);
    if (cur_meta_.data_off > block_len_ || cur_meta_.key_len > block_len_ - cur_meta_.data_off ||
        cur_meta_.val_len > block_len_ - cur_meta_.data_off - cur_meta_.key_len) {
        valid_ = false;
        return;
    }
    valid_ = true;
}

void SSTableReader::Iterator::SeekToFirst() {
    if (!reader_ || reader_->NumBlocks() == 0) { valid_ = false; return; }
    if (block_idx_ == 0 && valid_) { LoadEntry(0); return; }
    LoadBlock(0);
}

void SSTableReader::Iterator::Seek(std::string_view target) {
    if (!reader_ || reader_->NumBlocks() == 0) { valid_ = false; return; }
    uint64_t tp8 = LoadPrefix8BE(target);
    uint32_t bidx = reader_->FindBlockIndex(target, tp8);
    if (!LoadBlock(bidx)) return;

    const char* pbase = block_ptr_ + prefix_off_;
    const char* mbase = block_ptr_ + meta_off_;
    uint32_t lo = 0, hi = num_entries_;
    while (lo < hi) {
        uint32_t mid = (lo + hi) >> 1;
        uint64_t mp = DecodeFixed64(pbase + static_cast<size_t>(mid) * 8);
        int cmp;
        if (tp8 != mp) {
            cmp = (tp8 < mp) ? -1 : 1;
        } else {
            FastEntryMeta em{};
            std::memcpy(&em, mbase + static_cast<size_t>(mid) * sizeof(FastEntryMeta), sizeof(em));
            if (em.data_off > block_len_ || em.key_len > block_len_ - em.data_off) {
                valid_ = false;
                return;
            }
            cmp = FastCompareWithPrefix(tp8, target.data(), target.size(),
                                        mp, block_ptr_ + em.data_off, em.key_len);
        }
        if (cmp <= 0) hi = mid;
        else lo = mid + 1;
    }

    if (lo < num_entries_) {
        LoadEntry(lo);
    } else {
        LoadBlock(bidx + 1);
    }
}

void SSTableReader::Iterator::Next() {
    if (!valid_) return;
    if (entry_idx_ + 1 < num_entries_) {
        LoadEntry(entry_idx_ + 1);
    } else {
        LoadBlock(block_idx_ + 1);
    }
}

void SSTableReader::Iterator::SkipCurrentKey() {
    if (!valid_) return;
    uint64_t p8 = cur_prefix8_;
    // Ultra-fast intra-block path: 99.9% of compacted SST entries have distinct adjacent keys -> ZERO string copy!
    if (entry_idx_ + 1 < num_entries_) {
        uint64_t next_p8 = DecodeFixed64(block_ptr_ + prefix_off_ + static_cast<size_t>(entry_idx_ + 1) * 8);
        if (next_p8 != p8) {
            LoadEntry(entry_idx_ + 1);
            return;
        }
        std::string_view cur_k = Key();
        uint32_t nxt = entry_idx_ + 1;
        while (nxt < num_entries_) {
            uint64_t np = DecodeFixed64(block_ptr_ + prefix_off_ + static_cast<size_t>(nxt) * 8);
            if (np != p8) {
                LoadEntry(nxt);
                return;
            }
            FastEntryMeta em{};
            std::memcpy(&em, block_ptr_ + meta_off_ + static_cast<size_t>(nxt) * sizeof(FastEntryMeta), sizeof(em));
            if (em.data_off > block_len_ || em.key_len > block_len_ - em.data_off) {
                valid_ = false;
                return;
            }
            if (em.key_len != cur_k.size() ||
                (cur_k.size() > 8 && std::memcmp(block_ptr_ + em.data_off + 8, cur_k.data() + 8, cur_k.size() - 8) != 0)) {
                LoadEntry(nxt);
                return;
            }
            ++nxt;
        }
    }

    // At end of current block: check if next block can even start with the same prefix8 before allocating!
    uint32_t next_blk = block_idx_ + 1;
    if (next_blk >= reader_->NumBlocks()) {
        valid_ = false;
        return;
    }
    if (reader_->index_prefixes_[next_blk] != p8) {
        LoadBlock(next_blk);
        return;
    }

    // Rare cross-block same-key overflow (e.g., >4KB of merge versions on one key)
    std::string saved_key(Key());
    if (!LoadBlock(next_blk)) return;
    while (valid_ && cur_prefix8_ == p8 && Key() == saved_key) {
        Next();
    }
}

bool SSTableReader::Iterator::NextVisiblePut(SeqNo read_seq, std::string_view* key_out,
                                             std::string_view* val_out) noexcept {
    if (!valid_) return false;
    uint32_t nxt = entry_idx_ + 1;
    if (nxt >= num_entries_) return false;

    uint64_t next_p8 = DecodeFixed64(block_ptr_ + prefix_off_ + static_cast<size_t>(nxt) * 8);
    FastEntryMeta em{};
    std::memcpy(&em, block_ptr_ + meta_off_ + static_cast<size_t>(nxt) * sizeof(FastEntryMeta), sizeof(em));

    // Check if next entry is a distinct key (compare prefix8 first; if equal, compare full key)
    if (next_p8 == cur_prefix8_) {
        if (em.data_off > block_len_ || em.key_len > block_len_ - em.data_off ||
            em.val_len > block_len_ - em.data_off - em.key_len) {
            return false;
        }
        if (em.key_len == cur_meta_.key_len &&
            (em.key_len <= 8 ||
             std::memcmp(block_ptr_ + em.data_off + 8, block_ptr_ + cur_meta_.data_off + 8, em.key_len - 8) == 0)) {
            return false; // Duplicate version of same key -> let generic SkipCurrentKey handle
        }
    } else {
        if (em.data_off > block_len_ || em.key_len > block_len_ - em.data_off ||
            em.val_len > block_len_ - em.data_off - em.key_len) {
            return false;
        }
    }

    if (em.Type() != ValueType::kPut || em.Seq() > read_seq) {
        return false;
    }

    entry_idx_ = nxt;
    cur_meta_ = em;
    cur_prefix8_ = next_p8;
    *key_out = {block_ptr_ + em.data_off, em.key_len};
    *val_out = {block_ptr_ + em.data_off + em.key_len, em.val_len};
    return true;
}

} // namespace aether
