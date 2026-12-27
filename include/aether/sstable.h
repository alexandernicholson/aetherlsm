#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>
#include "aether/bloom_ribbon.h"
#include "aether/cache.h"
#include "aether/cpu_accel.h"
#include "aether/io_engine.h"
#include "aether/types.h"

namespace aether {

struct FileMeta {
    uint64_t file_id = 0;
    uint32_t level = 0;
    uint64_t file_size = 0;
    uint64_t num_entries = 0;
    SeqNo min_seq = 0;
    SeqNo max_seq = 0;
    std::string min_key;
    std::string max_key;
    uint64_t min_prefix8 = 0;
    uint64_t max_prefix8 = 0;

    uint64_t filter_offset = 0;
    uint64_t filter_size = 0;
    uint64_t index_offset = 0;
    uint64_t index_size = 0;

    std::string s3_key;
    bool in_s3 = false;
    bool local_present = true;
};

// FastBlock header (16 bytes) + inline 24-byte entry metadata.
struct FastBlockHeader {
    uint32_t num_entries;
    uint32_t fp_offset;     // 32B aligned, padded to multiple of 32B for safe AVX2 loads
    uint32_t prefix_offset; // 8B aligned contiguous uint64_t prefix8[num_entries]
    uint32_t meta_offset;   // 8B aligned contiguous FastEntryMeta[num_entries]
};

struct FastEntryMeta {
    uint64_t seq_type;
    uint32_t data_off;
    uint32_t key_len;
    uint32_t val_len;
    uint32_t reserved;

    inline SeqNo Seq() const noexcept { return seq_type >> 8; }
    inline ValueType Type() const noexcept { return static_cast<ValueType>(seq_type & 0xFFu); }
};

static_assert(sizeof(FastBlockHeader) == 16, "FastBlockHeader must be 16 bytes");
static_assert(sizeof(FastEntryMeta) == 24, "FastEntryMeta must be 24 bytes");

class SSTableBuilder {
public:
    SSTableBuilder(uint64_t file_id, uint32_t level, const Options& opts);
    ~SSTableBuilder();

    Status Open(const std::string& path);
    Status Add(std::string_view key, SeqNo seq, ValueType type, std::string_view value);
    Status Finish(FileMeta* meta_out);
    void Abandon();

    uint64_t EstimatedSize() const noexcept { return offset_ + block_data_.size() + block_metas_.size() * 36; }
    uint64_t NumEntries() const noexcept { return num_entries_; }

private:
    struct IndexEntry {
        std::string first_key;
        uint64_t first_prefix8;
        uint64_t offset;
        uint32_t size;
        bool continues_prev_key = false;
    };

    Status FlushBlock();
    Status WriteRaw(const void* data, size_t len);

    uint64_t file_id_;
    uint32_t level_;
    const Options& opts_;
    CompressionType compression_;

    int fd_ = -1;
    std::string path_;
    uint64_t offset_ = 0;
    uint64_t num_entries_ = 0;
    SeqNo min_seq_ = kMaxSeqNo;
    SeqNo max_seq_ = 0;
    std::string min_key_;
    std::string max_key_;
    std::string last_unique_key_;
    bool has_last_key_ = false;
    bool block_continues_prev_key_ = false;

    std::vector<char> block_data_;
    std::vector<uint8_t> block_fps_;
    std::vector<uint64_t> block_prefixes_;
    std::vector<FastEntryMeta> block_metas_;
    std::string block_first_key_;
    uint64_t block_first_prefix8_ = 0;

    std::vector<IndexEntry> index_;
    std::vector<uint64_t> filter_hashes_;
    std::vector<char> io_buf_;
    std::vector<char> comp_buf_;
};

using RemoteRangeReadFn = std::function<Status(uint64_t file_id, const std::string& s3_key,
                                               uint64_t offset, size_t length, std::string* out)>;

class SSTableReader {
public:
    static constexpr uint64_t kFooterMagic = 0x4145544845525354ULL;
    static constexpr size_t kFooterSize = 64;
    static constexpr size_t kBlockTrailerSize = 5;
    static constexpr size_t kMaxBlockUncompressedBytes = 64ULL * 1024 * 1024;
    static constexpr uint32_t kIndexFlagContinuesPrevKey = 0x80000000u;

    struct IndexEntry {
        uint64_t first_prefix8;
        uint64_t offset;
        uint32_t size;
        uint32_t key_off;
        uint32_t key_len;
        bool continues_prev_key = false;
    };

    enum class LookupResult : uint8_t {
        kNotFound = 0,
        kFoundPut = 1,
        kFoundDelete = 2,
        kFoundMerge = 3,
        kError = 4,
    };

    SSTableReader(FileMeta meta, std::string local_path,
                  ShardedS3FifoCache* block_cache,
                  IoEngine* io_engine,
                  RemoteRangeReadFn remote_read_fn,
                  Metrics* metrics,
                  bool use_mmap,
                  bool verify_checksums);
    ~SSTableReader();

    Status Open();

    // Safely detaches local file handle & releases reader's mmap reference.
    // Live readers/iterators keep their pinned shared_ptr<const MmapRegion> valid until done!
    void DetachLocalFile();
    bool HasLocalFile() const noexcept { return local_attached_.load(std::memory_order_acquire); }

    // Register deferred physical deletion (local unlink + S3 DELETE) executed in ~SSTableReader()
    // ONLY once every SuperVersion and DBIterator referencing this SSTable has been destroyed!
    void SetObsoleteCleanup(std::function<void()> cleanup);

    void SetLevel(uint32_t lvl) noexcept { level_.store(lvl, std::memory_order_release); }
    uint32_t Level() const noexcept { return level_.load(std::memory_order_acquire); }

    LookupResult Get(std::string_view key, uint64_t key_hash, uint64_t prefix8, uint8_t fp8,
                     SeqNo read_seq, std::string* value_out,
                     std::vector<std::string>* merge_operands,
                     bool fill_cache = true,
                     SeqNo min_seq_exclusive = 0,
                     bool force_verify_checksum = false,
                     Status* err_out = nullptr) const;

    Status ReadBlock(uint32_t block_idx,
                     std::shared_ptr<const CachedBlock>* cached_out,
                     std::shared_ptr<const MmapRegion>* mmap_pin_out,
                     const char** zero_copy_ptr_out,
                     size_t* zero_copy_len_out,
                     bool fill_cache = true,
                     bool force_verify_checksum = false) const;

    void PrefetchBlocks(uint32_t start_block, uint32_t count) const;

    class Iterator {
    public:
        Iterator() = default;
        explicit Iterator(const SSTableReader* reader, bool fill_cache = true, uint32_t prefetch = 0);

        void SeekToFirst();
        void Seek(std::string_view target);
        void Next();
        void SkipCurrentKey();
        // Ultra-fast intra-block scan fast path: skips current key and populates next visible kPut in ONE call!
        bool NextVisiblePut(SeqNo read_seq, std::string_view* key_out, std::string_view* val_out) noexcept;

        bool Valid() const noexcept { return valid_; }
        std::string_view Key() const noexcept {
            return {block_ptr_ + cur_meta_.data_off, cur_meta_.key_len};
        }
        std::string_view Value() const noexcept {
            return {block_ptr_ + cur_meta_.data_off + cur_meta_.key_len, cur_meta_.val_len};
        }
        uint64_t Prefix8() const noexcept { return cur_prefix8_; }
        SeqNo Seq() const noexcept { return cur_meta_.Seq(); }
        ValueType Type() const noexcept { return cur_meta_.Type(); }

    private:
        bool LoadBlock(uint32_t block_idx);
        void LoadEntry(uint32_t entry_idx);

        const SSTableReader* reader_ = nullptr;
        bool fill_cache_ = true;
        uint32_t prefetch_ = 0;
        uint32_t prefetched_until_ = 0;

        uint32_t block_idx_ = UINT32_MAX;
        uint32_t entry_idx_ = 0;
        uint32_t num_entries_ = 0;
        bool valid_ = false;

        std::shared_ptr<const CachedBlock> held_block_;
        std::shared_ptr<const MmapRegion> held_mmap_;
        const char* block_ptr_ = nullptr;
        size_t block_len_ = 0;
        uint32_t prefix_off_ = 0;
        uint32_t meta_off_ = 0;
        FastEntryMeta cur_meta_{};
        uint64_t cur_prefix8_ = 0;
    };

    Iterator NewIterator(bool fill_cache = true, uint32_t prefetch = 0) const {
        return Iterator(this, fill_cache, prefetch);
    }

    const FileMeta& Meta() const noexcept { return meta_; }
    uint32_t NumBlocks() const noexcept { return static_cast<uint32_t>(index_.size()); }

    inline bool MayContainHash(uint64_t key_hash) const noexcept {
        return filter_.MayContainHash(key_hash);
    }

    uint32_t FindBlockIndex(std::string_view key, uint64_t prefix8) const noexcept;

private:
    Status ReadRawRange(uint64_t offset, size_t length, std::string* out) const;
    Status DecompressAndVerify(const char* raw, size_t payload_size, CompressionType comp,
                               uint32_t expected_crc, bool verify_crc, std::vector<char>* out) const;
    static bool ValidateFastBlock(const char* bptr, size_t blen, FastBlockHeader* hdr_out) noexcept;
    static LookupResult SearchFastBlock(const char* bptr, size_t blen,
                                        std::string_view key, uint64_t prefix8, uint8_t fp8,
                                        SeqNo read_seq, SeqNo min_seq_exclusive,
                                        std::string* value_out, std::vector<std::string>* merge_operands,
                                        bool* matched_any_out, bool* saw_merge_out,
                                        Status* err_out) noexcept;

    inline std::string_view IndexKey(uint32_t idx) const noexcept {
        return {index_keys_arena_.data() + index_[idx].key_off, index_[idx].key_len};
    }

    FileMeta meta_;
    std::atomic<uint32_t> level_;
    std::string local_path_;
    ShardedS3FifoCache* block_cache_;
    IoEngine* io_engine_;
    RemoteRangeReadFn remote_read_fn_;
    Metrics* metrics_;
    bool use_mmap_;
    bool verify_checksums_;

    mutable std::mutex local_mu_;
    std::atomic<bool> local_attached_{false};
    int fd_ = -1;
    std::shared_ptr<const MmapRegion> mmap_;

    // Per-block verified bitset: immutable mmap blocks verify CRC32C once instead of every Get()!
    mutable std::vector<std::atomic<uint64_t>> verified_bits_;

    SSTFilter filter_;
    std::vector<uint64_t> index_prefixes_;
    std::vector<IndexEntry> index_;
    std::string index_keys_arena_;

    std::mutex cleanup_mu_;
    std::function<void()> obsolete_cleanup_;
};

} // namespace aether
