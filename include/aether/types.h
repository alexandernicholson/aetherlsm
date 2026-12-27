#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace aether {

using SeqNo = uint64_t;
constexpr SeqNo kMaxSeqNo = (uint64_t{1} << 56) - 1;

enum class ValueType : uint8_t {
    kPut = 1,
    kDelete = 2,
    kMerge = 3,
    kRangeDelete = 4,
};

enum class CompressionType : uint8_t {
    kNone = 0,
    kLZ4 = 1,
    kZstd = 2,
};

struct Status {
    enum class Code : uint8_t {
        kOk = 0,
        kNotFound = 1,
        kCorruption = 2,
        kIOError = 3,
        kInvalidArgument = 4,
        kAlreadyExists = 5,
        kBusy = 6,
        kNetworkError = 7,
        kFenced = 8,
    };

    Code code = Code::kOk;
    std::string message;

    bool ok() const noexcept { return code == Code::kOk; }
    bool is_not_found() const noexcept { return code == Code::kNotFound; }
    bool is_already_exists() const noexcept { return code == Code::kAlreadyExists; }
    bool is_fenced() const noexcept { return code == Code::kFenced; }

    static Status OK() { return {Code::kOk, {}}; }
    static Status NotFound(std::string msg = {}) { return {Code::kNotFound, std::move(msg)}; }
    static Status Corruption(std::string msg) { return {Code::kCorruption, std::move(msg)}; }
    static Status IOError(std::string msg) { return {Code::kIOError, std::move(msg)}; }
    static Status InvalidArgument(std::string msg) { return {Code::kInvalidArgument, std::move(msg)}; }
    static Status AlreadyExists(std::string msg = {}) { return {Code::kAlreadyExists, std::move(msg)}; }
    static Status Busy(std::string msg = {}) { return {Code::kBusy, std::move(msg)}; }
    static Status NetworkError(std::string msg) { return {Code::kNetworkError, std::move(msg)}; }
    static Status Fenced(std::string msg) { return {Code::kFenced, std::move(msg)}; }

    std::string to_string() const {
        if (ok()) return "OK";
        static const char* kNames[] = {
            "OK", "NotFound", "Corruption", "IOError", "InvalidArgument",
            "AlreadyExists", "Busy", "NetworkError", "Fenced"
        };
        std::string res = kNames[static_cast<uint8_t>(code)];
        if (!message.empty()) {
            res += ": ";
            res += message;
        }
        return res;
    }
};

class MergeOperator;
class RollupPolicy;
class ObjectStore;

struct S3Config {
    bool enabled = false;
    std::string endpoint = "http://127.0.0.1:9000";
    std::string bucket = "aether-lsm";
    std::string prefix = "db/";
    std::string region = "us-east-1";
    std::string access_key = "aetheradmin";
    std::string secret_key = "aethersecret";
    uint64_t local_cache_budget_bytes = 0;
    bool sync_upload = true;
    uint32_t range_prefetch_blocks = 4;
    std::shared_ptr<ObjectStore> custom_store;
};

struct Options {
    size_t memtable_size_bytes = 64ULL * 1024 * 1024;
    size_t max_immutable_memtables = 4;

    size_t block_size_bytes = 4096;
    size_t target_file_size_base = 64ULL * 1024 * 1024;
    size_t l1_max_bytes = 256ULL * 1024 * 1024;
    uint32_t level_size_multiplier = 10;
    uint32_t max_levels = 7;

    uint32_t l0_compaction_trigger = 4;
    uint32_t l0_slowdown_trigger = 16;
    uint32_t l0_stop_trigger = 32;

    uint32_t bloom_bits_per_key_l0 = 14;
    uint32_t bloom_bits_per_key_l1 = 10;
    bool use_ribbon_l2_plus = true;
    uint32_t ribbon_fp_bits = 8;

    size_t block_cache_bytes = 128ULL * 1024 * 1024;

    CompressionType l0_compression = CompressionType::kNone;
    CompressionType l1_compression = CompressionType::kLZ4;
    CompressionType deep_compression = CompressionType::kZstd;

    bool enable_wal = true;
    bool buffered_wal = false; // false => write(2) on every op (SIGKILL durability parity with RocksDB/LevelDB!)
    bool sync_wal = false;
    bool use_mmap_reads = true;
    bool use_io_uring = true;
    bool verify_checksums = true;

    uint32_t max_flush_threads = 1;
    uint32_t max_compaction_threads = 2;
    bool enable_background_compaction = true;

    std::shared_ptr<MergeOperator> merge_operator;
    std::shared_ptr<RollupPolicy> rollup_policy;
    S3Config s3;
};

struct WriteOptions {
    bool sync = false;
    bool disable_wal = false;
};

struct ReadOptions {
    SeqNo snapshot_seq = 0;
    bool verify_checksums = false;
    bool fill_cache = true;
    bool bypass_s3_prefetch = false;
};

struct WriteBatch {
    struct Op {
        ValueType type;
        std::string key;
        std::string value;
    };

    std::vector<Op> ops;
    size_t approx_bytes = 0;

    void Put(std::string_view key, std::string_view value) {
        ops.push_back({ValueType::kPut, std::string(key), std::string(value)});
        approx_bytes += key.size() + value.size() + 16;
    }
    void Delete(std::string_view key) {
        ops.push_back({ValueType::kDelete, std::string(key), {}});
        approx_bytes += key.size() + 16;
    }
    void Merge(std::string_view key, std::string_view delta) {
        ops.push_back({ValueType::kMerge, std::string(key), std::string(delta)});
        approx_bytes += key.size() + delta.size() + 16;
    }
    void DeleteRange(std::string_view start_key, std::string_view end_key) {
        ops.push_back({ValueType::kRangeDelete, std::string(start_key), std::string(end_key)});
        approx_bytes += start_key.size() + end_key.size() + 16;
    }
    void Clear() {
        ops.clear();
        approx_bytes = 0;
    }
    size_t Count() const noexcept { return ops.size(); }
    bool Empty() const noexcept { return ops.empty(); }
};

// Sharded zero-false-sharing metrics (64 per-thread shards, zero-LOCK relaxed updates!).
struct alignas(128) HotMetricsShard {
    std::atomic<uint64_t> puts{0};
    std::atomic<uint64_t> deletes{0};
    std::atomic<uint64_t> merges{0};
    std::atomic<uint64_t> gets{0};
    std::atomic<uint64_t> get_hits{0};
    std::atomic<uint64_t> bytes_written_wal{0};
    std::atomic<uint64_t> cache_hits{0};
    std::atomic<uint64_t> cache_misses{0};
    std::atomic<uint64_t> filter_rejects{0};
    std::atomic<uint64_t> filter_false_positives{0};

    static inline void Add(std::atomic<uint64_t>& a, uint64_t delta = 1) noexcept {
        // Plain load+store relaxed emits a single non-LOCK instruction on x86-64 AND is 100% TSan-clean!
        a.store(a.load(std::memory_order_relaxed) + delta, std::memory_order_relaxed);
    }
};

inline uint32_t MetricsThreadSlot() noexcept {
    static std::atomic<uint32_t> g_slot{0};
    thread_local uint32_t s = g_slot.fetch_add(1, std::memory_order_relaxed) & 63u;
    return s;
}

struct alignas(64) Metrics {
    static constexpr size_t kHotShards = 64;
    HotMetricsShard hot[kHotShards];

    inline HotMetricsShard& Hot() noexcept { return hot[MetricsThreadSlot()]; }

    alignas(64) std::atomic<uint64_t> range_deletes{0};
    alignas(64) std::atomic<uint64_t> filter_rejects{0};
    alignas(64) std::atomic<uint64_t> filter_false_positives{0};
    alignas(64) std::atomic<uint64_t> cache_hits{0};
    alignas(64) std::atomic<uint64_t> cache_misses{0};
    alignas(64) std::atomic<uint64_t> flushes{0};
    alignas(64) std::atomic<uint64_t> compactions{0};
    alignas(64) std::atomic<uint64_t> trivial_moves{0};
    alignas(64) std::atomic<uint64_t> rollups_folded{0};
    alignas(64) std::atomic<uint64_t> bytes_written_sst{0};
    alignas(64) std::atomic<uint64_t> s3_uploads{0};
    alignas(64) std::atomic<uint64_t> s3_range_reads{0};
    alignas(64) std::atomic<uint64_t> s3_bytes_fetched{0};
    alignas(64) std::atomic<uint64_t> local_sst_evictions{0};
    alignas(64) std::atomic<uint64_t> write_stalls{0};

    uint64_t TotalPuts() const noexcept { uint64_t s = 0; for (auto& h : hot) s += h.puts.load(std::memory_order_relaxed); return s; }
    uint64_t TotalGets() const noexcept { uint64_t s = 0; for (auto& h : hot) s += h.gets.load(std::memory_order_relaxed); return s; }
    uint64_t TotalGetHits() const noexcept { uint64_t s = 0; for (auto& h : hot) s += h.get_hits.load(std::memory_order_relaxed); return s; }
    uint64_t TotalCacheHits() const noexcept { uint64_t s = cache_hits.load(std::memory_order_relaxed); for (auto& h : hot) s += h.cache_hits.load(std::memory_order_relaxed); return s; }
    uint64_t TotalFilterRejects() const noexcept { uint64_t s = filter_rejects.load(std::memory_order_relaxed); for (auto& h : hot) s += h.filter_rejects.load(std::memory_order_relaxed); return s; }
};

} // namespace aether
