#include "aether/c_api.h"

#include <atomic>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "aether/db.h"
#include "aether/merge_rollup.h"
#include "aether/object_store.h"

static_assert(std::endian::native == std::endian::little,
              "AetherLSM C API binary helpers assume little-endian host");
static_assert(sizeof(aether_stats_t) == 32, "aether_stats_t must be 32 bytes");
static_assert(static_cast<uint8_t>(aether::Status::Code::kOk) == AETHER_OK);
static_assert(static_cast<uint8_t>(aether::Status::Code::kNotFound) == AETHER_NOT_FOUND);
static_assert(static_cast<uint8_t>(aether::Status::Code::kCorruption) == AETHER_CORRUPTION);
static_assert(static_cast<uint8_t>(aether::Status::Code::kIOError) == AETHER_IO_ERROR);
static_assert(static_cast<uint8_t>(aether::Status::Code::kInvalidArgument) == AETHER_INVALID_ARGUMENT);
static_assert(static_cast<uint8_t>(aether::Status::Code::kAlreadyExists) == AETHER_ALREADY_EXISTS);
static_assert(static_cast<uint8_t>(aether::Status::Code::kBusy) == AETHER_BUSY);
static_assert(static_cast<uint8_t>(aether::Status::Code::kNetworkError) == AETHER_NETWORK_ERROR);
static_assert(static_cast<uint8_t>(aether::Status::Code::kFenced) == AETHER_FENCED);

struct aether_options_t {
    aether::Options opts;
    aether::Status error = aether::Status::OK();
};

struct aether_db_t {
    std::shared_ptr<aether::AetherDB> db;
    std::atomic<bool> closed{false};
};

struct aether_write_batch_t {
    aether::WriteBatch batch;
    aether::Status error = aether::Status::OK();
};

struct aether_snapshot_t {
    std::shared_ptr<aether::AetherDB> db_pin;
    const aether::Snapshot* snap = nullptr;
};

struct aether_iterator_t {
    std::shared_ptr<aether::AetherDB> db_pin;
    std::unique_ptr<aether::DBIterator> iter;
};

struct aether_local_s3_server_t {
    std::unique_ptr<aether::LocalS3Server> server;
};

namespace {

constexpr const char kEmptySliceSentinel[1] = {'\0'};

inline char* DupString(std::string_view sv) noexcept {
    char* buf = static_cast<char*>(std::malloc(sv.size() + 1));
    if (!buf) return nullptr;
    if (!sv.empty()) {
        std::memcpy(buf, sv.data(), sv.size());
    }
    buf[sv.size()] = '\0';
    return buf;
}

inline void SetError(char** err_out, std::string_view msg) noexcept {
    if (!err_out) return;
    *err_out = msg.empty() ? nullptr : DupString(msg);
}

inline void ClearError(char** err_out) noexcept {
    if (err_out) *err_out = nullptr;
}

inline aether_status_code_t ToStatusCode(const aether::Status& s, char** err_out) noexcept {
    if (s.ok()) {
        ClearError(err_out);
        return AETHER_OK;
    }
    SetError(err_out, s.to_string());
    return static_cast<aether_status_code_t>(static_cast<uint8_t>(s.code));
}

inline aether::CompressionType ToCompression(aether_compression_t c) noexcept {
    switch (c) {
        case AETHER_COMPRESSION_NONE: return aether::CompressionType::kNone;
        case AETHER_COMPRESSION_LZ4: return aether::CompressionType::kLZ4;
        case AETHER_COMPRESSION_ZSTD: return aether::CompressionType::kZstd;
    }
    return aether::CompressionType::kNone;
}

inline aether::WriteOptions ToWriteOptions(const aether_write_options_t* wo) noexcept {
    aether::WriteOptions out{};
    if (wo) {
        out.sync = (wo->sync != 0);
        out.disable_wal = (wo->disable_wal != 0);
    }
    return out;
}

inline aether::ReadOptions ToReadOptions(const aether_read_options_t* ro) noexcept {
    aether::ReadOptions out{};
    if (ro) {
        out.snapshot_seq = ro->snapshot_seq;
        out.verify_checksums = (ro->verify_checksums != 0);
        out.fill_cache = (ro->fill_cache != 0);
        out.bypass_s3_prefetch = (ro->bypass_s3_prefetch != 0);
    }
    return out;
}

inline bool ValidateSlice(const char* ptr, size_t len) noexcept {
    return (len == 0) || (ptr != nullptr);
}

inline std::string_view MakeView(const char* ptr, size_t len) noexcept {
    return (len == 0) ? std::string_view{} : std::string_view(ptr, len);
}

// Fast zero-refcount check for synchronous operations (avoids shared_ptr LOCK XADD bouncing!).
// Caller guarantees `handle` is not concurrently destroyed via aether_db_destroy().
inline aether::AetherDB* BorrowOpenDb(const aether_db_t* handle, char** err_out) noexcept {
    if (!handle || !handle->db) {
        SetError(err_out, "InvalidArgument: null database handle");
        return nullptr;
    }
    if (handle->closed.load(std::memory_order_acquire)) {
        SetError(err_out, "InvalidArgument: database is closed");
        return nullptr;
    }
    return handle->db.get();
}

// Reference-pinned acquisition for long-lived child objects (Snapshot, Iterator) that may outlive DB destroy.
inline std::shared_ptr<aether::AetherDB> PinOpenDb(const aether_db_t* handle) noexcept {
    if (!handle || !handle->db || handle->closed.load(std::memory_order_acquire)) {
        return nullptr;
    }
    return handle->db;
}

} // namespace

extern "C" {

const char* aether_version_string(void) {
    return AETHER_VERSION_STRING;
}

void aether_free(void* ptr) {
    std::free(ptr);
}

aether_write_options_t aether_write_options_default(void) {
    aether_write_options_t wo{};
    wo.sync = 0;
    wo.disable_wal = 0;
    return wo;
}

aether_read_options_t aether_read_options_default(void) {
    aether_read_options_t ro{};
    ro.snapshot_seq = 0;
    ro.verify_checksums = 0;
    ro.fill_cache = 1;
    ro.bypass_s3_prefetch = 0;
    return ro;
}

// ---------------- Options ----------------

aether_options_t* aether_options_create(void) {
    try {
        return new aether_options_t();
    } catch (...) {
        return nullptr;
    }
}

void aether_options_destroy(aether_options_t* opts) {
    delete opts;
}

void aether_options_set_memtable_size_bytes(aether_options_t* opts, size_t bytes) {
    if (opts) opts->opts.memtable_size_bytes = bytes;
}

void aether_options_set_max_immutable_memtables(aether_options_t* opts, size_t count) {
    if (opts) opts->opts.max_immutable_memtables = count;
}

void aether_options_set_block_size_bytes(aether_options_t* opts, size_t bytes) {
    if (opts) opts->opts.block_size_bytes = bytes;
}

void aether_options_set_target_file_size_base(aether_options_t* opts, size_t bytes) {
    if (opts) opts->opts.target_file_size_base = bytes;
}

void aether_options_set_l1_max_bytes(aether_options_t* opts, size_t bytes) {
    if (opts) opts->opts.l1_max_bytes = bytes;
}

void aether_options_set_level_size_multiplier(aether_options_t* opts, uint32_t mult) {
    if (opts) opts->opts.level_size_multiplier = mult;
}

void aether_options_set_max_levels(aether_options_t* opts, uint32_t max_levels) {
    if (opts) opts->opts.max_levels = max_levels;
}

void aether_options_set_l0_triggers(aether_options_t* opts,
                                    uint32_t compaction_trigger,
                                    uint32_t slowdown_trigger,
                                    uint32_t stop_trigger) {
    if (!opts) return;
    opts->opts.l0_compaction_trigger = compaction_trigger;
    opts->opts.l0_slowdown_trigger = slowdown_trigger;
    opts->opts.l0_stop_trigger = stop_trigger;
}

void aether_options_set_bloom_bits_per_key(aether_options_t* opts, uint32_t l0_bits, uint32_t l1_bits) {
    if (!opts) return;
    opts->opts.bloom_bits_per_key_l0 = l0_bits;
    opts->opts.bloom_bits_per_key_l1 = l1_bits;
}

void aether_options_set_ribbon(aether_options_t* opts, uint8_t use_ribbon_l2_plus, uint32_t fp_bits) {
    if (!opts) return;
    opts->opts.use_ribbon_l2_plus = (use_ribbon_l2_plus != 0);
    opts->opts.ribbon_fp_bits = fp_bits;
}

void aether_options_set_block_cache_bytes(aether_options_t* opts, size_t bytes) {
    if (opts) opts->opts.block_cache_bytes = bytes;
}

void aether_options_set_compression(aether_options_t* opts,
                                    aether_compression_t l0,
                                    aether_compression_t l1,
                                    aether_compression_t deep) {
    if (!opts) return;
    opts->opts.l0_compression = ToCompression(l0);
    opts->opts.l1_compression = ToCompression(l1);
    opts->opts.deep_compression = ToCompression(deep);
}

void aether_options_set_wal(aether_options_t* opts,
                            uint8_t enable_wal,
                            uint8_t buffered_wal,
                            uint8_t sync_wal) {
    if (!opts) return;
    opts->opts.enable_wal = (enable_wal != 0);
    opts->opts.buffered_wal = (buffered_wal != 0);
    opts->opts.sync_wal = (sync_wal != 0);
}

void aether_options_set_io(aether_options_t* opts,
                           uint8_t use_mmap_reads,
                           uint8_t use_io_uring,
                           uint8_t verify_checksums) {
    if (!opts) return;
    opts->opts.use_mmap_reads = (use_mmap_reads != 0);
    opts->opts.use_io_uring = (use_io_uring != 0);
    opts->opts.verify_checksums = (verify_checksums != 0);
}

void aether_options_set_background_threads(aether_options_t* opts,
                                           uint32_t flush_threads,
                                           uint32_t compaction_threads,
                                           uint8_t enable_background_compaction) {
    if (!opts) return;
    opts->opts.max_flush_threads = flush_threads;
    opts->opts.max_compaction_threads = compaction_threads;
    opts->opts.enable_background_compaction = (enable_background_compaction != 0);
}

void aether_options_set_merge_operator(aether_options_t* opts,
                                       aether_merge_operator_kind_t kind,
                                       char string_append_delim) {
    if (!opts) return;
    try {
        switch (kind) {
            case AETHER_MERGE_NONE:
                opts->opts.merge_operator.reset();
                break;
            case AETHER_MERGE_INT64_ADD:
                opts->opts.merge_operator = std::make_shared<aether::Int64AddMergeOperator>();
                break;
            case AETHER_MERGE_STATS_ROLLUP:
                opts->opts.merge_operator = std::make_shared<aether::StatsRollupMergeOperator>();
                break;
            case AETHER_MERGE_STRING_APPEND:
                opts->opts.merge_operator = std::make_shared<aether::StringAppendMergeOperator>(
                    string_append_delim);
                break;
            default:
                opts->error = aether::Status::InvalidArgument("unknown merge operator kind");
                break;
        }
    } catch (const std::exception& e) {
        opts->error = aether::Status::IOError(std::string("options merge_operator allocation failed: ") + e.what());
    } catch (...) {
        opts->error = aether::Status::IOError("options merge_operator allocation failed");
    }
}

void aether_options_set_time_bucket_rollup(aether_options_t* opts,
                                           uint32_t min_level,
                                           uint64_t bucket_size,
                                           char sep) {
    if (!opts) return;
    try {
        opts->opts.rollup_policy = std::make_shared<aether::TimeBucketRollupPolicy>(
            min_level, bucket_size, sep ? sep : ':');
    } catch (const std::exception& e) {
        opts->error = aether::Status::IOError(std::string("options rollup_policy allocation failed: ") + e.what());
    } catch (...) {
        opts->error = aether::Status::IOError("options rollup_policy allocation failed");
    }
}

void aether_options_clear_rollup_policy(aether_options_t* opts) {
    if (opts) opts->opts.rollup_policy.reset();
}

void aether_options_set_s3(aether_options_t* opts,
                           uint8_t enabled,
                           const char* endpoint,
                           const char* bucket,
                           const char* prefix,
                           const char* region,
                           const char* access_key,
                           const char* secret_key,
                           uint64_t local_cache_budget_bytes,
                           uint8_t sync_upload,
                           uint32_t range_prefetch_blocks) {
    if (!opts) return;
    try {
        aether::S3Config next = opts->opts.s3;
        next.enabled = (enabled != 0);
        if (endpoint) next.endpoint = endpoint;
        if (bucket) next.bucket = bucket;
        if (prefix) next.prefix = prefix;
        if (region) next.region = region;
        if (access_key) next.access_key = access_key;
        if (secret_key) next.secret_key = secret_key;
        next.local_cache_budget_bytes = local_cache_budget_bytes;
        next.sync_upload = (sync_upload != 0);
        next.range_prefetch_blocks = range_prefetch_blocks;
        opts->opts.s3 = std::move(next);
    } catch (const std::exception& e) {
        opts->error = aether::Status::IOError(std::string("options S3 config failed: ") + e.what());
    } catch (...) {
        opts->error = aether::Status::IOError("options S3 config failed");
    }
}

// ---------------- Database Lifecycle ----------------

aether_status_code_t aether_db_open(const char* db_dir,
                                    const aether_options_t* opts,
                                    aether_db_t** db_out,
                                    char** err_out) {
    ClearError(err_out);
    if (db_out) *db_out = nullptr;
    if (!db_dir || !db_out) {
        SetError(err_out, "InvalidArgument: db_dir and db_out must be non-null");
        return AETHER_INVALID_ARGUMENT;
    }
    if (opts && !opts->error.ok()) {
        return ToStatusCode(opts->error, err_out);
    }
    try {
        aether::Options eff_opts = opts ? opts->opts : aether::Options{};
        std::unique_ptr<aether::AetherDB> raw_db;
        aether::Status s = aether::AetherDB::Open(db_dir, eff_opts, &raw_db);
        if (!s.ok()) return ToStatusCode(s, err_out);

        auto handle = std::make_unique<aether_db_t>();
        handle->db = std::shared_ptr<aether::AetherDB>(std::move(raw_db));
        *db_out = handle.release();
        return AETHER_OK;
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_open");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_close(aether_db_t* db, char** err_out) {
    ClearError(err_out);
    if (!db || !db->db) return AETHER_OK;
    if (db->closed.exchange(true, std::memory_order_acq_rel)) {
        return AETHER_OK;
    }
    try {
        return ToStatusCode(db->db->Close(), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_close");
        return AETHER_INTERNAL_ERROR;
    }
}

void aether_db_destroy(aether_db_t* db) {
    if (!db) return;
    try {
        if (db->db && !db->closed.exchange(true, std::memory_order_acq_rel)) {
            (void)db->db->Close();
        }
    } catch (...) {
    }
    delete db;
}

// ---------------- Point & Batch Writes ----------------

aether_status_code_t aether_db_put(aether_db_t* db,
                                   const char* key, size_t key_len,
                                   const char* value, size_t value_len,
                                   const aether_write_options_t* wo,
                                   char** err_out) {
    ClearError(err_out);
    if (!ValidateSlice(key, key_len) || !ValidateSlice(value, value_len)) {
        SetError(err_out, "InvalidArgument: null buffer with non-zero length");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(inst->Put(MakeView(key, key_len), MakeView(value, value_len), ToWriteOptions(wo)), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_put");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_delete(aether_db_t* db,
                                      const char* key, size_t key_len,
                                      const aether_write_options_t* wo,
                                      char** err_out) {
    ClearError(err_out);
    if (!ValidateSlice(key, key_len)) {
        SetError(err_out, "InvalidArgument: null key with non-zero length");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(inst->Delete(MakeView(key, key_len), ToWriteOptions(wo)), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_delete");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_merge(aether_db_t* db,
                                     const char* key, size_t key_len,
                                     const char* delta, size_t delta_len,
                                     const aether_write_options_t* wo,
                                     char** err_out) {
    ClearError(err_out);
    if (!ValidateSlice(key, key_len) || !ValidateSlice(delta, delta_len)) {
        SetError(err_out, "InvalidArgument: null buffer with non-zero length");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(inst->Merge(MakeView(key, key_len), MakeView(delta, delta_len), ToWriteOptions(wo)), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_merge");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_delete_range(aether_db_t* db,
                                            const char* start_key, size_t start_len,
                                            const char* end_key, size_t end_len,
                                            const aether_write_options_t* wo,
                                            char** err_out) {
    ClearError(err_out);
    if (!ValidateSlice(start_key, start_len) || !ValidateSlice(end_key, end_len)) {
        SetError(err_out, "InvalidArgument: null buffer with non-zero length");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(
            inst->DeleteRange(MakeView(start_key, start_len), MakeView(end_key, end_len), ToWriteOptions(wo)),
            err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_delete_range");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_write(aether_db_t* db,
                                     const aether_write_batch_t* batch,
                                     const aether_write_options_t* wo,
                                     char** err_out) {
    ClearError(err_out);
    if (!batch) {
        SetError(err_out, "InvalidArgument: null write batch");
        return AETHER_INVALID_ARGUMENT;
    }
    if (!batch->error.ok()) {
        return ToStatusCode(batch->error, err_out);
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(inst->Write(batch->batch, ToWriteOptions(wo)), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_write");
        return AETHER_INTERNAL_ERROR;
    }
}

// ---------------- Point & Batch Reads ----------------

aether_status_code_t aether_db_get(aether_db_t* db,
                                   const char* key, size_t key_len,
                                   const aether_read_options_t* ro,
                                   char** value_out, size_t* value_len_out,
                                   char** err_out) {
    ClearError(err_out);
    if (value_out) *value_out = nullptr;
    if (value_len_out) *value_len_out = 0;
    if (!ValidateSlice(key, key_len) || !value_out || !value_len_out) {
        SetError(err_out, "InvalidArgument: invalid get parameters");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        std::string val;
        aether::Status s = inst->Get(MakeView(key, key_len), &val, ToReadOptions(ro));
        if (s.is_not_found()) return AETHER_NOT_FOUND;
        if (!s.ok()) return ToStatusCode(s, err_out);

        char* dup = DupString(val);
        if (!dup) {
            SetError(err_out, "IOError: out of memory allocating value buffer");
            return AETHER_INTERNAL_ERROR;
        }
        *value_out = dup;
        *value_len_out = val.size();
        return AETHER_OK;
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_get");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_get_pinned(aether_db_t* db,
                                          const char* key, size_t key_len,
                                          const aether_read_options_t* ro,
                                          aether_value_callback_t cb,
                                          void* ctx,
                                          char** err_out) {
    ClearError(err_out);
    if (!ValidateSlice(key, key_len) || !cb) {
        SetError(err_out, "InvalidArgument: invalid get_pinned parameters");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        std::string val;
        aether::Status s = inst->Get(MakeView(key, key_len), &val, ToReadOptions(ro));
        if (s.is_not_found()) return AETHER_NOT_FOUND;
        if (!s.ok()) return ToStatusCode(s, err_out);

        cb(val.empty() ? kEmptySliceSentinel : val.data(), val.size(), ctx);
        return AETHER_OK;
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_get_pinned");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_multi_get(aether_db_t* db,
                                         const char* const* keys,
                                         const size_t* key_lens,
                                         size_t count,
                                         const aether_read_options_t* ro,
                                         aether_multi_get_result_t* res_out,
                                         char** err_out) {
    ClearError(err_out);
    if (!res_out) {
        SetError(err_out, "InvalidArgument: null res_out");
        return AETHER_INVALID_ARGUMENT;
    }
    res_out->count = 0;
    res_out->codes = nullptr;
    res_out->values = nullptr;
    res_out->value_lens = nullptr;
    res_out->errors = nullptr;
    res_out->arena_ = nullptr;

    if (count > 0 && (!keys || !key_lens)) {
        SetError(err_out, "InvalidArgument: null keys/key_lens with count > 0");
        return AETHER_INVALID_ARGUMENT;
    }
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    if (count == 0) return AETHER_OK;

    try {
        std::vector<std::string_view> key_views;
        key_views.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            if (!ValidateSlice(keys[i], key_lens[i])) {
                SetError(err_out, "InvalidArgument: null key pointer with non-zero length");
                return AETHER_INVALID_ARGUMENT;
            }
            key_views.push_back(MakeView(keys[i], key_lens[i]));
        }

        std::vector<std::string> vals;
        std::vector<aether::Status> statuses;
        inst->MultiGet(key_views, &vals, &statuses, ToReadOptions(ro));

        // Pack all found values into a SINGLE contiguous arena (N mallocs -> 1 malloc!)
        size_t total_val_bytes = 0;
        bool any_error = false;
        for (size_t i = 0; i < count; ++i) {
            if (statuses[i].ok()) {
                if (vals[i].size() + 1 > std::numeric_limits<size_t>::max() - total_val_bytes) {
                    SetError(err_out, "multi_get total value bytes overflow");
                    return AETHER_INTERNAL_ERROR;
                }
                total_val_bytes += vals[i].size() + 1;
            } else if (!statuses[i].is_not_found()) {
                any_error = true;
            }
        }

        auto* codes = static_cast<aether_status_code_t*>(std::calloc(count, sizeof(aether_status_code_t)));
        auto** values = static_cast<char**>(std::calloc(count, sizeof(char*)));
        auto* value_lens = static_cast<size_t*>(std::calloc(count, sizeof(size_t)));
        char* arena = (total_val_bytes > 0) ? static_cast<char*>(std::malloc(total_val_bytes)) : nullptr;
        char** errors = any_error ? static_cast<char**>(std::calloc(count, sizeof(char*))) : nullptr;

        if (!codes || !values || !value_lens || (total_val_bytes > 0 && !arena) || (any_error && !errors)) {
            std::free(codes);
            std::free(values);
            std::free(value_lens);
            std::free(arena);
            std::free(errors);
            SetError(err_out, "out of memory allocating multi_get arrays");
            return AETHER_INTERNAL_ERROR;
        }

        res_out->count = count;
        res_out->codes = codes;
        res_out->values = values;
        res_out->value_lens = value_lens;
        res_out->errors = errors;
        res_out->arena_ = arena;

        size_t off = 0;
        for (size_t i = 0; i < count; ++i) {
            if (statuses[i].ok()) {
                codes[i] = AETHER_OK;
                char* dst = arena + off;
                if (!vals[i].empty()) {
                    std::memcpy(dst, vals[i].data(), vals[i].size());
                }
                dst[vals[i].size()] = '\0';
                values[i] = dst;
                value_lens[i] = vals[i].size();
                off += vals[i].size() + 1;
            } else {
                codes[i] = static_cast<aether_status_code_t>(static_cast<uint8_t>(statuses[i].code));
                if (errors && !statuses[i].is_not_found()) {
                    errors[i] = DupString(statuses[i].to_string());
                }
            }
        }
        return AETHER_OK;
    } catch (const std::exception& e) {
        aether_multi_get_result_free(res_out);
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        aether_multi_get_result_free(res_out);
        SetError(err_out, "unknown C++ exception in aether_db_multi_get");
        return AETHER_INTERNAL_ERROR;
    }
}

void aether_multi_get_result_free(aether_multi_get_result_t* res) {
    if (!res) return;
    std::free(res->arena_);
    std::free(res->values);
    if (res->errors) {
        for (size_t i = 0; i < res->count; ++i) std::free(res->errors[i]);
        std::free(res->errors);
    }
    std::free(res->codes);
    std::free(res->value_lens);
    res->count = 0;
    res->codes = nullptr;
    res->values = nullptr;
    res->value_lens = nullptr;
    res->errors = nullptr;
    res->arena_ = nullptr;
}

// ---------------- WriteBatch ----------------

aether_write_batch_t* aether_write_batch_create(void) {
    try {
        return new aether_write_batch_t();
    } catch (...) {
        return nullptr;
    }
}

void aether_write_batch_destroy(aether_write_batch_t* batch) {
    delete batch;
}

void aether_write_batch_clear(aether_write_batch_t* batch) {
    if (!batch) return;
    batch->batch.Clear();
    batch->error = aether::Status::OK();
}

size_t aether_write_batch_count(const aether_write_batch_t* batch) {
    return batch ? batch->batch.Count() : 0;
}

void aether_write_batch_put(aether_write_batch_t* batch,
                            const char* key, size_t key_len,
                            const char* value, size_t value_len) {
    if (!batch || !batch->error.ok()) return;
    if (!ValidateSlice(key, key_len) || !ValidateSlice(value, value_len)) {
        batch->error = aether::Status::InvalidArgument("null buffer with non-zero length in write_batch_put");
        return;
    }
    try {
        batch->batch.Put(MakeView(key, key_len), MakeView(value, value_len));
    } catch (const std::exception& e) {
        batch->error = aether::Status::IOError(std::string("write_batch_put failed: ") + e.what());
    } catch (...) {
        batch->error = aether::Status::IOError("write_batch_put failed");
    }
}

void aether_write_batch_delete(aether_write_batch_t* batch,
                               const char* key, size_t key_len) {
    if (!batch || !batch->error.ok()) return;
    if (!ValidateSlice(key, key_len)) {
        batch->error = aether::Status::InvalidArgument("null key with non-zero length in write_batch_delete");
        return;
    }
    try {
        batch->batch.Delete(MakeView(key, key_len));
    } catch (const std::exception& e) {
        batch->error = aether::Status::IOError(std::string("write_batch_delete failed: ") + e.what());
    } catch (...) {
        batch->error = aether::Status::IOError("write_batch_delete failed");
    }
}

void aether_write_batch_merge(aether_write_batch_t* batch,
                              const char* key, size_t key_len,
                              const char* delta, size_t delta_len) {
    if (!batch || !batch->error.ok()) return;
    if (!ValidateSlice(key, key_len) || !ValidateSlice(delta, delta_len)) {
        batch->error = aether::Status::InvalidArgument("null buffer with non-zero length in write_batch_merge");
        return;
    }
    try {
        batch->batch.Merge(MakeView(key, key_len), MakeView(delta, delta_len));
    } catch (const std::exception& e) {
        batch->error = aether::Status::IOError(std::string("write_batch_merge failed: ") + e.what());
    } catch (...) {
        batch->error = aether::Status::IOError("write_batch_merge failed");
    }
}

void aether_write_batch_delete_range(aether_write_batch_t* batch,
                                     const char* start_key, size_t start_len,
                                     const char* end_key, size_t end_len) {
    if (!batch || !batch->error.ok()) return;
    if (!ValidateSlice(start_key, start_len) || !ValidateSlice(end_key, end_len)) {
        batch->error = aether::Status::InvalidArgument("null buffer with non-zero length in write_batch_delete_range");
        return;
    }
    try {
        batch->batch.DeleteRange(MakeView(start_key, start_len), MakeView(end_key, end_len));
    } catch (const std::exception& e) {
        batch->error = aether::Status::IOError(std::string("write_batch_delete_range failed: ") + e.what());
    } catch (...) {
        batch->error = aether::Status::IOError("write_batch_delete_range failed");
    }
}

// ---------------- Snapshots ----------------

aether_snapshot_t* aether_db_get_snapshot(aether_db_t* db) {
    auto inst = PinOpenDb(db);
    if (!inst) return nullptr;
    const aether::Snapshot* raw = nullptr;
    try {
        raw = inst->GetSnapshot();
        auto out = std::make_unique<aether_snapshot_t>();
        out->db_pin = std::move(inst);
        out->snap = raw;
        return out.release();
    } catch (...) {
        if (raw && inst) inst->ReleaseSnapshot(raw);
        return nullptr;
    }
}

uint64_t aether_snapshot_seq(const aether_snapshot_t* snap) {
    return (snap && snap->snap) ? snap->snap->seq : 0;
}

void aether_snapshot_release(aether_snapshot_t* snap) {
    if (!snap) return;
    try {
        if (snap->db_pin && snap->snap) {
            snap->db_pin->ReleaseSnapshot(snap->snap);
        }
    } catch (...) {
    }
    delete snap;
}

// ---------------- Iterators ----------------

aether_iterator_t* aether_db_new_iterator(aether_db_t* db, const aether_read_options_t* ro) {
    auto inst = PinOpenDb(db);
    if (!inst) return nullptr;
    try {
        auto raw = inst->NewIterator(ToReadOptions(ro));
        auto out = std::make_unique<aether_iterator_t>();
        out->db_pin = std::move(inst);
        out->iter = std::move(raw);
        return out.release();
    } catch (...) {
        return nullptr;
    }
}

void aether_iterator_destroy(aether_iterator_t* iter) {
    delete iter;
}

void aether_iterator_seek_to_first(aether_iterator_t* iter) {
    if (!iter || !iter->iter) return;
    try {
        iter->iter->SeekToFirst();
    } catch (...) {
    }
}

void aether_iterator_seek(aether_iterator_t* iter, const char* target, size_t target_len) {
    if (!iter || !iter->iter || !ValidateSlice(target, target_len)) return;
    try {
        iter->iter->Seek(MakeView(target, target_len));
    } catch (...) {
    }
}

void aether_iterator_next(aether_iterator_t* iter) {
    if (!iter || !iter->iter) return;
    try {
        iter->iter->Next();
    } catch (...) {
    }
}

uint8_t aether_iterator_valid(const aether_iterator_t* iter) {
    return (iter && iter->iter && iter->iter->Valid()) ? 1 : 0;
}

const char* aether_iterator_key(const aether_iterator_t* iter, size_t* key_len_out) {
    if (!iter || !iter->iter || !iter->iter->Valid()) {
        if (key_len_out) *key_len_out = 0;
        return nullptr;
    }
    std::string_view k = iter->iter->Key();
    if (key_len_out) *key_len_out = k.size();
    return k.empty() ? kEmptySliceSentinel : k.data();
}

const char* aether_iterator_value(const aether_iterator_t* iter, size_t* value_len_out) {
    if (!iter || !iter->iter || !iter->iter->Valid()) {
        if (value_len_out) *value_len_out = 0;
        return nullptr;
    }
    std::string_view v = iter->iter->Value();
    if (value_len_out) *value_len_out = v.size();
    return v.empty() ? kEmptySliceSentinel : v.data();
}

// ---------------- Maintenance & Metrics ----------------

aether_status_code_t aether_db_flush(aether_db_t* db, uint8_t wait, char** err_out) {
    ClearError(err_out);
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(inst->Flush(wait != 0), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_flush");
        return AETHER_INTERNAL_ERROR;
    }
}

aether_status_code_t aether_db_compact_all(aether_db_t* db, char** err_out) {
    ClearError(err_out);
    aether::AetherDB* inst = BorrowOpenDb(db, err_out);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        return ToStatusCode(inst->CompactAll(), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_db_compact_all");
        return AETHER_INTERNAL_ERROR;
    }
}

size_t aether_db_evict_all_local_ssts_to_s3(aether_db_t* db) {
    aether::AetherDB* inst = BorrowOpenDb(db, nullptr);
    if (!inst) return 0;
    try {
        return inst->EvictAllLocalSstsToS3();
    } catch (...) {
        return 0;
    }
}

aether_status_code_t aether_db_get_metrics(const aether_db_t* db, aether_metrics_t* out) {
    if (!out) return AETHER_INVALID_ARGUMENT;
    aether::AetherDB* inst = BorrowOpenDb(db, nullptr);
    if (!inst) return AETHER_INVALID_ARGUMENT;
    try {
        const auto& m = inst->GetMetrics();
        out->total_puts = m.TotalPuts();
        out->total_gets = m.TotalGets();
        out->total_get_hits = m.TotalGetHits();
        out->total_cache_hits = m.TotalCacheHits();
        out->total_filter_rejects = m.TotalFilterRejects();
        out->range_deletes = m.range_deletes.load(std::memory_order_relaxed);
        out->filter_false_positives = m.filter_false_positives.load(std::memory_order_relaxed);
        out->cache_misses = m.cache_misses.load(std::memory_order_relaxed);
        out->flushes = m.flushes.load(std::memory_order_relaxed);
        out->compactions = m.compactions.load(std::memory_order_relaxed);
        out->trivial_moves = m.trivial_moves.load(std::memory_order_relaxed);
        out->rollups_folded = m.rollups_folded.load(std::memory_order_relaxed);
        out->bytes_written_sst = m.bytes_written_sst.load(std::memory_order_relaxed);
        out->s3_uploads = m.s3_uploads.load(std::memory_order_relaxed);
        out->s3_range_reads = m.s3_range_reads.load(std::memory_order_relaxed);
        out->s3_bytes_fetched = m.s3_bytes_fetched.load(std::memory_order_relaxed);
        out->local_sst_evictions = m.local_sst_evictions.load(std::memory_order_relaxed);
        out->write_stalls = m.write_stalls.load(std::memory_order_relaxed);
        out->total_sst_bytes = inst->TotalSstBytes();
        out->local_cached_sst_bytes = inst->LocalCachedSstBytes();
        out->manifest_epoch = inst->ManifestEpoch();
        return AETHER_OK;
    } catch (...) {
        return AETHER_INTERNAL_ERROR;
    }
}

uint64_t aether_db_num_files_at_level(const aether_db_t* db, uint32_t level) {
    aether::AetherDB* inst = BorrowOpenDb(db, nullptr);
    if (!inst) return 0;
    try {
        return inst->NumFilesAtLevel(level);
    } catch (...) {
        return 0;
    }
}

// ---------------- Merge Operand Helpers ----------------

void aether_encode_int64(int64_t v, char out8[8]) {
    if (!out8) return;
    std::memcpy(out8, &v, 8);
}

uint8_t aether_decode_int64(const char* buf, size_t len, int64_t* out) {
    if (!buf || !out || len != 8) return 0;
    std::memcpy(out, buf, 8);
    return 1;
}

void aether_encode_stats(const aether_stats_t* stats, char out32[32]) {
    if (!stats || !out32) return;
    aether::StatsRollupMergeOperator::Stats s{stats->count, stats->sum, stats->min_val, stats->max_val};
    static_assert(sizeof(s) == 32, "Stats struct must be 32 bytes");
    std::memcpy(out32, &s, 32);
}

uint8_t aether_decode_stats(const char* buf, size_t len, aether_stats_t* out) {
    if (!buf || !out || len != 32) return 0;
    aether::StatsRollupMergeOperator::Stats s{};
    std::memcpy(&s, buf, 32);
    out->count = s.count;
    out->sum = s.sum;
    out->min_val = s.min_val;
    out->max_val = s.max_val;
    return 1;
}

// ---------------- Local S3 Server ----------------

aether_local_s3_server_t* aether_local_s3_create(const char* storage_dir,
                                                 const char* access_key,
                                                 const char* secret_key,
                                                 const char* region,
                                                 uint8_t verify_sigv4) {
    if (!storage_dir) return nullptr;
    try {
        auto h = std::make_unique<aether_local_s3_server_t>();
        h->server = std::make_unique<aether::LocalS3Server>(
            storage_dir,
            access_key ? access_key : "aetheradmin",
            secret_key ? secret_key : "aethersecret",
            region ? region : "us-east-1",
            verify_sigv4 != 0);
        return h.release();
    } catch (...) {
        return nullptr;
    }
}

aether_status_code_t aether_local_s3_start(aether_local_s3_server_t* srv,
                                           uint16_t port,
                                           char** err_out) {
    ClearError(err_out);
    if (!srv || !srv->server) {
        SetError(err_out, "InvalidArgument: null LocalS3Server");
        return AETHER_INVALID_ARGUMENT;
    }
    try {
        return ToStatusCode(srv->server->Start(port), err_out);
    } catch (const std::exception& e) {
        SetError(err_out, e.what());
        return AETHER_INTERNAL_ERROR;
    } catch (...) {
        SetError(err_out, "unknown C++ exception in aether_local_s3_start");
        return AETHER_INTERNAL_ERROR;
    }
}

void aether_local_s3_stop(aether_local_s3_server_t* srv) {
    if (!srv || !srv->server) return;
    try {
        srv->server->Stop();
    } catch (...) {
    }
}

void aether_local_s3_destroy(aether_local_s3_server_t* srv) {
    delete srv;
}

uint16_t aether_local_s3_port(const aether_local_s3_server_t* srv) {
    return (srv && srv->server) ? srv->server->Port() : 0;
}

char* aether_local_s3_endpoint(const aether_local_s3_server_t* srv) {
    if (!srv || !srv->server) return nullptr;
    try {
        return DupString(srv->server->Endpoint());
    } catch (...) {
        return nullptr;
    }
}

uint64_t aether_local_s3_request_count(const aether_local_s3_server_t* srv) {
    return (srv && srv->server) ? srv->server->RequestCount() : 0;
}

uint64_t aether_local_s3_range_read_count(const aether_local_s3_server_t* srv) {
    return (srv && srv->server) ? srv->server->RangeReadCount() : 0;
}

uint64_t aether_local_s3_bytes_served(const aether_local_s3_server_t* srv) {
    return (srv && srv->server) ? srv->server->BytesServed() : 0;
}

uint64_t aether_local_s3_bytes_stored(const aether_local_s3_server_t* srv) {
    return (srv && srv->server) ? srv->server->BytesStored() : 0;
}

} // extern "C"
