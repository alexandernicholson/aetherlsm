#pragma once

#include <stddef.h>
#include <stdint.h>

#if defined(__GNUC__) || defined(__clang__)
#define AETHER_C_API __attribute__((visibility("default")))
#else
#define AETHER_C_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

#define AETHER_VERSION_STRING "5.1.0"

// Status codes matching aether::Status::Code (plus AETHER_INTERNAL_ERROR for FFI exception safety).
typedef enum aether_status_code_t {
    AETHER_OK = 0,
    AETHER_NOT_FOUND = 1,
    AETHER_CORRUPTION = 2,
    AETHER_IO_ERROR = 3,
    AETHER_INVALID_ARGUMENT = 4,
    AETHER_ALREADY_EXISTS = 5,
    AETHER_BUSY = 6,
    AETHER_NETWORK_ERROR = 7,
    AETHER_FENCED = 8,
    AETHER_INTERNAL_ERROR = 9
} aether_status_code_t;

typedef enum aether_compression_t {
    AETHER_COMPRESSION_NONE = 0,
    AETHER_COMPRESSION_LZ4 = 1,
    AETHER_COMPRESSION_ZSTD = 2
} aether_compression_t;

typedef enum aether_merge_operator_kind_t {
    AETHER_MERGE_NONE = 0,
    AETHER_MERGE_INT64_ADD = 1,
    AETHER_MERGE_STATS_ROLLUP = 2,
    AETHER_MERGE_STRING_APPEND = 3
} aether_merge_operator_kind_t;

// Opaque handles
typedef struct aether_options_t aether_options_t;
typedef struct aether_db_t aether_db_t;
typedef struct aether_write_batch_t aether_write_batch_t;
typedef struct aether_snapshot_t aether_snapshot_t;
typedef struct aether_iterator_t aether_iterator_t;
typedef struct aether_local_s3_server_t aether_local_s3_server_t;

// POD per-operation options
typedef struct aether_write_options_t {
    uint8_t sync;
    uint8_t disable_wal;
} aether_write_options_t;

typedef struct aether_read_options_t {
    uint64_t snapshot_seq;
    uint8_t verify_checksums;
    uint8_t fill_cache;
    uint8_t bypass_s3_prefetch;
} aether_read_options_t;

// Binary layout matching aether::StatsRollupMergeOperator::Stats (32 bytes, little-endian)
typedef struct aether_stats_t {
    int64_t count;
    int64_t sum;
    int64_t min_val;
    int64_t max_val;
} aether_stats_t;

// Snapshot of live engine metrics and DB statistics
typedef struct aether_metrics_t {
    uint64_t total_puts;
    uint64_t total_gets;
    uint64_t total_get_hits;
    uint64_t total_cache_hits;
    uint64_t total_filter_rejects;
    uint64_t range_deletes;
    uint64_t filter_false_positives;
    uint64_t cache_misses;
    uint64_t flushes;
    uint64_t compactions;
    uint64_t trivial_moves;
    uint64_t rollups_folded;
    uint64_t bytes_written_sst;
    uint64_t s3_uploads;
    uint64_t s3_range_reads;
    uint64_t s3_bytes_fetched;
    uint64_t local_sst_evictions;
    uint64_t write_stalls;
    uint64_t total_sst_bytes;
    uint64_t local_cached_sst_bytes;
    uint64_t manifest_epoch;
} aether_metrics_t;

// Batched MultiGet result owned by caller and released via aether_multi_get_result_free().
// Note: `errors` may be NULL if no key encountered a non-NotFound error; `values[i]` slices into
// a single internal arena buffer (do NOT free individual `values[i]` pointers directly).
typedef struct aether_multi_get_result_t {
    size_t count;
    aether_status_code_t* codes;
    char** values;
    size_t* value_lens;
    char** errors;
    char* arena_;
} aether_multi_get_result_t;

// Callback invoked synchronously inside aether_db_get_pinned() with borrowed value slice.
typedef void (*aether_value_callback_t)(const char* value, size_t value_len, void* ctx);

// ---------------- Version & Memory ----------------

AETHER_C_API const char* aether_version_string(void);
AETHER_C_API void aether_free(void* ptr);
AETHER_C_API aether_write_options_t aether_write_options_default(void);
AETHER_C_API aether_read_options_t aether_read_options_default(void);

// ---------------- Options ----------------

AETHER_C_API aether_options_t* aether_options_create(void);
AETHER_C_API void aether_options_destroy(aether_options_t* opts);

AETHER_C_API void aether_options_set_memtable_size_bytes(aether_options_t* opts, size_t bytes);
AETHER_C_API void aether_options_set_max_immutable_memtables(aether_options_t* opts, size_t count);
AETHER_C_API void aether_options_set_block_size_bytes(aether_options_t* opts, size_t bytes);
AETHER_C_API void aether_options_set_target_file_size_base(aether_options_t* opts, size_t bytes);
AETHER_C_API void aether_options_set_l1_max_bytes(aether_options_t* opts, size_t bytes);
AETHER_C_API void aether_options_set_level_size_multiplier(aether_options_t* opts, uint32_t mult);
AETHER_C_API void aether_options_set_max_levels(aether_options_t* opts, uint32_t max_levels);
AETHER_C_API void aether_options_set_l0_triggers(aether_options_t* opts,
                                                 uint32_t compaction_trigger,
                                                 uint32_t slowdown_trigger,
                                                 uint32_t stop_trigger);
AETHER_C_API void aether_options_set_bloom_bits_per_key(aether_options_t* opts,
                                                        uint32_t l0_bits,
                                                        uint32_t l1_bits);
AETHER_C_API void aether_options_set_ribbon(aether_options_t* opts, uint8_t use_ribbon_l2_plus, uint32_t fp_bits);
AETHER_C_API void aether_options_set_block_cache_bytes(aether_options_t* opts, size_t bytes);
AETHER_C_API void aether_options_set_compression(aether_options_t* opts,
                                                 aether_compression_t l0,
                                                 aether_compression_t l1,
                                                 aether_compression_t deep);
AETHER_C_API void aether_options_set_wal(aether_options_t* opts,
                                         uint8_t enable_wal,
                                         uint8_t buffered_wal,
                                         uint8_t sync_wal);
AETHER_C_API void aether_options_set_io(aether_options_t* opts,
                                        uint8_t use_mmap_reads,
                                        uint8_t use_io_uring,
                                        uint8_t verify_checksums);
AETHER_C_API void aether_options_set_background_threads(aether_options_t* opts,
                                                        uint32_t flush_threads,
                                                        uint32_t compaction_threads,
                                                        uint8_t enable_background_compaction);

// Built-in merge operators & compaction rollup policies
AETHER_C_API void aether_options_set_merge_operator(aether_options_t* opts,
                                                    aether_merge_operator_kind_t kind,
                                                    char string_append_delim);
AETHER_C_API void aether_options_set_time_bucket_rollup(aether_options_t* opts,
                                                        uint32_t min_level,
                                                        uint64_t bucket_size,
                                                        char sep);
AETHER_C_API void aether_options_clear_rollup_policy(aether_options_t* opts);

// S3 infinite storage configuration
AETHER_C_API void aether_options_set_s3(aether_options_t* opts,
                                        uint8_t enabled,
                                        const char* endpoint,
                                        const char* bucket,
                                        const char* prefix,
                                        const char* region,
                                        const char* access_key,
                                        const char* secret_key,
                                        uint64_t local_cache_budget_bytes,
                                        uint8_t sync_upload,
                                        uint32_t range_prefetch_blocks);

// ---------------- Database Lifecycle ----------------

AETHER_C_API aether_status_code_t aether_db_open(const char* db_dir,
                                                 const aether_options_t* opts,
                                                 aether_db_t** db_out,
                                                 char** err_out);
AETHER_C_API aether_status_code_t aether_db_close(aether_db_t* db, char** err_out);
// Caller must ensure no concurrent calls remain active on `db` before invoking aether_db_destroy().
AETHER_C_API void aether_db_destroy(aether_db_t* db);

// ---------------- Point & Batch Writes ----------------

AETHER_C_API aether_status_code_t aether_db_put(aether_db_t* db,
                                                const char* key, size_t key_len,
                                                const char* value, size_t value_len,
                                                const aether_write_options_t* wo,
                                                char** err_out);
AETHER_C_API aether_status_code_t aether_db_delete(aether_db_t* db,
                                                   const char* key, size_t key_len,
                                                   const aether_write_options_t* wo,
                                                   char** err_out);
AETHER_C_API aether_status_code_t aether_db_merge(aether_db_t* db,
                                                  const char* key, size_t key_len,
                                                  const char* delta, size_t delta_len,
                                                  const aether_write_options_t* wo,
                                                  char** err_out);
AETHER_C_API aether_status_code_t aether_db_delete_range(aether_db_t* db,
                                                         const char* start_key, size_t start_len,
                                                         const char* end_key, size_t end_len,
                                                         const aether_write_options_t* wo,
                                                         char** err_out);
AETHER_C_API aether_status_code_t aether_db_write(aether_db_t* db,
                                                  const aether_write_batch_t* batch,
                                                  const aether_write_options_t* wo,
                                                  char** err_out);

// ---------------- Point & Batch Reads ----------------

// On AETHER_OK, *value_out is a malloc'd buffer (exact size *value_len_out) released via aether_free().
// On AETHER_NOT_FOUND, *value_out is NULL and *err_out is NULL (zero heap allocations).
AETHER_C_API aether_status_code_t aether_db_get(aether_db_t* db,
                                                const char* key, size_t key_len,
                                                const aether_read_options_t* ro,
                                                char** value_out, size_t* value_len_out,
                                                char** err_out);

// Zero-DupString point lookup: invokes `cb(val, val_len, ctx)` synchronously on AETHER_OK.
// Avoids malloc/aether_free on the FFI boundary for callers copying into reusable buffers.
AETHER_C_API aether_status_code_t aether_db_get_pinned(aether_db_t* db,
                                                       const char* key, size_t key_len,
                                                       const aether_read_options_t* ro,
                                                       aether_value_callback_t cb,
                                                       void* ctx,
                                                       char** err_out);

AETHER_C_API aether_status_code_t aether_db_multi_get(aether_db_t* db,
                                                      const char* const* keys,
                                                      const size_t* key_lens,
                                                      size_t count,
                                                      const aether_read_options_t* ro,
                                                      aether_multi_get_result_t* res_out,
                                                      char** err_out);
AETHER_C_API void aether_multi_get_result_free(aether_multi_get_result_t* res);

// ---------------- WriteBatch ----------------

AETHER_C_API aether_write_batch_t* aether_write_batch_create(void);
AETHER_C_API void aether_write_batch_destroy(aether_write_batch_t* batch);
AETHER_C_API void aether_write_batch_clear(aether_write_batch_t* batch);
AETHER_C_API size_t aether_write_batch_count(const aether_write_batch_t* batch);
AETHER_C_API void aether_write_batch_put(aether_write_batch_t* batch,
                                         const char* key, size_t key_len,
                                         const char* value, size_t value_len);
AETHER_C_API void aether_write_batch_delete(aether_write_batch_t* batch,
                                            const char* key, size_t key_len);
AETHER_C_API void aether_write_batch_merge(aether_write_batch_t* batch,
                                           const char* key, size_t key_len,
                                           const char* delta, size_t delta_len);
AETHER_C_API void aether_write_batch_delete_range(aether_write_batch_t* batch,
                                                  const char* start_key, size_t start_len,
                                                  const char* end_key, size_t end_len);

// ---------------- Snapshots ----------------

// Snapshot pins the underlying AetherDB via shared_ptr, making GC finalization order safe.
AETHER_C_API aether_snapshot_t* aether_db_get_snapshot(aether_db_t* db);
AETHER_C_API uint64_t aether_snapshot_seq(const aether_snapshot_t* snap);
AETHER_C_API void aether_snapshot_release(aether_snapshot_t* snap);

// ---------------- Iterators ----------------

// Iterator pins the underlying AetherDB via shared_ptr, making GC finalization order safe.
AETHER_C_API aether_iterator_t* aether_db_new_iterator(aether_db_t* db, const aether_read_options_t* ro);
AETHER_C_API void aether_iterator_destroy(aether_iterator_t* iter);
AETHER_C_API void aether_iterator_seek_to_first(aether_iterator_t* iter);
AETHER_C_API void aether_iterator_seek(aether_iterator_t* iter, const char* target, size_t target_len);
AETHER_C_API void aether_iterator_next(aether_iterator_t* iter);
AETHER_C_API uint8_t aether_iterator_valid(const aether_iterator_t* iter);
// Borrowed zero-copy pointers valid until next Seek/SeekToFirst/Next or destroy.
// Returns NULL iff !valid(); returns non-NULL "" with *len_out == 0 for valid empty keys/values.
AETHER_C_API const char* aether_iterator_key(const aether_iterator_t* iter, size_t* key_len_out);
AETHER_C_API const char* aether_iterator_value(const aether_iterator_t* iter, size_t* value_len_out);

// ---------------- Maintenance & Metrics ----------------

AETHER_C_API aether_status_code_t aether_db_flush(aether_db_t* db, uint8_t wait, char** err_out);
AETHER_C_API aether_status_code_t aether_db_compact_all(aether_db_t* db, char** err_out);
AETHER_C_API size_t aether_db_evict_all_local_ssts_to_s3(aether_db_t* db);
AETHER_C_API aether_status_code_t aether_db_get_metrics(const aether_db_t* db, aether_metrics_t* out);
AETHER_C_API uint64_t aether_db_num_files_at_level(const aether_db_t* db, uint32_t level);

// ---------------- Merge Operand Encode/Decode Helpers ----------------

AETHER_C_API void aether_encode_int64(int64_t v, char out8[8]);
AETHER_C_API uint8_t aether_decode_int64(const char* buf, size_t len, int64_t* out);
AETHER_C_API void aether_encode_stats(const aether_stats_t* stats, char out32[32]);
AETHER_C_API uint8_t aether_decode_stats(const char* buf, size_t len, aether_stats_t* out);

// ---------------- Embedded Local S3 Server (for dev/test/examples) ----------------

AETHER_C_API aether_local_s3_server_t* aether_local_s3_create(const char* storage_dir,
                                                              const char* access_key,
                                                              const char* secret_key,
                                                              const char* region,
                                                              uint8_t verify_sigv4);
AETHER_C_API aether_status_code_t aether_local_s3_start(aether_local_s3_server_t* srv,
                                                        uint16_t port,
                                                        char** err_out);
AETHER_C_API void aether_local_s3_stop(aether_local_s3_server_t* srv);
AETHER_C_API void aether_local_s3_destroy(aether_local_s3_server_t* srv);
AETHER_C_API uint16_t aether_local_s3_port(const aether_local_s3_server_t* srv);
// Returns malloc'd NUL-terminated URL string; caller MUST release via aether_free().
AETHER_C_API char* aether_local_s3_endpoint(const aether_local_s3_server_t* srv);
AETHER_C_API uint64_t aether_local_s3_request_count(const aether_local_s3_server_t* srv);
AETHER_C_API uint64_t aether_local_s3_range_read_count(const aether_local_s3_server_t* srv);
AETHER_C_API uint64_t aether_local_s3_bytes_served(const aether_local_s3_server_t* srv);
AETHER_C_API uint64_t aether_local_s3_bytes_stored(const aether_local_s3_server_t* srv);

#ifdef __cplusplus
} // extern "C"
#endif
