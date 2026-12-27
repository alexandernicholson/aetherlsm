#![allow(non_camel_case_types, dead_code)]

use std::ffi::{c_char, c_int, c_void};

pub type aether_status_code_t = c_int;
pub type aether_compression_t = c_int;
pub type aether_merge_operator_kind_t = c_int;

pub const AETHER_OK: aether_status_code_t = 0;
pub const AETHER_NOT_FOUND: aether_status_code_t = 1;
pub const AETHER_CORRUPTION: aether_status_code_t = 2;
pub const AETHER_IO_ERROR: aether_status_code_t = 3;
pub const AETHER_INVALID_ARGUMENT: aether_status_code_t = 4;
pub const AETHER_ALREADY_EXISTS: aether_status_code_t = 5;
pub const AETHER_BUSY: aether_status_code_t = 6;
pub const AETHER_NETWORK_ERROR: aether_status_code_t = 7;
pub const AETHER_FENCED: aether_status_code_t = 8;
pub const AETHER_INTERNAL_ERROR: aether_status_code_t = 9;

pub const AETHER_COMPRESSION_NONE: aether_compression_t = 0;
pub const AETHER_COMPRESSION_LZ4: aether_compression_t = 1;
pub const AETHER_COMPRESSION_ZSTD: aether_compression_t = 2;

pub const AETHER_MERGE_NONE: aether_merge_operator_kind_t = 0;
pub const AETHER_MERGE_INT64_ADD: aether_merge_operator_kind_t = 1;
pub const AETHER_MERGE_STATS_ROLLUP: aether_merge_operator_kind_t = 2;
pub const AETHER_MERGE_STRING_APPEND: aether_merge_operator_kind_t = 3;

#[repr(C)]
pub struct aether_options_t {
    _private: [u8; 0],
}
#[repr(C)]
pub struct aether_db_t {
    _private: [u8; 0],
}
#[repr(C)]
pub struct aether_write_batch_t {
    _private: [u8; 0],
}
#[repr(C)]
pub struct aether_snapshot_t {
    _private: [u8; 0],
}
#[repr(C)]
pub struct aether_iterator_t {
    _private: [u8; 0],
}
#[repr(C)]
pub struct aether_local_s3_server_t {
    _private: [u8; 0],
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct aether_write_options_t {
    pub sync: u8,
    pub disable_wal: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct aether_read_options_t {
    pub snapshot_seq: u64,
    pub verify_checksums: u8,
    pub fill_cache: u8,
    pub bypass_s3_prefetch: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct aether_metrics_t {
    pub total_puts: u64,
    pub total_gets: u64,
    pub total_get_hits: u64,
    pub total_cache_hits: u64,
    pub total_filter_rejects: u64,
    pub range_deletes: u64,
    pub filter_false_positives: u64,
    pub cache_misses: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub trivial_moves: u64,
    pub rollups_folded: u64,
    pub bytes_written_sst: u64,
    pub s3_uploads: u64,
    pub s3_range_reads: u64,
    pub s3_bytes_fetched: u64,
    pub local_sst_evictions: u64,
    pub write_stalls: u64,
    pub total_sst_bytes: u64,
    pub local_cached_sst_bytes: u64,
    pub manifest_epoch: u64,
}

#[repr(C)]
pub struct aether_multi_get_result_t {
    pub count: usize,
    pub codes: *mut aether_status_code_t,
    pub values: *mut *mut c_char,
    pub value_lens: *mut usize,
    pub errors: *mut *mut c_char,
    pub arena_: *mut c_char,
}

impl Default for aether_multi_get_result_t {
    fn default() -> Self {
        Self {
            count: 0,
            codes: std::ptr::null_mut(),
            values: std::ptr::null_mut(),
            value_lens: std::ptr::null_mut(),
            errors: std::ptr::null_mut(),
            arena_: std::ptr::null_mut(),
        }
    }
}

pub type aether_value_callback_t =
    extern "C" fn(value: *const c_char, value_len: usize, ctx: *mut c_void);

extern "C" {
    pub fn aether_version_string() -> *const c_char;
    pub fn aether_free(ptr: *mut c_void);

    // Options
    pub fn aether_options_create() -> *mut aether_options_t;
    pub fn aether_options_destroy(opts: *mut aether_options_t);
    pub fn aether_options_set_memtable_size_bytes(opts: *mut aether_options_t, bytes: usize);
    pub fn aether_options_set_max_immutable_memtables(opts: *mut aether_options_t, count: usize);
    pub fn aether_options_set_block_size_bytes(opts: *mut aether_options_t, bytes: usize);
    pub fn aether_options_set_target_file_size_base(opts: *mut aether_options_t, bytes: usize);
    pub fn aether_options_set_l1_max_bytes(opts: *mut aether_options_t, bytes: usize);
    pub fn aether_options_set_level_size_multiplier(opts: *mut aether_options_t, mult: u32);
    pub fn aether_options_set_max_levels(opts: *mut aether_options_t, max_levels: u32);
    pub fn aether_options_set_l0_triggers(
        opts: *mut aether_options_t,
        compaction_trigger: u32,
        slowdown_trigger: u32,
        stop_trigger: u32,
    );
    pub fn aether_options_set_bloom_bits_per_key(
        opts: *mut aether_options_t,
        l0_bits: u32,
        l1_bits: u32,
    );
    pub fn aether_options_set_ribbon(
        opts: *mut aether_options_t,
        use_ribbon_l2_plus: u8,
        fp_bits: u32,
    );
    pub fn aether_options_set_block_cache_bytes(opts: *mut aether_options_t, bytes: usize);
    pub fn aether_options_set_compression(
        opts: *mut aether_options_t,
        l0: aether_compression_t,
        l1: aether_compression_t,
        deep: aether_compression_t,
    );
    pub fn aether_options_set_wal(
        opts: *mut aether_options_t,
        enable_wal: u8,
        buffered_wal: u8,
        sync_wal: u8,
    );
    pub fn aether_options_set_io(
        opts: *mut aether_options_t,
        use_mmap_reads: u8,
        use_io_uring: u8,
        verify_checksums: u8,
    );
    pub fn aether_options_set_background_threads(
        opts: *mut aether_options_t,
        flush_threads: u32,
        compaction_threads: u32,
        enable_background_compaction: u8,
    );
    pub fn aether_options_set_merge_operator(
        opts: *mut aether_options_t,
        kind: aether_merge_operator_kind_t,
        string_append_delim: c_char,
    );
    pub fn aether_options_set_time_bucket_rollup(
        opts: *mut aether_options_t,
        min_level: u32,
        bucket_size: u64,
        sep: c_char,
    );
    pub fn aether_options_clear_rollup_policy(opts: *mut aether_options_t);
    pub fn aether_options_set_s3(
        opts: *mut aether_options_t,
        enabled: u8,
        endpoint: *const c_char,
        bucket: *const c_char,
        prefix: *const c_char,
        region: *const c_char,
        access_key: *const c_char,
        secret_key: *const c_char,
        local_cache_budget_bytes: u64,
        sync_upload: u8,
        range_prefetch_blocks: u32,
    );

    // DB lifecycle
    pub fn aether_db_open(
        db_dir: *const c_char,
        opts: *const aether_options_t,
        db_out: *mut *mut aether_db_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_close(db: *mut aether_db_t, err_out: *mut *mut c_char) -> aether_status_code_t;
    pub fn aether_db_destroy(db: *mut aether_db_t);

    // Writes
    pub fn aether_db_put(
        db: *mut aether_db_t,
        key: *const c_char,
        key_len: usize,
        value: *const c_char,
        value_len: usize,
        wo: *const aether_write_options_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_delete(
        db: *mut aether_db_t,
        key: *const c_char,
        key_len: usize,
        wo: *const aether_write_options_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_merge(
        db: *mut aether_db_t,
        key: *const c_char,
        key_len: usize,
        delta: *const c_char,
        delta_len: usize,
        wo: *const aether_write_options_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_delete_range(
        db: *mut aether_db_t,
        start_key: *const c_char,
        start_len: usize,
        end_key: *const c_char,
        end_len: usize,
        wo: *const aether_write_options_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_write(
        db: *mut aether_db_t,
        batch: *const aether_write_batch_t,
        wo: *const aether_write_options_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;

    // Reads
    pub fn aether_db_get(
        db: *mut aether_db_t,
        key: *const c_char,
        key_len: usize,
        ro: *const aether_read_options_t,
        value_out: *mut *mut c_char,
        value_len_out: *mut usize,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_get_pinned(
        db: *mut aether_db_t,
        key: *const c_char,
        key_len: usize,
        ro: *const aether_read_options_t,
        cb: aether_value_callback_t,
        ctx: *mut c_void,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_multi_get(
        db: *mut aether_db_t,
        keys: *const *const c_char,
        key_lens: *const usize,
        count: usize,
        ro: *const aether_read_options_t,
        res_out: *mut aether_multi_get_result_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_multi_get_result_free(res: *mut aether_multi_get_result_t);

    // WriteBatch
    pub fn aether_write_batch_create() -> *mut aether_write_batch_t;
    pub fn aether_write_batch_destroy(batch: *mut aether_write_batch_t);
    pub fn aether_write_batch_clear(batch: *mut aether_write_batch_t);
    pub fn aether_write_batch_count(batch: *const aether_write_batch_t) -> usize;
    pub fn aether_write_batch_put(
        batch: *mut aether_write_batch_t,
        key: *const c_char,
        key_len: usize,
        value: *const c_char,
        value_len: usize,
    );
    pub fn aether_write_batch_delete(
        batch: *mut aether_write_batch_t,
        key: *const c_char,
        key_len: usize,
    );
    pub fn aether_write_batch_merge(
        batch: *mut aether_write_batch_t,
        key: *const c_char,
        key_len: usize,
        delta: *const c_char,
        delta_len: usize,
    );
    pub fn aether_write_batch_delete_range(
        batch: *mut aether_write_batch_t,
        start_key: *const c_char,
        start_len: usize,
        end_key: *const c_char,
        end_len: usize,
    );

    // Snapshots
    pub fn aether_db_get_snapshot(db: *mut aether_db_t) -> *mut aether_snapshot_t;
    pub fn aether_snapshot_seq(snap: *const aether_snapshot_t) -> u64;
    pub fn aether_snapshot_release(snap: *mut aether_snapshot_t);

    // Iterators
    pub fn aether_db_new_iterator(
        db: *mut aether_db_t,
        ro: *const aether_read_options_t,
    ) -> *mut aether_iterator_t;
    pub fn aether_iterator_destroy(iter: *mut aether_iterator_t);
    pub fn aether_iterator_seek_to_first(iter: *mut aether_iterator_t);
    pub fn aether_iterator_seek(
        iter: *mut aether_iterator_t,
        target: *const c_char,
        target_len: usize,
    );
    pub fn aether_iterator_next(iter: *mut aether_iterator_t);
    pub fn aether_iterator_valid(iter: *const aether_iterator_t) -> u8;
    pub fn aether_iterator_key(iter: *const aether_iterator_t, key_len_out: *mut usize) -> *const c_char;
    pub fn aether_iterator_value(
        iter: *const aether_iterator_t,
        value_len_out: *mut usize,
    ) -> *const c_char;

    // Maintenance & Metrics
    pub fn aether_db_flush(
        db: *mut aether_db_t,
        wait: u8,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_compact_all(
        db: *mut aether_db_t,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_db_evict_all_local_ssts_to_s3(db: *mut aether_db_t) -> usize;
    pub fn aether_db_get_metrics(
        db: *const aether_db_t,
        out: *mut aether_metrics_t,
    ) -> aether_status_code_t;
    pub fn aether_db_num_files_at_level(db: *const aether_db_t, level: u32) -> u64;

    // LocalS3Server
    pub fn aether_local_s3_create(
        storage_dir: *const c_char,
        access_key: *const c_char,
        secret_key: *const c_char,
        region: *const c_char,
        verify_sigv4: u8,
    ) -> *mut aether_local_s3_server_t;
    pub fn aether_local_s3_start(
        srv: *mut aether_local_s3_server_t,
        port: u16,
        err_out: *mut *mut c_char,
    ) -> aether_status_code_t;
    pub fn aether_local_s3_stop(srv: *mut aether_local_s3_server_t);
    pub fn aether_local_s3_destroy(srv: *mut aether_local_s3_server_t);
    pub fn aether_local_s3_port(srv: *const aether_local_s3_server_t) -> u16;
    pub fn aether_local_s3_endpoint(srv: *const aether_local_s3_server_t) -> *mut c_char;
    pub fn aether_local_s3_request_count(srv: *const aether_local_s3_server_t) -> u64;
    pub fn aether_local_s3_range_read_count(srv: *const aether_local_s3_server_t) -> u64;
    pub fn aether_local_s3_bytes_served(srv: *const aether_local_s3_server_t) -> u64;
    pub fn aether_local_s3_bytes_stored(srv: *const aether_local_s3_server_t) -> u64;
}
