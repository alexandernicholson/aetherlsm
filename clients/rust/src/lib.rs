//! Safe, zero-dependency Rust client for **AetherLSM**.
//!
//! - [`AetherDB`] is `Send + Sync` and safe to share across threads via `Arc<AetherDB>`.
//! - [`Snapshot`] and [`DbIterator`] borrow `&AetherDB` with compile-time lifetime safety.
//! - [`DbIterator::key`] / [`DbIterator::value`] expose zero-copy borrowed byte slices, and
//!   [`DbIterator::entries`] / [`DbIterator::prefix_entries`] implement `std::iter::Iterator`.
//! - [`AetherDB::get_into`] uses `aether_db_get_pinned` to copy directly into a reusable `Vec<u8>`
//!   without intermediate `malloc`/`aether_free`.

mod ffi;

use std::ffi::{c_char, c_void, CStr, CString};
use std::fmt;
use std::marker::PhantomData;
use std::path::Path;
use std::ptr;
use std::slice;
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatusCode {
    Ok,
    NotFound,
    Corruption,
    IoError,
    InvalidArgument,
    AlreadyExists,
    Busy,
    NetworkError,
    Fenced,
    InternalError,
}

impl From<ffi::aether_status_code_t> for StatusCode {
    fn from(code: ffi::aether_status_code_t) -> Self {
        match code {
            ffi::AETHER_OK => StatusCode::Ok,
            ffi::AETHER_NOT_FOUND => StatusCode::NotFound,
            ffi::AETHER_CORRUPTION => StatusCode::Corruption,
            ffi::AETHER_IO_ERROR => StatusCode::IoError,
            ffi::AETHER_INVALID_ARGUMENT => StatusCode::InvalidArgument,
            ffi::AETHER_ALREADY_EXISTS => StatusCode::AlreadyExists,
            ffi::AETHER_BUSY => StatusCode::Busy,
            ffi::AETHER_NETWORK_ERROR => StatusCode::NetworkError,
            ffi::AETHER_FENCED => StatusCode::Fenced,
            _ => StatusCode::InternalError,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AetherError {
    pub code: StatusCode,
    pub message: String,
}

impl fmt::Display for AetherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            write!(f, "AetherLSM error ({:?})", self.code)
        } else {
            write!(f, "{}", self.message)
        }
    }
}

impl std::error::Error for AetherError {}

pub type Result<T> = std::result::Result<T, AetherError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    Lz4,
    Zstd,
}

impl Compression {
    fn to_c(self) -> ffi::aether_compression_t {
        match self {
            Compression::None => ffi::AETHER_COMPRESSION_NONE,
            Compression::Lz4 => ffi::AETHER_COMPRESSION_LZ4,
            Compression::Zstd => ffi::AETHER_COMPRESSION_ZSTD,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeOperatorKind {
    None,
    Int64Add,
    StatsRollup,
    StringAppend(u8),
}

#[derive(Clone, Debug)]
pub struct S3Config {
    pub enabled: bool,
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub local_cache_budget_bytes: u64,
    pub sync_upload: bool,
    pub range_prefetch_blocks: u32,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "aether-lsm".into(),
            prefix: "db/".into(),
            region: "us-east-1".into(),
            access_key: "aetheradmin".into(),
            secret_key: "aethersecret".into(),
            local_cache_budget_bytes: 0,
            sync_upload: true,
            range_prefetch_blocks: 4,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TimeBucketRollup {
    pub min_level: u32,
    pub bucket_size: u64,
    pub sep: u8,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub memtable_size_bytes: usize,
    pub max_immutable_memtables: usize,
    pub block_size_bytes: usize,
    pub target_file_size_base: usize,
    pub l1_max_bytes: usize,
    pub level_size_multiplier: u32,
    pub max_levels: u32,
    pub l0_compaction_trigger: u32,
    pub l0_slowdown_trigger: u32,
    pub l0_stop_trigger: u32,
    pub bloom_bits_per_key_l0: u32,
    pub bloom_bits_per_key_l1: u32,
    pub use_ribbon_l2_plus: bool,
    pub ribbon_fp_bits: u32,
    pub block_cache_bytes: usize,
    pub l0_compression: Compression,
    pub l1_compression: Compression,
    pub deep_compression: Compression,
    pub enable_wal: bool,
    pub buffered_wal: bool,
    pub sync_wal: bool,
    pub use_mmap_reads: bool,
    pub use_io_uring: bool,
    pub verify_checksums: bool,
    pub max_flush_threads: u32,
    pub max_compaction_threads: u32,
    pub enable_background_compaction: bool,
    pub merge_operator: MergeOperatorKind,
    pub time_bucket_rollup: Option<TimeBucketRollup>,
    pub s3: S3Config,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memtable_size_bytes: 64 * 1024 * 1024,
            max_immutable_memtables: 4,
            block_size_bytes: 4096,
            target_file_size_base: 64 * 1024 * 1024,
            l1_max_bytes: 256 * 1024 * 1024,
            level_size_multiplier: 10,
            max_levels: 7,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 16,
            l0_stop_trigger: 32,
            bloom_bits_per_key_l0: 14,
            bloom_bits_per_key_l1: 10,
            use_ribbon_l2_plus: true,
            ribbon_fp_bits: 8,
            block_cache_bytes: 128 * 1024 * 1024,
            l0_compression: Compression::None,
            l1_compression: Compression::Lz4,
            deep_compression: Compression::Zstd,
            enable_wal: true,
            buffered_wal: false,
            sync_wal: false,
            use_mmap_reads: true,
            use_io_uring: true,
            verify_checksums: true,
            max_flush_threads: 1,
            max_compaction_threads: 2,
            enable_background_compaction: true,
            merge_operator: MergeOperatorKind::None,
            time_bucket_rollup: None,
            s3: S3Config::default(),
        }
    }
}

struct OwnedCOptions(*mut ffi::aether_options_t);

impl Drop for OwnedCOptions {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { ffi::aether_options_destroy(self.0) };
        }
    }
}

struct MallocGuard(*mut c_void);

impl Drop for MallocGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { ffi::aether_free(self.0) };
        }
    }
}

fn make_cstring(s: &str, field: &str) -> Result<CString> {
    CString::new(s).map_err(|_| AetherError {
        code: StatusCode::InvalidArgument,
        message: format!("{} contains interior NUL byte", field),
    })
}

impl Options {
    fn to_c(&self) -> Result<OwnedCOptions> {
        let ptr = unsafe { ffi::aether_options_create() };
        if ptr.is_null() {
            return Err(AetherError {
                code: StatusCode::InternalError,
                message: "failed to allocate aether_options_t".into(),
            });
        }
        let guard = OwnedCOptions(ptr);

        let ep = make_cstring(&self.s3.endpoint, "s3.endpoint")?;
        let bucket = make_cstring(&self.s3.bucket, "s3.bucket")?;
        let prefix = make_cstring(&self.s3.prefix, "s3.prefix")?;
        let region = make_cstring(&self.s3.region, "s3.region")?;
        let ak = make_cstring(&self.s3.access_key, "s3.access_key")?;
        let sk = make_cstring(&self.s3.secret_key, "s3.secret_key")?;

        unsafe {
            ffi::aether_options_set_memtable_size_bytes(ptr, self.memtable_size_bytes);
            ffi::aether_options_set_max_immutable_memtables(ptr, self.max_immutable_memtables);
            ffi::aether_options_set_block_size_bytes(ptr, self.block_size_bytes);
            ffi::aether_options_set_target_file_size_base(ptr, self.target_file_size_base);
            ffi::aether_options_set_l1_max_bytes(ptr, self.l1_max_bytes);
            ffi::aether_options_set_level_size_multiplier(ptr, self.level_size_multiplier);
            ffi::aether_options_set_max_levels(ptr, self.max_levels);
            ffi::aether_options_set_l0_triggers(
                ptr,
                self.l0_compaction_trigger,
                self.l0_slowdown_trigger,
                self.l0_stop_trigger,
            );
            ffi::aether_options_set_bloom_bits_per_key(
                ptr,
                self.bloom_bits_per_key_l0,
                self.bloom_bits_per_key_l1,
            );
            ffi::aether_options_set_ribbon(ptr, u8::from(self.use_ribbon_l2_plus), self.ribbon_fp_bits);
            ffi::aether_options_set_block_cache_bytes(ptr, self.block_cache_bytes);
            ffi::aether_options_set_compression(
                ptr,
                self.l0_compression.to_c(),
                self.l1_compression.to_c(),
                self.deep_compression.to_c(),
            );
            ffi::aether_options_set_wal(
                ptr,
                u8::from(self.enable_wal),
                u8::from(self.buffered_wal),
                u8::from(self.sync_wal),
            );
            ffi::aether_options_set_io(
                ptr,
                u8::from(self.use_mmap_reads),
                u8::from(self.use_io_uring),
                u8::from(self.verify_checksums),
            );
            ffi::aether_options_set_background_threads(
                ptr,
                self.max_flush_threads,
                self.max_compaction_threads,
                u8::from(self.enable_background_compaction),
            );
            match self.merge_operator {
                MergeOperatorKind::None => {
                    ffi::aether_options_set_merge_operator(ptr, ffi::AETHER_MERGE_NONE, b',' as c_char);
                }
                MergeOperatorKind::Int64Add => {
                    ffi::aether_options_set_merge_operator(ptr, ffi::AETHER_MERGE_INT64_ADD, b',' as c_char);
                }
                MergeOperatorKind::StatsRollup => {
                    ffi::aether_options_set_merge_operator(ptr, ffi::AETHER_MERGE_STATS_ROLLUP, b',' as c_char);
                }
                MergeOperatorKind::StringAppend(delim) => {
                    ffi::aether_options_set_merge_operator(
                        ptr,
                        ffi::AETHER_MERGE_STRING_APPEND,
                        delim as c_char,
                    );
                }
            }
            if let Some(r) = self.time_bucket_rollup {
                ffi::aether_options_set_time_bucket_rollup(ptr, r.min_level, r.bucket_size, r.sep as c_char);
            } else {
                ffi::aether_options_clear_rollup_policy(ptr);
            }
            ffi::aether_options_set_s3(
                ptr,
                u8::from(self.s3.enabled),
                ep.as_ptr(),
                bucket.as_ptr(),
                prefix.as_ptr(),
                region.as_ptr(),
                ak.as_ptr(),
                sk.as_ptr(),
                self.s3.local_cache_budget_bytes,
                u8::from(self.s3.sync_upload),
                self.s3.range_prefetch_blocks,
            );
        }
        Ok(guard)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WriteOptions {
    pub sync: bool,
    pub disable_wal: bool,
}

impl WriteOptions {
    fn to_c(self) -> ffi::aether_write_options_t {
        ffi::aether_write_options_t {
            sync: u8::from(self.sync),
            disable_wal: u8::from(self.disable_wal),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ReadOptions {
    pub snapshot_seq: u64,
    pub verify_checksums: bool,
    pub fill_cache: bool,
    pub bypass_s3_prefetch: bool,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            snapshot_seq: 0,
            verify_checksums: false,
            fill_cache: true,
            bypass_s3_prefetch: false,
        }
    }
}

impl ReadOptions {
    fn to_c(self) -> ffi::aether_read_options_t {
        ffi::aether_read_options_t {
            snapshot_seq: self.snapshot_seq,
            verify_checksums: u8::from(self.verify_checksums),
            fill_cache: u8::from(self.fill_cache),
            bypass_s3_prefetch: u8::from(self.bypass_s3_prefetch),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    pub count: i64,
    pub sum: i64,
    pub min_val: i64,
    pub max_val: i64,
}

impl Stats {
    pub fn encode(self) -> [u8; 32] {
        let mut buf = [0u8; 32];
        buf[0..8].copy_from_slice(&self.count.to_le_bytes());
        buf[8..16].copy_from_slice(&self.sum.to_le_bytes());
        buf[16..24].copy_from_slice(&self.min_val.to_le_bytes());
        buf[24..32].copy_from_slice(&self.max_val.to_le_bytes());
        buf
    }

    pub fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 32 {
            return Err(AetherError {
                code: StatusCode::InvalidArgument,
                message: format!("expected 32-byte Stats payload, got {}", raw.len()),
            });
        }
        Ok(Self {
            count: i64::from_le_bytes(raw[0..8].try_into().unwrap()),
            sum: i64::from_le_bytes(raw[8..16].try_into().unwrap()),
            min_val: i64::from_le_bytes(raw[16..24].try_into().unwrap()),
            max_val: i64::from_le_bytes(raw[24..32].try_into().unwrap()),
        })
    }
}

pub fn encode_int64(v: i64) -> [u8; 8] {
    v.to_le_bytes()
}

pub fn decode_int64(raw: &[u8]) -> Result<i64> {
    if raw.len() != 8 {
        return Err(AetherError {
            code: StatusCode::InvalidArgument,
            message: format!("expected 8-byte int64 payload, got {}", raw.len()),
        });
    }
    Ok(i64::from_le_bytes(raw.try_into().unwrap()))
}

pub type Metrics = ffi::aether_metrics_t;

pub fn version() -> &'static str {
    unsafe { CStr::from_ptr(ffi::aether_version_string()).to_str().unwrap_or("") }
}

unsafe fn take_c_string(ptr: *mut c_char) -> String {
    if ptr.is_null() {
        return String::new();
    }
    let _guard = MallocGuard(ptr as *mut c_void);
    CStr::from_ptr(ptr).to_string_lossy().into_owned()
}

unsafe fn check_status(code: ffi::aether_status_code_t, err_ptr: *mut c_char) -> Result<()> {
    if code == ffi::AETHER_OK {
        if !err_ptr.is_null() {
            ffi::aether_free(err_ptr as *mut c_void);
        }
        return Ok(());
    }
    let msg = take_c_string(err_ptr);
    Err(AetherError {
        code: StatusCode::from(code),
        message: msg,
    })
}

fn slice_parts(b: &[u8]) -> (*const c_char, usize) {
    if b.is_empty() {
        (ptr::null(), 0)
    } else {
        (b.as_ptr() as *const c_char, b.len())
    }
}

extern "C" fn copy_into_vec_cb(value: *const c_char, value_len: usize, ctx: *mut c_void) {
    let dst = unsafe { &mut *(ctx as *mut Vec<u8>) };
    dst.clear();
    if value_len > 0 && !value.is_null() {
        let src = unsafe { slice::from_raw_parts(value as *const u8, value_len) };
        dst.extend_from_slice(src);
    }
}

/// Atomic batch of Put, Delete, Merge, and DeleteRange operations.
pub struct WriteBatch {
    ptr: *mut ffi::aether_write_batch_t,
}

impl WriteBatch {
    pub fn new() -> Self {
        let ptr = unsafe { ffi::aether_write_batch_create() };
        assert!(!ptr.is_null(), "failed to allocate aether_write_batch_t");
        Self { ptr }
    }

    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> &mut Self {
        let (kp, kl) = slice_parts(key.as_ref());
        let (vp, vl) = slice_parts(value.as_ref());
        unsafe { ffi::aether_write_batch_put(self.ptr, kp, kl, vp, vl) };
        self
    }

    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> &mut Self {
        let (kp, kl) = slice_parts(key.as_ref());
        unsafe { ffi::aether_write_batch_delete(self.ptr, kp, kl) };
        self
    }

    pub fn merge(&mut self, key: impl AsRef<[u8]>, delta: impl AsRef<[u8]>) -> &mut Self {
        let (kp, kl) = slice_parts(key.as_ref());
        let (dp, dl) = slice_parts(delta.as_ref());
        unsafe { ffi::aether_write_batch_merge(self.ptr, kp, kl, dp, dl) };
        self
    }

    pub fn delete_range(
        &mut self,
        start_key: impl AsRef<[u8]>,
        end_key: impl AsRef<[u8]>,
    ) -> &mut Self {
        let (sp, sl) = slice_parts(start_key.as_ref());
        let (ep, el) = slice_parts(end_key.as_ref());
        unsafe { ffi::aether_write_batch_delete_range(self.ptr, sp, sl, ep, el) };
        self
    }

    pub fn clear(&mut self) {
        unsafe { ffi::aether_write_batch_clear(self.ptr) };
    }

    pub fn len(&self) -> usize {
        unsafe { ffi::aether_write_batch_count(self.ptr) }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for WriteBatch {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { ffi::aether_write_batch_destroy(self.ptr) };
            self.ptr = ptr::null_mut();
        }
    }
}

/// Consistent point-in-time MVCC snapshot bound to `&'db AetherDB`.
pub struct Snapshot<'db> {
    ptr: *mut ffi::aether_snapshot_t,
    seq: u64,
    _marker: PhantomData<&'db AetherDB>,
}

impl<'db> Snapshot<'db> {
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn read_options(&self) -> ReadOptions {
        ReadOptions {
            snapshot_seq: self.seq,
            ..ReadOptions::default()
        }
    }
}

impl<'db> Drop for Snapshot<'db> {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { ffi::aether_snapshot_release(self.ptr) };
            self.ptr = ptr::null_mut();
        }
    }
}

/// Ordered range scan iterator with zero-copy `key()`/`value()` accessors and `std::iter::Iterator` adapters.
pub struct DbIterator<'db> {
    ptr: *mut ffi::aether_iterator_t,
    _marker: PhantomData<&'db AetherDB>,
}

impl<'db> DbIterator<'db> {
    pub fn seek_to_first(&mut self) {
        unsafe { ffi::aether_iterator_seek_to_first(self.ptr) };
    }

    pub fn seek(&mut self, target: impl AsRef<[u8]>) {
        let (tp, tl) = slice_parts(target.as_ref());
        unsafe { ffi::aether_iterator_seek(self.ptr, tp, tl) };
    }

    pub fn next_entry(&mut self) {
        unsafe { ffi::aether_iterator_next(self.ptr) };
    }

    pub fn valid(&self) -> bool {
        unsafe { ffi::aether_iterator_valid(self.ptr) != 0 }
    }

    /// Zero-copy borrowed slice of the current key (single FFI call; `None` iff invalid).
    pub fn key(&self) -> Option<&[u8]> {
        let mut len: usize = 0;
        let p = unsafe { ffi::aether_iterator_key(self.ptr, &mut len) };
        if p.is_null() {
            return None;
        }
        if len == 0 {
            Some(&[])
        } else {
            Some(unsafe { slice::from_raw_parts(p as *const u8, len) })
        }
    }

    /// Zero-copy borrowed slice of the current value (single FFI call; `None` iff invalid).
    pub fn value(&self) -> Option<&[u8]> {
        let mut len: usize = 0;
        let p = unsafe { ffi::aether_iterator_value(self.ptr, &mut len) };
        if p.is_null() {
            return None;
        }
        if len == 0 {
            Some(&[])
        } else {
            Some(unsafe { slice::from_raw_parts(p as *const u8, len) })
        }
    }

    /// Returns a standard Rust `Iterator` over all entries starting from the first key.
    pub fn entries(&mut self) -> DbEntries<'_, 'db> {
        self.seek_to_first();
        DbEntries {
            iter: self,
            prefix: None,
        }
    }

    /// Returns a standard Rust `Iterator` over all entries whose keys start with `prefix`.
    pub fn prefix_entries(&mut self, prefix: impl Into<Vec<u8>>) -> DbEntries<'_, 'db> {
        let p = prefix.into();
        self.seek(&p);
        DbEntries {
            iter: self,
            prefix: Some(p),
        }
    }

    /// Collects all entries starting with `prefix`.
    pub fn collect_prefix(&mut self, prefix: impl AsRef<[u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.prefix_entries(prefix.as_ref().to_vec()).collect()
    }
}

impl<'db> Drop for DbIterator<'db> {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { ffi::aether_iterator_destroy(self.ptr) };
            self.ptr = ptr::null_mut();
        }
    }
}

/// Standard Rust `Iterator` adapter yielding `(Vec<u8>, Vec<u8>)` pairs from a [`DbIterator`].
pub struct DbEntries<'a, 'db> {
    iter: &'a mut DbIterator<'db>,
    prefix: Option<Vec<u8>>,
}

impl<'a, 'db> Iterator for DbEntries<'a, 'db> {
    type Item = (Vec<u8>, Vec<u8>);

    fn next(&mut self) -> Option<Self::Item> {
        let k = self.iter.key()?;
        if let Some(ref p) = self.prefix {
            if !k.starts_with(p) {
                return None;
            }
        }
        let key_owned = k.to_vec();
        let val_owned = self.iter.value().unwrap_or(&[]).to_vec();
        self.iter.next_entry();
        Some((key_owned, val_owned))
    }
}

/// Thread-safe AetherLSM database handle (`Send + Sync`).
pub struct AetherDB {
    ptr: *mut ffi::aether_db_t,
}

// Safety: C++ AetherDB is fully thread-safe for concurrent reads/writes/flushes/compactions,
// and close() consumes `self` by value so no concurrent access can race with Close/Destroy.
unsafe impl Send for AetherDB {}
unsafe impl Sync for AetherDB {}

impl AetherDB {
    pub fn open(db_dir: impl AsRef<Path>, opts: &Options) -> Result<Self> {
        let dir_str = db_dir.as_ref().to_str().ok_or_else(|| AetherError {
            code: StatusCode::InvalidArgument,
            message: "db_dir is not valid UTF-8".into(),
        })?;
        let c_dir = make_cstring(dir_str, "db_dir")?;
        let c_opts = opts.to_c()?;
        let mut db_ptr: *mut ffi::aether_db_t = ptr::null_mut();
        let mut err_ptr: *mut c_char = ptr::null_mut();

        let code = unsafe { ffi::aether_db_open(c_dir.as_ptr(), c_opts.0, &mut db_ptr, &mut err_ptr) };
        unsafe { check_status(code, err_ptr)? };
        Ok(Self { ptr: db_ptr })
    }

    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        self.put_opt(key, value, WriteOptions::default())
    }

    pub fn put_opt(
        &self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        wo: WriteOptions,
    ) -> Result<()> {
        let (kp, kl) = slice_parts(key.as_ref());
        let (vp, vl) = slice_parts(value.as_ref());
        let cwo = wo.to_c();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_put(self.ptr, kp, kl, vp, vl, &cwo, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        self.delete_opt(key, WriteOptions::default())
    }

    pub fn delete_opt(&self, key: impl AsRef<[u8]>, wo: WriteOptions) -> Result<()> {
        let (kp, kl) = slice_parts(key.as_ref());
        let cwo = wo.to_c();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_delete(self.ptr, kp, kl, &cwo, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    pub fn merge(&self, key: impl AsRef<[u8]>, delta: impl AsRef<[u8]>) -> Result<()> {
        self.merge_opt(key, delta, WriteOptions::default())
    }

    pub fn merge_opt(
        &self,
        key: impl AsRef<[u8]>,
        delta: impl AsRef<[u8]>,
        wo: WriteOptions,
    ) -> Result<()> {
        let (kp, kl) = slice_parts(key.as_ref());
        let (dp, dl) = slice_parts(delta.as_ref());
        let cwo = wo.to_c();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_merge(self.ptr, kp, kl, dp, dl, &cwo, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    pub fn delete_range(
        &self,
        start_key: impl AsRef<[u8]>,
        end_key: impl AsRef<[u8]>,
    ) -> Result<()> {
        self.delete_range_opt(start_key, end_key, WriteOptions::default())
    }

    pub fn delete_range_opt(
        &self,
        start_key: impl AsRef<[u8]>,
        end_key: impl AsRef<[u8]>,
        wo: WriteOptions,
    ) -> Result<()> {
        let (sp, sl) = slice_parts(start_key.as_ref());
        let (ep, el) = slice_parts(end_key.as_ref());
        let cwo = wo.to_c();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code =
            unsafe { ffi::aether_db_delete_range(self.ptr, sp, sl, ep, el, &cwo, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        self.write_opt(batch, WriteOptions::default())
    }

    pub fn write_opt(&self, batch: &WriteBatch, wo: WriteOptions) -> Result<()> {
        let cwo = wo.to_c();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_write(self.ptr, batch.ptr, &cwo, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    /// Zero-`DupString` lookup copying directly into a caller-reused `Vec<u8>`.
    /// Returns `Ok(true)` if found (populating `out`), `Ok(false)` if not found.
    pub fn get_into(&self, key: impl AsRef<[u8]>, out: &mut Vec<u8>) -> Result<bool> {
        self.get_into_opt(key, ReadOptions::default(), out)
    }

    pub fn get_into_opt(
        &self,
        key: impl AsRef<[u8]>,
        ro: ReadOptions,
        out: &mut Vec<u8>,
    ) -> Result<bool> {
        let (kp, kl) = slice_parts(key.as_ref());
        let cro = ro.to_c();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe {
            ffi::aether_db_get_pinned(
                self.ptr,
                kp,
                kl,
                &cro,
                copy_into_vec_cb,
                out as *mut Vec<u8> as *mut c_void,
                &mut err_ptr,
            )
        };
        if code == ffi::AETHER_NOT_FOUND {
            return Ok(false);
        }
        unsafe { check_status(code, err_ptr)? };
        Ok(true)
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.get_opt(key, ReadOptions::default())
    }

    pub fn get_opt(&self, key: impl AsRef<[u8]>, ro: ReadOptions) -> Result<Option<Vec<u8>>> {
        let mut buf = Vec::new();
        if self.get_into_opt(key, ro, &mut buf)? {
            Ok(Some(buf))
        } else {
            Ok(None)
        }
    }

    pub fn multi_get<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<Vec<u8>>>> {
        self.multi_get_opt(keys, ReadOptions::default())
    }

    pub fn multi_get_opt<K: AsRef<[u8]>>(
        &self,
        keys: &[K],
        ro: ReadOptions,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let n = keys.len();
        if n == 0 {
            return Ok(Vec::new());
        }

        // Stack-allocate key pointer/length arrays for common batch sizes (n <= 64) -> zero heap allocs!
        let mut stack_ptrs = [ptr::null::<c_char>(); 64];
        let mut stack_lens = [0usize; 64];
        let mut heap_ptrs: Vec<*const c_char>;
        let mut heap_lens: Vec<usize>;
        let (ptrs_ptr, lens_ptr) = if n <= 64 {
            for (i, k) in keys.iter().enumerate() {
                let (kp, kl) = slice_parts(k.as_ref());
                stack_ptrs[i] = kp;
                stack_lens[i] = kl;
            }
            (stack_ptrs.as_ptr(), stack_lens.as_ptr())
        } else {
            heap_ptrs = Vec::with_capacity(n);
            heap_lens = Vec::with_capacity(n);
            for k in keys {
                let (kp, kl) = slice_parts(k.as_ref());
                heap_ptrs.push(kp);
                heap_lens.push(kl);
            }
            (heap_ptrs.as_ptr(), heap_lens.as_ptr())
        };

        let cro = ro.to_c();
        let mut res = ffi::aether_multi_get_result_t::default();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe {
            ffi::aether_db_multi_get(
                self.ptr,
                ptrs_ptr,
                lens_ptr,
                n,
                &cro,
                &mut res,
                &mut err_ptr,
            )
        };
        unsafe { check_status(code, err_ptr)? };

        struct ResGuard(ffi::aether_multi_get_result_t);
        impl Drop for ResGuard {
            fn drop(&mut self) {
                unsafe { ffi::aether_multi_get_result_free(&mut self.0) };
            }
        }
        let guard = ResGuard(res);
        let count = guard.0.count;

        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let st = unsafe { *guard.0.codes.add(i) };
            if st == ffi::AETHER_OK {
                let vp = unsafe { *guard.0.values.add(i) };
                let vl = unsafe { *guard.0.value_lens.add(i) };
                let v = if vp.is_null() || vl == 0 {
                    Vec::new()
                } else {
                    unsafe { slice::from_raw_parts(vp as *const u8, vl).to_vec() }
                };
                out.push(Some(v));
            } else if st == ffi::AETHER_NOT_FOUND {
                out.push(None);
            } else {
                let msg = if !guard.0.errors.is_null() {
                    let ep = unsafe { *guard.0.errors.add(i) };
                    if ep.is_null() {
                        String::new()
                    } else {
                        unsafe { CStr::from_ptr(ep).to_string_lossy().into_owned() }
                    }
                } else {
                    String::new()
                };
                return Err(AetherError {
                    code: StatusCode::from(st),
                    message: msg,
                });
            }
        }
        Ok(out)
    }

    pub fn snapshot(&self) -> Result<Snapshot<'_>> {
        let ptr = unsafe { ffi::aether_db_get_snapshot(self.ptr) };
        if ptr.is_null() {
            return Err(AetherError {
                code: StatusCode::InternalError,
                message: "failed to acquire snapshot".into(),
            });
        }
        let seq = unsafe { ffi::aether_snapshot_seq(ptr) };
        Ok(Snapshot {
            ptr,
            seq,
            _marker: PhantomData,
        })
    }

    pub fn iterator(&self, ro: ReadOptions) -> Result<DbIterator<'_>> {
        let cro = ro.to_c();
        let ptr = unsafe { ffi::aether_db_new_iterator(self.ptr, &cro) };
        if ptr.is_null() {
            return Err(AetherError {
                code: StatusCode::InternalError,
                message: "failed to create iterator".into(),
            });
        }
        Ok(DbIterator {
            ptr,
            _marker: PhantomData,
        })
    }

    pub fn flush(&self, wait: bool) -> Result<()> {
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_flush(self.ptr, u8::from(wait), &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    pub fn compact_all(&self) -> Result<()> {
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_compact_all(self.ptr, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }

    pub fn evict_all_local_ssts_to_s3(&self) -> usize {
        unsafe { ffi::aether_db_evict_all_local_ssts_to_s3(self.ptr) }
    }

    pub fn num_files_at_level(&self, level: u32) -> u64 {
        unsafe { ffi::aether_db_num_files_at_level(self.ptr, level) }
    }

    pub fn metrics(&self) -> Result<Metrics> {
        let mut m = Metrics::default();
        let code = unsafe { ffi::aether_db_get_metrics(self.ptr, &mut m) };
        if code != ffi::AETHER_OK {
            return Err(AetherError {
                code: StatusCode::from(code),
                message: "failed to read metrics".into(),
            });
        }
        Ok(m)
    }

    /// Explicitly closes the database, returning any close error (panic-safe destruction).
    pub fn close(mut self) -> Result<()> {
        struct DestroyGuard(*mut ffi::aether_db_t);
        impl Drop for DestroyGuard {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    unsafe { ffi::aether_db_destroy(self.0) };
                }
            }
        }
        let guard = DestroyGuard(self.ptr);
        self.ptr = ptr::null_mut();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_db_close(guard.0, &mut err_ptr) };
        unsafe { check_status(code, err_ptr) }
    }
}

impl Drop for AetherDB {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { ffi::aether_db_destroy(self.ptr) };
            self.ptr = ptr::null_mut();
        }
    }
}

struct SendS3Ptr(*mut ffi::aether_local_s3_server_t);
unsafe impl Send for SendS3Ptr {}

/// Thread-safe embedded S3-compatible HTTP/1.1 + AWS SigV4 server for local tests and sample apps.
pub struct LocalS3Server {
    inner: Mutex<SendS3Ptr>,
}

impl LocalS3Server {
    pub fn new(
        storage_dir: impl AsRef<Path>,
        access_key: &str,
        secret_key: &str,
        region: &str,
        verify_sigv4: bool,
    ) -> Result<Self> {
        let dir_str = storage_dir.as_ref().to_str().ok_or_else(|| AetherError {
            code: StatusCode::InvalidArgument,
            message: "storage_dir is not valid UTF-8".into(),
        })?;
        let c_dir = make_cstring(dir_str, "storage_dir")?;
        let c_ak = make_cstring(access_key, "access_key")?;
        let c_sk = make_cstring(secret_key, "secret_key")?;
        let c_reg = make_cstring(region, "region")?;
        let ptr = unsafe {
            ffi::aether_local_s3_create(
                c_dir.as_ptr(),
                c_ak.as_ptr(),
                c_sk.as_ptr(),
                c_reg.as_ptr(),
                u8::from(verify_sigv4),
            )
        };
        if ptr.is_null() {
            return Err(AetherError {
                code: StatusCode::InternalError,
                message: "failed to create LocalS3Server".into(),
            });
        }
        Ok(Self {
            inner: Mutex::new(SendS3Ptr(ptr)),
        })
    }

    pub fn start(&self, port: u16) -> Result<String> {
        let guard = self.inner.lock().unwrap();
        let mut err_ptr: *mut c_char = ptr::null_mut();
        let code = unsafe { ffi::aether_local_s3_start(guard.0, port, &mut err_ptr) };
        unsafe { check_status(code, err_ptr)? };
        Ok(unsafe { take_c_string(ffi::aether_local_s3_endpoint(guard.0)) })
    }

    pub fn stop(&self) {
        let guard = self.inner.lock().unwrap();
        unsafe { ffi::aether_local_s3_stop(guard.0) };
    }

    pub fn port(&self) -> u16 {
        let guard = self.inner.lock().unwrap();
        unsafe { ffi::aether_local_s3_port(guard.0) }
    }

    pub fn endpoint(&self) -> String {
        let guard = self.inner.lock().unwrap();
        unsafe { take_c_string(ffi::aether_local_s3_endpoint(guard.0)) }
    }

    pub fn request_count(&self) -> u64 {
        let guard = self.inner.lock().unwrap();
        unsafe { ffi::aether_local_s3_request_count(guard.0) }
    }

    pub fn range_read_count(&self) -> u64 {
        let guard = self.inner.lock().unwrap();
        unsafe { ffi::aether_local_s3_range_read_count(guard.0) }
    }

    pub fn bytes_served(&self) -> u64 {
        let guard = self.inner.lock().unwrap();
        unsafe { ffi::aether_local_s3_bytes_served(guard.0) }
    }

    pub fn bytes_stored(&self) -> u64 {
        let guard = self.inner.lock().unwrap();
        unsafe { ffi::aether_local_s3_bytes_stored(guard.0) }
    }
}

impl Drop for LocalS3Server {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.inner.lock() {
            if !guard.0.is_null() {
                unsafe {
                    ffi::aether_local_s3_stop(guard.0);
                    ffi::aether_local_s3_destroy(guard.0);
                }
                guard.0 = ptr::null_mut();
            }
        }
    }
}
