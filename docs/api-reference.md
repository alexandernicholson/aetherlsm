# API Reference

All public symbols reside in namespace `aether`. Include `"aether/db.h"` for the core database API (which transitively includes `types.h`, `iterator.h`, `merge_rollup.h`, `object_store.h`, `manifest.h`, and `tier_manager.h`).

---

## 1. `AetherDB` (`include/aether/db.h`)

### Lifecycle

| Method | Signature | Description |
|---|---|---|
| `Open` | `static Status Open(const std::string& db_dir, const Options& opts, std::unique_ptr<AetherDB>* db_out)` | Opens or creates a database at `db_dir`. Loads local or S3 manifest, cleans orphan SSTs, replays WALs, and starts background flush/compaction threads. Requires `opts.max_levels >= 2` and `opts.level_size_multiplier >= 2`. |
| `Close` | `Status Close()` | Idempotently stops background flush/compaction threads and closes the active WAL. Also invoked by `~AetherDB()`. Does not auto-flush active MemTable (WAL preserves durability). |

### Write Operations

| Method | Signature | Description |
|---|---|---|
| `Put` | `Status Put(std::string_view key, std::string_view value, const WriteOptions& wo = {})` | Inserts or overwrites `key` with `value`. |
| `Delete` | `Status Delete(std::string_view key, const WriteOptions& wo = {})` | Writes a point tombstone for `key`. |
| `Merge` | `Status Merge(std::string_view key, std::string_view delta, const WriteOptions& wo = {})` | Appends a merge operand `delta` for `key` in `O(1)` without reading the previous value. Requires `Options::merge_operator` to fold on read/compaction. |
| `DeleteRange` | `Status DeleteRange(std::string_view start_key, std::string_view end_key, const WriteOptions& wo = {})` | Deletes all keys in half-open `[start_key, end_key)` via GLORAN. No-op if `start_key >= end_key`. |
| `Write` | `Status Write(const WriteBatch& batch, const WriteOptions& wo = {})` | Atomically applies all operations in `batch` with a single WAL batch record and contiguous sequence range. |

### Read Operations

| Method | Signature | Description |
|---|---|---|
| `Get` | `Status Get(std::string_view key, std::string* value_out, const ReadOptions& ro = {})` | Point lookup for `key`. Returns `Status::OK()` and populates `*value_out`, `Status::NotFound()` if absent/deleted, or an error status. |
| `MultiGet` | `void MultiGet(const std::vector<std::string_view>& keys, std::vector<std::string>* values_out, std::vector<Status>* statuses_out, const ReadOptions& ro = {})` | Batched lookup under a single pinned `SuperVersion`. Resizes `values_out` and `statuses_out` to `keys.size()`. Stack-allocated hash/prefix buffers for `keys.size() <= 128`. |
| `NewIterator` | `std::unique_ptr<DBIterator> NewIterator(const ReadOptions& ro = {})` | Creates a zero-copy ordered range iterator pinned to the current state or `ro.snapshot_seq`. |

### Snapshots

| Method | Signature | Description |
|---|---|---|
| `GetSnapshot` | `const Snapshot* GetSnapshot()` | Captures a consistent MVCC watermark (`SafePublishedSeq()`). Pass `snap->seq` via `ReadOptions::snapshot_seq`. |
| `ReleaseSnapshot` | `void ReleaseSnapshot(const Snapshot* snap)` | Releases a snapshot acquired from `GetSnapshot()` and frees `snap`. Safe to pass `nullptr`. |

### Maintenance, Tiering & Diagnostics

| Method | Signature | Description |
|---|---|---|
| `Flush` | `Status Flush(bool wait = true)` | Rotates active MemTable (if non-empty) and flushes immutable MemTables to L0 SSTables (and S3 if enabled). When `wait == true`, blocks until all queued flushes finish. |
| `CompactAll` | `Status CompactAll()` | Flushes all in-memory data and runs full compaction across levels, folding merges/rollups and reclaiming tombstones. |
| `EvictAllLocalSstsToS3` | `size_t EvictAllLocalSstsToS3()` | Evicts local copies of all SSTables already uploaded to S3 and invalidates their block-cache entries. Returns count of evicted SSTables (returns `0` if S3 is disabled). |
| `GetMetrics` | `const Metrics& GetMetrics() const noexcept` | Returns live engine counters and statistics. |
| `NumFilesAtLevel` | `uint64_t NumFilesAtLevel(uint32_t level) const` | Returns the number of live SSTables at `level`. |
| `TotalSstBytes` | `uint64_t TotalSstBytes() const` | Returns total bytes across all live SSTables (local + S3-only). |
| `LocalCachedSstBytes` | `uint64_t LocalCachedSstBytes() const noexcept` | Returns total bytes of SSTables currently stored on local disk. |
| `ManifestEpoch` | `uint64_t ManifestEpoch() const` | Returns the current committed manifest epoch number. |

---

## 2. `Options`, `WriteOptions`, `ReadOptions`, `S3Config` (`include/aether/types.h`)

### `Options`

| Field | Type | Default | Description |
|---|---|---|---|
| `memtable_size_bytes` | `size_t` | `64 MiB` | Active MemTable rotation threshold |
| `max_immutable_memtables` | `size_t` | `4` | Max queued immutable MemTables before writers stall waiting for flush |
| `block_size_bytes` | `size_t` | `4096` | Uncompressed SSTable data block target size |
| `target_file_size_base` | `size_t` | `64 MiB` | Base target SSTable file size for L1+ |
| `l1_max_bytes` | `size_t` | `256 MiB` | Total byte capacity of Level 1 |
| `level_size_multiplier` | `uint32_t` | `10` | Capacity multiplier per deeper level (`>= 2`) |
| `max_levels` | `uint32_t` | `7` | Number of LSM levels (`>= 2`) |
| `l0_compaction_trigger` | `uint32_t` | `4` | Number of L0 files that triggers background L0→L1 compaction |
| `l0_slowdown_trigger` | `uint32_t` | `16` | L0 file threshold to begin write backpressure |
| `l0_stop_trigger` | `uint32_t` | `32` | L0 file threshold to stall writes until compaction catches up |
| `bloom_bits_per_key_l0` | `uint32_t` | `14` | AVX2 Register-Blocked Bloom filter bits/key on L0 |
| `bloom_bits_per_key_l1` | `uint32_t` | `10` | AVX2 Register-Blocked Bloom filter bits/key on L1 |
| `use_ribbon_l2_plus` | `bool` | `true` | Use 64B-aligned Interleaved Ribbon filters on L2+ instead of Bloom |
| `ribbon_fp_bits` | `uint32_t` | `8` | Ribbon filter fingerprint width in bits (~0.39% FPR at 8 bits) |
| `block_cache_bytes` | `size_t` | `128 MiB` | Capacity of the 64-sharded S3-FIFO block cache |
| `l0_compression` | `CompressionType` | `kNone` | Compression algorithm for L0 SSTables (`kNone`, `kLZ4`, `kZstd`) |
| `l1_compression` | `CompressionType` | `kLZ4` | Compression algorithm for L1 SSTables |
| `deep_compression` | `CompressionType` | `kZstd` | Compression algorithm for L2+ SSTables |
| `enable_wal` | `bool` | `true` | Enable Write-Ahead Logging for crash recovery |
| `buffered_wal` | `bool` | `false` | `false` issues `write(2)`/`writev(2)` per op (SIGKILL-safe); `true` buffers in userspace |
| `sync_wal` | `bool` | `false` | Force `fdatasync(2)` on every WAL append |
| `use_mmap_reads` | `bool` | `true` | Use zero-copy `mmap` for locally cached SSTables |
| `use_io_uring` | `bool` | `true` | Use Linux `io_uring` when compiled with `liburing` |
| `verify_checksums` | `bool` | `true` | Enable CRC32C block verification on SSTable reads |
| `max_flush_threads` | `uint32_t` | `1` | Number of background flush workers |
| `max_compaction_threads` | `uint32_t` | `2` | Number of background compaction workers |
| `enable_background_compaction` | `bool` | `true` | Enable automatic background compaction threads |
| `merge_operator` | `std::shared_ptr<MergeOperator>` | `nullptr` | Optional associative merge operator for `Merge()` and rollups |
| `rollup_policy` | `std::shared_ptr<RollupPolicy>` | `nullptr` | Optional compaction-time key rewriting / downsampling policy |
| `s3` | `S3Config` | disabled | Infinite S3 object-storage tiering configuration |

### `S3Config`

| Field | Type | Default | Description |
|---|---|---|---|
| `enabled` | `bool` | `false` | Enable S3 upload, manifest fencing, eviction, and cold range fault-in |
| `endpoint` | `std::string` | `"http://127.0.0.1:9000"` | HTTP S3 endpoint (use `custom_store` for HTTPS/TLS endpoints) |
| `bucket` | `std::string` | `"aether-lsm"` | Target S3 bucket name |
| `prefix` | `std::string` | `"db/"` | Key prefix inside the bucket (trailing `/` normalized) |
| `region` | `std::string` | `"us-east-1"` | AWS SigV4 signing region |
| `access_key` | `std::string` | `"aetheradmin"` | S3 access key ID |
| `secret_key` | `std::string` | `"aethersecret"` | S3 secret access key |
| `local_cache_budget_bytes` | `uint64_t` | `0` | Max local SSTable cache size before LRU eviction (`0` = unlimited local retention) |
| `sync_upload` | `bool` | `true` | Synchronously upload SSTables to S3 before committing manifest |
| `range_prefetch_blocks` | `uint32_t` | `4` | Speculative sequential blocks prefetched per S3 iterator range read |
| `custom_store` | `std::shared_ptr<ObjectStore>` | `nullptr` | Optional custom `ObjectStore` overriding the built-in `S3HttpObjectStore` |

### `WriteOptions` & `ReadOptions`

| Struct | Field | Type | Default | Description |
|---|---|---|---|---|
| `WriteOptions` | `sync` | `bool` | `false` | Request group-committed `fdatasync(2)` for this write |
| `WriteOptions` | `disable_wal` | `bool` | `false` | Bypass WAL for this write |
| `ReadOptions` | `snapshot_seq` | `SeqNo` | `0` | Read at specific snapshot sequence (`0` = latest published state) |
| `ReadOptions` | `verify_checksums` | `bool` | `false` | Force CRC32C verification on this read even if disabled globally |
| `ReadOptions` | `fill_cache` | `bool` | `true` | Insert fetched blocks into the S3-FIFO block cache |
| `ReadOptions` | `bypass_s3_prefetch` | `bool` | `false` | Disable speculative S3 multi-block prefetching for this iterator |

---

## 3. `Status` (`include/aether/types.h`)

### Status Codes (`Status::Code`)
- `kOk` — Operation succeeded (`ok() == true`)
- `kNotFound` — Key or object not found (`is_not_found() == true`)
- `kCorruption` — Checksum mismatch or malformed SSTable/WAL/Manifest data
- `kIOError` — Local filesystem or OS I/O error
- `kInvalidArgument` — Invalid options or arguments (e.g., `max_levels < 2` or unsupported `https://` in `S3HttpObjectStore`)
- `kAlreadyExists` — Conditional object creation conflict (`is_already_exists() == true`)
- `kBusy` — Resource temporarily busy
- `kNetworkError` — S3 HTTP connection, timeout, or non-2xx/404 response error
- `kFenced` — S3 manifest CAS (`If-None-Match: *`) rejected a stale writer epoch (`is_fenced() == true`)

Call `status.to_string()` for a human-readable diagnostic string.

---

## 4. `WriteBatch` (`include/aether/types.h`)

| Method | Description |
|---|---|
| `void Put(std::string_view key, std::string_view value)` | Appends a `Put` operation |
| `void Delete(std::string_view key)` | Appends a `Delete` tombstone |
| `void Merge(std::string_view key, std::string_view delta)` | Appends a `Merge` delta |
| `void DeleteRange(std::string_view start_key, std::string_view end_key)` | Appends a half-open range delete |
| `void Clear()` | Empties the batch for reuse |
| `size_t Count() const noexcept` | Number of queued operations |
| `bool Empty() const noexcept` | `true` if `Count() == 0` |

---

## 5. `DBIterator` (`include/aether/iterator.h`)

| Method | Description |
|---|---|
| `void SeekToFirst()` | Positions at the smallest visible key |
| `void Seek(std::string_view target)` | Positions at the first visible key `>= target` |
| `void Next()` | Advances to the next visible user key (skipping shadowed versions, tombstones, and GLORAN deleted ranges) |
| `bool Valid() const noexcept` | `true` if positioned at a valid entry |
| `std::string_view Key() const noexcept` | Current key (valid until next positioning call or destruction) |
| `std::string_view Value() const noexcept` | Current value (folded if merge operands exist; valid until next positioning call or destruction) |

---

## 6. Merge Operators & Rollups (`include/aether/merge_rollup.h`)

| Class | Methods / Helpers | Description |
|---|---|---|
| `MergeOperator` | `Name()`, `FullMerge(...)`, `PartialMerge(...)` | Abstract base class for associative write-path merge folding |
| `Int64AddMergeOperator` | `static Encode(int64_t)`, `static Decode(sv, int64_t*)` | 8-byte little-endian `int64_t` additive counter |
| `StatsRollupMergeOperator` | `struct Stats { count, sum, min_val, max_val }`, `static Encode(const Stats&)`, `static Decode(sv, Stats*)` | 32-byte streaming `{count, sum, min, max}` accumulator |
| `StringAppendMergeOperator` | `explicit StringAppendMergeOperator(char delim = ',')` | Delimited string concatenation |
| `RollupPolicy` | `Name()`, `MinLevel()`, `TransformKey(target_level, key, rolled_key_out)` | Abstract base class for compaction-time key rewriting |
| `TimeBucketRollupPolicy` | `TimeBucketRollupPolicy(uint32_t min_level, uint64_t bucket_size, char sep = ':')` | Floors numeric timestamps after last `sep` to `bucket_size` at `level >= min_level` |

---

## 7. Object Storage & S3 Server (`include/aether/object_store.h`)

| Class | Key Methods | Description |
|---|---|---|
| `ObjectStore` | `PutObject(key, data, if_none_match)`, `PutFile(key, local_path)`, `GetObject(key, out)`, `GetRange(key, offset, length, out)`, `HeadObject(key, size_out)`, `DeleteObject(key)`, `ListPrefix(prefix, keys_out)` | Abstract object-store interface for custom backends (`S3Config::custom_store`) |
| `S3HttpObjectStore` | Implements `ObjectStore` | Built-in HTTP/1.1 keep-alive pooled S3 client with AWS SigV4 signing, RFC 3986 URI encoding, chunked decoding, `ListObjectsV2` pagination, and strict HTTP `206` byte-range reads |
| `LocalS3Server` | `Start(uint16_t port = 0)`, `Stop()`, `Port()`, `Endpoint()`, `RequestCount()`, `RangeReadCount()`, `BytesServed()`, `BytesStored()` | Embedded S3-compatible HTTP/1.1 + SigV4 server for local development, integration tests, and benchmarks |
| `SigV4` | `Sha256Hex`, `HmacSha256Raw`, `UriEncode`, `DeriveSigningKey`, `SignAuthorization` | OpenSSL-backed AWS Signature Version 4 utilities |

---

## 8. `Metrics` (`include/aether/types.h`)

### Aggregated Hot Counters (64 Shards)
- `TotalPuts()`
- `TotalGets()`
- `TotalGetHits()`
- `TotalCacheHits()`
- `TotalFilterRejects()`

### Atomic Engine Counters
- `range_deletes`, `filter_rejects`, `filter_false_positives`, `cache_hits`, `cache_misses`
- `flushes`, `compactions`, `trivial_moves`, `rollups_folded`, `bytes_written_sst`
- `s3_uploads`, `s3_range_reads`, `s3_bytes_fetched`, `local_sst_evictions`, `write_stalls`
