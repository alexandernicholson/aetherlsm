# Configuration & Performance Tuning Guide

AetherLSM ships with balanced defaults suitable for general-purpose workloads. Use this guide to tune memory, filters, WAL durability, compaction, compression, and S3 tiering for your specific workload profile.

---

## 1. Workload Presets

### A. Read-Heavy OLTP / Point Lookup (Low P99 Latency)
Maximize filter accuracy on hot levels and keep the working set in the 64-sharded S3-FIFO block cache + `mmap`.

```cpp
aether::Options opts;
opts.memtable_size_bytes   = 64ULL * 1024 * 1024;
opts.block_cache_bytes     = 1024ULL * 1024 * 1024; // Size to hot working set
opts.block_size_bytes      = 4096;                  // 4 KiB minimizes read amplification
opts.bloom_bits_per_key_l0 = 16;                    // Ultra-low FPR on overlapping L0 runs
opts.bloom_bits_per_key_l1 = 12;
opts.use_ribbon_l2_plus    = true;
opts.ribbon_fp_bits        = 8;                     // ~0.36% FPR at 1 cache-line probe
opts.l0_compression        = aether::CompressionType::kNone;
opts.l1_compression        = aether::CompressionType::kLZ4;
opts.deep_compression      = aether::CompressionType::kLZ4; // Prefer LZ4 over Zstd if CPU-bound on reads
opts.use_mmap_reads        = true;
```

### B. Write-Heavy High-Throughput Ingest
Absorb bursts in larger MemTables and wider L0 bounds (Dostoevsky lazy-leveling), using `WriteBatch` for amortized WAL writes.

```cpp
aether::Options opts;
opts.memtable_size_bytes     = 128ULL * 1024 * 1024;
opts.max_immutable_memtables = 6;
opts.l0_compaction_trigger   = 6;
opts.l0_slowdown_trigger     = 20;
opts.l0_stop_trigger         = 40;
opts.max_flush_threads       = 1;
opts.max_compaction_threads  = 4;
opts.l0_compression          = aether::CompressionType::kNone;
opts.l1_compression          = aether::CompressionType::kLZ4;
opts.deep_compression        = aether::CompressionType::kZstd;
opts.buffered_wal            = false; // Keep false for SIGKILL durability; true only if data loss on crash is acceptable
```

### C. Time-Series Telemetry & Compaction Rollups
Combine `Merge()` with `TimeBucketRollupPolicy` and Zstd compression on deep levels to achieve high ingest rates and compact historical storage.

```cpp
aether::Options opts;
opts.merge_operator          = std::make_shared<aether::StatsRollupMergeOperator>();
opts.rollup_policy           = std::make_shared<aether::TimeBucketRollupPolicy>(
    /*min_level=*/1, /*bucket_size=*/60, /*sep=*/':');
opts.memtable_size_bytes     = 64ULL * 1024 * 1024;
opts.block_size_bytes        = 8192; // Larger blocks improve compression & sequential scan speed
opts.l0_compression          = aether::CompressionType::kLZ4;
opts.l1_compression          = aether::CompressionType::kLZ4;
opts.deep_compression        = aether::CompressionType::kZstd;
```

### D. Infinite-Storage S3 Cold Tier (Bounded NVMe + High RAM Cache)
Keep hot blocks in RAM, bound local NVMe disk usage with `local_cache_budget_bytes`, and enable speculative S3 range prefetching for scans.

```cpp
aether::Options opts;
opts.block_cache_bytes           = 2048ULL * 1024 * 1024; // 2 GiB RAM block cache
opts.block_size_bytes            = 8192;                  // Fewer S3 Range-GET RPCs per scan
opts.deep_compression            = aether::CompressionType::kZstd;
opts.use_ribbon_l2_plus          = true;                  // Keeps in-memory cold SST filters tiny
opts.s3.enabled                  = true;
opts.s3.local_cache_budget_bytes = 10ULL * 1024 * 1024 * 1024; // 10 GiB NVMe cache cap
opts.s3.range_prefetch_blocks    = 8;                     // Prefetch 8 blocks per cold scan RPC
```

---

## 2. Subsystem Tuning Reference

### MemTable & Write Backpressure
- **`memtable_size_bytes`** (default `64 MiB`): Larger values reduce L0 flush frequency and write amplification at the cost of RAM and WAL replay time after crash.
- **`max_immutable_memtables`** (default `4`): Writers stall (`Metrics::write_stalls`) if immutable MemTables hit this cap while flush catches up.
- **`l0_compaction_trigger` / `l0_slowdown_trigger` / `l0_stop_trigger`** (defaults `4 / 16 / 32`): Controls how many overlapping L0 SSTables can accumulate before triggering compaction or throttling foreground writers.

### Asymmetric Filters (Monkey + Interleaved Ribbon)
- **L0 & L1** use AVX2 Register-Blocked Bloom Filters (`bloom_bits_per_key_l0 = 14`, `bloom_bits_per_key_l1 = 10`) for single-cache-line 256-bit probes on hot upper levels.
- **L2+** use 64B-aligned Interleaved Ribbon Filters (`use_ribbon_l2_plus = true`, `ribbon_fp_bits = 8`), saving ~25–30% filter RAM over Bloom at lower false-positive rates (`~0.36%` vs `~0.53%`). Increase `ribbon_fp_bits` to `10` if negative-lookup workloads hit deep levels frequently.

### WAL Durability vs. Throughput
| Setting | Crash Guarantee | Relative Write Throughput |
|---|---|---|
| `enable_wal = true`, `buffered_wal = false`, `sync_wal = false` *(default)* | Survives process crash (`SIGKILL`); OS page cache flushed asynchronously | High (single `write(2)` / group-coalesced `writev(2)`) |
| `enable_wal = true`, `sync_wal = true` (or `WriteOptions::sync = true`) | Survives OS crash & power loss (`fdatasync(2)` with group commit) | Latency-bound by disk fsync; batch via `WriteBatch` or concurrent writers |
| `enable_wal = true`, `buffered_wal = true` | Buffered in userspace until flushed; recent writes lost on `SIGKILL` | Very high |
| `enable_wal = false` (or `WriteOptions::disable_wal = true`) | No WAL; only flushed SSTables survive crash | Maximum (ideal for bulk initial loads followed by `Flush()`) |

### Block Cache & Scan Hygiene
- **`block_cache_bytes`** (default `128 MiB`): Sharded 64 ways using S3-FIFO (Small 10% + Main 90% + Ghost), which is inherently scan-resistant and scales cleanly across cores.
- **Large analytical scans**: Set `ReadOptions::fill_cache = false` when scanning cold ranges once so hot OLTP keys stay resident.
- **Random cold S3 point reads vs. scans**: `range_prefetch_blocks` applies to `DBIterator` scans. Set `ReadOptions::bypass_s3_prefetch = true` for tiny point-range probes (`Seek` + 1 key) over S3 to avoid fetching unneeded trailing blocks.

### Diagnosing Bottlenecks with `Metrics`
- High `write_stalls`: Increase `max_compaction_threads`, `memtable_size_bytes`, or `l0_stop_trigger`, or switch `l0_compression` to `kNone`.
- Low `TotalCacheHits() / TotalGets()` ratio: Increase `block_cache_bytes` or check whether scans are setting `fill_cache = false`.
- High `filter_false_positives` relative to `TotalFilterRejects()`: Increase `bloom_bits_per_key_l0`, `bloom_bits_per_key_l1`, or `ribbon_fp_bits`.
- High `s3_range_reads`: Increase `block_cache_bytes`, `s3.local_cache_budget_bytes`, or `s3.range_prefetch_blocks` (for scan-heavy workloads).
