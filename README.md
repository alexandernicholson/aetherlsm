# AetherLSM

**AetherLSM** is a C++23 hardware-accelerated, infinite-storage (S3-tiered) Log-Structured Merge-tree (LSM) storage engine engineered from the ground up to exploit modern x86-64 CPU internals (AVX2, SSE4.2 + PCLMULQDQ, BMI2, L1/L2/L3 cache hierarchy) and Linux `io_uring`.

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the full technical design, memory layouts, and ArXiv paper synthesis.

---

## Key Features

- **Lock-Free OLC B+Tree MemTable**: Optimistic Lock Coupling (Leis et al.) with cache-line-packed leaves, AVX2 32-way fingerprint scan, 16-way sharded write counters, and a 2 MiB THP per-thread bump-slab arena.
- **Asymmetric Filters + 64B-Aligned Interleaved Ribbon Filters**: AVX2 `BlockedBloomFilter` on L0/L1 and cache-line-interleaved bit-plane POPCNT `RibbonFilter` (arXiv:2103.02515) on L2+ (`0.358%` FPR at 56 KB vs `0.534%` at 75 KB Bloom, touching 1 cache line per probe).
- **Hardware-Accelerated Primitives**: 3-way pipelined SSE4.2 + PCLMULQDQ branchless CRC32C, 3-way `FastHash64`, UB-free AVX2 `FastCompare`/`Avx2Match32`, and 8-byte big-endian key-prefix comparisons.
- **Spin-Coalesced `writev(2)` Group-Commit WAL**: Strict per-op kernel `write(2)`/`writev(2)` durability (`buffered_wal = false` default), lock-free intrusive waiter stack, checked `ftruncate`+`lseek` partial-write rollback, and streaming OOM-safe replay.
- **GLORAN Global Range-Delete Index** (arXiv:2511.06061): `max_end_prefix` pruning, inline `min_seq_exclusive` point-lookup cutoff, and `O(log N)` tombstone-swath skipping across SSTables and levels.
- **Flat Open-Addressed S3-FIFO Block Cache** (SOSP '23): 64 cache-line-isolated shards, flat linear-probing tables, TTAS spinlocks, zero-refcount `GetAndProbe`, and budget-gated hot-only 256-slot TLS L1 TLB.
- **Infinite S3 Storage Tiering & Fenced Manifests**: Real HTTP/1.1 + AWS SigV4 (RFC 3986, chunked transfer decoding, `ListObjectsV2` pagination, strict HTTP `206` byte-range fault-in), S3 `If-None-Match: *` CAS manifest fencing with `writer_id` idempotency, local disk cache budget & eviction, deferred obsolete deletion, and full cold-start recovery from S3.
- **Production Compaction, MVCC & Rollups**: Dostoevsky Lazy-Leveling compaction, contiguous `SafePublishedSeq()` MVCC snapshots, atomic `WriteBatch`, merge operators (`Int64Add`, `StatsRollup`, `StringAppend`), compaction-time `TimeBucketRollupPolicy`, LZ4/Zstd compression, and hardened `io_uring` batch I/O.

---

## Build & Run

### Dependencies (Ubuntu / Debian)
```bash
sudo apt-get install -y g++ cmake ninja-build liburing-dev liblz4-dev libzstd-dev libssl-dev
# Optional for comparison benchmarks:
sudo apt-get install -y librocksdb-dev libleveldb-dev liblmdb-dev
```

### Build
```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

### Tests (Unit, Integration, and S3 Infinite-Storage E2E)
```bash
./build/test_unit
./build/test_integration
./build/test_s3_e2e
```

### Sanitizer Verification (ASan + UBSan / TSan)
```bash
cmake -S . -B build_asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DAETHER_ENABLE_ASAN=ON
cmake --build build_asan --target test_unit test_integration test_s3_e2e -j$(nproc)

cmake -S . -B build_tsan -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DAETHER_ENABLE_TSAN=ON
cmake --build build_tsan --target test_unit test_integration test_s3_e2e -j$(nproc)
```

### Benchmarks
```bash
./build/bench_industry   # Fair-parity db_bench + YCSB A/B/C/E vs RocksDB 8.9, LevelDB 1.23, LMDB 0.9.31
./build/bench_gauntlet   # 6-stage extreme hill-climbing stress suite (tail latency, rollups, 90% swath scan, S3 cold reads, concurrent compaction)
```

---

## Measured Benchmarks (4-Core Intel Xeon Haswell, 45 MiB L3, Linux 6.18)

### Fair-Parity Industry Suite
*Identical config across LSMs: `16 MiB` MemTable, `64 MiB` Block Cache, `4 KiB` Block, `10 bpk` Bloom, `LZ4` L1+, `mmap` reads, per-op `write(2)` WAL, full result verification.*

| Benchmark | AetherLSM | RocksDB 8.9 | LevelDB 1.23 | LMDB 0.9.31 | vs RocksDB | vs Best LSM |
|---|---:|---:|---:|---:|---:|---:|
| `fillseq (200K)` | **307,946** | 179,691 | 323,610 | 846,187 | **1.71x** | 0.95x |
| `fillrandom (200K)` | **230,087** | 105,013 | 196,393 | 380,574 | **2.19x** | **1.17x** |
| `fillbatch (200K, b=100)` | **385,284** | 213,550 | 373,852 | 515,802 | **1.80x** | **1.03x** |
| `overwrite (200K)` | **228,954** | 104,518 | 174,691 | 268,454 | **2.19x** | **1.31x** |
| `readrandom (200K)` | **843,870** | 235,016 | 454,530 | 990,637 | **3.59x** | **1.86x** |
| `readhot-zipf (200K)` | **1,418,932** | 304,239 | 607,212 | 1,319,601 | **4.66x** | **2.34x** |
| `readmissing-inrange (200K)` | **6,125,544** | 1,339,684 | 1,259,442 | 1,978,067 | **4.57x** | **4.57x** |
| `readseq (200K)` | **11,197,131** | 2,239,036 | 4,785,374 | 14,462,929 | **5.00x** | **2.34x** |
| `multiread (200K, b=64)` | **975,063** | 273,892 | 505,891 | 1,006,780 | **3.56x** | **1.93x** |
| `mt_readrandom (4T, 400K)` | **1,997,315** | 738,080 | 798,894 | 2,571,642 | **2.71x** | **2.50x** |
| `YCSB-A (50R/50U Zipf)` | **492,029** | 141,618 | 309,533 | 485,309 | **3.47x** | **1.59x** |
| `YCSB-B (95R/5U Zipf)` | **1,173,344** | 234,874 | 561,271 | 1,069,836 | **5.00x** | **2.09x** |
| `YCSB-C (100R 4T Zipf)` | **3,816,003** | 749,599 | 880,199 | 3,197,405 | **5.09x** | **4.34x** |
| `YCSB-E (95Scan/5Ins)` | **84,336** | 4,633 | 1,882 | 422,738 | **18.21x** | **18.21x** |
| **Geometric Mean Speedup** | — | — | — | — | **3.69x** | **2.26x** |

### The Hardened Gauntlet (Composite Score: 3225.7)

| Gauntlet Stage | AetherLSM ops/s | P99 (µs) | P99.9 (µs) | RocksDB 8.9 ops/s | Rocks P99.9 (µs) | Speedup |
|---|---:|---:|---:|---:|---:|---:|
| **S1: 4T Zipfian Mixed (70R/30W)** | **821,270** | **12.4** | **118.8** | 176,132 | 2,738.4 | **4.66x** |
| **S2: 4T In-Range Neg Storm** | **3,646,757** | **1.9** | **21.4** | 881,814 | 57.4 | **4.14x** |
| **S3: 4T Verified Rollup Storm** | **380,357** | **27.4** | **552.6** | 86,034 | 3,861.1 | **4.42x** |
| **S4: 90% Tombstone-Swath Scan** | **89,986** | **63.6** | **223.3** | 34,652 | 237.9 | **2.60x** |
| **S5: 4T S3 Cold Range Fault-In** | **74,117** | **392.6** | **1074.8** | N/A | N/A | **NATIVE** |
| **S6: Burst Compaction + Read (3 compactions)** | **2,114,434** | **1.8** | **29.1** | 399,295 | 68.4 | **5.30x** |
