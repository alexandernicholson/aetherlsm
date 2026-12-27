# AetherLSM: Hardware-Accelerated, S3-Infinite LSM Storage Engine

## 1. Research Foundation (ArXiv Survey)

AetherLSM synthesizes breakthroughs from modern LSM-tree, filter, cache, and cloud-disaggregated storage research:

1. **Monkey & Autumn (Dayan et al., SIGMOD '17; arXiv:2305.05074)**: Optimal asymmetric filter memory allocation — allocate higher bits/key on upper levels (L0/L1: 16 bits/key, ~0.05% FPR) and progressively fewer bits on deeper levels to minimize total expected point-lookup I/O.
2. **Ribbon Filters (Dillinger & Walzer, arXiv:2103.02515)**: Near-information-theoretic space overhead (<10% vs >44% for Bloom) via Rapid Incremental Boolean Banding on the fly; used for deep cold levels (L2+), paired with **AVX2 Register-Blocked SIMD Bloom Filters** (single cache-line 256-bit probe, 8 parallel bit checks) for hot upper levels (L0/L1).
3. **GLORAN Global Range-Delete Index (arXiv:2511.06061)**: Decouples range tombstones from O(L) per-level probing into a global disjointized `(start_key, end_key, seqno)` interval structure with an atomic zero-overhead fast path when inactive, O(log R) lookup, O(1) iterator range-skipping, and bottommost-compaction GC.
4. **Dostoevsky Lazy-Leveling & SILK Priority Scheduling (arXiv:2507.09642, arXiv:2504.17178, arXiv:2508.03565)**: Bounded tiered runs in L0 to absorb write bursts without stalls, non-overlapping leveled runs in L1+ with trivial moves and range-partitioned sub-compactions, and strict priority scheduling (MemTable flush > L0→L1 > deeper compactions) to eliminate foreground P99.9 write stalls.
5. **S3-FIFO Eviction (Yang et al., SOSP '23)**: 64-sharded block cache using Small (10%), Main (90%), and Ghost FIFO queues. Cache hits require only a relaxed atomic 2-bit frequency bump (no global mutex, no LRU doubly-linked list pointer writes), giving near-linear multi-core read scaling and scan resistance.
6. **Cloud-Native Disaggregated S3 Tiering (RocksDB-Cloud arXiv:2411.01269, OceanBase Bacchus arXiv:2602.23571, MatrixOne arXiv:2604.03927)**: Immutable SSTables uploaded to S3 with fenced epoch manifests (`If-None-Match` CAS), bounded local disk cache with S3-FIFO SST eviction, and exact HTTP `Range: bytes=start-end` block fault-in + speculative prefetching for infinite scale beyond local disk.
7. **Optimistic Lock Coupling (OLC) Cache-Conscious B+Tree (Leis et al.)**: Lock-free reader traversal using 64-bit per-node version counters (`alignas(64)`), inline big-endian `uint64_t` 8-byte key prefixes + 1-byte AVX2 SIMD fingerprints inside leaf nodes, and bump-pointer arena allocation.

## 2. Target Hardware Exploitation (Intel Xeon Haswell)

- **4 cores, 32 KiB L1d, 256 KiB L2, 45 MiB L3, 64B cache lines**
- **AVX2**: 256-bit single-cache-line Register-Blocked Bloom probe (`_mm256_mullo_epi32`, `_mm256_sllv_epi32`, `_mm256_testc_si256`), 32-way parallel 1-byte key fingerprint matching (`_mm256_cmpeq_epi8` + `_mm256_movemask_epi8`) in MemTable leaves and SSTable FastBlocks, vectorized key prefix comparison.
- **SSE4.2 + PCLMULQDQ**: 3-way unrolled hardware CRC32C (`_mm_crc32_u64`) for WAL records, SSTable blocks, and manifests (>15 GB/s throughput), plus hardware CRC32C/WyHash 64-bit hashing.
- **BMI1/BMI2 & POPCNT**: `tzcnt` (`_tzcnt_u32`/`__builtin_ctz`) for instant SIMD bitmask extraction, branchless bit manipulation.
- **Cache Hierarchy & Synchronization**:
  - `alignas(64)` on all per-shard locks, atomic counters, and B+Tree nodes to eliminate false sharing.
  - Lock-free Epoch/RCU SuperVersion pinning on reads (no global mutex, no shared_ptr refcount cache-line bouncing).
  - Software prefetching (`_mm_prefetch`) in index search, SST block lookup, and k-way Loser-Tree merging.
  - `io_uring` batched async reads for `MultiGet` and background compaction, plus zero-copy `mmap` fast path for local cached SSTables.

## 3. Production Features

- **ACID-Grade Local & Cloud Persistence**: Group-commit WAL with hardware CRC32C framing, atomic `WriteBatch`, crash recovery, fenced atomic epoch manifests (local + S3), orphan SST GC.
- **MVCC & Snapshots**: Monotonic 64-bit sequence numbers, consistent point-in-time snapshots, safe tombstone/range-delete GC respecting active snapshots.
- **Rollups & Merge Operators**: O(1) lock-free `Merge(key, delta)` write path without read-modify-write, lazy read-time folding, and compaction-time rollup folding & time-window downsampling (Counter/Sum, MinMaxAvgStats, TimeSeriesBucketRollup, Append).
- **Real S3 Protocol Support**: Full AWS Signature V4 (`HMAC-SHA256` via OpenSSL), HTTP/1.1 persistent keep-alive connection pool, `PUT`, `GET`, `GET Range`, `HEAD`, `DELETE`, `LIST`, conditional `If-None-Match`, plus an embedded S3-compatible HTTP server for end-to-end local testing and benchmarking.
