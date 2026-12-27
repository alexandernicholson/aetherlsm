# Common Usage Guide

This guide walks through every common production pattern in **AetherLSM** with idiomatic C++23 code snippets. All patterns below are also provided as runnable binaries in [`examples/`](../examples/).

---

## Table of Contents
1. [Opening, Closing, and Durability](#1-opening-closing-and-durability)
2. [Point Operations (`Put`, `Get`, `Delete`)](#2-point-operations-put-get-delete)
3. [Atomic Multi-Op Updates (`WriteBatch`)](#3-atomic-multi-op-updates-writebatch)
4. [High-Throughput Batched Reads (`MultiGet`)](#4-high-throughput-batched-reads-multiget)
5. [Range & Prefix Scans (`DBIterator`)](#5-range--prefix-scans-dbiterator)
6. [MVCC Point-in-Time Snapshots](#6-mvcc-point-in-time-snapshots)
7. [Fast Bulk Deletion (`DeleteRange` / GLORAN)](#7-fast-bulk-deletion-deleterange--gloran)
8. [Lock-Free Merge Operators (`Merge`)](#8-lock-free-merge-operators-merge)
9. [Compaction-Time Time-Series Rollups](#9-compaction-time-time-series-rollups)
10. [Writing Custom `MergeOperator` and `RollupPolicy`](#10-writing-custom-mergeoperator-and-rolluppolicy)
11. [Concurrency & Thread Safety](#11-concurrency--thread-safety)
12. [Observability & Live Metrics](#12-observability--live-metrics)

---

## 1. Opening, Closing, and Durability

```cpp
#include "aether/db.h"

aether::Options opts;
opts.memtable_size_bytes = 64ULL * 1024 * 1024;  // 64 MiB active MemTable
opts.block_cache_bytes   = 256ULL * 1024 * 1024; // 256 MiB S3-FIFO block cache
opts.enable_wal          = true;                 // WAL enabled (default)
opts.buffered_wal        = false;                // write(2) per op for SIGKILL safety (default)
opts.sync_wal            = false;                // set true for fdatasync on every write

std::unique_ptr<aether::AetherDB> db;
aether::Status s = aether::AetherDB::Open("/var/lib/myapp/aether", opts, &db);
if (!s.ok()) {
    // Handle error (e.g., invalid options, permission error, manifest corruption, or S3 failure)
}
```

### Validation & Lifecycle Rules
- `AetherDB::Open` creates `db_dir` if it does not exist, loads the latest manifest (failing closed on non-`NotFound` S3/IO errors), cleans up orphaned local SSTables, and replays any WAL files `>= active_wal_id`.
- `Options` requires `max_levels >= 2` and `level_size_multiplier >= 2`; otherwise `Open` returns `Status::InvalidArgument`.
- `db->Close()` cleanly stops background flush/compaction threads and closes the active WAL. It is also called automatically by `~AetherDB()`.
- **Important**: `Close()` does **not** force-flush the active MemTable — unflushed writes remain durable in the local WAL and are automatically replayed on the next `Open()`. If you are using S3 tiering and want all recent writes persisted into S3 SSTables before terminating an ephemeral node, call `db->Flush(/*wait=*/true)` before `db->Close()`.

### Per-Write Durability Control

```cpp
// Normal write: durable against process crash (SIGKILL) via write(2) to WAL
db->Put("session:42", "active");

// Strict power-loss durability: triggers group-committed fdatasync(2) on the WAL
aether::WriteOptions sync_wo;
sync_wo.sync = true;
db->Put("ledger:tx99", "committed", sync_wo);

// Ephemeral / bulk-load write: skip WAL for maximum ingest speed (flush when done)
aether::WriteOptions nowal_wo;
nowal_wo.disable_wal = true;
db->Put("scratch:1", "payload", nowal_wo);
```

---

## 2. Point Operations (`Put`, `Get`, `Delete`)

Keys and values are arbitrary binary byte sequences (`std::string_view`), ordered lexicographically by unsigned byte value (`memcmp` order).

```cpp
// Insert or overwrite
aether::Status s = db->Put("user:0001", R"({"name":"Ada","role":"admin"})");
assert(s.ok());

// Point lookup
std::string val;
s = db->Get("user:0001", &val);
if (s.ok()) {
    std::cout << "Found: " << val << "\n";
} else if (s.is_not_found()) {
    std::cout << "Key does not exist\n";
} else {
    std::cerr << "Read error: " << s.to_string() << "\n";
}

// Point delete (writes a tombstone; subsequent Get returns Status::NotFound)
s = db->Delete("user:0001");
assert(s.ok());
assert(db->Get("user:0001", &val).is_not_found());
```

### Read Options

```cpp
aether::ReadOptions ro;
ro.verify_checksums = true;  // Enforce hardware CRC32C check on blocks read from disk/S3
ro.fill_cache       = false; // Avoid polluting the S3-FIFO block cache on one-off cold reads
std::string cold_val;
db->Get("archive:2024:001", &cold_val, ro);
```

---

## 3. Atomic Multi-Op Updates (`WriteBatch`)

`WriteBatch` applies any combination of `Put`, `Delete`, `Merge`, and `DeleteRange` atomically. All operations in a batch are written to the WAL in a single record and share a contiguous sequence block guarded by `SafePublishedSeq()`, so concurrent readers and snapshots never observe a partial batch.

```cpp
aether::WriteBatch batch;
batch.Put("account:alice", "900");
batch.Put("account:bob", "1100");
batch.Delete("pending_transfer:771");
batch.DeleteRange("temp:771:", "temp:772:");

aether::WriteOptions wo;
wo.sync = true; // Atomic + fsync'd
aether::Status s = db->Write(batch, wo);
assert(s.ok());

// Reuse the batch buffer for subsequent writes
batch.Clear();
```

---

## 4. High-Throughput Batched Reads (`MultiGet`)

`MultiGet` pins a single `SuperVersion` once for the entire batch, precomputes `FastHash64` + 8-byte big-endian key prefixes + 1-byte SIMD fingerprints (stack-allocated with zero heap allocations for `<= 128` keys), and software-prefetches upcoming keys.

```cpp
std::vector<std::string_view> keys = {
    "user:0001", "user:0002", "user:missing", "user:0004"
};
std::vector<std::string> values;
std::vector<aether::Status> statuses;

db->MultiGet(keys, &values, &statuses);

for (size_t i = 0; i < keys.size(); ++i) {
    if (statuses[i].ok()) {
        std::cout << keys[i] << " = " << values[i] << "\n";
    } else if (statuses[i].is_not_found()) {
        std::cout << keys[i] << " = <not found>\n";
    } else {
        std::cerr << keys[i] << " error: " << statuses[i].to_string() << "\n";
    }
}
```

---

## 5. Range & Prefix Scans (`DBIterator`)

`NewIterator()` returns a zero-copy `std::unique_ptr<aether::DBIterator>` pinned to a consistent point-in-time `SuperVersion` and sequence number. Internally it uses a Loser-Tree K-way `MergingIterator` with `O(1)` shadowed-key skipping and GLORAN `O(log N)` tombstone-swath skipping.

### Full Table Scan

```cpp
auto it = db->NewIterator();
for (it->SeekToFirst(); it->Valid(); it->Next()) {
    std::cout << it->Key() << " => " << it->Value() << "\n";
}
```

### Bounded Prefix Scan

```cpp
const std::string prefix = "order:2026-12:";
aether::ReadOptions ro;
ro.fill_cache = false; // Optional: avoid cache churn during large scans

auto it = db->NewIterator(ro);
for (it->Seek(prefix); it->Valid(); it->Next()) {
    std::string_view k = it->Key();
    if (!k.starts_with(prefix)) break;
    // Process k and it->Value()
}
```

### Half-Open Range Scan `[start, end)`

```cpp
auto it = db->NewIterator();
for (it->Seek("event:00100"); it->Valid() && it->Key() < "event:00200"; it->Next()) {
    // Process key/value in [event:00100, event:00200)
}
```

> **Lifetime Note**: `it->Key()` and `it->Value()` return zero-copy `std::string_view`s that are valid only until the next `Seek`, `SeekToFirst`, `Next`, or destruction of `it`. Copy into a `std::string` if you need to retain the data across iterations.

---

## 6. MVCC Point-in-Time Snapshots

Snapshots provide repeatable, consistent reads across `Get`, `MultiGet`, and `NewIterator` even while concurrent writers modify keys and background compaction runs.

```cpp
// Acquire a consistent snapshot watermark
const aether::Snapshot* snap = db->GetSnapshot();

// Concurrent writes after GetSnapshot() are invisible to this snapshot
db->Put("config:version", "v2");
db->Delete("config:legacy");

aether::ReadOptions snap_ro;
snap_ro.snapshot_seq = snap->seq;

std::string v;
db->Get("config:version", &v, snap_ro); // Still observes "v1"

auto it = db->NewIterator(snap_ro);
for (it->SeekToFirst(); it->Valid(); it->Next()) {
    // Consistent point-in-time scan at snap->seq
}

// Always release snapshots so compaction can reclaim obsolete versions & tombstones
db->ReleaseSnapshot(snap);
```

### Recommended RAII Snapshot Guard

```cpp
struct SnapshotGuard {
    aether::AetherDB* db;
    const aether::Snapshot* snap;
    explicit SnapshotGuard(aether::AetherDB* d) : db(d), snap(d->GetSnapshot()) {}
    ~SnapshotGuard() { db->ReleaseSnapshot(snap); }
    SnapshotGuard(const SnapshotGuard&) = delete;
    SnapshotGuard& operator=(const SnapshotGuard&) = delete;
    aether::ReadOptions ReadOpts() const {
        aether::ReadOptions ro;
        ro.snapshot_seq = snap->seq;
        return ro;
    }
};
```

---

## 7. Fast Bulk Deletion (`DeleteRange` / GLORAN)

`DeleteRange(start_key, end_key)` deletes all keys in the **half-open interval `[start_key, end_key)`** in `O(1)` write time without scanning or emitting individual point tombstones.

```cpp
// Delete every key with prefix "tenant_42:" (since ';' is ASCII ':' + 1)
aether::Status s = db->DeleteRange("tenant_42:", "tenant_42;");
assert(s.ok());

// New writes to the same range after DeleteRange remain visible!
db->Put("tenant_42:new_user", "active");
```

### How GLORAN Accelerates Range Deletes
- When no range deletes exist, point lookups and iterators pay **zero overhead** via an atomic fast-path check.
- When active, point lookups check `max_end_prefix` pruning and stop descending levels as soon as a level's max sequence number is older than the covering range tombstone.
- Iterators jump over entire deleted SSTable blocks and files in `O(log N)` using `SkipRange()`.
- Bottommost compactions automatically garbage-collect range tombstones once no live snapshot or older SSTable needs them.
- If `start_key >= end_key`, `DeleteRange` is a safe no-op returning `Status::OK()`.

---

## 8. Lock-Free Merge Operators (`Merge`)

`Merge(key, delta)` appends a delta without performing a read-modify-write cycle. Deltas are folded lazily on `Get`/`DBIterator` and eagerly during flush and compaction.

### Built-In `Int64AddMergeOperator` (High-Frequency Counters)

```cpp
#include "aether/db.h"
#include "aether/merge_rollup.h"

aether::Options opts;
opts.merge_operator = std::make_shared<aether::Int64AddMergeOperator>();

std::unique_ptr<aether::AetherDB> db;
aether::AetherDB::Open("/tmp/counters_db", opts, &db);

// O(1) lock-free counter increments (no read before write!)
db->Merge("pageviews:/home", aether::Int64AddMergeOperator::Encode(1));
db->Merge("pageviews:/home", aether::Int64AddMergeOperator::Encode(5));
db->Merge("pageviews:/home", aether::Int64AddMergeOperator::Encode(-2));

std::string raw;
if (db->Get("pageviews:/home", &raw).ok()) {
    int64_t total = 0;
    aether::Int64AddMergeOperator::Decode(raw, &total); // total == 4
}
```

### Built-In `StatsRollupMergeOperator` (`count`, `sum`, `min`, `max`)

```cpp
aether::Options opts;
opts.merge_operator = std::make_shared<aether::StatsRollupMergeOperator>();

using Stats = aether::StatsRollupMergeOperator::Stats;
db->Merge("latency:api", aether::StatsRollupMergeOperator::Encode(Stats{1, 120, 120, 120}));
db->Merge("latency:api", aether::StatsRollupMergeOperator::Encode(Stats{1, 80,  80,  80}));
db->Merge("latency:api", aether::StatsRollupMergeOperator::Encode(Stats{1, 250, 250, 250}));

std::string raw;
if (db->Get("latency:api", &raw).ok()) {
    Stats agg{};
    aether::StatsRollupMergeOperator::Decode(raw, &agg);
    // agg.count == 3, agg.sum == 450, agg.min_val == 80, agg.max_val == 250
}
```

### Built-In `StringAppendMergeOperator` (Append-Only Event Lists / Tags)

```cpp
aether::Options opts;
opts.merge_operator = std::make_shared<aether::StringAppendMergeOperator>(',');

db->Put("tags:item42", "electronics");
db->Merge("tags:item42", "featured");
db->Merge("tags:item42", "sale");

std::string val;
db->Get("tags:item42", &val); // "electronics,featured,sale"
```

---

## 9. Compaction-Time Time-Series Rollups

Combine `RollupPolicy` with a `MergeOperator` to automatically downsample fine-grained keys into coarser time buckets during compaction.

`TimeBucketRollupPolicy(min_level, bucket_size, sep)` transforms keys formatted as `<prefix><sep><zero-padded-uint64-timestamp>` by flooring the timestamp to `(ts / bucket_size) * bucket_size` whenever entries compact into `level >= min_level`. Colliding keys are automatically merged using `opts.merge_operator`.

```cpp
aether::Options opts;
opts.merge_operator = std::make_shared<aether::StatsRollupMergeOperator>();
// Floor 1-second metrics into 60-second buckets at Level >= 1
opts.rollup_policy  = std::make_shared<aether::TimeBucketRollupPolicy>(
    /*min_level=*/1, /*bucket_size=*/60, /*sep=*/':');

std::unique_ptr<aether::AetherDB> db;
aether::AetherDB::Open("/tmp/ts_rollup_db", opts, &db);

using Stats = aether::StatsRollupMergeOperator::Stats;
for (uint64_t ts = 1700000040; ts < 1700000100; ++ts) {
    char key[64];
    // Fixed-width zero-padded decimal timestamp preserves lexicographical sort order!
    std::snprintf(key, sizeof(key), "cpu:host1:%020llu", static_cast<unsigned long long>(ts));
    int64_t sample = 40 + static_cast<int64_t>(ts % 30);
    db->Merge(key, aether::StatsRollupMergeOperator::Encode(Stats{1, sample, sample, sample}));
}

// Compact to L1+: keys in [1700000040..1700000099] fold into
// "cpu:host1:00000000001700000040" (or the 60s aligned floor 1700000040 -> 1700000040)
db->CompactAll();
```

> **Key Formatting Tip**: Always zero-pad numeric timestamps to a fixed width (up to 20 digits, e.g., `%020llu` or `%010llu`). `TimeBucketRollupPolicy` preserves the input timestamp's digit width and relies on monotonic lexicographic key ordering.

---

## 10. Writing Custom `MergeOperator` and `RollupPolicy`

### Custom `MergeOperator` (Max-Value Watermark Example)

```cpp
class MaxInt64MergeOperator final : public aether::MergeOperator {
public:
    const char* Name() const override { return "MaxInt64MergeOperator"; }

    bool FullMerge(std::string_view /*key*/,
                   const std::string_view* existing_value,
                   const std::vector<std::string_view>& operands_oldest_first,
                   std::string* new_value) const override {
        bool has_val = false;
        int64_t best = 0;
        if (existing_value) {
            if (!aether::Int64AddMergeOperator::Decode(*existing_value, &best)) return false;
            has_val = true;
        }
        for (auto op : operands_oldest_first) {
            int64_t v = 0;
            if (!aether::Int64AddMergeOperator::Decode(op, &v)) return false;
            best = has_val ? std::max(best, v) : v;
            has_val = true;
        }
        if (!has_val) return false;
        *new_value = aether::Int64AddMergeOperator::Encode(best);
        return true;
    }

    bool PartialMerge(std::string_view /*key*/,
                      std::string_view left_operand,
                      std::string_view right_operand,
                      std::string* new_operand) const override {
        int64_t a = 0, b = 0;
        if (!aether::Int64AddMergeOperator::Decode(left_operand, &a) ||
            !aether::Int64AddMergeOperator::Decode(right_operand, &b)) {
            return false;
        }
        *new_operand = aether::Int64AddMergeOperator::Encode(std::max(a, b));
        return true;
    }
};
```

### Custom `RollupPolicy`

Implement `RollupPolicy::TransformKey(uint32_t target_level, std::string_view key, std::string* rolled_key_out)`:
- Return `true` and write the rewritten key to `*rolled_key_out` if `key` should be rolled up at `target_level`.
- Return `false` to leave `key` untouched.
- **Invariant**: `TransformKey` should be order-preserving (monotonically non-decreasing on keys of the same prefix) so compaction output remains strictly sorted.

---

## 11. Concurrency & Thread Safety

- **`AetherDB` is fully thread-safe**: concurrent calls to `Put`, `Delete`, `Merge`, `DeleteRange`, `Write`, `Get`, `MultiGet`, `NewIterator`, `GetSnapshot`, `ReleaseSnapshot`, `Flush`, `CompactAll`, `EvictAllLocalSstsToS3`, and `GetMetrics` may run simultaneously from arbitrary threads without external locking.
- **Readers are lock-free on the hot path**: `Get` and `MultiGet` use 64 cache-line-isolated `ReaderSlot` guards, Optimistic Lock Coupling (OLC) B+Tree reads in the MemTable, and lock-free S3-FIFO block cache probes with a per-thread 256-slot L1 TLB.
- **Writers scale concurrently**: the OLC B+Tree MemTable supports concurrent writers, and the WAL uses a spin-coalesced `writev(2)` group-commit queue.
- **`DBIterator` and `WriteBatch` are NOT thread-safe**: use one `DBIterator` or `WriteBatch` per thread (or synchronize externally).
- **Shutdown**: join all worker threads using `db` before calling `db->Close()` or destroying `db`.

---

## 12. Observability & Live Metrics

`db->GetMetrics()` returns a `const Metrics&` backed by 64 cache-line-padded thread-local shards (zero lock overhead on hot paths):

```cpp
const auto& m = db->GetMetrics();
std::cout << "Puts:             " << m.TotalPuts() << "\n"
          << "Gets:             " << m.TotalGets() << "\n"
          << "Get Hits:         " << m.TotalGetHits() << "\n"
          << "Cache Hits:       " << m.TotalCacheHits() << "\n"
          << "Filter Rejects:   " << m.TotalFilterRejects() << "\n"
          << "Range Deletes:    " << m.range_deletes.load() << "\n"
          << "Flushes:          " << m.flushes.load() << "\n"
          << "Compactions:      " << m.compactions.load() << "\n"
          << "Trivial Moves:    " << m.trivial_moves.load() << "\n"
          << "Rollups Folded:   " << m.rollups_folded.load() << "\n"
          << "SST Bytes Total:  " << db->TotalSstBytes() << "\n"
          << "Local Cache SSTs: " << db->LocalCachedSstBytes() << "\n"
          << "S3 Uploads:       " << m.s3_uploads.load() << "\n"
          << "S3 Range Reads:   " << m.s3_range_reads.load() << "\n"
          << "S3 Bytes Fetched: " << m.s3_bytes_fetched.load() << "\n"
          << "Local Evictions:  " << m.local_sst_evictions.load() << "\n"
          << "Write Stalls:     " << m.write_stalls.load() << "\n"
          << "Manifest Epoch:   " << db->ManifestEpoch() << "\n"
          << "L0 Files:         " << db->NumFilesAtLevel(0) << "\n";
```
