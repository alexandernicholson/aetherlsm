# S3 Infinite Storage & Cloud Tiering Guide

AetherLSM natively tiers immutable SSTables and fenced epoch manifests to S3-compatible object storage, allowing datasets to scale far beyond local NVMe capacity while keeping hot working sets cached in RAM (S3-FIFO block cache) and on local SSD.

---

## 1. How S3 Tiering Works

1. **Flush & Compaction Upload**: Every newly flushed L0 SSTable or compacted L1+ SSTable is uploaded to S3 (`<prefix>sst/%012llu.sst`) before the new manifest epoch is committed.
2. **Fenced Manifest CAS**: Each manifest update commits the next monotonically increasing epoch (`<prefix>manifest/%020llu.bin`) using conditional S3 `PUT` with `If-None-Match: *`. Each `ManifestManager` instance generates a unique 64-bit `writer_id` for retry idempotency; if another writer already claimed that epoch, `Commit` returns `Status::Fenced`.
3. **Bounded Local Disk Cache & LRU Eviction**: When `S3Config::local_cache_budget_bytes > 0`, `TierManager` automatically evicts the coldest local SSTable files that are safely persisted in S3 (`local_sst_evictions` metric).
4. **On-Demand HTTP `206` Byte-Range Fault-In**: Reads against evicted/cold SSTables keep the lightweight SSTable footer, index, and Bloom/Ribbon filter in memory and fetch only the exact compressed data block via HTTP `Range: bytes=start-end` (`s3_range_reads` metric), populating the 64-sharded S3-FIFO block cache.
5. **Speculative Iterator Prefetching**: `DBIterator` scans over cold S3 SSTables coalesce `S3Config::range_prefetch_blocks` adjacent blocks per HTTP Range-GET (override per scan via `ReadOptions::bypass_s3_prefetch = true`).
6. **Safe Deferred Deletion**: Obsolete SSTables replaced by compaction are unlinked locally and deleted from S3 only when the last pinned `SuperVersion` / `DBIterator` referencing that `SSTableReader` releases its `std::shared_ptr`, eliminating 404/UAF races during concurrent scans.

---

## 2. Configuring S3 Tiering

### Connecting to MinIO / SeaweedFS / S3-Compatible HTTP Endpoints

```cpp
#include "aether/db.h"

aether::Options opts;
opts.memtable_size_bytes = 64ULL * 1024 * 1024;
opts.block_cache_bytes   = 512ULL * 1024 * 1024;

opts.s3.enabled                  = true;
opts.s3.endpoint                 = "http://10.0.1.25:9000"; // HTTP/1.1 endpoint
opts.s3.bucket                   = "aether-prod";
opts.s3.prefix                   = "cluster-us-east/shard-01/";
opts.s3.region                   = "us-east-1";
opts.s3.access_key               = std::getenv("S3_ACCESS_KEY");
opts.s3.secret_key               = std::getenv("S3_SECRET_KEY");
opts.s3.local_cache_budget_bytes = 20ULL * 1024 * 1024 * 1024; // 20 GiB local NVMe cache
opts.s3.sync_upload              = true;
opts.s3.range_prefetch_blocks    = 4;

std::unique_ptr<aether::AetherDB> db;
aether::Status s = aether::AetherDB::Open("/mnt/nvme/aether_cache", opts, &db);
```

> **HTTP vs. HTTPS Note**: The built-in `S3HttpObjectStore` implements a zero-dependency keep-alive HTTP/1.1 + AWS SigV4 client (`http://...`, e.g., MinIO, SeaweedFS, LocalStack, sidecar TLS proxy, or embedded `LocalS3Server`). Passing an `https://` endpoint to `S3HttpObjectStore` returns `Status::InvalidArgument` (fail-closed). For direct HTTPS AWS S3, GCS, or Azure Blob Storage without a local TLS sidecar, supply a custom `ObjectStore` via `opts.s3.custom_store` (see Section 5 below).

---

## 3. Embedded `LocalS3Server` for Development, Testing & Benchmarks

AetherLSM includes an embedded multi-threaded HTTP/1.1 S3 server (`aether::LocalS3Server`) with real AWS SigV4 signature verification, HTTP `206` range reads, `ListObjectsV2` pagination, and `If-None-Match: *` conditional puts:

```cpp
#include "aether/db.h"
#include "aether/object_store.h"

aether::LocalS3Server server(
    "/tmp/local_s3_backing",
    /*access_key=*/"devkey",
    /*secret_key=*/"devsecret",
    /*region=*/"us-east-1",
    /*verify_sigv4=*/true);

aether::Status s = server.Start(/*port=*/0); // 0 = ephemeral OS port
assert(s.ok());

aether::Options opts;
opts.s3.enabled                  = true;
opts.s3.endpoint                 = server.Endpoint();
opts.s3.bucket                   = "dev-bucket";
opts.s3.prefix                   = "app/";
opts.s3.access_key               = "devkey";
opts.s3.secret_key               = "devsecret";
opts.s3.local_cache_budget_bytes = 1ULL * 1024 * 1024; // 1 MiB local cap

std::unique_ptr<aether::AetherDB> db;
aether::AetherDB::Open("/tmp/aether_local", opts, &db);
```

---

## 4. Cold-Start Recovery & Eviction Patterns

### Clean Handover / Ephemeral Node Shutdown
Because `AetherDB::Close()` preserves unflushed MemTable writes in the **local** WAL (rather than forcing a flush), always flush before shutting down an ephemeral node whose local disk will be discarded:

```cpp
// Ensure all MemTable writes are flushed into S3 SSTables and committed to the S3 manifest
aether::Status s = db->Flush(/*wait=*/true);
assert(s.ok());
db->Close();
```

### Cold-Start Recovery on a Fresh Node (Zero Local State)
When a replacement node starts with an empty local directory pointing to the same `S3Config` (`endpoint`, `bucket`, `prefix`):

```cpp
std::unique_ptr<aether::AetherDB> recovered_db;
aether::Status s = aether::AetherDB::Open("/mnt/fresh_nvme/aether_cache", opts, &recovered_db);
assert(s.ok());
// LocalCachedSstBytes() == 0; SSTable metadata/filters are loaded directly from S3,
// and data blocks fault in lazily on demand via HTTP Range-GETs!
```

### Manual Local Eviction (Testing or Disk Pressure Relief)

```cpp
// Immediately evict all S3-backed local SSTables and invalidate their cached blocks
size_t evicted = db->EvictAllLocalSstsToS3();
// db->LocalCachedSstBytes() is now 0; reads continue seamlessly from S3.
```

---

## 5. Plugging In a Custom `ObjectStore` (HTTPS / AWS SDK / GCS / Azure)

Implement `aether::ObjectStore` and assign it to `opts.s3.custom_store` (with `opts.s3.enabled = true`):

```cpp
class MyHttpsS3Store final : public aether::ObjectStore {
public:
    aether::Status PutObject(const std::string& key, std::string_view data,
                             bool if_none_match = false) override {
        // Upload object; if if_none_match == true and key already exists,
        // return Status::AlreadyExists("precondition failed") so ManifestManager fencing works!
    }
    aether::Status GetObject(const std::string& key, std::string* out) override { /* ... */ }
    aether::Status GetRange(const std::string& key, uint64_t offset, size_t length,
                            std::string* out) override { /* ... */ }
    aether::Status HeadObject(const std::string& key, uint64_t* size_out) override { /* ... */ }
    aether::Status DeleteObject(const std::string& key) override { /* ... */ }
    aether::Status ListPrefix(const std::string& prefix,
                              std::vector<std::string>* keys_out) override { /* ... */ }
};

aether::Options opts;
opts.s3.enabled      = true;
opts.s3.custom_store = std::make_shared<MyHttpsS3Store>(/*...*/);
```

> **Fencing Contract**: For single-writer CAS safety, `PutObject(..., if_none_match = true)` **must** return `Status::AlreadyExists` if the object already exists (matching HTTP `412 Precondition Failed` on S3 `If-None-Match: *`). `ManifestManager` interprets `AlreadyExists` from a different `writer_id` as `Status::Fenced`.

---

## 6. Storage Layout Reference

### Local Directory (`db_dir`)
```text
<db_dir>/
├── MANIFEST.current         # Atomically renamed + directory-fsynced local manifest mirror
├── wal_000000000001.log     # Active / un-flushed Write-Ahead Logs (CRC32C framed)
└── sst_000000000001.sst     # Locally cached SSTables (subject to local_cache_budget_bytes)
```

### S3 Bucket (`<bucket>/<prefix>`)
```text
<bucket>/<prefix>
├── manifest/
│   ├── 00000000000000000001.bin   # Immutable epoch manifests (If-None-Match: * fenced)
│   └── 00000000000000000002.bin
└── sst/
    ├── 00000000000000000001.sst   # Immutable SSTables (range-readable via HTTP 206)
    └── 00000000000000000002.sst
```
