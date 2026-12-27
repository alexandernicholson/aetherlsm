// S3 Infinite Storage example for AetherLSM:
// Demonstrates starting LocalS3Server (HTTP/1.1 + AWS SigV4), configuring S3 tiering
// with a bounded local disk cache, evicting local SSTables, serving cold point & range
// reads via HTTP 206 byte-range fault-in, and full cold-start recovery after wiping local disk.

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>

#include "aether/db.h"
#include "aether/object_store.h"

namespace fs = std::filesystem;

namespace {

void MustOk(const aether::Status& s, const char* context) {
    if (!s.ok()) {
        std::cerr << "[FATAL] " << context << ": " << s.to_string() << "\n";
        std::abort();
    }
}

void Check(bool cond, const char* msg) {
    if (!cond) {
        std::cerr << "[CHECK FAILED] " << msg << "\n";
        std::abort();
    }
}

} // namespace

int main() {
    const std::string s3_dir = "/tmp/aether_example_s3_store";
    const std::string db_dir = "/tmp/aether_example_s3_local";
    fs::remove_all(s3_dir);
    fs::remove_all(db_dir);

    // 1. Start embedded S3-compatible HTTP/1.1 + SigV4 server (for production, point to MinIO/S3 proxy or custom_store)
    aether::LocalS3Server s3_server(
        s3_dir,
        /*access_key=*/"demo_access",
        /*secret_key=*/"demo_secret",
        /*region=*/"us-east-1",
        /*verify_sigv4=*/true);
    MustOk(s3_server.Start(/*port=*/0), "Start LocalS3Server");
    std::cout << "[1] Started LocalS3Server at " << s3_server.Endpoint() << "\n";

    // 2. Configure AetherDB with S3 tiering and a tight local disk cache cap
    aether::Options opts;
    opts.memtable_size_bytes         = 256 * 1024;
    opts.target_file_size_base       = 256 * 1024;
    opts.block_size_bytes            = 4096;
    opts.block_cache_bytes           = 1024 * 1024;
    opts.s3.enabled                  = true;
    opts.s3.endpoint                 = s3_server.Endpoint();
    opts.s3.bucket                   = "demo-bucket";
    opts.s3.prefix                   = "service-a/shard-0/";
    opts.s3.region                   = "us-east-1";
    opts.s3.access_key               = "demo_access";
    opts.s3.secret_key               = "demo_secret";
    opts.s3.local_cache_budget_bytes = 256 * 1024; // Evict local SSTs past 256 KiB
    opts.s3.sync_upload              = true;
    opts.s3.range_prefetch_blocks    = 4;

    constexpr int kNumKeys = 4000;

    // 3. Write data, flush/compact to S3, evict local SSTables, and read cold from S3
    {
        std::unique_ptr<aether::AetherDB> db;
        MustOk(aether::AetherDB::Open(db_dir, opts, &db), "Open primary DB");

        for (int i = 0; i < kNumKeys; ++i) {
            char k[32], v[96];
            std::snprintf(k, sizeof(k), "doc:%06d", i);
            std::snprintf(v, sizeof(v), "payload_%06d_stored_in_infinite_s3_tier", i);
            MustOk(db->Put(k, v), "Put");
        }

        // Flush + compact ensures all MemTable entries are persisted as S3 SSTables
        MustOk(db->CompactAll(), "CompactAll");
        std::cout << "[2] Uploaded SSTs to S3: " << db->GetMetrics().s3_uploads.load()
                  << ", manifest epoch=" << db->ManifestEpoch()
                  << ", total SST bytes=" << db->TotalSstBytes() << "\n";

        // Evict all local copies to prove 100% cold S3 reads via HTTP Range-GET
        size_t evicted = db->EvictAllLocalSstsToS3();
        Check(db->LocalCachedSstBytes() == 0, "Local SST cache should be 0 after eviction");
        std::cout << "[3] Evicted " << evicted << " local SST(s); local cached bytes="
                  << db->LocalCachedSstBytes() << "\n";

        uint64_t ranges_before = s3_server.RangeReadCount();
        std::string val;
        MustOk(db->Get("doc:002048", &val), "Cold S3 Get");
        Check(val == "payload_002048_stored_in_infinite_s3_tier", "Cold S3 Get value mismatch");
        std::cout << "[4] Cold S3 Get succeeded: doc:002048 => " << val
                  << " (HTTP Range-GETs=" << (s3_server.RangeReadCount() - ranges_before) << ")\n";

        MustOk(db->Close(), "Close primary DB");
    }

    // 4. Simulate complete local disk loss -> cold-start recovery directly from S3
    fs::remove_all(db_dir);
    std::cout << "[5] Wiped local disk (" << db_dir << "); cold-starting from S3...\n";

    {
        std::unique_ptr<aether::AetherDB> recovered;
        MustOk(aether::AetherDB::Open(db_dir, opts, &recovered), "Cold-start Open from S3");
        Check(recovered->LocalCachedSstBytes() == 0, "Cold start should have 0 local SST bytes");

        std::string val;
        MustOk(recovered->Get("doc:000000", &val), "Recovered Get first");
        Check(val == "payload_000000_stored_in_infinite_s3_tier", "Recovered first value");
        MustOk(recovered->Get("doc:003999", &val), "Recovered Get last");
        Check(val == "payload_003999_stored_in_infinite_s3_tier", "Recovered last value");

        // Verify range scan directly over S3 with speculative block prefetching
        auto it = recovered->NewIterator();
        int count = 0;
        for (it->Seek("doc:001000"); it->Valid() && count < 100; it->Next(), ++count) {
            char expected_k[32];
            std::snprintf(expected_k, sizeof(expected_k), "doc:%06d", 1000 + count);
            Check(it->Key() == expected_k, "S3 range scan key order");
        }
        Check(count == 100, "S3 range scan expected 100 keys");
        std::cout << "[6] Cold-start recovery & S3 range scan (100 keys) verified! Total S3 Range-GETs="
                  << s3_server.RangeReadCount() << "\n";

        MustOk(recovered->Close(), "Close recovered DB");
    }

    s3_server.Stop();
    fs::remove_all(s3_dir);
    fs::remove_all(db_dir);
    std::cout << "example_s3_infinite_storage PASSED!\n";
    return 0;
}
