#include <cstdlib>
#define CHECK(cond) do { if (!(cond)) { std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond << "\n"; std::abort(); } } while(0)

#include <cstdio>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "aether/db.h"
#include "aether/manifest.h"
#include "aether/object_store.h"

namespace fs = std::filesystem;
using namespace aether;

int main() {
    std::cout << "[TEST] S3 Infinite Storage E2E (Real HTTP/1.1 + AWS SigV4 + Eviction + Cold Recovery + Fencing)...\n";
    std::string s3_dir = "/tmp/aether_s3_server_store";
    std::string db_dir = "/tmp/aether_s3_local_cache";
    fs::remove_all(s3_dir);
    fs::remove_all(db_dir);

    LocalS3Server server(s3_dir, "testkey", "testsecret", "us-east-1", /*verify_sigv4=*/true);
    CHECK(server.Start(0).ok());
    std::cout << "  Started LocalS3Server at " << server.Endpoint() << "\n";

    Options opts;
    opts.memtable_size_bytes = 256 * 1024;
    opts.l0_compaction_trigger = 3;
    opts.target_file_size_base = 256 * 1024;
    opts.block_size_bytes = 4096;
    opts.block_cache_bytes = 1024 * 1024;
    opts.s3.enabled = true;
    opts.s3.endpoint = server.Endpoint();
    opts.s3.bucket = "infinite-bucket";
    opts.s3.prefix = "prod-cluster-1/";
    opts.s3.region = "us-east-1";
    opts.s3.access_key = "testkey";
    opts.s3.secret_key = "testsecret";
    opts.s3.local_cache_budget_bytes = 128 * 1024; // Tiny 128 KiB local disk budget -> forces S3 eviction!
    opts.s3.range_prefetch_blocks = 4;

    constexpr int kNumKeys = 8000;
    {
        std::unique_ptr<AetherDB> db;
        CHECK(AetherDB::Open(db_dir, opts, &db).ok());

        for (int i = 0; i < kNumKeys; ++i) {
            char k[32], v[128];
            std::snprintf(k, sizeof(k), "s3key_%08d", i);
            std::snprintf(v, sizeof(v), "infinite_s3_payload_%08d_0123456789abcdef", i);
            CHECK(db->Put(k, v).ok());
        }
        CHECK(db->CompactAll().ok());

        std::cout << "  Uploaded SSTs to S3: " << db->GetMetrics().s3_uploads.load()
                  << ", Local eviction count: " << db->GetMetrics().local_sst_evictions.load()
                  << ", Local cached bytes: " << db->LocalCachedSstBytes() << "\n";
        CHECK(db->GetMetrics().s3_uploads.load() > 0);

        // Force-evict ALL local SSTs to test 100% S3-only cold reads via HTTP Range-GET!
        db->EvictAllLocalSstsToS3();
        CHECK(db->LocalCachedSstBytes() == 0);

        uint64_t range_before = server.RangeReadCount();
        std::string val;
        for (int i = 0; i < kNumKeys; i += 13) {
            char k[32], v[128];
            std::snprintf(k, sizeof(k), "s3key_%08d", i);
            std::snprintf(v, sizeof(v), "infinite_s3_payload_%08d_0123456789abcdef", i);
            CHECK(db->Get(k, &val).ok());
            CHECK(val == v);
        }
        uint64_t range_after = server.RangeReadCount();
        std::cout << "  Cold S3 point reads succeeded via " << (range_after - range_before) << " HTTP Range-GETs!\n";
        CHECK(range_after > range_before);

        // Range scan directly from S3 with speculative block prefetching!
        auto it = db->NewIterator();
        it->Seek("s3key_00001000");
        int scanned = 0;
        while (it->Valid() && scanned < 500) {
            char k[32];
            std::snprintf(k, sizeof(k), "s3key_%08d", 1000 + scanned);
            CHECK(it->Key() == k);
            ++scanned;
            it->Next();
        }
        CHECK(scanned == 500);
        CHECK(db->Close().ok());
    }

    // COMPLETE LOCAL DISK WIPE -> Cold-start recovery directly from S3!
    std::cout << "  Wiping local disk completely (" << db_dir << ") and cold-starting from S3...\n";
    fs::remove_all(db_dir);
    {
        std::unique_ptr<AetherDB> db;
        CHECK(AetherDB::Open(db_dir, opts, &db).ok());
        CHECK(db->LocalCachedSstBytes() == 0); // SSTs live purely in S3!

        std::string val;
        for (int i = 0; i < kNumKeys; i += 29) {
            char k[32], v[128];
            std::snprintf(k, sizeof(k), "s3key_%08d", i);
            std::snprintf(v, sizeof(v), "infinite_s3_payload_%08d_0123456789abcdef", i);
            CHECK(db->Get(k, &val).ok());
            CHECK(val == v);
        }

        // Verify Fenced Manifest CAS (If-None-Match: *) rejects stale epoch overwrite!
        auto store = std::make_shared<S3HttpObjectStore>(opts.s3);
        ManifestManager stale_mgr(db_dir, store);
        ManifestState stale{};
        stale.epoch = db->ManifestEpoch() - 1; // Trying to commit an already-taken epoch!
        Status fence_st = stale_mgr.Commit(&stale);
        CHECK(fence_st.is_fenced());
        std::cout << "  Manifest CAS Fencing verified: stale writer rejected with " << fence_st.to_string() << "\n";

        CHECK(db->Close().ok());
    }

    server.Stop();
    fs::remove_all(s3_dir);
    fs::remove_all(db_dir);
    std::cout << "ALL S3 INFINITE STORAGE E2E TESTS PASSED!\n";
    return 0;
}
