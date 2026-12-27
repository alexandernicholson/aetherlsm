#include <cstdlib>
#define CHECK(cond) do { if (!(cond)) { std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond << "\n"; std::abort(); } } while(0)

#include <cstdio>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "aether/db.h"
#include "aether/merge_rollup.h"

namespace fs = std::filesystem;
using namespace aether;

static void TestCrudSnapshotsAndRecovery() {
    std::cout << "[TEST] CRUD, MVCC Snapshots, Compaction, and WAL Crash Recovery...\n";
    std::string dir = "/tmp/aether_integ_crud";
    fs::remove_all(dir);

    Options opts;
    opts.memtable_size_bytes = 512 * 1024; // Small memtable to trigger flushes & compactions
    opts.l0_compaction_trigger = 3;
    opts.l1_max_bytes = 2 * 1024 * 1024;
    opts.target_file_size_base = 512 * 1024;

    {
        std::unique_ptr<AetherDB> db;
        CHECK(AetherDB::Open(dir, opts, &db).ok());

        for (int i = 0; i < 10000; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "val_v1_%06d", i);
            CHECK(db->Put(k, v).ok());
        }

        // Take MVCC snapshot before updates/deletes
        const Snapshot* snap1 = db->GetSnapshot();

        // Update first 5000, delete next 2000
        for (int i = 0; i < 5000; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "val_v2_%06d", i);
            CHECK(db->Put(k, v).ok());
        }
        for (int i = 5000; i < 7000; ++i) {
            char k[32];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            CHECK(db->Delete(k).ok());
        }

        // Force flush + compact while snapshot is alive!
        CHECK(db->CompactAll().ok());

        // Verify snapshot STILL sees v1 for all 10000 keys!
        ReadOptions snap_ro;
        snap_ro.snapshot_seq = snap1->seq;
        std::string val;
        for (int i = 0; i < 10000; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "val_v1_%06d", i);
            CHECK(db->Get(k, &val, snap_ro).ok());
            CHECK(val == v);
        }

        // Verify latest view sees v2, deleted, v1
        for (int i = 0; i < 5000; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "val_v2_%06d", i);
            CHECK(db->Get(k, &val).ok() && val == v);
        }
        for (int i = 5000; i < 7000; ++i) {
            char k[32];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            CHECK(db->Get(k, &val).is_not_found());
        }
        for (int i = 7000; i < 10000; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "val_v1_%06d", i);
            CHECK(db->Get(k, &val).ok() && val == v);
        }

        db->ReleaseSnapshot(snap1);

        // Write unflushed WAL entries and close cleanly (reopened via WAL replay!)
        for (int i = 10000; i < 10500; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "wal_only_%06d", i);
            CHECK(db->Put(k, v).ok());
        }
        CHECK(db->Close().ok());
    }

    // Reopen and verify manifest + WAL crash recovery!
    {
        std::unique_ptr<AetherDB> db;
        CHECK(AetherDB::Open(dir, opts, &db).ok());
        std::string val;
        CHECK(db->Get("key_000100", &val).ok() && val == "val_v2_000100");
        CHECK(db->Get("key_005500", &val).is_not_found());
        CHECK(db->Get("key_008500", &val).ok() && val == "val_v1_008500");
        for (int i = 10000; i < 10500; ++i) {
            char k[32], v[64];
            std::snprintf(k, sizeof(k), "key_%06d", i);
            std::snprintf(v, sizeof(v), "wal_only_%06d", i);
            CHECK(db->Get(k, &val).ok() && val == v);
        }
        CHECK(db->Close().ok());
    }
    fs::remove_all(dir);
}

static void TestRangeDeleteAndRollups() {
    std::cout << "[TEST] GLORAN Range Delete + MergeOperator + Compaction-Time Rollups...\n";
    std::string dir = "/tmp/aether_integ_rollup";
    fs::remove_all(dir);

    Options opts;
    opts.memtable_size_bytes = 256 * 1024;
    opts.merge_operator = std::make_shared<Int64AddMergeOperator>();
    opts.rollup_policy = std::make_shared<TimeBucketRollupPolicy>(1, 60);

    std::unique_ptr<AetherDB> db;
    CHECK(AetherDB::Open(dir, opts, &db).ok());

    // 1. Insert 600 fine-grained 1-second timestamps (10 buckets of 60s), each with value = 1
    for (int ts = 0; ts < 600; ++ts) {
        char k[64];
        std::snprintf(k, sizeof(k), "metric:%020d", ts);
        CHECK(db->Merge(k, Int64AddMergeOperator::Encode(1)).ok());
        CHECK(db->Merge(k, Int64AddMergeOperator::Encode(2)).ok()); // each second = 3
    }

    // Before compaction, fine-grained key reads 3!
    std::string val;
    CHECK(db->Get("metric:00000000000000000005", &val).ok());
    int64_t decoded = 0;
    CHECK(Int64AddMergeOperator::Decode(val, &decoded) && decoded == 3);

    // Compact to L1 -> triggers TimeBucketRollupPolicy(min_level=1, bucket=60)!
    // 600 keys collapse into 10 rolled-up bucket keys, each summing 60 * 3 = 180!
    CHECK(db->CompactAll().ok());

    auto it = db->NewIterator();
    it->SeekToFirst();
    int bucket_count = 0;
    while (it->Valid()) {
        CHECK(Int64AddMergeOperator::Decode(it->Value(), &decoded));
        CHECK(decoded == 180);
        ++bucket_count;
        it->Next();
    }
    CHECK(bucket_count == 10);

    // 2. Test GLORAN range delete + re-insert inside deleted range
    for (int i = 0; i < 1000; ++i) {
        char k[32];
        std::snprintf(k, sizeof(k), "r_%06d", i);
        CHECK(db->Put(k, Int64AddMergeOperator::Encode(i)).ok());
    }
    CHECK(db->Flush(true).ok());
    CHECK(db->DeleteRange("r_000100", "r_000900").ok());
    // Re-insert one key inside deleted range AFTER range delete!
    CHECK(db->Put("r_000500", Int64AddMergeOperator::Encode(99999)).ok());

    CHECK(db->Get("r_000099", &val).ok());
    CHECK(db->Get("r_000100", &val).is_not_found());
    CHECK(db->Get("r_000500", &val).ok());
    CHECK(Int64AddMergeOperator::Decode(val, &decoded) && decoded == 99999);
    CHECK(db->Get("r_000899", &val).is_not_found());
    CHECK(db->Get("r_000900", &val).ok());

    // Verify range scan matches exact live keys
    auto sit = db->NewIterator();
    sit->Seek("r_");
    int live = 0;
    while (sit->Valid() && sit->Key().rfind("r_", 0) == 0) {
        ++live;
        sit->Next();
    }
    // 0..99 (100) + 500 (1) + 900..999 (100) = 201
    CHECK(live == 201);

    CHECK(db->Close().ok());
    fs::remove_all(dir);
}

static void TestMultiThreadedFuzz() {
    std::cout << "[TEST] 4-Thread Concurrent Read/Write/Merge/Flush Stress...\n";
    std::string dir = "/tmp/aether_integ_mt";
    fs::remove_all(dir);

    Options opts;
    opts.memtable_size_bytes = 1024 * 1024;
    opts.l0_compaction_trigger = 4;
    opts.merge_operator = std::make_shared<Int64AddMergeOperator>();

    std::unique_ptr<AetherDB> db;
    CHECK(AetherDB::Open(dir, opts, &db).ok());

    constexpr int kThreads = 4;
    constexpr int kKeysPerThread = 5000;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kKeysPerThread; ++i) {
                char k[32];
                std::snprintf(k, sizeof(k), "mt_%02d_%06d", t, i);
                CHECK(db->Put(k, Int64AddMergeOperator::Encode(i)).ok());
                if (i % 5 == 0) {
                    CHECK(db->Merge(k, Int64AddMergeOperator::Encode(10)).ok());
                }
                if (i % 10 == 0) {
                    std::string v;
                    CHECK(db->Get(k, &v).ok());
                }
            }
        });
    }
    for (auto& th : threads) th.join();

    // Verify all 20K keys
    std::string val;
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < kKeysPerThread; ++i) {
            char k[32];
            std::snprintf(k, sizeof(k), "mt_%02d_%06d", t, i);
            CHECK(db->Get(k, &val).ok());
            int64_t got = 0;
            CHECK(Int64AddMergeOperator::Decode(val, &got));
            int64_t expected = i + ((i % 5 == 0) ? 10 : 0);
            CHECK(got == expected);
        }
    }

    CHECK(db->Close().ok());
    fs::remove_all(dir);
}

int main() {
    TestCrudSnapshotsAndRecovery();
    TestRangeDeleteAndRollups();
    TestMultiThreadedFuzz();
    std::cout << "ALL INTEGRATION TESTS PASSED!\n";
    return 0;
}
