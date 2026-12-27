// Basic usage example for AetherLSM:
// Covers Open/Close, Put/Get/Delete, atomic WriteBatch, MultiGet,
// prefix/range scans (DBIterator), MVCC Snapshots, DeleteRange (GLORAN), and Metrics.

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "aether/db.h"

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
    const std::string db_dir = "/tmp/aether_example_basic";
    fs::remove_all(db_dir);

    aether::Options opts;
    opts.memtable_size_bytes = 8ULL * 1024 * 1024;
    opts.block_cache_bytes   = 16ULL * 1024 * 1024;
    opts.enable_wal          = true;
    opts.buffered_wal        = false; // write(2) per op for SIGKILL durability

    std::unique_ptr<aether::AetherDB> db;
    MustOk(aether::AetherDB::Open(db_dir, opts, &db), "Open");

    // 1. Point Put / Get / Delete
    MustOk(db->Put("user:0001", R"({"name":"Ada","role":"admin"})"), "Put user:0001");
    MustOk(db->Put("user:0002", R"({"name":"Grace","role":"engineer"})"), "Put user:0002");

    std::string val;
    MustOk(db->Get("user:0001", &val), "Get user:0001");
    std::cout << "[1] Point Get: user:0001 => " << val << "\n";

    // 2. Atomic WriteBatch (Put + Delete committed as one contiguous sequence block)
    aether::WriteBatch batch;
    batch.Put("user:0003", R"({"name":"Linus","role":"maintainer"})");
    batch.Put("user:0004", R"({"name":"Ken","role":"architect"})");
    batch.Put("order:1001", "status=paid");
    batch.Put("order:1002", "status=shipped");
    batch.Delete("user:0002");

    aether::WriteOptions sync_wo;
    sync_wo.sync = true; // Group-committed fdatasync
    MustOk(db->Write(batch, sync_wo), "WriteBatch");

    // 3. High-throughput MultiGet (zero heap alloc for <= 128 keys)
    std::vector<std::string_view> lookup_keys = {"user:0001", "user:0002", "user:0003", "user:9999"};
    std::vector<std::string> values;
    std::vector<aether::Status> statuses;
    db->MultiGet(lookup_keys, &values, &statuses);

    std::cout << "[2] MultiGet results:\n";
    for (size_t i = 0; i < lookup_keys.size(); ++i) {
        std::cout << "    " << lookup_keys[i] << " => "
                  << (statuses[i].ok() ? values[i] : statuses[i].to_string()) << "\n";
    }
    Check(statuses[0].ok(), "user:0001 should exist");
    Check(statuses[1].is_not_found(), "user:0002 should be deleted");
    Check(statuses[2].ok(), "user:0003 should exist");
    Check(statuses[3].is_not_found(), "user:9999 should be missing");

    // 4. MVCC Point-in-Time Snapshot
    const aether::Snapshot* snap = db->GetSnapshot();

    // Concurrent update & delete after snapshot should NOT affect snapshot reads
    MustOk(db->Put("user:0001", R"({"name":"Ada","role":"founder"})"), "Overwrite user:0001");
    MustOk(db->Delete("user:0004"), "Delete user:0004");

    aether::ReadOptions snap_ro;
    snap_ro.snapshot_seq = snap->seq;

    std::string old_val, new_val;
    MustOk(db->Get("user:0001", &old_val, snap_ro), "Snapshot Get");
    MustOk(db->Get("user:0001", &new_val), "Latest Get");
    std::cout << "[3] MVCC Snapshot: old=" << old_val << " | latest=" << new_val << "\n";
    Check(old_val != new_val, "snapshot must isolate concurrent overwrite");

    // 5. Ordered Prefix Scan via DBIterator (using snapshot)
    std::cout << "[4] Prefix scan 'user:' at snapshot:\n";
    int snap_users = 0;
    {
        auto it = db->NewIterator(snap_ro);
        for (it->Seek("user:"); it->Valid() && it->Key().starts_with("user:"); it->Next()) {
            std::cout << "    " << it->Key() << " => " << it->Value() << "\n";
            ++snap_users;
        }
    }
    Check(snap_users == 3, "snapshot should see 3 users");

    // Release snapshot so compaction can reclaim obsolete versions
    db->ReleaseSnapshot(snap);

    // 6. O(1) Half-Open Bulk Range Delete [start, end) via GLORAN
    MustOk(db->DeleteRange("order:", "order;"), "DeleteRange order:*");
    Check(db->Get("order:1001", &val).is_not_found(), "order:1001 range-deleted");
    Check(db->Get("order:1002", &val).is_not_found(), "order:1002 range-deleted");

    // Writes to the same range AFTER DeleteRange are visible
    MustOk(db->Put("order:1003", "status=new"), "Put order:1003");
    MustOk(db->Get("order:1003", &val), "Get order:1003");
    Check(val == "status=new", "order:1003 post-range-delete value");
    std::cout << "[5] DeleteRange verified; post-delete write order:1003 => " << val << "\n";

    // 7. Flush & Live Metrics
    MustOk(db->Flush(/*wait=*/true), "Flush");
    const auto& m = db->GetMetrics();
    std::cout << "[6] Metrics: puts=" << m.TotalPuts()
              << ", gets=" << m.TotalGets()
              << ", get_hits=" << m.TotalGetHits()
              << ", range_deletes=" << m.range_deletes.load()
              << ", flushes=" << m.flushes.load()
              << ", l0_files=" << db->NumFilesAtLevel(0)
              << ", sst_bytes=" << db->TotalSstBytes() << "\n";

    MustOk(db->Close(), "Close");
    fs::remove_all(db_dir);
    std::cout << "example_basic_usage PASSED!\n";
    return 0;
}
