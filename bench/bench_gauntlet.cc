#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "aether/db.h"
#include "aether/merge_rollup.h"
#include "aether/object_store.h"

#ifdef AETHER_HAS_ROCKSDB
#include <rocksdb/cache.h>
#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/merge_operator.h>
#include <rocksdb/table.h>
#endif

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

#define G_CHECK(cond, msg) do { if (!(cond)) { std::cerr << "GAUNTLET CHECK FAILED: " << (msg) << "\n"; std::abort(); } } while(0)

class ZipfGen {
public:
    ZipfGen(uint64_t n, double theta, uint64_t seed) : n_(n), theta_(theta), rng_(seed) {
        alpha_ = 1.0 / (1.0 - theta_);
        zetan_ = Zeta(n_, theta_);
        zeta2_ = Zeta(2, theta_);
        eta_ = (1.0 - std::pow(2.0 / static_cast<double>(n_), 1.0 - theta_)) / (1.0 - zeta2_ / zetan_);
    }
    uint64_t Next() {
        double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng_);
        double uz = u * zetan_;
        if (uz < 1.0) return 0;
        if (uz < 1.0 + std::pow(0.5, theta_)) return 1;
        return static_cast<uint64_t>(static_cast<double>(n_) * std::pow(eta_ * u - eta_ + 1.0, alpha_));
    }
private:
    static double Zeta(uint64_t n, double theta) {
        double s = 0.0;
        for (uint64_t i = 1; i <= n; ++i) s += 1.0 / std::pow(static_cast<double>(i), theta);
        return s;
    }
    uint64_t n_;
    double theta_, alpha_, zetan_, zeta2_, eta_;
    std::mt19937_64 rng_;
};

static std::string GKey(uint64_t id) {
    char buf[24];
    std::snprintf(buf, sizeof(buf), "gkey%012llu", static_cast<unsigned long long>(id));
    return std::string(buf, 16);
}

static std::string CntKey(uint64_t id) {
    char buf[24];
    std::snprintf(buf, sizeof(buf), "cnt_%012llu", static_cast<unsigned long long>(id));
    return std::string(buf, 16);
}

static std::string GVal(uint64_t seed) {
    std::string s(128, 'z');
    for (size_t i = 0; i < 128; ++i) s[i] = static_cast<char>('a' + ((seed + i * 13) % 26));
    return s;
}

struct LatencyStats {
    double ops_sec = 0;
    double p50_us = 0;
    double p99_us = 0;
    double p999_us = 0;
};

static LatencyStats ComputeStats(std::vector<uint64_t>& lat_ns, double elapsed_sec, uint64_t ops) {
    LatencyStats st;
    st.ops_sec = static_cast<double>(ops) / elapsed_sec;
    if (!lat_ns.empty()) {
        std::sort(lat_ns.begin(), lat_ns.end());
        st.p50_us = lat_ns[lat_ns.size() * 50 / 100] / 1000.0;
        st.p99_us = lat_ns[lat_ns.size() * 99 / 100] / 1000.0;
        st.p999_us = lat_ns[std::min(lat_ns.size() - 1, lat_ns.size() * 999 / 1000)] / 1000.0;
    }
    return st;
}

#ifdef AETHER_HAS_ROCKSDB
class RocksInt64Add : public rocksdb::AssociativeMergeOperator {
public:
    bool Merge(const rocksdb::Slice&, const rocksdb::Slice* existing,
               const rocksdb::Slice& value, std::string* new_value, rocksdb::Logger*) const override {
        int64_t a = 0, b = 0;
        if (existing && existing->size() == 8) std::memcpy(&a, existing->data(), 8);
        if (value.size() == 8) std::memcpy(&b, value.data(), 8);
        int64_t sum = a + b;
        new_value->resize(8);
        std::memcpy(new_value->data(), &sum, 8);
        return true;
    }
    const char* Name() const override { return "RocksInt64Add"; }
};
#endif

// ============================================================================
// THE HARDENED GAUNTLET: 6-Stage Extreme Hill-Climbing LSM Benchmark
// - True Zipfian (theta=0.99), in-range odd missing keys probing multi-level Bloom+Ribbon,
//   verified counter rollup sums, verified tombstone-swath scans, tight-cache multi-threaded
//   real HTTP/1.1 SigV4 S3 cold reads, and real concurrent multi-level compaction under burst load!
// ============================================================================
int main() {
    std::cout << "=====================================================================================\n";
    std::cout << "     AETHERLSM HARDENED GAUNTLET — 6-STAGE EXTREME HILL-CLIMBING BENCHMARK\n";
    std::cout << "=====================================================================================\n";

    constexpr uint64_t kKeys = 200000;
    // Even keys are stored; odd keys are strictly INSIDE [min_key, max_key] so Bloom/Ribbon MUST be probed!
    std::vector<std::string> keys(kKeys), miss_keys(kKeys), vals(kKeys);
    for (uint64_t i = 0; i < kKeys; ++i) {
        keys[i] = GKey(i * 2);
        miss_keys[i] = GKey(i * 2 + 1);
        vals[i] = GVal(i);
    }

    constexpr uint64_t kCounters = 10000;
    std::vector<std::string> cnt_keys(kCounters);
    for (uint64_t i = 0; i < kCounters; ++i) cnt_keys[i] = CntKey(i);

    ZipfGen zipf(kKeys, 0.99, 777);
    std::vector<uint64_t> zipf_idx(200000);
    for (size_t i = 0; i < zipf_idx.size(); ++i) zipf_idx[i] = zipf.Next();

    auto run_aether_gauntlet = [&]() {
        std::string dir = "/tmp/aether_gauntlet_aether";
        fs::remove_all(dir);

        aether::Options o;
        o.memtable_size_bytes = 8ULL * 1024 * 1024; // 8 MiB -> forces real flushes & compactions!
        o.l1_max_bytes = 16ULL * 1024 * 1024;       // 16 MiB L1 -> forces L2 with Ribbon filters!
        o.target_file_size_base = 4ULL * 1024 * 1024;
        o.block_size_bytes = 4096;
        o.block_cache_bytes = 32ULL * 1024 * 1024;  // Tight 32 MiB cache
        o.l0_compaction_trigger = 4;
        o.bloom_bits_per_key_l0 = 12;
        o.bloom_bits_per_key_l1 = 10;
        o.use_ribbon_l2_plus = true;
        o.enable_wal = true;
        o.buffered_wal = false;                     // Strict per-op write(2) parity!
        o.l0_compression = aether::CompressionType::kNone;
        o.l1_compression = aether::CompressionType::kLZ4;
        o.deep_compression = aether::CompressionType::kLZ4;
        o.use_mmap_reads = true;
        o.verify_checksums = false;
        o.merge_operator = std::make_shared<aether::Int64AddMergeOperator>();

        std::unique_ptr<aether::AetherDB> db;
        G_CHECK(aether::AetherDB::Open(dir, o, &db).ok(), "Aether open");

        // Preload 200K keys (creates multi-level L0 + L1 + L2 with Ribbon filters!)
        for (uint64_t i = 0; i < kKeys; i += 200) {
            aether::WriteBatch b;
            for (uint64_t j = 0; j < 200 && i + j < kKeys; ++j) b.Put(keys[i + j], vals[i + j]);
            G_CHECK(db->Write(b).ok(), "Aether preload");
        }
        db->Flush(true);

        // STAGE 1: 4-Thread Saturated YCSB Zipfian Mixed (70R / 30W) + Tail Latency
        LatencyStats s1;
        {
            constexpr uint64_t kPerT = 80000;
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        uint64_t id = zipf_idx[(t * 43211 + i) % zipf_idx.size()];
                        auto op0 = Clock::now();
                        if ((i % 10) < 7) {
                            auto st = db->Get(keys[id], &out);
                            G_CHECK(st.ok() && out.size() == 128, "Aether S1 Get");
                        } else {
                            G_CHECK(db->Put(keys[id], vals[(id + i) % kKeys]).ok(), "Aether S1 Put");
                        }
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s1 = ComputeStats(all, sec, 4 * kPerT);
        }

        // STAGE 2: 4-Thread In-Range Negative Lookup Storm (95% missing odd keys probing L0+L1+L2 Bloom+Ribbon!)
        LatencyStats s2;
        {
            constexpr uint64_t kPerT = 120000;
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        auto op0 = Clock::now();
                        if ((i % 20) == 0) {
                            auto st = db->Get(keys[(t * 10000 + i) % kKeys], &out);
                            G_CHECK(st.ok(), "Aether S2 hit");
                        } else {
                            auto st = db->Get(miss_keys[(t * 30000 + i) % kKeys], &out);
                            G_CHECK(st.is_not_found(), "Aether S2 miss");
                        }
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s2 = ComputeStats(all, sec, 4 * kPerT);
        }

        // STAGE 3: 4-Thread Verified Rollup / Counter Merge Storm (separate 8-byte counter keyspace!)
        LatencyStats s3;
        {
            std::string zero = aether::Int64AddMergeOperator::Encode(0);
            std::string one = aether::Int64AddMergeOperator::Encode(1);
            for (uint64_t i = 0; i < kCounters; i += 200) {
                aether::WriteBatch b;
                for (uint64_t j = 0; j < 200 && i + j < kCounters; ++j) b.Put(cnt_keys[i + j], zero);
                G_CHECK(db->Write(b).ok(), "Aether S3 init");
            }
            constexpr uint64_t kPerT = 80000;
            std::atomic<int64_t> total_merges{0};
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    int64_t local_merges = 0;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        uint64_t cid = (t * 2500 + i) % kCounters;
                        auto op0 = Clock::now();
                        if ((i % 50) == 0) {
                            auto st = db->Get(cnt_keys[cid], &out);
                            int64_t v = 0;
                            G_CHECK(st.ok() && aether::Int64AddMergeOperator::Decode(out, &v), "Aether S3 Get verify");
                        } else {
                            G_CHECK(db->Merge(cnt_keys[cid], one).ok(), "Aether S3 Merge");
                            ++local_merges;
                        }
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                    total_merges.fetch_add(local_merges, std::memory_order_relaxed);
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s3 = ComputeStats(all, sec, 4 * kPerT);

            // Verify exact sum across all 10,000 counters!
            int64_t sum = 0;
            std::string out;
            for (uint64_t i = 0; i < kCounters; ++i) {
                G_CHECK(db->Get(cnt_keys[i], &out).ok(), "Aether S3 final sum Get");
                int64_t v = 0;
                G_CHECK(aether::Int64AddMergeOperator::Decode(out, &v), "Aether S3 final sum Decode");
                sum += v;
            }
            G_CHECK(sum == total_merges.load(), "Aether S3 counter total sum mismatch!");
        }

        // STAGE 4: Delete-Flood / 90% Tombstone-Swath Range Scan (verified!)
        LatencyStats s4;
        {
            for (int sw = 0; sw < 18; ++sw) {
                uint64_t st = sw * 10000;
                uint64_t en = st + 9500;
                G_CHECK(db->DeleteRange(keys[st], keys[en]).ok(), "Aether S4 DeleteRange");
            }
            constexpr uint64_t kScans = 2000;
            std::vector<uint64_t> lats;
            lats.reserve(kScans);
            auto t0 = Clock::now();
            for (uint64_t i = 0; i < kScans; ++i) {
                auto op0 = Clock::now();
                auto it = db->NewIterator();
                it->Seek(keys[(i * 97) % (kKeys - 1000)]);
                int got = 0;
                std::string prev;
                while (it->Valid() && got < 25) {
                    auto k = it->Key();
                    if (!prev.empty()) G_CHECK(prev < k, "Aether S4 order");
                    prev.assign(k.data(), k.size());
                    ++got;
                    it->Next();
                }
                G_CHECK(got > 0, "Aether S4 scan empty");
                auto op1 = Clock::now();
                lats.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
            }
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            s4 = ComputeStats(lats, sec, kScans);
        }

        // STAGE 5: Infinite S3-Tiered Eviction & Multi-Threaded Cold Range Fault-In (1 MiB Cache, 60K keys!)
        LatencyStats s5;
        {
            std::string s3_srv_dir = "/tmp/aether_gauntlet_s3srv";
            std::string s3_db_dir = "/tmp/aether_gauntlet_s3db";
            fs::remove_all(s3_srv_dir);
            fs::remove_all(s3_db_dir);

            aether::LocalS3Server srv(s3_srv_dir, "k", "s", "us-east-1", true);
            G_CHECK(srv.Start(0).ok(), "S3Server start");

            aether::Options s3o;
            s3o.memtable_size_bytes = 2ULL * 1024 * 1024;
            s3o.target_file_size_base = 2ULL * 1024 * 1024;
            s3o.block_size_bytes = 4096;
            s3o.block_cache_bytes = 1ULL * 1024 * 1024; // Tight 1 MiB RAM cache forcing real S3 range faults!
            s3o.s3.enabled = true;
            s3o.s3.endpoint = srv.Endpoint();
            s3o.s3.bucket = "gauntlet";
            s3o.s3.access_key = "k";
            s3o.s3.secret_key = "s";
            s3o.s3.local_cache_budget_bytes = 256 * 1024;

            std::unique_ptr<aether::AetherDB> s3db;
            G_CHECK(aether::AetherDB::Open(s3_db_dir, s3o, &s3db).ok(), "S3DB open");
            constexpr uint64_t kS3Keys = 60000;
            for (uint64_t i = 0; i < kS3Keys; i += 200) {
                aether::WriteBatch b;
                for (uint64_t j = 0; j < 200; ++j) b.Put(keys[i + j], vals[i + j]);
                G_CHECK(s3db->Write(b).ok(), "S3DB preload");
            }
            G_CHECK(s3db->CompactAll().ok(), "S3DB compact");
            s3db->EvictAllLocalSstsToS3();
            G_CHECK(s3db->LocalCachedSstBytes() == 0, "S3DB local evicted");

            constexpr uint64_t kPerT = 5000;
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        uint64_t id = zipf_idx[(t * 17000 + i) % zipf_idx.size()] % kS3Keys;
                        auto op0 = Clock::now();
                        auto st = s3db->Get(keys[id], &out);
                        G_CHECK(st.ok() && out.size() == 128, "S3DB cold Get verify");
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            G_CHECK(srv.RangeReadCount() > 100, "S3DB must have performed real HTTP Range-GETs");
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s5 = ComputeStats(all, sec, 4 * kPerT);
            s3db->Close();
            srv.Stop();
            fs::remove_all(s3_srv_dir);
            fs::remove_all(s3_db_dir);
        }

        // STAGE 6: Real Concurrent Multi-Level Compaction Burst + Foreground Reader P99.9!
        LatencyStats s6;
        {
            uint64_t comp_before = db->GetMetrics().compactions.load();
            std::atomic<bool> ingest_done{false};
            auto t0 = Clock::now();

            std::thread writer([&]() {
                // 320K burst keys (~58 MB across 8 MiB MemTables) + explicit flush/compact while readers run!
                for (uint64_t i = 0; i < 320000; i += 100) {
                    aether::WriteBatch b;
                    for (uint64_t j = 0; j < 100; ++j) b.Put(GKey(kKeys * 2 + (i + j) * 2), vals[(i + j) % kKeys]);
                    G_CHECK(db->Write(b).ok(), "Aether S6 burst write");
                }
                G_CHECK(db->CompactAll().ok(), "Aether S6 concurrent compact");
                ingest_done.store(true, std::memory_order_release);
            });

            std::atomic<uint64_t> reads_done{0};
            std::vector<std::vector<uint64_t>> rlats(2);
            std::vector<std::thread> readers;
            for (int r = 0; r < 2; ++r) {
                readers.emplace_back([&, r]() {
                    std::string out;
                    uint64_t i = 0;
                    while (!ingest_done.load(std::memory_order_acquire)) {
                        // Read surviving non-deleted tail keys [180000..199999]
                        uint64_t id = 180000 + ((r * 9973 + i) % 20000);
                        auto op0 = Clock::now();
                        auto st = db->Get(keys[id], &out);
                        G_CHECK(st.ok() && out.size() == 128, "Aether S6 concurrent read");
                        auto op1 = Clock::now();
                        rlats[r].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                        ++i;
                    }
                    reads_done.fetch_add(i, std::memory_order_relaxed);
                });
            }
            writer.join();
            for (auto& rt : readers) rt.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            uint64_t comp_after = db->GetMetrics().compactions.load();
            std::cout << "  [Aether S6] Concurrent compactions executed during burst: " << (comp_after - comp_before) << "\n";
            G_CHECK(comp_after > comp_before, "Aether S6 must execute real concurrent compactions during burst!");
            std::vector<uint64_t> all;
            for (auto& v : rlats) all.insert(all.end(), v.begin(), v.end());
            s6 = ComputeStats(all, sec, reads_done.load());
        }

        db->Close();
        fs::remove_all(dir);
        return std::vector<LatencyStats>{s1, s2, s3, s4, s5, s6};
    };

#ifdef AETHER_HAS_ROCKSDB
    auto run_rocks_gauntlet = [&]() {
        std::string dir = "/tmp/aether_gauntlet_rocks";
        fs::remove_all(dir);

        rocksdb::Options o;
        o.create_if_missing = true;
        o.write_buffer_size = 8ULL * 1024 * 1024;
        o.max_bytes_for_level_base = 16ULL * 1024 * 1024;
        o.target_file_size_base = 4ULL * 1024 * 1024;
        o.max_background_jobs = 3;
        o.compression = rocksdb::kLZ4Compression;
        o.compression_per_level = {rocksdb::kNoCompression, rocksdb::kLZ4Compression, rocksdb::kLZ4Compression};
        o.allow_mmap_reads = true;
        o.merge_operator = std::make_shared<RocksInt64Add>();
        rocksdb::BlockBasedTableOptions to;
        to.block_size = 4096;
        to.block_cache = rocksdb::NewLRUCache(32ULL * 1024 * 1024);
        to.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
        o.table_factory.reset(rocksdb::NewBlockBasedTableFactory(to));

        rocksdb::DB* raw = nullptr;
        G_CHECK(rocksdb::DB::Open(o, dir, &raw).ok(), "RocksDB open");
        std::unique_ptr<rocksdb::DB> db(raw);

        rocksdb::WriteOptions wo;
        rocksdb::ReadOptions ro;
        ro.verify_checksums = false;

        for (uint64_t i = 0; i < kKeys; i += 200) {
            rocksdb::WriteBatch b;
            for (uint64_t j = 0; j < 200 && i + j < kKeys; ++j) b.Put(keys[i + j], vals[i + j]);
            G_CHECK(db->Write(wo, &b).ok(), "Rocks preload");
        }
        db->Flush(rocksdb::FlushOptions());

        // STAGE 1
        LatencyStats s1;
        {
            constexpr uint64_t kPerT = 80000;
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        uint64_t id = zipf_idx[(t * 43211 + i) % zipf_idx.size()];
                        auto op0 = Clock::now();
                        if ((i % 10) < 7) {
                            G_CHECK(db->Get(ro, keys[id], &out).ok() && out.size() == 128, "Rocks S1 Get");
                        } else {
                            G_CHECK(db->Put(wo, keys[id], vals[(id + i) % kKeys]).ok(), "Rocks S1 Put");
                        }
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s1 = ComputeStats(all, sec, 4 * kPerT);
        }

        // STAGE 2
        LatencyStats s2;
        {
            constexpr uint64_t kPerT = 120000;
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        auto op0 = Clock::now();
                        if ((i % 20) == 0) {
                            G_CHECK(db->Get(ro, keys[(t * 10000 + i) % kKeys], &out).ok(), "Rocks S2 hit");
                        } else {
                            G_CHECK(db->Get(ro, miss_keys[(t * 30000 + i) % kKeys], &out).IsNotFound(), "Rocks S2 miss");
                        }
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s2 = ComputeStats(all, sec, 4 * kPerT);
        }

        // STAGE 3
        LatencyStats s3;
        {
            std::string zero = aether::Int64AddMergeOperator::Encode(0);
            std::string one = aether::Int64AddMergeOperator::Encode(1);
            for (uint64_t i = 0; i < kCounters; i += 200) {
                rocksdb::WriteBatch b;
                for (uint64_t j = 0; j < 200 && i + j < kCounters; ++j) b.Put(cnt_keys[i + j], zero);
                G_CHECK(db->Write(wo, &b).ok(), "Rocks S3 init");
            }
            constexpr uint64_t kPerT = 80000;
            std::atomic<int64_t> total_merges{0};
            std::vector<std::vector<uint64_t>> lats(4);
            auto t0 = Clock::now();
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                lats[t].reserve(kPerT);
                ts.emplace_back([&, t]() {
                    std::string out;
                    int64_t local_merges = 0;
                    for (uint64_t i = 0; i < kPerT; ++i) {
                        uint64_t cid = (t * 2500 + i) % kCounters;
                        auto op0 = Clock::now();
                        if ((i % 50) == 0) {
                            G_CHECK(db->Get(ro, cnt_keys[cid], &out).ok() && out.size() == 8, "Rocks S3 Get");
                        } else {
                            G_CHECK(db->Merge(wo, cnt_keys[cid], one).ok(), "Rocks S3 Merge");
                            ++local_merges;
                        }
                        auto op1 = Clock::now();
                        lats[t].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                    }
                    total_merges.fetch_add(local_merges, std::memory_order_relaxed);
                });
            }
            for (auto& th : ts) th.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
            s3 = ComputeStats(all, sec, 4 * kPerT);
        }

        // STAGE 4
        LatencyStats s4;
        {
            for (int sw = 0; sw < 18; ++sw) {
                uint64_t st = sw * 10000;
                uint64_t en = st + 9500;
                G_CHECK(db->DeleteRange(wo, db->DefaultColumnFamily(), keys[st], keys[en]).ok(), "Rocks S4 DeleteRange");
            }
            constexpr uint64_t kScans = 2000;
            std::vector<uint64_t> lats;
            lats.reserve(kScans);
            auto t0 = Clock::now();
            for (uint64_t i = 0; i < kScans; ++i) {
                auto op0 = Clock::now();
                std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro));
                it->Seek(keys[(i * 97) % (kKeys - 1000)]);
                int got = 0;
                while (it->Valid() && got < 25) {
                    volatile size_t sz = it->key().size();
                    (void)sz;
                    ++got;
                    it->Next();
                }
                G_CHECK(got > 0, "Rocks S4 scan empty");
                auto op1 = Clock::now();
                lats.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
            }
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            s4 = ComputeStats(lats, sec, kScans);
        }

        LatencyStats s5{};

        // STAGE 6
        LatencyStats s6;
        {
            std::atomic<bool> ingest_done{false};
            auto t0 = Clock::now();
            std::thread writer([&]() {
                for (uint64_t i = 0; i < 320000; i += 100) {
                    rocksdb::WriteBatch b;
                    for (uint64_t j = 0; j < 100; ++j) b.Put(GKey(kKeys * 2 + (i + j) * 2), vals[(i + j) % kKeys]);
                    G_CHECK(db->Write(wo, &b).ok(), "Rocks S6 burst");
                }
                rocksdb::CompactRangeOptions cro;
                G_CHECK(db->CompactRange(cro, nullptr, nullptr).ok(), "Rocks S6 concurrent compact");
                ingest_done.store(true, std::memory_order_release);
            });
            std::atomic<uint64_t> reads_done{0};
            std::vector<std::vector<uint64_t>> rlats(2);
            std::vector<std::thread> readers;
            for (int r = 0; r < 2; ++r) {
                readers.emplace_back([&, r]() {
                    std::string out;
                    uint64_t i = 0;
                    while (!ingest_done.load(std::memory_order_acquire)) {
                        uint64_t id = 180000 + ((r * 9973 + i) % 20000);
                        auto op0 = Clock::now();
                        G_CHECK(db->Get(ro, keys[id], &out).ok() && out.size() == 128, "Rocks S6 read");
                        auto op1 = Clock::now();
                        rlats[r].push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(op1 - op0).count()));
                        ++i;
                    }
                    reads_done.fetch_add(i, std::memory_order_relaxed);
                });
            }
            writer.join();
            for (auto& rt : readers) rt.join();
            double sec = std::chrono::duration<double>(Clock::now() - t0).count();
            std::vector<uint64_t> all;
            for (auto& v : rlats) all.insert(all.end(), v.begin(), v.end());
            s6 = ComputeStats(all, sec, reads_done.load());
        }

        db.reset();
        fs::remove_all(dir);
        return std::vector<LatencyStats>{s1, s2, s3, s4, s5, s6};
    };
#endif

    auto ae = run_aether_gauntlet();
#ifdef AETHER_HAS_ROCKSDB
    auto rk = run_rocks_gauntlet();
#endif

    const char* stage_names[6] = {
        "S1: 4T Zipfian Mixed (70R/30W)",
        "S2: 4T In-Range Neg Storm",
        "S3: 4T Verified Rollup Storm",
        "S4: 90% Tombstone-Swath Scan",
        "S5: 4T S3 Cold Range Fault-In",
        "S6: Burst Compaction + Read",
    };

    std::cout << "\n" << std::left << std::setw(32) << "Gauntlet Stage"
              << std::right << std::setw(14) << "Aether ops/s"
              << std::setw(11) << "P99(us)"
              << std::setw(11) << "P99.9(us)"
#ifdef AETHER_HAS_ROCKSDB
              << std::setw(14) << "Rocks ops/s"
              << std::setw(11) << "Rk P99.9"
              << std::setw(10) << "Speedup"
#endif
              << "\n" << std::string(103, '-') << "\n";

    double composite = 0.0;
    for (int i = 0; i < 6; ++i) {
        std::cout << std::left << std::setw(32) << stage_names[i]
                  << std::right << std::setw(14) << std::fixed << std::setprecision(0) << ae[i].ops_sec
                  << std::setw(11) << std::setprecision(1) << ae[i].p99_us
                  << std::setw(11) << std::setprecision(1) << ae[i].p999_us;
#ifdef AETHER_HAS_ROCKSDB
        if (i == 4) {
            std::cout << std::setw(14) << "N/A (no S3)"
                      << std::setw(11) << "N/A"
                      << std::setw(10) << "NATIVE";
        } else {
            double sp = (rk[i].ops_sec > 0) ? (ae[i].ops_sec / rk[i].ops_sec) : 0.0;
            std::cout << std::setw(14) << std::setprecision(0) << rk[i].ops_sec
                      << std::setw(11) << std::setprecision(1) << rk[i].p999_us
                      << std::setw(9) << std::setprecision(2) << sp << "x";
        }
#endif
        std::cout << "\n";
        composite += std::log10(std::max(1.0, ae[i].ops_sec)) * 100.0 - std::log10(std::max(1.0, ae[i].p999_us)) * 15.0;
    }
    std::cout << std::string(103, '-') << "\n";
    std::cout << "GAUNTLET COMPOSITE HILL-CLIMB SCORE: " << std::fixed << std::setprecision(1) << composite << "\n";
    return 0;
}
