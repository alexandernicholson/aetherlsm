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

#ifdef AETHER_HAS_ROCKSDB
#include <rocksdb/cache.h>
#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/table.h>
#include <rocksdb/write_batch.h>
#endif

#ifdef AETHER_HAS_LEVELDB
#include <leveldb/cache.h>
#include <leveldb/db.h>
#include <leveldb/filter_policy.h>
#include <leveldb/write_batch.h>
#endif

#ifdef AETHER_HAS_LMDB
#include <lmdb.h>
#endif

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

#define BENCH_CHECK(cond, msg) do { if (!(cond)) { std::cerr << "BENCH VERIFICATION FAILED: " << (msg) << "\n"; std::abort(); } } while(0)

// YCSB standard Zipfian generator (Gray et al., theta = 0.99)
class ZipfianGen {
public:
    ZipfianGen(uint64_t n, double theta, uint64_t seed) : n_(n), theta_(theta), rng_(seed) {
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
        double sum = 0.0;
        for (uint64_t i = 1; i <= n; ++i) sum += 1.0 / std::pow(static_cast<double>(i), theta);
        return sum;
    }

    uint64_t n_;
    double theta_;
    double alpha_, zetan_, zeta2_, eta_;
    std::mt19937_64 rng_;
};

// Strictly fair parity configuration across all engines:
// - 16 MiB write buffer (forces real flushes & compactions during 200K ingest!)
// - 64 MiB block cache
// - 4 KiB blocks
// - 10 bits/key Bloom filter on L1 (exact parity across AetherLSM, RocksDB, LevelDB)
// - WAL enabled with per-op kernel write(2) (buffered_wal = false), non-fsync (matches RocksDB/LevelDB/LMDB MDB_NOSYNC)
// - LZ4 compression on L1+ (Snappy on LevelDB), verify_checksums = false on reads
class EngineAdapter {
public:
    virtual ~EngineAdapter() = default;
    virtual const char* Name() const = 0;
    virtual void Open(const std::string& dir) = 0;
    virtual void Close() = 0;
    virtual void Put(std::string_view k, std::string_view v) = 0;
    virtual void PutBatch(const std::vector<std::pair<std::string, std::string>>& kvs) = 0;
    virtual bool Get(std::string_view k, std::string* v) = 0;
    virtual size_t MultiGet(const std::vector<std::string_view>& keys, std::vector<std::string>* vals) {
        vals->resize(keys.size());
        size_t hits = 0;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (Get(keys[i], &(*vals)[i])) ++hits;
        }
        return hits;
    }
    virtual size_t Scan(std::string_view start_key, size_t count, bool verify_sorted = false) = 0;
    virtual void FlushAndCompact() = 0;
};

class AetherAdapter final : public EngineAdapter {
public:
    const char* Name() const override { return "AetherLSM"; }
    void Open(const std::string& dir) override {
        aether::Options o;
        o.memtable_size_bytes = 16ULL * 1024 * 1024;
        o.block_cache_bytes = 64ULL * 1024 * 1024;
        o.block_size_bytes = 4096;
        o.bloom_bits_per_key_l0 = 10;
        o.bloom_bits_per_key_l1 = 10;
        o.enable_wal = true;
        o.buffered_wal = false; // Strict per-op write(2) parity with RocksDB & LevelDB!
        o.sync_wal = false;
        o.l0_compression = aether::CompressionType::kNone;
        o.l1_compression = aether::CompressionType::kLZ4;
        o.deep_compression = aether::CompressionType::kLZ4;
        o.use_mmap_reads = true;
        o.verify_checksums = false;
        auto s = aether::AetherDB::Open(dir, o, &db_);
        if (!s.ok()) throw std::runtime_error(s.to_string());
    }
    void Close() override { if (db_) { db_->Close(); db_.reset(); } }
    void Put(std::string_view k, std::string_view v) override {
        auto s = db_->Put(k, v);
        BENCH_CHECK(s.ok(), "Aether Put failed");
    }
    void PutBatch(const std::vector<std::pair<std::string, std::string>>& kvs) override {
        aether::WriteBatch b;
        b.ops.reserve(kvs.size());
        for (const auto& [k, v] : kvs) b.Put(k, v);
        auto s = db_->Write(b);
        BENCH_CHECK(s.ok(), "Aether WriteBatch failed");
    }
    bool Get(std::string_view k, std::string* v) override { return db_->Get(k, v).ok(); }
    size_t MultiGet(const std::vector<std::string_view>& keys, std::vector<std::string>* vals) override {
        std::vector<aether::Status> sts;
        db_->MultiGet(keys, vals, &sts);
        size_t hits = 0;
        for (const auto& s : sts) if (s.ok()) ++hits;
        return hits;
    }
    size_t Scan(std::string_view start_key, size_t count, bool verify_sorted) override {
        auto it = db_->NewIterator();
        if (start_key.empty()) it->SeekToFirst();
        else it->Seek(start_key);
        size_t n = 0;
        std::string prev;
        while (it->Valid() && n < count) {
            auto k = it->Key();
            auto v = it->Value();
            if (verify_sorted && !prev.empty()) BENCH_CHECK(prev < k, "Aether Scan out of order");
            if (verify_sorted) prev.assign(k.data(), k.size());
            volatile size_t sz = k.size() + v.size();
            (void)sz;
            ++n;
            it->Next();
        }
        return n;
    }
    void FlushAndCompact() override { db_->CompactAll(); }
private:
    std::unique_ptr<aether::AetherDB> db_;
};

#ifdef AETHER_HAS_ROCKSDB
class RocksDBAdapter final : public EngineAdapter {
public:
    const char* Name() const override { return "RocksDB 8.9"; }
    void Open(const std::string& dir) override {
        rocksdb::Options o;
        o.create_if_missing = true;
        o.write_buffer_size = 16ULL * 1024 * 1024;
        o.max_background_jobs = 3;
        o.compression = rocksdb::kLZ4Compression;
        o.compression_per_level = {rocksdb::kNoCompression, rocksdb::kLZ4Compression, rocksdb::kLZ4Compression};
        o.allow_mmap_reads = true;
        rocksdb::BlockBasedTableOptions to;
        to.block_size = 4096;
        to.block_cache = rocksdb::NewLRUCache(64ULL * 1024 * 1024);
        to.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
        o.table_factory.reset(rocksdb::NewBlockBasedTableFactory(to));
        rocksdb::DB* raw = nullptr;
        auto s = rocksdb::DB::Open(o, dir, &raw);
        if (!s.ok()) throw std::runtime_error(s.ToString());
        db_.reset(raw);
    }
    void Close() override { db_.reset(); }
    void Put(std::string_view k, std::string_view v) override {
        rocksdb::WriteOptions wo;
        auto s = db_->Put(wo, rocksdb::Slice(k.data(), k.size()), rocksdb::Slice(v.data(), v.size()));
        BENCH_CHECK(s.ok(), "RocksDB Put failed");
    }
    void PutBatch(const std::vector<std::pair<std::string, std::string>>& kvs) override {
        rocksdb::WriteBatch b;
        for (const auto& [k, v] : kvs) b.Put(k, v);
        rocksdb::WriteOptions wo;
        auto s = db_->Write(wo, &b);
        BENCH_CHECK(s.ok(), "RocksDB WriteBatch failed");
    }
    bool Get(std::string_view k, std::string* v) override {
        rocksdb::ReadOptions ro;
        ro.verify_checksums = false;
        return db_->Get(ro, rocksdb::Slice(k.data(), k.size()), v).ok();
    }
    size_t MultiGet(const std::vector<std::string_view>& keys, std::vector<std::string>* vals) override {
        std::vector<rocksdb::Slice> slices;
        slices.reserve(keys.size());
        for (auto k : keys) slices.emplace_back(k.data(), k.size());
        rocksdb::ReadOptions ro;
        ro.verify_checksums = false;
        auto sts = db_->MultiGet(ro, slices, vals);
        size_t hits = 0;
        for (const auto& s : sts) if (s.ok()) ++hits;
        return hits;
    }
    size_t Scan(std::string_view start_key, size_t count, bool verify_sorted) override {
        rocksdb::ReadOptions ro;
        ro.verify_checksums = false;
        std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(ro));
        if (start_key.empty()) it->SeekToFirst();
        else it->Seek(rocksdb::Slice(start_key.data(), start_key.size()));
        size_t n = 0;
        std::string prev;
        while (it->Valid() && n < count) {
            auto k = it->key();
            auto v = it->value();
            if (verify_sorted && !prev.empty()) BENCH_CHECK(prev < std::string_view(k.data(), k.size()), "RocksDB Scan order");
            if (verify_sorted) prev.assign(k.data(), k.size());
            volatile size_t sz = k.size() + v.size();
            (void)sz;
            ++n;
            it->Next();
        }
        return n;
    }
    void FlushAndCompact() override {
        db_->Flush(rocksdb::FlushOptions());
        db_->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr);
    }
private:
    std::unique_ptr<rocksdb::DB> db_;
};
#endif

#ifdef AETHER_HAS_LEVELDB
class LevelDBAdapter final : public EngineAdapter {
public:
    const char* Name() const override { return "LevelDB 1.23"; }
    void Open(const std::string& dir) override {
        leveldb::Options o;
        o.create_if_missing = true;
        o.write_buffer_size = 16ULL * 1024 * 1024;
        o.block_size = 4096;
        cache_.reset(leveldb::NewLRUCache(64ULL * 1024 * 1024));
        filter_.reset(leveldb::NewBloomFilterPolicy(10));
        o.block_cache = cache_.get();
        o.filter_policy = filter_.get();
        leveldb::DB* raw = nullptr;
        auto s = leveldb::DB::Open(o, dir, &raw);
        if (!s.ok()) throw std::runtime_error(s.ToString());
        db_.reset(raw);
    }
    void Close() override { db_.reset(); cache_.reset(); filter_.reset(); }
    void Put(std::string_view k, std::string_view v) override {
        auto s = db_->Put(leveldb::WriteOptions(), leveldb::Slice(k.data(), k.size()), leveldb::Slice(v.data(), v.size()));
        BENCH_CHECK(s.ok(), "LevelDB Put failed");
    }
    void PutBatch(const std::vector<std::pair<std::string, std::string>>& kvs) override {
        leveldb::WriteBatch b;
        for (const auto& [k, v] : kvs) b.Put(k, v);
        auto s = db_->Write(leveldb::WriteOptions(), &b);
        BENCH_CHECK(s.ok(), "LevelDB WriteBatch failed");
    }
    bool Get(std::string_view k, std::string* v) override {
        return db_->Get(leveldb::ReadOptions(), leveldb::Slice(k.data(), k.size()), v).ok();
    }
    size_t Scan(std::string_view start_key, size_t count, bool verify_sorted) override {
        std::unique_ptr<leveldb::Iterator> it(db_->NewIterator(leveldb::ReadOptions()));
        if (start_key.empty()) it->SeekToFirst();
        else it->Seek(leveldb::Slice(start_key.data(), start_key.size()));
        size_t n = 0;
        std::string prev;
        while (it->Valid() && n < count) {
            auto k = it->key();
            auto v = it->value();
            if (verify_sorted && !prev.empty()) BENCH_CHECK(prev < std::string_view(k.data(), k.size()), "LevelDB Scan order");
            if (verify_sorted) prev.assign(k.data(), k.size());
            volatile size_t sz = k.size() + v.size();
            (void)sz;
            ++n;
            it->Next();
        }
        return n;
    }
    void FlushAndCompact() override { db_->CompactRange(nullptr, nullptr); }
private:
    std::unique_ptr<leveldb::DB> db_;
    std::unique_ptr<leveldb::Cache> cache_;
    std::unique_ptr<const leveldb::FilterPolicy> filter_;
};
#endif

#ifdef AETHER_HAS_LMDB
class LmdbAdapter final : public EngineAdapter {
public:
    const char* Name() const override { return "LMDB 0.9.31"; }
    void Open(const std::string& dir) override {
        fs::create_directories(dir);
        mdb_env_create(&env_);
        mdb_env_set_mapsize(env_, 2ULL * 1024 * 1024 * 1024);
        mdb_env_open(env_, dir.c_str(), MDB_NOSYNC | MDB_WRITEMAP, 0644);
        MDB_txn* txn = nullptr;
        mdb_txn_begin(env_, nullptr, 0, &txn);
        mdb_dbi_open(txn, nullptr, 0, &dbi_);
        mdb_txn_commit(txn);
    }
    void Close() override { if (env_) { mdb_env_close(env_); env_ = nullptr; } }
    void Put(std::string_view k, std::string_view v) override {
        MDB_txn* txn = nullptr;
        mdb_txn_begin(env_, nullptr, 0, &txn);
        MDB_val mk{k.size(), const_cast<char*>(k.data())};
        MDB_val mv{v.size(), const_cast<char*>(v.data())};
        mdb_put(txn, dbi_, &mk, &mv, 0);
        mdb_txn_commit(txn);
    }
    void PutBatch(const std::vector<std::pair<std::string, std::string>>& kvs) override {
        MDB_txn* txn = nullptr;
        mdb_txn_begin(env_, nullptr, 0, &txn);
        for (const auto& [k, v] : kvs) {
            MDB_val mk{k.size(), const_cast<char*>(k.data())};
            MDB_val mv{v.size(), const_cast<char*>(v.data())};
            mdb_put(txn, dbi_, &mk, &mv, 0);
        }
        mdb_txn_commit(txn);
    }
    bool Get(std::string_view k, std::string* v) override {
        MDB_txn* txn = nullptr;
        mdb_txn_begin(env_, nullptr, MDB_RDONLY, &txn);
        MDB_val mk{k.size(), const_cast<char*>(k.data())};
        MDB_val mv{};
        int rc = mdb_get(txn, dbi_, &mk, &mv);
        bool ok = (rc == 0);
        if (ok) v->assign(static_cast<const char*>(mv.mv_data), mv.mv_size);
        mdb_txn_abort(txn);
        return ok;
    }
    size_t Scan(std::string_view start_key, size_t count, bool verify_sorted) override {
        MDB_txn* txn = nullptr;
        mdb_txn_begin(env_, nullptr, MDB_RDONLY, &txn);
        MDB_cursor* cur = nullptr;
        mdb_cursor_open(txn, dbi_, &cur);
        MDB_val mk{start_key.size(), const_cast<char*>(start_key.data())};
        MDB_val mv{};
        int rc = start_key.empty() ? mdb_cursor_get(cur, &mk, &mv, MDB_FIRST)
                                   : mdb_cursor_get(cur, &mk, &mv, MDB_SET_RANGE);
        size_t n = 0;
        std::string prev;
        while (rc == 0 && n < count) {
            std::string_view kv(static_cast<const char*>(mk.mv_data), mk.mv_size);
            if (verify_sorted && !prev.empty()) BENCH_CHECK(prev < kv, "LMDB Scan order");
            if (verify_sorted) prev.assign(kv.data(), kv.size());
            volatile size_t sz = mk.mv_size + mv.mv_size;
            (void)sz;
            ++n;
            rc = mdb_cursor_get(cur, &mk, &mv, MDB_NEXT);
        }
        mdb_cursor_close(cur);
        mdb_txn_abort(txn);
        return n;
    }
    void FlushAndCompact() override {}
private:
    MDB_env* env_ = nullptr;
    MDB_dbi dbi_ = 0;
};
#endif

static std::string MakeKey(uint64_t id) {
    char buf[24];
    std::snprintf(buf, sizeof(buf), "user%012llu", static_cast<unsigned long long>(id));
    return std::string(buf, 16);
}

static std::string MakeVal(uint64_t seed) {
    std::string v(100, 'a');
    for (size_t i = 0; i < 100; ++i) v[i] = static_cast<char>('a' + ((seed + i * 7) % 26));
    return v;
}

struct BenchRow {
    std::string name;
    std::vector<double> ops_sec;
};

int main() {
    constexpr uint64_t kNumKeys = 200000;
    constexpr uint64_t kOps = 200000;

    // Even keys are stored; odd keys are strictly INSIDE [min_key, max_key] so readmissing genuinely probes filters!
    std::vector<std::string> seq_keys(kNumKeys), rand_keys(kNumKeys), miss_keys(kNumKeys), vals(kNumKeys);
    for (uint64_t i = 0; i < kNumKeys; ++i) {
        seq_keys[i] = MakeKey(i * 2);
        miss_keys[i] = MakeKey(i * 2 + 1);
        vals[i] = MakeVal(i);
    }
    std::vector<uint64_t> perm(kNumKeys);
    for (uint64_t i = 0; i < kNumKeys; ++i) perm[i] = i;
    std::mt19937_64 shuf_rng(1337);
    std::shuffle(perm.begin(), perm.end(), shuf_rng);
    for (uint64_t i = 0; i < kNumKeys; ++i) rand_keys[i] = seq_keys[perm[i]];

    ZipfianGen zipf(kNumKeys, 0.99, 2026);
    std::vector<uint64_t> zipf_ids(kOps);
    for (uint64_t i = 0; i < kOps; ++i) zipf_ids[i] = zipf.Next();

    std::vector<std::unique_ptr<EngineAdapter>> engines;
    engines.push_back(std::make_unique<AetherAdapter>());
#ifdef AETHER_HAS_ROCKSDB
    engines.push_back(std::make_unique<RocksDBAdapter>());
#endif
#ifdef AETHER_HAS_LEVELDB
    engines.push_back(std::make_unique<LevelDBAdapter>());
#endif
#ifdef AETHER_HAS_LMDB
    engines.push_back(std::make_unique<LmdbAdapter>());
#endif

    std::vector<std::string> bench_names = {
        "fillseq (200K)",
        "fillrandom (200K)",
        "fillbatch (200K, b=100)",
        "overwrite (200K)",
        "readrandom (200K)",
        "readhot-zipf (200K)",
        "readmissing-inrange (200K)",
        "readseq (200K)",
        "multiread (200K, b=64)",
        "mt_readrandom (4T, 400K)",
        "YCSB-A (50R/50U Zipf)",
        "YCSB-B (95R/5U Zipf)",
        "YCSB-C (100R 4T Zipf)",
        "YCSB-E (95Scan/5Ins)",
    };

    std::vector<BenchRow> rows;
    for (const auto& bn : bench_names) rows.push_back({bn, std::vector<double>(engines.size(), 0.0)});

    for (size_t eidx = 0; eidx < engines.size(); ++eidx) {
        auto& eng = *engines[eidx];
        std::cout << "Benchmarking " << eng.Name() << "..." << std::flush;
        std::string base_dir = "/tmp/aether_ind_bench_" + std::to_string(eidx);

        auto measure = [](auto fn, uint64_t count) -> double {
            auto t0 = Clock::now();
            fn();
            auto t1 = Clock::now();
            return static_cast<double>(count) / std::chrono::duration<double>(t1 - t0).count();
        };

        // 1. fillseq (with 16 MiB MemTable -> triggers real flushes!)
        fs::remove_all(base_dir);
        eng.Open(base_dir);
        rows[0].ops_sec[eidx] = measure([&]() {
            for (uint64_t i = 0; i < kNumKeys; ++i) eng.Put(seq_keys[i], vals[i]);
        }, kNumKeys);
        eng.Close();

        // 2. fillrandom (with 16 MiB MemTable -> triggers real flushes & compactions!)
        fs::remove_all(base_dir);
        eng.Open(base_dir);
        rows[1].ops_sec[eidx] = measure([&]() {
            for (uint64_t i = 0; i < kNumKeys; ++i) eng.Put(rand_keys[i], vals[perm[i]]);
        }, kNumKeys);
        eng.Close();

        // 3. fillbatch (batch=100)
        fs::remove_all(base_dir);
        eng.Open(base_dir);
        rows[2].ops_sec[eidx] = measure([&]() {
            std::vector<std::pair<std::string, std::string>> batch;
            batch.reserve(100);
            for (uint64_t i = 0; i < kNumKeys; ++i) {
                batch.emplace_back(rand_keys[i], vals[perm[i]]);
                if (batch.size() == 100) { eng.PutBatch(batch); batch.clear(); }
            }
            if (!batch.empty()) eng.PutBatch(batch);
        }, kNumKeys);

        // 4. overwrite
        rows[3].ops_sec[eidx] = measure([&]() {
            for (uint64_t i = 0; i < kNumKeys; ++i) eng.Put(rand_keys[i], vals[perm[i]]);
        }, kNumKeys);

        eng.FlushAndCompact();

        // 5. readrandom (verified!)
        rows[4].ops_sec[eidx] = measure([&]() {
            std::string out;
            for (uint64_t i = 0; i < kOps; ++i) {
                bool ok = eng.Get(rand_keys[i], &out);
                BENCH_CHECK(ok && out.size() == 100, "readrandom verify failed");
                if ((i & 1023u) == 0) BENCH_CHECK(out == vals[perm[i]], "readrandom value mismatch");
            }
        }, kOps);

        // 6. readhot-zipf (verified!)
        rows[5].ops_sec[eidx] = measure([&]() {
            std::string out;
            for (uint64_t i = 0; i < kOps; ++i) {
                uint64_t id = zipf_ids[i];
                bool ok = eng.Get(seq_keys[id], &out);
                BENCH_CHECK(ok && out.size() == 100, "readhot verify failed");
            }
        }, kOps);

        // 7. readmissing-inrange (odd keys strictly inside [min_key, max_key] -> genuine Bloom probe!)
        rows[6].ops_sec[eidx] = measure([&]() {
            std::string out;
            for (uint64_t i = 0; i < kOps; ++i) {
                bool ok = eng.Get(miss_keys[i], &out);
                BENCH_CHECK(!ok, "readmissing unexpected hit");
            }
        }, kOps);

        // 8. readseq (verified count & strict sort order!)
        rows[7].ops_sec[eidx] = measure([&]() {
            size_t scanned = eng.Scan("", kNumKeys, /*verify_sorted=*/true);
            BENCH_CHECK(scanned == kNumKeys, "readseq count mismatch");
        }, kNumKeys);

        // 9. multiread (batch=64, verified hit count!)
        rows[8].ops_sec[eidx] = measure([&]() {
            std::vector<std::string_view> batch;
            std::vector<std::string> out_vals;
            batch.reserve(64);
            for (uint64_t i = 0; i < kOps; ++i) {
                batch.emplace_back(rand_keys[i]);
                if (batch.size() == 64) {
                    size_t hits = eng.MultiGet(batch, &out_vals);
                    BENCH_CHECK(hits == 64, "multiread hit count mismatch");
                    batch.clear();
                }
            }
            if (!batch.empty()) {
                size_t hits = eng.MultiGet(batch, &out_vals);
                BENCH_CHECK(hits == batch.size(), "multiread tail mismatch");
            }
        }, kOps);

        // 10. mt_readrandom (4 threads x 100K, verified!)
        rows[9].ops_sec[eidx] = measure([&]() {
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < 100000; ++i) {
                        bool ok = eng.Get(rand_keys[(t * 49999 + i) % kNumKeys], &out);
                        BENCH_CHECK(ok && out.size() == 100, "mt_readrandom verify failed");
                    }
                });
            }
            for (auto& th : ts) th.join();
        }, 400000);

        // 11. YCSB-A (50R / 50U Zipf, verified!)
        constexpr uint64_t kYcsbOps = 100000;
        rows[10].ops_sec[eidx] = measure([&]() {
            std::string out;
            for (uint64_t i = 0; i < kYcsbOps; ++i) {
                uint64_t id = zipf_ids[i];
                if ((i & 1u) == 0) {
                    bool ok = eng.Get(seq_keys[id], &out);
                    BENCH_CHECK(ok && out.size() == 100, "YCSB-A read verify");
                } else {
                    eng.Put(seq_keys[id], vals[i % kNumKeys]);
                }
            }
        }, kYcsbOps);

        // 12. YCSB-B (95R / 5U Zipf, verified!)
        rows[11].ops_sec[eidx] = measure([&]() {
            std::string out;
            for (uint64_t i = 0; i < kYcsbOps; ++i) {
                uint64_t id = zipf_ids[i];
                if ((i % 20) != 0) {
                    bool ok = eng.Get(seq_keys[id], &out);
                    BENCH_CHECK(ok && out.size() == 100, "YCSB-B read verify");
                } else {
                    eng.Put(seq_keys[id], vals[i % kNumKeys]);
                }
            }
        }, kYcsbOps);

        // 13. YCSB-C (100R 4T Zipf, verified!)
        rows[12].ops_sec[eidx] = measure([&]() {
            std::vector<std::thread> ts;
            for (int t = 0; t < 4; ++t) {
                ts.emplace_back([&, t]() {
                    std::string out;
                    for (uint64_t i = 0; i < 100000; ++i) {
                        bool ok = eng.Get(seq_keys[zipf_ids[(t * 40000 + i) % kOps]], &out);
                        BENCH_CHECK(ok && out.size() == 100, "YCSB-C read verify");
                    }
                });
            }
            for (auto& th : ts) th.join();
        }, 400000);

        // 14. YCSB-E (95% Scan[50] / 5% Insert, verified!)
        constexpr uint64_t kYcsbEOps = 10000;
        rows[13].ops_sec[eidx] = measure([&]() {
            for (uint64_t i = 0; i < kYcsbEOps; ++i) {
                uint64_t id = zipf_ids[i];
                if ((i % 20) != 0) {
                    size_t got = eng.Scan(seq_keys[id], 50, false);
                    BENCH_CHECK(got > 0, "YCSB-E scan empty");
                } else {
                    eng.Put(MakeKey(kNumKeys * 2 + i * 2), vals[i % kNumKeys]);
                }
            }
        }, kYcsbEOps);

        eng.Close();
        fs::remove_all(base_dir);
        std::cout << " done.\n";
    }

    std::cout << "\n==========================================================================================================\n";
    std::cout << "  FAIR PARITY INDUSTRY BENCHMARKS (16MiB Mem, 64MiB Cache, 4KiB Block, 10bpk Bloom, write(2) WAL)\n";
    std::cout << "==========================================================================================================\n";
    std::cout << std::left << std::setw(28) << "Benchmark";
    for (const auto& e : engines) std::cout << std::right << std::setw(15) << e->Name();
    std::cout << std::right << std::setw(14) << "vs RocksDB" << std::setw(14) << "vs Best LSM" << "\n";
    std::cout << std::string(28 + 15 * engines.size() + 28, '-') << "\n";

    double geo_rocks = 1.0, geo_lsm = 1.0, geo_all = 1.0;
    for (const auto& r : rows) {
        std::cout << std::left << std::setw(28) << r.name;
        double best_lsm = 0.0, best_all = 0.0;
        double rocks = (engines.size() > 1) ? r.ops_sec[1] : 0.0;
        for (size_t i = 0; i < engines.size(); ++i) {
            std::cout << std::right << std::setw(15) << std::fixed << std::setprecision(0) << r.ops_sec[i];
            if (i > 0) {
                if (r.ops_sec[i] > best_all) best_all = r.ops_sec[i];
                if (std::string(engines[i]->Name()).find("LMDB") == std::string::npos && r.ops_sec[i] > best_lsm) {
                    best_lsm = r.ops_sec[i];
                }
            }
        }
        double vs_rk = (rocks > 0) ? (r.ops_sec[0] / rocks) : 1.0;
        double vs_lsm = (best_lsm > 0) ? (r.ops_sec[0] / best_lsm) : 1.0;
        double vs_all = (best_all > 0) ? (r.ops_sec[0] / best_all) : 1.0;
        geo_rocks *= vs_rk;
        geo_lsm *= vs_lsm;
        geo_all *= vs_all;
        std::cout << std::right << std::setw(13) << std::fixed << std::setprecision(2) << vs_rk << "x"
                  << std::setw(13) << vs_lsm << "x\n";
    }
    double n = static_cast<double>(rows.size());
    std::cout << std::string(28 + 15 * engines.size() + 28, '-') << "\n";
    std::cout << "GeoMean Speedup of AetherLSM vs RocksDB 8.9:    " << std::fixed << std::setprecision(2) << std::pow(geo_rocks, 1.0 / n) << "x\n";
    std::cout << "GeoMean Speedup of AetherLSM vs Best LSM:       " << std::pow(geo_lsm, 1.0 / n) << "x\n";
    std::cout << "GeoMean Speedup of AetherLSM vs All (inc LMDB): " << std::pow(geo_all, 1.0 / n) << "x\n";
    return 0;
}
