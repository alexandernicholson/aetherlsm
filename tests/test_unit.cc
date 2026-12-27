#include <cstdlib>
#define CHECK(cond) do { if (!(cond)) { std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond << "\n"; std::abort(); } } while(0)

#include <cstdio>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "aether/bloom_ribbon.h"
#include "aether/cache.h"
#include "aether/cpu_accel.h"
#include "aether/io_engine.h"
#include "aether/memtable.h"
#include "aether/merge_rollup.h"
#include "aether/range_delete.h"
#include "aether/sstable.h"
#include "aether/wal.h"

namespace fs = std::filesystem;
using namespace aether;

static uint32_t ReferenceCrc32c(const void* data, size_t len) {
    const auto* p = static_cast<const uint8_t*>(data);
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        crc ^= p[i];
        for (int b = 0; b < 8; ++b) {
            crc = (crc >> 1) ^ (0x82f63b78u & (0u - (crc & 1u)));
        }
    }
    return ~crc;
}

static void TestCpuAccel() {
    std::cout << "[TEST] CpuAccel (CRC32C, AVX2 Compare, Prefix8, Match32)...\n";
    std::mt19937_64 rng(42);
    for (size_t len : {0, 1, 2, 3, 4, 7, 8, 15, 16, 31, 32, 63, 64, 1023, 1024, 3071, 3072, 3073, 8192, 12345}) {
        std::string buf(len, '\0');
        for (size_t i = 0; i < len; ++i) buf[i] = static_cast<char>(rng() & 0xFF);
        uint32_t hw = Crc32c(buf.data(), len);
        uint32_t ref = ReferenceCrc32c(buf.data(), len);
        CHECK(hw == ref);
        CHECK(UnmaskCrc32c(MaskCrc32c(hw)) == hw);
    }

    // Prefix8 & FastCompare
    std::vector<std::string> keys = {
        "", "a", "aa", "ab", "abcdefgh", "abcdefghi", "abcdefghj",
        std::string(40, 'x') + "a", std::string(40, 'x') + "b",
        std::string("\x00\xff", 2), std::string("\x01\x00", 2)
    };
    for (const auto& a : keys) {
        for (const auto& b : keys) {
            int expected = a.compare(b);
            if (expected < 0) expected = -1;
            if (expected > 0) expected = 1;
            int got = FastCompare(a, b);
            CHECK(got == expected);
            int got_p = FastCompareWithPrefix(LoadPrefix8BE(a), a.data(), a.size(),
                                              LoadPrefix8BE(b), b.data(), b.size());
            CHECK(got_p == expected);
        }
    }

    // Avx2Match32
    uint8_t fps[32];
    for (int i = 0; i < 32; ++i) fps[i] = static_cast<uint8_t>(i % 7);
    uint32_t mask = Avx2Match32(fps, 3);
    for (int i = 0; i < 32; ++i) {
        CHECK(((mask >> i) & 1u) == ((i % 7 == 3) ? 1u : 0u));
    }
}

static void TestBloomAndRibbon() {
    std::cout << "[TEST] AVX2 BlockedBloomFilter & RibbonFilter...\n";
    constexpr size_t N = 50000;
    std::vector<uint64_t> hashes;
    hashes.reserve(N);
    for (size_t i = 0; i < N; ++i) {
        std::string k = "key_" + std::to_string(i);
        hashes.push_back(FastHash64(k));
    }

    BlockedBloomFilter bloom;
    bloom.Build(hashes, 12);
    // 0% false negatives
    for (uint64_t h : hashes) {
        CHECK(bloom.MayContainHash(h));
    }
    // Check serialization round-trip
    std::string bser = bloom.Serialize();
    BlockedBloomFilter bloom2;
    CHECK(bloom2.Deserialize(bser));
    for (uint64_t h : hashes) CHECK(bloom2.MayContainHash(h));

    size_t fp_bloom = 0;
    for (size_t i = N; i < 2 * N; ++i) {
        std::string k = "missing_" + std::to_string(i);
        if (bloom2.MayContain(k)) ++fp_bloom;
    }
    double bloom_fpr = static_cast<double>(fp_bloom) / N;
    std::cout << "  BlockedBloom(12 bpk): FPR=" << (bloom_fpr * 100.0) << "% size=" << bloom2.SizeBytes() << "B\n";
    CHECK(bloom_fpr < 0.02);

    // Ribbon filter
    RibbonFilter ribbon;
    CHECK(ribbon.Build(hashes, 8));
    for (uint64_t h : hashes) {
        CHECK(ribbon.MayContainHash(h));
    }
    std::string rser = ribbon.Serialize();
    RibbonFilter ribbon2;
    CHECK(ribbon2.Deserialize(rser));
    for (uint64_t h : hashes) CHECK(ribbon2.MayContainHash(h));

    size_t fp_ribbon = 0;
    for (size_t i = N; i < 2 * N; ++i) {
        std::string k = "missing_" + std::to_string(i);
        if (ribbon2.MayContain(k)) ++fp_ribbon;
    }
    double ribbon_fpr = static_cast<double>(fp_ribbon) / N;
    std::cout << "  RibbonFilter(8-bit):  FPR=" << (ribbon_fpr * 100.0) << "% size=" << ribbon2.SizeBytes() << "B\n";
    CHECK(ribbon_fpr < 0.01);
    CHECK(ribbon2.SizeBytes() < bloom2.SizeBytes());
}

static void TestMemTableConcurrent() {
    std::cout << "[TEST] OLC B+Tree MemTable (MVCC + 4-thread concurrent stress)...\n";
    MemTable mem(1);
    constexpr int kThreads = 4;
    constexpr int kPerThread = 25000;
    std::atomic<SeqNo> seq{1};

    std::vector<std::thread> writers;
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t]() {
            for (int i = 0; i < kPerThread; ++i) {
                char kbuf[32], vbuf[32];
                std::snprintf(kbuf, sizeof(kbuf), "k_%02d_%08d", t, i);
                std::snprintf(vbuf, sizeof(vbuf), "v_%02d_%08d", t, i);
                mem.Add(seq.fetch_add(1), ValueType::kPut, kbuf, vbuf);
            }
        });
    }
    // Concurrent reader while writers are splitting nodes!
    std::atomic<bool> done{false};
    std::thread reader([&]() {
        std::string val;
        while (!done.load(std::memory_order_relaxed)) {
            mem.Get("k_00_00001000", kMaxSeqNo, &val, nullptr);
            mem.Get("nonexistent_key", kMaxSeqNo, &val, nullptr);
        }
    });

    for (auto& w : writers) w.join();
    done.store(true, std::memory_order_relaxed);
    reader.join();

    // Verify all 100K keys via Get and ordered Iterator
    std::string val;
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < kPerThread; ++i) {
            char kbuf[32], vbuf[32];
            std::snprintf(kbuf, sizeof(kbuf), "k_%02d_%08d", t, i);
            std::snprintf(vbuf, sizeof(vbuf), "v_%02d_%08d", t, i);
            auto r = mem.Get(kbuf, kMaxSeqNo, &val, nullptr);
            CHECK(r == MemTable::LookupResult::kFoundPut);
            CHECK(val == vbuf);
        }
    }

    auto it = mem.NewIterator();
    it.SeekToFirst();
    size_t count = 0;
    std::string prev;
    while (it.Valid()) {
        if (!prev.empty()) CHECK(prev < it.Key());
        prev = std::string(it.Key());
        ++count;
        it.Next();
    }
    CHECK(count == kThreads * kPerThread);

    // MVCC overwrite test
    SeqNo s1 = seq.fetch_add(1);
    mem.Add(s1, ValueType::kPut, "mvcc_key", "v1");
    SeqNo s2 = seq.fetch_add(1);
    mem.Add(s2, ValueType::kPut, "mvcc_key", "v2");
    SeqNo s3 = seq.fetch_add(1);
    mem.Add(s3, ValueType::kDelete, "mvcc_key", "");

    CHECK(mem.Get("mvcc_key", s1, &val, nullptr) == MemTable::LookupResult::kFoundPut && val == "v1");
    CHECK(mem.Get("mvcc_key", s2, &val, nullptr) == MemTable::LookupResult::kFoundPut && val == "v2");
    CHECK(mem.Get("mvcc_key", s3, &val, nullptr) == MemTable::LookupResult::kFoundDelete);
}

static void TestWalAndSstAndCache() {
    std::cout << "[TEST] WAL, FastBlock SSTable (None/LZ4/Zstd), S3-FIFO Cache, GLORAN, Rollups...\n";
    std::string tmp = "/tmp/aether_unit_test";
    fs::remove_all(tmp);
    fs::create_directories(tmp);

    // WAL test + truncated tail
    std::string wpath = tmp + "/test.wal";
    {
        WalWriter w;
        CHECK(w.Open(wpath).ok());
        CHECK(w.AppendSingle(1, ValueType::kPut, "k1", "v1", false).ok());
        WriteBatch b;
        b.Put("k2", "v2");
        b.Delete("k1");
        CHECK(w.AppendBatch(2, b, true).ok());
        CHECK(w.Close().ok());
    }
    // Append garbage bytes simulating crash-torn tail
    {
        FILE* f = std::fopen(wpath.c_str(), "ab");
        const char junk[] = "PARTIAL_CRASH_GARBAGE";
        std::fwrite(junk, 1, sizeof(junk), f);
        std::fclose(f);
    }
    int recovered = 0;
    SeqNo max_s = 0;
    CHECK(WalReader::Replay(wpath, [&](const WalReader::RecoveredOp&) { ++recovered; }, &max_s).ok());
    CHECK(recovered == 3);
    CHECK(max_s == 3);

    // SSTable test across all 3 compression modes
    IoEngine io(true);
    ShardedS3FifoCache cache(8ULL * 1024 * 1024);
    Metrics metrics;

    for (auto comp : {CompressionType::kNone, CompressionType::kLZ4, CompressionType::kZstd}) {
        Options opts;
        opts.l0_compression = comp;
        opts.l1_compression = comp;
        opts.deep_compression = comp;
        std::string spath = tmp + "/test_" + std::to_string(static_cast<int>(comp)) + ".sst";
        SSTableBuilder builder(10 + static_cast<int>(comp), 2, opts);
        CHECK(builder.Open(spath).ok());
        for (int i = 0; i < 5000; ++i) {
            char k[32], v[128];
            std::snprintf(k, sizeof(k), "key_%08d", i);
            std::snprintf(v, sizeof(v), "value_payload_for_testing_compression_%08d_abcdef", i);
            CHECK(builder.Add(k, static_cast<SeqNo>(i + 1), ValueType::kPut, v).ok());
        }
        FileMeta meta{};
        CHECK(builder.Finish(&meta).ok());
        CHECK(meta.num_entries == 5000);

        SSTableReader reader(meta, spath, &cache, &io, nullptr, &metrics, true, true);
        CHECK(reader.Open().ok());
        std::string val;
        for (int i = 0; i < 5000; i += 7) {
            char k[32], v[128];
            std::snprintf(k, sizeof(k), "key_%08d", i);
            std::snprintf(v, sizeof(v), "value_payload_for_testing_compression_%08d_abcdef", i);
            uint64_t h = FastHash64(k);
            auto r = reader.Get(k, h, LoadPrefix8BE(k), Fingerprint8(h), kMaxSeqNo, &val, nullptr);
            CHECK(r == SSTableReader::LookupResult::kFoundPut);
            CHECK(val == v);
        }
        uint64_t mh = FastHash64("missing_999999");
        CHECK(reader.Get("missing_999999", mh, LoadPrefix8BE("missing_999999"), Fingerprint8(mh), kMaxSeqNo, &val, nullptr) ==
               SSTableReader::LookupResult::kNotFound);

        auto it = reader.NewIterator();
        it.Seek("key_00002500");
        CHECK(it.Valid() && it.Key() == "key_00002500");
    }

    // Multi-block split-key regression test (Carbon H1 / Neon C1): single key spanning 3 blocks!
    {
        Options sopts;
        sopts.block_size_bytes = 1024;
        sopts.l1_compression = CompressionType::kLZ4;
        std::string spath = tmp + "/split_key.sst";
        SSTableBuilder builder(99, 1, sopts);
        CHECK(builder.Open(spath).ok());
        CHECK(builder.Add("aaa", 1, ValueType::kPut, "first").ok());
        // Add 3 versions of "split_k" each 5 KiB (> 4 * 1024B) so each lands in a separate block!
        std::string v_new(5000, 'N');
        std::string v_mid(5000, 'M');
        std::string v_old(5000, 'O');
        CHECK(builder.Add("split_k", 300, ValueType::kPut, v_new).ok());
        CHECK(builder.Add("split_k", 200, ValueType::kPut, v_mid).ok());
        CHECK(builder.Add("split_k", 100, ValueType::kPut, v_old).ok());
        CHECK(builder.Add("zzz", 1, ValueType::kPut, "last").ok());
        FileMeta meta{};
        CHECK(builder.Finish(&meta).ok());

        SSTableReader reader(meta, spath, &cache, &io, nullptr, &metrics, true, true);
        CHECK(reader.Open().ok());
        CHECK(reader.NumBlocks() >= 3);

        uint64_t h = FastHash64("split_k");
        uint64_t p8 = LoadPrefix8BE("split_k");
        uint8_t fp8 = Fingerprint8(h);
        std::string out;
        CHECK(reader.Get("split_k", h, p8, fp8, kMaxSeqNo, &out, nullptr) == SSTableReader::LookupResult::kFoundPut);
        CHECK(out == v_new);
        CHECK(reader.Get("split_k", h, p8, fp8, 250, &out, nullptr) == SSTableReader::LookupResult::kFoundPut);
        CHECK(out == v_mid);
        CHECK(reader.Get("split_k", h, p8, fp8, 150, &out, nullptr) == SSTableReader::LookupResult::kFoundPut);
        CHECK(out == v_old);

        auto it = reader.NewIterator();
        it.Seek("split_k");
        CHECK(it.Valid() && it.Key() == "split_k" && it.Seq() == 300);
    }

    // GLORAN & TimeBucketRollupPolicy unit test
    GlobalRangeDeleteIndex rd;
    CHECK(rd.Empty());
    rd.AddRangeDelete("b", "f", 10);
    CHECK(rd.MaxCoveringSeq("c", 20) == 10);
    CHECK(rd.MaxCoveringSeq("c", 5) == 0);
    CHECK(rd.MaxCoveringSeq("f", 20) == 0);
    rd.GarbageCollect(10);
    CHECK(!rd.Empty()); // Snapshot at seq=10 still needs range delete at seq=10!
    rd.GarbageCollect(11);
    CHECK(rd.Empty());

    TimeBucketRollupPolicy rollup(1, 60);
    std::string rk;
    CHECK(rollup.TransformKey(1, "cpu:00000000000000000125", &rk));
    CHECK(rk == "cpu:00000000000000000120");

    fs::remove_all(tmp);
}

int main() {
    TestCpuAccel();
    TestBloomAndRibbon();
    TestMemTableConcurrent();
    TestWalAndSstAndCache();
    std::cout << "ALL UNIT TESTS PASSED!\n";
    return 0;
}
