// Merge operators and compaction-time rollups example for AetherLSM:
// 1. High-frequency additive counters via Int64AddMergeOperator
// 2. Time-series 1s -> 60s downsampling via StatsRollupMergeOperator + TimeBucketRollupPolicy
// 3. Custom MergeOperator (MaxInt64MergeOperator)

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "aether/db.h"
#include "aether/merge_rollup.h"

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

// Custom associative MergeOperator that keeps the maximum int64_t watermark per key.
class MaxInt64MergeOperator final : public aether::MergeOperator {
public:
    const char* Name() const override { return "MaxInt64MergeOperator"; }

    bool FullMerge(std::string_view /*key*/,
                   const std::string_view* existing_value,
                   const std::vector<std::string_view>& operands_oldest_first,
                   std::string* new_value) const override {
        bool has_val = false;
        int64_t best = 0;
        if (existing_value != nullptr) {
            if (!aether::Int64AddMergeOperator::Decode(*existing_value, &best)) return false;
            has_val = true;
        }
        for (const auto& op : operands_oldest_first) {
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

void DemoInt64Counters() {
    const std::string dir = "/tmp/aether_example_counters";
    fs::remove_all(dir);

    aether::Options opts;
    opts.merge_operator = std::make_shared<aether::Int64AddMergeOperator>();

    std::unique_ptr<aether::AetherDB> db;
    MustOk(aether::AetherDB::Open(dir, opts, &db), "Open counters DB");

    // O(1) lock-free counter increments without read-modify-write
    MustOk(db->Merge("hits:/index", aether::Int64AddMergeOperator::Encode(10)), "Merge +10");
    MustOk(db->Merge("hits:/index", aether::Int64AddMergeOperator::Encode(25)), "Merge +25");
    MustOk(db->Merge("hits:/index", aether::Int64AddMergeOperator::Encode(-5)), "Merge -5");

    std::string raw;
    int64_t total = 0;
    MustOk(db->Get("hits:/index", &raw), "Get hits:/index");
    Check(aether::Int64AddMergeOperator::Decode(raw, &total), "Decode Int64 counter");
    Check(total == 30, "Counter sum should equal 30");
    std::cout << "[1] Int64AddMergeOperator: hits:/index => " << total << "\n";

    MustOk(db->Close(), "Close counters DB");
    fs::remove_all(dir);
}

void DemoTimeSeriesRollup() {
    const std::string dir = "/tmp/aether_example_rollup";
    fs::remove_all(dir);

    aether::Options opts;
    opts.memtable_size_bytes = 256 * 1024;
    opts.merge_operator = std::make_shared<aether::StatsRollupMergeOperator>();
    // Downsample 1-second timestamps into 60-second buckets on compaction to L1+
    opts.rollup_policy = std::make_shared<aether::TimeBucketRollupPolicy>(
        /*min_level=*/1, /*bucket_size=*/60, /*sep=*/':');

    std::unique_ptr<aether::AetherDB> db;
    MustOk(aether::AetherDB::Open(dir, opts, &db), "Open rollup DB");

    using Stats = aether::StatsRollupMergeOperator::Stats;
    // Emit 120 one-second samples across two 60-second windows:
    //   Window A: [1700000040 .. 1700000099] -> floored to 1700000040
    //   Window B: [1700000100 .. 1700000159] -> floored to 1700000100
    for (uint64_t i = 0; i < 120; ++i) {
        uint64_t ts = 1700000040ULL + i;
        char key[64];
        std::snprintf(key, sizeof(key), "cpu:host1:%020llu", static_cast<unsigned long long>(ts));
        int64_t v = static_cast<int64_t>(10 + (i % 60)); // 10..69 in each 60s window
        MustOk(db->Merge(key, aether::StatsRollupMergeOperator::Encode(Stats{1, v, v, v})), "Merge sample");
    }

    // Trigger compaction to L1+ so TimeBucketRollupPolicy folds 120 keys into 2 rolled-up buckets
    MustOk(db->CompactAll(), "CompactAll rollup");

    std::cout << "[2] TimeBucketRollupPolicy (120 1s samples -> 60s buckets):\n";
    int buckets = 0;
    auto it = db->NewIterator();
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        Stats agg{};
        Check(aether::StatsRollupMergeOperator::Decode(it->Value(), &agg), "Decode Stats");
        std::cout << "    " << it->Key()
                  << " => count=" << agg.count
                  << ", sum=" << agg.sum
                  << ", min=" << agg.min_val
                  << ", max=" << agg.max_val << "\n";
        Check(agg.count == 60, "Bucket count == 60");
        Check(agg.min_val == 10, "Bucket min == 10");
        Check(agg.max_val == 69, "Bucket max == 69");
        Check(agg.sum == 60 * (10 + 69) / 2, "Bucket sum");
        ++buckets;
    }
    Check(buckets == 2, "Expected 2 rolled-up buckets");

    MustOk(db->Close(), "Close rollup DB");
    fs::remove_all(dir);
}

void DemoCustomMergeOperator() {
    const std::string dir = "/tmp/aether_example_custom_merge";
    fs::remove_all(dir);

    aether::Options opts;
    opts.merge_operator = std::make_shared<MaxInt64MergeOperator>();

    std::unique_ptr<aether::AetherDB> db;
    MustOk(aether::AetherDB::Open(dir, opts, &db), "Open custom merge DB");

    MustOk(db->Put("watermark:partition0", aether::Int64AddMergeOperator::Encode(100)), "Put base");
    MustOk(db->Merge("watermark:partition0", aether::Int64AddMergeOperator::Encode(42)), "Merge 42");
    MustOk(db->Merge("watermark:partition0", aether::Int64AddMergeOperator::Encode(250)), "Merge 250");
    MustOk(db->Merge("watermark:partition0", aether::Int64AddMergeOperator::Encode(180)), "Merge 180");

    std::string raw;
    int64_t best = 0;
    MustOk(db->Get("watermark:partition0", &raw), "Get watermark");
    Check(aether::Int64AddMergeOperator::Decode(raw, &best), "Decode watermark");
    Check(best == 250, "Watermark max should be 250");
    std::cout << "[3] Custom MaxInt64MergeOperator: watermark:partition0 => " << best << "\n";

    MustOk(db->Close(), "Close custom merge DB");
    fs::remove_all(dir);
}

} // namespace

int main() {
    DemoInt64Counters();
    DemoTimeSeriesRollup();
    DemoCustomMergeOperator();
    std::cout << "example_rollups_and_merge PASSED!\n";
    return 0;
}
