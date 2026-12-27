#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "aether/types.h"

namespace aether {

// Associative Merge Operator for O(1) write-path Merge(key, delta),
// lazy read-time folding, and compaction-time rollup reduction.
class MergeOperator {
public:
    virtual ~MergeOperator() = default;
    virtual const char* Name() const = 0;

    // FullMerge: given optional base value and operands in OLDEST -> NEWEST order,
    // produces the final folded value.
    virtual bool FullMerge(std::string_view key,
                           const std::string_view* existing_value,
                           const std::vector<std::string_view>& operands_oldest_first,
                           std::string* new_value) const = 0;

    // PartialMerge: combines two merge operands (left = older, right = newer) into one.
    virtual bool PartialMerge(std::string_view key,
                              std::string_view left_operand,
                              std::string_view right_operand,
                              std::string* new_operand) const = 0;
};

// Compaction-Time Rollup / Downsampling Policy.
// Rewrites keys (e.g., rolling up 1s timestamps into 60s or 3600s buckets) at compaction time
// and combines values colliding into the same rolled-up key using the MergeOperator.
class RollupPolicy {
public:
    virtual ~RollupPolicy() = default;
    virtual const char* Name() const = 0;
    virtual uint32_t MinLevel() const noexcept { return 1; }

    virtual bool TransformKey(uint32_t target_level,
                              std::string_view key,
                              std::string* rolled_key_out) const = 0;
};

// Built-in 64-bit signed integer additive counter merge operator (little-endian int64_t).
class Int64AddMergeOperator final : public MergeOperator {
public:
    const char* Name() const override { return "Int64AddMergeOperator"; }
    bool FullMerge(std::string_view key,
                   const std::string_view* existing_value,
                   const std::vector<std::string_view>& operands_oldest_first,
                   std::string* new_value) const override;
    bool PartialMerge(std::string_view key,
                      std::string_view left_operand,
                      std::string_view right_operand,
                      std::string* new_operand) const override;

    static std::string Encode(int64_t v);
    static bool Decode(std::string_view sv, int64_t* out);
};

// Built-in Stats Rollup Operator: tracks {count, sum, min, max} as 32-byte binary struct.
class StatsRollupMergeOperator final : public MergeOperator {
public:
    struct Stats {
        int64_t count = 0;
        int64_t sum = 0;
        int64_t min_val = 0;
        int64_t max_val = 0;
    };

    const char* Name() const override { return "StatsRollupMergeOperator"; }
    bool FullMerge(std::string_view key,
                   const std::string_view* existing_value,
                   const std::vector<std::string_view>& operands_oldest_first,
                   std::string* new_value) const override;
    bool PartialMerge(std::string_view key,
                      std::string_view left_operand,
                      std::string_view right_operand,
                      std::string* new_operand) const override;

    static std::string Encode(const Stats& s);
    static bool Decode(std::string_view sv, Stats* out);
};

// Built-in Delimited String Append Operator.
class StringAppendMergeOperator final : public MergeOperator {
public:
    explicit StringAppendMergeOperator(char delim = ',') : delim_(delim) {}
    const char* Name() const override { return "StringAppendMergeOperator"; }
    bool FullMerge(std::string_view key,
                   const std::string_view* existing_value,
                   const std::vector<std::string_view>& operands_oldest_first,
                   std::string* new_value) const override;
    bool PartialMerge(std::string_view key,
                      std::string_view left_operand,
                      std::string_view right_operand,
                      std::string* new_operand) const override;

private:
    char delim_;
};

// Built-in Time-Series Bucket Rollup Policy.
// Keys of format `<prefix>:<zero-padded-20-digit-ts>` are floored to `bucket_size`
// when compacted to `level >= min_level`.
class TimeBucketRollupPolicy final : public RollupPolicy {
public:
    TimeBucketRollupPolicy(uint32_t min_level, uint64_t bucket_size, char sep = ':')
        : min_level_(min_level), bucket_size_(bucket_size), sep_(sep) {}

    const char* Name() const override { return "TimeBucketRollupPolicy"; }
    uint32_t MinLevel() const noexcept override { return min_level_; }
    bool TransformKey(uint32_t target_level,
                      std::string_view key,
                      std::string* rolled_key_out) const override;

private:
    uint32_t min_level_;
    uint64_t bucket_size_;
    char sep_;
};

} // namespace aether
