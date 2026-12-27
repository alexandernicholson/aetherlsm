#include "aether/merge_rollup.h"
#include <algorithm>
#include <charconv>
#include <cstdio>
#include <cstring>

namespace aether {

// ---------------- Int64AddMergeOperator ----------------

std::string Int64AddMergeOperator::Encode(int64_t v) {
    std::string s(8, '\0');
    std::memcpy(s.data(), &v, 8);
    return s;
}

bool Int64AddMergeOperator::Decode(std::string_view sv, int64_t* out) {
    if (sv.size() != 8) return false;
    std::memcpy(out, sv.data(), 8);
    return true;
}

bool Int64AddMergeOperator::FullMerge(std::string_view,
                                      const std::string_view* existing_value,
                                      const std::vector<std::string_view>& operands_oldest_first,
                                      std::string* new_value) const {
    int64_t acc = 0;
    if (existing_value != nullptr) {
        if (!Decode(*existing_value, &acc)) return false;
    }
    for (const auto& op : operands_oldest_first) {
        int64_t delta = 0;
        if (!Decode(op, &delta)) return false;
        acc += delta;
    }
    *new_value = Encode(acc);
    return true;
}

bool Int64AddMergeOperator::PartialMerge(std::string_view,
                                         std::string_view left_operand,
                                         std::string_view right_operand,
                                         std::string* new_operand) const {
    int64_t a = 0, b = 0;
    if (!Decode(left_operand, &a) || !Decode(right_operand, &b)) return false;
    *new_operand = Encode(a + b);
    return true;
}

// ---------------- StatsRollupMergeOperator ----------------

std::string StatsRollupMergeOperator::Encode(const Stats& s) {
    std::string out(sizeof(Stats), '\0');
    std::memcpy(out.data(), &s, sizeof(Stats));
    return out;
}

bool StatsRollupMergeOperator::Decode(std::string_view sv, Stats* out) {
    if (sv.size() != sizeof(Stats)) return false;
    std::memcpy(out, sv.data(), sizeof(Stats));
    return true;
}

static void CombineStats(StatsRollupMergeOperator::Stats& dst, const StatsRollupMergeOperator::Stats& src) {
    if (src.count == 0) return;
    if (dst.count == 0) {
        dst = src;
        return;
    }
    dst.count += src.count;
    dst.sum += src.sum;
    dst.min_val = std::min(dst.min_val, src.min_val);
    dst.max_val = std::max(dst.max_val, src.max_val);
}

bool StatsRollupMergeOperator::FullMerge(std::string_view,
                                         const std::string_view* existing_value,
                                         const std::vector<std::string_view>& operands_oldest_first,
                                         std::string* new_value) const {
    Stats acc{};
    if (existing_value != nullptr) {
        if (!Decode(*existing_value, &acc)) return false;
    }
    for (const auto& op : operands_oldest_first) {
        Stats cur{};
        if (!Decode(op, &cur)) return false;
        CombineStats(acc, cur);
    }
    *new_value = Encode(acc);
    return true;
}

bool StatsRollupMergeOperator::PartialMerge(std::string_view,
                                            std::string_view left_operand,
                                            std::string_view right_operand,
                                            std::string* new_operand) const {
    Stats a{}, b{};
    if (!Decode(left_operand, &a) || !Decode(right_operand, &b)) return false;
    CombineStats(a, b);
    *new_operand = Encode(a);
    return true;
}

// ---------------- StringAppendMergeOperator ----------------

bool StringAppendMergeOperator::FullMerge(std::string_view,
                                          const std::string_view* existing_value,
                                          const std::vector<std::string_view>& operands_oldest_first,
                                          std::string* new_value) const {
    size_t total = existing_value ? existing_value->size() : 0;
    for (const auto& op : operands_oldest_first) total += op.size() + 1;
    new_value->clear();
    new_value->reserve(total);
    if (existing_value) {
        new_value->append(existing_value->data(), existing_value->size());
    }
    for (const auto& op : operands_oldest_first) {
        if (!new_value->empty()) new_value->push_back(delim_);
        new_value->append(op.data(), op.size());
    }
    return true;
}

bool StringAppendMergeOperator::PartialMerge(std::string_view,
                                             std::string_view left_operand,
                                             std::string_view right_operand,
                                             std::string* new_operand) const {
    new_operand->clear();
    new_operand->reserve(left_operand.size() + right_operand.size() + 1);
    new_operand->append(left_operand.data(), left_operand.size());
    new_operand->push_back(delim_);
    new_operand->append(right_operand.data(), right_operand.size());
    return true;
}

// ---------------- TimeBucketRollupPolicy ----------------

bool TimeBucketRollupPolicy::TransformKey(uint32_t target_level,
                                          std::string_view key,
                                          std::string* rolled_key_out) const {
    if (target_level < min_level_ || bucket_size_ <= 1) return false;
    size_t pos = key.rfind(sep_);
    if (pos == std::string_view::npos || pos + 1 >= key.size()) return false;
    std::string_view ts_str = key.substr(pos + 1);
    uint64_t ts = 0;
    auto [ptr, ec] = std::from_chars(ts_str.data(), ts_str.data() + ts_str.size(), ts);
    if (ec != std::errc() || ptr != ts_str.data() + ts_str.size()) return false;

    uint64_t bucket_ts = (ts / bucket_size_) * bucket_size_;

    char buf[32];
    int width = static_cast<int>(ts_str.size());
    if (width > 20) width = 20;
    int n = std::snprintf(buf, sizeof(buf), "%0*llu", width, static_cast<unsigned long long>(bucket_ts));
    rolled_key_out->clear();
    rolled_key_out->reserve(pos + 1 + static_cast<size_t>(n));
    rolled_key_out->append(key.data(), pos + 1);
    rolled_key_out->append(buf, static_cast<size_t>(n));
    return true;
}

} // namespace aether
