#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>
#include "aether/types.h"

namespace aether {

// GLORAN Global Range-Delete Index (arXiv:2511.06061) with max_end_prefix pruning.
class GlobalRangeDeleteIndex {
public:
    struct RangeRecord {
        std::string start_key;
        std::string end_key; // exclusive: [start_key, end_key)
        SeqNo seq;
    };

    struct Snapshot {
        // Sorted by start_key ASC; max_end_prefix[i] = max end_key among records[0..i]
        // Allows O(log R) lookup + early stop on reverse scan!
        std::vector<RangeRecord> records;
        std::vector<std::string> max_end_prefix;

        // Lock-free query directly on an already-pinned Snapshot (used inside SuperVersion!)
        SeqNo MaxCoveringSeq(std::string_view key, SeqNo read_seq) const noexcept;
        bool FindSkipEnd(std::string_view key, SeqNo entry_seq, SeqNo read_seq, std::string* skip_to_out) const;
        // Zero-alloc swath-skip query: if a range delete with entry_seq < r.seq <= read_seq covers `key`,
        // returns true and outputs the covering record's seq and end_key string_view (valid while Snapshot is pinned).
        bool FindCoveringSkip(std::string_view key, SeqNo entry_seq, SeqNo read_seq,
                              SeqNo* cov_seq_out, std::string_view* cov_end_out) const noexcept;
    };

    GlobalRangeDeleteIndex();

    void AddRangeDelete(std::string_view start_key, std::string_view end_key, SeqNo seq);

    inline bool Empty() const noexcept {
        return active_count_.load(std::memory_order_acquire) == 0;
    }

    SeqNo MaxCoveringSeq(std::string_view key, SeqNo read_seq) const;

    std::shared_ptr<const Snapshot> GetSnapshot() const;

    // Strictly drops records with `r.seq < safe_gc_seq` (strictly `<` preserves snapshot at safe_gc_seq!).
    void GarbageCollect(SeqNo safe_gc_seq);

    std::vector<RangeRecord> ExportAll() const;
    void ImportAll(std::vector<RangeRecord> records);

private:
    static std::shared_ptr<const Snapshot> BuildSnapshot(std::vector<RangeRecord> recs);

    alignas(64) std::atomic<uint64_t> active_count_{0};
    mutable std::mutex mu_;
    std::shared_ptr<const Snapshot> current_;
};

} // namespace aether
