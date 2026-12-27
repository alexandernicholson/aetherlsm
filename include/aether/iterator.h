#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "aether/cpu_accel.h"
#include "aether/memtable.h"
#include "aether/merge_rollup.h"
#include "aether/range_delete.h"
#include "aether/sstable.h"
#include "aether/types.h"

namespace aether {

class InternalIterator {
public:
    virtual ~InternalIterator() = default;
    virtual void SeekToFirst() = 0;
    virtual void Seek(std::string_view target) = 0;
    virtual void Next() = 0;
    // Fast O(1) skip past all older shadowed versions of the current user key (massive YCSB-E & readseq win!)
    virtual void SkipCurrentKey() {
        if (!Valid()) return;
        std::string cur(Key());
        Next();
        while (Valid() && Key() == cur) Next();
    }
    // GLORAN O(log N) swath skip: jump past [current_key, end_key) in any source whose max_seq < min_seq!
    // Returns true if iterator position actually advanced.
    virtual bool SkipRange(std::string_view /*end_key*/, SeqNo /*min_seq*/) { return false; }
    // Single-virtual-call intra-block scan fast path for range-delete-free reads!
    // Advances past current key and outputs next visible kPut directly; returns false to fall back to generic loop.
    virtual bool NextVisiblePut(SeqNo /*read_seq*/, std::string_view* /*key_out*/, std::string_view* /*val_out*/) noexcept {
        return false;
    }

    virtual bool Valid() const noexcept = 0;
    virtual std::string_view Key() const noexcept = 0;
    virtual std::string_view Value() const noexcept = 0;
    virtual uint64_t Prefix8() const noexcept = 0;
    virtual SeqNo Seq() const noexcept = 0;
    virtual ValueType Type() const noexcept = 0;
};

std::unique_ptr<InternalIterator> MakeMemTableIterator(std::shared_ptr<const MemTable> mem);
std::unique_ptr<InternalIterator> MakeSSTableIterator(std::shared_ptr<const SSTableReader> sst,
                                                      bool fill_cache = true,
                                                      uint32_t prefetch = 0);
std::unique_ptr<InternalIterator> MakeLevelIterator(std::vector<std::shared_ptr<const SSTableReader>> files,
                                                    bool fill_cache = true,
                                                    uint32_t prefetch = 0);

// Tournament / Loser-Tree K-way Merging Iterator with zero per-Seek heap allocation,
// O(1) SkipCurrentKey, and GLORAN O(log N) SkipRange!
class MergingIterator final : public InternalIterator {
public:
    explicit MergingIterator(std::vector<std::unique_ptr<InternalIterator>> children);

    void SeekToFirst() override;
    void Seek(std::string_view target) override;
    void Next() override;
    void SkipCurrentKey() override;
    bool SkipRange(std::string_view end_key, SeqNo min_seq) override;

    bool Valid() const noexcept override { return winner_ >= 0; }
    std::string_view Key() const noexcept override { return children_[winner_]->Key(); }
    std::string_view Value() const noexcept override { return children_[winner_]->Value(); }
    uint64_t Prefix8() const noexcept override { return children_[winner_]->Prefix8(); }
    SeqNo Seq() const noexcept override { return children_[winner_]->Seq(); }
    ValueType Type() const noexcept override { return children_[winner_]->Type(); }

private:
    void RebuildTree();
    void ReplayFrom(int child_idx);
    bool Less(int a, int b) const noexcept;

    std::vector<std::unique_ptr<InternalIterator>> children_;
    int k_ = 0;
    int pow2_ = 1;
    std::vector<int> tree_;
    std::vector<int> winners_scratch_;
    std::string skip_key_scratch_; // Reused across SkipCurrentKey (zero heap alloc!)
    int winner_ = -1;
};

// Zero-copy user-facing range scan iterator with O(1) shadowed-key skipping
// and GLORAN O(log N) tombstone-swath jumping!
class DBIterator {
public:
    DBIterator(std::unique_ptr<InternalIterator> raw_iter,
               std::shared_ptr<const void> pin_guard,
               SeqNo read_seq,
               std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot> range_deletes,
               std::shared_ptr<MergeOperator> merge_op);

    void SeekToFirst();
    void Seek(std::string_view target);
    void Next();

    bool Valid() const noexcept { return valid_; }
    std::string_view Key() const noexcept { return cur_key_view_; }
    std::string_view Value() const noexcept { return cur_val_view_; }

private:
    void FindNextUserEntry();
    bool IsRangeDeleted(std::string_view key, SeqNo entry_seq) const noexcept;

    std::unique_ptr<InternalIterator> iter_;
    std::shared_ptr<const void> pin_guard_;
    SeqNo read_seq_;
    std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot> range_deletes_;
    std::shared_ptr<MergeOperator> merge_op_;

    bool valid_ = false;
    bool using_owned_buf_ = false;
    std::string_view cur_key_view_;
    std::string_view cur_val_view_;
    std::string owned_key_;
    std::string owned_value_;
    std::vector<std::string> merge_buf_;
};

} // namespace aether
