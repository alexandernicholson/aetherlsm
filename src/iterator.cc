#include "aether/iterator.h"
#include <algorithm>

namespace aether {

namespace {

class MemTableIterAdapter final : public InternalIterator {
public:
    explicit MemTableIterAdapter(std::shared_ptr<const MemTable> mem)
        : mem_(std::move(mem)), it_(mem_->NewIterator()) {}

    void SeekToFirst() override { it_.SeekToFirst(); }
    void Seek(std::string_view target) override { it_.Seek(target); }
    void Next() override { it_.Next(); }
    void SkipCurrentKey() override { it_.NextKey(); }

    bool SkipRange(std::string_view end_key, SeqNo min_seq) override {
        // Only safe to jump an immutable/older memtable whose max_seq < min_seq!
        if (!it_.Valid()) return false;
        if (mem_->IsImmutable() && mem_->MaxSeq() < min_seq && FastCompare(it_.Key(), end_key) < 0) {
            it_.Seek(end_key);
            return true;
        }
        return false;
    }

    bool Valid() const noexcept override { return it_.Valid(); }
    std::string_view Key() const noexcept override { return it_.Key(); }
    std::string_view Value() const noexcept override { return it_.Value(); }
    uint64_t Prefix8() const noexcept override { return it_.Prefix8(); }
    SeqNo Seq() const noexcept override { return it_.Seq(); }
    ValueType Type() const noexcept override { return it_.Type(); }

private:
    std::shared_ptr<const MemTable> mem_;
    MemTable::Iterator it_;
};

class SSTableIterAdapter final : public InternalIterator {
public:
    SSTableIterAdapter(std::shared_ptr<const SSTableReader> sst, bool fill_cache, uint32_t prefetch)
        : sst_(std::move(sst)), it_(sst_->NewIterator(fill_cache, prefetch)) {}

    void SeekToFirst() override { it_.SeekToFirst(); }
    void Seek(std::string_view target) override { it_.Seek(target); }
    void Next() override { it_.Next(); }
    void SkipCurrentKey() override { it_.SkipCurrentKey(); }
    bool NextVisiblePut(SeqNo read_seq, std::string_view* key_out, std::string_view* val_out) noexcept override {
        return it_.NextVisiblePut(read_seq, key_out, val_out);
    }

    bool SkipRange(std::string_view end_key, SeqNo min_seq) override {
        if (!it_.Valid()) return false;
        if (sst_->Meta().max_seq < min_seq && FastCompare(it_.Key(), end_key) < 0) {
            it_.Seek(end_key);
            return true;
        }
        return false;
    }

    bool Valid() const noexcept override { return it_.Valid(); }
    std::string_view Key() const noexcept override { return it_.Key(); }
    std::string_view Value() const noexcept override { return it_.Value(); }
    uint64_t Prefix8() const noexcept override { return it_.Prefix8(); }
    SeqNo Seq() const noexcept override { return it_.Seq(); }
    ValueType Type() const noexcept override { return it_.Type(); }

private:
    std::shared_ptr<const SSTableReader> sst_;
    SSTableReader::Iterator it_;
};

class LevelIterAdapter final : public InternalIterator {
public:
    LevelIterAdapter(std::vector<std::shared_ptr<const SSTableReader>> files, bool fill_cache, uint32_t prefetch)
        : files_(std::move(files)), fill_cache_(fill_cache), prefetch_(prefetch) {}

    void SeekToFirst() override {
        file_idx_ = 0;
        OpenCurrentAndSeekFirst();
    }

    void Seek(std::string_view target) override {
        if (files_.empty()) { valid_ = false; return; }
        uint64_t tp8 = LoadPrefix8BE(target);
        size_t lo = 0, hi = files_.size();
        while (lo < hi) {
            size_t mid = (lo + hi) >> 1;
            const auto& m = files_[mid]->Meta();
            int cmp = FastCompareWithPrefix(m.max_prefix8, m.max_key.data(), m.max_key.size(),
                                            tp8, target.data(), target.size());
            if (cmp < 0) lo = mid + 1;
            else hi = mid;
        }
        file_idx_ = lo;
        while (file_idx_ < files_.size()) {
            it_ = files_[file_idx_]->NewIterator(fill_cache_, prefetch_);
            it_.Seek(target);
            if (it_.Valid()) { valid_ = true; return; }
            ++file_idx_;
        }
        valid_ = false;
    }

    void Next() override {
        if (!valid_) return;
        it_.Next();
        if (it_.Valid()) return;
        ++file_idx_;
        OpenCurrentAndSeekFirst();
    }

    void SkipCurrentKey() override {
        if (!valid_) return;
        it_.SkipCurrentKey();
        if (it_.Valid()) return;
        ++file_idx_;
        OpenCurrentAndSeekFirst();
    }

    bool NextVisiblePut(SeqNo read_seq, std::string_view* key_out, std::string_view* val_out) noexcept override {
        return valid_ && it_.NextVisiblePut(read_seq, key_out, val_out);
    }

    // GLORAN Level-wide swath jump: skips ENTIRE SSTables and binary-searches straight to end_key!
    bool SkipRange(std::string_view end_key, SeqNo min_seq) override {
        if (!valid_ || file_idx_ >= files_.size()) return false;
        if (files_[file_idx_]->Meta().max_seq >= min_seq) return false;
        if (FastCompare(it_.Key(), end_key) >= 0) return false;

        // Advance past every SSTable whose entire contents are shadowed (max_seq < min_seq && max_key < end_key)
        uint64_t ep8 = LoadPrefix8BE(end_key);
        size_t start_file = file_idx_;
        while (file_idx_ < files_.size()) {
            const auto& m = files_[file_idx_]->Meta();
            if (m.max_seq >= min_seq) {
                // This SSTable may contain post-delete writes inside [start, end_key) -> stop here!
                if (file_idx_ != start_file) {
                    OpenCurrentAndSeekFirst();
                    return true;
                }
                return false;
            }
            int cmp_max = FastCompareWithPrefix(m.max_prefix8, m.max_key.data(), m.max_key.size(),
                                                ep8, end_key.data(), end_key.size());
            if (cmp_max < 0) {
                ++file_idx_;
                continue;
            }
            // Landing SSTable straddles end_key and has max_seq < min_seq -> Seek directly to end_key!
            if (file_idx_ != start_file) {
                it_ = files_[file_idx_]->NewIterator(fill_cache_, prefetch_);
            }
            it_.Seek(end_key);
            if (it_.Valid()) {
                valid_ = true;
                return true;
            }
            ++file_idx_;
            OpenCurrentAndSeekFirst();
            return true;
        }
        valid_ = false;
        return true;
    }

    bool Valid() const noexcept override { return valid_; }
    std::string_view Key() const noexcept override { return it_.Key(); }
    std::string_view Value() const noexcept override { return it_.Value(); }
    uint64_t Prefix8() const noexcept override { return it_.Prefix8(); }
    SeqNo Seq() const noexcept override { return it_.Seq(); }
    ValueType Type() const noexcept override { return it_.Type(); }

private:
    void OpenCurrentAndSeekFirst() {
        while (file_idx_ < files_.size()) {
            it_ = files_[file_idx_]->NewIterator(fill_cache_, prefetch_);
            it_.SeekToFirst();
            if (it_.Valid()) { valid_ = true; return; }
            ++file_idx_;
        }
        valid_ = false;
    }

    std::vector<std::shared_ptr<const SSTableReader>> files_;
    bool fill_cache_;
    uint32_t prefetch_;
    size_t file_idx_ = 0;
    SSTableReader::Iterator it_;
    bool valid_ = false;
};

} // namespace

std::unique_ptr<InternalIterator> MakeMemTableIterator(std::shared_ptr<const MemTable> mem) {
    return std::make_unique<MemTableIterAdapter>(std::move(mem));
}

std::unique_ptr<InternalIterator> MakeSSTableIterator(std::shared_ptr<const SSTableReader> sst,
                                                      bool fill_cache, uint32_t prefetch) {
    return std::make_unique<SSTableIterAdapter>(std::move(sst), fill_cache, prefetch);
}

std::unique_ptr<InternalIterator> MakeLevelIterator(std::vector<std::shared_ptr<const SSTableReader>> files,
                                                    bool fill_cache, uint32_t prefetch) {
    return std::make_unique<LevelIterAdapter>(std::move(files), fill_cache, prefetch);
}

// ---------------- MergingIterator (Loser Tree) ----------------

MergingIterator::MergingIterator(std::vector<std::unique_ptr<InternalIterator>> children)
    : children_(std::move(children)), k_(static_cast<int>(children_.size())) {
    pow2_ = 1;
    while (pow2_ < k_) pow2_ <<= 1;
    tree_.assign(static_cast<size_t>(pow2_), -1);
    winners_scratch_.assign(static_cast<size_t>(2 * pow2_), -1);
}

bool MergingIterator::Less(int a, int b) const noexcept {
    if (a < 0) return false;
    if (b < 0) return true;
    const auto* ia = children_[a].get();
    const auto* ib = children_[b].get();
    uint64_t pa = ia->Prefix8();
    uint64_t pb = ib->Prefix8();
    if (pa != pb) return pa < pb;
    auto ka = ia->Key();
    auto kb = ib->Key();
    int cmp = FastCompareWithPrefix(pa, ka.data(), ka.size(), pb, kb.data(), kb.size());
    if (cmp != 0) return cmp < 0;
    return ia->Seq() > ib->Seq();
}

void MergingIterator::RebuildTree() {
    if (k_ == 0) { winner_ = -1; return; }
    if (k_ == 1) { winner_ = children_[0]->Valid() ? 0 : -1; return; }
    std::fill(winners_scratch_.begin(), winners_scratch_.end(), -1);
    for (int i = 0; i < k_; ++i) {
        winners_scratch_[pow2_ + i] = children_[i]->Valid() ? i : -1;
    }
    for (int pos = pow2_ - 1; pos >= 1; --pos) {
        int left = winners_scratch_[2 * pos];
        int right = winners_scratch_[2 * pos + 1];
        if (Less(left, right)) {
            winners_scratch_[pos] = left;
            tree_[pos] = right;
        } else {
            winners_scratch_[pos] = right;
            tree_[pos] = left;
        }
    }
    winner_ = winners_scratch_[1];
}

void MergingIterator::ReplayFrom(int child_idx) {
    int win = (child_idx < k_ && children_[child_idx]->Valid()) ? child_idx : -1;
    int pos = (pow2_ + child_idx) >> 1;
    while (pos > 0) {
        int challenger = tree_[pos];
        if (Less(challenger, win)) {
            tree_[pos] = win;
            win = challenger;
        }
        pos >>= 1;
    }
    winner_ = win;
}

void MergingIterator::SeekToFirst() {
    for (auto& c : children_) c->SeekToFirst();
    RebuildTree();
}

void MergingIterator::Seek(std::string_view target) {
    for (auto& c : children_) c->Seek(target);
    RebuildTree();
}

void MergingIterator::Next() {
    if (winner_ < 0) return;
    int cur = winner_;
    children_[cur]->Next();
    if (k_ == 1) {
        winner_ = children_[0]->Valid() ? 0 : -1;
        return;
    }
    ReplayFrom(cur);
}

void MergingIterator::SkipCurrentKey() {
    if (winner_ < 0) return;
    if (k_ == 1) {
        children_[0]->SkipCurrentKey();
        winner_ = children_[0]->Valid() ? 0 : -1;
        return;
    }
    uint64_t p8 = children_[winner_]->Prefix8();
    auto kw = children_[winner_]->Key();
    skip_key_scratch_.assign(kw.data(), kw.size());
    while (winner_ >= 0 && children_[winner_]->Prefix8() == p8 && children_[winner_]->Key() == skip_key_scratch_) {
        int cur = winner_;
        children_[cur]->SkipCurrentKey();
        ReplayFrom(cur);
    }
}

bool MergingIterator::SkipRange(std::string_view end_key, SeqNo min_seq) {
    if (winner_ < 0) return false;
    bool moved = false;
    for (auto& c : children_) {
        if (c->SkipRange(end_key, min_seq)) {
            moved = true;
        }
    }
    if (moved) {
        RebuildTree();
    }
    return moved;
}

// ---------------- DBIterator (Zero-Copy + GLORAN Swath-Skip!) ----------------

DBIterator::DBIterator(std::unique_ptr<InternalIterator> raw_iter,
                       std::shared_ptr<const void> pin_guard,
                       SeqNo read_seq,
                       std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot> range_deletes,
                       std::shared_ptr<MergeOperator> merge_op)
    : iter_(std::move(raw_iter)),
      pin_guard_(std::move(pin_guard)),
      read_seq_(read_seq),
      range_deletes_(std::move(range_deletes)),
      merge_op_(std::move(merge_op)) {}

bool DBIterator::IsRangeDeleted(std::string_view key, SeqNo entry_seq) const noexcept {
    if (!range_deletes_ || range_deletes_->records.empty()) return false;
    return range_deletes_->MaxCoveringSeq(key, read_seq_) > entry_seq;
}

void DBIterator::SeekToFirst() {
    if (!iter_) { valid_ = false; return; }
    iter_->SeekToFirst();
    FindNextUserEntry();
}

void DBIterator::Seek(std::string_view target) {
    if (!iter_) { valid_ = false; return; }
    iter_->Seek(target);
    FindNextUserEntry();
}

void DBIterator::Next() {
    if (!valid_) return;
    if (!using_owned_buf_) {
        if ((!range_deletes_ || range_deletes_->records.empty()) &&
            iter_->NextVisiblePut(read_seq_, &cur_key_view_, &cur_val_view_)) {
            return;
        }
        iter_->SkipCurrentKey();
    }
    FindNextUserEntry();
}

void DBIterator::FindNextUserEntry() {
    valid_ = false;
    using_owned_buf_ = false;
    const bool has_rd = (range_deletes_ && !range_deletes_->records.empty());

    while (iter_->Valid()) {
        SeqNo seq = iter_->Seq();
        if (seq > read_seq_) {
            iter_->Next();
            continue;
        }

        std::string_view key = iter_->Key();
        if (has_rd) {
            SeqNo cov_seq = 0;
            std::string_view cov_end;
            if (range_deletes_->FindCoveringSkip(key, seq, read_seq_, &cov_seq, &cov_end)) {
                // O(log N) GLORAN swath skip across ALL older SSTables/immutable MemTables!
                if (!iter_->SkipRange(cov_end, cov_seq)) {
                    // No child could skip the full swath (e.g., active MemTable has newer writes elsewhere);
                    // advance past all shadowed versions of the current key so forward progress is guaranteed!
                    iter_->SkipCurrentKey();
                }
                continue;
            }
        }

        ValueType type = iter_->Type();
        if (type == ValueType::kPut) {
            cur_key_view_ = key;
            cur_val_view_ = iter_->Value();
            valid_ = true;
            return;
        }

        if (type == ValueType::kDelete) {
            iter_->SkipCurrentKey();
            continue;
        }

        if (type == ValueType::kMerge) {
            owned_key_.assign(key.data(), key.size());
            merge_buf_.clear();
            bool has_base = false;
            std::string base_val;

            while (iter_->Valid() && iter_->Key() == owned_key_) {
                SeqNo eseq = iter_->Seq();
                if (eseq > read_seq_) {
                    iter_->Next();
                    continue;
                }
                if (has_rd && IsRangeDeleted(owned_key_, eseq)) {
                    iter_->SkipCurrentKey();
                    break;
                }
                ValueType et = iter_->Type();
                if (et == ValueType::kMerge) {
                    auto v = iter_->Value();
                    merge_buf_.emplace_back(v.data(), v.size());
                    iter_->Next();
                } else if (et == ValueType::kPut) {
                    auto v = iter_->Value();
                    base_val.assign(v.data(), v.size());
                    has_base = true;
                    iter_->SkipCurrentKey();
                    break;
                } else if (et == ValueType::kDelete) {
                    iter_->SkipCurrentKey();
                    break;
                } else {
                    iter_->Next();
                }
            }

            if (merge_op_) {
                std::vector<std::string_view> oldest_first;
                oldest_first.reserve(merge_buf_.size());
                for (auto rit = merge_buf_.rbegin(); rit != merge_buf_.rend(); ++rit) {
                    oldest_first.emplace_back(*rit);
                }
                std::string_view base_sv(base_val);
                if (merge_op_->FullMerge(owned_key_, has_base ? &base_sv : nullptr, oldest_first, &owned_value_)) {
                    using_owned_buf_ = true;
                    cur_key_view_ = owned_key_;
                    cur_val_view_ = owned_value_;
                    valid_ = true;
                    return;
                }
            } else if (!merge_buf_.empty()) {
                owned_value_ = std::move(merge_buf_.front());
                using_owned_buf_ = true;
                cur_key_view_ = owned_key_;
                cur_val_view_ = owned_value_;
                valid_ = true;
                return;
            }
        }
    }
}

} // namespace aether
