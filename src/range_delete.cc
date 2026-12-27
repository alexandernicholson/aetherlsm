#include "aether/range_delete.h"
#include <algorithm>
#include "aether/cpu_accel.h"

namespace aether {

std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot> GlobalRangeDeleteIndex::BuildSnapshot(
    std::vector<RangeRecord> recs) {
    std::sort(recs.begin(), recs.end(), [](const RangeRecord& a, const RangeRecord& b) {
        int c = FastCompare(a.start_key, b.start_key);
        if (c != 0) return c < 0;
        return a.seq > b.seq;
    });
    auto snap = std::make_shared<Snapshot>();
    snap->max_end_prefix.reserve(recs.size());
    for (size_t i = 0; i < recs.size(); ++i) {
        if (i == 0 || FastCompare(recs[i].end_key, snap->max_end_prefix.back()) > 0) {
            snap->max_end_prefix.push_back(recs[i].end_key);
        } else {
            snap->max_end_prefix.push_back(snap->max_end_prefix.back());
        }
    }
    snap->records = std::move(recs);
    return snap;
}

SeqNo GlobalRangeDeleteIndex::Snapshot::MaxCoveringSeq(std::string_view key, SeqNo read_seq) const noexcept {
    if (records.empty()) return 0;
    auto upper = std::upper_bound(records.begin(), records.end(), key,
                                  [](std::string_view k, const RangeRecord& r) {
                                      return FastCompare(k, r.start_key) < 0;
                                  });
    size_t idx = static_cast<size_t>(upper - records.begin());
    SeqNo max_seq = 0;
    // Reverse walk with max_end_prefix early termination!
    while (idx > 0) {
        --idx;
        if (FastCompare(max_end_prefix[idx], key) <= 0) break; // No earlier interval can reach `key`!
        const auto& r = records[idx];
        if (r.seq <= read_seq && r.seq > max_seq && FastCompare(key, r.end_key) < 0) {
            max_seq = r.seq;
        }
    }
    return max_seq;
}

bool GlobalRangeDeleteIndex::Snapshot::FindSkipEnd(std::string_view key, SeqNo entry_seq, SeqNo read_seq,
                                                   std::string* skip_to_out) const {
    if (records.empty()) return false;
    auto upper = std::upper_bound(records.begin(), records.end(), key,
                                  [](std::string_view k, const RangeRecord& r) {
                                      return FastCompare(k, r.start_key) < 0;
                                  });
    size_t idx = static_cast<size_t>(upper - records.begin());
    bool found = false;
    const std::string* best_end = nullptr;
    while (idx > 0) {
        --idx;
        if (FastCompare(max_end_prefix[idx], key) <= 0) break;
        const auto& r = records[idx];
        if (r.seq <= read_seq && r.seq > entry_seq && FastCompare(key, r.end_key) < 0) {
            if (!found || FastCompare(r.end_key, *best_end) > 0) {
                best_end = &r.end_key;
                found = true;
            }
        }
    }
    if (found && skip_to_out && best_end) *skip_to_out = *best_end;
    return found;
}

bool GlobalRangeDeleteIndex::Snapshot::FindCoveringSkip(std::string_view key, SeqNo entry_seq, SeqNo read_seq,
                                                        SeqNo* cov_seq_out, std::string_view* cov_end_out) const noexcept {
    if (records.empty()) return false;
    auto upper = std::upper_bound(records.begin(), records.end(), key,
                                  [](std::string_view k, const RangeRecord& r) {
                                      return FastCompare(k, r.start_key) < 0;
                                  });
    size_t idx = static_cast<size_t>(upper - records.begin());
    bool found = false;
    const RangeRecord* best = nullptr;
    while (idx > 0) {
        --idx;
        if (FastCompare(max_end_prefix[idx], key) <= 0) break;
        const auto& r = records[idx];
        if (r.seq <= read_seq && r.seq > entry_seq && FastCompare(key, r.end_key) < 0) {
            if (!found) {
                best = &r;
                found = true;
            } else {
                int ec = FastCompare(r.end_key, best->end_key);
                if (ec > 0 || (ec == 0 && r.seq > best->seq)) {
                    best = &r;
                }
            }
        }
    }
    if (found && best) {
        if (cov_seq_out) *cov_seq_out = best->seq;
        if (cov_end_out) *cov_end_out = best->end_key;
    }
    return found;
}

GlobalRangeDeleteIndex::GlobalRangeDeleteIndex()
    : current_(std::make_shared<Snapshot>()) {}

void GlobalRangeDeleteIndex::AddRangeDelete(std::string_view start_key, std::string_view end_key, SeqNo seq) {
    if (FastCompare(start_key, end_key) >= 0) return;

    std::lock_guard<std::mutex> lk(mu_);
    auto recs = current_->records;
    recs.push_back({std::string(start_key), std::string(end_key), seq});
    current_ = BuildSnapshot(std::move(recs));
    active_count_.store(current_->records.size(), std::memory_order_release);
}

std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot> GlobalRangeDeleteIndex::GetSnapshot() const {
    std::lock_guard<std::mutex> lk(mu_);
    return current_;
}

SeqNo GlobalRangeDeleteIndex::MaxCoveringSeq(std::string_view key, SeqNo read_seq) const {
    if (Empty()) return 0;
    auto snap = GetSnapshot();
    return snap->MaxCoveringSeq(key, read_seq);
}

void GlobalRangeDeleteIndex::GarbageCollect(SeqNo safe_gc_seq) {
    if (Empty() || safe_gc_seq == 0) return;
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<RangeRecord> kept;
    kept.reserve(current_->records.size());
    for (const auto& r : current_->records) {
        // Strictly `<` so an active snapshot at safe_gc_seq still sees r.seq == safe_gc_seq!
        if (r.seq >= safe_gc_seq) {
            kept.push_back(r);
        }
    }
    if (kept.size() != current_->records.size()) {
        current_ = BuildSnapshot(std::move(kept));
        active_count_.store(current_->records.size(), std::memory_order_release);
    }
}

std::vector<GlobalRangeDeleteIndex::RangeRecord> GlobalRangeDeleteIndex::ExportAll() const {
    auto snap = GetSnapshot();
    return snap->records;
}

void GlobalRangeDeleteIndex::ImportAll(std::vector<RangeRecord> records) {
    std::lock_guard<std::mutex> lk(mu_);
    current_ = BuildSnapshot(std::move(records));
    active_count_.store(current_->records.size(), std::memory_order_release);
}

} // namespace aether
