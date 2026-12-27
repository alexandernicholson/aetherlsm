#include "aether/compaction.h"
#include <algorithm>
#include <map>
#include "aether/cpu_accel.h"

namespace aether {

CompactionExecutor::CompactionExecutor(const Options& opts,
                                       TierManager* tier_mgr,
                                       ShardedS3FifoCache* block_cache,
                                       IoEngine* io_engine,
                                       Metrics* metrics,
                                       std::atomic<uint64_t>* next_file_id)
    : opts_(opts),
      tier_mgr_(tier_mgr),
      block_cache_(block_cache),
      io_engine_(io_engine),
      metrics_(metrics),
      next_file_id_(next_file_id) {}

uint64_t CompactionExecutor::LevelMaxBytes(uint32_t level) const noexcept {
    uint64_t cap = opts_.l1_max_bytes;
    for (uint32_t l = 1; l < level; ++l) {
        if (cap > (UINT64_MAX / opts_.level_size_multiplier)) return UINT64_MAX;
        cap *= opts_.level_size_multiplier;
    }
    return cap;
}

bool CompactionExecutor::RangesOverlap(const FileMeta& a, const FileMeta& b) noexcept {
    if (FastCompare(a.max_key, b.min_key) < 0) return false;
    if (FastCompare(b.max_key, a.min_key) < 0) return false;
    return true;
}

Status CompactionExecutor::FlushMemTable(const std::shared_ptr<const MemTable>& mem,
                                         SeqNo min_snapshot_seq,
                                         FileMeta* meta_out,
                                         std::shared_ptr<SSTableReader>* reader_out) {
    uint64_t fid = next_file_id_->fetch_add(1, std::memory_order_relaxed);
    std::string local_path = tier_mgr_->LocalSstPath(fid);

    SSTableBuilder builder(fid, 0, opts_);
    Status s = builder.Open(local_path);
    if (!s.ok()) return s;

    auto it = mem->NewIterator();
    it.SeekToFirst();

    std::string cur_key;
    std::vector<std::pair<SeqNo, std::string>> merge_ops; // newest -> oldest

    auto flush_merges = [&](bool has_base, SeqNo base_seq, const std::string& base_val) -> Status {
        if (merge_ops.empty()) return Status::OK();
        if (opts_.merge_operator && !has_base && merge_ops.size() > 1) {
            std::string acc = merge_ops.back().second;
            for (size_t i = merge_ops.size() - 1; i > 0; --i) {
                std::string next_acc;
                if (opts_.merge_operator->PartialMerge(cur_key, acc, merge_ops[i - 1].second, &next_acc)) {
                    acc = std::move(next_acc);
                    if (metrics_) metrics_->rollups_folded.fetch_add(1, std::memory_order_relaxed);
                } else {
                    for (const auto& [mseq, mval] : merge_ops) {
                        Status st = builder.Add(cur_key, mseq, ValueType::kMerge, mval);
                        if (!st.ok()) return st;
                    }
                    merge_ops.clear();
                    return Status::OK();
                }
            }
            SeqNo top_seq = merge_ops.front().first;
            merge_ops.clear();
            return builder.Add(cur_key, top_seq, ValueType::kMerge, acc);
        } else if (opts_.merge_operator && has_base) {
            std::vector<std::string_view> oldest_first;
            oldest_first.reserve(merge_ops.size());
            for (auto rit = merge_ops.rbegin(); rit != merge_ops.rend(); ++rit) {
                oldest_first.emplace_back(rit->second);
            }
            std::string_view bsv(base_val);
            std::string folded;
            SeqNo top_seq = merge_ops.front().first;
            if (opts_.merge_operator->FullMerge(cur_key, &bsv, oldest_first, &folded)) {
                if (metrics_) metrics_->rollups_folded.fetch_add(merge_ops.size(), std::memory_order_relaxed);
                merge_ops.clear();
                return builder.Add(cur_key, top_seq, ValueType::kPut, folded);
            }
        }
        for (const auto& [mseq, mval] : merge_ops) {
            Status st = builder.Add(cur_key, mseq, ValueType::kMerge, mval);
            if (!st.ok()) return st;
        }
        merge_ops.clear();
        if (has_base) return builder.Add(cur_key, base_seq, ValueType::kPut, base_val);
        return Status::OK();
    };

    while (it.Valid()) {
        cur_key.assign(it.Key().data(), it.Key().size());
        bool emitted_visible_for_snap = false;
        merge_ops.clear();

        while (it.Valid() && it.Key() == cur_key) {
            SeqNo seq = it.Seq();
            ValueType type = it.Type();
            std::string_view val = it.Value();

            if (seq > min_snapshot_seq) {
                s = builder.Add(cur_key, seq, type, val);
                if (!s.ok()) { builder.Abandon(); return s; }
                it.Next();
                continue;
            }

            if (emitted_visible_for_snap) {
                it.Next();
                continue;
            }

            if (type == ValueType::kMerge) {
                merge_ops.emplace_back(seq, std::string(val.data(), val.size()));
                it.Next();
                continue;
            }

            if (type == ValueType::kPut) {
                if (!merge_ops.empty()) {
                    s = flush_merges(true, seq, std::string(val.data(), val.size()));
                } else {
                    s = builder.Add(cur_key, seq, ValueType::kPut, val);
                }
                if (!s.ok()) { builder.Abandon(); return s; }
                emitted_visible_for_snap = true;
                it.Next();
                continue;
            }

            if (type == ValueType::kDelete) {
                if (!merge_ops.empty()) {
                    if (opts_.merge_operator) {
                        std::vector<std::string_view> oldest_first;
                        oldest_first.reserve(merge_ops.size());
                        for (auto rit = merge_ops.rbegin(); rit != merge_ops.rend(); ++rit) {
                            oldest_first.emplace_back(rit->second);
                        }
                        std::string folded;
                        SeqNo top_seq = merge_ops.front().first;
                        if (opts_.merge_operator->FullMerge(cur_key, nullptr, oldest_first, &folded)) {
                            if (metrics_) metrics_->rollups_folded.fetch_add(merge_ops.size(), std::memory_order_relaxed);
                            merge_ops.clear();
                            s = builder.Add(cur_key, top_seq, ValueType::kPut, folded);
                            if (!s.ok()) { builder.Abandon(); return s; }
                            emitted_visible_for_snap = true;
                            it.Next();
                            continue;
                        }
                    }
                    s = flush_merges(false, 0, {});
                    if (!s.ok()) { builder.Abandon(); return s; }
                }
                s = builder.Add(cur_key, seq, ValueType::kDelete, {});
                if (!s.ok()) { builder.Abandon(); return s; }
                emitted_visible_for_snap = true;
                it.Next();
                continue;
            }
            it.Next();
        }

        if (!merge_ops.empty()) {
            s = flush_merges(false, 0, {});
            if (!s.ok()) { builder.Abandon(); return s; }
        }
    }

    if (builder.NumEntries() == 0) {
        builder.Abandon();
        return Status::NotFound("Empty memtable flush");
    }

    FileMeta meta{};
    s = builder.Finish(&meta);
    if (!s.ok()) {
        builder.Abandon();
        return s;
    }

    if (metrics_) {
        metrics_->bytes_written_sst.fetch_add(meta.file_size, std::memory_order_relaxed);
        metrics_->flushes.fetch_add(1, std::memory_order_relaxed);
    }

    if (tier_mgr_->S3Enabled()) {
        s = tier_mgr_->UploadSst(&meta);
        if (!s.ok()) {
            ::unlink(local_path.c_str());
            return s;
        }
    }

    auto reader = std::make_shared<SSTableReader>(
        meta, local_path, block_cache_, io_engine_,
        tier_mgr_->MakeRemoteReadFn(), metrics_,
        opts_.use_mmap_reads, opts_.verify_checksums);
    s = reader->Open();
    if (!s.ok()) {
        tier_mgr_->DeleteImmediate(meta.file_id, true, meta.in_s3);
        return s;
    }

    tier_mgr_->RegisterLocalSst(meta.file_id, meta.file_size, meta.in_s3, reader);
    tier_mgr_->EnforceLocalBudget(meta.file_id);

    *meta_out = std::move(meta);
    *reader_out = std::move(reader);
    return Status::OK();
}

bool CompactionExecutor::PickCompaction(
    const std::vector<std::vector<std::shared_ptr<const SSTableReader>>>& levels,
    CompactionJob* job_out) const {
    if (levels.size() < 2) return false;

    auto expand_for_rollup = [&](uint32_t target_level, FileMeta& box) {
        if (!opts_.rollup_policy) return;
        std::string rmin;
        if (opts_.rollup_policy->TransformKey(target_level, box.min_key, &rmin) &&
            FastCompare(rmin, box.min_key) < 0) {
            box.min_key = std::move(rmin);
        }
    };

    if (levels[0].size() >= opts_.l0_compaction_trigger) {
        CompactionJob job;
        job.source_level = 0;
        job.target_level = 1;
        job.source_files = levels[0];

        FileMeta range_box{};
        range_box.min_key = job.source_files[0]->Meta().min_key;
        range_box.max_key = job.source_files[0]->Meta().max_key;
        for (size_t i = 1; i < job.source_files.size(); ++i) {
            if (FastCompare(job.source_files[i]->Meta().min_key, range_box.min_key) < 0)
                range_box.min_key = job.source_files[i]->Meta().min_key;
            if (FastCompare(job.source_files[i]->Meta().max_key, range_box.max_key) > 0)
                range_box.max_key = job.source_files[i]->Meta().max_key;
        }
        expand_for_rollup(1, range_box);

        for (const auto& f : levels[1]) {
            if (RangesOverlap(range_box, f->Meta())) job.target_files.push_back(f);
        }

        bool deeper_overlap = false;
        for (size_t l = 2; l < levels.size(); ++l) {
            for (const auto& f : levels[l]) {
                if (RangesOverlap(range_box, f->Meta())) { deeper_overlap = true; break; }
            }
            if (deeper_overlap) break;
        }
        job.is_bottommost = !deeper_overlap;
        job.is_trivial_move = false;
        *job_out = std::move(job);
        return true;
    }

    double best_score = 1.0;
    uint32_t best_level = 0;
    for (uint32_t l = 1; l + 1 < levels.size(); ++l) {
        uint64_t total = 0;
        for (const auto& f : levels[l]) total += f->Meta().file_size;
        double score = static_cast<double>(total) / static_cast<double>(LevelMaxBytes(l));
        if (score > best_score) {
            best_score = score;
            best_level = l;
        }
    }
    if (best_level == 0) return false;

    const auto& src_lvl = levels[best_level];
    const auto& dst_lvl = levels[best_level + 1];
    size_t best_idx = 0;
    uint64_t best_overlap_bytes = UINT64_MAX;
    for (size_t i = 0; i < src_lvl.size(); ++i) {
        FileMeta box = src_lvl[i]->Meta();
        expand_for_rollup(best_level + 1, box);
        uint64_t ov = 0;
        for (const auto& df : dst_lvl) {
            if (RangesOverlap(box, df->Meta())) ov += df->Meta().file_size;
        }
        if (ov < best_overlap_bytes) {
            best_overlap_bytes = ov;
            best_idx = i;
        }
    }

    CompactionJob job;
    job.source_level = best_level;
    job.target_level = best_level + 1;
    job.source_files.push_back(src_lvl[best_idx]);

    FileMeta range_box = src_lvl[best_idx]->Meta();
    expand_for_rollup(job.target_level, range_box);

    for (const auto& df : dst_lvl) {
        if (RangesOverlap(range_box, df->Meta())) job.target_files.push_back(df);
    }

    bool deeper_overlap = false;
    for (size_t l = best_level + 2; l < levels.size(); ++l) {
        for (const auto& f : levels[l]) {
            if (RangesOverlap(range_box, f->Meta())) { deeper_overlap = true; break; }
        }
        if (deeper_overlap) break;
    }
    job.is_bottommost = !deeper_overlap;
    job.is_trivial_move = job.target_files.empty() && !opts_.rollup_policy;
    *job_out = std::move(job);
    return true;
}

CompactionResult CompactionExecutor::ExecuteCompaction(
    const CompactionJob& job,
    SeqNo min_snapshot_seq,
    const std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot>& range_deletes) {
    CompactionResult res;
    res.source_level = job.source_level;
    res.target_level = job.target_level;

    if (job.is_trivial_move && job.source_files.size() == 1 && job.target_files.empty()) {
        auto f = job.source_files[0];
        FileMeta moved = f->Meta();
        moved.level = job.target_level;
        auto mut_f = std::const_pointer_cast<SSTableReader>(f);
        mut_f->SetLevel(job.target_level);
        res.deleted_file_ids.push_back(moved.file_id);
        res.new_files.push_back(moved);
        res.new_readers.push_back(std::move(mut_f));
        res.was_trivial_move = true;
        res.status = Status::OK();
        if (metrics_) metrics_->trivial_moves.fetch_add(1, std::memory_order_relaxed);
        return res;
    }

    std::vector<std::unique_ptr<InternalIterator>> iters;
    iters.reserve(job.source_files.size() + 1);
    for (const auto& f : job.source_files) {
        res.deleted_file_ids.push_back(f->Meta().file_id);
        iters.push_back(MakeSSTableIterator(f, /*fill_cache=*/false, opts_.s3.range_prefetch_blocks));
    }
    if (!job.target_files.empty()) {
        for (const auto& f : job.target_files) {
            res.deleted_file_ids.push_back(f->Meta().file_id);
        }
        iters.push_back(MakeLevelIterator(job.target_files, /*fill_cache=*/false, opts_.s3.range_prefetch_blocks));
    }

    MergingIterator merge_it(std::move(iters));
    merge_it.SeekToFirst();

    auto is_range_deleted = [&](std::string_view key, SeqNo seq) -> bool {
        if (!range_deletes || range_deletes->records.empty()) return false;
        return range_deletes->MaxCoveringSeq(key, min_snapshot_seq) > seq;
    };

    std::unique_ptr<SSTableBuilder> cur_builder;
    uint64_t cur_fid = 0;
    std::string cur_path;

    auto cleanup_on_error = [&]() {
        if (cur_builder) {
            cur_builder->Abandon();
            cur_builder.reset();
        }
        for (const auto& nf : res.new_files) {
            tier_mgr_->DeleteImmediate(nf.file_id, true, nf.in_s3);
        }
        res.new_files.clear();
        res.new_readers.clear();
    };

    auto finish_current_output = [&]() -> Status {
        if (!cur_builder) return Status::OK();
        if (cur_builder->NumEntries() == 0) {
            cur_builder->Abandon();
            cur_builder.reset();
            return Status::OK();
        }
        FileMeta meta{};
        Status s = cur_builder->Finish(&meta);
        cur_builder.reset();
        if (!s.ok()) return s;

        if (metrics_) metrics_->bytes_written_sst.fetch_add(meta.file_size, std::memory_order_relaxed);
        if (tier_mgr_->S3Enabled()) {
            s = tier_mgr_->UploadSst(&meta);
            if (!s.ok()) {
                ::unlink(cur_path.c_str());
                return s;
            }
        }
        auto rdr = std::make_shared<SSTableReader>(
            meta, cur_path, block_cache_, io_engine_,
            tier_mgr_->MakeRemoteReadFn(), metrics_,
            opts_.use_mmap_reads, opts_.verify_checksums);
        s = rdr->Open();
        if (!s.ok()) {
            tier_mgr_->DeleteImmediate(meta.file_id, true, meta.in_s3);
            return s;
        }

        tier_mgr_->RegisterLocalSst(meta.file_id, meta.file_size, meta.in_s3, rdr);
        tier_mgr_->EnforceLocalBudget(meta.file_id);

        if (job.is_bottommost && meta.max_seq > res.bottommost_max_seq) {
            res.bottommost_max_seq = meta.max_seq;
        }
        res.new_files.push_back(std::move(meta));
        res.new_readers.push_back(std::move(rdr));
        return Status::OK();
    };

    auto emit_entry = [&](std::string_view key, SeqNo seq, ValueType type, std::string_view val) -> Status {
        if (!cur_builder) {
            cur_fid = next_file_id_->fetch_add(1, std::memory_order_relaxed);
            cur_path = tier_mgr_->LocalSstPath(cur_fid);
            cur_builder = std::make_unique<SSTableBuilder>(cur_fid, job.target_level, opts_);
            Status s = cur_builder->Open(cur_path);
            if (!s.ok()) return s;
        }
        return cur_builder->Add(key, seq, type, val);
    };

    auto maybe_rotate_output = [&]() -> Status {
        if (cur_builder && cur_builder->EstimatedSize() >= opts_.target_file_size_base) {
            return finish_current_output();
        }
        return Status::OK();
    };

    const bool rollup_active = (opts_.rollup_policy != nullptr &&
                                job.target_level >= opts_.rollup_policy->MinLevel());

    struct PendingOut {
        std::string key;
        SeqNo seq;
        ValueType type;
        std::string val;
    };
    struct RolledBucket {
        std::vector<std::pair<SeqNo, std::string>> items;
    };
    std::map<std::string, RolledBucket> rollup_buckets;
    std::unordered_map<std::string, SeqNo> bucket_delete_seq;
    std::vector<PendingOut> rollup_deferred_out;

    auto emit_or_buffer = [&](std::string_view key, SeqNo seq, ValueType type, std::string_view val) -> Status {
        if (rollup_active) {
            rollup_deferred_out.push_back({std::string(key), seq, type, std::string(val)});
            return Status::OK();
        }
        return emit_entry(key, seq, type, val);
    };

    std::string cur_key;
    std::vector<std::pair<SeqNo, std::string>> merge_ops;

    while (merge_it.Valid()) {
        cur_key.assign(merge_it.Key().data(), merge_it.Key().size());
        bool emitted_for_snap = false;
        merge_ops.clear();

        auto handle_resolved_put = [&](SeqNo seq, std::string_view val) -> Status {
            if (rollup_active && seq <= min_snapshot_seq) {
                std::string rolled_key;
                if (opts_.rollup_policy->TransformKey(job.target_level, cur_key, &rolled_key)) {
                    rollup_buckets[std::move(rolled_key)].items.emplace_back(seq, std::string(val));
                    return Status::OK();
                }
            }
            return emit_or_buffer(cur_key, seq, ValueType::kPut, val);
        };

        while (merge_it.Valid() && merge_it.Key() == cur_key) {
            SeqNo seq = merge_it.Seq();
            ValueType type = merge_it.Type();
            std::string_view val = merge_it.Value();

            if (seq > min_snapshot_seq) {
                Status s = emit_or_buffer(cur_key, seq, type, val);
                if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                merge_it.Next();
                continue;
            }

            if (emitted_for_snap) {
                merge_it.Next();
                continue;
            }

            if (is_range_deleted(cur_key, seq)) {
                emitted_for_snap = true;
                merge_it.Next();
                continue;
            }

            if (type == ValueType::kMerge) {
                merge_ops.emplace_back(seq, std::string(val.data(), val.size()));
                merge_it.Next();
                continue;
            }

            if (type == ValueType::kPut) {
                if (!merge_ops.empty() && opts_.merge_operator) {
                    std::vector<std::string_view> oldest_first;
                    oldest_first.reserve(merge_ops.size());
                    for (auto rit = merge_ops.rbegin(); rit != merge_ops.rend(); ++rit) {
                        oldest_first.emplace_back(rit->second);
                    }
                    std::string folded;
                    SeqNo top_seq = merge_ops.front().first;
                    if (opts_.merge_operator->FullMerge(cur_key, &val, oldest_first, &folded)) {
                        if (metrics_) metrics_->rollups_folded.fetch_add(merge_ops.size(), std::memory_order_relaxed);
                        merge_ops.clear();
                        Status s = handle_resolved_put(top_seq, folded);
                        if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                        emitted_for_snap = true;
                        merge_it.Next();
                        continue;
                    }
                }
                for (const auto& [mseq, mval] : merge_ops) {
                    Status s = emit_or_buffer(cur_key, mseq, ValueType::kMerge, mval);
                    if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                }
                merge_ops.clear();
                Status s = handle_resolved_put(seq, val);
                if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                emitted_for_snap = true;
                merge_it.Next();
                continue;
            }

            if (type == ValueType::kDelete) {
                if (rollup_active) {
                    auto& dseq = bucket_delete_seq[cur_key];
                    if (seq > dseq) dseq = seq;
                }
                if (!merge_ops.empty() && opts_.merge_operator) {
                    std::vector<std::string_view> oldest_first;
                    oldest_first.reserve(merge_ops.size());
                    for (auto rit = merge_ops.rbegin(); rit != merge_ops.rend(); ++rit) {
                        oldest_first.emplace_back(rit->second);
                    }
                    std::string folded;
                    SeqNo top_seq = merge_ops.front().first;
                    if (opts_.merge_operator->FullMerge(cur_key, nullptr, oldest_first, &folded)) {
                        if (metrics_) metrics_->rollups_folded.fetch_add(merge_ops.size(), std::memory_order_relaxed);
                        merge_ops.clear();
                        Status s = handle_resolved_put(top_seq, folded);
                        if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                        emitted_for_snap = true;
                        merge_it.Next();
                        continue;
                    }
                }
                for (const auto& [mseq, mval] : merge_ops) {
                    Status s = emit_or_buffer(cur_key, mseq, ValueType::kMerge, mval);
                    if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                }
                merge_ops.clear();
                if (!job.is_bottommost) {
                    Status s = emit_or_buffer(cur_key, seq, ValueType::kDelete, {});
                    if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                }
                emitted_for_snap = true;
                merge_it.Next();
                continue;
            }

            merge_it.Next();
        }

        if (!merge_ops.empty()) {
            if (opts_.merge_operator && job.is_bottommost) {
                std::vector<std::string_view> oldest_first;
                oldest_first.reserve(merge_ops.size());
                for (auto rit = merge_ops.rbegin(); rit != merge_ops.rend(); ++rit) {
                    oldest_first.emplace_back(rit->second);
                }
                std::string folded;
                SeqNo top_seq = merge_ops.front().first;
                if (opts_.merge_operator->FullMerge(cur_key, nullptr, oldest_first, &folded)) {
                    if (metrics_) metrics_->rollups_folded.fetch_add(merge_ops.size(), std::memory_order_relaxed);
                    Status s = handle_resolved_put(top_seq, folded);
                    if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                    merge_ops.clear();
                }
            } else if (opts_.merge_operator && merge_ops.size() > 1) {
                std::string acc = merge_ops.back().second;
                bool ok = true;
                for (size_t i = merge_ops.size() - 1; i > 0; --i) {
                    std::string nxt;
                    if (opts_.merge_operator->PartialMerge(cur_key, acc, merge_ops[i - 1].second, &nxt)) {
                        acc = std::move(nxt);
                        if (metrics_) metrics_->rollups_folded.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if (ok) {
                    Status s = emit_or_buffer(cur_key, merge_ops.front().first, ValueType::kMerge, acc);
                    if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
                    merge_ops.clear();
                }
            }
            for (const auto& [mseq, mval] : merge_ops) {
                Status s = emit_or_buffer(cur_key, mseq, ValueType::kMerge, mval);
                if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
            }
            merge_ops.clear();
        }

        if (!rollup_active) {
            Status rot_s = maybe_rotate_output();
            if (!rot_s.ok()) { cleanup_on_error(); res.status = rot_s; return res; }
        }
    }

    if (rollup_active) {
        // Fold all rollup buckets (oldest -> newest), strictly respecting both point tombstones
        // and GLORAN range tombstones on the target rolled key (fixes Neon H1 completely!)
        for (auto& [bk, bucket] : rollup_buckets) {
            SeqNo del_cutoff = 0;
            auto dit = bucket_delete_seq.find(bk);
            if (dit != bucket_delete_seq.end()) del_cutoff = dit->second;

            std::vector<std::pair<SeqNo, std::string>> live_items;
            live_items.reserve(bucket.items.size());
            for (auto& item : bucket.items) {
                if (del_cutoff > 0 && item.first < del_cutoff) continue;
                if (is_range_deleted(bk, item.first)) continue;
                live_items.push_back(std::move(item));
            }
            if (live_items.empty()) continue;

            std::sort(live_items.begin(), live_items.end(),
                      [](const auto& a, const auto& b) { return a.first < b.first; }); // seq ASC!
            SeqNo cur_seq = live_items.front().first;
            std::string acc = std::move(live_items.front().second);
            for (size_t i = 1; i < live_items.size(); ++i) {
                if (opts_.merge_operator) {
                    std::string next_acc;
                    if (opts_.merge_operator->PartialMerge(bk, acc, live_items[i].second, &next_acc)) {
                        acc = std::move(next_acc);
                        cur_seq = live_items[i].first;
                        if (metrics_) metrics_->rollups_folded.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                }
                // PartialMerge declined or no merge op: preserve previous entry and start new value
                rollup_deferred_out.push_back({bk, cur_seq, ValueType::kPut, std::move(acc)});
                cur_seq = live_items[i].first;
                acc = std::move(live_items[i].second);
            }
            rollup_deferred_out.push_back({bk, cur_seq, ValueType::kPut, std::move(acc)});
        }

        // Strict global (key ASC, seq DESC) sort guarantees valid, non-overlapping SSTables even with snapshots!
        std::sort(rollup_deferred_out.begin(), rollup_deferred_out.end(),
                  [](const PendingOut& a, const PendingOut& b) {
                      int cmp = FastCompare(a.key, b.key);
                      if (cmp != 0) return cmp < 0;
                      return a.seq > b.seq;
                  });

        for (size_t i = 0; i < rollup_deferred_out.size(); ++i) {
            const auto& out = rollup_deferred_out[i];
            Status s = emit_entry(out.key, out.seq, out.type, out.val);
            if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }
            bool is_last_of_key = (i + 1 == rollup_deferred_out.size()) ||
                                  (rollup_deferred_out[i + 1].key != out.key);
            if (is_last_of_key) {
                Status rot_s = maybe_rotate_output();
                if (!rot_s.ok()) { cleanup_on_error(); res.status = rot_s; return res; }
            }
        }
    }

    Status s = finish_current_output();
    if (!s.ok()) { cleanup_on_error(); res.status = s; return res; }

    if (metrics_) metrics_->compactions.fetch_add(1, std::memory_order_relaxed);
    res.status = Status::OK();
    return res;
}

} // namespace aether
