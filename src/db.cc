#include "aether/db.h"
#include <unistd.h>
#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <unordered_set>

namespace fs = std::filesystem;

namespace aether {

namespace {
std::atomic<uint32_t> g_next_reader_slot{0};
} // namespace

uint32_t AetherDB::ThreadSlotIndex() noexcept {
    thread_local uint32_t slot = g_next_reader_slot.fetch_add(1, std::memory_order_relaxed) & (kReaderSlots - 1);
    return slot;
}

AetherDB::ReadGuard::ReadGuard(AetherDB* db) noexcept {
    slot_idx_ = ThreadSlotIndex();
    slot_ = &db->reader_slots_[slot_idx_];
    slot_->Lock();
    uint64_t gv = db->sv_version_.load(std::memory_order_acquire);
    if (slot_->cached_version != gv || !slot_->cached_sv) {
        slot_->cached_sv = db->sv_ptr_.load(std::memory_order_acquire);
        slot_->cached_version = gv;
    }
    sv_ = slot_->cached_sv;
}

AetherDB::AetherDB(std::string db_dir, Options opts)
    : db_dir_(std::move(db_dir)), opts_(std::move(opts)) {
    levels_.resize(opts_.max_levels);
}

AetherDB::~AetherDB() {
    Close();
}

std::string AetherDB::WalPath(uint64_t wal_id) const {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "/wal_%012llu.log", static_cast<unsigned long long>(wal_id));
    return db_dir_ + buf;
}

Status AetherDB::Open(const std::string& db_dir, const Options& opts, std::unique_ptr<AetherDB>* db_out) {
    if (opts.max_levels < 2 || opts.level_size_multiplier < 2) {
        return Status::InvalidArgument("Options require max_levels >= 2 and level_size_multiplier >= 2");
    }
    std::error_code ec;
    fs::create_directories(db_dir, ec);
    if (ec) return Status::IOError("Failed to create db_dir: " + ec.message());

    auto db = std::unique_ptr<AetherDB>(new AetherDB(db_dir, opts));
    Status s = db->Init();
    if (!s.ok()) return s;
    *db_out = std::move(db);
    return Status::OK();
}

Status AetherDB::Init() {
    io_engine_ = std::make_unique<IoEngine>(opts_.use_io_uring);
    block_cache_ = std::make_unique<ShardedS3FifoCache>(opts_.block_cache_bytes);
    tier_mgr_ = std::make_unique<TierManager>(db_dir_, opts_.s3, &metrics_);
    manifest_mgr_ = std::make_unique<ManifestManager>(db_dir_, tier_mgr_->Store());
    compactor_ = std::make_unique<CompactionExecutor>(
        opts_, tier_mgr_.get(), block_cache_.get(), io_engine_.get(), &metrics_, &next_file_id_);

    // 1. Load latest Manifest (fail closed on non-NotFound errors!)
    ManifestState mst{};
    Status ms = manifest_mgr_->LoadLatest(&mst);
    if (!ms.ok() && !ms.is_not_found()) {
        return ms;
    }

    std::unordered_set<uint64_t> live_file_ids;
    if (ms.ok()) {
        manifest_epoch_ = mst.epoch;
        next_file_id_.store(std::max<uint64_t>(mst.next_file_id, 1), std::memory_order_relaxed);
        next_seq_.store(mst.last_seq + 1, std::memory_order_relaxed);
        uint64_t min_wal = std::max<uint64_t>(mst.active_wal_id, 1);
        active_wal_id_.store(min_wal, std::memory_order_relaxed);
        active_mem_min_wal_id_ = min_wal;
        range_deletes_.ImportAll(std::move(mst.range_deletes));

        for (auto& fm : mst.files) {
            if (fm.level >= opts_.max_levels) {
                return Status::InvalidArgument("Manifest contains file at level >= opts.max_levels");
            }
            live_file_ids.insert(fm.file_id);
            std::string lpath = tier_mgr_->LocalSstPath(fm.file_id);
            auto rdr = std::make_shared<SSTableReader>(
                fm, lpath, block_cache_.get(), io_engine_.get(),
                tier_mgr_->MakeRemoteReadFn(), &metrics_,
                opts_.use_mmap_reads, opts_.verify_checksums);
            Status rs = rdr->Open();
            if (!rs.ok()) return rs;
            tier_mgr_->RegisterLocalSst(fm.file_id, fm.file_size, fm.in_s3, rdr);
            levels_[fm.level].push_back(std::move(rdr));
        }
        std::sort(levels_[0].begin(), levels_[0].end(),
                  [](const auto& a, const auto& b) { return a->Meta().file_id > b->Meta().file_id; });
        for (uint32_t l = 1; l < opts_.max_levels; ++l) {
            std::sort(levels_[l].begin(), levels_[l].end(),
                      [](const auto& a, const auto& b) {
                          return FastCompare(a->Meta().min_key, b->Meta().min_key) < 0;
                      });
        }
        l0_file_count_.store(static_cast<uint32_t>(levels_[0].size()), std::memory_order_relaxed);
        // Enforce local disk cache budget on reload
        tier_mgr_->EnforceLocalBudget();
    }

    // Startup cleanup of local orphan sst_*.sst files not referenced by Manifest
    std::error_code ec;
    for (const auto& entry : fs::directory_iterator(db_dir_, ec)) {
        if (!entry.is_regular_file()) continue;
        std::string fname = entry.path().filename().string();
        if (fname.rfind("sst_", 0) == 0 && fname.size() > 8 && fname.substr(fname.size() - 4) == ".sst") {
            uint64_t fid = std::strtoull(fname.c_str() + 4, nullptr, 10);
            if (live_file_ids.count(fid) == 0) {
                ::unlink(entry.path().c_str());
            }
        }
    }

    // 2. Create active MemTable and replay surviving WALs >= active_wal_id_
    active_mem_ = std::make_shared<MemTable>(next_mem_id_.fetch_add(1, std::memory_order_relaxed));

    std::vector<std::pair<uint64_t, std::string>> wal_files;
    uint64_t min_needed_wal = active_wal_id_.load(std::memory_order_relaxed);
    for (const auto& entry : fs::directory_iterator(db_dir_, ec)) {
        if (!entry.is_regular_file()) continue;
        std::string fname = entry.path().filename().string();
        if (fname.rfind("wal_", 0) == 0 && fname.size() > 8 && fname.substr(fname.size() - 4) == ".log") {
            uint64_t wid = std::strtoull(fname.c_str() + 4, nullptr, 10);
            if (wid >= min_needed_wal) {
                wal_files.emplace_back(wid, entry.path().string());
            } else {
                ::unlink(entry.path().c_str());
            }
        }
    }
    std::sort(wal_files.begin(), wal_files.end());

    SeqNo max_recovered_seq = next_seq_.load(std::memory_order_relaxed) - 1;
    bool replayed_any = false;
    for (const auto& [wid, wpath] : wal_files) {
        Status ws = WalReader::Replay(
            wpath,
            [&](const WalReader::RecoveredOp& op) {
                replayed_any = true;
                if (op.type == ValueType::kRangeDelete) {
                    range_deletes_.AddRangeDelete(op.key, op.value, op.seq);
                } else {
                    active_mem_->Add(op.seq, op.type, op.key, op.value);
                }
            },
            &max_recovered_seq);
        if (!ws.ok()) return ws;
        if (wid >= active_wal_id_.load(std::memory_order_relaxed)) {
            active_wal_id_.store(wid + 1, std::memory_order_relaxed);
        }
    }
    if (replayed_any && !wal_files.empty()) {
        // Keep earliest replayed WAL ID pinned until active_mem_ actually flushes! (Neon C3 fix!)
        active_mem_min_wal_id_ = wal_files.front().first;
    } else {
        active_mem_min_wal_id_ = active_wal_id_.load(std::memory_order_relaxed);
    }
    active_mem_bytes_.store(active_mem_->ApproxBytes(), std::memory_order_relaxed);

    if (max_recovered_seq >= next_seq_.load(std::memory_order_relaxed)) {
        next_seq_.store(max_recovered_seq + 1, std::memory_order_relaxed);
    }

    wal_ = std::make_shared<WalWriter>(opts_.buffered_wal);
    if (opts_.enable_wal) {
        Status ws = wal_->Open(WalPath(active_wal_id_.load(std::memory_order_relaxed)));
        if (!ws.ok()) return ws;
    }

    {
        std::lock_guard<std::mutex> lk(state_mu_);
        InstallSuperVersionLocked();
    }

    flush_thread_ = std::thread([this]() { BackgroundFlushLoop(); });
    if (opts_.enable_background_compaction) {
        uint32_t ncomp = std::max<uint32_t>(1, opts_.max_compaction_threads);
        for (uint32_t i = 0; i < ncomp; ++i) {
            compaction_threads_.emplace_back([this]() { BackgroundCompactionLoop(); });
        }
    }
    return Status::OK();
}

void AetherDB::InstallSuperVersionLocked() {
    auto next_sv = std::make_shared<SuperVersion>();
    uint64_t next_ver = sv_version_.load(std::memory_order_relaxed) + 1;
    next_sv->version = next_ver;
    next_sv->active_mem = active_mem_;
    next_sv->active_wal = wal_;
    next_sv->imm_mems.reserve(imm_mems_.size());
    for (const auto& [m, wid] : imm_mems_) {
        next_sv->imm_mems.push_back(m);
    }
    next_sv->levels = levels_;
    next_sv->range_deletes = range_deletes_.Empty() ? nullptr : range_deletes_.GetSnapshot();

    auto old_sv = current_sv_;
    current_sv_ = next_sv;

    // Strict simultaneous 64-slot epoch barrier (Neon C3 fix!):
    // Acquire ALL 64 slots in ascending order (0..63) before publishing next_sv so NO writer on next_sv
    // can allocate a lower seqno than a lingering writer on old_sv! Deadlock-free because ReadGuard
    // holds at most 1 slot and never acquires state_mu_.
    for (size_t i = 0; i < kReaderSlots; ++i) {
        reader_slots_[i].Lock();
    }
    sv_ptr_.store(next_sv.get(), std::memory_order_release);
    sv_version_.store(next_ver, std::memory_order_release);
    for (size_t i = 0; i < kReaderSlots; ++i) {
        reader_slots_[i].cached_sv = next_sv.get();
        reader_slots_[i].cached_version = next_ver;
    }
    for (size_t i = kReaderSlots; i-- > 0; ) {
        reader_slots_[i].Unlock();
    }
}

std::shared_ptr<const SuperVersion> AetherDB::PinSuperVersion() const {
    std::lock_guard<std::mutex> lk(state_mu_);
    return current_sv_;
}

SeqNo AetherDB::SafePublishedSeq() const noexcept {
    SeqNo cur = next_seq_.load(std::memory_order_acquire);
    SeqNo min_inf = cur;
    for (size_t i = 0; i < kReaderSlots; ++i) {
        SeqNo s = reader_slots_[i].inflight_seq.load(std::memory_order_acquire);
        if (s < min_inf) min_inf = s;
    }
    SeqNo prd = pending_rd_seq_.load(std::memory_order_acquire);
    if (prd < min_inf) min_inf = prd;
    return (min_inf > 0) ? (min_inf - 1) : 0;
}

SeqNo AetherDB::MinSnapshotSeq() const {
    std::lock_guard<std::mutex> lk(snap_mu_);
    if (active_snapshots_.empty()) {
        return SafePublishedSeq();
    }
    return std::min(*active_snapshots_.begin(), SafePublishedSeq());
}

SeqNo AetherDB::GlobalMinLiveSeqLocked() const {
    SeqNo m = kMaxSeqNo;
    if (active_mem_ && !active_mem_->Empty()) m = std::min(m, active_mem_->MinSeq());
    for (const auto& [im, wid] : imm_mems_) {
        if (!im->Empty()) m = std::min(m, im->MinSeq());
    }
    for (const auto& lvl : levels_) {
        for (const auto& f : lvl) {
            if (f->Meta().num_entries > 0) m = std::min(m, f->Meta().min_seq);
        }
    }
    // Fold in-flight writers & pending range deletes so GLORAN GC NEVER drops a range delete
    // covering an in-flight writer's seqno! (Neon C4 / Carbon M5 fix!)
    for (size_t i = 0; i < kReaderSlots; ++i) {
        SeqNo s = reader_slots_[i].inflight_seq.load(std::memory_order_acquire);
        if (s < m) m = s;
    }
    SeqNo prd = pending_rd_seq_.load(std::memory_order_acquire);
    if (prd < m) m = prd;
    return m;
}

const Snapshot* AetherDB::GetSnapshot() {
    auto* snap = new Snapshot();
    std::lock_guard<std::mutex> lk(snap_mu_);
    // Contiguous published watermark guarantees snapshots NEVER expose uncommitted seqnos or partial batches! (Neon H2)
    snap->seq = SafePublishedSeq();
    active_snapshots_.insert(snap->seq);
    return snap;
}

void AetherDB::ReleaseSnapshot(const Snapshot* snap) {
    if (!snap) return;
    {
        std::lock_guard<std::mutex> lk(snap_mu_);
        auto it = active_snapshots_.find(snap->seq);
        if (it != active_snapshots_.end()) active_snapshots_.erase(it);
    }
    delete snap;
}

Status AetherDB::Put(std::string_view key, std::string_view value, const WriteOptions& wo) {
    Status rs = MaybeRotateMemTable(false);
    if (!rs.ok()) return rs;

    uint64_t prefix8 = LoadPrefix8BE(key);
    uint8_t fp8 = Fingerprint8(FastHash64(key));

    ReadGuard rg(this);
    const SuperVersion* sv = rg.Get();
    rg.SetInflightSeq(next_seq_.load(std::memory_order_acquire));
    SeqNo seq = next_seq_.fetch_add(1, std::memory_order_acq_rel);
    rg.SetInflightSeq(seq);

    if (opts_.enable_wal && !wo.disable_wal) {
        Status ws = sv->active_wal->AppendSingle(seq, ValueType::kPut, key, value, wo.sync || opts_.sync_wal);
        if (!ws.ok()) return ws;
        HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].bytes_written_wal, key.size() + value.size() + 33);
    }

    sv->active_mem->AddPrehashed(seq, ValueType::kPut, key, value, prefix8, fp8);
    active_mem_bytes_.fetch_add(sizeof(MemEntry) + key.size() + value.size() + 16, std::memory_order_relaxed);
    HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].puts);
    return Status::OK();
}

Status AetherDB::Delete(std::string_view key, const WriteOptions& wo) {
    Status rs = MaybeRotateMemTable(false);
    if (!rs.ok()) return rs;

    uint64_t prefix8 = LoadPrefix8BE(key);
    uint8_t fp8 = Fingerprint8(FastHash64(key));

    ReadGuard rg(this);
    const SuperVersion* sv = rg.Get();
    rg.SetInflightSeq(next_seq_.load(std::memory_order_acquire));
    SeqNo seq = next_seq_.fetch_add(1, std::memory_order_acq_rel);
    rg.SetInflightSeq(seq);

    if (opts_.enable_wal && !wo.disable_wal) {
        Status ws = sv->active_wal->AppendSingle(seq, ValueType::kDelete, key, {}, wo.sync || opts_.sync_wal);
        if (!ws.ok()) return ws;
        HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].bytes_written_wal, key.size() + 33);
    }

    sv->active_mem->AddPrehashed(seq, ValueType::kDelete, key, {}, prefix8, fp8);
    active_mem_bytes_.fetch_add(sizeof(MemEntry) + key.size() + 16, std::memory_order_relaxed);
    HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].deletes);
    return Status::OK();
}

Status AetherDB::Merge(std::string_view key, std::string_view delta, const WriteOptions& wo) {
    Status rs = MaybeRotateMemTable(false);
    if (!rs.ok()) return rs;

    uint64_t prefix8 = LoadPrefix8BE(key);
    uint8_t fp8 = Fingerprint8(FastHash64(key));

    ReadGuard rg(this);
    const SuperVersion* sv = rg.Get();
    rg.SetInflightSeq(next_seq_.load(std::memory_order_acquire));
    SeqNo seq = next_seq_.fetch_add(1, std::memory_order_acq_rel);
    rg.SetInflightSeq(seq);

    if (opts_.enable_wal && !wo.disable_wal) {
        Status ws = sv->active_wal->AppendSingle(seq, ValueType::kMerge, key, delta, wo.sync || opts_.sync_wal);
        if (!ws.ok()) return ws;
        HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].bytes_written_wal, key.size() + delta.size() + 33);
    }

    sv->active_mem->AddPrehashed(seq, ValueType::kMerge, key, delta, prefix8, fp8);
    active_mem_bytes_.fetch_add(sizeof(MemEntry) + key.size() + delta.size() + 16, std::memory_order_relaxed);
    HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].merges);
    return Status::OK();
}

Status AetherDB::DeleteRange(std::string_view start_key, std::string_view end_key, const WriteOptions& wo) {
    if (FastCompare(start_key, end_key) >= 0) return Status::OK();

    SeqNo rd_seq = 0;
    {
        ReadGuard rg(this);
        const SuperVersion* sv = rg.Get();
        rg.SetInflightSeq(next_seq_.load(std::memory_order_acquire));
        rd_seq = next_seq_.fetch_add(1, std::memory_order_acq_rel);
        rg.SetInflightSeq(rd_seq);

        if (opts_.enable_wal && !wo.disable_wal) {
            Status ws = sv->active_wal->AppendSingle(rd_seq, ValueType::kRangeDelete, start_key, end_key,
                                                     wo.sync || opts_.sync_wal);
            if (!ws.ok()) return ws;
            HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].bytes_written_wal, start_key.size() + end_key.size() + 33);
        }
        range_deletes_.AddRangeDelete(start_key, end_key, rd_seq);
        pending_rd_count_.fetch_add(1, std::memory_order_acq_rel);
        SeqNo prev_prd = pending_rd_seq_.load(std::memory_order_relaxed);
        while (rd_seq < prev_prd &&
               !pending_rd_seq_.compare_exchange_weak(prev_prd, rd_seq, std::memory_order_release, std::memory_order_relaxed)) {}
    }

    {
        std::lock_guard<std::mutex> lk(state_mu_);
        InstallSuperVersionLocked();
        if (pending_rd_count_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            pending_rd_seq_.store(kMaxSeqNo, std::memory_order_release);
        }
    }
    metrics_.range_deletes.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
}

Status AetherDB::Write(const WriteBatch& batch, const WriteOptions& wo) {
    if (batch.Empty()) return Status::OK();
    Status rs = MaybeRotateMemTable(false);
    if (!rs.ok()) return rs;

    const bool multi_op = (batch.Count() > 1);
    if (multi_op) active_batches_.fetch_add(1, std::memory_order_acq_rel);
    struct BatchGuard {
        std::atomic<uint32_t>* cnt;
        ~BatchGuard() noexcept { if (cnt) cnt->fetch_sub(1, std::memory_order_release); }
    } bg{multi_op ? &active_batches_ : nullptr};

    bool has_range_delete = false;
    {
        ReadGuard rg(this);
        const SuperVersion* sv = rg.Get();
        rg.SetInflightSeq(next_seq_.load(std::memory_order_acquire));
        SeqNo base_seq = next_seq_.fetch_add(batch.Count(), std::memory_order_acq_rel);
        rg.SetInflightSeq(base_seq);

        if (opts_.enable_wal && !wo.disable_wal) {
            Status ws = sv->active_wal->AppendBatch(base_seq, batch, wo.sync || opts_.sync_wal);
            if (!ws.ok()) return ws;
            HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].bytes_written_wal, batch.approx_bytes);
        }

        auto* mem = sv->active_mem.get();
        for (size_t i = 0; i < batch.ops.size(); ++i) {
            const auto& op = batch.ops[i];
            if (op.type == ValueType::kRangeDelete) {
                range_deletes_.AddRangeDelete(op.key, op.value, base_seq + i);
                has_range_delete = true;
            } else {
                mem->Add(base_seq + i, op.type, op.key, op.value);
            }
        }
        active_mem_bytes_.fetch_add(batch.approx_bytes + batch.Count() * sizeof(MemEntry), std::memory_order_relaxed);
        HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].puts, batch.Count());
        if (has_range_delete) {
            pending_rd_count_.fetch_add(1, std::memory_order_acq_rel);
            SeqNo prev_prd = pending_rd_seq_.load(std::memory_order_relaxed);
            while (base_seq < prev_prd &&
                   !pending_rd_seq_.compare_exchange_weak(prev_prd, base_seq, std::memory_order_release, std::memory_order_relaxed)) {}
        }
    }

    if (has_range_delete) {
        std::lock_guard<std::mutex> lk(state_mu_);
        InstallSuperVersionLocked();
        if (pending_rd_count_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            pending_rd_seq_.store(kMaxSeqNo, std::memory_order_release);
        }
    }
    return Status::OK();
}

Status AetherDB::MaybeRotateMemTable(bool force) {
    // Safe lock-free atomic check (ZERO raw sv_ptr_ dereference -> fixes Carbon C3 / Neon C7 UAF!)
    if (!force && active_mem_bytes_.load(std::memory_order_relaxed) < opts_.memtable_size_bytes) {
        // Check L0 write slowdown/stop backpressure (Helium H3.6)
        uint32_t l0n = l0_file_count_.load(std::memory_order_relaxed);
        if (l0n < opts_.l0_slowdown_trigger) return Status::OK();
        if (l0n >= opts_.l0_stop_trigger && !shutting_down_.load(std::memory_order_acquire)) {
            metrics_.write_stalls.fetch_add(1, std::memory_order_relaxed);
            compact_cv_.notify_one();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return Status::OK();
    }

    std::unique_lock<std::mutex> lk(state_mu_);
    if (!force && active_mem_->ApproxBytes() < opts_.memtable_size_bytes) {
        return Status::OK();
    }
    if (force && active_mem_->Empty()) {
        return Status::OK();
    }

    while (imm_mems_.size() >= opts_.max_immutable_memtables && !shutting_down_.load(std::memory_order_acquire)) {
        metrics_.write_stalls.fetch_add(1, std::memory_order_relaxed);
        flush_cv_.notify_one();
        flush_done_cv_.wait_for(lk, std::chrono::milliseconds(5));
    }

    // Re-check after wait so two racing threads don't create a spurious empty rotation! (Carbon M25)
    if (!force && active_mem_->ApproxBytes() < opts_.memtable_size_bytes) {
        return Status::OK();
    }
    if (force && active_mem_->Empty()) {
        return Status::OK();
    }

    // Open NEW WAL *BEFORE* mutating active_mem_ / imm_mems_ (Neon H5 / Helium C3.3!)
    uint64_t next_wid = active_wal_id_.load(std::memory_order_relaxed) + 1;
    std::shared_ptr<WalWriter> new_wal = std::make_shared<WalWriter>(opts_.buffered_wal);
    if (opts_.enable_wal) {
        Status ws = new_wal->Open(WalPath(next_wid));
        if (!ws.ok()) return ws;
    }

    uint64_t old_wal_min = active_mem_min_wal_id_;
    auto old_mem = active_mem_;
    old_mem->SetImmutable(kMaxSeqNo);
    imm_mems_.push_front({old_mem, old_wal_min});
    active_mem_ = std::make_shared<MemTable>(next_mem_id_.fetch_add(1, std::memory_order_relaxed));
    active_mem_bytes_.store(0, std::memory_order_relaxed);
    active_wal_id_.store(next_wid, std::memory_order_release);
    active_mem_min_wal_id_ = next_wid;

    auto old_wal = std::move(wal_);
    wal_ = std::move(new_wal);

    // InstallSuperVersionLocked sweeps all 64 slots, guaranteeing every in-flight writer
    // finishes writing into old_mem & old_wal BEFORE state_mu_ is released for Flush!
    InstallSuperVersionLocked();
    // All writers into old_mem have drained -> current next_seq_ is strictly > every seq in old_mem!
    old_mem->SetMaxSeq(next_seq_.load(std::memory_order_acquire));
    lk.unlock();

    if (old_wal) old_wal->Flush(false);
    flush_cv_.notify_one();
    return Status::OK();
}

Status AetherDB::GetFromSuperVersion(const SuperVersion* sv, std::string_view key,
                                     uint64_t key_hash, uint64_t prefix8, uint8_t fp8,
                                     SeqNo read_seq, bool fill_cache, bool verify_checksums,
                                     std::string* value_out) {
    // Lock-free GLORAN check straight off pinned SuperVersion (ZERO mutex, ZERO AB-BA deadlock!)
    SeqNo rd_seq = sv->range_deletes ? sv->range_deletes->MaxCoveringSeq(key, read_seq) : 0;

    std::vector<std::string> merge_operands; // newest -> oldest
    bool has_base = false;
    std::string base_val;
    std::string* put_dst = opts_.merge_operator ? &base_val : value_out;

    auto finish_merges = [&]() -> Status {
        if (merge_operands.empty()) {
            if (!has_base) return Status::NotFound();
            if (opts_.merge_operator && value_out) *value_out = std::move(base_val);
            return Status::OK();
        }
        if (opts_.merge_operator) {
            std::vector<std::string_view> oldest_first;
            oldest_first.reserve(merge_operands.size());
            for (auto rit = merge_operands.rbegin(); rit != merge_operands.rend(); ++rit) {
                oldest_first.emplace_back(*rit);
            }
            std::string_view bsv(base_val);
            if (!opts_.merge_operator->FullMerge(key, has_base ? &bsv : nullptr, oldest_first, value_out)) {
                return Status::Corruption("MergeOperator FullMerge failed");
            }
            return Status::OK();
        }
        if (value_out) *value_out = merge_operands.front();
        return Status::OK();
    };

    // 1. Active MemTable (skip OLC tree traversal when empty!)
    if (!sv->active_mem->Empty()) {
        auto r = sv->active_mem->GetPrehashed(key, prefix8, fp8, read_seq, put_dst, &merge_operands, rd_seq);
        if (r == MemTable::LookupResult::kFoundPut) { has_base = true; return finish_merges(); }
        if (r == MemTable::LookupResult::kFoundDelete) { return finish_merges(); }
    }

    // 2. Immutable MemTables
    for (const auto& imm : sv->imm_mems) {
        auto r = imm->GetPrehashed(key, prefix8, fp8, read_seq, put_dst, &merge_operands, rd_seq);
        if (r == MemTable::LookupResult::kFoundPut) { has_base = true; return finish_merges(); }
        if (r == MemTable::LookupResult::kFoundDelete) { return finish_merges(); }
    }

    // 3. Level 0 (newest -> oldest)
    for (const auto& sst : sv->levels[0]) {
        Status err;
        auto r = sst->Get(key, key_hash, prefix8, fp8, read_seq, put_dst, &merge_operands,
                          fill_cache, rd_seq, verify_checksums, &err);
        if (r == SSTableReader::LookupResult::kError) return err;
        if (r == SSTableReader::LookupResult::kFoundPut) { has_base = true; return finish_merges(); }
        if (r == SSTableReader::LookupResult::kFoundDelete) { return finish_merges(); }
    }

    // 4. Levels 1..N-1 (binary search to at most 1 SSTable per level!)
    for (size_t l = 1; l < sv->levels.size(); ++l) {
        const auto& lvl = sv->levels[l];
        if (lvl.empty()) continue;

        size_t lo = 0, hi = lvl.size();
        while (lo < hi) {
            size_t mid = (lo + hi) >> 1;
            const auto& m = lvl[mid]->Meta();
            int cmp = FastCompareWithPrefix(m.max_prefix8, m.max_key.data(), m.max_key.size(),
                                            prefix8, key.data(), key.size());
            if (cmp < 0) lo = mid + 1;
            else hi = mid;
        }
        if (lo >= lvl.size()) continue;

        Status err;
        auto r = lvl[lo]->Get(key, key_hash, prefix8, fp8, read_seq, put_dst, &merge_operands,
                              fill_cache, rd_seq, verify_checksums, &err);
        if (r == SSTableReader::LookupResult::kError) return err;
        if (r == SSTableReader::LookupResult::kFoundPut) { has_base = true; return finish_merges(); }
        if (r == SSTableReader::LookupResult::kFoundDelete) { return finish_merges(); }
    }

    return finish_merges();
}

Status AetherDB::Get(std::string_view key, std::string* value_out, const ReadOptions& ro) {
    uint64_t key_hash = FastHash64(key);
    uint64_t prefix8 = LoadPrefix8BE(key);
    uint8_t fp8 = Fingerprint8(key_hash);
    SeqNo read_seq = ro.snapshot_seq;
    if (read_seq == 0) {
        if (active_batches_.load(std::memory_order_acquire) > 0 ||
            pending_rd_seq_.load(std::memory_order_acquire) != kMaxSeqNo) {
            read_seq = SafePublishedSeq();
        } else {
            read_seq = kMaxSeqNo;
        }
    }

    Status s;
    {
        ReadGuard rg(this);
        uint32_t slot_idx = rg.SlotIndex();
        s = GetFromSuperVersion(rg.Get(), key, key_hash, prefix8, fp8, read_seq,
                                ro.fill_cache, ro.verify_checksums, value_out);
        HotMetricsShard::Add(metrics_.hot[slot_idx].gets);
        if (s.ok()) HotMetricsShard::Add(metrics_.hot[slot_idx].get_hits);
    }
    return s;
}

void AetherDB::MultiGet(const std::vector<std::string_view>& keys,
                        std::vector<std::string>* values_out,
                        std::vector<Status>* statuses_out,
                        const ReadOptions& ro) {
    const size_t n = keys.size();
    values_out->resize(n);
    statuses_out->resize(n);
    if (n == 0) return;

    // Stack-allocated buffers for common batch sizes (n <= 128) -> ZERO heap allocs!
    uint64_t stack_hashes[128], stack_prefixes[128];
    uint8_t stack_fps[128];
    std::vector<uint64_t> heap_hashes, heap_prefixes;
    std::vector<uint8_t> heap_fps;
    uint64_t* hashes = stack_hashes;
    uint64_t* prefixes = stack_prefixes;
    uint8_t* fps = stack_fps;
    if (n > 128) {
        heap_hashes.resize(n); heap_prefixes.resize(n); heap_fps.resize(n);
        hashes = heap_hashes.data(); prefixes = heap_prefixes.data(); fps = heap_fps.data();
    }

    for (size_t i = 0; i < n; ++i) {
        hashes[i] = FastHash64(keys[i]);
        prefixes[i] = LoadPrefix8BE(keys[i]);
        fps[i] = Fingerprint8(hashes[i]);
    }

    SeqNo read_seq = ro.snapshot_seq;
    if (read_seq == 0) {
        if (active_batches_.load(std::memory_order_acquire) > 0 ||
            pending_rd_seq_.load(std::memory_order_acquire) != kMaxSeqNo) {
            read_seq = SafePublishedSeq();
        } else {
            read_seq = kMaxSeqNo;
        }
    }
    ReadGuard rg(this);
    const SuperVersion* sv = rg.Get();
    uint64_t hits = 0;
    for (size_t i = 0; i < n; ++i) {
        if (i + 2 < n) PrefetchRead(keys[i + 2].data());
        (*statuses_out)[i] = GetFromSuperVersion(
            sv, keys[i], hashes[i], prefixes[i], fps[i], read_seq,
            ro.fill_cache, ro.verify_checksums, &(*values_out)[i]);
        if ((*statuses_out)[i].ok()) ++hits;
    }
    HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].gets, n);
    HotMetricsShard::Add(metrics_.hot[rg.SlotIndex()].get_hits, hits);
}

std::unique_ptr<DBIterator> AetherDB::NewIterator(const ReadOptions& ro) {
    auto sv = PinSuperVersion();
    SeqNo read_seq = ro.snapshot_seq;
    if (read_seq == 0) {
        if (active_batches_.load(std::memory_order_acquire) > 0 ||
            pending_rd_seq_.load(std::memory_order_acquire) != kMaxSeqNo) {
            read_seq = SafePublishedSeq();
        } else {
            read_seq = kMaxSeqNo;
        }
    }
    uint32_t prefetch = ro.bypass_s3_prefetch ? 0 : opts_.s3.range_prefetch_blocks;

    std::vector<std::unique_ptr<InternalIterator>> children;
    if (!sv->active_mem->Empty()) {
        children.push_back(MakeMemTableIterator(sv->active_mem));
    }
    for (const auto& imm : sv->imm_mems) {
        if (!imm->Empty()) children.push_back(MakeMemTableIterator(imm));
    }
    for (const auto& sst : sv->levels[0]) {
        children.push_back(MakeSSTableIterator(sst, ro.fill_cache, prefetch));
    }
    for (size_t l = 1; l < sv->levels.size(); ++l) {
        if (!sv->levels[l].empty()) {
            children.push_back(MakeLevelIterator(sv->levels[l], ro.fill_cache, prefetch));
        }
    }

    std::unique_ptr<InternalIterator> raw;
    if (children.size() == 1) {
        raw = std::move(children[0]);
    } else {
        raw = std::make_unique<MergingIterator>(std::move(children));
    }
    return std::make_unique<DBIterator>(std::move(raw), sv, read_seq, sv->range_deletes, opts_.merge_operator);
}

void AetherDB::CleanupObsoleteWals(uint64_t min_live_wal_id) const {
    std::error_code ec;
    for (const auto& entry : fs::directory_iterator(db_dir_, ec)) {
        if (!entry.is_regular_file()) continue;
        std::string fname = entry.path().filename().string();
        if (fname.rfind("wal_", 0) == 0 && fname.size() > 8 && fname.substr(fname.size() - 4) == ".log") {
            uint64_t wid = std::strtoull(fname.c_str() + 4, nullptr, 10);
            if (wid < min_live_wal_id) {
                ::unlink(entry.path().c_str());
            }
        }
    }
}

Status AetherDB::CommitManifestCandidateLocked(
    const std::vector<std::vector<std::shared_ptr<const SSTableReader>>>& cand_levels,
    uint64_t cand_min_wal_id,
    bool* s3_committed_out) {
    ManifestState mst{};
    mst.epoch = manifest_epoch_;
    mst.next_file_id = next_file_id_.load(std::memory_order_relaxed);
    SeqNo cur = next_seq_.load(std::memory_order_acquire);
    mst.last_seq = (cur > 0) ? (cur - 1) : 0;
    mst.active_wal_id = cand_min_wal_id;
    for (uint32_t l = 0; l < cand_levels.size(); ++l) {
        for (const auto& rdr : cand_levels[l]) {
            FileMeta fm = rdr->Meta();
            fm.level = l;
            mst.files.push_back(std::move(fm));
        }
    }
    mst.range_deletes = range_deletes_.ExportAll();

    Status s = manifest_mgr_->Commit(&mst, s3_committed_out);
    if (mst.epoch > manifest_epoch_) {
        manifest_epoch_ = mst.epoch;
    }
    return s;
}

Status AetherDB::RunOneFlush() {
    std::lock_guard<std::mutex> flush_lk(flush_exec_mu_);
    std::shared_ptr<const MemTable> mem;
    {
        std::lock_guard<std::mutex> lk(state_mu_);
        if (imm_mems_.empty()) return Status::NotFound();
        mem = imm_mems_.back().first;
    }

    FileMeta meta{};
    std::shared_ptr<SSTableReader> reader;
    Status s = compactor_->FlushMemTable(mem, MinSnapshotSeq(), &meta, &reader);
    if (!s.ok() && !s.is_not_found()) return s;

    uint64_t committed_min_wal = 0;
    Status manifest_status = Status::OK();
    {
        std::lock_guard<std::mutex> lk(state_mu_);
        auto cand_levels = levels_;
        if (s.ok() && reader) {
            cand_levels[0].insert(cand_levels[0].begin(), reader);
        }
        uint64_t cand_min_wal = active_mem_min_wal_id_;
        if (imm_mems_.size() >= 2 && imm_mems_.back().first == mem) {
            cand_min_wal = std::min(cand_min_wal, imm_mems_[imm_mems_.size() - 2].second);
        }

        bool s3_committed = false;
        Status ms = CommitManifestCandidateLocked(cand_levels, cand_min_wal, &s3_committed);
        if (!ms.ok() && !s3_committed) {
            // S3 did NOT commit -> safe to roll back and delete newly flushed SST!
            if (s.ok() && reader) {
                tier_mgr_->DeleteImmediate(meta.file_id, true, meta.in_s3);
            }
            return ms;
        }
        // If S3 CAS succeeded (even if local mirror failed), S3 is authoritative: NEVER delete live S3 SSTs! (Neon C2)
        manifest_status = ms;
        committed_min_wal = cand_min_wal;
        levels_ = std::move(cand_levels);
        l0_file_count_.store(static_cast<uint32_t>(levels_[0].size()), std::memory_order_relaxed);
        if (!imm_mems_.empty() && imm_mems_.back().first == mem) {
            imm_mems_.pop_back();
        }
        InstallSuperVersionLocked();
    }

    // Safe to unlink ALL flushed WALs strictly less than the newly committed min_wal (Neon M)
    if (manifest_status.ok() && committed_min_wal > 0) {
        CleanupObsoleteWals(committed_min_wal);
    }
    flush_done_cv_.notify_all();
    compact_cv_.notify_one();
    return manifest_status;
}

bool AetherDB::RunOneCompaction() {
    std::unique_lock<std::mutex> comp_lk(compact_exec_mu_, std::try_to_lock);
    if (!comp_lk.owns_lock()) return false;

    CompactionJob job;
    {
        std::lock_guard<std::mutex> lk(state_mu_);
        if (!compactor_->PickCompaction(levels_, &job)) return false;
    }

    auto rd_snap = range_deletes_.Empty() ? nullptr : range_deletes_.GetSnapshot();
    SeqNo min_snap = MinSnapshotSeq();
    CompactionResult res = compactor_->ExecuteCompaction(job, min_snap, rd_snap);
    if (!res.status.ok()) return false;

    std::unordered_set<uint64_t> del_set(res.deleted_file_ids.begin(), res.deleted_file_ids.end());
    std::vector<std::shared_ptr<const SSTableReader>> obsolete_readers;

    {
        std::lock_guard<std::mutex> lk(state_mu_);
        auto cand_levels = levels_;
        auto& src = cand_levels[res.source_level];
        for (const auto& f : src) {
            if (del_set.count(f->Meta().file_id) > 0) obsolete_readers.push_back(f);
        }
        src.erase(std::remove_if(src.begin(), src.end(),
                                 [&](const auto& f) { return del_set.count(f->Meta().file_id) > 0; }),
                  src.end());

        auto& dst = cand_levels[res.target_level];
        for (const auto& f : dst) {
            if (del_set.count(f->Meta().file_id) > 0) obsolete_readers.push_back(f);
        }
        dst.erase(std::remove_if(dst.begin(), dst.end(),
                                 [&](const auto& f) { return del_set.count(f->Meta().file_id) > 0; }),
                  dst.end());

        for (auto& nr : res.new_readers) dst.push_back(nr);
        std::sort(dst.begin(), dst.end(),
                  [](const auto& a, const auto& b) {
                      return FastCompare(a->Meta().min_key, b->Meta().min_key) < 0;
                  });

        uint64_t min_wal = imm_mems_.empty() ? active_mem_min_wal_id_
                                             : std::min(active_mem_min_wal_id_, imm_mems_.back().second);

        bool s3_committed = false;
        Status ms = CommitManifestCandidateLocked(cand_levels, min_wal, &s3_committed);
        if (!ms.ok() && !s3_committed) {
            if (!res.was_trivial_move) {
                for (const auto& nf : res.new_files) {
                    tier_mgr_->DeleteImmediate(nf.file_id, true, nf.in_s3);
                }
            }
            return false;
        }

        levels_ = std::move(cand_levels);
        l0_file_count_.store(static_cast<uint32_t>(levels_[0].size()), std::memory_order_relaxed);

        // Safe global GLORAN GC: strictly < min(min_snap, GlobalMinLiveSeqLocked() incl. in-flight writers!)
        if (job.is_bottommost && !range_deletes_.Empty()) {
            SeqNo g_min = GlobalMinLiveSeqLocked();
            SeqNo safe_gc = std::min(min_snap, g_min);
            if (safe_gc > 0) {
                range_deletes_.GarbageCollect(safe_gc);
            }
        }

        InstallSuperVersionLocked();
    }

    if (!res.was_trivial_move) {
        for (const auto& rdr : obsolete_readers) {
            uint64_t fid = rdr->Meta().file_id;
            block_cache_->InvalidateFile(fid);
            tier_mgr_->MarkObsolete(fid, rdr, /*delete_local=*/true, /*delete_s3=*/true);
        }
    }
    return true;
}

void AetherDB::BackgroundFlushLoop() {
    while (!shutting_down_.load(std::memory_order_acquire)) {
        Status s = RunOneFlush();
        if (s.is_not_found()) {
            std::unique_lock<std::mutex> lk(bg_mu_);
            flush_cv_.wait_for(lk, std::chrono::milliseconds(20));
        }
    }
}

void AetherDB::BackgroundCompactionLoop() {
    while (!shutting_down_.load(std::memory_order_acquire)) {
        if (!RunOneCompaction()) {
            std::unique_lock<std::mutex> lk(bg_mu_);
            compact_cv_.wait_for(lk, std::chrono::milliseconds(30));
        }
    }
}

Status AetherDB::Flush(bool wait) {
    Status s = MaybeRotateMemTable(true);
    if (!s.ok()) return s;
    flush_cv_.notify_one();
    if (!wait) return Status::OK();

    while (true) {
        {
            std::lock_guard<std::mutex> lk(state_mu_);
            if (imm_mems_.empty()) break;
        }
        Status fs = RunOneFlush();
        if (fs.is_not_found()) break;
        if (!fs.ok()) return fs;
    }
    return Status::OK();
}

Status AetherDB::CompactAll() {
    Status s = Flush(true);
    if (!s.ok()) return s;

    while (RunOneCompaction()) {}

    std::lock_guard<std::mutex> comp_lk(compact_exec_mu_);
    uint32_t rollup_min = opts_.rollup_policy ? opts_.rollup_policy->MinLevel() : 0;

    for (uint32_t l = 0; l + 1 < opts_.max_levels; ++l) {
        CompactionJob job;
        {
            std::lock_guard<std::mutex> lk(state_mu_);
            if (levels_[l].empty()) continue;
            bool has_deeper = false;
            for (uint32_t dl = l + 1; dl < opts_.max_levels; ++dl) {
                if (!levels_[dl].empty()) { has_deeper = true; break; }
            }
            if (l > 0 && !has_deeper && l >= rollup_min) break;

            job.source_level = l;
            job.target_level = l + 1;
            job.source_files = levels_[l];
            job.target_files = levels_[l + 1];
            bool deeper_than_target = false;
            for (uint32_t dl = l + 2; dl < opts_.max_levels; ++dl) {
                if (!levels_[dl].empty()) { deeper_than_target = true; break; }
            }
            job.is_bottommost = !deeper_than_target;
            job.is_trivial_move = false;
        }

        auto rd_snap = range_deletes_.Empty() ? nullptr : range_deletes_.GetSnapshot();
        SeqNo min_snap = MinSnapshotSeq();
        CompactionResult res = compactor_->ExecuteCompaction(job, min_snap, rd_snap);
        if (!res.status.ok()) return res.status;

        std::unordered_set<uint64_t> del_set(res.deleted_file_ids.begin(), res.deleted_file_ids.end());
        std::vector<std::shared_ptr<const SSTableReader>> obsolete_readers;
        Status manifest_status = Status::OK();
        {
            std::lock_guard<std::mutex> lk(state_mu_);
            auto cand_levels = levels_;
            for (const auto& f : cand_levels[l]) {
                if (del_set.count(f->Meta().file_id) > 0) obsolete_readers.push_back(f);
            }
            cand_levels[l].erase(
                std::remove_if(cand_levels[l].begin(), cand_levels[l].end(),
                               [&](const auto& f) { return del_set.count(f->Meta().file_id) > 0; }),
                cand_levels[l].end());
            for (const auto& f : cand_levels[l + 1]) {
                if (del_set.count(f->Meta().file_id) > 0) obsolete_readers.push_back(f);
            }
            cand_levels[l + 1].erase(
                std::remove_if(cand_levels[l + 1].begin(), cand_levels[l + 1].end(),
                               [&](const auto& f) { return del_set.count(f->Meta().file_id) > 0; }),
                cand_levels[l + 1].end());
            for (auto& nr : res.new_readers) cand_levels[l + 1].push_back(nr);
            std::sort(cand_levels[l + 1].begin(), cand_levels[l + 1].end(),
                      [](const auto& a, const auto& b) {
                          return FastCompare(a->Meta().min_key, b->Meta().min_key) < 0;
                      });

            uint64_t min_wal = imm_mems_.empty() ? active_mem_min_wal_id_
                                                 : std::min(active_mem_min_wal_id_, imm_mems_.back().second);
            bool s3_committed = false;
            Status ms = CommitManifestCandidateLocked(cand_levels, min_wal, &s3_committed);
            if (!ms.ok() && !s3_committed) {
                for (const auto& nf : res.new_files) {
                    tier_mgr_->DeleteImmediate(nf.file_id, true, nf.in_s3);
                }
                return ms;
            }
            manifest_status = ms;
            levels_ = std::move(cand_levels);
            l0_file_count_.store(static_cast<uint32_t>(levels_[0].size()), std::memory_order_relaxed);
            if (job.is_bottommost && !range_deletes_.Empty()) {
                SeqNo safe_gc = std::min(min_snap, GlobalMinLiveSeqLocked());
                if (safe_gc > 0) range_deletes_.GarbageCollect(safe_gc);
            }
            InstallSuperVersionLocked();
        }
        for (const auto& rdr : obsolete_readers) {
            uint64_t fid = rdr->Meta().file_id;
            block_cache_->InvalidateFile(fid);
            tier_mgr_->MarkObsolete(fid, rdr, true, true);
        }
        if (!manifest_status.ok()) return manifest_status;
    }
    return Status::OK();
}

size_t AetherDB::EvictAllLocalSstsToS3() {
    if (!tier_mgr_->S3Enabled()) return 0;
    std::vector<uint64_t> ids;
    {
        std::lock_guard<std::mutex> lk(state_mu_);
        for (const auto& lvl : levels_) {
            for (const auto& r : lvl) {
                if (r->Meta().in_s3) ids.push_back(r->Meta().file_id);
            }
        }
    }
    size_t count = 0;
    for (uint64_t id : ids) {
        if (tier_mgr_->EvictLocalSst(id)) {
            block_cache_->InvalidateFile(id);
            ++count;
        }
    }
    return count;
}

Status AetherDB::Close() {
    if (shutting_down_.exchange(true, std::memory_order_acq_rel)) {
        return Status::OK();
    }
    flush_cv_.notify_all();
    compact_cv_.notify_all();
    if (flush_thread_.joinable()) flush_thread_.join();
    for (auto& t : compaction_threads_) {
        if (t.joinable()) t.join();
    }
    compaction_threads_.clear();

    std::shared_ptr<WalWriter> w;
    {
        std::lock_guard<std::mutex> lk(state_mu_);
        w = wal_;
    }
    if (w) w->Close();
    return Status::OK();
}

uint64_t AetherDB::NumFilesAtLevel(uint32_t level) const {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (level >= levels_.size()) return 0;
    return levels_[level].size();
}

uint64_t AetherDB::TotalSstBytes() const {
    std::lock_guard<std::mutex> lk(state_mu_);
    uint64_t total = 0;
    for (const auto& lvl : levels_) {
        for (const auto& r : lvl) total += r->Meta().file_size;
    }
    return total;
}

uint64_t AetherDB::ManifestEpoch() const {
    std::lock_guard<std::mutex> lk(state_mu_);
    return manifest_epoch_;
}

} // namespace aether
