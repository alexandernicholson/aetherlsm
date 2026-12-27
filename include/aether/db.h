#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include "aether/cache.h"
#include "aether/compaction.h"
#include "aether/io_engine.h"
#include "aether/iterator.h"
#include "aether/manifest.h"
#include "aether/memtable.h"
#include "aether/merge_rollup.h"
#include "aether/range_delete.h"
#include "aether/sstable.h"
#include "aether/tier_manager.h"
#include "aether/types.h"
#include "aether/wal.h"

namespace aether {

struct Snapshot {
    SeqNo seq = 0;
};

// Immutable point-in-time view of the entire LSM-tree (including WAL & GLORAN snapshot!).
struct SuperVersion {
    uint64_t version = 0;
    std::shared_ptr<MemTable> active_mem;
    std::shared_ptr<WalWriter> active_wal;
    std::vector<std::shared_ptr<const MemTable>> imm_mems; // newest -> oldest
    std::vector<std::vector<std::shared_ptr<const SSTableReader>>> levels;
    std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot> range_deletes;
};

class AetherDB {
public:
    static Status Open(const std::string& db_dir, const Options& opts, std::unique_ptr<AetherDB>* db_out);
    ~AetherDB();

    AetherDB(const AetherDB&) = delete;
    AetherDB& operator=(const AetherDB&) = delete;

    Status Put(std::string_view key, std::string_view value, const WriteOptions& wo = {});
    Status Delete(std::string_view key, const WriteOptions& wo = {});
    Status Merge(std::string_view key, std::string_view delta, const WriteOptions& wo = {});
    Status DeleteRange(std::string_view start_key, std::string_view end_key, const WriteOptions& wo = {});
    Status Write(const WriteBatch& batch, const WriteOptions& wo = {});

    Status Get(std::string_view key, std::string* value_out, const ReadOptions& ro = {});
    void MultiGet(const std::vector<std::string_view>& keys,
                  std::vector<std::string>* values_out,
                  std::vector<Status>* statuses_out,
                  const ReadOptions& ro = {});
    std::unique_ptr<DBIterator> NewIterator(const ReadOptions& ro = {});

    const Snapshot* GetSnapshot();
    void ReleaseSnapshot(const Snapshot* snap);

    Status Flush(bool wait = true);
    Status CompactAll();
    size_t EvictAllLocalSstsToS3();
    Status Close();

    const Metrics& GetMetrics() const noexcept { return metrics_; }
    uint64_t NumFilesAtLevel(uint32_t level) const;
    uint64_t TotalSstBytes() const;
    uint64_t LocalCachedSstBytes() const noexcept { return tier_mgr_->LocalCachedBytes(); }
    uint64_t ManifestEpoch() const;

private:
    AetherDB(std::string db_dir, Options opts);
    Status Init();

    static constexpr size_t kReaderSlots = 64;
    struct alignas(64) ReaderSlot {
        std::atomic<uint32_t> lock{0};
        uint64_t cached_version = 0;
        const SuperVersion* cached_sv = nullptr;
        std::atomic<SeqNo> inflight_seq{kMaxSeqNo};

        inline void Lock() noexcept {
            while (lock.exchange(1, std::memory_order_acquire) != 0) {
                _mm_pause();
            }
        }
        inline void Unlock() noexcept {
            lock.store(0, std::memory_order_release);
        }
    };

    class ReadGuard {
    public:
        explicit ReadGuard(AetherDB* db) noexcept;
        ~ReadGuard() noexcept {
            if (has_inflight_) {
                slot_->inflight_seq.store(kMaxSeqNo, std::memory_order_release);
            }
            slot_->Unlock();
        }
        inline void SetInflightSeq(SeqNo s) noexcept {
            has_inflight_ = true;
            slot_->inflight_seq.store(s, std::memory_order_release);
        }
        const SuperVersion* Get() const noexcept { return sv_; }
        uint32_t SlotIndex() const noexcept { return slot_idx_; }
    private:
        ReaderSlot* slot_;
        const SuperVersion* sv_;
        uint32_t slot_idx_;
        bool has_inflight_ = false;
    };

    static uint32_t ThreadSlotIndex() noexcept;

    void InstallSuperVersionLocked();
    std::shared_ptr<const SuperVersion> PinSuperVersion() const;
    SeqNo SafePublishedSeq() const noexcept;
    SeqNo MinSnapshotSeq() const;
    SeqNo GlobalMinLiveSeqLocked() const;

    Status MaybeRotateMemTable(bool force);
    void BackgroundFlushLoop();
    void BackgroundCompactionLoop();
    Status RunOneFlush();
    bool RunOneCompaction();
    void CleanupObsoleteWals(uint64_t min_live_wal_id) const;

    // Builds & commits a manifest from explicit candidate levels/imm_mems BEFORE mutating in-memory state!
    Status CommitManifestCandidateLocked(
        const std::vector<std::vector<std::shared_ptr<const SSTableReader>>>& cand_levels,
        uint64_t cand_min_wal_id,
        bool* s3_committed_out = nullptr);

    Status GetFromSuperVersion(const SuperVersion* sv, std::string_view key,
                               uint64_t key_hash, uint64_t prefix8, uint8_t fp8,
                               SeqNo read_seq, bool fill_cache, bool verify_checksums,
                               std::string* value_out);

    std::string WalPath(uint64_t wal_id) const;

    std::string db_dir_;
    Options opts_;
    Metrics metrics_;

    std::unique_ptr<IoEngine> io_engine_;
    std::unique_ptr<ShardedS3FifoCache> block_cache_;
    std::unique_ptr<TierManager> tier_mgr_;
    std::unique_ptr<ManifestManager> manifest_mgr_;
    std::unique_ptr<CompactionExecutor> compactor_;
    GlobalRangeDeleteIndex range_deletes_;

    alignas(64) std::atomic<SeqNo> next_seq_{1};
    alignas(64) std::atomic<uint64_t> next_file_id_{1};
    alignas(64) std::atomic<uint64_t> next_mem_id_{1};
    alignas(64) std::atomic<uint64_t> active_wal_id_{1};
    alignas(64) std::atomic<size_t> active_mem_bytes_{0};
    alignas(64) std::atomic<uint32_t> l0_file_count_{0};
    alignas(64) std::atomic<uint32_t> active_batches_{0};
    alignas(64) std::atomic<SeqNo> pending_rd_seq_{kMaxSeqNo};
    alignas(64) std::atomic<uint32_t> pending_rd_count_{0};

    // WAL + SuperVersion state (protected on mutation by state_mu_)
    mutable std::mutex state_mu_;
    std::shared_ptr<WalWriter> wal_;
    uint64_t active_mem_min_wal_id_ = 1; // Smallest WAL containing entries in active_mem_ (Neon C3 fix!)
    std::shared_ptr<MemTable> active_mem_;
    std::deque<std::pair<std::shared_ptr<const MemTable>, uint64_t>> imm_mems_;
    std::vector<std::vector<std::shared_ptr<const SSTableReader>>> levels_;
    std::shared_ptr<const SuperVersion> current_sv_;
    uint64_t manifest_epoch_ = 0;

    alignas(64) std::atomic<uint64_t> sv_version_{0};
    alignas(64) std::atomic<const SuperVersion*> sv_ptr_{nullptr};
    ReaderSlot reader_slots_[kReaderSlots];

    mutable std::mutex snap_mu_;
    std::multiset<SeqNo> active_snapshots_;

    std::atomic<bool> shutting_down_{false};
    std::mutex bg_mu_;
    std::mutex flush_exec_mu_;
    std::mutex compact_exec_mu_;
    std::condition_variable flush_cv_;
    std::condition_variable compact_cv_;
    std::condition_variable flush_done_cv_;
    std::thread flush_thread_;
    std::vector<std::thread> compaction_threads_;
};

} // namespace aether
