#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include "aether/iterator.h"
#include "aether/merge_rollup.h"
#include "aether/range_delete.h"
#include "aether/sstable.h"
#include "aether/tier_manager.h"
#include "aether/types.h"

namespace aether {

struct CompactionJob {
    uint32_t source_level = 0;
    uint32_t target_level = 1;
    std::vector<std::shared_ptr<const SSTableReader>> source_files;
    std::vector<std::shared_ptr<const SSTableReader>> target_files;
    bool is_bottommost = false;
    bool is_trivial_move = false;
};

struct CompactionResult {
    Status status;
    uint32_t source_level = 0;
    uint32_t target_level = 1;
    std::vector<uint64_t> deleted_file_ids;
    std::vector<FileMeta> new_files;
    std::vector<std::shared_ptr<SSTableReader>> new_readers;
    bool was_trivial_move = false;
    SeqNo bottommost_max_seq = 0;
};

// Stateless compaction & flush execution engine.
// Supports:
// - Dostoevsky Lazy-Leveling compaction picking (L0 tiered -> L1+ non-overlapping leveled)
// - Trivial moves (O(1) zero-I/O level promotion)
// - Snapshot-aware version & tombstone dropping + GLORAN range-delete pruning
// - Compaction-time MergeOperator folding & TimeBucketRollupPolicy downsampling
// - Automatic S3 upload via TierManager
class CompactionExecutor {
public:
    CompactionExecutor(const Options& opts,
                       TierManager* tier_mgr,
                       ShardedS3FifoCache* block_cache,
                       IoEngine* io_engine,
                       Metrics* metrics,
                       std::atomic<uint64_t>* next_file_id);

    // Flush an immutable MemTable into an L0 SSTable (folding same-key merges & dropping overwritten
    // versions when older than `min_snapshot_seq`), upload to S3 if enabled, and open SSTableReader.
    Status FlushMemTable(const std::shared_ptr<const MemTable>& mem,
                         SeqNo min_snapshot_seq,
                         FileMeta* meta_out,
                         std::shared_ptr<SSTableReader>* reader_out);

    // Pick next highest-priority compaction job (SILK priority: L0->L1 first, then deepest overflowing level).
    bool PickCompaction(const std::vector<std::vector<std::shared_ptr<const SSTableReader>>>& levels,
                        CompactionJob* job_out) const;

    // Execute a compaction job (supports trivial move, merge folding, and compaction-time rollups!).
    CompactionResult ExecuteCompaction(
        const CompactionJob& job,
        SeqNo min_snapshot_seq,
        const std::shared_ptr<const GlobalRangeDeleteIndex::Snapshot>& range_deletes);

private:
    uint64_t LevelMaxBytes(uint32_t level) const noexcept;
    static bool RangesOverlap(const FileMeta& a, const FileMeta& b) noexcept;

    const Options& opts_;
    TierManager* tier_mgr_;
    ShardedS3FifoCache* block_cache_;
    IoEngine* io_engine_;
    Metrics* metrics_;
    std::atomic<uint64_t>* next_file_id_;
};

} // namespace aether
