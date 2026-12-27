#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include "aether/object_store.h"
#include "aether/range_delete.h"
#include "aether/sstable.h"
#include "aether/types.h"

namespace aether {

struct ManifestState {
    uint64_t epoch = 0;
    uint64_t next_file_id = 1;
    SeqNo last_seq = 0;
    uint64_t active_wal_id = 1;
    uint64_t writer_id = 0; // Unique instance ID for retry-safe S3 CAS fencing!
    std::vector<FileMeta> files;
    std::vector<GlobalRangeDeleteIndex::RangeRecord> range_deletes;
};

class ManifestManager {
public:
    static constexpr uint32_t kManifestMagic = 0x41454D4Eu;

    ManifestManager(std::string db_dir, std::shared_ptr<ObjectStore> store);

    // Fails closed if S3 is configured and returns non-404 network/IO error!
    Status LoadLatest(ManifestState* state_out);

    // Commits next epoch atomically to S3 (If-None-Match: *) + local atomic rename + FsyncDirectory.
    // Sets *s3_committed_out = true as soon as S3 CAS succeeds (even if local mirror fails).
    Status Commit(ManifestState* state, bool* s3_committed_out = nullptr);

    uint64_t WriterId() const noexcept { return writer_id_; }

    static std::string Serialize(const ManifestState& state);
    static Status Deserialize(std::string_view raw, ManifestState* out);

private:
    std::string LocalManifestPath() const { return db_dir_ + "/MANIFEST.current"; }
    static std::string S3ManifestKey(uint64_t epoch);
    Status WriteLocalAtomic(const std::string& payload, uint64_t epoch);

    std::string db_dir_;
    std::shared_ptr<ObjectStore> store_;
    uint64_t writer_id_ = 0;
    std::mutex mu_;
};

} // namespace aether
