#pragma once

#include <atomic>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include "aether/object_store.h"
#include "aether/sstable.h"
#include "aether/types.h"

namespace aether {

class TierManager {
public:
    TierManager(std::string db_dir, S3Config cfg, Metrics* metrics);

    bool S3Enabled() const noexcept { return store_ != nullptr; }
    std::shared_ptr<ObjectStore> Store() const noexcept { return store_; }

    std::string LocalSstPath(uint64_t file_id) const;
    std::string S3SstKey(uint64_t file_id) const;

    Status UploadSst(FileMeta* meta);

    void RegisterLocalSst(uint64_t file_id, uint64_t file_size, bool in_s3,
                          std::shared_ptr<SSTableReader> reader);

    // Unregisters from local-budget tracking and attaches deferred local+S3 deletion to
    // the SSTableReader destructor so live SuperVersions/DBIterators NEVER see 404 or SIGSEGV!
    void MarkObsolete(uint64_t file_id, const std::shared_ptr<const SSTableReader>& reader,
                      bool delete_local, bool delete_s3);

    // Immediate delete (only for newly created unpublished/abandoned files!)
    void DeleteImmediate(uint64_t file_id, bool delete_local, bool delete_s3);

    size_t EnforceLocalBudget(uint64_t pinned_file_id = 0);
    bool EvictLocalSst(uint64_t file_id);

    RemoteRangeReadFn MakeRemoteReadFn();

    uint64_t LocalCachedBytes() const noexcept { return local_bytes_.load(std::memory_order_relaxed); }

private:
    struct TrackedSst {
        uint64_t file_id;
        uint64_t file_size;
        bool in_s3;
        bool local_present;
        std::weak_ptr<SSTableReader> reader;
        std::list<uint64_t>::iterator lru_it;
        bool in_lru = false;
    };

    std::string db_dir_;
    S3Config cfg_;
    Metrics* metrics_;
    std::shared_ptr<ObjectStore> store_;

    mutable std::mutex mu_;
    std::unordered_map<uint64_t, TrackedSst> tracked_;
    std::list<uint64_t> lru_list_; // front = oldest/coldest, back = newest
    std::atomic<uint64_t> local_bytes_{0};
};

} // namespace aether
