#include "aether/tier_manager.h"
#include <unistd.h>
#include <cstdio>

namespace aether {

TierManager::TierManager(std::string db_dir, S3Config cfg, Metrics* metrics)
    : db_dir_(std::move(db_dir)), cfg_(std::move(cfg)), metrics_(metrics) {
    if (cfg_.enabled) {
        if (cfg_.custom_store) store_ = cfg_.custom_store;
        else store_ = std::make_shared<S3HttpObjectStore>(cfg_);
    }
}

std::string TierManager::LocalSstPath(uint64_t file_id) const {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "/sst_%012llu.sst", static_cast<unsigned long long>(file_id));
    return db_dir_ + buf;
}

std::string TierManager::S3SstKey(uint64_t file_id) const {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "sst/%012llu.sst", static_cast<unsigned long long>(file_id));
    return buf;
}

Status TierManager::UploadSst(FileMeta* meta) {
    if (!store_) return Status::OK();
    meta->s3_key = S3SstKey(meta->file_id);
    Status s = store_->PutFile(meta->s3_key, LocalSstPath(meta->file_id));
    if (!s.ok()) return s;
    meta->in_s3 = true;
    if (metrics_) metrics_->s3_uploads.fetch_add(1, std::memory_order_relaxed);
    return Status::OK();
}

void TierManager::RegisterLocalSst(uint64_t file_id, uint64_t file_size, bool in_s3,
                                   std::shared_ptr<SSTableReader> reader) {
    std::lock_guard<std::mutex> lk(mu_);
    bool local_present = reader && reader->HasLocalFile();
    auto it = tracked_.find(file_id);
    if (it != tracked_.end()) {
        if (it->second.local_present && !local_present) {
            uint64_t cur = local_bytes_.load(std::memory_order_relaxed);
            local_bytes_.store(cur >= it->second.file_size ? cur - it->second.file_size : 0, std::memory_order_relaxed);
            if (it->second.in_lru) { lru_list_.erase(it->second.lru_it); it->second.in_lru = false; }
        } else if (!it->second.local_present && local_present) {
            local_bytes_.fetch_add(file_size, std::memory_order_relaxed);
            lru_list_.push_back(file_id);
            it->second.lru_it = std::prev(lru_list_.end());
            it->second.in_lru = true;
        }
        it->second.file_size = file_size;
        it->second.in_s3 = in_s3;
        it->second.local_present = local_present;
        it->second.reader = std::move(reader);
        return;
    }

    TrackedSst ts{};
    ts.file_id = file_id;
    ts.file_size = file_size;
    ts.in_s3 = in_s3;
    ts.local_present = local_present;
    ts.reader = std::move(reader);
    if (local_present) {
        lru_list_.push_back(file_id);
        ts.lru_it = std::prev(lru_list_.end());
        ts.in_lru = true;
        local_bytes_.fetch_add(file_size, std::memory_order_relaxed);
    }
    tracked_.emplace(file_id, std::move(ts));
}

void TierManager::MarkObsolete(uint64_t file_id, const std::shared_ptr<const SSTableReader>& reader,
                               bool delete_local, bool delete_s3) {
    {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = tracked_.find(file_id);
        if (it != tracked_.end()) {
            if (it->second.local_present) {
                uint64_t cur = local_bytes_.load(std::memory_order_relaxed);
                local_bytes_.store(cur >= it->second.file_size ? cur - it->second.file_size : 0, std::memory_order_relaxed);
            }
            if (it->second.in_lru) lru_list_.erase(it->second.lru_it);
            tracked_.erase(it);
        }
    }

    std::string lpath = LocalSstPath(file_id);
    std::string skey = S3SstKey(file_id);
    auto st = store_;

    // Attach deferred cleanup to ~SSTableReader() so physical unlink & S3 delete fire ONLY after
    // ALL active SuperVersions and DBIterators release this SSTable!
    if (reader) {
        std::const_pointer_cast<SSTableReader>(reader)->SetObsoleteCleanup(
            [lpath, skey, st, delete_local, delete_s3]() {
                if (delete_local) ::unlink(lpath.c_str());
                if (delete_s3 && st) st->DeleteObject(skey);
            });
    } else {
        if (delete_local) ::unlink(lpath.c_str());
        if (delete_s3 && st) st->DeleteObject(skey);
    }
}

void TierManager::DeleteImmediate(uint64_t file_id, bool delete_local, bool delete_s3) {
    {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = tracked_.find(file_id);
        if (it != tracked_.end()) {
            if (it->second.local_present) {
                uint64_t cur = local_bytes_.load(std::memory_order_relaxed);
                local_bytes_.store(cur >= it->second.file_size ? cur - it->second.file_size : 0, std::memory_order_relaxed);
            }
            if (it->second.in_lru) lru_list_.erase(it->second.lru_it);
            tracked_.erase(it);
        }
    }
    if (delete_local) ::unlink(LocalSstPath(file_id).c_str());
    if (delete_s3 && store_) store_->DeleteObject(S3SstKey(file_id));
}

bool TierManager::EvictLocalSst(uint64_t file_id) {
    if (!store_) return false;
    std::shared_ptr<SSTableReader> rdr;
    {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = tracked_.find(file_id);
        if (it == tracked_.end() || !it->second.in_s3 || !it->second.local_present) return false;
        rdr = it->second.reader.lock();
        it->second.local_present = false;
        if (it->second.in_lru) { lru_list_.erase(it->second.lru_it); it->second.in_lru = false; }
        uint64_t cur = local_bytes_.load(std::memory_order_relaxed);
        local_bytes_.store(cur >= it->second.file_size ? cur - it->second.file_size : 0, std::memory_order_relaxed);
    }
    if (rdr) rdr->DetachLocalFile();
    ::unlink(LocalSstPath(file_id).c_str());
    if (metrics_) metrics_->local_sst_evictions.fetch_add(1, std::memory_order_relaxed);
    return true;
}

size_t TierManager::EnforceLocalBudget(uint64_t pinned_file_id) {
    if (!store_ || cfg_.local_cache_budget_bytes == 0) return 0;

    size_t evicted = 0;
    while (local_bytes_.load(std::memory_order_relaxed) > cfg_.local_cache_budget_bytes) {
        uint64_t victim_id = 0;
        std::shared_ptr<SSTableReader> victim_reader;
        {
            std::lock_guard<std::mutex> lk(mu_);
            for (auto lit = lru_list_.begin(); lit != lru_list_.end(); ++lit) {
                uint64_t cand = *lit;
                auto it = tracked_.find(cand);
                if (it == tracked_.end() || !it->second.local_present || !it->second.in_s3 || cand == pinned_file_id) {
                    continue;
                }
                victim_id = cand;
                victim_reader = it->second.reader.lock();
                it->second.local_present = false;
                it->second.in_lru = false;
                lru_list_.erase(lit);
                uint64_t cur = local_bytes_.load(std::memory_order_relaxed);
                local_bytes_.store(cur >= it->second.file_size ? cur - it->second.file_size : 0, std::memory_order_relaxed);
                break;
            }
        }
        if (victim_id == 0) break;
        if (victim_reader) victim_reader->DetachLocalFile();
        ::unlink(LocalSstPath(victim_id).c_str());
        if (metrics_) metrics_->local_sst_evictions.fetch_add(1, std::memory_order_relaxed);
        ++evicted;
    }
    return evicted;
}

RemoteRangeReadFn TierManager::MakeRemoteReadFn() {
    if (!store_) return nullptr;
    auto st = store_;
    return [st](uint64_t, const std::string& s3_key,
                uint64_t offset, size_t length, std::string* out) -> Status {
        return st->GetRange(s3_key, offset, length, out);
    };
}

} // namespace aether
