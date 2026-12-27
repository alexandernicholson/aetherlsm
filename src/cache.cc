#include "aether/cache.h"
#include <algorithm>

namespace aether {

std::atomic<uint64_t> ShardedS3FifoCache::next_cache_id_{1};

void ShardedS3FifoCache::Shard::InitTable(size_t initial_pow2) {
    size_t cap = 64;
    while (cap < initial_pow2) cap <<= 1;
    slots.assign(cap, FlatSlot{});
    mask = cap - 1;
    live_count = 0;
    tomb_count = 0;
}

void ShardedS3FifoCache::Shard::RehashLocked(size_t new_cap) {
    std::vector<FlatSlot> old = std::move(slots);
    slots.assign(new_cap, FlatSlot{});
    mask = new_cap - 1;
    live_count = 0;
    tomb_count = 0;
    Entry* tomb = TombstonePtr();
    for (const auto& sl : old) {
        if (sl.entry && sl.entry != tomb) {
            size_t idx = sl.khash & mask;
            while (slots[idx].entry != nullptr) {
                idx = (idx + 1) & mask;
            }
            slots[idx] = sl;
            ++live_count;
        }
    }
}

ShardedS3FifoCache::Entry* ShardedS3FifoCache::Shard::FindLocked(
    uint64_t file_id, uint64_t block_offset, uint64_t h) const noexcept {
    if (slots.empty()) return nullptr;
    size_t idx = h & mask;
    Entry* tomb = TombstonePtr();
    while (true) {
        const FlatSlot& sl = slots[idx];
        if (sl.entry == nullptr) return nullptr;
        if (sl.entry != tomb && sl.file_id == file_id && sl.block_offset == block_offset) {
            return sl.entry;
        }
        idx = (idx + 1) & mask;
    }
}

void ShardedS3FifoCache::Shard::InsertSlotLocked(
    uint64_t file_id, uint64_t block_offset, uint64_t h, Entry* e) {
    if ((live_count + tomb_count + 1) * 2 >= slots.size()) {
        size_t next_cap = (live_count * 4 >= slots.size()) ? (slots.size() * 2) : slots.size();
        RehashLocked(next_cap);
    }
    Entry* tomb = TombstonePtr();
    size_t idx = h & mask;
    size_t first_tomb = SIZE_MAX;
    while (true) {
        FlatSlot& sl = slots[idx];
        if (sl.entry == nullptr) {
            size_t dst = (first_tomb != SIZE_MAX) ? first_tomb : idx;
            if (first_tomb != SIZE_MAX) --tomb_count;
            slots[dst] = {file_id, block_offset, h, e};
            ++live_count;
            return;
        }
        if (sl.entry == tomb) {
            if (first_tomb == SIZE_MAX) first_tomb = idx;
        } else if (sl.file_id == file_id && sl.block_offset == block_offset) {
            sl.entry = e;
            return;
        }
        idx = (idx + 1) & mask;
    }
}

void ShardedS3FifoCache::Shard::EraseSlotLocked(
    uint64_t file_id, uint64_t block_offset, uint64_t h) {
    if (slots.empty()) return;
    Entry* tomb = TombstonePtr();
    size_t idx = h & mask;
    while (true) {
        FlatSlot& sl = slots[idx];
        if (sl.entry == nullptr) return;
        if (sl.entry != tomb && sl.file_id == file_id && sl.block_offset == block_offset) {
            sl.entry = tomb;
            --live_count;
            ++tomb_count;
            return;
        }
        idx = (idx + 1) & mask;
    }
}

ShardedS3FifoCache::ShardedS3FifoCache(size_t capacity_bytes)
    : cache_id_(next_cache_id_.fetch_add(1, std::memory_order_relaxed)), capacity_bytes_(capacity_bytes) {
    size_t shards = kMaxShards;
    while (shards > 1 && (capacity_bytes / shards) < 256ULL * 1024) {
        shards >>= 1;
    }
    num_shards_ = shards;
    size_t per_shard = capacity_bytes / num_shards_;
    shards_.reserve(num_shards_);
    for (size_t i = 0; i < num_shards_; ++i) {
        auto s = std::make_unique<Shard>();
        s->small_cap = std::max<size_t>(per_shard / 10, 16384);
        s->main_cap = (per_shard > s->small_cap) ? (per_shard - s->small_cap) : 16384;
        s->ghost_max_entries = std::max<size_t>((per_shard / 4096) * 2, 256);
        s->InitTable(std::min<size_t>((per_shard / 4096) * 2 + 64, 32768));
        shards_.push_back(std::move(s));
    }
}

const CachedBlock* ShardedS3FifoCache::GetFast(uint64_t file_id, uint64_t block_offset,
                                               std::shared_ptr<const CachedBlock>* held_out) {
    if (capacity_bytes_ == 0) return nullptr;
    const bool use_tls = (capacity_bytes_ >= 8ULL * 1024 * 1024);
    if (!use_tls) {
        auto blk = Get(file_id, block_offset);
        if (!blk) return nullptr;
        const CachedBlock* raw = blk.get();
        if (held_out) *held_out = std::move(blk);
        return raw;
    }

    TlsL1Cache& tls = GetTlsL1();
    uint64_t h = HashPair(file_id, block_offset);
    TlsL1Slot& slot = tls.slots[h & (kTlsL1Size - 1)];
    uint64_t cur_epoch = epoch_.load(std::memory_order_acquire);

    if (slot.cache_id == cache_id_ && slot.epoch == cur_epoch &&
        slot.file_id == file_id && slot.block_offset == block_offset && slot.block) {
        if (held_out) *held_out = slot.block;
        return slot.block.get();
    }

    auto blk = Get(file_id, block_offset);
    if (!blk) return nullptr;
    slot.cache_id = cache_id_;
    slot.epoch = cur_epoch;
    slot.file_id = file_id;
    slot.block_offset = block_offset;
    slot.block = blk;
    if (held_out) *held_out = std::move(blk);
    return slot.block.get();
}

std::shared_ptr<const CachedBlock> ShardedS3FifoCache::Get(uint64_t file_id, uint64_t block_offset) {
    if (capacity_bytes_ == 0) return nullptr;
    uint64_t h = HashPair(file_id, block_offset);
    Shard& s = *shards_[h & (num_shards_ - 1)];

    SpinGuard lk(s.lock);
    Entry* e = s.FindLocked(file_id, block_offset, h);
    if (!e) return nullptr;
    if (e->freq < 3) ++e->freq;
    return e->value;
}

void ShardedS3FifoCache::Put(uint64_t file_id, uint64_t block_offset, std::shared_ptr<const CachedBlock> block) {
    if (capacity_bytes_ == 0 || !block) return;
    uint64_t h = HashPair(file_id, block_offset);
    Shard& s = *shards_[h & (num_shards_ - 1)];

    size_t charge = block->charge ? block->charge : (block->raw.size() + sizeof(CachedBlock));
    if (charge > s.main_cap + s.small_cap) return;

    // Allocate Entry outside spinlock!
    auto entry = std::make_shared<Entry>();
    entry->key = {file_id, block_offset};
    entry->khash = h;
    entry->value = std::move(block);
    entry->charge = charge;
    entry->freq = 0;

    {
        SpinGuard lk(s.lock);
        Entry* existing = s.FindLocked(file_id, block_offset, h);
        if (existing) {
            if (existing->freq < 3) ++existing->freq;
            return;
        }

        Entry* raw_ptr = entry.get();
        if (s.ghost_set.erase(h) > 0) {
            entry->in_main = true;
            s.main_q.push_back(std::move(entry));
            s.main_bytes += charge;
        } else {
            entry->in_main = false;
            s.small_q.push_back(std::move(entry));
            s.small_bytes += charge;
        }
        s.InsertSlotLocked(file_id, block_offset, h, raw_ptr);
        s.EvictIfNeededLocked();
    }
}

void ShardedS3FifoCache::Shard::AddGhostLocked(uint64_t khash) {
    if (ghost_set.insert(khash).second) {
        ghost_q.push_back(khash);
        while (ghost_q.size() > ghost_max_entries) {
            uint64_t old = ghost_q.front();
            ghost_q.pop_front();
            ghost_set.erase(old);
        }
    }
}

void ShardedS3FifoCache::Shard::EvictSmallLocked() {
    size_t total_cap = small_cap + main_cap;
    while (small_q.size() > 1 && (small_bytes + main_bytes) > total_cap && small_bytes > small_cap) {
        auto e = std::move(small_q.front());
        small_q.pop_front();
        if (e->evicted) continue;
        small_bytes = (small_bytes >= e->charge) ? (small_bytes - e->charge) : 0;

        if (e->freq > 0) {
            e->freq = 0;
            e->in_main = true;
            main_bytes += e->charge;
            main_q.push_back(std::move(e));
            if ((small_bytes + main_bytes) > total_cap && main_bytes > main_cap) EvictMainLocked();
        } else {
            e->evicted = true;
            EraseSlotLocked(e->key.file_id, e->key.block_offset, e->khash);
            e->value.reset();
            AddGhostLocked(e->khash);
        }
    }
}

void ShardedS3FifoCache::Shard::EvictMainLocked() {
    size_t total_cap = small_cap + main_cap;
    size_t spins = 0;
    size_t max_spins = main_q.size() * 4 + 8;
    while (main_q.size() > 1 && (small_bytes + main_bytes) > total_cap && spins < max_spins) {
        ++spins;
        auto e = std::move(main_q.front());
        main_q.pop_front();
        if (e->evicted) continue;

        if (e->freq > 0) {
            --e->freq;
            main_q.push_back(std::move(e));
        } else {
            main_bytes = (main_bytes >= e->charge) ? (main_bytes - e->charge) : 0;
            e->evicted = true;
            EraseSlotLocked(e->key.file_id, e->key.block_offset, e->khash);
            e->value.reset();
        }
    }
}

void ShardedS3FifoCache::Shard::EvictIfNeededLocked() {
    size_t total_cap = small_cap + main_cap;
    if (small_bytes + main_bytes <= total_cap) return;
    if (small_bytes > small_cap) EvictSmallLocked();
    if (small_bytes + main_bytes > total_cap) EvictMainLocked();
    while (small_q.size() > 1 && (small_bytes + main_bytes) > total_cap) {
        auto e = std::move(small_q.front());
        small_q.pop_front();
        if (e->evicted) continue;
        small_bytes = (small_bytes >= e->charge) ? (small_bytes - e->charge) : 0;
        e->evicted = true;
        EraseSlotLocked(e->key.file_id, e->key.block_offset, e->khash);
        e->value.reset();
        AddGhostLocked(e->khash);
    }
}

void ShardedS3FifoCache::InvalidateFile(uint64_t file_id) {
    Entry* tomb = TombstonePtr();
    for (auto& sp : shards_) {
        SpinGuard lk(sp->lock);
        for (auto& sl : sp->slots) {
            if (sl.entry && sl.entry != tomb && sl.file_id == file_id) {
                Entry* e = sl.entry;
                if (!e->evicted) {
                    e->evicted = true;
                    e->value.reset();
                    if (e->in_main) {
                        sp->main_bytes = (sp->main_bytes >= e->charge) ? (sp->main_bytes - e->charge) : 0;
                    } else {
                        sp->small_bytes = (sp->small_bytes >= e->charge) ? (sp->small_bytes - e->charge) : 0;
                    }
                }
                sl.entry = tomb;
                --sp->live_count;
                ++sp->tomb_count;
            }
        }
    }
    // Bump epoch AFTER all shards have dropped `file_id` so no concurrent GetFast/GetAndProbe
    // can observe the new epoch while still hitting a pre-invalidation shard entry! (Carbon M8 fix!)
    epoch_.fetch_add(1, std::memory_order_release);
}

void ShardedS3FifoCache::Clear() {
    for (auto& sp : shards_) {
        SpinGuard lk(sp->lock);
        sp->slots.assign(sp->slots.size(), FlatSlot{});
        sp->live_count = 0;
        sp->tomb_count = 0;
        sp->small_q.clear();
        sp->main_q.clear();
        sp->ghost_q.clear();
        sp->ghost_set.clear();
        sp->small_bytes = 0;
        sp->main_bytes = 0;
    }
    epoch_.fetch_add(1, std::memory_order_release);
}

size_t ShardedS3FifoCache::UsageBytes() const noexcept {
    size_t total = 0;
    for (const auto& sp : shards_) {
        SpinGuard lk(sp->lock);
        total += sp->small_bytes + sp->main_bytes;
    }
    return total;
}

} // namespace aether
