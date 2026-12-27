#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <memory>
#include <thread>
#include <unordered_set>
#include <vector>
#include "aether/cpu_accel.h"

namespace aether {

struct CachedBlock {
    std::vector<char> raw;
    size_t charge = 0;
};

// Dynamically-sharded S3-FIFO Block Cache (Yang et al., SOSP '23) with:
// 1. Flat Open-Addressed Linear-Probing Hash Table per shard (1 cache-line lookup vs std::unordered_map!)
// 2. Cache-line-isolated TTAS SpinLock per shard (~5 ns uncontended!)
// 3. Zero-Refcount GetAndProbe() callback API (eliminates 4x atomic LOCK XADD shared_ptr bouncing on 4T reads!)
// 4. 256-slot hot-only TLS L1 TLB (only promotes freq >= 2 hot blocks so uniform random reads never thrash TLS!)
class ShardedS3FifoCache {
public:
    static constexpr size_t kMaxShards = 64;
    static constexpr size_t kTlsL1Size = 256;

    struct CacheKey {
        uint64_t file_id;
        uint64_t block_offset;
        bool operator==(const CacheKey& o) const noexcept {
            return file_id == o.file_id && block_offset == o.block_offset;
        }
    };

    explicit ShardedS3FifoCache(size_t capacity_bytes);

    std::shared_ptr<const CachedBlock> Get(uint64_t file_id, uint64_t block_offset);

    const CachedBlock* GetFast(uint64_t file_id, uint64_t block_offset,
                               std::shared_ptr<const CachedBlock>* held_out);

    // Zero-refcount probe API: executes `fn(const CachedBlock*)` with ZERO shared_ptr atomic RMWs!
    // `fn` MUST be fast, pure in-memory (e.g. AVX2 SearchFastBlock), and MUST NOT call back into the cache!
    template <typename Fn>
    bool GetAndProbe(uint64_t file_id, uint64_t block_offset, Fn&& fn) {
        if (capacity_bytes_ == 0) return false;
        uint64_t h = HashPair(file_id, block_offset);
        const bool use_tls = (capacity_bytes_ >= 8ULL * 1024 * 1024);
        uint64_t cur_epoch = 0;
        TlsL1Slot* tslot = nullptr;

        if (use_tls) {
            cur_epoch = epoch_.load(std::memory_order_acquire);
            TlsL1Cache& tls = GetTlsL1();
            tslot = &tls.slots[h & (kTlsL1Size - 1)];
            if (tslot->cache_id == cache_id_ && tslot->epoch == cur_epoch &&
                tslot->file_id == file_id && tslot->block_offset == block_offset && tslot->block) {
                fn(tslot->block.get());
                return true;
            }
        }

        Shard& s = *shards_[h & (num_shards_ - 1)];
        std::shared_ptr<const CachedBlock> promote;
        {
            SpinGuard lk(s.lock);
            Entry* e = s.FindLocked(file_id, block_offset, h);
            if (!e) return false;
            if (e->freq < 3) ++e->freq;
            fn(e->value.get());
            if (use_tls && e->freq >= 2) {
                promote = e->value;
            }
        }
        if (promote && tslot) {
            tslot->cache_id = cache_id_;
            tslot->epoch = cur_epoch;
            tslot->file_id = file_id;
            tslot->block_offset = block_offset;
            tslot->block = std::move(promote);
        }
        return true;
    }

    void Put(uint64_t file_id, uint64_t block_offset, std::shared_ptr<const CachedBlock> block);
    void InvalidateFile(uint64_t file_id);
    void Clear();

    size_t UsageBytes() const noexcept;
    size_t CapacityBytes() const noexcept { return capacity_bytes_; }

private:
    struct SpinLock {
        std::atomic<uint8_t> flag{0};
        inline void Lock() noexcept {
            uint32_t spins = 0;
            while (true) {
                if (!flag.load(std::memory_order_relaxed) &&
                    !flag.exchange(1, std::memory_order_acquire)) {
                    return;
                }
                if (++spins < 64) _mm_pause();
                else { spins = 0; std::this_thread::yield(); }
            }
        }
        inline void Unlock() noexcept {
            flag.store(0, std::memory_order_release);
        }
    };

    struct SpinGuard {
        SpinLock& l;
        explicit SpinGuard(SpinLock& lk) noexcept : l(lk) { l.Lock(); }
        ~SpinGuard() noexcept { l.Unlock(); }
    };

    struct TlsL1Slot {
        uint64_t cache_id = 0;
        uint64_t epoch = 0;
        uint64_t file_id = 0;
        uint64_t block_offset = 0;
        std::shared_ptr<const CachedBlock> block;
    };

    struct TlsL1Cache {
        TlsL1Slot slots[kTlsL1Size];
    };

    static inline TlsL1Cache& GetTlsL1() noexcept {
        thread_local TlsL1Cache tls;
        return tls;
    }

    struct Entry {
        CacheKey key;
        uint64_t khash = 0;
        std::shared_ptr<const CachedBlock> value;
        size_t charge = 0;
        uint8_t freq = 0;
        bool in_main = false;
        bool evicted = false;
    };

    struct FlatSlot {
        uint64_t file_id = 0;
        uint64_t block_offset = 0;
        uint64_t khash = 0;
        Entry* entry = nullptr; // nullptr = empty, kTombstone = deleted
    };

    static inline Entry* TombstonePtr() noexcept {
        return reinterpret_cast<Entry*>(uintptr_t{1});
    }

    struct alignas(64) Shard {
        mutable SpinLock lock;
        size_t small_cap = 0;
        size_t main_cap = 0;
        size_t ghost_max_entries = 1024;
        size_t small_bytes = 0;
        size_t main_bytes = 0;

        // Flat open-addressed hash table (zero node allocations, single cache-line linear probe!)
        std::vector<FlatSlot> slots;
        size_t mask = 0;
        size_t live_count = 0;
        size_t tomb_count = 0;

        std::deque<std::shared_ptr<Entry>> small_q;
        std::deque<std::shared_ptr<Entry>> main_q;
        std::deque<uint64_t> ghost_q;
        std::unordered_set<uint64_t> ghost_set;

        void InitTable(size_t initial_pow2);
        void RehashLocked(size_t new_cap);
        Entry* FindLocked(uint64_t file_id, uint64_t block_offset, uint64_t h) const noexcept;
        void InsertSlotLocked(uint64_t file_id, uint64_t block_offset, uint64_t h, Entry* e);
        void EraseSlotLocked(uint64_t file_id, uint64_t block_offset, uint64_t h);

        void EvictIfNeededLocked();
        void EvictSmallLocked();
        void EvictMainLocked();
        void AddGhostLocked(uint64_t khash);
    };

    static inline uint64_t HashPair(uint64_t file_id, uint64_t off) noexcept {
        uint64_t h = file_id * 0x9e3779b97f4a7c15ULL ^ (off * 0xbf58476d1ce4e5b9ULL);
        h ^= h >> 30;
        h *= 0x94d049bb133111ebULL;
        return h ^ (h >> 31);
    }

    static std::atomic<uint64_t> next_cache_id_;
    uint64_t cache_id_ = 0;
    alignas(64) std::atomic<uint64_t> epoch_{1};
    size_t capacity_bytes_;
    size_t num_shards_ = 1;
    std::vector<std::unique_ptr<Shard>> shards_;
};

} // namespace aether
