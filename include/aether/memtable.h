#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>
#include "aether/arena.h"
#include "aether/cpu_accel.h"
#include "aether/types.h"

namespace aether {

struct MemEntry {
    uint64_t prefix8;
    uint64_t seq_type;
    uint32_t key_len;
    uint32_t val_len;
    uint8_t fp8;
    uint8_t pad[7];
    std::atomic<const MemEntry*> next_version;

    inline SeqNo Seq() const noexcept { return seq_type >> 8; }
    inline ValueType Type() const noexcept { return static_cast<ValueType>(seq_type & 0xFFu); }
    inline const char* KeyData() const noexcept { return reinterpret_cast<const char*>(this + 1); }
    inline const char* ValData() const noexcept { return reinterpret_cast<const char*>(this + 1) + key_len; }
    inline std::string_view Key() const noexcept { return {KeyData(), key_len}; }
    inline std::string_view Value() const noexcept { return {ValData(), val_len}; }
};

class MemTable {
public:
    static constexpr uint32_t kLeafCap = 32;
    static constexpr uint32_t kInternalCap = 32;

    explicit MemTable(uint64_t id, size_t arena_chunk_bytes = 4ULL * 1024 * 1024);
    ~MemTable() = default;

    MemTable(const MemTable&) = delete;
    MemTable& operator=(const MemTable&) = delete;

    void Add(SeqNo seq, ValueType type, std::string_view key, std::string_view value);
    void AddPrehashed(SeqNo seq, ValueType type, std::string_view key, std::string_view value,
                      uint64_t prefix8, uint8_t fp8);

    enum class LookupResult : uint8_t {
        kNotFound = 0,
        kFoundPut = 1,
        kFoundDelete = 2,
        kFoundMerge = 3,
    };

    LookupResult Get(std::string_view key, SeqNo read_seq,
                     std::string* value_out,
                     std::vector<std::string>* merge_operands,
                     SeqNo min_seq_exclusive = 0) const;

    LookupResult GetPrehashed(std::string_view key, uint64_t prefix8, uint8_t fp8, SeqNo read_seq,
                              std::string* value_out,
                              std::vector<std::string>* merge_operands,
                              SeqNo min_seq_exclusive = 0) const;

    class Iterator {
    public:
        Iterator() = default;
        explicit Iterator(const MemTable* mem);

        void SeekToFirst();
        void Seek(std::string_view target);
        void Next();
        void NextKey();

        bool Valid() const noexcept { return cur_entry_ != nullptr; }
        std::string_view Key() const noexcept { return cur_entry_->Key(); }
        std::string_view Value() const noexcept { return cur_entry_->Value(); }
        uint64_t Prefix8() const noexcept { return cur_entry_->prefix8; }
        SeqNo Seq() const noexcept { return cur_entry_->Seq(); }
        ValueType Type() const noexcept { return cur_entry_->Type(); }
        const MemEntry* Entry() const noexcept { return cur_entry_; }

    private:
        struct LeafSnap {
            const MemEntry* entries[kLeafCap];
            uint32_t count = 0;
            const void* next_leaf = nullptr;
        };
        void LoadLeaf(const void* leaf_ptr);

        const MemTable* mem_ = nullptr;
        LeafSnap snap_{};
        uint32_t slot_ = 0;
        const MemEntry* cur_entry_ = nullptr;
    };

    Iterator NewIterator() const { return Iterator(this); }

    uint64_t Id() const noexcept { return id_; }
    size_t ApproxBytes() const noexcept {
        size_t s = 0;
        for (const auto& ws : write_shards_) s += ws.bytes.load(std::memory_order_relaxed);
        return s;
    }
    uint64_t EntryCount() const noexcept {
        uint64_t s = 0;
        for (const auto& ws : write_shards_) s += ws.count.load(std::memory_order_relaxed);
        return s;
    }
    uint64_t UniqueKeyCount() const noexcept { return unique_keys_.load(std::memory_order_relaxed); }
    SeqNo MinSeq() const noexcept { return min_seq_.load(std::memory_order_acquire); }
    SeqNo MaxSeq() const noexcept { return max_seq_.load(std::memory_order_acquire); }
    bool Empty() const noexcept { return !has_entries_.load(std::memory_order_acquire); }

    void SetImmutable(SeqNo max_seq = kMaxSeqNo) noexcept {
        max_seq_.store(max_seq, std::memory_order_release);
        immutable_.store(true, std::memory_order_release);
    }
    void SetMaxSeq(SeqNo max_seq) noexcept { max_seq_.store(max_seq, std::memory_order_release); }
    bool IsImmutable() const noexcept { return immutable_.load(std::memory_order_acquire); }

private:
    struct alignas(64) NodeHeader {
        std::atomic<uint64_t> version{0};
        bool is_leaf = true;

        inline uint64_t ReadBegin() const noexcept {
            while (true) {
                uint64_t v = version.load(std::memory_order_acquire);
                if ((v & 1ULL) == 0) return v;
                _mm_pause();
            }
        }
        inline bool ReadValidate(uint64_t start_v) const noexcept {
            std::atomic_thread_fence(std::memory_order_acquire);
            return version.load(std::memory_order_relaxed) == start_v;
        }
        inline void WriteLock() noexcept {
            while (true) {
                uint64_t v = version.load(std::memory_order_relaxed);
                if ((v & 1ULL) == 0 &&
                    version.compare_exchange_weak(v, v + 1, std::memory_order_acquire, std::memory_order_relaxed)) {
                    return;
                }
                _mm_pause();
            }
        }
        inline void WriteUnlock() noexcept {
            version.fetch_add(1, std::memory_order_release);
        }
    };

    // Packed so {count, next, high_key, fp_words[4]} all reside in Cache Line 1 (64..127)!
    struct alignas(64) LeafNode {
        NodeHeader hdr;
        std::atomic<uint32_t> count{0};
        uint32_t pad0{0};
        std::atomic<LeafNode*> next{nullptr};
        std::atomic<const MemEntry*> high_key{nullptr};
        std::atomic<uint64_t> fp_words[4];
        std::atomic<uint64_t> prefixes[kLeafCap];
        std::atomic<const MemEntry*> entries[kLeafCap];

        LeafNode() {
            hdr.is_leaf = true;
            for (int i = 0; i < 4; ++i) fp_words[i].store(0, std::memory_order_relaxed);
            for (uint32_t i = 0; i < kLeafCap; ++i) {
                prefixes[i].store(0, std::memory_order_relaxed);
                entries[i].store(nullptr, std::memory_order_relaxed);
            }
        }

        inline void SetFp(uint32_t idx, uint8_t fp) noexcept {
            uint32_t w = idx >> 3;
            uint32_t shift = (idx & 7u) << 3;
            uint64_t cur = fp_words[w].load(std::memory_order_relaxed);
            cur = (cur & ~(0xFFULL << shift)) | (static_cast<uint64_t>(fp) << shift);
            fp_words[w].store(cur, std::memory_order_relaxed);
        }

        inline uint8_t GetFp(uint32_t idx) const noexcept {
            uint32_t w = idx >> 3;
            uint32_t shift = (idx & 7u) << 3;
            return static_cast<uint8_t>((fp_words[w].load(std::memory_order_relaxed) >> shift) & 0xFFu);
        }
    };

    struct alignas(64) InternalNode {
        NodeHeader hdr;
        std::atomic<uint32_t> num_keys{0};
        std::atomic<uint64_t> sep_prefixes[kInternalCap];
        std::atomic<const MemEntry*> sep_keys[kInternalCap];
        std::atomic<NodeHeader*> children[kInternalCap + 1];

        InternalNode() {
            hdr.is_leaf = false;
            for (uint32_t i = 0; i < kInternalCap; ++i) {
                sep_prefixes[i].store(0, std::memory_order_relaxed);
                sep_keys[i].store(nullptr, std::memory_order_relaxed);
                children[i].store(nullptr, std::memory_order_relaxed);
            }
            children[kInternalCap].store(nullptr, std::memory_order_relaxed);
        }
    };

    MemEntry* AllocateEntry(SeqNo seq, ValueType type, std::string_view key, std::string_view value,
                            uint64_t prefix8, uint8_t fp8);
    LeafNode* AllocateLeaf();
    InternalNode* AllocateInternal();

    const LeafNode* FindLeafOptimistic(std::string_view key, uint64_t prefix8) const noexcept;
    LeafNode* FindLeafMutable(std::string_view key, uint64_t prefix8) noexcept;

    void InsertWithSplit(MemEntry* entry);
    void InsertIntoParentLocked(NodeHeader* left, const MemEntry* sep, NodeHeader* right,
                                InternalNode** path, int depth);

    static void SpliceVersionChain(std::atomic<const MemEntry*>& slot, MemEntry* entry) noexcept;

    static inline int CompareKeyEntry(std::string_view key, uint64_t prefix8, const MemEntry* e) noexcept {
        return FastCompareWithPrefix(prefix8, key.data(), key.size(),
                                     e->prefix8, e->KeyData(), e->key_len);
    }

    static LookupResult ResolveVersionChain(const MemEntry* head, SeqNo read_seq,
                                            SeqNo min_seq_exclusive,
                                            std::string* value_out,
                                            std::vector<std::string>* merge_operands);

    uint64_t id_;
    ConcurrentArena arena_;
    alignas(64) std::atomic<NodeHeader*> root_{nullptr};
    alignas(64) std::atomic<LeafNode*> leftmost_leaf_{nullptr};
    alignas(64) std::atomic<LeafNode*> rightmost_leaf_{nullptr};
    alignas(64) std::mutex tree_split_mu_;

    struct alignas(64) WriteCounterShard {
        std::atomic<uint64_t> bytes{0};
        std::atomic<uint64_t> count{0};
    };
    WriteCounterShard write_shards_[16];
    alignas(64) std::atomic<bool> has_entries_{false};
    alignas(64) std::atomic<uint64_t> unique_keys_{0};
    alignas(64) std::atomic<SeqNo> min_seq_{kMaxSeqNo};
    alignas(64) std::atomic<SeqNo> max_seq_{kMaxSeqNo};
    std::atomic<bool> immutable_{false};
};

} // namespace aether
