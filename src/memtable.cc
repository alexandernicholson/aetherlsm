#include "aether/memtable.h"
#include <algorithm>
#include <cassert>
#include <cstring>
#include <new>

namespace aether {

MemTable::MemTable(uint64_t id, size_t arena_chunk_bytes)
    : id_(id), arena_(arena_chunk_bytes) {
    LeafNode* leaf = AllocateLeaf();
    root_.store(&leaf->hdr, std::memory_order_release);
    leftmost_leaf_.store(leaf, std::memory_order_release);
    rightmost_leaf_.store(leaf, std::memory_order_release);
}

MemEntry* MemTable::AllocateEntry(SeqNo seq, ValueType type, std::string_view key,
                                  std::string_view value, uint64_t prefix8, uint8_t fp8) {
    size_t total = sizeof(MemEntry) + key.size() + value.size();
    char* mem = arena_.Allocate(total, alignof(MemEntry));
    auto* e = reinterpret_cast<MemEntry*>(mem);
    e->prefix8 = prefix8;
    e->seq_type = (seq << 8) | static_cast<uint8_t>(type);
    e->key_len = static_cast<uint32_t>(key.size());
    e->val_len = static_cast<uint32_t>(value.size());
    e->fp8 = fp8;
    e->next_version.store(nullptr, std::memory_order_relaxed);
    if (!key.empty()) std::memcpy(mem + sizeof(MemEntry), key.data(), key.size());
    if (!value.empty()) std::memcpy(mem + sizeof(MemEntry) + key.size(), value.data(), value.size());
    return e;
}

MemTable::LeafNode* MemTable::AllocateLeaf() {
    char* mem = arena_.Allocate(sizeof(LeafNode), alignof(LeafNode));
    return new (mem) LeafNode();
}

MemTable::InternalNode* MemTable::AllocateInternal() {
    char* mem = arena_.Allocate(sizeof(InternalNode), alignof(InternalNode));
    return new (mem) InternalNode();
}

void MemTable::SpliceVersionChain(std::atomic<const MemEntry*>& slot, MemEntry* entry) noexcept {
    const MemEntry* head = slot.load(std::memory_order_acquire);
    if (!head || entry->Seq() >= head->Seq()) {
        entry->next_version.store(head, std::memory_order_release);
        slot.store(entry, std::memory_order_release);
    } else {
        auto* prev = const_cast<MemEntry*>(head);
        const MemEntry* curr = prev->next_version.load(std::memory_order_acquire);
        while (curr && curr->Seq() > entry->Seq()) {
            prev = const_cast<MemEntry*>(curr);
            curr = prev->next_version.load(std::memory_order_acquire);
        }
        entry->next_version.store(curr, std::memory_order_release);
        prev->next_version.store(entry, std::memory_order_release);
    }
}

const MemTable::LeafNode* MemTable::FindLeafOptimistic(std::string_view key, uint64_t prefix8) const noexcept {
restart:
    const NodeHeader* cur = root_.load(std::memory_order_acquire);
    uint64_t v = cur->ReadBegin();

    while (!cur->is_leaf) {
        const auto* in = reinterpret_cast<const InternalNode*>(cur);
        uint32_t n = in->num_keys.load(std::memory_order_relaxed);

        uint32_t lo = 0, hi = n;
        while (lo < hi) {
            uint32_t mid = (lo + hi) >> 1;
            uint64_t mp = in->sep_prefixes[mid].load(std::memory_order_relaxed);
            int cmp;
            if (prefix8 != mp) {
                cmp = (prefix8 < mp) ? -1 : 1;
            } else {
                const MemEntry* se = in->sep_keys[mid].load(std::memory_order_acquire);
                if (!se) goto restart;
                cmp = CompareKeyEntry(key, prefix8, se);
            }
            if (cmp < 0) hi = mid;
            else lo = mid + 1;
        }
        const NodeHeader* child = in->children[lo].load(std::memory_order_acquire);
        if (!cur->ReadValidate(v) || !child) goto restart;

        PrefetchRead(child);
        uint64_t child_v = child->ReadBegin();
        if (!cur->ReadValidate(v)) goto restart;

        cur = child;
        v = child_v;
    }

    const auto* leaf = reinterpret_cast<const LeafNode*>(cur);
    while (true) {
        const MemEntry* hk = leaf->high_key.load(std::memory_order_acquire);
        if (!hk) break;
        int cmp = CompareKeyEntry(key, prefix8, hk);
        LeafNode* nxt = leaf->next.load(std::memory_order_acquire);
        if (!leaf->hdr.ReadValidate(v)) goto restart;
        if (cmp >= 0 && nxt) {
            leaf = nxt;
            v = leaf->hdr.ReadBegin();
            continue;
        }
        break;
    }
    return leaf;
}

MemTable::LeafNode* MemTable::FindLeafMutable(std::string_view key, uint64_t prefix8) noexcept {
    return const_cast<LeafNode*>(FindLeafOptimistic(key, prefix8));
}

MemTable::LookupResult MemTable::ResolveVersionChain(const MemEntry* head, SeqNo read_seq,
                                                     SeqNo min_seq_exclusive,
                                                     std::string* value_out,
                                                     std::vector<std::string>* merge_operands) {
    const MemEntry* cur = head;
    bool saw_merge = false;
    while (cur != nullptr) {
        SeqNo s = cur->Seq();
        if (s <= read_seq) {
            if (min_seq_exclusive > 0 && s <= min_seq_exclusive) {
                // Masked by a newer GLORAN range delete!
                return LookupResult::kFoundDelete;
            }
            ValueType t = cur->Type();
            if (t == ValueType::kPut) {
                if (value_out) value_out->assign(cur->ValData(), cur->val_len);
                return LookupResult::kFoundPut;
            }
            if (t == ValueType::kDelete) {
                return LookupResult::kFoundDelete;
            }
            if (t == ValueType::kMerge) {
                saw_merge = true;
                if (merge_operands) {
                    merge_operands->emplace_back(cur->ValData(), cur->val_len);
                }
            }
        }
        cur = cur->next_version.load(std::memory_order_acquire);
    }
    return saw_merge ? LookupResult::kFoundMerge : LookupResult::kNotFound;
}

MemTable::LookupResult MemTable::Get(std::string_view key, SeqNo read_seq,
                                     std::string* value_out,
                                     std::vector<std::string>* merge_operands,
                                     SeqNo min_seq_exclusive) const {
    uint64_t prefix8 = LoadPrefix8BE(key);
    uint8_t fp8 = Fingerprint8(FastHash64(key));
    return GetPrehashed(key, prefix8, fp8, read_seq, value_out, merge_operands, min_seq_exclusive);
}

MemTable::LookupResult MemTable::GetPrehashed(std::string_view key, uint64_t prefix8, uint8_t fp8,
                                              SeqNo read_seq, std::string* value_out,
                                              std::vector<std::string>* merge_operands,
                                              SeqNo min_seq_exclusive) const {
    if (Empty()) return LookupResult::kNotFound;
    const LeafNode* leaf = FindLeafOptimistic(key, prefix8);
    while (true) {
        uint64_t v = leaf->hdr.ReadBegin();

        const MemEntry* hk = leaf->high_key.load(std::memory_order_acquire);
        if (hk && CompareKeyEntry(key, prefix8, hk) >= 0) {
            LeafNode* nxt = leaf->next.load(std::memory_order_acquire);
            if (!leaf->hdr.ReadValidate(v)) {
                leaf = FindLeafOptimistic(key, prefix8);
                continue;
            }
            if (nxt) { leaf = nxt; continue; }
            leaf = FindLeafOptimistic(key, prefix8);
            continue;
        }

        uint32_t n = leaf->count.load(std::memory_order_relaxed);
        if (n == 0) {
            if (!leaf->hdr.ReadValidate(v)) continue;
            return LookupResult::kNotFound;
        }

        uint64_t w0 = leaf->fp_words[0].load(std::memory_order_relaxed);
        uint64_t w1 = leaf->fp_words[1].load(std::memory_order_relaxed);
        uint64_t w2 = leaf->fp_words[2].load(std::memory_order_relaxed);
        uint64_t w3 = leaf->fp_words[3].load(std::memory_order_relaxed);

        __m256i v_fps = _mm256_set_epi64x(static_cast<long long>(w3), static_cast<long long>(w2),
                                          static_cast<long long>(w1), static_cast<long long>(w0));
        __m256i v_tgt = _mm256_set1_epi8(static_cast<char>(fp8));
        uint32_t mask = static_cast<uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v_fps, v_tgt)));
        if (n < 32) mask &= (uint32_t{1} << n) - 1u;

        const MemEntry* matched = nullptr;
        while (mask != 0) {
            uint32_t idx = static_cast<uint32_t>(__builtin_ctz(mask));
            mask &= (mask - 1u);
            uint64_t p = leaf->prefixes[idx].load(std::memory_order_relaxed);
            if (p == prefix8) {
                const MemEntry* e = leaf->entries[idx].load(std::memory_order_acquire);
                if (e && e->key_len == key.size() &&
                    (key.size() <= 8 || std::memcmp(e->KeyData() + 8, key.data() + 8, key.size() - 8) == 0)) {
                    matched = e;
                    break;
                }
            }
        }

        if (!leaf->hdr.ReadValidate(v)) {
            leaf = FindLeafOptimistic(key, prefix8);
            continue;
        }

        if (!matched) return LookupResult::kNotFound;
        return ResolveVersionChain(matched, read_seq, min_seq_exclusive, value_out, merge_operands);
    }
}

void MemTable::Add(SeqNo seq, ValueType type, std::string_view key, std::string_view value) {
    uint64_t prefix8 = LoadPrefix8BE(key);
    uint8_t fp8 = Fingerprint8(FastHash64(key));
    AddPrehashed(seq, type, key, value, prefix8, fp8);
}

void MemTable::AddPrehashed(SeqNo seq, ValueType type, std::string_view key, std::string_view value,
                            uint64_t prefix8, uint8_t fp8) {
    MemEntry* entry = AllocateEntry(seq, type, key, value, prefix8, fp8);

    auto& ws = write_shards_[MetricsThreadSlot() & 15u];
    ws.bytes.fetch_add(sizeof(MemEntry) + key.size() + value.size() + 16, std::memory_order_relaxed);
    ws.count.fetch_add(1, std::memory_order_relaxed);
    SeqNo cur_min = min_seq_.load(std::memory_order_relaxed);
    while (seq < cur_min && !min_seq_.compare_exchange_weak(cur_min, seq, std::memory_order_release, std::memory_order_relaxed)) {}
    if (!has_entries_.load(std::memory_order_relaxed)) {
        has_entries_.store(true, std::memory_order_release);
    }

    // Optimistic pre-check BEFORE locking rightmost_leaf_ (eliminates cache-line bouncing on random writes!)
    LeafNode* rm = rightmost_leaf_.load(std::memory_order_acquire);
    if (rm) {
        uint64_t v = rm->hdr.ReadBegin();
        bool try_rightmost = false;
        if (rm->high_key.load(std::memory_order_acquire) == nullptr) {
            uint32_t n = rm->count.load(std::memory_order_relaxed);
            if (n == 0) {
                try_rightmost = true;
            } else if (n < kLeafCap) {
                uint64_t last_p = rm->prefixes[n - 1].load(std::memory_order_relaxed);
                if (prefix8 >= last_p) try_rightmost = true;
            }
        }
        if (try_rightmost && rm->hdr.ReadValidate(v)) {
            rm->hdr.WriteLock();
            if (rm->high_key.load(std::memory_order_acquire) == nullptr) {
                uint32_t n = rm->count.load(std::memory_order_relaxed);
                if (n > 0 && n < kLeafCap) {
                    const MemEntry* last = rm->entries[n - 1].load(std::memory_order_acquire);
                    int cmp = CompareKeyEntry(key, prefix8, last);
                    if (cmp > 0) {
                        rm->prefixes[n].store(prefix8, std::memory_order_relaxed);
                        rm->entries[n].store(entry, std::memory_order_release);
                        rm->SetFp(n, fp8);
                        rm->count.store(n + 1, std::memory_order_relaxed);
                        rm->hdr.WriteUnlock();
                        unique_keys_.fetch_add(1, std::memory_order_relaxed);
                        return;
                    } else if (cmp == 0) {
                        SpliceVersionChain(rm->entries[n - 1], entry);
                        rm->hdr.WriteUnlock();
                        return;
                    }
                } else if (n == 0 && leftmost_leaf_.load(std::memory_order_acquire) == rm) {
                    rm->prefixes[0].store(prefix8, std::memory_order_relaxed);
                    rm->entries[0].store(entry, std::memory_order_release);
                    rm->SetFp(0, fp8);
                    rm->count.store(1, std::memory_order_relaxed);
                    rm->hdr.WriteUnlock();
                    unique_keys_.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
            }
            rm->hdr.WriteUnlock();
        }
    }

    // Fast path 2: Find leaf and insert/update under leaf lock ONLY
    while (true) {
        LeafNode* leaf = FindLeafMutable(key, prefix8);
        leaf->hdr.WriteLock();

        const MemEntry* hk = leaf->high_key.load(std::memory_order_acquire);
        if (hk && CompareKeyEntry(key, prefix8, hk) >= 0) {
            leaf->hdr.WriteUnlock();
            continue;
        }

        uint32_t n = leaf->count.load(std::memory_order_relaxed);
        uint32_t lo = 0, hi = n;
        while (lo < hi) {
            uint32_t mid = (lo + hi) >> 1;
            uint64_t mp = leaf->prefixes[mid].load(std::memory_order_relaxed);
            int cmp;
            if (prefix8 != mp) {
                cmp = (prefix8 < mp) ? -1 : 1;
            } else {
                const MemEntry* me = leaf->entries[mid].load(std::memory_order_acquire);
                cmp = CompareKeyEntry(key, prefix8, me);
            }
            if (cmp < 0) hi = mid;
            else if (cmp > 0) lo = mid + 1;
            else {
                SpliceVersionChain(leaf->entries[mid], entry);
                leaf->hdr.WriteUnlock();
                return;
            }
        }

        if (n < kLeafCap) {
            for (uint32_t i = n; i > lo; --i) {
                leaf->prefixes[i].store(leaf->prefixes[i - 1].load(std::memory_order_relaxed), std::memory_order_relaxed);
                leaf->entries[i].store(leaf->entries[i - 1].load(std::memory_order_acquire), std::memory_order_release);
                leaf->SetFp(i, leaf->GetFp(i - 1));
            }
            leaf->prefixes[lo].store(prefix8, std::memory_order_relaxed);
            leaf->entries[lo].store(entry, std::memory_order_release);
            leaf->SetFp(lo, fp8);
            leaf->count.store(n + 1, std::memory_order_relaxed);
            leaf->hdr.WriteUnlock();
            unique_keys_.fetch_add(1, std::memory_order_relaxed);
            return;
        }

        leaf->hdr.WriteUnlock();
        InsertWithSplit(entry);
        return;
    }
}

void MemTable::InsertWithSplit(MemEntry* entry) {
    std::lock_guard<std::mutex> split_lk(tree_split_mu_);

    std::string_view key = entry->Key();
    uint64_t prefix8 = entry->prefix8;

    InternalNode* path[16];
    int depth = 0;
    NodeHeader* cur = root_.load(std::memory_order_acquire);
    while (!cur->is_leaf) {
        auto* in = reinterpret_cast<InternalNode*>(cur);
        assert(depth < 16);
        path[depth++] = in;
        uint32_t n = in->num_keys.load(std::memory_order_relaxed);
        uint32_t lo = 0, hi = n;
        while (lo < hi) {
            uint32_t mid = (lo + hi) >> 1;
            uint64_t mp = in->sep_prefixes[mid].load(std::memory_order_relaxed);
            int cmp = (prefix8 != mp) ? (prefix8 < mp ? -1 : 1)
                                      : CompareKeyEntry(key, prefix8, in->sep_keys[mid].load(std::memory_order_acquire));
            if (cmp < 0) hi = mid;
            else lo = mid + 1;
        }
        cur = in->children[lo].load(std::memory_order_acquire);
    }

    auto* leaf = reinterpret_cast<LeafNode*>(cur);
    leaf->hdr.WriteLock();

    uint32_t n = leaf->count.load(std::memory_order_relaxed);
    uint32_t lo = 0, hi = n;
    while (lo < hi) {
        uint32_t mid = (lo + hi) >> 1;
        uint64_t mp = leaf->prefixes[mid].load(std::memory_order_relaxed);
        int cmp = (prefix8 != mp) ? (prefix8 < mp ? -1 : 1)
                                  : CompareKeyEntry(key, prefix8, leaf->entries[mid].load(std::memory_order_acquire));
        if (cmp < 0) hi = mid;
        else if (cmp > 0) lo = mid + 1;
        else {
            SpliceVersionChain(leaf->entries[mid], entry);
            leaf->hdr.WriteUnlock();
            return;
        }
    }

    if (n < kLeafCap) {
        for (uint32_t i = n; i > lo; --i) {
            leaf->prefixes[i].store(leaf->prefixes[i - 1].load(std::memory_order_relaxed), std::memory_order_relaxed);
            leaf->entries[i].store(leaf->entries[i - 1].load(std::memory_order_acquire), std::memory_order_release);
            leaf->SetFp(i, leaf->GetFp(i - 1));
        }
        leaf->prefixes[lo].store(prefix8, std::memory_order_relaxed);
        leaf->entries[lo].store(entry, std::memory_order_release);
        leaf->SetFp(lo, entry->fp8);
        leaf->count.store(n + 1, std::memory_order_relaxed);
        leaf->hdr.WriteUnlock();
        unique_keys_.fetch_add(1, std::memory_order_relaxed);
        return;
    }

    const MemEntry* tmp_entries[kLeafCap + 1];
    for (uint32_t i = 0; i < lo; ++i) tmp_entries[i] = leaf->entries[i].load(std::memory_order_acquire);
    tmp_entries[lo] = entry;
    for (uint32_t i = lo; i < n; ++i) tmp_entries[i + 1] = leaf->entries[i].load(std::memory_order_acquire);

    uint32_t total = n + 1;
    uint32_t split = (lo == n && leaf->high_key.load(std::memory_order_acquire) == nullptr)
                         ? (total * 3 / 4)
                         : (total / 2);

    LeafNode* right = AllocateLeaf();
    right->next.store(leaf->next.load(std::memory_order_acquire), std::memory_order_release);
    right->high_key.store(leaf->high_key.load(std::memory_order_acquire), std::memory_order_release);

    uint32_t rcount = total - split;
    for (uint32_t i = 0; i < rcount; ++i) {
        const MemEntry* e = tmp_entries[split + i];
        right->prefixes[i].store(e->prefix8, std::memory_order_relaxed);
        right->entries[i].store(e, std::memory_order_release);
        right->SetFp(i, e->fp8);
    }
    right->count.store(rcount, std::memory_order_relaxed);

    const MemEntry* sep = tmp_entries[split];

    for (uint32_t i = 0; i < split; ++i) {
        const MemEntry* e = tmp_entries[i];
        leaf->prefixes[i].store(e->prefix8, std::memory_order_relaxed);
        leaf->entries[i].store(e, std::memory_order_release);
        leaf->SetFp(i, e->fp8);
    }
    leaf->count.store(split, std::memory_order_relaxed);
    leaf->high_key.store(sep, std::memory_order_release);
    leaf->next.store(right, std::memory_order_release);

    if (rightmost_leaf_.load(std::memory_order_relaxed) == leaf) {
        rightmost_leaf_.store(right, std::memory_order_release);
    }

    leaf->hdr.WriteUnlock();
    unique_keys_.fetch_add(1, std::memory_order_relaxed);

    InsertIntoParentLocked(&leaf->hdr, sep, &right->hdr, path, depth);
}

void MemTable::InsertIntoParentLocked(NodeHeader* left, const MemEntry* sep, NodeHeader* right,
                                      InternalNode** path, int depth) {
    if (depth == 0) {
        InternalNode* new_root = AllocateInternal();
        new_root->sep_prefixes[0].store(sep->prefix8, std::memory_order_relaxed);
        new_root->sep_keys[0].store(sep, std::memory_order_release);
        new_root->children[0].store(left, std::memory_order_release);
        new_root->children[1].store(right, std::memory_order_release);
        new_root->num_keys.store(1, std::memory_order_relaxed);
        root_.store(&new_root->hdr, std::memory_order_release);
        return;
    }

    InternalNode* parent = path[depth - 1];
    parent->hdr.WriteLock();

    uint32_t n = parent->num_keys.load(std::memory_order_relaxed);
    uint32_t pos = 0;
    while (pos <= n && parent->children[pos].load(std::memory_order_acquire) != left) {
        ++pos;
    }
    assert(pos <= n);

    if (n < kInternalCap) {
        for (uint32_t i = n; i > pos; --i) {
            parent->sep_prefixes[i].store(parent->sep_prefixes[i - 1].load(std::memory_order_relaxed), std::memory_order_relaxed);
            parent->sep_keys[i].store(parent->sep_keys[i - 1].load(std::memory_order_acquire), std::memory_order_release);
            parent->children[i + 1].store(parent->children[i].load(std::memory_order_acquire), std::memory_order_release);
        }
        parent->sep_prefixes[pos].store(sep->prefix8, std::memory_order_relaxed);
        parent->sep_keys[pos].store(sep, std::memory_order_release);
        parent->children[pos + 1].store(right, std::memory_order_release);
        parent->num_keys.store(n + 1, std::memory_order_relaxed);
        parent->hdr.WriteUnlock();
        return;
    }

    const MemEntry* tmp_keys[kInternalCap + 1];
    NodeHeader* tmp_children[kInternalCap + 2];

    for (uint32_t i = 0; i < pos; ++i) {
        tmp_keys[i] = parent->sep_keys[i].load(std::memory_order_acquire);
        tmp_children[i] = parent->children[i].load(std::memory_order_acquire);
    }
    tmp_children[pos] = left;
    tmp_keys[pos] = sep;
    tmp_children[pos + 1] = right;
    for (uint32_t i = pos; i < n; ++i) {
        tmp_keys[i + 1] = parent->sep_keys[i].load(std::memory_order_acquire);
        tmp_children[i + 2] = parent->children[i + 1].load(std::memory_order_acquire);
    }

    uint32_t total_keys = n + 1;
    uint32_t mid = total_keys / 2;
    const MemEntry* promote = tmp_keys[mid];

    InternalNode* right_in = AllocateInternal();
    uint32_t rkeys = total_keys - mid - 1;
    for (uint32_t i = 0; i < rkeys; ++i) {
        right_in->sep_prefixes[i].store(tmp_keys[mid + 1 + i]->prefix8, std::memory_order_relaxed);
        right_in->sep_keys[i].store(tmp_keys[mid + 1 + i], std::memory_order_release);
        right_in->children[i].store(tmp_children[mid + 1 + i], std::memory_order_release);
    }
    right_in->children[rkeys].store(tmp_children[total_keys], std::memory_order_release);
    right_in->num_keys.store(rkeys, std::memory_order_relaxed);

    for (uint32_t i = 0; i < mid; ++i) {
        parent->sep_prefixes[i].store(tmp_keys[i]->prefix8, std::memory_order_relaxed);
        parent->sep_keys[i].store(tmp_keys[i], std::memory_order_release);
        parent->children[i].store(tmp_children[i], std::memory_order_release);
    }
    parent->children[mid].store(tmp_children[mid], std::memory_order_release);
    parent->num_keys.store(mid, std::memory_order_relaxed);
    parent->hdr.WriteUnlock();

    InsertIntoParentLocked(&parent->hdr, promote, &right_in->hdr, path, depth - 1);
}

// ---------------- MemTable::Iterator ----------------

MemTable::Iterator::Iterator(const MemTable* mem) : mem_(mem) {}

void MemTable::Iterator::LoadLeaf(const void* leaf_ptr) {
    if (!leaf_ptr) {
        snap_.count = 0;
        snap_.next_leaf = nullptr;
        cur_entry_ = nullptr;
        return;
    }
    const auto* leaf = static_cast<const LeafNode*>(leaf_ptr);
    while (true) {
        uint64_t v = leaf->hdr.ReadBegin();
        uint32_t n = leaf->count.load(std::memory_order_relaxed);
        if (n > kLeafCap) continue;
        for (uint32_t i = 0; i < n; ++i) {
            snap_.entries[i] = leaf->entries[i].load(std::memory_order_acquire);
        }
        snap_.next_leaf = leaf->next.load(std::memory_order_acquire);
        if (!leaf->hdr.ReadValidate(v)) continue;
        snap_.count = n;
        slot_ = 0;
        cur_entry_ = (n > 0) ? snap_.entries[0] : nullptr;
        if (snap_.next_leaf) PrefetchRead(snap_.next_leaf);
        return;
    }
}

void MemTable::Iterator::SeekToFirst() {
    if (!mem_) { cur_entry_ = nullptr; return; }
    const LeafNode* cur = mem_->leftmost_leaf_.load(std::memory_order_acquire);
    while (cur) {
        LoadLeaf(cur);
        if (snap_.count > 0) return;
        cur = static_cast<const LeafNode*>(snap_.next_leaf);
    }
    cur_entry_ = nullptr;
}

void MemTable::Iterator::Seek(std::string_view target) {
    if (!mem_) { cur_entry_ = nullptr; return; }
    uint64_t prefix8 = LoadPrefix8BE(target);
    const LeafNode* leaf = mem_->FindLeafOptimistic(target, prefix8);
    while (leaf) {
        LoadLeaf(leaf);
        uint32_t lo = 0, hi = snap_.count;
        while (lo < hi) {
            uint32_t mid = (lo + hi) >> 1;
            int cmp = CompareKeyEntry(target, prefix8, snap_.entries[mid]);
            if (cmp <= 0) hi = mid;
            else lo = mid + 1;
        }
        if (lo < snap_.count) {
            slot_ = lo;
            cur_entry_ = snap_.entries[lo];
            return;
        }
        leaf = static_cast<const LeafNode*>(snap_.next_leaf);
    }
    cur_entry_ = nullptr;
}

void MemTable::Iterator::Next() {
    if (!cur_entry_) return;
    const MemEntry* older = cur_entry_->next_version.load(std::memory_order_acquire);
    if (older) {
        cur_entry_ = older;
        return;
    }
    NextKey();
}

void MemTable::Iterator::NextKey() {
    if (!cur_entry_) return;
    ++slot_;
    if (slot_ < snap_.count) {
        cur_entry_ = snap_.entries[slot_];
        return;
    }
    const void* nxt = snap_.next_leaf;
    while (nxt) {
        LoadLeaf(nxt);
        if (snap_.count > 0) return;
        nxt = snap_.next_leaf;
    }
    cur_entry_ = nullptr;
}

} // namespace aether
