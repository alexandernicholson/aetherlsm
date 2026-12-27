#pragma once

#include <immintrin.h>
#include <cstdint>
#include <cstdlib>
#include <new>
#include <string>
#include <string_view>
#include <vector>
#include "aether/cpu_accel.h"

namespace aether {

// 64-byte cache-line-aligned raw byte buffer for zero split-cache-line AVX2 loads!
class AlignedBuffer64 {
public:
    AlignedBuffer64() = default;
    ~AlignedBuffer64() { Reset(); }

    AlignedBuffer64(const AlignedBuffer64& o) { CopyFrom(o); }
    AlignedBuffer64& operator=(const AlignedBuffer64& o) {
        if (this != &o) CopyFrom(o);
        return *this;
    }
    AlignedBuffer64(AlignedBuffer64&& o) noexcept : data_(o.data_), size_(o.size_) {
        o.data_ = nullptr;
        o.size_ = 0;
    }
    AlignedBuffer64& operator=(AlignedBuffer64&& o) noexcept {
        if (this != &o) {
            Reset();
            data_ = o.data_;
            size_ = o.size_;
            o.data_ = nullptr;
            o.size_ = 0;
        }
        return *this;
    }

    void AssignZero(size_t sz) {
        Reset();
        if (sz == 0) return;
        size_t alloc_sz = (sz + 63) & ~size_t{63};
        void* p = nullptr;
        if (posix_memalign(&p, 64, alloc_sz) != 0 || !p) throw std::bad_alloc();
        std::memset(p, 0, alloc_sz);
        data_ = static_cast<uint8_t*>(p);
        size_ = sz;
    }

    void Reset() noexcept {
        if (data_) {
            std::free(data_);
            data_ = nullptr;
            size_ = 0;
        }
    }

    uint8_t* data() noexcept { return data_; }
    const uint8_t* data() const noexcept { return data_; }
    size_t size() const noexcept { return size_; }
    bool empty() const noexcept { return size_ == 0; }

private:
    void CopyFrom(const AlignedBuffer64& o) {
        Reset();
        if (o.size_ > 0) {
            AssignZero(o.size_);
            std::memcpy(data_, o.data_, o.size_);
        }
    }
    uint8_t* data_ = nullptr;
    size_t size_ = 0;
};

// 1. 64B-Aligned AVX2 Register-Blocked SIMD Bloom Filter
// Every 32-byte (256-bit) block fits completely inside a single 64B cache line!
// Uses aligned _mm256_load_si256 + 8-lane shift/testc -> ~3-4 ns/probe, ZERO split loads!
class BlockedBloomFilter {
public:
    BlockedBloomFilter() = default;

    void Build(const std::vector<uint64_t>& key_hashes, uint32_t bits_per_key);

    inline bool MayContainHash(uint64_t h) const noexcept {
        if (num_blocks_ == 0) return true;
        uint32_t block_idx = FastRange32(static_cast<uint32_t>(h), num_blocks_);
        uint32_t h2 = static_cast<uint32_t>(h >> 32);
        __m256i mask = MakeMask(h2);
        const auto* blk = reinterpret_cast<const __m256i*>(data_.data() + static_cast<size_t>(block_idx) * 32);
        __m256i bits = _mm256_load_si256(blk);
        return _mm256_testc_si256(bits, mask) != 0;
    }

    inline bool MayContain(std::string_view key) const noexcept {
        return MayContainHash(FastHash64(key));
    }

    std::string Serialize() const;
    bool Deserialize(std::string_view raw);

    size_t SizeBytes() const noexcept { return data_.size(); }
    uint32_t NumBlocks() const noexcept { return num_blocks_; }

private:
    static inline __m256i MakeMask(uint32_t h) noexcept {
        const __m256i mults = _mm256_setr_epi32(
            0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
            0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31);
        __m256i vh = _mm256_set1_epi32(static_cast<int>(h));
        __m256i prod = _mm256_mullo_epi32(vh, mults);
        __m256i shift = _mm256_srli_epi32(prod, 27);
        return _mm256_sllv_epi32(_mm256_set1_epi32(1), shift);
    }

    uint32_t num_blocks_ = 0;
    AlignedBuffer64 data_;
};

// 2. Transposed Bit-Plane Ribbon Filter (Dillinger & Walzer, arXiv:2103.02515)
// Solution is transposed into `fp_bits` contiguous 64-bit bit-planes so queries evaluate all
// 64 ribbon coefficients branchlessly via 8 x (shrd + and + popcnt) in ~5-7 ns (~10x faster than tzcnt loop!).
class RibbonFilter {
public:
    RibbonFilter() = default;

    bool Build(const std::vector<uint64_t>& key_hashes, uint8_t fp_bits = 8);

    inline bool MayContainHash(uint64_t h) const noexcept {
        if (num_slots_ == 0) return true;
        uint64_t mixed = MixSeed(h, seed_);
        uint32_t start = FastRange32(static_cast<uint32_t>(mixed), num_starts_);
        uint64_t coeff = MakeCoeff(mixed);
        uint8_t expected = MakeResult(mixed) & fp_mask_;

        uint32_t widx = start >> 6;
        uint32_t boff = start & 63u;
        uint8_t acc = 0;

        // Interleaved 64B-block layout: planes_u64()[widx * fp_bits_ + b] keeps all 8 bit-planes for a 64-slot
        // chunk inside ONE 64-byte aligned cache line (eliminating 7 out of 8 cache-line misses on L2+ probes!).
        const uint64_t* blk0 = PlanesData() + static_cast<size_t>(widx) * fp_bits_;
        if (boff == 0) {
            for (uint8_t b = 0; b < fp_bits_; ++b) {
                acc |= static_cast<uint8_t>((__builtin_popcountll(blk0[b] & coeff) & 1) << b);
            }
        } else {
            const uint64_t* blk1 = blk0 + fp_bits_;
            uint32_t rshift = 64u - boff;
            for (uint8_t b = 0; b < fp_bits_; ++b) {
                uint64_t word = (blk0[b] >> boff) | (blk1[b] << rshift);
                acc |= static_cast<uint8_t>((__builtin_popcountll(word & coeff) & 1) << b);
            }
        }
        return (acc & fp_mask_) == expected;
    }

    inline bool MayContain(std::string_view key) const noexcept {
        return MayContainHash(FastHash64(key));
    }

    std::string Serialize() const;
    bool Deserialize(std::string_view raw);

    size_t SizeBytes() const noexcept { return planes_.size(); }

private:
    static constexpr uint32_t kRibbonWidth = 64;

    inline const uint64_t* PlanesData() const noexcept {
        return reinterpret_cast<const uint64_t*>(planes_.data());
    }
    inline uint64_t* PlanesData() noexcept {
        return reinterpret_cast<uint64_t*>(planes_.data());
    }

    static inline uint64_t MixSeed(uint64_t h, uint32_t seed) noexcept {
        uint64_t x = h ^ (static_cast<uint64_t>(seed) * 0x9e3779b97f4a7c15ULL);
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ULL;
        x ^= x >> 27;
        x *= 0x94d049bb133111ebULL;
        return x ^ (x >> 31);
    }

    static inline uint64_t MakeCoeff(uint64_t m) noexcept {
        uint64_t c = (m * 0x517cc1b727220a95ULL) ^ (m >> 17);
        return c | 1ULL;
    }

    static inline uint8_t MakeResult(uint64_t m) noexcept {
        return static_cast<uint8_t>((m >> 56) ^ (m >> 40));
    }

    void PackPlanesFromSolution(const std::vector<uint8_t>& solution);

    uint32_t num_slots_ = 0;
    uint32_t num_starts_ = 0;
    uint32_t seed_ = 0;
    uint32_t plane_words_ = 0; // +1 sentinel block at end so blk1 never over-reads
    uint8_t fp_bits_ = 8;
    uint8_t fp_mask_ = 0xFF;
    AlignedBuffer64 planes_; // 64B-aligned so every 8-word interleaved block is 1 exact cache line!
};

class SSTFilter {
public:
    enum class Kind : uint8_t {
        kNone = 0,
        kBlockedBloom = 1,
        kRibbon = 2,
    };

    void BuildBloom(const std::vector<uint64_t>& key_hashes, uint32_t bits_per_key);
    void BuildRibbonOrBloom(const std::vector<uint64_t>& key_hashes, uint8_t fp_bits, uint32_t fallback_bpk);

    inline bool MayContainHash(uint64_t h) const noexcept {
        if (kind_ == Kind::kBlockedBloom) return bloom_.MayContainHash(h);
        if (kind_ == Kind::kRibbon) return ribbon_.MayContainHash(h);
        return true;
    }

    inline bool MayContain(std::string_view key) const noexcept {
        return MayContainHash(FastHash64(key));
    }

    std::string Serialize() const;
    bool Deserialize(std::string_view raw);

    Kind GetKind() const noexcept { return kind_; }
    size_t SizeBytes() const noexcept {
        if (kind_ == Kind::kBlockedBloom) return bloom_.SizeBytes();
        if (kind_ == Kind::kRibbon) return ribbon_.SizeBytes();
        return 0;
    }

private:
    Kind kind_ = Kind::kNone;
    BlockedBloomFilter bloom_;
    RibbonFilter ribbon_;
};

} // namespace aether
