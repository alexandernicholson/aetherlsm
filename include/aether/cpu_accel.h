#pragma once

#include <immintrin.h>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace aether {

static_assert(std::endian::native == std::endian::little, "AetherLSM targets little-endian x86-64");

constexpr size_t kCacheLineSize = 64;

inline void PrefetchRead(const void* addr) noexcept {
    _mm_prefetch(reinterpret_cast<const char*>(addr), _MM_HINT_T0);
}

inline void PrefetchReadNTA(const void* addr) noexcept {
    _mm_prefetch(reinterpret_cast<const char*>(addr), _MM_HINT_NTA);
}

inline void PrefetchWrite(const void* addr) noexcept {
    __builtin_prefetch(addr, 1, 3);
}

// 3-way pipelined SSE4.2 + PCLMULQDQ branchless hardware CRC32C
uint32_t Crc32c(const void* data, size_t len, uint32_t init_crc = 0) noexcept;

inline uint32_t MaskCrc32c(uint32_t crc) noexcept {
    return ((crc >> 15) | (crc << 17)) + 0xa282ead8u;
}
inline uint32_t UnmaskCrc32c(uint32_t masked) noexcept {
    uint32_t rot = masked - 0xa282ead8u;
    return (rot >> 17) | (rot << 15);
}

// 3-way pipelined SSE4.2 CRC32C + 128-bit mulx avalanche hash (saturates Haswell 1/3 latency/tput)
inline uint64_t FastHash64(const void* data, size_t len, uint64_t seed = 0x9e3779b97f4a7c15ULL) noexcept {
    const auto* p = static_cast<const uint8_t*>(data);
    uint64_t h1 = seed ^ (len * 0xbf58476d1ce4e5b9ULL);
    uint64_t h2 = seed ^ 0x94d049bb133111ebULL;
    uint64_t h3 = seed ^ 0x517cc1b727220a95ULL;

    size_t i = 0;
    while (i + 24 <= len) {
        uint64_t v1, v2, v3;
        std::memcpy(&v1, p + i, 8);
        std::memcpy(&v2, p + i + 8, 8);
        std::memcpy(&v3, p + i + 16, 8);
        h1 = _mm_crc32_u64(h1, v1);
        h2 = _mm_crc32_u64(h2, v2);
        h3 = _mm_crc32_u64(h3, v3);
        i += 24;
    }
    if (i + 16 <= len) {
        uint64_t v1, v2;
        std::memcpy(&v1, p + i, 8);
        std::memcpy(&v2, p + i + 8, 8);
        h1 = _mm_crc32_u64(h1, v1);
        h2 = _mm_crc32_u64(h2, v2);
        i += 16;
    }
    if (i + 8 <= len) {
        uint64_t v1;
        std::memcpy(&v1, p + i, 8);
        h3 = _mm_crc32_u64(h3, v1);
        i += 8;
    }
    if (i + 4 <= len) {
        uint32_t v;
        std::memcpy(&v, p + i, 4);
        h2 = _mm_crc32_u32(static_cast<uint32_t>(h2), v);
        i += 4;
    }
    while (i < len) {
        h1 = _mm_crc32_u8(static_cast<uint32_t>(h1), p[i]);
        ++i;
    }

    uint64_t a = (h1 ^ h3) ^ 0xa0761d6478bd642fULL;
    uint64_t b = (h2 ^ (h3 * 0x2545f4914f6cdd1dULL)) ^ 0xe7037ed1a0b428dbULL;
    __uint128_t m = static_cast<__uint128_t>(a) * static_cast<__uint128_t>(b);
    uint64_t res = static_cast<uint64_t>(m) ^ static_cast<uint64_t>(m >> 64);
    res ^= res >> 30;
    res *= 0xbf58476d1ce4e5b9ULL;
    res ^= res >> 27;
    res *= 0x94d049bb133111ebULL;
    return res ^ (res >> 31);
}

inline uint64_t FastHash64(std::string_view sv, uint64_t seed = 0x9e3779b97f4a7c15ULL) noexcept {
    return FastHash64(sv.data(), sv.size(), seed);
}

inline uint8_t Fingerprint8(uint64_t h) noexcept {
    return static_cast<uint8_t>((h >> 56) ^ (h >> 48));
}

inline uint64_t LoadPrefix8BE(const char* data, size_t len) noexcept {
    if (len >= 8) {
        uint64_t v;
        std::memcpy(&v, data, 8);
        return __builtin_bswap64(v);
    }
    uint64_t v = 0;
    if (len > 0) {
        std::memcpy(&v, data, len);
        v = __builtin_bswap64(v);
    }
    return v;
}

inline uint64_t LoadPrefix8BE(std::string_view sv) noexcept {
    return LoadPrefix8BE(sv.data(), sv.size());
}

// Strict-aliasing & alignment-UB-free AVX2 lexicographical comparison (memcpy compiles to vmovdqu!)
inline int FastCompare(const char* a, size_t alen, const char* b, size_t blen) noexcept {
    size_t min_len = alen < blen ? alen : blen;
    size_t i = 0;

    while (i + 32 <= min_len) {
        __m256i va, vb;
        std::memcpy(&va, a + i, 32);
        std::memcpy(&vb, b + i, 32);
        uint32_t eq = static_cast<uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(va, vb)));
        if (eq != 0xFFFFFFFFu) {
            uint32_t diff_idx = static_cast<uint32_t>(__builtin_ctz(~eq));
            uint8_t ca = static_cast<uint8_t>(a[i + diff_idx]);
            uint8_t cb = static_cast<uint8_t>(b[i + diff_idx]);
            return ca < cb ? -1 : 1;
        }
        i += 32;
    }

    while (i + 8 <= min_len) {
        uint64_t va, vb;
        std::memcpy(&va, a + i, 8);
        std::memcpy(&vb, b + i, 8);
        if (va != vb) {
            uint64_t ba = __builtin_bswap64(va);
            uint64_t bb = __builtin_bswap64(vb);
            return ba < bb ? -1 : 1;
        }
        i += 8;
    }

    while (i < min_len) {
        uint8_t ca = static_cast<uint8_t>(a[i]);
        uint8_t cb = static_cast<uint8_t>(b[i]);
        if (ca != cb) return ca < cb ? -1 : 1;
        ++i;
    }
    return alen < blen ? -1 : (alen > blen ? 1 : 0);
}

inline int FastCompare(std::string_view a, std::string_view b) noexcept {
    return FastCompare(a.data(), a.size(), b.data(), b.size());
}

inline int FastCompareWithPrefix(uint64_t pa, const char* a, size_t alen,
                                 uint64_t pb, const char* b, size_t blen) noexcept {
    if (pa != pb) return pa < pb ? -1 : 1;
    if (alen <= 8 && blen <= 8) {
        return alen < blen ? -1 : (alen > blen ? 1 : 0);
    }
    if (alen <= 8) return -1;
    if (blen <= 8) return 1;
    return FastCompare(a + 8, alen - 8, b + 8, blen - 8);
}

// UB-free AVX2 32-way parallel 1-byte fingerprint match (memcpy compiles to single vmovdqu).
inline uint32_t Avx2Match32(const uint8_t* fps, uint8_t target) noexcept {
    __m256i v_target = _mm256_set1_epi8(static_cast<char>(target));
    __m256i v_data;
    std::memcpy(&v_data, fps, 32);
    return static_cast<uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v_data, v_target)));
}

inline uint32_t FastRange32(uint32_t hash, uint32_t range) noexcept {
    return static_cast<uint32_t>((static_cast<uint64_t>(hash) * static_cast<uint64_t>(range)) >> 32);
}

inline uint64_t FastRange64(uint64_t hash, uint64_t range) noexcept {
    return static_cast<uint64_t>((static_cast<__uint128_t>(hash) * static_cast<__uint128_t>(range)) >> 64);
}

inline void EncodeFixed16(char* dst, uint16_t v) noexcept { std::memcpy(dst, &v, 2); }
inline void EncodeFixed32(char* dst, uint32_t v) noexcept { std::memcpy(dst, &v, 4); }
inline void EncodeFixed64(char* dst, uint64_t v) noexcept { std::memcpy(dst, &v, 8); }
inline uint16_t DecodeFixed16(const char* src) noexcept { uint16_t v; std::memcpy(&v, src, 2); return v; }
inline uint32_t DecodeFixed32(const char* src) noexcept { uint32_t v; std::memcpy(&v, src, 4); return v; }
inline uint64_t DecodeFixed64(const char* src) noexcept { uint64_t v; std::memcpy(&v, src, 8); return v; }

} // namespace aether
