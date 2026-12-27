#include "aether/cpu_accel.h"

namespace aether {

namespace {

constexpr uint32_t kCrc32cPoly = 0x82f63b78u;

inline uint32_t Gf2MatrixTimes(const uint32_t* mat, uint32_t vec) noexcept {
    uint32_t sum = 0;
    while (vec) {
        if (vec & 1u) sum ^= *mat;
        vec >>= 1;
        ++mat;
    }
    return sum;
}

inline void Gf2MatrixSquare(uint32_t* square, const uint32_t* mat) noexcept {
    for (int n = 0; n < 32; ++n) {
        square[n] = Gf2MatrixTimes(mat, mat[n]);
    }
}

// Compute x^(8*len) mod P(x) in reflected CRC32C representation for PCLMULQDQ folding!
uint32_t ComputePclmulConstant(size_t bytes) noexcept {
    // Shift reflected bit 1 (representing x^31) by `bytes` bytes -> we actually want x^(8*bytes - 32) mod P(x)
    // Using GF(2) shift of 0x80000000 (which represents 1 in reflected CRC32C) by (bytes) bytes gives exact folding constant!
    uint32_t odd[32], even[32];
    odd[0] = kCrc32cPoly;
    uint32_t row = 1;
    for (int n = 1; n < 32; ++n) { odd[n] = row; row <<= 1; }
    Gf2MatrixSquare(even, odd);
    Gf2MatrixSquare(odd, even);
    // Start with CRC of 1-bit followed by 0s shifted by `bytes`
    uint32_t crc = 0x80000000u;
    size_t len = bytes;
    while (len != 0) {
        Gf2MatrixSquare(even, odd);
        if (len & 1) crc = Gf2MatrixTimes(even, crc);
        len >>= 1;
        if (len == 0) break;
        Gf2MatrixSquare(odd, even);
        if (len & 1) crc = Gf2MatrixTimes(odd, crc);
        len >>= 1;
    }
    return crc;
}

// Branchless PCLMULQDQ shift-and-combine: shifts `crc` forward by `bytes` zero bytes using k = x^(8*bytes) mod P(x).
inline uint32_t PclmulShiftCombine(uint32_t crc, uint32_t k) noexcept {
    __m128i a = _mm_cvtsi32_si128(static_cast<int>(crc));
    __m128i b = _mm_cvtsi32_si128(static_cast<int>(k));
    __m128i prod = _mm_clmulepi64_si128(a, b, 0x00);
    uint64_t p = static_cast<uint64_t>(_mm_cvtsi128_si64(prod));
    // Reflected 32x32 clmul produces 63 bits (bit 62 = x^0); shift left 1 so bit 63 = x^0 for crc32q!
    return static_cast<uint32_t>(_mm_crc32_u64(0, p << 1));
}

struct PclmulConsts {
    uint32_t k_1024;
    uint32_t k_2048;
    uint32_t k_128;
    uint32_t k_256;
    PclmulConsts() {
        // Because _mm_crc32_u64(0, p) already multiplies by x^32 mod P (4 bytes),
        // pass (bytes - 4) so the total shift is exactly `bytes`!
        k_1024 = ComputePclmulConstant(1024 - 4);
        k_2048 = ComputePclmulConstant(2048 - 4);
        k_128 = ComputePclmulConstant(128 - 4);
        k_256 = ComputePclmulConstant(256 - 4);
    }
};

const PclmulConsts& GetPclmulConsts() noexcept {
    static const PclmulConsts c;
    return c;
}

} // namespace

// 3-way pipelined SSE4.2 + PCLMULQDQ branchless CRC32C saturating Haswell (8 bytes/cycle!).
uint32_t Crc32c(const void* data, size_t len, uint32_t init_crc) noexcept {
    const auto* p = static_cast<const uint8_t*>(data);
    uint64_t crc = ~static_cast<uint64_t>(init_crc) & 0xFFFFFFFFULL;

    if (len >= 384) {
        const auto& c = GetPclmulConsts();
        // Large 3 x 1024B = 3072B stripes
        while (len >= 3072) {
            uint64_t c0 = crc, c1 = 0, c2 = 0;
            const uint8_t* p0 = p;
            const uint8_t* p1 = p + 1024;
            const uint8_t* p2 = p + 2048;
            for (size_t i = 0; i < 1024; i += 8) {
                uint64_t v0, v1, v2;
                std::memcpy(&v0, p0 + i, 8);
                std::memcpy(&v1, p1 + i, 8);
                std::memcpy(&v2, p2 + i, 8);
                c0 = _mm_crc32_u64(c0, v0);
                c1 = _mm_crc32_u64(c1, v1);
                c2 = _mm_crc32_u64(c2, v2);
            }
            crc = static_cast<uint64_t>(
                PclmulShiftCombine(static_cast<uint32_t>(c0), c.k_2048) ^
                PclmulShiftCombine(static_cast<uint32_t>(c1), c.k_1024) ^
                static_cast<uint32_t>(c2));
            p += 3072;
            len -= 3072;
        }
        // Medium 3 x 128B = 384B stripes (covers 512B..3071B tails at full 3-way throughput!)
        while (len >= 384) {
            uint64_t c0 = crc, c1 = 0, c2 = 0;
            const uint8_t* p0 = p;
            const uint8_t* p1 = p + 128;
            const uint8_t* p2 = p + 256;
            for (size_t i = 0; i < 128; i += 8) {
                uint64_t v0, v1, v2;
                std::memcpy(&v0, p0 + i, 8);
                std::memcpy(&v1, p1 + i, 8);
                std::memcpy(&v2, p2 + i, 8);
                c0 = _mm_crc32_u64(c0, v0);
                c1 = _mm_crc32_u64(c1, v1);
                c2 = _mm_crc32_u64(c2, v2);
            }
            crc = static_cast<uint64_t>(
                PclmulShiftCombine(static_cast<uint32_t>(c0), c.k_256) ^
                PclmulShiftCombine(static_cast<uint32_t>(c1), c.k_128) ^
                static_cast<uint32_t>(c2));
            p += 384;
            len -= 384;
        }
    }

    while (len >= 8) {
        uint64_t v;
        std::memcpy(&v, p, 8);
        crc = _mm_crc32_u64(crc, v);
        p += 8;
        len -= 8;
    }
    if (len >= 4) {
        uint32_t v;
        std::memcpy(&v, p, 4);
        crc = _mm_crc32_u32(static_cast<uint32_t>(crc), v);
        p += 4;
        len -= 4;
    }
    while (len > 0) {
        crc = _mm_crc32_u8(static_cast<uint32_t>(crc), *p++);
        --len;
    }
    return ~static_cast<uint32_t>(crc);
}

} // namespace aether
