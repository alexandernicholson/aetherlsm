#include "aether/bloom_ribbon.h"
#include <algorithm>
#include <cstring>

namespace aether {

// ---------------- BlockedBloomFilter ----------------

void BlockedBloomFilter::Build(const std::vector<uint64_t>& key_hashes, uint32_t bits_per_key) {
    if (key_hashes.empty()) {
        num_blocks_ = 0;
        data_.Reset();
        return;
    }
    if (bits_per_key < 4) bits_per_key = 4;
    uint64_t total_bits = static_cast<uint64_t>(key_hashes.size()) * bits_per_key;
    uint64_t blocks = (total_bits + 255) / 256;
    if (blocks == 0) blocks = 1;
    if (blocks > 0x07FFFFFFULL) blocks = 0x07FFFFFFULL;

    num_blocks_ = static_cast<uint32_t>(blocks);
    data_.AssignZero(static_cast<size_t>(num_blocks_) * 32);

    for (uint64_t h : key_hashes) {
        uint32_t block_idx = FastRange32(static_cast<uint32_t>(h), num_blocks_);
        uint32_t h2 = static_cast<uint32_t>(h >> 32);
        __m256i mask = MakeMask(h2);
        auto* blk = reinterpret_cast<__m256i*>(data_.data() + static_cast<size_t>(block_idx) * 32);
        __m256i cur = _mm256_load_si256(blk);
        _mm256_store_si256(blk, _mm256_or_si256(cur, mask));
    }
}

std::string BlockedBloomFilter::Serialize() const {
    std::string out;
    out.resize(4 + data_.size());
    EncodeFixed32(out.data(), num_blocks_);
    if (!data_.empty()) {
        std::memcpy(out.data() + 4, data_.data(), data_.size());
    }
    return out;
}

bool BlockedBloomFilter::Deserialize(std::string_view raw) {
    if (raw.size() < 4) return false;
    uint32_t nb = DecodeFixed32(raw.data());
    if (nb > 0x07FFFFFFu || raw.size() != 4 + static_cast<size_t>(nb) * 32) return false;
    num_blocks_ = nb;
    data_.AssignZero(static_cast<size_t>(nb) * 32);
    if (!data_.empty()) {
        std::memcpy(data_.data(), raw.data() + 4, data_.size());
    }
    return true;
}

// ---------------- RibbonFilter (Transposed Bit-Planes) ----------------

void RibbonFilter::PackPlanesFromSolution(const std::vector<uint8_t>& solution) {
    if (num_slots_ == 0) {
        plane_words_ = 0;
        planes_.Reset();
        return;
    }
    // +1 extra zero block at the end so blk1 is ALWAYS in bounds!
    plane_words_ = ((num_slots_ + 63u) >> 6) + 1u;
    size_t total_bytes = static_cast<size_t>(fp_bits_) * plane_words_ * sizeof(uint64_t);
    planes_.AssignZero(total_bytes);
    uint64_t* pdata = PlanesData();
    for (uint32_t i = 0; i < num_slots_; ++i) {
        uint8_t v = solution[i];
        uint32_t w = i >> 6;
        uint64_t bit = uint64_t{1} << (i & 63u);
        size_t base = static_cast<size_t>(w) * fp_bits_;
        for (uint8_t b = 0; b < fp_bits_; ++b) {
            if ((v >> b) & 1u) {
                pdata[base + b] |= bit;
            }
        }
    }
}

bool RibbonFilter::Build(const std::vector<uint64_t>& key_hashes, uint8_t fp_bits) {
    if (key_hashes.empty()) {
        num_slots_ = 0;
        num_starts_ = 0;
        plane_words_ = 0;
        planes_.Reset();
        return true;
    }
    if (fp_bits == 0 || fp_bits > 8) fp_bits = 8;
    fp_bits_ = fp_bits;
    fp_mask_ = (fp_bits == 8) ? 0xFFu : static_cast<uint8_t>((1u << fp_bits) - 1u);

    const size_t n = key_hashes.size();
    uint64_t slots = static_cast<uint64_t>(n * 1.12) + kRibbonWidth + 16;
    if (slots < kRibbonWidth + 1) slots = kRibbonWidth + 1;
    if (slots > 0x3FFFFFFFULL) return false;

    num_slots_ = static_cast<uint32_t>(slots);
    num_starts_ = num_slots_ - kRibbonWidth + 1;

    std::vector<uint64_t> coeffs(num_slots_, 0);
    std::vector<uint8_t> rhs(num_slots_, 0);

    for (uint32_t attempt = 0; attempt < 8; ++attempt) {
        seed_ = attempt * 0x9e3779b9u + 0x1234567u;
        std::fill(coeffs.begin(), coeffs.end(), 0);
        std::fill(rhs.begin(), rhs.end(), 0);
        bool ok = true;

        for (uint64_t h : key_hashes) {
            uint64_t m = MixSeed(h, seed_);
            uint32_t i = FastRange32(static_cast<uint32_t>(m), num_starts_);
            uint64_t c = MakeCoeff(m);
            uint8_t r = MakeResult(m) & fp_mask_;

            while (true) {
                if (coeffs[i] == 0) {
                    coeffs[i] = c;
                    rhs[i] = r;
                    break;
                }
                c ^= coeffs[i];
                r ^= rhs[i];
                if (c == 0) {
                    if (r != 0) ok = false;
                    break;
                }
                uint32_t shift = static_cast<uint32_t>(__builtin_ctzll(c));
                c >>= shift;
                i += shift;
                if (i >= num_slots_) {
                    ok = false;
                    break;
                }
            }
            if (!ok) break;
        }

        if (!ok) continue;

        std::vector<uint8_t> solution(num_slots_, 0);
        uint64_t state[8] = {0, 0, 0, 0, 0, 0, 0, 0};

        for (int64_t i = static_cast<int64_t>(num_slots_) - 1; i >= 0; --i) {
            uint64_t c = coeffs[static_cast<size_t>(i)];
            uint8_t r = rhs[static_cast<size_t>(i)];
            uint8_t sol_i = 0;

            if (c != 0) {
                uint64_t c_hi = c >> 1;
                for (uint8_t b = 0; b < fp_bits_; ++b) {
                    uint8_t parity = static_cast<uint8_t>(__builtin_popcountll(state[b] & c_hi) & 1);
                    uint8_t bit = ((r >> b) & 1u) ^ parity;
                    sol_i |= static_cast<uint8_t>(bit << b);
                }
            }
            solution[static_cast<size_t>(i)] = sol_i;
            for (uint8_t b = 0; b < fp_bits_; ++b) {
                state[b] = (state[b] << 1) | ((sol_i >> b) & 1u);
            }
        }
        PackPlanesFromSolution(solution);
        return true;
    }

    num_slots_ = 0;
    num_starts_ = 0;
    plane_words_ = 0;
    planes_.Reset();
    return false;
}

std::string RibbonFilter::Serialize() const {
    size_t raw_bytes = planes_.size();
    std::string out;
    out.resize(17 + raw_bytes);
    EncodeFixed32(out.data() + 0, num_slots_);
    EncodeFixed32(out.data() + 4, num_starts_);
    EncodeFixed32(out.data() + 8, seed_);
    EncodeFixed32(out.data() + 12, plane_words_);
    out[16] = static_cast<char>(fp_bits_);
    if (raw_bytes > 0) {
        std::memcpy(out.data() + 17, planes_.data(), raw_bytes);
    }
    return out;
}

bool RibbonFilter::Deserialize(std::string_view raw) {
    if (raw.size() < 17) return false;
    uint32_t ns = DecodeFixed32(raw.data() + 0);
    uint32_t nst = DecodeFixed32(raw.data() + 4);
    uint32_t sd = DecodeFixed32(raw.data() + 8);
    uint32_t pw = DecodeFixed32(raw.data() + 12);
    uint8_t fb = static_cast<uint8_t>(raw[16]);
    if (fb == 0 || fb > 8) return false;
    size_t expected_bytes = 0;
    if (ns == 0) {
        if (nst != 0 || pw != 0 || raw.size() != 17) return false;
    } else {
        uint32_t expected_pw = ((ns + 63u) >> 6) + 1u;
        if (ns < kRibbonWidth || nst != ns - kRibbonWidth + 1 || pw != expected_pw) return false;
        expected_bytes = static_cast<size_t>(fb) * pw * sizeof(uint64_t);
        if (raw.size() != 17 + expected_bytes) return false;
    }

    num_slots_ = ns;
    num_starts_ = nst;
    seed_ = sd;
    plane_words_ = pw;
    fp_bits_ = fb;
    fp_mask_ = (fb == 8) ? 0xFFu : static_cast<uint8_t>((1u << fb) - 1u);
    if (expected_bytes > 0) {
        planes_.AssignZero(expected_bytes);
        std::memcpy(planes_.data(), raw.data() + 17, expected_bytes);
    } else {
        planes_.Reset();
    }
    return true;
}

// ---------------- SSTFilter ----------------

void SSTFilter::BuildBloom(const std::vector<uint64_t>& key_hashes, uint32_t bits_per_key) {
    if (key_hashes.empty()) {
        kind_ = Kind::kNone;
        return;
    }
    kind_ = Kind::kBlockedBloom;
    bloom_.Build(key_hashes, bits_per_key);
}

void SSTFilter::BuildRibbonOrBloom(const std::vector<uint64_t>& key_hashes, uint8_t fp_bits, uint32_t fallback_bpk) {
    if (key_hashes.empty()) {
        kind_ = Kind::kNone;
        return;
    }
    if (key_hashes.size() >= 64 && ribbon_.Build(key_hashes, fp_bits)) {
        kind_ = Kind::kRibbon;
        return;
    }
    kind_ = Kind::kBlockedBloom;
    bloom_.Build(key_hashes, fallback_bpk);
}

std::string SSTFilter::Serialize() const {
    std::string payload;
    if (kind_ == Kind::kBlockedBloom) payload = bloom_.Serialize();
    else if (kind_ == Kind::kRibbon) payload = ribbon_.Serialize();
    std::string out;
    out.resize(1 + payload.size());
    out[0] = static_cast<char>(kind_);
    if (!payload.empty()) std::memcpy(out.data() + 1, payload.data(), payload.size());
    return out;
}

bool SSTFilter::Deserialize(std::string_view raw) {
    if (raw.empty()) return false;
    Kind parsed_kind = static_cast<Kind>(static_cast<uint8_t>(raw[0]));
    std::string_view sub = raw.substr(1);
    if (parsed_kind == Kind::kNone) {
        if (!sub.empty()) return false;
        kind_ = Kind::kNone;
        return true;
    }
    if (parsed_kind == Kind::kBlockedBloom) {
        BlockedBloomFilter tmp;
        if (!tmp.Deserialize(sub)) return false;
        bloom_ = std::move(tmp);
        kind_ = Kind::kBlockedBloom;
        return true;
    }
    if (parsed_kind == Kind::kRibbon) {
        RibbonFilter tmp;
        if (!tmp.Deserialize(sub)) return false;
        ribbon_ = std::move(tmp);
        kind_ = Kind::kRibbon;
        return true;
    }
    return false;
}

} // namespace aether
