#include "aether/manifest.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <random>
#include "aether/cpu_accel.h"
#include "aether/wal.h"

namespace aether {

namespace {

void AppendU32(std::string& out, uint32_t v) {
    size_t p = out.size();
    out.resize(p + 4);
    EncodeFixed32(out.data() + p, v);
}

void AppendU64(std::string& out, uint64_t v) {
    size_t p = out.size();
    out.resize(p + 8);
    EncodeFixed64(out.data() + p, v);
}

void AppendStr(std::string& out, const std::string& s) {
    AppendU32(out, static_cast<uint32_t>(s.size()));
    out.append(s);
}

bool ReadU32(std::string_view sv, size_t& pos, uint32_t* out) {
    if (pos + 4 > sv.size()) return false;
    *out = DecodeFixed32(sv.data() + pos);
    pos += 4;
    return true;
}

bool ReadU64(std::string_view sv, size_t& pos, uint64_t* out) {
    if (pos + 8 > sv.size()) return false;
    *out = DecodeFixed64(sv.data() + pos);
    pos += 8;
    return true;
}

bool ReadStr(std::string_view sv, size_t& pos, std::string* out) {
    uint32_t len = 0;
    if (!ReadU32(sv, pos, &len) || len > sv.size() - pos) return false;
    out->assign(sv.data() + pos, len);
    pos += len;
    return true;
}

} // namespace

ManifestManager::ManifestManager(std::string db_dir, std::shared_ptr<ObjectStore> store)
    : db_dir_(std::move(db_dir)), store_(std::move(store)) {
    std::random_device rd;
    writer_id_ = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    if (writer_id_ == 0) writer_id_ = 1;
}

std::string ManifestManager::S3ManifestKey(uint64_t epoch) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "manifest/%020llu.bin", static_cast<unsigned long long>(epoch));
    return buf;
}

std::string ManifestManager::Serialize(const ManifestState& state) {
    std::string out;
    out.reserve(4096);
    AppendU32(out, kManifestMagic);
    AppendU32(out, 2u); // format version 2 (includes writer_id)
    AppendU64(out, state.epoch);
    AppendU64(out, state.next_file_id);
    AppendU64(out, state.last_seq);
    AppendU64(out, state.active_wal_id);
    AppendU64(out, state.writer_id);

    AppendU32(out, static_cast<uint32_t>(state.files.size()));
    for (const auto& f : state.files) {
        AppendU64(out, f.file_id);
        AppendU32(out, f.level);
        AppendU64(out, f.file_size);
        AppendU64(out, f.num_entries);
        AppendU64(out, f.min_seq);
        AppendU64(out, f.max_seq);
        AppendU64(out, f.filter_offset);
        AppendU64(out, f.filter_size);
        AppendU64(out, f.index_offset);
        AppendU64(out, f.index_size);
        AppendStr(out, f.min_key);
        AppendStr(out, f.max_key);
        AppendStr(out, f.s3_key);
        out.push_back(f.in_s3 ? 1 : 0);
    }

    AppendU32(out, static_cast<uint32_t>(state.range_deletes.size()));
    for (const auto& rd : state.range_deletes) {
        AppendStr(out, rd.start_key);
        AppendStr(out, rd.end_key);
        AppendU64(out, rd.seq);
    }

    uint32_t crc = MaskCrc32c(Crc32c(out.data(), out.size()));
    AppendU32(out, crc);
    return out;
}

Status ManifestManager::Deserialize(std::string_view raw, ManifestState* out) {
    if (raw.size() < 52) return Status::Corruption("Manifest too short");
    uint32_t expected_crc = DecodeFixed32(raw.data() + raw.size() - 4);
    uint32_t actual_crc = MaskCrc32c(Crc32c(raw.data(), raw.size() - 4));
    if (expected_crc != actual_crc) return Status::Corruption("Manifest CRC32C mismatch");

    std::string_view body = raw.substr(0, raw.size() - 4);
    size_t pos = 0;
    uint32_t magic = 0, ver = 0;
    if (!ReadU32(body, pos, &magic) || magic != kManifestMagic) {
        return Status::Corruption("Manifest magic mismatch");
    }
    if (!ReadU32(body, pos, &ver) || (ver != 1u && ver != 2u)) {
        return Status::Corruption("Manifest version mismatch");
    }

    ManifestState st{};
    if (!ReadU64(body, pos, &st.epoch) ||
        !ReadU64(body, pos, &st.next_file_id) ||
        !ReadU64(body, pos, &st.last_seq) ||
        !ReadU64(body, pos, &st.active_wal_id)) {
        return Status::Corruption("Truncated manifest header");
    }
    if (ver >= 2u && !ReadU64(body, pos, &st.writer_id)) {
        return Status::Corruption("Truncated manifest writer_id");
    }

    uint32_t nfiles = 0;
    if (!ReadU32(body, pos, &nfiles)) return Status::Corruption("Truncated manifest file count");
    if (nfiles > (body.size() - pos) / 40) return Status::Corruption("Invalid manifest file count");
    st.files.reserve(nfiles);
    for (uint32_t i = 0; i < nfiles; ++i) {
        FileMeta f{};
        if (!ReadU64(body, pos, &f.file_id) ||
            !ReadU32(body, pos, &f.level) ||
            !ReadU64(body, pos, &f.file_size) ||
            !ReadU64(body, pos, &f.num_entries) ||
            !ReadU64(body, pos, &f.min_seq) ||
            !ReadU64(body, pos, &f.max_seq) ||
            !ReadU64(body, pos, &f.filter_offset) ||
            !ReadU64(body, pos, &f.filter_size) ||
            !ReadU64(body, pos, &f.index_offset) ||
            !ReadU64(body, pos, &f.index_size) ||
            !ReadStr(body, pos, &f.min_key) ||
            !ReadStr(body, pos, &f.max_key) ||
            !ReadStr(body, pos, &f.s3_key) ||
            pos + 1 > body.size()) {
            return Status::Corruption("Truncated manifest file entry");
        }
        f.in_s3 = (body[pos++] != 0);
        f.local_present = false;
        f.min_prefix8 = LoadPrefix8BE(f.min_key);
        f.max_prefix8 = LoadPrefix8BE(f.max_key);
        st.files.push_back(std::move(f));
    }

    uint32_t nrds = 0;
    if (!ReadU32(body, pos, &nrds)) return Status::Corruption("Truncated manifest range delete count");
    if (nrds > (body.size() - pos) / 16) return Status::Corruption("Invalid manifest range delete count");
    st.range_deletes.reserve(nrds);
    for (uint32_t i = 0; i < nrds; ++i) {
        GlobalRangeDeleteIndex::RangeRecord rd{};
        if (!ReadStr(body, pos, &rd.start_key) ||
            !ReadStr(body, pos, &rd.end_key) ||
            !ReadU64(body, pos, &rd.seq)) {
            return Status::Corruption("Truncated manifest range delete entry");
        }
        st.range_deletes.push_back(std::move(rd));
    }

    if (pos != body.size()) {
        return Status::Corruption("Trailing bytes in manifest payload");
    }

    *out = std::move(st);
    return Status::OK();
}

Status ManifestManager::WriteLocalAtomic(const std::string& payload, uint64_t epoch) {
    std::string tmp = db_dir_ + "/MANIFEST.tmp." + std::to_string(epoch);
    int fd = ::open(tmp.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0) return Status::IOError("Manifest open tmp failed");
    size_t off = 0;
    while (off < payload.size()) {
        ssize_t n = ::write(fd, payload.data() + off, payload.size() - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            ::unlink(tmp.c_str());
            return Status::IOError("Manifest write failed");
        }
        off += static_cast<size_t>(n);
    }
    if (::fdatasync(fd) != 0) {
        ::close(fd);
        ::unlink(tmp.c_str());
        return Status::IOError("Manifest fdatasync failed");
    }
    if (::close(fd) != 0) {
        ::unlink(tmp.c_str());
        return Status::IOError("Manifest close failed");
    }
    if (::rename(tmp.c_str(), LocalManifestPath().c_str()) != 0) {
        ::unlink(tmp.c_str());
        return Status::IOError("Manifest rename failed");
    }
    return FsyncDirectory(db_dir_);
}

Status ManifestManager::LoadLatest(ManifestState* state_out) {
    std::lock_guard<std::mutex> lk(mu_);
    bool has_local = false;
    ManifestState local_st{};

    int fd = ::open(LocalManifestPath().c_str(), O_RDONLY);
    if (fd >= 0) {
        struct stat st{};
        if (::fstat(fd, &st) == 0 && st.st_size > 0) {
            std::string raw(static_cast<size_t>(st.st_size), '\0');
            size_t off = 0;
            while (off < raw.size()) {
                ssize_t n = ::read(fd, raw.data() + off, raw.size() - off);
                if (n < 0) {
                    if (errno == EINTR) continue;
                    break;
                }
                if (n == 0) break;
                off += static_cast<size_t>(n);
            }
            raw.resize(off);
            Status ds = Deserialize(raw, &local_st);
            if (!ds.ok()) {
                ::close(fd);
                return ds;
            }
            has_local = true;
        }
        ::close(fd);
    }

    bool has_s3 = false;
    ManifestState s3_st{};
    if (store_) {
        std::vector<std::string> keys;
        Status ls = store_->ListPrefix("manifest/", &keys);
        if (!ls.ok()) return ls; // Fail closed on S3 error instead of silently falling back!

        if (!keys.empty()) {
            std::sort(keys.begin(), keys.end());
            for (auto it = keys.rbegin(); it != keys.rend(); ++it) {
                std::string raw;
                Status gs = store_->GetObject(*it, &raw);
                if (gs.is_not_found()) continue;
                if (!gs.ok()) return gs;
                if (Deserialize(raw, &s3_st).ok()) {
                    has_s3 = true;
                    break;
                }
            }
        }
    }

    if (has_s3 && (!has_local || s3_st.epoch > local_st.epoch)) {
        // Persist recovered S3 manifest locally for fast restarts
        WriteLocalAtomic(Serialize(s3_st), s3_st.epoch);
        *state_out = std::move(s3_st);
        return Status::OK();
    }
    if (has_local) {
        *state_out = std::move(local_st);
        return Status::OK();
    }
    *state_out = ManifestState{};
    return Status::NotFound("No existing manifest");
}

Status ManifestManager::Commit(ManifestState* state, bool* s3_committed_out) {
    if (s3_committed_out) *s3_committed_out = false;
    std::lock_guard<std::mutex> lk(mu_);
    state->epoch += 1;
    state->writer_id = writer_id_;
    std::string payload = Serialize(*state);

    if (store_) {
        std::string key = S3ManifestKey(state->epoch);
        Status s = store_->PutObject(key, payload, /*if_none_match=*/true);
        if (s.is_already_exists()) {
            // Check if THIS writer committed it on an earlier dropped attempt (idempotent retry!)
            std::string existing;
            if (store_->GetObject(key, &existing).ok() && existing == payload) {
                s = Status::OK();
            } else {
                state->epoch -= 1;
                return Status::Fenced("S3 manifest epoch already committed by another writer");
            }
        }
        if (!s.ok()) {
            state->epoch -= 1;
            return s;
        }
        if (s3_committed_out) *s3_committed_out = true;
    }

    Status ls = WriteLocalAtomic(payload, state->epoch);
    if (!ls.ok()) {
        // S3 already committed this epoch; keep state->epoch incremented so caller doesn't self-fence!
        return ls;
    }
    return Status::OK();
}

} // namespace aether
