#include "aether/object_store.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <thread>

namespace aether {

// ---------------- ObjectStore::PutFile ----------------

Status ObjectStore::PutFile(const std::string& key, const std::string& local_path) {
    int fd = ::open(local_path.c_str(), O_RDONLY);
    if (fd < 0) return Status::IOError("PutFile open failed: " + local_path);
    struct stat st{};
    if (::fstat(fd, &st) != 0) {
        ::close(fd);
        return Status::IOError("PutFile fstat failed");
    }
    const size_t expected_size = static_cast<size_t>(st.st_size);
    std::string data(expected_size, '\0');
    size_t off = 0;
    while (off < expected_size) {
        ssize_t n = ::read(fd, data.data() + off, expected_size - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            return Status::IOError("PutFile read failed");
        }
        if (n == 0) break;
        off += static_cast<size_t>(n);
    }
    ::close(fd);
    if (off != expected_size) {
        return Status::IOError("PutFile short read on " + local_path);
    }
    return PutObject(key, data, false);
}

// ---------------- SigV4 ----------------

std::string SigV4::HexEncode(std::string_view raw) {
    static const char kHex[] = "0123456789abcdef";
    std::string out(raw.size() * 2, '\0');
    for (size_t i = 0; i < raw.size(); ++i) {
        uint8_t b = static_cast<uint8_t>(raw[i]);
        out[i * 2] = kHex[b >> 4];
        out[i * 2 + 1] = kHex[b & 0x0Fu];
    }
    return out;
}

std::string SigV4::Sha256Hex(std::string_view data) {
    if (data.empty()) return kEmptyPayloadSha256;
    unsigned char digest[SHA256_DIGEST_LENGTH];
    static const unsigned char kEmpty = 0;
    const unsigned char* ptr = data.data() ? reinterpret_cast<const unsigned char*>(data.data()) : &kEmpty;
    SHA256(ptr, data.size(), digest);
    return HexEncode(std::string_view(reinterpret_cast<const char*>(digest), SHA256_DIGEST_LENGTH));
}

std::string SigV4::HmacSha256Raw(std::string_view key, std::string_view data) {
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int out_len = 0;
    static const unsigned char kEmpty = 0;
    const unsigned char* dptr = data.data() ? reinterpret_cast<const unsigned char*>(data.data()) : &kEmpty;
    const char* kptr = key.data() ? key.data() : "";
    HMAC(EVP_sha256(), kptr, static_cast<int>(key.size()), dptr, data.size(), out, &out_len);
    return std::string(reinterpret_cast<const char*>(out), out_len);
}

std::string SigV4::UriEncode(std::string_view input, bool encode_slash) {
    static const char kHex[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(input.size() + 16);
    for (unsigned char c : input) {
        bool unreserved = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                          (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '~' || c == '.';
        if (unreserved || (!encode_slash && c == '/')) {
            out.push_back(static_cast<char>(c));
        } else {
            out.push_back('%');
            out.push_back(kHex[c >> 4]);
            out.push_back(kHex[c & 0x0Fu]);
        }
    }
    return out;
}

std::string SigV4::DeriveSigningKey(const std::string& date_stamp,
                                    const std::string& region,
                                    const std::string& secret_key) {
    std::string k_date = HmacSha256Raw("AWS4" + secret_key, date_stamp);
    std::string k_region = HmacSha256Raw(k_date, region);
    std::string k_service = HmacSha256Raw(k_region, "s3");
    return HmacSha256Raw(k_service, "aws4_request");
}

std::string SigV4::SignAuthorizationWithKey(const std::string& method,
                                            const std::string& canonical_uri,
                                            const std::string& canonical_query,
                                            const std::string& host,
                                            const std::string& amz_date,
                                            const std::string& payload_sha256,
                                            const std::string& region,
                                            const std::string& access_key,
                                            const std::string& k_signing) {
    std::string date_stamp = amz_date.substr(0, 8);
    std::string canonical_headers =
        "host:" + host + "\n" +
        "x-amz-content-sha256:" + payload_sha256 + "\n" +
        "x-amz-date:" + amz_date + "\n";
    static const char* kSignedHeaders = "host;x-amz-content-sha256;x-amz-date";

    std::string canonical_request;
    canonical_request.reserve(canonical_uri.size() + canonical_query.size() + 256);
    canonical_request += method; canonical_request.push_back('\n');
    canonical_request += canonical_uri; canonical_request.push_back('\n');
    canonical_request += canonical_query; canonical_request.push_back('\n');
    canonical_request += canonical_headers; canonical_request.push_back('\n');
    canonical_request += kSignedHeaders; canonical_request.push_back('\n');
    canonical_request += payload_sha256;

    std::string scope = date_stamp + "/" + region + "/s3/aws4_request";
    std::string string_to_sign =
        "AWS4-HMAC-SHA256\n" + amz_date + "\n" + scope + "\n" + Sha256Hex(canonical_request);

    std::string signature = HexEncode(HmacSha256Raw(k_signing, string_to_sign));
    return "AWS4-HMAC-SHA256 Credential=" + access_key + "/" + scope +
           ", SignedHeaders=" + kSignedHeaders +
           ", Signature=" + signature;
}

std::string SigV4::SignAuthorization(const std::string& method,
                                     const std::string& canonical_uri,
                                     const std::string& canonical_query,
                                     const std::string& host,
                                     const std::string& amz_date,
                                     const std::string& payload_sha256,
                                     const std::string& region,
                                     const std::string& access_key,
                                     const std::string& secret_key) {
    std::string k_signing = DeriveSigningKey(amz_date.substr(0, 8), region, secret_key);
    return SignAuthorizationWithKey(method, canonical_uri, canonical_query, host,
                                    amz_date, payload_sha256, region, access_key, k_signing);
}

// ---------------- S3HttpObjectStore ----------------

namespace {

std::string CurrentAmzDate() {
    std::time_t t = std::time(nullptr);
    std::tm gmt{};
    gmtime_r(&t, &gmt);
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%04d%02d%02dT%02d%02d%02dZ",
                  gmt.tm_year + 1900, gmt.tm_mon + 1, gmt.tm_mday,
                  gmt.tm_hour, gmt.tm_min, gmt.tm_sec);
    return buf;
}

std::string_view TrimOws(std::string_view sv) {
    while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t' || sv.front() == '\r')) sv.remove_prefix(1);
    while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t' || sv.back() == '\r')) sv.remove_suffix(1);
    return sv;
}

bool ICaseEquals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) !=
            std::tolower(static_cast<unsigned char>(b[i]))) return false;
    }
    return true;
}

bool ContainsTokenICase(std::string_view hdr, std::string_view tok) {
    size_t pos = 0;
    while (pos < hdr.size()) {
        size_t comma = hdr.find(',', pos);
        std::string_view part = (comma == std::string_view::npos) ? hdr.substr(pos) : hdr.substr(pos, comma - pos);
        if (ICaseEquals(TrimOws(part), tok)) return true;
        if (comma == std::string_view::npos) break;
        pos = comma + 1;
    }
    return false;
}

bool SendAll(int fd, const char* data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool RecvExact(int fd, char* dst, size_t len, std::string& leftover) {
    size_t got = 0;
    if (!leftover.empty()) {
        size_t take = std::min(len, leftover.size());
        std::memcpy(dst, leftover.data(), take);
        leftover.erase(0, take);
        got = take;
    }
    while (got < len) {
        ssize_t n = ::recv(fd, dst + got, len - got, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
        got += static_cast<size_t>(n);
    }
    return true;
}

bool RecvLineCrlf(int fd, std::string& leftover, std::string* line_out) {
    char buf[4096];
    while (true) {
        size_t pos = leftover.find("\r\n");
        if (pos != std::string::npos) {
            line_out->assign(leftover.data(), pos);
            leftover.erase(0, pos + 2);
            return true;
        }
        if (leftover.size() > 65536) return false;
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
        leftover.append(buf, static_cast<size_t>(n));
    }
}

constexpr size_t kMaxResponseBodyBytes = 512ULL * 1024 * 1024;

bool RecvChunkedBody(int fd, std::string& leftover, std::string* body_out) {
    body_out->clear();
    std::string line;
    while (true) {
        if (!RecvLineCrlf(fd, leftover, &line)) return false;
        auto semi = line.find(';');
        if (semi != std::string::npos) line.resize(semi);
        std::string_view sv = TrimOws(line);
        if (sv.empty()) return false;
        size_t chunk_sz = 0;
        auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), chunk_sz, 16);
        if (ec != std::errc() || ptr != sv.data() + sv.size()) return false;
        if (chunk_sz == 0) {
            while (true) {
                if (!RecvLineCrlf(fd, leftover, &line)) return false;
                if (line.empty()) return true;
            }
        }
        size_t old_sz = body_out->size();
        if (chunk_sz > kMaxResponseBodyBytes - old_sz) return false; // Overflow & OOM cap (Neon H3)
        body_out->resize(old_sz + chunk_sz);
        if (!RecvExact(fd, body_out->data() + old_sz, chunk_sz, leftover)) return false;
        char crlf[2];
        if (!RecvExact(fd, crlf, 2, leftover) || crlf[0] != '\r' || crlf[1] != '\n') return false;
    }
}

std::string XmlUnescape(std::string_view s) {
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i] == '&') {
            if (s.substr(i, 5) == "&amp;") { out.push_back('&'); i += 4; continue; }
            if (s.substr(i, 4) == "&lt;") { out.push_back('<'); i += 3; continue; }
            if (s.substr(i, 4) == "&gt;") { out.push_back('>'); i += 3; continue; }
            if (s.substr(i, 6) == "&quot;") { out.push_back('"'); i += 5; continue; }
            if (s.substr(i, 6) == "&apos;") { out.push_back('\''); i += 5; continue; }
        }
        out.push_back(s[i]);
    }
    return out;
}

} // namespace

S3HttpObjectStore::S3HttpObjectStore(const S3Config& cfg) : cfg_(cfg) {
    std::string ep = cfg.endpoint;
    if (ep.rfind("https://", 0) == 0) {
        unsupported_tls_ = true;
        return;
    }
    if (ep.rfind("http://", 0) == 0) ep = ep.substr(7);
    auto slash = ep.find('/');
    if (slash != std::string::npos) ep = ep.substr(0, slash);

    auto parse_port = [](std::string_view psv) -> uint16_t {
        uint32_t p = 0;
        auto [ptr, ec] = std::from_chars(psv.data(), psv.data() + psv.size(), p);
        if (ec == std::errc() && ptr == psv.data() + psv.size() && p >= 1 && p <= 65535) {
            return static_cast<uint16_t>(p);
        }
        return 80;
    };

    if (!ep.empty() && ep.front() == '[') {
        auto rb = ep.find(']');
        if (rb != std::string::npos) {
            host_ = ep.substr(1, rb - 1);
            port_ = (rb + 1 < ep.size() && ep[rb + 1] == ':')
                        ? parse_port(std::string_view(ep).substr(rb + 2))
                        : 80;
            host_header_ = (port_ == 80) ? ("[" + host_ + "]") : ("[" + host_ + "]:" + std::to_string(port_));
            return;
        }
    }

    auto colon = ep.find(':');
    if (colon != std::string::npos) {
        host_ = ep.substr(0, colon);
        port_ = parse_port(std::string_view(ep).substr(colon + 1));
    } else {
        host_ = ep;
        port_ = 80;
    }
    host_header_ = (port_ == 80) ? host_ : (host_ + ":" + std::to_string(port_));
}

S3HttpObjectStore::~S3HttpObjectStore() {
    std::lock_guard<std::mutex> lk(pool_mu_);
    for (int fd : idle_sockets_) ::close(fd);
    idle_sockets_.clear();
}

std::string S3HttpObjectStore::GetCachedSigningKey(const std::string& date_stamp) {
    std::lock_guard<std::mutex> lk(sign_mu_);
    if (cached_date_stamp_ != date_stamp) {
        cached_date_stamp_ = date_stamp;
        cached_k_signing_ = SigV4::DeriveSigningKey(date_stamp, cfg_.region, cfg_.secret_key);
    }
    return cached_k_signing_;
}

int S3HttpObjectStore::ConnectNewSocket() {
    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo* res = nullptr;
    std::string port_s = std::to_string(port_);
    if (::getaddrinfo(host_.c_str(), port_s.c_str(), &hints, &res) != 0 || !res) {
        return -1;
    }
    int fd = -1;
    for (auto* rp = res; rp != nullptr; rp = rp->ai_next) {
        fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;
        int one = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        struct timeval tv{10, 0};
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (::connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) break;
        ::close(fd);
        fd = -1;
    }
    ::freeaddrinfo(res);
    return fd;
}

int S3HttpObjectStore::BorrowSocket(bool* from_pool) {
    {
        std::lock_guard<std::mutex> lk(pool_mu_);
        if (!idle_sockets_.empty()) {
            int fd = idle_sockets_.back();
            idle_sockets_.pop_back();
            *from_pool = true;
            return fd;
        }
    }
    *from_pool = false;
    return ConnectNewSocket();
}

void S3HttpObjectStore::ReturnSocket(int fd) {
    if (fd < 0) return;
    std::lock_guard<std::mutex> lk(pool_mu_);
    if (idle_sockets_.size() < 16) {
        idle_sockets_.push_back(fd);
    } else {
        ::close(fd);
    }
}

std::string S3HttpObjectStore::FullObjectUri(const std::string& key) const {
    std::string raw = "/" + cfg_.bucket + "/";
    if (!cfg_.prefix.empty()) {
        raw += cfg_.prefix;
        if (raw.back() != '/') raw.push_back('/');
    }
    if (!key.empty() && key.front() == '/') raw.append(key.substr(1));
    else raw.append(key);
    return SigV4::UriEncode(raw, /*encode_slash=*/false);
}

Status S3HttpObjectStore::ExecuteRequest(const std::string& method,
                                         const std::string& uri,
                                         const std::string& query,
                                         std::string_view body,
                                         const std::vector<std::pair<std::string, std::string>>& extra_headers,
                                         HttpResponse* resp) {
    if (unsupported_tls_) {
        return Status::InvalidArgument("HTTPS S3 endpoints require TLS support; use http:// endpoint or custom ObjectStore");
    }
    std::string payload_hash = SigV4::Sha256Hex(body);
    bool force_fresh_socket = false;

    for (int attempt = 0; attempt < 4; ++attempt) {
        bool from_pool = false;
        int fd = force_fresh_socket ? ConnectNewSocket() : BorrowSocket(&from_pool);
        force_fresh_socket = false;
        if (fd < 0) {
            if (attempt == 3) return Status::NetworkError("Failed to connect to S3 endpoint " + host_header_);
            std::this_thread::sleep_for(std::chrono::milliseconds(10 << attempt));
            continue;
        }

        std::string amz_date = CurrentAmzDate();
        std::string k_signing = GetCachedSigningKey(amz_date.substr(0, 8));
        std::string auth = SigV4::SignAuthorizationWithKey(
            method, uri, query, host_header_, amz_date, payload_hash,
            cfg_.region, cfg_.access_key, k_signing);

        std::string target = query.empty() ? uri : (uri + "?" + query);
        std::string req;
        req.reserve(512 + extra_headers.size() * 64);
        req += method + " " + target + " HTTP/1.1\r\n";
        req += "Host: " + host_header_ + "\r\n";
        req += "Connection: keep-alive\r\n";
        if (method == "PUT" || !body.empty()) {
            req += "Content-Length: " + std::to_string(body.size()) + "\r\n";
        }
        req += "x-amz-date: " + amz_date + "\r\n";
        req += "x-amz-content-sha256: " + payload_hash + "\r\n";
        req += "Authorization: " + auth + "\r\n";
        for (const auto& [k, v] : extra_headers) {
            req += k + ": " + v + "\r\n";
        }
        req += "\r\n";

        bool ok = SendAll(fd, req.data(), req.size());
        if (ok && !body.empty()) ok = SendAll(fd, body.data(), body.size());
        if (!ok) {
            ::close(fd);
            force_fresh_socket = from_pool;
            continue;
        }

        std::string leftover;
        int status_code = 0;
        bool has_content_len = false;
        uint64_t content_len = 0;
        bool is_chunked = false;
        bool close_conn = false;

        // Loop to skip any 1xx interim responses (e.g. 100 Continue)
        while (true) {
            std::string raw = std::move(leftover);
            leftover.clear();
            char buf[4096];
            size_t hdr_end = raw.find("\r\n\r\n");
            while (hdr_end == std::string::npos) {
                ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
                if (n <= 0) {
                    if (n < 0 && errno == EINTR) continue;
                    ok = false;
                    break;
                }
                raw.append(buf, static_cast<size_t>(n));
                hdr_end = raw.find("\r\n\r\n");
                if (raw.size() > 65536 && hdr_end == std::string::npos) { ok = false; break; }
            }
            if (!ok || hdr_end == std::string::npos) break;

            std::string_view hdr_block(raw.data(), hdr_end);
            leftover = raw.substr(hdr_end + 4);

            size_t line_end = hdr_block.find("\r\n");
            std::string_view status_line = (line_end == std::string_view::npos) ? hdr_block : hdr_block.substr(0, line_end);
            auto sp1 = status_line.find(' ');
            status_code = 0;
            if (sp1 != std::string_view::npos) {
                auto sc_sv = status_line.substr(sp1 + 1);
                std::from_chars(sc_sv.data(), sc_sv.data() + sc_sv.size(), status_code);
            }

            has_content_len = false;
            content_len = 0;
            is_chunked = false;
            close_conn = false;

            size_t pos = (line_end == std::string_view::npos) ? hdr_block.size() : (line_end + 2);
            while (pos < hdr_block.size()) {
                size_t nxt = hdr_block.find("\r\n", pos);
                std::string_view line = (nxt == std::string_view::npos) ? hdr_block.substr(pos) : hdr_block.substr(pos, nxt - pos);
                pos = (nxt == std::string_view::npos) ? hdr_block.size() : (nxt + 2);
                auto col = line.find(':');
                if (col == std::string_view::npos) continue;
                std::string_view k = TrimOws(line.substr(0, col));
                std::string_view v = TrimOws(line.substr(col + 1));
                if (ICaseEquals(k, "content-length")) {
                    uint64_t parsed = 0;
                    auto [p, ec] = std::from_chars(v.data(), v.data() + v.size(), parsed);
                    if (ec == std::errc() && p == v.data() + v.size()) {
                        content_len = parsed;
                        has_content_len = true;
                    }
                } else if (ICaseEquals(k, "transfer-encoding")) {
                    if (ContainsTokenICase(v, "chunked")) is_chunked = true;
                } else if (ICaseEquals(k, "connection")) {
                    if (ContainsTokenICase(v, "close")) close_conn = true;
                }
            }

            if (status_code >= 100 && status_code < 200) continue; // Skip 1xx interim
            break;
        }

        if (!ok || status_code == 0) {
            ::close(fd);
            force_fresh_socket = from_pool;
            continue;
        }

        if (is_chunked && has_content_len) close_conn = true;

        resp->status_code = status_code;
        resp->content_length = content_len;
        resp->body.clear();

        bool body_forbidden = (method == "HEAD" || status_code == 204 || status_code == 304);
        if (!body_forbidden) {
            if (is_chunked) {
                if (!RecvChunkedBody(fd, leftover, &resp->body)) {
                    ::close(fd);
                    force_fresh_socket = true;
                    continue;
                }
                resp->content_length = resp->body.size();
            } else if (has_content_len) {
                if (content_len > kMaxResponseBodyBytes) {
                    ::close(fd);
                    return Status::IOError("S3 response Content-Length exceeds max allowed body size");
                }
                if (content_len > 0) {
                    resp->body.resize(static_cast<size_t>(content_len));
                    if (!RecvExact(fd, resp->body.data(), static_cast<size_t>(content_len), leftover)) {
                        ::close(fd);
                        force_fresh_socket = true;
                        continue;
                    }
                }
            } else {
                // EOF-delimited HTTP/1.1 body (capped at kMaxResponseBodyBytes!)
                if (leftover.size() > kMaxResponseBodyBytes) {
                    ::close(fd);
                    return Status::IOError("S3 EOF response exceeds max allowed body size");
                }
                resp->body = std::move(leftover);
                leftover.clear();
                char buf[4096];
                while (true) {
                    ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
                    if (n < 0) { if (errno == EINTR) continue; break; }
                    if (n == 0) break;
                    if (static_cast<size_t>(n) > kMaxResponseBodyBytes - resp->body.size()) {
                        ::close(fd);
                        return Status::IOError("S3 EOF response exceeds max allowed body size");
                    }
                    resp->body.append(buf, static_cast<size_t>(n));
                }
                resp->content_length = resp->body.size();
                close_conn = true;
            }
        }

        if (close_conn || !leftover.empty()) ::close(fd);
        else ReturnSocket(fd);

        if ((status_code >= 500 || status_code == 429 || status_code == 408) && attempt < 3) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10 << attempt));
            continue;
        }
        return Status::OK();
    }
    return Status::NetworkError("S3 request failed after retries");
}

Status S3HttpObjectStore::PutObject(const std::string& key, std::string_view data, bool if_none_match) {
    std::vector<std::pair<std::string, std::string>> hdrs;
    if (if_none_match) hdrs.emplace_back("If-None-Match", "*");
    HttpResponse resp;
    Status s = ExecuteRequest("PUT", FullObjectUri(key), "", data, hdrs, &resp);
    if (!s.ok()) return s;
    if (resp.status_code == 412) return Status::AlreadyExists("Conditional PUT failed (If-None-Match)");
    if (resp.status_code >= 200 && resp.status_code < 300) return Status::OK();
    return Status::IOError("S3 PUT failed with HTTP " + std::to_string(resp.status_code));
}

Status S3HttpObjectStore::GetObject(const std::string& key, std::string* out) {
    HttpResponse resp;
    Status s = ExecuteRequest("GET", FullObjectUri(key), "", {}, {}, &resp);
    if (!s.ok()) return s;
    if (resp.status_code == 404) return Status::NotFound("S3 object not found: " + key);
    if (resp.status_code == 200) {
        *out = std::move(resp.body);
        return Status::OK();
    }
    return Status::IOError("S3 GET failed with HTTP " + std::to_string(resp.status_code));
}

Status S3HttpObjectStore::GetRange(const std::string& key, uint64_t offset, size_t length, std::string* out) {
    if (length == 0) {
        out->clear();
        return Status::OK();
    }
    if (offset > UINT64_MAX - (length - 1)) {
        return Status::InvalidArgument("S3 GetRange offset + length overflow");
    }
    std::string range_hdr = "bytes=" + std::to_string(offset) + "-" + std::to_string(offset + length - 1);
    HttpResponse resp;
    Status s = ExecuteRequest("GET", FullObjectUri(key), "", {}, {{"Range", range_hdr}}, &resp);
    if (!s.ok()) return s;
    if (resp.status_code == 404) return Status::NotFound("S3 object not found: " + key);
    if (resp.status_code == 206) {
        if (resp.body.size() != length) {
            return Status::IOError("S3 Range GET returned unexpected length");
        }
        *out = std::move(resp.body);
        return Status::OK();
    }
    if (resp.status_code == 200) {
        if (offset > resp.body.size() || length > resp.body.size() - offset) {
            return Status::IOError("S3 200 fallback shorter than requested range");
        }
        out->assign(resp.body.data() + offset, length);
        return Status::OK();
    }
    return Status::IOError("S3 Range GET failed with HTTP " + std::to_string(resp.status_code));
}

Status S3HttpObjectStore::HeadObject(const std::string& key, uint64_t* size_out) {
    HttpResponse resp;
    Status s = ExecuteRequest("HEAD", FullObjectUri(key), "", {}, {}, &resp);
    if (!s.ok()) return s;
    if (resp.status_code == 404) return Status::NotFound();
    if (resp.status_code == 200) {
        if (size_out) *size_out = resp.content_length;
        return Status::OK();
    }
    return Status::IOError("S3 HEAD failed with HTTP " + std::to_string(resp.status_code));
}

Status S3HttpObjectStore::DeleteObject(const std::string& key) {
    HttpResponse resp;
    Status s = ExecuteRequest("DELETE", FullObjectUri(key), "", {}, {}, &resp);
    if (!s.ok()) return s;
    if (resp.status_code == 204 || resp.status_code == 200 || resp.status_code == 404) return Status::OK();
    return Status::IOError("S3 DELETE failed with HTTP " + std::to_string(resp.status_code));
}

Status S3HttpObjectStore::ListPrefix(const std::string& prefix, std::vector<std::string>* keys_out) {
    std::string full_prefix;
    if (!cfg_.prefix.empty()) {
        full_prefix = cfg_.prefix;
        if (full_prefix.back() != '/') full_prefix.push_back('/');
    }
    full_prefix += prefix;

    std::string uri = SigV4::UriEncode("/" + cfg_.bucket, /*encode_slash=*/false);
    std::string strip_prefix = cfg_.prefix;
    if (!strip_prefix.empty() && strip_prefix.back() != '/') strip_prefix.push_back('/');

    keys_out->clear();
    std::string continuation_token;

    while (true) {
        std::vector<std::pair<std::string, std::string>> params;
        params.emplace_back("list-type", "2");
        params.emplace_back("prefix", SigV4::UriEncode(full_prefix, /*encode_slash=*/true));
        if (!continuation_token.empty()) {
            params.emplace_back("continuation-token", SigV4::UriEncode(continuation_token, true));
        }
        std::sort(params.begin(), params.end());
        std::string query;
        for (size_t i = 0; i < params.size(); ++i) {
            if (i > 0) query.push_back('&');
            query += params[i].first + "=" + params[i].second;
        }

        HttpResponse resp;
        Status s = ExecuteRequest("GET", uri, query, {}, {}, &resp);
        if (!s.ok()) return s;
        if (resp.status_code != 200) {
            return Status::IOError("S3 LIST failed with HTTP " + std::to_string(resp.status_code));
        }

        size_t pos = 0;
        while (true) {
            auto start = resp.body.find("<Key>", pos);
            if (start == std::string::npos) break;
            start += 5;
            auto end = resp.body.find("</Key>", start);
            if (end == std::string::npos) break;
            std::string k = XmlUnescape(std::string_view(resp.body.data() + start, end - start));
            if (!strip_prefix.empty() && k.rfind(strip_prefix, 0) == 0) {
                k = k.substr(strip_prefix.size());
            }
            keys_out->push_back(std::move(k));
            pos = end + 6;
        }

        if (resp.body.find("<IsTruncated>true</IsTruncated>") == std::string::npos) break;
        auto ts = resp.body.find("<NextContinuationToken>");
        if (ts == std::string::npos) break;
        ts += 23;
        auto te = resp.body.find("</NextContinuationToken>", ts);
        if (te == std::string::npos) break;
        std::string next_tok = XmlUnescape(std::string_view(resp.body.data() + ts, te - ts));
        if (next_tok.empty() || next_tok == continuation_token) {
            return Status::IOError("S3 ListPrefix received invalid/repeating NextContinuationToken");
        }
        continuation_token = std::move(next_tok);
    }
    return Status::OK();
}

} // namespace aether
