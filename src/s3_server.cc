#include "aether/object_store.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/crypto.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <sstream>

namespace fs = std::filesystem;

namespace aether {

namespace {

constexpr uint64_t kMaxRequestBodyBytes = 512ULL * 1024 * 1024;

bool SrvSendAll(int fd, const char* data, size_t len) {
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

bool SrvRecvExact(int fd, char* dst, size_t len, std::string& leftover) {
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

void SendHttpResponse(int fd, int code, const char* reason, std::string_view body,
                      const std::string& extra_hdrs = "", bool send_body = true, bool close_conn = false) {
    std::string hdr = "HTTP/1.1 " + std::to_string(code) + " " + reason + "\r\n";
    hdr += "Content-Length: " + std::to_string(body.size()) + "\r\n";
    hdr += close_conn ? "Connection: close\r\n" : "Connection: keep-alive\r\n";
    hdr += extra_hdrs;
    hdr += "\r\n";
    if (!SrvSendAll(fd, hdr.data(), hdr.size())) return;
    if (send_body && !body.empty()) {
        SrvSendAll(fd, body.data(), body.size());
    }
}

std::string UrlDecode(std::string_view s) {
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i] == '%' && i + 2 < s.size()) {
            unsigned int val = 0;
            auto [p, ec] = std::from_chars(s.data() + i + 1, s.data() + i + 3, val, 16);
            if (ec == std::errc() && p == s.data() + i + 3) {
                out.push_back(static_cast<char>(val));
                i += 2;
                continue;
            }
        }
        out.push_back(s[i]);
    }
    return out;
}

std::string XmlEscape(std::string_view s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
        switch (c) {
            case '&': out += "&amp;"; break;
            case '<': out += "&lt;"; break;
            case '>': out += "&gt;"; break;
            case '"': out += "&quot;"; break;
            case '\'': out += "&apos;"; break;
            default: out.push_back(c); break;
        }
    }
    return out;
}

std::string SanitizeKeyToPath(const std::string& root, const std::string& raw_uri) {
    std::string dec = UrlDecode(raw_uri);
    while (!dec.empty() && dec.front() == '/') dec.erase(dec.begin());
    if (dec.empty() || dec.find("..") != std::string::npos || dec.find('\0') != std::string::npos) return {};
    return root + "/" + dec;
}

bool ConstantTimeEq(const std::string& a, const std::string& b) {
    if (a.size() != b.size()) return false;
    return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

} // namespace

LocalS3Server::LocalS3Server(std::string storage_dir,
                             std::string access_key,
                             std::string secret_key,
                             std::string region,
                             bool verify_sigv4)
    : storage_dir_(std::move(storage_dir)),
      access_key_(std::move(access_key)),
      secret_key_(std::move(secret_key)),
      region_(std::move(region)),
      verify_sigv4_(verify_sigv4) {}

LocalS3Server::~LocalS3Server() {
    Stop();
}

std::string LocalS3Server::GetSigningKey(const std::string& date_stamp) {
    std::lock_guard<std::mutex> lk(sign_mu_);
    if (cached_date_stamp_ != date_stamp) {
        cached_date_stamp_ = date_stamp;
        cached_k_signing_ = SigV4::DeriveSigningKey(date_stamp, region_, secret_key_);
    }
    return cached_k_signing_;
}

Status LocalS3Server::Start(uint16_t port) {
    std::lock_guard<std::mutex> life_lk(lifecycle_mu_);
    if (started_) return Status::AlreadyExists("LocalS3Server already started");

    std::error_code ec;
    fs::create_directories(storage_dir_, ec);

    if (fs::exists(storage_dir_, ec)) {
        std::lock_guard<std::mutex> store_lk(store_mu_);
        key_to_path_.clear();
        for (const auto& entry : fs::recursive_directory_iterator(storage_dir_, ec)) {
            if (!entry.is_regular_file()) continue;
            std::string rel = fs::relative(entry.path(), storage_dir_, ec).generic_string();
            // Skip incomplete *.tmp staging files on restart!
            if (rel.size() >= 4 && rel.substr(rel.size() - 4) == ".tmp") {
                ::unlink(entry.path().c_str());
                continue;
            }
            key_to_path_["/" + rel] = entry.path().string();
        }
    }

    int lfd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) return Status::IOError("S3Server socket failed");

    int one = 1;
    ::setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);

    if (::bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(lfd);
        return Status::IOError("S3Server bind failed");
    }
    listen_fd_.store(lfd, std::memory_order_release);
    socklen_t alen = sizeof(addr);
    if (::getsockname(lfd, reinterpret_cast<sockaddr*>(&addr), &alen) != 0) {
        ::close(lfd);
        listen_fd_.store(-1, std::memory_order_relaxed);
        return Status::IOError("S3Server getsockname failed");
    }
    port_.store(ntohs(addr.sin_port), std::memory_order_release);

    if (::listen(lfd, 64) != 0) {
        ::close(lfd);
        listen_fd_.store(-1, std::memory_order_relaxed);
        port_.store(0, std::memory_order_release);
        return Status::IOError("S3Server listen failed");
    }

    stop_.store(false, std::memory_order_release);
    started_ = true;
    accept_thread_ = std::thread([this]() { AcceptLoop(); });
    return Status::OK();
}

void LocalS3Server::Stop() {
    std::lock_guard<std::mutex> life_lk(lifecycle_mu_);
    if (!started_) return;
    stop_.store(true, std::memory_order_release);
    int lfd = listen_fd_.load(std::memory_order_acquire);
    if (lfd >= 0) {
        ::shutdown(lfd, SHUT_RDWR);
    }
    if (accept_thread_.joinable()) accept_thread_.join();
    lfd = listen_fd_.exchange(-1, std::memory_order_acq_rel);
    if (lfd >= 0) {
        ::close(lfd);
    }

    // Shutdown all active client sockets so client threads exit cleanly before Stop() returns (zero UAF!)
    {
        std::lock_guard<std::mutex> lk(clients_mu_);
        for (int fd : active_fds_) {
            ::shutdown(fd, SHUT_RDWR);
        }
    }
    for (auto& t : client_threads_) {
        if (t.joinable()) t.join();
    }
    client_threads_.clear();
    port_.store(0, std::memory_order_release);
    started_ = false;
}

void LocalS3Server::AcceptLoop() {
    int lfd = listen_fd_.load(std::memory_order_acquire);
    while (!stop_.load(std::memory_order_acquire)) {
        sockaddr_in caddr{};
        socklen_t clen = sizeof(caddr);
        int cfd = ::accept(lfd, reinterpret_cast<sockaddr*>(&caddr), &clen);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            break;
        }
        int one = 1;
        ::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        struct timeval tv{5, 0};
        ::setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        std::lock_guard<std::mutex> lk(clients_mu_);
        active_fds_.insert(cfd);
        client_threads_.emplace_back([this, cfd]() {
            HandleClient(cfd);
            std::lock_guard<std::mutex> glk(clients_mu_);
            active_fds_.erase(cfd);
        });
    }
}

void LocalS3Server::HandleClient(int client_fd) {
    std::string leftover;
    char buf[8192];

    // Per-connection read fd cache (eliminates open/fstat/close on every Range-GET!)
    std::string cached_path;
    int cached_fd = -1;
    uint64_t cached_size = 0;
    uint64_t cached_gen = 0;

    auto close_cached = [&]() {
        if (cached_fd >= 0) {
            ::close(cached_fd);
            cached_fd = -1;
            cached_path.clear();
            cached_size = 0;
        }
    };

    while (!stop_.load(std::memory_order_acquire)) {
        size_t hdr_end = leftover.find("\r\n\r\n");
        while (hdr_end == std::string::npos) {
            ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
            if (n <= 0) {
                close_cached();
                ::close(client_fd);
                return;
            }
            leftover.append(buf, static_cast<size_t>(n));
            hdr_end = leftover.find("\r\n\r\n");
            if (leftover.size() > 65536 && hdr_end == std::string::npos) {
                close_cached();
                ::close(client_fd);
                return;
            }
        }

        std::string hdr_block = leftover.substr(0, hdr_end);
        leftover.erase(0, hdr_end + 4);

        std::istringstream iss(hdr_block);
        std::string method, target, version;
        if (!(iss >> method >> target >> version)) {
            SendHttpResponse(client_fd, 400, "Bad Request", "MalformedRequest", "", true, true);
            break;
        }
        std::string rest;
        std::getline(iss, rest);

        std::string uri = target;
        std::string query;
        auto qpos = target.find('?');
        if (qpos != std::string::npos) {
            uri = target.substr(0, qpos);
            query = target.substr(qpos + 1);
        }

        std::unordered_map<std::string, std::string> headers;
        std::string line;
        while (std::getline(iss, line)) {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            auto col = line.find(':');
            if (col == std::string::npos) continue;
            std::string k = line.substr(0, col);
            std::string v = line.substr(col + 1);
            while (!v.empty() && (v.front() == ' ' || v.front() == '\t')) v.erase(v.begin());
            while (!v.empty() && (v.back() == ' ' || v.back() == '\t')) v.pop_back();
            std::transform(k.begin(), k.end(), k.begin(), ::tolower);
            headers[std::move(k)] = std::move(v);
        }

        bool client_close = false;
        if (auto cit = headers.find("connection"); cit != headers.end()) {
            std::string cv = cit->second;
            std::transform(cv.begin(), cv.end(), cv.begin(), ::tolower);
            if (cv.find("close") != std::string::npos) client_close = true;
        }

        uint64_t content_len = 0;
        if (auto it = headers.find("content-length"); it != headers.end()) {
            auto [p, ec] = std::from_chars(it->second.data(), it->second.data() + it->second.size(), content_len);
            if (ec != std::errc() || content_len > kMaxRequestBodyBytes) {
                SendHttpResponse(client_fd, 413, "Payload Too Large", "", "", true, true);
                break;
            }
        }

        std::string body;
        if (content_len > 0) {
            body.resize(static_cast<size_t>(content_len));
            if (!SrvRecvExact(client_fd, body.data(), static_cast<size_t>(content_len), leftover)) {
                break;
            }
        }

        req_count_.fetch_add(1, std::memory_order_relaxed);

        if (verify_sigv4_) {
            const std::string& amz_date = headers["x-amz-date"];
            if (amz_date.size() < 8) {
                SendHttpResponse(client_fd, 403, "Forbidden", "MissingDate", "", true, client_close);
                if (client_close) break;
                continue;
            }
            std::string payload_hash = SigV4::Sha256Hex(body);
            std::string k_signing = GetSigningKey(amz_date.substr(0, 8));
            std::string expected_auth = SigV4::SignAuthorizationWithKey(
                method, uri, query, headers["host"], amz_date,
                payload_hash, region_, access_key_, k_signing);
            if (!ConstantTimeEq(headers["authorization"], expected_auth)) {
                SendHttpResponse(client_fd, 403, "Forbidden", "SignatureDoesNotMatch", "", true, client_close);
                if (client_close) break;
                continue;
            }
        }

        // Parse query parameters cleanly (split on & and =)
        std::unordered_map<std::string, std::string> qparams;
        if (!query.empty()) {
            size_t qp = 0;
            while (qp < query.size()) {
                size_t amp = query.find('&', qp);
                std::string_view part = (amp == std::string::npos)
                                            ? std::string_view(query).substr(qp)
                                            : std::string_view(query).substr(qp, amp - qp);
                size_t eq = part.find('=');
                if (eq != std::string_view::npos) {
                    qparams[UrlDecode(part.substr(0, eq))] = UrlDecode(part.substr(eq + 1));
                }
                if (amp == std::string::npos) break;
                qp = amp + 1;
            }
        }

        if (method == "GET" && qparams.count("list-type") && qparams["list-type"] == "2") {
            std::string prefix = qparams["prefix"];
            std::string full_prefix = UrlDecode(uri);
            if (full_prefix.empty() || full_prefix.back() != '/') full_prefix.push_back('/');
            full_prefix += prefix;

            std::vector<std::string> matched;
            {
                std::lock_guard<std::mutex> lk(store_mu_);
                for (const auto& [k, p] : key_to_path_) {
                    if (k.rfind(full_prefix, 0) == 0) {
                        auto slash2 = k.find('/', 1);
                        if (slash2 != std::string::npos) matched.push_back(k.substr(slash2 + 1));
                    }
                }
            }
            std::sort(matched.begin(), matched.end());
            std::string xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>";
            for (const auto& m : matched) {
                xml += "<Contents><Key>" + XmlEscape(m) + "</Key></Contents>";
            }
            xml += "</ListBucketResult>";
            SendHttpResponse(client_fd, 200, "OK", xml, "Content-Type: application/xml\r\n", true, client_close);
            if (client_close) break;
            continue;
        }

        std::string decoded_uri = UrlDecode(uri);
        std::string fpath = SanitizeKeyToPath(storage_dir_, uri);
        if (fpath.empty()) {
            SendHttpResponse(client_fd, 400, "Bad Request", "InvalidKey", "", true, client_close);
            if (client_close) break;
            continue;
        }

        if (method == "PUT") {
            bool if_none_match = false;
            if (auto it = headers.find("if-none-match"); it != headers.end()) {
                if (it->second == "*" || it->second == "\"*\"") if_none_match = true;
            }
            close_cached();
            std::lock_guard<std::mutex> lk(store_mu_);
            if (if_none_match && key_to_path_.count(decoded_uri)) {
                SendHttpResponse(client_fd, 412, "Precondition Failed", "ObjectAlreadyExists", "", true, client_close);
                if (client_close) break;
                continue;
            }
            std::error_code ec;
            fs::create_directories(fs::path(fpath).parent_path(), ec);
            std::string tmp = fpath + ".tmp";
            int fd = ::open(tmp.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
            if (fd < 0) {
                SendHttpResponse(client_fd, 500, "Internal Server Error", "OpenFailed", "", true, client_close);
                if (client_close) break;
                continue;
            }
            size_t off = 0;
            bool write_ok = true;
            while (off < body.size()) {
                ssize_t n = ::write(fd, body.data() + off, body.size() - off);
                if (n < 0) { if (errno == EINTR) continue; write_ok = false; break; }
                off += static_cast<size_t>(n);
            }
            if (!write_ok || off != body.size() || ::fdatasync(fd) != 0) {
                ::close(fd);
                ::unlink(tmp.c_str());
                SendHttpResponse(client_fd, 500, "Internal Server Error", "WriteFailed", "", true, client_close);
                if (client_close) break;
                continue;
            }
            if (::close(fd) != 0) {
                ::unlink(tmp.c_str());
                SendHttpResponse(client_fd, 500, "Internal Server Error", "CloseFailed", "", true, client_close);
                if (client_close) break;
                continue;
            }
            if (::rename(tmp.c_str(), fpath.c_str()) != 0) {
                ::unlink(tmp.c_str());
                SendHttpResponse(client_fd, 500, "Internal Server Error", "RenameFailed", "", true, client_close);
                if (client_close) break;
                continue;
            }
            key_to_path_[decoded_uri] = fpath;
            put_gen_.fetch_add(1, std::memory_order_release);
            bytes_stored_.fetch_add(body.size(), std::memory_order_relaxed);
            SendHttpResponse(client_fd, 200, "OK", "", "", true, client_close);
        } else if (method == "GET" || method == "HEAD") {
            std::string path;
            uint64_t cur_gen = 0;
            {
                std::lock_guard<std::mutex> lk(store_mu_);
                auto it = key_to_path_.find(decoded_uri);
                if (it == key_to_path_.end()) {
                    SendHttpResponse(client_fd, 404, "Not Found", "", "", method != "HEAD", client_close);
                    if (client_close) break;
                    continue;
                }
                path = it->second;
                cur_gen = put_gen_.load(std::memory_order_acquire);
            }

            if (cached_fd < 0 || cached_path != path || cached_gen != cur_gen) {
                close_cached();
                int fd = ::open(path.c_str(), O_RDONLY);
                if (fd < 0) {
                    SendHttpResponse(client_fd, 404, "Not Found", "", "", method != "HEAD", client_close);
                    if (client_close) break;
                    continue;
                }
                struct stat st{};
                if (::fstat(fd, &st) != 0) {
                    ::close(fd);
                    SendHttpResponse(client_fd, 500, "Internal Server Error", "", "", method != "HEAD", client_close);
                    if (client_close) break;
                    continue;
                }
                cached_fd = fd;
                cached_path = path;
                cached_size = static_cast<uint64_t>(st.st_size);
                cached_gen = cur_gen;
            }
            uint64_t fsize = cached_size;

            if (method == "HEAD") {
                std::string hdr = "HTTP/1.1 200 OK\r\nContent-Length: " + std::to_string(fsize) +
                                  (client_close ? "\r\nConnection: close\r\n\r\n" : "\r\nConnection: keep-alive\r\n\r\n");
                SrvSendAll(client_fd, hdr.data(), hdr.size());
                if (client_close) break;
                continue;
            }

            uint64_t rstart = 0;
            uint64_t rend = (fsize > 0) ? (fsize - 1) : 0;
            bool is_range = false;
            bool bad_range = false;

            if (auto rit = headers.find("range"); rit != headers.end() && rit->second.rfind("bytes=", 0) == 0) {
                std::string spec = rit->second.substr(6);
                auto dash = spec.find('-');
                if (dash == std::string::npos) {
                    bad_range = true;
                } else {
                    std::string_view s_lo(spec.data(), dash);
                    std::string_view s_hi(spec.data() + dash + 1, spec.size() - dash - 1);
                    is_range = true;
                    range_read_count_.fetch_add(1, std::memory_order_relaxed);
                    if (s_lo.empty()) {
                        uint64_t suffix = 0;
                        auto [p, ec] = std::from_chars(s_hi.data(), s_hi.data() + s_hi.size(), suffix);
                        if (ec != std::errc() || p != s_hi.data() + s_hi.size() || suffix == 0 || fsize == 0) bad_range = true;
                        else {
                            rstart = (suffix >= fsize) ? 0 : (fsize - suffix);
                            rend = fsize - 1;
                        }
                    } else {
                        auto [p1, ec1] = std::from_chars(s_lo.data(), s_lo.data() + s_lo.size(), rstart);
                        if (ec1 != std::errc() || p1 != s_lo.data() + s_lo.size()) bad_range = true;
                        else if (!s_hi.empty()) {
                            auto [p2, ec2] = std::from_chars(s_hi.data(), s_hi.data() + s_hi.size(), rend);
                            if (ec2 != std::errc() || p2 != s_hi.data() + s_hi.size()) bad_range = true;
                        } else {
                            rend = (fsize > 0) ? (fsize - 1) : 0;
                        }
                        if (!bad_range && fsize > 0 && rend >= fsize) rend = fsize - 1;
                        if (!bad_range && (fsize == 0 || rstart >= fsize || rstart > rend)) bad_range = true;
                    }
                }
            }

            if (bad_range) {
                std::string cr = "Content-Range: bytes */" + std::to_string(fsize) + "\r\n";
                SendHttpResponse(client_fd, 416, "Range Not Satisfiable", "", cr, true, client_close);
                if (client_close) break;
                continue;
            }

            if (fsize == 0) {
                SendHttpResponse(client_fd, 200, "OK", "", "", true, client_close);
                if (client_close) break;
                continue;
            }

            size_t len = static_cast<size_t>(rend - rstart + 1);
            std::string data(len, '\0');
            size_t got = 0;
            bool read_ok = true;
            while (got < len) {
                ssize_t n = ::pread(cached_fd, data.data() + got, len - got, static_cast<off_t>(rstart + got));
                if (n < 0) { if (errno == EINTR) continue; read_ok = false; break; }
                if (n == 0) { read_ok = false; break; }
                got += static_cast<size_t>(n);
            }
            if (!read_ok || got != len) {
                close_cached();
                SendHttpResponse(client_fd, 500, "Internal Server Error", "ReadFailed", "", true, client_close);
                if (client_close) break;
                continue;
            }
            bytes_served_.fetch_add(got, std::memory_order_relaxed);

            if (is_range) {
                std::string cr = "Content-Range: bytes " + std::to_string(rstart) + "-" +
                                 std::to_string(rstart + got - 1) + "/" + std::to_string(fsize) + "\r\n";
                SendHttpResponse(client_fd, 206, "Partial Content", data, cr, true, client_close);
            } else {
                SendHttpResponse(client_fd, 200, "OK", data, "", true, client_close);
            }
        } else if (method == "DELETE") {
            close_cached();
            std::lock_guard<std::mutex> lk(store_mu_);
            auto it = key_to_path_.find(decoded_uri);
            if (it != key_to_path_.end()) {
                ::unlink(it->second.c_str());
                key_to_path_.erase(it);
                put_gen_.fetch_add(1, std::memory_order_release);
            }
            SendHttpResponse(client_fd, 204, "No Content", "", "", true, client_close);
        } else {
            SendHttpResponse(client_fd, 405, "Method Not Allowed", "", "", true, client_close);
        }
        if (client_close) break;
    }

    close_cached();
    ::close(client_fd);
}

} // namespace aether
