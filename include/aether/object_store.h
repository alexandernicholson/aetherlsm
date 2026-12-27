#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "aether/types.h"

namespace aether {

class ObjectStore {
public:
    virtual ~ObjectStore() = default;

    virtual Status PutObject(const std::string& key, std::string_view data, bool if_none_match = false) = 0;
    virtual Status PutFile(const std::string& key, const std::string& local_path);
    virtual Status GetObject(const std::string& key, std::string* out) = 0;
    virtual Status GetRange(const std::string& key, uint64_t offset, size_t length, std::string* out) = 0;
    virtual Status HeadObject(const std::string& key, uint64_t* size_out) = 0;
    virtual Status DeleteObject(const std::string& key) = 0;
    virtual Status ListPrefix(const std::string& prefix, std::vector<std::string>* keys_out) = 0;
};

struct SigV4 {
    static constexpr const char* kEmptyPayloadSha256 =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    static std::string Sha256Hex(std::string_view data);
    static std::string HmacSha256Raw(std::string_view key, std::string_view data);
    static std::string HexEncode(std::string_view raw);
    static std::string UriEncode(std::string_view input, bool encode_slash);
    static std::string DeriveSigningKey(const std::string& date_stamp,
                                        const std::string& region,
                                        const std::string& secret_key);
    static std::string SignAuthorizationWithKey(const std::string& method,
                                                const std::string& canonical_uri,
                                                const std::string& canonical_query,
                                                const std::string& host,
                                                const std::string& amz_date,
                                                const std::string& payload_sha256,
                                                const std::string& region,
                                                const std::string& access_key,
                                                const std::string& k_signing);
    static std::string SignAuthorization(const std::string& method,
                                         const std::string& canonical_uri,
                                         const std::string& canonical_query,
                                         const std::string& host,
                                         const std::string& amz_date,
                                         const std::string& payload_sha256,
                                         const std::string& region,
                                         const std::string& access_key,
                                         const std::string& secret_key);
};

class S3HttpObjectStore final : public ObjectStore {
public:
    explicit S3HttpObjectStore(const S3Config& cfg);
    ~S3HttpObjectStore() override;

    Status PutObject(const std::string& key, std::string_view data, bool if_none_match = false) override;
    Status GetObject(const std::string& key, std::string* out) override;
    Status GetRange(const std::string& key, uint64_t offset, size_t length, std::string* out) override;
    Status HeadObject(const std::string& key, uint64_t* size_out) override;
    Status DeleteObject(const std::string& key) override;
    Status ListPrefix(const std::string& prefix, std::vector<std::string>* keys_out) override;

private:
    struct HttpResponse {
        int status_code = 0;
        std::string body;
        uint64_t content_length = 0;
    };

    int BorrowSocket(bool* from_pool);
    void ReturnSocket(int fd);
    int ConnectNewSocket();
    std::string GetCachedSigningKey(const std::string& date_stamp);

    Status ExecuteRequest(const std::string& method,
                          const std::string& uri,
                          const std::string& query,
                          std::string_view body,
                          const std::vector<std::pair<std::string, std::string>>& extra_headers,
                          HttpResponse* resp);

    std::string FullObjectUri(const std::string& key) const;

    S3Config cfg_;
    bool unsupported_tls_ = false;
    std::string host_;
    uint16_t port_ = 9000;
    std::string host_header_;

    std::mutex pool_mu_;
    std::vector<int> idle_sockets_;

    std::mutex sign_mu_;
    std::string cached_date_stamp_;
    std::string cached_k_signing_;
};

class LocalS3Server {
public:
    explicit LocalS3Server(std::string storage_dir,
                           std::string access_key = "aetheradmin",
                           std::string secret_key = "aethersecret",
                           std::string region = "us-east-1",
                           bool verify_sigv4 = true);
    ~LocalS3Server();

    Status Start(uint16_t port = 0);
    void Stop();

    uint16_t Port() const noexcept { return port_.load(std::memory_order_acquire); }
    std::string Endpoint() const { return "http://127.0.0.1:" + std::to_string(Port()); }
    uint64_t RequestCount() const noexcept { return req_count_.load(std::memory_order_relaxed); }
    uint64_t RangeReadCount() const noexcept { return range_read_count_.load(std::memory_order_relaxed); }
    uint64_t BytesServed() const noexcept { return bytes_served_.load(std::memory_order_relaxed); }
    uint64_t BytesStored() const noexcept { return bytes_stored_.load(std::memory_order_relaxed); }

private:
    void AcceptLoop();
    void HandleClient(int client_fd);
    std::string GetSigningKey(const std::string& date_stamp);

    std::string storage_dir_;
    std::string access_key_;
    std::string secret_key_;
    std::string region_;
    bool verify_sigv4_;

    std::mutex lifecycle_mu_;
    bool started_ = false;
    std::atomic<int> listen_fd_{-1};
    std::atomic<uint16_t> port_{0};
    std::atomic<bool> stop_{false};
    std::thread accept_thread_;

    std::mutex clients_mu_;
    std::unordered_set<int> active_fds_;
    std::vector<std::thread> client_threads_;

    std::mutex store_mu_;
    std::unordered_map<std::string, std::string> key_to_path_;

    std::mutex sign_mu_;
    std::string cached_date_stamp_;
    std::string cached_k_signing_;

    std::atomic<uint64_t> put_gen_{1};
    std::atomic<uint64_t> req_count_{0};
    std::atomic<uint64_t> range_read_count_{0};
    std::atomic<uint64_t> bytes_served_{0};
    std::atomic<uint64_t> bytes_stored_{0};
};

} // namespace aether
