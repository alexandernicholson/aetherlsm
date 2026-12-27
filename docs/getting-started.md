# Getting Started with AetherLSM

This guide covers prerequisites, building AetherLSM from source, integrating it into a CMake project, and running tests, sanitizers, examples, and benchmarks.

---

## 1. Requirements

### Hardware & OS
- **OS**: Linux (x86-64). `io_uring` support is automatically enabled when `liburing` is detected (falls back cleanly to `pread`/`mmap` otherwise).
- **CPU Extensions**: x86-64 with **AVX2**, **SSE4.2**, **PCLMULQDQ**, **BMI1/BMI2**, and **AES-NI** (Intel Haswell / AMD Excavator or newer). `CMakeLists.txt` compiles with `-march=native -mtune=native -mavx2 -msse4.2 -mbmi2 -mpclmul -maes`.

### Toolchain & Libraries
- **Compiler**: C++23-capable compiler (GCC 13+ or Clang 17+)
- **Build System**: CMake 3.22+ (Ninja recommended)
- **Required Libraries**:
  - `liblz4` (`liblz4-dev`)
  - `libzstd` (`libzstd-dev`)
  - OpenSSL Crypto (`libssl-dev`)
  - POSIX Threads (`Threads::Threads`)
  - `pkg-config`
- **Optional Libraries**:
  - `liburing` (`liburing-dev`) — enables batched `io_uring` reads (`AETHER_HAS_IO_URING=1`)
  - `librocksdb-dev`, `libleveldb-dev`, `liblmdb-dev` — enables side-by-side comparison engines in `bench_industry` and `bench_gauntlet`

### Installing Dependencies on Ubuntu / Debian

```bash
sudo apt-get update
sudo apt-get install -y \
    g++ cmake ninja-build pkg-config \
    liburing-dev liblz4-dev libzstd-dev libssl-dev

# Optional: comparison engines for benchmarks
sudo apt-get install -y librocksdb-dev libleveldb-dev liblmdb-dev
```

---

## 2. Building from Source

```bash
git clone https://github.com/alexandernicholson/aetherlsm.git
cd aetherlsm

cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

### CMake Build Options

| Option | Default | Description |
|---|---|---|
| `AETHER_ENABLE_LTO` | `ON` | Enables Interprocedural Optimization (LTO) in Release builds |
| `AETHER_ENABLE_ASAN` | `OFF` | Builds with `-O1 -g -fsanitize=address,undefined` |
| `AETHER_ENABLE_TSAN` | `OFF` | Builds with `-O2 -g -fsanitize=thread` |
| `AETHER_BUILD_EXAMPLES` | `ON` | Builds runnable example binaries in `examples/` |

### Built Targets

| Target | Path | Description |
|---|---|---|
| `aetherlsm` | `build/libaetherlsm.a` | Static library for linking into your C++23 application |
| `test_unit` | `build/test_unit` | Unit tests (CPU accel, Bloom/Ribbon, MemTable, WAL, SSTable, S3-FIFO, GLORAN, Rollups) |
| `test_integration` | `build/test_integration` | Full DB lifecycle, snapshots, concurrent read/write, crash recovery, compaction |
| `test_s3_e2e` | `build/test_s3_e2e` | Live HTTP/1.1 + AWS SigV4 S3 upload, eviction, range fault-in, cold-start recovery, CAS fencing |
| `example_basic_usage` | `build/example_basic_usage` | CRUD, batches, `MultiGet`, scans, snapshots, `DeleteRange`, metrics |
| `example_rollups_and_merge` | `build/example_rollups_and_merge` | Built-in & custom merge operators + time-bucket compaction rollups |
| `example_s3_infinite_storage` | `build/example_s3_infinite_storage` | Embedded S3 server, local eviction, cold reads, and disaster recovery |
| `bench_industry` | `build/bench_industry` | Fair-parity `db_bench` + YCSB A/B/C/E benchmark suite |
| `bench_gauntlet` | `build/bench_gauntlet` | 6-stage extreme tail-latency, rollup, swath-scan, S3 cold-read, and compaction gauntlet |

---

## 3. Running Tests, Examples, and Sanitizers

### Test Suite
```bash
./build/test_unit
./build/test_integration
./build/test_s3_e2e
```

### Runnable Examples
```bash
./build/example_basic_usage
./build/example_rollups_and_merge
./build/example_s3_infinite_storage
```

### Sanitizer Verification (ASan + UBSan and TSan)
```bash
# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build_asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DAETHER_ENABLE_ASAN=ON
cmake --build build_asan --target test_unit test_integration test_s3_e2e -j$(nproc)
./build_asan/test_unit && ./build_asan/test_integration && ./build_asan/test_s3_e2e

# ThreadSanitizer
cmake -S . -B build_tsan -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DAETHER_ENABLE_TSAN=ON
cmake --build build_tsan --target test_unit test_integration test_s3_e2e -j$(nproc)
./build_tsan/test_unit && ./build_tsan/test_integration && ./build_tsan/test_s3_e2e
```

### Benchmarks
```bash
./build/bench_industry
./build/bench_gauntlet
```

---

## 4. Integrating AetherLSM into Your CMake Project

### Option A: `add_subdirectory` (Git Submodule or Vendored Copy)

```cmake
cmake_minimum_required(VERSION 3.22)
project(my_service LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(AETHER_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
add_subdirectory(third_party/aetherlsm)

add_executable(my_service main.cc)
target_link_libraries(my_service PRIVATE aetherlsm)
```

### Option B: `FetchContent`

```cmake
include(FetchContent)
FetchContent_Declare(
    aetherlsm
    GIT_REPOSITORY https://github.com/alexandernicholson/aetherlsm.git
    GIT_TAG        main
)
set(AETHER_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(aetherlsm)

target_link_libraries(my_service PRIVATE aetherlsm)
```

Because `aetherlsm` declares its include directories (`include/`) and required libraries (`Threads::Threads`, `OpenSSL::Crypto`, `liblz4`, `libzstd`, and `liburing` if found) as `PUBLIC`, linking `aetherlsm` automatically propagates all headers and linker flags to your target.

---

## 5. Minimal First Program

```cpp
#include <iostream>
#include <memory>
#include <string>
#include "aether/db.h"

int main() {
    aether::Options opts;
    opts.memtable_size_bytes = 16ULL * 1024 * 1024;
    opts.block_cache_bytes   = 64ULL * 1024 * 1024;

    std::unique_ptr<aether::AetherDB> db;
    aether::Status s = aether::AetherDB::Open("/tmp/my_aether_db", opts, &db);
    if (!s.ok()) {
        std::cerr << "Open failed: " << s.to_string() << "\n";
        return 1;
    }

    db->Put("hello", "world");

    std::string value;
    s = db->Get("hello", &value);
    if (s.ok()) {
        std::cout << "hello => " << value << "\n";
    }

    db->Close();
    return 0;
}
```

---

## 6. Next Steps

- [Common Usage Guide](usage-guide.md) — Recipes for CRUD, batches, `MultiGet`, scans, snapshots, `DeleteRange`, merge operators, rollups, concurrency, and metrics.
- [S3 Infinite Storage Guide](s3-tiering.md) — Tiering SSTables to S3, local cache budgets, cold-start recovery, and manifest fencing.
- [Configuration & Tuning Guide](tuning.md) — Workload-specific tuning for ingest, point reads, time-series rollups, and S3 cold tiers.
- [API Reference](api-reference.md) — Complete reference for every public class, struct, option, and method.
- [Architecture](../ARCHITECTURE.md) — Hardware internals, memory layouts, and ArXiv research foundations.
