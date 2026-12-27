cmake_minimum_required(VERSION 3.22)
project(aetherlsm LANGUAGES CXX C)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(AETHER_ENABLE_ASAN "Enable AddressSanitizer + UBSan" OFF)
option(AETHER_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(AETHER_ENABLE_LTO  "Enable Link-Time Optimization" ON)
option(AETHER_BUILD_EXAMPLES "Build runnable usage examples" ON)

set(AETHER_WARN_FLAGS -Wall -Wextra -Wpedantic -Wno-unused-parameter)
set(AETHER_HW_FLAGS -march=native -mtune=native -mavx2 -msse4.2 -mbmi2 -mpclmul -maes)

if(AETHER_ENABLE_ASAN)
    add_compile_options(-O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined ${AETHER_HW_FLAGS})
    add_link_options(-fsanitize=address,undefined)
elseif(AETHER_ENABLE_TSAN)
    add_compile_options(-O2 -g -fno-omit-frame-pointer -fsanitize=thread ${AETHER_HW_FLAGS})
    add_link_options(-fsanitize=thread)
else()
    add_compile_options(-O3 -DNDEBUG -fno-omit-frame-pointer ${AETHER_HW_FLAGS})
    if(AETHER_ENABLE_LTO)
        include(CheckIPOSupported)
        check_ipo_supported(RESULT lto_supported)
        if(lto_supported)
            set(CMAKE_INTERPROCEDURAL_OPTIMIZATION TRUE)
        endif()
    endif()
endif()

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(PkgConfig REQUIRED)

pkg_check_modules(LZ4 REQUIRED liblz4)
pkg_check_modules(ZSTD REQUIRED libzstd)
pkg_check_modules(URING liburing)

set(AETHER_CORE_SOURCES
    src/cpu_accel.cc
    src/bloom_ribbon.cc
    src/memtable.cc
    src/wal.cc
    src/sstable.cc
    src/cache.cc
    src/range_delete.cc
    src/merge_rollup.cc
    src/object_store.cc
    src/s3_server.cc
    src/tier_manager.cc
    src/manifest.cc
    src/io_engine.cc
    src/compaction.cc
    src/iterator.cc
    src/db.cc
    src/c_api.cc
)

add_library(aetherlsm_obj OBJECT ${AETHER_CORE_SOURCES})
set_target_properties(aetherlsm_obj PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(aetherlsm_obj PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${LZ4_INCLUDE_DIRS}
    ${ZSTD_INCLUDE_DIRS}
)
target_compile_options(aetherlsm_obj PRIVATE ${AETHER_WARN_FLAGS})
if(URING_FOUND)
    target_compile_definitions(aetherlsm_obj PUBLIC AETHER_HAS_IO_URING=1)
    target_include_directories(aetherlsm_obj PUBLIC ${URING_INCLUDE_DIRS})
endif()

add_library(aetherlsm STATIC $<TARGET_OBJECTS:aetherlsm_obj>)
target_include_directories(aetherlsm PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${LZ4_INCLUDE_DIRS}
    ${ZSTD_INCLUDE_DIRS}
)
target_link_libraries(aetherlsm PUBLIC
    Threads::Threads
    OpenSSL::Crypto
    ${LZ4_LIBRARIES}
    ${ZSTD_LIBRARIES}
)
if(URING_FOUND)
    target_compile_definitions(aetherlsm PUBLIC AETHER_HAS_IO_URING=1)
    target_include_directories(aetherlsm PUBLIC ${URING_INCLUDE_DIRS})
    target_link_libraries(aetherlsm PUBLIC ${URING_LIBRARIES})
endif()

# Shared library libaetherlsm.so for Python, Ruby, Go, and Rust FFI clients
add_library(aetherlsm_shared SHARED $<TARGET_OBJECTS:aetherlsm_obj>)
set_target_properties(aetherlsm_shared PROPERTIES
    OUTPUT_NAME aetherlsm
    VERSION 5.1.0
    SOVERSION 5
)
target_include_directories(aetherlsm_shared PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${LZ4_INCLUDE_DIRS}
    ${ZSTD_INCLUDE_DIRS}
)
target_link_libraries(aetherlsm_shared PUBLIC
    Threads::Threads
    OpenSSL::Crypto
    ${LZ4_LIBRARIES}
    ${ZSTD_LIBRARIES}
)
if(URING_FOUND)
    target_compile_definitions(aetherlsm_shared PUBLIC AETHER_HAS_IO_URING=1)
    target_include_directories(aetherlsm_shared PUBLIC ${URING_INCLUDE_DIRS})
    target_link_libraries(aetherlsm_shared PUBLIC ${URING_LIBRARIES})
endif()

# Unit, Integration, C FFI & S3 E2E Tests
add_executable(test_unit tests/test_unit.cc)
target_link_libraries(test_unit PRIVATE aetherlsm)

add_executable(test_integration tests/test_integration.cc)
target_link_libraries(test_integration PRIVATE aetherlsm)

add_executable(test_s3_e2e tests/test_s3_e2e.cc)
target_link_libraries(test_s3_e2e PRIVATE aetherlsm)

add_executable(test_c_api tests/test_c_api.c)
set_target_properties(test_c_api PROPERTIES C_STANDARD 11 C_STANDARD_REQUIRED ON)
target_compile_options(test_c_api PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(test_c_api PRIVATE aetherlsm_shared)

# Industry Benchmarks (vs RocksDB, LevelDB, LMDB)
find_library(ROCKSDB_LIB rocksdb)
find_library(LEVELDB_LIB leveldb)
find_library(LMDB_LIB lmdb)

add_executable(bench_industry bench/bench_industry.cc)
target_link_libraries(bench_industry PRIVATE aetherlsm)
if(ROCKSDB_LIB)
    target_compile_definitions(bench_industry PRIVATE AETHER_HAS_ROCKSDB=1)
    target_link_libraries(bench_industry PRIVATE ${ROCKSDB_LIB} snappy bz2 z)
endif()
if(LEVELDB_LIB)
    target_compile_definitions(bench_industry PRIVATE AETHER_HAS_LEVELDB=1)
    target_link_libraries(bench_industry PRIVATE ${LEVELDB_LIB})
endif()
if(LMDB_LIB)
    target_compile_definitions(bench_industry PRIVATE AETHER_HAS_LMDB=1)
    target_link_libraries(bench_industry PRIVATE ${LMDB_LIB})
endif()

# Extreme Hill-Climbing Gauntlet Benchmark
add_executable(bench_gauntlet bench/bench_gauntlet.cc)
target_link_libraries(bench_gauntlet PRIVATE aetherlsm)
if(ROCKSDB_LIB)
    target_compile_definitions(bench_gauntlet PRIVATE AETHER_HAS_ROCKSDB=1)
    target_link_libraries(bench_gauntlet PRIVATE ${ROCKSDB_LIB} snappy bz2 z)
endif()
if(LEVELDB_LIB)
    target_compile_definitions(bench_gauntlet PRIVATE AETHER_HAS_LEVELDB=1)
    target_link_libraries(bench_gauntlet PRIVATE ${LEVELDB_LIB})
endif()
if(LMDB_LIB)
    target_compile_definitions(bench_gauntlet PRIVATE AETHER_HAS_LMDB=1)
    target_link_libraries(bench_gauntlet PRIVATE ${LMDB_LIB})
endif()

# Runnable Usage Examples
if(AETHER_BUILD_EXAMPLES)
    add_executable(example_basic_usage examples/basic_usage.cc)
    target_compile_options(example_basic_usage PRIVATE ${AETHER_WARN_FLAGS})
    target_link_libraries(example_basic_usage PRIVATE aetherlsm)

    add_executable(example_rollups_and_merge examples/rollups_and_merge.cc)
    target_compile_options(example_rollups_and_merge PRIVATE ${AETHER_WARN_FLAGS})
    target_link_libraries(example_rollups_and_merge PRIVATE aetherlsm)

    add_executable(example_s3_infinite_storage examples/s3_infinite_storage.cc)
    target_compile_options(example_s3_infinite_storage PRIVATE ${AETHER_WARN_FLAGS})
    target_link_libraries(example_s3_infinite_storage PRIVATE aetherlsm)
endif()
