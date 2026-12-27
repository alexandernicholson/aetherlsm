# AetherLSM Multi-Language Client Libraries

Official zero-dependency client libraries for **Python**, **Ruby**, **Go**, and **Rust**, all backed by AetherLSM's ABI-stable C11 FFI layer ([`include/aether/c_api.h`](../include/aether/c_api.h), `libaetherlsm.so.5.1.0`).

## Build the Shared Library First

From the repository root:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target aetherlsm aetherlsm_shared test_c_api -j$(nproc)
./build/test_c_api
```

## Available Clients & Sample Apps

| Language | Binding Layer | Key Features | Test Command | Sample Application |
|---|---|---|---|---|
| **Python** ([`python/`](python/)) | `ctypes.CDLL` (GIL-releasing, `c_void_p` binary slices, TLS scratch) | Context managers, RW-gate concurrent-close safety, typed dataclasses, `ClosedError`/`FencedError` hierarchy | `PYTHONPATH=clients/python python3 -m unittest discover -s clients/python/tests -v` | [`telemetry_app.py`](python/examples/telemetry_app.py) — 1s→60s telemetry rollups & S3 archival/recovery |
| **Ruby** ([`ruby/`](ruby/)) | `Fiddle` stdlib (TLS scratch, C-arena `GC.compact`-safe `multi_get`) | Block-scoped handles, `Enumerable` range iterators, RW-gate concurrent-close safety, `aetherlsm.gemspec` | `ruby -Iclients/ruby/lib clients/ruby/test/test_aetherlsm.rb` | [`catalog_app.rb`](ruby/examples/catalog_app.rb) — Multi-tenant e-commerce catalog, inventory counters, GLORAN tenant offboarding & S3 recovery |
| **Go** ([`go/`](go/)) | `cgo` (64-sharded atomic read guards, single-slab pure-Go `MultiGet`) | Sentinel `errors.Is`, zero-copy `KeyView`/`ValueView`/`ValidForPrefix`, stack C options, `-race` verified | `cd clients/go && go test -v -race ./...` | [`examples/kv_service/main.go`](go/examples/kv_service/main.go) — Concurrent 4-goroutine session/feature-flag KV store with S3 node failover |
| **Rust** ([`rust/`](rust/)) | `extern "C"` (`build.rs` rpath, zero crates.io deps) | `Send + Sync` `AetherDB`, borrow-checked `Snapshot<'db>` & zero-copy `DbIterator<'db>`, `std::iter::Iterator` adapters, zero-`DupString` `get_into` | `cd clients/rust && cargo test` | [`examples/s3_analytics.rs`](rust/examples/s3_analytics.rs) — Multi-threaded `Arc<AetherDB>` RPC analytics with 60s rollups & infinite S3 archive |

## Feature Parity Matrix

Every client library exposes the full production feature set of AetherLSM v5.1:
- Binary-safe keys & values (including embedded `\0` bytes and empty values)
- Point `Put`, `Get`, `Delete`, `Merge`, `DeleteRange` (GLORAN)
- Atomic `WriteBatch` (`Put`, `Delete`, `Merge`, `DeleteRange`, `Clear`)
- Batched `MultiGet` under a single pinned `SuperVersion`
- Consistent MVCC `Snapshot`s and ordered prefix/range `Iterator`s
- Built-in merge operators (`Int64Add`, `StatsRollup`, `StringAppend`) + `TimeBucketRollup` compaction downsampling
- Infinite S3 storage (`S3Config`, `local_cache_budget_bytes`, `EvictAllLocalSSTsToS3`, cold-start recovery) + embedded `LocalS3Server`
- Live engine `Metrics` and per-level file counts
