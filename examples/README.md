# AetherLSM Runnable Examples

Every example below is built automatically when `AETHER_BUILD_EXAMPLES=ON` (default).

| Example | Source | Topics Covered |
|---|---|---|
| `example_basic_usage` | [`basic_usage.cc`](basic_usage.cc) | `Open`/`Close`, `Put`/`Get`/`Delete`, atomic `WriteBatch` with `sync`, `MultiGet`, MVCC `Snapshot`, `DBIterator` prefix scan, `DeleteRange` (GLORAN), `Flush`, and `Metrics` |
| `example_rollups_and_merge` | [`rollups_and_merge.cc`](rollups_and_merge.cc) | `Int64AddMergeOperator`, `StatsRollupMergeOperator` + `TimeBucketRollupPolicy` 1s→60s compaction downsampling, and custom `MergeOperator` (`MaxInt64MergeOperator`) |
| `example_s3_infinite_storage` | [`s3_infinite_storage.cc`](s3_infinite_storage.cc) | Embedded `LocalS3Server` (HTTP/1.1 + AWS SigV4), `S3Config` + `local_cache_budget_bytes`, `EvictAllLocalSstsToS3()`, cold HTTP `206` range fault-in, and full cold-start recovery after local disk wipe |

## Build & Run

```bash
cmake -S .. -B ../build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build ../build --target example_basic_usage example_rollups_and_merge example_s3_infinite_storage -j$(nproc)

../build/example_basic_usage
../build/example_rollups_and_merge
../build/example_s3_infinite_storage
```
