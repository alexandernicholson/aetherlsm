# AetherLSM Rust Client

Safe, zero-dependency Rust client crate for **AetherLSM** with `Send + Sync` `AetherDB`, borrow-checked `Snapshot<'db>` and zero-copy `DbIterator<'db>`, atomic `WriteBatch`, `MultiGet`, merge/rollup operators, and S3 infinite storage.

## Prerequisites

Build `libaetherlsm.so` from the repository root:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target aetherlsm_shared -j$(nproc)
```

Optionally override the library directory with `AETHERLSM_LIB_DIR=/path/to/lib/dir`.

## Quick Usage

```rust
use aetherlsm::{AetherDB, Options, ReadOptions, WriteBatch, WriteOptions};

fn main() -> aetherlsm::Result<()> {
    let opts = Options {
        block_cache_bytes: 64 * 1024 * 1024,
        ..Options::default()
    };
    let db = AetherDB::open("/tmp/my_rust_db", &opts)?;

    db.put("user:1", "Alice")?;
    println!("{:?}", db.get("user:1")?);

    let mut wb = WriteBatch::new();
    wb.put("user:2", "Bob").put("user:3", "Charlie");
    db.write_opt(&wb, WriteOptions { sync: true, disable_wal: false })?;

    let mut it = db.iterator(ReadOptions::default())?;
    for (k, v) in it.collect_prefix("user:") {
        println!("{} => {}", String::from_utf8_lossy(&k), String::from_utf8_lossy(&v));
    }

    db.close()
}
```

## Run Tests & Sample App

```bash
cd clients/rust
cargo test
cargo run --example s3_analytics
```
