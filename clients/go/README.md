# AetherLSM Go Client

Idiomatic, race-free Go `cgo` bindings for **AetherLSM**, with standard `errors.Is` sentinel errors, `MultiGet` C-arena batching (`cgocheck=2` compliant), MVCC snapshots, merge/rollup helpers, and S3 tiering.

## Prerequisites

Build `libaetherlsm.so` from the repository root:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target aetherlsm_shared -j$(nproc)
```

## Quick Usage

```go
package main

import (
    "errors"
    "fmt"
    aether "github.com/alexandernicholson/aetherlsm/clients/go"
)

func main() {
    opts := aether.DefaultOptions()
    opts.BlockCacheBytes = 64 * 1024 * 1024

    db, err := aether.Open("/tmp/my_go_db", &opts)
    if err != nil {
        panic(err)
    }
    defer db.Close()

    _ = db.Put([]byte("user:1"), []byte("Alice"), nil)
    val, err := db.Get([]byte("user:1"), nil)
    if errors.Is(err, aether.ErrNotFound) {
        fmt.Println("not found")
    } else if err == nil {
        fmt.Printf("user:1 => %s\n", val)
    }
}
```

## Run Tests (with Go Race Detector) & Sample App

```bash
cd clients/go
go test -v -race ./...
go run ./examples/kv_service
```
