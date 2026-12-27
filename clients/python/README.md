# AetherLSM Python Client

Zero-dependency Python 3.10+ client for **AetherLSM** powered by `ctypes` (automatically releases the Python GIL on every C++23 engine call).

## Prerequisites

Build `libaetherlsm.so` from the repository root:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target aetherlsm_shared -j$(nproc)
```

Optionally point to a custom shared-library path via `AETHERLSM_LIB=/path/to/libaetherlsm.so`.

## Quick Usage

```python
from aetherlsm import AetherDB, Options, WriteBatch, WriteOptions

with AetherDB.open("/tmp/my_py_db", Options(block_cache_bytes=64 * 1024 * 1024)) as db:
    db.put("user:1", "Alice")
    print(db.get("user:1"))  # b'Alice'

    with WriteBatch() as wb:
        wb.put("user:2", "Bob").put("user:3", "Charlie")
        db.write(wb, WriteOptions(sync=True))

    print(db.multi_get(["user:1", "user:2", "missing"]))  # [b'Alice', b'Bob', None]

    with db.iterator() as it:
        for k, v in it.items(prefix="user:"):
            print(k, v)
```

## Run Tests & Sample App

```bash
PYTHONPATH=clients/python python3 -m unittest discover -s clients/python/tests -v
PYTHONPATH=clients/python python3 clients/python/examples/telemetry_app.py
```
