# AetherLSM Ruby Client

Zero-dependency Ruby 3.0+ client for **AetherLSM** powered by Ruby's standard-library `Fiddle` FFI, with block-scoped resource management and `Enumerable` range iterators.

## Prerequisites

Build `libaetherlsm.so` from the repository root:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target aetherlsm_shared -j$(nproc)
```

Optionally point to a custom shared library via `AETHERLSM_LIB=/path/to/libaetherlsm.so`.

## Quick Usage

```ruby
require "aetherlsm"

opts = AetherLSM::Options.new(block_cache_bytes: 64 * 1024 * 1024)
AetherLSM::DB.open("/tmp/my_ruby_db", opts) do |db|
  db["user:1"] = "Alice"
  puts db["user:1"] # => "Alice"

  AetherLSM::WriteBatch.new do |wb|
    wb.put("user:2", "Bob").put("user:3", "Charlie")
    db.write(wb, AetherLSM::WriteOptions.new(sync: true))
  end

  p db.multi_get(["user:1", "user:2", "missing"]) # => ["Alice", "Bob", nil]

  db.iterator do |it|
    it.each_prefix("user:") { |k, v| puts "#{k} => #{v}" }
  end
end
```

## Run Tests & Sample App

```bash
ruby -Iclients/ruby/lib clients/ruby/test/test_aetherlsm.rb
ruby -Iclients/ruby/lib clients/ruby/examples/catalog_app.rb
```

> **Concurrency Note**: Standard Ruby `Fiddle` FFI calls execute under the CRuby GVL, while `AetherLSM::DB` guards concurrent `close()` calls via an internal RW-gate. For high-throughput Ruby workloads, prefer `WriteBatch` and `multi_get` to amortize FFI crossings.
