#!/usr/bin/env ruby
# frozen_string_literal: true

# Sample Ruby App: Multi-Tenant E-Commerce Catalog, Atomic Checkout, Inventory Counters & S3 Archival.
#
# Demonstrates:
#   - Int64AddMergeOperator for O(1) lock-free inventory stock counters
#   - Atomic WriteBatch for order placement + inventory decrement
#   - MultiGet for instant shopping cart hydration
#   - Enumerable prefix scans for category browsing
#   - MVCC snapshots for consistent invoice generation during live stock updates
#   - GLORAN O(1) DeleteRange for instant multi-tenant offboarding
#   - S3 infinite-storage archival and cold-start recovery

require "json"
require "tmpdir"
require "fileutils"
require_relative "../lib/aetherlsm"

workdir = Dir.mktmpdir("aether_rb_catalog_")
s3_dir  = File.join(workdir, "s3_store")
db_dir  = File.join(workdir, "local_cache")

begin
  AetherLSM::LocalS3Server.open(s3_dir, access_key: "shop-key", secret_key: "shop-secret") do |s3|
    puts "[1] Started S3 server at #{s3.endpoint}"

    opts = AetherLSM::Options.new(
      memtable_size_bytes: 512 * 1024,
      block_cache_bytes: 4 * 1024 * 1024,
      merge_operator: AetherLSM::MergeOperatorKind::INT64_ADD,
      s3: AetherLSM::S3Config.new(
        enabled: true,
        endpoint: s3.endpoint,
        bucket: "commerce-catalog",
        prefix: "prod/",
        access_key: "shop-key",
        secret_key: "shop-secret",
        local_cache_budget_bytes: 256 * 1024,
        sync_upload: true
      )
    )

    AetherLSM::DB.open(db_dir, opts) do |db|
      # 1. Seed two tenants' product catalogs and initial inventory counters atomically
      AetherLSM::WriteBatch.new do |wb|
        wb.put("tenant:acme:sku:KB-1", JSON.generate(name: "Split Mech Keyboard", price_cents: 18_900))
        wb.put("tenant:acme:sku:MS-2", JSON.generate(name: "Ergonomic Mouse", price_cents: 8_900))
        wb.put("tenant:acme:sku:MN-3", JSON.generate(name: "4K IPS Monitor", price_cents: 42_900))
        wb.merge("inv:acme:KB-1", AetherLSM.encode_int64(50))
        wb.merge("inv:acme:MS-2", AetherLSM.encode_int64(120))
        wb.merge("inv:acme:MN-3", AetherLSM.encode_int64(30))

        wb.put("tenant:legacy:sku:OLD-1", JSON.generate(name: "Discontinued Widget", price_cents: 999))
        wb.put("tenant:legacy:sku:OLD-2", JSON.generate(name: "Archive Gadget", price_cents: 1999))
        db.write(wb, AetherLSM::WriteOptions.new(sync: true))
      end
      puts "[2] Seeded multi-tenant catalog and inventory counters"

      # 2. Hydrate a shopping cart in a single MultiGet FFI call
      cart_skus = %w[tenant:acme:sku:KB-1 tenant:acme:sku:MN-3 tenant:acme:sku:MISSING]
      cart_items = db.multi_get(cart_skus)
      puts "[3] Cart MultiGet hydration:"
      cart_skus.zip(cart_items).each do |sku, payload|
        if payload
          item = JSON.parse(payload)
          puts "    #{sku} => #{item['name']} ($#{format('%.2f', item['price_cents'] / 100.0)})"
        else
          puts "    #{sku} => <unavailable>"
        end
      end

      # 3. Take an MVCC snapshot for consistent invoicing while a concurrent checkout decrements stock
      db.snapshot do |invoice_snap|
        AetherLSM::WriteBatch.new do |checkout|
          checkout.put("order:acme:1001", JSON.generate(items: { "KB-1" => 2, "MN-3" => 1 }, status: "paid"))
          checkout.merge("inv:acme:KB-1", AetherLSM.encode_int64(-2))
          checkout.merge("inv:acme:MN-3", AetherLSM.encode_int64(-1))
          db.write(checkout, AetherLSM::WriteOptions.new(sync: true))
        end

        snap_stock = AetherLSM.decode_int64(db.get("inv:acme:KB-1", invoice_snap.read_options))
        live_stock = AetherLSM.decode_int64(db.get("inv:acme:KB-1"))
        puts "[4] Snapshot isolation: KB-1 stock at snapshot=#{snap_stock}, after checkout=#{live_stock}"
        raise "Expected snapshot stock 50" unless snap_stock == 50
        raise "Expected live stock 48" unless live_stock == 48
      end

      # 4. Browse tenant:acme catalog using Ruby Enumerable prefix scan
      acme_products = db.iterator { |it| it.each_prefix("tenant:acme:sku:").map { |k, v| [k, JSON.parse(v)["name"]] } }
      puts "[5] Enumerable prefix scan found #{acme_products.size} ACME SKUs: #{acme_products.map(&:last).join(', ')}"

      # 5. Offboard tenant:legacy in O(1) via GLORAN DeleteRange
      db.delete_range("tenant:legacy:", "tenant:legacy;")
      raise "Legacy SKU should be deleted" unless db.get("tenant:legacy:sku:OLD-1").nil?

      puts "[6] Offboarded tenant:legacy in O(1) via DeleteRange"

      # 6. Flush & compact to S3, then evict all local SSTs
      db.compact_all
      evicted = db.evict_all_local_ssts_to_s3
      puts "[7] Tiered to S3 (uploads=#{db.metrics.s3_uploads}, evicted=#{evicted})"
    end

    # 7. Wipe local disk and verify cold-start recovery directly from S3
    FileUtils.rm_rf(db_dir)
    AetherLSM::DB.open(db_dir, opts) do |recovered|
      kb_stock = AetherLSM.decode_int64(recovered.get("inv:acme:KB-1"))
      order = JSON.parse(recovered.get("order:acme:1001"))
      raise "Expected recovered stock 48" unless kb_stock == 48
      raise "Expected paid order" unless order["status"] == "paid"

      puts "[8] Cold-start S3 recovery verified: KB-1 stock=#{kb_stock}, order:1001=#{order['status']}, S3 range reads=#{s3.range_read_count}"
    end
  end
ensure
  FileUtils.rm_rf(workdir)
end
