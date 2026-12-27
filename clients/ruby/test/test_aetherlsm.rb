# frozen_string_literal: true

require "minitest/autorun"
require "tmpdir"
require "fileutils"
require_relative "../lib/aetherlsm"

class TestAetherLSMRuby < Minitest::Test
  def setup
    @tmpdir = Dir.mktmpdir("aether_rb_test_")
  end

  def teardown
    FileUtils.rm_rf(@tmpdir)
  end

  def test_version_and_invalid_options
    assert_equal "5.1.0", AetherLSM::DB.version
    bad = AetherLSM::Options.new(max_levels: 1)
    assert_raises(AetherLSM::InvalidArgumentError) do
      AetherLSM::DB.open(File.join(@tmpdir, "bad"), bad)
    end
  end

  def test_crud_binary_batch_multiget_snapshot_and_delete_range
    opts = AetherLSM::Options.new(memtable_size_bytes: 1024 * 1024, block_cache_bytes: 4 * 1024 * 1024)
    AetherLSM::DB.open(File.join(@tmpdir, "db"), opts) do |db|
      bin_k = "bin\x00key\x01".b
      bin_v = "val\x00\xff\x02".b
      db[bin_k] = bin_v
      db["empty_val"] = ""
      assert_equal bin_v, db[bin_k]
      assert_equal "".b, db["empty_val"]
      assert_nil db["missing_key"]

      # Iterator returns nil when invalid vs "".b when valid with empty value
      db.iterator do |eit|
        assert_nil eit.key
        assert_nil eit.value
        eit.seek("empty_val")
        assert eit.valid?
        assert_equal "empty_val".b, eit.key
        assert_equal "".b, eit.value
      end

      AetherLSM::WriteBatch.new do |wb|
        wb.put("item:1", "Keyboard").put("item:2", "Mouse").put("item:3", "Monitor")
        wb.put("tmp:a", "1").put("tmp:b", "2")
        assert_equal 5, wb.size
        db.write(wb, AetherLSM::WriteOptions.new(sync: true))
        wb.clear
        assert_equal 0, wb.size
        wb.delete_range("tmp:", "tmp;")
        db.write(wb)
      end
      assert_nil db["tmp:a"]
      assert_nil db["tmp:b"]

      # Exercise GC.compact safety around multi_get with short embedded T_STRINGs
      GC.compact if GC.respond_to?(:compact)
      vals = db.multi_get(["item:1", "missing", "item:3", bin_k, "empty_val"])
      assert_equal ["Keyboard".b, nil, "Monitor".b, bin_v, "".b], vals

      db.snapshot do |snap|
        db.put("item:1", "Mechanical Keyboard")
        db.delete("item:2")
        assert_equal "Keyboard".b, db.get("item:1", snap.read_options)
        assert_equal "Mouse".b, db.get("item:2", snap.read_options)
        assert_equal "Mechanical Keyboard".b, db.get("item:1")
        assert_nil db.get("item:2")

        items = db.iterator(snap.read_options) { |it| it.each_prefix("item:").to_a }
        assert_equal [
          ["item:1".b, "Keyboard".b],
          ["item:2".b, "Mouse".b],
          ["item:3".b, "Monitor".b]
        ], items
      end

      db.delete_range("item:1", "item:3")
      assert_nil db["item:1"]
      db["item:1"] = "Reborn"
      assert_equal "Reborn".b, db["item:1"]

      db.flush
      m = db.metrics
      assert_operator m.total_puts, :>, 0
      assert_operator m.total_gets, :>, 0
      assert_operator m.range_deletes, :>=, 1
    end
  end

  def test_merge_string_append_and_time_bucket_rollup
    c_opts = AetherLSM::Options.new(merge_operator: AetherLSM::MergeOperatorKind::INT64_ADD)
    AetherLSM::DB.open(File.join(@tmpdir, "cnt"), c_opts) do |db|
      db.merge("stock:sku1", AetherLSM.encode_int64(100))
      db.merge("stock:sku1", AetherLSM.encode_int64(-15))
      db.merge("stock:sku1", AetherLSM.encode_int64(5))
      assert_equal 90, AetherLSM.decode_int64(db.get("stock:sku1"))
    end

    s_opts = AetherLSM::Options.new(
      merge_operator: AetherLSM::MergeOperatorKind::STRING_APPEND,
      string_append_delim: "|"
    )
    AetherLSM::DB.open(File.join(@tmpdir, "strapp"), s_opts) do |db|
      db.put("tags", "a")
      db.merge("tags", "b")
      db.merge("tags", "c")
      assert_equal "a|b|c".b, db.get("tags")
    end

    r_opts = AetherLSM::Options.new(
      memtable_size_bytes: 256 * 1024,
      merge_operator: AetherLSM::MergeOperatorKind::STATS_ROLLUP,
      time_bucket_rollup: AetherLSM::TimeBucketRollup.new(min_level: 1, bucket_size: 60, sep: ":")
    )
    AetherLSM::DB.open(File.join(@tmpdir, "rollup"), r_opts) do |db|
      120.times do |i|
        ts = 1_700_000_040 + i
        v = 10 + (i % 60)
        db.merge(format("cpu:rb:%020d", ts), AetherLSM::Stats.new(1, v, v, v).encode)
      end
      db.compact_all

      rows = db.iterator { |it| it.map { |k, v| [k, AetherLSM::Stats.decode(v)] } }
      assert_equal 2, rows.size
      rows.each do |_k, agg|
        assert_equal 60, agg.count
        assert_equal 10, agg.min_val
        assert_equal 69, agg.max_val
      end
    end
  end

  def test_s3_infinite_storage_and_cold_recovery
    s3_dir = File.join(@tmpdir, "s3_store")
    db_dir = File.join(@tmpdir, "s3_local")

    AetherLSM::LocalS3Server.open(s3_dir, access_key: "rbkey", secret_key: "rbsecret") do |s3|
      opts = AetherLSM::Options.new(
        memtable_size_bytes: 256 * 1024,
        target_file_size_base: 256 * 1024,
        block_cache_bytes: 1024 * 1024,
        s3: AetherLSM::S3Config.new(
          enabled: true,
          endpoint: s3.endpoint,
          bucket: "rb-bucket",
          prefix: "rb-test/",
          region: "us-east-1",
          access_key: "rbkey",
          secret_key: "rbsecret",
          local_cache_budget_bytes: 128 * 1024,
          sync_upload: true,
          range_prefetch_blocks: 4
        )
      )

      AetherLSM::DB.open(db_dir, opts) do |db|
        2000.times { |i| db.put(format("rb:%06d", i), format("ruby_payload_%06d", i)) }
        db.compact_all
        db.evict_all_local_ssts_to_s3
        assert_equal 0, db.metrics.local_cached_sst_bytes

        ranges_before = s3.range_read_count
        assert_equal "ruby_payload_001024".b, db.get("rb:001024")
        assert_operator s3.range_read_count, :>, ranges_before
      end

      FileUtils.rm_rf(db_dir)
      AetherLSM::DB.open(db_dir, opts) do |recovered|
        assert_equal 0, recovered.metrics.local_cached_sst_bytes
        assert_equal "ruby_payload_000000".b, recovered.get("rb:000000")
        assert_equal "ruby_payload_001999".b, recovered.get("rb:001999")
      end
    end
  end

  def test_multithreaded_concurrent_close_and_gc_safety
    db = AetherLSM::DB.open(File.join(@tmpdir, "gc_safe"))
    db.put("a", "1")
    db.put("b", "2")
    snap = db.snapshot
    it = db.iterator(snap.read_options)
    it.seek_to_first

    unexpected = []
    threads = 3.times.map do |tid|
      Thread.new do
        200.times do |i|
          db.put("mt:#{tid}:#{i}", "v#{i}")
          db.get("a")
        end
      rescue AetherLSM::ClosedError
        # Expected once main thread closes db
      rescue StandardError => e
        unexpected << e
      end
    end

    sleep 0.005
    db.close
    db.close # Idempotent double-close
    threads.each(&:join)
    assert_empty unexpected

    assert_raises(AetherLSM::ClosedError) { db.get("a") }
    assert_raises(AetherLSM::ClosedError) { db.metrics }

    # Snapshot + iterator still work safely after DB close!
    assert it.valid?
    assert_equal "a".b, it.key
    it.next_entry
    assert it.valid?
    assert_equal "b".b, it.key
    it.close
    snap.release

    srv = AetherLSM::LocalS3Server.new(File.join(@tmpdir, "s3_closed"))
    srv.close
    assert_raises(AetherLSM::ClosedError) { srv.start }
  end
end
