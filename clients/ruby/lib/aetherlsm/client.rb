# frozen_string_literal: true

require_relative "ffi"

module AetherLSM
  class Error < StandardError
    attr_reader :code

    def initialize(code, message = nil)
      @code = code
      super(message && !message.empty? ? message : "AetherLSM error code #{code}")
    end
  end

  class CorruptionError < Error; end
  class IOError < Error; end
  class InvalidArgumentError < Error; end
  class AlreadyExistsError < Error; end
  class BusyError < Error; end
  class NetworkError < Error; end
  class FencedError < Error; end
  class InternalError < Error; end
  class ClosedError < Error; end

  ERROR_CLASSES = {
    StatusCode::CORRUPTION       => CorruptionError,
    StatusCode::IO_ERROR         => IOError,
    StatusCode::INVALID_ARGUMENT => InvalidArgumentError,
    StatusCode::ALREADY_EXISTS   => AlreadyExistsError,
    StatusCode::BUSY             => BusyError,
    StatusCode::NETWORK_ERROR    => NetworkError,
    StatusCode::FENCED           => FencedError,
    StatusCode::INTERNAL_ERROR   => InternalError
  }.freeze

  def self.raise_for_status(code, err_out_buf)
    return if code == StatusCode::OK

    err_ptr = FFI.read_ptr(err_out_buf)
    msg = FFI.take_c_string(err_ptr)
    klass = ERROR_CLASSES[code] || Error
    raise klass.new(code, msg)
  end

  def self.encode_int64(value)
    [value].pack("q<")
  end

  def self.decode_int64(bytes)
    bin = FFI.to_bin(bytes)
    raise ArgumentError, "Expected 8-byte int64 payload, got #{bin.bytesize}" unless bin.bytesize == 8

    bin.unpack1("q<")
  end

  Stats = Struct.new(:count, :sum, :min_val, :max_val, keyword_init: false) do
    def encode
      [count, sum, min_val, max_val].pack("q<4")
    end

    def self.decode(bytes)
      bin = FFI.to_bin(bytes)
      raise ArgumentError, "Expected 32-byte Stats payload, got #{bin.bytesize}" unless bin.bytesize == 32

      new(*bin.unpack("q<4"))
    end
  end

  S3Config = Struct.new(
    :enabled, :endpoint, :bucket, :prefix, :region, :access_key, :secret_key,
    :local_cache_budget_bytes, :sync_upload, :range_prefetch_blocks,
    keyword_init: true
  ) do
    def initialize(
      enabled: false,
      endpoint: "http://127.0.0.1:9000",
      bucket: "aether-lsm",
      prefix: "db/",
      region: "us-east-1",
      access_key: "aetheradmin",
      secret_key: "aethersecret",
      local_cache_budget_bytes: 0,
      sync_upload: true,
      range_prefetch_blocks: 4
    )
      super
    end
  end

  TimeBucketRollup = Struct.new(:min_level, :bucket_size, :sep, keyword_init: true) do
    def initialize(min_level: 1, bucket_size: 60, sep: ":")
      super
    end
  end

  Options = Struct.new(
    :memtable_size_bytes, :max_immutable_memtables, :block_size_bytes,
    :target_file_size_base, :l1_max_bytes, :level_size_multiplier, :max_levels,
    :l0_compaction_trigger, :l0_slowdown_trigger, :l0_stop_trigger,
    :bloom_bits_per_key_l0, :bloom_bits_per_key_l1, :use_ribbon_l2_plus, :ribbon_fp_bits,
    :block_cache_bytes, :l0_compression, :l1_compression, :deep_compression,
    :enable_wal, :buffered_wal, :sync_wal, :use_mmap_reads, :use_io_uring, :verify_checksums,
    :max_flush_threads, :max_compaction_threads, :enable_background_compaction,
    :merge_operator, :string_append_delim, :time_bucket_rollup, :s3,
    keyword_init: true
  ) do
    def initialize(
      memtable_size_bytes: 64 * 1024 * 1024,
      max_immutable_memtables: 4,
      block_size_bytes: 4096,
      target_file_size_base: 64 * 1024 * 1024,
      l1_max_bytes: 256 * 1024 * 1024,
      level_size_multiplier: 10,
      max_levels: 7,
      l0_compaction_trigger: 4,
      l0_slowdown_trigger: 16,
      l0_stop_trigger: 32,
      bloom_bits_per_key_l0: 14,
      bloom_bits_per_key_l1: 10,
      use_ribbon_l2_plus: true,
      ribbon_fp_bits: 8,
      block_cache_bytes: 128 * 1024 * 1024,
      l0_compression: Compression::NONE,
      l1_compression: Compression::LZ4,
      deep_compression: Compression::ZSTD,
      enable_wal: true,
      buffered_wal: false,
      sync_wal: false,
      use_mmap_reads: true,
      use_io_uring: true,
      verify_checksums: true,
      max_flush_threads: 1,
      max_compaction_threads: 2,
      enable_background_compaction: true,
      merge_operator: MergeOperatorKind::NONE,
      string_append_delim: ",",
      time_bucket_rollup: nil,
      s3: S3Config.new
    )
      super
    end

    def to_c_options
      ptr = FFI.aether_options_create
      raise NoMemoryError, "Failed to allocate aether_options_t" if ptr.null?

      begin
        FFI.aether_options_set_memtable_size_bytes(ptr, memtable_size_bytes)
        FFI.aether_options_set_max_immutable_memtables(ptr, max_immutable_memtables)
        FFI.aether_options_set_block_size_bytes(ptr, block_size_bytes)
        FFI.aether_options_set_target_file_size_base(ptr, target_file_size_base)
        FFI.aether_options_set_l1_max_bytes(ptr, l1_max_bytes)
        FFI.aether_options_set_level_size_multiplier(ptr, level_size_multiplier)
        FFI.aether_options_set_max_levels(ptr, max_levels)
        FFI.aether_options_set_l0_triggers(ptr, l0_compaction_trigger, l0_slowdown_trigger, l0_stop_trigger)
        FFI.aether_options_set_bloom_bits_per_key(ptr, bloom_bits_per_key_l0, bloom_bits_per_key_l1)
        FFI.aether_options_set_ribbon(ptr, use_ribbon_l2_plus ? 1 : 0, ribbon_fp_bits)
        FFI.aether_options_set_block_cache_bytes(ptr, block_cache_bytes)
        FFI.aether_options_set_compression(ptr, l0_compression, l1_compression, deep_compression)
        FFI.aether_options_set_wal(ptr, enable_wal ? 1 : 0, buffered_wal ? 1 : 0, sync_wal ? 1 : 0)
        FFI.aether_options_set_io(ptr, use_mmap_reads ? 1 : 0, use_io_uring ? 1 : 0, verify_checksums ? 1 : 0)
        FFI.aether_options_set_background_threads(
          ptr, max_flush_threads, max_compaction_threads, enable_background_compaction ? 1 : 0
        )
        delim_str = string_append_delim.to_s
        delim_ord = delim_str.empty? ? ",".getbyte(0) : delim_str.getbyte(0)
        FFI.aether_options_set_merge_operator(ptr, merge_operator, delim_ord)
        if time_bucket_rollup
          sep_str = time_bucket_rollup.sep.to_s
          sep_ord = sep_str.empty? ? ":".getbyte(0) : sep_str.getbyte(0)
          FFI.aether_options_set_time_bucket_rollup(
            ptr, time_bucket_rollup.min_level, time_bucket_rollup.bucket_size, sep_ord
          )
        else
          FFI.aether_options_clear_rollup_policy(ptr)
        end

        cfg = s3 || S3Config.new
        FFI.aether_options_set_s3(
          ptr,
          cfg.enabled ? 1 : 0,
          cfg.endpoint.to_s,
          cfg.bucket.to_s,
          cfg.prefix.to_s,
          cfg.region.to_s,
          cfg.access_key.to_s,
          cfg.secret_key.to_s,
          cfg.local_cache_budget_bytes,
          cfg.sync_upload ? 1 : 0,
          cfg.range_prefetch_blocks
        )
        ptr
      rescue StandardError
        FFI.aether_options_destroy(ptr)
        raise
      end
    end
  end

  WriteOptions = Struct.new(:sync, :disable_wal, keyword_init: true) do
    def initialize(sync: false, disable_wal: false)
      super
      @c_cache = nil
      @c_sig = nil
    end

    def to_c
      sig = [sync ? 1 : 0, disable_wal ? 1 : 0]
      if @c_cache && @c_sig == sig
        return @c_cache
      end

      c = FFI::CWriteOptions.malloc(Fiddle::RUBY_FREE)
      c.sync = sig[0]
      c.disable_wal = sig[1]
      @c_cache = c
      @c_sig = sig
      c
    end
  end

  ReadOptions = Struct.new(:snapshot_seq, :verify_checksums, :fill_cache, :bypass_s3_prefetch, keyword_init: true) do
    def initialize(snapshot_seq: 0, verify_checksums: false, fill_cache: true, bypass_s3_prefetch: false)
      super
      @c_cache = nil
      @c_sig = nil
    end

    def to_c
      sig = [snapshot_seq, verify_checksums ? 1 : 0, fill_cache ? 1 : 0, bypass_s3_prefetch ? 1 : 0]
      if @c_cache && @c_sig == sig
        return @c_cache
      end

      c = FFI::CReadOptions.malloc(Fiddle::RUBY_FREE)
      c.snapshot_seq = sig[0]
      c.verify_checksums = sig[1]
      c.fill_cache = sig[2]
      c.bypass_s3_prefetch = sig[3]
      @c_cache = c
      @c_sig = sig
      c
    end
  end

  Metrics = Struct.new(
    :total_puts, :total_gets, :total_get_hits, :total_cache_hits, :total_filter_rejects,
    :range_deletes, :filter_false_positives, :cache_misses, :flushes, :compactions,
    :trivial_moves, :rollups_folded, :bytes_written_sst, :s3_uploads, :s3_range_reads,
    :s3_bytes_fetched, :local_sst_evictions, :write_stalls, :total_sst_bytes,
    :local_cached_sst_bytes, :manifest_epoch,
    keyword_init: true
  )

  class WriteBatch
    def self.make_finalizer(holder)
      proc do
        ptr = holder[0]
        if ptr && !ptr.null?
          holder[0] = nil
          FFI.aether_write_batch_destroy(ptr)
        end
      end
    end

    def initialize
      ptr = FFI.aether_write_batch_create
      raise NoMemoryError, "Failed to allocate aether_write_batch_t" if ptr.null?

      @mu = Mutex.new
      @holder = [ptr]
      ObjectSpace.define_finalizer(self, self.class.make_finalizer(@holder))
      if block_given?
        begin
          yield self
        ensure
          close
        end
      end
    end

    def with_ptr
      @mu.synchronize do
        p = @holder[0]
        raise ClosedError.new(StatusCode::INVALID_ARGUMENT, "WriteBatch is closed") if p.nil? || p.null?

        yield p
      end
    end

    def put(key, value)
      kb = FFI.to_bin(key)
      vb = FFI.to_bin(value)
      with_ptr { |p| FFI.aether_write_batch_put(p, kb, kb.bytesize, vb, vb.bytesize) }
      self
    end

    def delete(key)
      kb = FFI.to_bin(key)
      with_ptr { |p| FFI.aether_write_batch_delete(p, kb, kb.bytesize) }
      self
    end

    def merge(key, delta)
      kb = FFI.to_bin(key)
      db = FFI.to_bin(delta)
      with_ptr { |p| FFI.aether_write_batch_merge(p, kb, kb.bytesize, db, db.bytesize) }
      self
    end

    def delete_range(start_key, end_key)
      sb = FFI.to_bin(start_key)
      eb = FFI.to_bin(end_key)
      with_ptr { |p| FFI.aether_write_batch_delete_range(p, sb, sb.bytesize, eb, eb.bytesize) }
      self
    end

    def clear
      with_ptr { |p| FFI.aether_write_batch_clear(p) }
      self
    end

    def size
      @mu.synchronize do
        p = @holder[0]
        (p.nil? || p.null?) ? 0 : FFI.aether_write_batch_count(p)
      end
    end
    alias count size
    alias length size

    def close
      p = @mu.synchronize do
        cur = @holder[0]
        @holder[0] = nil
        cur
      end
      FFI.aether_write_batch_destroy(p) unless p.nil? || p.null?
    end
  end

  class Snapshot
    attr_reader :seq

    def self.make_finalizer(holder)
      proc do
        ptr = holder[0]
        if ptr && !ptr.null?
          holder[0] = nil
          FFI.aether_snapshot_release(ptr)
        end
      end
    end

    def initialize(ptr)
      @mu = Mutex.new
      @holder = [ptr]
      @seq = FFI.aether_snapshot_seq(ptr)
      ObjectSpace.define_finalizer(self, self.class.make_finalizer(@holder))
    end

    def read_options(verify_checksums: false, fill_cache: true, bypass_s3_prefetch: false)
      ReadOptions.new(
        snapshot_seq: @seq,
        verify_checksums: verify_checksums,
        fill_cache: fill_cache,
        bypass_s3_prefetch: bypass_s3_prefetch
      )
    end

    def release
      p = @mu.synchronize do
        cur = @holder[0]
        @holder[0] = nil
        cur
      end
      FFI.aether_snapshot_release(p) unless p.nil? || p.null?
    end
    alias close release
  end

  class Iterator
    include Enumerable

    def self.make_finalizer(holder)
      proc do
        ptr = holder[0]
        if ptr && !ptr.null?
          holder[0] = nil
          FFI.aether_iterator_destroy(ptr)
        end
      end
    end

    def initialize(ptr)
      @mu = Mutex.new
      @holder = [ptr]
      @positioned = false
      ObjectSpace.define_finalizer(self, self.class.make_finalizer(@holder))
    end

    def with_ptr
      @mu.synchronize do
        p = @holder[0]
        raise ClosedError.new(StatusCode::INVALID_ARGUMENT, "Iterator is closed") if p.nil? || p.null?

        yield p
      end
    end

    def seek_to_first
      with_ptr do |p|
        FFI.aether_iterator_seek_to_first(p)
        @positioned = true
      end
      self
    end

    def seek(target)
      tb = FFI.to_bin(target)
      with_ptr do |p|
        FFI.aether_iterator_seek(p, tb, tb.bytesize)
        @positioned = true
      end
      self
    end

    def next_entry
      with_ptr { |p| FFI.aether_iterator_next(p) }
      self
    end

    def valid?
      @mu.synchronize do
        p = @holder[0]
        return false if p.nil? || p.null?

        FFI.aether_iterator_valid(p) != 0
      end
    end

    # Returns current key bytes, or nil if iterator is not valid.
    def key
      _, len_out, = FFI.thread_scratch
      with_ptr do |p|
        kptr = FFI.aether_iterator_key(p, len_out)
        return nil if kptr.null?

        klen = FFI.read_size(len_out)
        klen == 0 ? "".b : kptr.to_str(klen)
      end
    end

    # Returns current value bytes, or nil if iterator is not valid.
    def value
      _, len_out, = FFI.thread_scratch
      with_ptr do |p|
        vptr = FFI.aether_iterator_value(p, len_out)
        return nil if vptr.null?

        vlen = FFI.read_size(len_out)
        vlen == 0 ? "".b : vptr.to_str(vlen)
      end
    end

    def each(&block)
      return enum_for(:each) unless block_given?

      seek_to_first unless @positioned
      while (k = key)
        yield k, value
        next_entry
      end
    end

    def each_prefix(prefix)
      return enum_for(:each_prefix, prefix) unless block_given?

      pb = FFI.to_bin(prefix)
      seek(pb)
      while (k = key)
        break unless k.start_with?(pb)

        yield k, value
        next_entry
      end
    end

    def close
      p = @mu.synchronize do
        cur = @holder[0]
        @holder[0] = nil
        cur
      end
      FFI.aether_iterator_destroy(p) unless p.nil? || p.null?
    end
  end

  class DB
    def self.version
      FFI.aether_version_string.to_s
    end

    def self.make_finalizer(holder)
      proc do
        ptr = holder[0]
        if ptr && !ptr.null?
          holder[0] = nil
          FFI.aether_db_destroy(ptr)
        end
      end
    end

    def self.open(db_dir, options = nil)
      opts_ptr = options ? options.to_c_options : Fiddle::NULL
      val_out, _, err_out = FFI.thread_scratch
      begin
        code = FFI.aether_db_open(db_dir.to_s, opts_ptr, val_out, err_out)
        AetherLSM.raise_for_status(code, err_out)
        db = new(FFI.read_ptr(val_out))
      ensure
        FFI.aether_options_destroy(opts_ptr) unless opts_ptr.null?
      end

      if block_given?
        raised = false
        begin
          yield db
        rescue Exception
          raised = true
          raise
        ensure
          if raised
            begin
              db.close
            rescue StandardError
              nil
            end
          else
            db.close
          end
        end
      else
        db
      end
    end

    def initialize(ptr)
      @holder = [ptr]
      @gate_mu = Mutex.new
      @gate_cv = ConditionVariable.new
      @active_ops = 0
      @closing = false
      ObjectSpace.define_finalizer(self, self.class.make_finalizer(@holder))
    end

    def with_open_ptr
      p = @gate_mu.synchronize do
        cur = @holder[0]
        if @closing || cur.nil? || cur.null?
          raise ClosedError.new(StatusCode::INVALID_ARGUMENT, "AetherDB is closed")
        end
        @active_ops += 1
        cur
      end
      begin
        yield p
      ensure
        @gate_mu.synchronize do
          @active_ops -= 1
          @gate_cv.broadcast if @active_ops == 0 && @closing
        end
      end
    end

    def put(key, value, write_options = nil)
      kb = FFI.to_bin(key)
      vb = FFI.to_bin(value)
      cwo = write_options ? write_options.to_c : Fiddle::NULL
      _, _, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_put(p, kb, kb.bytesize, vb, vb.bytesize, cwo, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      end
      nil
    end
    alias []= put

    def delete(key, write_options = nil)
      kb = FFI.to_bin(key)
      cwo = write_options ? write_options.to_c : Fiddle::NULL
      _, _, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_delete(p, kb, kb.bytesize, cwo, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      end
      nil
    end

    def merge(key, delta, write_options = nil)
      kb = FFI.to_bin(key)
      db = FFI.to_bin(delta)
      cwo = write_options ? write_options.to_c : Fiddle::NULL
      _, _, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_merge(p, kb, kb.bytesize, db, db.bytesize, cwo, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      end
      nil
    end

    def delete_range(start_key, end_key, write_options = nil)
      sb = FFI.to_bin(start_key)
      eb = FFI.to_bin(end_key)
      cwo = write_options ? write_options.to_c : Fiddle::NULL
      _, _, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_delete_range(p, sb, sb.bytesize, eb, eb.bytesize, cwo, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      end
      nil
    end

    def write(batch, write_options = nil)
      cwo = write_options ? write_options.to_c : Fiddle::NULL
      _, _, err_out = FFI.thread_scratch
      batch.with_ptr do |bptr|
        with_open_ptr do |p|
          code = FFI.aether_db_write(p, bptr, cwo, err_out)
          AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
        end
      end
      nil
    end

    def get(key, read_options = nil)
      kb = FFI.to_bin(key)
      cro = read_options ? read_options.to_c : Fiddle::NULL
      val_out, len_out, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_get(p, kb, kb.bytesize, cro, val_out, len_out, err_out)
        return nil if code == StatusCode::NOT_FOUND

        val_ptr = FFI.read_ptr(val_out)
        if code != StatusCode::OK
          FFI.aether_free(val_ptr) unless val_ptr.null?
          AetherLSM.raise_for_status(code, err_out)
        end
        begin
          vlen = FFI.read_size(len_out)
          (val_ptr.null? || vlen == 0) ? "".b : val_ptr.to_str(vlen)
        ensure
          FFI.aether_free(val_ptr) unless val_ptr.null?
        end
      end
    end
    alias [] get

    # Packs all key bytes into a single C-heap arena so Ruby 3+ GC.compact cannot move buffers mid-call.
    def multi_get(keys, read_options = nil)
      return [] if keys.empty?

      bin_keys = keys.map { |k| FFI.to_bin(k) }
      n = bin_keys.size
      total_bytes = bin_keys.sum(&:bytesize)
      arena = total_bytes > 0 ? Fiddle::Pointer.malloc(total_bytes, Fiddle::RUBY_FREE) : nil
      arena_addr = arena ? arena.to_i : 0

      ptrs = Array.new(n)
      lens = Array.new(n)
      off = 0
      bin_keys.each_with_index do |k, i|
        sz = k.bytesize
        lens[i] = sz
        if sz > 0
          arena[off, sz] = k
          ptrs[i] = arena_addr + off
          off += sz
        else
          ptrs[i] = 0
        end
      end

      key_arr = ptrs.pack("J!*")
      len_arr = lens.pack("J!*")
      cro = read_options ? read_options.to_c : Fiddle::NULL
      res = FFI::CMultiGetResult.malloc(Fiddle::RUBY_FREE)
      _, _, err_out = FFI.thread_scratch

      with_open_ptr do |p|
        code = FFI.aether_db_multi_get(
          p,
          Fiddle::Pointer[key_arr],
          Fiddle::Pointer[len_arr],
          n,
          cro,
          res,
          err_out
        )
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK

        begin
          count = res["count"]
          return [] if count == 0

          codes_ptr = res["codes"]
          vals_ptr = res["values"]
          vlens_ptr = res["value_lens"]
          errs_ptr = res["errors"]

          codes = codes_ptr.to_str(count * Fiddle::SIZEOF_INT).unpack("i#{count}")
          vptrs = vals_ptr.to_str(count * Fiddle::SIZEOF_VOIDP).unpack("J!#{count}")
          vlens = vlens_ptr.to_str(count * Fiddle::SIZEOF_SIZE_T).unpack("J!#{count}")
          eptrs = errs_ptr.null? ? nil : errs_ptr.to_str(count * Fiddle::SIZEOF_VOIDP).unpack("J!#{count}")

          Array.new(count) do |i|
            st = codes[i]
            if st == StatusCode::OK
              vp = Fiddle::Pointer.new(vptrs[i])
              (vp.null? || vlens[i] == 0) ? "".b : vp.to_str(vlens[i])
            elsif st == StatusCode::NOT_FOUND
              nil
            else
              emsg = ""
              if eptrs && eptrs[i] != 0
                ep = Fiddle::Pointer.new(eptrs[i])
                emsg = ep.to_s.force_encoding(Encoding::UTF_8) unless ep.null?
              end
              raise (ERROR_CLASSES[st] || Error).new(st, emsg)
            end
          end
        ensure
          FFI.aether_multi_get_result_free(res)
        end
      end
    end

    def snapshot
      snap = with_open_ptr do |p|
        sptr = FFI.aether_db_get_snapshot(p)
        raise InternalError.new(StatusCode::INTERNAL_ERROR, "Failed to acquire snapshot") if sptr.null?

        Snapshot.new(sptr)
      end

      if block_given?
        begin
          yield snap
        ensure
          snap.release
        end
      else
        snap
      end
    end

    def iterator(read_options = nil)
      cro = read_options ? read_options.to_c : Fiddle::NULL
      it = with_open_ptr do |p|
        iptr = FFI.aether_db_new_iterator(p, cro)
        raise InternalError.new(StatusCode::INTERNAL_ERROR, "Failed to create iterator") if iptr.null?

        Iterator.new(iptr)
      end

      if block_given?
        begin
          yield it
        ensure
          it.close
        end
      else
        it
      end
    end

    def flush(wait: true)
      _, _, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_flush(p, wait ? 1 : 0, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      end
      nil
    end

    def compact_all
      _, _, err_out = FFI.thread_scratch
      with_open_ptr do |p|
        code = FFI.aether_db_compact_all(p, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      end
      nil
    end

    def evict_all_local_ssts_to_s3
      with_open_ptr { |p| FFI.aether_db_evict_all_local_ssts_to_s3(p) }
    end

    def num_files_at_level(level)
      with_open_ptr { |p| FFI.aether_db_num_files_at_level(p, level) }
    end

    def metrics
      cm = FFI::CMetrics.malloc(Fiddle::RUBY_FREE)
      with_open_ptr do |p|
        code = FFI.aether_db_get_metrics(p, cm)
        raise (ERROR_CLASSES[code] || Error).new(code, "Failed to read metrics") unless code == StatusCode::OK
      end

      Metrics.new(
        total_puts: cm.total_puts,
        total_gets: cm.total_gets,
        total_get_hits: cm.total_get_hits,
        total_cache_hits: cm.total_cache_hits,
        total_filter_rejects: cm.total_filter_rejects,
        range_deletes: cm.range_deletes,
        filter_false_positives: cm.filter_false_positives,
        cache_misses: cm.cache_misses,
        flushes: cm.flushes,
        compactions: cm.compactions,
        trivial_moves: cm.trivial_moves,
        rollups_folded: cm.rollups_folded,
        bytes_written_sst: cm.bytes_written_sst,
        s3_uploads: cm.s3_uploads,
        s3_range_reads: cm.s3_range_reads,
        s3_bytes_fetched: cm.s3_bytes_fetched,
        local_sst_evictions: cm.local_sst_evictions,
        write_stalls: cm.write_stalls,
        total_sst_bytes: cm.total_sst_bytes,
        local_cached_sst_bytes: cm.local_cached_sst_bytes,
        manifest_epoch: cm.manifest_epoch
      )
    end

    def close
      p = @gate_mu.synchronize do
        cur = @holder[0]
        return nil if cur.nil? || cur.null?

        @closing = true
        @gate_cv.wait(@gate_mu) while @active_ops > 0
        cur = @holder[0]
        @holder[0] = nil
        cur
      end
      return nil if p.nil? || p.null?

      _, _, err_out = FFI.thread_scratch
      begin
        code = FFI.aether_db_close(p, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
      ensure
        FFI.aether_db_destroy(p)
      end
      nil
    end
  end

  class LocalS3Server
    def self.make_finalizer(holder)
      proc do
        ptr = holder[0]
        if ptr && !ptr.null?
          holder[0] = nil
          FFI.aether_local_s3_stop(ptr)
          FFI.aether_local_s3_destroy(ptr)
        end
      end
    end

    def self.open(storage_dir, access_key: "aetheradmin", secret_key: "aethersecret", region: "us-east-1", verify_sigv4: true, port: 0)
      srv = new(storage_dir, access_key: access_key, secret_key: secret_key, region: region, verify_sigv4: verify_sigv4)
      begin
        srv.start(port: port)
      rescue StandardError
        srv.close
        raise
      end

      if block_given?
        begin
          yield srv
        ensure
          srv.close
        end
      else
        srv
      end
    end

    def initialize(storage_dir, access_key: "aetheradmin", secret_key: "aethersecret", region: "us-east-1", verify_sigv4: true)
      ptr = FFI.aether_local_s3_create(
        storage_dir.to_s, access_key.to_s, secret_key.to_s, region.to_s, verify_sigv4 ? 1 : 0
      )
      raise NoMemoryError, "Failed to create LocalS3Server" if ptr.null?

      @mu = Mutex.new
      @holder = [ptr]
      ObjectSpace.define_finalizer(self, self.class.make_finalizer(@holder))
    end

    def start(port: 0)
      _, _, err_out = FFI.thread_scratch
      @mu.synchronize do
        p = @holder[0]
        raise ClosedError.new(StatusCode::INVALID_ARGUMENT, "LocalS3Server is closed") if p.nil? || p.null?

        code = FFI.aether_local_s3_start(p, port, err_out)
        AetherLSM.raise_for_status(code, err_out) if code != StatusCode::OK
        FFI.take_c_string(FFI.aether_local_s3_endpoint(p))
      end
    end

    def stop
      @mu.synchronize do
        p = @holder[0]
        FFI.aether_local_s3_stop(p) unless p.nil? || p.null?
      end
    end

    def port
      @mu.synchronize do
        p = @holder[0]
        (p.nil? || p.null?) ? 0 : FFI.aether_local_s3_port(p)
      end
    end

    def endpoint
      @mu.synchronize do
        p = @holder[0]
        return "" if p.nil? || p.null?

        FFI.take_c_string(FFI.aether_local_s3_endpoint(p))
      end
    end

    def request_count
      @mu.synchronize do
        p = @holder[0]
        (p.nil? || p.null?) ? 0 : FFI.aether_local_s3_request_count(p)
      end
    end

    def range_read_count
      @mu.synchronize do
        p = @holder[0]
        (p.nil? || p.null?) ? 0 : FFI.aether_local_s3_range_read_count(p)
      end
    end

    def bytes_served
      @mu.synchronize do
        p = @holder[0]
        (p.nil? || p.null?) ? 0 : FFI.aether_local_s3_bytes_served(p)
      end
    end

    def bytes_stored
      @mu.synchronize do
        p = @holder[0]
        (p.nil? || p.null?) ? 0 : FFI.aether_local_s3_bytes_stored(p)
      end
    end

    def close
      p = @mu.synchronize do
        cur = @holder[0]
        @holder[0] = nil
        cur
      end
      return if p.nil? || p.null?

      FFI.aether_local_s3_stop(p)
      FFI.aether_local_s3_destroy(p)
    end
  end
end
