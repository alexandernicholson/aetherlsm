# frozen_string_literal: true

require "fiddle"
require "fiddle/import"
require "fiddle/struct"

module AetherLSM
  module StatusCode
    OK               = 0
    NOT_FOUND        = 1
    CORRUPTION       = 2
    IO_ERROR         = 3
    INVALID_ARGUMENT = 4
    ALREADY_EXISTS   = 5
    BUSY             = 6
    NETWORK_ERROR    = 7
    FENCED           = 8
    INTERNAL_ERROR   = 9
  end

  module Compression
    NONE = 0
    LZ4  = 1
    ZSTD = 2
  end

  module MergeOperatorKind
    NONE          = 0
    INT64_ADD     = 1
    STATS_ROLLUP  = 2
    STRING_APPEND = 3
  end

  module FFI
    extend Fiddle::Importer

    def self.find_library_path
      env_path = ENV["AETHERLSM_LIB"]
      return env_path if env_path && !env_path.empty?

      repo_root = File.expand_path("../../../..", __FILE__)
      candidates = [
        File.join(repo_root, "build", "libaetherlsm.so"),
        File.join(repo_root, "build", "libaetherlsm.dylib"),
        File.join(Dir.pwd, "build", "libaetherlsm.so"),
        File.join(Dir.pwd, "libaetherlsm.so")
      ]
      candidates.find { |p| File.file?(p) } || "libaetherlsm.so"
    end

    dlload find_library_path

    typealias "size_t", "unsigned long"
    typealias "uint8_t", "unsigned char"
    typealias "uint16_t", "unsigned short"
    typealias "uint32_t", "unsigned int"
    typealias "uint64_t", "unsigned long long"
    typealias "int64_t", "long long"

    CWriteOptions = struct [
      "uint8_t sync",
      "uint8_t disable_wal"
    ]

    CReadOptions = struct [
      "uint64_t snapshot_seq",
      "uint8_t verify_checksums",
      "uint8_t fill_cache",
      "uint8_t bypass_s3_prefetch"
    ]

    CMetrics = struct [
      "uint64_t total_puts",
      "uint64_t total_gets",
      "uint64_t total_get_hits",
      "uint64_t total_cache_hits",
      "uint64_t total_filter_rejects",
      "uint64_t range_deletes",
      "uint64_t filter_false_positives",
      "uint64_t cache_misses",
      "uint64_t flushes",
      "uint64_t compactions",
      "uint64_t trivial_moves",
      "uint64_t rollups_folded",
      "uint64_t bytes_written_sst",
      "uint64_t s3_uploads",
      "uint64_t s3_range_reads",
      "uint64_t s3_bytes_fetched",
      "uint64_t local_sst_evictions",
      "uint64_t write_stalls",
      "uint64_t total_sst_bytes",
      "uint64_t local_cached_sst_bytes",
      "uint64_t manifest_epoch"
    ]

    CMultiGetResult = struct [
      "size_t count",
      "void* codes",
      "void* values",
      "void* value_lens",
      "void* errors",
      "void* arena_"
    ]

    extern "const char* aether_version_string()"
    extern "void aether_free(void*)"

    # Options
    extern "void* aether_options_create()"
    extern "void aether_options_destroy(void*)"
    extern "void aether_options_set_memtable_size_bytes(void*, size_t)"
    extern "void aether_options_set_max_immutable_memtables(void*, size_t)"
    extern "void aether_options_set_block_size_bytes(void*, size_t)"
    extern "void aether_options_set_target_file_size_base(void*, size_t)"
    extern "void aether_options_set_l1_max_bytes(void*, size_t)"
    extern "void aether_options_set_level_size_multiplier(void*, uint32_t)"
    extern "void aether_options_set_max_levels(void*, uint32_t)"
    extern "void aether_options_set_l0_triggers(void*, uint32_t, uint32_t, uint32_t)"
    extern "void aether_options_set_bloom_bits_per_key(void*, uint32_t, uint32_t)"
    extern "void aether_options_set_ribbon(void*, uint8_t, uint32_t)"
    extern "void aether_options_set_block_cache_bytes(void*, size_t)"
    extern "void aether_options_set_compression(void*, int, int, int)"
    extern "void aether_options_set_wal(void*, uint8_t, uint8_t, uint8_t)"
    extern "void aether_options_set_io(void*, uint8_t, uint8_t, uint8_t)"
    extern "void aether_options_set_background_threads(void*, uint32_t, uint32_t, uint8_t)"
    extern "void aether_options_set_merge_operator(void*, int, char)"
    extern "void aether_options_set_time_bucket_rollup(void*, uint32_t, uint64_t, char)"
    extern "void aether_options_clear_rollup_policy(void*)"
    extern "void aether_options_set_s3(void*, uint8_t, const char*, const char*, const char*, const char*, const char*, const char*, uint64_t, uint8_t, uint32_t)"

    # DB lifecycle
    extern "int aether_db_open(const char*, void*, void*, void*)"
    extern "int aether_db_close(void*, void*)"
    extern "void aether_db_destroy(void*)"

    # Writes
    extern "int aether_db_put(void*, const char*, size_t, const char*, size_t, void*, void*)"
    extern "int aether_db_delete(void*, const char*, size_t, void*, void*)"
    extern "int aether_db_merge(void*, const char*, size_t, const char*, size_t, void*, void*)"
    extern "int aether_db_delete_range(void*, const char*, size_t, const char*, size_t, void*, void*)"
    extern "int aether_db_write(void*, void*, void*, void*)"

    # Reads
    extern "int aether_db_get(void*, const char*, size_t, void*, void*, void*, void*)"
    extern "int aether_db_multi_get(void*, void*, void*, size_t, void*, void*, void*)"
    extern "void aether_multi_get_result_free(void*)"

    # WriteBatch
    extern "void* aether_write_batch_create()"
    extern "void aether_write_batch_destroy(void*)"
    extern "void aether_write_batch_clear(void*)"
    extern "size_t aether_write_batch_count(void*)"
    extern "void aether_write_batch_put(void*, const char*, size_t, const char*, size_t)"
    extern "void aether_write_batch_delete(void*, const char*, size_t)"
    extern "void aether_write_batch_merge(void*, const char*, size_t, const char*, size_t)"
    extern "void aether_write_batch_delete_range(void*, const char*, size_t, const char*, size_t)"

    # Snapshots
    extern "void* aether_db_get_snapshot(void*)"
    extern "uint64_t aether_snapshot_seq(void*)"
    extern "void aether_snapshot_release(void*)"

    # Iterators
    extern "void* aether_db_new_iterator(void*, void*)"
    extern "void aether_iterator_destroy(void*)"
    extern "void aether_iterator_seek_to_first(void*)"
    extern "void aether_iterator_seek(void*, const char*, size_t)"
    extern "void aether_iterator_next(void*)"
    extern "uint8_t aether_iterator_valid(void*)"
    extern "void* aether_iterator_key(void*, void*)"
    extern "void* aether_iterator_value(void*, void*)"

    # Maintenance & Metrics
    extern "int aether_db_flush(void*, uint8_t, void*)"
    extern "int aether_db_compact_all(void*, void*)"
    extern "size_t aether_db_evict_all_local_ssts_to_s3(void*)"
    extern "int aether_db_get_metrics(void*, void*)"
    extern "uint64_t aether_db_num_files_at_level(void*, uint32_t)"

    # LocalS3Server
    extern "void* aether_local_s3_create(const char*, const char*, const char*, const char*, uint8_t)"
    extern "int aether_local_s3_start(void*, uint16_t, void*)"
    extern "void aether_local_s3_stop(void*)"
    extern "void aether_local_s3_destroy(void*)"
    extern "uint16_t aether_local_s3_port(void*)"
    extern "void* aether_local_s3_endpoint(void*)"
    extern "uint64_t aether_local_s3_request_count(void*)"
    extern "uint64_t aether_local_s3_range_read_count(void*)"
    extern "uint64_t aether_local_s3_bytes_served(void*)"
    extern "uint64_t aether_local_s3_bytes_stored(void*)"

    # Reusable thread-local scratch slots: [val_out, len_out, err_out, base_anchor]
    # Eliminates 1-3 malloc + RUBY_FREE finalizer allocations per hot FFI call.
    def self.thread_scratch
      sc = Thread.current[:aetherlsm_tls_scratch]
      return sc if sc

      base = Fiddle::Pointer.malloc(64, Fiddle::RUBY_FREE)
      sc = [base, base + 16, base + 32, base]
      Thread.current[:aetherlsm_tls_scratch] = sc
      sc
    end

    def self.take_c_string(ptr)
      return "" if ptr.nil? || ptr.null?

      begin
        ptr.to_s.force_encoding(Encoding::UTF_8)
      ensure
        aether_free(ptr)
      end
    end

    def self.read_ptr(buf)
      Fiddle::Pointer.new(buf.to_str(Fiddle::SIZEOF_VOIDP).unpack1("J!"))
    end

    def self.read_size(buf)
      buf.to_str(Fiddle::SIZEOF_SIZE_T).unpack1("J!")
    end

    def self.to_bin(val)
      if val.is_a?(String)
        val.encoding == Encoding::BINARY ? val : val.b
      else
        val.to_s.b
      end
    end
  end
end
