"""Low-level ctypes bindings for libaetherlsm.so (GIL-releasing, binary-safe)."""

from __future__ import annotations

import ctypes
import ctypes.util
import os
from pathlib import Path
from typing import Optional


class StatusCode:
    OK = 0
    NOT_FOUND = 1
    CORRUPTION = 2
    IO_ERROR = 3
    INVALID_ARGUMENT = 4
    ALREADY_EXISTS = 5
    BUSY = 6
    NETWORK_ERROR = 7
    FENCED = 8
    INTERNAL_ERROR = 9


class Compression:
    NONE = 0
    LZ4 = 1
    ZSTD = 2


class MergeOperatorKind:
    NONE = 0
    INT64_ADD = 1
    STATS_ROLLUP = 2
    STRING_APPEND = 3


class CWriteOptions(ctypes.Structure):
    _fields_ = [
        ("sync", ctypes.c_uint8),
        ("disable_wal", ctypes.c_uint8),
    ]


class CReadOptions(ctypes.Structure):
    _fields_ = [
        ("snapshot_seq", ctypes.c_uint64),
        ("verify_checksums", ctypes.c_uint8),
        ("fill_cache", ctypes.c_uint8),
        ("bypass_s3_prefetch", ctypes.c_uint8),
    ]


class CStats(ctypes.Structure):
    _fields_ = [
        ("count", ctypes.c_int64),
        ("sum", ctypes.c_int64),
        ("min_val", ctypes.c_int64),
        ("max_val", ctypes.c_int64),
    ]


class CMetrics(ctypes.Structure):
    _fields_ = [
        ("total_puts", ctypes.c_uint64),
        ("total_gets", ctypes.c_uint64),
        ("total_get_hits", ctypes.c_uint64),
        ("total_cache_hits", ctypes.c_uint64),
        ("total_filter_rejects", ctypes.c_uint64),
        ("range_deletes", ctypes.c_uint64),
        ("filter_false_positives", ctypes.c_uint64),
        ("cache_misses", ctypes.c_uint64),
        ("flushes", ctypes.c_uint64),
        ("compactions", ctypes.c_uint64),
        ("trivial_moves", ctypes.c_uint64),
        ("rollups_folded", ctypes.c_uint64),
        ("bytes_written_sst", ctypes.c_uint64),
        ("s3_uploads", ctypes.c_uint64),
        ("s3_range_reads", ctypes.c_uint64),
        ("s3_bytes_fetched", ctypes.c_uint64),
        ("local_sst_evictions", ctypes.c_uint64),
        ("write_stalls", ctypes.c_uint64),
        ("total_sst_bytes", ctypes.c_uint64),
        ("local_cached_sst_bytes", ctypes.c_uint64),
        ("manifest_epoch", ctypes.c_uint64),
    ]


class CMultiGetResult(ctypes.Structure):
    _fields_ = [
        ("count", ctypes.c_size_t),
        ("codes", ctypes.POINTER(ctypes.c_int)),
        ("values", ctypes.POINTER(ctypes.c_void_p)),
        ("value_lens", ctypes.POINTER(ctypes.c_size_t)),
        ("errors", ctypes.POINTER(ctypes.c_void_p)),
        ("arena_", ctypes.c_void_p),
    ]


_LIB: Optional[ctypes.CDLL] = None


def _find_library_path() -> str:
    env_path = os.environ.get("AETHERLSM_LIB")
    if env_path:
        return env_path

    repo_root = Path(__file__).resolve().parents[3]
    candidates = [
        repo_root / "build" / "libaetherlsm.so",
        repo_root / "build" / "libaetherlsm.dylib",
        Path.cwd() / "build" / "libaetherlsm.so",
        Path.cwd() / "libaetherlsm.so",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)

    found = ctypes.util.find_library("aetherlsm")
    if found:
        return found
    return "libaetherlsm.so"


def load_lib() -> ctypes.CDLL:
    global _LIB
    if _LIB is not None:
        return _LIB

    path = _find_library_path()
    try:
        lib = ctypes.CDLL(path)
    except OSError as exc:
        raise OSError(
            f"Could not load libaetherlsm shared library from '{path}'. "
            "Build it with `cmake --build build --target aetherlsm_shared` or set AETHERLSM_LIB."
        ) from exc

    vp = ctypes.c_void_p
    vp_p = ctypes.POINTER(ctypes.c_void_p)
    sz = ctypes.c_size_t
    sz_p = ctypes.POINTER(ctypes.c_size_t)
    cp = ctypes.c_char_p  # Only for true NUL-terminated C strings (paths, URLs, credentials)
    u8 = ctypes.c_uint8
    u16 = ctypes.c_uint16
    u32 = ctypes.c_uint32
    u64 = ctypes.c_uint64
    i64 = ctypes.c_int64
    st = ctypes.c_int

    # Version & memory
    lib.aether_version_string.argtypes = []
    lib.aether_version_string.restype = cp
    lib.aether_free.argtypes = [vp]
    lib.aether_free.restype = None

    # Options
    lib.aether_options_create.argtypes = []
    lib.aether_options_create.restype = vp
    lib.aether_options_destroy.argtypes = [vp]
    lib.aether_options_destroy.restype = None
    lib.aether_options_set_memtable_size_bytes.argtypes = [vp, sz]
    lib.aether_options_set_memtable_size_bytes.restype = None
    lib.aether_options_set_max_immutable_memtables.argtypes = [vp, sz]
    lib.aether_options_set_max_immutable_memtables.restype = None
    lib.aether_options_set_block_size_bytes.argtypes = [vp, sz]
    lib.aether_options_set_block_size_bytes.restype = None
    lib.aether_options_set_target_file_size_base.argtypes = [vp, sz]
    lib.aether_options_set_target_file_size_base.restype = None
    lib.aether_options_set_l1_max_bytes.argtypes = [vp, sz]
    lib.aether_options_set_l1_max_bytes.restype = None
    lib.aether_options_set_level_size_multiplier.argtypes = [vp, u32]
    lib.aether_options_set_level_size_multiplier.restype = None
    lib.aether_options_set_max_levels.argtypes = [vp, u32]
    lib.aether_options_set_max_levels.restype = None
    lib.aether_options_set_l0_triggers.argtypes = [vp, u32, u32, u32]
    lib.aether_options_set_l0_triggers.restype = None
    lib.aether_options_set_bloom_bits_per_key.argtypes = [vp, u32, u32]
    lib.aether_options_set_bloom_bits_per_key.restype = None
    lib.aether_options_set_ribbon.argtypes = [vp, u8, u32]
    lib.aether_options_set_ribbon.restype = None
    lib.aether_options_set_block_cache_bytes.argtypes = [vp, sz]
    lib.aether_options_set_block_cache_bytes.restype = None
    lib.aether_options_set_compression.argtypes = [vp, ctypes.c_int, ctypes.c_int, ctypes.c_int]
    lib.aether_options_set_compression.restype = None
    lib.aether_options_set_wal.argtypes = [vp, u8, u8, u8]
    lib.aether_options_set_wal.restype = None
    lib.aether_options_set_io.argtypes = [vp, u8, u8, u8]
    lib.aether_options_set_io.restype = None
    lib.aether_options_set_background_threads.argtypes = [vp, u32, u32, u8]
    lib.aether_options_set_background_threads.restype = None
    lib.aether_options_set_merge_operator.argtypes = [vp, ctypes.c_int, ctypes.c_char]
    lib.aether_options_set_merge_operator.restype = None
    lib.aether_options_set_time_bucket_rollup.argtypes = [vp, u32, u64, ctypes.c_char]
    lib.aether_options_set_time_bucket_rollup.restype = None
    lib.aether_options_clear_rollup_policy.argtypes = [vp]
    lib.aether_options_clear_rollup_policy.restype = None
    lib.aether_options_set_s3.argtypes = [vp, u8, cp, cp, cp, cp, cp, cp, u64, u8, u32]
    lib.aether_options_set_s3.restype = None

    # DB lifecycle
    lib.aether_db_open.argtypes = [cp, vp, vp_p, vp_p]
    lib.aether_db_open.restype = st
    lib.aether_db_close.argtypes = [vp, vp_p]
    lib.aether_db_close.restype = st
    lib.aether_db_destroy.argtypes = [vp]
    lib.aether_db_destroy.restype = None

    # Writes (use c_void_p for binary slices, never c_char_p!)
    wo_p = ctypes.POINTER(CWriteOptions)
    ro_p = ctypes.POINTER(CReadOptions)
    lib.aether_db_put.argtypes = [vp, vp, sz, vp, sz, wo_p, vp_p]
    lib.aether_db_put.restype = st
    lib.aether_db_delete.argtypes = [vp, vp, sz, wo_p, vp_p]
    lib.aether_db_delete.restype = st
    lib.aether_db_merge.argtypes = [vp, vp, sz, vp, sz, wo_p, vp_p]
    lib.aether_db_merge.restype = st
    lib.aether_db_delete_range.argtypes = [vp, vp, sz, vp, sz, wo_p, vp_p]
    lib.aether_db_delete_range.restype = st
    lib.aether_db_write.argtypes = [vp, vp, wo_p, vp_p]
    lib.aether_db_write.restype = st

    # Reads
    lib.aether_db_get.argtypes = [vp, vp, sz, ro_p, vp_p, sz_p, vp_p]
    lib.aether_db_get.restype = st
    lib.aether_db_multi_get.argtypes = [
        vp,
        vp_p,
        sz_p,
        sz,
        ro_p,
        ctypes.POINTER(CMultiGetResult),
        vp_p,
    ]
    lib.aether_db_multi_get.restype = st
    lib.aether_multi_get_result_free.argtypes = [ctypes.POINTER(CMultiGetResult)]
    lib.aether_multi_get_result_free.restype = None

    # WriteBatch
    lib.aether_write_batch_create.argtypes = []
    lib.aether_write_batch_create.restype = vp
    lib.aether_write_batch_destroy.argtypes = [vp]
    lib.aether_write_batch_destroy.restype = None
    lib.aether_write_batch_clear.argtypes = [vp]
    lib.aether_write_batch_clear.restype = None
    lib.aether_write_batch_count.argtypes = [vp]
    lib.aether_write_batch_count.restype = sz
    lib.aether_write_batch_put.argtypes = [vp, vp, sz, vp, sz]
    lib.aether_write_batch_put.restype = None
    lib.aether_write_batch_delete.argtypes = [vp, vp, sz]
    lib.aether_write_batch_delete.restype = None
    lib.aether_write_batch_merge.argtypes = [vp, vp, sz, vp, sz]
    lib.aether_write_batch_merge.restype = None
    lib.aether_write_batch_delete_range.argtypes = [vp, vp, sz, vp, sz]
    lib.aether_write_batch_delete_range.restype = None

    # Snapshots
    lib.aether_db_get_snapshot.argtypes = [vp]
    lib.aether_db_get_snapshot.restype = vp
    lib.aether_snapshot_seq.argtypes = [vp]
    lib.aether_snapshot_seq.restype = u64
    lib.aether_snapshot_release.argtypes = [vp]
    lib.aether_snapshot_release.restype = None

    # Iterators
    lib.aether_db_new_iterator.argtypes = [vp, ro_p]
    lib.aether_db_new_iterator.restype = vp
    lib.aether_iterator_destroy.argtypes = [vp]
    lib.aether_iterator_destroy.restype = None
    lib.aether_iterator_seek_to_first.argtypes = [vp]
    lib.aether_iterator_seek_to_first.restype = None
    lib.aether_iterator_seek.argtypes = [vp, vp, sz]
    lib.aether_iterator_seek.restype = None
    lib.aether_iterator_next.argtypes = [vp]
    lib.aether_iterator_next.restype = None
    lib.aether_iterator_valid.argtypes = [vp]
    lib.aether_iterator_valid.restype = u8
    lib.aether_iterator_key.argtypes = [vp, sz_p]
    lib.aether_iterator_key.restype = vp
    lib.aether_iterator_value.argtypes = [vp, sz_p]
    lib.aether_iterator_value.restype = vp

    # Maintenance & Metrics
    lib.aether_db_flush.argtypes = [vp, u8, vp_p]
    lib.aether_db_flush.restype = st
    lib.aether_db_compact_all.argtypes = [vp, vp_p]
    lib.aether_db_compact_all.restype = st
    lib.aether_db_evict_all_local_ssts_to_s3.argtypes = [vp]
    lib.aether_db_evict_all_local_ssts_to_s3.restype = sz
    lib.aether_db_get_metrics.argtypes = [vp, ctypes.POINTER(CMetrics)]
    lib.aether_db_get_metrics.restype = st
    lib.aether_db_num_files_at_level.argtypes = [vp, u32]
    lib.aether_db_num_files_at_level.restype = u64

    # Merge helpers
    lib.aether_encode_int64.argtypes = [i64, ctypes.c_char * 8]
    lib.aether_encode_int64.restype = None
    lib.aether_decode_int64.argtypes = [vp, sz, ctypes.POINTER(i64)]
    lib.aether_decode_int64.restype = u8
    lib.aether_encode_stats.argtypes = [ctypes.POINTER(CStats), ctypes.c_char * 32]
    lib.aether_encode_stats.restype = None
    lib.aether_decode_stats.argtypes = [vp, sz, ctypes.POINTER(CStats)]
    lib.aether_decode_stats.restype = u8

    # LocalS3Server
    lib.aether_local_s3_create.argtypes = [cp, cp, cp, cp, u8]
    lib.aether_local_s3_create.restype = vp
    lib.aether_local_s3_start.argtypes = [vp, u16, vp_p]
    lib.aether_local_s3_start.restype = st
    lib.aether_local_s3_stop.argtypes = [vp]
    lib.aether_local_s3_stop.restype = None
    lib.aether_local_s3_destroy.argtypes = [vp]
    lib.aether_local_s3_destroy.restype = None
    lib.aether_local_s3_port.argtypes = [vp]
    lib.aether_local_s3_port.restype = u16
    lib.aether_local_s3_endpoint.argtypes = [vp]
    lib.aether_local_s3_endpoint.restype = vp
    lib.aether_local_s3_request_count.argtypes = [vp]
    lib.aether_local_s3_request_count.restype = u64
    lib.aether_local_s3_range_read_count.argtypes = [vp]
    lib.aether_local_s3_range_read_count.restype = u64
    lib.aether_local_s3_bytes_served.argtypes = [vp]
    lib.aether_local_s3_bytes_served.restype = u64
    lib.aether_local_s3_bytes_stored.argtypes = [vp]
    lib.aether_local_s3_bytes_stored.restype = u64

    _LIB = lib
    return lib


def take_c_string(lib: ctypes.CDLL, ptr: ctypes.c_void_p) -> str:
    if not ptr or not ptr.value:
        return ""
    try:
        return ctypes.cast(ptr, ctypes.c_char_p).value.decode("utf-8", errors="replace")
    finally:
        lib.aether_free(ptr)
