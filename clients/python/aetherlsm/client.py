"""Idiomatic, thread-safe Python client for AetherLSM."""

from __future__ import annotations

import ctypes
import functools
import os
import struct
import threading
from dataclasses import dataclass, field
from typing import Iterator as TypingIterator, List, Optional, Sequence, Tuple, Union

from ._ffi import (
    CMetrics,
    CMultiGetResult,
    CReadOptions,
    CWriteOptions,
    Compression,
    MergeOperatorKind,
    StatusCode,
    load_lib,
    take_c_string,
)

BytesLike = Union[bytes, bytearray, memoryview, str]
PathLike = Union[str, os.PathLike]

_TLS = threading.local()


class _ThreadScratch:
    __slots__ = ("val_ptr", "val_len", "err_ptr", "klen", "vlen", "val_ptr_ref", "val_len_ref", "err_ptr_ref", "klen_ref", "vlen_ref")

    def __init__(self) -> None:
        self.val_ptr = ctypes.c_void_p(0)
        self.val_len = ctypes.c_size_t(0)
        self.err_ptr = ctypes.c_void_p(0)
        self.klen = ctypes.c_size_t(0)
        self.vlen = ctypes.c_size_t(0)
        self.val_ptr_ref = ctypes.byref(self.val_ptr)
        self.val_len_ref = ctypes.byref(self.val_len)
        self.err_ptr_ref = ctypes.byref(self.err_ptr)
        self.klen_ref = ctypes.byref(self.klen)
        self.vlen_ref = ctypes.byref(self.vlen)


def _scratch() -> _ThreadScratch:
    sc = getattr(_TLS, "scratch", None)
    if sc is None:
        sc = _ThreadScratch()
        _TLS.scratch = sc
    return sc


@functools.lru_cache(maxsize=64)
def _multi_get_array_types(n: int):
    return (ctypes.c_void_p * n), (ctypes.c_size_t * n)


def _to_bytes(data: BytesLike) -> bytes:
    if isinstance(data, bytes):
        return data
    if isinstance(data, str):
        return data.encode("utf-8")
    if isinstance(data, (bytearray, memoryview)):
        return bytes(data)
    raise TypeError(f"Expected bytes or str, got {type(data).__name__}")


def _single_byte(s: str, field_name: str, default: bytes) -> bytes:
    if not s:
        return default
    raw = s.encode("utf-8")
    if len(raw) != 1:
        raise ValueError(f"{field_name} must be a single 1-byte ASCII character, got {s!r}")
    return raw


class AetherError(Exception):
    """Base error raised by AetherLSM operations."""

    def __init__(self, code: int, message: str = "") -> None:
        self.code = code
        self.message = message or f"AetherLSM error code {code}"
        super().__init__(self.message)


class CorruptionError(AetherError):
    pass


class AetherIOError(AetherError):
    pass


class InvalidArgumentError(AetherError):
    pass


class AlreadyExistsError(AetherError):
    pass


class BusyError(AetherError):
    pass


class NetworkError(AetherError):
    pass


class FencedError(AetherError):
    """Raised when S3 manifest CAS fencing detects a newer writer epoch."""


class InternalError(AetherError):
    pass


class ClosedError(AetherError):
    """Raised when an operation is attempted on a closed AetherDB / handle."""


_ERROR_MAP = {
    StatusCode.CORRUPTION: CorruptionError,
    StatusCode.IO_ERROR: AetherIOError,
    StatusCode.INVALID_ARGUMENT: InvalidArgumentError,
    StatusCode.ALREADY_EXISTS: AlreadyExistsError,
    StatusCode.BUSY: BusyError,
    StatusCode.NETWORK_ERROR: NetworkError,
    StatusCode.FENCED: FencedError,
    StatusCode.INTERNAL_ERROR: InternalError,
}


def _raise_for_status(lib: ctypes.CDLL, code: int, err_ptr: ctypes.c_void_p) -> None:
    if code == StatusCode.OK:
        return
    msg = take_c_string(lib, err_ptr)
    exc_cls = _ERROR_MAP.get(code, AetherError)
    raise exc_cls(code, msg)


@dataclass
class S3Config:
    enabled: bool = False
    endpoint: str = "http://127.0.0.1:9000"
    bucket: str = "aether-lsm"
    prefix: str = "db/"
    region: str = "us-east-1"
    access_key: str = "aetheradmin"
    secret_key: str = "aethersecret"
    local_cache_budget_bytes: int = 0
    sync_upload: bool = True
    range_prefetch_blocks: int = 4


@dataclass
class TimeBucketRollup:
    min_level: int = 1
    bucket_size: int = 60
    sep: str = ":"


@dataclass
class Options:
    memtable_size_bytes: int = 64 * 1024 * 1024
    max_immutable_memtables: int = 4
    block_size_bytes: int = 4096
    target_file_size_base: int = 64 * 1024 * 1024
    l1_max_bytes: int = 256 * 1024 * 1024
    level_size_multiplier: int = 10
    max_levels: int = 7
    l0_compaction_trigger: int = 4
    l0_slowdown_trigger: int = 16
    l0_stop_trigger: int = 32
    bloom_bits_per_key_l0: int = 14
    bloom_bits_per_key_l1: int = 10
    use_ribbon_l2_plus: bool = True
    ribbon_fp_bits: int = 8
    block_cache_bytes: int = 128 * 1024 * 1024
    l0_compression: int = Compression.NONE
    l1_compression: int = Compression.LZ4
    deep_compression: int = Compression.ZSTD
    enable_wal: bool = True
    buffered_wal: bool = False
    sync_wal: bool = False
    use_mmap_reads: bool = True
    use_io_uring: bool = True
    verify_checksums: bool = True
    max_flush_threads: int = 1
    max_compaction_threads: int = 2
    enable_background_compaction: bool = True
    merge_operator: int = MergeOperatorKind.NONE
    string_append_delim: str = ","
    time_bucket_rollup: Optional[TimeBucketRollup] = None
    s3: S3Config = field(default_factory=S3Config)

    def _to_c_options(self, lib: ctypes.CDLL) -> ctypes.c_void_p:
        ptr = lib.aether_options_create()
        if not ptr:
            raise MemoryError("Failed to allocate aether_options_t")
        try:
            lib.aether_options_set_memtable_size_bytes(ptr, self.memtable_size_bytes)
            lib.aether_options_set_max_immutable_memtables(ptr, self.max_immutable_memtables)
            lib.aether_options_set_block_size_bytes(ptr, self.block_size_bytes)
            lib.aether_options_set_target_file_size_base(ptr, self.target_file_size_base)
            lib.aether_options_set_l1_max_bytes(ptr, self.l1_max_bytes)
            lib.aether_options_set_level_size_multiplier(ptr, self.level_size_multiplier)
            lib.aether_options_set_max_levels(ptr, self.max_levels)
            lib.aether_options_set_l0_triggers(
                ptr, self.l0_compaction_trigger, self.l0_slowdown_trigger, self.l0_stop_trigger
            )
            lib.aether_options_set_bloom_bits_per_key(
                ptr, self.bloom_bits_per_key_l0, self.bloom_bits_per_key_l1
            )
            lib.aether_options_set_ribbon(ptr, int(self.use_ribbon_l2_plus), self.ribbon_fp_bits)
            lib.aether_options_set_block_cache_bytes(ptr, self.block_cache_bytes)
            lib.aether_options_set_compression(
                ptr, self.l0_compression, self.l1_compression, self.deep_compression
            )
            lib.aether_options_set_wal(
                ptr, int(self.enable_wal), int(self.buffered_wal), int(self.sync_wal)
            )
            lib.aether_options_set_io(
                ptr, int(self.use_mmap_reads), int(self.use_io_uring), int(self.verify_checksums)
            )
            lib.aether_options_set_background_threads(
                ptr,
                self.max_flush_threads,
                self.max_compaction_threads,
                int(self.enable_background_compaction),
            )
            delim = _single_byte(self.string_append_delim, "string_append_delim", b",")
            lib.aether_options_set_merge_operator(ptr, self.merge_operator, delim)
            if self.time_bucket_rollup is not None:
                sep = _single_byte(self.time_bucket_rollup.sep, "time_bucket_rollup.sep", b":")
                lib.aether_options_set_time_bucket_rollup(
                    ptr,
                    self.time_bucket_rollup.min_level,
                    self.time_bucket_rollup.bucket_size,
                    sep,
                )
            else:
                lib.aether_options_clear_rollup_policy(ptr)

            lib.aether_options_set_s3(
                ptr,
                int(self.s3.enabled),
                self.s3.endpoint.encode("utf-8"),
                self.s3.bucket.encode("utf-8"),
                self.s3.prefix.encode("utf-8"),
                self.s3.region.encode("utf-8"),
                self.s3.access_key.encode("utf-8"),
                self.s3.secret_key.encode("utf-8"),
                self.s3.local_cache_budget_bytes,
                int(self.s3.sync_upload),
                self.s3.range_prefetch_blocks,
            )
            return ptr
        except Exception:
            lib.aether_options_destroy(ptr)
            raise


@dataclass
class WriteOptions:
    sync: bool = False
    disable_wal: bool = False

    def _to_c_ref(self):
        return ctypes.byref(CWriteOptions(sync=int(self.sync), disable_wal=int(self.disable_wal)))


@dataclass
class ReadOptions:
    snapshot_seq: int = 0
    verify_checksums: bool = False
    fill_cache: bool = True
    bypass_s3_prefetch: bool = False

    def _to_c_ref(self):
        return ctypes.byref(
            CReadOptions(
                snapshot_seq=self.snapshot_seq,
                verify_checksums=int(self.verify_checksums),
                fill_cache=int(self.fill_cache),
                bypass_s3_prefetch=int(self.bypass_s3_prefetch),
            )
        )


@dataclass(frozen=True)
class Stats:
    count: int
    sum: int
    min_val: int
    max_val: int

    def encode(self) -> bytes:
        return struct.pack("<4q", self.count, self.sum, self.min_val, self.max_val)

    @classmethod
    def decode(cls, raw: bytes) -> "Stats":
        if len(raw) != 32:
            raise ValueError(f"Expected 32-byte Stats payload, got {len(raw)} bytes")
        count, total, mn, mx = struct.unpack("<4q", raw)
        return cls(count=count, sum=total, min_val=mn, max_val=mx)


def encode_int64(value: int) -> bytes:
    return struct.pack("<q", value)


def decode_int64(raw: bytes) -> int:
    if len(raw) != 8:
        raise ValueError(f"Expected 8-byte int64 payload, got {len(raw)} bytes")
    return struct.unpack("<q", raw)[0]


@dataclass(frozen=True)
class Metrics:
    total_puts: int
    total_gets: int
    total_get_hits: int
    total_cache_hits: int
    total_filter_rejects: int
    range_deletes: int
    filter_false_positives: int
    cache_misses: int
    flushes: int
    compactions: int
    trivial_moves: int
    rollups_folded: int
    bytes_written_sst: int
    s3_uploads: int
    s3_range_reads: int
    s3_bytes_fetched: int
    local_sst_evictions: int
    write_stalls: int
    total_sst_bytes: int
    local_cached_sst_bytes: int
    manifest_epoch: int


class WriteBatch:
    """Atomic batch of Put, Delete, Merge, and DeleteRange operations."""

    def __init__(self) -> None:
        self._lib = load_lib()
        self._lock = threading.Lock()
        self._ptr = self._lib.aether_write_batch_create()
        if not self._ptr:
            raise MemoryError("Failed to allocate aether_write_batch_t")

    def _require_open_locked(self) -> ctypes.c_void_p:
        if not self._ptr:
            raise ClosedError(StatusCode.INVALID_ARGUMENT, "WriteBatch is closed")
        return self._ptr

    def put(self, key: BytesLike, value: BytesLike) -> "WriteBatch":
        kb, vb = _to_bytes(key), _to_bytes(value)
        with self._lock:
            self._lib.aether_write_batch_put(self._require_open_locked(), kb, len(kb), vb, len(vb))
        return self

    def delete(self, key: BytesLike) -> "WriteBatch":
        kb = _to_bytes(key)
        with self._lock:
            self._lib.aether_write_batch_delete(self._require_open_locked(), kb, len(kb))
        return self

    def merge(self, key: BytesLike, delta: BytesLike) -> "WriteBatch":
        kb, db = _to_bytes(key), _to_bytes(delta)
        with self._lock:
            self._lib.aether_write_batch_merge(self._require_open_locked(), kb, len(kb), db, len(db))
        return self

    def delete_range(self, start_key: BytesLike, end_key: BytesLike) -> "WriteBatch":
        sb, eb = _to_bytes(start_key), _to_bytes(end_key)
        with self._lock:
            self._lib.aether_write_batch_delete_range(self._require_open_locked(), sb, len(sb), eb, len(eb))
        return self

    def clear(self) -> None:
        with self._lock:
            if self._ptr:
                self._lib.aether_write_batch_clear(self._ptr)

    def __len__(self) -> int:
        with self._lock:
            if not self._ptr:
                return 0
            return int(self._lib.aether_write_batch_count(self._ptr))

    def close(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:
            return
        with lock:
            ptr = self._ptr
            self._ptr = None
        if ptr:
            self._lib.aether_write_batch_destroy(ptr)

    def __enter__(self) -> "WriteBatch":
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


class Snapshot:
    """Point-in-time MVCC snapshot handle (GC-safe via C++ shared_ptr pinning)."""

    def __init__(self, lib: ctypes.CDLL, ptr: ctypes.c_void_p) -> None:
        self._lib = lib
        self._lock = threading.Lock()
        self._ptr = ptr
        self._seq = int(lib.aether_snapshot_seq(ptr))

    @property
    def seq(self) -> int:
        return self._seq

    def read_options(
        self,
        *,
        verify_checksums: bool = False,
        fill_cache: bool = True,
        bypass_s3_prefetch: bool = False,
    ) -> ReadOptions:
        return ReadOptions(
            snapshot_seq=self._seq,
            verify_checksums=verify_checksums,
            fill_cache=fill_cache,
            bypass_s3_prefetch=bypass_s3_prefetch,
        )

    def release(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:
            return
        with lock:
            ptr = self._ptr
            self._ptr = None
        if ptr:
            self._lib.aether_snapshot_release(ptr)

    def close(self) -> None:
        self.release()

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *args) -> None:
        self.release()

    def __del__(self) -> None:
        self.release()


class DBIterator:
    """Ordered range scan iterator (supports manual Seek/Next and Python `for k, v in it:`)."""

    def __init__(self, lib: ctypes.CDLL, ptr: ctypes.c_void_p) -> None:
        self._lib = lib
        self._lock = threading.Lock()
        self._ptr = ptr
        self._positioned = False

    def _require_open_locked(self) -> ctypes.c_void_p:
        if not self._ptr:
            raise ClosedError(StatusCode.INVALID_ARGUMENT, "Iterator is closed")
        return self._ptr

    def seek_to_first(self) -> "DBIterator":
        with self._lock:
            self._lib.aether_iterator_seek_to_first(self._require_open_locked())
            self._positioned = True
        return self

    def seek(self, target: BytesLike) -> "DBIterator":
        tb = _to_bytes(target)
        with self._lock:
            self._lib.aether_iterator_seek(self._require_open_locked(), tb, len(tb))
            self._positioned = True
        return self

    def next(self) -> None:
        with self._lock:
            self._lib.aether_iterator_next(self._require_open_locked())

    def valid(self) -> bool:
        with self._lock:
            if not self._ptr:
                return False
            return bool(self._lib.aether_iterator_valid(self._ptr))

    def key(self) -> Optional[bytes]:
        """Returns current key bytes, or None if the iterator is not valid."""
        sc = _scratch()
        with self._lock:
            ptr = self._lib.aether_iterator_key(self._require_open_locked(), sc.klen_ref)
            if not ptr:
                return None
            return ctypes.string_at(ptr, sc.klen.value)

    def value(self) -> Optional[bytes]:
        """Returns current value bytes, or None if the iterator is not valid."""
        sc = _scratch()
        with self._lock:
            ptr = self._lib.aether_iterator_value(self._require_open_locked(), sc.vlen_ref)
            if not ptr:
                return None
            return ctypes.string_at(ptr, sc.vlen.value)

    def items(self, *, prefix: Optional[BytesLike] = None) -> TypingIterator[Tuple[bytes, bytes]]:
        """Yields `(key, value)` pairs. Always resets to prefix or first key if unpositioned."""
        if prefix is not None:
            pb = _to_bytes(prefix)
            self.seek(pb)
            while True:
                k = self.key()
                if k is None or not k.startswith(pb):
                    break
                v = self.value()
                yield k, (v if v is not None else b"")
                self.next()
        else:
            if not self._positioned:
                self.seek_to_first()
            while True:
                k = self.key()
                if k is None:
                    break
                v = self.value()
                yield k, (v if v is not None else b"")
                self.next()

    def __iter__(self) -> TypingIterator[Tuple[bytes, bytes]]:
        return self.items()

    def close(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:
            return
        with lock:
            ptr = self._ptr
            self._ptr = None
        if ptr:
            self._lib.aether_iterator_destroy(ptr)

    def __enter__(self) -> "DBIterator":
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


class AetherDB:
    """Thread-safe AetherLSM database handle with concurrent-close UAF protection."""

    def __init__(self, lib: ctypes.CDLL, ptr: ctypes.c_void_p) -> None:
        self._lib = lib
        self._ptr: Optional[ctypes.c_void_p] = ptr
        self._gate_lock = threading.Lock()
        self._gate_cond = threading.Condition(self._gate_lock)
        self._active_ops = 0
        self._closing = False

    def _enter_op(self) -> ctypes.c_void_p:
        with self._gate_lock:
            if self._closing or not self._ptr:
                raise ClosedError(StatusCode.INVALID_ARGUMENT, "AetherDB is closed")
            self._active_ops += 1
            return self._ptr

    def _leave_op(self) -> None:
        with self._gate_lock:
            self._active_ops -= 1
            if self._active_ops == 0 and self._closing:
                self._gate_cond.notify_all()

    @classmethod
    def version(cls) -> str:
        lib = load_lib()
        return lib.aether_version_string().decode("utf-8")

    @classmethod
    def open(cls, db_dir: PathLike, options: Optional[Options] = None) -> "AetherDB":
        lib = load_lib()
        dir_str = os.fspath(db_dir)
        dir_bytes = dir_str if isinstance(dir_str, bytes) else str(dir_str).encode("utf-8")
        opts_ptr = options._to_c_options(lib) if options is not None else None
        db_ptr = ctypes.c_void_p(0)
        err_ptr = ctypes.c_void_p(0)
        try:
            code = lib.aether_db_open(
                dir_bytes,
                opts_ptr,
                ctypes.byref(db_ptr),
                ctypes.byref(err_ptr),
            )
            _raise_for_status(lib, code, err_ptr)
            return cls(lib, db_ptr)
        finally:
            if opts_ptr:
                lib.aether_options_destroy(opts_ptr)

    def put(
        self,
        key: BytesLike,
        value: BytesLike,
        write_options: Optional[WriteOptions] = None,
    ) -> None:
        kb, vb = _to_bytes(key), _to_bytes(value)
        cwo = write_options._to_c_ref() if write_options is not None else None
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_put(ptr, kb, len(kb), vb, len(vb), cwo, sc.err_ptr_ref)
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
        finally:
            self._leave_op()

    def delete(
        self, key: BytesLike, write_options: Optional[WriteOptions] = None
    ) -> None:
        kb = _to_bytes(key)
        cwo = write_options._to_c_ref() if write_options is not None else None
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_delete(ptr, kb, len(kb), cwo, sc.err_ptr_ref)
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
        finally:
            self._leave_op()

    def merge(
        self,
        key: BytesLike,
        delta: BytesLike,
        write_options: Optional[WriteOptions] = None,
    ) -> None:
        kb, db = _to_bytes(key), _to_bytes(delta)
        cwo = write_options._to_c_ref() if write_options is not None else None
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_merge(ptr, kb, len(kb), db, len(db), cwo, sc.err_ptr_ref)
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
        finally:
            self._leave_op()

    def delete_range(
        self,
        start_key: BytesLike,
        end_key: BytesLike,
        write_options: Optional[WriteOptions] = None,
    ) -> None:
        sb, eb = _to_bytes(start_key), _to_bytes(end_key)
        cwo = write_options._to_c_ref() if write_options is not None else None
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_delete_range(ptr, sb, len(sb), eb, len(eb), cwo, sc.err_ptr_ref)
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
        finally:
            self._leave_op()

    def write(
        self, batch: WriteBatch, write_options: Optional[WriteOptions] = None
    ) -> None:
        cwo = write_options._to_c_ref() if write_options is not None else None
        sc = _scratch()
        with batch._lock:
            bptr = batch._require_open_locked()
            ptr = self._enter_op()
            try:
                sc.err_ptr.value = 0
                code = self._lib.aether_db_write(ptr, bptr, cwo, sc.err_ptr_ref)
                if code != StatusCode.OK:
                    _raise_for_status(self._lib, code, sc.err_ptr)
            finally:
                self._leave_op()

    def get(
        self, key: BytesLike, read_options: Optional[ReadOptions] = None
    ) -> Optional[bytes]:
        kb = _to_bytes(key)
        cro = read_options._to_c_ref() if read_options is not None else None
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.val_ptr.value = 0
            sc.val_len.value = 0
            sc.err_ptr.value = 0
            code = self._lib.aether_db_get(
                ptr, kb, len(kb), cro, sc.val_ptr_ref, sc.val_len_ref, sc.err_ptr_ref
            )
            if code == StatusCode.NOT_FOUND:
                return None
            if code != StatusCode.OK:
                if sc.val_ptr.value:
                    self._lib.aether_free(sc.val_ptr)
                _raise_for_status(self._lib, code, sc.err_ptr)
            vp = sc.val_ptr.value
            if not vp:
                return b""
            try:
                return ctypes.string_at(vp, sc.val_len.value)
            finally:
                self._lib.aether_free(vp)
        finally:
            self._leave_op()

    def multi_get(
        self,
        keys: Sequence[BytesLike],
        read_options: Optional[ReadOptions] = None,
    ) -> List[Optional[bytes]]:
        n = len(keys)
        if n == 0:
            return []
        key_bytes = [_to_bytes(k) for k in keys]
        ptr_arr_ty, len_arr_ty = _multi_get_array_types(n)
        c_keys = ptr_arr_ty(*(ctypes.cast(b, ctypes.c_void_p).value for b in key_bytes))
        c_lens = len_arr_ty(*(len(b) for b in key_bytes))
        cro = read_options._to_c_ref() if read_options is not None else None
        res = CMultiGetResult()
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_multi_get(
                ptr, c_keys, c_lens, n, cro, ctypes.byref(res), sc.err_ptr_ref
            )
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
            try:
                out: List[Optional[bytes]] = []
                for i in range(res.count):
                    st = res.codes[i]
                    if st == StatusCode.OK:
                        vp = res.values[i]
                        vl = res.value_lens[i]
                        out.append(ctypes.string_at(vp, vl) if vp else b"")
                    elif st == StatusCode.NOT_FOUND:
                        out.append(None)
                    else:
                        emsg = ""
                        if res.errors and res.errors[i]:
                            emsg = ctypes.cast(res.errors[i], ctypes.c_char_p).value.decode(
                                "utf-8", errors="replace"
                            )
                        exc_cls = _ERROR_MAP.get(st, AetherError)
                        raise exc_cls(st, emsg)
                return out
            finally:
                self._lib.aether_multi_get_result_free(ctypes.byref(res))
        finally:
            self._leave_op()

    def snapshot(self) -> Snapshot:
        ptr = self._enter_op()
        try:
            sptr = self._lib.aether_db_get_snapshot(ptr)
            if not sptr:
                raise InternalError(StatusCode.INTERNAL_ERROR, "Failed to acquire snapshot")
            return Snapshot(self._lib, sptr)
        finally:
            self._leave_op()

    def iterator(self, read_options: Optional[ReadOptions] = None) -> DBIterator:
        cro = read_options._to_c_ref() if read_options is not None else None
        ptr = self._enter_op()
        try:
            iptr = self._lib.aether_db_new_iterator(ptr, cro)
            if not iptr:
                raise InternalError(StatusCode.INTERNAL_ERROR, "Failed to create iterator")
            return DBIterator(self._lib, iptr)
        finally:
            self._leave_op()

    def flush(self, wait: bool = True) -> None:
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_flush(ptr, int(wait), sc.err_ptr_ref)
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
        finally:
            self._leave_op()

    def compact_all(self) -> None:
        sc = _scratch()
        ptr = self._enter_op()
        try:
            sc.err_ptr.value = 0
            code = self._lib.aether_db_compact_all(ptr, sc.err_ptr_ref)
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, sc.err_ptr)
        finally:
            self._leave_op()

    def evict_all_local_ssts_to_s3(self) -> int:
        ptr = self._enter_op()
        try:
            return int(self._lib.aether_db_evict_all_local_ssts_to_s3(ptr))
        finally:
            self._leave_op()

    def num_files_at_level(self, level: int) -> int:
        ptr = self._enter_op()
        try:
            return int(self._lib.aether_db_num_files_at_level(ptr, level))
        finally:
            self._leave_op()

    def metrics(self) -> Metrics:
        cm = CMetrics()
        ptr = self._enter_op()
        try:
            code = self._lib.aether_db_get_metrics(ptr, ctypes.byref(cm))
            if code != StatusCode.OK:
                exc_cls = _ERROR_MAP.get(code, AetherError)
                raise exc_cls(code, "Failed to read metrics")
            return Metrics(**{f[0]: getattr(cm, f[0]) for f in CMetrics._fields_})
        finally:
            self._leave_op()

    def close(self) -> None:
        gate = getattr(self, "_gate_lock", None)
        if gate is None:
            return
        with gate:
            if not self._ptr:
                return
            self._closing = True
            while self._active_ops > 0:
                self._gate_cond.wait()
            ptr = self._ptr
            self._ptr = None
        if not ptr:
            return
        err = ctypes.c_void_p(0)
        try:
            code = self._lib.aether_db_close(ptr, ctypes.byref(err))
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, err)
        finally:
            self._lib.aether_db_destroy(ptr)

    def __enter__(self) -> "AetherDB":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None:
            try:
                self.close()
            except Exception:
                pass
        else:
            self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


class LocalS3Server:
    """Thread-safe embedded S3-compatible HTTP/1.1 + AWS SigV4 server."""

    def __init__(
        self,
        storage_dir: PathLike,
        access_key: str = "aetheradmin",
        secret_key: str = "aethersecret",
        region: str = "us-east-1",
        verify_sigv4: bool = True,
    ) -> None:
        self._lib = load_lib()
        self._lock = threading.RLock()
        dir_str = os.fspath(storage_dir)
        dir_bytes = dir_str if isinstance(dir_str, bytes) else str(dir_str).encode("utf-8")
        self._ptr = self._lib.aether_local_s3_create(
            dir_bytes,
            access_key.encode("utf-8"),
            secret_key.encode("utf-8"),
            region.encode("utf-8"),
            int(verify_sigv4),
        )
        if not self._ptr:
            raise MemoryError("Failed to create LocalS3Server")

    def _require_open_locked(self) -> ctypes.c_void_p:
        if not self._ptr:
            raise ClosedError(StatusCode.INVALID_ARGUMENT, "LocalS3Server is closed")
        return self._ptr

    def start(self, port: int = 0) -> str:
        with self._lock:
            ptr = self._require_open_locked()
            err = ctypes.c_void_p(0)
            code = self._lib.aether_local_s3_start(ptr, port, ctypes.byref(err))
            if code != StatusCode.OK:
                _raise_for_status(self._lib, code, err)
            return self.endpoint

    def stop(self) -> None:
        with self._lock:
            if self._ptr:
                self._lib.aether_local_s3_stop(self._ptr)

    @property
    def port(self) -> int:
        with self._lock:
            return int(self._lib.aether_local_s3_port(self._ptr)) if self._ptr else 0

    @property
    def endpoint(self) -> str:
        with self._lock:
            if not self._ptr:
                return ""
            raw = self._lib.aether_local_s3_endpoint(self._ptr)
            return take_c_string(self._lib, ctypes.c_void_p(raw))

    @property
    def request_count(self) -> int:
        with self._lock:
            return int(self._lib.aether_local_s3_request_count(self._ptr)) if self._ptr else 0

    @property
    def range_read_count(self) -> int:
        with self._lock:
            return int(self._lib.aether_local_s3_range_read_count(self._ptr)) if self._ptr else 0

    @property
    def bytes_served(self) -> int:
        with self._lock:
            return int(self._lib.aether_local_s3_bytes_served(self._ptr)) if self._ptr else 0

    @property
    def bytes_stored(self) -> int:
        with self._lock:
            return int(self._lib.aether_local_s3_bytes_stored(self._ptr)) if self._ptr else 0

    def close(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:
            return
        with lock:
            ptr = self._ptr
            self._ptr = None
            if ptr:
                self._lib.aether_local_s3_stop(ptr)
                self._lib.aether_local_s3_destroy(ptr)

    def __enter__(self) -> "LocalS3Server":
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()
