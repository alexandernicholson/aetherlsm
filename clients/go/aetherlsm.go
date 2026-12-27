// Package aetherlsm provides idiomatic, race-free Go cgo bindings for AetherLSM.
//
// By default cgo links against ../../build/libaetherlsm.so relative to this package.
// External modules can override paths via CGO_CFLAGS and CGO_LDFLAGS.
package aetherlsm

/*
#cgo CFLAGS: -I${SRCDIR}/../../include
#cgo LDFLAGS: -L${SRCDIR}/../../build -laetherlsm -Wl,-rpath,${SRCDIR}/../../build

#include <stdlib.h>
#include "aether/c_api.h"
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
)

// StatusCode mirrors aether_status_code_t.
type StatusCode int

const (
	StatusOK              StatusCode = C.AETHER_OK
	StatusNotFound        StatusCode = C.AETHER_NOT_FOUND
	StatusCorruption      StatusCode = C.AETHER_CORRUPTION
	StatusIOError         StatusCode = C.AETHER_IO_ERROR
	StatusInvalidArgument StatusCode = C.AETHER_INVALID_ARGUMENT
	StatusAlreadyExists   StatusCode = C.AETHER_ALREADY_EXISTS
	StatusBusy            StatusCode = C.AETHER_BUSY
	StatusNetworkError    StatusCode = C.AETHER_NETWORK_ERROR
	StatusFenced          StatusCode = C.AETHER_FENCED
	StatusInternalError   StatusCode = C.AETHER_INTERNAL_ERROR
)

// Sentinel errors compatible with errors.Is().
var (
	ErrNotFound        = errors.New("aetherlsm: not found")
	ErrCorruption      = errors.New("aetherlsm: corruption")
	ErrIO              = errors.New("aetherlsm: io error")
	ErrInvalidArgument = errors.New("aetherlsm: invalid argument")
	ErrAlreadyExists   = errors.New("aetherlsm: already exists")
	ErrBusy            = errors.New("aetherlsm: busy")
	ErrNetwork         = errors.New("aetherlsm: network error")
	ErrFenced          = errors.New("aetherlsm: fenced")
	ErrInternal        = errors.New("aetherlsm: internal error")
	ErrClosed          = errors.New("aetherlsm: handle closed")
)

// Error wraps an AetherLSM status code and diagnostic message.
type Error struct {
	Code    StatusCode
	Message string
}

func (e *Error) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("aetherlsm error code %d", e.Code)
}

func (e *Error) Unwrap() error {
	switch e.Code {
	case StatusNotFound:
		return ErrNotFound
	case StatusCorruption:
		return ErrCorruption
	case StatusIOError:
		return ErrIO
	case StatusInvalidArgument:
		return ErrInvalidArgument
	case StatusAlreadyExists:
		return ErrAlreadyExists
	case StatusBusy:
		return ErrBusy
	case StatusNetworkError:
		return ErrNetwork
	case StatusFenced:
		return ErrFenced
	case StatusInternalError:
		return ErrInternal
	default:
		return nil
	}
}

func takeCError(code C.aether_status_code_t, errPtr *C.char) error {
	if code == C.AETHER_OK {
		if errPtr != nil {
			C.aether_free(unsafe.Pointer(errPtr))
		}
		return nil
	}
	var msg string
	if errPtr != nil {
		msg = C.GoString(errPtr)
		C.aether_free(unsafe.Pointer(errPtr))
	}
	return &Error{Code: StatusCode(code), Message: msg}
}

func bytesSliceToC(b []byte) (*C.char, C.size_t) {
	if len(b) == 0 {
		return nil, 0
	}
	return (*C.char)(unsafe.Pointer(&b[0])), C.size_t(len(b))
}

func copyCBytes(ptr *C.char, length C.size_t) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	if uint64(length) > math.MaxInt32 {
		return nil, fmt.Errorf("%w: value size %d exceeds 2 GiB cgo limit", ErrInternal, uint64(length))
	}
	return C.GoBytes(unsafe.Pointer(ptr), C.int(length)), nil
}

func checkNoNul(s, field string) error {
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("%w: %s contains interior NUL byte", ErrInvalidArgument, field)
	}
	return nil
}

// Compression configures per-level SSTable compression.
type Compression int

const (
	CompressionNone Compression = C.AETHER_COMPRESSION_NONE
	CompressionLZ4  Compression = C.AETHER_COMPRESSION_LZ4
	CompressionZstd Compression = C.AETHER_COMPRESSION_ZSTD
)

// MergeOperatorKind selects a built-in associative merge operator.
type MergeOperatorKind int

const (
	MergeNone         MergeOperatorKind = C.AETHER_MERGE_NONE
	MergeInt64Add     MergeOperatorKind = C.AETHER_MERGE_INT64_ADD
	MergeStatsRollup  MergeOperatorKind = C.AETHER_MERGE_STATS_ROLLUP
	MergeStringAppend MergeOperatorKind = C.AETHER_MERGE_STRING_APPEND
)

// S3Config configures infinite S3 object-storage tiering.
type S3Config struct {
	Enabled               bool
	Endpoint              string
	Bucket                string
	Prefix                string
	Region                string
	AccessKey             string
	SecretKey             string
	LocalCacheBudgetBytes uint64
	SyncUpload            bool
	RangePrefetchBlocks   uint32
}

// TimeBucketRollup configures compaction-time timestamp downsampling.
type TimeBucketRollup struct {
	MinLevel   uint32
	BucketSize uint64
	Sep        byte
}

// Options configures AetherDB.
type Options struct {
	MemtableSizeBytes          uint64
	MaxImmutableMemtables      uint64
	BlockSizeBytes             uint64
	TargetFileSizeBase         uint64
	L1MaxBytes                 uint64
	LevelSizeMultiplier        uint32
	MaxLevels                  uint32
	L0CompactionTrigger        uint32
	L0SlowdownTrigger          uint32
	L0StopTrigger              uint32
	BloomBitsPerKeyL0          uint32
	BloomBitsPerKeyL1          uint32
	UseRibbonL2Plus            bool
	RibbonFpBits               uint32
	BlockCacheBytes            uint64
	L0Compression              Compression
	L1Compression              Compression
	DeepCompression            Compression
	EnableWAL                  bool
	BufferedWAL                bool
	SyncWAL                    bool
	UseMmapReads               bool
	UseIoUring                 bool
	VerifyChecksums            bool
	MaxFlushThreads            uint32
	MaxCompactionThreads       uint32
	EnableBackgroundCompaction bool
	MergeOperator              MergeOperatorKind
	StringAppendDelim          byte
	TimeBucketRollup           *TimeBucketRollup
	S3                         S3Config
}

// DefaultOptions returns production defaults matching C++ aether::Options.
func DefaultOptions() Options {
	return Options{
		MemtableSizeBytes:          64 * 1024 * 1024,
		MaxImmutableMemtables:      4,
		BlockSizeBytes:             4096,
		TargetFileSizeBase:         64 * 1024 * 1024,
		L1MaxBytes:                 256 * 1024 * 1024,
		LevelSizeMultiplier:        10,
		MaxLevels:                  7,
		L0CompactionTrigger:        4,
		L0SlowdownTrigger:          16,
		L0StopTrigger:              32,
		BloomBitsPerKeyL0:          14,
		BloomBitsPerKeyL1:          10,
		UseRibbonL2Plus:            true,
		RibbonFpBits:               8,
		BlockCacheBytes:            128 * 1024 * 1024,
		L0Compression:              CompressionNone,
		L1Compression:              CompressionLZ4,
		DeepCompression:            CompressionZstd,
		EnableWAL:                  true,
		BufferedWAL:                false,
		SyncWAL:                    false,
		UseMmapReads:               true,
		UseIoUring:                 true,
		VerifyChecksums:            true,
		MaxFlushThreads:            1,
		MaxCompactionThreads:       2,
		EnableBackgroundCompaction: true,
		MergeOperator:              MergeNone,
		StringAppendDelim:          ',',
		S3: S3Config{
			Enabled:             false,
			Endpoint:            "http://127.0.0.1:9000",
			Bucket:              "aether-lsm",
			Prefix:              "db/",
			Region:              "us-east-1",
			AccessKey:           "aetheradmin",
			SecretKey:           "aethersecret",
			SyncUpload:          true,
			RangePrefetchBlocks: 4,
		},
	}
}

func boolToU8(b bool) C.uint8_t {
	if b {
		return 1
	}
	return 0
}

func (o *Options) toCOptions() (*C.aether_options_t, error) {
	if err := checkNoNul(o.S3.Endpoint, "s3.endpoint"); err != nil {
		return nil, err
	}
	if err := checkNoNul(o.S3.Bucket, "s3.bucket"); err != nil {
		return nil, err
	}
	if err := checkNoNul(o.S3.Prefix, "s3.prefix"); err != nil {
		return nil, err
	}
	if err := checkNoNul(o.S3.Region, "s3.region"); err != nil {
		return nil, err
	}
	if err := checkNoNul(o.S3.AccessKey, "s3.access_key"); err != nil {
		return nil, err
	}
	if err := checkNoNul(o.S3.SecretKey, "s3.secret_key"); err != nil {
		return nil, err
	}

	co := C.aether_options_create()
	if co == nil {
		return nil, fmt.Errorf("%w: failed to allocate aether_options_t", ErrInternal)
	}
	C.aether_options_set_memtable_size_bytes(co, C.size_t(o.MemtableSizeBytes))
	C.aether_options_set_max_immutable_memtables(co, C.size_t(o.MaxImmutableMemtables))
	C.aether_options_set_block_size_bytes(co, C.size_t(o.BlockSizeBytes))
	C.aether_options_set_target_file_size_base(co, C.size_t(o.TargetFileSizeBase))
	C.aether_options_set_l1_max_bytes(co, C.size_t(o.L1MaxBytes))
	C.aether_options_set_level_size_multiplier(co, C.uint32_t(o.LevelSizeMultiplier))
	C.aether_options_set_max_levels(co, C.uint32_t(o.MaxLevels))
	C.aether_options_set_l0_triggers(co, C.uint32_t(o.L0CompactionTrigger), C.uint32_t(o.L0SlowdownTrigger), C.uint32_t(o.L0StopTrigger))
	C.aether_options_set_bloom_bits_per_key(co, C.uint32_t(o.BloomBitsPerKeyL0), C.uint32_t(o.BloomBitsPerKeyL1))
	C.aether_options_set_ribbon(co, boolToU8(o.UseRibbonL2Plus), C.uint32_t(o.RibbonFpBits))
	C.aether_options_set_block_cache_bytes(co, C.size_t(o.BlockCacheBytes))
	C.aether_options_set_compression(co, C.aether_compression_t(o.L0Compression), C.aether_compression_t(o.L1Compression), C.aether_compression_t(o.DeepCompression))
	C.aether_options_set_wal(co, boolToU8(o.EnableWAL), boolToU8(o.BufferedWAL), boolToU8(o.SyncWAL))
	C.aether_options_set_io(co, boolToU8(o.UseMmapReads), boolToU8(o.UseIoUring), boolToU8(o.VerifyChecksums))
	C.aether_options_set_background_threads(co, C.uint32_t(o.MaxFlushThreads), C.uint32_t(o.MaxCompactionThreads), boolToU8(o.EnableBackgroundCompaction))
	delim := o.StringAppendDelim
	if delim == 0 {
		delim = ','
	}
	C.aether_options_set_merge_operator(co, C.aether_merge_operator_kind_t(o.MergeOperator), C.char(delim))
	if o.TimeBucketRollup != nil {
		sep := o.TimeBucketRollup.Sep
		if sep == 0 {
			sep = ':'
		}
		C.aether_options_set_time_bucket_rollup(co, C.uint32_t(o.TimeBucketRollup.MinLevel), C.uint64_t(o.TimeBucketRollup.BucketSize), C.char(sep))
	} else {
		C.aether_options_clear_rollup_policy(co)
	}

	cEndpoint := C.CString(o.S3.Endpoint)
	cBucket := C.CString(o.S3.Bucket)
	cPrefix := C.CString(o.S3.Prefix)
	cRegion := C.CString(o.S3.Region)
	cAccess := C.CString(o.S3.AccessKey)
	cSecret := C.CString(o.S3.SecretKey)
	defer func() {
		C.free(unsafe.Pointer(cEndpoint))
		C.free(unsafe.Pointer(cBucket))
		C.free(unsafe.Pointer(cPrefix))
		C.free(unsafe.Pointer(cRegion))
		C.free(unsafe.Pointer(cAccess))
		C.free(unsafe.Pointer(cSecret))
	}()
	C.aether_options_set_s3(
		co,
		boolToU8(o.S3.Enabled),
		cEndpoint, cBucket, cPrefix, cRegion, cAccess, cSecret,
		C.uint64_t(o.S3.LocalCacheBudgetBytes),
		boolToU8(o.S3.SyncUpload),
		C.uint32_t(o.S3.RangePrefetchBlocks),
	)
	return co, nil
}

// WriteOptions controls per-write durability.
type WriteOptions struct {
	Sync       bool
	DisableWAL bool
}

// ReadOptions controls snapshot visibility, checksums, and caching.
type ReadOptions struct {
	SnapshotSeq      uint64
	VerifyChecksums  bool
	FillCache        bool
	BypassS3Prefetch bool
}

// DefaultReadOptions returns default ReadOptions with FillCache enabled.
func DefaultReadOptions() ReadOptions {
	return ReadOptions{FillCache: true}
}

// Stats matches StatsRollupMergeOperator::Stats (32-byte little-endian binary payload).
type Stats struct {
	Count  int64
	Sum    int64
	MinVal int64
	MaxVal int64
}

// Encode serializes Stats to a 32-byte little-endian slice.
func (s Stats) Encode() []byte {
	buf := make([]byte, 32)
	binary.LittleEndian.PutUint64(buf[0:8], uint64(s.Count))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(s.Sum))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(s.MinVal))
	binary.LittleEndian.PutUint64(buf[24:32], uint64(s.MaxVal))
	return buf
}

// DecodeStats decodes a 32-byte little-endian Stats payload.
func DecodeStats(raw []byte) (Stats, error) {
	if len(raw) != 32 {
		return Stats{}, fmt.Errorf("%w: expected 32-byte Stats, got %d", ErrInvalidArgument, len(raw))
	}
	return Stats{
		Count:  int64(binary.LittleEndian.Uint64(raw[0:8])),
		Sum:    int64(binary.LittleEndian.Uint64(raw[8:16])),
		MinVal: int64(binary.LittleEndian.Uint64(raw[16:24])),
		MaxVal: int64(binary.LittleEndian.Uint64(raw[24:32])),
	}, nil
}

// EncodeInt64 serializes an int64 counter delta in little-endian format.
func EncodeInt64(v int64) []byte {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, uint64(v))
	return buf
}

// DecodeInt64 decodes an 8-byte little-endian int64 value.
func DecodeInt64(raw []byte) (int64, error) {
	if len(raw) != 8 {
		return 0, fmt.Errorf("%w: expected 8-byte int64, got %d", ErrInvalidArgument, len(raw))
	}
	return int64(binary.LittleEndian.Uint64(raw)), nil
}

// Metrics is a snapshot of live engine statistics.
type Metrics struct {
	TotalPuts            uint64
	TotalGets            uint64
	TotalGetHits         uint64
	TotalCacheHits       uint64
	TotalFilterRejects   uint64
	RangeDeletes         uint64
	FilterFalsePositives uint64
	CacheMisses          uint64
	Flushes              uint64
	Compactions          uint64
	TrivialMoves         uint64
	RollupsFolded        uint64
	BytesWrittenSST      uint64
	S3Uploads            uint64
	S3RangeReads         uint64
	S3BytesFetched       uint64
	LocalSSTEvictions    uint64
	WriteStalls          uint64
	TotalSSTBytes        uint64
	LocalCachedSSTBytes  uint64
	ManifestEpoch        uint64
}

// Version returns the underlying AetherLSM engine version string.
func Version() string {
	return C.GoString(C.aether_version_string())
}

// WriteBatch holds an atomic sequence of write operations. Not safe for concurrent use.
type WriteBatch struct {
	ptr *C.aether_write_batch_t
}

func NewWriteBatch() *WriteBatch {
	p := C.aether_write_batch_create()
	if p == nil {
		panic("aetherlsm: failed to allocate aether_write_batch_t")
	}
	wb := &WriteBatch{ptr: p}
	runtime.SetFinalizer(wb, (*WriteBatch).Close)
	return wb
}

func (wb *WriteBatch) Put(key, value []byte) *WriteBatch {
	if wb.ptr == nil {
		return wb
	}
	kp, kl := bytesSliceToC(key)
	vp, vl := bytesSliceToC(value)
	C.aether_write_batch_put(wb.ptr, kp, kl, vp, vl)
	runtime.KeepAlive(key)
	runtime.KeepAlive(value)
	runtime.KeepAlive(wb)
	return wb
}

func (wb *WriteBatch) Delete(key []byte) *WriteBatch {
	if wb.ptr == nil {
		return wb
	}
	kp, kl := bytesSliceToC(key)
	C.aether_write_batch_delete(wb.ptr, kp, kl)
	runtime.KeepAlive(key)
	runtime.KeepAlive(wb)
	return wb
}

func (wb *WriteBatch) Merge(key, delta []byte) *WriteBatch {
	if wb.ptr == nil {
		return wb
	}
	kp, kl := bytesSliceToC(key)
	dp, dl := bytesSliceToC(delta)
	C.aether_write_batch_merge(wb.ptr, kp, kl, dp, dl)
	runtime.KeepAlive(key)
	runtime.KeepAlive(delta)
	runtime.KeepAlive(wb)
	return wb
}

func (wb *WriteBatch) DeleteRange(startKey, endKey []byte) *WriteBatch {
	if wb.ptr == nil {
		return wb
	}
	sp, sl := bytesSliceToC(startKey)
	ep, el := bytesSliceToC(endKey)
	C.aether_write_batch_delete_range(wb.ptr, sp, sl, ep, el)
	runtime.KeepAlive(startKey)
	runtime.KeepAlive(endKey)
	runtime.KeepAlive(wb)
	return wb
}

func (wb *WriteBatch) Clear() {
	if wb.ptr != nil {
		C.aether_write_batch_clear(wb.ptr)
		runtime.KeepAlive(wb)
	}
}

func (wb *WriteBatch) Count() int {
	if wb.ptr == nil {
		return 0
	}
	n := int(C.aether_write_batch_count(wb.ptr))
	runtime.KeepAlive(wb)
	return n
}

func (wb *WriteBatch) Close() {
	if wb.ptr != nil {
		C.aether_write_batch_destroy(wb.ptr)
		wb.ptr = nil
		runtime.SetFinalizer(wb, nil)
	}
}

// Snapshot represents a consistent point-in-time MVCC watermark.
type Snapshot struct {
	mu  sync.Mutex
	ptr *C.aether_snapshot_t
	seq uint64
}

func (s *Snapshot) Seq() uint64 {
	return s.seq
}

func (s *Snapshot) ReadOptions() *ReadOptions {
	return &ReadOptions{SnapshotSeq: s.seq, FillCache: true}
}

func (s *Snapshot) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr != nil {
		C.aether_snapshot_release(s.ptr)
		s.ptr = nil
		runtime.SetFinalizer(s, nil)
	}
}

// Iterator provides ordered range scans. Not safe for concurrent use across goroutines.
type Iterator struct {
	ptr *C.aether_iterator_t
}

func (it *Iterator) SeekToFirst() {
	if it.ptr != nil {
		C.aether_iterator_seek_to_first(it.ptr)
		runtime.KeepAlive(it)
	}
}

func (it *Iterator) Seek(target []byte) {
	if it.ptr == nil {
		return
	}
	tp, tl := bytesSliceToC(target)
	C.aether_iterator_seek(it.ptr, tp, tl)
	runtime.KeepAlive(target)
	runtime.KeepAlive(it)
}

func (it *Iterator) Next() {
	if it.ptr != nil {
		C.aether_iterator_next(it.ptr)
		runtime.KeepAlive(it)
	}
}

func (it *Iterator) Valid() bool {
	if it.ptr == nil {
		return false
	}
	ok := C.aether_iterator_valid(it.ptr) != 0
	runtime.KeepAlive(it)
	return ok
}

// KeyView returns a zero-copy slice valid only until the next Seek/Next/Close call (nil if invalid).
func (it *Iterator) KeyView() []byte {
	if it.ptr == nil {
		return nil
	}
	var klen C.size_t
	kptr := C.aether_iterator_key(it.ptr, &klen)
	if kptr == nil {
		runtime.KeepAlive(it)
		return nil
	}
	if klen == 0 {
		runtime.KeepAlive(it)
		return []byte{}
	}
	s := unsafe.Slice((*byte)(unsafe.Pointer(kptr)), int(klen))
	runtime.KeepAlive(it)
	return s
}

// ValueView returns a zero-copy slice valid only until the next Seek/Next/Close call (nil if invalid).
func (it *Iterator) ValueView() []byte {
	if it.ptr == nil {
		return nil
	}
	var vlen C.size_t
	vptr := C.aether_iterator_value(it.ptr, &vlen)
	if vptr == nil {
		runtime.KeepAlive(it)
		return nil
	}
	if vlen == 0 {
		runtime.KeepAlive(it)
		return []byte{}
	}
	s := unsafe.Slice((*byte)(unsafe.Pointer(vptr)), int(vlen))
	runtime.KeepAlive(it)
	return s
}

// Key returns an owned copy of the current key, or nil if the iterator is invalid.
func (it *Iterator) Key() []byte {
	if it.ptr == nil {
		return nil
	}
	var klen C.size_t
	kptr := C.aether_iterator_key(it.ptr, &klen)
	if kptr == nil {
		runtime.KeepAlive(it)
		return nil
	}
	b, err := copyCBytes(kptr, klen)
	runtime.KeepAlive(it)
	if err != nil {
		return nil
	}
	return b
}

// Value returns an owned copy of the current value, or nil if the iterator is invalid.
func (it *Iterator) Value() []byte {
	if it.ptr == nil {
		return nil
	}
	var vlen C.size_t
	vptr := C.aether_iterator_value(it.ptr, &vlen)
	if vptr == nil {
		runtime.KeepAlive(it)
		return nil
	}
	b, err := copyCBytes(vptr, vlen)
	runtime.KeepAlive(it)
	if err != nil {
		return nil
	}
	return b
}

// ValidForPrefix returns true iff Valid() and the current key starts with prefix (zero allocations).
func (it *Iterator) ValidForPrefix(prefix []byte) bool {
	kv := it.KeyView()
	if kv == nil {
		return false
	}
	ok := bytes.HasPrefix(kv, prefix)
	runtime.KeepAlive(it)
	return ok
}

func (it *Iterator) Close() {
	if it.ptr != nil {
		C.aether_iterator_destroy(it.ptr)
		it.ptr = nil
		runtime.SetFinalizer(it, nil)
	}
}

type opGuardShard struct {
	active atomic.Int64
	_      [56]byte // Isolate each shard onto its own 64B cache line
}

// DB is a concurrency-safe handle to an AetherLSM database using 64-sharded atomic read guards.
type DB struct {
	ptr     unsafe.Pointer // *C.aether_db_t accessed via atomic.{Load,Store,Swap}Pointer
	closing atomic.Bool
	slotSeq atomic.Uint64
	shards  [64]opGuardShard
	closeMu sync.Mutex
}

func (db *DB) enterOp() (*C.aether_db_t, uint64, bool) {
	slot := db.slotSeq.Add(1) & 63
	db.shards[slot].active.Add(1)
	if db.closing.Load() {
		db.shards[slot].active.Add(-1)
		return nil, 0, false
	}
	p := (*C.aether_db_t)(atomic.LoadPointer(&db.ptr))
	if p == nil {
		db.shards[slot].active.Add(-1)
		return nil, 0, false
	}
	return p, slot, true
}

func (db *DB) leaveOp(slot uint64) {
	db.shards[slot].active.Add(-1)
}

// Open opens or creates an AetherLSM database at dbDir.
func Open(dbDir string, opts *Options) (*DB, error) {
	if err := checkNoNul(dbDir, "dbDir"); err != nil {
		return nil, err
	}
	cDir := C.CString(dbDir)
	defer C.free(unsafe.Pointer(cDir))

	var cOpts *C.aether_options_t
	if opts != nil {
		var err error
		cOpts, err = opts.toCOptions()
		if err != nil {
			return nil, err
		}
		defer C.aether_options_destroy(cOpts)
	}

	var dbPtr *C.aether_db_t
	var errPtr *C.char
	code := C.aether_db_open(cDir, cOpts, &dbPtr, &errPtr)
	if err := takeCError(code, errPtr); err != nil {
		return nil, err
	}
	db := &DB{}
	atomic.StorePointer(&db.ptr, unsafe.Pointer(dbPtr))
	runtime.SetFinalizer(db, func(d *DB) { _ = d.Close() })
	return db, nil
}

func (db *DB) Put(key, value []byte, wo *WriteOptions) error {
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var cwoPtr *C.aether_write_options_t
	var cwo C.aether_write_options_t
	if wo != nil {
		cwo.sync = boolToU8(wo.Sync)
		cwo.disable_wal = boolToU8(wo.DisableWAL)
		cwoPtr = &cwo
	}
	kp, kl := bytesSliceToC(key)
	vp, vl := bytesSliceToC(value)
	var errPtr *C.char
	code := C.aether_db_put(p, kp, kl, vp, vl, cwoPtr, &errPtr)
	runtime.KeepAlive(key)
	runtime.KeepAlive(value)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

func (db *DB) Delete(key []byte, wo *WriteOptions) error {
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var cwoPtr *C.aether_write_options_t
	var cwo C.aether_write_options_t
	if wo != nil {
		cwo.sync = boolToU8(wo.Sync)
		cwo.disable_wal = boolToU8(wo.DisableWAL)
		cwoPtr = &cwo
	}
	kp, kl := bytesSliceToC(key)
	var errPtr *C.char
	code := C.aether_db_delete(p, kp, kl, cwoPtr, &errPtr)
	runtime.KeepAlive(key)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

func (db *DB) Merge(key, delta []byte, wo *WriteOptions) error {
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var cwoPtr *C.aether_write_options_t
	var cwo C.aether_write_options_t
	if wo != nil {
		cwo.sync = boolToU8(wo.Sync)
		cwo.disable_wal = boolToU8(wo.DisableWAL)
		cwoPtr = &cwo
	}
	kp, kl := bytesSliceToC(key)
	dp, dl := bytesSliceToC(delta)
	var errPtr *C.char
	code := C.aether_db_merge(p, kp, kl, dp, dl, cwoPtr, &errPtr)
	runtime.KeepAlive(key)
	runtime.KeepAlive(delta)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

func (db *DB) DeleteRange(startKey, endKey []byte, wo *WriteOptions) error {
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var cwoPtr *C.aether_write_options_t
	var cwo C.aether_write_options_t
	if wo != nil {
		cwo.sync = boolToU8(wo.Sync)
		cwo.disable_wal = boolToU8(wo.DisableWAL)
		cwoPtr = &cwo
	}
	sp, sl := bytesSliceToC(startKey)
	ep, el := bytesSliceToC(endKey)
	var errPtr *C.char
	code := C.aether_db_delete_range(p, sp, sl, ep, el, cwoPtr, &errPtr)
	runtime.KeepAlive(startKey)
	runtime.KeepAlive(endKey)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

func (db *DB) Write(batch *WriteBatch, wo *WriteOptions) error {
	if batch == nil || batch.ptr == nil {
		return ErrInvalidArgument
	}
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var cwoPtr *C.aether_write_options_t
	var cwo C.aether_write_options_t
	if wo != nil {
		cwo.sync = boolToU8(wo.Sync)
		cwo.disable_wal = boolToU8(wo.DisableWAL)
		cwoPtr = &cwo
	}
	var errPtr *C.char
	code := C.aether_db_write(p, batch.ptr, cwoPtr, &errPtr)
	runtime.KeepAlive(batch)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

// Get returns (value, nil) if found, or (nil, ErrNotFound) if absent.
func (db *DB) Get(key []byte, ro *ReadOptions) ([]byte, error) {
	p, slot, ok := db.enterOp()
	if !ok {
		return nil, ErrClosed
	}
	defer db.leaveOp(slot)

	var croPtr *C.aether_read_options_t
	var cro C.aether_read_options_t
	if ro != nil {
		cro.snapshot_seq = C.uint64_t(ro.SnapshotSeq)
		cro.verify_checksums = boolToU8(ro.VerifyChecksums)
		cro.fill_cache = boolToU8(ro.FillCache)
		cro.bypass_s3_prefetch = boolToU8(ro.BypassS3Prefetch)
		croPtr = &cro
	}
	kp, kl := bytesSliceToC(key)
	var valPtr *C.char
	var valLen C.size_t
	var errPtr *C.char
	code := C.aether_db_get(p, kp, kl, croPtr, &valPtr, &valLen, &errPtr)
	runtime.KeepAlive(key)
	runtime.KeepAlive(db)
	if code == C.AETHER_NOT_FOUND {
		return nil, &Error{Code: StatusNotFound, Message: "NotFound"}
	}
	if code != C.AETHER_OK {
		if valPtr != nil {
			C.aether_free(unsafe.Pointer(valPtr))
		}
		return nil, takeCError(code, errPtr)
	}
	if errPtr != nil {
		C.aether_free(unsafe.Pointer(errPtr))
	}
	if valPtr == nil {
		return []byte{}, nil
	}
	out, err := copyCBytes(valPtr, valLen)
	C.aether_free(unsafe.Pointer(valPtr))
	return out, err
}

// MultiGetItem represents one lookup result from DB.MultiGet.
type MultiGetItem struct {
	Value []byte
	Found bool
	Err   error
}

// MultiGet performs a batched lookup under a single pinned SuperVersion with 1 C.malloc and zero per-key cgo calls.
func (db *DB) MultiGet(keys [][]byte, ro *ReadOptions) ([]MultiGetItem, error) {
	n := len(keys)
	if n == 0 {
		return nil, nil
	}
	p, slot, ok := db.enterOp()
	if !ok {
		return nil, ErrClosed
	}
	defer db.leaveOp(slot)

	ptrSize := uintptr(unsafe.Sizeof((*C.char)(nil)))
	lenSize := uintptr(unsafe.Sizeof(C.size_t(0)))
	if uint64(n) > uint64(math.MaxInt)/uint64(ptrSize+lenSize) {
		return nil, fmt.Errorf("%w: MultiGet key count overflow", ErrInvalidArgument)
	}
	ptrsBytes := uintptr(n) * ptrSize
	lensBytes := uintptr(n) * lenSize
	headerBytes := ptrsBytes + lensBytes

	var totalKeyBytes uintptr
	for _, k := range keys {
		kl := uintptr(len(k))
		if kl > uintptr(math.MaxInt)-headerBytes-totalKeyBytes {
			return nil, fmt.Errorf("%w: MultiGet total key bytes overflow", ErrInvalidArgument)
		}
		totalKeyBytes += kl
	}

	// Single coalesced C.malloc holding [cKeys | cLens | keyArena] -> 100% cgo-pointer-safe & zero C.memcpy loops!
	slab := C.malloc(C.size_t(headerBytes + totalKeyBytes))
	if slab == nil {
		return nil, ErrInternal
	}
	defer C.free(slab)

	cKeysRaw := slab
	cLensRaw := unsafe.Add(slab, ptrsBytes)
	arenaRaw := unsafe.Add(slab, headerBytes)

	cKeys := unsafe.Slice((**C.char)(cKeysRaw), n)
	cLens := unsafe.Slice((*C.size_t)(cLensRaw), n)

	var arenaSlice []byte
	if totalKeyBytes > 0 {
		arenaSlice = unsafe.Slice((*byte)(arenaRaw), int(totalKeyBytes))
	}

	off := uintptr(0)
	for i, k := range keys {
		cLens[i] = C.size_t(len(k))
		if len(k) > 0 {
			copy(arenaSlice[off:off+uintptr(len(k))], k)
			cKeys[i] = (*C.char)(unsafe.Add(arenaRaw, off))
			off += uintptr(len(k))
		} else {
			cKeys[i] = nil
		}
	}

	var croPtr *C.aether_read_options_t
	var cro C.aether_read_options_t
	if ro != nil {
		cro.snapshot_seq = C.uint64_t(ro.SnapshotSeq)
		cro.verify_checksums = boolToU8(ro.VerifyChecksums)
		cro.fill_cache = boolToU8(ro.FillCache)
		cro.bypass_s3_prefetch = boolToU8(ro.BypassS3Prefetch)
		croPtr = &cro
	}

	var res C.aether_multi_get_result_t
	var errPtr *C.char
	code := C.aether_db_multi_get(
		p,
		(**C.char)(cKeysRaw),
		(*C.size_t)(cLensRaw),
		C.size_t(n),
		croPtr,
		&res,
		&errPtr,
	)
	runtime.KeepAlive(keys)
	runtime.KeepAlive(db)
	if err := takeCError(code, errPtr); err != nil {
		return nil, err
	}
	defer C.aether_multi_get_result_free(&res)

	count := int(res.count)
	codes := unsafe.Slice(res.codes, count)
	vals := unsafe.Slice(res.values, count)
	vlens := unsafe.Slice(res.value_lens, count)
	var errs []*C.char
	if res.errors != nil {
		errs = unsafe.Slice(res.errors, count)
	}

	out := make([]MultiGetItem, count)
	for i := 0; i < count; i++ {
		st := StatusCode(codes[i])
		switch st {
		case StatusOK:
			if vals[i] != nil {
				val, err := copyCBytes(vals[i], vlens[i])
				if err != nil {
					out[i] = MultiGetItem{Err: err}
				} else {
					out[i] = MultiGetItem{Value: val, Found: true}
				}
			} else {
				out[i] = MultiGetItem{Value: []byte{}, Found: true}
			}
		case StatusNotFound:
			out[i] = MultiGetItem{Found: false}
		default:
			msg := ""
			if errs != nil && errs[i] != nil {
				msg = C.GoString(errs[i])
			}
			out[i] = MultiGetItem{Err: &Error{Code: st, Message: msg}}
		}
	}
	return out, nil
}

func (db *DB) GetSnapshot() (*Snapshot, error) {
	p, slot, ok := db.enterOp()
	if !ok {
		return nil, ErrClosed
	}
	defer db.leaveOp(slot)

	sp := C.aether_db_get_snapshot(p)
	runtime.KeepAlive(db)
	if sp == nil {
		return nil, ErrInternal
	}
	snap := &Snapshot{ptr: sp, seq: uint64(C.aether_snapshot_seq(sp))}
	runtime.SetFinalizer(snap, (*Snapshot).Release)
	return snap, nil
}

func (db *DB) NewIterator(ro *ReadOptions) (*Iterator, error) {
	p, slot, ok := db.enterOp()
	if !ok {
		return nil, ErrClosed
	}
	defer db.leaveOp(slot)

	var croPtr *C.aether_read_options_t
	var cro C.aether_read_options_t
	if ro != nil {
		cro.snapshot_seq = C.uint64_t(ro.SnapshotSeq)
		cro.verify_checksums = boolToU8(ro.VerifyChecksums)
		cro.fill_cache = boolToU8(ro.FillCache)
		cro.bypass_s3_prefetch = boolToU8(ro.BypassS3Prefetch)
		croPtr = &cro
	}
	ip := C.aether_db_new_iterator(p, croPtr)
	runtime.KeepAlive(db)
	if ip == nil {
		return nil, ErrInternal
	}
	it := &Iterator{ptr: ip}
	runtime.SetFinalizer(it, (*Iterator).Close)
	return it, nil
}

func (db *DB) Flush(wait bool) error {
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var errPtr *C.char
	code := C.aether_db_flush(p, boolToU8(wait), &errPtr)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

func (db *DB) CompactAll() error {
	p, slot, ok := db.enterOp()
	if !ok {
		return ErrClosed
	}
	defer db.leaveOp(slot)

	var errPtr *C.char
	code := C.aether_db_compact_all(p, &errPtr)
	runtime.KeepAlive(db)
	return takeCError(code, errPtr)
}

func (db *DB) EvictAllLocalSSTsToS3() uint64 {
	p, slot, ok := db.enterOp()
	if !ok {
		return 0
	}
	defer db.leaveOp(slot)

	n := uint64(C.aether_db_evict_all_local_ssts_to_s3(p))
	runtime.KeepAlive(db)
	return n
}

func (db *DB) NumFilesAtLevel(level uint32) uint64 {
	p, slot, ok := db.enterOp()
	if !ok {
		return 0
	}
	defer db.leaveOp(slot)

	n := uint64(C.aether_db_num_files_at_level(p, C.uint32_t(level)))
	runtime.KeepAlive(db)
	return n
}

func (db *DB) Metrics() (Metrics, error) {
	p, slot, ok := db.enterOp()
	if !ok {
		return Metrics{}, ErrClosed
	}
	defer db.leaveOp(slot)

	var cm C.aether_metrics_t
	code := C.aether_db_get_metrics(p, &cm)
	runtime.KeepAlive(db)
	if code != C.AETHER_OK {
		return Metrics{}, &Error{Code: StatusCode(code)}
	}
	return Metrics{
		TotalPuts:            uint64(cm.total_puts),
		TotalGets:            uint64(cm.total_gets),
		TotalGetHits:         uint64(cm.total_get_hits),
		TotalCacheHits:       uint64(cm.total_cache_hits),
		TotalFilterRejects:   uint64(cm.total_filter_rejects),
		RangeDeletes:         uint64(cm.range_deletes),
		FilterFalsePositives: uint64(cm.filter_false_positives),
		CacheMisses:          uint64(cm.cache_misses),
		Flushes:              uint64(cm.flushes),
		Compactions:          uint64(cm.compactions),
		TrivialMoves:         uint64(cm.trivial_moves),
		RollupsFolded:        uint64(cm.rollups_folded),
		BytesWrittenSST:      uint64(cm.bytes_written_sst),
		S3Uploads:            uint64(cm.s3_uploads),
		S3RangeReads:         uint64(cm.s3_range_reads),
		S3BytesFetched:       uint64(cm.s3_bytes_fetched),
		LocalSSTEvictions:    uint64(cm.local_sst_evictions),
		WriteStalls:          uint64(cm.write_stalls),
		TotalSSTBytes:        uint64(cm.total_sst_bytes),
		LocalCachedSSTBytes:  uint64(cm.local_cached_sst_bytes),
		ManifestEpoch:        uint64(cm.manifest_epoch),
	}, nil
}

func (db *DB) Close() error {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	if db.closing.Swap(true) {
		return nil
	}
	// Drain all 64 read-guard shards before closing & destroying the C handle.
	for i := range db.shards {
		for db.shards[i].active.Load() > 0 {
			runtime.Gosched()
		}
	}
	ptr := (*C.aether_db_t)(atomic.SwapPointer(&db.ptr, nil))
	runtime.SetFinalizer(db, nil)
	if ptr == nil {
		return nil
	}
	var errPtr *C.char
	code := C.aether_db_close(ptr, &errPtr)
	err := takeCError(code, errPtr)
	C.aether_db_destroy(ptr)
	return err
}

// LocalS3Server wraps the embedded S3-compatible HTTP/1.1 + AWS SigV4 server.
type LocalS3Server struct {
	mu  sync.Mutex
	ptr *C.aether_local_s3_server_t
}

func NewLocalS3Server(storageDir, accessKey, secretKey, region string, verifySigV4 bool) (*LocalS3Server, error) {
	if err := checkNoNul(storageDir, "storageDir"); err != nil {
		return nil, err
	}
	if err := checkNoNul(accessKey, "accessKey"); err != nil {
		return nil, err
	}
	if err := checkNoNul(secretKey, "secretKey"); err != nil {
		return nil, err
	}
	if err := checkNoNul(region, "region"); err != nil {
		return nil, err
	}
	cDir := C.CString(storageDir)
	cAK := C.CString(accessKey)
	cSK := C.CString(secretKey)
	cReg := C.CString(region)
	defer func() {
		C.free(unsafe.Pointer(cDir))
		C.free(unsafe.Pointer(cAK))
		C.free(unsafe.Pointer(cSK))
		C.free(unsafe.Pointer(cReg))
	}()
	ptr := C.aether_local_s3_create(cDir, cAK, cSK, cReg, boolToU8(verifySigV4))
	if ptr == nil {
		return nil, ErrInternal
	}
	s := &LocalS3Server{ptr: ptr}
	runtime.SetFinalizer(s, (*LocalS3Server).Close)
	return s, nil
}

func (s *LocalS3Server) Start(port uint16) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return "", ErrClosed
	}
	var errPtr *C.char
	code := C.aether_local_s3_start(s.ptr, C.uint16_t(port), &errPtr)
	if err := takeCError(code, errPtr); err != nil {
		return "", err
	}
	ep := C.aether_local_s3_endpoint(s.ptr)
	if ep == nil {
		return "", nil
	}
	defer C.aether_free(unsafe.Pointer(ep))
	return C.GoString(ep), nil
}

func (s *LocalS3Server) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr != nil {
		C.aether_local_s3_stop(s.ptr)
	}
}

func (s *LocalS3Server) Port() uint16 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	return uint16(C.aether_local_s3_port(s.ptr))
}

func (s *LocalS3Server) Endpoint() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return ""
	}
	ep := C.aether_local_s3_endpoint(s.ptr)
	if ep == nil {
		return ""
	}
	defer C.aether_free(unsafe.Pointer(ep))
	return C.GoString(ep)
}

func (s *LocalS3Server) RequestCount() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	return uint64(C.aether_local_s3_request_count(s.ptr))
}

func (s *LocalS3Server) RangeReadCount() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	return uint64(C.aether_local_s3_range_read_count(s.ptr))
}

func (s *LocalS3Server) BytesServed() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	return uint64(C.aether_local_s3_bytes_served(s.ptr))
}

func (s *LocalS3Server) BytesStored() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	return uint64(C.aether_local_s3_bytes_stored(s.ptr))
}

func (s *LocalS3Server) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr != nil {
		C.aether_local_s3_stop(s.ptr)
		C.aether_local_s3_destroy(s.ptr)
		s.ptr = nil
		runtime.SetFinalizer(s, nil)
	}
}
