package aetherlsm_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	aether "github.com/alexandernicholson/aetherlsm/clients/go"
)

func TestVersionAndInvalidOptions(t *testing.T) {
	if got := aether.Version(); got != "5.1.0" {
		t.Fatalf("unexpected version: %q", got)
	}
	opts := aether.DefaultOptions()
	opts.MaxLevels = 1
	_, err := aether.Open(filepath.Join(t.TempDir(), "bad"), &opts)
	if !errors.Is(err, aether.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument, got %v", err)
	}
	if _, err := aether.Open("bad\x00dir", nil); !errors.Is(err, aether.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for NUL dir, got %v", err)
	}
}

func TestCRUDBinaryBatchMultiGetSnapshotDeleteRange(t *testing.T) {
	opts := aether.DefaultOptions()
	opts.MemtableSizeBytes = 1024 * 1024
	opts.BlockCacheBytes = 4 * 1024 * 1024

	db, err := aether.Open(filepath.Join(t.TempDir(), "db"), &opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	binK := []byte{'b', 'i', 'n', 0, 'k', 1}
	binV := []byte{'v', 'a', 'l', 0, 0xff, 2}
	if err := db.Put(binK, binV, nil); err != nil {
		t.Fatalf("Put binary: %v", err)
	}
	if err := db.Put([]byte("empty_val"), []byte{}, nil); err != nil {
		t.Fatalf("Put empty: %v", err)
	}
	got, err := db.Get(binK, nil)
	if err != nil || !bytes.Equal(got, binV) {
		t.Fatalf("Get binary: got=%v err=%v", got, err)
	}
	if ev, err := db.Get([]byte("empty_val"), nil); err != nil || ev == nil || len(ev) != 0 {
		t.Fatalf("Get empty_val: got=%v err=%v", ev, err)
	}
	if _, err := db.Get([]byte("missing"), nil); !errors.Is(err, aether.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Verify Iterator distinguishes invalid (nil) vs valid empty ([]byte{})
	eit, err := db.NewIterator(nil)
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	if eit.Key() != nil || eit.Value() != nil || eit.KeyView() != nil {
		t.Fatalf("expected nil on unpositioned iterator")
	}
	eit.Seek([]byte("empty_val"))
	if !eit.Valid() || string(eit.KeyView()) != "empty_val" || eit.Value() == nil || len(eit.Value()) != 0 {
		t.Fatalf("expected valid empty value on empty_val")
	}
	eit.Close()

	wb := aether.NewWriteBatch()
	defer wb.Close()
	wb.Put([]byte("u:1"), []byte("Alice")).
		Put([]byte("u:2"), []byte("Bob")).
		Put([]byte("u:3"), []byte("Charlie")).
		Put([]byte("tmp:a"), []byte("1")).
		Put([]byte("tmp:b"), []byte("2"))
	if wb.Count() != 5 {
		t.Fatalf("expected batch count 5, got %d", wb.Count())
	}
	if err := db.Write(wb, &aether.WriteOptions{Sync: true}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	wb.Clear()
	wb.DeleteRange([]byte("tmp:"), []byte("tmp;"))
	if err := db.Write(wb, nil); err != nil {
		t.Fatalf("WriteBatch DeleteRange: %v", err)
	}
	if _, err := db.Get([]byte("tmp:a"), nil); !errors.Is(err, aether.ErrNotFound) {
		t.Fatalf("expected tmp:a deleted via batch, got %v", err)
	}

	mg, err := db.MultiGet([][]byte{[]byte("u:1"), []byte("missing"), []byte("u:3"), binK, []byte("empty_val")}, nil)
	if err != nil {
		t.Fatalf("MultiGet: %v", err)
	}
	if len(mg) != 5 || !mg[0].Found || string(mg[0].Value) != "Alice" || mg[1].Found ||
		!mg[2].Found || string(mg[2].Value) != "Charlie" || !mg[3].Found || !bytes.Equal(mg[3].Value, binV) ||
		!mg[4].Found || len(mg[4].Value) != 0 {
		t.Fatalf("unexpected MultiGet results: %+v", mg)
	}

	snap, err := db.GetSnapshot()
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if err := db.Put([]byte("u:1"), []byte("Alice-v2"), nil); err != nil {
		t.Fatalf("Overwrite: %v", err)
	}
	if err := db.Delete([]byte("u:2"), nil); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if v, err := db.Get([]byte("u:1"), snap.ReadOptions()); err != nil || string(v) != "Alice" {
		t.Fatalf("Snapshot Get u:1: got=%q err=%v", v, err)
	}
	if v, err := db.Get([]byte("u:1"), nil); err != nil || string(v) != "Alice-v2" {
		t.Fatalf("Latest Get u:1: got=%q err=%v", v, err)
	}

	it, err := db.NewIterator(snap.ReadOptions())
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	var keys []string
	prefix := []byte("u:")
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		keys = append(keys, string(it.Key()))
	}
	it.Close()
	snap.Release()
	if len(keys) != 3 || keys[0] != "u:1" || keys[1] != "u:2" || keys[2] != "u:3" {
		t.Fatalf("unexpected snapshot prefix scan: %v", keys)
	}

	if err := db.DeleteRange([]byte("u:1"), []byte("u:3"), nil); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if _, err := db.Get([]byte("u:1"), nil); !errors.Is(err, aether.ErrNotFound) {
		t.Fatalf("expected u:1 deleted, got %v", err)
	}
	if err := db.Put([]byte("u:1"), []byte("reborn"), nil); err != nil {
		t.Fatalf("Put post-DeleteRange: %v", err)
	}
	if v, err := db.Get([]byte("u:1"), nil); err != nil || string(v) != "reborn" {
		t.Fatalf("post-DeleteRange Get: got=%q err=%v", v, err)
	}

	if err := db.Flush(true); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	m, err := db.Metrics()
	if err != nil || m.TotalPuts == 0 || m.RangeDeletes < 1 {
		t.Fatalf("unexpected metrics: %+v err=%v", m, err)
	}
}

func TestMergeStringAppendAndTimeBucketRollup(t *testing.T) {
	sOpts := aether.DefaultOptions()
	sOpts.MergeOperator = aether.MergeStringAppend
	sOpts.StringAppendDelim = '|'
	sdb, err := aether.Open(filepath.Join(t.TempDir(), "strapp"), &sOpts)
	if err != nil {
		t.Fatalf("Open strapp: %v", err)
	}
	_ = sdb.Put([]byte("tags"), []byte("a"), nil)
	_ = sdb.Merge([]byte("tags"), []byte("b"), nil)
	_ = sdb.Merge([]byte("tags"), []byte("c"), nil)
	if got, err := sdb.Get([]byte("tags"), nil); err != nil || string(got) != "a|b|c" {
		t.Fatalf("StringAppend got=%q err=%v", got, err)
	}
	_ = sdb.Close()

	opts := aether.DefaultOptions()
	opts.MemtableSizeBytes = 256 * 1024
	opts.MergeOperator = aether.MergeStatsRollup
	opts.TimeBucketRollup = &aether.TimeBucketRollup{MinLevel: 1, BucketSize: 60, Sep: ':'}

	db, err := aether.Open(filepath.Join(t.TempDir(), "rollup"), &opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	for i := int64(0); i < 120; i++ {
		ts := uint64(1700000040 + i)
		v := 10 + (i % 60)
		key := []byte(fmt.Sprintf("cpu:go:%020d", ts))
		if err := db.Merge(key, aether.Stats{Count: 1, Sum: v, MinVal: v, MaxVal: v}.Encode(), nil); err != nil {
			t.Fatalf("Merge: %v", err)
		}
	}
	if err := db.CompactAll(); err != nil {
		t.Fatalf("CompactAll: %v", err)
	}

	it, err := db.NewIterator(nil)
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	defer it.Close()
	buckets := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		agg, err := aether.DecodeStats(it.Value())
		if err != nil {
			t.Fatalf("DecodeStats: %v", err)
		}
		if agg.Count != 60 || agg.MinVal != 10 || agg.MaxVal != 69 {
			t.Fatalf("unexpected rolled-up stats: %+v", agg)
		}
		buckets++
	}
	if buckets != 2 {
		t.Fatalf("expected 2 rolled-up buckets, got %d", buckets)
	}
}

func TestConcurrentGoroutinesCloseAndS3ColdRecovery(t *testing.T) {
	base := t.TempDir()
	s3Dir := filepath.Join(base, "s3")
	dbDir := filepath.Join(base, "db")

	srv, err := aether.NewLocalS3Server(s3Dir, "gokey", "gosecret", "us-east-1", true)
	if err != nil {
		t.Fatalf("NewLocalS3Server: %v", err)
	}
	defer srv.Close()
	ep, err := srv.Start(0)
	if err != nil {
		t.Fatalf("Start S3: %v", err)
	}
	if srv.Port() == 0 {
		t.Fatalf("expected non-zero S3 port")
	}

	opts := aether.DefaultOptions()
	opts.MemtableSizeBytes = 256 * 1024
	opts.TargetFileSizeBase = 256 * 1024
	opts.BlockCacheBytes = 1024 * 1024
	opts.S3 = aether.S3Config{
		Enabled:               true,
		Endpoint:              ep,
		Bucket:                "go-bucket",
		Prefix:                "go-test/",
		Region:                "us-east-1",
		AccessKey:             "gokey",
		SecretKey:             "gosecret",
		LocalCacheBudgetBytes: 128 * 1024,
		SyncUpload:            true,
		RangePrefetchBlocks:   4,
	}

	db, err := aether.Open(dbDir, &opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				k := []byte(fmt.Sprintf("g%d:k%05d", id, i))
				v := []byte(fmt.Sprintf("val_%d_%d", id, i))
				if err := db.Put(k, v, nil); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if err := db.CompactAll(); err != nil {
		t.Fatalf("CompactAll: %v", err)
	}
	if srv.BytesStored() == 0 {
		t.Fatalf("expected BytesStored > 0")
	}
	db.EvictAllLocalSSTsToS3()
	m, _ := db.Metrics()
	if m.LocalCachedSSTBytes != 0 {
		t.Fatalf("expected 0 local cached SST bytes, got %d", m.LocalCachedSSTBytes)
	}
	before := srv.RangeReadCount()
	v, err := db.Get([]byte("g2:k00200"), nil)
	if err != nil || string(v) != "val_2_200" {
		t.Fatalf("Cold Get: got=%q err=%v", v, err)
	}
	if srv.RangeReadCount() <= before {
		t.Fatalf("expected S3 range read increment")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Double-close idempotency & ErrClosed after close
	if err := db.Close(); err != nil {
		t.Fatalf("Second Close: %v", err)
	}
	if _, err := db.Get([]byte("g2:k00200"), nil); !errors.Is(err, aether.ErrClosed) {
		t.Fatalf("expected ErrClosed after close, got %v", err)
	}

	// Concurrent Close() racing active goroutines (verified under -race!)
	raceDB, err := aether.Open(filepath.Join(base, "race_close"), nil)
	if err != nil {
		t.Fatalf("Open race_close: %v", err)
	}
	_ = raceDB.Put([]byte("seed"), []byte("1"), nil)
	var rwg sync.WaitGroup
	startCh := make(chan struct{})
	for w := 0; w < 3; w++ {
		rwg.Add(1)
		go func(id int) {
			defer rwg.Done()
			<-startCh
			for i := 0; i < 200; i++ {
				err := raceDB.Put([]byte(fmt.Sprintf("rk:%d:%d", id, i)), []byte("v"), nil)
				if errors.Is(err, aether.ErrClosed) {
					return
				}
				if err != nil {
					t.Errorf("unexpected error during close race: %v", err)
					return
				}
			}
		}(w)
	}
	close(startCh)
	_ = raceDB.Close()
	rwg.Wait()

	// Wipe local disk & cold-start recover from S3
	if err := os.RemoveAll(dbDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	rec, err := aether.Open(dbDir, &opts)
	if err != nil {
		t.Fatalf("Cold Open: %v", err)
	}
	defer rec.Close()
	if v, err := rec.Get([]byte("g3:k00399"), nil); err != nil || string(v) != "val_3_399" {
		t.Fatalf("Recovered Get: got=%q err=%v", v, err)
	}
	srv.Stop()
}
