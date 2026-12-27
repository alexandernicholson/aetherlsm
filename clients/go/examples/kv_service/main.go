// Sample Go App: Concurrent Multi-Goroutine Session & Feature-Flag KV Service with S3 Failover.
//
// Demonstrates:
//   - Concurrent writer & reader goroutines (100% `-race` clean)
//   - Atomic WriteBatch commits and MultiGet batch reads
//   - MVCC snapshots during live concurrent writes
//   - O(1) GLORAN DeleteRange for expired session bucket sweeps
//   - Tiering to S3 via LocalS3Server + simulated node failover & cold-start recovery
package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	aether "github.com/alexandernicholson/aetherlsm/clients/go"
)

func must(err error, msg string) {
	if err != nil {
		log.Fatalf("%s: %v", msg, err)
	}
}

func main() {
	workdir, err := os.MkdirTemp("", "aether_go_kv_service_")
	must(err, "MkdirTemp")
	defer os.RemoveAll(workdir)

	s3Dir := filepath.Join(workdir, "s3_store")
	dbDir := filepath.Join(workdir, "node1_nvme")

	s3, err := aether.NewLocalS3Server(s3Dir, "svc-key", "svc-secret", "us-east-1", true)
	must(err, "NewLocalS3Server")
	defer s3.Close()
	endpoint, err := s3.Start(0)
	must(err, "Start S3")
	fmt.Printf("[1] Started S3 object store at %s (AetherLSM %s)\n", endpoint, aether.Version())

	opts := aether.DefaultOptions()
	opts.MemtableSizeBytes = 512 * 1024
	opts.BlockCacheBytes = 4 * 1024 * 1024
	opts.MergeOperator = aether.MergeInt64Add
	opts.S3 = aether.S3Config{
		Enabled:               true,
		Endpoint:              endpoint,
		Bucket:                "kv-service-prod",
		Prefix:                "shard-01/",
		Region:                "us-east-1",
		AccessKey:             "svc-key",
		SecretKey:             "svc-secret",
		LocalCacheBudgetBytes: 256 * 1024,
		SyncUpload:            true,
		RangePrefetchBlocks:   4,
	}

	db, err := aether.Open(dbDir, &opts)
	must(err, "Open primary node")

	// 1. Seed feature flags atomically
	wb := aether.NewWriteBatch()
	wb.Put([]byte("flag:dark_mode"), []byte("enabled")).
		Put([]byte("flag:s3_tiering"), []byte("enabled")).
		Put([]byte("flag:canary_pct"), []byte("25"))
	must(db.Write(wb, &aether.WriteOptions{Sync: true}), "Seed flags")
	wb.Close()

	// 2. Spawn 4 concurrent goroutines writing sessions across two expiry epochs (exp:001 and exp:002)
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				epoch := "001"
				if i >= 100 {
					epoch = "002"
				}
				key := []byte(fmt.Sprintf("sess:%s:w%d:%04d", epoch, w, i))
				val := []byte(fmt.Sprintf(`{"worker":%d,"seq":%d,"active":true}`, w, i))
				must(db.Put(key, val, nil), "Put session")
				must(db.Merge([]byte("stat:total_sessions"), aether.EncodeInt64(1), nil), "Merge counter")
			}
		}(worker)
	}
	wg.Wait()
	fmt.Println("[2] 4 concurrent goroutines ingested 800 sessions + atomic counter merges")

	// 3. Batch-fetch all feature flags with a single MultiGet call
	flagKeys := [][]byte{[]byte("flag:dark_mode"), []byte("flag:s3_tiering"), []byte("flag:unknown")}
	items, err := db.MultiGet(flagKeys, nil)
	must(err, "MultiGet flags")
	fmt.Printf("[3] MultiGet flags: dark_mode=%q, s3_tiering=%q, unknown_found=%v\n",
		items[0].Value, items[1].Value, items[2].Found)

	// 4. Snapshot before sweeping expired epoch 001 sessions via O(1) GLORAN DeleteRange
	snap, err := db.GetSnapshot()
	must(err, "GetSnapshot")
	must(db.DeleteRange([]byte("sess:001:"), []byte("sess:001;"), nil), "Sweep expired epoch 001")

	snapVal, err := db.Get([]byte("sess:001:w0:0001"), snap.ReadOptions())
	must(err, "Snapshot Get expired session")
	_, liveErr := db.Get([]byte("sess:001:w0:0001"), nil)
	fmt.Printf("[4] Expired epoch 001 swept via DeleteRange: snapshot_sees=%d bytes, live_err=%v\n", len(snapVal), liveErr)
	snap.Release()

	// 5. Flush/compact to S3, evict local disk, and shut down node 1
	must(db.CompactAll(), "CompactAll")
	evicted := db.EvictAllLocalSSTsToS3()
	m, err := db.Metrics()
	must(err, "Metrics")
	fmt.Printf("[5] Node 1 tiered to S3: uploads=%d, evicted=%d, manifest_epoch=%d\n",
		m.S3Uploads, evicted, m.ManifestEpoch)
	must(db.Close(), "Close node 1")

	// 6. Failover to brand-new Node 2 with empty local disk -> cold-start directly from S3
	node2Dir := filepath.Join(workdir, "node2_nvme")
	node2, err := aether.Open(node2Dir, &opts)
	must(err, "Cold-start Node 2 from S3")
	defer node2.Close()

	cntRaw, err := node2.Get([]byte("stat:total_sessions"), nil)
	must(err, "Recovered counter")
	totalSessions, err := aether.DecodeInt64(cntRaw)
	must(err, "DecodeInt64")

	it, err := node2.NewIterator(nil)
	must(err, "Recovered iterator")
	liveActive := 0
	for it.Seek([]byte("sess:002:")); it.ValidForPrefix([]byte("sess:002:")); it.Next() {
		liveActive++
	}
	it.Close()

	fmt.Printf("[6] Node 2 cold-start verified: total_sessions=%d, active_epoch_002=%d, S3_range_reads=%d\n",
		totalSessions, liveActive, s3.RangeReadCount())
	if totalSessions != 800 || liveActive != 400 {
		log.Fatalf("unexpected recovery counts: total=%d active=%d", totalSessions, liveActive)
	}
}
