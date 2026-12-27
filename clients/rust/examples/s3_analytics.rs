//! Sample Rust App: Multi-Threaded Analytics Engine with Compaction Rollups & Infinite S3 Archive.
//!
//! Demonstrates:
//!   - Sharing `Arc<AetherDB>` across 4 worker threads (Send + Sync)
//!   - Lock-free `Stats` merges + `TimeBucketRollup` 1s -> 60s compaction downsampling
//!   - Zero-copy `DbIterator::key()` / `value()` scanning
//!   - S3 infinite-storage tiering, local eviction, and cold-start disaster recovery

use std::fs;
use std::sync::Arc;
use std::thread;

use aetherlsm::{
    version, AetherDB, Compression, LocalS3Server, MergeOperatorKind, Options, ReadOptions,
    S3Config, Stats, TimeBucketRollup,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base = std::env::temp_dir().join(format!("aether_rs_analytics_{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let s3_dir = base.join("s3_store");
    let db_dir = base.join("nvme_cache");

    let s3 = LocalS3Server::new(&s3_dir, "rust-ak", "rust-sk", "us-east-1", true)?;
    let endpoint = s3.start(0)?;
    println!("[1] Started S3 object store at {} (AetherLSM {})", endpoint, version());

    let opts = Options {
        memtable_size_bytes: 512 * 1024,
        block_cache_bytes: 4 * 1024 * 1024,
        l1_compression: Compression::Lz4,
        deep_compression: Compression::Zstd,
        merge_operator: MergeOperatorKind::StatsRollup,
        time_bucket_rollup: Some(TimeBucketRollup {
            min_level: 1,
            bucket_size: 60,
            sep: b':',
        }),
        s3: S3Config {
            enabled: true,
            endpoint,
            bucket: "analytics-lake".into(),
            prefix: "cluster-rust/".into(),
            region: "us-east-1".into(),
            access_key: "rust-ak".into(),
            secret_key: "rust-sk".into(),
            local_cache_budget_bytes: 256 * 1024,
            sync_upload: true,
            range_prefetch_blocks: 4,
        },
        ..Options::default()
    };

    let base_ts: u64 = 1_700_000_040;
    let services = ["auth", "billing", "search", "checkout"];

    {
        let db = Arc::new(AetherDB::open(&db_dir, &opts)?);

        // 1. Ingest 120 seconds of 1s latency samples concurrently from 4 threads
        let mut workers = Vec::new();
        for (idx, &svc) in services.iter().enumerate() {
            let db_c = Arc::clone(&db);
            workers.push(thread::spawn(move || {
                for sec in 0..120u64 {
                    let ts = base_ts + sec;
                    let latency = 20 + (idx as i64 * 10) + (sec as i64 % 60);
                    let key = format!("rpc:{}:{:020}", svc, ts);
                    let st = Stats {
                        count: 1,
                        sum: latency,
                        min_val: latency,
                        max_val: latency,
                    };
                    db_c.merge(key, st.encode()).expect("merge rpc sample");
                }
            }));
        }
        for w in workers {
            w.join().expect("worker join");
        }
        println!("[2] 4 threads ingested {} raw 1s RPC samples", 120 * services.len());

        // 2. Compact to fold 480 raw 1s keys into 8 60s rolled-up buckets & tier to S3
        db.compact_all()?;
        let evicted = db.evict_all_local_ssts_to_s3();
        let m = db.metrics()?;
        println!(
            "[3] Compacted & evicted to S3: uploads={}, evicted_local_ssts={}, local_bytes={}",
            m.s3_uploads, evicted, m.local_cached_sst_bytes
        );

        // 3. Zero-copy DbIterator scan over rolled-up S3 buckets
        println!("[4] Zero-copy S3 scan of rolled-up 60s buckets:");
        let mut it = db.iterator(ReadOptions::default())?;
        let mut total_buckets = 0usize;
        it.seek_to_first();
        while it.valid() {
            let k = std::str::from_utf8(it.key().unwrap())?;
            let agg = Stats::decode(it.value().unwrap())?;
            println!(
                "    {} => count={}, avg={:.1}ms, min={}ms, max={}ms",
                k,
                agg.count,
                agg.sum as f64 / agg.count as f64,
                agg.min_val,
                agg.max_val
            );
            assert_eq!(agg.count, 60);
            total_buckets += 1;
            it.next_entry();
        }
        assert_eq!(total_buckets, 8);
    }

    // 4. Wipe local NVMe and verify cold-start recovery + MultiGet directly from S3
    fs::remove_dir_all(&db_dir)?;
    println!("[5] Wiped local NVMe; cold-starting replacement analytics node from S3...");
    {
        let recovered = AetherDB::open(&db_dir, &opts)?;
        let query_keys: Vec<String> = services
            .iter()
            .map(|svc| format!("rpc:{}:{:020}", svc, base_ts))
            .collect();
        let results = recovered.multi_get(&query_keys)?;
        for (svc, maybe_raw) in services.iter().zip(results.iter()) {
            let raw = maybe_raw.as_ref().expect("expected recovered bucket");
            let agg = Stats::decode(raw)?;
            println!(
                "    Recovered {} window 0: count={}, min={}ms, max={}ms",
                svc, agg.count, agg.min_val, agg.max_val
            );
            assert_eq!(agg.count, 60);
        }
        println!(
            "[6] Done! Total S3 requests={}, HTTP Range-GETs={}, bytes_served={}",
            s3.request_count(),
            s3.range_read_count(),
            s3.bytes_served()
        );
    }

    s3.stop();
    let _ = fs::remove_dir_all(&base);
    Ok(())
}
