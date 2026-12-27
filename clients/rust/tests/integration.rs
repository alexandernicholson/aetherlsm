use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use aetherlsm::{
    decode_int64, encode_int64, version, AetherDB, Compression, LocalS3Server, MergeOperatorKind,
    Options, ReadOptions, S3Config, Stats, StatusCode, TimeBucketRollup, WriteBatch, WriteOptions,
};

fn unique_dir(tag: &str) -> PathBuf {
    static CTR: AtomicU64 = AtomicU64::new(1);
    let n = CTR.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!("aether_rs_{}_{}_{}", tag, std::process::id(), n));
    let _ = fs::remove_dir_all(&p);
    p
}

#[test]
fn version_and_invalid_options() {
    assert_eq!(version(), "5.1.0");
    let dir = unique_dir("bad_opts");
    let opts = Options {
        max_levels: 1,
        ..Options::default()
    };
    let err = AetherDB::open(&dir, &opts).err().expect("expected error");
    assert_eq!(err.code, StatusCode::InvalidArgument);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn crud_binary_batch_multiget_get_into_snapshot_delete_range() {
    let dir = unique_dir("crud");
    let opts = Options {
        memtable_size_bytes: 1024 * 1024,
        block_cache_bytes: 4 * 1024 * 1024,
        ..Options::default()
    };
    let db = AetherDB::open(&dir, &opts).expect("open");

    let bin_k = b"bin\0key\x01";
    let bin_v = b"val\0\xff\x02";
    db.put(bin_k, bin_v).expect("put bin");
    db.put(b"empty_val", b"").expect("put empty");
    assert_eq!(db.get(bin_k).expect("get bin").as_deref(), Some(bin_v.as_slice()));
    assert_eq!(db.get(b"empty_val").expect("get empty").as_deref(), Some(&b""[..]));
    assert_eq!(db.get(b"missing").expect("get missing"), None);

    // Zero-DupString reusable buffer lookup (get_into)
    let mut reuse_buf = Vec::with_capacity(64);
    assert!(db.get_into(bin_k, &mut reuse_buf).expect("get_into bin"));
    assert_eq!(reuse_buf.as_slice(), bin_v);
    assert!(!db.get_into(b"missing", &mut reuse_buf).expect("get_into missing"));

    // Iterator None when unpositioned vs Some(&[]) for valid empty value
    {
        let mut eit = db.iterator(ReadOptions::default()).expect("iter");
        assert_eq!(eit.key(), None);
        assert_eq!(eit.value(), None);
        eit.seek(b"empty_val");
        assert_eq!(eit.key(), Some(&b"empty_val"[..]));
        assert_eq!(eit.value(), Some(&b""[..]));
    }

    let mut wb = WriteBatch::new();
    wb.put(b"u:1", b"Alice")
        .put(b"u:2", b"Bob")
        .put(b"u:3", b"Charlie")
        .put(b"tmp:a", b"1")
        .put(b"tmp:b", b"2");
    assert_eq!(wb.len(), 5);
    db.write_opt(&wb, WriteOptions { sync: true, disable_wal: false }).expect("write batch");
    wb.clear();
    assert!(wb.is_empty());
    wb.delete_range(b"tmp:", b"tmp;");
    db.write(&wb).expect("write delete_range batch");
    assert_eq!(db.get(b"tmp:a").expect("get tmp:a"), None);

    let keys: Vec<&[u8]> = vec![b"u:1", b"missing", b"u:3", bin_k, b"empty_val"];
    let vals = db.multi_get(&keys).expect("multi_get");
    assert_eq!(vals[0].as_deref(), Some(b"Alice".as_slice()));
    assert_eq!(vals[1], None);
    assert_eq!(vals[2].as_deref(), Some(b"Charlie".as_slice()));
    assert_eq!(vals[3].as_deref(), Some(bin_v.as_slice()));
    assert_eq!(vals[4].as_deref(), Some(&b""[..]));

    {
        let snap = db.snapshot().expect("snapshot");
        db.put(b"u:1", b"Alice-v2").expect("overwrite");
        db.delete(b"u:2").expect("delete");

        assert_eq!(
            db.get_opt(b"u:1", snap.read_options()).expect("snap get").as_deref(),
            Some(b"Alice".as_slice())
        );
        assert_eq!(db.get(b"u:1").expect("latest get").as_deref(), Some(b"Alice-v2".as_slice()));

        let mut it = db.iterator(snap.read_options()).expect("snap iter");
        let rows: Vec<_> = it.prefix_entries(b"u:".to_vec()).collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], (b"u:1".to_vec(), b"Alice".to_vec()));
        assert_eq!(rows[1], (b"u:2".to_vec(), b"Bob".to_vec()));
        assert_eq!(rows[2], (b"u:3".to_vec(), b"Charlie".to_vec()));
    }

    db.delete_range(b"u:1", b"u:3").expect("delete_range");
    assert_eq!(db.get(b"u:1").expect("get u:1"), None);
    db.put(b"u:1", b"reborn").expect("put post delete_range");
    assert_eq!(db.get(b"u:1").expect("get u:1").as_deref(), Some(b"reborn".as_slice()));

    db.flush(true).expect("flush");
    let m = db.metrics().expect("metrics");
    assert!(m.total_puts > 0);
    assert!(m.range_deletes >= 1);

    db.close().expect("close");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn merge_string_append_and_time_bucket_rollup() {
    let cdir = unique_dir("cnt");
    {
        let opts = Options {
            merge_operator: MergeOperatorKind::Int64Add,
            ..Options::default()
        };
        let db = AetherDB::open(&cdir, &opts).expect("open cnt");
        db.merge(b"hits", encode_int64(15)).expect("merge");
        db.merge(b"hits", encode_int64(27)).expect("merge");
        let raw = db.get(b"hits").expect("get").expect("some");
        assert_eq!(decode_int64(&raw).expect("decode"), 42);
        db.close().expect("close");
    }
    let _ = fs::remove_dir_all(&cdir);

    let sdir = unique_dir("strapp");
    {
        let opts = Options {
            merge_operator: MergeOperatorKind::StringAppend(b'|'),
            ..Options::default()
        };
        let db = AetherDB::open(&sdir, &opts).expect("open strapp");
        db.put(b"tags", b"a").expect("put");
        db.merge(b"tags", b"b").expect("merge");
        db.merge(b"tags", b"c").expect("merge");
        assert_eq!(db.get(b"tags").expect("get").as_deref(), Some(&b"a|b|c"[..]));
        db.close().expect("close");
    }
    let _ = fs::remove_dir_all(&sdir);

    let rdir = unique_dir("rollup");
    {
        let opts = Options {
            memtable_size_bytes: 256 * 1024,
            merge_operator: MergeOperatorKind::StatsRollup,
            time_bucket_rollup: Some(TimeBucketRollup {
                min_level: 1,
                bucket_size: 60,
                sep: b':',
            }),
            ..Options::default()
        };
        let db = AetherDB::open(&rdir, &opts).expect("open rollup");
        for i in 0..120i64 {
            let ts = 1_700_000_040u64 + (i as u64);
            let v = 10 + (i % 60);
            let key = format!("cpu:rs:{:020}", ts);
            db.merge(key.as_bytes(), Stats { count: 1, sum: v, min_val: v, max_val: v }.encode())
                .expect("merge sample");
        }
        db.compact_all().expect("compact_all");

        let mut it = db.iterator(ReadOptions::default()).expect("iter");
        let all: Vec<_> = it.entries().collect();
        assert_eq!(all.len(), 2);
        for (_, raw) in all {
            let agg = Stats::decode(&raw).expect("decode stats");
            assert_eq!(agg.count, 60);
            assert_eq!(agg.min_val, 10);
            assert_eq!(agg.max_val, 69);
        }
        drop(it);
        db.close().expect("close");
    }
    let _ = fs::remove_dir_all(&rdir);
}

#[test]
fn multithreaded_arc_db_and_s3_cold_recovery() {
    let base = unique_dir("s3_mt");
    let s3_dir = base.join("s3");
    let db_dir = base.join("db");

    let srv = Arc::new(LocalS3Server::new(&s3_dir, "rskey", "rssecret", "us-east-1", true).expect("s3 new"));
    let endpoint = srv.start(0).expect("s3 start");
    assert!(srv.port() > 0);
    // Double-start returns AlreadyExists cleanly (sound Sync!)
    assert_eq!(srv.start(0).err().unwrap().code, StatusCode::AlreadyExists);

    let opts = Options {
        memtable_size_bytes: 256 * 1024,
        target_file_size_base: 256 * 1024,
        block_cache_bytes: 1024 * 1024,
        l1_compression: Compression::Lz4,
        s3: S3Config {
            enabled: true,
            endpoint,
            bucket: "rs-bucket".into(),
            prefix: "rs-test/".into(),
            region: "us-east-1".into(),
            access_key: "rskey".into(),
            secret_key: "rssecret".into(),
            local_cache_budget_bytes: 128 * 1024,
            sync_upload: true,
            range_prefetch_blocks: 4,
        },
        ..Options::default()
    };

    {
        let db = Arc::new(AetherDB::open(&db_dir, &opts).expect("open s3 db"));
        let mut handles = Vec::new();
        for tid in 0..4usize {
            let db_c = Arc::clone(&db);
            handles.push(thread::spawn(move || {
                for i in 0..400usize {
                    let k = format!("t{}:k{:05}", tid, i);
                    let v = format!("rust_val_{}_{}", tid, i);
                    db_c.put(k, v).expect("put");
                }
            }));
        }
        for h in handles {
            h.join().expect("thread join");
        }

        db.compact_all().expect("compact");
        assert!(srv.bytes_stored() > 0);
        db.evict_all_local_ssts_to_s3();
        assert_eq!(db.metrics().expect("metrics").local_cached_sst_bytes, 0);

        let before = srv.range_read_count();
        assert_eq!(
            db.get("t2:k00200").expect("cold get").as_deref(),
            Some(b"rust_val_2_200".as_slice())
        );
        assert!(srv.range_read_count() > before);
    }

    fs::remove_dir_all(&db_dir).expect("wipe local");
    {
        let recovered = AetherDB::open(&db_dir, &opts).expect("cold open");
        assert_eq!(recovered.metrics().expect("metrics").local_cached_sst_bytes, 0);
        assert_eq!(
            recovered.get("t3:k00399").expect("recovered get").as_deref(),
            Some(b"rust_val_3_399".as_slice())
        );
    }

    srv.stop();
    let _ = fs::remove_dir_all(&base);
}
