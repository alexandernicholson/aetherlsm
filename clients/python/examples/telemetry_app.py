#!/usr/bin/env python3
"""Sample Python App: Real-time Telemetry Ingestion, 60s Compaction Rollups & S3 Archival.

Demonstrates:
  - Lock-free O(1) StatsRollup merges (count, sum, min, max)
  - Compaction-time 1s -> 60s TimeBucketRollupPolicy downsampling
  - Consistent MVCC snapshots during live ingestion
  - MultiGet batch querying
  - Tiering to S3 via embedded LocalS3Server + local eviction + cold-start recovery
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from aetherlsm import (
    AetherDB,
    Compression,
    LocalS3Server,
    MergeOperatorKind,
    Options,
    S3Config,
    Stats,
    TimeBucketRollup,
    WriteBatch,
)


def main() -> None:
    workdir = Path(tempfile.mkdtemp(prefix="aether_py_telemetry_"))
    s3_dir = workdir / "s3_backing"
    db_dir = workdir / "local_nvme"
    try:
        with LocalS3Server(str(s3_dir), "ops-key", "ops-secret", "us-east-1", True) as s3:
            endpoint = s3.start(0)
            print(f"[1] Started S3 endpoint at {endpoint}")

            opts = Options(
                memtable_size_bytes=512 * 1024,
                block_cache_bytes=4 * 1024 * 1024,
                l1_compression=Compression.LZ4,
                deep_compression=Compression.ZSTD,
                merge_operator=MergeOperatorKind.STATS_ROLLUP,
                time_bucket_rollup=TimeBucketRollup(min_level=1, bucket_size=60, sep=":"),
                s3=S3Config(
                    enabled=True,
                    endpoint=endpoint,
                    bucket="telemetry-archive",
                    prefix="prod/us-east/",
                    region="us-east-1",
                    access_key="ops-key",
                    secret_key="ops-secret",
                    local_cache_budget_bytes=256 * 1024,
                    sync_upload=True,
                    range_prefetch_blocks=4,
                ),
            )

            hosts = ["web-01", "web-02", "db-01"]
            base_ts = 1700000040  # 60s-aligned window start

            with AetherDB.open(str(db_dir), opts) as db:
                # 1. Ingest 3 minutes (180 seconds) of 1s latency samples per host via atomic WriteBatch
                for sec in range(180):
                    ts = base_ts + sec
                    with WriteBatch() as batch:
                        for h_idx, host in enumerate(hosts):
                            latency_ms = 12 + (h_idx * 15) + (sec % 60)
                            batch.merge(
                                f"latency:{host}:{ts:020d}",
                                Stats(1, latency_ms, latency_ms, latency_ms).encode(),
                            )
                        db.write(batch)

                print(f"[2] Ingested {180 * len(hosts)} 1s telemetry points across {len(hosts)} hosts")

                # 2. Take a consistent MVCC snapshot before compaction rolls up 1s -> 60s buckets
                with db.snapshot() as pre_rollup_snap:
                    sample_raw = db.get(f"latency:web-01:{base_ts + 5:020d}", pre_rollup_snap.read_options())
                    assert sample_raw is not None
                    s = Stats.decode(sample_raw)
                    print(f"[3] Pre-rollup snapshot point (web-01 @ +5s): count={s.count}, latency={s.sum}ms")

                # 3. Compact -> TimeBucketRollupPolicy folds 540 1s keys into 9 60s rolled-up buckets & uploads to S3
                db.compact_all()
                evicted = db.evict_all_local_ssts_to_s3()
                m = db.metrics()
                print(
                    f"[4] Compacted & tiered to S3: uploads={m.s3_uploads}, "
                    f"evicted_local_ssts={evicted}, local_bytes={m.local_cached_sst_bytes}"
                )

                # 4. Query rolled-up 60s buckets for web-01 directly from S3 cold tier
                with db.iterator() as it:
                    web01_buckets = [
                        (k.decode(), Stats.decode(v))
                        for k, v in it.items(prefix="latency:web-01:")
                    ]
                assert len(web01_buckets) == 3
                print("[5] Cold S3 rolled-up 60s buckets for web-01:")
                for bucket_key, agg in web01_buckets:
                    avg = agg.sum / agg.count
                    print(
                        f"    {bucket_key} -> count={agg.count}, avg={avg:.1f}ms, "
                        f"min={agg.min_val}ms, max={agg.max_val}ms"
                    )

            # 5. Simulate total local NVMe loss -> cold-start directly from S3 & batch query via MultiGet
            shutil.rmtree(db_dir)
            print("[6] Wiped local NVMe; cold-starting replacement node from S3...")
            with AetherDB.open(str(db_dir), opts) as recovered:
                assert recovered.metrics().local_cached_sst_bytes == 0
                target_keys = [f"latency:{h}:{base_ts:020d}" for h in hosts]
                raw_vals = recovered.multi_get(target_keys)
                assert all(v is not None for v in raw_vals)
                for h_idx, (h, raw) in enumerate(zip(hosts, raw_vals)):
                    agg = Stats.decode(raw)
                    assert agg.count == 60
                    assert agg.min_val == 12 + h_idx * 15
                    assert agg.max_val == 12 + h_idx * 15 + 59
                    print(
                        f"    Recovered {h} bucket 0: count={agg.count}, "
                        f"min={agg.min_val}ms, max={agg.max_val}ms"
                    )
                assert s3.range_read_count > 0
                print(
                    f"[7] Done! Total S3 requests={s3.request_count}, "
                    f"HTTP Range-GETs={s3.range_read_count}, bytes_served={s3.bytes_served}"
                )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
