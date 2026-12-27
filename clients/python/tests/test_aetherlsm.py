"""Unit and integration tests for the AetherLSM Python client."""

from __future__ import annotations

import shutil
import tempfile
import threading
import unittest
from pathlib import Path

from aetherlsm import (
    AetherDB,
    ClosedError,
    Compression,
    InvalidArgumentError,
    LocalS3Server,
    MergeOperatorKind,
    Options,
    S3Config,
    Stats,
    TimeBucketRollup,
    WriteBatch,
    WriteOptions,
    decode_int64,
    encode_int64,
)


class TestAetherLSMPython(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="aether_py_test_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_version_and_invalid_options(self) -> None:
        self.assertEqual(AetherDB.version(), "5.1.0")
        bad = Options(max_levels=1)
        with self.assertRaises(InvalidArgumentError):
            AetherDB.open(self.tmpdir / "bad", bad)

    def test_crud_binary_keys_batch_multiget_snapshot_delete_range(self) -> None:
        opts = Options(memtable_size_bytes=1024 * 1024, block_cache_bytes=4 * 1024 * 1024)
        with AetherDB.open(self.tmpdir / "db", opts) as db:
            # Binary keys & values with embedded NUL bytes + empty value
            bin_k = b"bin\x00key\x01"
            bin_v = b"val\x00\xff\x02"
            db.put(bin_k, bin_v)
            db.put("empty_val", b"")
            self.assertEqual(db.get(bin_k), bin_v)
            self.assertEqual(db.get("empty_val"), b"")
            self.assertIsNone(db.get(b"does_not_exist"))

            # Iterator None when invalid vs b"" when valid with empty value
            with db.iterator() as eit:
                self.assertIsNone(eit.key())
                self.assertIsNone(eit.value())
                eit.seek("empty_val")
                self.assertTrue(eit.valid())
                self.assertEqual(eit.key(), b"empty_val")
                self.assertEqual(eit.value(), b"")

            # Atomic WriteBatch (including delete_range & clear)
            with WriteBatch() as wb:
                wb.put("user:1", "Alice").put("user:2", "Bob").put("user:3", "Charlie")
                wb.put("tmp:a", "1").put("tmp:b", "2")
                self.assertEqual(len(wb), 5)
                db.write(wb, WriteOptions(sync=True))
                wb.clear()
                self.assertEqual(len(wb), 0)
                wb.delete_range("tmp:", "tmp;")
                db.write(wb)
            self.assertIsNone(db.get("tmp:a"))
            self.assertIsNone(db.get("tmp:b"))

            # MultiGet
            vals = db.multi_get(["user:1", "missing", "user:3", bin_k, "empty_val"])
            self.assertEqual(vals, [b"Alice", None, b"Charlie", bin_v, b""])

            # Snapshot isolation
            with db.snapshot() as snap:
                db.put("user:1", "Alice-v2")
                db.delete("user:2")
                self.assertEqual(db.get("user:1", snap.read_options()), b"Alice")
                self.assertEqual(db.get("user:2", snap.read_options()), b"Bob")
                self.assertEqual(db.get("user:1"), b"Alice-v2")
                self.assertIsNone(db.get("user:2"))

                with db.iterator(snap.read_options()) as it:
                    snap_users = list(it.items(prefix="user:"))
                self.assertEqual(
                    snap_users,
                    [(b"user:1", b"Alice"), (b"user:2", b"Bob"), (b"user:3", b"Charlie")],
                )

            # GLORAN DeleteRange
            db.delete_range("user:1", "user:3")
            self.assertIsNone(db.get("user:1"))
            db.put("user:1", "reborn")
            self.assertEqual(db.get("user:1"), b"reborn")

            db.flush()
            m = db.metrics()
            self.assertGreater(m.total_puts, 0)
            self.assertGreater(m.total_gets, 0)
            self.assertGreaterEqual(m.range_deletes, 1)

    def test_merge_string_append_and_time_bucket_rollup(self) -> None:
        # Int64Add counters
        c_opts = Options(merge_operator=MergeOperatorKind.INT64_ADD)
        with AetherDB.open(self.tmpdir / "cnt", c_opts) as db:
            db.merge("views", encode_int64(10))
            db.merge("views", encode_int64(25))
            db.merge("views", encode_int64(-3))
            raw = db.get("views")
            self.assertIsNotNone(raw)
            self.assertEqual(decode_int64(raw), 32)

        # StringAppend
        s_opts = Options(merge_operator=MergeOperatorKind.STRING_APPEND, string_append_delim="|")
        with AetherDB.open(self.tmpdir / "strapp", s_opts) as db:
            db.put("tags", "a")
            db.merge("tags", "b")
            db.merge("tags", "c")
            self.assertEqual(db.get("tags"), b"a|b|c")

        # StatsRollup + TimeBucketRollupPolicy
        r_opts = Options(
            memtable_size_bytes=256 * 1024,
            merge_operator=MergeOperatorKind.STATS_ROLLUP,
            time_bucket_rollup=TimeBucketRollup(min_level=1, bucket_size=60, sep=":"),
        )
        with AetherDB.open(self.tmpdir / "rollup", r_opts) as db:
            for i in range(120):
                ts = 1700000040 + i
                v = 10 + (i % 60)
                db.merge(f"cpu:host1:{ts:020d}", Stats(1, v, v, v).encode())
            db.compact_all()

            with db.iterator() as it:
                rows = [(k.decode(), Stats.decode(v)) for k, v in it]
            self.assertEqual(len(rows), 2)
            for _, agg in rows:
                self.assertEqual(agg.count, 60)
                self.assertEqual(agg.min_val, 10)
                self.assertEqual(agg.max_val, 69)

    def test_s3_infinite_storage_and_multithreaded_gil_release(self) -> None:
        s3_dir = self.tmpdir / "s3_store"
        db_dir = self.tmpdir / "s3_local"

        with LocalS3Server(s3_dir, "pykey", "pysecret", "us-east-1", True) as s3:
            ep = s3.start(0)
            opts = Options(
                memtable_size_bytes=256 * 1024,
                target_file_size_base=256 * 1024,
                block_cache_bytes=1024 * 1024,
                l1_compression=Compression.LZ4,
                s3=S3Config(
                    enabled=True,
                    endpoint=ep,
                    bucket="py-bucket",
                    prefix="py-test/",
                    region="us-east-1",
                    access_key="pykey",
                    secret_key="pysecret",
                    local_cache_budget_bytes=128 * 1024,
                    sync_upload=True,
                    range_prefetch_blocks=4,
                ),
            )
            with AetherDB.open(db_dir, opts) as db:
                errors = []

                def writer(tid: int) -> None:
                    try:
                        for i in range(500):
                            db.put(f"t{tid}:k{i:05d}", f"payload_{tid}_{i}")
                    except Exception as e:
                        errors.append(e)

                threads = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()
                self.assertEqual(errors, [])

                db.compact_all()
                db.evict_all_local_ssts_to_s3()
                self.assertEqual(db.metrics().local_cached_sst_bytes, 0)

                ranges_before = s3.range_read_count
                self.assertEqual(db.get("t2:k00250"), b"payload_2_250")
                self.assertGreater(s3.range_read_count, ranges_before)

            # Wipe local dir and cold-start recover from S3
            shutil.rmtree(db_dir)
            with AetherDB.open(db_dir, opts) as recovered:
                self.assertEqual(recovered.metrics().local_cached_sst_bytes, 0)
                self.assertEqual(recovered.get("t0:k00000"), b"payload_0_0")
                self.assertEqual(recovered.get("t3:k00499"), b"payload_3_499")

    def test_concurrent_close_double_close_and_gc_safety(self) -> None:
        db = AetherDB.open(self.tmpdir / "close_race")
        db.put("a", "1")
        db.put("b", "2")
        snap = db.snapshot()
        it = db.iterator(snap.read_options())
        it.seek_to_first()

        # Concurrent ops racing against close() must NEVER UAF/crash (either succeed or raise ClosedError)
        unexpected = []
        barrier = threading.Barrier(4)

        def worker(tid: int) -> None:
            barrier.wait()
            for i in range(200):
                try:
                    db.put(f"k:{tid}:{i}", "v")
                    db.get("a")
                except ClosedError:
                    break
                except Exception as e:
                    unexpected.append(e)
                    break

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(3)]
        for t in threads:
            t.start()
        barrier.wait()
        db.close()
        db.close()  # Idempotent double-close
        for t in threads:
            t.join()
        self.assertEqual(unexpected, [])

        with self.assertRaises(ClosedError):
            db.get("a")
        with self.assertRaises(ClosedError):
            db.metrics()

        # Snapshot + iterator still work safely after DB close!
        self.assertTrue(it.valid())
        self.assertEqual(it.key(), b"a")
        it.next()
        self.assertTrue(it.valid())
        self.assertEqual(it.key(), b"b")
        it.close()
        snap.release()

        # LocalS3Server closed-handle guard
        srv = LocalS3Server(self.tmpdir / "s3_closed")
        srv.close()
        with self.assertRaises(ClosedError):
            srv.start(0)


if __name__ == "__main__":
    unittest.main()
