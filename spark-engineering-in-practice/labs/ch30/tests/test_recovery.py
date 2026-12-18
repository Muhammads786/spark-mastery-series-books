"""Tests for labs/ch30/recovery.py (chapter Section 30.5.9; handover item 3): log_facts on hand-written rows with and
without a duplicate key (surplus rows); uncommitted on census dictionaries; offset_watermark on a temporary
offsets/6 file with three lines; state_versions on a temporary state/ tree with .delta and .crc files;
crash_after_write with a stub writer (writes, then raises only for the crash batch); replay_report on two tiny
hourly tables (Spark, batch only); the constants.
Run from the workspace root:
    python labs/ch30/tests/test_recovery.py
Exit 0 when every test passes, 1 otherwise.
"""
import json
import os
import sys
import tempfile
import unittest
import warnings

for _d in (os.path.join("labs", "ch28"), os.path.join("labs", "ch29"), os.path.join("labs", "ch30")):
    sys.path.insert(1, os.path.abspath(_d))
import recovery  # noqa: E402

warnings.simplefilter("ignore", ResourceWarning)  # py4j sockets at session stop; not a test result


def row(b, h, c, s, e=1):
    return {"batch_id": b, "hour_start_utc": h, "facility_code": c, "status": s, "events": e}


class PlainPython(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(recovery.CRASH_BATCH, 6)
        self.assertTrue(issubclass(recovery.InjectedCrash, Exception))

    def test_log_facts(self):
        rows = [row(0, "h1", "HX-BLK", "attended"), row(0, "h1", "HX-CBD", "attended"), row(1, "h2", "HX-BLK", "attended")]
        self.assertEqual(recovery.log_facts(rows), ([0, 1], [2, 1], 0))
        twice = rows + [row(1, "h2", "HX-BLK", "attended", 5)]
        self.assertEqual(recovery.log_facts(twice), ([0, 1], [2, 2], 1))
        thrice = twice + [row(1, "h2", "HX-BLK", "attended")]
        self.assertEqual(recovery.log_facts(thrice)[2], 2)  # a key written three times adds 2
        self.assertEqual(recovery.log_facts([]), ([], [], 0))

    def test_uncommitted(self):
        self.assertEqual(recovery.uncommitted({"offsets": [0, 1, 2, 3, 4, 5, 6], "commits": [0, 1, 2, 3, 4, 5]}), [6])
        self.assertEqual(recovery.uncommitted({"offsets": [0, 1], "commits": [0, 1]}), [])
        self.assertEqual(recovery.uncommitted({"offsets": [3, 2, 1], "commits": [1]}), [2, 3])

    def test_offset_watermark(self):
        with tempfile.TemporaryDirectory() as t:
            os.makedirs(os.path.join(t, "offsets"))
            with open(os.path.join(t, "offsets", "6"), "w") as fh:
                fh.write("v1\n" + json.dumps({"batchWatermarkMs": 1775563140000, "batchTimestampMs": 1, "conf": {}})
                         + "\n" + json.dumps({"logOffset": 6}) + "\n")
            self.assertEqual(recovery.offset_watermark(t, 6), 1775563140000)
            self.assertIsInstance(recovery.offset_watermark(t, 6), int)
            with self.assertRaises(OSError):
                recovery.offset_watermark(t, 7)

    def test_state_versions(self):
        with tempfile.TemporaryDirectory() as t:
            self.assertEqual(recovery.state_versions(t), {})
            for op in ("0", "1"):
                for p in ("0", "1"):
                    os.makedirs(os.path.join(t, "state", op, p))
                for v in (1, 2, 3, 10):
                    open(os.path.join(t, "state", op, "0", "%d.delta" % v), "w").close()
                    open(os.path.join(t, "state", op, "0", ".%d.delta.crc" % v), "w").close()
                open(os.path.join(t, "state", op, "0", "2.snapshot"), "w").close()
            os.makedirs(os.path.join(t, "state", "_metadata"))
            self.assertEqual(recovery.state_versions(t), {0: [1, 2, 3, 10], 1: [1, 2, 3, 10]})

    def test_crash_after_write(self):
        seen = []
        f = recovery.crash_after_write(lambda df, bid: seen.append((df, bid)))
        f("a", 5)
        with self.assertRaises(recovery.InjectedCrash) as cm:
            f("b", 6)
        self.assertEqual(str(cm.exception), "injected crash after the sink, batch 6")
        self.assertEqual(seen, [("a", 5), ("b", 6)])  # the write happened before the raise
        g = recovery.crash_after_write(lambda df, bid: seen.append(bid), crash_batch=7)
        g(None, 6)
        with self.assertRaises(recovery.InjectedCrash):
            g(None, 7)


class WithSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("ch30-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_replay_report(self):
        schema = "hour_local string, facility_code string, status string, events bigint"
        live = self.spark.createDataFrame([("18:00", "HX-BLK", "attended", 12), ("18:00", "HX-CBD", "attended", 3),
                                           ("19:00", "HX-PAR", "cancelled", 4)], schema)
        replay = self.spark.createDataFrame([("18:00", "HX-BLK", "attended", 12), ("18:00", "HX-CBD", "attended", 4),
                                             ("17:00", "HX-BLK", "attended", 1)], schema)
        rep = recovery.replay_report(live, replay)
        self.assertEqual(rep.schema.simpleString(), "struct<hour_local:string,facility_code:string,status:string,"
                                                    "live_events:bigint,replay_events:bigint>")
        self.assertEqual(sorted(tuple(r) for r in rep.collect()),
                         [("17:00", "HX-BLK", "attended", 0, 1), ("18:00", "HX-CBD", "attended", 3, 4),
                          ("19:00", "HX-PAR", "cancelled", 4, 0)])
        self.assertEqual(recovery.replay_report(live, live).count(), 0)
        self.assertEqual(self.spark.streams.active, [])


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
