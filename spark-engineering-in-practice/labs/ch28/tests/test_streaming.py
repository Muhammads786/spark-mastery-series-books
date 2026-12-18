"""Tests for labs/ch28/streaming.py (chapter Section 28.5.9): the four plain-Python names on the fixture files and
temporary directories (check_lines, drop_file, checkpoint_census, batch_facts), the schema and keys, and a Spark
test that current_status and status_counts give Section 28.3's run-1 counts on a batch read, that event_stream
returns a streaming DataFrame without starting a query, and that write_current returns a function.
Run from the workspace root (after tools/generate_ch28_files.py):
    python labs/ch28/tests/test_streaming.py
Exit 0 when every test passes, 1 otherwise.
"""
import json
import os
import sys
import tempfile
import unittest
import warnings

sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch28")))
import streaming  # noqa: E402

warnings.simplefilter("ignore", ResourceWarning)  # py4j sockets at session stop; not a test result
D = os.path.join("data", "healix", "ch28")


class PlainPython(unittest.TestCase):
    def test_schema_and_keys(self):
        self.assertEqual(streaming.EVENT_KEYS, ("event_id", "appointment_id", "facility_code", "status",
                                                "event_time_utc", "source_sequence", "emitted_at_utc"))
        self.assertEqual(streaming.EVENT_SCHEMA.simpleString(),
                         "struct<event_id:string,appointment_id:string,facility_code:string,status:string,"
                         "event_time_utc:timestamp,source_sequence:bigint,emitted_at_utc:timestamp>")

    def test_check_lines(self):
        for n in range(1, 6):
            self.assertEqual(streaming.check_lines(os.path.join(D, "events-%02d.json" % n)), [])
        self.assertEqual(streaming.check_lines(os.path.join(D, "events-03-mutation.json")),
                         [(17, ["facilty_code"], ["facility_code"])])
        self.assertEqual(streaming.check_lines(os.path.join(D, "events-empty.json")), [])
        with tempfile.TemporaryDirectory() as t:
            p = os.path.join(t, "x.json")
            with open(p, "w") as fh:
                fh.write('{"event_id":"E"}\n[1, 2]\n')
            with self.assertRaises(ValueError):
                streaming.check_lines(p)
            with open(p, "w") as fh:
                fh.write("not json\n")
            with self.assertRaises(ValueError):
                streaming.check_lines(p)

    def test_drop_file(self):
        with tempfile.TemporaryDirectory() as t:
            src = os.path.join(D, "events-01.json")
            final = streaming.drop_file(src, t, 1700000000)
            self.assertEqual(final, os.path.join(t, "events-01.json"))
            self.assertEqual(os.listdir(t), ["events-01.json"])
            self.assertEqual(int(os.path.getmtime(final)), 1700000000)
            with open(src, "rb") as a, open(final, "rb") as b:
                self.assertEqual(a.read(), b.read())

    def test_checkpoint_census(self):
        with tempfile.TemporaryDirectory() as t:
            for d in ("offsets", "commits", os.path.join("sources", "0")):
                os.makedirs(os.path.join(t, d))
                for n in ("0", "1", ".0.crc", "x"):
                    open(os.path.join(t, d, n), "w").write("v1\n")
            for n, paths in (("0", ["a", "b"]), ("1", ["b", "c"])):
                with open(os.path.join(t, "sources", "0", n), "w") as fh:
                    fh.write("v1\n" + "".join(json.dumps({"path": p, "timestamp": 1, "batchId": int(n)}) + "\n"
                                              for p in paths))
            self.assertEqual(streaming.checkpoint_census(t), {"offsets": [0, 1], "commits": [0, 1],
                                                              "sources": [0, 1], "paths": 3, "state": None})
            for p in ("0", "1", "2", "3"):
                os.makedirs(os.path.join(t, "state", "0", p))
            self.assertEqual(streaming.checkpoint_census(t)["state"], [0, 1, 2, 3])

    def test_batch_facts(self):
        progress = [{"batchId": 0, "numInputRows": 50, "stateOperators": [{"numRowsTotal": 50}]},
                    {"numInputRows": 0},
                    {"batchId": 1, "numInputRows": 50, "stateOperators": []}]
        self.assertEqual(streaming.batch_facts(progress), [(0, 50, 50), (1, 50, None)])
        with self.assertRaises(ValueError):
            streaming.batch_facts([{"batchId": 0}])
        with self.assertRaises(ValueError):
            streaming.batch_facts([{"batchId": 0, "numInputRows": 1, "stateOperators": [{}]}])


class WithSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("ch28-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_batch_counts_run1(self):
        ev = (self.spark.read.schema(streaming.EVENT_SCHEMA).option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
              .json([os.path.join(D, "events-%02d.json" % n) for n in (1, 2, 3)]))
        cur = streaming.current_status(ev)
        self.assertEqual(cur.count(), 100)
        counts = sorted(tuple(r) for r in streaming.status_counts(cur).collect())
        self.assertEqual(len(counts), 14)
        self.assertEqual(sum(c[2] for c in counts), 100)
        self.assertIn(("HX-BLK", "booked", 19), counts)

    def test_six_hand_written_events(self):
        from datetime import datetime
        t = lambda h, m: datetime(2026, 4, 6, h, m)  # noqa: E731
        rows = [("E1", "X1", "HX-CBD", "booked", t(8, 0), 1, t(8, 0)), ("E2", "X2", "HX-CBD", "booked", t(8, 1), 2, t(8, 1)),
                ("E3", "X3", "HX-PAR", "booked", t(8, 2), 3, t(8, 2)), ("E4", "X2", "HX-CBD", "rescheduled", t(9, 1), 4, t(9, 1)),
                ("E5", "X1", "HX-CBD", "attended", t(10, 0), 5, t(10, 0)),
                ("E6", "X2", "HX-CBD", "cancelled", t(10, 1), 6, t(10, 1))]
        ev = self.spark.createDataFrame(rows, streaming.EVENT_SCHEMA)
        cur = sorted((r["appointment_id"], r["facility_code"], r["status"], r["source_sequence"])
                     for r in streaming.current_status(ev).collect())
        self.assertEqual(cur, [("X1", "HX-CBD", "attended", 5), ("X2", "HX-CBD", "cancelled", 6),
                               ("X3", "HX-PAR", "booked", 3)])
        counts = sorted(tuple(r) for r in streaming.status_counts(streaming.current_status(ev)).collect())
        self.assertEqual(counts, [("HX-CBD", "attended", 1), ("HX-CBD", "cancelled", 1), ("HX-PAR", "booked", 1)])
        self.assertEqual(streaming.status_counts(ev.limit(0)).schema.simpleString(),
                         "struct<facility_code:string,status:string,appointments:bigint>")

    def test_event_stream_is_streaming(self):
        with tempfile.TemporaryDirectory() as t:
            df = streaming.event_stream(self.spark, t)
            self.assertTrue(df.isStreaming)
            self.assertEqual(self.spark.streams.active, [])
        self.assertTrue(callable(streaming.write_current("/nowhere")))


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
