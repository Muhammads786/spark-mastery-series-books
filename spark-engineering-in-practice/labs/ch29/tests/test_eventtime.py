"""Tests for labs/ch29/eventtime.py (chapter Section 29.5.9): check_redeliveries on two small text files with a
consistent and a conflicting copy; watermark_facts on hand-written progress dictionaries, including one without
eventTime; state_census on a temporary directory tree with .crc files; hourly_counts on a tiny batch DataFrame with
one event either side of an hour boundary (hour_local in Sydney time); the constants.
Run from the workspace root:
    python labs/ch29/tests/test_eventtime.py
Exit 0 when every test passes, 1 otherwise.
"""
import json
import os
import sys
import tempfile
import unittest
import warnings

sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch28")))
sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch29")))
import eventtime  # noqa: E402
import streaming  # noqa: E402

warnings.simplefilter("ignore", ResourceWarning)  # py4j sockets at session stop; not a test result


def line(eid, status, t, emitted):
    return json.dumps({"event_id": eid, "appointment_id": "A29-0001", "facility_code": "HX-CBD", "status": status,
                       "event_time_utc": t, "source_sequence": 1, "emitted_at_utc": emitted},
                      separators=(",", ":")) + "\n"


class PlainPython(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(eventtime.WATERMARK, "2 hours")
        self.assertEqual(eventtime.CLINIC_ZONE, {c: "Australia/Sydney" for c in ("HX-BLK", "HX-CBD", "HX-PAR")})

    def test_check_redeliveries(self):
        with tempfile.TemporaryDirectory() as t:
            a, b = os.path.join(t, "a.json"), os.path.join(t, "b.json")
            open(a, "w").write(line("E1", "attended", "2026-04-07T08:00:00Z", "2026-04-07T09:00:00Z")
                               + line("E2", "booked", "2026-04-07T08:01:00Z", "2026-04-07T09:00:00Z"))
            open(b, "w").write(line("E1", "attended", "2026-04-07T08:00:00Z", "2026-04-07T10:00:00Z")
                               + line("E2", "cancelled", "2026-04-07T08:01:00Z", "2026-04-07T10:00:00Z")
                               + line("E3", "booked", "2026-04-07T09:01:00Z", "2026-04-07T10:00:00Z"))
            self.assertEqual(eventtime.check_redeliveries([a, b]), (2, [(b, 2, "E2", ["status"], a)]))
            self.assertEqual(eventtime.check_redeliveries([a]), (0, []))

    def test_watermark_facts(self):
        progress = [{"batchId": 0, "numInputRows": 60, "eventTime": {"watermark": "1970-01-01T00:00:00.000Z"},
                     "stateOperators": [{"numRowsDroppedByWatermark": 0}, {"numRowsDroppedByWatermark": 0}]},
                    {"numInputRows": 0},
                    {"batchId": 1, "numInputRows": 70, "eventTime": {},
                     "stateOperators": [{"numRowsDroppedByWatermark": 2}, {}]},
                    {"batchId": 2, "numInputRows": 0, "stateOperators": [{"numRowsDroppedByWatermark": 1}]}]
        self.assertEqual(eventtime.watermark_facts(progress), [(0, 60, "1970-01-01T00:00:00.000Z", 0),
                                                               (1, 70, None, 2), (2, 0, None, 1)])
        with self.assertRaises(ValueError):
            eventtime.watermark_facts([{"batchId": 0, "numInputRows": 1, "stateOperators": [{}, {}]}])

    def test_state_census(self):
        with tempfile.TemporaryDirectory() as t:
            self.assertIsNone(eventtime.state_census(t))
            for op in ("0", "1"):
                for p in ("0", "1", "2", "3"):
                    os.makedirs(os.path.join(t, "state", op, p))
                open(os.path.join(t, "state", op, ".x.crc"), "w").write("")
            os.makedirs(os.path.join(t, "state", "_tmp"))
            self.assertEqual(eventtime.state_census(t), {0: [0, 1, 2, 3], 1: [0, 1, 2, 3]})


class WithSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("ch29-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_hourly_counts_hour_boundary(self):
        from datetime import datetime, timezone
        u = timezone.utc  # aware datetimes: naive ones would be read in the box's local zone
        rows = [("E1", "A1", "HX-CBD", "attended", datetime(2026, 4, 7, 8, 59, 59, tzinfo=u), 1, datetime(2026, 4, 7, 9, 0, tzinfo=u)),
                ("E2", "A2", "HX-CBD", "attended", datetime(2026, 4, 7, 9, 0, 0, tzinfo=u), 2, datetime(2026, 4, 7, 10, 0, tzinfo=u))]
        df = self.spark.createDataFrame(rows, streaming.EVENT_SCHEMA)
        got = sorted((r["hour_local"], r["facility_code"], r["status"], r["events"])
                     for r in eventtime.hourly_counts(df).collect())
        self.assertEqual(got, [("2026-04-07 18:00", "HX-CBD", "attended", 1), ("2026-04-07 19:00", "HX-CBD", "attended", 1)])

    def test_deduplicated_is_lazy(self):
        with tempfile.TemporaryDirectory() as t:
            self.assertTrue(eventtime.deduplicated(streaming.event_stream(self.spark, t)).isStreaming)
            self.assertEqual(self.spark.streams.active, [])
        self.assertTrue(callable(eventtime.write_updates("/nowhere")))


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
