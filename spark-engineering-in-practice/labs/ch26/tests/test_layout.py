"""Tests for labs/ch26/layout.py (chapter Section 26.5.9): census on a temporary tree with .crc and _SUCCESS files,
cached_rdds without Spark, and the four writers on six hand-written rows in a local[2] session (no UI).
Run from the workspace root:
    python labs/ch26/tests/test_layout.py
Exit 0 when every test passes, 1 otherwise.
"""
import os
import shutil
import sys
import tempfile
import unittest
import warnings
from datetime import datetime, timezone

sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch20")))
sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch26")))
import layout  # noqa: E402

warnings.simplefilter("ignore", ResourceWarning)  # py4j sockets at session stop; not a test result


def touch(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        fh.write("x")


class CensusTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="ch26-census-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_counts_part_files_only(self):
        for name in ("part-00000-a.c000.snappy.parquet", "part-00001-b.c000.snappy.parquet"):
            touch(os.path.join(self.root, "facility_code=HX-BLK", name))
            touch(os.path.join(self.root, "facility_code=HX-BLK", "." + name + ".crc"))
        touch(os.path.join(self.root, "facility_code=HX-CBD", "part-00002-c.c000.snappy.parquet"))
        touch(os.path.join(self.root, "_SUCCESS"))
        touch(os.path.join(self.root, "._SUCCESS.crc"))
        touch(os.path.join(self.root, "facility_code=HX-PAR", "notes.parquet"))
        touch(os.path.join(self.root, "facility_code=HX-PAR", "part-00003.csv"))
        os.makedirs(os.path.join(self.root, "facility_code=HX-PAR", "part-dir.parquet"))
        self.assertEqual(layout.census(self.root), {"facility_code=HX-BLK": 2, "facility_code=HX-CBD": 1})

    def test_nested_and_top_level(self):
        touch(os.path.join(self.root, "event_date=2026-04-01", "facility_code=HX-BLK", "part-0.parquet"))
        touch(os.path.join(self.root, "part-1.parquet"))
        self.assertEqual(layout.census(self.root), {"": 1, "event_date=2026-04-01/facility_code=HX-BLK": 1})

    def test_empty_layout(self):
        touch(os.path.join(self.root, "_SUCCESS"))
        self.assertEqual(layout.census(self.root), {})

    def test_missing_root_raises(self):
        with self.assertRaises(ValueError):
            layout.census(os.path.join(self.root, "nothing-here"))


class CachedRddsTests(unittest.TestCase):
    def test_entries(self):
        got = layout.cached_rdds([{"id": 7, "name": "x", "numPartitions": 2, "numCachedPartitions": 2,
                                   "memoryUsed": 1, "diskUsed": 0}])
        self.assertEqual(got, [(7, 2, 2)])

    def test_empty_list(self):
        self.assertEqual(layout.cached_rdds([]), [])

    def test_missing_key_raises(self):
        with self.assertRaises(ValueError):
            layout.cached_rdds([{"id": 1, "numPartitions": 2}])

    def test_non_integer_raises(self):
        for bad in ("2", 2.0, True, None):
            with self.assertRaises(ValueError):
                layout.cached_rdds([{"id": 1, "numPartitions": 2, "numCachedPartitions": bad}])

    def test_not_a_list_raises(self):
        with self.assertRaises(ValueError):
            layout.cached_rdds({"id": 1})


class WriterTests(unittest.TestCase):
    """Six rows: four HX-BLK (two dates), one HX-CBD, one HX-PAR."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("healix-ch26-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.adaptive.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
        t = datetime(2026, 4, 1, 7, 0, tzinfo=timezone.utc)  # aware: a naive value would use the OS time zone
        u = datetime(2026, 4, 2, 7, 0, tzinfo=timezone.utc)
        rows = [("A1", "P1", "HX-BLK", t, "attended", 1, t), ("A2", "P2", "HX-BLK", t, "cancelled", 2, t),
                ("A3", "P3", "HX-BLK", u, "attended", 3, u), ("A4", "P4", "HX-BLK", u, "attended", 4, u),
                ("A5", "P5", "HX-CBD", t, "attended", 5, t), ("A6", "P6", "HX-PAR", u, "rescheduled", 6, u)]
        cls.df = cls.spark.createDataFrame(rows, layout.STATE_SCHEMA).repartition(2)
        cls.tmp = tempfile.mkdtemp(prefix="ch26-writers-")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def read(self, path, schema=None):
        df = self.spark.read.schema(schema or layout.STATE_SCHEMA).parquet(path)
        return sorted((r["facility_code"], r["rows"], r["seq_sum"]) for r in layout.totals(df).collect())

    def test_constants(self):
        self.assertEqual(layout.CLINICS, ("HX-BLK", "HX-CBD", "HX-PAR"))
        self.assertEqual(layout.RECORDS_CAP, 150)
        self.assertTrue(layout.FINE_SCHEMA.endswith(", event_date DATE"))

    def test_writers_return_writers(self):
        from pyspark.sql import DataFrameWriter
        for w in (layout.daily_writer(self.df), layout.compact_writer(self.df),
                  layout.fine_writer(layout.with_event_date(self.df)), layout.capped_writer(self.df, 2)):
            self.assertIsInstance(w, DataFrameWriter)

    def test_compact_one_file_per_clinic(self):
        p = os.path.join(self.tmp, "compact")
        layout.compact_writer(self.df).parquet(p)
        self.assertEqual(layout.census(p), {"facility_code=HX-BLK": 1, "facility_code=HX-CBD": 1,
                                            "facility_code=HX-PAR": 1})
        self.assertEqual(self.read(p), [("HX-BLK", 4, 10), ("HX-CBD", 1, 5), ("HX-PAR", 1, 6)])

    def test_daily_appends(self):
        p = os.path.join(self.tmp, "events")
        for _ in range(2):
            layout.daily_writer(self.df.coalesce(1)).parquet(p)
        self.assertEqual(layout.census(p), {"facility_code=HX-BLK": 2, "facility_code=HX-CBD": 2,
                                            "facility_code=HX-PAR": 2})
        self.assertEqual(self.read(p), [("HX-BLK", 8, 20), ("HX-CBD", 2, 10), ("HX-PAR", 2, 12)])

    def test_fine_one_file_per_cell(self):
        p = os.path.join(self.tmp, "fine")
        layout.fine_writer(layout.with_event_date(self.df)).parquet(p)
        self.assertEqual(layout.census(p), {"event_date=2026-04-01/facility_code=HX-BLK": 1,
                                            "event_date=2026-04-02/facility_code=HX-BLK": 1,
                                            "event_date=2026-04-01/facility_code=HX-CBD": 1,
                                            "event_date=2026-04-02/facility_code=HX-PAR": 1})
        self.assertEqual(self.read(p, layout.FINE_SCHEMA), [("HX-BLK", 4, 10), ("HX-CBD", 1, 5), ("HX-PAR", 1, 6)])

    def test_capped(self):
        p = os.path.join(self.tmp, "capped")
        layout.capped_writer(self.df, 3).parquet(p)
        self.assertEqual(layout.census(p), {"facility_code=HX-BLK": 2, "facility_code=HX-CBD": 1,
                                            "facility_code=HX-PAR": 1})

    def test_reports(self):
        cs = sorted(tuple(r) for r in layout.clinic_status_report(self.df).collect())
        self.assertEqual(cs, [("HX-BLK", "attended", 3), ("HX-BLK", "cancelled", 1), ("HX-CBD", "attended", 1),
                              ("HX-PAR", "rescheduled", 1)])
        dr = sorted((str(r["event_date"]), r["appointments"]) for r in layout.date_report(self.df).collect())
        self.assertEqual(dr, [("2026-04-01", 3), ("2026-04-02", 3)])
        self.assertEqual(layout.date_report(self.df).columns, ["event_date", "appointments"])
        self.assertEqual(layout.clinic_status_report(self.df).columns, ["facility_code", "status", "appointments"])


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
