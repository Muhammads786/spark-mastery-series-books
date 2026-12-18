"""Tests for labs/ch25/joins.py (chapter Section 25.5.9): join_stage and task_reads without Spark, and the four
forms on six hand-written rows (one hot key, two others) in a local[2] session. Run from the workspace root:
    python labs/ch25/tests/test_joins.py
Exit 0 when every test passes, 1 otherwise.
"""
import os
import sys
import unittest
import warnings

sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch25")))
import joins  # noqa: E402

warnings.simplefilter("ignore", ResourceWarning)  # py4j sockets at session stop; not a test result


def attempt(sid, read, write):
    return {"stageId": sid, "attemptId": 0, "shuffleReadRecords": read, "shuffleWriteRecords": write}


def task(status, read):
    return {"taskId": 1, "status": status, "taskMetrics": {"shuffleReadMetrics": {"recordsRead": read}}}


class JoinStageTests(unittest.TestCase):
    def test_the_one_stage_that_reads_and_writes(self):
        got = joins.join_stage([attempt(1, 0, 2000), attempt(2, 0, 401), attempt(3, 2401, 27), attempt(4, 27, 0)])
        self.assertEqual(got["stageId"], 3)

    def test_none_when_no_candidate(self):
        self.assertIsNone(joins.join_stage([attempt(1, 0, 0), attempt(2, 0, 0)]))

    def test_none_when_two_candidates(self):
        self.assertIsNone(joins.join_stage([attempt(1, 5, 5), attempt(2, 3, 3)]))

    def test_missing_key_raises(self):
        with self.assertRaises(ValueError):
            joins.join_stage([{"stageId": 1, "shuffleReadRecords": 1}])

    def test_non_integer_raises(self):
        with self.assertRaises(ValueError):
            joins.join_stage([attempt(1, "1,280", 3)])
        with self.assertRaises(ValueError):
            joins.join_stage([attempt(1, True, 3)])


class TaskReadsTests(unittest.TestCase):
    def test_sorted_success_only(self):
        tl = [task("SUCCESS", 1456), task("SUCCESS", 291), task("FAILED", 9), task("SUCCESS", 306)]
        self.assertEqual(joins.task_reads(tl), [291, 306, 1456])

    def test_missing_field_raises(self):
        with self.assertRaises(ValueError):
            joins.task_reads([{"taskId": 1, "status": "SUCCESS", "taskMetrics": {}}])
        with self.assertRaises(ValueError):
            joins.task_reads([{"taskId": 1, "status": "SUCCESS", "taskMetrics": {"shuffleReadMetrics": {}}}])

    def test_non_integer_raises(self):
        with self.assertRaises(ValueError):
            joins.task_reads([task("SUCCESS", "12")])


class FormsTests(unittest.TestCase):
    """Six appointments (hot key P-H four times, P-1 and P-2 once each) and a three-row register."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("healix-ch25-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.adaptive.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
        rows = [("A1", "P-H", "HX-BLK", 1), ("A2", "P-H", "HX-BLK", 2), ("A3", "P-H", "HX-CBD", 3),
                ("A4", "P-H", "HX-CBD", 4), ("A5", "P-1", "HX-BLK", 5), ("A6", "P-2", "HX-CBD", 6)]
        cls.appointments = cls.spark.createDataFrame(
            rows, "appointment_id string, patient_id string, facility_code string, source_sequence bigint")
        cls.patients = cls.spark.createDataFrame(
            [("P-H", "unknown", "HX-CBD"), ("P-1", "yes", "HX-BLK"), ("P-2", "no", "HX-CBD")], joins.PATIENT_SCHEMA)
        cls.expected = sorted([("HX-BLK", "unknown", 2), ("HX-CBD", "unknown", 2), ("HX-BLK", "yes", 1),
                               ("HX-CBD", "no", 1)])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def report(self, df):
        self.assertEqual(df.columns, joins.REPORT_COLUMNS)
        return sorted((r["facility_code"], r["sms_consent"], r["appointments"]) for r in df.collect())

    def test_merge(self):
        self.assertEqual(self.report(joins.by_merge(self.appointments, self.patients)), self.expected)

    def test_broadcast(self):
        self.assertEqual(self.report(joins.by_broadcast(self.appointments, self.patients)), self.expected)

    def test_isolating(self):
        self.assertEqual(self.report(joins.by_isolating(self.appointments, self.patients, "P-H")), self.expected)

    def test_salting(self):
        self.assertEqual(self.report(joins.by_salting(self.appointments, self.patients, 4)), self.expected)

    def test_orphans_and_keys(self):
        extra = self.appointments.union(self.spark.createDataFrame(
            [("A7", "P-9", "HX-PAR", 7)], self.appointments.schema))
        self.assertEqual([(r["appointment_id"], r["patient_id"]) for r in joins.orphans(extra, self.patients).collect()],
                         [("A7", "P-9")])
        counts = sorted((r["patient_id"], r["rows"]) for r in joins.key_counts(self.appointments).collect())
        self.assertEqual(counts, [("P-1", 1), ("P-2", 1), ("P-H", 4)])

    def test_constants(self):
        self.assertEqual((joins.HOT_KEY, joins.SALTS), ("P25-0000", 4))


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
