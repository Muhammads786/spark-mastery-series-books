"""Tests for labs/ch27/adaptive.py (chapter Section 27.5.9): the five plain-Python names on captured plan texts and
canned JSON (a plan without AQE, an initial and a final adaptive plan, an execution with two AQEShuffleRead nodes),
and a Spark test that apply_settings and restore_settings leave the session as they found it.
Run from the workspace root:
    python labs/ch27/tests/test_adaptive.py
Exit 0 when every test passes, 1 otherwise.
"""
import os
import sys
import unittest
import warnings

for _d in ("ch20", "ch23", "ch25", "ch27"):
    sys.path.insert(1, os.path.abspath(os.path.join("labs", _d)))
import adaptive  # noqa: E402

warnings.simplefilter("ignore", ResourceWarning)  # py4j sockets at session stop; not a test result

STATIC_PLAN = """== Physical Plan ==
* HashAggregate (12)
+- Exchange (11)
   +- * SortMergeJoin Inner (8)
      :- * Sort (4)
      +- * Sort (7)

(8) SortMergeJoin [codegen id : 5]
Left keys [1]: [patient_id#1]
Join type: Inner
"""
INITIAL_PLAN = """== Physical Plan ==
AdaptiveSparkPlan (14)
+- HashAggregate (13)
   +- SortMergeJoin Inner (9)

(9) SortMergeJoin
Join type: Inner

(14) AdaptiveSparkPlan
Output [3]: [facility_code#2, sms_consent#20, appointments#30L]
Arguments: isFinalPlan=false
"""
FINAL_TEXT = ("AdaptiveSparkPlan isFinalPlan=true\n+- == Final Plan ==\n   BroadcastHashJoin\n"
              "+- == Initial Plan ==\n   SortMergeJoin\n")


def node(nid, name, metrics=()):
    return {"nodeId": nid, "nodeName": name, "metrics": [{"name": n, "value": v} for n, v in metrics]}


class InitialFactsTests(unittest.TestCase):
    def test_static(self):
        self.assertEqual(adaptive.initial_facts(STATIC_PLAN),
                         {"adaptive": False, "final": None, "joins": ["SortMergeJoin"]})

    def test_initial_adaptive(self):
        self.assertEqual(adaptive.initial_facts(INITIAL_PLAN),
                         {"adaptive": True, "final": "false", "joins": ["SortMergeJoin"]})

    def test_final_adaptive_text(self):
        facts = adaptive.initial_facts(FINAL_TEXT)
        self.assertEqual((facts["adaptive"], facts["final"], facts["joins"]), (True, "true", []))

    def test_join_names_only_from_numbered_lines(self):
        text = "== Physical Plan ==\n(1) BroadcastHashJoin\n(2) Scan csv \n(3) ShuffledHashJoin [codegen id : 2]\n"
        self.assertEqual(adaptive.initial_facts(text)["joins"], ["BroadcastHashJoin", "ShuffledHashJoin"])


class ExecutionTests(unittest.TestCase):
    EXEC = {"planDescription": FINAL_TEXT,
            "nodes": [node(0, "AdaptiveSparkPlan"), node(3, "AQEShuffleRead", [("number of partitions", "1"),
                                                                              ("partition data size", "17.8 KiB")]),
                      node(1, "AQEShuffleRead", [("number of skewed partitions", "1"),
                                                 ("number of skewed partition splits", "5"),
                                                 ("number of partitions", "1,024")]),
                      node(2, "SortMergeJoin(skew=true)")]}

    def test_final_nodes(self):
        self.assertEqual(adaptive.final_nodes(self.EXEC),
                         ["AdaptiveSparkPlan", "AQEShuffleRead", "AQEShuffleRead", "SortMergeJoin(skew=true)"])
        with self.assertRaises(ValueError):
            adaptive.final_nodes({"planDescription": ""})
        with self.assertRaises(ValueError):
            adaptive.final_nodes({"nodes": [{"nodeId": 1}]})

    def test_is_final(self):
        self.assertIs(adaptive.is_final(self.EXEC), True)
        self.assertIs(adaptive.is_final({"planDescription": "AdaptiveSparkPlan isFinalPlan=false"}), False)
        self.assertIsNone(adaptive.is_final({"planDescription": "== Physical Plan ==\nSortMergeJoin"}))
        with self.assertRaises(ValueError):
            adaptive.is_final({"nodes": []})

    def test_aqe_reads_two_nodes_in_plan_order(self):
        got = adaptive.aqe_reads(self.EXEC)
        self.assertEqual(got[0], {"number of skewed partitions": 1, "number of skewed partition splits": 5,
                                  "number of partitions": 1024})
        self.assertEqual(got[1]["number of partitions"], 1)
        self.assertEqual(got[1]["partition data size"], "17.8 KiB")  # a size text is kept, never a count
        self.assertEqual(adaptive.aqe_reads({"nodes": [node(1, "SortMergeJoin")]}), [])


class ScanStageTests(unittest.TestCase):
    def a(self, sid, inp, write):
        return {"stageId": sid, "inputRecords": inp, "shuffleWriteRecords": write}

    def test_the_one(self):
        self.assertEqual(adaptive.scan_stage([self.a(1, 2000, 2000), self.a(2, 401, 401), self.a(3, 0, 9)],
                                             2000)["stageId"], 1)

    def test_none_and_more(self):
        self.assertIsNone(adaptive.scan_stage([self.a(1, 2000, 0)], 2000))
        with self.assertRaises(ValueError):
            adaptive.scan_stage([self.a(1, 2000, 5), self.a(2, 2000, 5)], 2000)
        with self.assertRaises(ValueError):
            adaptive.scan_stage([{"stageId": 1, "inputRecords": 2000}], 2000)


class FormsTests(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(adaptive.SESSION_SETTINGS["spark.shuffle.compress"], "false")
        self.assertEqual(sorted(adaptive.FORMS), ["aqe", "runtime-broadcast", "skew-split", "static"])
        names = set(adaptive.FORMS["static"])
        self.assertEqual(len(names), 10)
        for f in adaptive.FORMS.values():
            self.assertEqual(set(f), names)
            self.assertTrue(all(isinstance(v, str) for v in f.values()))


class SettingsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        b = SparkSession.builder.master("local[2]").appName("healix-ch27-tests").config("spark.ui.enabled", "false")
        for k, v in adaptive.SESSION_SETTINGS.items():
            b = b.config(k, v)
        cls.spark = b.getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def snapshot(self):
        return {k: self.spark.conf.get(k, None) for k in adaptive.FORMS["static"]}

    def test_apply_then_restore_leaves_the_session_as_found(self):
        before = self.snapshot()
        for name in ("static", "aqe", "runtime-broadcast", "skew-split"):
            previous = adaptive.apply_settings(self.spark, adaptive.FORMS[name])
            for k, v in adaptive.FORMS[name].items():
                self.assertEqual(self.spark.conf.get(k), v)
            adaptive.restore_settings(self.spark, previous)
            self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.spark.conf.get("spark.shuffle.compress"), "false")

    def test_report_has_no_hint(self):
        a = self.spark.createDataFrame([("A1", "P1", "HX-BLK")], "appointment_id string, patient_id string, "
                                                                  "facility_code string")
        p = self.spark.createDataFrame([("P1", "yes", "HX-BLK")], "patient_id string, sms_consent string, "
                                                                  "home_facility_code string")
        df = adaptive.report(a, p)
        self.assertEqual(df.columns, ["facility_code", "sms_consent", "appointments"])
        self.assertEqual([tuple(r) for r in df.collect()], [("HX-BLK", "yes", 1)])


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
