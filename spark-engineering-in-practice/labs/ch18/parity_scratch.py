"""Healix Chapter 18, Section 18.6 3b, 3c and 3g: the scratch-script experiments.

3b: 3a's SQL report s (REPORT_SQL without the coalesce on quarantined) joined to itself on all seven
columns with == -- predicted 6; with eqNullSafe on every column -- 21; s.exceptAll(s).count() -- 0.
3c: d = sql_rep.union(sql_rep): df_rep.subtract(d) and d.subtract(df_rep) -- 0 and 0; df_rep.exceptAll(d)
and d.exceptAll(df_rep) -- 0 and 21.
3g: df_rep.explain() and sql_rep.explain(), then df_rep.sameSemantics(sql_rep) -- recorded, not checked
(RA-6): Generate explode(items...) and HashAggregate in both plans, a left-semi join in the DataFrame plan
only, sameSemantics False (the reviewer's PySpark 4.1.1 run).
Writes no files. Run from the workspace root:
    python labs/ch18/parity_scratch.py
Exit 0 when every prediction of 3b and 3c holds, 1 when one differs (report, do not change it).
"""
import io
import os
import re
import sys
from contextlib import redirect_stdout
from datetime import date
from functools import reduce

PATH = os.path.join("data", "healix", "ch17", "visit-documents.jsonl")
FIRST, LAST = date(2026, 5, 4), date(2026, 5, 10)
Q_COALESCE = "       coalesce(q.quarantined, 0)                   AS quarantined\n"


def plan_text(df):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain()
    return buf.getvalue()


def main():
    for where in (os.path.abspath(os.path.join("labs", "ch17")), os.path.abspath(os.path.join("labs", "ch18"))):
        sys.path.insert(1, where)
    from documents import read_documents
    from parity import REPORT_COLS, REPORT_SQL, report_df, report_sql
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch18-parity-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    bad = []

    def judge(name, got, want):
        ok = got == want
        bad.extend([] if ok else [name])
        print("%s: %s (predicted %s) %s" % (name, got, want, "AS PREDICTED" if ok else "DIFFERS"))

    try:
        sc = spark.sparkContext
        raw = read_documents(spark, PATH)
        raw.cache()
        df_rep = report_df(raw, FIRST, LAST)
        sql_rep = report_sql(spark, raw, FIRST, LAST)

        sc.setJobGroup("ch18-3b-self-join", "ch18-3b: 3a's SQL report joined to itself")
        if REPORT_SQL.count(Q_COALESCE) != 1:
            print("REFUSED 3b: the coalesce line is not in REPORT_SQL exactly once")
            return 1
        raw.createOrReplaceTempView("documents")
        s = spark.sql(REPORT_SQL.replace(Q_COALESCE, "       q.quarantined AS quarantined\n"),
                      args={"first": FIRST, "last": LAST})
        a, b = s.alias("a"), s.alias("b")
        eq = reduce(lambda x, y: x & y, [F.col("a." + c) == F.col("b." + c) for c in REPORT_COLS])
        ns = reduce(lambda x, y: x & y, [F.col("a." + c).eqNullSafe(F.col("b." + c)) for c in REPORT_COLS])
        judge("3b self-join on all seven columns with ==", a.join(b, eq).count(), 6)
        judge("3b self-join with eqNullSafe on every column", a.join(b, ns).count(), 21)
        judge("3b s.exceptAll(s).count()", s.exceptAll(s).count(), 0)

        sc.setJobGroup("ch18-3c-duplicates", "ch18-3c: subtract and exceptAll against a doubled report")
        d = sql_rep.union(sql_rep)
        judge("3c df_rep.subtract(d), d.subtract(df_rep)", (df_rep.subtract(d).count(), d.subtract(df_rep).count()),
              (0, 0))
        judge("3c df_rep.exceptAll(d), d.exceptAll(df_rep)",
              (df_rep.exceptAll(d).count(), d.exceptAll(df_rep).count()), (0, 21))

        sc.setJobGroup("ch18-3g-plans", "ch18-3g: explain() and sameSemantics (no action)")
        for name, df in (("df_rep", df_rep), ("sql_rep", sql_rep)):
            text = plan_text(df)
            print("3g %s.explain():" % name)
            print(text.rstrip())
            ops = []
            for label, pat in (("Generate explode(items)", r"Generate explode\(items#\d+\)"),
                               ("HashAggregate", r"\bHashAggregate\b"), ("SortMergeJoin", r"\bSortMergeJoin\b"),
                               ("BroadcastHashJoin", r"\bBroadcastHashJoin\b"), ("LeftSemi", r"\bLeftSemi\b"),
                               ("LeftOuter", r"\bLeftOuter\b")):
                n = len(re.findall(pat, text))
                if n:
                    ops.append("%s x%d" % (label, n))
            print("3g %s plan names (recorded): %s" % (name, ", ".join(ops) or "-"))
        print("3g df_rep.sameSemantics(sql_rep) = %s (recorded; the reviewer's 4.1.1 run gave False)"
              % df_rep.sameSemantics(sql_rep))
    finally:
        spark.stop()
    print("PARITY SCRATCH AS PREDICTED" if not bad else "PARITY SCRATCH DIFFERS: %s" % ", ".join(bad))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
