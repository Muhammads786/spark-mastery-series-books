"""Chapter 18 runtime assumptions RA-1, RA-2, RA-3, RA-4, RA-6 and RA-7, recorded (not asserted) on PySpark 4.1.1.

RA-1 views and parameters: createOrReplaceTempView twice (silent replace); the view from a new session;
     named markers bound from datetime.date (the type of :d); BETWEEN inclusive at both ends; a marker
     without an argument (error class);
RA-2 SQL functions: exists(items, x -> x.unit_fee IS NULL) and = NULL on V17-9005; size of a null array;
     LATERAL VIEW explode on a null and an empty array; CASE without ELSE; count(<boolean>);
RA-3 types: the SQL report's schema against S1, nullability of both reports, billed without the cast,
     1000.0 in SQL, decimal(19,2) / 1000.0 in SQL and with a Python float;
RA-4 comparison: exceptAll with duplicates, by position, with nulls, with decimal(19,2) against decimal(28,2);
     subtract on duplicates; an == join and an eqNullSafe join on a null;
RA-6 plans: the DataFrame and SQL reports' formatted plans written to labs/ch18/scratch/ra/, whether a CTE
     node survives optimisation, sameSemantics, and A4's (missing.count()) formatted plan;
RA-7 errors at spark.sql(): a missing comma between CTEs, a comma before FROM (in REPORT_SQL and in a
     two-column query), an unknown column (exception class, error class, and whether any job ran).
RA-5 is the experiment runs (notebook cells). Every line is an observation for the evidence record; the exit
code is 0 unless the tool itself cannot run. Run from the workspace root:
    python tools/ch18_ra_checks.py
"""
import io
import os
import re
import sys
from contextlib import redirect_stdout
from datetime import date

OUT = os.path.join("labs", "ch18", "scratch", "ra")
PATH = os.path.join("data", "healix", "ch17", "visit-documents.jsonl")
FIRST, LAST = date(2026, 5, 4), date(2026, 5, 10)


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def plan_text(df, mode="formatted"):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def main():
    for where in (os.path.abspath(os.path.join("labs", "ch17")), os.path.abspath(os.path.join("labs", "ch18"))):
        sys.path.insert(1, where)
    from documents import read_documents
    from parity import REPORT_SQL, compare, report_df, report_sql, schema_diff
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.makedirs(OUT, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch18-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true").getOrCreate())
    sc = spark.sparkContext

    def jobs():
        return len(sc.statusTracker().getJobIdsForGroup(None))

    try:
        raw = read_documents(spark, PATH)
        raw.cache()
        spark.range(3).createOrReplaceTempView("ra_view")
        spark.range(5).createOrReplaceTempView("ra_view")
        print("RA-1 createOrReplaceTempView twice: no error; rows now=%d" % spark.sql("SELECT * FROM ra_view").count())
        try:
            spark.newSession().sql("SELECT * FROM ra_view").count()
            print("RA-1 view from a new session: visible")
        except Exception as exc:
            print("RA-1 view from a new session raised %s; error classes: %s" % (exc.__class__.__name__, classes(exc)))
        t = spark.sql("SELECT :d AS d", args={"d": FIRST})
        print("RA-1 :d bound from datetime.date: %s value=%r" % (t.schema.simpleString(), t.first()["d"]))
        n = spark.sql("SELECT count(*) AS n FROM (SELECT explode(sequence(DATE'2026-05-03', DATE'2026-05-11')) AS d) "
                      "WHERE d BETWEEN :first AND :last", args={"first": FIRST, "last": LAST}).first()["n"]
        print("RA-1 BETWEEN :first AND :last over 2026-05-03..2026-05-11: %d dates (inclusive gives 7)" % n)
        before = jobs()
        try:
            spark.sql("SELECT :missing AS m", args={"d": FIRST})
            print("RA-1 marker without an argument: no error")
        except Exception as exc:
            print("RA-1 marker without an argument raised %s; error classes: %s; new jobs=%d"
                  % (exc.__class__.__name__, classes(exc), jobs() - before))

        raw.createOrReplaceTempView("documents")
        r2 = spark.sql("SELECT visit_id, exists(items, x -> x.unit_fee IS NULL) AS is_null, "
                       "exists(items, x -> x.unit_fee = NULL) AS eq_null, size(items) AS size FROM documents "
                       "WHERE visit_id IN ('V17-9001', 'V17-9003', 'V17-9005') ORDER BY visit_id").collect()
        for r in r2:
            print("RA-2 %s exists(IS NULL)=%r exists(= NULL)=%r size=%r" % (r["visit_id"], r["is_null"], r["eq_null"],
                                                                         r["size"]))
        ex = spark.sql("SELECT count(*) AS n FROM documents LATERAL VIEW explode(items) t AS item "
                       "WHERE visit_id IN ('V17-9001', 'V17-9002', 'V17-9003', 'V17-0020')").first()["n"]
        print("RA-2 LATERAL VIEW explode rows for two null and two empty lists: %d" % ex)
        cw = spark.sql("SELECT CASE WHEN 1 = 2 THEN 'a' WHEN CAST(NULL AS BOOLEAN) THEN 'b' END AS c").first()["c"]
        print("RA-2 CASE without ELSE (false, then null WHEN): %r" % cw)
        cb = spark.sql("SELECT count(status = 'cancelled') AS b, count(CASE WHEN status = 'cancelled' THEN 1 END) AS c, "
                       "count_if(status = 'cancelled') AS i, count(*) AS n FROM documents").first()
        print("RA-2 count(<boolean>)=%d count(CASE ...)=%d count_if=%d count(*)=%d" % (cb["b"], cb["c"], cb["i"], cb["n"]))

        df_rep = report_df(raw, FIRST, LAST)
        sql_rep = report_sql(spark, raw, FIRST, LAST)
        print("RA-3 sql_rep schema: %s" % sql_rep.schema.simpleString())
        print("RA-3 schema_diff(df_rep, sql_rep) = %r" % schema_diff(df_rep, sql_rep))
        print("RA-3 nullable df_rep: %s" % [(f.name, f.nullable) for f in df_rep.schema.fields])
        print("RA-3 nullable sql_rep: %s" % [(f.name, f.nullable) for f in sql_rep.schema.fields])
        nocast = spark.sql(REPORT_SQL.replace("sum(CAST(item.qty * item.unit_fee AS DECIMAL(9,2))) AS billed",
                                              "sum(item.qty * item.unit_fee) AS billed"),
                           args={"first": FIRST, "last": LAST})
        print("RA-3 SQL billed without the cast: %s" % nocast.schema["billed"].dataType.simpleString())
        lit = spark.sql("SELECT 1000.0 AS k, CAST(1 AS DECIMAL(19,2)) / 1000.0 AS q")
        print("RA-3 SQL 1000.0: %s; decimal(19,2) / 1000.0: %s" % (lit.schema["k"].dataType.simpleString(),
                                                                  lit.schema["q"].dataType.simpleString()))
        py = df_rep.select((F.col("billed") / 1000.0).alias("q"), F.lit(1000.0).alias("k"))
        print("RA-3 Python 1000.0: %s; col(billed) / 1000.0: %s" % (py.schema["k"].dataType.simpleString(),
                                                                   py.schema["q"].dataType.simpleString()))

        a = spark.createDataFrame([(1, "x"), (1, "x"), (1, "x"), (None, "y")], "k int, v string")
        b = spark.createDataFrame([(1, "x"), (None, "y")], "k int, v string")
        print("RA-4 exceptAll keeps duplicates: a(3 copies).exceptAll(b(1 copy))=%d; subtract=%d"
              % (a.exceptAll(b).count(), a.subtract(b).count()))
        print("RA-4 nulls equal in set operations: (null, y) left after exceptAll=%d"
              % a.exceptAll(b).filter(F.col("k").isNull()).count())
        sw = spark.createDataFrame([("p", "q")], "x string, y string")
        sw2 = spark.createDataFrame([("p", "q")], "y string, x string")
        print("RA-4 exceptAll by position (names swapped, same values)=%d" % sw.exceptAll(sw2).count())
        d19 = df_rep.select("billed")
        d28 = nocast.select("billed")
        print("RA-4 decimal(19,2) against decimal(28,2): exceptAll both ways=%d,%d; result type %s"
              % (d19.exceptAll(d28).count(), d28.exceptAll(d19).count(),
                 d19.exceptAll(d28).schema["billed"].dataType.simpleString()))
        n1 = spark.createDataFrame([(None,)], "k int")
        print("RA-4 == join on a null=%d; eqNullSafe join=%d" % (n1.alias("l").join(n1.alias("r"), F.col("l.k") == F.col("r.k")).count(),
                                                               n1.alias("l").join(n1.alias("r"), F.col("l.k").eqNullSafe(F.col("r.k"))).count()))

        missing, _ = compare(df_rep, sql_rep)
        for name, df in (("ch18-df_rep", df_rep), ("ch18-sql_rep", sql_rep), ("ch18-A4-missing", missing)):
            path = os.path.join(OUT, "%s-formatted-plan.txt" % name)
            text = plan_text(df)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(text)
            ops = []
            for label, pat in (("Generate", r"\bGenerate\b"), ("explode(items)", r"explode\(items#\d+\)"),
                               ("HashAggregate", r"\bHashAggregate\b"), ("BroadcastHashJoin", r"\bBroadcastHashJoin\b"),
                               ("SortMergeJoin", r"\bSortMergeJoin\b"), ("LeftSemi", r"\bLeftSemi\b"),
                               ("LeftOuter", r"\bLeftOuter\b"), ("Union", r"\bUnion\b"),
                               ("replicaterows", r"replicaterows")):
                k = len(re.findall(pat, text))
                if k:
                    ops.append("%s x%d" % (label, k))
            print("RA-6 %s plan names: %s (recorded; written to %s)" % (name, ", ".join(ops) or "-", path))
        opt = plan_text(sql_rep, "extended")
        opt_part = opt.split("== Optimized Logical Plan ==")[-1].split("== Physical Plan ==")[0]
        print("RA-6 CTE node in the optimized SQL plan: %s" % bool(re.search(r"CTERelation|WithCTE", opt_part)))
        print("RA-6 df_rep.sameSemantics(sql_rep)=%s" % df_rep.sameSemantics(sql_rep))

        bad = {
            "missing comma between CTEs": REPORT_SQL.replace("),\nkept AS (", ")\nkept AS (", 1),
            "comma before FROM, in REPORT_SQL": REPORT_SQL.replace("AS quarantined\nFROM v_day v", "AS quarantined,\nFROM v_day v", 1),
            "comma before FROM, short query (SELECT a, b, FROM documents)":
                "SELECT facility_code, visit_date, FROM documents",
            "unknown column": REPORT_SQL.replace("SELECT facility_code, visit_date, count(*) AS quarantined",
                                                 "SELECT facility_code, visit_date, patient_id, count(*) AS quarantined",
                                                 1),
        }
        for name, text in bad.items():
            if text == REPORT_SQL:
                print("RA-7 %s: REFUSED (edit did not apply)" % name)
                continue
            before = jobs()
            try:
                spark.sql(text, args={"first": FIRST, "last": LAST})
                print("RA-7 %s: no error at spark.sql()" % name)
            except Exception as exc:
                print("RA-7 %s raised %s at spark.sql(); error classes: %s; new jobs=%d"
                      % (name, exc.__class__.__name__, classes(exc), jobs() - before))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
