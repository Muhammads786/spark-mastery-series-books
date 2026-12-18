"""Chapter 17 runtime assumptions RA-1, RA-2, RA-3, RA-6, RA-7 and RA-8, recorded (not asserted) on PySpark 4.1.1.

RA-1 reading: the declared FAILFAST read of all 1 508 lines; absent and explicit-null fields both null (top
     level and inside items); unknown fields not in the schema; 85.50 as decimal(7,2); visit_date as date;
     key order irrelevant (the same document with reversed keys); the 0-byte file gives 0 rows;
RA-2 functions: size of a null array; exists with a Python lambda and == None; explode and explode_outer on
     an empty and a null array;
RA-3 types: the visits, lines and per-day schemas from the reference module (S1-S3) and the line_amount
     type without the cast;
RA-6 element access on an empty array: get, [0], try_element_at, element_at; a dot path through items;
RA-7 a dot path not in the schema: the exception class and whether it is raised before any action;
RA-8 sums over no rows on the 0-byte file; value-level read errors under FAILFAST at a cached count, from
     three one-line defect files written to labs/ch17/scratch/ra/ (non-numeric fee, fee too large for
     decimal(7,2), a date in another format): exception class, error classes and the Caused-by chain.
RA-4 and RA-5 are the scratch script labs/ch17/nested_scratch.py and the experiment runs (notebook cells).
Also writes A5's and A8's formatted plans to labs/ch17/scratch/ra/ and names the operators they hold
(Section 17.7). Every line is an observation for the evidence record; the exit code is 0 unless the tool
itself cannot run. Run from the workspace root:
    python tools/ch17_ra_checks.py
"""
import io
import os
import re
import sys
from contextlib import redirect_stdout

OUT = os.path.join("labs", "ch17", "scratch", "ra")
D = os.path.join("data", "healix", "ch17")
GOOD = ('{"visit_id":"V17-R%d","facility_code":"HX-BLK","visit_date":%s,"status":"completed",'
        '"patient":{"patient_id":"P17-0001","postcode":"2148"},'
        '"items":[{"line_no":1,"service_code":"ECG","qty":1,"unit_fee":%s}]}\n')
DEFECTS = (("non-numeric-fee", GOOD % (1, '"2026-05-04"', '"abc"')),
           ("fee-out-of-range", GOOD % (2, '"2026-05-04"', "123456.78")),
           ("date-other-format", GOOD % (3, '"04/05/2026"', "48.25")))


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def caused_by(exc):
    seen = []
    for m in re.findall(r"Caused by: ([\w.$]+(?:Exception|Error))", str(exc)):
        if m not in seen:
            seen.append(m)
    return " <- ".join(seen) or "-"


def plan_text(df):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def main():
    sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch17")))
    from documents import DOC_SCHEMA, daily, lines, read_documents, split_quarantine, visits
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.makedirs(OUT, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch17-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true").getOrCreate())
    try:
        raw = read_documents(spark, os.path.join(D, "visit-documents.jsonl"))
        print("RA-1 declared FAILFAST read: rows=%d" % raw.count())
        print("RA-1 null items=%d (V17-9001 explicit null, V17-9002 absent); null unit_fee elements=%d"
              % (raw.filter(F.col("items").isNull()).count(),
                 raw.select(F.explode("items").alias("i")).filter(F.col("i.unit_fee").isNull()).count()))
        print("RA-1 schema columns=%s (source/modifier present: %s)"
              % (raw.columns, "source" in raw.columns or "modifier" in raw.schema["items"].dataType.elementType.names))
        v1 = raw.filter(F.col("visit_id") == "V17-0001").select("visit_date", F.get("items", 3)["unit_fee"].alias("f")).first()
        print("RA-1 V17-0001 visit_date=%r unit_fee[3]=%r (%s)" % (v1["visit_date"], v1["f"],
              raw.schema["items"].dataType.elementType["unit_fee"].dataType.simpleString()))
        rev = os.path.join(OUT, "reversed-keys.jsonl")
        with open(rev, "w", encoding="utf-8", newline="\n") as fh:
            fh.write('{"items":[{"unit_fee":48.25,"qty":1,"service_code":"ECG","line_no":1}],'
                     '"patient":{"postcode":"2148","patient_id":"P17-0001"},"status":"completed",'
                     '"visit_date":"2026-05-04","facility_code":"HX-BLK","visit_id":"V17-R0"}\n')
        r0 = read_documents(spark, rev).first()
        print("RA-1 reversed key order: visit_id=%s patient_id=%s line_no=%s unit_fee=%s"
              % (r0["visit_id"], r0["patient"]["patient_id"], r0["items"][0]["line_no"], r0["items"][0]["unit_fee"]))
        empty = read_documents(spark, os.path.join(D, "visit-documents-empty.jsonl"))
        print("RA-1 0-byte file: rows=%d" % empty.count())

        t = spark.createDataFrame([(1, None), (2, [])], DOC_SCHEMA["items"].dataType.simpleString().join(
            ("k int, items ", "")))
        sz = {r["k"]: r["s"] for r in t.select("k", F.size("items").alias("s")).collect()}
        print("RA-2 size: null array=%r empty array=%r" % (sz[1], sz[2]))
        ex = raw.filter(F.col("visit_id").isin("V17-9005", "V17-0001")).select(
            "visit_id", F.exists("items", lambda x: x["unit_fee"] == None).alias("e")).collect()  # noqa: E711
        print("RA-2 exists(items, x.unit_fee == None): %s" % sorted((r["visit_id"], r["e"]) for r in ex))
        print("RA-2 explode rows (null, empty)=%d; explode_outer rows=%d"
              % (t.select(F.explode("items")).count(), t.select(F.explode_outer("items")).count()))

        kept, _ = split_quarantine(raw)
        v, ln = visits(kept), lines(kept)
        per_day = daily(v, ln)
        print("RA-3 visits schema: %s" % v.schema.simpleString())
        print("RA-3 lines schema: %s" % ln.schema.simpleString())
        print("RA-3 per_day schema: %s" % per_day.schema.simpleString())
        nocast = kept.select(F.explode("items").alias("i")).select((F.col("i.qty") * F.col("i.unit_fee")).alias("a"))
        print("RA-3 qty*unit_fee without the cast: %s; its sum: %s"
              % (nocast.schema["a"].dataType.simpleString(),
                 nocast.agg(F.sum("a").alias("s")).schema["s"].dataType.simpleString()))

        e20 = raw.filter(F.col("visit_id") == "V17-0020")
        print("RA-6 get(items, 0) on [] = %r; try_element_at(items, 1) = %r"
              % (e20.select(F.get("items", 0).alias("x")).first()["x"],
                 e20.select(F.try_element_at("items", F.lit(1)).alias("x")).first()["x"]))
        for name, col in (("items[0]", F.col("items")[0]), ("element_at(items, 1)", F.element_at("items", 1))):
            try:
                print("RA-6 %s on []: no error, %r" % (name, e20.select(col.alias("x")).first()["x"]))
            except Exception as exc:
                print("RA-6 %s on [] raised %s; error classes: %s" % (name, exc.__class__.__name__, classes(exc)))
        print("RA-6 items.service_code on V17-0001: %r" % raw.filter(F.col("visit_id") == "V17-0001")
              .select(F.col("items.service_code").alias("x")).first()["x"])

        jobs_before = len(spark.sparkContext.statusTracker().getJobIdsForGroup(None))
        try:
            kept.select(F.col("patient_id"))
            print("RA-7 col(\"patient_id\"): no error when defined")
        except Exception as exc:
            jobs_after = len(spark.sparkContext.statusTracker().getJobIdsForGroup(None))
            print("RA-7 col(\"patient_id\") raised %s when defined; error classes: %s; new jobs=%d"
                  % (exc.__class__.__name__, classes(exc), jobs_after - jobs_before))

        ek, _ = split_quarantine(empty)
        sums = lines(ek).agg(F.sum("line_amount").alias("b")).first()["b"], \
            visits(ek).agg(F.sum("item_count").alias("i")).first()["i"]
        print("RA-8 0-byte file: sum(line_amount)=%r sum(item_count)=%r" % sums)
        for name, text in DEFECTS:
            path = os.path.join(OUT, "defect-%s.jsonl" % name)
            with open(path, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
            df = read_documents(spark, path)
            print("RA-8 %s uncached count=%d" % (name, df.count()))
            df.cache()
            try:
                print("RA-8 %s cached count=%d: no error" % (name, df.count()))
            except Exception as exc:
                print("RA-8 %s cached count raised %s; error classes: %s; caused by: %s"
                      % (name, exc.__class__.__name__, classes(exc), caused_by(exc)))
            df.unpersist()

        a5 = ln.agg(F.count("*").alias("n"), F.sum("line_amount").alias("billed"))
        ops5 = (("Generate", r"\bGenerate\b"), ("explode(items)", r"explode\(items#\d+\)"),
                ("HashAggregate", r"\bHashAggregate\b"), ("Exchange", r"\bExchange\b"))
        ops8 = tuple((n, r"\b%s\b" % n) for n in ("HashAggregate", "SortMergeJoin", "BroadcastHashJoin", "LeftOuter",
                                                  "Exchange"))
        for label, df, pats in (("A5", a5, ops5), ("A8", per_day, ops8)):
            plan = plan_text(df)
            path = os.path.join(OUT, "ch17-%s-formatted-plan.txt" % label)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(plan)
            names = ["%s x%d" % (n, len(re.findall(p, plan))) for n, p in pats if re.search(p, plan)]
            print("RA-%s plan names: %s (recorded; written to %s)" % (label, ", ".join(names) or "-", path))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
