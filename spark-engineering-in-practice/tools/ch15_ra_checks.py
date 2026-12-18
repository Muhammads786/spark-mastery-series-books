"""Chapter 15 runtime assumptions RA-1...RA-6, recorded (not asserted) on PySpark 4.1.1.

RA-1 reading the history: the Z time parses to that UTC instant (unix_seconds), an empty
     time reads as null, a malformed line and a mismatched header under FAILFAST +
     enforceSchema=false -- read by count() and by collect(), the exception classes;
RA-2 null ordering: desc() and asc() on a column with a null;
RA-3 row_number / rank / dense_rank types, and their values on a tie;
RA-4 the week-to-date types (S2's decimal(19,2), decimal(29,2), bigint);
RA-5 frames: orderBy and no frame (peers included?), no orderBy and no frame (whole
     partition), on a tiny example; and a collected timestamp as a naive datetime in the
     Python process's local zone (the TZ of this process is printed) versus unix_seconds;
RA-6 plan shapes: the formatted plans of A6 (current with changed_s) and A10 (wtd), and
     the operators they name (Exchange hashpartitioning, Sort, Window).
Writes its small fault files and the plan texts under labs/ch15/scratch/ra/. Every line
is an observation for the evidence record; the exit code is 0 unless the tool itself
cannot run. Run from the workspace root:
    python tools/ch15_ra_checks.py
"""
import io
import os
import re
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone

OUT = os.path.join("labs", "ch15", "scratch", "ra")
HEADER = "appointment_id,status,status_changed_at_utc,source_sequence,source_system\n"


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def plan_text(df):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def main():
    for rel in ("labs/ch15", "labs/ch12", "labs/ch11"):
        sys.path.insert(1, os.path.abspath(rel))
    from healix_reader import read_visits, split_visits
    from derive import derive_columns
    from windows import dedupe, latest_status, read_status_history, split_missing_time, week_to_date
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    os.makedirs(OUT, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch15-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        hist_path = os.path.join("data", "healix", "ch15", "appointment-status-history.csv")
        history = read_status_history(spark, hist_path)
        r = (history.filter(F.col("appointment_id") == "A15-0002")
             .withColumn("changed_s", F.unix_seconds("status_changed_at_utc"))
             .orderBy(F.col("source_sequence").desc()).first())
        want = int(datetime(2026, 4, 6, 6, 1, tzinfo=timezone.utc).timestamp())
        print("RA-1 A15-0002 last change: changed_s=%d expected (2026-04-06T06:01:00Z) %d equal=%s"
              % (r["changed_s"], want, r["changed_s"] == want))
        print("RA-1 null status_changed_at_utc rows: %d (the six no-time rows)"
              % history.filter(F.col("status_changed_at_utc").isNull()).count())
        with open(hist_path, encoding="utf-8") as fh:
            body = fh.read().split("\n")[1:4]
        faults = {
            "ch15-malformed-time.csv": HEADER + body[0] + "\n" + "A15-9999,booked,6 April 2026,9999,scheduling\n",
            "ch15-swapped-header.csv": ("status,appointment_id,status_changed_at_utc,source_sequence,source_system\n"
                                        + body[0] + "\n"),
        }
        for name, text in faults.items():
            path = os.path.join(OUT, name)
            with open(path, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
            for action, fn in (("count()", lambda df: df.count()), ("collect()", lambda df: len(df.collect()))):
                try:
                    n = fn(read_status_history(spark, path))
                    print("RA-1 %s %s: no exception; rows=%d" % (name, action, n))
                except Exception as exc:
                    print("RA-1 %s %s: %s classes=%s" % (name, action, exc.__class__.__name__, classes(exc)))

        tiny = spark.createDataFrame([("a", 1), ("a", None), ("a", 3)], "k string, v int")
        print("RA-2 desc(): %s" % [x["v"] for x in tiny.orderBy(F.col("v").desc()).collect()])
        print("RA-2 asc():  %s" % [x["v"] for x in tiny.orderBy(F.col("v").asc()).collect()])

        ties = spark.createDataFrame([("p", 10), ("p", 10), ("p", 5)], "k string, v int")
        w = Window.partitionBy("k").orderBy(F.col("v").desc())
        ranked = (ties.withColumn("row_number", F.row_number().over(w)).withColumn("rank", F.rank().over(w))
                  .withColumn("dense_rank", F.dense_rank().over(w)))
        print("RA-3 types: %s" % ranked.select("row_number", "rank", "dense_rank").schema.simpleString())
        print("RA-3 values on (10, 10, 5): %s" % sorted((x["v"], x["row_number"], x["rank"], x["dense_rank"])
                                                        for x in ranked.collect()))

        parsed = read_visits(spark, os.path.join("data", "healix", "ch11", "visit-charges.csv"))
        clean, _ = split_visits(parsed)
        wtd = week_to_date(derive_columns(clean))
        print("RA-4 week_to_date schema: %s" % wtd.schema.simpleString())

        peers = spark.createDataFrame([("p", 1, 1), ("p", 2, 10), ("p", 2, 100), ("p", 3, 1000)],
                                      "k string, o int, v int")
        default = Window.partitionBy("k").orderBy("o")
        rows = Window.partitionBy("k").orderBy("o").rowsBetween(Window.unboundedPreceding, Window.currentRow)
        whole = Window.partitionBy("k")
        out = (peers.withColumn("default_frame", F.sum("v").over(default))
               .withColumn("rows_frame", F.sum("v").over(rows))
               .withColumn("no_order", F.sum("v").over(whole)))
        print("RA-5 (o, v, default frame, rowsBetween, no orderBy no frame): %s"
              % sorted((x["o"], x["v"], x["default_frame"], x["rows_frame"], x["no_order"]) for x in out.collect()))
        frame = re.findall(r"specifiedwindowframe\([^)]*\)", plan_text(peers.withColumn("s", F.sum("v").over(default))))
        print("RA-5 default frame in the plan: %s" % (sorted(set(frame)) or "-"))
        ts = (history.filter((F.col("appointment_id") == "A15-0002") & (F.col("source_sequence") == 3335))
              .withColumn("changed_s", F.unix_seconds("status_changed_at_utc")).first())
        print("RA-5 process TZ=%s tzname=%s; collected A15-0002 status_changed_at_utc=%r (tzinfo=%s); "
              "changed_s=%d" % (os.environ.get("TZ", "-"), time.tzname, ts["status_changed_at_utc"],
                                ts["status_changed_at_utc"].tzinfo, ts["changed_s"]))

        current, _ = latest_status(dedupe(split_missing_time(history)[0]))
        for label, df in (("A6", current.withColumn("changed_s", F.unix_seconds("status_changed_at_utc"))),
                          ("A10", wtd)):
            plan = plan_text(df)
            with open(os.path.join(OUT, "ch15-%s-formatted-plan.txt" % label), "w", encoding="utf-8") as fh:
                fh.write(plan)
            ops = ["Exchange hashpartitioning(%s)" % k
                   for k in dict.fromkeys(re.findall(r"hashpartitioning\((\w+?)#", plan))]
            for op in ("Sort", "Window", "BroadcastHashJoin", "SortMergeJoin", "HashAggregate"):
                if re.search(r"\b%s\b" % op, plan):
                    ops.append(op)
            print("RA-6 %s plan names: %s (recorded; written to %s)"
                  % (label, ", ".join(ops) or "-", os.path.join(OUT, "ch15-%s-formatted-plan.txt" % label)))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
