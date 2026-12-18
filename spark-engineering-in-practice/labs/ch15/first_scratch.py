"""Healix Chapter 15, Section 15.6 3f: first() after orderBy, compared with the window (scratch script).

Recorded, never checked. history.orderBy(time desc, sequence desc).groupBy("appointment_id")
.agg(F.first("status")) is not guaranteed to respect that order once the aggregation
shuffles. This script counts the appointments where its status differs from the
current status that latest_status() (labs/ch15/windows.py) gives, on the history as
read and on a repartition(7) copy. Any number, including 0, is a correct observation.
Writes no files. Run from the workspace root:
    python labs/ch15/first_scratch.py
Exit 0 (the counts are observations, not predictions), 1 only when the script itself fails.
"""
import os
import sys


def main():
    for rel in ("labs/ch15",):
        sys.path.insert(1, os.path.abspath(rel))
    from windows import dedupe, latest_status, read_status_history, split_missing_time
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch15-first-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        spark.sparkContext.setJobGroup("ch15-3f-first", "ch15-3f-first: first() after orderBy (recorded only)")
        history = read_status_history(spark, os.path.join("data", "healix", "ch15",
                                                          "appointment-status-history.csv"))
        history.cache()
        current, _ = latest_status(dedupe(split_missing_time(history)[0]))
        window_status = {r["appointment_id"]: r["status"] for r in current.collect()}
        print("window current rows: %d" % len(window_status))
        for label, src in (("as read", history), ("repartition(7)", history.repartition(7))):
            firsts = (src.orderBy(F.col("status_changed_at_utc").desc(), F.col("source_sequence").desc())
                      .groupBy("appointment_id").agg(F.first("status").alias("status")).collect())
            got = {r["appointment_id"]: r["status"] for r in firsts}
            differ = sorted(a for a, s in window_status.items() if got.get(a) != s)
            print("3F %s: first() rows=%d differ from the window for %d of %d current appointments%s"
                  % (label, len(got), len(differ), len(window_status),
                     (" (first: %s)" % ", ".join(differ[:5])) if differ else ""))
        print("3F RECORDED (never checked): nothing guarantees first() respects the orderBy after a shuffle")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
