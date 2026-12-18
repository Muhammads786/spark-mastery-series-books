"""Chapter 16 runtime assumptions RA-1, RA-2, RA-4, RA-6, RA-7, recorded (not asserted) on PySpark 4.1.1.

RA-1 parsing: an empty CSV field reads as null; try_to_timestamp with the XXX pattern on a Z time and
     on +11:00 / +10:00 times (unix_seconds against the intended instant), and null -- no error, ANSI on --
     for the three bad strings of the quarantine rows;
RA-2 zones: from_utc_timestamp with a column zone (Sydney either side of 2026-04-04 16:00 UTC, Brisbane),
     to_date of the shifted value; the string "timezone" as a second argument (exception class); the type
     convert_timezone returns with a column zone; a collected timestamp as a naive datetime in the Python
     process's local zone (the TZ of this process is printed) beside unix_seconds;
RA-4 types: the sessions and per-day schemas from the reference module (S1, S2);
RA-6 the zone ID "+11:00" accepted by from_utc_timestamp;
RA-7 the JVM's time-zone data: Sydney's offset at 15:59:59 and 16:00:00 UTC on 2026-04-04, Brisbane's, the
     Java version and the tzdb version the JVM reports.
RA-3 and RA-5 are the scratch script labs/ch16/null_scratch.py and the experiment runs (notebook cells).
Also writes A7's formatted plan (per_day) to labs/ch16/scratch/ra/ch16-A7-formatted-plan.txt and names the
operators it holds. Every line is an observation for the evidence record; the exit code is 0 unless the
tool itself cannot run. Run from the workspace root:
    python tools/ch16_ra_checks.py
"""
import io
import os
import re
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone

OUT = os.path.join("labs", "ch16", "scratch", "ra")


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def plan_text(df):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def epoch(*args):
    return int(datetime(*args, tzinfo=timezone.utc).timestamp())


def main():
    sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch16")))
    from sessions import (PATTERN, daily, local_times, parse_times, read_facilities, read_sessions,
                          split_quarantine)
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.makedirs(OUT, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch16-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true").getOrCreate())
    try:
        raw = read_sessions(spark, os.path.join("data", "healix", "ch16", "sessions.csv"))
        print("RA-1 empty fields read as null: facility_code=%d ended_at=%d started_at=%d"
              % (raw.filter(F.col("facility_code").isNull()).count(), raw.filter(F.col("ended_at").isNull()).count(),
                 raw.filter(F.col("started_at").isNull()).count()))
        cases = [("2026-04-04T14:30:00Z", epoch(2026, 4, 4, 14, 30)),
                 ("2026-04-05T01:30:00+11:00", epoch(2026, 4, 4, 14, 30)),
                 ("2026-04-05T02:00:00+10:00", epoch(2026, 4, 4, 16, 0)),
                 ("2026-04-05T02:30:00", None), ("2026-04-03 09:15", None), ("03/04/2026 10:00", None)]
        df = spark.createDataFrame([(s,) for s, _ in cases], "s string")
        got = {r["s"]: r["v"] for r in
               df.select("s", F.unix_seconds(F.try_to_timestamp(F.col("s"), F.lit(PATTERN))).alias("v")).collect()}
        for s, want in cases:
            print("RA-1 try_to_timestamp(%r) unix_seconds=%s expected %s equal=%s" % (s, got[s], want, got[s] == want))

        zones = spark.createDataFrame(
            [("syd-before", "2026-04-04T15:59:59Z", "Australia/Sydney"),
             ("syd-after", "2026-04-04T16:00:00Z", "Australia/Sydney"),
             ("bne", "2026-04-04T16:00:00Z", "Australia/Brisbane"),
             ("fixed", "2026-04-04T16:00:00Z", "+11:00")], "k string, s string, timezone string")
        zones = zones.withColumn("utc", F.try_to_timestamp(F.col("s"), F.lit(PATTERN)))
        shifted = (zones.withColumn("local", F.from_utc_timestamp(F.col("utc"), F.col("timezone")))
                   .withColumn("offset_min", F.expr("(unix_seconds(local) - unix_seconds(utc)) div 60"))
                   .withColumn("local_date", F.to_date("local"))
                   .withColumn("local_s", F.date_format("local", "yyyy-MM-dd HH:mm:ss")))
        for r in shifted.orderBy("k").collect():
            label = "RA-6" if r["k"] == "fixed" else "RA-2/RA-7"
            print("%s %s %s zone=%s offset_min=%d local=%s local_date=%s"
                  % (label, r["k"], r["s"], r["timezone"], r["offset_min"], r["local_s"], r["local_date"]))
        try:
            n = zones.select(F.from_utc_timestamp("utc", "timezone")).collect()
            print("RA-2 from_utc_timestamp(\"utc\", \"timezone\") (string): no exception; rows=%d" % len(n))
        except Exception as exc:
            print("RA-2 from_utc_timestamp(\"utc\", \"timezone\") (string): %s classes=%s"
                  % (exc.__class__.__name__, classes(exc)))
        conv = zones.select(F.convert_timezone(F.lit("UTC"), F.col("timezone"), F.col("utc")).alias("c"))
        print("RA-2 convert_timezone with a column zone: %s" % conv.schema.simpleString())
        one = (shifted.filter(F.col("k") == "syd-after")
               .select("utc", F.unix_seconds("utc").alias("utc_s")).first())
        print("RA-2 process TZ=%s tzname=%s; collected utc (2026-04-04T16:00:00Z)=%r (tzinfo=%s); utc_s=%d"
              % (os.environ.get("TZ", "-"), time.tzname, one["utc"], one["utc"].tzinfo, one["utc_s"]))

        facilities = read_facilities(spark, os.path.join("data", "healix", "ch16", "facilities.csv"))
        kept, _ = split_quarantine(parse_times(raw), facilities)
        sessions = local_times(kept)
        per_day = daily(sessions)
        print("RA-4 sessions schema: %s" % sessions.schema.simpleString())
        print("RA-4 per_day schema: %s" % per_day.schema.simpleString())

        jvm = spark.sparkContext._jvm
        print("RA-7 java.version=%s java.vendor=%s" % (jvm.java.lang.System.getProperty("java.version"),
                                                       jvm.java.lang.System.getProperty("java.vendor")))
        try:
            print("RA-7 tzdb versions: %s" % jvm.java.time.zone.ZoneRulesProvider.getVersions("Australia/Sydney").keySet())
        except Exception as exc:
            print("RA-7 tzdb versions: %s" % exc.__class__.__name__)

        plan = plan_text(per_day)
        path = os.path.join(OUT, "ch16-A7-formatted-plan.txt")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(plan)
        ops = []
        if re.search(r"from_utc_timestamp\(started_utc#\d+, coalesce\(timezone#\d+, Australia/Sydney\)\)", plan):
            ops.append("from_utc_timestamp(started_utc, coalesce(timezone, Australia/Sydney))")
        for op in ("Project", "HashAggregate", "BroadcastHashJoin", "SortMergeJoin", "LeftOuter", "Exchange"):
            if re.search(r"\b%s\b" % op, plan):
                ops.append(op)
        print("RA-A7 plan names: %s (recorded; written to %s)" % (", ".join(ops) or "-", path))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
