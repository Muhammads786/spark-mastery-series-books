"""Chapter 20 runtime assumptions RA-1, RA-2, RA-4, RA-7 and RA-9 (recorded, not asserted).

RA-3 is 3b (two normal runs and their listings), RA-5 is 3c, RA-6 is 3e and ex01 n3, RA-8 is Section 20.6
and the exercise runs. Run after a normal run of labs/ch20/healix_apply.py (RA-9 reads
output/ch20/normal/state/as-of-2026-03-08). Small inputs are written under output/ch20/scratch/ra/.
Every line is an observation; exit 0 unless the script itself cannot run.
"""
import os
import re
import shutil
import sys
import zlib

sys.path.insert(1, os.path.abspath("labs/ch20"))
from apply import HEADER, OUTCOMES, READER_OPTIONS, STATE_SCHEMA, checksum, classify, read_extract  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

RA = os.path.join("output", "ch20", "scratch", "ra")
GOOD = "A20-0001,P20-0008,HX-BLK,2026-03-02T09:15:00Z,booked,100001,2026-03-05T14:00:00Z"


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def sqlstates(exc):
    return ", ".join(dict.fromkeys(re.findall(r"SQLSTATE: ([0-9A-Z]{5})", str(exc)))) or "-"


def put(name, text):
    p = os.path.join(RA, name)
    with open(p, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    return p


def main():
    shutil.rmtree(RA, ignore_errors=True)
    os.makedirs(RA)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch20-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        # RA-1 reading ------------------------------------------------------------------
        cases = {
            "bad timestamp": put("ra1-ts.csv", HEADER + "\n" + GOOD.replace("2026-03-02T09:15:00Z", "02/03/2026 09:15")
                                 + "\n"),
            "short row": put("ra1-short.csv", HEADER + "\n" + GOOD.rsplit(",", 1)[0] + "\n"),
            "wrong header": put("ra1-header.csv", HEADER.replace("status", "state") + "\n" + GOOD + "\n"),
        }
        for what, p in cases.items():
            df = read_extract(spark, p)
            try:
                n = df.count()
                print("RA-1 %s: count()=%d" % (what, n))
            except Exception as exc:
                print("RA-1 %s: count() raised %s; classes %s" % (what, exc.__class__.__name__, classes(exc)))
            try:
                df.collect()
                print("RA-1 %s: collect() succeeded" % what)
            except Exception as exc:
                print("RA-1 %s: collect() raised %s; classes %s; sqlstates %s"
                      % (what, exc.__class__.__name__, classes(exc), sqlstates(exc)))
        h = put("ra1-header-only.csv", HEADER + "\n")
        print("RA-1 header-only file rows=%d" % read_extract(spark, h).count())
        print("RA-1 reader options: %s" % ", ".join("%s=%s" % kv for kv in sorted(READER_OPTIONS.items())))

        # RA-2 classification ---------------------------------------------------------------
        r = spark.sql("SELECT (1 <=> 1) AS eq, (CAST(NULL AS INT) <=> CAST(NULL AS INT)) AS nn, "
                      "(1 <=> CAST(NULL AS INT)) AS one_null").collect()[0]
        print("RA-2 eqNullSafe: equal=%s two nulls=%s one null=%s" % (r["eq"], r["nn"], r["one_null"]))
        base = read_extract(spark, os.path.join("data", "healix", "ch20", "baseline.csv"))
        delta = read_extract(spark, os.path.join("data", "healix", "ch20", "delta-2026-03-06.csv"))
        cl = classify(base, delta)
        n_cl, n_d = cl.count(), delta.count()
        per_row = cl.filter(F.col("outcome").isNull() | ~F.col("outcome").isin(*OUTCOMES)).count()
        print("RA-2 classified rows=%d extract rows=%d; rows without exactly one known outcome=%d"
              % (n_cl, n_d, per_row))

        # RA-4 partition overwrite: the session default --------------------------------------
        print("RA-4 spark.sql.sources.partitionOverwriteMode (session default) = %s"
              % spark.conf.get("spark.sql.sources.partitionOverwriteMode"))

        # RA-7 checksum ---------------------------------------------------------------------
        texts = [GOOD, "Zoë|café", ""]
        df = spark.createDataFrame([(t,) for t in texts], "s STRING")
        got = [(x["s"], x["c"]) for x in df.select("s", F.crc32("s").alias("c")).collect()]
        print("RA-7 crc32 type: %s" % df.select(F.crc32("s")).schema.fields[0].dataType.simpleString())
        for s, c in got:
            print("RA-7 crc32(%r)=%d zlib.crc32(utf-8)=%d equal=%s" % (s, c, zlib.crc32(s.encode("utf-8")),
                                                                     c == zlib.crc32(s.encode("utf-8"))))
        print("RA-7 checksum(baseline)=%d; checksum of an empty frame=%d"
              % (checksum(base).collect()[0][0], checksum(base.limit(0)).collect()[0][0]))

        # RA-9 timestamps in Parquet --------------------------------------------------------
        final_path = os.path.join("output", "ch20", "normal", "state", "as-of-2026-03-08")
        final = spark.read.parquet(final_path)
        print("RA-9 read-back schema: %s" % final.schema.simpleString())
        for zone in ("UTC", "Australia/Sydney", "America/New_York"):
            spark.conf.set("spark.sql.session.timeZone", zone)
            again = spark.read.parquet(final_path)
            fresh = read_extract(spark, os.path.join("data", "healix", "ch20", "baseline.csv"))
            print("RA-9 session zone %s: state vs itself %d, %d; baseline vs as-of-2026-03-08 A20-0001 equal=%s"
                  % (zone, final.exceptAll(again).count(), again.exceptAll(final).count(),
                     fresh.filter("appointment_id = 'A20-0001'").exceptAll(
                         again.filter("appointment_id = 'A20-0001'")).count() == 0))
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        print("RA-9 STATE_SCHEMA: %s" % STATE_SCHEMA)
    finally:
        spark.stop()
    print("RA CHECKS RECORDED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
