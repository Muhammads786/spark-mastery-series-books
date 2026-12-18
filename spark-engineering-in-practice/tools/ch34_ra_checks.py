"""Chapter 34 runtime assumptions RA-1, RA-2, RA-3, RA-5 and RA-9 (chapter, after Section 34.13): each prints RA-n OK or
RA-n DIFFERS with what was seen; exit 1 if any differs (report-before-change: nothing is changed). Own Spark session.
    python tools/ch34_ra_checks.py
"""
import importlib.util
import os
import sys
import tempfile

os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

bad = []


def report(name, got, want):
    ok = got == want
    print("%s %s" % (name, "OK" if ok else "DIFFERS: got %r expected %r" % (got, want)))
    if not ok:
        bad.append(name)


def main():
    # RA-9: importing the job starts no Spark session
    sys.path.insert(0, os.path.join("labs", "ch34"))
    spec = importlib.util.spec_from_file_location("capstone_ra", os.path.join("labs", "ch34", "capstone.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    report("RA-9 import starts no session", SparkSession.getActiveSession() is None, True)
    spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    # RA-1: the zone from a column, row by row, on both sides of each 2026 change
    rows = [("HX-CBD", "2026-04-04T15:59:59Z"), ("HX-CBD", "2026-04-04T16:00:00Z"), ("HX-BNE", "2026-04-04T16:00:00Z"),
            ("HX-CBD", "2026-10-03T15:59:59Z"), ("HX-CBD", "2026-10-03T16:00:00Z"), ("HX-BNE", "2026-10-03T16:00:00Z")]
    df = spark.createDataFrame(rows, "fac string, s string")
    df = df.withColumn("tz", F.when(F.col("fac") == "HX-BNE", "Australia/Brisbane").otherwise("Australia/Sydney"))
    df = df.withColumn("t", F.to_timestamp("s", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    got = [r[0] for r in df.select(F.date_format(F.from_utc_timestamp("t", F.col("tz")), "yyyy-MM-dd HH:mm:ss")).collect()]
    report("RA-1 zone per row, both 2026 changes", got, ["2026-04-05 02:59:59", "2026-04-05 02:00:00", "2026-04-05 02:00:00",
                                                         "2026-10-04 01:59:59", "2026-10-04 03:00:00", "2026-10-04 02:00:00"])
    # RA-2: the decimal rate, half up, through Parquet; 18.75 both ways (3g)
    d = spark.createDataFrame([(6, 32), (0, 0), (7, 36)], "dna long, den long")
    d = d.withColumn("rate", F.when(F.col("den") > 0, F.round(F.col("dna").cast("decimal(10,0)") * 100 / F.col("den"), 1).cast("decimal(4,1)")))
    one = spark.createDataFrame([(75, 4)], "a long, b long")
    both = one.select(F.round(F.col("a").cast("decimal(10,0)") / F.col("b"), 1).alias("decimal_route"),
                      F.round(F.col("a") / F.col("b"), 1).alias("double_route")).collect()[0]
    print("RECORDED 18.75 rounded to one place: decimal route %s, double route %s (types %s)" % (
        both["decimal_route"], both["double_route"], [t for _, t in one.select(F.round(F.col("a").cast("decimal(10,0)") / F.col("b"), 1),
                                                                               F.round(F.col("a") / F.col("b"), 1)).dtypes]))
    report("RA-2 decimal half up 18.75 -> 18.8", str(both["decimal_route"]), "18.8")
    tmp = tempfile.mkdtemp()
    d.coalesce(1).write.parquet(os.path.join(tmp, "t"))
    back = spark.read.parquet(os.path.join(tmp, "t"))
    report("RA-2 decimal(4,1) through Parquet, null stays null", (dict(back.dtypes)["rate"], sorted(str(r["rate"]) for r in back.collect())),
           ("decimal(4,1)", ["18.8", "19.4", "None"]))
    files = sorted(f for f in os.listdir(os.path.join(tmp, "t")) if not f.startswith("."))
    report("RA-5 one part file and _SUCCESS", (len([f for f in files if f.startswith("part-")]), "_SUCCESS" in files), (1, True))
    # RA-3: splitting with limit -1
    s = spark.createDataFrame([("a,b,c,d,e,f",), ("a,b,c,d,e,f,g,h",), ("a,b,c,d,e,f,",)], "text string")
    report("RA-3 split sizes of 6, 8 and trailing-comma lines", [r[0] for r in s.select(F.size(F.split("text", ",", -1))).collect()], [6, 8, 7])
    report("RA-3 rlike ^\\d+$ rejects 3OOOO6", [r[0] for r in spark.createDataFrame([("300001",), ("3OOOO6",)], "x string").select(F.col("x").rlike(r"^\d+$")).collect()], [True, False])
    spark.stop()
    print("RA SUMMARY differs: %s" % (bad or "none"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
