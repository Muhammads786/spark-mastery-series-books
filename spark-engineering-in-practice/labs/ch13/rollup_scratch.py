"""Healix Chapter 13, Section 13.6 3b: rollup("facility_key", "payer") with grouping_id() (scratch script).

Same billable rows and the same aggregate as summary.summarise, plus grouping_id():
the 12 detail rows (grouping_id 0), 3 clinic subtotals (payer rolled up,
grouping_id 1) and one grand total (both rolled up, grouping_id 3). Tell a
subtotal from a missing payer by grouping_id, never by payer IS NULL.
Prints the 16 rows and compares them with the chapter's prediction (exact
decimals). Writes no files. Run from the workspace root:
    python labs/ch13/rollup_scratch.py
Exit 0 when the prediction holds, 1 when it differs (report, do not change it).
"""
import os
import sys
from decimal import Decimal

D = Decimal
SUBTOTALS = {  # chapter Section 13.3 per-clinic table: visits, patients, gross, discount, net
    "HX-BLK": (2215, 1835, D("267557.50"), D("3780.00"), D("263777.50")),
    "HX-CBD": (6614, 2502, D("787678.75"), D("11257.50"), D("776421.25")),
    "HX-PAR": (2215, 1835, D("264786.25"), D("3772.50"), D("261013.75")),
}
GRAND = (11044, 2503, D("1320022.50"), D("18810.00"), D("1301212.50"), 378028, 10936)


def main():
    for rel in ("labs/ch13", "labs/ch12", "labs/ch11"):
        sys.path.insert(1, os.path.abspath(rel))
    from healix_reader import read_visits, split_visits
    from derive import derive_columns
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch13-rollup-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        sc = spark.sparkContext
        sc.setJobGroup("ch13-3b-rollup", "ch13-3b-rollup: scratch rollup with grouping_id")
        parsed = read_visits(spark, os.path.join("data", "healix", "ch11", "visit-charges.csv"))
        parsed.cache()
        parsed.count()
        clean, _ = split_visits(parsed)
        derived = derive_columns(clean)
        rolled = (derived.filter(F.col("is_billable"))
                  .rollup("facility_key", "payer")
                  .agg(F.count(F.lit(1)).alias("visits"),
                       F.countDistinct("patient_id").alias("patients"),
                       F.sum("gross_fee").alias("gross"),
                       F.sum("discount_amt").alias("discount"),
                       F.sum("net_fee").alias("net"),
                       F.sum("duration_min").alias("duration_sum"),
                       F.count("duration_min").alias("duration_n"),
                       F.avg("duration_min").alias("avg_duration"),
                       F.grouping_id().alias("gid")))
        print("rollup schema: %s" % rolled.schema.simpleString())
        rows = [r.asDict() for r in rolled.collect()]
        rows.sort(key=lambda r: (r["gid"], str(r["facility_key"]), str(r["payer"])))
        print("ROLLUP (%d rows)" % len(rows))
        for r in rows:
            print("  gid=%d %-8s %-9s %6d %5d %11s %9s %11s %7s/%-5d avg %.2f"
                  % (r["gid"], r["facility_key"], r["payer"], r["visits"], r["patients"], r["gross"],
                     r["discount"], r["net"], r["duration_sum"], r["duration_n"], r["avg_duration"]))
        problems = []
        by_gid = {g: [r for r in rows if r["gid"] == g] for g in (0, 1, 3)}
        if len(rows) != 16:
            problems.append("rows=%d expected 16" % len(rows))
        if [len(by_gid[g]) for g in (0, 1, 3)] != [12, 3, 1]:
            problems.append("gid counts %s expected [12, 3, 1]" % [len(by_gid[g]) for g in (0, 1, 3)])
        for r in by_gid[1]:
            want = SUBTOTALS.get(r["facility_key"])
            got = (r["visits"], r["patients"], r["gross"], r["discount"], r["net"])
            if r["payer"] is not None or want != got:
                problems.append("subtotal %s %s: %s expected %s" % (r["facility_key"], r["payer"], got, want))
        for r in by_gid[3]:
            got = (r["visits"], r["patients"], r["gross"], r["discount"], r["net"], r["duration_sum"],
                   r["duration_n"])
            if r["facility_key"] is not None or r["payer"] is not None or got != GRAND:
                problems.append("grand total %s expected %s" % (got, GRAND))
        detail_sum = sum(r["patients"] for r in by_gid[0])
        print("sum of the 12 detail patients = %d; grand-total patients = %s (distinct over the week)"
              % (detail_sum, by_gid[3][0]["patients"] if by_gid[3] else "-"))
        if problems:
            for p in problems:
                print("ROLLUP DIFFERS: %s" % p)
            return 1
        print("ROLLUP AS PREDICTED: 16 rows; 3 subtotals (grouping_id 1) = the per-clinic table; "
              "grand total (grouping_id 3) 11044 visits, 2503 patients, net 1301212.50")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
