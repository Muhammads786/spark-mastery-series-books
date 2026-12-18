"""Healix Chapter 14, Section 14.6 3b: each visit's share of its clinic's week (scratch script).

The wrong join first: billable rows joined to the Chapter 13 summarise(derived)
output on facility_key only. Chapter 13's summary has one row per clinic AND payer,
so each visit meets its clinic's four payer rows: predicted 44 176 rows = 11 044 x 4
and sum(net_fee) 5 204 850.00. The result has two payer columns; selecting payer by
name is predicted to raise AMBIGUOUS_REFERENCE (the error class is recorded).
Then the correct join beside it: one row per clinic first, then join on facility_key:
predicted 11 044 rows, sum(net_fee) 1 301 212.50, and each clinic's shares, rounded to
6 places, sum to 1. The share's type is recorded (the chapter states decimal(31,22)).
Writes no files. Run from the workspace root:
    python labs/ch14/share_scratch.py
Exit 0 when every prediction holds, 1 when one differs (report, do not change it).
"""
import os
import re
import sys
from decimal import Decimal

FANOUT_ROWS, FANOUT_NET = 44176, Decimal("5204850.00")
GOOD_ROWS, GOOD_NET = 11044, Decimal("1301212.50")


def main():
    for rel in ("labs/ch13", "labs/ch12", "labs/ch11"):
        sys.path.insert(1, os.path.abspath(rel))
    from healix_reader import read_visits, split_visits
    from derive import derive_columns
    from summary import summarise
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch14-share-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    problems = []
    try:
        spark.sparkContext.setJobGroup("ch14-3b-share", "ch14-3b-share: scratch share of the clinic week")
        parsed = read_visits(spark, os.path.join("data", "healix", "ch11", "visit-charges.csv"))
        parsed.cache()
        clean, _ = split_visits(parsed)
        derived = derive_columns(clean)
        billable = derived.filter(F.col("is_billable"))

        # The wrong join: on facility_key only, against a clinic x payer table.
        ch13 = summarise(derived)
        wrong = billable.join(ch13, on="facility_key", how="inner")
        names = wrong.columns
        print("wrong join columns: %s" % ", ".join(names))
        print("payer columns in the wrong join: %d" % names.count("payer"))
        row = wrong.agg(F.count(F.lit(1)).alias("rows"), F.sum(billable["net_fee"]).alias("net")).collect()[0]
        print("WRONG JOIN rows=%d sum(net_fee)=%s (predicted %d, %s)" % (row["rows"], row["net"], FANOUT_ROWS,
                                                                        FANOUT_NET))
        if (row["rows"], row["net"]) != (FANOUT_ROWS, FANOUT_NET):
            problems.append("wrong join rows=%d net=%s" % (row["rows"], row["net"]))
        if names.count("payer") != 2:
            problems.append("payer columns=%d expected 2" % names.count("payer"))
        try:
            wrong.select("payer").schema
            problems.append("select('payer') did not raise")
            print("select('payer'): no error")
        except Exception as exc:
            classes = list(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc))))
            print("select('payer') raised %s: %s" % (exc.__class__.__name__, ", ".join(classes) or "-"))
            if not any(c.startswith("AMBIGUOUS_REFERENCE") for c in classes):
                problems.append("select('payer') error classes %s" % classes)

        # The correct join: one row per clinic first (the other table's whole grain is the key).
        totals = billable.groupBy("facility_key").agg(F.sum("net_fee").alias("clinic_net"))
        good = billable.join(totals, on="facility_key", how="inner").withColumn(
            "share", F.col("net_fee") / F.col("clinic_net"))
        print("share type (recorded; the chapter states decimal(31,22)): %s"
              % dict(good.dtypes)["share"])
        row = good.agg(F.count(F.lit(1)).alias("rows"), F.sum("net_fee").alias("net")).collect()[0]
        print("CORRECT JOIN rows=%d sum(net_fee)=%s (predicted %d, %s)" % (row["rows"], row["net"], GOOD_ROWS,
                                                                          GOOD_NET))
        if (row["rows"], row["net"]) != (GOOD_ROWS, GOOD_NET):
            problems.append("correct join rows=%d net=%s" % (row["rows"], row["net"]))
        shares = good.groupBy("facility_key").agg(F.sum("share").alias("share_sum")).collect()
        for r in sorted(shares, key=lambda r: r["facility_key"]):
            rounded = Decimal(r["share_sum"]).quantize(Decimal("0.000001"))
            print("  %s shares sum=%s rounded(6)=%s" % (r["facility_key"], r["share_sum"], rounded))
            if rounded != Decimal("1.000000"):
                problems.append("%s share sum %s" % (r["facility_key"], r["share_sum"]))
    finally:
        spark.stop()
    if problems:
        for p in problems:
            print("SHARE DIFFERS: %s" % p)
        return 1
    print("SHARE AS PREDICTED: wrong join 44176 rows, sum(net_fee) 5204850.00, two payer columns, "
          "AMBIGUOUS_REFERENCE on select('payer'); correct join 11044 rows, 1301212.50, shares sum to 1 (6 places)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
