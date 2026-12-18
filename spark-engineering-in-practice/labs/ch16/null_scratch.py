"""Healix Chapter 16, Section 16.6 3a and 3g: three-valued logic on the kept rows (scratch script).

3a: kept.filter(col("facility_code") != "HX-BNE").count() -- predicted 1 680 (the 561
telehealth rows have a null facility_code, null != "HX-BNE" is null, and filter keeps
only true); then the null-aware versions isNull() | != and ~eqNullSafe -- predicted
2 241 each. 3g: kept.filter(~col("facility_code").isin("HX-BNE", None)).count() --
predicted 0: NOT IN a list holding a null is never true (RA-3).
Writes no files. Run from the workspace root:
    python labs/ch16/null_scratch.py
Exit 0 when every prediction holds, 1 when one differs (report, do not change it).
"""
import os
import sys

PREDICTED = {"3a !=": 1680, "3a isNull() | !=": 2241, "3a ~eqNullSafe": 2241, "3g ~isin(HX-BNE, None)": 0}


def main():
    sys.path.insert(1, os.path.abspath("labs/ch16"))
    from sessions import parse_times, read_facilities, read_sessions, split_quarantine
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch16-null-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    bad = []
    try:
        spark.sparkContext.setJobGroup("ch16-3a3g-nulls", "ch16-3a3g-nulls: three-valued logic on kept")
        d = os.path.join("data", "healix", "ch16")
        kept, _ = split_quarantine(parse_times(read_sessions(spark, os.path.join(d, "sessions.csv"))),
                                   read_facilities(spark, os.path.join(d, "facilities.csv")))
        kept.cache()
        fc = F.col("facility_code")
        got = {
            "3a !=": kept.filter(fc != "HX-BNE").count(),
            "3a isNull() | !=": kept.filter(fc.isNull() | (fc != "HX-BNE")).count(),
            "3a ~eqNullSafe": kept.filter(~fc.eqNullSafe("HX-BNE")).count(),
            "3g ~isin(HX-BNE, None)": kept.filter(~fc.isin("HX-BNE", None)).count(),
        }
        print("kept rows: %d (telehealth, null facility_code: %d)" % (kept.count(), kept.filter(fc.isNull()).count()))
        for k, v in got.items():
            ok = v == PREDICTED[k]
            bad += [] if ok else [k]
            print("%s: %d (predicted %d) %s" % (k, v, PREDICTED[k], "AS PREDICTED" if ok else "DIFFERS"))
    finally:
        spark.stop()
    print("NULLS AS PREDICTED" if not bad else "NULLS DIFFER: %s" % ", ".join(bad))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
