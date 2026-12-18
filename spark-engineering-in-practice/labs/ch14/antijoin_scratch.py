"""Healix Chapter 14, Section 14.6 3c: the visits whose raw clinic code matches no lookup row (scratch script).

derived.join(clinics_raw, derived.facility_code == clinics_raw.facility_code, "left_anti"),
where clinics_raw is the lookup before the S5 rename. Predicted: 256 rows in seven
spellings: ' HX-CBD ' 77, 'hx-cbd' 73, ' HX-BLK ' 28, ' HX-PAR ' 28, 'hx-blk' 25,
'hx-par' 24, ' hx-cbd ' 1 (Section 14.5.6). Writes no files. Run from the workspace root:
    python labs/ch14/antijoin_scratch.py
Exit 0 when the prediction holds, 1 when it differs (report, do not change it).
"""
import os
import sys

PREDICTED = {" HX-CBD ": 77, "hx-cbd": 73, " HX-BLK ": 28, " HX-PAR ": 28, "hx-blk": 25, "hx-par": 24,
             " hx-cbd ": 1}


def main():
    for rel in ("labs/ch14", "labs/ch12", "labs/ch11"):
        sys.path.insert(1, os.path.abspath(rel))
    from healix_reader import read_visits, split_visits
    from derive import derive_columns
    from enrich import CLINIC_SCHEMA, read_reference
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch14-antijoin-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        spark.sparkContext.setJobGroup("ch14-3c-anti", "ch14-3c-anti: scratch left_anti on the raw code")
        parsed = read_visits(spark, os.path.join("data", "healix", "ch11", "visit-charges.csv"))
        parsed.cache()
        clean, _ = split_visits(parsed)
        derived = derive_columns(clean)
        clinics_raw = read_reference(spark, os.path.join("data", "healix", "ch14", "clinics.csv"), CLINIC_SCHEMA)
        anti = derived.join(clinics_raw, derived.facility_code == clinics_raw.facility_code, "left_anti")
        print("left_anti columns: %d (left columns only: %s)" % (len(anti.columns), anti.columns == derived.columns))
        rows = anti.count()
        counts = {r["facility_code"]: r["count"] for r in anti.groupBy("facility_code").count().collect()}
    finally:
        spark.stop()
    print("ANTI rows=%d" % rows)
    for code, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
        print("  %-10r %d" % (code, n))
    if rows != 256 or counts != PREDICTED:
        print("ANTI DIFFERS: rows=%d spellings=%s predicted 256 %s" % (rows, counts, PREDICTED))
        return 1
    print("ANTI AS PREDICTED: 256 rows in the seven spellings of Section 14.5.6")
    return 0


if __name__ == "__main__":
    sys.exit(main())
