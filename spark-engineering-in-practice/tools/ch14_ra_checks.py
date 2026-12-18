"""Chapter 14 runtime assumptions RA-1...RA-4, recorded (not asserted) on PySpark 4.1.1.

RA-1 column order after the two name joins (enrich without its final select);
RA-2 left / left_semi / left_anti null semantics on a three-row example, and a null key;
RA-3 the formatted plan of A5 (enriched.count()) and the join operators it names;
RA-4 FAILFAST + enforceSchema=false: a malformed lookup line, a swapped header, and the
     swapped header read with FAILFAST alone (enforceSchema default) -- exception classes.
Writes its small fault files and the plan text under labs/ch14/scratch/ra/. Every line
is an observation for the evidence record; the exit code is 0 unless the tool itself
cannot run. Run from the workspace root:
    python tools/ch14_ra_checks.py
"""
import io
import os
import re
import sys
from contextlib import redirect_stdout

OUT = os.path.join("labs", "ch14", "scratch", "ra")


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def main():
    for rel in ("labs/ch14", "labs/ch12", "labs/ch11"):
        sys.path.insert(1, os.path.abspath(rel))
    from healix_reader import read_visits, split_visits
    from derive import derive_columns
    from enrich import CLINIC_SCHEMA, PAYER_SCHEMA, enrich, read_reference
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.makedirs(OUT, exist_ok=True)
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch14-ra-checks")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        parsed = read_visits(spark, os.path.join("data", "healix", "ch11", "visit-charges.csv"))
        parsed.cache()
        clean, _ = split_visits(parsed)
        derived = derive_columns(clean)
        lk = os.path.join("data", "healix", "ch14")
        clinics = read_reference(spark, os.path.join(lk, "clinics.csv"), CLINIC_SCHEMA).withColumnRenamed(
            "facility_code", "facility_key")
        payers = read_reference(spark, os.path.join(lk, "payers.csv"), PAYER_SCHEMA)

        joined = derived.join(clinics, on="facility_key", how="left").join(payers, on="payer", how="left")
        print("RA-1 columns after the two name joins (no select): %s" % ", ".join(joined.columns))
        print("RA-1 facility_key columns: %d; first two: %s" % (joined.columns.count("facility_key"),
                                                               joined.columns[:2]))

        left = spark.createDataFrame([("a", 1), ("b", 2), (None, 3)], "k string, v int")
        right = spark.createDataFrame([("a", "x"), (None, "n")], "k string, w string")
        lj = sorted(left.join(right, on="k", how="left").collect(), key=lambda r: r["v"])
        print("RA-2 left join rows: %s" % [tuple(r) for r in lj])
        print("RA-2 left_semi columns %s rows %s" % (left.join(right, on="k", how="left_semi").columns,
                                                     sorted(r["v"] for r in left.join(right, on="k",
                                                                                      how="left_semi").collect())))
        print("RA-2 left_anti columns %s rows %s" % (left.join(right, on="k", how="left_anti").columns,
                                                     sorted(r["v"] for r in left.join(right, on="k",
                                                                                      how="left_anti").collect())))
        print("RA-2 null key matched (inner rows with k null): %d"
              % left.join(right, on="k", how="inner").filter(F.col("k").isNull()).count())

        enriched = enrich(derived, clinics, payers)
        buf = io.StringIO()
        with redirect_stdout(buf):
            enriched.explain(mode="formatted")
        plan = buf.getvalue()
        with open(os.path.join(OUT, "ch14-A5-formatted-plan.txt"), "w", encoding="utf-8") as fh:
            fh.write(plan)
        ops = sorted(set(re.findall(r"\b(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin"
                                    r"|BroadcastExchange)\b", plan)))
        print("RA-3 A5 formatted plan saved: %s (%d bytes)" % (os.path.join(OUT, "ch14-A5-formatted-plan.txt"),
                                                              len(plan)))
        print("RA-3 join operators in the plan (recorded, not asserted): %s" % (", ".join(ops) or "-"))

        faults = {
            "malformed": "facility_code,facility_name,timezone\nHX-BLK,Healix Blacktown Clinic,Australia/Sydney,extra\n",
            "swapped": "facility_name,facility_code,timezone\nHealix Blacktown Clinic,HX-BLK,Australia/Sydney\n",
        }
        for name, text in faults.items():
            p = os.path.join(OUT, "clinics-%s.csv" % name)
            with open(p, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
            try:
                n = read_reference(spark, p, CLINIC_SCHEMA).collect()
                print("RA-4 %s lookup with read_reference: read %d row(s), no error: %s" % (name, len(n), n))
            except Exception as exc:
                print("RA-4 %s lookup with read_reference: %s; classes: %s" % (name, exc.__class__.__name__,
                                                                              classes(exc)))
        p = os.path.join(OUT, "clinics-swapped.csv")
        try:
            rows = (spark.read.option("header", "true").option("mode", "FAILFAST").schema(CLINIC_SCHEMA)
                    .csv(p).collect())
            print("RA-4 swapped header with FAILFAST alone (enforceSchema default): read %d row(s): %s"
                  % (len(rows), [tuple(r) for r in rows]))
        except Exception as exc:
            print("RA-4 swapped header with FAILFAST alone: %s; classes: %s" % (exc.__class__.__name__, classes(exc)))
        _ = PAYER_SCHEMA
    finally:
        spark.stop()
    print("RA CHECKS RECORDED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
