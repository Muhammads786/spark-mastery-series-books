"""Healix Chapter 15, b1-hx-ch15-ex02 comparison C1: the 14 tie appointments, starter versus fix (scratch script).

Spec v2 Section 8, C1: "Each of the 14 tie appointments keeps the starter row with the
higher source_sequence." This script runs the colleague's latest_status
(labs/ch15/starter/windows_colleague.py) and the fixed one (labs/ch15/windows_fixed.py)
on the normal history, prints both rows of each of the 14 same-instant appointments in
the starter and the one row the fix keeps, and the starter's rows for the 4
contradictions. Writes no files. Run from the workspace root:
    python labs/ch15/c1_compare.py
Exit 0 when the prediction holds for all 14, 1 when it does not (report, do not change it).
"""
import os
import sys

TIES = ["A15-0097", "A15-0194", "A15-0388", "A15-0485", "A15-0679", "A15-0776", "A15-0970", "A15-1067",
        "A15-1261", "A15-1358", "A15-1552", "A15-1649", "A15-1843", "A15-1940"]
CONTRADICTIONS = ["A15-0401", "A15-0802", "A15-1203", "A15-1604"]


def main():
    for rel in ("labs/ch15/starter", "labs/ch15"):
        sys.path.insert(1, os.path.abspath(rel))
    import windows_colleague
    import windows_fixed
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch15-c1-compare")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    bad = []
    try:
        spark.sparkContext.setJobGroup("ch15-ex02-c1", "ch15-ex02-c1: starter versus fix on the tie appointments")
        path = os.path.join("data", "healix", "ch15", "appointment-status-history.csv")
        out = {}
        for label, mod in (("starter", windows_colleague), ("fixed", windows_fixed)):
            history = mod.read_status_history(spark, path)
            current, _ = mod.latest_status(mod.dedupe(mod.split_missing_time(history)[0]))
            rows = (current.filter(F.col("appointment_id").isin(TIES + CONTRADICTIONS))
                    .withColumn("changed_s", F.unix_seconds("status_changed_at_utc")).collect())
            out[label] = {}
            for r in rows:
                out[label].setdefault(r["appointment_id"], []).append((r["status"], r["changed_s"],
                                                                       r["source_sequence"]))
        for aid in TIES:
            s = sorted(out["starter"].get(aid, []), key=lambda t: t[2])
            f = out["fixed"].get(aid, [])
            ok = len(s) == 2 and len(f) == 1 and f[0] == s[-1]
            if not ok:
                bad.append(aid)
            print("C1 %s starter=%s fixed=%s %s" % (aid, [(x[0], x[2]) for x in s], [(x[0], x[2]) for x in f],
                                                     "keeps the higher sequence" if ok else "DIFFERS"))
        for aid in CONTRADICTIONS:
            s = sorted(out["starter"].get(aid, []))
            print("C1 %s starter=%s fixed=%s (contradiction: rejected by the fix)"
                  % (aid, [(x[0], x[2]) for x in s], [(x[0], x[2]) for x in out["fixed"].get(aid, [])]))
    finally:
        spark.stop()
    print("C1 TIES AS PREDICTED (14 of 14)" if not bad else "C1 TIES DIFFER: %s" % ", ".join(bad))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
