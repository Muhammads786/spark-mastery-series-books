"""Healix Chapter 17, Section 17.6 3a, 3c, 3e, 3f and 3g: the scratch-script experiments.

3a: spark.read.json(path).printSchema() -- no schema; recorded (RA-4): seven top-level columns in
alphabetical order, line_no and qty long, unit_fee double, a modifier field, visit_date string.
3c: size(items) for V17-9001, V17-9002, V17-9003 -- predicted null, null, 0 (RA-2).
3e: on V17-0001 items.unit_fee -- predicted [48.25, 31.75, 22.40, 85.50]; get(items, 0).service_code --
ECG; kept visits with a CONS-LONG line -- 676; then items[0] on V17-0020, recorded (RA-6).
3f: visits_df.join(lines_df, "visit_id").count() -- predicted 3 678.
3g: raw.filter(items is null) -- 2 (V17-9001, V17-9002); the raw text without "items": -- 1 (V17-9002).
Writes no files. Run from the workspace root:
    python labs/ch17/nested_scratch.py
Exit 0 when every prediction holds, 1 when one differs (report, do not change it).
"""
import os
import re
import sys

PATH = os.path.join("data", "healix", "ch17", "visit-documents.jsonl")


def classes(exc):
    return ", ".join(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)))) or "-"


def main():
    sys.path.insert(1, os.path.abspath(os.path.join("labs", "ch17")))
    from documents import lines, read_documents, split_quarantine, visits
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (SparkSession.builder.master("local[2]").appName("healix-ch17-nested-scratch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    bad = []

    def judge(name, got, want):
        ok = got == want
        bad.extend([] if ok else [name])
        print("%s: %s (predicted %s) %s" % (name, got, want, "AS PREDICTED" if ok else "DIFFERS"))

    try:
        sc = spark.sparkContext
        sc.setJobGroup("ch17-3a-inferred", "ch17-3a: spark.read.json(path) with no schema")
        inferred = spark.read.json(PATH)
        print("3a printSchema() of the inferred read (recorded, not checked):")
        inferred.printSchema()
        item = inferred.schema["items"].dataType.elementType
        judge("3a top-level columns", inferred.columns,
              ["facility_code", "items", "patient", "source", "status", "visit_date", "visit_id"])
        judge("3a items line_no/qty/unit_fee types",
              [item[n].dataType.simpleString() for n in ("line_no", "qty", "unit_fee")], ["bigint", "bigint", "double"])
        judge("3a items has modifier", "modifier" in item.names, True)
        judge("3a visit_date type", inferred.schema["visit_date"].dataType.simpleString(), "string")

        sc.setJobGroup("ch17-3c-size", "ch17-3c: size(items) of V17-9001..9003")
        raw = read_documents(spark, PATH)
        rows = (raw.filter(F.col("visit_id").isin("V17-9001", "V17-9002", "V17-9003"))
                .select("visit_id", F.size("items").alias("size")).orderBy("visit_id").collect())
        raw.filter(F.col("visit_id").isin("V17-9001", "V17-9002", "V17-9003")).select("visit_id", F.size("items")).show()
        judge("3c size(items)", [(r["visit_id"], r["size"]) for r in rows],
              [("V17-9001", None), ("V17-9002", None), ("V17-9003", 0)])

        sc.setJobGroup("ch17-3e-elements", "ch17-3e: element access on V17-0001 and V17-0020")
        kept, _ = split_quarantine(raw)
        one = (raw.filter(F.col("visit_id") == "V17-0001")
               .select(F.col("items.unit_fee").alias("fees"), F.get("items", 0)["service_code"].alias("first"))
               .first())
        judge("3e items.unit_fee on V17-0001", [str(x) for x in one["fees"]], ["48.25", "31.75", "22.40", "85.50"])
        judge("3e get(items, 0).service_code", one["first"], "ECG")
        judge("3e kept visits with a CONS-LONG line",
              kept.filter(F.size(F.filter("items", lambda x: x["service_code"] == "CONS-LONG")) > 0).count(), 676)
        try:
            got = raw.filter(F.col("visit_id") == "V17-0020").select(F.col("items")[0].alias("x")).collect()
            print("3e items[0] on V17-0020: no error, %r (recorded; RA-6 predicted INVALID_ARRAY_INDEX)" % got)
        except Exception as exc:
            text = str(exc)
            print("3e items[0] on V17-0020 raised %s; error classes: %s; ArrayIndexOutOfBoundsException in text: %s"
                  " (recorded)" % (exc.__class__.__name__, classes(exc), "ArrayIndexOutOfBoundsException" in text))

        sc.setJobGroup("ch17-3f-join-count", "ch17-3f: visits_df.join(lines_df, visit_id).count()")
        judge("3f visits_df.join(lines_df, \"visit_id\").count()",
              visits(kept).join(lines(kept), "visit_id").count(), 3678)

        sc.setJobGroup("ch17-3g-null-absent", "ch17-3g: null and absent lists")
        nulls = sorted(r["visit_id"] for r in raw.filter(F.col("items").isNull()).select("visit_id").collect())
        judge("3g raw.filter(items is null)", nulls, ["V17-9001", "V17-9002"])
        text = spark.read.text(PATH).filter(F.instr("value", '"items":') == 0)
        absent = sorted(re.search(r'"visit_id":\s*"([^"]+)"', r["value"]).group(1) for r in text.collect())
        judge("3g raw text without \"items\":", absent, ["V17-9002"])
    finally:
        spark.stop()
    print("NESTED AS PREDICTED" if not bad else "NESTED DIFFER: %s" % ", ".join(bad))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
