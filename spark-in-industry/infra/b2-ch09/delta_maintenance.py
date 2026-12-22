"""Book 2, Chapter 9, platform lab b2-ch09: fourteen nightly appends, then OPTIMIZE and VACUUM, with the evidence of each step (draft v0.11, not run).

    delta_maintenance.py --input <nightly-loads.csv> --table <catalog.schema.table> --evidence <evidence folder>
"""
import hashlib
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)

def content_sha256(spark, table):
    rows = sorted(tuple(r) for r in spark.table(table).select("night", "appointment_id", "facility_code").collect())
    return hashlib.sha256(("\n".join(",".join(r) for r in rows) + "\n").encode("utf-8")).hexdigest()


def live_files(spark, table):
    return spark.sql("DESCRIBE DETAIL " + table).select("numFiles").first()[0]


def main(argv=None):
    parser = argparse.ArgumentParser(description="Delta maintenance lab")
    for name in ("--input", "--table", "--evidence"):
        parser.add_argument(name, required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch09-maintenance").getOrCreate()
    loads = spark.read.option("header", True).schema("night string, appointment_id string, facility_code string").csv(args.input)
    nights = [r[0] for r in loads.select("night").distinct().orderBy("night").collect()]
    # Auto compaction and optimized writes are off, so the small files of each append stay visible until OPTIMIZE.
    spark.sql("CREATE OR REPLACE TABLE %s (night STRING, appointment_id STRING, facility_code STRING) TBLPROPERTIES "
              "('delta.autoOptimize.optimizeWrite' = 'false', 'delta.autoOptimize.autoCompact' = 'false')" % args.table)
    first = spark.sql("DESCRIBE HISTORY %s LIMIT 1" % args.table).select("version").first()[0]
    for night in nights:
        loads.where(F.col("night") == night).coalesce(1).write.mode("append").saveAsTable(args.table)
    history = spark.sql("DESCRIBE HISTORY " + args.table).select("version", "operation").where(F.col("version") > first)
    evidence = {"append_versions": history.where("operation = 'WRITE'").count(),
                "rows_before": spark.table(args.table).count(), "content_sha256_before": content_sha256(spark, args.table),
                "files_before_optimize": live_files(spark, args.table)}
    old = "SELECT count(*) FROM %s VERSION AS OF %d" % (args.table, first + 1)
    evidence["rows_at_first_append"] = spark.sql(old).first()[0]
    spark.sql("OPTIMIZE " + args.table).collect()
    evidence["files_after_optimize"] = live_files(spark, args.table)
    # The default retention is 7 days, so files that are minutes old are kept and time travel still works afterwards.
    evidence["vacuum_candidates"] = spark.sql("VACUUM %s DRY RUN" % args.table).count()
    spark.sql("VACUUM " + args.table).collect()
    evidence["rows_at_first_append_after_vacuum"] = spark.sql(old).first()[0]
    evidence["rows_after"] = spark.table(args.table).count()
    evidence["content_sha256_after"] = content_sha256(spark, args.table)
    evidence["operations"] = [r[1] for r in spark.sql("DESCRIBE HISTORY " + args.table)
                              .select("version", "operation").orderBy("version").collect()]
    write_text(spark, json.dumps(evidence, sort_keys=True), args.evidence)
    print(json.dumps(evidence, sort_keys=True))

if __name__ == "__main__":
    main()
