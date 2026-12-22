"""Book 2, Chapter 12, platform lab b2-ch12: change files applied with MERGE, deletes kept as marked rows, and one replay (draft v0.11, not run).

    cdc_merge.py --input <landing> --table <catalog.schema.table> --evidence <evidence folder>
"""
import argparse
import json

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)

CHANGES = "appointment_id string, facility_code string, status string, op string, seq bigint"


def apply_changes(spark, changes, table):
    """The newest change per key wins, an older sequence never overwrites a newer one, and a delete marks the row."""
    newest = Window.partitionBy("appointment_id").orderBy(F.col("seq").desc())
    (changes.withColumn("_r", F.row_number().over(newest)).where("_r = 1")
     .selectExpr("appointment_id", "facility_code", "status", "seq", "op = 'D' AS deleted")
     .createOrReplaceTempView("changes"))
    result = spark.sql("""MERGE INTO %s AS t USING changes AS c ON t.appointment_id = c.appointment_id
        WHEN MATCHED AND c.seq > t.seq THEN UPDATE SET facility_code = c.facility_code, status = c.status,
            seq = c.seq, deleted = c.deleted
        WHEN NOT MATCHED THEN INSERT (appointment_id, facility_code, status, seq, deleted)
            VALUES (c.appointment_id, c.facility_code, c.status, c.seq, c.deleted)""" % table)
    return result.first()["num_affected_rows"]


def state(spark, table):
    rows = spark.table(table).orderBy("appointment_id").collect()
    return {"live": [r["appointment_id"] + " " + r["status"] for r in rows if not r["deleted"]],
            "deleted": [r["appointment_id"] for r in rows if r["deleted"]]}


def main(argv=None):
    parser = argparse.ArgumentParser(description="CDC with MERGE")
    for name in ("--input", "--table", "--evidence"):
        parser.add_argument(name, required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch12-cdc").getOrCreate()
    reader = spark.read.option("header", True)
    start = reader.schema("appointment_id string, facility_code string, status string, seq bigint").csv(
        args.input + "/initial-appointments.csv")
    start.withColumn("deleted", F.lit(False)).write.mode("overwrite").option("overwriteSchema", True).saveAsTable(args.table)
    evidence = {"nights": []}
    for night in (1, 2, 3):
        changes = spark.read.option("header", True).schema(CHANGES).csv("%s/changes-night-%d.csv" % (args.input, night))
        affected = apply_changes(spark, changes, args.table)
        evidence["nights"].append(dict(state(spark, args.table), night=night, changed_rows=affected))
    evidence["replay_changed_rows"] = apply_changes(spark, changes, args.table)
    history = spark.sql("DESCRIBE HISTORY " + args.table).orderBy("version").collect()
    evidence["history"] = ["%d %s" % (r["version"], r["operation"]) for r in history]
    evidence["merge_operations"] = sum(1 for r in history if r["operation"] == "MERGE")
    write_text(spark, json.dumps(evidence, sort_keys=True), args.evidence)
    print(json.dumps(evidence, sort_keys=True))

if __name__ == "__main__":
    main()
