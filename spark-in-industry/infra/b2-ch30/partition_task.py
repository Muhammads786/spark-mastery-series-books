"""Book 2, Chapter 30, platform lab b2-ch30: one run of the hourly attendance refresh, for incident F7 (draft v0.12, not run).

    partition_task.py --action baseline|write|report --run-label R-0600 --input-version 41 --hold-seconds 0 --fence on|off
                      --files <volume folder> --schema <catalog.schema> --evidence-name NAME

baseline writes the week as the last undisturbed run left it, with an empty ledger. write replaces the week's rows in f7_attendance and
adds a line to f7_ledger. hold makes the run slow between reading and writing.
The fence is the second control of F7: a run may not replace a result that was made from a newer input, and it writes one ledger
line for each partition instead of one for each run. report only reads the two tables.
"""
import argparse
import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PARTITION = "2026-03-30"


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)


def published_version(spark, table):
    return spark.table(table).agg(F.max("input_version")).first()[0] or 0


def state(spark, attendance, ledger):
    rows = spark.table(attendance)
    lines = spark.table(ledger)
    return {"attended": rows.agg(F.sum("attended")).first()[0], "input_version": published_version(spark, attendance),
            "written_by": sorted(r[0] for r in rows.select("run_label").distinct().collect()),
            "ledger_rows": lines.count(), "ledger_sum": lines.agg(F.sum("attended")).first()[0]}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Attendance refresh for one partition")
    parser.add_argument("--action", choices=["baseline", "write", "report"], required=True)
    parser.add_argument("--run-label", required=True)
    parser.add_argument("--input-version", type=int, required=True)
    parser.add_argument("--hold-seconds", type=int, required=True)
    parser.add_argument("--fence", choices=["on", "off"], required=True)
    parser.add_argument("--files", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--evidence-name", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch30-refresh-" + args.run_label).getOrCreate()
    attendance, ledger = args.schema + ".f7_attendance", args.schema + ".f7_ledger"
    evidence_path = "%s/evidence/%s" % (args.files, args.evidence_name)
    if args.action != "report":
        create = "CREATE OR REPLACE TABLE" if args.action == "baseline" else "CREATE TABLE IF NOT EXISTS"
        spark.sql(create + " %s (week STRING, facility_code STRING, attended BIGINT, input_version BIGINT, run_label STRING)" % attendance)
        spark.sql(create + " %s (week STRING, attended BIGINT, input_version BIGINT, run_label STRING)" % ledger)
        # Read first: the values of this input version. A slow run keeps them while the world moves on.
        source = spark.read.option("header", True).csv(args.files + "/F7/partition-writes.csv")
        values = [(PARTITION, r["facility_code"], int(r["attended"]), args.input_version, args.run_label) for r in
                  source.where((F.col("mode") == "OVERWRITE") & (F.col("input_version") == str(args.input_version)))
                  .select("facility_code", "attended").distinct().orderBy("facility_code").collect()]
        if len(values) != 4:
            raise SystemExit("input version %d has %d clinics, expected 4" % (args.input_version, len(values)))
        time.sleep(args.hold_seconds)
        if args.fence == "on" and published_version(spark, attendance) > args.input_version:
            write_text(spark, json.dumps(state(spark, attendance, ledger), sort_keys=True), evidence_path)
            raise SystemExit("REFUSED: input version %d is older than the published version %d"
                             % (args.input_version, published_version(spark, attendance)))
        frame = spark.createDataFrame(values, "week string, facility_code string, attended bigint, input_version bigint, run_label string")
        frame.write.mode("overwrite").option("replaceWhere", "week = '%s'" % PARTITION).saveAsTable(attendance)
    if args.action == "write":
        line = (PARTITION, sum(v[2] for v in values), args.input_version, args.run_label)
        if args.fence == "on":
            spark.sql("DELETE FROM %s WHERE week = '%s'" % (ledger, PARTITION))
        (spark.createDataFrame([line], "week string, attended bigint, input_version bigint, run_label string")
         .write.mode("append").saveAsTable(ledger))
    text = json.dumps(state(spark, attendance, ledger), sort_keys=True)
    write_text(spark, text, evidence_path)
    print(text)


if __name__ == "__main__":
    main()
