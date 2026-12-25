"""Book 2, Chapter 30, platform lab b2-ch30: the events stream of incident F6 (draft v0.12, not run).

    stream_events.py --input <events folder> --table <catalog.schema.table> --checkpoint <folder> --evidence <folder>
                     --write append|merge --new-checkpoint allow|refuse [--copy-from <table>]

append adds every row that is read. merge adds an event_id only once. refuse is the control of F6: when the table has rows and the
checkpoint does not exist, the stream does not start, because a fresh start would read every file again.
"""
import argparse
import json
import os

from pyspark.sql import SparkSession

EVENTS = "event_id string, appointment_id string, facility_code string, event_type string, event_time timestamp"


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)


def append_batch(table):
    def write(batch, batch_id):
        batch.write.mode("append").saveAsTable(table)
    return write


def merge_batch(table):
    def write(batch, batch_id):
        batch.dropDuplicates(["event_id"]).createOrReplaceTempView("new_events")
        batch.sparkSession.sql("MERGE INTO %s AS t USING new_events AS n ON t.event_id = n.event_id "
                               "WHEN NOT MATCHED THEN INSERT *" % table)
    return write


def main(argv=None):
    parser = argparse.ArgumentParser(description="Events stream into Delta")
    for name in ("--input", "--table", "--checkpoint", "--evidence"):
        parser.add_argument(name, required=True)
    parser.add_argument("--write", choices=["append", "merge"], required=True)
    parser.add_argument("--new-checkpoint", choices=["allow", "refuse"], required=True)
    parser.add_argument("--copy-from", default="none", help="start from a copy of this table, to test a restart without harm")
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch30-stream").getOrCreate()
    if args.copy_from != "none":
        spark.sql("CREATE OR REPLACE TABLE %s AS SELECT * FROM %s" % (args.table, args.copy_from))
    spark.sql("CREATE TABLE IF NOT EXISTS %s (event_id STRING, appointment_id STRING, facility_code STRING, "
              "event_type STRING, event_time TIMESTAMP)" % args.table)
    before = spark.table(args.table).count()
    if args.new_checkpoint == "refuse" and before > 0 and not os.path.exists(args.checkpoint + "/metadata"):
        raise SystemExit("REFUSED: %s has %d rows and the checkpoint %s does not exist" % (args.table, before, args.checkpoint))
    # Rows read by this run, counted in each micro-batch and kept in a small Delta folder beside the checkpoint, for the
    # same reason as in b2-ch17: on serverless compute recentProgress carries numInputRows = null.
    counts_path = args.checkpoint.rstrip("/") + "_rows_read"
    spark.createDataFrame([], "rows_read long").write.format("delta").mode("overwrite").save(counts_path)
    write_rows = {"append": append_batch, "merge": merge_batch}[args.write](args.table)

    def writer(batch, batch_id):
        n = batch.count()
        batch.sparkSession.createDataFrame([(n,)], "rows_read long").write.format("delta").mode("append").save(counts_path)
        write_rows(batch, batch_id)
    # One file for each micro-batch, so that several batches are committed, as in the incident.
    query = (spark.readStream.schema(EVENTS).option("maxFilesPerTrigger", 1).json(args.input).writeStream.foreachBatch(writer)
             .option("checkpointLocation", args.checkpoint).trigger(availableNow=True).start())
    query.awaitTermination()
    after = spark.table(args.table)
    evidence = {"rows_before": before, "rows_after": after.count(), "rows_read": int(spark.read.format("delta").load(counts_path).agg({"rows_read": "sum"}).collect()[0][0] or 0),
                "distinct_event_ids": after.select("event_id").distinct().count(), "write": args.write, "query_id": str(query.id)}
    write_text(spark, json.dumps(evidence, sort_keys=True), args.evidence)
    print(json.dumps(evidence, sort_keys=True))


if __name__ == "__main__":
    main()
