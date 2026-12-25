"""Book 2, Chapter 17, platform lab b2-ch17: an events stream with a checkpoint and an idempotent write (draft v0.11, not run).

    stream_events.py --input <events folder> --table <catalog.schema.table> --checkpoint <folder> --evidence <folder>
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from delta.tables import DeltaTable


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)

EVENTS = "event_id string, appointment_id string, facility_code string, event_type string, event_time timestamp"


def main(argv=None):
    parser = argparse.ArgumentParser(description="Events stream into Delta")
    for name in ("--input", "--table", "--checkpoint", "--evidence"):
        parser.add_argument(name, required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch17-stream").getOrCreate()
    spark.sql("CREATE TABLE IF NOT EXISTS %s (event_id STRING, appointment_id STRING, facility_code STRING, "
              "event_type STRING, event_time TIMESTAMP)" % args.table)
    before = spark.table(args.table).count()
    target = args.table
    # Rows read by this run, counted in each micro-batch and kept in a small Delta table next to the events table.
    # On serverless compute the progress records of recentProgress carry numInputRows = null (24 December 2026), and
    # foreachBatch can run in its own session there, so neither progress nor a Python variable can give this number.
    counts_path = args.checkpoint.rstrip("/") + "_rows_read"
    spark.createDataFrame([], "rows_read long").write.format("delta").mode("overwrite").save(counts_path)

    def write_batch(batch, batch_id):
        """Insert each event_id once, so a file delivered twice or read twice adds no row."""
        n = batch.count()
        batch.sparkSession.createDataFrame([(n,)], "rows_read long").write.format("delta").mode("append").save(counts_path)
        # MERGE through the Delta table API on the batch's own session and DataFrame. A temporary view made from the
        # batch is not a safe source on serverless compute (Spark Connect), where the batch can run in its own session.
        source = batch.dropDuplicates(["event_id"])
        (DeltaTable.forName(source.sparkSession, target).alias("t")
         .merge(source.alias("n"), "t.event_id = n.event_id")
         .whenNotMatchedInsertAll().execute())

    query = (spark.readStream.schema(EVENTS).json(args.input).writeStream.foreachBatch(write_batch)
             .option("checkpointLocation", args.checkpoint).trigger(availableNow=True).start())
    query.awaitTermination()
    rows_read = int(spark.read.format("delta").load(counts_path).agg({"rows_read": "sum"}).collect()[0][0] or 0)
    after = spark.table(args.table)
    evidence = {"rows_before": before, "rows_after": after.count(), "rows_read_from_files": rows_read,
                "distinct_event_ids": after.select("event_id").distinct().count(),
                "copies_of_E001": after.where(F.col("event_id") == "E001").count(), "query_id": str(query.id)}
    write_text(spark, json.dumps(evidence, sort_keys=True), args.evidence)
    print(json.dumps(evidence, sort_keys=True))

if __name__ == "__main__":
    main()
