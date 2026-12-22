"""Book 2, Chapter 30, platform lab b2-ch30: the events stream of Chapter 17, used here to lose a checkpoint (draft v0.11, not run).

    stream_events.py --input <events folder> --table <catalog.schema.table> --checkpoint <folder> --evidence <folder>
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def write_text(spark, text, path):
    spark.createDataFrame([(text,)], "value string").coalesce(1).write.mode("overwrite").text(path)

EVENTS = "event_id string, appointment_id string, facility_code string, event_type string, event_time timestamp"


def main(argv=None):
    parser = argparse.ArgumentParser(description="Events stream into Delta")
    for name in ("--input", "--table", "--checkpoint", "--evidence"):
        parser.add_argument(name, required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.appName("b2-ch30-stream").getOrCreate()
    spark.sql("CREATE TABLE IF NOT EXISTS %s (event_id STRING, appointment_id STRING, facility_code STRING, "
              "event_type STRING, event_time TIMESTAMP)" % args.table)
    before = spark.table(args.table).count()
    target = args.table

    def write_batch(batch, batch_id):
        """Insert each event_id once, so a file delivered twice or read twice adds no row."""
        batch.dropDuplicates(["event_id"]).createOrReplaceTempView("new_events")
        batch.sparkSession.sql("MERGE INTO %s AS t USING new_events AS n ON t.event_id = n.event_id "
                               "WHEN NOT MATCHED THEN INSERT *" % target)

    query = (spark.readStream.schema(EVENTS).json(args.input).writeStream.foreachBatch(write_batch)
             .option("checkpointLocation", args.checkpoint).trigger(availableNow=True).start())
    query.awaitTermination()
    rows_read = sum(p["numInputRows"] for p in query.recentProgress)
    after = spark.table(args.table)
    evidence = {"rows_before": before, "rows_after": after.count(), "rows_read_from_files": rows_read,
                "distinct_event_ids": after.select("event_id").distinct().count(),
                "copies_of_E001": after.where(F.col("event_id") == "E001").count(), "query_id": str(query.id)}
    write_text(spark, json.dumps(evidence, sort_keys=True), args.evidence)
    print(json.dumps(evidence, sort_keys=True))

if __name__ == "__main__":
    main()
