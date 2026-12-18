"""Healix Chapter 15: the windows (the chapter deliverable, part 1).

Reference copy for b1-hx-ch15-ex01 (spec v3), chapter Draft v2 Section 15.5.8.
Withheld from the learner edition until after the exercise. No Spark action, no
Python UDF, and money is never cast to a float.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

STATUS_SCHEMA = ("appointment_id STRING, status STRING, status_changed_at_utc TIMESTAMP, source_sequence BIGINT, "
                 "source_system STRING")
WTD_COLUMNS = ["facility_key", "visit_date", "visits", "net", "wtd_visits", "wtd_net", "day_rank"]


def read_status_history(spark, path):
    """Define the history read: header, enforceSchema=false, STATUS_SCHEMA, FAILFAST, the timestamp format."""
    return (spark.read
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
            .schema(STATUS_SCHEMA)
            .csv(path))


def split_missing_time(history):
    """Return (timed, missing): rows with a time, and the rest with reason missing_status_time."""
    timed = history.filter(F.col("status_changed_at_utc").isNotNull())
    missing = (history.filter(F.col("status_changed_at_utc").isNull())
               .withColumn("reason", F.lit("missing_status_time")))
    return timed, missing


def dedupe(timed):
    """Collapse exact duplicate rows (all columns) before the tie check."""
    return timed.dropDuplicates()


def latest_status(deduped):
    """Return (current, rejected): the newest row per appointment by a total order; contradictions rejected."""
    w = Window.partitionBy("appointment_id").orderBy(
        F.col("status_changed_at_utc").desc(), F.col("source_sequence").desc())
    ranked = deduped.withColumn("rk", F.rank().over(w))
    top = ranked.filter(F.col("rk") == 1)
    conflicts = (top.groupBy("appointment_id")
                 .agg(F.countDistinct("status").alias("statuses"))
                 .filter(F.col("statuses") > 1))
    rejected = conflicts.select("appointment_id", F.lit("unresolvable_tie").alias("reason"))
    current = (top.join(conflicts, on="appointment_id", how="left_anti")
               .select("appointment_id", "status", "status_changed_at_utc", "source_sequence"))
    return current, rejected


def week_to_date(derived):
    """Billable visits per clinic and day, with running totals (explicit frame) and the day rank."""
    daily = (derived
             .filter(F.col("is_billable"))
             .groupBy("facility_key", "visit_date")
             .agg(F.count(F.lit(1)).alias("visits"), F.sum("net_fee").alias("net")))
    running = (Window.partitionBy("facility_key").orderBy("visit_date")
               .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    by_net = Window.partitionBy("facility_key").orderBy(F.col("net").desc())
    return (daily
            .withColumn("wtd_visits", F.sum("visits").over(running))
            .withColumn("wtd_net", F.sum("net").over(running))
            .withColumn("day_rank", F.dense_rank().over(by_net))
            .select(*WTD_COLUMNS))
