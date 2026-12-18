"""Chapter 21 module: one Delta table, MERGE by the rule, the history and a way back.

Reference module for b1-hx-ch21-ex01 (spec v3), chapter Section 21.5.11: thirteen names.
No Spark action, no Python UDF, no collect, no write, no execute(). Built-in functions only.
"""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from apply import FIELDS, STATE_SCHEMA

CLINIC_TZ = "Australia/Sydney"
OUTCOMES = ("duplicate", "superseded", "inserted", "updated", "unchanged", "stale", "conflict")
MERGE_CONDITION = "s.source_sequence > t.source_sequence"
CHANGE_COLUMNS = ["version", "operation", "label", "report_date", "facility_code", "status", "old_count", "new_count"]
CHANGE_SCHEMA = ("version BIGINT, operation STRING, label STRING, report_date DATE, facility_code STRING, "
                 "status STRING, old_count BIGINT, new_count BIGINT")


def create_builder(spark, path):
    """Section 21.5.3: the table at path, created once, empty, with Chapter 20's schema. Not executed."""
    schema = spark.createDataFrame([], STATE_SCHEMA).schema       # no action: an empty DataFrame's schema
    return DeltaTable.createIfNotExists(spark).location(path).addColumns(schema)


def prepare(delta):
    """Section 21.5.4: every distinct line once, with copies and in_extract (null = the line to keep)."""
    w = Window.partitionBy("appointment_id")
    lines = delta.groupBy(*FIELDS).agg(F.count("*").alias("copies"))
    lines = lines.withColumn("top", F.max("source_sequence").over(w))
    lines = lines.withColumn("at_top", F.sum((F.col("source_sequence") == F.col("top")).cast("int")).over(w))
    in_extract = (F.when(F.col("source_sequence") < F.col("top"), "superseded")
                  .when(F.col("at_top") > 1, "conflict"))
    return lines.withColumn("in_extract", in_extract).drop("top", "at_top")


def latest_of(prepared):
    """One line per booking: the lines prepare kept, in FIELDS order."""
    return prepared.filter(F.col("in_extract").isNull()).select(*FIELDS)


def merge_builder(table, latest):
    """Section 21.5.5: the rule in one statement. Not executed."""
    return (table.alias("t")
            .merge(latest.alias("s"), "t.appointment_id = s.appointment_id")
            .whenMatchedUpdateAll(condition=MERGE_CONDITION)
            .whenNotMatchedInsertAll())


def summary(df):
    """Bookings per report date (the clinic's local date), clinic and status."""
    report_date = F.to_date(F.from_utc_timestamp("scheduled_start_utc", CLINIC_TZ))
    return df.groupBy(report_date.alias("report_date"), "facility_code", "status").agg(F.count("*").alias("n"))


def summary_changes(before, after, version, operation, label):
    """Section 21.5.8: the summary cells a commit changed, in CHANGE_COLUMNS order."""
    keys = ["report_date", "facility_code", "status"]
    j = (summary(before).withColumnRenamed("n", "old_count")
         .join(summary(after).withColumnRenamed("n", "new_count"), keys, "full"))
    old, new = F.coalesce("old_count", F.lit(0)), F.coalesce("new_count", F.lit(0))
    return j.filter(old != new).select(
        F.lit(version).cast("bigint").alias("version"), F.lit(operation).alias("operation"),
        F.lit(label).alias("label"), *keys, old.cast("bigint").alias("old_count"), new.cast("bigint").alias("new_count"))


def gate(a2, counts):
    """Plain Python, before any commit: the reasons the gate is closed (K2, R1, conflict), or []."""
    reasons = []
    if a2["null_id"] or a2["null_sequence"]:
        reasons.append("K2")
    if a2["rows"] != sum(counts[o] for o in OUTCOMES):
        reasons.append("R1")
    if counts["conflict"]:
        reasons.append("conflict %d (%s)" % (counts["conflict"], ", ".join(counts.get("conflict_ids", []))))
    return reasons


def post_commit(prev_version, prev_rows, counts, a5, a6):
    """Plain Python, after a commit: the reasons it is not what the classification predicted (M2, K1, R4), or []."""
    reasons = []
    metrics = a5["operationMetrics"] or {}
    want = [("version", a5["version"], prev_version + 1), ("operation", a5["operation"], "MERGE"),
            ("numTargetRowsInserted", int(metrics.get("numTargetRowsInserted", -1)), counts["inserted"]),
            ("numTargetRowsUpdated", int(metrics.get("numTargetRowsUpdated", -1)), counts["updated"]),
            ("numTargetRowsDeleted", int(metrics.get("numTargetRowsDeleted", -1)), 0)]
    for field, got, expected in want:
        if got != expected:
            reasons.append("M2 %s=%s expected %s" % (field, got, expected))
    if a6["rows"] != a6["distinct"]:
        reasons.append("K1")
    if a6["rows"] != prev_rows + counts["inserted"]:
        reasons.append("R4")
    return reasons
