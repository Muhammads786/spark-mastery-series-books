"""The job's transformations: Chapter 29's hourly_counts, copied unchanged, and first_delivery (Section 31.5.9)."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from healix_pipeline.contract import CLINIC_ZONE


def first_delivery(events):
    """For each event_id, the row with the smallest emitted_at_utc (row_number() over event_id by emitted_at_utc)."""
    w = Window.partitionBy("event_id").orderBy(F.col("emitted_at_utc"))
    return events.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


def hourly_counts(events):
    """Count per one-hour window of event_time_utc, clinic and status; hour_local = the window start in the
    clinic's zone. Works on a streaming and a batch DataFrame."""
    zone = F.create_map(*[F.lit(x) for kv in CLINIC_ZONE.items() for x in kv])
    w = F.window("event_time_utc", "1 hour")
    return (events.groupBy(w.alias("w"), "facility_code", "status")
            .agg(F.count(F.lit(1)).alias("events"))
            .select(F.col("w.start").alias("hour_start_utc"),
                    F.date_format(F.from_utc_timestamp(F.col("w.start"), zone[F.col("facility_code")]),
                                  "yyyy-MM-dd HH:mm").alias("hour_local"),
                    "facility_code", "status", "events"))
