"""Healix Chapter 16: nulls, dates and time zones (the chapter deliverable, part 1).

Reference copy for b1-hx-ch16-ex01 (spec v2), chapter Draft v2 Section 16.5.9.
Withheld from the learner edition until after the exercise. No Spark action, no
Python UDF, no collect; built-in functions only. Every null is handled by what it
means here: a stated default (telehealth), a count (open sessions) or a quarantine.
"""
from pyspark.sql import functions as F

SESSION_SCHEMA = "session_id STRING, facility_code STRING, channel STRING, started_at STRING, ended_at STRING"
FACILITY_SCHEMA = "facility_code STRING, facility_name STRING, timezone STRING"
PATTERN = "yyyy-MM-dd'T'HH:mm:ssXXX"
TELEHEALTH_ZONE = "Australia/Sydney"  # AMB-HX-86: a null clinic is telehealth, reported in Sydney time
SESSION_COLUMNS = ["session_id", "report_key", "channel", "started_utc", "ended_utc", "local_date", "utc_offset_min",
                   "duration_min"]
DAILY_COLUMNS = ["report_key", "local_date", "sessions", "ended", "open", "minutes"]


def _read(spark, path, schema):
    return (spark.read
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .schema(schema)
            .csv(path))


def read_sessions(spark, path):
    """Define the sessions read: header, enforceSchema=false, SESSION_SCHEMA (all strings), FAILFAST."""
    return _read(spark, path, SESSION_SCHEMA)


def read_facilities(spark, path):
    """Define the lookup read: header, enforceSchema=false, FACILITY_SCHEMA, FAILFAST."""
    return _read(spark, path, FACILITY_SCHEMA)


def parse_times(df):
    """Add started_utc and ended_utc: try_to_timestamp with the offset pattern (null, not an error, on a bad value)."""
    return (df
            .withColumn("started_utc", F.try_to_timestamp(F.col("started_at"), F.lit(PATTERN)))
            .withColumn("ended_utc", F.try_to_timestamp(F.col("ended_at"), F.lit(PATTERN))))


def split_quarantine(parsed, facilities):
    """Return (kept, quarantine): a left join to the lookup, then one reason per row, first rule wins."""
    joined = parsed.join(facilities, on="facility_code", how="left")
    reason = (F.when(F.col("started_at").isNull(), "missing_start")
              .when((F.col("started_at").isNotNull() & F.col("started_utc").isNull())
                    | (F.col("ended_at").isNotNull() & F.col("ended_utc").isNull()), "bad_time")
              .when(F.col("facility_code").isNotNull() & F.col("timezone").isNull(), "unknown_facility")
              .when(F.col("ended_utc") < F.col("started_utc"), "ends_before_start"))
    flagged = joined.withColumn("reason", reason)
    kept = flagged.filter(F.col("reason").isNull()).drop("reason")
    quarantine = flagged.filter(F.col("reason").isNotNull()).select("session_id", "reason")
    return kept, quarantine


def local_times(kept):
    """report_key, the local date and UTC offset in each row's own zone, and the elapsed duration."""
    tz = F.coalesce(F.col("timezone"), F.lit(TELEHEALTH_ZONE))
    return (kept
            .withColumn("report_key", F.coalesce(F.col("facility_code"), F.lit("TELEHEALTH")))
            .withColumn("local_start", F.from_utc_timestamp(F.col("started_utc"), tz))
            .withColumn("local_date", F.to_date(F.col("local_start")))
            .withColumn("utc_offset_min", F.expr("(unix_seconds(local_start) - unix_seconds(started_utc)) div 60"))
            .withColumn("duration_min", F.expr("(unix_seconds(ended_utc) - unix_seconds(started_utc)) div 60"))
            .select(*SESSION_COLUMNS))


def daily(sessions):
    """Sessions per report key and local day: sessions, ended, open and minutes (0 when nothing ended)."""
    return (sessions
            .groupBy("report_key", "local_date")
            .agg(F.count("*").alias("sessions"), F.count("ended_utc").alias("ended"),
                 F.coalesce(F.sum("duration_min"), F.lit(0)).alias("minutes"))
            .withColumn("open", F.col("sessions") - F.col("ended"))
            .select(*DAILY_COLUMNS))
