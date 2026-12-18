"""Chapter 26 module: four layouts of one month, the reports read from them, and two plain-Python counters.

Reference module for b1-hx-ch26-ex01 (spec v2), chapter Section 26.5.9: thirteen names.
No Spark action, no write, no Python UDF: the four writer functions return a configured DataFrameWriter and the
application calls .parquet(path). census and cached_rdds are plain Python and use no Spark.
"""
import os

from pyspark.sql import functions as F

from apply import STATE_SCHEMA

CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
RECORDS_CAP = 150
# STATE_SCHEMA (Chapter 20) is a DDL string; the fine layout's schema is its fields, then event_date DATE.
FINE_SCHEMA = STATE_SCHEMA + ", event_date DATE"


def with_event_date(df):
    """df with event_date = to_date(scheduled_start_utc) (the session time zone is UTC)."""
    return df.withColumn("event_date", F.to_date("scheduled_start_utc"))


def daily_writer(day):
    """One night's append, one directory per clinic."""
    return day.write.mode("append").partitionBy("facility_code")


def compact_writer(df):
    """All of a clinic's rows in one task, written to a new path with overwrite."""
    return df.repartition("facility_code").write.mode("overwrite").partitionBy("facility_code")


def fine_writer(df):
    """One task per (event_date, facility_code) cell, one directory per cell."""
    return (df.repartition("event_date", "facility_code").write.mode("overwrite")
            .partitionBy("event_date", "facility_code"))


def capped_writer(df, cap):
    """As compact_writer, with at most cap records per file."""
    return (df.repartition("facility_code").write.mode("overwrite").partitionBy("facility_code")
            .option("maxRecordsPerFile", cap))


def totals(df):
    """Per clinic: rows = count(*), seq_sum = sum(source_sequence). The driver adds the rows up."""
    return df.groupBy("facility_code").agg(F.count("*").alias("rows"), F.sum("source_sequence").alias("seq_sum"))


def clinic_status_report(df):
    """Grouped by facility_code and status; appointments = count(*). No ordering."""
    return df.groupBy("facility_code", "status").agg(F.count("*").alias("appointments"))


def date_report(df):
    """Grouped by to_date(scheduled_start_utc) as event_date; appointments = count(*). No ordering."""
    return df.groupBy(F.to_date("scheduled_start_utc").alias("event_date")).agg(F.count("*").alias("appointments"))


def census(root):
    """{directory relative to root ("" for root): part files in it} for every directory holding at least one.

    A part file is a regular file whose name starts "part-" and ends ".parquet"; _SUCCESS, .crc and hidden files
    are never counted. A missing root raises ValueError.
    """
    if not os.path.isdir(root):
        raise ValueError("no such directory: %s" % root)
    out = {}
    for path, _dirs, files in os.walk(root):
        n = sum(1 for f in files if f.startswith("part-") and f.endswith(".parquet")
                and os.path.isfile(os.path.join(path, f)) and not os.path.islink(os.path.join(path, f)))
        if n:
            rel = os.path.relpath(path, root)
            out["" if rel == "." else rel.replace(os.sep, "/")] = n
    return out


def _int(entry, key):
    if not isinstance(entry, dict) or key not in entry:
        raise ValueError("storage entry missing %s: %r" % (key, entry))
    value = entry[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("storage entry %s not an integer: %r" % (key, value))
    return value


def cached_rdds(storage):
    """[(id, numCachedPartitions, numPartitions)] from the parsed /storage/rdd response (a list)."""
    if not isinstance(storage, list):
        raise ValueError("storage response is not a list: %r" % (type(storage).__name__,))
    return [(_int(e, "id"), _int(e, "numCachedPartitions"), _int(e, "numPartitions")) for e in storage]
