"""Chapter 29 reference module (Section 29.5.9): event time, the watermark, deduplication and the late-drop report.

Ten names. No Spark action outside write_updates's function and no query start. No Python UDF. check_redeliveries,
watermark_facts and state_census are plain Python. The application imports Chapter 28's streaming.py for the file
source, the schema, the contract and the checkpoint census.
"""
import json
import os
import pathlib

from pyspark.sql import Window
from pyspark.sql import functions as F

WATERMARK = "2 hours"
CLINIC_ZONE = {"HX-BLK": "Australia/Sydney", "HX-CBD": "Australia/Sydney", "HX-PAR": "Australia/Sydney"}


def check_redeliveries(paths):
    """(redelivered_lines, conflicts): every line whose event_id was seen before is compared, field by field except
    emitted_at_utc, with its first line; a conflict is (path, line_number, event_id, [fields], first_path)."""
    first, redelivered, conflicts = {}, 0, []
    for path in paths:
        for i, line in enumerate(pathlib.Path(path).read_text(encoding="utf-8").splitlines(), 1):
            obj = json.loads(line)
            eid = obj.get("event_id")
            if eid not in first:
                first[eid] = (path, obj)
                continue
            redelivered += 1
            fpath, fobj = first[eid]
            diff = sorted(k for k in set(obj) | set(fobj) if k != "emitted_at_utc" and obj.get(k) != fobj.get(k))
            if diff:
                conflicts.append((path, i, eid, diff, fpath))
    return redelivered, conflicts


def deduplicated(events, delay=WATERMARK):
    """Section 29.5.3 / 29.5.5: the watermark on event time, then one row per (event_id, event_time_utc)."""
    return (events.withWatermark("event_time_utc", delay)
                  .dropDuplicates(["event_id", "event_time_utc"]))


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


def write_updates(out):
    """The foreachBatch function: each non-empty batch is kept in window_updates/, partitioned by batch_id."""
    def write(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        (batch_df.withColumn("batch_id", F.lit(batch_id)).write.mode("append").partitionBy("batch_id")
         .parquet(f"{out}/window_updates"))
    return write


def hourly_table(updates):
    """Each (hour, clinic, status) key's row from its highest batch_id: update mode rows are running totals."""
    latest = Window.partitionBy("hour_start_utc", "facility_code", "status").orderBy(F.col("batch_id").desc())
    return (updates.withColumn("r", F.row_number().over(latest))
                   .where(F.col("r") == 1)
                   .select("hour_start_utc", "hour_local", "facility_code", "status", "events"))


def drop_report(batch_counts, stream_counts):
    """The rows where the batch recompute and the stream differ: not_counted = batch_events - stream_events."""
    keys = ["hour_local", "facility_code", "status"]
    b = batch_counts.select(*keys, F.col("events").alias("batch_events"))
    s = stream_counts.select(*keys, F.col("events").alias("stream_events"))
    return (b.join(s, keys, "full")
             .na.fill(0, ["batch_events", "stream_events"])
             .withColumn("not_counted", F.col("batch_events") - F.col("stream_events"))
             .where(F.col("not_counted") != 0))


def watermark_facts(progress):
    """(batchId, numInputRows, watermark, dropped) per progress entry with a batchId; watermark from
    eventTime.watermark or None; dropped = Σ numRowsDroppedByWatermark over stateOperators (the field missing from
    every operator raises ValueError)."""
    out = []
    for p in progress:
        if "batchId" not in p:
            continue
        if "numInputRows" not in p:
            raise ValueError("batch %s has no numInputRows" % p["batchId"])
        ops = p.get("stateOperators") or []
        have = [o["numRowsDroppedByWatermark"] for o in ops if "numRowsDroppedByWatermark" in o]
        if not have:
            raise ValueError("batch %s: numRowsDroppedByWatermark missing from every state operator" % p["batchId"])
        out.append((p["batchId"], p["numInputRows"], (p.get("eventTime") or {}).get("watermark"), sum(have)))
    return out


def state_census(checkpoint):
    """{operator: [partitions]} for the integer-named directories under state/, or None without state/."""
    state = os.path.join(checkpoint, "state")
    if not os.path.isdir(state):
        return None
    out = {}
    for op in sorted((n for n in os.listdir(state) if n.isdigit() and os.path.isdir(os.path.join(state, n))), key=int):
        d = os.path.join(state, op)
        out[int(op)] = sorted(int(n) for n in os.listdir(d) if n.isdigit() and os.path.isdir(os.path.join(d, n)))
    return out
