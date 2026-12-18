"""Chapter 30 reference module (Section 30.5.9): a crash in the middle of a batch, the restart and the replay.

Nine names. run_hourly is the only function that starts a query; log_facts, uncommitted, offset_watermark and
state_versions are plain Python. Imports Chapter 28's labs/ch28/streaming.py and Chapter 29's labs/ch29/eventtime.py
(found on sys.path; the application puts its own directory first, then labs/ch29 and labs/ch28), unchanged.
"""
import json
import os

from pyspark.errors import StreamingQueryException
from pyspark.sql import functions as F

from eventtime import deduplicated, hourly_counts
from streaming import event_stream

CRASH_BATCH = 6


class InjectedCrash(Exception):
    """The chapter's crash: raised inside foreachBatch after the sink has written."""


def crash_after_write(write, crash_batch=CRASH_BATCH):
    """A foreachBatch function: write(df, batch_id), then raise InjectedCrash when batch_id == crash_batch."""
    def run(batch_df, batch_id):
        write(batch_df, batch_id)
        if int(batch_id) == int(crash_batch):
            raise InjectedCrash(f"injected crash after the sink, batch {batch_id}")
    return run


def run_hourly(spark, incoming, checkpoint, write):
    """Chapter 29's query H on incoming/ with checkpoint and foreachBatch(write); availableNow, update mode.
    Returns (progress, error): recentProgress as a list, and the full text of a StreamingQueryException or None.
    It never raises that exception."""
    q = (hourly_counts(deduplicated(event_stream(spark, incoming))).writeStream.queryName("hourly")
         .outputMode("update").foreachBatch(write)
         .option("checkpointLocation", checkpoint).trigger(availableNow=True).start())
    error = None
    try:
        q.awaitTermination()
    except StreamingQueryException as exc:
        error = str(exc)
    finally:
        if q.isActive:
            q.stop()
    return list(q.recentProgress), error


def log_facts(rows):
    """(batch_ids, rows_per_batch, duplicate_keys) over collected update-log rows: the sorted distinct batch IDs, the
    row count of each, and len(keys) - len(set(keys)) over (batch_id, hour_start_utc, facility_code, status)."""
    keys = [(r["batch_id"], r["hour_start_utc"], r["facility_code"], r["status"]) for r in rows]
    ids = sorted(set(k[0] for k in keys))
    return ids, [sum(1 for k in keys if k[0] == i) for i in ids], len(keys) - len(set(keys))


def uncommitted(census):
    """The batch IDs in census["offsets"] and not in census["commits"], sorted."""
    return sorted(set(census["offsets"]) - set(census["commits"]))


def offset_watermark(checkpoint, batch_id):
    """batchWatermarkMs (int) from the JSON object on line 2 of offsets/<batch_id>."""
    with open(os.path.join(checkpoint, "offsets", str(batch_id)), encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    return int(json.loads(lines[1])["batchWatermarkMs"])


def state_versions(checkpoint):
    """{operator: sorted versions} from the <n>.delta file names in partition 0 of each operator ({} if no state)."""
    base = os.path.join(checkpoint, "state")
    out = {}
    if not os.path.isdir(base):
        return out
    for op in sorted((d for d in os.listdir(base) if d.isdigit()), key=int):
        part0 = os.path.join(base, op, "0")
        if os.path.isdir(part0):
            out[int(op)] = sorted(int(n[:-len(".delta")]) for n in os.listdir(part0)
                                  if n.endswith(".delta") and n[:-len(".delta")].isdigit())
    return out


def replay_report(live, replay):
    """Full outer join of two hourly tables on (hour_local, facility_code, status), live_events and replay_events
    (a missing side 0), keeping the rows where they differ."""
    keys = ["hour_local", "facility_code", "status"]
    a = live.select(*keys, F.col("events").alias("live_events"))
    b = replay.select(*keys, F.col("events").alias("replay_events"))
    return (a.join(b, keys, "full_outer")
             .select(*keys, F.coalesce("live_events", F.lit(0)).cast("bigint").alias("live_events"),
                     F.coalesce("replay_events", F.lit(0)).cast("bigint").alias("replay_events"))
             .where(F.col("live_events") != F.col("replay_events")))
