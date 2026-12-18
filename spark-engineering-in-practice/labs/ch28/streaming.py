"""Chapter 28 reference module (Section 28.5.9): the streaming pieces of the Healix status stream.

Ten names. No Spark action and no query start (event_stream returns a streaming DataFrame; the application starts
the queries). No Python UDF. check_lines, drop_file, checkpoint_census and batch_facts are plain Python.
"""
import json
import os
import pathlib

from pyspark.sql import functions as F
from pyspark.sql import types as T

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("appointment_id", T.StringType()),
    T.StructField("facility_code", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("event_time_utc", T.TimestampType()),
    T.StructField("source_sequence", T.LongType()),
    T.StructField("emitted_at_utc", T.TimestampType()),
])
EVENT_KEYS = tuple(f.name for f in EVENT_SCHEMA.fields)


def check_lines(path):
    """(line_number, unknown_keys, missing_keys) for every line whose keys are not exactly EVENT_KEYS in order.
    A line that is not a JSON object raises ValueError."""
    bad = []
    text = pathlib.Path(path).read_text(encoding="utf-8")
    for i, line in enumerate(text.splitlines(), 1):
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError("%s line %d is not JSON: %s" % (path, i, exc))
        if not isinstance(obj, dict):
            raise ValueError("%s line %d is not a JSON object" % (path, i))
        keys = list(obj)
        if tuple(keys) != EVENT_KEYS:
            bad.append((i, sorted(set(keys) - set(EVENT_KEYS)), sorted(set(EVENT_KEYS) - set(keys))))
    return bad


def drop_file(src, incoming, mtime):
    """Copy src to incoming/.<name>.tmp, set its modification time, rename it to incoming/<name>; the final path."""
    name = os.path.basename(src)
    tmp = os.path.join(incoming, "." + name + ".tmp")
    final = os.path.join(incoming, name)
    with open(src, "rb") as fin, open(tmp, "wb") as fout:
        fout.write(fin.read())
    os.utime(tmp, (mtime, mtime))
    os.replace(tmp, final)
    return final


def event_stream(spark, incoming):
    """The file source of Section 28.5.2: explicit schema, one file per micro-batch."""
    return (spark.readStream
            .schema(EVENT_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
            .json(incoming))


def current_status(events):
    """Each appointment's latest event: max of (event time, source_sequence, status, clinic). Batch or stream."""
    latest = F.max(F.struct("event_time_utc", "source_sequence", "status", "facility_code"))
    return (events.groupBy("appointment_id").agg(latest.alias("l"))
            .select("appointment_id", "l.facility_code", "l.status", "l.event_time_utc", "l.source_sequence"))


def status_counts(current):
    """current grouped by clinic and status: appointments = count(lit(1))."""
    return current.groupBy("facility_code", "status").agg(F.count(F.lit(1)).alias("appointments"))


def write_current(out):
    """The foreachBatch function: overwrite current/, then counts/ computed from current/ as written."""
    def write(batch_df, batch_id):
        spark = batch_df.sparkSession
        batch_df.write.mode("overwrite").parquet(f"{out}/current")
        status_counts(spark.read.parquet(f"{out}/current")).write.mode("overwrite").parquet(f"{out}/counts")
    return write


def _int_names(d):
    if not os.path.isdir(d):
        return []
    return sorted(int(n) for n in os.listdir(d) if n.isdigit() and os.path.isfile(os.path.join(d, n)))


def checkpoint_census(checkpoint):
    """The checkpoint's batch files, distinct source paths and state partition directories (plain Python)."""
    sources = os.path.join(checkpoint, "sources", "0")
    paths = set()
    for n in _int_names(sources):
        with open(os.path.join(sources, str(n)), encoding="utf-8") as fh:
            for line in fh.read().splitlines()[1:]:
                if line.strip():
                    paths.add(json.loads(line)["path"])
    state = os.path.join(checkpoint, "state", "0")
    parts = None
    if os.path.isdir(os.path.join(checkpoint, "state")):
        parts = sorted(int(n) for n in os.listdir(state) if n.isdigit()
                       and os.path.isdir(os.path.join(state, n))) if os.path.isdir(state) else []
    return {"offsets": _int_names(os.path.join(checkpoint, "offsets")),
            "commits": _int_names(os.path.join(checkpoint, "commits")),
            "sources": _int_names(sources), "paths": len(paths), "state": parts}


def batch_facts(progress):
    """(batchId, numInputRows, numRowsTotal) per progress entry with a batchId; numRowsTotal of the first state
    operator, or None. A missing field raises ValueError."""
    out = []
    for p in progress:
        if "batchId" not in p:
            continue
        if "numInputRows" not in p:
            raise ValueError("batch %s has no numInputRows" % p["batchId"])
        ops = p.get("stateOperators") or []
        if ops and "numRowsTotal" not in ops[0]:
            raise ValueError("batch %s state operator has no numRowsTotal" % p["batchId"])
        out.append((p["batchId"], p["numInputRows"], ops[0]["numRowsTotal"] if ops else None))
    return out
