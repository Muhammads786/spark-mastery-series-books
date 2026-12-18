"""The data contract of the Healix outbox files, copied unchanged (not imported) into the package (Section 31.5.1).

EVENT_SCHEMA, EVENT_KEYS and check_lines are Chapter 28's (labs/ch28/streaming.py); CLINIC_ZONE and
check_redeliveries are Chapter 29's (labs/ch29/eventtime.py). check_lines and check_redeliveries are plain Python.
"""
import json
import pathlib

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
