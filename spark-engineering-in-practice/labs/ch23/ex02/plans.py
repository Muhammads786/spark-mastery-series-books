"""Chapter 23 module: two ways to the same weekly report, and the facts behind them.

Starter module for b1-hx-ch23-ex02 (spec v2): the colleague's version of the ex01 module.
No Spark action, no Python UDF, no write. Built-in functions only. The last four names are
plain Python and do not use Spark at all.
"""
import os
import re

from pyspark.sql import functions as F
from pyspark.sql import types as T

from apply import FIELDS, STATE_SCHEMA

WEEK = ("2026-03-16", "2026-03-22")
CLINIC_SCHEMA = T.StructType([T.StructField("facility_code", T.StringType()),
                              T.StructField("facility_name", T.StringType()),
                              T.StructField("timezone", T.StringType())])
# STATE_SCHEMA (Chapter 20) is a DDL string; the layout schema is its fields, then report_date DATE.
LAYOUT_SCHEMA = STATE_SCHEMA + ", report_date DATE"
REPORT_COLUMNS = ["report_date", "facility_code", "facility_name", "status", "appointments"]


def with_report_date(extract, clinics):
    """The inner join on facility_code, plus the clinic-local report_date."""
    return (extract.join(clinics, "facility_code")
            .withColumn("report_date", F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone")))))


def layout_of(extract, clinics):
    """The layout's rows: FIELDS + report_date, in that order."""
    return extract.withColumn("report_date", F.to_date("scheduled_start_utc")).select(*FIELDS, "report_date")


def weekly_report(df, start, end):
    """Rows with report_date in [start, end], grouped by the first four REPORT_COLUMNS. No ordering."""
    return (df.where(F.col("report_date").between(F.lit(start).cast("date"), F.lit(end).cast("date")))
            .groupBy(*REPORT_COLUMNS[:4]).agg(F.count("*").alias("appointments"))
            .select(*REPORT_COLUMNS))


_BLOCK = re.compile(r"^\((\d+)\) (.*?)\s*(\[codegen id : \d+\])?\s*$")
_SCAN_FIELDS = (("location", "Location: "), ("partition_filters", "PartitionFilters: "),
                ("pushed_filters", "PushedFilters: "), ("read_schema", "ReadSchema: "))


def plan_facts(text):
    """Plain Python over one formatted plan (explain(mode="formatted"))."""
    blocks, current = [], None
    for line in text.splitlines():
        m = _BLOCK.match(line)
        if m:
            current = {"name": m.group(2).strip(), "lines": []}
            blocks.append(current)
        elif current is not None:
            current["lines"].append(line)
    scans = []
    for b in blocks:
        if b["name"].startswith("Scan "):
            scan = {"format": b["name"][5:].strip()}
            for key, label in _SCAN_FIELDS:
                scan[key] = next((ln[len(label):] for ln in b["lines"] if ln.startswith(label)), None)
            scans.append(scan)
    hash_exchanges = sum(1 for b in blocks if b["name"] == "Exchange"
                         and any(ln.startswith("Arguments: hashpartitioning(") for ln in b["lines"]))
    return {"recognised": "== Physical Plan ==" in text and bool(blocks),
            "adaptive": "AdaptiveSparkPlan" in text,
            "nodes": [b["name"] for b in blocks],
            "scans": scans,
            "joins": [b["name"] for b in blocks if b["name"].endswith("Join")],
            "broadcast_exchanges": sum(1 for b in blocks if b["name"] == "BroadcastExchange"),
            "hash_exchanges": hash_exchanges}


_INT = re.compile(r"^\d{1,3}(,\d{3})*$|^\d+$")


def metric_int(value):
    """'1,280' -> 1280; anything other than digits with optional thousands commas raises ValueError."""
    if not isinstance(value, str) or not _INT.match(value):
        raise ValueError("metric value not an integer: %r" % (value,))
    return int(value.replace(",", ""))


def execution_for(executions, job_ids):
    """The one execution whose successJobIds contains every ID in job_ids, else None."""
    want = set(job_ids)
    if not want:
        return None
    found = [e for e in executions if want <= set(e.get("successJobIds") or [])]
    return found[0] if len(found) == 1 else None


def layout_census(path):
    """{report_date=... directory: sorted *.parquet names, "_other": [other entries]}; {} for a missing path."""
    if not os.path.isdir(path):
        return {}
    out = {"_other": []}
    for name in sorted(os.listdir(path)):
        full = os.path.join(path, name)
        if name.startswith("report_date=") and os.path.isdir(full):
            out[name] = sorted(f for f in os.listdir(full) if f.endswith(".parquet"))
        elif name == "_SUCCESS" or name.startswith("."):
            continue
        else:
            out["_other"].append(name)
    return out
