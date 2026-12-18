"""Chapter 22 module: three layers, a checked publication and the plan of a catch-up.

Reference module for b1-hx-ch22-ex01 (spec v2), chapter Section 22.5.10: twelve names.
No Spark action, no Python UDF, no collect, no write, no file access. Built-in functions only.
gold_gate, plan_runs and abandoned are plain Python and use no Spark.
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

from apply import FIELDS
from table import CLINIC_TZ

STAGES = ("bronze", "silver", "staging", "publish")
GOLD_COLUMNS = ["report_date", "facility_code", "status", "appointments"]
GOLD_SCHEMA = T.StructType([
    T.StructField("report_date", T.DateType()),
    T.StructField("facility_code", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("appointments", T.LongType()),
])
RUN_STATUSES = ("running", "succeeded", "failed")
_KNOWN_STATUSES = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")


def run_label(run_id):
    """The commit label of every commit a run makes (Section 22.5.6)."""
    return "run=" + run_id


def bronze_of(extract, batch_id):
    """Section 22.5.3: the extract's columns plus batch_id as a string literal."""
    return extract.withColumn("batch_id", F.lit(batch_id).cast("string"))


def batch_rows(bronze, batch_id):
    """The rows of one batch, the seven fields only, in the extract's schema."""
    return bronze.filter(F.col("batch_id") == F.lit(batch_id)).select(*FIELDS)


def daily_summary(silver):
    """Section 22.5.5: bookings per clinic-local report date, clinic and status; GOLD_COLUMNS in order."""
    local_date = F.to_date(F.from_utc_timestamp("scheduled_start_utc", CLINIC_TZ))
    return (silver.groupBy(local_date.alias("report_date"), "facility_code", "status")
            .agg(F.count(F.lit(1)).alias("appointments"))
            .select(*GOLD_COLUMNS))


def gold_checksum(df):
    """Section 22.5.5: the non-null sum of crc32('yyyy-MM-dd|facility|status|n') as bigint; a Column for agg."""
    _ = df  # the Column refers to df's columns by name
    line = F.concat_ws("|", F.date_format("report_date", "yyyy-MM-dd"), F.col("facility_code"), F.col("status"),
                       F.col("appointments").cast("string"))
    return F.coalesce(F.sum(F.crc32(line).cast("bigint")), F.lit(0).cast("bigint")).alias("gold_checksum")


def gold_gate(stats, expected_total):
    """Plain Python: the reasons the staged summary must not be published (Section 22.5.6), or []."""
    reasons = []
    if stats["rows"] == 0:
        reasons.append("rows=0")
    if stats["total"] != expected_total:
        reasons.append("total=%d expected %d" % (stats["total"], expected_total))
    if stats["null_keys"]:
        reasons.append("null keys=%d" % stats["null_keys"])
    if stats["distinct_keys"] != stats["rows"]:
        reasons.append("duplicate keys=%d" % (stats["rows"] - stats["distinct_keys"]))
    if stats["rows"] and stats["min_appointments"] is not None and stats["min_appointments"] <= 0:
        reasons.append("min appointments=%d" % stats["min_appointments"])
    for s in sorted(set(stats["statuses"] or []) - set(_KNOWN_STATUSES)):
        reasons.append("unknown status %s" % s)
    return reasons


def plan_runs(run_dates, manifests):
    """Plain Python (Section 22.5.8): one (run_date, action, run_id) per date; skip only a succeeded date."""
    plan = []
    for d in run_dates:
        mine = [m for m in manifests if m.get("run_date") == d]
        done = [m for m in mine if m.get("status") == "succeeded"]
        if done:
            plan.append((d, "SKIP", sorted(done, key=lambda m: m["attempt"])[-1]["run_id"]))
        else:
            plan.append((d, "RUN", "%s-%d" % (d, len(mine) + 1)))
    return plan


def abandoned(manifests):
    """Plain Python: a copy of each running manifest, marked failed (abandoned after its last stage)."""
    out = []
    for m in manifests:
        if m.get("status") == "running":
            c = dict(m)
            stages = c.get("stages_completed") or []
            c["status"] = "failed"
            c["failure"] = "abandoned after %s" % stages[-1] if stages else "abandoned before bronze"
            out.append(c)
    return out
