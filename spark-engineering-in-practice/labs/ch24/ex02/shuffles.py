"""Chapter 24 module: one question ("the latest appointment per patient") in three forms, and the
plain-Python reducers of the monitoring REST API's job and stage objects.

Starter module for b1-hx-ch24-ex02 (spec v1): the colleague's version of the ex01 module.
No Spark action, no Python UDF, no write. Built-in functions only. The last four names are plain
Python and do not use Spark at all.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

REPORT_COLUMNS = ["patient_id", "appointments", "last_appointment_id", "last_start_utc", "last_status",
                  "last_facility_code"]
FOLLOW_UP = ("cancelled", "did_not_attend")
_LAST = (("appointment_id", "last_appointment_id"), ("scheduled_start_utc", "last_start_utc"),
         ("status", "last_status"), ("facility_code", "last_facility_code"))


def latest_by_window(extract):
    """count(*) over the patient; row_number by start desc, then id desc; keep row 1."""
    by_patient = Window.partitionBy("patient_id")
    ordered = by_patient.orderBy(F.col("scheduled_start_utc").desc(), F.col("appointment_id").desc())
    return (extract.withColumn("appointments", F.count("*").over(by_patient))
            .withColumn("_rn", F.row_number().over(ordered))
            .where(F.col("_rn") == 1)
            .select("patient_id", "appointments", *[F.col(a).alias(b) for a, b in _LAST]))


def latest_by_aggregate(extract):
    """One groupBy: count(*) and max(struct(start, id, status, clinic))."""
    return (extract.groupBy("patient_id")
            .agg(F.count("*").alias("appointments"), F.max("appointment_id").alias("last_appointment_id"),
                 F.max("scheduled_start_utc").alias("last_start_utc"), F.max("status").alias("last_status"),
                 F.max("facility_code").alias("last_facility_code"))
            .select(*REPORT_COLUMNS))


def _latest_starts(extract):
    """Per patient: count(*) and max(start), the key renamed so the join back is not a self-join on one column."""
    return (extract.groupBy("patient_id")
            .agg(F.count("*").alias("appointments"), F.max("scheduled_start_utc").alias("last_start_utc"))
            .withColumnRenamed("patient_id", "_patient_id"))


def _at_latest(extract, latest):
    return extract.join(latest, (F.col("patient_id") == F.col("_patient_id"))
                        & (F.col("scheduled_start_utc") == F.col("last_start_utc")))


def latest_by_join(extract):
    """The patient's count and latest start, joined back on patient_id and start. No hint."""
    return (_at_latest(extract, _latest_starts(extract))
            .select("patient_id", "appointments", *[F.col(a).alias(b) for a, b in _LAST if a != "scheduled_start_utc"],
                    "last_start_utc")
            .select(*REPORT_COLUMNS))


def latest_ties(extract):
    """Groups of more than one row at a patient's latest start: patient_id, scheduled_start_utc, appointments."""
    return (_at_latest(extract, _latest_starts(extract).drop("appointments"))
            .groupBy("patient_id", "scheduled_start_utc")
            .agg(F.count("*").alias("appointments"))
            .where(F.col("appointments") > 1))


def followups(rows):
    """(n, cancelled, did_not_attend) over the report rows whose last_status is in FOLLOW_UP."""
    c = sum(1 for r in rows if r["last_status"] == "cancelled")
    d = sum(1 for r in rows if r["last_status"] == "did_not_attend")
    return (c + d, c, d)


def _int(obj, key):
    if not isinstance(obj, dict) or key not in obj:
        raise ValueError("missing %s" % key)
    v = obj[key]
    if isinstance(v, bool) or not isinstance(v, int):
        raise ValueError("%s is not an int: %r" % (key, v))
    return v


def job_stages(job):
    """The /jobs/<id> object's stageIds as a sorted list of int."""
    if not isinstance(job, dict) or not isinstance(job.get("stageIds"), list):
        raise ValueError("missing stageIds")
    for s in job["stageIds"]:
        if isinstance(s, bool) or not isinstance(s, int):
            raise ValueError("stageIds contains a non-integer: %r" % (s,))
    return sorted(job["stageIds"])


_TOTALS = ("inputRecords", "shuffleWriteRecords", "shuffleReadRecords", "shuffleWriteBytes", "shuffleReadBytes",
          "memoryBytesSpilled", "diskBytesSpilled", "executorRunTime")


def stage_totals(attempts):
    """stages, sorted tasks, and the sums of _TOTALS over a list of stage-attempt objects."""
    out = {"stages": len(attempts), "tasks": sorted(_int(a, "numTasks") for a in attempts)}
    for key in _TOTALS:
        out[key] = sum(_int(a, key) for a in attempts)
    return out


def conserved(attempts):
    """True when the shuffle records written equal the shuffle records read over attempts."""
    return (sum(_int(a, "shuffleWriteRecords") for a in attempts)
            == sum(_int(a, "shuffleReadRecords") for a in attempts))
