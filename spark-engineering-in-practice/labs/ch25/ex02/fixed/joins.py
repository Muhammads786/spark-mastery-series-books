"""Fixed module for b1-hx-ch25-ex02 (spec v2): by_salting replicates the register over the appointments' salts, 0..salts-1.

No Spark action, no Python UDF, no write; built-in functions only. join_stage and task_reads are plain Python
over parsed REST JSON and do not use Spark.
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

HOT_KEY = "P25-0000"
SALTS = 4
PATIENT_SCHEMA = T.StructType([T.StructField("patient_id", T.StringType()),
                               T.StructField("sms_consent", T.StringType()),
                               T.StructField("home_facility_code", T.StringType())])
REPORT_COLUMNS = ["facility_code", "sms_consent", "appointments"]


def consent_report(joined):
    """Grouped by facility_code and sms_consent; appointments = count(*). No ordering."""
    return (joined.groupBy("facility_code", "sms_consent").agg(F.count("*").alias("appointments"))
            .select(*REPORT_COLUMNS))


def by_merge(appointments, patients):
    """The inner equi-join on patient_id with patients.hint("merge"), then consent_report."""
    return consent_report(appointments.join(patients.hint("merge"), "patient_id"))


def by_broadcast(appointments, patients):
    """The same join with broadcast(patients), then consent_report."""
    return consent_report(appointments.join(F.broadcast(patients), "patient_id"))


def by_isolating(appointments, patients, hot):
    """The hot key's appointments joined by broadcast to its register row; the rest by sort-merge; union."""
    cols = ["patient_id", "facility_code", "sms_consent"]
    hot_branch = (appointments.where(F.col("patient_id") == hot)
                  .join(F.broadcast(patients.where(F.col("patient_id") == hot)), "patient_id").select(*cols))
    rest_branch = (appointments.where(F.col("patient_id") != hot)
                   .join(patients.where(F.col("patient_id") != hot).hint("merge"), "patient_id").select(*cols))
    return consent_report(hot_branch.unionByName(rest_branch))


def by_salting(appointments, patients, salts):
    """Appointments salted pmod(source_sequence, salts); the register replicated over salts 0..salts-1."""
    salted = appointments.withColumn("salt", F.pmod(F.col("source_sequence"), F.lit(salts)))
    copies = patients.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(salts - 1))))
    return consent_report(salted.join(copies.hint("merge"), ["patient_id", "salt"]))


def orphans(appointments, patients):
    """Appointments with no register row: left_anti on patient_id; appointment_id, patient_id."""
    return appointments.join(patients, "patient_id", "left_anti").select("appointment_id", "patient_id")


def key_counts(appointments):
    """Rows per patient_id."""
    return appointments.groupBy("patient_id").agg(F.count("*").alias("rows"))


def _int(obj, key):
    if key not in obj:
        raise ValueError("missing %s" % key)
    value = obj[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("%s not an integer: %r" % (key, value))
    return value


def join_stage(attempts):
    """The one stage attempt that both reads and writes shuffle records; None when there is none or more."""
    hits = [a for a in attempts if _int(a, "shuffleReadRecords") > 0 and _int(a, "shuffleWriteRecords") > 0]
    return hits[0] if len(hits) == 1 else None


def task_reads(tasks):
    """Sorted taskMetrics.shuffleReadMetrics.recordsRead of the SUCCESS tasks of a parsed taskList."""
    out = []
    for t in tasks:
        if t.get("status") != "SUCCESS":
            continue
        metrics = (t.get("taskMetrics") or {}).get("shuffleReadMetrics")
        if not isinstance(metrics, dict):
            raise ValueError("task %s has no shuffleReadMetrics" % t.get("taskId"))
        out.append(_int(metrics, "recordsRead"))
    return sorted(out)
