"""Chapter 20 module: apply one night's extract to the current state, idempotently.

Reference module for b1-hx-ch20-ex01 (spec v3), chapter Section 20.5.10: fourteen names.
No Spark action, no Python UDF, no collect, no write. Built-in functions only.
"""
from pyspark.sql import functions as F

FIELDS = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence",
          "extracted_at_utc"]
HEADER = ",".join(FIELDS)
STATE_SCHEMA = ("appointment_id STRING, patient_id STRING, facility_code STRING, scheduled_start_utc TIMESTAMP, "
                "status STRING, source_sequence BIGINT, extracted_at_utc TIMESTAMP")
READER_OPTIONS = {
    "header": "true",
    "enforceSchema": "false",
    "mode": "FAILFAST",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ssX",
    "timeZone": "UTC",
    "enableDateTimeParsingFallback": "false",
}
OUTCOMES = ("inserted", "updated", "unchanged", "stale", "conflict")
LOG_COLUMNS = ["batch_id", "rows_in", "inserted", "updated", "unchanged", "stale", "conflict", "state_rows",
               "state_checksum"]
LOG_SCHEMA = ", ".join(["batch_id STRING"] + ["%s BIGINT" % c for c in LOG_COLUMNS[1:]])
LOG_WRITE_OPTIONS = {"partitionOverwriteMode": "dynamic"}

def check_header(path):
    """G0 in plain Python: None when the first line equals HEADER, otherwise the first difference."""
    with open(path, "rb") as fh:
        first = fh.readline().decode("utf-8").rstrip("\n")
    got = first.split(",") if first else []
    for i, want in enumerate(FIELDS, start=1):
        if i > len(got):
            return "%s header column %d missing, expected %s" % (path, i, want)
        if got[i - 1] != want:
            return "%s header column %d %s expected %s" % (path, i, got[i - 1], want)
    if len(got) > len(FIELDS):
        return "%s header column %d %s expected none" % (path, len(FIELDS) + 1, got[len(FIELDS)])
    return None


def read_extract(spark, path):
    """The strict read of one file. It defines; it does not run."""
    return spark.read.schema(STATE_SCHEMA).options(**READER_OPTIONS).csv(path)


def classify(current, delta):
    """Every extract record once, with its outcome (Section 20.5.5): the seven columns plus outcome."""
    d, c = delta.alias("d"), current.alias("c")
    same = F.lit(True)
    for f in FIELDS[1:]:
        same = same & F.col("d." + f).eqNullSafe(F.col("c." + f))
    outcome = (F.when(F.col("c.appointment_id").isNull(), "inserted")
               .when(F.col("d.source_sequence") > F.col("c.source_sequence"), "updated")
               .when(F.col("d.source_sequence") < F.col("c.source_sequence"), "stale")
               .when(same, "unchanged")
               .otherwise("conflict"))
    return (d.join(c, F.col("d.appointment_id") == F.col("c.appointment_id"), "left")
            .select(*[F.col("d." + f).alias(f) for f in FIELDS], outcome.alias("outcome")))


def next_state(current, classified):
    """The current rows not being replaced, plus the inserted and updated records, in FIELDS order."""
    winners = classified.filter(F.col("outcome").isin("inserted", "updated")).select(*FIELDS)
    return (current.join(winners.select("appointment_id"), "appointment_id", "left_anti")
            .select(*FIELDS).unionByName(winners))


def checksum(df):
    """Sum of crc32 of each row's canonical line; 0 for an empty frame. One row, one column; no action."""
    line = F.concat_ws("|", "appointment_id", "patient_id", "facility_code",
                       F.unix_seconds("scheduled_start_utc").cast("string"), "status",
                       F.col("source_sequence").cast("string"),
                       F.unix_seconds("extracted_at_utc").cast("string"))
    return df.select(F.coalesce(F.sum(F.crc32(line)), F.lit(0)).alias("checksum"))


def gate(prev_rows, a2, counts, a4):
    """The reasons the batch's gate is closed, or []. a2: rows, distinct, null_id, null_sequence; counts: the
    five outcomes plus conflict_ids; a4: rows, distinct."""
    reasons = []
    if a2["distinct"] != a2["rows"] or a2["null_id"] or a2["null_sequence"]:
        reasons.append("K2")
    if a2["rows"] != sum(counts[o] for o in OUTCOMES):
        reasons.append("R1")
    if counts["conflict"]:
        reasons.append("conflict %d (%s)" % (counts["conflict"], ", ".join(counts.get("conflict_ids", ()))))
    if a4["rows"] != a4["distinct"]:
        reasons.append("K1")
    if a4["rows"] != prev_rows + counts["inserted"]:
        reasons.append("R4")
    return reasons
