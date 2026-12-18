"""Chapter 19 reference module: land as text, classify every record, split on the classification.

Ten names (Section 19.5.9). No Spark action, no Python UDF, no collect: built-in functions only.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

FIELDS = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc",
          "status", "extracted_at_utc", "care_request_id", "rescheduled_from_appointment_id"]
RAW_SCHEMA = StructType([StructField(f, StringType()) for f in FIELDS]
                        + [StructField("_corrupt_record", StringType())])
READER_OPTIONS = {
    "header": "true",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
    "nullValue": "NULL",
    "emptyValue": "",
    "quote": '"',
    "ignoreLeadingWhiteSpace": "false",
    "ignoreTrailingWhiteSpace": "false",
    "timeZone": "UTC",
    "enableDateTimeParsingFallback": "false",
}
STATUSES = ("booked", "attended", "cancelled", "did_not_attend", "rescheduled")
RULE_VERSION = "hx-validate-1"
THRESHOLD_PCT = 5
TS = "yyyy-MM-dd'T'HH:mm:ssX"
OUT_COLS = ["appointment_id", "raw_record", "reason", "reasons", "rule_version"]


def check_header(path):
    """G0 in plain Python: None when the first line is the agreed header, else the first difference."""
    with open(path, "rb") as fh:
        first = fh.readline().decode("utf-8").rstrip("\n")
    got = first.split(",")
    for i in range(max(len(got), len(FIELDS))):
        if i >= len(got):
            return "header column %d missing, expected %s" % (i + 1, FIELDS[i])
        if i >= len(FIELDS):
            return "header column %d %s expected none" % (i + 1, got[i])
        if got[i] != FIELDS[i]:
            return "header column %d %s expected %s" % (i + 1, got[i], FIELDS[i])
    return None


def read_landing(spark, path):
    """Every field a string, plus the corrupt-record column. Defines the read; runs nothing."""
    return spark.read.schema(RAW_SCHEMA).options(**READER_OPTIONS).csv(path)


def split_records(parsed):
    """(included, excluded, rejected). Classify first, then filter on size(reasons): every record once."""
    ts = F.try_to_timestamp(F.col("scheduled_start_utc"), F.lit(TS))
    reasons = F.array_compact(F.array(
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_row")),
        F.when(ts.isNull(), F.lit("invalid_timestamp")),
        F.when(F.col("status").isNull() | ~F.col("status").isin(*STATUSES), F.lit("invalid_status")),
        F.when(F.col("facility_code").isNull() | (F.trim("facility_code") == ""), F.lit("missing_facility_code")),
    ))
    raw_record = F.coalesce(F.col("_corrupt_record"),
                            F.concat_ws(",", *[F.coalesce(F.col(f), F.lit("")) for f in FIELDS]))
    classified = parsed.withColumn("reasons", reasons).withColumn("raw_record", raw_record)
    rejected = (classified.filter(F.size("reasons") > 0)
                .select("appointment_id", "raw_record", F.get("reasons", 0).alias("reason"), "reasons",
                        F.lit(RULE_VERSION).alias("rule_version")))
    passing = classified.filter(F.size("reasons") == 0).select(*FIELDS, "raw_record")
    firsts = passing.dropDuplicates(FIELDS)
    dups = passing.exceptAll(firsts)

    def outcome(df, reason):
        return df.select("appointment_id", "raw_record", F.lit(reason).alias("reason"),
                         F.array(F.lit(reason)).alias("reasons"), F.lit(RULE_VERSION).alias("rule_version"))

    excluded = outcome(dups, "duplicate_exact").union(
        outcome(firsts.filter(F.col("facility_code") == "HX-TEST"), "test_facility"))
    included = (firsts.filter(F.col("facility_code") != "HX-TEST")
                .select(*[F.try_to_timestamp(F.col(f), F.lit(TS)).alias(f)
                          if f in ("scheduled_start_utc", "extracted_at_utc") else F.col(f) for f in FIELDS]))
    return included, excluded, rejected


def gate(input_records, counts, a3):
    """Plain Python: the reasons the gate is closed (empty = open). counts: included, excluded, rejected, by_reason;
    a3: (rows, distinct ids, nulls by column...)."""
    closed = []
    if input_records != counts["included"] + counts["excluded"] + counts["rejected"]:
        closed.append("R1")
    if a3["rows"] != a3["distinct_ids"]:
        closed.append("K1")
    for col in ("appointment_id", "facility_code", "scheduled_start_utc", "status", "extracted_at_utc"):
        if a3["nulls"][col]:
            closed.append("N1 %s" % col)
            break
    if counts["rejected"] * 100 > THRESHOLD_PCT * input_records:
        closed.append("threshold %d of %d" % (counts["rejected"], input_records))
    return closed
