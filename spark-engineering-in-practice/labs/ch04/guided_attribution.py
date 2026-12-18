# labs/ch04/guided_attribution.py
# Scratch copy of healix_changed_requirements.py for Chapter 4 Part 4 guided practice:
# S1-S10 kept unchanged (including S10 attribution); S11-S13 deleted (no write of any kind); G1-G5 added.
# Chapter 4: changed requirements - cancellations, missing facility, rescheduling
# (b1-hx-ch04-ex01 spec v2.1).
# Run from the workspace root:
#   python labs/ch04/healix_changed_requirements.py            normal run
#   python labs/ch04/healix_changed_requirements.py --empty    empty-extract run
# Synthetic data only; not clinically validated. Late cancellation is not computed (AMB-HX-01).

# S1 Imports and constants
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType
from pyspark.errors import AnalysisException

DATA_DIR = "data/healix/ch04/"
EXTRACT = DATA_DIR + "appointments_extract_v2.csv"
EXTRACT_EMPTY = DATA_DIR + "appointments_extract_v2_empty.csv"
FACILITIES = DATA_DIR + "facilities.csv"
OUTPUT_ROOT = "output/ch04"
DAILY_DIR = f"{OUTPUT_ROOT}/facility_daily/"
REJECTED_DIR = f"{OUTPUT_ROOT}/rejected/"
DAILY_DIR_EMPTY = f"{OUTPUT_ROOT}/facility_daily_empty/"
REJECTED_DIR_EMPTY = f"{OUTPUT_ROOT}/rejected_empty/"
VALID_STATUSES = ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
VALID_TIMEZONES = {"Australia/Sydney"}
REJECT_REASON = "missing_facility_code"
USAGE = f"usage: python {sys.argv[0]} [--empty]"
INPUT_COLUMNS = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status",
                 "extracted_at_utc", "care_request_id", "rescheduled_from_appointment_id"]
DAILY_COLUMNS = ["report_date_facility_local", "facility_code", "appointment_records",
                 "attributed_care_requests", "reschedule_events", "attended", "cancelled",
                 "did_not_attend", "rescheduled", "still_booked"]

# Expected facility_daily (chapter table; independently derived without Spark).
EXPECTED_DAILY = [
    (date(2026, 3, 2), "HX-BLK", 4, 1, 2, 1, 0, 0, 3, 0),
    (date(2026, 3, 2), "HX-CBD", 2, 1, 1, 0, 1, 0, 1, 0),
    (date(2026, 3, 2), "HX-PAR", 2, 1, 1, 0, 0, 1, 1, 0),
    (date(2026, 3, 3), "HX-BLK", 3, 3, 1, 2, 1, 0, 0, 0),
    (date(2026, 3, 3), "HX-CBD", 2, 2, 0, 0, 0, 1, 1, 0),
    (date(2026, 3, 3), "HX-PAR", 2, 2, 0, 1, 0, 0, 0, 1),
    (date(2026, 3, 4), "HX-BLK", 2, 2, 0, 1, 0, 0, 0, 1),
    (date(2026, 3, 4), "HX-CBD", 2, 2, 0, 1, 1, 0, 0, 0),
    (date(2026, 3, 4), "HX-PAR", 3, 2, 1, 1, 1, 0, 1, 0),
    (date(2026, 3, 5), "HX-BLK", 2, 2, 0, 1, 0, 0, 0, 1),
    (date(2026, 3, 5), "HX-CBD", 2, 2, 0, 0, 0, 0, 1, 1),
    (date(2026, 3, 5), "HX-PAR", 1, 1, 0, 1, 0, 0, 0, 0),
]
EXPECTED_FALLBACKS = {
    ("CR-005", "A4-010", "successor_quarantined"),
    ("CR-020", "A4-026", "no_successor_observed"),
}
# Expected rejected rows: (appointment_id, facility_code as read, reject_reason)
EXPECTED_REJECTED = [
    ("A4-028", None, REJECT_REASON),
    ("A4-029", "", REJECT_REASON),
    ("A4-030", "", REJECT_REASON),
]
# Expected source-token sets for R8 (normal extract)
EXPECTED_NULL_FACILITY = {"A4-028"}
EXPECTED_EMPTY_FACILITY = {"A4-029", "A4-030"}

# S2 Arguments (before Spark starts)
args = sys.argv[1:]
if args == []:
    mode = "normal"
elif args == ["--empty"]:
    mode = "empty"
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)
extract_path = EXTRACT if mode == "normal" else EXTRACT_EMPTY
daily_dir = DAILY_DIR if mode == "normal" else DAILY_DIR_EMPTY
rejected_dir = REJECTED_DIR if mode == "normal" else REJECTED_DIR_EMPTY

# S3 Schemas
extract_schema = StructType([
    StructField("appointment_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("facility_code", StringType()),
    StructField("scheduled_start_utc", TimestampType()),
    StructField("status", StringType()),
    StructField("extracted_at_utc", TimestampType()),
    StructField("care_request_id", StringType()),
    StructField("rescheduled_from_appointment_id", StringType()),
])
facilities_schema = StructType([
    StructField("facility_code", StringType()),
    StructField("facility_name", StringType()),
    StructField("timezone", StringType()),
])


class VerificationFailed(Exception):
    pass


def report(cid, bad_rows):
    """Named read/join check line; returns True on PASS."""
    print(f"CHECK {cid} PASS" if bad_rows == 0 else f"CHECK {cid} FAIL ({bad_rows} rows)")
    return bad_rows == 0


# S4 Session (UTC session time zone is a required assumption of S9)
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("healix-ch04-changed-requirements")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
try:
    col = F.col

    # S5 Read (Chapter 3 timestamp options plus the null/empty-string token options)
    def read_csv(path, schema):
        return (
            spark.read
            .option("header", "true")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
            .option("timeZone", "UTC")
            .option("mode", "PERMISSIVE")
            .option("enableDateTimeParsingFallback", "false")
            .option("nullValue", "NULL")
            .option("emptyValue", "")
            .option("quote", '"')
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
            .schema(schema)
            .csv(path)
        )

    appointments = read_csv(extract_path, extract_schema)
    facilities = read_csv(FACILITIES, facilities_schema)
    appointments.printSchema()
    facilities.printSchema()
    appointments.show(5, truncate=False)
    input_rows = appointments.count()
    facility_rows = facilities.count()
    print(f"input rows: {input_rows}")
    print(f"facilities: {facility_rows}")

    # S6 Read checks (full input, before the split; all evaluated, then raise)
    null_fac = {r["appointment_id"] for r in appointments.filter(col("facility_code").isNull()).collect()}
    empty_fac = {r["appointment_id"] for r in appointments.filter(col("facility_code") == "").collect()}
    other_blank = appointments.filter(
        col("facility_code").isNotNull() & (col("facility_code") != "") & (F.trim(col("facility_code")) == "")
    ).count()
    want_null = EXPECTED_NULL_FACILITY if mode == "normal" else set()
    want_empty = EXPECTED_EMPTY_FACILITY if mode == "normal" else set()
    r8_bad = len(null_fac ^ want_null) + len(empty_fac ^ want_empty) + other_blank
    appointments.filter(col("appointment_id").isin("A4-028", "A4-029", "A4-030")).select(
        "appointment_id", "facility_code",
        col("facility_code").isNull().alias("facility_code_is_null"),
        F.length("facility_code").alias("facility_code_length"),
    ).orderBy("appointment_id").show(truncate=False)
    read_results = [
        report("R1", appointments.filter(col("appointment_id").isNull()).count()),
        report("R2", input_rows - appointments.select("appointment_id").distinct().count()),
        report("R4", appointments.filter(col("scheduled_start_utc").isNull()).count()),
        report("R5", appointments.filter(col("status").isNull()).count()),
        report("R6", appointments.filter(col("status").isNotNull() & ~col("status").isin(VALID_STATUSES)).count()),
        report("R7", appointments.filter(col("care_request_id").isNull() | (F.trim(col("care_request_id")) == "")).count()),
        report("R8", r8_bad),
        report("F1", facilities.filter(col("facility_code").isNull()).count()),
        report("F2", facility_rows - facilities.select("facility_code").distinct().count()),
        report("F3", facilities.filter(col("timezone").isNull() | ~col("timezone").isin(sorted(VALID_TIMEZONES))).count()),
    ]
    if not all(read_results):
        raise VerificationFailed("read checks failed; nothing written")
    print("READ OK")

    # S7 Normalised key + split (facility_code itself is never modified)
    keyed = appointments.withColumn(
        "facility_key",
        F.when(F.trim(col("facility_code")) == "", F.lit(None)).otherwise(F.trim(col("facility_code"))),
    )
    rejected = (
        keyed.filter(col("facility_key").isNull())
        .select(*INPUT_COLUMNS, F.lit(REJECT_REASON).alias("reject_reason"))
        .orderBy("appointment_id")
    )
    accepted_candidates = keyed.filter(col("facility_key").isNotNull())
    candidate_rows = accepted_candidates.count()
    rejected_rows = rejected.count()
    print(f"accepted_candidates: {candidate_rows}")
    print(f"rejected: {rejected_rows}")

    # S8 Join + cardinality (unknown non-empty code fails J1 before any write)
    lookup = facilities.select(col("facility_code").alias("lookup_code"), "facility_name", "timezone")
    joined = (
        accepted_candidates.join(lookup, accepted_candidates["facility_key"] == lookup["lookup_code"], "inner")
        .drop("facility_code", "facility_key")
        .withColumnRenamed("lookup_code", "facility_code")
    )
    accepted_rows = joined.count()
    joined_ids = joined.select("appointment_id").distinct().count()
    j1_ok = accepted_rows == candidate_rows
    j2_ok = joined_ids == candidate_rows
    print("CHECK J1 PASS" if j1_ok else f"CHECK J1 FAIL (joined {accepted_rows} != accepted_candidates {candidate_rows})")
    print("CHECK J2 PASS" if j2_ok else f"CHECK J2 FAIL (joined distinct appointment_id {joined_ids} != accepted_candidates {candidate_rows})")
    j_results = [j1_ok, j2_ok]
    if not all(j_results):
        raise VerificationFailed("join cardinality checks failed; nothing written")

    # S9 Report date (A1; zone from the joined timezone column)
    dated = joined.withColumn(
        "report_date_facility_local",
        F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))),
    )

    # S10 Attribution: one winning row per care request
    rank_window = Window.partitionBy("care_request_id").orderBy(
        F.when(col("status") == "rescheduled", 1).otherwise(0).asc(),
        col("scheduled_start_utc").desc(),
        col("appointment_id").asc(),
    )
    # A fallback is flagged successor_quarantined only when a rejected row of the same care
    # request has a populated predecessor link naming an accepted appointment of that request.
    rejected_links = (
        rejected.filter(F.trim(col("rescheduled_from_appointment_id")) != "")
        .select("care_request_id", F.trim(col("rescheduled_from_appointment_id")).alias("linked_id"))
    )
    accepted_ids = dated.select("care_request_id", col("appointment_id").alias("linked_id"))
    quarantined_successor = (
        rejected_links.join(accepted_ids, ["care_request_id", "linked_id"], "inner")
        .select("care_request_id").distinct().withColumn("successor_rejected", F.lit(True))
    )
    winners = (
        dated.withColumn("rank_in_request", F.row_number().over(rank_window))
        .filter(col("rank_in_request") == 1)
        .drop("rank_in_request")
        .withColumn(
            "attribution_basis",
            F.when(col("status") != "rescheduled", F.lit("latest_non_rescheduled"))
            .otherwise(F.lit("fallback_latest_accepted")),
        )
        .join(quarantined_successor, "care_request_id", "left")
        .withColumn(
            "attribution_flag",
            F.when(col("attribution_basis") == "latest_non_rescheduled", F.lit(None).cast("string"))
            .when(col("successor_rejected"), F.lit("successor_quarantined"))
            .otherwise(F.lit("no_successor_observed")),
        )
        .drop("successor_rejected")
    )
    winner_count = winners.count()
    print(f"attributed care requests: {winner_count}")
    fallbacks = winners.filter(col("attribution_basis") == "fallback_latest_accepted").orderBy("care_request_id")
    fallbacks.select(
        "care_request_id", "appointment_id", "report_date_facility_local", "facility_code",
        "attribution_basis", "attribution_flag",
    ).show(truncate=False)

    # G1
    cr001 = dated.filter(col("care_request_id") == "CR-001").orderBy("scheduled_start_utc")
    cr001.select("appointment_id", "status", "rescheduled_from_appointment_id",
                 "report_date_facility_local", "facility_code").show(truncate=False)

    # G2
    assert cr001.count() == 3
    assert cr001.filter(F.trim(col("rescheduled_from_appointment_id")) != "").count() == 2
    assert cr001.select("care_request_id").distinct().count() == 1

    # G3
    def winner(cr):
        rows = winners.filter(col("care_request_id") == cr).collect()
        assert len(rows) == 1, (cr, rows)
        r = rows[0]
        return (r["appointment_id"], r["report_date_facility_local"], r["facility_code"],
                r["attribution_basis"], r["attribution_flag"])

    assert winner("CR-001") == ("A4-003", date(2026, 3, 2), "HX-BLK", "latest_non_rescheduled", None)

    # G4
    assert winner("CR-004")[:3] == ("A4-009", date(2026, 3, 3), "HX-BLK")
    assert winner("CR-005") == ("A4-010", date(2026, 3, 3), "HX-CBD", "fallback_latest_accepted",
                                "successor_quarantined")

    # G5
    print("GUIDED OK (attribution)")
finally:
    spark.stop()
