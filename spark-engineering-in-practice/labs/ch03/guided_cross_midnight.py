# labs/ch03/guided_cross_midnight.py
# Scratch copy of healix_daily_attendance.py for Chapter 3 Part 4 guided practice:
# S9, S10 and S11 deleted (nothing is written); G1-G5 added after S8.
# Chapter 3: daily appointment records by facility-local report date (b1-hx-ch03-ex01 spec v4).
# Run from the workspace root:
#   python labs/ch03/healix_daily_attendance.py            normal run
#   python labs/ch03/healix_daily_attendance.py --empty    empty-extract run
# Synthetic data only; not clinically validated.

# S1 Imports and constants
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

DATA_DIR = "data/healix/ch03/"
OUTPUT_ROOT = "output/ch03/"
EXTRACT = DATA_DIR + "appointments_extract.csv"
EXTRACT_EMPTY = DATA_DIR + "appointments_extract_empty.csv"
FACILITIES = DATA_DIR + "facilities.csv"
OUTPUT_DIR = OUTPUT_ROOT + "attendance_daily/"
OUTPUT_DIR_EMPTY = OUTPUT_ROOT + "attendance_daily_empty/"
VALID_STATUSES = ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
VALID_TIMEZONES = {"Australia/Sydney"}
USAGE = f"usage: python {sys.argv[0]} [--empty]"

# Expected answer (chapter table; independently derived without Spark).
# (report_date_facility_local, facility_code, appointment_records, attended, cancelled,
#  did_not_attend, rescheduled, still_booked)
EXPECTED = [
    (date(2026, 3, 2), "HX-BLK", 2, 1, 0, 1, 0, 0),
    (date(2026, 3, 2), "HX-CBD", 2, 1, 1, 0, 0, 0),
    (date(2026, 3, 2), "HX-PAR", 2, 1, 0, 0, 1, 0),
    (date(2026, 3, 3), "HX-BLK", 2, 1, 1, 0, 0, 0),
    (date(2026, 3, 3), "HX-CBD", 2, 1, 0, 1, 0, 0),
    (date(2026, 3, 3), "HX-PAR", 2, 1, 0, 0, 0, 1),
    (date(2026, 3, 4), "HX-BLK", 2, 1, 0, 0, 1, 0),
    (date(2026, 3, 4), "HX-CBD", 2, 1, 1, 0, 0, 0),
    (date(2026, 3, 4), "HX-PAR", 2, 0, 0, 1, 0, 1),
    (date(2026, 3, 5), "HX-BLK", 2, 1, 0, 0, 0, 1),
    (date(2026, 3, 5), "HX-CBD", 2, 0, 0, 0, 1, 1),
    (date(2026, 3, 5), "HX-PAR", 2, 1, 1, 0, 0, 0),
]
CROSS_MIDNIGHT = {"A3-001": date(2026, 3, 2), "A3-011": date(2026, 3, 3), "A3-015": date(2026, 3, 4)}
METRICS = ["appointment_records", "attended", "cancelled", "did_not_attend", "rescheduled", "still_booked"]
EXPECTED_TYPES = [("report_date_facility_local", "date"), ("facility_code", "string")] + [
    (m, "bigint") for m in METRICS
]

# S2 Argument handling (before Spark starts)
args = sys.argv[1:]
if args == []:
    mode = "normal"
elif args == ["--empty"]:
    mode = "empty"
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)
extract_path = EXTRACT if mode == "normal" else EXTRACT_EMPTY
output_dir = OUTPUT_DIR if mode == "normal" else OUTPUT_DIR_EMPTY

# S3 Schemas (parse instructions only; no rule relies on nullability)
extract_schema = StructType([
    StructField("appointment_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("facility_code", StringType()),
    StructField("scheduled_start_utc", TimestampType()),
    StructField("status", StringType()),
    StructField("extracted_at_utc", TimestampType()),
])
facilities_schema = StructType([
    StructField("facility_code", StringType()),
    StructField("facility_name", StringType()),
    StructField("timezone", StringType()),
])


class VerificationFailed(Exception):
    pass


def report(cid, bad_rows):
    """Named read-check line; returns True on PASS."""
    print(f"CHECK {cid} PASS" if bad_rows == 0 else f"CHECK {cid} FAIL ({bad_rows} rows)")
    return bad_rows == 0


# S4 Session (UTC session time zone is a required assumption of S8)
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("healix-ch03-daily-attendance")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
try:
    # S5 Read (explicit reader options; parsing does not depend on the session zone)
    def read_csv(path, schema):
        return (
            spark.read
            .option("header", "true")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
            .option("timeZone", "UTC")
            .option("mode", "PERMISSIVE")
            .option("enableDateTimeParsingFallback", "false")
            .schema(schema)
            .csv(path)
        )

    appointments = read_csv(extract_path, extract_schema)
    facilities = read_csv(FACILITIES, facilities_schema)
    appointments.printSchema()
    appointments.show(5, truncate=False)
    input_rows = appointments.count()
    facility_rows = facilities.count()
    print(f"input rows: {input_rows}")
    print(f"facilities: {facility_rows}")

    # S6 Read checks (all evaluated, then fail before any write)
    col = F.col
    read_results = [
        report("R1", appointments.filter(col("appointment_id").isNull()).count()),
        report("R2", input_rows - appointments.select("appointment_id").distinct().count()),
        report("R3", appointments.filter(col("facility_code").isNull()).count()),
        report("R4", appointments.filter(col("scheduled_start_utc").isNull()).count()),
        report("R5", appointments.filter(col("status").isNull()).count()),
        report("R6", appointments.filter(col("status").isNotNull() & ~col("status").isin(VALID_STATUSES)).count()),
        report("F1", facilities.filter(col("facility_code").isNull()).count()),
        report("F2", facility_rows - facilities.select("facility_code").distinct().count()),
        report("F3", facilities.filter(col("timezone").isNull() | ~col("timezone").isin(sorted(VALID_TIMEZONES))).count()),
    ]
    if not all(read_results):
        raise VerificationFailed("read checks failed; nothing written")
    print("READ OK")

    # S7 Join and cardinality
    joined = appointments.join(facilities, on="facility_code", how="inner")
    joined_rows = joined.count()
    joined_ids = joined.select("appointment_id").distinct().count()
    j_results = [
        report("J1", abs(joined_rows - input_rows)),
        report("J2", abs(joined_ids - input_rows)),
    ]
    if not all(j_results):
        raise VerificationFailed("join cardinality checks failed; nothing written")

    # S8 Derive report date (zone from the joined timezone column)
    dated = joined.withColumn(
        "report_date_facility_local",
        F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))),
    )
    cross_rows = (
        dated.filter(col("appointment_id").isin(sorted(CROSS_MIDNIGHT)))
        .select(
            "appointment_id",
            "scheduled_start_utc",
            F.to_date("scheduled_start_utc").alias("utc_date"),
            "report_date_facility_local",
        )
        .orderBy("appointment_id")
    )
    cross_rows.show(truncate=False)

    # G1
    g1 = dated.withColumn("utc_date", F.to_date("scheduled_start_utc"))
    g1.select("appointment_id", "facility_code", "scheduled_start_utc", "utc_date",
              "report_date_facility_local").orderBy("appointment_id").show(24, truncate=False)

    # G2
    g2 = g1.filter(F.col("utc_date") != F.col("report_date_facility_local")).orderBy("appointment_id")
    g2.select("appointment_id", "facility_code", "scheduled_start_utc", "utc_date",
              "report_date_facility_local").show(truncate=False)

    # G3
    g2_ids = [r["appointment_id"] for r in g2.collect()]
    assert len(g2_ids) == 3, g2_ids
    assert g2_ids == sorted(CROSS_MIDNIGHT), g2_ids

    # G4
    not_next_day = g2.filter(
        ~(F.col("report_date_facility_local") == F.date_add(F.col("utc_date"), 1))
    ).count()
    assert not_next_day == 0, not_next_day

    # G5
    print("GUIDED OK (cross-midnight)")
finally:
    spark.stop()
