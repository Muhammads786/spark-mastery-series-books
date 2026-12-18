# labs/ch03/ex02_fix.py
# Reference solution, b1-hx-ch03-ex02 spec v3: report date fixed (A1), checks restored,
# misdated rows (a) and the daily comparison (b) printed in every mode.
#   python labs/ch03/ex02_fix.py                normal
#   python labs/ch03/ex02_fix.py --empty        empty extract
#   python labs/ch03/ex02_fix.py --mutation     mutated extract; prints only, writes nothing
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
OUTPUT_DIR = OUTPUT_ROOT + "ex02/fixed_normal/"
OUTPUT_DIR_EMPTY = OUTPUT_ROOT + "ex02/fixed_empty/"
EXTRACT_MUTATED = OUTPUT_ROOT + "ex02_mutation/appointments_extract_mutated.csv"
VALID_STATUSES = ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
VALID_TIMEZONES = {"Australia/Sydney"}
USAGE = f"usage: python {sys.argv[0]} [--empty | --mutation]"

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
elif args == ["--mutation"]:
    mode = "mutation"
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)
extract_path = {"normal": EXTRACT, "empty": EXTRACT_EMPTY, "mutation": EXTRACT_MUTATED}[mode]
output_dir = {"normal": OUTPUT_DIR, "empty": OUTPUT_DIR_EMPTY, "mutation": None}[mode]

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


def compare_daily(utc_daily, local_daily):
    """Compare a daily count by UTC date with a daily count by facility-local date.

    utc_daily:   columns report_date, facility_code, records_by_utc_date
    local_daily: columns report_date, facility_code, records_by_facility_local
    Full outer join on (report_date, facility_code) so a key present in either table appears;
    a missing side is filled with 0; difference = records_by_facility_local - records_by_utc_date.
    Ordered by report_date, facility_code.
    """
    joined = utc_daily.join(local_daily, on=["report_date", "facility_code"], how="full_outer")
    return (
        joined.select(
            "report_date",
            "facility_code",
            F.coalesce(F.col("records_by_utc_date"), F.lit(0)).cast("long").alias("records_by_utc_date"),
            F.coalesce(F.col("records_by_facility_local"), F.lit(0)).cast("long").alias("records_by_facility_local"),
        )
        .withColumn("difference", (F.col("records_by_facility_local") - F.col("records_by_utc_date")).cast("long"))
        .orderBy("report_date", "facility_code")
    )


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

    # (a) Misdated rows: UTC date differs from the facility-local report date
    with_utc = dated.withColumn("utc_date", F.to_date("scheduled_start_utc"))
    misdated = (
        with_utc.filter(F.col("utc_date") != F.col("report_date_facility_local"))
        .select("appointment_id", "facility_code", "scheduled_start_utc", "utc_date", "report_date_facility_local")
        .orderBy("appointment_id")
    )
    print("(a) misdated rows")
    misdated.show(truncate=False)

    # (b) Daily comparison with the supplied helper
    utc_daily = with_utc.groupBy(F.col("utc_date").alias("report_date"), "facility_code").agg(
        F.count("*").alias("records_by_utc_date"))
    local_daily = dated.groupBy(F.col("report_date_facility_local").alias("report_date"), "facility_code").agg(
        F.count("*").alias("records_by_facility_local"))
    comparison = compare_daily(utc_daily, local_daily)
    print("(b) daily comparison")
    comparison.show(truncate=False)
    print("(b) rows: %d; sum|difference| = %d" % (
        comparison.count(),
        comparison.agg(F.coalesce(F.sum(F.abs("difference")), F.lit(0))).collect()[0][0]))

    # S9 Aggregate
    def status_count(status, name):
        return F.sum(F.when(col("status") == status, 1).otherwise(0)).cast("long").alias(name)

    answer = (
        dated.groupBy("report_date_facility_local", "facility_code")
        .agg(
            F.count("*").alias("appointment_records"),
            status_count("attended", "attended"),
            status_count("cancelled", "cancelled"),
            status_count("did_not_attend", "did_not_attend"),
            status_count("rescheduled", "rescheduled"),
            status_count("booked", "still_booked"),
        )
        .orderBy("report_date_facility_local", "facility_code")
    )
    answer.show(truncate=False)

    # S10 Save and read back (Parquet, overwrite); skipped in mutation mode
    if mode != "mutation":
        answer.write.mode("overwrite").parquet(output_dir)
        read_back = spark.read.parquet(output_dir).orderBy("report_date_facility_local", "facility_code")
        read_back.show(truncate=False)
    else:
        read_back = None
        print("save and read-back SKIPPED (mutation mode)")

    # S11 Verify (evaluate every check, then decide)
    def as_tuples(df):
        return [tuple(r) for r in df.collect()]

    answer_rows = as_tuples(answer)
    read_rows = as_tuples(read_back) if read_back is not None else None
    results = []

    def check(cid, ok, reason):
        print(f"CHECK {cid} PASS" if ok else f"CHECK {cid} FAIL: {reason}")
        results.append((cid, ok))

    def skipped(cid):
        print(f"CHECK {cid} SKIPPED (mutation mode)")

    if mode in ("normal", "mutation"):
        if mode == "normal":
            check("V1", answer_rows == EXPECTED, f"answer rows differ from the expected table: {answer_rows}")
        else:
            skipped("V1")
        bad_v2 = [r for r in answer_rows if sum(r[3:8]) != r[2]]
        check("V2", not bad_v2, f"status sum differs from appointment_records in {bad_v2}")
        totals = [sum(r[i] for r in answer_rows) for i in range(2, 8)]
        status_totals = {
            s: appointments.filter(col("status") == s).count()
            for s in ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
        }
        expected_totals = [input_rows] + [status_totals[s] for s in
                                          ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]]
        check("V3", totals == expected_totals and totals == [24, 10, 4, 3, 3, 4],
              f"totals {totals}, input counts {expected_totals}")
        if mode == "normal":
            derived = {r["appointment_id"]: r["report_date_facility_local"] for r in cross_rows.collect()}
            check("V4", derived == CROSS_MIDNIGHT, f"cross-midnight dates {derived}")
            check("V5", read_rows == answer_rows and read_back.dtypes == answer.dtypes == EXPECTED_TYPES,
                  f"read-back {read_back.dtypes} vs answer {answer.dtypes}")
        else:
            skipped("V4")
            skipped("V5")
    else:
        check("E1", input_rows == 0 and answer_rows == [], f"input {input_rows}, answer rows {len(answer_rows)}")
        total = answer.agg(F.coalesce(F.sum("appointment_records"), F.lit(0)).alias("t")).collect()[0]["t"]
        check("E2", total == 0, f"coalesced total {total}")
        check("E3", Path(output_dir).is_dir() and read_rows == [] and read_back.dtypes == EXPECTED_TYPES,
              f"dir exists {Path(output_dir).is_dir()}, rows {len(read_rows)}, types {read_back.dtypes}")
    failed = [cid for cid, ok in results if not ok]
    if failed:
        print("VERIFY FAILED: " + ", ".join(failed))
        raise VerificationFailed("verification failed: " + ", ".join(failed))
    print("MUTATION OK" if mode == "mutation" else f"VERIFY OK ({mode})")
finally:
    spark.stop()
