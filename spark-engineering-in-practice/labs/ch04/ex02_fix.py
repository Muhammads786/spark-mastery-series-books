# labs/ch04/ex02_fix.py
# Reference solution, b1-hx-ch04-ex02 spec v2.1: attributed_care_requests counts S10 winners;
# V1 and V4 restored; inflated grains (a) and the demand comparison (b) printed in every mode.
#   python labs/ch04/ex02_fix.py               normal
#   python labs/ch04/ex02_fix.py --empty       empty extract
#   python labs/ch04/ex02_fix.py --mutation    mutated extract; prints only, writes nothing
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
OUTPUT_ROOT = "output/ch04/ex02"
DAILY_DIR = f"{OUTPUT_ROOT}/fixed_facility_daily/"
REJECTED_DIR = f"{OUTPUT_ROOT}/fixed_rejected/"
DAILY_DIR_EMPTY = f"{OUTPUT_ROOT}/fixed_facility_daily_empty/"
REJECTED_DIR_EMPTY = f"{OUTPUT_ROOT}/fixed_rejected_empty/"
EXTRACT_MUTATED = "output/ch04/ex02_mutation/appointments_extract_v2_mutated.csv"
VALID_STATUSES = ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
VALID_TIMEZONES = {"Australia/Sydney"}
REJECT_REASON = "missing_facility_code"
USAGE = f"usage: python {sys.argv[0]} [--empty | --mutation]"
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
# ex02 mutation oracle (spec 8.4): only (2026-03-02, HX-BLK) changes: acr 1 -> 3, events 2 -> 0.
EXPECTED_DAILY_MUTATION = [(date(2026, 3, 2), "HX-BLK", 4, 3, 0, 1, 0, 0, 3, 0)] + EXPECTED_DAILY[1:]
EXPECTED_FALLBACKS_MUTATION = {
    ("CR-001A", "A4-001", "no_successor_observed"),
    ("CR-001B", "A4-002", "no_successor_observed"),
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
elif args == ["--mutation"]:
    mode = "mutation"
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)
extract_path = {"normal": EXTRACT, "empty": EXTRACT_EMPTY, "mutation": EXTRACT_MUTATED}[mode]
daily_dir = {"normal": DAILY_DIR, "empty": DAILY_DIR_EMPTY, "mutation": None}[mode]
rejected_dir = {"normal": REJECTED_DIR, "empty": REJECTED_DIR_EMPTY, "mutation": None}[mode]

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


def compare_demand(buggy_daily, correct_daily):
    """Compare a buggy and a correct attributed-care-request column (chapter Part 5).

    Both inputs have report_date_facility_local, facility_code, appointment_records and
    attributed_care_requests. Full outer join on (report_date_facility_local, facility_code);
    appointment_records is coalesced (it is the same on both sides); acr_buggy and acr_correct
    are the two attributed_care_requests columns with a missing side as 0;
    acr_difference = acr_buggy - acr_correct. Ordered by date, facility.
    """
    keys = ["report_date_facility_local", "facility_code"]
    b = buggy_daily.select(*keys, F.col("appointment_records").alias("records_b"),
                           F.col("attributed_care_requests").alias("acr_b"))
    c = correct_daily.select(*keys, F.col("appointment_records").alias("records_c"),
                             F.col("attributed_care_requests").alias("acr_c"))
    return (
        b.join(c, keys, "full_outer")
        .select(
            *keys,
            F.coalesce("records_b", "records_c", F.lit(0)).cast("long").alias("appointment_records"),
            F.coalesce("acr_b", F.lit(0)).cast("long").alias("acr_buggy"),
            F.coalesce("acr_c", F.lit(0)).cast("long").alias("acr_correct"),
        )
        .withColumn("acr_difference", (F.col("acr_buggy") - F.col("acr_correct")).cast("long"))
        .orderBy(*keys)
    )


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
    want_null = EXPECTED_NULL_FACILITY if mode != "empty" else set()
    want_empty = EXPECTED_EMPTY_FACILITY if mode != "empty" else set()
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

    # S11 Metrics (accepted joined rows only)
    def status_count(status, name):
        return F.sum(F.when(col("status") == status, 1).otherwise(0)).cast("long").alias(name)

    records = dated.groupBy("report_date_facility_local", "facility_code").agg(
        F.count("*").alias("appointment_records"),
        F.sum(
            F.when(F.trim(col("rescheduled_from_appointment_id")) != "", 1).otherwise(0)
        ).cast("long").alias("reschedule_events"),
        status_count("attended", "attended"),
        status_count("cancelled", "cancelled"),
        status_count("did_not_attend", "did_not_attend"),
        status_count("rescheduled", "rescheduled"),
        status_count("booked", "still_booked"),
    )
    attributed = winners.groupBy("report_date_facility_local", "facility_code").agg(
        F.count("*").alias("attributed_care_requests")
    )
    facility_daily = (
        records.join(attributed, ["report_date_facility_local", "facility_code"], "left")
        .withColumn("attributed_care_requests", F.coalesce(col("attributed_care_requests"), F.lit(0)).cast("long"))
        .select(*DAILY_COLUMNS)
        .orderBy("report_date_facility_local", "facility_code")
    )

    # (b) demand comparison: buggy (count(*)) versus correct (S10 winners), both in memory
    buggy_daily = records.withColumn("attributed_care_requests", col("appointment_records"))
    comparison = compare_demand(buggy_daily, facility_daily)
    inflated = comparison.filter(col("acr_buggy") != col("acr_correct"))
    print("(a) inflated grains")
    inflated.show(truncate=False)
    print("(b) demand comparison")
    comparison.show(truncate=False)
    print("(a) rows: %d; sum acr_difference = %d" % (
        inflated.count(), comparison.agg(F.coalesce(F.sum("acr_difference"), F.lit(0))).collect()[0][0]))
    facility_daily.show(truncate=False)

    # S12 Save + read-back (a failed read-back is recorded, not fatal to the report)
    if mode != "mutation":
        facility_daily.write.mode("overwrite").parquet(daily_dir)
        rejected.write.mode("overwrite").parquet(rejected_dir)
    else:
        print("save and read-back SKIPPED (mutation mode)")

    def read_back(path, order_cols):
        try:
            df = spark.read.parquet(path).orderBy(*order_cols)
            df.show(truncate=False)
            return df
        except AnalysisException as exc:
            print(f"read-back failed for {path}: {exc.getCondition() if hasattr(exc, 'getCondition') else exc}")
            return None

    if mode != "mutation":
        daily_back = read_back(daily_dir, ["report_date_facility_local", "facility_code"])
        rejected_back = read_back(rejected_dir, ["appointment_id"])
    else:
        daily_back = None
        rejected_back = rejected  # V5 runs on the in-memory rejected DataFrame in mutation mode

    # S13 Verify (all checks evaluated and printed, then decide)
    results = []

    def check(cid, ok, reason):
        print(f"CHECK {cid} PASS" if ok else f"CHECK {cid} FAIL: {reason}")
        results.append((cid, ok))

    def tuples(df):
        return [tuple(r) for r in df.collect()]

    daily_rows = tuples(facility_daily)
    rejected_mem = tuples(rejected)
    print(f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
    def skipped(cid):
        print(f"CHECK {cid} SKIPPED (mutation mode)")

    if mode in ("normal", "mutation"):
        if mode == "normal":
            check("V1", daily_rows == EXPECTED_DAILY, f"facility_daily differs from the expected table: {daily_rows}")
        else:
            skipped("V1")
        bad_v2 = [r for r in daily_rows if sum(r[5:10]) != r[2]]
        check("V2", not bad_v2, f"status sum differs from appointment_records in {bad_v2}")
        totals = [sum(r[i] for r in daily_rows) for i in (2, 5, 6, 7, 8, 9)]
        check("V3", totals == [27, 9, 4, 2, 8, 4], f"totals records/statuses {totals}")
        distinct_requests = dated.select("care_request_id").distinct().count()
        fallback_set = {(r["care_request_id"], r["appointment_id"], r["attribution_flag"]) for r in fallbacks.collect()}
        acr_total = sum(r[3] for r in daily_rows)
        events_total = sum(r[4] for r in daily_rows)
        acr_le = all(r[3] <= r[2] for r in daily_rows)
        if mode == "normal":
            check("V4", acr_total == 21 and events_total == 6 and acr_le and winner_count == distinct_requests == 21
                  and fallback_set == EXPECTED_FALLBACKS,
                  f"attributed {acr_total}, events {events_total}, acr<=records {acr_le}, winners {winner_count}, "
                  f"distinct requests {distinct_requests}, fallbacks {sorted(fallback_set)}")
        else:
            skipped("V4")
        if rejected_back is None:
            check("V5", False, f"rejected read-back missing at {rejected_dir}")
        else:
            back = tuples(rejected_back)
            source = {tuple(r)[0]: tuple(r) for r in appointments.filter(
                col("appointment_id").isin([x[0] for x in EXPECTED_REJECTED])).collect()}
            accepted_ids_set = {r["appointment_id"] for r in dated.select("appointment_id").collect()}
            v5 = (
                rejected_back.columns == INPUT_COLUMNS + ["reject_reason"]
                and [(r[0], r[2], r[8]) for r in back] == EXPECTED_REJECTED
                and all(r[:8] == source.get(r[0]) for r in back)
                and not any(r[0] in accepted_ids_set for r in back)
            )
            check("V5", v5, f"rejected read-back {back}")
        v6 = (input_rows == accepted_rows + rejected_rows and sum(r[2] for r in daily_rows) == accepted_rows
              and (input_rows, accepted_rows, rejected_rows) == (30, 27, 3))
        check("V6", v6, f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
        if mode == "mutation":
            skipped("V7")
            check("M1", daily_rows == EXPECTED_DAILY_MUTATION, f"mutated facility_daily {daily_rows}")
            check("M2", acr_total == 23 and events_total == 4 and fallback_set == EXPECTED_FALLBACKS_MUTATION,
                  f"attributed {acr_total}, events {events_total}, fallbacks {sorted(fallback_set)}")
        elif daily_back is None or rejected_back is None:
            check("V7", False, "a read-back directory is missing or unreadable")
        else:
            v7 = (daily_back.dtypes == facility_daily.dtypes and rejected_back.dtypes == rejected.dtypes
                  and len(tuples(daily_back)) == 12 and len(tuples(rejected_back)) == 3
                  and tuples(daily_back) == daily_rows and tuples(rejected_back) == rejected_mem)
            check("V7", v7, "read-back schema or rows differ from in-memory")
    else:
        check("E1", (input_rows, accepted_rows, rejected_rows, len(daily_rows)) == (0, 0, 0, 0),
              f"input {input_rows}, accepted {accepted_rows}, rejected {rejected_rows}, daily {len(daily_rows)}")
        e2 = (daily_back is not None and rejected_back is not None
              and Path(daily_dir).is_dir() and Path(rejected_dir).is_dir()
              and len(tuples(daily_back)) == 0 and len(tuples(rejected_back)) == 0
              and daily_back.dtypes == facility_daily.dtypes and rejected_back.dtypes == rejected.dtypes)
        check("E2", e2, "empty directories missing, non-empty, or schema differs")
        check("E3", input_rows == accepted_rows + rejected_rows == 0,
              f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
    failed = [cid for cid, ok in results if not ok]
    if failed:
        print("VERIFY FAILED: " + ", ".join(failed))
        raise VerificationFailed("verification failed: " + ", ".join(failed))
    print("MUTATION OK" if mode == "mutation" else f"VERIFY OK ({mode})")
finally:
    spark.stop()
