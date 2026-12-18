# labs/ch05/ex02_diagnose_scratch.py (scratch copy of the ex02 starter: V3 restored, hidden counts kept)
# Chapter 5 exercise 2 starter (b1-hx-ch05-ex02 v2.2): a colleague edited the Chapter 5 program
# "for debugging". Differences from labs/ch05/healix_execution_tour.py: hidden debug counts in P1,
# a transform timer around S6, a write timer around A5, V3 removed, output root output/ch05/ex02.
# Timings are printed for discussion only and never asserted.
# Chapter 5: understand the execution - driver, actions, jobs, stages and partitions
# (b1-hx-ch05-ex01 spec v2.1). The Chapter 4 business logic (S7-S11) runs unchanged.
# Run from the workspace root:
#   python labs/ch05/healix_execution_tour.py            normal run
#   python labs/ch05/healix_execution_tour.py --empty    empty-extract run
#   python labs/ch05/healix_execution_tour.py --hold     normal run, waits for Enter before stopping Spark
# Exit: 0 all PASS; 1 any FAIL; 2 usage; 3 INCONCLUSIVE without FAIL (expected for a correct run).
# Synthetic data only; not clinically validated.

# S1 Imports and constants
import sys
import time
from datetime import date

import pyspark
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

DATA_DIR = "data/healix/ch04/"
EXTRACT = DATA_DIR + "appointments_extract_v2.csv"
EXTRACT_EMPTY = DATA_DIR + "appointments_extract_v2_empty.csv"
FACILITIES = DATA_DIR + "facilities.csv"
OUTPUT_ROOT = "output/ch05/ex02/scratch/diagnose"
DAILY_DIR = f"{OUTPUT_ROOT}/buggy_facility_daily"
DAILY_DIR_EMPTY = f"{OUTPUT_ROOT}/buggy_facility_daily_empty"
REJECT_REASON = "missing_facility_code"
USAGE = f"usage: python {sys.argv[0]} [--empty | --hold]"
INPUT_COLUMNS = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status",
                 "extracted_at_utc", "care_request_id", "rescheduled_from_appointment_id"]
DAILY_COLUMNS = ["report_date_facility_local", "facility_code", "appointment_records",
                 "attributed_care_requests", "reschedule_events", "attended", "cancelled",
                 "did_not_attend", "rescheduled", "still_booked"]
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
EXPECTED_COUNTS = (30, 27, 3)  # input, accepted, rejected

# Label register: (label, job group ID, description shown in the Spark UI)
LABELS = [
    ("I1", "ch05-I1-input-setup", "ch05 I1 input setup: discover files, define reads"),
    ("P1", "ch05-P1-plan", "ch05 P1 construct plan from inputs (no action expected)"),
    ("P2", "ch05-P2-explain", "ch05 P2 explain facility_daily (no action expected)"),
    ("A1", "ch05-A1-count-input", "ch05 A1 count input rows"),
    ("A2", "ch05-A2-count-rejected", "ch05 A2 count rejected rows"),
    ("A3", "ch05-A3-count-accepted", "ch05 A3 count accepted joined rows"),
    ("A4", "ch05-A4-show-daily", "ch05 A4 show facility_daily"),
    ("A5", "ch05-A5-write-daily", "ch05 A5 write facility_daily parquet"),
    ("I2", "ch05-I2-readback-setup", "ch05 I2 read-back setup: define parquet read"),
    ("A6", "ch05-A6-collect-readback", "ch05 A6 collect read-back rows"),
    ("A7", "ch05-A7-census-input", "ch05 A7 rows per partition: input extract"),
    ("A8", "ch05-A8-census-report", "ch05 A8 rows per partition: facility_daily"),
]
GROUP = {label: (gid, desc) for label, gid, desc in LABELS}
ACTION_LABELS = ["A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8"]

# S2 Arguments (before Spark starts)
args = sys.argv[1:]
if args == []:
    mode, hold = "normal", False
elif args == ["--empty"]:
    mode, hold = "empty", False
elif args == ["--hold"]:
    mode, hold = "normal", True
else:
    print(USAGE, file=sys.stderr)
    sys.exit(2)
extract_path = EXTRACT if mode == "normal" else EXTRACT_EMPTY
daily_dir = DAILY_DIR if mode == "normal" else DAILY_DIR_EMPTY

# S3 Schemas (as Chapter 4 S3)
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

# S4 Session and effective settings
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("healix-ch05-execution")
    .config("spark.ui.enabled", "true")
    .config("spark.ui.port", "4040")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
exit_code = 1
try:
    sc = spark.sparkContext

    def setting(key):
        try:
            return spark.conf.get(key)
        except Exception:
            return sc.getConf().get(key, "(not set; Spark default applies)")

    print("effective settings")
    print(f"  PySpark version: {pyspark.__version__}")
    print(f"  spark.master: {sc.master}")
    print(f"  defaultParallelism: {sc.defaultParallelism}")
    for key in ["spark.sql.adaptive.enabled", "spark.sql.adaptive.coalescePartitions.enabled",
                "spark.sql.shuffle.partitions", "spark.sql.autoBroadcastJoinThreshold",
                "spark.sql.files.maxPartitionBytes", "spark.ui.retainedJobs", "spark.ui.retainedStages"]:
        print(f"  {key}: {setting(key)}")
    ui_url = sc.uiWebUrl
    print(f"UI: {ui_url}")

    def label(name):
        """Set the job group and description immediately before the one Spark call of `name`."""
        gid, desc = GROUP[name]
        sc.setJobGroup(gid, desc)

    col = F.col

    # S5 I1 - input setup (Chapter 4 S5 reads; observation only)
    label("I1")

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
    print("inputs defined")

    # S6 P1 - plan construction (Chapter 4 S7-S11 definitions only: no reads, no actions)
    transform_start = time.perf_counter()
    label("P1")
    # Chapter 4 S7: normalised key + split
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
    # Chapter 4 S8: inner join (the J1/J2 counts are not run here)
    lookup = facilities.select(col("facility_code").alias("lookup_code"), "facility_name", "timezone")
    joined = (
        accepted_candidates.join(lookup, accepted_candidates["facility_key"] == lookup["lookup_code"], "inner")
        .drop("facility_code", "facility_key")
        .withColumnRenamed("lookup_code", "facility_code")
    )
    # Chapter 4 S9: report date (A1)
    dated = joined.withColumn(
        "report_date_facility_local",
        F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))),
    )
    # Chapter 4 S10: one winning row per care request (flag computed with DataFrame operations)
    rank_window = Window.partitionBy("care_request_id").orderBy(
        F.when(col("status") == "rescheduled", 1).otherwise(0).asc(),
        col("scheduled_start_utc").desc(),
        col("appointment_id").asc(),
    )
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
    debug_counts = {"accepted": accepted_candidates.count(), "winners": winners.count()}
    print(f"debug_counts (diagnosis only): {debug_counts}")

    # Chapter 4 S11: facility_daily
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
    print("plan constructed (no action called)")
    print(f"transform took {time.perf_counter() - transform_start:.2f} s")

    # S7 P2 - explain (printed for orientation)
    label("P2")
    facility_daily.explain(mode="formatted")

    # S8 Labelled actions and read-back setup, in register order
    label("A1")
    input_rows = appointments.count()
    label("A2")
    rejected_rows = rejected.count()
    label("A3")
    accepted_rows = joined.count()
    label("A4")
    facility_daily.show(20, truncate=False)
    label("A5")
    write_start = time.perf_counter()
    facility_daily.write.mode("overwrite").parquet(daily_dir)
    print(f"write took {time.perf_counter() - write_start:.2f} s")
    label("I2")
    readback_error = None
    try:
        readback_df = spark.read.parquet(daily_dir)
        readback_schema = readback_df.schema
    except Exception as exc:  # recorded; A6 is then not run
        readback_df, readback_schema = None, None
        readback_error = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        print(f"I2 read-back setup failed: {readback_error}")
    a6_ran = readback_df is not None
    if a6_ran:
        label("A6")
        readback_rows = [tuple(r) for r in readback_df.orderBy(
            "report_date_facility_local", "facility_code").collect()]
    else:
        readback_rows = None
        print("A6 not run (I2 failed)")
    label("A7")
    census_input = [(r["partition_id"], r["count"]) for r in appointments.groupBy(
        F.spark_partition_id().alias("partition_id")).count().orderBy("partition_id").collect()]
    label("A8")
    census_daily = [(r["partition_id"], r["count"]) for r in facility_daily.groupBy(
        F.spark_partition_id().alias("partition_id")).count().orderBy("partition_id").collect()]

    # S9 Job census (status tracker only; no event logs, no listeners)
    tracker = sc.statusTracker()
    census = {}
    for name, gid, desc in LABELS:
        ids = sorted(tracker.getJobIdsForGroup(gid))
        jobs = []
        for jid in ids:
            info = tracker.getJobInfo(jid)
            if info is None:
                jobs.append((jid, "n/a", "n/a", "n/a"))
                continue
            stages = list(info.stageIds)
            tasks = []
            for sid in stages:
                sinfo = tracker.getStageInfo(sid)
                tasks.append(str(sinfo.numTasks) if sinfo is not None else "n/a")
            jobs.append((jid, info.status, ",".join(str(s) for s in stages) or "n/a", ",".join(tasks) or "n/a"))
        census[name] = jobs
    no_group_ids = sorted(tracker.getJobIdsForGroup(None))

    def outcome(name):
        n = len(census[name])
        if name in ("I1", "I2"):
            return "observation"
        if name in ("P1", "P2"):
            return "FAIL" if n else "INCONCLUSIVE"
        if name == "A6" and not a6_ran:
            return "not run"
        return "OBSERVED" if n else "INCONCLUSIVE"

    print("execution table")
    print("label | jobs recorded | job_ids | stages | tasks | status | outcome")
    for name, gid, desc in LABELS:
        jobs = census[name]
        print(" | ".join([
            name,
            str(len(jobs)),
            ",".join(str(j[0]) for j in jobs) or "-",
            ";".join(j[2] for j in jobs) or "-",
            ";".join(j[3] for j in jobs) or "-",
            ",".join(sorted({str(j[1]) for j in jobs})) or "-",
            outcome(name),
        ]))
    print(f"(no group) | {len(no_group_ids)} | {','.join(str(i) for i in no_group_ids) or '-'} | - | - | - | -")
    observed_ids = sorted({j[0] for jobs in census.values() for j in jobs} | set(no_group_ids))
    if not observed_ids:
        v9_line, v9_inconclusive = "CHECK V9 INCONCLUSIVE: no job IDs observed", True
    else:
        gaps = sorted(set(range(0, max(observed_ids) + 1)) - set(observed_ids))
        if gaps:
            v9_line, v9_inconclusive = "CHECK V9 INCONCLUSIVE: gaps " + ",".join(str(g) for g in gaps), True
        else:
            v9_line, v9_inconclusive = "CHECK V9 DIAGNOSTIC: NO GAPS DETECTED IN OBSERVED IDS", False
    print(f"V9 diagnostic: {'INCONCLUSIVE' if v9_inconclusive else 'no gaps detected in observed IDs'}")

    # S10 Partition census
    for title, cen in (("input extract (A7)", census_input), ("facility_daily (A8)", census_daily)):
        print(f"partition census: {title}")
        for pid, n in cen:
            print(f"  partition {pid} -> {n} rows")
        print(f"  non-empty partitions: {len(cen)}; sum: {sum(n for _, n in cen)}")

    # S11 Verify (driver-side values only; no new Spark work)
    results = []

    def check(cid, status, detail=""):
        print(f"CHECK {cid} {status}" + (f": {detail}" if detail and status != "PASS" else ""))
        results.append((cid, status))

    def zero_job_check(cid, name, counter):
        jobs = census[name]
        if jobs:
            print(f"{counter}={len(jobs)}")
            for j in jobs:
                print(f"  job {j[0]}: {GROUP[name][1]}")
            check(cid, "FAIL", f"{len(jobs)} job(s) recorded under {GROUP[name][0]}")
        else:
            check(cid, "INCONCLUSIVE", f"no job recorded under {GROUP[name][0]} (not proof of zero jobs)")

    print(f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
    readback_types = None
    if readback_schema is not None:
        readback_types = [(f.name, f.dataType.simpleString()) for f in readback_schema.fields]
    daily_types = [(f.name, f.dataType.simpleString()) for f in facility_daily.schema.fields]
    if mode == "normal":
        check("V1", "PASS" if a6_ran and readback_rows == EXPECTED_DAILY else "FAIL",
              "A6 not run" if not a6_ran else f"read-back rows {readback_rows}")
        v2 = input_rows == accepted_rows + rejected_rows and (input_rows, accepted_rows, rejected_rows) == EXPECTED_COUNTS
        check("V2", "PASS" if v2 else "FAIL", f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
        zero_job_check("V3", "P1", "plan_jobs")
        zero_job_check("V4", "P2", "explain_jobs")
        ran = [a for a in ACTION_LABELS if not (a == "A6" and not a6_ran)]
        all_ids = [j[0] for a in ran for j in census[a]]
        bad_status = [(a, j[0], j[1]) for a in ran for j in census[a] if j[1] != "SUCCEEDED"]
        dupes = sorted({i for i in all_ids if all_ids.count(i) > 1})
        missing = [a for a in ran if not census[a]]
        if bad_status or dupes or no_group_ids:
            check("V5", "FAIL", f"not SUCCEEDED {bad_status}; under two labels {dupes}; no group {no_group_ids}")
        elif missing:
            check("V5", "INCONCLUSIVE", "no recorded job for " + ", ".join(missing))
        else:
            check("V5", "PASS")
        v6 = (sum(n for _, n in census_input) == 30 and sum(n for _, n in census_daily) == 12
              and all(n >= 1 for _, n in census_input + census_daily)
              and len({p for p, _ in census_input}) == len(census_input)
              and len({p for p, _ in census_daily}) == len(census_daily))
        check("V6", "PASS" if v6 else "FAIL", f"census_input {census_input}; census_daily {census_daily}")
        v7 = readback_types is not None and readback_types == daily_types and a6_ran and len(readback_rows) == 12
        check("V7", "PASS" if v7 else "FAIL", readback_error or f"read-back types {readback_types}")
        check("V8", "PASS" if ui_url else "FAIL", "uiWebUrl is empty")
        print(v9_line)
        business = ["V1", "V2", "V6", "V7"]
    else:
        e1 = ((input_rows, accepted_rows, rejected_rows) == (0, 0, 0) and a6_ran and readback_rows == []
              and readback_types == daily_types
              and sum(n for _, n in census_input) == 0 and sum(n for _, n in census_daily) == 0)
        check("E1", "PASS" if e1 else "FAIL",
              f"counts {input_rows}/{accepted_rows}/{rejected_rows}; read-back {readback_rows}; census {census_input} {census_daily}")
        print("E2: V3, V4 and the V9 diagnostic as in the normal run (V5 not evaluated)")
        zero_job_check("V3", "P1", "plan_jobs")
        zero_job_check("V4", "P2", "explain_jobs")
        print(v9_line)
        check("E3", "PASS" if input_rows == accepted_rows + rejected_rows == 0 else "FAIL",
              f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
        business = ["E1", "E3"]
    if v9_inconclusive:
        results.append(("V9", "INCONCLUSIVE"))
    status = dict(results)
    if all(status.get(b) == "PASS" for b in business):
        print("BUSINESS OK")
    failed = [cid for cid, s in results if s == "FAIL"]
    inconclusive = [cid for cid, s in results if s == "INCONCLUSIVE"]
    if failed:
        print("VERIFY FAILED: " + ", ".join(failed))
        exit_code = 1
    elif inconclusive:
        print("VERIFY INCONCLUSIVE: " + ", ".join(inconclusive) + " \u2014 corroborate in the Spark UI")
        exit_code = 3
    else:
        print(f"VERIFY OK ({mode})")
        exit_code = 0

    # S12 Hold (only with --hold)
    if hold:
        print(f"UI open at {ui_url} \u2014 press Enter to stop Spark", flush=True)
        try:
            input()
        except EOFError:
            pass
finally:
    # S13 Stop and exit
    spark.stop()
sys.exit(exit_code)
