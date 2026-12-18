# labs/ch06/scratch/ex02_n3.py (scratch copy of version 2: n3 overwrite in place (entry_path replaced by its group before the split))
# Chapter 6 Part 2: the self-referral change (b1-hx-ch06-ex02 spec v2.2, erratum E1).
# Version 2 is published beside version 1 (V1_ROOT read-only); prints a change report against version 1.
# Reference solution (implementation materials; kept separate from the chapter, AMB-HX-26).
# Run from the workspace root:
#   python labs/ch06/healix_intake_report_v2.py              normal run (needs the published version 1 report)
#   python labs/ch06/healix_intake_report_v2.py --empty      empty-extract run (_empty paths)
#   python labs/ch06/healix_intake_report_v2.py --mutation   mutation M2: A6-020 entry_path self_referral (writes nothing)
# Exit: 0 all PASS (MUTATION OK); 1 any FAIL; 2 usage; 3 INCONCLUSIVE without FAIL (expected for a correct normal run).
# Synthetic data only; not clinically validated.

# S1 Imports and constants
import os
import sys
from datetime import date

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

DATA_DIR = "data/healix/ch06/"
EXTRACT = DATA_DIR + "intake_extract.csv"
EXTRACT_EMPTY = DATA_DIR + "intake_extract_empty.csv"
FACILITIES = DATA_DIR + "facilities.csv"
MUTATION_INPUT = "output/ch06/mutation/intake_extract_m2.csv"
V1_ROOT = "output/ch06/intake_v1"
OUTPUT_ROOT = "output/ch06/ex02_negatives/n3"
REPORT_DIR = f"{OUTPUT_ROOT}/intake_daily"
REJECTED_DIR = f"{OUTPUT_ROOT}/rejected"
REPORT_DIR_EMPTY = f"{OUTPUT_ROOT}/intake_daily_empty"
REJECTED_DIR_EMPTY = f"{OUTPUT_ROOT}/rejected_empty"
USAGE = f"usage: python {sys.argv[0]} [--empty | --mutation]"
APP_NAME = "healix-ch06-intake-v2"
INPUT_COLUMNS = ["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status",
                 "entry_path", "extracted_at_utc"]
STATUSES = ["attended", "cancelled", "did_not_attend", "rescheduled", "booked"]
ENTRY_PATH_GROUP = {"enquiry": "enquiry", "referral": "referral", "self_referral": "referral",
                    "existing_patient": "existing_patient"}
MISSING, INVALID = "missing_facility_code", "invalid_entry_path"
REPORT_COLUMNS = ["report_date_facility_local", "facility_code", "appointment_records", "from_enquiry",
                  "from_referral", "from_existing_patient", "self_referrals", "attended", "cancelled",
                  "did_not_attend", "rescheduled", "still_booked"]
V1_COLUMNS = ["report_date_facility_local", "facility_code", "appointment_records", "from_enquiry",
              "from_referral", "from_existing_patient", "attended", "cancelled", "did_not_attend",
              "rescheduled", "still_booked"]
SHARED_METRICS = V1_COLUMNS[2:]
D9, D10 = date(2026, 3, 9), date(2026, 3, 10)
# version 1 oracles (ex01 v2.1 section 8.1 / 8.2), used by C1
EXPECTED_V1_REPORT = [
    (D9, "HX-BLK", 3, 1, 1, 1, 2, 0, 1, 0, 0),
    (D9, "HX-CBD", 3, 1, 1, 1, 1, 1, 0, 0, 1),
    (D9, "HX-PAR", 2, 0, 1, 1, 1, 0, 0, 1, 0),
    (D10, "HX-BLK", 3, 1, 1, 1, 1, 1, 0, 0, 1),
    (D10, "HX-CBD", 5, 1, 2, 2, 2, 0, 1, 1, 1),
]
EXPECTED_V1_REJECTED = [("A6-017", "missing_facility_code"), ("A6-018", "missing_facility_code"),
                        ("A6-019", "invalid_entry_path"), ("A6-020", "invalid_entry_path")]
EXPECTED_REPORT = [
    (D9, "HX-BLK", 3, 1, 1, 1, 0, 2, 0, 1, 0, 0),
    (D9, "HX-CBD", 3, 1, 1, 1, 0, 1, 1, 0, 0, 1),
    (D9, "HX-PAR", 2, 0, 1, 1, 0, 1, 0, 0, 1, 0),
    (D10, "HX-BLK", 3, 1, 1, 1, 0, 1, 1, 0, 0, 1),
    (D10, "HX-CBD", 5, 1, 2, 2, 0, 2, 0, 1, 1, 1),
    (D10, "HX-PAR", 1, 0, 1, 0, 1, 1, 0, 0, 0, 0),
]
EXPECTED_M2 = EXPECTED_REPORT[:5] + [(D10, "HX-PAR", 2, 0, 2, 0, 2, 1, 1, 0, 0, 0)]
EXPECTED_CHANGE_REPORT = [
    "2026-03-10, HX-PAR, appointment_records, 0, 1, +1",
    "2026-03-10, HX-PAR, from_referral, 0, 1, +1",
    "2026-03-10, HX-PAR, attended, 0, 1, +1",
]
# (appointment_id, facility_code, entry_path, reject_reason)
EXPECTED_REJECTED_BY_MODE = {
    "normal": [("A6-017", None, "referral", MISSING), ("A6-018", "", "self_referral", MISSING),
               ("A6-020", "HX-PAR", None, INVALID)],
    "mutation": [("A6-017", None, "referral", MISSING), ("A6-018", "", "self_referral", MISSING)],
}
EXPECTED_TOTALS_BY_MODE = {"normal": (17, 4, 7, 6, 1, 8, 2, 2, 2, 3), "mutation": (18, 4, 8, 6, 2, 8, 3, 2, 2, 3)}
EXPECTED_COUNTS_BY_MODE = {"normal": (20, 17, 3), "mutation": (20, 18, 2)}  # input, accepted, rejected
EXPECTED_REASONS_BY_MODE = {"normal": {INVALID: 1, MISSING: 2}, "mutation": {INVALID: 0, MISSING: 2}}
EXPECTED_R6_BY_MODE = {"normal": ({"A6-017"}, {"A6-018"}, {"A6-020"}), "mutation": ({"A6-017"}, {"A6-018"}, set()),
                       "empty": (set(), set(), set())}
CHECK_ORDER = ["V0", "R1", "R2", "R3", "R4", "R5", "R6", "F1", "F2", "F3", "J1", "J2", "W0", "W1",
               "V1", "V2", "V3", "V4", "V5", "V6", "C1", "C2", "C3", "E1", "E2", "E3", "M2", "X1", "X2", "X3"]

# Label register: (label, job group ID, description, modes in which it runs)
LABELS = [
    ("I1", "ch06-I1-define-reads", "ch06 I1 input setup: define extract and lookup reads", "all"),
    ("P1", "ch06-P1-plan", "ch06 P1 construct plan from I1 inputs (no reads, no actions)", "all"),
    ("P2", "ch06-P2-explain", "ch06 P2 explain intake_daily (no action expected)", "all"),
    ("A1", "ch06-A1-extract-checks", "ch06 A1 extract checks R1-R6 and input count (one aggregate collect)", "all"),
    ("A2", "ch06-A2-lookup-checks", "ch06 A2 lookup checks F1-F3 (one aggregate collect)", "all"),
    ("A3", "ch06-A3-split-counts", "ch06 A3 split counts: candidates and rejected by reason (one grouped collect)", "all"),
    ("A4", "ch06-A4-join-checks", "ch06 A4 join checks J1/J2: count, distinct IDs, accepted IDs", "all"),
    ("A5", "ch06-A5-show-report", "ch06 A5 show intake_daily", "all"),
    ("A6", "ch06-A6-write-report", "ch06 A6 write intake_daily (errorifexists)", "normal, empty"),
    ("A7", "ch06-A7-write-rejected", "ch06 A7 write rejected (errorifexists)", "normal, empty"),
    ("I2", "ch06-I2-define-readback", "ch06 I2 read-back setup: define this run's Parquet reads", "normal, empty"),
    ("A8", "ch06-A8-collect-readback-report", "ch06 A8 collect read-back intake_daily", "normal, empty"),
    ("A9", "ch06-A9-collect-readback-rejected", "ch06 A9 collect read-back rejected", "normal, empty"),
    ("A10", "ch06-A10-collect-report", "ch06 A10 collect in-memory intake_daily (V2, V3, V5, E1, M2, C2)", "all"),
    ("A11", "ch06-A11-collect-rejected", "ch06 A11 collect in-memory rejected (V4 in mutation mode, C3)", "normal, mutation"),
    ("A12", "ch06-A12-collect-source-rows", "ch06 A12 collect source rows of rejected IDs (V4)", "normal, mutation"),
    ("I3", "ch06-I3-define-v1-reads", "ch06 I3 comparison setup: define the two version 1 Parquet reads", "normal"),
    ("A13", "ch06-A13-collect-v1-report", "ch06 A13 collect version 1 intake_daily (C1, C2, C3)", "normal"),
    ("A14", "ch06-A14-collect-v1-rejected", "ch06 A14 collect version 1 rejected (C1, C3)", "normal"),
]
GROUP = {lab: (gid, desc) for lab, gid, desc, _ in LABELS}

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
extract_path = {"normal": EXTRACT, "empty": EXTRACT_EMPTY, "mutation": MUTATION_INPUT}[mode]
report_dir = REPORT_DIR_EMPTY if mode == "empty" else REPORT_DIR
rejected_dir = REJECTED_DIR_EMPTY if mode == "empty" else REJECTED_DIR
if mode == "mutation" and not os.path.isfile(MUTATION_INPUT):
    print(f"mutation input not found: {MUTATION_INPUT} (create it with the documented mutation command)",
          file=sys.stderr)
    sys.exit(1)

# S3 Schemas
extract_schema = StructType([
    StructField("appointment_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("facility_code", StringType()),
    StructField("scheduled_start_utc", TimestampType()),
    StructField("status", StringType()),
    StructField("entry_path", StringType()),
    StructField("extracted_at_utc", TimestampType()),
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
    .appName(APP_NAME)
    .config("spark.ui.enabled", "true")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
exit_code = 1
try:
    sc = spark.sparkContext
    session_tz = spark.conf.get("spark.sql.session.timeZone")
    print("effective settings")
    print(f"  PySpark version: {pyspark.__version__}")
    print(f"  spark.version: {spark.version}")
    print(f"  spark.master: {sc.master}")
    print(f"  spark.sql.session.timeZone: {session_tz}")
    print(f"  defaultParallelism: {sc.defaultParallelism}")
    print(f"mode: {mode}")
    print("label register")
    for lab, gid, desc, modes in LABELS:
        print(f"  {lab} | {gid} | {desc} | runs: {modes}")
    ran_labels = []

    def label(name):
        """Set the job group immediately before the one Spark call of `name` (main thread)."""
        gid, desc = GROUP[name]
        sc.setJobGroup(gid, desc)
        ran_labels.append(name)

    col = F.col
    status = {}
    detail = {}

    def check(cid, st, why=""):
        status[cid] = st
        detail[cid] = why

    # S5 I1 - define reads (Chapter 4 S5 reader options, unchanged)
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

    extract = read_csv(extract_path, extract_schema)
    facilities = read_csv(FACILITIES, facilities_schema)

    # S6 P1 - construct the plan from the I1 inputs (no reads, no actions)
    label("P1")
    keyed = extract.withColumn(
        "facility_key",
        F.when(F.trim(col("facility_code")) == "", F.lit(None)).otherwise(F.trim(col("facility_code"))),
    )
    group_expr = F.lit(None).cast("string")
    for raw, grp in ENTRY_PATH_GROUP.items():  # C-1: exact, case-sensitive, untrimmed; anything else -> null
        group_expr = F.when(col("entry_path") == raw, F.lit(grp)).otherwise(group_expr)
    keyed = keyed.withColumn("entry_path", group_expr)  # n3: source value overwritten in place
    classified = keyed.withColumn("entry_path_group", col("entry_path")).withColumn(
        "reject_reason",
        F.when(col("facility_key").isNull(), F.lit(MISSING))
        .when(col("entry_path_group").isNull(), F.lit(INVALID))
        .otherwise(F.lit(None).cast("string")),
    )
    rejected = (
        classified.filter(col("reject_reason").isNotNull())
        .select(*INPUT_COLUMNS, "reject_reason")
        .orderBy("appointment_id")
    )
    candidates = classified.filter(col("reject_reason").isNull()).drop("reject_reason")
    lookup = facilities.select(col("facility_code").alias("lookup_code"), "timezone")
    joined = (
        candidates.join(lookup, candidates["facility_key"] == lookup["lookup_code"], "inner")
        .drop("facility_code", "facility_key")
        .withColumnRenamed("lookup_code", "facility_code")
    )
    dated = joined.withColumn(
        "report_date_facility_local",
        F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))),
    )

    def count_when(cond, name):
        return F.sum(F.when(cond, 1).otherwise(0)).cast("long").alias(name)

    intake_daily = (
        dated.groupBy("report_date_facility_local", "facility_code")
        .agg(
            F.count("*").alias("appointment_records"),
            count_when(col("entry_path_group") == "enquiry", "from_enquiry"),
            count_when(col("entry_path_group") == "referral", "from_referral"),
            count_when(col("entry_path_group") == "existing_patient", "from_existing_patient"),
            count_when(col("entry_path") == "self_referral", "self_referrals"),
            count_when(col("status") == "attended", "attended"),
            count_when(col("status") == "cancelled", "cancelled"),
            count_when(col("status") == "did_not_attend", "did_not_attend"),
            count_when(col("status") == "rescheduled", "rescheduled"),
            count_when(col("status") == "booked", "still_booked"),
        )
        .select(*REPORT_COLUMNS)
        .orderBy("report_date_facility_local", "facility_code")
    )

    # S7 P2 - formatted plan
    label("P2")
    intake_daily.explain(mode="formatted")

    # S8 V0 (driver-side)
    v0 = pyspark.__version__ == "4.1.1" and sc.master == "local[2]" and session_tz == "UTC"
    check("V0", "PASS" if v0 else "FAIL", f"PySpark {pyspark.__version__}, master {sc.master}, time zone {session_tz}")

    # S9 A1 extract checks (one aggregate collect)
    def ids_where(cond):
        return F.array_sort(F.collect_list(F.when(cond, col("appointment_id"))))

    token_cond = col("facility_code").isNull() | (col("facility_code") == "") | col("entry_path").isNull()
    label("A1")
    a1 = extract.agg(
        F.count("*").alias("input_rows"),
        F.sum(F.when(col("appointment_id").isNull(), 1).otherwise(0)).alias("r1"),
        (F.count("appointment_id") - F.countDistinct("appointment_id")).alias("r2"),
        F.sum(F.when(col("scheduled_start_utc").isNull(), 1).otherwise(0)).alias("r3"),
        F.sum(F.when(col("status").isNull(), 1).otherwise(0)).alias("r4"),
        F.sum(F.when(col("status").isNotNull() & ~col("status").isin(*STATUSES), 1).otherwise(0)).alias("r5"),
        ids_where(col("facility_code").isNull()).alias("fc_null"),
        ids_where(col("facility_code") == "").alias("fc_empty"),
        ids_where(col("entry_path").isNull()).alias("ep_null"),
        F.array_sort(F.collect_list(F.when(token_cond, F.struct(
            col("appointment_id"),
            col("facility_code").isNull().alias("fc_is_null"),
            F.length("facility_code").alias("fc_length"),
            col("entry_path").isNull().alias("ep_is_null"),
            F.length("entry_path").alias("ep_length"),
        )))).alias("tokens"),
    ).collect()[0]
    input_rows = a1["input_rows"]
    check("R1", "PASS" if not a1["r1"] else "FAIL", f"{a1['r1']} null appointment_id")
    check("R2", "PASS" if not a1["r2"] else "FAIL", f"{a1['r2']} duplicate appointment_id value(s)")
    check("R3", "PASS" if not a1["r3"] else "FAIL", f"{a1['r3']} null scheduled_start_utc after parse")
    check("R4", "PASS" if not a1["r4"] else "FAIL", f"{a1['r4']} null status")
    check("R5", "PASS" if not a1["r5"] else "FAIL", f"{a1['r5']} status outside the vocabulary")
    r6_actual = (set(a1["fc_null"] or []), set(a1["fc_empty"] or []), set(a1["ep_null"] or []))
    r6_expected = EXPECTED_R6_BY_MODE[mode]
    check("R6", "PASS" if r6_actual == r6_expected else "FAIL",
          f"null facility_code {sorted(r6_actual[0])}, facility_code = \"\" {sorted(r6_actual[1])}, "
          f"null entry_path {sorted(r6_actual[2])}")
    print("token read-back (R6): appointment_id | facility_code isNull | length | entry_path isNull | length")
    for t in a1["tokens"] or []:
        print(f"  {t['appointment_id']} | {t['fc_is_null']} | {t['fc_length']} | {t['ep_is_null']} | {t['ep_length']}")

    # S10 A2 lookup checks (one aggregate collect)
    label("A2")
    a2 = facilities.agg(
        F.sum(F.when(col("facility_code").isNull(), 1).otherwise(0)).alias("f1"),
        (F.count("facility_code") - F.countDistinct("facility_code")).alias("f2"),
        F.sum(F.when(col("timezone").isNull() | (col("timezone") != "Australia/Sydney"), 1).otherwise(0)).alias("f3"),
    ).collect()[0]
    check("F1", "PASS" if not a2["f1"] else "FAIL", f"{a2['f1']} null facility_code")
    check("F2", "PASS" if not a2["f2"] else "FAIL", f"{a2['f2']} duplicate facility_code value(s)")
    check("F3", "PASS" if not a2["f3"] else "FAIL", f"{a2['f3']} timezone not Australia/Sydney")

    stopped = [c for c in ["R1", "R2", "R3", "R4", "R5", "R6", "F1", "F2", "F3"] if status[c] == "FAIL"]
    accepted_rows = rejected_rows = None
    reasons = {}
    accepted_ids = []
    if not stopped:
        # S11 A3 split counts (one grouped collect)
        label("A3")
        split = {r["reject_reason"]: r["count"] for r in classified.groupBy("reject_reason").count().collect()}
        candidate_rows = split.get(None, 0)
        reasons = {INVALID: split.get(INVALID, 0), MISSING: split.get(MISSING, 0)}
        rejected_rows = sum(reasons.values())
        print(f"rejected by reason: {INVALID}={reasons[INVALID]} {MISSING}={reasons[MISSING]}")

        # S12 A4 join checks (one aggregate collect)
        label("A4")
        a4 = joined.agg(
            F.count("*").alias("joined"),
            F.countDistinct("appointment_id").alias("distinct_ids"),
            F.array_sort(F.collect_list("appointment_id")).alias("ids"),
        ).collect()[0]
        accepted_rows = a4["joined"]
        accepted_ids = list(a4["ids"] or [])
        check("J1", "PASS" if a4["joined"] == candidate_rows else "FAIL",
              f"joined {a4['joined']} != candidates {candidate_rows}")
        check("J2", "PASS" if a4["distinct_ids"] == candidate_rows else "FAIL",
              f"distinct joined appointment_id {a4['distinct_ids']} != candidates {candidate_rows}")
        stopped = [c for c in ["J1", "J2"] if status[c] == "FAIL"]

    report_written = rejected_written = False
    readback_report = readback_rejected = None
    rb_report_types = rb_rejected_types = None
    report_rows = mem_rejected = source_rows = None
    if not stopped:
        # S13 A5 show the report
        label("A5")
        intake_daily.show(20, truncate=False)

        # S14 Safe publish: W0 driver-side pre-check, then errorifexists writes (report first)
        if mode == "mutation":
            check("W0", "SKIPPED", "mutation mode writes nothing")
            check("W1", "SKIPPED", "mutation mode writes nothing")
        else:
            present = [p for p in (report_dir, rejected_dir) if os.path.exists(p)]
            if present:
                check("W0", "FAIL", "target exists before the first write: " + ", ".join(present))
                check("W1", "SKIPPED", "W0 failed")
            else:
                check("W0", "PASS")
                write_error = None
                try:
                    label("A6")
                    intake_daily.write.mode("errorifexists").parquet(report_dir)
                    report_written = True
                    label("A7")
                    rejected.write.mode("errorifexists").parquet(rejected_dir)
                    rejected_written = True
                except Exception as exc:
                    write_error = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
                    print(f"write refused or failed: {write_error}")
                if report_written and rejected_written:
                    check("W1", "PASS")
                else:
                    check("W1", "FAIL", write_error or "write not completed")
                    if report_written:
                        print(f"PARTIAL OUTPUT: {report_dir} written; {rejected_dir} not written "
                              "\u2014 not published; set aside before rerunning")

        # S15 I2 read-back setup (only this run's paths), then labelled collects
        if report_written or rejected_written:
            label("I2")
            rb_report_df = spark.read.parquet(report_dir) if report_written else None
            rb_rejected_df = spark.read.parquet(rejected_dir) if rejected_written else None
            if rb_report_df is not None:
                rb_report_types = [(f.name, f.dataType.simpleString()) for f in rb_report_df.schema.fields]
                label("A8")
                readback_report = [tuple(r) for r in rb_report_df.orderBy(
                    "report_date_facility_local", "facility_code").collect()]
            if rb_rejected_df is not None:
                rb_rejected_types = [(f.name, f.dataType.simpleString()) for f in rb_rejected_df.schema.fields]
                label("A9")
                readback_rejected = [r.asDict() for r in rb_rejected_df.orderBy("appointment_id").collect()]

        # S16 In-memory collects for the driver-side checks
        label("A10")
        report_rows = [tuple(r) for r in intake_daily.collect()]
        if mode in ("normal", "mutation"):
            label("A11")
            mem_rejected = [r.asDict() for r in rejected.collect()]
        if mode in ("normal", "mutation"):
            ids = sorted({e[0] for e in EXPECTED_REJECTED_BY_MODE["normal"]})
            label("A12")
            source_rows = {r["appointment_id"]: r.asDict() for r in
                           extract.filter(col("appointment_id").isin(*ids)).collect()}

        # S16b C-4 comparison with the published version 1 report (normal mode, incl. refused rerun)
        v1_report = v1_rejected = None
        if mode == "normal":
            label("I3")
            try:
                v1_report_df = spark.read.parquet(f"{V1_ROOT}/intake_daily")
                v1_rejected_df = spark.read.parquet(f"{V1_ROOT}/rejected")
            except Exception as exc:
                v1_report_df = v1_rejected_df = None
                print(f"version 1 read setup failed: {type(exc).__name__}: {str(exc).splitlines()[0]}")
            if v1_report_df is not None:
                label("A13")
                v1_report = [tuple(r) for r in v1_report_df.select(*V1_COLUMNS).orderBy(
                    "report_date_facility_local", "facility_code").collect()]
                label("A14")
                v1_rejected = [(r["appointment_id"], r["reject_reason"]) for r in
                               v1_rejected_df.orderBy("appointment_id").collect()]

    # S17 Job census (status tracker only; no event logs, no listeners)
    tracker = sc.statusTracker()
    census = {}
    for lab, gid, desc, _ in LABELS:
        jobs = []
        for jid in sorted(tracker.getJobIdsForGroup(gid)):
            info = tracker.getJobInfo(jid)
            jobs.append((jid, info.status if info is not None else "n/a"))
        census[lab] = jobs
    no_group = sorted(tracker.getJobIdsForGroup(None))
    action_labels = [lab for lab in ran_labels if lab.startswith("A")]

    def outcome(lab):
        if lab not in ran_labels:
            return "not run"
        if lab in ("I1", "I2"):
            return "observation"
        if lab in ("P1", "P2"):
            return "FAIL" if census[lab] else "INCONCLUSIVE"
        return "OBSERVED" if census[lab] else "INCONCLUSIVE"

    print("execution table")
    print("label | jobs recorded | job_ids | status | outcome")
    for lab, gid, desc, _ in LABELS:
        jobs = census[lab]
        print(f"{lab} | {len(jobs)} | {','.join(str(j[0]) for j in jobs) or '-'} | "
              f"{','.join(sorted({str(j[1]) for j in jobs})) or '-'} | {outcome(lab)}")
    print(f"(no group) | {len(no_group)} | {','.join(str(i) for i in no_group) or '-'} | - | -")

    # S18 Verify (driver-side values only; no Spark work after the last labelled action)
    if accepted_rows is not None:
        print(f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
    else:
        print(f"input={input_rows} accepted=n/a rejected=n/a (stopped before the split)")
    if stopped:
        for cid in CHECK_ORDER:
            if cid not in status:
                check(cid, "SKIPPED", "stopped after " + ", ".join(stopped) + " FAIL")
    else:
        not_written = "not written by this run"
        mem_types = [(f.name, f.dataType.simpleString()) for f in intake_daily.schema.fields]
        rej_types = [(f.name, f.dataType.simpleString()) for f in rejected.schema.fields]

        def totals(rows):
            return tuple(sum(r[i] for r in rows) for i in range(2, 12))

        def v2_ok(rows):
            return all(r[3] + r[4] + r[5] == r[2] and sum(r[7:12]) == r[2] and r[6] <= r[4] for r in rows)

        EXPECTED_REJECTED = EXPECTED_REJECTED_BY_MODE.get(mode, [])
        EXPECTED_TOTALS = EXPECTED_TOTALS_BY_MODE.get(mode)
        EXPECTED_COUNTS = EXPECTED_COUNTS_BY_MODE.get(mode)
        EXPECTED_REASONS = EXPECTED_REASONS_BY_MODE.get(mode)

        def v4_eval(rows):
            if rows is None:
                return "FAIL", not_written
            problems = []
            got = [(r["appointment_id"], r["facility_code"], r["entry_path"], r["reject_reason"]) for r in rows]
            if got != EXPECTED_REJECTED:
                problems.append(f"rows {got}")
            cols = list(rows[0].keys()) if rows else (INPUT_COLUMNS + ["reject_reason"])
            if cols != INPUT_COLUMNS + ["reject_reason"]:
                problems.append(f"columns {cols}")
            for r in rows:
                src = (source_rows or {}).get(r["appointment_id"])
                if src is None or any(src[c] != r[c] for c in INPUT_COLUMNS):
                    problems.append(f"{r['appointment_id']} source columns differ")
            by_id = {r["appointment_id"]: r for r in rows}
            if not (by_id.get("A6-017") and by_id["A6-017"]["facility_code"] is None):
                problems.append("A6-017 facility_code not null")
            if not (by_id.get("A6-018") and by_id["A6-018"]["facility_code"] == ""):
                problems.append("A6-018 facility_code not \"\"")
            if not (by_id.get("A6-018") and by_id["A6-018"]["entry_path"] == "self_referral"):
                problems.append("A6-018 entry_path not self_referral")
            if mode == "normal" and not (by_id.get("A6-020") and by_id["A6-020"]["entry_path"] is None):
                problems.append("A6-020 entry_path not null")
            if mode == "mutation" and "A6-020" in by_id:
                problems.append("A6-020 is accepted in M2 and must not appear")
            overlap = sorted(set(by_id) & set(accepted_ids))
            if overlap:
                problems.append(f"rejected IDs among accepted rows {overlap}")
            return ("FAIL", "; ".join(problems)) if problems else ("PASS", "")

        def v5_eval():
            ok = (input_rows == accepted_rows + rejected_rows
                  and (input_rows, accepted_rows, rejected_rows) == EXPECTED_COUNTS
                  and sum(r[2] for r in report_rows) == EXPECTED_COUNTS[1]
                  and reasons == EXPECTED_REASONS)
            return "PASS" if ok else "FAIL", (f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}; "
                                             f"sum records {sum(r[2] for r in report_rows)}; reasons {reasons}")

        if mode == "normal":
            check("V1", ("PASS" if readback_report == EXPECTED_REPORT else "FAIL") if report_written else "FAIL",
                  not_written if not report_written else f"read-back rows {readback_report}")
            check("V2", "PASS" if v2_ok(report_rows) else "FAIL", "per-row invariant broken")
            check("V3", "PASS" if totals(report_rows) == EXPECTED_TOTALS else "FAIL", f"totals {totals(report_rows)}")
            check("V4", *v4_eval(readback_rejected if rejected_written else None))
            check("V5", *v5_eval())
            if report_written and rejected_written:
                v6 = (rb_report_types == mem_types and rb_rejected_types == rej_types
                      and len(readback_report) == 6 and len(readback_rejected) == 3)
                check("V6", "PASS" if v6 else "FAIL",
                      f"{len(readback_report)} and {len(readback_rejected)} rows; types {rb_report_types} {rb_rejected_types}")
            else:
                check("V6", "FAIL", not_written)
            # C1-C3 and the change report (in-memory version 2 against read-back version 1)
            if v1_report is None:
                print("change report: not available (v1 report not found)")
                for cid in ("C1", "C2", "C3"):
                    check(cid, "FAIL", "v1 report not found")
            else:
                c1 = v1_report == EXPECTED_V1_REPORT and v1_rejected == EXPECTED_V1_REJECTED
                check("C1", "PASS" if c1 else "FAIL", f"version 1 read-back {v1_report} {v1_rejected}")
                old = {(r[0], r[1]): dict(zip(V1_COLUMNS[2:], r[2:])) for r in v1_report}
                new = {(r[0], r[1]): dict(zip(REPORT_COLUMNS[2:], r[2:])) for r in report_rows}
                lines = []
                for grain in sorted(set(old) | set(new)):
                    for m in SHARED_METRICS:
                        a, b = old.get(grain, {}).get(m, 0), new.get(grain, {}).get(m, 0)
                        if a != b:
                            lines.append(f"{grain[0].isoformat()}, {grain[1]}, {m}, {a}, {b}, {b - a:+d}")
                print(f"change report ({len(lines)} lines)")
                for line in lines:
                    print(line)
                check("C2", "PASS" if lines == EXPECTED_CHANGE_REPORT else "FAIL", f"change report {lines}")
                v1_ids = {i for i, _ in v1_rejected}
                v2_ids = {r["appointment_id"] for r in mem_rejected}
                v1_accepted = sum(r[2] for r in v1_report)
                c3 = (v1_ids - v2_ids == {"A6-019"} and v2_ids - v1_ids == set()
                      and (v1_accepted, accepted_rows) == (16, 17) and (len(v1_ids), rejected_rows) == (4, 3))
                check("C3", "PASS" if c3 else "FAIL",
                      f"v1-v2 {sorted(v1_ids - v2_ids)}; v2-v1 {sorted(v2_ids - v1_ids)}; "
                      f"accepted {v1_accepted} -> {accepted_rows}; rejected {len(v1_ids)} -> {rejected_rows}")
            for cid in ("E1", "E2", "E3"):
                check(cid, "SKIPPED", "normal mode")
            check("M2", "SKIPPED", "normal mode")
        elif mode == "empty":
            for cid in ("V1", "V2", "V3", "V4", "V5", "V6"):
                check(cid, "SKIPPED", "empty mode")
            e1 = (input_rows, accepted_rows, rejected_rows) == (0, 0, 0) and report_rows == []
            check("E1", "PASS" if e1 else "FAIL", f"counts {input_rows}/{accepted_rows}/{rejected_rows}; {len(report_rows)} report rows")
            e2 = (report_written and rejected_written and readback_report == [] and readback_rejected == []
                  and rb_report_types == mem_types and rb_rejected_types == rej_types)
            check("E2", "PASS" if e2 else "FAIL", not_written if not (report_written and rejected_written)
                  else f"read-back {readback_report} {readback_rejected}; types {rb_report_types} {rb_rejected_types}")
            check("E3", "PASS" if input_rows == accepted_rows + rejected_rows == 0 else "FAIL",
                  f"input={input_rows} accepted={accepted_rows} rejected={rejected_rows}")
            for cid in ("C1", "C2", "C3"):
                check(cid, "SKIPPED", "empty mode")
            check("M2", "SKIPPED", "empty mode")
        else:
            check("V1", "SKIPPED", "mutation mode writes nothing")
            check("V2", "PASS" if v2_ok(report_rows) else "FAIL", "per-row invariant broken")
            check("V3", "PASS" if totals(report_rows) == EXPECTED_TOTALS else "FAIL", f"totals {totals(report_rows)}")
            check("V4", *v4_eval(mem_rejected))
            check("V5", *v5_eval())
            check("V6", "SKIPPED", "mutation mode writes nothing")
            for cid in ("C1", "C2", "C3"):
                check(cid, "SKIPPED", "mutation mode")
            for cid in ("E1", "E2", "E3"):
                check(cid, "SKIPPED", "mutation mode")
            check("M2", "PASS" if report_rows == EXPECTED_M2 else "FAIL", f"in-memory rows {report_rows}")

        # X1-X3 execution observations
        def zero_job(cid, lab, counter):
            jobs = census[lab]
            if jobs:
                print(f"{counter}={len(jobs)}")
                for j in jobs:
                    print(f"  job {j[0]}: {GROUP[lab][1]}")
                check(cid, "FAIL", f"{len(jobs)} job(s) recorded under {GROUP[lab][0]}")
            else:
                check(cid, "INCONCLUSIVE", f"no job recorded under {GROUP[lab][0]} (not proof of zero jobs)")

        if mode == "mutation":
            for cid in ("X1", "X2", "X3"):
                check(cid, "SKIPPED", "mutation mode")
        else:
            zero_job("X1", "P1", "plan_jobs")
            zero_job("X2", "P2", "explain_jobs")
            if mode == "empty":
                check("X3", "SKIPPED", "empty mode")
            else:
                ids = [j[0] for lab in action_labels for j in census[lab]]
                bad = [(lab, j[0], j[1]) for lab in action_labels for j in census[lab] if j[1] != "SUCCEEDED"]
                dupes = sorted({i for i in ids if ids.count(i) > 1})
                missing = [lab for lab in action_labels if not census[lab]]
                if bad or dupes or no_group:
                    check("X3", "FAIL", f"not SUCCEEDED {bad}; under two labels {dupes}; no group {no_group}")
                elif missing:
                    check("X3", "INCONCLUSIVE", "no recorded job for " + ", ".join(missing))
                else:
                    check("X3", "PASS")

    for cid in CHECK_ORDER:
        st = status.get(cid, "SKIPPED")
        why = detail.get(cid, "")
        if st == "PASS":
            print(f"CHECK {cid} PASS")
        elif st == "SKIPPED":
            print(f"CHECK {cid} SKIPPED ({why})")
        else:
            print(f"CHECK {cid} {st}" + (f" ({why})" if why == "not written by this run" else (f": {why}" if why else "")))
    failed = [c for c in CHECK_ORDER if status.get(c) == "FAIL"]
    inconclusive = [c for c in CHECK_ORDER if status.get(c) == "INCONCLUSIVE"]
    business = [c for c in CHECK_ORDER if not c.startswith("X") and status.get(c, "SKIPPED") != "SKIPPED"]
    business_ok = all(status[c] == "PASS" for c in business)
    if business_ok and mode != "mutation":
        print("BUSINESS OK")
    if failed:
        print("VERIFY FAILED: " + ", ".join(failed))
        exit_code = 1
    elif inconclusive:
        print("VERIFY INCONCLUSIVE: " + ", ".join(inconclusive))
        exit_code = 3
    elif mode == "mutation":
        print("MUTATION OK")
        exit_code = 0
    else:
        print(f"VERIFY OK ({mode})")
        exit_code = 0
finally:
    spark.stop()
sys.exit(exit_code)
