# labs/ch07/scratch/n11_readschema_missing.py (scratch copy: n11 ReadSchema missing (extract scan block only))
# Chapter 7: lazy evaluation and query plans - annotated plans for the cancellations report
# (b1-hx-ch07-ex01 spec v2). Plan checks Q1-Q6 run on captured explain text and fail closed.
# Run from the workspace root:
#   python labs/ch07/healix_cancellation_plans.py              normal run
#   python labs/ch07/healix_cancellation_plans.py --empty      empty-extract run
#   python labs/ch07/healix_cancellation_plans.py --mutation   one-second mutation M1
# Writes no files. Exit: 0 all PASS (MUTATION OK); 1 any FAIL; 2 usage; 3 INCONCLUSIVE without FAIL.
# Synthetic data only; not clinically validated.

# S1 Constants
import contextlib
import io
import os
import re
import sys
from datetime import date

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

DATA_DIR = "data/healix/ch07/"
EXTRACT = DATA_DIR + "appointments.csv"
EXTRACT_EMPTY = DATA_DIR + "appointments_empty.csv"
FACILITIES = DATA_DIR + "facilities.csv"
MUTATION_INPUT = "output/ch07/mutation/appointments_m1.csv"
USAGE = f"usage: python {sys.argv[0]} [--empty | --mutation]"
STATUSES = ["attended", "booked", "cancelled", "did_not_attend", "rescheduled"]
D16, D17 = date(2026, 3, 16), date(2026, 3, 17)
EXPECTED_DAILY = [(D16, "HX-BLK", 2), (D16, "HX-CBD", 1), (D16, "HX-PAR", 1),
                  (D17, "HX-BLK", 1), (D17, "HX-CBD", 2), (D17, "HX-PAR", 1)]
EXPECTED_M1 = [(D16, "HX-BLK", 2), (D16, "HX-CBD", 1), (D17, "HX-BLK", 1), (D17, "HX-CBD", 2), (D17, "HX-PAR", 2)]
EXPECTED_REPORTED = 8
EXPECTED_RECON = (9, 8, 1)  # cancelled, reported, missing_facility
P2_HEADERS = ["== Parsed Logical Plan ==", "== Analyzed Logical Plan ==", "== Optimized Logical Plan ==",
              "== Physical Plan =="]
REQUIRED_FIELDS = ["facility_code", "scheduled_start_utc", "status"]
PUSHED_EQUALTO = "EqualTo(status,cancelled)"
CHECK_ORDER = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "J1", "V1", "V2", "V3", "V4", "E1", "E2", "M1",
               "Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "X1", "X2", "X3"]
LABELS = [
    ("I1", "ch07-I1-define-reads", "ch07 I1 define the extract and lookup reads"),
    ("A1", "ch07-A1-extract-checks", "ch07 A1 extract checks (one aggregate collect)"),
    ("A2", "ch07-A2-lookup-checks", "ch07 A2 lookup checks (one collect)"),
    ("P1", "ch07-P1-plan", "ch07 P1 construct cancellations_daily, candidates, joined (no action expected)"),
    ("P2", "ch07-P2-explain-extended", "ch07 P2 explain extended (no action expected)"),
    ("P3", "ch07-P3-explain-formatted", "ch07 P3 explain formatted (no action expected)"),
    ("A3", "ch07-A3-count-candidates", "ch07 A3 candidates count"),
    ("A4", "ch07-A4-count-joined", "ch07 A4 joined count"),
    ("A5", "ch07-A5-collect-daily", "ch07 A5 collect cancellations_daily"),
    ("P4", "ch07-P4-define-cache", "ch07 P4 define cached_daily and mark it with cache()"),
    ("P5", "ch07-P5-explain-cached", "ch07 P5 explain cached_daily formatted"),
    ("A6", "ch07-A6-collect-cached-first", "ch07 A6 collect cached_daily (first use)"),
    ("A7", "ch07-A7-collect-cached-second", "ch07 A7 collect cached_daily (second use)"),
    ("P6", "ch07-P6-unpersist", "ch07 P6 unpersist cached_daily"),
]
GROUP = {lab: (gid, desc) for lab, gid, desc in LABELS}


def p3_recognition(text):
    """BR-6a: return (None, details) when recognised, else (letter, None). details = [(n, name, block_lines)]."""
    if not text.strip():
        return "a", None
    lines = text.split("\n")
    if "== Physical Plan ==" not in [l.strip() for l in lines]:
        return "b", None
    start = [l.strip() for l in lines].index("== Physical Plan ==") + 1
    header_re = re.compile(r"^\((\d+)\) (.+?)\s*$")
    first_detail = next((i for i in range(start, len(lines)) if header_re.match(lines[i])), len(lines))
    tree_numbers = [int(n) for l in lines[start:first_detail] for n in re.findall(r"\((\d+)\)", l)]
    if not tree_numbers:
        return "c", None
    details, current = [], None
    for l in lines[first_detail:]:
        m = header_re.match(l)
        if m:
            current = (int(m.group(1)), m.group(2), [])
            details.append(current)
        elif current is not None:
            current[2].append(l)
    numbers = [d[0] for d in details]
    if any(numbers.count(n) != 1 for n in set(tree_numbers)):
        return "d", None
    return None, details


def one_line(block, prefix):
    found = [l for l in block if l.startswith(prefix)]
    return found[0] if len(found) == 1 else (None if not found else "MANY")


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
    StructField("notes", StringType()),
    StructField("extracted_at_utc", TimestampType()),
])
facilities_schema = StructType([
    StructField("facility_code", StringType()),
    StructField("facility_name", StringType()),
    StructField("timezone", StringType()),
])

# S4 Session and settings
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("healix-ch07-plans")
    .config("spark.ui.enabled", "true")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
exit_code = 1
try:
    sc = spark.sparkContext
    session_tz = spark.conf.get("spark.sql.session.timeZone")
    print(f"mode: {mode}")
    print("effective settings")
    print(f"  PySpark version: {pyspark.__version__}")
    print(f"  spark.version: {spark.version}")
    print(f"  spark.master: {sc.master}")
    print(f"  spark.sql.session.timeZone: {session_tz}")
    print(f"  defaultParallelism: {sc.defaultParallelism}")
    for key in ["spark.sql.adaptive.enabled", "spark.sql.ansi.enabled", "spark.sql.autoBroadcastJoinThreshold"]:
        print(f"  {key}: {spark.conf.get(key)}")
    print("label register")
    for lab, gid, desc in LABELS:
        print(f"  {lab} | {gid} | {desc}")
    ran = []

    def label(name):
        gid, desc = GROUP[name]
        sc.setJobGroup(gid, desc)
        ran.append(name)

    col = F.col
    status = {}
    detail = {}

    def check(cid, st, why=""):
        status[cid] = st
        detail[cid] = why

    def key_expr():
        return F.when(F.trim(col("facility_code")) == "", F.lit(None)).otherwise(F.trim(col("facility_code")))

    # S5 I1 - define reads (Chapter 4 S5 options)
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

    # S6 A1, A2 - read checks
    v0 = pyspark.__version__ == "4.1.1" and sc.master == "local[2]" and session_tz == "UTC"
    check("V0", "PASS" if v0 else "FAIL", f"PySpark {pyspark.__version__}, master {sc.master}, time zone {session_tz}")
    label("A1")
    a1 = appointments.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(col("appointment_id").isNull(), 1).otherwise(0)).alias("null_ids"),
        F.countDistinct("appointment_id").alias("distinct_ids"),
        F.sum(F.when(col("scheduled_start_utc").isNull(), 1).otherwise(0)).alias("null_ts"),
        F.sum(F.when(col("status").isNull() | ~col("status").isin(*STATUSES), 1).otherwise(0)).alias("bad_status"),
        F.sum(F.when(col("status") == "cancelled", 1).otherwise(0)).alias("cancelled"),
        F.sum(F.when((col("status") == "cancelled") & key_expr().isNull(), 1).otherwise(0)).alias("missing"),
    ).collect()[0]
    rows_in = a1["rows"]
    cancelled_total = a1["cancelled"] or 0
    missing_facility = a1["missing"] or 0
    check("R1", "PASS" if not a1["null_ids"] else "FAIL", f"{a1['null_ids']} null appointment_id")
    check("R2", "PASS" if a1["distinct_ids"] == rows_in else "FAIL", f"{a1['distinct_ids']} distinct of {rows_in} rows")
    check("R3", "PASS" if not a1["null_ts"] else "FAIL", f"{a1['null_ts']} null scheduled_start_utc after parse")
    check("R4", "PASS" if not a1["bad_status"] else "FAIL", f"{a1['bad_status']} status outside the vocabulary")
    label("A2")
    a2 = facilities.agg(
        F.sum(F.when(col("facility_code").isNull(), 1).otherwise(0)).alias("f1"),
        (F.count("*") - F.countDistinct("facility_code")).alias("f2"),
        F.sum(F.when(col("timezone").isNull() | (col("timezone") != "Australia/Sydney"), 1).otherwise(0)).alias("f3"),
    ).collect()[0]
    check("F1", "PASS" if not a2["f1"] else "FAIL", f"{a2['f1']} null facility_code")
    check("F2", "PASS" if not a2["f2"] else "FAIL", f"{a2['f2']} duplicate facility_code row(s)")
    check("F3", "PASS" if not a2["f3"] else "FAIL", f"{a2['f3']} timezone not Australia/Sydney")
    read_stop = any(status[c] == "FAIL" for c in ["R1", "R2", "R3", "R4", "F1", "F2", "F3"])

    p2_text = p3_text = p5_text = None
    j1_stop = False
    daily_rows = first_rows = second_rows = None
    if not read_stop:
        # S7 P1 - construct the plan (definitions only)
        label("P1")
        keyed = appointments.withColumn("facility_key", key_expr())
        lookup = facilities.select(col("facility_code").alias("lookup_code"), "timezone")
        joined = (
            keyed.join(lookup, keyed["facility_key"] == lookup["lookup_code"], "inner")
            .filter(F.col("status") == "cancelled")
            .drop("facility_code", "facility_key")
            .withColumnRenamed("lookup_code", "facility_code")
        )
        candidates = keyed.filter((col("status") == "cancelled") & col("facility_key").isNotNull())
        dated = joined.withColumn(
            "report_date_facility_local",
            F.to_date(F.from_utc_timestamp("scheduled_start_utc", F.col("timezone"))),
        )
        cancellations_daily = (
            dated.groupBy("report_date_facility_local", "facility_code")
            .agg(F.count("*").cast("long").alias("cancelled_records"))
            .orderBy("report_date_facility_local", "facility_code")
        )

        # S8 P2, P3 - explain, captured with redirect_stdout, then printed from the captured text
        label("P2")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cancellations_daily.explain(mode="extended")
        p2_text = buf.getvalue()
        print(p2_text, end="")
        label("P3")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cancellations_daily.explain(mode="formatted")
        p3_text = buf.getvalue()
        p3_text = "\n".join(l for l in p3_text.split("\n") if not (l.startswith("ReadSchema:") and "status:" in l))  # n11: extract ReadSchema line deleted
        print(p3_text, end="")

        # S9 Labelled actions and cache
        label("A3")
        candidate_count = candidates.count()
        label("A4")
        joined_count = joined.count()
        check("J1", "PASS" if joined_count == candidate_count else "FAIL",
              f"joined {joined_count} != candidates {candidate_count}")
        j1_stop = status["J1"] == "FAIL"
        if not j1_stop:
            label("A5")
            daily_rows = [tuple(r) for r in cancellations_daily.collect()]
            label("P4")
            cached_daily = cancellations_daily.select("*")
            cached_daily.cache()
            label("P5")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                cached_daily.explain(mode="formatted")
            p5_text = buf.getvalue()
            print(p5_text, end="")
            label("A6")
            first_rows = [tuple(r) for r in cached_daily.collect()]
            label("A7")
            second_rows = [tuple(r) for r in cached_daily.collect()]
            label("P6")
            cached_daily.unpersist()
            print("cancellations_daily (A5)")
            print("report_date_facility_local | facility_code | cancelled_records")
            for r in daily_rows:
                print(f"{r[0].isoformat()} | {r[1]} | {r[2]}")
    for name, text in (("P2", p2_text), ("P3", p3_text), ("P5", p5_text)):
        if text is not None:
            first = next((l for l in text.split("\n") if l.strip()), "")
            print(f"captured {name}: {len(text)} characters; first line: {first}")

    # S10 Census and verify (driver-side values and captured text only)
    tracker = sc.statusTracker()
    census = {}
    for lab, gid, desc in LABELS:
        census[lab] = [(jid, (tracker.getJobInfo(jid).status if tracker.getJobInfo(jid) is not None else "n/a"))
                       for jid in sorted(tracker.getJobIdsForGroup(gid))]
    no_group = sorted(tracker.getJobIdsForGroup(None))

    def outcome(lab):
        if lab not in ran:
            return "not run"
        if lab == "I1":
            return "observation"
        if lab in ("P4", "P5", "P6"):
            return "recorded"
        if lab.startswith("P"):
            return "FAIL" if census[lab] else "INCONCLUSIVE"
        return "OBSERVED" if census[lab] else "INCONCLUSIVE"

    print("execution table")
    print("label | jobs recorded | job_ids | status | outcome")
    for lab, gid, desc in LABELS:
        jobs = census[lab]
        print(f"{lab} | {len(jobs)} | {','.join(str(j[0]) for j in jobs) or '-'} | "
              f"{','.join(sorted({str(j[1]) for j in jobs})) or '-'} | {outcome(lab)}")
    print(f"(no group) | {len(no_group)} | {','.join(str(i) for i in no_group) or '-'} | - | -")

    if daily_rows is not None:
        reported = sum(r[2] for r in daily_rows)
        print(f"cancelled={cancelled_total} reported={reported} missing_facility={missing_facility}")
    else:
        reported = None
        print(f"cancelled={cancelled_total} reported=n/a missing_facility={missing_facility} (stopped before A5)")

    if read_stop:
        for cid in CHECK_ORDER:
            if cid not in status:
                check(cid, "SKIPPED", "stopped after read checks")
    else:
        # Business checks
        if j1_stop:
            for cid in ["V1", "V2", "V3", "V4", "E1", "E2", "M1"]:
                check(cid, "SKIPPED", "stopped after J1")
        else:
            recon = (cancelled_total, reported, missing_facility)
            if mode == "normal":
                check("V1", "PASS" if daily_rows == EXPECTED_DAILY else "FAIL", f"A5 rows {daily_rows}")
            else:
                check("V1", "SKIPPED", f"{mode} mode")
            if mode in ("normal", "mutation"):
                check("V2", "PASS" if reported == EXPECTED_REPORTED else "FAIL", f"sum cancelled_records {reported}")
                check("V3", "PASS" if cancelled_total == reported + missing_facility and recon == EXPECTED_RECON
                      else "FAIL", f"cancelled={recon[0]} reported={recon[1]} missing_facility={recon[2]}")
            else:
                check("V2", "SKIPPED", "empty mode")
                check("V3", "SKIPPED", "empty mode")
            check("V4", "PASS" if first_rows == second_rows == daily_rows else "FAIL",
                  f"A5 {daily_rows}; A6 {first_rows}; A7 {second_rows}")
            if mode == "empty":
                check("E1", "PASS" if daily_rows == [] and first_rows == [] and second_rows == [] else "FAIL",
                      f"rows {len(daily_rows)}/{len(first_rows)}/{len(second_rows)}")
                check("E2", "PASS" if recon == (0, 0, 0) else "FAIL",
                      f"cancelled={recon[0]} reported={recon[1]} missing_facility={recon[2]}")
            else:
                check("E1", "SKIPPED", f"{mode} mode")
                check("E2", "SKIPPED", f"{mode} mode")
            if mode == "mutation":
                check("M1", "PASS" if daily_rows == EXPECTED_M1 else "FAIL", f"A5 rows {daily_rows}")
            else:
                check("M1", "SKIPPED", f"{mode} mode")

        # Plan checks on captured text (fail closed)
        # Q1
        if not p2_text.strip():
            check("Q1", "FAIL", "plan text empty")
        else:
            pos, missing_header = 0, None
            p2_lines = [l.strip() for l in p2_text.split("\n")]
            for h in P2_HEADERS:
                if h in p2_lines[pos:]:
                    pos = p2_lines.index(h, pos) + 1
                else:
                    missing_header = h
                    break
            check("Q1", "FAIL" if missing_header else "PASS", f"header missing: {missing_header}")
        # Q2
        not_recognised, details = p3_recognition(p3_text)
        scans = [d for d in details if d[1] == "Scan csv"] if details else []
        if not p3_text.strip():
            check("Q2", "FAIL", "plan text empty")
        elif not_recognised:
            check("Q2", "FAIL", f"plan text not recognised: {not_recognised}")
        else:
            check("Q2", "PASS" if len(scans) == 2 else "FAIL", f"scan blocks={len(scans)}")
        # Extract scan: the single Scan csv block whose Location names this mode's extract file
        extract_name = os.path.basename(extract_path)
        loc_re = re.compile(r"[/\[]" + re.escape(extract_name) + r"[\],\s]")
        extract_blocks = [d for d in scans if any(l.startswith("Location:") and loc_re.search(l + " ") for l in d[2])]
        extract_block = extract_blocks[0][2] if len(extract_blocks) == 1 else None
        # Q3
        if extract_block is None:
            check("Q3", "FAIL", "extract scan not identified")
        else:
            rs = one_line(extract_block, "ReadSchema:")
            if rs is None:
                check("Q3", "FAIL", "ReadSchema missing")
            else:
                print(f"extract scan {rs if rs != 'MANY' else '(several ReadSchema lines)'}")
                value = rs[len("ReadSchema:"):].strip() if rs != "MANY" else ""
                fields = None
                if value.startswith("struct<") and value.endswith(">"):
                    parts = [p.split(":", 1) for p in value[len("struct<"):-1].split(",")]
                    if all(len(p) == 2 and p[0] and p[1] for p in parts):
                        fields = [p[0] for p in parts]
                if fields is None:
                    check("Q3", "FAIL", "ReadSchema not parseable")
                else:
                    missing = [f for f in REQUIRED_FIELDS if f not in fields]
                    if missing:
                        check("Q3", "FAIL", f"required field missing: {missing[0]}")
                    elif "notes" in fields:
                        check("Q3", "FAIL", "notes requested")
                    else:
                        check("Q3", "PASS")
        # Q4
        if extract_block is None:
            check("Q4", "FAIL", "extract scan not identified")
        else:
            pf = one_line(extract_block, "PushedFilters:")
            if pf is None:
                check("Q4", "FAIL", "PushedFilters missing")
            else:
                print(f"extract scan {pf if pf != 'MANY' else '(several PushedFilters lines)'}")
                value = pf[len("PushedFilters:"):].strip() if pf != "MANY" else ""
                if not (value.startswith("[") and value.endswith("]")):
                    check("Q4", "FAIL", "PushedFilters not parseable")
                elif PUSHED_EQUALTO not in value:
                    check("Q4", "FAIL", f"{PUSHED_EQUALTO} not pushed")
                else:
                    check("Q4", "PASS")
        # Q5
        if j1_stop:
            check("Q5", "SKIPPED", "stopped after J1")
        elif not_recognised:
            check("Q5", "FAIL", "P3 not recognised")
        elif "InMemoryTableScan" in p3_text:
            check("Q5", "FAIL", "InMemoryTableScan before cache")
        elif not (p5_text.strip() and "== Physical Plan ==" in [l.strip() for l in p5_text.split("\n")]):
            check("Q5", "FAIL", "P5 not recognised")
        elif not re.search(r"(?m)^\(\d+\) InMemoryTableScan\b", p5_text):
            check("Q5", "FAIL", "no InMemoryTableScan after cache")
        else:
            check("Q5", "PASS")
        # Q6
        if not_recognised:
            check("Q6", "FAIL", "P3 not recognised")
        elif any("EvalPython" in d[1] for d in details) or "EvalPython" in p3_text:
            check("Q6", "FAIL", "EvalPython present")
        else:
            check("Q6", "PASS")

        # Execution observations
        def zero_job(cid, labs, counter):
            jobs = [(lab, j) for lab in labs for j in census[lab]]
            if jobs:
                print(f"{counter}={len(jobs)}")
                for lab, j in jobs:
                    print(f"  job {j[0]}: {GROUP[lab][1]}")
                check(cid, "FAIL", f"{len(jobs)} job(s) recorded under {', '.join(GROUP[l][0] for l in labs)}")
            else:
                check(cid, "INCONCLUSIVE", "no job recorded under " + ", ".join(GROUP[l][0] for l in labs)
                      + " (not proof of zero jobs)")

        if mode == "mutation":
            for cid in ("X1", "X2", "X3"):
                check(cid, "SKIPPED", "mutation mode")
        else:
            zero_job("X1", ["P1"], "plan_jobs")
            zero_job("X2", ["P2", "P3"], "explain_jobs")
            if mode == "empty":
                check("X3", "SKIPPED", "empty mode")
            else:
                acts = [lab for lab in ran if lab.startswith("A")]
                ids = [j[0] for lab in acts for j in census[lab]]
                bad = [(lab, j[0], j[1]) for lab in acts for j in census[lab] if j[1] != "SUCCEEDED"]
                dupes = sorted({i for i in ids if ids.count(i) > 1})
                missing = [lab for lab in acts if not census[lab]]
                if bad or dupes or no_group:
                    check("X3", "FAIL", f"not SUCCEEDED {bad}; under two labels {dupes}; no group {no_group}")
                elif missing:
                    check("X3", "INCONCLUSIVE", "no recorded job for " + ", ".join(missing))
                else:
                    check("X3", "PASS")

    # S11 Summary and exit
    for cid in CHECK_ORDER:
        st, why = status.get(cid, "SKIPPED"), detail.get(cid, "")
        if st == "PASS":
            print(f"CHECK {cid} PASS")
        elif st == "SKIPPED":
            print(f"CHECK {cid} SKIPPED ({why})")
        else:
            print(f"CHECK {cid} {st}: {why}")
    business = [c for c in CHECK_ORDER if not c.startswith(("Q", "X")) and status.get(c, "SKIPPED") != "SKIPPED"]
    if mode != "mutation" and all(status[c] == "PASS" for c in business):
        print("BUSINESS OK")
    if all(status.get(q) == "PASS" for q in ["Q1", "Q2", "Q3", "Q4", "Q5", "Q6"]):
        print("PLAN OK")
    failed = [c for c in CHECK_ORDER if status.get(c) == "FAIL"]
    inconclusive = [c for c in CHECK_ORDER if status.get(c) == "INCONCLUSIVE"]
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
