"""Healix Chapter 9: where the code runs, and the week's bookings laid out four ways.

Exercise b1-hx-ch09-ex01 (spec v2), chapter Draft v3 Section 9.4.2 (S1-S12).
Wave 2 session S01 pack (D-142; Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root:
    python labs/ch09/healix_layouts.py [--empty | --mutation] [--pause]
Exit codes: 0 OK, 1 any FAIL, 2 usage (before Spark starts), 3 INCONCLUSIVE.
Assertions are counts, plan facts, partition layouts and process IDs only.
Durations are never measured or asserted. No speed claim is made.
"""
import contextlib
import io
import os
import re
import socket
import sys
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch09-layouts"
INPUTS = {
    "normal": "data/healix/ch09/appointments.csv",
    "empty": "data/healix/ch09/appointments_empty.csv",
    "mutation": "output/ch09/mutation/appointments_m1.csv",
}
LOOKUP_PATH = "data/healix/ch09/facilities.csv"
STATUSES = ("booked", "attended", "did_not_attend", "cancelled", "rescheduled")
EXPECTED_TZ = "Australia/Sydney"

EXPECTED_TOTALS = (60000, 51423, 8571, 6)  # input, bookings, cancelled, missing_facility (V3)
EXPECTED_CLINICS = {"HX-BLK": 5143, "HX-CBD": 41137, "HX-PAR": 5143}   # V1
MUTATION_CLINICS = {"HX-BLK": 5143, "HX-CBD": 41138, "HX-PAR": 5142}   # M1
EXPECTED_CROSS_MIDNIGHT = {"normal": 15429, "mutation": 15429, "empty": 0}  # C3
EXPECTED_FINGERPRINT = "HX-BLK=Australia/Sydney;HX-CBD=Australia/Sydney;HX-PAR=Australia/Sydney"
LAYOUT_NAMES = ["L0 as read", "L1 repartition(4)", 'L2 repartition(4, "facility_key")', "L3 coalesce(1)"]
LAYOUT_PARTITIONS = {1: 4, 2: 4, 3: 1}     # L1-L3 partition counts (L0 recorded only)
CLINIC_COLUMNS = ("HX-BLK", "HX-CBD", "HX-PAR")

# Label register (Section 9.4.2): one label per Spark call; group ch09-<label>-<slug>.
LABELS = [
    ("I1", "define-reads", "define the two reads"),
    ("A1", "extract-checks", "extract checks (one aggregate collect)"),
    ("A2", "lookup-checks", "lookup checks (one collect)"),
    ("P1", "construct", "construct bookings_in, L0-L3; broadcast variable and accumulators"),
    ("P2", "explain-l1", "L1.explain(mode=formatted)"),
    ("P3", "explain-l2", "L2.explain(mode=formatted)"),
    ("P4", "explain-l3", "L3.explain(mode=formatted)"),
    ("A3", "measure-l0", "L0.foreachPartition(measure_0)"),
    ("A4", "measure-l1", "L1.foreachPartition(measure_1)"),
    ("A5", "measure-l2", "L2.foreachPartition(measure_2)"),
    ("A6", "measure-l3", "L3.foreachPartition(measure_3)"),
    ("A7", "count-global", "bookings_in.foreachPartition(count_global)"),
    ("A8", "count-acc", "bookings_in.foreachPartition(count_acc)"),
]
GROUP = {lab: "ch09-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8")
LAYOUT_ACTION = {0: "A3", 1: "A4", 2: "A5", 3: "A6"}

# Plan-check patterns (Q1-Q4) and the Chapter 7 recognition rules (a)-(d).
PHYSICAL_HEADER = "== Physical Plan =="
DETAIL_HEADER_RE = re.compile(r"^\((\d+)\) (\S.*?)\s*$")
TREE_NUMBER_RE = re.compile(r"\((\d+)\)\s*$")
Q2_ARGS_RE = re.compile(r"^RoundRobinPartitioning\(4\)")
Q3_ARGS_RE = re.compile(r"^hashpartitioning\(facility_key#\d+, 4\)")

CHECK_ORDER = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "V1", "V3", "E1", "E2", "M1",
               "Q1", "Q2", "Q3", "Q4", "L0", "L1", "L2", "L3", "C1", "C2", "C3", "C4", "X1", "X2", "X3"]
BUSINESS_IDS = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "V1", "V3", "E1", "E2"]
USAGE = "usage: healix_layouts.py [--empty | --mutation] [--pause]"

# Driver objects the task functions refer to (assigned in P1; copies travel with each task).
layout_acc_0 = layout_acc_1 = layout_acc_2 = layout_acc_3 = None
rows_seen = None
cross_midnight = None
worker_info = None
tz_bc = None
driver_counter = 0
cross_midnight_count = 0


# S2 Arguments -----------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause, seen = None, False, set()
    for arg in argv:
        if arg in seen:
            return None
        seen.add(arg)
        if arg in ("--empty", "--mutation"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--pause":
            pause = True
        else:
            return None
    return (mode or "normal", pause)


class Checks:
    def __init__(self):
        self.results = {}

    def put(self, cid, status, detail=""):
        self.results[cid] = (status, detail)

    def status(self, cid):
        return self.results.get(cid, ("SKIPPED", "not run"))[0]

    def line(self, cid):
        status, detail = self.results.get(cid, ("SKIPPED", "not run"))
        if status == "SKIPPED":
            return "CHECK %s SKIPPED (%s)" % (cid, detail)
        if status == "PASS":
            return "CHECK %s PASS" % cid + (" (%s)" % detail if detail else "")
        return "CHECK %s %s: %s" % (cid, status, detail)


def is_int(value):
    return type(value) is int


# Task-side functions (S9, S10): module-level, run in Python workers ----------------
def is_cross_midnight(start_epoch_s, tz):
    """Clinic-local date differs from the UTC date; explicit zones only (Section 9.5.6)."""
    return (datetime.fromtimestamp(start_epoch_s, ZoneInfo(tz)).date()
            != datetime.fromtimestamp(start_epoch_s, timezone.utc).date())


def layout_record(rows):
    from pyspark import TaskContext
    n, clinics = 0, {}
    for row in rows:
        n += 1
        clinics[row["facility_key"]] = clinics.get(row["facility_key"], 0) + 1
    return {"partition": TaskContext.get().partitionId(), "rows": n, "clinics": clinics,
            "pid": os.getpid(), "host": socket.gethostname()}


def measure_0(rows):
    layout_acc_0.add([layout_record(rows)])


def measure_1(rows):
    layout_acc_1.add([layout_record(rows)])


def measure_2(rows):
    layout_acc_2.add([layout_record(rows)])


def measure_3(rows):
    layout_acc_3.add([layout_record(rows)])


def count_global(rows):
    """A7, the closure demonstration: changes this worker's copy of driver_counter only."""
    global driver_counter
    from pyspark import TaskContext
    tzmap = tz_bc.value
    for row in rows:
        if is_cross_midnight(row["start_epoch_s"], tzmap[row["facility_key"]]):
            driver_counter += 1
    worker_info.add([{"action": "A7", "partition": TaskContext.get().partitionId(),
                      "pid": os.getpid(), "host": socket.gethostname()}])


def count_acc(rows):
    """A8: accumulators added to inside an action; the broadcast dictionary read with .value."""
    global cross_midnight_count
    from pyspark import TaskContext
    tzmap = tz_bc.value
    fingerprint = ";".join("%s=%s" % (k, tzmap[k]) for k in sorted(tzmap))
    for row in rows:
        rows_seen.add(1)
        if is_cross_midnight(row["start_epoch_s"], tzmap[row["facility_key"]]):
            cross_midnight_count += 1
    worker_info.add([{"action": "A8", "partition": TaskContext.get().partitionId(),
                      "pid": os.getpid(), "host": socket.gethostname(), "fingerprint": fingerprint}])


# Plan recognition and Q1-Q4 ------------------------------------------------------
def split_plan(text):
    """Return (reason_or_None, tree_numbers, blocks) where blocks = [(n, name, lines)]."""
    if not text or not text.strip():
        return "empty", [], []
    lines = text.splitlines()
    stripped = [ln.strip() for ln in lines]
    if PHYSICAL_HEADER not in stripped:
        return "b", [], []
    i = stripped.index(PHYSICAL_HEADER) + 1
    tree = []
    while i < len(lines) and lines[i].strip() != "":
        tree.append(lines[i])
        i += 1
    tree_numbers = [int(m.group(1)) for m in (TREE_NUMBER_RE.search(t) for t in tree) if m]
    blocks, current = [], None
    for ln in lines[i:]:
        m = DETAIL_HEADER_RE.match(ln)
        if m:
            current = (int(m.group(1)), m.group(2).strip(), [])
            blocks.append(current)
        elif current is not None:
            current[2].append(ln)
    if not tree_numbers:
        return "c", tree_numbers, blocks
    for n in tree_numbers:
        if sum(1 for b in blocks if b[0] == n) != 1:
            return "d", tree_numbers, blocks
    return None, tree_numbers, blocks


def block_arguments(block):
    for ln in block[2]:
        if ln.startswith("Arguments:"):
            return ln[len("Arguments:"):].strip()
    return ""


def plan_checks(texts, checks):
    """texts: {"P2": ..., "P3": ..., "P4": ...}. Fail closed."""
    parsed = {lab: split_plan(texts.get(lab, "")) for lab in ("P2", "P3", "P4")}
    q1 = None
    for lab in ("P2", "P3", "P4"):
        reason = parsed[lab][0]
        if reason == "empty":
            q1 = "plan text empty: %s" % lab
            break
        if reason is not None:
            q1 = "plan text not recognised: %s %s" % (lab, reason)
            break
    checks.put("Q1", "FAIL" if q1 else "PASS", q1 or "P2, P3, P4 recognised")

    def exchange_check(cid, lab, pattern, name):
        reason, _, blocks = parsed[lab]
        if reason is not None:
            checks.put(cid, "FAIL", "plan text empty: %s" % lab if reason == "empty"
                       else "plan text not recognised: %s %s" % (lab, reason))
            return
        ex = [b for b in blocks if b[1] == "Exchange"]
        if len(ex) != 1:
            checks.put(cid, "FAIL", "exchange blocks=%d" % len(ex))
            return
        args = block_arguments(ex[0])
        if pattern.match(args):
            checks.put(cid, "PASS", args)
        else:
            checks.put(cid, "FAIL", "exchange is not %s: %s" % (name, args))

    exchange_check("Q2", "P2", Q2_ARGS_RE, "RoundRobinPartitioning(4)")
    exchange_check("Q3", "P3", Q3_ARGS_RE, "hashpartitioning(facility_key, 4)")
    reason, _, blocks = parsed["P4"]
    if reason is not None:
        checks.put("Q4", "FAIL", "plan text empty: P4" if reason == "empty"
                   else "plan text not recognised: P4 %s" % reason)
    elif any(b[1] == "Exchange" for b in blocks):
        checks.put("Q4", "FAIL", "exchange present")
    else:
        co = [b for b in blocks if b[1] == "Coalesce"]
        if len(co) != 1:
            checks.put("Q4", "FAIL", "coalesce blocks=%d" % len(co))
        elif block_arguments(co[0]) != "1":
            checks.put("Q4", "FAIL", "coalesce arguments: %s" % block_arguments(co[0]))
        else:
            checks.put("Q4", "PASS", "no Exchange; Coalesce arguments 1 (narrow)")


# Layout measurement completeness (Section 9.4.4) ----------------------------------
def incomplete_reason(records, action_ok):
    """None if the measurement is complete, else the first reason that applies. Never repairs."""
    if not action_ok:
        return "action failed"
    for rec in records:
        if not isinstance(rec, dict):
            return "record not a dictionary"
        if not is_int(rec.get("partition")) or rec["partition"] < 0:
            return "partition not an integer >= 0"
        if not is_int(rec.get("rows")) or rec["rows"] < 0:
            return "partition %s rows not an integer >= 0" % rec["partition"]
        clinics = rec.get("clinics")
        if not isinstance(clinics, dict) or not all(isinstance(k, str) and is_int(v) and v > 0
                                                    for k, v in clinics.items()):
            return "partition %d clinics malformed" % rec["partition"]
        if sum(clinics.values()) != rec["rows"]:
            return "partition %d clinics sum %d != rows %d" % (rec["partition"], sum(clinics.values()), rec["rows"])
        if not is_int(rec.get("pid")):
            return "partition %d pid not an integer" % rec["partition"]
        if not isinstance(rec.get("host"), str):
            return "partition %d host not a string" % rec["partition"]
    seen = {}
    for rec in records:
        seen[rec["partition"]] = seen.get(rec["partition"], 0) + 1
    for p in sorted(seen):
        if seen[p] > 1:
            return "partition %d recorded %d times" % (p, seen[p])
    n = len(records)
    if sorted(seen) != list(range(n)):
        return "partitions not 0..%d" % (n - 1)
    return None


def clinic_totals(records):
    totals = {}
    for rec in records:
        for k, v in rec["clinics"].items():
            totals[k] = totals.get(k, 0) + v
    return totals


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def main(argv):
    global layout_acc_0, layout_acc_1, layout_acc_2, layout_acc_3
    global rows_seen, cross_midnight, worker_info, tz_bc, driver_counter
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    print("mode: %s" % mode)

    import pyspark
    from pyspark.accumulators import AccumulatorParam
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    class ListParam(AccumulatorParam):
        """List accumulator: tasks add lists of records; only the driver reads the total."""
        def zero(self, value):
            return []

        def addInPlace(self, value1, value2):
            value1.extend(value2)
            return value1

    # S3 Schemas ------------------------------------------------------------------
    extract_schema = StructType([
        StructField("appointment_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("facility_code", StringType(), True),
        StructField("scheduled_start_utc", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("extracted_at_utc", TimestampType(), True),
    ])
    lookup_schema = StructType([
        StructField("facility_code", StringType(), True),
        StructField("facility_name", StringType(), True),
        StructField("timezone", StringType(), True),
    ])

    # S4 Session and settings (no setting except the session time zone) -----------
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    checks = Checks()
    code = 1
    try:
        sc = spark.sparkContext
        ui_url = sc.uiWebUrl
        driver_pid, driver_host = os.getpid(), socket.gethostname()
        settings = {
            "pyspark": pyspark.__version__,
            "spark.version": spark.version,
            "spark.master": sc.master,
            "spark.sql.session.timeZone": spark.conf.get("spark.sql.session.timeZone"),
            "defaultParallelism": sc.defaultParallelism,
            "spark.sql.adaptive.enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "spark.sql.shuffle.partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "applicationId": sc.applicationId,
            "uiWebUrl": ui_url,
        }
        for key, value in settings.items():
            print("setting %s = %s" % (key, value))
        print("driver pid=%d host=%s" % (driver_pid, driver_host))
        v0_bad = []
        if settings["pyspark"] != "4.1.1" or settings["spark.version"] != "4.1.1":
            v0_bad.append("version %s/%s" % (settings["pyspark"], settings["spark.version"]))
        if settings["spark.master"] != "local[2]":
            v0_bad.append("master %s" % settings["spark.master"])
        if settings["spark.sql.session.timeZone"] != "UTC":
            v0_bad.append("timeZone %s" % settings["spark.sql.session.timeZone"])
        if str(settings["spark.sql.adaptive.enabled"]).lower() != "true":
            v0_bad.append("spark.sql.adaptive.enabled=%s" % settings["spark.sql.adaptive.enabled"])
        if str(settings["spark.sql.shuffle.partitions"]) != "200":
            v0_bad.append("spark.sql.shuffle.partitions=%s" % settings["spark.sql.shuffle.partitions"])
        if settings["defaultParallelism"] != 2:
            v0_bad.append("defaultParallelism=%s" % settings["defaultParallelism"])
        if v0_bad:
            checks.put("V0", "FAIL", "; ".join(v0_bad))
        else:
            checks.put("V0", "PASS", "4.1.1, local[2], UTC, AQE true, shuffle partitions 200, defaultParallelism 2")

        def reader(schema):
            return (spark.read.schema(schema)
                    .option("header", "true")
                    .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
                    .option("timeZone", "UTC")
                    .option("mode", "PERMISSIVE")
                    .option("enableDateTimeParsingFallback", "false")
                    .option("nullValue", "NULL")
                    .option("emptyValue", "")
                    .option("quote", '"')
                    .option("ignoreLeadingWhiteSpace", "false")
                    .option("ignoreTrailingWhiteSpace", "false"))

        ran, ok_actions, failed = {"I1"}, set(), []

        def act(label, fn):
            """Run one labelled action. On an exception: ACTION FAILED, and no further action."""
            sc.setJobGroup(GROUP[label], DESC[label])
            ran.add(label)
            try:
                result = fn()
            except Exception as exc:  # the class is printed; the checks report it
                failed.append(label)
                print("ACTION FAILED %s: %s" % (label, exc.__class__.__name__))
                detail = [ln for ln in str(exc).splitlines() if ln.strip()]
                hits = ([ln.strip() for ln in detail if "VALUE_NOT_ACCESSIBLE" in ln]
                        or [ln.strip() for ln in detail if re.search(r"\[[A-Z_]+\]", ln)]
                        or [ln.strip() for ln in detail if "Error:" in ln])
                print("action error detail: %s" % ((hits or detail or ["-"])[0 if hits else -1][:300]))
                return False, None
            ok_actions.add(label)
            return True, result

        # S5 I1 define reads ------------------------------------------------------
        sc.setJobGroup(GROUP["I1"], DESC["I1"])
        extract = reader(extract_schema).csv(INPUTS[mode])
        lookup = reader(lookup_schema).csv(LOOKUP_PATH)
        facility_key = F.when(F.trim(F.col("facility_code")) == "", F.lit(None)).otherwise(
            F.trim(F.col("facility_code")))

        # S6 A1, A2 read checks -----------------------------------------------------
        ok1, a1 = act("A1", lambda: extract.agg(
            F.count(F.lit(1)).alias("rows"),
            F.coalesce(F.sum(F.when(F.col("appointment_id").isNull(), 1).otherwise(0)), F.lit(0)).alias("null_id"),
            F.countDistinct("appointment_id").alias("distinct_id"),
            F.coalesce(F.sum(F.when(F.col("scheduled_start_utc").isNull(), 1).otherwise(0)), F.lit(0)).alias("null_start"),
            F.coalesce(F.sum(F.when(F.col("status").isNull() | ~F.col("status").isin(*STATUSES), 1).otherwise(0)), F.lit(0)).alias("bad_status"),
            F.coalesce(F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)), F.lit(0)).alias("cancelled"),
            F.coalesce(F.sum(F.when((F.col("status") != "cancelled") & facility_key.isNull(), 1).otherwise(0)), F.lit(0)).alias("missing_facility"),
        ).collect()[0])
        ok2, lookup_rows = (act("A2", lambda: lookup.select("facility_code", "timezone").collect())
                            if ok1 else (False, None))
        stopped = None
        n_rows = n_cancelled = n_missing = 0
        tz_dict = {}
        if not ok1 or not ok2:
            lab = failed[0]
            for cid in ("R1", "R2", "R3", "R4", "F1", "F2", "F3"):
                needs = "A1" if cid.startswith("R") else "A2"
                if needs == lab:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                elif needs in ok_actions:
                    pass
                else:
                    checks.put(cid, "SKIPPED", "stopped after failed action %s" % lab)
            stopped = "stopped after failed action %s" % lab
        if ok1:
            n_rows, n_cancelled, n_missing = a1["rows"], a1["cancelled"], a1["missing_facility"]
            checks.put("R1", "PASS" if a1["null_id"] == 0 else "FAIL", "null appointment_id=%d" % a1["null_id"])
            nonnull = n_rows - a1["null_id"]
            checks.put("R2", "PASS" if a1["distinct_id"] == nonnull else "FAIL",
                       "distinct appointment_id=%d of %d" % (a1["distinct_id"], nonnull))
            checks.put("R3", "PASS" if a1["null_start"] == 0 else "FAIL",
                       "null scheduled_start_utc=%d" % a1["null_start"])
            checks.put("R4", "PASS" if a1["bad_status"] == 0 else "FAIL",
                       "out-of-vocabulary status=%d" % a1["bad_status"])
        if ok2:
            codes = [r["facility_code"] for r in lookup_rows]
            null_code = sum(1 for c in codes if c is None)
            nonnull_codes = [c for c in codes if c is not None]
            bad_tz = sum(1 for r in lookup_rows if r["timezone"] != EXPECTED_TZ)
            checks.put("F1", "PASS" if null_code == 0 else "FAIL", "null facility_code=%d" % null_code)
            checks.put("F2", "PASS" if len(set(nonnull_codes)) == len(nonnull_codes) else "FAIL",
                       "distinct facility_code=%d of %d" % (len(set(nonnull_codes)), len(nonnull_codes)))
            checks.put("F3", "PASS" if bad_tz == 0 else "FAIL", "timezone not %s=%d" % (EXPECTED_TZ, bad_tz))
            tz_dict = {r["facility_code"]: r["timezone"] for r in lookup_rows if r["facility_code"] is not None}
        if stopped is None and any(checks.status(c) == "FAIL" for c in ("R1", "R2", "R3", "R4", "F1", "F2", "F3")):
            stopped = "stopped after read checks"
        bookings_expected = n_rows - n_cancelled - n_missing   # bookings from A1's counts
        driver_fingerprint = ";".join("%s=%s" % (k, tz_dict[k]) for k in sorted(tz_dict))

        texts = {}
        records = {k: [] for k in range(4)}
        info = []
        counter_after_a7 = None
        rows_seen_value = cm_value = None

        if stopped is None:
            # S7 P1 construct (definitions only; no action, no .rdd, no collect) -------------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            bookings_in = (extract.withColumn("facility_key", facility_key)
                           .where((F.col("status") != "cancelled") & F.col("facility_key").isNotNull())
                           .select("appointment_id", "facility_key",
                                   F.unix_seconds(F.col("scheduled_start_utc")).alias("start_epoch_s")))
            L0 = bookings_in
            L1 = bookings_in.repartition(4)
            L2 = bookings_in.repartition(4, "facility_key")
            L3 = bookings_in.coalesce(1)
            tz_bc = sc.broadcast(dict(tz_dict))
            layout_acc_0 = sc.accumulator([], ListParam())
            layout_acc_1 = sc.accumulator([], ListParam())
            layout_acc_2 = sc.accumulator([], ListParam())
            layout_acc_3 = sc.accumulator([], ListParam())
            rows_seen = sc.accumulator(0)
            cross_midnight = sc.accumulator(0)
            worker_info = sc.accumulator([], ListParam())
            driver_counter = 0
            ran.add("P1")

            # S8 P2-P4 explain and capture -----------------------------------------------
            for lab, df in (("P2", L1), ("P3", L2), ("P4", L3)):
                sc.setJobGroup(GROUP[lab], DESC[lab])
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    df.explain(mode="formatted")
                texts[lab] = buf.getvalue()
                ran.add(lab)
                print("%s formatted plan (captured):" % lab)
                print(texts[lab], end="" if texts[lab].endswith("\n") else "\n")
            plan_checks(texts, checks)

            # S9 A3-A6 measure the layouts; S10 A7, A8 where Python runs ---------------
            steps = [("A3", lambda: L0.foreachPartition(measure_0)),
                     ("A4", lambda: L1.foreachPartition(measure_1)),
                     ("A5", lambda: L2.foreachPartition(measure_2)),
                     ("A6", lambda: L3.foreachPartition(measure_3)),
                     ("A7", lambda: bookings_in.foreachPartition(count_global)),
                     ("A8", lambda: bookings_in.foreachPartition(count_acc))]
            for lab, fn in steps:
                if failed:
                    break
                act(lab, fn)
                if lab == "A7" and lab in ok_actions:
                    counter_after_a7 = driver_counter
            records = {0: list(layout_acc_0.value), 1: list(layout_acc_1.value),
                       2: list(layout_acc_2.value), 3: list(layout_acc_3.value)}
            info = list(worker_info.value)
            rows_seen_value = rows_seen.value
            cm_value = cross_midnight_count
        elif stopped == "stopped after read checks":
            for cid in CHECK_ORDER[CHECK_ORDER.index("V1"):]:
                checks.put(cid, "SKIPPED", stopped)

        # S11 census (status tracker; no new Spark work) -------------------------------
        tracker = sc.statusTracker()
        census = {}
        for lab, _, _ in LABELS:
            infos = []
            for jid in sorted(tracker.getJobIdsForGroup(GROUP[lab])):
                ji = tracker.getJobInfo(jid)
                infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
            census[lab] = infos
        no_group_infos = []
        for jid in sorted(tracker.getJobIdsForGroup(None)):
            ji = tracker.getJobInfo(jid)
            no_group_infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
        rows = []
        for lab, _, _ in LABELS:
            infos = census[lab]
            if lab not in ran:
                outcome = "not run"
            elif lab in ("P1", "P2", "P3", "P4"):
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab == "I1":
                outcome = "recorded"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab, len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        if stopped == "stopped after read checks":
            print("input=%d bookings=%d cancelled=%d missing_facility=%d" % (n_rows, 0, n_cancelled, n_missing))
        elif stopped is None:
            # Measurement completeness per layout (fail closed, never repaired).
            reasons = {}
            for k in range(4):
                lab = LAYOUT_ACTION[k]
                if lab in failed:
                    reasons[k] = "action failed"
                elif lab not in ok_actions:
                    reasons[k] = "not run"
                else:
                    reasons[k] = incomplete_reason(records[k], True)
            l0_sum = sum(r["rows"] for r in records[0] if isinstance(r, dict) and is_int(r.get("rows")))
            print("input=%d bookings=%d cancelled=%d missing_facility=%d" % (n_rows, l0_sum, n_cancelled, n_missing))

            # Layout table: one row per layout and partition, sorted by layout then partition.
            table = []
            for k in range(4):
                for rec in sorted((r for r in records[k] if isinstance(r, dict)),
                                  key=lambda r: (r.get("partition") if is_int(r.get("partition")) else -1)):
                    clinics = rec.get("clinics") if isinstance(rec.get("clinics"), dict) else {}
                    other = sum(v for c, v in clinics.items() if c not in CLINIC_COLUMNS)
                    table.append((LAYOUT_NAMES[k], rec.get("partition"), rec.get("rows"),
                                  *(clinics.get(c, 0) for c in CLINIC_COLUMNS), other))
            print("layout table:")
            print(fmt_table(("layout", "partition", "rows") + CLINIC_COLUMNS + ("other",), table))
            for k in range(4):
                rs = [r.get("rows") for r in records[k] if isinstance(r, dict) and is_int(r.get("rows"))]
                if rs:
                    print("LAYOUT L%d: partitions=%d rows=%d min=%d max=%d" % (k, len(records[k]), sum(rs), min(rs), max(rs)))
                else:
                    print("LAYOUT L%d: partitions=%d rows=0 min=- max=- (%s)" % (k, len(records[k]), reasons[k] or "no records"))

            # Worker table (A3-A8).
            per_action = {lab: [] for lab in ("A3", "A4", "A5", "A6", "A7", "A8")}
            for k in range(4):
                per_action[LAYOUT_ACTION[k]] = [r for r in records[k] if isinstance(r, dict)]
            for r in info:
                if isinstance(r, dict) and r.get("action") in ("A7", "A8"):
                    per_action[r["action"]].append(r)
            wrows, all_pids = [], set()
            for lab in ("A3", "A4", "A5", "A6", "A7", "A8"):
                pids = sorted(set(r.get("pid") for r in per_action[lab]), key=str)
                hosts = sorted(set(str(r.get("host")) for r in per_action[lab]))
                all_pids.update(pids)
                wrows.append((lab, len(per_action[lab]), ",".join(str(p) for p in pids) or "-",
                              ",".join(hosts) or "-"))
            print("worker table:")
            print(fmt_table(("action", "task records", "worker pids", "hosts"), wrows))
            print("driver pid=%d host=%s" % (driver_pid, driver_host))
            print("workers distinct_pids=%d (recorded, never asserted)" % len(all_pids))
            print("driver_counter after A7 = %s" % ("-" if counter_after_a7 is None else counter_after_a7))
            print("rows_seen = %s" % ("-" if "A8" not in ok_actions else rows_seen_value))
            print("cross_midnight = %s" % ("-" if "A8" not in ok_actions else cm_value))

            def need(labels):
                """None if every label succeeded; else (status, detail) per the Stops rules."""
                for lab in labels:
                    if lab in failed:
                        return ("FAIL", "action failed: %s" % lab)
                for lab in labels:
                    if lab not in ok_actions:
                        return ("SKIPPED", "stopped after failed action %s" % failed[0])
                return None

            def totals_check(cid, expected):
                blocked = need(("A3", "A4", "A5", "A6"))
                if blocked:
                    checks.put(cid, *blocked)
                    return
                for k in range(4):
                    if reasons[k] is not None:
                        checks.put(cid, "FAIL", "layout L%d measurement incomplete: %s" % (k, reasons[k]))
                        return
                    found = clinic_totals(records[k])
                    if found != expected:
                        checks.put(cid, "FAIL", "layout L%d clinics %s" % (k, ", ".join(
                            "%s=%d" % (c, found[c]) for c in sorted(found)) or "none"))
                        return
                checks.put(cid, "PASS", "every layout: %s" % ", ".join("%s=%d" % kv for kv in sorted(expected.items())))

            # Business checks V1, V3, E1, E2, M1 -----------------------------------------
            if mode == "normal":
                totals_check("V1", EXPECTED_CLINICS)
            else:
                checks.put("V1", "SKIPPED", "%s mode" % mode)
            if mode in ("normal", "mutation"):
                blocked = need(("A3",))
                if blocked:
                    checks.put("V3", *blocked)
                elif reasons[0] is not None:
                    checks.put("V3", "FAIL", "no input layout (L0 measurement incomplete: %s)" % reasons[0])
                else:
                    recon = "%d = %d + %d + %d" % (n_rows, l0_sum, n_cancelled, n_missing)
                    ok = (n_rows, l0_sum, n_cancelled, n_missing) == EXPECTED_TOTALS and \
                        n_rows == l0_sum + n_cancelled + n_missing
                    checks.put("V3", "PASS" if ok else "FAIL", recon)
            else:
                checks.put("V3", "SKIPPED", "empty mode")
            if mode == "empty":
                blocked = need(("A3", "A4", "A5", "A6"))
                if blocked:
                    checks.put("E1", *blocked)
                else:
                    bad = [k for k in range(4) if reasons[k] is not None]
                    nonzero = [(k, r["partition"]) for k in range(4) if reasons[k] is None
                               for r in records[k] if r["rows"] != 0]
                    if bad:
                        checks.put("E1", "FAIL", "layout L%d measurement incomplete: %s" % (bad[0], reasons[bad[0]]))
                    elif nonzero:
                        checks.put("E1", "FAIL", "layout L%d partition %d not empty" % nonzero[0])
                    else:
                        checks.put("E1", "PASS", "every layout complete, every partition 0 rows")
                e2_ok = (n_rows, l0_sum, n_cancelled, n_missing) == (0, 0, 0, 0)
                checks.put("E2", "PASS" if e2_ok else "FAIL",
                           "%d = %d + %d + %d" % (n_rows, l0_sum, n_cancelled, n_missing))
            else:
                checks.put("E1", "SKIPPED", "%s mode" % mode)
                checks.put("E2", "SKIPPED", "%s mode" % mode)
            if mode == "mutation":
                totals_check("M1", MUTATION_CLINICS)
            else:
                checks.put("M1", "SKIPPED", "%s mode" % mode)

            # Layout checks L0-L3 -----------------------------------------------------------
            n_l0 = len(records[0]) if reasons[0] is None else None
            for k in range(4):
                cid = "L%d" % k
                blocked = need((LAYOUT_ACTION[k],))
                if blocked:
                    checks.put(cid, *blocked)
                    continue
                if reasons[k] is not None:
                    checks.put(cid, "FAIL", "layout L%d measurement incomplete: %s" % (k, reasons[k]))
                    continue
                n = len(records[k])
                total = sum(r["rows"] for r in records[k])
                if k == 0:
                    if n < 1:
                        checks.put(cid, "FAIL", "partitions=0")
                    elif total != bookings_expected:
                        checks.put(cid, "FAIL", "rows=%d expected %d" % (total, bookings_expected))
                    else:
                        checks.put(cid, "PASS", "partitions=%d recorded (not asserted); rows=%d" % (n, total))
                    continue
                if n != LAYOUT_PARTITIONS[k]:
                    checks.put(cid, "FAIL", "partitions=%d expected %d" % (n, LAYOUT_PARTITIONS[k]))
                    continue
                if total != bookings_expected:
                    checks.put(cid, "FAIL", "rows=%d expected %d" % (total, bookings_expected))
                    continue
                if k == 1:
                    if mode in ("normal", "mutation"):
                        if n_l0 is None:
                            checks.put(cid, "FAIL", "no input layout")
                            continue
                        rs = [r["rows"] for r in records[1]]
                        if max(rs) - min(rs) > n_l0:
                            checks.put(cid, "FAIL", "spread %d > %d" % (max(rs) - min(rs), n_l0))
                            continue
                        checks.put(cid, "PASS", "4 partitions, rows=%d, spread %d <= %d"
                                   % (total, max(rs) - min(rs), n_l0))
                    else:
                        checks.put(cid, "PASS", "4 partitions, rows=%d" % total)
                elif k == 2:
                    where = {}
                    for r in records[2]:
                        for c in r["clinics"]:
                            where.setdefault(c, []).append(r["partition"])
                    split = [c for c in sorted(where) if len(where[c]) != 1]
                    if split:
                        c = split[0]
                        checks.put(cid, "FAIL", "clinic %s in partitions %s" % (c, ",".join(str(p) for p in sorted(where[c]))))
                        continue
                    groups = sorted(((r["rows"], "+".join(sorted(r["clinics"]))) for r in records[2] if r["clinics"]),
                                    key=lambda g: (-g[0], g[1]))
                    grouping = " | ".join("%s %d" % (name, n) for n, name in groups) or "(no rows)"
                    print("L2 grouping found: %s" % grouping)
                    checks.put(cid, "PASS", "4 partitions, rows=%d, co-located: %s" % (total, grouping))
                else:
                    checks.put(cid, "PASS", "1 partition, rows=%d" % total)

            # Worker checks C1-C4 -----------------------------------------------------------
            blocked = need(("A7",))
            if blocked:
                checks.put("C1", *blocked)
            elif counter_after_a7 != 0:
                checks.put("C1", "FAIL", "driver_counter=%s" % counter_after_a7)
            else:
                checks.put("C1", "PASS", "driver_counter=0 after A7 (tasks changed copies)")
            blocked = need(("A8",))
            if blocked:
                checks.put("C2", *blocked)
                checks.put("C3", *blocked)
            else:
                if rows_seen_value != bookings_expected:
                    checks.put("C2", "FAIL", "rows_seen=%s expected %d" % (rows_seen_value, bookings_expected))
                else:
                    checks.put("C2", "PASS", "rows_seen=%d" % rows_seen_value)
                expected_cm = EXPECTED_CROSS_MIDNIGHT[mode]
                a8 = per_action["A8"]
                bad_fp = [r.get("fingerprint") for r in a8 if r.get("fingerprint") != driver_fingerprint]
                if cm_value != expected_cm:
                    checks.put("C3", "FAIL", "cross_midnight=%s expected %d" % (cm_value, expected_cm))
                elif not a8:
                    checks.put("C3", "FAIL", "no A8 task record")
                elif bad_fp:
                    checks.put("C3", "FAIL", "broadcast fingerprint %s" % bad_fp[0])
                elif driver_fingerprint != EXPECTED_FINGERPRINT:
                    checks.put("C3", "FAIL", "broadcast fingerprint %s" % driver_fingerprint)
                else:
                    checks.put("C3", "PASS", "cross_midnight=%d; %d A8 records carry %s"
                               % (cm_value, len(a8), driver_fingerprint))
            blocked = need(("A3", "A4", "A5", "A6", "A7"))
            if blocked:
                checks.put("C4", *blocked)
            else:
                recs = [r for lab in ("A3", "A4", "A5", "A6", "A7") for r in per_action[lab]]
                pids = set(r.get("pid") for r in recs if is_int(r.get("pid")))
                if not pids:
                    checks.put("C4", "FAIL", "no worker record")
                elif driver_pid in pids:
                    checks.put("C4", "FAIL", "task ran in driver process %d" % driver_pid)
                else:
                    checks.put("C4", "PASS", "%d distinct worker pids in A3-A7 (recorded), none = driver pid %d"
                               % (len(pids), driver_pid))
        else:
            print("input=%d bookings=0 cancelled=%d missing_facility=%d" % (n_rows, n_cancelled, n_missing))
            for cid in CHECK_ORDER[CHECK_ORDER.index("V1"):]:
                if cid not in checks.results:
                    checks.put(cid, "SKIPPED", stopped)

        # X1-X3 execution observations (Chapter 5 semantics) ---------------------------------
        if stopped is not None and stopped.startswith("stopped after read"):
            for cid in ("X1", "X2", "X3"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode == "mutation":
            for cid in ("X1", "X2", "X3"):
                checks.put(cid, "SKIPPED", "mutation mode")
        elif stopped is None:
            p1 = census["P1"]
            if p1:
                checks.put("X1", "FAIL", "plan_jobs=%d (%s: jobs %s)" % (len(p1), DESC["P1"],
                                                                       ",".join(str(j) for j, _ in p1)))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
            per = ["%s=%d" % (lab, len(census[lab])) for lab in ("P2", "P3", "P4")]
            if any(census[lab] for lab in ("P2", "P3", "P4")):
                checks.put("X2", "FAIL", "explain_jobs %s" % " ".join(per))
            else:
                checks.put("X2", "INCONCLUSIVE", "explain_jobs %s; no job recorded is not proof of zero jobs"
                           % " ".join(per))
            if mode == "normal":
                seen, dup, bad, silent = {}, [], [], []
                for lab, _, _ in LABELS:
                    for jid, status in census[lab]:
                        if jid in seen:
                            dup.append(jid)
                        seen[jid] = lab
                for lab in ACTION_LABELS:
                    if lab not in ran:
                        continue
                    if not census[lab]:
                        silent.append(lab)
                    for jid, status in census[lab]:
                        if status != "SUCCEEDED":
                            bad.append("%d:%s" % (jid, status))
                if bad or dup or no_group_infos:
                    checks.put("X3", "FAIL", "not succeeded=%s duplicate ids=%s no-group jobs=%s"
                               % (bad or "-", dup or "-", [j for j, _ in no_group_infos] or "-"))
                elif silent:
                    checks.put("X3", "INCONCLUSIVE", "no job recorded for %s" % ", ".join(silent))
                else:
                    checks.put("X3", "PASS", "every action label OBSERVED, all SUCCEEDED, no no-group job")
            else:
                checks.put("X3", "SKIPPED", "%s mode" % mode)
        else:
            for cid in ("X1", "X2", "X3"):
                checks.put(cid, "SKIPPED", stopped)

        # S12 summary, pause and exit ----------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None and not failed:
            business_required = [c for c in BUSINESS_IDS if checks.status(c) != "SKIPPED"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business_required):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("Q1", "Q2", "Q3", "Q4")):
                print("PLAN OK")
            if all(checks.status(c) == "PASS" for c in ("L0", "L1", "L2", "L3")):
                print("LAYOUT OK")
            if all(checks.status(c) == "PASS" for c in ("C1", "C2", "C3", "C4")):
                print("WORKERS OK")
        if failed_ids:
            print("VERIFY FAILED: %s" % ", ".join(failed_ids))
            code = 1
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        elif mode == "mutation":
            print("MUTATION OK")
            code = 0
        else:
            print("VERIFY OK (%s)" % mode)
            code = 0
        sys.stdout.flush()
        if pause:
            print("UI open at %s \u2014 press Enter to finish" % ui_url)
            sys.stdout.flush()
            try:
                input()
            except EOFError:
                pass
    finally:
        spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
