"""Healix Chapter 10: plan the week's read on paper, then prove it.

Exercise b1-hx-ch10-ex01 (spec v2), chapter Draft v3 Section 10.4.2 (S1-S12).
Wave 2 session S01 pack (D-142; Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root (the planner labs/ch10/partition_planner.py sits
beside this file and is imported after the arguments are read):
    python labs/ch10/healix_read_plan.py [--empty | --mutation] [--pause]
Exit codes: 0 OK, 1 any FAIL (or planner import failed), 2 usage (before Spark
starts), 3 INCONCLUSIVE. Assertions are counts, plans, partition layouts and
executor facts only. Durations are never measured or asserted; no speed claim.
"""
import json
import os
import re
import socket
import sys
import time
import urllib.error
import urllib.request

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch10-read-plan"
MAIN, PARTNER, WEST, LATE = "hx-main-feed.csv", "hx-partner-feed.csv", "hx-west-feed.csv", "hx-late-feed.csv"
DROP = os.path.join("data", "healix", "ch10", "drop")
LATE_DIR = os.path.join("data", "healix", "ch10", "late")
INPUTS = {  # explicit file lists in name order, never a directory glob
    "normal": [os.path.join(DROP, MAIN), os.path.join(DROP, PARTNER), os.path.join(DROP, WEST)],
    "mutation": [os.path.join(DROP, MAIN), os.path.join(DROP, PARTNER), os.path.join(DROP, WEST),
                 os.path.join(LATE_DIR, LATE)],
    "empty": [os.path.join(LATE_DIR, LATE)],
}
LOOKUP_PATH = os.path.join("data", "healix", "ch10", "facilities.csv")
STATUSES = ("booked", "attended", "did_not_attend", "cancelled", "rescheduled")
EXPECTED_TZ = "Australia/Sydney"
EXPECTED_TOTALS = (60000, 51423, 8571, 6)  # input, bookings, cancelled, missing_facility (V3, M1)
EXPECTED_CLINICS = {"HX-BLK": 5143, "HX-CBD": 41137, "HX-PAR": 5143}  # V1, M1
CLINIC_COLUMNS = ("HX-BLK", "HX-CBD", "HX-PAR")
CH09_FILE_BYTES = 4465761  # Chapter 9's appointments.csv (PL0)
PL0_SPLIT = 4330032
PL0_PLAN = [[("appointments.csv", 0, 4330032)], [("appointments.csv", 4330032, 135729)]]

MAX_PB = "spark.sql.files.maxPartitionBytes"
OPEN_COST = "spark.sql.files.openCostInBytes"
MIN_PN = "spark.sql.files.minPartitionNum"
MAX_PN = "spark.sql.files.maxPartitionNum"
LEAF_DP = "spark.sql.leafNodeDefaultParallelism"
DEFAULT_MAX_PB, DEFAULT_OPEN_COST = 134217728, 4194304
# The settings grid (fixed in this chapter); values are plain byte counts.
SETTINGS = {
    1: {},
    2: {MAX_PB: "1048576"},
    3: {MAX_PB: "2097152", OPEN_COST: "65536"},
    4: {MIN_PN: "16"},
}
READ_KEYS = (MAX_PB, OPEN_COST, MIN_PN)

# Spec tables (Section 10.4.3): split, plan pieces, and rows per partition with rows per file.
M, P, W, L = 2679474, 893229, 893226, 84
SPEC_SPLIT = {
    "normal": {1: 8524420, 2: 1048576, 3: 2097152, 4: 4194304},
    "mutation": {1: 10621614, 2: 1048576, 3: 2097152, 4: 4194304},
    "empty": {1: 4194304, 2: 1048576, 3: 65536, 4: 4194304},
}
SPEC_PLAN = {
    "normal": {
        1: [[(MAIN, 0, M), (PARTNER, 0, P)], [(WEST, 0, W)]],
        2: [[(MAIN, 0, 1048576)], [(MAIN, 1048576, 1048576)], [(PARTNER, 0, P)], [(WEST, 0, W)],
            [(MAIN, 2097152, 582322)]],
        3: [[(MAIN, 0, 2097152)], [(PARTNER, 0, P), (WEST, 0, W)], [(MAIN, 2097152, 582322)]],
        4: [[(MAIN, 0, M)], [(PARTNER, 0, P)], [(WEST, 0, W)]],
    },
    "mutation": {
        1: [[(MAIN, 0, M), (PARTNER, 0, P)], [(WEST, 0, W), (LATE, 0, L)]],
        2: [[(MAIN, 0, 1048576)], [(MAIN, 1048576, 1048576)], [(PARTNER, 0, P)], [(WEST, 0, W)],
            [(MAIN, 2097152, 582322)], [(LATE, 0, L)]],
        3: [[(MAIN, 0, 2097152)], [(PARTNER, 0, P), (WEST, 0, W)], [(MAIN, 2097152, 582322), (LATE, 0, L)]],
        4: [[(MAIN, 0, M)], [(PARTNER, 0, P)], [(WEST, 0, W)], [(LATE, 0, L)]],
    },
    "empty": {k: [[(LATE, 0, L)]] for k in (1, 2, 3, 4)},
}
SPEC_ROWS = {  # setting -> [(rows, {file: rows})] by partition; zero-row files do not appear
    "normal": {
        1: [(48000, {MAIN: 36000, PARTNER: 12000}), (12000, {WEST: 12000})],
        2: [(14088, {MAIN: 14088}), (14088, {MAIN: 14088}), (12000, {PARTNER: 12000}),
            (12000, {WEST: 12000}), (7824, {MAIN: 7824})],
        3: [(28176, {MAIN: 28176}), (24000, {PARTNER: 12000, WEST: 12000}), (7824, {MAIN: 7824})],
        4: [(36000, {MAIN: 36000}), (12000, {PARTNER: 12000}), (12000, {WEST: 12000})],
    },
    "mutation": {
        1: [(48000, {MAIN: 36000, PARTNER: 12000}), (12000, {WEST: 12000})],
        2: [(14088, {MAIN: 14088}), (14088, {MAIN: 14088}), (12000, {PARTNER: 12000}),
            (12000, {WEST: 12000}), (7824, {MAIN: 7824}), (0, {})],
        3: [(28176, {MAIN: 28176}), (24000, {PARTNER: 12000, WEST: 12000}), (7824, {MAIN: 7824})],
        4: [(36000, {MAIN: 36000}), (12000, {PARTNER: 12000}), (12000, {WEST: 12000}), (0, {})],
    },
    "empty": {k: [(0, {})] for k in (1, 2, 3, 4)},
}

# Label register (Section 10.4.2): one label per Spark call (P1 is a block); group ch10-<label>-<slug>.
LABELS = [
    ("I1", "define-reads", "define the two reads"),
    ("A1", "feed-checks", "feed checks (one aggregate collect)"),
    ("A2", "lookup-checks", "lookup checks (one collect)"),
    ("P1", "plan-on-paper", "plan on paper (settings read; your planner)"),
    ("I2", "define-s1", "S1: define fresh read"),
    ("A3", "measure-s1", "S1: read1.foreachPartition(measure_1)"),
    ("I3", "define-s2", "S2: define fresh read"),
    ("A4", "measure-s2", "S2: read2.foreachPartition(measure_2)"),
    ("I4", "define-s3", "S3: define fresh read"),
    ("A5", "measure-s3", "S3: read3.foreachPartition(measure_3)"),
    ("I5", "define-s4", "S4: define fresh read"),
    ("A6", "measure-s4", "S4: read4.foreachPartition(measure_4)"),
]
GROUP = {lab: "ch10-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6")
DEFINE_LABEL = {1: "I2", 2: "I3", 3: "I4", 4: "I5"}
MEASURE_LABEL = {1: "A3", 2: "A4", 3: "A5", 4: "A6"}

EXECUTORS_DEADLINE_S = 10.0   # Chapter 8's bounded wait: one monotonic deadline
EXECUTORS_REQUEST_CAP_S = 2.0  # each request's timeout = min(2 s, the time remaining)

CHECK_ORDER = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "V1", "V3", "E1", "E2", "M1",
               "PL0", "PL1", "PL2", "PL3", "PL4", "K1", "K2", "K3", "K4", "D1", "D2", "D3", "D4",
               "H1", "H2", "H3", "X1", "X3"]
BUSINESS_IDS = ["V0", "R1", "R2", "R3", "R4", "F1", "F2", "F3", "V1", "V3", "E1", "E2"]
USAGE = "usage: healix_read_plan.py [--empty | --mutation] [--pause]"
SIZE_RE = re.compile(r"^(\d+)(b|k|kb|m|mb|g|gb)?$", re.I)
UNIT = {None: 1, "b": 1, "k": 1024, "kb": 1024, "m": 1024 ** 2, "mb": 1024 ** 2, "g": 1024 ** 3, "gb": 1024 ** 3}

# Driver objects the task functions refer to (assigned before each action; copies travel with each task).
layout_acc_1 = layout_acc_2 = layout_acc_3 = layout_acc_4 = None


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


def parse_bytes(text):
    """Spark size string -> bytes (powers of 1 024), or None if it does not parse."""
    if text is None:
        return None
    m = SIZE_RE.match(str(text).strip())
    if not m:
        return None
    return int(m.group(1)) * UNIT[m.group(2).lower() if m.group(2) else None]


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


# Task-side functions (S8): module-level, run in Python workers ---------------------
def layout_record(rows):
    from pyspark import TaskContext
    n, files = 0, {}
    for row in rows:
        n += 1
        files[row["source_file"]] = files.get(row["source_file"], 0) + 1
    return {"partition": TaskContext.get().partitionId(), "rows": n, "files": files,
            "pid": os.getpid(), "host": socket.gethostname()}


def measure_1(rows):
    layout_acc_1.add([layout_record(rows)])


def measure_2(rows):
    layout_acc_2.add([layout_record(rows)])


def measure_3(rows):
    layout_acc_3.add([layout_record(rows)])


def measure_4(rows):
    layout_acc_4.add([layout_record(rows)])


MEASURE_FN = {1: measure_1, 2: measure_2, 3: measure_3, 4: measure_4}


# Planner output validation (fail closed) ------------------------------------------
def plan_shape_problem(plan):
    """None if plan is a list of non-empty lists of (str, int, int) tuples, else the reason."""
    if not isinstance(plan, list):
        return "plan type %s" % type(plan).__name__
    for i, part in enumerate(plan):
        if not isinstance(part, list) or not part:
            return "partition %d is not a non-empty list" % i
        for piece in part:
            if not (isinstance(piece, tuple) and len(piece) == 3 and isinstance(piece[0], str)
                    and is_int(piece[1]) and is_int(piece[2])):
                return "partition %d piece %r is not (str, int, int)" % (i, piece)
    return None


def fmt_pieces(part):
    return " ".join("%s[%d,+%d]" % (n, s, ln) if is_int(s) and is_int(ln) else "%s[%r,+%r]" % (n, s, ln)
                    for n, s, ln in part)


def print_plan(tag, split, plan, error):
    if error:
        print("PLAN %s: planner error: %s" % (tag, error))
        return
    n = len(plan) if isinstance(plan, list) else "?"
    print("PLAN %s: split=%s partitions=%s" % (tag, split, n))
    if isinstance(plan, list):
        for i, part in enumerate(plan):
            try:
                print("  P%d: %s" % (i, fmt_pieces(part)))
            except Exception:  # malformed piece; printed as found
                print("  P%d: %r" % (i, part))


def judge_plan(split, plan, error, spec_split, spec_plan):
    """PL1-PL4 (and PL0): the first reason that applies, or None for PASS."""
    if error:
        return "planner error: %s" % error
    if not is_int(split):
        return "split type %s" % type(split).__name__
    if split != spec_split:
        return "split=%d expected %d" % (split, spec_split)
    shape = plan_shape_problem(plan)
    if shape:
        return shape
    if len(plan) != len(spec_plan):
        return "partitions=%d expected %d" % (len(plan), len(spec_plan))
    for i, (got, exp) in enumerate(zip(plan, spec_plan)):
        if got != exp:
            return "partition %d pieces %s expected %s" % (i, fmt_pieces(got), fmt_pieces(exp))
    return None


# Layout measurement completeness (Section 10.4.4; as Chapter 9 with files) ----------
def incomplete_reason(records):
    """None if the measurement is complete, else the first reason that applies. Never repairs."""
    for rec in records:
        if not isinstance(rec, dict):
            return "record not a dictionary"
        if not is_int(rec.get("partition")) or rec["partition"] < 0:
            return "partition not an integer >= 0"
        if not is_int(rec.get("rows")) or rec["rows"] < 0:
            return "partition %s rows not an integer >= 0" % rec["partition"]
        files = rec.get("files")
        if not isinstance(files, dict) or not all(isinstance(k, str) and is_int(v) and v > 0
                                                  for k, v in files.items()):
            return "partition %d files malformed" % rec["partition"]
        if sum(files.values()) != rec["rows"]:
            return "partition %d files sum %d != rows %d" % (rec["partition"], sum(files.values()), rec["rows"])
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
    if sorted(seen) != list(range(len(records))):
        return "partitions not 0..%d" % (len(records) - 1)
    return None


# S9 Executors: monitoring REST with one monotonic deadline -------------------------
def well_formed_executors(doc):
    return isinstance(doc, list) and all(
        isinstance(e, dict) and isinstance(e.get("id"), str) and is_int(e.get("totalCores"))
        and isinstance(e.get("isActive"), bool) for e in doc)


def fetch_executors(url):
    """Return (doc, raw, last_state, requests). doc is None unless a well-formed body arrived."""
    deadline = time.monotonic() + EXECUTORS_DEADLINE_S
    last_state, requests = "no request made", 0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None, None, last_state, requests
        requests += 1
        try:
            with urllib.request.urlopen(url, timeout=min(EXECUTORS_REQUEST_CAP_S, remaining)) as resp:
                status = resp.status
                raw = resp.read().decode("utf-8", errors="replace")
            if status != 200:
                last_state = "HTTP %d" % status
            else:
                try:
                    doc = json.loads(raw)
                except ValueError:
                    last_state = "malformed body (not JSON)"
                else:
                    if well_formed_executors(doc):
                        return doc, raw, "well-formed", requests
                    last_state = "malformed body"
        except urllib.error.HTTPError as exc:
            last_state = "HTTP %d" % exc.code
        except urllib.error.URLError as exc:
            last_state = "connection error: %s" % (getattr(exc, "reason", exc),)
        except Exception as exc:  # timeouts, resets: recorded as the last state
            last_state = "%s: %s" % (exc.__class__.__name__, exc)
        time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def fmt_files(files):
    return ", ".join("%s %d" % (k, files[k]) for k in sorted(files)) if isinstance(files, dict) else repr(files)


def main(argv):
    global layout_acc_1, layout_acc_2, layout_acc_3, layout_acc_4
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed

    # S2 planner import (before Spark starts) ----------------------------------------
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    try:
        from partition_planner_colleague import min_partitions, plan_partitions, split_size
    except Exception as exc:
        sys.stderr.write("PLANNER IMPORT FAILED: %s\n" % exc.__class__.__name__)
        return 1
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
    feed_schema = StructType([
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
        app_id = sc.applicationId
        driver_pid, driver_host = os.getpid(), socket.gethostname()
        dp = sc.defaultParallelism
        max_pb_text, open_text = spark.conf.get(MAX_PB), spark.conf.get(OPEN_COST)
        optional = {key: spark.conf.get(key, None) for key in (MIN_PN, MAX_PN, LEAF_DP)}
        settings = [
            ("pyspark", pyspark.__version__),
            ("spark.version", spark.version),
            ("spark.master", sc.master),
            ("spark.sql.session.timeZone", spark.conf.get("spark.sql.session.timeZone")),
            ("defaultParallelism", dp),
            ("spark.sql.adaptive.enabled", spark.conf.get("spark.sql.adaptive.enabled")),
            ("spark.sql.shuffle.partitions", spark.conf.get("spark.sql.shuffle.partitions")),
            (MAX_PB, "%s -> %s" % (max_pb_text, parse_bytes(max_pb_text))),
            (OPEN_COST, "%s -> %s" % (open_text, parse_bytes(open_text))),
        ] + [(key, "unset" if optional[key] is None else optional[key]) for key in (MIN_PN, MAX_PN, LEAF_DP)] + [
            ("applicationId", app_id),
            ("uiWebUrl", ui_url),
        ]
        for key, value in settings:
            print("setting %s = %s" % (key, value))
        print("driver pid=%d host=%s" % (driver_pid, driver_host))
        sv = dict(settings)
        v0_bad = []
        if sv["pyspark"] != "4.1.1" or sv["spark.version"] != "4.1.1":
            v0_bad.append("version %s/%s" % (sv["pyspark"], sv["spark.version"]))
        if sv["spark.master"] != "local[2]":
            v0_bad.append("spark.master %s" % sv["spark.master"])
        if sv["spark.sql.session.timeZone"] != "UTC":
            v0_bad.append("spark.sql.session.timeZone %s" % sv["spark.sql.session.timeZone"])
        if str(sv["spark.sql.adaptive.enabled"]).lower() != "true":
            v0_bad.append("spark.sql.adaptive.enabled %s" % sv["spark.sql.adaptive.enabled"])
        if str(sv["spark.sql.shuffle.partitions"]) != "200":
            v0_bad.append("spark.sql.shuffle.partitions %s" % sv["spark.sql.shuffle.partitions"])
        if dp != 2:
            v0_bad.append("defaultParallelism %s" % dp)
        if parse_bytes(max_pb_text) != DEFAULT_MAX_PB:
            v0_bad.append("%s %s" % (MAX_PB, max_pb_text))
        if parse_bytes(open_text) != DEFAULT_OPEN_COST:
            v0_bad.append("%s %s" % (OPEN_COST, open_text))
        for key in (MIN_PN, MAX_PN, LEAF_DP):
            if optional[key] is not None:
                v0_bad.append("%s %s" % (key, optional[key]))
        if v0_bad:
            checks.put("V0", "FAIL", "; ".join(v0_bad))
        else:
            checks.put("V0", "PASS", "4.1.1, local[2], UTC, AQE true, 200, defaultParallelism 2, "
                       "134217728, 4194304, three optional settings unset")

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
                detail = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
                hits = [ln for ln in detail if re.search(r"\[[A-Z_]+\]", ln)] or [ln for ln in detail if "Error:" in ln]
                print("action error detail: %s" % ((hits or detail or ["-"])[0 if hits else -1][:300]))
                return False, None
            ok_actions.add(label)
            return True, result

        files = INPUTS[mode]
        file_names = [os.path.basename(p) for p in files]

        # S5 I1 define reads ------------------------------------------------------
        sc.setJobGroup(GROUP["I1"], DESC["I1"])
        feeds = reader(feed_schema).csv(files)
        lookup = reader(lookup_schema).csv(LOOKUP_PATH)
        facility_key = F.when(F.trim(F.col("facility_code")) == "", F.lit(None)).otherwise(
            F.trim(F.col("facility_code")))
        booking = (F.col("status") != "cancelled") & facility_key.isNotNull()

        # S6 A1, A2 read checks -----------------------------------------------------
        def zsum(cond):
            return F.coalesce(F.sum(F.when(cond, 1).otherwise(0)), F.lit(0))

        ok1, a1 = act("A1", lambda: feeds.agg(
            F.count(F.lit(1)).alias("rows"),
            zsum(F.col("appointment_id").isNull()).alias("null_id"),
            F.countDistinct("appointment_id").alias("distinct_id"),
            zsum(F.col("scheduled_start_utc").isNull()).alias("null_start"),
            zsum(F.col("status").isNull() | ~F.col("status").isin(*STATUSES)).alias("bad_status"),
            zsum(F.col("status") == "cancelled").alias("cancelled"),
            zsum((F.col("status") != "cancelled") & facility_key.isNull()).alias("missing_facility"),
            zsum(booking).alias("bookings"),
            *[zsum(booking & (facility_key == c)).alias(c) for c in CLINIC_COLUMNS],
            F.countDistinct(F.when(booking, facility_key)).alias("distinct_keys"),
        ).collect()[0])
        ok2, lookup_rows = (act("A2", lambda: lookup.select("facility_code", "timezone").collect())
                            if ok1 else (False, None))
        stopped = None
        n_rows = n_bookings = n_cancelled = n_missing = 0
        clinics, distinct_keys = {}, 0
        if not ok1 or not ok2:
            lab = failed[0]
            for cid in ("R1", "R2", "R3", "R4", "F1", "F2", "F3"):
                needs = "A1" if cid.startswith("R") else "A2"
                if needs == lab:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                elif needs not in ok_actions:
                    checks.put(cid, "SKIPPED", "stopped after failed action %s" % lab)
            stopped = "stopped after failed action %s" % lab
        if ok1:
            n_rows, n_bookings = a1["rows"], a1["bookings"]
            n_cancelled, n_missing = a1["cancelled"], a1["missing_facility"]
            clinics = {c: a1[c] for c in CLINIC_COLUMNS}
            distinct_keys = a1["distinct_keys"]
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
        if stopped is None and any(checks.status(c) == "FAIL" for c in ("R1", "R2", "R3", "R4", "F1", "F2", "F3")):
            stopped = "stopped after read checks"

        plans, records = {}, {k: [] for k in (1, 2, 3, 4)}
        exec_doc = exec_raw = None
        exec_state, exec_requests = "not read", 0
        restored = None
        if stopped is None:
            # S7 P1 plan on paper: settings read back from the session, your planner ----------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            sizes = [(os.path.basename(p), os.path.getsize(p)) for p in files]
            print("P1 file sizes (os.path.getsize, mode order): %s" % ", ".join("%s=%d" % s for s in sizes))
            try:
                ch09 = (split_size([CH09_FILE_BYTES], 134217728, 4194304, 2),
                        plan_partitions([("appointments.csv", CH09_FILE_BYTES)], 134217728, 4194304, 2), None)
            except Exception as exc:
                ch09 = (None, None, exc.__class__.__name__)
            print_plan("CH09", *ch09)
            for k in (1, 2, 3, 4):
                for key, value in SETTINGS[k].items():
                    spark.conf.set(key, value)
                conf = {MAX_PB: spark.conf.get(MAX_PB), OPEN_COST: spark.conf.get(OPEN_COST),
                        MIN_PN: spark.conf.get(MIN_PN, None), LEAF_DP: spark.conf.get(LEAF_DP, None)}
                for key in SETTINGS[k]:
                    spark.conf.unset(key)
                max_pb, open_cost = parse_bytes(conf[MAX_PB]), parse_bytes(conf[OPEN_COST])
                try:
                    mp = min_partitions(conf, dp)
                    split = split_size([s for _, s in sizes], max_pb, open_cost, mp)
                    plan = plan_partitions(sizes, max_pb, open_cost, mp)
                    plans[k] = (split, plan, None)
                    print("P1 S%d inputs: maxPartitionBytes=%s openCostInBytes=%s min_partitions=%s"
                          % (k, max_pb, open_cost, mp))
                except Exception as exc:
                    plans[k] = (None, None, exc.__class__.__name__)
                print_plan("S%d" % k, *plans[k])
            pl0 = judge_plan(*ch09, PL0_SPLIT, PL0_PLAN)
            if pl0 and not pl0.startswith(("planner error", "split type", "split=")):
                pl0 = "plan %r" % (ch09[1],)
            checks.put("PL0", "FAIL" if pl0 else "PASS", pl0 or "split 4330032, 2 partitions (Chapter 9's L0)")
            for k in (1, 2, 3, 4):
                reason = judge_plan(*plans[k], SPEC_SPLIT[mode][k], SPEC_PLAN[mode][k])
                checks.put("PL%d" % k, "FAIL" if reason else "PASS",
                           reason or "split %d, %d partitions" % (SPEC_SPLIT[mode][k], len(SPEC_PLAN[mode][k])))

            # S8 settings experiments: apply, fresh read, measure, unset ---------------------
            for k in (1, 2, 3, 4):
                if failed:
                    break
                for key, value in SETTINGS[k].items():
                    spark.conf.set(key, value)
                try:
                    sc.setJobGroup(GROUP[DEFINE_LABEL[k]], DESC[DEFINE_LABEL[k]])
                    ran.add(DEFINE_LABEL[k])
                    read_k = reader(feed_schema).csv(files).select(
                        *feed_schema.fieldNames(), F.col("_metadata.file_name").alias("source_file"))
                    acc = sc.accumulator([], ListParam())
                    if k == 1:
                        layout_acc_1 = acc
                    elif k == 2:
                        layout_acc_2 = acc
                    elif k == 3:
                        layout_acc_3 = acc
                    else:
                        layout_acc_4 = acc
                    fn = MEASURE_FN[k]
                    act(MEASURE_LABEL[k], lambda: read_k.foreachPartition(fn))
                    records[k] = list(acc.value)
                finally:
                    for key in SETTINGS[k]:
                        spark.conf.unset(key)
            # (checker-test hook: records as gathered)

            # S9 executors (no Spark job; not a labelled action) -------------------------------
            exec_url = "%s/api/v1/applications/%s/executors" % (ui_url, app_id) if ui_url else None
            if exec_url:
                exec_doc, exec_raw, exec_state, exec_requests = fetch_executors(exec_url)
            else:
                exec_state = "ui disabled"
            print("executors request: %s (requests=%d, state=%s)" % (exec_url, exec_requests, exec_state))
            if exec_raw is not None:
                print("executors raw JSON: %s" % exec_raw.strip())

        # S10 restore (idempotent), read back -----------------------------------------------
        for key in READ_KEYS:
            spark.conf.unset(key)
        back = (spark.conf.get(MAX_PB), spark.conf.get(OPEN_COST), spark.conf.get(MIN_PN, None))
        restored = parse_bytes(back[0]) == DEFAULT_MAX_PB and parse_bytes(back[1]) == DEFAULT_OPEN_COST and back[2] is None
        print("settings restored" if restored else "settings NOT restored: %s=%s %s=%s %s=%s"
              % (MAX_PB, back[0], OPEN_COST, back[1], MIN_PN, back[2]))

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
            elif lab == "P1":
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab.startswith("I"):
                outcome = "recorded"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab, len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        # Business checks V1, V3, E1, E2, M1 (need A1) ------------------------------------------
        if ok1:
            print("input=%d bookings=%d cancelled=%d missing_facility=%d" % (n_rows, n_bookings, n_cancelled, n_missing))
            print(" ".join("%s=%d" % (c, clinics[c]) for c in CLINIC_COLUMNS) + " distinct_keys=%d" % distinct_keys)
        matches_normal = ((n_rows, n_bookings, n_cancelled, n_missing) == EXPECTED_TOTALS
                          and n_rows == n_bookings + n_cancelled + n_missing
                          and clinics == EXPECTED_CLINICS and distinct_keys == 3)
        for cid, active in (("V1", mode == "normal"), ("V3", mode == "normal"), ("E1", mode == "empty"),
                            ("E2", mode == "empty"), ("M1", mode == "mutation")):
            if not active:
                checks.put(cid, "SKIPPED", "%s mode" % mode)
            elif stopped == "stopped after read checks":
                checks.put(cid, "SKIPPED", stopped)
            elif not ok1:
                checks.put(cid, "FAIL" if "A1" in failed else "SKIPPED",
                           "action failed: A1" if "A1" in failed else stopped)
            elif cid == "V1":
                ok = clinics == EXPECTED_CLINICS and distinct_keys == 3
                checks.put("V1", "PASS" if ok else "FAIL", " ".join("%s=%d" % (c, clinics[c]) for c in CLINIC_COLUMNS)
                           + " distinct_keys=%d" % distinct_keys)
            elif cid == "V3":
                ok = (n_rows, n_bookings, n_cancelled, n_missing) == EXPECTED_TOTALS and n_rows == n_bookings + n_cancelled + n_missing
                checks.put("V3", "PASS" if ok else "FAIL", "%d = %d + %d + %d" % (n_rows, n_bookings, n_cancelled, n_missing))
            elif cid == "E1":
                ok = n_rows == 0 and n_bookings == 0 and n_cancelled == 0 and n_missing == 0 and distinct_keys == 0 \
                    and all(a1[c] == 0 for c in ("null_id", "distinct_id", "null_start", "bad_status"))
                checks.put("E1", "PASS" if ok else "FAIL", "rows=%d" % n_rows)
            elif cid == "E2":
                ok = (n_rows, n_bookings, n_cancelled, n_missing) == (0, 0, 0, 0)
                checks.put("E2", "PASS" if ok else "FAIL", "%d = %d + %d + %d" % (n_rows, n_bookings, n_cancelled, n_missing))
            else:
                ok = matches_normal and len(files) == 4 and file_names[-1] == LATE
                checks.put("M1", "PASS" if ok else "FAIL", "late feed added no rows; files=%d last=%s"
                           % (len(files), file_names[-1]))

        if stopped == "stopped after read checks":
            for cid in CHECK_ORDER[CHECK_ORDER.index("PL0"):]:
                checks.put(cid, "SKIPPED", stopped)
        elif stopped is not None:
            for cid in CHECK_ORDER[CHECK_ORDER.index("PL0"):]:
                checks.put(cid, "SKIPPED", stopped)
        else:
            # Measured tables -----------------------------------------------------------------
            reasons = {}
            for k in (1, 2, 3, 4):
                lab = MEASURE_LABEL[k]
                if lab in failed:
                    reasons[k] = "action failed: %s" % lab
                elif lab not in ok_actions:
                    reasons[k] = "not run"
                else:
                    reasons[k] = incomplete_reason(records[k])
            table = []
            for k in (1, 2, 3, 4):
                for rec in sorted((r for r in records[k] if isinstance(r, dict)),
                                  key=lambda r: (r.get("partition") if is_int(r.get("partition")) else -1)):
                    table.append(("S%d" % k, rec.get("partition"), rec.get("rows"), fmt_files(rec.get("files"))))
            print("measured table:")
            print(fmt_table(("setting", "partition", "rows", "rows per file"), table))
            for k in (1, 2, 3, 4):
                rs = [r.get("rows") for r in records[k] if isinstance(r, dict) and is_int(r.get("rows"))]
                print("MEASURED S%d: partitions=%d rows=%d%s" % (k, len(records[k]), sum(rs),
                                                                 "" if reasons[k] is None else " (%s)" % reasons[k]))

            # K1-K4: Spark did what your planner said; D1-D4: Spark did what this chapter says.
            for k in (1, 2, 3, 4):
                lab = MEASURE_LABEL[k]
                split, plan, error = plans[k]
                recs = sorted(records[k], key=lambda r: r["partition"]) if reasons[k] is None else []
                if lab in failed:
                    checks.put("K%d" % k, "FAIL", "action failed: %s" % lab)
                elif lab not in ran:
                    checks.put("K%d" % k, "SKIPPED", "stopped after failed action %s" % failed[0])
                elif error or plan_shape_problem(plan):
                    checks.put("K%d" % k, "FAIL", "no plan")
                elif reasons[k] is not None:
                    checks.put("K%d" % k, "FAIL", "measurement incomplete: %s" % reasons[k])
                elif len(recs) != len(plan):
                    checks.put("K%d" % k, "FAIL", "partitions=%d planned %d" % (len(recs), len(plan)))
                elif sum(r["rows"] for r in recs) != n_rows:
                    checks.put("K%d" % k, "FAIL", "rows=%d expected %d" % (sum(r["rows"] for r in recs), n_rows))
                else:
                    bad = None
                    for r in recs:
                        planned = {piece[0] for piece in plan[r["partition"]]}
                        for f in sorted(r["files"]):
                            if f not in planned:
                                bad = "partition %d read %s, not planned there" % (r["partition"], f)
                                break
                        if bad:
                            break
                    checks.put("K%d" % k, "FAIL" if bad else "PASS",
                               bad or "%d partitions as planned, rows=%d" % (len(recs), n_rows))
                spec = SPEC_ROWS[mode][k]
                if lab in failed:
                    checks.put("D%d" % k, "FAIL", "action failed: %s" % lab)
                elif lab not in ran:
                    checks.put("D%d" % k, "SKIPPED", "stopped after failed action %s" % failed[0])
                elif reasons[k] is not None:
                    checks.put("D%d" % k, "FAIL", "measurement incomplete: %s" % reasons[k])
                elif len(recs) != len(spec):
                    checks.put("D%d" % k, "FAIL", "partitions=%d expected %d" % (len(recs), len(spec)))
                else:
                    bad = None
                    for r, (rows_e, files_e) in zip(recs, spec):
                        if r["rows"] != rows_e:
                            bad = "partition %d rows=%d expected %d" % (r["partition"], r["rows"], rows_e)
                        elif r["files"] != files_e:
                            bad = "partition %d files {%s} expected {%s}" % (r["partition"], fmt_files(r["files"]),
                                                                             fmt_files(files_e))
                        if bad:
                            break
                    checks.put("D%d" % k, "FAIL" if bad else "PASS",
                               bad or "%d partitions, rows and rows per file as the spec table" % len(spec))

            # H1-H3 local-mode checks -----------------------------------------------------------
            if exec_doc is None:
                checks.put("H1", "FAIL", "no well-formed response within 10 s: %s" % exec_state)
            elif len(exec_doc) != 1:
                checks.put("H1", "FAIL", "executors=%d" % len(exec_doc))
            elif exec_doc[0]["id"] != "driver":
                checks.put("H1", "FAIL", "id=%s" % exec_doc[0]["id"])
            elif exec_doc[0]["isActive"] is not True:
                checks.put("H1", "FAIL", "not active")
            else:
                checks.put("H1", "PASS", "executors=1 id=driver isActive=true")
            if checks.status("H1") != "PASS":
                checks.put("H2", "FAIL", "executors list not usable")
            elif exec_doc[0]["totalCores"] != 2 or exec_doc[0]["totalCores"] != dp:
                checks.put("H2", "FAIL", "totalCores=%d defaultParallelism=%d" % (exec_doc[0]["totalCores"], dp))
            else:
                checks.put("H2", "PASS", "totalCores=2 = defaultParallelism")
            if exec_doc is not None:
                for e in exec_doc:
                    print("executors=%d id=%s isActive=%s totalCores=%d" % (len(exec_doc), e["id"],
                                                                         str(e["isActive"]).lower(), e["totalCores"]))
            print("driver pid=%d host=%s" % (driver_pid, driver_host))
            all_recs = [r for k in (1, 2, 3, 4) for r in records[k] if isinstance(r, dict)]
            hosts = sorted({str(r.get("host")) for r in all_recs})
            pids = sorted({r.get("pid") for r in all_recs if is_int(r.get("pid"))})
            print("task records hosts={%s} distinct_pids=%d (recorded, never asserted)" % (",".join(hosts), len(pids)))
            h3_failed = [MEASURE_LABEL[k] for k in (1, 2, 3, 4) if MEASURE_LABEL[k] in failed]
            if h3_failed:
                checks.put("H3", "FAIL", "action failed: %s" % h3_failed[0])
            elif not all_recs:
                checks.put("H3", "FAIL", "no task record")
            else:
                bad_host = [h for h in hosts if h != driver_host]
                if bad_host:
                    checks.put("H3", "FAIL", "host %s" % bad_host[0])
                elif driver_pid in pids:
                    checks.put("H3", "FAIL", "task ran in driver process %d" % driver_pid)
                else:
                    checks.put("H3", "PASS", "every record on %s, none in driver process" % driver_host)

            # X1, X3 execution observations (Chapter 5 semantics) ---------------------------------
            if mode == "mutation":
                checks.put("X1", "SKIPPED", "mutation mode")
            elif census["P1"]:
                checks.put("X1", "FAIL", "plan_jobs=%d (jobs %s)" % (len(census["P1"]),
                                                                    ",".join(str(j) for j, _ in census["P1"])))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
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

        # S12 summary, pause and exit ----------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None and not failed:
            business_required = [c for c in BUSINESS_IDS if checks.status(c) != "SKIPPED"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business_required):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("PL0", "PL1", "PL2", "PL3", "PL4")):
                print("PLANNER OK")
            if all(checks.status(c) == "PASS" for c in ("K1", "K2", "K3", "K4", "D1", "D2", "D3", "D4")):
                print("LAYOUT OK")
            if all(checks.status(c) == "PASS" for c in ("H1", "H2", "H3")):
                print("LOCAL OK")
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
