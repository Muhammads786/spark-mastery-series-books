"""Healix Chapter 21: one table, and a way back (Delta: MERGE and time travel).

Exercise b1-hx-ch21-ex01 (spec v3), chapter Draft v3 Section 21.4.2 (S1-S8).
Wave 2 session S05 pack (Colab baseline D-143/D-144, Delta variant). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module labs/ch21/table.py and your
Chapter 20 module labs/ch20/apply.py after the arguments are read:
    python labs/ch21/healix_table.py [--empty | --mutation | --recover] [--pause]
Exit codes: 0 MUTATION OK / RECOVERY OK, 1 any FAIL or stop (G0, V0, an import failure, an unreadable
input, a jar that fails its SHA-256 check, recover mode on an output directory that exists), 2 usage
(before Spark starts), 3 INCONCLUSIVE. Counts and checksums are compared as integers, strings exactly.
Part-file names, file counts, byte sizes, restore metrics, durations and job counts are recorded, never
asserted; no speed claim. This application changes a Delta table in place, only under output/ch21/.
"""
import importlib
import importlib.metadata
import os
import re
import sys

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch21-table"
DATA20 = os.path.join("data", "healix", "ch20")
DATA21 = os.path.join("data", "healix", "ch21")
TABLE_DIR, TABLE_MODULE = os.path.join("labs", "ch21", "starter"), "table_colleague"  # the module this application imports
OUTPUT_ROOT = os.path.join("output", "ch21", "starter")  # ex02: the starter writes here
_FIRST4 = [("baseline", os.path.join(DATA20, "baseline.csv")),
           ("2026-03-06", os.path.join(DATA20, "delta-2026-03-06.csv")),
           ("2026-03-07", os.path.join(DATA20, "delta-2026-03-07.csv")),
           ("2026-03-08", os.path.join(DATA20, "delta-2026-03-08.csv"))]
BATCHES = {  # mode -> [(batch_id, file)], applied in this order
    "normal": _FIRST4 + [("2026-03-09", os.path.join(DATA21, "delta-2026-03-09.csv"))],
    "empty": [_FIRST4[0], ("2026-03-06", os.path.join(DATA20, "delta-empty.csv"))],
    "mutation": _FIRST4 + [("2026-03-09", os.path.join(DATA21, "delta-2026-03-09-mutation.csv"))],
    "recover": _FIRST4 + [("2026-03-09", os.path.join(DATA21, "delta-2026-03-09.csv")),
                          ("2026-03-09-resend", os.path.join(DATA21, "delta-2026-03-09-resend.csv"))],
}
WITHDRAWN = "2026-03-09-resend"
_Z = (0, 0, 0, 0, 0, 0, 0)
_N = (0, 0, 25, 12, 3, 0, 0)
FIRST = {  # mode -> {batch: (duplicate, superseded, inserted, updated, unchanged, stale, conflict)}; Section 21.3
    "normal": {"baseline": (0, 0, 500, 0, 0, 0, 0), "2026-03-06": _N, "2026-03-07": _N, "2026-03-08": _N,
               "2026-03-09": (1, 4, 10, 15, 2, 5, 0)},
    "empty": {"baseline": (0, 0, 500, 0, 0, 0, 0), "2026-03-06": _Z},
    "mutation": {"baseline": (0, 0, 500, 0, 0, 0, 0), "2026-03-06": _N, "2026-03-07": _N, "2026-03-08": _N,
                 "2026-03-09": (1, 3, 9, 15, 2, 5, 2)},
}
FIRST["recover"] = dict(FIRST["normal"], **{WITHDRAWN: (0, 0, 0, 20, 0, 0, 0)})
RERUN = {  # mode -> (start version of an accepted rerun, {batch: counts}); normal and empty Section 21.3
    "normal": (5, {"baseline": (0, 0, 0, 0, 453, 47, 0), "2026-03-06": (0, 0, 0, 0, 38, 2, 0),
                   "2026-03-07": (0, 0, 0, 0, 38, 2, 0), "2026-03-08": (0, 0, 0, 0, 40, 0, 0),
                   "2026-03-09": (1, 4, 0, 0, 27, 5, 0)}),
    "empty": (1, {"baseline": (0, 0, 0, 0, 500, 0, 0), "2026-03-06": _Z}),
    # mutation at version 4: not tabulated in Section 21.3; derived by the pack's plain-Python rule (MISMATCHES)
    "mutation": (4, {"baseline": (0, 0, 0, 0, 468, 32, 0), "2026-03-06": (0, 0, 0, 0, 38, 2, 0),
                     "2026-03-07": (0, 0, 0, 0, 38, 2, 0), "2026-03-08": (0, 0, 0, 0, 40, 0, 0),
                     "2026-03-09": (1, 3, 9, 15, 2, 5, 2)}),
}
_H = [(0, "CREATE TABLE", None, 0, 0), (1, "MERGE", "batch=baseline", 500, 1026322772111),
      (2, "MERGE", "batch=2026-03-06", 525, 1084320155917), (3, "MERGE", "batch=2026-03-07", 550, 1140400487034),
      (4, "MERGE", "batch=2026-03-08", 575, 1193520414864), (5, "MERGE", "batch=2026-03-09", 585, 1226557233762)]
HISTORY = {  # mode -> [(version, operation, label, rows, checksum)]
    "normal": _H, "empty": _H[:2], "mutation": _H[:5],
    "recover": _H + [(6, "MERGE", "batch=" + WITHDRAWN, 585, 1225915380279),
                     (7, "RESTORE", "restore-to=5", 585, 1226557233762)],
}
CHANGES = {"normal": {2: 37, 3: 34, 4: 39, 5: 27}, "empty": {}, "mutation": {2: 37, 3: 34, 4: 39},
           "recover": {2: 37, 3: 34, 4: 39, 5: 27, 6: 14, 7: 14}}  # summary-change rows per version
RESTATED = {"normal": {"2026-03-06": 12, "2026-03-07": 14, "2026-03-08": 18, "2026-03-09": 17}, "empty": {},
            "mutation": {"2026-03-06": 12, "2026-03-07": 14, "2026-03-08": 18}}
RESTATED["recover"] = dict(RESTATED["normal"], **{WITHDRAWN: 14})
RESTATED_0309 = sorted([  # (report_date, facility_code, status, before v4, after v5): Section 21.3
    ("2026-03-03", "HX-BLK", "attended", 1, 3), ("2026-03-03", "HX-BLK", "booked", 30, 28),
    ("2026-03-04", "HX-BLK", "attended", 0, 2), ("2026-03-04", "HX-BLK", "booked", 33, 30),
    ("2026-03-04", "HX-BLK", "did_not_attend", 0, 1), ("2026-03-04", "HX-CBD", "attended", 0, 1),
    ("2026-03-04", "HX-CBD", "booked", 33, 31), ("2026-03-04", "HX-CBD", "did_not_attend", 0, 1),
    ("2026-03-04", "HX-PAR", "attended", 1, 3), ("2026-03-04", "HX-PAR", "booked", 31, 29),
    ("2026-03-05", "HX-CBD", "attended", 0, 3), ("2026-03-05", "HX-CBD", "booked", 33, 30),
    ("2026-03-06", "HX-CBD", "attended", 0, 1), ("2026-03-06", "HX-CBD", "booked", 24, 22),
    ("2026-03-06", "HX-CBD", "did_not_attend", 1, 2), ("2026-03-07", "HX-CBD", "attended", 1, 2),
    ("2026-03-07", "HX-CBD", "booked", 11, 10)])
NAMED_BATCHES = ("2026-03-08", "2026-03-09")
NAMED = {  # appointment_id -> (at the version of 2026-03-08, at the version of 2026-03-09); None = absent
    "A20-0001": ("A20-0001,P20-0008,HX-BLK,2026-03-02T09:15:00Z,booked,100001,2026-03-05T14:00:00Z",) * 2,
    "A20-0042": ("A20-0042,P20-0295,HX-PAR,2026-03-03T14:30:00Z,booked,100042,2026-03-05T14:00:00Z",
                 "A20-0042,P20-0295,HX-PAR,2026-03-03T14:30:00Z,attended,500110,2026-03-09T14:00:00Z"),
    "A20-0065": ("A20-0065,P20-0156,HX-CBD,2026-03-06T10:15:00Z,booked,100065,2026-03-05T14:00:00Z",
                 "A20-0065,P20-0156,HX-CBD,2026-03-06T10:15:00Z,attended,500301,2026-03-09T14:00:00Z"),
    "A20-0153": ("A20-0153,P20-0172,HX-PAR,2026-03-04T08:15:00Z,attended,400101,2026-03-08T14:00:00Z",) * 2,
    "A20-0576": (None, "A20-0576,P20-0133,HX-PAR,2026-03-16T08:00:00Z,cancelled,500201,2026-03-09T14:00:00Z"),
    "A20-0577": (None, "A20-0577,P20-0140,HX-BLK,2026-03-24T09:15:00Z,rescheduled,500202,2026-03-09T14:00:00Z"),
}
CLINICS = ("HX-BLK", "HX-CBD", "HX-PAR")
STATUS_COLS = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
PROFILE = {"HX-BLK": (7, 160, 21, 4, 3), "HX-CBD": (9, 160, 18, 4, 4), "HX-PAR": (5, 166, 17, 3, 4)}
MUTATION_REFUSED, MUTATION_CONFLICT = "2026-03-09", ["A20-0577"]
EXPECTED_STATE = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
                  "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
EXPECTED_CHANGE = ("struct<version:bigint,operation:string,label:string,report_date:date,facility_code:string,"
                   "status:string,old_count:bigint,new_count:bigint>")
LABELS = [  # (label, slug, what, per batch)
    ("I1", "define-reads", "define the reads", False),
    ("A1", "create", "create the table if needed; the start version and its row count", False),
    ("P1", "plan", "prepare, latest, classify; schemas", True),
    ("A2", "extract", "the extract's count and null keys", True),
    ("A3", "outcomes", "the outcome counts (prepare and classify)", True),
    ("A4", "merge", "MERGE", True),
    ("A5", "commit", "the commit's version and metrics", True),
    ("A6", "version", "count, distinct, checksum at that version", True),
    ("A7", "restore", "restore after a failed post-commit check", True),
    ("A8", "drill", "recover: the drill", False),
    ("A9", "history", "the history", False),
    ("A10", "time-travel", "every version: count and checksum", False),
    ("A11", "recompute", "the full recompute", False),
    ("A12", "summary-changes", "the summary changes: compare, write, read back", False),
    ("A13", "named-profile", "named bookings; final profile", False),
]
SLUG = {lab: slug for lab, slug, _, _ in LABELS}
WHAT = {lab: what for lab, _, what, _ in LABELS}
ACTION_LABELS = tuple(lab for lab, _, _, _ in LABELS if lab.startswith("A"))
CHECK_ORDER = ["G0", "V0", "B1", "S1", "B2", "K2", "Q1", "R1", "G1", "M2", "K1", "R4", "C1", "H1", "T1", "I1",
               "L1", "S2", "F1", "I2", "J1", "W1", "E1", "M1", "V1", "X1", "X3"]
USAGE = "usage: healix_table.py [--empty | --mutation | --recover] [--pause]"
LABEL_KEY = "spark.databricks.delta.commitInfo.userMetadata"


def group_id(label, batch=None):
    if batch is None:
        return "ch21-%s-%s" % (label, SLUG[label])
    return "ch21-%s-%s-%s" % (label, batch, SLUG[label])


# S2 Arguments -----------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause, seen = None, False, set()
    for arg in argv:
        if arg in seen:
            return None
        seen.add(arg)
        if arg in ("--empty", "--mutation", "--recover"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--pause":
            pause = True
        else:
            return None
    return (mode or "normal", pause)


def count_records(path):
    """The number of newline-terminated lines after the header, without Spark."""
    with open(path, "rb") as fh:
        return max(fh.read().count(b"\n") - 1, 0)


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


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def counts_tuple(counts, outcomes):
    return tuple(counts[o] for o in outcomes)


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts) -----------------------------------------------
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(TABLE_DIR), os.path.abspath(".")):
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from apply import FIELDS, HEADER, STATE_SCHEMA, check_header, checksum, classify, read_extract
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply %s\n" % exc.__class__.__name__)
        return 1
    try:
        from delta.tables import DeltaTable
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: delta %s\n" % exc.__class__.__name__)
        return 1
    try:
        tm = importlib.import_module(TABLE_MODULE)
        CLINIC_TZ, OUTCOMES, MERGE_CONDITION = tm.CLINIC_TZ, tm.OUTCOMES, tm.MERGE_CONDITION
        CHANGE_COLUMNS, CHANGE_SCHEMA = tm.CHANGE_COLUMNS, tm.CHANGE_SCHEMA
        create_builder, prepare, latest_of, merge_builder = (tm.create_builder, tm.prepare, tm.latest_of,
                                                             tm.merge_builder)
        summary, summary_changes, gate, post_commit = tm.summary, tm.summary_changes, tm.gate, tm.post_commit
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (TABLE_MODULE, exc.__class__.__name__))
        return 1
    _ = (HEADER, STATE_SCHEMA, CHANGE_COLUMNS, summary)

    # S3 headers (G0) and input counts, without Spark ---------------------------------
    batches = BATCHES[mode]
    out_dir = os.path.join(OUTPUT_ROOT, mode)
    table_path = os.path.join(out_dir, "appointments")
    log_path = os.path.join(out_dir, "summary_changes")
    # Spark is given the absolute path: Delta 4.3.1 refuses a relative location in createIfNotExists (MISMATCHES)
    table_uri = os.path.abspath(table_path)
    checks = Checks()
    n_lines = {}
    try:
        for name, path in batches:
            g0 = check_header(path)
            if g0 is not None:
                print("G0 FAIL: %s" % g0)
                print("VERIFY FAILED: G0")
                return 1
            n_lines[name] = count_records(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    checks.put("G0", "PASS", "%d headers are the agreed %d columns" % (len(batches), len(FIELDS)))
    print("INPUT %s (counted without Spark); headers OK" % "; ".join("%s %d" % (n, n_lines[n]) for n, _ in batches))
    if mode == "recover" and os.path.exists(out_dir):
        print("OUTPUT NOT CLEAN: %s exists" % out_dir)
        return 1
    try:
        from tools.delta_jars import checked_jar_paths
        jar_paths = checked_jar_paths()
    except Exception as exc:
        sys.stderr.write("JARS NOT CHECKED: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("jars: %d checked against tools/jars.lock.json" % len(jar_paths))
    print("merge condition (%s.py): %s" % (TABLE_MODULE, MERGE_CONDITION))
    print("clinic time zone (%s.py): %s" % (TABLE_MODULE, CLINIC_TZ))

    import pyspark
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    # S4 Session: the Delta settings and the checked jars on the first builder -------------
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars", ",".join(jar_paths))
        .getOrCreate()
    )
    code = 1
    try:
        sc = spark.sparkContext
        ui_url = sc.uiWebUrl
        print("mode: %s" % mode)
        print("batches: %s" % ", ".join("%s from %s" % (b, f) for b, f in batches))
        print("table: %s" % table_path)
        print("summary-change log: %s" % log_path)
        try:
            delta_version = importlib.metadata.version("delta-spark")
        except importlib.metadata.PackageNotFoundError:
            delta_version = "NOT-INSTALLED"
        settings = [
            ("pyspark", pyspark.__version__),
            ("spark.version", spark.version),
            ("spark.master", sc.master),
            ("spark.sql.session.timeZone", spark.conf.get("spark.sql.session.timeZone")),
            ("spark.sql.ansi.enabled", spark.conf.get("spark.sql.ansi.enabled")),
            ("spark.sql.extensions", spark.conf.get("spark.sql.extensions")),
            ("spark.sql.catalog.spark_catalog", spark.conf.get("spark.sql.catalog.spark_catalog")),
            ("applicationId", sc.applicationId),
            ("uiWebUrl", ui_url),
        ]
        for key, value in settings:
            print("setting %s = %s" % (key, value))
        print("DELTA delta-spark %s" % delta_version)
        sv = dict(settings)
        v0_bad = []
        if sv["pyspark"] != "4.1.1" or sv["spark.version"] != "4.1.1":
            v0_bad.append("pyspark %s spark %s" % (sv["pyspark"], sv["spark.version"]))
        if sv["spark.master"] != "local[2]":
            v0_bad.append("spark.master %s" % sv["spark.master"])
        if sv["spark.sql.session.timeZone"] != "UTC":
            v0_bad.append("spark.sql.session.timeZone %s" % sv["spark.sql.session.timeZone"])
        if str(sv["spark.sql.ansi.enabled"]).lower() != "true":
            v0_bad.append("spark.sql.ansi.enabled %s" % sv["spark.sql.ansi.enabled"])
        if delta_version != "4.3.1":
            v0_bad.append("DELTA delta-spark %s" % delta_version)
        checks.put("V0", *(("FAIL", "; ".join(v0_bad)) if v0_bad else
                           ("PASS", "4.1.1, local[2], UTC, ansi true, DELTA delta-spark 4.3.1")))

        ran, failed = set(), []
        stopped = None

        def act(label, fn, batch=None):
            """Run one labelled action. On an exception: ACTION FAILED, and no further action."""
            sc.setJobGroup(group_id(label, batch), "%s: %s" % (group_id(label, batch), WHAT[label]))
            ran.add((label, batch))
            try:
                return True, fn()
            except Exception as exc:
                failed.append((label, batch))
                print("ACTION FAILED %s: %s" % (label, exc.__class__.__name__))
                detail = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
                hits = [ln for ln in detail if re.search(r"\[[A-Z_]+(\.[A-Z_]+)*\]", ln)]
                print("action error detail: %s" % ((hits or detail or ["-"])[0][:300]))
                cond = getattr(exc, "getCondition", None)
                try:
                    print("action error condition: %s" % (cond() if cond else "-"))
                except Exception:
                    print("action error condition: -")
                state = getattr(exc, "getSqlState", None)
                try:
                    print("action error sqlstate: %s" % (state() if state else "-"))
                except Exception:
                    print("action error sqlstate: -")
                return False, None
            finally:
                if label in ("A4", "A7", "A8"):
                    spark.conf.unset(LABEL_KEY)

        def at(v):
            return spark.read.format("delta").option("versionAsOf", v).load(table_uri)

        def profile_row(df):
            return df.agg(F.count("*").alias("rows"), F.countDistinct("appointment_id").alias("distinct")) \
                     .crossJoin(checksum(df)).collect()[0]

        def history_rows(table, n=None):
            h = table.history(n) if n else table.history()
            return [x.asDict() for x in h.select("version", "operation", "operationMetrics", "userMetadata")
                    .orderBy("version").collect()]

        start = None
        start_rows = None
        rec = {}
        order = []
        schemas = {}
        hist = tt = a8 = a11 = a12 = a13 = None
        commits = 0
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the reads; A1 create, the start version -------------------------------
            sc.setJobGroup(group_id("I1"), "%s: %s" % (group_id("I1"), WHAT["I1"]))
            ran.add(("I1", None))
            deltas = {b: read_extract(spark, f) for b, f in batches}

            def create():
                existed = DeltaTable.isDeltaTable(spark, table_uri)
                create_builder(spark, table_uri).execute()
                t = DeltaTable.forPath(spark, table_uri)
                v = history_rows(t, 1)[0]["version"]
                return existed, v, t.toDF().count()
            ok, res = act("A1", create)
            if ok:
                existed, v, start_rows = res
                start = v if existed else -1
                if existed:
                    print("TABLE %s exists at version %d" % (table_path, v))
                else:
                    print("CREATED %s at version %d" % (table_path, v))
            prev_version = None if not ok else res[1]
            prev_rows = start_rows

            # S6 each batch, in order ------------------------------------------------------------
            for i, (b, _f) in enumerate(batches if ok else []):
                delta = deltas[b]
                r = rec[b] = {"merged": False}
                order.append(b)
                sc.setJobGroup(group_id("P1", b), "%s: %s" % (group_id("P1", b), WHAT["P1"]))
                ran.add(("P1", b))
                try:
                    table = DeltaTable.forPath(spark, table_uri)
                    current = table.toDF()
                    prepared = prepare(delta)
                    latest = latest_of(prepared)
                    classified = classify(current, latest)
                    schemas["extract " + b] = delta.schema.simpleString()
                    schemas["table before " + b] = current.schema.simpleString()
                except Exception as exc:
                    print("P1 FAILED %s: %s" % (b, exc.__class__.__name__))
                    stopped = "stopped in P1 %s" % b
                    break
                ok, row = act("A2", lambda: delta.agg(
                    F.count("*").alias("rows"),
                    F.count(F.when(F.col("appointment_id").isNull(), 1)).alias("null_id"),
                    F.count(F.when(F.col("source_sequence").isNull(), 1)).alias("null_sequence")).collect()[0], b)
                if not ok:
                    break
                r["a2"] = row.asDict()

                def outcomes():
                    counts = {o: 0 for o in OUTCOMES}
                    counts["prepare_conflict"] = counts["classify_conflict"] = 0  # where each conflict was found
                    ids = set()
                    for x in prepared.groupBy("in_extract").agg(
                            F.sum(F.col("copies") - 1).alias("extra"), F.count("*").alias("n"),
                            F.array_sort(F.collect_set("appointment_id")).alias("ids")).collect():
                        counts["duplicate"] += x["extra"] or 0
                        if x["in_extract"] in ("superseded", "conflict"):
                            counts[x["in_extract"]] += x["n"]
                        if x["in_extract"] == "conflict":
                            counts["prepare_conflict"] = x["n"]
                        if x["in_extract"] == "conflict":
                            ids.update(x["ids"])
                    unexpected = []
                    for x in classified.groupBy("outcome").agg(
                            F.count("*").alias("n"),
                            F.array_sort(F.collect_set("appointment_id")).alias("ids")).collect():
                        if x["outcome"] in counts and x["outcome"] not in ("duplicate", "superseded"):
                            counts[x["outcome"]] += x["n"]
                            if x["outcome"] == "conflict":
                                ids.update(x["ids"])
                                counts["classify_conflict"] = x["n"]
                        else:
                            unexpected.append((x["outcome"], x["n"]))
                    counts["conflict_ids"] = sorted(ids)
                    return counts, unexpected
                ok, res = act("A3", outcomes, b)
                if not ok:
                    break
                r["counts"], r["unexpected"] = res
                c = r["counts"]
                print("BATCH %s in=%d %s" % (b, r["a2"]["rows"], " ".join("%s=%d" % (o, c[o]) for o in OUTCOMES)))
                for o, n in r["unexpected"]:
                    print("UNEXPECTED OUTCOME %s=%d" % (o, n))
                reasons = gate(r["a2"], c)
                r["gate"] = reasons
                if reasons:
                    print("GATE CLOSED %s: %s" % (b, "; ".join(reasons)))
                    print("BATCH %s REFUSED; NOTHING COMMITTED" % b)
                    for later, _ in batches[i + 1:]:
                        print("NOT APPLIED %s" % later)
                    break
                print("GATE OPEN %s" % b)
                if c["inserted"] + c["updated"] == 0:
                    r["nothing"] = True
                    print("NOTHING TO APPLY %s" % b)
                    continue

                def merge():
                    spark.conf.set(LABEL_KEY, "batch=%s" % b)
                    merge_builder(table, latest).execute()
                ok, _ = act("A4", merge, b)
                if not ok:
                    break
                commits += 1
                r["merged"] = True
                ok, a5 = act("A5", lambda: history_rows(DeltaTable.forPath(spark, table_uri), 1)[0], b)
                if not ok:
                    break
                r["a5"] = a5
                m = a5["operationMetrics"] or {}
                print("MERGED %s as version %d (inserted=%s updated=%s deleted=%s)"
                      % (b, a5["version"], m.get("numTargetRowsInserted"), m.get("numTargetRowsUpdated"),
                         m.get("numTargetRowsDeleted")))
                print("merge metrics (recorded): %s" % ", ".join("%s=%s" % kv for kv in sorted(m.items())))
                v = a5["version"]
                ok, row = act("A6", lambda: profile_row(at(v)), b)
                if not ok:
                    break
                r["a6"] = {"rows": row["rows"], "distinct": row["distinct"], "checksum": row["checksum"]}
                r["prev_version"], r["prev_rows"] = prev_version, prev_rows
                print("VERSION %d rows=%d (%d + %d) distinct=%d checksum=%d"
                      % (v, r["a6"]["rows"], prev_rows, c["inserted"], r["a6"]["distinct"], r["a6"]["checksum"]))
                bad = post_commit(prev_version, prev_rows, c, a5, r["a6"])
                r["post"] = bad
                if bad:
                    def restore():
                        spark.conf.set(LABEL_KEY, "restore-to=%d" % prev_version)
                        metrics = DeltaTable.forPath(spark, table_uri).restoreToVersion(prev_version).collect()
                        spark.conf.unset(LABEL_KEY)
                        return metrics, history_rows(DeltaTable.forPath(spark, table_uri), 1)[0]["version"]
                    ok, res = act("A7", restore, b)
                    print("CHECK FAILED AFTER COMMIT %s: %s" % (b, "; ".join(bad)))
                    if not ok:
                        break
                    commits += 1
                    r["restored_as"] = res[1]
                    print("RESTORED to version %d as version %d" % (prev_version, res[1]))
                    print("restore metrics (recorded, not checked): %s" % [x.asDict() for x in res[0]])
                    print('NEXT: fix or remove batch %s; the bad commit is version %d; to return to it for '
                          'inspection: DeltaTable.forPath(spark, "%s").restoreToVersion(%d)' % (b, v, table_path, v))
                    for later, _ in batches[i + 1:]:
                        print("NOT APPLIED %s" % later)
                    break
                prev_version, prev_rows = v, r["a6"]["rows"]
            if failed and stopped is None:
                stopped = "stopped after failed action %s" % failed[0][0]

            # S7 A8-A13 ----------------------------------------------------------------------
            if stopped is None and mode == "recover" and rec.get(WITHDRAWN, {}).get("merged"):
                def drill():
                    t = DeltaTable.forPath(spark, table_uri)
                    w = max(x["version"] for x in history_rows(t) if x["userMetadata"] == "batch=" + WITHDRAWN)
                    target = w - 1
                    spark.conf.set(LABEL_KEY, "restore-to=%d" % target)
                    metrics = t.restoreToVersion(target).collect()
                    spark.conf.unset(LABEL_KEY)
                    rv = history_rows(DeltaTable.forPath(spark, table_uri), 1)[0]["version"]
                    latest_df, before = at(rv), at(w - 1)
                    missing = before.exceptAll(latest_df).count()
                    extra = latest_df.exceptAll(before).count()
                    c_latest = checksum(latest_df).collect()[0][0]
                    c_before = checksum(before).collect()[0][0]
                    return {"w": w, "target": target, "r": rv, "missing": missing, "extra": extra,
                            "checksum": c_latest, "checksum_before": c_before, "metrics": [x.asDict() for x in metrics]}
                ok, a8 = act("A8", drill)
                if ok:
                    commits += 1
                    print("WITHDRAWN %s (version %d)" % (WITHDRAWN, a8["w"]))
                    print("RESTORED to version %d as version %d" % (a8["target"], a8["r"]))
                    print("restore metrics (recorded, not checked): %s" % a8["metrics"])
                    if a8["missing"] == 0 and a8["extra"] == 0:
                        print("RESTORED TABLE equal to version %d both ways; checksum %d" % (a8["w"] - 1, a8["checksum"]))
                    else:
                        print("RESTORED TABLE differs from version %d: missing=%d extra=%d; checksum %d (version %d: %d)"
                              % (a8["w"] - 1, a8["missing"], a8["extra"], a8["checksum"], a8["w"] - 1,
                                 a8["checksum_before"]))
                else:
                    stopped = "stopped after failed action A8"

            if stopped is None:
                ok, hist = act("A9", lambda: history_rows(DeltaTable.forPath(spark, table_uri)))
                if ok:
                    print("HISTORY %d versions:" % len(hist))
                    for x in hist:
                        m = x["operationMetrics"] or {}
                        line = "  %d %s" % (x["version"], x["operation"])
                        if x["userMetadata"]:
                            line += " " + x["userMetadata"]
                        if x["operation"] == "MERGE":
                            line += " inserted=%s updated=%s deleted=%s" % (
                                m.get("numTargetRowsInserted"), m.get("numTargetRowsUpdated"),
                                m.get("numTargetRowsDeleted"))
                        print(line)
                    if start is not None and start != -1 and commits == 0:
                        print("NO COMMIT: table still at version %d" % hist[-1]["version"])
                else:
                    stopped = "stopped after failed action A9"
            if stopped is None:
                def travel():
                    out = []
                    for x in hist[1:]:
                        df = at(x["version"])
                        row = df.agg(F.count("*").alias("rows")).crossJoin(checksum(df)).collect()[0]
                        out.append((x["version"], row["rows"], row["checksum"]))
                    return out
                ok, tt = act("A10", travel)
                if ok:
                    for v, n, cs in tt:
                        print("TIME TRAVEL v%d %d %d" % (v, n, cs))
                else:
                    stopped = "stopped after failed action A10"
            in_effect = []
            if hist is not None:
                for x in hist:
                    lab = x["userMetadata"] or ""
                    if x["operation"] == "MERGE" and lab.startswith("batch="):
                        in_effect.append((x["version"], lab[len("batch="):]))
                    elif x["operation"] == "RESTORE":
                        m = re.match(r"restore-to=(\d+)$", lab)
                        if m:
                            in_effect = [(v, bb) for v, bb in in_effect if v <= int(m.group(1))]
                if a8 is not None:  # a withdrawn batch leaves the job's inputs (Section 21.5.9)
                    in_effect = [(v, bb) for v, bb in in_effect if bb != WITHDRAWN]
            latest_v = hist[-1]["version"] if hist else None
            if stopped is None:
                files = dict(batches)

                def recompute():
                    ids = []
                    for _, bb in in_effect:
                        if bb not in ids:
                            ids.append(bb)
                    lat = at(latest_v)
                    if not ids:
                        return 0, lat.count(), 0, []
                    allrows = None
                    for bb in ids:
                        df = read_extract(spark, files[bb])
                        allrows = df if allrows is None else allrows.unionByName(df)
                    w = Window.partitionBy("appointment_id").orderBy(F.col("source_sequence").desc())
                    full = allrows.withColumn("rn", F.row_number().over(w)).filter("rn = 1").select(*FIELDS)
                    return (full.count(), lat.exceptAll(full).count(), full.exceptAll(lat).count(), ids)
                ok, a11 = act("A11", recompute)
                if ok:
                    n, missing, extra, ids = a11
                    print("in effect: %s" % (", ".join(ids) or "-"))
                    if missing == 0 and extra == 0:
                        print("FULL RECOMPUTE %d rows; equal to version %d both ways" % (n, latest_v))
                    else:
                        print("FULL RECOMPUTE %d rows; differs from version %d: missing=%d extra=%d"
                              % (n, latest_v, missing, extra))
                else:
                    stopped = "stopped after failed action A11"
            if stopped is None:
                def changes():
                    base_v = max([x["version"] for x in hist if x["userMetadata"] == "batch=baseline"] or [10 ** 9])
                    parts = [summary_changes(at(x["version"] - 1), at(x["version"]), x["version"], x["operation"],
                                             x["userMetadata"])
                             for x in hist if x["version"] > base_v and x["operation"] in ("MERGE", "RESTORE")]
                    allc = None
                    for p in parts:
                        allc = p if allc is None else allc.unionByName(p)
                    if allc is None:
                        allc = spark.createDataFrame([], CHANGE_SCHEMA)
                    prev = None
                    if os.path.exists(log_path):
                        old = spark.read.schema(CHANGE_SCHEMA).parquet(log_path)
                        prev = (allc.exceptAll(old).count(), old.exceptAll(allc).count())
                    allc.coalesce(1).write.mode("overwrite").parquet(log_path)
                    back = spark.read.schema(CHANGE_SCHEMA).parquet(log_path)
                    both = (allc.exceptAll(back).count(), back.exceptAll(allc).count())
                    rows = [x.asDict() for x in back.collect()]
                    return {"prev": prev, "both": both, "rows": rows, "schema": back.schema.simpleString()}
                ok, a12 = act("A12", changes)
                if ok:
                    per = {}
                    for x in a12["rows"]:
                        per[x["version"]] = per.get(x["version"], 0) + 1
                    text = ", ".join("v%d %d" % (v, per[v]) for v in sorted(per))
                    tail = ("FIRST WRITE" if a12["prev"] is None else
                            "identical to the previous run" if a12["prev"] == (0, 0) else
                            "differs from the previous run: new=%d gone=%d" % a12["prev"])
                    print("SUMMARY CHANGES %d rows%s; %s" % (len(a12["rows"]), " (%s)" % text if text else "", tail))
                    a12["per"] = per
                    a12["restated"] = {}
                    for x in hist:
                        lab = x["userMetadata"] or ""
                        if x["operation"] == "MERGE" and lab.startswith("batch=") and lab != "batch=baseline":
                            bb = lab[len("batch="):]
                            n = sum(1 for y in a12["rows"] if y["version"] == x["version"]
                                    and y["report_date"].isoformat() < bb[:10])
                            a12["restated"][bb] = (x["version"], n)
                    for bb, (v, n) in sorted(a12["restated"].items(), key=lambda kv: kv[1][0]):
                        print("RESTATED %s %d cells on report dates before %s" % (bb, n, bb[:10]))
                else:
                    stopped = "stopped after failed action A12"
            if stopped is None and mode == "normal":
                def named_profile():
                    out = {}
                    line = F.concat_ws(",", "appointment_id", "patient_id", "facility_code",
                                       F.date_format("scheduled_start_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"), "status",
                                       F.col("source_sequence").cast("string"),
                                       F.date_format("extracted_at_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
                    for bb in NAMED_BATCHES:
                        vs = [x["version"] for x in hist
                              if x["userMetadata"] == "batch=" + bb and x["operation"] == "MERGE"]
                        if not vs:
                            out[bb] = None
                            continue
                        df = at(max(vs)).filter(F.col("appointment_id").isin(list(NAMED)))
                        out[bb] = (max(vs), {x["appointment_id"]: x["line"]
                                             for x in df.select("appointment_id", line.alias("line")).collect()})
                    prof = {(x["facility_code"], x["status"]): x["n"] for x in
                            at(latest_v).groupBy("facility_code", "status").agg(F.count("*").alias("n")).collect()}
                    return out, prof
                ok, a13 = act("A13", named_profile)
                if ok:
                    named, prof = a13
                    for k in sorted(NAMED):
                        for bb in NAMED_BATCHES:
                            if named[bb] is None:
                                print("NAMED %s %s no version" % (k, bb))
                            else:
                                print("NAMED %s v%d %s" % (k, named[bb][0], named[bb][1].get(k, "absent")))
                    print("FINAL BY CLINIC AND STATUS")
                    for cl in sorted({k[0] for k in prof} | set(CLINICS)):
                        print("  %s  %s" % (cl, " ".join("%s=%d" % (s, prof.get((cl, s), 0)) for s in STATUS_COLS)))
                    for k in sorted(k for k in prof if k[0] not in CLINICS or k[1] not in STATUS_COLS):
                        print("  extra cell %s %s=%d" % (k[0], k[1], prof[k]))
                else:
                    stopped = "stopped after failed action A13"

        # S8 census (status tracker; no new Spark work) -------------------------------------
        tracker = sc.statusTracker()
        keys = []
        for lab, _, _, per in LABELS:
            keys += [(lab, b) for b, _ in batches] if per else [(lab, None)]
        census = {}
        for key in keys:
            infos = []
            for jid in sorted(tracker.getJobIdsForGroup(group_id(*key))):
                ji = tracker.getJobInfo(jid)
                infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
            census[key] = infos
        no_group_infos = []
        for jid in sorted(tracker.getJobIdsForGroup(None)):
            ji = tracker.getJobInfo(jid)
            no_group_infos.append((jid, ji.status if ji is not None else "UNKNOWN"))
        rows = []
        for key in keys:
            lab, b = key
            infos = census[key]
            if key not in ran:
                continue
            if lab == "P1":
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab.startswith("I"):
                outcome = "recorded"
            elif key in failed:
                outcome = "FAILED"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab + (" " + b if b else ""), len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        # Checks --------------------------------------------------------------------------
        failed_labels = {lab for lab, _ in failed}
        ran_labels = {lab for lab, _ in ran}

        def need(cid, labels):
            """FAIL if a needed action failed; SKIPPED if a needed action did not run; else True."""
            for lab in labels:
                if lab in failed_labels:
                    checks.put(cid, "FAIL", "action %s failed" % lab)
                    return False
            for lab in labels:
                if lab not in ran_labels:
                    checks.put(cid, "SKIPPED", stopped or "%s not run" % lab)
                    return False
            return True

        merged = [b for b in order if rec[b].get("merged") and "a6" in rec[b]]
        classified_b = [b for b in order if "counts" in rec[b]]
        exp_hist = HISTORY[mode]
        exp_by_v = {v: (op, lab, n, cs) for v, op, lab, n, cs in exp_hist}
        NONE4 = (None, None, None, None)

        if need("B1", ["A2"]):
            a = rec.get("baseline", {}).get("a2")
            if a is None:
                checks.put("B1", "SKIPPED", "baseline not read")
            elif a["rows"] == n_lines["baseline"] == 500:
                checks.put("B1", "PASS", "baseline read=500 file=500")
            else:
                checks.put("B1", "FAIL", "baseline read=%d file=%d" % (a["rows"], n_lines["baseline"]))
        if schemas:
            bad = [(k, s) for k, s in schemas.items() if s != EXPECTED_STATE]
            checks.put("S1", *(("FAIL", "%s %s" % bad[0]) if bad else
                               ("PASS", "%d extract and table schemas = Chapter 20's S1" % len(schemas))))
        if need("B2", ["A2"]):
            bad = [b for b in order if "a2" in rec[b] and rec[b]["a2"]["rows"] != n_lines[b]]
            checks.put("B2", *(("FAIL", "%s read=%d file=%d" % (bad[0], rec[bad[0]]["a2"]["rows"], n_lines[bad[0]]))
                               if bad else ("PASS", "every extract read = its lines counted without Spark")))
        if need("K2", ["A2"]):
            bad = [b for b in order if "a2" in rec[b] and (rec[b]["a2"]["null_id"] or rec[b]["a2"]["null_sequence"])]
            checks.put("K2", *(("FAIL", "%s null_id=%d null_sequence=%d" % (bad[0], rec[bad[0]]["a2"]["null_id"],
                                                                           rec[bad[0]]["a2"]["null_sequence"]))
                               if bad else ("PASS", "no null appointment_id or source_sequence")))
        if need("Q1", ["A1", "A3"]):
            why = None
            want = None
            if start == -1:
                want = FIRST[mode]
            elif mode in RERUN and start == RERUN[mode][0]:
                want = RERUN[mode][1]
            else:
                why = "start version %s expected -1%s" % (start, " or %d" % RERUN[mode][0] if mode in RERUN else "")
            if want is not None:
                for b, _ in batches:
                    if b not in want:
                        continue
                    if "counts" not in rec.get(b, {}):
                        why = "%s not classified" % b
                        break
                    got = counts_tuple(rec[b]["counts"], OUTCOMES)
                    diffs = ["%s=%d expected %d" % (o, g, e) for o, g, e in zip(OUTCOMES, got, want[b]) if g != e]
                    if diffs:
                        why = "%s %s" % (b, diffs[0])
                        break
            checks.put("Q1", *(("FAIL", why) if why else
                               ("PASS", "every batch's seven counts as Section 21.3 (%s)"
                                % ("first run" if start == -1 else "rerun"))))
        if need("R1", ["A2", "A3"]):
            bad = [b for b in classified_b if rec[b]["a2"]["rows"] != sum(rec[b]["counts"][o] for o in OUTCOMES)]
            checks.put("R1", *(("FAIL", "%s %d != %d" % (bad[0], rec[bad[0]]["a2"]["rows"],
                                                         sum(rec[bad[0]]["counts"][o] for o in OUTCOMES)))
                               if bad else ("PASS", "every line has exactly one of seven outcomes")))
        if need("G1", ["A3"]):
            why = None
            for b, _ in batches:
                g = rec.get(b, {}).get("gate")
                if mode == "mutation" and b == MUTATION_REFUSED:
                    if g is None:
                        why = "%s not reached" % b
                    elif not g:
                        why = "gate open %s" % b
                    elif g != ["conflict 2 (%s)" % ", ".join(MUTATION_CONFLICT)]:
                        why = "gate closed %s: %s" % (b, "; ".join(g))
                elif g is None:
                    why = "%s not applied" % b
                elif g:
                    why = "gate closed %s: %s" % (b, "; ".join(g))
                if why:
                    break
            if mode == "mutation":
                checks.put("G1", *(("FAIL", why) if why else
                                   ("PASS", "planted refusal found: batch 2026-03-09 conflict 2: A20-0577")))
            else:
                checks.put("G1", *(("FAIL", why) if why else ("PASS", "open for every batch; every batch reached")))
        if need("M2", ["A3"]):
            bad = []
            done = [x for x in order if rec[x].get("merged")]
            for b in done:
                a5 = rec[b].get("a5")
                if a5 is None:
                    bad.append("%s no commit read" % b)
                    continue
                m = a5["operationMetrics"] or {}
                c = rec[b]["counts"]
                pv = rec[b].get("prev_version")
                for f, g, e in (("version", a5["version"], None if pv is None else pv + 1),
                                ("operation", a5["operation"], "MERGE"), ("label", a5["userMetadata"], "batch=" + b),
                                ("numTargetRowsInserted", int(m.get("numTargetRowsInserted", -1)), c["inserted"]),
                                ("numTargetRowsUpdated", int(m.get("numTargetRowsUpdated", -1)), c["updated"]),
                                ("numTargetRowsDeleted", int(m.get("numTargetRowsDeleted", -1)), 0)):
                    if e is not None and g != e:
                        bad.append("%s %s=%s expected %s" % (b, f, g, e))
            checks.put("M2", *(("FAIL", "; ".join(bad)) if bad else
                               ("PASS", "%d merged batches: version, MERGE, label and the three metrics as classified"
                                % len(done))))
        if need("K1", ["A3"]):
            bad = [b for b in merged if rec[b]["a6"]["rows"] != rec[b]["a6"]["distinct"]]
            checks.put("K1", *(("FAIL", "%s rows=%d distinct=%d" % (bad[0], rec[bad[0]]["a6"]["rows"],
                                                                    rec[bad[0]]["a6"]["distinct"]))
                               if bad else ("PASS", "one row per booking at every merged version")))
        if need("R4", ["A3"]):
            bad = [b for b in merged if rec[b]["a6"]["rows"] != rec[b]["prev_rows"] + rec[b]["counts"]["inserted"]]
            checks.put("R4", *(("FAIL", "%s rows=%d expected %d + %d" % (bad[0], rec[bad[0]]["a6"]["rows"],
                                                                         rec[bad[0]]["prev_rows"],
                                                                         rec[bad[0]]["counts"]["inserted"]))
                               if bad else ("PASS", "every merged version = previous + inserted")))
        if need("C1", ["A10"]):
            bad = []
            for b in merged:  # versions beyond the mode's history are H1's to report
                v = rec[b]["a5"]["version"]
                e = exp_by_v.get(v, NONE4)[3]
                if v in exp_by_v and rec[b]["a6"]["checksum"] != e:
                    bad.append("version %d checksum=%d expected %s" % (v, rec[b]["a6"]["checksum"], e))
            for v, _n, cs in tt or []:
                e = exp_by_v.get(v, NONE4)[3]
                txt = "version %d checksum=%d expected %s" % (v, cs, e)
                if v in exp_by_v and cs != e and txt not in bad:
                    bad.append(txt)
            checks.put("C1", *(("FAIL", "; ".join(bad)) if bad else
                               ("PASS", "every merged and every time-travel checksum as Section 21.3")))
        if need("H1", ["A9"]):
            bad = []
            for x in hist:
                e = exp_by_v.get(x["version"])
                if e is None:
                    continue
                for f, g, w in (("operation", x["operation"], e[0]), ("label", x["userMetadata"], e[1])):
                    if g != w:
                        bad.append("version %d %s=%s expected %s" % (x["version"], f, g, w))
            if len(hist) != len(exp_hist):
                bad.append("history versions=%d expected %d" % (len(hist), len(exp_hist)))
            if start not in (None, -1) and hist[-1]["version"] != start and not bad:
                bad.append("rerun added versions after %d" % start)
            checks.put("H1", *(("FAIL", "; ".join(bad)) if bad else
                               ("PASS", "versions 0-%d, operations and labels as Section 21.3" % exp_hist[-1][0])))
        if need("T1", ["A10"]):
            bad = ["version %d rows=%d expected %s" % (v, n, exp_by_v.get(v, NONE4)[2])
                   for v, n, _ in tt if v in exp_by_v and n != exp_by_v[v][2]]
            checks.put("T1", *(("FAIL", "; ".join(bad)) if bad else
                               ("PASS", "every version after 0 read with the expected count")))
        if need("I1", ["A11"]):
            n, missing, extra, _ids = a11
            lat_rows = [x[1] for x in tt if x[0] == latest_v] if tt else []
            if missing or extra or (lat_rows and n != lat_rows[0]):
                checks.put("I1", "FAIL", "recompute missing=%d extra=%d" % (missing, extra))
            else:
                checks.put("I1", "PASS", "full recompute = latest version both ways (%d rows)" % n)
        if need("L1", ["A12"]):
            bad = []
            want = CHANGES[mode]
            per = a12["per"]
            for v in sorted(set(want) | set(per)):
                if per.get(v, 0) != want.get(v, 0):
                    bad.append("version %d rows=%d expected %d" % (v, per.get(v, 0), want.get(v, 0)))
            for bb, e in RESTATED[mode].items():
                got = a12["restated"].get(bb)
                if got is None:
                    bad.append("RESTATED %s no version" % bb)
                elif got[1] != e:
                    bad.append("RESTATED %s %d expected %d" % (bb, got[1], e))
            if "2026-03-09" in RESTATED[mode] and "2026-03-09" in a12["restated"]:
                v9 = a12["restated"]["2026-03-09"][0]
                got17 = sorted((y["report_date"].isoformat(), y["facility_code"], y["status"], y["old_count"],
                                y["new_count"]) for y in a12["rows"]
                               if y["version"] == v9 and y["report_date"].isoformat() < "2026-03-09")
                if got17 != RESTATED_0309:
                    bad.append("the seventeen restatements of 2026-03-09 differ (%d rows; first difference %s)"
                               % (len(got17), next((g for g in got17 if g not in RESTATED_0309), "-")))
            total, etotal = len(a12["rows"]), sum(want.values())
            if total != etotal:
                bad.append("rows=%d expected %d" % (total, etotal))
            if a12["both"] != (0, 0):
                bad.append("read-back differs from what was written: %d/%d" % a12["both"])
            checks.put("L1", *(("FAIL", "; ".join(bad)) if bad else
                               ("PASS", "%d rows as Section 21.3; restatements exact; read-back equal both ways"
                                % total)))
            checks.put("S2", *(("FAIL", a12["schema"]) if a12["schema"] != EXPECTED_CHANGE else
                               ("PASS", "summary-change log schema as specified")))
        if need("F1", ["A9", "A12"]):
            why = None
            logdir = os.path.join(table_path, "_delta_log")
            for v in range(0, latest_v + 1):
                p = os.path.join(logdir, "%020d.json" % v)
                if not os.path.exists(p):
                    why = "%s missing" % p
                    break
            parts = [f for f in os.listdir(table_path) if re.match(r"part-.*\.parquet$", f)]
            if why is None and not parts:
                why = "%s/part-*.parquet missing" % table_path
            if why is None and not os.path.exists(os.path.join(log_path, "_SUCCESS")):
                why = "%s missing" % os.path.join(log_path, "_SUCCESS")
            print("table directory (recorded, not checked): %d part files; _delta_log: %s"
                  % (len(parts), ", ".join(sorted(os.listdir(logdir)))))
            checks.put("F1", *(("FAIL", why) if why else
                               ("PASS", "commit files 0-%d, part files, summary_changes/_SUCCESS" % latest_v)))
        if need("I2", ["A1", "A9", "A12"]):
            if start == -1:
                checks.put("I2", "PASS", "FIRST WRITE")
            else:
                bad = []
                if commits:
                    bad.append("%d commits in this run" % commits)
                if hist[-1]["version"] != start:
                    bad.append("latest version %d expected %d" % (hist[-1]["version"], start))
                if a12["prev"] != (0, 0):
                    bad.append("previous log comparison %s expected 0 and 0" % (a12["prev"],))
                checks.put("I2", *(("FAIL", "; ".join(bad)) if bad else
                                   ("PASS", "no commit; still version %d; log identical to the previous run" % start)))
        if mode != "normal":
            for cid in ("J1", "W1"):
                checks.put(cid, "SKIPPED", "%s mode" % mode)
        elif need("J1", ["A13"]):
            named, prof = a13
            why = None
            for k in sorted(NAMED):
                for idx, bb in enumerate(NAMED_BATCHES):
                    if named[bb] is None:
                        why = "no version for batch %s" % bb
                        break
                    got = named[bb][1].get(k)
                    if got != NAMED[k][idx]:
                        why = "at version %d %s is %s, expected %s" % (named[bb][0], k, got or "absent",
                                                                       NAMED[k][idx] or "absent")
                        break
                if why:
                    break
            checks.put("J1", *(("FAIL", why) if why else
                               ("PASS", "6 named bookings at the versions of 2026-03-08 and 2026-03-09")))
            why = None
            for cl in CLINICS:
                for s, e in zip(STATUS_COLS, PROFILE[cl]):
                    if prof.get((cl, s), 0) != e:
                        why = "first difference: %s %s %d, expected %d" % (cl, s, prof.get((cl, s), 0), e)
                        break
                if why:
                    break
            if why is None and len(prof) != 15:
                why = "%d cells expected 15" % len(prof)
            checks.put("W1", *(("FAIL", why) if why else ("PASS", "15 cells as Section 21.3")))
        if "W1" not in checks.results:
            need("W1", ["A13"])
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif need("E1", ["A3", "A10"]):
            r = rec.get("2026-03-06", {})
            why = None
            if "counts" not in r:
                why = "2026-03-06 not classified"
            elif r["a2"]["rows"] != 0 or any(r["counts"][o] for o in OUTCOMES):
                why = "2026-03-06 in=%d %s" % (r["a2"]["rows"], counts_tuple(r["counts"], OUTCOMES))
            elif not r.get("nothing"):
                why = "2026-03-06 was not NOTHING TO APPLY"
            elif latest_v != 1 or not tt or tt[-1][2] != 1026322772111:
                why = "latest version %s checksum %s expected 1 and 1026322772111" % (latest_v, tt[-1][2] if tt else "-")
            checks.put("E1", *(("FAIL", why) if why else
                               ("PASS", "0 in, every outcome 0, NOTHING TO APPLY; version 1 with the baseline checksum")))
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif need("M1", ["A3", "A9"]):
            r = rec.get(MUTATION_REFUSED, {})
            why = None
            if "counts" not in r:
                why = "%s not classified" % MUTATION_REFUSED
            elif counts_tuple(r["counts"], OUTCOMES) != FIRST["mutation"][MUTATION_REFUSED]:
                why = "%s outcomes %s" % (MUTATION_REFUSED, counts_tuple(r["counts"], OUTCOMES))
            elif r["counts"]["conflict_ids"] != MUTATION_CONFLICT:
                why = "conflict ids %s" % r["counts"]["conflict_ids"]
            else:
                vs = [x["version"] for x in hist if x["userMetadata"] == "batch=" + MUTATION_REFUSED]
                if vs:
                    why = "%s committed as version %d" % (MUTATION_REFUSED, max(vs))
                elif latest_v != 4:
                    why = "latest version %d expected 4" % latest_v
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "2026-03-09 1/3/9/15/2/5/2, conflict A20-0577; nothing committed; version 4")))
        if mode != "recover":
            checks.put("V1", "SKIPPED", "%s mode" % mode)
        elif need("V1", ["A8", "A9", "A12"]):
            bad = []
            if a8["w"] != 6:
                bad.append("withdrawn batch committed as version %d expected 6" % a8["w"])
            v7 = [x for x in hist if x["version"] == 7]
            if not v7 or v7[0]["operation"] != "RESTORE":
                bad.append("version 7 operation=%s expected RESTORE" % (v7[0]["operation"] if v7 else "absent"))
            elif v7[0]["userMetadata"] != "restore-to=5":
                bad.append("version 7 label=%s expected restore-to=5" % v7[0]["userMetadata"])
            if a8["missing"] or a8["extra"]:
                bad.append("missing=%d extra=%d" % (a8["missing"], a8["extra"]))
            if a8["checksum"] != 1226557233762:
                bad.append("checksum=%d expected 1226557233762" % a8["checksum"])
            six = sorted((y["report_date"], y["facility_code"], y["status"], y["new_count"], y["old_count"])
                         for y in a12["rows"] if y["version"] == 6)
            seven = sorted((y["report_date"], y["facility_code"], y["status"], y["old_count"], y["new_count"])
                           for y in a12["rows"] if y["version"] == 7)
            if six != seven:
                bad.append("version 7's summary changes are not version 6's swapped (%d vs %d rows)"
                           % (len(seven), len(six)))
            checks.put("V1", *(("FAIL", "; ".join(bad)) if bad else
                               ("PASS", "withdrawn as v6; v7 RESTORE restore-to=5 equal to v5 both ways; "
                                        "checksum 1226557233762; v7 = v6 swapped")))

        # X1, X3 execution observations (Chapter 5 semantics) ---------------------------------
        p1_jobs = [j for key in keys if key[0] == "P1" for j, _ in census[key]]
        if stopped is not None and not stopped.startswith("stopped after"):
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode in ("mutation", "recover"):
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", "%s mode" % mode)
        else:
            if p1_jobs:
                checks.put("X1", "FAIL", "plan_jobs=%d (jobs %s)" % (len(p1_jobs), ",".join(map(str, p1_jobs))))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
            if mode == "normal":
                seen, dupj, bad, silent = {}, [], [], []
                for key in keys:
                    for jid, _status in census[key]:
                        if jid in seen:
                            dupj.append(jid)
                        seen[jid] = key
                for key in keys:
                    if key[0] not in ACTION_LABELS or key not in ran:
                        continue
                    if not census[key]:
                        silent.append(key[0] + (" " + key[1] if key[1] else ""))
                    for jid, status in census[key]:
                        if status != "SUCCEEDED":
                            bad.append("%d:%s" % (jid, status))
                if bad or dupj or no_group_infos:
                    checks.put("X3", "FAIL", "not succeeded=%s duplicate ids=%s no-group jobs=%s"
                               % (bad or "-", dupj or "-", [j for j, _ in no_group_infos] or "-"))
                elif silent:
                    checks.put("X3", "INCONCLUSIVE", "no job recorded for %s" % ", ".join(silent))
                else:
                    checks.put("X3", "PASS", "every action label OBSERVED, all SUCCEEDED, no no-group job "
                                             "(job counts recorded, not asserted)")
            else:
                checks.put("X3", "SKIPPED", "%s mode" % mode)

        # Summary, pause and exit -------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        if stopped is None or stopped.startswith("stopped after"):
            if mode in ("normal", "empty") and passed(("Q1", "C1") + (("J1", "W1") if mode == "normal" else ("E1",))):
                print("BUSINESS OK")
            if passed(("S1", "S2")):
                print("SCHEMA OK")
            if mode in ("normal", "empty"):
                if passed(("B1", "B2", "K2", "R1", "M2", "K1", "R4")):
                    print("RECONCILED OK")
                if passed(("H1", "T1", "I1", "L1", "F1")):
                    print("HISTORY OK")
                if passed(("I2",)):
                    print("IDEMPOTENT OK")
        if failed_ids:
            print("VERIFY FAILED: %s" % ", ".join(failed_ids))
            code = 1
        elif mode == "mutation":
            print("MUTATION OK")
            code = 0
        elif mode == "recover":
            print("RECOVERY OK")
            code = 0
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        else:
            print("VERIFY OK (%s)" % mode)
            code = 0
        sys.stdout.flush()
        if pause:
            print("UI open at %s - press Enter to finish" % ui_url)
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
