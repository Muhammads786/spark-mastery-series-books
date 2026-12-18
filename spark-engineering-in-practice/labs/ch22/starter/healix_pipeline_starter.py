"""Healix Chapter 22: one pipeline - bronze, silver, a checked gold publication, and recovery after a crash.

Exercise b1-hx-ch22-ex01 (spec v2), chapter Draft v2 Section 22.4.2 (S1-S9).
Wave 2 session S05 pack (Colab baseline D-143/D-144, Delta variant). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module labs/ch22/pipeline.py, your
Chapter 21 module labs/ch21/table.py and your Chapter 20 module labs/ch20/apply.py after the arguments are read:
    python labs/ch22/healix_pipeline.py [--empty | --mutation | --drill <bronze|silver|staging|publish>] [--pause]
Exit codes: 0 MUTATION OK / DRILL OK, 1 any FAIL, a stop (G0, V0, an import failure, an unreadable input, a jar
that fails its SHA-256 check) or a simulated crash, 2 usage (before Spark starts), 3 INCONCLUSIVE. Counts and
checksums are compared as integers, strings exactly. File names, file counts, byte sizes, started_at, durations
and job counts are recorded, never asserted; no speed claim. This application changes tables in place, only
under output/ch22/.
"""
import glob
import importlib
import importlib.metadata
import json
import os
import re
import sys
from datetime import datetime, timezone

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch22-pipeline"
DATA20 = os.path.join("data", "healix", "ch20")
DATA21 = os.path.join("data", "healix", "ch21")
PIPELINE_DIR, PIPELINE_MODULE = os.path.join("labs", "ch22", "starter"), "pipeline_colleague"  # the module this application imports
OUTPUT_ROOT = os.path.join("output", "ch22", "starter")  # ex02: the starter writes here
DRILL_STAGES = ("bronze", "silver", "staging", "publish")
DRILL_RUN = "2026-03-09-1"
_FIRST4 = [("2026-03-05", "baseline", os.path.join(DATA20, "baseline.csv")),
           ("2026-03-06", "2026-03-06", os.path.join(DATA20, "delta-2026-03-06.csv")),
           ("2026-03-07", "2026-03-07", os.path.join(DATA20, "delta-2026-03-07.csv")),
           ("2026-03-08", "2026-03-08", os.path.join(DATA20, "delta-2026-03-08.csv"))]
RUNS = {  # mode -> [(run date, batch, file)], in date order (Section 22.3)
    "normal": _FIRST4 + [("2026-03-09", "2026-03-09", os.path.join(DATA21, "delta-2026-03-09.csv"))],
    "empty": [_FIRST4[0], ("2026-03-06", "2026-03-06", os.path.join(DATA20, "delta-empty.csv"))],
    "mutation": _FIRST4 + [("2026-03-09", "2026-03-09", os.path.join(DATA21, "delta-2026-03-09-mutation.csv"))],
}
OUTCOME_KEYS = ("in", "duplicate", "superseded", "inserted", "updated", "unchanged", "stale", "conflict")
_N = (40, 0, 0, 25, 12, 3, 0, 0)
FIRST_OUTCOMES = {"2026-03-05": (500, 0, 0, 500, 0, 0, 0, 0), "2026-03-06": _N, "2026-03-07": _N,
                  "2026-03-08": _N, "2026-03-09": (37, 1, 4, 10, 15, 2, 5, 0)}
EMPTY_06 = (0, 0, 0, 0, 0, 0, 0, 0)
MUTATION_09 = (37, 1, 3, 9, 15, 2, 5, 2)
RECOVERY_09 = {"bronze": FIRST_OUTCOMES["2026-03-09"], "silver": (37, 1, 4, 0, 0, 27, 5, 0),
               "staging": (37, 1, 4, 0, 0, 27, 5, 0), "publish": (37, 1, 4, 0, 0, 27, 5, 0)}
# Section 22.3: layer -> [(rows, checksum)] by version (normal); silver version 0 is CREATE TABLE
BRONZE = [(500, 1026322772111), (540, 1113929016158), (580, 1200938516600), (620, 1277307318763),
          (657, 1367591794223)]
BRONZE_MUTATION_4 = (657, 1368113083098)
SILVER = [(0, 0), (500, 1026322772111), (525, 1084320155917), (550, 1140400487034), (575, 1193520414864),
          (585, 1226557233762)]
SILVER_METRICS = [None, (500, 0, 0), (25, 12, 0), (25, 12, 0), (25, 12, 0), (10, 15, 0)]
GOLD = {1: (24, 500, 51449930118), 2: (52, 525, 113730470487), 3: (66, 550, 145888023399),
        4: (74, 575, 159189683472), 5: (90, 585, 190899860008)}  # silver version -> (cells, total, gold checksum)
GOLD_CHANGES = {1: (37, 12), 2: (34, 14), 3: (39, 18), 4: (27, 17)}  # gold version -> (cells changed, restated)
NAMED = [  # (report_date, facility, status, gold v3, gold v4); None = absent
    ("2026-03-02", "HX-BLK", "booked", 22, 22), ("2026-03-04", "HX-BLK", "attended", None, 2),
    ("2026-03-04", "HX-BLK", "booked", 33, 30), ("2026-03-07", "HX-CBD", "attended", 1, 2),
    ("2026-03-07", "HX-CBD", "booked", 11, 10), ("2026-03-16", "HX-PAR", "cancelled", None, 1)]
STATUS_COLS = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")
PROFILE = {"HX-BLK": (7, 160, 21, 4, 3), "HX-CBD": (9, 160, 18, 4, 4), "HX-PAR": (5, 166, 17, 3, 4)}
MUTATION_CONFLICT = "conflict 2 (A20-0577)"
STAGING_DIRS = {"normal": 5, "empty": 2, "mutation": 4, "drill-bronze": 5, "drill-silver": 5, "drill-staging": 6,
                "drill-publish": 6}
EXPECTED_STATE = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
                  "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
EXPECTED_BRONZE = EXPECTED_STATE[:-1] + ",batch_id:string>"
EXPECTED_GOLD = "struct<report_date:date,facility_code:string,status:string,appointments:bigint>"
MANIFEST_KEYS = ("attempt", "batch_id", "bronze_version", "failure", "gold_checksum", "gold_rows", "gold_version",
                 "outcomes", "run_date", "run_id", "silver_version", "stages_completed", "started_at", "status")
LABELS = [  # (label, slug, what, per run); the silver stage keeps Chapter 21's labels (prefix s in the key)
    ("I1", "define-reads", "define the reads", False),
    ("A1", "open", "open or create the tables; start versions", False),
    ("A2", "bronze-batch", "this batch's rows already in bronze", True),
    ("A3", "read-extract", "the extract's count, null keys and checksum", True),
    ("A4", "bronze-append", "bronze append", True),
    ("A5", "bronze-commit", "the bronze commit: version and count", True),
    ("sP1", "plan", "silver: prepare, latest, classify; schemas", True),
    ("sA2", "extract", "silver: the batch's count and null keys", True),
    ("sA3", "outcomes", "silver: the outcome counts (prepare and classify)", True),
    ("sA4", "merge", "silver: MERGE", True),
    ("sA5", "commit", "silver: the commit's version and metrics", True),
    ("sA6", "version", "silver: count, distinct, checksum at that version", True),
    ("sA7", "restore", "silver: restore after a failed post-commit check", True),
    ("A6", "stage", "write the staged summary", True),
    ("A7", "staged-check", "read it back; its statistics and checksum", True),
    ("A8", "compare", "staged vs published, both ways", True),
    ("A9", "publish", "gold overwrite", True),
    ("A10", "published-check", "the publication: version, read-back, checksum", True),
    ("A11", "gold-restore", "restore gold after a failed publish check", True),
    ("A12", "history", "the three histories", False),
    ("A13", "time-travel", "every version of every layer: count and checksum; gold changes", False),
    ("A14", "recompute", "the full recompute from bronze", False),
    ("A15", "lineage", "gold = summary of silver", False),
    ("A16", "named-profile", "named cells; profile", False),
]
SLUG = {lab: slug for lab, slug, _, _ in LABELS}
WHAT = {lab: what for lab, _, what, _ in LABELS}
ACTION_LABELS = tuple(lab for lab, _, _, _ in LABELS if lab[0] == "A" or lab.startswith("sA"))
CHECK_ORDER = ["G0", "V0", "S1", "B1", "K2", "Q1", "R1", "G1", "M2", "P1", "P2", "C1", "H1", "I1", "L1", "N1", "F1",
               "I2", "J1", "W1", "E1", "M1", "D1", "X1", "X3"]
USAGE = "usage: healix_pipeline.py [--empty | --mutation | --drill <bronze|silver|staging|publish>] [--pause]"
LABEL_KEY = "spark.databricks.delta.commitInfo.userMetadata"


def group_id(label, run_id=None):
    shown = label[1:] if label.startswith("s") else label
    if run_id is None:
        return "ch22-%s-%s" % (shown, SLUG[label])
    return "ch22-%s-%s-%s" % (shown, run_id, SLUG[label])


def expected_layers(mode):
    """mode -> {layer: [(version, operation, label, rows, checksum)]} for the latest state (Section 22.3)."""
    drill = mode[6:] if mode.startswith("drill-") else None
    dates = [d for d, _, _ in RUNS["empty" if mode == "empty" else "normal"]]
    rid = {d: d + "-1" for d in dates}
    if drill:
        rid09 = "2026-03-09-2"
    if mode == "empty":
        bronze = [(0, "WRITE", "run=2026-03-05-1") + BRONZE[0]]
        silver = [(0, "CREATE TABLE", None) + SILVER[0], (1, "MERGE", "run=2026-03-05-1") + SILVER[1]]
        gold = [(0, "WRITE", "run=2026-03-05-1") + GOLD[1][::2]]
        return {"bronze": bronze, "silver": silver, "gold": gold}
    bronze = [(v, "WRITE", "run=" + rid[d]) + BRONZE[v] for v, d in enumerate(dates)]
    silver = [(0, "CREATE TABLE", None) + SILVER[0]] + [(v + 1, "MERGE", "run=" + rid[d]) + SILVER[v + 1]
                                                         for v, d in enumerate(dates)]
    gold = [(v, "WRITE", "run=" + rid[d]) + GOLD[v + 1][::2] for v, d in enumerate(dates)]
    if mode == "mutation":
        bronze[4] = (4, "WRITE", "run=2026-03-09-1") + BRONZE_MUTATION_4
        return {"bronze": bronze, "silver": silver[:5], "gold": gold[:4]}
    if drill == "bronze":
        silver[5] = (5, "MERGE", "run=" + rid09) + SILVER[5]
    if drill in ("bronze", "silver", "staging"):
        gold[4] = (4, "WRITE", "run=" + rid09) + GOLD[5][::2]
    return {"bronze": bronze, "silver": silver, "gold": gold}


def expected_manifests(mode):
    """mode -> {run_id: dict of the checked manifest fields} after the mode's complete story (Section 22.3)."""
    drill = mode[6:] if mode.startswith("drill-") else None
    runs = RUNS["normal" if drill else mode]
    out = {}
    all4 = list(DRILL_STAGES)
    for i, (d, b, _f) in enumerate(runs):
        o = FIRST_OUTCOMES[d]
        bv, sv, gv = i, i + 1, i
        if mode == "empty" and d == "2026-03-06":
            o, bv, sv, gv = EMPTY_06, 0, 1, 0
        m = {"run_id": d + "-1", "run_date": d, "batch_id": b, "attempt": 1, "status": "succeeded",
             "stages_completed": all4, "bronze_version": bv, "silver_version": sv, "gold_version": gv,
             "outcomes": dict(zip(OUTCOME_KEYS, o)), "gold_rows": GOLD[sv][0], "gold_checksum": GOLD[sv][2],
             "failure": None}
        if d == "2026-03-09" and mode == "mutation":
            for a in (1, 2):
                out["%s-%d" % (d, a)] = dict(m, run_id="%s-%d" % (d, a), attempt=a, status="failed",
                                             stages_completed=["bronze"], silver_version=None, gold_version=None,
                                             outcomes=dict(zip(OUTCOME_KEYS, MUTATION_09)), gold_rows=None,
                                             gold_checksum=None, failure="silver gate closed: " + MUTATION_CONFLICT)
            continue
        if d == "2026-03-09" and drill:
            k = all4.index(drill) + 1
            crash = dict(m, status="failed", stages_completed=all4[:k], failure="abandoned after " + drill)
            if k < 2:
                crash.update(silver_version=None, outcomes=None)
            if k < 4:
                crash.update(gold_version=None, gold_rows=None, gold_checksum=None)
            out[d + "-1"] = crash
            out[d + "-2"] = dict(m, run_id=d + "-2", attempt=2, outcomes=dict(zip(OUTCOME_KEYS, RECOVERY_09[drill])))
            continue
        out[d + "-1"] = m
    return out


# S2 Arguments -----------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause, i = None, False, 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("--empty", "--mutation"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--drill":
            if mode is not None or i + 1 >= len(argv) or argv[i + 1] not in DRILL_STAGES:
                return None
            mode = "drill-" + argv[i + 1]
            i += 1
        elif arg == "--pause":
            if pause:
                return None
            pause = True
        else:
            return None
        i += 1
    return (mode or "normal", pause)


def count_records(path):
    """The number of newline-terminated lines after the header, without Spark."""
    with open(path, "rb") as fh:
        return max(fh.read().count(b"\n") - 1, 0)


def write_manifest(runs_dir, m):
    """S9: keys sorted, written to <run ID>.json.tmp and moved over the manifest with os.replace."""
    os.makedirs(runs_dir, exist_ok=True)
    path = os.path.join(runs_dir, m["run_id"] + ".json")
    with open(path + ".tmp", "w", encoding="utf-8") as fh:
        fh.write(json.dumps(m, sort_keys=True))
    os.replace(path + ".tmp", path)


def read_manifests(runs_dir):
    out = []
    for p in sorted(glob.glob(os.path.join(runs_dir, "*.json"))):
        with open(p, encoding="utf-8") as fh:
            out.append(json.load(fh))
    return out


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

    def first(self, cid, reasons, ok_text):
        self.put(cid, *(("FAIL", reasons[0]) if reasons else ("PASS", ok_text)))


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args
    drill = mode[6:] if mode.startswith("drill-") else None
    runs = RUNS["normal" if drill else mode]

    # S2 imports (before Spark starts) -----------------------------------------------
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(os.path.join("labs", "ch21")),
                  os.path.abspath(PIPELINE_DIR), os.path.abspath(".")):
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from apply import FIELDS, check_header, checksum, classify, read_extract
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply %s\n" % exc.__class__.__name__)
        return 1
    try:
        from table import CLINIC_TZ, create_builder, gate, latest_of, merge_builder, post_commit, prepare
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: table %s\n" % exc.__class__.__name__)
        return 1
    try:
        from delta.tables import DeltaTable
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: delta %s\n" % exc.__class__.__name__)
        return 1
    try:
        pm = importlib.import_module(PIPELINE_MODULE)
        STAGES, GOLD_COLUMNS, GOLD_SCHEMA, RUN_STATUSES = pm.STAGES, pm.GOLD_COLUMNS, pm.GOLD_SCHEMA, pm.RUN_STATUSES
        run_label, bronze_of, batch_rows, daily_summary = pm.run_label, pm.bronze_of, pm.batch_rows, pm.daily_summary
        gold_checksum, gold_gate, plan_runs, abandoned = pm.gold_checksum, pm.gold_gate, pm.plan_runs, pm.abandoned
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (PIPELINE_MODULE, exc.__class__.__name__))
        return 1
    _ = (RUN_STATUSES, FIELDS)

    # S3 headers (G0), input counts and the plan, without Spark ---------------------------
    out_dir = os.path.join(OUTPUT_ROOT, mode)
    paths = {"bronze": os.path.join(out_dir, "bronze", "appointments_raw"),
             "silver": os.path.join(out_dir, "silver", "appointments"),
             "gold": os.path.join(out_dir, "gold", "daily_summary")}
    uri = {k: os.path.abspath(v) for k, v in paths.items()}  # Spark is given absolute paths (Delta 4.3.1; MISMATCHES)
    runs_dir = os.path.join(out_dir, "runs")
    staging_dir = os.path.join(out_dir, "staging")
    checks = Checks()
    n_lines = {}
    try:
        for d, b, path in runs:
            g0 = check_header(path)
            if g0 is not None:
                print("G0 FAIL: %s" % g0)
                print("VERIFY FAILED: G0")
                return 1
            n_lines[d] = count_records(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    checks.put("G0", "PASS", "%d headers are the agreed 7 columns" % len(runs))
    print("INPUT %s (counted without Spark); headers OK" % "; ".join("%s %s %d" % (d, b, n_lines[d])
                                                                       for d, b, _ in runs))
    try:
        manifests = read_manifests(runs_dir)
    except Exception as exc:
        sys.stderr.write("MANIFESTS UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    for m in abandoned(manifests):
        write_manifest(runs_dir, m)
        print("ABANDONED %s: running -> failed (%s)" % (m["run_id"], m["failure"]))
    manifests = read_manifests(runs_dir)
    plan = plan_runs([d for d, _, _ in runs], manifests)
    for d, action, rid in plan:
        print("PLAN %s %s" % (d, "SKIP (%s succeeded)" % rid if action == "SKIP" else "RUN " + rid))
    try:
        from tools.delta_jars import checked_jar_paths
        jar_paths = checked_jar_paths()
    except Exception as exc:
        sys.stderr.write("JARS NOT CHECKED: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("jars: %d checked against tools/jars.lock.json" % len(jar_paths))
    print("clinic time zone (table.py): %s" % CLINIC_TZ)

    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    # S4 Session: Chapter 21's session; the Delta settings and the checked jars on the first builder ----------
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
        print("runs: %s" % ", ".join("%s %s from %s" % (d, b, f) for d, b, f in runs))
        print("layers: bronze %s; silver %s; gold %s" % (paths["bronze"], paths["silver"], paths["gold"]))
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
        if v0_bad:
            print(checks.line("G0"))
            print(checks.line("V0"))
            print("VERIFY FAILED: V0")
            return 1

        ran, failed_actions = set(), []

        def act(label, fn, run_id=None):
            """Run one labelled action. On an exception: ACTION FAILED; the caller fails the run."""
            sc.setJobGroup(group_id(label, run_id), "%s: %s" % (group_id(label, run_id), WHAT[label]))
            ran.add((label, run_id))
            try:
                return True, fn()
            except Exception as exc:
                failed_actions.append((label, run_id))
                print("ACTION FAILED %s: %s" % (label[1:] if label.startswith("s") else label, exc.__class__.__name__))
                detail = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
                hits = [ln for ln in detail if re.search(r"\[[A-Z_]+(\.[A-Z_]+)*\]", ln)]
                print("action error detail: %s" % ((hits or detail or ["-"])[0][:300]))
                cond = getattr(exc, "getCondition", None)
                try:
                    print("action error condition: %s" % (cond() if cond else "-"))
                except Exception:
                    print("action error condition: -")
                return False, exc.__class__.__name__
            finally:
                if label in ("A4", "sA4", "sA7", "A9", "A11"):
                    spark.conf.unset(LABEL_KEY)

        def is_delta(layer):
            return DeltaTable.isDeltaTable(spark, uri[layer])

        def at(layer, v):
            return spark.read.format("delta").option("versionAsOf", v).load(uri[layer])

        def history_rows(layer, n=None):
            t = DeltaTable.forPath(spark, uri[layer])
            h = t.history(n) if n else t.history()
            return [x.asDict() for x in h.select("version", "operation", "operationMetrics", "userMetadata")
                    .orderBy("version").collect()]

        def latest_version(layer):
            return history_rows(layer, 1)[0]["version"] if is_delta(layer) else -1

        def gold_stats(df):
            keys = ["report_date", "facility_code", "status"]
            row = df.agg(F.count(F.lit(1)).alias("rows"),
                         F.coalesce(F.sum("appointments"), F.lit(0)).alias("total"),
                         F.count(F.when(F.col("report_date").isNull() | F.col("facility_code").isNull()
                                        | F.col("status").isNull(), 1)).alias("null_keys"),
                         F.countDistinct(F.struct(*keys)).alias("distinct_keys"),
                         F.min("appointments").alias("min_appointments"),
                         F.array_sort(F.collect_set("status")).alias("statuses"),
                         gold_checksum(df)).collect()[0]
            d = row.asDict()
            d["gold_checksum"] = d.pop("gold_checksum")
            return d

        # S5 I1 define the reads; A1 open or create the tables; start versions ------------------
        sc.setJobGroup(group_id("I1"), "%s: %s" % (group_id("I1"), WHAT["I1"]))
        ran.add(("I1", None))
        extracts = {d: read_extract(spark, f) for d, _, f in runs}
        schemas = {}

        def open_tables():
            create_builder(spark, uri["silver"]).execute()
            return {k: latest_version(k) for k in ("bronze", "silver", "gold")}
        ok, start = act("A1", open_tables)
        if not ok:
            start = None
        else:
            print("START bronze %d silver %d gold %d" % (start["bronze"], start["silver"], start["gold"]))

        # S6 each run the plan says RUN, in date order -----------------------------------------------
        rec = {}          # run_id -> what the run did (for the checks)
        this_runs = []    # run IDs of this invocation, in order
        blocked_by = None
        runs_by_date = {d: (b, f) for d, b, f in runs}
        silver_v = [start["silver"] if start is not None else -1]   # tracked in Python: P1 runs no history query
        for d, action, rid in (plan if start is not None else []):
            if action == "SKIP":
                continue
            b, f = runs_by_date[d]
            if blocked_by is not None:
                print("NOT RUN %s: blocked by %s" % (d, blocked_by))
                continue
            this_runs.append(rid)
            attempt = int(rid.rsplit("-", 1)[1])
            m = {"run_id": rid, "run_date": d, "batch_id": b, "attempt": attempt, "status": "running",
                 "stages_completed": [], "bronze_version": None, "silver_version": None, "gold_version": None,
                 "outcomes": None, "gold_rows": None, "gold_checksum": None, "failure": None,
                 "started_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")}
            write_manifest(runs_dir, m)
            print("RUN %s (batch %s, %s)" % (rid, b, f))
            r = rec[rid] = {"date": d, "batch": b, "bronze": None, "silver": None, "staged": None, "published": None,
                            "failure": None}
            extract = extracts[d]

            def stage_done(stage):
                m["stages_completed"] = m["stages_completed"] + [stage]
                write_manifest(runs_dir, m)
                if drill == stage and rid == DRILL_RUN:
                    print("SIMULATED CRASH after %s in run %s" % (stage, rid))
                    sys.stdout.flush()
                    os._exit(1)

            def fail(reason):
                r["failure"] = reason

            # Bronze ---------------------------------------------------------------------------
            bronze_exists = is_delta("bronze")
            br = r["bronze"] = {"exists": bronze_exists}
            if bronze_exists:
                ok, a2 = act("A2", lambda: (lambda v: (v, batch_rows(at("bronze", v), b).agg(
                    F.count(F.lit(1)).alias("rows")).crossJoin(checksum(batch_rows(at("bronze", v), b)))
                    .collect()[0].asDict()))(latest_version("bronze")), rid)
                if not ok:
                    fail("action A2 failed: %s" % a2)
                else:
                    br["before_version"], br["present"] = a2
            else:
                br["before_version"], br["present"] = -1, {"rows": 0, "checksum": 0}
            if r["failure"] is None:
                ok, a3 = act("A3", lambda: extract.agg(
                    F.count(F.lit(1)).alias("rows"),
                    F.count(F.when(F.col("appointment_id").isNull(), 1)).alias("null_id"),
                    F.count(F.when(F.col("source_sequence").isNull(), 1)).alias("null_sequence"))
                    .crossJoin(checksum(extract)).collect()[0].asDict(), rid)
                if not ok:
                    fail("action A3 failed: %s" % a3)
                else:
                    br["file"] = a3
                    schemas["extract " + d] = extract.schema.simpleString()
            if r["failure"] is None:
                present, filed = br["present"], br["file"]
                if present["rows"] > 0:
                    if present["rows"] == filed["rows"] and present["checksum"] == filed["checksum"]:
                        br["action"] = "identical"
                        br["version"] = br["before_version"]
                        print("BRONZE IDENTICAL %s %d lines already in version %d; NOTHING APPENDED"
                              % (b, filed["rows"], br["version"]))
                    else:
                        br["action"] = "conflict"
                        print("BRONZE CONFLICT %s: table %d lines checksum %d, file %d lines checksum %d"
                              % (b, present["rows"], present["checksum"], filed["rows"], filed["checksum"]))
                        fail("bronze conflict %s: table %d lines checksum %d, file %d lines checksum %d"
                             % (b, present["rows"], present["checksum"], filed["rows"], filed["checksum"]))
                elif filed["rows"] == 0:
                    br["action"] = "nothing"
                    br["version"] = br["before_version"]
                    print("BRONZE NOTHING %s: 0 lines" % b)
                else:
                    def append():
                        spark.conf.set(LABEL_KEY, run_label(rid))
                        bronze_of(extract, b).write.format("delta").mode("append").save(uri["bronze"])
                    ok, err = act("A4", append, rid)
                    if not ok:
                        fail("action A4 failed: %s" % err)
                    else:
                        def commit():
                            h = history_rows("bronze", 1)[0]
                            prev = br["before_version"]
                            return (h, at("bronze", h["version"]).count(),
                                    at("bronze", prev).count() if prev >= 0 else 0)
                        ok, a5 = act("A5", commit, rid)
                        if not ok:
                            fail("action A5 failed: %s" % a5)
                        else:
                            h, after, before = a5
                            br.update(action="appended", version=h["version"], commit=h, after=after, before=before)
                            print("BRONZE APPENDED %s %d lines as version %d (rows %d + %d = %d)"
                                  % (b, filed["rows"], h["version"], before, filed["rows"], after))
            if r["failure"] is None:
                ok, chk = act("A2", lambda: batch_rows(at("bronze", br["version"]), b).count(), rid) \
                    if br["version"] >= 0 else (True, 0)
                br["batch_rows_after"] = chk if ok else None
                m["bronze_version"] = br["version"]
                stage_done("bronze")
            if r["failure"] is not None:
                pass
            else:
                # Silver: Chapter 21's S6 for one batch, read from bronze at the recorded version ---------------
                s = r["silver"] = {"merged": False}
                sc.setJobGroup(group_id("sP1", rid), "%s: %s" % (group_id("sP1", rid), WHAT["sP1"]))
                ran.add(("sP1", rid))
                try:
                    table = DeltaTable.forPath(spark, uri["silver"])
                    current = table.toDF()
                    s["start_version"] = silver_v[0]
                    delta = (batch_rows(at("bronze", br["version"]), b) if br["version"] >= 0 else extract)
                    prepared = prepare(delta)
                    latest = latest_of(prepared)
                    classified = classify(current, latest)
                    schemas["silver before " + rid] = current.schema.simpleString()
                    if br["version"] >= 0:
                        schemas["bronze " + rid] = at("bronze", br["version"]).schema.simpleString()
                        schemas["batch_rows " + rid] = delta.schema.simpleString()
                except Exception as exc:
                    print("P1 FAILED %s: %s" % (b, exc.__class__.__name__))
                    fail("silver plan failed: %s" % exc.__class__.__name__)
                if r["failure"] is None:
                    ok, row = act("sA2", lambda: delta.agg(
                        F.count(F.lit(1)).alias("rows"),
                        F.count(F.when(F.col("appointment_id").isNull(), 1)).alias("null_id"),
                        F.count(F.when(F.col("source_sequence").isNull(), 1)).alias("null_sequence")).collect()[0], rid)
                    if not ok:
                        fail("action A2 failed: %s" % row)
                    else:
                        s["a2"] = row.asDict()
                if r["failure"] is None:
                    def outcomes():
                        counts = {o: 0 for o in OUTCOME_KEYS[1:]}
                        ids = set()
                        for x in prepared.groupBy("in_extract").agg(
                                F.sum(F.col("copies") - 1).alias("extra"), F.count("*").alias("n"),
                                F.array_sort(F.collect_set("appointment_id")).alias("ids")).collect():
                            counts["duplicate"] += x["extra"] or 0
                            if x["in_extract"] in ("superseded", "conflict"):
                                counts[x["in_extract"]] += x["n"]
                            if x["in_extract"] == "conflict":
                                ids.update(x["ids"])
                        unexpected = []
                        for x in classified.groupBy("outcome").agg(
                                F.count("*").alias("n"), F.array_sort(F.collect_set("appointment_id")).alias("ids")).collect():
                            if x["outcome"] in counts and x["outcome"] not in ("duplicate", "superseded"):
                                counts[x["outcome"]] += x["n"]
                                if x["outcome"] == "conflict":
                                    ids.update(x["ids"])
                            else:
                                unexpected.append((x["outcome"], x["n"]))
                        counts["conflict_ids"] = sorted(ids)
                        return counts, unexpected
                    ok, res = act("sA3", outcomes, rid)
                    if not ok:
                        fail("action A3 failed: %s" % res)
                    else:
                        c, unexpected = res
                        s["counts"], s["unexpected"] = c, unexpected
                        s["outcomes"] = dict([("in", s["a2"]["rows"])] + [(o, c[o]) for o in OUTCOME_KEYS[1:]])
                        m["outcomes"] = s["outcomes"]
                        print("BATCH %s in=%d %s" % (b, s["a2"]["rows"],
                                                     " ".join("%s=%d" % (o, c[o]) for o in OUTCOME_KEYS[1:])))
                        for o, n in unexpected:
                            print("UNEXPECTED OUTCOME %s=%d" % (o, n))
                        reasons = gate(s["a2"], c)
                        s["gate"] = reasons
                        if reasons:
                            print("GATE CLOSED %s: %s" % (b, "; ".join(reasons)))
                            print("BATCH %s REFUSED; NOTHING COMMITTED" % b)
                            fail("silver gate closed: %s" % "; ".join(reasons))
                        else:
                            print("GATE OPEN %s" % b)
                if r["failure"] is None and c["inserted"] + c["updated"] == 0:
                    s["nothing"] = True
                    s["version"] = s["start_version"]
                    print("NOTHING TO APPLY %s" % b)
                elif r["failure"] is None:
                    prev_version = s["start_version"]
                    ok, prev_rows = act("sA6", lambda: at("silver", prev_version).count(), rid)

                    def merge():
                        spark.conf.set(LABEL_KEY, run_label(rid))
                        merge_builder(table, latest).execute()
                    ok, err = act("sA4", merge, rid) if ok else (False, prev_rows)
                    if not ok:
                        fail("action A4 failed: %s" % err)
                    else:
                        s["merged"] = True
                        ok, a5 = act("sA5", lambda: history_rows("silver", 1)[0], rid)
                        if not ok:
                            fail("action A5 failed: %s" % a5)
                    if r["failure"] is None:
                        s["a5"] = a5
                        mm = a5["operationMetrics"] or {}
                        print("MERGED %s as version %d (inserted=%s updated=%s deleted=%s)"
                              % (b, a5["version"], mm.get("numTargetRowsInserted"), mm.get("numTargetRowsUpdated"),
                                 mm.get("numTargetRowsDeleted")))
                        print("merge metrics (recorded): %s" % ", ".join("%s=%s" % kv for kv in sorted(mm.items())))
                        v = a5["version"]
                        ok, row = act("sA6", lambda: at("silver", v).agg(
                            F.count("*").alias("rows"), F.countDistinct("appointment_id").alias("distinct"))
                            .crossJoin(checksum(at("silver", v))).collect()[0], rid)
                        if not ok:
                            fail("action A6 failed: %s" % row)
                    if r["failure"] is None:
                        s["a6"] = {"rows": row["rows"], "distinct": row["distinct"], "checksum": row["checksum"]}
                        print("VERSION %d rows=%d (%d + %d) distinct=%d checksum=%d"
                              % (v, s["a6"]["rows"], prev_rows, c["inserted"], s["a6"]["distinct"],
                                 s["a6"]["checksum"]))
                        bad = post_commit(prev_version, prev_rows, c, a5, s["a6"])
                        bad = [x.replace("batch=" + b, run_label(rid)) for x in bad]
                        if a5.get("userMetadata") == run_label(rid):
                            bad = [x for x in bad if not x.startswith("M2 label=")]
                        s["post"] = bad
                        s["version"] = v
                        silver_v[0] = v
                        if bad:
                            def restore():
                                spark.conf.set(LABEL_KEY, "restore-to=%d" % prev_version)
                                mt = DeltaTable.forPath(spark, uri["silver"]).restoreToVersion(prev_version).collect()
                                return mt, history_rows("silver", 1)[0]["version"]
                            ok, res = act("sA7", restore, rid)
                            print("CHECK FAILED AFTER COMMIT %s: %s" % (b, "; ".join(bad)))
                            if ok:
                                s["restored_as"] = res[1]
                                silver_v[0] = res[1]
                                print("RESTORED to version %d as version %d" % (prev_version, res[1]))
                                print("restore metrics (recorded, not checked): %s" % [x.asDict() for x in res[0]])
                                print('NEXT: fix or remove batch %s; the bad commit is silver version %d' % (b, v))
                            fail("silver check failed after commit: %s" % "; ".join(bad))
                if r["failure"] is None:
                    m["silver_version"] = s["version"]
                    stage_done("silver")
            if r["failure"] is None:
                # Staging: the summary of silver at the recorded version, written and checked -----------------
                sv_ = m["silver_version"]
                stage_path = os.path.join(staging_dir, rid, "daily_summary")
                ok, err = act("A6", lambda: daily_summary(at("silver", sv_)).coalesce(1).write.mode("overwrite")
                              .parquet(os.path.abspath(stage_path)), rid)
                if not ok:
                    fail("action A6 failed: %s" % err)
                else:
                    def staged_check():
                        df = spark.read.schema(GOLD_SCHEMA).parquet(os.path.abspath(stage_path))
                        return gold_stats(df), at("silver", sv_).count(), df.schema.simpleString()
                    ok, res = act("A7", staged_check, rid)
                    if not ok:
                        fail("action A7 failed: %s" % res)
                    else:
                        stats, silver_rows, sch = res
                        schemas["staged " + rid] = sch
                        r["staged"] = {"stats": stats, "silver_rows": silver_rows, "silver_version": sv_}
                        print("STAGED %s %d cells total=%d checksum=%d from silver version %d"
                              % (rid, stats["rows"], stats["total"], stats["gold_checksum"], sv_))
                        reasons = gold_gate(stats, silver_rows)
                        r["staged"]["gate"] = reasons
                        if reasons:
                            print("GOLD GATE CLOSED %s: %s" % (rid, "; ".join(reasons)))
                            fail("gold gate closed: %s" % "; ".join(reasons))
                        else:
                            print("GOLD GATE OPEN %s" % rid)
                            stage_done("staging")
            if r["failure"] is None:
                # Publish: one overwrite commit, only when the staged summary differs from gold ----------------
                p = r["published"] = {"committed": False}
                staged = spark.read.schema(GOLD_SCHEMA).parquet(os.path.abspath(stage_path))
                gold_before = latest_version("gold")
                p["before"] = gold_before
                same = False
                if gold_before >= 0:
                    ok, res = act("A8", lambda: (staged.exceptAll(at("gold", gold_before)).count(),
                                                 at("gold", gold_before).exceptAll(staged).count()), rid)
                    if not ok:
                        fail("action A8 failed: %s" % res)
                    else:
                        p["compare"] = res
                        same = res == (0, 0)
                if r["failure"] is None and same:
                    p["version"] = gold_before
                    print("PUBLISHED UNCHANGED %s: gold still at version %d" % (rid, gold_before))
                elif r["failure"] is None:
                    def publish():
                        spark.conf.set(LABEL_KEY, run_label(rid))
                        staged.write.format("delta").mode("overwrite").save(uri["gold"])
                    ok, err = act("A9", publish, rid)
                    if not ok:
                        fail("action A9 failed: %s" % err)
                    else:
                        p["committed"] = True

                        def published_check():
                            h = history_rows("gold", 1)[0]
                            g = at("gold", h["version"])
                            if gold_before >= 0:
                                prev = at("gold", gold_before)
                                p["same_as_previous"] = (g.exceptAll(prev).count(), prev.exceptAll(g).count()) == (0, 0)
                            return (h, staged.exceptAll(g).count(), g.exceptAll(staged).count(),
                                    g.agg(F.count(F.lit(1)).alias("rows"), gold_checksum(g)).collect()[0].asDict(),
                                    g.schema.simpleString())
                        ok, res = act("A10", published_check, rid)
                        if not ok:
                            fail("action A10 failed: %s" % res)
                        else:
                            h, missing, extra, gst, gsch = res
                            schemas["gold " + rid] = gsch
                            p.update(commit=h, version=h["version"], missing=missing, extra=extra,
                                     rows=gst["rows"], checksum=gst["gold_checksum"])
                            print("PUBLISHED %s as gold version %d (%d cells, checksum %d)"
                                  % (rid, h["version"], gst["rows"], gst["gold_checksum"]))
                            bad = []
                            if (missing, extra) != (0, 0):
                                bad.append("published differs: missing=%d extra=%d" % (missing, extra))
                            if h.get("userMetadata") != run_label(rid):
                                bad.append("label=%s expected %s" % (h.get("userMetadata"), run_label(rid)))
                            if bad:
                                print("CHECK FAILED AFTER PUBLISH %s: %s" % (rid, "; ".join(bad)))
                                if h["version"] == 0:
                                    print("NOTHING TO RESTORE: first publication; gold path %s" % paths["gold"])
                                else:
                                    gv = h["version"] - 1

                                    def restore_gold():
                                        spark.conf.set(LABEL_KEY, "restore-to=%d" % gv)
                                        DeltaTable.forPath(spark, uri["gold"]).restoreToVersion(gv).collect()
                                        return history_rows("gold", 1)[0]["version"]
                                    ok, rv = act("A11", restore_gold, rid)
                                    if ok:
                                        print("RESTORED gold to version %d as version %d" % (gv, rv))
                                fail("check failed after publish: %s" % "; ".join(bad))
                if r["failure"] is None:
                    gv = p["version"]
                    ok, gst = act("A10", lambda: at("gold", gv).agg(F.count(F.lit(1)).alias("rows"),
                                                                   gold_checksum(at("gold", gv))).collect()[0].asDict(),
                                  rid) if not p["committed"] else (True, {"rows": p["rows"],
                                                                         "gold_checksum": p["checksum"]})
                    m["gold_version"] = gv
                    m["gold_rows"] = gst["rows"] if ok else None
                    m["gold_checksum"] = gst["gold_checksum"] if ok else None
                    stage_done("publish")
            # The end of the run: a separate, later write -------------------------------------------------
            if r["failure"] is None:
                m["status"] = "succeeded"
                write_manifest(runs_dir, m)
                print("RUN %s SUCCEEDED" % rid)
            else:
                m["status"], m["failure"] = "failed", r["failure"]
                write_manifest(runs_dir, m)
                print("RUN %s FAILED: %s" % (rid, r["failure"]))
                blocked_by = rid

        # S7 A12-A16 ----------------------------------------------------------------------------
        E = expected_layers(mode)
        hist, tt, changes = {}, {}, {}
        commits_here = False
        ok, res = act("A12", lambda: {k: history_rows(k) for k in ("bronze", "silver", "gold") if is_delta(k)})
        if ok:
            hist = res
            for layer in ("bronze", "silver", "gold"):
                hs = hist.get(layer, [])
                print("HISTORY %s %d versions:" % (layer, len(hs)))
                for h in hs:
                    mt = h["operationMetrics"] or {}
                    extra = (" inserted=%s updated=%s deleted=%s" % (mt.get("numTargetRowsInserted"),
                                                                    mt.get("numTargetRowsUpdated"),
                                                                    mt.get("numTargetRowsDeleted"))
                             if h["operation"] == "MERGE" else "")
                    print("  %d %s%s%s" % (h["version"], h["operation"],
                                           " " + h["userMetadata"] if h["userMetadata"] else "", extra))
            latest = {k: (hist[k][-1]["version"] if hist.get(k) else -1) for k in ("bronze", "silver", "gold")}
            commits_here = start is not None and any(latest[k] != start[k] for k in latest)
            if start is not None and not commits_here:
                print("NO COMMIT: bronze %d silver %d gold %d" % (latest["bronze"], latest["silver"], latest["gold"]))
        else:
            latest = {k: -1 for k in ("bronze", "silver", "gold")}

        def time_travel():
            out = {}
            for layer in ("bronze", "silver", "gold"):
                out[layer] = []
                for h in hist.get(layer, []):
                    df = at(layer, h["version"])
                    if layer == "gold":
                        row = df.agg(F.count(F.lit(1)).alias("rows"), gold_checksum(df)).collect()[0]
                        out[layer].append((h["version"], row["rows"], row["gold_checksum"]))
                    else:
                        row = df.agg(F.count(F.lit(1)).alias("rows")).crossJoin(checksum(df)).collect()[0]
                        out[layer].append((h["version"], row["rows"], row["checksum"]))
            ch = {}
            keys = ["report_date", "facility_code", "status"]
            for h in hist.get("gold", [])[1:]:
                k = h["version"]
                run_date = (h["userMetadata"] or "run=")[4:14]
                j = (at("gold", k - 1).withColumnRenamed("appointments", "old")
                     .join(at("gold", k).withColumnRenamed("appointments", "new"), keys, "full"))
                diff = j.filter(F.coalesce("old", F.lit(0)) != F.coalesce("new", F.lit(0)))
                row = diff.agg(F.count(F.lit(1)).alias("n"),
                               F.count(F.when(F.date_format("report_date", "yyyy-MM-dd") < F.lit(run_date), 1))
                               .alias("r")).collect()[0]
                ch[k] = (row["n"], row["r"])
            return out, ch
        ok, res = act("A13", time_travel)
        if ok:
            tt, changes = res
            for layer in ("bronze", "silver", "gold"):
                for v, n, c in tt[layer]:
                    print("TIME TRAVEL %s v%d %d %d" % (layer, v, n, c))
            for k, (n, rr) in sorted(changes.items()):
                print("GOLD CHANGES v%d %d cells (%d restated)" % (k, n, rr))

        final_manifests = read_manifests(runs_dir)
        by_id = {x["run_id"]: x for x in final_manifests}
        latest_by_date = {}
        for x in sorted(final_manifests, key=lambda x: (x["run_date"], x["attempt"])):
            latest_by_date[x["run_date"]] = x
        succeeded_batches = [x["batch_id"] for x in final_manifests if x["status"] == "succeeded"]

        def recompute():
            if latest["bronze"] < 0 or latest["silver"] < 0:
                return None
            bronze_now = at("bronze", latest["bronze"])
            rows = bronze_now.filter(F.col("batch_id").isin(succeeded_batches or ["\x00"])).select(*FIELDS)
            full = latest_of(prepare(rows))
            silver_now = at("silver", latest["silver"])
            return full.count(), full.exceptAll(silver_now).count(), silver_now.exceptAll(full).count()
        ok, a14 = act("A14", recompute)
        a14 = a14 if ok else None
        if a14:
            n, missing_r, extra_r = a14
            if (missing_r, extra_r) == (0, 0):
                print("FULL RECOMPUTE %d rows; equal to silver version %d both ways" % (n, latest["silver"]))
            else:
                print("FULL RECOMPUTE %d rows; differs from silver version %d: missing=%d extra=%d"
                      % (n, latest["silver"], missing_r, extra_r))

        def lineage():
            if latest["gold"] < 0 or latest["silver"] < 0:
                return None
            want, got = daily_summary(at("silver", latest["silver"])), at("gold", latest["gold"])
            return want.exceptAll(got).count(), got.exceptAll(want).count()
        ok, a15 = act("A15", lineage)
        a15 = a15 if ok else None
        if a15 is not None:
            if a15 == (0, 0):
                print("GOLD equal to daily_summary(silver version %d) both ways" % latest["silver"])
            else:
                print("GOLD differs from daily_summary(silver version %d): missing=%d extra=%d"
                      % (latest["silver"], a15[0], a15[1]))

        a16 = None
        if mode == "normal":
            def named_profile():
                named = {}
                for v in (3, 4):
                    if latest["gold"] >= v:
                        for x in at("gold", v).collect():
                            named[(v, x["report_date"].isoformat(), x["facility_code"], x["status"])] = x["appointments"]
                g = at("gold", latest["gold"])
                prof = {(x["facility_code"], x["status"]): x["n"] for x in
                        g.groupBy("facility_code", "status").agg(F.sum("appointments").alias("n")).collect()}
                small = g.agg(F.count(F.when(F.col("appointments") < 5, 1)).alias("small"),
                              F.count(F.lit(1)).alias("cells"), F.min("appointments").alias("smallest")).collect()[0]
                return named, prof, small.asDict()
            ok, a16 = act("A16", named_profile) if latest["gold"] >= 0 else (False, None)
            a16 = a16 if ok else None
            if a16:
                named, prof, small = a16
                for dt, fc, st, _v3, _v4 in NAMED:
                    show = lambda v: str(named[(v, dt, fc, st)]) if (v, dt, fc, st) in named else "absent"  # noqa: E731
                    print("NAMED %s %s %s v3 %s v4 %s" % (dt, fc, st, show(3), show(4)))
                print("FINAL BY CLINIC AND STATUS")
                for fc in sorted({k[0] for k in prof}):
                    print("  %s  %s" % (fc, " ".join("%s=%d" % (s, prof.get((fc, s), 0)) for s in STATUS_COLS)))
                print("small cells (recorded, not checked): %d of %d cells below 5; smallest %s"
                      % (small["small"], small["cells"], small["smallest"]))

        # Checks --------------------------------------------------------------------------
        prior_ids = {x["run_id"] for x in manifests}
        M_exp = expected_manifests(mode)
        if mode == "mutation" and "2026-03-09-1" not in prior_ids:
            M_exp.pop("2026-03-09-2", None)  # the first mutation invocation: one attempt of 2026-03-09 so far
        exp_latest = {}
        for k in sorted(M_exp, key=lambda k: (M_exp[k]["run_date"], M_exp[k]["attempt"])):
            exp_latest[M_exp[k]["run_date"]] = k

        bad = []
        for k, sch in sorted(schemas.items()):
            want = (EXPECTED_BRONZE if k.startswith("bronze ") else EXPECTED_GOLD if k.startswith(("staged", "gold"))
                    else EXPECTED_STATE)
            if sch != want:
                bad.append("%s %s" % (k, sch))
        for layer, want in (("bronze", EXPECTED_BRONZE), ("silver", EXPECTED_STATE), ("gold", EXPECTED_GOLD)):
            if latest[layer] >= 0:
                got = at(layer, latest[layer]).schema.simpleString()
                if got != want:
                    bad.append("%s %s" % (layer, got))
        checks.first("S1", bad, "%d schemas as specified" % (len(schemas) + 3))

        bad = []
        for rid in this_runs:
            r = rec[rid]
            br = r["bronze"]
            if "file" not in br:
                continue
            n = br["file"]["rows"]
            if n != n_lines[r["date"]]:
                bad.append("%s bronze file read=%d counted=%d" % (rid, n, n_lines[r["date"]]))
            if br.get("action") == "conflict":
                bad.append("%s bronze conflict" % rid)
                continue
            if br.get("batch_rows_after") is not None and br["batch_rows_after"] != n:
                bad.append("%s bronze batch=%d file=%d" % (rid, br["batch_rows_after"], n))
            if br.get("action") == "appended":
                h = br["commit"]
                for field, got, want in (("version", h["version"], br["before_version"] + 1),
                                         ("operation", h["operation"], "WRITE"),
                                         ("label", h["userMetadata"], run_label(rid)),
                                         ("rows added", br["after"] - br["before"], n)):
                    if got != want:
                        bad.append("%s %s=%s expected %s" % (rid, field, got, want))
        checks.first("B1", bad, "every extract in bronze exactly once (%d runs)" % len(this_runs))

        bad = []
        for rid in this_runs:
            s = rec[rid]["silver"] or {}
            a3 = rec[rid]["bronze"].get("file") or {}
            if (a3.get("null_id") or a3.get("null_sequence") or (s.get("a2") or {}).get("null_id")
                    or (s.get("a2") or {}).get("null_sequence")):
                bad.append("%s null appointment_id or source_sequence" % rid)
        checks.first("K2", bad, "no null appointment_id or source_sequence")

        bad = []
        for d, _b, _f in runs:
            x = latest_by_date.get(d)
            e = exp_latest.get(d)
            if x is None:
                bad.append("%s not run" % d)
            elif x["run_id"] != e:
                bad.append("%s latest run %s expected %s" % (d, x["run_id"], e))
            elif x["outcomes"] is None:
                bad.append("%s not classified" % d)
            else:
                for o in OUTCOME_KEYS:
                    if x["outcomes"].get(o) != M_exp[e]["outcomes"][o]:
                        bad.append("%s %s=%s expected %s" % (x["run_id"], o, x["outcomes"].get(o),
                                                             M_exp[e]["outcomes"][o]))
                        break
        checks.first("Q1", bad, "every run date's latest manifest and its eight counts as Section 22.3")

        bad = [rid for rid in this_runs if (rec[rid]["silver"] or {}).get("outcomes") and
               rec[rid]["silver"]["outcomes"]["in"] != sum(rec[rid]["silver"]["outcomes"][o] for o in OUTCOME_KEYS[1:])]
        checks.first("R1", ["%s outcomes do not add up to in" % x for x in bad],
                     "every line has exactly one of seven outcomes")

        if mode == "mutation":
            x = latest_by_date.get("2026-03-09")
            ran09 = [rid for rid in this_runs if rec[rid]["date"] == "2026-03-09"]
            reasons = []
            for rid in this_runs:
                g = (rec[rid]["silver"] or {}).get("gate")
                if rec[rid]["date"] != "2026-03-09" and g:
                    reasons.append("gate closed %s: %s" % (rid, "; ".join(g)))
            if ran09:
                g = (rec[ran09[0]]["silver"] or {}).get("gate")
                if g != [MUTATION_CONFLICT]:
                    reasons.append("%s gate %s expected closed for %s only" % (ran09[0], g, MUTATION_CONFLICT))
                who = ran09[0]
            elif x is not None and x.get("failure") == "silver gate closed: " + MUTATION_CONFLICT:
                who = x["run_id"]
            else:
                reasons.append("2026-03-09 refusal not found")
                who = None
            checks.first("G1", reasons, "planted refusal found: run %s conflict 2: A20-0577" % who)
        else:
            reasons = ["gate closed %s: %s" % (rid, "; ".join(rec[rid]["silver"]["gate"])) for rid in this_runs
                       if (rec[rid]["silver"] or {}).get("gate")]
            checks.first("G1", reasons, "open for every run")

        bad = []
        merged = [rid for rid in this_runs if (rec[rid]["silver"] or {}).get("merged")]
        for rid in merged:
            s = rec[rid]["silver"]
            a5 = s.get("a5") or {}
            for x in s.get("post") or []:
                bad.append("%s %s" % (rid, x[3:] if x.startswith("M2 ") else x))
            if a5 and a5.get("userMetadata") != run_label(rid):
                bad.append("%s label=%s expected %s" % (rid, a5.get("userMetadata"), run_label(rid)))
        checks.first("M2", bad, "%d merged runs: version, MERGE, label and the three metrics as classified" % len(merged))

        bad = []
        for rid in this_runs:
            st = rec[rid]["staged"]
            if not st:
                continue
            if st["gate"]:
                bad.append("%s %s" % (rid, st["gate"][0]))
                continue
            want = GOLD.get(st["silver_version"])
            got = (st["stats"]["rows"], st["stats"]["total"], st["stats"]["gold_checksum"])
            if want is None:
                bad.append("%s staged from silver version %s (no expected summary)" % (rid, st["silver_version"]))
                continue
            for field, g, w in zip(("cells", "total", "checksum"), got, want):
                if g != w:
                    bad.append("%s staged %s=%s expected %s" % (rid, field, g, w))
                    break
        checks.first("P1", bad, "every staged summary passed the gold gate and is Section 22.3's")

        bad = []
        for rid in this_runs:
            p = rec[rid]["published"]
            if not p or not p.get("committed"):
                continue
            h = p.get("commit") or {}
            if p.get("same_as_previous"):
                bad.append("%s committed although staged equals published" % rid)
            if (p.get("missing"), p.get("extra")) != (0, 0):
                bad.append("%s published differs: missing=%s extra=%s" % (rid, p.get("missing"), p.get("extra")))
            for field, g, w in (("version", h.get("version"), p["before"] + 1), ("operation", h.get("operation"), "WRITE"),
                                ("label", h.get("userMetadata"), run_label(rid))):
                if g != w:
                    bad.append("%s %s=%s expected %s" % (rid, field, g, w))
        checks.first("P2", bad, "every publication one commit, equal to its staged rows; none when unchanged")

        bad = []
        for layer in ("bronze", "silver", "gold"):
            want = {v: (n, c) for v, _op, _lab, n, c in E[layer]}
            got = {v: (n, c) for v, n, c in tt.get(layer, [])}
            for v in sorted(set(want) | set(got)):
                if v not in got:
                    bad.append("%s v%d missing" % (layer, v))
                elif v not in want:
                    bad.append("%s v%d unexpected" % (layer, v))
                elif got[v] != want[v]:
                    bad.append("%s v%d rows=%d checksum=%d expected %d %d" % ((layer, v) + got[v] + want[v]))
        checks.first("C1", bad, "every version of every layer: count and checksum as Section 22.3")

        bad = []
        for layer in ("bronze", "silver", "gold"):
            hs = hist.get(layer, [])
            if len(hs) != len(E[layer]):
                bad.append("%s versions=%d expected %d" % (layer, len(hs), len(E[layer])))
        for layer in ("bronze", "silver", "gold"):
            for h, (v, op, lab, _n, _c) in zip(hist.get(layer, []), E[layer]):
                for field, g, w in (("version", h["version"], v), ("operation", h["operation"], op),
                                    ("label", h["userMetadata"], lab)):
                    if g != w:
                        bad.append("%s version %d %s=%s expected %s" % (layer, v, field, g, w))
        if not this_runs and commits_here:
            bad.append("a layer gained a version in an invocation that ran nothing")
        checks.first("H1", bad, "the three histories as Section 22.3 (%s)" % ", ".join(
            "%s %d" % (k, len(hist.get(k, []))) for k in ("bronze", "silver", "gold")))

        if a14 is None:
            checks.put("I1", "FAIL", "recompute not made")
        else:
            checks.first("I1", ["recompute missing=%d extra=%d" % (a14[1], a14[2])] if a14[1:] != (0, 0) else [],
                         "full recompute from bronze = silver version %d both ways (%d rows)" % (latest["silver"], a14[0]))

        bad = []
        if a15 is None:
            bad.append("gold missing")
        elif a15 != (0, 0):
            bad.append("gold vs summary missing=%d extra=%d" % a15)
        succ = [x for x in sorted(final_manifests, key=lambda x: (x["run_date"], x["attempt"])) if x["status"] == "succeeded"]
        if succ:
            last = succ[-1]
            for field, layer in (("silver_version", "silver"), ("gold_version", "gold")):
                if last.get(field) != latest[layer]:
                    bad.append("manifest %s %s=%s latest %s" % (last["run_id"], field, last.get(field), latest[layer]))
        for layer in ("bronze", "silver", "gold"):
            for h in hist.get(layer, []):
                lab = h["userMetadata"] or ""
                if lab.startswith("run=") and lab[4:] not in by_id:
                    bad.append("label %s has no manifest" % lab)
        checks.first("L1", bad, "gold = daily_summary(silver latest); the manifests name the latest versions")

        bad = []
        names = sorted(os.listdir(runs_dir)) if os.path.isdir(runs_dir) else []
        for f in names:
            if f.endswith(".tmp"):
                bad.append("runs/%s unexpected" % f)
        for rid in sorted(set(by_id) - set(M_exp)):
            bad.append("runs/%s.json unexpected" % rid)
        for rid in sorted(set(M_exp) - set(by_id)):
            bad.append("runs/%s.json missing" % rid)
        for rid in sorted(set(M_exp) & set(by_id)):
            x, w = by_id[rid], M_exp[rid]
            if tuple(sorted(x)) != MANIFEST_KEYS:
                bad.append("manifest %s keys=%s" % (rid, sorted(x)))
                continue
            for field in ("status", "stages_completed", "bronze_version", "silver_version", "gold_version",
                          "outcomes", "gold_rows", "gold_checksum", "failure"):
                if x[field] != w[field]:
                    shown = [v if isinstance(v, str) else json.dumps(v, sort_keys=True) for v in (x[field], w[field])]
                    bad.append("manifest %s %s=%s expected %s" % (rid, field, shown[0], shown[1]))
                    break
        checks.first("N1", bad, "%d manifests as Section 22.3; no .tmp file" % len(by_id))

        bad = []
        for layer in ("bronze", "silver", "gold"):
            if latest[layer] < 0:
                continue
            log = os.path.join(paths[layer], "_delta_log")
            for v in range(latest[layer] + 1):
                if not os.path.exists(os.path.join(log, "%020d.json" % v)):
                    bad.append("%s/%020d.json missing" % (log, v))
        staged_dirs = sorted(d for d in (os.listdir(staging_dir) if os.path.isdir(staging_dir) else [])
                             if os.path.exists(os.path.join(staging_dir, d, "daily_summary", "_SUCCESS")))
        want_dirs = STAGING_DIRS[mode]
        if mode == "mutation" and "2026-03-09-1" not in prior_ids:
            want_dirs = 4
        if len(staged_dirs) != want_dirs:
            bad.append("%d staging directories, expected %d" % (len(staged_dirs), want_dirs))
        print("staging directories (recorded): %s" % ", ".join(staged_dirs))
        checks.first("F1", bad, "commit files 0..latest in each layer; %d staging directories" % len(staged_dirs))

        bad = []
        if not this_runs:
            if start is None or commits_here:
                bad.append("no NO COMMIT: latest %s start %s" % (latest, start))
        else:
            mine = {run_label(x) for x in this_runs}
            for layer in ("bronze", "silver", "gold"):
                for h in hist.get(layer, []):
                    if h["version"] > start[layer] and (h["userMetadata"] or "") not in mine \
                            and not (h["userMetadata"] or "").startswith("restore-to="):
                        bad.append("%s version %d label %s not from this invocation" % (layer, h["version"],
                                                                                         h["userMetadata"]))
        checks.first("I2", bad, "no commit; latest versions = start versions" if not this_runs else
                     "every version added carries a label of this invocation")

        if mode == "normal":
            if a16 is None:
                checks.put("J1", "FAIL", "named cells not read")
                checks.put("W1", "FAIL", "profile not read")
            else:
                named, prof, _small = a16
                bad = []
                for dt, fc, st, v3, v4 in NAMED:
                    for v, w in ((3, v3), (4, v4)):
                        g = named.get((v, dt, fc, st))
                        if g != w:
                            bad.append("%s %s %s v%d=%s expected %s" % (dt, fc, st, v, g if g is not None else "absent",
                                                                        w if w is not None else "absent"))
                checks.first("J1", bad, "6 named cells at gold versions 3 and 4")
                bad = []
                for fc in sorted(PROFILE):
                    for s_, w in zip(STATUS_COLS, PROFILE[fc]):
                        if prof.get((fc, s_), 0) != w:
                            bad.append("first difference: %s %s %d, expected %d" % (fc, s_, prof.get((fc, s_), 0), w))
                if len(prof) != 15 and not bad:
                    bad.append("cells=%d expected 15" % len(prof))
                checks.first("W1", bad, "15 cells as Section 22.3")
        else:
            checks.put("J1", "SKIPPED", "%s mode" % mode)
            checks.put("W1", "SKIPPED", "%s mode" % mode)

        if mode == "empty":
            x = by_id.get("2026-03-06-1")
            bad = []
            if x is None:
                bad.append("2026-03-06-1 not run")
            else:
                r = rec.get("2026-03-06-1")
                if r is not None:
                    if r["bronze"].get("action") != "nothing":
                        bad.append("2026-03-06-1 bronze %s expected BRONZE NOTHING" % r["bronze"].get("action"))
                    if not (r["silver"] or {}).get("nothing"):
                        bad.append("2026-03-06-1 silver applied something")
                    if (r["published"] or {}).get("committed", True):
                        bad.append("2026-03-06-1 gold committed")
                if x["outcomes"] != dict(zip(OUTCOME_KEYS, EMPTY_06)):
                    bad.append("2026-03-06-1 outcomes=%s" % x["outcomes"])
                if (x["gold_rows"], x["gold_checksum"]) != (24, GOLD[1][2]):
                    bad.append("2026-03-06-1 staged %s/%s expected 24 cells" % (x["gold_rows"], x["gold_checksum"]))
            if (latest["bronze"], latest["silver"], latest["gold"]) != (0, 1, 0):
                bad.append("latest bronze %d silver %d gold %d expected 0 1 0" % (latest["bronze"], latest["silver"],
                                                                                 latest["gold"]))
            checks.first("E1", bad, "2026-03-06-1: nothing to append or apply; staged 24 cells / 500; published unchanged")
        else:
            checks.put("E1", "SKIPPED", "%s mode" % mode)

        if mode == "mutation":
            bad = []
            att = [x for x in final_manifests if x["run_date"] == "2026-03-09"]
            for x in att:
                if (x["status"], x["failure"], x["stages_completed"]) != ("failed", "silver gate closed: " +
                                                                           MUTATION_CONFLICT, ["bronze"]):
                    bad.append("%s %s %s stages %s" % (x["run_id"], x["status"], x["failure"], x["stages_completed"]))
            if not att:
                bad.append("2026-03-09 not run")
            if (latest["bronze"], latest["silver"], latest["gold"]) != (4, 4, 3):
                bad.append("latest bronze %d silver %d gold %d expected 4 4 3" % (latest["bronze"], latest["silver"],
                                                                                 latest["gold"]))
            checks.first("M1", bad, "every attempt of 2026-03-09 refused at the silver gate (%s); bronze 4 silver 4 "
                                    "gold 3" % MUTATION_CONFLICT)
        else:
            checks.put("M1", "SKIPPED", "%s mode" % mode)

        if drill:
            bad = []
            k = DRILL_STAGES.index(drill) + 1
            x1, x2 = by_id.get("2026-03-09-1"), by_id.get("2026-03-09-2")
            if x1 is None or (x1["status"], x1["failure"], x1["stages_completed"]) != (
                    "failed", "abandoned after " + drill, list(DRILL_STAGES[:k])):
                bad.append("drill %s 2026-03-09-1 %s" % (drill, None if x1 is None else
                                                         (x1["status"], x1["failure"], x1["stages_completed"])))
            if x2 is None or x2["status"] != "succeeded":
                bad.append("drill %s 2026-03-09-2 %s" % (drill, None if x2 is None else x2["status"]))
            if (latest["bronze"], latest["silver"], latest["gold"]) != (4, 5, 4):  # Section 22.4.3: bronze 4, silver 5, gold 4
                bad.append("drill %s latest bronze %d silver %d gold %d expected 4 5 4" % (
                    drill, latest["bronze"], latest["silver"], latest["gold"]))
            want = {"bronze": BRONZE[4], "silver": SILVER[5], "gold": GOLD[5][::2]}
            for layer in ("bronze", "silver", "gold"):
                got = [(n, c) for v, n, c in tt.get(layer, []) if v == latest[layer]]
                if got != [want[layer]]:
                    bad.append("drill %s %s latest %s expected %s" % (drill, layer, got, want[layer]))
            g4 = [h["userMetadata"] for h in hist.get("gold", []) if h["version"] == 4]
            w4 = "run=2026-03-09-1" if drill == "publish" else "run=2026-03-09-2"
            if g4 != [w4]:
                bad.append("drill %s gold version 4 label %s expected %s" % (drill, g4, w4))
            checks.first("D1", bad, "drill %s: 2026-03-09-1 abandoned after %s; 2026-03-09-2 succeeded; the normal "
                                    "run's tables" % (drill, drill))
        else:
            checks.put("D1", "SKIPPED", "%s mode" % mode)

        # S8 census (status tracker; no new Spark work) -------------------------------------
        tracker = sc.statusTracker()
        keys = []
        for lab, _, _, per in LABELS:
            keys += [(lab, rid) for rid in this_runs] if per else [(lab, None)]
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
            lab, rid = key
            infos = census[key]
            if key not in ran:
                continue
            if lab == "sP1":
                outcome = "FAIL" if infos else "INCONCLUSIVE"
            elif lab.startswith("I"):
                outcome = "recorded"
            elif key in failed_actions:
                outcome = "FAILED"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            shown = (lab[1:] + " (silver)") if lab.startswith("s") else lab
            rows.append((shown + (" " + rid if rid else ""), len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "outcome"), rows))

        # X1, X3 execution observations (Chapter 5 semantics) ---------------------------------
        p1_jobs = [j for key in keys if key[0] == "sP1" for j, _ in census[key]]
        if mode == "mutation" or drill:
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", "%s mode" % mode)
        else:
            if p1_jobs:
                checks.put("X1", "FAIL", "plan_jobs=%d (jobs %s)" % (len(p1_jobs), ",".join(map(str, p1_jobs))))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
            if mode == "normal":
                seen, dupj, badj, silent = {}, [], [], []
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
                            badj.append("%d:%s" % (jid, status))
                if badj or dupj or no_group_infos:
                    checks.put("X3", "FAIL", "not succeeded=%s duplicate ids=%s no-group jobs=%s"
                               % (badj or "-", dupj or "-", [j for j, _ in no_group_infos] or "-"))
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
        if mode in ("normal", "empty") and passed(("Q1", "C1") + (("J1", "W1") if mode == "normal" else ("E1",))):
            print("BUSINESS OK")
        if passed(("S1",)):
            print("SCHEMA OK")
        if mode in ("normal", "empty"):
            if passed(("B1", "K2", "R1", "M2", "P1", "P2")):
                print("RECONCILED OK")
            if passed(("H1", "I1")):
                print("HISTORY OK")
            if passed(("L1", "N1", "F1")):
                print("LINEAGE OK")
            if passed(("I2",)):
                print("IDEMPOTENT OK")
        if failed_ids:
            print("VERIFY FAILED: %s" % ", ".join(failed_ids))
            code = 1
        elif mode == "mutation":
            print("MUTATION OK")
            code = 0
        elif drill:
            print("DRILL OK")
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
