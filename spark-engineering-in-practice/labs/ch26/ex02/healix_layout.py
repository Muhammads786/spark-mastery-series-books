"""Chapter 26 application: a month of small files, three compactions, a cache, and the evidence that the rows
never moved.

b1-hx-ch26-ex02 starter application (spec v1): the ex01 listing with one difference in W2,
not named to the learner. Module: the reference labs/ch26/layout.py, unchanged. Run from the
workspace root:
    python labs/ch26/ex02/healix_layout.py [--empty | --mutation] [--pause]
Writes only under output/ch26/<mode>/ (deleted and rewritten every run, AMB-HX-147).
Exit 0 OK (mutation: the planted empty clinic code found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
"""
import contextlib
import importlib
import io
import json
import os
import shutil
import sys
import time
import urllib.request
from collections import Counter

# S1 Constants -------------------------------------------------------------------------------
LAYOUT_MODULE = "layout"
LAYOUT_DIR = os.path.join("labs", "ch26")
OUT_BASE = os.path.join("output", "ch26")
DAILY = [os.path.join("data", "healix", "ch26", "daily", "appointments-2026-04-%02d.csv" % d) for d in range(1, 31)]
MUTATION_FILE = os.path.join("data", "healix", "ch26", "appointments-2026-04-17-mutation.csv")
EMPTY = os.path.join("data", "healix", "ch20", "delta-empty.csv")
INPUTS = {"normal": DAILY, "empty": [EMPTY],
          "mutation": [MUTATION_FILE if p.endswith("-17.csv") else p for p in DAILY]}
PLANTED_EMPTY = "A26-0731"
CLINIC_DIRS = ["facility_code=%s" % c for c in ("HX-BLK", "HX-CBD", "HX-PAR")]
FINE_DIRS = ["event_date=2026-04-%02d/facility_code=%s" % (d, c) for d in range(1, 31)
             for c in ("HX-BLK", "HX-CBD", "HX-PAR")]
# The month (Section 26.3): Σ source_sequence and rows per clinic.
EXPECTED_MONTH = {"normal": (353480046, {"HX-BLK": 452, "HX-CBD": 452, "HX-PAR": 452}), "empty": (0, {})}
# The four layouts (Section 26.3): leaf directories, part files per directory (sorted).
EXPECTED_LAYOUTS = {"normal": {"events": (CLINIC_DIRS, [30, 30, 30]), "compact": (CLINIC_DIRS, [1, 1, 1]),
                               "fine": (FINE_DIRS, [1] * 90), "capped": (CLINIC_DIRS, [4, 4, 4])},
                    "empty": {"events": ([], []), "compact": ([], []), "fine": ([], []), "capped": ([], [])}}
# The clinic-and-status report (Section 26.3): facility_code, status, appointments.
EXPECTED_CS = {"normal": [("HX-BLK", "attended", 325), ("HX-BLK", "cancelled", 41), ("HX-BLK", "did_not_attend", 59),
                          ("HX-BLK", "rescheduled", 27), ("HX-CBD", "attended", 325), ("HX-CBD", "cancelled", 41),
                          ("HX-CBD", "did_not_attend", 59), ("HX-CBD", "rescheduled", 27),
                          ("HX-PAR", "attended", 325), ("HX-PAR", "cancelled", 41),
                          ("HX-PAR", "did_not_attend", 58), ("HX-PAR", "rescheduled", 28)],
               "empty": []}
DAY_S1 = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
          "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
CS_S1 = "struct<facility_code:string,status:string,appointments:bigint>"
DATE_S1 = "struct<event_date:date,appointments:bigint>"
LAYOUTS = ("events", "compact", "fine", "capped")
READS = (("A2", "events", "B1", "F1"), ("A3", "compact", "B2", "F2"), ("A4", "fine", "B3", "F3"),
         ("A5", "capped", "B4", "F4"))
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC",
               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4",
               "spark.sql.files.maxRecordsPerFile": "0", "spark.sql.sources.partitionOverwriteMode": "STATIC"}
SHUFFLE_PARTITIONS = 4
LABELS = (("I1", "read", "define the reads"),
          ("A1", "month-checks", "A1 month checks (one aggregate collect)"),
          ("W1", "daily-appends", "W1 the daily appends"),
          ("A2", "totals-events", "A2 totals of events"),
          ("W2", "compact-write", "W2 the compaction write"),
          ("A3", "totals-compact", "A3 totals of compact"),
          ("W3", "fine-write", "W3 the fine-grain write"),
          ("A4", "totals-fine", "A4 totals of fine"),
          ("W4", "capped-write", "W4 the capped write"),
          ("A5", "totals-capped", "A5 totals of capped"),
          ("C1", "cache", "C1 base.cache()"),
          ("A6", "fill-cache", "A6 base.count()"),
          ("P2", "explain-clinic-status", "P2 clinic_status_report(base).explain(mode=formatted)"),
          ("A7", "clinic-status", "A7 clinic_status_report(base).collect()"),
          ("P3", "explain-date", "P3 date_report(base).explain(mode=formatted)"),
          ("A8", "date", "A8 date_report(base).collect()"),
          ("C2", "unpersist", "C2 base.unpersist(blocking=True)"),
          ("P4", "explain-after-unpersist", "P4 new clinic_status_report(base).explain(mode=formatted)"),
          ("A9", "clinic-status-again", "A9 new clinic_status_report(base).collect()"))
CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "P1", "F1", "F2", "F3", "F4", "B1", "B2", "B3", "B4", "U1", "U2", "B5",
               "K1", "K2", "K3", "U3")
BUSINESS = ("R1", "R2", "P1", "B1", "B2", "B3", "B4", "B5", "K3")
LAYOUT_CHECKS = ("F1", "F2", "F3", "F4", "U1", "U2")
CACHE_CHECKS = ("K1", "K2")
SQL_DEADLINE_S, SQL_POLL_S = 30.0, 0.5
STORAGE_DEADLINE_S = 30.0
USAGE = "usage: healix_layout.py [--empty | --mutation] [--pause]"


# S2 Arguments -------------------------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause = None, False
    for arg in argv:
        if arg in ("--empty", "--mutation"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--pause":
            if pause:
                return None
            pause = True
        else:
            return None
    return (mode or "normal", pause)


def count_records(path):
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

    def first(self, cid, reasons, ok_text=""):
        self.put(cid, *(("FAIL", reasons[0]) if reasons else ("PASS", ok_text)))


class RestMissing(Exception):
    """A REST object, field or value the check needs is missing or malformed (INCONCLUSIVE, never PASS)."""


def get_json(url):
    with urllib.request.urlopen(url, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def per_dir_text(counts):
    """[30, 30, 30]; many equal values as [1 x 90]."""
    if len(counts) > 4 and len(set(counts)) == 1:
        return "[%d x %d]" % (counts[0], len(counts))
    return "[%s]" % ", ".join(str(c) for c in counts)


def clinic_key(c):
    return (c is None, c or "")


def row_key(row):
    """Sort key for report rows that may hold a null clinic (3e): None sorts last, never compared with a string."""
    return tuple((v is None, "" if v is None else v) for v in row)


def per_clinic_text(per):
    return "[%s]" % ", ".join("%s %d" % ("<null>" if c is None else c, per[c]) for c in sorted(per, key=clinic_key))


def fields(schema):
    """The sorted (name, type) pairs of a StructType: order is not judged (CH26-R02)."""
    return sorted((f.name, f.dataType.simpleString()) for f in schema.fields)


def scan_node(nodes):
    """The one node named exactly 'Scan parquet' and its two metric texts (None when absent)."""
    scans = [n for n in nodes if n.get("nodeName") == "Scan parquet"]
    if len(scans) != 1:
        raise RestMissing("%d nodes named Scan parquet" % len(scans))
    metrics = {m.get("name"): m.get("value") for m in scans[0].get("metrics", [])}
    return metrics.get("number of files read"), metrics.get("number of partitions read")


def part_sizes(root):
    """Recorded only: the sizes of the part files under root (the census's naming rule)."""
    out = []
    for path, _dirs, files in os.walk(root):
        out.extend(os.path.getsize(os.path.join(path, f)) for f in files
                   if f.startswith("part-") and f.endswith(".parquet"))
    return sorted(out)


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    inputs = INPUTS[mode]
    exp_mode = "empty" if mode == "empty" else "normal"

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(os.path.join("labs", "ch23")),
                  os.path.abspath(LAYOUT_DIR)):
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from apply import FIELDS, STATE_SCHEMA, check_header, read_extract
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply %s\n" % exc.__class__.__name__)
        return 1
    try:
        from plans import execution_for, metric_int, plan_facts
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: plans %s\n" % exc.__class__.__name__)
        return 1
    try:
        lm = importlib.import_module(LAYOUT_MODULE)
        CLINICS, RECORDS_CAP, FINE_SCHEMA = lm.CLINICS, lm.RECORDS_CAP, lm.FINE_SCHEMA
        with_event_date, daily_writer, compact_writer = lm.with_event_date, lm.daily_writer, lm.compact_writer
        fine_writer, capped_writer, totals = lm.fine_writer, lm.capped_writer, lm.totals
        clinic_status_report, date_report = lm.clinic_status_report, lm.date_report
        census, cached_rdds = lm.census, lm.cached_rdds
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (LAYOUT_MODULE, exc.__class__.__name__))
        return 1
    _ = FIELDS

    # S3 headers, line counts and the output directory, without Spark ---------------------------
    checks = Checks()
    try:
        for p in inputs:
            g0 = check_header(p)
            if g0 is not None:
                print("G0 FAIL: %s" % g0)
                print("VERIFY FAILED: G0")
                return 1
        lines = {p: count_records(p) for p in inputs}
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    n_lines = sum(lines.values())
    # The date of each daily file is in its name; that day's lines are the date report's expected count (B5).
    day_lines = {os.path.basename(p)[len("appointments-"):len("appointments-") + 10]: n
                 for p, n in lines.items() if os.path.basename(p).startswith("appointments-2026-04-")}
    checks.put("G0", "PASS", "%d headers the agreed 7 columns" % len(inputs))
    print("INPUT %d files; %d lines (counted without Spark); headers OK" % (len(inputs), n_lines))
    out = os.path.join(OUT_BASE, mode)
    resolved = os.path.realpath(out)
    if not resolved.endswith(os.sep + out):
        print("OUT FAIL: resolved path %s does not end in %s; nothing deleted" % (resolved, out))
        print("VERIFY FAILED: OUT")
        return 1
    if os.path.exists(resolved):
        shutil.rmtree(resolved)
    os.makedirs(resolved)
    paths = {name: os.path.join(out, name) for name in LAYOUTS}

    # S4 session and settings -----------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch26-layout")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .config("spark.ui.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.version": spark.version, "spark.master": sc.master,
                    "spark.sql.session.timeZone": conf("spark.sql.session.timeZone"),
                    "defaultParallelism": sc.defaultParallelism,
                    "spark.sql.adaptive.enabled": conf("spark.sql.adaptive.enabled"),
                    "spark.sql.shuffle.partitions": conf("spark.sql.shuffle.partitions"),
                    "spark.sql.files.maxRecordsPerFile": conf("spark.sql.files.maxRecordsPerFile"),
                    "spark.sql.sources.partitionOverwriteMode": conf("spark.sql.sources.partitionOverwriteMode"),
                    "uiWebUrl": sc.uiWebUrl, "applicationId": sc.applicationId}
        print("mode: %s" % mode)
        for k, v in settings.items():
            print("  %-42s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if (str(settings[k]).upper() != want if k == "spark.sql.sources.partitionOverwriteMode"
                  else str(settings[k]) != want)]
        checks.first("V0", v0, "PySpark 4.1.1, local[2], UTC, AQE false, 4 shuffle partitions, maxRecordsPerFile 0, "
                               "static partition overwrite")
        if v0:
            print(checks.line("V0"))
            print("VERIFY FAILED: V0")
            return 1
        ui_url, app_id = sc.uiWebUrl, sc.applicationId
        groups = {}

        def run(label, fn):
            slug, desc = next((s, d) for lb, s, d in LABELS if lb == label)
            gid = "ch26-%s-%s" % (label, slug)
            groups[label] = gid
            sc.setJobGroup(gid, desc)
            try:
                return fn()
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)

        # S5 I1, A1 ------------------------------------------------------------------------------
        def define():
            ds = [read_extract(spark, p) for p in inputs]
            m = ds[0]
            for d in ds[1:]:
                m = m.unionByName(d)
            return ds, m
        days, month = run("I1", define)
        empty_code = F.col("facility_code").isNull() | (F.col("facility_code") == "")
        a1 = run("A1", lambda: month.agg(
            F.count("*").alias("n"), F.countDistinct("appointment_id").alias("d"),
            F.coalesce(F.sum(F.col("appointment_id").isNull().cast("int")), F.lit(0)).alias("null_id"),
            F.coalesce(F.sum(empty_code.cast("int")), F.lit(0)).alias("empty"),
            F.collect_set("facility_code").alias("clinics")).collect()[0])
        clinics = sorted(c for c in a1["clinics"] if c != "")
        print("MONTH %d rows, %d distinct ids; clinics [%s]; empty clinic codes %d" % (
            a1["n"], a1["d"], ", ".join(clinics), a1["empty"]))
        checks.first("R1", ["month rows=%d lines=%d" % (a1["n"], n_lines)] if a1["n"] != n_lines else [],
                     "rows %d = lines %d" % (a1["n"], n_lines))
        r2 = ["appointment_id distinct=%d expected %d" % (a1["d"], a1["n"])] if a1["d"] != a1["n"] else []
        if a1["null_id"]:
            r2.append("appointment_id nulls=%d expected 0" % a1["null_id"])
        checks.first("R2", r2, "ids distinct; no null id")
        s1 = ["day %d %s" % (i + 1, d.schema.simpleString()) for i, d in enumerate(days)
              if d.schema.simpleString() != DAY_S1][:1]
        unknown = sorted(set(clinics) - set(CLINICS))
        empties = []
        if a1["empty"]:
            empties = run("A1", lambda: sorted(r["appointment_id"] for r in month.where(empty_code)
                                               .select("appointment_id").limit(5).collect()))
            for e in empties:
                print("EMPTY CLINIC %s" % e)
        if mode == "mutation":
            if a1["empty"] == 1 and empties == [PLANTED_EMPTY] and not unknown:
                checks.put("P1", "PASS", "planted empty clinic code found: %s" % PLANTED_EMPTY)
            else:
                checks.put("P1", "FAIL", "P1 empty=%d unknown=%s" % (a1["empty"], unknown))
        else:
            checks.first("P1", ["P1 empty=%d unknown=%s" % (a1["empty"], unknown)] if a1["empty"] or unknown else [],
                         "every row has a known clinic: [%s]" % ", ".join(clinics))
        if mode == "mutation" or checks.status("P1") == "FAIL":
            checks.first("S1", s1, "each day's schema exactly STATE_SCHEMA")
            for cid in CHECK_ORDER:
                if cid in checks.results:
                    print(checks.line(cid))
            print("STOPPED BEFORE THE WRITES: P1")
            if checks.status("P1") == "FAIL":
                print("VERIFY FAILED: %s" % ", ".join(c for c in CHECK_ORDER if checks.status(c) == "FAIL"))
                return 1
            print("MUTATION OK")
            return 0

        # S6, S7 the layouts and their read backs ------------------------------------------------
        state_fields = fields(spark.createDataFrame([], STATE_SCHEMA).schema)
        fine_fields = fields(spark.createDataFrame([], FINE_SCHEMA).schema)
        exp_seq, exp_per = EXPECTED_MONTH[exp_mode]
        counted, frames = {}, {}

        def layout_check(cid, name):
            want_dirs, want_per = EXPECTED_LAYOUTS[exp_mode][name]
            if name in ("events", "compact", "capped"):
                want_dirs = ["facility_code=%s" % c for c in clinics]  # the clinics of A1
            try:
                got = census(paths[name])
            except ValueError as exc:
                counted[name] = None
                checks.put(cid, "FAIL", "%s %s" % (name, exc))
                print("LAYOUT %s: %s" % (name, exc))
                return
            top = got.pop("", 0)
            dirs = sorted(got)
            per = sorted(got.values())
            counted[name] = (len(dirs), sum(per))
            print("LAYOUT %s: dirs=%d files=%d per_dir=%s%s" % (name, len(dirs), sum(per), per_dir_text(per),
                                                                 "; top-level files=%d (not judged)" % top if top else ""))
            reasons = []
            if len(dirs) != len(want_dirs):
                reasons.append("%s dirs=%d expected %d" % (name, len(dirs), len(want_dirs)))
            elif dirs != sorted(want_dirs):
                reasons.append("%s directories=%s expected %s" % (name, sorted(set(dirs) - set(want_dirs))[:3],
                                                                   sorted(set(want_dirs) - set(dirs))[:3]))
            if sum(per) != sum(want_per):
                reasons.append("%s files=%d expected %d" % (name, sum(per), sum(want_per)))
            if per != sorted(want_per):
                reasons.append("%s per_dir=%s expected %s" % (name, per_dir_text(per), per_dir_text(sorted(want_per))))
            checks.first(cid, reasons, "%s %d directories, %d part files, %s per directory" % (
                name, len(dirs), sum(per), per_dir_text(per)))

        def read_back(label, cid, name):
            schema = FINE_SCHEMA if name == "fine" else STATE_SCHEMA

            def go():
                df = spark.read.schema(schema).parquet(paths[name])
                return df, totals(df).collect()
            df, rows = run(label, go)
            frames[name] = df
            per = {r["facility_code"]: r["rows"] for r in rows}
            n, seq = sum(per.values()), sum(r["seq_sum"] or 0 for r in rows)
            print("READ %s: rows=%d seq_sum=%d per_clinic=%s" % (name, n, seq, per_clinic_text(per)))
            reasons = []
            if n != a1["n"]:
                reasons.append("%s rows=%d expected %d" % (name, n, a1["n"]))
            if seq != exp_seq:
                reasons.append("%s seq_sum=%d expected %d" % (name, seq, exp_seq))
            if per != exp_per:
                reasons.append("%s per_clinic=%s expected %s" % (name, per_clinic_text(per), per_clinic_text(exp_per)))
            checks.first(cid, reasons, "%s %d rows, seq_sum %d, %s" % (name, n, seq, per_clinic_text(per)))
            if fields(df.schema) != (fine_fields if name == "fine" else state_fields):
                want = fine_fields if name == "fine" else state_fields
                s1.append("%s missing=%s extra=%s" % (name, sorted(set(want) - set(fields(df.schema))),
                                                       sorted(set(fields(df.schema)) - set(want))))
            return df

        run("W1", lambda: [daily_writer(d).parquet(paths["events"]) for d in days])
        layout_check("F1", "events")
        events = read_back("A2", "B1", "events")
        run("W2", lambda: [compact_writer(events.where(F.col("facility_code") == c)).parquet(paths["compact"])
                           for c in CLINICS])
        layout_check("F2", "compact")
        read_back("A3", "B2", "compact")
        run("W3", lambda: fine_writer(with_event_date(events)).parquet(paths["fine"]))
        layout_check("F3", "fine")
        read_back("A4", "B3", "fine")
        run("W4", lambda: capped_writer(events, RECORDS_CAP).parquet(paths["capped"]))
        layout_check("F4", "capped")
        read_back("A5", "B4", "capped")

        # S8 the cache: C1, A6, P2/A7, P3/A8, C2, P4/A9 -----------------------------------------------
        base_url = "%s/api/v1/applications/%s" % ((ui_url or "").rstrip("/"), app_id)
        storage = {}

        def read_storage(after, want_filled):
            """Poll /storage/rdd until the state K2 expects is seen or the deadline passes; keep the last read."""
            if not ui_url:
                storage[after] = (None, "no UI address", None)
                return
            deadline = time.monotonic() + STORAGE_DEADLINE_S
            while True:
                try:
                    raw = get_json(base_url + "/storage/rdd")
                    got = cached_rdds(raw)
                    storage[after] = (got, None, raw)
                    done = (len(got) == 1 and got[0][1] == got[0][2] > 0) if want_filled else not got
                except Exception as exc:
                    storage[after] = (None, "storage endpoint %s: %s" % (exc.__class__.__name__, exc), None)
                    done = False
                if done or time.monotonic() >= deadline:
                    return
                time.sleep(SQL_POLL_S)

        def explain(df):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                df.explain(mode="formatted")
            return buf.getvalue()

        base = spark.read.schema(STATE_SCHEMA).parquet(paths["compact"])
        run("C1", lambda: base.cache())
        a6 = run("A6", lambda: base.count())
        print("CACHE FILLED A6 base.count() = %d" % a6)
        read_storage("A6", True)
        cs = clinic_status_report(base)
        plans = {"P2": run("P2", lambda: explain(cs))}
        a7 = sorted(((r["facility_code"], r["status"], r["appointments"]) for r in run("A7", lambda: cs.collect())),
                    key=row_key)
        dr = date_report(base)
        plans["P3"] = run("P3", lambda: explain(dr))
        a8 = sorted((str(r["event_date"]), r["appointments"]) for r in run("A8", lambda: dr.collect()))
        for label, schema, want in (("A7 clinic_status_report", cs.schema.simpleString(), CS_S1),
                                    ("A8 date_report", dr.schema.simpleString(), DATE_S1)):
            if schema != want:
                s1.append("%s %s" % (label, schema))
        print("REPORT A7 clinic and status: %d rows, %d appointments" % (len(a7), sum(r[2] for r in a7)))
        for r in a7:
            print("    %-8s %-15s %5d" % ("<null>" if r[0] is None else r[0], r[1], r[2]))
        print("REPORT A8 date: %d rows, %d appointments" % (len(a8), sum(r[1] for r in a8)))
        for r in a8:
            print("    %s %5d" % r)
        run("C2", lambda: base.unpersist(blocking=True))
        read_storage("C2", False)
        cs4 = clinic_status_report(base)
        plans["P4"] = run("P4", lambda: explain(cs4))
        a9 = sorted(((r["facility_code"], r["status"], r["appointments"]) for r in run("A9", lambda: cs4.collect())),
                    key=row_key)
        for label in ("P2", "P3", "P4"):
            print("PLAN %s (formatted):" % label)
            print(plans[label].rstrip())
        checks.first("S1", s1, "each day exactly STATE_SCHEMA; read backs the same fields by name and type; "
                               "both reports exact")

        # B5 the cached reports ------------------------------------------------------------------
        b5 = []
        exp_cs = EXPECTED_CS[exp_mode]
        if Counter(a7) != Counter(exp_cs):
            miss = sorted((Counter(exp_cs) - Counter(a7)).elements(), key=row_key)
            b5.append("A7 rows=%d total=%d expected %d %d; first missing %s" % (
                len(a7), sum(r[2] for r in a7), len(exp_cs), sum(r[2] for r in exp_cs), miss[0] if miss else "none"))
        exp_dates = sorted(day_lines.items()) if exp_mode == "normal" else []
        if a8 != exp_dates or sum(r[1] for r in a8) != a1["n"]:
            miss = sorted(set(exp_dates) - set(a8))
            b5.append("A8 rows=%d total=%d expected %d %d; first missing %s" % (
                len(a8), sum(r[1] for r in a8), len(exp_dates), a1["n"], miss[0] if miss else "none"))
        checks.first("B5", b5, "A7 %d rows as Section 26.3; A8 %d dates, each that day's lines, total %d" % (
            len(a7), len(a8), sum(r[1] for r in a8)))

        # K1 the plans show the cache; K3 the answer is unchanged --------------------------------------
        k1 = []
        for label, want_mem in (("P2", True), ("P3", True), ("P4", False)):
            facts = plan_facts(plans[label])
            mem, scan = "InMemoryTableScan" in facts["nodes"], "Scan parquet" in facts["nodes"]
            if not facts["recognised"] or mem != want_mem or (not want_mem and not scan):
                k1.append("%s in_memory=%s scan=%s" % (label, "yes" if mem else "no", "yes" if scan else "no"))
        checks.first("K1", k1, "P2, P3 InMemoryTableScan; P4 Scan parquet and no InMemoryTableScan")
        if Counter(a9) != Counter(a7):
            checks.put("K3", "FAIL", "A9 vs A7 missing=%d extra=%d" % (sum((Counter(a7) - Counter(a9)).values()),
                                                                       sum((Counter(a9) - Counter(a7)).values())))
        else:
            checks.put("K3", "PASS", "A9 = A7 as multisets (%d rows)" % len(a9))

        # S9 job census, scan metrics, storage --------------------------------------------------------
        tracker = sc.statusTracker()
        job_ids, table = {}, []
        for label, _, _ in LABELS:
            gid = groups.get(label)
            ids = sorted(tracker.getJobIdsForGroup(gid)) if gid else []
            job_ids[label] = ids
            infos = [tracker.getJobInfo(j) for j in ids]
            status = ",".join(sorted({str(i.status) for i in infos if i is not None})) or "-"
            shown = ",".join(map(str, ids)) if len(ids) <= 12 else "%s ... %s" % (
                ",".join(map(str, ids[:3])), ",".join(map(str, ids[-3:])))
            table.append((label, len(ids) if gid else "none", shown or "-", status))
        print("EXECUTION TABLE (status tracker; the label's job group, recorded, not judged)")
        widths = [max(len(str(r[i])) for r in table + [("label", "jobs in group", "job_ids", "status")])
                  for i in range(4)]
        for r in [("label", "jobs in group", "job_ids", "status")] + table:
            print("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))

        read_labels = [lb for lb, _, _, _ in READS]
        execs, reason = {}, None
        if not ui_url:
            reason = "no UI address"
        elif not all(job_ids[lb] for lb in read_labels):
            reason = "no job recorded for %s" % ", ".join(lb for lb in read_labels if not job_ids[lb])
        else:
            url = base_url + "/sql?details=true&planDescription=false&offset=0&length=1000"
            deadline = time.monotonic() + SQL_DEADLINE_S
            while True:
                try:
                    data = get_json(url)
                    if not isinstance(data, list):
                        raise RestMissing("SQL response is not a list")
                    found = {lb: execution_for(data, set(job_ids[lb])) for lb in read_labels}
                    done = [lb for lb, e in found.items() if e is not None and e.get("status") == "COMPLETED"]
                    if len(done) == len(read_labels):
                        execs, reason = found, None
                        # Handover note: a first fetch may hold a Scan parquet node without metrics; retry.
                        if mode == "empty" or all(None not in scan_node(e.get("nodes") or [])
                                                  for e in found.values()):
                            break
                    else:
                        reason = "no single COMPLETED execution for %s within %ds" % (
                            ", ".join(lb for lb in read_labels if lb not in done), SQL_DEADLINE_S)
                except Exception as exc:
                    reason = "SQL endpoint %s: %s" % (exc.__class__.__name__, exc)
                    execs = {}
                if time.monotonic() >= deadline:
                    break
                time.sleep(SQL_POLL_S)
        if reason and not execs:
            checks.put("U1", "INCONCLUSIVE", reason)
            checks.put("U2", "INCONCLUSIVE", reason)
        else:
            u1 = ["%s failedJobIds=%s runningJobIds=%s" % (lb, execs[lb].get("failedJobIds"),
                                                          execs[lb].get("runningJobIds"))
                  for lb in read_labels if execs[lb].get("failedJobIds") or execs[lb].get("runningJobIds")]
            checks.first("U1", u1, "; ".join("%s execution %s" % (lb, execs[lb]["id"]) for lb in read_labels))
            u2, u2_inc = [], []
            for lb, name, _, _ in READS:
                try:
                    files_raw, parts_raw = scan_node(execs[lb].get("nodes") or [])
                except RestMissing as exc:
                    u2_inc.append("%s %s" % (lb, exc))
                    print("SCAN %s: %s" % (lb, exc))
                    continue
                got = {}
                for metric, raw in (("files", files_raw), ("partitions", parts_raw)):
                    try:
                        got[metric] = metric_int(raw) if raw is not None else None
                    except ValueError as exc:
                        got[metric] = None
                        u2_inc.append("%s %s %s" % (lb, metric, exc))
                print("SCAN %s: files=%s partitions=%s" % (
                    lb, got["files"] if got["files"] is not None else "missing",
                    got["partitions"] if got["partitions"] is not None else "missing"))
                if got["files"] is None or got["partitions"] is None:
                    if not any(x.startswith(lb + " ") for x in u2_inc):
                        u2_inc.append("%s Scan parquet without %s" % (lb, "number of files read" if got["files"] is None
                                                                      else "number of partitions read"))
                    continue
                if counted.get(name) is None:
                    u2_inc.append("%s no census of %s" % (lb, name))
                    continue
                want_parts, want_files = counted[name]
                if got["files"] != want_files:
                    u2.append("%s number of files read=%d expected %d" % (lb, got["files"], want_files))
                if got["partitions"] != want_parts:
                    u2.append("%s number of partitions read=%d expected %d" % (lb, got["partitions"], want_parts))
            if mode == "empty":
                checks.put("U2", "INCONCLUSIVE", "empty mode: no partition directory; zero files is not evidence of a "
                                                 "layout")
            elif u2:
                checks.put("U2", "FAIL", u2[0])
            elif u2_inc:
                checks.put("U2", "INCONCLUSIVE", u2_inc[0])
            else:
                checks.put("U2", "PASS", "files and partitions read = the census: %s" % "; ".join(
                    "%s %d/%d" % (lb, counted[n][1], counted[n][0]) for lb, n, _, _ in READS))

        # K2 the cache was filled, then emptied -------------------------------------------------------
        k2, k2_inc = [], []
        for (after, (got, why, _raw)), want_filled in zip(storage.items(), (True, False)):
            if got is None:
                print("CACHE after %s: %s" % (after, why))
                k2_inc.append("after %s %s" % (after, why))
                continue
            print("CACHE after %s: rdds=%d%s" % (after, len(got), " partitions=%s" % ",".join(
                "%d/%d" % (c, n) for _, c, n in got) if got else ""))
            ok = (len(got) == 1 and got[0][1] == got[0][2] > 0) if want_filled else not got
            if not ok:
                k2.append("after %s rdds=%d cached=%s" % (after, len(got), ",".join(
                    "%d/%d" % (c, n) for _, c, n in got) or "0/0"))
        if mode == "empty":
            checks.put("K2", "INCONCLUSIVE", "empty mode: /storage/rdd lists %s after %s: 0 rows fill no cached "
                                             "partition" % (len((list(storage.values()) or [([],)])[0][0] or []),
                                                            (list(storage) or ["A6"])[0]))
        elif k2:
            checks.put("K2", "FAIL", k2[0])
        elif k2_inc or len(storage) != 2:
            checks.put("K2", "INCONCLUSIVE", (k2_inc or ["%d storage reads" % len(storage)])[0])
        else:
            checks.put("K2", "PASS", "after %s one RDD fully cached; after %s none" % tuple(storage))
        for after, (_got, _why, raw) in storage.items():
            print("STORAGE JSON after %s: %s" % (after, json.dumps(raw, sort_keys=True)))

        # U3 recorded only --------------------------------------------------------------------------
        tasks = {}
        for lb in read_labels:
            try:
                n = 0
                for j in job_ids[lb]:
                    for sid in get_json("%s/jobs/%d" % (base_url, j)).get("stageIds") or []:
                        for a in get_json("%s/stages/%d" % (base_url, sid)):
                            if a.get("inputRecords", 0) > 0 or a.get("inputBytes", 0) > 0:
                                n += a.get("numTasks", 0)
                tasks[lb] = n
            except Exception as exc:
                tasks[lb] = "REST %s" % exc.__class__.__name__
        sizes = {name: part_sizes(paths[name]) for name in LAYOUTS}
        mem = "; ".join("%s" % e.get("memoryUsed") for e in (storage.get("A6", (None, None, None))[2] or [])) or "-"
        recorded = "scan tasks %s; part-file bytes min/max %s; cached memory %s; durations %s" % (
            " ".join("%s=%s" % (lb, tasks[lb]) for lb in read_labels),
            " ".join("%s=%s/%s" % (n, s[0] if s else "-", s[-1] if s else "-") for n, s in sizes.items()),
            mem, " ".join("%s=%sms" % (lb, execs[lb].get("duration")) for lb in read_labels if lb in execs) or "-")
        print("RECORDED " + recorded)
        for lb in read_labels:
            if lb in execs:
                print("EXECUTION JSON %s: %s" % (lb, json.dumps(execs[lb], sort_keys=True)))
        checks.put("U3", "RECORDED", "scan tasks, part-file bytes, cached memory and durations recorded, not judged")

        # S10 summary and exit ---------------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        ok = [passed(BUSINESS), passed(LAYOUT_CHECKS), passed(CACHE_CHECKS)]
        for flag, text in zip(ok, ("BUSINESS OK", "LAYOUT OK", "CACHE OK")):
            if flag:
                print(text)
        if failed:
            print("VERIFY FAILED: %s" % ", ".join(failed))
            code = 1
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        elif all(ok):
            print("VERIFY OK")
            code = 0
        else:
            print("VERIFY INCONCLUSIVE: summary incomplete")
            code = 3
        sys.stdout.flush()
        if pause:
            print("UI open at %s - press Enter to finish" % ui_url)
            sys.stdout.flush()
            try:
                input()
            except EOFError:
                pass
        return code
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
