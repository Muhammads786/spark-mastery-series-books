"""Chapter 23 application: two ways to the same weekly report, and the evidence for choosing one.

b1-hx-ch23-ex02 fixed run: the ex02 application importing the fixed module
labs/ch23/ex02/fixed/plans.py, writing under output/ch23/ex02/<mode>/ (a fresh layout, overwritten). Run from the
workspace root:
    python labs/ch23/ex02/fixed/healix_plans.py [--empty | --mutation] [--pause]
Writes only the layout, under output/ch23/ex02/<mode>/appointments_by_date/ (overwritten on every run).
Exit 0 OK (mutation: the planted duplicate found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
"""
import contextlib
import importlib
import io
import json
import os
import sys
import time
import urllib.request
from collections import Counter

# S1 Constants -------------------------------------------------------------------------------
PLANS_MODULE = "plans"
PLANS_DIR = os.path.join("labs", "ch23", "ex02", "fixed")
OUTPUT_ROOT = os.path.join("output", "ch23", "ex02")
EXTRACT = os.path.join("data", "healix", "ch23", "appointments-2026-03.csv")
EMPTY = os.path.join("data", "healix", "ch20", "delta-empty.csv")
CLINICS = os.path.join("data", "healix", "ch14", "clinics.csv")
CLINICS_DUP = os.path.join("data", "healix", "ch14", "clinics-duplicate.csv")
FILES = {"normal": (EXTRACT, CLINICS), "empty": (EMPTY, CLINICS), "mutation": (EXTRACT, CLINICS_DUP)}
CLINIC_HEADER = "facility_code,facility_name,timezone"
NAMES = {"HX-BLK": "Healix Blacktown Clinic", "HX-CBD": "Healix City Clinic", "HX-PAR": "Healix Parramatta Clinic"}
STATUSES = ("attended", "cancelled", "did_not_attend", "rescheduled")
# Section 23.3, folded by status (0: no row for that status): date, clinic, attended, cancelled, did_not_attend,
# rescheduled. Expanded below into the 67 expected rows (report_date, facility_code, facility_name, status, n).
FOLDED = (
    ("2026-03-16", "HX-BLK", 17, 2, 3, 2), ("2026-03-16", "HX-CBD", 14, 2, 3, 1), ("2026-03-16", "HX-PAR", 12, 1, 2, 1),
    ("2026-03-17", "HX-BLK", 18, 2, 3, 1), ("2026-03-17", "HX-CBD", 14, 2, 3, 1), ("2026-03-17", "HX-PAR", 11, 2, 2, 1),
    ("2026-03-18", "HX-BLK", 17, 2, 3, 2), ("2026-03-18", "HX-CBD", 15, 2, 2, 1), ("2026-03-18", "HX-PAR", 11, 1, 3, 1),
    ("2026-03-19", "HX-BLK", 18, 2, 3, 1), ("2026-03-19", "HX-CBD", 15, 2, 2, 1), ("2026-03-19", "HX-PAR", 11, 2, 2, 1),
    ("2026-03-20", "HX-BLK", 16, 2, 4, 2), ("2026-03-20", "HX-CBD", 15, 2, 2, 1), ("2026-03-20", "HX-PAR", 12, 1, 2, 1),
    ("2026-03-21", "HX-BLK", 8, 1, 2, 1), ("2026-03-21", "HX-PAR", 6, 1, 1, 0))
EXPECTED_REPORT = {"normal": [(d, c, NAMES[c], s, n) for d, c, *ns in FOLDED for s, n in zip(STATUSES, ns) if n],
                   "empty": []}
LAYOUT_DATES = {"normal": {"report_date=2026-03-%02d" % d: (20 if d % 7 == 0 else 60)
                           for d in range(2, 29) if d % 7 != 1},
                "empty": {}}
EXTRACT_S1 = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
              "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
CLINIC_S1 = "struct<facility_code:string,facility_name:string,timezone:string>"
LAYOUT_S1 = EXTRACT_S1[:-1] + ",report_date:date>"
REPORT_S1 = "struct<report_date:date,facility_code:string,facility_name:string,status:string,appointments:bigint>"
CSV_READSCHEMA = "struct<facility_code:string,scheduled_start_utc:timestamp,status:string>"
LAYOUT_READSCHEMA = "struct<facility_code:string,status:string>"
EXPECTED_METRICS = {"normal": {"A3": [(1, 3), (1, 1280)], "A4csv": (1, 3), "A4parquet": (6, 6, 320), "shuffle": 67},
                    "empty": {"A3": [(1, 0), (1, 3)], "A4csv": (1, 3)}}
LABELS = (("I1", "reads", "define the two reads"),
          ("A1", "extract-checks", "A1 extract checks (one aggregate collect)"),
          ("A2", "clinics", "A2 clinics (one collect)"),
          ("W1", "layout-write", "W1 write the layout"),
          ("P1", "define-reports", "define layout, report_csv, report_layout"),
          ("P2", "explain-csv", "P2 report_csv.explain(mode=formatted)"),
          ("P3", "explain-layout", "P3 report_layout.explain(mode=formatted)"),
          ("A3", "report-csv", "A3 weekly report from the extract"),
          ("A4", "report-layout", "A4 weekly report from the layout"))
CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "R3", "F1", "F2", "L1", "L2", "Q1", "Q2", "Q3", "Q4", "Q5", "B1", "B2",
               "U1", "U2", "U3", "U4", "U5")
SQL_DEADLINE_S, SQL_POLL_S = 30.0, 0.5
USAGE = "usage: healix_plans.py [--empty | --mutation] [--pause]"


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


def fmt_table(header, rows):
    widths = [max([len(str(h))] + [len(str(r[i])) for r in rows]) for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    out += ["  ".join(str(v).ljust(w) for v, w in zip(r, widths)) for r in rows]
    return "\n".join(out)


class MetricMissing(Exception):
    """A node or metric the check needs is not in the execution's JSON (INCONCLUSIVE, never PASS)."""


def hash_arguments(text):
    """The Arguments lines of the blocks named exactly Exchange whose Arguments begin hashpartitioning(."""
    out, name = [], None
    for line in text.splitlines():
        if line.startswith("(") and ") " in line:
            name = line.split(") ", 1)[1].split(" [codegen")[0].strip()
        elif name == "Exchange" and line.startswith("Arguments: hashpartitioning("):
            out.append(line[len("Arguments: "):])
    return out


def get_json(url):
    with urllib.request.urlopen(url, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def scan_name(scan):
    """'csv appointments-2026-03.csv' from a plan_facts scan: format and the last path element of Location."""
    loc = (scan.get("location") or "").rstrip("]").rstrip("/")
    return "%s %s" % (scan.get("format"), loc.split("/")[-1] if loc else "?")


def facts_line(facts, layout_scan_name=None):
    parts = []
    for s in facts["scans"]:
        name = scan_name(s)
        if "clinics" in name:
            parts.append(name)
            continue
        pf = s.get("partition_filters")
        if pf in (None, "[]"):
            pf_text = "none"
        elif "report_date" in pf and "2026-03-16" in pf and "2026-03-22" in pf:
            pf_text = "report_date 2026-03-16..2026-03-22"
        else:
            pf_text = pf
        rs = s.get("read_schema") or "?"
        cols = ",".join(f.split(":")[0] for f in rs[len("struct<"):-1].split(",")) if rs.startswith("struct<") else rs
        parts.append("%s PartitionFilters=%s ReadSchema=%s" % (name, pf_text, cols))
    return "scans=[%s] joins=[%s] broadcast_exchanges=%d hash_exchanges=%d adaptive=%s" % (
        "; ".join(parts), ", ".join(facts["joins"]), facts["broadcast_exchanges"], facts["hash_exchanges"],
        "yes" if facts["adaptive"] else "no")


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    extract_path, clinics_path = FILES[mode]
    layout_path = os.path.join(OUTPUT_ROOT, mode, "appointments_by_date")
    layout_uri = os.path.abspath(layout_path)

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(PLANS_DIR)):
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from apply import FIELDS, STATE_SCHEMA, check_header, read_extract
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply %s\n" % exc.__class__.__name__)
        return 1
    try:
        pm = importlib.import_module(PLANS_MODULE)
        WEEK, CLINIC_SCHEMA, LAYOUT_SCHEMA, REPORT_COLUMNS = pm.WEEK, pm.CLINIC_SCHEMA, pm.LAYOUT_SCHEMA, pm.REPORT_COLUMNS
        with_report_date, layout_of, weekly_report = pm.with_report_date, pm.layout_of, pm.weekly_report
        plan_facts, metric_int, execution_for, layout_census = (pm.plan_facts, pm.metric_int, pm.execution_for,
                                                                 pm.layout_census)
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (PLANS_MODULE, exc.__class__.__name__))
        return 1
    _ = (FIELDS, STATE_SCHEMA, REPORT_COLUMNS)

    # S3 headers and line counts, without Spark ---------------------------------------------
    checks = Checks()
    try:
        g0 = check_header(extract_path)
        with open(clinics_path, "rb") as fh:
            first = fh.readline().decode("utf-8").rstrip("\n")
        if g0 is None and first != CLINIC_HEADER:
            g0 = "%s first line %s expected %s" % (clinics_path, first, CLINIC_HEADER)
        if g0 is not None:
            print("G0 FAIL: %s" % g0)
            print("VERIFY FAILED: G0")
            return 1
        n_extract, n_clinics = count_records(extract_path), count_records(clinics_path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    checks.put("G0", "PASS", "extract header the agreed 7 columns; clinic header exact")
    print("INPUT extract %d lines; clinics %d lines (counted without Spark); headers OK" % (n_extract, n_clinics))

    # S4 session and settings ---------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch23-plans")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.version": spark.version, "spark.master": sc.master,
                    "spark.sql.session.timeZone": conf("spark.sql.session.timeZone"),
                    "defaultParallelism": sc.defaultParallelism,
                    "spark.sql.adaptive.enabled": conf("spark.sql.adaptive.enabled"),
                    "spark.sql.shuffle.partitions": conf("spark.sql.shuffle.partitions"),
                    "spark.sql.autoBroadcastJoinThreshold": conf("spark.sql.autoBroadcastJoinThreshold"),
                    "spark.sql.files.maxPartitionBytes": conf("spark.sql.files.maxPartitionBytes"),
                    "spark.sql.files.openCostInBytes": conf("spark.sql.files.openCostInBytes"),
                    "uiWebUrl": sc.uiWebUrl, "applicationId": sc.applicationId}
        print("mode: %s" % mode)
        for k, v in settings.items():
            print("  %-38s %s" % (k, v))
        v0 = []
        for k, want in (("pyspark", "4.1.1"), ("spark.master", "local[2]"), ("spark.sql.session.timeZone", "UTC"),
                        ("spark.sql.adaptive.enabled", "false"), ("spark.sql.shuffle.partitions", "4")):
            if str(settings[k]) != want:
                v0.append("%s=%s expected %s" % (k, settings[k], want))
        if str(settings["spark.sql.autoBroadcastJoinThreshold"]).strip() in ("-1", "-1b"):
            v0.append("spark.sql.autoBroadcastJoinThreshold=-1 expected not -1")
        checks.first("V0", v0, "PySpark 4.1.1, local[2], UTC, AQE false, 4 shuffle partitions, broadcast on")
        if v0:
            print(checks.line("V0"))
            print("VERIFY FAILED: V0")
            return 1
        ui_url, app_id = sc.uiWebUrl, sc.applicationId
        groups = {}

        def run(label, fn):
            slug, desc = next((s, d) for lb, s, d in LABELS if lb == label)
            gid = "ch23-%s-%s" % (label, slug)
            groups[label] = gid
            sc.setJobGroup(gid, desc)
            try:
                return fn()
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)

        # S5 I1 --------------------------------------------------------------------------------
        extract, clinics = run("I1", lambda: (read_extract(spark, extract_path),
                                              spark.read.schema(CLINIC_SCHEMA).option("header", True)
                                              .option("mode", "FAILFAST").csv(clinics_path)))

        # S6 A1, A2 ----------------------------------------------------------------------------
        a1 = run("A1", lambda: extract.agg(
            F.count("*").alias("n"), F.countDistinct("appointment_id").alias("d"),
            F.sum(F.col("scheduled_start_utc").isNull().cast("int")).alias("null_start"),
            F.sum(F.col("facility_code").isNull().cast("int")).alias("null_code"),
            F.collect_set("facility_code").alias("codes")).collect()[0])
        a2 = run("A2", lambda: clinics.collect())
        n_rows, n_ids = a1["n"], a1["d"]
        null_start, null_code = a1["null_start"] or 0, a1["null_code"] or 0
        codes = Counter(r["facility_code"] for r in a2)
        print("EXTRACT %d rows, %d distinct ids; CLINICS %d rows, %d distinct codes" % (n_rows, n_ids, len(a2),
                                                                                       len(codes)))
        s1 = []
        if extract.schema.simpleString() != EXTRACT_S1:
            s1.append("extract %s" % extract.schema.simpleString())
        if clinics.schema.simpleString() != CLINIC_S1:
            s1.append("clinics %s" % clinics.schema.simpleString())
        checks.first("R1", ["extract rows=%d lines=%d" % (n_rows, n_extract)] if n_rows != n_extract else [],
                     "rows %d = lines %d" % (n_rows, n_extract))
        r2 = (["appointment_id distinct=%d expected %d" % (n_ids, n_rows)] if n_ids != n_rows else []) + \
             (["scheduled_start_utc nulls=%d expected 0" % null_start] if null_start else []) + \
             (["facility_code nulls=%d expected 0" % null_code] if null_code else [])
        checks.first("R2", r2, "ids distinct; no null start or clinic")
        unknown = sorted(c for c in (a1["codes"] or []) if c not in codes)
        checks.first("R3", ["unknown clinic %s" % c for c in unknown], "every code in the clinic list")
        dups = sorted((c, n) for c, n in codes.items() if n > 1)
        if mode == "mutation":
            if dups:
                checks.put("F1", "PASS", "planted duplicate found: %s %d rows" % dups[0])
            else:
                checks.put("F1", "FAIL", "planted duplicate not found")
        else:
            checks.first("F1", ["F1 facility_code not unique: %s %d rows" % d for d in dups],
                         "%d rows, %d distinct codes" % (len(a2), len(codes)))
        f2 = ["clinic %s empty facility_name or timezone" % r["facility_code"] for r in a2
              if not r["facility_name"] or not r["timezone"]]
        checks.first("F2", f2, "no empty facility_name or timezone")
        stop = [c for c in ("R1", "R2", "R3", "F1", "F2") if checks.status(c) == "FAIL"]
        if mode == "mutation" or stop:
            checks.first("S1", s1)
            for cid in CHECK_ORDER:
                if cid in checks.results:
                    print(checks.line(cid))
            print("STOPPED BEFORE THE LAYOUT: %s" % (", ".join(stop) if stop else "F1"))
            if stop:
                print("VERIFY FAILED: %s" % ", ".join(c for c in CHECK_ORDER if checks.status(c) == "FAIL"))
                return 1
            print("MUTATION OK")
            return 0

        # S7 W1 and the layout census -------------------------------------------------------
        run("W1", lambda: layout_of(extract, clinics).repartition("report_date").write.mode("overwrite")
            .partitionBy("report_date").parquet(layout_uri))
        census = layout_census(layout_path)
        dirs = {k: v for k, v in census.items() if k != "_other"}
        other = census.get("_other", [])
        multi = ["%s (%d)" % (k, len(v)) for k, v in sorted(dirs.items()) if len(v) != 1]
        print("LAYOUT %d date directories, %d part files; %s" % (
            len(dirs), sum(len(v) for v in dirs.values()), ", ".join(multi) if multi else "one file each"))
        if other:
            print("LAYOUT other entries: %s" % ", ".join(other))
        want = LAYOUT_DATES[mode]
        unexpected = sorted(set(dirs) - set(want)) + list(other)
        missing = sorted(set(want) - set(dirs))
        if len(dirs) != len(want) or unexpected:
            checks.put("L1", "FAIL", "layout dates=%d expected %d%s" % (
                len(dirs), len(want), "; first unexpected %s" % unexpected[0] if unexpected else
                "; first missing %s" % missing[0] if missing else ""))
        elif missing:
            checks.put("L1", "FAIL", "layout missing %s" % missing[0])
        else:
            checks.put("L1", "PASS", "%d date directories as Section 23.3" % len(dirs))
        checks.first("L2", ["%s has %d part files" % (k, len(v)) for k, v in sorted(dirs.items()) if len(v) != 1],
                     "one part file per date directory")

        # S8 P1-P3 -------------------------------------------------------------------------
        def p1():
            lay = spark.read.schema(LAYOUT_SCHEMA).parquet(layout_uri)
            return (lay, weekly_report(with_report_date(extract, clinics), *WEEK),
                    weekly_report(lay.join(clinics, "facility_code"), *WEEK))

        layout, report_csv, report_layout = run("P1", p1)
        for what, df, want_s in (("layout", layout, LAYOUT_S1), ("report_csv", report_csv, REPORT_S1),
                                 ("report_layout", report_layout, REPORT_S1)):
            if df.schema.simpleString() != want_s:
                s1.append("%s %s" % (what, df.schema.simpleString()))
        checks.first("S1", s1, "extract, clinics, layout and both reports as S1")

        def explain(df):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                df.explain(mode="formatted")
            return buf.getvalue()

        texts = {"csv": run("P2", lambda: explain(report_csv)), "layout": run("P3", lambda: explain(report_layout))}
        facts = {}
        for which in ("csv", "layout"):
            print("== captured plan: report_%s (%s) ==" % (which, "P2" if which == "csv" else "P3"))
            sys.stdout.write(texts[which])
            facts[which] = plan_facts(texts[which])
            print("PLAN %s: %s" % (which, facts_line(facts[which])))

        q1 = []
        for which in ("csv", "layout"):
            if not facts[which]["recognised"]:
                q1.append("plan text not recognised %s" % which)
            elif facts[which]["adaptive"]:
                q1.append("AdaptiveSparkPlan present")
        checks.first("Q1", q1, "both formatted plans recognised; no AdaptiveSparkPlan")

        csv_scans = [s for s in facts["csv"]["scans"] if s["format"] == "csv"]
        ext = [s for s in csv_scans if os.path.basename(extract_path) in (s.get("location") or "")]
        q2 = []
        if len(csv_scans) != 2:
            q2.append("csv Scan csv blocks %d" % len(csv_scans))
        elif len(ext) != 1:
            q2.append("csv Location %s" % "; ".join(str(s.get("location")) for s in csv_scans))
        else:
            e = ext[0]
            if e.get("read_schema") != CSV_READSCHEMA:
                q2.append("csv ReadSchema %s" % e.get("read_schema"))
            elif e.get("partition_filters") not in (None, "[]"):
                q2.append("csv PartitionFilters %s" % e.get("partition_filters"))
            elif any(d in (e.get("pushed_filters") or "") for d in WEEK):
                q2.append("csv PushedFilters %s" % e.get("pushed_filters"))
        checks.first("Q2", q2, "the extract's scan: ReadSchema as Q2; no partition filter; the week not pushed")

        if mode == "empty":
            checks.put("Q3", "INCONCLUSIVE", "empty mode: no date directory; the layout is not read as partitioned")
        else:
            pq = [s for s in facts["layout"]["scans"] if s["format"] == "parquet"]
            q3 = []
            if len(pq) != 1:
                q3.append("layout Scan parquet blocks %d" % len(pq))
            else:
                p = pq[0]
                pf = p.get("partition_filters")
                if "appointments_by_date" not in (p.get("location") or ""):
                    q3.append("layout Location %s" % p.get("location"))
                elif pf is None or not all(t in pf for t in ("report_date",) + tuple(WEEK)):
                    q3.append("layout PartitionFilters %s" % pf)
                elif p.get("read_schema") != LAYOUT_READSCHEMA:
                    q3.append("layout ReadSchema %s" % p.get("read_schema"))
            checks.first("Q3", q3, "the layout's scan: PartitionFilters on report_date with both bounds; "
                                   "ReadSchema as Q3")

        q4, q5 = [], []
        for which in ("csv", "layout"):
            f = facts[which]
            if f["joins"] != ["BroadcastHashJoin"] or f["broadcast_exchanges"] != 1:
                q4.append("%s joins=%s broadcast_exchanges=%d" % (which, f["joins"], f["broadcast_exchanges"]))
            args = hash_arguments(texts[which])
            if f["hash_exchanges"] != 1:
                q5.append("%s hash exchanges=%d expected 1" % (which, f["hash_exchanges"]))
            elif len(args) != 1 or ", 4)" not in args[0]:
                q5.append("%s hash exchange arguments %s" % (which, args))
        checks.first("Q4", q4, "each plan one BroadcastHashJoin, one BroadcastExchange, no SortMergeJoin")
        checks.first("Q5", q5, "each plan one hash Exchange, hashpartitioning(..., 4)")

        # S9 A3, A4 --------------------------------------------------------------------------
        key = lambda r: (str(r[0]), r[1], r[2], r[3])  # noqa: E731
        rows = {}
        for label, df in (("A3", report_csv), ("A4", report_layout)):
            got = run(label, lambda df=df: df.collect())
            rows[label] = sorted(((r["report_date"].isoformat(), r["facility_code"], r["facility_name"],
                                   r["status"], r["appointments"]) for r in got), key=key)
            print("REPORT %s (%s): %d rows, %d appointments" % (
                label, "extract" if label == "A3" else "layout", len(rows[label]),
                sum(r[4] for r in rows[label])))
            if rows[label]:
                print(fmt_table(REPORT_COLUMNS, rows[label]))
        exp = Counter(EXPECTED_REPORT[mode])
        a3, a4 = Counter(rows["A3"]), Counter(rows["A4"])
        if a3 != exp:
            miss, extra = sorted((exp - a3).elements(), key=key), sorted((a3 - exp).elements(), key=key)
            checks.put("B1", "FAIL", "A3 rows=%d total=%d expected %d %d; first missing %s; first extra %s" % (
                len(rows["A3"]), sum(r[4] for r in rows["A3"]), len(EXPECTED_REPORT[mode]),
                sum(r[4] for r in EXPECTED_REPORT[mode]), miss[0] if miss else "none", extra[0] if extra else "none"))
        else:
            checks.put("B1", "PASS", "A3 %d rows, total %d, as Section 23.3" % (len(rows["A3"]),
                                                                             sum(r[4] for r in rows["A3"])))
        if a3 != a4:
            checks.put("B2", "FAIL", "A4 vs A3 missing=%d extra=%d" % (sum((a3 - a4).values()),
                                                                      sum((a4 - a3).values())))
        else:
            checks.put("B2", "PASS", "A4 = A3 as multisets (%d rows)" % len(rows["A4"]))

        # S10 job census and the SQL metrics -------------------------------------------------
        tracker = sc.statusTracker()
        job_ids, table = {}, []
        for label, _, _ in LABELS:
            gid = groups.get(label)
            ids = sorted(tracker.getJobIdsForGroup(gid)) if gid else []
            job_ids[label] = ids
            infos = [tracker.getJobInfo(j) for j in ids]
            status = ",".join(sorted({str(i.status) for i in infos if i is not None})) or "-"
            table.append((label, len(ids) if gid else "none", ",".join(map(str, ids)) or "-", status))
        print("EXECUTION TABLE (status tracker; recorded, not judged)")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status"), table))

        execs, reason = {}, None
        if not ui_url:
            reason = "no UI address"
        elif not job_ids["A3"] or not job_ids["A4"]:
            reason = "no job recorded for %s" % ("A3" if not job_ids["A3"] else "A4")
        else:
            url = "%s/api/v1/applications/%s/sql?details=true&planDescription=false&offset=0&length=100" % (
                ui_url.rstrip("/"), app_id)
            deadline = time.monotonic() + SQL_DEADLINE_S
            while True:
                try:
                    data = get_json(url)
                    if not isinstance(data, list):
                        raise ValueError("response is not a list")
                    found = {lb: execution_for(data, set(job_ids[lb])) for lb in ("A3", "A4")}
                    if all(e is not None and e.get("status") == "COMPLETED" for e in found.values()):
                        execs, reason = found, None
                        break
                    reason = "no single COMPLETED execution for %s within %ds" % (
                        ", ".join(lb for lb, e in found.items() if e is None or e.get("status") != "COMPLETED"),
                        SQL_DEADLINE_S)
                except Exception as exc:
                    reason = "SQL endpoint %s: %s" % (exc.__class__.__name__, exc)
                if time.monotonic() >= deadline:
                    break
                time.sleep(SQL_POLL_S)
        if reason:
            checks.put("U1", "INCONCLUSIVE", reason)
        else:
            checks.put("U1", "PASS", "A3 execution %s, A4 execution %s, both COMPLETED" % (execs["A3"]["id"],
                                                                                        execs["A4"]["id"]))
        u_ok = not reason

        def nodes(ex, prefix):
            return [n for n in ex.get("nodes", []) if n.get("nodeName", "").startswith(prefix)]

        def mval(node, name):
            v = next((m.get("value") for m in node.get("metrics", []) if m.get("name") == name), None)
            if v is None:
                raise MetricMissing("%s: no metric %r" % (node.get("nodeName", "").strip(), name))
            return v

        def mint(node, name):
            v = mval(node, name)
            try:
                return metric_int(v)
            except ValueError:
                raise ValueError("metric value not an integer: %r" % (v,))

        def safe(node, name):
            """For printing only: the integer when metric_int accepts it, else the raw text, else '-'."""
            try:
                return str(mint(node, name))
            except (MetricMissing, ValueError):
                v = next((m.get("value") for m in node.get("metrics", []) if m.get("name") == name), None)
                return "-" if v is None else repr(v)

        def exchanges(ex):
            return [n for n in ex.get("nodes", []) if n.get("nodeName", "").strip() == "Exchange"]

        if u_ok:
            for lb in ("A3", "A4"):
                ex = execs[lb]
                parts = ["Scan parquet files=%s partitions=%s rows=%s" % (
                    safe(n, "number of files read"), safe(n, "number of partitions read"),
                    safe(n, "number of output rows")) for n in nodes(ex, "Scan parquet")]
                csvs = sorted(nodes(ex, "Scan csv"), key=lambda n: safe(n, "number of output rows") == "3")
                parts += ["Scan csv files=%s rows=%s" % (safe(n, "number of files read"), safe(n, "number of output rows"))
                          for n in csvs]
                parts += ["Exchange shuffle_records=%s" % safe(n, "shuffle records written") for n in exchanges(ex)]
                print("METRICS %s: execution %s %s; %s" % (lb, ex["id"], ex["status"], "; ".join(parts)))

        def judged(cid, fn):
            """Run one metric check; a missing metric or a value metric_int rejects is INCONCLUSIVE."""
            if not u_ok:
                checks.put(cid, "INCONCLUSIVE", "U1 not established: %s" % reason)
                return
            try:
                fails, ok_text = fn()
                checks.first(cid, fails, ok_text)
            except (MetricMissing, ValueError) as exc:
                checks.put(cid, "INCONCLUSIVE", str(exc))

        em = EXPECTED_METRICS[mode]

        def u2():
            a3p = sorted((mint(n, "number of files read"), mint(n, "number of output rows"))
                         for n in nodes(execs["A3"], "Scan csv"))
            a4c = [(mint(n, "number of files read"), mint(n, "number of output rows"))
                   for n in nodes(execs["A4"], "Scan csv")]
            fails = []
            if a3p != sorted(em["A3"]):
                fails.append("A3 scans %s expected %s" % (a3p, sorted(em["A3"])))
            if a4c != [em["A4csv"]]:
                fails.append("A4 scans %s expected %s" % (a4c, [em["A4csv"]]))
            return fails, "A3 csv scans %s; A4 csv scan %s" % (a3p, a4c)

        def u3():
            pq = nodes(execs["A4"], "Scan parquet")
            if len(pq) != 1:
                return ["A4 Scan parquet nodes=%d expected 1" % len(pq)], ""
            fails = []
            for name, want in zip(("number of files read", "number of partitions read", "number of output rows"),
                                  em["A4parquet"]):
                got = mint(pq[0], name)
                if got != want:  # the first reason that applies (Section 23.4.4)
                    return ["A4 parquet %s=%d expected %d" % (name, got, want)], ""
            return fails, "A4 parquet files read 6, partitions read 6, output rows 320"

        def u4():
            fails, got = [], {}
            for lb in ("A3", "A4"):
                xs = exchanges(execs[lb])
                if len(xs) != 1:
                    raise MetricMissing("%s Exchange nodes=%d expected 1" % (lb, len(xs)))
                got[lb] = mint(xs[0], "shuffle records written")
                if got[lb] != em["shuffle"]:
                    fails.append("%s shuffle records=%d expected %d" % (lb, got[lb], em["shuffle"]))
            return fails, "shuffle records written A3 %d, A4 %d" % (got["A3"], got["A4"])

        judged("U2", u2)
        if mode == "empty":
            for cid in ("U3", "U4"):
                checks.put(cid, "INCONCLUSIVE", "empty mode: nothing to read; zero is not evidence of pruning")
        else:
            judged("U3", u3)
            judged("U4", u4)

        # U5: recorded only, never judged (P-2a; RA-7).
        recorded = {}
        if u_ok:
            for lb in ("A3", "A4"):
                ex = execs[lb]
                scan = [n for n in nodes(ex, "Scan parquet")] or \
                       sorted(nodes(ex, "Scan csv"), key=lambda n: safe(n, "number of output rows") == "3")
                size = next((m.get("value") for m in (scan[0].get("metrics", []) if scan else [])
                             if m.get("name") == "size of files read"), "-")
                tasks = "-"
                try:
                    base = "%s/api/v1/applications/%s" % (ui_url.rstrip("/"), app_id)
                    jobs = [get_json("%s/jobs/%d" % (base, j)) for j in sorted(ex.get("successJobIds", []))]
                    # Skip the broadcast job (one stage, the clinics); in the other job take the stage before
                    # the hash exchange (Section 23.5.8). The job group may hold both jobs (observed in 4.1.1).
                    own = [j for j in jobs if len(j.get("stageIds", [])) > 1]
                    if own:
                        stage_id = min(own[0]["stageIds"])  # the stage before the hash exchange
                        st = get_json("%s/stages/%d" % (base, stage_id))
                        st = st[0] if isinstance(st, list) else st
                        tasks = "%s (stage %d, %r)" % (st.get("numTasks"), stage_id, st.get("name"))
                except Exception as exc:
                    tasks = "unavailable (%s)" % exc.__class__.__name__
                recorded[lb] = "scan stage tasks=%s; size of files read %s; duration %s ms" % (
                    tasks, size, ex.get("duration"))
            checks.put("U5", "RECORDED", "durations, sizes and task counts recorded, not judged")
        else:
            checks.put("U5", "RECORDED", "nothing to record: %s" % reason)

        if u_ok:
            def g(fn, default="-"):
                try:
                    return fn()
                except (MetricMissing, ValueError, IndexError):
                    return default
            a3csv = sorted(nodes(execs["A3"], "Scan csv"), key=lambda n: safe(n, "number of output rows") == "3")
            pqn = nodes(execs["A4"], "Scan parquet")
            print("COMPARE same answer: %s (%d rows, %d appointments) | csv: files=%s rows_scanned=%s "
                  "hash_exchanges=%d shuffle_records=%s | layout: files=%s partitions=%s rows_scanned=%s "
                  "hash_exchanges=%d shuffle_records=%s | durations recorded, not compared" % (
                      "yes" if checks.status("B2") == "PASS" else "no", len(rows["A3"]),
                      sum(r[4] for r in rows["A3"]),
                      g(lambda: safe(a3csv[0], "number of files read")),
                      g(lambda: safe(a3csv[0], "number of output rows")), facts["csv"]["hash_exchanges"],
                      g(lambda: safe(exchanges(execs["A3"])[0], "shuffle records written")),
                      g(lambda: safe(pqn[0], "number of files read")),
                      g(lambda: safe(pqn[0], "number of partitions read")),
                      g(lambda: safe(pqn[0], "number of output rows")), facts["layout"]["hash_exchanges"],
                      g(lambda: safe(exchanges(execs["A4"])[0], "shuffle records written"))))
            print("RECORDED A3: %s | A4: %s" % (recorded["A3"], recorded["A4"]))
            print("EXECUTION JSON A3: %s" % json.dumps(execs["A3"], sort_keys=True))
            print("EXECUTION JSON A4: %s" % json.dumps(execs["A4"], sort_keys=True))

        # S11 summary and exit ------------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        ok = [passed(("R1", "R2", "R3", "F1", "F2", "B1", "B2")), passed(("L1", "L2", "Q1", "Q2", "Q3", "Q4", "Q5")),
              passed(("U1", "U2", "U3", "U4"))]
        for flag, text in zip(ok, ("BUSINESS OK", "PLAN OK", "METRICS OK")):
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
