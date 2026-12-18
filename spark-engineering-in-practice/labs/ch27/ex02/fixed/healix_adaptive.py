"""Chapter 27 application: one report under four sets of settings, the plan Spark changed while it ran, and the
evidence that the answer did not change.

b1-hx-ch27-ex02 fixed application (spec v1): FINAL, Q2 and Q3 read the execution from the SQL
endpoint again (the reference). Module: the reference labs/ch27/adaptive.py, unchanged. Run from the
workspace root:
    python labs/ch27/ex02/fixed/healix_adaptive.py [--empty | --mutation] [--pause]
Writes only under output/ch27/<mode>/ (deleted and rewritten every run, AMB-HX-152): the two report layouts and
rest-evidence.json (the raw /jobs, /stages and task-list JSON the checks read).
Exit 0 OK (mutation: the planted orphan found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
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
ADAPTIVE_MODULE = "adaptive"
ADAPTIVE_DIR = os.path.join("labs", "ch27")
OUT_BASE = os.path.join("output", "ch27")
EXTRACT = os.path.join("data", "healix", "ch25", "appointments-2026-04.csv")
ORPHAN_FILE = os.path.join("data", "healix", "ch25", "appointments-2026-04-orphan.csv")
EMPTY = os.path.join("data", "healix", "ch20", "delta-empty.csv")
REGISTER = os.path.join("data", "healix", "ch25", "patients.csv")
FILES = {"normal": EXTRACT, "empty": EMPTY, "mutation": ORPHAN_FILE}
REGISTER_HEADER = "patient_id,sms_consent,home_facility_code"
PLANTED_ORPHAN = ("A25-0005", "P25-0401")
# The report (Section 27.3, Chapter 25's): facility_code, sms_consent, appointments
EXPECTED_REPORT = {"normal": [("HX-BLK", "no", 66), ("HX-BLK", "unknown", 400), ("HX-BLK", "yes", 200),
                              ("HX-CBD", "no", 67), ("HX-CBD", "unknown", 400), ("HX-CBD", "yes", 200),
                              ("HX-PAR", "no", 67), ("HX-PAR", "unknown", 400), ("HX-PAR", "yes", 200)],
                   "empty": []}
EXTRACT_S1 = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
              "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
PATIENT_S1 = "struct<patient_id:string,sms_consent:string,home_facility_code:string>"
REPORT_S1 = "struct<facility_code:string,sms_consent:string,appointments:bigint>"
# The four forms: (form, FORMS key, plan label, action label), in run order.
FORM_ORDER = (("F0", "static", "P1", "A4"), ("F1", "aqe", "P2", "A5"), ("F2", "runtime-broadcast", "P3", "A6"),
              ("F3", "skew-split", "P4", "A7"))
# V0's table (Section 27.3), held here and not taken from FORMS, so that a wrong entry in FORMS is caught.
SETTING_NAMES = ("spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions",
                 "spark.sql.autoBroadcastJoinThreshold", "spark.sql.adaptive.autoBroadcastJoinThreshold",
                 "spark.sql.adaptive.coalescePartitions.enabled", "spark.sql.adaptive.skewJoin.enabled",
                 "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
                 "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
                 "spark.sql.adaptive.advisoryPartitionSizeInBytes", "spark.sql.files.maxPartitionBytes")
TABLE = {"A4": ("false", "200", "-1", "-1", "true", "true", "5.0", "256MB", "64MB", "128MB"),  # F0 static
         "A5": ("true", "200", "-1", "-1", "true", "true", "5.0", "256MB", "64MB", "128MB"),  # F1 aqe
         "A6": ("true", "200", "-1", "10485760", "true", "true", "5.0", "256MB", "64MB", "128MB"),  # F2
         "A7": ("true", "4", "-1", "-1", "false", "true", "2.0", "1024", "1024", "32768")}  # F3 skew-split
EXPECTED_SESSION = {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200",
                    "spark.sql.autoBroadcastJoinThreshold": "-1", "spark.shuffle.compress": "false"}
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC"}
# U2: the two join exchanges' records, in every form (normal).
JOIN_EXCHANGES = [2000, 401]
# U3 (normal): label -> (tasks rule, tasks bound, records rule, records bound, largest bound or None)
JOIN_CHECKS = {"A4": ("==", 200, "==", 2401, 1201), "A5": ("<", 200, "==", 2401, 1201),
               "A6": (None, None, "==", 2000, None), "A7": (">", 4, ">=", 2402, None)}
SCAN_TASKS_A7 = 6
LABELS = (("I1", "read", "define the two reads"),
          ("A1", "extract-checks", "A1 extract checks (one aggregate collect)"),
          ("A2", "register-checks", "A2 register checks (one aggregate collect)"),
          ("A3", "orphans", "A3 orphans(appointments, patients).collect()"),
          ("P1", "explain-static", "P1 report under F0 static: explain(mode=formatted)"),
          ("A4", "static", "A4 report under F0 static: collect"),
          ("P2", "explain-aqe", "P2 report under F1 aqe: explain(mode=formatted)"),
          ("A5", "aqe", "A5 report under F1 aqe: collect"),
          ("P3", "explain-runtime-broadcast", "P3 report under F2 runtime-broadcast: explain(mode=formatted)"),
          ("A6", "runtime-broadcast", "A6 report under F2 runtime-broadcast: collect"),
          ("P4", "explain-skew-split", "P4 report under F3 skew-split: explain(mode=formatted)"),
          ("A7", "skew-split", "A7 report under F3 skew-split: collect"),
          ("W1", "write-static", "W1 write the report under F0 to report_static"),
          ("W2", "write-aqe", "W2 write the report under F1 to report_aqe"),
          ("A8", "read-static", "A8 read back report_static"),
          ("A9", "read-aqe", "A9 read back report_aqe"))
# Section 27.6 hooks, empty in the verified run: 3e explains an action's DataFrame again after its collect;
# 3g collects it a second time under a new label (recorded, never judged).
EXPLAIN_AFTER = ()
SECOND_COLLECT = {}
CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "K1", "Q1", "B1", "J1", "F1", "B2", "U1", "Q2", "Q3", "U2", "U3", "U4",
               "U5")
BUSINESS = ("R1", "R2", "K1", "B1", "J1", "B2")
PLAN = ("Q1", "Q2", "Q3")
AQE = ("U1", "U2", "U3", "U4", "F1")
JOIN_NAMES = ("SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin")
SQL_DEADLINE_S, SQL_POLL_S = 30.0, 0.5
USAGE = "usage: healix_adaptive.py [--empty | --mutation] [--pause]"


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


def get_json(url, evidence=None):
    with urllib.request.urlopen(url, timeout=10) as resp:
        raw = resp.read().decode("utf-8")
    if evidence is not None:
        evidence.append({"url": url, "json": json.loads(raw)})
    return json.loads(raw)


def report_rows(rows):
    return sorted((r["facility_code"], r["sms_consent"], r["appointments"]) for r in rows)


def exchange_records(nodes):
    """The 'shuffle records written' metric text of each node named exactly Exchange, in node order."""
    out = []
    for n in sorted(nodes, key=lambda n: n.get("nodeId", 0)):
        if n.get("nodeName") == "Exchange":
            m = [x.get("value") for x in n.get("metrics", []) if x.get("name") == "shuffle records written"]
            out.append(m[0] if len(m) == 1 else None)
    return out


def shown_nodes(names):
    """The join and AQE node names, in plan order (the FINAL line)."""
    return [n for n in names if n == "AQEShuffleRead" or n == "AdaptiveSparkPlan"
            or any(n.startswith(j) for j in JOIN_NAMES)]


def compare(rule, got, bound):
    return {"==": got == bound, "<": got < bound, ">": got > bound, ">=": got >= bound}[rule]


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    extract_path = FILES[mode]

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in [os.path.abspath(os.path.join("labs", c)) for c in ("ch20", "ch23", "ch25", "ch26")] + [
            os.path.abspath(ADAPTIVE_DIR)]:
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from apply import check_header, read_extract
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply %s\n" % exc.__class__.__name__)
        return 1
    try:
        from plans import execution_for, metric_int, plan_facts
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: plans %s\n" % exc.__class__.__name__)
        return 1
    try:
        from joins import PATIENT_SCHEMA, consent_report, join_stage, orphans, task_reads
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: joins %s\n" % exc.__class__.__name__)
        return 1
    try:
        from layout import census
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: layout %s\n" % exc.__class__.__name__)
        return 1
    try:
        am = importlib.import_module(ADAPTIVE_MODULE)
        FORMS, SESSION_SETTINGS, report = am.FORMS, am.SESSION_SETTINGS, am.report
        apply_settings, restore_settings = am.apply_settings, am.restore_settings
        initial_facts, final_nodes, is_final = am.initial_facts, am.final_nodes, am.is_final
        aqe_reads, scan_stage = am.aqe_reads, am.scan_stage
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (ADAPTIVE_MODULE, exc.__class__.__name__))
        return 1
    _ = (plan_facts, consent_report)

    # S3 headers, line counts and the output directory, without Spark ---------------------------
    checks = Checks()
    try:
        g0 = check_header(extract_path)
        if g0 is None:
            with open(REGISTER, encoding="utf-8") as fh:
                first = fh.readline().rstrip("\n")
            if first != REGISTER_HEADER:
                g0 = "%s header %r expected %r" % (REGISTER, first, REGISTER_HEADER)
        if g0 is not None:
            print("G0 FAIL: %s" % g0)
            print("VERIFY FAILED: G0")
            return 1
        n_lines, r_lines = count_records(extract_path), count_records(REGISTER)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    checks.put("G0", "PASS", "extract header the agreed 7 columns; register header exact")
    print("INPUT extract %d lines; register %d lines (counted without Spark); headers OK" % (n_lines, r_lines))
    out = os.path.join(OUT_BASE, mode)
    resolved = os.path.realpath(out)
    if not resolved.endswith(os.sep + out):
        print("OUT FAIL: resolved path %s does not end in %s; nothing deleted" % (resolved, out))
        print("VERIFY FAILED: OUT")
        return 1
    if os.path.exists(resolved):
        shutil.rmtree(resolved)
    os.makedirs(resolved)
    paths = {"report_static": os.path.join(out, "report_static"), "report_aqe": os.path.join(out, "report_aqe")}

    # S4 session and settings: SESSION_SETTINGS on the builder (spark.shuffle.compress cannot be set later) -----
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    builder = (SparkSession.builder.master("local[2]").appName("healix-ch27-adaptive")
               .config("spark.sql.session.timeZone", "UTC"))
    for name, value in SESSION_SETTINGS.items():
        builder = builder.config(name, value)
    spark = builder.config("spark.ui.enabled", "true").getOrCreate()
    sc = spark.sparkContext
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.version": spark.version, "spark.master": sc.master,
                    "spark.sql.session.timeZone": conf("spark.sql.session.timeZone"),
                    "defaultParallelism": sc.defaultParallelism}
        for name in EXPECTED_SESSION:
            settings[name] = conf(name, None)  # a setting never given reads back as None (RA-9)
        settings.update({"uiWebUrl": sc.uiWebUrl, "applicationId": sc.applicationId})
        print("mode: %s" % mode)
        for k, v in settings.items():
            print("  %-42s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if str(settings[k]) != want]
        v0 += ["session %s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_SESSION.items()
               if str(settings[k]) != want]
        checks.first("V0", v0, "PySpark 4.1.1, local[2], UTC; session %s" % ", ".join(
            "%s=%s" % kv for kv in EXPECTED_SESSION.items()))
        if v0:
            print(checks.line("V0"))
            print("VERIFY FAILED: V0")
            return 1
        ui_url, app_id = sc.uiWebUrl, sc.applicationId
        groups = {}
        labels = LABELS + tuple((lb, "second-collect", "%s second collect (Section 27.6 3g)" % lb)
                                for lb in SECOND_COLLECT.values())

        def run(label, fn):
            slug, desc = next((s, d) for lb, s, d in labels if lb == label)
            gid = "ch27-%s-%s" % (label, slug)
            groups[label] = gid
            sc.setJobGroup(gid, desc)
            try:
                return fn()
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)

        def explain(df):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                df.explain(mode="formatted")
            return buf.getvalue()

        # S5 I1, A1-A3 ---------------------------------------------------------------------------
        appointments, patients = run("I1", lambda: (
            read_extract(spark, extract_path),
            spark.read.schema(PATIENT_SCHEMA).option("header", True).csv(REGISTER)))
        a1 = run("A1", lambda: appointments.agg(F.count("*").alias("n"),
                                                F.countDistinct("appointment_id").alias("d")).collect()[0])
        print("EXTRACT %d rows, %d distinct ids" % (a1["n"], a1["d"]))
        a2 = run("A2", lambda: patients.agg(F.count("*").alias("n"),
                                            F.countDistinct("patient_id").alias("d")).collect()[0])
        print("REGISTER %d rows, %d distinct ids" % (a2["n"], a2["d"]))
        r1 = []
        if a1["n"] != n_lines:
            r1.append("extract rows=%d lines=%d" % (a1["n"], n_lines))
        if a2["n"] != r_lines:
            r1.append("register rows=%d lines=%d" % (a2["n"], r_lines))
        checks.first("R1", r1, "extract %d rows = lines; register %d rows = lines" % (a1["n"], a2["n"]))
        r2 = []
        if a1["d"] != a1["n"]:
            r2.append("appointment_id distinct=%d expected %d" % (a1["d"], a1["n"]))
        if a2["d"] != a2["n"]:
            r2.append("patient_id distinct=%d expected %d" % (a2["d"], a2["n"]))
        checks.first("R2", r2, "appointment ids and patient ids distinct")
        orph = sorted((r["appointment_id"], r["patient_id"]) for r in run("A3", lambda: orphans(
            appointments, patients).collect()))
        print("ORPHANS %d" % len(orph))
        for o in orph[:5]:
            print("ORPHAN %s %s" % o)
        if mode == "mutation":
            if orph == [PLANTED_ORPHAN]:
                checks.put("K1", "PASS", "planted orphan found: %s %s" % PLANTED_ORPHAN)
            else:
                checks.put("K1", "FAIL", "K1 %d orphans; first %s" % (len(orph), " ".join(orph[0]) if orph else "none"))
        else:
            checks.first("K1", ["K1 %d orphans; first %s %s" % ((len(orph),) + orph[0])] if orph else [],
                         "every appointment has a register row")
        s1 = [] if appointments.schema.simpleString() == EXTRACT_S1 else [
            "appointments %s" % appointments.schema.simpleString()]
        if patients.schema.simpleString() != PATIENT_S1:
            s1.append("patients %s" % patients.schema.simpleString())
        if mode == "mutation" or checks.status("K1") == "FAIL":
            checks.first("S1", s1)
            for cid in CHECK_ORDER:
                if cid in checks.results:
                    print(checks.line(cid))
            print("STOPPED BEFORE THE JOINS: K1")
            if checks.status("K1") == "FAIL":
                print("VERIFY FAILED: %s" % ", ".join(c for c in CHECK_ORDER if checks.status(c) == "FAIL"))
                return 1
            print("MUTATION OK")
            return 0

        # S6 P1-P4, A4-A7: the four forms ----------------------------------------------------------
        exp_mode = "empty" if mode == "empty" else "normal"
        expected = EXPECTED_REPORT[exp_mode]
        plans, rows, dfs, q1, b1, j1 = {}, {}, {}, [], [], []
        for form, key, plabel, alabel in FORM_ORDER:
            previous = apply_settings(spark, FORMS[key])
            try:
                got = [(name, spark.conf.get(name, None)) for name in SETTING_NAMES]
                print("SETTINGS %s %s" % (alabel, " ".join("%s=%s" % kv for kv in got)))
                v0 = ["%s %s=%s expected %s" % (alabel, name, value, want)
                      for (name, value), want in zip(got, TABLE[alabel]) if want is not None and value != want]
                if v0:
                    checks.put("V0", "FAIL", v0[0])
                    print(checks.line("V0"))
                    print("VERIFY FAILED: V0")
                    return 1
                df = report(appointments, patients)
                dfs[alabel] = df
                plans[plabel] = run(plabel, lambda: explain(df))
                facts = initial_facts(plans[plabel])
                print("INITIAL %s: adaptive=%s final=%s joins=[%s]" % (
                    alabel, "yes" if facts["adaptive"] else "no", facts["final"] or "-", ", ".join(facts["joins"])))
                want_adaptive = form != "F0"
                if (facts["adaptive"] != want_adaptive or (want_adaptive and facts["final"] != "false")
                        or "SortMergeJoin" not in facts["joins"] or "BroadcastHashJoin" in facts["joins"]):
                    q1.append("%s adaptive=%s final=%s joins=[%s]" % (
                        plabel, "yes" if facts["adaptive"] else "no", facts["final"] or "-",
                        ", ".join(facts["joins"])))
                rows[alabel] = report_rows(run(alabel, lambda: df.collect()))
                if df.schema.simpleString() != REPORT_S1:
                    s1.append("%s report %s" % (alabel, df.schema.simpleString()))
                for r in rows[alabel]:
                    print("    %-8s %-8s %5d" % r)
                total = sum(r[2] for r in rows[alabel])
                print("REPORT %s: rows=%d total=%d" % (alabel, len(rows[alabel]), total))
                got_c, exp_c = Counter(rows[alabel]), Counter(expected)
                if got_c != exp_c:
                    b1.append("%s missing=%d extra=%d" % (alabel, sum((exp_c - got_c).values()),
                                                          sum((got_c - exp_c).values())))
                if total != a1["n"]:
                    j1.append("%s counted %d of %d appointments" % (alabel, total, a1["n"]))
                if alabel in EXPLAIN_AFTER:  # Section 27.6 3e (recorded, not judged)
                    after = explain(df)
                    first = next((x for x in after.strip().splitlines() if x.strip() and not x.startswith("==")), "")
                    print("3e EXPLAIN AFTER %s: first plan line %r; initial_facts final=%s joins=%s" % (
                        alabel, first, initial_facts(after)["final"], initial_facts(after)["joins"]))
                    print(after.rstrip())
                if alabel in SECOND_COLLECT:  # Section 27.6 3g (recorded, not judged)
                    again = report_rows(run(SECOND_COLLECT[alabel], lambda: df.collect()))
                    print("3g SECOND COLLECT %s as %s: rows=%d" % (alabel, SECOND_COLLECT[alabel], len(again)))
            finally:
                restore_settings(spark, previous)
        checks.first("Q1", q1, "P1 not adaptive; P2-P4 AdaptiveSparkPlan isFinalPlan=false; each a SortMergeJoin, "
                               "no BroadcastHashJoin")
        checks.first("B1", b1, "A4-A7 each the %d rows of Section 27.3" % len(expected))
        checks.first("J1", j1, "A4-A7 each counted %d of %d appointments" % (a1["n"], a1["n"]))
        for plabel in ("P1", "P2", "P3", "P4"):
            print("PLAN %s (formatted, before the action):" % plabel)
            print(plans[plabel].rstrip())

        # S7 W1, W2, F1, A8, A9 -------------------------------------------------------------------
        for wlabel, key, name in (("W1", "static", "report_static"), ("W2", "aqe", "report_aqe")):
            previous = apply_settings(spark, FORMS[key])
            try:
                run(wlabel, lambda: report(appointments, patients).write.mode("overwrite").parquet(paths[name]))
            finally:
                restore_settings(spark, previous)
        f1, b2, files = [], [], {}
        for alabel, name in (("A8", "report_static"), ("A9", "report_aqe")):
            got = run(alabel, lambda: spark.read.parquet(paths[name]).select("*", "_metadata.file_name").collect())
            back = report_rows(got)
            with_rows = sorted({r["file_name"] for r in got})
            f = census(paths[name]).get("", 0)
            parts = sorted(x for x in os.listdir(paths[name]) if x.startswith("part-") and x.endswith(".parquet"))
            empty = [x for x in parts if x not in with_rows]
            files[name] = (f, len(with_rows), empty)
            print("FILES %s: files=%d with_rows=%d empty=[%s]" % (name, f, len(with_rows), ", ".join(empty)))
            print("READ %s: rows=%d total=%d" % (name, len(back), sum(r[2] for r in back)))
            schema = spark.read.parquet(paths[name]).schema.simpleString()
            if schema != REPORT_S1:
                s1.append("%s read back %s" % (name, schema))
            if Counter(back) != Counter(rows["A4"]):
                b2.append("%s missing=%d extra=%d" % (alabel, sum((Counter(rows["A4"]) - Counter(back)).values()),
                                                      sum((Counter(back) - Counter(rows["A4"])).values())))
            h = len(with_rows)
            if name == "report_static":
                ok = 1 <= h <= 9 and (f == h or (f == h + 1 and len(empty) == 1 and empty[0].startswith("part-00000-")))
                want = "with_rows 1..9 and files = with_rows, or one more empty part-00000"
            else:
                ok = h == f == 1
                want = "1 1"
            if not ok:
                f1.append("%s files=%d with_rows=%d expected %s" % (name, f, h, want))
        if mode == "empty":
            checks.put("F1", "INCONCLUSIVE", "empty mode: a write of 0 rows may leave a schema-only file (Chapter 26); "
                                             "files: %s" % "; ".join("%s %d/%d" % (n, v[0], v[1])
                                                                     for n, v in files.items()))
        else:
            checks.first("F1", f1, "report_static files=%d with_rows=%d; report_aqe files=%d with_rows=%d" % (
                files["report_static"][0], files["report_static"][1], files["report_aqe"][0],
                files["report_aqe"][1]))
        checks.first("B2", b2, "A8 and A9 each equal A4's rows as multisets")
        checks.first("S1", s1, "extract and register exact; every form's report and both read backs %s" % REPORT_S1)

        # S8 metrics --------------------------------------------------------------------------------
        tracker = sc.statusTracker()
        job_ids, table = {}, []
        for label, _, _ in labels:
            gid = groups.get(label)
            ids = sorted(tracker.getJobIdsForGroup(gid)) if gid else []
            job_ids[label] = ids
            infos = [tracker.getJobInfo(j) for j in ids]
            status = ",".join(sorted({str(i.status) for i in infos if i is not None})) or "-"
            table.append((label, len(ids) if gid else "none", ",".join(map(str, ids)) or "-", status))
        print("EXECUTION TABLE (status tracker; the label's job group, recorded, not judged)")
        widths = [max(len(str(r[i])) for r in table + [("label", "jobs in group", "job_ids", "status")])
                  for i in range(4)]
        for r in [("label", "jobs in group", "job_ids", "status")] + table:
            print("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))

        actions = [a for _, _, _, a in FORM_ORDER]
        judged = actions + ["W1", "W2"]
        base = "%s/api/v1/applications/%s" % ((ui_url or "").rstrip("/"), app_id)
        evidence = []
        execs, reason = {}, None
        if not ui_url:
            reason = "no UI address"
        elif not all(job_ids[lb] for lb in judged):
            reason = "no job recorded for %s" % ", ".join(lb for lb in judged if not job_ids[lb])
        else:
            url = base + "/sql?details=true&planDescription=true&offset=0&length=1000"
            deadline = time.monotonic() + SQL_DEADLINE_S
            while True:
                try:
                    data = get_json(url)
                    if not isinstance(data, list):
                        raise RestMissing("SQL response is not a list")
                    found = {lb: execution_for(data, set(job_ids[lb])) for lb in judged}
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
        recorded = []
        if reason:
            for cid in ("U1", "Q2", "Q3", "U2", "U3", "U4"):
                checks.put(cid, "INCONCLUSIVE", reason)
        else:
            u1 = ["%s failedJobIds=%s runningJobIds=%s" % (lb, execs[lb].get("failedJobIds"),
                                                          execs[lb].get("runningJobIds"))
                  for lb in judged if execs[lb].get("failedJobIds") or execs[lb].get("runningJobIds")]
            checks.first("U1", u1, "; ".join("%s execution %s" % (lb, execs[lb]["id"]) for lb in judged))

            # FINAL facts: the execution read from the SQL endpoint after COMPLETED (never the explain before it).
            finals = {}
            for _, _, plabel, lb in FORM_ORDER:
                finals[lb] = (final_nodes(execs[lb]), is_final(execs[lb]))
            q2, q3 = [], []
            for form, _, _, lb in FORM_ORDER:
                names, final = finals[lb]
                print("FINAL %s: final=%s nodes=[%s]" % (lb, {True: "true", False: "false"}.get(final, "-"),
                                                         ", ".join(shown_nodes(names))))
                smj = [n for n in names if n.startswith("SortMergeJoin")]
                bhj = "BroadcastHashJoin" in names
                if lb == "A4":
                    ok = bool(smj) and "AdaptiveSparkPlan" not in names
                elif lb == "A5":
                    ok = bool(smj) and "AQEShuffleRead" in names and not bhj
                elif lb == "A6":
                    ok = bhj and not smj
                else:
                    ok = any("skew=true" in n for n in smj)
                if not ok:
                    q2.append("%s nodes=[%s]" % (lb, ", ".join(shown_nodes(names))))
                if form != "F0" and final is not True:
                    q3.append("%s final=%s" % (lb, {False: "false"}.get(final, "-")))
            if mode == "empty":
                checks.put("Q2", "INCONCLUSIVE", "empty mode: with AQE on a join with an empty side may never run "
                                                 "(RA-7); final nodes recorded")
            else:
                checks.first("Q2", q2, "A4 SortMergeJoin, not adaptive; A5 SortMergeJoin and AQEShuffleRead; "
                                       "A6 BroadcastHashJoin; A7 SortMergeJoin(skew=true)")
            checks.first("Q3", q3, "A5-A7 planDescription AdaptiveSparkPlan isFinalPlan=true")

            # U2 the join exchanges ----------------------------------------------------------------
            u2, u2_inc = [], []
            for lb in actions:
                raw = exchange_records(execs[lb].get("nodes") or [])
                try:
                    vals = sorted(metric_int(v) for v in raw)
                except ValueError as exc:
                    u2_inc.append("%s %s" % (lb, exc))
                    print("EXCHANGES %s: %s (raw)" % (lb, raw))
                    continue
                print("EXCHANGES %s: %s" % (lb, vals))
                rest = list(vals)
                for v in JOIN_EXCHANGES:
                    if v in rest:
                        rest.remove(v)
                    else:
                        u2.append("%s exchanges=%s" % (lb, vals))
                        break
                recorded.append("%s report exchanges %s" % (lb, rest))
            if mode == "empty":
                checks.put("U2", "INCONCLUSIVE", "empty mode: exchanges recorded, not judged")
            elif u2:
                checks.put("U2", "FAIL", u2[0])
            elif u2_inc:
                checks.put("U2", "INCONCLUSIVE", u2_inc[0])
            else:
                checks.put("U2", "PASS", "every form's exchanges contain %s" % JOIN_EXCHANGES)

            # U3 the join stages (and A7's scan stage) ---------------------------------------------------
            u3, u3_inc = [], []
            for lb in actions:
                try:
                    attempts, skipped_n = [], 0
                    for j in sorted(execs[lb].get("successJobIds") or []):
                        job = get_json("%s/jobs/%d" % (base, j), evidence)
                        sids = job.get("stageIds")
                        if not isinstance(sids, list):
                            raise RestMissing("job %d has no stageIds" % j)
                        for sid in sids:
                            got = get_json("%s/stages/%d" % (base, sid), evidence)
                            if not isinstance(got, list):
                                raise RestMissing("/stages/%d is not a list" % sid)
                            attempts.extend(a for a in got if a.get("status") != "SKIPPED")
                            skipped_n += sum(1 for a in got if a.get("status") == "SKIPPED")
                    recorded.append("%s jobs %s, skipped stage attempts %d" % (
                        lb, sorted(execs[lb].get("successJobIds") or []), skipped_n))
                    try:
                        st = join_stage(attempts)
                    except ValueError as exc:
                        raise RestMissing("stage attempts: %s" % exc)
                    if st is None:
                        cand = sum(1 for a in attempts if a.get("shuffleReadRecords", 0) > 0
                                   and a.get("shuffleWriteRecords", 0) > 0)
                        print("JOIN STAGE %s: none (%d stage attempts both read and write shuffle records)" % (lb, cand))
                        u3_inc.append("%s %d join stages" % (lb, cand))
                        continue
                    n = st.get("numTasks")
                    tl = get_json("%s/stages/%d/%d/taskList?offset=0&length=%d" % (
                        base, st["stageId"], st["attemptId"], n), evidence)
                    if not isinstance(tl, list) or len(tl) != n:
                        print("JOIN STAGE %s: stage %s task list incomplete" % (lb, st["stageId"]))
                        u3_inc.append("%s task list incomplete: %s of %s tasks" % (
                            lb, len(tl) if isinstance(tl, list) else "-", n))
                        continue
                    try:
                        reads = task_reads(tl)
                    except ValueError as exc:
                        raise RestMissing("task list: %s" % exc)
                    if len(reads) != n:
                        u3_inc.append("%s task list incomplete: %d SUCCESS of %d tasks" % (lb, len(reads), n))
                        continue
                    total, largest = sum(reads), max(reads) if reads else 0
                    print("JOIN STAGE %s: tasks=%d read=%d largest=%d per_task=%s (stage %d)" % (
                        lb, n, total, largest, reads, st["stageId"]))
                    sizes = sorted(((t.get("taskMetrics") or {}).get("shuffleReadMetrics") or {}).get(
                        "remoteBytesRead", 0) + ((t.get("taskMetrics") or {}).get("shuffleReadMetrics") or {}).get(
                        "localBytesRead", 0) for t in tl if t.get("status") == "SUCCESS")
                    recorded.append("%s join-task shuffle bytes read %s" % (lb, sizes))
                    t_rule, t_bound, r_rule, r_bound, largest_min = JOIN_CHECKS[lb]
                    if t_rule and not compare(t_rule, n, t_bound):
                        u3.append("%s tasks=%d expected %s %d" % (lb, n, t_rule, t_bound))
                    if not compare(r_rule, total, r_bound):
                        u3.append("%s read=%d expected %s %d" % (lb, total, r_rule, r_bound))
                    if largest_min is not None and largest < largest_min:
                        u3.append("%s largest=%d expected >= %d" % (lb, largest, largest_min))
                    if lb == "A7":
                        try:
                            sc_st = scan_stage(attempts, a1["n"])
                        except ValueError as exc:
                            raise RestMissing("scan stage: %s" % exc)
                        if sc_st is None:
                            print("SCAN STAGE A7: none with inputRecords %d" % a1["n"])
                            u3_inc.append("A7 no scan stage with inputRecords %d" % a1["n"])
                        else:
                            print("SCAN STAGE A7: tasks=%d input=%d (stage %d)" % (
                                sc_st["numTasks"], sc_st["inputRecords"], sc_st["stageId"]))
                            if sc_st["numTasks"] != SCAN_TASKS_A7:
                                u3.append("A7 scan tasks=%d expected %d" % (sc_st["numTasks"], SCAN_TASKS_A7))
                except Exception as exc:
                    print("JOIN STAGE %s: REST %s: %s" % (lb, exc.__class__.__name__, exc))
                    u3_inc.append("%s REST %s: %s" % (lb, exc.__class__.__name__, exc))
            if mode == "empty":
                checks.put("U3", "INCONCLUSIVE", "empty mode: no appointment reaches a join task; join stages "
                                                 "recorded, not judged")
            elif u3:
                checks.put("U3", "FAIL", "; ".join(u3))
            elif u3_inc:
                checks.put("U3", "INCONCLUSIVE", "; ".join(u3_inc))
            else:
                checks.put("U3", "PASS", "A4 200 tasks, A5 < 200, both 2401 with a task >= 1201; A6 2000; "
                                         "A7 > 4 tasks, >= 2402; A7 scan 6 tasks")

            # U4 the skew split -----------------------------------------------------------------------
            reads_by = {}
            for lb in actions:
                reads_by[lb] = aqe_reads(execs[lb])
                print("AQE READ %s: %s" % (lb, "; ".join(", ".join("%s=%s" % kv for kv in sorted(r.items()))
                                                         for r in reads_by[lb]) or "none"))
            if mode == "empty":
                checks.put("U4", "INCONCLUSIVE", "empty mode: AQE metrics recorded, not judged")
            else:
                # A read without skewed partitions has no skew metrics (absent = 0); a value that is not a count
                # is INCONCLUSIVE.
                skew = [(r.get("number of skewed partitions", 0), r.get("number of skewed partition splits", 0))
                        for r in reads_by["A7"]]
                bad = [v for s in skew for v in s if not isinstance(v, int)]
                if bad:
                    checks.put("U4", "INCONCLUSIVE", "A7 skew metric not a count: %r" % bad[0])
                elif any(s == 1 and k >= 2 for s, k in skew):
                    s, k = next((s, k) for s, k in skew if s == 1 and k >= 2)
                    checks.put("U4", "PASS", "A7 skewed partitions %d, splits %d" % (s, k))
                else:
                    s, k = max(skew) if skew else (0, 0)
                    checks.put("U4", "FAIL", "A7 skewed=%d splits=%d" % (s, k))
            coalesced = [r.get("number of coalesced partitions") for r in reads_by.get("A5", [])]
            recorded.insert(0, "coalesced partitions A5=%s" % coalesced)
            recorded.append("durations %s" % " ".join("%s=%sms" % (lb, execs[lb].get("duration")) for lb in judged))
            for lb in judged:
                print("EXECUTION JSON %s: %s" % (lb, json.dumps(execs[lb], sort_keys=True)))
        for lb in SECOND_COLLECT.values():  # Section 27.6 3g (recorded, not judged)
            try:
                data = get_json(base + "/sql?details=true&planDescription=false&offset=0&length=1000")
                ex = execution_for(data, set(job_ids.get(lb) or []))
                st = [get_json("%s/stages/%d" % (base, s)) for j in job_ids.get(lb) or []
                      for s in get_json("%s/jobs/%d" % (base, j)).get("stageIds") or []]
                print("3g %s: jobs=%s skipped stage attempts=%d exchanges=%s" % (
                    lb, job_ids.get(lb), sum(1 for a in st for x in a if x.get("status") == "SKIPPED"),
                    exchange_records((ex or {}).get("nodes") or [])))
            except Exception as exc:
                print("3g %s: REST %s: %s" % (lb, exc.__class__.__name__, exc))
        print("RECORDED " + "; ".join(recorded))
        with open(os.path.join(out, "rest-evidence.json"), "w", encoding="utf-8") as fh:
            json.dump(evidence, fh, sort_keys=True)
        print("REST EVIDENCE %s: %d responses (/jobs, /stages, task lists)" % (
            os.path.join(out, "rest-evidence.json"), len(evidence)))
        checks.put("U5", "RECORDED", "report exchanges, join-stage spreads, AQEShuffleRead metrics, durations "
                                     "recorded, not judged")

        # S9 summary and exit ---------------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        ok = [passed(BUSINESS), passed(PLAN), passed(AQE)]
        for flag, text in zip(ok, ("BUSINESS OK", "PLAN OK", "AQE OK")):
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
