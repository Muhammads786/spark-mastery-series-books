"""Chapter 25 application: one hot key, three joins, and the evidence that every appointment was counted once.

b1-hx-ch25-ex02 starter application: the ex01 listing with one added action A8 (by_salting),
importing the starter module labs/ch25/ex02/joins.py. Run from the
workspace root:
    python labs/ch25/ex02/healix_joins.py [--empty | --mutation] [--pause]
Writes no files (AMB-HX-142): its output is what it prints (counts only).
Exit 0 OK (mutation: the planted orphan found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
"""
import contextlib
import importlib
import io
import json
import os
import re
import sys
import time
import urllib.request
from collections import Counter

# S1 Constants -------------------------------------------------------------------------------
JOINS_MODULE = "joins"
JOINS_DIR = os.path.join("labs", "ch25", "ex02")
EXTRACT = os.path.join("data", "healix", "ch25", "appointments-2026-04.csv")
ORPHAN_FILE = os.path.join("data", "healix", "ch25", "appointments-2026-04-orphan.csv")
EMPTY = os.path.join("data", "healix", "ch20", "delta-empty.csv")
REGISTER = os.path.join("data", "healix", "ch25", "patients.csv")
FILES = {"normal": EXTRACT, "empty": EMPTY, "mutation": ORPHAN_FILE}
REGISTER_HEADER = "patient_id,sms_consent,home_facility_code"
PLANTED_ORPHAN = ("A25-0005", "P25-0401")
# The report (Section 25.3): facility_code, sms_consent, appointments
EXPECTED_REPORT = {"normal": [("HX-BLK", "no", 66), ("HX-BLK", "unknown", 400), ("HX-BLK", "yes", 200),
                              ("HX-CBD", "no", 67), ("HX-CBD", "unknown", 400), ("HX-CBD", "yes", 200),
                              ("HX-PAR", "no", 67), ("HX-PAR", "unknown", 400), ("HX-PAR", "yes", 200)],
                   "empty": []}
EXPECTED_KEYS = {"normal": (401, "P25-0000", 1200, 2), "empty": None}
REGISTER_ROWS = 401
CONSENT_VALUES = {"yes", "no", "unknown"}
EXTRACT_S1 = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
              "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
PATIENT_S1 = "struct<patient_id:string,sms_consent:string,home_facility_code:string>"
REPORT_S1 = "struct<facility_code:string,sms_consent:string,appointments:bigint>"
# The actions that run a join form; the plan label of each checked form; the check comparing it with A5.
ACTIONS = (("A5", "merge"), ("A6", "broadcast"), ("A7", "isolate"), ("A8", "salting"))  # A8 added
PLANS = (("P2", "merge"), ("P3", "broadcast"), ("P4", "isolate"))
COMPARED = {"A6": "B2", "A7": "B3", "A8": "B4"}  # B4 added
# U2: the join exchanges' records (a multiset) and the bounds of the report exchange's records (Section 25.4.4).
EXPECTED_EXCHANGES = {"normal": {"A5": ([2000, 401], (9, 36)), "A6": ([], (9, 9)), "A7": ([800, 400], (9, 27))},
                      "empty": {"A5": ([0, 401], (0, 0)), "A6": ([], (0, 0)), "A7": ([0, 400], (0, 0))}}
# U3, U4: the join stage of A5 and of A7 (tasks, records read in all, the bound on the largest task).
STAGE_LABELS = ("A5", "A7", "A8")  # A8 recorded, not judged
JOIN_CHECKS = {"A5": ("U3", 4, 2401, "at least", 1201), "A7": ("U4", 5, 1200, "at most", 1200)}
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC",
               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4"}
SHUFFLE_PARTITIONS = 4
LABELS = (("I1", "read", "define the two reads"),
          ("A1", "extract-checks", "A1 extract checks (one aggregate collect)"),
          ("A2", "register-checks", "A2 register checks (one aggregate collect)"),
          ("A3", "orphans", "A3 orphans(appointments, patients).collect()"),
          ("A4", "key-counts", "A4 key_counts(appointments).collect()"),
          ("P1", "define-forms", "define merge, bcast, isolate"),
          ("P2", "explain-merge", "P2 merge.explain(mode=formatted)"),
          ("P3", "explain-broadcast", "P3 bcast.explain(mode=formatted)"),
          ("P4", "explain-isolate", "P4 isolate.explain(mode=formatted)"),
          ("A5", "merge", "A5 consent report: merge"),
          ("A6", "broadcast", "A6 consent report: broadcast"),
          ("A7", "isolate", "A7 consent report: isolate"),
          ("A8", "salting", "A8 consent report: salting"))  # label register row 13
CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "D1", "K1", "H1", "Q1", "Q2", "Q3", "Q4", "B1", "B2", "B3", "B4", "J1", "U1",
               "U2", "U3", "U4", "U5")
BUSINESS = ("R1", "R2", "D1", "K1", "B1", "B2", "B3", "B4", "J1")
SQL_DEADLINE_S, SQL_POLL_S = 30.0, 0.5
USAGE = "usage: healix_joins.py [--empty | --mutation] [--pause]"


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


def hash_arguments(text):
    """The Arguments lines of the blocks named exactly Exchange whose Arguments begin hashpartitioning(."""
    out, name = [], None
    for line in text.splitlines():
        if line.startswith("(") and ") " in line:
            name = line.split(") ", 1)[1].split(" [codegen")[0].strip()
        elif name == "Exchange" and line.startswith("Arguments: hashpartitioning("):
            out.append(line[len("Arguments: "):])
    return out


def hash_keys(argument):
    """'hashpartitioning(facility_code#2, sms_consent#20, 4), ...' -> 'facility_code,sms_consent'."""
    inner = argument[len("hashpartitioning("):].split(")", 1)[0]
    return ",".join(re.sub(r"#\d+$", "", p.strip()) for p in inner.split(",")[:-1])


def report_rows(rows):
    return sorted((r["facility_code"], r["sms_consent"], r["appointments"]) for r in rows)


def report_exchanges(nodes):
    """The 'shuffle records written' metric text of each node named exactly Exchange, in node order."""
    out = []
    for n in sorted(nodes, key=lambda n: n.get("nodeId", 0)):
        if n.get("nodeName") == "Exchange":
            m = [x.get("value") for x in n.get("metrics", []) if x.get("name") == "shuffle records written"]
            out.append(m[0] if len(m) == 1 else None)
    return out


def data_sizes(nodes):
    """Recorded only: the 'data size' metric text of each Exchange and BroadcastExchange node."""
    return ["%s %s" % (n.get("nodeName"), str(x.get("value")).replace("\n", " ")) for n in sorted(nodes, key=lambda n: n.get("nodeId", 0))
            if n.get("nodeName") in ("Exchange", "BroadcastExchange")
            for x in n.get("metrics", []) if x.get("name") == "data size"]


def split_exchanges(values, join_values):
    """Remove one occurrence of each expected join value; return (missing join values, the remaining values)."""
    rest, missing = list(values), []
    for v in join_values:
        if v in rest:
            rest.remove(v)
        else:
            missing.append(v)
    return missing, rest


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    extract_path = FILES[mode]

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(os.path.join("labs", "ch23")),
                  os.path.abspath(JOINS_DIR)):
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
        jm = importlib.import_module(JOINS_MODULE)
        HOT_KEY, SALTS, PATIENT_SCHEMA, REPORT_COLUMNS = jm.HOT_KEY, jm.SALTS, jm.PATIENT_SCHEMA, jm.REPORT_COLUMNS
        consent_report, orphans, key_counts = jm.consent_report, jm.orphans, jm.key_counts
        join_stage, task_reads = jm.join_stage, jm.task_reads
        builders = {"merge": lambda a, p: jm.by_merge(a, p), "broadcast": lambda a, p: jm.by_broadcast(a, p),
                    "isolate": lambda a, p: jm.by_isolating(a, p, HOT_KEY),
                    "salting": lambda a, p: jm.by_salting(a, p, SALTS)}
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (JOINS_MODULE, exc.__class__.__name__))
        return 1
    _ = (FIELDS, STATE_SCHEMA, REPORT_COLUMNS, consent_report)

    # S3 headers and line counts, without Spark ------------------------------------------------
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

    # S4 session and settings -----------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch25-joins")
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
                    "spark.sql.autoBroadcastJoinThreshold": conf("spark.sql.autoBroadcastJoinThreshold"),
                    "uiWebUrl": sc.uiWebUrl, "applicationId": sc.applicationId}
        print("mode: %s" % mode)
        for k, v in settings.items():
            print("  %-38s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if str(settings[k]) != want]
        if str(settings["spark.sql.autoBroadcastJoinThreshold"]).strip() in ("-1", "-1b"):
            v0.append("spark.sql.autoBroadcastJoinThreshold=-1 expected not -1")
        checks.first("V0", v0, "PySpark 4.1.1, local[2], UTC, AQE false, %s shuffle partitions, broadcast on"
                     % EXPECTED_V0["spark.sql.shuffle.partitions"])
        if v0:
            print(checks.line("V0"))
            print("VERIFY FAILED: V0")
            return 1
        ui_url, app_id = sc.uiWebUrl, sc.applicationId
        groups = {}

        def run(label, fn):
            slug, desc = next((s, d) for lb, s, d in LABELS if lb == label)
            gid = "ch25-%s-%s" % (label, slug)
            groups[label] = gid
            sc.setJobGroup(gid, desc)
            try:
                return fn()
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)

        # S5 I1 ----------------------------------------------------------------------------------
        appointments, patients = run("I1", lambda: (
            read_extract(spark, extract_path),
            spark.read.schema(PATIENT_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(REGISTER)))

        # S6 A1-A4 -------------------------------------------------------------------------------
        a1 = run("A1", lambda: appointments.agg(
            F.count("*").alias("n"), F.countDistinct("appointment_id").alias("d"),
            F.sum(F.col("appointment_id").isNull().cast("int")).alias("null_id"),
            F.sum(F.col("patient_id").isNull().cast("int")).alias("null_patient")).collect()[0])
        print("EXTRACT %d rows, %d distinct ids" % (a1["n"], a1["d"]))
        checks.first("R1", ["extract rows=%d lines=%d" % (a1["n"], n_lines)] if a1["n"] != n_lines else [],
                     "rows %d = lines %d" % (a1["n"], n_lines))
        r2 = ["appointment_id distinct=%d expected %d" % (a1["d"], a1["n"])] if a1["d"] != a1["n"] else []
        for field, key in (("appointment_id", "null_id"), ("patient_id", "null_patient")):
            if a1[key]:
                r2.append("%s nulls=%d expected 0" % (field, a1[key]))
        checks.first("R2", r2, "ids distinct; no null id or patient")
        a2 = run("A2", lambda: patients.agg(
            F.count("*").alias("n"), F.countDistinct("patient_id").alias("d"),
            F.sum(F.col("patient_id").isNull().cast("int")).alias("null_id"),
            F.collect_set("sms_consent").alias("consent")).collect()[0])
        consent = sorted(a2["consent"])
        print("REGISTER %d rows, %d distinct ids; consent values [%s]" % (a2["n"], a2["d"], ", ".join(consent)))
        d1 = []
        if not (a2["n"] == r_lines == a2["d"] == REGISTER_ROWS):
            d1.append("register rows=%d lines=%d distinct=%d expected %d" % (a2["n"], r_lines, a2["d"], REGISTER_ROWS))
        if a2["null_id"]:
            d1.append("register null patient_id=%d" % a2["null_id"])
        if not set(consent) <= CONSENT_VALUES:
            d1.append("register consent values %s" % sorted(set(consent) - CONSENT_VALUES))
        checks.first("D1", d1, "401 rows = lines = distinct ids; consent values within yes, no, unknown")
        orph = run("A3", lambda: orphans(appointments, patients).collect())
        orph = sorted((r["appointment_id"], r["patient_id"]) for r in orph)
        print("ORPHANS %d" % len(orph))
        for o in orph:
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
        stop = [c for c in ("R1", "R2", "D1", "K1") if checks.status(c) == "FAIL"]
        if mode == "mutation" or stop:
            checks.first("S1", s1)
            for cid in CHECK_ORDER:
                if cid in checks.results:
                    print(checks.line(cid))
            print("STOPPED BEFORE THE JOINS: %s" % (", ".join(stop) if stop else "K1"))
            if stop:
                print("VERIFY FAILED: %s" % ", ".join(c for c in CHECK_ORDER if checks.status(c) == "FAIL"))
                return 1
            print("MUTATION OK")
            return 0
        keys = run("A4", lambda: key_counts(appointments).collect())
        counts = sorted(((r["rows"], r["patient_id"]) for r in keys), reverse=True)
        if counts:
            share = 100.0 * counts[0][0] / a1["n"] if a1["n"] else 0.0
            print("KEYS %d distinct; largest %s %d (%.1f %%); next %s" % (
                len(counts), counts[0][1], counts[0][0], share, counts[1][0] if len(counts) > 1 else "none"))
        else:
            print("KEYS 0 distinct")
        want_keys = EXPECTED_KEYS[mode]
        if want_keys is None:
            checks.put("H1", "INCONCLUSIVE", "empty mode: no keys; zero rows are not evidence of balance")
        else:
            got = (len(counts), counts[0][1] if counts else None, counts[0][0] if counts else 0,
                   counts[1][0] if len(counts) > 1 else 0)
            checks.first("H1", ["keys %s expected %s" % (got, want_keys)] if got != want_keys else [],
                         "%d keys; largest %s %d; next %d" % got)

        # S7 P1-P4 ---------------------------------------------------------------------------------
        dfs = run("P1", lambda: {name: builders[name](appointments, patients) for _, name in ACTIONS})
        for name, df in dfs.items():
            if df.schema.simpleString() != REPORT_S1:
                s1.append("%s %s" % (name, df.schema.simpleString()))
        checks.first("S1", s1, "extract, register and the reports as S1")

        def explain(df):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                df.explain(mode="formatted")
            return buf.getvalue()

        texts, facts = {}, {}
        for plabel, name in PLANS:
            texts[name] = run(plabel, lambda name=name: explain(dfs[name]))
            print("== captured plan: %s (%s) ==" % (name, plabel))
            sys.stdout.write(texts[name])
            f = plan_facts(texts[name])
            f["unions"] = sum(1 for n in f["nodes"] if n == "Union")
            f["hash_args"] = hash_arguments(texts[name])
            f["keys"] = [hash_keys(a) for a in f["hash_args"]]
            facts[name] = f
            print("PLAN %s: joins=[%s]%s broadcast_exchanges=%d hash_exchanges=%d keys=[%s] adaptive=%s" % (
                name, ", ".join(f["joins"]), " union=%d" % f["unions"] if f["unions"] else "",
                f["broadcast_exchanges"], f["hash_exchanges"], "; ".join(f["keys"]), "yes" if f["adaptive"] else "no"))
            print("PLAN %s build sides (printed, not checked): %s" % (
                name, ", ".join(re.findall(r"BroadcastHashJoin \w+ (Build\w+)", texts[name])) or "none"))
        q1 = []
        for _, name in PLANS:
            if not facts[name]["recognised"]:
                q1.append("plan text not recognised %s" % name)
            elif facts[name]["adaptive"]:
                q1.append("AdaptiveSparkPlan present")
        checks.first("Q1", q1, "three formatted plans recognised; no AdaptiveSparkPlan")

        def exchange_fails(name, want_patient):
            f, out = facts[name], []
            args = f["hash_args"]
            on_patient = [a for a in args if a.startswith("hashpartitioning(patient_id")]
            on_report = [a for a in args if a.startswith("hashpartitioning(facility_code") and "sms_consent" in a]
            if f["hash_exchanges"] != want_patient + 1 or len(args) != want_patient + 1:
                out.append("%s hash_exchanges=%d expected %d" % (name, f["hash_exchanges"], want_patient + 1))
            elif len(on_patient) != want_patient or len(on_report) != 1:
                out.append("%s keys=%s expected %s" % (name, f["keys"], ["patient_id"] * want_patient
                                                       + ["facility_code,sms_consent"]))
            elif not all((", %d)" % SHUFFLE_PARTITIONS) in a for a in args):
                out.append("%s hash_partitions=%s expected %d" % (name, args, SHUFFLE_PARTITIONS))
            return out

        def plan_fails(name, want_joins, want_bx, want_patient, want_unions):
            f, out = facts[name], []
            if sorted(f["joins"]) != sorted(want_joins):
                out.append("%s joins=%s expected %s" % (name, f["joins"], want_joins))
            if want_unions is not None and f["unions"] != want_unions:
                out.append("%s unions=%d expected %d" % (name, f["unions"], want_unions))
            if f["broadcast_exchanges"] != want_bx:
                out.append("%s broadcast_exchanges=%d expected %d" % (name, f["broadcast_exchanges"], want_bx))
            return out + exchange_fails(name, want_patient)

        checks.first("Q2", plan_fails("merge", ["SortMergeJoin"], 0, 2, None),
                     "merge: SortMergeJoin, no BroadcastExchange, hash exchanges patient_id x2 and the report's")
        checks.first("Q3", plan_fails("broadcast", ["BroadcastHashJoin"], 1, 0, None),
                     "broadcast: BroadcastHashJoin, one BroadcastExchange, one hash Exchange (the report's)")
        checks.first("Q4", plan_fails("isolate", ["BroadcastHashJoin", "SortMergeJoin"], 1, 2, 1),
                     "isolate: BroadcastHashJoin and SortMergeJoin under one Union, one BroadcastExchange, "
                     "hash exchanges as merge")

        # S8 A5-A7 -------------------------------------------------------------------------------
        rows = {}
        for label, name in ACTIONS:
            rows[label] = report_rows(run(label, lambda name=name: dfs[name].collect()))
            rs = rows[label]
            print("REPORT %s %s: %d rows, %d appointments" % (label, name, len(rs), sum(r[2] for r in rs)))
            for r in rs:
                print("    %-8s %-8s %5d" % r)
        exp_rows = EXPECTED_REPORT[mode]
        exp, a5 = Counter(exp_rows), Counter(rows["A5"])
        if a5 != exp:
            miss, extra = sorted((exp - a5).elements()), sorted((a5 - exp).elements())
            checks.put("B1", "FAIL", "A5 rows=%d total=%d expected %d %d; first missing %s; first extra %s" % (
                len(rows["A5"]), sum(r[2] for r in rows["A5"]), len(exp_rows), sum(r[2] for r in exp_rows),
                miss[0] if miss else "none", extra[0] if extra else "none"))
        else:
            checks.put("B1", "PASS", "A5 %d rows, total %d, as Section 25.3" % (len(rows["A5"]),
                                                                             sum(r[2] for r in rows["A5"])))
        for lb, cid in COMPARED.items():
            other = Counter(rows[lb])
            if other != a5:
                checks.put(cid, "FAIL", "%s vs A5 missing=%d extra=%d" % (lb, sum((a5 - other).values()),
                                                                         sum((other - a5).values())))
            else:
                checks.put(cid, "PASS", "%s = A5 as multisets (%d rows)" % (lb, len(rows[lb])))
        j1 = ["%s counted %d of %d appointments" % (lb, sum(r[2] for r in rows[lb]), a1["n"]) for lb, _ in ACTIONS
              if sum(r[2] for r in rows[lb]) != a1["n"]]
        checks.first("J1", j1, "%s each counted %d of %d appointments" % (
            ", ".join(lb for lb, _ in ACTIONS), a1["n"], a1["n"]))

        # S9 census, exchanges and tasks -------------------------------------------------------------
        tracker = sc.statusTracker()
        job_ids, table = {}, []
        for label, _, _ in LABELS:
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

        base = "%s/api/v1/applications/%s" % ((ui_url or "").rstrip("/"), app_id)
        execs, reason = {}, None
        if not ui_url:
            reason = "no UI address"
        elif not all(job_ids[lb] for lb, _ in ACTIONS):
            reason = "no job recorded for %s" % ", ".join(lb for lb, _ in ACTIONS if not job_ids[lb])
        else:
            url = base + "/sql?details=true&planDescription=false&offset=0&length=100"
            deadline = time.monotonic() + SQL_DEADLINE_S
            while True:
                try:
                    data = get_json(url)
                    if not isinstance(data, list):
                        raise RestMissing("SQL response is not a list")
                    found = {lb: execution_for(data, set(job_ids[lb])) for lb, _ in ACTIONS}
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
            for cid in ("U1", "U2", "U3", "U4"):
                checks.put(cid, "INCONCLUSIVE", reason)
        else:
            u1 = ["%s failedJobIds=%s runningJobIds=%s" % (lb, execs[lb].get("failedJobIds"),
                                                          execs[lb].get("runningJobIds"))
                  for lb, _ in ACTIONS if execs[lb].get("failedJobIds") or execs[lb].get("runningJobIds")]
            checks.first("U1", u1, "; ".join("%s execution %s jobs %s" % (lb, execs[lb]["id"],
                                                                         sorted(execs[lb].get("successJobIds") or []))
                                             for lb, _ in ACTIONS))

            # U2 the Exchange metrics ------------------------------------------------------------
            exch, u2, u2_inc, report_x = {}, [], [], {}
            for lb, name in ACTIONS:
                raw = report_exchanges(execs[lb].get("nodes") or [])
                try:
                    exch[lb] = [metric_int(v) for v in raw]
                except ValueError as exc:
                    exch[lb] = None
                    u2_inc.append("%s %s" % (lb, exc))
                    print("EXCHANGES %s %s: shuffle_records=%s (raw)" % (lb, name, raw))
                    continue
                if lb not in EXPECTED_EXCHANGES[mode]:
                    print("EXCHANGES %s %s: shuffle_records=%s (node order)" % (lb, name, exch[lb]))
                    continue
                joins_want, (lo, hi) = EXPECTED_EXCHANGES[mode][lb]
                missing, rest = split_exchanges(exch[lb], joins_want)
                report_x[lb] = rest[0] if len(rest) == 1 else None
                shown = (split_exchanges(exch[lb], [report_x[lb]])[1] + [report_x[lb]] if report_x[lb] is not None
                         else exch[lb])
                print("EXCHANGES %s %s: shuffle_records=%s" % (lb, name, shown))
                if missing or len(rest) != 1 or not lo <= rest[0] <= hi:
                    u2.append("%s exchanges=%s expected %s and one in %d..%d" % (lb, exch[lb], joins_want, lo, hi))
            if u2:
                checks.put("U2", "FAIL", u2[0])
            elif u2_inc:
                checks.put("U2", "INCONCLUSIVE", u2_inc[0])
            else:
                checks.put("U2", "PASS", "; ".join("%s %s" % (lb, sorted(exch[lb], reverse=True))
                                                   for lb in EXPECTED_EXCHANGES[mode]))

            # U3, U4 the join stages ---------------------------------------------------------------
            stages = {}
            for lb in STAGE_LABELS:
                try:
                    jobs = sorted(execs[lb].get("successJobIds") or [])
                    attempts = []
                    for j in jobs:
                        job = get_json("%s/jobs/%d" % (base, j))
                        sids = job.get("stageIds")
                        if not isinstance(sids, list):
                            raise RestMissing("job %d has no stageIds" % j)
                        for sid in sids:
                            got = get_json("%s/stages/%d" % (base, sid))
                            if not isinstance(got, list):
                                raise RestMissing("/stages/%d is not a list" % sid)
                            attempts.extend(got)
                    try:
                        st = join_stage(attempts)
                    except ValueError as exc:
                        raise RestMissing("stage attempts: %s" % exc)
                    if st is None:
                        cand = sum(1 for a in attempts if a.get("shuffleReadRecords", 0) > 0
                                   and a.get("shuffleWriteRecords", 0) > 0)
                        stages[lb] = (None, "%d join stages" % cand)
                        print("JOIN STAGE %s: none (%d stage attempts both read and write shuffle records)" % (lb, cand))
                        continue
                    n = st.get("numTasks")
                    tl = get_json("%s/stages/%d/%d/taskList?offset=0&length=%d" % (base, st["stageId"],
                                                                                  st["attemptId"], n))
                    if not isinstance(tl, list) or len(tl) != n:
                        stages[lb] = (None, "task list incomplete: %s of %s tasks" % (
                            len(tl) if isinstance(tl, list) else "-", n))
                        print("JOIN STAGE %s: stage %s task list incomplete" % (lb, st["stageId"]))
                        continue
                    try:
                        reads = task_reads(tl)
                    except ValueError as exc:
                        raise RestMissing("task list: %s" % exc)
                    if len(reads) != n:
                        stages[lb] = (None, "task list incomplete: %d SUCCESS of %d tasks" % (len(reads), n))
                        continue
                    stages[lb] = ((st["stageId"], n, sum(reads), max(reads) if reads else 0, reads), None)
                    print("JOIN STAGE %s: tasks=%d read=%d largest=%d per_task=%s (stage %d)" % (
                        lb, n, sum(reads), max(reads) if reads else 0, reads, st["stageId"]))
                except Exception as exc:
                    stages[lb] = (None, "REST %s: %s" % (exc.__class__.__name__, exc))
                    print("JOIN STAGE %s: REST %s: %s" % (lb, exc.__class__.__name__, exc))
            for lb, (cid, want_n, want_sum, how, bound) in JOIN_CHECKS.items():
                got, why = stages.get(lb, (None, "not measured"))
                if mode == "empty":
                    checks.put(cid, "INCONCLUSIVE", "empty mode: no appointment reaches a join task; zero records "
                                                    "are not evidence of balance")
                elif got is None:
                    checks.put(cid, "INCONCLUSIVE", "%s %s" % (lb, why))
                else:
                    _, n, total, largest, _ = got
                    fails = []
                    if n != want_n:
                        fails.append("%s join stage tasks=%d expected %d" % (lb, n, want_n))
                    if total != want_sum:
                        fails.append("%s join stage read=%d expected %d" % (lb, total, want_sum))
                    if (how == "at least" and largest < bound) or (how == "at most" and largest > bound):
                        fails.append("%s join stage largest=%d expected %s %d" % (lb, largest, how, bound))
                    checks.first(cid, fails, "%s join stage %d tasks, read %d, largest %d (%s %d)" % (
                        lb, n, total, largest, how, bound))

            # Comparison and recorded values -------------------------------------------------------
            def got_stage(lb):
                g = stages.get(lb, (None, None))[0]
                return g if g is not None else (None, 0, 0, 0, [])

            same = all(checks.status(c) == "PASS" for c in ("B1", "B2", "B3", "J1"))
            jx = {lb: split_exchanges(exch.get(lb) or [], [report_x[lb]] if report_x.get(lb) is not None else [])[1]
                  for lb, _ in ACTIONS}
            print("COMPARE same counts: %s (%d rows, %d appointments, %s) | merge: join shuffle %s, largest join task "
                  "%d (bound >= 1201) | broadcast: %s | isolate: join shuffle %s, the placeholder's rows in no join "
                  "shuffle: %s | durations and bytes recorded, not compared" % (
                      "yes" if same else "no", len(rows["A5"]), sum(r[2] for r in rows["A5"]),
                      "each once" if checks.status("J1") == "PASS" else "J1 %s" % checks.status("J1"),
                      "+".join(map(str, jx["A5"])) or "none", got_stage("A5")[3],
                      "no join shuffle" if not jx["A6"] else "join shuffle %s" % "+".join(map(str, jx["A6"])),
                      "+".join(map(str, jx["A7"])) or "none",
                      "yes" if checks.status("U4") == "PASS" else checks.status("U4")))
            print("RECORDED " + " | ".join(
                "%s: report exchange %s; per-task %s; duration %s ms; sizes %s" % (
                    lb, report_x.get(lb, "-"), got_stage(lb)[4] if lb in STAGE_LABELS else "-",
                    execs[lb].get("duration"), data_sizes(execs[lb].get("nodes") or []))
                for lb, _ in ACTIONS))
            for lb, _ in ACTIONS:
                print("EXECUTION JSON %s: %s" % (lb, json.dumps(execs[lb], sort_keys=True)))
        checks.put("U5", "RECORDED", "report exchanges, per-task reads, durations and sizes recorded, not judged")

        # S10 summary and exit ---------------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        ok = [passed(BUSINESS), passed(("Q1", "Q2", "Q3", "Q4")), passed(("H1", "U1", "U2", "U3", "U4"))]
        for flag, text in zip(ok, ("BUSINESS OK", "PLAN OK", "JOIN OK")):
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
