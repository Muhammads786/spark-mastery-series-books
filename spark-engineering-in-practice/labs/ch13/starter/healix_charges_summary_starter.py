"""Healix Chapter 13: revenue by clinic and payer, reconciled to the line.

Exercise b1-hx-ch13-ex01 (spec v3), chapter Draft v3 Section 13.4.2 (S1-S9).
Wave 2 session S02 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your Chapter 11 reader
(labs/ch11/healix_reader.py), your Chapter 12 derivations (labs/ch12/derive.py)
and your aggregations (labs/ch13/summary.py) after the arguments are read:
    python labs/ch13/healix_charges_summary.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or an import failed, or the input
is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE. Money is compared
as exact decimal.Decimal values; avg_duration is printed, never asserted.
Durations, job counts and partition counts are never asserted; no speed claim.
This application writes no files.
"""
import os
import re
import sys
from decimal import Decimal

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch13-summary"
DATA = os.path.join("data", "healix", "ch11")
INPUTS = {
    "normal": os.path.join(DATA, "visit-charges.csv"),
    "empty": os.path.join(DATA, "visit-charges-empty.csv"),
    "mutation": os.path.join(DATA, "visit-charges-mutation.csv"),
}
EXPECTED_SCHEMA = ("struct<facility_key:string,payer:string,visits:bigint,patients:bigint,gross:decimal(18,2),"
                   "discount:decimal(18,2),net:decimal(19,2),duration_sum:bigint,duration_n:bigint,"
                   "avg_duration:double>")
D = Decimal
G_COLS = ("visits", "patients", "gross", "discount", "net", "duration_sum", "duration_n")
C_COLS = ("visits", "patients", "gross", "discount", "net")
GROUPS_NORMAL = {  # billable visits; (visits, patients, gross, discount, net, duration_sum, duration_n)
    ("HX-BLK", "DVA"): (443, 443, D("53560.00"), D("757.50"), D("52802.50"), 15221, 441),
    ("HX-BLK", "MEDICARE"): (886, 886, D("107007.50"), D("1507.50"), D("105500.00"), 32474, 878),
    ("HX-BLK", "PRIVATE"): (443, 443, D("53501.25"), D("757.50"), D("52743.75"), 10731, 438),
    ("HX-BLK", "SELF"): (443, 443, D("53488.75"), D("757.50"), D("52731.25"), 17280, 437),
    ("HX-CBD", "DVA"): (1329, 847, D("158190.00"), D("2265.00"), D("155925.00"), 42733, 1316),
    ("HX-CBD", "MEDICARE"): (2627, 1686, D("312852.50"), D("4455.00"), D("308397.50"), 80927, 2603),
    ("HX-CBD", "PRIVATE"): (1329, 847, D("158510.00"), D("2265.00"), D("156245.00"), 51576, 1317),
    ("HX-CBD", "SELF"): (1329, 847, D("158126.25"), D("2272.50"), D("155853.75"), 49155, 1311),
    ("HX-PAR", "DVA"): (443, 443, D("53028.75"), D("757.50"), D("52271.25"), 15603, 439),
    ("HX-PAR", "MEDICARE"): (886, 886, D("105887.50"), D("1500.00"), D("104387.50"), 22439, 879),
    ("HX-PAR", "PRIVATE"): (443, 443, D("52866.25"), D("757.50"), D("52108.75"), 22163, 439),
    ("HX-PAR", "SELF"): (443, 443, D("53003.75"), D("757.50"), D("52246.25"), 17726, 438),
}
CLINICS_NORMAL = {  # (visits, patients, gross, discount, net)
    "HX-BLK": (2215, 1835, D("267557.50"), D("3780.00"), D("263777.50")),
    "HX-CBD": (6614, 2502, D("787678.75"), D("11257.50"), D("776421.25")),
    "HX-PAR": (2215, 1835, D("264786.25"), D("3772.50"), D("261013.75")),
}
# Record 7 (the mutation's only change; HX-BLK, MEDICARE, duration 51, gross and net 68.75) leaves the
# billable rows. Its patient P11-0050 still has billable visit V11-07516 at HX-BLK under PRIVATE, so the
# HX-BLK clinic line keeps 1 835 patients (chapter Draft v3 M1; spec v3).
RECORD7_GROUP = (-1, -1, D("-68.75"), D("0"), D("-68.75"), -51, -1)
RECORD7_CLINIC = (-1, 0, D("-68.75"), D("0"), D("-68.75"))
GROUPS = {"normal": GROUPS_NORMAL,
          "mutation": {**GROUPS_NORMAL, ("HX-BLK", "MEDICARE"): tuple(
              a + b for a, b in zip(GROUPS_NORMAL[("HX-BLK", "MEDICARE")], RECORD7_GROUP))}}
CLINICS = {"normal": CLINICS_NORMAL,
           "mutation": {**CLINICS_NORMAL, "HX-BLK": tuple(
               a + b for a, b in zip(CLINICS_NORMAL["HX-BLK"], RECORD7_CLINIC))}}
WEEK_PATIENTS = 2503
GROUP_PATIENTS = {"normal": 8657, "mutation": 8656}

LABELS = [
    ("I1", "define-read", "define the read (the Chapter 11 reader)"),
    ("P1", "cache-split-derive-define", "cache(); split; derive; define the three aggregations; schema (no action)"),
    ("A1", "count-parsed", "parsed.count()"),
    ("A2", "count-quarantine", "quarantine.count()"),
    ("A3", "collect-summary", "summary.collect()"),
    ("A4", "collect-clinics", "clinics.collect()"),
    ("A5", "collect-week", "week.collect() (one row)"),
]
GROUP = {lab: "ch13-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5")
NEEDS = {"B1": ("A1", "A2", "A5"), "G1": ("A3",), "G2": ("A3",), "G3": ("A3",), "G4": ("A3", "A5"),
         "R1": ("A3", "A5"), "R2": ("A3", "A5"), "R3": ("A5",), "R4": ("A2", "A5"), "R5": ("A3", "A4"),
         "E1": ("A3", "A4", "A5"), "M1": ("A3", "A4")}
G_IDS = ("G1", "G2", "G3", "G4")
R_IDS = ("R1", "R2", "R3", "R4", "R5")
CHECK_ORDER = ["V0", "B1", "S1"] + list(G_IDS) + list(R_IDS) + ["E1", "M1", "X1", "X3"]
USAGE = "usage: healix_charges_summary.py [--empty | --mutation] [--pause]"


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


def fmt_table(header, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(header)]
    out = ["  ".join(str(h).ljust(w) for h, w in zip(header, widths))]
    for r in rows:
        out.append("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    return "\n".join(out)


def key_text(key):
    return "%s|%s" % key


def dsum(values):
    """Exact Decimal sum; None (Spark's null) when there is nothing to add or any value is null."""
    values = list(values)
    if not values or any(v is None for v in values):
        return None
    # A non-decimal value (a float sum, Section 13.6 / ex01 n4) is taken at its printed value, exactly.
    return sum((v if isinstance(v, Decimal) else Decimal(repr(v)) for v in values), Decimal("0"))


def judge_g4(week_patients, group_patients_sum, mode):
    """G4: distinct counts do not add -- the week's distinct patients and the sum over groups."""
    if week_patients != WEEK_PATIENTS:
        return "FAIL", "patients=%s expected %d (group patients %s)" % (week_patients, WEEK_PATIENTS,
                                                                       group_patients_sum)
    if group_patients_sum != GROUP_PATIENTS[mode]:
        return "FAIL", "group patients=%s expected %d (week patients %s)" % (group_patients_sum,
                                                                            GROUP_PATIENTS[mode], week_patients)
    return "PASS", "week patients %d; sum of group patients %d" % (week_patients, group_patients_sum)


def judge_e1(summary_rows, clinic_rows, week):
    """E1 (empty): no groups, no clinic lines, A5 rows and counts 0, sums null (fail closed)."""
    if summary_rows:
        return "FAIL", "A3 rows=%d" % len(summary_rows)
    if clinic_rows:
        return "FAIL", "A4 rows=%d" % len(clinic_rows)
    counts = ("rows", "billable", "not_billable", "patients", "duration_n")
    nonzero = [k for k in counts if week.get(k) != 0]
    if nonzero:
        return "FAIL", "A5 counts not 0: %s" % ", ".join("%s=%s" % (k, week.get(k)) for k in nonzero)
    sums = ("gross", "discount", "net", "duration_sum")
    not_null = [k for k in sums if week.get(k) is not None]
    if not_null:
        return "FAIL", "A5 sums not null: %s" % ", ".join("%s=%s" % (k, week[k]) for k in not_null)
    return "PASS", "no groups; no clinic lines; rows 0; counts 0; sums null"


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): the Chapter 11 reader, Chapter 12 derive, this chapter's summary --
    for rel in ("labs/ch13", "labs/ch12", "labs/ch11"):
        where = os.path.abspath(rel)
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from healix_reader import count_records, read_visits, split_visits
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: healix_reader %s\n" % exc.__class__.__name__)
        return 1
    try:
        from derive import derive_columns
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: derive %s\n" % exc.__class__.__name__)
        return 1
    try:
        from summary_colleague import facility_totals, summarise, week_totals
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: summary_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 input count without Spark --------------------------------------------------
    path = INPUTS[mode]
    try:
        n_input = count_records(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("input records (counted without Spark): %d" % n_input)

    import pyspark
    from pyspark.sql import SparkSession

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
        print("mode: %s" % mode)
        settings = [
            ("pyspark", pyspark.__version__),
            ("spark.version", spark.version),
            ("spark.master", sc.master),
            ("spark.sql.session.timeZone", spark.conf.get("spark.sql.session.timeZone")),
            ("spark.sql.ansi.enabled", spark.conf.get("spark.sql.ansi.enabled")),
            ("spark.sql.csv.parser.columnPruning.enabled",
             spark.conf.get("spark.sql.csv.parser.columnPruning.enabled")),
            ("spark.sql.adaptive.enabled", spark.conf.get("spark.sql.adaptive.enabled")),
            ("spark.sql.shuffle.partitions", spark.conf.get("spark.sql.shuffle.partitions")),
            ("applicationId", sc.applicationId),
            ("uiWebUrl", ui_url),
        ]
        for key, value in settings:
            print("setting %s = %s" % (key, value))
        sv = dict(settings)
        v0_bad = []
        if sv["pyspark"] != "4.1.1":
            v0_bad.append("pyspark %s" % sv["pyspark"])
        if sv["spark.master"] != "local[2]":
            v0_bad.append("spark.master %s" % sv["spark.master"])
        if sv["spark.sql.session.timeZone"] != "UTC":
            v0_bad.append("spark.sql.session.timeZone %s" % sv["spark.sql.session.timeZone"])
        for key in ("spark.sql.ansi.enabled", "spark.sql.csv.parser.columnPruning.enabled",
                    "spark.sql.adaptive.enabled"):
            if str(sv[key]).lower() != "true":
                v0_bad.append("%s %s" % (key, sv[key]))
        if str(sv["spark.sql.shuffle.partitions"]) != "200":
            v0_bad.append("spark.sql.shuffle.partitions %s" % sv["spark.sql.shuffle.partitions"])
        if v0_bad:
            checks.put("V0", "FAIL", "; ".join(v0_bad))
        else:
            checks.put("V0", "PASS", "4.1.1, local[2], UTC, ansi true, csv column pruning true, AQE true, 200")

        ran, failed = set(), []
        stopped = None

        def act(label, fn):
            """Run one labelled action. On an exception: ACTION FAILED, and no further action."""
            sc.setJobGroup(GROUP[label], DESC[label])
            ran.add(label)
            try:
                return True, fn()
            except Exception as exc:  # the class is printed; the checks report it
                failed.append(label)
                print("ACTION FAILED %s: %s" % (label, exc.__class__.__name__))
                detail = [ln.strip() for ln in str(exc).splitlines() if ln.strip()]
                hits = [ln for ln in detail if re.search(r"\[[A-Z_]+(\.[A-Z_]+)*\]", ln)]
                print("action error detail: %s" % ((hits or detail or ["-"])[0][:300]))
                classes = []
                for name in re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(exc)):
                    if name not in classes:
                        classes.append(name)
                print("action error classes: %s" % (", ".join(classes) or "-"))
                chain, t = [], getattr(exc, "_origin", None) or getattr(exc, "java_exception", None)
                while t is not None and len(chain) < 6:  # the Java exception and its causes (recorded only)
                    try:
                        chain.append(t.getClass().getName())
                        t = t.getCause()
                    except Exception:
                        break
                print("action java classes: %s" % (" <- ".join(chain) or "-"))
                return False, None

        a1 = a2 = None
        summary_rows = clinic_rows = week = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the read ------------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            parsed = read_visits(spark, path)

            # S6 P1 cache, split, derive, define the three aggregations, schema (no action) -------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            parsed.cache()
            p1_error = None
            try:
                clean, quarantine = split_visits(parsed)
                derived = derive_columns(clean)
                summary = summarise(derived)
                clinics = facility_totals(derived)
                week_df = week_totals(derived)
            except Exception as exc:
                p1_error = exc.__class__.__name__
            if p1_error:
                print("P1 FAILED: %s" % p1_error)
                checks.put("S1", "FAIL", "P1 raised %s" % p1_error)
                stopped = "stopped in P1"
            else:
                found_schema = summary.schema.simpleString()
                if found_schema != EXPECTED_SCHEMA:
                    checks.put("S1", "FAIL", "schema %s" % found_schema)
                else:
                    checks.put("S1", "PASS")

                # S7 A1, A2; S8 A3, A4, A5 ---------------------------------------------
                ok, a1 = act("A1", lambda: parsed.count())
                if ok:
                    ok, a2 = act("A2", lambda: quarantine.count())
                if ok:
                    ok, rows = act("A3", lambda: summary.collect())
                    if ok:
                        summary_rows = [r.asDict() for r in rows]
                if ok:
                    ok, rows = act("A4", lambda: clinics.collect())
                    if ok:
                        clinic_rows = [r.asDict() for r in rows]
                if ok:
                    ok, rows = act("A5", lambda: week_df.collect())
                    if ok:
                        week = rows[0].asDict()
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if summary_rows is not None:
            print("SUMMARY (%d groups, billable visits)" % len(summary_rows))
            print("  %-18s %6s %8s %11s %9s %11s %8s %6s %s" % ("key", "visits", "patients", "gross", "discount",
                                                               "net", "dur_sum", "dur_n", "avg (printed only)"))
            for r in sorted(summary_rows, key=lambda r: (str(r["facility_key"]), str(r["payer"]))):
                avg = "-" if r["avg_duration"] is None else "%.2f" % r["avg_duration"]
                print("  %-18s %6d %8d %11s %9s %11s %8s %6d avg %s"
                      % ("%r %s" % (r["facility_key"], r["payer"]), r["visits"], r["patients"], r["gross"],
                         r["discount"], r["net"], r["duration_sum"], r["duration_n"], avg))
        if clinic_rows is not None:
            print("CLINICS " + " | ".join(
                "%s %d visits %d patients gross=%s discount=%s net=%s"
                % (r["facility_key"], r["visits"], r["patients"], r["gross"], r["discount"], r["net"])
                for r in sorted(clinic_rows, key=lambda r: str(r["facility_key"]))))
        if week is not None:
            print("WEEK rows=%d billable=%d not_billable=%d gross=%s discount=%s net=%s patients=%d "
                  "duration=%s/%d" % (week["rows"], week["billable"], week["not_billable"], week["gross"],
                                      week["discount"], week["net"], week["patients"], week["duration_sum"],
                                      week["duration_n"]))

        # S9 census (status tracker; no new Spark work) ------------------------------------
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
            elif lab in failed:
                outcome = "FAILED"
            else:
                outcome = "OBSERVED" if infos else "INCONCLUSIVE"
            rows.append((lab, len(infos), ",".join(str(j) for j, _ in infos) or "-",
                         ",".join(s for _, s in infos) or "-", outcome))
        rows.append(("(no group)", len(no_group_infos), ",".join(str(j) for j, _ in no_group_infos) or "-",
                     ",".join(s for _, s in no_group_infos) or "-", "-"))
        print("execution table:")
        print(fmt_table(("label", "jobs recorded", "job_ids", "status", "outcome"), rows))

        # Checks B1, G1-G4, R1-R5, E1, M1 -------------------------------------------------------
        def gate(cid):
            """FAIL if a needed action failed; SKIPPED if a needed action did not run; else True."""
            need = NEEDS[cid]
            for lab in need:
                if lab in failed:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                    return False
            if stopped in ("stopped in P1", "stopped at V0"):
                checks.put(cid, "SKIPPED", stopped)
                return False
            for lab in need:
                if lab not in ran:
                    checks.put(cid, "SKIPPED", "stopped after failed action %s" % failed[0])
                    return False
            return True

        if week is not None and a2 is not None:
            print("RECONCILIATION %d = %d + %d + %d" % (n_input, week["billable"], week["not_billable"], a2))
        if gate("B1"):
            if a1 != n_input:
                checks.put("B1", "FAIL", "read=%d input=%d" % (a1, n_input))
            elif n_input != week["rows"] + a2:
                checks.put("B1", "FAIL", "%d != %d + %d" % (n_input, week["rows"], a2))
            else:
                checks.put("B1", "PASS", "%d = %d + %d" % (n_input, week["rows"], a2))

        groups = {}
        dup = []
        for r in summary_rows or []:
            k = (r["facility_key"], r["payer"])
            if k in groups:
                dup.append(k)
            groups[k] = r
        for cid in G_IDS:
            if mode == "empty":
                checks.put(cid, "SKIPPED", "empty mode: E1 instead")
                continue
            if not gate(cid):
                continue
            expected = GROUPS[mode]
            if cid == "G1":
                if len(summary_rows) != len(expected):
                    checks.put(cid, "FAIL", "keys=%d expected %d" % (len(summary_rows), len(expected)))
                elif [k for k in groups if k not in expected]:
                    checks.put(cid, "FAIL", "unexpected key %s" % key_text(sorted(
                        (k for k in groups if k not in expected), key=str)[0]))
                elif dup:
                    checks.put(cid, "FAIL", "duplicate key %s" % key_text(dup[0]))
                else:
                    checks.put(cid, "PASS", "12 keys (3 clinics x 4 payers), each once")
            elif cid in ("G2", "G3"):
                cols = ("patients",) if cid == "G3" else ("visits", "gross", "discount", "net", "duration_sum",
                                                          "duration_n")
                problem = None
                for k in sorted(expected):
                    if k not in groups:
                        problem = "%s missing" % key_text(k)
                        break
                    for col in cols:
                        want = expected[k][G_COLS.index(col)]
                        if groups[k][col] != want:
                            problem = "%s %s=%s expected %s" % (key_text(k), col, groups[k][col], want)
                            break
                    if problem:
                        break
                checks.put(cid, *(("FAIL", problem) if problem else
                                  ("PASS", "12 groups equal the %s table (%s)" % (mode, ", ".join(cols)))))
            else:
                checks.put(cid, *judge_g4(week["patients"], sum(r["patients"] for r in summary_rows), mode))

        for cid in R_IDS:
            if not gate(cid):
                continue
            if cid == "R1":
                got = sum(r["visits"] for r in summary_rows)
                if mode == "empty" and (summary_rows or week["billable"] != 0):
                    checks.put(cid, "FAIL", "empty: groups=%d billable=%d" % (len(summary_rows), week["billable"]))
                elif got != week["billable"]:
                    checks.put(cid, "FAIL", "%d != %d" % (got, week["billable"]))
                else:
                    checks.put(cid, "PASS", "sum of group visits %d = billable %d" % (got, week["billable"]))
            elif cid == "R2":
                problem = None
                if mode == "empty":
                    if summary_rows:
                        problem = "empty: groups=%d" % len(summary_rows)
                    elif any(week[c] is not None for c in ("gross", "discount", "net")):
                        problem = "empty: week sums not null"
                else:
                    for col in ("gross", "discount", "net"):
                        got = dsum(r[col] for r in summary_rows)
                        if got is None or week[col] is None or got != week[col]:
                            problem = "%s groups=%s week=%s" % (col, got, week[col])
                            break
                checks.put(cid, *(("FAIL", problem) if problem else
                                  ("PASS", "no groups; week sums null" if mode == "empty" else
                                   "sums of group gross, discount, net = the week's, exactly")))
            elif cid == "R3":
                if week["rows"] != week["billable"] + week["not_billable"]:
                    checks.put(cid, "FAIL", "%d != %d + %d" % (week["rows"], week["billable"], week["not_billable"]))
                else:
                    checks.put(cid, "PASS", "%d = %d + %d" % (week["rows"], week["billable"], week["not_billable"]))
            elif cid == "R4":
                total = week["billable"] + week["not_billable"] + a2
                if n_input != total:
                    checks.put(cid, "FAIL", "%d != %d + %d + %d" % (n_input, week["billable"], week["not_billable"], a2))
                else:
                    checks.put(cid, "PASS", "%d = %d + %d + %d" % (n_input, week["billable"], week["not_billable"], a2))
            else:
                checks.put(cid, *judge_r5(summary_rows, clinic_rows, mode))

        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            checks.put("E1", *judge_e1(summary_rows, clinic_rows, week))
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            checks.put("M1", *judge_m1(groups, summary_rows, clinic_rows))

        # X1, X3 execution observations (Chapter 5 semantics) ---------------------------------
        if stopped is not None:
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", stopped)
        elif mode == "mutation":
            for cid in ("X1", "X3"):
                checks.put(cid, "SKIPPED", "mutation mode")
        else:
            if census["P1"]:
                checks.put("X1", "FAIL", "plan_jobs=%d (jobs %s)"
                           % (len(census["P1"]), ",".join(str(j) for j, _ in census["P1"])))
            else:
                checks.put("X1", "INCONCLUSIVE", "plan_jobs=0; no job recorded is not proof of zero jobs")
            if mode == "normal":
                seen, dupj, bad, silent = {}, [], [], []
                for lab, _, _ in LABELS:
                    for jid, _status in census[lab]:
                        if jid in seen:
                            dupj.append(jid)
                        seen[jid] = lab
                for lab in ACTION_LABELS:
                    if lab not in ran:
                        continue
                    if not census[lab]:
                        silent.append(lab)
                    for jid, status in census[lab]:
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

        # S9 summary, pause and exit ----------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            business = ["V0", "B1"] + list(G_IDS) if mode == "normal" else ["V0", "B1", "E1"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if checks.status("S1") == "PASS":
                print("SCHEMA OK")
            if all(checks.status(c) == "PASS" for c in R_IDS):
                print("RECONCILED OK")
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


def judge_r5(summary_rows, clinic_rows, mode):
    """R5: a second grain agrees -- A4 per clinic = the sum of A3's rows for that clinic (and the table)."""
    by_clinic = {}
    for r in summary_rows:
        by_clinic.setdefault(r["facility_key"], []).append(r)
    a4 = {r["facility_key"]: r for r in clinic_rows}
    for clinic in sorted(a4, key=str):
        for col in ("visits", "gross", "discount", "net"):
            parts = [r[col] for r in by_clinic.get(clinic, [])]
            groups_sum = sum(parts) if col == "visits" else dsum(parts)
            if a4[clinic][col] != groups_sum:
                return "FAIL", "%s %s clinics=%s groups=%s" % (clinic, col, a4[clinic][col], groups_sum)
    if set(a4) != set(by_clinic):
        return "FAIL", "clinic keys differ: clinics=%s groups=%s" % (sorted(a4, key=str), sorted(by_clinic, key=str))
    if mode != "empty":
        expected = CLINICS[mode]
        if set(a4) != set(expected):
            return "FAIL", "clinic keys=%s expected %s" % (sorted(a4, key=str), sorted(expected))
        for clinic in sorted(expected):
            for col in ("visits", "gross", "discount", "net"):
                want = expected[clinic][C_COLS.index(col)]
                if a4[clinic][col] != want:
                    return "FAIL", "%s %s=%s expected %s" % (clinic, col, a4[clinic][col], want)
    return "PASS", ("no clinic lines and no groups" if mode == "empty" else
                    "3 clinic lines = sums of their groups = the %s table (visits, gross, discount, net)" % mode)


def judge_m1(groups, summary_rows, clinic_rows):
    """M1: only HX-BLK / MEDICARE and HX-BLK's clinic line differ from normal, by record 7 exactly."""
    for k, want_normal in sorted(GROUPS_NORMAL.items()):
        if k not in groups:
            return "FAIL", "%s missing" % key_text(k)
        got = tuple(groups[k][c] for c in G_COLS)
        want = tuple(a + b for a, b in zip(want_normal, RECORD7_GROUP)) if k == ("HX-BLK", "MEDICARE") else want_normal
        if got != want:
            return "FAIL", "%s differs from normal %s: %s" % (key_text(k), "minus record 7" if k == (
                "HX-BLK", "MEDICARE") else "(unchanged expected)", ", ".join(map(str, got)))
    if len(summary_rows) != len(GROUPS_NORMAL):
        return "FAIL", "groups=%d expected %d" % (len(summary_rows), len(GROUPS_NORMAL))
    a4 = {r["facility_key"]: r for r in clinic_rows}
    for clinic, want_normal in sorted(CLINICS_NORMAL.items()):
        if clinic not in a4:
            return "FAIL", "clinic %s missing" % clinic
        got = tuple(a4[clinic][c] for c in C_COLS)
        want = tuple(a + b for a, b in zip(want_normal, RECORD7_CLINIC)) if clinic == "HX-BLK" else want_normal
        if got != want:
            return "FAIL", "clinic %s: %s expected %s" % (clinic, ", ".join(map(str, got)), ", ".join(map(str, want)))
    return "PASS", ("HX-BLK|MEDICARE 886 -> 885 visits and patients, -68.75, -51/-1; HX-BLK clinic -1 visit, "
                    "patients unchanged at 1835, -68.75; nothing else moved")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
