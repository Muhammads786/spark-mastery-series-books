"""Healix Chapter 18: one report, two languages, the same rows.

Exercise b1-hx-ch18-ex01 (spec v1), chapter Draft v2 Section 18.4.2 (S1-S10).
Wave 2 session S04 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module
labs/ch18/parity.py and your Chapter 17 module labs/ch17/documents.py after the
arguments are read:
    python labs/ch18/healix_parity.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or an import failed, or the input
is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE. Money is compared as
Decimal, dates as date values, counts as integers; nothing is compared as a formatted
string. Durations, job counts and partition counts are never asserted; no speed claim.
This application writes no files.
"""
import os
import re
import sys
from datetime import date
from decimal import Decimal

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch18-parity"
DATA = os.path.join("data", "healix", "ch17")
INPUTS = {
    "normal": os.path.join(DATA, "visit-documents.jsonl"),
    "empty": os.path.join(DATA, "visit-documents-empty.jsonl"),
    "mutation": os.path.join(DATA, "visit-documents-mutation.jsonl"),
}
FIRST = date(2026, 5, 4)
LAST = date(2026, 5, 10)
EXPECTED_REPORT = ("struct<facility_code:string,visit_date:date,visits:bigint,cancelled:bigint,lines:bigint,"
                   "billed:decimal(19,2),quarantined:bigint>")
REPORT = {  # (facility_code, visit_date) -> (visits, cancelled, lines, billed, quarantined)
    ("HX-BLK", "2026-05-04"): (72, 3, 177, "11056.55", 0),
    ("HX-BLK", "2026-05-05"): (71, 4, 174, "11146.05", 0),
    ("HX-BLK", "2026-05-06"): (71, 4, 172, "11376.20", 0),
    ("HX-BLK", "2026-05-07"): (72, 3, 177, "11385.25", 0),
    ("HX-BLK", "2026-05-08"): (71, 4, 173, "10950.30", 1),
    ("HX-BLK", "2026-05-09"): (71, 4, 175, "11477.90", 0),
    ("HX-BLK", "2026-05-10"): (73, 3, 178, "11618.25", 1),
    ("HX-CBD", "2026-05-04"): (73, 3, 179, "11892.90", 0),
    ("HX-CBD", "2026-05-05"): (72, 3, 177, "11166.80", 0),
    ("HX-CBD", "2026-05-06"): (71, 4, 175, "11151.95", 1),
    ("HX-CBD", "2026-05-07"): (71, 4, 173, "11342.10", 0),
    ("HX-CBD", "2026-05-08"): (72, 3, 177, "11348.00", 0),
    ("HX-CBD", "2026-05-09"): (71, 4, 174, "10944.80", 1),
    ("HX-CBD", "2026-05-10"): (71, 4, 172, "11265.25", 0),
    ("HX-PAR", "2026-05-04"): (71, 4, 173, "12313.40", 0),
    ("HX-PAR", "2026-05-05"): (72, 4, 176, "12794.95", 1),
    ("HX-PAR", "2026-05-06"): (72, 3, 177, "12477.65", 0),
    ("HX-PAR", "2026-05-07"): (71, 4, 172, "12003.95", 1),
    ("HX-PAR", "2026-05-08"): (71, 4, 174, "12481.25", 0),
    ("HX-PAR", "2026-05-09"): (72, 3, 177, "12560.00", 0),
    ("HX-PAR", "2026-05-10"): (71, 3, 176, "12231.30", 0),
}
REPORT_VALUES = ("visits", "cancelled", "lines", "billed", "quarantined")
QUARANTINE_DAYS = {"normal": {("HX-BLK", "2026-05-08"), ("HX-BLK", "2026-05-10"), ("HX-CBD", "2026-05-06"),
                              ("HX-CBD", "2026-05-09"), ("HX-PAR", "2026-05-05"), ("HX-PAR", "2026-05-07")},
                   "empty": set()}
QUARANTINE_DAYS["mutation"] = QUARANTINE_DAYS["normal"]
TOTALS = {"normal": (3678, Decimal("244984.80")), "mutation": (3679, Decimal("245070.30")),
          "empty": (0, Decimal("0"))}
MUTATION_REPORT = {("HX-BLK", "2026-05-04"): (72, 3, 178, "11142.05", 0)}
LABELS = [
    ("I1", "define-documents", "define the documents read"),
    ("P1", "plan", "cache; both reports; the comparison; schemas"),
    ("A1", "count-raw", "raw.count()"),
    ("A2", "collect-report-df", "df_rep.collect()"),
    ("A3", "count-report-sql", "sql_rep.count() (REPORT_SQL with :first, :last)"),
    ("A4", "count-missing", "missing.count(): df_rep.exceptAll(sql_rep)"),
    ("A5", "count-extra", "extra.count(): sql_rep.exceptAll(df_rep)"),
    ("A6", "collect-differences", "the first three missing and extra rows, collected (only on a difference)"),
]
GROUP = {lab: "ch18-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6")
NEEDS = {"B1": ("A1",), "N1": ("A2",), "W1": ("A2",), "W2": ("A2",), "Y1": ("A2", "A3", "A4", "A5"),
         "R1": ("A1", "A2"), "R2": ("A2",), "E1": ("A1", "A2", "A3"), "M1": ("A2",)}
CHECK_ORDER = ["V0", "B1", "S1", "S2", "N1", "W1", "W2", "Y1", "R1", "R2", "E1", "M1", "X1", "X3"]
USAGE = "usage: healix_parity.py [--empty | --mutation] [--pause]"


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


# S3 Input count without Spark ---------------------------------------------------
def count_lines(path):
    """The number of newline-terminated lines (one JSON document each; no header; as Chapter 17 S3), without Spark."""
    with open(path, "rb") as fh:
        return fh.read().count(b"\n")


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


def show(v):
    return str(v)


def want_row(values):
    v, c, n, b, q = values
    return (v, c, n, Decimal(b), q)


def judge_report(rows, expected):
    """First difference of a collected report from an expected table, in key order; None when equal."""
    by_key = {(str(r["facility_code"]), str(r["visit_date"])): r for r in rows}
    for k in sorted(expected):
        r = by_key.get(k)
        if r is None:
            return "%s %s missing" % k
        want = want_row(expected[k])
        for i, col in enumerate(REPORT_VALUES):
            if r[col] != want[i]:
                return "%s %s %s=%s expected %s" % (k[0], k[1], col, show(r[col]), want[i])
    extra = sorted(k for k in by_key if k not in expected)
    if extra:
        return "unexpected key %s %s" % extra[0]
    return None


def row_text(row):
    """A collected row as space-separated values, in its own column order (None for a null)."""
    return " ".join(show(v) for v in tuple(row))


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): this chapter's module and the Chapter 17 reader ---------
    for where in (os.path.abspath("labs/ch17"), os.path.abspath("labs/ch18")):
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from parity_colleague import REPORT_SQL, compare, report_df, report_sql, schema_diff
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: parity_colleague %s\n" % exc.__class__.__name__)
        return 1
    try:
        from documents import read_documents
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: documents %s\n" % exc.__class__.__name__)
        return 1

    # S3 input count without Spark ---------------------------------------------------
    path = INPUTS[mode]
    try:
        n_input = count_lines(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("input documents (lines counted without Spark): %d" % n_input)
    print("reporting week: %s .. %s (inclusive; passed to SQL as :first, :last)" % (FIRST, LAST))
    print("REPORT_SQL markers: %s" % ", ".join(sorted(set(re.findall(r"(?<!:):([a-z_]+)", REPORT_SQL)))))

    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    # S4 Session and settings (the settings block as Chapter 13) -------------------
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
        print("input: %s" % path)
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

        a1 = a2 = a3 = a4 = a5 = None
        a6m = a6e = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the read -----------------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            raw = read_documents(spark, path)

            # S6 P1 cache, both reports, the comparison, schemas (no action) ---------------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            p1_error = None
            try:
                raw.cache()
                df_rep = report_df(raw, FIRST, LAST)
                sql_rep = report_sql(spark, raw, FIRST, LAST)
                missing, extra = compare(df_rep, sql_rep)
                s1 = df_rep.schema.simpleString()
                s2 = schema_diff(df_rep, sql_rep)
            except Exception as exc:
                p1_error = exc
            if p1_error is not None:
                print("P1 FAILED: %s" % p1_error.__class__.__name__)
                found = re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(p1_error))
                print("P1 error classes: %s" % (", ".join(dict.fromkeys(found)) or "-"))
                for cid in ("S1", "S2"):
                    checks.put(cid, "FAIL", "P1 raised %s" % p1_error.__class__.__name__)
                stopped = "stopped in P1"
            else:
                checks.put("S1", *(("PASS", "") if s1 == EXPECTED_REPORT else ("FAIL", "schema %s" % s1)))
                if not s2:
                    checks.put("S2", "PASS", "same columns, same types, same order")
                elif s2[0][0] == "columns":
                    checks.put("S2", "FAIL", "columns sql=%d df=%d" % (s2[0][2], s2[0][1]))
                else:
                    checks.put("S2", "FAIL", "column %d sql=%s df=%s" % (s2[0][0], s2[0][2], s2[0][1]))

                # S7 A1, A2; S8 A3, A4, A5; S9 A6 ------------------------------------------
                ok, a1 = act("A1", lambda: raw.count())
                if ok:
                    ok, rows = act("A2", lambda: df_rep.collect())
                    if ok:
                        a2 = [r.asDict() for r in rows]
                if ok:
                    ok, a3 = act("A3", lambda: sql_rep.count())
                if ok:
                    ok, a4 = act("A4", lambda: missing.count())
                if ok:
                    ok, a5 = act("A5", lambda: extra.count())
                if ok and (a4 or a5):
                    ok, rows = act("A6", lambda: (missing.orderBy("facility_code", "visit_date").limit(3).collect(),
                                                  extra.orderBy("facility_code", "visit_date").limit(3).collect()))
                    if ok:
                        a6m, a6e = rows
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if a1 is not None:
            print("DOCUMENTS %d" % a1)
        if a2 is not None:
            print("REPORT DATAFRAME %d rows" % len(a2))
            for r in sorted(a2, key=lambda r: (str(r["facility_code"]), str(r["visit_date"]))):
                print("  %s  %s  %s  %s  %s  %s  %s" % tuple(show(r[c]) for c in ("facility_code", "visit_date")
                                                            + REPORT_VALUES))
            print("TOTAL visits=%d cancelled=%d lines=%d billed=%s quarantined=%d" % (
                sum(r["visits"] or 0 for r in a2), sum(r["cancelled"] or 0 for r in a2),
                sum(r["lines"] or 0 for r in a2),
                sum((r["billed"] for r in a2 if r["billed"] is not None), Decimal("0.00")),
                sum(r["quarantined"] or 0 for r in a2)))
        if a3 is not None:
            print("REPORT SQL %d rows" % a3)
        if a4 is not None and a5 is not None:
            print("PARITY missing=%d extra=%d" % (a4, a5))
        for r in a6m or []:
            print("MISSING %s" % row_text(r))
        for r in a6e or []:
            print("EXTRA %s" % row_text(r))

        # S10 census (status tracker; no new Spark work) ------------------------------------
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

        # Checks --------------------------------------------------------------------------
        def gate(cid):
            """FAIL if a needed action failed; SKIPPED if a needed action did not run; else True."""
            need = NEEDS[cid]
            for lab in need:
                if lab in failed:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                    return False
            for lab in need:
                if lab not in ran:
                    checks.put(cid, "SKIPPED", stopped or "%s not run" % lab)
                    return False
            return True

        if gate("B1"):
            checks.put("B1", *(("PASS", "read %d = file %d" % (a1, n_input)) if a1 == n_input else
                               ("FAIL", "read=%d file=%d" % (a1, n_input))))
        if gate("N1"):
            why = None
            for r in sorted(a2, key=lambda r: (str(r["facility_code"]), str(r["visit_date"]))):
                key = (str(r["facility_code"]), str(r["visit_date"]))
                nulls = [c for c in ("facility_code", "visit_date") + REPORT_VALUES if r[c] is None]
                if nulls:
                    why = "%s %s %s=None" % (key[0], key[1], nulls[0])
                    break
                want = 1 if key in QUARANTINE_DAYS[mode] else 0
                if r["quarantined"] != want:
                    why = "%s %s quarantined=%s expected %d" % (key[0], key[1], show(r["quarantined"]), want)
                    break
            checks.put("N1", *(("FAIL", why) if why else
                               ("PASS", "no null; quarantined 1 on %d clinic-days, 0 elsewhere"
                                % len(QUARANTINE_DAYS[mode]))))
        if mode != "normal":
            for cid in ("W1", "W2"):
                checks.put(cid, "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
        else:
            if gate("W1"):
                keys = [(str(r["facility_code"]), str(r["visit_date"])) for r in a2]
                dup = sorted(k for k in set(keys) if keys.count(k) > 1)
                unexpected = sorted(k for k in set(keys) if k not in REPORT)
                if len(keys) != len(REPORT):
                    checks.put("W1", "FAIL", "keys=%d expected %d" % (len(keys), len(REPORT)))
                elif unexpected:
                    checks.put("W1", "FAIL", "unexpected key %s %s" % unexpected[0])
                elif dup:
                    checks.put("W1", "FAIL", "duplicate key %s %s" % dup[0])
                else:
                    checks.put("W1", "PASS", "21 keys (3 clinics x 4-10 May), each once")
            if gate("W2"):
                present = {(str(r["facility_code"]), str(r["visit_date"])) for r in a2}
                why = judge_report(a2, {k: v for k, v in REPORT.items() if k in present})
                checks.put("W2", *(("FAIL", why) if why else
                                   ("PASS", "%d rows' five values equal the table" % len(a2))))
        if gate("Y1"):
            if a4 != 0 or a5 != 0:
                checks.put("Y1", "FAIL", "missing=%d extra=%d" % (a4, a5))
            elif a3 != len(a2):
                checks.put("Y1", "FAIL", "sql rows=%d df rows=%d" % (a3, len(a2)))
            else:
                checks.put("Y1", "PASS", "missing=0 extra=0; sql rows %d = df rows %d" % (a3, len(a2)))
        if gate("R1"):
            sv = sum(r["visits"] or 0 for r in a2)
            sq = sum(r["quarantined"] or 0 for r in a2)
            checks.put("R1", *(("PASS", "visits %d + quarantined %d = documents %d" % (sv, sq, a1)) if sv + sq == a1
                               else ("FAIL", "visits=%d + quarantined=%d != documents=%d" % (sv, sq, a1))))
        if gate("R2"):
            sl = sum(r["lines"] or 0 for r in a2)
            sb = sum((r["billed"] for r in a2 if r["billed"] is not None), Decimal("0"))
            wl, wb = TOTALS[mode]
            if sl != wl:
                checks.put("R2", "FAIL", "lines sum=%d expected %d" % (sl, wl))
            elif sb != wb:
                checks.put("R2", "FAIL", "billed sum=%s expected %s" % (sb, wb))
            else:
                checks.put("R2", "PASS", "lines %d, billed %s" % (sl, sb))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            nonzero = [(k, v) for k, v in (("A1", a1), ("A3", a3)) if v != 0]
            if nonzero:
                checks.put("E1", "FAIL", ", ".join("%s=%d" % kv for kv in nonzero))
            elif a2:
                checks.put("E1", "FAIL", "A2 rows=%d" % len(a2))
            else:
                checks.put("E1", "PASS", "A1 and A3 are 0; A2 has no rows")
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            want_table = dict(REPORT)
            want_table.update(MUTATION_REPORT)
            why = judge_report(a2, want_table)
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "the normal table except HX-BLK 2026-05-04 72/3/178/11142.05/0")))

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

        # S10 summary, pause and exit ---------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            business = ["V0", "B1", "N1"] + (["W1", "W2", "Y1"] if mode == "normal" else ["Y1", "E1"])
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("S1", "S2")):
                print("SCHEMA OK")
            if mode != "mutation" and all(checks.status(c) == "PASS" for c in ("R1", "R2")):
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
