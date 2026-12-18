"""Healix Chapter 17: one document per visit, and the cancelled visits that must not vanish.

Exercise b1-hx-ch17-ex01 (spec v2), chapter Draft v2 Section 17.4.2 (S1-S11).
Wave 2 session S04 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your module
labs/ch17/documents.py after the arguments are read:
    python labs/ch17/healix_documents.py [--empty | --mutation] [--pause]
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
APP_NAME = "healix-ch17-documents"
DATA = os.path.join("data", "healix", "ch17")
INPUTS = {
    "normal": os.path.join(DATA, "visit-documents.jsonl"),
    "empty": os.path.join(DATA, "visit-documents-empty.jsonl"),
    "mutation": os.path.join(DATA, "visit-documents-mutation.jsonl"),
}
EXPECTED_VISITS = ("struct<visit_id:string,facility_code:string,visit_date:date,status:string,patient_id:string,"
                   "postcode:string,item_count:int>")
EXPECTED_LINES = ("struct<visit_id:string,facility_code:string,visit_date:date,line_no:int,service_code:string,"
                  "qty:int,unit_fee:decimal(7,2),line_amount:decimal(9,2)>")
EXPECTED_DAILY = ("struct<facility_code:string,visit_date:date,visits:bigint,cancelled:bigint,lines:bigint,"
                  "billed:decimal(19,2)>")
EXPECTED_QUARANTINE = "struct<visit_id:string,reason:string>"
QUARANTINE = {"V17-9001": "missing_items", "V17-9002": "missing_items", "V17-9003": "completed_without_items",
              "V17-9004": "cancelled_with_items", "V17-9005": "item_missing_fee", "V17-9006": "item_missing_fee"}
CANCELLED = {"normal": 75, "mutation": 75, "empty": 0}
BILLED = {"normal": Decimal("244984.80"), "mutation": Decimal("245070.30"), "empty": Decimal("0")}
NAMED = {  # visit_id -> (facility_code, visit_date, status, patient_id, postcode, item_count,
           #              [(line_no, service_code, qty, line_amount), ...])
    "V17-0001": ("HX-BLK", "2026-05-04", "completed", "P17-0008", "2148", 4,
                 [(1, "ECG", 1, "48.25"), (2, "DRESS", 1, "31.75"), (3, "VACC", 1, "22.40"), (4, "CONS-STD", 1, "85.50")]),
    "V17-0006": ("HX-PAR", "2026-05-09", "completed", "P17-0043", "2150", 3,
                 [(1, "ECG", 1, "48.25"), (2, "DRESS", 2, "63.50"), (3, "VACC", 1, "22.40")]),
    "V17-0020": ("HX-CBD", "2026-05-09", "cancelled", "P17-0141", "2000", 0, []),
    "V17-0025": ("HX-BLK", "2026-05-07", "completed", "P17-0176", "2148", 4,
                 [(1, "CONS-LONG", 1, "142.00"), (2, "ECG", 1, "48.25"), (3, "DRESS", 1, "31.75"),
                  (4, "VACC", 1, "22.40")]),
    "V17-0778": ("HX-BLK", "2026-05-04", "completed", "P17-0047", "2148", 3,
                 [(1, "VACC", 1, "22.40"), (2, "CONS-STD", 1, "85.50"), (3, "CONS-LONG", 1, "142.00")]),
    "V17-9007": ("HX-CBD", "2026-05-04", "completed", "P17-0907", "2000", 2,
                 [(1, "CONS-LONG", 1, "142.00"), (2, "VACC", 2, "44.80")]),
    "V17-9008": ("HX-BLK", "2026-05-10", "completed", "P17-0908", "2148", 1, [(1, "CONS-STD", 1, "85.50")]),
}
VISIT_COLS = ("facility_code", "visit_date", "status", "patient_id", "postcode", "item_count")
DAILY = {  # (facility_code, visit_date) -> (visits, cancelled, lines, billed)
    ("HX-BLK", "2026-05-04"): (72, 3, 177, "11056.55"),
    ("HX-BLK", "2026-05-05"): (71, 4, 174, "11146.05"),
    ("HX-BLK", "2026-05-06"): (71, 4, 172, "11376.20"),
    ("HX-BLK", "2026-05-07"): (72, 3, 177, "11385.25"),
    ("HX-BLK", "2026-05-08"): (71, 4, 173, "10950.30"),
    ("HX-BLK", "2026-05-09"): (71, 4, 175, "11477.90"),
    ("HX-BLK", "2026-05-10"): (73, 3, 178, "11618.25"),
    ("HX-CBD", "2026-05-04"): (73, 3, 179, "11892.90"),
    ("HX-CBD", "2026-05-05"): (72, 3, 177, "11166.80"),
    ("HX-CBD", "2026-05-06"): (71, 4, 175, "11151.95"),
    ("HX-CBD", "2026-05-07"): (71, 4, 173, "11342.10"),
    ("HX-CBD", "2026-05-08"): (72, 3, 177, "11348.00"),
    ("HX-CBD", "2026-05-09"): (71, 4, 174, "10944.80"),
    ("HX-CBD", "2026-05-10"): (71, 4, 172, "11265.25"),
    ("HX-PAR", "2026-05-04"): (71, 4, 173, "12313.40"),
    ("HX-PAR", "2026-05-05"): (72, 4, 176, "12794.95"),
    ("HX-PAR", "2026-05-06"): (72, 3, 177, "12477.65"),
    ("HX-PAR", "2026-05-07"): (71, 4, 172, "12003.95"),
    ("HX-PAR", "2026-05-08"): (71, 4, 174, "12481.25"),
    ("HX-PAR", "2026-05-09"): (72, 3, 177, "12560.00"),
    ("HX-PAR", "2026-05-10"): (71, 3, 176, "12231.30"),
}
DAILY_COLS = ("visits", "cancelled", "lines", "billed")
MUTATION_DAILY = {("HX-BLK", "2026-05-04"): (72, 3, 178, "11142.05")}
MUTATION_LINES = (3679, Decimal("245070.30"))
MUTATION_DUPLICATE = [("V17-0778", 2, 2)]
LABELS = [
    ("I1", "define-documents", "define the documents read"),
    ("P1", "plan", "cache; quarantine; visits; lines; daily; schemas"),
    ("A1", "count-raw", "raw.count()"),
    ("A2", "collect-quarantine", "quarantine.collect()"),
    ("A3", "count-visits", "v.count()"),
    ("A4", "visit-counts", "count(*), count(item_count), empty lists, cancelled, sum(item_count)"),
    ("A5", "line-totals", "count(*), sum(line_amount) of the lines"),
    ("A6", "duplicate-line-keys", "lines grouped by (visit_id, line_no) with count > 1, collected"),
    ("A7", "collect-named", "the named visits and their lines, collected"),
    ("A8", "collect-daily", "per_day.collect()"),
]
GROUP = {lab: "ch17-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8")
NEEDS = {"B1": ("A1",), "Q1": ("A2",), "N1": ("A4",), "K1": ("A6",), "J1": ("A7",), "W1": ("A8",), "W2": ("A8",),
         "R1": ("A1", "A2", "A3"), "R2": ("A4", "A5", "A8"), "R3": ("A3", "A4", "A8"),
         "E1": ("A1", "A2", "A3", "A5", "A6", "A7", "A8"), "M1": ("A5", "A6", "A8")}
CHECK_ORDER = ["V0", "B1", "S1", "S2", "S3", "S4", "Q1", "N1", "K1", "J1", "W1", "W2", "R1", "R2", "R3", "E1", "M1",
               "X1", "X3"]
USAGE = "usage: healix_documents.py [--empty | --mutation] [--pause]"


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
    """The number of newline-terminated lines (one JSON document each; no header), without Spark."""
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
    return "null" if v is None else str(v)


def want_row(values):
    v, c, n, b = values
    return (v, c, n, Decimal(b))


def judge_table(rows, expected):
    """First difference of a collected daily table from an expected one, in key order; None when equal."""
    by_key = {(str(r["facility_code"]), str(r["visit_date"])): r for r in rows}
    for k in sorted(expected):
        r = by_key.get(k)
        if r is None:
            return "%s %s missing" % k
        want = want_row(expected[k])
        for i, col in enumerate(DAILY_COLS):
            if r[col] != want[i]:
                return "%s %s %s=%s expected %s" % (k[0], k[1], col, show(r[col]), want[i])
    extra = sorted(k for k in by_key if k not in expected)
    if extra:
        return "unexpected key %s %s" % extra[0]
    return None


def judge_named(visits_by_id, lines_by_id):
    """J1: the first difference of the named visits and their lines from the table, in ID order."""
    for vid in sorted(NAMED):
        rows = visits_by_id.get(vid, [])
        if not rows:
            return "%s missing" % vid
        if len(rows) != 1:
            return "%s rows=%d" % (vid, len(rows))
        fac, day, status, pid, post, count, want_lines = NAMED[vid]
        want = dict(zip(VISIT_COLS, (fac, date.fromisoformat(day), status, pid, post, count)))
        for col in VISIT_COLS:
            if rows[0][col] != want[col]:
                return "%s %s=%s expected %s" % (vid, col, show(rows[0][col]), want[col])
        got = sorted(lines_by_id.get(vid, []), key=lambda r: (r["line_no"] is None, r["line_no"] or 0))
        if len(got) != len(want_lines):
            return "%s lines=%d expected %d" % (vid, len(got), len(want_lines))
        for r, (no, code, qty, amount) in zip(got, want_lines):
            for col, w in (("line_no", no), ("service_code", code), ("qty", qty), ("line_amount", Decimal(amount))):
                if r[col] != w:
                    return "%s line %s %s=%s expected %s" % (vid, show(r["line_no"]), col, show(r[col]), w)
    return None


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): this chapter's module -----------------------
    where = os.path.abspath("labs/ch17")
    if where not in sys.path:
        sys.path.insert(1, where)
    try:
        from documents_colleague import DOC_SCHEMA, ITEM_SCHEMA, daily, lines, read_documents, split_quarantine, visits
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: documents_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 input count without Spark ---------------------------------------------------
    path = INPUTS[mode]
    try:
        n_input = count_lines(path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    print("input documents (lines counted without Spark): %d" % n_input)
    print("schema (documents.py): %s" % DOC_SCHEMA.simpleString())
    print("item schema (documents.py): %s" % ITEM_SCHEMA.simpleString())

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

        a1 = a3 = a4 = a5 = None
        a2 = a6 = a8 = None
        a7v = a7l = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the read -----------------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            raw = read_documents(spark, path)

            # S6 P1 cache, quarantine, visits, lines, daily, schemas (no action) ----------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            p1_error = None
            try:
                raw.cache()
                kept, quarantine = split_quarantine(raw)
                v = visits(kept)
                v.cache()
                ln = lines(kept)
                ln.cache()
                per_day = daily(v, ln)
                schemas = (v.schema.simpleString(), ln.schema.simpleString(), per_day.schema.simpleString(),
                           quarantine.schema.simpleString())
                named = list(NAMED)
                named_v = v.filter(F.col("visit_id").isin(named))
                named_l = ln.filter(F.col("visit_id").isin(named))
                dup_df = ln.groupBy("visit_id", "line_no").count().filter(F.col("count") > 1)
            except Exception as exc:
                p1_error = exc
            if p1_error is not None:
                print("P1 FAILED: %s" % p1_error.__class__.__name__)
                found = re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(p1_error))
                print("P1 error classes: %s" % (", ".join(dict.fromkeys(found)) or "-"))
                for cid in ("S1", "S2", "S3", "S4"):
                    checks.put(cid, "FAIL", "P1 raised %s" % p1_error.__class__.__name__)
                stopped = "stopped in P1"
            else:
                for cid, got, want in zip(("S1", "S2", "S3", "S4"), schemas,
                                          (EXPECTED_VISITS, EXPECTED_LINES, EXPECTED_DAILY, EXPECTED_QUARANTINE)):
                    checks.put(cid, *(("PASS", "") if got == want else ("FAIL", "schema %s" % got)))

                # S7 A1, A2; S8 A3, A4; S9 A5, A6; S10 A7, A8 -------------------------------
                ok, a1 = act("A1", lambda: raw.count())
                if ok:
                    ok, rows = act("A2", lambda: quarantine.collect())
                    if ok:
                        a2 = [r.asDict() for r in rows]
                if ok:
                    ok, a3 = act("A3", lambda: v.count())
                if ok:
                    ok, rows = act("A4", lambda: v.agg(
                        F.count("*"), F.count("item_count"), F.count(F.when(F.col("item_count") == 0, 1)),
                        F.count(F.when(F.col("status") == "cancelled", 1)),
                        F.coalesce(F.sum("item_count"), F.lit(0))).collect())
                    if ok:
                        a4 = tuple(rows[0])
                if ok:
                    ok, rows = act("A5", lambda: ln.agg(
                        F.count("*"), F.coalesce(F.sum("line_amount"), F.lit(0).cast("decimal(19,2)"))).collect())
                    if ok:
                        a5 = tuple(rows[0])
                if ok:
                    ok, rows = act("A6", lambda: dup_df.collect())
                    if ok:
                        a6 = sorted((str(r["visit_id"]), r["line_no"], r["count"]) for r in rows)
                if ok:
                    ok, rows = act("A7", lambda: (named_v.collect(), named_l.collect()))
                    if ok:
                        a7v = [r.asDict() for r in rows[0]]
                        a7l = [r.asDict() for r in rows[1]]
                if ok:
                    ok, rows = act("A8", lambda: per_day.collect())
                    if ok:
                        a8 = [r.asDict() for r in rows]
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if a1 is not None and a2 is not None and a3 is not None:
            print("DOCUMENTS %d = %d kept + %d quarantined" % (a1, a3, len(a2)))
        if a2 is not None:
            for r in sorted(a2, key=lambda r: str(r["visit_id"])):
                print("QUARANTINED %s %s" % (r["visit_id"], r["reason"]))
        if a4 is not None:
            print("VISITS %d cancelled=%d empty_lists=%d unknown_lists=%d item_count_sum=%d"
                  % (a4[0], a4[3], a4[2], a4[0] - a4[1], a4[4]))
        if a5 is not None:
            print("LINES %d billed=%s" % (a5[0], show(a5[1])))
        if a6 is not None:
            for vid, no, n in a6:
                print("DUPLICATE LINE %s %s x%d" % (vid, show(no), n))
            if not a6:
                print("DUPLICATE LINES none")
        visits_by_id, lines_by_id = {}, {}
        for r in a7v or []:
            visits_by_id.setdefault(str(r["visit_id"]), []).append(r)
        for r in a7l or []:
            lines_by_id.setdefault(str(r["visit_id"]), []).append(r)
        if a7v is not None:
            for r in sorted(a7v, key=lambda r: str(r["visit_id"])):
                print("NAMED %s %s %s %s %s %s items=%s" % (r["visit_id"], r["facility_code"], r["visit_date"],
                                                           r["status"], r["patient_id"], r["postcode"],
                                                           show(r["item_count"])))
                for li in sorted(lines_by_id.get(str(r["visit_id"]), []),
                                 key=lambda x: (x["line_no"] is None, x["line_no"] or 0)):
                    print("  %s %s x%s %s" % (show(li["line_no"]), li["service_code"], show(li["qty"]),
                                              show(li["line_amount"])))
        if a8 is not None:
            print("VISITS AND LINES PER DAY (%d rows)" % len(a8))
            for r in sorted(a8, key=lambda r: (str(r["facility_code"]), str(r["visit_date"]))):
                print("  %s  %s  %d  %d  %s  %s" % (r["facility_code"], r["visit_date"], r["visits"], r["cancelled"],
                                                  show(r["lines"]), show(r["billed"])))
            print("TOTAL visits=%d cancelled=%d lines=%d billed=%s" % (
                sum(r["visits"] for r in a8), sum(r["cancelled"] for r in a8),
                sum(r["lines"] or 0 for r in a8), sum((r["billed"] for r in a8), Decimal("0.00"))))

        # S11 census (status tracker; no new Spark work) ------------------------------------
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
        if gate("Q1"):
            want = QUARANTINE if mode != "empty" else {}
            got = {str(r["visit_id"]): r["reason"] for r in a2}
            why = None
            for vid in sorted(set(want) | set(got)):
                if vid in got and vid in want and got[vid] != want[vid]:
                    why = "%s reason=%s expected %s" % (vid, got[vid], want[vid])
                elif vid not in want:
                    why = "unexpected %s" % vid
                elif vid not in got:
                    why = "missing %s" % vid
                if why:
                    break
            if why is None and len(a2) != len(got):
                why = "duplicate quarantine rows: %d rows for %d ids" % (len(a2), len(got))
            checks.put("Q1", *(("FAIL", why) if why else
                               ("PASS", "%d quarantined, each with its reason" % len(got))))
        if gate("N1"):
            unknown, empty_n, cancelled_n = a4[0] - a4[1], a4[2], a4[3]
            want = CANCELLED[mode]
            if unknown != 0:
                checks.put("N1", "FAIL", "unknown_lists=%d" % unknown)
            elif empty_n != cancelled_n or empty_n != want:
                checks.put("N1", "FAIL", "empty_lists=%d cancelled=%d expected %d" % (empty_n, cancelled_n, want))
            else:
                checks.put("N1", "PASS", "unknown_lists=0; empty_lists=%d = cancelled=%d" % (empty_n, cancelled_n))
        if gate("K1"):
            if mode == "mutation":
                if a6 == MUTATION_DUPLICATE:
                    checks.put("K1", "PASS", "planted duplicate found: V17-0778 line 2")
                else:
                    checks.put("K1", "FAIL", "planted duplicate not found")
            elif a6:
                checks.put("K1", "FAIL", "duplicate %s line %s" % (a6[0][0], show(a6[0][1])))
            else:
                checks.put("K1", "PASS", "no duplicate (visit_id, line_no)")
        if mode != "normal":
            for cid in ("J1", "W1", "W2"):
                checks.put(cid, "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
        else:
            if gate("J1"):
                why = judge_named(visits_by_id, lines_by_id)
                checks.put("J1", *(("FAIL", why) if why else
                                   ("PASS", "7 named visits and their lines as the table")))
            if gate("W1"):
                keys = [(str(r["facility_code"]), str(r["visit_date"])) for r in a8]
                dup = sorted(k for k in set(keys) if keys.count(k) > 1)
                unexpected = sorted(k for k in set(keys) if k not in DAILY)
                if len(keys) != len(DAILY):
                    checks.put("W1", "FAIL", "keys=%d expected %d" % (len(keys), len(DAILY)))
                elif unexpected:
                    checks.put("W1", "FAIL", "unexpected key %s %s" % unexpected[0])
                elif dup:
                    checks.put("W1", "FAIL", "duplicate key %s %s" % dup[0])
                else:
                    checks.put("W1", "PASS", "21 keys (3 clinics x 4-10 May), each once")
            if gate("W2"):
                why = judge_table(a8, DAILY)
                checks.put("W2", *(("FAIL", why) if why else
                                   ("PASS", "21 rows' visits, cancelled, lines and billed equal the table")))
        if gate("R1"):
            checks.put("R1", *(("PASS", "%d = %d + %d" % (a1, a3, len(a2))) if a1 == a3 + len(a2) else
                               ("FAIL", "%d != %d + %d" % (a1, a3, len(a2)))))
        if gate("R2"):
            d_lines = sum(r["lines"] or 0 for r in a8)
            d_billed = sum((r["billed"] for r in a8 if r["billed"] is not None), Decimal("0"))
            why = None
            if not (a5[0] == a4[4] == d_lines):
                why = "lines=%d item_count_sum=%d daily=%d" % (a5[0], a4[4], d_lines)
            elif a5[1] != d_billed:
                why = "billed lines=%s daily=%s" % (show(a5[1]), d_billed)
            elif a5[1] != BILLED[mode]:
                why = "billed=%s expected %s" % (show(a5[1]), BILLED[mode])
            checks.put("R2", *(("FAIL", why) if why else
                               ("PASS", "lines %d = item_count_sum %d = daily %d; billed %s at both grains"
                                % (a5[0], a4[4], d_lines, a5[1]))))
        if gate("R3"):
            d_visits = sum(r["visits"] for r in a8)
            d_cancelled = sum(r["cancelled"] for r in a8)
            why = None
            if d_visits != a3:
                why = "visits daily=%d kept=%d" % (d_visits, a3)
            elif d_cancelled != a4[3]:
                why = "cancelled daily=%d visits=%d" % (d_cancelled, a4[3])
            elif a4[3] != CANCELLED[mode]:
                why = "cancelled=%d expected %d" % (a4[3], CANCELLED[mode])
            checks.put("R3", *(("FAIL", why) if why else
                               ("PASS", "visits daily %d = kept %d; cancelled %d" % (d_visits, a3, d_cancelled))))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            nonzero = [(k, v) for k, v in (("A1", a1), ("A3", a3), ("A5", a5[0])) if v != 0]
            rows_left = [(k, len(v)) for k, v in (("A2", a2), ("A6", a6), ("A7", (a7v or []) + (a7l or [])),
                                                  ("A8", a8)) if v]
            if nonzero:
                checks.put("E1", "FAIL", ", ".join("%s=%d" % kv for kv in nonzero))
            elif rows_left:
                checks.put("E1", "FAIL", ", ".join("%s rows=%d" % kv for kv in rows_left))
            else:
                checks.put("E1", "PASS", "A1, A3 and A5's count are 0; A2, A6, A7 and A8 have no rows")
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            want_table = dict(DAILY)
            want_table.update(MUTATION_DAILY)
            why = judge_table(a8, want_table)
            if why is None and (a5[0], a5[1]) != MUTATION_LINES:
                why = "lines=%d billed=%s expected %d %s" % (a5[0], show(a5[1]), *MUTATION_LINES)
            if why is None and a6 != MUTATION_DUPLICATE:
                why = "duplicates=%s expected %s" % (a6, MUTATION_DUPLICATE)
            checks.put("M1", *(("FAIL", why) if why else
                               ("PASS", "HX-BLK 05-04 72/3/178/11142.05; 3679 lines, 245070.30; "
                                        "one duplicate (V17-0778, 2) x2")))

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

        # S11 summary, pause and exit ---------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            base = ["V0", "B1", "Q1", "N1", "K1"]
            business = base + (["J1", "W1", "W2"] if mode == "normal" else ["E1"])
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if all(checks.status(c) == "PASS" for c in ("S1", "S2", "S3", "S4")):
                print("SCHEMA OK")
            if mode != "mutation" and all(checks.status(c) == "PASS" for c in ("R1", "R2", "R3")):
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
