"""Healix Chapter 11: read the billing extract strictly, lose no row.

Exercise b1-hx-ch11-ex01 (spec v2), chapter Draft v3 Section 11.4.2 (S1-S10).
Wave 2 session S02 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root (the reader labs/ch11/healix_reader.py sits beside
this file and is imported after the arguments are read):
    python labs/ch11/healix_visit_read.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or the reader import failed, or
the input is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE.
Assertions are counts, schemas and exact values only. Durations, job counts and
partition counts are never asserted; no speed claim. This application writes no
files: the quarantine is printed, not stored.
"""
import os
import re
import sys
from collections import Counter
from datetime import date
from decimal import Decimal

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch11-visit-read"
DATA = os.path.join("data", "healix", "ch11")
INPUTS = {
    "normal": os.path.join(DATA, "visit-charges.csv"),
    "empty": os.path.join(DATA, "visit-charges-empty.csv"),
    "mutation": os.path.join(DATA, "visit-charges-mutation.csv"),
}
EXPECTED_SCHEMA = ("struct<visit_id:string,patient_id:string,facility_code:string,visit_date:date,"
                   "duration_text:string,gross_fee:decimal(8,2),discount:decimal(8,2),payer:string,"
                   "status:string,_corrupt_record:string>")
DATA_COLUMNS = ("visit_id", "patient_id", "facility_code", "visit_date", "duration_text", "gross_fee",
                "discount", "payer", "status")
REASONS = ("field_count", "gross_fee", "visit_date")


def _ids(rem):
    return ["V11-%05d" % (k * 1000 + rem) for k in range(12)]


EXPECTED_QUARANTINE = {
    "normal": {"field_count": _ids(500), "gross_fee": _ids(250), "visit_date": _ids(750)},
    "mutation": {"field_count": _ids(500), "gross_fee": sorted(["V11-00007"] + _ids(250)),
                 "visit_date": _ids(750)},
}
EXPECTED_NULLS = {"discount": 1087, "duration_text": 56}  # C3: both modes; every other column 0
STATUS_DOMAIN = ("attended", "did_not_attend")
PAYER_DOMAIN = ("DVA", "MEDICARE", "PRIVATE", "SELF")
EXPECTED_COUNTS = {  # C5
    "normal": {"status": {"attended": 11044, "did_not_attend": 920},
               "payer": {"MEDICARE": 4764, "PRIVATE": 2400, "DVA": 2400, "SELF": 2400}},
    "mutation": {"status": {"attended": 11043, "did_not_attend": 920},
                 "payer": {"MEDICARE": 4763, "PRIVATE": 2400, "DVA": 2400, "SELF": 2400}},
}
FEE_RANGE = (Decimal("45.00"), Decimal("193.75"))
DATE_RANGE = (date(2026, 4, 6), date(2026, 4, 12))

LABELS = [
    ("I1", "define-read", "define the read with VISIT_SCHEMA and READER_OPTIONS"),
    ("P1", "cache-split-schema", "cache(); split_visits; read the schema (no action)"),
    ("A1", "count-parsed", "parsed.count()"),
    ("A2", "collect-quarantine", "quarantine.collect()"),
    ("A3", "profile-clean", "clean.agg(...).collect() (one row)"),
]
GROUP = {lab: "ch11-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3")
NEEDS = {"C1": ("A1", "A2", "A3"), "C2": ("A2",), "C3": ("A3",), "C4": ("A2", "A3"), "C5": ("A3",),
         "E1": ("A1", "A2", "A3"), "M1": ("A2", "A3")}
CHECK_ORDER = ["V0", "S1", "C1", "C2", "C3", "C4", "C5", "E1", "M1", "X1", "X3"]
USAGE = "usage: healix_visit_read.py [--empty | --mutation] [--pause]"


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


def visit_id_of(raw_line):
    """The text before the first comma of a raw line."""
    return raw_line.split(",", 1)[0]


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 reader import (before Spark starts) --------------------------------------
    here = os.path.dirname(os.path.abspath(__file__))
    if here not in sys.path:
        sys.path.insert(0, here)
    try:
        from healix_reader_colleague import classify, count_records, read_visits, split_visits
    except Exception as exc:
        sys.stderr.write("READER IMPORT FAILED: %s\n" % exc.__class__.__name__)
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
    from pyspark.sql import functions as F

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
        for key in ("spark.sql.ansi.enabled", "spark.sql.csv.parser.columnPruning.enabled"):
            if str(sv[key]).lower() != "true":
                v0_bad.append("%s %s" % (key, sv[key]))
        if v0_bad:
            checks.put("V0", "FAIL", "; ".join(v0_bad))
        else:
            checks.put("V0", "PASS", "4.1.1, local[2], UTC, ansi true, csv column pruning true")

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

        a1 = a2 = a3 = None
        quarantine_rows = []
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the read ------------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            parsed = read_visits(spark, path)

            # S6 P1 cache, split, schema (no action) --------------------------------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            parsed.cache()
            found_schema = parsed.schema.simpleString()
            split_error = None
            try:
                clean, quarantine = split_visits(parsed)
            except Exception as exc:
                split_error = exc.__class__.__name__
            if found_schema != EXPECTED_SCHEMA:
                checks.put("S1", "FAIL", "schema %s" % found_schema)
            elif split_error:
                checks.put("S1", "FAIL", "split_visits raised %s" % split_error)
            else:
                checks.put("S1", "PASS")
            if split_error:
                print("READER FAILED P1: %s" % split_error)
                stopped = "stopped in P1"
            else:
                # S7 A1 materialise -------------------------------------------------
                ok, a1 = act("A1", lambda: parsed.count())
                # S8 A2 quarantine ---------------------------------------------------
                if ok:
                    ok, rows = act("A2", lambda: quarantine.collect())
                    if ok:
                        quarantine_rows = [r[0] for r in rows]
                        a2 = len(quarantine_rows)
                # S9 A3 clean profile (one aggregate collect) ---------------------------
                if ok:
                    by_reason = {}
                    for line in quarantine_rows:
                        by_reason.setdefault(classify(line), []).append(visit_id_of(line))
                    q_ids = sorted({visit_id_of(line) for line in quarantine_rows})

                    def n_if(cond):
                        return F.count_if(cond)

                    in_q = F.col("visit_id").isin(*q_ids) if q_ids else F.lit(False)
                    aggs = [F.count(F.lit(1)).alias("rows")]
                    aggs += [n_if(F.col(c).isNull()).alias("null_" + c) for c in DATA_COLUMNS]
                    aggs += [F.countDistinct("visit_id").alias("distinct_visit_id"),
                             n_if(in_q).alias("quarantined_id_rows")]
                    aggs += [n_if(F.col("status") == v).alias("status_" + v) for v in STATUS_DOMAIN]
                    aggs += [n_if(F.col("payer") == v).alias("payer_" + v) for v in PAYER_DOMAIN]
                    aggs += [F.collect_list("facility_code").alias("facility_codes"),
                             F.min("gross_fee").alias("min_fee"), F.max("gross_fee").alias("max_fee"),
                             F.min("visit_date").alias("min_date"), F.max("visit_date").alias("max_date"),
                             n_if(F.col("status").isNull() | ~F.col("status").isin(*STATUS_DOMAIN))
                             .alias("status_outside"),
                             n_if(F.col("payer").isNull() | ~F.col("payer").isin(*PAYER_DOMAIN))
                             .alias("payer_outside")]
                    ok, rows = act("A3", lambda: clean.agg(*aggs).collect())
                    if ok:
                        a3 = rows[0].asDict()
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results -----------------------------------------------------------------
        if a2 is not None:
            print("QUARANTINE (%d lines)" % a2)
            for reason in REASONS + tuple(sorted(set(by_reason) - set(REASONS))):
                ids = sorted(by_reason.get(reason, []))
                if ids or reason in REASONS:
                    print("  %-12s %3d  %s" % (reason, len(ids), " ".join(ids) or "-"))
        if a3 is not None:
            print("CLEAN PROFILE rows=%d distinct_visit_id=%d quarantined_id_rows=%d"
                  % (a3["rows"], a3["distinct_visit_id"], a3["quarantined_id_rows"]))
            print("  nulls " + " ".join("%s=%d" % (c, a3["null_" + c]) for c in DATA_COLUMNS))
            print("  status " + " ".join("%s=%d" % (v, a3["status_" + v]) for v in STATUS_DOMAIN)
                  + " outside=%d" % a3["status_outside"])
            print("  payer " + " ".join("%s=%d" % (v, a3["payer_" + v]) for v in PAYER_DOMAIN)
                  + " outside=%d" % a3["payer_outside"])
            codes = Counter(a3["facility_codes"])
            print("  facility_code (raw, %d spellings) " % len(codes)
                  + " ".join("%r=%d" % (k, codes[k]) for k in sorted(codes)))
            print("  gross_fee %s..%s  visit_date %s..%s" % (a3["min_fee"], a3["max_fee"], a3["min_date"],
                                                              a3["max_date"]))

        # S10 census (status tracker; no new Spark work) -------------------------------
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

        # Checks C1-C5, E1, M1 -------------------------------------------------------------
        def gate(cid):
            """FAIL if a needed action failed; SKIPPED if a needed action did not run; else None."""
            need = NEEDS[cid]
            for lab in need:
                if lab in failed:
                    checks.put(cid, "FAIL", "action failed: %s" % lab)
                    return False
            if stopped == "stopped in P1":
                checks.put(cid, "SKIPPED", "stopped in P1")
                return False
            if stopped == "stopped at V0":
                checks.put(cid, "SKIPPED", "stopped at V0")
                return False
            for lab in need:
                if lab not in ran:
                    checks.put(cid, "SKIPPED", "stopped after failed action %s" % failed[0])
                    return False
            return True

        clean_n = a3["rows"] if a3 is not None else None
        if a1 is not None and a2 is not None and clean_n is not None:
            print("RECONCILIATION input=%d clean=%d quarantined=%d" % (n_input, clean_n, a2))
        else:
            print("RECONCILIATION input=%d clean=%s quarantined=%s"
                  % (n_input, "-" if clean_n is None else clean_n, "-" if a2 is None else a2))
        if gate("C1"):
            if a1 != n_input:
                checks.put("C1", "FAIL", "read=%d input=%d" % (a1, n_input))
            elif n_input != clean_n + a2:
                checks.put("C1", "FAIL", "%d != %d + %d" % (n_input, clean_n, a2))
            else:
                checks.put("C1", "PASS", "%d = %d + %d" % (n_input, clean_n, a2))

        for cid in ("C2", "C3", "C4", "C5"):
            if mode == "empty":
                checks.put(cid, "SKIPPED", "empty mode: E1 instead")
            elif gate(cid):
                checks.put(cid, *judge_c(cid, mode, by_reason, a3))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            counts = [v for k, v in a3.items() if k not in ("facility_codes", "min_fee", "max_fee",
                                                            "min_date", "max_date")]
            if a1 != 0:
                checks.put("E1", "FAIL", "A1 %d" % a1)
            elif a2 != 0:
                checks.put("E1", "FAIL", "A2 %d lines" % a2)
            elif any(v != 0 for v in counts) or a3["facility_codes"]:
                checks.put("E1", "FAIL", "A3 counts not all 0")
            elif n_input != 0:
                checks.put("E1", "FAIL", "input=%d" % n_input)
            else:
                checks.put("E1", "PASS", "input=0 clean=0 quarantined=0")
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            normal = EXPECTED_QUARANTINE["normal"]
            moved = by_reason.get("gross_fee", [])
            others = {r: sorted(v) for r, v in by_reason.items()}
            others["gross_fee"] = sorted(i for i in moved if i != "V11-00007")
            if "V11-00007" not in moved:
                checks.put("M1", "FAIL", "V11-00007 not quarantined")
            elif {r: v for r, v in others.items() if v} != normal:
                checks.put("M1", "FAIL", "other quarantined ids differ from the normal table")
            else:
                checks.put("M1", "PASS", "V11-00007 quarantined as gross_fee; every other id as normal")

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
                seen, dup, bad, silent = {}, [], [], []
                for lab, _, _ in LABELS:
                    for jid, _status in census[lab]:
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

        # S10 summary, pause and exit ----------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            business = ["V0", "C1", "C2", "C3", "C4", "C5"] if mode == "normal" else ["V0", "C1", "E1"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if checks.status("S1") == "PASS":
                print("SCHEMA OK")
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


def judge_c(cid, mode, by_reason, a3):
    """C2-C5 for normal and mutation mode; returns (status, detail), first failing reason wins."""
    if cid == "C2":
        if by_reason.get("unknown"):
            return "FAIL", "unclassified %s" % sorted(by_reason["unknown"])[0]
        expected = EXPECTED_QUARANTINE[mode]
        for reason in REASONS:
            got = sorted(by_reason.get(reason, []))
            if len(got) != len(expected[reason]):
                return "FAIL", "%s=%d expected %d" % (reason, len(got), len(expected[reason]))
        for reason in REASONS:
            if sorted(by_reason.get(reason, [])) != expected[reason]:
                return "FAIL", "%s ids differ" % reason
        return "PASS", " ".join("%s=%d" % (r, len(expected[r])) for r in REASONS)
    if cid == "C3":
        for c in DATA_COLUMNS:
            e = EXPECTED_NULLS.get(c, 0)
            if a3["null_" + c] != e:
                return "FAIL", "%s nulls=%d expected %d" % (c, a3["null_" + c], e)
        return "PASS", "discount nulls=1087 duration_text nulls=56 others 0"
    if cid == "C4":
        if a3["distinct_visit_id"] != a3["rows"]:
            return "FAIL", "duplicate visit_id"
        if a3["quarantined_id_rows"]:
            return "FAIL", "%d clean rows share a quarantined id" % a3["quarantined_id_rows"]
        return "PASS", "distinct visit_id=%d" % a3["rows"]
    # C5
    if a3["status_outside"]:
        return "FAIL", "status outside domain %d" % a3["status_outside"]
    if a3["payer_outside"]:
        return "FAIL", "payer outside domain %d" % a3["payer_outside"]
    if a3["min_fee"] is None or a3["min_fee"] < FEE_RANGE[0] or a3["max_fee"] > FEE_RANGE[1]:
        return "FAIL", "gross_fee outside range %s..%s" % (a3["min_fee"], a3["max_fee"])
    if a3["min_date"] is None or a3["min_date"] < DATE_RANGE[0] or a3["max_date"] > DATE_RANGE[1]:
        return "FAIL", "visit_date outside range %s..%s" % (a3["min_date"], a3["max_date"])
    for column, expected in EXPECTED_COUNTS[mode].items():
        for value, n in expected.items():
            if a3["%s_%s" % (column, value)] != n:
                return "FAIL", "%s %s=%d" % (column, value, a3["%s_%s" % (column, value)])
    return "PASS", "domains, ranges and the %s counts" % mode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
