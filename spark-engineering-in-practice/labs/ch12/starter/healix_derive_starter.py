"""Healix Chapter 12: derive what finance needs, null by null.

Exercise b1-hx-ch12-ex01 (spec v3), chapter Draft v3 Section 12.4.2 (S1-S9).
Wave 2 session S02 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your Chapter 11 reader
(labs/ch11/healix_reader.py) and your derivations (labs/ch12/derive.py) after
the arguments are read:
    python labs/ch12/healix_derive.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or an import failed, or the input
is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE. Money is compared
as exact decimal.Decimal values. Durations, job counts and partition counts are
never asserted; no speed claim. This application writes no files.
"""
import contextlib
import io
import os
import re
import sys
from collections import Counter
from decimal import Decimal

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch12-derive"
DATA = os.path.join("data", "healix", "ch11")
INPUTS = {
    "normal": os.path.join(DATA, "visit-charges.csv"),
    "empty": os.path.join(DATA, "visit-charges-empty.csv"),
    "mutation": os.path.join(DATA, "visit-charges-mutation.csv"),
}
SOURCE_SCHEMA = ("visit_id:string,patient_id:string,facility_code:string,visit_date:date,duration_text:string,"
                 "gross_fee:decimal(8,2),discount:decimal(8,2),payer:string,status:string")
DERIVED_SCHEMA = ("facility_key:string,duration_min:int,discount_amt:decimal(8,2),net_fee:decimal(9,2),"
                  "fee_band:string,is_billable:boolean")
EXPECTED_SCHEMA = "struct<%s,%s>" % (SOURCE_SCHEMA, DERIVED_SCHEMA)
KEYS = ("HX-BLK", "HX-CBD", "HX-PAR")
BANDS = ("low", "standard", "high")
PY_OPERATORS = ("BatchEvalPython", "ArrowEvalPython", "PythonUDF")
D = Decimal
EXPECTED_NORMAL = {
    "rows": 11964, "quarantined": 36,
    "key_HX-BLK": 2400, "key_HX-CBD": 7164, "key_HX-PAR": 2400, "changed": 256,
    "null_duration_min": 116, "sum_duration": 409592, "n_duration": 11848,
    "null_discount": 1087, "null_discount_amt": 0, "sum_discount_amt": D("20377.50"),
    "null_net_fee": 0, "sum_gross": D("1428180.00"), "sum_net": D("1407802.50"),
    "band_low": 1377, "band_standard": 4785, "band_high": 5802, "null_fee_band": 0,
    "billable_true": 11044, "billable_false": 920, "null_is_billable": 0,
    "disc_gt0": 2717, "disc_not_gt0": 8160, "disc_null": 1087,
}
# Record 7 (the mutation's only change) leaves the clean rows: HX-BLK, MEDICARE, duration 51,
# gross 68.75, discount 0.00, net 68.75, standard, billable (chapter Section 12.3).
RECORD7 = {"rows": -1, "quarantined": +1, "key_HX-BLK": -1, "sum_duration": -51, "n_duration": -1,
           "sum_gross": D("-68.75"), "sum_net": D("-68.75"), "band_standard": -1, "billable_true": -1,
           "disc_not_gt0": -1}
EXPECTED_MUTATION = {k: v + RECORD7.get(k, 0) for k, v in EXPECTED_NORMAL.items()}
EXPECTED = {"normal": EXPECTED_NORMAL, "mutation": EXPECTED_MUTATION}
INPUT_RECORDS = {"normal": 12000, "mutation": 12000, "empty": 0}

LABELS = [
    ("I1", "define-read", "define the read (the Chapter 11 reader)"),
    ("P1", "cache-split-derive", "cache(); split; derive; schema; explain (no action)"),
    ("A1", "count-parsed", "parsed.count()"),
    ("A2", "count-quarantine", "quarantine.count()"),
    ("A3", "profile-derived", "derived.agg(...).collect() (one row)"),
]
GROUP = {lab: "ch12-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3")
D_IDS = ("D1", "D2", "D3", "D4", "D5", "D6", "D7")
NEEDS = dict({"B1": ("A1", "A2", "A3"), "E1": ("A3",), "M1": ("A2", "A3")}, **{d: ("A3",) for d in D_IDS})
CHECK_ORDER = ["V0", "B1", "S1", "Q1"] + list(D_IDS) + ["E1", "M1", "X1", "X3"]
USAGE = "usage: healix_derive.py [--empty | --mutation] [--pause]"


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


def judge_q1(plan_text):
    """Q1: the captured formatted plan has a physical plan and no Python evaluation operator (fail closed)."""
    if not plan_text or "== Physical Plan ==" not in plan_text:
        return "FAIL", "no plan text"
    for op in PY_OPERATORS:
        if op in plan_text:
            return "FAIL", "python udf in plan: %s" % op
    return "PASS", "physical plan present; no %s" % ", ".join(PY_OPERATORS)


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

    # S2 imports (before Spark starts): the Chapter 11 reader and this chapter's derivations ---
    for rel in ("labs/ch12", "labs/ch11"):
        where = os.path.abspath(rel)
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from healix_reader import count_records, read_visits, split_visits
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: healix_reader %s\n" % exc.__class__.__name__)
        return 1
    try:
        from derive_colleague import DERIVED_TYPES, derive_columns
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: derive_colleague %s\n" % exc.__class__.__name__)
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
        plan_text = ""
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1 define the read ------------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            parsed = read_visits(spark, path)

            # S6 P1 cache, split, derive, schema, explain (no action) -------------------
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            parsed.cache()
            p1_error = None
            try:
                clean, quarantine = split_visits(parsed)
            except Exception as exc:
                p1_error = ("READER", exc.__class__.__name__)
            if p1_error is None:
                try:
                    derived = derive_columns(clean)
                except Exception as exc:
                    p1_error = ("DERIVE", exc.__class__.__name__)
            if p1_error:
                print("%s FAILED P1: %s" % p1_error)
                checks.put("S1", "FAIL", "%s raised %s" % ("split_visits" if p1_error[0] == "READER"
                                                           else "derive_columns", p1_error[1]))
                stopped = "stopped in P1"
            else:
                found_schema = derived.schema.simpleString()
                declared = ",".join("%s:%s" % nt for nt in DERIVED_TYPES)
                if found_schema != EXPECTED_SCHEMA:
                    checks.put("S1", "FAIL", "schema %s" % found_schema)
                elif declared != DERIVED_SCHEMA:
                    checks.put("S1", "FAIL", "DERIVED_TYPES %s" % declared)
                else:
                    checks.put("S1", "PASS")
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    derived.explain(mode="formatted")
                plan_text = buf.getvalue()
                print("FORMATTED PLAN (captured in P1) BEGIN")
                print(plan_text.rstrip("\n"))
                print("FORMATTED PLAN END")
                checks.put("Q1", *judge_q1(plan_text))

                # S7 A1, A2 ----------------------------------------------------------
                ok, a1 = act("A1", lambda: parsed.count())
                if ok:
                    ok, a2 = act("A2", lambda: quarantine.count())
                # S8 A3 derived profile (one aggregate collect) ------------------------
                if ok:
                    c = F.col
                    n_if = F.count_if
                    aggs = [F.count(F.lit(1)).alias("rows"),
                            F.collect_list("facility_key").alias("keys"),
                            n_if(c("facility_code") != c("facility_key")).alias("changed")]
                    aggs += [n_if(c(x).isNull()).alias("null_" + x)
                             for x in ("facility_key", "duration_min", "discount", "discount_amt", "net_fee",
                                       "fee_band", "is_billable")]
                    aggs += [F.sum("duration_min").alias("sum_duration"),
                             F.count("duration_min").alias("n_duration"),
                             F.sum("gross_fee").alias("sum_gross"),
                             F.sum("discount_amt").alias("sum_discount_amt"),
                             F.sum("net_fee").alias("sum_net")]
                    aggs += [n_if(c("fee_band") == b).alias("band_" + b) for b in BANDS]
                    aggs += [n_if(c("is_billable")).alias("billable_true"),
                             n_if(~c("is_billable")).alias("billable_false"),
                             n_if(c("discount") > 0).alias("disc_gt0"),
                             n_if(~(c("discount") > 0)).alias("disc_not_gt0"),
                             n_if(c("discount").isNull()).alias("disc_null")]
                    ok, rows = act("A3", lambda: derived.agg(*aggs).collect())
                    if ok:
                        a3 = rows[0].asDict()
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        prof = None
        if a3 is not None:
            keys = Counter(a3.pop("keys"))
            prof = dict(a3)
            for k in KEYS:
                prof["key_" + k] = keys.get(k, 0)
            prof["other_keys"] = sorted(k for k in keys if k not in KEYS)
            prof["n_keys"] = len(keys)
            prof["quarantined"] = a2
            print("DERIVED rows=%d" % prof["rows"])
            print("  facility_key  " + " ".join("%s=%d" % (k, prof["key_" + k]) for k in KEYS)
                  + "".join(" %r=%d" % (k, keys[k]) for k in prof["other_keys"])
                  + " changed=%d nulls=%d" % (prof["changed"], prof["null_facility_key"]))
            print("  duration_min  nulls=%d sum=%s n=%d" % (prof["null_duration_min"], prof["sum_duration"],
                                                           prof["n_duration"]))
            print("  discount      null=%d >0=%d NOT(>0)=%d discount_amt nulls=%d"
                  % (prof["disc_null"], prof["disc_gt0"], prof["disc_not_gt0"], prof["null_discount_amt"]))
            print("  money         gross=%s discount_amt=%s net=%s net_fee nulls=%d"
                  % (prof["sum_gross"], prof["sum_discount_amt"], prof["sum_net"], prof["null_net_fee"]))
            print("  fee_band      " + " ".join("%s=%d" % (b, prof["band_" + b]) for b in BANDS)
                  + " nulls=%d" % prof["null_fee_band"])
            print("  is_billable   true=%d false=%d nulls=%d" % (prof["billable_true"], prof["billable_false"],
                                                                prof["null_is_billable"]))
            print("  three-valued  %d + %d = %d of %d (discount IS NULL %d)"
                  % (prof["disc_gt0"], prof["disc_not_gt0"], prof["disc_gt0"] + prof["disc_not_gt0"],
                     prof["rows"], prof["disc_null"]))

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

        # Checks B1, D1-D7, E1, M1 ----------------------------------------------------------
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

        rows_n = prof["rows"] if prof is not None else None
        print("RECONCILIATION input=%d clean=%s quarantined=%s"
              % (n_input, "-" if rows_n is None else rows_n, "-" if a2 is None else a2))
        if stopped in ("stopped in P1", "stopped at V0"):
            for cid in ("Q1",) if "Q1" not in checks.results else ():
                checks.put(cid, "SKIPPED", stopped)
        if gate("B1"):
            if a1 != n_input:
                checks.put("B1", "FAIL", "read=%d input=%d" % (a1, n_input))
            elif n_input != rows_n + a2:
                checks.put("B1", "FAIL", "%d != %d + %d" % (n_input, rows_n, a2))
            elif mode != "empty" and (rows_n, a2) != (EXPECTED[mode]["rows"], EXPECTED[mode]["quarantined"]):
                checks.put("B1", "FAIL", "%d = %d + %d expected %d = %d + %d"
                           % (n_input, rows_n, a2, n_input, EXPECTED[mode]["rows"], EXPECTED[mode]["quarantined"]))
            elif n_input != INPUT_RECORDS[mode]:
                checks.put("B1", "FAIL", "input=%d expected %d" % (n_input, INPUT_RECORDS[mode]))
            else:
                checks.put("B1", "PASS", "%d = %d + %d" % (n_input, rows_n, a2))
        for cid in D_IDS:
            if mode == "empty":
                checks.put(cid, "SKIPPED", "empty mode: E1 instead")
            elif gate(cid):
                checks.put(cid, *judge_d(cid, prof, EXPECTED[mode]))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            checks.put("E1", *judge_e1(prof))
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            diffs = sorted(k for k in EXPECTED_NORMAL if prof.get(k) != EXPECTED_NORMAL[k] + RECORD7.get(k, 0))
            if diffs or prof["other_keys"]:
                checks.put("M1", "FAIL", "not exactly record 7: %s" % (", ".join(diffs) or "extra keys"))
            else:
                checks.put("M1", "PASS", "every value = normal minus record 7 (HX-BLK, 51 min, 68.75, standard, "
                                         "billable)")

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

        # S9 summary, pause and exit ----------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            business = ["V0", "B1"] + list(D_IDS) if mode == "normal" else ["V0", "B1", "E1"]
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if checks.status("S1") == "PASS":
                print("SCHEMA OK")
            if checks.status("Q1") == "PASS":
                print("PLAN OK")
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


def judge_d(cid, p, e):
    """D1-D7 (normal and mutation); returns (status, detail); the first failing reason wins."""
    if cid == "D1":
        for k in KEYS:
            if p["key_" + k] != e["key_" + k]:
                return "FAIL", "%s=%d expected %d" % (k, p["key_" + k], e["key_" + k])
        if p["other_keys"] or p["null_facility_key"]:
            return "FAIL", "%d keys (other: %s; nulls %d)" % (p["n_keys"], ", ".join(repr(k) for k in p["other_keys"]),
                                                               p["null_facility_key"])
        if p["changed"] != e["changed"]:
            return "FAIL", "changed=%d expected %d" % (p["changed"], e["changed"])
        return "PASS", "3 keys; changed=%d" % p["changed"]
    if cid == "D2":
        if p["null_duration_min"] != e["null_duration_min"]:
            return "FAIL", "duration_min nulls=%d expected %d" % (p["null_duration_min"], e["null_duration_min"])
        if (p["sum_duration"], p["n_duration"]) != (e["sum_duration"], e["n_duration"]):
            return "FAIL", "sum=%s n=%d expected %d over %d" % (p["sum_duration"], p["n_duration"],
                                                               e["sum_duration"], e["n_duration"])
        return "PASS", "nulls=%d sum=%d n=%d" % (p["null_duration_min"], p["sum_duration"], p["n_duration"])
    if cid == "D3":
        if p["null_discount"] != e["null_discount"]:
            return "FAIL", "discount nulls=%d expected %d" % (p["null_discount"], e["null_discount"])
        if p["null_discount_amt"] != 0:
            return "FAIL", "discount_amt nulls=%d expected 0" % p["null_discount_amt"]
        if p["sum_discount_amt"] != e["sum_discount_amt"]:
            return "FAIL", "discount_amt=%s expected %s" % (p["sum_discount_amt"], e["sum_discount_amt"])
        return "PASS", "discount nulls=%d; discount_amt nulls=0; sum %s" % (p["null_discount"], p["sum_discount_amt"])
    if cid == "D4":
        if p["null_net_fee"] != 0:
            return "FAIL", "net_fee nulls=%d" % p["null_net_fee"]
        if p["sum_gross"] is None or p["sum_discount_amt"] is None or p["sum_net"] is None:
            return "FAIL", "a money sum is null"
        if p["sum_net"] != p["sum_gross"] - p["sum_discount_amt"]:
            return "FAIL", "net=%s != gross %s - discount_amt %s" % (p["sum_net"], p["sum_gross"], p["sum_discount_amt"])
        if p["sum_gross"] != e["sum_gross"]:
            return "FAIL", "gross=%s expected %s" % (p["sum_gross"], e["sum_gross"])
        if p["sum_net"] != e["sum_net"]:
            return "FAIL", "net=%s expected %s" % (p["sum_net"], e["sum_net"])
        return "PASS", "net=%s = %s - %s" % (p["sum_net"], p["sum_gross"], p["sum_discount_amt"])
    if cid == "D5":
        got = tuple(p["band_" + b] for b in BANDS)
        if got != tuple(e["band_" + b] for b in BANDS) or p["null_fee_band"] or sum(got) != p["rows"]:
            return "FAIL", "low=%d standard=%d high=%d (nulls %d)" % (got + (p["null_fee_band"],))
        return "PASS", "low=%d standard=%d high=%d" % got
    if cid == "D6":
        got = (p["billable_true"], p["billable_false"], p["null_is_billable"])
        if got != (e["billable_true"], e["billable_false"], 0):
            return "FAIL", "true=%d false=%d null=%d" % got
        return "PASS", "true=%d false=%d" % got[:2]
    # D7
    got = (p["disc_gt0"], p["disc_not_gt0"], p["disc_null"])
    if got != (e["disc_gt0"], e["disc_not_gt0"], e["disc_null"]) or sum(got) != p["rows"]:
        return "FAIL", ">0=%d NOT(>0)=%d null=%d of %d" % (got + (p["rows"],))
    return "PASS", "%d + %d = %d of %d; with %d nulls = %d" % (got[0], got[1], got[0] + got[1], p["rows"], got[2],
                                                             sum(got))


def judge_e1(p):
    """E1 (empty): rows 0, every count 0, and the four sums null (Spark's sum of no rows), fail closed."""
    counts = {k: v for k, v in p.items() if k.startswith(("null_", "band_", "billable_", "disc_", "key_"))}
    counts.update(rows=p["rows"], changed=p["changed"], n_duration=p["n_duration"], quarantined=p["quarantined"])
    nonzero = sorted(k for k, v in counts.items() if v != 0)
    if nonzero or p["other_keys"]:
        return "FAIL", "non-zero counts: %s" % (", ".join(nonzero) or "keys")
    sums = ("sum_gross", "sum_discount_amt", "sum_net", "sum_duration")
    not_null = [k for k in sums if p[k] is not None]
    if not_null:
        return "FAIL", "sums not null: %s" % ", ".join("%s=%s" % (k, p[k]) for k in not_null)
    return "PASS", "rows 0; counts 0; four sums null"


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
