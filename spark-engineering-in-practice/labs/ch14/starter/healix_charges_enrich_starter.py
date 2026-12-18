"""Healix Chapter 14: clinic and payer names without multiplying a visit.

Exercise b1-hx-ch14-ex01 (spec v3), chapter Draft v2 Section 14.4.2 (S1-S11).
Wave 2 session S03 pack (Colab baseline D-143/D-144). Execution pending
(D-084-Colab) until a fresh-runtime Restart session and run all is returned.

Run from the workspace root. The application imports your Chapter 11 reader
(labs/ch11/healix_reader.py), your Chapter 12 derivations (labs/ch12/derive.py)
and your joins (labs/ch14/enrich.py) after the arguments are read:
    python labs/ch14/healix_charges_enrich.py [--empty | --mutation] [--pause]
Exit codes: 0 MUTATION OK, 1 any FAIL or stop (or an import failed, or the input
is unreadable), 2 usage (before Spark starts), 3 INCONCLUSIVE. Money is compared
as exact decimal.Decimal values. Durations, job counts and partition counts are
never asserted; the join strategy is recorded only (RA-3); no speed claim.
This application writes no files.
"""
import os
import re
import sys
from decimal import Decimal

# S1 Constants -----------------------------------------------------------------
APP_NAME = "healix-ch14-enrich"
VISITS = os.path.join("data", "healix", "ch11")
LOOKUPS = os.path.join("data", "healix", "ch14")
INPUTS = {  # mode -> (visits file, clinic file, payer file)
    "normal": (os.path.join(VISITS, "visit-charges.csv"), os.path.join(LOOKUPS, "clinics.csv"),
               os.path.join(LOOKUPS, "payers.csv")),
    "empty": (os.path.join(VISITS, "visit-charges-empty.csv"), os.path.join(LOOKUPS, "clinics.csv"),
              os.path.join(LOOKUPS, "payers.csv")),
    "mutation": (os.path.join(VISITS, "visit-charges.csv"), os.path.join(LOOKUPS, "clinics-duplicate.csv"),
                 os.path.join(LOOKUPS, "payers.csv")),
}
EXPECTED_ENRICHED = ("struct<visit_id:string,patient_id:string,facility_code:string,visit_date:date,"
                     "duration_text:string,gross_fee:decimal(8,2),discount:decimal(8,2),payer:string,status:string,"
                     "facility_key:string,duration_min:int,discount_amt:decimal(8,2),net_fee:decimal(9,2),"
                     "fee_band:string,is_billable:boolean,facility_name:string,timezone:string,payer_name:string,"
                     "funding:string>")
EXPECTED_SUMMARY = ("struct<facility_name:string,funding:string,visits:bigint,patients:bigint,gross:decimal(18,2),"
                    "discount:decimal(18,2),net:decimal(19,2)>")
D = Decimal
BLK, CBD, PAR = "Healix Blacktown Clinic", "Healix City Clinic", "Healix Parramatta Clinic"
G_COLS = ("visits", "patients", "gross", "discount", "net")
SUMMARY_NORMAL = {  # billable visits; (visits, patients, gross, discount, net)
    (BLK, "government"): (1329, 1253, D("160567.50"), D("2265.00"), D("158302.50")),
    (BLK, "insurer"): (443, 443, D("53501.25"), D("757.50"), D("52743.75")),
    (BLK, "patient"): (443, 443, D("53488.75"), D("757.50"), D("52731.25")),
    (CBD, "government"): (3956, 2186, D("471042.50"), D("6720.00"), D("464322.50")),
    (CBD, "insurer"): (1329, 847, D("158510.00"), D("2265.00"), D("156245.00")),
    (CBD, "patient"): (1329, 847, D("158126.25"), D("2272.50"), D("155853.75")),
    (PAR, "government"): (1329, 1252, D("158916.25"), D("2257.50"), D("156658.75")),
    (PAR, "insurer"): (443, 443, D("52866.25"), D("757.50"), D("52108.75")),
    (PAR, "patient"): (443, 443, D("53003.75"), D("757.50"), D("52246.25")),
}
GROUP_PATIENTS = 8157
# Chapter 13's billable week and per-clinic lines, as fixed numbers (Ch13 Section 13.3).
CH13_WEEK = {"visits": 11044, "gross": D("1320022.50"), "discount": D("18810.00"), "net": D("1301212.50")}
CH13_CLINICS = {  # code -> (visits, net)
    "HX-BLK": (2215, D("263777.50")),
    "HX-CBD": (6614, D("776421.25")),
    "HX-PAR": (2215, D("261013.75")),
}
CLINIC_NAMES = {"HX-BLK": BLK, "HX-CBD": CBD, "HX-PAR": PAR}  # used by R2
# Mutation numbers (clinics-duplicate.csv, normal visits; Section 14.3).
MUTATION_DUPLICATE = ("HX-BLK", 2)
MUTATION_ROWS = 14364
MUTATION_DISTINCT = 11964
CLEAN_HX_BLK = 2400  # the clean HX-BLK rows, counted from the visits alone
LABELS = [
    ("I1", "define-visits", "define the visits read"),
    ("I2", "define-lookups", "define the two reference reads"),
    ("P1", "plan", "cache; split; derive; define duplicate checks, joins, summary; schemas"),
    ("A1", "count-parsed", "parsed.count()"),
    ("A2", "count-quarantine", "quarantine.count()"),
    ("A3", "collect-clinic-dups", "clinic_dups.collect()"),
    ("A4", "collect-payer-dups", "payer_dups.collect()"),
    ("A5", "count-enriched", "enriched.count()"),
    ("A6", "count-unmatched", "enriched.filter(facility_name IS NULL OR funding IS NULL).count()"),
    ("A7", "count-distinct-visits", "enriched.select('visit_id').distinct().count()"),
    ("A8", "collect-summary", "summary.collect()"),
]
GROUP = {lab: "ch14-%s-%s" % (lab, slug) for lab, slug, _ in LABELS}
DESC = {lab: "%s: %s" % (GROUP[lab], what) for lab, _, what in LABELS}
ACTION_LABELS = ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8")
NEEDS = {"B1": ("A1", "A2"), "K1": ("A3",), "K2": ("A4",), "J1": ("A1", "A2", "A5"), "J2": ("A6",),
         "J3": ("A5", "A7"), "G1": ("A8",), "G2": ("A8",), "G3": ("A8",), "R1": ("A8",), "R2": ("A8",),
         "R3": ("A2", "A5"), "E1": ("A5", "A6", "A7", "A8"), "M1": ("A3", "A5", "A7")}
CHECK_ORDER = ["V0", "B1", "S1", "S2", "K1", "K2", "J1", "J2", "J3", "G1", "G2", "G3", "R1", "R2", "R3",
               "E1", "M1", "X1", "X3"]
USAGE = "usage: healix_charges_enrich.py [--empty | --mutation] [--pause]"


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


def sort_key(k):
    """Key order for printing: named keys alphabetically, a null name last."""
    return (k[0] is None, str(k[0]), k[1] is None, str(k[1]))


def dsum(values):
    """Exact Decimal sum; None (Spark's null) when there is nothing to add or any value is null."""
    values = list(values)
    if not values or any(v is None for v in values):
        return None
    return sum((v if isinstance(v, Decimal) else Decimal(repr(v)) for v in values), Decimal("0"))


def judge_k1(dups, mode):
    """K1: the clinic lookup's grain (normal, empty: no duplicate; mutation: exactly HX-BLK x 2)."""
    found = sorted((str(r["facility_key"]), r["rows"]) for r in dups)
    if mode == "mutation":
        if found == [MUTATION_DUPLICATE]:
            return "PASS", "planted duplicate found: %s rows=%d" % MUTATION_DUPLICATE
        return "FAIL", "duplicates %s expected %s rows=%d" % (
            ", ".join("%s rows=%d" % f for f in found) or "none", *MUTATION_DUPLICATE)
    if found:
        return "FAIL", "duplicate key %s rows=%d" % found[0]
    return "PASS", "no duplicate facility_key in the clinic lookup"


def judge_g(cid, groups, rows, dup):
    """G1-G3 (normal): the new grain against the chapter's 9-row table."""
    expected = SUMMARY_NORMAL
    if cid == "G1":
        if len(rows) != len(expected):
            return "FAIL", "keys=%d expected %d" % (len(rows), len(expected))
        unexpected = sorted((k for k in groups if k not in expected), key=sort_key)
        if unexpected:
            return "FAIL", "unexpected key %s" % key_text(unexpected[0])
        if dup:
            return "FAIL", "duplicate key %s" % key_text(dup[0])
        return "PASS", "9 keys (3 names x 3 fundings), each once, no null key"
    if cid == "G2":
        for k in sorted(expected):
            if k not in groups:
                return "FAIL", "%s missing" % key_text(k)
            for col in ("visits", "gross", "discount", "net"):
                want = expected[k][G_COLS.index(col)]
                if groups[k][col] != want:
                    return "FAIL", "%s %s=%s expected %s" % (key_text(k), col, groups[k][col], want)
        return "PASS", "9 groups equal the table (visits, gross, discount, net)"
    total = sum(r["patients"] for r in rows)
    if total != GROUP_PATIENTS:
        return "FAIL", "group patients=%d expected %d" % (total, GROUP_PATIENTS)
    for k in sorted(expected):
        if k not in groups:
            return "FAIL", "%s missing" % key_text(k)
        if groups[k]["patients"] != expected[k][1]:
            return "FAIL", "%s patients=%s expected %s" % (key_text(k), groups[k]["patients"], expected[k][1])
    return "PASS", "9 groups' patients equal the table; sum %d (the week has 2503)" % total


def judge_r1(rows, mode):
    if mode == "empty":
        return ("FAIL", "empty: groups=%d" % len(rows)) if rows else ("PASS", "no groups")
    got = sum(r["visits"] for r in rows)
    if got != CH13_WEEK["visits"]:
        return "FAIL", "visits groups=%d expected %d" % (got, CH13_WEEK["visits"])
    for col in ("gross", "discount", "net"):
        s = dsum(r[col] for r in rows)
        if s != CH13_WEEK[col]:
            return "FAIL", "%s groups=%s expected %s" % (col, s, CH13_WEEK[col])
    return "PASS", "visits 11044, gross 1320022.50, discount 18810.00, net 1301212.50 (Chapter 13's week)"


def judge_r2(rows, mode):
    if mode == "empty":
        return ("FAIL", "empty: groups=%d" % len(rows)) if rows else ("PASS", "no groups")
    for code in sorted(CH13_CLINICS):
        name = CLINIC_NAMES[code]
        mine = [r for r in rows if r["facility_name"] == name]
        visits = sum(r["visits"] for r in mine)
        net = dsum(r["net"] for r in mine)
        want_v, want_n = CH13_CLINICS[code]
        if visits != want_v:
            return "FAIL", "%s visits groups=%d chapter13=%d" % (name, visits, want_v)
        if net != want_n:
            return "FAIL", "%s net groups=%s chapter13=%s" % (name, net, want_n)
    return "PASS", "3 clinic names = Chapter 13's clinic lines (visits, net)"


def judge_m1(dups, a5, a7):
    """M1 (mutation): the fan-out is exactly the planted duplicate."""
    found = sorted((str(r["facility_key"]), r["rows"]) for r in dups)
    if found != [MUTATION_DUPLICATE]:
        return "FAIL", "K1 found %s expected %s rows=%d" % (
            ", ".join("%s rows=%d" % f for f in found) or "none", *MUTATION_DUPLICATE)
    if a7 != MUTATION_DISTINCT:
        return "FAIL", "distinct_visits=%d expected %d" % (a7, MUTATION_DISTINCT)
    if a5 - a7 != CLEAN_HX_BLK:
        return "FAIL", "extra=%d expected %d" % (a5 - a7, CLEAN_HX_BLK)
    if a5 != MUTATION_ROWS:
        return "FAIL", "rows=%d expected %d" % (a5, MUTATION_ROWS)
    return "PASS", "HX-BLK rows=2; rows %d; distinct visits %d; extra %d = clean HX-BLK rows" % (
        a5, a7, a5 - a7)


def main(argv):
    parsed_args = parse_args(argv)
    if parsed_args is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed_args

    # S2 imports (before Spark starts): the Chapter 11 reader, Chapter 12 derive, this chapter's joins ---
    for rel in ("labs/ch14", "labs/ch12", "labs/ch11"):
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
        from enrich_colleague import CLINIC_SCHEMA, PAYER_SCHEMA, duplicate_keys, enrich, read_reference, summarise_by_funding
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: enrich_colleague %s\n" % exc.__class__.__name__)
        return 1

    # S3 input count without Spark (the visits file) ------------------------------
    path, clinic_path, payer_path = INPUTS[mode]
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
        print("inputs: visits=%s clinics=%s payers=%s" % (path, clinic_path, payer_path))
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
            ("spark.sql.autoBroadcastJoinThreshold", spark.conf.get("spark.sql.autoBroadcastJoinThreshold")),
            ("applicationId", sc.applicationId),
            ("uiWebUrl", ui_url),
        ]
        for key, value in settings:
            print("setting %s = %s" % (key, value))
        print("(spark.sql.autoBroadcastJoinThreshold is read back and printed, not asserted; RA-3)")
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

        a1 = a2 = a5 = a6 = a7 = None
        clinic_dups = payer_dups = summary_rows = None
        if checks.status("V0") == "FAIL":
            stopped = "stopped at V0"
        else:
            # S5 I1, I2 define the reads -------------------------------------------
            sc.setJobGroup(GROUP["I1"], DESC["I1"])
            ran.add("I1")
            parsed = read_visits(spark, path)
            sc.setJobGroup(GROUP["I2"], DESC["I2"])
            ran.add("I2")
            clinics = read_reference(spark, clinic_path, CLINIC_SCHEMA).withColumnRenamed("facility_code",
                                                                                          "facility_key")
            payers = read_reference(spark, payer_path, PAYER_SCHEMA)

            # S6 P1 cache, split, derive, duplicate checks, joins, summary, schemas (no action) ----
            sc.setJobGroup(GROUP["P1"], DESC["P1"])
            ran.add("P1")
            parsed.cache()
            p1_error = None
            try:
                clean, quarantine = split_visits(parsed)
                derived = derive_columns(clean)
                clinic_dup_df = duplicate_keys(clinics, "facility_key")
                payer_dup_df = duplicate_keys(payers, "payer")
                enriched = enrich(derived, clinics, payers)
                summary = summarise_by_funding(enriched)
                enriched_schema = enriched.schema.simpleString()
                summary_schema = summary.schema.simpleString()
            except Exception as exc:
                p1_error = exc
            if p1_error is not None:
                print("P1 FAILED: %s" % p1_error.__class__.__name__)
                found = re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)*)\]", str(p1_error))
                print("P1 error classes: %s" % (", ".join(dict.fromkeys(found)) or "-"))
                checks.put("S1", "FAIL", "P1 raised %s" % p1_error.__class__.__name__)
                checks.put("S2", "FAIL", "P1 raised %s" % p1_error.__class__.__name__)
                stopped = "stopped in P1"
            else:
                checks.put("S1", *(("PASS", "") if enriched_schema == EXPECTED_ENRICHED else
                                   ("FAIL", "schema %s" % enriched_schema)))
                checks.put("S2", *(("PASS", "") if summary_schema == EXPECTED_SUMMARY else
                                   ("FAIL", "schema %s" % summary_schema)))

                # S7 A1, A2 ----------------------------------------------------------
                ok, a1 = act("A1", lambda: parsed.count())
                if ok:
                    ok, a2 = act("A2", lambda: quarantine.count())
                # S8 A3, A4: the grain gate ----------------------------------------------
                if ok:
                    ok, rows = act("A3", lambda: clinic_dup_df.collect())
                    if ok:
                        clinic_dups = [r.asDict() for r in rows]
                if ok:
                    ok, rows = act("A4", lambda: payer_dup_df.collect())
                    if ok:
                        payer_dups = [r.asDict() for r in rows]
                if clinic_dups is not None:
                    print("LOOKUP clinics duplicates=%d" % len(clinic_dups))
                    for r in sorted(clinic_dups, key=lambda r: str(r["facility_key"])):
                        print("  %s rows=%d" % (r["facility_key"], r["rows"]))
                if payer_dups is not None:
                    print("LOOKUP payers duplicates=%d" % len(payer_dups))
                    for r in sorted(payer_dups, key=lambda r: str(r["payer"])):
                        print("  %s rows=%d" % (r["payer"], r["rows"]))
                if clinic_dups is not None:
                    checks.put("K1", *judge_k1(clinic_dups, mode))
                if payer_dups is not None:
                    if payer_dups:
                        first = sorted((str(r["payer"]), r["rows"]) for r in payer_dups)[0]
                        checks.put("K2", "FAIL", "duplicate key %s rows=%d" % first)
                    else:
                        checks.put("K2", "PASS", "no duplicate payer in the payer lookup")
                if ok and mode != "mutation" and checks.status("K1") == "FAIL":
                    stopped = "stopped at K1"
                elif ok and checks.status("K2") == "FAIL":
                    stopped = "stopped at K2"
                # S9 A5, A6, A7; S10 A8 --------------------------------------------------
                if ok and stopped is None:
                    ok, a5 = act("A5", lambda: enriched.count())
                    if ok:
                        ok, a6 = act("A6", lambda: enriched.filter(
                            F.col("facility_name").isNull() | F.col("funding").isNull()).count())
                    if ok:
                        ok, a7 = act("A7", lambda: enriched.select("visit_id").distinct().count())
                    if ok:
                        print("JOIN rows=%d unmatched=%d distinct_visits=%d" % (a5, a6, a7))
                    if ok and mode in ("normal", "empty"):
                        ok, rows = act("A8", lambda: summary.collect())
                        if ok:
                            summary_rows = [r.asDict() for r in rows]
                if failed:
                    stopped = "stopped after failed action %s" % failed[0]

        # Printed results ------------------------------------------------------------------
        if summary_rows is not None:
            print("SUMMARY (%d groups, billable visits)" % len(summary_rows))
            for r in sorted(summary_rows, key=lambda r: sort_key((r["facility_name"], r["funding"]))):
                print("  %-25s %-11s %5d %5d %10s %8s %10s" % (
                    r["facility_name"], r["funding"], r["visits"], r["patients"], r["gross"], r["discount"], r["net"]))
            by_name = {}
            for r in summary_rows:
                v, n = by_name.get(r["facility_name"], (0, []))
                by_name[r["facility_name"]] = (v + r["visits"], n + [r["net"]])
            print("CLINICS " + (" | ".join("%s %d %s" % (name, v, dsum(n)) for name, (v, n) in
                                           sorted(by_name.items(), key=lambda kv: (kv[0] is None, str(kv[0]))))
                                or "(no groups)"))
        if mode in ("normal", "empty") and a5 is not None and a2 is not None:
            print("RECONCILIATION %d = %d + %d" % (n_input, a5, a2))
        if mode == "mutation" and a5 is not None and a7 is not None:
            print("FAN-OUT %d extra rows = clean HX-BLK rows %d" % (a5 - a7, CLEAN_HX_BLK))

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
            if stopped in ("stopped in P1", "stopped at V0", "stopped at K1", "stopped at K2"):
                missing = [lab for lab in need if lab not in ran]
                if missing:
                    checks.put(cid, "SKIPPED", stopped)
                    return False
            for lab in need:
                if lab not in ran:
                    checks.put(cid, "SKIPPED", "stopped after failed action %s" % failed[0] if failed else
                               "%s not run" % lab)
                    return False
            return True

        if gate("B1"):
            clean_n = a1 - a2
            if a1 != n_input:
                checks.put("B1", "FAIL", "read=%d input=%d" % (a1, n_input))
            elif n_input != clean_n + a2:
                checks.put("B1", "FAIL", "%d != %d + %d" % (n_input, clean_n, a2))
            else:
                checks.put("B1", "PASS", "%d = %d + %d" % (n_input, clean_n, a2))
        for cid in ("K1", "K2"):
            if checks.status(cid) == "SKIPPED":
                gate(cid)  # not evaluated above: its action failed or did not run
        if mode == "mutation":
            for cid in ("J1", "J3"):
                checks.put(cid, "SKIPPED", "mutation mode: M1 instead")
        else:
            if gate("J1"):
                checks.put("J1", *(("PASS", "rows %d = clean %d" % (a5, a1 - a2)) if a5 == a1 - a2 else
                                   ("FAIL", "rows=%d expected %d" % (a5, a1 - a2))))
            if gate("J3"):
                checks.put("J3", *(("PASS", "distinct_visits %d = rows %d" % (a7, a5)) if a7 == a5 else
                                   ("FAIL", "distinct_visits=%d rows=%d" % (a7, a5))))
        if gate("J2"):
            checks.put("J2", *(("PASS", "unmatched=0") if a6 == 0 else ("FAIL", "unmatched=%d" % a6)))
        # J order in the summary is J1, J2, J3 (CHECK_ORDER)

        groups, dup = {}, []
        for r in summary_rows or []:
            k = (r["facility_name"], r["funding"])
            if k in groups:
                dup.append(k)
            groups[k] = r
        for cid in ("G1", "G2", "G3"):
            if mode != "normal":
                checks.put(cid, "SKIPPED", "%s mode: %s" % (mode, "E1 instead" if mode == "empty" else "M1 instead"))
            elif gate(cid):
                checks.put(cid, *judge_g(cid, groups, summary_rows, dup))
        for cid in ("R1", "R2", "R3"):
            if mode == "mutation":
                checks.put(cid, "SKIPPED", "mutation mode")
            elif gate(cid):
                if cid == "R1":
                    checks.put(cid, *judge_r1(summary_rows, mode))
                elif cid == "R2":
                    checks.put(cid, *judge_r2(summary_rows, mode))
                else:
                    checks.put(cid, *(("PASS", "%d = %d + %d" % (n_input, a5, a2)) if n_input == a5 + a2 else
                                      ("FAIL", "%d != %d + %d" % (n_input, a5, a2))))
        if mode != "empty":
            checks.put("E1", "SKIPPED", "%s mode" % mode)
        elif gate("E1"):
            nonzero = [("A%d" % i, v) for i, v in ((5, a5), (6, a6), (7, a7)) if v != 0]
            if nonzero:
                checks.put("E1", "FAIL", ", ".join("%s=%d" % kv for kv in nonzero))
            elif summary_rows:
                checks.put("E1", "FAIL", "A8 rows=%d" % len(summary_rows))
            else:
                checks.put("E1", "PASS", "A5, A6, A7 are 0; A8 has no rows")
        if mode != "mutation":
            checks.put("M1", "SKIPPED", "%s mode" % mode)
        elif gate("M1"):
            checks.put("M1", *judge_m1(clinic_dups, a5, a7))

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
                                             "(job counts recorded, not asserted; a broadcast may add a job)")
            else:
                checks.put("X3", "SKIPPED", "%s mode" % mode)

        # S11 summary, pause and exit ---------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed_ids = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        if stopped is None:
            base = ["V0", "B1", "K1", "K2", "J1", "J2", "J3"]
            business = base + (["G1", "G2", "G3"] if mode == "normal" else ["E1"])
            if mode in ("normal", "empty") and all(checks.status(c) == "PASS" for c in business):
                print("BUSINESS OK")
            if checks.status("S1") == "PASS" and checks.status("S2") == "PASS":
                print("SCHEMA OK")
            if all(checks.status(c) == "PASS" for c in ("R1", "R2", "R3")):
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


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
